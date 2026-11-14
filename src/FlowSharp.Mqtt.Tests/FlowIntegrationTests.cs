using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Packets;
using MQTTnet.Server;

namespace FlowSharp.Mqtt.Tests;

public sealed class FlowIntegrationTests
{
    [Theory][InlineData("3.1.1")][InlineData("5")]
    public async Task Actual_demo_from_broker_through_scale_and_binary_decoder_to_mqtt_out(string protocol)
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(30));var ct=deadline.Token;
        await using var broker=await LoopbackBroker.StartAsync();
        var config=Environment.GetEnvironmentVariable("FLOWSHARP_CONFIG")??@"D:\Configurations\FlowSharp";
        var flow=await new FlowLoader(Path.Combine(config,"projects"),Path.Combine(config,"secrets"),_=>"test-placeholder",(_,_)=>Task.FromResult("test-placeholder"))
            .LoadAsync(Path.Combine(config,"projects","demo-plant","flow.yaml"),ct);
        // Broker endpoint/credentials and the OPC UA sink are overridden only in the test's in-memory model.
        var connections=flow.Connections.ToDictionary(p=>p.Key,p=>p.Value);
        var s=(JsonObject)connections["broker1"].Settings.DeepClone();s["host"]="127.0.0.1";s["port"]=broker.Port;s["protocol"]=protocol;s["clientId"]=Guid.NewGuid().ToString("N");s.Remove("username");s.Remove("password");s["tls"]=false;
        connections["broker1"]=connections["broker1"] with {Settings=s};
        var nodes=flow.Nodes.Select(n=>n.Id=="decode-raw"?n with {Wires=[["raw-debug","binary-publish"]]}:n).ToList();
        nodes.Add(MqttNodeTests.Node("binary-publish","mqtt-out",settings:new() {["connection"]="broker1",["topic"]="plant/out/raw-decoded",["encode"]="json",["qos"]=1}));
        nodes.Add(MqttNodeTests.Node("catch","catch",[["errors"]],new() {["scope"]=new JsonArray("temp-in")}));nodes.Add(MqttNodeTests.Node("errors","debug"));
        flow=flow with {Connections=connections,Nodes=nodes};
        var missing=new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var error=new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);var raw=new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);var opcWrites=0;
        await using var factory=new MqttNodeFactory(flow,Path.Combine(config,"pki"));
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>c.Definition.Type=="opcua-write"?new TestNode((_,_)=>{Interlocked.Increment(ref opcWrites);return ValueTask.CompletedTask;}):factory.Create(c));
        runtime.DebugMessage+=(id,m)=>{if(id=="raw-debug")raw.TrySetResult(m);if(id=="errors")error.TrySetResult(m);if(id=="log-bad")missing.TrySetResult(m);};
        await runtime.StartAsync(ct);
        await using var observer=new MqttNetTransport();var inbox=Channel.CreateUnbounded<MqttDelivery>();
        observer.Received+=async(d,token)=>{await d.Acknowledge(token);await inbox.Writer.WriteAsync(d,token);};
        await observer.ConnectAsync(Client(broker.Port,protocol),ct);await observer.SubscribeAsync("plant/out/#",2,ct);
        FlowSharp.Connectors.Mqtt.MqttUserProperty[] properties=[new("trace","one"),new("trace","two")];
        await observer.PublishAsync(new("plant/test/temperature",Encoding.UTF8.GetBytes("{\"value\":25}"),1,false,properties),ct);
        var scaled=await inbox.Reader.ReadAsync(ct);Assert.Equal("plant/out/temperatureF",scaled.Publication.Topic);Assert.Equal(1,scaled.Publication.Qos);
        var payload=JsonNode.Parse(scaled.Publication.Payload.Span)!;Assert.Equal(77d,payload["valueF"]!.GetValue<double>());Assert.Equal("F",payload["unit"]!.GetValue<string>());
        if(protocol=="5")Assert.Equal(properties,scaled.Publication.UserProperties);
        await observer.PublishAsync(new("plant/test/raw",new byte[]{0,0,0,42,0x41,0x48,0,0}),ct);
        var decoded=await inbox.Reader.ReadAsync(ct);Assert.Equal("plant/out/raw-decoded",decoded.Publication.Topic);
        var binary=JsonNode.Parse(decoded.Publication.Payload.Span)!;Assert.Equal(42,binary["counter"]!.GetValue<int>());Assert.Equal(12.5f,binary["reading"]!.GetValue<float>());
        var rawMessage=await raw.Task.WaitAsync(ct);Assert.Equal("plant/test/raw",rawMessage.Properties["mqtt.topic"]!.GetValue<string>());
        await observer.PublishAsync(new("plant/test/temperature",Encoding.UTF8.GetBytes("{}"),1),ct);
        Assert.Empty(((JsonPayload)(await missing.Task.WaitAsync(ct)).Payload).Value!.AsObject());
        await observer.PublishAsync(new("plant/test/temperature",Encoding.UTF8.GetBytes("not JSON"),1),ct);
        Assert.Equal("MQTT_DECODE",(await error.Task.WaitAsync(ct)).Error!.Code);
        await runtime.DrainAsync(ct);Assert.Equal(1,opcWrites);Assert.False(inbox.Reader.TryRead(out _));
    }

    [Theory][InlineData("3.1.1")][InlineData("5")]
    public async Task Retained_input_cannot_race_uninitialized_mqtt_output(string protocol)
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(20));var ct=deadline.Token;
        await using var broker=await LoopbackBroker.StartAsync();await using var peer=new MqttNetTransport();
        var received=new TaskCompletionSource<MqttDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        peer.Received+=async(d,token)=>{await d.Acknowledge(token);received.TrySetResult(d);};
        await peer.ConnectAsync(Client(broker.Port,protocol),ct);await peer.SubscribeAsync("seed/result",1,ct);await peer.PublishAsync(new("seed/value",new byte[]{77},1,true),ct);
        // Input is deliberately first in the YAML/node list; runtime must nevertheless initialize output first.
        var flow=MqttNodeTests.TestFlow([MqttNodeTests.Node("in","mqtt-in",[["out"]],new() {["connection"]="broker",["topic"]="seed/value",["qos"]=1}),MqttNodeTests.Node("out","mqtt-out",settings:new() {["connection"]="broker",["topic"]="seed/result",["qos"]=1})],broker.Port,protocol);
        await using var factory=new MqttNodeFactory(flow,@"D:\Configurations\FlowSharp\pki");await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:factory.Create);
        await runtime.StartAsync(ct);Assert.Equal(new byte[]{77},(await received.Task.WaitAsync(ct)).Publication.Payload.ToArray());await runtime.DrainAsync(ct);
    }

    [Theory][InlineData("3.1.1")][InlineData("5")]
    public async Task Broker_stop_restart_reconnects_shared_nodes_and_restores_wildcard_subscription(string protocol)
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(30));var ct=deadline.Token;
        await using var broker=await LoopbackBroker.StartAsync();var recovered=MqttNodeTests.Signal();var disconnected=MqttNodeTests.Signal();
        var seen=Channel.CreateUnbounded<FlowMessage>();
        var flow=MqttNodeTests.TestFlow([MqttNodeTests.Node("in","mqtt-in",[["sink"]],new() {["connection"]="broker",["topic"]="recover/+/value",["qos"]=1}),MqttNodeTests.Node("sink","debug"),
            MqttNodeTests.Node("out","mqtt-out",settings:new() {["connection"]="broker",["topic"]="recovered/out"})],broker.Port,protocol);
        await using var factory=new MqttNodeFactory(flow,@"D:\Configurations\FlowSharp\pki");
        factory.StatusChanged+=s=>{if(s.State=="disconnected")disconnected.TrySetResult();if(disconnected.Task.IsCompleted&&s.State=="connected")recovered.TrySetResult();};
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>c.Definition.Id=="sink"?new TestNode((m,token)=>seen.Writer.WriteAsync(m,token)):factory.Create(c));
        await runtime.StartAsync(ct);await using var publisher=new MqttNetTransport();await publisher.ConnectAsync(Client(broker.Port,protocol),ct);
        await publisher.PublishAsync(new("recover/rose/value",new byte[]{1},1),ct);Assert.Equal(new byte[]{1},((BinaryPayload)(await seen.Reader.ReadAsync(ct)).Payload).Value.ToArray());
        await broker.StopAsync();await disconnected.Task.WaitAsync(ct);
        // Wait for a real retry attempt while the broker is stopped, not just a manual client reconnect.
        await Task.Delay(250,ct);await broker.RestartAsync();await recovered.Task.WaitAsync(ct);
        await publisher.ConnectAsync(Client(broker.Port,protocol),ct);await publisher.PublishAsync(new("recover/tulip/value",new byte[]{2},1),ct);
        Assert.Equal(new byte[]{2},((BinaryPayload)(await seen.Reader.ReadAsync(ct)).Payload).Value.ToArray());
        var output=MqttNodeTests.Signal();publisher.Received+=async(d,token)=>{await d.Acknowledge(token);output.TrySetResult();};await publisher.SubscribeAsync("recovered/out",1,ct);
        await runtime.InjectAsync("out",new FlowMessage {Payload=new BinaryPayload(new byte[]{3})},ct);await output.Task.WaitAsync(ct);await runtime.DrainAsync(ct);
    }

    [Theory][InlineData("3.1.1")][InlineData("5")]
    public async Task Real_client_ack_waits_for_full_source_mailbox_acceptance(string protocol)
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(30));var ct=deadline.Token;
        await using var broker=await LoopbackBroker.StartAsync();var id="source-"+Guid.NewGuid().ToString("N");var acks=new HashSet<ushort>();var packets=Channel.CreateUnbounded<ushort>();var ackLock=new object();
        broker.Server.InterceptingOutboundPacketAsync+=a=>{if(a.ClientId==id && a.Packet is MqttPublishPacket p && p.Topic=="pressure")packets.Writer.TryWrite(p.PacketIdentifier);return Task.CompletedTask;};
        broker.Server.InterceptingInboundPacketAsync+=a=>{if(a.ClientId==id && a.Packet is MqttPubAckPacket p){lock(ackLock)acks.Add(p.PacketIdentifier);}return Task.CompletedTask;};
        var entered=MqttNodeTests.Signal();var release=MqttNodeTests.Signal();var third=MqttNodeTests.Signal();var sendCount=0;
        var flow=MqttNodeTests.TestFlow([MqttNodeTests.Node("in","mqtt-in",[["sink"]],new() {["connection"]="broker",["topic"]="pressure",["qos"]=1}) with {MailboxCapacity=1},MqttNodeTests.Node("sink","debug") with {MailboxCapacity=1}],broker.Port,protocol,id);
        await using var factory=new MqttNodeFactory(flow,@"D:\Configurations\FlowSharp\pki");
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>c.Definition.Id=="sink"?new TestNode(async(m,token)=>{if(((BinaryPayload)m.Payload).Value.Span[0]==1){entered.TrySetResult();await release.Task.WaitAsync(token);}}):factory.Create(new WrappedContext(c,()=>{if(Interlocked.Increment(ref sendCount)==3)third.TrySetResult();})));
        await runtime.StartAsync(ct);await using var publisher=new MqttNetTransport();await publisher.ConnectAsync(Client(broker.Port,protocol),ct);
        for(var n=1;n<=3;n++){await publisher.PublishAsync(new("pressure",new byte[]{(byte)n},1),ct);_ = await packets.Reader.ReadAsync(ct);if(n==1)await entered.Task.WaitAsync(ct);}
        await third.Task.WaitAsync(ct);await publisher.PublishAsync(new("pressure",new byte[]{4},1),ct);var fourth=await packets.Reader.ReadAsync(ct);
        await UntilAsync(()=>{lock(ackLock)return acks.Contains(fourth);},ct);
        await publisher.PublishAsync(new("pressure",new byte[]{5},1),ct);var fifth=await packets.Reader.ReadAsync(ct);
        await Task.Delay(150,ct);lock(ackLock)Assert.DoesNotContain(fifth,acks);
        release.TrySetResult();await UntilAsync(()=>{lock(ackLock)return acks.Contains(fifth);},ct);await runtime.DrainAsync(ct);
    }
    [Theory][InlineData("3.1.1")][InlineData("5")]
    public async Task Inflight_publish_fails_on_broker_loss_without_replay(string protocol)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        await using var broker = await LoopbackBroker.StartAsync();
        var intercepted = MqttNodeTests.Signal();
        var recovered = MqttNodeTests.Signal();
        var disconnected = MqttNodeTests.Signal();
        var count = 0;
        broker.Server.InterceptingPublishAsync += args =>
        {
            if (args.ApplicationMessage.Topic == "uncertain") Interlocked.Increment(ref count);
            return Task.CompletedTask;
        };
        broker.Server.InterceptingOutboundPacketAsync += args =>
        {
            if (args.Packet is MqttPubAckPacket)
            {
                args.ProcessPacket = false;
                intercepted.TrySetResult();
            }
            return Task.CompletedTask;
        };
        await using var manager = new ConnectionManager();
        await using var lease = await manager.AcquireAsync("test-peer", _ => ValueTask.FromResult<ISharedConnection>(new MqttConnection(Client(broker.Port, protocol), new MqttNetTransport(), manager)));
        var connection = (MqttConnection)lease.Connection;
        manager.StatusChanged += status =>
        {
            if (status.State == "disconnected") disconnected.TrySetResult();
            if (disconnected.Task.IsCompleted && status.State == "connected") recovered.TrySetResult();
        };
        var publish = connection.PublishAsync(new("uncertain", new byte[] { 42 }, 1), ct).AsTask();
        await intercepted.Task.WaitAsync(ct);
        Assert.False(publish.IsCompleted);
        await broker.StopAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => publish.WaitAsync(ct));
        await disconnected.Task.WaitAsync(ct);
        await broker.RestartAsync();
        await recovered.Task.WaitAsync(ct);
        await Task.Delay(300, ct);
        Assert.Equal(1, Volatile.Read(ref count));
    }

    private static MqttSettings Client(int port,string protocol)=>new() {Name="test-peer",Host="127.0.0.1",Port=port,Protocol=protocol,ClientId=Guid.NewGuid().ToString("N"),TimeoutMs=3000};
    private static async Task UntilAsync(Func<bool> predicate,CancellationToken ct){while(!predicate())await Task.Delay(10,ct);}
}

internal sealed class LoopbackBroker : IAsyncDisposable
{
    public MqttServer Server{get;}
    public int Port{get;}
    private bool stopped;
    private LoopbackBroker(MqttServer server,int port){Server=server;Port=port;}
    public static async Task<LoopbackBroker> StartAsync()
    {
        var reserve=new TcpListener(IPAddress.Loopback,0);reserve.Start();var port=((IPEndPoint)reserve.LocalEndpoint).Port;reserve.Stop();
        var options=new MqttServerOptionsBuilder().WithDefaultEndpoint().WithDefaultEndpointPort(port).WithDefaultEndpointBoundIPAddress(IPAddress.Loopback).WithDefaultEndpointBoundIPV6Address(IPAddress.IPv6Loopback).WithPersistentSessions().Build();
        var server=new MqttFactory().CreateMqttServer(options);try{await server.StartAsync();return new(server,port);}catch{server.Dispose();throw;}
    }
    public async Task StopAsync(){await Server.StopAsync(new MqttServerStopOptions());stopped=true;}
    public async Task RestartAsync(){await Server.StartAsync();stopped=false;}
    public async ValueTask DisposeAsync(){try{if(!stopped)await Server.StopAsync(new MqttServerStopOptions());}finally{Server.Dispose();}}
}
