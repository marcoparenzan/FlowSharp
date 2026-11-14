using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Mqtt.Tests;

public sealed class MqttNodeTests
{
    [Fact]
    public async Task One_client_is_shared_and_last_node_releases_it_with_metadata_and_binary_defaults()
    {
        var client=new FakeMqttTransport();var created=0;var seen=new ConcurrentQueue<FlowMessage>();
        var flow=TestFlow([Node("in","mqtt-in",[["out"]],new() {["connection"]="broker",["topic"]="sensor/+/value",["qos"]=2}),
            Node("out","mqtt-out",settings:new() {["connection"]="broker",["topic"]="result/value",["qos"]=2,["retain"]=true})]);
        await using var factory=new MqttNodeFactory(flow,@"D:\Configurations\FlowSharp\pki",clientFactory:_=> {created++;return client;});
        await using(var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:factory.Create))
        {
            await runtime.StartAsync();Assert.Equal(1,created);Assert.Equal(1,client.Connects);
            var ack=await client.EmitAsync(new("sensor/one/value",new byte[]{1,2},2,true,[new("a","1"),new("a","2")]));
            await runtime.DrainAsync();Assert.True(ack.Acked);
            var packet=Assert.Single(client.Published);Assert.Equal("result/value",packet.Topic);Assert.Equal(new byte[]{1,2},packet.Payload.ToArray());Assert.Equal(2,packet.Qos);Assert.True(packet.Retain);Assert.Equal(2,packet.UserProperties!.Count);
        }
        Assert.Equal(1,client.Disposals);Assert.False(client.IsConnected);
    }
    [Theory][InlineData(MailboxPolicy.Block)][InlineData(MailboxPolicy.DropOldest)]
    public async Task Full_source_mailbox_blocks_ack_or_explicitly_counts_drops(MailboxPolicy policy)
    {
        var entered=Signal();var release=Signal();var second=Signal();var third=Signal();var sinkValues=new List<int>();var sendCount=0;var drops=new List<NodeStatus>();
        var input=Node("in","mqtt-in",[["sink"]],new() {["connection"]="broker",["topic"]="values",["qos"]=1}) with {MailboxCapacity=1,MailboxPolicy=policy};
        var flow=TestFlow([input,Node("sink","debug") with {MailboxCapacity=1}]);var client=new FakeMqttTransport();
        await using var factory=new MqttNodeFactory(flow,@"D:\Configurations\FlowSharp\pki",clientFactory:_=>client);
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>
        {
            if(c.Definition.Id=="sink")return new TestNode(async(m,ct)=>{var n=((BinaryPayload)m.Payload).Value.Span[0];if(n==1){entered.TrySetResult();await release.Task.WaitAsync(ct);}sinkValues.Add(n);});
            return factory.Create(new WrappedContext(c,()=>{var count=Interlocked.Increment(ref sendCount);if(count==2)second.TrySetResult();if(count==3)third.TrySetResult();}));
        });
        runtime.StatusChanged+=s=>{if(s.State=="dropped")drops.Add(s);};await runtime.StartAsync();
        await client.EmitAsync(new("values",new byte[]{1},1));await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await client.EmitAsync(new("values",new byte[]{2},1));await second.Task.WaitAsync(TimeSpan.FromSeconds(5));await client.EmitAsync(new("values",new byte[]{3},1));await third.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await client.EmitAsync(new("values",new byte[]{4},1));
        var receipt=client.CreateReceipt(new("values",new byte[]{5},1));var fifth=client.EmitReceiptAsync(receipt);
        if(policy==MailboxPolicy.Block){Assert.False(fifth.IsCompleted);Assert.False(receipt.Acked);Assert.Equal(0,runtime.DroppedCount);}
        else{await fifth.WaitAsync(TimeSpan.FromSeconds(5));Assert.True(receipt.Acked);Assert.Equal(1,runtime.DroppedCount);Assert.Equal("in",Assert.Single(drops).NodeId);}
        release.TrySetResult();await fifth.WaitAsync(TimeSpan.FromSeconds(5));await runtime.DrainAsync().WaitAsync(TimeSpan.FromSeconds(5));Assert.True(receipt.Acked);
        Assert.Equal(policy==MailboxPolicy.Block ? new[]{1,2,3,4,5}:new[]{1,2,3,5},sinkValues);
    }
    [Fact]
    public async Task Receipt_cancellation_never_acknowledges_and_does_not_leak_network_error_text()
    {
        var flow=TestFlow([Node("in","mqtt-in",settings:new() {["connection"]="broker",["topic"]="#"})]);
        var client=new FakeMqttTransport();var ctx=new FailingSourceContext(flow.Nodes[0]);var states=new List<NodeStatus>();
        await using var factory=new MqttNodeFactory(flow,@"D:\Configurations\FlowSharp\pki",clientFactory:_=>client);
        factory.StatusChanged+=s=>states.Add(s);await using var node=factory.Create(ctx)!;await node.StartAsync();
        var receipt=client.CreateReceipt(new("x",new byte[]{1},1));
        var ex=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>client.EmitReceiptAsync(receipt));Assert.False(receipt.Acked);Assert.DoesNotContain("secret",ex.ToString());Assert.Contains(states,s=>s.Text=="MQTT_RECEIPT_NOT_ACKNOWLEDGED");
    }
    [Fact]
    public async Task Automatic_reconnect_uses_manager_backoff_and_restores_unique_subscriptions()
    {
        var client=new FakeMqttTransport();var delays=new List<TimeSpan>();
        await using var manager=new ConnectionManager(new() {InitialDelay=TimeSpan.FromMilliseconds(20),MaxDelay=TimeSpan.FromMilliseconds(100),JitterFraction=.2},(delay,ct)=>{delays.Add(delay);return Task.CompletedTask;},()=>.5);
        var flow=TestFlow([Node("in","mqtt-in",settings:new() {["connection"]="broker",["topic"]="a/#"}),Node("out","mqtt-out",settings:new() {["connection"]="broker",["topic"]="out"})]);
        await using var factory=new MqttNodeFactory(flow,@"D:\Configurations\FlowSharp\pki",manager,_=>client);var reconnect=Signal();var disconnected=false;
        factory.StatusChanged+=s=>{if(s.State=="disconnected")disconnected=true;if(disconnected&&s.State=="connected")reconnect.TrySetResult();};
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:factory.Create);await runtime.StartAsync();
        client.FailConnects=2;client.LoseConnection();await reconnect.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new[]{20d,40d},delays.Select(t=>t.TotalMilliseconds));Assert.Equal(2,client.Subscriptions.Count(s=>s.Filter=="a/#"));
        await runtime.InjectAsync("out",new FlowMessage {Payload=new BinaryPayload(new byte[]{9})});await runtime.DrainAsync();Assert.Single(client.Published);
    }
    [Theory][InlineData("binary")][InlineData("text")][InlineData("json")]
    public void Codec_roundtrip_and_empty_semantics(string mode)
    {
        var raw=System.Text.Encoding.UTF8.GetBytes(mode=="json"?"{\"x\":1}":"hello");var decoded=MqttPayloadCodec.Decode(raw,mode);Assert.Equal(raw,MqttPayloadCodec.Encode(decoded,mode).ToArray());
        if(mode=="json")Assert.ThrowsAny<System.Text.Json.JsonException>(()=>MqttPayloadCodec.Decode(ReadOnlyMemory<byte>.Empty,mode));else Assert.Empty(MqttPayloadCodec.Encode(MqttPayloadCodec.Decode(ReadOnlyMemory<byte>.Empty,mode),mode).ToArray());
    }
    [Theory][InlineData("a+",true)][InlineData("a/#/x",true)][InlineData("a/+",false)][InlineData("",true)]
    public void Invalid_topics_are_rejected(string topic,bool filter)=>Assert.Throws<ArgumentException>(()=>MqttConfiguration.ValidateTopic(topic,filter));

    internal static TaskCompletionSource Signal()=>new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal static NodeDefinition Node(string id,string type,IReadOnlyList<IReadOnlyList<string>>? wires=null,JsonObject? settings=null)=>new() {Id=id,Type=type,Wires=wires??[],Settings=settings??new()};
    internal static FlowDefinition TestFlow(IReadOnlyList<NodeDefinition> nodes,int port=1883,string protocol="3.1.1",string? clientId=null)=>new("mqtt-tests",nodes,new Dictionary<string,ConnectionDefinition> {["broker"]=new("broker","mqtt",new JsonObject {["host"]="127.0.0.1",["port"]=port,["protocol"]=protocol,["clientId"]=clientId??Guid.NewGuid().ToString("N"),["timeoutMs"]=2000},new("<test>"))},new(),[]);
}

internal sealed class TestNode(Func<FlowMessage,CancellationToken,ValueTask> action) : INode
{
    public ValueTask StartAsync(CancellationToken ct=default)=>ValueTask.CompletedTask;
    public ValueTask OnMessageAsync(FlowMessage m,CancellationToken ct=default)=>action(m,ct);
    public ValueTask DisposeAsync()=>ValueTask.CompletedTask;
}
internal sealed class WrappedContext(INodeContext actual,Action send) : INodeContext
{
    public NodeDefinition Definition=>actual.Definition;public ContextScopes Context=>actual.Context;public Microsoft.Extensions.Logging.ILogger Logger=>actual.Logger;
    public ValueTask ReceiveAsync(FlowMessage m,CancellationToken ct=default)=>actual.ReceiveAsync(m,ct);
    public ValueTask SendAsync(int port,FlowMessage m,CancellationToken ct=default){send();return actual.SendAsync(port,m,ct);}
    public void Status(string state,string? text=null)=>actual.Status(state,text);
}
internal sealed class FailingSourceContext(NodeDefinition node) : INodeContext
{
    public NodeDefinition Definition=>node;public ContextScopes Context{get;}=new(new ContextStore(),new ContextStore(),new ContextStore());public Microsoft.Extensions.Logging.ILogger Logger=>NullLogger.Instance;
    public ValueTask ReceiveAsync(FlowMessage m,CancellationToken ct=default)=>throw new InvalidOperationException("secret transport exception");
    public ValueTask SendAsync(int port,FlowMessage m,CancellationToken ct=default)=>ValueTask.CompletedTask;public void Status(string state,string? text=null){ }
}
internal sealed class FakeMqttTransport : IMqttTransport
{
    public bool IsConnected{get;private set;}
    public int Connects,Disposals,FailConnects;
    public ConcurrentQueue<MqttPublication> Published{get;}=[];
    public List<(string Filter,int Qos)> Subscriptions{get;}=[];
    public event Func<MqttDelivery,CancellationToken,ValueTask>? Received;public event Action? Disconnected;
    public ValueTask ConnectAsync(MqttSettings settings,CancellationToken ct){ct.ThrowIfCancellationRequested();if(FailConnects-->0)throw new IOException("private connection details");IsConnected=true;Connects++;return ValueTask.CompletedTask;}
    public ValueTask DisconnectAsync(CancellationToken ct){if(IsConnected){IsConnected=false;Disconnected?.Invoke();}return ValueTask.CompletedTask;}
    public ValueTask SubscribeAsync(string filter,int qos,CancellationToken ct){Subscriptions.Add((filter,qos));return ValueTask.CompletedTask;}
    public ValueTask UnsubscribeAsync(string filter,CancellationToken ct)=>ValueTask.CompletedTask;
    public ValueTask PublishAsync(MqttPublication packet,CancellationToken ct){Published.Enqueue(packet);return ValueTask.CompletedTask;}
    public void LoseConnection(){IsConnected=false;Disconnected?.Invoke();}
    public Receipt CreateReceipt(MqttPublication packet)=>new(packet);
    public async Task<Receipt> EmitAsync(MqttPublication packet){var r=CreateReceipt(packet);await EmitReceiptAsync(r);return r;}
    public async Task EmitReceiptAsync(Receipt receipt){if(Received is {} handlers)foreach(Func<MqttDelivery,CancellationToken,ValueTask> h in handlers.GetInvocationList())await h(new(receipt.Packet,false,_=>{receipt.Acked=true;return ValueTask.CompletedTask;}),default);}
    public ValueTask DisposeAsync(){Disposals++;IsConnected=false;return ValueTask.CompletedTask;}
    internal sealed class Receipt(MqttPublication packet){public MqttPublication Packet=>packet;public bool Acked;}
}
