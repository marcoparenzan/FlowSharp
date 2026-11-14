using System.Collections.Concurrent;
using System.Text;
using System.Text.Json.Nodes;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Mqtt.Tests;

/// <summary>Input/source contracts only: every transport in this class is an in-memory double.</summary>
public sealed class MqttInputTests
{
    private static readonly TimeSpan Limit=TimeSpan.FromSeconds(5);
    private static TaskCompletionSource Signal()=>new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static InputContext Context(string id="in",string topic="sensor/+/value",int qos=0,string? decode=null)
    {
        var settings=new JsonObject {["connection"]="broker",["topic"]=topic,["qos"]=qos};if(decode is not null)settings["decode"]=decode;
        return new(new NodeDefinition {Id=id,Type="mqtt-in",Settings=settings,Source=new("input.yaml",8,5)});
    }
    private static FlowDefinition Flow(params NodeDefinition[] nodes)=>new("input-tests",nodes,new Dictionary<string,ConnectionDefinition>
    { ["broker"]=new("broker","mqtt",new JsonObject {["host"]="localhost"},new("connection.yaml",3,3)) },new(),[]);
    private static MqttNodeFactory Factory(FlowDefinition flow,InputTransport fake)=>new(flow,@"D:\Dev\BuildArtifacts\FlowSharp\mqtt-input-pki",clientFactory:_=>fake);
    private static Receipt Packet(byte[]? bytes=null,string topic="sensor/a/value",int qos=0,bool retain=false,bool duplicate=false,IReadOnlyList<MqttUserProperty>? properties=null)=>
        new(new(topic,bytes??[1,2,3],qos,retain,properties),duplicate);

    [Fact]
    public async Task Binary_default_and_metadata_enter_source_mailbox_before_any_decoding()
    {
        var context=Context(qos:2);var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        byte[] bytes=[1,2,3];var receipt=Packet(bytes,qos:2,retain:true,duplicate:true,properties:[new("trace","one"),new("trace","two")]);
        await fake.EmitAsync(receipt);Assert.Equal(1,receipt.Acknowledgments);Assert.Empty(context.Forwarded);
        var raw=Assert.Single(context.Raw);Assert.IsType<BinaryPayload>(raw.Payload);Assert.Equal("sensor/a/value",raw.Topic);
        Assert.Equal(2,raw.Properties["mqtt.qos"]!.GetValue<int>());Assert.True(raw.Properties["mqtt.retain"]!.GetValue<bool>());Assert.True(raw.Properties["mqtt.duplicate"]!.GetValue<bool>());
        Assert.Equal("sensor/a/value",raw.Properties["mqtt.topic"]!.GetValue<string>());Assert.Equal(2,raw.Properties["mqtt.userProperties"]!.AsArray().Count);
        bytes[0]=99;await node.OnMessageAsync(raw);var forwarded=Assert.Single(context.Forwarded);Assert.Equal(0,forwarded.Port);
        Assert.Equal(new byte[]{1,2,3},((BinaryPayload)forwarded.Message.Payload).Value.ToArray());
        Assert.Equal(raw.Id,forwarded.Message.Id);Assert.Equal(raw.Topic,forwarded.Message.Topic);
    }

    [Theory]
    [InlineData("text","temperature °C 🌷")][InlineData("text","")]
    [InlineData("json","{\"value\":25,\"items\":[true,null]}")][InlineData("json","null")]
    [InlineData("json","[1,2,3]")][InlineData("json","\"hello\"")][InlineData("json","true")]
    public async Task Explicit_decode_preserves_json_roots_and_utf8_text(string mode,string text)
    {
        var context=Context(decode:mode);var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var receipt=Packet(Encoding.UTF8.GetBytes(text));await fake.EmitAsync(receipt);Assert.Equal(1,receipt.Acknowledgments);
        await node.OnMessageAsync(Assert.Single(context.Raw));var message=Assert.Single(context.Forwarded).Message;
        if(mode=="text")Assert.Equal(text,Assert.IsType<TextPayload>(message.Payload).Value);
        else Assert.True(JsonNode.DeepEquals(JsonNode.Parse(text),Assert.IsType<JsonPayload>(message.Payload).Value));
    }

    [Theory][InlineData(0)][InlineData(8)][InlineData(1048576)]
    public async Task Binary_frames_including_empty_and_one_megabyte_are_not_text_decoded(int size)
    {
        var bytes=new byte[size];if(size>0)bytes[^1]=0xff;var context=Context();var fake=new InputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();await fake.EmitAsync(Packet(bytes));
        await node.OnMessageAsync(Assert.Single(context.Raw));Assert.Equal(bytes,Assert.IsType<BinaryPayload>(Assert.Single(context.Forwarded).Message.Payload).Value.ToArray());
    }

    [Theory]
    [InlineData("sensor/+/value","sensor/a/value",true)][InlineData("sensor/+/value","sensor/a/b/value",false)]
    [InlineData("sensor/#","sensor",true)][InlineData("sensor/#","other/a",false)]
    [InlineData("#","$SYS/status",false)][InlineData("$SYS/#","$SYS/status",true)]
    [InlineData("sensor/+/value","sensor//value",true)][InlineData("sensor/a/value","sensor/a/value",true)]
    public async Task Filters_route_matching_packets_and_stale_unmatched_packets_are_acknowledged(string filter,string topic,bool match)
    {
        var context=Context(topic:filter);var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var receipt=Packet(topic:topic);await fake.EmitAsync(receipt);Assert.Equal(match?1:0,context.Raw.Count);Assert.Equal(1,receipt.Acknowledgments);
    }

    [Fact]
    public async Task Shared_identical_filters_subscribe_once_and_unsubscribe_after_last_owner()
    {
        var a=Context("a",qos:1);var b=Context("b",qos:1);var fake=new InputTransport();await using var factory=Factory(Flow(a.Definition,b.Definition),fake);
        var nodeA=factory.Create(a)!;var nodeB=factory.Create(b)!;await nodeA.StartAsync();await nodeB.StartAsync();Assert.Equal(1,fake.Connects);Assert.Single(fake.Subscriptions);
        var packet=Packet();await fake.EmitAsync(packet);Assert.Single(a.Raw);Assert.Single(b.Raw);Assert.Equal(1,packet.Acknowledgments);
        await nodeA.DisposeAsync();Assert.Empty(fake.Unsubscriptions);Assert.Single(fake.Subscriptions);Assert.Equal(0,fake.Disposals);
        await fake.EmitAsync(Packet());Assert.Single(a.Raw);Assert.Equal(2,b.Raw.Count);
        await nodeB.DisposeAsync();Assert.Single(fake.Unsubscriptions);Assert.Equal(1,fake.Disposals);Assert.Equal(0,fake.ReceivedHandlers);
    }

    [Fact]
    public async Task Shared_filter_uses_maximum_requested_qos_and_only_resubscribes_on_changes()
    {
        var low=Context("low",qos:0);var high=Context("high",qos:2);var middle=Context("middle",qos:1);var fake=new InputTransport();
        await using var factory=Factory(Flow(low.Definition,high.Definition,middle.Definition),fake);
        var l=factory.Create(low)!;var h=factory.Create(high)!;var m=factory.Create(middle)!;
        await l.StartAsync();await h.StartAsync();await m.StartAsync();Assert.Equal(new[]{0,2},fake.Subscriptions.Select(s=>s.Qos));
        await l.DisposeAsync();Assert.Equal(2,fake.Subscriptions.Count);await h.DisposeAsync();Assert.Equal(new[]{0,2,1},fake.Subscriptions.Select(s=>s.Qos));
        await m.DisposeAsync();Assert.Single(fake.Unsubscriptions);Assert.Equal(1,fake.Disposals);
    }

    [Fact]
    public async Task Removing_one_filter_does_not_remove_another_or_receive_late_packets()
    {
        var a=Context("a","a/#");var b=Context("b","b/#");var fake=new InputTransport();await using var factory=Factory(Flow(a.Definition,b.Definition),fake);
        var nodeA=factory.Create(a)!;var nodeB=factory.Create(b)!;await nodeA.StartAsync();await nodeB.StartAsync();await nodeA.DisposeAsync();
        Assert.Equal("a/#",Assert.Single(fake.Unsubscriptions));var late=Packet(topic:"a/late");await fake.EmitAsync(late);Assert.Empty(a.Raw);Assert.Equal(1,late.Acknowledgments);
        await fake.EmitAsync(Packet(topic:"b/live"));Assert.Single(b.Raw);await nodeB.DisposeAsync();Assert.Equal(2,fake.Unsubscriptions.Count);
    }

    [Fact]
    public async Task Failed_qos_upgrade_rolls_back_local_recipient_and_preserves_other_lease()
    {
        var a=Context("a",qos:0);var b=Context("b",qos:2);var fake=new InputTransport();await using var factory=Factory(Flow(a.Definition,b.Definition),fake);
        await using var nodeA=factory.Create(a)!;await using var nodeB=factory.Create(b)!;await nodeA.StartAsync();fake.FailNextSubscribe=true;
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>nodeB.StartAsync().AsTask());Assert.Equal("MQTT_SUBSCRIBE",error.Code);Assert.DoesNotContain("private",error.ToString());Assert.Equal(0,fake.Disposals);
        await fake.EmitAsync(Packet());Assert.Single(a.Raw);Assert.Empty(b.Raw);await nodeB.StartAsync();await fake.EmitAsync(Packet());Assert.Equal(2,a.Raw.Count);Assert.Single(b.Raw);Assert.Equal(1,fake.Connects);
    }

    [Fact]
    public async Task Failed_unsubscribe_reports_status_but_removed_node_stays_locally_removed()
    {
        var a=Context("a","a/#");var b=Context("b","b/#");var fake=new InputTransport();var statuses=new ConcurrentQueue<NodeStatus>();
        await using var factory=Factory(Flow(a.Definition,b.Definition),fake);factory.StatusChanged+=statuses.Enqueue;
        var nodeA=factory.Create(a)!;await using var nodeB=factory.Create(b)!;await nodeA.StartAsync();await nodeB.StartAsync();fake.FailNextUnsubscribe=true;await nodeA.DisposeAsync();
        Assert.Contains(statuses,s=>s.Text=="MQTT_UNSUBSCRIBE_FAILED");await fake.EmitAsync(Packet(topic:"a/stale"));Assert.Empty(a.Raw);
        await fake.EmitAsync(Packet(topic:"b/live"));Assert.Single(b.Raw);Assert.Equal(0,fake.Disposals);
    }

    [Theory][InlineData("text")][InlineData("json")]
    public async Task Invalid_utf8_is_not_replaced_and_decode_can_recover_after_error(string mode)
    {
        var context=Context(decode:mode);var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var bad=Packet([0x22,0xff,0x22]);await fake.EmitAsync(bad);var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(Assert.Single(context.Raw)));
        Assert.Equal("MQTT_DECODE",error.Code);Assert.Equal(context.Definition.Source,error.Location);Assert.Null(error.InnerException);Assert.Empty(context.Forwarded);Assert.Equal(1,bad.Acknowledgments);
        await fake.EmitAsync(Packet(Encoding.UTF8.GetBytes(mode=="json"?"{}":"ok")));await node.OnMessageAsync(context.Raw.Last());Assert.Single(context.Forwarded);
    }

    [Theory][InlineData("")][InlineData("{private-payload}")][InlineData("{\"value\":1} trailing")]
    public async Task Invalid_json_is_sanitized_and_not_forwarded(string text)
    {
        var context=Context(decode:"json");var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var packet=Packet(Encoding.UTF8.GetBytes(text));await fake.EmitAsync(packet);var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(Assert.Single(context.Raw)));
        Assert.Equal("MQTT_DECODE",error.Code);Assert.DoesNotContain("private-payload",error.ToString());Assert.Empty(context.Forwarded);Assert.Equal(1,packet.Acknowledgments);
    }

    [Fact]
    public async Task Nonbinary_source_mailbox_input_is_rejected_without_killing_node()
    {
        var context=Context();var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(new FlowMessage {Payload=new TextPayload("private-source-text")}));
        Assert.Equal("MQTT_DECODE",error.Code);Assert.DoesNotContain("private-source-text",error.ToString());await node.OnMessageAsync(new FlowMessage {Payload=new BinaryPayload(new byte[]{1})});Assert.Single(context.Forwarded);
    }

    [Fact]
    public async Task Mailbox_acceptance_failure_is_not_acknowledged_and_private_text_is_suppressed()
    {
        var context=Context();context.Accept=(_,_)=>throw new IOException("private-mailbox-value");var fake=new InputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();var packet=Packet();
        var recovered=Signal();factory.Connections.StatusChanged+=s=>{if(s.State=="connected")recovered.TrySetResult();};
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>fake.EmitAsync(packet));Assert.Equal("MQTT_RECEIPT",error.Code);Assert.DoesNotContain("private-mailbox-value",error.ToString());Assert.Equal(0,packet.Acknowledgments);
        context.Accept=null;await recovered.Task.WaitAsync(Limit);await fake.EmitAsync(Packet());Assert.Single(context.Raw);
    }

    [Fact]
    public async Task Caller_cancelled_mailbox_acceptance_never_acknowledges_packet()
    {
        var entered=Signal();var context=Context();context.Accept=async(_,ct)=>{entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);};var fake=new InputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();var packet=Packet();using var stop=new CancellationTokenSource();
        var receiving=fake.EmitAsync(packet,stop.Token);await entered.Task.WaitAsync(Limit);stop.Cancel();var error=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>receiving);Assert.Equal("MQTT_RECEIPT",error.Code);Assert.Equal(0,packet.Acknowledgments);
    }

    [Fact]
    public async Task Invalid_transport_topic_qos_and_user_metadata_are_rejected_before_mailbox_acceptance()
    {
        var context=Context(topic:"#");var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var invalid=new[] {Packet(topic:"bad/+"),Packet(topic:"valid",qos:3),Packet(topic:"valid",properties:[new("name","bad\0value")])};
        foreach(var packet in invalid) {var error=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>fake.EmitAsync(packet));Assert.Equal("MQTT_RECEIPT",error.Code);Assert.Equal(0,packet.Acknowledgments);}
        Assert.Empty(context.Raw);
    }

    [Fact]
    public async Task Ack_is_after_source_acceptance_not_after_slow_downstream_processing()
    {
        var entered=Signal();var release=Signal();var context=Context(topic:"values");var input=context.Definition with {Wires=[["sink"]]};var sink=new NodeDefinition {Id="sink",Type="debug"};
        var flow=Flow(input,sink);var fake=new InputTransport();await using var factory=Factory(flow,fake);
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>c.Definition.Id=="sink"?new SinkNode(async(_,ct)=>{entered.TrySetResult();await release.Task.WaitAsync(ct);}):factory.Create(c));
        await runtime.StartAsync();var packet=Packet(topic:"values",qos:1);await fake.EmitAsync(packet);await entered.Task.WaitAsync(Limit);Assert.Equal(1,packet.Acknowledgments);
        var drain=runtime.DrainAsync();Assert.False(drain.IsCompleted);release.TrySetResult();await drain.WaitAsync(Limit);
    }

    [Fact]
    public async Task Runtime_decode_error_goes_to_scoped_catch_and_next_packet_is_processed()
    {
        var context=Context(topic:"values",decode:"json");var input=context.Definition with {Wires=[["sink"]]};
        var catcher=new NodeDefinition {Id="catch",Type="catch",Settings=new JsonObject {["scope"]=new JsonArray("in")},Wires=[["errors"]]};
        var sink=new NodeDefinition {Id="sink",Type="debug"};var errors=new NodeDefinition {Id="errors",Type="debug"};
        var fake=new InputTransport();var seen=new ConcurrentQueue<(string Id,FlowMessage Message)>();var flow=Flow(input,catcher,sink,errors);await using var factory=Factory(flow,fake);
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:factory.Create);runtime.DebugMessage+=(id,m)=>seen.Enqueue((id,m));
        await runtime.StartAsync();var invalid=Packet(Encoding.UTF8.GetBytes("{private-payload}"),"values",1);await fake.EmitAsync(invalid);await runtime.DrainAsync().WaitAsync(Limit);
        var error=Assert.Single(seen);Assert.Equal("errors",error.Id);Assert.Equal("MQTT_DECODE",error.Message.Error!.Code);Assert.DoesNotContain("private-payload",error.Message.Error.Message);Assert.Equal(1,invalid.Acknowledgments);
        await fake.EmitAsync(Packet(Encoding.UTF8.GetBytes("{\"value\":25}"),"values",1));await runtime.DrainAsync().WaitAsync(Limit);Assert.Equal(2,seen.Count);Assert.Contains(seen,s=>s.Id=="sink" && s.Message.Payload is JsonPayload);
    }

    [Fact]
    public async Task Retained_packet_during_subscribe_startup_sees_already_started_sink()
    {
        var arrived=new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);var sinkStarted=false;var context=Context(topic:"retained",decode:"text");
        var input=context.Definition with {Wires=[["sink"]]};var sink=new NodeDefinition {Id="sink",Type="debug"};var fake=new InputTransport();Receipt? retained=null;
        fake.DuringSubscribe=async ct=>{retained=Packet(Encoding.UTF8.GetBytes("online"),"retained",1,true);await fake.EmitAsync(retained,ct);};
        var flow=Flow(input,sink);await using var factory=Factory(flow,fake);
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>c.Definition.Id=="sink"?new SinkNode((m,_)=>{if(sinkStarted)arrived.TrySetResult(m);return ValueTask.CompletedTask;},()=>sinkStarted=true):factory.Create(c));
        await runtime.StartAsync();var message=await arrived.Task.WaitAsync(Limit);Assert.Equal("online",Assert.IsType<TextPayload>(message.Payload).Value);Assert.True(message.Properties["mqtt.retain"]!.GetValue<bool>());Assert.Equal(1,retained!.Acknowledgments);
    }

    [Fact]
    public async Task Overlapping_filters_receive_independent_messages_for_each_matching_source()
    {
        var a=Context("a","sensor/#");var b=Context("b","sensor/+/value");var fake=new InputTransport();await using var factory=Factory(Flow(a.Definition,b.Definition),fake);
        await using var nodeA=factory.Create(a)!;await using var nodeB=factory.Create(b)!;Assert.True(nodeA.IsSource);Assert.True(nodeB.IsSource);
        await nodeA.StartAsync();await nodeB.StartAsync();var packet=Packet(properties:[new("trace","original")]);await fake.EmitAsync(packet);
        var first=Assert.Single(a.Raw);var second=Assert.Single(b.Raw);Assert.NotEqual(first.Id,second.Id);Assert.Equal(1,packet.Acknowledgments);Assert.Equal(2,fake.Subscriptions.Count);
        first.Properties["mqtt.userProperties"]![0]!["value"]="changed";Assert.Equal("original",second.Properties["mqtt.userProperties"]![0]!["value"]!.GetValue<string>());
    }

    [Fact]
    public async Task Transport_property_list_reuse_does_not_mutate_accepted_message()
    {
        var properties=new List<MqttUserProperty> {new("trace","original")};var context=Context();var fake=new InputTransport();await using var factory=Factory(Flow(context.Definition),fake);
        await using var node=factory.Create(context)!;await node.StartAsync();await fake.EmitAsync(Packet(properties:properties));properties.Clear();properties.Add(new("trace","reused"));
        Assert.Equal("original",Assert.Single(context.Raw).Properties["mqtt.userProperties"]![0]!["value"]!.GetValue<string>());
    }

    [Fact]
    public async Task Invalid_input_configuration_is_rejected_before_creating_or_connecting_transport()
    {
        var fake=new InputTransport();await using var factory=Factory(Flow(),fake);
        var invalid=new JsonObject[]
        {
            new() {["connection"]="broker"},new() {["connection"]="broker",["topic"]="values",["decode"]="yaml"},
            new() {["connection"]="broker",["topic"]="values",["qos"]=3},new() {["connection"]="broker",["topic"]="values/+bad"},
            new() {["connection"]="broker",["topic"]="$share/group/#"},new() {["connection"]="broker",["topic"]="values",["decode"]=new JsonArray("json")}
        };
        foreach(var settings in invalid)
        {
            var context=new InputContext(new NodeDefinition {Id="bad",Type="mqtt-in",Source=new("input.yaml",8,5),Settings=settings});
            var error=Assert.Throws<FlowDiagnosticException>(()=>factory.Create(context));Assert.Equal("MQTT_NODE_CONFIG",error.Code);Assert.Equal(context.Definition.Source,error.Location);
        }
        Assert.Equal(0,fake.Connects);Assert.Empty(fake.Subscriptions);
    }

    private sealed class InputContext(NodeDefinition definition) : INodeContext
    {
        public NodeDefinition Definition=>definition;public ContextScopes Context {get;}=new(new ContextStore(),new ContextStore(),new ContextStore());
        public Microsoft.Extensions.Logging.ILogger Logger=>NullLogger.Instance;public ConcurrentQueue<FlowMessage> Raw {get;}=[];public ConcurrentQueue<(int Port,FlowMessage Message)> Forwarded {get;}=[];
        public Func<FlowMessage,CancellationToken,ValueTask>? Accept {get;set;}
        public async ValueTask ReceiveAsync(FlowMessage message,CancellationToken ct=default) {ct.ThrowIfCancellationRequested();if(Accept is not null)await Accept(message,ct);ct.ThrowIfCancellationRequested();Raw.Enqueue(message.DeepClone());}
        public ValueTask SendAsync(int port,FlowMessage message,CancellationToken ct=default) {ct.ThrowIfCancellationRequested();Forwarded.Enqueue((port,message.DeepClone()));return ValueTask.CompletedTask;}
        public void Status(string state,string? text=null) { }
    }
    private sealed class SinkNode(Func<FlowMessage,CancellationToken,ValueTask> action,Action? start=null) : INode
    {
        public ValueTask StartAsync(CancellationToken ct=default) {start?.Invoke();return ValueTask.CompletedTask;}
        public ValueTask OnMessageAsync(FlowMessage message,CancellationToken ct=default)=>action(message,ct);
        public ValueTask DisposeAsync()=>ValueTask.CompletedTask;
    }
    private sealed class Receipt(MqttPublication publication,bool duplicate)
    {
        public MqttPublication Publication=>publication;public bool Duplicate=>duplicate;public int Acknowledgments;
    }
    private sealed class InputTransport : IMqttTransport
    {
        public event Func<MqttDelivery,CancellationToken,ValueTask>? Received;public event Action? Disconnected;
        public int ReceivedHandlers=>Received?.GetInvocationList().Length??0;
        public bool IsConnected {get;private set;}
        public int Connects,Disposals;public bool FailNextSubscribe,FailNextUnsubscribe;
        public ConcurrentQueue<(string Filter,int Qos)> Subscriptions {get;}=[];public ConcurrentQueue<string> Unsubscriptions {get;}=[];
        public Func<CancellationToken,ValueTask>? DuringSubscribe {get;set;}
        public ValueTask ConnectAsync(MqttSettings settings,CancellationToken ct) {ct.ThrowIfCancellationRequested();Connects++;IsConnected=true;return ValueTask.CompletedTask;}
        public ValueTask DisconnectAsync(CancellationToken ct) {ct.ThrowIfCancellationRequested();IsConnected=false;Disconnected?.Invoke();return ValueTask.CompletedTask;}
        public async ValueTask SubscribeAsync(string filter,int qos,CancellationToken ct)
        {ct.ThrowIfCancellationRequested();if(FailNextSubscribe){FailNextSubscribe=false;throw new IOException("private subscribe value");}Subscriptions.Enqueue((filter,qos));if(DuringSubscribe is not null)await DuringSubscribe(ct);}
        public ValueTask UnsubscribeAsync(string filter,CancellationToken ct) {ct.ThrowIfCancellationRequested();if(FailNextUnsubscribe){FailNextUnsubscribe=false;throw new IOException("private unsubscribe value");}Unsubscriptions.Enqueue(filter);return ValueTask.CompletedTask;}
        public ValueTask PublishAsync(MqttPublication publication,CancellationToken ct)=>throw new InvalidOperationException("Input tests must not publish.");
        public async Task EmitAsync(Receipt receipt,CancellationToken ct=default)
        {
            if(Received is not {} handlers)return;
            foreach(Func<MqttDelivery,CancellationToken,ValueTask> handler in handlers.GetInvocationList())
                await handler(new(receipt.Publication,receipt.Duplicate,token=>{token.ThrowIfCancellationRequested();Interlocked.Increment(ref receipt.Acknowledgments);return ValueTask.CompletedTask;}),ct);
        }
        public ValueTask DisposeAsync() {Disposals++;IsConnected=false;return ValueTask.CompletedTask;}
    }
}
