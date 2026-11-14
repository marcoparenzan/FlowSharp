using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Mqtt.Tests;

/// <summary>Output-node verification with an in-memory transport double, never a socket or broker.</summary>
public sealed class MqttOutputTests
{
    private static OutputContext Context(JsonObject? settings=null)=>new(new NodeDefinition
    {
        Id="out",Type="mqtt-out",Source=new("output.yaml",9,5),Settings=settings ?? new() {["connection"]="broker",["topic"]="result/value"}
    });
    private static FlowDefinition Flow(params NodeDefinition[] nodes)=>new("mqtt-output-tests",nodes,
        new Dictionary<string,ConnectionDefinition> {["broker"]=new("broker","mqtt",new JsonObject {["host"]="localhost"},new("connection.yaml",3,3))},new(),[]);
    private static MqttNodeFactory Factory(FlowDefinition flow,OutputTransport transport,ConnectionManager? manager=null)=>
        new(flow,@"D:\Dev\BuildArtifacts\FlowSharp\mqtt-output-pki",manager,_=>transport);
    private static FlowMessage Binary(byte[]? bytes=null,string? topic=null)=>new() {Payload=new BinaryPayload(bytes??[1,2,3]),Topic=topic};
    private static TaskCompletionSource Signal()=>new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static readonly TimeSpan Deadline=TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData("3.1.1",0,false)][InlineData("3.1.1",1,true)][InlineData("3.1.1",2,false)]
    [InlineData("5",0,true)][InlineData("5",1,false)][InlineData("5",2,true)]
    public async Task Binary_default_preserves_payload_qos_retain_and_topic_priority(string protocol,int qos,bool retain)
    {
        var context=Context(new() {["connection"]="broker",["topic"]="configured/topic",["qos"]=qos,["retain"]=retain});
        var flow=Flow(context.Definition);flow.Connections["broker"].Settings["protocol"]=protocol;
        var fake=new OutputTransport();await using var factory=Factory(flow,fake);await using var node=factory.Create(context)!;
        await node.StartAsync();await node.OnMessageAsync(Binary(topic:"fallback/topic"));
        var packet=Assert.Single(fake.Packets);Assert.Equal("configured/topic",packet.Topic);Assert.Equal(qos,packet.Qos);Assert.Equal(retain,packet.Retain);
        Assert.Equal(new byte[]{1,2,3},packet.Payload.ToArray());Assert.Equal(protocol,fake.Settings!.Protocol);Assert.Equal(0,fake.Subscriptions);
    }

    [Fact]
    public async Task Message_topic_fallback_and_empty_binary_payload_are_supported()
    {
        var context=Context(new() {["connection"]="broker"});var fake=new OutputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;
        await node.StartAsync();await node.OnMessageAsync(Binary([],"fallback/value"));
        var packet=Assert.Single(fake.Packets);Assert.Equal("fallback/value",packet.Topic);Assert.Empty(packet.Payload.ToArray());Assert.Equal(0,packet.Qos);Assert.False(packet.Retain);
    }

    [Theory][InlineData("text")][InlineData("json")]
    public async Task Explicit_text_json_and_json_null_are_encoded_as_utf8(string mode)
    {
        var context=Context(new() {["connection"]="broker",["topic"]="encoded",["encode"]=mode});var fake=new OutputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var message=new FlowMessage {Payload=mode=="text" ? new TextPayload("temperature °C 🌷") : new JsonPayload(JsonNode.Parse("{\"value\":25,\"items\":[true,null]}"))};
        await node.OnMessageAsync(message);var text=System.Text.Encoding.UTF8.GetString(Assert.Single(fake.Packets).Payload.Span);
        if(mode=="text")Assert.Equal("temperature °C 🌷",text);else
        {
            Assert.True(JsonNode.DeepEquals(((JsonPayload)message.Payload).Value,JsonNode.Parse(text)));
            await node.OnMessageAsync(new FlowMessage {Payload=new JsonPayload(null)});Assert.Equal("null",System.Text.Encoding.UTF8.GetString(fake.Packets.Last().Payload.Span));
        }
    }

    [Theory][InlineData("binary","text")][InlineData("text","binary")][InlineData("json","binary")]
    public async Task Payload_kind_mismatch_is_sanitized_and_never_published(string mode,string kind)
    {
        var context=Context(new() {["connection"]="broker",["topic"]="encoded",["encode"]=mode});var fake=new OutputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var message=kind=="text" ? new FlowMessage {Payload=new TextPayload("private-payload")}:Binary();
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(message));
        Assert.Equal("MQTT_ENCODE",error.Code);Assert.Equal(context.Definition.Source,error.Location);Assert.DoesNotContain("private-payload",error.ToString());Assert.Null(error.InnerException);Assert.Equal(0,fake.Attempts);
    }

    [Theory][InlineData(null)][InlineData("")][InlineData("invalid/+")][InlineData("invalid/#")]
    public async Task Missing_or_invalid_fallback_topic_fails_without_publishing(string? topic)
    {
        var context=Context(new() {["connection"]="broker"});var fake=new OutputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(Binary(topic:topic)));
        Assert.Equal("MQTT_ENCODE",error.Code);Assert.Equal(0,fake.Attempts);
    }

    [Fact]
    public async Task Duplicate_user_property_names_keep_order_and_are_snapshotted_before_await()
    {
        var entered=Signal();var release=Signal();var fake=new OutputTransport {Publishing=async ct=>{entered.TrySetResult();await release.Task.WaitAsync(ct);}};
        var context=Context();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var message=Binary() with {Properties=new JsonObject {["mqtt.userProperties"]=new JsonArray(new JsonObject {["name"]="trace",["value"]="one"},new JsonObject {["name"]="trace",["value"]="two"})}};
        var send=node.OnMessageAsync(message).AsTask();await entered.Task.WaitAsync(Deadline);Assert.False(send.IsCompleted);
        message.Properties["mqtt.userProperties"]![0]!["value"]="later-change";release.TrySetResult();await send.WaitAsync(Deadline);
        var properties=Assert.Single(fake.Packets).UserProperties!;Assert.Equal(new[]{"one","two"},properties.Select(p=>p.Value));Assert.All(properties,p=>Assert.Equal("trace",p.Name));
    }

    [Theory]
    [InlineData("null")][InlineData("{}")][InlineData("[null]")][InlineData("[{\"name\":\"trace\"}]")]
    [InlineData("[{\"name\":1,\"value\":\"private-value\"}]")][InlineData("[{\"name\":\"trace\",\"value\":false}]")]
    [InlineData("[{\"name\":\"bad\\u0000name\",\"value\":\"private-value\"}]")]
    public async Task Malformed_present_user_properties_fail_instead_of_being_ignored(string metadata)
    {
        var fake=new OutputTransport();var context=Context();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var message=Binary() with {Properties=new JsonObject {["mqtt.userProperties"]=JsonNode.Parse(metadata)}};
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(message));
        Assert.Equal("MQTT_ENCODE",error.Code);Assert.DoesNotContain("private-value",error.ToString());Assert.Equal(0,fake.Attempts);
    }

    [Fact]
    public void User_property_utf8_size_and_surrogate_constraints_are_validated()
    {
        FlowMessage Message(string name,string value)=>Binary() with {Properties=new JsonObject {["mqtt.userProperties"]=new JsonArray(new JsonObject {["name"]=name,["value"]=value})}};
        Assert.Throws<ArgumentException>(()=>MqttPayloadCodec.UserProperties(Message("name",new string('a',65536))));
        Assert.ThrowsAny<ArgumentException>(()=>MqttPayloadCodec.UserProperties(Message("name","\ud800")));
        Assert.Empty(MqttPayloadCodec.UserProperties(Binary() with {Properties=new JsonObject {["mqtt.userProperties"]=new JsonArray()}}));
    }

    [Fact]
    public async Task Publish_is_awaited_cancelled_and_next_message_recovers_without_replaying()
    {
        var entered=Signal();var fake=new OutputTransport {Publishing=async ct=> {entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);}};
        var context=Context();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        using var cancellation=new CancellationTokenSource();var send=node.OnMessageAsync(Binary(),cancellation.Token).AsTask();await entered.Task.WaitAsync(Deadline);
        Assert.False(send.IsCompleted);Assert.Empty(fake.Packets);cancellation.Cancel();await Assert.ThrowsAnyAsync<OperationCanceledException>(()=>send);
        Assert.Equal(0,fake.ActivePublishes);Assert.Equal(1,fake.Attempts);fake.Publishing=null;await node.OnMessageAsync(Binary([9]));
        Assert.Equal(2,fake.Attempts);Assert.Equal(new byte[]{9},Assert.Single(fake.Packets).Payload.ToArray());
    }

    [Fact]
    public async Task Transport_failure_is_redacted_and_is_not_automatically_retried()
    {
        var fake=new OutputTransport {Publishing=_=>throw new IOException("private broker and credential details")};var context=Context();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(Binary()));
        Assert.Equal("MQTT_PUBLISH",error.Code);Assert.DoesNotContain("private",error.ToString());Assert.Null(error.InnerException);Assert.Equal(1,fake.Attempts);Assert.Empty(fake.Packets);
        fake.Publishing=null;await node.OnMessageAsync(Binary());Assert.Equal(2,fake.Attempts);Assert.Single(fake.Packets);
    }

    [Fact]
    public async Task Output_requires_start_and_rejects_calls_after_disposal()
    {
        var context=Context();var fake=new OutputTransport();await using var factory=Factory(Flow(context.Definition),fake);var node=factory.Create(context)!;
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(Binary()));Assert.Equal("MQTT_NODE_STATE",error.Code);Assert.Equal(0,fake.Connects);
        await node.StartAsync();await node.DisposeAsync();await Assert.ThrowsAsync<ObjectDisposedException>(async()=>await node.OnMessageAsync(Binary()));Assert.Equal(0,fake.Attempts);Assert.Equal(1,fake.Disposals);
    }

    [Fact]
    public async Task Disposal_cancels_pending_publish_before_disposing_transport()
    {
        var entered=Signal();var fake=new OutputTransport {Publishing=async ct=>{entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);}};var context=Context();
        await using var factory=Factory(Flow(context.Definition),fake);var node=factory.Create(context)!;await node.StartAsync();var send=node.OnMessageAsync(Binary()).AsTask();
        await entered.Task.WaitAsync(Deadline);await node.DisposeAsync().AsTask().WaitAsync(Deadline);await Assert.ThrowsAnyAsync<OperationCanceledException>(()=>send);
        Assert.Equal(0,fake.ActivePublishes);Assert.Equal(0,fake.ActiveAtDispose);Assert.Equal(1,fake.Disposals);Assert.Equal(1,fake.Disconnects);
    }

    [Fact]
    public async Task Runtime_routes_encoding_error_to_catch_and_processes_next_message()
    {
        var output=Context().Definition;var catcher=new NodeDefinition {Id="catch",Type="catch",Wires=[["sink"]]};var sink=new NodeDefinition {Id="sink",Type="debug"};
        var flow=Flow(output,catcher,sink);var fake=new OutputTransport();var caught=new ConcurrentQueue<FlowMessage>();await using var factory=Factory(flow,fake);
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:factory.Create);runtime.DebugMessage+=(_,m)=>caught.Enqueue(m);
        await runtime.StartAsync();await runtime.InjectAsync("out",new FlowMessage {Payload=new TextPayload("private-payload")});await runtime.DrainAsync().WaitAsync(Deadline);
        Assert.Equal("MQTT_ENCODE",Assert.Single(caught).Error!.Code);Assert.DoesNotContain("private-payload",Assert.Single(caught).Error!.Message);
        await runtime.InjectAsync("out",Binary());await runtime.DrainAsync().WaitAsync(Deadline);Assert.Single(fake.Packets);Assert.Single(caught);
    }

    [Fact]
    public async Task Precancelled_message_never_reaches_fake_publish()
    {
        var context=Context();var fake=new OutputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        using var cancellation=new CancellationTokenSource();cancellation.Cancel();await Assert.ThrowsAnyAsync<OperationCanceledException>(async()=>await node.OnMessageAsync(Binary(),cancellation.Token));
        Assert.Equal(0,fake.Attempts);await node.OnMessageAsync(Binary());Assert.Single(fake.Packets);
    }

    [Fact]
    public async Task Two_output_nodes_share_transport_but_keep_their_topics_independent()
    {
        var a=Context(new() {["connection"]="broker",["topic"]="result/a"});
        var b=new OutputContext(a.Definition with {Id="out-b",Settings=new JsonObject {["connection"]="broker",["topic"]="result/b"}});
        var fake=new OutputTransport();await using var factory=Factory(Flow(a.Definition,b.Definition),fake);
        var nodeA=factory.Create(a)!;var nodeB=factory.Create(b)!;await nodeA.StartAsync();await nodeB.StartAsync();Assert.Equal(1,fake.Connects);
        await nodeA.OnMessageAsync(Binary([1]));await nodeA.DisposeAsync();Assert.Equal(0,fake.Disposals);
        await nodeB.OnMessageAsync(Binary([2]));await nodeB.DisposeAsync();Assert.Equal(1,fake.Disposals);
        Assert.Equal(new[]{"result/a","result/b"},fake.Packets.Select(p=>p.Topic));
    }

    [Theory][InlineData(0)][InlineData(8)][InlineData(1048576)]
    public async Task Binary_payload_size_is_not_implicitly_capped_at_script_file_limits(int size)
    {
        var bytes=new byte[size];if(size>0)bytes[^1]=0xff;var context=Context();var fake=new OutputTransport();
        await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();await node.OnMessageAsync(Binary(bytes));
        Assert.Equal(bytes,Assert.Single(fake.Packets).Payload.ToArray());
    }

    [Fact]
    public async Task Runtime_drain_waits_for_outbound_publish_completion()
    {
        var entered=Signal();var release=Signal();var fake=new OutputTransport {Publishing=async ct=>{entered.TrySetResult();await release.Task.WaitAsync(ct);}};
        var flow=Flow(Context().Definition);await using var factory=Factory(flow,fake);await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:factory.Create);
        await runtime.StartAsync();await runtime.InjectAsync("out",Binary());await entered.Task.WaitAsync(Deadline);var drain=runtime.DrainAsync();Assert.False(drain.IsCompleted);
        release.TrySetResult();await drain.WaitAsync(Deadline);Assert.Single(fake.Packets);
    }

    [Fact]
    public async Task Qos_is_revalidated_if_trusted_host_mutates_node_settings_after_start()
    {
        var context=Context();var fake=new OutputTransport();await using var factory=Factory(Flow(context.Definition),fake);await using var node=factory.Create(context)!;await node.StartAsync();
        context.Definition.Settings["qos"]=3;var error=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await node.OnMessageAsync(Binary()));Assert.Equal("MQTT_ENCODE",error.Code);Assert.Equal(0,fake.Attempts);
        context.Definition.Settings["qos"]=0;await node.OnMessageAsync(Binary());Assert.Single(fake.Packets);
    }

    private sealed class OutputContext(NodeDefinition definition) : INodeContext
    {
        public NodeDefinition Definition=>definition;
        public ContextScopes Context {get;}=new(new ContextStore(),new ContextStore(),new ContextStore());
        public Microsoft.Extensions.Logging.ILogger Logger=>NullLogger.Instance;
        public ValueTask SendAsync(int port,FlowMessage message,CancellationToken ct=default)=>ValueTask.CompletedTask;
        public void Status(string state,string? text=null) { }
    }
    private sealed class OutputTransport : IMqttTransport
    {
        private Action? disconnected;
        public event Func<MqttDelivery,CancellationToken,ValueTask>? Received {add { } remove { }}
        public event Action? Disconnected {add=>disconnected+=value;remove=>disconnected-=value;}
        public bool IsConnected {get;private set;}
        public MqttSettings? Settings {get;private set;}
        public int Connects,Disconnects,Disposals,Subscriptions,Attempts,ActivePublishes,ActiveAtDispose;
        public ConcurrentQueue<MqttPublication> Packets {get;}=[];
        public Func<CancellationToken,ValueTask>? Publishing {get;set;}
        public ValueTask ConnectAsync(MqttSettings settings,CancellationToken ct) {ct.ThrowIfCancellationRequested();Settings=settings;Connects++;IsConnected=true;return ValueTask.CompletedTask;}
        public ValueTask DisconnectAsync(CancellationToken ct) {ct.ThrowIfCancellationRequested();Disconnects++;IsConnected=false;disconnected?.Invoke();return ValueTask.CompletedTask;}
        public ValueTask SubscribeAsync(string filter,int qos,CancellationToken ct) {Subscriptions++;return ValueTask.CompletedTask;}
        public ValueTask UnsubscribeAsync(string filter,CancellationToken ct)=>ValueTask.CompletedTask;
        public async ValueTask PublishAsync(MqttPublication publication,CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();Interlocked.Increment(ref Attempts);Interlocked.Increment(ref ActivePublishes);
            var owned=publication with {Payload=publication.Payload.ToArray(),UserProperties=publication.UserProperties?.ToArray()};
            try {if(Publishing is not null)await Publishing(ct);ct.ThrowIfCancellationRequested();Packets.Enqueue(owned);}
            finally {Interlocked.Decrement(ref ActivePublishes);}
        }
        public ValueTask DisposeAsync() {ActiveAtDispose=ActivePublishes;Disposals++;IsConnected=false;return ValueTask.CompletedTask;}
    }
}
