using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Connectors.OpcUa;
using FlowSharp.Core;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Opc.Ua;
using INode = FlowSharp.Core.INode;

namespace FlowSharp.OpcUa.Tests;

public sealed class NodeTests
{
    internal static NodeDefinition Definition(string type,JsonObject? settings=null) => new() {Id=type,Type=type,Source=new("fixture.yaml",7,3),Settings=settings ?? new() {["connection"]="ua",["nodeId"]="ns=2;s=Double"}};
    internal static FlowDefinition Flow(params NodeDefinition[] nodes) => new("test",nodes,new Dictionary<string,ConnectionDefinition> { ["ua"]=new("ua","opcua",new() {["endpoint"]="opc.tcp://localhost:4840",["securityPolicy"]="None"},new("connections.yaml",2,1)) },new(),[]);
    private static string Pki => Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\OpcUaTests",Guid.NewGuid().ToString("N"));

    [Theory]
    [InlineData("opcua-read")][InlineData("opcua-write")][InlineData("opcua-browse")][InlineData("opcua-call")][InlineData("opcua-subscribe")]
    public async Task Five_nodes_map_payloads_and_metadata(string type)
    {
        var transport=new FakeTransport();var d=Definition(type);
        if(type=="opcua-write")d.Settings["valueFrom"]="msg.Payload.valueF";
        if(type=="opcua-call") {d.Settings.Remove("nodeId");d.Settings["objectId"]="ns=2;s=Fixture";d.Settings["methodId"]="ns=2;s=Add";d.Settings["arguments"]=new JsonArray(new JsonObject {["dataType"]="Int32",["value"]=3},new JsonObject {["dataType"]="Int32",["value"]=4});}
        var context=new TestContext(d);
        await using var factory=new OpcUaNodeFactory(Flow(d),Pki,clientFactory:_=>transport);
        await using var node=factory.Create(context)!;await node.StartAsync();await node.StartAsync();
        var input=new FlowMessage {Payload=new JsonPayload(new JsonObject {["valueF"]=77d}),Properties=new() {["trace"]="preserved"}};
        if(type=="opcua-subscribe")
        {
            Assert.True(node.IsSource);await transport.EmitAsync(new DataValue(25d));
            var received=await context.Inbox.Reader.ReadAsync();Assert.Equal(25d,((JsonPayload)received.Payload).Value!["value"]!.GetValue<double>());
            await node.OnMessageAsync(received);
        }
        else await node.OnMessageAsync(input);
        var output=Assert.Single(context.Sent);
        switch(type)
        {
            case "opcua-read": Assert.Equal("Uncertain",((JsonPayload)output.Payload).Value!["quality"]!.GetValue<string>());Assert.Equal(StatusCodes.Uncertain,output.Properties["opcua.statusCode"]!.GetValue<uint>());break;
            case "opcua-write": Assert.Equal(77d,transport.LastWrite);Assert.Equal(StatusCodes.Good,output.Properties["opcua.statusCode"]!.GetValue<uint>());Assert.Same(input.Payload,output.Payload);break;
            case "opcua-browse": Assert.IsType<JsonArray>(((JsonPayload)output.Payload).Value);break;
            case "opcua-call": Assert.Equal(new object?[]{3,4},transport.LastArguments);Assert.Equal(7,((JsonPayload)output.Payload).Value!["outputArguments"]![0]!.GetValue<int>());break;
        }
        if(type!="opcua-subscribe")Assert.Equal("preserved",output.Properties["trace"]!.GetValue<string>());
        Assert.Equal(1,transport.Connects);
    }

    [Fact]
    public async Task Shared_session_is_reference_counted_and_last_owner_disconnects()
    {
        var transport=new FakeTransport();var d=Definition("opcua-read");var created=0;
        await using var factory=new OpcUaNodeFactory(Flow(d),Pki,clientFactory:_=>{created++;return transport;});
        var a=factory.Create(new TestContext(d))!;var b=factory.Create(new TestContext(d))!;
        await Task.WhenAll(a.StartAsync().AsTask(),b.StartAsync().AsTask());
        Assert.Equal(1,created);Assert.Equal(1,transport.Connects);
        await a.DisposeAsync();Assert.Equal(0,transport.Disconnects);
        await b.OnMessageAsync(new() {Payload=new JsonPayload(null)});
        await Task.WhenAll(b.DisposeAsync().AsTask(),b.DisposeAsync().AsTask());Assert.Equal(1,transport.Disconnects);Assert.Equal(1,transport.Disposals);
    }

    [Fact]
    public async Task Sampling_queue_settings_survive_reconnect_and_concurrent_removal()
    {
        var transport=new FakeTransport();var d=Definition("opcua-subscribe");
        d.Settings["publishingIntervalMs"]=200;d.Settings["samplingIntervalMs"]=25;d.Settings["queueSize"]=8;d.Settings["discardOldest"]=false;
        await using var factory=new OpcUaNodeFactory(Flow(d),Pki,clientFactory:_=>transport);
        var node=factory.Create(new TestContext(d))!;await node.StartAsync();
        await factory.Connections.ReconnectAsync("ua");Assert.Equal(2,transport.Monitors.Count);
        Assert.All(transport.Monitors,m=>Assert.Equal((200,25,8u,false),m.Options));
        await Task.WhenAll(factory.Connections.ReconnectAsync("ua"),node.DisposeAsync().AsTask());
        Assert.All(transport.Monitors,m=>Assert.True(m.Disposed));Assert.Equal(1,transport.Disposals);
    }

    [Fact]
    public async Task Operation_and_status_errors_are_sanitized_and_never_replayed()
    {
        const string secret="sensitive-password-and-endpoint";
        var transport=new FakeTransport {Failure=new InvalidOperationException(secret)};
        var d=Definition("opcua-write");var context=new TestContext(d);
        await using var factory=new OpcUaNodeFactory(Flow(d),Pki,clientFactory:_=>transport);
        await using var node=factory.Create(context)!;await node.StartAsync();
        var ex=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>node.OnMessageAsync(new() {Payload=new JsonPayload(JsonValue.Create(77d))}).AsTask());
        Assert.Equal("OPCUA_OPERATION",ex.Code);Assert.Contains("fixture.yaml(7,3)",ex.Message);Assert.DoesNotContain(secret,ex.ToString());Assert.Null(ex.InnerException);
        await factory.Connections.ReconnectAsync("ua");Assert.Equal(1,transport.Writes);Assert.All(context.Statuses,s=>Assert.DoesNotContain(secret,s.ToString()));
    }

    [Theory][InlineData(MailboxPolicy.Block)][InlineData(MailboxPolicy.DropOldest)]
    public async Task Real_source_mailbox_backpressure_and_concurrent_disposal(MailboxPolicy policy)
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(10));var ct=deadline.Token;
        var transport=new FakeTransport();var d=Definition("opcua-subscribe") with {MailboxCapacity=1,MailboxPolicy=policy};var flow=Flow(d);
        await using var factory=new OpcUaNodeFactory(flow,Pki,clientFactory:_=>transport);
        var entered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>new PausedSource(factory.Create(c)!,entered));
        await runtime.StartAsync(ct);await transport.EmitAsync(new DataValue(1d),ct);await entered.Task.WaitAsync(ct);
        await transport.EmitAsync(new DataValue(2d),ct);
        var third=transport.EmitAsync(new DataValue(3d),ct);
        if(policy==MailboxPolicy.Block) {await Task.Delay(50,ct);Assert.False(third.IsCompleted);Assert.Equal(0,runtime.DroppedCount);}
        else {await third.WaitAsync(ct);Assert.Equal(1,runtime.DroppedCount);}
        await runtime.DisposeAsync().AsTask().WaitAsync(ct);
        if(policy==MailboxPolicy.Block)await Assert.ThrowsAnyAsync<OperationCanceledException>(()=>third);
        Assert.All(transport.Monitors,m=>Assert.True(m.Disposed));
    }

    [Theory][InlineData("publishingIntervalMs",0)][InlineData("samplingIntervalMs",-1)][InlineData("queueSize",0)][InlineData("queueSize",65536)]
    public async Task Invalid_subscription_settings_fail_without_transport(string key,int value)
    {
        var d=Definition("opcua-subscribe");d.Settings[key]=value;
        await using var factory=new OpcUaNodeFactory(Flow(d),Pki,clientFactory:_=>throw new Exception("must not connect"));
        Assert.Equal("OPCUA_NODE_CONFIG",Assert.Throws<FlowDiagnosticException>(()=>factory.Create(new TestContext(d))).Code);
    }

    [Fact]
    public void Codec_binary_arrays_timestamps_and_bad_status()
    {
        byte[] bytes=[0,255,2];var converted=Assert.IsType<byte[]>(OpcUaCodec.Value(new BinaryPayload(bytes),"ByteString"));Assert.Equal(bytes,converted);Assert.NotSame(bytes,converted);
        Assert.Throws<ArgumentException>(()=>OpcUaCodec.Value(new BinaryPayload(bytes),"Double"));
        Assert.Equal("AP8C",OpcUaCodec.Json(bytes)!.GetValue<string>());
        Assert.Equal(new[]{3,4},Assert.IsType<int[]>(OpcUaCodec.ConvertValue(new JsonArray(3,4),"Int32[]")));
        Assert.Throws<OverflowException>(()=>OpcUaCodec.ConvertValue(JsonValue.Create(256),"Byte"));
        var time=new DateTime(2026,1,2,3,4,5,DateTimeKind.Utc);
        var msg=OpcUaCodec.Message("ns=2;s=X",new DataValue(1d,StatusCodes.BadNotReadable,time,time));
        Assert.Equal("Bad",((JsonPayload)msg.Payload).Value!["quality"]!.GetValue<string>());
        Assert.Equal(time.ToString("O"),((JsonPayload)msg.Payload).Value!["sourceTs"]!.GetValue<string>());
        Assert.Equal(StatusCodes.BadNotReadable,msg.Properties["opcua.statusCode"]!.GetValue<uint>());
    }

    [Fact]
    public async Task Loader_resolves_env_secrets_without_exposing_them_in_diagnostics()
    {
        var root=Pki;Directory.CreateDirectory(root);var file=Path.Combine(root,"flow.yaml");
        await File.WriteAllTextAsync(file,"schema: 1\nconnections:\n  ua:\n    type: opcua\n    endpoint: opc.tcp://localhost:4840\n    identity: user\n    username: ${env:UA_USER}\n    password: ${secret:ua-password}\nnodes: []\n");
        var loader=new FlowSharp.Flows.FlowLoader(root,root,_=>"test-user",(_,_)=>Task.FromResult("never-log-this"));
        var flow=await loader.LoadAsync(file);var settings=OpcUaConfiguration.Parse(flow.Connections["ua"],root);
        Assert.Equal("never-log-this",settings.Password);Assert.DoesNotContain(settings.Password!,settings.ToString());
        flow.Connections["ua"].Settings["securityMode"]="never-log-this";
        var ex=Assert.Throws<FlowDiagnosticException>(()=>OpcUaConfiguration.Parse(flow.Connections["ua"],root));Assert.DoesNotContain("never-log-this",ex.ToString());
    }

    private sealed class PausedSource(INode inner,TaskCompletionSource entered) : INode
    {
        public bool IsSource=>true;
        public ValueTask StartAsync(CancellationToken ct=default)=>inner.StartAsync(ct);
        public async ValueTask OnMessageAsync(FlowMessage message,CancellationToken ct=default) {entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);}
        public ValueTask DisposeAsync()=>inner.DisposeAsync();
    }
}

internal sealed class TestContext(NodeDefinition definition) : INodeContext
{
    public NodeDefinition Definition=>definition;
    public ContextScopes Context {get;}=new(new ContextStore(),new ContextStore(),new ContextStore());
    public ILogger Logger=>NullLogger.Instance;
    public List<FlowMessage> Sent {get;}=[];
    public List<NodeStatus> Statuses {get;}=[];
    public Channel<FlowMessage> Inbox {get;}=Channel.CreateUnbounded<FlowMessage>();
    public ValueTask SendAsync(int port,FlowMessage message,CancellationToken ct=default) {Sent.Add(message);return ValueTask.CompletedTask;}
    public ValueTask ReceiveAsync(FlowMessage message,CancellationToken ct=default)=>Inbox.Writer.WriteAsync(message,ct);
    public void Status(string state,string? text=null)=>Statuses.Add(new(definition.Id,state,text));
}

internal sealed class FakeTransport : IOpcUaTransport
{
    public event Action? ConnectionLost;
    public void Lose()=>ConnectionLost?.Invoke();
    public int Connects,Disconnects,Disposals,Writes;
    public object? LastWrite;
    public object?[]? LastArguments;
    public Exception? Failure;
    public List<FakeMonitor> Monitors {get;}=[];
    public Task ConnectAsync(OpcUaSettings settings,CancellationToken ct) {Connects++;return Task.CompletedTask;}
    public Task DisconnectAsync(CancellationToken ct) {Disconnects++;return Task.CompletedTask;}
    public ValueTask DisposeAsync() {Disposals++;return ValueTask.CompletedTask;}
    public Task<DataValue> ReadAsync(string id,CancellationToken ct)=>Task.FromResult(new DataValue(25d,StatusCodes.Uncertain,DateTime.UtcNow,DateTime.UtcNow));
    public Task<StatusCode> WriteAsync(string id,object? value,CancellationToken ct) {Writes++;LastWrite=value;return Failure is {} e?Task.FromException<StatusCode>(e):Task.FromResult<StatusCode>(StatusCodes.Good);}
    public Task<JsonArray> BrowseAsync(string id,CancellationToken ct)=>Task.FromResult(new JsonArray(new JsonObject {["nodeId"]="ns=2;s=Double"}));
    public Task<JsonObject> CallAsync(string id,string method,object?[] args,CancellationToken ct) {LastArguments=args;return Task.FromResult(new JsonObject {["statusCode"]=StatusCodes.Good,["outputArguments"]=new JsonArray(7)});}
    public Task<IAsyncDisposable> SubscribeAsync(string id,int interval,Func<DataValue,CancellationToken,ValueTask> callback,CancellationToken ct,int? samplingIntervalMs=null,uint queueSize=1,bool discardOldest=true)
    {var monitor=new FakeMonitor(callback,(interval,samplingIntervalMs ?? interval,queueSize,discardOldest));Monitors.Add(monitor);return Task.FromResult<IAsyncDisposable>(monitor);}
    public async Task EmitAsync(DataValue value,CancellationToken ct=default)
    {foreach(var monitor in Monitors.ToArray())if(!monitor.Disposed)await monitor.Callback(value,ct);}
    internal sealed class FakeMonitor(Func<DataValue,CancellationToken,ValueTask> callback,(int,int,uint,bool) options) : IAsyncDisposable
    {
        public Func<DataValue,CancellationToken,ValueTask> Callback=>callback;
        public (int,int,uint,bool) Options=>options;
        public bool Disposed {get;private set;}
        public ValueTask DisposeAsync() {Disposed=true;return ValueTask.CompletedTask;}
    }
}
