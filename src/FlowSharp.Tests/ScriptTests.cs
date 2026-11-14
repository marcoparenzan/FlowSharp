using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

public sealed class ScriptTests
{
    private static NodeDefinition Definition(string code,int outputs=1,ScriptLimits? limits=null)=>new() {Id="s",Type="script",Code=code,Outputs=outputs,Limits=limits??new(),CodeSource=new("test.yaml",10,7)};
    [Fact]
    public async Task HasGetSetJsonDictionaryListsNullAndSendSnapshots()
    {
        var ctx=new ScriptTestContext(Definition("""
            Set(msg.Payload, "missing", Get(msg.Payload, "missing", 9))
            Set(msg.Payload, "found", Has(msg.Payload, "missing"))
            Dim copy = Clone(msg)
            Send(1, copy)
            Set(msg.Payload, "missing", 10)
            Send(2, msg)
            """,2));
        await using var script=await new QBSharpEngine().CompileAsync(ctx.Definition,ctx);
        var original=new FlowMessage {Payload=new JsonPayload(JsonNode.Parse("{\"items\":[1,true,null,{\"value\":2}]}"))};
        await script.OnMessageAsync(original);
        Assert.Equal(2,ctx.Messages.Count); Assert.Equal(0,ctx.Messages[0].Port); Assert.Equal(1,ctx.Messages[1].Port);
        Assert.Equal(9,((JsonPayload)ctx.Messages[0].Message.Payload).Value!["missing"]!.GetValue<int>());
        Assert.Equal(10,((JsonPayload)ctx.Messages[1].Message.Payload).Value!["missing"]!.GetValue<int>());
        Assert.Null(((JsonPayload)original.Payload).Value!["missing"]);
        var json=JsonBridge.ToNode(JsonBridge.FromNode(((JsonPayload)original.Payload).Value));
        Assert.True(JsonNode.DeepEquals(json,((JsonPayload)original.Payload).Value));
        var dictionary=new Dictionary<string,object?>();JsonBridge.Set(dictionary,"x",null);Assert.True(JsonBridge.Has(dictionary,"x"));Assert.Null(JsonBridge.Get(dictionary,"x",99));
    }
    [Fact]
    public async Task JsonNamespaceNewMessageAndContextScopesAreRealBindings()
    {
        var ctx=new ScriptTestContext(Definition("""
            Context.Node.Set("count", Context.Node.Get("count", 0) + 1)
            Context.Flow.Set("shared", 5)
            Context.Global.Set("global", 6)
            Dim outgoing = NewMsg()
            outgoing.Payload = Json.Deserialize("{""count"":2}")
            Set(outgoing.Payload, "saved", Context.Node.Get("count", 0))
            Send(1, outgoing)
            """));
        await using var script=await new QBSharpEngine().CompileAsync(ctx.Definition,ctx);
        await script.OnMessageAsync(new FlowMessage {Payload=new TextPayload("x")});
        await script.OnMessageAsync(new FlowMessage {Payload=new TextPayload("x")});
        Assert.Equal(2,ctx.Context.Node.Get("count")!.GetValue<int>());Assert.Equal(5,ctx.Context.Flow.Get("shared")!.GetValue<int>());Assert.Equal(6,ctx.Context.Global.Get("global")!.GetValue<int>());
        Assert.NotEqual(ctx.Messages[0].Message.Id,ctx.Messages[1].Message.Id);
    }
    [Fact]
    public async Task BinaryWritesNeverMutateCoreInputAndMultiMessageStateRecovers()
    {
        var ctx=new ScriptTestContext(Definition("msg.Payload = Bytes.WriteInt32(msg.Payload, 0, 42, \"BE\")\nSend(1, msg)"));
        await using var script=await new QBSharpEngine().CompileAsync(ctx.Definition,ctx);
        byte[] bytes=new byte[4];await script.OnMessageAsync(new FlowMessage {Payload=new BinaryPayload(bytes)});
        Assert.Equal(new byte[4],bytes);Assert.Equal(42,new BytesBinding().ReadInt32(((BinaryPayload)ctx.Messages[0].Message.Payload).Value.ToArray(),0,"BE"));
    }
    [Fact]
    public async Task YamlParseAndScriptErrorsHaveIncludedFileAndExactLine()
    {
        var root=Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\script-fixtures",Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);
        var child=Path.Combine(root,"child.yaml");
        await File.WriteAllTextAsync(child,"nodes:\n  - id: bad\n    type: script\n    code: |\n      Dim x = 1\n      x Is Nothing\n");
        await File.WriteAllTextAsync(Path.Combine(root,"flow.yaml"),"schema: 1\ninclude: [{file: child.yaml, as: ns}]\n");
        var flow=await new FlowLoader(root,root).LoadAsync(Path.Combine(root,"flow.yaml"));var node=Assert.Single(flow.Nodes);
        var ex=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await new QBSharpEngine().CompileAsync(node,new ScriptTestContext(node)));
        Assert.Equal(child,ex.Location.File);Assert.Equal(6,ex.Location.Line);Assert.True(ex.Location.Column>=7);
        Assert.DoesNotContain("Nothing",ex.Message);
    }
    [Fact]
    public async Task LimitsAndTimeoutArePerMessageWithSameSessionRecovery()
    {
        var ctx=new ScriptTestContext(Definition("If msg.Payload Then\nWhile True\nEnd While\nEnd If",limits:new(100,5000)));
        await using var script=await new QBSharpEngine().CompileAsync(ctx.Definition,ctx);
        for(var i=0;i<100;i++) await script.OnMessageAsync(new FlowMessage {Payload=new JsonPayload(JsonValue.Create(false))});
        var e=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await script.OnMessageAsync(new FlowMessage {Payload=new JsonPayload(JsonValue.Create(true))}));Assert.Equal("QBS2002",e.Code);
        await script.OnMessageAsync(new FlowMessage {Payload=new JsonPayload(JsonValue.Create(false))});
        var timeoutCtx=new ScriptTestContext(ctx.Definition with {Limits=new(long.MaxValue,100)});
        await using var timeout=await new QBSharpEngine().CompileAsync(timeoutCtx.Definition,timeoutCtx);
        var t=await Assert.ThrowsAsync<FlowDiagnosticException>(async()=>await timeout.OnMessageAsync(new FlowMessage {Payload=new JsonPayload(JsonValue.Create(true))}));Assert.Equal("TIMEOUT",t.Code);
        await timeout.OnMessageAsync(new FlowMessage {Payload=new JsonPayload(JsonValue.Create(false))});
    }
    [Fact]
    public async Task AsyncSendReceivesCancellationAndHostRecovers()
    {
        var entered=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ctx=new ScriptTestContext(Definition("Send(1, msg)",limits:new(100000,5000))) {Sender=async(_,_,ct)=> {entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);}};
        await using var script=await new QBSharpEngine().CompileAsync(ctx.Definition,ctx);
        using var cts=new CancellationTokenSource();var call=script.OnMessageAsync(new FlowMessage {Payload=new TextPayload("x")},cts.Token).AsTask();await entered.Task;cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(()=>call);ctx.Sender=null;
        await script.OnMessageAsync(new FlowMessage {Payload=new TextPayload("x")});Assert.Single(ctx.Messages);
    }
    [Fact]
    public async Task RealDemoWithSetRunsWithoutFixtureAdaptationAndRuntimeCatchesScriptError()
    {
        var root=Environment.GetEnvironmentVariable("FLOWSHARP_CONFIG")??@"D:\Configurations\FlowSharp";
        var flow=await new FlowLoader(Path.Combine(root,"projects"),Path.Combine(root,"secrets"), _=>"fixture-placeholder", (_,_)=>Task.FromResult("fixture-placeholder")).LoadAsync(Path.Combine(root,"projects","demo-plant","flow.yaml"));
        var raw=flow.Nodes.Single(n=>n.Id=="decode-raw");Assert.Contains("Set(msg.Payload",raw.Code);Assert.DoesNotContain("set_Item",raw.Code);
        var ctx=new ScriptTestContext(raw);await using var decoder=await new QBSharpEngine().CompileAsync(raw,ctx);
        await decoder.OnMessageAsync(new FlowMessage {Payload=new BinaryPayload(new byte[]{0,0,0,42,0x41,0x48,0,0})});
        await decoder.OnMessageAsync(new FlowMessage {Payload=new BinaryPayload(new byte[3])});Assert.Single(ctx.Messages);
        Assert.Equal(42,((JsonPayload)ctx.Messages[0].Message.Payload).Value!["counter"]!.GetValue<int>());
        var errorNode=Definition("Set(msg.Payload, \"x\", msg.Payload.missing)");
        var caught=new List<FlowMessage>();
        var catchNode=new NodeDefinition {Id="catch",Type="catch",Wires=[["sink"]]};var sink=new NodeDefinition {Id="sink",Type="debug"};
        await using var runtime=new FlowRuntime(new("errors",[errorNode,catchNode,sink],new Dictionary<string,ConnectionDefinition>(),new(),[]),new QBSharpEngine(),NullLoggerFactory.Instance);
        runtime.DebugMessage+=(_,m)=>caught.Add(m);await runtime.StartAsync();await runtime.InjectAsync("s",new FlowMessage {Payload=new JsonPayload(new JsonObject())});await runtime.DrainAsync();
        Assert.Equal("QBS2001",Assert.Single(caught).Error!.Code);
        await runtime.InjectAsync("s",new FlowMessage {Payload=new JsonPayload(new JsonObject {["missing"]=1})});await runtime.DrainAsync();Assert.Single(caught);
    }
}
internal sealed class ScriptTestContext(NodeDefinition definition) : INodeContext
{
    public NodeDefinition Definition=>definition;
    public ContextScopes Context {get;}=new(new ContextStore(),new ContextStore(),new ContextStore());
    public Microsoft.Extensions.Logging.ILogger Logger=>NullLogger.Instance;
    public List<(int Port,FlowMessage Message)> Messages {get;}=[];
    public Func<int,FlowMessage,CancellationToken,ValueTask>? Sender {get;set;}
    public async ValueTask SendAsync(int port,FlowMessage message,CancellationToken ct=default) {if(Sender is not null)await Sender(port,message,ct);else Messages.Add((port,message.DeepClone()));}
    public void Status(string state,string? text=null) { }
}
