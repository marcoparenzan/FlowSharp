using FlowSharp.Spike;
using QBSharp.Core.Diagnostics;
using QBSharp.Core.Hosting;
using QBSharp.Core.Syntax;

namespace FlowSharp.Spike.Tests;

public sealed class SpikeTests
{
    [Fact]
    public async Task WrapReturnParseOnceMutationAndSeveralSends()
    {
        var sends = 0;
        await using var n = new ScriptNode(SpikeBindings.Create(send: (_, _) => { sends++; return ValueTask.FromResult<object?>(null); }));
        await n.CompileAsync("msg.Payload.value = msg.Payload.value + 1\nSend(1, msg)\nSend(2, msg)\nReturn\nmsg.Payload.value = 99");
        var data = (DynamicRecord)DynamicRecord.FromJson("{\"value\":1}")!;
        for (var i = 0; i < 1000; i++) await n.InvokeAsync(new(data));
        Assert.Equal(1001d, data.GetMember("value")); Assert.Equal(2000, sends);
        Assert.Equal(1, n.Parser.ScriptParses); Assert.Equal(1, n.Parser.ExpressionParses);
    }
    [Fact]
    public void VerifiedSyntaxQuirks()
    {
        var p = new ScriptParser();
        Assert.False(p.ParseScript(new("Return")).Success);
        Assert.False(p.ParseScript(new("Dim x = Nothing\nIf x Is Nothing Then\nEnd If")).Success);
        Assert.True(p.ParseScript(new("Dim x = Nothing\nIf x = Nothing Then\nEnd If")).Success);
    }
    [Fact]
    public async Task ErrorThenRecoveryAndMissingKeyHelpers()
    {
        await using var n = new ScriptNode(SpikeBindings.Create());
        await n.CompileAsync("msg.Payload.value = msg.Payload.missing");
        await Assert.ThrowsAsync<ScriptRuntimeException>(async () => await n.InvokeAsync(new(DynamicRecord.FromJson("{}"))));
        var data = (DynamicRecord)DynamicRecord.FromJson("{\"missing\":7}")!;
        await n.InvokeAsync(new(data)); Assert.Equal(7d, data.GetMember("value"));
        Assert.False(data.Has("absent")); Assert.Equal(8, data.Get("absent", 8));
    }
    [Fact]
    public async Task BinaryThroughScriptAndIdentity()
    {
        byte[] frame = [0,0,0,42,0x41,0x48,0,0]; object? sent = null;
        await using var n = new ScriptNode(SpikeBindings.Create(send: (_, a) => { sent = ((SpikeMessage)a[1]!).Payload; return ValueTask.FromResult<object?>(null); }));
        await n.CompileAsync("Context.Set(\"counter\", Bytes.ReadInt32(msg.Payload, 0, \"BE\"))\nContext.Set(\"reading\", Bytes.ReadSingle(msg.Payload, 4, \"BE\"))\nSend(1, msg)");
        await n.InvokeAsync(new(frame)); Assert.Same(frame, sent);
        var store = (ValueStore)n.Session.Variables["Context"]!;
        Assert.Equal(42, store.Get("counter", null)); Assert.Equal(12.5f, store.Get("reading", null));
    }
    [Fact]
    public async Task DictionaryIndexedAssignmentFailsButExplicitSetterWorks()
    {
        await using var original = new ScriptNode(SpikeBindings.Create());
        await original.CompileAsync("msg.Payload = New Dictionary(Of String, Object)()\nmsg.Payload(\"counter\") = 42");
        var error = await Assert.ThrowsAsync<ScriptRuntimeException>(async () => await original.InvokeAsync(new(null)));
        Assert.Contains("No applicable public overload 'Payload'", error.Message);
        await using var adapted = new ScriptNode(SpikeBindings.Create());
        await adapted.CompileAsync("msg.Payload = New Dictionary(Of String, Object)()\nmsg.Payload.set_Item(\"counter\", Bytes.ReadInt32(frame, 0, \"BE\"))\nmsg.Payload.set_Item(\"reading\", Bytes.ReadSingle(frame, 4, \"BE\"))");
        adapted.Session.SetVariable("frame", new byte[] {0,0,0,42,0x41,0x48,0,0});
        var message = new SpikeMessage(null); await adapted.InvokeAsync(message);
        var data = Assert.IsType<Dictionary<string,object>>(message.Payload);
        Assert.Equal(42, data["counter"]); Assert.Equal(12.5f, data["reading"]);
    }
    [Theory]
    [InlineData(-1)][InlineData(1)][InlineData(4)]
    public void BinaryBounds(int offset) => Assert.Throws<ArgumentOutOfRangeException>(() => new ByteHelpers().ReadInt32([0,0,0,0], offset, "BE"));
    [Fact]
    public void BinaryEmptyEndianAndInvalidOrder()
    {
        var b = new ByteHelpers(); Assert.Throws<ArgumentOutOfRangeException>(() => b.ReadInt32([],0,"BE"));
        Assert.Equal(0x04030201, b.ReadInt32([1,2,3,4],0,"LE")); Assert.Equal(0x01020304, b.ReadInt32([1,2,3,4],0,"BE"));
        Assert.Throws<ArgumentException>(() => b.ReadSingle([0,0,0,0],0,"bad"));
    }
    [Fact]
    public async Task AsyncHostIsAwaitedCancellationTimeoutAndRecovery()
    {
        var completed = 0; var delay = 5;
        var bindings = SpikeBindings.Create();
        bindings.RegisterFunction("Pause", async (ctx, _) => { await Task.Delay(delay, ctx.CancellationToken); completed++; return null; });
        await using var n = new ScriptNode(bindings, timeoutMs: 1000);
        await n.CompileAsync("Pause()");
        await n.InvokeAsync(new(null)); await n.InvokeAsync(new(null)); Assert.Equal(2, completed);
        delay = 10000;
        using var ct = new CancellationTokenSource(15);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await n.InvokeAsync(new(null), ct.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await n.InvokeAsync(new(null)));
        delay = 1; await n.InvokeAsync(new(null)); Assert.Equal(3, completed);
    }
    [Fact]
    public async Task StepBudgetResetsAndRecovers()
    {
        await using var n = new ScriptNode(SpikeBindings.Create(), maxSteps: 100);
        await n.CompileAsync("If msg.Payload Then\nWhile True\nEnd While\nEnd If");
        for (var i = 0; i < 200; i++) await n.InvokeAsync(new(false));
        var ex = await Assert.ThrowsAsync<ScriptRuntimeException>(async () => await n.InvokeAsync(new(true)));
        Assert.Equal("QBS2002", ex.Diagnostic.Code);
        await n.InvokeAsync(new(false));
    }
    [Fact]
    public async Task CpuLoopTimeoutIsCooperative()
    {
        await using var n = new ScriptNode(SpikeBindings.Create(), maxSteps: long.MaxValue, timeoutMs: 30);
        await n.CompileAsync("If msg.Payload Then\nWhile True\nEnd While\nEnd If");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await n.InvokeAsync(new(true)));
        await n.InvokeAsync(new(false));
    }
    [Fact]
    public async Task GlobalsPersistLocalsResetContextSurvivesSession()
    {
        var context = new ValueStore();
        await using (var n = new ScriptNode(SpikeBindings.Create(context: context)))
        {
            await n.CompileAsync("Dim local = 0\nlocal = local + 1\ng = g + 1\nContext.Set(\"g\", g)\nContext.Set(\"local\", local)", "Dim g = 0");
            await n.InvokeAsync(new(null)); await n.InvokeAsync(new(null));
            Assert.Equal(2d, Convert.ToDouble(context.Get("g", null))); Assert.Equal(1d, Convert.ToDouble(context.Get("local", null)));
        }
        await using var fresh = new ScriptNode(SpikeBindings.Create(context: context));
        await fresh.CompileAsync("Context.Set(\"g\", Context.Get(\"g\", 0) + 1)"); await fresh.InvokeAsync(new(null));
        Assert.Equal(3d, Convert.ToDouble(context.Get("g", null)));
    }
    [Fact]
    public async Task ActualDemoBinaryScriptWithExplicitSettersAndShortFrame()
    {
        var config = Environment.GetEnvironmentVariable("FLOWSHARP_CONFIG") ?? @"D:\Configurations\FlowSharp";
        var flow = await new FlowLoader(Path.Combine(config,"projects")).LoadAsync(Path.Combine(config,"projects","demo-plant","flow.yaml"));
        Assert.Equal(2, flow.Files.Count); Assert.Equal(8, flow.Nodes.Count); Assert.Equal(2, flow.Connections.Count);
        var definition = flow.Nodes.Single(n => FlowLoader.Scalar(FlowLoader.Field(n,"id")) == "decode-raw");
        var code = FlowLoader.Scalar(FlowLoader.Field(definition,"code"))!
            .Replace("msg.Payload(\"counter\") = counter", "msg.Payload.set_Item(\"counter\", counter)", StringComparison.Ordinal)
            .Replace("msg.Payload(\"reading\") = reading", "msg.Payload.set_Item(\"reading\", reading)", StringComparison.Ordinal);
        var sends = 0; var log = new LogSink();
        var bindings = SpikeBindings.Create(send: (_, _) => { sends++; return ValueTask.FromResult<object?>(null); }); bindings.SetValue("Log", log);
        await using var node = new ScriptNode(bindings); await node.CompileAsync(code);
        var message = new SpikeMessage(new byte[] {0,0,0,42,0x41,0x48,0,0}); await node.InvokeAsync(message);
        var decoded = Assert.IsType<Dictionary<string,object>>(message.Payload);
        Assert.Equal(42, decoded["counter"]); Assert.Equal(12.5f, decoded["reading"]);
        await node.InvokeAsync(new(new byte[3])); Assert.Equal(1,sends); Assert.Equal(1,log.Warnings);
    }
    [Fact]
    public async Task ScriptHasGetHelpers()
    {
        await using var node = new ScriptNode(SpikeBindings.Create());
        await node.CompileAsync("msg.Payload.found = Has(msg.Payload, \"absent\")\nmsg.Payload.fallback = Get(msg.Payload, \"absent\", 9)");
        var record = (DynamicRecord)DynamicRecord.FromJson("{}")!; await node.InvokeAsync(new(record));
        Assert.Equal(false,record.GetMember("found")); Assert.Equal(9d,Convert.ToDouble(record.GetMember("fallback")));
    }
    [Fact]
    public async Task LoaderMergeCycleCollisionAndTraversal()
    {
        var dir = Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\fixtures", Guid.NewGuid().ToString("N")); Directory.CreateDirectory(dir);
        await File.WriteAllTextAsync(Path.Combine(dir,"connections.yaml"), "params: { x: 1 }\nconnections: { broker: { type: mqtt } }");
        var file = Path.Combine(dir,"flow.yaml");
        await File.WriteAllTextAsync(file,"schema: 1\nname: test\ninclude: [connections.yaml]\nparams: { x: 2 }\nnodes: [{ id: n, type: script }]");
        var loader = new FlowLoader(dir); var flow = await loader.LoadAsync(file);
        Assert.Equal(2, flow.Files.Count); Assert.Single(flow.Connections); Assert.Single(flow.Nodes); Assert.Equal(2d,flow.Parameters["x"]);
        await File.WriteAllTextAsync(file,"schema: 1\ninclude: [flow.yaml]"); await Assert.ThrowsAsync<InvalidDataException>(() => loader.LoadAsync(file));
        await File.WriteAllTextAsync(file,"schema: 1\ninclude: [../outside.yaml]"); await Assert.ThrowsAsync<InvalidDataException>(() => loader.LoadAsync(file));
        await File.WriteAllTextAsync(file,"schema: 1\nnodes: [{id: n}, {id: n}]"); await Assert.ThrowsAsync<InvalidDataException>(() => loader.LoadAsync(file));
    }
}
