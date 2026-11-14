using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

public sealed class RuntimeTests
{
    [Fact]
    public async Task BlockMailboxAndDrainWaitForSequentialDownstreamCompletion()
    {
        var entered = RuntimeTestSupport.Signal();
        var release = RuntimeTestSupport.Signal();
        var values = new List<int>();
        var active = 0;
        await using var runtime = RuntimeTestSupport.Runtime([RuntimeTestSupport.Node("sink", "fake", capacity: 1)], context =>
            new TestNode(async (message, ct) =>
            {
                Assert.Equal(1, Interlocked.Increment(ref active));
                if (RuntimeTestSupport.Number(message) == 1) { entered.SetResult(); await release.Task.WaitAsync(ct); }
                values.Add(RuntimeTestSupport.Number(message));
                Interlocked.Decrement(ref active);
            }));
        await runtime.StartAsync();
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(1));
        await entered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(2));
        var blocked = runtime.InjectAsync("sink", RuntimeTestSupport.Message(3));
        Assert.False(blocked.IsCompleted);
        var drain = runtime.DrainAsync();
        Assert.False(drain.IsCompleted);
        release.SetResult();
        await blocked.WaitAsync(RuntimeTestSupport.Timeout);
        await drain.WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal([1, 2, 3], values);
    }

    [Fact]
    public async Task DropOldestHasKnownDeliveriesAndAccountsDroppedWork()
    {
        var entered = RuntimeTestSupport.Signal();
        var release = RuntimeTestSupport.Signal();
        var values = new List<int>();
        await using var runtime = RuntimeTestSupport.Runtime([RuntimeTestSupport.Node("sink", "fake", capacity: 2, policy: MailboxPolicy.DropOldest)], _ =>
            new TestNode(async (message, ct) =>
            {
                if (RuntimeTestSupport.Number(message) == 1) { entered.SetResult(); await release.Task.WaitAsync(ct); }
                values.Add(RuntimeTestSupport.Number(message));
            }));
        await runtime.StartAsync();
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(1));
        await entered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        for (var n = 2; n <= 5; n++) await runtime.InjectAsync("sink", RuntimeTestSupport.Message(n));
        Assert.Equal(2, runtime.DroppedCount);
        Assert.False(runtime.DrainAsync().IsCompleted);
        release.SetResult();
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal([1, 4, 5], values);
    }

    [Fact]
    public async Task FanoutOwnsJsonAndPropertiesButSharesReadonlyBinary()
    {
        var aChanged = RuntimeTestSupport.Signal();
        var seen = new ConcurrentQueue<FlowMessage>();
        byte[] bytes = [1, 2, 3];
        await using var runtime = RuntimeTestSupport.Runtime([
            RuntimeTestSupport.Node("input", "inject", ["a", "b"]),
            RuntimeTestSupport.Node("a", "fake"), RuntimeTestSupport.Node("b", "fake")], context => context.Definition.Id switch
            {
                "a" => new TestNode((message, _) =>
                {
                    message.Properties["nested"]!["value"] = 99;
                    if (message.Payload is JsonPayload json) json.Value!["value"] = 99;
                    aChanged.TrySetResult();
                    return ValueTask.CompletedTask;
                }),
                "b" => new TestNode(async (message, ct) => { await aChanged.Task.WaitAsync(ct); seen.Enqueue(message); }),
                _ => null
            });
        await runtime.StartAsync();
        var original = new FlowMessage { Payload = new JsonPayload(new JsonObject { ["value"] = 1 }), Properties = new() { ["nested"] = new JsonObject { ["value"] = 1 } } };
        await runtime.InjectAsync("input", original);
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.True(seen.TryDequeue(out var first));
        Assert.Equal(1, first.Properties["nested"]!["value"]!.GetValue<int>());
        Assert.Equal(1, ((JsonPayload)first.Payload).Value!["value"]!.GetValue<int>());
        Assert.Equal(1, original.Properties["nested"]!["value"]!.GetValue<int>());
        await runtime.InjectAsync("input", original with { Payload = new BinaryPayload(bytes) });
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.True(seen.TryDequeue(out var second));
        Assert.True(((BinaryPayload)second.Payload).Value.Equals(new ReadOnlyMemory<byte>(bytes)));
    }

    [Fact]
    public async Task InjectionIsClonedBeforeBlockedWriteAndSendSnapshotsAllBranches()
    {
        var entered = RuntimeTestSupport.Signal();
        var release = RuntimeTestSupport.Signal();
        FlowMessage? result = null;
        await using var runtime = RuntimeTestSupport.Runtime([RuntimeTestSupport.Node("sink", "fake", capacity: 1)], _ =>
            new TestNode(async (message, ct) =>
            {
                if (RuntimeTestSupport.Number(message) == 1) { entered.SetResult(); await release.Task.WaitAsync(ct); }
                result = message;
            }));
        await runtime.StartAsync();
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(1));
        await entered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(2));
        var third = RuntimeTestSupport.Message(3) with { Properties = new() { ["v"] = 3 } };
        var write = runtime.InjectAsync("sink", third);
        Assert.False(write.IsCompleted);
        third.Properties["v"] = 100;
        release.SetResult();
        await write.WaitAsync(RuntimeTestSupport.Timeout);
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(3, result!.Properties["v"]!.GetValue<int>());
    }

    [Fact]
    public async Task SendSnapshotsBranchesBeforeWaitingAndDrainIncludesDownstream()
    {
        var sinkEntered = RuntimeTestSupport.Signal();
        var sinkRelease = RuntimeTestSupport.Signal();
        var sending = RuntimeTestSupport.Signal();
        FlowMessage? branch = null;
        await using var runtime = RuntimeTestSupport.Runtime([
            RuntimeTestSupport.Node("source", "fake", ["a", "b"]),
            RuntimeTestSupport.Node("a", "fake", capacity: 1), RuntimeTestSupport.Node("b", "fake")], context => context.Definition.Id switch
            {
                "source" => new TestNode(async (message, ct) =>
                {
                    var delivery = context.SendAsync(0, message, ct);
                    message.Properties["v"] = 99;
                    ((JsonPayload)message.Payload).Value!["n"] = 99;
                    sending.TrySetResult();
                    await delivery;
                }),
                "a" => new TestNode(async (_, ct) => { sinkEntered.TrySetResult(); await sinkRelease.Task.WaitAsync(ct); }),
                "b" => new TestNode((message, _) => { branch = message; return ValueTask.CompletedTask; }),
                _ => null
            });
        await runtime.StartAsync();
        await runtime.InjectAsync("a", RuntimeTestSupport.Message(0));
        await sinkEntered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        await runtime.InjectAsync("a", RuntimeTestSupport.Message(0)); // full while first is being processed
        await runtime.InjectAsync("source", RuntimeTestSupport.Message(1) with { Properties = new() { ["v"] = 1 } });
        await sending.Task.WaitAsync(RuntimeTestSupport.Timeout);
        var drain = runtime.DrainAsync();
        Assert.False(drain.IsCompleted);
        Assert.Null(branch); // delivery is blocked at a, but both clones already exist
        sinkRelease.SetResult();
        await drain.WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(1, branch!.Properties["v"]!.GetValue<int>());
        Assert.Equal(1, RuntimeTestSupport.Number(branch));
    }

    [Fact]
    public async Task MaxHopsRoutesSanitizedErrorAndCatchDoesNotLoop()
    {
        FlowMessage? caught = null;
        var catchCount = 0;
        await using var runtime = RuntimeTestSupport.Runtime([
            RuntimeTestSupport.Node("loop", "inject", ["loop"]),
            RuntimeTestSupport.Node("catch", "catch", ["sink"]) with { Settings = new() { ["scope"] = new JsonArray("loop") } },
            RuntimeTestSupport.Node("sink", "fake")], context => context.Definition.Id == "sink" ? new TestNode((message, _) =>
            {
                caught = message; Interlocked.Increment(ref catchCount);
                throw new InvalidOperationException("secret payload password");
            }) : null, maxHops: 3);
        await runtime.StartAsync();
        await runtime.InjectAsync("loop", RuntimeTestSupport.Message(1));
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(1, catchCount);
        Assert.Equal("MAX_HOPS", caught!.Error!.Code);
        Assert.Equal("loop", caught.Error.NodeId);
        Assert.DoesNotContain("secret", caught.Error.Message);
    }

    [Fact]
    public async Task NodeFailuresRecoverScopedCatchesAndInvalidPortIsSanitized()
    {
        var errors = new List<MessageError>();
        var good = 0;
        var wrong = 0;
        await using var runtime = RuntimeTestSupport.Runtime([
            RuntimeTestSupport.Node("source", "fake"),
            RuntimeTestSupport.Node("catch", "catch", ["sink"]) with { Settings = new() { ["scope"] = new JsonArray("source") } },
            RuntimeTestSupport.Node("unrelated", "catch", ["wrong"]) with { Settings = new() { ["scope"] = new JsonArray("other") } },
            RuntimeTestSupport.Node("sink", "fake"), RuntimeTestSupport.Node("wrong", "fake")], context => context.Definition.Id switch
            {
                "source" => new TestNode(async (message, ct) =>
                {
                    switch (RuntimeTestSupport.Number(message))
                    {
                        case 1: throw new InvalidOperationException("secret token");
                        case 2: await context.SendAsync(10, message, ct); break;
                        default: Interlocked.Increment(ref good); break;
                    }
                }),
                "sink" => new TestNode((message, _) => { errors.Add(message.Error!); return ValueTask.CompletedTask; }),
                "wrong" => new TestNode((_, _) => { Interlocked.Increment(ref wrong); return ValueTask.CompletedTask; }),
                _ => null
            });
        await runtime.StartAsync();
        for (var n = 1; n <= 3; n++) await runtime.InjectAsync("source", RuntimeTestSupport.Message(n));
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(1, good);
        Assert.Equal(0, wrong);
        Assert.Equal(["NODE_ERROR", "INVALID_PORT"], errors.Select(e => e.Code));
        Assert.All(errors, error => Assert.DoesNotContain("secret", error.Message));
    }

    [Fact]
    public async Task ShutdownCancelsBlockedWritersWorkersAndDrains()
    {
        var entered = RuntimeTestSupport.Signal();
        var never = RuntimeTestSupport.Signal();
        await using var runtime = RuntimeTestSupport.Runtime([RuntimeTestSupport.Node("sink", "fake", capacity: 1)], _ =>
            new TestNode(async (_, ct) => { entered.TrySetResult(); await never.Task.WaitAsync(ct); }));
        await runtime.StartAsync();
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(1));
        await entered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(2));
        var blocked = runtime.InjectAsync("sink", RuntimeTestSupport.Message(3));
        Assert.False(blocked.IsCompleted);
        var dispose = runtime.DisposeAsync().AsTask();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => blocked);
        await dispose.WaitAsync(RuntimeTestSupport.Timeout);
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
    }

    [Fact]
    public async Task CallerCancellationReleasesPendingWriteWithoutCancellingRuntime()
    {
        var entered = RuntimeTestSupport.Signal();
        var release = RuntimeTestSupport.Signal();
        var count = 0;
        await using var runtime = RuntimeTestSupport.Runtime([RuntimeTestSupport.Node("sink", "fake", capacity: 1)], _ =>
            new TestNode(async (_, ct) => { entered.TrySetResult(); await release.Task.WaitAsync(ct); count++; }));
        await runtime.StartAsync();
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(1));
        await entered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(2));
        using var cancel = new CancellationTokenSource();
        var blocked = runtime.InjectAsync("sink", RuntimeTestSupport.Message(3), cancel.Token);
        Assert.False(blocked.IsCompleted);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => blocked);
        using var drainCancel = new CancellationTokenSource();
        var drain = runtime.DrainAsync(drainCancel.Token);
        drainCancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => drain);
        release.SetResult();
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(2, count);
    }

    [Fact]
    public async Task BuiltinsScriptsDebugAndStatusAreObservableWithoutAutomaticInjection()
    {
        var engine = new TestScriptEngine();
        await using var runtime = new FlowRuntime(RuntimeTestSupport.Flow([
            RuntimeTestSupport.Node("input", "inject", ["script"]), RuntimeTestSupport.Node("script", "script", ["status"]),
            RuntimeTestSupport.Node("status", "status", ["debug"]), RuntimeTestSupport.Node("debug", "debug"),
            RuntimeTestSupport.Node("comment", "comment")]), engine, NullLoggerFactory.Instance);
        var statuses = new List<NodeStatus>();
        FlowMessage? debug = null;
        runtime.StatusChanged += statuses.Add;
        runtime.StatusChanged += _ => throw new Exception("observer");
        runtime.DebugMessage += (_, _) => throw new Exception("observer");
        runtime.DebugMessage += (_, message) => debug = message;
        await runtime.StartAsync();
        await runtime.DrainAsync();
        Assert.Equal(0, runtime.DebugCount);
        Assert.Equal(1, engine.Compiles);
        await runtime.InjectAsync("input", RuntimeTestSupport.Message(1));
        await runtime.InjectAsync("comment", RuntimeTestSupport.Message(2));
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(1, runtime.DebugCount);
        Assert.Equal(1, engine.Executions);
        Assert.NotNull(debug);
        Assert.Contains(statuses, s => s.NodeId == "status" && s.State == "active");
        await runtime.DisposeAsync();
        Assert.Equal(1, engine.Disposals);
    }

    [Fact]
    public async Task UnsupportedConnectorsRefusedWithoutFactory()
    {
        await using var runtime = RuntimeTestSupport.Runtime([RuntimeTestSupport.Node("network", "mqtt")]);
        await Assert.ThrowsAsync<NotSupportedException>(() => runtime.StartAsync());
    }
}

internal static class RuntimeTestSupport
{
    public static TimeSpan Timeout => TimeSpan.FromSeconds(30);
    public static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    public static FlowMessage Message(int number) => new() { Payload = new JsonPayload(new JsonObject { ["n"] = number }) };
    public static int Number(FlowMessage message) => ((JsonPayload)message.Payload).Value!["n"]!.GetValue<int>();
    public static NodeDefinition Node(string id, string type, string[]? targets = null, int capacity = 16, MailboxPolicy policy = MailboxPolicy.Block) =>
        new() { Id = id, Type = type, MailboxCapacity = capacity, MailboxPolicy = policy,
            Wires = targets is null ? [] : [targets] };
    public static FlowDefinition Flow(NodeDefinition[] nodes, string name = "test") => new(name, nodes,
        new Dictionary<string, ConnectionDefinition>(), new(), []);
    public static FlowRuntime Runtime(NodeDefinition[] nodes, Func<INodeContext, INode?>? factory = null, int maxHops = 128) =>
        new(Flow(nodes), new TestScriptEngine(), NullLoggerFactory.Instance, overrideFactory: factory, maxHops: maxHops);
}

internal sealed class TestNode(Func<FlowMessage, CancellationToken, ValueTask> receive) : INode
{
    public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => receive(message, ct);
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

/// <summary>Exercises the immutable Core script adapter contract, not a production interpreter.</summary>
internal sealed class TestScriptEngine : IScriptEngine
{
    public string Language => "qbsharp";
    public int Compiles;
    public int Executions;
    public int Disposals;
    public ValueTask<IScriptNode> CompileAsync(NodeDefinition definition, INodeContext context, CancellationToken ct = default)
    { Interlocked.Increment(ref Compiles); return ValueTask.FromResult<IScriptNode>(new Script(this, context)); }
    private sealed class Script(TestScriptEngine engine, INodeContext context) : IScriptNode
    {
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default)
        {
            Interlocked.Increment(ref engine.Executions);
            message.Properties["scriptVisits"] = (message.Properties["scriptVisits"]?.GetValue<int>() ?? 0) + 1;
            return context.SendAsync(0, message, ct);
        }
        public ValueTask DisposeAsync() { Interlocked.Increment(ref engine.Disposals); return ValueTask.CompletedTask; }
    }
}
