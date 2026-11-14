using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit.Abstractions;

namespace FlowSharp.Tests;

public sealed class RealSoakTests(ITestOutputHelper output)
{
    [Fact]
    [Trait("Category", "Soak")]
    public Task RealQBSharpHundredThousandMessagesFiveNodesIntervalMemory() => RunAsync(100_000, 10_000);

    [Fact]
    [Trait("Category", "ExtendedSoak")]
    public Task RealQBSharpMillionMessagesFiveNodesIntervalMemory() => RunAsync(1_000_000, 100_000);

    private async Task RunAsync(int total, int interval)
    {
        long delivered = 0, sum = 0, errors = 0;
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        using var process = Process.GetCurrentProcess();
        var watch = Stopwatch.StartNew();
        var samples = new List<MemorySample>();
        var allocatedBefore = GC.GetTotalAllocatedBytes(true);
        var engine = new CountingEngine();
        void Sample(string phase, int count, bool force = false)
        {
            if (force) { GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect(); }
            process.Refresh();
            samples.Add(new(phase, count, Interlocked.Read(ref delivered), watch.ElapsedMilliseconds,
                GC.GetTotalMemory(false), process.WorkingSet64, GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2)));
        }
        Sample("before", 0, true);
        var nodes = new[]
        {
            RuntimeTestSupport.Node("in", "inject", ["a"], 64),
            RuntimeTestSupport.Node("a", "script", ["b"], 64),
            RuntimeTestSupport.Node("b", "script", ["c"], 64),
            RuntimeTestSupport.Node("c", "script", ["out"], 64),
            RuntimeTestSupport.Node("out", "debug", capacity: 64)
        };
        nodes = nodes.Select(n => n.Type == "script" ? n with
        {
            Code = "Set(msg.Payload, \"value\", Get(msg.Payload, \"value\", 0) + 1)\nSend(1, msg)",
            CodeSource = new("<soak-yaml>", 1, 1)
        } : n).ToArray();
        long dropped;
        await using (var runtime = new FlowRuntime(RuntimeTestSupport.Flow(nodes), engine, NullLoggerFactory.Instance,
            overrideFactory: c => c.Definition.Id == "out" ? new TestNode((m, _) =>
            {
                Interlocked.Add(ref sum, (long)((JsonPayload)m.Payload).Value!["value"]!.GetValue<double>());
                Interlocked.Increment(ref delivered);
                return ValueTask.CompletedTask;
            }) : null))
        {
            runtime.StatusChanged += s => { if (s.State == "error") Interlocked.Increment(ref errors); };
            await runtime.StartAsync(deadline.Token);
            Sample("initialized", 0, true);
            for (var n = 0; n < total; n++)
            {
                await runtime.InjectAsync("in", new FlowMessage { Payload = new JsonPayload(new JsonObject { ["value"] = n }) }, deadline.Token);
                if ((n + 1) % interval == 0)
                {
                    await runtime.DrainAsync(deadline.Token);
                    Sample("interval-drained", n + 1);
                }
            }
            await runtime.DrainAsync(deadline.Token);
            Sample("completed", total);
            Sample("completed-after-gc", total, true);
            dropped = runtime.DroppedCount;
        }
        Sample("disposed-after-gc", total, true);
        var dir = @"D:\Dev\BuildArtifacts\FlowSharp\reports";
        Directory.CreateDirectory(dir);
        var report = Path.Combine(dir, $"gate1-real-qbsharp-soak-{total}-{DateTime.UtcNow:yyyyMMdd-HHmmss}-{Guid.NewGuid():N}.json");
#if DEBUG
        const string configuration = "Debug";
#else
        const string configuration = "Release";
#endif
        await File.WriteAllTextAsync(report, JsonSerializer.Serialize(new
        {
            engine = "QBSharp.Core 0.7.0-alpha.4 (actual interpreter; counting wrapper only)",
            utc = DateTimeOffset.UtcNow, configuration, framework = Environment.Version.ToString(), processId = Environment.ProcessId,
            nodes = 5, capacity = 64, policy = "block", messages = total, interval,
            scriptCalls = engine.Executions, compiledScripts = engine.Compiles, disposedScripts = engine.Disposals,
            delivered, sum, errors, dropped, elapsedMs = watch.ElapsedMilliseconds,
            allocatedBytes = GC.GetTotalAllocatedBytes(true) - allocatedBefore,
            stableMemoryClaim = false,
            measurementNotes = "Synthetic JSON; inject -> three real scripts -> counting sink. No network or persistent Context. Every interval sampled after drain without forcing GC. Labeled baseline/end samples force GC. Process memory includes test runner/JIT/native memory; run one filtered test for isolation. Elapsed includes setup, interval drains and forced GC, not a production throughput claim.",
            samples
        }, new JsonSerializerOptions { WriteIndented = true }), deadline.Token);
        output.WriteLine("Real interpreter memory evidence: " + report);
        output.WriteLine($"Delivered={delivered}; calls={engine.Executions}; errors={errors}; dropped={dropped}; elapsed={watch.ElapsedMilliseconds}ms");
        foreach (var s in samples)
            output.WriteLine($"{s.Phase}: messages={s.Count}, delivered={s.Delivered}, managed={s.ManagedBytes}, workingSet={s.WorkingSetBytes}");
        Assert.Equal(total, delivered);
        Assert.Equal((long)total * (total - 1) / 2 + 3L * total, sum);
        Assert.Equal(0, errors);
        Assert.Equal(0, dropped);
        Assert.Equal(total * 3L, engine.Executions);
        Assert.Equal(3, engine.Compiles);
        Assert.Equal(3, engine.Disposals);
        Assert.Equal(total / interval, samples.Count(s => s.Phase == "interval-drained"));
    }

    private sealed record MemorySample(string Phase, int Count, long Delivered, long ElapsedMs,
        long ManagedBytes, long WorkingSetBytes, int Gen0, int Gen1, int Gen2);

    private sealed class CountingEngine : IScriptEngine
    {
        private readonly QBSharpEngine actual = new();
        public string Language => actual.Language;
        public long Compiles, Executions, Disposals;
        public async ValueTask<IScriptNode> CompileAsync(NodeDefinition definition, INodeContext context, CancellationToken ct = default)
        {
            var script = await actual.CompileAsync(definition, context, ct);
            Interlocked.Increment(ref Compiles);
            return new CountingScript(this, script);
        }
        private sealed class CountingScript(CountingEngine owner, IScriptNode actual) : IScriptNode
        {
            public async ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default)
            {
                await actual.OnMessageAsync(message, ct);
                Interlocked.Increment(ref owner.Executions);
            }
            public async ValueTask DisposeAsync()
            {
                await actual.DisposeAsync();
                Interlocked.Increment(ref owner.Disposals);
            }
        }
    }
}
