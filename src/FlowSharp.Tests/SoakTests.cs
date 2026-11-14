using System.Diagnostics;
using System.Text.Json;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit.Abstractions;

namespace FlowSharp.Tests;

public sealed class SoakTests(ITestOutputHelper output)
{
    [Fact]
    [Trait("Category", "Soak")]
    public async Task HundredThousandMessagesThroughFiveBoundedNodesWithExternalMemoryEvidence()
    {
        const int total = 100_000;
        const int interval = 10_000;
        var engine = new TestScriptEngine();
        long sinkCount = 0;
        long sum = 0;
        long malformed = 0;
        var elapsed = Stopwatch.StartNew();
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        using var process = Process.GetCurrentProcess();
        var snapshots = new List<MemorySnapshot>();
        void Sample(string phase, int injected)
        {
            process.Refresh();
            snapshots.Add(new(phase, injected, Interlocked.Read(ref sinkCount), elapsed.ElapsedMilliseconds,
                GC.GetTotalMemory(false), process.WorkingSet64, GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2)));
        }
        void ForceGc()
        {
            GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        }

        Sample("baseline-before-forced-gc", 0);
        ForceGc();
        Sample("baseline-after-forced-gc", 0);
        await using (var runtime = new FlowRuntime(RuntimeTestSupport.Flow([
            RuntimeTestSupport.Node("input", "inject", ["s1"], 64),
            RuntimeTestSupport.Node("s1", "script", ["s2"], 64),
            RuntimeTestSupport.Node("s2", "script", ["s3"], 64),
            RuntimeTestSupport.Node("s3", "script", ["sink"], 64),
            RuntimeTestSupport.Node("sink", "test-sink", capacity: 64)]), engine, NullLoggerFactory.Instance,
            overrideFactory: context => context.Definition.Id == "sink" ? new TestNode((message, _) =>
            {
                if (message.Hops != 4 || message.Properties["scriptVisits"]?.GetValue<int>() != 3 || message.Error is not null)
                    Interlocked.Increment(ref malformed);
                Interlocked.Add(ref sum, RuntimeTestSupport.Number(message));
                Interlocked.Increment(ref sinkCount);
                return ValueTask.CompletedTask;
            }) : null))
        {
            await runtime.StartAsync(deadline.Token);
            for (var n = 0; n < total; n++)
            {
                await runtime.InjectAsync("input", RuntimeTestSupport.Message(n), deadline.Token);
                if ((n + 1) % interval == 0)
                {
                    await runtime.DrainAsync(deadline.Token);
                    Sample("interval-quiescent", n + 1);
                }
            }
            await runtime.DrainAsync(deadline.Token);
            Sample("completed-before-forced-gc", total);
            ForceGc();
            Sample("completed-after-forced-gc", total);
            Assert.Equal(0, runtime.DroppedCount);
        }
        Sample("disposed-before-forced-gc", total);
        ForceGc();
        Sample("disposed-after-forced-gc", total);

        var reportDirectory = ReportDirectory();
        Directory.CreateDirectory(reportDirectory);
        var report = Path.Combine(reportDirectory, $"runtime-soak-{DateTime.UtcNow:yyyyMMddTHHmmssfffffffZ}-{Guid.NewGuid():N}.json");
        await File.WriteAllTextAsync(report, JsonSerializer.Serialize(new
        {
            schemaVersion = 1, utc = DateTime.UtcNow, framework = System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription,
            processId = Environment.ProcessId, nodes = 5, capacityPerNode = 64, messages = total, interval,
            scriptEngine = "Core-contract fake adapter (three branch-owned JSON transformations); not QBSharp interpreter",
            sinkCount, sum, malformed, compiledScripts = engine.Compiles, scriptExecutions = engine.Executions,
            elapsedMilliseconds = elapsed.ElapsedMilliseconds, stableMemoryClaim = false,
            measurementNotes = "GC.GetTotalMemory(false) and refreshed Process.WorkingSet64. Interval samples after drain. No memory plateau assertion; inspect the evidence across repeated isolated runs.",
            snapshots
        }, new JsonSerializerOptions { WriteIndented = true }), deadline.Token);
        output.WriteLine("Memory evidence: " + report);
        output.WriteLine($"Sink={sinkCount}; scripts={engine.Executions}; elapsed={elapsed.ElapsedMilliseconds}ms");
        foreach (var sample in snapshots)
            output.WriteLine($"{sample.Phase} injected={sample.Injected} delivered={sample.Delivered} managed={sample.ManagedBytes} workingSet={sample.WorkingSetBytes}");
        Assert.Equal(total, sinkCount);
        Assert.Equal((long)total * (total - 1) / 2, sum);
        Assert.Equal(0, malformed);
        Assert.Equal(3, engine.Compiles);
        Assert.Equal(total * 3, engine.Executions);
        Assert.Equal(3, engine.Disposals);
        Assert.Equal(10, snapshots.Count(s => s.Phase == "interval-quiescent"));
        Assert.True(File.Exists(report));
    }

    private static string ReportDirectory()
    {
        // The immutable Directory.Build.props relocates assemblies under BuildArtifacts/FlowSharp.
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
            if (directory.Name.Equals("FlowSharp", StringComparison.OrdinalIgnoreCase)
                && directory.Parent?.Name.Equals("BuildArtifacts", StringComparison.OrdinalIgnoreCase) == true)
                return Path.Combine(directory.FullName, "reports");
        return Path.Combine(Path.GetTempPath(), "BuildArtifacts", "FlowSharp", "reports");
    }
    private sealed record MemorySnapshot(string Phase, int Injected, long Delivered, long ElapsedMilliseconds,
        long ManagedBytes, long WorkingSetBytes, int Gen0Collections, int Gen1Collections, int Gen2Collections);
}
