using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.CodeSharp;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

/// <summary>Keeps <c>samples/</c> honest: every sample loads, and each one produces what its comments and the samples README say.</summary>
public sealed class SamplesTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    // The samples live next to src/, so the root is found from this source file, not from the build output.
    private static string Projects([CallerFilePath] string source = "") =>
        Path.GetFullPath(Path.Combine(Path.GetDirectoryName(source)!, "..", "..", "samples", "projects"));

    public static IEnumerable<object[]> AllSamples() =>
        Directory.GetDirectories(Projects()).Select(d => new object[] { Path.GetFileName(d) }).OrderBy(x => (string)x[0], StringComparer.Ordinal);

    private static async Task<FlowDefinition> Load(string name)
    {
        var dir = Path.Combine(Projects(), name);
        return await new FlowLoader(dir, Path.Combine(Path.GetTempPath(), "flowsharp-no-secrets")).LoadAsync("flow.yaml");
    }

    private sealed record Seen(string Node, FlowMessage Message, TimeSpan At);

    private static async Task<List<Seen>> Run(string name, double seconds, params (double At, string Node, TimeParticipation Value)[] changes)
    {
        var seen = new ConcurrentBag<Seen>();
        await using var runtime = new FlowRuntime(await Load(name), new QBSharpEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(Start),
            overrideFactory: new ScriptStepNodeFactory().Create);
        runtime.DebugMessage += (node, message) => seen.Add(new(node, message, (message.LogicalTime ?? Start) - Start));
        await runtime.StartAsync();
        foreach (var change in changes.OrderBy(c => c.At))
        {
            await runtime.AdvanceAsync(Start.AddSeconds(change.At));
            runtime.SetTimeParticipation(change.Node, change.Value);
        }
        await runtime.AdvanceAsync(Start.AddSeconds(seconds));
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        return seen.OrderBy(s => s.At).ThenBy(s => s.Node, StringComparer.Ordinal).ToList();
    }

    private static JsonObject Json(Seen s) => ((JsonPayload)s.Message.Payload).Value!.AsObject();
    private static double Number(Seen s) => ((JsonPayload)s.Message.Payload).Value!.GetValue<double>();

    [Theory]
    [MemberData(nameof(AllSamples))]
    public async Task Every_sample_loads_and_has_a_valid_graph(string name)
    {
        var flow = await Load(name);
        Assert.NotEmpty(flow.Nodes);
        Assert.NotEmpty(FlowGraph.Resolve(flow));
        Assert.All(flow.Nodes, n => Assert.Empty(n.Wires.SelectMany(w => w)));   // samples use schema 2: no wires
    }

    [Fact]
    public void The_samples_directory_has_exactly_the_samples_the_README_lists() =>
        Assert.Equal(["errors", "hello", "pid-loop", "ports", "script-loop", "time-participation"], AllSamples().Select(x => (string)x[0]).ToArray());

    [Fact]
    public async Task Hello_greets()
    {
        var seen = await Run("hello", 1);
        var message = Assert.Single(seen);
        Assert.Equal("result", message.Node);
        Assert.Equal("Hello, FlowSharp!", Json(message)["greeting"]!.GetValue<string>());
    }

    [Fact]
    public async Task Ports_route_by_named_output_into_named_input()
    {
        var seen = await Run("ports", 1);
        Assert.Equal(2, seen.Count);
        var hot = seen.Single(s => s.Message.Port == "a"); var cold = seen.Single(s => s.Message.Port == "b");
        Assert.Equal(("hot", 31.5), (Json(hot)["class"]!.GetValue<string>(), Json(hot)["t"]!.GetValue<double>()));
        Assert.Equal(("cold", 4.0), (Json(cold)["class"]!.GetValue<string>(), Json(cold)["t"]!.GetValue<double>()));
    }

    [Fact]
    public async Task Errors_are_routed_to_catch_and_the_flow_keeps_running()
    {
        var seen = await Run("errors", 1);
        Assert.Equal(42L, Json(seen.Single(s => s.Node == "result"))["doubled"]!.GetValue<long>());   // JSON integers are Int64
        var problem = seen.Single(s => s.Node == "problems").Message;
        Assert.Equal("double", problem.Error!.NodeId);
        Assert.False(string.IsNullOrEmpty(problem.Error.Code));
        Assert.Equal(1L, Json(new Seen("problems", problem, TimeSpan.Zero))["other"]!.GetValue<long>());   // the original message travels with the error
    }

    [Fact]
    public async Task Pid_loop_settles_on_the_setpoint_and_is_reproducible()
    {
        var first = await Run("pid-loop", 20);
        Assert.Equal(201, first.Count);                                                    // one output every 100 ms, 0 .. 20 s inclusive
        Assert.Equal(0.0, Number(first[0]));
        Assert.Equal(0.8653061770353885, Number(first[20]), 9);                            // t = 2 s, quoted in the README
        Assert.InRange(Number(first[^1]), 0.999, 1.0);
        Assert.Equal(first.Select(Number), (await Run("pid-loop", 20)).Select(Number));
    }

    [Fact]
    public async Task Script_loop_with_a_python_controller_and_a_matlab_plant_matches_the_native_loop()
    {
        var native = await Run("pid-loop", 20);
        var scripted = await Run("script-loop", 20);
        Assert.Equal(201, scripted.Count);
        Assert.Equal(native.Select(s => s.At), scripted.Select(s => s.At));
        for (var i = 0; i < native.Count; i++)
            Assert.True(Math.Abs(Number(native[i]) - Number(scripted[i])) <= 1e-10, $"sample {i}: native={Number(native[i]):R} script={Number(scripted[i]):R}");
        Assert.Equal(scripted.Select(Number), (await Run("script-loop", 20)).Select(Number));   // reproducible
    }

    [Fact]
    public async Task Time_participation_disabled_group_is_silent_and_the_enabled_one_runs()
    {
        var seen = await Run("time-participation", 3);
        Assert.Equal(31, seen.Count(s => s.Node == "a/scope"));
        Assert.DoesNotContain(seen, s => s.Node == "b/scope");
    }

    [Fact]
    public async Task Reenabling_a_component_at_run_time_resumes_on_its_grid_without_catch_up()
    {
        var seen = await Run("time-participation", 2, (1.0, "b/plant", TimeParticipation.Enable));
        var b = seen.Where(s => s.Node == "b/scope").ToList();
        Assert.Equal(10, b.Count);                                                          // 1.1 .. 2.0 s: nothing replayed for the first second
        Assert.Equal(TimeSpan.FromMilliseconds(1100), b[0].At);
        Assert.Equal(21, seen.Count(s => s.Node == "a/scope"));
    }
}
