using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using CodeSharp;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.CodeSharp;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

public sealed class ScriptStepYamlTests
{
    private static string Source(string language) => language == "matsharp"
        ? "s = s + u * dt; out = s + resumed;" : "s = s + u * dt\nout = s + resumed";
    private static string Yaml(string language, int period = 100) => $$"""
        schema: 2
        name: step-yaml
        time: enable
        nodes:
          - id: calc
            type: script-step
            language: {{language}}
            inputs: [u]
            outputs: [out]
            periodMs: {{period}}
            state: {s: 0.0}
            code: |
              {{Source(language).Replace("\n", "\n      ")}}
          - {id: scope, type: debug}
        edges:
          - {id: result, from: calc, to: scope}
        """;

    private static async Task<FlowDefinition> Load(string yaml)
    {
        var root = Path.Combine("D:/Dev/BuildArtifacts/FlowSharp/ScriptStepYamlTests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(root, "flows"));
        Directory.CreateDirectory(Path.Combine(root, "secrets"));
        await File.WriteAllTextAsync(Path.Combine(root, "flows/flow.yaml"), yaml);
        return await new FlowLoader(Path.Combine(root, "flows"), Path.Combine(root, "secrets")).LoadAsync("flow.yaml");
    }
    private static FlowRuntime Runtime(FlowDefinition flow, FlowClock clock) => new(flow, new QBSharpEngine(), NullLoggerFactory.Instance,
        clock: clock, overrideFactory: new ScriptStepNodeFactory().Create);
    private static FlowMessage Input(double value) => new() { Port = "u", Payload = new JsonPayload(JsonValue.Create(value)) };

    [Theory]
    [InlineData("pysharp")]
    [InlineData("matsharp")]
    [InlineData("qbsharp")]
    public async Task Yaml_uses_production_factory_and_time_participation_latches_inputs(string language)
    {
        var flow = await Load(Yaml(language));
        await using var runtime = Runtime(flow, FlowClock.Simulated(DateTimeOffset.UnixEpoch));
        var values = new List<(DateTimeOffset?, double)>();
        runtime.DebugMessage += (_, message) => values.Add((message.LogicalTime, ((JsonPayload)message.Payload).Value!.GetValue<double>()));
        await runtime.StartAsync();
        await runtime.InjectAsync("calc", Input(1));
        await runtime.AdvanceByAsync(TimeSpan.Zero);
        Assert.Single(values);
        Assert.Equal(0, values[0].Item2);
        runtime.SetTimeParticipation("calc", TimeParticipation.Disable);
        await runtime.InjectAsync("calc", Input(5));
        await runtime.AdvanceByAsync(TimeSpan.FromMilliseconds(300));
        Assert.Single(values);
        runtime.SetTimeParticipation("calc", TimeParticipation.Enable);
        await runtime.AdvanceByAsync(TimeSpan.FromMilliseconds(100));
        Assert.Equal(2, values.Count);
        Assert.Equal(DateTimeOffset.UnixEpoch.AddMilliseconds(400), values[1].Item1);
        Assert.Equal(3.0, values[1].Item2, 12); // dt=.4, u=5, resumed=1; disabled state was preserved.
    }

    [Theory]
    [InlineData("pysharp")]
    [InlineData("matsharp")]
    [InlineData("qbsharp")]
    public async Task Flow_level_disable_is_inherited_and_runtime_override_enables_script(string language)
    {
        var flow = await Load(Yaml(language).Replace("time: enable", "time: disable", StringComparison.Ordinal));
        await using var runtime = Runtime(flow, FlowClock.Simulated(DateTimeOffset.UnixEpoch));
        var count = 0;
        runtime.DebugMessage += (_, _) => count++;
        await runtime.StartAsync();
        Assert.Equal(TimeParticipation.Disable, runtime.GetTimeParticipation("calc"));
        await runtime.AdvanceByAsync(TimeSpan.FromMilliseconds(300));
        Assert.Equal(0, count);
        runtime.SetTimeParticipation("calc", TimeParticipation.Enable);
        await runtime.AdvanceByAsync(TimeSpan.FromMilliseconds(100));
        Assert.Equal(1, count);
    }

    [Theory]
    [InlineData("pysharp")]
    [InlineData("matsharp")]
    [InlineData("qbsharp")]
    public async Task Real_clock_script_progresses_on_scheduled_grid(string language)
    {
        var flow = await Load(Yaml(language, 20));
        await using var runtime = Runtime(flow, FlowClock.Real());
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var times = new ConcurrentQueue<DateTimeOffset>();
        var values = new ConcurrentQueue<double>();
        runtime.DebugMessage += (_, message) =>
        {
            times.Enqueue(message.LogicalTime!.Value);
            var value = ((JsonPayload)message.Payload).Value!.GetValue<double>();
            values.Enqueue(value);
            if (times.Count >= 3 && value > 0) done.TrySetResult();
        };
        await runtime.StartAsync();
        await runtime.InjectAsync("calc", Input(5));
        await done.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Contains(values, value => value > 0);
        await runtime.StopAsync();
        var instants = times.Take(3).ToArray();
        Assert.Equal(3, instants.Length);
        Assert.Equal(TimeSpan.FromMilliseconds(20), instants[1] - instants[0]);
        Assert.Equal(TimeSpan.FromMilliseconds(20), instants[2] - instants[1]);
    }

    [Theory]
    [InlineData("periodMs: 100", "periodMs: 0")]
    [InlineData("periodMs: 100", "periodMs: 1.5")]
    [InlineData("state: {s: 0.0}", "state: [0]")]
    [InlineData("state: {s: 0.0}", "state: {s: text}")]
    [InlineData("state: {s: 0.0}", "state: {out: 0.0}")]
    [InlineData("state: {s: 0.0}", "state: {U: 0.0}")]
    [InlineData("inputs: [u]", "inputs: [dt]")]
    [InlineData("inputs: [u]", "inputs: [in]")]
    [InlineData("language: pysharp", "language: csharp")]
    public async Task Loader_rejects_invalid_step_contracts_with_source_diagnostics(string before, string after)
    {
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Load(Yaml("pysharp").Replace(before, after, StringComparison.Ordinal)));
        Assert.Equal("SCHEMA", error.Code);
        Assert.EndsWith("flow.yaml", error.Location.File);
        Assert.True(error.Location.Line > 0);
    }

    [Theory]
    [InlineData("pysharp")]
    [InlineData("matsharp")]
    [InlineData("qbsharp")]
    public async Task Manager_sessions_share_program_but_not_script_state_or_clock(string language)
    {
        var flow = await Load(Yaml(language));
        await using var manager = new FlowSessionManager(new QBSharpEngine(), NullLoggerFactory.Instance);
        var factory = new ScriptStepNodeFactory();
        var first = manager.Create("first", flow, new() { Clock = FlowClock.Simulated(DateTimeOffset.UnixEpoch), NodeFactory = factory.Create });
        var second = manager.Create("second", flow, new() { Clock = FlowClock.Simulated(DateTimeOffset.UnixEpoch), NodeFactory = factory.Create });
        var a = new List<double>(); var b = new List<double>();
        first.DebugMessage += (_, message) => a.Add(((JsonPayload)message.Payload).Value!.GetValue<double>());
        second.DebugMessage += (_, message) => b.Add(((JsonPayload)message.Payload).Value!.GetValue<double>());
        await first.StartAsync(); await second.StartAsync();
        await first.InjectAsync("calc", Input(1)); await second.InjectAsync("calc", Input(5));
        await first.AdvanceByAsync(TimeSpan.FromMilliseconds(200));
        await second.AdvanceByAsync(TimeSpan.FromMilliseconds(200));
        Assert.Equal(.2, a[^1], 12); Assert.Equal(1.0, b[^1], 12);
        await first.PauseAsync();
        await second.AdvanceByAsync(TimeSpan.FromMilliseconds(100));
        Assert.Equal(.2, a[^1], 12); Assert.Equal(1.5, b[^1], 12);
        Assert.Equal(DateTimeOffset.UnixEpoch.AddMilliseconds(200), first.Now);
        Assert.Equal(DateTimeOffset.UnixEpoch.AddMilliseconds(300), second.Now);
    }

    [Fact]
    public void Production_capabilities_do_not_claim_python_or_matlab_interruption()
    {
        var factory = new ScriptStepNodeFactory();
        Assert.False(factory.Capabilities("pysharp").HasFlag(LanguageCapabilities.Cancellation));
        Assert.False(factory.Capabilities("matsharp").HasFlag(LanguageCapabilities.Cancellation));
        Assert.True(factory.Capabilities("qbsharp").HasFlag(LanguageCapabilities.Cancellation));
    }
}
