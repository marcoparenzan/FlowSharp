using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

/// <summary>The reserved time port: an edge on it makes a time-driven component trigger-driven; a message there is an activation at the current instant.</summary>
public sealed class TimePortTests
{
    private static readonly DateTimeOffset T0 = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private readonly string root = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "TimePortTests", Guid.NewGuid().ToString("N"));
    public TimePortTests() { Directory.CreateDirectory(Path.Combine(root, "flows")); Directory.CreateDirectory(Path.Combine(root, "secrets")); }

    private async Task<FlowDefinition> Load(string yaml)
    {
        await File.WriteAllTextAsync(Path.Combine(root, "flows", "flow.yaml"), yaml);
        return await new FlowLoader(Path.Combine(root, "flows"), Path.Combine(root, "secrets")).LoadAsync("flow.yaml");
    }

    /// <summary>A time-driven probe, standing in for the built-in `first-order` type (a type the loader knows): logs each activation (instant, the trigger payload or null) and emits one message on <c>out</c> if asked to.</summary>
    private sealed class Probe(string id, ConcurrentQueue<(string Id, TimeEvent Time, JsonNode? Trigger)> log, TimeSpan? period, bool emit = false) : INode, IStepComponent
    {
        public JsonNode? InitialState => null;
        public TimeSpan? Period => period;
        public bool FirstActivation => period is not null;
        public ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
        {
            log.Enqueue((id, input.Time, input.Trigger?.Payload is JsonPayload p ? p.Value : null));
            return ValueTask.FromResult(new StepResult(null, emit ? [new StepOutput("out", new JsonPayload(JsonValue.Create(1)))] : []));
        }
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static FlowRuntime Runtime(FlowDefinition flow, ConcurrentQueue<(string, TimeEvent, JsonNode?)> log, TimeSpan? period, bool emit = false) =>
        new(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0),
            overrideFactory: c => c.Definition.Type == "first-order" ? new Probe(c.Definition.Id, log, period, emit) : null);

    [Fact]
    public async Task Without_an_edge_on_the_time_port_the_clock_drives_the_component()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: p, type: first-order, periodMs: 100, tauMs: 1000 }
            """);
        var log = new ConcurrentQueue<(string, TimeEvent, JsonNode?)>();
        await using var runtime = Runtime(flow, log, TimeSpan.FromMilliseconds(100));
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(11, log.Count);   // at 0, 100, ... 1000 ms
        Assert.All(log, entry => Assert.Null(entry.Item3));
    }

    [Fact]
    public async Task An_edge_on_the_time_port_replaces_the_clock_by_the_arriving_messages()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: src, type: inject, once: true, payload: { go: 7 } }
              - { id: p, type: first-order, periodMs: 100, tauMs: 1000 }
            edges:
              - { id: trigger, from: src, to: { node: p, port: time } }
            """);
        var log = new ConcurrentQueue<(string, TimeEvent, JsonNode?)>();
        await using var runtime = Runtime(flow, log, TimeSpan.FromMilliseconds(100));   // a period is declared, and ignored: the node is trigger-driven
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.FromSeconds(1));
        var only = Assert.Single(log);
        Assert.Equal(T0, only.Item2.Now);
        Assert.Equal(7L, only.Item3!["go"]!.GetValue<long>());   // the message that caused the activation travels with it
    }

    [Fact]
    public async Task One_output_can_trigger_several_components_a_multicast()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: src, type: inject, once: true, payload: 1 }
              - { id: a, type: first-order, periodMs: 100, tauMs: 1000 }
              - { id: b, type: first-order, periodMs: 100, tauMs: 1000 }
            edges:
              - { id: to-a, from: src, to: { node: a, port: time } }
              - { id: to-b, from: src, to: { node: b, port: time } }
            """);
        var log = new ConcurrentQueue<(string, TimeEvent, JsonNode?)>();
        await using var runtime = Runtime(flow, log, null);
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(["a", "b"], log.Select(l => l.Item1).OrderBy(x => x).ToArray());
    }

    [Fact]
    public async Task A_time_port_on_a_node_that_is_not_time_driven_is_refused_at_start()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: src, type: inject, once: true, payload: 1 }
              - { id: d, type: debug }
            edges:
              - { id: bad, from: src, to: { node: d, port: time } }
            """);
        await using var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => runtime.StartAsync());
        Assert.Equal("TIME_PORT", error.Code);
    }

    [Fact]
    public async Task The_name_time_cannot_be_declared_as_an_input()
    {
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Load("""
            schema: 2
            nodes:
              - { id: p, type: first-order, periodMs: 100, tauMs: 1000, inputs: [time] }
            """));
        Assert.Equal("PORTS", error.Code);
    }

    [Fact]
    public async Task A_zero_delay_loop_of_triggers_is_cut_and_reported_not_run_forever()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: src, type: inject, once: true, payload: 1 }
              - { id: a, type: first-order, periodMs: 100, tauMs: 1000 }
              - { id: b, type: first-order, periodMs: 100, tauMs: 1000 }
            edges:
              - { id: s, from: src, to: { node: a, port: time } }
              - { id: ab, from: a, to: { node: b, port: time } }
              - { id: ba, from: b, to: { node: a, port: time } }
            """);
        var log = new ConcurrentQueue<(string, TimeEvent, JsonNode?)>();
        var statuses = new ConcurrentQueue<NodeStatus>();
        await using var runtime = Runtime(flow, log, null, emit: true);
        runtime.StatusChanged += statuses.Enqueue;
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.FromSeconds(1));
        Assert.Contains(statuses, s => s.State == "error" && s.Text == "ZERO_DELAY_LOOP");
        Assert.InRange(log.Count, 100, 5000);   // it ran until the bound, then stopped
    }
}
