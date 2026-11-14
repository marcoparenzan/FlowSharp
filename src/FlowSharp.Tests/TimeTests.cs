using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

/// <summary>Time as an event: logical instants, the session clock, and the read-compute-update step semantics.</summary>
public sealed class TimeTests
{
    private static readonly DateTimeOffset T0 = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private readonly string root = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "TimeTests", Guid.NewGuid().ToString("N"));
    public TimeTests() { Directory.CreateDirectory(Path.Combine(root, "flows")); Directory.CreateDirectory(Path.Combine(root, "secrets")); }

    private async Task<FlowDefinition> Load(string yaml)
    {
        await File.WriteAllTextAsync(Path.Combine(root, "flows", "flow.yaml"), yaml);
        return await new FlowLoader(Path.Combine(root, "flows"), Path.Combine(root, "secrets")).LoadAsync("flow.yaml");
    }

    private const string Loop = """
        schema: 2
        name: loop
        nodes:
          - { id: sp, type: inject, once: true, payload: 1.0 }
          - { id: pid, type: pid, inputs: [setpoint, measure], periodMs: 100, kp: 2, ki: 1 }
          - { id: plant, type: first-order, periodMs: 100, tauMs: 1000, gain: 1 }
          - { id: scope, type: debug }
        edges:
          - { id: sp-pid, from: sp, to: { node: pid, port: setpoint } }
          - { id: cmd, from: pid, to: plant }
          - { id: fb, from: plant, to: { node: pid, port: measure } }
          - { id: obs, from: plant, to: scope }
        """;

    // Same program, nodes and edges declared in the opposite order.
    private const string LoopReversed = """
        schema: 2
        name: loop
        nodes:
          - { id: scope, type: debug }
          - { id: plant, type: first-order, periodMs: 100, tauMs: 1000, gain: 1 }
          - { id: pid, type: pid, inputs: [setpoint, measure], periodMs: 100, kp: 2, ki: 1 }
          - { id: sp, type: inject, once: true, payload: 1.0 }
        edges:
          - { id: obs, from: plant, to: scope }
          - { id: fb, from: plant, to: { node: pid, port: measure } }
          - { id: cmd, from: pid, to: plant }
          - { id: sp-pid, from: sp, to: { node: pid, port: setpoint } }
        """;

    private static async Task<List<(TimeSpan At, double Y)>> Simulate(FlowDefinition flow, TimeSpan duration)
    {
        var trace = new ConcurrentQueue<(TimeSpan, double)>();
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        runtime.DebugMessage += (_, m) => trace.Enqueue((m.LogicalTime!.Value - T0, ((JsonPayload)m.Payload).Value!.GetValue<double>()));
        await runtime.StartAsync();
        var instants = await runtime.AdvanceAsync(T0 + duration);
        Assert.Equal(T0 + duration, runtime.Now);
        Assert.Equal((int)(duration.TotalMilliseconds / 100) + 1, instants);   // both components share the 100 ms instants
        return trace.OrderBy(x => x.Item1).ToList();
    }

    [Fact]
    public async Task Pid_and_plant_close_the_loop_in_simulated_time()
    {
        var trace = await Simulate(await Load(Loop), TimeSpan.FromSeconds(20));
        Assert.Equal(201, trace.Count);
        Assert.Equal((TimeSpan.Zero, 0.0), trace[0]);                          // plant output y(0), initial state
        Assert.Equal(TimeSpan.FromMilliseconds(100), trace[1].At - trace[0].At);
        Assert.InRange(trace[^1].Y, 0.98, 1.02);                               // PI control removes the steady-state error
        Assert.True(trace.Max(x => x.Y) < 1.5);                                // bounded overshoot
    }

    [Fact]
    public async Task Simulation_is_deterministic_and_independent_of_declaration_order()
    {
        var first = await Simulate(await Load(Loop), TimeSpan.FromSeconds(5));
        var again = await Simulate(await Load(Loop), TimeSpan.FromSeconds(5));
        var reversed = await Simulate(await Load(LoopReversed), TimeSpan.FromSeconds(5));
        Assert.Equal(first, again);
        Assert.Equal(first, reversed);
    }

    /// <summary>Unit delay: outputs its state, then takes the latched input as new state (keeps it if none arrived).</summary>
    private sealed class UnitDelay(double initial, ConcurrentQueue<(string, long, double)> log, string name) : INode, IStepComponent
    {
        public JsonNode? InitialState => JsonValue.Create(initial);
        public TimeSpan? Period => TimeSpan.FromMilliseconds(100);
        public ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
        {
            var state = input.State!.GetValue<double>();
            log.Enqueue((name, input.Time.Sequence, state));
            var next = input.Inputs.TryGetValue("in", out var m) ? ((JsonPayload)m.Payload).Value!.GetValue<double>() : state;
            return ValueTask.FromResult(new StepResult(JsonValue.Create(next), [new StepOutput("out", new JsonPayload(JsonValue.Create(state)))]));
        }
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => throw new InvalidOperationException("step components never receive messages");
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static async Task<string> CrossCoupled(string first, string second)
    {
        var log = new ConcurrentQueue<(string, long, double)>();
        var flow = RuntimeTestSupport.Flow([new NodeDefinition { Id = first, Type = "custom" }, new NodeDefinition { Id = second, Type = "custom" }]) with
        {
            Edges = [new EdgeDefinition { Id = "ab", From = new(first, "out"), To = new(second, "in") }, new EdgeDefinition { Id = "ba", From = new(second, "out"), To = new(first, "in") }]
        };
        await using var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0),
            overrideFactory: c => new UnitDelay(c.Definition.Id == first ? 1 : 2, log, c.Definition.Id == first ? "A" : "B"));
        await runtime.StartAsync();
        await runtime.AdvanceAsync(T0 + TimeSpan.FromMilliseconds(300));
        return string.Join(" ", log.OrderBy(x => x.Item2).ThenBy(x => x.Item1).Select(x => $"{x.Item1}{x.Item2}={x.Item3}"));
    }

    [Fact]
    public async Task Components_at_the_same_instant_read_frozen_values_so_order_does_not_matter()
    {
        // Two cross-coupled unit delays: each output reaches the other one instant later, so the values cross once and stay.
        // Without frozen reads, the component computed second would already see the first one's new state at the same instant.
        var expected = "A0=1 B0=2 A1=1 B1=2 A2=2 B2=1 A3=2 B3=1";
        Assert.Equal(expected, await CrossCoupled("a", "b"));
        Assert.Equal(expected, await CrossCoupled("z", "y"));   // computed in the opposite id order
    }

    private sealed class Recorder(ConcurrentQueue<TimeEvent> events, TimeSpan? period, TimeSpan? next, bool fail = false) : INode, IStepComponent
    {
        public JsonNode? InitialState => null;
        public TimeSpan? Period => period;
        public bool FirstActivation => true;
        public ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
        {
            events.Enqueue(input.Time);
            if (fail && input.Time.Sequence == 1) throw new InvalidOperationException("boom");
            return ValueTask.FromResult(new StepResult(null, [new StepOutput("out", new JsonPayload(JsonValue.Create(input.Time.Sequence)))], next));
        }
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static async Task<(List<TimeEvent> Events, List<FlowMessage> Out, List<NodeStatus> Status, FlowRuntime Runtime)> Record(TimeSpan? period, TimeSpan? next, TimeSpan until, bool fail = false)
    {
        var events = new ConcurrentQueue<TimeEvent>(); var output = new ConcurrentQueue<FlowMessage>(); var status = new ConcurrentQueue<NodeStatus>();
        var flow = RuntimeTestSupport.Flow([new NodeDefinition { Id = "rec", Type = "custom", Wires = [["sink"]] }, RuntimeTestSupport.Node("sink", "debug")]);
        var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0),
            overrideFactory: c => c.Definition.Id == "rec" ? new Recorder(events, period, next, fail) : null);
        runtime.DebugMessage += (_, m) => output.Enqueue(m);
        runtime.StatusChanged += s => status.Enqueue(s);
        await runtime.StartAsync();
        await runtime.AdvanceAsync(T0 + until);
        return (events.ToList(), output.OrderBy(m => m.LogicalTime).ToList(), status.ToList(), runtime);
    }

    [Fact]
    public async Task Periodic_activations_carry_instant_interval_and_sequence_and_outputs_carry_the_instant()
    {
        var (events, output, _, runtime) = await Record(TimeSpan.FromMilliseconds(100), null, TimeSpan.FromMilliseconds(250));
        await using var _ = runtime;
        Assert.Equal([T0, T0.AddMilliseconds(100), T0.AddMilliseconds(200)], events.Select(e => e.Now));
        Assert.Equal([TimeSpan.Zero, TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(100)], events.Select(e => e.Interval));
        Assert.Equal([0L, 1L, 2L], events.Select(e => e.Sequence));
        Assert.Equal(events.Select(e => (DateTimeOffset?)e.Now), output.Select(m => m.LogicalTime));
        Assert.All(output, m => Assert.NotNull(m.ReceivedAt));

        // A message injected from outside takes the current logical time.
        DateTimeOffset? stamped = null;
        runtime.DebugMessage += (_, m) => stamped = m.LogicalTime;
        await runtime.InjectAsync("sink", RuntimeTestSupport.Message(1));
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(T0.AddMilliseconds(250), stamped);
    }

    [Fact]
    public async Task One_shot_requests_schedule_future_activations_on_the_session_clock()
    {
        var (events, _, _, runtime) = await Record(null, TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(1));
        await using var _ = runtime;
        Assert.Equal([0, 250, 500, 750, 1000], events.Select(e => (int)(e.Now - T0).TotalMilliseconds));
        Assert.Equal(TimeSpan.FromMilliseconds(250), events[1].Interval);
    }

    [Fact]
    public async Task A_failing_step_keeps_its_state_reports_status_and_later_activations_continue()
    {
        var (events, output, status, runtime) = await Record(TimeSpan.FromMilliseconds(100), null, TimeSpan.FromMilliseconds(300), fail: true);
        await using var _ = runtime;
        Assert.Equal(4, events.Count);
        Assert.Equal([0L, 2L, 3L], output.Select(m => ((JsonPayload)m.Payload).Value!.GetValue<long>()));
        Assert.Contains(status, s => s.NodeId == "rec" && s.State == "error" && s.Text == "STEP_ERROR");
    }

    [Fact]
    public async Task Real_clock_drives_the_same_components_and_AdvanceAsync_is_refused()
    {
        var flow = await Load(Loop.Replace("periodMs: 100", "periodMs: 10"));
        var values = new ConcurrentQueue<double>();
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance);
        runtime.DebugMessage += (_, m) => values.Enqueue(((JsonPayload)m.Payload).Value!.GetValue<double>());
        await runtime.StartAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.AdvanceAsync(DateTimeOffset.UtcNow));
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (values.Count < 20 && DateTime.UtcNow < deadline) await Task.Delay(20);
        Assert.True(values.Count >= 20, $"only {values.Count} activations in real time");
        Assert.True(values.Last() > values.First());
    }

    [Theory]
    [InlineData("- { id: pid, type: pid, periodMs: 100 }", "PORTS")]                         // pid needs setpoint/measure inputs
    [InlineData("- { id: plant, type: first-order, periodMs: 100 }", "SCHEMA")]                 // tauMs is required
    public async Task Built_in_step_components_validate_their_configuration_at_start(string node, string code)
    {
        var flow = await Load("schema: 2\nnodes:\n  " + node + "\n");
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        Assert.Equal(code, (await Assert.ThrowsAsync<FlowDiagnosticException>(() => runtime.StartAsync())).Code);
    }

    [Fact]
    public async Task Loader_rejects_invalid_time_settings()
    {
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Load("schema: 2\nnodes:\n  - { id: p, type: first-order, periodMs: 0, tauMs: 10 }\n"));
        Assert.Equal("SCHEMA", ex.Code);
    }
}
