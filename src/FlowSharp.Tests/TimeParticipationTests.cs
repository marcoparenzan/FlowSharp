using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

/// <summary>Time participation: configuration (session, flow, include, component), disabled behaviour and re-enable semantics.</summary>
public sealed class TimeParticipationTests
{
    private static readonly DateTimeOffset T0 = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private readonly string root = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "TimeParticipationTests", Guid.NewGuid().ToString("N"));
    public TimeParticipationTests() { Directory.CreateDirectory(Path.Combine(root, "flows", "parts")); Directory.CreateDirectory(Path.Combine(root, "secrets")); }

    private async Task Write(string name, string text) => await File.WriteAllTextAsync(Path.Combine(root, "flows", name), text);
    private async Task<FlowDefinition> Load(string yaml)
    {
        await Write("flow.yaml", yaml);
        return await new FlowLoader(Path.Combine(root, "flows"), Path.Combine(root, "secrets")).LoadAsync("flow.yaml");
    }

    // ---- configuration ---------------------------------------------------------------------------------------------

    [Fact]
    public async Task The_most_specific_explicit_value_wins_node_then_include_then_fragment_then_flow()
    {
        await Write("parts/inner.yaml", """
            schema: 2
            nodes:
              - { id: i-default, type: debug }
              - { id: i-on, type: debug, time: enable }
            """);
        await Write("parts/own.yaml", """
            schema: 2
            time: enable                       # the fragment's own default
            nodes: [{ id: o-default, type: debug }]
            """);
        await Write("parts/nested.yaml", """
            schema: 2
            include: [{ file: inner.yaml, as: deep }]        # no value of its own: inherits from whoever includes it
            nodes: [{ id: n-default, type: debug }]
            """);
        var flow = await Load("""
            schema: 2
            time: disable                                    # flow level
            include:
              - { file: parts/inner.yaml, as: a }              # inherits the flow value
              - { file: parts/inner.yaml, as: b, time: enable }   # include entry beats flow
              - { file: parts/own.yaml, as: c }                # fragment top-level beats flow
              - { file: parts/own.yaml, as: d, time: disable } # include entry beats fragment top-level
              - { file: parts/nested.yaml, as: e, time: enable }   # nearest include applies down the chain
            nodes:
              - { id: plain, type: debug }
              - { id: explicit-on, type: debug, time: enable }
              - { id: explicit-inherit, type: debug, time: inherit }
            """);
        TimeParticipation Of(string id) => flow.Nodes.Single(n => n.Id == id).Time;
        Assert.Equal(TimeParticipation.Disable, Of("plain"));
        Assert.Equal(TimeParticipation.Enable, Of("explicit-on"));
        Assert.Equal(TimeParticipation.Disable, Of("explicit-inherit"));
        Assert.Equal(TimeParticipation.Disable, Of("a/i-default"));
        Assert.Equal(TimeParticipation.Enable, Of("a/i-on"));              // node beats include
        Assert.Equal(TimeParticipation.Enable, Of("b/i-default"));
        Assert.Equal(TimeParticipation.Enable, Of("c/o-default"));
        Assert.Equal(TimeParticipation.Disable, Of("d/o-default"));
        Assert.Equal(TimeParticipation.Enable, Of("e/n-default"));
        Assert.Equal(TimeParticipation.Enable, Of("e/deep/i-default"));    // the entry's value reaches the grandchild
    }

    [Fact]
    public async Task Without_any_value_the_loader_leaves_Inherit_so_the_session_default_applies()
    {
        var flow = await Load("schema: 2\nnodes: [{ id: a, type: debug }]\n");
        Assert.Equal(TimeParticipation.Inherit, flow.Nodes[0].Time);
    }

    [Theory]
    [InlineData("schema: 2\ntime: sometimes\nnodes: []\n")]
    [InlineData("schema: 2\nnodes: [{ id: a, type: debug, time: 5 }]\n")]
    [InlineData("schema: 2\ninclude: [{ file: parts/x.yaml, time: maybe }]\nnodes: []\n")]
    public async Task Invalid_values_are_rejected_with_a_located_diagnostic(string yaml)
    {
        await Write("parts/x.yaml", "schema: 2\nnodes: []\n");
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Load(yaml));
        Assert.Equal("SCHEMA", ex.Code);
        Assert.True(ex.Location.Line >= 1);
    }

    [Fact]
    public async Task Schema_1_files_accept_the_same_values()
    {
        var flow = await Load("schema: 1\ntime: disable\nnodes: [{ id: a, type: debug, time: enable }, { id: b, type: debug }]\n");
        Assert.Equal([TimeParticipation.Enable, TimeParticipation.Disable], flow.Nodes.Select(n => n.Time));
    }

    // ---- behaviour -------------------------------------------------------------------------------------------------

    /// <summary>Records activations; echoes the latched <c>in</c> value (or -1) so latching during a disabled period is observable.</summary>
    private sealed class Probe(ConcurrentQueue<(TimeEvent Time, int Seen)> log, TimeSpan? period, TimeSpan? nextIn) : INode, IStepComponent
    {
        public JsonNode? InitialState => null;
        public TimeSpan? Period => period;
        public bool FirstActivation => true;
        public ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
        {
            var seen = input.Inputs.TryGetValue("in", out var m) ? ((JsonPayload)m.Payload).Value!.GetValue<int>() : -1;
            log.Enqueue((input.Time, seen));
            return ValueTask.FromResult(new StepResult(null, [], nextIn));
        }
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static FlowRuntime Runtime(ConcurrentQueue<(TimeEvent, int)> log, TimeSpan? period = null, TimeSpan? nextIn = null, FlowClock? clock = null,
        TimeParticipation node = TimeParticipation.Inherit, TimeParticipation session = TimeParticipation.Inherit)
    {
        var flow = RuntimeTestSupport.Flow([new NodeDefinition { Id = "p", Type = "custom", Time = node }]);
        return new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: clock ?? FlowClock.Simulated(T0), sessionTime: session,
            overrideFactory: c => c.Definition.Id == "p" ? new Probe(log, period, nextIn) : null);
    }
    private static int Ms(DateTimeOffset t) => (int)(t - T0).TotalMilliseconds;

    [Fact]
    public async Task Reenable_resumes_on_the_original_grid_without_catch_up_and_reports_the_whole_gap()
    {
        var log = new ConcurrentQueue<(TimeEvent, int)>();
        await using var runtime = Runtime(log, period: TimeSpan.FromMilliseconds(100));
        await runtime.StartAsync();
        await runtime.AdvanceAsync(T0.AddMilliseconds(250));                            // 0, 100, 200 run
        runtime.SetTimeParticipation("p", TimeParticipation.Disable);
        Assert.Equal(TimeParticipation.Disable, runtime.GetTimeParticipation("p"));
        await runtime.AdvanceAsync(T0.AddMilliseconds(650));                            // 300..600 are due and skipped
        Assert.Equal([0, 100, 200], log.Select(x => Ms(x.Item1.Now)));
        runtime.SetTimeParticipation("p", TimeParticipation.Enable);
        await runtime.AdvanceAsync(T0.AddMilliseconds(800));                            // grid instants 700 and 800
        var events = log.Select(x => x.Item1).ToArray();
        Assert.Equal([0, 100, 200, 700, 800], events.Select(e => Ms(e.Now)));            // nothing replayed for 300..600
        Assert.Equal([false, false, false, true, false], events.Select(e => e.Resumed));
        Assert.Equal(TimeSpan.FromMilliseconds(500), events[3].Interval);              // time since the previous activation (200 -> 700)
        Assert.Equal(TimeSpan.FromMilliseconds(100), events[4].Interval);
        Assert.Equal([0L, 1L, 2L, 3L, 4L], events.Select(e => e.Sequence));            // skipped instants are not activations
    }

    [Fact]
    public async Task Disabling_stops_time_activations_not_data_the_input_is_still_latched()
    {
        var log = new ConcurrentQueue<(TimeEvent, int)>();
        await using var runtime = Runtime(log, period: TimeSpan.FromMilliseconds(100), node: TimeParticipation.Disable);
        await runtime.StartAsync();
        await runtime.AdvanceAsync(T0.AddMilliseconds(300));
        Assert.Empty(log);                                                              // disabled from the start: no activation at all
        await runtime.InjectAsync("p", new FlowMessage { Payload = new JsonPayload(JsonValue.Create(42)) });   // data still accepted
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        runtime.SetTimeParticipation("p", TimeParticipation.Enable);
        await runtime.AdvanceAsync(T0.AddMilliseconds(500));
        var first = log.First();
        Assert.Equal(400, Ms(first.Item1.Now));
        Assert.Equal(42, first.Item2);                                                  // the message received while disabled is seen
        Assert.True(first.Item1.Resumed);
        Assert.Equal(TimeSpan.Zero, first.Item1.Interval);                              // never activated before: no previous activation
    }

    [Fact]
    public async Task Resume_after_a_session_pause_is_not_the_same_as_reenabling_a_component()
    {
        // Pause excludes the pause from logical time (Interval stays one period, Resumed false);
        // disabling does not stop logical time (Interval covers the gap, Resumed true).
        var log = new ConcurrentQueue<(TimeEvent, int)>();
        await using var runtime = Runtime(log, period: TimeSpan.FromMilliseconds(100));
        await runtime.StartAsync();
        await runtime.AdvanceAsync(T0.AddMilliseconds(100));
        await runtime.PauseAsync(); await runtime.ResumeAsync();
        await runtime.AdvanceAsync(T0.AddMilliseconds(200));
        Assert.All(log.Skip(1).Select(x => x.Item1), e => { Assert.False(e.Resumed); Assert.Equal(TimeSpan.FromMilliseconds(100), e.Interval); });
    }

    [Fact]
    public async Task Session_default_is_overridden_by_the_node_and_by_a_runtime_override()
    {
        var disabledLog = new ConcurrentQueue<(TimeEvent, int)>();
        await using (var runtime = Runtime(disabledLog, period: TimeSpan.FromMilliseconds(100), session: TimeParticipation.Disable))
        {
            await runtime.StartAsync();
            await runtime.AdvanceAsync(T0.AddMilliseconds(200));
            Assert.Empty(disabledLog);                                                  // session default applies
            runtime.SetTimeParticipation("p", TimeParticipation.Enable);                // runtime override beats the session default
            await runtime.AdvanceAsync(T0.AddMilliseconds(400));
            Assert.Equal([300, 400], disabledLog.Select(x => Ms(x.Item1.Now)));
            runtime.SetTimeParticipation("p", TimeParticipation.Inherit);               // override removed: back to the session default
            Assert.Equal(TimeParticipation.Disable, runtime.GetTimeParticipation("p"));
        }
        var nodeLog = new ConcurrentQueue<(TimeEvent, int)>();
        await using (var runtime = Runtime(nodeLog, period: TimeSpan.FromMilliseconds(100), node: TimeParticipation.Enable, session: TimeParticipation.Disable))
        {
            await runtime.StartAsync();
            await runtime.AdvanceAsync(T0.AddMilliseconds(100));
            Assert.Equal(2, nodeLog.Count);                                             // the node's explicit value beats the session default
        }
    }

    [Fact]
    public async Task A_one_shot_driven_component_loses_its_pending_request_and_is_rearmed_once_on_enable()
    {
        var log = new ConcurrentQueue<(TimeEvent, int)>();
        await using var runtime = Runtime(log, nextIn: TimeSpan.FromMilliseconds(250));   // activates at 0, then asks for +250 each time
        await runtime.StartAsync();
        await runtime.AdvanceAsync(T0.AddMilliseconds(300));                            // 0 and 250 run; 500 is pending
        Assert.Equal([0, 250], log.Select(x => Ms(x.Item1.Now)));
        runtime.SetTimeParticipation("p", TimeParticipation.Disable);
        await runtime.AdvanceAsync(T0.AddMilliseconds(900));                            // 500 is due while disabled: skipped and not renewed
        Assert.Equal(2, log.Count);
        await runtime.AdvanceAsync(T0.AddMilliseconds(1500));
        Assert.Equal(2, log.Count);                                                     // the chain is broken: nothing left on the schedule
        runtime.SetTimeParticipation("p", TimeParticipation.Enable);                    // re-armed at the current instant
        await runtime.AdvanceAsync(T0.AddMilliseconds(1800));
        var events = log.Select(x => x.Item1).ToArray();
        Assert.Equal([0, 250, 1500, 1750], events.Select(e => Ms(e.Now)));              // runs at 1500 (Resumed), then asks again for +250
        Assert.True(events[2].Resumed);
        Assert.False(events[3].Resumed);
    }

    [Fact]
    public async Task Changing_participation_of_an_event_driven_node_or_an_unknown_node_is_refused()
    {
        var flow = RuntimeTestSupport.Flow([RuntimeTestSupport.Node("sink", "debug")]);
        await using var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        Assert.Throws<InvalidOperationException>(() => runtime.SetTimeParticipation("sink", TimeParticipation.Disable));   // not started
        await runtime.StartAsync();
        Assert.Throws<InvalidOperationException>(() => runtime.SetTimeParticipation("sink", TimeParticipation.Disable));   // not time-driven
        Assert.Throws<ArgumentException>(() => runtime.SetTimeParticipation("nope", TimeParticipation.Disable));
    }

    [Fact]
    public async Task Real_clock_loop_keeps_waiting_when_nothing_is_scheduled_and_wakes_on_reenable()
    {
        var log = new ConcurrentQueue<(TimeEvent, int)>();
        await using var runtime = Runtime(log, nextIn: TimeSpan.FromMilliseconds(30), clock: FlowClock.Real());
        await runtime.StartAsync();
        await WaitFor(() => log.Count >= 2);
        runtime.SetTimeParticipation("p", TimeParticipation.Disable);
        await Task.Delay(300);                                                          // the pending request is skipped, the schedule empties
        var frozen = log.Count;
        await Task.Delay(300);
        Assert.Equal(frozen, log.Count);
        runtime.SetTimeParticipation("p", TimeParticipation.Enable);                    // the loop must still be alive to run the re-arm
        await WaitFor(() => log.Count >= frozen + 2);
        Assert.True(log.ToArray()[frozen].Item1.Resumed);
    }

    private static async Task WaitFor(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition() && DateTime.UtcNow < deadline) await Task.Delay(10);
        Assert.True(condition(), "condition not reached within 10 s");
    }

    [Fact]
    public async Task A_disabled_subgraph_of_the_pid_loop_freezes_the_plant_while_the_controller_keeps_running()
    {
        // Scenario: the plant is disabled for part of the run. The PID keeps computing against a stale measure; when the plant
        // is re-enabled it resumes from its frozen state. Simulation stays deterministic.
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: sp, type: inject, once: true, payload: 1.0 }
              - { id: pid, type: pid, inputs: [setpoint, measure], periodMs: 100, kp: 2, ki: 1 }
              - { id: plant, type: first-order, periodMs: 100, tauMs: 1000, gain: 1, time: disable }
              - { id: scope, type: debug }
            edges:
              - { id: sp-pid, from: sp, to: { node: pid, port: setpoint } }
              - { id: cmd, from: pid, to: plant }
              - { id: fb, from: plant, to: { node: pid, port: measure } }
              - { id: obs, from: plant, to: scope }
            """);
        var seen = new ConcurrentQueue<(int Ms, double Y)>();
        await using var runtime = new FlowRuntime(flow, new FlowSharp.Scripting.QBSharp.QBSharpEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        runtime.DebugMessage += (_, m) => seen.Enqueue((Ms(m.LogicalTime!.Value), ((JsonPayload)m.Payload).Value!.GetValue<double>()));
        await runtime.StartAsync();
        await runtime.AdvanceAsync(T0.AddSeconds(2));
        Assert.Empty(seen);                                                             // plant disabled: it never produced an output
        runtime.SetTimeParticipation("plant", TimeParticipation.Enable);
        await runtime.AdvanceAsync(T0.AddSeconds(30));
        Assert.InRange(seen.OrderBy(x => x.Ms).Last().Y, 0.95, 1.05);                   // the loop converges after the plant joins
        Assert.Equal(2100, seen.Min(x => x.Ms));                                        // first activation on the grid after the re-enable
    }
}
