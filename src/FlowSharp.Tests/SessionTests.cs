using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

/// <summary>Session lifecycle, clock pause/resume, and isolation between sessions of the same program.</summary>
public sealed class SessionTests
{
    private static readonly DateTimeOffset T0 = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private sealed class Counter(ConcurrentQueue<TimeEvent> events, string port = "out") : INode, IStepComponent
    {
        public JsonNode? InitialState => new JsonObject { ["n"] = 0 };
        public TimeSpan? Period => TimeSpan.FromMilliseconds(100);
        public ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
        {
            events.Enqueue(input.Time);
            var n = input.State!["n"]!.GetValue<int>() + 1;
            return ValueTask.FromResult(new StepResult(new JsonObject { ["n"] = n }, [new StepOutput(port, new JsonPayload(JsonValue.Create(n)))]));
        }
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static FlowDefinition CounterFlow() => RuntimeTestSupport.Flow([new NodeDefinition { Id = "count", Type = "custom", Wires = [["sink"]] }, RuntimeTestSupport.Node("sink", "debug")]);

    private static FlowRuntime Runtime(ConcurrentQueue<TimeEvent> events, FlowClock? clock = null) =>
        new(CounterFlow(), new TestScriptEngine(), NullLoggerFactory.Instance, clock: clock,
            overrideFactory: c => c.Definition.Id == "count" ? new Counter(events) : null);

    [Fact]
    public async Task Lifecycle_states_follow_create_start_pause_resume_stop()
    {
        var runtime = Runtime(new(), FlowClock.Simulated(T0));
        Assert.Equal(FlowSessionState.Created, runtime.State);
        await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.PauseAsync());      // not running yet
        await runtime.StartAsync();
        Assert.Equal(FlowSessionState.Running, runtime.State);
        await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.ResumeAsync());     // not paused
        await runtime.PauseAsync();
        Assert.Equal(FlowSessionState.Paused, runtime.State);
        await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.PauseAsync());      // already paused
        await runtime.ResumeAsync();
        Assert.Equal(FlowSessionState.Running, runtime.State);
        await runtime.StopAsync();
        Assert.Equal(FlowSessionState.Stopped, runtime.State);
        await runtime.StopAsync();                                                           // idempotent
        await runtime.DisposeAsync();
        Assert.Equal(FlowSessionState.Stopped, runtime.State);
        await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.PauseAsync());      // final state
    }

    [Fact]
    public async Task Simulated_pause_refuses_to_advance_and_resume_continues_from_the_same_instant()
    {
        var events = new ConcurrentQueue<TimeEvent>();
        await using var runtime = Runtime(events, FlowClock.Simulated(T0));
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.FromMilliseconds(250));                         // instants 0, 100, 200
        Assert.Equal(3, events.Count);
        await runtime.PauseAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.AdvanceByAsync(TimeSpan.FromSeconds(1)));
        Assert.Equal(T0.AddMilliseconds(250), runtime.Now);                                   // logical time frozen
        Assert.Equal(3, events.Count);                                                        // no activation while paused
        await runtime.ResumeAsync();
        await runtime.AdvanceByAsync(TimeSpan.FromMilliseconds(250));                         // from 250 to 500 inclusive: 300, 400, 500
        Assert.Equal([0, 100, 200, 300, 400, 500], events.Select(e => (int)(e.Now - T0).TotalMilliseconds));
        Assert.All(events.Skip(1), e => Assert.Equal(TimeSpan.FromMilliseconds(100), e.Interval));   // pause is not in the interval
    }

    [Fact]
    public async Task Pausing_the_clock_does_not_stop_event_driven_nodes_or_message_latching()
    {
        var received = new ConcurrentQueue<FlowMessage>();
        await using var runtime = Runtime(new(), FlowClock.Simulated(T0));
        runtime.DebugMessage += (id, m) => { if (((JsonPayload)m.Payload).Value!.GetValue<int>() == 99) received.Enqueue(m); };   // direct injection: Port is null
        await runtime.StartAsync();
        await runtime.PauseAsync();
        await runtime.InjectAsync("sink", new FlowMessage { Payload = new JsonPayload(JsonValue.Create(99)) });   // event-driven node, clock paused
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Single(received);
        Assert.Equal(T0, received.Single().LogicalTime);                                      // stamped with the frozen logical time
    }

    [Fact]
    public async Task Real_clock_pause_stops_activations_and_resume_excludes_the_pause_from_logical_time()
    {
        var events = new ConcurrentQueue<TimeEvent>();
        await using var runtime = Runtime(events);                                           // real clock, period 100 ms
        await runtime.StartAsync();
        await WaitFor(() => events.Count >= 3);
        await runtime.PauseAsync();
        await Task.Delay(50);                                                                // let an in-flight instant finish
        var frozenAt = runtime.Now;
        var count = events.Count;
        await Task.Delay(600);                                                               // six periods of physical time
        Assert.Equal(count, events.Count);                                                   // nothing fired while paused
        Assert.Equal(frozenAt, runtime.Now);                                                 // logical time did not move
        await runtime.ResumeAsync();
        await WaitFor(() => events.Count >= count + 2);
        var resumed = events.ToArray()[count];
        Assert.InRange(resumed.Interval.TotalMilliseconds, 50, 250);                         // about one period; the 600 ms pause is excluded
        Assert.True(runtime.Now - frozenAt < TimeSpan.FromMilliseconds(500), "logical time must not include the paused interval");
    }

    private static async Task WaitFor(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition() && DateTime.UtcNow < deadline) await Task.Delay(10);
        Assert.True(condition(), "condition not reached within 10 s");
    }

    [Fact]
    public async Task Stop_while_paused_returns_and_releases_the_session()
    {
        var runtime = Runtime(new());                                                        // real clock
        await runtime.StartAsync();
        await runtime.PauseAsync();
        await runtime.StopAsync().AsTask().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(FlowSessionState.Stopped, runtime.State);
    }

    [Fact]
    public async Task Sessions_of_the_same_program_are_independent()
    {
        var flow = CounterFlow();
        var eventsA = new ConcurrentQueue<TimeEvent>(); var eventsB = new ConcurrentQueue<TimeEvent>();
        await using var manager = new FlowSessionManager(new TestScriptEngine(), NullLoggerFactory.Instance);
        var a = manager.Create("a", flow, new() { Clock = FlowClock.Simulated(T0), NodeFactory = c => c.Definition.Id == "count" ? new Counter(eventsA) : null });
        var b = manager.Create("b", flow, new() { Clock = FlowClock.Simulated(T0.AddDays(1)), NodeFactory = c => c.Definition.Id == "count" ? new Counter(eventsB) : null });
        var lastA = 0; var lastB = 0;
        a.DebugMessage += (_, m) => lastA = ((JsonPayload)m.Payload).Value!.GetValue<int>();
        b.DebugMessage += (_, m) => lastB = ((JsonPayload)m.Payload).Value!.GetValue<int>();
        await a.StartAsync(); await b.StartAsync();
        await a.AdvanceByAsync(TimeSpan.FromMilliseconds(400));                              // 5 activations
        await b.AdvanceByAsync(TimeSpan.FromMilliseconds(100));                              // 2 activations
        Assert.Equal((5, 2), (lastA, lastB));                                                // separate state
        Assert.Equal(T0.AddMilliseconds(400), a.Now);
        Assert.Equal(T0.AddDays(1).AddMilliseconds(100), b.Now);                             // separate clocks
        await a.PauseAsync();
        Assert.Equal(FlowSessionState.Running, b.State);                                     // one session's pause does not touch the other
        Assert.Equal(new Dictionary<string, FlowSessionState> { ["a"] = FlowSessionState.Paused, ["b"] = FlowSessionState.Running }, manager.States);
    }

    [Fact]
    public async Task Manager_owns_shutdown_ids_are_unique_and_stop_all_stops_everything()
    {
        var manager = new FlowSessionManager(new TestScriptEngine(), NullLoggerFactory.Instance);
        var a = manager.Create("a", CounterFlow(), new() { Clock = FlowClock.Simulated(T0), NodeFactory = c => c.Definition.Id == "count" ? new Counter(new()) : null });
        var b = manager.Create("b", CounterFlow(), new() { Clock = FlowClock.Simulated(T0), NodeFactory = c => c.Definition.Id == "count" ? new Counter(new()) : null });
        Assert.Throws<InvalidOperationException>(() => manager.Create("a", CounterFlow()));
        Assert.Same(a, manager.Get("a"));
        Assert.Throws<KeyNotFoundException>(() => manager.Get("zzz"));
        await a.StartAsync(); await b.StartAsync();
        await manager.StopAsync("a");
        Assert.Equal(FlowSessionState.Stopped, a.State);
        Assert.False(manager.TryGet("a", out _));
        await manager.DisposeAsync();                                                        // stops b without being asked individually
        Assert.Equal(FlowSessionState.Stopped, b.State);
        Assert.Throws<ObjectDisposedException>(() => manager.Create("c", CounterFlow()));
    }

    [Fact]
    public async Task A_session_outlives_whoever_observes_it()
    {
        // Observers attach and detach; the session keeps running until the manager stops it.
        await using var manager = new FlowSessionManager(new TestScriptEngine(), NullLoggerFactory.Instance);
        var session = manager.Create("s", CounterFlow(), new() { Clock = FlowClock.Simulated(T0), NodeFactory = c => c.Definition.Id == "count" ? new Counter(new()) : null });
        await session.StartAsync();
        var seen = 0;
        void Observe(string _, FlowMessage __) => seen++;
        session.DebugMessage += Observe;
        await session.AdvanceByAsync(TimeSpan.FromMilliseconds(100));
        session.DebugMessage -= Observe;                                                      // the "page" goes away
        await session.AdvanceByAsync(TimeSpan.FromMilliseconds(100));
        Assert.Equal(FlowSessionState.Running, session.State);
        Assert.Equal(2, seen);
        Assert.Equal(T0.AddMilliseconds(200), session.Now);
    }
}
