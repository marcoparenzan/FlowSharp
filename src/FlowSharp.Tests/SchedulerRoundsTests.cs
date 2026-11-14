using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

public sealed class SchedulerRoundsTests
{
    [Fact]
    public async Task Independent_drains_at_one_instant_do_not_share_the_loop_budget()
    {
        await using var runtime = new FlowRuntime(RuntimeTestSupport.Flow([RuntimeTestSupport.Node("d", "debug")]),
            new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        var count = 0;
        var statuses = new List<NodeStatus>();
        runtime.DebugMessage += (_, _) => count++;
        runtime.StatusChanged += statuses.Add;
        await runtime.StartAsync();
        for (var i = 0; i < 1500; i++)
        {
            await runtime.InjectAsync("d", RuntimeTestSupport.Message(i));
            await runtime.DrainAsync();
        }
        Assert.Equal(1500, count);
        Assert.DoesNotContain(statuses, status => status.Text == "ZERO_DELAY_LOOP");
        Assert.Equal(T0, runtime.Now);
    }

    [Fact]
    public async Task Simulated_block_mailbox_accepts_six_hundred_messages_before_drain()
    {
        await using var runtime = new FlowRuntime(RuntimeTestSupport.Flow([RuntimeTestSupport.Node("d", "debug")]),
            new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        var count = 0;
        runtime.DebugMessage += (_, _) => count++;
        await runtime.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        for (var i = 0; i < 600; i++)
            await runtime.InjectAsync("d", RuntimeTestSupport.Message(i), timeout.Token);
        Assert.Equal(0, count);
        await runtime.DrainAsync(timeout.Token);
        Assert.Equal(600, count);
    }

    private static readonly DateTimeOffset T0 = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private static async Task<FlowDefinition> Load(string yaml)
    {
        var root = Path.Combine("D:\\Dev\\BuildArtifacts\\tmp", "scheduler-rounds", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(root, "flows"));
        Directory.CreateDirectory(Path.Combine(root, "secrets"));
        await File.WriteAllTextAsync(Path.Combine(root, "flows", "flow.yaml"), yaml);
        return await new FlowLoader(Path.Combine(root, "flows"), Path.Combine(root, "secrets")).LoadAsync("flow.yaml");
    }

    [Fact]
    public async Task Independent_branches_have_identical_ordered_trace_over_fifty_runs()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: z, type: inject, once: true, payload: 2 }
              - { id: a, type: inject, once: true, payload: 1 }
              - { id: dz, type: debug }
              - { id: da, type: debug }
            edges:
              - { id: ez, from: z, to: dz }
              - { id: ea, from: a, to: da }
            """);
        for (var run = 0; run < 50; run++)
        {
            await using var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
            var trace = new List<string>();
            runtime.DebugMessage += (id, _) => trace.Add(id);
            await runtime.StartAsync();
            Assert.Empty(trace);
            await runtime.AdvanceByAsync(TimeSpan.Zero);
            Assert.Equal(new[] { "da", "dz" }, trace);
        }
    }

    [Fact]
    public async Task Event_chain_finishes_at_the_producing_instant()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: src, type: inject, once: true, payload: 1 }
              - { id: middle, type: catch }
              - { id: sink, type: debug }
            edges:
              - { id: one, from: src, to: middle }
              - { id: two, from: middle, to: sink }
            """);
        await using var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        var trace = new List<DateTimeOffset?>();
        runtime.DebugMessage += (_, message) => trace.Add(message.LogicalTime);
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.Zero);
        Assert.Equal(T0, Assert.Single(trace));
        Assert.Equal(T0, runtime.Now);
    }

    [Fact]
    public async Task Two_senders_are_delivered_in_ordinal_sender_order()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: z, type: inject, once: true, payload: 2 }
              - { id: a, type: inject, once: true, payload: 1 }
              - { id: sink, type: debug }
            edges:
              - { id: ez, from: z, to: sink }
              - { id: ea, from: a, to: sink }
            """);
        await using var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(T0));
        var trace = new List<string>();
        runtime.DebugMessage += (_, message) => trace.Add(((JsonPayload)message.Payload).Value!.ToJsonString());
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.Zero);
        Assert.Equal(new[] { "1", "2" }, trace);
    }

    [Fact]
    public async Task Zero_delay_event_loop_is_bounded_and_reported()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: src, type: inject, once: true, payload: 1 }
              - { id: loop, type: catch }
            edges:
              - { id: start, from: src, to: loop }
              - { id: again, from: loop, to: loop }
            """);
        await using var runtime = new FlowRuntime(flow, new TestScriptEngine(), NullLoggerFactory.Instance, maxHops: 5000, clock: FlowClock.Simulated(T0));
        var statuses = new List<NodeStatus>();
        runtime.StatusChanged += statuses.Add;
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.Zero);
        Assert.Contains(statuses, status => status.ToString().Contains("ZERO_DELAY_LOOP", StringComparison.Ordinal));
    }
}
