using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Web.Tests;

public sealed class SessionServiceTests
{
    private static SessionService Service(TestConfig config, FlowSharpWebOptions? options = null)
    {
        options ??= config.Options();
        return new SessionService(options, new ProjectStore(options), new ConfigurationBuilder().Build(), NullLoggerFactory.Instance);
    }

    [Fact]
    public async Task A_simulated_session_advances_on_request_and_traces_what_the_debug_nodes_receive()
    {
        var config = new TestConfig("pid-loop");
        await using var service = Service(config);
        var session = await service.StartAsync("pid-loop", SessionClockMode.Simulated);
        Assert.Equal(FlowSessionState.Running, session.State);
        Assert.Equal(4, session.NodeCount);
        Assert.Equal(0, session.Trace.MessageCount);                                          // nothing happens until the clock advances

        var instants = await service.AdvanceAsync(session.Id, TimeSpan.FromSeconds(2));
        Assert.Equal(21, instants);                                                           // 0, 0.1 .. 2.0 s
        Assert.Equal(21, session.Trace.MessageCount);
        Assert.Equal(TimeSpan.FromSeconds(2), session.Elapsed);
        var newest = session.Trace.Latest(1)[0];
        Assert.Equal("scope", newest.Node);
        Assert.Equal("0.8653061770353885", newest.Text);                                      // the number the samples README quotes at t = 2 s
        Assert.Equal(TimeSpan.FromSeconds(2), newest.At);

        var summary = service.Summarize(session);
        Assert.Equal(("pid-loop", "Simulated", "Running", 2.0, 21L, 0L), (summary.Project, summary.Clock, summary.State, summary.ElapsedSeconds, summary.Messages, summary.Errors));
    }

    [Fact]
    public async Task Pause_stops_the_clock_resume_continues_and_stop_removes_the_session()
    {
        var config = new TestConfig("pid-loop");
        await using var service = Service(config);
        var session = await service.StartAsync("pid-loop", SessionClockMode.Simulated);
        await service.AdvanceAsync(session.Id, TimeSpan.FromSeconds(1));
        await service.PauseAsync(session.Id);
        Assert.Equal(FlowSessionState.Paused, session.State);
        await Assert.ThrowsAsync<InvalidOperationException>(() => service.AdvanceAsync(session.Id, TimeSpan.FromSeconds(1)));
        await service.ResumeAsync(session.Id);
        await service.AdvanceAsync(session.Id, TimeSpan.FromSeconds(1));
        Assert.Equal(TimeSpan.FromSeconds(2), session.Elapsed);
        await service.StopAsync(session.Id);
        Assert.Equal(FlowSessionState.Stopped, session.State);
        Assert.Null(service.Find(session.Id));
        Assert.Empty(service.List());
        await service.StopAsync(session.Id);                                                  // stopping twice is harmless
    }

    [Fact]
    public async Task Advancing_is_only_for_simulated_clocks_and_within_limits()
    {
        var config = new TestConfig("hello");
        await using var service = Service(config);
        var real = await service.StartAsync("hello", SessionClockMode.Real);
        await Assert.ThrowsAsync<InvalidOperationException>(() => service.AdvanceAsync(real.Id, TimeSpan.FromSeconds(1)));
        var simulated = await service.StartAsync("hello", SessionClockMode.Simulated);        // restarting replaces the session of that project
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => service.AdvanceAsync(simulated.Id, TimeSpan.FromSeconds(-1)));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => service.AdvanceAsync(simulated.Id, TimeSpan.FromHours(2)));
        await Assert.ThrowsAsync<InvalidOperationException>(() => service.AdvanceAsync("nope", TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task Starting_a_project_again_restarts_it_and_stops_the_previous_run()
    {
        var config = new TestConfig("hello", "ports");
        await using var service = Service(config);
        var first = await service.StartAsync("hello", SessionClockMode.Simulated);
        var other = await service.StartAsync("ports", SessionClockMode.Simulated);
        var second = await service.StartAsync("hello", SessionClockMode.Simulated);
        Assert.Equal(FlowSessionState.Stopped, first.State);                                  // replaced
        Assert.Equal(FlowSessionState.Running, other.State);                                  // a different project is left alone
        Assert.Equal(FlowSessionState.Running, second.State);
        Assert.NotEqual(first.Id, second.Id);
        Assert.Equal(["ports", "hello"], service.List().Select(s => s.Project));
        Assert.Same(second, service.ForProject("hello"));
    }

    [Fact]
    public async Task Event_driven_flows_trace_their_messages_at_once_and_errors_are_counted()
    {
        var config = new TestConfig("errors");
        await using var service = Service(config);
        var session = await service.StartAsync("errors", SessionClockMode.Simulated);
        await service.AdvanceAsync(session.Id, TimeSpan.Zero);                                // lets the injected messages drain
        Assert.Equal(2, session.Trace.MessageCount);
        Assert.Equal(1, session.Trace.ErrorCount);
        var rows = session.Trace.Latest(10);
        Assert.Contains(rows, r => r.Node == "problems" && r.Error is not null && r.Error.StartsWith("double:", StringComparison.Ordinal));
        Assert.Contains(rows, r => r.Node == "result" && r.Text.Contains("\"doubled\":42", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Payloads_follow_the_option()
    {
        var config = new TestConfig("hello");
        await using var visible = Service(config, config.Options(showPayloads: true));
        var shown = await visible.StartAsync("hello", SessionClockMode.Simulated);
        await visible.AdvanceAsync(shown.Id, TimeSpan.Zero);
        Assert.Contains("Hello, FlowSharp!", shown.Trace.Latest(1)[0].Text);

        await using var hidden = Service(config, config.Options(showPayloads: false));
        var secret = await hidden.StartAsync("hello", SessionClockMode.Simulated);
        await hidden.AdvanceAsync(secret.Id, TimeSpan.Zero);
        Assert.Equal("(hidden)", secret.Trace.Latest(1)[0].Text);
    }

    [Fact]
    public async Task A_project_that_cannot_start_leaves_no_session_and_records_why()
    {
        var config = new TestConfig("hello");
        config.AddFile("broken", "flow.yaml", "schema: 2\nnodes:\n  - { id: a, type: not-a-type }\n");
        await using var service = Service(config);
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => service.StartAsync("broken", SessionClockMode.Real));
        Assert.Null(service.ForProject("broken"));
        Assert.Contains("SCHEMA", service.LastError("broken"));
        await Assert.ThrowsAsync<ProjectException>(() => service.StartAsync("missing", SessionClockMode.Real));
        Assert.Contains("no project", service.LastError("missing"));
        _ = await service.StartAsync("hello", SessionClockMode.Real);                         // other projects are not affected
        Assert.Null(service.LastError("hello"));
    }

    [Fact]
    public async Task Error_text_never_carries_exception_details_other_than_loader_diagnostics()
    {
        Assert.Equal("InvalidOperationException (details suppressed)", SessionService.Describe(new InvalidOperationException("password=hunter2")));
        Assert.Equal("a.yaml(1,1): SCHEMA: Bad.", SessionService.Describe(new FlowDiagnosticException(new("a.yaml"), "SCHEMA", "Bad.")));
        await Task.CompletedTask;
    }

    [Fact]
    public async Task Disposing_the_service_stops_every_session()
    {
        var config = new TestConfig("hello", "ports");
        var service = Service(config);
        var a = await service.StartAsync("hello", SessionClockMode.Simulated);
        var b = await service.StartAsync("ports", SessionClockMode.Real);
        await service.DisposeAsync();
        Assert.Equal(FlowSessionState.Stopped, a.State);
        Assert.Equal(FlowSessionState.Stopped, b.State);
        Assert.Empty(service.List());
    }

    [Fact]
    public async Task Script_steps_run_in_a_session_because_the_factory_is_registered()
    {
        var config = new TestConfig("script-loop");
        await using var service = Service(config);
        var session = await service.StartAsync("script-loop", SessionClockMode.Simulated);
        await service.AdvanceAsync(session.Id, TimeSpan.FromSeconds(2));
        Assert.Equal(0, session.Trace.ErrorCount);
        Assert.Equal("0.8653061770353885", session.Trace.Latest(1)[0].Text);                  // Python controller + MATLAB plant: the same number as the native loop
    }
}
