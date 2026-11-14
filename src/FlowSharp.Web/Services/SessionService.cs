using System.Collections.Concurrent;
using FlowSharp.Connectors.Folder;
using FlowSharp.Connectors.Http;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Connectors.OpcUa;
using FlowSharp.Core;
using FlowSharp.Editor;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.CodeSharp;
using FlowSharp.Scripting.QBSharp;

namespace FlowSharp.Web;

public enum SessionClockMode { Real, Simulated }

/// <summary>The node factories of one session, composed like the console host does: connectors first, then script steps, then the runtime's built-ins.</summary>
public sealed class SessionResources : IAsyncDisposable
{
    private readonly ConnectionManager connections = new();
    private readonly MqttNodeFactory mqtt;
    private readonly OpcUaNodeFactory opcua;
    private readonly HttpNodeFactory http;
    private readonly FolderNodeFactory? folder;
    private readonly ScriptStepNodeFactory scripts = new();

    private SessionResources(FlowDefinition flow, IConfiguration configuration, string configRoot)
    {
        mqtt = new(flow, Path.Combine(configRoot, "pki"), connections);
        opcua = new(flow, Path.Combine(configRoot, "pki", "opcua"), connections);
        http = new(flow, ConnectorOptions.Http(configuration, configRoot));
        folder = flow.Nodes.Any(n => n.Type.StartsWith("folder-", StringComparison.Ordinal)) ? new FolderNodeFactory(flow, ConnectorOptions.Folder(configuration)) : null;
    }

    public static SessionResources Compose(FlowDefinition flow, IConfiguration configuration, string configRoot) => new(flow, configuration, configRoot);

    public INode? Create(INodeContext context) => mqtt.Create(context) ?? opcua.Create(context) ?? http.Create(context) ?? folder?.Create(context) ?? scripts.Create(context);

    public async ValueTask DisposeAsync()
    {
        await http.DisposeAsync();
        await opcua.DisposeAsync();
        await mqtt.DisposeAsync();
        await connections.DisposeAsync();
    }
}

/// <summary>One running (or paused) execution of a project, with what the pages show about it.</summary>
public sealed class SessionEntry(string id, string project, SessionClockMode clock, FlowRuntime runtime, TraceBuffer trace, SessionResources resources, DateTimeOffset origin, int nodeCount) : IAsyncDisposable
{
    public string Id { get; } = id;
    public string Project { get; } = project;
    public SessionClockMode Clock { get; } = clock;
    public FlowRuntime Runtime { get; } = runtime;
    public TraceBuffer Trace { get; } = trace;
    public DateTimeOffset Origin { get; } = origin;
    public DateTimeOffset StartedAt { get; } = DateTimeOffset.UtcNow;
    public int NodeCount { get; } = nodeCount;

    public FlowSessionState State => Runtime.State;
    /// <summary>Logical time since the start: simulated time for a simulated clock, elapsed running time for a real one.</summary>
    public TimeSpan Elapsed => Runtime.Now - Origin;

    public async ValueTask DisposeAsync()
    {
        await Runtime.DisposeAsync();
        await resources.DisposeAsync();
    }
}

public sealed record SessionSummary(string Id, string Project, string Clock, string State, double ElapsedSeconds, int Nodes, long Messages, long Errors);

/// <summary>
/// Creates, drives and stops the sessions of the web host. Sessions belong to this service, not to a page or a browser circuit: closing a tab
/// does not stop a run, and shutting the application down stops them all. At most one session per project: starting again restarts it.
/// </summary>
public sealed class SessionService(FlowSharpWebOptions options, ProjectStore store, IConfiguration configuration, ILoggerFactory logs) : IAsyncDisposable
{
    private static readonly DateTimeOffset SimulatedOrigin = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private readonly ConcurrentDictionary<string, SessionEntry> sessions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> errors = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim gate = new(1, 1);
    private long counter;

    public IReadOnlyList<SessionEntry> List() => sessions.Values.OrderBy(s => s.StartedAt).ToArray();
    public SessionEntry? Find(string id) => sessions.TryGetValue(id, out var s) ? s : null;
    public SessionEntry? ForProject(string project) => sessions.Values.FirstOrDefault(s => s.Project == project);
    public string? LastError(string project) => errors.TryGetValue(project, out var e) ? e : null;
    public void RecordError(string project, Exception error) => errors[project] = Describe(error);

    /// <summary>Error text fit to show: loader diagnostics are already sanitized; for anything else only the type is shown, as in the console host.</summary>
    public static string Describe(Exception error) => error switch
    {
        FlowDiagnosticException d => d.Message,
        ProjectException or FlowEditException => error.Message,
        _ => error.GetType().Name + " (details suppressed)"
    };

    public SessionSummary Summarize(SessionEntry e) =>
        new(e.Id, e.Project, e.Clock.ToString(), e.State.ToString(), Math.Round(e.Elapsed.TotalSeconds, 3), e.NodeCount, e.Trace.MessageCount, e.Trace.ErrorCount);

    public async Task<SessionEntry> StartAsync(string project, SessionClockMode clock, CancellationToken ct = default)
    {
        await gate.WaitAsync(ct);
        try
        {
            if (ForProject(project) is { } existing) { sessions.TryRemove(existing.Id, out _); await existing.DisposeAsync(); }
            errors.TryRemove(project, out _);
            SessionResources? resources = null; FlowRuntime? runtime = null;
            try
            {
                _ = store.Get(project);
                var flow = await store.Loader(placeholders: false).LoadAsync(ProjectStore.FlowPath(project), ct);
                resources = SessionResources.Compose(flow, configuration, store.ConfigRoot);
                var origin = clock == SessionClockMode.Simulated ? SimulatedOrigin : DateTimeOffset.UtcNow;
                var trace = new TraceBuffer(options.TraceCapacity, options.ResolvedShowPayloads, origin);
                runtime = new FlowRuntime(flow, new QBSharpEngine(), logs, overrideFactory: resources.Create,
                    clock: clock == SessionClockMode.Simulated ? FlowClock.Simulated(origin) : FlowClock.Real());
                runtime.DebugMessage += trace.AddMessage;
                runtime.StatusChanged += trace.AddStatus;
                await runtime.StartAsync(ct);
                var entry = new SessionEntry($"{project}-{Interlocked.Increment(ref counter)}", project, clock, runtime, trace, resources, origin, flow.Nodes.Count);
                sessions[entry.Id] = entry;
                return entry;
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                if (runtime is not null) await runtime.DisposeAsync();
                if (resources is not null) await resources.DisposeAsync();
                errors[project] = Describe(error);
                throw;
            }
        }
        finally { gate.Release(); }
    }

    public Task PauseAsync(string id) => Require(id).Runtime.PauseAsync();
    public Task ResumeAsync(string id) => Require(id).Runtime.ResumeAsync();

    /// <summary>Simulated clock only: moves logical time forward by <paramref name="by"/> (at most an hour at a time) and returns the number of instants run.</summary>
    public Task<int> AdvanceAsync(string id, TimeSpan by, CancellationToken ct = default)
    {
        var entry = Require(id);
        if (entry.Clock != SessionClockMode.Simulated) throw new InvalidOperationException("Only a session on the simulated clock can be advanced.");
        if (by < TimeSpan.Zero || by > TimeSpan.FromHours(1)) throw new ArgumentOutOfRangeException(nameof(by), "Advance by 0 to 3600 seconds.");
        return entry.Runtime.AdvanceByAsync(by, ct);
    }

    public async Task StopAsync(string id)
    {
        await gate.WaitAsync();
        try { if (sessions.TryRemove(id, out var entry)) await entry.DisposeAsync(); }
        finally { gate.Release(); }
    }

    private SessionEntry Require(string id) => Find(id) ?? throw new InvalidOperationException($"There is no session '{id}'.");

    public async ValueTask DisposeAsync()
    {
        await gate.WaitAsync();
        try
        {
            foreach (var id in sessions.Keys.ToArray())
                if (sessions.TryRemove(id, out var entry))
                    try { await entry.DisposeAsync(); } catch (Exception) { /* shutting down: one failing session must not keep the others running */ }
        }
        finally { gate.Release(); }
    }
}
