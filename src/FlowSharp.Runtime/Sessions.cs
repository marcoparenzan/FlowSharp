using System.Collections.Concurrent;
using FlowSharp.Core;
using Microsoft.Extensions.Logging;

namespace FlowSharp.Runtime;

/// <summary>
/// Lifecycle of one execution. Created -> Running &lt;-> Paused -> Stopping -> Stopped. <c>Stopped</c> is final, reached by stopping or disposing;
/// a stopped session is never restarted: create a new one. Pausing suspends the session clock only (see <see cref="FlowRuntime.PauseAsync"/>).
/// </summary>
public enum FlowSessionState { Created, Running, Paused, Stopping, Stopped }

/// <summary>What a session needs besides its program. Everything is optional.</summary>
public sealed record FlowSessionOptions
{
    /// <summary>Root of the persisted Context stores. Null keeps Context in memory.</summary>
    public string? StateRoot { get; init; }
    public Func<INodeContext, INode?>? NodeFactory { get; init; }
    public int MaxHops { get; init; } = 128;
    /// <summary>The session clock. Null is a real clock.</summary>
    public FlowClock? Clock { get; init; }
    /// <summary>Session-level default time participation, used when neither the component, an include nor the flow says otherwise. Inherit means Enable.</summary>
    public TimeParticipation Time { get; init; } = TimeParticipation.Inherit;
}

/// <summary>
/// Creates and tracks independent executions ("sessions") of programs. A session is a <see cref="FlowRuntime"/>: own mailboxes, workers,
/// Context stores, clock and schedule; two sessions of the same <see cref="FlowDefinition"/> share nothing. The manager does not start
/// sessions by itself (starting a host and starting a flow are different moments) and owns their shutdown: disposing the manager stops
/// and disposes every session, so the lifetime of a session depends on the manager, never on whoever observes it.
/// </summary>
public sealed class FlowSessionManager(IScriptEngine engine, ILoggerFactory logs) : IAsyncDisposable
{
    private readonly ConcurrentDictionary<string, FlowRuntime> _sessions = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>Registers a new session in state <see cref="FlowSessionState.Created"/>. Throws if the id is taken.</summary>
    public FlowRuntime Create(string id, FlowDefinition flow, FlowSessionOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        ArgumentNullException.ThrowIfNull(flow);
        options ??= new();
        var session = new FlowRuntime(flow, engine, logs, options.StateRoot, options.NodeFactory, options.MaxHops, options.Clock, options.Time);
        if (!_sessions.TryAdd(id, session))
        {
            // Never started, nothing to stop: release synchronously-created resources.
            _ = session.DisposeAsync().AsTask();
            throw new InvalidOperationException($"A session with id '{id}' already exists.");
        }
        return session;
    }

    public bool TryGet(string id, out FlowRuntime session) => _sessions.TryGetValue(id, out session!);
    public FlowRuntime Get(string id) => _sessions.TryGetValue(id, out var s) ? s : throw new KeyNotFoundException($"Unknown session '{id}'.");
    public IReadOnlyDictionary<string, FlowSessionState> States => _sessions.ToDictionary(p => p.Key, p => p.Value.State, StringComparer.Ordinal);

    /// <summary>Stops one session and forgets it. Unknown ids are ignored.</summary>
    public async Task StopAsync(string id)
    {
        if (_sessions.TryRemove(id, out var session)) await session.DisposeAsync();
    }

    /// <summary>Stops every session; failures do not prevent the others from stopping and are reported together.</summary>
    public async Task StopAllAsync()
    {
        var failures = new List<Exception>();
        foreach (var id in _sessions.Keys.ToArray())
            try { await StopAsync(id); } catch (Exception e) { failures.Add(e); }
        if (failures.Count > 0) throw new AggregateException(failures);
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        await StopAllAsync();
    }
}
