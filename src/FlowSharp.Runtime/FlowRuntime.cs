using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Core;
using Microsoft.Extensions.Logging;

namespace FlowSharp.Runtime;

/// <summary>One sequential worker and bounded mailbox per node. Drain is a quiescence barrier, not a producer barrier.</summary>
public sealed class FlowRuntime : IAsyncDisposable
{
    private readonly FlowDefinition _flow;
    private readonly IScriptEngine _engine;
    private readonly ILoggerFactory _logs;
    private readonly string? _stateRoot;
    private readonly Func<INodeContext, INode?>? _factory;
    private readonly int _maxHops;
    private readonly FlowClock _clock;
    private readonly TimeParticipation _sessionTime;
    private readonly object _scheduleLock = new();
    private readonly PriorityQueue<string, (DateTimeOffset At, long Sequence)> _schedule = new();
    private readonly SemaphoreSlim _advanceGate = new(1, 1);
    private long _scheduleSequence;
    private DateTimeOffset _start, _now;
    private Task _timeLoop = Task.CompletedTask;
    private volatile int _state;                       // FlowSessionState
    private TimeSpan _pausedTotal;                     // real clock: physical time spent paused (not part of logical time)
    private DateTimeOffset _pausedAtPhysical, _pausedAtLogical;
    private CancellationTokenSource _wake = new();
    private readonly Dictionary<string, Slot> _slots = new(StringComparer.Ordinal);
    private readonly HashSet<string> _cyclicEdges = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Node, string Port), List<EdgeDefinition>> _routes = new();
    private readonly Dictionary<string, List<string>> _successors = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _lifecycle = new(1, 1);
    private readonly object _completionLock = new();
    private TaskCompletionSource _idle = Completed();
    private long _pending;
    /// <summary>Zero-delay chains of trigger edges are cut after this many activation rounds at one logical instant.</summary>
    private const int MaxRoundsPerInstant = 1000;
    private DateTimeOffset _roundInstant;
    private int _roundCount;
    private sealed record Delivery(FlowMessage Message, string Sender, long Sequence);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, long> _senderSequences = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _roundGate = new(1, 1);
    private long _debugCount;
    private long _droppedCount;
    private bool _started;
    private bool _disposed;

    public FlowRuntime(FlowDefinition flow, IScriptEngine engine, ILoggerFactory loggerFactory,
        string? stateRoot = null, Func<INodeContext, INode?>? overrideFactory = null, int maxHops = 128, FlowClock? clock = null,
        TimeParticipation sessionTime = TimeParticipation.Inherit)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxHops, 1);
        _flow = flow; _engine = engine; _logs = loggerFactory; _stateRoot = stateRoot;
        _factory = overrideFactory; _maxHops = maxHops;
        _sessionTime = sessionTime;
        _clock = clock ?? FlowClock.Real();
        _start = _now = _clock.FixedStart ?? _clock.Provider.GetUtcNow();
    }

    /// <summary>Current logical time: the simulated instant, or the real clock minus the time spent paused (frozen while paused).</summary>
    public DateTimeOffset Now => _clock.IsSimulated ? _now : State == FlowSessionState.Paused ? _pausedAtLogical : _clock.Provider.GetUtcNow() - _pausedTotal;
    public FlowClock Clock => _clock;
    public FlowSessionState State => (FlowSessionState)_state;

    /// <summary>
    /// Suspends the session clock. No time-driven activation happens while paused and logical time does not advance
    /// (simulated: <see cref="AdvanceAsync"/> is refused; real: time stops and the paused interval is excluded from logical time).
    /// Event-driven nodes keep processing messages, step inputs keep latching, state is untouched. Does not suspend components or the
    /// session. Only a running session can be paused.
    /// </summary>
    public Task PauseAsync()
    {
        lock (_scheduleLock)
        {
            if (State != FlowSessionState.Running) throw new InvalidOperationException($"Only a running session can be paused (state: {State}).");
            _pausedAtPhysical = _clock.Provider.GetUtcNow();
            _pausedAtLogical = _clock.IsSimulated ? _now : _pausedAtPhysical - _pausedTotal;
            _state = (int)FlowSessionState.Paused;
        }
        Wake();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Resumes a paused clock. Real clock: scheduled instants are not caught up; they are shifted by the paused duration, so the first
    /// activation after the pause comes one remaining period later and the <see cref="TimeEvent.Interval"/> it sees excludes the pause.
    /// </summary>
    public Task ResumeAsync()
    {
        lock (_scheduleLock)
        {
            if (State != FlowSessionState.Paused) throw new InvalidOperationException($"Only a paused session can be resumed (state: {State}).");
            if (!_clock.IsSimulated) _pausedTotal += _clock.Provider.GetUtcNow() - _pausedAtPhysical;
            _state = (int)FlowSessionState.Running;
        }
        Wake();
        return Task.CompletedTask;
    }

    /// <summary>Stops the session (idempotent). Same as disposing it: in-flight work is cancelled, nodes are disposed, resources released.</summary>
    public ValueTask StopAsync() => DisposeAsync();

    private void Wake() => Interlocked.Exchange(ref _wake, new CancellationTokenSource()).Cancel();

    // Sleeps until the delay elapses (true) or the clock is paused/resumed (false). Cancelled by stop.
    private async Task<bool> SleepAsync(TimeSpan? delay)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token, _wake.Token);
        try
        {
            if (delay is null) await Task.Delay(Timeout.Infinite, linked.Token);
            else await Task.Delay(delay.Value, _clock.Provider, linked.Token);
            return true;
        }
        catch (OperationCanceledException) when (!_stop.IsCancellationRequested) { return false; }
    }

    public long DebugCount => Interlocked.Read(ref _debugCount);
    public long DroppedCount => Interlocked.Read(ref _droppedCount);
    /// <summary>Observers must return promptly. Exceptions are isolated; messages are independent observer-owned clones.</summary>
    public event Action<string, FlowMessage>? DebugMessage;
    public event Action<NodeStatus>? StatusChanged;

    private static TaskCompletionSource Completed()
    {
        var source = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        source.SetResult(); return source;
    }
    private void AddPending()
    {
        lock (_completionLock)
        {
            if (_pending++ == 0) _idle = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }
    private void CompletePending()
    {
        lock (_completionLock) { if (--_pending == 0) _idle.TrySetResult(); }
    }
    public async Task DrainAsync(CancellationToken ct = default)
    {
        if (_clock.IsSimulated)
        {
            await _roundGate.WaitAsync(ct);
            try
            {
                var rounds = 0;
                while (true)
                {
                    var batch = new List<(Slot Slot, FlowMessage Message, string Sender, long Sequence)>();
                    foreach (var slot in _slots.Values.OrderBy(s => s.Definition.Id, StringComparer.Ordinal))
                        while (slot.Mailbox.Reader.TryRead(out var delivery))
                            batch.Add((slot, delivery.Message, delivery.Sender, delivery.Sequence));
                    if (batch.Count == 0) return;
                    if (++rounds > MaxRoundsPerInstant)
                    {
                        foreach (var delivery in batch)
                        {
                            PublishStatus(new(delivery.Slot.Definition.Id, "error", "ZERO_DELAY_LOOP"));
                            CompletePending();
                        }
                        return;
                    }
                    foreach (var delivery in batch.OrderBy(d => d.Slot.Definition.Id, StringComparer.Ordinal)
                        .ThenBy(d => d.Sender, StringComparer.Ordinal).ThenBy(d => d.Sequence))
                        await HandleMessageAsync(delivery.Slot, delivery.Message);
                }
            }
            finally { _roundGate.Release(); }
        }
        Task idle;
        lock (_completionLock) idle = _idle.Task;
        await idle.WaitAsync(ct);
    }

    public async Task StartAsync(CancellationToken ct = default)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _stop.Token);
        ct = linked.Token;
        await _lifecycle.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_started) return;
            if (_slots.Count != 0) throw new InvalidOperationException("A failed start cannot be retried; dispose this runtime.");
            var flowContext = MakeStore("flows", _flow.Name);
            var globalContext = _stateRoot is null ? new ContextStore() : new ContextStore(Path.Combine(_stateRoot, "global.json"));
            await flowContext.InitializeAsync(ct);
            await globalContext.InitializeAsync(ct);
            foreach (var definition in _flow.Nodes)
            {
                if (definition.MailboxCapacity < 1) throw new ArgumentException("Mailbox capacity must be positive.");
                var nodeContext = MakeStore(Path.Combine("nodes", ContextStore.SafeName(_flow.Name)), definition.Id);
                await nodeContext.InitializeAsync(ct);
                var context = new RuntimeContext(this, definition, new(nodeContext, flowContext, globalContext), _logs.CreateLogger("FlowSharp.Node"));
                _slots.Add(definition.Id, new Slot(definition, context, _clock.IsSimulated));
            }
            // Every flow runs as nodes + edges, whether it was written with explicit edges or with wires.
            foreach (var edge in FlowGraph.Resolve(_flow))
            {
                if (!edge.Type.Equals("forward", StringComparison.Ordinal))
                    throw new FlowDiagnosticException(edge.Source, "EDGE_TYPE", $"Unsupported edge type '{edge.Type}'; only 'forward' is implemented.");
                var key = (edge.From.Node, edge.From.Port);
                if (!_routes.TryGetValue(key, out var list)) _routes[key] = list = [];
                list.Add(edge);
                if (!_successors.TryGetValue(edge.From.Node, out var next)) _successors[edge.From.Node] = next = [];
                next.Add(edge.To.Node);
            }
            // A time-driven component with an edge on its time port is trigger-driven: the clock no longer activates it, each arriving message does.
            var triggered = _routes.Values.SelectMany(x => x).Where(e => e.To.Port == FlowGraph.TimePort).Select(e => e.To.Node).ToHashSet(StringComparer.Ordinal);
            foreach (var slot in _slots.Values)
            {
                slot.Node = _factory?.Invoke(slot.Context) ?? await CreateNodeAsync(slot.Context, ct);
                if (slot.Node is IStepComponent step)
                {
                    slot.Step = new StepState(step, slot.Definition) { Triggered = triggered.Contains(slot.Definition.Id) };
                    if (step.FirstActivation && !slot.Step.Triggered) Schedule(slot.Definition.Id, _start);
                }
                else if (triggered.Contains(slot.Definition.Id))
                {
                    var edge = _routes.Values.SelectMany(x => x).First(e => e.To.Node == slot.Definition.Id && e.To.Port == FlowGraph.TimePort);
                    throw new FlowDiagnosticException(edge.Source, "TIME_PORT", $"Node '{slot.Definition.Id}' ({slot.Definition.Type}) is not time-driven, so its time port cannot be wired; it already reacts to its messages.");
                }
            }
            foreach (var edge in _routes.Values.SelectMany(x => x))
                if (Reaches(edge.To.Node, edge.From.Node, [])) _cyclicEdges.Add(edge.Id);
            _started = true;
            if (!_clock.IsSimulated)
                foreach (var slot in _slots.Values) slot.Worker = WorkAsync(slot);
            foreach (var slot in _slots.Values.OrderBy(s => s.Node!.IsSource)) await slot.Node!.StartAsync(ct);
            lock (_scheduleLock) _state = (int)FlowSessionState.Running;
            if (!_clock.IsSimulated && _slots.Values.Any(s => s.Step is not null)) _timeLoop = RealTimeLoopAsync();
        }
        finally { _lifecycle.Release(); }
    }

    // ---- Time -----------------------------------------------------------------------------------------------------
    // At each logical instant the due step components (1) freeze their latched inputs and state, (2) compute, reading only the
    // frozen values, (3) publish new states and reschedule, (4) send outputs stamped with the instant. Because (2) reads nothing
    // written in the same instant, the order in which components are computed cannot change the result.

    private void Schedule(string nodeId, DateTimeOffset at, bool wake = false)
    {
        lock (_scheduleLock) _schedule.Enqueue(nodeId, (at, _scheduleSequence++));
        if (wake) Wake();   // the real-time loop may be waiting for a later instant, or for any instant at all
    }

    /// <summary>The effective participation: runtime override, else the loader-resolved value (node, include, flow), else the session default, else enabled.</summary>
    private bool IsTimeEnabled(Slot slot)
    {
        var value = slot.Step!.RuntimeOverride != TimeParticipation.Inherit ? slot.Step.RuntimeOverride
            : slot.Definition.Time != TimeParticipation.Inherit ? slot.Definition.Time : _sessionTime;
        return value != TimeParticipation.Disable;
    }

    /// <summary>The effective time participation of a time-driven component (see <see cref="SetTimeParticipation"/>).</summary>
    public TimeParticipation GetTimeParticipation(string nodeId) => IsTimeEnabled(StepSlot(nodeId)) ? TimeParticipation.Enable : TimeParticipation.Disable;

    /// <summary>
    /// Sets a runtime override of one time-driven component's participation; <see cref="TimeParticipation.Inherit"/> removes the override.
    /// It applies from the next logical instant. <b>Disabled</b>: its due activations are skipped (not run, not queued, state untouched), its
    /// periodic schedule keeps advancing on its original grid, and data messages are still latched. <b>Re-enabled</b>: no catch-up, no activation is
    /// replayed; a periodic component runs at its next grid instant, and that activation has <see cref="TimeEvent.Resumed"/> set and an
    /// <see cref="TimeEvent.Interval"/> covering the whole time since its previous activation. A component driven only by one-shot requests
    /// lost its pending request while disabled; on re-enable it is activated once at the current instant (also <c>Resumed</c>) so it can re-arm itself.
    /// </summary>
    public void SetTimeParticipation(string nodeId, TimeParticipation value)
    {
        var slot = StepSlot(nodeId);
        var step = slot.Step!;
        bool rearm;
        lock (_scheduleLock)
        {
            step.RuntimeOverride = value;
            rearm = step.Dropped && IsTimeEnabled(slot);
            if (rearm) step.Dropped = false;
        }
        if (rearm) Schedule(nodeId, Now, wake: true);
    }

    private Slot StepSlot(string nodeId)
    {
        if (!_started) throw new InvalidOperationException("StartAsync must precede changing time participation.");
        if (!_slots.TryGetValue(nodeId, out var slot)) throw new ArgumentException("Unknown node ID.", nameof(nodeId));
        return slot.Step is not null ? slot : throw new InvalidOperationException($"Node '{nodeId}' is not time-driven; time participation applies to time-driven components only.");
    }

    private bool TryPeekNext(out DateTimeOffset at)
    {
        lock (_scheduleLock)
        {
            if (_schedule.TryPeek(out _, out var key)) { at = key.At; return true; }
            at = default; return false;
        }
    }

    /// <summary>
    /// Simulated clock only: processes every scheduled instant up to <paramref name="until"/>, in order, waiting after each one until
    /// all messages it caused have been handled; then sets the logical time to <paramref name="until"/>. Returns the number of instants.
    /// </summary>
    public async Task<int> AdvanceAsync(DateTimeOffset until, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_clock.IsSimulated) throw new InvalidOperationException("AdvanceAsync requires a simulated clock.");
        if (!_started) throw new InvalidOperationException("StartAsync must precede AdvanceAsync.");
        if (State == FlowSessionState.Paused) throw new InvalidOperationException("The session clock is paused; resume it before advancing.");
        await _advanceGate.WaitAsync(ct);
        try
        {
            await DrainAsync(ct);
            var instants = 0;
            while (TryPeekNext(out var next) && next <= until)
            {
                // A pause requested while advancing takes effect between instants: the current instant always completes.
                if (State == FlowSessionState.Paused) return instants;
                await ProcessInstantAsync(next, ct);
                await DrainAsync(ct);
                instants++;
            }
            if (State != FlowSessionState.Paused && until > _now) _now = until;
            return instants;
        }
        finally { _advanceGate.Release(); }
    }

    /// <summary>Simulated clock only: advances by <paramref name="duration"/> of logical time.</summary>
    public Task<int> AdvanceByAsync(TimeSpan duration, CancellationToken ct = default) => AdvanceAsync(Now + duration, ct);

    // Real clock: each instant is the scheduled time, not the wake-up time, so periods do not drift. If processing falls behind,
    // overdue instants are processed back to back (none is skipped).
    private async Task RealTimeLoopAsync()
    {
        try
        {
            while (!_stop.IsCancellationRequested)
            {
                // Nothing scheduled (for example a one-shot component that was disabled): wait until something is scheduled or the session stops.
                if (!TryPeekNext(out var next) || State == FlowSessionState.Paused) { await SleepAsync(null); continue; }
                var wait = next - Now;
                if (wait > TimeSpan.Zero && !await SleepAsync(wait)) continue;                 // woken by pause/resume: re-evaluate
                if (State == FlowSessionState.Paused) continue;
                await ProcessInstantAsync(next, _stop.Token);
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
    }

    private async Task ProcessInstantAsync(DateTimeOffset at, CancellationToken ct)
    {
        var due = new SortedSet<string>(StringComparer.Ordinal);
        lock (_scheduleLock)
            while (_schedule.TryPeek(out var id, out var key) && key.At <= at) { _schedule.Dequeue(); due.Add(id); }
        if (_clock.IsSimulated) _now = at;
        // Trigger edges allow zero-delay loops between time-driven components: bound the rounds at one instant.
        if (at == _roundInstant) _roundCount++; else { _roundInstant = at; _roundCount = 1; }
        if (_roundCount > MaxRoundsPerInstant)
        {
            foreach (var id in due) { PublishStatus(new(id, "error", "ZERO_DELAY_LOOP")); _slots[id].Step?.TakeTrigger(); }
            return;
        }
        // Components whose time participation is disabled skip this instant: not stepped, not counted, periodic schedule kept on its grid.
        var work = new List<Slot>();
        foreach (var id in due)
        {
            var slot = _slots[id];
            if (IsTimeEnabled(slot)) { work.Add(slot); continue; }
            lock (_scheduleLock) { slot.Step!.Skipped = true; if (slot.Step.Component.Period is not { } p || p <= TimeSpan.Zero) slot.Step.Dropped = true; }
            if (!slot.Step!.Triggered && slot.Step.Component.Period is { } period && period > TimeSpan.Zero) Schedule(id, at + period);
        }
        if (work.Count == 0) return;
        // (1) freeze
        var frozen = work.Select(s => s.Step!.Freeze()).ToArray();
        // (2) compute from frozen values only
        var results = new StepResult?[work.Count];
        for (var i = 0; i < work.Count; i++)
        {
            var step = work[i].Step!;
            bool resumed;
            lock (_scheduleLock) { resumed = step.Skipped; step.Skipped = false; }
            var time = new TimeEvent(at, step.Last is { } last ? at - last : TimeSpan.Zero, step.Count, resumed);
            try { results[i] = await step.Component.StepAsync(new StepInput(time, step.State?.DeepClone(), frozen[i], step.TakeTrigger()), ct); }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
            catch (Exception error)
            {
                PublishStatus(new(work[i].Definition.Id, "error", error is FlowDiagnosticException d ? d.Code : "STEP_ERROR"));
                work[i].Context.Logger.LogWarning("Step failed at a logical instant; state kept, next activations continue.");
            }
        }
        // (3) publish states and reschedule
        for (var i = 0; i < work.Count; i++)
        {
            var step = work[i].Step!;
            step.Last = at; step.Count++;
            if (results[i] is { } result) step.State = result.State;
            if (step.Triggered) continue;   // trigger-driven: no period and no self-scheduled activation
            if (step.Component.Period is { } period && period > TimeSpan.Zero) Schedule(work[i].Definition.Id, at + period);
            if (results[i]?.NextIn is { } next && next > TimeSpan.Zero) Schedule(work[i].Definition.Id, at + next);
        }
        // (4) outputs, stamped with the instant
        for (var i = 0; i < work.Count; i++)
        {
            if (results[i] is not { } result) continue;
            var definition = work[i].Definition;
            foreach (var output in result.Outputs)
            {
                var port = IndexOf(definition.OutputNames, output.Port);
                try
                {
                    if (port < 0) throw new RouteException("INVALID_PORT");
                    await SendAsync(definition, port, new FlowMessage { Payload = output.Payload, LogicalTime = at }, ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
                catch (Exception error) { PublishStatus(new(definition.Id, "error", error is RouteException r ? r.Code : "STEP_OUTPUT")); }
            }
        }
    }

    private static int IndexOf(IReadOnlyList<string> names, string name)
    {
        for (var i = 0; i < names.Count; i++) if (names[i] == name) return i;
        return -1;
    }

    private bool Reaches(string from, string target, HashSet<string> seen)
    {
        if (from == target) return true;
        if (!seen.Add(from)) return false;
        return _successors.TryGetValue(from, out var next) && next.Any(n => Reaches(n, target, seen));
    }

    private ContextStore MakeStore(string directory, string name) => _stateRoot is null ? new() :
        new(Path.Combine(_stateRoot, directory, ContextStore.SafeName(name) + ".json"));

    private async ValueTask<INode> CreateNodeAsync(RuntimeContext context, CancellationToken ct)
    {
        return context.Definition.Type.ToLowerInvariant() switch
        {
            "inject" => new InjectNode(context),
            "debug" => new DebugNode(this, context),
            "script" => new ScriptAdapter(await _engine.CompileAsync(context.Definition, context, ct)),
            "catch" => new PassNode(context),
            "status" => new StatusSourceNode(context, this),
            "comment" => new CommentNode(),
            "pid" => new PidNode(context.Definition),
            "first-order" => new FirstOrderNode(context.Definition),
            _ => throw new NotSupportedException($"Unsupported node type '{context.Definition.Type}'; register an explicit factory for connectors.")
        };
    }

    public async Task InjectAsync(string nodeId, FlowMessage message, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_started) throw new InvalidOperationException("StartAsync must precede injection.");
        if (!_slots.TryGetValue(nodeId, out var slot)) throw new ArgumentException("Unknown node ID.", nameof(nodeId));
        await EnqueueAsync(slot, message.DeepClone(), ct);
    }

    private async ValueTask EnqueueAsync(Slot slot, FlowMessage owned, CancellationToken ct, bool failOnFull = false, string sender = "")
    {
        owned = owned with { LogicalTime = owned.LogicalTime ?? Now, ReceivedAt = _clock.Provider.GetUtcNow() };
        // Step components do not process messages: the last message per input port is latched for the next instant.
        if (slot.Step is { } step) { step.Latch(owned); return; }
        var delivery = new Delivery(owned, sender, _senderSequences.AddOrUpdate(sender, 0, (_, sequence) => sequence + 1));
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _stop.Token);
        AddPending();
        var accepted = false;
        try
        {
            if (failOnFull)
            {
                if (!await slot.WriterGate.WaitAsync(0, linked.Token)) throw new RouteException("CYCLIC_BACKPRESSURE");
            }
            else await slot.WriterGate.WaitAsync(linked.Token);
            try
            {
                linked.Token.ThrowIfCancellationRequested();
                if (slot.Definition.MailboxPolicy == MailboxPolicy.DropOldest)
                {
                    while (!slot.Mailbox.Writer.TryWrite(delivery))
                    {
                        linked.Token.ThrowIfCancellationRequested();
                        if (slot.Mailbox.Reader.TryRead(out var discarded))
                        {
                            Interlocked.Increment(ref _droppedCount);
                            PublishStatus(new(slot.Definition.Id, "dropped", "MAILBOX_DROP_OLDEST"));
                            slot.Context.Logger.LogWarning("Mailbox overflow discarded an accepted message; transport acknowledgments are not revoked.");
                            CompletePending();
                        }
                        else if (slot.Mailbox.Reader.Completion.IsCompleted) throw new OperationCanceledException(_stop.Token);
                    }
                }
                else if (failOnFull)
                {
                    if (!slot.Mailbox.Writer.TryWrite(delivery)) throw new RouteException("CYCLIC_BACKPRESSURE");
                }
                else await slot.Mailbox.Writer.WriteAsync(delivery, linked.Token);
                accepted = true;
            }
            finally { slot.WriterGate.Release(); }
        }
        finally
        {
            if (!accepted) CompletePending();
        }
    }

    /// <summary>A message on a time port: the component is activated at the current instant, carrying the message (the clock no longer activates it).</summary>
    private void Trigger(Slot slot, FlowMessage owned)
    {
        owned = owned with { LogicalTime = owned.LogicalTime ?? Now, ReceivedAt = _clock.Provider.GetUtcNow() };
        slot.Step!.SetTrigger(owned);
        Schedule(slot.Definition.Id, Now, wake: true);
    }

    private async ValueTask SendAsync(NodeDefinition source, int port, FlowMessage message, CancellationToken ct)
    {
        if (port < 0 || port >= source.Outputs) throw new RouteException("INVALID_PORT");
        if (message.Hops >= _maxHops) throw new RouteException("MAX_HOPS");
        if (!_routes.TryGetValue((source.Id, source.OutputNames[port]), out var edges)) return;
        // Clone every branch before waiting on any mailbox: mutations after Send begins cannot leak to later branches.
        // A forward edge delivers the message unchanged to its target input port, in edge order.
        var deliveries = edges.Select(e => (e, _slots[e.To.Node], message.DeepClone() with { Hops = message.Hops + 1, Port = e.To.Port })).ToArray();
        foreach (var (edge, slot, owned) in deliveries)
        {
            if (edge.To.Port == FlowGraph.TimePort) Trigger(slot, owned);
            else await EnqueueAsync(slot, owned, ct, _cyclicEdges.Contains(edge.Id), source.Id);
        }
    }

    private async Task WorkAsync(Slot slot)
    {
        try
        {
            await foreach (var message in slot.Mailbox.Reader.ReadAllAsync(_stop.Token))
            {
                await HandleMessageAsync(slot, message.Message);
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        finally
        {
            while (slot.Mailbox.Reader.TryRead(out _)) CompletePending();
        }
    }

    private async Task HandleMessageAsync(Slot slot, FlowMessage message)
    {
        try { await slot.Node!.OnMessageAsync(message, _stop.Token); }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        catch (Exception error)
        {
            PublishStatus(new(slot.Definition.Id, "error", error is RouteException route ? route.Code : error is FlowDiagnosticException diagnostic ? diagnostic.Code : "NODE_ERROR"));
            if (message.Error is null)
            {
                try { await RouteErrorAsync(slot.Definition.Id, message, error); }
                catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
                catch (Exception) { PublishStatus(new(slot.Definition.Id, "error", "CATCH_DELIVERY_FAILED")); }
            }
        }
        finally { CompletePending(); }
    }

    private async ValueTask RouteErrorAsync(string source, FlowMessage message, Exception error)
    {
        var code = error is RouteException route ? route.Code : error is FlowDiagnosticException diagnostic ? diagnostic.Code : "NODE_ERROR";
        foreach (var slot in _slots.Values.Where(s => s.Definition.Type.Equals("catch", StringComparison.OrdinalIgnoreCase)))
        {
            var scope = slot.Definition.Settings["scope"];
            if (scope is JsonArray list && !list.Any(x => x?.GetValue<string>() == source)) continue;
            if (scope is not null && scope is not JsonArray && scope.ToString() != "all") continue;
            var owned = message.DeepClone() with { Hops = 0, Error = new(source, code, "Node processing failed (" + code + ").") };
            await EnqueueAsync(slot, owned, _stop.Token, failOnFull: true);
        }
    }

    private void PublishStatus(NodeStatus status)
    {
        if (StatusChanged is not { } handlers) return;
        foreach (Action<NodeStatus> handler in handlers.GetInvocationList())
            try { handler(status); } catch (Exception) { /* Observers cannot fault workers. */ }
    }
    private void PublishDebug(string node, FlowMessage message)
    {
        Interlocked.Increment(ref _debugCount);
        if (DebugMessage is not { } handlers) return;
        foreach (Action<string, FlowMessage> handler in handlers.GetInvocationList())
            try { handler(node, message.DeepClone()); } catch (Exception) { }
    }

    public async ValueTask DisposeAsync()
    {
        // Cancel first, outside the lifecycle gate, to release blocked writers and starts.
        lock (_scheduleLock) { if (State != FlowSessionState.Stopped) _state = (int)FlowSessionState.Stopping; }
        await _stop.CancelAsync();
        await _lifecycle.WaitAsync();
        try
        {
            if (_disposed) return;
            _disposed = true;
            foreach (var slot in _slots.Values) slot.Mailbox.Writer.TryComplete();
            await Task.WhenAll(_slots.Values.Select(s => s.Worker));
            await _timeLoop;
            List<Exception> failures = [];
            foreach (var slot in _slots.Values)
            {
                if (slot.Node is not null)
                    try { await slot.Node.DisposeAsync(); } catch (Exception error) { failures.Add(error); }
            }
            await DrainAsync();
            if (failures.Count > 0) throw new AggregateException(failures);
        }
        finally { _state = (int)FlowSessionState.Stopped; _lifecycle.Release(); }
    }

    private sealed class Slot(NodeDefinition definition, RuntimeContext context, bool simulated)
    {
        public NodeDefinition Definition { get; } = definition;
        public RuntimeContext Context { get; } = context;
        public Channel<Delivery> Mailbox { get; } = simulated && definition.MailboxPolicy == MailboxPolicy.Block
            ? Channel.CreateUnbounded<Delivery>(new UnboundedChannelOptions
                { SingleReader = false, SingleWriter = false, AllowSynchronousContinuations = false })
            : Channel.CreateBounded<Delivery>(new BoundedChannelOptions(definition.MailboxCapacity)
                { FullMode = BoundedChannelFullMode.Wait, SingleReader = false, SingleWriter = false, AllowSynchronousContinuations = false });
        public SemaphoreSlim WriterGate { get; } = new(1, 1);
        public INode? Node { get; set; }
        public Task Worker { get; set; } = Task.CompletedTask;
        public StepState? Step { get; set; }
    }
    /// <summary>Per step component: state, latched inputs (pending = since the last freeze), activation bookkeeping.</summary>
    private sealed class StepState(IStepComponent component, NodeDefinition definition)
    {
        private readonly object _gate = new();
        private readonly Dictionary<string, FlowMessage> _pending = new(StringComparer.Ordinal);
        private readonly Dictionary<string, FlowMessage> _committed = new(StringComparer.Ordinal);
        public IStepComponent Component { get; } = component;
        public JsonNode? State { get; set; } = component.InitialState?.DeepClone();
        public DateTimeOffset? Last { get; set; }
        public long Count { get; set; }
        /// <summary>Runtime override of the participation (Inherit = none).</summary>
        public TimeParticipation RuntimeOverride { get; set; }
        /// <summary>An activation was skipped since the last real one (set while disabled; reported once as TimeEvent.Resumed).</summary>
        public bool Skipped { get; set; }
        /// <summary>A one-shot-driven component lost its pending request while disabled and needs re-arming on enable.</summary>
        public bool Dropped { get; set; }
        /// <summary>The time port has an edge: activated by the messages that arrive there, not by the clock.</summary>
        public bool Triggered { get; init; }
        private FlowMessage? _trigger;
        public void SetTrigger(FlowMessage message) { lock (_gate) _trigger = message; }
        public FlowMessage? TakeTrigger() { lock (_gate) { var t = _trigger; _trigger = null; return t; } }
        public void Latch(FlowMessage message)
        {
            lock (_gate) _pending[message.Port ?? definition.InputNames[0]] = message;
        }
        public IReadOnlyDictionary<string, FlowMessage> Freeze()
        {
            lock (_gate)
            {
                foreach (var pair in _pending) _committed[pair.Key] = pair.Value;
                _pending.Clear();
                return _committed.ToDictionary(p => p.Key, p => p.Value.DeepClone(), StringComparer.Ordinal);
            }
        }
    }
    private sealed class RuntimeContext(FlowRuntime runtime, NodeDefinition definition, ContextScopes scopes, ILogger logger) : INodeContext
    {
        public NodeDefinition Definition => definition;
        public ContextScopes Context => scopes;
        public ILogger Logger => logger;
        public ValueTask SendAsync(int port, FlowMessage message, CancellationToken ct = default) => runtime.SendAsync(definition, port, message, ct);
        public ValueTask ReceiveAsync(FlowMessage message, CancellationToken ct = default) => runtime.EnqueueAsync(runtime._slots[definition.Id], message.DeepClone(), ct);
        public void Status(string state, string? text = null) => runtime.PublishStatus(new(definition.Id, state, text));
        public DateTimeOffset Now => runtime.Now;
    }
    private sealed class RouteException(string code) : Exception(code) { public string Code { get; } = code; }
    private class PassNode(INodeContext context) : INode
    {
        protected INodeContext Context { get; } = context;
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public virtual ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => Context.SendAsync(0, message, ct);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
    private sealed class DebugNode(FlowRuntime runtime, INodeContext context) : PassNode(context)
    {
        public override ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default)
        {
            // No payload, properties, topic, exception text, or user-controlled IDs in logs.
            Context.Logger.LogInformation("Debug message received; hop count {Hops}", message.Hops);
            runtime.PublishDebug(Context.Definition.Id, message);
            return ValueTask.CompletedTask;
        }
    }
    private sealed class StatusNode(INodeContext context) : PassNode(context)
    {
        public override ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default)
        {
            Context.Status("active");
            return base.OnMessageAsync(message, ct);
        }
    }
    private sealed class CommentNode : INode
    {
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
    private sealed class ScriptAdapter(IScriptNode script) : INode
    {
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => script.OnMessageAsync(message, ct);
        public ValueTask DisposeAsync() => script.DisposeAsync();
    }
}
