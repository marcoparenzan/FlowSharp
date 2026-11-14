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
    private readonly Dictionary<string, Slot> _slots = new(StringComparer.Ordinal);
    private readonly HashSet<string> _cyclicEdges = new(StringComparer.Ordinal);
    private readonly Dictionary<(string Node, string Port), List<EdgeDefinition>> _routes = new();
    private readonly Dictionary<string, List<string>> _successors = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _lifecycle = new(1, 1);
    private readonly object _completionLock = new();
    private TaskCompletionSource _idle = Completed();
    private long _pending;
    private long _debugCount;
    private long _droppedCount;
    private bool _started;
    private bool _disposed;

    public FlowRuntime(FlowDefinition flow, IScriptEngine engine, ILoggerFactory loggerFactory,
        string? stateRoot = null, Func<INodeContext, INode?>? overrideFactory = null, int maxHops = 128)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxHops, 1);
        _flow = flow; _engine = engine; _logs = loggerFactory; _stateRoot = stateRoot;
        _factory = overrideFactory; _maxHops = maxHops;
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
                _slots.Add(definition.Id, new Slot(definition, context));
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
            foreach (var slot in _slots.Values)
                slot.Node = _factory?.Invoke(slot.Context) ?? await CreateNodeAsync(slot.Context, ct);
            foreach (var edge in _routes.Values.SelectMany(x => x))
                if (Reaches(edge.To.Node, edge.From.Node, [])) _cyclicEdges.Add(edge.Id);
            _started = true;
            foreach (var slot in _slots.Values) slot.Worker = WorkAsync(slot);
            foreach (var slot in _slots.Values.OrderBy(s => s.Node!.IsSource)) await slot.Node!.StartAsync(ct);
        }
        finally { _lifecycle.Release(); }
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

    private async ValueTask EnqueueAsync(Slot slot, FlowMessage owned, CancellationToken ct, bool failOnFull = false)
    {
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
                    while (!slot.Mailbox.Writer.TryWrite(owned))
                    {
                        linked.Token.ThrowIfCancellationRequested();
                        if (slot.Mailbox.Reader.TryRead(out _))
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
                    if (!slot.Mailbox.Writer.TryWrite(owned)) throw new RouteException("CYCLIC_BACKPRESSURE");
                }
                else await slot.Mailbox.Writer.WriteAsync(owned, linked.Token);
                accepted = true;
            }
            finally { slot.WriterGate.Release(); }
        }
        finally { if (!accepted) CompletePending(); }
    }

    private async ValueTask SendAsync(NodeDefinition source, int port, FlowMessage message, CancellationToken ct)
    {
        if (port < 0 || port >= source.Outputs) throw new RouteException("INVALID_PORT");
        if (message.Hops >= _maxHops) throw new RouteException("MAX_HOPS");
        if (!_routes.TryGetValue((source.Id, source.OutputNames[port]), out var edges)) return;
        // Clone every branch before waiting on any mailbox: mutations after Send begins cannot leak to later branches.
        // A forward edge delivers the message unchanged to its target input port, in edge order.
        var deliveries = edges.Select(e => (e, _slots[e.To.Node], message.DeepClone() with { Hops = message.Hops + 1, Port = e.To.Port })).ToArray();
        foreach (var (edge, slot, owned) in deliveries) await EnqueueAsync(slot, owned, ct, _cyclicEdges.Contains(edge.Id));
    }

    private async Task WorkAsync(Slot slot)
    {
        try
        {
            await foreach (var message in slot.Mailbox.Reader.ReadAllAsync(_stop.Token))
            {
                try
                {
                    await slot.Node!.OnMessageAsync(message, _stop.Token);
                }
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
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        finally
        {
            while (slot.Mailbox.Reader.TryRead(out _)) CompletePending();
        }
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
        await _stop.CancelAsync();
        await _lifecycle.WaitAsync();
        try
        {
            if (_disposed) return;
            _disposed = true;
            foreach (var slot in _slots.Values) slot.Mailbox.Writer.TryComplete();
            await Task.WhenAll(_slots.Values.Select(s => s.Worker));
            List<Exception> failures = [];
            foreach (var slot in _slots.Values)
            {
                if (slot.Node is not null)
                    try { await slot.Node.DisposeAsync(); } catch (Exception error) { failures.Add(error); }
            }
            await DrainAsync();
            if (failures.Count > 0) throw new AggregateException(failures);
        }
        finally { _lifecycle.Release(); }
    }

    private sealed class Slot(NodeDefinition definition, RuntimeContext context)
    {
        public NodeDefinition Definition { get; } = definition;
        public RuntimeContext Context { get; } = context;
        public Channel<FlowMessage> Mailbox { get; } = Channel.CreateBounded<FlowMessage>(new BoundedChannelOptions(definition.MailboxCapacity)
        { FullMode = BoundedChannelFullMode.Wait, SingleReader = false, SingleWriter = false, AllowSynchronousContinuations = false });
        public SemaphoreSlim WriterGate { get; } = new(1, 1);
        public INode? Node { get; set; }
        public Task Worker { get; set; } = Task.CompletedTask;
    }
    private sealed class RuntimeContext(FlowRuntime runtime, NodeDefinition definition, ContextScopes scopes, ILogger logger) : INodeContext
    {
        public NodeDefinition Definition => definition;
        public ContextScopes Context => scopes;
        public ILogger Logger => logger;
        public ValueTask SendAsync(int port, FlowMessage message, CancellationToken ct = default) => runtime.SendAsync(definition, port, message, ct);
        public ValueTask ReceiveAsync(FlowMessage message, CancellationToken ct = default) => runtime.EnqueueAsync(runtime._slots[definition.Id], message.DeepClone(), ct);
        public void Status(string state, string? text = null) => runtime.PublishStatus(new(definition.Id, state, text));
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
