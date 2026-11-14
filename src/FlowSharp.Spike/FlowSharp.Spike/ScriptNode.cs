using QBSharp.Core.Hosting;
using QBSharp.Core.Syntax;

namespace FlowSharp.Spike;

/// <summary>Node-local AST cache. The QBSharp guarded parser still validates each invocation AST.</summary>
public sealed class CachedParser : IScriptParser
{
    private readonly ScriptParser inner = new();
    private readonly Dictionary<ScriptSource, ParseResult<Script>> scripts = [];
    private readonly Dictionary<ScriptSource, ParseResult<Expression>> expressions = [];
    public int ScriptParses { get; private set; }
    public int ExpressionParses { get; private set; }
    public ParseResult<Script> ParseScript(ScriptSource source, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!scripts.TryGetValue(source, out var result)) { ScriptParses++; scripts.Add(source, result = inner.ParseScript(source, cancellationToken)); }
        return result;
    }
    public ParseResult<Expression> ParseExpression(ScriptSource source, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!expressions.TryGetValue(source, out var result)) { ExpressionParses++; expressions.Add(source, result = inner.ParseExpression(source, cancellationToken)); }
        return result;
    }
}

/// <summary>Spike adapter: caller must serialize calls. Failures propagate for the caller to handle.</summary>
public sealed class ScriptNode : IAsyncDisposable
{
    public CachedParser Parser { get; } = new();
    public IScriptSession Session { get; }
    private readonly int timeoutMs;
    private static readonly ScriptSource Call = new("Run(msg)", "<message-call>");
    public ScriptNode(HostBindings bindings, long maxSteps = 100000, int timeoutMs = 2000)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(timeoutMs, 1);
        this.timeoutMs = timeoutMs;
        Session = new ScriptEngine(Parser, new() { MaximumSteps = maxSteps, UserLibraryDirectory = null, StandardLibraryDirectory = null,
            ClrTypes = new Dictionary<string, Type> { ["Dictionary"] = typeof(Dictionary<,>) } }).CreateSession(bindings);
    }
    public ValueTask CompileAsync(string code, string globals = "", CancellationToken ct = default) =>
        Session.ExecuteAsync(new ScriptSource(globals + "\nSub Run(msg)\n" + code + "\nEnd Sub", "<inline-node>"), ct);
    public async ValueTask InvokeAsync(SpikeMessage message, CancellationToken ct = default)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(timeoutMs);
        Session.SetVariable("msg", message);
        await Session.EvaluateAsync(Call, deadline.Token);
    }
    public ValueTask DisposeAsync() => Session.DisposeAsync();
}
