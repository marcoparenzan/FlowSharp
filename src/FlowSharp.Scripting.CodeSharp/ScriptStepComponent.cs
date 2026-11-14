using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using CodeSharp;
using FlowSharp.Core;

namespace FlowSharp.Scripting.CodeSharp;

/// <summary>A numeric step bridge. Declared JSON state, not workspace variables, is authoritative.</summary>
public sealed class ScriptStepComponent : INode, IStepComponent
{
    private readonly ILanguageSession session;
    private readonly NodeDefinition definition;
    private readonly Func<object?, double> readScalar;
    private readonly string[] states;
    private readonly JsonObject initial;
    private readonly SemaphoreSlim gate = new(1, 1);
    private bool disposed;

    /// <summary>Creates one isolated language session. State and output names must not collide with inputs or time bindings.</summary>
    public ScriptStepComponent(ILanguage language, NodeDefinition definition, TimeSpan period, JsonObject initialState,
        Func<object?, double>? scalarReader = null)
    {
        ArgumentNullException.ThrowIfNull(language);
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentNullException.ThrowIfNull(initialState);
        if (period <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(period));
        if (!language.Capabilities.HasFlag(LanguageCapabilities.Variables)) throw new NotSupportedException("Language variables are required.");
        if (string.IsNullOrWhiteSpace(definition.Code)) throw new ArgumentException("Step source is required.", nameof(definition));
        if (definition.Limits.TimeoutMs <= 0) throw new ArgumentException("Timeout must be positive.", nameof(definition));
        this.definition = definition;
        readScalar = value => Finite((scalarReader ?? Scalar)(value));
        Period = period;
        initial = (JsonObject)initialState.DeepClone();
        states = initial.Select(p => p.Key).ToArray();
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "dt", "now", "resumed" };
        foreach (var name in definition.InputNames.Concat(definition.OutputNames).Concat(states))
            if (!Regex.IsMatch(name, "^[A-Za-z][A-Za-z0-9_]*$", RegexOptions.CultureInvariant) || !names.Add(name))
                throw new ArgumentException("Bindings must be unique identifiers, distinct from dt, now and resumed.");
        foreach (var name in states) _ = Number(initial[name]);
        session = language.CreateSession(new SessionOptions { Output = TextWriter.Null, Error = TextWriter.Null });
    }

    public TimeSpan? Period { get; }
    public JsonNode? InitialState => initial.DeepClone();
    /// <summary>False means timeout cannot stop a running script or bound shutdown latency.</summary>
    public bool SupportsInterruption => session.Language.Capabilities.HasFlag(LanguageCapabilities.Cancellation);
    public ValueTask StartAsync(CancellationToken ct = default) { ct.ThrowIfCancellationRequested(); return ValueTask.CompletedTask; }
    public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) =>
        throw new InvalidOperationException("Step inputs must be latched by FlowRuntime.");

    public async ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
    {
        await gate.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            // Restore every declared binding even after a failed script mutated its workspace.
            foreach (var name in states) session.SetVariable(name, Number(input.State?[name]));
            foreach (var name in definition.InputNames)
            {
                var number = 0.0;
                if (input.Inputs.TryGetValue(name, out var message))
                {
                    if (message.Payload is not JsonPayload json) throw new InvalidOperationException("Step inputs must be numeric JSON.");
                    number = Number(json.Value is JsonObject obj ? obj["value"] : json.Value);
                }
                session.SetVariable(name, number);
            }
            session.SetVariable("dt", input.Time.Interval.TotalSeconds);
            session.SetVariable("now", (input.Time.Now - DateTimeOffset.UnixEpoch).TotalSeconds);
            session.SetVariable("resumed", input.Time.Resumed ? 1.0 : 0.0);
            // A missing assignment must not replay an output from an earlier activation.
            foreach (var name in definition.OutputNames) session.SetVariable(name, double.NaN);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            if (SupportsInterruption) timeout.CancelAfter(definition.Limits.TimeoutMs);
            var result = await session.RunAsync(new SourceText(definition.Code!, definition.CodeSource?.File ?? definition.Source.File), timeout.Token);
            result.ThrowIfFailed();
            ct.ThrowIfCancellationRequested();
            var variables = session.Variables;
            var next = new JsonObject();
            foreach (var name in states) next[name] = readScalar(variables[name]);
            var outputs = definition.OutputNames.Select(name => new StepOutput(name,
                new JsonPayload(JsonValue.Create(readScalar(variables[name]))))).ToArray();
            return new StepResult(next, outputs);
        }
        finally { gate.Release(); }
    }

    private static double Number(JsonNode? value)
    {
        if (value is not JsonValue v) throw new InvalidOperationException("A finite numeric JSON value is required.");
        if (v.TryGetValue<double>(out var d)) return Finite(d);
        if (v.TryGetValue<long>(out var n)) return Finite(n);
        throw new InvalidOperationException("A finite numeric JSON value is required.");
    }
    private static double Scalar(object? value) => value switch
    {
        byte or short or int or long or float or double or decimal => Finite(Convert.ToDouble(value, CultureInfo.InvariantCulture)),
        _ => throw new InvalidOperationException("Script state and outputs must be finite real scalars.")
    };
    private static double Finite(double value) => double.IsFinite(value) ? value : throw new InvalidOperationException("Non-finite or unassigned step value.");

    public async ValueTask DisposeAsync()
    {
        await gate.WaitAsync();
        try
        {
            if (disposed) return;
            disposed = true;
            await session.DisposeAsync();
        }
        finally { gate.Release(); }
    }
}
