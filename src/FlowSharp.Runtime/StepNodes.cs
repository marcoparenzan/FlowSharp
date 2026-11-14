using System.Globalization;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Runtime;

/// <summary>Shared helpers for the built-in time-driven components.</summary>
internal abstract class StepNode(NodeDefinition definition) : INode, IStepComponent
{
    protected NodeDefinition Definition { get; } = definition;
    public abstract JsonNode? InitialState { get; }
    public TimeSpan? Period { get; } = TimeSpan.FromMilliseconds(Required(definition, "periodMs"));
    public abstract ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default);
    public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    // Never called: the runtime latches the inputs of step components.
    public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    protected static double Required(NodeDefinition d, string key) =>
        Number(d.Settings[key]) is { } v && v > 0 ? v : throw new FlowDiagnosticException(d.Source, "SCHEMA", $"'{d.Type}' requires a positive '{key}'.");
    protected double Setting(string key, double fallback) => Number(Definition.Settings[key]) ?? fallback;
    /// <summary>A numeric input: a JSON number, or a JSON object with a numeric <c>value</c>. Missing input reads as 0.</summary>
    protected static double Input(StepInput input, string port) =>
        input.Inputs.TryGetValue(port, out var m) && m.Payload is JsonPayload { Value: var v } && (Number(v) ?? Number((v as JsonObject)?["value"])) is { } n ? n : 0;
    protected static double State(StepInput input, string key) => Number(input.State?[key]) ?? 0;
    protected static Payload Value(double value) => new JsonPayload(JsonValue.Create(value));
    // YAML integers arrive as Int64 values, reals as Double, JSON text as JsonElement: accept all three.
    private static double? Number(JsonNode? node) => node is not JsonValue v ? null
        : v.TryGetValue<double>(out var d) ? d
        : v.TryGetValue<long>(out var l) ? l
        : v.TryGetValue<string>(out var text) && double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var p) ? p : null;
    protected static void RequireInputs(NodeDefinition d, params string[] names)
    {
        foreach (var name in names)
            if (!d.InputNames.Contains(name, StringComparer.Ordinal)) throw new FlowDiagnosticException(d.Source, "PORTS", $"'{d.Type}' requires the input ports: {string.Join(", ", names)}.");
    }
}

/// <summary>
/// Discrete PID controller. Inputs <c>setpoint</c> and <c>measure</c>, one output (the command).
/// Settings: <c>periodMs</c> (required), <c>kp</c> (1), <c>ki</c> (0), <c>kd</c> (0). State: integral and previous error.
/// With dt = the activation interval: e = setpoint - measure; integral += e*dt; derivative = (e - previous)/dt (0 when dt = 0);
/// command = kp*e + ki*integral + kd*derivative.
/// </summary>
internal sealed class PidNode : StepNode
{
    public PidNode(NodeDefinition definition) : base(definition) => RequireInputs(definition, "setpoint", "measure");
    public override JsonNode? InitialState => new JsonObject { ["integral"] = 0.0, ["error"] = 0.0 };
    public override ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
    {
        var dt = input.Time.Interval.TotalSeconds;
        var error = Input(input, "setpoint") - Input(input, "measure");
        var integral = State(input, "integral") + error * dt;
        var derivative = dt > 0 ? (error - State(input, "error")) / dt : 0;
        var command = Setting("kp", 1) * error + Setting("ki", 0) * integral + Setting("kd", 0) * derivative;
        return ValueTask.FromResult(new StepResult(new JsonObject { ["integral"] = integral, ["error"] = error },
            [new StepOutput(Definition.OutputNames[0], Value(command))]));
    }
}

/// <summary>
/// First-order plant y' = (gain*u - y)/tau, explicit Euler. One input (u), one output (y).
/// Settings: <c>periodMs</c> and <c>tauMs</c> (required), <c>gain</c> (1), <c>initial</c> (0).
/// At each activation the output is the current y(t) (a Moore output); the state then becomes y(t+dt).
/// </summary>
internal sealed class FirstOrderNode(NodeDefinition definition) : StepNode(definition)
{
    private readonly double tau = Required(definition, "tauMs") / 1000.0;
    public override JsonNode? InitialState => new JsonObject { ["y"] = Setting("initial", 0) };
    public override ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default)
    {
        var y = State(input, "y");
        var u = Input(input, Definition.InputNames[0]);
        var next = y + input.Time.Interval.TotalSeconds * (Setting("gain", 1) * u - y) / tau;
        return ValueTask.FromResult(new StepResult(new JsonObject { ["y"] = next }, [new StepOutput(Definition.OutputNames[0], Value(y))]));
    }
}
