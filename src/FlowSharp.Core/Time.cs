using System.Text.Json.Nodes;

namespace FlowSharp.Core;

/// <summary>
/// An activation on the reserved time input of a component.
/// </summary>
/// <param name="Now">The logical instant of this activation. Every component activated at the same instant sees the same value.</param>
/// <param name="Interval">Logical time since this component's previous activation; zero at its first activation.
/// For a periodic component this is its period (after the first activation), whatever the rate of other components.</param>
/// <param name="Sequence">0-based count of this component's activations.</param>
/// <param name="Resumed">True for the first activation after one or more activations were skipped because the component's time
/// participation was disabled. <see cref="Interval"/> then includes the skipped time: it is the real logical time since the previous
/// activation, so a component that integrates over dt can decide what to do with a long gap.</param>
public sealed record TimeEvent(DateTimeOffset Now, TimeSpan Interval, long Sequence, bool Resumed = false);

/// <summary>
/// Whether a time-driven component takes part in time events. Configured per session, flow/subgraph and component; the most specific
/// explicit value wins, <see cref="Inherit"/> defers to the next level, and the default is <see cref="Enable"/>.
/// Disabling suspends only the component's time activations: data messages are still received and latched, and the component's state
/// is untouched. It does not suspend the component as a whole and does not pause the session clock.
/// </summary>
public enum TimeParticipation { Inherit, Enable, Disable }

/// <summary>What a step reads: all values are frozen at the instant, so the order in which components are computed does not matter.</summary>
/// <param name="Time">The activation.</param>
/// <param name="State">A private copy of the component's state as it was before the instant.</param>
/// <param name="Inputs">The last message received on each input port before the instant. Ports that never received a message are absent.</param>
/// <param name="Trigger">The message that arrived on the time port and caused this activation (the latest one, if several arrived at the same instant); null for clock-driven activations.</param>
public sealed record StepInput(TimeEvent Time, JsonNode? State, IReadOnlyDictionary<string, FlowMessage> Inputs, FlowMessage? Trigger = null);

/// <summary>A payload to send on a named output port at the end of the instant.</summary>
public sealed record StepOutput(string Port, Payload Payload);

/// <summary>What a step produces: the new state (published at the end of the instant), the outputs, and an optional one-shot activation request.</summary>
public sealed record StepResult(JsonNode? State, IReadOnlyList<StepOutput> Outputs, TimeSpan? NextIn = null)
{
    public static StepResult Keep(JsonNode? state) => new(state, []);
}

/// <summary>
/// A time-driven component: <c>state(t+1), outputs(t) = f(state(t), inputs(t))</c>.
/// Messages arriving on its data inputs are latched by the runtime (never delivered to <see cref="INode.OnMessageAsync"/>);
/// the step reads the latched values and its own state, both frozen at the instant.
/// </summary>
public interface IStepComponent
{
    /// <summary>State before the first activation.</summary>
    JsonNode? InitialState { get; }
    /// <summary>Periodic activation, first at the session start. Null for components activated only on request (<see cref="StepResult.NextIn"/>)
    /// or by <see cref="FirstActivation"/>.</summary>
    TimeSpan? Period { get; }
    /// <summary>Activate once at the session start even without a period.</summary>
    bool FirstActivation => Period is not null;
    ValueTask<StepResult> StepAsync(StepInput input, CancellationToken ct = default);
}
