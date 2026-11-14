namespace FlowSharp.Runtime;

/// <summary>
/// The clock of one execution. <b>Real</b>: logical time follows a <see cref="TimeProvider"/> (the system clock by default) and
/// activations fire when they are due. <b>Simulated</b>: logical time starts at <see cref="Start"/> and moves only when the host calls
/// <see cref="FlowRuntime.AdvanceAsync"/>; instants are processed in order, each after the previous one has fully quiesced, so a run is
/// deterministic and independent of machine speed.
/// </summary>
public sealed class FlowClock
{
    private FlowClock(bool simulated, TimeProvider provider, DateTimeOffset? start)
    { IsSimulated = simulated; Provider = provider; FixedStart = start; }

    public bool IsSimulated { get; }
    public TimeProvider Provider { get; }
    internal DateTimeOffset? FixedStart { get; }

    public static FlowClock Real(TimeProvider? provider = null) => new(false, provider ?? TimeProvider.System, null);
    public static FlowClock Simulated(DateTimeOffset start) => new(true, TimeProvider.System, start);
}
