using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Web;

/// <summary>One line of the trace: a message that reached a debug node, or an error status.</summary>
public sealed record TraceEntry(long Sequence, TimeSpan At, string Node, string Port, string Text, string? Error);

/// <summary>
/// What a session shows: the latest messages (bounded; the oldest are dropped), the latest status of each node and a message count per node.
/// Thread-safe: the runtime's workers write, the page reads. <see cref="Version"/> changes with every write, so a page can poll cheaply.
/// </summary>
public sealed class TraceBuffer(int capacity, bool showPayloads, DateTimeOffset origin)
{
    private readonly ConcurrentQueue<TraceEntry> entries = new();
    private readonly ConcurrentDictionary<string, NodeStatus> statuses = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, long> counts = new(StringComparer.Ordinal);
    private long sequence, version, errors;

    public bool ShowsPayloads => showPayloads;
    public long Version => Interlocked.Read(ref version);
    public long ErrorCount => Interlocked.Read(ref errors);
    public long MessageCount => counts.Values.Sum();
    public IReadOnlyDictionary<string, NodeStatus> Statuses => statuses;
    public IReadOnlyDictionary<string, long> Counts => counts;

    public void AddMessage(string node, FlowMessage message)
    {
        counts.AddOrUpdate(node, 1, (_, c) => c + 1);
        Add(new TraceEntry(Interlocked.Increment(ref sequence), (message.LogicalTime ?? origin) - origin, node, message.Port ?? "",
            Describe(message.Payload), message.Error is { } e ? $"{e.NodeId}: {e.Code}" : null));
    }

    public void AddStatus(NodeStatus status)
    {
        statuses[status.NodeId] = status;
        if (status.State != "error") { Interlocked.Increment(ref version); return; }
        Interlocked.Increment(ref errors);
        Add(new TraceEntry(Interlocked.Increment(ref sequence), TimeSpan.Zero, status.NodeId, "", "", status.Text ?? "error"));
    }

    /// <summary>The latest entries, newest first.</summary>
    public IReadOnlyList<TraceEntry> Latest(int count) => entries.Reverse().Take(count).ToArray();

    private void Add(TraceEntry entry)
    {
        entries.Enqueue(entry);
        while (entries.Count > capacity && entries.TryDequeue(out _)) { }
        Interlocked.Increment(ref version);
    }

    private string Describe(Payload payload)
    {
        if (!showPayloads) return "(hidden)";
        var text = payload switch
        {
            JsonPayload json => json.Value?.ToJsonString() ?? "null",
            TextPayload t => JsonValue.Create(t.Value)!.ToJsonString(),
            BinaryPayload b => $"<{b.Value.Length} bytes>",
            _ => "?"
        };
        return text.Length > 400 ? text[..400] + "…" : text;
    }
}
