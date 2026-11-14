using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging;

namespace FlowSharp.Core;

public sealed record SourceLocation(string File, int Line = 1, int Column = 1)
{
    public override string ToString() => $"{File}({Line},{Column})";
}
public sealed class FlowDiagnosticException(SourceLocation location, string code, string message, Exception? inner = null)
    : Exception($"{location}: {code}: {message}", inner)
{
    public SourceLocation Location { get; } = location;
    public string Code { get; } = code;
}
public sealed record ScriptLimits(long MaxSteps = 100000, int TimeoutMs = 2000);
public enum MailboxPolicy { Block, DropOldest }
public sealed record NodeDefinition
{
    public required string Id { get; init; }
    public required string Type { get; init; }
    public SourceLocation Source { get; init; } = new("<memory>");
    public SourceLocation? CodeSource { get; init; }
    public string? Code { get; init; }
    public string Language { get; init; } = "qbsharp";
    public ScriptLimits Limits { get; init; } = new();
    public int Outputs { get; init; } = 1;
    /// <summary>Time participation resolved by the loader along node &gt; include entry &gt; flow (nearest explicit value). <see cref="TimeParticipation.Inherit"/> when none was given: the session default applies.</summary>
    public TimeParticipation Time { get; init; } = TimeParticipation.Inherit;
    /// <summary>Named output ports, in port-index order. Null means the default names (<c>out</c>, or <c>out1</c>..<c>outN</c>).</summary>
    public IReadOnlyList<string>? OutputPorts { get; init; }
    /// <summary>Named data input ports. Null means one input called <c>in</c>. The time input is reserved and not listed here.</summary>
    public IReadOnlyList<string>? InputPorts { get; init; }
    public IReadOnlyList<string> OutputNames => OutputPorts ?? FlowGraph.DefaultOutputs(Outputs);
    public IReadOnlyList<string> InputNames => InputPorts ?? FlowGraph.DefaultInputs;
    /// <summary>Schema 1 shorthand: per output port, the target node ids. <see cref="FlowGraph.Resolve"/> turns it into forward edges.</summary>
    public IReadOnlyList<IReadOnlyList<string>> Wires { get; init; } = [];
    public JsonObject Settings { get; init; } = new();
    public JsonObject Parameters { get; init; } = new();
    public int MailboxCapacity { get; init; } = 256;
    public MailboxPolicy MailboxPolicy { get; init; } = MailboxPolicy.Block;
}
public sealed record ConnectionDefinition(string Name, string Type, JsonObject Settings, SourceLocation Source);
/// <summary>A node port, by node id and port name.</summary>
public sealed record PortReference(string Node, string Port)
{
    public override string ToString() => Node + "." + Port;
}
/// <summary>
/// An edge is a component: stable identity, one data input (<see cref="From"/>, a node output) and one data output
/// (<see cref="To"/>, a node input), a behaviour type and configuration. Data links always alternate node output -> edge -> node input.
/// </summary>
public sealed record EdgeDefinition
{
    public required string Id { get; init; }
    public required PortReference From { get; init; }
    public required PortReference To { get; init; }
    /// <summary>Behaviour plugin. <c>forward</c> (pass the message on unchanged) is the only one implemented.</summary>
    public string Type { get; init; } = "forward";
    public JsonObject Settings { get; init; } = new();
    public SourceLocation Source { get; init; } = new("<memory>");
}
public sealed record FlowDefinition(string Name, IReadOnlyList<NodeDefinition> Nodes, IReadOnlyDictionary<string, ConnectionDefinition> Connections, JsonObject Parameters, IReadOnlyList<string> Files)
{
    /// <summary>Explicit edges (schema 2). Empty for schema 1 flows, whose node <see cref="NodeDefinition.Wires"/> are resolved instead.</summary>
    public IReadOnlyList<EdgeDefinition> Edges { get; init; } = [];
}

/// <summary>The one place where the graph is made explicit: every flow, whatever its source, executes as nodes + edges.</summary>
public static class FlowGraph
{
    public static IReadOnlyList<string> DefaultInputs { get; } = ["in"];
    /// <summary>The reserved time input of a time-driven component. Never declared in <c>inputs</c>; an edge may target it, which turns the component
    /// from clock-driven into trigger-driven (each arriving message activates it at the current instant).</summary>
    public const string TimePort = "time";
    public static IReadOnlyList<string> DefaultOutputs(int count) =>
        count == 1 ? ["out"] : Enumerable.Range(1, Math.Max(count, 0)).Select(i => "out" + i).ToArray();

    /// <summary>
    /// Returns the flow's edges, validated. A flow uses either explicit <see cref="FlowDefinition.Edges"/> or node
    /// <see cref="NodeDefinition.Wires"/>, never both. Wires become <c>forward</c> edges with ids from <see cref="WireEdgeId"/>, in wire order.
    /// </summary>
    public static IReadOnlyList<EdgeDefinition> Resolve(FlowDefinition flow)
    {
        var nodes = new Dictionary<string, NodeDefinition>(StringComparer.Ordinal);
        foreach (var node in flow.Nodes)
        {
            if (!nodes.TryAdd(node.Id, node)) throw new FlowDiagnosticException(node.Source, "COLLISION", "Duplicate node id.");
            Unique(node.OutputNames, node.Source, "output");
            Unique(node.InputNames, node.Source, "input");
            if (node.OutputNames.Count != node.Outputs) throw new FlowDiagnosticException(node.Source, "PORTS", "Output port names must match the output count.");
        }
        var wired = flow.Nodes.Where(n => n.Wires.Any(p => p.Count > 0)).ToArray();
        if (flow.Edges.Count > 0 && wired.Length > 0) throw new FlowDiagnosticException(wired[0].Source, "EDGES", "A flow uses either explicit edges or wires, not both.");
        var edges = flow.Edges.Count > 0 ? flow.Edges : FromWires(flow.Nodes, nodes);
        var ids = new HashSet<string>(nodes.Keys, StringComparer.Ordinal);
        foreach (var edge in edges)
        {
            if (!ids.Add(edge.Id)) throw new FlowDiagnosticException(edge.Source, "COLLISION", "Edge id collides with another node or edge.");
            if (!nodes.TryGetValue(edge.From.Node, out var from)) throw new FlowDiagnosticException(edge.Source, "TARGET", "Edge source node does not exist.");
            if (!nodes.TryGetValue(edge.To.Node, out var to)) throw new FlowDiagnosticException(edge.Source, "TARGET", "Edge target node does not exist.");
            if (!from.OutputNames.Contains(edge.From.Port, StringComparer.Ordinal)) throw new FlowDiagnosticException(edge.Source, "PORTS", "Edge source port is not an output of its node.");
            if (edge.To.Port != TimePort && !to.InputNames.Contains(edge.To.Port, StringComparer.Ordinal)) throw new FlowDiagnosticException(edge.Source, "PORTS", "Edge target port is not an input of its node.");
        }
        return edges;
    }

    private static List<EdgeDefinition> FromWires(IReadOnlyList<NodeDefinition> list, Dictionary<string, NodeDefinition> nodes)
    {
        var result = new List<EdgeDefinition>();
        foreach (var node in list)
            for (var p = 0; p < node.Wires.Count; p++)
            {
                if (p >= node.Outputs) throw new FlowDiagnosticException(node.Source, "PORTS", "Wires must contain one list per output port.");
                var seen = new Dictionary<string, int>(StringComparer.Ordinal);
                foreach (var target in node.Wires[p])
                {
                    if (!nodes.TryGetValue(target, out var to)) throw new FlowDiagnosticException(node.Source, "TARGET", "Wire target does not exist.");
                    var input = to.InputNames[0];
                    var n = seen[target] = seen.GetValueOrDefault(target) + 1;
                    var id = WireEdgeId(node.Id, node.OutputNames[p], target, input, n);
                    result.Add(new EdgeDefinition { Id = id, From = new(node.Id, node.OutputNames[p]), To = new(target, input), Source = node.Source });
                }
            }
        return result;
    }

    /// <summary>Id of the edge made from a wire: <c>source.port--target.input</c>, plus <c>.n</c> for the n-th repeat (n &gt; 1). Valid as a YAML id, so migration keeps it.</summary>
    public static string WireEdgeId(string source, string port, string target, string input, int occurrence = 1) =>
        $"{source}.{port}--{target}.{input}" + (occurrence > 1 ? "." + occurrence : "");

    private static void Unique(IReadOnlyList<string> names, SourceLocation source, string kind)
    {
        if (names.Count == 0 && kind == "input") throw new FlowDiagnosticException(source, "PORTS", "A node needs at least one input port.");
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in names)
            if (string.IsNullOrWhiteSpace(name) || !set.Add(name)) throw new FlowDiagnosticException(source, "PORTS", $"Duplicate or empty {kind} port name.");
        if (kind == "input" && set.Contains(TimePort)) throw new FlowDiagnosticException(source, "PORTS", "The input name 'time' is reserved for the time port.");
    }
}

public abstract record Payload;
public sealed record JsonPayload(JsonNode? Value) : Payload;
public sealed record BinaryPayload(ReadOnlyMemory<byte> Value, string? ContentType = null) : Payload;
public sealed record TextPayload(string Value) : Payload;
public sealed record MessageError(string NodeId, string Code, string Message);
/// <summary>Immutable envelope; JSON payload/properties are branch-owned mutable data. Binary memory must never be modified.</summary>
public sealed record FlowMessage
{
    public string Id { get; init; } = Guid.NewGuid().ToString("N");
    public string? Topic { get; init; }
    public required Payload Payload { get; init; }
    public JsonObject Properties { get; init; } = new();
    public int Hops { get; init; }
    public MessageError? Error { get; init; }
    /// <summary>The input port the message was delivered to (set by the runtime from the edge). Null for direct injection.</summary>
    public string? Port { get; init; }
    /// <summary>Logical instant of the message on the session clock. Stamped by the runtime when it first enters the graph
    /// (the current logical time); messages produced by a step at instant T carry T. Clones keep it.</summary>
    public DateTimeOffset? LogicalTime { get; init; }
    /// <summary>Physical (wall-clock) time at which the runtime accepted the message for its current destination. Diagnostic only.</summary>
    public DateTimeOffset? ReceivedAt { get; init; }
    public FlowMessage DeepClone() => this with
    {
        Payload = Payload switch { JsonPayload j => new JsonPayload(j.Value?.DeepClone()), BinaryPayload b => b, TextPayload t => t, _ => throw new NotSupportedException() },
        Properties = (JsonObject)Properties.DeepClone()
    };
}
public interface IContextStore
{
    JsonNode? Get(string key, JsonNode? fallback = null);
    ValueTask SetAsync(string key, JsonNode? value, CancellationToken ct = default);
}
public sealed record ContextScopes(IContextStore Node, IContextStore Flow, IContextStore Global);
public sealed record NodeStatus(string NodeId, string State, string? Text = null);
public interface INodeContext
{
    NodeDefinition Definition { get; }
    ContextScopes Context { get; }
    ILogger Logger { get; }
    ValueTask SendAsync(int port, FlowMessage message, CancellationToken ct = default);
    /// <summary>External sources enter their own mailbox before any downstream work or transport acknowledgment.</summary>
    ValueTask ReceiveAsync(FlowMessage message, CancellationToken ct = default) => throw new NotSupportedException("This context does not support source mailbox injection.");
    void Status(string state, string? text = null);
    /// <summary>Current logical time of the session clock (simulated or real). Model logic must use this, not the machine clock.</summary>
    DateTimeOffset Now => DateTimeOffset.UtcNow;
}
public interface INode : IAsyncDisposable
{
    /// <summary>Sources start only after sinks initialize, so retained/once messages cannot race sink startup.</summary>
    bool IsSource => false;
    ValueTask StartAsync(CancellationToken ct = default);
    ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default);
}
public interface IScriptNode : IAsyncDisposable
{
    ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default);
}
public interface IScriptEngine
{
    string Language { get; }
    ValueTask<IScriptNode> CompileAsync(NodeDefinition definition, INodeContext context, CancellationToken ct = default);
}
public interface ISharedConnection : IAsyncDisposable
{
    string Name { get; }
    ValueTask ConnectAsync(CancellationToken ct = default);
    ValueTask DisconnectAsync(CancellationToken ct = default);
}
