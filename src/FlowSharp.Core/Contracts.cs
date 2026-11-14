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
    public IReadOnlyList<IReadOnlyList<string>> Wires { get; init; } = [];
    public JsonObject Settings { get; init; } = new();
    public JsonObject Parameters { get; init; } = new();
    public int MailboxCapacity { get; init; } = 256;
    public MailboxPolicy MailboxPolicy { get; init; } = MailboxPolicy.Block;
}
public sealed record ConnectionDefinition(string Name, string Type, JsonObject Settings, SourceLocation Source);
public sealed record FlowDefinition(string Name, IReadOnlyList<NodeDefinition> Nodes, IReadOnlyDictionary<string, ConnectionDefinition> Connections, JsonObject Parameters, IReadOnlyList<string> Files);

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
