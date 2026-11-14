using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Connectors.Folder;
using FlowSharp.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Folder.Tests;

internal sealed class TestDirectory : IDisposable
{
    public string Root { get; } = Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\FolderTests", Guid.NewGuid().ToString("N"));
    public TestDirectory() => Directory.CreateDirectory(Root);
    public FolderOptions Options => new(new Dictionary<string, string> { ["test"] = Root });
    public string FilePath(string name) => Path.Combine(Root, name);
    public void Dispose() => Directory.Delete(Root, true);
}
internal sealed class TestContext(NodeDefinition definition) : INodeContext
{
    public NodeDefinition Definition => definition;
    public ContextScopes Context => null!;
    public ILogger Logger => NullLogger.Instance;
    public Channel<FlowMessage> Sent { get; } = Channel.CreateUnbounded<FlowMessage>();
    public Channel<FlowMessage> Received { get; } = Channel.CreateUnbounded<FlowMessage>();
    public Channel<string> States { get; } = Channel.CreateUnbounded<string>();
    public Func<FlowMessage, CancellationToken, ValueTask>? Receive { get; set; }
    public ValueTask SendAsync(int port, FlowMessage message, CancellationToken ct = default) => Sent.Writer.WriteAsync(message, ct);
    public ValueTask ReceiveAsync(FlowMessage message, CancellationToken ct = default) => Receive?.Invoke(message, ct) ?? Received.Writer.WriteAsync(message, ct);
    public void Status(string state, string? text = null) => States.Writer.TryWrite(text ?? state);
}
internal static class TestModel
{
    public static NodeDefinition Node(string type, JsonObject? settings = null, string? id = null, params string[] targets) => new()
    { Id = id ?? type, Type = type, Settings = settings ?? new() { ["root"] = "test" }, Wires = targets.Length == 0 ? [] : [targets], MailboxCapacity = 2 };
    public static FlowDefinition Flow(params NodeDefinition[] nodes) => new("folder-test", nodes, new Dictionary<string, ConnectionDefinition>(), new(), []);
    public static INode Create(TestDirectory directory, TestContext context) => new FolderNodeFactory(Flow(context.Definition), directory.Options).Create(context)!;
    public static FlowMessage Message(string path, Payload? payload = null) => new() { Payload = payload ?? new TextPayload("data"), Properties = new() { ["folder.path"] = path } };
    public static JsonObject WatchSettings() => new() { ["root"] = "test", ["glob"] = "*.txt", ["debounceMs"] = 80, ["stableMs"] = 150, ["pollMs"] = 20, ["rescanMs"] = 50, ["eventCapacity"] = 2 };
    public static async Task<FlowMessage> Next(TestContext context, string path, CancellationToken ct)
    { while (true) { var m = await context.Received.Reader.ReadAsync(ct); if (m.Properties["folder.path"]!.GetValue<string>() == path) return m; } }
}
