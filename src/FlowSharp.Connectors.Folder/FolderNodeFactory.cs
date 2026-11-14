using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Connectors.Folder;

/// <summary>Register with FlowRuntime(overrideFactory: factory.Create). Does not own nodes; runtime disposes them.</summary>
public sealed class FolderNodeFactory
{
    private readonly FolderOptions options;
    public FolderNodeFactory(FlowDefinition flow, FolderOptions options)
    {
        this.options = options;
        // Validate all folder definitions before any source is started.
        foreach (var definition in flow.Nodes.Where(n => IsFolder(n.Type))) _ = Parse(definition);
    }
    private static bool IsFolder(string type) => type is "folder-watch" or "folder-read" or "folder-write" or "folder-move";
    public INode? Create(INodeContext context) => IsFolder(context.Definition.Type) ? new FolderNode(context, Parse(context.Definition)) : null;
    private FolderNodeSettings Parse(NodeDefinition definition)
    {
        try
        {
            var s = definition.Settings;
            string[] allowed=["root","path","pathProperty","destinationRoot","destination","destinationProperty","mode","maxBytes","overwrite","glob","recursive","debounceMs","stableMs","pollMs","rescanMs","eventCapacity","name","label","description"];
            if(s.Any(p=>!allowed.Contains(p.Key)))throw new ArgumentException("Unknown Folder setting.");
            var rootName = Text(s, "root") ?? throw new ArgumentException("root is required.");
            if (!options.Roots.TryGetValue(rootName, out var root)) throw new ArgumentException("Unknown root alias.");
            FolderPaths.ValidateRoot(root);
            var path = Text(s, "path");
            if (path is not null) FolderPaths.Resolve(root, path, definition.Type == "folder-watch");
            var destinationRootName = Text(s, "destinationRoot") ?? rootName;
            if (!options.Roots.TryGetValue(destinationRootName, out var destinationRoot)) throw new ArgumentException("Unknown destinationRoot alias.");
            var destination = Text(s, "destination");
            if (destination is not null) FolderPaths.Resolve(destinationRoot, destination);
            var mode = Text(s, "mode") ?? "text";
            if (mode is not ("text" or "json" or "binary")) throw new ArgumentException("Invalid mode.");
            var glob = Text(s, "glob") ?? "*";
            if (glob.Length == 0 || glob.Contains('/') || glob.Contains('\\')) throw new ArgumentException("glob must match a basename.");
            return new(rootName, root, path, Text(s, "pathProperty") ?? "folder.path", destinationRoot, destinationRootName, destination,
                Text(s, "destinationProperty") ?? "folder.destination", mode, Number(s, "maxBytes", 16 * 1024 * 1024, 1, 256 * 1024 * 1024),
                s["overwrite"]?.GetValue<bool>() ?? false, glob, s["recursive"]?.GetValue<bool>() ?? false,
                Number(s, "debounceMs", 200, 0, 600000), Number(s, "stableMs", 500, 1, 600000),
                Number(s, "pollMs", 100, 10, 60000), Number(s, "rescanMs", 1000, 10, 600000), Number(s, "eventCapacity", 256, 1, 65536));
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or IOException or UnauthorizedAccessException or FormatException or OverflowException)
        { throw new FlowDiagnosticException(definition.Source, "FOLDER_CONFIG", "Invalid Folder node settings or root.", e); }
    }
    internal static string? Text(JsonObject settings, string key) => settings[key]?.GetValue<string>();
    private static int Number(JsonObject settings, string key, int fallback, int min, int max)
    { var value = settings[key]?.GetValue<int>() ?? fallback; return value >= min && value <= max ? value : throw new ArgumentException("Value out of range."); }
}
internal sealed record FolderNodeSettings(string RootName, string Root, string? Path, string PathProperty, string DestinationRoot,
    string DestinationRootName, string? Destination, string DestinationProperty, string Mode, int MaxBytes, bool Overwrite, string Glob, bool Recursive,
    int DebounceMs, int StableMs, int PollMs, int RescanMs, int EventCapacity);

internal sealed class FolderNode(INodeContext context, FolderNodeSettings settings) : INode
{
    private readonly CancellationTokenSource stop = new();
    private readonly SemaphoreSlim gate = new(1, 1);
    private readonly object disposalLock = new();
    private Task? disposal;
    private Task? watchTask;
    private bool started;
    private int disposed;
    public bool IsSource => context.Definition.Type == "folder-watch";
    public async ValueTask StartAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, stop.Token);
        await gate.WaitAsync(linked.Token);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
            if (started) return;
            FolderPaths.ValidateRoot(settings.Root);
            if (IsSource)
            {
                var directory = FolderPaths.Resolve(settings.Root, settings.Path ?? "", true);
                if (!Directory.Exists(directory)) throw new DirectoryNotFoundException("Watch directory must exist.");
                var watch = new FolderWatch(context, settings);
                var lifetime = stop.Token;
                watchTask = Task.Run(() => watch.RunAsync(lifetime), CancellationToken.None);
            }
            started = true;
        }
        finally { gate.Release(); }
    }
    public async ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, stop.Token);
        await gate.WaitAsync(linked.Token);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
            if (!started) throw new InvalidOperationException("Folder node is not started.");
            var token = linked.Token;
            if (IsSource) { await context.SendAsync(0, message, token); return; }
            var path = settings.Path ?? FolderNodeFactory.Text(message.Properties, settings.PathProperty) ?? throw new ArgumentException("Missing path property.");
            FolderPaths.Resolve(settings.Root, path);
            var result = message.DeepClone();
            switch (context.Definition.Type)
            {
                case "folder-read": result = result with { Payload = await FolderFiles.ReadAsync(settings.Root, path, settings.Mode, settings.MaxBytes, token) }; break;
                case "folder-write": await FolderFiles.WriteAsync(settings.Root, path, message.Payload, settings.MaxBytes, settings.Overwrite, token); break;
                case "folder-move":
                    var destination = settings.Destination ?? FolderNodeFactory.Text(message.Properties, settings.DestinationProperty) ?? throw new ArgumentException("Missing destination property.");
                    FolderFiles.Move(settings.Root, path, settings.DestinationRoot, destination, settings.Overwrite, token);
                    path = destination; result.Properties["folder.root"] = settings.DestinationRootName; break;
            }
            if (context.Definition.Type != "folder-move") result.Properties["folder.root"] = settings.RootName;
            result.Properties["folder.path"] = path; result.Properties["folder.name"] = Path.GetFileName(path);
            await context.SendAsync(0, result, token);
        }
        catch (OperationCanceledException) when (linked.IsCancellationRequested) { throw; }
        catch (FlowDiagnosticException) { throw; }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException or InvalidOperationException or System.Text.Json.JsonException)
        { throw new FlowDiagnosticException(context.Definition.Source, "FOLDER_IO", "Folder operation failed.", e); }
        finally { gate.Release(); }
    }
    public ValueTask DisposeAsync() { lock (disposalLock) return new(disposal ??= DisposeCoreAsync()); }
    private async Task DisposeCoreAsync()
    {
        Interlocked.Exchange(ref disposed, 1);
        await stop.CancelAsync();
        await gate.WaitAsync();
        try { if (watchTask is not null) await watchTask; }
        finally { gate.Release(); stop.Dispose(); }
    }
}
