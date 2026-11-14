using System.Text;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Connectors.Folder;

internal static class FolderFiles
{
    private static readonly UTF8Encoding Utf8 = new(false, true);
    public static async Task<Payload> ReadAsync(string root, string relative, string mode, int maxBytes, CancellationToken ct)
    {
        var path = FolderPaths.Resolve(root, relative);
        await using var file = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 65536, FileOptions.Asynchronous | FileOptions.SequentialScan);
        if (file.Length > maxBytes) throw new IOException("File exceeds maxBytes.");
        using var output = new MemoryStream();
        var buffer = new byte[65536];
        while (true)
        {
            var count = await file.ReadAsync(buffer, ct);
            if (count == 0) break;
            if (output.Length + count > maxBytes) throw new IOException("File exceeds maxBytes.");
            output.Write(buffer, 0, count);
        }
        ct.ThrowIfCancellationRequested();
        var bytes = output.ToArray();
        return mode switch
        {
            "binary" => new BinaryPayload(bytes),
            "text" => new TextPayload(Utf8.GetString(bytes)),
            "json" => new JsonPayload(JsonNode.Parse(Utf8.GetString(bytes))),
            _ => throw new ArgumentException("Unknown read mode.")
        };
    }
    public static async Task WriteAsync(string root, string relative, Payload payload, int maxBytes, bool overwrite, CancellationToken ct)
    {
        ReadOnlyMemory<byte> bytes = payload switch
        {
            BinaryPayload b => b.Value,
            TextPayload t => Utf8.GetBytes(t.Value),
            JsonPayload j => Utf8.GetBytes(j.Value?.ToJsonString() ?? "null"),
            _ => throw new ArgumentException("Unknown payload.")
        };
        if (bytes.Length > maxBytes) throw new IOException("Payload exceeds maxBytes.");
        var path = FolderPaths.Resolve(root, relative);
        var parent = Path.GetDirectoryName(path)!;
        Directory.CreateDirectory(parent);
        FolderPaths.Resolve(root, relative);
        var tempRelative = Path.GetRelativePath(root, Path.Combine(parent, ".flowsharp-" + Guid.NewGuid().ToString("N") + ".tmp"));
        var temp = FolderPaths.Resolve(root, tempRelative);
        try
        {
            await using (var file = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None, 65536, FileOptions.Asynchronous))
            { await file.WriteAsync(bytes, ct); await file.FlushAsync(ct); }
            ct.ThrowIfCancellationRequested();
            FolderPaths.Resolve(root, tempRelative); FolderPaths.Resolve(root, relative);
            File.Move(temp, path, overwrite);
        }
        finally
        {
            // Never follow a newly substituted reparse parent during cleanup.
            try { FolderPaths.Resolve(root, tempRelative); File.Delete(temp); }
            catch (IOException) { } catch (UnauthorizedAccessException) { }
        }
    }
    public static void Move(string root, string source, string destinationRoot, string destination, bool overwrite, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var from = FolderPaths.Resolve(root, source);
        var to = FolderPaths.Resolve(destinationRoot, destination);
        Directory.CreateDirectory(Path.GetDirectoryName(to)!);
        FolderPaths.Resolve(root, source); FolderPaths.Resolve(destinationRoot, destination);
        ct.ThrowIfCancellationRequested();
        File.Move(from, to, overwrite);
    }
}
