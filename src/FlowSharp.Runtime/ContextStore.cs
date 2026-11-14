using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Runtime;

/// <summary>Clone-on-read/write context. A single store serializes commits; use one owner per file.</summary>
public sealed class ContextStore(string? file = null) : IContextStore
{
    private readonly SemaphoreSlim _commits = new(1, 1);
    private readonly object _sync = new();
    private JsonObject _values = new();
    private bool _initialized;

    public async ValueTask InitializeAsync(CancellationToken ct = default)
    {
        await _commits.WaitAsync(ct);
        try { await InitializeCoreAsync(ct); }
        finally { _commits.Release(); }
    }

    private async ValueTask InitializeCoreAsync(CancellationToken ct)
    {
        if (_initialized) return;
        if(file is not null) CheckPath(file);
        JsonObject values = new();
        if (file is not null && File.Exists(file))
        {
            await using var stream = File.OpenRead(file);
            values = await JsonNode.ParseAsync(stream, cancellationToken: ct) as JsonObject
                ?? throw new InvalidDataException("Context file must contain a JSON object.");
        }
        lock (_sync) { _values = values; _initialized = true; }
    }

    public JsonNode? Get(string key, JsonNode? fallback = null)
    {
        ArgumentNullException.ThrowIfNull(key);
        lock (_sync)
        {
            if (!_initialized && file is not null)
                throw new InvalidOperationException("InitializeAsync must precede access to persistent context.");
            return (_values.TryGetPropertyValue(key, out var value) ? value : fallback)?.DeepClone();
        }
    }

    public async ValueTask SetAsync(string key, JsonNode? value, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        var owned = value?.DeepClone();
        await _commits.WaitAsync(ct);
        try
        {
            await InitializeCoreAsync(ct);
            JsonObject next;
            lock (_sync) next = (JsonObject)_values.DeepClone();
            next[key] = owned;
            if (file is not null)
            {
                var fullPath = Path.GetFullPath(file);
                CheckPath(fullPath);
                Directory.CreateDirectory(Path.GetDirectoryName(fullPath)!);
                CheckPath(fullPath);
                var temp = fullPath + "." + Guid.NewGuid().ToString("N") + ".tmp";
                try
                {
                    await using (var stream = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None,
                        4096, FileOptions.Asynchronous | FileOptions.WriteThrough))
                    {
                        await JsonSerializer.SerializeAsync(stream, next, cancellationToken: ct);
                        await stream.FlushAsync(ct);
                    }
                    ct.ThrowIfCancellationRequested();
                    File.Move(temp, fullPath, overwrite: true);
                }
                finally { /* Failed temporary writes are retained for diagnosis; never delete artifacts. */ }
            }
            lock (_sync) _values = next;
        }
        finally { _commits.Release(); }
    }

    private static void CheckPath(string file)
    {
        for(string? p=Path.GetFullPath(file);p is not null;p=Path.GetDirectoryName(p))
        {
            try { if((File.GetAttributes(p)&FileAttributes.ReparsePoint)!=0) throw new IOException("State reparse points are not permitted."); }
            catch(FileNotFoundException) { } catch(DirectoryNotFoundException) { }
        }
    }

    internal static string SafeName(string name) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(name)));
}
