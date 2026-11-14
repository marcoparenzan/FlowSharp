using System.Security.Cryptography;
using FlowSharp.Core;
using YamlDotNet.RepresentationModel;

namespace FlowSharp.Flows;

/// <summary>Immutable, unexpanded YAML snapshot. Text omits comments; scalar code and reference text are preserved.</summary>
public sealed class RawFlowDocument
{
    internal RawFlowDocument(string path, string text, byte[] hash) { Path = path; Text = text; Hash = hash; }
    public string Path { get; }
    public string Text { get; }
    internal byte[] Hash { get; }
}

/// <summary>Raw YAML editor persistence. Never accepts a resolved FlowDefinition or evaluates includes/references.</summary>
public sealed class FlowWriter(string flowsRoot, string? backupsRoot = null)
{
    private readonly ConfinedFiles files = new(flowsRoot);
    private readonly string backupRoot = System.IO.Path.GetFullPath(backupsRoot ?? System.IO.Path.Combine(flowsRoot,"backups"));
    private readonly ConfinedFiles backups = new(backupsRoot ?? System.IO.Path.Combine(flowsRoot,"backups"));

    public async Task<RawFlowDocument> ReadAsync(string path, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var full = files.Resolve(path, null, new(path));
        var bytes = await ReadBytesAsync(full, ct);
        var text = Decode(bytes);
        return new(full, Normalize(full, text), SHA256.HashData(bytes));
    }

    /// <summary>Atomically replaces the existing file, preserving its bytes in a unique configured backups file.
    /// A stale snapshot fails with CONFLICT. Optional rawYaml is unexpanded replacement YAML, not a resolved graph.</summary>
    public async Task<RawFlowDocument> SaveAsync(RawFlowDocument document, string? rawYaml = null, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(document);
        ct.ThrowIfCancellationRequested();
        var path = files.Resolve(document.Path, null, new(document.Path));
        var text = Normalize(path, rawYaml ?? document.Text);
        var directory = System.IO.Path.GetDirectoryName(path)!;
        var temp = files.Resolve(System.IO.Path.Combine(directory, ".flow-" + Guid.NewGuid().ToString("N") + ".tmp"), null, new(path));
        var lockPath = files.Resolve(path + ".write-lock", null, new(path));
        try
        {
            // Cooperative writers serialize, and Windows denies writes through other open handles during comparison/replace.
            await using var gate = new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            await using var current = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, 4096, FileOptions.Asynchronous);
            var hash = await SHA256.HashDataAsync(current, ct);
            if (!CryptographicOperations.FixedTimeEquals(hash, document.Hash)) throw new FlowDiagnosticException(new(path), "CONFLICT", "The file changed since it was read.");
            await File.WriteAllTextAsync(temp, text, new System.Text.UTF8Encoding(false), ct);
            // Flush to disk before the atomic rename, not just to the managed buffer.
            await using (var pending = new FileStream(temp, FileMode.Open, FileAccess.Write, FileShare.None)) pending.Flush(true);
            ct.ThrowIfCancellationRequested();
            path = files.Resolve(path, null, new(path));
            var backup = backups.Resolve(System.IO.Path.Combine(backupRoot, System.IO.Path.GetFileName(path) + "." + Guid.NewGuid().ToString("N") + ".bak"), null, new(path));
            Directory.CreateDirectory(backupRoot);
            backup = backups.Resolve(backup, null, new(path));
            // A second hash catches noncooperating edits during temp creation as well.
            current.Position = 0;
            if (!CryptographicOperations.FixedTimeEquals(await SHA256.HashDataAsync(current, ct), document.Hash) ||
                !CryptographicOperations.FixedTimeEquals(SHA256.HashData(await ReadBytesAsync(path, ct)), document.Hash))
                throw new FlowDiagnosticException(new(path), "CONFLICT", "The file changed before commit.");
            File.Replace(temp, path, backup);
            return new(path, text, SHA256.HashData(new System.Text.UTF8Encoding(false).GetBytes(text)));
        }
        catch (FlowDiagnosticException) { throw; }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        { throw new FlowDiagnosticException(new(path), "WRITE", "Cannot save file atomically (it may be locked)."); }
        finally
        {
            // Failed staging files and cooperative lock files are retained; no artifact deletion.

        }
    }

    private static async Task<byte[]> ReadBytesAsync(string path, CancellationToken ct)
    {
        try { return await File.ReadAllBytesAsync(path, ct); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        { throw new FlowDiagnosticException(new(path), "IO", "Cannot read file."); }
    }
    private static string Decode(byte[] bytes)
    {
        using var reader = new StreamReader(new MemoryStream(bytes), System.Text.Encoding.UTF8, true);
        return reader.ReadToEnd();
    }
    private static string Normalize(string path, string text)
    {
        var file = YamlSupport.Parse(path, text);
        var stream = new YamlStream(new YamlDocument(file.Root));
        using var writer = new StringWriter(System.Globalization.CultureInfo.InvariantCulture);
        stream.Save(writer, false);
        return writer.ToString();
    }
}
