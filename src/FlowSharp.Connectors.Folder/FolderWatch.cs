using System.IO.Enumeration;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Core;
using Microsoft.Extensions.Logging;

namespace FlowSharp.Connectors.Folder;

internal sealed class FolderWatch(INodeContext context, FolderNodeSettings settings)
{
    private sealed record Hint(string Path, string Kind, string? OldPath = null);
    private readonly Channel<Hint> hints = Channel.CreateBounded<Hint>(new BoundedChannelOptions(settings.EventCapacity)
    { FullMode = BoundedChannelFullMode.Wait, SingleReader = true, SingleWriter = false });
    private readonly FolderObservationTracker tracker = new(TimeSpan.FromMilliseconds(settings.DebounceMs), TimeSpan.FromMilliseconds(settings.StableMs));
    private FileSystemWatcher? watcher;
    private int lost;
    private int overflow;
    private long nextScan;
    internal void SimulateWatcherLoss() { Interlocked.Exchange(ref lost, 1); }
    internal void SimulateSilentWatcherLoss() { if (watcher is not null) watcher.EnableRaisingEvents = false; }
    private void Enqueue(Hint hint)
    {
        if (!hints.Writer.TryWrite(hint)) Interlocked.Exchange(ref overflow, 1);
    }
    private void Attach()
    {
        watcher?.Dispose(); watcher = null;
        var directory = FolderPaths.Resolve(settings.Root, settings.Path ?? "", true);
        var next = new FileSystemWatcher(directory)
        { IncludeSubdirectories = settings.Recursive, NotifyFilter = NotifyFilters.FileName | NotifyFilters.LastWrite | NotifyFilters.Size | NotifyFilters.DirectoryName };
        next.Created += (_, e) => Enqueue(new(e.FullPath, "created"));
        next.Changed += (_, e) => Enqueue(new(e.FullPath, "changed"));
        next.Renamed += (_, e) => Enqueue(new(e.FullPath, "renamed", e.OldFullPath));
        next.Error += (_, _) => Interlocked.Exchange(ref lost, 1);
        watcher = next; next.EnableRaisingEvents = true;
    }
    public async Task RunAsync(CancellationToken ct)
    {
        try
        {
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(settings.PollMs));
            do
            {
                ct.ThrowIfCancellationRequested();
                if (Interlocked.Exchange(ref lost, 0) != 0)
                { watcher?.Dispose(); watcher = null; Warn("FOLDER_WATCH_LOST: rescan/recreate; events are not durable."); nextScan = 0; }
                if (watcher is null)
                {
                    try { Attach(); context.Status("watching", "Filesystem events + periodic rescan; no durable/exactly-once guarantee."); }
                    catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException)
                    { Warn("FOLDER_WATCH_UNAVAILABLE: rescan/recreate will retry."); }
                }
                if (Interlocked.Exchange(ref overflow, 0) != 0)
                { Warn("FOLDER_WATCH_OVERFLOW: bounded hint queue overflow; recovering by rescan (transient files may be lost)."); nextScan = 0; }
                var changes = new Dictionary<string, Hint>(OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);
                while (hints.Reader.TryRead(out var hint))
                {
                    try
                    {
                        var relative = Path.GetRelativePath(settings.Root, hint.Path);
                        FolderPaths.Resolve(settings.Root, relative);
                        changes[relative] = hint;
                    }
                    catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException) { Warn("FOLDER_PATH_REJECTED"); }
                }
                // Scan on hints and periodically even with no events; repeated samples establish stability.
                var now = Environment.TickCount64;
                if (changes.Count != 0 || now >= nextScan)
                {
                    await ScanAsync(changes, ct);
                    nextScan = now + settings.RescanMs;
                }
            } while (await timer.WaitForNextTickAsync(ct));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        finally { watcher?.Dispose(); watcher = null; hints.Writer.TryComplete(); }
    }
    private async Task ScanAsync(Dictionary<string, Hint> changes, CancellationToken ct)
    {
        var seen = new HashSet<string>(OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);
        try
        {
            var directory = FolderPaths.Resolve(settings.Root, settings.Path ?? "", true);
            foreach (var path in Enumerate(directory))
            {
                ct.ThrowIfCancellationRequested();
                var relative = Path.GetRelativePath(settings.Root, path);
                if (!FileSystemName.MatchesSimpleExpression(settings.Glob, Path.GetFileName(path), OperatingSystem.IsWindows())) continue;
                try
                {
                    FolderPaths.Resolve(settings.Root, relative);
                    var info = new FileInfo(path);
                    var stamp = new FolderStamp(info.Length, info.LastWriteTimeUtc.Ticks);
                    seen.Add(relative); changes.TryGetValue(relative, out var hint);
                    string? old = hint?.OldPath is {} oldFull ? Path.GetRelativePath(settings.Root, oldFull) : null;
                    if (old is not null) FolderPaths.Resolve(settings.Root, old);
                    var now = DateTimeOffset.UtcNow;
                    tracker.Observe(relative, stamp, now, hint?.Kind, old);
                    if (!tracker.Ready(relative, now, out var kind, out old)) continue;
                    // On Windows FileShare.Read excludes writers; on other platforms this is only a readability probe.
                    using (var probe = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read))
                    { if (probe.Length != stamp.Length) continue; }
                    var props = new JsonObject { ["folder.path"] = relative, ["folder.name"] = Path.GetFileName(path), ["folder.event"] = kind, ["folder.root"] = settings.RootName, ["folder.size"] = stamp.Length };
                    if (old is not null) props["folder.oldPath"] = old;
                    await context.ReceiveAsync(new FlowMessage { Payload = new TextPayload(relative), Properties = props }, ct);
                    tracker.Delivered(relative);
                }
                catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException)
                { Warn("FOLDER_SCAN_FILE_UNAVAILABLE_OR_REJECTED"); }
            }
            tracker.RemoveMissing(seen);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException)
        { Warn("FOLDER_SCAN_UNAVAILABLE_OR_REJECTED"); }
    }
    private IEnumerable<string> Enumerate(string directory)
    {
        FolderPaths.RejectReparse(directory);
        foreach (var path in Directory.EnumerateFileSystemEntries(directory))
        {
            var relative = Path.GetRelativePath(settings.Root, path);
            try { FolderPaths.Resolve(settings.Root, relative); }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException or ArgumentException) { Warn("FOLDER_PATH_REJECTED"); continue; }
            if (Directory.Exists(path))
            { if (settings.Recursive) foreach (var child in Enumerate(path)) yield return child; }
            else if (!Path.GetFileName(path).StartsWith(".flowsharp-", StringComparison.Ordinal)) yield return path;
        }
    }
    private void Warn(string code) { context.Status("warning", code); context.Logger.LogWarning("{FolderStatus}", code); }
}
