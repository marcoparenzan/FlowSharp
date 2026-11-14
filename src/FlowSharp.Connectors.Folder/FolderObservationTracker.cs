namespace FlowSharp.Connectors.Folder;

internal readonly record struct FolderStamp(long Length, long LastWriteTicks);
internal sealed class FolderObservationTracker(TimeSpan debounce, TimeSpan stable)
{
    private sealed class Entry(FolderStamp stamp, DateTimeOffset now, string kind, string? oldPath)
    {
        public FolderStamp Stamp = stamp;
        public FolderStamp? Delivered;
        public DateTimeOffset Changed = now;
        public string Kind = kind;
        public string? OldPath = oldPath;
    }
    private readonly Dictionary<string, Entry> entries = new(OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);
    public void Observe(string path, FolderStamp stamp, DateTimeOffset now, string? kind = null, string? oldPath = null)
    {
        if (!entries.TryGetValue(path, out var entry)) entries[path] = new(stamp, now, kind ?? "created", oldPath);
        else if (entry.Stamp != stamp)
        { entry.Stamp = stamp; entry.Changed = now; entry.Kind = kind ?? "changed"; entry.OldPath = oldPath; }
        else if (kind is not null && entry.Delivered != stamp)
        { entry.Changed = now; entry.Kind = kind; entry.OldPath = oldPath; }
    }
    public bool Ready(string path, DateTimeOffset now, out string kind, out string? oldPath)
    {
        var e = entries[path]; kind = e.Kind; oldPath = e.OldPath;
        return e.Delivered != e.Stamp && now - e.Changed >= debounce && now - e.Changed >= stable;
    }
    public void Delivered(string path) => entries[path].Delivered = entries[path].Stamp;
    public void RemoveMissing(ISet<string> seen)
    { foreach (var path in entries.Keys.Where(x => !seen.Contains(x)).ToArray()) entries.Remove(path); }
}
