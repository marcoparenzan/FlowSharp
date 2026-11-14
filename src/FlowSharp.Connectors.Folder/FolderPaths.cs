namespace FlowSharp.Connectors.Folder;

/// <summary>Trusted, existing absolute roots, supplied by the host (not by a message or flow).</summary>
public sealed class FolderOptions
{
    public IReadOnlyDictionary<string, string> Roots { get; }
    public FolderOptions(IReadOnlyDictionary<string, string> roots)
    {
        if (roots.Count == 0) throw new ArgumentException("At least one folder root is required.");
        Roots = roots.ToDictionary(x => x.Key, x => FolderPaths.ValidateRoot(x.Value), StringComparer.Ordinal);
    }
}

/// <summary>Rejects traversal and every reparse ancestor, including ancestors above the configured root.
/// Checks do not provide protection against privileged concurrent directory replacement (TOCTOU).</summary>
internal static class FolderPaths
{
    internal static readonly StringComparison Comparison = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
    public static string ValidateRoot(string root)
    {
        if (!Path.IsPathFullyQualified(root)) throw new ArgumentException("Root must be absolute.");
        ValidateSegments(root[Path.GetPathRoot(root)!.Length..]);
        var full = Path.TrimEndingDirectorySeparator(Path.GetFullPath(root));
        RejectReparse(full);
        if (!Directory.Exists(full)) throw new DirectoryNotFoundException("Configured folder root must already exist.");
        return full;
    }
    public static string Resolve(string root, string relative, bool allowEmpty = false)
    {
        if (Path.IsPathRooted(relative) || (!allowEmpty && string.IsNullOrEmpty(relative))) throw new ArgumentException("A relative path is required.");
        ValidateSegments(relative);
        var full = Path.GetFullPath(Path.Combine(root, relative.Replace('\\', Path.DirectorySeparatorChar).Replace('/', Path.DirectorySeparatorChar)));
        if (!full.Equals(root, Comparison) && !full.StartsWith(Path.EndsInDirectorySeparator(root) ? root : root + Path.DirectorySeparatorChar, Comparison))
            throw new UnauthorizedAccessException("Path escapes configured root.");
        RejectReparse(full);
        return full;
    }
    private static void ValidateSegments(string path)
    {
        foreach (var part in path.Split(['/', '\\'], StringSplitOptions.RemoveEmptyEntries))
        {
            if (part is "." or ".." || part.EndsWith('.') || part.EndsWith(' ') || part.IndexOfAny(['\0', ':', '*', '?', '"', '<', '>', '|']) >= 0 || part.Any(char.IsControl))
                throw new ArgumentException("Unsafe path segment.");
            var stem = part.Split('.')[0];
            if (stem.Equals("CON", StringComparison.OrdinalIgnoreCase) || stem.Equals("PRN", StringComparison.OrdinalIgnoreCase) || stem.Equals("AUX", StringComparison.OrdinalIgnoreCase) || stem.Equals("NUL", StringComparison.OrdinalIgnoreCase) ||
                (stem.Length == 4 && (stem.StartsWith("COM", StringComparison.OrdinalIgnoreCase) || stem.StartsWith("LPT", StringComparison.OrdinalIgnoreCase)) && stem[3] is >= '0' and <= '9'))
                throw new ArgumentException("Device names are forbidden.");
        }
    }
    internal static void RejectReparse(string full)
    {
        var current = Path.GetPathRoot(full)!;
        Check(current);
        foreach (var part in full[current.Length..].Split(Path.DirectorySeparatorChar, StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, part); Check(current);
        }
        static void Check(string path)
        {
            try { if ((File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0) throw new UnauthorizedAccessException("Reparse points are forbidden."); }
            catch (FileNotFoundException) { }
            catch (DirectoryNotFoundException) { }
        }
    }
}
