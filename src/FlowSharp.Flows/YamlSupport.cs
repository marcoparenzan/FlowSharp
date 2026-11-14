using System.Globalization;
using FlowSharp.Core;
using YamlDotNet.Core;
using YamlDotNet.RepresentationModel;

namespace FlowSharp.Flows;

internal sealed record YamlFile(string Path, string Text, YamlMappingNode Root)
{
    public SourceLocation At(YamlNode? node = null) => node is null ? new(Path) : new(Path, (int)node.Start.Line, (int)node.Start.Column);
    public FlowDiagnosticException Error(YamlNode? node, string code, string message) => new(At(node), code, message);
}

internal static class YamlSupport
{
    internal static YamlFile Parse(string path, string text)
    {
        try
        {
            var stream = new YamlStream();
            stream.Load(new StringReader(text));
            if (stream.Documents.Count != 1 || stream.Documents[0].RootNode is not YamlMappingNode map)
                throw new FlowDiagnosticException(new(path), "YAML", "Expected exactly one mapping document.");
            var file = new YamlFile(path, text, map);
            CheckTree(file, map, new HashSet<YamlNode>(ReferenceEqualityComparer.Instance), 0);
            return file;
        }
        catch (YamlException ex)
        {
            // Parser messages/inner exceptions can contain the entire scalar, including credentials.
            throw new FlowDiagnosticException(new(path, (int)ex.Start.Line, (int)ex.Start.Column), "YAML", "Invalid YAML syntax.");
        }
    }

    private static void CheckTree(YamlFile f, YamlNode n, HashSet<YamlNode> active, int depth)
    {
        if (depth > 64 || !active.Add(n)) throw f.Error(n, "YAML", "Recursive aliases or excessive nesting are not supported.");
        try
        {
            if (!n.Tag.IsEmpty && n.Tag.Value is not ("tag:yaml.org,2002:str" or "tag:yaml.org,2002:int" or "tag:yaml.org,2002:float" or "tag:yaml.org,2002:bool" or "tag:yaml.org,2002:null" or "tag:yaml.org,2002:map" or "tag:yaml.org,2002:seq"))
                throw f.Error(n, "YAML", "Unsupported YAML tag.");
            if (n is YamlMappingNode m)
                foreach (var pair in m.Children)
                {
                    _ = String(f, pair.Key);
                    CheckTree(f, pair.Value, active, depth + 1);
                }
            else if (n is YamlSequenceNode s)
                foreach (var item in s.Children) CheckTree(f, item, active, depth + 1);
        }
        finally { active.Remove(n); }
    }

    internal static YamlNode? Field(YamlMappingNode m, string key) => m.Children.TryGetValue(new YamlScalarNode(key), out var n) ? n : null;
    internal static YamlMappingNode Map(YamlFile f, YamlNode n) => n as YamlMappingNode ?? throw f.Error(n, "SCHEMA", "Expected a mapping.");
    internal static YamlSequenceNode Sequence(YamlFile f, YamlNode n) => n as YamlSequenceNode ?? throw f.Error(n, "SCHEMA", "Expected a sequence.");
    internal static string String(YamlFile f, YamlNode n) => n is YamlScalarNode { Value: { Length: > 0 } value } ? value : throw f.Error(n, "SCHEMA", "Expected a nonempty scalar.");
    internal static string Required(YamlFile f, YamlMappingNode m, string key) => String(f, Field(m, key) ?? throw f.Error(m, "SCHEMA", "Missing required field: " + key + "."));
    internal static void Keys(YamlFile f, YamlMappingNode m, params string[] allowed)
    {
        foreach (var key in m.Children.Keys)
            if (!allowed.Contains(String(f, key), StringComparer.Ordinal)) throw f.Error(key, "SCHEMA", "Unknown field.");
    }
    internal static long Positive(YamlFile f, YamlNode? n, long fallback, long max = long.MaxValue)
    {
        if (n is null) return fallback;
        if (n is not YamlScalarNode s || !long.TryParse(s.Value, NumberStyles.None, CultureInfo.InvariantCulture, out var value) || value < 1 || value > max)
            throw f.Error(n, "SCHEMA", "Expected a positive integer within range.");
        return value;
    }
}

internal sealed class ConfinedFiles
{
    private readonly string root;
    private readonly StringComparison comparison = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
    internal ConfinedFiles(string root) => this.root = System.IO.Path.GetFullPath(root);
    internal string Resolve(string path, string? relativeTo, SourceLocation location, bool rejectTraversal = false)
    {
        try
        {
            if (rejectTraversal && (System.IO.Path.IsPathRooted(path) || path.Replace('\\', '/').Split('/').Any(p => p is ".." or ".")))
                throw new FlowDiagnosticException(location, "PATH", "Traversal is not permitted.");
            var full = System.IO.Path.GetFullPath(path, relativeTo ?? root);
            var prefix = root.EndsWith(System.IO.Path.DirectorySeparatorChar) ? root : root + System.IO.Path.DirectorySeparatorChar;
            if (!full.StartsWith(prefix, comparison)) throw new FlowDiagnosticException(location, "PATH", "Path is outside the configured root.");
            // Inspect every existing ancestor, including ancestors of the configured root itself.
            for (string? p = full; p is not null; p = System.IO.Path.GetDirectoryName(p))
            {
                try
                {
                    if ((File.GetAttributes(p) & FileAttributes.ReparsePoint) != 0)
                        throw new FlowDiagnosticException(location, "PATH", "Reparse points are not permitted.");
                }
                catch (FileNotFoundException) { }
                catch (DirectoryNotFoundException) { }
            }
            return full;
        }
        catch (FlowDiagnosticException) { throw; }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException or NotSupportedException)
        { throw new FlowDiagnosticException(location, "PATH", "Cannot access confined path."); }
    }
    internal static async Task<string> ReadAsync(string path, SourceLocation location, CancellationToken ct)
    {
        try { return await File.ReadAllTextAsync(path, ct); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        { throw new FlowDiagnosticException(location, "IO", "Cannot read file."); }
    }
}
