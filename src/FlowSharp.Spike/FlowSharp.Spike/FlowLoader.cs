using System.Globalization;
using YamlDotNet.RepresentationModel;

namespace FlowSharp.Spike;

public sealed record LoadedFlow(string Name, Dictionary<string, object?> Parameters, Dictionary<string, YamlNode> Connections, List<YamlMappingNode> Nodes, List<string> Files);

/// <summary>Read-only first loader: scalar includes and plain merge only. No interpolation or round-trip writer.</summary>
public sealed class FlowLoader(string flowsRoot)
{
    private readonly string root = Path.GetFullPath(flowsRoot).TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;
    public Task<LoadedFlow> LoadAsync(string file, CancellationToken ct = default) => ReadAsync(file, new HashSet<string>(StringComparer.OrdinalIgnoreCase), 0, ct);
    private async Task<LoadedFlow> ReadAsync(string file, HashSet<string> active, int depth, CancellationToken ct)
    {
        file = Path.GetFullPath(file);
        if (!file.StartsWith(root, StringComparison.OrdinalIgnoreCase)) throw new InvalidDataException("Include outside flows root.");
        if (depth > 8) throw new InvalidDataException("Include depth exceeds eight.");
        // Reject reparse points rather than following links outside the root.
        for (var path = file; path.Length >= root.TrimEnd(Path.DirectorySeparatorChar).Length; path = Path.GetDirectoryName(path)!)
        {
            if ((File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0) throw new InvalidDataException("Reparse points are not supported.");
            if (Path.GetDirectoryName(path) is null) break;
        }
        if (!active.Add(file)) throw new InvalidDataException("Include cycle.");
        try
        {
            var text = await File.ReadAllTextAsync(file, ct);
            var stream = new YamlStream(); stream.Load(new StringReader(text));
            if (stream.Documents.Count != 1 || stream.Documents[0].RootNode is not YamlMappingNode map) throw new InvalidDataException("Expected one YAML mapping document.");
            var schema = Field(map, "schema");
            if (depth == 0 && Scalar(schema) != "1" || schema is not null && Scalar(schema) != "1") throw new InvalidDataException("Expected schema 1.");
            var result = new LoadedFlow(Scalar(Field(map, "name")) ?? "included", [], [], [], [file]);
            if (Field(map, "include") is { } includes)
            {
                if (includes is not YamlSequenceNode sequence) throw new InvalidDataException("Include must be a sequence.");
                foreach (var entry in sequence)
                {
                    if (entry is not YamlScalarNode { Value: not null } scalar) throw new NotSupportedException("Gate 0 supports scalar includes only.");
                    var child = await ReadAsync(Path.Combine(Path.GetDirectoryName(file)!, scalar.Value), active, depth + 1, ct);
                    foreach (var pair in child.Parameters) result.Parameters[pair.Key] = pair.Value;
                    foreach (var pair in child.Connections) if (!result.Connections.TryAdd(pair.Key, pair.Value)) throw new InvalidDataException("Connection collision.");
                    result.Nodes.AddRange(child.Nodes); result.Files.AddRange(child.Files);
                }
            }
            if (Field(map, "params") is YamlMappingNode parameters)
                foreach (var p in parameters.Children) result.Parameters[Scalar(p.Key)!] = Parameter(p.Value);
            if (Field(map, "connections") is YamlMappingNode connections)
                foreach (var p in connections.Children) if (!result.Connections.TryAdd(Scalar(p.Key)!, p.Value)) throw new InvalidDataException("Connection collision.");
            if (Field(map, "nodes") is YamlSequenceNode nodes)
                foreach (var n in nodes) result.Nodes.Add(n as YamlMappingNode ?? throw new InvalidDataException("Node must be a mapping."));
            var ids = new HashSet<string>(StringComparer.Ordinal);
            foreach (var n in result.Nodes) if (Scalar(Field(n, "id")) is not { Length: > 0 } id || !ids.Add(id)) throw new InvalidDataException("Missing or duplicate node id.");
            return result;
        }
        finally { active.Remove(file); }
    }
    public static YamlNode? Field(YamlMappingNode map, string key) => map.Children.TryGetValue(new YamlScalarNode(key), out var value) ? value : null;
    public static string? Scalar(YamlNode? node) => (node as YamlScalarNode)?.Value;
    private static object? Parameter(YamlNode node)
    {
        if (node is not YamlScalarNode scalar) throw new NotSupportedException("Gate 0 parameters must be scalars.");
        var value = scalar.Value;
        return double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number) ? number : value;
    }
}
