using System.Globalization;
using FlowSharp.Core;
using YamlDotNet.RepresentationModel;
using static FlowSharp.Flows.YamlSupport;

namespace FlowSharp.Flows;

/// <summary>
/// Explicit, file-by-file migration of raw (unexpanded) YAML from schema 1 (node <c>wires</c>) to schema 2 (explicit <c>edges</c>).
/// Every wire becomes a <c>forward</c> edge with the same id the runtime gives it (<see cref="FlowGraph.WireEdgeId"/>), so
/// a schema 1 flow and its migrated schema 2 file execute the same graph. References (<c>${...}</c>), include entries and
/// script text are copied as written. YAML comments are not preserved (the same limit as <see cref="FlowWriter"/>).
/// </summary>
public static class FlowMigration
{
    /// <summary>Returns the migrated YAML text, or null when the file is already schema 2 or has nothing to migrate.</summary>
    public static string? ToSchema2(string path, string text)
    {
        var f = Parse(path, text);
        var root = f.Root;
        var schemaNode = Field(root, "schema");
        if (schemaNode is YamlScalarNode { Value: "2" }) return null;
        if (schemaNode is not null && String(f, schemaNode) != "1") throw f.Error(schemaNode, "SCHEMA", "Only schema 1 files can be migrated.");
        var edges = new YamlSequenceNode();
        if (Field(root, "nodes") is { } nodeList)
            foreach (var raw in Sequence(f, nodeList))
            {
                var node = Map(f, raw);
                if (Field(node, "wires") is not { } wireNode) continue;
                var id = Required(f, node, "id");
                var outputs = Field(node, "outputs") is { } o ? int.Parse(String(f, o), CultureInfo.InvariantCulture) : 1;
                var names = FlowGraph.DefaultOutputs(outputs);
                var ports = Sequence(f, wireNode);
                if (ports.Children.Count != outputs) throw f.Error(wireNode, "PORTS", "Wires must contain one list per output port.");
                for (var p = 0; p < ports.Children.Count; p++)
                {
                    var seen = new Dictionary<string, int>(StringComparer.Ordinal);
                    foreach (var targetNode in Sequence(f, ports.Children[p]))
                    {
                        var target = String(f, targetNode);
                        var n = seen[target] = seen.GetValueOrDefault(target) + 1;
                        edges.Add(new YamlMappingNode(
                            new YamlScalarNode("id"), new YamlScalarNode(FlowGraph.WireEdgeId(id, names[p], target, FlowGraph.DefaultInputs[0], n)),
                            new YamlScalarNode("from"), Endpoint(id, names[p]),
                            new YamlScalarNode("to"), Endpoint(target, FlowGraph.DefaultInputs[0])));
                    }
                }
                node.Children.Remove(new YamlScalarNode("wires"));
            }
        // A fragment without a schema key inherits the root's schema, so only an explicit "1" is rewritten.
        if (schemaNode is null && edges.Children.Count == 0) return null;
        if (schemaNode is not null) root.Children[new YamlScalarNode("schema")] = new YamlScalarNode("2");
        if (edges.Children.Count > 0) root.Children.Add(new YamlScalarNode("edges"), edges);
        var stream = new YamlStream(new YamlDocument(root));
        using var writer = new StringWriter(CultureInfo.InvariantCulture);
        stream.Save(writer, false);
        return writer.ToString();
    }

    private static YamlMappingNode Endpoint(string node, string port) =>
        new(new YamlScalarNode("node"), new YamlScalarNode(node), new YamlScalarNode("port"), new YamlScalarNode(port)) { Style = YamlDotNet.Core.Events.MappingStyle.Flow };
}
