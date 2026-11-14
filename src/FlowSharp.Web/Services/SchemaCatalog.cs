using FlowSharp.Connectors.Http;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Runtime;

namespace FlowSharp.Web;

/// <summary>The settings of every node type that publishes a schema, for the property forms; types without one fall back to "edit as YAML".</summary>
public static class SchemaCatalog
{
    private static readonly Dictionary<string, NodeSchema> ByType = Build();

    public static NodeSchema? For(string type) => ByType.GetValueOrDefault(type);

    private static Dictionary<string, NodeSchema> Build()
    {
        var all = new List<NodeSchema>();
        all.AddRange(NodeCatalog.Schemas);
        all.AddRange(MqttSchemas.Nodes);
        all.AddRange(HttpSchemas.Nodes);
        // script-step lives in an optional library without a catalog of its own.
        all.Add(new("script-step", [new("language", "enum:pysharp|matsharp|qbsharp"), new("periodMs", "integer", true), new("state", "json", true), new("code", "script", true)]));
        return all.GroupBy(s => s.Type).ToDictionary(g => g.Key, g => g.First(), StringComparer.Ordinal);
    }

    /// <summary>How a setting is edited in the form.</summary>
    public enum Editor { Text, Number, Boolean, Choice, Yaml, Code }

    public static Editor EditorFor(string kind) => kind switch
    {
        "boolean" => Editor.Boolean,
        "qbsharp" or "script" => Editor.Code,
        "json" or "object" or "string-map" or "boolean-or-object" or "node-ids" or "json-or-string" => Editor.Yaml,
        _ when kind.StartsWith("enum:", StringComparison.Ordinal) => Editor.Choice,
        _ when kind is "number" or "integer" or "uint32" or "positive-integer" || kind.StartsWith("integer:", StringComparison.Ordinal) => Editor.Number,
        _ => Editor.Text
    };

    public static IReadOnlyList<string> Choices(string kind) => kind.StartsWith("enum:", StringComparison.Ordinal) ? kind[5..].Split('|') : [];
}
