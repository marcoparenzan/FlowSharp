using System.Collections;
using System.Text.Json.Nodes;
using QBSharp.Core.Hosting;
using FlowSharp.Core;

namespace FlowSharp.Scripting.QBSharp;

/// <summary>Ordinal-key mutable data bridge. Missing member reads throw; helpers provide explicit defaults.</summary>
public sealed class DynamicRecord : IScriptMemberProvider, IScriptPropertyBag
{
    public Dictionary<string, object?> Values { get; } = new(StringComparer.Ordinal);
    public IReadOnlyDictionary<string, object?> Properties => new Dictionary<string, object?>(Values);
    public object? GetMember(string name) => Values.TryGetValue(name, out var v) ? v : name.Equals("Keys", StringComparison.OrdinalIgnoreCase) ? Values.Keys.ToList() : throw new KeyNotFoundException("Missing JSON key.");
    public void SetMember(string name, object? value) => Values[name] = value;
}
public static class JsonBridge
{
    public static object? FromNode(JsonNode? node) => node switch
    {
        null => null, JsonObject o => Record(o), JsonArray a => a.Select(FromNode).ToList(),
        JsonValue v when v.TryGetValue<bool>(out var b) => b,
        JsonValue v when v.TryGetValue<string>(out var s) => s,
        JsonValue v when v.TryGetValue<long>(out var n) => n,
        JsonValue v => long.TryParse(v.ToJsonString(), System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var integer) ? (object)integer : double.Parse(v.ToJsonString(), System.Globalization.CultureInfo.InvariantCulture), _ => throw new NotSupportedException()
    };
    private static DynamicRecord Record(JsonObject obj)
    {
        var r = new DynamicRecord(); foreach (var p in obj) r.Values[p.Key] = FromNode(p.Value); return r;
    }
    public static JsonNode? ToNode(object? value) => ToNode(value,0);
    private static JsonNode? ToNode(object? value,int depth)
    {
        if(depth>64) throw new ArgumentException("JSON nesting exceeds 64 (possibly cyclic data).");
        return value switch
    {
        null => null, JsonNode n => n.DeepClone(), DynamicRecord r => Object(r.Values,depth+1),
        IDictionary<string, object?> d => Object(d,depth+1),
        string s => JsonValue.Create(s), bool b => JsonValue.Create(b), byte[] bytes => JsonValue.Create(Convert.ToBase64String(bytes)),
        IEnumerable list => new JsonArray(list.Cast<object?>().Select(x=>ToNode(x,depth+1)).ToArray()),
        _ when value is sbyte or byte or short or ushort or int or uint or long or ulong or float or double or decimal => System.Text.Json.JsonSerializer.SerializeToNode(value),
        _ => throw new ArgumentException("Value is not JSON data.")
    };
    }
    private static JsonObject Object(IEnumerable<KeyValuePair<string, object?>> pairs,int depth)
    {
        var result = new JsonObject(); foreach (var p in pairs) result[p.Key] = ToNode(p.Value,depth); return result;
    }
    public static bool Has(object? obj, string key) => obj switch
    { DynamicRecord r => r.Values.ContainsKey(key), IDictionary<string, object?> d => d.ContainsKey(key), JsonObject j => j.ContainsKey(key), null => false, _ => throw new ArgumentException("Expected object data.") };
    public static object? Get(object? obj, string key, object? fallback) => Has(obj,key) ? obj switch
    { DynamicRecord r => r.Values[key], IDictionary<string, object?> d => d[key], JsonObject j => FromNode(j[key]), _ => fallback } : fallback;
    public static void Set(object? obj, string key, object? value)
    {
        switch(obj) { case DynamicRecord r: r.Values[key] = value; break; case IDictionary<string, object?> d: d[key] = value; break; case JsonObject j: j[key] = ToNode(value); break; default: throw new ArgumentException("Expected mutable object data."); }
    }
}

/// <summary>Per-call mutable script view; converts back to an immutable envelope on Send. Binary input is privately copied.</summary>
public sealed class ScriptMessage : IScriptMemberProvider
{
    private readonly FlowMessage original;
    public object? Payload { get; set; }
    public object? Properties { get; set; }
    public string? Topic { get; set; }
    public ScriptMessage(FlowMessage message)
    {
        original = message; Topic = message.Topic; Properties = JsonBridge.FromNode(message.Properties);
        Payload = message.Payload switch { JsonPayload j => JsonBridge.FromNode(j.Value), BinaryPayload b => b.Value.ToArray(), TextPayload t => t.Value, _ => throw new NotSupportedException() };
    }
    public FlowMessage ToMessage() => original with { Topic = Topic, Payload = Payload switch
    { byte[] b => new BinaryPayload(b.ToArray(),(original.Payload as BinaryPayload)?.ContentType), string t when original.Payload is JsonPayload => new JsonPayload(JsonValue.Create(t)), string t => new TextPayload(t), _ => new JsonPayload(JsonBridge.ToNode(Payload)) }, Properties = JsonBridge.ToNode(Properties) as JsonObject ?? throw new ArgumentException("Properties must be object data.") };
    public object? GetMember(string name) => name.ToUpperInvariant() switch
    { "PAYLOAD" => Payload, "PROPERTIES" => Properties, "TOPIC" => Topic, "ID" => original.Id, "KIND" => Payload is byte[] ? "binary" : Payload is string && original.Payload is not JsonPayload ? "text" : "json", "ERROR" => original.Error is null ? null : JsonBridge.FromNode(new JsonObject { ["nodeId"] = original.Error.NodeId, ["code"] = original.Error.Code, ["message"] = original.Error.Message }), _ => throw new KeyNotFoundException("Unknown message member.") };
    public void SetMember(string name, object? value)
    {
        switch(name.ToUpperInvariant()) { case "PAYLOAD": Payload = value; break; case "PROPERTIES": Properties = value; break; case "TOPIC": Topic = (string?)value; break; default: throw new InvalidOperationException("Message member is read-only."); }
    }
}
internal sealed class NamespaceBinding(Dictionary<string, object?> members) : IScriptMemberProvider
{
    public object? GetMember(string name) => members.TryGetValue(name, out var v) ? v : throw new KeyNotFoundException("Unknown binding member.");
    public void SetMember(string name, object? value) => throw new InvalidOperationException("Binding namespace is read-only.");
}
