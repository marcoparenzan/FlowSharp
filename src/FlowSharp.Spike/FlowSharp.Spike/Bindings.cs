using System.Buffers.Binary;
using System.Text.Json;
using QBSharp.Core.Hosting;

namespace FlowSharp.Spike;

public sealed class SpikeMessage(object? payload)
{
    public object? Payload { get; set; } = payload;
}

/// <summary>Core-only JSON bridge for the spike; not QBSharp.StandardLibrary.DynamicRecord.</summary>
public sealed class DynamicRecord : IScriptMemberProvider, IScriptPropertyBag
{
    private readonly Dictionary<string, object?> values = new(StringComparer.OrdinalIgnoreCase);
    public IReadOnlyDictionary<string, object?> Properties => new Dictionary<string, object?>(values);
    public bool Has(string key) => values.ContainsKey(key);
    public object? Get(string key, object? fallback) => values.GetValueOrDefault(key, fallback);
    public object? GetMember(string name) => values.TryGetValue(name, out var value) ? value : name.Equals("Keys", StringComparison.OrdinalIgnoreCase) ? values.Keys.ToList() : throw new KeyNotFoundException("Missing data key.");
    public void SetMember(string name, object? value) => values[name] = value;
    public static object? FromJson(string text)
    {
        using var doc = JsonDocument.Parse(text);
        return Convert(doc.RootElement);
    }
    private static object? Convert(JsonElement element) => element.ValueKind switch
    {
        JsonValueKind.Object => Record(element), JsonValueKind.Array => element.EnumerateArray().Select(Convert).ToList(),
        JsonValueKind.String => element.GetString(), JsonValueKind.Number => element.GetDouble(),
        JsonValueKind.True => true, JsonValueKind.False => false, _ => null
    };
    private static DynamicRecord Record(JsonElement element)
    {
        var result = new DynamicRecord();
        foreach (var p in element.EnumerateObject()) result.SetMember(p.Name, Convert(p.Value));
        return result;
    }
}

public sealed class ValueStore
{
    private readonly Dictionary<string, object?> values = [];
    public object? Get(string key, object? fallback) => values.GetValueOrDefault(key, fallback);
    public void Set(string key, object? value) => values[key] = value;
}

public sealed class ByteHelpers
{
    public int Length(byte[] bytes) => bytes.Length;
    public int ReadInt32(byte[] bytes, int offset, string order)
    {
        ArgumentNullException.ThrowIfNull(bytes);
        if (offset < 0 || offset > bytes.Length - 4) throw new ArgumentOutOfRangeException(nameof(offset));
        return order.ToUpperInvariant() switch { "BE" => BinaryPrimitives.ReadInt32BigEndian(bytes.AsSpan(offset, 4)), "LE" => BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(offset, 4)), _ => throw new ArgumentException("Expected BE or LE.", nameof(order)) };
    }
    public float ReadSingle(byte[] bytes, int offset, string order) => BitConverter.Int32BitsToSingle(ReadInt32(bytes, offset, order));
}

public sealed class LogSink
{
    public int Warnings { get; private set; }
    public void Warn(string _) => Warnings++;
}

public static class SpikeBindings
{
    public static HostBindings Create(ValueStore? parameters = null, ValueStore? context = null, HostFunction? send = null)
    {
        var b = new HostBindings();
        b.SetValue("Bytes", new ByteHelpers()); b.SetValue("Param", parameters ?? new ValueStore());
        b.SetValue("Context", context ?? new ValueStore()); b.SetValue("Log", new LogSink());
        b.RegisterFunction("Send", send ?? ((_, _) => ValueTask.FromResult<object?>(null)));
        b.RegisterFunction("Set", (_, a) => { if (a[0] is DynamicRecord r) r.SetMember((string)a[1]!, a[2]); else if (a[0] is IDictionary<string,object?> d) d[(string)a[1]!] = a[2]; else throw new ArgumentException("Expected object data."); return ValueTask.FromResult<object?>(null); });
        b.RegisterFunction("Has", (_, a) => ValueTask.FromResult<object?>(((DynamicRecord)a[0]!).Has((string)a[1]!)));
        b.RegisterFunction("Get", (_, a) => ValueTask.FromResult(((DynamicRecord)a[0]!).Get((string)a[1]!, a[2])));
        return b;
    }
}
