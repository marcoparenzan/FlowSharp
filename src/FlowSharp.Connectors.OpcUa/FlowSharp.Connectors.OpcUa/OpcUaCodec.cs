using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using Opc.Ua;

namespace FlowSharp.Connectors.OpcUa;

public static class OpcUaCodec
{
    public static JsonNode? Json(object? value) => value switch
    {
        null => null,
        byte[] bytes => JsonValue.Create(Convert.ToBase64String(bytes)),
        DateTime time => JsonValue.Create(time.ToUniversalTime().ToString("O",CultureInfo.InvariantCulture)),
        NodeId id => JsonValue.Create(id.ToString()),
        ExpandedNodeId id => JsonValue.Create(id.ToString()),
        StatusCode status => JsonValue.Create(status.Code),
        Array array => new JsonArray(array.Cast<object?>().Select(Json).ToArray()),
        _ => JsonSerializer.SerializeToNode(value,value.GetType())
    };
    public static FlowMessage Message(string nodeId, DataValue data) => new()
    {
        Payload = data.Value is byte[] binary ? new BinaryPayload(binary.ToArray()) : new JsonPayload(new JsonObject { ["value"]=Json(data.Value), ["quality"]=StatusCode.IsGood(data.StatusCode)?"Good":StatusCode.IsUncertain(data.StatusCode)?"Uncertain":"Bad",
            ["sourceTs"]=Json(data.SourceTimestamp), ["serverTs"]=Json(data.ServerTimestamp) }),
        Properties = new JsonObject { ["opcua.nodeId"]=nodeId, ["opcua.statusCode"]=data.StatusCode.Code,
            ["opcua.quality"]=StatusCode.IsGood(data.StatusCode)?"Good":StatusCode.IsUncertain(data.StatusCode)?"Uncertain":"Bad",
            ["opcua.sourceTs"]=Json(data.SourceTimestamp), ["opcua.serverTs"]=Json(data.ServerTimestamp) }
    };
    public static object? Value(Payload payload, string dataType, string? valueProperty = null)
    {
        if (payload is BinaryPayload bytes)
        {
            if (dataType != "ByteString") throw new ArgumentException();
            return bytes.Value.ToArray();
        }
        JsonNode? value = payload switch { JsonPayload json=>json.Value, TextPayload text=>JsonValue.Create(text.Value), _=>throw new ArgumentException() };
        if (valueProperty is not null) value=value?[valueProperty];
        return ConvertValue(value,dataType);
    }
    public static object? ConvertValue(JsonNode? value, string type)
    {
        if (value is null) return null;
        if (type.EndsWith("[]",StringComparison.Ordinal))
        {
            var element=type[..^2];
            var objects=((JsonArray)value).Select(v=>ConvertValue(v,element)).ToArray();
            var array=Array.CreateInstance(ClrType(element),objects.Length);
            for(var i=0;i<objects.Length;i++)array.SetValue(objects[i],i);
            return array;
        }
        return type switch
        {
            "Boolean"=>value.GetValue<bool>(), "SByte"=>checked((sbyte)value.GetValue<int>()), "Byte"=>checked((byte)value.GetValue<int>()),
            "Int16"=>checked((short)value.GetValue<int>()), "UInt16"=>checked((ushort)value.GetValue<int>()), "Int32"=>value.GetValue<int>(), "UInt32"=>value.GetValue<uint>(),
            "Int64"=>value.GetValue<long>(), "UInt64"=>value.GetValue<ulong>(), "Float"=>value.GetValue<float>(), "Double"=>value.GetValue<double>(),
            "String"=>value.GetValue<string>(), "DateTime"=>DateTime.Parse(value.GetValue<string>(),CultureInfo.InvariantCulture,DateTimeStyles.RoundtripKind).ToUniversalTime(),
            "ByteString"=>Convert.FromBase64String(value.GetValue<string>()), _=>throw new ArgumentException("Unsupported OPC UA data type.")
        };
    }
    public static Type ClrType(string type) => type switch
    {
        "Boolean"=>typeof(bool), "SByte"=>typeof(sbyte), "Byte"=>typeof(byte), "Int16"=>typeof(short), "UInt16"=>typeof(ushort),
        "Int32"=>typeof(int), "UInt32"=>typeof(uint), "Int64"=>typeof(long), "UInt64"=>typeof(ulong), "Float"=>typeof(float), "Double"=>typeof(double),
        "String"=>typeof(string), "DateTime"=>typeof(DateTime), "ByteString"=>typeof(byte[]), _=>throw new ArgumentException()
    };
}
