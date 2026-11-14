using System.Text;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Connectors.Mqtt;

public static class MqttPayloadCodec
{
    private static readonly UTF8Encoding Utf8=new(false,true);
    public static Payload Decode(ReadOnlyMemory<byte> bytes,string decode)=>decode switch
    {"binary"=>new BinaryPayload(bytes),"text"=>new TextPayload(Utf8.GetString(bytes.Span)),"json"=>new JsonPayload(JsonNode.Parse(Utf8.GetString(bytes.Span))),_=>throw new ArgumentException("Invalid decode mode.")};
    public static ReadOnlyMemory<byte> Encode(Payload payload,string encode)=> (encode,payload) switch
    {("binary",BinaryPayload b)=>b.Value,("text",TextPayload t)=>Utf8.GetBytes(t.Value),("json",JsonPayload j)=>Utf8.GetBytes(j.Value?.ToJsonString() ?? "null"),_=>throw new ArgumentException("Payload kind does not match encode mode.")};
    public static FlowMessage Message(MqttDelivery delivery)
    {
        var p=delivery.Publication;
        MqttConfiguration.ValidateTopic(p.Topic,false);MqttConfiguration.ValidateQos(p.Qos);
        foreach(var property in p.UserProperties??[]) {ValidateString(property.Name);ValidateString(property.Value);}
        // Own transport bytes before mailbox acceptance: transport buffers may be reused after acknowledgment.
        return new() {Topic=p.Topic,Payload=new BinaryPayload(p.Payload.ToArray()),Properties=new JsonObject { ["mqtt.topic"]=p.Topic,["mqtt.qos"]=p.Qos,["mqtt.retain"]=p.Retain,["mqtt.duplicate"]=delivery.Duplicate,
            ["mqtt.userProperties"]=new JsonArray((p.UserProperties??[]).Select(u=>(JsonNode?)new JsonObject {["name"]=u.Name,["value"]=u.Value}).ToArray())}};
    }
    /// <summary>MQTT5 user properties retain order/duplicate names; malformed present metadata is never silently ignored.</summary>
    public static IReadOnlyList<MqttUserProperty> UserProperties(FlowMessage message)
    {
        if(!message.Properties.TryGetPropertyValue("mqtt.userProperties",out var metadata))return [];
        if(metadata is not JsonArray array)throw new ArgumentException("MQTT user properties must be an array.");
        return array.Select(entry=>
        {
            if(entry is not JsonObject obj || obj["name"] is not JsonValue nameNode || obj["value"] is not JsonValue valueNode ||
               !nameNode.TryGetValue<string>(out var name) || !valueNode.TryGetValue<string>(out var value))
                throw new ArgumentException("MQTT user properties must contain string names and values.");
            ValidateString(name);ValidateString(value);return new MqttUserProperty(name,value);
        }).ToArray();
    }
    private static void ValidateString(string value)
    {
        if(value.Contains('\0') || Utf8.GetByteCount(value)>65535)throw new ArgumentException("Invalid MQTT UTF-8 user property.");
    }
}
