using FlowSharp.Runtime;

namespace FlowSharp.Connectors.Mqtt;

/// <summary>Gate 2.1 configuration metadata. No transport is created or connected by these schemas.</summary>
public static class MqttSchemas
{
    public static IReadOnlyList<NodeSettingSchema> ConnectionSettings { get; } = Array.AsReadOnly<NodeSettingSchema>([
        new("host", "string", true), new("port", "integer"), new("protocol", "enum:3.1.1|5"),
        new("clientId", "string"), new("username", "string"), new("password", "secret-reference"),
        new("cleanSession", "boolean"), new("sessionExpirySeconds", "uint32"),
        new("keepAlive", "integer"), new("timeoutMs", "integer"), new("tls", "boolean-or-object"), new("will", "object")]);

    public static IReadOnlyList<NodeSettingSchema> TlsSettings { get; } = Array.AsReadOnly<NodeSettingSchema>([
        new("enabled", "boolean"), new("caFile", "pki-relative-file"),
        new("clientCertificateFile", "pki-relative-file"), new("clientCertificatePassword", "secret-reference")]);

    public static IReadOnlyList<NodeSettingSchema> WillSettings { get; } = Array.AsReadOnly<NodeSettingSchema>([
        new("topic", "publish-topic", true), new("payload", "json-or-string"),
        new("encode", "enum:text|binary|json"), new("qos", "enum:0|1|2"), new("retain", "boolean")]);

    public static IReadOnlyList<NodeSchema> Nodes { get; } = Array.AsReadOnly<NodeSchema>([
        new("mqtt-in", Array.AsReadOnly<NodeSettingSchema>([new("connection", "connection:mqtt", true), new("topic", "mqtt-filter", true), new("qos", "enum:0|1|2"), new("decode", "enum:binary|json|text")])),
        new("mqtt-out", Array.AsReadOnly<NodeSettingSchema>([new("connection", "connection:mqtt", true), new("topic", "publish-topic"), new("qos", "enum:0|1|2"), new("retain", "boolean"), new("encode", "enum:binary|json|text")]))]);
}
