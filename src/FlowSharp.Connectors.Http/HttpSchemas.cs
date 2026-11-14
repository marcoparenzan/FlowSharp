using FlowSharp.Runtime;

namespace FlowSharp.Connectors.Http;

/// <summary>Coordinator integration metadata; credentials must be resolved only from env/secret references by the loader.</summary>
public static class HttpSchemas
{
    public static IReadOnlyList<NodeSchema> Nodes { get; } = Array.AsReadOnly<NodeSchema>([
        new("http-in", Array.AsReadOnly<NodeSettingSchema>([new("route", "literal-http-path", true), new("method", "enum:GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS"), new("maxBodyBytes", "positive-integer"), new("timeoutMs", "positive-integer"), new("maxConcurrency", "positive-integer")])),
        new("http-response", Array.AsReadOnly<NodeSettingSchema>([new("statusCode", "integer:200..599"), new("headers", "string-map"), new("contentType", "media-type"), new("encode", "enum:auto|json|text|binary"), new("maxBodyBytes", "positive-integer")])),
        new("http-request", Array.AsReadOnly<NodeSettingSchema>([new("url", "absolute-http-url", true), new("method", "enum:GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS"), new("headers", "string-map"), new("contentType", "media-type"), new("encode", "enum:auto|json|text|binary"), new("decode", "enum:auto|json|text|binary"), new("timeoutMs", "positive-integer"), new("maxBodyBytes", "positive-integer"), new("followRedirects", "boolean"), new("maxRedirects", "positive-integer"), new("tls", "object")]))]);
    public static IReadOnlyList<NodeSettingSchema> TlsSettings { get; } = Array.AsReadOnly<NodeSettingSchema>([
        new("clientCertificateFile", "certificate-root-relative-file"), new("clientCertificatePassword", "secret-reference")]);
    public static IReadOnlyList<NodeSettingSchema> HostOptions { get; } = Array.AsReadOnly<NodeSettingSchema>([
        new("listenAddress", "ip-address"), new("port", "integer:0..65535"), new("maxBodyBytes", "positive-integer"), new("timeoutMs", "positive-integer"), new("maxConcurrency", "positive-integer"),
        new("apiKey", "secret-reference"), new("apiKeyHeader", "header-name"), new("certificateRoot", "config-directory"), new("certificateFile", "certificate-root-relative-file"), new("certificatePassword", "secret-reference")]);
}
