using System.Net.Http.Headers;
using System.Text;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Connectors.Http;

internal sealed record HttpReply(int Status, byte[] Body, string ContentType, Dictionary<string, string> Headers);
internal static class HttpCodec
{
    internal static Payload Decode(byte[] bytes, string? contentType, string mode = "auto")
    {
        var media = contentType?.Split(';')[0].Trim();
        if (mode == "auto") mode = string.Equals(media, "application/json", StringComparison.OrdinalIgnoreCase) || media?.EndsWith("+json", StringComparison.OrdinalIgnoreCase) == true ? "json" : media?.StartsWith("text/", StringComparison.OrdinalIgnoreCase) == true ? "text" : "binary";
        return mode switch
        {
            "json" => new JsonPayload(JsonNode.Parse(bytes)),
            "text" => new TextPayload(new UTF8Encoding(false, true).GetString(bytes)),
            "binary" => new BinaryPayload(bytes, contentType),
            _ => throw new ArgumentException()
        };
    }
    internal static (byte[] Bytes, string ContentType) Encode(Payload payload, string mode = "auto", string? contentType = null)
    {
        var result = payload switch
        {
            JsonPayload j when mode is "auto" or "json" => (Encoding.UTF8.GetBytes(j.Value?.ToJsonString() ?? "null"), "application/json"),
            TextPayload t when mode is "auto" or "text" => (Encoding.UTF8.GetBytes(t.Value), "text/plain; charset=utf-8"),
            BinaryPayload b when mode is "auto" or "binary" => (b.Value.ToArray(), b.ContentType ?? "application/octet-stream"),
            _ => throw new ArgumentException()
        };
        var type = contentType ?? result.Item2;
        _ = MediaTypeHeaderValue.Parse(type);
        return (result.Item1, type);
    }
    internal static Dictionary<string, string> Headers(JsonNode? node)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (node is null) return result;
        foreach (var pair in node.AsObject())
        {
            var name = pair.Key; var value = pair.Value?.GetValue<string>() ?? throw new ArgumentException();
            if (name.Length == 0 || name.Any(c => !char.IsAsciiLetterOrDigit(c) && !"!#$%&'*+-.^_`|~".Contains(c)) || value.Any(c => c < ' ' && c != '\t' || c == '\u007f')) throw new ArgumentException();
            // Framing and hop-by-hop headers belong to the transport, never user settings/messages.
            if (name.ToLowerInvariant() is "host" or "content-length" or "transfer-encoding" or "connection" or "upgrade" or "keep-alive" or "trailer" or "te" or "proxy-authorization" or "proxy-authenticate") throw new ArgumentException();
            result[name] = value;
        }
        return result;
    }
    internal static async Task<byte[]> ReadAsync(Stream stream, int limit, CancellationToken ct)
    {
        using var output = new MemoryStream();
        var buffer = new byte[Math.Min(limit, 8192)];
        while (true)
        {
            var count = await stream.ReadAsync(buffer, ct);
            if (count == 0) return output.ToArray();
            if (output.Length + count > limit) throw new BodyLimitException();
            output.Write(buffer, 0, count);
        }
    }
    internal sealed class BodyLimitException : Exception;
}
