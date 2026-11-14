using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Connectors.Http;

/// <summary>Host-level ingress options. Port zero supports isolated tests; the default never shares the editor listener.</summary>
public sealed record HttpConnectorOptions
{
    public IPAddress ListenAddress { get; init; } = IPAddress.Loopback;
    public int Port { get; init; } = 1880;
    public int MaxBodyBytes { get; init; } = 1_048_576;
    public int TimeoutMs { get; init; } = 30_000;
    public int MaxConcurrency { get; init; } = 64;
    public string? ApiKey { get; init; }
    public string ApiKeyHeader { get; init; } = "X-Api-Key";
    /// <summary>Optional host-managed certificate (e.g. Windows persisted key). Caller retains ownership; no store/key writes by this connector.</summary>
    public X509Certificate2? ServerCertificate { get; init; }
    public string? CertificateRoot { get; init; }
    public string? CertificateFile { get; init; }
    public string? CertificatePassword { get; init; }
}

internal static class HttpConfiguration
{
    internal static string? Text(JsonObject s, string key) => s[key]?.GetValue<string>();
    internal static int Number(JsonObject s, string key, int fallback) => s[key]?.GetValue<int>() ?? fallback;
    internal static bool Bool(JsonObject s, string key, bool fallback) => s[key]?.GetValue<bool>() ?? fallback;
    internal static int Positive(JsonObject s, string key, int fallback)
    {
        var value = Number(s, key, fallback);
        if (value < 1) throw new ArgumentException();
        return value;
    }
    internal static void Allowed(JsonObject s, params string[] fields)
    {
        if (s.Any(p => !fields.Contains(p.Key) && p.Key is not ("name" or "label" or "description"))) throw new ArgumentException();
    }
    internal static string Method(JsonObject s, string fallback)
    {
        var method = Text(s, "method") ?? fallback;
        if (method is not ("GET" or "POST" or "PUT" or "PATCH" or "DELETE" or "HEAD" or "OPTIONS")) throw new ArgumentException();
        return method;
    }
    internal static Uri Url(JsonObject s)
    {
        var uri = new Uri(Text(s, "url") ?? throw new ArgumentException(), UriKind.Absolute);
        if (uri.Scheme is not ("http" or "https") || uri.UserInfo.Length != 0 || uri.Fragment.Length != 0) throw new ArgumentException();
        return uri;
    }
    internal static string FilePath(string? root, string relative)
    {
        if (root is null || Path.IsPathRooted(relative)) throw new ArgumentException();
        var fullRoot = Path.GetFullPath(root).TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;
        var path = Path.GetFullPath(Path.Combine(fullRoot, relative));
        if (!path.StartsWith(fullRoot, OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal)) throw new ArgumentException();
        for (string? p = path; p is not null; p = Path.GetDirectoryName(p))
            if ((File.GetAttributes(p) & FileAttributes.ReparsePoint) != 0) throw new ArgumentException();
        return path;
    }
    internal static X509Certificate2 Certificate(string? root, string file, string? password)
    {
        var path = FilePath(root, file);
        // Schannel requires a persisted private-key container. Do not silently write outside config/artifacts.
        if (OperatingSystem.IsWindows()) throw new PlatformNotSupportedException("Windows TLS file import requires separately managed persisted keys.");
        var certificate = X509CertificateLoader.LoadPkcs12FromFile(path, password, X509KeyStorageFlags.EphemeralKeySet);
        if (certificate.HasPrivateKey) return certificate;
        certificate.Dispose(); throw new ArgumentException();
    }
    internal static FlowDiagnosticException Error(NodeDefinition node, string code)
        => new(node.Source, code, "HTTP operation failed (details suppressed).");
}
