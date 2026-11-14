using System.Net;
using FlowSharp.Connectors.Folder;
using FlowSharp.Connectors.Http;
using Microsoft.Extensions.Configuration;

namespace FlowSharp.Web;

// A copy of the console host's ConnectorOptions: the same configuration keys (Http:*, Folder:Roots) mean the same thing in both hosts.
// To be moved into one shared library; see OPENPOINTS.
internal static class ConnectorOptions
{
    public static HttpConnectorOptions Http(IConfiguration config, string root)
    {
        var port = config.GetValue("Http:Port", 1880);
        return new()
        {
            ListenAddress = IPAddress.Parse(config["Http:ListenAddress"] ?? "127.0.0.1"), Port = port,
            MaxBodyBytes = config.GetValue("Http:MaxBodyBytes", 1048576), TimeoutMs = config.GetValue("Http:TimeoutMs", 30000),
            MaxConcurrency = config.GetValue("Http:MaxConcurrency", 64), ApiKey = Secret(config["Http:ApiKey"], root),
            ApiKeyHeader = config["Http:ApiKeyHeader"] ?? "X-Api-Key", CertificateRoot = Path.Combine(root, "pki"),
            CertificateFile = config["Http:CertificateFile"], CertificatePassword = Secret(config["Http:CertificatePassword"], root)
        };
    }

    public static FolderOptions Folder(IConfiguration config)
    {
        var roots = config.GetSection("Folder:Roots").GetChildren().ToDictionary(c => c.Key, c => c.Value ?? throw new InvalidOperationException("Folder root is missing."), StringComparer.Ordinal);
        return new(roots);
    }

    private static string? Secret(string? reference, string root)
    {
        if (reference is null) return null;
        if (reference.StartsWith("${env:", StringComparison.Ordinal) && reference.EndsWith('}'))
            return Environment.GetEnvironmentVariable(reference[6..^1]) ?? throw new InvalidOperationException("Required HTTP environment secret is missing.");
        if (reference.StartsWith("${secret:", StringComparison.Ordinal) && reference.EndsWith('}'))
        {
            var basis = Path.GetFullPath(Path.Combine(root, "secrets")) + Path.DirectorySeparatorChar;
            var name = reference[9..^1];
            if (Path.IsPathRooted(name)) throw new InvalidOperationException("Invalid secret path.");
            var path = Path.GetFullPath(Path.Combine(basis, name));
            if (!path.StartsWith(basis, OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal)) throw new InvalidOperationException("Invalid secret path.");
            for (string? p = path; p is not null; p = Path.GetDirectoryName(p))
                if ((File.GetAttributes(p) & FileAttributes.ReparsePoint) != 0) throw new InvalidOperationException("Invalid secret path.");
            return File.ReadAllText(path);
        }
        throw new InvalidOperationException("HTTP secrets require env or secret references.");
    }
}
