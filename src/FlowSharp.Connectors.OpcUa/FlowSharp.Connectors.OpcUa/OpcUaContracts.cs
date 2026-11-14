using System.Text.Json.Nodes;
using FlowSharp.Core;
using Opc.Ua;

namespace FlowSharp.Connectors.OpcUa;

/// <summary>Resolved configuration; never log this object or its credentials.</summary>
public sealed class OpcUaSettings
{
    public required string Name { get; init; }
    public required string Endpoint { get; init; }
    public required string PkiRoot { get; init; }
    public string SecurityPolicy { get; init; } = "Basic256Sha256";
    public MessageSecurityMode SecurityMode { get; init; } = MessageSecurityMode.SignAndEncrypt;
    public string Identity { get; init; } = "anonymous";
    public string? Username { get; init; }
    public string? Password { get; init; }
    public string? CertificateFile { get; init; }
    public string? CertificatePassword { get; init; }
    public int TimeoutMs { get; init; } = 5000;
    public int KeepAliveMs { get; init; } = 1000;
    public SourceLocation Source { get; init; } = new("<memory>");
    public override string ToString() => "OPC UA settings (redacted)";
}

public static class OpcUaConfiguration
{
    public static string? Text(JsonObject s, string key) => s[key]?.GetValue<string>();
    public static int Number(JsonObject s, string key, int fallback) => s[key]?.GetValue<int>() ?? fallback;
    public static OpcUaSettings Parse(ConnectionDefinition definition, string pkiRoot)
    {
        try
        {
            var s = definition.Settings;
            string[] fields = ["endpoint", "url", "securityPolicy", "securityMode", "identity", "username", "password", "certificateFile", "certificatePassword", "timeoutMs", "keepAliveMs"];
            if (definition.Type is not ("opcua" or "opc-ua") || s.Any(p => !fields.Contains(p.Key))) throw new ArgumentException();
            var endpoint = Text(s,"endpoint") ?? Text(s,"url") ?? throw new ArgumentException();
            var uri = new Uri(endpoint);
            if (uri.Scheme != "opc.tcp" || !string.IsNullOrEmpty(uri.UserInfo) || !string.IsNullOrEmpty(uri.Query) || !string.IsNullOrEmpty(uri.Fragment)) throw new ArgumentException();
            var policy = Text(s,"securityPolicy") ?? "Basic256Sha256";
            var mode = Text(s,"securityMode") ?? (policy == "None" ? "None" : "SignAndEncrypt");
            if (policy is not ("None" or "Basic256Sha256") || mode is not ("None" or "Sign" or "SignAndEncrypt") || (policy == "None") != (mode == "None")) throw new ArgumentException();
            var identity = Text(s,"identity") ?? "anonymous";
            var username = Text(s,"username"); var password = Text(s,"password");
            var cert = Text(s,"certificateFile"); var certPassword = Text(s,"certificatePassword");
            if (identity is not ("anonymous" or "user" or "certificate") || identity == "user" && (username is null || password is null) || identity != "user" && (username is not null || password is not null) || identity == "certificate" && cert is null || identity != "certificate" && (cert is not null || certPassword is not null)) throw new ArgumentException();
            // Never send user credentials over an unsecured endpoint.
            if (identity != "anonymous" && policy == "None") throw new ArgumentException();
            var root = Path.GetFullPath(pkiRoot);
            if (cert is not null) cert = ConfinedPath(root,cert,true);
            var timeout = Number(s,"timeoutMs",5000); var keepAlive = Number(s,"keepAliveMs",1000);
            if (timeout < 100 || keepAlive < 100) throw new ArgumentException();
            return new() { Name=definition.Name, Endpoint=endpoint, PkiRoot=root, SecurityPolicy=policy,
                SecurityMode=Enum.Parse<MessageSecurityMode>(mode), Identity=identity, Username=username, Password=password,
                CertificateFile=cert, CertificatePassword=certPassword, TimeoutMs=timeout, KeepAliveMs=keepAlive, Source=definition.Source };
        }
        catch (Exception) { throw new FlowDiagnosticException(definition.Source,"OPCUA_CONFIG","Invalid OPC UA settings (details suppressed)."); }
    }
    public static string ConfinedPath(string root, string relative, bool mustExist = false)
    {
        var basis=Path.GetFullPath(root).TrimEnd(Path.DirectorySeparatorChar)+Path.DirectorySeparatorChar;
        var path=Path.GetFullPath(relative,basis);
        if (!path.StartsWith(basis,OperatingSystem.IsWindows()?StringComparison.OrdinalIgnoreCase:StringComparison.Ordinal)) throw new ArgumentException();
        if (mustExist && !File.Exists(path)) throw new ArgumentException();
        for (string? p=path;p is not null;p=Path.GetDirectoryName(p))
            if ((Directory.Exists(p)||File.Exists(p)) && (File.GetAttributes(p)&FileAttributes.ReparsePoint)!=0) throw new ArgumentException();
        return path;
    }
}

public interface IOpcUaTransport : IAsyncDisposable
{
    event Action? ConnectionLost;
    Task ConnectAsync(OpcUaSettings settings, CancellationToken ct);
    Task DisconnectAsync(CancellationToken ct);
    Task<DataValue> ReadAsync(string nodeId, CancellationToken ct);
    Task<StatusCode> WriteAsync(string nodeId, object? value, CancellationToken ct);
    Task<JsonArray> BrowseAsync(string nodeId, CancellationToken ct);
    Task<JsonObject> CallAsync(string objectId, string methodId, object?[] arguments, CancellationToken ct);
    Task<IAsyncDisposable> SubscribeAsync(string nodeId, int intervalMs, Func<DataValue,CancellationToken,ValueTask> callback, CancellationToken ct, int? samplingIntervalMs = null, uint queueSize = 1, bool discardOldest = true);
}
