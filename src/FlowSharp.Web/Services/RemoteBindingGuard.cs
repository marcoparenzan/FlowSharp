using System.Net;

namespace FlowSharp.Web;

/// <summary>
/// The development mode can write files and run scripts, so it must not be reachable from the network by accident: unless
/// <c>FlowSharp:AllowRemote</c> is true, startup fails when a configured URL is not a loopback address. Embedded mode has no editor and is
/// meant to be reached from other machines, so it is not restricted (it has no authentication either: use it on a trusted network).
/// </summary>
public static class RemoteBindingGuard
{
    public static void Check(FlowSharpWebOptions options, IEnumerable<string> urls)
    {
        if (options.Mode != WebMode.Development || options.AllowRemote) return;
        foreach (var url in urls)
            if (!IsLoopback(HostOf(url)))
                throw new InvalidOperationException($"Development mode can write files and run scripts, so it only listens on loopback addresses; '{url}' is not one. " +
                    "Use http://localhost:<port>, set FlowSharp:Mode to Embedded for a read-only dashboard, or set FlowSharp:AllowRemote to true if you accept the risk.");
    }

    /// <summary>The URLs the host will listen on: <c>urls</c> (ASPNETCORE_URLS, --urls) and Kestrel endpoint URLs.</summary>
    public static IEnumerable<string> ConfiguredUrls(Microsoft.Extensions.Configuration.IConfiguration configuration)
    {
        var urls = (configuration["urls"] ?? "").Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).ToList();
        foreach (var endpoint in configuration.GetSection("Kestrel:Endpoints").GetChildren())
            if (endpoint["Url"] is { Length: > 0 } url) urls.Add(url);
        return urls;
    }

    internal static string HostOf(string url)
    {
        var start = url.IndexOf("://", StringComparison.Ordinal);
        var rest = start >= 0 ? url[(start + 3)..] : url;
        var end = rest.IndexOfAny([':', '/']);
        if (rest.StartsWith('[')) { var close = rest.IndexOf(']', StringComparison.Ordinal); return close > 0 ? rest[..(close + 1)] : rest; }
        return end >= 0 ? rest[..end] : rest;
    }

    internal static bool IsLoopback(string host)
    {
        if (host.Equals("localhost", StringComparison.OrdinalIgnoreCase)) return true;
        return IPAddress.TryParse(host.Trim('[', ']'), out var ip) && IPAddress.IsLoopback(ip);
    }
}
