using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace FlowSharp.Connectors.Http;

/// <summary>Reuse one factory per runtime. Pass Create to FlowRuntime.overrideFactory; dispose the runtime before the factory.</summary>
public sealed class HttpNodeFactory : IAsyncDisposable
{
    private readonly HttpConnectorOptions options;
    private readonly Dictionary<string, NodeDefinition> inputs;
    private readonly ConcurrentDictionary<string, InputNode> routes = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, TaskCompletionSource<HttpReply>> replies = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim lifecycle = new(1, 1);
    private readonly SemaphoreSlim admission;
    private readonly CancellationTokenSource stop = new();
    private WebApplication? app;
    private X509Certificate2? certificate;
    private bool disposed;
    public Uri? ListenUri { get; private set; }
    public int PendingReplies => replies.Count;

    public HttpNodeFactory(FlowDefinition flow, HttpConnectorOptions? options = null)
    {
        this.options = options ?? new();
        try
        {
            if (this.options.Port is < 0 or > 65535 || this.options.MaxConcurrency < 1 || this.options.MaxBodyBytes < 1 || this.options.TimeoutMs < 1 || string.IsNullOrEmpty(this.options.ApiKeyHeader)) throw new ArgumentException();
            _ = HttpCodec.Headers(new JsonObject { [this.options.ApiKeyHeader] = "check" });
            if (this.options.ApiKey is { Length: 0 }) throw new ArgumentException();
            if (this.options.ServerCertificate is {} suppliedCertificate)
            {
                if (this.options.CertificateFile is not null || !suppliedCertificate.HasPrivateKey) throw new ArgumentException();
                certificate = new X509Certificate2(suppliedCertificate);
            }
            else if (this.options.CertificateFile is {} file) certificate = HttpConfiguration.Certificate(this.options.CertificateRoot, file, this.options.CertificatePassword);
            inputs = flow.Nodes.Where(n => n.Type == "http-in").ToDictionary(n => n.Id, StringComparer.Ordinal);
            var unique = new HashSet<string>(StringComparer.Ordinal);
            foreach (var node in flow.Nodes.Where(n => n.Type is "http-in" or "http-request" or "http-response"))
            {
                Validate(node);
                if (node.Type == "http-in" && !unique.Add(HttpConfiguration.Method(node.Settings, "POST") + " " + HttpConfiguration.Text(node.Settings, "route"))) throw new ArgumentException();
            }
            admission = new(this.options.MaxConcurrency, this.options.MaxConcurrency);
        }
        catch (Exception)
        {
            certificate?.Dispose();
            throw new FlowDiagnosticException(new SourceLocation("<http>"), "HTTP_CONFIG", "Invalid HTTP configuration (details suppressed).");
        }
    }
    private void Validate(NodeDefinition node)
    {
        var s = node.Settings;
        _ = HttpConfiguration.Positive(s, "maxBodyBytes", options.MaxBodyBytes);
        _ = HttpConfiguration.Positive(s, "timeoutMs", options.TimeoutMs);
        _ = HttpConfiguration.Positive(s, "maxConcurrency", options.MaxConcurrency);
        switch (node.Type)
        {
            case "http-in":
                HttpConfiguration.Allowed(s, "route", "method", "maxBodyBytes", "timeoutMs", "maxConcurrency");
                var route = HttpConfiguration.Text(s, "route") ?? throw new ArgumentException();
                // Literal routes only; runtime route templates can ambiguously overlap and are deliberately unsupported.
                if (!route.StartsWith('/') || route.Contains('?') || route.Contains('#') || route.Contains('{') || route.Contains('}') || route.Contains('*')) throw new ArgumentException();
                _ = HttpConfiguration.Method(s, "POST");
                break;
            case "http-response":
                HttpConfiguration.Allowed(s, "statusCode", "headers", "contentType", "encode", "maxBodyBytes");
                _ = HttpCodec.Headers(s["headers"]);
                if (HttpConfiguration.Number(s, "statusCode", 200) is < 200 or > 599) throw new ArgumentException();
                break;
            case "http-request":
                HttpConfiguration.Allowed(s, "url", "method", "headers", "contentType", "encode", "decode", "timeoutMs", "maxBodyBytes", "followRedirects", "maxRedirects", "tls");
                _ = HttpConfiguration.Url(s); _ = HttpConfiguration.Method(s, "GET"); _ = HttpCodec.Headers(s["headers"]);
                _ = HttpConfiguration.Bool(s, "followRedirects", false);
                _ = HttpConfiguration.Positive(s, "maxRedirects", 10);
                if (s["tls"] is {} tlsNode)
                {
                    var tls = tlsNode.AsObject();
                    HttpConfiguration.Allowed(tls, "clientCertificateFile", "clientCertificatePassword");
                    if (HttpConfiguration.Text(tls, "clientCertificateFile") is {} clientFile)
                        _ = HttpConfiguration.FilePath(options.CertificateRoot, clientFile);
                }
                break;
        }
        foreach (var field in new[] { "encode", "decode" })
            if (HttpConfiguration.Text(s, field) is {} mode && mode is not ("auto" or "json" or "text" or "binary")) throw new ArgumentException();
        if (HttpConfiguration.Text(s, "contentType") is {} contentType) _ = MediaTypeHeaderValue.Parse(contentType);
    }
    public INode? Create(INodeContext context)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (context.Definition.Type is not ("http-in" or "http-response" or "http-request")) return null;
        try
        {
            Validate(context.Definition);
            if (context.Definition.Type == "http-in")
            {
                if (!inputs.ContainsKey(context.Definition.Id)) throw new ArgumentException();
                var input = new InputNode(this, context);
                if (!routes.TryAdd(context.Definition.Id, input)) throw new ArgumentException();
                return input;
            }
            return new OutputNode(this, context);
        }
        catch (Exception) { throw HttpConfiguration.Error(context.Definition, "HTTP_NODE_CONFIG"); }
    }
    private async Task StartAsync(CancellationToken ct)
    {
        await lifecycle.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            if (app is not null) return;
            var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { Args = [], ApplicationName = typeof(HttpNodeFactory).Assembly.FullName });
            // No content, header, query, URL or exception-detail logging from embedded hosting.
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(k =>
            {
                k.AddServerHeader = false;
                k.Limits.MaxRequestBodySize = null; // We enforce each route's bounded streaming limit, including chunked bodies.
                k.Listen(options.ListenAddress, options.Port, endpoint => { if (certificate is not null) endpoint.UseHttps(certificate); });
            });
            var created = builder.Build();
            created.Run(HandleAsync);
            try
            {
                await created.StartAsync(ct);
                ListenUri = new Uri(created.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single());
                app = created;
            }
            catch (Exception)
            {
                await created.DisposeAsync();
                throw new FlowDiagnosticException(new SourceLocation("<http>"), "HTTP_START", "HTTP listener startup failed (details suppressed).");
            }
        }
        finally { lifecycle.Release(); }
    }
    private async Task HandleAsync(HttpContext http)
    {
        var path = http.Request.Path.Value;
        var candidates = inputs.Values.Where(n => HttpConfiguration.Text(n.Settings, "route") == path).ToArray();
        if (candidates.Length == 0) { await Failure(http, 404, "HTTP_NOT_FOUND"); return; }
        var definition = candidates.FirstOrDefault(n => HttpConfiguration.Method(n.Settings, "POST") == http.Request.Method);
        if (definition is null)
        {
            http.Response.Headers.Allow = string.Join(", ", candidates.Select(n => HttpConfiguration.Method(n.Settings, "POST")));
            await Failure(http, 405, "HTTP_METHOD_NOT_ALLOWED"); return;
        }
        if (options.ApiKey is {} key)
        {
            var supplied = http.Request.Headers[options.ApiKeyHeader];
            if (supplied.Count != 1 || !CryptographicOperations.FixedTimeEquals(SHA256.HashData(Encoding.UTF8.GetBytes(key)), SHA256.HashData(Encoding.UTF8.GetBytes(supplied.ToString()))))
            { await Failure(http, 401, "HTTP_UNAUTHORIZED"); return; }
        }
        if (!routes.TryGetValue(definition.Id, out var input) || !input.Active || !admission.Wait(0)) { await Failure(http, 503, "HTTP_BUSY"); return; }
        if (!input.Admission.Wait(0)) { admission.Release(); await Failure(http, 503, "HTTP_BUSY"); return; }
        var replyId = Guid.NewGuid().ToString("N");
        var reply = new TaskCompletionSource<HttpReply>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(http.RequestAborted, stop.Token, input.Stop.Token);
        deadline.CancelAfter(HttpConfiguration.Positive(definition.Settings, "timeoutMs", options.TimeoutMs));
        try
        {
            var limit = HttpConfiguration.Positive(definition.Settings, "maxBodyBytes", options.MaxBodyBytes);
            if (http.Request.ContentLength > limit) throw new HttpCodec.BodyLimitException();
            var bytes = await HttpCodec.ReadAsync(http.Request.Body, limit, deadline.Token);
            var payload = bytes.Length == 0 ? new BinaryPayload(bytes, http.Request.ContentType) : HttpCodec.Decode(bytes, http.Request.ContentType);
            replies[replyId] = reply;
            var message = new FlowMessage
            {
                Payload = payload,
                Properties = new JsonObject { ["http.replyId"] = replyId, ["http.method"] = http.Request.Method, ["http.path"] = path, ["http.query"] = http.Request.QueryString.Value, ["http.contentType"] = http.Request.ContentType }
            };
            // Source mailbox injection respects Block/DropOldest. Dropped or unanswered work times out, never acknowledges success.
            await input.Context.ReceiveAsync(message, deadline.Token);
            var response = await reply.Task.WaitAsync(deadline.Token);
            http.Response.StatusCode = response.Status;
            http.Response.ContentType = response.ContentType;
            foreach (var pair in response.Headers) http.Response.Headers[pair.Key] = pair.Value;
            http.Response.ContentLength = response.Body.Length;
            await http.Response.Body.WriteAsync(response.Body, deadline.Token);
        }
        catch (HttpCodec.BodyLimitException) { await Failure(http, 413, "HTTP_BODY_TOO_LARGE"); }
        catch (OperationCanceledException)
        {
            if (!http.RequestAborted.IsCancellationRequested)
                await Failure(http, stop.IsCancellationRequested || input.Stop.IsCancellationRequested ? 503 : 504, "HTTP_UNANSWERED");
        }
        catch (Exception) { await Failure(http, 400, "HTTP_INVALID_REQUEST"); }
        finally { replies.TryRemove(replyId, out _); input.Admission.Release(); admission.Release(); }
    }
    private static async Task Failure(HttpContext http, int status, string code)
    {
        if (http.Response.HasStarted || http.RequestAborted.IsCancellationRequested) return;
        http.Response.StatusCode = status; http.Response.ContentType = "application/json";
        try { await http.Response.WriteAsync("{\"error\":\"" + code + "\"}", http.RequestAborted); }
        catch (OperationCanceledException) { }
    }
    private void Respond(INodeContext context, FlowMessage message)
    {
        try
        {
            var s = context.Definition.Settings;
            var id = message.Properties["http.replyId"]?.GetValue<string>() ?? throw new ArgumentException();
            var status = message.Properties["http.statusCode"]?.GetValue<int>() ?? HttpConfiguration.Number(s, "statusCode", 200);
            if (status is < 200 or > 599) throw new ArgumentException();
            var (bytes, type) = HttpCodec.Encode(message.Payload, HttpConfiguration.Text(s, "encode") ?? "auto", HttpConfiguration.Text(s, "contentType"));
            if (bytes.Length > HttpConfiguration.Positive(s, "maxBodyBytes", options.MaxBodyBytes)) throw new ArgumentException();
            var headers = HttpCodec.Headers(s["headers"]);
            foreach (var pair in HttpCodec.Headers(message.Properties["http.headers"])) headers[pair.Key] = pair.Value;
            // Atomic ownership transfer: duplicate/expired/unknown correlations never emit a second response.
            if (!replies.TryRemove(id, out var reply)) throw HttpConfiguration.Error(context.Definition, "HTTP_REPLY_UNKNOWN");
            reply.TrySetResult(new(status, bytes, type, headers));
        }
        catch (FlowDiagnosticException) { throw; }
        catch (Exception) { throw HttpConfiguration.Error(context.Definition, "HTTP_RESPONSE"); }
    }
    public async ValueTask DisposeAsync()
    {
        await lifecycle.WaitAsync();
        try
        {
            if (disposed) return;
            disposed = true; await stop.CancelAsync();
            if (app is not null) { await app.StopAsync(); await app.DisposeAsync(); app = null; }
            replies.Clear(); certificate?.Dispose();
        }
        finally { lifecycle.Release(); }
    }
    private sealed class InputNode(HttpNodeFactory factory, INodeContext context) : INode
    {
        public INodeContext Context { get; } = context;
        public SemaphoreSlim Admission { get; } = new(HttpConfiguration.Positive(context.Definition.Settings, "maxConcurrency", factory.options.MaxConcurrency));
        public CancellationTokenSource Stop { get; } = new();
        public bool Active { get; private set; }
        public bool IsSource => true;
        public async ValueTask StartAsync(CancellationToken ct = default) { Active = true; try { await factory.StartAsync(ct); Context.Status("connected", "HTTP_READY"); } catch { Active = false; throw; } }
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => Context.SendAsync(0, message, ct);
        public async ValueTask DisposeAsync() { Active = false; await Stop.CancelAsync(); }
    }
    private sealed class OutputNode : INode
    {
        private readonly HttpNodeFactory factory;
        private readonly INodeContext context;
        private HttpClient? client;
        private X509Certificate2? clientCertificate;
        private readonly CancellationTokenSource stop = new();
        private bool disposed;
        public OutputNode(HttpNodeFactory factory, INodeContext context) { this.factory = factory; this.context = context; }
        public ValueTask StartAsync(CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested(); ObjectDisposedException.ThrowIf(disposed, this);
            try
            {
                if (context.Definition.Type == "http-request" && client is null)
                {
                    var s = context.Definition.Settings;
                    var handler = new HttpClientHandler { AllowAutoRedirect = HttpConfiguration.Bool(s, "followRedirects", false), MaxAutomaticRedirections = HttpConfiguration.Positive(s, "maxRedirects", 10), UseCookies = false };
                    try
                    {
                        if (s["tls"] is JsonObject tls && HttpConfiguration.Text(tls, "clientCertificateFile") is {} file)
                        {
                            clientCertificate = HttpConfiguration.Certificate(factory.options.CertificateRoot, file, HttpConfiguration.Text(tls, "clientCertificatePassword"));
                            handler.ClientCertificates.Add(clientCertificate);
                        }
                        // Never install an accept-all callback: platform hostname/chain/revocation policy remains authoritative.
                        handler.CheckCertificateRevocationList = true;
                        client = new HttpClient(handler) { Timeout = Timeout.InfiniteTimeSpan };
                    }
                    catch { handler.Dispose(); throw; }
                }
                context.Status("connected", "HTTP_READY");
                return ValueTask.CompletedTask;
            }
            catch (Exception) { throw HttpConfiguration.Error(context.Definition, "HTTP_START"); }
        }
        public async ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            if (context.Definition.Type == "http-response") { factory.Respond(context, message); return; }
            var s = context.Definition.Settings;
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct, stop.Token);
            deadline.CancelAfter(HttpConfiguration.Positive(s, "timeoutMs", factory.options.TimeoutMs));
            try
            {
                using var request = new HttpRequestMessage(new HttpMethod(HttpConfiguration.Method(s, "GET")), HttpConfiguration.Url(s));
                var (bytes, type) = HttpCodec.Encode(message.Payload, HttpConfiguration.Text(s, "encode") ?? "auto", HttpConfiguration.Text(s, "contentType"));
                if (bytes.Length > HttpConfiguration.Positive(s, "maxBodyBytes", factory.options.MaxBodyBytes)) throw new ArgumentException();
                if (request.Method != HttpMethod.Get && request.Method != HttpMethod.Head) { request.Content = new ByteArrayContent(bytes); request.Content.Headers.ContentType = MediaTypeHeaderValue.Parse(type); }
                var headers = HttpCodec.Headers(s["headers"]);
                foreach (var pair in HttpCodec.Headers(message.Properties["http.requestHeaders"])) headers[pair.Key] = pair.Value;
                foreach (var pair in headers)
                {
                    if (!request.Headers.TryAddWithoutValidation(pair.Key, pair.Value) && (request.Content is null || !request.Content.Headers.TryAddWithoutValidation(pair.Key, pair.Value))) throw new ArgumentException();
                }
                using var response = await (client ?? throw new InvalidOperationException()).SendAsync(request, HttpCompletionOption.ResponseHeadersRead, deadline.Token);
                var limit = HttpConfiguration.Positive(s, "maxBodyBytes", factory.options.MaxBodyBytes);
                if (response.Content.Headers.ContentLength > limit) throw new HttpCodec.BodyLimitException();
                await using var stream = await response.Content.ReadAsStreamAsync(deadline.Token);
                var body = await HttpCodec.ReadAsync(stream, limit, deadline.Token);
                var properties = (JsonObject)message.Properties.DeepClone();
                properties["http.statusCode"] = (int)response.StatusCode;
                var responseHeaders = new JsonObject();
                foreach (var header in response.Headers.Concat(response.Content.Headers))
                    if (header.Key.ToLowerInvariant() is not ("content-length" or "transfer-encoding" or "connection" or "upgrade" or "keep-alive" or "trailer" or "te" or "proxy-authenticate")) responseHeaders[header.Key] = string.Join(", ", header.Value);
                properties["http.headers"] = responseHeaders;
                var payload = body.Length == 0 ? new BinaryPayload(body, response.Content.Headers.ContentType?.ToString()) : HttpCodec.Decode(body, response.Content.Headers.ContentType?.ToString(), HttpConfiguration.Text(s, "decode") ?? "auto");
                await context.SendAsync(0, message with { Payload = payload, Properties = properties }, deadline.Token);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested || stop.IsCancellationRequested) { throw; }
            catch (OperationCanceledException) { throw HttpConfiguration.Error(context.Definition, "HTTP_TIMEOUT"); }
            catch (Exception) { throw HttpConfiguration.Error(context.Definition, "HTTP_REQUEST"); }
        }
        public async ValueTask DisposeAsync() { if (disposed) return; disposed = true; await stop.CancelAsync(); client?.Dispose(); clientCertificate?.Dispose(); }
    }
}
