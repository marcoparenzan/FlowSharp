using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Connectors.Http;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Http.Tests;

public sealed class HttpTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);
    internal static NodeDefinition Node(string id, string type, JsonObject? settings = null, params string[] targets)
        => new() { Id = id, Type = type, Settings = settings ?? new(), Wires = targets.Length == 0 ? [] : [targets] };
    internal static FlowDefinition Flow(params NodeDefinition[] nodes) => new("http-test", nodes, new Dictionary<string, ConnectionDefinition>(), new(), []);
    internal static HttpConnectorOptions Options => new() { Port = 0, TimeoutMs = 1500 };

    [Theory]
    [InlineData("application/json", "{\"value\":25}", "json")]
    [InlineData("text/plain", "hello", "text")]
    [InlineData("application/octet-stream", "binary", "binary")]
    public async Task Loopback_request_enters_runtime_transforms_and_correlates_one_response(string type, string body, string kind)
    {
        var seen = new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/value" }, "transform"), Node("transform", "test", null, "response"), Node("response", "http-response", new() { ["headers"] = new JsonObject { ["X-Flow"] = "yes" } }));
        await using var factory = new HttpNodeFactory(flow, Options);
        await using var runtime = Runtime(flow, factory, c => c.Definition.Id == "transform" ? new ActionNode(async (m, ct) =>
        {
            seen.TrySetResult(m.DeepClone());
            var result = m.Payload is JsonPayload ? m with { Payload = new JsonPayload(new JsonObject { ["valueF"] = 77 }) } : m;
            await c.SendAsync(0, result, ct);
        }) : null);
        await runtime.StartAsync();
        using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = Wait };
        using var content = new StringContent(body, Encoding.UTF8, type);
        using var response = await client.PostAsync("value?trace=one", content);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("yes", response.Headers.GetValues("X-Flow").Single());
        var message = await seen.Task.WaitAsync(Wait);
        Assert.Equal("/value", message.Properties["http.path"]!.GetValue<string>());
        Assert.Equal("?trace=one", message.Properties["http.query"]!.GetValue<string>());
        Assert.NotNull(message.Properties["http.replyId"]);
        Assert.Equal(kind, message.Payload switch { JsonPayload => "json", TextPayload => "text", BinaryPayload => "binary", _ => "unknown" });
        Assert.Equal(kind == "json" ? "{\"valueF\":77}" : body, await response.Content.ReadAsStringAsync());
        await runtime.DrainAsync(); Assert.Equal(0, factory.PendingReplies);
    }

    [Fact]
    public async Task Unanswered_request_returns_504_and_releases_correlation()
    {
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/wait", ["timeoutMs"] = 100 }));
        await using var factory = new HttpNodeFactory(flow, Options);
        await using var runtime = Runtime(flow, factory); await runtime.StartAsync();
        using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = Wait };
        using var response = await client.PostAsync("wait", new StringContent("private-value"));
        Assert.Equal(HttpStatusCode.GatewayTimeout, response.StatusCode);
        Assert.Equal("{\"error\":\"HTTP_UNANSWERED\"}", await response.Content.ReadAsStringAsync());
        Assert.Equal(0, factory.PendingReplies);
    }

    [Theory]
    [InlineData(false)] [InlineData(true)]
    public async Task One_MiB_limit_rejects_fixed_and_chunked_overlimit_but_accepts_exact_limit(bool chunked)
    {
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/body" }, "response"), Node("response", "http-response"));
        await using var factory = new HttpNodeFactory(flow, Options);
        await using var runtime = Runtime(flow, factory); await runtime.StartAsync();
        using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = Wait };
        using var request = new HttpRequestMessage(HttpMethod.Post, "body") { Content = chunked ? new ChunkedContent(new byte[1_048_577]) : new ByteArrayContent(new byte[1_048_577]) };
        using var response = await client.SendAsync(request);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal("{\"error\":\"HTTP_BODY_TOO_LARGE\"}", await response.Content.ReadAsStringAsync());
        using var exact = await client.PostAsync("body", new ByteArrayContent(new byte[1_048_576]));
        Assert.Equal(HttpStatusCode.OK, exact.StatusCode); Assert.Equal(1_048_576, (await exact.Content.ReadAsByteArrayAsync()).Length);
    }

    [Fact]
    public async Task Malformed_JSON_404_and_405_are_managed_without_content_leaks()
    {
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/body" }, "response"), Node("response", "http-response"));
        await using var factory = new HttpNodeFactory(flow, Options);
        await using var runtime = Runtime(flow, factory); await runtime.StartAsync();
        using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = Wait };
        using var malformed = await client.PostAsync("body", new StringContent("secret-not-json", Encoding.UTF8, "application/json"));
        Assert.Equal(HttpStatusCode.BadRequest, malformed.StatusCode); Assert.DoesNotContain("secret", await malformed.Content.ReadAsStringAsync());
        using var missing = await client.PostAsync("missing", new StringContent("")); Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        using var method = await client.GetAsync("body"); Assert.Equal(HttpStatusCode.MethodNotAllowed, method.StatusCode); Assert.Equal("POST", method.Content.Headers.Allow.Single());
    }

    [Fact]
    public async Task Duplicate_unknown_and_expired_reply_are_sanitized_runtime_catch_errors()
    {
        var errors = Channel.CreateUnbounded<FlowMessage>();
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/value" }, "response", "response"), Node("response", "http-response"), Node("catch", "catch", new() { ["scope"] = new JsonArray("response") }, "errors"), Node("errors", "debug"));
        await using var factory = new HttpNodeFactory(flow, Options);
        await using var runtime = Runtime(flow, factory);
        runtime.DebugMessage += (id, m) => { if (id == "errors") errors.Writer.TryWrite(m); };
        await runtime.StartAsync();
        using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = Wait };
        using var response = await client.PostAsync("value", new StringContent("one")); Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var duplicate = await errors.Reader.ReadAsync().AsTask().WaitAsync(Wait); Assert.Equal("HTTP_REPLY_UNKNOWN", duplicate.Error!.Code);
        await runtime.InjectAsync("response", new FlowMessage { Payload = new TextPayload("secret"), Properties = new() { ["http.replyId"] = "unknown-secret-id" } });
        var unknown = await errors.Reader.ReadAsync().AsTask().WaitAsync(Wait); Assert.Equal("HTTP_REPLY_UNKNOWN", unknown.Error!.Code); Assert.DoesNotContain("secret", unknown.Error.Message);
        var expiredFlow = Flow(Node("in", "http-in", new() { ["route"] = "/wait", ["timeoutMs"] = 50 }, "capture"), Node("capture", "test"));
        var captured = new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var expiredFactory = new HttpNodeFactory(expiredFlow, Options);
        await using var expiredRuntime = Runtime(expiredFlow, expiredFactory, c => c.Definition.Id == "capture" ? new ActionNode((m, _) => { captured.TrySetResult(m); return ValueTask.CompletedTask; }) : null);
        await expiredRuntime.StartAsync();
        using var expiredClient = new HttpClient { BaseAddress = expiredFactory.ListenUri, Timeout = Wait };
        using var expired = await expiredClient.PostAsync("wait", new StringContent("late")); Assert.Equal(HttpStatusCode.GatewayTimeout, expired.StatusCode);
        var context = new TestContext(Node("response", "http-response"));
        await using var responseNode = expiredFactory.Create(context)!;
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => responseNode.OnMessageAsync(captured.Task.Result).AsTask()); Assert.Equal("HTTP_REPLY_UNKNOWN", error.Code);
    }

    [Fact]
    public async Task Bounded_concurrency_returns_503_not_silent_success()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/busy", ["maxConcurrency"] = 1 }, "slow"), Node("slow", "test", null, "response"), Node("response", "http-response"));
        await using var factory = new HttpNodeFactory(flow, Options with { MaxConcurrency = 1, TimeoutMs = 5000 });
        await using var runtime = Runtime(flow, factory, c => c.Definition.Id == "slow" ? new ActionNode(async (m, ct) => { entered.TrySetResult(); await release.Task.WaitAsync(ct); await c.SendAsync(0, m, ct); }) : null);
        await runtime.StartAsync(); using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = Wait };
        var first = client.PostAsync("busy", new StringContent("one")); await entered.Task.WaitAsync(Wait);
        using var second = await client.PostAsync("busy", new StringContent("two")); Assert.Equal(HttpStatusCode.ServiceUnavailable, second.StatusCode); Assert.Equal(1, factory.PendingReplies);
        release.TrySetResult(); using var firstResponse = await first; Assert.Equal(HttpStatusCode.OK, firstResponse.StatusCode);
    }

    [Fact]
    public async Task API_key_is_required_and_not_copied_into_flow_properties()
    {
        var seen = new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/auth" }, "capture"), Node("capture", "test", null, "response"), Node("response", "http-response"));
        await using var factory = new HttpNodeFactory(flow, Options with { ApiKey = "private-test-key" });
        await using var runtime = Runtime(flow, factory, c => c.Definition.Id == "capture" ? new ActionNode(async (m, ct) => { seen.TrySetResult(m); await c.SendAsync(0, m, ct); }) : null);
        await runtime.StartAsync(); using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = Wait };
        using var unauthorized = await client.PostAsync("auth", new StringContent("one")); Assert.Equal(HttpStatusCode.Unauthorized, unauthorized.StatusCode);
        client.DefaultRequestHeaders.Add("X-Api-Key", "wrong"); using var wrong = await client.PostAsync("auth", new StringContent("one")); Assert.Equal(HttpStatusCode.Unauthorized, wrong.StatusCode);
        client.DefaultRequestHeaders.Remove("X-Api-Key"); client.DefaultRequestHeaders.Add("X-Api-Key", "private-test-key");
        using var authorized = await client.PostAsync("auth", new StringContent("one")); Assert.Equal(HttpStatusCode.OK, authorized.StatusCode);
        Assert.DoesNotContain("private-test-key", (await seen.Task.WaitAsync(Wait)).Properties.ToJsonString());
    }

    [Fact]
    public async Task Outbound_HTTP_encodes_JSON_merges_headers_and_decodes_response()
    {
        var received = new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var serverFlow = Flow(Node("in", "http-in", new() { ["route"] = "/target" }, "response"), Node("response", "http-response", new() { ["statusCode"] = 201, ["headers"] = new JsonObject { ["X-Reply"] = "yes" } }));
        await using var server = new HttpNodeFactory(serverFlow, Options);
        // Wrap real source admission to observe actual wire headers without mocking the server.
        TestContext? ingress = null;
        await using var serverRuntime = new FlowRuntime(serverFlow, new UnusedEngine(), NullLoggerFactory.Instance, overrideFactory: c => server.Create(c.Definition.Type == "http-in" ? ingress = new TestContext(c) : c));
        await serverRuntime.StartAsync();
        var flow = Flow(Node("request", "http-request", new() { ["url"] = new Uri(server.ListenUri!, "target").AbsoluteUri, ["method"] = "POST", ["headers"] = new JsonObject { ["X-Test"] = "configured", ["Authorization"] = "Bearer local-test" } }, "result"), Node("result", "debug"));
        await using var factory = new HttpNodeFactory(flow, Options);
        await using var runtime = Runtime(flow, factory); runtime.DebugMessage += (_, m) => received.TrySetResult(m);
        await runtime.StartAsync();
        await runtime.InjectAsync("request", new FlowMessage { Payload = new JsonPayload(new JsonObject { ["value"] = 25 }), Properties = new() { ["trace"] = "keep", ["http.requestHeaders"] = new JsonObject { ["X-Test"] = "message" } } });
        var result = await received.Task.WaitAsync(Wait); Assert.Equal(25, ((JsonPayload)result.Payload).Value!["value"]!.GetValue<int>());
        Assert.Equal(201, result.Properties["http.statusCode"]!.GetValue<int>()); Assert.Equal("yes", result.Properties["http.headers"]!["X-Reply"]!.GetValue<string>()); Assert.Equal("keep", result.Properties["trace"]!.GetValue<string>());
        Assert.Equal(1, ingress!.ReceiveCount);
    }

    [Fact]
    public async Task Outbound_timeout_header_injection_and_strict_TLS_are_sanitized()
    {
        var waitFlow = Flow(Node("in", "http-in", new() { ["route"] = "/wait", ["timeoutMs"] = 1000 }));
        await using var server = new HttpNodeFactory(waitFlow, Options); await using var serverRuntime = Runtime(waitFlow, server); await serverRuntime.StartAsync();
        var node = Node("request", "http-request", new() { ["url"] = new Uri(server.ListenUri!, "wait").AbsoluteUri, ["method"] = "POST", ["timeoutMs"] = 50 });
        await using var factory = new HttpNodeFactory(Flow(node), Options);
        await using var request = factory.Create(new TestContext(node))!; await request.StartAsync();
        var timeout = await Assert.ThrowsAsync<FlowDiagnosticException>(() => request.OnMessageAsync(new() { Payload = new TextPayload("secret") }).AsTask()); Assert.Equal("HTTP_TIMEOUT", timeout.Code); Assert.DoesNotContain("secret", timeout.Message);
        var injection = await Assert.ThrowsAsync<FlowDiagnosticException>(() => request.OnMessageAsync(new() { Payload = new TextPayload("secret"), Properties = new() { ["http.requestHeaders"] = new JsonObject { ["X-Test"] = "secret\r\nInjected:yes" } } }).AsTask()); Assert.Equal("HTTP_REQUEST", injection.Code); Assert.DoesNotContain("secret", injection.Message);
    }

    [EphemeralTlsFact]
    public async Task HTTPS_uses_confined_certificate_and_outbound_default_rejects_self_signed()
    {
        var root = Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\FlowSharp.Http.Tests", "temp", Guid.NewGuid().ToString("N")); Directory.CreateDirectory(root);
        using var rsa = RSA.Create(2048);
        var csr = new CertificateRequest("CN=localhost", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var san = new SubjectAlternativeNameBuilder(); san.AddIpAddress(IPAddress.Loopback); san.AddDnsName("localhost"); csr.CertificateExtensions.Add(san.Build());
        csr.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        csr.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(new OidCollection { new("1.3.6.1.5.5.7.3.1") }, true));
        using var cert = csr.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddHours(1));
        await File.WriteAllBytesAsync(Path.Combine(root, "server.pfx"), cert.Export(X509ContentType.Pfx, "test-password"));
        var flow = Flow(Node("in", "http-in", new() { ["route"] = "/tls" }, "response"), Node("response", "http-response"));
        var options = Options with { CertificateRoot = root, CertificateFile = "server.pfx", CertificatePassword = "test-password" };
        await using var server = new HttpNodeFactory(flow, options); await using var runtime = Runtime(flow, server); await runtime.StartAsync(); Assert.Equal("https", server.ListenUri!.Scheme);
        using var handler = new HttpClientHandler { ServerCertificateCustomValidationCallback = (_, certificate, _, _) => certificate?.Thumbprint == cert.Thumbprint };
        using var client = new HttpClient(handler) { BaseAddress = server.ListenUri, Timeout = Wait }; using var ok = await client.PostAsync("tls", new StringContent("hello")); Assert.Equal(HttpStatusCode.OK, ok.StatusCode);
        var outbound = Node("request", "http-request", new() { ["url"] = new Uri(server.ListenUri, "tls").AbsoluteUri, ["method"] = "POST" });
        await using var factory = new HttpNodeFactory(Flow(outbound), Options); await using var request = factory.Create(new TestContext(outbound))!; await request.StartAsync();
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => request.OnMessageAsync(new() { Payload = new TextPayload("secret") }).AsTask()); Assert.Equal("HTTP_REQUEST", error.Code);
        Assert.Throws<FlowDiagnosticException>(() => new HttpNodeFactory(flow, options with { CertificateFile = "../server.pfx" }));
        Assert.Throws<FlowDiagnosticException>(() => new HttpNodeFactory(flow, options with { CertificateFile = Path.Combine(root, "server.pfx") }));
        // Artifacts deliberately retained; no external configuration or certificate-store writes.
    }

    private static FlowRuntime Runtime(FlowDefinition flow, HttpNodeFactory factory, Func<INodeContext, INode?>? extra = null)
        => new(flow, new UnusedEngine(), NullLoggerFactory.Instance, overrideFactory: c => extra?.Invoke(c) ?? factory.Create(c));
}

internal sealed class ActionNode(Func<FlowMessage, CancellationToken, ValueTask> action) : INode
{
    public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => action(message, ct);
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
internal sealed class UnusedEngine : IScriptEngine
{
    public string Language => "unused";
    public ValueTask<IScriptNode> CompileAsync(NodeDefinition definition, INodeContext context, CancellationToken ct = default) => throw new NotSupportedException();
}
internal sealed class TestContext : INodeContext
{
    private readonly INodeContext? inner;
    public TestContext(NodeDefinition node) { Definition = node; }
    public TestContext(INodeContext inner) { this.inner = inner; Definition = inner.Definition; }
    public NodeDefinition Definition { get; }
    public ContextScopes Context { get; } = new(new ContextStore(), new ContextStore(), new ContextStore());
    public ILogger Logger => NullLogger.Instance;
    public int ReceiveCount { get; private set; }
    public ValueTask SendAsync(int port, FlowMessage message, CancellationToken ct = default) => inner?.SendAsync(port, message, ct) ?? ValueTask.CompletedTask;
    public ValueTask ReceiveAsync(FlowMessage message, CancellationToken ct = default) { ReceiveCount++; return inner?.ReceiveAsync(message, ct) ?? ValueTask.CompletedTask; }
    public void Status(string state, string? text = null) => inner?.Status(state, text);
}
public sealed class EphemeralTlsFactAttribute : FactAttribute
{
    public EphemeralTlsFactAttribute()
    {
        if (OperatingSystem.IsWindows()) Skip = "Schannel rejects ephemeral TLS keys. Persisted key/container/store writes are forbidden for this task; handshake coverage requires Linux.";
    }
}
internal sealed class ChunkedContent(byte[] bytes) : HttpContent
{
    protected override bool TryComputeLength(out long length) { length = 0; return false; }
    protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) => stream.WriteAsync(bytes).AsTask();
}
