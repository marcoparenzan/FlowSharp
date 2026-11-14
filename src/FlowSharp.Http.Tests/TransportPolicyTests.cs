using System.Net;
using System.Text.Json.Nodes;
using FlowSharp.Connectors.Http;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Http.Tests;

public sealed class TransportPolicyTests
{
    [Theory][InlineData(false)][InlineData(true)]
    public async Task Real_wire_headers_body_and_redirect_policy(bool followRedirects)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { Args = [] });
        builder.Logging.ClearProviders(); builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0));
        await using var server = builder.Build();
        server.Run(async http =>
        {
            if (http.Request.Path == "/redirect")
            {
                Assert.Equal("Bearer local-test", http.Request.Headers.Authorization.ToString());
                Assert.Equal("message", http.Request.Headers["X-Test"].ToString());
                http.Response.StatusCode = 307; http.Response.Headers.Location = "/target"; return;
            }
            Assert.Equal("message", http.Request.Headers["X-Test"].ToString());
            Assert.Empty(http.Request.Headers.Authorization.ToString()); // HttpClient strips credentials on redirects.
            Assert.StartsWith("application/json", http.Request.ContentType!);
            var body = await JsonNode.ParseAsync(http.Request.Body); Assert.Equal(25, body!["value"]!.GetValue<int>());
            entered.TrySetResult(); http.Response.StatusCode = 201; http.Response.ContentType = "application/json"; http.Response.Headers["X-Reply"] = "yes";
            await http.Response.WriteAsync("{\"result\":77}");
        });
        await server.StartAsync();
        var address = server.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
        var definition = HttpTests.Node("request", "http-request", new() { ["url"] = address + "/redirect", ["method"] = "POST", ["followRedirects"] = followRedirects, ["headers"] = new JsonObject { ["X-Test"] = "configured", ["Authorization"] = "Bearer local-test" } }, "result");
        var flow = HttpTests.Flow(definition, HttpTests.Node("result", "debug"));
        var result = new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var factory = new HttpNodeFactory(flow, HttpTests.Options);
        await using var runtime = new FlowRuntime(flow, new UnusedEngine(), NullLoggerFactory.Instance, overrideFactory: factory.Create);
        runtime.DebugMessage += (_, m) => result.TrySetResult(m); await runtime.StartAsync();
        await runtime.InjectAsync("request", new() { Payload = new JsonPayload(new JsonObject { ["value"] = 25 }), Properties = new() { ["http.requestHeaders"] = new JsonObject { ["X-Test"] = "message" } } });
        var message = await result.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(followRedirects ? 201 : 307, message.Properties["http.statusCode"]!.GetValue<int>());
        if (followRedirects)
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10)); Assert.Equal(77, ((JsonPayload)message.Payload).Value!["result"]!.GetValue<int>());
            Assert.Equal("yes", message.Properties["http.headers"]!["X-Reply"]!.GetValue<string>());
        }
        else Assert.False(entered.Task.IsCompleted);
    }

    [Fact]
    public async Task Outbound_response_body_limit_is_enforced_for_streaming_content()
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { Args = [] });
        builder.Logging.ClearProviders(); builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0));
        await using var server = builder.Build(); server.Run(async http => { await http.Response.Body.WriteAsync(new byte[129]); }); await server.StartAsync();
        var url = server.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
        var node = HttpTests.Node("request", "http-request", new() { ["url"] = url, ["maxBodyBytes"] = 128 });
        await using var factory = new HttpNodeFactory(HttpTests.Flow(node), HttpTests.Options);
        await using var request = factory.Create(new TestContext(node))!; await request.StartAsync();
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => request.OnMessageAsync(new() { Payload = new TextPayload("") }).AsTask()); Assert.Equal("HTTP_REQUEST", error.Code);
    }

    [Theory][InlineData(MailboxPolicy.Block)][InlineData(MailboxPolicy.DropOldest)]
    public async Task Real_source_mailbox_policy_never_silently_acknowledges_unanswered_work(MailboxPolicy policy)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var input = HttpTests.Node("in", "http-in", new() { ["route"] = "/pressure", ["timeoutMs"] = 400 }, "slow") with { MailboxCapacity = 1, MailboxPolicy = policy };
        var slow = HttpTests.Node("slow", "test") with { MailboxCapacity = 1 };
        var flow = HttpTests.Flow(input, slow);
        await using var factory = new HttpNodeFactory(flow, HttpTests.Options);
        await using var runtime = new FlowRuntime(flow, new UnusedEngine(), NullLoggerFactory.Instance, overrideFactory: c => c.Definition.Id == "slow" ? new ActionNode(async (_, ct) => { entered.TrySetResult(); await release.Task.WaitAsync(ct); }) : factory.Create(c));
        await runtime.StartAsync(); using var client = new HttpClient { BaseAddress = factory.ListenUri, Timeout = TimeSpan.FromSeconds(10) };
        var first = client.PostAsync("pressure", new StringContent("first")); await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var waiting = Enumerable.Range(0, 8).Select(i => client.PostAsync("pressure", new StringContent(i.ToString(System.Globalization.CultureInfo.InvariantCulture)))).Append(first).ToArray();
        var responses = await Task.WhenAll(waiting);
        foreach (var response in responses) { using (response) Assert.Equal(HttpStatusCode.GatewayTimeout, response.StatusCode); }
        Assert.Equal(0, factory.PendingReplies);
        if (policy == MailboxPolicy.DropOldest) Assert.True(runtime.DroppedCount > 0); else Assert.Equal(0, runtime.DroppedCount);
        release.TrySetResult(); await runtime.DrainAsync().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Theory]
    [InlineData("../outside.pfx")][InlineData("D:\\outside.pfx")]
    public void Certificate_paths_are_confined_before_transport_or_key_access(string relative)
    {
        var root = Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\FlowSharp.Http.Tests", "temp", Guid.NewGuid().ToString("N")); Directory.CreateDirectory(root);
        var error = Assert.Throws<FlowDiagnosticException>(() => new HttpNodeFactory(HttpTests.Flow(), HttpTests.Options with { CertificateRoot = root, CertificateFile = relative, CertificatePassword = "secret" }));
        Assert.Equal("HTTP_CONFIG", error.Code); Assert.DoesNotContain("secret", error.Message); Assert.DoesNotContain(relative, error.Message);
    }

    [Fact]
    public async Task Invalid_and_insecure_configuration_is_rejected_and_unrelated_nodes_are_ignored()
    {
        foreach (var settings in new[] { new JsonObject { ["url"] = "http://user:secret@localhost/" }, new JsonObject { ["url"] = "file:///secret" }, new JsonObject { ["url"] = "http://localhost/", ["tls"] = new JsonObject { ["allowInvalidCertificates"] = true } }, new JsonObject { ["url"] = "http://localhost/", ["headers"] = new JsonObject { ["Content-Length"] = "4" } } })
            Assert.Throws<FlowDiagnosticException>(() => new HttpNodeFactory(HttpTests.Flow(HttpTests.Node("request", "http-request", settings)), HttpTests.Options));
        Assert.Throws<FlowDiagnosticException>(() => new HttpNodeFactory(HttpTests.Flow(HttpTests.Node("in", "http-in", new() { ["route"] = "/{ambiguous}" })), HttpTests.Options));
        Assert.Throws<FlowDiagnosticException>(() => new HttpNodeFactory(HttpTests.Flow(HttpTests.Node("a", "http-in", new() { ["route"] = "/same" }), HttpTests.Node("b", "http-in", new() { ["route"] = "/same" })), HttpTests.Options));
        await using var factory = new HttpNodeFactory(HttpTests.Flow(), HttpTests.Options); Assert.Null(factory.Create(new TestContext(HttpTests.Node("debug", "debug"))));
    }
}
