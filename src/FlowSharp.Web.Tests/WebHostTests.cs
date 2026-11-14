using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;

namespace FlowSharp.Web.Tests;

internal sealed class WebFactory(Dictionary<string, string?> settings) : WebApplicationFactory<Program>
{
    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseContentRoot(TestConfig.WebProjectDirectory);
        foreach (var (key, value) in settings) builder.UseSetting(key, value);
    }
}

/// <summary>The whole application in memory: real configuration binding, real services, real pages (the pages' first, server-rendered HTML; no browser).</summary>
public sealed class WebHostTests
{
    private static WebFactory Factory(TestConfig config, WebMode mode, string? project = null, bool? allowControl = null, bool? autoStart = null)
    {
        var settings = new Dictionary<string, string?> { ["FlowSharp:Mode"] = mode.ToString(), ["FlowSharp:ConfigRoot"] = config.Root };
        if (project is not null) settings["FlowSharp:Project"] = project;
        if (allowControl is { } c) settings["FlowSharp:AllowControl"] = c.ToString();
        if (autoStart is { } a) settings["FlowSharp:AutoStart"] = a.ToString();
        return new WebFactory(settings);
    }

    private static async Task<string> WaitForHealth(HttpClient client, HttpStatusCode expected = HttpStatusCode.OK)
    {
        for (var i = 0; i < 100; i++)
        {
            var response = await client.GetAsync("/healthz");
            if (response.StatusCode == expected) return await response.Content.ReadAsStringAsync();
            await Task.Delay(100);
        }
        Assert.Fail($"/healthz never answered {(int)expected}; last: {await (await client.GetAsync("/healthz")).Content.ReadAsStringAsync()}");
        return "";
    }

    [Fact]
    public async Task Development_mode_lists_projects_and_shows_them_on_the_start_page()
    {
        var config = new TestConfig("hello", "pid-loop");
        await using var factory = Factory(config, WebMode.Development);
        var client = factory.CreateClient();
        Assert.Equal("ok", await client.GetStringAsync("/healthz"));
        using var projects = JsonDocument.Parse(await client.GetStringAsync("/api/projects"));
        Assert.Equal(["hello", "pid-loop"], projects.RootElement.EnumerateArray().Select(p => p.GetProperty("name").GetString()));
        var html = await client.GetStringAsync("/");
        Assert.Contains("href=\"/editor/hello\"", html);
        Assert.Contains("href=\"/editor/pid-loop\"", html);
        Assert.Contains("Development", html);
        using var status = JsonDocument.Parse(await client.GetStringAsync("/api/status"));
        Assert.Equal("Development", status.RootElement.GetProperty("mode").GetString());
        Assert.True(status.RootElement.GetProperty("showsPayloads").GetBoolean());
        Assert.Empty(status.RootElement.GetProperty("sessions").EnumerateArray());
    }

    [Fact]
    public async Task The_stylesheet_and_the_blazor_script_are_served()
    {
        await using var factory = Factory(new TestConfig(), WebMode.Development);
        var client = factory.CreateClient();
        var css = await client.GetStringAsync("/css/app.css");
        Assert.Contains("tailwindcss", css);   // the generated Tailwind build, not a stale hand-written file
        Assert.Contains(".flow-canvas", css);  // the component classes of the editor
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/_framework/blazor.web.js")).StatusCode);
        // Monaco (the script dialog) is served by the application itself, not from a CDN.
        foreach (var file in new[] { "/lib/monaco/vs/loader.js", "/lib/monaco/vs/editor/editor.main.js", "/lib/monaco/vs/base/worker/workerMain.js", "/lib/monaco/vs/basic-languages/vb/vb.js", "/js/code-editor.js" })
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync(file)).StatusCode);
    }

    [Fact]
    public async Task Embedded_mode_runs_its_project_by_itself_and_reports_it()
    {
        var config = new TestConfig("hello");
        await using var factory = Factory(config, WebMode.Embedded, project: "hello");
        var client = factory.CreateClient();
        Assert.Equal("running", await WaitForHealth(client));
        using var status = JsonDocument.Parse(await client.GetStringAsync("/api/status"));
        var root = status.RootElement;
        Assert.Equal(("Embedded", "hello"), (root.GetProperty("mode").GetString(), root.GetProperty("project").GetString()));
        Assert.False(root.GetProperty("showsPayloads").GetBoolean());                           // never in an embedded default
        var session = Assert.Single(root.GetProperty("sessions").EnumerateArray());
        Assert.Equal(("Running", "Real"), (session.GetProperty("state").GetString(), session.GetProperty("clock").GetString()));
        Assert.Equal(1, session.GetProperty("messages").GetInt64());                            // inject once -> debug
        var html = await client.GetStringAsync("/");
        Assert.Contains("hello", html);
        Assert.Contains("Embedded", html);
        Assert.Contains("(hidden)", html);                                                      // the trace shows that a message came, not what it said
        Assert.DoesNotContain("Hello, FlowSharp!", html);
        Assert.DoesNotContain("<a href=\"/editor", html);
    }

    [Fact]
    public async Task Embedded_mode_has_no_editor_and_no_project_listing()
    {
        var config = new TestConfig("hello");
        await using var factory = Factory(config, WebMode.Embedded, project: "hello");
        var client = factory.CreateClient();
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/projects")).StatusCode);
        var editor = await client.GetAsync("/editor/hello");
        var body = await editor.Content.ReadAsStringAsync();
        Assert.DoesNotContain("flow-canvas", body);                                              // the page refuses to draw an editor
        Assert.Contains("disabled", body, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_project_that_fails_to_start_gives_503_with_the_reason_and_does_not_crash_the_host()
    {
        var config = new TestConfig();
        config.AddFile("broken", "flow.yaml", "schema: 2\nnodes:\n  - { id: a, type: not-a-type }\n");
        await using var factory = Factory(config, WebMode.Embedded, project: "broken");
        var client = factory.CreateClient();
        var reason = await WaitForHealth(client, HttpStatusCode.ServiceUnavailable);
        Assert.StartsWith("no session:", reason);
        using var status = JsonDocument.Parse(await client.GetStringAsync("/api/status"));
        Assert.Contains("SCHEMA", status.RootElement.GetProperty("error").GetString());
        Assert.Contains("not running", await client.GetStringAsync("/"));
    }

    [Fact]
    public async Task Without_auto_start_the_project_stays_stopped_and_health_says_so()
    {
        var config = new TestConfig("hello");
        await using var factory = Factory(config, WebMode.Embedded, project: "hello", autoStart: false);
        var client = factory.CreateClient();
        var response = await client.GetAsync("/healthz");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Contains("not started", await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Embedded_controls_are_off_unless_allowed()
    {
        var config = new TestConfig("hello");
        await using var readOnly = Factory(config, WebMode.Embedded, project: "hello");
        var readOnlyClient = readOnly.CreateClient();
        _ = await WaitForHealth(readOnlyClient);
        Assert.DoesNotContain(">Stop<", await readOnlyClient.GetStringAsync("/"));

        await using var controlled = Factory(config, WebMode.Embedded, project: "hello", allowControl: true);
        var controlledClient = controlled.CreateClient();
        _ = await WaitForHealth(controlledClient);
        Assert.Contains(">Stop<", await controlledClient.GetStringAsync("/"));
    }

    [Fact]
    public void An_embedded_host_without_a_project_name_refuses_to_start()
    {
        var config = new TestConfig();
        using var factory = Factory(config, WebMode.Embedded);
        var failure = Assert.ThrowsAny<Exception>(() => factory.CreateClient());
        Assert.Contains("FlowSharp:Project", Unwrap(failure).Message);
    }

    [Fact]
    public void Development_mode_refuses_a_non_loopback_address_at_startup()
    {
        var config = new TestConfig();
        var settings = new Dictionary<string, string?> { ["FlowSharp:Mode"] = "Development", ["FlowSharp:ConfigRoot"] = config.Root, ["urls"] = "http://0.0.0.0:5099" };
        using var factory = new WebFactory(settings);
        var failure = Assert.ThrowsAny<Exception>(() => factory.CreateClient());
        Assert.Contains("loopback", Unwrap(failure).Message);
    }

    private static Exception Unwrap(Exception e) => e is AggregateException { InnerException: { } inner } ? Unwrap(inner) : e.InnerException is { } i && e is System.Reflection.TargetInvocationException ? Unwrap(i) : e;
}
