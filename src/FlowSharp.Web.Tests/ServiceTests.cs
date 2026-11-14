using FlowSharp.Core;
using FlowSharp.Flows;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Web.Tests;

public sealed class ProjectStoreTests
{
    [Fact]
    public void Lists_only_folders_that_hold_a_flow_and_returns_them_sorted()
    {
        var config = new TestConfig("hello", "ports");
        Directory.CreateDirectory(Path.Combine(config.Projects, "empty-folder"));
        File.WriteAllText(Path.Combine(config.Projects, "stray.yaml"), "schema: 2\n");
        var store = new ProjectStore(config.Options());
        Assert.Equal(["hello", "ports"], store.List().Select(p => p.Name));
        Assert.Equal("hello", store.Get("hello").Name);
    }

    [Theory]
    [InlineData("")]
    [InlineData("..")]
    [InlineData("a/b")]
    [InlineData("a\\b")]
    [InlineData(".hidden")]
    [InlineData("has space")]
    [InlineData("a..b")]
    public void Names_that_are_not_plain_folder_names_are_refused(string name)
    {
        var store = new ProjectStore(new TestConfig().Options());
        Assert.False(ProjectStore.IsValidName(name));
        Assert.Throws<ProjectException>(() => store.Get(name));
        Assert.Throws<ProjectException>(() => store.Create(name));
    }

    [Fact]
    public void An_unknown_project_is_a_clear_error()
    {
        var store = new ProjectStore(new TestConfig("hello").Options());
        Assert.Contains("no project", Assert.Throws<ProjectException>(() => store.Get("nope")).Message);
    }

    [Fact]
    public async Task A_new_project_loads_with_the_real_loader_and_cannot_be_created_twice()
    {
        var config = new TestConfig();
        var store = new ProjectStore(config.Options());
        var created = store.Create("fresh");
        Assert.True(File.Exists(created.FlowFile));
        var flow = await store.Loader(placeholders: true).LoadAsync(ProjectStore.FlowPath("fresh"));
        Assert.Equal("fresh", flow.Name);
        Assert.Equal(["source", "result"], flow.Nodes.Select(n => n.Id));
        Assert.Equal("source-result", Assert.Single(flow.Edges).Id);
        Assert.Throws<ProjectException>(() => store.Create("fresh"));
        Assert.Single(store.List());
    }

    [Fact]
    public void Files_lists_the_flow_first_and_the_included_files_after_it()
    {
        var config = new TestConfig("time-participation");
        var store = new ProjectStore(config.Options());
        Assert.Equal(["flow.yaml", "parts/plant.yaml"], store.Files("time-participation"));
    }

    [Fact]
    public async Task Saving_keeps_a_backup_of_the_previous_bytes_and_refuses_a_stale_snapshot()
    {
        var config = new TestConfig("hello");
        var store = new ProjectStore(config.Options());
        var original = await File.ReadAllBytesAsync(Path.Combine(config.Projects, "hello", "flow.yaml"));
        var snapshot = await store.ReadAsync("hello");
        var saved = await store.SaveAsync(snapshot, snapshot.Text.Replace("name: hello", "name: hello-edited"));
        Assert.Contains("hello-edited", await File.ReadAllTextAsync(Path.Combine(config.Projects, "hello", "flow.yaml")));
        var backup = Assert.Single(Directory.GetFiles(store.BackupsRoot));
        Assert.Equal(original, await File.ReadAllBytesAsync(backup));                      // exact bytes of what was there
        // The first snapshot is stale now: a second save from it must not overwrite the newer file.
        var conflict = await Assert.ThrowsAsync<FlowDiagnosticException>(() => store.SaveAsync(snapshot, "schema: 2\nnodes: []\n"));
        Assert.Equal("CONFLICT", conflict.Code);
        _ = await store.SaveAsync(saved, saved.Text);                                       // the fresh snapshot is accepted
    }

    [Fact]
    public async Task Placeholders_check_the_structure_without_reading_credentials_a_real_load_needs_them()
    {
        var config = new TestConfig();
        config.AddFile("secure", "flow.yaml", """
            schema: 2
            connections:
              broker: { type: mqtt, host: localhost, username: user, password: '${secret:mqtt-password}' }
            nodes:
              - { id: in, type: mqtt-in, connection: broker, topic: t/#, qos: 0, decode: json }
            """);
        var store = new ProjectStore(config.Options());
        var checkedFlow = await store.Loader(placeholders: true).LoadAsync(ProjectStore.FlowPath("secure"));
        Assert.Single(checkedFlow.Nodes);
        var real = await Assert.ThrowsAsync<FlowDiagnosticException>(() => store.Loader(placeholders: false).LoadAsync(ProjectStore.FlowPath("secure")));
        Assert.Equal("IO", real.Code);                                                      // the real loader reads the secret file and cannot; the placeholder one never tried
    }
}

public sealed class TraceBufferTests
{
    private static readonly DateTimeOffset Origin = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static FlowMessage Message(object value, string? port = "in", MessageError? error = null) => new()
    {
        Payload = new JsonPayload(System.Text.Json.Nodes.JsonValue.Create(value)), Port = port, LogicalTime = Origin.AddSeconds(2.5), Error = error
    };

    [Fact]
    public void Keeps_the_newest_entries_up_to_the_capacity_and_counts_every_message()
    {
        var trace = new TraceBuffer(10, true, Origin);
        for (var i = 0; i < 25; i++) trace.AddMessage("scope", Message(i));
        var latest = trace.Latest(100);
        Assert.Equal(10, latest.Count);
        Assert.Equal("24", latest[0].Text);                                                  // newest first
        Assert.Equal("15", latest[^1].Text);
        Assert.Equal(25, trace.MessageCount);
        Assert.Equal(TimeSpan.FromSeconds(2.5), latest[0].At);
        Assert.Equal("in", latest[0].Port);
    }

    [Fact]
    public void Payloads_can_be_hidden()
    {
        var trace = new TraceBuffer(10, false, Origin);
        trace.AddMessage("scope", Message("secret-value"));
        Assert.Equal("(hidden)", Assert.Single(trace.Latest(5)).Text);
        Assert.False(trace.ShowsPayloads);
    }

    [Fact]
    public void Errors_and_statuses_are_tracked_and_the_version_moves_with_every_change()
    {
        var trace = new TraceBuffer(10, true, Origin);
        var v0 = trace.Version;
        trace.AddStatus(new NodeStatus("calc", "active"));
        Assert.True(trace.Version > v0);
        Assert.Equal(0, trace.ErrorCount);
        trace.AddStatus(new NodeStatus("calc", "error", "NODE_ERROR"));
        Assert.Equal(1, trace.ErrorCount);
        Assert.Equal("error", trace.Statuses["calc"].State);
        Assert.Equal("NODE_ERROR", Assert.Single(trace.Latest(5)).Error);
        trace.AddMessage("catch", Message(1, error: new MessageError("calc", "NODE_ERROR", "failed")));
        Assert.Equal("calc: NODE_ERROR", trace.Latest(1)[0].Error);
    }

    [Fact]
    public void Long_payloads_are_cut()
    {
        var trace = new TraceBuffer(10, true, Origin);
        trace.AddMessage("n", Message(new string('x', 1000)));
        Assert.True(trace.Latest(1)[0].Text.Length <= 401);
    }
}

public sealed class RemoteBindingGuardTests
{
    private static FlowSharpWebOptions Dev(bool allowRemote = false) => new() { Mode = WebMode.Development, AllowRemote = allowRemote };

    [Theory]
    [InlineData("http://localhost:5180")]
    [InlineData("https://LOCALHOST:5001")]
    [InlineData("http://127.0.0.1:5000")]
    [InlineData("http://[::1]:5000")]
    [InlineData("http://localhost:5180;http://127.0.0.1:5181")]
    public void Loopback_addresses_are_fine_in_development(string urls) =>
        RemoteBindingGuard.Check(Dev(), urls.Split(';'));

    [Theory]
    [InlineData("http://0.0.0.0:5000")]
    [InlineData("http://*:5000")]
    [InlineData("http://+:5000")]
    [InlineData("http://192.168.1.20:5000")]
    [InlineData("http://myhost.local:5000")]
    [InlineData("http://[::]:5000")]
    [InlineData("http://localhost:5000;http://0.0.0.0:5001")]
    public void Anything_else_is_refused_in_development(string urls) =>
        Assert.Contains("loopback", Assert.Throws<InvalidOperationException>(() => RemoteBindingGuard.Check(Dev(), urls.Split(';'))).Message);

    [Fact]
    public void Allow_remote_and_embedded_mode_are_not_restricted()
    {
        RemoteBindingGuard.Check(Dev(allowRemote: true), ["http://0.0.0.0:5000"]);
        RemoteBindingGuard.Check(new FlowSharpWebOptions { Mode = WebMode.Embedded, Project = "p" }, ["http://0.0.0.0:5000"]);
        RemoteBindingGuard.Check(Dev(), []);                                                 // nothing configured: Kestrel's default is loopback
    }

    [Fact]
    public void Urls_come_from_the_urls_setting_and_from_kestrel_endpoints()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["urls"] = "http://localhost:1;http://localhost:2", ["Kestrel:Endpoints:Web:Url"] = "http://0.0.0.0:3"
        }).Build();
        Assert.Equal(["http://localhost:1", "http://localhost:2", "http://0.0.0.0:3"], RemoteBindingGuard.ConfiguredUrls(configuration));
    }
}

public sealed class OptionsTests
{
    [Fact]
    public void Embedded_mode_needs_a_valid_project_name_and_the_trace_capacity_must_be_sane()
    {
        Assert.Throws<InvalidOperationException>(() => new FlowSharpWebOptions { Mode = WebMode.Embedded }.Validate());
        Assert.Throws<InvalidOperationException>(() => new FlowSharpWebOptions { Mode = WebMode.Embedded, Project = "../x" }.Validate());
        new FlowSharpWebOptions { Mode = WebMode.Embedded, Project = "plant-1" }.Validate();
        new FlowSharpWebOptions().Validate();
        Assert.Throws<InvalidOperationException>(() => new FlowSharpWebOptions { TraceCapacity = 5 }.Validate());
    }

    [Fact]
    public void Payloads_are_shown_in_development_and_hidden_in_embedded_unless_configured()
    {
        Assert.True(new FlowSharpWebOptions { Mode = WebMode.Development }.ResolvedShowPayloads);
        Assert.False(new FlowSharpWebOptions { Mode = WebMode.Embedded }.ResolvedShowPayloads);
        Assert.True(new FlowSharpWebOptions { Mode = WebMode.Embedded, ShowPayloads = true }.ResolvedShowPayloads);
        Assert.False(new FlowSharpWebOptions { Mode = WebMode.Development, ShowPayloads = false }.ResolvedShowPayloads);
    }

    [Fact]
    public void The_projects_root_defaults_to_projects_under_the_config_root()
    {
        var options = new FlowSharpWebOptions { ConfigRoot = @"X:\cfg" };
        Assert.Equal(Path.Combine(@"X:\cfg", "projects"), options.ResolvedProjectsRoot);
        Assert.Equal(@"Y:\p", new FlowSharpWebOptions { ConfigRoot = @"X:\cfg", ProjectsRoot = @"Y:\p" }.ResolvedProjectsRoot);
    }
}
