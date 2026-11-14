using FlowSharp.Web;
using FlowSharp.Web.Components;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);
// Run from a build output (not a publish), the framework's own files (blazor.web.js) are found through the static web assets manifest;
// that happens by itself only in the Development environment. After "dotnet publish" the files are in wwwroot and this does nothing.
builder.WebHost.UseStaticWebAssets();
builder.Services.Configure<FlowSharpWebOptions>(builder.Configuration.GetSection(FlowSharpWebOptions.Section));
builder.Services.AddSingleton(sp => sp.GetRequiredService<IOptions<FlowSharpWebOptions>>().Value);
builder.Services.AddSingleton<ProjectStore>();
builder.Services.AddSingleton<SessionService>();
builder.Services.AddHostedService<EmbeddedHostedService>();
builder.Services.AddRazorComponents().AddInteractiveServerComponents();

var app = builder.Build();
var options = app.Services.GetRequiredService<FlowSharpWebOptions>();
options.Validate();
RemoteBindingGuard.Check(options, RemoteBindingGuard.ConfiguredUrls(app.Configuration));

app.MapStaticAssets();   // wwwroot and the framework's own files (blazor.web.js), also outside the Development environment
app.UseAntiforgery();

// Supervisors (systemd, Docker, a load balancer) ask this. Embedded: 200 only while the project's session is running.
app.MapGet("/healthz", (SessionService sessions, FlowSharpWebOptions o) =>
{
    if (o.Mode == WebMode.Development) return Results.Text("ok");
    var session = sessions.ForProject(o.Project!);
    if (session is null) return Results.Text("no session: " + (sessions.LastError(o.Project!) ?? "not started"), statusCode: 503);
    return session.State == FlowSharp.Runtime.FlowSessionState.Running
        ? Results.Text("running") : Results.Text(session.State.ToString().ToLowerInvariant(), statusCode: 503);
});

app.MapGet("/api/status", (SessionService sessions, FlowSharpWebOptions o) => Results.Json(new
{
    mode = o.Mode.ToString(),
    project = o.Mode == WebMode.Embedded ? o.Project : null,
    error = o.Mode == WebMode.Embedded ? sessions.LastError(o.Project!) : null,
    showsPayloads = o.ResolvedShowPayloads,
    sessions = sessions.List().Select(sessions.Summarize).ToArray()
}));

if (options.Mode == WebMode.Development)
    app.MapGet("/api/projects", (ProjectStore store) => Results.Json(store.List().Select(p => new { name = p.Name, modified = p.Modified })));

app.MapRazorComponents<App>().AddInteractiveServerRenderMode();
app.Run();

/// <summary>Public so the integration tests can start the application.</summary>
public partial class Program;
