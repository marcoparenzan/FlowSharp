namespace FlowSharp.Web;

/// <summary>Embedded mode: starts the fixed project when the application starts (real clock). A project that fails to load or start does not crash the host: the dashboard shows why and /healthz answers 503.</summary>
public sealed class EmbeddedHostedService(FlowSharpWebOptions options, SessionService sessions, ILogger<EmbeddedHostedService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (options.Mode != WebMode.Embedded || !options.AutoStart) return;
        var project = options.Project!;
        try
        {
            await sessions.StartAsync(project, SessionClockMode.Real, stoppingToken);
            logger.LogInformation("Embedded project {Project} is running.", project);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        catch (Exception error)
        {
            logger.LogError("Embedded project {Project} did not start: {Reason}", project, SessionService.Describe(error));
        }
    }
}
