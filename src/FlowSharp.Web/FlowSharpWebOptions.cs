namespace FlowSharp.Web;

public enum WebMode
{
    /// <summary>Projects are opened from a folder, edited visually and run for trial. The editor can write files and run scripts: loopback only.</summary>
    Development,
    /// <summary>One fixed project runs on a device. No editor; a read-only dashboard, /healthz and /api/status.</summary>
    Embedded
}

/// <summary>Configuration section <c>FlowSharp</c> (appsettings.json, environment variables <c>FlowSharp__Mode</c>, command line <c>--FlowSharp:Mode=Embedded</c>).</summary>
public sealed class FlowSharpWebOptions
{
    public const string Section = "FlowSharp";

    public WebMode Mode { get; set; } = WebMode.Development;

    /// <summary>The configuration root: <c>projects/</c>, <c>secrets/</c>, <c>pki/</c> and <c>backups/</c> live under it. Default: <c>FLOWSHARP_CONFIG</c> or <c>D:\Configurations\FlowSharp</c>, like the console host.</summary>
    public string? ConfigRoot { get; set; }

    /// <summary>Default <c>&lt;ConfigRoot&gt;/projects</c>. A project is a folder in it that holds a <c>flow.yaml</c>.</summary>
    public string? ProjectsRoot { get; set; }

    /// <summary>Embedded mode: the project (folder name) that runs. Required there.</summary>
    public string? Project { get; set; }

    /// <summary>Embedded mode: start the project when the application starts. Default true.</summary>
    public bool AutoStart { get; set; } = true;

    /// <summary>Embedded mode: show Pause/Resume/Stop in the dashboard. Default false: a read-only view.</summary>
    public bool AllowControl { get; set; }

    /// <summary>Show message payloads in the trace. Default true in Development, false in Embedded (like the console host, which never logs payloads).</summary>
    public bool? ShowPayloads { get; set; }

    /// <summary>How many trace entries a session keeps.</summary>
    public int TraceCapacity { get; set; } = 500;

    /// <summary>Development mode refuses to listen on a non-loopback address unless this is true.</summary>
    public bool AllowRemote { get; set; }

    /// <summary>Throws for a configuration that cannot work, at startup rather than at the first request.</summary>
    public void Validate()
    {
        if (TraceCapacity is < 10 or > 100_000) throw new InvalidOperationException("FlowSharp:TraceCapacity must be between 10 and 100000.");
        if (Mode == WebMode.Embedded && !ProjectStore.IsValidName(Project))
            throw new InvalidOperationException("Embedded mode needs FlowSharp:Project, the name of one project folder (letters, digits, '_', '-' and '.').");
    }

    public string ResolvedConfigRoot => ConfigRoot ?? Environment.GetEnvironmentVariable("FLOWSHARP_CONFIG") ?? @"D:\Configurations\FlowSharp";
    public string ResolvedProjectsRoot => ProjectsRoot ?? Path.Combine(ResolvedConfigRoot, "projects");
    public bool ResolvedShowPayloads => ShowPayloads ?? Mode == WebMode.Development;
}
