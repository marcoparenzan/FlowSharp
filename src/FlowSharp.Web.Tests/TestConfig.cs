using System.Runtime.CompilerServices;

namespace FlowSharp.Web.Tests;

/// <summary>A configuration root in a unique folder under BuildArtifacts, filled with copies of the repository's samples.</summary>
internal sealed class TestConfig
{
    public string Root { get; } = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "WebTests", Guid.NewGuid().ToString("N"));
    public string Projects => Path.Combine(Root, "projects");

    public TestConfig(params string[] samples)
    {
        Directory.CreateDirectory(Projects);
        foreach (var sample in samples) AddSample(sample, sample);
    }

    public static string RepositoryRoot([CallerFilePath] string source = "") => Path.GetFullPath(Path.Combine(Path.GetDirectoryName(source)!, "..", ".."));
    public static string WebProjectDirectory => Path.Combine(RepositoryRoot(), "src", "FlowSharp.Web");

    /// <summary>Copies samples/projects/&lt;sample&gt; (all files) as project &lt;name&gt;.</summary>
    public void AddSample(string sample, string name)
    {
        var from = Path.Combine(RepositoryRoot(), "samples", "projects", sample);
        foreach (var file in Directory.GetFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(Projects, name, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }

    public void AddFile(string project, string relative, string text)
    {
        var path = Path.Combine(Projects, project, relative);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, text);
    }

    public FlowSharpWebOptions Options(WebMode mode = WebMode.Development, string? project = null, bool? showPayloads = null) =>
        new() { Mode = mode, ConfigRoot = Root, Project = project, ShowPayloads = showPayloads };
}
