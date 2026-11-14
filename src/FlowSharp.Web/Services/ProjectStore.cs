using System.Text.RegularExpressions;
using FlowSharp.Core;
using FlowSharp.Flows;

namespace FlowSharp.Web;

public sealed record ProjectInfo(string Name, string Directory, string FlowFile, DateTimeOffset Modified);

/// <summary>An unknown project name, or one that is not a plain folder name.</summary>
public sealed class ProjectException(string message) : Exception(message);

/// <summary>
/// Projects are folders under the projects root, each with a <c>flow.yaml</c> (and whatever it includes). This is the same layout the console
/// host reads, so a project edited here runs there unchanged. Reading and saving go through <see cref="FlowWriter"/>: conflict check against the
/// file the editor opened, atomic replace, and an exact backup of the previous bytes under <c>backups/</c>.
/// </summary>
public sealed class ProjectStore(FlowSharpWebOptions options)
{
    private static readonly Regex NamePattern = new("^[A-Za-z0-9][A-Za-z0-9_.-]*$", RegexOptions.CultureInvariant | RegexOptions.Compiled, TimeSpan.FromSeconds(1));
    private string Root => Path.GetFullPath(options.ResolvedProjectsRoot);
    public string ConfigRoot => Path.GetFullPath(options.ResolvedConfigRoot);
    public string SecretsRoot => Path.Combine(ConfigRoot, "secrets");
    public string BackupsRoot => Path.Combine(ConfigRoot, "backups");
    public string ProjectsRoot => Root;

    public static bool IsValidName(string? name) => name is { Length: > 0 and <= 80 } && NamePattern.IsMatch(name) && !name.Contains("..", StringComparison.Ordinal);

    public IReadOnlyList<ProjectInfo> List()
    {
        if (!Directory.Exists(Root)) return [];
        return Directory.GetDirectories(Root)
            .Where(d => IsValidName(Path.GetFileName(d)) && File.Exists(Path.Combine(d, "flow.yaml")))
            .Select(d => new ProjectInfo(Path.GetFileName(d), d, Path.Combine(d, "flow.yaml"), File.GetLastWriteTimeUtc(Path.Combine(d, "flow.yaml"))))
            .OrderBy(p => p.Name, StringComparer.OrdinalIgnoreCase).ToArray();
    }

    public ProjectInfo Get(string name)
    {
        if (!IsValidName(name)) throw new ProjectException("A project name can contain letters, digits, '_', '-' and '.'.");
        var directory = Path.Combine(Root, name);
        var file = Path.Combine(directory, "flow.yaml");
        if (!File.Exists(file)) throw new ProjectException($"There is no project '{name}' (no flow.yaml in its folder).");
        return new(name, directory, file, File.GetLastWriteTimeUtc(file));
    }

    /// <summary>The path of the project's flow as the loader and writer want it: relative to the projects root.</summary>
    public static string FlowPath(string name, string file = "flow.yaml") => name + "/" + file.Replace('\\', '/');

    /// <summary>The yaml files of a project (flow.yaml first), relative to the project folder.</summary>
    public IReadOnlyList<string> Files(string name)
    {
        var info = Get(name);
        return Directory.GetFiles(info.Directory, "*.yaml", SearchOption.AllDirectories)
            .Select(f => Path.GetRelativePath(info.Directory, f).Replace('\\', '/'))
            .OrderBy(f => f == "flow.yaml" ? 0 : 1).ThenBy(f => f, StringComparer.OrdinalIgnoreCase).ToArray();
    }

    /// <summary>A loader on the projects root. <paramref name="placeholders"/> resolves ${env:} and ${secret:} to a fixed text: that checks the
    /// structure of a flow without reading any credential, which is what validation in the editor wants. A run uses the real ones.</summary>
    public FlowLoader Loader(bool placeholders) => placeholders
        ? new FlowLoader(Root, SecretsRoot, _ => "placeholder", (_, _) => Task.FromResult("placeholder"))
        : new FlowLoader(Root, SecretsRoot);

    public FlowWriter Writer => new(Root, BackupsRoot);

    public Task<RawFlowDocument> ReadAsync(string name, string file = "flow.yaml", CancellationToken ct = default)
    {
        _ = Get(name);
        return Writer.ReadAsync(FlowPath(name, file), ct);
    }

    public Task<RawFlowDocument> SaveAsync(RawFlowDocument snapshot, string yaml, CancellationToken ct = default) => Writer.SaveAsync(snapshot, yaml, ct);

    /// <summary>Creates a project with a two-node flow that already runs.</summary>
    public ProjectInfo Create(string name)
    {
        if (!IsValidName(name)) throw new ProjectException("A project name can contain letters, digits, '_', '-' and '.'.");
        var directory = Path.Combine(Root, name);
        if (Directory.Exists(directory)) throw new ProjectException($"A project (or folder) named '{name}' already exists.");
        Directory.CreateDirectory(directory);
        const string template = """
            schema: 2
            name: __NAME__
            description: New FlowSharp project.

            nodes:
              - { id: source, type: inject, once: true, payload: 1, ui: { x: 60, y: 60 } }
              - { id: result, type: debug, label: result, ui: { x: 320, y: 60 } }

            edges:
              - { id: source-result, from: source, to: result }
            """;
        File.WriteAllText(Path.Combine(directory, "flow.yaml"), template.Replace("__NAME__", name, StringComparison.Ordinal).Replace("\r\n", "\n", StringComparison.Ordinal) + "\n", new System.Text.UTF8Encoding(false));
        return Get(name);
    }
}
