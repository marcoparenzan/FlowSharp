using System.Diagnostics;
using System.Text.Json;
using FlowSharp.Editor;

namespace FlowSharp.Web.Tests;

internal static class NodeRunner
{
    /// <summary>The node executable, or null. Nothing is installed to find it: it is looked up on PATH only.</summary>
    public static string? Path { get; } = Find();

    private static string? Find()
    {
        var name = OperatingSystem.IsWindows() ? "node.exe" : "node";
        foreach (var directory in (Environment.GetEnvironmentVariable("PATH") ?? "").Split(System.IO.Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
        {
            try { var candidate = System.IO.Path.Combine(directory, name); if (File.Exists(candidate)) return candidate; }
            catch (ArgumentException) { /* a malformed PATH entry */ }
        }
        return null;
    }

    public static (int ExitCode, string Output, string Error) Run(string arguments, string? input = null)
    {
        var start = new ProcessStartInfo(Path!, arguments) { RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        using var process = Process.Start(start)!;
        if (input is not null) process.StandardInput.Write(input);
        process.StandardInput.Close();
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        if (!process.WaitForExit(30_000)) { process.Kill(true); throw new TimeoutException("node did not finish in 30 s."); }
        return (process.ExitCode, output.Result, error.Result);
    }
}

/// <summary>A fact that is skipped (and reported as skipped) when node is not on PATH.</summary>
public sealed class NodeFactAttribute : FactAttribute
{
    public NodeFactAttribute() { if (NodeRunner.Path is null) Skip = "node is not installed (not on PATH)."; }
}

public sealed class BrowserScriptTests
{
    private static string Js(string file) => System.IO.Path.Combine(TestConfig.WebProjectDirectory, file);

    [NodeFact]
    public void Every_script_that_the_browser_loads_is_syntactically_valid()
    {
        foreach (var file in Directory.GetFiles(Js("wwwroot/js"), "*.js").Concat(Directory.GetFiles(Js("js-tests"), "*.mjs")))
        {
            var (code, _, error) = NodeRunner.Run($"--check \"{file}\"");
            Assert.True(code == 0, $"{System.IO.Path.GetFileName(file)}: {error}");
        }
    }

    [NodeFact]
    public void The_browser_geometry_gives_exactly_the_text_the_server_gives()
    {
        var rng = new Random(20261114);
        var cases = new List<object[]>();
        double[] specials = [0, -0.0, -0.001, 0.005, 1.005, 2.675, -2.5, 2.5, 0.125, 1e-9, 99999.995, -1234.565, 180, 30, 93];
        foreach (var v in specials) cases.Add(["fmt", v]);
        for (var i = 0; i < 300; i++) cases.Add(["fmt", Math.Round(rng.NextDouble() * 4000 - 2000, 3)]);
        for (var i = 0; i < 12; i++) cases.Add(["portY", i]);
        for (var i = 0; i <= 5; i++) for (var j = 0; j <= 5; j++) cases.Add(["nodeHeight", i, j]);
        for (var i = 0; i < 200; i++)
        {
            double X() => Math.Round(rng.NextDouble() * 3000 - 500, 2);
            cases.Add(["output", X(), X(), rng.Next(0, 6)]);
            cases.Add(["input", X(), X(), rng.Next(0, 6)]);
            cases.Add(["path", X(), X(), X(), X()]);
            cases.Add(["time", X(), X(), rng.Next(1, 5), rng.Next(1, 5), X(), rng.Next(0, 2)]);   // x, y, inputs, outputs, source y, 0/1 (unused: the side is derived)
        }

        var expected = cases.Select(c =>
        {
            var fn = (string)c[0];
            double D(int k) => Convert.ToDouble(c[k], System.Globalization.CultureInfo.InvariantCulture);
            int I(int k) => Convert.ToInt32(c[k], System.Globalization.CultureInfo.InvariantCulture);
            return fn switch
            {
                "fmt" => CanvasGeometry.Fmt(D(1)),
                "portY" => CanvasGeometry.Fmt(CanvasGeometry.PortY(I(1))),
                "nodeHeight" => CanvasGeometry.Fmt(CanvasGeometry.NodeHeight(I(1), I(2))),
                "output" => Pair(CanvasGeometry.OutputAnchor(D(1), D(2), I(3))),
                "input" => Pair(CanvasGeometry.InputAnchor(D(1), D(2), I(3))),
                "path" => CanvasGeometry.EdgePath(D(1), D(2), D(3), D(4)),
                "time" => TimeCase(D(1), D(2), I(3), I(4), D(5)),
                _ => throw new InvalidOperationException(fn)
            };
        }).ToArray();

        var (code, output, error) = NodeRunner.Run($"\"{Js("js-tests/geometry-check.mjs")}\"", JsonSerializer.Serialize(cases));
        Assert.True(code == 0, error);
        var actual = output.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.Equal(expected.Length, actual.Length);
        for (var i = 0; i < expected.Length; i++)
            Assert.True(expected[i] == actual[i], $"case {i} {JsonSerializer.Serialize(cases[i])}: server '{expected[i]}' vs browser '{actual[i]}'");
    }

    /// <summary>Side by source height, handle position, and the entering curve: the whole time-handle path of an edge, as one line.</summary>
    private static string TimeCase(double x, double y, int inputs, int outputs, double sourceY)
    {
        var top = CanvasGeometry.TimeOnTop(sourceY, y, inputs, outputs);
        var (ax, ay) = CanvasGeometry.TimeAnchor(x, y, inputs, outputs, top);
        return (top ? "top " : "bottom ") + Pair((ax, ay)) + " " + CanvasGeometry.TimeEdgePath(x - 120, sourceY, ax, ay, top);
    }

    private static string Pair((double X, double Y) p) => CanvasGeometry.Fmt(p.X) + " " + CanvasGeometry.Fmt(p.Y);
}
