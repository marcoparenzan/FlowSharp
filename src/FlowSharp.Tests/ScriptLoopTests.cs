using System.Text.Json.Nodes;
using CodeSharp;
using FlowSharp.Core;
using FlowSharp.Runtime;
using FlowSharp.Scripting.CodeSharp;
using FlowSharp.Scripting.QBSharp;
using MatSharp.CodeSharp;
using MatSharpLib.Runtime;
using Microsoft.Extensions.Logging.Abstractions;
using PySharp.CodeSharp;
using QBSharp.CodeSharp;

namespace FlowSharp.Tests;

public sealed class ScriptLoopTests
{
    private static readonly DateTimeOffset Start = DateTimeOffset.UnixEpoch;

    private static FlowDefinition Program(string? language, bool reverse)
    {
        var pid = new NodeDefinition { Id = "pid", Type = language is null ? "pid" : "script-step", Language = language switch { "python" => "pysharp", "matlab" => "matsharp", _ => "qbsharp" },
            InputPorts = ["setpoint", "measure"], Settings = new() { ["periodMs"] = 100L, ["kp"] = 2L, ["ki"] = 1L,
                ["state"] = new JsonObject { ["integral"] = 0.0, ["error"] = 0.0 } },
            Code = language switch
            {
                "python" => "e = setpoint - measure\nintegral = integral + e * dt\nout = 2 * e + integral\nerror = e",
                "matlab" => "e = setpoint - measure; integral = integral + e * dt; out = 2 * e + integral; error = e;",
                _ => "error = setpoint - measure\nintegral = integral + error * dt\nout = 2 * error + integral"
            } };
        var plant = new NodeDefinition { Id = "plant", Type = language is null ? "first-order" : "script-step", InputPorts = ["u"], Language = pid.Language,
            Settings = new() { ["periodMs"] = 100L, ["tauMs"] = 1000L, ["state"] = new JsonObject { ["y"] = 0.0 } },
            Code = language == "matlab" ? "out = y; y = y + dt * (u - y);" : "out = y\ny = y + dt * (u - y)" };
        NodeDefinition[] nodes = [new() { Id = "sp", Type = "inject", Settings = new() { ["once"] = true, ["payload"] = 1.0 } },
            pid, plant, new() { Id = "scope", Type = "debug" }];
        EdgeDefinition[] edges = [
            new() { Id = "sp-pid", From = new("sp", "out"), To = new("pid", "setpoint") },
            new() { Id = "cmd", From = new("pid", "out"), To = new("plant", "u") },
            new() { Id = "fb", From = new("plant", "out"), To = new("pid", "measure") },
            new() { Id = "obs", From = new("plant", "out"), To = new("scope", "in") }];
        return new("script-loop", reverse ? nodes.Reverse().ToArray() : nodes, new Dictionary<string, ConnectionDefinition>(), new(), [])
        { Edges = reverse ? edges.Reverse().ToArray() : edges };
    }

    private static async Task<FlowDefinition> LoadYaml(FlowDefinition definition)
    {
        var yaml = new System.Text.StringBuilder("schema: 2\nname: script-loop\nnodes:\n");
        foreach (var node in definition.Nodes)
        {
            yaml.AppendLine($"  - id: {node.Id}\n    type: {node.Type}\n    inputs: [{string.Join(", ", node.InputNames)}]\n    settings: {node.Settings.ToJsonString()}");
            if (node.Type == "script-step")
            {
                yaml.AppendLine($"    language: {node.Language}\n    code: |");
                foreach (var line in node.Code!.Split('\n')) yaml.AppendLine("      " + line);
            }
        }
        yaml.AppendLine("edges:");
        foreach (var edge in definition.Edges)
            yaml.AppendLine($"  - {{id: {edge.Id}, from: {{node: {edge.From.Node}, port: {edge.From.Port}}}, to: {{node: {edge.To.Node}, port: {edge.To.Port}}}}}");
        var root = Path.Combine("D:/Dev/BuildArtifacts/FlowSharp/ScriptLoopYaml", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(root, "flows"));
        Directory.CreateDirectory(Path.Combine(root, "secrets"));
        await File.WriteAllTextAsync(Path.Combine(root, "flows/flow.yaml"), yaml.ToString());
        return await new FlowSharp.Flows.FlowLoader(Path.Combine(root, "flows"), Path.Combine(root, "secrets")).LoadAsync("flow.yaml");
    }

    private static async Task<List<(DateTimeOffset? Time, double Value)>> Run(string? language, bool reverse)
    {
        var results = new List<(DateTimeOffset?, double)>();
        var flow = await LoadYaml(Program(language, reverse));
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance,
            clock: FlowClock.Simulated(Start), overrideFactory: new ScriptStepNodeFactory().Create);
        var errors = new List<string>();
        runtime.StatusChanged += status => { if (status.State == "error") errors.Add(status.NodeId + ": " + status.Text); };
        runtime.DebugMessage += (_, message) => results.Add((message.LogicalTime, ((JsonPayload)message.Payload).Value!.GetValue<double>()));
        await runtime.StartAsync();
        await runtime.AdvanceByAsync(TimeSpan.FromSeconds(20));
        Assert.True(errors.Count == 0, string.Join("\n", errors.Take(5)));
        return results;
    }

    [Theory]
    [InlineData("python")]
    [InlineData("matlab")]
    [InlineData("qb")]
    public async Task Real_script_loop_matches_native_and_is_deterministic_in_both_orders(string language)
    {
        var native = await Run(null, false);
        var scripted = await Run(language, false);
        var repeated = await Run(language, false);
        var reversed = await Run(language, true);
        Assert.Equal(201, native.Count);
        Assert.Equal(native.Count, scripted.Count);
        Assert.Equal(scripted, repeated);
        Assert.Equal(scripted, reversed);
        for (var i = 0; i < native.Count; i++)
        {
            Assert.Equal(native[i].Time, scripted[i].Time);
            Assert.True(Math.Abs(native[i].Value - scripted[i].Value) <= 1e-10,
                $"{language} sample {i}: native={native[i].Value:R}, script={scripted[i].Value:R}");
        }
        Assert.InRange(scripted[^1].Value, .98, 1.02);
    }
}
