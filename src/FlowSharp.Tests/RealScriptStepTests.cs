using System.Text.Json.Nodes;
using CodeSharp;
using FlowSharp.Core;
using FlowSharp.Scripting.CodeSharp;
using MatSharp.CodeSharp;
using PySharp.CodeSharp;
using QBSharp.CodeSharp;

namespace FlowSharp.Tests;

public sealed class RealScriptStepTests
{
    private static ScriptStepComponent Create(ILanguage language, NodeDefinition definition, TimeSpan period, JsonObject initial) =>
        new(language, definition, period, initial, value => value is MatSharpLib.Runtime.Mat { IsScalar: true, Im: null } mat
            ? mat.Re[0] : value is byte or short or int or long or float or double or decimal
                ? Convert.ToDouble(value, System.Globalization.CultureInfo.InvariantCulture)
                : throw new InvalidOperationException("A real scalar is required."));

    private static ILanguage Language(string id) => id switch
    {
        "python" => new PySharpLanguage(), "matlab" => new MatSharpLanguage(), _ => new QBSharpLanguage()
    };
    private static NodeDefinition Definition(string code) => new()
    {
        Id = "step", Type = "script-step", Code = code,
        InputPorts = ["u"], OutputPorts = ["y"]
    };
    private static StepInput Input(JsonNode? state, double u = 2, bool resumed = false) => new(
        new TimeEvent(DateTimeOffset.UnixEpoch.AddSeconds(1), TimeSpan.FromSeconds(0.1), 1, resumed), state,
        new Dictionary<string, FlowMessage> { ["u"] = new() { Payload = new JsonPayload(JsonValue.Create(u)) } });
    private static string Source(string id) => id == "matlab" ? "s = s + u * dt; y = s + resumed;" : "s = s + u * dt\ny = s + resumed";

    [Theory]
    [InlineData("python")]
    [InlineData("matlab")]
    [InlineData("qb")]
    public async Task Real_engines_restore_declared_state_and_isolate_components(string id)
    {
        await using var first = Create(Language(id), Definition(Source(id)), TimeSpan.FromMilliseconds(100), new() { ["s"] = 1.0 });
        await using var second = Create(Language(id), Definition(Source(id)), TimeSpan.FromMilliseconds(100), new() { ["s"] = 1.0 });
        var step = await first.StepAsync(Input(first.InitialState));
        Assert.Equal(1.2, step.State!["s"]!.GetValue<double>(), 12);
        // Deliberately provide the original state again. Workspace state must not win.
        var restored = await first.StepAsync(Input(first.InitialState, resumed: true));
        Assert.Equal(1.2, restored.State!["s"]!.GetValue<double>(), 12);
        Assert.Equal(2.2, ((JsonPayload)restored.Outputs[0].Payload).Value!.GetValue<double>(), 12);
        var isolated = await second.StepAsync(Input(second.InitialState));
        Assert.Equal(step.State.ToJsonString(), isolated.State!.ToJsonString());
        Assert.Equal(id == "qb", first.SupportsInterruption);
    }

    [Theory]
    [InlineData("python", "s = s + 1\nif u > 0:\n    y = s")]
    [InlineData("matlab", "s = s + 1; if u > 0; y = s; end")]
    [InlineData("qb", "s = s + 1\nIf u > 0 Then\ny = s\nEnd If")]
    public async Task Unassigned_output_fails_without_replaying_and_next_step_restores_state(string id, string code)
    {
        await using var component = Create(Language(id), Definition(code), TimeSpan.FromSeconds(1), new() { ["s"] = 0.0 });
        var first = await component.StepAsync(Input(component.InitialState));
        await Assert.ThrowsAsync<InvalidOperationException>(() => component.StepAsync(Input(first.State, -1)).AsTask());
        var next = await component.StepAsync(Input(first.State));
        Assert.Equal(2.0, next.State!["s"]!.GetValue<double>());
    }

    [Fact]
    public async Task Qb_pid_step_computes_command()
    {
        var definition = Definition("error = setpoint - measure\nintegral = integral + error * dt\nout = 2 * error + integral")
            with { InputPorts = ["setpoint", "measure"], OutputPorts = ["out"] };
        await using var component = Create(Language("qb"), definition, TimeSpan.FromMilliseconds(100), new() { ["integral"] = 0.0, ["error"] = 0.0 });
        var input = Input(component.InitialState) with { Inputs = new Dictionary<string, FlowMessage> {
            ["setpoint"] = new() { Payload = new JsonPayload(JsonValue.Create(1.0)) } } };
        var result = await component.StepAsync(input);
        Assert.Equal(2.1, ((JsonPayload)result.Outputs[0].Payload).Value!.GetValue<double>(), 12);
    }

    [Fact]
    public async Task Qb_plant_step_updates_declared_state()
    {
        var definition = Definition("out = y\ny = y + dt * (u - y)") with { OutputPorts = ["out"] };
        await using var component = Create(Language("qb"), definition, TimeSpan.FromMilliseconds(100), new() { ["y"] = 0.0 });
        var result = await component.StepAsync(Input(component.InitialState));
        Assert.Equal(.2, result.State!["y"]!.GetValue<double>(), 12);
    }

    [Fact]
    public void Rejects_collisions_non_numeric_state_and_invalid_period()
    {
        Assert.Throws<ArgumentException>(() => Create(Language("python"), Definition("y = u"), TimeSpan.FromSeconds(1), new() { ["u"] = 0.0 }));
        Assert.Throws<InvalidOperationException>(() => Create(Language("python"), Definition("y = u"), TimeSpan.FromSeconds(1), new() { ["s"] = "text" }));
        Assert.Throws<ArgumentOutOfRangeException>(() => Create(Language("python"), Definition("y = u"), TimeSpan.Zero, new()));
    }

    [Theory]
    [InlineData("python")]
    [InlineData("matlab")]
    [InlineData("qb")]
    public async Task Rejects_invalid_payload_and_use_after_dispose(string id)
    {
        var component = Create(Language(id), Definition(Source(id)), TimeSpan.FromSeconds(1), new() { ["s"] = 0.0 });
        var bad = Input(component.InitialState) with { Inputs = new Dictionary<string, FlowMessage> { ["u"] = new() { Payload = new TextPayload("bad") } } };
        await Assert.ThrowsAsync<InvalidOperationException>(() => component.StepAsync(bad).AsTask());
        await component.DisposeAsync();
        await component.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => component.StepAsync(Input(component.InitialState)).AsTask());
    }
}
