using System.Text.Json.Nodes;
using CodeSharp;
using FlowSharp.Core;
using FlowSharp.Scripting.CodeSharp;

namespace FlowSharp.Tests;

/// <summary>Contract tests with a language double; not interpreter integration evidence.</summary>
public sealed class ScriptStepTests
{
    private static NodeDefinition Definition => new() { Id = "step", Type = "script-step", Code = "compute", InputPorts = ["u"], OutputPorts = ["y"] };
    private static StepInput Input(JsonNode? state, double value = 2) => new(
        new TimeEvent(DateTimeOffset.UnixEpoch.AddSeconds(1), TimeSpan.FromSeconds(.1), 1, true), state,
        new Dictionary<string, FlowMessage> { ["u"] = new() { Payload = new JsonPayload(JsonValue.Create(value)) } });

    [Fact]
    public async Task Restores_declared_state_and_time_bindings_and_owns_one_session()
    {
        var language = new FakeLanguage();
        await using var component = new ScriptStepComponent(language, Definition, TimeSpan.FromSeconds(1), new() { ["s"] = 1.0 });
        var first = await component.StepAsync(Input(component.InitialState));
        var restored = await component.StepAsync(Input(component.InitialState));
        Assert.Equal("{\"s\":1.2}", first.State!.ToJsonString());
        Assert.Equal(first.State.ToJsonString(), restored.State!.ToJsonString());
        Assert.Equal(1, language.Created);
        Assert.Equal(.1, language.Session!.Values["dt"]);
        Assert.Equal(1.0, language.Session.Values["now"]);
        Assert.Equal(1.0, language.Session.Values["resumed"]);
        Assert.False(component.SupportsInterruption);
    }

    [Fact]
    public async Task Failure_does_not_replay_output_or_make_workspace_state_authoritative()
    {
        var language = new FakeLanguage();
        await using var component = new ScriptStepComponent(language, Definition, TimeSpan.FromSeconds(1), new() { ["s"] = 1.0 });
        var first = await component.StepAsync(Input(component.InitialState));
        language.Session!.AssignOutput = false;
        await Assert.ThrowsAsync<InvalidOperationException>(() => component.StepAsync(Input(first.State)).AsTask());
        language.Session.AssignOutput = true;
        var next = await component.StepAsync(Input(first.State));
        Assert.Equal(1.4, next.State!["s"]!.GetValue<double>(), 12);
    }

    [Fact]
    public async Task Disposal_is_idempotent_and_components_have_isolated_sessions()
    {
        var language = new FakeLanguage();
        var first = new ScriptStepComponent(language, Definition, TimeSpan.FromSeconds(1), new() { ["s"] = 1.0 });
        var owned = language.Session!;
        await using var second = new ScriptStepComponent(language, Definition, TimeSpan.FromSeconds(1), new() { ["s"] = 5.0 });
        await first.StepAsync(Input(first.InitialState));
        Assert.Equal(5.2, (await second.StepAsync(Input(second.InitialState))).State!["s"]!.GetValue<double>(), 12);
        await first.DisposeAsync(); await first.DisposeAsync();
        Assert.Equal(1, owned.Disposals);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => first.StepAsync(Input(first.InitialState)).AsTask());
    }

    [Fact]
    public void Validates_contract_before_creating_session()
    {
        var language = new FakeLanguage();
        Assert.Throws<ArgumentException>(() => new ScriptStepComponent(language, Definition, TimeSpan.FromSeconds(1), new() { ["u"] = 0.0 }));
        Assert.Throws<InvalidOperationException>(() => new ScriptStepComponent(language, Definition, TimeSpan.FromSeconds(1), new() { ["s"] = "text" }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new ScriptStepComponent(language, Definition, TimeSpan.Zero, new()));
        Assert.Equal(0, language.Created);
    }

    private sealed class FakeLanguage : ILanguage
    {
        public int Created { get; private set; }
        public FakeSession? Session { get; private set; }
        public string Id => "test";
        public string DisplayName => "Test double";
        public string Version => "1";
        public IReadOnlyList<string> FileExtensions => [];
        public LanguageCapabilities Capabilities => LanguageCapabilities.Variables;
        public ILanguageSession CreateSession(SessionOptions? options = null)
        { Created++; return Session = new FakeSession(this); }
    }
    private sealed class FakeSession(ILanguage language) : ILanguageSession
    {
        public ILanguage Language => language;
        public Dictionary<string, object?> Values { get; } = new();
        public IReadOnlyDictionary<string, object?> Variables => Values;
        public bool AssignOutput { get; set; } = true;
        public int Disposals { get; private set; }
        public void SetVariable(string name, object? value) => Values[name] = value;
        public ValueTask<ExecutionResult> RunAsync(SourceText source, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Values["s"] = (double)Values["s"]! + (double)Values["u"]! * (double)Values["dt"]!;
            if (AssignOutput) Values["y"] = Values["s"];
            return ValueTask.FromResult(ExecutionResult.Ok());
        }
        public ValueTask<IReadOnlyList<Diagnostic>> CheckAsync(SourceText source, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask<ExecutionResult> EvaluateAsync(SourceText source, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public ValueTask DisposeAsync() { Disposals++; return ValueTask.CompletedTask; }
    }
}
