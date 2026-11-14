using System.Globalization;
using System.Text.Json.Nodes;
using CodeSharp;
using FlowSharp.Core;
using MatSharp.CodeSharp;
using MatSharpLib.Runtime;
using PySharp.CodeSharp;
using QBSharp.CodeSharp;

namespace FlowSharp.Scripting.CodeSharp;

/// <summary>Optional production wiring for the three supported CodeSharp engines; Runtime remains interpreter-independent.</summary>
public sealed class ScriptStepNodeFactory
{
    private readonly IReadOnlyDictionary<string, ILanguage> languages = new Dictionary<string, ILanguage>(StringComparer.Ordinal)
    {
        ["pysharp"] = new PySharpLanguage(), ["matsharp"] = new MatSharpLanguage(), ["qbsharp"] = new QBSharpLanguage()
    };

    /// <summary>Returns null for other node types, preserving the runtime's normal factory path.</summary>
    public INode? Create(INodeContext context)
    {
        var definition = context.Definition;
        if (definition.Type != "script-step") return null;
        if (!languages.TryGetValue(definition.Language, out var language))
            throw new FlowDiagnosticException(definition.Source, "LANGUAGE", "Unsupported step-script language.");
        if (definition.Settings["periodMs"] is not JsonValue value || !value.TryGetValue<long>(out var milliseconds)
            || milliseconds < 1 || milliseconds > int.MaxValue || definition.Settings["state"] is not JsonObject state)
            throw new FlowDiagnosticException(definition.Source, "SCHEMA", "Step scripts require periodMs and a numeric state mapping.");
        try { return new ScriptStepComponent(language, definition, TimeSpan.FromMilliseconds(milliseconds), state, ReadScalar); }
        catch (Exception error) when (error is ArgumentException or InvalidOperationException)
        { throw new FlowDiagnosticException(definition.Source, "SCHEMA", error.Message, error); }
    }

    public LanguageCapabilities Capabilities(string language) => languages.TryGetValue(language, out var found)
        ? found.Capabilities : throw new ArgumentException("Unsupported step-script language.", nameof(language));

    private static double ReadScalar(object? value) => value switch
    {
        Mat { IsScalar: true, Class: not MClass.Char } mat when mat.Im is null || mat.Im.All(v => v == 0) => mat.Re[0],
        byte or short or int or long or float or double or decimal => Convert.ToDouble(value, CultureInfo.InvariantCulture),
        _ => throw new InvalidOperationException("Step values must be finite real numeric scalars, not matrices, strings or complex values.")
    };
}
