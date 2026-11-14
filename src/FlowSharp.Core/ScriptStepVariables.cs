using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace FlowSharp.Core;

/// <summary>The portable numeric binding subset shared by the loader and script-step bridge.</summary>
public static class ScriptStepVariables
{
    private static readonly HashSet<string> Reserved = new(StringComparer.OrdinalIgnoreCase)
    {
        "dt", "now", "resumed", "in", "for", "if", "while", "else", "elseif", "end", "function", "dim", "as",
        "return", "class", "def", "import", "try", "catch", "true", "false", "none", "null", "global", "break",
        "continue", "not", "and", "or", "then", "next", "sub", "select", "case", "with", "from", "yield", "async", "await"
    };

    public static void Validate(IReadOnlyList<string> inputs, IReadOnlyList<string> outputs, JsonObject state)
    {
        var names = new HashSet<string>(Reserved, StringComparer.OrdinalIgnoreCase);
        foreach (var name in inputs.Concat(outputs).Concat(state.Select(p => p.Key)))
            if (!Regex.IsMatch(name, "^[A-Za-z][A-Za-z0-9_]*$", RegexOptions.CultureInvariant) || !names.Add(name))
                throw new ArgumentException("Step bindings must be unique portable identifiers, distinct from reserved words and time variables.");
        foreach (var (_, node) in state)
            if (node is not JsonValue value || !(value.TryGetValue<long>(out _) || value.TryGetValue<double>(out var real) && double.IsFinite(real)))
                throw new InvalidOperationException("Step state must contain finite numeric values.");
    }
}
