namespace FlowSharp.Editor;

/// <summary>A node as the canvas shows it.</summary>
/// <param name="Positioned">True when the document stores a position (<c>ui: {x, y}</c>); otherwise the position was laid out automatically.</param>
/// <param name="Time">The node's own <c>time:</c> value (<c>inherit</c> when absent).</param>
/// <param name="Line">First and last line of the node in the YAML text, for mapping loader diagnostics back to the canvas.</param>
public sealed record NodeView(string Id, string Type, string Category, string Label, double X, double Y, bool Positioned,
    IReadOnlyList<string> Inputs, IReadOnlyList<string> Outputs, string Time, int Line, int EndLine)
{
    public double Height => CanvasGeometry.NodeHeight(Inputs.Count, Outputs.Count);
    public bool TimeDriven => NodeTemplates.IsTimeDriven(Type);
}

/// <summary>An edge. <paramref name="Derived"/> edges come from schema 1 <c>wires</c> and cannot be edited.
/// An endpoint inside an included group has an <c>Include</c> namespace and no port that the editor knows.</summary>
public sealed record EdgeView(string Id, string FromNode, string FromPort, string ToNode, string ToPort, string Type, bool Derived,
    string? FromInclude, string? ToInclude, bool Resolved, int Line, int EndLine);

public sealed record IncludeView(string Namespace, string File, string Time, int Line);

public sealed record FlowView(string Name, string? Description, int Schema, string FlowTime,
    IReadOnlyList<NodeView> Nodes, IReadOnlyList<EdgeView> Edges, IReadOnlyList<IncludeView> Includes);

/// <summary>An edit the document refuses, with a message fit for the user.</summary>
public sealed class FlowEditException(string message) : Exception(message);
