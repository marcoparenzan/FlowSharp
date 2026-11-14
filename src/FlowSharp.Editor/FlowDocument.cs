using System.Globalization;
using System.Text.RegularExpressions;
using FlowSharp.Core;
using FlowSharp.Flows;
using YamlDotNet.Core;
using YamlDotNet.Core.Events;
using YamlDotNet.RepresentationModel;

namespace FlowSharp.Editor;

/// <summary>
/// A flow file (schema 2 YAML) as something an editor can change. It edits the YAML tree itself, so what is saved is what the loader reads:
/// there is no second format. Unknown keys, scalar styles (literal <c>code: |</c> blocks) and key order survive; <b>comments do not</b>
/// (YamlDotNet's representation model drops them, as in <see cref="FlowWriter"/>), which is why a save always keeps a backup.
/// Only the file's own nodes and edges are editable: included groups are shown, not edited. Schema 1 flows (<c>wires</c>) can be viewed
/// and migrated, not edited.
/// </summary>
public sealed class FlowDocument
{
    private static readonly Regex IdPattern = new("^[A-Za-z0-9_.-]+$", RegexOptions.CultureInvariant | RegexOptions.Compiled, TimeSpan.FromSeconds(1));
    private readonly YamlStream stream;
    private readonly YamlMappingNode root;

    private FlowDocument(string filePath, YamlStream stream, YamlMappingNode root) { FilePath = filePath; this.stream = stream; this.root = root; }

    public string FilePath { get; }

    public static FlowDocument Parse(string filePath, string yaml)
    {
        ArgumentNullException.ThrowIfNull(yaml);
        var stream = new YamlStream();
        try { stream.Load(new StringReader(yaml)); }
        catch (YamlException ex) { throw new FlowDiagnosticException(new(filePath, (int)ex.Start.Line, (int)ex.Start.Column), "YAML", "Invalid YAML syntax."); }
        if (stream.Documents.Count != 1 || stream.Documents[0].RootNode is not YamlMappingNode map)
            throw new FlowDiagnosticException(new(filePath), "YAML", "Expected exactly one mapping document.");
        return new(filePath, stream, map);
    }

    /// <summary>The current text.</summary>
    public string Yaml
    {
        get { using var writer = new StringWriter(CultureInfo.InvariantCulture); stream.Save(writer, false); return writer.ToString(); }
    }

    /// <summary>1, 2, or 0 when the file declares neither.</summary>
    public int Schema => Text(Get(root, "schema")) switch { "1" => 1, "2" => 2, _ => 0 };

    // ---- reading ----------------------------------------------------------------------------------------------------

    public IReadOnlyList<string> NodeIds => NodeMaps().Select(n => Text(Get(n, "id")) ?? "").ToArray();

    /// <summary>A snapshot for drawing. Built from a fresh parse of <see cref="Yaml"/>, so line numbers match the text the user sees.</summary>
    public FlowView View() => Parse(FilePath, Yaml).BuildView();

    /// <summary>The node or edge whose lines contain <paramref name="line"/> (1-based): how a loader diagnostic finds its place on the canvas.</summary>
    public (string Kind, string Id)? ElementAtLine(int line)
    {
        var view = View();
        foreach (var n in view.Nodes) if (line >= n.Line && line <= n.EndLine) return ("node", n.Id);
        foreach (var e in view.Edges) if (!e.Derived && line >= e.Line && line <= e.EndLine) return ("edge", e.Id);
        return null;
    }

    /// <summary>A node's own YAML, for the fallback "edit as YAML" box.</summary>
    public string NodeYaml(string id) => Dump(FindNode(id));

    public string EdgeYaml(string id) => Dump(FindEdge(id));

    /// <summary>A node's value for <paramref name="key"/> as text for a form field: the scalar itself, or inline YAML (<c>[a, b]</c>, <c>{ s: 0 }</c>) for a list or mapping. Null when the key is absent.</summary>
    public string? NodeValue(string id, string key)
    {
        var value = Get(FindNode(id), key);
        return value switch { null => null, YamlScalarNode s => s.Value, _ => DumpFlow(value) };
    }

    // ---- editing ----------------------------------------------------------------------------------------------------

    /// <summary>Adds a node of a palette type at a position and returns its id.</summary>
    public string AddNode(string type, double x, double y, string? id = null)
    {
        EnsureEditable();
        var template = NodeTemplates.Find(type) ?? throw new FlowEditException($"Unknown node type '{type}'.");
        var newId = UniqueId(id ?? type);
        if (!IdPattern.IsMatch(newId)) throw new FlowEditException("A node id can contain letters, digits, '_', '-' and '.'.");
        var node = new YamlMappingNode(S("id"), S(newId), S("type"), S(type)) { Style = MappingStyle.Block };
        foreach (var pair in ParseMapping(template.Yaml).Children) node.Children[pair.Key] = pair.Value;
        SetUi(node, x, y);
        EnsureSequence("nodes").Add(node);
        return newId;
    }

    public void MoveNode(string id, double x, double y) { EnsureEditable(); SetUi(FindNode(id), x, y); }

    /// <summary>Removes a node and every edge that touches it.</summary>
    public void DeleteNode(string id)
    {
        EnsureEditable();
        var node = FindNode(id);
        EnsureSequence("nodes").Children.Remove(node);
        if (Sequence("edges") is { } edges)
            foreach (var edge in edges.Children.OfType<YamlMappingNode>().Where(e => Touches(e, id)).ToList()) edges.Children.Remove(edge);
    }

    /// <summary>Renames a node and follows the rename in the edges.</summary>
    public void RenameNode(string oldId, string newId)
    {
        EnsureEditable();
        if (!IdPattern.IsMatch(newId)) throw new FlowEditException("A node id can contain letters, digits, '_', '-' and '.'.");
        var node = FindNode(oldId);
        if (oldId == newId) return;
        if (AllIds().Contains(newId)) throw new FlowEditException($"'{newId}' is already used by a node or an edge.");
        node.Children[S("id")] = S(newId);
        if (Sequence("edges") is not { } edges) return;
        foreach (var edge in edges.Children.OfType<YamlMappingNode>())
            foreach (var key in new[] { "from", "to" })
            {
                var endpoint = Get(edge, key);
                if (endpoint is YamlScalarNode s && s.Value == oldId) edge.Children[S(key)] = S(newId);
                else if (endpoint is YamlMappingNode m && Text(Get(m, "node")) == oldId) m.Children[S("node")] = S(newId);
            }
    }

    /// <summary>Connects an output port to an input port. A port may be omitted when the node has exactly one port in that direction.</summary>
    public string AddEdge(string fromNode, string? fromPort, string toNode, string? toPort)
    {
        EnsureEditable();
        var from = FindNode(fromNode); var to = FindNode(toNode);
        var outputs = Outputs(from); var inputs = Inputs(to);
        var timePort = toPort == FlowGraph.TimePort;
        if (timePort && !NodeTemplates.IsTimeDriven(Text(Get(to, "type"))))
            throw new FlowEditException($"'{toNode}' is not time-driven (pid, first-order, script-step): only those have a time port.");
        var fp = ResolvePort(fromNode, fromPort, outputs, "output"); var tp = timePort ? FlowGraph.TimePort : ResolvePort(toNode, toPort, inputs, "input");
        foreach (var existing in EdgeMaps())
        {
            var (ef, efp) = Endpoint(Get(existing, "from")); var (et, etp) = Endpoint(Get(existing, "to"));
            var sameTarget = timePort ? etp == FlowGraph.TimePort : etp != FlowGraph.TimePort && (etp ?? tp) == tp;
            if (ef == fromNode && et == toNode && (efp ?? fp) == fp && sameTarget) throw new FlowEditException("These ports are already connected.");
        }
        var edge = new YamlMappingNode(S("id"), S(UniqueId(FlowGraph.WireEdgeId(fromNode, fp, toNode, tp))),
            S("from"), MakeEndpoint(fromNode, fp, outputs),
            S("to"), timePort ? new YamlMappingNode(S("node"), S(toNode), S("port"), S(FlowGraph.TimePort)) { Style = MappingStyle.Flow } : MakeEndpoint(toNode, tp, inputs)) { Style = MappingStyle.Flow };
        EnsureSequence("edges").Add(edge);
        return Text(Get(edge, "id"))!;
    }

    public void DeleteEdge(string id)
    {
        EnsureEditable();
        EnsureSequence("edges").Children.Remove(FindEdge(id));
    }

    /// <summary>Replaces a node with edited YAML. The id must stay the same (use <see cref="RenameNode"/>); the position is kept if the text has none.</summary>
    public void SetNodeYaml(string id, string yaml)
    {
        EnsureEditable();
        var old = FindNode(id);
        var edited = ParseMapping(yaml);
        if (Text(Get(edited, "id")) != id) throw new FlowEditException("The id must not change here; rename the node instead.");
        if (Text(Get(edited, "type")) is null) throw new FlowEditException("A node needs a type.");
        if (Get(edited, "ui") is null && Get(old, "ui") is { } ui) edited.Children[S("ui")] = ui;
        Replace("nodes", old, edited);
    }

    public void SetEdgeYaml(string id, string yaml)
    {
        EnsureEditable();
        var old = FindEdge(id);
        var edited = ParseMapping(yaml);
        if (Text(Get(edited, "id")) != id) throw new FlowEditException("The id must not change here.");
        if (Get(edited, "from") is null || Get(edited, "to") is null) throw new FlowEditException("An edge needs from and to.");
        Replace("edges", old, edited);
    }

    /// <summary>Sets a plain text value (label, language, ...); empty removes the key. Quoting is handled by the YAML writer.</summary>
    public void SetNodeText(string id, string key, string? text)
    {
        EnsureEditable();
        var node = FindNode(id);
        if (string.IsNullOrEmpty(text)) node.Children.Remove(S(key));
        else node.Children[S(key)] = S(text);
    }

    /// <summary>Sets a script as a literal block, the only multi-line form the loader accepts for code.</summary>
    public void SetNodeCode(string id, string code)
    {
        EnsureEditable();
        var normalized = code.Replace("\r\n", "\n", StringComparison.Ordinal);
        if (!normalized.EndsWith('\n')) normalized += "\n";
        var node = FindNode(id);
        node.Style = MappingStyle.Block;   // a literal block cannot live inside a flow mapping
        node.Children[S("code")] = new YamlScalarNode(normalized) { Style = ScalarStyle.Literal };
    }

    /// <summary>Sets a value written as inline YAML (<c>100</c>, <c>true</c>, <c>[a, b]</c>, <c>{ s: 0 }</c>); empty removes the key.</summary>
    public void SetNodeValue(string id, string key, string? yamlValue)
    {
        EnsureEditable();
        var node = FindNode(id);
        if (string.IsNullOrWhiteSpace(yamlValue)) { node.Children.Remove(S(key)); return; }
        YamlNode value;
        try { value = ParseMapping("v: " + yamlValue.Trim()).Children[S("v")]; }
        catch (Exception ex) when (ex is FlowDiagnosticException or KeyNotFoundException) { throw new FlowEditException($"'{yamlValue}' is not a valid YAML value."); }
        node.Children[S(key)] = value;
    }

    /// <summary>Names the node's ports; <c>null</c> removes the key (the defaults apply). Existing edges are not rewritten: validate afterwards.</summary>
    public void SetNodePorts(string id, IReadOnlyList<string>? inputs, IReadOnlyList<string>? outputs)
    {
        EnsureEditable();
        var node = FindNode(id);
        SetPortList(node, "inputs", inputs); SetPortList(node, "outputs", outputs);
    }

    /// <summary>Names only the input ports; <c>null</c> removes the list (the default <c>in</c> applies).</summary>
    public void SetNodeInputs(string id, IReadOnlyList<string>? names) { EnsureEditable(); SetPortList(FindNode(id), "inputs", names); }

    /// <summary>Names only the output ports; <c>null</c> removes the list (the default <c>out</c> applies).</summary>
    public void SetNodeOutputs(string id, IReadOnlyList<string>? names) { EnsureEditable(); SetPortList(FindNode(id), "outputs", names); }

    /// <summary><c>inherit</c> removes the key.</summary>
    public void SetNodeTime(string id, string time) { EnsureEditable(); SetTime(FindNode(id), time); }

    public void SetFlowTime(string time) { EnsureEditable(); SetTime(root, time); }

    /// <summary>A copy of this document converted from schema 1 to schema 2 (see <see cref="FlowMigration"/>), or this one if it already is schema 2.</summary>
    public FlowDocument MigrateToSchema2() =>
        FlowMigration.ToSchema2(FilePath, Yaml) is { } text ? Parse(FilePath, text) : this;

    // ---- view -------------------------------------------------------------------------------------------------------

    private FlowView BuildView()
    {
        var nodeMaps = NodeMaps().ToList();
        var ids = nodeMaps.Select(n => Text(Get(n, "id")) ?? "").ToList();
        var lines = SequenceLines(Sequence("nodes"));
        var nodes = new List<NodeView>();
        for (var i = 0; i < nodeMaps.Count; i++)
        {
            var n = nodeMaps[i];
            var type = Text(Get(n, "type")) ?? "?";
            var (x, y, positioned) = ReadUi(n);
            nodes.Add(new NodeView(ids[i], type, NodeTemplates.CategoryOf(type), Text(Get(n, "label")) ?? Text(Get(n, "name")) ?? ids[i], x, y, positioned,
                Inputs(n), Outputs(n), Text(Get(n, "time")) ?? "inherit", lines[i].Start, lines[i].End));
        }

        var includes = new List<IncludeView>();
        if (Sequence("include") is { } includeSeq)
            foreach (var entry in includeSeq.Children)
                includes.Add(entry switch
                {
                    YamlScalarNode s => new IncludeView("", s.Value ?? "", "inherit", (int)s.Start.Line),
                    YamlMappingNode m => new IncludeView(Text(Get(m, "as")) ?? "", Text(Get(m, "file")) ?? "", Text(Get(m, "time")) ?? "inherit", (int)m.Start.Line),
                    _ => new IncludeView("", "", "inherit", (int)entry.Start.Line)
                });

        var byId = nodes.ToDictionary(n => n.Id, StringComparer.Ordinal);
        var edges = new List<EdgeView>();
        var edgeMaps = EdgeMaps().ToList();
        var edgeLines = SequenceLines(Sequence("edges"));
        for (var i = 0; i < edgeMaps.Count; i++)
        {
            var e = edgeMaps[i];
            var (from, fromPort) = Endpoint(Get(e, "from")); var (to, toPort) = Endpoint(Get(e, "to"));
            ResolveEndpoint(from, fromPort, byId, includes, output: true, out var fp, out var fromInclude, out var fromOk);
            ResolveEndpoint(to, toPort, byId, includes, output: false, out var tp, out var toInclude, out var toOk);
            edges.Add(new EdgeView(Text(Get(e, "id")) ?? $"edge-{i + 1}", from, fp, to, tp, Text(Get(e, "type")) ?? "forward", false,
                fromInclude, toInclude, fromOk && toOk, edgeLines[i].Start, edgeLines[i].End));
        }
        if (Schema == 1) edges.AddRange(DerivedEdges(nodeMaps, ids));

        return new FlowView(Text(Get(root, "name")) ?? "flow", Text(Get(root, "description")), Schema, Text(Get(root, "time")) ?? "inherit",
            Layout(nodes, edges), edges, includes);
    }

    private static void ResolveEndpoint(string node, string? port, Dictionary<string, NodeView> byId, List<IncludeView> includes, bool output,
        out string resolvedPort, out string? include, out bool ok)
    {
        include = null;
        if (byId.TryGetValue(node, out var view))
        {
            var ports = output ? view.Outputs : view.Inputs;
            if (!output && port == FlowGraph.TimePort) { resolvedPort = port; ok = view.TimeDriven; return; }   // the reserved time port
            if (port is null) { ok = ports.Count == 1; resolvedPort = ok ? ports[0] : ""; return; }
            resolvedPort = port; ok = ports.Contains(port); return;
        }
        var slash = node.IndexOf('/', StringComparison.Ordinal);
        if (slash > 0 && includes.Any(i => i.Namespace == node[..slash])) { include = node[..slash]; resolvedPort = port ?? ""; ok = true; return; }
        resolvedPort = port ?? ""; ok = false;   // points at a node that does not exist
    }

    private IEnumerable<EdgeView> DerivedEdges(List<YamlMappingNode> nodeMaps, List<string> ids)
    {
        foreach (var n in nodeMaps)
        {
            if (Get(n, "wires") is not YamlSequenceNode wires) continue;
            var id = Text(Get(n, "id")) ?? "";
            var outputs = Outputs(n);
            for (var p = 0; p < wires.Children.Count && p < outputs.Count; p++)
            {
                var seen = new Dictionary<string, int>(StringComparer.Ordinal);
                foreach (var target in (wires.Children[p] as YamlSequenceNode)?.Children.OfType<YamlScalarNode>() ?? [])
                {
                    var t = target.Value ?? "";
                    var count = seen[t] = seen.GetValueOrDefault(t) + 1;
                    var known = ids.Contains(t);
                    var input = known ? Inputs(nodeMaps[ids.IndexOf(t)])[0] : "in";
                    yield return new EdgeView(FlowGraph.WireEdgeId(id, outputs[p], t, input, count), id, outputs[p], t, input, "forward", true, null, null, known, (int)n.Start.Line, (int)n.Start.Line);
                }
            }
        }
    }

    /// <summary>Keeps stored positions and lays the others out in columns by distance from the sources, in document order.</summary>
    private static IReadOnlyList<NodeView> Layout(List<NodeView> nodes, List<EdgeView> edges)
    {
        if (nodes.All(n => n.Positioned)) return nodes;
        var layer = nodes.ToDictionary(n => n.Id, _ => 0, StringComparer.Ordinal);
        for (var pass = 0; pass < nodes.Count; pass++)
        {
            var changed = false;
            foreach (var e in edges)
                if (layer.TryGetValue(e.FromNode, out var a) && layer.TryGetValue(e.ToNode, out var b) && b < a + 1 && a + 1 < nodes.Count) { layer[e.ToNode] = a + 1; changed = true; }
            if (!changed) break;
        }
        var rows = new Dictionary<int, int>();
        var result = new List<NodeView>();
        foreach (var n in nodes)
        {
            if (n.Positioned) { result.Add(n); continue; }
            var l = layer[n.Id]; var row = rows.GetValueOrDefault(l); rows[l] = row + 1;
            result.Add(n with { X = 60 + l * 260, Y = 60 + row * 130 });
        }
        return result;
    }

    // ---- helpers ----------------------------------------------------------------------------------------------------

    private static YamlScalarNode S(string value) => new(value);
    private static YamlNode? Get(YamlMappingNode map, string key) => map.Children.TryGetValue(S(key), out var n) ? n : null;
    private static string? Text(YamlNode? node) => (node as YamlScalarNode)?.Value;

    private YamlSequenceNode? Sequence(string key) => Get(root, key) as YamlSequenceNode;

    private YamlSequenceNode EnsureSequence(string key)
    {
        // A sequence written as "nodes: []" is a flow sequence; items added to it would be written inline, where a multi-line script
        // cannot be a literal block. Editing turns it into a block sequence.
        if (Get(root, key) is YamlSequenceNode existing) { existing.Style = SequenceStyle.Block; return existing; }
        var created = new YamlSequenceNode { Style = SequenceStyle.Block };
        root.Children[S(key)] = created;
        return created;
    }

    private IEnumerable<YamlMappingNode> NodeMaps() => (Sequence("nodes")?.Children ?? Array.Empty<YamlNode>()).OfType<YamlMappingNode>();
    private IEnumerable<YamlMappingNode> EdgeMaps() => (Sequence("edges")?.Children ?? Array.Empty<YamlNode>()).OfType<YamlMappingNode>();

    private YamlMappingNode FindNode(string id) =>
        NodeMaps().FirstOrDefault(n => Text(Get(n, "id")) == id) ?? throw new FlowEditException($"Unknown node '{id}'.");

    private YamlMappingNode FindEdge(string id) =>
        EdgeMaps().FirstOrDefault(e => Text(Get(e, "id")) == id) ?? throw new FlowEditException($"Unknown edge '{id}'.");

    private HashSet<string> AllIds() => NodeMaps().Concat(EdgeMaps()).Select(m => Text(Get(m, "id")) ?? "").ToHashSet(StringComparer.Ordinal);

    private string UniqueId(string baseId)
    {
        var used = AllIds();
        if (!used.Contains(baseId)) return baseId;
        for (var i = 2; ; i++) { var candidate = $"{baseId}-{i}"; if (!used.Contains(candidate)) return candidate; }
    }

    private void EnsureEditable()
    {
        if (Schema != 2) throw new FlowEditException(Schema == 1
            ? "This flow uses schema 1 (wires). Migrate it to schema 2 before editing."
            : "The file has no 'schema: 2' line.");
    }

    private static IReadOnlyList<string> Inputs(YamlMappingNode node) =>
        Get(node, "inputs") is YamlSequenceNode seq ? seq.Children.OfType<YamlScalarNode>().Select(c => c.Value ?? "").ToArray() : FlowGraph.DefaultInputs;

    private static IReadOnlyList<string> Outputs(YamlMappingNode node) => Get(node, "outputs") switch
    {
        YamlSequenceNode seq => seq.Children.OfType<YamlScalarNode>().Select(c => c.Value ?? "").ToArray(),
        YamlScalarNode { Value: { } v } when int.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n is >= 1 and <= 1024 => FlowGraph.DefaultOutputs(n),
        _ => FlowGraph.DefaultOutputs(1)
    };

    private static (string Node, string? Port) Endpoint(YamlNode? node) => node switch
    {
        YamlScalarNode s => (s.Value ?? "", null),
        YamlMappingNode m => (Text(Get(m, "node")) ?? "", Text(Get(m, "port"))),
        _ => ("", null)
    };

    private static string ResolvePort(string node, string? port, IReadOnlyList<string> ports, string kind)
    {
        if (port is null)
            return ports.Count == 1 ? ports[0] : throw new FlowEditException($"'{node}' has several {kind} ports; choose one.");
        return ports.Contains(port) ? port : throw new FlowEditException($"'{node}' has no {kind} port '{port}'.");
    }

    private static YamlNode MakeEndpoint(string node, string port, IReadOnlyList<string> ports) =>
        ports.Count == 1 ? S(node) : new YamlMappingNode(S("node"), S(node), S("port"), S(port)) { Style = MappingStyle.Flow };

    private static bool Touches(YamlMappingNode edge, string nodeId) =>
        Endpoint(Get(edge, "from")).Node == nodeId || Endpoint(Get(edge, "to")).Node == nodeId;

    private static void SetPortList(YamlMappingNode node, string key, IReadOnlyList<string>? names)
    {
        if (names is null) { node.Children.Remove(S(key)); return; }
        foreach (var name in names)
            if (!IdPattern.IsMatch(name) || name.Contains('.', StringComparison.Ordinal)) throw new FlowEditException($"'{name}' is not a valid port name (letters, digits, '_' and '-').");
        if (names.Count == 0) throw new FlowEditException("A node needs at least one port in each direction; remove the list to use the default.");
        if (names.Distinct(StringComparer.Ordinal).Count() != names.Count) throw new FlowEditException("Port names must be unique.");
        node.Children[S(key)] = new YamlSequenceNode(names.Select(n => (YamlNode)S(n))) { Style = SequenceStyle.Flow };
    }

    private static void SetTime(YamlMappingNode map, string time)
    {
        if (time is not ("inherit" or "enable" or "disable")) throw new FlowEditException("time must be inherit, enable or disable.");
        if (time == "inherit") map.Children.Remove(S("time")); else map.Children[S("time")] = S(time);
    }

    private static void SetUi(YamlMappingNode node, double x, double y)
    {
        var xs = S(CanvasGeometry.Fmt(Math.Round(x))); var ys = S(CanvasGeometry.Fmt(Math.Round(y)));
        if (Get(node, "ui") is YamlMappingNode ui) { ui.Children[S("x")] = xs; ui.Children[S("y")] = ys; }
        else node.Children[S("ui")] = new YamlMappingNode(S("x"), xs, S("y"), ys) { Style = MappingStyle.Flow };
    }

    private static (double X, double Y, bool Positioned) ReadUi(YamlMappingNode node)
    {
        if (Get(node, "ui") is YamlMappingNode ui
            && double.TryParse(Text(Get(ui, "x")), NumberStyles.Float, CultureInfo.InvariantCulture, out var x)
            && double.TryParse(Text(Get(ui, "y")), NumberStyles.Float, CultureInfo.InvariantCulture, out var y)) return (x, y, true);
        return (0, 0, false);
    }

    private void Replace(string key, YamlMappingNode old, YamlMappingNode replacement)
    {
        var children = EnsureSequence(key).Children;
        children[children.IndexOf(old)] = replacement;
    }

    private static YamlMappingNode ParseMapping(string yaml)
    {
        var s = new YamlStream();
        try { s.Load(new StringReader(yaml)); }
        catch (YamlException ex) { throw new FlowEditException($"Invalid YAML (line {ex.Start.Line}, column {ex.Start.Column})."); }
        return s.Documents.Count == 1 && s.Documents[0].RootNode is YamlMappingNode map ? map : throw new FlowEditException("Expected a YAML mapping.");
    }

    /// <summary>The element as text for the "edit as YAML" box: always block style (one key per line), whatever the file uses.</summary>
    private static string Dump(YamlNode node)
    {
        var map = node as YamlMappingNode;
        var style = map?.Style;
        if (map is not null) map.Style = MappingStyle.Block;
        try
        {
            using var writer = new StringWriter(CultureInfo.InvariantCulture);
            new YamlStream(new YamlDocument(node)).Save(writer, false);
            return writer.ToString().TrimEnd();
        }
        finally { if (map is not null && style is { } original) map.Style = original; }
    }

    private static string DumpFlow(YamlNode node)
    {
        var map = node as YamlMappingNode; var seq = node as YamlSequenceNode;
        var mapStyle = map?.Style; var seqStyle = seq?.Style;
        if (map is not null) map.Style = MappingStyle.Flow;
        if (seq is not null) seq.Style = SequenceStyle.Flow;
        try
        {
            using var writer = new StringWriter(CultureInfo.InvariantCulture);
            new YamlStream(new YamlDocument(node)).Save(writer, false);
            return writer.ToString().Trim();
        }
        finally
        {
            if (map is not null && mapStyle is { } m) map.Style = m;
            if (seq is not null && seqStyle is { } s) seq.Style = s;
        }
    }

    /// <summary>First and last line of each element: a block element ends on the line before the next one starts.</summary>
    private static (int Start, int End)[] SequenceLines(YamlSequenceNode? seq)
    {
        if (seq is null) return [];
        var result = new (int, int)[seq.Children.Count];
        for (var i = 0; i < result.Length; i++)
        {
            var start = (int)seq.Children[i].Start.Line;
            var end = i + 1 < result.Length ? (int)seq.Children[i + 1].Start.Line - 1 : (int)seq.Children[i].End.Line;
            result[i] = (start, Math.Max(start, end));
        }
        return result;
    }
}
