using FlowSharp.Core;
using FlowSharp.Editor;
using FlowSharp.Flows;

namespace FlowSharp.Tests;

/// <summary>The editable flow document: what the canvas sees, every edit, and that the result is something the real loader accepts.</summary>
public sealed class EditorDocumentTests
{
    private readonly string root = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "EditorDocumentTests", Guid.NewGuid().ToString("N"));
    private string FullPath => Path.Combine(root, "flow.yaml");
    private FlowLoader Loader => new(root, Path.Combine(root, "secrets"), _ => "placeholder", (_, _) => Task.FromResult("placeholder"));
    public EditorDocumentTests() => Directory.CreateDirectory(root);

    private FlowDocument Doc(string yaml) => FlowDocument.Parse(FullPath, yaml);

    // Loads the document's current text with the real loader without writing it anywhere.
    private async Task<FlowDefinition> Load(FlowDocument doc) =>
        await Loader.LoadAsync("flow.yaml", new Dictionary<string, string> { [FullPath] = doc.Yaml });

    private const string Sample = """
        schema: 2
        name: sample
        # a comment that the writer cannot keep
        nodes:
          - { id: src, type: inject, once: true, payload: 1, ui: { x: 40, y: 40 } }
          - id: split
            type: script
            outputs: [hot, cold]
            description: kept
            code: |
              If msg.Payload > 20 Then
                  Send(1, msg)
              End If
            ui: { x: 300, y: 40 }
          - { id: mix, type: debug, inputs: [a, b], ui: { x: 600, y: 40 } }
        edges:
          - { id: e1, from: src, to: split }
          - { id: e2, from: { node: split, port: hot }, to: { node: mix, port: a } }
        """;

    // ---- time port ----------------------------------------------------------------------------------------------------

    private const string WithPid = """
        schema: 2
        nodes:
          - { id: src, type: inject, once: true, payload: 1, ui: { x: 40, y: 40 } }
          - { id: ctl, type: pid, inputs: [setpoint, measure], periodMs: 100, ui: { x: 300, y: 40 } }
          - { id: log, type: debug, ui: { x: 600, y: 40 } }
        """;

    [Fact]
    public async Task An_output_can_be_connected_to_the_time_port_of_a_time_driven_node()
    {
        var doc = Doc(WithPid);
        Assert.True(doc.View().Nodes.Single(n => n.Id == "ctl").TimeDriven);
        Assert.False(doc.View().Nodes.Single(n => n.Id == "log").TimeDriven);
        var id = doc.AddEdge("src", null, "ctl", "time");
        Assert.Equal("src.out--ctl.time", id);
        var edge = doc.View().Edges.Single(e => e.Id == id);
        Assert.Equal("time", edge.ToPort);
        Assert.True(edge.Resolved);
        Assert.Contains("port: time", doc.Yaml);
        var flow = await Load(doc);   // the real loader accepts it
        Assert.Equal("time", flow.Edges.Single().To.Port);
        // the same ports twice are refused; the data port of the same node is a different port and is allowed
        Assert.Throws<FlowEditException>(() => doc.AddEdge("src", null, "ctl", "time"));
        doc.AddEdge("src", null, "ctl", "setpoint");
        Assert.Equal(2, doc.View().Edges.Count);
    }

    [Fact]
    public void A_node_that_is_not_time_driven_has_no_time_port()
    {
        var doc = Doc(WithPid);
        var error = Assert.Throws<FlowEditException>(() => doc.AddEdge("src", null, "log", "time"));
        Assert.Contains("not time-driven", error.Message);
    }
    // ---- view ------------------------------------------------------------------------------------------------------

    [Fact]
    public void View_resolves_ports_edges_positions_and_lines()
    {
        var view = Doc(Sample).View();
        Assert.Equal(("sample", 2), (view.Name, view.Schema));
        Assert.Equal(["src", "split", "mix"], view.Nodes.Select(n => n.Id));
        var split = view.Nodes[1];
        Assert.Equal(["in"], split.Inputs);
        Assert.Equal(["hot", "cold"], split.Outputs);
        Assert.Equal(["a", "b"], view.Nodes[2].Inputs);
        Assert.Equal(["out"], view.Nodes[0].Outputs);                                   // default output
        Assert.All(view.Nodes, n => Assert.True(n.Positioned));
        Assert.Equal((300.0, 40.0), (split.X, split.Y));
        var e1 = view.Edges.Single(e => e.Id == "e1");
        Assert.Equal(("src", "out", "split", "in", true), (e1.FromNode, e1.FromPort, e1.ToNode, e1.ToPort, e1.Resolved));   // single ports may be omitted
        var e2 = view.Edges.Single(e => e.Id == "e2");
        Assert.Equal(("hot", "a"), (e2.FromPort, e2.ToPort));
        Assert.All(view.Edges, e => Assert.False(e.Derived));
        Assert.True(view.Nodes[1].EndLine > view.Nodes[1].Line);                        // the multi-line script node spans several lines
        Assert.True(view.Nodes[0].Line < view.Nodes[1].Line);
    }

    [Fact]
    public void Output_count_is_understood_and_unresolvable_edges_are_flagged()
    {
        var view = Doc("""
            schema: 2
            nodes:
              - { id: a, type: script, outputs: 2, code: 'x' }
              - { id: b, type: debug, inputs: [p, q] }
            edges:
              - { id: ok, from: { node: a, port: out2 }, to: { node: b, port: q } }
              - { id: ambiguous, from: a, to: b }
              - { id: ghost, from: a, to: nowhere }
              - { id: badport, from: { node: a, port: nope }, to: { node: b, port: p } }
            """).View();
        Assert.Equal(["out1", "out2"], view.Nodes[0].Outputs);
        Assert.True(view.Edges.Single(e => e.Id == "ok").Resolved);
        Assert.False(view.Edges.Single(e => e.Id == "ambiguous").Resolved);             // two ports on each side: the port must be named
        Assert.False(view.Edges.Single(e => e.Id == "ghost").Resolved);
        Assert.False(view.Edges.Single(e => e.Id == "badport").Resolved);
    }

    [Fact]
    public void Nodes_without_a_stored_position_are_laid_out_in_columns_and_the_layout_is_stable()
    {
        const string yaml = """
            schema: 2
            nodes:
              - { id: a, type: inject }
              - { id: b, type: script, code: 'x' }
              - { id: c, type: debug }
              - { id: d, type: debug }
            edges:
              - { id: e1, from: a, to: b }
              - { id: e2, from: b, to: c }
              - { id: e3, from: b, to: d }
            """;
        var nodes = Doc(yaml).View().Nodes;
        Assert.All(nodes, n => Assert.False(n.Positioned));
        Assert.Equal([60.0, 320.0, 580.0, 580.0], nodes.Select(n => n.X));              // columns by distance from the source
        Assert.Equal([60.0, 60.0, 60.0, 190.0], nodes.Select(n => n.Y));                // rows in document order
        Assert.Equal(nodes.Select(n => (n.Id, n.X, n.Y)), Doc(yaml).View().Nodes.Select(n => (n.Id, n.X, n.Y)));
    }

    [Fact]
    public void Layout_survives_a_cycle()
    {
        var nodes = Doc("""
            schema: 2
            nodes: [{ id: a, type: debug }, { id: b, type: debug }]
            edges: [{ id: x, from: a, to: b }, { id: y, from: b, to: a }]
            """).View().Nodes;
        Assert.Equal(2, nodes.Count);
    }

    // ---- editing ---------------------------------------------------------------------------------------------------

    [Fact]
    public void Round_trip_keeps_code_blocks_unknown_keys_and_order_but_not_comments()
    {
        var doc = Doc(Sample);
        var again = Doc(doc.Yaml);
        var view = again.View();
        Assert.Equal(["src", "split", "mix"], view.Nodes.Select(n => n.Id));
        Assert.Contains("description: kept", doc.Yaml);
        Assert.Contains("code: |", doc.Yaml);                                           // still a literal block
        Assert.DoesNotContain("a comment that the writer cannot keep", doc.Yaml);       // the documented limit
        Assert.Equal(doc.Yaml, again.Yaml);                                             // stable
    }

    [Fact]
    public async Task Every_palette_type_added_to_an_empty_flow_loads_with_the_real_loader()
    {
        foreach (var template in NodeTemplates.All)
        {
            var doc = Doc("schema: 2\nconnections: { broker: { type: mqtt, host: localhost } }\nnodes: []\n");
            var id = doc.AddNode(template.Type, 100, 50);
            Assert.Equal(template.Type, id);
            var flow = await Load(doc);                                                  // throws a located diagnostic if the body is wrong
            Assert.Equal(template.Type, Assert.Single(flow.Nodes).Type);
            var view = doc.View().Nodes.Single();
            Assert.Equal((100.0, 50.0, true), (view.X, view.Y, view.Positioned));
            Assert.Equal(template.Category, view.Category);
        }
    }

    [Fact]
    public void Added_nodes_get_unique_ids_and_unknown_types_are_refused()
    {
        var doc = Doc("schema: 2\nnodes: []\n");
        Assert.Equal("debug", doc.AddNode("debug", 0, 0));
        Assert.Equal("debug-2", doc.AddNode("debug", 10, 10));
        Assert.Equal("debug-3", doc.AddNode("debug", 20, 20));
        Assert.Equal("custom", doc.AddNode("debug", 0, 0, "custom"));
        Assert.Throws<FlowEditException>(() => doc.AddNode("nope", 0, 0));
        Assert.Throws<FlowEditException>(() => doc.AddNode("debug", 0, 0, "bad id"));
    }

    [Fact]
    public void Move_stores_the_position_as_ui_and_Delete_removes_the_node_with_its_edges()
    {
        var doc = Doc(Sample);
        doc.MoveNode("mix", 701.4, 99.6);
        var mix = doc.View().Nodes.Single(n => n.Id == "mix");
        Assert.Equal((701.0, 100.0), (mix.X, mix.Y));
        doc.DeleteNode("split");
        var view = doc.View();
        Assert.Equal(["src", "mix"], view.Nodes.Select(n => n.Id));
        Assert.Empty(view.Edges);                                                       // e1 and e2 both touched split
        Assert.Throws<FlowEditException>(() => doc.DeleteNode("split"));
    }

    [Fact]
    public async Task Rename_follows_edges_and_refuses_duplicates_and_invalid_ids()
    {
        var doc = Doc(Sample);
        doc.RenameNode("split", "classify");
        var view = doc.View();
        Assert.Equal("classify", view.Edges.Single(e => e.Id == "e1").ToNode);
        Assert.Equal("classify", view.Edges.Single(e => e.Id == "e2").FromNode);
        Assert.True(view.Edges.All(e => e.Resolved));
        _ = await Load(doc);
        Assert.Throws<FlowEditException>(() => doc.RenameNode("classify", "mix"));      // a node
        Assert.Throws<FlowEditException>(() => doc.RenameNode("classify", "e1"));       // an edge: ids share one space
        Assert.Throws<FlowEditException>(() => doc.RenameNode("classify", "has space"));
    }

    [Fact]
    public async Task AddEdge_writes_single_ports_as_plain_ids_and_named_ports_as_mappings()
    {
        var doc = Doc("""
            schema: 2
            nodes:
              - { id: a, type: script, outputs: [hot, cold], code: 'x' }
              - { id: b, type: debug, inputs: [p, q] }
              - { id: c, type: debug }
            """);
        var toC = doc.AddEdge("a", "cold", "c", null);                                  // c has one input: port omitted
        var toB = doc.AddEdge("a", "hot", "b", "q");
        Assert.Equal("a.cold--c.in", toC);
        Assert.Contains("to: c", doc.Yaml);
        Assert.Contains("port: hot", doc.Yaml);
        var view = doc.View();
        Assert.All(view.Edges, e => Assert.True(e.Resolved));
        Assert.Equal("q", view.Edges.Single(e => e.Id == toB).ToPort);
        _ = await Load(doc);
        Assert.Throws<FlowEditException>(() => doc.AddEdge("a", "hot", "b", "q"));      // already connected
        Assert.Throws<FlowEditException>(() => doc.AddEdge("a", null, "c", null));      // a has two outputs: name one
        Assert.Throws<FlowEditException>(() => doc.AddEdge("a", "nope", "c", null));
        Assert.Throws<FlowEditException>(() => doc.AddEdge("a", "hot", "zzz", null));
        doc.DeleteEdge(toC);
        Assert.Single(doc.View().Edges);
        Assert.Throws<FlowEditException>(() => doc.DeleteEdge(toC));
    }

    [Fact]
    public async Task Fan_in_and_fan_out_and_loops_are_allowed()
    {
        var doc = Doc("schema: 2\nnodes: [{ id: a, type: inject }, { id: b, type: debug }, { id: c, type: debug }]\n");
        doc.AddEdge("a", null, "b", null); doc.AddEdge("a", null, "c", null);          // fan-out
        doc.AddEdge("c", null, "b", null);                                              // fan-in
        doc.AddEdge("b", null, "b", null);                                              // a self loop
        Assert.Equal(4, doc.View().Edges.Count);
        _ = await Load(doc);
    }

    [Fact]
    public async Task Node_properties_code_ports_time_and_raw_yaml_can_be_edited()
    {
        var doc = Doc(Sample);
        doc.SetNodeText("src", "label", "Source: first");                              // a colon: the writer must quote
        doc.SetNodeValue("src", "payload", "{ a: 1 }");
        doc.SetNodeCode("split", "If msg.Payload > 5 Then\r\n    Send(1, msg)\r\nEnd If");
        doc.SetNodeTime("src", "disable");
        doc.SetFlowTime("enable");
        var flow = await Load(doc);
        Assert.Equal(TimeParticipation.Disable, flow.Nodes.Single(n => n.Id == "src").Time);
        Assert.Equal(TimeParticipation.Enable, flow.Nodes.Single(n => n.Id == "mix").Time);   // the flow value reaches nodes without their own
        Assert.Contains("msg.Payload > 5", flow.Nodes.Single(n => n.Id == "split").Code);
        Assert.Equal("Source: first", doc.View().Nodes[0].Label);

        doc.SetNodeTime("src", "inherit"); doc.SetNodeText("src", "label", null); doc.SetNodeValue("src", "payload", "");
        Assert.DoesNotContain("label", doc.NodeYaml("src"));
        Assert.DoesNotContain("payload", doc.NodeYaml("src"));
        Assert.DoesNotContain("time", doc.NodeYaml("src"));

        doc.SetNodePorts("mix", ["x", "y", "z"], null);
        Assert.Equal(["x", "y", "z"], doc.View().Nodes.Single(n => n.Id == "mix").Inputs);
        doc.SetNodePorts("mix", null, null);
        Assert.Equal(["in"], doc.View().Nodes.Single(n => n.Id == "mix").Inputs);

        var yaml = doc.NodeYaml("mix").Replace("type: debug", "type: debug\nlabel: edited");
        doc.SetNodeYaml("mix", yaml);
        Assert.Equal("edited", doc.View().Nodes.Single(n => n.Id == "mix").Label);
        Assert.True(doc.View().Nodes.Single(n => n.Id == "mix").Positioned);            // the position survived the replacement
        Assert.Throws<FlowEditException>(() => doc.SetNodeYaml("mix", "id: other\ntype: debug"));
        Assert.Throws<FlowEditException>(() => doc.SetNodeYaml("mix", "id: mix"));
        Assert.Throws<FlowEditException>(() => doc.SetNodeYaml("mix", "[not a mapping]"));
        Assert.Throws<FlowEditException>(() => doc.SetNodeTime("mix", "sometimes"));
        Assert.Throws<FlowEditException>(() => doc.SetNodePorts("mix", ["a", "a"], null));
        Assert.Throws<FlowEditException>(() => doc.SetNodePorts("mix", ["bad.name"], null));
        Assert.Throws<FlowEditException>(() => doc.SetNodePorts("mix", [], null));
        Assert.Throws<FlowEditException>(() => doc.SetNodeValue("mix", "x", "{ unclosed"));
    }

    [Fact]
    public void Edge_yaml_can_be_edited_to_set_a_type_and_settings()
    {
        var doc = Doc(Sample);
        Assert.Contains("id: e1", doc.EdgeYaml("e1"));
        doc.SetEdgeYaml("e1", "id: e1\nfrom: src\nto: split\ntype: delay\nsettings: { delayMs: 50 }");
        Assert.Equal("delay", doc.View().Edges.Single(e => e.Id == "e1").Type);
        Assert.Throws<FlowEditException>(() => doc.SetEdgeYaml("e1", "id: e1\nfrom: src"));
        Assert.Throws<FlowEditException>(() => doc.SetEdgeYaml("e1", "id: renamed\nfrom: src\nto: split"));
    }

    // ---- schema 1, includes, diagnostics -----------------------------------------------------------------------------

    private const string Schema1 = """
        schema: 1
        nodes:
          - { id: a, type: inject, wires: [[b, c]] }
          - { id: b, type: debug }
          - { id: c, type: debug }
        """;

    [Fact]
    public async Task Schema_1_flows_can_be_viewed_and_migrated_but_not_edited()
    {
        var doc = Doc(Schema1);
        var view = doc.View();
        Assert.Equal(1, view.Schema);
        Assert.Equal(["a.out--b.in", "a.out--c.in"], view.Edges.Select(e => e.Id));      // the ids the runtime gives wires
        Assert.All(view.Edges, e => { Assert.True(e.Derived); Assert.True(e.Resolved); });
        Assert.Throws<FlowEditException>(() => doc.AddNode("debug", 0, 0));
        Assert.Throws<FlowEditException>(() => doc.MoveNode("a", 1, 1));

        var migrated = doc.MigrateToSchema2();
        Assert.Equal(2, migrated.View().Schema);
        Assert.All(migrated.View().Edges, e => Assert.False(e.Derived));
        var before = FlowGraph.Resolve(await Load(doc)).Select(e => e.Id).Order(StringComparer.Ordinal);
        var after = FlowGraph.Resolve(await Load(migrated)).Select(e => e.Id).Order(StringComparer.Ordinal);
        Assert.Equal(before, after);                                                      // the same graph
        Assert.Same(migrated, migrated.MigrateToSchema2());                               // already schema 2
        migrated.AddNode("debug", 0, 0);                                                  // now editable
    }

    [Fact]
    public void Includes_are_listed_and_edges_into_them_are_attributed_to_the_include()
    {
        var view = Doc("""
            schema: 2
            include: [{ file: parts/plant.yaml, as: a, time: disable }, other.yaml]
            nodes: [{ id: src, type: inject }]
            edges: [{ id: to-a, from: src, to: a/plant }, { id: lost, from: src, to: zz/plant }]
            """).View();
        Assert.Equal([("a", "parts/plant.yaml", "disable"), ("", "other.yaml", "inherit")], view.Includes.Select(i => (i.Namespace, i.File, i.Time)));
        var toA = view.Edges.Single(e => e.Id == "to-a");
        Assert.Equal("a", toA.ToInclude);
        Assert.True(toA.Resolved);
        Assert.False(view.Edges.Single(e => e.Id == "lost").Resolved);                    // no include called zz
    }

    [Fact]
    public async Task A_loader_diagnostic_finds_the_node_it_is_about()
    {
        var doc = Doc("""
            schema: 2
            nodes:
              - { id: fine, type: inject }
              - id: broken
                type: not-a-type
                label: x
              - { id: also-fine, type: debug }
            """);
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Load(doc));
        var element = doc.ElementAtLine(ex.Location.Line);
        Assert.Equal(("node", "broken"), element);
        Assert.Null(doc.ElementAtLine(1));
    }

    [Fact]
    public void Bad_yaml_is_a_located_diagnostic_and_a_missing_schema_blocks_editing()
    {
        var ex = Assert.Throws<FlowDiagnosticException>(() => Doc("nodes: [unclosed"));
        Assert.Equal("YAML", ex.Code);
        Assert.Throws<FlowDiagnosticException>(() => Doc("- just\n- a list"));
        Assert.Throws<FlowEditException>(() => Doc("nodes: []\n").AddNode("debug", 0, 0));
    }

    // ---- loader support for unsaved text -----------------------------------------------------------------------------

    [Fact]
    public async Task The_loader_can_validate_text_that_is_not_on_disk_and_leaves_the_disk_alone()
    {
        Assert.False(File.Exists(FullPath));
        var flow = await Load(Doc("schema: 2\nnodes: [{ id: only-in-memory, type: debug }]\n"));
        Assert.Equal("only-in-memory", Assert.Single(flow.Nodes).Id);
        Assert.False(File.Exists(FullPath));
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => Loader.LoadAsync("flow.yaml"));   // without the override there is nothing to read
    }

    [Fact]
    public async Task The_text_override_replaces_an_existing_file_for_that_call_only()
    {
        await File.WriteAllTextAsync(FullPath, "schema: 2\nnodes: [{ id: on-disk, type: debug }]\n");
        var overridden = await Loader.LoadAsync("flow.yaml", new Dictionary<string, string> { [FullPath] = "schema: 2\nnodes: [{ id: replaced, type: debug }]\n" });
        Assert.Equal("replaced", Assert.Single(overridden.Nodes).Id);
        Assert.Equal("on-disk", Assert.Single((await Loader.LoadAsync("flow.yaml")).Nodes).Id);
    }

    // ---- geometry --------------------------------------------------------------------------------------------------

    [Fact]
    public void Geometry_places_ports_and_describes_edges()
    {
        Assert.Equal(CanvasGeometry.HeaderHeight + CanvasGeometry.PortPadding + CanvasGeometry.PortSpacing / 2, CanvasGeometry.PortY(0));
        Assert.Equal(CanvasGeometry.PortY(0) + CanvasGeometry.PortSpacing, CanvasGeometry.PortY(1));
        Assert.True(CanvasGeometry.NodeHeight(3, 1) > CanvasGeometry.NodeHeight(1, 1));
        Assert.Equal(CanvasGeometry.NodeHeight(1, 1), CanvasGeometry.NodeHeight(0, 0));
        Assert.Equal((100 + CanvasGeometry.NodeWidth, 20 + CanvasGeometry.PortY(1)), CanvasGeometry.OutputAnchor(100, 20, 1));
        Assert.Equal((100.0, 20 + CanvasGeometry.PortY(0)), CanvasGeometry.InputAnchor(100, 20, 0));
        Assert.Equal("M 0 0 C 80 0, 20 50, 100 50", CanvasGeometry.EdgePath(0, 0, 100, 50));     // control offset |dx| * 0.4 + 40 = 80
        Assert.Equal("0", CanvasGeometry.Fmt(-0.001));
        Assert.Equal("1.23", CanvasGeometry.Fmt(1.2345));
        Assert.Equal("1.5", CanvasGeometry.Fmt(1.5));
    }
}
