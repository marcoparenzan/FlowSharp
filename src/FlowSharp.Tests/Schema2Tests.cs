using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

/// <summary>Schema 2: named ports, edges as components with stable ids, and the explicit schema 1 -> 2 migration.</summary>
public sealed class Schema2Tests
{
    private readonly string root = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "Schema2Tests", Guid.NewGuid().ToString("N"));
    private string Flows => Path.Combine(root, "flows");
    private FlowLoader Loader => new(Flows, Path.Combine(root, "secrets"), _ => "placeholder", (_, _) => Task.FromResult("placeholder"));
    public Schema2Tests() { Directory.CreateDirectory(Flows); Directory.CreateDirectory(Path.Combine(root, "secrets")); }

    private async Task<string> Write(string name, string text)
    {
        var path = Path.Combine(Flows, name); Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        await File.WriteAllTextAsync(path, text); return path;
    }
    private async Task<FlowDefinition> Load(string yaml) { await Write("flow.yaml", yaml); return await Loader.LoadAsync("flow.yaml"); }
    private async Task<FlowDiagnosticException> Error(string yaml, string code)
    {
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Load(yaml));
        Assert.Equal(code, ex.Code);
        Assert.True(ex.Location.Line >= 1);
        return ex;
    }

    private const string Graph = """
        schema: 2
        name: ports
        nodes:
          - { id: src, type: inject }
          - id: split
            type: script
            outputs: [hot, cold]
            code: |
              If msg.Payload.t > 20 Then
                  Send(1, msg)
              Else
                  Send(2, msg)
              End If
          - { id: mix, type: debug, inputs: [a, b] }
        edges:
          - { id: e1, from: src, to: split }
          - { id: hot-edge, from: { node: split, port: hot }, to: { node: mix, port: a } }
          - { id: cold-edge, from: { node: split, port: cold }, to: { node: mix, port: b } }
        """;

    [Fact]
    public async Task Schema2_loads_named_ports_and_edges_with_stable_ids()
    {
        var flow = await Load(Graph);
        Assert.Equal(["hot", "cold"], flow.Nodes.Single(n => n.Id == "split").OutputNames);
        Assert.Equal(["a", "b"], flow.Nodes.Single(n => n.Id == "mix").InputNames);
        Assert.Equal(["in"], flow.Nodes.Single(n => n.Id == "split").InputNames);
        Assert.Equal(["e1", "hot-edge", "cold-edge"], flow.Edges.Select(e => e.Id));
        var e1 = flow.Edges[0];
        Assert.Equal(new PortReference("src", "out"), e1.From);      // single port may be omitted
        Assert.Equal(new PortReference("split", "in"), e1.To);
        Assert.Equal("forward", e1.Type);
        Assert.All(flow.Nodes, n => Assert.All(n.Wires, port => Assert.Empty(port)));
    }

    [Fact]
    public async Task Runtime_routes_through_edges_to_named_input_ports()
    {
        var flow = await Load(Graph);
        var seen = new ConcurrentQueue<(string Port, double T)>();
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance);
        runtime.DebugMessage += (_, m) => seen.Enqueue((m.Port!, ((JsonPayload)m.Payload).Value!["t"]!.GetValue<double>()));
        await runtime.StartAsync();
        await runtime.InjectAsync("split", new FlowMessage { Payload = new JsonPayload(new JsonObject { ["t"] = 30 }) });
        await runtime.InjectAsync("split", new FlowMessage { Payload = new JsonPayload(new JsonObject { ["t"] = 5 }) });
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal([("a", 30.0), ("b", 5.0)], seen.OrderBy(x => x.Port).ToArray());
    }

    [Fact]
    public async Task Fan_out_delivers_an_independent_copy_on_every_edge_of_a_port()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - id: src
                type: script
                code: |
                  Send(1, msg)
                  Set(msg.Payload, "after", True)
              - { id: first, type: debug }
              - { id: second, type: debug }
            edges:
              - { id: to-first, from: src, to: first }
              - { id: to-second, from: src, to: second }
            """);
        var received = new ConcurrentDictionary<string, FlowMessage>();
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance);
        runtime.DebugMessage += (id, m) => received[id] = m;
        await runtime.StartAsync();
        await runtime.InjectAsync("src", RuntimeTestSupport.Message(7));
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(["first", "second"], received.Keys.Order(StringComparer.Ordinal));
        foreach (var m in received.Values)
        {
            Assert.Equal("in", m.Port);
            Assert.Equal(7, RuntimeTestSupport.Number(m));
            Assert.False(((JsonPayload)m.Payload).Value!.AsObject().ContainsKey("after"));   // mutation after Send does not leak
        }
        Assert.Equal(["to-first", "to-second"], FlowGraph.Resolve(flow).Select(e => e.Id));
    }

    [Theory]
    [InlineData("""
        schema: 2
        nodes:
          - { id: a, type: inject, wires: [[b]] }
          - { id: b, type: debug }
        """, "SCHEMA")]
    [InlineData("""
        schema: 1
        nodes:
          - { id: a, type: inject }
          - { id: b, type: debug }
        edges:
          - { id: e, from: a, to: b }
        """, "SCHEMA")]
    [InlineData("""
        schema: 1
        nodes:
          - { id: a, type: debug, inputs: [x] }
        """, "SCHEMA")]
    [InlineData("""
        schema: 2
        nodes:
          - { id: a, type: script, outputs: [x, y], code: 'Send(1, msg)' }
          - { id: b, type: debug }
        edges:
          - { id: e, from: a, to: b }
        """, "PORTS")]
    [InlineData("""
        schema: 2
        nodes:
          - { id: a, type: inject }
          - { id: b, type: debug }
        edges:
          - { id: e, from: { node: a, port: nope }, to: b }
        """, "PORTS")]
    [InlineData("""
        schema: 2
        nodes:
          - { id: a, type: inject }
          - { id: b, type: debug }
        edges:
          - { id: a, from: a, to: b }
        """, "COLLISION")]
    [InlineData("""
        schema: 2
        nodes:
          - { id: a, type: inject }
        edges:
          - { id: e, from: a, to: ghost }
        """, "TARGET")]
    [InlineData("""
        schema: 2
        nodes:
          - { id: a, type: debug, inputs: [x, x] }
        """, "PORTS")]
    [InlineData("""
        schema: 3
        nodes: []
        """, "SCHEMA")]
    public async Task Invalid_graphs_are_rejected_with_a_located_diagnostic(string yaml, string code) => await Error(yaml, code);

    [Fact]
    public async Task Included_files_must_follow_the_root_schema_and_edges_are_namespaced()
    {
        await Write("part.yaml", """
            nodes:
              - { id: in, type: inject }
              - { id: out, type: debug }
            edges:
              - { id: inner, from: in, to: out }
            """);
        var flow = await Load("""
            schema: 2
            include: [{ file: part.yaml, as: p }]
            nodes: [{ id: sink, type: debug }]
            edges: [{ id: outer, from: p/in, to: sink }]
            """);
        Assert.Equal(["outer", "p/inner"], flow.Edges.Select(e => e.Id).Order(StringComparer.Ordinal));
        Assert.Equal(new PortReference("p/out", "in"), flow.Edges.Single(e => e.Id == "p/inner").To);

        await Write("legacy.yaml", "schema: 1\nnodes: [{ id: x, type: debug }]\n");
        await Error("schema: 2\ninclude: [legacy.yaml]\nnodes: []\n", "SCHEMA");
    }

    [Fact]
    public async Task Unsupported_edge_types_are_refused_at_start_not_silently_forwarded()
    {
        var flow = await Load("""
            schema: 2
            nodes:
              - { id: a, type: inject }
              - { id: b, type: debug }
            edges:
              - { id: slow, from: a, to: b, type: delay, settings: { delayMs: 10 } }
            """);
        Assert.Equal(10, flow.Edges[0].Settings["delayMs"]!.GetValue<long>());
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance);
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => runtime.StartAsync());
        Assert.Equal("EDGE_TYPE", ex.Code);
    }

    [Fact]
    public void Wires_resolve_to_forward_edges_with_the_documented_ids()
    {
        var a = new NodeDefinition { Id = "a", Type = "script", Outputs = 2, Wires = [["b", "b"], ["c"]] };
        var flow = RuntimeTestSupport.Flow([a, RuntimeTestSupport.Node("b", "debug"), RuntimeTestSupport.Node("c", "debug")]);
        Assert.Equal(["a.out1--b.in", "a.out1--b.in.2", "a.out2--c.in"], FlowGraph.Resolve(flow).Select(e => e.Id));
        var both = flow with { Edges = [new EdgeDefinition { Id = "x", From = new("a", "out1"), To = new("c", "in") }] };
        Assert.Equal("EDGES", Assert.Throws<FlowDiagnosticException>(() => FlowGraph.Resolve(both)).Code);
    }

    [Fact]
    public async Task Migration_of_the_real_demo_plant_keeps_the_same_graph_and_the_same_results()
    {
        // Read-only copy of the external demo; the external files are not modified.
        var demo = @"D:\Configurations\FlowSharp\projects\demo-plant";   // the same fixture the integration tests read
        await Write("demo/flow.yaml", await File.ReadAllTextAsync(Path.Combine(demo, "flow.yaml")));
        await Write("demo/connections.yaml", await File.ReadAllTextAsync(Path.Combine(demo, "connections.yaml")));
        var original = await Loader.LoadAsync("demo/flow.yaml");

        var writer = new FlowWriter(Flows, Path.Combine(root, "backups"));
        var migratedFiles = 0;
        foreach (var file in original.Files)
        {
            var document = await writer.ReadAsync(file);
            if (FlowMigration.ToSchema2(document.Path, document.Text) is not { } text) continue;
            Assert.Contains("schema: 2", text);
            Assert.DoesNotContain("wires:", text);
            await writer.SaveAsync(document, text); migratedFiles++;
        }
        Assert.Equal(1, migratedFiles);                          // connections.yaml has nothing to migrate
        Assert.Single(Directory.GetFiles(Path.Combine(root, "backups")));
        var migrated = await Loader.LoadAsync("demo/flow.yaml");
        Assert.Null(FlowMigration.ToSchema2("again", await File.ReadAllTextAsync(Path.Combine(Flows, "demo", "flow.yaml"))));

        Assert.Equal(FlowGraph.Resolve(original).Select(e => e.Id), FlowGraph.Resolve(migrated).Select(e => e.Id));
        Assert.Equal(original.Nodes.Select(n => n.Code), migrated.Nodes.Select(n => n.Code));   // scripts unchanged
        Assert.Equal(await Run(original), await Run(migrated));
    }

    // The same smoke as the Host demo: sources become inject, transport sinks become debug.
    private static async Task<string> Run(FlowDefinition flow)
    {
        flow = flow with
        {
            Nodes = flow.Nodes.Select(n => n.Type switch { "mqtt-in" => n with { Type = "inject" }, "mqtt-out" or "opcua-write" => n with { Type = "debug" }, _ => n }).ToArray(),
            Connections = new Dictionary<string, ConnectionDefinition>()
        };
        var results = new ConcurrentBag<string>();
        await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance);
        runtime.DebugMessage += (id, m) => results.Add(id + ":" + (m.Payload is JsonPayload { Value: JsonObject o } && o["valueF"] is { } v ? v.ToJsonString() : "-"));
        await runtime.StartAsync();
        await runtime.InjectAsync("scale", new FlowMessage { Payload = new JsonPayload(JsonNode.Parse("{\"value\":25}")) });
        await runtime.InjectAsync("scale", new FlowMessage { Payload = new JsonPayload(new JsonObject()) });
        await runtime.DrainAsync().WaitAsync(RuntimeTestSupport.Timeout);
        var text = string.Join(",", results.Order(StringComparer.Ordinal));
        Assert.Equal("log-bad:-,opc-write:77,publish:77", text);
        return text;
    }
}
