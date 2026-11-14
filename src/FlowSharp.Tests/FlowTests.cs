using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Flows;

namespace FlowSharp.Tests;

public sealed class FlowTests : IDisposable
{
    // Each test owns a unique artifact directory; never reads/writes the external demo configuration.
    private readonly string root = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "FlowTests", Guid.NewGuid().ToString("N"));
    private string Flows => Path.Combine(root, "flows");
    private string Secrets => Path.Combine(root, "secrets");
    private FlowLoader Loader => new(Flows, Secrets);
    public FlowTests() { Directory.CreateDirectory(Flows); Directory.CreateDirectory(Secrets); }
    public void Dispose() { /* Retain generated evidence under BuildArtifacts. */ }
    private async Task<string> Write(string name, string text)
    {
        var path = Path.Combine(Flows, name); Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        await File.WriteAllTextAsync(path, text); return path;
    }
    private async Task<FlowDefinition> Load(string yaml) { await Write("flow.yaml", yaml); return await Loader.LoadAsync("flow.yaml"); }
    private async Task<FlowDiagnosticException> Error(string yaml, string? expected = null)
    {
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Load(yaml));
        Assert.True(ex.Location.Line >= 1); Assert.True(ex.Location.Column >= 1);
        Assert.Equal(Path.Combine(Flows, "flow.yaml"), ex.Location.File);
        if (expected is not null) Assert.Equal(expected, ex.Code);
        Assert.Null(ex.InnerException); return ex;
    }

    [Fact]
    public async Task HierarchicalIncludesNamespaceNodesConnectionsAndLocalWires()
    {
        await Write("parts/leaf.yaml", """
            params: { level: leaf, leafOnly: 3 }
            connections: { broker: { type: mqtt, settings: { host: localhost } } }
            nodes:
              - { id: entry, type: mqtt-in, connection: broker, topic: '${params.level}', wires: [[exit]] }
              - { id: exit, type: debug, wires: [[rootSink]] }
            """);
        await Write("parts/middle.yaml", """
            params: { level: middle, middleOnly: 2 }
            include: [{ file: leaf.yaml, as: inner, params: { level: argument, argumentOnly: 4 } }]
            nodes: [{ id: local, type: debug, wires: [[inner/entry]] }]
            """);
        var flow = await Load("""
            schema: 1
            params: { level: root, rootOnly: 1 }
            include: [{ file: parts/middle.yaml, as: outer }]
            nodes: [{ id: rootSink, type: debug, wires: [[outer/local]] }]
            """);
        var entry = Assert.Single(flow.Nodes, n => n.Id == "outer/inner/entry");
        Assert.Equal("outer/inner/broker", entry.Settings["connection"]!.GetValue<string>());
        Assert.Equal("root", entry.Settings["topic"]!.GetValue<string>());
        Assert.Equal("outer/inner/exit", Assert.Single(Assert.Single(entry.Wires)));
        Assert.Equal("rootSink", Assert.Single(Assert.Single(flow.Nodes.Single(n => n.Id == "outer/inner/exit").Wires)));
        Assert.Equal(3, entry.Parameters["leafOnly"]!.GetValue<long>());
        Assert.Equal(4, entry.Parameters["argumentOnly"]!.GetValue<long>());
        Assert.Equal(2, entry.Parameters["middleOnly"]!.GetValue<long>());
        Assert.Equal(1, entry.Parameters["rootOnly"]!.GetValue<long>());
        Assert.Equal("root", flow.Parameters["level"]!.GetValue<string>());
        Assert.Contains("outer/inner/broker", flow.Connections.Keys);
        Assert.Equal(3, flow.Files.Count);
        Assert.EndsWith("leaf.yaml", entry.Source.File);
    }

    [Fact]
    public async Task IncludeArgumentsOverrideChildDefaultsWithoutSiblingScopeLeakage()
    {
        await Write("child.yaml", """
            params: { value: child, extra: childOnly }
            nodes: [{id: n, type: debug, params: {local: node, value: nodeDefault}, settings: {value: '${params.value}'}}]
            """);
        var flow = await Load("""
            schema: 1
            include:
              - {file: child.yaml, as: a, params: {value: first}}
              - {file: child.yaml, as: b, params: {value: second}}
            nodes: [{id: root, type: debug}]
            """);
        Assert.Equal("first", flow.Nodes.Single(n => n.Id == "a/n").Parameters["value"]!.GetValue<string>());
        Assert.Equal("second", flow.Nodes.Single(n => n.Id == "b/n").Parameters["value"]!.GetValue<string>());
        Assert.Equal("second", flow.Parameters["value"]!.GetValue<string>());
        Assert.Equal("node", flow.Nodes.Single(n => n.Id == "a/n").Parameters["local"]!.GetValue<string>());
    }

    [Fact]
    public async Task ScalarIncludesAndExternalConnectionReferencesPlainMerge()
    {
        await Write("fragment.yaml", "nodes: [{id: x, type: mqtt-out, connection: shared}]");
        var flow = await Load("schema: 1\ninclude: [fragment.yaml]\nconnections: {shared: {type: mqtt}}\n");
        Assert.Equal("shared", Assert.Single(flow.Nodes).Settings["connection"]!.GetValue<string>());
    }

    [Theory]
    [InlineData("nodes: []", "SCHEMA")]
    [InlineData("schema: 3", "SCHEMA")]   // schema 2 is valid since named ports/explicit edges
    [InlineData("schema: 1\nwrong: true", "SCHEMA")]
    [InlineData("schema: 1\nnodes: {}", "SCHEMA")]
    [InlineData("schema: 1\nparams: []", "SCHEMA")]
    [InlineData("schema: 1\ninclude: x", "SCHEMA")]
    [InlineData("schema: 1\ninclude: [{file: x, wrong: 1}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{type: debug}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: nope}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, wrong: 1}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, settings: []}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, outputs: 0}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, wires: [[n], []]}]", "PORTS")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, wires: [n]}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, wires: [[missing]]}]", "TARGET")]
    [InlineData("schema: 1\nnodes: [{id: n, type: mqtt-in}]", "CONNECTION")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, connection: missing}]", "CONNECTION")]
    [InlineData("schema: 1\nnodes: [{id: n, type: script}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: script, code: x, limits: {maxSteps: 0}}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: script, code: x, limits: {timeoutMs: -1}}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: script, code: x, limits: {typo: 1}}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, mailbox: {capacity: 0}}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, mailbox: {policy: drop}}]", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, mailbox: {}, mailboxCapacity: 2}]", "SCHEMA")]
    [InlineData("schema: 1\nconnections: {c: {type: unknown}}", "SCHEMA")]
    [InlineData("schema: 1\nconnections: {c: {type: mqtt, settings: []}}", "SCHEMA")]
    [InlineData("schema: 1\nnodes: [{id: n, type: debug, settings: {topic: x}, topic: y}]", "SCHEMA")]
    public async Task StrictSchemaRejectsInvalidDocuments(string yaml, string code) => await Error(yaml, code);

    [Theory]
    [InlineData("schema: 1\nnodes: [", "YAML")]
    [InlineData("schema: 1\nschema: 1", "YAML")]
    [InlineData("schema: 1\n---\nschema: 1", "YAML")]
    [InlineData("schema: 1\nparams: {x: !include file}", "YAML")]
    [InlineData("schema: 1\nparams: &p {x: *p}", "YAML")]
    public async Task ParserErrorsAreMarkedAndSanitized(string yaml, string code) => await Error(yaml, code);

    [Fact]
    public async Task IncludeCycleLocation()
    {
        await Write("a.yaml", "include: [flow.yaml]");
        await Write("flow.yaml", "schema: 1\ninclude: [a.yaml]");
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Loader.LoadAsync("flow.yaml"));
        Assert.Equal("CYCLE", ex.Code); Assert.Equal(Path.Combine(Flows, "a.yaml"), ex.Location.File);
        Assert.Equal(1, ex.Location.Line); Assert.True(ex.Location.Column > 1);
    }

    [Fact]
    public async Task EightIncludeEdgesAreAllowedAndNinthRejected()
    {
        for (var i = 0; i < 8; i++) await Write($"{i}.yaml", (i == 0 ? "schema: 1\n" : "") + $"include: [{i + 1}.yaml]\n");
        await Write("8.yaml", "nodes: [{id: n, type: debug}]");
        Assert.Single((await Loader.LoadAsync("0.yaml")).Nodes);
        await Write("8.yaml", "include: [9.yaml]"); await Write("9.yaml", "{}");
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Loader.LoadAsync("0.yaml"));
        Assert.Equal("DEPTH", ex.Code); Assert.EndsWith("8.yaml", ex.Location.File);
    }

    [Theory]
    [InlineData("nodes: [{id: n, type: debug}]", "nodes: [{id: n, type: debug}]")]
    [InlineData("connections: {c: {type: mqtt}}", "connections: {c: {type: mqtt}}")]
    public async Task MergeCollisionsAreErrors(string child, string own)
    {
        await Write("child.yaml", child);
        await Error("schema: 1\ninclude: [child.yaml]\n" + own, "COLLISION");
    }

    [Fact]
    public async Task IncludeEscapeIsRejectedEvenIfFileExists()
    {
        await File.WriteAllTextAsync(Path.Combine(root, "outside.yaml"), "nodes: []");
        await Error("schema: 1\ninclude: [../outside.yaml]", "PATH");
    }

    [Fact]
    public async Task IncludeRelativeParentWithinRootIsAllowed()
    {
        await Write("leaf.yaml", "nodes: [{id: n, type: debug}]");
        await Write("parts/flow.yaml", "schema: 1\ninclude: [../leaf.yaml]");
        Assert.Single((await Loader.LoadAsync("parts/flow.yaml")).Nodes);
    }

    [Fact]
    public async Task FileAndDirectoryReparsePointsAreRejected()
    {
        await Write("real.yaml", "nodes: []");
        var link = Path.Combine(Flows, "link.yaml");
        try { File.CreateSymbolicLink(link, Path.Combine(Flows, "real.yaml")); }
        catch (UnauthorizedAccessException) { return; } // Windows without developer mode cannot create test links.
        await Error("schema: 1\ninclude: [link.yaml]", "PATH");
        Directory.CreateSymbolicLink(Path.Combine(Flows, "linked"), Secrets);
        await File.WriteAllTextAsync(Path.Combine(Secrets, "file.yaml"), "nodes: []");
        await Error("schema: 1\ninclude: [linked/file.yaml]", "PATH");
        File.CreateSymbolicLink(Path.Combine(Secrets, "secret-link"), Path.Combine(Flows, "real.yaml"));
        await Error("schema: 1\nparams: {x: '${secret:secret-link}'}", "PATH");
    }

    [Fact]
    public async Task RecursiveInterpolationPreservesTypesAndNeverInterpolatesCode()
    {
        var env = "FLOW_TEST_" + Guid.NewGuid().ToString("N");
        Environment.SetEnvironmentVariable(env, "env-value");
        await File.WriteAllTextAsync(Path.Combine(Secrets, "password"), "private-${params.unresolved}");
        try
        {
            var yaml = """
                schema: 1
                params:
                  number: 42
                  alias: '${params.number}'
                  object: {nested: [true, '${params.alias}']}
                  secret: '${secret:password}'
                connections:
                  c: {type: mqtt, settings: {password: '${params.secret}'}}
                nodes:
                  - id: n
                    type: script
                    code: |
                      Print "${params.alias} ${secret:password} ${env:missing}"
                    settings:
                      object: '${params.object}'
                      nested: ['${params.object.nested}']
                      text: 'prefix-${params.alias}-${env:ENVNAME}'
                """.Replace("ENVNAME", env, StringComparison.Ordinal);
            var flow = await Load(yaml); var node = Assert.Single(flow.Nodes);
            Assert.Equal(42, node.Parameters["alias"]!.GetValue<long>());
            Assert.True(node.Settings["object"]!["nested"]![0]!.GetValue<bool>());
            Assert.Equal("prefix-42-env-value", node.Settings["text"]!.GetValue<string>());
            Assert.Contains("${secret:password}", node.Code);
            Assert.Equal("private-${params.unresolved}", flow.Connections["c"].Settings["password"]!.GetValue<string>());
            Assert.DoesNotContain("private", FlowDisplay.CreateSafeView(flow).ToJsonString());
            Assert.DoesNotContain("env-value", FlowDisplay.CreateSafeView(flow).ToJsonString());
        }
        finally { Environment.SetEnvironmentVariable(env, null); }
    }

    [Theory]
    [InlineData("${params.missing}", "INTERPOLATION")]
    [InlineData("${params.a}", "INTERPOLATION")]
    [InlineData("${env:FLOW_TEST_UNDEFINED_79203}", "INTERPOLATION")]
    [InlineData("${secret:missing}", "IO")]
    [InlineData("${secret:../escape}", "PATH")]
    [InlineData("${secret:sub/../escape}", "PATH")]
    [InlineData("${wrong:value}", "INTERPOLATION")]
    [InlineData("${params.a", "INTERPOLATION")]
    public async Task InterpolationFailuresAreRedacted(string reference, string code)
    {
        var ex = await Error("schema: 1\nparams: {a: '" + reference + "'}", code);
        Assert.DoesNotContain(reference, ex.ToString()); Assert.Null(ex.InnerException);
    }

    [Fact]
    public async Task DemoPlaceholderProviderDoesNotAffectNormalLoaderOrProcessEnvironment()
    {
        var variable = "FLOWSHARP_MISSING_" + Guid.NewGuid().ToString("N");
        Assert.Null(Environment.GetEnvironmentVariable(variable));
        var path = await Write("isolation.yaml", "schema: 1\nparams:\n  credential: '${env:" + variable + "}'\nnodes: [{id: sink, type: debug}]\n");
        var demoLoader = new FlowLoader(Flows, Secrets, _ => "demo-placeholder", (_, _) => Task.FromResult("demo-placeholder"));
        var demo = await demoLoader.LoadAsync(path);
        Assert.Equal("demo-placeholder", demo.Parameters["credential"]!.GetValue<string>());
        Assert.Null(Environment.GetEnvironmentVariable(variable));
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => new FlowLoader(Flows, Secrets).LoadAsync(path));
        Assert.Equal("INTERPOLATION", error.Code);
        Assert.Equal(path, error.Location.File);
        Assert.Equal(3, error.Location.Line);
        Assert.Contains("Environment variable is not defined", error.Message);
        Assert.DoesNotContain("demo-placeholder", error.ToString());
        Assert.Null(Environment.GetEnvironmentVariable(variable));
    }

    [Fact]
    public async Task SecretDerivedStructuralErrorsDoNotLeakCredentials()
    {
        const string secret = "TOP-SECRET-credential";
        await File.WriteAllTextAsync(Path.Combine(Secrets, "credential"), secret);
        var ex = await Error("schema: 1\nconnections: {c: {type: '${secret:credential}'}}", "SCHEMA");
        Assert.DoesNotContain(secret, ex.ToString());
        ex = await Error("schema: 1\nnodes: [{id: n, type: debug, settings: {connection: '${secret:credential}'}}]", "CONNECTION");
        Assert.DoesNotContain(secret, ex.ToString());
        ex = await Error("schema: 1\nparams: {password: '" + secret + "'}\nnodes: [", "YAML");
        Assert.DoesNotContain(secret, ex.ToString());
    }

    [Fact]
    public async Task LimitsMailboxAndPortsAreLoaded()
    {
        var flow = await Load("""
            schema: 1
            nodes:
              - id: n
                type: script
                outputs: 2
                wires: [[], [sink]]
                code: Print 1
                limits: {maxSteps: 123, timeoutMs: 456}
                mailbox: {capacity: 7, policy: dropOldest}
              - {id: sink, type: debug}
            """);
        var n = flow.Nodes[0];
        Assert.Equal(new ScriptLimits(123, 456), n.Limits); Assert.Equal(7, n.MailboxCapacity);
        Assert.Equal(MailboxPolicy.DropOldest, n.MailboxPolicy); Assert.Equal(2, n.Outputs);
    }

    [Theory]
    [InlineData("|", 7)]
    [InlineData("|-", 7)]
    [InlineData("|2", 7)]
    public async Task LiteralCodeSourcePointsAtFirstContentLineAndActualIndent(string indicator, int column)
    {
        await Write("fragment.yaml", "nodes:\n  - id: n\n    type: script\n    code: " + indicator + "\n      Print 1\n      Print 2\n");
        var flow = await Load("schema: 1\ninclude: [{file: fragment.yaml, as: x}]");
        var n = Assert.Single(flow.Nodes);
        Assert.Equal(new SourceLocation(Path.Combine(Flows, "fragment.yaml"), 5, column), n.CodeSource);
        Assert.StartsWith("Print 1\n", n.Code);
    }

    [Fact]
    public async Task WriterRoundtripLeavesReferencesAndCodeUnexpandedAndCreatesExactBackup()
    {
        const string raw = """
            # This comment is intentionally not preserved.
            schema: 1
            include: [{file: child.yaml, as: x, params: {foo: '${env:UNCHANGED}'}}]
            params: {password: '${secret:password}'}
            nodes:
              - id: n
                type: script
                code: |
                  Print "${params.foo}"
                  Print "keep spacing"
            """;
        await Write("child.yaml", "nodes: []");
        var path = await Write("flow.yaml", raw);
        var writer = new FlowWriter(Flows);
        var doc = await writer.ReadAsync("flow.yaml");
        Assert.DoesNotContain("This comment", doc.Text);
        Assert.Contains("${secret:password}", doc.Text); Assert.Contains("${env:UNCHANGED}", doc.Text);
        var saved = await writer.SaveAsync(doc);
        Assert.Equal(saved.Text, await File.ReadAllTextAsync(path));
        var backup = Assert.Single(Directory.GetFiles(Path.Combine(Flows, "backups")));
        Assert.Equal(raw, await File.ReadAllTextAsync(backup));
        var second = await writer.ReadAsync("flow.yaml");
        Assert.Equal(saved.Text, second.Text);
        // Missing env/secret references prove the writer never expanded anything.
        Assert.Contains("Print \"${params.foo}\"\n", second.Text.Replace("\r\n", "\n", StringComparison.Ordinal));
        await writer.SaveAsync(second, second.Text.Replace("keep spacing", "edited", StringComparison.Ordinal));
        Assert.Equal(2, Directory.GetFiles(Path.Combine(Flows, "backups")).Length);
    }

    [Fact]
    public async Task WriterDetectsConflictWithoutOverwritingOrCreatingBackup()
    {
        var path = await Write("flow.yaml", "schema: 1\nnodes: []"); var writer = new FlowWriter(Flows);
        var doc = await writer.ReadAsync("flow.yaml");
        const string edit = "schema: 1\nname: external\nnodes: []";
        await File.WriteAllTextAsync(path, edit);
        var ex = await Assert.ThrowsAsync<FlowDiagnosticException>(() => writer.SaveAsync(doc));
        Assert.Equal("CONFLICT", ex.Code); Assert.Equal(edit, await File.ReadAllTextAsync(path));
        Assert.False(Directory.Exists(Path.Combine(Flows, "backups")));
        Assert.Empty(Directory.GetFiles(Flows, "*.tmp"));
    }

    [Fact]
    public async Task WriterMalformedEditAndCancellationLeaveOriginalUntouched()
    {
        const string original = "schema: 1\nnodes: []";
        var path = await Write("flow.yaml", original); var writer = new FlowWriter(Flows);
        var doc = await writer.ReadAsync("flow.yaml");
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => writer.SaveAsync(doc, "nodes: ["));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writer.SaveAsync(doc, ct: new CancellationToken(true)));
        Assert.Equal(original, await File.ReadAllTextAsync(path));
        Assert.False(Directory.Exists(Path.Combine(Flows, "backups")));
    }

    [Fact]
    public async Task LoaderHonorsCancellation() => await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Loader.LoadAsync("flow.yaml", new CancellationToken(true)));
}
