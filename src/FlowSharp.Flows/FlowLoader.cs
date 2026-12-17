using System.Globalization;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using FlowSharp.Core;
using YamlDotNet.Core;
using YamlDotNet.RepresentationModel;
using static FlowSharp.Flows.YamlSupport;

namespace FlowSharp.Flows;

/// <summary>Schema 1 (node wires) and schema 2 (named ports, explicit edges) graph loader. Resolved definitions contain credentials; use FlowDisplay for diagnostics/UI.</summary>
public sealed class FlowLoader(string flowsRoot, string secretsRoot, Func<string,string?>? environment = null, Func<string,CancellationToken,Task<string>>? secretReader = null)
{
    private readonly ConfinedFiles flows = new(flowsRoot);
    private readonly ConfinedFiles secrets = new(secretsRoot);
    private static readonly HashSet<string> Types = new(StringComparer.Ordinal)
    {
        "comment", "folder-watch", "folder-read", "folder-write", "folder-move", "eventhub-processor", "eventhub-send", "opcua-browse", "opcua-call", "inject", "debug", "script", "change", "switch", "delay", "catch", "status", "link-in", "link-out",
        "mqtt-in", "mqtt-out", "mqtt", "amqp-in", "amqp-out", "amqp", "opcua-in", "opcua-out", "opcua-read", "opcua-write", "opcua-subscribe", "opcua",
        "opc-ua-in", "opc-ua-out", "opc-read", "opc-write", "opc-subscribe", "eventhub-in", "eventhub-out", "eventhub", "event-hub-in", "event-hub-out",
        "http-in", "http-out", "http-request", "http-response", "websocket-in", "websocket-out", "tcp-in", "tcp-out", "udp-in", "udp-out",
        "timer", "file-in", "file-out", "pid", "first-order", "script-step"
    };
    private static readonly HashSet<string> ConnectionTypes = new(StringComparer.Ordinal)
    { "mqtt", "amqp", "opcua", "opc-ua", "eventhub", "event-hub", "http", "folder", "websocket", "tcp", "udp" };
    private static readonly string[] NodeKeys = ["id", "type", "name", "label", "valueFrom", "description", "glob", "roots", "settings", "connection", "topic", "decode", "encode", "qos", "retain", "intervalMs", "publishingIntervalMs", "samplingIntervalMs", "queueSize", "discardOldest", "payload", "properties", "nodeId", "objectId", "methodId", "arguments", "dataType", "valueProperty", "attributeId", "method", "url", "path", "headers", "queue", "exchange", "routingKey", "consumerGroup", "eventHub", "partitionId", "mode", "rules", "property", "value", "delayMs", "scope", "active", "repeat", "once", "time", "outputs", "inputs", "wires", "code", "language", "limits", "mailbox", "mailboxCapacity", "mailboxPolicy", "ui", "params", "route", "maxBodyBytes", "timeoutMs", "maxConcurrency", "statusCode", "contentType", "followRedirects", "maxRedirects", "tls", "root", "pathProperty", "maxBytes", "overwrite", "destination", "destinationProperty", "destinationRoot", "recursive", "debounceMs", "stableMs", "pollMs", "rescanMs", "eventCapacity", "periodMs", "tauMs", "kp", "ki", "kd", "gain", "initial", "state"];
    private static readonly HashSet<string> Structural = new(StringComparer.Ordinal)
    { "id", "type", "settings", "time", "outputs", "inputs", "wires", "code", "language", "limits", "mailbox", "mailboxCapacity", "mailboxPolicy", "ui", "params" };

    private sealed record Value(YamlFile File, YamlNode Node);
    private sealed record Include(Fragment Fragment, string Namespace, Dictionary<string, Value> Overrides, TimeParticipation Time);
    private sealed record Fragment(YamlFile File, Dictionary<string, Value> Own, List<Include> Includes, int Schema, TimeParticipation Time);
    private sealed record PendingNode(NodeDefinition Node, Value? Connection, List<List<Value>> Targets);
    private sealed record PendingEdge(string Id, string FromNode, string? FromPort, string ToNode, string? ToPort, string Type, JsonObject Settings, Value Source, Value FromValue, Value ToValue);

    // Texts that replace files for the duration of one load (an editor validating a document that is not saved yet).
    private static readonly AsyncLocal<IReadOnlyDictionary<string, string>?> TextOverrides = new();

    /// <summary>
    /// Loads like <see cref="LoadAsync(string, CancellationToken)"/>, but a file whose full path is a key of <paramref name="textOverrides"/>
    /// is read from that text instead of from disk. Nothing is written. Lets an editor validate unsaved changes with the real loader.
    /// </summary>
    public async Task<FlowDefinition> LoadAsync(string path, IReadOnlyDictionary<string, string> textOverrides, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(textOverrides);
        var comparer = OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;
        TextOverrides.Value = new Dictionary<string, string>(textOverrides, comparer);
        try { return await LoadAsync(path, ct); }
        finally { TextOverrides.Value = null; }
    }

    public async Task<FlowDefinition> LoadAsync(string path, CancellationToken ct = default)
    {
        var active = new HashSet<string>(OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);
        ct.ThrowIfCancellationRequested();
        var file = flows.Resolve(path, null, new(path));
        var fragment = await ReadAsync(file, 0, active, new(file), ct, null);
        var nodes = new List<PendingNode>();
        var edges = new List<PendingEdge>();
        var connections = new Dictionary<string, ConnectionDefinition>(StringComparer.Ordinal);
        var files = new List<string>();
        var defaults = Defaults(fragment);
        var rootParameters = await ResolveParametersAsync(defaults, ct);
        await MergeAsync(fragment, "", new Dictionary<string, Value>(StringComparer.Ordinal), nodes, edges, connections, files, ct, TimeParticipation.Inherit, TimeParticipation.Inherit);
        var ids = new HashSet<string>(StringComparer.Ordinal);
        foreach (var n in nodes)
            if (!ids.Add(n.Node.Id)) throw new FlowDiagnosticException(n.Node.Source, "COLLISION", "Duplicate node id.");
        foreach (var n in nodes)
        {
            for (var p = 0; p < n.Node.Wires.Count; p++)
                for (var t = 0; t < n.Node.Wires[p].Count; t++)
                    if (!ids.Contains(n.Node.Wires[p][t])) throw n.Targets[p][t].File.Error(n.Targets[p][t].Node, "TARGET", "Wire target does not exist.");
            if (n.Connection is { } c)
            {
                var name = n.Node.Settings["connection"]?.GetValue<string>();
                if (name is null || !connections.ContainsKey(name)) throw c.File.Error(c.Node, "CONNECTION", "Connection does not exist.");
            }
        }
        var nameNode = Field(fragment.File.Root, "name");
        var resolver = new Resolver(secrets, defaults, ct, environment, secretReader);
        var flowName = nameNode is null ? Path.GetFileNameWithoutExtension(file) : await resolver.TextAsync(new(fragment.File, nameNode));
        var byId = nodes.ToDictionary(n => n.Node.Id, n => n.Node, StringComparer.Ordinal);
        var edgeDefinitions = new List<EdgeDefinition>();
        foreach (var e in edges)
        {
            if (!ids.Add(e.Id)) throw e.Source.File.Error(e.Source.Node, "COLLISION", "Edge id collides with another node or edge.");
            if (!byId.TryGetValue(e.FromNode, out var from)) throw e.FromValue.File.Error(e.FromValue.Node, "TARGET", "Edge source node does not exist.");
            if (!byId.TryGetValue(e.ToNode, out var to)) throw e.ToValue.File.Error(e.ToValue.Node, "TARGET", "Edge target node does not exist.");
            edgeDefinitions.Add(new EdgeDefinition
            {
                Id = e.Id, Type = e.Type, Settings = e.Settings, Source = e.Source.File.At(e.Source.Node),
                From = new(e.FromNode, PortOf(e.FromPort, from.OutputNames, e.FromValue, "output")),
                To = new(e.ToNode, PortOf(e.ToPort, to.InputNames, e.ToValue, "input"))
            });
        }
        var definition = new FlowDefinition(flowName, nodes.Select(n => n.Node).ToArray(), connections, rootParameters, files.Distinct(active.Comparer).ToArray()) { Edges = edgeDefinitions };
        _ = FlowGraph.Resolve(definition);   // the same validation the runtime applies
        return definition;
    }

    // A port may be omitted only when the node has exactly one port of that direction: no implicit matching otherwise.
    private static string PortOf(string? port, IReadOnlyList<string> names, Value at, string kind)
    {
        if (port is null)
            return names.Count == 1 ? names[0] : throw at.File.Error(at.Node, "PORTS", $"The node has several {kind} ports; name the port.");
        if (kind == "input" && port == FlowGraph.TimePort) return port;   // the reserved time port: valid on any node here; the runtime refuses it on nodes that are not time-driven
        return names.Contains(port, StringComparer.Ordinal) ? port : throw at.File.Error(at.Node, "PORTS", $"Unknown {kind} port.");
    }

    private async Task<Fragment> ReadAsync(string path, int depth, HashSet<string> active, SourceLocation from, CancellationToken ct, int? rootSchema)
    {
        ct.ThrowIfCancellationRequested();
        if (depth > 8) throw new FlowDiagnosticException(from, "DEPTH", "Include depth exceeds eight.");
        if (!active.Add(path)) throw new FlowDiagnosticException(from, "CYCLE", "Include cycle.");
        try
        {
            var f = Parse(path, TextOverrides.Value is { } replaced && replaced.TryGetValue(path, out var replacement) ? replacement : await ConfinedFiles.ReadAsync(path, from, ct));
            Keys(f, f.Root, "schema", "name", "description", "include", "params", "connections", "nodes", "edges", "ui", "time");
            var schemaNode = Field(f.Root, "schema");
            if (depth == 0 && schemaNode is null) throw f.Error(f.Root, "SCHEMA", "Expected schema 1 or 2.");
            var schemaText = schemaNode is null ? null : String(f, schemaNode);
            if (schemaText is not (null or "1" or "2")) throw f.Error(schemaNode, "SCHEMA", "Expected schema 1 or 2.");
            var schema = schemaText is null ? rootSchema!.Value : int.Parse(schemaText, CultureInfo.InvariantCulture);
            // Included files follow the root's schema; a fragment may omit it but must not contradict it.
            if (rootSchema is { } expected && schema != expected) throw f.Error(schemaNode, "SCHEMA", "Included files must use the same schema as the root flow.");
            if (schema == 1 && Field(f.Root, "edges") is { } legacyEdges) throw f.Error(legacyEdges, "SCHEMA", "Explicit edges require schema 2.");
            if (Field(f.Root, "name") is { } name) _ = String(f, name);
            if (Field(f.Root, "ui") is { } ui) _ = Map(f, ui);
            var result = new Fragment(f, Params(f, Field(f.Root, "params")), [], schema, Field(f.Root, "time") is { } rootTime ? TimeValue(f, rootTime) : TimeParticipation.Inherit);
            if (Field(f.Root, "include") is { } includes)
                foreach (var entry in Sequence(f, includes))
                {
                    var overrides = new Dictionary<string, Value>(StringComparer.Ordinal);
                    string relative, ns = "";
                    var entryTime = TimeParticipation.Inherit;
                    if (entry is YamlScalarNode) relative = String(f, entry);
                    else
                    {
                        var map = Map(f, entry); Keys(f, map, "file", "as", "params", "time");
                        relative = Required(f, map, "file");
                        if (Field(map, "time") is { } includeTime) entryTime = TimeValue(f, includeTime);
                        if (Field(map, "as") is { } alias)
                        {
                            ns = String(f, alias);
                            if (!Identifier(ns, false)) throw f.Error(alias, "SCHEMA", "Invalid namespace.");
                        }
                        overrides = Params(f, Field(map, "params"));
                    }
                    var childPath = flows.Resolve(relative, Path.GetDirectoryName(path), f.At(entry));
                    var child = await ReadAsync(childPath, depth + 1, active, f.At(entry), ct, schema);
                    result.Includes.Add(new(child, ns, overrides, entryTime));
                }
            return result;
        }
        finally { active.Remove(path); }
    }

    private static TimeParticipation TimeValue(YamlFile f, YamlNode node) => String(f, node) switch
    {
        "inherit" => TimeParticipation.Inherit,
        "enable" => TimeParticipation.Enable,
        "disable" => TimeParticipation.Disable,
        _ => throw f.Error(node, "SCHEMA", "time must be inherit, enable or disable.")
    };

    private static Dictionary<string, Value> Params(YamlFile f, YamlNode? n)
    {
        var result = new Dictionary<string, Value>(StringComparer.Ordinal);
        if (n is not null)
            foreach (var p in Map(f, n).Children) result.Add(String(f, p.Key), new(f, p.Value));
        return result;
    }
    private static void Overlay(Dictionary<string, Value> target, Dictionary<string, Value> source)
    { foreach (var p in source) target[p.Key] = p.Value; }
    private static Dictionary<string, Value> Defaults(Fragment fragment)
    {
        var result = new Dictionary<string, Value>(StringComparer.Ordinal);
        foreach (var i in fragment.Includes) { Overlay(result, Defaults(i.Fragment)); Overlay(result, i.Overrides); }
        Overlay(result, fragment.Own);
        return result;
    }
    private async Task<JsonObject> ResolveParametersAsync(Dictionary<string, Value> scope, CancellationToken ct) => await new Resolver(secrets, scope, ct, environment, secretReader).ParametersAsync();

    private async Task MergeAsync(Fragment fragment, string ns, Dictionary<string, Value> inherited, List<PendingNode> nodes, List<PendingEdge> edges, Dictionary<string, ConnectionDefinition> connections, List<string> files, CancellationToken ct, TimeParticipation entryTime, TimeParticipation parentTime, Dictionary<string, string>? ancestorNodes = null, Dictionary<string, string>? ancestorConnections = null)
    {
        var f = fragment.File;
        // Time participation for this fragment's nodes: the include entry that brought it in, else its own top-level value, else the parent's.
        var fragmentTime = entryTime != TimeParticipation.Inherit ? entryTime : fragment.Time != TimeParticipation.Inherit ? fragment.Time : parentTime;
        var nodeReferences = new Dictionary<string, string>(ancestorNodes ?? [], StringComparer.Ordinal);
        var connectionReferences = new Dictionary<string, string>(ancestorConnections ?? [], StringComparer.Ordinal);
        foreach (var symbol in Symbols(fragment, false)) nodeReferences[symbol] = Prefix(ns, symbol);
        foreach (var symbol in Symbols(fragment, true)) connectionReferences[symbol] = Prefix(ns, symbol);
        files.Add(f.Path);
        // Local defaults, then include arguments supplied by our caller, then all ancestor overrides.
        var scope = Defaults(fragment); Overlay(scope, inherited);
        var childInherited = new Dictionary<string, Value>(fragment.Own, StringComparer.Ordinal); Overlay(childInherited, inherited);
        foreach (var i in fragment.Includes)
        {
            var childScope = new Dictionary<string, Value>(i.Overrides, StringComparer.Ordinal); Overlay(childScope, childInherited);
            await MergeAsync(i.Fragment, Prefix(ns, i.Namespace), childScope, nodes, edges, connections, files, ct, i.Time, fragmentTime, nodeReferences, connectionReferences);
        }
        var resolver = new Resolver(secrets, scope, ct, environment, secretReader);
        if (Field(f.Root, "connections") is { } connectionNode)
            foreach (var pair in Map(f, connectionNode).Children)
            {
                var localName = String(f, pair.Key);
                if (!Identifier(localName, true)) throw f.Error(pair.Key, "SCHEMA", "Invalid connection name.");
                var key = Prefix(ns, localName);
                var map = Map(f, pair.Value);
                Keys(f, map, "type", "settings", "host", "port", "username", "password", "url", "endpoint", "clientId", "tls", "connectionString", "eventHub", "retry", "keepAlive", "virtualHost", "authentication", "securityPolicy", "protocol", "securityMode", "identity", "will", "cleanSession", "sessionExpirySeconds", "timeoutMs", "keepAliveMs", "certificateFile", "certificatePassword");
                var type = await resolver.TextAsync(new(f, Field(map, "type") ?? throw f.Error(map, "SCHEMA", "Missing connection type.")));
                if (!ConnectionTypes.Contains(type)) throw f.Error(Field(map, "type"), "SCHEMA", "Unsupported connection type.");
                if (type == "mqtt") ValidateMqttCredentials(f, map, scope);
                if (type is "opcua" or "opc-ua") ValidateOpcUaCredentials(f, map, scope);
                var settings = Field(map, "settings") is { } s ? (JsonObject)(await resolver.ConvertAsync(new(f, Map(f, s))))! : new JsonObject();
                foreach (var p in map.Children)
                    if (String(f, p.Key) is not ("type" or "settings"))
                    {
                        var field = String(f, p.Key);
                        if (settings.ContainsKey(field)) throw f.Error(p.Key, "SCHEMA", "Duplicate setting.");
                        settings[field] = await resolver.ConvertAsync(new(f, p.Value));
                    }
                ValidateSettings(f, map, settings);
                if (!connections.TryAdd(key, new(key, type, settings, f.At(pair.Key)))) throw f.Error(pair.Key, "COLLISION", "Duplicate connection name.");
            }
        await EdgesAsync(fragment, ns, nodeReferences, resolver, edges);
        if (Field(f.Root, "nodes") is not { } nodeList) return;
        foreach (var raw in Sequence(f, nodeList))
        {
            ct.ThrowIfCancellationRequested();
            var m = Map(f, raw); Keys(f, m, NodeKeys);
            // Identity and graph references are deliberately literal: includes provide explicit namespaces.
            var localId = Required(f, m, "id");
            if (!Identifier(localId, true)) throw f.Error(Field(m, "id"), "SCHEMA", "Invalid node id.");
            var type = Required(f, m, "type");
            if (!Types.Contains(type)) throw f.Error(Field(m, "type"), "SCHEMA", "Unsupported node type.");
            var nodeScope = Params(f, Field(m, "params")); Overlay(nodeScope, scope);
            if(type.StartsWith("http-",StringComparison.Ordinal)) ValidateHttpCredentials(f,m,nodeScope);
            var nr = new Resolver(secrets, nodeScope, ct, environment, secretReader);
            var settings = Field(m, "settings") is { } s ? (JsonObject)(await nr.ConvertAsync(new(f, Map(f, s))))! : new JsonObject();
            Value? connection = null;
            if (Field(m, "settings") is YamlMappingNode sm && Field(sm, "connection") is { } sc) connection = new(f, sc);
            foreach (var pair in m.Children)
                if (!Structural.Contains(String(f, pair.Key)))
                {
                    var key = String(f, pair.Key);
                    if (settings.ContainsKey(key)) throw f.Error(pair.Key, "SCHEMA", "Duplicate setting.");
                    settings[key] = await nr.ConvertAsync(new(f, pair.Value));
                    if (key == "connection") connection = new(f, pair.Value);
                }
            ValidateSettings(f, m, settings);
            if (connection is { } cv)
            {
                if (settings["connection"] is not JsonValue jv || !jv.TryGetValue<string>(out var cn) || string.IsNullOrEmpty(cn)) throw f.Error(cv.Node, "SCHEMA", "Connection must be a nonempty string.");
                settings["connection"] = connectionReferences.GetValueOrDefault(cn, cn);
            }
            else if (new[] { "mqtt-", "amqp-", "opc-", "opcua-", "eventhub-", "event-hub-" }.Any(prefix => type.StartsWith(prefix, StringComparison.Ordinal)))
                throw f.Error(m, "CONNECTION", "Connector requires a connection.");
            IReadOnlyList<string>? outputNames = null, inputNames = null;
            int outputs;
            if (Field(m, "outputs") is YamlSequenceNode outputList)
            {
                if (fragment.Schema != 2) throw f.Error(outputList, "SCHEMA", "Named output ports require schema 2.");
                outputNames = PortNames(f, outputList); outputs = outputNames.Count;
            }
            else outputs = (int)Positive(f, Field(m, "outputs"), 1, 1024);
            if (Field(m, "inputs") is { } inputList)
            {
                if (fragment.Schema != 2) throw f.Error(inputList, "SCHEMA", "Named input ports require schema 2.");
                inputNames = PortNames(f, Sequence(f, inputList));
            }
            if (fragment.Schema == 2 && Field(m, "wires") is { } schema2Wires) throw f.Error(schema2Wires, "SCHEMA", "Schema 2 connects nodes with explicit edges, not wires.");
            var wires = new List<IReadOnlyList<string>>(); var targets = new List<List<Value>>();
            if (Field(m, "wires") is { } wireNode)
            {
                var ports = Sequence(f, wireNode);
                if (ports.Children.Count != outputs) throw f.Error(wireNode, "PORTS", "Wires must contain one list per output port.");
                foreach (var port in ports)
                {
                    var names = new List<string>(); var values = new List<Value>();
                    foreach (var target in Sequence(f, port))
                    {
                        var targetName = String(f, target);
                        if (!Identifier(targetName, true)) throw f.Error(target, "SCHEMA", "Invalid wire target.");
                        names.Add(nodeReferences.GetValueOrDefault(targetName, targetName)); values.Add(new(f, target));
                    }
                    wires.Add(names); targets.Add(values);
                }
            }
            else for (var p = 0; p < outputs; p++) { wires.Add(Array.Empty<string>()); targets.Add([]); }
            var limits = new ScriptLimits();
            if (Field(m, "limits") is { } ln)
            {
                var lm = Map(f, ln); Keys(f, lm, "maxSteps", "timeoutMs");
                limits = new(Positive(f, Field(lm, "maxSteps"), 100000), (int)Positive(f, Field(lm, "timeoutMs"), 2000, int.MaxValue));
            }
            var capacityNode = Field(m, "mailboxCapacity"); var policyNode = Field(m, "mailboxPolicy");
            if (Field(m, "mailbox") is { } mb)
            {
                if (capacityNode is not null || policyNode is not null) throw f.Error(mb, "SCHEMA", "Use only one mailbox representation.");
                var mm = Map(f, mb); Keys(f, mm, "capacity", "policy"); capacityNode = Field(mm, "capacity"); policyNode = Field(mm, "policy");
            }
            var capacity = (int)Positive(f, capacityNode, 256, int.MaxValue);
            var policy = policyNode is null ? "block" : String(f, policyNode);
            if (policy is not ("block" or "dropOldest")) throw f.Error(policyNode, "SCHEMA", "Unsupported mailbox policy.");
            string? code = null; SourceLocation? codeSource = null;
            if (Field(m, "code") is { } codeNode)
            {
                if (type is not ("script" or "script-step") || codeNode is not YamlScalarNode { Value: { } codeText } cs) throw f.Error(codeNode, "SCHEMA", "Code must be a script scalar.");
                if (cs.Style == ScalarStyle.Folded || (cs.Style != ScalarStyle.Literal && codeText.Contains('\n'))) throw f.Error(codeNode, "SCHEMA", "Multiline scripts require a literal YAML block for accurate diagnostics.");
                code = codeText; codeSource = CodeLocation(f, cs);
            }
            if (type is "script" or "script-step" && string.IsNullOrWhiteSpace(code)) throw f.Error(m, "SCHEMA", "Script requires nonempty code.");
            var language = Field(m, "language") is { } lang ? String(f, lang) : "qbsharp";
            if (type is not ("script" or "script-step") && (Field(m, "language") is not null || Field(m, "limits") is not null)) throw f.Error(m, "SCHEMA", "Script fields require a script node.");
            if (type == "script-step") ValidateStepScript(f, m, settings, language, inputNames ?? FlowGraph.DefaultInputs, outputNames ?? FlowGraph.DefaultOutputs(outputs));
            if (Field(m, "ui") is { } ui) _ = Map(f, ui);
            nodes.Add(new(new NodeDefinition
            {
                Id = Prefix(ns, localId), Type = type, Source = f.At(m), CodeSource = codeSource, Code = code,
                Time = Field(m, "time") is { } nodeTime && TimeValue(f, nodeTime) is var explicitTime && explicitTime != TimeParticipation.Inherit ? explicitTime : fragmentTime,
                Language = language, Outputs = outputs, OutputPorts = outputNames, InputPorts = inputNames, Wires = wires, Settings = settings,
                Parameters = await nr.ParametersAsync(), Limits = limits, MailboxCapacity = capacity,
                MailboxPolicy = policy == "block" ? MailboxPolicy.Block : MailboxPolicy.DropOldest
            }, connection, targets));
        }
    }

    private static IReadOnlyList<string> PortNames(YamlFile f, YamlSequenceNode list)
    {
        var names = new List<string>();
        foreach (var item in list)
        {
            var name = String(f, item);
            if (!Identifier(name, false) || name.Contains('.')) throw f.Error(item, "SCHEMA", "Invalid port name.");
            if (names.Contains(name, StringComparer.Ordinal)) throw f.Error(item, "PORTS", "Duplicate port name.");
            names.Add(name);
        }
        if (names.Count == 0) throw f.Error(list, "PORTS", "A port list cannot be empty.");
        return names;
    }

    private static async Task EdgesAsync(Fragment fragment, string ns, Dictionary<string, string> nodeReferences, Resolver resolver, List<PendingEdge> edges)
    {
        var f = fragment.File;
        if (Field(f.Root, "edges") is not { } edgeList) return;
        foreach (var raw in Sequence(f, edgeList))
        {
            var m = Map(f, raw); Keys(f, m, "id", "from", "to", "type", "settings", "description", "ui");
            var localId = Required(f, m, "id");
            if (!Identifier(localId, true)) throw f.Error(Field(m, "id"), "SCHEMA", "Invalid edge id.");
            var fromNode = Field(m, "from") ?? throw f.Error(m, "SCHEMA", "Missing required field: from.");
            var toNode = Field(m, "to") ?? throw f.Error(m, "SCHEMA", "Missing required field: to.");
            var (fromId, fromPort) = Endpoint(f, fromNode, nodeReferences);
            var (toId, toPort) = Endpoint(f, toNode, nodeReferences);
            var type = Field(m, "type") is { } typeNode ? String(f, typeNode) : "forward";
            var settings = Field(m, "settings") is { } s ? (JsonObject)(await resolver.ConvertAsync(new(f, Map(f, s))))! : new JsonObject();
            if (Field(m, "ui") is { } ui) _ = Map(f, ui);
            edges.Add(new(Prefix(ns, localId), fromId, fromPort, toId, toPort, type, settings, new(f, m), new(f, fromNode), new(f, toNode)));
        }
    }

    // An endpoint is a node id (its only port) or {node: id, port: name}. Node ids may contain dots, so "node.port" strings are not used.
    private static (string Node, string? Port) Endpoint(YamlFile f, YamlNode node, Dictionary<string, string> nodeReferences)
    {
        string id; string? port = null;
        if (node is YamlScalarNode) id = String(f, node);
        else
        {
            var m = Map(f, node); Keys(f, m, "node", "port");
            id = Required(f, m, "node");
            if (Field(m, "port") is { } p) port = String(f, p);
        }
        if (!Identifier(id, true)) throw f.Error(node, "SCHEMA", "Invalid edge endpoint.");
        return (nodeReferences.GetValueOrDefault(id, id), port);
    }

    private static void ValidateHttpCredentials(YamlFile file,YamlMappingNode map,Dictionary<string,Value> scope)
    {
        bool External(YamlNode node,HashSet<string> active)
        {
            if(node is not YamlScalarNode {Value:{} value})return false;
            if(value.StartsWith("${env:",StringComparison.Ordinal)||value.StartsWith("${secret:",StringComparison.Ordinal))return value.EndsWith('}')&&value.Count(c=>c=='$')==1;
            if(value.StartsWith("${params.",StringComparison.Ordinal)&&value.EndsWith('}'))
            {var key=value[9..^1];return active.Add(key)&&scope.TryGetValue(key,out var parameter)&&External(parameter.Node,active);}
            return false;
        }
        void Require(YamlNode node)
        {if(!External(node,new(StringComparer.Ordinal)))throw file.Error(node,"HTTP_SECRET","HTTP credentials must reference environment or secret files.");}
        void Check(YamlMappingNode settings)
        {
            if(Field(settings,"headers") is YamlMappingNode headers)
                foreach(var pair in headers.Children)
                {
                    var name=String(file,pair.Key);
                    if(new[]{"authorization","cookie","token","key","secret","password"}.Any(part=>name.Contains(part,StringComparison.OrdinalIgnoreCase)))Require(pair.Value);
                }
            if(Field(settings,"tls") is YamlMappingNode tls&&Field(tls,"clientCertificatePassword") is {} password)Require(password);
        }
        Check(map);if(Field(map,"settings") is YamlMappingNode nested)Check(nested);
    }

    private static void ValidateOpcUaCredentials(YamlFile file, YamlMappingNode map, Dictionary<string, Value> scope)
    {
        void Check(YamlMappingNode settings)
        {
            foreach (var key in new[] { "username", "password", "certificatePassword" })
                if (Field(settings, key) is {} credential && !External(new(file, credential), new HashSet<string>(StringComparer.Ordinal)))
                    throw file.Error(credential, "OPCUA_SECRET", "OPC UA credentials must reference environment or secret files (directly or through parameters).");
            if (Field(settings, "identity") is YamlMappingNode identity) Check(identity);
        }
        bool External(Value reference, HashSet<string> active)
        {
            if (reference.Node is not YamlScalarNode { Value: {} value }) return false;
            if (value.StartsWith("${env:", StringComparison.Ordinal) || value.StartsWith("${secret:", StringComparison.Ordinal))
                return value.EndsWith('}') && value.Count(c => c == '$') == 1;
            if (value.StartsWith("${params.", StringComparison.Ordinal) && value.EndsWith('}'))
            {
                var key = value[9..^1];
                return active.Add(key) && scope.TryGetValue(key, out var parameter) && External(parameter, active);
            }
            return false;
        }
        Check(map);
        if (Field(map, "settings") is YamlMappingNode nested) Check(nested);
    }

    private static void ValidateMqttCredentials(YamlFile file, YamlMappingNode map, Dictionary<string, Value> scope)
    {
        void Check(YamlMappingNode settings)
        {
            foreach(var key in new[] {"password"})
                if(Field(settings,key) is {} credential && !External(credential, new HashSet<string>(StringComparer.Ordinal)))
                    throw file.Error(credential, "MQTT_SECRET", "MQTT credentials must reference environment or secret files (directly or through parameters).");
            if(Field(settings,"tls") is YamlMappingNode tls && Field(tls,"clientCertificatePassword") is {} password && !External(password, new HashSet<string>(StringComparer.Ordinal)))
                throw file.Error(password, "MQTT_SECRET", "Client certificate passwords must reference environment or secret files.");
        }
        bool External(YamlNode node, HashSet<string> active)
        {
            if(node is not YamlScalarNode {Value:{} value})return false;
            if(value.StartsWith("${env:",StringComparison.Ordinal) || value.StartsWith("${secret:",StringComparison.Ordinal))return value.EndsWith('}') && value.Count(c=>c=='$')==1;
            if(value.StartsWith("${params.",StringComparison.Ordinal) && value.EndsWith('}'))
            {var key=value[9..^1];return active.Add(key) && scope.TryGetValue(key,out var parameter) && External(parameter.Node,active);}
            return false;
        }
        Check(map);
        if(Field(map,"settings") is YamlMappingNode nested)Check(nested);
    }

    private static void ValidateStepScript(YamlFile f, YamlMappingNode map, JsonObject settings, string language,
        IReadOnlyList<string> inputs, IReadOnlyList<string> outputs)
    {
        if (language is not ("pysharp" or "matsharp" or "qbsharp")) throw f.Error(Field(map, "language") ?? map, "SCHEMA", "Step scripts support pysharp, matsharp and qbsharp only.");
        if (settings["periodMs"] is not JsonValue period || !period.TryGetValue<long>(out var milliseconds) || milliseconds < 1 || milliseconds > int.MaxValue)
            throw f.Error(map, "SCHEMA", "Step scripts require a positive integer periodMs.");
        if (settings["state"] is not JsonObject state) throw f.Error(map, "SCHEMA", "Step scripts require a state mapping (empty is allowed).");
        try { ScriptStepVariables.Validate(inputs, outputs, state); }
        catch (Exception error) when (error is ArgumentException or InvalidOperationException)
        { throw f.Error(map, "SCHEMA", error.Message); }
    }

    private static void ValidateSettings(YamlFile f, YamlMappingNode map, JsonObject settings)
    {
        foreach (var pair in settings)
        {
            var source = Field(map, pair.Key) ?? (Field(map, "settings") is YamlMappingNode sm ? Field(sm, pair.Key) : null) ?? map;
            var value = pair.Value as JsonValue;
            switch (pair.Key)
            {
                case "connection": case "topic": case "host": case "username": case "password": case "url": case "endpoint": case "clientId": case "connectionString":
                    if (value is null || !value.TryGetValue<string>(out _)) throw f.Error(source, "SCHEMA", "Setting must be a string.");
                    break;
                case "decode": case "encode":
                    if (value is null || !value.TryGetValue<string>(out var format) || format is not ("json" or "text" or "binary")) throw f.Error(source, "SCHEMA", "Unsupported payload format.");
                    break;
                case "qos": case "port": case "intervalMs": case "delayMs": case "periodMs": case "tauMs":
                    if (value is null || !value.TryGetValue<long>(out var number) || number < (pair.Key is "qos" or "delayMs" ? 0 : 1) || number > (pair.Key == "qos" ? 2 : pair.Key == "port" ? 65535 : int.MaxValue)) throw f.Error(source, "SCHEMA", "Numeric setting is outside its integer range.");
                    break;
                case "kp": case "ki": case "kd": case "gain": case "initial":
                    if (value is null || !(value.TryGetValue<long>(out _) || value.TryGetValue<double>(out var real) && double.IsFinite(real))) throw f.Error(source, "SCHEMA", "Setting must be a finite number.");
                    break;
                case "retain": case "once": case "active":
                    if (value is null || !value.TryGetValue<bool>(out _)) throw f.Error(source, "SCHEMA", "Setting must be a boolean.");
                    break;
            }
        }
    }

    private static HashSet<string> Symbols(Fragment fragment, bool connections)
    {
        var result = new HashSet<string>(StringComparer.Ordinal);
        var f = fragment.File;
        if (connections && Field(f.Root, "connections") is { } cn)
            foreach (var key in Map(f, cn).Children.Keys) result.Add(String(f, key));
        if (!connections && Field(f.Root, "nodes") is { } nn)
            foreach (var n in Sequence(f, nn)) result.Add(Required(f, Map(f, n), "id"));
        foreach (var i in fragment.Includes)
            foreach (var symbol in Symbols(i.Fragment, connections)) result.Add(Prefix(i.Namespace, symbol));
        return result;
    }

    private static bool Identifier(string s, bool slash) => !s.Contains("${", StringComparison.Ordinal) && s.Split('/').All(p => p.Length > 0 && p is not ("." or "..") && p.All(c => char.IsLetterOrDigit(c) || c is '_' or '-' or '.')) && (slash || !s.Contains('/'));
    private static string Prefix(string ns, string local) => ns.Length == 0 ? local : local.Length == 0 ? ns : ns + "/" + local;
    private static SourceLocation CodeLocation(YamlFile f, YamlScalarNode node)
    {
        if (node.Style is not (ScalarStyle.Literal or ScalarStyle.Folded)) return f.At(node);
        var lines = f.Text.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');
        var first = (int)node.Start.Line; // Start.Line is the 1-based header line; next line's zero-based index equals it.
        var column = 1;
        var content = (node.Value ?? "").Split('\n');
        for (var i = first; i < Math.Min(lines.Length, (int)node.End.Line); i++)
            if (!string.IsNullOrWhiteSpace(lines[i]))
            {
                var physicalIndent = lines[i].TakeWhile(c => c == ' ').Count();
                var scriptIndent = node.Style == ScalarStyle.Literal && i - first < content.Length ? content[i - first].TakeWhile(c => c == ' ').Count() : 0;
                column = physicalIndent - scriptIndent + 1;
                break;
            }
        return new(f.Path, first + 1, column);
    }

    private sealed class Resolver(ConfinedFiles secrets, Dictionary<string, Value> scope, CancellationToken ct, Func<string,string?>? environment, Func<string,CancellationToken,Task<string>>? secretReader)
    {
        private static readonly Regex Token = new(@"\$\{([^{}]+)\}", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
        private readonly Dictionary<string, JsonNode?> cache = new(StringComparer.Ordinal);
        private readonly HashSet<string> active = new(StringComparer.Ordinal);
        public async Task<JsonObject> ParametersAsync()
        {
            var result = new JsonObject();
            foreach (var p in scope) result[p.Key] = (await ParameterAsync(p.Key, p.Value))?.DeepClone();
            return result;
        }
        private async Task<JsonNode?> ParameterAsync(string key, Value from)
        {
            if (cache.TryGetValue(key, out var cached)) return cached;
            if (!scope.TryGetValue(key, out var value)) throw from.File.Error(from.Node, "INTERPOLATION", "Parameter is not defined.");
            if (!active.Add(key)) throw from.File.Error(from.Node, "INTERPOLATION", "Parameter cycle.");
            try { var result = await ConvertAsync(value); cache[key] = result; return result; }
            finally { active.Remove(key); }
        }
        public async Task<string> TextAsync(Value v)
        {
            _ = String(v.File, v.Node);
            var value = await ConvertAsync(v);
            if (value is not JsonValue j || !j.TryGetValue<string>(out var text)) throw v.File.Error(v.Node, "SCHEMA", "Expected a string.");
            return text;
        }
        public async Task<JsonNode?> ConvertAsync(Value v)
        {
            ct.ThrowIfCancellationRequested();
            if (v.Node is YamlMappingNode map)
            {
                var obj = new JsonObject();
                foreach (var p in map.Children) obj[String(v.File, p.Key)] = await ConvertAsync(new(v.File, p.Value));
                return obj;
            }
            if (v.Node is YamlSequenceNode seq)
            {
                var arr = new JsonArray(); foreach (var n in seq) arr.Add(await ConvertAsync(new(v.File, n))); return arr;
            }
            var scalar = (YamlScalarNode)v.Node; var text = scalar.Value ?? "";
            var matches = Token.Matches(text);
            if (matches.Count == 0)
            {
                if (text.Contains("${", StringComparison.Ordinal)) throw v.File.Error(v.Node, "INTERPOLATION", "Malformed reference.");
                if (scalar.Style == ScalarStyle.Plain)
                {
                    if (text is "null" or "~" or "") return null;
                    if (bool.TryParse(text, out var b)) return JsonValue.Create(b);
                    // Numbers are stored as parsed JSON: a value created from a long or a double answers only GetValue<long>() or
                    // GetValue<double>(), and connectors read their settings as int, float or uint.
                    if (long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l)) return JsonNode.Parse(l.ToString(CultureInfo.InvariantCulture));
                    if (double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) && double.IsFinite(d)) return JsonNode.Parse(d.ToString("R", CultureInfo.InvariantCulture));
                }
                return JsonValue.Create(text);
            }
            // References are recursively resolved through parameter values, not by reinterpreting secret/env contents.
            if (matches.Count == 1 && matches[0].Length == text.Length) return (await ReferenceAsync(matches[0].Groups[1].Value, v))?.DeepClone();
            var output = new System.Text.StringBuilder(); var position = 0;
            foreach (Match m in matches)
            {
                var prefix = text[position..m.Index];
                if (prefix.Contains("${", StringComparison.Ordinal)) throw v.File.Error(v.Node, "INTERPOLATION", "Malformed reference.");
                output.Append(prefix);
                var value = await ReferenceAsync(m.Groups[1].Value, v);
                if (value is JsonObject or JsonArray) throw v.File.Error(v.Node, "INTERPOLATION", "Structured parameter requires a whole-value reference.");
                output.Append(value is JsonValue j && j.TryGetValue<string>(out var s) ? s : value?.ToJsonString() ?? "null");
                position = m.Index + m.Length;
            }
            var suffix = text[position..];
            if (suffix.Contains("${", StringComparison.Ordinal)) throw v.File.Error(v.Node, "INTERPOLATION", "Malformed reference.");
            output.Append(suffix); return JsonValue.Create(output.ToString());
        }
        private async Task<JsonNode?> ReferenceAsync(string token, Value from)
        {
            if (token.StartsWith("params.", StringComparison.Ordinal))
            {
                var path = token[7..];
                // Exact key first, then nested JSON traversal.
                if (scope.ContainsKey(path)) return await ParameterAsync(path, from);
                var parts = path.Split('.'); var value = await ParameterAsync(parts[0], from);
                foreach (var p in parts.Skip(1))
                {
                    if (value is not JsonObject obj || !obj.TryGetPropertyValue(p, out value)) throw from.File.Error(from.Node, "INTERPOLATION", "Parameter member is not defined.");
                }
                return value;
            }
            if (token.StartsWith("env:", StringComparison.Ordinal))
            {
                string? value;
                try { value = environment is null ? Environment.GetEnvironmentVariable(token[4..]) : environment(token[4..]); }
                catch (ArgumentException) { throw from.File.Error(from.Node, "INTERPOLATION", "Invalid environment reference."); }
                if (value is null) throw from.File.Error(from.Node, "INTERPOLATION", "Environment variable is not defined.");
                return JsonValue.Create(value);
            }
            if (token.StartsWith("secret:", StringComparison.Ordinal))
            {
                var path = secrets.Resolve(token[7..], null, from.File.At(from.Node), true);
                return JsonValue.Create(secretReader is null ? await ConfinedFiles.ReadAsync(path, from.File.At(from.Node), ct) : await secretReader(path, ct));
            }
            throw from.File.Error(from.Node, "INTERPOLATION", "Unsupported reference.");
        }
    }
}

/// <summary>Conservative safe view: excludes all resolved values (including names/code), so indirect credentials cannot leak.</summary>
public static class FlowDisplay
{
    public static JsonObject CreateSafeView(FlowDefinition flow) => new()
    {
        ["name"] = "[redacted]",
        ["nodes"] = new JsonArray(flow.Nodes.Select(n => (JsonNode)new JsonObject
        {
            ["id"] = n.Id, ["type"] = n.Type, ["settings"] = "[redacted]", ["parameters"] = "[redacted]", ["code"] = "[redacted]"
        }).ToArray()),
        ["connections"] = new JsonArray(flow.Connections.Select(c => (JsonNode)new JsonObject { ["name"] = c.Key, ["settings"] = "[redacted]" }).ToArray()),
        ["parameters"] = "[redacted]"
    };
}
