namespace FlowSharp.Editor;

/// <summary>A node type the palette offers: <see cref="Yaml"/> is the body of a new node (everything except id, type and position).</summary>
public sealed record NodeTemplate(string Type, string Category, string Label, string Description, string Yaml);

/// <summary>The palette. Only types the loader accepts, with a body that loads as it is (connector nodes still need a connection of that name).</summary>
public static class NodeTemplates
{
    public static IReadOnlyList<NodeTemplate> All { get; } =
    [
        new("inject", "input", "Inject", "Sends a message once at start (or every intervalMs).", "once: true\npayload: 1"),
        new("mqtt-in", "input", "MQTT in", "Receives from an MQTT topic. Needs a connection named below in connections:.", "connection: broker\ntopic: sensors/#\nqos: 0\ndecode: json"),
        new("http-in", "input", "HTTP in", "Receives an HTTP request on a literal route.", "route: /hook\nmethod: POST"),
        new("script", "process", "Script", "A QBSharp script run for every message.", "language: qbsharp\ncode: |\n  Send(1, msg)"),
        new("script-step", "process", "Script step", "A script run on every period (PySharp, MatSharp or QBSharp), with declared numeric state.",
            "language: pysharp\ninputs: [u]\noutputs: [out]\nperiodMs: 100\nstate: { s: 0.0 }\ncode: |\n  s = s + u * dt\n  out = s"),
        new("pid", "process", "PID", "Discrete PID controller on the session clock.", "inputs: [setpoint, measure]\nperiodMs: 100\nkp: 1\nki: 0\nkd: 0"),
        new("first-order", "process", "First order", "First-order lag y' = (gain * u - y) / tau.", "periodMs: 100\ntauMs: 1000\ngain: 1\ninitial: 0"),
        new("http-request", "process", "HTTP request", "Calls an HTTP endpoint for every message.", "url: http://localhost:8080/\nmethod: GET"),
        new("debug", "output", "Debug", "Shows the messages it receives.", "label: debug"),
        new("mqtt-out", "output", "MQTT out", "Publishes to an MQTT topic. Needs a connection named below in connections:.", "connection: broker\ntopic: out/topic\nqos: 0\nencode: json"),
        new("http-response", "output", "HTTP response", "Answers the request an http-in node received.", "statusCode: 200"),
        new("catch", "utility", "Catch", "Receives the errors of other nodes.", "scope: all"),
        new("status", "utility", "Status", "Receives status events of other nodes.", "scope: all"),
        new("comment", "utility", "Comment", "A note on the canvas; does nothing.", "description: Note"),
    ];

    public static NodeTemplate? Find(string type) => All.FirstOrDefault(t => t.Type == type);

    /// <summary>Types that implement a time-driven component: they have a time port (top and bottom of the node) that an output can be wired to.</summary>
    public static bool IsTimeDriven(string? type) => type is "pid" or "first-order" or "script-step";

    public static string CategoryOf(string type) => Find(type)?.Category ?? "other";
}
