using System.Collections.Concurrent;
using System.Globalization;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.CodeSharp;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

// Runs one flow on a simulated clock and prints what its debug nodes receive. Development tool for the samples: it prints message
// payloads, which the real host deliberately never logs. Connector nodes (MQTT, OPC UA, HTTP, Folder) are not available here; script-step nodes are.
const string Usage = """
    usage: runner <flow.yaml> [--seconds N] [--every N] [--enable node@seconds] [--disable node@seconds]

      --seconds N            simulated time to run, default 10
      --every N              print one of every N messages per debug node, default 1
      --enable/--disable     change a time-driven component's time participation at a simulated instant (can be repeated)
    """;

if (args.Length == 0 || args[0] is "-h" or "--help") { Console.WriteLine(Usage); return args.Length == 0 ? 2 : 0; }

try
{
    var file = Path.GetFullPath(args[0]);
    double seconds = 10; int every = 1; var changes = new List<(double At, string Node, TimeParticipation Value)>();
    for (var i = 1; i < args.Length; i++)
    {
        string Next() => i + 1 < args.Length ? args[++i] : throw new ArgumentException($"{args[i]} needs a value.");
        switch (args[i])
        {
            case "--seconds": seconds = double.Parse(Next(), CultureInfo.InvariantCulture); break;
            case "--every": every = int.Parse(Next(), CultureInfo.InvariantCulture); break;
            case "--enable" or "--disable":
                var enable = args[i] == "--enable"; var spec = Next();
                var at = spec.LastIndexOf('@');
                if (at < 1) throw new ArgumentException("Use node@seconds, for example b/plant@2.");
                changes.Add((double.Parse(spec[(at + 1)..], CultureInfo.InvariantCulture), spec[..at], enable ? TimeParticipation.Enable : TimeParticipation.Disable));
                break;
            default: throw new ArgumentException($"Unknown option {args[i]}.");
        }
    }
    if (seconds < 0 || every < 1) throw new ArgumentException("--seconds must be >= 0 and --every >= 1.");

    // The flow's own folder is the include root; samples use no secrets, and the secrets folder need not exist.
    var loader = new FlowLoader(Path.GetDirectoryName(file)!, Path.Combine(Path.GetTempPath(), "flowsharp-no-secrets"));
    var flow = await loader.LoadAsync(Path.GetFileName(file));
    var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    var scripts = new ScriptStepNodeFactory();   // time-driven script nodes (script-step): PySharp, MatSharp, QBSharp
    await using var runtime = new FlowRuntime(flow, new QBSharpEngine(), NullLoggerFactory.Instance, clock: FlowClock.Simulated(start), overrideFactory: scripts.Create);

    var seen = new ConcurrentBag<(TimeSpan At, string Node, string Port, string Text)>();
    var counts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
    var statuses = new ConcurrentBag<string>();
    runtime.DebugMessage += (node, message) =>
    {
        var n = counts.AddOrUpdate(node, 1, (_, c) => c + 1);
        if ((n - 1) % every != 0) return;
        var text = message.Payload switch
        {
            JsonPayload json => json.Value?.ToJsonString() ?? "null",
            TextPayload t => '"' + t.Value + '"',
            BinaryPayload b => $"<{b.Value.Length} bytes>",
            _ => "?"
        };
        if (message.Error is { } error) text += $"   [error from {error.NodeId}: {error.Code}]";
        seen.Add(((message.LogicalTime ?? start) - start, node, message.Port ?? "", text));
    };
    runtime.StatusChanged += status => { if (status.State == "error") statuses.Add($"{status.NodeId}: {status.Text}"); };

    Console.WriteLine($"flow: {flow.Name}   nodes: {flow.Nodes.Count}   edges: {FlowGraph.Resolve(flow).Count}   simulated: {seconds.ToString(CultureInfo.InvariantCulture)} s");
    await runtime.StartAsync();
    var instants = 0;
    foreach (var change in changes.OrderBy(c => c.At))
    {
        if (change.At > seconds) break;
        instants += await runtime.AdvanceAsync(start.AddSeconds(change.At));
        runtime.SetTimeParticipation(change.Node, change.Value);
        Console.WriteLine($"  (t={change.At.ToString("0.###", CultureInfo.InvariantCulture)} s: {change.Node} time participation -> {change.Value})");
    }
    instants += await runtime.AdvanceAsync(start.AddSeconds(seconds));
    await runtime.DrainAsync();

    Console.WriteLine();
    foreach (var item in seen.OrderBy(s => s.At).ThenBy(s => s.Node, StringComparer.Ordinal).ThenBy(s => s.Text, StringComparer.Ordinal))
        Console.WriteLine($"t={item.At.TotalSeconds.ToString("0.000", CultureInfo.InvariantCulture),7} s  {item.Node,-12} {(item.Port.Length > 0 ? "[" + item.Port + "] " : "")}{item.Text}");
    Console.WriteLine();
    Console.WriteLine($"{instants} logical instants; messages seen by debug nodes: " +
        (counts.IsEmpty ? "none" : string.Join(", ", counts.OrderBy(c => c.Key, StringComparer.Ordinal).Select(c => $"{c.Key}={c.Value}"))));
    // Node errors are part of what a flow does (the errors sample provokes one on purpose): report them, do not fail the run.
    foreach (var s in statuses.Order(StringComparer.Ordinal)) Console.WriteLine("node error status: " + s);
    return 0;
}
catch (FlowDiagnosticException ex) { Console.Error.WriteLine(ex.Message); return 1; }
catch (Exception ex) when (ex is ArgumentException or FormatException or OverflowException or InvalidOperationException) { Console.Error.WriteLine(ex.Message); return 2; }
