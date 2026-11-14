using System.Diagnostics;
using System.Text.Json;
using FlowSharp.Spike;
using Microsoft.Extensions.Logging;
using YamlDotNet.RepresentationModel;

using var logging = LoggerFactory.Create(b => b.AddSimpleConsole(o => o.SingleLine = true));
var logger = logging.CreateLogger("Gate0");
var config = Environment.GetEnvironmentVariable("FLOWSHARP_CONFIG") ?? @"D:\Configurations\FlowSharp";
var flowFile = args.Length > 0 ? Path.GetFullPath(args[0]) : Path.Combine(config, "projects", "demo-plant", "flow.yaml");
var flow = await new FlowLoader(Path.Combine(config,"projects")).LoadAsync(flowFile);
logger.LogInformation("Loaded {Name}: {Files} files, {Nodes} nodes, {Connections} connections", flow.Name, flow.Files.Count, flow.Nodes.Count, flow.Connections.Count);
var parameters = new ValueStore(); foreach (var p in flow.Parameters) parameters.Set(p.Key, p.Value);
var fixtureResults = new List<object>();
var failed = false;
foreach (var definition in flow.Nodes.Where(n => FlowLoader.Scalar(FlowLoader.Field(n,"type")) == "script"))
{
    var id = FlowLoader.Scalar(FlowLoader.Field(definition,"id"))!;
    var sends = new List<int>(); var warnings = new LogSink();
    var bindings = SpikeBindings.Create(parameters, send: (_, a) => { sends.Add(Convert.ToInt32(a[0])); return ValueTask.FromResult<object?>(null); });
    bindings.SetValue("Log", warnings);
    var limits = FlowLoader.Field(definition, "limits") as YamlMappingNode;
    var maxSteps = long.Parse(limits is null ? "100000" : FlowLoader.Scalar(FlowLoader.Field(limits,"maxSteps")) ?? "100000");
    var timeout = int.Parse(limits is null ? "2000" : FlowLoader.Scalar(FlowLoader.Field(limits,"timeoutMs")) ?? "2000");
    await using var node = new ScriptNode(bindings,maxSteps,timeout);
    try
    {
        await node.CompileAsync(FlowLoader.Scalar(FlowLoader.Field(definition,"code"))!);
        if (id == "scale")
        {
            var data = (DynamicRecord)DynamicRecord.FromJson("{\"value\":25}")!;
            await node.InvokeAsync(new(data));
            if (Convert.ToDouble(data.GetMember("valueF")) != 77 || !Equals(data.GetMember("unit"), "F")) throw new InvalidOperationException("Scale mismatch.");
            await node.InvokeAsync(new(DynamicRecord.FromJson("{}")));
            if (!sends.SequenceEqual([1,2])) throw new InvalidOperationException("Scale routing mismatch.");
        }
        else if (id == "decode-raw")
        {
            var msg = new SpikeMessage(new byte[] {0,0,0,42,0x41,0x48,0,0});
            await node.InvokeAsync(msg);
            var decoded = (Dictionary<string,object>)msg.Payload!;
            if (Convert.ToInt32(decoded["counter"]) != 42 || Convert.ToSingle(decoded["reading"]) != 12.5f) throw new InvalidOperationException("Binary mismatch.");
            await node.InvokeAsync(new(new byte[3]));
            if (sends.Count != 1 || warnings.Warnings != 1) throw new InvalidOperationException("Short-frame mismatch.");
        }
        fixtureResults.Add(new { id, passed = true, sends, warnings = warnings.Warnings });
        logger.LogInformation("Fixture script {Id}: passed", id);
    }
    catch (Exception ex)
    {
        failed = true;
        // Errors may contain script data: only sanitized type/code are recorded.
        var code = ex is QBSharp.Core.Diagnostics.ScriptRuntimeException qbs ? qbs.Diagnostic.Code : ex.GetType().Name;
        fixtureResults.Add(new { id, passed = false, error = code });
        logger.LogError("Fixture script {Id}: failed ({Code})", id, code);
    }
}

var measurements = new List<object>();
foreach (var kind in new[] { "json", "binary" })
{
    long sends = 0;
    await using var node = new ScriptNode(SpikeBindings.Create(send: (_, _) => { sends++; return ValueTask.FromResult<object?>(null); }));
    await node.CompileAsync(kind == "json" ? "msg.Payload.value = msg.Payload.value + 1\nSend(1, msg)" : "Dim counter = Bytes.ReadInt32(msg.Payload, 0, \"BE\")\nDim reading = Bytes.ReadSingle(msg.Payload, 4, \"BE\")\nSend(1, msg)");
    SpikeMessage Message() => kind == "json" ? new(DynamicRecord.FromJson("{\"value\":1}")) : new(new byte[] {0,0,0,42,0x41,0x48,0,0});
    var warm = Message(); for (var i=0;i<2000;i++) await node.InvokeAsync(warm);
    foreach (var count in new[] {1000,100000})
    {
        // Message construction included; sinks count only, no retained delivery history.
        var latency = new double[count];
        var before = GC.GetTotalMemory(true); var allocations = GC.GetTotalAllocatedBytes(true);
        using var process = Process.GetCurrentProcess(); process.Refresh(); var workingBefore = process.WorkingSet64;
        var watch = Stopwatch.StartNew();
        for (var i=0;i<count;i++)
        {
            var start = Stopwatch.GetTimestamp(); await node.InvokeAsync(Message()); latency[i] = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
        }
        watch.Stop(); var allocated = GC.GetTotalAllocatedBytes(true)-allocations;
        var after = GC.GetTotalMemory(true); process.Refresh();
        Array.Sort(latency);
        var measurement = new {kind,count, elapsedMs=watch.Elapsed.TotalMilliseconds, messagesPerSecond=count/watch.Elapsed.TotalSeconds,
            meanUs=latency.Average(), p50Us=latency[count/2], p95Us=latency[(int)(count*0.95)], p99Us=latency[(int)(count*0.99)],
            allocatedBytes=allocated, allocatedBytesPerMessage=allocated/(double)count, managedBefore=before, managedAfter=after,
            workingBefore, workingAfter=process.WorkingSet64, node.Parser.ScriptParses, node.Parser.ExpressionParses};
        measurements.Add(measurement);
        logger.LogInformation("{Kind} {Count}: {Rate:F0} msg/s, mean {Mean:F2} us, allocated {Allocated:F0} B/msg",kind,count,measurement.messagesPerSecond,measurement.meanUs,measurement.allocatedBytesPerMessage);
    }
}
var report = new { gate=0, timestamp=DateTimeOffset.UtcNow, runtime=Environment.Version.ToString(), configuration="Release recommended; verify invocation", tieredCompilation=Environment.GetEnvironmentVariable("DOTNET_TieredCompilation") ?? "default", fixtureResults, measurements };
var reportDir = @"D:\Dev\BuildArtifacts\FlowSharp\reports"; Directory.CreateDirectory(reportDir);
var reportFile = Path.Combine(reportDir,$"gate0-{DateTime.UtcNow:yyyyMMdd-HHmmss}-{Guid.NewGuid():N}.json");
await File.WriteAllTextAsync(reportFile,JsonSerializer.Serialize(report,new JsonSerializerOptions {WriteIndented=true}));
logger.LogInformation("Report: {Path}",reportFile);
return failed ? 1 : 0;
