using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Connectors.OpcUa;
using FlowSharp.Connectors.Http;
using FlowSharp.Connectors.Folder;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.CodeSharp;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

var configRoot=Environment.GetEnvironmentVariable("FLOWSHARP_CONFIG") ?? @"D:\Configurations\FlowSharp";
var configuration=new ConfigurationBuilder().AddJsonFile(Path.Combine(configRoot,"appsettings.json"),optional:true).AddEnvironmentVariables("FLOWSHARP_").Build();
var services=new ServiceCollection().AddLogging(b=>b.AddSimpleConsole(o=>o.SingleLine=true)).AddSingleton<IConfiguration>(configuration)
    .AddSingleton<FlowSharp.Core.IScriptEngine,QBSharpEngine>().BuildServiceProvider();
await using var provider=services;
var logs=provider.GetRequiredService<ILoggerFactory>(); var logger=logs.CreateLogger("FlowSharp.Host");
var engine=provider.GetRequiredService<FlowSharp.Core.IScriptEngine>();
using var stop=new CancellationTokenSource(); Console.CancelKeyPress+=(_,e)=> {e.Cancel=true;stop.Cancel();};
var mode=args.FirstOrDefault() ?? "validate";
var path=args.Skip(1).FirstOrDefault(a=>!a.StartsWith("--",StringComparison.Ordinal)) ?? Path.Combine(configRoot,"projects","demo-plant","flow.yaml");
try
{
    if(mode=="migrate")
    {
        // Placeholders only discover the included files: no credential is read and nothing resolved is written.
        var discover=new FlowLoader(Path.Combine(configRoot,"projects"),Path.Combine(configRoot,"secrets"), _=>"migration-placeholder", (_,_)=>Task.FromResult("migration-placeholder"));
        var original=await discover.LoadAsync(path,stop.Token);
        var writer=new FlowWriter(Path.Combine(configRoot,"projects"),Path.Combine(configRoot,"backups"));
        var changed=0;
        foreach(var file in original.Files)
        {
            var document=await writer.ReadAsync(file,stop.Token);
            if(FlowMigration.ToSchema2(document.Path,document.Text) is not {} migrated) continue;
            await writer.SaveAsync(document,migrated,stop.Token); changed++;   // conflict check + exact backup of the old bytes
        }
        var check=await discover.LoadAsync(path,stop.Token);
        var before=FlowGraph.Resolve(original).Select(e=>e.Id).Order(StringComparer.Ordinal).ToArray();
        var after=FlowGraph.Resolve(check).Select(e=>e.Id).Order(StringComparer.Ordinal).ToArray();
        if(!before.SequenceEqual(after)) throw new InvalidOperationException("Migrated graph differs from the original.");
        logger.LogInformation("Migrated {Changed} of {Files} files to schema 2; {Edges} edges, same graph as before. Backups in {Backups}.",changed,original.Files.Count,after.Length,Path.Combine(configRoot,"backups"));
        return 0;
    }
    var loader=mode=="demo" ? new FlowLoader(Path.Combine(configRoot,"projects"),Path.Combine(configRoot,"secrets"), _=>"demo-placeholder", (_,_)=>Task.FromResult("demo-placeholder")) : new FlowLoader(Path.Combine(configRoot,"projects"),Path.Combine(configRoot,"secrets"));
    if(mode=="demo") logger.LogInformation("Demo mode uses explicit placeholder environment/secret providers; no real credentials are read.");
    var flow=await loader.LoadAsync(path,stop.Token);
    foreach(var node in flow.Nodes.Where(n=>n.Type=="script"))
    {
        await using var script=await engine.CompileAsync(node,new ValidationContext(node,logs),stop.Token);
    }
    // Time-driven script nodes (PySharp, MatSharp, QBSharp): creating one checks the language, period, state and bindings before anything starts.
    var scripts=new ScriptStepNodeFactory();
    foreach(var node in flow.Nodes.Where(n=>n.Type=="script-step"))
    {
        await using var step=scripts.Create(new ValidationContext(node,logs)) ?? throw new InvalidOperationException("script-step factory returned no node.");
    }
    logger.LogInformation("Validated flow: {Nodes} nodes, {Files} files, {Connections} connection definitions (not opened).",flow.Nodes.Count,flow.Files.Count,flow.Connections.Count);
    // The synthetic demo must not prepare real transport configurations for its mocked nodes.
    var connectorFlow=mode=="demo" ? flow with {Connections=new Dictionary<string,ConnectionDefinition>()} : flow;
    await using var connections = new ConnectionManager();
    await using var mqtt = new MqttNodeFactory(connectorFlow, Path.Combine(configRoot,"pki"), connections);
    await using var opcua = new OpcUaNodeFactory(connectorFlow, Path.Combine(configRoot,"pki","opcua"), connections);
    await using var http = new HttpNodeFactory(flow,ConnectorOptions.Http(configuration,configRoot));
    var folder = flow.Nodes.Any(n=>n.Type.StartsWith("folder-",StringComparison.Ordinal)) ? new FolderNodeFactory(flow,ConnectorOptions.Folder(configuration)) : null;
    if(mode=="validate") return 0;
    if(mode is not ("run" or "demo")) throw new ArgumentException("Usage: validate|run|demo|migrate [flow.yaml] [--persist]");
    var state=args.Contains("--persist") ? Path.Combine(configRoot,"state") : null;
    if(mode=="demo")
    {
        // Explicit smoke-test mocks: not MQTT/OPC UA connectors.
        flow=flow with {Nodes=flow.Nodes.Select(n=>n.Type switch {"mqtt-in"=>n with {Type="inject"},"mqtt-out" or "opcua-write"=>n with {Type="debug"},_=>n}).ToArray()};
        logger.LogInformation("Demo mode: MQTT sources and MQTT/OPC UA sinks are explicitly mocked.");
    }
    await using var runtime=new FlowRuntime(flow,engine,logs,state,overrideFactory:context => mqtt.Create(context) ?? opcua.Create(context) ?? http.Create(context) ?? folder?.Create(context) ?? scripts.Create(context));
    long valid=0,bad=0,binary=0;
    runtime.DebugMessage+=(id,message)=>
    {
        if(message.Payload is JsonPayload {Value: JsonObject data})
        {
            if(id is "publish" or "opc-write" && data["valueF"]?.GetValue<double>()==77) Interlocked.Increment(ref valid);
            if(id=="log-bad") Interlocked.Increment(ref bad);
            if(id=="raw-debug" && data["counter"]?.GetValue<int>()==42 && data["reading"]?.GetValue<float>()==12.5f) Interlocked.Increment(ref binary);
        }
    };
    await runtime.StartAsync(stop.Token);
    if(mode=="demo")
    {
        await runtime.InjectAsync("scale",new FlowMessage {Payload=new JsonPayload(JsonNode.Parse("{\"value\":25}"))},stop.Token);
        await runtime.InjectAsync("scale",new FlowMessage {Payload=new JsonPayload(new JsonObject())},stop.Token);
        await runtime.InjectAsync("decode-raw",new FlowMessage {Payload=new BinaryPayload(new byte[]{0,0,0,42,0x41,0x48,0,0})},stop.Token);
        await runtime.InjectAsync("decode-raw",new FlowMessage {Payload=new BinaryPayload(new byte[3])},stop.Token);
        await runtime.DrainAsync(stop.Token);
        if(valid!=2 || bad!=1 || binary!=1) throw new InvalidOperationException("Synthetic demo assertions failed.");
        logger.LogInformation("Demo passed: scaled sink deliveries {Valid}, invalid-input deliveries {Bad}, decoded binary deliveries {Binary}.",valid,bad,binary);
        return 0;
    }
    logger.LogInformation("Runtime started. Common nodes, MQTT, OPC UA, HTTP and Folder are supported; Ctrl+C stops. Inject supports API, once and intervalMs.");
    await Task.Delay(Timeout.Infinite,stop.Token); return 0;
}
catch(OperationCanceledException) when(stop.IsCancellationRequested) {return 0;}
catch(FlowDiagnosticException ex) {logger.LogError("{Diagnostic}",ex.Message);return 1;}
catch(Exception ex) {logger.LogError("Host failed: {Type} (details suppressed).",ex.GetType().Name);return 1;}

sealed class ValidationContext(NodeDefinition definition,ILoggerFactory logs) : INodeContext
{
    public NodeDefinition Definition=>definition;
    public ContextScopes Context {get;}=new(new ContextStore(),new ContextStore(),new ContextStore());
    public ILogger Logger {get;}=logs.CreateLogger("FlowSharp.Validation");
    public ValueTask SendAsync(int port,FlowMessage message,CancellationToken ct=default)=>ValueTask.CompletedTask;
    public void Status(string state,string? text=null) { }
}
