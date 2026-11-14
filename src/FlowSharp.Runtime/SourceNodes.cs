using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Core;

namespace FlowSharp.Runtime;

/// <summary>Optional once/interval injection. No timer unless configured; sends and pump lifetime are awaited.</summary>
internal sealed class InjectNode(INodeContext context) : INode
{
    public bool IsSource => true;
    private readonly CancellationTokenSource stop = new();
    private Task pump = Task.CompletedTask;
    public async ValueTask StartAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        var settings=context.Definition.Settings;
        var once=settings["once"]?.GetValue<bool>() ?? false;
        var interval=settings["intervalMs"] is { } n ? int.Parse(n.ToJsonString(),System.Globalization.CultureInfo.InvariantCulture) : 0;
        // The once message is sent before StartAsync returns, so it precedes the first logical instant (deterministic in simulation).
        if(once) await EmitAsync(ct);
        if(interval>0) pump=PumpAsync(interval);
    }
    private async Task PumpAsync(int interval)
    {
        try { while(true) {await Task.Delay(interval,stop.Token);await EmitAsync(stop.Token);} }
        catch(OperationCanceledException) { }
    }
    private ValueTask EmitAsync(CancellationToken ct) => context.SendAsync(0,new FlowMessage {Payload=new JsonPayload(context.Definition.Settings["payload"]?.DeepClone()),Properties=context.Definition.Settings["properties"]?.DeepClone() as JsonObject ?? new()},ct);
    public ValueTask OnMessageAsync(FlowMessage message,CancellationToken ct=default)=>context.SendAsync(0,message,ct);
    public async ValueTask DisposeAsync() {await stop.CancelAsync();await pump;stop.Dispose();}
}

/// <summary>Bounded status-event source with explicitly lossy overflow. No retained history.</summary>
internal sealed class StatusSourceNode(INodeContext context,FlowRuntime runtime) : INode
{
    public bool IsSource => true;
    private readonly CancellationTokenSource stop=new();
    private readonly Channel<NodeStatus> events=Channel.CreateBounded<NodeStatus>(new BoundedChannelOptions(64) {FullMode=BoundedChannelFullMode.DropOldest,SingleReader=true});
    private Task pump=Task.CompletedTask;
    public ValueTask StartAsync(CancellationToken ct=default)
    {ct.ThrowIfCancellationRequested(); runtime.StatusChanged+=OnStatus; pump=PumpAsync();return ValueTask.CompletedTask;}
    private void OnStatus(NodeStatus status)
    {
        if(status.NodeId==context.Definition.Id) return;
        if(context.Definition.Settings["scope"] is JsonArray scope && !scope.Any(x=>x?.GetValue<string>()==status.NodeId)) return;
        events.Writer.TryWrite(status);
    }
    private async Task PumpAsync()
    {
        try
        {
            await foreach(var status in events.Reader.ReadAllAsync(stop.Token))
                await context.SendAsync(0,new FlowMessage {Payload=new JsonPayload(new JsonObject { ["nodeId"]=status.NodeId,["state"]=status.State,["text"]=status.Text})},stop.Token);
        }
        catch(OperationCanceledException) { }
    }
    public ValueTask OnMessageAsync(FlowMessage message,CancellationToken ct=default)
    {context.Status("active");return context.SendAsync(0,message,ct);}
    public async ValueTask DisposeAsync() {runtime.StatusChanged-=OnStatus;await stop.CancelAsync();events.Writer.TryComplete();await pump;stop.Dispose();}
}

public sealed record NodeSettingSchema(string Name,string Kind,bool Required=false);
public sealed record NodeSchema(string Type,IReadOnlyList<NodeSettingSchema> Settings);
/// <summary>Gate1 built-in metadata; connectors supply their own schemas in Gate2.</summary>
public static class NodeCatalog
{
    public static IReadOnlyList<NodeSchema> Schemas {get;} = [
        new("inject",[new("once","boolean"),new("intervalMs","integer"),new("payload","json")]),
        new("script",[new("code","qbsharp",true),new("language","string")]),
        new("debug",[new("label","string")]),new("catch",[new("scope","node-ids")]),
        new("status",[new("scope","node-ids")]),new("comment",[new("description","string")]),
        // Time-driven built-ins (see LANGUAGE.md, "Built-in time-driven components").
        new("pid",[new("periodMs","integer",true),new("kp","number"),new("ki","number"),new("kd","number")]),
        new("first-order",[new("periodMs","integer",true),new("tauMs","integer",true),new("gain","number"),new("initial","number")])];
}
