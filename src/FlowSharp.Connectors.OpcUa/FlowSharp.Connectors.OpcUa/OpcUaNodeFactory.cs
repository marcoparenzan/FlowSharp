using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Opc.Ua;
using INode = FlowSharp.Core.INode;

namespace FlowSharp.Connectors.OpcUa;

public sealed class OpcUaNodeFactory : IAsyncDisposable
{
    private readonly Dictionary<string,OpcUaSettings> settings;
    private readonly Func<OpcUaSettings,IOpcUaTransport> clients;
    private readonly bool ownsManager;
    private bool disposed;
    public ConnectionManager Connections {get;}
    public OpcUaNodeFactory(FlowDefinition flow,string pkiRoot,ConnectionManager? manager=null,Func<OpcUaSettings,IOpcUaTransport>? clientFactory=null)
    {
        settings=flow.Connections.Values.Where(c=>c.Type is "opcua" or "opc-ua").ToDictionary(c=>c.Name,c=>OpcUaConfiguration.Parse(c,pkiRoot),StringComparer.Ordinal);
        clients=clientFactory ?? (_=>new FoundationTransport());ownsManager=manager is null;Connections=manager ?? new();
    }
    public INode? Create(INodeContext context)
    {
        ObjectDisposedException.ThrowIf(disposed,this);
        if(context.Definition.Type is not ("opcua-subscribe" or "opcua-read" or "opcua-write" or "opcua-browse" or "opcua-call"))return null;
        var definition=context.Definition;
        try
        {
            var s=definition.Settings;
            var connection=OpcUaConfiguration.Text(s,"connection") ?? throw new ArgumentException();
            if(!settings.TryGetValue(connection,out var config))throw new ArgumentException();
            string[] allowed=["connection","nodeId","objectId","methodId","dataType","valueProperty","valueFrom","intervalMs","publishingIntervalMs","samplingIntervalMs","queueSize","discardOldest","arguments","name","label","description"];
            if(s.Any(p=>!allowed.Contains(p.Key)))throw new ArgumentException();
            if(definition.Type=="opcua-call")
            {
                _=NodeId.Parse(OpcUaConfiguration.Text(s,"objectId") ?? throw new ArgumentException());
                _=NodeId.Parse(OpcUaConfiguration.Text(s,"methodId") ?? throw new ArgumentException());
                if(s["arguments"] is {} arguments)
                    foreach(var arg in (JsonArray)arguments) {var a=(JsonObject)arg!;_=OpcUaCodec.ConvertValue(a["value"],OpcUaConfiguration.Text(a,"dataType") ?? throw new ArgumentException());}
            }
            else _=NodeId.Parse(OpcUaConfiguration.Text(s,"nodeId") ?? throw new ArgumentException());
            if(definition.Type=="opcua-write")_=OpcUaCodec.ClrType((OpcUaConfiguration.Text(s,"dataType") ?? "Double").Replace("[]","",StringComparison.Ordinal));
            if(OpcUaConfiguration.Number(s,"intervalMs",1000)<10 || OpcUaConfiguration.Number(s,"publishingIntervalMs",1000)<10 || OpcUaConfiguration.Number(s,"samplingIntervalMs",1000)<10 || OpcUaConfiguration.Number(s,"queueSize",1) is <1 or >65535)throw new ArgumentException();
            if(s["discardOldest"] is {} discard)_=discard.GetValue<bool>();
            return new Node(this,context,config);
        }
        catch(Exception) {throw new FlowDiagnosticException(definition.Source,"OPCUA_NODE_CONFIG","Invalid OPC UA node settings (details suppressed).");}
    }
    public async ValueTask DisposeAsync() {if(disposed)return;disposed=true;if(ownsManager)await Connections.DisposeAsync();}
    private sealed class Node(OpcUaNodeFactory factory,INodeContext context,OpcUaSettings config) : INode
    {
        private readonly CancellationTokenSource stop=new();
        private readonly SemaphoreSlim gate=new(1,1);
        private readonly object disposeLock=new();
        private Task? disposal;
        private ConnectionLease? lease;
        private OpcUaConnection? connection;
        private IAsyncDisposable? subscription;
        private bool started;
        private int disposed;
        public bool IsSource=>context.Definition.Type=="opcua-subscribe";
        private void Status(NodeStatus status) {if(status.NodeId==config.Name && Volatile.Read(ref disposed)==0)context.Status(status.State,"OPCUA_CONNECTION");}
        public async ValueTask StartAsync(CancellationToken ct=default)
        {
            using var linked=CancellationTokenSource.CreateLinkedTokenSource(ct,stop.Token);
            await gate.WaitAsync(linked.Token);
            try
            {
                ObjectDisposedException.ThrowIf(disposed!=0,this);
                if(started)return;
                factory.Connections.StatusChanged+=Status;
                try
                {
                    lease=await factory.Connections.AcquireAsync(config.Name,token=>
                    {
                        ObjectDisposedException.ThrowIf(factory.disposed,factory);
                        return ValueTask.FromResult<ISharedConnection>(new OpcUaConnection(config,factory.clients(config),factory.Connections));
                    },linked.Token);
                    connection=lease.Connection as OpcUaConnection ?? throw new InvalidOperationException();
                    if(IsSource)
                    {
                        var s=context.Definition.Settings;var nodeId=OpcUaConfiguration.Text(s,"nodeId")!;
                        var publishing=OpcUaConfiguration.Number(s,"publishingIntervalMs",OpcUaConfiguration.Number(s,"intervalMs",1000));
                        subscription=await connection.SubscribeAsync(nodeId,publishing,async (data,token)=>
                        {
                            using var admission=CancellationTokenSource.CreateLinkedTokenSource(token,stop.Token);
                            await context.ReceiveAsync(OpcUaCodec.Message(nodeId,data),admission.Token);
                        },linked.Token,OpcUaConfiguration.Number(s,"samplingIntervalMs",publishing),(uint)OpcUaConfiguration.Number(s,"queueSize",1),s["discardOldest"]?.GetValue<bool>() ?? true);
                    }
                    started=true;context.Status("connected","OPCUA_READY");
                }
                catch(Exception)
                {
                    await ReleaseAsync();
                    if(linked.IsCancellationRequested)throw new OperationCanceledException(linked.Token);
                    throw new FlowDiagnosticException(context.Definition.Source,"OPCUA_START","OPC UA node startup failed (details suppressed).");
                }
            }
            finally {gate.Release();}
        }
        public async ValueTask OnMessageAsync(FlowMessage message,CancellationToken ct=default)
        {
            using var linked=CancellationTokenSource.CreateLinkedTokenSource(ct,stop.Token);
            try
            {
                ObjectDisposedException.ThrowIf(disposed!=0,this);
                if(IsSource) {await context.SendAsync(0,message,linked.Token);return;}
                if(!started || connection is null)throw new InvalidOperationException();
                var s=context.Definition.Settings;var id=OpcUaConfiguration.Text(s,"nodeId")!;
                FlowMessage result;
                switch(context.Definition.Type)
                {
                    case "opcua-read":
                        var read=OpcUaCodec.Message(id,await connection.Transport.ReadAsync(id,linked.Token));
                        result=message with {Payload=read.Payload,Properties=Merge(message.Properties,read.Properties)};break;
                    case "opcua-write":
                        var value=OpcUaCodec.Value(message.Payload,OpcUaConfiguration.Text(s,"dataType") ?? "Double",OpcUaConfiguration.Text(s,"valueProperty") ?? ValueProperty(s));
                        var status=await connection.Transport.WriteAsync(id,value,linked.Token);
                        result=message with {Properties=Merge(message.Properties,new JsonObject {["opcua.nodeId"]=id,["opcua.statusCode"]=status.Code})};break;
                    case "opcua-browse": result=message with {Payload=new JsonPayload(await connection.Transport.BrowseAsync(id,linked.Token))};break;
                    case "opcua-call":
                        var args=(s["arguments"] as JsonArray ?? []).Select(arg=> {var a=(JsonObject)arg!;return OpcUaCodec.ConvertValue(a["value"],OpcUaConfiguration.Text(a,"dataType")!);}).ToArray();
                        result=message with {Payload=new JsonPayload(await connection.Transport.CallAsync(OpcUaConfiguration.Text(s,"objectId")!,OpcUaConfiguration.Text(s,"methodId")!,args,linked.Token))};break;
                    default:throw new InvalidOperationException();
                }
                await context.SendAsync(0,result,linked.Token);
            }
            catch(OperationCanceledException)when(linked.IsCancellationRequested){throw;}
            catch(Exception)
            {
                context.Status("error","OPCUA_OPERATION_FAILED");
                // A failed write/call can already have taken effect remotely. Never replay it.
                throw new FlowDiagnosticException(context.Definition.Source,"OPCUA_OPERATION","OPC UA operation failed; remote outcome may be unknown. No automatic replay (details suppressed).");
            }
        }
        private static string? ValueProperty(JsonObject settings)
        {
            var from=OpcUaConfiguration.Text(settings,"valueFrom");
            if(from is null or "payload")return null;
            if(from.StartsWith("payload.",StringComparison.Ordinal))return from[8..];
            if(from.StartsWith("msg.Payload.",StringComparison.Ordinal))return from[12..];
            throw new ArgumentException();
        }
        private static JsonObject Merge(JsonObject existing,JsonObject additions)
        {
            var output=(JsonObject)existing.DeepClone();foreach(var pair in additions)output[pair.Key]=pair.Value?.DeepClone();return output;
        }
        private async Task ReleaseAsync()
        {
            factory.Connections.StatusChanged-=Status;
            var sub=subscription;subscription=null;var old=lease;lease=null;connection=null;started=false;
            try {if(sub is not null)await sub.DisposeAsync();}finally{if(old is not null)await old.DisposeAsync();}
        }
        public ValueTask DisposeAsync() {lock(disposeLock)return new(disposal ??= DisposeCoreAsync());}
        private async Task DisposeCoreAsync()
        {
            Interlocked.Exchange(ref disposed,1);await stop.CancelAsync();await gate.WaitAsync();
            try {await ReleaseAsync();}finally {gate.Release();}
        }
    }
}
