using FlowSharp.Core;
using FlowSharp.Runtime;

namespace FlowSharp.Connectors.Mqtt;

/// <summary>MQTT-only node factory. Leases are acquired during Start, released during node disposal.</summary>
public sealed class MqttNodeFactory : IAsyncDisposable
{
    private readonly Dictionary<string,MqttSettings> settings;
    private readonly Func<MqttSettings,IMqttTransport> clients;
    private readonly bool ownsManager;
    private readonly Func<TimeSpan,CancellationToken,Task>? recoveryDelay;
    private readonly object lifecycle = new();
    private readonly Dictionary<string,MqttConnection> activeConnections = new(StringComparer.Ordinal);
    private bool disposed;
    private Task? disposal;
    public ConnectionManager Connections {get;}
    public event Action<NodeStatus>? StatusChanged;
    public MqttNodeFactory(FlowDefinition flow,string pkiRoot,ConnectionManager? manager=null,Func<MqttSettings,IMqttTransport>? clientFactory=null,Func<TimeSpan,CancellationToken,Task>? recoveryDelay=null)
    {
        this.recoveryDelay=recoveryDelay;
        settings=flow.Connections.Values.Where(c=>c.Type=="mqtt").ToDictionary(c=>c.Name,c=>MqttConfiguration.Parse(c,pkiRoot),StringComparer.Ordinal);
        clients=clientFactory ?? (_=>new MqttNetTransport());ownsManager=manager is null;Connections=manager ?? new ConnectionManager();
        Connections.StatusChanged+=Publish;
    }
    private void Publish(NodeStatus status)
    {
        if(Volatile.Read(ref disposed))return;
        if(StatusChanged is not {} callbacks)return;
        foreach(Action<NodeStatus> callback in callbacks.GetInvocationList())try{callback(status);}catch(Exception){ }
    }
    private ValueTask<ISharedConnection> MakeAsync(MqttSettings configuration,CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock(lifecycle)
        {
            EnsureOpen();
            try
            {
                var connection=new MqttConnection(configuration,clients(configuration),Connections,recoveryDelay);
                connection.StatusChanged+=Publish;activeConnections[configuration.Name]=connection;
                return ValueTask.FromResult<ISharedConnection>(connection);
            }
            catch(Exception) {throw new FlowDiagnosticException(configuration.Source,"MQTT_CREATE","MQTT transport creation failed (details suppressed).");}
        }
    }
    private void EnsureOpen() {lock(lifecycle)ObjectDisposedException.ThrowIf(disposed,this);}
    public INode? Create(INodeContext context)
    {
        EnsureOpen();
        if(context.Definition.Type is not ("mqtt-in" or "mqtt-out"))return null;
        var name=MqttConfiguration.Text(context.Definition.Settings,"connection");
        if(name is null || !settings.TryGetValue(name,out var config))throw new FlowDiagnosticException(context.Definition.Source,"MQTT_CONNECTION","MQTT connection does not exist.");
        try
        {
            var s=context.Definition.Settings;
            MqttConfiguration.ValidateQos(MqttConfiguration.Number(s,"qos",0));
            var input=context.Definition.Type=="mqtt-in";
            if(MqttConfiguration.Text(s,"topic") is {} topic)MqttConfiguration.ValidateTopic(topic,input);
            else if(input)throw new ArgumentException();
            var mode=MqttConfiguration.Text(s,input?"decode":"encode") ?? "binary";
            if(mode is not ("binary" or "json" or "text"))throw new ArgumentException();
            return new MqttNode(this,context,config,input,mode);
        }
        catch(Exception e) when(e is ArgumentException or InvalidOperationException or FormatException or OverflowException)
        {throw new FlowDiagnosticException(context.Definition.Source,"MQTT_NODE_CONFIG","Invalid MQTT node settings.");}
    }
    public ValueTask DisposeAsync() {lock(lifecycle)return new(disposal ??= DisposeCoreAsync());}
    private async Task DisposeCoreAsync()
    {
        lock(lifecycle)
        {
            disposed=true;Connections.StatusChanged-=Publish;
            foreach(var connection in activeConnections.Values)connection.StatusChanged-=Publish;
            activeConnections.Clear();
        }
        if(ownsManager)await Connections.DisposeAsync();
    }

    private sealed class MqttNode : INode
    {
        private readonly MqttNodeFactory factory;
        private readonly INodeContext context;
        private readonly MqttSettings config;
        private readonly bool input;
        private readonly string mode;
        private readonly CancellationToken lifetime;
        public MqttNode(MqttNodeFactory factory,INodeContext context,MqttSettings config,bool input,string mode)
        {
            this.factory=factory;this.context=context;this.config=config;this.input=input;this.mode=mode;
            lifetime=stop.Token;
        }
        public bool IsSource => input;
        private ConnectionLease? lease;
        private MqttConnection? connection;
        private MqttConnection.Subscription? subscription;
        private readonly CancellationTokenSource stop=new();
        private readonly SemaphoreSlim lifecycle=new(1,1);
        private readonly object disposalLock=new();
        private Task? disposal;
        private bool started;
        private int disposed;
        private void OnStatus(NodeStatus status){if(Volatile.Read(ref disposed)==0 && status.NodeId==config.Name)context.Status(status.State,status.Text);}
        public async ValueTask StartAsync(CancellationToken ct=default)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed)!=0,this);
            using var linked=CancellationTokenSource.CreateLinkedTokenSource(ct,lifetime);
            await lifecycle.WaitAsync(linked.Token);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed)!=0,this);
                factory.EnsureOpen();if(started)return;
                factory.StatusChanged+=OnStatus;
                try
                {
                    lease=await factory.Connections.AcquireAsync(config.Name,token=>factory.MakeAsync(config,token),linked.Token);
                    connection=lease.Connection as MqttConnection ?? throw new FlowDiagnosticException(context.Definition.Source,"MQTT_CONNECTION_TYPE","A differently typed connection owns this name.");
                    if(input)subscription=await connection.SubscribeAsync(MqttConfiguration.Text(context.Definition.Settings,"topic")!,MqttConfiguration.Number(context.Definition.Settings,"qos",0),ReceiveAsync,linked.Token);
                    linked.Token.ThrowIfCancellationRequested();
                    context.Status("connected","MQTT_READY");started=true;
                }
                catch(Exception error)
                {
                    try {await ReleaseAsync();} catch(Exception) {throw new FlowDiagnosticException(context.Definition.Source,"MQTT_START_CLEANUP","MQTT startup cleanup failed (details suppressed).");}
                    if(error is OperationCanceledException && linked.IsCancellationRequested)throw;
                    if(error is FlowDiagnosticException)throw;
                    throw new FlowDiagnosticException(context.Definition.Source,"MQTT_START","MQTT node startup failed (details suppressed).");
                }
            }
            finally {lifecycle.Release();}
        }
        private async ValueTask ReceiveAsync(MqttDelivery message,CancellationToken ct)
        {
            if(Volatile.Read(ref disposed)!=0)return;
            using var linked=CancellationTokenSource.CreateLinkedTokenSource(ct,lifetime);
            try {await context.ReceiveAsync(MqttPayloadCodec.Message(message),linked.Token);}
            catch(OperationCanceledException)when(lifetime.IsCancellationRequested && !ct.IsCancellationRequested)
            { /* Node removal withdraws only this recipient, not the other matching sources. */ }
        }
        public async ValueTask OnMessageAsync(FlowMessage message,CancellationToken ct=default)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed)!=0,this);
            // Input packets may arrive during subscribe startup; output nodes must have completed lease acquisition.
            if(!input && !Volatile.Read(ref started))throw new FlowDiagnosticException(context.Definition.Source,"MQTT_NODE_STATE","MQTT output node has not started.");
            using var linked=CancellationTokenSource.CreateLinkedTokenSource(ct,lifetime);
            try
            {
                if(input)
                {
                    if(message.Payload is not BinaryPayload bytes)throw new ArgumentException();
                    var decoded=MqttPayloadCodec.Decode(bytes.Value,mode);
                    await context.SendAsync(0,message with {Payload=decoded},linked.Token);
                }
                else
                {
                    var s=context.Definition.Settings;
                    var topic=MqttConfiguration.Text(s,"topic") ?? message.Topic ?? throw new ArgumentException();MqttConfiguration.ValidateTopic(topic,false);
                    var qos=MqttConfiguration.Number(s,"qos",0);MqttConfiguration.ValidateQos(qos);
                    var publication=new MqttPublication(topic,MqttPayloadCodec.Encode(message.Payload,mode),qos,s["retain"]?.GetValue<bool>() ?? false,MqttPayloadCodec.UserProperties(message));
                    await (connection ?? throw new InvalidOperationException()).PublishAsync(publication,linked.Token);
                }
            }
            catch(OperationCanceledException)when(linked.IsCancellationRequested){throw;}
            catch(FlowDiagnosticException){throw;}
            catch(Exception)
            {throw new FlowDiagnosticException(context.Definition.Source,input?"MQTT_DECODE":"MQTT_ENCODE","MQTT payload handling failed (content suppressed).");}
        }
        private async ValueTask ReleaseAsync()
        {
            factory.StatusChanged-=OnStatus;
            var oldSubscription=subscription;subscription=null;
            var oldLease=lease;lease=null;connection=null;started=false;
            try {if(oldSubscription is not null)await oldSubscription.DisposeAsync();}
            finally {if(oldLease is not null)await oldLease.DisposeAsync();}
        }
        public ValueTask DisposeAsync() {lock(disposalLock)return new(disposal ??= DisposeCoreAsync());}
        private async Task DisposeCoreAsync()
        {
            Interlocked.Exchange(ref disposed,1);
            await stop.CancelAsync();
            await lifecycle.WaitAsync();
            try {await ReleaseAsync();}
            finally {lifecycle.Release();stop.Dispose();}
        }
    }
}
