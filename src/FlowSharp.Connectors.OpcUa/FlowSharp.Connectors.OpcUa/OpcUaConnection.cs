using FlowSharp.Core;
using FlowSharp.Runtime;
using Opc.Ua;

namespace FlowSharp.Connectors.OpcUa;

public sealed class OpcUaConnection : ISharedConnection
{
    private readonly OpcUaSettings settings;
    private readonly IOpcUaTransport transport;
    private readonly ConnectionManager manager;
    private readonly SemaphoreSlim gate=new(1,1);
    private readonly List<Registration> registrations=[];
    private readonly CancellationTokenSource stop=new();
    private readonly object recoveryLock=new();
    private Task? recovery;
    private bool connected;
    private bool disposed;
    public string Name=>settings.Name;
    public IOpcUaTransport Transport=>transport;
    public OpcUaConnection(OpcUaSettings settings,IOpcUaTransport transport,ConnectionManager manager)
    {
        this.settings=settings;this.transport=transport;this.manager=manager;
        transport.ConnectionLost+=Lost;
    }
    public async ValueTask ConnectAsync(CancellationToken ct=default)
    {
        await gate.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(disposed,this);
            try
            {
                await transport.ConnectAsync(settings,ct);
                foreach(var registration in registrations)
                    registration.Handle=await transport.SubscribeAsync(registration.NodeId,registration.Interval,registration.Callback,ct,registration.Sampling,registration.Queue,registration.Discard);
                connected=true;
            }
            catch
            {
                await ClearHandlesAsync();await transport.DisconnectAsync(CancellationToken.None);
                throw new FlowDiagnosticException(settings.Source,"OPCUA_CONNECT","OPC UA connection failed (details suppressed).");
            }
        }
        finally {gate.Release();}
    }
    public async ValueTask DisconnectAsync(CancellationToken ct=default)
    {
        await gate.WaitAsync(ct);
        try {if(!connected)return;connected=false;await ClearHandlesAsync();await transport.DisconnectAsync(ct);}
        finally {gate.Release();}
    }
    private async Task ClearHandlesAsync()
    {
        foreach(var r in registrations)
        {
            var handle=r.Handle;r.Handle=null;
            if(handle is not null)await handle.DisposeAsync();
        }
    }
    private void Lost()
    {
        lock(recoveryLock)
        {
            if(disposed || stop.IsCancellationRequested || recovery is {IsCompleted:false})return;
            recovery=Task.Run(RecoverAsync);
        }
    }
    private async Task RecoverAsync()
    {
        for(var attempt=0;!stop.IsCancellationRequested;attempt++)
        {
            try {await manager.ReconnectAsync(Name,stop.Token);return;}
            catch(OperationCanceledException)when(stop.IsCancellationRequested){return;}
            catch(Exception)
            {
                // Manager owns bounded exponential/jitter attempts; repeat bounded batches while leased.
                var delay=Math.Min(30000,1000*Math.Pow(2,Math.Min(attempt,5)))*(0.8+Random.Shared.NextDouble()*0.4);
                try {await Task.Delay(TimeSpan.FromMilliseconds(delay),stop.Token);}catch(OperationCanceledException){return;}
            }
        }
    }
    public async Task<IAsyncDisposable> SubscribeAsync(string nodeId,int interval,Func<DataValue,CancellationToken,ValueTask> callback,CancellationToken ct,int? samplingIntervalMs=null,uint queueSize=1,bool discardOldest=true)
    {
        await gate.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(disposed,this);
            if(!connected)throw new InvalidOperationException();
            var registration=new Registration(this,nodeId,interval,callback,samplingIntervalMs,queueSize,discardOldest);
            registration.Handle=await transport.SubscribeAsync(nodeId,interval,callback,ct,samplingIntervalMs,queueSize,discardOldest);
            registrations.Add(registration);return registration;
        }
        finally {gate.Release();}
    }
    private async ValueTask RemoveAsync(Registration r)
    {
        await gate.WaitAsync();
        try {if(registrations.Remove(r) && r.Handle is {} handle){r.Handle=null;await handle.DisposeAsync();}}
        finally {gate.Release();}
    }
    public async ValueTask DisposeAsync()
    {
        lock(recoveryLock) {if(disposed)return;disposed=true;transport.ConnectionLost-=Lost;}
        await stop.CancelAsync();
        // Do not await recovery here: ConnectionManager may hold its gate during last-lease disposal.
        await DisconnectAsync();await transport.DisposeAsync();
    }
    private sealed class Registration(OpcUaConnection owner,string nodeId,int interval,Func<DataValue,CancellationToken,ValueTask> callback,int? sampling,uint queue,bool discard) : IAsyncDisposable
    {
        public int? Sampling=>sampling;
        public uint Queue=>queue;
        public bool Discard=>discard;
        public string NodeId=>nodeId;
        public int Interval=>interval;
        public Func<DataValue,CancellationToken,ValueTask> Callback=>callback;
        public IAsyncDisposable? Handle {get;set;}
        public ValueTask DisposeAsync()=>owner.RemoveAsync(this);
    }
}
