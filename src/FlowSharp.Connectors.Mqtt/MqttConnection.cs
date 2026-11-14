using System.Threading.Channels;
using FlowSharp.Core;
using FlowSharp.Runtime;

namespace FlowSharp.Connectors.Mqtt;

/// <summary>Shared session owned by ConnectionManager. Recovery restores subscriptions; publishes are never replayed.</summary>
internal sealed class MqttConnection : ISharedConnection
{
    private readonly MqttSettings settings;
    private readonly IMqttTransport client;
    private readonly ConnectionManager manager;
    private readonly CancellationTokenSource stop = new();
    private readonly CancellationToken lifetime;
    private CancellationTokenSource deliveries = new();
    private readonly SemaphoreSlim operations = new(1, 1);
    private readonly object sync = new();
    private readonly Dictionary<Guid, Subscription> subscriptions = [];
    private readonly Channel<bool> recover = Channel.CreateBounded<bool>(new BoundedChannelOptions(1)
        { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });
    private TaskCompletionSource ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource callbacksIdle = Completed();
    private int activeCallbacks;
    private int intentionalDisconnects;
    private int forcedRecovery;
    private readonly Func<TimeSpan,CancellationToken,Task> recoveryDelay;
    private readonly Task monitor;
    private bool disposed;
    private Task? disposal;
    public string Name => settings.Name;
    public event Action<NodeStatus>? StatusChanged;

    public MqttConnection(MqttSettings settings, IMqttTransport client, ConnectionManager manager, Func<TimeSpan,CancellationToken,Task>? retryDelay=null)
    {
        this.settings = settings; this.client = client; this.manager = manager;
        recoveryDelay=retryDelay ?? ((time,ct)=>Task.Delay(time,ct));
        lifetime = stop.Token;
        client.Received += ReceiveAsync; client.Disconnected += Disconnected;
        monitor = MonitorAsync();
    }
    private static TaskCompletionSource Completed()
    { var source = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously); source.SetResult(); return source; }
    private FlowDiagnosticException Error(string code) => new(settings.Source, code, "MQTT connection operation failed (details suppressed).");
    private void Status(string state, string code)
    {
        if (StatusChanged is not { } callbacks) return;
        foreach (Action<NodeStatus> callback in callbacks.GetInvocationList())
            try { callback(new(Name, state, code)); } catch (Exception) { }
    }
    private void EnsureOpen() { lock (sync) ObjectDisposedException.ThrowIf(disposed, this); }
    private void ResetReady() { lock (sync) if (ready.Task.IsCompleted) ready = new(TaskCreationOptions.RunContinuationsAsynchronously); }
    private async ValueTask ResetDeliveriesAsync()
    {
        CancellationTokenSource old;
        lock (sync) { old = deliveries; deliveries = new(); }
        try { await old.CancelAsync(); } finally { old.Dispose(); }
    }
    private void EnterCallback()
    {
        lock (sync)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            if (activeCallbacks++ == 0) callbacksIdle = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }
    private void ExitCallback() { lock (sync) if (--activeCallbacks == 0) callbacksIdle.TrySetResult(); }
    private CancellationTokenSource Deadline(CancellationToken ct)
    {
        var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, lifetime);
        linked.CancelAfter(settings.TimeoutMs); return linked;
    }
    private async ValueTask WaitOperationAsync(CancellationToken token, CancellationToken caller)
    {
        try { await operations.WaitAsync(token); }
        catch (OperationCanceledException) when (caller.IsCancellationRequested || lifetime.IsCancellationRequested) { throw; }
        catch (OperationCanceledException) { throw Error("MQTT_TIMEOUT"); }
    }
    private async ValueTask DisconnectTransportAsync(CancellationToken ct)
    {
        Interlocked.Increment(ref intentionalDisconnects);
        try { await client.DisconnectAsync(ct); }
        finally { Interlocked.Decrement(ref intentionalDisconnects); }
    }
    public async ValueTask ConnectAsync(CancellationToken ct = default)
    {
        EnsureOpen();
        using var linked = Deadline(ct);
        await WaitOperationAsync(linked.Token, ct);
        try
        {
            EnsureOpen();
            if (client.IsConnected) return;
            await ResetDeliveriesAsync();
            await client.ConnectAsync(settings, linked.Token);
            (string Filter, int Qos)[] filters;
            lock (sync) filters = subscriptions.Values.Where(s=>!s.Token.IsCancellationRequested).GroupBy(s => s.Filter).Select(g => (g.Key, g.Max(s => s.Qos))).ToArray();
            foreach (var f in filters) await client.SubscribeAsync(f.Filter, f.Qos, linked.Token);
            linked.Token.ThrowIfCancellationRequested();
            lock (sync) ready.TrySetResult();
        }
        catch (Exception error)
        {
            ResetReady();
            // A caller's cancelled token must not prevent best-effort cleanup of a partially connected client.
            using var cleanup = new CancellationTokenSource(settings.TimeoutMs);
            try { await DisconnectTransportAsync(cleanup.Token); } catch (Exception) { Status("error", "MQTT_CONNECT_CLEANUP_FAILED"); }
            if (error is OperationCanceledException && (ct.IsCancellationRequested || lifetime.IsCancellationRequested)) throw;
            throw Error(error is OperationCanceledException ? "MQTT_TIMEOUT" : "MQTT_CONNECT");
        }
        finally { operations.Release(); }
    }
    public async ValueTask DisconnectAsync(CancellationToken ct = default)
    {
        lock (sync) if (disposed) return;
        using var linked = Deadline(ct);
        ResetReady(); await ResetDeliveriesAsync();
        await WaitOperationAsync(linked.Token, ct);
        try { await DisconnectTransportAsync(linked.Token); }
        catch (OperationCanceledException) when (ct.IsCancellationRequested || lifetime.IsCancellationRequested) { throw; }
        catch (OperationCanceledException) { throw Error("MQTT_TIMEOUT"); }
        catch (Exception) { throw Error("MQTT_DISCONNECT"); }
        finally { operations.Release(); }
    }
    private void Disconnected()
    {
        if (client.IsConnected || Volatile.Read(ref intentionalDisconnects) != 0 || lifetime.IsCancellationRequested) return;
        ResetReady(); Status("disconnected", "MQTT_DISCONNECTED");
        QueueRecovery();
    }
    private void QueueRecovery(bool force=false)
    {
        if(lifetime.IsCancellationRequested)return;
        if(force)Interlocked.Exchange(ref forcedRecovery,1);
        recover.Writer.TryWrite(true);
    }
    private async Task MonitorAsync()
    {
        try
        {
            await foreach (var _ in recover.Reader.ReadAllAsync(lifetime))
            {
                var force=Interlocked.Exchange(ref forcedRecovery,0)!=0;
                if(client.IsConnected && !force)continue; // Coalesce delayed/repeated disconnect notifications.
                ResetReady();
                // Release blocked callbacks before waiting for the manager's gate or retry backoff.
                await ResetDeliveriesAsync();
                while(!lifetime.IsCancellationRequested)
                {
                    try
                    {
                        Status("reconnecting", "MQTT_RECONNECT_WAIT");
                        await manager.ReconnectAsync(Name,lifetime);
                        if(!client.IsConnected)throw Error("MQTT_RECONNECT");
                        break;
                    }
                    catch(OperationCanceledException)when(lifetime.IsCancellationRequested){return;}
                    catch(Exception)
                    {
                        Status("error","MQTT_RECONNECT_RETRY");
                        await recoveryDelay(TimeSpan.FromSeconds(1),lifetime);
                    }
                }
            }
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested) { }
    }
    public async ValueTask<Subscription> SubscribeAsync(string filter, int qos, Func<MqttDelivery, CancellationToken, ValueTask> receiver, CancellationToken ct)
    {
        EnsureOpen();
        using var linked = Deadline(ct);
        await WaitOperationAsync(linked.Token, ct);
        var sub = new Subscription(this, filter, qos, receiver);
        try
        {
            EnsureOpen();
            int? previous;
            lock (sync)
            {
                previous=subscriptions.Values.Where(s=>s.Filter==filter).Select(s=>(int?)s.Qos).Max();
                subscriptions.Add(sub.Id, sub);
            }
            if (client.IsConnected && (previous is null || qos>previous.Value))
                await client.SubscribeAsync(filter,Math.Max(previous??qos,qos),linked.Token);
            linked.Token.ThrowIfCancellationRequested();
            return sub;
        }
        catch (Exception error)
        {
            lock (sync) subscriptions.Remove(sub.Id);
            await sub.CancelAsync();
            if (error is OperationCanceledException && (ct.IsCancellationRequested || lifetime.IsCancellationRequested)) throw;
            throw Error(error is OperationCanceledException ? "MQTT_TIMEOUT" : "MQTT_SUBSCRIBE");
        }
        finally { operations.Release(); }
    }
    private async ValueTask RemoveAsync(Subscription sub)
    {
        await sub.CancelAsync();
        lock (sync) if (disposed) { subscriptions.Remove(sub.Id); return; }
        using var linked = Deadline(default);
        var acquired = false;
        try
        {
            await WaitOperationAsync(linked.Token, default); acquired = true;
            int? previous,maximum;
            lock (sync)
            {
                previous=subscriptions.Values.Where(s=>s.Filter==sub.Filter).Select(s=>(int?)s.Qos).Max();
                subscriptions.Remove(sub.Id);
                maximum = subscriptions.Values.Where(s => s.Filter == sub.Filter).Select(s => (int?)s.Qos).Max();
            }
            if (client.IsConnected)
            {
                if (maximum is null) await client.UnsubscribeAsync(sub.Filter, linked.Token);
                else if(maximum!=previous) await client.SubscribeAsync(sub.Filter, maximum.Value, linked.Token);
            }
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested) { }
        catch (Exception) { Status("error", "MQTT_UNSUBSCRIBE_FAILED"); }
        finally { lock (sync) subscriptions.Remove(sub.Id); if (acquired) operations.Release(); }
    }
    private async ValueTask ReceiveAsync(MqttDelivery packet, CancellationToken ct)
    {
        EnterCallback();
        try
        {
            Subscription[] targets; CancellationToken deliveryToken;
            lock (sync)
            {
                targets = subscriptions.Values.Where(s => MqttTopicMatcher.IsMatch(packet.Publication.Topic,s.Filter)).ToArray();
                deliveryToken = deliveries.Token;
            }
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, lifetime, deliveryToken);
            try
            {
                foreach (var sub in targets)
                {
                    if(sub.Token.IsCancellationRequested)continue;
                    using var recipient = CancellationTokenSource.CreateLinkedTokenSource(linked.Token, sub.Token);
                    try {await sub.Receiver(packet, recipient.Token);}
                    catch(OperationCanceledException)when(sub.Token.IsCancellationRequested && !linked.IsCancellationRequested)
                    { /* The recipient was removed; continue delivery to surviving subscriptions. */ }
                }
                linked.Token.ThrowIfCancellationRequested();
                await packet.Acknowledge(linked.Token);
            }
            catch (Exception error)
            {
                Status("error", "MQTT_RECEIPT_NOT_ACKNOWLEDGED");
                // Caller/local cancellation is not a transport fault; don't reconnect a shutting-down runtime.
                if(error is not OperationCanceledException && !linked.IsCancellationRequested)QueueRecovery(force:true);
                throw new FlowDiagnosticException(settings.Source, "MQTT_RECEIPT", "MQTT packet was not acknowledged (mailbox delivery failed).");
            }
        }
        finally { ExitCallback(); }
    }
    public async ValueTask PublishAsync(MqttPublication publication, CancellationToken ct)
    {
        EnterCallback();
        try
        {
            using var deadline=Deadline(ct);
            CancellationToken epoch=default;
            try
            {
                // Readiness wait belongs to the caller/lifetime, not to the old disconnected delivery epoch.
                while(true)
                {
                    deadline.Token.ThrowIfCancellationRequested();
                    Task connected;
                    lock(sync)
                    {
                        if(!client.IsConnected && ready.Task.IsCompleted)
                        {ready=new(TaskCreationOptions.RunContinuationsAsynchronously);QueueRecovery();}
                        connected=ready.Task;
                    }
                    await connected.WaitAsync(deadline.Token);
                    lock(sync)
                    {
                        if(!ReferenceEquals(connected,ready.Task) || !client.IsConnected)continue;
                        epoch=deliveries.Token;break;
                    }
                }
                using var publishing=CancellationTokenSource.CreateLinkedTokenSource(deadline.Token,epoch);
                // Never hold the subscription gate while waiting for a publish/QoS completion.
                await client.PublishAsync(publication,publishing.Token);
            }
            catch(OperationCanceledException)when(ct.IsCancellationRequested || lifetime.IsCancellationRequested){throw;}
            catch(OperationCanceledException)when(epoch.IsCancellationRequested){throw Error("MQTT_DISCONNECTED");}
            catch(OperationCanceledException)when(deadline.IsCancellationRequested){throw Error("MQTT_TIMEOUT");}
            catch(Exception){throw Error("MQTT_PUBLISH");}
        }
        finally { ExitCallback(); }
    }
    public ValueTask DisposeAsync()
    {
        lock (sync) return new(disposal ??= DisposeCoreAsync());
    }
    private async Task DisposeCoreAsync()
    {
        lock (sync) disposed = true;
        await stop.CancelAsync();
        await ResetDeliveriesAsync(); recover.Writer.TryComplete();
        Subscription[] subs;
        lock (sync) { subs = subscriptions.Values.ToArray(); subscriptions.Clear(); }
        foreach (var sub in subs) await sub.CancelAsync();
        client.Received -= ReceiveAsync; client.Disconnected -= Disconnected;
        await monitor;
        Task idle; lock (sync) idle = callbacksIdle.Task;
        await idle;
        // Stop-linked connect/subscribe operations must finish before disposing their transport.
        await operations.WaitAsync();
        try
        {
            try { await client.DisposeAsync(); } catch (Exception) { throw Error("MQTT_DISPOSE"); }
        }
        finally { operations.Release(); deliveries.Dispose(); stop.Dispose(); }
    }
    internal sealed class Subscription(MqttConnection owner, string filter, int qos, Func<MqttDelivery, CancellationToken, ValueTask> receiver) : IAsyncDisposable
    {
        private readonly CancellationTokenSource stop = new();
        private readonly object sync = new();
        private Task? disposal;
        public Guid Id { get; } = Guid.NewGuid();
        public string Filter => filter;
        public int Qos => qos;
        public Func<MqttDelivery, CancellationToken, ValueTask> Receiver => receiver;
        public CancellationToken Token => stop.Token;
        public ValueTask CancelAsync() => new(stop.CancelAsync());
        public ValueTask DisposeAsync() { lock (sync) return new(disposal ??= owner.RemoveAsync(this).AsTask()); }
    }
}
