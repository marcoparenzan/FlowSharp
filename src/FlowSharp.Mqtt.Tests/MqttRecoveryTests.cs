using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using FlowSharp.Runtime;

namespace FlowSharp.Mqtt.Tests;

public sealed class MqttRecoveryTests
{
    private static readonly TimeSpan Limit=TimeSpan.FromSeconds(3);
    private static TaskCompletionSource Signal()=>new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static MqttSettings Settings(int timeout=2000)=>new() {Name="broker",Host="localhost",TimeoutMs=timeout,Source=new("recovery.yaml",4,3)};
    private static ConnectionManager Manager(Func<TimeSpan,CancellationToken,Task>? delay=null,int attempts=3,Func<double>? random=null)=>new(
        new() {MaxAttempts=attempts,InitialDelay=TimeSpan.FromMilliseconds(10),MaxDelay=TimeSpan.FromMilliseconds(25),JitterFraction=.2},delay??((_,ct)=>{ct.ThrowIfCancellationRequested();return Task.CompletedTask;}),random??(()=>.5));
    private static async ValueTask<ConnectionLease> Acquire(ConnectionManager manager,RecoveryTransport fake,Func<TimeSpan,CancellationToken,Task>? pause=null,int timeout=2000)=>await manager.AcquireAsync("broker",_=>ValueTask.FromResult<ISharedConnection>(new MqttConnection(Settings(timeout),fake,manager,pause)));

    [Fact]
    public async Task Failed_receipt_while_transport_claims_connected_forces_recovery()
    {
        var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        var recovered=Signal();var sawFailure=false;connection.StatusChanged+=s=>{if(s.Text=="MQTT_RECEIPT_NOT_ACKNOWLEDGED")sawFailure=true;};
        manager.StatusChanged+=s=>{if(sawFailure&&s.State=="connected")recovered.TrySetResult();};
        await using var subscription=await connection.SubscribeAsync("values",1,(_,_)=>throw new IOException("private mailbox error"),default);
        var receipt=new RecoveryReceipt();await Assert.ThrowsAsync<FlowDiagnosticException>(()=>fake.EmitAsync(receipt));Assert.Equal(0,receipt.Acks);
        await recovered.Task.WaitAsync(Limit);Assert.True(fake.Connects>=2);Assert.True(fake.Disconnects>=1);Assert.Equal(2,fake.Subscriptions.Count);Assert.True(fake.IsConnected);
    }

    [Fact]
    public async Task Disconnect_cancels_blocked_receipt_before_recovery_can_acquire_manager_gate()
    {
        var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        var receiving=Signal();await using var subscription=await connection.SubscribeAsync("values",1,async(_,ct)=>{receiving.TrySetResult();await Task.Delay(Timeout.Infinite,ct);},default);
        var receipt=new RecoveryReceipt();var receive=fake.EmitAsync(receipt);await receiving.Task.WaitAsync(Limit);
        var gateEntered=Signal();var releaseGate=Signal();var blocker=new RecoveryTransport {Connecting=async ct=>{gateEntered.TrySetResult();await releaseGate.Task.WaitAsync(ct);}};
        var acquisition=manager.AcquireAsync("other",_=>ValueTask.FromResult<ISharedConnection>(new NamedConnection("other",blocker))).AsTask();await gateEntered.Task.WaitAsync(Limit);
        try {fake.Lose();await Assert.ThrowsAsync<FlowDiagnosticException>(()=>receive.WaitAsync(Limit));Assert.Equal(0,receipt.Acks);}
        finally
        {
            releaseGate.TrySetResult();
            try {await receive.WaitAsync(Limit);}catch(FlowDiagnosticException){ }
        }
        var other=await acquisition.WaitAsync(Limit);await other.DisposeAsync();
    }

    private static TaskCompletionSource ObserveRecovery(ConnectionManager manager,RecoveryTransport fake)
    {
        var ready=Signal();manager.StatusChanged+=s=>{if(s.NodeId=="broker" && s.State=="connected" && fake.Connects>1)ready.TrySetResult();};return ready;
    }

    [Theory][InlineData(0d,8d,16d,20d)][InlineData(.5d,10d,20d,25d)][InlineData(1d,12d,24d,25d)]
    public async Task Backoff_is_exponential_capped_with_controlled_jitter_and_same_client(double random,double first,double second,double third)
    {
        var delays=new List<double>();await using var manager=Manager((delay,ct)=>{ct.ThrowIfCancellationRequested();delays.Add(delay.TotalMilliseconds);return Task.CompletedTask;},4,()=>random);
        var fake=new RecoveryTransport();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        await using var sub=await connection.SubscribeAsync("values",1,(_,_)=>ValueTask.CompletedTask,default);var ready=ObserveRecovery(manager,fake);fake.FailConnects=3;fake.Lose();await ready.Task.WaitAsync(Limit);
        Assert.Equal(new[]{first,second,third},delays);Assert.Equal(5,fake.Connects);Assert.Equal(2,fake.Subscriptions.Count);Assert.Same(connection,lease.Connection);
    }

    [Fact]
    public async Task Restoration_has_one_subscription_per_filter_at_current_max_qos()
    {
        var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        await using var low=await connection.SubscribeAsync("a/#",0,(_,_)=>ValueTask.CompletedTask,default);
        await using var high=await connection.SubscribeAsync("a/#",2,(_,_)=>ValueTask.CompletedTask,default);
        var removed=await connection.SubscribeAsync("b/#",1,(_,_)=>ValueTask.CompletedTask,default);await removed.DisposeAsync();fake.Subscriptions.Clear();
        var ready=ObserveRecovery(manager,fake);fake.Lose();await ready.Task.WaitAsync(Limit);var restored=Assert.Single(fake.Subscriptions);Assert.Equal(("a/#",2),restored);
    }

    [Fact]
    public async Task Publish_queued_during_reconnect_waits_for_new_epoch_and_sends_once()
    {
        var entered=Signal();var release=Signal();var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        fake.Connecting=async ct=>{entered.TrySetResult();await release.Task.WaitAsync(ct);};fake.Lose();await entered.Task.WaitAsync(Limit);
        var publishing=connection.PublishAsync(new("out",new byte[]{1}),default).AsTask();Assert.False(publishing.IsCompleted);Assert.Equal(0,fake.Publishes);
        release.TrySetResult();await publishing.WaitAsync(Limit);Assert.Equal(1,fake.Publishes);Assert.Equal(1,fake.PublishSuccesses);Assert.Equal(2,fake.Connects);
    }

    [Fact]
    public async Task Lost_epoch_cancels_active_publish_without_replay_and_next_message_can_succeed()
    {
        var entered=Signal();var fake=new RecoveryTransport {Publishing=async ct=>{entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);}};
        await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;var ready=ObserveRecovery(manager,fake);
        var send=connection.PublishAsync(new("out",new byte[]{1}),default).AsTask();await entered.Task.WaitAsync(Limit);fake.Lose();
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>send.WaitAsync(Limit));Assert.Equal("MQTT_DISCONNECTED",error.Code);await ready.Task.WaitAsync(Limit);
        Assert.Equal(1,fake.Publishes);Assert.Equal(0,fake.PublishSuccesses);fake.Publishing=null;await connection.PublishAsync(new("out",new byte[]{2}),default);Assert.Equal(2,fake.Publishes);Assert.Equal(1,fake.PublishSuccesses);
    }

    [Fact]
    public async Task Readiness_and_publish_deadlines_are_bounded_for_cooperative_transports()
    {
        await using var manager=Manager();var fake=new RecoveryTransport();await using var unconnected=new MqttConnection(Settings(80),fake,manager);
        var waiting=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>unconnected.PublishAsync(new("out",ReadOnlyMemory<byte>.Empty),default).AsTask());Assert.Equal("MQTT_TIMEOUT",waiting.Code);Assert.Equal(0,fake.Publishes);
        var connected=new RecoveryTransport {Publishing=ct=>new(Task.Delay(Timeout.Infinite,ct))};await using var lease=await Acquire(manager,connected,timeout:80);var connection=(MqttConnection)lease.Connection;
        var timed=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>connection.PublishAsync(new("out",ReadOnlyMemory<byte>.Empty),default).AsTask());Assert.Equal("MQTT_TIMEOUT",timed.Code);Assert.Equal(0,connected.PublishSuccesses);
    }

    [Fact]
    public async Task Caller_cancels_readiness_wait_without_publishing_or_cancelling_recovery()
    {
        var entered=Signal();var release=Signal();var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        fake.Connecting=async ct=>{entered.TrySetResult();await release.Task.WaitAsync(ct);};var ready=ObserveRecovery(manager,fake);fake.Lose();await entered.Task.WaitAsync(Limit);
        using var stop=new CancellationTokenSource();var send=connection.PublishAsync(new("out",ReadOnlyMemory<byte>.Empty),stop.Token).AsTask();stop.Cancel();await Assert.ThrowsAnyAsync<OperationCanceledException>(()=>send);
        release.TrySetResult();await ready.Task.WaitAsync(Limit);Assert.Equal(0,fake.Publishes);Assert.True(fake.IsConnected);
    }

    [Fact]
    public async Task Removed_recipient_cancellation_does_not_abort_other_matching_subscriptions()
    {
        var entered=Signal();var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;var accepted=0;
        var removed=await connection.SubscribeAsync("values",1,async(_,ct)=>{entered.TrySetResult();await Task.Delay(Timeout.Infinite,ct);},default);
        await using var survivor=await connection.SubscribeAsync("values",1,(_,_)=>{accepted++;return ValueTask.CompletedTask;},default);
        var receipt=new RecoveryReceipt();var receiving=fake.EmitAsync(receipt);await entered.Task.WaitAsync(Limit);await removed.DisposeAsync();await receiving.WaitAsync(Limit);
        Assert.Equal(1,accepted);Assert.Equal(1,receipt.Acks);Assert.Equal(1,fake.Connects);
    }

    [Fact]
    public async Task Partial_acceptance_is_explicit_and_redelivery_can_duplicate_an_earlier_recipient()
    {
        var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;var earlier=0;var later=0;var fail=true;
        await using var first=await connection.SubscribeAsync("values",1,(_,_)=>{earlier++;return ValueTask.CompletedTask;},default);
        await using var second=await connection.SubscribeAsync("values",1,(_,_)=>{if(fail)throw new IOException("private receipt error");later++;return ValueTask.CompletedTask;},default);
        var ready=ObserveRecovery(manager,fake);var receipt=new RecoveryReceipt();await Assert.ThrowsAsync<FlowDiagnosticException>(()=>fake.EmitAsync(receipt));Assert.Equal(1,earlier);Assert.Equal(0,later);Assert.Equal(0,receipt.Acks);
        fail=false;await ready.Task.WaitAsync(Limit);var redelivered=new RecoveryReceipt();await fake.EmitAsync(redelivered);Assert.Equal(2,earlier);Assert.Equal(1,later);Assert.Equal(1,redelivered.Acks);
    }

    [Fact]
    public async Task Exhausted_retry_batch_uses_injected_pause_and_disposal_cancels_it()
    {
        var paused=Signal();var fake=new RecoveryTransport();await using var manager=Manager(attempts:1);
        await using var lease=await Acquire(manager,fake,async(time,ct)=>{Assert.Equal(TimeSpan.FromSeconds(1),time);paused.TrySetResult();await Task.Delay(Timeout.Infinite,ct);});
        var connection=(MqttConnection)lease.Connection;fake.FailConnects=10;fake.Lose();await paused.Task.WaitAsync(Limit);await connection.DisposeAsync().AsTask().WaitAsync(Limit);Assert.Equal(1,fake.Disposals);Assert.Equal(2,fake.Connects);
    }

    [Fact]
    public async Task Duplicate_disconnect_notifications_do_not_replace_client_or_duplicate_restore()
    {
        var entered=Signal();var release=Signal();var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        await using var sub=await connection.SubscribeAsync("values",1,(_,_)=>ValueTask.CompletedTask,default);var ready=ObserveRecovery(manager,fake);
        fake.Connecting=async ct=>{entered.TrySetResult();await release.Task.WaitAsync(ct);};fake.Lose();await entered.Task.WaitAsync(Limit);for(var i=0;i<20;i++)fake.NotifyDisconnected();
        release.TrySetResult();await ready.Task.WaitAsync(Limit);await connection.PublishAsync(new("out",ReadOnlyMemory<byte>.Empty),default);Assert.Equal(2,fake.Connects);Assert.Equal(2,fake.Subscriptions.Count);
    }

    [Fact]
    public async Task Subscription_cancelled_during_connect_is_not_restored_after_the_gate_opens()
    {
        var entered=Signal();var release=Signal();var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        await using var survivor=await connection.SubscribeAsync("a/#",1,(_,_)=>ValueTask.CompletedTask,default);var removed=await connection.SubscribeAsync("b/#",1,(_,_)=>ValueTask.CompletedTask,default);
        fake.Subscriptions.Clear();fake.Connecting=async ct=>{entered.TrySetResult();await release.Task.WaitAsync(ct);};var ready=ObserveRecovery(manager,fake);fake.Lose();await entered.Task.WaitAsync(Limit);
        var removal=removed.DisposeAsync().AsTask();release.TrySetResult();await ready.Task.WaitAsync(Limit);await removal.WaitAsync(Limit);Assert.Equal("a/#",Assert.Single(fake.Subscriptions).Filter);
    }

    [Fact]
    public async Task Failed_subscription_restore_is_retried_before_readiness_and_publish()
    {
        var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        await using var sub=await connection.SubscribeAsync("values",1,(_,_)=>ValueTask.CompletedTask,default);var ready=ObserveRecovery(manager,fake);fake.FailSubscriptions=1;fake.Lose();
        var publish=connection.PublishAsync(new("out",ReadOnlyMemory<byte>.Empty),default).AsTask();await ready.Task.WaitAsync(Limit);await publish.WaitAsync(Limit);
        Assert.Equal(3,fake.Connects);Assert.Equal(2,fake.Subscriptions.Count);Assert.Equal(1,fake.PublishSuccesses);
    }

    [Fact]
    public async Task Silent_disconnected_state_does_not_spin_on_an_old_completed_readiness_task()
    {
        var fake=new RecoveryTransport();await using var manager=Manager();await using var lease=await Acquire(manager,fake);var connection=(MqttConnection)lease.Connection;
        fake.LoseWithoutNotice();await connection.PublishAsync(new("out",ReadOnlyMemory<byte>.Empty),default).AsTask().WaitAsync(Limit);Assert.Equal(2,fake.Connects);Assert.Equal(1,fake.PublishSuccesses);
    }

    private sealed class NamedConnection(string name,RecoveryTransport fake) : ISharedConnection
    {
        public string Name=>name;
        public ValueTask ConnectAsync(CancellationToken ct=default)=>fake.ConnectAsync(Settings(),ct);
        public ValueTask DisconnectAsync(CancellationToken ct=default)=>fake.DisconnectAsync(ct);
        public ValueTask DisposeAsync()=>fake.DisposeAsync();
    }
    private sealed class RecoveryReceipt
    {
        public int Acks;
        public MqttPublication Packet {get;init;}=new("values",new byte[]{1},1);
    }
    private sealed class RecoveryTransport : IMqttTransport
    {
        public event Func<MqttDelivery,CancellationToken,ValueTask>? Received;public event Action? Disconnected;
        public bool IsConnected {get;private set;}
        public int Connects,Disconnects,Disposals,Publishes,PublishSuccesses,FailConnects,FailSubscriptions;
        public ConcurrentQueue<(string Filter,int Qos)> Subscriptions {get;}=[];
        public Func<CancellationToken,ValueTask>? Connecting {get;set;}
        public Func<CancellationToken,ValueTask>? Publishing {get;set;}
        public ValueTask SubscribeAsync(string filter,int qos,CancellationToken ct)
        {ct.ThrowIfCancellationRequested();if(FailSubscriptions-->0)throw new IOException("private subscription error");Subscriptions.Enqueue((filter,qos));return ValueTask.CompletedTask;}
        public ValueTask UnsubscribeAsync(string filter,CancellationToken ct)=>ValueTask.CompletedTask;
        public async ValueTask ConnectAsync(MqttSettings settings,CancellationToken ct)
        {ct.ThrowIfCancellationRequested();Interlocked.Increment(ref Connects);if(FailConnects-->0)throw new IOException("private connection error");if(Connecting is not null)await Connecting(ct);ct.ThrowIfCancellationRequested();IsConnected=true;}
        public ValueTask DisconnectAsync(CancellationToken ct)
        {ct.ThrowIfCancellationRequested();Interlocked.Increment(ref Disconnects);IsConnected=false;Disconnected?.Invoke();return ValueTask.CompletedTask;}
        public async ValueTask PublishAsync(MqttPublication packet,CancellationToken ct)
        {ct.ThrowIfCancellationRequested();Interlocked.Increment(ref Publishes);if(Publishing is not null)await Publishing(ct);ct.ThrowIfCancellationRequested();Interlocked.Increment(ref PublishSuccesses);}
        public void Lose() {IsConnected=false;Disconnected?.Invoke();}
        public void LoseWithoutNotice() {IsConnected=false;}
        public void NotifyDisconnected() => Disconnected?.Invoke();
        public async Task EmitAsync(RecoveryReceipt receipt,CancellationToken ct=default)
        {if(Received is {} handlers)foreach(Func<MqttDelivery,CancellationToken,ValueTask> handler in handlers.GetInvocationList())await handler(new(receipt.Packet,false,token=>{token.ThrowIfCancellationRequested();Interlocked.Increment(ref receipt.Acks);return ValueTask.CompletedTask;}),ct);}
        public ValueTask DisposeAsync() {Disposals++;IsConnected=false;return ValueTask.CompletedTask;}
    }
}
