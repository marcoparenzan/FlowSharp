using System.Text.Json.Nodes;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Mqtt.Tests;

/// <summary>Task 2.2: cooperative in-memory transports only. No sockets, MQTTnet clients, certificates or broker.</summary>
public sealed class MqttConnectionLifecycleTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);
    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static ConnectionManager Manager(int attempts = 1) => new(new() { MaxAttempts = attempts }, (_, ct) => { ct.ThrowIfCancellationRequested(); return Task.CompletedTask; }, () => .5);
    private static MqttSettings Settings(string name = "broker", int timeout = 5000) => new() { Name = name, Host = "test.invalid", TimeoutMs = timeout, Source = new("flow.yaml", 9, 3) };
    private static ValueTask<ConnectionLease> Acquire(ConnectionManager manager, LifecycleTransport fake, string name = "broker") =>
        manager.AcquireAsync(name, _ => ValueTask.FromResult<ISharedConnection>(new MqttConnection(Settings(name), fake, manager)));
    private static FlowDefinition Flow() => new("lifecycle", [], new Dictionary<string, ConnectionDefinition>
    { ["broker"] = new("broker", "mqtt", new JsonObject { ["host"] = "test.invalid", ["timeoutMs"] = 5000 }, new("flow.yaml", 9, 3)) }, new(), []);
    private static LifecycleContext Context(bool source = false) => new(new NodeDefinition
    { Id = "n", Type = source ? "mqtt-in" : "mqtt-out", Settings = new JsonObject { ["connection"] = "broker", ["topic"] = "test/topic" } });
    private static MqttNodeFactory Factory(FlowDefinition flow, ConnectionManager manager, Func<MqttSettings, IMqttTransport> client) =>
        new(flow, @"D:\Dev\BuildArtifacts\FlowSharp\task22-pki-unused", manager, client);

    [Fact]
    public async Task Concurrent_leases_share_one_client_and_last_release_disposes_once()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport(); var created = 0;
        var leases = await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => manager.AcquireAsync("broker", _ =>
        { Interlocked.Increment(ref created); return ValueTask.FromResult<ISharedConnection>(new MqttConnection(Settings(), fake, manager)); }).AsTask()));
        Assert.Equal(1, created); Assert.Equal(1, fake.Connects);
        Assert.All(leases, lease => Assert.Same(leases[0].Connection, lease.Connection));
        for (var i = 0; i < 15; i++) await leases[i].DisposeAsync();
        Assert.Equal(0, fake.Disposals); Assert.True(fake.IsConnected);
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => leases[15].DisposeAsync().AsTask())).WaitAsync(Limit);
        Assert.Equal(1, fake.Disconnects); Assert.Equal(1, fake.Disposals);
        Assert.Equal(0, fake.ReceivedHandlers); Assert.Equal(0, fake.DisconnectedHandlers);
        Assert.False(fake.IsConnected);
    }

    [Fact]
    public async Task Initial_connection_retries_use_shared_manager_backoff_without_replacing_transport()
    {
        var delays = new List<TimeSpan>();
        await using var manager = new ConnectionManager(new() { MaxAttempts = 3, InitialDelay = TimeSpan.FromMilliseconds(10), MaxDelay = TimeSpan.FromMilliseconds(50), JitterFraction = 0 },
            (delay, ct) => { ct.ThrowIfCancellationRequested(); delays.Add(delay); return Task.CompletedTask; });
        var fake = new LifecycleTransport(); fake.Connecting = _ => fake.Connects <= 2 ? throw new IOException("private-retry-value") : ValueTask.CompletedTask;
        var lease = await Acquire(manager, fake); Assert.Equal(3, fake.Connects); Assert.Equal(0, fake.Disposals);
        Assert.Equal(new[] { 10d, 20d }, delays.Select(x => x.TotalMilliseconds));
        await lease.DisposeAsync(); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Explicit_reconnect_preserves_connection_identity_and_live_lease_count()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport();
        var first = await Acquire(manager, fake); var second = await Acquire(manager, fake);
        await manager.ReconnectAsync("broker"); Assert.Same(first.Connection, second.Connection); Assert.Equal(2, fake.Connects);
        await first.DisposeAsync(); Assert.Equal(0, fake.Disposals); await second.DisposeAsync(); Assert.Equal(1, fake.Disposals);
        Assert.Equal(0, fake.ReceivedHandlers); Assert.Equal(0, fake.DisconnectedHandlers);
    }

    [Fact]
    public async Task Different_names_have_independent_clients()
    {
        await using var manager = Manager(); var a = new LifecycleTransport(); var b = new LifecycleTransport();
        var first = await Acquire(manager, a, "a"); var second = await Acquire(manager, b, "b");
        Assert.NotSame(first.Connection, second.Connection); await first.DisposeAsync();
        Assert.Equal(1, a.Disposals); Assert.Equal(0, b.Disposals); await second.DisposeAsync(); Assert.Equal(1, b.Disposals);
    }

    [Fact]
    public async Task All_concurrent_disposers_await_the_same_transport_cleanup()
    {
        await using var manager = Manager(); var entered = Signal(); var release = Signal();
        var fake = new LifecycleTransport { Disposing = async () => { entered.TrySetResult(); await release.Task; } };
        var lease = await Acquire(manager, fake); var connection = lease.Connection;
        var first = connection.DisposeAsync().AsTask(); await entered.Task.WaitAsync(Limit);
        var second = connection.DisposeAsync().AsTask();
        try { Assert.False(first.IsCompleted); Assert.False(second.IsCompleted); Assert.Same(first, second); }
        finally { release.TrySetResult(); }
        await Task.WhenAll(first, second).WaitAsync(Limit); await lease.DisposeAsync(); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Exhausted_connect_failure_is_sanitized_disposed_and_next_acquisition_recovers()
    {
        await using var manager = Manager(); var failed = new LifecycleTransport { Connecting = _ => throw new IOException("private-password") };
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => Acquire(manager, failed).AsTask());
        Assert.Equal("MQTT_CONNECT", error.Code); Assert.Equal(new SourceLocation("flow.yaml", 9, 3), error.Location);
        Assert.DoesNotContain("private-password", error.ToString()); Assert.Null(error.InnerException); Assert.Equal(1, failed.Disposals);
        var next = new LifecycleTransport(); await using var lease = await Acquire(manager, next); Assert.Equal(1, next.Connects);
    }

    [Fact]
    public async Task Cancellation_during_connect_cleans_client_without_registering_a_lease()
    {
        await using var manager = Manager(); var entered = Signal();
        var fake = new LifecycleTransport { Connecting = async ct => { entered.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); } };
        using var ct = new CancellationTokenSource();
        var pending = manager.AcquireAsync("broker", _ => ValueTask.FromResult<ISharedConnection>(new MqttConnection(Settings(), fake, manager)), ct.Token).AsTask();
        await entered.Task.WaitAsync(Limit); ct.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending.WaitAsync(Limit));
        Assert.Equal(1, fake.Disposals); Assert.False(fake.DisposedDuringConnect);
        await using var recovered = await Acquire(manager, new LifecycleTransport());
    }

    [Fact]
    public async Task Cancelled_queued_acquirer_never_calls_its_factory_or_consumes_reference()
    {
        await using var manager = Manager(); var entered = Signal(); var release = Signal();
        var fake = new LifecycleTransport { Connecting = async ct => { entered.TrySetResult(); await release.Task.WaitAsync(ct); } };
        var first = Acquire(manager, fake).AsTask(); await entered.Task.WaitAsync(Limit);
        var calls = 0; using var ct = new CancellationTokenSource();
        var waiter = manager.AcquireAsync("broker", _ => { calls++; throw new InvalidOperationException(); }, ct.Token).AsTask(); ct.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter.WaitAsync(Limit));
        release.TrySetResult(); var lease = await first.WaitAsync(Limit); Assert.Equal(0, calls);
        await lease.DisposeAsync(); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Connect_deadline_is_passed_to_fake_and_is_reported_as_timeout()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport { Connecting = ct => new(Task.Delay(Timeout.Infinite, ct)) };
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => manager.AcquireAsync("broker", _ =>
            ValueTask.FromResult<ISharedConnection>(new MqttConnection(Settings(timeout: 100), fake, manager))).AsTask().WaitAsync(Limit));
        Assert.Equal("MQTT_TIMEOUT", error.Code); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Connection_disposal_cancels_and_awaits_inflight_connect_before_transport_disposal()
    {
        await using var manager = Manager(); var entered = Signal();
        var fake = new LifecycleTransport { Connecting = async ct => { entered.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); } };
        var connection = new MqttConnection(Settings(), fake, manager); var connecting = connection.ConnectAsync().AsTask();
        await entered.Task.WaitAsync(Limit); var disposal = connection.DisposeAsync().AsTask();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => connecting.WaitAsync(Limit));
        await disposal.WaitAsync(Limit); Assert.False(fake.DisposedDuringConnect); Assert.Equal(1, fake.Disposals);
        await connection.DisposeAsync(); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Recovery_waiting_on_manager_gate_is_cancelled_by_connection_disposal()
    {
        await using var manager = Manager(); var broker = new LifecycleTransport(); var lease = await Acquire(manager, broker);
        var entered = Signal(); var release = Signal(); var waiting = Signal();
        var blocker = new LifecycleTransport { Connecting = async ct => { entered.TrySetResult(); await release.Task.WaitAsync(ct); } };
        var blocked = Acquire(manager, blocker, "other").AsTask(); await entered.Task.WaitAsync(Limit);
        var connection = (MqttConnection)lease.Connection;
        connection.StatusChanged += s => { if (s.Text == "MQTT_RECONNECT_WAIT") waiting.TrySetResult(); };
        broker.LoseConnection(); await waiting.Task.WaitAsync(Limit);
        try { await connection.DisposeAsync().AsTask().WaitAsync(Limit); Assert.Equal(1, broker.Disposals); }
        finally { release.TrySetResult(); }
        var other = await blocked.WaitAsync(Limit); await other.DisposeAsync(); await lease.DisposeAsync();
    }

    [Fact]
    public async Task Waiting_for_connection_ready_is_cancelled_and_awaited_on_disposal()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport();
        var connection = new MqttConnection(Settings(), fake, manager);
        var waiting = connection.PublishAsync(new("unused", ReadOnlyMemory<byte>.Empty), default).AsTask();
        Assert.False(waiting.IsCompleted); await connection.DisposeAsync().AsTask().WaitAsync(Limit);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting); Assert.Equal(0, fake.Publishes); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Subscription_start_failure_releases_lease_and_next_node_start_can_retry()
    {
        await using var manager = Manager(); var failed = new LifecycleTransport { Subscribing = _ => throw new IOException("private-subscribe-value") };
        var healthy = new LifecycleTransport(); var creations = 0;
        await using var factory = Factory(Flow(), manager, _ => ++creations == 1 ? failed : healthy);
        var context = Context(source: true); await using var node = factory.Create(context)!;
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.StartAsync().AsTask());
        Assert.Equal("MQTT_SUBSCRIBE", error.Code); Assert.DoesNotContain("private-subscribe-value", error.ToString()); Assert.Equal(1, failed.Disposals);
        await node.StartAsync(); await node.StartAsync(); Assert.Equal(2, creations); Assert.Equal(1, healthy.Connects);
        await node.DisposeAsync(); Assert.Equal(1, healthy.Disposals);
    }

    [Fact]
    public async Task Node_start_is_idempotent_and_disposal_racing_connect_releases_all_resources()
    {
        await using var manager = Manager(); var entered = Signal(); var fake = new LifecycleTransport
        { Connecting = async ct => { entered.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); } };
        await using var factory = Factory(Flow(), manager, _ => fake); await using var node = factory.Create(Context())!;
        var start = node.StartAsync().AsTask(); await entered.Task.WaitAsync(Limit);
        var disposal = node.DisposeAsync().AsTask();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => start.WaitAsync(Limit)); await disposal.WaitAsync(Limit);
        Assert.Equal(1, fake.Disposals); await node.DisposeAsync(); Assert.Equal(1, fake.Disposals);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => node.StartAsync().AsTask());
    }

    [Fact]
    public async Task Repeated_successful_start_does_not_leak_a_lease_or_status_subscription()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport(); var count = 0;
        await using var factory = Factory(Flow(), manager, _ => { count++; return fake; });
        var context = Context(); await using var node = factory.Create(context)!;
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => node.StartAsync().AsTask()));
        Assert.Equal(1, count); Assert.Equal(1, fake.Connects); Assert.Equal(1, context.Statuses.Count(s => s.Text == "MQTT_READY"));
        await node.DisposeAsync(); Assert.Equal(1, fake.Disposals);
        var before = context.Statuses.Count; fake.LoseConnection(); Assert.Equal(before, context.Statuses.Count);
    }

    [Fact]
    public async Task External_manager_is_not_owned_by_factory_and_active_nodes_release_their_own_leases()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport();
        var factory = Factory(Flow(), manager, _ => fake); var node = factory.Create(Context())!;
        await node.StartAsync(); await Task.WhenAll(factory.DisposeAsync().AsTask(), factory.DisposeAsync().AsTask());
        Assert.Equal(0, fake.Disposals); Assert.True(fake.IsConnected);
        Assert.Throws<ObjectDisposedException>(() => factory.Create(Context()));
        await node.DisposeAsync(); Assert.Equal(1, fake.Disposals);
        await using var next = await Acquire(manager, new LifecycleTransport(), "other");
    }

    [Fact]
    public async Task Owned_manager_disposal_cancels_clients_and_later_node_disposal_is_safe()
    {
        var fake = new LifecycleTransport(); var factory = new MqttNodeFactory(Flow(), @"D:\Dev\BuildArtifacts\FlowSharp\task22-pki-unused", clientFactory: _ => fake);
        var node = factory.Create(Context())!; await node.StartAsync();
        await factory.DisposeAsync().AsTask().WaitAsync(Limit); Assert.Equal(1, fake.Disposals);
        await node.DisposeAsync(); await factory.DisposeAsync(); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Different_connection_type_under_same_name_releases_only_the_failed_node_lease()
    {
        await using var manager = Manager(); var other = new OtherConnection();
        var original = await manager.AcquireAsync("broker", _ => ValueTask.FromResult<ISharedConnection>(other));
        await using var factory = Factory(Flow(), manager, _ => throw new InvalidOperationException("Must not create another connection."));
        var context = Context(); await using var node = factory.Create(context)!;
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.StartAsync().AsTask());
        Assert.Equal("MQTT_CONNECTION_TYPE", error.Code); Assert.Equal(0, other.Disposals);
        var before = context.Statuses.Count; await manager.ReconnectAsync("broker"); Assert.Equal(before, context.Statuses.Count);
        await original.DisposeAsync(); Assert.Equal(1, other.Disposals);
    }

    [Fact]
    public async Task Transport_factory_and_disconnect_errors_do_not_expose_private_details()
    {
        await using var manager = Manager(); await using var factory = Factory(Flow(), manager, _ => throw new IOException("private-factory-value"));
        await using var node = factory.Create(Context())!;
        var create = await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.StartAsync().AsTask());
        Assert.Equal("MQTT_CREATE", create.Code); Assert.DoesNotContain("private-factory-value", create.ToString());
        var fake = new LifecycleTransport { Disconnecting = _ => throw new IOException("private-disconnect-value") };
        var lease = await Acquire(manager, fake);
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => lease.DisposeAsync().AsTask());
        Assert.Equal("MQTT_DISCONNECT", error.Code); Assert.DoesNotContain("private-disconnect-value", error.ToString()); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Disposal_errors_are_sanitized_and_all_repeat_calls_observe_the_same_failure()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport { Disposing = () => throw new IOException("private-dispose-value") };
        var lease = await Acquire(manager, fake);
        var first = await Assert.ThrowsAsync<FlowDiagnosticException>(() => lease.DisposeAsync().AsTask());
        var second = await Assert.ThrowsAsync<FlowDiagnosticException>(() => lease.DisposeAsync().AsTask());
        Assert.Same(first, second); Assert.Equal("MQTT_DISPOSE", first.Code); Assert.DoesNotContain("private-dispose-value", first.ToString()); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Throwing_status_observers_cannot_break_acquisition_and_cleanup()
    {
        await using var manager = Manager(); var fake = new LifecycleTransport(); await using var factory = Factory(Flow(), manager, _ => fake);
        factory.StatusChanged += _ => throw new IOException("private-observer-value");
        await using var node = factory.Create(Context())!; await node.StartAsync(); await node.DisposeAsync(); Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task Node_disposal_cancels_inflight_subscription_start_and_releases_its_lease()
    {
        await using var manager = Manager(); var entered = Signal();
        var fake = new LifecycleTransport { Subscribing = async ct => { entered.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); } };
        await using var factory = Factory(Flow(), manager, _ => fake); await using var node = factory.Create(Context(source: true))!;
        var start = node.StartAsync().AsTask(); await entered.Task.WaitAsync(Limit);
        var disposal = node.DisposeAsync().AsTask();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => start.WaitAsync(Limit)); await disposal.WaitAsync(Limit);
        Assert.Equal(1, fake.Disposals); Assert.Equal(0, fake.ReceivedHandlers); Assert.Equal(0, fake.DisconnectedHandlers);
    }

    [Fact]
    public async Task Connection_disposal_cancels_and_awaits_an_active_receive_callback()
    {
        await using var manager = Manager(); var entered = Signal(); var active = 0; var disposedWithActiveReceiver = false;
        var fake = new LifecycleTransport { Disposing = () => { disposedWithActiveReceiver = Volatile.Read(ref active) != 0; return ValueTask.CompletedTask; } };
        var lease = await Acquire(manager, fake); var connection = (MqttConnection)lease.Connection;
        await using var subscription = await connection.SubscribeAsync("test/topic", 1, async (_, ct) =>
        {
            Interlocked.Increment(ref active); entered.TrySetResult();
            try { await Task.Delay(Timeout.Infinite, ct); } finally { Interlocked.Decrement(ref active); }
        }, default);
        var delivery = fake.EmitAsync(); await entered.Task.WaitAsync(Limit);
        await connection.DisposeAsync().AsTask().WaitAsync(Limit);
        var error = await Assert.ThrowsAsync<FlowDiagnosticException>(() => delivery.WaitAsync(Limit));
        Assert.Equal("MQTT_RECEIPT", error.Code); Assert.Equal(0, fake.Acknowledgements); Assert.False(disposedWithActiveReceiver);
        Assert.Equal(1, fake.Disposals); await lease.DisposeAsync();
    }

    private sealed class LifecycleContext(NodeDefinition definition) : INodeContext
    {
        public NodeDefinition Definition => definition;
        public ContextScopes Context { get; } = new(new ContextStore(), new ContextStore(), new ContextStore());
        public Microsoft.Extensions.Logging.ILogger Logger => NullLogger.Instance;
        public List<NodeStatus> Statuses { get; } = [];
        public ValueTask SendAsync(int port, FlowMessage message, CancellationToken ct = default) => ValueTask.CompletedTask;
        public void Status(string state, string? text = null) => Statuses.Add(new(Definition.Id, state, text));
    }
    private sealed class OtherConnection : ISharedConnection
    {
        public string Name => "broker";
        public int Disposals;
        public ValueTask ConnectAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisconnectAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() { Disposals++; return ValueTask.CompletedTask; }
    }
    private sealed class LifecycleTransport : IMqttTransport
    {
        private readonly object sync = new();
        private Func<MqttDelivery, CancellationToken, ValueTask>? received;
        private Action? disconnected;
        private int connected, activeConnects;
        public bool IsConnected => Volatile.Read(ref connected) != 0;
        public int Connects, Disconnects, Disposals, Publishes, Acknowledgements;
        public bool DisposedDuringConnect;
        public Func<CancellationToken, ValueTask>? Connecting, Disconnecting, Subscribing;
        public Func<ValueTask>? Disposing;
        public int ReceivedHandlers { get { lock (sync) return received?.GetInvocationList().Length ?? 0; } }
        public int DisconnectedHandlers { get { lock (sync) return disconnected?.GetInvocationList().Length ?? 0; } }
        public event Func<MqttDelivery, CancellationToken, ValueTask>? Received { add { lock (sync) received += value; } remove { lock (sync) received -= value; } }
        public event Action? Disconnected { add { lock (sync) disconnected += value; } remove { lock (sync) disconnected -= value; } }
        public async ValueTask ConnectAsync(MqttSettings settings, CancellationToken ct)
        {
            Interlocked.Increment(ref Connects); Interlocked.Increment(ref activeConnects);
            try { if (Connecting is not null) await Connecting(ct); ct.ThrowIfCancellationRequested(); Volatile.Write(ref connected, 1); }
            finally { Interlocked.Decrement(ref activeConnects); }
        }
        public async ValueTask DisconnectAsync(CancellationToken ct)
        {
            Interlocked.Increment(ref Disconnects); ct.ThrowIfCancellationRequested();
            if (Disconnecting is not null) await Disconnecting(ct);
            if (Interlocked.Exchange(ref connected, 0) != 0) { Action? handlers; lock (sync) handlers = disconnected; handlers?.Invoke(); }
        }
        public ValueTask SubscribeAsync(string filter, int qos, CancellationToken ct) => Subscribing?.Invoke(ct) ?? ValueTask.CompletedTask;
        public ValueTask UnsubscribeAsync(string filter, CancellationToken ct) => ValueTask.CompletedTask;
        public ValueTask PublishAsync(MqttPublication publication, CancellationToken ct) { ct.ThrowIfCancellationRequested(); Publishes++; return ValueTask.CompletedTask; }
        public async Task EmitAsync()
        {
            Func<MqttDelivery, CancellationToken, ValueTask>? handlers; lock (sync) handlers = received;
            if (handlers is null) return;
            var packet = new MqttDelivery(new("test/topic", ReadOnlyMemory<byte>.Empty, 1), false, ct => { ct.ThrowIfCancellationRequested(); Acknowledgements++; return ValueTask.CompletedTask; });
            foreach (Func<MqttDelivery, CancellationToken, ValueTask> handler in handlers.GetInvocationList()) await handler(packet, default);
        }
        public void LoseConnection() { Volatile.Write(ref connected, 0); Action? handlers; lock (sync) handlers = disconnected; handlers?.Invoke(); }
        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref Disposals); DisposedDuringConnect = Volatile.Read(ref activeConnects) != 0;
            if (Disposing is not null) await Disposing(); Volatile.Write(ref connected, 0);
        }
    }
}
