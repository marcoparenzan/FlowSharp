using FlowSharp.Core;
using FlowSharp.Runtime;

namespace FlowSharp.Tests;

public sealed class ConnectionTests
{
    [Fact]
    public async Task ConcurrentAcquisitionsShareFactoryAndLastLeaseDisposesExactlyOnce()
    {
        var entered = RuntimeTestSupport.Signal();
        var release = RuntimeTestSupport.Signal();
        var fake = new FakeConnection("db") { OnConnect = async ct => { entered.TrySetResult(); await release.Task.WaitAsync(ct); } };
        var factories = 0;
        await using var manager = new ConnectionManager();
        ValueTask<ISharedConnection> Factory(CancellationToken _)
        { Interlocked.Increment(ref factories); return ValueTask.FromResult<ISharedConnection>(fake); }
        var first = manager.AcquireAsync("db", Factory).AsTask();
        await entered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        var rest = Enumerable.Range(0, 20).Select(_ => manager.AcquireAsync("db", Factory).AsTask()).ToArray();
        Assert.All(rest, task => Assert.False(task.IsCompleted));
        release.SetResult();
        var leases = await Task.WhenAll(rest.Prepend(first)).WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(1, factories);
        Assert.Equal(1, fake.Connects);
        Assert.All(leases, lease => Assert.Same(fake, lease.Connection));
        await Task.WhenAll(leases.Skip(1).Select(lease => lease.DisposeAsync().AsTask()));
        Assert.Equal(0, fake.Disposals);
        await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => leases[0].DisposeAsync().AsTask()));
        Assert.Equal(1, fake.Disconnects);
        Assert.Equal(1, fake.Disposals);
        await manager.DisposeAsync();
        Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task ReconnectUsesExponentialCappedJitterAndStatusEvents()
    {
        var delays = new List<TimeSpan>();
        var states = new List<string>();
        var fake = new FakeConnection("broker") { FailuresRemaining = 3 };
        await using var manager = new ConnectionManager(new()
        {
            MaxAttempts = 5, InitialDelay = TimeSpan.FromMilliseconds(100), MaxDelay = TimeSpan.FromMilliseconds(300), JitterFraction = 0.2
        }, (delay, ct) => { ct.ThrowIfCancellationRequested(); delays.Add(delay); return Task.CompletedTask; }, () => 1);
        manager.StatusChanged += status => states.Add(status.State);
        manager.StatusChanged += _ => throw new InvalidOperationException("bad observer");
        await using var lease = await manager.AcquireAsync("broker", _ => ValueTask.FromResult<ISharedConnection>(fake));
        Assert.Equal([120d, 240d, 300d], delays.Select(d => d.TotalMilliseconds));
        Assert.Equal(4, fake.Connects);
        Assert.Equal(3, states.Count(s => s == "reconnecting"));
        Assert.Equal("connected", states[^1]);
        fake.FailuresRemaining = 1;
        await manager.ReconnectAsync("broker");
        Assert.Equal(6, fake.Connects);
        Assert.Equal(1, fake.Disconnects);
        Assert.Equal("connected", states[^1]);
    }

    [Fact]
    public async Task ExhaustedAcquisitionDisposesFailureAndNextAcquisitionRecovers()
    {
        var bad = new FakeConnection("x") { FailuresRemaining = 10 };
        var good = new FakeConnection("x");
        await using var manager = new ConnectionManager(new() { MaxAttempts = 2 }, (_, _) => Task.CompletedTask);
        await Assert.ThrowsAsync<IOException>(async () => await manager.AcquireAsync("x", _ => ValueTask.FromResult<ISharedConnection>(bad)));
        Assert.Equal(2, bad.Connects);
        Assert.Equal(1, bad.Disposals);
        await using var lease = await manager.AcquireAsync("x", _ => ValueTask.FromResult<ISharedConnection>(good));
        Assert.Same(good, lease.Connection);
    }

    [Fact]
    public async Task DisposalCancelsRetryDelayAndConcurrentDisposalIsSafe()
    {
        var delayEntered = RuntimeTestSupport.Signal();
        var never = RuntimeTestSupport.Signal();
        var fake = new FakeConnection("x") { FailuresRemaining = 10 };
        await using var manager = new ConnectionManager(delay: async (_, ct) =>
        { delayEntered.TrySetResult(); await never.Task.WaitAsync(ct); });
        var acquire = manager.AcquireAsync("x", _ => ValueTask.FromResult<ISharedConnection>(fake)).AsTask();
        await delayEntered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        var disposals = Enumerable.Range(0, 10).Select(_ => manager.DisposeAsync().AsTask()).ToArray();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => acquire);
        await Task.WhenAll(disposals).WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(1, fake.Disposals);
        Assert.Equal(1, fake.Connects);
    }

    [Fact]
    public async Task ManagerAndLeaseDisposalRaceDisposesAllConnectionsOnce()
    {
        await using var manager = new ConnectionManager();
        var a = new FakeConnection("a");
        var b = new FakeConnection("b");
        var leaseA = await manager.AcquireAsync("a", _ => ValueTask.FromResult<ISharedConnection>(a));
        var leaseB = await manager.AcquireAsync("b", _ => ValueTask.FromResult<ISharedConnection>(b));
        await Task.WhenAll(manager.DisposeAsync().AsTask(), leaseA.DisposeAsync().AsTask(), leaseB.DisposeAsync().AsTask()).WaitAsync(RuntimeTestSupport.Timeout);
        Assert.Equal(1, a.Disposals);
        Assert.Equal(1, b.Disposals);
        Assert.Equal(1, a.Disconnects);
        Assert.Equal(1, b.Disconnects);
    }

    [Fact]
    public async Task CancelledWaiterDoesNotAcquireReference()
    {
        var entered = RuntimeTestSupport.Signal();
        var release = RuntimeTestSupport.Signal();
        var fake = new FakeConnection("x") { OnConnect = async ct => { entered.TrySetResult(); await release.Task.WaitAsync(ct); } };
        await using var manager = new ConnectionManager();
        var first = manager.AcquireAsync("x", _ => ValueTask.FromResult<ISharedConnection>(fake)).AsTask();
        await entered.Task.WaitAsync(RuntimeTestSupport.Timeout);
        using var cancel = new CancellationTokenSource();
        var waiter = manager.AcquireAsync("x", _ => throw new InvalidOperationException("factory must not be used"), cancel.Token).AsTask();
        Assert.False(waiter.IsCompleted);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter);
        release.SetResult();
        var lease = await first.WaitAsync(RuntimeTestSupport.Timeout);
        await lease.DisposeAsync();
        Assert.Equal(1, fake.Disposals);
    }

    [Fact]
    public async Task MismatchedConnectionNameRejectedAndDisposed()
    {
        await using var manager = new ConnectionManager();
        var fake = new FakeConnection("wrong");
        await Assert.ThrowsAsync<ArgumentException>(async () => await manager.AcquireAsync("expected", _ => ValueTask.FromResult<ISharedConnection>(fake)));
        Assert.Equal(0, fake.Connects);
        Assert.Equal(1, fake.Disposals);
    }

    private sealed class FakeConnection(string name) : ISharedConnection
    {
        public string Name => name;
        public int Connects;
        public int Disconnects;
        public int Disposals;
        public int FailuresRemaining;
        public Func<CancellationToken, Task>? OnConnect { get; init; }
        public async ValueTask ConnectAsync(CancellationToken ct = default)
        {
            Interlocked.Increment(ref Connects);
            if (OnConnect is not null) await OnConnect(ct);
            if (FailuresRemaining-- > 0) throw new IOException("fake offline");
        }
        public ValueTask DisconnectAsync(CancellationToken ct = default) { Interlocked.Increment(ref Disconnects); return ValueTask.CompletedTask; }
        public ValueTask DisposeAsync() { Interlocked.Increment(ref Disposals); return ValueTask.CompletedTask; }
    }
}
