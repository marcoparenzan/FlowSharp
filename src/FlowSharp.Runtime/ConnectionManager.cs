using FlowSharp.Core;

namespace FlowSharp.Runtime;

public sealed record ReconnectOptions
{
    public int MaxAttempts { get; init; } = 5;
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(30);
    public double JitterFraction { get; init; } = 0.2;
}

/// <summary>Explicit named factories only. Acquisitions/reconnects/releases are serialized; no production connector is implied.</summary>
public sealed class ConnectionManager : IAsyncDisposable
{
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly CancellationTokenSource _stop = new();
    private readonly ReconnectOptions _options;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay;
    private readonly Func<double> _random;
    private bool _disposed;
    public event Action<NodeStatus>? StatusChanged;

    public ConnectionManager(ReconnectOptions? options = null,
        Func<TimeSpan, CancellationToken, Task>? delay = null, Func<double>? random = null)
    {
        _options = options ?? new();
        if (_options.MaxAttempts < 1 || _options.InitialDelay < TimeSpan.Zero || _options.MaxDelay < _options.InitialDelay
            || _options.JitterFraction is < 0 or > 1 || double.IsNaN(_options.JitterFraction))
            throw new ArgumentException("Invalid reconnect options.", nameof(options));
        _delay = delay ?? ((time, ct) => Task.Delay(time, ct));
        _random = random ?? Random.Shared.NextDouble;
    }

    /// <summary>The first successful acquisition owns the connection. Later acquisitions share it and ignore their factory.</summary>
    public async ValueTask<ConnectionLease> AcquireAsync(string name,
        Func<CancellationToken, ValueTask<ISharedConnection>> factory, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(factory);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _stop.Token);
        await _gate.WaitAsync(linked.Token);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_entries.TryGetValue(name, out var shared))
            {
                shared.References++;
                return new(this, name, shared.Connection);
            }
            var connection = await factory(linked.Token);
            try
            {
                if (connection.Name != name) throw new ArgumentException("Factory returned a differently named connection.");
                await ConnectWithRetryAsync(connection, linked.Token);
                _entries.Add(name, new(connection));
                return new(this, name, connection);
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }
        }
        finally { _gate.Release(); }
    }

    public async Task ReconnectAsync(string name, CancellationToken ct = default)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _stop.Token);
        await _gate.WaitAsync(linked.Token);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (!_entries.TryGetValue(name, out var entry)) throw new KeyNotFoundException("Connection is not acquired.");
            Publish(name, "disconnected");
            await entry.Connection.DisconnectAsync(linked.Token);
            await ConnectWithRetryAsync(entry.Connection, linked.Token);
        }
        finally { _gate.Release(); }
    }

    private async ValueTask ConnectWithRetryAsync(ISharedConnection connection, CancellationToken ct)
    {
        for (var attempt = 0; ; attempt++)
        {
            ct.ThrowIfCancellationRequested();
            Publish(connection.Name, "connecting");
            try
            {
                await connection.ConnectAsync(ct);
                ct.ThrowIfCancellationRequested();
                Publish(connection.Name, "connected");
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
            catch (Exception)
            {
                Publish(connection.Name, "error");
                if (attempt + 1 >= _options.MaxAttempts) throw;
                var exponential = Math.Min(_options.MaxDelay.TotalMilliseconds,
                    _options.InitialDelay.TotalMilliseconds * Math.Pow(2, attempt));
                var jitter = 1 + (Math.Clamp(_random(), 0, 1) * 2 - 1) * _options.JitterFraction;
                var milliseconds = Math.Min(_options.MaxDelay.TotalMilliseconds, exponential * jitter);
                Publish(connection.Name, "reconnecting");
                await _delay(TimeSpan.FromMilliseconds(milliseconds), ct);
            }
        }
    }

    private void Publish(string name, string state)
    {
        if (StatusChanged is not { } handlers) return;
        foreach (Action<NodeStatus> handler in handlers.GetInvocationList())
            try { handler(new(name, state)); } catch (Exception) { }
    }

    internal async ValueTask ReleaseAsync(string name, ISharedConnection connection)
    {
        await _gate.WaitAsync();
        try
        {
            if (!_entries.TryGetValue(name, out var entry) || !ReferenceEquals(connection, entry.Connection)) return;
            if (--entry.References != 0) return;
            _entries.Remove(name);
            try { await connection.DisconnectAsync(); }
            finally { await connection.DisposeAsync(); Publish(name, "disconnected"); }
        }
        finally { _gate.Release(); }
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        await _gate.WaitAsync();
        try
        {
            if (_disposed) return;
            _disposed = true;
            List<Exception> errors = [];
            foreach (var entry in _entries.Values)
            {
                try { await entry.Connection.DisconnectAsync(); } catch (Exception e) { errors.Add(e); }
                try { await entry.Connection.DisposeAsync(); } catch (Exception e) { errors.Add(e); }
                Publish(entry.Connection.Name, "disconnected");
            }
            _entries.Clear();
            if (errors.Count > 0) throw new AggregateException(errors);
        }
        finally { _gate.Release(); }
    }

    private sealed class Entry(ISharedConnection connection)
    {
        public ISharedConnection Connection { get; } = connection;
        public int References { get; set; } = 1;
    }
}

/// <summary>Each lease releases exactly once, including concurrent disposal.</summary>
public sealed class ConnectionLease : IAsyncDisposable
{
    private readonly ConnectionManager _manager;
    private readonly string _name;
    private readonly object _sync = new();
    private Task? _release;
    internal ConnectionLease(ConnectionManager manager, string name, ISharedConnection connection)
    { _manager = manager; _name = name; Connection = connection; }
    public ISharedConnection Connection { get; }
    public ValueTask DisposeAsync()
    {
        lock (_sync) return new(_release ??= _manager.ReleaseAsync(_name, Connection).AsTask());
    }
}
