using System.Security.Cryptography.X509Certificates;
using System.Threading.Channels;
using FlowSharp.Core;
using MQTTnet;
using MQTTnet.Client;
using MQTTnet.Formatter;
using MQTTnet.Protocol;

namespace FlowSharp.Connectors.Mqtt;

/// <summary>A raw MQTTnet client. Session recovery belongs to the connection owner.</summary>
public sealed class MqttNetTransport : IMqttTransport
{
    private readonly IMqttClient _client = new MqttFactory().CreateMqttClient();
    private readonly List<X509Certificate2> _certificates = [];
    private readonly Channel<bool> _signals = Channel.CreateUnbounded<bool>(new() { SingleReader = true });
    private readonly Task _signalWorker;
    private MqttSettings? _settings;
    private int _disposed;

    public MqttNetTransport()
    {
        _client.ApplicationMessageReceivedAsync += ReceiveAsync;
        _client.DisconnectedAsync += _ => { _signals.Writer.TryWrite(false); return Task.CompletedTask; };
        _signalWorker = RunSignalsAsync();
    }

    public bool IsConnected => _client.IsConnected;
    public event Func<MqttDelivery, CancellationToken, ValueTask>? Received;
    public event Action? Disconnected;

    private FlowDiagnosticException Error(string operation) =>
        new(_settings?.Source ?? new SourceLocation("<mqtt>"), "MQTT_TRANSPORT", $"MQTT {operation} failed.");

    private async ValueTask ExecuteAsync(string operation, Func<Task> action, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        try { await action().ConfigureAwait(false); }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { throw; }
        catch { throw Error(operation); } // Deliberately no raw exception/inner exception: it can contain credentials.
    }

    public ValueTask ConnectAsync(MqttSettings settings, CancellationToken ct)
    {
        _settings = settings;
        return ExecuteAsync("connect", async () =>
        {
            if (_client.IsConnected) throw Error("connect");
            foreach (var certificate in _certificates) certificate.Dispose();
            _certificates.Clear();
            var protocol = settings.Protocol switch
            {
                "3.1.1" => MqttProtocolVersion.V311,
                "5" or "5.0" => MqttProtocolVersion.V500,
                _ => throw Error("protocol selection")
            };
            if (settings.TimeoutMs <= 0 || settings.KeepAliveSeconds < 0) throw Error("options validation");
            var builder = new MqttClientOptionsBuilder()
                .WithTcpServer(settings.Host, settings.Port)
                .WithClientId(settings.ClientId)
                .WithProtocolVersion(protocol)
                .WithCleanSession(settings.CleanSession)
                .WithKeepAlivePeriod(TimeSpan.FromSeconds(settings.KeepAliveSeconds))
                .WithTimeout(TimeSpan.FromMilliseconds(settings.TimeoutMs));
            if (protocol == MqttProtocolVersion.V500) builder.WithSessionExpiryInterval(settings.SessionExpirySeconds);
            if (settings.Username is not null) builder.WithCredentials(settings.Username, settings.Password);
            if (settings.Tls)
            {
                builder.WithTlsOptions(tls =>
                {
                    tls.UseTls().WithTargetHost(settings.Host);
                    if (settings.CaFile is not null)
                    {
                        var ca = X509CertificateLoader.LoadCertificateFromFile(settings.CaFile);
                        _certificates.Add(ca);
                        // Custom trust replaces only the trust root; hostname and all other TLS checks remain enabled.
                        tls.WithTrustChain(new X509Certificate2Collection(ca));
                    }
                    if (settings.ClientCertificateFile is not null)
                    {
                        var clientCertificate = X509CertificateLoader.LoadPkcs12FromFile(settings.ClientCertificateFile,
                            settings.ClientCertificatePassword, X509KeyStorageFlags.DefaultKeySet);
                        _certificates.Add(clientCertificate);
                        tls.WithClientCertificates([clientCertificate])
                            .WithCertificateSelectionHandler(_ => clientCertificate);
                    }
                });
            }
            else if (settings.CaFile is not null || settings.ClientCertificateFile is not null) throw Error("TLS configuration");
            if (settings.Will is { } will)
            {
                builder.WithWillTopic(will.Topic).WithWillPayload(will.Payload.ToArray())
                    .WithWillQualityOfServiceLevel(Qos(will.Qos)).WithWillRetain(will.Retain);
                if (protocol == MqttProtocolVersion.V500 && will.UserProperties is not null)
                    foreach (var property in will.UserProperties) builder.WithWillUserProperty(property.Name, property.Value);
            }
            var result = await _client.ConnectAsync(builder.Build(), ct).ConfigureAwait(false);
            if (result.ResultCode != MqttClientConnectResultCode.Success) throw Error("connect");
        }, ct);
    }

    private static MqttQualityOfServiceLevel Qos(int qos) => qos is >= 0 and <= 2
        ? (MqttQualityOfServiceLevel)qos : throw new ArgumentOutOfRangeException(nameof(qos));

    public ValueTask DisconnectAsync(CancellationToken ct) => ExecuteAsync("disconnect", async () =>
    {
        if (_client.IsConnected) await _client.DisconnectAsync(new MqttClientDisconnectOptions(), ct).ConfigureAwait(false);
    }, ct);

    public ValueTask SubscribeAsync(string filter, int qos, CancellationToken ct) => ExecuteAsync("subscribe", async () =>
    {
        var options = new MqttClientSubscribeOptionsBuilder().WithTopicFilter(filter, Qos(qos)).Build();
        var result = await _client.SubscribeAsync(options, ct).ConfigureAwait(false);
        if (result.Items.Count == 0 || result.Items.Any(i => (int)i.ResultCode >= 128)) throw Error("subscribe");
    }, ct);

    public ValueTask UnsubscribeAsync(string filter, CancellationToken ct) => ExecuteAsync("unsubscribe", async () =>
    {
        var result = await _client.UnsubscribeAsync(new MqttClientUnsubscribeOptionsBuilder().WithTopicFilter(filter).Build(), ct).ConfigureAwait(false);
        if (result.Items.Any(i => (int)i.ResultCode >= 128)) throw Error("unsubscribe");
    }, ct);

    public ValueTask PublishAsync(MqttPublication publication, CancellationToken ct) => ExecuteAsync("publish", async () =>
    {
        var builder = new MqttApplicationMessageBuilder().WithTopic(publication.Topic).WithPayload(publication.Payload.ToArray())
            .WithQualityOfServiceLevel(Qos(publication.Qos)).WithRetainFlag(publication.Retain);
        if (_client.Options.ProtocolVersion == MqttProtocolVersion.V500 && publication.UserProperties is not null)
            foreach (var property in publication.UserProperties) builder.WithUserProperty(property.Name, property.Value);
        var result = await _client.PublishAsync(builder.Build(), ct).ConfigureAwait(false);
        if ((int)result.ReasonCode >= 128) throw Error("publish");
    }, ct);

    private async Task ReceiveAsync(MqttApplicationMessageReceivedEventArgs args)
    {
        args.AutoAcknowledge = false;
        try
        {
            var message = args.ApplicationMessage;
            var payload = message.PayloadSegment.Count == 0 ? ReadOnlyMemory<byte>.Empty : message.PayloadSegment.ToArray();
            var publication = new MqttPublication(message.Topic, payload,
                (int)message.QualityOfServiceLevel, message.Retain,
                message.UserProperties?.Select(p => new MqttUserProperty(p.Name, p.Value)).ToArray());
            var delivery = new MqttDelivery(publication, message.Dup, ct => ExecuteAsync("acknowledge", () => args.AcknowledgeAsync(ct), ct));
            if (Received is { } handlers)
                foreach (Func<MqttDelivery, CancellationToken, ValueTask> handler in handlers.GetInvocationList())
                    await handler(delivery, CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            args.ProcessingFailed = true;
            // Disconnect outside MQTTnet's receive task to avoid waiting on that same task.
            _signals.Writer.TryWrite(true);
        }
    }

    private async Task RunSignalsAsync()
    {
        await foreach (var disconnect in _signals.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            if (disconnect)
            {
                try { if (_client.IsConnected) await _client.DisconnectAsync(new MqttClientDisconnectOptions(), CancellationToken.None).ConfigureAwait(false); }
                catch { /* Never propagate network details from background work. */ }
            }
            else if (Disconnected is { } handlers)
                foreach (Action handler in handlers.GetInvocationList())
                    try { handler(); } catch { /* Notification observers cannot fault MQTTnet or this worker. */ }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        try
        {
            if (_client.IsConnected)
                try { await _client.DisconnectAsync(new MqttClientDisconnectOptions(), CancellationToken.None).ConfigureAwait(false); } catch { }
            _signals.Writer.TryComplete();
            await _signalWorker.ConfigureAwait(false);
        }
        finally
        {
            _client.Dispose();
            foreach (var certificate in _certificates) certificate.Dispose();
            _certificates.Clear();
        }
    }
}
