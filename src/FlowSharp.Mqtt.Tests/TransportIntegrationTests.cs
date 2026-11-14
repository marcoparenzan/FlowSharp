using System.Net;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Channels;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using MQTTnet;
using MQTTnet.Packets;
using MQTTnet.Protocol;
using MQTTnet.Server;
using MqttUserProperty = FlowSharp.Connectors.Mqtt.MqttUserProperty;

namespace FlowSharp.Mqtt.Tests;

public sealed class TransportIntegrationTests
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(15);
    private static TaskCompletionSource<T> Signal<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static MqttSettings Settings(int port, string protocol, string? id = null) => new()
    {
        Name = "integration", Host = "127.0.0.1", Port = port, Protocol = protocol,
        ClientId = id ?? Guid.NewGuid().ToString("N"), TimeoutMs = 3000, KeepAliveSeconds = 7
    };
    private static async Task<MqttDelivery> ReadAsync(Channel<MqttDelivery> channel) =>
        await channel.Reader.ReadAsync().AsTask().WaitAsync(Deadline);
    private static Channel<MqttDelivery> Inbox(MqttNetTransport transport, bool acknowledge = true)
    {
        var inbox = Channel.CreateUnbounded<MqttDelivery>();
        transport.Received += async (delivery, ct) =>
        {
            if (acknowledge) await delivery.Acknowledge(ct);
            await inbox.Writer.WriteAsync(delivery, ct);
        };
        return inbox;
    }

    [Theory]
    [InlineData("3.1.1", 0, 0)] [InlineData("3.1.1", 1, 0)] [InlineData("3.1.1", 2, 0)]
    [InlineData("5", 0, 0)] [InlineData("5", 1, 0)] [InlineData("5", 2, 0)]
    [InlineData("3.1.1", 0, 1048576)] [InlineData("3.1.1", 1, 1048576)] [InlineData("3.1.1", 2, 1048576)]
    [InlineData("5", 0, 1048576)] [InlineData("5", 1, 1048576)] [InlineData("5", 2, 1048576)]
    public async Task Real_wire_roundtrip_all_qos_and_payload_sizes(string protocol, int qos, int size)
    {
        await using var broker = await Broker.StartAsync();
        await using var receiver = new MqttNetTransport();
        await using var publisher = new MqttNetTransport();
        var inbox = Inbox(receiver);
        await receiver.ConnectAsync(Settings(broker.Port, protocol), default);
        await publisher.ConnectAsync(Settings(broker.Port, protocol), default);
        await receiver.SubscribeAsync("flowers/+/data", qos, default);
        var payload = new byte[size];
        for (var i = 0; i < payload.Length; i++) payload[i] = (byte)(i % 251);
        await publisher.PublishAsync(new("flowers/rose/data", payload, qos), default);
        var received = await ReadAsync(inbox);
        Assert.Equal("flowers/rose/data", received.Publication.Topic);
        Assert.Equal(qos, received.Publication.Qos);
        Assert.Equal(payload, received.Publication.Payload.ToArray());
        Assert.False(received.Duplicate);
        await receiver.UnsubscribeAsync("flowers/+/data", default);
        await receiver.DisconnectAsync(default);
        Assert.False(receiver.IsConnected);
    }

    [Theory]
    [InlineData("3.1.1")] [InlineData("5")]
    public async Task Retained_wildcard_and_v5_duplicate_properties(string protocol)
    {
        await using var broker = await Broker.StartAsync();
        await using var publisher = new MqttNetTransport();
        await publisher.ConnectAsync(Settings(broker.Port, protocol), default);
        MqttUserProperty[] properties = [new("label", "one"), new("label", "two"), new("label", "one"), new("unicode", "🌷")];
        await publisher.PublishAsync(new("retained/rose", new byte[] { 1, 2, 3 }, 1, true, properties), default);
        await using var receiver = new MqttNetTransport();
        var inbox = Inbox(receiver);
        await receiver.ConnectAsync(Settings(broker.Port, protocol), default);
        await receiver.SubscribeAsync("retained/#", 2, default);
        var delivery = await ReadAsync(inbox);
        Assert.True(delivery.Publication.Retain);
        Assert.Equal(1, delivery.Publication.Qos);
        if (protocol == "5") Assert.Equal(properties, delivery.Publication.UserProperties);
        else Assert.True(delivery.Publication.UserProperties is null or { Count: 0 });
        await receiver.UnsubscribeAsync("retained/#", default);
        await publisher.PublishAsync(new("retained/rose", new byte[] { 4 }, 1), default);
        await Task.Delay(150);
        Assert.False(inbox.Reader.TryRead(out _));
    }

    [Theory]
    [InlineData("3.1.1", 1)] [InlineData("3.1.1", 2)] [InlineData("5", 1)] [InlineData("5", 2)]
    public async Task Subscribers_are_awaited_and_ack_is_only_manual_even_after_callback(string protocol, int qos)
    {
        await using var broker = await Broker.StartAsync();
        await using var receiver = new MqttNetTransport();
        await using var publisher = new MqttNetTransport();
        var id = Guid.NewGuid().ToString("N");
        var entered = Signal<MqttDelivery>();
        var release = Signal<bool>();
        var nextHandler = Signal<bool>();
        var acknowledged = Signal<bool>();
        broker.Server.InterceptingInboundPacketAsync += args =>
        {
            if (args.ClientId == id && args.Packet is MqttPubAckPacket or MqttPubRecPacket) acknowledged.TrySetResult(true);
            return Task.CompletedTask;
        };
        receiver.Received += async (delivery, _) => { entered.TrySetResult(delivery); await release.Task; };
        receiver.Received += (_, _) => { nextHandler.TrySetResult(true); return ValueTask.CompletedTask; };
        await receiver.ConnectAsync(Settings(broker.Port, protocol, id), default);
        await publisher.ConnectAsync(Settings(broker.Port, protocol), default);
        await receiver.SubscribeAsync("manual", qos, default);
        try
        {
            await publisher.PublishAsync(new("manual", new byte[] { 42 }, qos), default);
            var delivery = await entered.Task.WaitAsync(Deadline);
            await Task.Delay(150);
            Assert.False(nextHandler.Task.IsCompleted);
            Assert.False(acknowledged.Task.IsCompleted);
            release.TrySetResult(true);
            await nextHandler.Task.WaitAsync(Deadline);
            await Task.Delay(150);
            Assert.False(acknowledged.Task.IsCompleted);
            await delivery.Acknowledge(default);
            await acknowledged.Task.WaitAsync(Deadline);
        }
        finally { release.TrySetResult(true); }
    }

    [Theory]
    [InlineData("3.1.1")] [InlineData("5")]
    public async Task Failed_subscriber_no_ack_disconnects_and_observer_exceptions_are_isolated(string protocol)
    {
        await using var broker = await Broker.StartAsync();
        await using var receiver = new MqttNetTransport();
        await using var publisher = new MqttNetTransport();
        var id = Guid.NewGuid().ToString("N");
        var disconnected = Signal<bool>();
        var ackCount = 0;
        broker.Server.InterceptingInboundPacketAsync += args =>
        {
            if (args.ClientId == id && args.Packet is MqttPubAckPacket) Interlocked.Increment(ref ackCount);
            return Task.CompletedTask;
        };
        receiver.Received += (_, _) => throw new InvalidOperationException("private password must not escape");
        receiver.Disconnected += () => throw new InvalidOperationException("private callback detail");
        receiver.Disconnected += () => disconnected.TrySetResult(true);
        await receiver.ConnectAsync(Settings(broker.Port, protocol, id), default);
        await receiver.SubscribeAsync("failure", 1, default);
        await publisher.ConnectAsync(Settings(broker.Port, protocol), default);
        await publisher.PublishAsync(new("failure", new byte[] { 1 }, 1), default);
        await disconnected.Task.WaitAsync(Deadline);
        Assert.False(receiver.IsConnected);
        Assert.Equal(0, Volatile.Read(ref ackCount));
        await Task.Delay(150);
        Assert.False(receiver.IsConnected); // the raw adapter never reconnects
    }

    [Theory]
    [InlineData("3.1.1", true)] [InlineData("3.1.1", false)]
    [InlineData("5", true)] [InlineData("5", false)]
    public async Task Connect_options_observed_on_wire(string protocol, bool clean)
    {
        await using var broker = await Broker.StartAsync();
        var seen = Signal<(bool? Clean, ushort? KeepAlive, uint Expiry, string User, bool PasswordMatches)>();
        broker.Server.ValidatingConnectionAsync += args =>
        {
            seen.TrySetResult((args.CleanSession, args.KeepAlivePeriod, args.SessionExpiryInterval, args.UserName, args.Password == "test-only"));
            return Task.CompletedTask;
        };
        await using var transport = new MqttNetTransport();
        await transport.ConnectAsync(new()
        {
            Name = "options", Host = "127.0.0.1", Port = broker.Port, Protocol = protocol,
            CleanSession = clean, SessionExpirySeconds = 123, KeepAliveSeconds = 11, TimeoutMs = 2500,
            Username = "test-user", Password = "test-only"
        }, default);
        var actual = await seen.Task.WaitAsync(Deadline);
        Assert.Equal(clean, actual.Clean);
        Assert.Equal((ushort)11, actual.KeepAlive);
        Assert.Equal(protocol == "5" ? 123u : 0u, actual.Expiry);
        Assert.Equal("test-user", actual.User);
        Assert.True(actual.PasswordMatches);
    }

    [Fact]
    public async Task Rejected_connect_subscribe_and_publish_have_sanitized_diagnostics()
    {
        await using var broker = await Broker.StartAsync();
        broker.Server.ValidatingConnectionAsync += args =>
        {
            if (args.UserName == "reject") { args.ReasonCode = MqttConnectReasonCode.NotAuthorized; args.ReasonString = "private-token"; }
            return Task.CompletedTask;
        };
        broker.Server.InterceptingSubscriptionAsync += args =>
        {
            args.Response.ReasonCode = MqttSubscribeReasonCode.NotAuthorized;
            args.ReasonString = "private-token";
            return Task.CompletedTask;
        };
        broker.Server.InterceptingPublishAsync += args =>
        {
            args.ProcessPublish = false;
            args.Response.ReasonCode = MqttPubAckReasonCode.NotAuthorized;
            args.Response.ReasonString = "private-token";
            return Task.CompletedTask;
        };
        await using var rejected = new MqttNetTransport();
        var connect = await Assert.ThrowsAsync<FlowDiagnosticException>(() => rejected.ConnectAsync(new()
        {
            Name = "reject", Host = "127.0.0.1", Port = broker.Port, Protocol = "5", Username = "reject", Password = "private-token"
        }, default).AsTask());
        AssertSanitized(connect);
        await using var transport = new MqttNetTransport();
        await transport.ConnectAsync(Settings(broker.Port, "5"), default);
        AssertSanitized(await Assert.ThrowsAsync<FlowDiagnosticException>(() => transport.SubscribeAsync("denied", 1, default).AsTask()));
        AssertSanitized(await Assert.ThrowsAsync<FlowDiagnosticException>(() => transport.PublishAsync(new("denied", ReadOnlyMemory<byte>.Empty, 1), default).AsTask()));
    }

    private static void AssertSanitized(FlowDiagnosticException error)
    {
        Assert.Equal("MQTT_TRANSPORT", error.Code);
        Assert.Null(error.InnerException);
        Assert.DoesNotContain("private-token", error.ToString());
    }

    [Theory]
    [InlineData("3.1.1")] [InlineData("5")]
    public async Task Lwt_from_actual_adapter_after_abrupt_socket_loss(string protocol)
    {
        await using var broker = await Broker.StartAsync();
        await using var observer = new MqttNetTransport();
        var inbox = Inbox(observer);
        await observer.ConnectAsync(Settings(broker.Port, protocol), default);
        await observer.SubscribeAsync("will/#", 2, default);
        await using var proxy = new AbruptProxy(broker.Port);
        await using var transport = new MqttNetTransport();
        MqttUserProperty[] properties = [new("cause", "offline"), new("cause", "socket")];
        await transport.ConnectAsync(new()
        {
            Name = "will", Host = "127.0.0.1", Port = proxy.Port, Protocol = protocol,
            Will = new("will/flower", new byte[] { 9, 8 }, 1, true, properties)
        }, default);
        await proxy.BreakAsync();
        var will = await ReadAsync(inbox);
        Assert.Equal("will/flower", will.Publication.Topic);
        Assert.Equal(new byte[] { 9, 8 }, will.Publication.Payload.ToArray());
        Assert.Equal(1, will.Publication.Qos);
        if (protocol == "5") Assert.Equal(properties, will.Publication.UserProperties);
        await using var late = new MqttNetTransport();
        var lateInbox = Inbox(late);
        await late.ConnectAsync(Settings(broker.Port, protocol), default);
        await late.SubscribeAsync("will/#", 1, default);
        Assert.True((await ReadAsync(lateInbox)).Publication.Retain);
    }

    [Theory]
    [InlineData("3.1.1")] [InlineData("5")]
    public async Task Tls_custom_ca_pfx_client_and_missing_client_rejection(string protocol)
    {
        using var certificates = new TestCertificates();
        await using var broker = await Broker.StartAsync(certificates);
        await using var transport = new MqttNetTransport();
        var inbox = Inbox(transport);
        await transport.ConnectAsync(certificates.Settings(broker.Port, protocol, true), default);
        Assert.True(transport.IsConnected);
        await transport.SubscribeAsync("secure", 1, default);
        await transport.PublishAsync(new("secure", new byte[] { 7 }, 1), default);
        Assert.Equal(new byte[] { 7 }, (await ReadAsync(inbox)).Publication.Payload.ToArray());
        await using var noCertificate = new MqttNetTransport();
        AssertSanitized(await Assert.ThrowsAsync<FlowDiagnosticException>(() => noCertificate.ConnectAsync(certificates.Settings(broker.Port, protocol, false), default).AsTask()));
    }

    [Fact]
    public async Task Tls_rejects_untrusted_root_and_hostname_mismatch()
    {
        using var certificates = new TestCertificates();
        await using var broker = await Broker.StartAsync(certificates, requireClient: false);
        await using var noCa = new MqttNetTransport();
        AssertSanitized(await Assert.ThrowsAsync<FlowDiagnosticException>(() => noCa.ConnectAsync(new()
        {
            Name = "untrusted", Host = "localhost", Port = broker.Port, Tls = true, Protocol = "5", TimeoutMs = 2000
        }, default).AsTask()));
        await using var wrongName = new MqttNetTransport();
        AssertSanitized(await Assert.ThrowsAsync<FlowDiagnosticException>(() => wrongName.ConnectAsync(new()
        {
            Name = "wrong-name", Host = "127.0.0.1", Port = broker.Port, Tls = true, Protocol = "5", TimeoutMs = 2000, CaFile = certificates.CaPath
        }, default).AsTask()));
    }

    private sealed class Broker(MqttServer server, int port) : IAsyncDisposable
    {
        public MqttServer Server { get; } = server;
        public int Port { get; } = port;
        public static async Task<Broker> StartAsync(TestCertificates? certificates = null, bool requireClient = true)
        {
            // MQTTnet does not expose the bound port when given 0; reserve an OS-assigned port briefly.
            // A collision in this short reservation gap is retried, never uses a fixed/external broker.
            for (var attempt = 0; ; attempt++)
            {
                var reservation = new TcpListener(IPAddress.Loopback, 0);
                reservation.Start();
                var port = ((IPEndPoint)reservation.LocalEndpoint).Port;
                reservation.Stop();
                var options = new MqttServerOptionsBuilder().WithPersistentSessions();
                if (certificates is null)
                    options.WithDefaultEndpoint().WithDefaultEndpointPort(port).WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
                        .WithDefaultEndpointBoundIPV6Address(IPAddress.IPv6Loopback);
                else
                {
                    options.WithoutDefaultEndpoint().WithEncryptedEndpoint().WithEncryptedEndpointPort(port)
                        .WithEncryptedEndpointBoundIPAddress(IPAddress.Loopback).WithEncryptedEndpointBoundIPV6Address(IPAddress.IPv6Loopback)
                        .WithEncryptionCertificate(certificates.Server).WithEncryptionSslProtocol(SslProtocols.Tls12);
                    if (requireClient) options.WithClientCertificate((_, certificate, _, _) =>
                    {
                        if (certificate is null) return false;
                        using var client = X509CertificateLoader.LoadCertificate(certificate.GetRawCertData());
                        using var chain = new X509Chain();
                        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                        chain.ChainPolicy.CustomTrustStore.Add(certificates.Ca);
                        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                        chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.2"));
                        return chain.Build(client);
                    });
                }
                var server = new MqttFactory().CreateMqttServer(options.Build());
                try { await server.StartAsync(); return new(server, port); }
                catch (SocketException) when (attempt < 4) { await server.StopAsync(new()); server.Dispose(); }
                catch { await server.StopAsync(new()); server.Dispose(); throw; }
            }
        }
        public async ValueTask DisposeAsync()
        {
            try { await Server.StopAsync(new MqttServerStopOptions()); }
            finally { Server.Dispose(); }
        }
    }

    private sealed class AbruptProxy : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _pump;
        private TcpClient? _incoming;
        private TcpClient? _outgoing;
        public int Port { get; }
        public AbruptProxy(int brokerPort)
        {
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _pump = PumpAsync(brokerPort);
        }
        private async Task PumpAsync(int brokerPort)
        {
            Task[] copies = [];
            try
            {
                _incoming = await _listener.AcceptTcpClientAsync(_stop.Token);
                _outgoing = new TcpClient();
                await _outgoing.ConnectAsync(IPAddress.Loopback, brokerPort, _stop.Token);
                copies = [_incoming.GetStream().CopyToAsync(_outgoing.GetStream(), _stop.Token),
                    _outgoing.GetStream().CopyToAsync(_incoming.GetStream(), _stop.Token)];
                await Task.WhenAll(copies);
            }
            catch (Exception ex) when (ex is OperationCanceledException or IOException or SocketException or ObjectDisposedException) { }
            finally
            {
                _incoming?.Dispose(); _outgoing?.Dispose();
                // WhenAll observes both copy tasks, including socket faults on abrupt termination.
                try { await Task.WhenAll(copies); } catch { }
            }
        }
        public async Task BreakAsync()
        {
            await _stop.CancelAsync();
            _listener.Stop();
            _incoming?.Dispose(); _outgoing?.Dispose();
            await _pump.WaitAsync(Deadline);
        }
        public async ValueTask DisposeAsync() { await BreakAsync(); _stop.Dispose(); }
    }

    private sealed class TestCertificates : IDisposable
    {
        public X509Certificate2 Ca { get; }
        public X509Certificate2 Server { get; }
        private readonly X509Certificate2 _client;
        public string CaPath { get; }
        private readonly string _clientPath;
        public TestCertificates()
        {
            var directory = Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\mqtt-tests", Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(directory); // Intentionally keep all artifacts; never delete.
            using var caKey = RSA.Create(2048);
            var request = new CertificateRequest("CN=FlowSharp ephemeral test CA", caKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
            request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
            using var root = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddDays(2));
            Ca = X509CertificateLoader.LoadCertificate(root.Export(X509ContentType.Cert));
            Server = Issue(root, "localhost", "1.3.6.1.5.5.7.3.1", server: true);
            _client = Issue(root, "test-client", "1.3.6.1.5.5.7.3.2", server: false);
            CaPath = Path.Combine(directory, "ca.pem");
            _clientPath = Path.Combine(directory, "client.pfx");
            File.WriteAllText(CaPath, Ca.ExportCertificatePem());
            File.WriteAllBytes(_clientPath, _client.Export(X509ContentType.Pfx));
            File.WriteAllBytes(Path.Combine(directory, "server.pfx"), Server.Export(X509ContentType.Pfx));
        }
        private static X509Certificate2 Issue(X509Certificate2 root, string name, string eku, bool server)
        {
            using var key = RSA.Create(2048);
            var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
            request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
            request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(new OidCollection { new Oid(eku) }, true));
            if (server)
            {
                var names = new SubjectAlternativeNameBuilder(); names.AddDnsName("localhost");
                request.CertificateExtensions.Add(names.Build());
            }
            using var issued = request.Create(root, DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddDays(1), RandomNumberGenerator.GetBytes(16));
            using var withKey = issued.CopyWithPrivateKey(key);
            return X509CertificateLoader.LoadPkcs12(withKey.Export(X509ContentType.Pfx), null,
                X509KeyStorageFlags.Exportable);
        }
        public MqttSettings Settings(int port, string protocol, bool client) => new()
        {
            Name = "tls", Host = "localhost", Port = port, Protocol = protocol, Tls = true, TimeoutMs = 3000,
            CaFile = CaPath, ClientCertificateFile = client ? _clientPath : null
        };
        public void Dispose() { Ca.Dispose(); Server.Dispose(); _client.Dispose(); }
    }
}
