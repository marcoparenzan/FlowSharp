using FlowSharp.Core;

namespace FlowSharp.Connectors.Mqtt;

public sealed record MqttUserProperty(string Name, string Value);
public sealed record MqttPublication(string Topic, ReadOnlyMemory<byte> Payload, int Qos = 0, bool Retain = false, IReadOnlyList<MqttUserProperty>? UserProperties = null);
/// <summary>An inbound packet is acknowledged only after every matching source mailbox accepts it.</summary>
public sealed record MqttDelivery(MqttPublication Publication, bool Duplicate, Func<CancellationToken,ValueTask> Acknowledge);

/// <summary>Testable transport boundary. Received handlers must be awaited; disconnect callbacks do no I/O.</summary>
public interface IMqttTransport : IAsyncDisposable
{
    bool IsConnected { get; }
    event Func<MqttDelivery,CancellationToken,ValueTask>? Received;
    event Action? Disconnected;
    ValueTask ConnectAsync(MqttSettings settings,CancellationToken ct);
    ValueTask DisconnectAsync(CancellationToken ct);
    ValueTask SubscribeAsync(string filter,int qos,CancellationToken ct);
    ValueTask UnsubscribeAsync(string filter,CancellationToken ct);
    ValueTask PublishAsync(MqttPublication publication,CancellationToken ct);
}

/// <summary>Never print this object or its credential properties. Only referenced YAML credentials are allowed by the loader.</summary>
public sealed class MqttSettings
{
    public required string Name { get; init; }
    public required string Host { get; init; }
    public int Port { get; init; } = 1883;
    public string Protocol { get; init; } = "3.1.1";
    public string ClientId { get; init; } = "flowsharp-" + Guid.NewGuid().ToString("N");
    public string? Username { get; init; }
    public string? Password { get; init; }
    public bool CleanSession { get; init; } = true;
    public uint SessionExpirySeconds { get; init; }
    public int KeepAliveSeconds { get; init; } = 15;
    public int TimeoutMs { get; init; } = 5000;
    public bool Tls { get; init; }
    public string? CaFile { get; init; }
    public string? ClientCertificateFile { get; init; }
    public string? ClientCertificatePassword { get; init; }
    public MqttPublication? Will { get; init; }
    public SourceLocation Source { get; init; } = new("<mqtt>");
}
