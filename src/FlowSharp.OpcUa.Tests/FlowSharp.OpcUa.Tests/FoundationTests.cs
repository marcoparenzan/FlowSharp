using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Channels;
using FlowSharp.Connectors.OpcUa;
using FlowSharp.Runtime;
using Opc.Ua;

namespace FlowSharp.OpcUa.Tests;

public sealed class FoundationTests
{
    [Theory]
    [InlineData("None","anonymous")]
    [InlineData("Basic256Sha256","anonymous")]
    [InlineData("Basic256Sha256","user")]
    [InlineData("Basic256Sha256","certificate")]
    public async Task Real_server_operations_types_and_identities(string policy,string identity)
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(40));var ct=deadline.Token;
        await using var server=new TestServer();await server.StartAsync();await server.TrustAsync();
        string? file=null;
        if(identity=="certificate")
        {
            using var rsa=RSA.Create(2048);
            var request=new CertificateRequest("CN=FlowSharp test user",rsa,HashAlgorithmName.SHA256,RSASignaturePadding.Pkcs1);
            using var cert=request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1),DateTimeOffset.UtcNow.AddDays(2));
            file=Path.Combine(server.ClientPki,"user.pfx");await File.WriteAllBytesAsync(file,cert.Export(X509ContentType.Pfx,"test-password"),ct);server.AllowedUserCertificate=cert.Thumbprint;
        }
        await using var transport=new FoundationTransport();await transport.ConnectAsync(server.Settings(policy,identity,file,"test-password"),ct);
        Assert.Equal(25d,(await transport.ReadAsync(server.Id("Double"),ct)).Value);
        (string Name,object Value)[] writes=[("Double",77d),("Int32",123),("String","changed"),("DateTime",new DateTime(2026,5,6,7,8,9,DateTimeKind.Utc)),("ByteString",new byte[]{255,0,2}),("Array",new[]{9,8,7})];
        foreach(var (name,value) in writes)
        {
            Assert.True(StatusCode.IsGood(await transport.WriteAsync(server.Id(name),value,ct)));
            var data=await transport.ReadAsync(server.Id(name),ct);
            Assert.Equal(OpcUaCodec.Json(value)?.ToJsonString(),OpcUaCodec.Json(data.Value)?.ToJsonString());
            if(value is byte[] bytes)
            {
                var message=OpcUaCodec.Message(server.Id(name),data);
                Assert.Equal(bytes,Assert.IsType<FlowSharp.Core.BinaryPayload>(message.Payload).Value.ToArray());
                Assert.Equal("Good",message.Properties["opcua.quality"]!.GetValue<string>());
            }
        }
        var uncertain=await transport.ReadAsync(server.Id("Uncertain"),ct);Assert.True(StatusCode.IsUncertain(uncertain.StatusCode));
        Assert.True(StatusCode.IsBad((await transport.ReadAsync("ns=2;s=missing",ct)).StatusCode));
        var browse=await transport.BrowseAsync(server.Id("Fixture"),ct);Assert.Contains(browse,n=>n?["nodeId"]?.GetValue<string>()==server.Id("Double"));
        var call=await transport.CallAsync(server.Id("Fixture"),server.Id("Add"),[3,4],ct);
        Assert.Equal(StatusCodes.Good,call["statusCode"]!.GetValue<uint>());Assert.Equal(7,call["outputArguments"]![0]!.GetValue<int>());
        var updates=Channel.CreateUnbounded<DataValue>();
        await using var subscription=await transport.SubscribeAsync(server.Id("Double"),50,(v,t)=>updates.Writer.WriteAsync(v,t),ct,samplingIntervalMs:20,queueSize:8,discardOldest:false);
        await updates.Reader.ReadAsync(ct);
        Assert.True(StatusCode.IsGood(await transport.WriteAsync(server.Id("Double"),88d,ct)));
        while((double)(await updates.Reader.ReadAsync(ct)).Value!=88d) { }
    }
    [Fact]
    public async Task Untrusted_server_rejected_by_default_and_recorded_only_in_temp_pki()
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await using var server=new TestServer();await server.StartAsync();
        await using var transport=new FoundationTransport();
        await Assert.ThrowsAnyAsync<Exception>(()=>transport.ConnectAsync(server.Settings("Basic256Sha256"),deadline.Token));
        Assert.NotEmpty(Directory.GetFiles(Path.Combine(server.ClientPki,"rejected"),"*",SearchOption.AllDirectories));
    }
    [Fact]
    public async Task Automatic_keepalive_recovery_restores_monitored_items_after_server_restart()
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(60));var ct=deadline.Token;
        await using var server=new TestServer();await server.StartAsync();await server.TrustAsync();
        await using var manager=new ConnectionManager(new() {MaxAttempts=3,InitialDelay=TimeSpan.FromMilliseconds(100),MaxDelay=TimeSpan.FromSeconds(1)});
        var statuses=Channel.CreateUnbounded<string>();manager.StatusChanged+=s=>statuses.Writer.TryWrite(s.State);
        await using var lease=await manager.AcquireAsync("ua",_=>ValueTask.FromResult<FlowSharp.Core.ISharedConnection>(new OpcUaConnection(server.Settings(),new FoundationTransport(),manager)),ct);
        var connection=(OpcUaConnection)lease.Connection;
        var updates=Channel.CreateUnbounded<DataValue>();
        await using var subscription=await connection.SubscribeAsync(server.Id("Double"),50,(v,t)=>updates.Writer.WriteAsync(v,t),ct);
        await updates.Reader.ReadAsync(ct);while(statuses.Reader.TryRead(out _)){ }
        await server.StopAsync();await Task.Delay(2000,ct);await server.StartAsync();
        var disconnected=false;
        while(true)
        {
            var state=await statuses.Reader.ReadAsync(ct);if(state=="disconnected")disconnected=true;
            if(disconnected && state=="connected")break;
        }
        Assert.True(disconnected);
        Assert.True(StatusCode.IsGood(await connection.Transport.WriteAsync(server.Id("Double"),99d,ct)));
        while((double)(await updates.Reader.ReadAsync(ct)).Value!=99d){ }
    }
    [Fact]
    public async Task Server_stop_during_inflight_write_fails_and_restart_does_not_replay()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = deadline.Token;
        await using var server = new TestServer();
        await server.StartAsync();
        await using var manager = new ConnectionManager(new() { InitialDelay=TimeSpan.FromMilliseconds(100), MaxDelay=TimeSpan.FromSeconds(1) });
        await using var lease = await manager.AcquireAsync("ua", _ => ValueTask.FromResult<FlowSharp.Core.ISharedConnection>(new OpcUaConnection(server.Settings(),new FoundationTransport(),manager)),ct);
        var connection = (OpcUaConnection)lease.Connection;
        var oldNodes = server.Server.Nodes;
        var write = connection.Transport.WriteAsync(server.Id("SlowWrite"),77d,ct);
        await oldNodes.WriteEntered.Task.WaitAsync(ct);
        Assert.False(write.IsCompleted);
        var stopping = Task.Run(server.StopAsync,ct);
        try { await Assert.ThrowsAnyAsync<Exception>(() => write.WaitAsync(ct)); }
        finally { oldNodes.ReleaseWrite.TrySetResult(); }
        await stopping.WaitAsync(ct);
        Assert.Equal(1,oldNodes.Writes);
        await server.StartAsync();
        await manager.ReconnectAsync("ua",ct);
        await Task.Delay(300,ct);
        Assert.Equal(0,server.Server.Nodes.Writes);
        Assert.NotEqual(77d,(await connection.Transport.ReadAsync(server.Id("SlowWrite"),ct)).Value);
    }

    [Fact]
    public async Task Real_in_flight_write_timeout_is_not_silently_replayed()
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(30));var ct=deadline.Token;
        await using var server=new TestServer();await server.StartAsync();
        await using var manager=new ConnectionManager();
        await using var lease=await manager.AcquireAsync("ua",_=>ValueTask.FromResult<FlowSharp.Core.ISharedConnection>(new OpcUaConnection(server.Settings(),new FoundationTransport(),manager)),ct);
        var connection=(OpcUaConnection)lease.Connection;
        var write=connection.Transport.WriteAsync(server.Id("SlowWrite"),77d,ct);
        await server.Server.Nodes.WriteEntered.Task.WaitAsync(ct);
        try {await Assert.ThrowsAnyAsync<Exception>(()=>write);}
        finally {server.Server.Nodes.ReleaseWrite.TrySetResult();}
        await manager.ReconnectAsync("ua",ct);
        Assert.Equal(1,server.Server.Nodes.Writes);
        // Outcome may be applied even though the client saw a timeout. This is NOT server-stop in flight.
        Assert.Equal(77d,(await connection.Transport.ReadAsync(server.Id("SlowWrite"),ct)).Value);
    }
}
