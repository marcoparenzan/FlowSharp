using System.Text.Json.Nodes;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using FlowSharp.Flows;
using MQTTnet;

namespace FlowSharp.Mqtt.Tests;
public sealed class MqttConfigurationTests
{
    [Theory]
    [InlineData("password: plain-secret")]
    [InlineData("settings: {password: plain-secret}")]
    [InlineData("tls: {enabled: true, clientCertificatePassword: plain-secret}")]
    public async Task Literal_passwords_are_rejected_at_the_yaml_source_without_leaking_the_value(string credentials)
    {
        var root=Artifacts();var file=Path.Combine(root,"flow.yaml");
        await File.WriteAllTextAsync(file,"schema: 1\nconnections:\n  broker:\n    type: mqtt\n    host: localhost\n    "+credentials+"\n");
        var ex=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>new FlowLoader(root,root).LoadAsync(file));
        Assert.Equal("MQTT_SECRET",ex.Code);Assert.Equal(file,ex.Location.File);Assert.Equal(6,ex.Location.Line);Assert.DoesNotContain("plain-secret",ex.ToString());
    }
    [Fact]
    public async Task Credential_references_params_and_strict_missing_env_are_preserved()
    {
        var root=Artifacts();var file=Path.Combine(root,"flow.yaml");var name="MQTT_MISSING_"+Guid.NewGuid().ToString("N");
        await File.WriteAllTextAsync(file,"schema: 1\nparams: {credential: '${env:"+name+"}'}\nconnections: {broker: {type: mqtt, host: localhost, password: '${params.credential}'}}\n");
        var mock=await new FlowLoader(root,root,_=>"private-value").LoadAsync(file);Assert.Equal("private-value",mock.Connections["broker"].Settings["password"]!.GetValue<string>());
        var ex=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>new FlowLoader(root,root).LoadAsync(file));Assert.Equal("INTERPOLATION",ex.Code);Assert.DoesNotContain("private-value",ex.ToString());Assert.Null(Environment.GetEnvironmentVariable(name));
        Assert.DoesNotContain("private-value",FlowDisplay.CreateSafeView(mock).ToJsonString());
    }
    [Theory]
    [InlineData("{\"host\":\"localhost\",\"protocol\":\"bad\"}")]
    [InlineData("{\"host\":\"localhost\",\"port\":0}")]
    [InlineData("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"allowUntrustedCertificates\":true}}")]
    [InlineData("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"caFile\":\"../outside.cer\"}}")]
    [InlineData("{\"host\":\"localhost\",\"will\":{\"topic\":\"invalid/+\"}}")]
    public void Invalid_options_are_sanitized(string settings)
    {
        var ex=Assert.Throws<FlowDiagnosticException>(()=>MqttConfiguration.Parse(new("broker","mqtt",JsonNode.Parse(settings)!.AsObject(),new("flow.yaml",4)),Artifacts()));Assert.Equal("MQTT_CONFIG",ex.Code);Assert.Equal(4,ex.Location.Line);Assert.Null(ex.InnerException);
    }
    [Fact]
    public void Will_modes_metadata_and_wildcard_filter_semantics()
    {
        var settings=MqttConfiguration.Parse(new("broker","mqtt",new JsonObject {["host"]="localhost",["protocol"]="5",["cleanSession"]=false,["sessionExpirySeconds"]=60,
            ["will"]=new JsonObject {["topic"]="status/offline",["payload"]=new JsonObject {["online"]=false},["encode"]="json",["qos"]=2,["retain"]=true}},new("flow.yaml")),Artifacts());
        Assert.Equal(2,settings.Will!.Qos);Assert.True(settings.Will.Retain);Assert.Equal("{\"online\":false}",System.Text.Encoding.UTF8.GetString(settings.Will.Payload.Span));Assert.False(settings.CleanSession);
        var message=MqttPayloadCodec.Message(new(new("a/topic",ReadOnlyMemory<byte>.Empty,2,true,[new("trace","1"),new("trace","2")]),true,_=>ValueTask.CompletedTask));
        Assert.Equal("a/topic",message.Properties["mqtt.topic"]!.GetValue<string>());Assert.Equal(2,message.Properties["mqtt.qos"]!.GetValue<int>());Assert.True(message.Properties["mqtt.retain"]!.GetValue<bool>());Assert.True(message.Properties["mqtt.duplicate"]!.GetValue<bool>());Assert.Equal(2,message.Properties["mqtt.userProperties"]!.AsArray().Count);
        Assert.Equal(MqttTopicFilterCompareResult.IsMatch,MqttTopicFilterComparer.Compare("a/topic","a/+"));Assert.Equal(MqttTopicFilterCompareResult.NoMatch,MqttTopicFilterComparer.Compare("$SYS/status","#"));
    }
    private static string Artifacts(){var root=Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\mqtt-config-tests",Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);return root;}
}
