using System.Text.Json.Nodes;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Core;
using FlowSharp.Runtime;

namespace FlowSharp.Mqtt.Tests;

/// <summary>Configuration-only tests: never create a transport, certificate loader, socket or broker.</summary>
public sealed class MqttTask21ConfigurationTests
{
    private static string Pki()
    {
        var root=Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\mqtt-task21",Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);return root;
    }
    private static MqttSettings Parse(string json,string? pki=null)=>MqttConfiguration.Parse(
        new("broker","mqtt",JsonNode.Parse(json)!.AsObject(),new("flow.yaml",7,5)),pki??Pki());

    [Fact]
    public void Defaults_and_protocol5_uint32_expiry_are_typed_without_network()
    {
        var plain=Parse("{\"host\":\"localhost\"}");
        Assert.Equal(1883,plain.Port);Assert.Equal("3.1.1",plain.Protocol);Assert.True(plain.CleanSession);
        Assert.Equal(15,plain.KeepAliveSeconds);Assert.Equal(5000,plain.TimeoutMs);Assert.False(plain.Tls);
        Assert.Equal(0u,plain.SessionExpirySeconds);Assert.Null(plain.Will);Assert.StartsWith("flowsharp-",plain.ClientId);
        var tls=Parse("{\"host\":\"localhost\",\"tls\":true,\"protocol\":\"5\",\"sessionExpirySeconds\":4294967295,\"keepAlive\":65535}");
        Assert.Equal(8883,tls.Port);Assert.True(tls.Tls);Assert.Equal(uint.MaxValue,tls.SessionExpirySeconds);Assert.Equal(65535,tls.KeepAliveSeconds);
        Assert.Equal(1884,Parse("{\"host\":\"::1\",\"port\":1884}").Port);
    }

    [Theory]
    [InlineData("{\"host\":\"localhost\",\"keepAlive\":65536}")]
    [InlineData("{\"host\":\"localhost\",\"keepAlive\":0}")]
    [InlineData("{\"host\":\"localhost\",\"timeoutMs\":0}")]
    [InlineData("{\"host\":\"localhost\",\"port\":65536}")]
    [InlineData("{\"host\":\"localhost\",\"port\":1883.5}")]
    [InlineData("{\"host\":\"localhost\",\"protocol\":\"3.1.1\",\"sessionExpirySeconds\":1}")]
    [InlineData("{\"host\":\"localhost\",\"protocol\":\"5\",\"sessionExpirySeconds\":4294967296}")]
    [InlineData("{\"host\":\"localhost\",\"protocol\":\"5\",\"sessionExpirySeconds\":-1}")]
    [InlineData("{\"host\":\"mqtt://localhost\"}")]
    [InlineData("{\"host\":\"local host\"}")]
    [InlineData("{\"host\":\"localhost\",\"clientId\":\" \"}")]
    [InlineData("{\"host\":\"localhost\",\"password\":\"sensitive-test-value\"}")]
    [InlineData("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"clientCertificatePassword\":\"sensitive-test-value\"}}")]
    [InlineData("{\"host\":\"localhost\",\"will\":{\"topic\":\"valid/topic\",\"unknown\":true}}")]
    [InlineData("{\"host\":\"localhost\",\"will\":{\"topic\":\"valid/topic\",\"qos\":3}}")]
    [InlineData("{\"host\":\"localhost\",\"will\":{\"topic\":\"valid/topic\",\"encode\":\"binary\",\"payload\":\"not-base64!\"}}")]
    [InlineData("{\"host\":\"localhost\",\"unknown\":true}")]
    public void Invalid_config_is_marked_and_redacted(string json)
    {
        var error=Assert.Throws<FlowDiagnosticException>(()=>Parse(json));
        Assert.Equal("MQTT_CONFIG",error.Code);Assert.Equal(new SourceLocation("flow.yaml",7,5),error.Location);
        Assert.Null(error.InnerException);Assert.DoesNotContain("sensitive-test-value",error.ToString());
    }

    [Fact]
    public void Pki_paths_are_confined_and_only_inspected_not_loaded()
    {
        var pki=Pki();var file=Path.Combine(pki,"client.pfx");File.WriteAllText(file,"dummy fixture, deliberately not a certificate");
        var config=Parse("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"clientCertificateFile\":\"client.pfx\",\"clientCertificatePassword\":\"test-only\"}}",pki);
        Assert.Equal(file,config.ClientCertificateFile);Assert.Equal("test-only",config.ClientCertificatePassword);
        Assert.Throws<FlowDiagnosticException>(()=>Parse("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"caFile\":\"../escape.cer\"}}",pki));
        Assert.Throws<FlowDiagnosticException>(()=>Parse("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"caFile\":\"missing.cer\"}}",pki));
        Directory.CreateDirectory(Path.Combine(pki,"directory.cer"));
        Assert.Throws<FlowDiagnosticException>(()=>Parse("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"caFile\":\"directory.cer\"}}",pki));
        Assert.Throws<FlowDiagnosticException>(()=>Parse("{\"host\":\"localhost\",\"tls\":{\"enabled\":false,\"clientCertificateFile\":\"client.pfx\"}}",pki));
    }

    [Fact]
    public void Pki_reparse_files_are_rejected()
    {
        var pki=Pki();var outside=Path.Combine(Pki(),"outside.cer");File.WriteAllText(outside,"dummy certificate");
        File.CreateSymbolicLink(Path.Combine(pki,"link.cer"),outside);
        Assert.Throws<FlowDiagnosticException>(()=>Parse("{\"host\":\"localhost\",\"tls\":{\"enabled\":true,\"caFile\":\"link.cer\"}}",pki));
    }

    [Fact]
    public void Will_text_binary_json_and_topic_constraints()
    {
        var text=Parse("{\"host\":\"localhost\",\"will\":{\"topic\":\"status\",\"payload\":\"offline\"}}");
        Assert.Equal("offline",System.Text.Encoding.UTF8.GetString(text.Will!.Payload.Span));
        var binary=Parse("{\"host\":\"localhost\",\"will\":{\"topic\":\"status\",\"encode\":\"binary\",\"payload\":\"AQID\",\"qos\":1,\"retain\":true}}");
        Assert.Equal(new byte[]{1,2,3},binary.Will!.Payload.ToArray());Assert.True(binary.Will.Retain);Assert.Equal(1,binary.Will.Qos);
        var json=Parse("{\"host\":\"localhost\",\"will\":{\"topic\":\"status\",\"encode\":\"json\",\"payload\":{\"online\":false}}}");
        Assert.Equal("{\"online\":false}",System.Text.Encoding.UTF8.GetString(json.Will!.Payload.Span));
        MqttConfiguration.ValidateTopic("plant/+/temperature/#",true);MqttConfiguration.ValidateTopic("$share/literal/topic",false);
        Assert.Throws<ArgumentException>(()=>MqttConfiguration.ValidateTopic("$share/group/plant/+",true));
        Assert.Throws<ArgumentException>(()=>MqttConfiguration.ValidateTopic("plant/#/value",true));
        Assert.Throws<ArgumentException>(()=>MqttConfiguration.ValidateTopic("plant/+",false));
        Assert.ThrowsAny<ArgumentException>(()=>MqttConfiguration.ValidateTopic("\ud800",false));
        Assert.Throws<ArgumentException>(()=>MqttConfiguration.ValidateTopic(new string('a',65536),false));
    }

    [Fact]
    public async Task Configuration_factory_shares_existing_manager_without_creating_a_transport()
    {
        var definition=new ConnectionDefinition("broker","mqtt",new JsonObject {["host"]="localhost"},new("flow.yaml"));
        var flow=new FlowDefinition("test",[],new Dictionary<string,ConnectionDefinition> {["broker"]=definition},new(),[]);
        await using var manager=new ConnectionManager();var transportCreations=0;
        await using(var factory=new MqttNodeFactory(flow,Pki(),manager,_=> {transportCreations++;throw new InvalidOperationException("Transport creation is outside task 2.1.");}))
            Assert.Same(manager,factory.Connections);
        Assert.Equal(0,transportCreations);
    }

    [Fact]
    public void Schema_fields_are_unique_readonly_and_describe_connection_node_contracts()
    {
        Assert.Equal(MqttSchemas.ConnectionSettings.Count,MqttSchemas.ConnectionSettings.Select(x=>x.Name).Distinct().Count());
        Assert.Contains(MqttSchemas.ConnectionSettings,x=>x.Name=="host" && x.Required);
        Assert.Contains(MqttSchemas.ConnectionSettings,x=>x.Name=="sessionExpirySeconds" && x.Kind=="uint32");
        Assert.True(((ICollection<NodeSettingSchema>)MqttSchemas.ConnectionSettings).IsReadOnly);
        Assert.Equal(new[]{"mqtt-in","mqtt-out"},MqttSchemas.Nodes.Select(x=>x.Type));
        Assert.Contains(MqttSchemas.TlsSettings,x=>x.Name=="clientCertificatePassword" && x.Kind=="secret-reference");
    }
}
