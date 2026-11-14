using System.Text;
using System.Text.Json.Nodes;
using FlowSharp.Connectors.Mqtt;
using FlowSharp.Connectors.OpcUa;
using FlowSharp.Core;
using FlowSharp.Flows;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;
using MQTTnet;
using MQTTnet.Server;

namespace FlowSharp.OpcUa.Tests;

public sealed class DemoIntegrationTests
{
    [Fact]
    public async Task Actual_read_only_demo_MQTT_scale_real_OPCUA_write_and_read_into_flow()
    {
        using var deadline=new CancellationTokenSource(TimeSpan.FromSeconds(40));var ct=deadline.Token;
        await using var server=new TestServer();await server.StartAsync();
        var port=TestServer.FreePort();
        using var broker=new MqttFactory().CreateMqttServer(new MqttServerOptionsBuilder().WithDefaultEndpoint().WithDefaultEndpointPort(port).WithDefaultEndpointBoundIPAddress(System.Net.IPAddress.Loopback).Build());
        await broker.StartAsync();
        try
        {
            var config=Environment.GetEnvironmentVariable("FLOWSHARP_CONFIG") ?? @"D:\Configurations\FlowSharp";
            var flow=await new FlowLoader(Path.Combine(config,"projects"),Path.Combine(config,"secrets"),_=>"test-placeholder",(_,_)=>Task.FromResult("test-placeholder"))
                .LoadAsync(Path.Combine(config,"projects","demo-plant","flow.yaml"),ct);
            var originalFiles=flow.Files.ToDictionary(f=>f,f=>File.ReadAllBytes(f));
            var connections=flow.Connections.ToDictionary(p=>p.Key,p=>p.Value);
            foreach(var pair in flow.Connections)
            {
                if(pair.Value.Type=="mqtt")
                {
                    var s=(JsonObject)pair.Value.Settings.DeepClone();s["host"]="127.0.0.1";s["port"]=port;s["protocol"]="3.1.1";s["clientId"]=Guid.NewGuid().ToString("N");s["tls"]=false;s.Remove("username");s.Remove("password");
                    connections[pair.Key]=pair.Value with {Settings=s};
                }
                else if(pair.Value.Type is "opcua" or "opc-ua")connections[pair.Key]=pair.Value with {Settings=new() {["endpoint"]=server.Endpoint,["securityPolicy"]="None",["timeoutMs"]=3000}};
            }
            var write=Assert.Single(flow.Nodes,n=>n.Type=="opcua-write");
            var nodes=flow.Nodes.Select(n=>n.Id==write.Id?n with {Settings=new() {["connection"]=write.Settings["connection"]!.DeepClone(),["nodeId"]=server.Id("Double"),["dataType"]="Double",["valueProperty"]="valueF"},Wires=[["ua-readback"]]}:n).ToList();
            nodes.Add(new NodeDefinition {Id="ua-readback",Type="opcua-read",Settings=new() {["connection"]=write.Settings["connection"]!.DeepClone(),["nodeId"]=server.Id("Double")},Wires=[["ua-read-debug"]]});
            nodes.Add(new NodeDefinition {Id="ua-read-debug",Type="debug"});
            flow=flow with {Connections=connections,Nodes=nodes};
            await using var mqtt=new MqttNodeFactory(flow,server.ClientPki);
            await using var ua=new OpcUaNodeFactory(flow,server.ClientPki);
            await using var runtime=new FlowRuntime(flow,new QBSharpEngine(),NullLoggerFactory.Instance,overrideFactory:c=>mqtt.Create(c) ?? ua.Create(c));
            var readback=new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            runtime.DebugMessage+=(id,m)=>{if(id=="ua-read-debug")readback.TrySetResult(m);};
            await runtime.StartAsync(ct);
            await using var peer=new MqttNetTransport();
            await peer.ConnectAsync(new MqttSettings {Name="peer",Host="127.0.0.1",Port=port,ClientId=Guid.NewGuid().ToString("N"),TimeoutMs=3000},ct);
            await peer.PublishAsync(new("plant/test/temperature",Encoding.UTF8.GetBytes("{\"value\":25}"),1),ct);
            var message=await readback.Task.WaitAsync(ct);var payload=((JsonPayload)message.Payload).Value!;
            Assert.Equal(77d,payload["value"]!.GetValue<double>());Assert.Equal("Good",payload["quality"]!.GetValue<string>());
            Assert.Equal(server.Id("Double"),message.Properties["opcua.nodeId"]!.GetValue<string>());
            await using var independent=new FoundationTransport();await independent.ConnectAsync(server.Settings(),ct);
            Assert.Equal(77d,(await independent.ReadAsync(server.Id("Double"),ct)).Value);
            await runtime.DrainAsync(ct);
            foreach(var pair in originalFiles)Assert.Equal(pair.Value,await File.ReadAllBytesAsync(pair.Key,ct));
        }
        finally {await broker.StopAsync(new MqttServerStopOptions());}
    }
}
