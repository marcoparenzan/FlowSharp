using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Runtime;
using FlowSharp.Scripting.QBSharp;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;
public sealed class SourceTests
{
    [Fact]
    public async Task OnceAndIntervalSourcesAreTrackedAndShutdownCleanly()
    {
        var seen=new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);long count=0;
        var inject=RuntimeTestSupport.Node("in","inject",["sink"]) with {Settings=new JsonObject {["once"]=true,["intervalMs"]=20,["payload"]=new JsonObject {["value"]=1}}};
        await using var runtime=new FlowRuntime(RuntimeTestSupport.Flow([inject,RuntimeTestSupport.Node("sink","debug")]),new QBSharpEngine(),NullLoggerFactory.Instance,
            overrideFactory:c=>c.Definition.Id=="sink"?new TestNode((_,_)=> {if(Interlocked.Increment(ref count)>=2)seen.TrySetResult();return ValueTask.CompletedTask;}):null);
        await runtime.StartAsync();await seen.Task.WaitAsync(TimeSpan.FromSeconds(5));await runtime.DisposeAsync();Assert.True(count>=2);
    }
    [Fact]
    public async Task StatusSourceReceivesScopedScriptStatus()
    {
        var seen=new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        var s=RuntimeTestSupport.Node("script","script") with {Code="Status(\"secret text must be suppressed\")"};
        var status=RuntimeTestSupport.Node("status","status",["sink"]) with {Settings=new JsonObject {["scope"]=new JsonArray("script")}};
        await using var runtime=new FlowRuntime(RuntimeTestSupport.Flow([s,status,RuntimeTestSupport.Node("sink","debug")]),new QBSharpEngine(),NullLoggerFactory.Instance,
            overrideFactory:c=>c.Definition.Id=="sink"?new TestNode((m,_)=> {seen.TrySetResult(m);return ValueTask.CompletedTask;}):null);
        await runtime.StartAsync();await runtime.InjectAsync("script",RuntimeTestSupport.Message(0));var msg=await seen.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("script",((JsonPayload)msg.Payload).Value!["nodeId"]!.GetValue<string>());Assert.DoesNotContain("secret text",((JsonPayload)msg.Payload).Value!.ToJsonString());
    }
    [Fact]
    public async Task SaturatedBlockCycleFailsFastAndShutdownDoesNotDeadlock()
    {
        var entered=RuntimeTestSupport.Signal();var release=RuntimeTestSupport.Signal();var statuses=new List<string>();
        await using var runtime=RuntimeTestSupport.Runtime([RuntimeTestSupport.Node("loop","fake",["loop"],1)],c=>new TestNode(async(m,ct)=>
        {if(RuntimeTestSupport.Number(m)==1){entered.TrySetResult();await release.Task.WaitAsync(ct);}await c.SendAsync(0,m,ct);}));
        runtime.StatusChanged+=s=> {if(s.Text is not null)statuses.Add(s.Text);};await runtime.StartAsync();await runtime.InjectAsync("loop",RuntimeTestSupport.Message(1));await entered.Task;
        await runtime.InjectAsync("loop",RuntimeTestSupport.Message(2));release.TrySetResult();await runtime.DrainAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Contains("CYCLIC_BACKPRESSURE",statuses);Assert.Contains("MAX_HOPS",statuses);
    }
    [Fact]
    public void CyclicJsonIsRejectedRatherThanOverflowingHostStack()
    {
        var record=new DynamicRecord();JsonBridge.Set(record,"self",record);Assert.Throws<ArgumentException>(()=>JsonBridge.ToNode(record));
    }
}
