using System.Text.Json.Nodes;
using FlowSharp.Core;
using Microsoft.Extensions.Logging;
using QBSharp.Core.Diagnostics;
using QBSharp.Core.Hosting;
using QBSharp.Core.Syntax;

namespace FlowSharp.Scripting.QBSharp;

public sealed class QBSharpEngine : FlowSharp.Core.IScriptEngine
{
    public string Language => "qbsharp";
    public async ValueTask<FlowSharp.Core.IScriptNode> CompileAsync(NodeDefinition definition, INodeContext context, CancellationToken ct = default)
    {
        if (!definition.Language.Equals(Language,StringComparison.OrdinalIgnoreCase)) throw new FlowDiagnosticException(definition.Source,"LANGUAGE","Unsupported script language.");
        var node = new CompiledNode(definition,context);
        try { await node.InitializeAsync(ct); return node; } catch { await node.DisposeAsync(); throw; }
    }
    private sealed class CachedParser : IScriptParser
    {
        private readonly ScriptParser inner = new();
        private readonly Dictionary<ScriptSource,ParseResult<Script>> scripts=[];
        private readonly Dictionary<ScriptSource,ParseResult<Expression>> expressions=[];
        public ParseResult<Script> ParseScript(ScriptSource source,CancellationToken ct=default)
        { ct.ThrowIfCancellationRequested(); if(!scripts.TryGetValue(source,out var r)) scripts.Add(source,r=inner.ParseScript(source,ct)); return r; }
        public ParseResult<Expression> ParseExpression(ScriptSource source,CancellationToken ct=default)
        { ct.ThrowIfCancellationRequested(); if(!expressions.TryGetValue(source,out var r)) expressions.Add(source,r=inner.ParseExpression(source,ct)); return r; }
    }
    private sealed class CompiledNode : FlowSharp.Core.IScriptNode
    {
        private readonly NodeDefinition definition;
        private readonly IScriptSession session;
        private static readonly ScriptSource Call = new("Run(msg)","<message-call>");
        public CompiledNode(NodeDefinition definition,INodeContext context)
        {
            this.definition=definition;
            if(definition.Limits.TimeoutMs<1 || definition.Limits.MaxSteps<1) throw new FlowDiagnosticException(definition.Source,"LIMITS","Invalid script limits.");
            var bindings = new HostBindings();
            bindings.SetValue("Bytes",new BytesBinding());
            bindings.SetValue("Param",Space(("Get",Fn(2,(_,a)=>ValueTask.FromResult(JsonBridge.Get(JsonBridge.FromNode(definition.Parameters),(string)a[0]!,a[1]))))));
            bindings.SetValue("Context",Space(("Node",Store(context.Context.Node)),("Flow",Store(context.Context.Flow)),("Global",Store(context.Context.Global))));
            bindings.SetValue("Json",Space(("Deserialize",Fn(1,(_,a)=>ValueTask.FromResult(JsonBridge.FromNode(JsonNode.Parse((string)a[0]!))))),
                ("Serialize",Fn(1,(_,a)=>ValueTask.FromResult<object?>(JsonBridge.ToNode(a[0])?.ToJsonString() ?? "null")))));
            bindings.SetValue("Log",Space(("Debug",Log(context,LogLevel.Debug)),("Info",Log(context,LogLevel.Information)),("Warn",Log(context,LogLevel.Warning)),("Error",Log(context,LogLevel.Error))));
            bindings.RegisterFunction("Has",Fn(2,(_,a)=>ValueTask.FromResult<object?>(JsonBridge.Has(a[0],(string)a[1]!))));
            bindings.RegisterFunction("Get",Fn(3,(_,a)=>ValueTask.FromResult(JsonBridge.Get(a[0],(string)a[1]!,a[2]))));
            bindings.RegisterFunction("Set",Fn(3,(_,a)=> { JsonBridge.Set(a[0],(string)a[1]!,a[2]); return ValueTask.FromResult<object?>(null); }));
            bindings.RegisterFunction("Send",Fn(2,async (c,a)=>
            {
                var port=Convert.ToInt32(a[0]); if(port<1 || port>definition.Outputs) throw new ArgumentOutOfRangeException(nameof(port));
                await context.SendAsync(port-1,((ScriptMessage)a[1]!).ToMessage(),c.CancellationToken); return null;
            }));
            bindings.RegisterFunction("NewMsg",Fn(0,(_,_)=>ValueTask.FromResult<object?>(new ScriptMessage(new FlowMessage {Payload=new JsonPayload(new JsonObject())}))));
            bindings.RegisterFunction("Clone",Fn(1,(_,a)=>ValueTask.FromResult<object?>(new ScriptMessage(((ScriptMessage)a[0]!).ToMessage().DeepClone()))));
            bindings.RegisterFunction("Status",Fn(1,(_,_)=> {context.Status("script","Script status updated."); return ValueTask.FromResult<object?>(null);}));
            session = new ScriptEngine(new CachedParser(),new ScriptEngineOptions {MaximumSteps=definition.Limits.MaxSteps,UserLibraryDirectory=null,StandardLibraryDirectory=null,
                ClrTypes=new Dictionary<string,Type> {["Dictionary"]=typeof(Dictionary<,>)} }).CreateSession(bindings);
        }
        private static HostFunction Fn(int count,HostFunction function) => (ctx,args)=>
        {ctx.CancellationToken.ThrowIfCancellationRequested(); if(args.Count!=count) throw new ArgumentException("Incorrect binding argument count."); return function(ctx,args);};
        private static NamespaceBinding Space(params (string Name,object? Value)[] members) => new(members.ToDictionary(x=>x.Name,x=>x.Value,StringComparer.OrdinalIgnoreCase));
        private static NamespaceBinding Store(IContextStore store) => Space(
            ("Get",Fn(2,(_,a)=>ValueTask.FromResult(JsonBridge.FromNode(store.Get((string)a[0]!,JsonBridge.ToNode(a[1])))))),
            ("Set",Fn(2,async(c,a)=> {await store.SetAsync((string)a[0]!,JsonBridge.ToNode(a[1]),c.CancellationToken);return null;})));
        // Arbitrary script text can include secrets: retain severity, not content, at every log level.
        private static HostFunction Log(INodeContext context,LogLevel level) => Fn(1,(_,_)=> {context.Logger.Log(level,"Script log event (content suppressed).");return ValueTask.FromResult<object?>(null);});
        public async ValueTask InitializeAsync(CancellationToken ct)
        {
            try { await session.ExecuteAsync(new ScriptSource("Sub Run(msg)\n"+definition.Code+"\nEnd Sub",definition.CodeSource?.File ?? definition.Source.File),ct); }
            catch(ScriptRuntimeException ex) { throw Mark(ex); }
        }
        public async ValueTask OnMessageAsync(FlowMessage message,CancellationToken ct=default)
        {
            using var deadline=CancellationTokenSource.CreateLinkedTokenSource(ct); deadline.CancelAfter(definition.Limits.TimeoutMs);
            session.SetVariable("msg",new ScriptMessage(message));
            try { await session.EvaluateAsync(Call,deadline.Token); }
            catch(ScriptRuntimeException ex) { throw Mark(ex); }
            catch(OperationCanceledException) when(!ct.IsCancellationRequested) { throw new FlowDiagnosticException(definition.CodeSource ?? definition.Source,"TIMEOUT","Script message deadline exceeded."); }
        }
        private FlowDiagnosticException Mark(ScriptRuntimeException error)
        {
            var source=definition.CodeSource ?? definition.Source;
            var position=error.Diagnostic.Span.Start;
            var location=error.Diagnostic.Span.File == "<message-call>" ? source : source with {Line=source.Line+Math.Max(0,position.Line-2),Column=source.Column+Math.Max(0,position.Column-1)};
            return new(location,error.Diagnostic.Code,"Script parse or execution failed.");
        }
        public ValueTask DisposeAsync()=>session.DisposeAsync();
    }
}
