using System.Security.Cryptography.X509Certificates;
using System.Text.Json.Nodes;
using Opc.Ua;
using Opc.Ua.Client;
using Opc.Ua.Configuration;

namespace FlowSharp.Connectors.OpcUa;

/// <summary>Foundation session adapter. Service calls are issued once, never retried.</summary>
public sealed class FoundationTransport : IOpcUaTransport
{
    private Session? session;
    private X509Certificate2? identityCertificate;
    public event Action? ConnectionLost;
    public static async Task<ApplicationConfiguration> ConfigurationAsync(string root, string name, ApplicationType type, int timeoutMs=5000)
    {
        // Fixed stores, confined beneath configured PKI. No global trust-store updates.
        string Store(string child) {var path=OpcUaConfiguration.ConfinedPath(root,child);Directory.CreateDirectory(path);return path;}
        var config=new ApplicationConfiguration
        {
            ApplicationName=name, ApplicationUri=$"urn:{System.Net.Dns.GetHostName()}:{name}", ApplicationType=type,
            SecurityConfiguration=new SecurityConfiguration
            {
                ApplicationCertificate=new CertificateIdentifier {StoreType="Directory",StorePath=Store("own"),SubjectName=$"CN={name}"},
                TrustedPeerCertificates=new CertificateTrustList {StoreType="Directory",StorePath=Store("trusted")},
                TrustedIssuerCertificates=new CertificateTrustList {StoreType="Directory",StorePath=Store("issuers")},
                RejectedCertificateStore=new CertificateTrustList {StoreType="Directory",StorePath=Store("rejected")},
                AutoAcceptUntrustedCertificates=false, AddAppCertToTrustedStore=false, RejectSHA1SignedCertificates=true, MinimumCertificateKeySize=2048
            },
            TransportQuotas=new TransportQuotas {OperationTimeout=timeoutMs},
            ClientConfiguration=new ClientConfiguration {DefaultSessionTimeout=60000}
        };
        if(type==ApplicationType.Client)
        {
            await config.Validate(type);
            var app=new ApplicationInstance {ApplicationName=name,ApplicationType=type,ApplicationConfiguration=config};
            if(!await app.CheckApplicationInstanceCertificate(false,2048))throw new InvalidOperationException("Application certificate unavailable.");
        }
        return config;
    }
    public async Task ConnectAsync(OpcUaSettings settings,CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var config=await ConfigurationAsync(settings.PkiRoot,"FlowSharp.OpcUa",ApplicationType.Client,settings.TimeoutMs);
        using var discovery=DiscoveryClient.Create(new Uri(settings.Endpoint));
        var endpoints=await Task.Run(()=>discovery.GetEndpoints(null),ct);
        var policy=settings.SecurityPolicy=="None"?SecurityPolicies.None:SecurityPolicies.Basic256Sha256;
        var selected=endpoints.FirstOrDefault(e=>e.SecurityPolicyUri==policy && e.SecurityMode==settings.SecurityMode && e.TransportProfileUri==Profiles.UaTcpTransport)
            ?? throw new InvalidOperationException("Required endpoint security unavailable.");
        // Connect only to the configured host/port, not an advertised alternate location.
        selected.EndpointUrl=settings.Endpoint;
        IUserIdentity identity=settings.Identity switch
        {
            "anonymous"=>new UserIdentity(new AnonymousIdentityToken()),
            "user"=>new UserIdentity(settings.Username,settings.Password),
            "certificate"=>new UserIdentity(identityCertificate=X509CertificateLoader.LoadPkcs12FromFile(settings.CertificateFile!,settings.CertificatePassword,X509KeyStorageFlags.EphemeralKeySet)),
            _=>throw new ArgumentException()
        };
        Session? created=null;
        try
        {
            created=await Session.Create(config,new ConfiguredEndpoint(null,selected,EndpointConfiguration.Create(config)),false,false,settings.Name,60000,identity,null);
            ct.ThrowIfCancellationRequested();
            created.KeepAliveInterval=settings.KeepAliveMs;
            created.KeepAlive+=KeepAlive;
            session=created;
        }
        catch {created?.Dispose();identityCertificate?.Dispose();identityCertificate=null;throw;}
    }
    private void KeepAlive(ISession sender,KeepAliveEventArgs args)
    {
        if(ServiceResult.IsBad(args.Status))
            foreach(Action handler in ConnectionLost?.GetInvocationList() ?? [])try{handler();}catch(Exception){ }
    }
    private Session Current => session ?? throw new InvalidOperationException("Session unavailable.");
    public Task<DataValue> ReadAsync(string nodeId,CancellationToken ct) => Task.Run(()=>
    {
        Current.Read(null,0,TimestampsToReturn.Both,new ReadValueIdCollection {new() {NodeId=NodeId.Parse(nodeId),AttributeId=Attributes.Value}},out var values,out _);
        return values[0];
    },ct);
    public Task<StatusCode> WriteAsync(string nodeId,object? value,CancellationToken ct) => Task.Run(()=>
    {
        Current.Write(null,new WriteValueCollection {new() {NodeId=NodeId.Parse(nodeId),AttributeId=Attributes.Value,Value=new DataValue(new Variant(value))}},out var results,out _);
        return results[0];
    },ct);
    public Task<JsonArray> BrowseAsync(string nodeId,CancellationToken ct) => Task.Run(()=>
    {
        var current=Current;
        current.Browse(null,null,0,new BrowseDescriptionCollection {new() {NodeId=NodeId.Parse(nodeId),BrowseDirection=BrowseDirection.Forward,ReferenceTypeId=ReferenceTypeIds.HierarchicalReferences,IncludeSubtypes=true,ResultMask=(uint)BrowseResultMask.All}},out var results,out _);
        var output=new JsonArray();
        foreach(var result in results)
        {
            var page=result;
            while(true)
            {
                foreach(var reference in page.References)output.Add(new JsonObject { ["nodeId"]=reference.NodeId.ToString(),["browseName"]=reference.BrowseName.ToString(),["displayName"]=reference.DisplayName.Text,["nodeClass"]=reference.NodeClass.ToString() });
                if(page.ContinuationPoint is not {Length:>0})break;
                ct.ThrowIfCancellationRequested();
                current.BrowseNext(null,false,new ByteStringCollection {page.ContinuationPoint},out var next,out _);page=next[0];
            }
        }
        return output;
    },ct);
    public Task<JsonObject> CallAsync(string objectId,string methodId,object?[] arguments,CancellationToken ct) => Task.Run(()=>
    {
        Current.Call(null,new CallMethodRequestCollection {new() {ObjectId=NodeId.Parse(objectId),MethodId=NodeId.Parse(methodId),InputArguments=new VariantCollection(arguments.Select(a=>new Variant(a)))}},out var results,out _);
        var result=results[0];
        return new JsonObject { ["statusCode"]=result.StatusCode.Code,["outputArguments"]=new JsonArray(result.OutputArguments.Select(v=>OpcUaCodec.Json(v.Value)).ToArray()),["inputArgumentResults"]=new JsonArray(result.InputArgumentResults.Select(s=>JsonValue.Create(s.Code) as JsonNode).ToArray()) };
    },ct);
    public async Task<IAsyncDisposable> SubscribeAsync(string nodeId,int intervalMs,Func<DataValue,CancellationToken,ValueTask> callback,CancellationToken ct,int? samplingIntervalMs=null,uint queueSize=1,bool discardOldest=true)
    {
        var current=Current;
        var subscription=new Subscription(current.DefaultSubscription) {PublishingInterval=intervalMs};
        var item=new MonitoredItem(subscription.DefaultItem) {StartNodeId=NodeId.Parse(nodeId),AttributeId=Attributes.Value,SamplingInterval=samplingIntervalMs ?? intervalMs,QueueSize=queueSize,DiscardOldest=discardOldest};
        var handle=new Monitor(current,subscription,item,callback);
        item.Notification+=handle.Notify;
        subscription.AddItem(item);current.AddSubscription(subscription);
        try {await Task.Run(subscription.Create,ct);ct.ThrowIfCancellationRequested();return handle;}
        catch {await handle.DisposeAsync();throw;}
    }
    public async Task DisconnectAsync(CancellationToken ct)
    {
        var old=Interlocked.Exchange(ref session,null);
        if(old is not null)
        {
            old.KeepAlive-=KeepAlive;
            try {await Task.Run(()=>old.Close(),ct);}finally{old.Dispose();}
        }
        identityCertificate?.Dispose();identityCertificate=null;
    }
    public async ValueTask DisposeAsync() => await DisconnectAsync(CancellationToken.None);
    private sealed class Monitor(Session session,Subscription subscription,MonitoredItem item,Func<DataValue,CancellationToken,ValueTask> callback) : IAsyncDisposable
    {
        private readonly CancellationTokenSource stop=new();
        private int disposed;
        public void Notify(MonitoredItem sender,MonitoredItemNotificationEventArgs args)
        {
            // Wait on bounded runtime mailbox admission. No fire-and-forget fan-out or durable acknowledgment promise.
            foreach(var value in sender.DequeueValues())
                try {callback(value,stop.Token).AsTask().GetAwaiter().GetResult();}
                catch(Exception) { /* callback/runtime owns node errors; never log data or credentials */ }
        }
        public async ValueTask DisposeAsync()
        {
            if(Interlocked.Exchange(ref disposed,1)!=0)return;
            await stop.CancelAsync();item.Notification-=Notify;
            try {if(session.Connected)await Task.Run(()=>subscription.Delete(true));}catch(Exception){ }
            session.RemoveSubscription(subscription);subscription.Dispose();
            // Token source retained until any concurrent notification has observed cancellation.
        }
    }
}
