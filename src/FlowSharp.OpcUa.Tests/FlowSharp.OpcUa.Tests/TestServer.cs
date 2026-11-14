using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using FlowSharp.Connectors.OpcUa;
using Opc.Ua;
using Opc.Ua.Configuration;
using Opc.Ua.Server;

namespace FlowSharp.OpcUa.Tests;

public sealed class TestServer : IAsyncDisposable
{
    public string Root {get;}=Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\OpcUaTests",Guid.NewGuid().ToString("N"));
    public string ClientPki=>Path.Combine(Root,"client");
    public string ServerPki=>Path.Combine(Root,"server");
    public int Port {get;}
    public string Endpoint=>$"opc.tcp://localhost:{Port}/FlowSharpTest";
    public ApplicationConfiguration Config {get;private set;}=null!;
    public SampleServer Server {get;private set;}=null!;
    public string? AllowedUserCertificate {get;set;}
    public TestServer() {Directory.CreateDirectory(Root);Port=FreePort();}
    public static int FreePort() {var listener=new TcpListener(IPAddress.Loopback,0);listener.Start();var port=((IPEndPoint)listener.LocalEndpoint).Port;listener.Stop();return port;}
    public async Task StartAsync()
    {
        if(Config is null)
        {
            Config=await FoundationTransport.ConfigurationAsync(ServerPki,"FlowSharpTest",ApplicationType.Server);
            Config.ServerConfiguration=new ServerConfiguration
            {
                BaseAddresses=new StringCollection {Endpoint},
                SecurityPolicies=new ServerSecurityPolicyCollection
                {
                    new() {SecurityMode=MessageSecurityMode.None,SecurityPolicyUri=SecurityPolicies.None},
                    new() {SecurityMode=MessageSecurityMode.Sign,SecurityPolicyUri=SecurityPolicies.Basic256Sha256},
                    new() {SecurityMode=MessageSecurityMode.SignAndEncrypt,SecurityPolicyUri=SecurityPolicies.Basic256Sha256}
                },
                UserTokenPolicies=new UserTokenPolicyCollection
                {
                    new(UserTokenType.Anonymous),new(UserTokenType.UserName),new(UserTokenType.Certificate)
                },
                MinPublishingInterval=20,MaxPublishingInterval=10000,MaxSubscriptionLifetime=60000,MinSubscriptionLifetime=1000
            };
            await Config.Validate(ApplicationType.Server);
            var app=new ApplicationInstance {ApplicationName="FlowSharpTest",ApplicationType=ApplicationType.Server,ApplicationConfiguration=Config};
            Assert.True(await app.CheckApplicationInstanceCertificate(false,2048));
        }
        Server=new SampleServer();
        Server.Start(Config);
        Server.CurrentInstance.SessionManager.ImpersonateUser+=(_,e)=>
        {
            switch(e.NewIdentity)
            {
                case UserNameIdentityToken user when user.UserName=="test-user" && user.DecryptedPassword=="test-password":
                    e.Identity=new UserIdentity(user);break;
                case AnonymousIdentityToken anonymous:e.Identity=new UserIdentity(anonymous);break;
                case X509IdentityToken cert:
                    using(var certificate=X509CertificateLoader.LoadCertificate(cert.CertificateData))
                    {
                        if(certificate.Thumbprint!=AllowedUserCertificate)throw new ServiceResultException(StatusCodes.BadIdentityTokenRejected);
                        e.Identity=new UserIdentity(cert);
                    }
                    break;
                default:throw new ServiceResultException(StatusCodes.BadUserAccessDenied);
            }
        };
    }
    public async Task TrustAsync()
    {
        var client=await FoundationTransport.ConfigurationAsync(ClientPki,"FlowSharp.OpcUa",ApplicationType.Client);
        var clientCert=await client.SecurityConfiguration.ApplicationCertificate.Find(true);
        var serverCert=await Config.SecurityConfiguration.ApplicationCertificate.Find(true);
        await AddTrustedAsync(client.SecurityConfiguration.TrustedPeerCertificates,serverCert);
        await AddTrustedAsync(Config.SecurityConfiguration.TrustedPeerCertificates,clientCert);
        await Config.CertificateValidator.Update(Config.SecurityConfiguration);
    }
    private static async Task AddTrustedAsync(CertificateTrustList list,X509Certificate2 certificate)
    {
        using var store=list.OpenStore();await store.Add(certificate);
    }
    public OpcUaSettings Settings(string policy="None",string identity="anonymous",string? cert=null,string? certPassword=null) => new()
    {
        Name="ua",Endpoint=Endpoint,PkiRoot=ClientPki,SecurityPolicy=policy,SecurityMode=policy=="None"?MessageSecurityMode.None:MessageSecurityMode.SignAndEncrypt,
        Identity=identity,Username=identity=="user"?"test-user":null,Password=identity=="user"?"test-password":null,
        CertificateFile=cert,CertificatePassword=certPassword,TimeoutMs=1500,KeepAliveMs=200
    };
    public string Id(string name)=>$"ns={Server.Nodes.NamespaceIndex};s={name}";
    public Task StopAsync() {Server.Stop();Server.Dispose();return Task.CompletedTask;}
    public async ValueTask DisposeAsync() {if(Server is not null)await StopAsync();}
}

public sealed class SampleServer : StandardServer
{
    public SampleNodes Nodes {get;private set;}=null!;
    protected override MasterNodeManager CreateMasterNodeManager(IServerInternal server,ApplicationConfiguration configuration)
    {
        Nodes=new SampleNodes(server,configuration);
        return new MasterNodeManager(server,configuration,null,Nodes);
    }
    protected override ServerProperties LoadServerProperties()=>new() {ManufacturerName="FlowSharp tests",ProductName="Test server",ProductUri="urn:flowsharp:test",SoftwareVersion="1",BuildNumber="1",BuildDate=DateTime.UtcNow};
}

public sealed class SampleNodes : CustomNodeManager2
{
    public TaskCompletionSource WriteEntered {get;}=new(TaskCreationOptions.RunContinuationsAsynchronously);
    public TaskCompletionSource ReleaseWrite {get;}=new(TaskCreationOptions.RunContinuationsAsynchronously);
    public int Writes;
    public SampleNodes(IServerInternal server,ApplicationConfiguration configuration) : base(server,configuration,"urn:flowsharp:test:nodes") {SystemContext.NodeIdFactory=this;}
    public override void CreateAddressSpace(IDictionary<NodeId,IList<IReference>> externalReferences)
    {
        var folder=new FolderState(null)
        {
            NodeId=new NodeId("Fixture",NamespaceIndex),BrowseName=new QualifiedName("Fixture",NamespaceIndex),DisplayName="Fixture",TypeDefinitionId=ObjectTypeIds.FolderType,
            EventNotifier=EventNotifiers.None
        };
        folder.AddReference(ReferenceTypeIds.Organizes,true,ObjectIds.ObjectsFolder);
        if(!externalReferences.TryGetValue(ObjectIds.ObjectsFolder,out var references))externalReferences[ObjectIds.ObjectsFolder]=references=new List<IReference>();
        references.Add(new NodeStateReference(ReferenceTypeIds.Organizes,false,folder.NodeId));
        (string Name,NodeId Type,object Value)[] values=
        [
            ("Double",DataTypeIds.Double,25d),("Int32",DataTypeIds.Int32,42),("String",DataTypeIds.String,"hello"),
            ("DateTime",DataTypeIds.DateTime,new DateTime(2026,1,2,3,4,5,DateTimeKind.Utc)),("ByteString",DataTypeIds.ByteString,new byte[]{0,1,255}),
            ("Array",DataTypeIds.Int32,new[]{1,2,3}),("Uncertain",DataTypeIds.Double,3d),("SlowWrite",DataTypeIds.Double,0d)
        ];
        foreach(var (name,type,value) in values)
        {
            var variable=new BaseDataVariableState(folder)
            {
                NodeId=new NodeId(name,NamespaceIndex),BrowseName=new QualifiedName(name,NamespaceIndex),DisplayName=name,
                ReferenceTypeId=ReferenceTypeIds.Organizes,TypeDefinitionId=VariableTypeIds.BaseDataVariableType,DataType=type,
                ValueRank=name=="Array"?ValueRanks.OneDimension:ValueRanks.Scalar,Value=value,
                AccessLevel=AccessLevels.CurrentReadOrWrite,UserAccessLevel=AccessLevels.CurrentReadOrWrite,
                StatusCode=name=="Uncertain"?StatusCodes.Uncertain:StatusCodes.Good,Timestamp=DateTime.UtcNow
            };
            if(name=="SlowWrite")variable.OnSimpleWriteValue=(ISystemContext context,NodeState node,ref object written)=>
            {
                Interlocked.Increment(ref Writes);WriteEntered.TrySetResult();
                ReleaseWrite.Task.GetAwaiter().GetResult();return ServiceResult.Good;
            };
            folder.AddChild(variable);
        }
        var method=new MethodState(folder)
        {
            NodeId=new NodeId("Add",NamespaceIndex),BrowseName=new QualifiedName("Add",NamespaceIndex),DisplayName="Add",
            ReferenceTypeId=ReferenceTypeIds.HasComponent,Executable=true,UserExecutable=true
        };
        method.InputArguments=new PropertyState<Argument[]>(method)
        {
            NodeId=new NodeId("Add.InputArguments",NamespaceIndex),BrowseName=BrowseNames.InputArguments,
            Value=[new Argument {Name="a",DataType=DataTypeIds.Int32,ValueRank=ValueRanks.Scalar},new Argument {Name="b",DataType=DataTypeIds.Int32,ValueRank=ValueRanks.Scalar}]
        };
        method.OutputArguments=new PropertyState<Argument[]>(method)
        {
            NodeId=new NodeId("Add.OutputArguments",NamespaceIndex),BrowseName=BrowseNames.OutputArguments,
            Value=[new Argument {Name="sum",DataType=DataTypeIds.Int32,ValueRank=ValueRanks.Scalar}]
        };
        method.OnCallMethod=(_,_,input,output)=> {output[0]=(int)input[0]+(int)input[1];return ServiceResult.Good;};
        folder.AddChild(method);AddPredefinedNode(SystemContext,folder);
    }
}
