using System.Globalization;
using System.Text.Json.Nodes;
using FlowSharp.Core;

namespace FlowSharp.Connectors.Mqtt;

public static class MqttConfiguration
{
    public static MqttSettings Parse(ConnectionDefinition definition,string pkiRoot)
    {
        try
        {
            if(definition.Type!="mqtt") throw new ArgumentException();
            var s=definition.Settings;
            if(s.Any(p=>!MqttSchemas.ConnectionSettings.Any(field=>field.Name==p.Key))) throw new ArgumentException();
            if(s["tls"] is not null && s["tls"] is not JsonObject && s["tls"] is not JsonValue) throw new ArgumentException();
            if(s["will"] is not null && s["will"] is not JsonObject) throw new ArgumentException();
            var tls=s["tls"] is JsonObject map ? map : new JsonObject();
            if(tls.Any(p=>!MqttSchemas.TlsSettings.Any(field=>field.Name==p.Key)))throw new ArgumentException();
            var enabled=s["tls"] is JsonValue v ? v.GetValue<bool>() : tls["enabled"]?.GetValue<bool>() ?? false;
            var protocol=Text(s,"protocol") ?? "3.1.1";
            if(protocol is not ("3.1.1" or "5")) throw new ArgumentException();
            var host=Text(s,"host") ?? throw new ArgumentException();
            if(string.IsNullOrWhiteSpace(host) || host.Any(char.IsWhiteSpace) || host.Any(char.IsControl) || host.Contains("://",StringComparison.Ordinal)) throw new ArgumentException();
            var port=Number(s,"port",enabled?8883:1883);if(port is <1 or >65535) throw new ArgumentException();
            MqttPublication? will=null;
            if(s["will"] is JsonObject w)
            {
                if(w.Any(p=>!MqttSchemas.WillSettings.Any(field=>field.Name==p.Key)))throw new ArgumentException();
                var topic=Text(w,"topic") ?? throw new ArgumentException();ValidateTopic(topic,false);
                var encode=Text(w,"encode") ?? "text";
                var payload=encode switch {"text"=>System.Text.Encoding.UTF8.GetBytes(Text(w,"payload") ?? ""),"binary"=>Convert.FromBase64String(Text(w,"payload") ?? ""),"json"=>System.Text.Encoding.UTF8.GetBytes(w["payload"]?.ToJsonString() ?? "null"),_=>throw new ArgumentException()};
                var qos=Number(w,"qos",0);ValidateQos(qos);will=new(topic,payload,qos,w["retain"]?.GetValue<bool>() ?? false);
            }
            var keepAlive=Number(s,"keepAlive",15);var timeout=Number(s,"timeoutMs",5000);if(keepAlive is <1 or >65535 || timeout<1)throw new ArgumentException();
            var clean=s["cleanSession"]?.GetValue<bool>() ?? true;
            var expiry=s["sessionExpirySeconds"] is null ? 0u : uint.Parse(s["sessionExpirySeconds"]!.ToJsonString(),NumberStyles.None,CultureInfo.InvariantCulture);if(protocol=="3.1.1" && expiry!=0)throw new ArgumentException();
            var cert=CertificatePath(Text(tls,"clientCertificateFile"),pkiRoot);
            var ca=CertificatePath(Text(tls,"caFile"),pkiRoot);
            if(!enabled && (cert is not null || ca is not null))throw new ArgumentException();
            var username=Text(s,"username");var password=Text(s,"password");
            if(password is not null && username is null)throw new ArgumentException();
            var certificatePassword=Text(tls,"clientCertificatePassword");
            if(certificatePassword is not null && (cert is null || !enabled))throw new ArgumentException();
            var clientId=Text(s,"clientId") ?? "flowsharp-"+Guid.NewGuid().ToString("N");
            if(string.IsNullOrWhiteSpace(clientId) || clientId.Any(char.IsControl))throw new ArgumentException();
            return new() {Name=definition.Name,Host=host,Port=port,Protocol=protocol,ClientId=clientId,
                Username=username,Password=password,Tls=enabled,CaFile=ca,ClientCertificateFile=cert,ClientCertificatePassword=certificatePassword,
                KeepAliveSeconds=keepAlive,TimeoutMs=timeout,CleanSession=clean,SessionExpirySeconds=expiry,Will=will,Source=definition.Source};
        }
        catch(Exception e) when(e is ArgumentException or InvalidOperationException or FormatException or IOException or UnauthorizedAccessException or OverflowException)
        {throw new FlowDiagnosticException(definition.Source,"MQTT_CONFIG","Invalid MQTT settings or confined certificate path (details suppressed).");}
    }
    public static string? Text(JsonObject settings,string name)=>settings[name] is null?null:settings[name]!.GetValue<string>();
    public static int Number(JsonObject settings,string name,int fallback)=>settings[name] is null?fallback:int.Parse(settings[name]!.ToJsonString(),CultureInfo.InvariantCulture);
    public static void ValidateQos(int qos) {if(qos is <0 or >2)throw new ArgumentException("QoS must be 0, 1 or 2.");}
    public static void ValidateTopic(string topic,bool filter)
    {
        if(string.IsNullOrEmpty(topic) || topic.Contains('\0') || new System.Text.UTF8Encoding(false,true).GetByteCount(topic)>65535)throw new ArgumentException("Invalid MQTT topic.");
        var parts=topic.Split('/');
        for(var i=0;i<parts.Length;i++)
        {
            var p=parts[i];if(!filter && (p.Contains('+')||p.Contains('#')))throw new ArgumentException("Publish topic cannot contain wildcards.");
            if(filter && ((p.Contains('+')&&p!="+") || (p.Contains('#')&&(p!="#"||i!=parts.Length-1))))throw new ArgumentException("Invalid MQTT filter.");
        }
        if(filter && topic.StartsWith("$share/",StringComparison.Ordinal))throw new ArgumentException("Shared subscription filters are not supported in this gate.");
    }
    private static string? CertificatePath(string? path,string root)
    {
        if(path is null)return null;
        var basePath=Path.GetFullPath(root).TrimEnd(Path.DirectorySeparatorChar)+Path.DirectorySeparatorChar;
        var full=Path.GetFullPath(path,basePath);
        if(!full.StartsWith(basePath,OperatingSystem.IsWindows()?StringComparison.OrdinalIgnoreCase:StringComparison.Ordinal))throw new ArgumentException();
        if(!File.Exists(full))throw new ArgumentException();
        for(string? p=full;p is not null;p=Path.GetDirectoryName(p))
        {if((File.GetAttributes(p)&FileAttributes.ReparsePoint)!=0)throw new ArgumentException();}
        return full;
    }
}
