namespace FlowSharp.Connectors.Mqtt;

/// <summary>Local matching of validated ordinary MQTT filters. Plus matches one level, including an empty level.</summary>
internal static class MqttTopicMatcher
{
    public static bool IsMatch(string topic,string filter)
    {
        if(string.IsNullOrEmpty(topic)||string.IsNullOrEmpty(filter))return false;
        // Wildcards at the first level never select the reserved dollar-prefixed namespace.
        if(topic[0]=='$' && (filter[0]=='+' || filter[0]=='#'))return false;
        var levels=topic.Split('/');var filters=filter.Split('/');var level=0;
        for(var index=0;index<filters.Length;index++)
        {
            var expected=filters[index];
            if(expected=="#")return index==filters.Length-1;
            if(level>=levels.Length)return false;
            if(expected!="+" && !string.Equals(expected,levels[level],StringComparison.Ordinal))return false;
            level++;
        }
        return level==levels.Length;
    }
}
