using FlowSharp.Connectors.Mqtt;

namespace FlowSharp.Mqtt.Tests;
public sealed class MqttTopicMatcherTests
{
    [Theory]
    [InlineData("sensor//value","sensor/+/value",true)]
    [InlineData("sensor/a/value","sensor/+/value",true)]
    [InlineData("sensor/a/b/value","sensor/+/value",false)]
    [InlineData("sensor","sensor/#",true)]
    [InlineData("sensor/","sensor/#",true)]
    [InlineData("sensor/a/b","sensor/#",true)]
    [InlineData("sensor/","sensor/+",true)]
    [InlineData("sensor","sensor/+",false)]
    [InlineData("/","+/+",true)]
    [InlineData("//","+/+/#",true)]
    [InlineData("/","+",false)]
    [InlineData("$SYS/status","#",false)]
    [InlineData("$SYS/status","+/#",false)]
    [InlineData("$SYS/status","$SYS/#",true)]
    [InlineData("$SYS","$SYS/#",true)]
    [InlineData("a/$SYS/status","+/#",true)]
    [InlineData("Sensor/a","sensor/+",false)]
    [InlineData("plant/🌷","plant/+",true)]
    [InlineData("sensor/a","sensor/a",true)]
    [InlineData("sensor/a/b","sensor/a",false)]
    public void Empty_levels_trailing_hash_reserved_namespace_and_ordinal_matching(string topic,string filter,bool matches)
    {
        MqttConfiguration.ValidateTopic(topic,false);MqttConfiguration.ValidateTopic(filter,true);
        Assert.Equal(matches,MqttTopicMatcher.IsMatch(topic,filter));
    }
}
