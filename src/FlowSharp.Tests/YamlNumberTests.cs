using FlowSharp.Flows;

namespace FlowSharp.Tests;

// Connectors read numeric settings with GetValue<int>(), GetValue<double>() and so on: a number loaded from YAML
// must answer any numeric type that can hold it, as a number parsed from JSON does.
public sealed class YamlNumberTests : IDisposable
{
    private readonly string root = Path.Combine(Path.GetPathRoot(AppContext.BaseDirectory)!, "Dev", "BuildArtifacts", "FlowSharp", "YamlNumberTests", Guid.NewGuid().ToString("N"));
    public YamlNumberTests() => Directory.CreateDirectory(root);
    public void Dispose() { /* Retain generated evidence under BuildArtifacts. */ }

    [Fact]
    public async Task Yaml_numbers_can_be_read_as_any_numeric_type_that_holds_them()
    {
        await File.WriteAllTextAsync(Path.Combine(root, "flow.yaml"), """
            schema: 1
            name: numbers
            nodes:
              - { id: n, type: debug, settings: { whole: 250, negative: -3, big: 5000000000, real: 1.5, quoted: '250', list: [7] } }
            """);
        var settings = (await new FlowLoader(root, root).LoadAsync("flow.yaml")).Nodes.Single().Settings;

        Assert.Equal(250, settings["whole"]!.GetValue<int>());
        Assert.Equal(250L, settings["whole"]!.GetValue<long>());
        Assert.Equal(250u, settings["whole"]!.GetValue<uint>());
        Assert.Equal(250d, settings["whole"]!.GetValue<double>());
        Assert.Equal(-3, settings["negative"]!.GetValue<int>());
        Assert.Equal(5000000000L, settings["big"]!.GetValue<long>());
        Assert.False(settings["big"]!.AsValue().TryGetValue<int>(out _));
        Assert.Equal(1.5d, settings["real"]!.GetValue<double>());
        Assert.Equal(1.5f, settings["real"]!.GetValue<float>());
        Assert.False(settings["real"]!.AsValue().TryGetValue<long>(out _));
        Assert.Equal("250", settings["quoted"]!.GetValue<string>());
        Assert.Equal(7, settings["list"]![0]!.GetValue<int>());
    }
}
