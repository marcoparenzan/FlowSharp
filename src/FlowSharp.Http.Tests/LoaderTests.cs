using FlowSharp.Core;
using FlowSharp.Flows;

namespace FlowSharp.Http.Tests;

public sealed class LoaderTests
{
    [Theory]
    [InlineData("Authorization")][InlineData("X-Api-Key")][InlineData("Cookie")]
    public async Task Literal_credentials_are_rejected_without_echoing_them(string header)
    {
        var root=Root();
        var file=Path.Combine(root,"flow.yaml");
        await File.WriteAllTextAsync(file,$"schema: 1\nname: test\nnodes:\n  - id: request\n    type: http-request\n    url: http://localhost/test\n    headers:\n      {header}: private-test-password\n");
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>new FlowLoader(root,root).LoadAsync(file));
        Assert.Equal("HTTP_SECRET",error.Code);Assert.DoesNotContain("private-test-password",error.Message);Assert.Contains("flow.yaml",error.Message);
    }
    [Fact]
    public async Task External_header_secret_and_flat_http_folder_fields_load()
    {
        var root=Root();var file=Path.Combine(root,"flow.yaml");
        await File.WriteAllTextAsync(file,"""
        schema: 1
        name: test
        nodes:
          - id: request
            type: http-request
            url: http://localhost/test
            headers:
              Authorization: ${env:TEST_HTTP_CREDENTIAL}
            maxBodyBytes: 1048576
            followRedirects: false
          - id: in
            type: http-in
            route: /echo
            maxConcurrency: 3
            wires: [[reply]]
          - id: reply
            type: http-response
            statusCode: 201
          - id: watch
            type: folder-watch
            root: test
            stableMs: 200
            rescanMs: 1000
            eventCapacity: 8
          - id: move
            type: folder-move
            root: test
            destination: completed.json
            overwrite: true
        """);
        var flow=await new FlowLoader(root,root,_=>"resolved-test-token").LoadAsync(file);
        Assert.Equal(5,flow.Nodes.Count);
        Assert.Equal("resolved-test-token",flow.Nodes[0].Settings["headers"]!["Authorization"]!.GetValue<string>());
        var error=await Assert.ThrowsAsync<FlowDiagnosticException>(()=>new FlowLoader(root,root,_=>null).LoadAsync(file));
        Assert.Equal("INTERPOLATION",error.Code);
    }
    private static string Root()
    {
        var root=Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\HttpTests",Guid.NewGuid().ToString("N"));Directory.CreateDirectory(root);return root;
    }
}
