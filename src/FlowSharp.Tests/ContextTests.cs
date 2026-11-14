using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Tests;

public sealed class ContextTests
{
    [Fact]
    public async Task CloneOnGetSetAndFallbackIncludingExplicitNull()
    {
        var store = new ContextStore();
        var input = new JsonObject { ["nested"] = new JsonObject { ["v"] = 1 } };
        await store.SetAsync("value", input);
        input["nested"]!["v"] = 2;
        var read = store.Get("value")!;
        read["nested"]!["v"] = 3;
        Assert.Equal(1, store.Get("value")!["nested"]!["v"]!.GetValue<int>());
        var fallback = new JsonObject { ["v"] = 4 };
        store.Get("absent", fallback)!["v"] = 5;
        Assert.Equal(4, fallback["v"]!.GetValue<int>());
        await store.SetAsync("nil", null);
        Assert.Null(store.Get("nil", fallback));
    }

    [Fact]
    public async Task ConcurrentAtomicCommitsPersistEveryKeyAndLeaveNoTemporaryFiles()
    {
        var directory = TemporaryDirectory();
        try
        {
            var file = Path.Combine(directory, "context.json");
            var store = new ContextStore(file);
            await store.InitializeAsync();
            await Task.WhenAll(Enumerable.Range(0, 100).Select(n => Task.Run(async () =>
                await store.SetAsync("key/" + n, new JsonObject { ["value"] = n, ["items"] = new JsonArray(n, n + 1) }))));
            var restart = new ContextStore(file);
            await restart.InitializeAsync();
            for (var n = 0; n < 100; n++)
                Assert.Equal(n, restart.Get("key/" + n)!["value"]!.GetValue<int>());
            Assert.Single(Directory.GetFiles(directory));
            Assert.IsType<JsonObject>(JsonNode.Parse(await File.ReadAllTextAsync(file)));
            using var cancelled = new CancellationTokenSource();
            cancelled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await store.SetAsync("cancelled", JsonValue.Create(1), cancelled.Token));
            Assert.Null(store.Get("cancelled"));
            Assert.Single(Directory.GetFiles(directory));
        }
        finally { /* Retain generated evidence under BuildArtifacts. */ }
    }

    [Fact]
    public async Task RuntimeScopesRestartIsolationAndSafeHashedNames()
    {
        var directory = TemporaryDirectory();
        try
        {
            const string unsafeNode = "../CON:<bad>|?*\\name";
            var first = await CaptureScopes(directory, "../flow:one", [unsafeNode, "second"]);
            await first[unsafeNode].Node.SetAsync("value", JsonValue.Create(11));
            await first[unsafeNode].Flow.SetAsync("value", JsonValue.Create(22));
            await first[unsafeNode].Global.SetAsync("value", JsonValue.Create(33));
            Assert.Null(first["second"].Node.Get("value"));
            Assert.Equal(22, first["second"].Flow.Get("value")!.GetValue<int>());
            var restart = await CaptureScopes(directory, "../flow:one", [unsafeNode, "second"]);
            Assert.Equal(11, restart[unsafeNode].Node.Get("value")!.GetValue<int>());
            Assert.Equal(22, restart[unsafeNode].Flow.Get("value")!.GetValue<int>());
            Assert.Equal(33, restart[unsafeNode].Global.Get("value")!.GetValue<int>());
            var anotherFlow = await CaptureScopes(directory, "other", [unsafeNode]);
            Assert.Null(anotherFlow[unsafeNode].Node.Get("value"));
            Assert.Null(anotherFlow[unsafeNode].Flow.Get("value"));
            Assert.Equal(33, anotherFlow[unsafeNode].Global.Get("value")!.GetValue<int>());
            var files = Directory.GetFiles(directory, "*", SearchOption.AllDirectories);
            Assert.Equal(3, files.Length);
            Assert.All(files, file =>
            {
                var relative = Path.GetRelativePath(directory, file);
                Assert.DoesNotContain("..", relative);
                Assert.DoesNotContain("CON", relative);
                if (Path.GetFileName(file) != "global.json") Assert.Matches("^[A-F0-9]{64}\\.json$", Path.GetFileName(file));
            });
        }
        finally { /* Retain generated evidence under BuildArtifacts. */ }
    }

    [Fact]
    public async Task InvalidPersistenceFailsRatherThanSilentlyErasingState()
    {
        var directory = TemporaryDirectory();
        try
        {
            var file = Path.Combine(directory, "bad.json");
            await File.WriteAllTextAsync(file, "[]");
            var store = new ContextStore(file);
            Assert.Throws<InvalidOperationException>(() => store.Get("key"));
            await Assert.ThrowsAsync<InvalidDataException>(async () => await store.InitializeAsync());
            Assert.Equal("[]", await File.ReadAllTextAsync(file));
        }
        finally { /* Retain generated evidence under BuildArtifacts. */ }
    }

    [Fact]
    public async Task PersistenceFailureDoesNotCommitMemory()
    {
        var directory = TemporaryDirectory();
        try
        {
            var file = Path.Combine(directory, "context.json");
            var store = new ContextStore(file);
            await store.InitializeAsync();
            await store.SetAsync("v", JsonValue.Create(1));
            File.Move(file, file + ".retained-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(file); // makes atomic replacement fail deterministically on Windows and Unix
            var failure = await Record.ExceptionAsync(async () => await store.SetAsync("v", JsonValue.Create(2)));
            Assert.True(failure is IOException or UnauthorizedAccessException);
            Assert.Equal(1, store.Get("v")!.GetValue<int>());
            Assert.Single(Directory.GetFiles(directory, "*.tmp")); // Failed staging is retained, not deleted.
        }
        finally { /* Retain generated evidence under BuildArtifacts. */ }
    }

    private static string TemporaryDirectory()
    {
        var directory = Path.Combine(@"D:\Dev\BuildArtifacts\FlowSharp\context-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory); return directory;
    }

    private static async Task<Dictionary<string, ContextScopes>> CaptureScopes(string root, string flowName, string[] ids)
    {
        var result = new Dictionary<string, ContextScopes>();
        await using var runtime = new FlowRuntime(RuntimeTestSupport.Flow(ids.Select(id => RuntimeTestSupport.Node(id, "fake")).ToArray(), flowName),
            new TestScriptEngine(), NullLoggerFactory.Instance, root, context =>
            {
                result[context.Definition.Id] = context.Context;
                return new TestNode((_, _) => ValueTask.CompletedTask);
            });
        await runtime.StartAsync();
        return result;
    }
}
