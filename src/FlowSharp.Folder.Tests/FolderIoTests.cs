using System.Diagnostics;
using System.Text.Json.Nodes;
using FlowSharp.Core;
using FlowSharp.Connectors.Folder;

namespace FlowSharp.Folder.Tests;

public sealed class FolderIoTests
{
    [Theory][InlineData("text")][InlineData("json")][InlineData("binary")]
    public async Task Real_read_write_roundtrip_over_one_MiB_and_size_limits(string mode)
    {
        using var directory = new TestDirectory(); const int limit = 2 * 1024 * 1024;
        Payload payload = mode switch { "text" => new TextPayload(new string('r', 1024 * 1024 + 300)), "json" => new JsonPayload(new JsonObject { ["big"] = new string('j', 1024 * 1024 + 300) }), _ => new BinaryPayload(new byte[1024 * 1024 + 300]) };
        var writerContext = new TestContext(TestModel.Node("folder-write", new() { ["root"] = "test", ["maxBytes"] = limit }));
        await using var writer = TestModel.Create(directory, writerContext); await writer.StartAsync(); await writer.OnMessageAsync(TestModel.Message("data", payload));
        var readContext = new TestContext(TestModel.Node("folder-read", new() { ["root"] = "test", ["mode"] = mode, ["maxBytes"] = limit }));
        await using var reader = TestModel.Create(directory, readContext); await reader.StartAsync(); await reader.OnMessageAsync(TestModel.Message("data"));
        var result = (await readContext.Sent.Reader.ReadAsync()).Payload;
        if (payload is BinaryPayload b) Assert.Equal(b.Value.ToArray(), ((BinaryPayload)result).Value.ToArray());
        else if (payload is TextPayload t) Assert.Equal(t, result);
        else Assert.True(JsonNode.DeepEquals(((JsonPayload)payload).Value, ((JsonPayload)result).Value));
        await File.WriteAllBytesAsync(directory.FilePath("over"), new byte[limit + 1]);
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => reader.OnMessageAsync(TestModel.Message("over")).AsTask());
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => writer.OnMessageAsync(TestModel.Message("overwrite", new BinaryPayload(new byte[limit + 1]))).AsTask());
        Assert.False(File.Exists(directory.FilePath("overwrite"))); Assert.Empty(Directory.GetFiles(directory.Root, ".flowsharp-*"));
    }
    [Fact]
    public async Task Atomic_replace_no_overwrite_failure_cleanup_and_cancellation()
    {
        using var directory = new TestDirectory(); await File.WriteAllTextAsync(directory.FilePath("a"), "old");
        var context = new TestContext(TestModel.Node("folder-write")); await using var writer = TestModel.Create(directory, context); await writer.StartAsync();
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => writer.OnMessageAsync(TestModel.Message("a")).AsTask()); Assert.Equal("old", await File.ReadAllTextAsync(directory.FilePath("a")));
        var replacingContext = new TestContext(TestModel.Node("folder-write", new() { ["root"] = "test", ["overwrite"] = true }));
        await using var replacing = TestModel.Create(directory, replacingContext); await replacing.StartAsync(); await replacing.OnMessageAsync(TestModel.Message("a", new TextPayload("new")));
        Assert.Equal("new", await File.ReadAllTextAsync(directory.FilePath("a")));
        using var cancelled = new CancellationTokenSource(); cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => replacing.OnMessageAsync(TestModel.Message("a"), cancelled.Token).AsTask());
        Assert.Equal("new", await File.ReadAllTextAsync(directory.FilePath("a"))); Assert.Empty(Directory.GetFiles(directory.Root, ".flowsharp-*"));
        await replacing.DisposeAsync(); await replacing.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => replacing.StartAsync().AsTask());
    }
    [Theory][InlineData("text")][InlineData("json")]
    public async Task Invalid_utf8_or_json_and_missing_files_become_diagnostics(string mode)
    {
        using var directory = new TestDirectory(); await File.WriteAllBytesAsync(directory.FilePath("bad"), mode == "json" ? "not-json"u8.ToArray() : [255]);
        var context = new TestContext(TestModel.Node("folder-read", new() { ["root"] = "test", ["mode"] = mode }));
        await using var reader = TestModel.Create(directory, context); await reader.StartAsync();
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => reader.OnMessageAsync(TestModel.Message("bad")).AsTask());
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => reader.OnMessageAsync(TestModel.Message("deleted")).AsTask());
    }
    [Fact]
    public async Task All_reparse_ancestors_rejected_for_roots_read_write_move_and_recursive_watch()
    {
        using var directory = new TestDirectory(); Directory.CreateDirectory(directory.FilePath("actual")); await File.WriteAllTextAsync(directory.FilePath("actual/secret.txt"), "secret");
        var link = directory.FilePath("link");
        if (OperatingSystem.IsWindows())
        {
            using var process = Process.Start(new ProcessStartInfo("cmd.exe", $"/c mklink /J \"{link}\" \"{directory.FilePath("actual")}\"") { CreateNoWindow = true, UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true })!;
            await process.WaitForExitAsync(); Assert.Equal(0, process.ExitCode);
        }
        else Directory.CreateSymbolicLink(link, directory.FilePath("actual"));
        try
        {
            Assert.Throws<UnauthorizedAccessException>(() => new FolderOptions(new Dictionary<string, string> { ["test"] = link }));
            Assert.Throws<UnauthorizedAccessException>(() => new FolderOptions(new Dictionary<string, string> { ["test"] = Path.Combine(link, "nested") }));
            foreach (var type in new[] { "folder-read", "folder-write", "folder-move" })
            {
                var context = new TestContext(TestModel.Node(type)); await using var node = TestModel.Create(directory, context); await node.StartAsync();
                var message = TestModel.Message("link/secret.txt"); message.Properties["folder.destination"] = "moved";
                await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.OnMessageAsync(message).AsTask());
            }
            await File.WriteAllTextAsync(directory.FilePath("source"), "source");
            var moveContext = new TestContext(TestModel.Node("folder-move")); await using var mover = TestModel.Create(directory, moveContext); await mover.StartAsync();
            var move = TestModel.Message("source"); move.Properties["folder.destination"] = "link/new";
            await Assert.ThrowsAsync<FlowDiagnosticException>(() => mover.OnMessageAsync(move).AsTask());
            Assert.Equal("secret", await File.ReadAllTextAsync(directory.FilePath("actual/secret.txt"))); Assert.False(File.Exists(directory.FilePath("actual/new")));
            var settings = TestModel.WatchSettings(); settings["recursive"] = true;
            var watchContext = new TestContext(TestModel.Node("folder-watch", settings)); await using var watcher = TestModel.Create(directory, watchContext); await watcher.StartAsync();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10)); var observed = await TestModel.Next(watchContext, Path.Combine("actual", "secret.txt"), deadline.Token);
            Assert.DoesNotContain("link", observed.Properties["folder.path"]!.GetValue<string>());
            await watcher.DisposeAsync();
            while (watchContext.Received.Reader.TryRead(out var extra)) Assert.DoesNotContain("link", extra.Properties["folder.path"]!.GetValue<string>());
        }
        finally { Directory.Delete(link); }
    }
}
