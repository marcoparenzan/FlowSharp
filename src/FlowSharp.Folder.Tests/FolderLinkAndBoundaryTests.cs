using FlowSharp.Connectors.Folder;
using FlowSharp.Core;

namespace FlowSharp.Folder.Tests;

public sealed class FolderLinkAndBoundaryTests
{
    [Theory][InlineData(false)][InlineData(true)]
    public async Task Real_file_and_directory_symbolic_links_are_rejected(bool directoryLink)
    {
        using var directory = new TestDirectory(); Directory.CreateDirectory(directory.FilePath("actual"));
        await File.WriteAllTextAsync(directory.FilePath("actual/data.txt"), "original");
        var link = directory.FilePath("symbolic");
        if (directoryLink) Directory.CreateSymbolicLink(link, directory.FilePath("actual"));
        else File.CreateSymbolicLink(link, directory.FilePath("actual/data.txt"));
        try
        {
            var path = directoryLink ? "symbolic/data.txt" : "symbolic";
            foreach (var type in new[] { "folder-read", "folder-write" })
            {
                var context = new TestContext(TestModel.Node(type)); await using var node = TestModel.Create(directory, context); await node.StartAsync();
                await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.OnMessageAsync(TestModel.Message(path)).AsTask());
            }
            Assert.Equal("original", await File.ReadAllTextAsync(directory.FilePath("actual/data.txt")));
        }
        finally { if (directoryLink) Directory.Delete(link); else File.Delete(link); }
    }
    [Fact]
    public async Task Exact_size_boundary_and_cancelled_start()
    {
        using var directory = new TestDirectory();
        var context = new TestContext(TestModel.Node("folder-write", new() { ["root"] = "test", ["maxBytes"] = 3 }));
        await using var node = TestModel.Create(directory, context);
        using var cancelled = new CancellationTokenSource(); cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => node.StartAsync(cancelled.Token).AsTask());
        await node.StartAsync(); await node.OnMessageAsync(TestModel.Message("exact", new TextPayload("123")));
        Assert.Equal(3, new FileInfo(directory.FilePath("exact")).Length);
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.OnMessageAsync(TestModel.Message("over", new TextPayload("1234"))).AsTask());
        Assert.False(File.Exists(directory.FilePath("over")));
    }
    [Fact]
    public async Task Move_between_two_trusted_aliases_updates_metadata()
    {
        using var directory = new TestDirectory(); Directory.CreateDirectory(directory.FilePath("second"));
        await File.WriteAllTextAsync(directory.FilePath("source"), "move");
        var options = new FolderOptions(new Dictionary<string, string> { ["test"] = directory.Root, ["second"] = directory.FilePath("second") });
        var definition = TestModel.Node("folder-move", new() { ["root"] = "test", ["destinationRoot"] = "second", ["destination"] = "dest" });
        var context = new TestContext(definition); var factory = new FolderNodeFactory(TestModel.Flow(definition), options);
        await using var mover = factory.Create(context)!; await mover.StartAsync(); await mover.OnMessageAsync(TestModel.Message("source"));
        Assert.Equal("move", await File.ReadAllTextAsync(directory.FilePath("second/dest")));
        var message = await context.Sent.Reader.ReadAsync(); Assert.Equal("second", message.Properties["folder.root"]!.GetValue<string>()); Assert.Equal("dest", message.Properties["folder.path"]!.GetValue<string>());
    }
}
