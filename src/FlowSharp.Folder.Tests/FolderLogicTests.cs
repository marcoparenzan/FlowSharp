using System.Text.Json.Nodes;
using FlowSharp.Connectors.Folder;
using FlowSharp.Core;

namespace FlowSharp.Folder.Tests;

public sealed class FolderLogicTests
{
    [Fact]
    public void Fake_clock_debounce_size_changes_duplicate_suppression_and_deletion()
    {
        var tracker = new FolderObservationTracker(TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(100));
        var now = DateTimeOffset.UnixEpoch;
        tracker.Observe("a", new(1, 1), now, "created");
        Assert.False(tracker.Ready("a", now.AddMilliseconds(99), out _, out _));
        tracker.Observe("a", new(2, 2), now.AddMilliseconds(80), "changed");
        Assert.False(tracker.Ready("a", now.AddMilliseconds(150), out _, out _));
        Assert.True(tracker.Ready("a", now.AddMilliseconds(181), out var kind, out _)); Assert.Equal("changed", kind);
        tracker.Delivered("a");
        tracker.Observe("a", new(2, 2), now.AddSeconds(1), "changed");
        Assert.False(tracker.Ready("a", now.AddSeconds(2), out _, out _));
        tracker.RemoveMissing(new HashSet<string>());
        tracker.Observe("a", new(2, 2), now.AddSeconds(3), "renamed", "old");
        Assert.True(tracker.Ready("a", now.AddSeconds(4), out kind, out var old)); Assert.Equal("renamed", kind); Assert.Equal("old", old);
    }
    [Theory]
    [InlineData("../outside")][InlineData("sub/../../outside")][InlineData("sub\\..\\outside")]
    [InlineData("/absolute")][InlineData("C:\\absolute")][InlineData("file:stream")][InlineData("CON.txt")]
    [InlineData("trailing.")][InlineData("trailing ")][InlineData("a\0b")][InlineData("a?b")]
    public async Task Rejects_configured_and_untrusted_message_paths(string path)
    {
        using var directory = new TestDirectory();
        var configured = TestModel.Node("folder-read", new() { ["root"] = "test", ["path"] = path });
        Assert.Throws<FlowDiagnosticException>(() => new FolderNodeFactory(TestModel.Flow(configured), directory.Options));
        var context = new TestContext(TestModel.Node("folder-write")); await using var node = TestModel.Create(directory, context);
        await node.StartAsync();
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.OnMessageAsync(TestModel.Message(path)).AsTask());
        Assert.Empty(Directory.GetFileSystemEntries(directory.Root));
    }
    [Theory][InlineData("root", "missing")][InlineData("mode", "xml")][InlineData("glob", "sub/*.txt")][InlineData("path", "../x")]
    public void Invalid_schema_diagnosed_at_source(string key, string value)
    {
        using var directory = new TestDirectory(); var settings = new JsonObject { ["root"] = "test", [key] = value };
        var error = Assert.Throws<FlowDiagnosticException>(() => new FolderNodeFactory(TestModel.Flow(TestModel.Node("folder-read", settings)), directory.Options));
        Assert.Equal("FOLDER_CONFIG", error.Code);
    }
    [Fact]
    public void Trusted_roots_also_reject_traversal_and_require_absolute_existing_directory()
    {
        using var directory = new TestDirectory();
        Assert.ThrowsAny<ArgumentException>(() => new FolderOptions(new Dictionary<string, string> { ["a"] = "relative" }));
        Assert.ThrowsAny<ArgumentException>(() => new FolderOptions(new Dictionary<string, string> { ["a"] = directory.Root + "\\..\\other" }));
        Assert.Throws<DirectoryNotFoundException>(() => new FolderOptions(new Dictionary<string, string> { ["a"] = directory.FilePath("missing") }));
        var factory = new FolderNodeFactory(TestModel.Flow(), directory.Options);
        Assert.Null(factory.Create(new TestContext(TestModel.Node("http-request"))));
    }
    [Fact]
    public async Task Destination_property_is_untrusted_and_can_be_configured()
    {
        using var directory = new TestDirectory(); await File.WriteAllTextAsync(directory.FilePath("source"), "keep");
        var context = new TestContext(TestModel.Node("folder-move", new() { ["root"] = "test", ["destinationProperty"] = "target" }));
        await using var node = TestModel.Create(directory, context); await node.StartAsync();
        var message = TestModel.Message("source"); message.Properties["target"] = "../escape";
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => node.OnMessageAsync(message).AsTask()); Assert.True(File.Exists(directory.FilePath("source")));
        message.Properties["target"] = "nested/rose 🌹 [1] #.txt";
        await node.OnMessageAsync(message); Assert.Equal("keep", await File.ReadAllTextAsync(directory.FilePath("nested/rose 🌹 [1] #.txt")));
        Assert.Equal("nested/rose 🌹 [1] #.txt", (await context.Sent.Reader.ReadAsync()).Properties["folder.path"]!.GetValue<string>());
    }
}
