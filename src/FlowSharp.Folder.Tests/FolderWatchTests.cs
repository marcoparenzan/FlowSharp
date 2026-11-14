using System.Text.Json.Nodes;
using System.Threading.Channels;
using FlowSharp.Connectors.Folder;
using FlowSharp.Core;
using FlowSharp.Runtime;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowSharp.Folder.Tests;

public sealed class FolderWatchTests
{
    [Fact]
    public async Task Real_watch_read_FlowRuntime_transform_atomic_write_move()
    {
        using var directory = new TestDirectory(); Directory.CreateDirectory(directory.FilePath("in"));
        var watchSettings = TestModel.WatchSettings(); watchSettings["path"] = "in";
        var flow = TestModel.Flow(TestModel.Node("folder-watch", watchSettings, "watch", "read"),
            TestModel.Node("folder-read", null, "read", "transform"), TestModel.Node("test-transform", new(), "transform", "write"),
            TestModel.Node("folder-write", new() { ["root"] = "test", ["path"] = "out/result.txt", ["overwrite"] = true }, "write", "move"),
            TestModel.Node("folder-move", new() { ["root"] = "test", ["destination"] = "archive/result.txt", ["overwrite"] = true }, "move", "done"), TestModel.Node("debug", new(), "done"));
        var factory = new FolderNodeFactory(flow, directory.Options);
        await using var runtime = new FlowRuntime(flow, new UnusedEngine(), NullLoggerFactory.Instance,
            overrideFactory: c => c.Definition.Type == "test-transform" ? new TransformNode(c) : factory.Create(c));
        var complete = new TaskCompletionSource<FlowMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        runtime.DebugMessage += (_, m) => complete.TrySetResult(m);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15)); var ct = deadline.Token;
        await runtime.StartAsync(ct);
        await File.WriteAllTextAsync(directory.FilePath("in/input.txt"), "rose");
        var final = await complete.Task.WaitAsync(ct); await runtime.DrainAsync(ct);
        Assert.Equal("ROSE!", await File.ReadAllTextAsync(directory.FilePath("archive/result.txt"), ct));
        Assert.Equal("archive/result.txt", final.Properties["folder.path"]!.GetValue<string>());
        Assert.False(File.Exists(directory.FilePath("out/result.txt"))); Assert.Equal(0, runtime.DroppedCount);
        Assert.Empty(Directory.GetFiles(directory.FilePath("out"), ".flowsharp-*"));
    }
    [Fact]
    public async Task Slow_writes_are_stable_readable_and_glob_filters_before_emission_then_changed_and_rename()
    {
        using var directory = new TestDirectory(); var context = new TestContext(TestModel.Node("folder-watch", TestModel.WatchSettings()));
        await using var watch = TestModel.Create(directory, context); await watch.StartAsync(); await watch.StartAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15)); var ct = deadline.Token;
        await File.WriteAllTextAsync(directory.FilePath("ignore.bin"), "ignored", ct);
        await using (var slow = new FileStream(directory.FilePath("slow.txt"), FileMode.Create, FileAccess.Write, FileShare.Read))
        {
            for (var i = 0; i < 6; i++)
            {
                await slow.WriteAsync(new byte[200000], ct); await slow.FlushAsync(ct); await Task.Delay(70, ct);
                Assert.False(context.Received.Reader.TryPeek(out _));
            }
        }
        var created = await TestModel.Next(context, "slow.txt", ct); Assert.Equal(1200000, created.Properties["folder.size"]!.GetValue<long>());
        await File.AppendAllTextAsync(directory.FilePath("slow.txt"), "change", ct);
        var changed = await TestModel.Next(context, "slow.txt", ct); Assert.Equal("changed", changed.Properties["folder.event"]!.GetValue<string>());
        File.Move(directory.FilePath("slow.txt"), directory.FilePath("renamed.txt"));
        var renamed = await TestModel.Next(context, "renamed.txt", ct);
        Assert.Equal("renamed", renamed.Properties["folder.event"]!.GetValue<string>()); Assert.Equal("slow.txt", renamed.Properties["folder.oldPath"]!.GetValue<string>());
        await watch.DisposeAsync(); await watch.DisposeAsync();
        while (context.Received.Reader.TryRead(out _)) { }
        await File.WriteAllTextAsync(directory.FilePath("after.txt"), "no event", ct); await Task.Delay(250, ct); Assert.False(context.Received.Reader.TryRead(out _));
    }
    [Fact]
    public async Task Watcher_loss_recreates_and_rescans_existing_files_without_hints()
    {
        using var directory = new TestDirectory(); var context = new TestContext(TestModel.Node("folder-watch", TestModel.WatchSettings()));
        var settings = new FolderNodeSettings("test", directory.Root, null, "folder.path", directory.Root, "test", null, "folder.destination", "text", 2000000, false, "*.txt", false, 40, 80, 20, 30, 2);
        var watch = new FolderWatch(context, settings); using var stop = new CancellationTokenSource(); var run = watch.RunAsync(stop.Token);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10)); var ct = deadline.Token;
        await File.WriteAllTextAsync(directory.FilePath("initial.txt"), "existing", ct); await TestModel.Next(context, "initial.txt", ct);
        watch.SimulateSilentWatcherLoss();
        await File.WriteAllTextAsync(directory.FilePath("silent.txt"), "no OS events", ct);
        var silent = await TestModel.Next(context, "silent.txt", ct);
        Assert.Equal("created", silent.Properties["folder.event"]!.GetValue<string>());
        watch.SimulateWatcherLoss();
        while (!(await context.States.Reader.ReadAsync(ct)).StartsWith("FOLDER_WATCH_LOST", StringComparison.Ordinal)) { }
        await File.WriteAllTextAsync(directory.FilePath("recovered.txt"), "recovered", ct); await TestModel.Next(context, "recovered.txt", ct);
        await stop.CancelAsync(); await run.WaitAsync(ct);
    }
    [Fact]
    public async Task Bounded_event_overflow_warns_and_recovers_after_blocked_mailbox_and_dispose_cancels()
    {
        using var directory = new TestDirectory(); var settings = TestModel.WatchSettings(); settings["eventCapacity"] = 1;
        var context = new TestContext(TestModel.Node("folder-watch", settings));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var delivered = Channel.CreateUnbounded<FlowMessage>();
        context.Receive = async (m, ct) => { if (m.Properties["folder.path"]!.GetValue<string>() == "block.txt") { entered.TrySetResult(); await release.Task.WaitAsync(ct); } await delivered.Writer.WriteAsync(m, ct); };
        await using var node = TestModel.Create(directory, context); await node.StartAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15)); var token = deadline.Token;
        await File.WriteAllTextAsync(directory.FilePath("block.txt"), "block", token); await entered.Task.WaitAsync(token);
        for (var i = 0; i < 20; i++) await File.WriteAllTextAsync(directory.FilePath($"file{i}.txt"), "persistent", token);
        // Leave time for actual OS callbacks while source acceptance is blocked.
        await Task.Delay(200, token); release.TrySetResult();
        var seen = new HashSet<string>(); while (seen.Count < 21) seen.Add((await delivered.Reader.ReadAsync(token)).Properties["folder.path"]!.GetValue<string>());
        var warned = false; while (context.States.Reader.TryRead(out var status)) warned |= status.StartsWith("FOLDER_WATCH_OVERFLOW", StringComparison.Ordinal); Assert.True(warned);
        await node.DisposeAsync();
        var blocked = new TestContext(TestModel.Node("folder-watch", TestModel.WatchSettings()));
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        blocked.Receive = async (_, ct) => { secondEntered.TrySetResult(); await Task.Delay(Timeout.Infinite, ct); };
        await using var second = TestModel.Create(directory, blocked); await second.StartAsync(); await secondEntered.Task.WaitAsync(token);
        await second.DisposeAsync().AsTask().WaitAsync(token);
    }
    [Fact]
    public async Task Deletion_after_watch_before_read_is_diagnostic_and_during_read_sharing_is_safe()
    {
        using var directory = new TestDirectory(); var context = new TestContext(TestModel.Node("folder-watch", TestModel.WatchSettings()));
        await using var watch = TestModel.Create(directory, context); await watch.StartAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await File.WriteAllTextAsync(directory.FilePath("deleted.txt"), "gone"); var observed = await TestModel.Next(context, "deleted.txt", deadline.Token);
        File.Delete(directory.FilePath("deleted.txt"));
        var readerContext = new TestContext(TestModel.Node("folder-read")); await using var reader = TestModel.Create(directory, readerContext); await reader.StartAsync();
        await Assert.ThrowsAsync<FlowDiagnosticException>(() => reader.OnMessageAsync(observed).AsTask());
        await File.WriteAllBytesAsync(directory.FilePath("large"), new byte[8 * 1024 * 1024]);
        using (var held = new FileStream(directory.FilePath("large"), FileMode.Open, FileAccess.Read, FileShare.Read))
        {
            if (OperatingSystem.IsWindows()) Assert.Throws<IOException>(() => File.Delete(directory.FilePath("large")));
            await reader.OnMessageAsync(TestModel.Message("large"));
        }
        File.Delete(directory.FilePath("large"));
    }
    private sealed class UnusedEngine : IScriptEngine
    {
        public string Language => "test";
        public ValueTask<IScriptNode> CompileAsync(NodeDefinition definition, INodeContext context, CancellationToken ct = default) => throw new NotSupportedException();
    }
    private sealed class TransformNode(INodeContext context) : INode
    {
        public ValueTask StartAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask OnMessageAsync(FlowMessage message, CancellationToken ct = default) => context.SendAsync(0, message with { Payload = new TextPayload(((TextPayload)message.Payload).Value.ToUpperInvariant() + "!") }, ct);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
