//! Plugins (`temporal.Plugin`) on a client and its workers: the client hook's options, and,
//! against a dev server, a worker hook's interceptor and the run wrapper.

const std = @import("std");
const activity = @import("activity.zig");
const client_mod = @import("client.zig");
const interceptor = @import("interceptor.zig");
const log_mod = @import("log.zig");
const testing_mod = @import("testing.zig");
const worker_mod = @import("worker.zig");
const workflow = @import("workflow.zig");
const Plugin = @import("Plugin.zig");
const Allocator = std.mem.Allocator;

const testing = std.testing;

/// Sets the client's identity, allocated from the hook's arena, and records its hooks.
const Renaming = struct {
    seen_plugins: usize = 0,
    calls: usize = 0,

    fn configureClient(ptr: ?*anyopaque, arena: Allocator, options: *client_mod.Options) Plugin.ConfigureError!void {
        const r: *Renaming = @ptrCast(@alignCast(ptr.?));
        r.calls += 1;
        r.seen_plugins = options.plugins.len;
        options.identity = try std.fmt.allocPrint(arena, "{s}-plugged", .{options.identity});
        // Changing the list has no effect.
        options.plugins = &.{};
    }

    fn plugin(r: *Renaming) Plugin {
        return .{ .name = "renaming", .version = "1.2.3", .ptr = r, .configureClient = configureClient };
    }
};

fn refuseClient(_: ?*anyopaque, _: Allocator, _: *client_mod.Options) Plugin.ConfigureError!void {
    return error.InvalidOptions;
}

test "a client plugin changes the options before the client checks them, in order, and the client keeps a copy of the list" {
    var renaming: Renaming = .{};
    var name_buf = "second".*;
    const plugins = [_]Plugin{
        renaming.plugin(),
        .{ .name = &name_buf, .version = "0.1.0" },
        renaming.plugin(),
    };
    var c = try client_mod.Client.init(testing.allocator, testing.io, .{
        .host_port = "127.0.0.1:1",
        .identity = "me",
        .core_log_level = null,
        .plugins = &plugins,
    });
    defer c.close();
    // Both copies of the plugin ran, each on what the one before it left.
    try testing.expectEqual(@as(usize, 2), renaming.calls);
    try testing.expectEqual(@as(usize, 3), renaming.seen_plugins);
    try testing.expectEqualStrings("me-plugged-plugged", c.identity);

    name_buf = "change".*;
    try testing.expectEqual(@as(usize, 3), c.plugins.len);
    try testing.expectEqualStrings("renaming", c.plugins[0].name);
    try testing.expectEqualStrings("1.2.3", c.plugins[0].version);
    try testing.expectEqualStrings("second", c.plugins[1].name);
    try testing.expectEqualStrings("0.1.0", c.plugins[1].version);

    // A client made from it shares the copy, which outlives the first client.
    var other = try c.forNamespace("elsewhere");
    defer other.close();
    try testing.expectEqualStrings("me-plugged-plugged", other.identity);
    try testing.expectEqualStrings("second", other.plugins[1].name);
}

test "a client plugin that refuses the options fails connect and init with InvalidOptions, logged with its name" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var renaming: Renaming = .{};
    const plugins = [_]Plugin{ renaming.plugin(), .{ .name = "refusing", .configureClient = refuseClient } };
    const options: client_mod.Options = .{ .host_port = "127.0.0.1:1", .core_log_level = null, .plugins = &plugins, .logger = recorder.sink() };
    try testing.expectError(error.InvalidOptions, client_mod.Client.init(testing.allocator, testing.io, options));
    try testing.expectError(error.InvalidOptions, client_mod.Client.connect(testing.allocator, testing.io, options));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try recorder.records(arena.allocator());
    try testing.expectEqual(@as(usize, 2), records.len);
    try testing.expectEqualStrings("creating a client for 127.0.0.1:1 failed: plugin \"refusing\" returned error.InvalidOptions from configureClient", records[0].message);
    try testing.expectEqualStrings("connecting to 127.0.0.1:1 failed: plugin \"refusing\" returned error.InvalidOptions from configureClient", records[1].message);
}

/// A plugin on the client and the worker: its worker hook adds an interceptor that records
/// the workflow and activity types it sees, and its run hook records that it wrapped run.
const Watching = struct {
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    arena: std.heap.ArenaAllocator,
    seen: std.ArrayList([]const u8) = .empty,
    configured_queue: []const u8 = "",
    configure_calls: usize = 0,
    runs_entered: usize = 0,
    runs_left: usize = 0,

    fn see(wa: *Watching, kind: []const u8, name: []const u8) void {
        wa.mutex.lockUncancelable(wa.io);
        defer wa.mutex.unlock(wa.io);
        const event = std.fmt.allocPrint(wa.arena.allocator(), "{s} {s}", .{ kind, name }) catch return;
        wa.seen.append(wa.arena.allocator(), event) catch {
            // void recorder; missing entries fail test assertions
        };
    }

    fn has(wa: *Watching, event: []const u8) bool {
        wa.mutex.lockUncancelable(wa.io);
        defer wa.mutex.unlock(wa.io);
        for (wa.seen.items) |e| if (std.mem.eql(u8, e, event)) return true;
        return false;
    }

    pub fn interceptWorkflow(wa: *Watching, ctx: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        wa.see("workflow", ctx.info().workflow_type);
        return .{};
    }

    pub fn interceptActivity(wa: *Watching, ctx: *activity.Context) error{OutOfMemory}!interceptor.Activity {
        wa.see("activity", ctx.info().activity_type);
        return .{};
    }

    fn configureWorker(ptr: ?*anyopaque, arena: Allocator, task_queue: []const u8, options: *worker_mod.Options) Plugin.ConfigureError!void {
        const wa: *Watching = @ptrCast(@alignCast(ptr.?));
        wa.configure_calls += 1;
        wa.configured_queue = task_queue;
        const added = [_]interceptor.Worker{interceptor.Worker.from(Watching, wa)};
        options.interceptors = try std.mem.concat(arena, interceptor.Worker, &.{ options.interceptors, &added });
    }

    fn runWorker(ptr: ?*anyopaque, _: *worker_mod.Worker, next: Plugin.Next) worker_mod.Worker.RunError!void {
        const wa: *Watching = @ptrCast(@alignCast(ptr.?));
        wa.runs_entered += 1;
        const result = next.run();
        wa.runs_left += 1;
        return result;
    }

    fn plugin(wa: *Watching) Plugin {
        return .{ .name = "watching", .version = "2.0.0", .ptr = wa, .configureWorker = configureWorker, .runWorker = runWorker };
    }
};

const Greeting = struct {
    fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
        return std.fmt.allocPrint(ctx.allocator(), "Hello {s}!", .{name});
    }
    const Greet = activity.Def("PluginGreet", greet);

    fn hello(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
    }
    const Hello = workflow.Def("PluginHello", hello);
};

test "a worker plugin's interceptor sees the worker's workflow and activity, and its run hook wraps run" {
    const env = try testing_mod.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var watching: Watching = .{ .io = testing.io, .arena = .init(testing.allocator) };
    defer watching.arena.deinit();
    var renaming: Renaming = .{};

    // The same plugin on the client and the worker is applied once.
    const client_plugins = [_]Plugin{ renaming.plugin(), watching.plugin() };
    var options = env.server.dev.clientOptions();
    options.plugins = &client_plugins;
    var c = try client_mod.Client.connect(testing.allocator, testing.io, options);
    defer c.close();

    const task_queue = "plugin-worker";
    const worker_plugins = [_]Plugin{watching.plugin()};
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &c, task_queue, .{ .plugins = &worker_plugins });
    defer w.deinit();
    try testing.expectEqual(@as(usize, 1), watching.configure_calls);
    try testing.expectEqualStrings(task_queue, watching.configured_queue);
    try testing.expectEqual(@as(usize, 2), w.plugins.len);
    try testing.expectEqualStrings("renaming", w.plugins[0].name);
    try testing.expectEqualStrings("watching", w.plugins[1].name);
    try w.registerWorkflow(Greeting.Hello);
    try w.registerActivity(Greeting.Greet);

    var running = try w.runInBackground();
    var stopped = false;
    defer if (!stopped) {
        w.stop();
        running.await(testing.io) catch {};
    };
    try w.waitUntilRunning();
    try testing.expectEqual(@as(usize, 1), watching.runs_entered);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try c.executeWorkflow(Greeting.Hello, .{ .id = "plugin-hello", .task_queue = task_queue }, .{"plugins"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello plugins!", try run.get(arena.allocator()));
    try testing.expect(watching.has("workflow PluginHello"));
    try testing.expect(watching.has("activity PluginGreet"));

    try testing.expectEqual(@as(usize, 0), watching.runs_left);
    w.stop();
    stopped = true;
    try running.await(testing.io);
    try testing.expectEqual(@as(usize, 1), watching.runs_left);
}

fn configureWorkerCounting(ptr: ?*anyopaque, _: Allocator, _: []const u8, _: *worker_mod.Options) Plugin.ConfigureError!void {
    const calls: *usize = @ptrCast(@alignCast(ptr.?));
    calls.* += 1;
}

fn configureClientCounting(ptr: ?*anyopaque, _: Allocator, _: *client_mod.Options) Plugin.ConfigureError!void {
    const calls: *usize = @ptrCast(@alignCast(ptr.?));
    calls.* += 1;
}

test "a client plugin whose name or version is not valid UTF-8 fails connect and init with InvalidOptions before any hook runs" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var calls: usize = 0;
    const bad_name = [_]Plugin{ .{ .name = "fine", .ptr = &calls, .configureClient = configureClientCounting }, .{ .name = "bad\xff\n", .version = "1.0.0" } };
    const bad_version = [_]Plugin{ .{ .name = "versioned", .version = "1.\xc3" }, .{ .name = "fine", .ptr = &calls, .configureClient = configureClientCounting } };
    var options: client_mod.Options = .{ .host_port = "127.0.0.1:1", .core_log_level = null, .plugins = &bad_name, .logger = recorder.sink() };
    try testing.expectError(error.InvalidOptions, client_mod.Client.init(testing.allocator, testing.io, options));
    try testing.expectError(error.InvalidOptions, client_mod.Client.connect(testing.allocator, testing.io, options));
    options.plugins = &bad_version;
    try testing.expectError(error.InvalidOptions, client_mod.Client.init(testing.allocator, testing.io, options));
    try testing.expectEqual(@as(usize, 0), calls);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try recorder.records(arena.allocator());
    // `log.escaped` escapes the newline (a control character) and passes other bytes through.
    try testing.expectEqual(@as(usize, 3), records.len);
    try testing.expectEqual(log_mod.Level.err, records[0].level);
    try testing.expectEqualStrings("creating a client for 127.0.0.1:1 failed: plugin \"bad\xff\\n\" has a name that is not valid UTF-8", records[0].message);
    try testing.expectEqualStrings("connecting to 127.0.0.1:1 failed: plugin \"bad\xff\\n\" has a name that is not valid UTF-8", records[1].message);
    try testing.expectEqualStrings("creating a client for 127.0.0.1:1 failed: plugin \"versioned\" has a version that is not valid UTF-8", records[2].message);
}

test "a worker plugin whose name or version is not valid UTF-8 fails Worker.init with InvalidOptions before any hook runs" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var calls: usize = 0;
    const counting: Plugin = .{ .name = "counting", .ptr = &calls, .configureWorker = configureWorkerCounting };
    var c = try client_mod.Client.init(testing.allocator, testing.io, .{ .host_port = "127.0.0.1:1", .core_log_level = null, .plugins = &.{counting}, .logger = recorder.sink() });
    defer c.close();

    const bad_name = [_]Plugin{.{ .name = "w\xfe", .version = "2.0" }};
    try testing.expectError(error.InvalidOptions, worker_mod.Worker.init(testing.allocator, testing.io, &c, "plugin-utf8", .{ .plugins = &bad_name }));
    // Checked before the repeat test, so a bad entry repeating an earlier name is refused too.
    const bad_version = [_]Plugin{.{ .name = "counting", .version = "\x80" }};
    try testing.expectError(error.InvalidOptions, worker_mod.Worker.init(testing.allocator, testing.io, &c, "plugin-utf8", .{ .plugins = &bad_version }));
    try testing.expectEqual(@as(usize, 0), calls);

    // A valid non-ASCII name and version are kept as they are.
    const non_ascii = [_]Plugin{.{ .name = "plug-ïn-日本", .version = "β1" }};
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &c, "plugin-utf8", .{ .plugins = &non_ascii });
    defer w.deinit();
    try testing.expectEqual(@as(usize, 1), calls);
    try testing.expectEqual(@as(usize, 2), w.plugins.len);
    try testing.expectEqualStrings("plug-ïn-日本", w.plugins[1].name);
    try testing.expectEqualStrings("β1", w.plugins[1].version);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try recorder.records(arena.allocator());
    try testing.expectEqual(@as(usize, 2), records.len);
    try testing.expectEqual(log_mod.Level.err, records[0].level);
    try testing.expectEqualStrings("creating the worker for task queue plugin-utf8 failed: plugin \"w\xfe\" has a name that is not valid UTF-8", records[0].message);
    try testing.expectEqualStrings("creating the worker for task queue plugin-utf8 failed: plugin \"counting\" has a version that is not valid UTF-8", records[1].message);
}
