//! A second worker beside the feature's own, on the same task queue, with definitions and
//! options of its own: for example another build of a versioned worker. `start` makes one on
//! the feature's client, `startOnOwnClient` one on a client of its own, and `stop` ends and
//! frees it (and its own client); a feature calls `stop` in a `defer` right after starting it,
//! so it runs before the runner stops the feature's worker and the client.
//!
//! sdk-core refuses a second worker on one client, namespace and task queue when the two
//! workers' task types overlap and their Worker Deployment build IDs match or both have none.
//! A legacy build ID (`build_id` with `use_build_id_versioning`) does not count, so another
//! legacy build of the feature's worker needs `startOnOwnClient`.
const SideWorker = @This();

const std = @import("std");
const temporal = @import("temporal");
const Context = @import("Context.zig");
const build_ids = @import("build_ids.zig");
const Io = std.Io;
const Worker = temporal.worker.Worker;

const log = std.log.scoped(.conformance);

worker: Worker,
running: Io.Future(Worker.RunError!void),
gpa: std.mem.Allocator,
io: Io,
/// The client `startOnOwnClient` connected; null when the worker runs on `ctx.client`.
/// `worker` points at it, so it lives here, at a stable address, and closes after the worker.
own_client: ?temporal.client.Client = null,

/// Starts a second worker on `ctx.client` and `ctx.task_queue`, beside the feature's own,
/// with `options` (with `failure_stack_traces` off) and `definitions`, and returns once it
/// polls. `definitions` is a struct literal with any of `.workflows`, `.activities`,
/// `.nexus_services`, each a tuple as in `harness.define`; another field is a compile error.
/// The caller owns the result and must call `stop`. Every failure but cancellation is
/// reported through `ctx.fail`, with a message starting "side worker: ".
pub fn start(ctx: *Context, options: temporal.worker.Options, comptime definitions: anytype) error{ FeatureFailed, Canceled }!*SideWorker {
    return startWith(ctx, false, options, definitions);
}

/// Like `start`, but the worker runs on a client of its own instead of `ctx.client`:
/// connected to `ctx.address` and `ctx.namespace` with the feature's client configuration
/// (`Feature.clientOptions`). For a second worker sdk-core refuses on the shared client,
/// such as another legacy build ID on the same task queue. The SideWorker owns the client
/// and `stop` closes it.
pub fn startOnOwnClient(ctx: *Context, options: temporal.worker.Options, comptime definitions: anytype) error{ FeatureFailed, Canceled }!*SideWorker {
    return startWith(ctx, true, options, definitions);
}

fn startWith(ctx: *Context, comptime own_client: bool, options: temporal.worker.Options, comptime definitions: anytype) error{ FeatureFailed, Canceled }!*SideWorker {
    inline for (@typeInfo(@TypeOf(definitions)).@"struct".field_names) |name| {
        if (comptime !std.mem.eql(u8, name, "workflows") and
            !std.mem.eql(u8, name, "activities") and
            !std.mem.eql(u8, name, "nexus_services"))
        {
            @compileError("unknown side worker field ." ++ name ++ "; expected .workflows, .activities or .nexus_services");
        }
    }
    const workflows = if (@hasField(@TypeOf(definitions), "workflows")) definitions.workflows else .{};
    const activities = if (@hasField(@TypeOf(definitions), "activities")) definitions.activities else .{};
    const nexus_services = if (@hasField(@TypeOf(definitions), "nexus_services")) definitions.nexus_services else .{};

    const gpa = ctx.gpa;
    const io = ctx.io;
    var worker_options = options;
    worker_options.failure_stack_traces = false;
    if (own_client and ctx.address.len == 0)
        return ctx.fail("side worker: the context has no server address for a client of its own", .{});
    const side = gpa.create(SideWorker) catch |err| return ctx.fail("side worker: allocating returned error.{t}", .{err});
    side.* = .{ .worker = undefined, .running = undefined, .gpa = gpa, .io = io };
    if (own_client) {
        const client_options = if (ctx.definition_) |feature| feature.clientOptions(ctx.address, ctx.namespace) else default: {
            var o: temporal.client.Options = .{};
            o.identity = "conformance";
            o.host_port = ctx.address;
            o.namespace = ctx.namespace;
            break :default o;
        };
        side.own_client = temporal.client.Client.connect(gpa, io, client_options) catch |err| {
            gpa.destroy(side);
            return switch (err) {
                error.Canceled => error.Canceled,
                else => ctx.fail("side worker: connecting a client to {s} returned error.{t}", .{ ctx.address, err }),
            };
        };
    }
    const client = if (side.own_client) |*c| c else ctx.client;
    side.worker = Worker.init(gpa, io, client, ctx.task_queue, worker_options) catch |err| {
        if (side.own_client) |*c| c.close();
        gpa.destroy(side);
        return ctx.fail("side worker: worker init returned error.{t}", .{err});
    };
    const worker = &side.worker;
    var started = false;
    errdefer {
        if (started) {
            worker.stop();
            // The run task must end before the worker is freed, even if this task was canceled.
            const protection = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(protection);
            side.running.await(io) catch {
                // best-effort worker shutdown
            };
        }
        worker.deinit();
        if (side.own_client) |*c| c.close();
        gpa.destroy(side);
    }
    register(worker, workflows, activities, nexus_services) catch |err|
        return ctx.fail("side worker: registering definitions returned error.{t}", .{err});
    side.running = worker.runInBackground() catch |err|
        return ctx.fail("side worker: starting worker task returned error.{t}", .{err});
    started = true;
    worker.waitUntilRunning() catch |start_err| switch (start_err) {
        error.Canceled => return error.Canceled,
        error.WorkerFailedToStart => {
            started = false;
            worker.stop();
            side.running.await(io) catch |err| {
                const message = worker.fatalMessage();
                return ctx.fail("side worker: worker failed to start with error.{t}{s}{s}", .{ err, if (message == null) "" else ": ", message orelse "" });
            };
            return ctx.fail("side worker: worker failed to start with error.{t}", .{start_err});
        },
    };
    return side;
}

fn register(worker: *Worker, comptime workflows: anytype, comptime activities: anytype, comptime nexus_services: anytype) !void {
    inline for (workflows) |Workflow| try worker.registerWorkflow(Workflow);
    inline for (activities) |Activity| try worker.registerActivity(Activity);
    inline for (nexus_services) |Service| try worker.registerNexusService(Service);
}

/// Stops the worker, waits for its run task, and frees it. Logs a warning if the run
/// ended with an error. Safe to call from a `defer`, also when the task was canceled.
pub fn stop(side: *SideWorker) void {
    const gpa = side.gpa;
    const io = side.io;
    side.worker.stop();
    {
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        side.running.await(io) catch |err| {
            const message = side.worker.fatalMessage();
            log.warn("side worker on task queue {s} ended with error.{t}{s}{s}", .{ side.worker.task_queue, err, if (message == null) "" else ": ", message orelse "" });
        };
    }
    side.worker.deinit();
    // After the worker, which holds a pointer to it, and before the SideWorker is freed.
    if (side.own_client) |*c| c.close();
    gpa.destroy(side);
}

fn testContext(client: *temporal.client.Client, arena: std.mem.Allocator) Context {
    return .{
        .gpa = std.testing.allocator,
        .io = std.testing.io,
        .arena = arena,
        .client = client,
        .feature = "test/side",
        .namespace = "default",
        .task_queue = "conformance-test/side",
    };
}

test "conformance SideWorker frees the worker when it fails to start" {
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var client = try temporal.client.Client.init(gpa, std.testing.io, .{});
    defer client.close();
    var ctx = testContext(&client, arena.allocator());
    const run = struct {
        fn run(_: *temporal.workflow.Context) !void {}
    }.run;
    // Option validation fails when the worker runs, before the lazy client connects.
    try std.testing.expectError(error.FeatureFailed, start(&ctx, .{ .max_activities_per_second = 0 }, .{
        .workflows = .{temporal.workflow.Def("Workflow", run)},
    }));
    try std.testing.expectEqualStrings("side worker: worker failed to start with error.InvalidOptions", ctx.failure_message_.?);
}

test "conformance SideWorker reports a worker with nothing registered" {
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var client = try temporal.client.Client.init(gpa, std.testing.io, .{});
    defer client.close();
    var ctx = testContext(&client, arena.allocator());
    try std.testing.expectError(error.FeatureFailed, start(&ctx, .{}, .{}));
    try std.testing.expectEqualStrings("side worker: worker failed to start with error.NothingRegistered", ctx.failure_message_.?);
}

test "conformance SideWorker refuses a versioned workflow without a behavior" {
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var client = try temporal.client.Client.init(gpa, std.testing.io, .{});
    defer client.close();
    var ctx = testContext(&client, arena.allocator());
    const run = struct {
        fn run(_: *temporal.workflow.Context) !void {}
    }.run;
    try std.testing.expectError(error.FeatureFailed, start(&ctx, .{ .deployment = .{ .deployment_name = "side", .build_id = "2.0" } }, .{
        .workflows = .{temporal.workflow.Def("Workflow", run)},
    }));
    try std.testing.expectEqualStrings("side worker: worker failed to start with error.InvalidOptions", ctx.failure_message_.?);
}

test "conformance SideWorker on a client of its own reports a context without an address" {
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var client = try temporal.client.Client.init(gpa, std.testing.io, .{});
    defer client.close();
    var ctx = testContext(&client, arena.allocator());
    const run = struct {
        fn run(_: *temporal.workflow.Context) !void {}
    }.run;
    try std.testing.expectError(error.FeatureFailed, startOnOwnClient(&ctx, .{}, .{
        .workflows = .{temporal.workflow.Def("Workflow", run)},
    }));
    try std.testing.expectEqualStrings("side worker: the context has no server address for a client of its own", ctx.failure_message_.?);
}

/// A log sink that drops every record, for clients whose expected failures the SDK logs as
/// errors, which fail a test.
const quiet: temporal.log.Sink = .{ .ptr = null, .vtable = &.{ .log = struct {
    fn log(_: ?*anyopaque, _: temporal.log.Level, _: []const u8, _: []const temporal.log.Field) void {}
}.log } };

test "conformance SideWorker on a client of its own frees everything when the connection fails" {
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var client = try temporal.client.Client.init(gpa, std.testing.io, .{});
    defer client.close();
    var ctx = testContext(&client, arena.allocator());
    // The own client takes the feature's client configuration, which silences the
    // connection failure the SDK logs as an error.
    const feature = @import("harness.zig").define(.{
        .execute = struct {
            fn execute(_: *Context) !void {}
        }.execute,
        .configureClient = struct {
            fn configure(options: *temporal.client.Options) void {
                options.logger = quiet;
                options.core_log_level = null;
            }
        }.configure,
    });
    ctx.definition_ = &feature;
    // Nothing listens on port 1, so the connection is refused at once.
    ctx.address = "127.0.0.1:1";
    const run = struct {
        fn run(_: *temporal.workflow.Context) !void {}
    }.run;
    try std.testing.expectError(error.FeatureFailed, startOnOwnClient(&ctx, .{}, .{
        .workflows = .{temporal.workflow.Def("Workflow", run)},
    }));
    try std.testing.expectEqualStrings("side worker: connecting a client to 127.0.0.1:1 returned error.ConnectFailed", ctx.failure_message_.?);
}

test "conformance SideWorker starts a second legacy build ID on a client of its own, which the shared client refuses" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var server = try temporal.testing.DevServer.start(gpa, io, .{ .extra_args = &build_ids.dev_server_args });
    defer server.stop(io);
    // The shared client logs the core's refusal of the second worker as an error.
    var shared_options = server.clientOptions();
    shared_options.logger = quiet;
    shared_options.core_log_level = null;
    var client = try temporal.client.Client.connect(gpa, io, shared_options);
    defer client.close();
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var ctx = testContext(&client, arena.allocator());
    ctx.address = server.address();
    ctx.namespace = server.namespace;
    ctx.task_queue = "conformance-test/side-legacy-build-ids";

    const Versions = struct {
        fn v1(_: *temporal.workflow.Context) !i64 {
            return 1;
        }
        fn v2(_: *temporal.workflow.Context) !i64 {
            return 2;
        }
    };
    var first = try Worker.init(gpa, io, &client, ctx.task_queue, .{ .build_id = "1.0", .use_build_id_versioning = true });
    defer first.deinit();
    try first.registerWorkflow(temporal.workflow.Def("Workflow", Versions.v1));
    var running = try first.runInBackground();
    defer {
        first.stop();
        running.await(io) catch {};
    }
    try first.waitUntilRunning();

    const second_options: temporal.worker.Options = .{ .build_id = "2.0", .use_build_id_versioning = true };
    const second_definitions = .{ .workflows = .{temporal.workflow.Def("Workflow", Versions.v2)} };
    // On the shared client, sdk-core refuses the second legacy build ID.
    try std.testing.expectError(error.FeatureFailed, start(&ctx, second_options, second_definitions));
    const message = ctx.failure_message_.?;
    if (std.mem.indexOf(u8, message, "side worker: worker failed to start with error.WorkerInitFailed") == null) {
        std.debug.print("unexpected failure: {s}\n", .{message});
        return error.TestUnexpectedResult;
    }
    // On a client of its own, it registers with the core and polls.
    ctx.failure_message_ = null;
    const side = try startOnOwnClient(&ctx, second_options, second_definitions);
    defer side.stop();
    try std.testing.expect(side.own_client != null);
    try std.testing.expect(side.worker.client != ctx.client);
}
