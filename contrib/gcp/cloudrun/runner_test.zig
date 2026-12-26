//! Unit and DevServer integration tests for the Cloud Run worker pool runner (`Runner`,
//! `StopHandle`, `resolveWorkerOptions`, `run`, deployment versioning, SIGTERM handling,
//! ordered `shutdown_hooks`, and error reporting).

const std = @import("std");
const temporal = @import("temporal");
const cloudrun = @import("root.zig");
const runner_mod = @import("runner.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

fn noopRegister(_: ?*anyopaque, _: *temporal.worker.Worker) cloudrun.RegisterError!void {}

const noop_registrar: cloudrun.Registrar = .{ .register = noopRegister };

fn makeEnv(entries: []const struct { []const u8, []const u8 }) error{OutOfMemory}!std.process.Environ.Map {
    var env: std.process.Environ.Map = .init(testing.allocator);
    errdefer env.deinit();
    for (entries) |entry| try env.put(entry[0], entry[1]);
    return env;
}

const BasicWorkflow = struct {
    fn greetActivity(ctx: *temporal.activity.Context, name: []const u8) error{OutOfMemory}![]const u8 {
        return ctx.allocator().print("hello {s}", .{name});
    }
    const Greet = temporal.activity.Def("CloudRunGreet", greetActivity);

    fn workflowFn(ctx: *temporal.workflow.Context, name: []const u8) error{ Canceled, OutOfMemory, ActivityFailed }![]const u8 {
        return ctx.executeActivity(Greet, .{
            .start_to_close_timeout = .fromSeconds(10),
        }, .{name}).get() catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.ActivityFailed,
        };
    }
    const Workflow = temporal.workflow.Def("CloudRunBasicWorkflow", workflowFn);

    fn register(_: ?*anyopaque, w: *temporal.worker.Worker) cloudrun.RegisterError!void {
        try w.registerWorkflow(Workflow);
        try w.registerActivity(Greet);
    }

    const registrar: cloudrun.Registrar = .{ .register = register };
};

const DrainFixture = struct {
    started: Io.Event = .unset,
    completed: std.atomic.Value(bool) = .init(false),
    delay: Io.Duration = .fromMilliseconds(40),
    label: []const u8 = "drained",

    const Activities = struct {
        fixture: *DrainFixture,

        pub fn waitForDrain(self: *Activities, ctx: *temporal.activity.Context) error{ Canceled, OutOfMemory }![]const u8 {
            self.fixture.started.set(ctx.io());
            try ctx.waitForWorkerStop();
            try ctx.io().sleep(self.fixture.delay, .awake);
            self.fixture.completed.store(true, .release);
            return ctx.allocator().dupe(u8, self.fixture.label);
        }
    };

    const acts = temporal.activity.defs(Activities, .{ .prefix = "CloudRunDrain." });

    fn workflowFn(ctx: *temporal.workflow.Context) error{ Canceled, OutOfMemory, ActivityFailed }![]const u8 {
        return ctx.executeActivity(acts.waitForDrain, .{
            .start_to_close_timeout = .fromSeconds(30),
        }, .{}).get() catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.ActivityFailed,
        };
    }

    const Workflow = temporal.workflow.Def("CloudRunDrainWorkflow", workflowFn);

    fn register(ptr: ?*anyopaque, w: *temporal.worker.Worker) cloudrun.RegisterError!void {
        const impl: *Activities = @ptrCast(@alignCast(ptr.?));
        try w.registerWorkflow(Workflow);
        try w.registerActivities(impl, acts);
    }
};

const HookRecorder = struct {
    io: Io,
    mutex: Io.Mutex = .init,
    order: [4]usize = @splat(0),
    remaining: [4]Io.Duration = @splat(.zero),
    count: usize = 0,

    const Entry = struct {
        recorder: *HookRecorder,
        id: usize,
        fail: bool = false,
        delay: Io.Duration = .zero,
    };

    fn runHook(ptr: ?*anyopaque, ctx: cloudrun.ShutdownContext) cloudrun.ShutdownHookError!void {
        const entry: *const Entry = @ptrCast(@alignCast(ptr.?));
        const rec = entry.recorder;
        {
            rec.mutex.lockUncancelable(rec.io);
            defer rec.mutex.unlock(rec.io);
            if (rec.count < rec.order.len) {
                rec.order[rec.count] = entry.id;
                rec.remaining[rec.count] = ctx.remaining;
                rec.count += 1;
            }
        }
        if (entry.delay.nanoseconds > 0) {
            ctx.io.sleep(entry.delay, .awake) catch return error.ShutdownHookFailed;
        }
        if (entry.fail) return error.ShutdownHookFailed;
    }
};

fn activityCompletedResult(
    arena: Allocator,
    client: *temporal.client.Client,
    workflow_id: []const u8,
    run_id: []const u8,
) (temporal.client.HistoryError || temporal.converter.DecodeError)!?[]const u8 {
    const hist = try client.fetchHistory(arena, workflow_id, run_id);
    for (hist.events.items) |ev| {
        if (ev.event_type != .EVENT_TYPE_ACTIVITY_TASK_COMPLETED) continue;
        const attrs = ev.attributes orelse continue;
        switch (attrs) {
            .activity_task_completed_event_attributes => |completed| {
                const res = completed.result orelse continue;
                if (res.payloads.items.len == 0) continue;
                return try temporal.converter.fromPayload([]const u8, arena, res.payloads.items[0]);
            },
            else => {},
        }
    }
    return null;
}

fn runRunnerTask(r: *cloudrun.Runner) cloudrun.RunError!void {
    return r.run();
}

test "resolveWorkerOptions applies Cloud Run defaults, identity, and deployment versioning" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    try testing.expectEqual(Io.Duration.fromSeconds(10), cloudrun.default_shutdown_grace_period);
    try testing.expectEqual(Io.Duration.fromSeconds(8), cloudrun.default_graceful_shutdown_period);

    const meta: cloudrun.Metadata = .{
        .revision = "orders-pool-00005-abc",
        .worker_pool = "orders-pool",
        .identity = "inst-1@orders-pool-00005-abc",
    };

    // Default Cloud Run shutdown grace periods + metadata identity.
    {
        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), .{
            .task_queue = "orders",
            .registrar = noop_registrar,
        }, meta);
        try testing.expectEqual(Io.Duration.fromSeconds(8), resolved.graceful_shutdown_period);
        try testing.expectEqualStrings("inst-1@orders-pool-00005-abc", resolved.identity);
        try testing.expectEqual(@as(?temporal.worker.DeploymentOptions, null), resolved.deployment);
    }

    // Explicit worker_options.identity is preserved.
    {
        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), .{
            .task_queue = "orders",
            .registrar = noop_registrar,
            .worker_options = .{ .identity = "explicit-worker" },
        }, meta);
        try testing.expectEqualStrings("explicit-worker", resolved.identity);
    }

    // deployment_name resolves build_id from K_REVISION with default .pinned behavior.
    {
        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), .{
            .task_queue = "orders",
            .registrar = noop_registrar,
            .deployment_name = "orders-deployment",
        }, meta);
        const dep = resolved.deployment orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings("orders-deployment", dep.deployment_name);
        try testing.expectEqualStrings("orders-pool-00005-abc", dep.build_id);
        try testing.expect(dep.use_worker_versioning);
        try testing.expectEqual(temporal.workflow.VersioningBehavior.pinned, dep.default_versioning_behavior);
    }

    // Explicit deployment_version and custom default_versioning_behavior.
    {
        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), .{
            .task_queue = "orders",
            .registrar = noop_registrar,
            .deployment_version = .{ .deployment_name = "manual-dep", .build_id = "v42" },
            .default_versioning_behavior = .auto_upgrade,
        }, .{});
        const dep = resolved.deployment orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings("manual-dep", dep.deployment_name);
        try testing.expectEqualStrings("v42", dep.build_id);
        try testing.expect(dep.use_worker_versioning);
        try testing.expectEqual(temporal.workflow.VersioningBehavior.auto_upgrade, dep.default_versioning_behavior);
    }
}

test "resolveWorkerOptions and Runner.init reject invalid options with error.InvalidOptions" {
    var recorder: temporal.testing.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const meta: cloudrun.Metadata = .{ .revision = "rev-1" };
    const base_worker_opts: temporal.worker.Options = .{ .logger = recorder.sink() };

    // Empty task_queue.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "",
        .registrar = noop_registrar,
        .worker_options = base_worker_opts,
    }, meta));

    // Negative graceful_shutdown_period.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .graceful_shutdown_period = .fromSeconds(-1),
        .worker_options = base_worker_opts,
    }, meta));

    // Negative shutdown_grace_period.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .graceful_shutdown_period = .zero,
        .shutdown_grace_period = .fromSeconds(-1),
        .worker_options = base_worker_opts,
    }, meta));

    // graceful_shutdown_period > shutdown_grace_period.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .graceful_shutdown_period = .fromSeconds(11),
        .shutdown_grace_period = .fromSeconds(10),
        .worker_options = base_worker_opts,
    }, meta));

    // Conflicting deployment_version + worker_options.deployment.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .deployment_version = .{ .deployment_name = "a", .build_id = "1" },
        .worker_options = .{
            .logger = recorder.sink(),
            .deployment = .{ .deployment_name = "b", .build_id = "2" },
        },
    }, meta));

    // Conflicting deployment_version + deployment_name.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .deployment_version = .{ .deployment_name = "a", .build_id = "1" },
        .deployment_name = "b",
        .worker_options = base_worker_opts,
    }, meta));

    // Conflicting deployment_name + worker_options.deployment.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .deployment_name = "a",
        .worker_options = .{
            .logger = recorder.sink(),
            .deployment = .{ .deployment_name = "b", .build_id = "2" },
        },
    }, meta));

    // deployment_name without K_REVISION.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .deployment_name = "orders-pool",
        .worker_options = base_worker_opts,
    }, .{}));

    // deployment_version with empty deployment_name or empty build_id.
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .deployment_version = .{ .deployment_name = "", .build_id = "b1" },
        .worker_options = base_worker_opts,
    }, meta));
    try testing.expectError(error.InvalidOptions, cloudrun.resolveWorkerOptions(arena.allocator(), .{
        .task_queue = "tq",
        .registrar = noop_registrar,
        .deployment_version = .{ .deployment_name = "dep", .build_id = "" },
        .worker_options = base_worker_opts,
    }, meta));

    // Runner.init fails fast with InvalidOptions before any connection attempt.
    var empty_env = try makeEnv(&.{});
    defer empty_env.deinit();
    try testing.expectError(error.InvalidOptions, cloudrun.Runner.init(testing.allocator, testing.io, .{
        .task_queue = "",
        .registrar = noop_registrar,
        .identity_options = .{ .env = &empty_env, .query_metadata_server = false },
        .worker_options = base_worker_opts,
    }));

    const records = try recorder.records(arena.allocator());
    try testing.expectEqual(@as(usize, 11), records.len);
    for (records) |rec| {
        try testing.expectEqual(temporal.log.Level.warn, rec.level);
        try testing.expect(std.mem.startsWith(u8, rec.message, "cloudrun options invalid:"));
    }
}

test "logWorkerRunError logs actionable task queue and fatalMessage context" {
    var recorder: temporal.testing.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();

    const logger: temporal.log.Logger = .{ .sink = recorder.sink() };
    runner_mod.logWorkerRunError(logger, "orders-tq", error.PollFailed, "polling for workflow tasks on task queue orders-tq failed: server closed");
    runner_mod.logWorkerRunError(logger, "empty-tq", error.NothingRegistered, null);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try recorder.records(arena.allocator());
    try testing.expectEqual(@as(usize, 2), records.len);
    try testing.expectEqual(temporal.log.Level.err, records[0].level);
    try testing.expect(std.mem.find(u8, records[0].message, "orders-tq") != null);
    try testing.expect(std.mem.find(u8, records[0].message, "PollFailed") != null);
    try testing.expect(std.mem.find(u8, records[0].message, "server closed") != null);

    try testing.expectEqual(temporal.log.Level.warn, records[1].level);
    try testing.expect(std.mem.find(u8, records[1].message, "empty-tq") != null);
    try testing.expect(std.mem.find(u8, records[1].message, "NothingRegistered") != null);
}

test "Runner loads client options via envconfig, applies Cloud Run identity, and executes workflow and activity against DevServer" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var env = try makeEnv(&.{
        .{ "TEMPORAL_ADDRESS", server.clientOptions().host_port },
        .{ "TEMPORAL_NAMESPACE", server.namespace },
        .{ "K_SERVICE", "orders-svc" },
        .{ "K_REVISION", "orders-pool-00001-abc" },
        .{ "CLOUD_RUN_WORKER_POOL", "orders-pool" },
    });
    defer env.deinit();

    var stop_handle = cloudrun.StopHandle.init();
    var runner = try cloudrun.Runner.init(testing.allocator, testing.io, .{
        .task_queue = "cloudrun-envconfig-tq",
        .registrar = BasicWorkflow.registrar,
        .load_options = .{ .disable_file = true, .env = &env },
        .identity_options = .{ .env = &env, .query_metadata_server = false },
        .handle_signals = false,
        .stop_handle = &stop_handle,
    });
    defer runner.deinit();

    try testing.expectEqualStrings("orders-pool@orders-pool-00001-abc", runner.metadata().identity);
    try testing.expectEqualStrings("orders-pool@orders-pool-00001-abc", runner.client.identity);

    var running = try testing.io.concurrent(runRunnerTask, .{&runner});
    var stopped = false;
    defer if (!stopped) {
        stop_handle.stop();
        running.await(testing.io) catch {};
    };

    var caller = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer caller.close();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var wf = try caller.executeWorkflow(BasicWorkflow.Workflow, .{
        .id = "cloudrun-envconfig-wf",
        .task_queue = "cloudrun-envconfig-tq",
    }, .{"Cloud Run"});
    defer wf.deinit();

    const result = try wf.get(arena.allocator());
    try testing.expectEqualStrings("hello Cloud Run", result);

    stop_handle.stop();
    stopped = true;
    try running.await(testing.io);
}

test "Runner graceful shutdown via StopHandle drains in-flight activity attempt and runs shutdown hooks in order with remaining grace budget" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var env = try makeEnv(&.{.{ "K_REVISION", "drain-rev-1" }});
    defer env.deinit();

    var fixture: DrainFixture = .{ .delay = .fromMilliseconds(40), .label = "drained-via-handle" };
    var activities: DrainFixture.Activities = .{ .fixture = &fixture };
    var recorder: HookRecorder = .{ .io = testing.io };
    var hook1: HookRecorder.Entry = .{ .recorder = &recorder, .id = 1, .delay = .fromMilliseconds(15) };
    var hook2: HookRecorder.Entry = .{ .recorder = &recorder, .id = 2 };
    const hooks = [_]cloudrun.ShutdownHook{
        .{ .name = "flush-metrics", .ptr = &hook1, .run = HookRecorder.runHook },
        .{ .name = "close-pool", .ptr = &hook2, .run = HookRecorder.runHook },
    };

    const grace: Io.Duration = .fromSeconds(5);
    var stop_handle = cloudrun.StopHandle.init();
    var runner = try cloudrun.Runner.init(testing.allocator, testing.io, .{
        .task_queue = "cloudrun-drain-handle-tq",
        .registrar = .{ .ptr = &activities, .register = DrainFixture.register },
        .client = &client,
        .graceful_shutdown_period = .fromSeconds(4),
        .shutdown_grace_period = grace,
        .identity_options = .{ .env = &env, .query_metadata_server = false },
        .handle_signals = false,
        .stop_handle = &stop_handle,
        .shutdown_hooks = &hooks,
    });
    defer runner.deinit();

    var running = try testing.io.concurrent(runRunnerTask, .{&runner});
    var stopped = false;
    defer if (!stopped) {
        stop_handle.stop();
        running.await(testing.io) catch {};
    };

    var wf = try client.executeWorkflow(DrainFixture.Workflow, .{
        .id = "cloudrun-drain-handle-wf",
        .task_queue = "cloudrun-drain-handle-tq",
    }, .{});
    defer wf.deinit();

    // Wait until the activity attempt is actively running on the worker before stopping.
    try fixture.started.wait(testing.io);
    stop_handle.stop();
    stopped = true;

    try running.await(testing.io);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expect(fixture.completed.load(.acquire));
    const completed_result = try activityCompletedResult(arena.allocator(), &client, wf.id, wf.run_id);
    try testing.expectEqualStrings("drained-via-handle", completed_result orelse return error.TestUnexpectedResult);

    try testing.expectEqual(@as(usize, 2), recorder.count);
    try testing.expectEqual(@as(usize, 1), recorder.order[0]);
    try testing.expectEqual(@as(usize, 2), recorder.order[1]);
    try testing.expect(recorder.remaining[0].nanoseconds > 0);
    try testing.expect(recorder.remaining[0].nanoseconds < grace.nanoseconds);
    try testing.expect(recorder.remaining[1].nanoseconds <= recorder.remaining[0].nanoseconds);

    // Borrowed client remains usable after runner.deinit() (tested explicitly below).
}

test "Runner handles SIGTERM, logs Started Worker, drains in-flight activity attempt, and runs shutdown hooks" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var log_recorder: temporal.testing.LogRecorder = .init(testing.allocator, testing.io);
    defer log_recorder.deinit();

    var env = try makeEnv(&.{.{ "K_REVISION", "sigterm-rev-1" }});
    defer env.deinit();

    var fixture: DrainFixture = .{ .delay = .fromMilliseconds(40), .label = "drained-via-sigterm" };
    var activities: DrainFixture.Activities = .{ .fixture = &fixture };
    var hook_recorder: HookRecorder = .{ .io = testing.io };
    var hook_entry: HookRecorder.Entry = .{ .recorder = &hook_recorder, .id = 1 };
    const hooks = [_]cloudrun.ShutdownHook{
        .{ .name = "after-sigterm", .ptr = &hook_entry, .run = HookRecorder.runHook },
    };

    const grace: Io.Duration = .fromSeconds(5);
    var runner = try cloudrun.Runner.init(testing.allocator, testing.io, .{
        .task_queue = "cloudrun-sigterm-tq",
        .registrar = .{ .ptr = &activities, .register = DrainFixture.register },
        .client = &client,
        .worker_options = .{ .logger = log_recorder.sink() },
        .graceful_shutdown_period = .fromSeconds(4),
        .shutdown_grace_period = grace,
        .identity_options = .{ .env = &env, .query_metadata_server = false },
        .handle_signals = true,
        .shutdown_hooks = &hooks,
    });
    defer runner.deinit();

    var running = try testing.io.concurrent(runRunnerTask, .{&runner});
    var signaled = false;
    defer if (!signaled) {
        std.posix.kill(std.c.getpid(), .TERM) catch {};
        running.await(testing.io) catch {};
    };

    var wf = try client.executeWorkflow(DrainFixture.Workflow, .{
        .id = "cloudrun-sigterm-wf",
        .task_queue = "cloudrun-sigterm-tq",
    }, .{});
    defer wf.deinit();

    // Waiting for the activity attempt guarantees runUntilSignal() installed its signal handler.
    try fixture.started.wait(testing.io);
    signaled = true;
    try std.posix.kill(std.c.getpid(), .TERM);

    try running.await(testing.io);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expect(fixture.completed.load(.acquire));
    const completed_result = try activityCompletedResult(arena.allocator(), &client, wf.id, wf.run_id);
    try testing.expectEqualStrings("drained-via-sigterm", completed_result orelse return error.TestUnexpectedResult);

    try testing.expectEqual(@as(usize, 1), hook_recorder.count);
    try testing.expectEqual(@as(usize, 1), hook_recorder.order[0]);
    try testing.expect(hook_recorder.remaining[0].nanoseconds > 0);
    try testing.expect(hook_recorder.remaining[0].nanoseconds < grace.nanoseconds);

    var saw_started = false;
    var saw_signal = false;
    for (try log_recorder.records(arena.allocator())) |rec| {
        if (std.mem.eql(u8, rec.message, "Started Worker")) saw_started = true;
        if (std.mem.eql(u8, rec.message, "Worker received a stop signal, shutting down")) saw_signal = true;
    }
    try testing.expect(saw_started);
    try testing.expect(saw_signal);
}

test "pre-stopped StopHandle returns promptly via top-level cloudrun.run and does not close borrowed client" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var env = try makeEnv(&.{});
    defer env.deinit();

    var hook_recorder: HookRecorder = .{ .io = testing.io };
    var hook_entry: HookRecorder.Entry = .{ .recorder = &hook_recorder, .id = 7 };
    const hooks = [_]cloudrun.ShutdownHook{
        .{ .name = "prestop-hook", .ptr = &hook_entry, .run = HookRecorder.runHook },
    };

    var stop_handle = cloudrun.StopHandle.init();
    stop_handle.stop();

    try cloudrun.run(testing.allocator, testing.io, .{
        .task_queue = "cloudrun-prestop-tq",
        .registrar = BasicWorkflow.registrar,
        .client = &client,
        .identity_options = .{ .env = &env, .query_metadata_server = false },
        .handle_signals = false,
        .stop_handle = &stop_handle,
        .shutdown_hooks = &hooks,
    });

    try testing.expectEqual(@as(usize, 1), hook_recorder.count);
    try testing.expectEqual(@as(usize, 7), hook_recorder.order[0]);
    // Borrowed client must still be open and usable.
    try client.checkHealth();
}

test "Runner configures Worker Deployment versioning from deployment_name and K_REVISION against DevServer" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var env = try makeEnv(&.{
        .{ "K_REVISION", "orders-pool-00007-rev" },
        .{ "CLOUD_RUN_WORKER_POOL", "orders-pool" },
    });
    defer env.deinit();

    const deployment_name = "cloudrun-versioned-pool";
    const task_queue = "cloudrun-versioned-tq";

    var stop_handle = cloudrun.StopHandle.init();
    var runner = try cloudrun.Runner.init(testing.allocator, testing.io, .{
        .task_queue = task_queue,
        .registrar = BasicWorkflow.registrar,
        .deployment_name = deployment_name,
        .client = &client,
        .identity_options = .{ .env = &env, .query_metadata_server = false },
        .handle_signals = false,
        .stop_handle = &stop_handle,
    });
    defer runner.deinit();

    var running = try testing.io.concurrent(runRunnerTask, .{&runner});
    var stopped = false;
    defer if (!stopped) {
        stop_handle.stop();
        running.await(testing.io) catch {};
    };

    var dep = try client.workerDeployment(deployment_name);
    defer dep.deinit();

    try dep.waitForVersionReady("orders-pool-00007-rev", .{
        .task_queue = task_queue,
        .timeout = .fromSeconds(15),
    });

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    _ = try dep.setCurrentVersion(arena.allocator(), "orders-pool-00007-rev", .{});

    var wf = try client.executeWorkflow(BasicWorkflow.Workflow, .{
        .id = "cloudrun-versioned-wf",
        .task_queue = task_queue,
    }, .{"v7"});
    defer wf.deinit();

    try testing.expectEqualStrings("hello v7", try wf.get(arena.allocator()));

    stop_handle.stop();
    stopped = true;
    try running.await(testing.io);
}

test "failing ShutdownHook still runs subsequent hooks and returns error.ShutdownHookFailed" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var log_recorder: temporal.testing.LogRecorder = .init(testing.allocator, testing.io);
    defer log_recorder.deinit();

    var env = try makeEnv(&.{});
    defer env.deinit();

    var hook_recorder: HookRecorder = .{ .io = testing.io };
    var e1: HookRecorder.Entry = .{ .recorder = &hook_recorder, .id = 1 };
    var e2: HookRecorder.Entry = .{ .recorder = &hook_recorder, .id = 2, .fail = true };
    var e3: HookRecorder.Entry = .{ .recorder = &hook_recorder, .id = 3 };
    const hooks = [_]cloudrun.ShutdownHook{
        .{ .name = "first", .ptr = &e1, .run = HookRecorder.runHook },
        .{ .name = "broken-hook", .ptr = &e2, .run = HookRecorder.runHook },
        .{ .name = "third", .ptr = &e3, .run = HookRecorder.runHook },
    };

    var stop_handle = cloudrun.StopHandle.init();
    stop_handle.stop();

    const err_result = cloudrun.run(testing.allocator, testing.io, .{
        .task_queue = "cloudrun-hook-fail-tq",
        .registrar = BasicWorkflow.registrar,
        .client = &client,
        .worker_options = .{ .logger = log_recorder.sink() },
        .identity_options = .{ .env = &env, .query_metadata_server = false },
        .handle_signals = false,
        .stop_handle = &stop_handle,
        .shutdown_hooks = &hooks,
    });
    try testing.expectError(error.ShutdownHookFailed, err_result);

    try testing.expectEqual(@as(usize, 3), hook_recorder.count);
    try testing.expectEqual(@as(usize, 1), hook_recorder.order[0]);
    try testing.expectEqual(@as(usize, 2), hook_recorder.order[1]);
    try testing.expectEqual(@as(usize, 3), hook_recorder.order[2]);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var logged_broken = false;
    for (try log_recorder.records(arena.allocator())) |rec| {
        if (std.mem.find(u8, rec.message, "broken-hook") != null) logged_broken = true;
    }
    try testing.expect(logged_broken);
}

test "worker errors NothingRegistered and ValidationFailed are logged and returned without masking by failing shutdown hooks" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var env = try makeEnv(&.{});
    defer env.deinit();

    // Case 1: NothingRegistered is not masked by a failing shutdown hook.
    {
        var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
        defer client.close();

        var log_recorder: temporal.testing.LogRecorder = .init(testing.allocator, testing.io);
        defer log_recorder.deinit();

        var hook_recorder: HookRecorder = .{ .io = testing.io };
        var failing: HookRecorder.Entry = .{ .recorder = &hook_recorder, .id = 1, .fail = true };
        const hooks = [_]cloudrun.ShutdownHook{
            .{ .name = "cleanup", .ptr = &failing, .run = HookRecorder.runHook },
        };

        try testing.expectError(error.NothingRegistered, cloudrun.run(testing.allocator, testing.io, .{
            .task_queue = "cloudrun-nothing-reg-tq",
            .registrar = noop_registrar,
            .client = &client,
            .worker_options = .{ .logger = log_recorder.sink() },
            .identity_options = .{ .env = &env, .query_metadata_server = false },
            .handle_signals = false,
            .shutdown_hooks = &hooks,
        }));
        try testing.expectEqual(@as(usize, 1), hook_recorder.count);

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var saw_msg = false;
        for (try log_recorder.records(arena.allocator())) |rec| {
            if (std.mem.find(u8, rec.message, "cloudrun-nothing-reg-tq") != null and
                std.mem.find(u8, rec.message, "NothingRegistered") != null)
            {
                saw_msg = true;
            }
        }
        try testing.expect(saw_msg);
    }

    // Case 2: ValidationFailed on nonexistent namespace is logged and returned without masking.
    {
        var opts = server.clientOptions();
        opts.namespace = "cloudrun-no-such-namespace";
        var client = try temporal.client.Client.connect(testing.allocator, testing.io, opts);
        defer client.close();

        var log_recorder: temporal.testing.LogRecorder = .init(testing.allocator, testing.io);
        defer log_recorder.deinit();

        var hook_recorder: HookRecorder = .{ .io = testing.io };
        var failing: HookRecorder.Entry = .{ .recorder = &hook_recorder, .id = 1, .fail = true };
        const hooks = [_]cloudrun.ShutdownHook{
            .{ .name = "cleanup", .ptr = &failing, .run = HookRecorder.runHook },
        };

        try testing.expectError(error.ValidationFailed, cloudrun.run(testing.allocator, testing.io, .{
            .task_queue = "cloudrun-bad-ns-tq",
            .registrar = BasicWorkflow.registrar,
            .client = &client,
            .worker_options = .{ .logger = log_recorder.sink() },
            .identity_options = .{ .env = &env, .query_metadata_server = false },
            .handle_signals = false,
            .shutdown_hooks = &hooks,
        }));
        try testing.expectEqual(@as(usize, 1), hook_recorder.count);

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var saw_msg = false;
        for (try log_recorder.records(arena.allocator())) |rec| {
            if (std.mem.find(u8, rec.message, "cloudrun-bad-ns-tq") != null and
                std.mem.find(u8, rec.message, "ValidationFailed") != null)
            {
                saw_msg = true;
            }
        }
        try testing.expect(saw_msg);
    }
}
