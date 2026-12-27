//! DevServer integration tests for `Handler` and `runInvocation`:
//! - envconfig loading (`temporal.client.loadOptions`) vs borrowed `Options.client`
//! - pinned deployment versioning defaults with `max_cached_workflows = 0`
//! - executing workflows & activities and deadline-aware graceful shutdown (`stop_reason = .deadline`)
//! - idle shutdown via `Options.idle_timeout` and `TEMPORAL_SERVERLESS_WORKER_IDLE_TIMEOUT`
//! - active activity attempt postponing idle shutdown until completion
//! - warm multi-invocation reuse on a single `Handler`
//! - ordered `ShutdownHook` execution with remaining budget and hook failure propagation
//! - invalid deadline (`deadline_ms` + `remaining`) and `DeadlineExceeded` before polling

const std = @import("std");
const temporal = @import("temporal");
const root = @import("root.zig");
const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;

fn greetActivity(ctx: *temporal.activity.Context, name: []const u8) error{OutOfMemory}![]const u8 {
    return std.fmt.allocPrint(ctx.allocator(), "hello {s}", .{name});
}
const GreetActivity = temporal.activity.Def("LambdaGreet", greetActivity);

fn greetWorkflow(ctx: *temporal.workflow.Context, name: []const u8) temporal.workflow.ActivityError![]const u8 {
    var fut = ctx.executeActivity(GreetActivity, .{
        .start_to_close_timeout = .fromSeconds(10),
    }, .{name});
    return fut.get();
}
const GreetWorkflow = temporal.workflow.Def("LambdaGreetWorkflow", greetWorkflow);

const SlowActivityGate = struct {
    io: Io,
    started: Io.Event = .unset,
    release: Io.Event = .unset,

    fn run(gate: *SlowActivityGate, ctx: *temporal.activity.Context) error{Canceled}![]const u8 {
        _ = ctx;
        gate.started.set(gate.io);
        try gate.release.wait(gate.io);
        return "finished-after-gate";
    }
};
const SlowActivity = temporal.activity.Def("LambdaSlowActivity", SlowActivityGate.run);

fn slowWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError![]const u8 {
    var fut = ctx.executeActivity(SlowActivity, .{
        .start_to_close_timeout = .fromSeconds(20),
    }, .{});
    return fut.get();
}
const SlowWorkflow = temporal.workflow.Def("LambdaSlowWorkflow", slowWorkflow);

fn registerGreet(_: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    try w.registerWorkflow(GreetWorkflow);
    try w.registerActivity(GreetActivity);
}

const greet_registrar: root.Registrar = .{
    .register = registerGreet,
};

fn registerSlow(ptr: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    const gate: *SlowActivityGate = @ptrCast(@alignCast(ptr.?));
    try w.registerWorkflow(SlowWorkflow);
    try w.registerActivityWith(SlowActivity, gate);
}

test "Handler loads client via envconfig, runs workflow + activity, and stops before deadline" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put("TEMPORAL_ADDRESS", server.address());
    try env.put("TEMPORAL_NAMESPACE", server.namespace);
    try env.put("AWS_LAMBDA_FUNCTION_NAME", "temporal-lambda-test");
    try env.put("AWS_LAMBDA_FUNCTION_VERSION", "1");

    const task_queue = "lambda-envconfig-deadline-tq";

    // Start a workflow before invoking so the worker picks it up immediately.
    var starter = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer starter.close();
    var run = try starter.executeWorkflow(GreetWorkflow, .{
        .id = "lambda-wf-deadline-1",
        .task_queue = task_queue,
        .execution_timeout = .fromSeconds(10),
    }, .{"zig"});
    defer run.deinit();

    const start_time = Io.Clock.awake.now(testing.io);
    const result = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = task_queue,
        .registrar = greet_registrar,
        .load_options = .{
            .disable_file = true,
            .env = &env,
        },
        .graceful_shutdown_period = .fromMilliseconds(200),
        .shutdown_deadline_buffer = .fromMilliseconds(300),
        .max_cached_workflows = 0,
    }, .{
        .remaining = .fromMilliseconds(1500),
    });
    const elapsed = start_time.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
    try testing.expect(result.tasks_executed >= 2);
    // Worker should have stopped after ~1200ms (1500ms - 300ms buffer), well before full deadline + margin.
    try testing.expect(elapsed.nanoseconds >= Io.Duration.fromMilliseconds(900).nanoseconds);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const output = try run.get(arena.allocator());
    try testing.expectEqualStrings("hello zig", output);
}

test "Handler borrows Options.client without closing it, supports pinned deployment versioning, and handles warm multi-invocation reuse" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var borrowed_client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer borrowed_client.close();

    const task_queue = "lambda-warm-reuse-tq";
    const dep_version: temporal.deployment.Version = .{
        .deployment_name = "lambda-orders",
        .build_id = "build-1",
    };

    const RegisterCounter = struct {
        count: usize = 0,

        fn register(ptr: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.count += 1;
            try w.registerWorkflow(GreetWorkflow);
            try w.registerActivity(GreetActivity);
        }
    };
    var reg_counter: RegisterCounter = .{};

    const HookLog = struct {
        order: [4]u8 = undefined,
        len: usize = 0,
        last_reason: ?root.StopReason = null,
        saw_positive_remaining: bool = false,

        fn first(ptr: ?*anyopaque, ctx: root.ShutdownContext) root.ShutdownHookError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.order[self.len] = 'A';
            self.len += 1;
            self.last_reason = ctx.stop_reason;
            if (ctx.remaining.nanoseconds > 0) self.saw_positive_remaining = true;
        }

        fn second(ptr: ?*anyopaque, ctx: root.ShutdownContext) root.ShutdownHookError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.order[self.len] = 'B';
            self.len += 1;
            self.last_reason = ctx.stop_reason;
        }
    };
    var hook_log: HookLog = .{};

    {
        var handler = try root.Handler.init(testing.allocator, testing.io, .{
            .task_queue = task_queue,
            .registrar = .{ .ptr = &reg_counter, .register = RegisterCounter.register },
            .client = &borrowed_client,
            .deployment_version = dep_version,
            .graceful_shutdown_period = .fromMilliseconds(100),
            .shutdown_deadline_buffer = .fromMilliseconds(200),
            .idle_timeout = .fromMilliseconds(250),
            .shutdown_hooks = &.{
                .{ .name = "first", .ptr = &hook_log, .run = HookLog.first },
                .{ .name = "second", .ptr = &hook_log, .run = HookLog.second },
            },
        });
        defer handler.deinit();

        // Warm invocation #1 (with explicit deadline budget, stops on idle).
        const res1 = try handler.invoke(.{
            .request_id = "req-1",
            .remaining = .fromSeconds(5),
        });
        try testing.expectEqual(root.StopReason.idle, res1.stop_reason);
        try testing.expectEqual(@as(usize, 1), reg_counter.count);
        try testing.expectEqualStrings("AB", hook_log.order[0..hook_log.len]);
        try testing.expectEqual(@as(?root.StopReason, .idle), hook_log.last_reason);
        try testing.expect(hook_log.saw_positive_remaining);

        // Warm invocation #2 on the same Handler creates a fresh Worker and reuses the client.
        const res2 = try handler.invoke(.{
            .request_id = "req-2",
            .remaining = .fromSeconds(5),
        });
        try testing.expectEqual(root.StopReason.idle, res2.stop_reason);
        try testing.expectEqual(@as(usize, 2), reg_counter.count);
        try testing.expectEqualStrings("ABAB", hook_log.order[0..hook_log.len]);
    }

    // Borrowed client must still be usable after Handler.deinit().
    try borrowed_client.checkHealth();
}

test "Idle timeout via TEMPORAL_SERVERLESS_WORKER_IDLE_TIMEOUT stops idle worker and active activity postpones it" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put(root.idle_timeout_env_var, "200ms");

    const task_queue = "lambda-idle-postpone-tq";

    var gate: SlowActivityGate = .{ .io = testing.io };
    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = task_queue,
        .registrar = .{ .ptr = &gate, .register = registerSlow },
        .client = &client,
        .load_options = .{ .disable_file = true, .env = &env },
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
    });
    defer handler.deinit();

    // Queue workflow with an activity that blocks on `gate.release`.
    var wf_run = try client.executeWorkflow(SlowWorkflow, .{
        .id = "lambda-wf-idle-postpone",
        .task_queue = task_queue,
    }, .{});
    defer wf_run.deinit();

    const InvokeRunner = struct {
        handler: *root.Handler,
        result: root.InvokeError!root.InvocationResult = error.DeadlineExceeded,

        fn run(self: *@This()) void {
            self.result = self.handler.invoke(.{
                .remaining = .fromSeconds(15),
            });
        }
    };
    var runner: InvokeRunner = .{ .handler = &handler };
    var fut = try testing.io.concurrent(InvokeRunner.run, .{&runner});

    // Wait until the activity attempt has actually started executing.
    try gate.started.wait(testing.io);

    // Hold the activity attempt open longer than idle_timeout (200ms): idle shutdown MUST NOT fire.
    try testing.io.sleep(.fromMilliseconds(450), .awake);

    // Release the activity attempt and verify the workflow completes and worker then stops on idle.
    gate.release.set(testing.io);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const wf_out = try wf_run.get(arena.allocator());
    try testing.expectEqualStrings("finished-after-gate", wf_out);

    fut.await(testing.io);
    const inv_res = try runner.result;
    try testing.expectEqual(root.StopReason.idle, inv_res.stop_reason);
    try testing.expect(inv_res.tasks_executed >= 2);
}

test "InvalidDeadline, DeadlineExceeded before polling, and ShutdownHook failure propagation" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const Probe = struct {
        registered_calls: usize = 0,
        second_hook_ran: bool = false,

        fn register(ptr: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.registered_calls += 1;
            try w.registerWorkflow(GreetWorkflow);
            try w.registerActivity(GreetActivity);
        }

        fn failingHook(_: ?*anyopaque, _: root.ShutdownContext) root.ShutdownHookError!void {
            return error.ShutdownHookFailed;
        }

        fn oomHook(_: ?*anyopaque, _: root.ShutdownContext) root.ShutdownHookError!void {
            return error.OutOfMemory;
        }

        fn trailingHook(ptr: ?*anyopaque, _: root.ShutdownContext) root.ShutdownHookError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.second_hook_ran = true;
        }
    };
    var probe: Probe = .{};

    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = "lambda-negative-tq",
        .registrar = .{ .ptr = &probe, .register = Probe.register },
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(500),
        .idle_timeout = .fromMilliseconds(150),
        .shutdown_hooks = &.{
            .{ .name = "failing", .ptr = &probe, .run = Probe.failingHook },
            .{ .name = "trailing", .ptr = &probe, .run = Probe.trailingHook },
        },
    });
    defer handler.deinit();

    // Setting both deadline_ms and remaining returns error.InvalidDeadline without polling.
    const future_ms: i64 = @intCast(@divTrunc(Io.Clock.real.now(testing.io).nanoseconds, std.time.ns_per_ms) + 10_000);
    try testing.expectError(error.InvalidDeadline, handler.invoke(.{
        .deadline_ms = future_ms,
        .remaining = .fromSeconds(5),
    }));
    try testing.expectEqual(@as(usize, 0), probe.registered_calls);

    // Remaining <= shutdown_deadline_buffer returns error.DeadlineExceeded without polling.
    try testing.expectError(error.DeadlineExceeded, handler.invoke(.{
        .remaining = .fromMilliseconds(500),
    }));
    try testing.expectError(error.DeadlineExceeded, handler.invoke(.{
        .remaining = .fromMilliseconds(100),
    }));
    const past_ms: i64 = @intCast(@divTrunc(Io.Clock.real.now(testing.io).nanoseconds, std.time.ns_per_ms) - 100);
    try testing.expectError(error.DeadlineExceeded, handler.invoke(.{
        .deadline_ms = past_ms,
    }));
    try testing.expectEqual(@as(usize, 0), probe.registered_calls);

    // A failing shutdown hook still lets subsequent hooks run and returns error.ShutdownHookFailed.
    try testing.expectError(error.ShutdownHookFailed, handler.invoke(.{
        .remaining = .fromSeconds(5),
    }));
    try testing.expectEqual(@as(usize, 1), probe.registered_calls);
    try testing.expect(probe.second_hook_ran);

    // Any ShutdownHookError (including error.OutOfMemory) still runs subsequent hooks and surfaces
    // error.ShutdownHookFailed rather than masquerading as a worker/handler OOM.
    probe.second_hook_ran = false;
    try testing.expectError(error.ShutdownHookFailed, root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-negative-oom-hook-tq",
        .registrar = .{ .ptr = &probe, .register = Probe.register },
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(500),
        .idle_timeout = .fromMilliseconds(150),
        .shutdown_hooks = &.{
            .{ .name = "flush", .ptr = &probe, .run = Probe.oomHook },
            .{ .name = "trailing", .ptr = &probe, .run = Probe.trailingHook },
        },
    }, .{
        .remaining = .fromSeconds(5),
    }));
    try testing.expectEqual(@as(usize, 2), probe.registered_calls);
    try testing.expect(probe.second_hook_ran);
}

fn sessionEchoActivity(ctx: *temporal.activity.Context, msg: []const u8) error{OutOfMemory}![]const u8 {
    return std.fmt.allocPrint(ctx.allocator(), "session:{s}", .{msg});
}
const SessionEchoActivity = temporal.activity.Def("LambdaSessionEcho", sessionEchoActivity);

fn sessionEchoWorkflow(ctx: *temporal.workflow.Context, msg: []const u8) anyerror![]const u8 {
    const session = try ctx.createSession(.{
        .creation_timeout = .fromSeconds(10),
        .execution_timeout = .fromSeconds(30),
    });
    defer ctx.completeSession(session) catch {};
    var fut = ctx.executeActivity(SessionEchoActivity, .{
        .start_to_close_timeout = .fromSeconds(10),
        .session = session,
    }, .{msg});
    return fut.get();
}
const SessionEchoWorkflow = temporal.workflow.Def("LambdaSessionEchoWorkflow", sessionEchoWorkflow);

fn registerSessionEcho(_: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    try w.registerWorkflow(SessionEchoWorkflow);
    try w.registerActivity(SessionEchoActivity);
}

const session_echo_registrar: root.Registrar = .{
    .register = registerSessionEcho,
};

fn enableSessionsPlugin(
    _: ?*anyopaque,
    _: Allocator,
    _: []const u8,
    options: *temporal.worker.Options,
) temporal.Plugin.ConfigureError!void {
    options.sessions = .{};
}

fn oversizeGracePeriodPlugin(
    _: ?*anyopaque,
    _: Allocator,
    _: []const u8,
    options: *temporal.worker.Options,
) temporal.Plugin.ConfigureError!void {
    options.graceful_shutdown_period = .fromSeconds(5);
}

fn negativeGracePeriodPlugin(
    _: ?*anyopaque,
    _: Allocator,
    _: []const u8,
    options: *temporal.worker.Options,
) temporal.Plugin.ConfigureError!void {
    options.graceful_shutdown_period = .fromMilliseconds(-100);
}

test "Plugin overriding graceful_shutdown_period beyond shutdown_deadline_buffer or negative returns error.InvalidOptions" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const oversize_plugins = [_]temporal.Plugin{
        .{
            .name = "oversize-grace-period-test",
            .configureWorker = oversizeGracePeriodPlugin,
        },
    };
    try testing.expectError(error.InvalidOptions, root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-plugin-oversize-grace-tq",
        .registrar = greet_registrar,
        .client = &client,
        .worker_options = .{ .plugins = &oversize_plugins },
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
    }, .{ .remaining = .fromSeconds(5) }));

    const negative_plugins = [_]temporal.Plugin{
        .{
            .name = "negative-grace-period-test",
            .configureWorker = negativeGracePeriodPlugin,
        },
    };
    try testing.expectError(error.InvalidOptions, root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-plugin-negative-grace-tq",
        .registrar = greet_registrar,
        .client = &client,
        .worker_options = .{ .plugins = &negative_plugins },
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
    }, .{ .remaining = .fromSeconds(5) }));
}

test "Sessions reject idle_timeout (direct, env, and plugin) and count session activities when idle_timeout is disabled" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    // Direct idle_timeout + sessions returns error.InvalidOptions.
    try testing.expectError(error.InvalidOptions, root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-session-reject-tq",
        .registrar = session_echo_registrar,
        .client = &client,
        .worker_options = .{ .sessions = .{} },
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
        .idle_timeout = .fromMilliseconds(500),
    }, .{ .remaining = .fromSeconds(5) }));

    // Plugin enabling sessions during Worker.init is also rejected when idle_timeout is set.
    const plugins = [_]temporal.Plugin{
        .{
            .name = "enable-sessions-test",
            .configureWorker = enableSessionsPlugin,
        },
    };
    try testing.expectError(error.InvalidOptions, root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-session-plugin-reject-tq",
        .registrar = session_echo_registrar,
        .client = &client,
        .worker_options = .{ .plugins = &plugins },
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
        .idle_timeout = .fromMilliseconds(500),
    }, .{ .remaining = .fromSeconds(5) }));

    // With idle_timeout disabled, sessions run cleanly until deadline and count session attempts.
    const tq = "lambda-session-deadline-tq";
    var wf_run = try client.executeWorkflow(SessionEchoWorkflow, .{
        .id = "lambda-wf-session-echo",
        .task_queue = tq,
        .execution_timeout = .fromSeconds(10),
    }, .{"ok"});
    defer wf_run.deinit();

    const result = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = tq,
        .registrar = session_echo_registrar,
        .client = &client,
        .worker_options = .{ .sessions = .{} },
        .graceful_shutdown_period = .fromMilliseconds(200),
        .shutdown_deadline_buffer = .fromMilliseconds(300),
        .idle_timeout = null,
    }, .{ .remaining = .fromMilliseconds(2500) });

    try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
    // At least 3 workflow activations (start, session opened, activity resolved) + 1 session activity attempt.
    try testing.expect(result.tasks_executed >= 4);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const out = try wf_run.get(arena.allocator());
    try testing.expectEqualStrings("session:ok", out);
}

const BudgetHookProbe = struct {
    ran: bool = false,
    stop_reason: ?root.StopReason = null,
    remaining: Io.Duration = .zero,

    fn run(ptr: ?*anyopaque, ctx: root.ShutdownContext) root.ShutdownHookError!void {
        const self: *@This() = @ptrCast(@alignCast(ptr.?));
        self.ran = true;
        self.stop_reason = ctx.stop_reason;
        self.remaining = ctx.remaining;
    }

    fn hook(self: *BudgetHookProbe, name: []const u8) root.ShutdownHook {
        return .{ .name = name, .ptr = self, .run = run };
    }
};

test "Handler.invoke saturates extreme remaining = Duration.max without overflow and stops on idle" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    // Default buffer (7s) with remaining = .max.
    var probe: BudgetHookProbe = .{};
    const res1 = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-max-remaining-tq",
        .registrar = greet_registrar,
        .client = &client,
        .idle_timeout = .fromMilliseconds(200),
        .shutdown_hooks = &.{probe.hook("probe")},
    }, .{ .remaining = .max });
    try testing.expectEqual(root.StopReason.idle, res1.stop_reason);
    try testing.expect(probe.remaining.nanoseconds > 0);

    // Zero buffer with remaining = .max (both overall_deadline and stop_deadline saturate).
    probe = .{};
    const res2 = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-max-remaining-zero-buf-tq",
        .registrar = greet_registrar,
        .client = &client,
        .graceful_shutdown_period = .zero,
        .shutdown_deadline_buffer = .zero,
        .idle_timeout = .fromMilliseconds(200),
        .shutdown_hooks = &.{probe.hook("probe")},
    }, .{ .remaining = .max });
    try testing.expectEqual(root.StopReason.idle, res2.stop_reason);
    try testing.expect(probe.remaining.nanoseconds > 0);
}

const LocalActivityProbe = struct {
    started: std.atomic.Value(bool) = .init(false),
    saw_worker_stopping: std.atomic.Value(bool) = .init(false),
    cancel_reason_raw: std.atomic.Value(u8) = .init(std.math.maxInt(u8)),

    fn slowSleep(probe: *LocalActivityProbe, ctx: *temporal.activity.Context) error{Canceled}![]const u8 {
        probe.started.store(true, .release);
        ctx.io().sleep(.fromSeconds(12), .awake) catch |err| {
            probe.saw_worker_stopping.store(ctx.isWorkerStopping(), .release);
            if (ctx.cancelReason()) |r| {
                probe.cancel_reason_raw.store(@backingInt(r), .release);
            }
            return err;
        };
        return "slept-full-duration";
    }

    fn finishDuringGrace(probe: *LocalActivityProbe, ctx: *temporal.activity.Context) error{Canceled}![]const u8 {
        probe.started.store(true, .release);
        try ctx.waitForWorkerStop();
        probe.saw_worker_stopping.store(ctx.isWorkerStopping(), .release);
        try ctx.io().sleep(.fromMilliseconds(40), .awake);
        return "finished-within-grace";
    }

    fn cancelReason(probe: *const LocalActivityProbe) ?temporal.activity.CancelReason {
        const raw = probe.cancel_reason_raw.load(.acquire);
        return if (raw == std.math.maxInt(u8)) null else @fromBackingInt(@intCast(raw));
    }
};
const SlowLocalActivity = temporal.activity.Def("LambdaSlowLocalActivity", LocalActivityProbe.slowSleep);
const GraceLocalActivity = temporal.activity.Def("LambdaGraceLocalActivity", LocalActivityProbe.finishDuringGrace);

fn slowLocalWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError![]const u8 {
    var fut = ctx.executeLocalActivity(SlowLocalActivity, .{
        .start_to_close_timeout = .fromSeconds(15),
        .retry_policy = .{ .maximum_attempts = 3 },
    }, .{});
    return fut.get();
}
const SlowLocalWorkflow = temporal.workflow.Def("LambdaSlowLocalWorkflow", slowLocalWorkflow);

fn graceLocalWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError![]const u8 {
    var fut = ctx.executeLocalActivity(GraceLocalActivity, .{
        .start_to_close_timeout = .fromSeconds(15),
    }, .{});
    return fut.get();
}
const GraceLocalWorkflow = temporal.workflow.Def("LambdaGraceLocalWorkflow", graceLocalWorkflow);

fn registerLocalActivities(ptr: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    const probe: *LocalActivityProbe = @ptrCast(@alignCast(ptr.?));
    try w.registerWorkflow(SlowLocalWorkflow);
    try w.registerWorkflow(GraceLocalWorkflow);
    try w.registerActivityWith(SlowLocalActivity, probe);
    try w.registerActivityWith(GraceLocalActivity, probe);
}

test "In-flight cooperative local activity is canceled after graceful_shutdown_period and drains before deadline with positive hook budget" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const task_queue = "lambda-local-activity-shutdown-tq";

    var wf_run = try client.executeWorkflow(SlowLocalWorkflow, .{
        .id = "lambda-wf-slow-local",
        .task_queue = task_queue,
    }, .{});
    defer wf_run.deinit();

    var probe: LocalActivityProbe = .{};
    var hook_probe: BudgetHookProbe = .{};

    const invocation_remaining: Io.Duration = .fromSeconds(4);
    const start_time = Io.Clock.awake.now(testing.io);
    const result = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = task_queue,
        .registrar = .{ .ptr = &probe, .register = registerLocalActivities },
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(250),
        .shutdown_deadline_buffer = .fromMilliseconds(1500),
        .shutdown_hooks = &.{hook_probe.hook("budget-probe")},
    }, .{
        .remaining = invocation_remaining,
    });
    const elapsed = start_time.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expect(probe.started.load(.acquire));
    try testing.expect(probe.saw_worker_stopping.load(.acquire));
    try testing.expectEqual(@as(?temporal.activity.CancelReason, .canceled), probe.cancelReason());
    try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
    try testing.expect(result.tasks_executed >= 2);
    try testing.expect(elapsed.nanoseconds < invocation_remaining.nanoseconds);
    try testing.expect(hook_probe.ran);
    try testing.expectEqual(@as(?root.StopReason, .deadline), hook_probe.stop_reason);
    try testing.expect(hook_probe.remaining.nanoseconds > 0);

    var desc_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer desc_arena.deinit();
    const desc = try client.describeWorkflow(desc_arena.allocator(), "lambda-wf-slow-local", "");
    try testing.expectEqual(.running, desc.status);
}

test "In-flight local activity that finishes within graceful_shutdown_period completes without being canceled" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const task_queue = "lambda-local-activity-grace-tq";

    var wf_run = try client.executeWorkflow(GraceLocalWorkflow, .{
        .id = "lambda-wf-grace-local",
        .task_queue = task_queue,
        .execution_timeout = .fromSeconds(10),
    }, .{});
    defer wf_run.deinit();

    var probe: LocalActivityProbe = .{};
    const result = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = task_queue,
        .registrar = .{ .ptr = &probe, .register = registerLocalActivities },
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(800),
        .shutdown_deadline_buffer = .fromMilliseconds(1500),
    }, .{
        .remaining = .fromSeconds(3),
    });

    try testing.expect(probe.started.load(.acquire));
    try testing.expect(probe.saw_worker_stopping.load(.acquire));
    try testing.expectEqual(@as(?temporal.activity.CancelReason, null), probe.cancelReason());
    try testing.expectEqual(root.StopReason.deadline, result.stop_reason);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const out = try wf_run.get(arena.allocator());
    try testing.expectEqualStrings("finished-within-grace", out);
}

fn alwaysFailingLocalActivity(_: *temporal.activity.Context) error{DependencyDown}![]const u8 {
    return error.DependencyDown;
}
const AlwaysFailingLocalActivity = temporal.activity.Def("LambdaAlwaysFailingLocalActivity", alwaysFailingLocalActivity);

fn retryingLocalDefaultWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError![]const u8 {
    var fut = ctx.executeLocalActivity(AlwaysFailingLocalActivity, .{
        .schedule_to_close_timeout = .fromSeconds(12),
    }, .{});
    return fut.get();
}
const RetryingLocalDefaultWorkflow = temporal.workflow.Def("LambdaRetryingLocalDefaultWorkflow", retryingLocalDefaultWorkflow);

fn retryingLocalLongBackoffWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError![]const u8 {
    // Only start_to_close_timeout with a 30s local backoff; without eviction/backoff abort,
    // worker drain would block far past the Lambda invocation deadline.
    var fut = ctx.executeLocalActivity(AlwaysFailingLocalActivity, .{
        .start_to_close_timeout = .fromSeconds(5),
        .retry_policy = .{
            .initial_interval = .fromSeconds(30),
        },
    }, .{});
    return fut.get();
}
const RetryingLocalLongBackoffWorkflow = temporal.workflow.Def("LambdaRetryingLocalLongBackoffWorkflow", retryingLocalLongBackoffWorkflow);

fn retryingLocalFastWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError![]const u8 {
    var fut = ctx.executeLocalActivity(AlwaysFailingLocalActivity, .{
        .start_to_close_timeout = .fromSeconds(5),
        .retry_policy = .{
            .initial_interval = .fromMilliseconds(20),
            .backoff_coefficient = 1.0,
        },
    }, .{});
    return fut.get();
}
const RetryingLocalFastWorkflow = temporal.workflow.Def("LambdaRetryingLocalFastWorkflow", retryingLocalFastWorkflow);

fn registerRetryingLocalActivities(_: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    try w.registerWorkflow(RetryingLocalDefaultWorkflow);
    try w.registerWorkflow(RetryingLocalLongBackoffWorkflow);
    try w.registerWorkflow(RetryingLocalFastWorkflow);
    try w.registerActivity(AlwaysFailingLocalActivity);
}

const retrying_local_registrar: root.Registrar = .{
    .register = registerRetryingLocalActivities,
};

test "Retrying local activity in local backoff drains before deadline with positive hook budget" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const cases = .{
        // Default retry policy (1s, 2s, 4s backoff, unlimited attempts).
        .{ RetryingLocalDefaultWorkflow, "lambda-retrying-local-default-tq", "lambda-wf-retrying-local-default", Io.Duration.fromSeconds(4), Io.Duration.fromMilliseconds(250), Io.Duration.fromMilliseconds(1500) },
        // Attempt fails before stop() and sits in a 30s local retry backoff with only start_to_close_timeout.
        .{ RetryingLocalLongBackoffWorkflow, "lambda-retrying-local-long-backoff-tq", "lambda-wf-retrying-local-long-backoff", Io.Duration.fromSeconds(3), Io.Duration.fromMilliseconds(200), Io.Duration.fromMilliseconds(1000) },
        // Rapidly retrying local activity across zero graceful_shutdown_period.
        .{ RetryingLocalFastWorkflow, "lambda-retrying-local-fast-zero-grace-tq", "lambda-wf-retrying-local-fast-zero-grace", Io.Duration.fromSeconds(3), Io.Duration.zero, Io.Duration.fromMilliseconds(1000) },
    };

    inline for (cases) |c| {
        const Wf, const tq, const wf_id, const invocation_remaining, const grace, const buffer = c;
        var wf_run = try client.executeWorkflow(Wf, .{
            .id = wf_id,
            .task_queue = tq,
        }, .{});
        defer wf_run.deinit();

        var hook_probe: BudgetHookProbe = .{};
        const start_time = Io.Clock.awake.now(testing.io);
        const result = try root.runInvocation(testing.allocator, testing.io, .{
            .task_queue = tq,
            .registrar = retrying_local_registrar,
            .client = &client,
            .graceful_shutdown_period = grace,
            .shutdown_deadline_buffer = buffer,
            .shutdown_hooks = &.{hook_probe.hook(wf_id)},
        }, .{
            .remaining = invocation_remaining,
        });
        const elapsed = start_time.durationTo(Io.Clock.awake.now(testing.io));

        try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
        try testing.expect(result.tasks_executed >= 2);
        try testing.expect(elapsed.nanoseconds < invocation_remaining.nanoseconds);
        try testing.expect(hook_probe.ran);
        try testing.expectEqual(@as(?root.StopReason, .deadline), hook_probe.stop_reason);
        try testing.expect(hook_probe.remaining.nanoseconds > 0);

        var desc_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer desc_arena.deinit();
        const desc = try client.describeWorkflow(desc_arena.allocator(), wf_id, "");
        try testing.expectEqual(.running, desc.status);
    }
}

test "Handler-loaded envconfig ConfigExtension slices stay valid across warm invocations" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put("TEMPORAL_ADDRESS", server.address());
    try env.put("TEMPORAL_NAMESPACE", server.namespace);

    var starter = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer starter.close();

    const CountingInterceptor = struct {
        activity_hits: std.atomic.Value(u32) = .init(0),

        pub fn interceptActivity(
            self: *@This(),
            _: *temporal.activity.Context,
        ) error{OutOfMemory}!temporal.interceptor.Activity {
            _ = self.activity_hits.fetchAdd(1, .acq_rel);
            return .{};
        }

        fn apply(
            ptr: ?*anyopaque,
            input: temporal.client.ConfigExtensionInput,
            options: *temporal.client.Options,
        ) anyerror!void {
            // Allocate from `input.arena` as `ConfigExtensionInput.arena` specifies; `Handler`
            // must keep this arena alive until after the owned client closes.
            const list = try input.arena.alloc(temporal.interceptor.Worker, 1);
            list[0] = temporal.interceptor.Worker.from(@This(), @ptrCast(@alignCast(ptr.?)));
            options.worker_interceptors = list;
        }
    };

    const task_queue = "lambda-envconfig-ext-lifetime-tq";
    var counting: CountingInterceptor = .{};
    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = task_queue,
        .registrar = greet_registrar,
        .load_options = .{
            .disable_file = true,
            .env = &env,
            .extensions = &.{.{
                .name = "counting-worker-interceptor",
                .ptr = &counting,
                .apply = CountingInterceptor.apply,
            }},
        },
        .graceful_shutdown_period = .fromMilliseconds(150),
        .shutdown_deadline_buffer = .fromMilliseconds(300),
        .idle_timeout = .fromMilliseconds(250),
    });
    defer handler.deinit();

    // Run two sequential warm invocations to ensure arena-allocated options remain valid across
    // multiple Worker lifetimes on the same owned Client.
    for ([_][]const u8{ "first", "second" }, 0..) |arg, idx| {
        var id_buf: [64]u8 = undefined;
        const wf_id = std.fmt.bufPrint(&id_buf, "lambda-wf-ext-lifetime-{d}", .{idx}) catch unreachable;
        var run = try starter.executeWorkflow(GreetWorkflow, .{
            .id = wf_id,
            .task_queue = task_queue,
        }, .{arg});
        defer run.deinit();

        const res = try handler.invoke(.{ .remaining = .fromSeconds(5) });
        try testing.expectEqual(root.StopReason.idle, res.stop_reason);

        var out_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer out_arena.deinit();
        const out = try run.get(out_arena.allocator());
        const expected = try std.fmt.allocPrint(out_arena.allocator(), "hello {s}", .{arg});
        try testing.expectEqualStrings(expected, out);
    }

    try testing.expectEqual(@as(u32, 2), counting.activity_hits.load(.acquire));
}

test "Handler.runUntilSignal aborts retrying local activity backoff after graceful_shutdown_period on SIGTERM" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const BackoffProbe = struct {
        io: Io,
        attempt_finished: Io.Event = .unset,

        pub fn interceptActivity(
            self: *@This(),
            ctx: *temporal.activity.Context,
        ) error{OutOfMemory}!temporal.interceptor.Activity {
            if (!ctx.info().is_local) return .{};
            return .{ .inbound = temporal.interceptor.ActivityInbound.from(@This(), self) };
        }

        pub fn execute(
            self: *@This(),
            input: temporal.interceptor.ExecuteActivityInput,
            next: temporal.interceptor.ActivityInbound.Next,
        ) anyerror!temporal.converter.Payload {
            defer self.attempt_finished.set(self.io);
            return next.execute(input);
        }
    };

    const task_queue = "lambda-signal-local-backoff-tq";
    var wf_run = try client.executeWorkflow(RetryingLocalLongBackoffWorkflow, .{
        .id = "lambda-wf-signal-local-backoff",
        .task_queue = task_queue,
    }, .{});
    defer wf_run.deinit();

    var probe: BackoffProbe = .{ .io = testing.io };
    const interceptors = [_]temporal.interceptor.Worker{
        temporal.interceptor.Worker.from(BackoffProbe, &probe),
    };

    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = task_queue,
        .registrar = retrying_local_registrar,
        .client = &client,
        .worker_options = .{ .interceptors = &interceptors },
        .graceful_shutdown_period = .fromMilliseconds(200),
        .shutdown_deadline_buffer = .fromMilliseconds(500),
    });
    defer handler.deinit();

    const SignalRunner = struct {
        handler: *root.Handler,
        result: root.InvokeError!root.InvocationResult = error.DeadlineExceeded,

        fn run(self: *@This()) void {
            self.result = self.handler.runUntilSignal();
        }
    };
    var runner: SignalRunner = .{ .handler = &handler };
    var fut = try testing.io.concurrent(SignalRunner.run, .{&runner});

    // Wait until the first local activity attempt has executed and returned its failure so the
    // signal handler is registered and the activity is transitioning into its 30s retry backoff.
    try probe.attempt_finished.wait(testing.io);

    const sig_time = Io.Clock.awake.now(testing.io);
    try std.posix.kill(std.c.getpid(), .TERM);

    fut.await(testing.io);
    const elapsed = sig_time.durationTo(Io.Clock.awake.now(testing.io));

    const res = try runner.result;
    try testing.expectEqual(root.StopReason.signal, res.stop_reason);
    try testing.expect(res.tasks_executed >= 2);
    try testing.expect(elapsed.nanoseconds < Io.Duration.fromSeconds(5).nanoseconds);
}

fn mixedSessionAndMainWorkflow(ctx: *temporal.workflow.Context, name: []const u8) anyerror![]const u8 {
    var main_fut = ctx.executeActivity(GreetActivity, .{
        .start_to_close_timeout = .fromSeconds(10),
    }, .{name});
    const greeted = try main_fut.get();

    const session = try ctx.createSession(.{
        .creation_timeout = .fromSeconds(10),
        .execution_timeout = .fromSeconds(30),
    });
    defer ctx.completeSession(session) catch {};
    var sess_fut = ctx.executeActivity(SessionEchoActivity, .{
        .start_to_close_timeout = .fromSeconds(10),
        .session = session,
    }, .{greeted});
    return sess_fut.get();
}
const MixedSessionAndMainWorkflow = temporal.workflow.Def("LambdaMixedSessionAndMainWorkflow", mixedSessionAndMainWorkflow);

fn registerMixedSessionAndMain(_: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    try w.registerWorkflow(MixedSessionAndMainWorkflow);
    try w.registerActivity(GreetActivity);
    try w.registerActivity(SessionEchoActivity);
}

const mixed_session_and_main_registrar: root.Registrar = .{
    .register = registerMixedSessionAndMain,
};

const CountingCustomSlotSupplier = struct {
    next_permit: std.atomic.Value(usize) = .init(1),
    used: std.atomic.Value(u64) = .init(0),

    const vtable: temporal.worker.CustomSlotSupplier.VTable = .{
        .reserve = onReserve,
        .cancelReserve = onCancel,
        .tryReserve = onTry,
        .markUsed = onUsed,
        .release = onRelease,
        .availableSlots = null,
    };

    fn supplier(self: *CountingCustomSlotSupplier) temporal.worker.CustomSlotSupplier {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn of(ptr: ?*anyopaque) *CountingCustomSlotSupplier {
        return @ptrCast(@alignCast(ptr.?));
    }

    fn onReserve(ptr: ?*anyopaque, _: temporal.worker.SlotReserveContext, reservation: temporal.worker.SlotReservation) void {
        _ = reservation.complete(@fromBackingInt(@intCast(of(ptr).next_permit.fetchAdd(1, .monotonic))));
    }

    fn onCancel(_: ?*anyopaque, _: temporal.worker.SlotReservation) void {}

    fn onTry(ptr: ?*anyopaque, _: temporal.worker.SlotReserveContext) ?temporal.worker.SlotPermit {
        return @fromBackingInt(@intCast(of(ptr).next_permit.fetchAdd(1, .monotonic)));
    }

    fn onUsed(ptr: ?*anyopaque, _: temporal.worker.SlotPermit, _: temporal.worker.SlotInfo) void {
        _ = of(ptr).used.fetchAdd(1, .acq_rel);
    }

    fn onRelease(_: ?*anyopaque, _: temporal.worker.SlotPermit, _: ?temporal.worker.SlotInfo) void {}
};

test "Sessions preserve fixed activity limits and count main-queue and session activities without double-counting custom suppliers" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    // Case 1: Fixed activity supplier (`tuner.activity = .{ .fixed = 1 }`) + sessions counts
    // both the unwrapped fixed main-queue activity and the session activity exactly once.
    {
        const tq = "lambda-session-fixed-mixed-tq";
        var wf_run = try client.executeWorkflow(MixedSessionAndMainWorkflow, .{
            .id = "lambda-wf-session-fixed-mixed",
            .task_queue = tq,
            .execution_timeout = .fromSeconds(10),
        }, .{"fixed"});
        defer wf_run.deinit();

        var wf_slots: CountingCustomSlotSupplier = .{};
        const result = try root.runInvocation(testing.allocator, testing.io, .{
            .task_queue = tq,
            .registrar = mixed_session_and_main_registrar,
            .client = &client,
            .worker_options = .{
                .tuner = .{
                    .workflow = .{ .custom = wf_slots.supplier() },
                    .activity = .{ .fixed = 1 },
                },
                .sessions = .{ .max_concurrent_sessions = 1 },
            },
            .graceful_shutdown_period = .fromMilliseconds(200),
            .shutdown_deadline_buffer = .fromMilliseconds(300),
            .idle_timeout = null,
        }, .{ .remaining = .fromMilliseconds(2500) });

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const out = try wf_run.get(arena.allocator());
        try testing.expectEqualStrings("session:hello fixed", out);
        try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
        // Workflow activations + 1 main-queue activity + 1 session activity.
        try testing.expectEqual(wf_slots.used.load(.acquire) + 2, result.tasks_executed);
    }

    // Case 2: Caller-provided `.custom` activity supplier + sessions keeps the wrapper and does
    // not double-count main-queue activity attempts.
    {
        const tq = "lambda-session-custom-mixed-tq";
        var wf_run = try client.executeWorkflow(MixedSessionAndMainWorkflow, .{
            .id = "lambda-wf-session-custom-mixed",
            .task_queue = tq,
            .execution_timeout = .fromSeconds(10),
        }, .{"custom"});
        defer wf_run.deinit();

        var wf_slots: CountingCustomSlotSupplier = .{};
        var act_slots: CountingCustomSlotSupplier = .{};
        const result = try root.runInvocation(testing.allocator, testing.io, .{
            .task_queue = tq,
            .registrar = mixed_session_and_main_registrar,
            .client = &client,
            .worker_options = .{
                .tuner = .{
                    .workflow = .{ .custom = wf_slots.supplier() },
                    .activity = .{ .custom = act_slots.supplier() },
                },
                .sessions = .{ .max_concurrent_sessions = 1 },
            },
            .graceful_shutdown_period = .fromMilliseconds(200),
            .shutdown_deadline_buffer = .fromMilliseconds(300),
            .idle_timeout = null,
        }, .{ .remaining = .fromMilliseconds(2500) });

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const out = try wf_run.get(arena.allocator());
        try testing.expectEqualStrings("session:hello custom", out);
        try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
        try testing.expectEqual(@as(u64, 1), act_slots.used.load(.acquire));
        // Workflow activations + 1 main-queue activity (from wrapper only) + 1 session activity.
        try testing.expectEqual(wf_slots.used.load(.acquire) + 2, result.tasks_executed);
    }

    // Case 3: `max_concurrent_activity_executions = 1` (without tuner) + sessions runs cleanly.
    {
        const tq = "lambda-session-legacy-fixed-mixed-tq";
        var wf_run = try client.executeWorkflow(MixedSessionAndMainWorkflow, .{
            .id = "lambda-wf-session-legacy-fixed-mixed",
            .task_queue = tq,
            .execution_timeout = .fromSeconds(10),
        }, .{"legacy"});
        defer wf_run.deinit();

        const result = try root.runInvocation(testing.allocator, testing.io, .{
            .task_queue = tq,
            .registrar = mixed_session_and_main_registrar,
            .client = &client,
            .worker_options = .{
                .max_concurrent_activity_executions = 1,
                .sessions = .{ .max_concurrent_sessions = 1 },
            },
            .graceful_shutdown_period = .fromMilliseconds(200),
            .shutdown_deadline_buffer = .fromMilliseconds(300),
            .idle_timeout = null,
        }, .{ .remaining = .fromMilliseconds(2500) });

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const out = try wf_run.get(arena.allocator());
        try testing.expectEqualStrings("session:hello legacy", out);
        try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
        try testing.expect(result.tasks_executed >= 5);
    }
}

fn shortLocalActivity(ctx: *temporal.activity.Context) error{Canceled}!void {
    try ctx.io().sleep(.fromMilliseconds(10), .awake);
}
const ShortLocalActivity = temporal.activity.Def("LambdaShortLocalActivity", shortLocalActivity);

fn shortLocalLoopWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError!void {
    for (0..2000) |_| {
        var fut = ctx.executeLocalActivity(ShortLocalActivity, .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        try fut.get();
    }
}
const ShortLocalLoopWorkflow = temporal.workflow.Def("LambdaShortLocalLoopWorkflow", shortLocalLoopWorkflow);

fn registerShortLocalLoop(_: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    try w.registerWorkflow(ShortLocalLoopWorkflow);
    try w.registerActivity(ShortLocalActivity);
}

test "Deadline stop must not fail a running workflow whose local activities are in progress" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);
    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Exercise both cached (`max_cached_workflows = 10`, which previously raced with asynchronous
    // eviction) and uncached (`max_cached_workflows = 0`) configurations across varied deadlines
    // and zero / positive grace periods.
    const configs = .{
        .{ @as(u32, 10), Io.Duration.fromMilliseconds(50), @as(usize, 20), "cached" },
        .{ @as(u32, 0), Io.Duration.zero, @as(usize, 4), "uncached" },
    };

    var ended: usize = 0;
    inline for (configs) |cfg| {
        const cache_size, const grace, const iterations, const label = cfg;
        for (0..iterations) |i| {
            const id = try std.fmt.allocPrint(a, "lambda-stop-local-loop-{s}-{d}", .{ label, i });
            var run = try client.executeWorkflow(ShortLocalLoopWorkflow, .{ .id = id, .task_queue = id }, .{});
            defer run.deinit();
            const result = try root.runInvocation(testing.allocator, testing.io, .{
                .task_queue = id,
                .registrar = .{ .register = registerShortLocalLoop },
                .client = &client,
                .graceful_shutdown_period = grace,
                .shutdown_deadline_buffer = .fromMilliseconds(500),
                .max_cached_workflows = cache_size,
            }, .{ .remaining = .fromMilliseconds(800 + @as(i64, @intCast(i)) * 3) });
            try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
            const status = (try client.describeWorkflow(a, id, "")).status;
            if (status != .running) ended += 1;
        }
    }
    try testing.expectEqual(@as(usize, 0), ended);
}

const SilentTcpListener = struct {
    io: Io,
    listener: Io.net.Server,
    accepted: Io.Event = .unset,
    accept_future: Io.Future(void),
    addr_buf: [64]u8 = undefined,

    fn start(s: *SilentTcpListener) error{ ConcurrencyUnavailable, Unexpected }!void {
        const address = Io.net.IpAddress.parse("127.0.0.1", 0) catch return error.Unexpected;
        const listener = address.listen(testing.io, .{ .reuse_address = true }) catch return error.Unexpected;
        s.* = .{
            .io = testing.io,
            .listener = listener,
            .accept_future = undefined,
        };
        errdefer s.listener.deinit(s.io);
        s.accept_future = try s.io.concurrent(acceptOne, .{s});
    }

    fn stop(s: *SilentTcpListener) void {
        s.accept_future.cancel(s.io);
        s.listener.deinit(s.io);
    }

    fn hostPort(s: *SilentTcpListener) []const u8 {
        return std.fmt.bufPrint(&s.addr_buf, "127.0.0.1:{d}", .{s.listener.socket.address.getPort()}) catch unreachable;
    }

    fn acceptOne(s: *SilentTcpListener) void {
        const stream = s.listener.accept(s.io) catch return;
        defer stream.close(s.io);
        s.accepted.set(s.io);
        var never: Io.Event = .unset;
        never.wait(s.io) catch {};
    }
};

test "Handler.init preserves task cancellation when canceled during client connect" {
    var silent: SilentTcpListener = undefined;
    try silent.start();
    defer silent.stop();

    const Outcome = struct {
        init_err: ?root.InitError = null,
        cancel_preserved: bool = false,
    };

    const Task = struct {
        fn run(io: Io, host_port: []const u8) Outcome {
            var outcome: Outcome = .{};
            if (root.Handler.init(testing.allocator, io, .{
                .task_queue = "lambda-cancel-init-tq",
                .registrar = greet_registrar,
                .client_options = .{
                    .host_port = host_port,
                    .core_log_level = null,
                    .rpc_timeout = .fromSeconds(30),
                },
            })) |handler_val| {
                var h = handler_val;
                h.deinit();
            } else |err| {
                outcome.init_err = err;
            }
            outcome.cancel_preserved = if (io.checkCancel()) |_| false else |err| err == error.Canceled;
            return outcome;
        }
    };

    var future = try testing.io.concurrent(Task.run, .{ testing.io, silent.hostPort() });
    errdefer _ = future.cancel(testing.io);
    try silent.accepted.wait(testing.io);

    const cancel_start = Io.Clock.awake.now(testing.io);
    const outcome = future.cancel(testing.io);
    const cancel_elapsed = cancel_start.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expectEqual(@as(?root.InitError, error.ConnectFailed), outcome.init_err);
    try testing.expect(outcome.cancel_preserved);
    try testing.expect(cancel_elapsed.nanoseconds < Io.Duration.fromSeconds(5).nanoseconds);
}
