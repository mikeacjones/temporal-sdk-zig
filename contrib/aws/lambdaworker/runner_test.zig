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
        .remaining = .fromMilliseconds(900),
    });
    const elapsed = start_time.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
    try testing.expect(result.tasks_executed >= 2);
    // Worker should have stopped after ~600ms (900ms - 300ms buffer), well before full deadline + margin.
    try testing.expect(elapsed.nanoseconds >= Io.Duration.fromMilliseconds(450).nanoseconds);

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
    }, .{ .remaining = .fromMilliseconds(1500) });

    try testing.expectEqual(root.StopReason.deadline, result.stop_reason);
    // At least 3 workflow activations (start, session opened, activity resolved) + 1 session activity attempt.
    try testing.expect(result.tasks_executed >= 4);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const out = try wf_run.get(arena.allocator());
    try testing.expectEqualStrings("session:ok", out);
}

test "Handler.invoke saturates extreme remaining = Duration.max without overflow and stops on idle" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const HookProbe = struct {
        saw_positive_remaining: bool = false,

        fn run(ptr: ?*anyopaque, ctx: root.ShutdownContext) root.ShutdownHookError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.saw_positive_remaining = ctx.remaining.nanoseconds > 0;
        }
    };
    var probe: HookProbe = .{};

    // Default buffer (7s) with remaining = .max.
    const res1 = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-max-remaining-tq",
        .registrar = greet_registrar,
        .client = &client,
        .idle_timeout = .fromMilliseconds(200),
        .shutdown_hooks = &.{.{ .name = "probe", .ptr = &probe, .run = HookProbe.run }},
    }, .{ .remaining = .max });
    try testing.expectEqual(root.StopReason.idle, res1.stop_reason);
    try testing.expect(probe.saw_positive_remaining);

    // Zero buffer with remaining = .max (both overall_deadline and stop_deadline saturate).
    probe.saw_positive_remaining = false;
    const res2 = try root.runInvocation(testing.allocator, testing.io, .{
        .task_queue = "lambda-max-remaining-zero-buf-tq",
        .registrar = greet_registrar,
        .client = &client,
        .graceful_shutdown_period = .zero,
        .shutdown_deadline_buffer = .zero,
        .idle_timeout = .fromMilliseconds(200),
        .shutdown_hooks = &.{.{ .name = "probe", .ptr = &probe, .run = HookProbe.run }},
    }, .{ .remaining = .max });
    try testing.expectEqual(root.StopReason.idle, res2.stop_reason);
    try testing.expect(probe.saw_positive_remaining);
}
