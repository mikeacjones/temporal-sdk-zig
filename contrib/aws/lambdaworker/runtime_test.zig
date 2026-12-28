//! Hermetic loopback `std.http.Server` tests for `runtime.zig`:
//! - `GET /2018-06-01/runtime/invocation/next` header parsing (`Lambda-Runtime-Aws-Request-Id`,
//!   `Lambda-Runtime-Deadline-Ms`, `Lambda-Runtime-Invoked-Function-Arn`)
//! - `POST /2018-06-01/runtime/invocation/<id>/response` on successful invocation
//! - `POST /2018-06-01/runtime/invocation/<id>/error` on failed invocation (e.g. `DeadlineExceeded`)
//! - `POST /2018-06-01/runtime/init/error` on initialization failure in top-level `runRuntime`
//! - `error.MissingRuntimeApi` and `error.InvalidRuntimeApi` validation

const std = @import("std");
const temporal = @import("temporal");
const root = @import("root.zig");
const runtime_mod = @import("runtime.zig");
const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

fn noopActivity(_: *temporal.activity.Context) error{}!void {}
const NoopActivity = temporal.activity.Def("LambdaRuntimeNoop", noopActivity);

fn registerNoop(_: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    try w.registerActivity(NoopActivity);
}

const noop_registrar: root.Registrar = .{
    .register = registerNoop,
};

const ScriptedInvocation = struct {
    request_id: []const u8,
    deadline_offset_ms: i64,
    invoked_function_arn: []const u8 = "arn:aws:lambda:us-east-1:123456789012:function:temporal-worker",
    payload: []const u8 = "{}",
};

const RecordedPost = struct {
    target: []const u8,
    body: []const u8,
    error_type_header: ?[]const u8 = null,
};

const MockRuntimeApi = struct {
    io: Io,
    listener: Io.net.Server,
    serving: Io.Future(void),
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator,
    script: []const ScriptedInvocation,
    keep_alive_ms: ?i32 = null,
    stall: Stall = .none,
    stalled: Io.Event = .unset,
    next_index: usize = 0,
    posts: std.ArrayList(RecordedPost) = .empty,
    api_buf: [64]u8 = undefined,

    const Stall = enum { none, accept, next, post };

    const StartOptions = struct {
        keep_alive_ms: ?i32 = null,
        stall: Stall = .none,
    };

    fn start(s: *MockRuntimeApi, script: []const ScriptedInvocation, opts: StartOptions) error{ ConcurrencyUnavailable, Unexpected }!void {
        const address = Io.net.IpAddress.parse("127.0.0.1", 0) catch return error.Unexpected;
        const listener = address.listen(testing.io, .{ .reuse_address = true }) catch return error.Unexpected;
        s.* = .{
            .io = testing.io,
            .listener = listener,
            .serving = undefined,
            .arena = .init(testing.allocator),
            .script = script,
            .keep_alive_ms = opts.keep_alive_ms,
            .stall = opts.stall,
        };
        errdefer {
            s.listener.deinit(s.io);
            s.arena.deinit();
        }
        s.serving = try s.io.concurrent(serve, .{s});
    }

    fn stop(s: *MockRuntimeApi) void {
        s.serving.cancel(s.io);
        s.listener.deinit(s.io);
        s.arena.deinit();
    }

    fn hostPort(s: *MockRuntimeApi) []const u8 {
        return std.fmt.bufPrint(&s.api_buf, "127.0.0.1:{d}", .{s.listener.socket.address.getPort()}) catch unreachable;
    }

    fn servedCount(s: *MockRuntimeApi) usize {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.next_index;
    }

    fn serve(s: *MockRuntimeApi) void {
        var group: Io.Group = .init;
        defer group.cancel(s.io);
        while (true) {
            const stream = s.listener.accept(s.io) catch return;
            group.concurrent(s.io, serveConnection, .{ s, stream }) catch {
                stream.close(s.io);
                return;
            };
        }
    }

    fn serveConnection(s: *MockRuntimeApi, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(s.io);
        if (s.stall == .accept) {
            s.waitStalled();
            return;
        }
        var recv_buf: [8192]u8 = undefined;
        var send_buf: [4096]u8 = undefined;
        var conn_reader = stream.reader(s.io, &recv_buf);
        var conn_writer = stream.writer(s.io, &send_buf);
        var server = http.Server.init(&conn_reader.interface, &conn_writer.interface);
        while (server.reader.state == .ready) {
            if (s.keep_alive_ms) |timeout_ms| {
                if (conn_reader.interface.bufferedLen() == 0) {
                    var pfd = [_]std.posix.pollfd{.{
                        .fd = stream.socket.handle,
                        .events = std.posix.POLL.IN,
                        .revents = 0,
                    }};
                    const ready = std.posix.poll(&pfd, timeout_ms) catch return;
                    if (ready == 0) return;
                }
            }
            var request = server.receiveHead() catch return;
            var req_arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer req_arena.deinit();
            s.handleRequest(req_arena.allocator(), &request) catch return;
        }
    }

    fn waitStalled(s: *MockRuntimeApi) void {
        s.stalled.set(s.io);
        var never: Io.Event = .unset;
        never.wait(s.io) catch {};
    }

    fn handleRequest(s: *MockRuntimeApi, req_arena: Allocator, request: *http.Server.Request) error{ OutOfMemory, ReadFailed, WriteFailed, HttpExpectationFailed }!void {
        if (request.head.method == .GET and std.mem.eql(u8, request.head.target, "/2018-06-01/runtime/invocation/next")) {
            if (s.stall == .next) {
                s.waitStalled();
                return;
            }
            const item: ?ScriptedInvocation = blk: {
                s.mutex.lockUncancelable(s.io);
                defer s.mutex.unlock(s.io);
                if (s.next_index >= s.script.len) break :blk null;
                const inv = s.script[s.next_index];
                s.next_index += 1;
                break :blk inv;
            };
            const inv = item orelse {
                request.respond("no more invocations", .{ .status = .service_unavailable }) catch return error.WriteFailed;
                return;
            };

            const now_ms: i64 = @intCast(@divTrunc(Io.Clock.real.now(s.io).nanoseconds, std.time.ns_per_ms));
            const deadline_str = try std.fmt.allocPrint(req_arena, "{d}", .{now_ms + inv.deadline_offset_ms});
            request.respond(inv.payload, .{
                .status = .ok,
                .keep_alive = if (s.keep_alive_ms != null) true else request.head.keep_alive,
                .extra_headers = &.{
                    .{ .name = "Lambda-Runtime-Aws-Request-Id", .value = inv.request_id },
                    .{ .name = "Lambda-Runtime-Deadline-Ms", .value = deadline_str },
                    .{ .name = "Lambda-Runtime-Invoked-Function-Arn", .value = inv.invoked_function_arn },
                },
            }) catch return error.WriteFailed;
            return;
        }

        if (request.head.method == .POST) {
            const target_copy = try req_arena.dupe(u8, request.head.target);
            var err_type: ?[]const u8 = null;
            var it = request.iterateHeaders();
            while (it.next()) |h| {
                if (std.ascii.eqlIgnoreCase(h.name, "Lambda-Runtime-Function-Error-Type")) {
                    err_type = try req_arena.dupe(u8, h.value);
                }
            }

            var transfer: [4096]u8 = undefined;
            const body_reader = request.readerExpectContinue(&transfer) catch return error.ReadFailed;
            const body = body_reader.allocRemaining(req_arena, .limited(1024 * 1024)) catch return error.ReadFailed;

            {
                s.mutex.lockUncancelable(s.io);
                defer s.mutex.unlock(s.io);
                const a = s.arena.allocator();
                try s.posts.append(a, .{
                    .target = try a.dupe(u8, target_copy),
                    .body = try a.dupe(u8, body),
                    .error_type_header = if (err_type) |v| try a.dupe(u8, v) else null,
                });
            }

            if (s.stall == .post) {
                s.waitStalled();
                return;
            }

            request.respond("{\"status\":\"OK\"}", .{ .status = .accepted }) catch return error.WriteFailed;
            return;
        }

        request.respond("not found", .{ .status = .not_found }) catch return error.WriteFailed;
    }
};

test "resolveBaseUrl validates missing and malformed AWS_LAMBDA_RUNTIME_API endpoints" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var empty_env: std.process.Environ.Map = .init(testing.allocator);
    defer empty_env.deinit();

    // Missing from both option and env -> error.MissingRuntimeApi.
    try testing.expectError(error.MissingRuntimeApi, runtime_mod.resolveBaseUrl(arena, .{ .env = &empty_env }));

    // Empty env var -> error.MissingRuntimeApi.
    try empty_env.put(root.runtime_api_env_var, "");
    try testing.expectError(error.MissingRuntimeApi, runtime_mod.resolveBaseUrl(arena, .{ .env = &empty_env }));

    // Valid host:port from env.
    try empty_env.put(root.runtime_api_env_var, "127.0.0.1:9001");
    try testing.expectEqualStrings("http://127.0.0.1:9001", try runtime_mod.resolveBaseUrl(arena, .{ .env = &empty_env }));

    // Explicit runtime_api overrides env, including http:// prefix.
    try testing.expectEqualStrings("http://127.0.0.1:8080", try runtime_mod.resolveBaseUrl(arena, .{
        .runtime_api = "http://127.0.0.1:8080/",
        .env = &empty_env,
    }));

    // Invalid endpoints return error.InvalidRuntimeApi.
    const bad = [_][]const u8{
        "https://127.0.0.1:9001",
        "127.0.0.1:9001/extra/path",
        "127.0.0.1:9001?query=1",
        "127.0.0.1:9001#frag",
        "127.0.0.1:9001\r\nEvil: 1",
        "http://user:pass@127.0.0.1:9001",
        "bad host:9001",
    };
    for (bad) |endpoint| {
        try testing.expectError(error.InvalidRuntimeApi, runtime_mod.resolveBaseUrl(arena, .{
            .runtime_api = endpoint,
        }));
    }
}

test "runRuntime polls /next, parses headers, posts /response on success and /error on failure" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const script = [_]ScriptedInvocation{
        // Invocation 1: ample deadline, stops on idle -> POST /response.
        .{
            .request_id = "req-ok-1",
            .deadline_offset_ms = 5_000,
            .payload = "{\"trigger\":\"poll\"}",
        },
        // Invocation 2: expired deadline -> Handler.invoke returns DeadlineExceeded -> POST /error.
        .{
            .request_id = "req-err-2",
            .deadline_offset_ms = -1_000,
        },
    };

    var mock: MockRuntimeApi = undefined;
    try mock.start(&script, .{});
    defer mock.stop();

    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put(root.runtime_api_env_var, mock.hostPort());

    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = "lambda-runtime-api-tq",
        .registrar = noop_registrar,
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
        .idle_timeout = .fromMilliseconds(150),
    });
    defer handler.deinit();

    try handler.runRuntime(.{
        .env = &env,
        .max_invocations = 2,
    });

    try testing.expectEqual(@as(usize, 2), mock.posts.items.len);

    // First post: /response with JSON status.
    const post1 = mock.posts.items[0];
    try testing.expectEqualStrings("/2018-06-01/runtime/invocation/req-ok-1/response", post1.target);
    try testing.expect(std.mem.find(u8, post1.body, "\"stop_reason\":\"idle\"") != null);
    try testing.expect(std.mem.find(u8, post1.body, "\"tasks_executed\":0") != null);

    // Second post: /error with DeadlineExceeded JSON & error type header.
    const post2 = mock.posts.items[1];
    try testing.expectEqualStrings("/2018-06-01/runtime/invocation/req-err-2/error", post2.target);
    try testing.expectEqualStrings("TemporalWorker.DeadlineExceeded", post2.error_type_header.?);
    try testing.expect(std.mem.find(u8, post2.body, "\"errorType\":\"TemporalWorker.DeadlineExceeded\"") != null);
    try testing.expect(std.mem.find(u8, post2.body, "\"errorMessage\":\"DeadlineExceeded\"") != null);
}

test "top-level runRuntime reports Handler.init failure to /init/error and propagates error" {
    var mock: MockRuntimeApi = undefined;
    try mock.start(&.{}, .{});
    defer mock.stop();

    try testing.expectError(error.InvalidOptions, root.runRuntime(testing.allocator, testing.io, .{
        .task_queue = "",
        .registrar = noop_registrar,
    }, .{
        .runtime_api = mock.hostPort(),
        .max_invocations = 1,
    }));

    try testing.expectEqual(@as(usize, 1), mock.posts.items.len);
    const post = mock.posts.items[0];
    try testing.expectEqualStrings("/2018-06-01/runtime/init/error", post.target);
    try testing.expectEqualStrings("TemporalWorker.InvalidOptions", post.error_type_header.?);
    try testing.expect(std.mem.find(u8, post.body, "\"errorMessage\":\"InvalidOptions\"") != null);
}

test "runRuntime posts /response even when the server closes idle keep-alive connections mid-invocation" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const script = [_]ScriptedInvocation{
        .{ .request_id = "req-ka-1", .deadline_offset_ms = 5_000 },
        .{ .request_id = "req-ka-2", .deadline_offset_ms = 5_000 },
    };

    // Server closes idle keep-alive connections after 50ms, well before the 250ms idle_timeout.
    var mock: MockRuntimeApi = undefined;
    try mock.start(&script, .{ .keep_alive_ms = 50 });
    defer mock.stop();

    try root.runRuntime(testing.allocator, testing.io, .{
        .task_queue = "lambda-runtime-keepalive-tq",
        .registrar = noop_registrar,
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
        .idle_timeout = .fromMilliseconds(250),
    }, .{
        .runtime_api = mock.hostPort(),
        .max_invocations = 2,
    });

    try testing.expectEqual(@as(usize, 2), mock.posts.items.len);
    try testing.expectEqualStrings("/2018-06-01/runtime/invocation/req-ka-1/response", mock.posts.items[0].target);
    try testing.expectEqualStrings("/2018-06-01/runtime/invocation/req-ka-2/response", mock.posts.items[1].target);
}

const CancelGate = struct {
    io: Io,
    started: Io.Event = .unset,
    stopping: Io.Event = .unset,
    drain_duration: Io.Duration = .zero,

    fn run(gate: *CancelGate, ctx: *temporal.activity.Context) error{Canceled}!void {
        gate.started.set(gate.io);
        try ctx.waitForWorkerStop();
        gate.stopping.set(gate.io);
        if (gate.drain_duration.nanoseconds > 0) {
            gate.io.sleep(gate.drain_duration, .awake) catch {};
        }
    }
};
const CancelGateActivity = temporal.activity.Def("LambdaRuntimeCancelGate", CancelGate.run);

fn cancelGateWorkflow(ctx: *temporal.workflow.Context) temporal.workflow.ActivityError!void {
    var fut = ctx.executeActivity(CancelGateActivity, .{
        .start_to_close_timeout = .fromSeconds(15),
    }, .{});
    return fut.get();
}
const CancelGateWorkflow = temporal.workflow.Def("LambdaRuntimeCancelGateWorkflow", cancelGateWorkflow);

fn registerCancelGate(ptr: ?*anyopaque, w: *temporal.worker.Worker) root.RegisterError!void {
    const gate: *CancelGate = @ptrCast(@alignCast(ptr.?));
    try w.registerWorkflow(CancelGateWorkflow);
    try w.registerActivityWith(CancelGateActivity, gate);
}

const CancelOutcome = struct {
    run_err: ?root.RuntimeError = null,
    cancel_preserved: bool = false,
};

fn runRuntimeForeverCheckingCancel(io: Io, handler: *root.Handler, api: []const u8) CancelOutcome {
    var outcome: CancelOutcome = .{};
    handler.runRuntime(.{
        .runtime_api = api,
        .max_invocations = null,
    }) catch |err| {
        outcome.run_err = err;
    };
    outcome.cancel_preserved = if (io.checkCancel()) |_| false else |err| err == error.Canceled;
    return outcome;
}

test "canceling runRuntime mid-invocation posts /response or /error without polling further" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const HookProbe = struct {
        fail: bool = false,
        ran: bool = false,
        interrupted: bool = false,
        stop_reason: ?root.StopReason = null,

        fn run(ptr: ?*anyopaque, ctx: root.ShutdownContext) root.ShutdownHookError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.ran = true;
            self.stop_reason = ctx.stop_reason;
            ctx.io.checkCancel() catch {
                self.interrupted = true;
            };
            if (self.fail) return error.ShutdownHookFailed;
        }
    };

    for ([_]struct {
        fail_hook: bool,
        tq: []const u8,
        wf_id: []const u8,
        req1: []const u8,
        req2: []const u8,
        expected_target: []const u8,
        expected_body: []const u8,
        expected_err_header: ?[]const u8,
    }{
        .{
            .fail_hook = false,
            .tq = "lambda-runtime-cancel-tq",
            .wf_id = "lambda-wf-runtime-cancel",
            .req1 = "req-cancel-1",
            .req2 = "req-cancel-2",
            .expected_target = "/2018-06-01/runtime/invocation/req-cancel-1/response",
            .expected_body = "\"stop_reason\":\"signal\"",
            .expected_err_header = null,
        },
        .{
            .fail_hook = true,
            .tq = "lambda-runtime-cancel-err-tq",
            .wf_id = "lambda-wf-runtime-cancel-err",
            .req1 = "req-cancel-err-1",
            .req2 = "req-cancel-err-2",
            .expected_target = "/2018-06-01/runtime/invocation/req-cancel-err-1/error",
            .expected_body = "\"errorMessage\":\"ShutdownHookFailed\"",
            .expected_err_header = "TemporalWorker.ShutdownHookFailed",
        },
    }) |c| {
        var wf_run = try client.executeWorkflow(CancelGateWorkflow, .{
            .id = c.wf_id,
            .task_queue = c.tq,
        }, .{});
        defer wf_run.deinit();

        const script = [_]ScriptedInvocation{
            .{ .request_id = c.req1, .deadline_offset_ms = 3_000 },
            .{ .request_id = c.req2, .deadline_offset_ms = 3_000 },
        };

        var mock: MockRuntimeApi = undefined;
        try mock.start(&script, .{});
        defer mock.stop();

        var gate: CancelGate = .{ .io = testing.io };
        var hook_probe: HookProbe = .{ .fail = c.fail_hook };

        var handler = try root.Handler.init(testing.allocator, testing.io, .{
            .task_queue = c.tq,
            .registrar = .{ .ptr = &gate, .register = registerCancelGate },
            .client = &client,
            .graceful_shutdown_period = .fromMilliseconds(200),
            .shutdown_deadline_buffer = .fromMilliseconds(300),
            .idle_timeout = null,
            .shutdown_hooks = &.{
                .{ .name = "probe", .ptr = &hook_probe, .run = HookProbe.run },
            },
        });
        defer handler.deinit();

        var fut = try testing.io.concurrent(runRuntimeForeverCheckingCancel, .{ testing.io, &handler, mock.hostPort() });
        errdefer _ = fut.cancel(testing.io);

        try gate.started.wait(testing.io);

        const cancel_start = Io.Clock.awake.now(testing.io);
        const outcome = fut.cancel(testing.io);
        const cancel_elapsed = cancel_start.durationTo(Io.Clock.awake.now(testing.io));

        try testing.expectEqual(@as(?root.RuntimeError, null), outcome.run_err);
        try testing.expect(outcome.cancel_preserved);
        try testing.expectEqual(@as(usize, 1), mock.servedCount());
        try testing.expectEqual(@as(usize, 1), mock.posts.items.len);
        try testing.expectEqualStrings(c.expected_target, mock.posts.items[0].target);
        try testing.expect(std.mem.find(u8, mock.posts.items[0].body, c.expected_body) != null);
        if (c.expected_err_header) |expected_hdr| {
            try testing.expectEqualStrings(expected_hdr, mock.posts.items[0].error_type_header.?);
        }
        try testing.expect(hook_probe.ran);
        try testing.expect(!hook_probe.interrupted);
        try testing.expectEqual(@as(?root.StopReason, .signal), hook_probe.stop_reason);
        try testing.expect(cancel_elapsed.nanoseconds < Io.Duration.fromSeconds(2).nanoseconds);
    }
}

test "canceling runRuntime during drain finishes shutdown hooks, posts /response, and stops polling" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const DrainHookProbe = struct {
        ran: bool = false,
        interrupted: bool = false,
        stop_reason: ?root.StopReason = null,
        saw_positive_remaining: bool = false,

        fn run(ptr: ?*anyopaque, ctx: root.ShutdownContext) root.ShutdownHookError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.ran = true;
            self.stop_reason = ctx.stop_reason;
            self.saw_positive_remaining = ctx.remaining.nanoseconds > 0;
            ctx.io.sleep(.fromMilliseconds(1), .awake) catch {
                self.interrupted = true;
                return error.ShutdownHookFailed;
            };
        }
    };

    const tq = "lambda-runtime-drain-cancel-tq";
    var wf_run = try client.executeWorkflow(CancelGateWorkflow, .{
        .id = "lambda-wf-runtime-drain-cancel",
        .task_queue = tq,
    }, .{});
    defer wf_run.deinit();

    const script = [_]ScriptedInvocation{
        // Stop deadline fires at ~1s (2800ms - 1800ms buffer), leaving ample time for the
        // 500ms activity drain and shutdown hook before the overall deadline.
        .{ .request_id = "req-drain-cancel-1", .deadline_offset_ms = 2_800 },
        .{ .request_id = "req-drain-cancel-2", .deadline_offset_ms = 500 },
    };

    var mock: MockRuntimeApi = undefined;
    try mock.start(&script, .{});
    defer mock.stop();

    var gate: CancelGate = .{
        .io = testing.io,
        .drain_duration = .fromMilliseconds(500),
    };
    var hook_probe: DrainHookProbe = .{};

    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = tq,
        .registrar = .{ .ptr = &gate, .register = registerCancelGate },
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(1_500),
        .shutdown_deadline_buffer = .fromMilliseconds(1_800),
        .idle_timeout = null,
        .shutdown_hooks = &.{
            .{ .name = "drain-probe", .ptr = &hook_probe, .run = DrainHookProbe.run },
        },
    });
    defer handler.deinit();

    var fut = try testing.io.concurrent(runRuntimeForeverCheckingCancel, .{ testing.io, &handler, mock.hostPort() });
    errdefer _ = fut.cancel(testing.io);

    try gate.stopping.wait(testing.io);

    const cancel_start = Io.Clock.awake.now(testing.io);
    const outcome = fut.cancel(testing.io);
    const cancel_elapsed = cancel_start.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expectEqual(@as(?root.RuntimeError, null), outcome.run_err);
    try testing.expect(outcome.cancel_preserved);
    try testing.expectEqual(@as(usize, 1), mock.servedCount());
    try testing.expectEqual(@as(usize, 1), mock.posts.items.len);
    try testing.expectEqualStrings("/2018-06-01/runtime/invocation/req-drain-cancel-1/response", mock.posts.items[0].target);
    try testing.expect(std.mem.find(u8, mock.posts.items[0].body, "\"stop_reason\":\"deadline\"") != null);
    try testing.expect(hook_probe.ran);
    try testing.expect(!hook_probe.interrupted);
    try testing.expectEqual(@as(?root.StopReason, .deadline), hook_probe.stop_reason);
    try testing.expect(hook_probe.saw_positive_remaining);
    try testing.expect(cancel_elapsed.nanoseconds < Io.Duration.fromSeconds(3).nanoseconds);
}

test "runRuntime with a pre-canceled task fails /next immediately and preserves task cancellation" {
    const script = [_]ScriptedInvocation{
        .{ .request_id = "req-precancel-1", .deadline_offset_ms = 5_000 },
    };

    var mock: MockRuntimeApi = undefined;
    try mock.start(&script, .{});
    defer mock.stop();

    var client = try temporal.client.Client.init(testing.allocator, testing.io, .{
        .core_log_level = null,
    });
    defer client.close();

    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = "lambda-runtime-precancel-tq",
        .registrar = noop_registrar,
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
    });
    defer handler.deinit();

    const Task = struct {
        fn run(io: Io, ready: *Io.Event, h: *root.Handler, api: []const u8) CancelOutcome {
            ready.set(io);
            var never: Io.Event = .unset;
            never.wait(io) catch {
                io.recancel();
            };
            return runRuntimeForeverCheckingCancel(io, h, api);
        }
    };

    var ready: Io.Event = .unset;
    var fut = try testing.io.concurrent(Task.run, .{ testing.io, &ready, &handler, mock.hostPort() });
    errdefer _ = fut.cancel(testing.io);

    try ready.wait(testing.io);
    const outcome = fut.cancel(testing.io);

    try testing.expectEqual(@as(?root.RuntimeError, error.RuntimeRequestFailed), outcome.run_err);
    try testing.expect(outcome.cancel_preserved);
    try testing.expectEqual(@as(usize, 0), mock.servedCount());
    try testing.expectEqual(@as(usize, 0), mock.posts.items.len);
}

test "canceling runRuntime during /next polling preserves task cancellation" {
    var mock: MockRuntimeApi = undefined;
    try mock.start(&.{}, .{ .stall = .next });
    defer mock.stop();

    var client = try temporal.client.Client.init(testing.allocator, testing.io, .{
        .core_log_level = null,
    });
    defer client.close();

    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = "lambda-runtime-cancel-next-tq",
        .registrar = noop_registrar,
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
    });
    defer handler.deinit();

    var fut = try testing.io.concurrent(runRuntimeForeverCheckingCancel, .{ testing.io, &handler, mock.hostPort() });
    errdefer _ = fut.cancel(testing.io);

    try mock.stalled.wait(testing.io);

    const cancel_start = Io.Clock.awake.now(testing.io);
    const outcome = fut.cancel(testing.io);
    const cancel_elapsed = cancel_start.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expectEqual(@as(?root.RuntimeError, error.RuntimeRequestFailed), outcome.run_err);
    try testing.expect(outcome.cancel_preserved);
    try testing.expect(cancel_elapsed.nanoseconds < Io.Duration.fromSeconds(2).nanoseconds);
}

test "canceling runRuntime during /response POST preserves task cancellation" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const script = [_]ScriptedInvocation{
        .{ .request_id = "req-cancel-post-1", .deadline_offset_ms = 5_000 },
    };

    var mock: MockRuntimeApi = undefined;
    try mock.start(&script, .{ .stall = .post });
    defer mock.stop();

    var handler = try root.Handler.init(testing.allocator, testing.io, .{
        .task_queue = "lambda-runtime-cancel-post-tq",
        .registrar = noop_registrar,
        .client = &client,
        .graceful_shutdown_period = .fromMilliseconds(100),
        .shutdown_deadline_buffer = .fromMilliseconds(200),
        .idle_timeout = .fromMilliseconds(150),
    });
    defer handler.deinit();

    var fut = try testing.io.concurrent(runRuntimeForeverCheckingCancel, .{ testing.io, &handler, mock.hostPort() });
    errdefer _ = fut.cancel(testing.io);

    try mock.stalled.wait(testing.io);

    const cancel_start = Io.Clock.awake.now(testing.io);
    const outcome = fut.cancel(testing.io);
    const cancel_elapsed = cancel_start.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expectEqual(@as(?root.RuntimeError, error.RuntimeResponseFailed), outcome.run_err);
    try testing.expect(outcome.cancel_preserved);
    try testing.expect(cancel_elapsed.nanoseconds < Io.Duration.fromSeconds(2).nanoseconds);
}

test "canceling runRuntime during Handler.init skips /init/error and preserves task cancellation" {
    var mock: MockRuntimeApi = undefined;
    try mock.start(&.{}, .{});
    defer mock.stop();

    var silent: MockRuntimeApi = undefined;
    try silent.start(&.{}, .{ .stall = .accept });
    defer silent.stop();

    const Task = struct {
        fn run(io: Io, host_port: []const u8, runtime_api: []const u8) CancelOutcome {
            var outcome: CancelOutcome = .{};
            root.runRuntime(testing.allocator, io, .{
                .task_queue = "lambda-runtime-cancel-init-tq",
                .registrar = noop_registrar,
                .client_options = .{
                    .host_port = host_port,
                    .core_log_level = null,
                    .rpc_timeout = .fromSeconds(30),
                },
            }, .{
                .runtime_api = runtime_api,
                .max_invocations = 1,
            }) catch |err| {
                outcome.run_err = err;
            };
            outcome.cancel_preserved = if (io.checkCancel()) |_| false else |err| err == error.Canceled;
            return outcome;
        }
    };

    var future = try testing.io.concurrent(Task.run, .{ testing.io, silent.hostPort(), mock.hostPort() });
    errdefer _ = future.cancel(testing.io);
    try silent.stalled.wait(testing.io);

    const cancel_start = Io.Clock.awake.now(testing.io);
    const outcome = future.cancel(testing.io);
    const cancel_elapsed = cancel_start.durationTo(Io.Clock.awake.now(testing.io));

    try testing.expectEqual(@as(?root.RuntimeError, error.ConnectFailed), outcome.run_err);
    try testing.expect(outcome.cancel_preserved);
    try testing.expectEqual(@as(usize, 0), mock.posts.items.len);
    try testing.expect(cancel_elapsed.nanoseconds < Io.Duration.fromSeconds(5).nanoseconds);
}
