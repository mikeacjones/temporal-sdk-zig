//! Workflow activity operations (`Client.pauseActivity`, `Client.unpauseActivity`,
//! `Client.resetActivity`): protobuf request encoding, client-side validation, gRPC error
//! mapping, and dev-server E2E verification of pausing, resetting (`keep_paused`,
//! `reset_heartbeat`, S4 heartbeat flush), unpausing, cancellation details, and targeting by type.

const std = @import("std");
const activity_mod = @import("activity.zig");
const bridge = @import("bridge.zig");
const client_mod = @import("client.zig");
const failure_mod = @import("failure.zig");
const proto = @import("proto.zig");
const testing_mod = @import("testing.zig");
const workflow = @import("workflow.zig");

const Allocator = std.mem.Allocator;
const Client = client_mod.Client;
const GrpcRequest = bridge.Connection.GrpcRequest;
const WorkflowEnvironment = testing_mod.WorkflowEnvironment;
const wfs = proto.temporal.api.workflowservice.v1;
const testing = std.testing;

/// Nothing listens here: the in-process tests answer the client's RPCs directly.
const closed_port = "127.0.0.1:1";

const Answer = struct {
    rpc: []const u8,
    status_code: u32 = 0,
    message: []const u8 = "",
};

/// Serves a client connection's RPCs in-process, answering `GetSystemInfo` automatically,
/// validating method names against `answers`, and optionally copying request bytes into
/// `record_arena` for protobuf inspection.
const ActivityOpsServer = struct {
    answers: []const Answer,
    record_arena: ?Allocator = null,
    requests: std.ArrayList([]const u8) = .empty,
    mutex: std.Io.Mutex = .init,
    calls: usize = 0,
    override: bridge.Connection.GrpcOverride = .{ .handle = handle },

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *ActivityOpsServer = @ptrCast(@alignCast(ctx.?));
        if (std.mem.eql(u8, req.rpc(), "GetSystemInfo")) return req.respond(testing.allocator, .{});
        s.mutex.lockUncancelable(testing.io);
        const index = s.calls;
        s.calls += 1;
        const ok = if (s.record_arena) |a| blk: {
            const copy = a.dupe(u8, req.proto()) catch break :blk false;
            s.requests.append(a, copy) catch break :blk false;
            break :blk true;
        } else true;
        s.mutex.unlock(testing.io);
        if (!ok) return req.respond(testing.allocator, .{ .status_code = 8, .message = "OOM recording request" });
        if (index >= s.answers.len) return req.respond(testing.allocator, .{ .status_code = 9, .message = "unexpected extra RPC" });
        const answer = s.answers[index];
        if (!std.mem.eql(u8, req.rpc(), answer.rpc)) return req.respond(testing.allocator, .{ .status_code = 9, .message = "unexpected RPC method" });
        if (answer.status_code != 0) return req.respond(testing.allocator, .{ .status_code = answer.status_code, .message = answer.message });
        req.respond(testing.allocator, .{});
    }

    fn callCount(s: *ActivityOpsServer) usize {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return s.calls;
    }

    fn decode(s: *ActivityOpsServer, comptime Request: type, arena: Allocator, index: usize) !Request {
        s.mutex.lockUncancelable(testing.io);
        const bytes = if (index < s.requests.items.len) s.requests.items[index] else null;
        s.mutex.unlock(testing.io);
        const raw = bytes orelse return error.TestUnexpectedResult;
        var reader: std.Io.Reader = .fixed(raw);
        return Request.decode(&reader, arena);
    }
};

fn connectServer(c: *Client, server: *ActivityOpsServer) !void {
    server.override.ctx = server;
    const conn = try bridge.Connection.connect(testing.allocator, testing.io, c.shared.runtime, .{
        .target_url = "http://" ++ closed_port,
        .identity = c.identity,
        .grpc_override = &server.override,
        .retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 3, .max_elapsed_time_ms = 0 },
    }, null);
    c.shared.connection_mutex.lockUncancelable(testing.io);
    c.shared.connection = conn;
    c.shared.connection_mutex.unlock(testing.io);
}

// zlinter-disable no_deprecated - verifies workflow-activity PauseActivity/UnpauseActivity/ResetActivity protobuf requests and responses
test "pauseActivity, unpauseActivity, and resetActivity send the expected protobuf requests" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const answers = [_]Answer{
        .{ .rpc = "PauseActivity" },
        .{ .rpc = "PauseActivity" },
        .{ .rpc = "UnpauseActivity" },
        .{ .rpc = "UnpauseActivity" },
        .{ .rpc = "UnpauseActivity" },
        .{ .rpc = "ResetActivity" },
        .{ .rpc = "ResetActivity" },
        .{ .rpc = "ResetActivity" },
    };

    var record_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    var server: ActivityOpsServer = .{ .answers = &answers, .record_arena = record_arena.allocator() };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null });
    defer {
        c.close();
        server.mutex.lockUncancelable(testing.io);
        defer server.mutex.unlock(testing.io);
        record_arena.deinit();
    }
    try connectServer(&c, &server);

    // Pause by ID with default identity and generated request_id.
    try c.pauseActivity("wf-ops", "run-1", .{ .id = "act-1" }, .{ .reason = "maintenance" });
    {
        const req = try server.decode(wfs.PauseActivityRequest, a, 0);
        try testing.expectEqualStrings("default", req.namespace);
        try testing.expectEqualStrings("wf-ops", req.execution.?.workflow_id);
        try testing.expectEqualStrings("run-1", req.execution.?.run_id);
        try testing.expectEqualStrings(c.identity, req.identity);
        try testing.expectEqualStrings("maintenance", req.reason);
        try testing.expectEqual(@as(usize, 36), req.request_id.len);
        try testing.expectEqualStrings("act-1", req.activity.?.id);
    }

    // Pause by type with explicit identity and request_id.
    try c.pauseActivity("wf-ops", "", .{ .type = "Charge" }, .{
        .identity = "ops-tool",
        .reason = "upstream outage",
        .request_id = "req-pause-1",
    });
    {
        const req = try server.decode(wfs.PauseActivityRequest, a, 1);
        try testing.expectEqualStrings("wf-ops", req.execution.?.workflow_id);
        try testing.expectEqualStrings("", req.execution.?.run_id);
        try testing.expectEqualStrings("ops-tool", req.identity);
        try testing.expectEqualStrings("upstream outage", req.reason);
        try testing.expectEqualStrings("req-pause-1", req.request_id);
        try testing.expectEqualStrings("Charge", req.activity.?.type);
    }

    // Unpause by ID with all options set.
    try c.unpauseActivity("wf-ops", "run-1", .{ .id = "act-1" }, .{
        .identity = "ops-tool",
        .reset_attempts = true,
        .reset_heartbeat = true,
        .jitter = .fromMilliseconds(250),
    });
    {
        const req = try server.decode(wfs.UnpauseActivityRequest, a, 2);
        try testing.expectEqualStrings("default", req.namespace);
        try testing.expectEqualStrings("wf-ops", req.execution.?.workflow_id);
        try testing.expectEqualStrings("run-1", req.execution.?.run_id);
        try testing.expectEqualStrings("ops-tool", req.identity);
        try testing.expect(req.reset_attempts);
        try testing.expect(req.reset_heartbeat);
        try testing.expectEqual(@as(i64, 0), req.jitter.?.seconds);
        try testing.expectEqual(@as(i32, 250 * std.time.ns_per_ms), req.jitter.?.nanos);
        try testing.expectEqualStrings("act-1", req.activity.?.id);
    }

    // Unpause by type with defaults.
    try c.unpauseActivity("wf-ops", "", .{ .type = "Charge" }, .{});
    {
        const req = try server.decode(wfs.UnpauseActivityRequest, a, 3);
        try testing.expectEqualStrings(c.identity, req.identity);
        try testing.expect(!req.reset_attempts);
        try testing.expect(!req.reset_heartbeat);
        try testing.expect(req.jitter == null);
        try testing.expectEqualStrings("Charge", req.activity.?.type);
    }

    // Unpause all.
    try c.unpauseActivity("wf-ops", "", .all, .{});
    {
        const req = try server.decode(wfs.UnpauseActivityRequest, a, 4);
        try testing.expect(req.activity.?.unpause_all);
    }

    // Reset by ID with all options set.
    try c.resetActivity("wf-ops", "run-1", .{ .id = "act-1" }, .{
        .identity = "ops-tool",
        .reset_heartbeat = true,
        .keep_paused = true,
        .jitter = .fromSeconds(2),
        .restore_original_options = true,
    });
    {
        const req = try server.decode(wfs.ResetActivityRequest, a, 5);
        try testing.expectEqualStrings("default", req.namespace);
        try testing.expectEqualStrings("wf-ops", req.execution.?.workflow_id);
        try testing.expectEqualStrings("run-1", req.execution.?.run_id);
        try testing.expectEqualStrings("ops-tool", req.identity);
        try testing.expect(req.reset_heartbeat);
        try testing.expect(req.keep_paused);
        try testing.expectEqual(@as(i64, 2), req.jitter.?.seconds);
        try testing.expect(req.restore_original_options);
        try testing.expectEqualStrings("act-1", req.activity.?.id);
    }

    // Reset by type with defaults.
    try c.resetActivity("wf-ops", "", .{ .type = "Charge" }, .{});
    {
        const req = try server.decode(wfs.ResetActivityRequest, a, 6);
        try testing.expectEqualStrings(c.identity, req.identity);
        try testing.expect(!req.reset_heartbeat);
        try testing.expect(!req.keep_paused);
        try testing.expect(req.jitter == null);
        try testing.expect(!req.restore_original_options);
        try testing.expectEqualStrings("Charge", req.activity.?.type);
    }

    // Reset all (match_all).
    try c.resetActivity("wf-ops", "", .all, .{});
    {
        const req = try server.decode(wfs.ResetActivityRequest, a, 7);
        try testing.expect(req.activity.?.match_all);
    }
}
// zlinter-enable no_deprecated

test "pauseActivity, unpauseActivity, and resetActivity reject empty workflow_id or target before sending any RPC" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .logger = recorder.sink(),
    });
    defer c.close();
    var server: ActivityOpsServer = .{ .answers = &.{} };
    try connectServer(&c, &server);

    try testing.expectError(error.InvalidOptions, c.pauseActivity("", "", .{ .id = "a" }, .{}));
    try testing.expectError(error.InvalidOptions, c.pauseActivity("wf\n1", "", .{ .id = "" }, .{}));
    try testing.expectError(error.InvalidOptions, c.pauseActivity("wf-1", "", .{ .type = "" }, .{}));

    try testing.expectError(error.InvalidOptions, c.unpauseActivity("", "", .{ .id = "a" }, .{}));
    try testing.expectError(error.InvalidOptions, c.unpauseActivity("wf-1", "", .{ .id = "" }, .{}));
    try testing.expectError(error.InvalidOptions, c.unpauseActivity("wf-1", "", .{ .type = "" }, .{}));

    try testing.expectError(error.InvalidOptions, c.resetActivity("", "", .{ .id = "a" }, .{}));
    try testing.expectError(error.InvalidOptions, c.resetActivity("wf-1", "", .{ .id = "" }, .{}));
    try testing.expectError(error.InvalidOptions, c.resetActivity("wf-1", "", .{ .type = "" }, .{}));

    try testing.expectEqual(@as(usize, 0), server.callCount());

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const records = try recorder.records(arena_state.allocator());
    try testing.expectEqual(@as(usize, 9), records.len);
    for (records) |rec| try testing.expectEqual(std.log.Level.warn, rec.level);
    // Control characters in workflow_id are escaped in warnings.
    try testing.expect(std.mem.find(u8, records[1].message, "wf\\n1") != null);
}

test "pauseActivity, unpauseActivity, and resetActivity map NotFound, RpcFailed (logged at warn), and AlreadyExists" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .logger = recorder.sink(),
    });
    defer c.close();

    const answers = [_]Answer{
        .{ .rpc = "PauseActivity", .status_code = 5, .message = "activity not found" },
        .{ .rpc = "PauseActivity", .status_code = 9, .message = "activity already paused" },
        .{ .rpc = "PauseActivity", .status_code = 6, .message = "already exists" },
        .{ .rpc = "UnpauseActivity", .status_code = 5, .message = "activity not found" },
        .{ .rpc = "UnpauseActivity", .status_code = 9, .message = "activity not paused" },
        .{ .rpc = "UnpauseActivity", .status_code = 6, .message = "already exists" },
        .{ .rpc = "ResetActivity", .status_code = 5, .message = "activity not found" },
        .{ .rpc = "ResetActivity", .status_code = 9, .message = "reset refused" },
        .{ .rpc = "ResetActivity", .status_code = 6, .message = "already exists" },
    };
    var server: ActivityOpsServer = .{ .answers = &answers };
    try connectServer(&c, &server);

    try testing.expectError(error.NotFound, c.pauseActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));
    try testing.expectError(error.RpcFailed, c.pauseActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));
    try testing.expectError(error.InvalidResponse, c.pauseActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));

    try testing.expectError(error.NotFound, c.unpauseActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));
    try testing.expectError(error.RpcFailed, c.unpauseActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));
    try testing.expectError(error.InvalidResponse, c.unpauseActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));

    try testing.expectError(error.NotFound, c.resetActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));
    try testing.expectError(error.RpcFailed, c.resetActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));
    try testing.expectError(error.InvalidResponse, c.resetActivity("wf-refuse", "", .{ .id = "act-1" }, .{}));

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const records = try recorder.records(arena_state.allocator());
    try testing.expectEqual(@as(usize, 3), records.len);
    for (records) |rec| {
        try testing.expectEqual(std.log.Level.warn, rec.level);
        try testing.expect(std.mem.find(u8, rec.message, "wf-refuse") != null);
        try testing.expect(std.mem.find(u8, rec.message, "gRPC status 9") != null);
    }
}

const patience: std.Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(15), .clock = .awake } };

const ActivityOpsFixtures = struct {
    var mutex: std.Io.Mutex = .init;
    var running_started: std.Io.Event = .unset;
    var cancel_seen: std.Io.Event = .unset;
    var allow_complete: std.atomic.Value(bool) = .init(false);
    var fail_before_attempt: std.atomic.Value(u32) = .init(1);
    var cancel_heartbeat_label: ?[]const u8 = null;
    var cancel_reason: ?activity_mod.CancelReason = null;
    var cancel_details: ?activity_mod.CancellationDetails = null;

    fn reset() void {
        running_started = .unset;
        cancel_seen = .unset;
        allow_complete.store(false, .release);
        fail_before_attempt.store(1, .release);
        cancel_heartbeat_label = null;
        cancel_reason = null;
        cancel_details = null;
    }

    /// Completes immediately on attempt entry if `allow_complete` is set (returning any
    /// incoming heartbeat detail in the result); otherwise fails attempts below
    /// `fail_before_attempt`, then heartbeats every 50 ms until canceled (optionally
    /// recording a final `cancel_heartbeat_label` heartbeat while cleaning up).
    fn work(ctx: *activity_mod.Context, label: []const u8) ![]const u8 {
        if (allow_complete.load(.acquire)) {
            const hb: []const u8 = if (ctx.hasHeartbeatDetails()) try ctx.heartbeatDetails([]const u8) else "none";
            return ctx.allocator().print("done:{s}:attempt={d}:hb={s}", .{ label, ctx.info().attempt, hb });
        }
        if (ctx.info().attempt < fail_before_attempt.load(.acquire)) return error.TransientFailure;
        ctx.heartbeat(label);
        running_started.set(ctx.io());
        while (true) {
            ctx.heartbeat(label);
            ctx.io().sleep(.fromMilliseconds(50), .awake) catch |err| {
                if (err == error.Canceled) {
                    const final_hb = blk: {
                        mutex.lockUncancelable(ctx.io());
                        defer mutex.unlock(ctx.io());
                        cancel_reason = ctx.cancelReason();
                        cancel_details = ctx.cancellationDetails();
                        cancel_seen.set(ctx.io());
                        break :blk cancel_heartbeat_label;
                    };
                    if (final_hb) |hb| ctx.heartbeat(hb);
                }
                return err;
            };
        }
    }
    const Work = activity_mod.Def("OpsWork", work);

    fn runSingle(ctx: *workflow.Context, activity_id: []const u8, label: []const u8, max_attempts: i32) ![]const u8 {
        return ctx.executeActivity(Work, .{
            .activity_id = activity_id,
            .start_to_close_timeout = .fromSeconds(60),
            .heartbeat_timeout = .fromSeconds(5),
            .retry_policy = .{
                .initial_interval = .fromMilliseconds(100),
                .backoff_coefficient = 1.0,
                .maximum_attempts = max_attempts,
            },
        }, .{label}).get();
    }
    const RunSingle = workflow.Def("OpsRunSingle", runSingle);
};

const PendingActivityWait = struct {
    min_attempt: i32 = 1,
    require_heartbeat: bool = false,
    require_paused: bool = false,
};

fn waitPendingActivity(
    c: *Client,
    workflow_id: []const u8,
    run_id: []const u8,
    what: []const u8,
    want: PendingActivityWait,
) !i32 {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const deadline = std.Io.Timestamp.now(testing.io, .awake).addDuration(.fromSeconds(30));
    while (true) {
        _ = scratch.reset(.retain_capacity);
        const desc = try c.describeWorkflow(scratch.allocator(), workflow_id, run_id);
        if (desc.pending_activities.len == 1) {
            const act = desc.pending_activities[0];
            const attempt_ok = act.attempt >= want.min_attempt;
            const hb_ok = !want.require_heartbeat or act.last_heartbeat_time != null;
            const paused_ok = !want.require_paused or (act.state == .paused and act.raw.paused);
            if (attempt_ok and hb_ok and paused_ok) return act.attempt;
        }
        if (std.Io.Timestamp.now(testing.io, .awake).nanoseconds >= deadline.nanoseconds) {
            std.log.warn("timed out after 30 s waiting for {s} on workflow {s}", .{ what, workflow_id });
            return error.TestUnexpectedResult;
        }
        try testing.io.sleep(.fromMilliseconds(50), .awake);
    }
}

test "dev server: workflow activity pause, reset (with keep_paused and reset_heartbeat), unpause, and targeting by type" {
    ActivityOpsFixtures.reset();
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(ActivityOpsFixtures.RunSingle);
    try env.registerActivity(ActivityOpsFixtures.Work);
    env.worker.options.default_heartbeat_throttle_interval = .fromMilliseconds(200);
    env.worker.options.max_heartbeat_throttle_interval = .fromMilliseconds(200);
    try env.startWorker();

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const c = &env.client;

    // 1. Pause a retrying running heartbeating activity (attempt 2) by ID, observe .paused
    //    cancel reason & details and PendingActivity paused state, reset with keep_paused +
    //    reset_heartbeat, then unpause to completion and verify reset attempt 1 and cleared
    //    heartbeat details.
    {
        ActivityOpsFixtures.fail_before_attempt.store(2, .release);
        var run = try env.startWorkflow(ActivityOpsFixtures.RunSingle, .{ .id = "wf-ops-pause-reset", .task_queue = "" }, .{ "op-act-1", "progress-v1", @as(i32, 0) });
        defer run.deinit();
        errdefer c.terminateWorkflow(run.id, run.run_id, "test failed") catch {};

        try ActivityOpsFixtures.running_started.waitTimeout(testing.io, patience);
        // Wait for the server to record attempt 2's first heartbeat.
        _ = try waitPendingActivity(c, run.id, run.run_id, "attempt 2 heartbeat", .{
            .min_attempt = 2,
            .require_heartbeat = true,
        });

        try c.pauseActivity(run.id, run.run_id, .{ .id = "op-act-1" }, .{ .reason = "maintenance window" });
        try ActivityOpsFixtures.cancel_seen.waitTimeout(testing.io, patience);
        try testing.expectEqual(activity_mod.CancelReason.paused, ActivityOpsFixtures.cancel_reason.?);
        try testing.expectEqual(activity_mod.CancellationDetails{ .paused = true }, ActivityOpsFixtures.cancel_details.?);

        // Wait until describeWorkflow reports the pending activity in paused state.
        const paused_attempt = try waitPendingActivity(c, run.id, run.run_id, "paused pending activity", .{
            .require_paused = true,
        });
        try testing.expect(paused_attempt >= 3);

        // Reset while paused with keep_paused = true and reset_heartbeat = true.
        try c.resetActivity(run.id, run.run_id, .{ .id = "op-act-1" }, .{
            .reset_heartbeat = true,
            .keep_paused = true,
        });
        {
            const desc = try c.describeWorkflow(a, run.id, run.run_id);
            try testing.expectEqual(@as(usize, 1), desc.pending_activities.len);
            try testing.expectEqual(client_mod.PendingActivityState.paused, desc.pending_activities[0].state);
            try testing.expectEqual(@as(i32, 1), desc.pending_activities[0].attempt);
        }

        // Unpause and let the reset attempt 1 run to completion.
        ActivityOpsFixtures.allow_complete.store(true, .release);
        try c.unpauseActivity(run.id, run.run_id, .{ .id = "op-act-1" }, .{});
        const out = try run.get(a);
        try testing.expectEqualStrings("done:progress-v1:attempt=1:hb=none", out);
    }

    // 2. Reset a RUNNING heartbeating activity (attempt 1) with reset_heartbeat = true:
    //    must observe .reset cancel reason & details, advance to attempt 2 (because the
    //    worker's ActivityReset failure counts against the retry policy), and must NOT
    //    resurrect cleared heartbeat details even when the attempt records a cleanup
    //    heartbeat on cancel.
    {
        ActivityOpsFixtures.reset();
        ActivityOpsFixtures.cancel_heartbeat_label = "cleanup-ignored";
        var run = try env.startWorkflow(ActivityOpsFixtures.RunSingle, .{ .id = "wf-ops-reset-running", .task_queue = "" }, .{ "op-act-2", "stale-hb", @as(i32, 0) });
        defer run.deinit();
        errdefer c.terminateWorkflow(run.id, run.run_id, "test failed") catch {};

        try ActivityOpsFixtures.running_started.waitTimeout(testing.io, patience);
        _ = try waitPendingActivity(c, run.id, run.run_id, "attempt 1 heartbeat", .{ .require_heartbeat = true });

        ActivityOpsFixtures.allow_complete.store(true, .release);
        try c.resetActivity(run.id, run.run_id, .{ .id = "op-act-2" }, .{ .reset_heartbeat = true });
        try ActivityOpsFixtures.cancel_seen.waitTimeout(testing.io, patience);
        try testing.expectEqual(activity_mod.CancelReason.reset, ActivityOpsFixtures.cancel_reason.?);
        try testing.expect(ActivityOpsFixtures.cancel_details.?.reset);

        const out = try run.get(a);
        try testing.expectEqualStrings("done:stale-hb:attempt=2:hb=none", out);
    }

    // 3. Reset a RUNNING heartbeating activity (attempt 1) with reset_heartbeat = false:
    //    advances to attempt 2, and a throttled heartbeat recorded while cleaning up IS
    //    flushed (guarantee S4) and delivered to the next attempt.
    {
        ActivityOpsFixtures.reset();
        ActivityOpsFixtures.cancel_heartbeat_label = "newest-hb";
        var run = try env.startWorkflow(ActivityOpsFixtures.RunSingle, .{ .id = "wf-ops-reset-keep-hb", .task_queue = "" }, .{ "op-act-3", "old-hb", @as(i32, 0) });
        defer run.deinit();
        errdefer c.terminateWorkflow(run.id, run.run_id, "test failed") catch {};

        try ActivityOpsFixtures.running_started.waitTimeout(testing.io, patience);
        _ = try waitPendingActivity(c, run.id, run.run_id, "attempt 1 heartbeat", .{ .require_heartbeat = true });

        ActivityOpsFixtures.allow_complete.store(true, .release);
        try c.resetActivity(run.id, run.run_id, .{ .id = "op-act-3" }, .{ .reset_heartbeat = false });
        try ActivityOpsFixtures.cancel_seen.waitTimeout(testing.io, patience);
        try testing.expectEqual(activity_mod.CancelReason.reset, ActivityOpsFixtures.cancel_reason.?);

        const out = try run.get(a);
        try testing.expectEqualStrings("done:old-hb:attempt=2:hb=newest-hb", out);
    }

    // 4. Reset a RUNNING heartbeating activity (attempt 1) when retry_policy.maximum_attempts
    //    is 1: the ActivityReset failure exhausts the retry policy, so no retry is scheduled
    //    and the workflow fails with ActivityReset as the root cause.
    {
        ActivityOpsFixtures.reset();
        var run = try env.startWorkflow(ActivityOpsFixtures.RunSingle, .{ .id = "wf-ops-reset-max-attempts", .task_queue = "" }, .{ "op-act-max1", "one-shot", @as(i32, 1) });
        defer run.deinit();
        errdefer c.terminateWorkflow(run.id, run.run_id, "test failed") catch {};

        try ActivityOpsFixtures.running_started.waitTimeout(testing.io, patience);
        _ = try waitPendingActivity(c, run.id, run.run_id, "attempt 1 heartbeat", .{ .require_heartbeat = true });

        try c.resetActivity(run.id, run.run_id, .{ .id = "op-act-max1" }, .{});
        try ActivityOpsFixtures.cancel_seen.waitTimeout(testing.io, patience);
        try testing.expectEqual(activity_mod.CancelReason.reset, ActivityOpsFixtures.cancel_reason.?);
        try testing.expect(ActivityOpsFixtures.cancel_details.?.reset);

        try testing.expectError(error.WorkflowFailed, run.get(a));
        const desc = try c.describeWorkflow(a, run.id, run.run_id);
        try testing.expectEqual(@as(usize, 0), desc.pending_activities.len);
        const fail = run.failure() orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings("ActivityReset", failure_mod.applicationType(failure_mod.rootCause(fail).*) orelse "");
    }

    // 5. Combined pause + reset (with keep_paused + reset_heartbeat) on a running activity
    //    delivers both .paused and .reset in cancellationDetails (or .paused if the pause
    //    heartbeat landed first), keeps cleared details cleared, and unpauses cleanly via
    //    `.all` at the paused attempt recorded in describeWorkflow.
    {
        ActivityOpsFixtures.reset();
        ActivityOpsFixtures.cancel_heartbeat_label = "cleanup-ignored";
        var run = try env.startWorkflow(ActivityOpsFixtures.RunSingle, .{ .id = "wf-ops-pause-and-reset", .task_queue = "" }, .{ "op-act-4", "before-pause-reset", @as(i32, 0) });
        defer run.deinit();
        errdefer c.terminateWorkflow(run.id, run.run_id, "test failed") catch {};

        try ActivityOpsFixtures.running_started.waitTimeout(testing.io, patience);
        _ = try waitPendingActivity(c, run.id, run.run_id, "attempt 1 heartbeat", .{ .require_heartbeat = true });

        try c.pauseActivity(run.id, run.run_id, .{ .id = "op-act-4" }, .{ .reason = "combined" });
        try c.resetActivity(run.id, run.run_id, .{ .id = "op-act-4" }, .{ .reset_heartbeat = true, .keep_paused = true });
        try ActivityOpsFixtures.cancel_seen.waitTimeout(testing.io, patience);
        const saw_reset = ActivityOpsFixtures.cancel_reason == .reset;
        if (saw_reset) {
            try testing.expectEqual(activity_mod.CancellationDetails{ .paused = true, .reset = true }, ActivityOpsFixtures.cancel_details.?);
        } else {
            try testing.expectEqual(activity_mod.CancelReason.paused, ActivityOpsFixtures.cancel_reason.?);
            try testing.expect(ActivityOpsFixtures.cancel_details.?.paused);
        }

        const paused_attempt = try waitPendingActivity(c, run.id, run.run_id, "paused pending activity after pause+reset", .{
            .require_paused = true,
        });
        if (saw_reset) {
            try testing.expectEqual(@as(i32, 2), paused_attempt);
        } else {
            try testing.expect(paused_attempt == 1 or paused_attempt == 2);
        }

        ActivityOpsFixtures.allow_complete.store(true, .release);
        try c.unpauseActivity(run.id, run.run_id, .all, .{});
        const out = try run.get(a);
        const expected = try a.print("done:before-pause-reset:attempt={d}:hb=none", .{paused_attempt});
        try testing.expectEqualStrings(expected, out);
    }

    // 6. Target by activity type (pause by type, unpause by type with reset_attempts).
    {
        ActivityOpsFixtures.reset();
        var run = try env.startWorkflow(ActivityOpsFixtures.RunSingle, .{ .id = "wf-ops-by-type", .task_queue = "" }, .{ "op-act-5", "by-type", @as(i32, 0) });
        defer run.deinit();
        errdefer c.terminateWorkflow(run.id, run.run_id, "test failed") catch {};

        try ActivityOpsFixtures.running_started.waitTimeout(testing.io, patience);
        try c.pauseActivity(run.id, run.run_id, .{ .type = ActivityOpsFixtures.Work.activity_name }, .{ .reason = "pause by type" });
        try ActivityOpsFixtures.cancel_seen.waitTimeout(testing.io, patience);
        try testing.expectEqual(activity_mod.CancelReason.paused, ActivityOpsFixtures.cancel_reason.?);
        _ = try waitPendingActivity(c, run.id, run.run_id, "paused pending activity by type", .{
            .require_paused = true,
        });

        // Unknown activity ID on an open workflow returns NotFound.
        try testing.expectError(error.NotFound, c.pauseActivity(run.id, run.run_id, .{ .id = "no-such-act" }, .{}));
        try testing.expectError(error.NotFound, c.unpauseActivity(run.id, run.run_id, .{ .id = "no-such-act" }, .{}));
        try testing.expectError(error.NotFound, c.resetActivity(run.id, run.run_id, .{ .id = "no-such-act" }, .{}));

        ActivityOpsFixtures.allow_complete.store(true, .release);
        try c.unpauseActivity(run.id, run.run_id, .{ .type = ActivityOpsFixtures.Work.activity_name }, .{ .reset_attempts = true });
        const out = try run.get(a);
        try testing.expectEqualStrings("done:by-type:attempt=1:hb=by-type", out);
    }

    // 7. Unknown workflow returns error.NotFound for all three operations.
    try testing.expectError(error.NotFound, c.pauseActivity("no-such-workflow", "", .{ .id = "a" }, .{}));
    try testing.expectError(error.NotFound, c.unpauseActivity("no-such-workflow", "", .{ .id = "a" }, .{}));
    try testing.expectError(error.NotFound, c.resetActivity("no-such-workflow", "", .{ .id = "a" }, .{}));
}
