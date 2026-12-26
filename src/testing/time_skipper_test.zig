//! Hermetic `GrpcOverride` unit tests for `testing.TimeSkipper` and
//! `testing.TimeSkippingInterceptor` (`TimeSkipper.Interceptor`).

const std = @import("std");
const bridge = @import("../bridge.zig");
const client_mod = @import("../client.zig");
const interceptor_mod = @import("../interceptor.zig");
const proto = @import("../proto.zig");
const schedule = @import("../schedule.zig");
const temporal = @import("../temporal.zig");
const testing_mod = @import("../testing.zig");
const workflow = @import("../workflow.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Client = client_mod.Client;
const GrpcRequest = bridge.Connection.GrpcRequest;
const LogRecorder = testing_mod.LogRecorder;
const TimeSkipper = testing_mod.TimeSkipper;
const TimeSkippingInterceptor = testing_mod.TimeSkippingInterceptor;
const wfs = proto.temporal.api.workflowservice.v1;
const common = proto.temporal.api.common.v1;
const testing = std.testing;

/// Nothing listens here: the in-process tests answer the client's RPCs directly.
const closed_port = "127.0.0.1:1";

const Answer = struct {
    rpc: []const u8,
    status_code: u32 = 0,
    message: []const u8 = "",
    proto: []const u8 = "",
    /// Hold the reply until `WireServer.cancelDelays()` sets `stop`.
    hold_until_stop: bool = false,
};

const RecordedCall = struct {
    rpc: []const u8,
    proto: []const u8,
    grpc_timeout: ?[]const u8 = null,
    custom_header: ?[]const u8 = null,
};

/// Serves a connection's RPCs in-process via `GrpcOverride`, answering `GetSystemInfo`
/// automatically and recording each request's wire bytes.
const WireServer = struct {
    answers: []const Answer,
    repeat_last: bool = false,
    on_call_event: ?*Io.Event = null,
    stop: Io.Event = .unset,
    record_arena: std.heap.ArenaAllocator = .init(testing.allocator),
    calls: std.ArrayList(RecordedCall) = .empty,
    mutex: Io.Mutex = .init,
    override: bridge.Connection.GrpcOverride = .{ .handle = handle },

    fn cancelDelays(s: *WireServer) void {
        s.stop.set(testing.io);
    }

    fn deinit(s: *WireServer) void {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        s.record_arena.deinit();
    }

    fn connect(s: *WireServer, options: struct {
        logger: ?@import("../log.zig").Sink = null,
        interceptors: []const interceptor_mod.Client = &.{},
        rpc_timeout: ?Io.Duration = null,
        retry: bridge.Connection.Options.Retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 0, .max_elapsed_time_ms = 0 },
    }) !Client {
        var c = try Client.init(testing.allocator, testing.io, .{
            .host_port = closed_port,
            .core_log_level = null,
            .logger = options.logger,
            .interceptors = options.interceptors,
            .rpc_timeout = options.rpc_timeout,
        });
        errdefer c.close();
        s.override.ctx = s;
        const conn = try bridge.Connection.connect(testing.allocator, testing.io, c.shared.runtime, .{
            .target_url = "http://" ++ closed_port,
            .identity = c.identity,
            .grpc_override = &s.override,
            .retry = options.retry,
        }, null);
        c.shared.connection_mutex.lockUncancelable(testing.io);
        c.shared.connection = conn;
        c.shared.connection_mutex.unlock(testing.io);
        return c;
    }

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *WireServer = @ptrCast(@alignCast(ctx.?));
        if (std.mem.eql(u8, req.rpc(), "GetSystemInfo")) return req.respond(testing.allocator, .{});
        s.mutex.lockUncancelable(testing.io);
        const index = s.calls.items.len;
        const ok = s.recordLocked(req);
        s.mutex.unlock(testing.io);
        if (!ok) return req.respond(testing.allocator, .{ .status_code = 13, .message = "OOM recording request" });

        const answer = blk: {
            if (index < s.answers.len) break :blk s.answers[index];
            if (s.repeat_last and s.answers.len > 0) break :blk s.answers[s.answers.len - 1];
            return req.respond(testing.allocator, .{ .status_code = 9, .message = "unexpected extra RPC" });
        };
        if (!std.mem.eql(u8, req.rpc(), answer.rpc)) {
            return req.respond(testing.allocator, .{ .status_code = 9, .message = "unexpected RPC method" });
        }
        // Signal before holding/responding so `handle` never touches `s` after `req.respond` wakes the caller.
        if (s.on_call_event) |ev| ev.set(testing.io);
        if (answer.hold_until_stop) {
            s.stop.waitUncancelable(testing.io);
        }
        if (answer.status_code != 0) {
            req.respond(testing.allocator, .{ .status_code = answer.status_code, .message = answer.message });
        } else {
            req.respond(testing.allocator, .{ .proto = answer.proto });
        }
    }

    fn recordLocked(s: *WireServer, req: GrpcRequest) bool {
        const a = s.record_arena.allocator();
        const rpc_copy = a.dupe(u8, req.rpc()) catch return false;
        const proto_copy = a.dupe(u8, req.proto()) catch return false;
        const grpc_timeout = if (req.header("grpc-timeout")) |v| (a.dupe(u8, v) catch return false) else null;
        const custom_header = if (req.header("x-ts-view")) |v| (a.dupe(u8, v) catch return false) else null;
        s.calls.append(a, .{
            .rpc = rpc_copy,
            .proto = proto_copy,
            .grpc_timeout = grpc_timeout,
            .custom_header = custom_header,
        }) catch return false;
        return true;
    }

    fn call(s: *WireServer, index: usize) !RecordedCall {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        if (index >= s.calls.items.len) return error.TestUnexpectedResult;
        return s.calls.items[index];
    }

    fn callCount(s: *WireServer) usize {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return s.calls.items.len;
    }

    fn decode(s: *WireServer, comptime Request: type, arena: Allocator, index: usize) !Request {
        const rec = try s.call(index);
        var reader: Io.Reader = .fixed(rec.proto);
        return Request.decode(&reader, arena);
    }
};

/// Wraps `std.testing.allocator` to measure allocations made into a caller's arena.
const CountingAllocator = struct {
    child: Allocator,
    alloc_count: usize = 0,
    bytes_allocated: usize = 0,

    fn allocator(self: *CountingAllocator) Allocator {
        return .{
            .ptr = self,
            .vtable = &.{
                .alloc = alloc,
                .resize = resize,
                .remap = remap,
                .free = free,
            },
        };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        const ptr = self.child.rawAlloc(len, alignment, ret_addr) orelse return null;
        self.alloc_count += 1;
        self.bytes_allocated += len;
        return ptr;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        return self.child.rawResize(memory, alignment, new_len, ret_addr);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        return self.child.rawRemap(memory, alignment, new_len, ret_addr);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.child.rawFree(memory, alignment, ret_addr);
    }
};

fn encodeProto(arena: Allocator, msg: anytype) ![]const u8 {
    var out: Io.Writer.Allocating = .init(arena);
    try msg.encode(&out.writer, arena);
    return out.written();
}

fn hasLogContaining(recorder: *LogRecorder, arena: Allocator, level: @import("../log.zig").Level, needle: []const u8) !bool {
    const records = try recorder.records(arena);
    for (records) |rec| {
        if (rec.level == level and std.mem.find(u8, rec.message, needle) != null) return true;
    }
    return false;
}

fn expectUuidV4(id: []const u8) !void {
    try testing.expectEqual(@as(usize, 36), id.len);
    try testing.expectEqual(@as(u8, '-'), id[8]);
    try testing.expectEqual(@as(u8, '-'), id[13]);
    try testing.expectEqual(@as(u8, '4'), id[14]);
    try testing.expectEqual(@as(u8, '-'), id[18]);
    try testing.expectEqual(@as(u8, '-'), id[23]);
}

const Fixtures = struct {
    fn dummyWf(_: *workflow.Context) !void {}
    const DummyWf = workflow.Def("DummyWf", dummyWf);
    const Ping = workflow.SignalDef("ping", fn () void);
    const Poke = workflow.UpdateDef("poke", fn () void);
};

fn baseScheduleProto(arena: Allocator) !proto.temporal.api.schedule.v1.Schedule {
    const sched: schedule.Schedule = .{
        .action = try schedule.startWorkflow(arena, Fixtures.DummyWf, .{}, .{ .id = "wf-sched", .task_queue = "tq" }),
        .spec = .{ .intervals = &.{.{ .every = .fromSeconds(60) }} },
    };
    return sched.toProto(arena, null);
}

fn encodeScheduleDescribe(
    arena: Allocator,
    base_sched: proto.temporal.api.schedule.v1.Schedule,
    ts_info: ?common.TimeSkippingInfo,
) ![]const u8 {
    return encodeProto(arena, wfs.DescribeScheduleResponse{
        .schedule = base_sched,
        .info = .{
            .action_count = 1,
            .time_skipping_info = ts_info,
        },
    });
}

test "TimeSkipper types are re-exported from temporal.testing" {
    try testing.expect(temporal.testing.TimeSkipper == TimeSkipper);
    try testing.expect(temporal.testing.TimeSkippingInterceptor == TimeSkipper.Interceptor);
    try testing.expect(temporal.testing.TimeSkippingConfig == client_mod.TimeSkippingConfig);
    try testing.expect(temporal.testing.FastForwardConfig == client_mod.FastForwardConfig);
    try testing.expect(temporal.testing.TimeSkippingInfo == client_mod.TimeSkippingInfo);
    try testing.expect(temporal.testing.TimeSkippingFastForwardInfo == client_mod.TimeSkippingFastForwardInfo);
}

test "TimeSkipper Interceptor stamps unset requests, preserves explicit configs, and toggles with setEnabled" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var multi_responses: std.ArrayList(wfs.ExecuteMultiOperationResponse.Response) = .empty;
    try multi_responses.appendSlice(a, &.{
        .{ .response = .{ .start_workflow = .{ .run_id = "run-uwas" } } },
        .{ .response = .{ .update_workflow = .{ .stage = .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED } } },
    });
    const multi_resp = try encodeProto(a, wfs.ExecuteMultiOperationResponse{ .responses = multi_responses });
    const start_resp = try encodeProto(a, wfs.StartWorkflowExecutionResponse{ .run_id = "run-1" });
    const sws_resp = try encodeProto(a, wfs.SignalWithStartWorkflowExecutionResponse{ .run_id = "run-sws" });

    const answers = [_]Answer{
        // Enabled: default stamping on all 5 cases (start, sws, multi, create schedule null/non-null initial_patch).
        .{ .rpc = "StartWorkflowExecution", .proto = start_resp },
        .{ .rpc = "SignalWithStartWorkflowExecution", .proto = sws_resp },
        .{ .rpc = "ExecuteMultiOperation", .proto = multi_resp },
        .{ .rpc = "CreateSchedule" },
        .{ .rpc = "CreateSchedule" },
        // Enabled: explicit caller configs (including enabled=false) must never be overwritten.
        .{ .rpc = "StartWorkflowExecution", .proto = start_resp },
        .{ .rpc = "SignalWithStartWorkflowExecution", .proto = sws_resp },
        .{ .rpc = "ExecuteMultiOperation", .proto = multi_resp },
        .{ .rpc = "CreateSchedule" },
        // Disabled: no stamping on any of the 4 request types.
        .{ .rpc = "StartWorkflowExecution", .proto = start_resp },
        .{ .rpc = "SignalWithStartWorkflowExecution", .proto = sws_resp },
        .{ .rpc = "ExecuteMultiOperation", .proto = multi_resp },
        .{ .rpc = "CreateSchedule" },
        // Re-enabled: stamping resumes.
        .{ .rpc = "StartWorkflowExecution", .proto = start_resp },
    };

    const default_cfg: testing_mod.TimeSkippingConfig = .{
        .enabled = true,
        .disable_propagation = true,
        .max_session_skip_count = 42,
    };
    const default_pb: ?common.TimeSkippingConfig = default_cfg.toProto();

    var ic = TimeSkippingInterceptor.init(default_cfg);
    try testing.expect(ic.isEnabled());
    const interceptors = [_]interceptor_mod.Client{ic.interceptor()};

    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{ .interceptors = &interceptors });
    defer c.close();

    const sched: schedule.Schedule = .{
        .action = try schedule.startWorkflow(a, Fixtures.DummyWf, .{}, .{ .id = "wf-s", .task_queue = "tq" }),
        .spec = .{ .intervals = &.{.{ .every = .fromSeconds(60) }} },
    };

    // 0..4: enabled, no caller config -> stamped.
    var r0 = try c.executeWorkflow(Fixtures.DummyWf, .{ .id = "wf-0", .task_queue = "tq" }, .{});
    defer r0.deinit();
    var r1 = try c.signalWithStartWorkflow(Fixtures.DummyWf, .{ .id = "wf-1", .task_queue = "tq" }, .{}, Fixtures.Ping, .{});
    defer r1.deinit();
    var upd2 = try c.updateWithStartWorkflow(Fixtures.DummyWf, .{ .id = "wf-2", .task_queue = "tq", .id_conflict_policy = .use_existing }, .{}, Fixtures.Poke, .{}, .{ .wait_for_stage = .completed });
    defer upd2.deinit();
    var s3 = try c.createSchedule("sched-null-patch", .{ .schedule = sched });
    defer s3.deinit();
    var s4 = try c.createSchedule("sched-existing-patch", .{
        .schedule = sched,
        .trigger_immediately = true,
        .backfill = &.{.{
            .start = .fromNanoseconds(1_700_000_000 * std.time.ns_per_s),
            .end = .fromNanoseconds(1_700_003_600 * std.time.ns_per_s),
        }},
    });
    defer s4.deinit();

    // 5..8: enabled, explicit caller config (including .{ .enabled = false }) -> preserved.
    const explicit_off: testing_mod.TimeSkippingConfig = .{ .enabled = false };
    const explicit_off_pb: ?common.TimeSkippingConfig = explicit_off.toProto();
    const explicit_custom: testing_mod.TimeSkippingConfig = .{ .enabled = true, .max_session_skip_count = 7 };
    const explicit_custom_pb: ?common.TimeSkippingConfig = explicit_custom.toProto();

    var r5 = try c.executeWorkflow(Fixtures.DummyWf, .{ .id = "wf-5", .task_queue = "tq", .time_skipping_config = explicit_off }, .{});
    defer r5.deinit();
    var r6 = try c.signalWithStartWorkflow(Fixtures.DummyWf, .{ .id = "wf-6", .task_queue = "tq", .time_skipping_config = explicit_off }, .{}, Fixtures.Ping, .{});
    defer r6.deinit();
    var upd7 = try c.updateWithStartWorkflow(Fixtures.DummyWf, .{ .id = "wf-7", .task_queue = "tq", .id_conflict_policy = .use_existing, .time_skipping_config = explicit_custom }, .{}, Fixtures.Poke, .{}, .{ .wait_for_stage = .completed });
    defer upd7.deinit();
    var s8 = try c.createSchedule("sched-explicit-off", .{ .schedule = sched, .time_skipping_config = explicit_off });
    defer s8.deinit();

    // 9..12: disabled -> nothing stamped.
    ic.setEnabled(false);
    try testing.expect(!ic.isEnabled());
    var r9 = try c.executeWorkflow(Fixtures.DummyWf, .{ .id = "wf-9", .task_queue = "tq" }, .{});
    defer r9.deinit();
    var r10 = try c.signalWithStartWorkflow(Fixtures.DummyWf, .{ .id = "wf-10", .task_queue = "tq" }, .{}, Fixtures.Ping, .{});
    defer r10.deinit();
    var upd11 = try c.updateWithStartWorkflow(Fixtures.DummyWf, .{ .id = "wf-11", .task_queue = "tq", .id_conflict_policy = .use_existing }, .{}, Fixtures.Poke, .{}, .{ .wait_for_stage = .completed });
    defer upd11.deinit();
    var s12 = try c.createSchedule("sched-disabled", .{ .schedule = sched });
    defer s12.deinit();

    // 13: re-enabled -> stamping resumes.
    ic.setEnabled(true);
    try testing.expect(ic.isEnabled());
    var r13 = try c.executeWorkflow(Fixtures.DummyWf, .{ .id = "wf-13", .task_queue = "tq" }, .{});
    defer r13.deinit();

    try testing.expectEqual(@as(usize, 14), server.callCount());

    // Verify 0..4 stamped.
    try testing.expectEqualDeep(default_pb, (try server.decode(wfs.StartWorkflowExecutionRequest, a, 0)).time_skipping_config);
    try testing.expectEqualDeep(default_pb, (try server.decode(wfs.SignalWithStartWorkflowExecutionRequest, a, 1)).time_skipping_config);
    try testing.expectEqualDeep(default_pb, (try server.decode(wfs.ExecuteMultiOperationRequest, a, 2)).operations.items[0].operation.?.start_workflow.time_skipping_config);
    const req3 = try server.decode(wfs.CreateScheduleRequest, a, 3);
    try testing.expectEqualDeep(default_pb, req3.initial_patch.?.time_skipping_config);
    try testing.expectEqual(@as(?proto.temporal.api.schedule.v1.TriggerImmediatelyRequest, null), req3.initial_patch.?.trigger_immediately);
    const req4 = try server.decode(wfs.CreateScheduleRequest, a, 4);
    try testing.expect(req4.initial_patch.?.trigger_immediately != null);
    try testing.expectEqual(@as(usize, 1), req4.initial_patch.?.backfill_request.items.len);
    try testing.expectEqualDeep(default_pb, req4.initial_patch.?.time_skipping_config);

    // Verify 5..8 preserved explicit configs.
    try testing.expectEqualDeep(explicit_off_pb, (try server.decode(wfs.StartWorkflowExecutionRequest, a, 5)).time_skipping_config);
    try testing.expectEqualDeep(explicit_off_pb, (try server.decode(wfs.SignalWithStartWorkflowExecutionRequest, a, 6)).time_skipping_config);
    try testing.expectEqualDeep(explicit_custom_pb, (try server.decode(wfs.ExecuteMultiOperationRequest, a, 7)).operations.items[0].operation.?.start_workflow.time_skipping_config);
    try testing.expectEqualDeep(explicit_off_pb, (try server.decode(wfs.CreateScheduleRequest, a, 8)).initial_patch.?.time_skipping_config);

    // Verify 9..12 unstamped.
    try testing.expectEqual(@as(?common.TimeSkippingConfig, null), (try server.decode(wfs.StartWorkflowExecutionRequest, a, 9)).time_skipping_config);
    try testing.expectEqual(@as(?common.TimeSkippingConfig, null), (try server.decode(wfs.SignalWithStartWorkflowExecutionRequest, a, 10)).time_skipping_config);
    try testing.expectEqual(@as(?common.TimeSkippingConfig, null), (try server.decode(wfs.ExecuteMultiOperationRequest, a, 11)).operations.items[0].operation.?.start_workflow.time_skipping_config);
    try testing.expectEqual(@as(?proto.temporal.api.schedule.v1.SchedulePatch, null), (try server.decode(wfs.CreateScheduleRequest, a, 12)).initial_patch);

    // Verify 13 stamped again.
    try testing.expectEqualDeep(default_pb, (try server.decode(wfs.StartWorkflowExecutionRequest, a, 13)).time_skipping_config);
}

test "TimeSkipper fastForwardWorkflow generates UUID, sends caller run_id on update and empty run_id on poll, retries without growing caller arena" {
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();

    const upd_resp = try encodeProto(sa, wfs.UpdateWorkflowExecutionOptionsResponse{});
    const poll_timeout = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT,
    });
    const poll_completed = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
        .fast_forward_info = .{
            .fast_forward_duration = .{ .seconds = 120, .nanos = 0 },
            .fast_forward_id = "server-echo-id",
            .target_time = .{ .seconds = 1_780_000_120, .nanos = 250 },
            .has_completed = true,
        },
    });
    const poll_completed_no_info = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
        .fast_forward_info = null,
    });

    const answers = [_]Answer{
        // Call 1: auto-UUID fastForwardWorkflow across POLL_TIMEOUT, DEADLINE_EXCEEDED, CANCELLED("Timeout expired"), COMPLETED.
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_timeout },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 4, .message = "poll deadline exceeded" },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 1, .message = "Timeout expired" },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_timeout },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
        // Call 2: explicit fast_forward_id and completed response omitting fast_forward_info.
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed_no_info },
    };

    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{});
    defer c.close();
    const skipper = TimeSkipper.init(&c);

    // Measure caller arena allocations for Call 1 (with 4 retries) vs Call 2 (with 0 retries).
    var count1: CountingAllocator = .{ .child = testing.allocator };
    var caller1: std.heap.ArenaAllocator = .init(count1.allocator());
    defer caller1.deinit();

    var failure: ?TimeSkipper.FastForwardFailure = .{ .kind = .failed, .reason = "stale" };
    const info1 = try skipper.fastForwardWorkflow(
        caller1.allocator(),
        "wf-ff",
        "run-initial",
        .fromSeconds(120),
        .{ .disable_propagation = true, .max_session_skip_count = 17 },
        &failure,
    );
    try testing.expectEqual(@as(?TimeSkipper.FastForwardFailure, null), failure);
    try testing.expectEqualDeep(testing_mod.TimeSkippingFastForwardInfo{
        .fast_forward_duration = .fromSeconds(120),
        .fast_forward_id = "server-echo-id",
        .target_time = .fromNanoseconds(1_780_000_120 * std.time.ns_per_s + 250),
        .has_completed = true,
    }, info1);

    var count2: CountingAllocator = .{ .child = testing.allocator };
    var caller2: std.heap.ArenaAllocator = .init(count2.allocator());
    defer caller2.deinit();

    const info2 = try skipper.fastForwardWorkflow(
        caller2.allocator(),
        "wf-ff",
        "run-2",
        .fromSeconds(30),
        .{ .fast_forward_id = "explicit-ff-id" },
        null,
    );
    try testing.expectEqualStrings("explicit-ff-id", info2.fast_forward_id);
    try testing.expect(info2.has_completed);
    try testing.expectEqual(@as(?Io.Duration, null), info2.fast_forward_duration);

    // Both calls only allocate once into the caller arena (the duped fast_forward_id at return).
    try testing.expectEqual(count2.alloc_count, count1.alloc_count);

    // Verify wire requests for Call 1.
    const upd1 = try server.decode(wfs.UpdateWorkflowExecutionOptionsRequest, sa, 0);
    try testing.expectEqualStrings("wf-ff", upd1.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("run-initial", upd1.workflow_execution.?.run_id);
    const ts1 = upd1.workflow_execution_options.?.time_skipping_config.?;
    try testing.expect(ts1.enabled);
    try testing.expect(ts1.disable_propagation);
    try testing.expectEqual(@as(i32, 17), ts1.max_session_skip_count);
    const generated_id = ts1.fast_forward_config.?.id;
    try expectUuidV4(generated_id);
    try testing.expectEqual(@as(i64, 120), ts1.fast_forward_config.?.duration.?.seconds);

    for (1..6) |i| {
        const poll_req = try server.decode(wfs.PollWorkflowExecutionTimeSkippingRequest, sa, i);
        try testing.expectEqualStrings("wf-ff", poll_req.workflow_execution.?.workflow_id);
        // Poll always uses empty run_id to follow continue-as-new / retry / cron chains.
        try testing.expectEqualStrings("", poll_req.workflow_execution.?.run_id);
        try testing.expectEqualStrings(generated_id, poll_req.fast_forward_id);
    }

    // Verify wire requests for Call 2.
    const upd2 = try server.decode(wfs.UpdateWorkflowExecutionOptionsRequest, sa, 6);
    try testing.expectEqualStrings("explicit-ff-id", upd2.workflow_execution_options.?.time_skipping_config.?.fast_forward_config.?.id);
    const poll2 = try server.decode(wfs.PollWorkflowExecutionTimeSkippingRequest, sa, 7);
    try testing.expectEqualStrings("explicit-ff-id", poll2.fast_forward_id);
    try testing.expectEqualStrings("", poll2.workflow_execution.?.run_id);
}

test "TimeSkipper pollWorkflowFastForward handles failures, logging, timeouts, UNIMPLEMENTED, and UNSPECIFIED" {
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();

    const failed_with_reason = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
        .failed_reason = "workflow terminated early",
        .fast_forward_info = .{
            .fast_forward_duration = .{ .seconds = 60, .nanos = 0 },
            .fast_forward_id = "ff-fail-1",
            .has_completed = false,
        },
    });
    const failed_empty_reason = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
        .failed_reason = "",
    });
    const unspecified_resp = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_UNSPECIFIED,
    });
    const unknown_enum_resp = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = @fromBackingInt(@intCast(99)),
    });
    const poll_timeout = try encodeProto(sa, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT,
    });
    const upd_resp = try encodeProto(sa, wfs.UpdateWorkflowExecutionOptionsResponse{});

    const answers = [_]Answer{
        // 0: FAST_FORWARD_FAILED with failure out-param.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = failed_with_reason },
        // 1: FAST_FORWARD_FAILED with failure == null (logs warning, allocates nothing in caller arena).
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = failed_with_reason },
        // 2: FAST_FORWARD_FAILED with empty failed_reason -> default message.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = failed_empty_reason },
        // 3: gRPC UNIMPLEMENTED (12) -> actionable warning + error.RpcFailed.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 12, .message = "unknown method" },
        // 4: Other gRPC error (FAILED_PRECONDITION 9) -> warning + error.RpcFailed.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 9, .message = "boom" },
        // 5: gRPC CANCELLED (1) without "Timeout expired" and no deadline -> error.RpcFailed.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 1, .message = "client disconnected" },
        // 6: gRPC NOT_FOUND (5) -> error.NotFound.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 5, .message = "missing" },
        // 7: UNSPECIFIED -> logs error + error.InvalidResponse.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = unspecified_resp },
        // 8: unknown enum value -> logs error + error.InvalidResponse.
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = unknown_enum_resp },
    };

    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{ .logger = recorder.sink() });
    defer c.close();
    const skipper = TimeSkipper.init(&c);

    // 0: FAST_FORWARD_FAILED with failure out-param.
    var caller_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer caller_arena.deinit();
    var failure: ?TimeSkipper.FastForwardFailure = null;
    try testing.expectError(error.FastForwardFailed, skipper.pollWorkflowFastForward(
        caller_arena.allocator(),
        "wf-err",
        "run-1",
        "ff-fail-1",
        .{},
        &failure,
    ));
    const f0 = failure.?;
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.failed, f0.kind);
    try testing.expectEqualStrings("workflow terminated early", f0.reason);
    try testing.expectEqualStrings("ff-fail-1", f0.info.?.fast_forward_id);
    try testing.expect(!f0.info.?.has_completed);

    // 1: FAST_FORWARD_FAILED with failure == null logs warning and makes zero caller-arena allocations.
    var count: CountingAllocator = .{ .child = testing.allocator };
    var zero_arena: std.heap.ArenaAllocator = .init(count.allocator());
    defer zero_arena.deinit();
    try testing.expectError(error.FastForwardFailed, skipper.pollWorkflowFastForward(
        zero_arena.allocator(),
        "wf-err",
        "",
        "ff-fail-1",
        .{},
        null,
    ));
    try testing.expectEqual(@as(usize, 0), count.alloc_count);
    try testing.expect(try hasLogContaining(&recorder, sa, .warn, "workflow terminated early"));

    // 2: Empty failed_reason falls back to "fast-forward failed".
    try testing.expectError(error.FastForwardFailed, skipper.pollWorkflowFastForward(
        caller_arena.allocator(),
        "wf-err",
        "",
        "ff-fail-2",
        .{},
        &failure,
    ));
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.failed, failure.?.kind);
    try testing.expectEqualStrings("fast-forward failed", failure.?.reason);
    try testing.expectEqual(@as(?testing_mod.TimeSkippingFastForwardInfo, null), failure.?.info);

    // 3: gRPC UNIMPLEMENTED (12) logs actionable warning mentioning --enable-time-skipping.
    try testing.expectError(error.RpcFailed, skipper.pollWorkflowFastForward(caller_arena.allocator(), "wf-unimpl", "", "ff-u", .{}, null));
    try testing.expect(try hasLogContaining(&recorder, sa, .warn, "--enable-time-skipping"));

    // 4: FAILED_PRECONDITION (9) logs warning with message and status code.
    try testing.expectError(error.RpcFailed, skipper.pollWorkflowFastForward(caller_arena.allocator(), "wf-int", "", "ff-i", .{}, null));
    try testing.expect(try hasLogContaining(&recorder, sa, .warn, "boom"));
    try testing.expect(try hasLogContaining(&recorder, sa, .warn, "gRPC status 9"));

    // 5: CANCELLED without "Timeout expired" and no deadline -> error.RpcFailed.
    try testing.expectError(error.RpcFailed, skipper.pollWorkflowFastForward(caller_arena.allocator(), "wf-can", "", "ff-c", .{}, null));
    try testing.expect(try hasLogContaining(&recorder, sa, .warn, "client disconnected"));

    // 6: NOT_FOUND -> error.NotFound.
    try testing.expectError(error.NotFound, skipper.pollWorkflowFastForward(caller_arena.allocator(), "wf-404", "", "ff-404", .{}, null));

    // 7 & 8: UNSPECIFIED and unknown enum value -> log error + error.InvalidResponse.
    try testing.expectError(error.InvalidResponse, skipper.pollWorkflowFastForward(caller_arena.allocator(), "wf-unspec", "", "ff-0", .{}, null));
    try testing.expectError(error.InvalidResponse, skipper.pollWorkflowFastForward(caller_arena.allocator(), "wf-unk", "", "ff-99", .{}, null));
    try testing.expect(try hasLogContaining(&recorder, sa, .err, "unexpected fast_forward_polling_result 0"));
    try testing.expect(try hasLogContaining(&recorder, sa, .err, "unexpected fast_forward_polling_result 99"));

    try testing.expectEqual(@as(usize, 9), server.callCount());

    // Timeouts run on isolated servers with repeat_last so a deadline firing before
    // the RPC reaches WireServer can never shift answers for later calls.
    const ca = caller_arena.allocator();
    const short_timeout: Io.Duration = .fromMilliseconds(25);
    try expectTimedOutCall(ca, .poll_wf, .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_timeout }, short_timeout);
    try expectTimedOutCall(ca, .poll_wf, .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 4, .message = "deadline" }, short_timeout);
    try expectTimedOutCall(ca, .poll_wf, .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 1, .message = "canceled by client", .hold_until_stop = true }, short_timeout);
    try expectTimedOutCall(ca, .ff_wf, .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp, .hold_until_stop = true }, short_timeout);
}

test "TimeSkipper fastForwardSchedule patches schedule and polls DescribeSchedule until completed" {
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const base_sched = try baseScheduleProto(sa);

    const pending = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = true },
        .fast_forward_info = .{
            .fast_forward_duration = .{ .seconds = 300, .nanos = 0 },
            .fast_forward_id = "ff-sched-explicit",
            .has_completed = false,
        },
        .current_session_skip_count = 1,
    });
    const completed = try encodeScheduleDescribe(sa, base_sched, .{
        .current_time = .{ .seconds = 1_790_000_300, .nanos = 0 },
        .effective_config = .{ .enabled = false },
        .fast_forward_info = .{
            .fast_forward_duration = .{ .seconds = 300, .nanos = 0 },
            .fast_forward_id = "ff-sched-explicit",
            .target_time = .{ .seconds = 1_790_000_300, .nanos = 0 },
            .has_completed = true,
        },
        .current_session_skip_count = 3,
    });

    const answers = [_]Answer{
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = pending },
        .{ .rpc = "DescribeSchedule", .proto = pending },
        .{ .rpc = "DescribeSchedule", .proto = completed },
    };

    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{});
    defer c.close();
    const skipper = TimeSkipper.init(&c);

    var count: CountingAllocator = .{ .child = testing.allocator };
    var caller_arena: std.heap.ArenaAllocator = .init(count.allocator());
    defer caller_arena.deinit();

    var failure: ?TimeSkipper.FastForwardFailure = .{ .kind = .interrupted, .reason = "stale" };
    const info = try skipper.fastForwardSchedule(
        caller_arena.allocator(),
        "sched-1",
        .fromSeconds(300),
        .{
            .fast_forward_id = "ff-sched-explicit",
            .disable_propagation = true,
            .max_session_skip_count = 25,
            .poll_interval = .fromMilliseconds(1),
        },
        &failure,
    );
    try testing.expectEqual(@as(?TimeSkipper.FastForwardFailure, null), failure);
    try testing.expectEqualDeep(testing_mod.TimeSkippingFastForwardInfo{
        .fast_forward_duration = .fromSeconds(300),
        .fast_forward_id = "ff-sched-explicit",
        .target_time = .fromNanoseconds(1_790_000_300 * std.time.ns_per_s),
        .has_completed = true,
    }, info);
    // Only the final duped fast_forward_id allocates into caller's arena.
    try testing.expectEqual(@as(usize, 1), count.alloc_count);

    try testing.expectEqual(@as(usize, 4), server.callCount());
    const patch_req = try server.decode(wfs.PatchScheduleRequest, sa, 0);
    try testing.expectEqualStrings("sched-1", patch_req.schedule_id);
    const ts = patch_req.patch.?.time_skipping_config.?;
    try testing.expect(ts.enabled);
    try testing.expect(ts.disable_propagation);
    try testing.expectEqual(@as(i32, 25), ts.max_session_skip_count);
    try testing.expectEqualStrings("ff-sched-explicit", ts.fast_forward_config.?.id);
    try testing.expectEqual(@as(i64, 300), ts.fast_forward_config.?.duration.?.seconds);
}

test "TimeSkipper fastForwardSchedule generates UUID when fast_forward_id is empty" {
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const base_sched = try baseScheduleProto(sa);

    // Return a superseded DescribeSchedule so fastForwardSchedule exits deterministically
    // after PatchSchedule + one poll without depending on a timeout.
    const superseded = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = true },
        .fast_forward_info = .{
            .fast_forward_id = "ff-other",
            .has_completed = false,
        },
    });
    const answers = [_]Answer{
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = superseded },
    };
    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{});
    defer c.close();
    const skipper = TimeSkipper.init(&c);

    var failure: ?TimeSkipper.FastForwardFailure = null;
    try testing.expectError(error.FastForwardFailed, skipper.fastForwardSchedule(
        sa,
        "sched-uuid",
        .fromSeconds(60),
        .{ .poll_interval = .fromMilliseconds(1) },
        &failure,
    ));
    try testing.expectEqual(@as(usize, 2), server.callCount());
    const patch_req = try server.decode(wfs.PatchScheduleRequest, sa, 0);
    const generated_id = patch_req.patch.?.time_skipping_config.?.fast_forward_config.?.id;
    try expectUuidV4(generated_id);
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.superseded, failure.?.kind);
    try testing.expect(std.mem.find(u8, failure.?.reason, generated_id) != null);
}

test "TimeSkipper pollScheduleFastForward classifies failed, stopped_early, interrupted, superseded, and logs when failure is null" {
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const base_sched = try baseScheduleProto(sa);

    const no_ts_info = try encodeScheduleDescribe(sa, base_sched, null);
    const stopped_early = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = false, .max_session_skip_count = 10 },
        .fast_forward_info = .{
            .fast_forward_id = "ff-mine",
            .fast_forward_duration = .{ .seconds = 600, .nanos = 0 },
            .has_completed = false,
        },
        .current_session_skip_count = 10,
    });
    const interrupted_matching = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = false, .max_session_skip_count = 100 },
        .fast_forward_info = .{
            .fast_forward_id = "ff-mine",
            .fast_forward_duration = .{ .seconds = 600, .nanos = 0 },
            .has_completed = false,
        },
        .current_session_skip_count = 2,
    });
    const superseded_other_id = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = true },
        .fast_forward_info = .{
            .fast_forward_id = "ff-other",
            .fast_forward_duration = .{ .seconds = 120, .nanos = 0 },
            .has_completed = false,
        },
    });
    const superseded_cleared = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = true },
        .fast_forward_info = null,
    });
    const interrupted_cleared = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = false },
        .fast_forward_info = null,
    });

    const answers = [_]Answer{
        .{ .rpc = "DescribeSchedule", .proto = no_ts_info },
        .{ .rpc = "DescribeSchedule", .proto = stopped_early },
        .{ .rpc = "DescribeSchedule", .proto = interrupted_matching },
        .{ .rpc = "DescribeSchedule", .proto = superseded_other_id },
        .{ .rpc = "DescribeSchedule", .proto = superseded_cleared },
        .{ .rpc = "DescribeSchedule", .proto = interrupted_cleared },
        // Same superseded case with failure == null -> logs warning.
        .{ .rpc = "DescribeSchedule", .proto = superseded_other_id },
    };

    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{ .logger = recorder.sink() });
    defer c.close();
    const skipper = TimeSkipper.init(&c);

    var caller_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer caller_arena.deinit();
    const ca = caller_arena.allocator();
    var failure: ?TimeSkipper.FastForwardFailure = null;
    const poll_opts: TimeSkipper.PollScheduleOptions = .{ .poll_interval = .fromMilliseconds(1) };

    // 0: missing time_skipping_info -> .failed
    try testing.expectError(error.FastForwardFailed, skipper.pollScheduleFastForward(ca, "sched-f", "ff-mine", poll_opts, &failure));
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.failed, failure.?.kind);
    try testing.expectEqual(@as(?testing_mod.TimeSkippingFastForwardInfo, null), failure.?.info);

    // 1: max_session_skip_count reached -> .stopped_early
    try testing.expectError(error.FastForwardFailed, skipper.pollScheduleFastForward(ca, "sched-f", "ff-mine", poll_opts, &failure));
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.stopped_early, failure.?.kind);
    try testing.expectEqualStrings("ff-mine", failure.?.info.?.fast_forward_id);
    try testing.expect(std.mem.find(u8, failure.?.reason, "max_session_skip_count") != null);

    // 2: disabled before completion -> .interrupted
    try testing.expectError(error.FastForwardFailed, skipper.pollScheduleFastForward(ca, "sched-f", "ff-mine", poll_opts, &failure));
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.interrupted, failure.?.kind);
    try testing.expectEqualStrings("ff-mine", failure.?.info.?.fast_forward_id);
    try testing.expect(std.mem.find(u8, failure.?.reason, "end_at") != null);

    // 3: replaced by another fast_forward_id -> .superseded (names both IDs)
    try testing.expectError(error.FastForwardFailed, skipper.pollScheduleFastForward(ca, "sched-f", "ff-mine", poll_opts, &failure));
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.superseded, failure.?.kind);
    try testing.expectEqualStrings("ff-other", failure.?.info.?.fast_forward_id);
    try testing.expect(std.mem.find(u8, failure.?.reason, "ff-mine") != null);
    try testing.expect(std.mem.find(u8, failure.?.reason, "ff-other") != null);

    // 4: fast_forward_info cleared while enabled -> .superseded
    try testing.expectError(error.FastForwardFailed, skipper.pollScheduleFastForward(ca, "sched-f", "ff-mine", poll_opts, &failure));
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.superseded, failure.?.kind);
    try testing.expectEqual(@as(?testing_mod.TimeSkippingFastForwardInfo, null), failure.?.info);

    // 5: fast_forward_info cleared while disabled -> .interrupted
    try testing.expectError(error.FastForwardFailed, skipper.pollScheduleFastForward(ca, "sched-f", "ff-mine", poll_opts, &failure));
    try testing.expectEqual(TimeSkipper.FastForwardFailure.Kind.interrupted, failure.?.kind);
    try testing.expectEqual(@as(?testing_mod.TimeSkippingFastForwardInfo, null), failure.?.info);

    // 6: failure == null logs warning through client logger.
    try testing.expectError(error.FastForwardFailed, skipper.pollScheduleFastForward(ca, "sched-f", "ff-mine", poll_opts, null));
    try testing.expect(try hasLogContaining(&recorder, sa, .warn, "ff-other"));
}

test "TimeSkipper pollScheduleFastForward enforces timeout and propagates task cancellation" {
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const base_sched = try baseScheduleProto(sa);

    const pending = try encodeScheduleDescribe(sa, base_sched, .{
        .effective_config = .{ .enabled = true },
        .fast_forward_info = .{
            .fast_forward_id = "ff-pending",
            .has_completed = false,
        },
    });
    const answers = [_]Answer{
        .{ .rpc = "DescribeSchedule", .proto = pending },
    };

    // Overall timeout expiry during poll loop: leave generous headroom over the 2ms poll
    // interval so the loop reliably executes multiple polls before hitting the deadline.
    {
        var server: WireServer = .{ .answers = &answers, .repeat_last = true };
        defer server.deinit();
        var c = try server.connect(.{});
        defer c.close();
        const skipper = TimeSkipper.init(&c);

        try testing.expectError(error.TimedOut, skipper.pollScheduleFastForward(
            sa,
            "sched-to",
            "ff-pending",
            .{ .poll_interval = .fromMilliseconds(2), .timeout = .fromMilliseconds(300) },
            null,
        ));
        try testing.expect(server.callCount() >= 2);
    }

    // Task cancellation while sleeping between polls.
    {
        var first_poll_done: Io.Event = .unset;
        var server: WireServer = .{
            .answers = &answers,
            .repeat_last = true,
            .on_call_event = &first_poll_done,
        };
        defer server.deinit();
        var c = try server.connect(.{});
        defer c.close();
        const skipper = TimeSkipper.init(&c);

        const Runner = struct {
            fn poll(sk: TimeSkipper, a: Allocator) TimeSkipper.FastForwardError!void {
                _ = try sk.pollScheduleFastForward(
                    a,
                    "sched-cancel",
                    "ff-pending",
                    .{ .poll_interval = .fromSeconds(30) },
                    null,
                );
            }
        };

        var fut = try testing.io.concurrent(Runner.poll, .{ skipper, sa });
        try first_poll_done.wait(testing.io);
        try testing.expectError(error.Canceled, fut.cancel(testing.io));
    }
}

test "TimeSkipper validates options and rejects invalid arguments without making any RPC" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var server: WireServer = .{ .answers = &.{} };
    defer server.deinit();
    var c = try server.connect(.{ .logger = recorder.sink() });
    defer c.close();
    const skipper = TimeSkipper.init(&c);

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // fastForwardWorkflow validation (also clears stale failure out-param).
    var failure: ?TimeSkipper.FastForwardFailure = .{ .kind = .failed, .reason = "stale" };
    try testing.expectError(error.InvalidOptions, skipper.fastForwardWorkflow(a, "", "", .fromSeconds(1), .{}, &failure));
    try testing.expectEqual(@as(?TimeSkipper.FastForwardFailure, null), failure);
    try testing.expectError(error.InvalidOptions, skipper.fastForwardWorkflow(a, "wf", "", .zero, .{}, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardWorkflow(a, "wf", "", .fromSeconds(-1), .{}, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardWorkflow(a, "wf", "", .fromSeconds(1), .{ .timeout = .zero }, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardWorkflow(a, "wf", "", .fromSeconds(1), .{ .timeout = .fromMilliseconds(-5) }, null));

    // pollWorkflowFastForward validation.
    failure = .{ .kind = .failed, .reason = "stale" };
    try testing.expectError(error.InvalidOptions, skipper.pollWorkflowFastForward(a, "", "", "ff", .{}, &failure));
    try testing.expectEqual(@as(?TimeSkipper.FastForwardFailure, null), failure);
    try testing.expectError(error.InvalidOptions, skipper.pollWorkflowFastForward(a, "wf", "", "", .{}, null));
    try testing.expectError(error.InvalidOptions, skipper.pollWorkflowFastForward(a, "wf", "", "ff", .{ .timeout = .zero }, null));
    try testing.expectError(error.InvalidOptions, skipper.pollWorkflowFastForward(a, "wf", "", "ff", .{ .timeout = .fromMilliseconds(-1) }, null));

    // fastForwardSchedule validation.
    failure = .{ .kind = .failed, .reason = "stale" };
    try testing.expectError(error.InvalidOptions, skipper.fastForwardSchedule(a, "", .fromSeconds(1), .{}, &failure));
    try testing.expectEqual(@as(?TimeSkipper.FastForwardFailure, null), failure);
    try testing.expectError(error.InvalidOptions, skipper.fastForwardSchedule(a, "s", .zero, .{}, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardSchedule(a, "s", .fromSeconds(-1), .{}, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardSchedule(a, "s", .fromSeconds(1), .{ .poll_interval = .zero }, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardSchedule(a, "s", .fromSeconds(1), .{ .poll_interval = .fromMilliseconds(-1) }, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardSchedule(a, "s", .fromSeconds(1), .{ .timeout = .zero }, null));
    try testing.expectError(error.InvalidOptions, skipper.fastForwardSchedule(a, "s", .fromSeconds(1), .{ .timeout = .fromMilliseconds(-1) }, null));

    // pollScheduleFastForward validation.
    failure = .{ .kind = .failed, .reason = "stale" };
    try testing.expectError(error.InvalidOptions, skipper.pollScheduleFastForward(a, "", "ff", .{}, &failure));
    try testing.expectEqual(@as(?TimeSkipper.FastForwardFailure, null), failure);
    try testing.expectError(error.InvalidOptions, skipper.pollScheduleFastForward(a, "s", "", .{}, null));
    try testing.expectError(error.InvalidOptions, skipper.pollScheduleFastForward(a, "s", "ff", .{ .poll_interval = .zero }, null));
    try testing.expectError(error.InvalidOptions, skipper.pollScheduleFastForward(a, "s", "ff", .{ .poll_interval = .fromMilliseconds(-1) }, null));
    try testing.expectError(error.InvalidOptions, skipper.pollScheduleFastForward(a, "s", "ff", .{ .timeout = .zero }, null));
    try testing.expectError(error.InvalidOptions, skipper.pollScheduleFastForward(a, "s", "ff", .{ .timeout = .fromMilliseconds(-1) }, null));

    // Zero RPCs were sent.
    try testing.expectEqual(@as(usize, 0), server.callCount());
    try testing.expect((try recorder.records(a)).len > 0);
}

test "TimeSkipper workflowInfo and scheduleInfo return lifted TimeSkippingInfo or null" {
    var setup_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const base_sched = try baseScheduleProto(sa);

    const base_wf_info: proto.temporal.api.workflow.v1.WorkflowExecutionInfo = .{
        .execution = .{ .workflow_id = "wf-info", .run_id = "run-info" },
        .type = .{ .name = "DummyWf" },
        .task_queue = "tq",
        .status = .WORKFLOW_EXECUTION_STATUS_RUNNING,
    };
    const wf_with_ts = try encodeProto(sa, wfs.DescribeWorkflowExecutionResponse{
        .workflow_execution_info = base_wf_info,
        .workflow_extended_info = .{
            .time_skipping_info = .{
                .current_time = .{ .seconds = 1_770_000_000, .nanos = 100 },
                .effective_config = .{ .enabled = true, .max_session_skip_count = 50 },
                .fast_forward_info = .{
                    .fast_forward_id = "ff-wf-info",
                    .fast_forward_duration = .{ .seconds = 60, .nanos = 0 },
                    .has_completed = true,
                },
                .current_session_skip_count = 4,
            },
        },
    });
    const wf_without_ts = try encodeProto(sa, wfs.DescribeWorkflowExecutionResponse{
        .workflow_execution_info = base_wf_info,
        .workflow_extended_info = null,
    });
    const sched_with_ts = try encodeScheduleDescribe(sa, base_sched, .{
        .current_time = .{ .seconds = 1_790_000_000, .nanos = 200 },
        .effective_config = .{ .enabled = true, .disable_propagation = true },
        .current_session_skip_count = 2,
    });
    const sched_without_ts = try encodeScheduleDescribe(sa, base_sched, null);

    const answers = [_]Answer{
        .{ .rpc = "DescribeWorkflowExecution", .proto = wf_with_ts },
        .{ .rpc = "DescribeWorkflowExecution", .proto = wf_without_ts },
        .{ .rpc = "DescribeSchedule", .proto = sched_with_ts },
        .{ .rpc = "DescribeSchedule", .proto = sched_without_ts },
    };

    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{});
    defer c.close();
    const skipper = TimeSkipper.init(&c);

    var caller_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer caller_arena.deinit();
    const ca = caller_arena.allocator();

    const wf_ts = (try skipper.workflowInfo(ca, "wf-info", "run-info")).?;
    try testing.expectEqualDeep(testing_mod.TimeSkippingInfo{
        .current_time = .fromNanoseconds(1_770_000_000 * std.time.ns_per_s + 100),
        .effective_config = .{ .enabled = true, .max_session_skip_count = 50 },
        .fast_forward_info = .{
            .fast_forward_id = "ff-wf-info",
            .fast_forward_duration = .fromSeconds(60),
            .has_completed = true,
        },
        .current_session_skip_count = 4,
    }, wf_ts);
    try testing.expectEqual(@as(?testing_mod.TimeSkippingInfo, null), try skipper.workflowInfo(ca, "wf-info", "run-info"));

    const sched_ts = (try skipper.scheduleInfo(ca, "sched-info")).?;
    try testing.expectEqualDeep(testing_mod.TimeSkippingInfo{
        .current_time = .fromNanoseconds(1_790_000_000 * std.time.ns_per_s + 200),
        .effective_config = .{ .enabled = true, .disable_propagation = true },
        .current_session_skip_count = 2,
    }, sched_ts);
    try testing.expectEqual(@as(?testing_mod.TimeSkippingInfo, null), try skipper.scheduleInfo(ca, "sched-info"));

    try testing.expectEqual(@as(usize, 4), server.callCount());
    const wf_req = try server.decode(wfs.DescribeWorkflowExecutionRequest, sa, 0);
    try testing.expectEqualStrings("wf-info", wf_req.execution.?.workflow_id);
    try testing.expectEqualStrings("run-info", wf_req.execution.?.run_id);
    const sched_req = try server.decode(wfs.DescribeScheduleRequest, sa, 2);
    try testing.expectEqualStrings("sched-info", sched_req.schedule_id);
}

fn parseGrpcTimeoutMicros(header: []const u8) !u64 {
    if (header.len < 2) return error.InvalidResponse;
    const unit = header[header.len - 1];
    const value = try std.fmt.parseInt(u64, header[0 .. header.len - 1], 10);
    return switch (unit) {
        'n' => value / 1_000,
        'u' => value,
        'm' => value * 1_000,
        'S' => value * 1_000_000,
        'M' => value * 60 * 1_000_000,
        'H' => value * 3600 * 1_000_000,
        else => error.InvalidResponse,
    };
}

const TimedOutMethod = enum { poll_sched, ff_sched, ff_wf, poll_wf };

fn expectTimedOutCall(
    a: Allocator,
    method: TimedOutMethod,
    answer: Answer,
    timeout: Io.Duration,
) !void {
    const answers = [_]Answer{answer};
    var server: WireServer = .{ .answers = &answers, .repeat_last = true };
    defer server.deinit();
    var c = try server.connect(.{});
    defer c.close();
    defer server.cancelDelays();
    const sk = TimeSkipper.init(&c);

    const res = switch (method) {
        .poll_sched => sk.pollScheduleFastForward(a, "s", "ff", .{ .timeout = timeout }, null),
        .ff_sched => sk.fastForwardSchedule(a, "s", .fromSeconds(60), .{ .timeout = timeout }, null),
        .ff_wf => sk.fastForwardWorkflow(a, "w", "", .fromSeconds(60), .{ .timeout = timeout }, null),
        .poll_wf => sk.pollWorkflowFastForward(a, "w", "", "ff", .{ .timeout = timeout }, null),
    };
    try testing.expectError(error.TimedOut, res);
    if (server.callCount() > 0) {
        const rec = try server.call(0);
        try testing.expectEqualStrings(answer.rpc, rec.rpc);
        const timeout_us = try parseGrpcTimeoutMicros(rec.grpc_timeout.?);
        const max_us: u64 = @intCast(@divTrunc(timeout.nanoseconds, std.time.ns_per_us));
        try testing.expect(timeout_us > 0);
        try testing.expect(timeout_us <= max_us);
    }
}

test "TimeSkipper overall timeout bounds update/patch/describe RPCs, preserves view options, and maps post-deadline RpcFailed to TimedOut" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const base_sched = try baseScheduleProto(a);

    const short_timeout: Io.Duration = .fromMilliseconds(25);
    const long_timeout: Io.Duration = .fromSeconds(5);

    const upd_resp = try encodeProto(a, wfs.UpdateWorkflowExecutionOptionsResponse{});
    const poll_completed = try encodeProto(a, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
        .fast_forward_info = .{
            .fast_forward_id = "ff-ok",
            .has_completed = true,
        },
    });
    const sched_completed = try encodeScheduleDescribe(a, base_sched, .{
        .effective_config = .{ .enabled = false },
        .fast_forward_info = .{
            .fast_forward_id = "ff-ok",
            .has_completed = true,
        },
    });

    // Overall timeout expires during each RPC -> error.TimedOut across every fast-forward/poll
    // method, each on an isolated WireServer with repeat_last + hold_until_stop so a deadline
    // expiring before the RPC reaches the server cannot shift subsequent answers.
    try expectTimedOutCall(a, .poll_sched, .{ .rpc = "DescribeSchedule", .status_code = 1, .message = "Timeout expired", .hold_until_stop = true }, short_timeout);
    try expectTimedOutCall(a, .poll_sched, .{ .rpc = "DescribeSchedule", .status_code = 4, .message = "deadline exceeded", .hold_until_stop = true }, short_timeout);
    try expectTimedOutCall(a, .ff_sched, .{ .rpc = "PatchSchedule", .status_code = 4, .message = "deadline exceeded", .hold_until_stop = true }, short_timeout);
    try expectTimedOutCall(a, .ff_wf, .{ .rpc = "UpdateWorkflowExecutionOptions", .status_code = 4, .message = "deadline exceeded", .hold_until_stop = true }, short_timeout);
    try expectTimedOutCall(a, .poll_wf, .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 4, .message = "deadline exceeded", .hold_until_stop = true }, short_timeout);

    const answers = [_]Answer{
        // 0..2: non-timeout errors before deadline -> preserve error.RpcFailed / error.NotFound.
        .{ .rpc = "DescribeSchedule", .status_code = 9, .message = "precondition failed" },
        .{ .rpc = "PatchSchedule", .status_code = 12, .message = "unimplemented" },
        .{ .rpc = "UpdateWorkflowExecutionOptions", .status_code = 5, .message = "missing" },
        // 3..5: without options.timeout, deadline/cancel errors stay error.RpcFailed.
        .{ .rpc = "DescribeSchedule", .status_code = 4, .message = "deadline exceeded" },
        .{ .rpc = "PatchSchedule", .status_code = 4, .message = "deadline exceeded" },
        .{ .rpc = "UpdateWorkflowExecutionOptions", .status_code = 4, .message = "deadline exceeded" },
        // 6..9: client view metadata and bounded grpc-timeout flow through update/poll/patch/describe.
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = sched_completed },
    };

    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{});
    defer c.close();
    const sk = TimeSkipper.init(&c);

    // 0..2: errors before deadline are not swallowed as TimedOut.
    try testing.expectError(error.RpcFailed, sk.pollScheduleFastForward(a, "s", "ff", .{ .timeout = long_timeout }, null));
    try testing.expectError(error.RpcFailed, sk.fastForwardSchedule(a, "s", .fromSeconds(60), .{ .timeout = long_timeout }, null));
    try testing.expectError(error.NotFound, sk.fastForwardWorkflow(a, "w", "", .fromSeconds(60), .{ .timeout = long_timeout }, null));

    // 3..5: null timeout leaves RpcFailed intact.
    try testing.expectError(error.RpcFailed, sk.pollScheduleFastForward(a, "s", "ff", .{}, null));
    try testing.expectError(error.RpcFailed, sk.fastForwardSchedule(a, "s", .fromSeconds(60), .{}, null));
    try testing.expectError(error.RpcFailed, sk.fastForwardWorkflow(a, "w", "", .fromSeconds(60), .{}, null));

    // 6..9: existing withRpcOptions metadata is preserved while grpc-timeout is bounded by options.timeout.
    var view = try c.withRpcOptions(.{
        .timeout = .fromSeconds(30),
        .metadata = &.{.{ .key = "x-ts-view", .value = "kept" }},
    });
    defer view.close();
    const view_sk = TimeSkipper.init(&view);

    _ = try view_sk.fastForwardWorkflow(a, "w-view", "", .fromSeconds(60), .{
        .fast_forward_id = "ff-ok",
        .timeout = .fromSeconds(2),
    }, null);
    _ = try view_sk.fastForwardSchedule(a, "s-view", .fromSeconds(60), .{
        .fast_forward_id = "ff-ok",
        .timeout = .fromSeconds(2),
    }, null);

    try testing.expectEqual(@as(usize, 10), server.callCount());
    for (6..10) |i| {
        const rec = try server.call(i);
        try testing.expectEqualStrings("kept", rec.custom_header.?);
        const timeout_us = try parseGrpcTimeoutMicros(rec.grpc_timeout.?);
        try testing.expect(timeout_us > 0);
        try testing.expect(timeout_us <= 2_000_000);
    }
}

fn expectBoundedUnavailableRetry(
    comptime which: enum { poll_wf, ff_wf, poll_sched, ff_sched },
    rpc: []const u8,
    retry: bridge.Connection.Options.Retry,
    timeout: Io.Duration,
) !void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const answers = [_]Answer{.{ .rpc = rpc, .status_code = 14, .message = "unavailable" }};
    var server: WireServer = .{ .answers = &answers, .repeat_last = true };
    defer server.deinit();
    var c = try server.connect(.{ .retry = retry });
    defer c.close();
    const sk = TimeSkipper.init(&c);

    const start = Io.Clock.awake.now(testing.io);
    const result = switch (which) {
        .poll_wf => sk.pollWorkflowFastForward(a, "w", "", "ff", .{ .timeout = timeout }, null),
        .ff_wf => sk.fastForwardWorkflow(a, "w", "", .fromSeconds(60), .{ .timeout = timeout }, null),
        .poll_sched => sk.pollScheduleFastForward(a, "s", "ff", .{ .timeout = timeout }, null),
        .ff_sched => sk.fastForwardSchedule(a, "s", .fromSeconds(60), .{ .timeout = timeout }, null),
    };
    const elapsed_ms = @divTrunc(start.durationTo(Io.Clock.awake.now(testing.io)).nanoseconds, std.time.ns_per_ms);
    try testing.expectError(error.TimedOut, result);
    try testing.expect(server.callCount() >= 1);
    try testing.expect(elapsed_ms < 1500);
}

test "TimeSkipper overall timeout bounds sdk-core retries on UNAVAILABLE for default and unlimited retry policies" {
    const default_retry: bridge.Connection.Options.Retry = .{};
    const unlimited_retry: bridge.Connection.Options.Retry = .{
        .initial_interval_ms = 20,
        .max_interval_ms = 40,
        .max_retries = 0,
        .max_elapsed_time_ms = 0,
    };

    try expectBoundedUnavailableRetry(.poll_wf, "PollWorkflowExecutionTimeSkipping", default_retry, .fromMilliseconds(200));
    try expectBoundedUnavailableRetry(.ff_wf, "UpdateWorkflowExecutionOptions", default_retry, .fromMilliseconds(200));
    try expectBoundedUnavailableRetry(.poll_sched, "DescribeSchedule", default_retry, .fromMilliseconds(200));
    try expectBoundedUnavailableRetry(.ff_sched, "PatchSchedule", default_retry, .fromMilliseconds(200));

    try expectBoundedUnavailableRetry(.poll_wf, "PollWorkflowExecutionTimeSkipping", unlimited_retry, .fromMilliseconds(150));
    try expectBoundedUnavailableRetry(.ff_wf, "UpdateWorkflowExecutionOptions", unlimited_retry, .fromMilliseconds(150));
    try expectBoundedUnavailableRetry(.poll_sched, "DescribeSchedule", unlimited_retry, .fromMilliseconds(150));
    try expectBoundedUnavailableRetry(.ff_sched, "PatchSchedule", unlimited_retry, .fromMilliseconds(150));
}

test "TimeSkipper preserves transient sdk-core retries before deadline and returns RpcFailed when retries exhaust early" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const base_sched = try baseScheduleProto(a);

    const upd_resp = try encodeProto(a, wfs.UpdateWorkflowExecutionOptionsResponse{});
    const poll_completed = try encodeProto(a, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
        .fast_forward_info = .{ .fast_forward_id = "ff-retry-ok", .has_completed = true },
    });
    const sched_completed = try encodeScheduleDescribe(a, base_sched, .{
        .effective_config = .{ .enabled = false },
        .fast_forward_info = .{ .fast_forward_id = "ff-retry-ok", .has_completed = true },
    });

    // Transient UNAVAILABLE on first attempt recovers via sdk-core retry within timeout.
    {
        const answers = [_]Answer{
            .{ .rpc = "UpdateWorkflowExecutionOptions", .status_code = 14, .message = "transient" },
            .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
            .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 14, .message = "transient" },
            .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
            .{ .rpc = "PatchSchedule", .status_code = 14, .message = "transient" },
            .{ .rpc = "PatchSchedule" },
            .{ .rpc = "DescribeSchedule", .status_code = 14, .message = "transient" },
            .{ .rpc = "DescribeSchedule", .proto = sched_completed },
        };
        var server: WireServer = .{ .answers = &answers };
        defer server.deinit();
        var c = try server.connect(.{ .retry = .{ .initial_interval_ms = 5, .max_interval_ms = 10, .max_retries = 3, .max_elapsed_time_ms = 1000 } });
        defer c.close();
        const sk = TimeSkipper.init(&c);

        const wf_info = try sk.fastForwardWorkflow(a, "w", "", .fromSeconds(60), .{
            .fast_forward_id = "ff-retry-ok",
            .timeout = .fromSeconds(5),
        }, null);
        try testing.expect(wf_info.has_completed);

        const sched_info = try sk.fastForwardSchedule(a, "s", .fromSeconds(60), .{
            .fast_forward_id = "ff-retry-ok",
            .timeout = .fromSeconds(5),
        }, null);
        try testing.expect(sched_info.has_completed);
        try testing.expectEqual(@as(usize, 8), server.callCount());
    }

    // When retries exhaust well before deadline, pollWorkflowFastForward returns error.RpcFailed.
    {
        var recorder: LogRecorder = .init(testing.allocator, testing.io);
        defer recorder.deinit();
        const answers = [_]Answer{
            .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 14, .message = "still down" },
        };
        var server: WireServer = .{ .answers = &answers, .repeat_last = true };
        defer server.deinit();
        var c = try server.connect(.{
            .logger = recorder.sink(),
            .retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 1, .max_elapsed_time_ms = 100 },
        });
        defer c.close();
        const sk = TimeSkipper.init(&c);

        try testing.expectError(error.RpcFailed, sk.pollWorkflowFastForward(a, "w", "", "ff", .{ .timeout = .fromSeconds(5) }, null));
        try testing.expect(try hasLogContaining(&recorder, a, .warn, "still down"));
    }
}

test "TimeSkipper supports Io.Duration.max timeout, caller cancellation with timeout, and OOM-safe failure out-param" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const base_sched = try baseScheduleProto(a);

    const upd_resp = try encodeProto(a, wfs.UpdateWorkflowExecutionOptionsResponse{});
    const poll_completed = try encodeProto(a, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
        .fast_forward_info = .{ .fast_forward_id = "ff-max", .has_completed = true },
    });
    const poll_failed = try encodeProto(a, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
        .failed_reason = "workflow failed",
        .fast_forward_info = .{ .fast_forward_id = "ff-oom", .has_completed = false },
    });
    const sched_completed = try encodeScheduleDescribe(a, base_sched, .{
        .effective_config = .{ .enabled = false },
        .fast_forward_info = .{ .fast_forward_id = "ff-max", .has_completed = true },
    });

    // Io.Duration.max timeout succeeds without timestamp overflow.
    {
        const answers = [_]Answer{
            .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
            .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
            .{ .rpc = "PatchSchedule" },
            .{ .rpc = "DescribeSchedule", .proto = sched_completed },
        };
        var server: WireServer = .{ .answers = &answers };
        defer server.deinit();
        var c = try server.connect(.{});
        defer c.close();
        const sk = TimeSkipper.init(&c);

        const wf_info = try sk.fastForwardWorkflow(a, "w", "", .fromSeconds(10), .{
            .fast_forward_id = "ff-max",
            .timeout = Io.Duration.max,
        }, null);
        try testing.expect(wf_info.has_completed);

        const sched_info = try sk.fastForwardSchedule(a, "s", .fromSeconds(10), .{
            .fast_forward_id = "ff-max",
            .timeout = Io.Duration.max,
        }, null);
        try testing.expect(sched_info.has_completed);
    }

    // Caller cancellation while an RPC with options.timeout is in flight returns error.Canceled promptly.
    {
        var call_started: Io.Event = .unset;
        const answers = [_]Answer{
            .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 14, .message = "unavailable" },
        };
        var server: WireServer = .{
            .answers = &answers,
            .repeat_last = true,
            .on_call_event = &call_started,
        };
        defer server.deinit();
        var c = try server.connect(.{ .retry = .{} });
        defer c.close();
        const sk = TimeSkipper.init(&c);

        const Runner = struct {
            fn poll(skipper: TimeSkipper, alloc: Allocator) TimeSkipper.FastForwardError!void {
                _ = try skipper.pollWorkflowFastForward(alloc, "w", "", "ff-cancel", .{ .timeout = .fromSeconds(30) }, null);
            }
        };
        var fut = try testing.io.concurrent(Runner.poll, .{ sk, a });
        try call_started.wait(testing.io);
        try testing.expectError(error.Canceled, fut.cancel(testing.io));
    }

    // OOM while copying failure details into caller arena leaves failure out-param null.
    {
        const answers = [_]Answer{
            .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_failed },
            .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_failed },
        };
        var server: WireServer = .{ .answers = &answers };
        defer server.deinit();
        var c = try server.connect(.{});
        defer c.close();
        const sk = TimeSkipper.init(&c);

        // fail_index 0 fails duping `reason`; fail_index 1 fails duping `fast_forward_info`.
        for ([_]usize{ 0, 1 }) |fail_index| {
            var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_index });
            var failure: ?TimeSkipper.FastForwardFailure = .{ .kind = .interrupted, .reason = "stale" };
            try testing.expectError(error.OutOfMemory, sk.pollWorkflowFastForward(
                failing.allocator(),
                "w",
                "",
                "ff-oom",
                .{},
                &failure,
            ));
            try testing.expectEqual(@as(?TimeSkipper.FastForwardFailure, null), failure);
        }
    }
}

test "TimeSkipper clamps unary grpc-timeout against Options.rpc_timeout and withRpcOptions precedence while keeping poll deadline unbounded by rpc_timeout" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const base_sched = try baseScheduleProto(a);

    const upd_resp = try encodeProto(a, wfs.UpdateWorkflowExecutionOptionsResponse{});
    const poll_completed = try encodeProto(a, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
        .fast_forward_info = .{ .fast_forward_id = "ff-clamp", .has_completed = true },
    });
    const sched_completed = try encodeScheduleDescribe(a, base_sched, .{
        .effective_config = .{ .enabled = false },
        .fast_forward_info = .{ .fast_forward_id = "ff-clamp", .has_completed = true },
    });

    const answers = [_]Answer{
        // 0..4: ordinary 1s rpc_timeout client with larger 60s overall timeout.
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = sched_completed },
        .{ .rpc = "DescribeSchedule", .proto = sched_completed },
        // 5..8: metadata-only withRpcOptions view (timeout = null) on same 1s client.
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = sched_completed },
        // 9..12: explicit 2s withRpcOptions view on same 1s client (overrides rpc_timeout per callDeadlineMs).
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = sched_completed },
        // 13..17: tighter 500ms overall timeout on 1s client tightens all RPCs to <= 500_000 us.
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = upd_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = poll_completed },
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = sched_completed },
        .{ .rpc = "DescribeSchedule", .proto = sched_completed },
    };

    var server: WireServer = .{ .answers = &answers };
    defer server.deinit();
    var c = try server.connect(.{ .rpc_timeout = .fromSeconds(1) });
    defer c.close();
    const sk = TimeSkipper.init(&c);

    // 1. Ordinary client with 1s rpc_timeout and 60s overall timeout.
    _ = try sk.fastForwardWorkflow(a, "w-base", "", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromSeconds(60),
    }, null);
    _ = try sk.fastForwardSchedule(a, "s-base", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromSeconds(60),
    }, null);
    _ = try sk.pollScheduleFastForward(a, "s-base", "ff-clamp", .{
        .timeout = .fromSeconds(60),
    }, null);

    // 2. Metadata-only withRpcOptions view (timeout = null) keeps metadata and 1s rpc_timeout clamp.
    var meta_view = try c.withRpcOptions(.{
        .metadata = &.{.{ .key = "x-ts-view", .value = "meta-only" }},
    });
    defer meta_view.close();
    const meta_sk = TimeSkipper.init(&meta_view);
    _ = try meta_sk.fastForwardWorkflow(a, "w-meta", "", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromSeconds(60),
    }, null);
    _ = try meta_sk.fastForwardSchedule(a, "s-meta", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromSeconds(60),
    }, null);

    // 3. Explicit 2s withRpcOptions view overrides 1s rpc_timeout (clamped against 60s overall timeout).
    var explicit_view = try c.withRpcOptions(.{
        .timeout = .fromSeconds(2),
        .metadata = &.{.{ .key = "x-ts-view", .value = "explicit-2s" }},
    });
    defer explicit_view.close();
    const explicit_sk = TimeSkipper.init(&explicit_view);
    _ = try explicit_sk.fastForwardWorkflow(a, "w-2s", "", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromSeconds(60),
    }, null);
    _ = try explicit_sk.fastForwardSchedule(a, "s-2s", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromSeconds(60),
    }, null);

    // 4. Tighter 500ms overall timeout tightens unary and poll RPCs to <= 500_000 us.
    _ = try sk.fastForwardWorkflow(a, "w-tight", "", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromMilliseconds(500),
    }, null);
    _ = try sk.fastForwardSchedule(a, "s-tight", .fromSeconds(60), .{
        .fast_forward_id = "ff-clamp",
        .timeout = .fromMilliseconds(500),
    }, null);
    _ = try sk.pollScheduleFastForward(a, "s-tight", "ff-clamp", .{
        .timeout = .fromMilliseconds(500),
    }, null);

    try testing.expectEqual(@as(usize, 18), server.callCount());

    // 0..4: ordinary 1s client.
    for ([_]usize{ 0, 2, 3, 4 }) |i| {
        const rec = try server.call(i);
        try testing.expectEqual(@as(u64, 1_000_000), try parseGrpcTimeoutMicros(rec.grpc_timeout.?));
    }
    {
        const poll_us = try parseGrpcTimeoutMicros((try server.call(1)).grpc_timeout.?);
        try testing.expect(poll_us > 1_000_000);
        try testing.expect(poll_us <= 60_000_000);
    }

    // 5..8: metadata-only view preserves metadata and 1s rpc_timeout clamp.
    for (5..9) |i| {
        const rec = try server.call(i);
        try testing.expectEqualStrings("meta-only", rec.custom_header.?);
        const timeout_us = try parseGrpcTimeoutMicros(rec.grpc_timeout.?);
        if (i == 6) {
            try testing.expect(timeout_us > 1_000_000);
            try testing.expect(timeout_us <= 60_000_000);
        } else {
            try testing.expectEqual(@as(u64, 1_000_000), timeout_us);
        }
    }

    // 9..12: explicit 2s view uses 2s for unary RPCs and 60s overall deadline for poll.
    for (9..13) |i| {
        const rec = try server.call(i);
        try testing.expectEqualStrings("explicit-2s", rec.custom_header.?);
        const timeout_us = try parseGrpcTimeoutMicros(rec.grpc_timeout.?);
        if (i == 10) {
            try testing.expect(timeout_us > 2_000_000);
            try testing.expect(timeout_us <= 60_000_000);
        } else {
            try testing.expectEqual(@as(u64, 2_000_000), timeout_us);
        }
    }

    // 13..17: tighter 500ms overall timeout tightens unary and poll grpc-timeout to <= 500_000 us.
    for (13..18) |i| {
        const timeout_us = try parseGrpcTimeoutMicros((try server.call(i)).grpc_timeout.?);
        try testing.expect(timeout_us > 0);
        try testing.expect(timeout_us <= 500_000);
    }
}
