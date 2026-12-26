//! Hermetic `GrpcOverride` wire tests for Time Skipping v2 client and schedule RPCs:
//! start / signal-with-start / update-with-start propagation, `updateWorkflowExecutionOptions`
//! whole-field mask and response lifting, `describeWorkflow` extended info lifting,
//! `pollWorkflowExecutionTimeSkipping` timeout/validation/error/response handling, and
//! schedule create/patch/describe wiring.

const std = @import("std");
const bridge = @import("bridge.zig");
const client_mod = @import("client.zig");
const proto = @import("proto.zig");
const schedule = @import("schedule.zig");
const temporal = @import("temporal.zig");
const time_skipping = @import("time_skipping.zig");
const workflow = @import("workflow.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Client = client_mod.Client;
const GrpcRequest = bridge.Connection.GrpcRequest;
const wfs = proto.temporal.api.workflowservice.v1;
const common = proto.temporal.api.common.v1;
const enums = proto.temporal.api.enums.v1;
const testing = std.testing;

/// Nothing listens here: the in-process tests answer the client's RPCs directly.
const closed_port = "127.0.0.1:1";

test {
    _ = time_skipping;
}

const Answer = struct {
    rpc: []const u8,
    status_code: u32 = 0,
    message: []const u8 = "",
    proto: []const u8 = "",
};

const RecordedCall = struct {
    rpc: []const u8,
    proto: []const u8,
    grpc_timeout: ?[]const u8 = null,
    custom_header: ?[]const u8 = null,
};

/// Serves a connection's RPCs in-process via `GrpcOverride`, answering `GetSystemInfo`
/// automatically and recording each request's method, wire bytes, and relevant headers.
const WireServer = struct {
    answers: []const Answer,
    record_arena: Allocator,
    calls: std.ArrayList(RecordedCall) = .empty,
    mutex: Io.Mutex = .init,
    override: bridge.Connection.GrpcOverride = .{ .handle = handle },

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *WireServer = @ptrCast(@alignCast(ctx.?));
        if (std.mem.eql(u8, req.rpc(), "GetSystemInfo")) return req.respond(testing.allocator, .{});
        s.mutex.lockUncancelable(testing.io);
        const index = s.calls.items.len;
        const ok = s.recordLocked(req);
        s.mutex.unlock(testing.io);
        if (!ok) return req.respond(testing.allocator, .{ .status_code = 13, .message = "OOM recording request" });
        if (index >= s.answers.len) return req.respond(testing.allocator, .{ .status_code = 9, .message = "unexpected extra RPC" });
        const answer = s.answers[index];
        if (!std.mem.eql(u8, req.rpc(), answer.rpc)) return req.respond(testing.allocator, .{ .status_code = 9, .message = "unexpected RPC method" });
        if (answer.status_code != 0) return req.respond(testing.allocator, .{ .status_code = answer.status_code, .message = answer.message });
        req.respond(testing.allocator, .{ .proto = answer.proto });
    }

    fn recordLocked(s: *WireServer, req: GrpcRequest) bool {
        const rpc_copy = s.record_arena.dupe(u8, req.rpc()) catch return false;
        const proto_copy = s.record_arena.dupe(u8, req.proto()) catch return false;
        const grpc_timeout = if (req.header("grpc-timeout")) |v| (s.record_arena.dupe(u8, v) catch return false) else null;
        const custom_header = if (req.header("x-ts-view")) |v| (s.record_arena.dupe(u8, v) catch return false) else null;
        s.calls.append(s.record_arena, .{
            .rpc = rpc_copy,
            .proto = proto_copy,
            .grpc_timeout = grpc_timeout,
            .custom_header = custom_header,
        }) catch return false;
        return true;
    }

    fn callCount(s: *WireServer) usize {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return s.calls.items.len;
    }

    fn call(s: *WireServer, index: usize) !RecordedCall {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        if (index >= s.calls.items.len) return error.TestUnexpectedResult;
        return s.calls.items[index];
    }

    fn decode(s: *WireServer, comptime Request: type, arena: Allocator, index: usize) !Request {
        const recorded = try s.call(index);
        var reader: Io.Reader = .fixed(recorded.proto);
        return Request.decode(&reader, arena);
    }
};

fn encodeProto(arena: Allocator, msg: anytype) ![]const u8 {
    var out: Io.Writer.Allocating = .init(arena);
    try msg.encode(&out.writer, arena);
    return out.written();
}

fn connectServer(c: *Client, server: *WireServer) !void {
    server.override.ctx = server;
    const conn = try bridge.Connection.connect(testing.allocator, testing.io, c.shared.runtime, .{
        .target_url = "http://" ++ closed_port,
        .identity = c.identity,
        .grpc_override = &server.override,
        .retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 0, .max_elapsed_time_ms = 0 },
    }, null);
    c.shared.connection_mutex.lockUncancelable(testing.io);
    c.shared.connection = conn;
    c.shared.connection_mutex.unlock(testing.io);
}

const Fixtures = struct {
    fn dummyWf(_: *workflow.Context) !void {}
    const DummyWf = workflow.Def("DummyWf", dummyWf);
    const Ping = workflow.SignalDef("ping", fn () void);
    const Poke = workflow.UpdateDef("poke", fn () void);
};

test "time skipping v2 does not add a top-level temporal.time_skipping export" {
    try testing.expect(!@hasDecl(temporal, "time_skipping"));
    try testing.expect(client_mod.TimeSkippingConfig == time_skipping.TimeSkippingConfig);
    try testing.expect(client_mod.FastForwardConfig == time_skipping.FastForwardConfig);
    try testing.expect(client_mod.TimeSkippingInfo == time_skipping.TimeSkippingInfo);
    try testing.expect(client_mod.TimeSkippingFastForwardInfo == time_skipping.TimeSkippingFastForwardInfo);
}

test "time skipping v2 start, signal-with-start, and update-with-start propagate time_skipping_config" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var multi_responses: std.ArrayList(wfs.ExecuteMultiOperationResponse.Response) = .empty;
    try multi_responses.appendSlice(a, &.{
        .{ .response = .{ .start_workflow = .{ .run_id = "run-uwas" } } },
        .{ .response = .{ .update_workflow = .{ .stage = .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED } } },
    });

    const answers = [_]Answer{
        .{ .rpc = "StartWorkflowExecution", .proto = try encodeProto(a, wfs.StartWorkflowExecutionResponse{ .run_id = "run-start" }) },
        .{ .rpc = "StartWorkflowExecution", .proto = try encodeProto(a, wfs.StartWorkflowExecutionResponse{ .run_id = "run-plain" }) },
        .{ .rpc = "SignalWithStartWorkflowExecution", .proto = try encodeProto(a, wfs.SignalWithStartWorkflowExecutionResponse{ .run_id = "run-sws" }) },
        .{ .rpc = "ExecuteMultiOperation", .proto = try encodeProto(a, wfs.ExecuteMultiOperationResponse{ .responses = multi_responses }) },
    };

    var record_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    var server: WireServer = .{ .answers = &answers, .record_arena = record_arena.allocator() };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null });
    defer {
        c.close();
        server.mutex.lockUncancelable(testing.io);
        defer server.mutex.unlock(testing.io);
        record_arena.deinit();
    }
    try connectServer(&c, &server);

    const ts_cfg: client_mod.TimeSkippingConfig = .{
        .enabled = true,
        .fast_forward_config = .{
            .id = "ff-start-1",
            .duration = .fromNanoseconds(30 * std.time.ns_per_s + 500_000_000),
        },
        .disable_propagation = true,
        .max_session_skip_count = 15,
    };

    var run1 = try c.executeWorkflow(Fixtures.DummyWf, .{
        .id = "wf-start",
        .task_queue = "tq",
        .time_skipping_config = ts_cfg,
    }, .{});
    defer run1.deinit();

    var run2 = try c.executeWorkflow(Fixtures.DummyWf, .{
        .id = "wf-plain",
        .task_queue = "tq",
    }, .{});
    defer run2.deinit();

    var run3 = try c.signalWithStartWorkflow(Fixtures.DummyWf, .{
        .id = "wf-sws",
        .task_queue = "tq",
        .time_skipping_config = ts_cfg,
    }, .{}, Fixtures.Ping, .{});
    defer run3.deinit();

    var handle = try c.updateWithStartWorkflow(Fixtures.DummyWf, .{
        .id = "wf-uwas",
        .task_queue = "tq",
        .id_conflict_policy = .use_existing,
        .time_skipping_config = ts_cfg,
    }, .{}, Fixtures.Poke, .{}, .{ .wait_for_stage = .completed });
    defer handle.deinit();

    try testing.expectEqual(@as(usize, 4), server.callCount());

    const start_req = try server.decode(wfs.StartWorkflowExecutionRequest, a, 0);
    const start_cfg = start_req.time_skipping_config.?;
    try testing.expect(start_cfg.enabled);
    try testing.expect(start_cfg.disable_propagation);
    try testing.expectEqual(@as(i32, 15), start_cfg.max_session_skip_count);
    try testing.expectEqualStrings("ff-start-1", start_cfg.fast_forward_config.?.id);
    try testing.expectEqual(@as(i64, 30), start_cfg.fast_forward_config.?.duration.?.seconds);
    try testing.expectEqual(@as(i32, 500_000_000), start_cfg.fast_forward_config.?.duration.?.nanos);

    const plain_req = try server.decode(wfs.StartWorkflowExecutionRequest, a, 1);
    try testing.expectEqual(@as(?common.TimeSkippingConfig, null), plain_req.time_skipping_config);

    const sws_req = try server.decode(wfs.SignalWithStartWorkflowExecutionRequest, a, 2);
    const sws_cfg = sws_req.time_skipping_config.?;
    try testing.expect(sws_cfg.enabled);
    try testing.expect(sws_cfg.disable_propagation);
    try testing.expectEqual(@as(i32, 15), sws_cfg.max_session_skip_count);
    try testing.expectEqualStrings("ff-start-1", sws_cfg.fast_forward_config.?.id);
    try testing.expectEqual(@as(i64, 30), sws_cfg.fast_forward_config.?.duration.?.seconds);

    const multi_req = try server.decode(wfs.ExecuteMultiOperationRequest, a, 3);
    try testing.expectEqual(@as(usize, 2), multi_req.operations.items.len);
    const embedded_cfg = multi_req.operations.items[0].operation.?.start_workflow.time_skipping_config.?;
    try testing.expect(embedded_cfg.enabled);
    try testing.expect(embedded_cfg.disable_propagation);
    try testing.expectEqual(@as(i32, 15), embedded_cfg.max_session_skip_count);
    try testing.expectEqualStrings("ff-start-1", embedded_cfg.fast_forward_config.?.id);
    try testing.expectEqual(@as(i64, 30), embedded_cfg.fast_forward_config.?.duration.?.seconds);
}

test "time skipping v2 updateWorkflowExecutionOptions sends whole-field mask, lifts response, and rejects empty changes" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const resp_set = try encodeProto(a, wfs.UpdateWorkflowExecutionOptionsResponse{
        .workflow_execution_options = .{
            .time_skipping_config = .{
                .enabled = true,
                .fast_forward_config = .{
                    .id = "ff-upd",
                    .duration = .{ .seconds = 60, .nanos = 0 },
                },
                .disable_propagation = false,
                .max_session_skip_count = 50,
            },
        },
    });
    const resp_empty = try encodeProto(a, wfs.UpdateWorkflowExecutionOptionsResponse{
        .workflow_execution_options = .{},
    });

    const answers = [_]Answer{
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = resp_set },
        .{ .rpc = "UpdateWorkflowExecutionOptions", .proto = resp_empty },
    };

    var record_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    var server: WireServer = .{ .answers = &answers, .record_arena = record_arena.allocator() };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null });
    defer {
        c.close();
        server.mutex.lockUncancelable(testing.io);
        defer server.mutex.unlock(testing.io);
        record_arena.deinit();
    }
    try connectServer(&c, &server);

    // All-null changes must still be rejected before any RPC is sent.
    try testing.expectError(error.InvalidOptions, c.updateWorkflowExecutionOptions(a, "wf-opts", "", .{}));
    try testing.expectEqual(@as(usize, 0), server.callCount());

    const updated = try c.updateWorkflowExecutionOptions(a, "wf-opts", "run-1", .{
        .time_skipping_config = .{
            .enabled = true,
            .fast_forward_config = .{ .id = "ff-upd", .duration = .fromSeconds(60) },
            .disable_propagation = false,
            .max_session_skip_count = 50,
        },
    });
    const req0 = try server.decode(wfs.UpdateWorkflowExecutionOptionsRequest, a, 0);
    try testing.expectEqual(@as(usize, 1), req0.update_mask.?.paths.items.len);
    try testing.expectEqualStrings("time_skipping_config", req0.update_mask.?.paths.items[0]);
    const sent_cfg = req0.workflow_execution_options.?.time_skipping_config.?;
    try testing.expect(sent_cfg.enabled);
    try testing.expectEqual(@as(i32, 50), sent_cfg.max_session_skip_count);
    try testing.expectEqualStrings("ff-upd", sent_cfg.fast_forward_config.?.id);
    try testing.expectEqual(@as(i64, 60), sent_cfg.fast_forward_config.?.duration.?.seconds);

    const lifted = updated.time_skipping_config.?;
    try testing.expect(lifted.enabled);
    try testing.expect(!lifted.disable_propagation);
    try testing.expectEqual(@as(i32, 50), lifted.max_session_skip_count);
    try testing.expectEqualStrings("ff-upd", lifted.fast_forward_config.?.id);
    try testing.expectEqual(Io.Duration.fromSeconds(60), lifted.fast_forward_config.?.duration);

    const cleared = try c.updateWorkflowExecutionOptions(a, "wf-opts", "run-1", .{
        .time_skipping_config = .{ .enabled = false },
    });
    try testing.expectEqual(@as(?client_mod.TimeSkippingConfig, null), cleared.time_skipping_config);
    try testing.expectEqual(@as(usize, 2), server.callCount());
}

test "time skipping v2 describeWorkflow lifts workflow_extended_info.time_skipping_info when present or null" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const base_info: proto.temporal.api.workflow.v1.WorkflowExecutionInfo = .{
        .execution = .{ .workflow_id = "wf-desc", .run_id = "run-desc" },
        .type = .{ .name = "DummyWf" },
        .task_queue = "tq",
        .status = .WORKFLOW_EXECUTION_STATUS_RUNNING,
    };
    const resp_populated = try encodeProto(a, wfs.DescribeWorkflowExecutionResponse{
        .workflow_execution_info = base_info,
        .workflow_extended_info = .{
            .time_skipping_info = .{
                .current_time = .{ .seconds = 1_770_000_000, .nanos = 500 },
                .effective_config = .{
                    .enabled = true,
                    .disable_propagation = true,
                    .max_session_skip_count = 80,
                },
                .fast_forward_info = .{
                    .fast_forward_duration = .{ .seconds = 300, .nanos = 0 },
                    .fast_forward_id = "ff-desc-1",
                    .target_time = .{ .seconds = 1_770_000_300, .nanos = 500 },
                    .has_completed = true,
                },
                .current_session_skip_count = 3,
            },
        },
    });
    const resp_no_ext = try encodeProto(a, wfs.DescribeWorkflowExecutionResponse{
        .workflow_execution_info = base_info,
        .workflow_extended_info = null,
    });
    const resp_no_ts = try encodeProto(a, wfs.DescribeWorkflowExecutionResponse{
        .workflow_execution_info = base_info,
        .workflow_extended_info = .{ .time_skipping_info = null },
    });

    const answers = [_]Answer{
        .{ .rpc = "DescribeWorkflowExecution", .proto = resp_populated },
        .{ .rpc = "DescribeWorkflowExecution", .proto = resp_no_ext },
        .{ .rpc = "DescribeWorkflowExecution", .proto = resp_no_ts },
    };

    var record_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    var server: WireServer = .{ .answers = &answers, .record_arena = record_arena.allocator() };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null });
    defer {
        c.close();
        server.mutex.lockUncancelable(testing.io);
        defer server.mutex.unlock(testing.io);
        record_arena.deinit();
    }
    try connectServer(&c, &server);

    const desc0 = try c.describeWorkflow(a, "wf-desc", "run-desc");
    const ts = desc0.time_skipping_info.?;
    try testing.expectEqual(@as(?Io.Timestamp, .fromNanoseconds(1_770_000_000 * std.time.ns_per_s + 500)), ts.current_time);
    try testing.expectEqual(@as(i32, 3), ts.current_session_skip_count);
    try testing.expect(ts.effective_config.?.enabled);
    try testing.expect(ts.effective_config.?.disable_propagation);
    try testing.expectEqual(@as(i32, 80), ts.effective_config.?.max_session_skip_count);
    try testing.expectEqualStrings("ff-desc-1", ts.fast_forward_info.?.fast_forward_id);
    try testing.expectEqual(@as(?Io.Duration, .fromSeconds(300)), ts.fast_forward_info.?.fast_forward_duration);
    try testing.expectEqual(@as(?Io.Timestamp, .fromNanoseconds(1_770_000_300 * std.time.ns_per_s + 500)), ts.fast_forward_info.?.target_time);
    try testing.expect(ts.fast_forward_info.?.has_completed);

    const desc1 = try c.describeWorkflow(a, "wf-desc", "run-desc");
    try testing.expectEqual(@as(?client_mod.TimeSkippingInfo, null), desc1.time_skipping_info);

    const desc2 = try c.describeWorkflow(a, "wf-desc", "run-desc");
    try testing.expectEqual(@as(?client_mod.TimeSkippingInfo, null), desc2.time_skipping_info);
}

test "time skipping v2 pollWorkflowExecutionTimeSkipping respects timeouts, validates options, maps errors, and decodes responses" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const completed_resp = try encodeProto(a, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = enums.FastForwardPollingResult.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
        .fast_forward_info = .{
            .fast_forward_duration = .{ .seconds = 45, .nanos = 0 },
            .fast_forward_id = "ff-poll-1",
            .target_time = .{ .seconds = 1_780_000_045, .nanos = 0 },
            .has_completed = true,
        },
    });
    const failed_resp = try encodeProto(a, wfs.PollWorkflowExecutionTimeSkippingResponse{
        .fast_forward_polling_result = enums.FastForwardPollingResult.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
        .failed_reason = "workflow closed",
    });

    const answers = [_]Answer{
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = completed_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = failed_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = completed_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .proto = completed_resp },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 5, .message = "workflow not found" },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 4, .message = "poll timed out" },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 12, .message = "time skipping v2 unimplemented" },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 6, .message = "unexpected already exists" },
        .{ .rpc = "PollWorkflowExecutionTimeSkipping", .status_code = 4, .message = "no status_out" },
    };

    var record_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    var server: WireServer = .{ .answers = &answers, .record_arena = record_arena.allocator() };
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .rpc_timeout = .fromSeconds(4),
    });
    defer {
        c.close();
        server.mutex.lockUncancelable(testing.io);
        defer server.mutex.unlock(testing.io);
        record_arena.deinit();
    }
    try connectServer(&c, &server);

    // Validation failures clear status_out and never hit the server.
    var status: ?client_mod.PollTimeSkippingStatus = .{ .code = 99, .message = "stale" };
    try testing.expectError(error.InvalidOptions, c.pollWorkflowExecutionTimeSkipping(a, "", "", "ff-1", null, &status));
    try testing.expectEqual(@as(?client_mod.PollTimeSkippingStatus, null), status);

    status = .{ .code = 99, .message = "stale" };
    try testing.expectError(error.InvalidOptions, c.pollWorkflowExecutionTimeSkipping(a, "wf-1", "", "", null, &status));
    try testing.expectEqual(@as(?client_mod.PollTimeSkippingStatus, null), status);

    try testing.expectError(error.InvalidOptions, c.pollWorkflowExecutionTimeSkipping(a, "wf-1", "", "ff-1", .zero, &status));
    try testing.expectError(error.InvalidOptions, c.pollWorkflowExecutionTimeSkipping(a, "wf-1", "", "ff-1", .fromMilliseconds(-50), &status));
    try testing.expectEqual(@as(usize, 0), server.callCount());

    // 0: timeout == null ignores Options.rpc_timeout (4s = 4000000u) and decodes response.
    const resp0 = try c.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "run-poll", "ff-poll-1", null, &status);
    try testing.expectEqual(@as(?client_mod.PollTimeSkippingStatus, null), status);
    try testing.expectEqual(enums.FastForwardPollingResult.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED, resp0.fast_forward_polling_result);
    try testing.expectEqualStrings("ff-poll-1", resp0.fast_forward_info.?.fast_forward_id);
    try testing.expect(resp0.fast_forward_info.?.has_completed);
    const req0 = try server.decode(wfs.PollWorkflowExecutionTimeSkippingRequest, a, 0);
    try testing.expectEqualStrings("default", req0.namespace);
    try testing.expectEqualStrings("wf-poll", req0.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("run-poll", req0.workflow_execution.?.run_id);
    try testing.expectEqualStrings("ff-poll-1", req0.fast_forward_id);
    const call0 = try server.call(0);
    if (call0.grpc_timeout) |t| try testing.expect(!std.mem.eql(u8, t, "4000000u"));

    // 1: explicit positive timeout bounds grpc-timeout on this poll attempt.
    const resp1 = try c.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-poll-2", .fromMilliseconds(2500), &status);
    try testing.expectEqual(enums.FastForwardPollingResult.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED, resp1.fast_forward_polling_result);
    try testing.expectEqualStrings("workflow closed", resp1.failed_reason);
    const call1 = try server.call(1);
    try testing.expectEqualStrings("2500000u", call1.grpc_timeout.?);

    // 2 & 3: withRpcOptions view metadata flows through, view timeout doesn't truncate null
    // timeout, and explicit timeout still overrides.
    var view = try c.withRpcOptions(.{
        .timeout = .fromSeconds(3),
        .metadata = &.{.{ .key = "x-ts-view", .value = "yes" }},
    });
    defer view.close();
    _ = try view.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-view-1", null, null);
    const call2 = try server.call(2);
    try testing.expectEqualStrings("yes", call2.custom_header.?);
    if (call2.grpc_timeout) |t| {
        try testing.expect(!std.mem.eql(u8, t, "3000000u"));
        try testing.expect(!std.mem.eql(u8, t, "4000000u"));
    }
    _ = try view.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-view-2", .fromMilliseconds(1500), null);
    const call3 = try server.call(3);
    try testing.expectEqualStrings("yes", call3.custom_header.?);
    try testing.expectEqualStrings("1500000u", call3.grpc_timeout.?);

    // 4: NOT_FOUND maps to error.NotFound without populating status_out.
    status = .{ .code = 99, .message = "stale" };
    try testing.expectError(error.NotFound, c.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-404", null, &status));
    try testing.expectEqual(@as(?client_mod.PollTimeSkippingStatus, null), status);

    // 5: DEADLINE_EXCEEDED (4) maps to error.RpcFailed and populates status_out.
    try testing.expectError(error.RpcFailed, c.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-deadline", .fromSeconds(1), &status));
    try testing.expectEqual(@as(u32, 4), status.?.code);
    try testing.expectEqualStrings("poll timed out", status.?.message);

    // 6: UNIMPLEMENTED (12) maps to error.RpcFailed and populates status_out.
    try testing.expectError(error.RpcFailed, c.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-unimpl", null, &status));
    try testing.expectEqual(@as(u32, 12), status.?.code);
    try testing.expectEqualStrings("time skipping v2 unimplemented", status.?.message);

    // 7: ALREADY_EXISTS (6) maps to error.InvalidResponse.
    try testing.expectError(error.InvalidResponse, c.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-exists", null, &status));

    // 8: status_out == null on RpcFailed returns error.RpcFailed cleanly.
    try testing.expectError(error.RpcFailed, c.pollWorkflowExecutionTimeSkipping(a, "wf-poll", "", "ff-nostatus", null, null));

    try testing.expectEqual(@as(usize, 9), server.callCount());
}

test "time skipping v2 schedule create, setTimeSkippingConfig, and describe wire time_skipping_config and info" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const base_sched_pb = try (schedule.Schedule{
        .action = try schedule.startWorkflow(a, Fixtures.DummyWf, .{}, .{ .id = "wf-sched", .task_queue = "tq" }),
        .spec = .{ .intervals = &.{.{ .every = .fromSeconds(60) }} },
    }).toProto(a, null);

    const desc_with_ts = try encodeProto(a, wfs.DescribeScheduleResponse{
        .schedule = base_sched_pb,
        .info = .{
            .action_count = 2,
            .time_skipping_info = .{
                .current_time = .{ .seconds = 1_790_000_000, .nanos = 0 },
                .effective_config = .{
                    .enabled = true,
                    .disable_propagation = true,
                    .max_session_skip_count = 33,
                },
                .fast_forward_info = .{
                    .fast_forward_duration = .{ .seconds = 600, .nanos = 0 },
                    .fast_forward_id = "ff-sched-1",
                    .target_time = .{ .seconds = 1_790_000_600, .nanos = 0 },
                    .has_completed = false,
                },
                .current_session_skip_count = 4,
            },
        },
    });
    const desc_without_ts = try encodeProto(a, wfs.DescribeScheduleResponse{
        .schedule = base_sched_pb,
        .info = .{ .action_count = 1, .time_skipping_info = null },
    });

    const answers = [_]Answer{
        .{ .rpc = "CreateSchedule" },
        .{ .rpc = "CreateSchedule" },
        .{ .rpc = "CreateSchedule" },
        .{ .rpc = "PatchSchedule" },
        .{ .rpc = "DescribeSchedule", .proto = desc_with_ts },
        .{ .rpc = "DescribeSchedule", .proto = desc_without_ts },
    };

    var record_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    var server: WireServer = .{ .answers = &answers, .record_arena = record_arena.allocator() };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null });
    defer {
        c.close();
        server.mutex.lockUncancelable(testing.io);
        defer server.mutex.unlock(testing.io);
        record_arena.deinit();
    }
    try connectServer(&c, &server);

    const sched: schedule.Schedule = .{
        .action = try schedule.startWorkflow(a, Fixtures.DummyWf, .{}, .{ .id = "wf-sched", .task_queue = "tq" }),
        .spec = .{ .intervals = &.{.{ .every = .fromSeconds(60) }} },
    };
    const ts_cfg: client_mod.TimeSkippingConfig = .{
        .enabled = true,
        .fast_forward_config = .{ .id = "ff-sched-init", .duration = .fromSeconds(180) },
        .disable_propagation = true,
        .max_session_skip_count = 20,
    };

    // 0: CreateSchedule with time_skipping_config alone populates initial_patch.
    var h0 = try c.createSchedule("sched-ts-only", .{
        .schedule = sched,
        .time_skipping_config = ts_cfg,
    });
    defer h0.deinit();
    const create0 = try server.decode(wfs.CreateScheduleRequest, a, 0);
    const patch0 = create0.initial_patch.?;
    try testing.expectEqual(@as(?proto.temporal.api.schedule.v1.TriggerImmediatelyRequest, null), patch0.trigger_immediately);
    try testing.expectEqual(@as(usize, 0), patch0.backfill_request.items.len);
    const cfg0 = patch0.time_skipping_config.?;
    try testing.expect(cfg0.enabled);
    try testing.expect(cfg0.disable_propagation);
    try testing.expectEqual(@as(i32, 20), cfg0.max_session_skip_count);
    try testing.expectEqualStrings("ff-sched-init", cfg0.fast_forward_config.?.id);
    try testing.expectEqual(@as(i64, 180), cfg0.fast_forward_config.?.duration.?.seconds);

    // 1: CreateSchedule with time_skipping_config alongside trigger_immediately and backfill.
    var h1 = try c.createSchedule("sched-ts-combined", .{
        .schedule = sched,
        .trigger_immediately = true,
        .backfill = &.{.{
            .start = .fromNanoseconds(1_700_000_000 * std.time.ns_per_s),
            .end = .fromNanoseconds(1_700_003_600 * std.time.ns_per_s),
        }},
        .time_skipping_config = ts_cfg,
    });
    defer h1.deinit();
    const create1 = try server.decode(wfs.CreateScheduleRequest, a, 1);
    const patch1 = create1.initial_patch.?;
    try testing.expect(patch1.trigger_immediately != null);
    try testing.expectEqual(@as(usize, 1), patch1.backfill_request.items.len);
    try testing.expect(patch1.time_skipping_config.?.enabled);
    try testing.expectEqualStrings("ff-sched-init", patch1.time_skipping_config.?.fast_forward_config.?.id);

    // 2: CreateSchedule without initial_patch fields leaves initial_patch null.
    var h2 = try c.createSchedule("sched-plain", .{ .schedule = sched });
    defer h2.deinit();
    const create2 = try server.decode(wfs.CreateScheduleRequest, a, 2);
    try testing.expectEqual(@as(?proto.temporal.api.schedule.v1.SchedulePatch, null), create2.initial_patch);

    // 3: ScheduleHandle.setTimeSkippingConfig sends PatchSchedule with time_skipping_config.
    try h0.setTimeSkippingConfig(.{
        .enabled = false,
        .fast_forward_config = .{ .id = "ff-sched-patch", .duration = .fromSeconds(600) },
        .disable_propagation = false,
        .max_session_skip_count = 10,
    });
    const patch_req = try server.decode(wfs.PatchScheduleRequest, a, 3);
    try testing.expectEqualStrings("default", patch_req.namespace);
    try testing.expectEqualStrings("sched-ts-only", patch_req.schedule_id);
    const patched_cfg = patch_req.patch.?.time_skipping_config.?;
    try testing.expect(!patched_cfg.enabled);
    try testing.expect(!patched_cfg.disable_propagation);
    try testing.expectEqual(@as(i32, 10), patched_cfg.max_session_skip_count);
    try testing.expectEqualStrings("ff-sched-patch", patched_cfg.fast_forward_config.?.id);
    try testing.expectEqual(@as(i64, 600), patched_cfg.fast_forward_config.?.duration.?.seconds);

    // 4: ScheduleHandle.describe lifts schedule.Info.time_skipping_info when present.
    const desc0 = try h0.describe(a);
    const ts_info = desc0.info.time_skipping_info.?;
    try testing.expectEqual(@as(?Io.Timestamp, .fromNanoseconds(1_790_000_000 * std.time.ns_per_s)), ts_info.current_time);
    try testing.expectEqual(@as(i32, 4), ts_info.current_session_skip_count);
    try testing.expect(ts_info.effective_config.?.enabled);
    try testing.expect(ts_info.effective_config.?.disable_propagation);
    try testing.expectEqual(@as(i32, 33), ts_info.effective_config.?.max_session_skip_count);
    try testing.expectEqualStrings("ff-sched-1", ts_info.fast_forward_info.?.fast_forward_id);
    try testing.expectEqual(@as(?Io.Duration, .fromSeconds(600)), ts_info.fast_forward_info.?.fast_forward_duration);
    try testing.expectEqual(@as(?Io.Timestamp, .fromNanoseconds(1_790_000_600 * std.time.ns_per_s)), ts_info.fast_forward_info.?.target_time);
    try testing.expect(!ts_info.fast_forward_info.?.has_completed);

    // 5: ScheduleHandle.describe returns null time_skipping_info when absent.
    const desc1 = try h0.describe(a);
    try testing.expectEqual(@as(?client_mod.TimeSkippingInfo, null), desc1.info.time_skipping_info);

    try testing.expectEqual(@as(usize, 6), server.callCount());
}
