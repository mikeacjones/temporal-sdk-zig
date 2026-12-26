//! The client's typed operations against answers served in process: a connection whose calls
//! an RPC override answers with preset responses, so a test can give the client a response a
//! dev server won't send. Covers history pages sent as raw history (`fetchHistory`,
//! `historyIterator`, `WorkflowRun.get`), a schedule description that outlives its handle
//! (`ScheduleHandle.describe`), and the requests of `resetWorkflow` (reset targets and
//! post-reset operations) and `updateWorkflowExecutionOptions` (priority), with
//! `resetPointEventId`.
//!
//! Also dev-server tests of reset targets, post-reset operations and the Nexus reapply
//! exclusion, through `testing.WorkflowEnvironment`.

const std = @import("std");
const client_mod = @import("client.zig");
const bridge = @import("bridge.zig");
const proto = @import("proto.zig");
const converter = @import("converter.zig");
const protojson = @import("protojson.zig");
const schedule = @import("schedule.zig");
const nexus = @import("nexus.zig");
const testing_mod = @import("testing.zig");
const worker_mod = @import("worker.zig");
const workflow = @import("workflow.zig");
const deployment = @import("deployment.zig");
const Client = client_mod.Client;
const GrpcRequest = bridge.Connection.GrpcRequest;

const testing = std.testing;
const Allocator = std.mem.Allocator;
const wfs = proto.temporal.api.workflowservice.v1;
const history_v1 = proto.temporal.api.history.v1;
const common = proto.temporal.api.common.v1;
const enums = proto.temporal.api.enums.v1;

/// Nothing listens here: the server below answers the client's calls itself.
const closed_port = "127.0.0.1:1";

/// One call's preset answer: the method it answers and its encoded response, or, with a
/// nonzero `status_code`, the gRPC status it fails with.
const Answer = struct {
    rpc: []const u8,
    proto: []const u8,
    status_code: u32 = 0,
    message: []const u8 = "",
};

/// Serves a connection's calls in Zig: answers GetSystemInfo, and every other call with the
/// next of `answers`, in order. A call for another method than the next answer names, or one
/// after the last answer, fails with FAILED_PRECONDITION. Counts the calls it answers.
const Server = struct {
    answers: []const Answer,
    /// When set, the request bytes of each call answered (GetSystemInfo aside) are copied
    /// into it and listed in `requests`, in order.
    record: ?Allocator = null,
    requests: std.ArrayList([]const u8) = .empty,
    /// Guards `calls`, `requests` and the state of the `record` allocator: `handle` runs on
    /// the core's threads.
    mutex: std.Io.Mutex = .init,
    calls: usize = 0,
    override: bridge.Connection.GrpcOverride = .{ .handle = handle },

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *Server = @ptrCast(@alignCast(ctx.?));
        if (std.mem.eql(u8, req.rpc(), "GetSystemInfo")) return req.respond(testing.allocator, .{});
        s.mutex.lockUncancelable(testing.io);
        const index = s.calls;
        s.calls += 1;
        const recorded = if (s.record) |a| blk: {
            const copy = a.dupe(u8, req.proto()) catch break :blk false;
            s.requests.append(a, copy) catch break :blk false;
            break :blk true;
        } else true;
        s.mutex.unlock(testing.io);
        if (!recorded) return req.respond(testing.allocator, .{ .status_code = 8, .message = "the test ran out of memory recording the request" });
        if (index >= s.answers.len) return req.respond(testing.allocator, .{ .status_code = 9, .message = "the test has no answer left" });
        const answer = s.answers[index];
        if (!std.mem.eql(u8, req.rpc(), answer.rpc)) return req.respond(testing.allocator, .{ .status_code = 9, .message = "the test expected another method" });
        if (answer.status_code != 0) return req.respond(testing.allocator, .{ .status_code = answer.status_code, .message = answer.message });
        req.respond(testing.allocator, .{ .proto = answer.proto });
    }

    fn callCount(s: *Server) usize {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return s.calls;
    }

    /// The bytes of the request of call `index` (GetSystemInfo aside), or null before that
    /// call. Written once under `mutex` and never changed, so valid until `record` is freed.
    fn request(s: *Server, index: usize) ?[]const u8 {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return if (index < s.requests.items.len) s.requests.items[index] else null;
    }
};

/// Gives `c` (from `Client.init`, unconnected) a connection whose calls `server` answers.
fn connectToServer(c: *Client, server: *Server) !void {
    server.override.ctx = server;
    return connectToOverride(c, &server.override);
}

/// Gives `c` (from `Client.init`, unconnected) a connection whose calls `override` answers,
/// with a retry policy that resends a call failing with a retryable status within
/// milliseconds.
fn connectToOverride(c: *Client, override: *bridge.Connection.GrpcOverride) !void {
    const conn = try bridge.Connection.connect(testing.allocator, testing.io, c.shared.runtime, .{
        .target_url = "http://" ++ closed_port,
        .identity = c.identity,
        .grpc_override = override,
        .retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 3, .max_elapsed_time_ms = 0 },
    }, null);
    c.shared.connection_mutex.lockUncancelable(testing.io);
    c.shared.connection = conn;
    c.shared.connection_mutex.unlock(testing.io);
}

fn initClient() !Client {
    return Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null });
}

fn encodeMessage(arena: Allocator, message: anytype) ![]const u8 {
    var out: std.Io.Writer.Allocating = .init(arena);
    try message.encode(&out.writer, arena);
    return out.written();
}

// ---------------------------------------------------------------- raw history

const history_rpc = "GetWorkflowExecutionHistory";
const describe_rpc = "DescribeWorkflowExecution";

/// A DescribeWorkflowExecution response for run-1 of wf-raw in `status`.
fn describePage(arena: Allocator, status: enums.WorkflowExecutionStatus) ![]const u8 {
    return encodeMessage(arena, wfs.DescribeWorkflowExecutionResponse{ .workflow_execution_info = .{
        .execution = .{ .workflow_id = "wf-raw", .run_id = "run-1" },
        .status = status,
    } });
}

/// A closed run's history: started, three workflow-task events, and completed with the
/// result "done".
fn closedRunEvents(arena: Allocator) ![]const history_v1.HistoryEvent {
    var result: common.Payloads = .{};
    try result.payloads.append(arena, try converter.toPayload(arena, @as([]const u8, "done")));
    const events = try arena.alloc(history_v1.HistoryEvent, 5);
    events[0] = .{ .event_id = 1, .event_type = .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, .attributes = .{ .workflow_execution_started_event_attributes = .{
        .workflow_type = .{ .name = "RawHistoryWorkflow" },
        .task_queue = .{ .name = "raw-history" },
    } } };
    events[1] = .{ .event_id = 2, .event_type = .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, .attributes = .{ .workflow_task_scheduled_event_attributes = .{ .attempt = 1 } } };
    events[2] = .{ .event_id = 3, .event_type = .EVENT_TYPE_WORKFLOW_TASK_STARTED, .attributes = .{ .workflow_task_started_event_attributes = .{ .scheduled_event_id = 2 } } };
    events[3] = .{ .event_id = 4, .event_type = .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, .attributes = .{ .workflow_task_completed_event_attributes = .{ .scheduled_event_id = 2, .started_event_id = 3 } } };
    events[4] = .{ .event_id = 5, .event_type = .EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, .attributes = .{ .workflow_execution_completed_event_attributes = .{
        .result = result,
        .workflow_task_completed_event_id = 4,
    } } };
    return events;
}

fn historyOf(arena: Allocator, events: []const history_v1.HistoryEvent) !history_v1.History {
    var h: history_v1.History = .{};
    try h.events.appendSlice(arena, events);
    return h;
}

const Blob = struct {
    encoding: enums.EncodingType = .ENCODING_TYPE_PROTO3,
    events: []const history_v1.HistoryEvent,
};

/// A history page carrying `events` in `history`.
fn historyPage(arena: Allocator, events: []const history_v1.HistoryEvent, token: []const u8) ![]const u8 {
    return encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{ .history = try historyOf(arena, events), .next_page_token = token });
}

/// A history page carrying `blobs` in `raw_history`, each a `History` in its encoding.
fn rawPage(arena: Allocator, blobs: []const Blob, token: []const u8) ![]const u8 {
    var response: wfs.GetWorkflowExecutionHistoryResponse = .{ .next_page_token = token };
    for (blobs) |b| {
        const h = try historyOf(arena, b.events);
        const data = switch (b.encoding) {
            .ENCODING_TYPE_JSON => try protojson.encode(arena, h),
            else => try encodeMessage(arena, h),
        };
        try response.raw_history.append(arena, .{ .encoding_type = b.encoding, .data = data });
    }
    return encodeMessage(arena, response);
}

/// The two pages of the closed run's history, as `history` or as `raw_history`. The raw
/// form's first page holds three PROTO3 blobs; its second, one JSON blob.
fn twoPages(arena: Allocator, raw: bool) ![2]Answer {
    const events = try closedRunEvents(arena);
    if (!raw) return .{
        .{ .rpc = history_rpc, .proto = try historyPage(arena, events[0..3], "page-2") },
        .{ .rpc = history_rpc, .proto = try historyPage(arena, events[3..], "") },
    };
    return .{
        .{ .rpc = history_rpc, .proto = try rawPage(arena, &.{ .{ .events = events[0..1] }, .{ .events = events[1..2] }, .{ .events = events[2..3] } }, "page-2") },
        .{ .rpc = history_rpc, .proto = try rawPage(arena, &.{.{ .encoding = .ENCODING_TYPE_JSON, .events = events[3..] }}, "") },
    };
}

fn expectSameEvents(arena: Allocator, expected: []const history_v1.HistoryEvent, actual: []const history_v1.HistoryEvent) !void {
    try testing.expectEqual(expected.len, actual.len);
    for (expected, actual) |e, a| try testing.expectEqualSlices(u8, try encodeMessage(arena, e), try encodeMessage(arena, a));
}

/// Fetches the closed run's history from `answers` with `fetchHistory` and with the iterator.
fn fetchBothWays(arena: Allocator, answers: []const Answer) !struct { fetched: []const history_v1.HistoryEvent, iterated: []const history_v1.HistoryEvent } {
    var c = try initClient();
    defer c.close();
    // Each path reads every answer once.
    const doubled = try std.mem.concat(arena, Answer, &.{ answers, answers });
    var server: Server = .{ .answers = doubled };
    try connectToServer(&c, &server);

    const fetched = try c.fetchHistory(arena, "wf-raw", "");
    try testing.expectEqual(answers.len, server.callCount());

    var it = try c.historyIterator("wf-raw", "", .{});
    defer it.deinit();
    var iterated: std.ArrayList(history_v1.HistoryEvent) = .empty;
    while (try it.next(arena)) |event| try iterated.append(arena, event);
    try testing.expectEqual(doubled.len, server.callCount());
    return .{ .fetched = fetched.events.items, .iterated = iterated.items };
}

test "fetchHistory and the history iterator read raw history pages of several PROTO3 blobs and a JSON blob as the same events as history" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);

    const plain = try fetchBothWays(arena, &try twoPages(arena, false));
    try expectSameEvents(arena, events, plain.fetched);
    try expectSameEvents(arena, events, plain.iterated);

    const raw = try fetchBothWays(arena, &try twoPages(arena, true));
    try expectSameEvents(arena, events, raw.fetched);
    try expectSameEvents(arena, events, raw.iterated);
}

test "the history iterator with the close-event filter keeps only the last event of raw history" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);
    const answers = [_]Answer{.{ .rpc = history_rpc, .proto = try rawPage(arena, &.{ .{ .events = events[0..2] }, .{ .events = events[2..] } }, "") }};
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);

    var it = try c.historyIterator("wf-raw", "", .{ .filter = .close_event });
    defer it.deinit();
    const last = (try it.next(arena)).?;
    try expectSameEvents(arena, events[4..], &.{last});
    try testing.expect((try it.next(arena)) == null);
}

test "WorkflowRun.get returns the same result from raw history as from history" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);
    // The server sends only the close event for the close-event filter `get` asks with; the
    // raw form here sends the whole history in two blobs, and only the last event counts.
    const pages = [_][]const u8{
        try historyPage(arena, events[4..], ""),
        try rawPage(arena, &.{.{ .events = events[4..] }}, ""),
        try rawPage(arena, &.{ .{ .events = events[0..3] }, .{ .events = events[3..] } }, ""),
        try rawPage(arena, &.{.{ .encoding = .ENCODING_TYPE_JSON, .events = events }}, ""),
    };
    for (pages) |page| {
        var c = try initClient();
        defer c.close();
        const answers = [_]Answer{.{ .rpc = history_rpc, .proto = page }};
        var server: Server = .{ .answers = &answers };
        try connectToServer(&c, &server);
        var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
        defer run.deinit();
        try testing.expectEqualStrings("done", try run.get(arena));
        try testing.expectEqual(@as(usize, 1), server.callCount());
    }
}

test "raw history the client can't read is error.InvalidResponse from fetchHistory, the iterator and WorkflowRun.get" {
    testing.log_level = .err; // Each failure is logged as a warning.
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);
    var bad_proto: wfs.GetWorkflowExecutionHistoryResponse = .{};
    try bad_proto.raw_history.append(arena, .{ .encoding_type = .ENCODING_TYPE_PROTO3, .data = "\xff\xff\xff" });
    var bad_json: wfs.GetWorkflowExecutionHistoryResponse = .{};
    try bad_json.raw_history.append(arena, .{ .encoding_type = .ENCODING_TYPE_JSON, .data = "{not json" });
    const pages = [_][]const u8{
        // A blob of an encoding the client doesn't know, after a good one.
        try rawPage(arena, &.{ .{ .events = events[0..1] }, .{ .encoding = .ENCODING_TYPE_UNSPECIFIED, .events = events[1..] } }, ""),
        try rawPage(arena, &.{.{ .encoding = @fromBackingInt(7), .events = events }}, ""),
        // A blob that holds no events.
        try rawPage(arena, &.{ .{ .events = events }, .{ .events = &.{} } }, ""),
        try encodeMessage(arena, bad_proto),
        try encodeMessage(arena, bad_json),
    };
    for (pages) |page| {
        var c = try initClient();
        defer c.close();
        const answers: [3]Answer = @splat(.{ .rpc = history_rpc, .proto = page });
        var server: Server = .{ .answers = &answers };
        try connectToServer(&c, &server);

        try testing.expectError(error.InvalidResponse, c.fetchHistory(arena, "wf-raw", ""));
        var it = try c.historyIterator("wf-raw", "", .{});
        defer it.deinit();
        try testing.expectError(error.InvalidResponse, it.next(arena));
        var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
        defer run.deinit();
        try testing.expectError(error.InvalidResponse, run.get(arena));
        try testing.expectEqual(@as(usize, 3), server.callCount());
    }
}

test "WorkflowRun.get asks again after a page with no events and no token while the run is open, and waits on one with a token" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);
    {
        // The time-skipping server ends a long poll with such a page, the run still open.
        var c = try initClient();
        defer c.close();
        const answers = [_]Answer{
            .{ .rpc = history_rpc, .proto = try encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{}) },
            .{ .rpc = describe_rpc, .proto = try describePage(arena, .WORKFLOW_EXECUTION_STATUS_RUNNING) },
            .{ .rpc = history_rpc, .proto = try historyPage(arena, &.{}, "") },
            .{ .rpc = describe_rpc, .proto = try describePage(arena, .WORKFLOW_EXECUTION_STATUS_RUNNING) },
            .{ .rpc = history_rpc, .proto = try rawPage(arena, &.{.{ .events = events[4..] }}, "") },
        };
        var server: Server = .{ .answers = &answers };
        try connectToServer(&c, &server);
        var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
        defer run.deinit();
        try testing.expectEqualStrings("done", try run.get(arena));
        try testing.expectEqual(@as(usize, 5), server.callCount());
    }

    // A long poll that ended before the run closed: an empty page with a token.
    var c = try initClient();
    defer c.close();
    const answers = [_]Answer{
        .{ .rpc = history_rpc, .proto = try encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{ .next_page_token = "poll-again" }) },
        .{ .rpc = history_rpc, .proto = try rawPage(arena, &.{.{ .events = events[4..] }}, "") },
    };
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);
    var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
    defer run.deinit();
    try testing.expectEqualStrings("done", try run.get(arena));
    try testing.expectEqual(@as(usize, 2), server.callCount());
}

/// A codec whose decode fails with `error.CodecFailed` on a payload of encoding
/// `binary/poison` and passes every other payload through, as do its encode.
const PoisonCodec = struct {
    const vtable: converter.PayloadCodec.VTable = .{ .encode = pass, .decode = decode };

    fn codec() converter.PayloadCodec {
        return .{ .ptr = @ptrCast(@constCast(&vtable)), .vtable = &vtable };
    }

    fn pass(_: *anyopaque, _: Allocator, _: std.Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return @constCast(payloads);
    }

    fn decode(_: *anyopaque, _: Allocator, _: std.Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        for (payloads) |p| if (std.mem.eql(u8, converter.encodingOf(p) orelse "", "binary/poison")) return error.CodecFailed;
        return @constCast(payloads);
    }
};

test "WorkflowRun.get keeps waiting on an open run whose description holds a payload the codecs can't decode, which describeWorkflow still fails on" {
    testing.log_level = .err; // describeWorkflow's codec failure is logged as a warning.
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);

    var poisoned: common.Payload = .{ .data = "written by another codec" };
    try poisoned.metadata.append(arena, .{ .key = "encoding", .value = "binary/poison" });
    var memo: common.Memo = .{};
    try memo.fields.append(arena, .{ .key = "note", .value = poisoned });
    const describe = try encodeMessage(arena, wfs.DescribeWorkflowExecutionResponse{ .workflow_execution_info = .{
        .execution = .{ .workflow_id = "wf-raw", .run_id = "run-1" },
        .status = .WORKFLOW_EXECUTION_STATUS_RUNNING,
        .memo = memo,
    } });

    const codecs = [_]converter.PayloadCodec{PoisonCodec.codec()};
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .codecs = &codecs });
    defer c.close();
    const answers = [_]Answer{
        .{ .rpc = history_rpc, .proto = try encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{}) },
        .{ .rpc = describe_rpc, .proto = describe },
        .{ .rpc = history_rpc, .proto = try historyPage(arena, events[4..], "") },
        .{ .rpc = describe_rpc, .proto = describe },
    };
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);
    var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
    defer run.deinit();
    try testing.expectEqualStrings("done", try run.get(arena));
    try testing.expectEqual(@as(usize, 3), server.callCount());

    // The public describe still decodes the response through the codecs.
    try testing.expectError(error.CodecFailed, c.describeWorkflow(arena, "wf-raw", "run-1"));
    try testing.expectEqual(@as(usize, 4), server.callCount());
}

test "WorkflowRun.get returns error.InvalidResponse when a closed run's pages keep coming back without a close event" {
    testing.log_level = .err; // The failure is logged as a warning.
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const pair = [_]Answer{
        .{ .rpc = history_rpc, .proto = try encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{}) },
        .{ .rpc = describe_rpc, .proto = try describePage(arena, .WORKFLOW_EXECUTION_STATUS_COMPLETED) },
    };
    // A fourth pair the bounded loop never asks for.
    const answers = try std.mem.concat(arena, Answer, &.{ &pair, &pair, &pair, &pair });
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = answers };
    try connectToServer(&c, &server);
    var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
    defer run.deinit();
    try testing.expectError(error.InvalidResponse, run.get(arena));
    try testing.expectEqual(@as(usize, 6), server.callCount());
}

test "WorkflowRun.get returns error.NotFound for a run that is gone after a page with no events and no token" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const answers = [_]Answer{
        .{ .rpc = history_rpc, .proto = try encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{}) },
        .{ .rpc = describe_rpc, .proto = "", .status_code = 5, .message = "workflow not found" },
        .{ .rpc = history_rpc, .proto = try encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{}) },
    };
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);
    var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
    defer run.deinit();
    try testing.expectError(error.NotFound, run.get(arena));
    try testing.expectEqual(@as(usize, 2), server.callCount());
}

test "WorkflowRun.get finds the close event of a run that closed between an empty page and its description" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);
    const answers = [_]Answer{
        .{ .rpc = history_rpc, .proto = try encodeMessage(arena, wfs.GetWorkflowExecutionHistoryResponse{}) },
        .{ .rpc = describe_rpc, .proto = try describePage(arena, .WORKFLOW_EXECUTION_STATUS_COMPLETED) },
        .{ .rpc = history_rpc, .proto = try historyPage(arena, events[4..], "") },
    };
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);
    var run = try c.getWorkflow([]const u8, "wf-raw", "run-1");
    defer run.deinit();
    try testing.expectEqualStrings("done", try run.get(arena));
    try testing.expectEqual(answers.len, server.callCount());
}

test "callService returns GetWorkflowExecutionHistory's raw history as the server sent it" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try closedRunEvents(arena);
    const answers = [_]Answer{.{ .rpc = history_rpc, .proto = try rawPage(arena, &.{ .{ .events = events[0..2] }, .{ .events = events[2..] } }, "") }};
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);
    const response = try c.callService(.workflow, history_rpc, arena, .{ .namespace = "default", .execution = .{ .workflow_id = "wf-raw" } }, null);
    try testing.expect(response.history == null);
    try testing.expectEqual(@as(usize, 2), response.raw_history.items.len);
}

// ---------------------------------------------------------------- schedules

test "a schedule description's id stays valid after its handle is freed" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const action = try schedule.startWorkflowByName(arena, "Report", .{}, .{ .id = "report", .task_queue = "reports" });
    const response: wfs.DescribeScheduleResponse = .{
        .schedule = try (schedule.Schedule{ .action = action, .spec = .{} }).toProto(arena, null),
        .conflict_token = "token-1",
    };
    const answers = [_]Answer{.{ .rpc = "DescribeSchedule", .proto = try encodeMessage(arena, response) }};
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);

    var handle = try c.getScheduleHandle("nightly-report");
    const description = handle.describe(arena) catch |err| {
        handle.deinit();
        return err;
    };
    handle.deinit();
    // The description and every slice in it live in `arena`, not in the handle.
    try testing.expectEqualStrings("nightly-report", description.id);
    try testing.expectEqualStrings("token-1", description.raw.conflict_token);
    try testing.expectEqual(@as(usize, 1), server.callCount());
}

/// Records, for each payload its codec methods get, the direction and the context's
/// namespace, workflow ID and type. Used from the test's thread.
const ScheduleContextCodec = struct {
    arena: Allocator,
    calls: std.ArrayList([]const u8) = .empty,

    fn codec(r: *ScheduleContextCodec) converter.PayloadCodec {
        return .{ .ptr = r, .vtable = &.{ .encodeWithContext = encode, .decodeWithContext = decode } };
    }

    fn encode(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        try record(ptr, "encode", context, payloads.len);
        return arena.dupe(converter.Payload, payloads);
    }

    fn decode(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        try record(ptr, "decode", context, payloads.len);
        return arena.dupe(converter.Payload, payloads);
    }

    fn record(ptr: *anyopaque, what: []const u8, context: *const converter.Context, n: usize) error{OutOfMemory}!void {
        const r: *ScheduleContextCodec = @ptrCast(@alignCast(ptr));
        for (0..n) |_| try r.calls.append(r.arena, try r.arena.print("{s} {s}/{s}/{s}", .{ what, context.namespace, context.workflow_id, context.workflow_type }));
    }

    /// Checks that every recorded call is `want`, and that there were `count` of them; clears the record.
    fn expectAll(r: *ScheduleContextCodec, count: usize, want: []const u8) !void {
        for (r.calls.items) |got| try testing.expectEqualStrings(want, got);
        try testing.expectEqual(count, r.calls.items.len);
        r.calls.clearRetainingCapacity();
    }
};

test "schedule calls code the action's arguments with the action's workflow ID and type, and the schedule's memo with the namespace alone, both ways" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var recorder: ScheduleContextCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{recorder.codec()};

    const action = try schedule.startWorkflowByName(a, "Report", .{@as([]const u8, "daily")}, .{ .id = "report", .task_queue = "reports" });
    const memo = try converter.toFields(a, .{ .owner = @as([]const u8, "ops") });
    var described: wfs.DescribeScheduleResponse = .{
        .schedule = try (schedule.Schedule{ .action = action, .spec = .{} }).toProto(a, null),
        .conflict_token = "token-1",
    };
    var memo_proto: common.Memo = .{};
    for (memo) |f| try memo_proto.fields.append(a, .{ .key = f.name, .value = f.value });
    described.memo = memo_proto;
    var list: wfs.ListSchedulesResponse = .{};
    try list.schedules.append(a, .{ .schedule_id = "nightly", .memo = memo_proto, .info = .{ .workflow_type = .{ .name = "Report" } } });
    const described_bytes = try encodeMessage(a, described);
    const answers = [_]Answer{
        .{ .rpc = "CreateSchedule", .proto = try encodeMessage(a, wfs.CreateScheduleResponse{}) },
        .{ .rpc = "DescribeSchedule", .proto = described_bytes },
        .{ .rpc = "DescribeSchedule", .proto = described_bytes },
        .{ .rpc = "UpdateSchedule", .proto = try encodeMessage(a, wfs.UpdateScheduleResponse{}) },
        .{ .rpc = "ListSchedules", .proto = try encodeMessage(a, list) },
    };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .namespace = "ns", .codecs = &codecs });
    defer c.close();
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);

    // Create: the memo, then the argument.
    var handle = try c.createSchedule("nightly", .{ .schedule = .{ .action = action, .spec = .{} }, .memo = memo });
    defer handle.deinit();
    try testing.expectEqualStrings("encode ns//", recorder.calls.items[0]);
    try testing.expectEqualStrings("encode ns/report/Report", recorder.calls.items[1]);
    try testing.expectEqual(@as(usize, 2), recorder.calls.items.len);
    recorder.calls.clearRetainingCapacity();

    // Describe: each decoded with the context it was written with.
    const d = try handle.describe(a);
    try testing.expectEqualStrings("ops", (try d.memoValue([]const u8, a, "owner")).?);
    try testing.expectEqualStrings("decode ns//", recorder.calls.items[0]);
    try testing.expectEqualStrings("decode ns/report/Report", recorder.calls.items[1]);
    try testing.expectEqual(@as(usize, 2), recorder.calls.items.len);
    recorder.calls.clearRetainingCapacity();

    // Update: the described schedule is decoded with its action's identity, the sent one
    // encoded with the changed action's. The update doesn't send the memo.
    try handle.update({}, struct {
        fn f(_: void, arena: Allocator, desc: *schedule.Description) !?schedule.Update {
            var s = desc.schedule;
            s.action = try schedule.startWorkflowByName(arena, "Summary", .{@as([]const u8, "weekly")}, .{ .id = "summary", .task_queue = "reports" });
            return .{ .schedule = s };
        }
    }.f);
    try testing.expectEqualStrings("decode ns//", recorder.calls.items[0]);
    try testing.expectEqualStrings("decode ns/report/Report", recorder.calls.items[1]);
    try testing.expectEqualStrings("encode ns/summary/Summary", recorder.calls.items[2]);
    try testing.expectEqual(@as(usize, 3), recorder.calls.items.len);
    recorder.calls.clearRetainingCapacity();

    // List: an entry's memo, as described.
    var it = try c.listSchedules(.{});
    defer it.deinit();
    const entry = (try it.next(a)).?;
    try testing.expectEqualStrings("Report", entry.workflow_type);
    try recorder.expectAll(1, "decode ns//");
}

/// A codec that keys what it encodes on the context's workflow type, as one that picks an
/// encryption key by workflow type would: decoding with another type fails.
const TypeKeyedCodec = struct {
    const encoding = "test/type-keyed";

    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encodeWithContext = encode, .decodeWithContext = decode } };
    }

    fn encode(_: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *o| {
            var serialized: std.Io.Writer.Allocating = .init(arena);
            serialized.writer.writeAll(context.workflow_type) catch return error.OutOfMemory;
            serialized.writer.writeByte(0) catch return error.OutOfMemory;
            p.encode(&serialized.writer, arena) catch return error.OutOfMemory;
            o.* = try converter.payloadWithEncoding(arena, encoding, serialized.written());
        }
        return out;
    }

    fn decode(_: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.dupe(converter.Payload, payloads);
        for (out) |*p| {
            if (!std.mem.eql(u8, converter.encodingOf(p.*) orelse "", encoding)) continue;
            const nul = std.mem.findScalar(u8, p.data, 0) orelse return error.CodecFailed;
            if (!std.mem.eql(u8, p.data[0..nul], context.workflow_type)) return error.CodecFailed;
            var reader: std.Io.Reader = .fixed(p.data[nul + 1 ..]);
            p.* = converter.Payload.decode(&reader, arena) catch return error.CodecFailed;
        }
        return out;
    }
};

test "a schedule whose update changes its action's workflow type can still be described with a codec keyed on the workflow type" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const codecs = [_]converter.PayloadCodec{TypeKeyedCodec.codec()};

    // The server below keeps the schedule as the requests send it: the memo as created,
    // unless an update sends another.
    var answers = [_]Answer{
        .{ .rpc = "CreateSchedule", .proto = try encodeMessage(a, wfs.CreateScheduleResponse{}) },
        .{ .rpc = "DescribeSchedule", .proto = "" },
        .{ .rpc = "UpdateSchedule", .proto = try encodeMessage(a, wfs.UpdateScheduleResponse{}) },
        .{ .rpc = "DescribeSchedule", .proto = "" },
    };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .namespace = "ns", .codecs = &codecs });
    defer c.close();
    var server: Server = .{ .answers = &answers, .record = a };
    try connectToServer(&c, &server);

    var handle = try c.createSchedule("nightly", .{
        .schedule = .{
            .action = try schedule.startWorkflowByName(a, "Report", .{@as([]const u8, "daily")}, .{ .id = "report", .task_queue = "reports" }),
            .spec = .{},
        },
        .memo = try converter.toFields(a, .{ .owner = @as([]const u8, "ops") }),
    });
    defer handle.deinit();
    var created_reader: std.Io.Reader = .fixed(server.request(0).?);
    const created = try wfs.CreateScheduleRequest.decode(&created_reader, a);
    server.mutex.lockUncancelable(testing.io);
    answers[1].proto = try encodeMessage(a, wfs.DescribeScheduleResponse{ .schedule = created.schedule, .memo = created.memo, .conflict_token = "token-1" });
    server.mutex.unlock(testing.io);

    try handle.update({}, struct {
        fn f(_: void, arena: Allocator, desc: *schedule.Description) !?schedule.Update {
            var s = desc.schedule;
            s.action = try schedule.startWorkflowByName(arena, "ReportV2", .{@as([]const u8, "daily")}, .{ .id = "report", .task_queue = "reports" });
            return .{ .schedule = s };
        }
    }.f);
    var updated_reader: std.Io.Reader = .fixed(server.request(2).?);
    const updated = try wfs.UpdateScheduleRequest.decode(&updated_reader, a);
    server.mutex.lockUncancelable(testing.io);
    answers[3].proto = try encodeMessage(a, wfs.DescribeScheduleResponse{ .schedule = updated.schedule, .memo = updated.memo orelse created.memo, .conflict_token = "token-2" });
    server.mutex.unlock(testing.io);

    const d = try handle.describe(a);
    try testing.expectEqualStrings("ReportV2", d.schedule.action.start_workflow.workflow_type);
    try testing.expectEqualStrings("ops", (try d.memoValue([]const u8, a, "owner")).?);
}

test "a schedule update re-encodes a stored encoded header field with the new action's identity, and sends it back as stored when the identity stays" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const codecs = [_]converter.PayloadCodec{TypeKeyedCodec.codec()};

    // As stored: "secret" encoded under the workflow type Report, "plain" as written.
    const secret = try converter.toPayload(a, @as([]const u8, "s3cr3t"));
    const encoded = (try TypeKeyedCodec.encode(undefined, a, testing.io, &.{ .workflow_type = "Report" }, &.{secret}))[0];
    var stored = try (schedule.Schedule{ .action = try schedule.startWorkflowByName(a, "Report", .{}, .{ .id = "report", .task_queue = "reports" }), .spec = .{} }).toProto(a, null);
    var header: common.Header = .{};
    try header.fields.append(a, .{ .key = "plain", .value = try converter.toPayload(a, @as([]const u8, "open")) });
    try header.fields.append(a, .{ .key = "secret", .value = encoded });
    stored.action.?.start_workflow.?.header = header;
    const described = try encodeMessage(a, wfs.DescribeScheduleResponse{ .schedule = stored, .conflict_token = "token-1" });
    const update_answer: Answer = .{ .rpc = "UpdateSchedule", .proto = try encodeMessage(a, wfs.UpdateScheduleResponse{}) };
    const answers = [_]Answer{ .{ .rpc = "DescribeSchedule", .proto = described }, update_answer, .{ .rpc = "DescribeSchedule", .proto = described }, update_answer };
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .namespace = "ns", .codecs = &codecs });
    defer c.close();
    var server: Server = .{ .answers = &answers, .record = a };
    try connectToServer(&c, &server);
    var handle = try c.getScheduleHandle("nightly");
    defer handle.deinit();

    const Change = struct {
        fn retype(_: void, arena: Allocator, desc: *schedule.Description) !?schedule.Update {
            var s = desc.schedule;
            var sw = s.action.start_workflow;
            sw.workflow_type = "ReportV2";
            s.action = .{ .start_workflow = sw };
            _ = arena;
            return .{ .schedule = s };
        }
        fn pause(_: void, _: Allocator, desc: *schedule.Description) !?schedule.Update {
            var s = desc.schedule;
            s.state.paused = true;
            return .{ .schedule = s };
        }
        fn sentHeader(arena: Allocator, bytes: []const u8) !common.Header {
            var reader: std.Io.Reader = .fixed(bytes);
            const req = try wfs.UpdateScheduleRequest.decode(&reader, arena);
            return req.schedule.?.action.?.start_workflow.?.header.?;
        }
        fn field(h: common.Header, key: []const u8) !converter.Payload {
            for (h.fields.items) |e| if (std.mem.eql(u8, e.key, key)) return e.value.?;
            return error.TestUnexpectedResult;
        }
    };

    // Another workflow type: "secret" is encoded again under it; "plain" stays as written.
    try handle.update({}, Change.retype);
    const retyped = try Change.sentHeader(a, server.request(1).?);
    try testing.expectEqual(@as(usize, 2), retyped.fields.items.len);
    try testing.expectEqualStrings("\"open\"", (try Change.field(retyped, "plain")).data);
    const again = (try TypeKeyedCodec.decode(undefined, a, testing.io, &.{ .workflow_type = "ReportV2" }, &.{try Change.field(retyped, "secret")}))[0];
    try testing.expectEqualStrings("\"s3cr3t\"", again.data);

    // The same identity: "secret" goes back exactly as stored.
    try handle.update({}, Change.pause);
    const kept = try Change.sentHeader(a, server.request(3).?);
    try testing.expectEqualStrings(encoded.data, (try Change.field(kept, "secret")).data);
}

// ---------------------------------------------------------------- reconnect

test "reconnect of a connected client gives up within rpc_timeout and keeps its connection" {
    // The failed reconnect is logged as a warning.
    testing.log_level = .err;
    // A listener that never accepts: the core's TLS handshake waits for a server hello that
    // never comes.
    const any: std.Io.net.IpAddress = try .parseIp4("127.0.0.1", 0);
    var silent = try any.listen(testing.io, .{});
    var buf: [32]u8 = undefined;
    const host_port = try std.mem.print(&buf, "127.0.0.1:{d}", .{silent.socket.address.getPort()});
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .rpc_timeout = .fromMilliseconds(100) });
    defer c.close();
    // Before `close`, on an early return. Otherwise the test closes it itself below.
    var listening = true;
    defer if (listening) silent.deinit(testing.io);
    var server: Server = .{ .answers = &.{} };
    try connectToServer(&c, &server);
    const before = c.shared.connection.?.ptr;

    const start = std.Io.Clock.awake.now(testing.io);
    try testing.expectError(error.ConnectFailed, c.reconnect(.{ .host_port = host_port, .tls = .{} }));
    try testing.expect(start.durationTo(std.Io.Clock.awake.now(testing.io)).nanoseconds < 10 * std.time.ns_per_s);
    try testing.expectEqual(before, c.shared.connection.?.ptr);
    try testing.expectEqual(@as(usize, 1), c.shared.abandoned_reconnects.items.len);
    try testing.expectEqual(@as(u32, 0), c.shared.reconnecting);

    // Closing the listener resets the connection the abandoned attempt made, which then
    // ends. The test waits for that end, so `close` frees the runtime and joins its threads
    // instead of leaving them to the core, as it does for an attempt still in flight.
    listening = false;
    silent.deinit(testing.io);
    const deadline: std.Io.Clock.Timestamp = .fromNow(testing.io, .{ .raw = .fromSeconds(30), .clock = .awake });
    try c.shared.abandoned_reconnects.items[0].wait(deadline, null);
}

// ---------------------------------------------------------------- reset and execution options

const reset_rpc = "ResetWorkflowExecution";
const options_rpc = "UpdateWorkflowExecutionOptions";

fn decodeRequest(comptime Request: type, arena: Allocator, bytes: []const u8) !Request {
    var reader: std.Io.Reader = .fixed(bytes);
    return Request.decode(&reader, arena);
}

fn resetResponse(arena: Allocator) ![]const u8 {
    return encodeMessage(arena, wfs.ResetWorkflowExecutionResponse{ .run_id = "run-new" });
}

/// A server whose answers are `answers`, recording each request into its own arena, and a
/// client connected to it. Free with `deinit`.
const Recorded = struct {
    client: Client,
    server: Server,
    record_arena: std.heap.ArenaAllocator,

    fn start(r: *Recorded, answers: []const Answer) !void {
        r.record_arena = .init(testing.allocator);
        errdefer r.record_arena.deinit();
        r.client = try initClient();
        errdefer r.client.close();
        r.server = .{ .answers = answers, .record = r.record_arena.allocator() };
        try connectToServer(&r.client, &r.server);
    }

    /// `start` with a client that runs `codecs`.
    fn startWithCodecs(r: *Recorded, answers: []const Answer, codecs: []const converter.PayloadCodec) !void {
        r.record_arena = .init(testing.allocator);
        errdefer r.record_arena.deinit();
        r.client = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .codecs = codecs });
        errdefer r.client.close();
        r.server = .{ .answers = answers, .record = r.record_arena.allocator() };
        try connectToServer(&r.client, &r.server);
    }

    fn deinit(r: *Recorded) void {
        r.client.close();
        // The arena's state is the server's, written under its mutex.
        r.server.mutex.lockUncancelable(testing.io);
        defer r.server.mutex.unlock(testing.io);
        r.record_arena.deinit();
    }

    fn request(r: *Recorded, comptime Request: type, arena: Allocator, index: usize) !Request {
        const recorded = r.server.request(index) orelse return error.TestUnexpectedResult;
        return decodeRequest(Request, arena, recorded);
    }
};

fn expectPaths(expected: []const []const u8, mask: ?proto.google.protobuf.FieldMask) !void {
    const paths = (mask orelse return error.TestExpectedMask).paths.items;
    try testing.expectEqual(expected.len, paths.len);
    for (expected, paths) |e, p| try testing.expectEqualStrings(e, p);
}

test "resetWorkflow sends each post-reset operation, in order, as an options update with its mask" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const answers = [_]Answer{.{ .rpc = reset_rpc, .proto = try resetResponse(arena) }};
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    const new_run = try r.client.resetWorkflow(arena, "wf-reset", "run-1", .{
        .workflow_task_finish_event_id = 4,
        .post_reset_operations = &.{
            .{ .update_execution_options = .{ .versioning_override = .{ .set = .{ .pinned = .{ .deployment_name = "shop", .build_id = "b2" } } } } },
            .{ .update_execution_options = .{ .priority = .{ .priority_key = 2, .fairness_key = "tenant-a", .fairness_weight = 1.5 }, .versioning_override = .remove } },
        },
    });
    try testing.expectEqualStrings("run-new", new_run);
    const request = try r.request(wfs.ResetWorkflowExecutionRequest, arena, 0);
    try testing.expectEqualStrings("run-1", request.workflow_execution.?.run_id);
    try testing.expectEqual(4, request.workflow_task_finish_event_id);
    const operations = request.post_reset_operations.items;
    try testing.expectEqual(2, operations.len);

    const first = operations[0].variant.?.update_workflow_options;
    try expectPaths(&.{"versioning_override"}, first.update_mask);
    const pinned = first.workflow_execution_options.?.versioning_override.?.override.?.pinned;
    try testing.expectEqualStrings("shop", pinned.version.?.deployment_name);
    try testing.expectEqualStrings("b2", pinned.version.?.build_id);
    try testing.expect(first.workflow_execution_options.?.priority == null);

    const second = operations[1].variant.?.update_workflow_options;
    try expectPaths(&.{ "versioning_override", "priority" }, second.update_mask);
    const options = second.workflow_execution_options.?;
    try testing.expect(options.versioning_override == null);
    try testing.expectEqual(2, options.priority.?.priority_key);
    try testing.expectEqualStrings("tenant-a", options.priority.?.fairness_key);
    try testing.expectEqual(1.5, options.priority.?.fairness_weight);
}

test "updateWorkflowExecutionOptions sends a priority with its mask path and returns the run's priority" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const answers = [_]Answer{
        .{ .rpc = options_rpc, .proto = try encodeMessage(arena, wfs.UpdateWorkflowExecutionOptionsResponse{ .workflow_execution_options = .{ .priority = .{ .priority_key = 3, .fairness_key = "tenant-b" } } }) },
        // Every field at its default reads back as no priority.
        .{ .rpc = options_rpc, .proto = try encodeMessage(arena, wfs.UpdateWorkflowExecutionOptionsResponse{ .workflow_execution_options = .{ .priority = .{}, .versioning_override = .{ .override = .{ .auto_upgrade = true } } } }) },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    const set = try r.client.updateWorkflowExecutionOptions(arena, "wf-options", "", .{ .priority = .{ .priority_key = 3, .fairness_key = "tenant-b" } });
    try testing.expectEqual(3, set.priority.?.priority_key);
    try testing.expectEqualStrings("tenant-b", set.priority.?.fairness_key);
    try testing.expect(set.versioning_override == null);
    const first = try r.request(wfs.UpdateWorkflowExecutionOptionsRequest, arena, 0);
    try expectPaths(&.{"priority"}, first.update_mask);
    try testing.expectEqual(3, first.workflow_execution_options.?.priority.?.priority_key);
    try testing.expectEqualStrings("tenant-b", first.workflow_execution_options.?.priority.?.fairness_key);

    const both = try r.client.updateWorkflowExecutionOptions(arena, "wf-options", "", .{ .versioning_override = .{ .set = .auto_upgrade }, .priority = .{} });
    try testing.expect(both.priority == null);
    try testing.expect(both.versioning_override.? == .auto_upgrade);
    const second = try r.request(wfs.UpdateWorkflowExecutionOptionsRequest, arena, 1);
    try expectPaths(&.{ "versioning_override", "priority" }, second.update_mask);
    try testing.expect(second.workflow_execution_options.?.versioning_override.?.override.? == .auto_upgrade);
    // `.{}` is sent as a priority of default fields, which puts the server's back.
    try testing.expectEqual(0, second.workflow_execution_options.?.priority.?.priority_key);
    try testing.expectEqual(2, r.server.callCount());
}

test "a one-time versioning override is sent on starts, signal-with-starts and options updates, and reported back" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const v1: proto.temporal.api.deployment.v1.WorkerDeploymentVersion = .{ .deployment_name = "rollout", .build_id = "v1" };
    const answers = [_]Answer{
        .{ .rpc = "StartWorkflowExecution", .proto = try encodeMessage(arena, wfs.StartWorkflowExecutionResponse{ .run_id = "run-1" }) },
        .{ .rpc = "SignalWithStartWorkflowExecution", .proto = try encodeMessage(arena, wfs.SignalWithStartWorkflowExecutionResponse{ .run_id = "run-2" }) },
        .{ .rpc = options_rpc, .proto = try encodeMessage(arena, wfs.UpdateWorkflowExecutionOptionsResponse{ .workflow_execution_options = .{ .versioning_override = .{ .override = .{ .one_time = .{ .target_deployment_version = v1 } } } } }) },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();
    const once: deployment.VersioningOverride = .{ .one_time = .{ .deployment_name = "rollout", .build_id = "v1" } };

    var run = try r.client.executeWorkflowByName(void, "WhoRuns", .{ .id = "wf-once", .task_queue = "q", .versioning_override = once }, .{});
    run.deinit();
    var signaled = try r.client.signalWithStartWorkflowByName(void, "WhoRuns", .{ .id = "wf-once-2", .task_queue = "q", .versioning_override = once }, .{}, "go", .{});
    signaled.deinit();
    const reported = try r.client.updateWorkflowExecutionOptions(arena, "wf-once", "", .{ .versioning_override = .{ .set = once } });
    try testing.expectEqualDeep(@as(?deployment.VersioningOverride, once), reported.versioning_override);

    const start = try r.request(wfs.StartWorkflowExecutionRequest, arena, 0);
    const signal_start = try r.request(wfs.SignalWithStartWorkflowExecutionRequest, arena, 1);
    const update = try r.request(wfs.UpdateWorkflowExecutionOptionsRequest, arena, 2);
    try expectPaths(&.{"versioning_override"}, update.update_mask);
    for ([_]?proto.temporal.api.workflow.v1.VersioningOverride{ start.versioning_override, signal_start.versioning_override, update.workflow_execution_options.?.versioning_override }) |sent| {
        const o = sent orelse return error.TestExpectedOverride;
        // Only the oneof is set, never the deprecated fields.
        try testing.expectEqual(enums.VersioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED, o.behavior);
        try testing.expectEqualStrings("", o.pinned_version);
        const target = o.override.?.one_time.target_deployment_version.?;
        try testing.expectEqualStrings("rollout", target.deployment_name);
        try testing.expectEqualStrings("v1", target.build_id);
    }
    try testing.expectEqual(3, r.server.callCount());
}

test "reset and execution options that name no reset point, two, an empty build ID, or no change are error.InvalidOptions before any call" {
    testing.log_level = .err; // Each refusal is logged as a warning.
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var r: Recorded = undefined;
    try r.start(&.{});
    defer r.deinit();
    const c = &r.client;
    const cases = [_]client_mod.ResetOptions{
        .{},
        .{ .workflow_task_finish_event_id = -3 },
        .{ .workflow_task_finish_event_id = 4, .target = .first_workflow_task },
        .{ .workflow_task_finish_event_id = -1, .target = .last_workflow_task },
        .{ .target = .{ .build_id = "" } },
        .{ .workflow_task_finish_event_id = 4, .post_reset_operations = &.{.{ .update_execution_options = .{} }} },
        .{ .target = .first_workflow_task, .post_reset_operations = &.{
            .{ .update_execution_options = .{ .priority = .{ .priority_key = 1 } } },
            .{ .update_execution_options = .{} },
        } },
    };
    for (cases) |options| try testing.expectError(error.InvalidOptions, c.resetWorkflow(arena, "wf-reset", "", options));
    try testing.expectError(error.InvalidOptions, c.updateWorkflowExecutionOptions(arena, "wf-options", "", .{}));
    try testing.expectEqual(0, r.server.callCount());
}

test "a client error whose workflow ID holds a newline and escape sequences is logged as one line" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .logger = recorder.sink() });
    defer c.close();
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const workflow_id = "wf-1\n2026-11-29 error(temporal): forged \"line\"\x1b[2K\r";
    try testing.expectError(error.InvalidOptions, c.resetWorkflow(arena, workflow_id, "", .{}));

    const records = try recorder.records(arena);
    try testing.expectEqual(1, records.len);
    const rec = records[0];
    try testing.expectEqual(std.log.Level.warn, rec.level);
    for (rec.message) |b| try testing.expect(b >= 0x20 and b != 0x7f);
    for (rec.fields) |f| for (f.value) |b| try testing.expect(b >= 0x20 and b != 0x7f);
    try testing.expect(std.mem.startsWith(u8, rec.message, "resetting workflow wf-1\\n2026-11-29 error(temporal): forged \\\"line\\\"\\x1b[2K\\r: ResetOptions.workflow_task_finish_event_id is 0;"));
}

fn describeWithPoints(arena: Allocator, points: []const proto.temporal.api.workflow.v1.ResetPointInfo) ![]const u8 {
    var reset_points: proto.temporal.api.workflow.v1.ResetPoints = .{};
    try reset_points.points.appendSlice(arena, points);
    return encodeMessage(arena, wfs.DescribeWorkflowExecutionResponse{ .workflow_execution_info = .{
        .execution = .{ .workflow_id = "wf-reset", .run_id = "run-described" },
        .status = .WORKFLOW_EXECUTION_STATUS_RUNNING,
        .auto_reset_points = reset_points,
    } });
}

test "a build ID target resets to the run and event of the build's reset point, and finds none that is missing, not resettable or expired" {
    testing.log_level = .err; // error.NoResetPoint is logged as a warning.
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const now_seconds: i64 = @intCast(@divFloor(std.Io.Timestamp.now(testing.io, .real).nanoseconds, std.time.ns_per_s));
    const later: proto.google.protobuf.Timestamp = .{ .seconds = now_seconds + 24 * 60 * 60 };
    const earlier: proto.google.protobuf.Timestamp = .{ .seconds = now_seconds - 60 };
    const found = [_]proto.temporal.api.workflow.v1.ResetPointInfo{
        .{ .build_id = "b0", .run_id = "run-0", .first_workflow_task_completed_id = 4, .resettable = true },
        .{ .build_id = "b1", .run_id = "run-1", .first_workflow_task_completed_id = 9, .resettable = true, .expire_time = later },
        .{ .build_id = "b1", .run_id = "run-2", .first_workflow_task_completed_id = 15, .resettable = true },
    };
    {
        const answers = [_]Answer{
            .{ .rpc = describe_rpc, .proto = try describeWithPoints(arena, &found) },
            .{ .rpc = reset_rpc, .proto = try resetResponse(arena) },
            // A point without a run ID is in the described run.
            .{ .rpc = describe_rpc, .proto = try describeWithPoints(arena, &.{.{ .build_id = "b3", .first_workflow_task_completed_id = 7, .resettable = true }}) },
            .{ .rpc = reset_rpc, .proto = try resetResponse(arena) },
        };
        var r: Recorded = undefined;
        try r.start(&answers);
        defer r.deinit();
        const build_id = try arena.dupe(u8, "b1");
        try testing.expectEqualStrings("run-new", try r.client.resetWorkflow(arena, "wf-reset", "", .{ .target = .{ .build_id = build_id }, .reason = "bad deploy" }));
        const describe = try r.request(wfs.DescribeWorkflowExecutionRequest, arena, 0);
        try testing.expectEqual(0, describe.execution.?.run_id.len);
        const request = try r.request(wfs.ResetWorkflowExecutionRequest, arena, 1);
        try testing.expectEqualStrings("run-1", request.workflow_execution.?.run_id);
        try testing.expectEqual(9, request.workflow_task_finish_event_id);
        try testing.expectEqualStrings("bad deploy", request.reason);

        _ = try r.client.resetWorkflow(arena, "wf-reset", "run-x", .{ .target = .{ .build_id = "b3" } });
        try testing.expectEqualStrings("run-x", (try r.request(wfs.DescribeWorkflowExecutionRequest, arena, 2)).execution.?.run_id);
        const without_run = try r.request(wfs.ResetWorkflowExecutionRequest, arena, 3);
        try testing.expectEqualStrings("run-described", without_run.workflow_execution.?.run_id);
        try testing.expectEqual(7, without_run.workflow_task_finish_event_id);
        try testing.expectEqual(4, r.server.callCount());
    }
    const missing = [_][]const proto.temporal.api.workflow.v1.ResetPointInfo{
        &.{},
        &.{.{ .build_id = "b0", .run_id = "run-0", .first_workflow_task_completed_id = 4, .resettable = true }},
        &.{.{ .build_id = "b1", .run_id = "run-1", .first_workflow_task_completed_id = 9 }},
        &.{.{ .build_id = "b1", .run_id = "run-1", .first_workflow_task_completed_id = 9, .resettable = true, .expire_time = earlier }},
    };
    for (missing) |points| {
        const answers = [_]Answer{.{ .rpc = describe_rpc, .proto = try describeWithPoints(arena, points) }};
        var r: Recorded = undefined;
        try r.start(&answers);
        defer r.deinit();
        try testing.expectError(error.NoResetPoint, r.client.resetWorkflow(arena, "wf-reset", "", .{ .target = .{ .build_id = "b1" } }));
        try testing.expectEqual(1, r.server.callCount());
    }
}

/// A history of two completed workflow tasks: completed events 4 and 9.
fn twoTaskEvents(arena: Allocator) ![]const history_v1.HistoryEvent {
    const events = try arena.alloc(history_v1.HistoryEvent, 10);
    const types = [_]enums.EventType{
        .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        .EVENT_TYPE_WORKFLOW_TASK_STARTED,
        .EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
        .EVENT_TYPE_TIMER_STARTED,
        .EVENT_TYPE_TIMER_FIRED,
        .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        .EVENT_TYPE_WORKFLOW_TASK_STARTED,
        .EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
        .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    };
    for (events, types, 1..) |*e, t, id| e.* = .{ .event_id = @intCast(id), .event_type = t, .event_time = .{ .seconds = 1000 + @as(i64, @intCast(id)) } };
    return events;
}

test "first and last workflow task targets read the history of the run the description names" {
    testing.log_level = .err; // error.NoResetPoint is logged as a warning.
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try twoTaskEvents(arena);
    for ([_]struct { client_mod.ResetTarget, i64 }{ .{ .first_workflow_task, 4 }, .{ .last_workflow_task, 9 } }) |case| {
        const answers = [_]Answer{
            .{ .rpc = describe_rpc, .proto = try describePage(arena, .WORKFLOW_EXECUTION_STATUS_RUNNING) },
            .{ .rpc = history_rpc, .proto = try historyPage(arena, events[0..5], "page-2") },
            .{ .rpc = history_rpc, .proto = try historyPage(arena, events[5..], "") },
            .{ .rpc = reset_rpc, .proto = try resetResponse(arena) },
        };
        // The first workflow task is found on the first page, so the second isn't read.
        const used: []const Answer = if (case[0] == .first_workflow_task) &.{ answers[0], answers[1], answers[3] } else &answers;
        var r: Recorded = undefined;
        try r.start(used);
        defer r.deinit();
        try testing.expectEqualStrings("run-new", try r.client.resetWorkflow(arena, "wf-raw", "", .{ .target = case[0] }));
        try testing.expectEqualStrings("run-1", (try r.request(wfs.GetWorkflowExecutionHistoryRequest, arena, 1)).execution.?.run_id);
        const request = try r.request(wfs.ResetWorkflowExecutionRequest, arena, used.len - 1);
        try testing.expectEqualStrings("run-1", request.workflow_execution.?.run_id);
        try testing.expectEqual(case[1], request.workflow_task_finish_event_id);
        try testing.expectEqual(used.len, r.server.callCount());
    }
    {
        // A run ID given is the run read, with no description.
        const answers = [_]Answer{
            .{ .rpc = history_rpc, .proto = try historyPage(arena, events, "") },
            .{ .rpc = reset_rpc, .proto = try resetResponse(arena) },
        };
        var r: Recorded = undefined;
        try r.start(&answers);
        defer r.deinit();
        _ = try r.client.resetWorkflow(arena, "wf-raw", "run-7", .{ .target = .last_workflow_task });
        const request = try r.request(wfs.ResetWorkflowExecutionRequest, arena, 1);
        try testing.expectEqualStrings("run-7", request.workflow_execution.?.run_id);
        try testing.expectEqual(9, request.workflow_task_finish_event_id);
    }
    {
        // No workflow task scheduled yet, such as a delayed start: nothing to reset to.
        const answers = [_]Answer{
            .{ .rpc = describe_rpc, .proto = try describePage(arena, .WORKFLOW_EXECUTION_STATUS_RUNNING) },
            .{ .rpc = history_rpc, .proto = try historyPage(arena, events[0..1], "") },
        };
        var r: Recorded = undefined;
        try r.start(&answers);
        defer r.deinit();
        try testing.expectError(error.NoResetPoint, r.client.resetWorkflow(arena, "wf-raw", "", .{ .target = .last_workflow_task }));
        try testing.expectEqual(2, r.server.callCount());
    }
}

test "reset targets are found in a description and history holding payloads the codecs can't decode, which describeWorkflow and fetchHistory still fail on" {
    testing.log_level = .err; // describeWorkflow's and fetchHistory's codec failures are logged as warnings.
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var poisoned: common.Payload = .{ .data = "encrypted with a retired key" };
    try poisoned.metadata.append(arena, .{ .key = "encoding", .value = "binary/poison" });
    var poisoned_payloads: common.Payloads = .{};
    try poisoned_payloads.payloads.append(arena, poisoned);
    var memo: common.Memo = .{};
    try memo.fields.append(arena, .{ .key = "note", .value = poisoned });
    var reset_points: proto.temporal.api.workflow.v1.ResetPoints = .{};
    try reset_points.points.append(arena, .{ .build_id = "b1", .run_id = "run-0", .first_workflow_task_completed_id = 4, .resettable = true });
    const describe = try encodeMessage(arena, wfs.DescribeWorkflowExecutionResponse{ .workflow_execution_info = .{
        .execution = .{ .workflow_id = "wf-poison", .run_id = "run-described" },
        .status = .WORKFLOW_EXECUTION_STATUS_RUNNING,
        .memo = memo,
        .auto_reset_points = reset_points,
    } });
    // A poisoned payload on each page: the started event's input and the signal's.
    const events = try arena.dupe(history_v1.HistoryEvent, try twoTaskEvents(arena));
    events[0].attributes = .{ .workflow_execution_started_event_attributes = .{ .input = poisoned_payloads } };
    events[9].attributes = .{ .workflow_execution_signaled_event_attributes = .{ .signal_name = "go", .input = poisoned_payloads } };
    const page_1 = try historyPage(arena, events[0..5], "page-2");
    const page_2 = try historyPage(arena, events[5..], "");
    const reset = try resetResponse(arena);

    const answers = [_]Answer{
        // .build_id, latest run.
        .{ .rpc = describe_rpc, .proto = describe },
        .{ .rpc = reset_rpc, .proto = reset },
        // .first_workflow_task, latest run: settled on the first page.
        .{ .rpc = describe_rpc, .proto = describe },
        .{ .rpc = history_rpc, .proto = page_1 },
        .{ .rpc = reset_rpc, .proto = reset },
        // .first_workflow_task, run-7.
        .{ .rpc = history_rpc, .proto = page_1 },
        .{ .rpc = reset_rpc, .proto = reset },
        // .last_workflow_task, latest run, over two pages.
        .{ .rpc = describe_rpc, .proto = describe },
        .{ .rpc = history_rpc, .proto = page_1 },
        .{ .rpc = history_rpc, .proto = page_2 },
        .{ .rpc = reset_rpc, .proto = reset },
        // .last_workflow_task, run-7, over two pages.
        .{ .rpc = history_rpc, .proto = page_1 },
        .{ .rpc = history_rpc, .proto = page_2 },
        .{ .rpc = reset_rpc, .proto = reset },
        // The public reads, which decode.
        .{ .rpc = describe_rpc, .proto = describe },
        .{ .rpc = history_rpc, .proto = page_1 },
    };
    const codecs = [_]converter.PayloadCodec{PoisonCodec.codec()};
    var r: Recorded = undefined;
    try r.startWithCodecs(&answers, &codecs);
    defer r.deinit();
    const c = &r.client;

    const cases = [_]struct { client_mod.ResetTarget, []const u8, []const u8, i64, usize }{
        .{ .{ .build_id = "b1" }, "", "run-0", 4, 2 },
        .{ .first_workflow_task, "", "run-described", 4, 5 },
        .{ .first_workflow_task, "run-7", "run-7", 4, 7 },
        .{ .last_workflow_task, "", "run-described", 9, 11 },
        .{ .last_workflow_task, "run-7", "run-7", 9, 14 },
    };
    for (cases) |case| {
        const target, const run_id, const reset_run, const event_id, const calls = case;
        try testing.expectEqualStrings("run-new", try c.resetWorkflow(arena, "wf-poison", run_id, .{ .target = target }));
        try testing.expectEqual(calls, r.server.callCount());
        const request = try r.request(wfs.ResetWorkflowExecutionRequest, arena, calls - 1);
        try testing.expectEqualStrings(reset_run, request.workflow_execution.?.run_id);
        try testing.expectEqual(event_id, request.workflow_task_finish_event_id);
    }
    // The second page is asked for with the first page's token, for the run being reset.
    const second = try r.request(wfs.GetWorkflowExecutionHistoryRequest, arena, 9);
    try testing.expectEqualStrings("page-2", second.next_page_token);
    try testing.expectEqualStrings("run-described", second.execution.?.run_id);

    try testing.expectError(error.CodecFailed, c.describeWorkflow(arena, "wf-poison", ""));
    try testing.expectError(error.CodecFailed, c.fetchHistory(arena, "wf-poison", "run-7"));
    try testing.expectEqual(answers.len, r.server.callCount());
}

test "resetPointEventId finds the first and last completed workflow task, falls back to the first task's started event, and finds the last at or before a time" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const events = try twoTaskEvents(arena);
    const at = struct {
        fn at(seconds: i64) std.Io.Timestamp {
            return .{ .nanoseconds = @as(i96, seconds) * std.time.ns_per_s };
        }
    }.at;
    try testing.expectEqual(4, client_mod.resetPointEventId(events, .first_workflow_task));
    try testing.expectEqual(9, client_mod.resetPointEventId(events, .last_workflow_task));
    // Event 9 completed at 1009 s: the boundary is included.
    try testing.expectEqual(9, client_mod.resetPointEventId(events, .{ .last_workflow_task_at_or_before = at(1009) }));
    try testing.expectEqual(4, client_mod.resetPointEventId(events, .{ .last_workflow_task_at_or_before = at(1008) }));
    try testing.expectEqual(4, client_mod.resetPointEventId(events, .{ .last_workflow_task_at_or_before = at(1004) }));
    try testing.expectEqual(null, client_mod.resetPointEventId(events, .{ .last_workflow_task_at_or_before = at(1003) }));

    // No completed workflow task: the first scheduled one's started event, for either end;
    // a time finds nothing.
    try testing.expectEqual(3, client_mod.resetPointEventId(events[0..3], .first_workflow_task));
    try testing.expectEqual(3, client_mod.resetPointEventId(events[0..2], .last_workflow_task));
    try testing.expectEqual(null, client_mod.resetPointEventId(events[0..3], .{ .last_workflow_task_at_or_before = at(2000) }));

    // A completed event without a time is skipped by the time variant only.
    var untimed = try arena.dupe(history_v1.HistoryEvent, events);
    untimed[8].event_time = null;
    try testing.expectEqual(9, client_mod.resetPointEventId(untimed, .last_workflow_task));
    try testing.expectEqual(4, client_mod.resetPointEventId(untimed, .{ .last_workflow_task_at_or_before = at(2000) }));

    try testing.expectEqual(null, client_mod.resetPointEventId(&.{}, .first_workflow_task));
    try testing.expectEqual(null, client_mod.resetPointEventId(&.{}, .last_workflow_task));
    try testing.expectEqual(null, client_mod.resetPointEventId(events[0..1], .last_workflow_task));
    try testing.expectEqual(null, client_mod.resetPointEventId(&.{}, .{ .last_workflow_task_at_or_before = at(2000) }));
}

// ---------------------------------------------------------------- worker deployment routing

/// Answers a worker deployment's calls by method, whatever their order: DescribeWorkerDeployment
/// with `describe` (or NOT_FOUND when it is null), and each routing change with UNAVAILABLE
/// on its first attempt when `drop_first` is set, then with its entry in `changes`, as a
/// server answers a change it already applied: sdk-core resends the change, and the server
/// echoes the requested version as the previous one. Counts the attempts of each method and
/// keeps the conflict token of the last change it received.
const RoutingServer = struct {
    describe: ?[]const u8,
    changes: []const Answer,
    drop_first: bool = true,
    mutex: std.Io.Mutex = .init,
    describes: usize = 0,
    /// Attempts of each method in `changes`, by index.
    attempts: [2]usize = .{ 0, 0 },
    token_buf: [32]u8 = undefined,
    token_len: usize = 0,
    override: bridge.Connection.GrpcOverride = .{ .handle = handle },

    const Counts = struct {
        describes: usize,
        attempts: [2]usize,
        token_buf: [32]u8,
        token_len: usize,

        fn token(c: *const Counts) []const u8 {
            return c.token_buf[0..c.token_len];
        }
    };

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *RoutingServer = @ptrCast(@alignCast(ctx.?));
        const rpc = req.rpc();
        if (std.mem.eql(u8, rpc, "GetSystemInfo")) return req.respond(testing.allocator, .{});
        if (std.mem.eql(u8, rpc, "DescribeWorkerDeployment")) {
            s.mutex.lockUncancelable(testing.io);
            s.describes += 1;
            const d = s.describe;
            s.mutex.unlock(testing.io);
            const proto_bytes = d orelse return req.respond(testing.allocator, .{ .status_code = 5, .message = "no such deployment" });
            return req.respond(testing.allocator, .{ .proto = proto_bytes });
        }
        const matched: ?struct { drop: bool, proto: []const u8 } = blk: {
            s.mutex.lockUncancelable(testing.io);
            defer s.mutex.unlock(testing.io);
            for (s.changes, 0..) |answer, i| {
                if (!std.mem.eql(u8, rpc, answer.rpc)) continue;
                s.attempts[i] += 1;
                const attempt = s.attempts[i];
                s.token_len = s.recordToken(rpc, req.proto());
                break :blk .{ .drop = s.drop_first and attempt == 1, .proto = answer.proto };
            }
            break :blk null;
        };
        const m = matched orelse return req.respond(testing.allocator, .{ .status_code = 9, .message = "the test expected another method" });
        if (m.drop) return req.respond(testing.allocator, .{ .status_code = 14, .message = "the test drops the first attempt's response" });
        req.respond(testing.allocator, .{ .proto = m.proto });
    }

    /// Copies the conflict token of a routing change into `token_buf`; returns its length.
    fn recordToken(s: *RoutingServer, rpc: []const u8, bytes: []const u8) usize {
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const token = if (std.mem.eql(u8, rpc, set_current_rpc))
            (decodeRequest(wfs.SetWorkerDeploymentCurrentVersionRequest, a, bytes) catch return 0).conflict_token
        else
            (decodeRequest(wfs.SetWorkerDeploymentRampingVersionRequest, a, bytes) catch return 0).conflict_token;
        const n = @min(token.len, s.token_buf.len);
        @memcpy(s.token_buf[0..n], token[0..n]);
        return n;
    }

    fn setDescribe(s: *RoutingServer, describe: ?[]const u8) void {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        s.describe = describe;
    }

    fn resetChanges(s: *RoutingServer, changes: []const Answer) void {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        s.changes = changes;
        s.attempts = .{ 0, 0 };
    }

    fn counts(s: *RoutingServer) Counts {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return .{ .describes = s.describes, .attempts = s.attempts, .token_buf = s.token_buf, .token_len = s.token_len };
    }
};

const set_current_rpc = "SetWorkerDeploymentCurrentVersion";
const set_ramping_rpc = "SetWorkerDeploymentRampingVersion";

fn shopVersion(build_id: []const u8) proto.temporal.api.deployment.v1.WorkerDeploymentVersion {
    return .{ .deployment_name = "shop", .build_id = build_id };
}

/// A DescribeWorkerDeployment response of deployment shop with `routing` and the conflict
/// token "t1".
fn shopDescription(arena: Allocator, routing: proto.temporal.api.deployment.v1.RoutingConfig) ![]const u8 {
    return encodeMessage(arena, wfs.DescribeWorkerDeploymentResponse{
        .conflict_token = "t1",
        .worker_deployment_info = .{ .name = "shop", .routing_config = routing },
    });
}

test "setCurrentVersion reports the version current before the call when the call is sent twice" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var server: RoutingServer = .{
        .describe = try shopDescription(arena, .{ .current_deployment_version = shopVersion("v1") }),
        // The answer to the resend: the change is in place, so v2 is "previous".
        .changes = &.{.{ .rpc = set_current_rpc, .proto = try encodeMessage(arena, wfs.SetWorkerDeploymentCurrentVersionResponse{ .conflict_token = "t2", .previous_deployment_version = shopVersion("v2") }) }},
    };
    server.override.ctx = &server;
    var c = try initClient();
    defer c.close();
    try connectToOverride(&c, &server.override);
    var shop = try c.workerDeployment("shop");
    defer shop.deinit();

    const change = try shop.setCurrentVersion(arena, "v2", .{ .conflict_token = "t1" });
    const counts = server.counts();
    try testing.expectEqual(2, counts.attempts[0]);
    try testing.expectEqualStrings("v1", change.previous.?.build_id);
    try testing.expectEqualStrings("shop", change.previous.?.deployment_name);
    try testing.expectEqualStrings("t2", change.conflict_token);
    // The caller's token is sent, not the described one.
    try testing.expectEqualStrings("t1", counts.token());

    // Setting unversioned workers current again reports what was current before.
    server.resetChanges(&.{.{ .rpc = set_current_rpc, .proto = try encodeMessage(arena, wfs.SetWorkerDeploymentCurrentVersionResponse{ .conflict_token = "t3" }) }});
    const unversioned = try shop.setCurrentVersion(arena, null, .{});
    try testing.expectEqual(2, server.counts().attempts[0]);
    try testing.expectEqualStrings("v1", unversioned.previous.?.build_id);
    try testing.expectEqualStrings("t3", unversioned.conflict_token);
}

test "setRampingVersion and unsetRampingVersion report the ramp from before the call when the call is sent twice" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var server: RoutingServer = .{
        .describe = try shopDescription(arena, .{
            .current_deployment_version = shopVersion("v2"),
            .ramping_deployment_version = shopVersion("v1"),
            .ramping_version_percentage = 25,
        }),
        .changes = &.{.{ .rpc = set_ramping_rpc, .proto = try encodeMessage(arena, wfs.SetWorkerDeploymentRampingVersionResponse{ .conflict_token = "t2", .previous_deployment_version = shopVersion("v3"), .previous_percentage = 40 }) }},
    };
    server.override.ctx = &server;
    var c = try initClient();
    defer c.close();
    try connectToOverride(&c, &server.override);
    var shop = try c.workerDeployment("shop");
    defer shop.deinit();

    const ramped = try shop.setRampingVersion(arena, "v3", 40, .{ .conflict_token = "t1" });
    const first_counts = server.counts();
    try testing.expectEqual(2, first_counts.attempts[0]);
    try testing.expectEqualStrings("v1", ramped.previous.?.build_id);
    try testing.expectEqual(@as(f32, 25), ramped.previous_percentage);
    try testing.expectEqualStrings("t2", ramped.conflict_token);
    try testing.expectEqualStrings("t1", first_counts.token());

    // An unset that is sent twice is answered with nothing ramping before it.
    server.resetChanges(&.{.{ .rpc = set_ramping_rpc, .proto = try encodeMessage(arena, wfs.SetWorkerDeploymentRampingVersionResponse{ .conflict_token = "t3" }) }});
    const unramped = try shop.unsetRampingVersion(arena, .{});
    try testing.expectEqual(2, server.counts().attempts[0]);
    try testing.expectEqualStrings("v1", unramped.previous.?.build_id);
    try testing.expectEqual(@as(f32, 25), unramped.previous_percentage);
    try testing.expectEqualStrings("t3", unramped.conflict_token);
    try testing.expectEqual(2, server.counts().describes);
}

test "a routing change whose answer names another version reports the answer, and one of a deployment not described yet is still sent" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var server: RoutingServer = .{
        // Another client made v0 current after the describe: the answer is the truth.
        .describe = try shopDescription(arena, .{ .current_deployment_version = shopVersion("v1") }),
        .changes = &.{
            .{ .rpc = set_current_rpc, .proto = try encodeMessage(arena, wfs.SetWorkerDeploymentCurrentVersionResponse{ .conflict_token = "t2", .previous_deployment_version = shopVersion("v0") }) },
            .{ .rpc = set_ramping_rpc, .proto = try encodeMessage(arena, wfs.SetWorkerDeploymentRampingVersionResponse{ .conflict_token = "t3", .previous_deployment_version = shopVersion("v3"), .previous_percentage = 10 }) },
        },
        .drop_first = false,
    };
    server.override.ctx = &server;
    var c = try initClient();
    defer c.close();
    try connectToOverride(&c, &server.override);
    var shop = try c.workerDeployment("shop");
    defer shop.deinit();

    const current = try shop.setCurrentVersion(arena, "v2", .{});
    try testing.expectEqualStrings("v0", current.previous.?.build_id);
    // The same version at another percentage is a change, not an echo.
    const ramped = try shop.setRampingVersion(arena, "v3", 40, .{});
    try testing.expectEqualStrings("v3", ramped.previous.?.build_id);
    try testing.expectEqual(@as(f32, 10), ramped.previous_percentage);

    server.setDescribe(null);
    const first = try shop.setCurrentVersion(arena, "v2", .{});
    try testing.expectEqualStrings("v0", first.previous.?.build_id);
    const counts = server.counts();
    try testing.expectEqual(3, counts.describes);
    try testing.expectEqual([2]usize{ 2, 1 }, counts.attempts);
}

// ---------------------------------------------------------------- reset on a dev server

const WorkflowEnvironment = testing_mod.WorkflowEnvironment;

const ResetFixtures = struct {
    const Finish = workflow.SignalDef("finish", fn () void);

    const Latch = struct {
        open: bool = false,
        fn set(l: *Latch) void {
            l.open = true;
        }
        fn isOpen(l: *Latch) bool {
            return l.open;
        }
    };

    fn awaitFinish(ctx: *workflow.Context) !void {
        const latch = try ctx.allocator().create(Latch);
        latch.* = .{};
        try ctx.setSignalHandler(Finish, latch, Latch.set);
        try ctx.await(latch, Latch.isOpen);
    }

    /// Completes two workflow tasks (the second after a timer), then waits for `finish`.
    fn twoTasks(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        try ctx.sleep(.fromMilliseconds(1), .{});
        try awaitFinish(ctx);
        return ctx.allocator().print("done {s}", .{name});
    }
    const TwoTasks = workflow.Def("ClientTestResetTwoTasks", twoTasks);

    /// The handler workflow of the `hold` operation: waits for `finish`.
    fn held(ctx: *workflow.Context, id: []const u8) ![]const u8 {
        try awaitFinish(ctx);
        return ctx.allocator().print("released {s}", .{id});
    }
    const Held = workflow.Def("ClientTestResetHeld", held);

    const Hold = nexus.OperationDef("hold", []const u8, []const u8);
    const Service = nexus.ServiceDef("zig-client-reset-service", .{Hold});

    fn hold(_: *nexus.Context, id: []const u8) !nexus.WorkflowStart(Held) {
        return .{ .options = .{ .id = id }, .args = .{id} };
    }
    const Handler = nexus.ServiceHandler(Service, .{nexus.OperationHandler(Hold, hold)});

    /// Calls `hold` as workflow `hold_id` through `endpoint`, and returns its result.
    fn callHold(ctx: *workflow.Context, endpoint: []const u8, hold_id: []const u8) ![]const u8 {
        const options: workflow.NexusOperationOptions = .{ .endpoint = endpoint, .schedule_to_close_timeout = .fromSeconds(600) };
        const result = try ctx.executeNexusOperation(Service, Hold, options, hold_id).get();
        return ctx.allocator().print("called: {s}", .{result});
    }
    const CallHold = workflow.Def("ClientTestResetCallHold", callHold);

    fn runWorker(w: *worker_mod.Worker) worker_mod.Worker.RunError!void {
        return w.run();
    }

    fn uniqueName(a: Allocator, prefix: []const u8) ![]const u8 {
        var suffix: [4]u8 = undefined;
        testing.io.random(&suffix);
        return a.print("{s}-{x}", .{ prefix, suffix });
    }

    /// Follows the history of run `run_id` until it records an event of `event_type` with an
    /// ID above `after`, and returns that ID.
    fn awaitEventAfter(c: *Client, id: []const u8, run_id: []const u8, event_type: enums.EventType, after: i64) !i64 {
        var it = try c.historyIterator(id, run_id, .{ .wait_new_event = true });
        defer it.deinit();
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        while (try it.next(scratch.allocator())) |event| {
            if (event.event_type == event_type and event.event_id > after) return event.event_id;
            _ = scratch.reset(.retain_capacity);
        }
        std.debug.print("run {s} of workflow {s} closed without a {t} event after event {d}\n", .{ run_id, id, event_type, after });
        return error.TestEventNotRecorded;
    }

    /// Checks that the new run's copied history ends at `point`: the event there is the
    /// reset's workflow task failure, naming `base_run_id`.
    fn expectResetAt(c: *Client, a: Allocator, id: []const u8, new_run_id: []const u8, base_run_id: []const u8, point: i64) !void {
        const history = try c.fetchHistory(a, id, new_run_id);
        for (history.events.items) |event| if (event.event_id == point) {
            const attrs = event.attributes orelse return error.TestUnexpectedResult;
            if (attrs != .workflow_task_failed_event_attributes) {
                std.debug.print("event {d} of the new run is {t}, not the reset's workflow task failure\n", .{ point, event.event_type });
                return error.TestUnexpectedResult;
            }
            const failed = attrs.workflow_task_failed_event_attributes;
            try testing.expectEqual(.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW, failed.cause);
            try testing.expectEqualStrings(base_run_id, failed.base_run_id);
            try testing.expectEqualStrings(new_run_id, failed.new_run_id);
            return;
        };
        return error.TestResetPointNotFound;
    }

    fn countAfter(c: *Client, a: Allocator, id: []const u8, run_id: []const u8, event_type: enums.EventType, after: i64) !usize {
        var n: usize = 0;
        for ((try c.fetchHistory(a, id, run_id)).events.items) |event| {
            if (event.event_type == event_type and event.event_id > after) n += 1;
        }
        return n;
    }
};

test "dev server: first and last workflow task targets reset to the points resetPointEventId finds, with a post-reset options change and a priority" {
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(ResetFixtures.TwoTasks);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = &env.client;

    var run = try env.startWorkflow(ResetFixtures.TwoTasks, .{ .id = "client-reset-targets", .task_queue = "" }, .{"ada"});
    defer run.deinit();
    defer c.terminateWorkflow(run.id, "", "test cleanup") catch {};
    var latest_handle = try c.getWorkflow([]const u8, run.id, "");
    defer latest_handle.deinit();
    const first_completed = try ResetFixtures.awaitEventAfter(c, run.id, run.run_id, .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 0);
    _ = try ResetFixtures.awaitEventAfter(c, run.id, run.run_id, .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, first_completed);
    const base_events = (try c.fetchHistory(a, run.id, run.run_id)).events.items;
    const first = client_mod.resetPointEventId(base_events, .first_workflow_task) orelse return error.TestUnexpectedResult;
    const last = client_mod.resetPointEventId(base_events, .last_workflow_task) orelse return error.TestUnexpectedResult;
    try testing.expectEqual(first_completed, first);
    try testing.expect(first < last);

    // The last workflow task of the latest run, named by an empty run ID, with an options
    // change the server applies to the new run.
    const by_last = try c.resetWorkflow(a, run.id, "", .{
        .target = .last_workflow_task,
        .post_reset_operations = &.{.{ .update_execution_options = .{ .versioning_override = .{ .set = .auto_upgrade } } }},
    });
    try ResetFixtures.expectResetAt(c, a, run.id, by_last, run.run_id, last);
    const base_info = (try c.describeWorkflow(a, run.id, run.run_id)).raw.workflow_execution_info.?;
    try testing.expect(if (base_info.versioning_info) |v| v.versioning_override == null else true);
    const new_info = (try c.describeWorkflow(a, run.id, by_last)).raw.workflow_execution_info.?;
    const override = (new_info.versioning_info orelse return error.TestUnexpectedResult).versioning_override orelse return error.TestUnexpectedResult;
    try testing.expect((override.override orelse return error.TestUnexpectedResult) == .auto_upgrade);

    // The first workflow task of the base run, named by its ID though it is no longer the
    // latest run.
    const by_first = try c.resetWorkflow(a, run.id, run.run_id, .{ .target = .first_workflow_task });
    try ResetFixtures.expectResetAt(c, a, run.id, by_first, run.run_id, first);

    const prioritized = try c.updateWorkflowExecutionOptions(a, run.id, by_first, .{ .priority = .{ .priority_key = 2 } });
    try testing.expectEqual(2, (prioritized.priority orelse return error.TestUnexpectedResult).priority_key);

    // A handle that names the base run doesn't follow the resets; one with an empty run ID
    // gets the latest run's result.
    try testing.expectError(error.WorkflowTerminated, run.get(a));
    try c.signalWorkflow(ResetFixtures.Finish, run.id, by_first, .{});
    try testing.expectEqualStrings("done ada", try latest_handle.get(a));
}

test "dev server: a build ID target resets to the first workflow task that build completed" {
    testing.log_level = .err; // error.NoResetPoint is logged as a warning.
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = &env.client;
    const build_id = "client-reset-b1";
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, c, "client-reset-build", .{ .build_id = build_id });
    defer w.deinit();
    try w.registerWorkflow(ResetFixtures.TwoTasks);
    var running = try testing.io.concurrent(ResetFixtures.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }

    var run = try c.executeWorkflow(ResetFixtures.TwoTasks, .{ .id = "client-reset-build-id", .task_queue = "client-reset-build" }, .{"bo"});
    defer run.deinit();
    defer c.terminateWorkflow(run.id, "", "test cleanup") catch {};
    const first = try ResetFixtures.awaitEventAfter(c, run.id, run.run_id, .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 0);
    _ = try ResetFixtures.awaitEventAfter(c, run.id, run.run_id, .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, first);
    // The server records the reset point with the workflow task that completed.
    const info = (try c.describeWorkflow(a, run.id, run.run_id)).raw.workflow_execution_info.?;
    const points = if (info.auto_reset_points) |p| p.points.items else &.{};
    const point = for (points) |p| {
        if (std.mem.eql(u8, p.build_id, build_id)) break p;
    } else return error.TestResetPointNotRecorded;
    try testing.expectEqual(first, point.first_workflow_task_completed_id);

    const new_run = try c.resetWorkflow(a, run.id, "", .{ .target = .{ .build_id = build_id } });
    try ResetFixtures.expectResetAt(c, a, run.id, new_run, run.run_id, first);
    try testing.expectError(error.NoResetPoint, c.resetWorkflow(a, run.id, "", .{ .target = .{ .build_id = "client-reset-unknown" } }));
}

test "dev server: a reset reapplies a Nexus operation's completion after the reset point unless reapply_exclude.nexus is set" {
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(ResetFixtures.CallHold);
    try env.registerWorkflow(ResetFixtures.Held);
    try env.registerNexusService(ResetFixtures.Handler);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = &env.client;
    const endpoint = try ResetFixtures.uniqueName(a, "client-reset-endpoint");
    try env.createNexusEndpoint(endpoint, .{});
    const hold_id = try ResetFixtures.uniqueName(a, "client-reset-held");

    var run = try env.startWorkflow(ResetFixtures.CallHold, .{ .task_queue = "" }, .{ endpoint, hold_id });
    defer run.deinit();
    defer c.terminateWorkflow(run.id, "", "test cleanup") catch {};
    defer c.terminateWorkflow(hold_id, "", "test cleanup") catch {};
    // The reset point: the workflow task that saw the operation start.
    const started = try ResetFixtures.awaitEventAfter(c, run.id, run.run_id, .EVENT_TYPE_NEXUS_OPERATION_STARTED, 0);
    const point = try ResetFixtures.awaitEventAfter(c, run.id, run.run_id, .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, started);
    try c.signalWorkflow(ResetFixtures.Finish, hold_id, "", .{});
    _ = try ResetFixtures.awaitEventAfter(c, run.id, run.run_id, .EVENT_TYPE_NEXUS_OPERATION_COMPLETED, point);
    const expected = try a.print("called: released {s}", .{hold_id});
    try testing.expectEqualStrings(expected, try run.get(a));

    // Reapplied: the new run gets the completion and completes.
    const reapplied = try c.resetWorkflow(a, run.id, run.run_id, .{ .workflow_task_finish_event_id = point });
    var reapplied_run = try c.getWorkflow([]const u8, run.id, reapplied);
    defer reapplied_run.deinit();
    try testing.expectEqualStrings(expected, try reapplied_run.get(a));
    try testing.expectEqual(1, try ResetFixtures.countAfter(c, a, run.id, reapplied, .EVENT_TYPE_NEXUS_OPERATION_COMPLETED, point));

    // Excluded: once the worker has run the new run's workflow task, it has no completion
    // and still waits for the operation.
    const excluded = try c.resetWorkflow(a, run.id, run.run_id, .{ .workflow_task_finish_event_id = point, .reapply_exclude = .{ .nexus = true } });
    _ = try ResetFixtures.awaitEventAfter(c, run.id, excluded, .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, point);
    try testing.expectEqual(0, try ResetFixtures.countAfter(c, a, run.id, excluded, .EVENT_TYPE_NEXUS_OPERATION_COMPLETED, point));
    try testing.expectEqual(client_mod.WorkflowExecutionStatus.running, (try c.describeWorkflow(a, run.id, excluded)).status);
}

// ---------------------------------------------------------------- standalone Nexus operations

const call_check = @import("nexus/call_check.zig");
const propagation = @import("propagation.zig");
const failure_v1 = proto.temporal.api.failure.v1;

const start_nexus_rpc = "StartNexusOperationExecution";
const poll_nexus_rpc = "PollNexusOperationExecution";

const NexusFixtures = struct {
    const Echo = nexus.OperationDef("echo", []const u8, []const u8);
    const Hold = nexus.OperationDef("hold", []const u8, []const u8);
    const Service = nexus.ServiceDef("zig-client-standalone-service", .{ Echo, Hold });

    fn echo(_: *nexus.Context, message: []const u8) ![]const u8 {
        return message;
    }

    /// The handler workflow of `hold`: waits for `ResetFixtures.Finish`.
    fn held(ctx: *workflow.Context, id: []const u8) ![]const u8 {
        try ResetFixtures.awaitFinish(ctx);
        return ctx.allocator().print("released {s}", .{id});
    }
    const Held = workflow.Def("ClientTestStandaloneHeld", held);

    fn hold(_: *nexus.Context, id: []const u8) !nexus.WorkflowStart(Held) {
        return .{ .options = .{ .id = id }, .args = .{id} };
    }
    const Handler = nexus.ServiceHandler(Service, .{
        nexus.OperationHandler(Echo, echo),
        nexus.OperationHandler(Hold, hold),
    });

    fn ready(_: *workflow.Context) !void {}
    /// Run once so the environment's worker polls before the first operation starts.
    const Ready = workflow.Def("ClientTestStandaloneReady", ready);

    /// The environment with the service registered, its worker polling, and an endpoint
    /// routed to it; null, after logging why, when the server offers no standalone Nexus
    /// operations. Free with `deinit`.
    fn start(a: Allocator, endpoint: *[]const u8) !*WorkflowEnvironment {
        const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
        errdefer env.deinit();
        try skipWithoutStandaloneNexus(&env.client);
        try env.registerWorkflow(Held);
        try env.registerWorkflow(Ready);
        try env.registerNexusService(Handler);
        endpoint.* = try ResetFixtures.uniqueName(a, "client-standalone-endpoint");
        try env.createNexusEndpoint(endpoint.*, .{});
        _ = try env.executeWorkflow(Ready, .{}, a, null);
        return env;
    }

    /// Returns `error.SkipZigTest`, logging why, when `c`'s server doesn't answer
    /// CountNexusOperationExecutions.
    fn skipWithoutStandaloneNexus(c: *Client) !void {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var failure: ?client_mod.RpcFailure = null;
        _ = c.callService(.workflow, "CountNexusOperationExecutions", arena.allocator(), .{ .namespace = c.namespace }, &failure) catch |err| {
            const message = if (failure) |f| f.message else "";
            std.log.warn("skipping: the dev server doesn't offer standalone Nexus operations (CountNexusOperationExecutions returned {t}: {s})", .{ err, message });
            return error.SkipZigTest;
        };
    }

    /// Describes `h` until its handler has started it (its operation token is set), for at
    /// most 30 s.
    fn awaitStarted(h: anytype) !void {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const deadline = std.Io.Timestamp.now(testing.io, .awake).addDuration(.fromSeconds(30));
        while (std.Io.Timestamp.now(testing.io, .awake).nanoseconds < deadline.nanoseconds) {
            _ = scratch.reset(.retain_capacity);
            const d = try h.describe(scratch.allocator());
            if (d.operation_token.len > 0) return;
            try testing.io.sleep(.fromMilliseconds(50), .awake);
        }
        std.debug.print("Nexus operation {s} did not start within 30 s\n", .{h.id});
        return error.TestOperationNotStarted;
    }
};

test "the standalone Nexus call check names the caller, the service and the operation" {
    const Other = nexus.OperationDef("echo", i32, i32);
    const Missing = nexus.OperationDef("missing", []const u8, []const u8);
    const caller = "Client.executeNexusOperation";
    try testing.expectEqual(@as(?[]const u8, null), comptime call_check.callError(caller, NexusFixtures.Service, NexusFixtures.Echo));
    try testing.expectEqualStrings("Client.executeNexusOperation: Service must be a nexus.ServiceDef, not u8", comptime call_check.callError(caller, u8, NexusFixtures.Echo).?);
    try testing.expectEqualStrings("Client.executeNexusOperation on nexus service \"zig-client-standalone-service\": Operation must be a nexus.OperationDef, not u8", comptime call_check.callError(caller, NexusFixtures.Service, u8).?);
    try testing.expectEqualStrings("Client.executeNexusOperation on nexus service \"zig-client-standalone-service\": its operation \"echo\" takes []const u8 and returns []const u8, not i32 and i32; call it with the service's own OperationDef", comptime call_check.callError(caller, NexusFixtures.Service, Other).?);
    try testing.expectEqualStrings("Client.executeNexusOperation on nexus service \"zig-client-standalone-service\": the service has no operation \"missing\"; its operations are \"echo\", \"hold\"", comptime call_check.callError(caller, NexusFixtures.Service, Missing).?);
}

test "executeNexusOperation sends the operation, its options, its input as one payload, and the propagated values in place of a caller's header of their name" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const tenant = comptime propagation.key([]const u8, "tenant");
    const propagators = [_]propagation.ContextPropagator{propagation.HeaderPropagator(tenant).propagator};
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .propagators = &propagators });
    defer c.close();
    const answers = [_]Answer{.{ .rpc = start_nexus_rpc, .proto = try encodeMessage(arena, wfs.StartNexusOperationExecutionResponse{ .run_id = "run-1", .started = true }) }};
    var server: Server = .{ .answers = &answers, .record = arena };
    try connectToServer(&c, &server);

    var values: propagation.Values = .init(arena);
    try values.put(tenant, "acme");
    var handle = try c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{
        .id = "op-1",
        .endpoint = "my-endpoint",
        .schedule_to_close_timeout = .fromSeconds(60),
        .schedule_to_start_timeout = .fromSeconds(5),
        .start_to_close_timeout = .fromSeconds(30),
        .id_reuse_policy = .reject_duplicate,
        .id_conflict_policy = .use_existing,
        .headers = &.{ .{ .name = "x-first", .value = "1" }, .{ .name = "Temporal-Zig-Context", .value = "stale" }, .{ .name = "x-last", .value = "2" } },
        .summary = "echo it",
        .context = &values,
    }, "hi");
    defer handle.deinit();
    try testing.expectEqualStrings("op-1", handle.id);
    try testing.expectEqualStrings("run-1", handle.run_id);
    try testing.expect(handle.started);

    const request = try decodeRequest(wfs.StartNexusOperationExecutionRequest, arena, server.request(0).?);
    try testing.expectEqualStrings("default", request.namespace);
    try testing.expectEqualStrings(c.identity, request.identity);
    try testing.expectEqual(36, request.request_id.len);
    try testing.expectEqualStrings("op-1", request.operation_id);
    try testing.expectEqualStrings("my-endpoint", request.endpoint);
    try testing.expectEqualStrings("zig-client-standalone-service", request.service);
    try testing.expectEqualStrings("echo", request.operation);
    try testing.expectEqual(60, request.schedule_to_close_timeout.?.seconds);
    try testing.expectEqual(5, request.schedule_to_start_timeout.?.seconds);
    try testing.expectEqual(30, request.start_to_close_timeout.?.seconds);
    try testing.expectEqual(.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE, request.id_reuse_policy);
    try testing.expectEqual(.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING, request.id_conflict_policy);
    try testing.expectEqualStrings("hi", try converter.fromPayload([]const u8, arena, request.input.?));
    try testing.expectEqualStrings("echo it", try converter.fromPayload([]const u8, arena, request.user_metadata.?.summary.?));
    // A map on the wire: its entries' order isn't kept.
    const headers = request.nexus_header.items;
    try testing.expectEqual(3, headers.len);
    const propagated = (try propagation.injectNexusHeader(&propagators, arena, &values)).?;
    var found = [_]bool{ false, false, false };
    for (headers) |h| {
        if (std.mem.eql(u8, h.key, "x-first")) {
            try testing.expectEqualStrings("1", h.value);
            found[0] = true;
        } else if (std.mem.eql(u8, h.key, "x-last")) {
            try testing.expectEqualStrings("2", h.value);
            found[1] = true;
        } else {
            try testing.expectEqualStrings(propagation.nexus_header_name, h.key);
            try testing.expectEqualStrings(propagated, h.value);
            found[2] = true;
        }
    }
    try testing.expect(found[0] and found[1] and found[2]);
}

test "executeNexusOperation with no ID generates one, sends the caller's headers as they are without propagated values, and maps ALREADY_EXISTS" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const answers = [_]Answer{
        .{ .rpc = start_nexus_rpc, .proto = try encodeMessage(arena, wfs.StartNexusOperationExecutionResponse{ .run_id = "run-2" }) },
        .{ .rpc = start_nexus_rpc, .proto = "", .status_code = 6, .message = "operation already started" },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    var handle = try r.client.executeNexusOperationByName(void, "svc", "op", .{ .endpoint = "e", .headers = &.{.{ .name = "temporal-zig-context", .value = "kept" }} }, @as(i32, 7));
    defer handle.deinit();
    try testing.expectEqual(36, handle.id.len);
    try testing.expect(!handle.started);
    const request = try r.request(wfs.StartNexusOperationExecutionRequest, arena, 0);
    try testing.expectEqualStrings(handle.id, request.operation_id);
    try testing.expect(request.schedule_to_close_timeout == null);
    try testing.expect(request.user_metadata == null);
    try testing.expectEqual(1, request.nexus_header.items.len);
    try testing.expectEqualStrings("kept", request.nexus_header.items[0].value);
    try testing.expectEqual(7, try converter.fromPayload(i32, arena, request.input.?));

    try testing.expectError(error.NexusOperationExecutionAlreadyStarted, r.client.executeNexusOperationByName(void, "svc", "op", .{ .endpoint = "e", .id = handle.id }, {}));
}

fn pollAnswer(arena: Allocator, outcome: ?wfs.PollNexusOperationExecutionResponse.outcome_union) !Answer {
    return .{ .rpc = poll_nexus_rpc, .proto = try encodeMessage(arena, wfs.PollNexusOperationExecutionResponse{ .run_id = "run-1", .outcome = outcome }) };
}

fn failureAnswer(arena: Allocator, info: failure_v1.Failure.failure_info_union, cause: ?failure_v1.Failure.failure_info_union) !Answer {
    var f: failure_v1.Failure = .{ .message = "outer", .failure_info = info };
    if (cause) |ci| {
        const inner = try arena.create(failure_v1.Failure);
        inner.* = .{ .message = "inner", .failure_info = ci };
        f.cause = inner;
    }
    return pollAnswer(arena, .{ .failure = f });
}

test "NexusOperationHandle.get polls until an outcome, past a deadline status, and classifies failures through a Nexus operation failure's cause" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const nexus_info: failure_v1.Failure.failure_info_union = .{ .nexus_operation_execution_failure_info = .{} };
    const answers = [_]Answer{
        .{ .rpc = poll_nexus_rpc, .proto = "", .status_code = 4, .message = "the long poll ran out of time" },
        try pollAnswer(arena, null),
        try pollAnswer(arena, .{ .result = try converter.toPayload(arena, @as([]const u8, "done")) }),
        try failureAnswer(arena, .{ .canceled_failure_info = .{} }, null),
        try failureAnswer(arena, nexus_info, .{ .canceled_failure_info = .{} }),
        try failureAnswer(arena, .{ .terminated_failure_info = .{} }, null),
        try failureAnswer(arena, .{ .timeout_failure_info = .{} }, null),
        try failureAnswer(arena, nexus_info, .{ .timeout_failure_info = .{} }),
        try failureAnswer(arena, .{ .application_failure_info = .{} }, null),
        try failureAnswer(arena, nexus_info, .{ .application_failure_info = .{} }),
        try failureAnswer(arena, nexus_info, null),
        try pollAnswer(arena, .{ .result = try converter.toPayload(arena, @as([]const u8, "again")) }),
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    var h = try r.client.getNexusOperationHandle([]const u8, "op-1", "");
    defer h.deinit();
    try testing.expect(!h.started);
    try testing.expectEqualStrings("done", try h.get(arena));
    try testing.expect(h.failure() == null);
    for (0..3) |i| {
        const request = try r.request(wfs.PollNexusOperationExecutionRequest, arena, i);
        try testing.expectEqualStrings("op-1", request.operation_id);
        try testing.expectEqualStrings("", request.run_id);
        try testing.expectEqual(.NEXUS_OPERATION_WAIT_STAGE_CLOSED, request.wait_stage);
    }
    try testing.expectError(error.NexusOperationCanceled, h.get(arena));
    try testing.expectEqualStrings("outer", h.failure().?.message);
    try testing.expectError(error.NexusOperationCanceled, h.get(arena));
    // The stored failure is the whole one, not its cause.
    try testing.expectEqualStrings("outer", h.failure().?.message);
    try testing.expectEqualStrings("inner", h.failure().?.cause.?.message);
    try testing.expectError(error.NexusOperationTerminated, h.get(arena));
    try testing.expectError(error.NexusOperationTimedOut, h.get(arena));
    try testing.expectError(error.NexusOperationTimedOut, h.get(arena));
    try testing.expectError(error.NexusOperationFailed, h.get(arena));
    try testing.expectError(error.NexusOperationFailed, h.get(arena));
    try testing.expectError(error.NexusOperationFailed, h.get(arena));
    // Each call asks again, and a success clears the earlier failure.
    try testing.expectEqualStrings("again", try h.get(arena));
    try testing.expect(h.failure() == null);
    try testing.expectEqual(answers.len, r.server.callCount());
}

fn describeNexusAnswer(arena: Allocator, status: proto.temporal.api.enums.v1.NexusOperationExecutionStatus, cancel_requested: bool) ![]const u8 {
    return encodeMessage(arena, wfs.DescribeNexusOperationExecutionResponse{ .run_id = "run-1", .info = .{
        .operation_id = "op-1",
        .run_id = "run-1",
        .status = status,
        .cancellation_info = if (cancel_requested) .{} else null,
    } });
}

test "NexusOperationHandle cancel and terminate send the reason, and are error.NexusOperationClosed on a closed operation, success for a repeated cancel, and error.NotFound on a missing one" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const answers = [_]Answer{
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = try encodeMessage(arena, wfs.RequestCancelNexusOperationExecutionResponse{}) },
        .{ .rpc = "TerminateNexusOperationExecution", .proto = try encodeMessage(arena, wfs.TerminateNexusOperationExecutionResponse{}) },
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = "", .status_code = 9, .message = "operation already completed" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswer(arena, .NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, false) },
        .{ .rpc = "TerminateNexusOperationExecution", .proto = "", .status_code = 9, .message = "already terminated" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswer(arena, .NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED, false) },
        // The same status for a running operation: a repeated cancel succeeds, anything else
        // is error.RpcFailed.
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = "", .status_code = 9, .message = "cancellation already requested" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswer(arena, .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, true) },
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = "", .status_code = 9, .message = "not cancelable" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswer(arena, .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, false) },
        .{ .rpc = "TerminateNexusOperationExecution", .proto = "", .status_code = 9, .message = "not terminable" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswer(arena, .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, true) },
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = "", .status_code = 5, .message = "operation not found" },
        .{ .rpc = "TerminateNexusOperationExecution", .proto = "", .status_code = 5, .message = "operation not found" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = "", .status_code = 5, .message = "operation not found" },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    var h = try r.client.getNexusOperationHandle(void, "op-1", "run-1");
    defer h.deinit();
    try h.cancel("no longer needed");
    try h.terminate("stuck");
    const cancel = try r.request(wfs.RequestCancelNexusOperationExecutionRequest, arena, 0);
    try testing.expectEqualStrings("op-1", cancel.operation_id);
    try testing.expectEqualStrings("run-1", cancel.run_id);
    try testing.expectEqualStrings("no longer needed", cancel.reason);
    try testing.expectEqualStrings(r.client.identity, cancel.identity);
    try testing.expectEqual(36, cancel.request_id.len);
    const terminate = try r.request(wfs.TerminateNexusOperationExecutionRequest, arena, 1);
    try testing.expectEqualStrings("stuck", terminate.reason);
    try testing.expectEqual(36, terminate.request_id.len);
    try testing.expectError(error.NexusOperationClosed, h.cancel(""));
    try testing.expectError(error.NexusOperationClosed, h.terminate(""));
    try h.cancel("again");
    try testing.expectError(error.RpcFailed, h.cancel(""));
    try testing.expectError(error.RpcFailed, h.terminate(""));
    try testing.expectError(error.NotFound, h.cancel(""));
    try testing.expectError(error.NotFound, h.terminate(""));
    try testing.expectError(error.NotFound, h.describe(arena));
}

/// A DescribeNexusOperationExecution response for run-1 of op-1 in `status`, whose summary
/// was encoded by a codec this client doesn't have.
fn describeNexusAnswerWithForeignSummary(arena: Allocator, status: proto.temporal.api.enums.v1.NexusOperationExecutionStatus, cancel_requested: bool) ![]const u8 {
    return encodeMessage(arena, wfs.DescribeNexusOperationExecutionResponse{ .run_id = "run-1", .info = .{
        .operation_id = "op-1",
        .run_id = "run-1",
        .status = status,
        .cancellation_info = if (cancel_requested) .{} else null,
        .user_metadata = .{ .summary = try converter.payloadWithEncoding(arena, "binary/encrypted", "\x00\x01opaque") },
    } });
}

test "NexusOperationHandle cancel and terminate tell a closed operation and a repeated cancel apart without decoding the operation's payloads" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // The operation was started, with a summary, by a client whose codecs this one lacks,
    // such as an operator's tool canceling another process's operation by ID.
    const answers = [_]Answer{
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = "", .status_code = 9, .message = "operation already completed" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswerWithForeignSummary(arena, .NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, false) },
        .{ .rpc = "TerminateNexusOperationExecution", .proto = "", .status_code = 9, .message = "already terminated" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswerWithForeignSummary(arena, .NEXUS_OPERATION_EXECUTION_STATUS_TERMINATED, false) },
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = "", .status_code = 9, .message = "cancellation already requested" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try describeNexusAnswerWithForeignSummary(arena, .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING, true) },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    var h = try r.client.getNexusOperationHandle(void, "op-1", "");
    defer h.deinit();
    try testing.expectError(error.NexusOperationClosed, h.cancel("after it closed"));
    try testing.expectError(error.NexusOperationClosed, h.terminate("after it closed"));
    try h.cancel("again");
}

test "NexusOperationHandle cancel and terminate read a closed operation's state whatever its record holds that the client's codecs refuse" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var poisoned: common.Payload = .{ .data = "written by another codec" };
    try poisoned.metadata.append(arena, .{ .key = "encoding", .value = "binary/poison" });
    var details: common.Payloads = .{};
    try details.payloads.append(arena, poisoned);
    var attributes: common.SearchAttributes = .{};
    try attributes.indexed_fields.append(arena, .{ .key = "CustomKeywordField", .value = poisoned });
    const record = try encodeMessage(arena, wfs.DescribeNexusOperationExecutionResponse{ .run_id = "run-1", .info = .{
        .operation_id = "op-1",
        .run_id = "run-1",
        .status = .NEXUS_OPERATION_EXECUTION_STATUS_FAILED,
        .user_metadata = .{ .summary = poisoned },
        .search_attributes = attributes,
        .last_attempt_failure = .{ .message = "boom", .failure_info = .{ .application_failure_info = .{ .details = details } } },
    } });
    const codecs = [_]converter.PayloadCodec{PoisonCodec.codec()};
    var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .codecs = &codecs });
    defer c.close();
    const answers = [_]Answer{
        .{ .rpc = "RequestCancelNexusOperationExecution", .proto = "", .status_code = 9, .message = "operation already completed" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = record },
        .{ .rpc = "TerminateNexusOperationExecution", .proto = "", .status_code = 9, .message = "operation already completed" },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = record },
    };
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);
    var h = try c.getNexusOperationHandle(void, "op-1", "");
    defer h.deinit();
    try testing.expectError(error.NexusOperationClosed, h.cancel(""));
    try testing.expectError(error.NexusOperationClosed, h.terminate(""));
    try testing.expectEqual(answers.len, server.callCount());
}

test "NexusOperationHandle.describe lifts the server's record" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const nexus_v1 = proto.temporal.api.nexus.v1;
    const info: nexus_v1.NexusOperationExecutionInfo = .{
        .operation_id = "op-1",
        .run_id = "run-1",
        .endpoint = "e",
        .service = "svc",
        .operation = "op",
        .status = .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
        .attempt = 2,
        .schedule_time = .{ .seconds = 100 },
        .schedule_to_close_timeout = .{ .seconds = 60 },
        .operation_token = "token",
        .cancellation_info = .{ .reason = "stop" },
        .user_metadata = .{ .summary = try converter.toPayload(arena, @as([]const u8, "a summary")) },
    };
    const answers = [_]Answer{
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try encodeMessage(arena, wfs.DescribeNexusOperationExecutionResponse{ .run_id = "run-1", .info = info }) },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    var h = try r.client.getNexusOperationHandle(void, "op-1", "");
    defer h.deinit();
    const d = try h.describe(arena);
    try testing.expectEqualStrings("op-1", d.operation_id);
    try testing.expectEqualStrings("run-1", d.run_id);
    try testing.expectEqualStrings("e", d.endpoint);
    try testing.expectEqualStrings("svc", d.service);
    try testing.expectEqualStrings("op", d.operation);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.running, d.status);
    try testing.expectEqual(2, d.attempt);
    try testing.expectEqual(100 * std.time.ns_per_s, d.schedule_time.?.nanoseconds);
    try testing.expect(d.close_time == null);
    try testing.expectEqual(60 * std.time.ns_per_s, d.schedule_to_close_timeout.?.nanoseconds);
    try testing.expectEqualStrings("token", d.operation_token);
    try testing.expect(d.cancel_requested);
    try testing.expectEqualStrings("a summary", d.summary);
    const request = try r.request(wfs.DescribeNexusOperationExecutionRequest, arena, 0);
    try testing.expect(!request.include_input and !request.include_outcome);
}

test "listNexusOperations follows page tokens past an empty page, and countNexusOperations returns the server's count" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const nexus_v1 = proto.temporal.api.nexus.v1;
    var first: wfs.ListNexusOperationExecutionsResponse = .{ .next_page_token = "page-2" };
    try first.operations.append(arena, .{ .operation_id = "op-1", .endpoint = "e", .service = "svc", .operation = "op", .status = .NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED, .close_time = .{ .seconds = 5 } });
    var third: wfs.ListNexusOperationExecutionsResponse = .{};
    try third.operations.append(arena, nexus_v1.NexusOperationExecutionListInfo{ .operation_id = "op-2", .status = .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING });
    const answers = [_]Answer{
        .{ .rpc = "ListNexusOperationExecutions", .proto = try encodeMessage(arena, first) },
        .{ .rpc = "ListNexusOperationExecutions", .proto = try encodeMessage(arena, wfs.ListNexusOperationExecutionsResponse{ .next_page_token = "page-3" }) },
        .{ .rpc = "ListNexusOperationExecutions", .proto = try encodeMessage(arena, third) },
        .{ .rpc = "CountNexusOperationExecutions", .proto = try encodeMessage(arena, wfs.CountNexusOperationExecutionsResponse{ .count = 2 }) },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    var it = try r.client.listNexusOperations("Endpoint = 'e'", .{ .page_size = 1 });
    defer it.deinit();
    const one = (try it.next(arena)).?;
    try testing.expectEqualStrings("op-1", one.operation_id);
    try testing.expectEqualStrings("e", one.endpoint);
    try testing.expectEqualStrings("svc", one.service);
    try testing.expectEqualStrings("op", one.operation);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.completed, one.status);
    try testing.expectEqual(5 * std.time.ns_per_s, one.close_time.?.nanoseconds);
    const two = (try it.next(arena)).?;
    try testing.expectEqualStrings("op-2", two.operation_id);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.running, two.status);
    try testing.expect(try it.next(arena) == null);
    for (0..3) |i| {
        const request = try r.request(wfs.ListNexusOperationExecutionsRequest, arena, i);
        try testing.expectEqualStrings("Endpoint = 'e'", request.query);
        try testing.expectEqual(1, request.page_size);
        try testing.expectEqualStrings(([_][]const u8{ "", "page-2", "page-3" })[i], request.next_page_token);
    }

    try testing.expectEqual(2, try r.client.countNexusOperations("Endpoint = 'e'"));
    try testing.expectEqualStrings("Endpoint = 'e'", (try r.request(wfs.CountNexusOperationExecutionsRequest, arena, 3)).query);
}

test "dev server: standalone Nexus operations, a synchronous and a workflow-run one, are read through handles obtained by ID, described, listed and counted" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var endpoint: []const u8 = "";
    const env = try NexusFixtures.start(a, &endpoint);
    defer env.deinit();
    const c = &env.client;
    const echo_id = try ResetFixtures.uniqueName(a, "client-standalone-echo");
    const hold_id = try ResetFixtures.uniqueName(a, "client-standalone-hold");
    const held_id = try ResetFixtures.uniqueName(a, "client-standalone-held");

    var echo = try c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{
        .id = echo_id,
        .endpoint = endpoint,
        .schedule_to_close_timeout = .fromSeconds(60),
        .summary = "echo it",
    }, "hello");
    defer echo.deinit();
    try testing.expect(echo.started);
    try testing.expect(echo.run_id.len > 0);
    var echo_by_id = try c.getNexusOperationHandle([]const u8, echo_id, "");
    defer echo_by_id.deinit();
    try testing.expectEqualStrings("hello", try echo_by_id.get(a));
    const echo_description = try echo_by_id.describe(a);
    try testing.expectEqualStrings(echo_id, echo_description.operation_id);
    try testing.expectEqualStrings(echo.run_id, echo_description.run_id);
    try testing.expectEqualStrings(endpoint, echo_description.endpoint);
    try testing.expectEqualStrings("zig-client-standalone-service", echo_description.service);
    try testing.expectEqualStrings("echo", echo_description.operation);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.completed, echo_description.status);
    try testing.expect(echo_description.attempt >= 1);
    try testing.expect(echo_description.schedule_time != null);
    try testing.expect(echo_description.close_time != null);
    try testing.expectEqualStrings("echo it", echo_description.summary);
    try testing.expect(!echo_description.cancel_requested);

    var hold = try c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Hold, .{ .id = hold_id, .endpoint = endpoint, .schedule_to_close_timeout = .fromSeconds(600) }, held_id);
    defer hold.deinit();
    defer c.terminateWorkflow(held_id, "", "test cleanup") catch {};
    try NexusFixtures.awaitStarted(&hold);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.running, (try hold.describe(a)).status);
    try c.signalWorkflow(ResetFixtures.Finish, held_id, "", .{});
    var hold_by_id = try c.getNexusOperationHandle([]const u8, hold_id, hold.run_id);
    defer hold_by_id.deinit();
    const expected = try a.print("released {s}", .{held_id});
    try testing.expectEqualStrings(expected, try hold_by_id.get(a));
    const hold_description = try hold_by_id.describe(a);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.completed, hold_description.status);
    try testing.expect(hold_description.operation_token.len > 0);

    // Visibility catches up eventually: wait for both, for at most 30 s.
    const query = try a.print("Endpoint = '{s}'", .{endpoint});
    const deadline = std.Io.Timestamp.now(testing.io, .awake).addDuration(.fromSeconds(30));
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    while (true) {
        _ = scratch.reset(.retain_capacity);
        var seen_echo = false;
        var seen_hold = false;
        var listed: usize = 0;
        var it = try c.listNexusOperations(query, .{});
        defer it.deinit();
        while (try it.next(scratch.allocator())) |info| {
            listed += 1;
            if (info.status != .completed) continue;
            if (std.mem.eql(u8, info.operation_id, echo_id)) {
                try testing.expectEqualStrings("echo", info.operation);
                seen_echo = true;
            }
            if (std.mem.eql(u8, info.operation_id, hold_id)) {
                try testing.expectEqualStrings("hold", info.operation);
                seen_hold = true;
            }
        }
        if (seen_echo and seen_hold and listed == 2 and try c.countNexusOperations(query) == 2) break;
        if (std.Io.Timestamp.now(testing.io, .awake).nanoseconds >= deadline.nanoseconds) {
            std.debug.print("after 30 s the query {s} listed {d} operations, echo {}, hold {}\n", .{ query, listed, seen_echo, seen_hold });
            return error.TestOperationsNotListed;
        }
        try testing.io.sleep(.fromMilliseconds(100), .awake);
    }
}

test "dev server: standalone Nexus operations, a canceled workflow-run operation ends canceled" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var endpoint: []const u8 = "";
    const env = try NexusFixtures.start(a, &endpoint);
    defer env.deinit();
    const c = &env.client;
    const hold_id = try ResetFixtures.uniqueName(a, "client-standalone-cancel");
    const held_id = try ResetFixtures.uniqueName(a, "client-standalone-cancel-held");

    var hold = try c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Hold, .{ .id = hold_id, .endpoint = endpoint, .schedule_to_close_timeout = .fromSeconds(600) }, held_id);
    defer hold.deinit();
    defer c.terminateWorkflow(held_id, "", "test cleanup") catch {};
    try NexusFixtures.awaitStarted(&hold);
    var by_id = try c.getNexusOperationHandle([]const u8, hold_id, "");
    defer by_id.deinit();
    try by_id.cancel("no longer needed");
    try testing.expectError(error.NexusOperationCanceled, by_id.get(a));
    try testing.expect(by_id.failure() != null);
    const d = try by_id.describe(a);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.canceled, d.status);
    try testing.expect(d.cancel_requested);
    try testing.expectEqual(client_mod.WorkflowExecutionStatus.canceled, (try c.describeWorkflow(a, held_id, "")).status);
}

test "dev server: standalone Nexus operations, terminate, a closed operation, an ID conflict and an unknown endpoint" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var endpoint: []const u8 = "";
    const env = try NexusFixtures.start(a, &endpoint);
    defer env.deinit();
    const c = &env.client;
    // Nothing polls this endpoint's task queue, so its operations stay unstarted.
    const unpolled = try ResetFixtures.uniqueName(a, "client-standalone-unpolled");
    try env.createNexusEndpoint(unpolled, .{ .task_queue = try ResetFixtures.uniqueName(a, "client-standalone-nobody") });
    const id = try ResetFixtures.uniqueName(a, "client-standalone-terminate");

    var first = try c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{ .id = id, .endpoint = unpolled }, "never");
    defer first.deinit();
    try testing.expect(first.started);
    try testing.expectError(error.NexusOperationExecutionAlreadyStarted, c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{ .id = id, .endpoint = unpolled, .id_conflict_policy = .fail }, "again"));
    var existing = try c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{ .id = id, .endpoint = unpolled, .id_conflict_policy = .use_existing }, "again");
    defer existing.deinit();
    try testing.expect(!existing.started);
    try testing.expectEqualStrings(first.run_id, existing.run_id);

    // A cancel the handler can't receive leaves the operation running, with the request recorded.
    try existing.cancel("before it started");
    const pending = try existing.describe(a);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.running, pending.status);
    try testing.expect(pending.cancel_requested);

    try first.terminate("test");
    try testing.expectError(error.NexusOperationTerminated, first.get(a));
    try testing.expect(first.failure() != null);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.terminated, (try first.describe(a)).status);
    try testing.expectError(error.NexusOperationClosed, first.cancel("after it closed"));
    try testing.expectError(error.NexusOperationClosed, first.terminate("after it closed"));

    var missing = try c.getNexusOperationHandle(void, "client-standalone-no-such-operation", "");
    defer missing.deinit();
    try testing.expectError(error.NotFound, missing.describe(a));
    try testing.expectError(error.NotFound, missing.get(a));
    try testing.expectError(error.NotFound, missing.cancel(""));

    try testing.expectError(error.NotFound, c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{ .endpoint = "client-standalone-no-such-endpoint" }, "x"));
}

test "dev server: standalone Nexus operations, a second cancel of a running operation is not error.NexusOperationClosed" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var endpoint: []const u8 = "";
    const env = try NexusFixtures.start(a, &endpoint);
    defer env.deinit();
    const c = &env.client;
    // Nothing polls this endpoint's task queue, so the operation stays running with its
    // cancellation requested but undelivered.
    const unpolled = try ResetFixtures.uniqueName(a, "client-standalone-recancel");
    try env.createNexusEndpoint(unpolled, .{ .task_queue = try ResetFixtures.uniqueName(a, "client-standalone-recancel-nobody") });
    var h = try c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{ .endpoint = unpolled }, "never");
    defer h.deinit();
    defer h.terminate("test cleanup") catch {};

    try h.cancel("first");
    // The server refuses a repeated cancel with FAILED_PRECONDITION ("cancellation already
    // requested"), the status it also gives a closed operation; this one is still running.
    if (h.cancel("second")) |_| {} else |err| try testing.expect(err != error.NexusOperationClosed);
    const d = try h.describe(a);
    try testing.expectEqual(client_mod.NexusOperationExecutionStatus.running, d.status);
    try testing.expect(d.cancel_requested);
}

/// A config extension for the tests below: it records what `loadOptions` gave it, and sets
/// `Options.api_key` from its table's `api_key`, or from the variable its table's `api_key_env`
/// names, or fails with `error.NoApiKey` when its table has `fail = true`.
const RecordingExtension = struct {
    calls: usize = 0,
    profile: []const u8 = "",
    had_table: bool = false,
    had_env: bool = false,
    tls_disabled: bool = false,
    strict: bool = false,
    seen_api_key: []const u8 = "",

    fn extension(r: *RecordingExtension, name: []const u8) client_mod.ConfigExtension {
        return .{ .name = name, .ptr = r, .apply = apply };
    }

    fn apply(ptr: ?*anyopaque, input: client_mod.ConfigExtensionInput, options: *client_mod.Options) anyerror!void {
        const r: *RecordingExtension = @ptrCast(@alignCast(ptr.?));
        r.calls += 1;
        r.profile = input.profile;
        r.had_table = input.table != null;
        r.had_env = input.env != null;
        r.tls_disabled = input.tls_disabled;
        r.strict = input.strict;
        r.seen_api_key = options.api_key;
        const table = input.table orelse return;
        if (table.get("fail")) |f| if (f == .bool and f.bool) return error.NoApiKey;
        if (table.get("api_key")) |v| options.api_key = try input.arena.dupe(u8, v.string);
        if (table.get("api_key_env")) |v| {
            const value = (input.env orelse return error.NoEnvironment).get(v.string) orelse return error.NoApiKey;
            options.api_key = try input.arena.dupe(u8, value);
        }
    }
};

test "a config extension sets the API key from its own ext table" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var secrets: RecordingExtension = .{};
    var other: RecordingExtension = .{};
    const options = try client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .profile = "prod",
        .config_data =
        \\[profile.prod]
        \\address = "prod.example.com:7233"
        \\api_key = "from-profile"
        \\[profile.prod.ext.secrets]
        \\api_key = "from-extension"
        \\rotated = 1979-05-27T07:32:00Z
        \\[profile.prod.ext.other]
        \\api_key = "from-other"
        ,
        .extensions = &.{ secrets.extension("secrets"), other.extension("other") },
    });
    try testing.expectEqualStrings("from-other", options.api_key);
    try testing.expectEqualStrings("prod.example.com:7233", options.host_port);
    try testing.expect(options.tls != null);
    try testing.expectEqual(1, secrets.calls);
    try testing.expectEqualStrings("prod", secrets.profile);
    try testing.expect(secrets.had_table);
    try testing.expect(!secrets.had_env);
    // Extensions run in order, each on the options the previous one left.
    try testing.expectEqualStrings("from-profile", secrets.seen_api_key);
    try testing.expectEqualStrings("from-extension", other.seen_api_key);
}

test "a config extension's table holds parsed values, datetimes as strings" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const Check = struct {
        fn apply(_: ?*anyopaque, input: client_mod.ConfigExtensionInput, _: *client_mod.Options) anyerror!void {
            const table = input.table orelse return error.NoTable;
            try testing.expectEqualStrings("value", table.get("str").?.string);
            try testing.expectEqual(5, table.get("int").?.integer);
            try testing.expect(table.get("flag").?.bool);
            try testing.expectEqualStrings("1979-05-27T07:32:00Z", table.get("when").?.string);
            try testing.expectEqual(2, table.get("list").?.array.items.len);
            try testing.expectEqualStrings("inner", table.get("nested").?.object.get("key").?.string);
        }
    };
    _ = try client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data =
        \\[profile.default.ext.check]
        \\str = "value"
        \\int = 5
        \\flag = true
        \\when = 1979-05-27T07:32:00Z
        \\list = [1, "two"]
        \\nested = { key = "inner" }
        ,
        .extensions = &.{.{ .name = "check", .apply = Check.apply }},
    });
}

test "a config extension whose profile has no table for it gets null" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var secrets: RecordingExtension = .{};
    const options = try client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data =
        \\[profile.default]
        \\api_key = "from-profile"
        \\[profile.default.ext.someone_else]
        \\api_key = "not-ours"
        ,
        .extensions = &.{secrets.extension("secrets")},
    });
    try testing.expectEqual(1, secrets.calls);
    try testing.expect(!secrets.had_table);
    try testing.expectEqualStrings("default", secrets.profile);
    try testing.expectEqualStrings("from-profile", options.api_key);

    // No config file at all: the extension still runs, with no table.
    var empty: std.process.Environ.Map = .init(testing.allocator);
    defer empty.deinit();
    var env_only: RecordingExtension = .{};
    _ = try client_mod.loadOptions(arena.allocator(), .{ .env = &empty, .disable_file = true, .extensions = &.{env_only.extension("secrets")} });
    try testing.expectEqual(1, env_only.calls);
    try testing.expect(!env_only.had_table);
    try testing.expect(env_only.had_env);
}

test "strict loadOptions accepts keys under ext and still rejects other unknown keys" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var secrets: RecordingExtension = .{};
    const options = try client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .strict = true,
        .config_data =
        \\[profile.default]
        \\address = "localhost:7233"
        \\[profile.default.ext.secrets]
        \\api_key = "from-extension"
        \\anything = { goes = "here" }
        \\[profile.default.ext.not_loaded]
        \\whatever = 1
        ,
        .extensions = &.{secrets.extension("secrets")},
    });
    try testing.expectEqualStrings("from-extension", options.api_key);

    // Without the extension, strict still accepts the tables.
    _ = try client_mod.loadOptions(arena.allocator(), .{ .disable_env = true, .strict = true, .config_data =
        \\[profile.default.ext.not_loaded]
        \\whatever = 1
    });

    var never: RecordingExtension = .{};
    try testing.expectError(error.InvalidConfig, client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .strict = true,
        .config_data =
        \\[profile.default]
        \\adress = "typo:7233"
        \\[profile.default.ext.secrets]
        \\api_key = "from-extension"
        ,
        .extensions = &.{never.extension("secrets")},
    }));
    // A bad core config fails before any extension runs.
    try testing.expectEqual(0, never.calls);
}

test "a config extension that fails fails loadOptions, and later extensions don't run" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var failing: RecordingExtension = .{};
    var after: RecordingExtension = .{};
    try testing.expectError(error.InvalidConfig, client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data =
        \\[profile.default.ext.failing]
        \\fail = true
        ,
        .extensions = &.{ failing.extension("failing"), after.extension("after") },
    }));
    try testing.expectEqual(1, failing.calls);
    try testing.expectEqual(0, after.calls);

    const OutOfMemory = struct {
        fn apply(_: ?*anyopaque, _: client_mod.ConfigExtensionInput, _: *client_mod.Options) anyerror!void {
            return error.OutOfMemory;
        }
    };
    try testing.expectError(error.OutOfMemory, client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data = "",
        .extensions = &.{.{ .name = "oom", .apply = OutOfMemory.apply }},
    }));
}

test "config extensions with an empty or repeated name fail loadOptions before any runs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var a: RecordingExtension = .{};
    var b: RecordingExtension = .{};
    try testing.expectError(error.InvalidConfig, client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data = "",
        .extensions = &.{ a.extension("secrets"), b.extension("") },
    }));
    try testing.expectError(error.InvalidConfig, client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data = "",
        .extensions = &.{ a.extension("secrets"), b.extension("other"), b.extension("secrets") },
    }));
    try testing.expectEqual(0, a.calls);
    try testing.expectEqual(0, b.calls);
}

test "a config extension reads LoadOptions.env, and none with disable_env" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put("TEMPORAL_PROFILE", "staging");
    try env.put("MY_SECRET", "from-env");
    const toml =
        \\[profile.staging.ext.secrets]
        \\api_key_env = "MY_SECRET"
        \\[profile.default.ext.secrets]
        \\api_key_env = "MY_SECRET"
    ;
    var secrets: RecordingExtension = .{};
    const options = try client_mod.loadOptions(arena.allocator(), .{ .env = &env, .config_data = toml, .extensions = &.{secrets.extension("secrets")} });
    try testing.expectEqualStrings("from-env", options.api_key);
    try testing.expectEqualStrings("staging", secrets.profile);
    try testing.expect(secrets.had_env);

    // With disable_env the extension gets no environment, and TEMPORAL_PROFILE isn't read.
    var no_env: RecordingExtension = .{};
    try testing.expectError(error.InvalidConfig, client_mod.loadOptions(arena.allocator(), .{ .env = &env, .config_data = toml, .disable_env = true, .extensions = &.{no_env.extension("secrets")} }));
    try testing.expectEqualStrings("default", no_env.profile);
    try testing.expect(!no_env.had_env);
}

test "a config extension sees tls_disabled from TOML and TEMPORAL_TLS, distinct from omitted TLS" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Omitted TLS in both TOML and env leaves options.tls null and tls_disabled false.
    var empty_env: std.process.Environ.Map = .init(testing.allocator);
    defer empty_env.deinit();
    var omitted: RecordingExtension = .{};
    const omitted_opts = try client_mod.loadOptions(arena.allocator(), .{
        .env = &empty_env,
        .config_data =
        \\[profile.default]
        \\address = "localhost:7233"
        ,
        .extensions = &.{omitted.extension("secrets")},
    });
    try testing.expectEqual(1, omitted.calls);
    try testing.expect(omitted_opts.tls == null);
    try testing.expect(!omitted.tls_disabled);

    // Explicit TOML tls.disabled = true sets tls_disabled while leaving options.tls null.
    const toml_disabled =
        \\[profile.default]
        \\address = "localhost:7233"
        \\[profile.default.tls]
        \\disabled = true
    ;
    var from_toml: RecordingExtension = .{};
    const toml_opts = try client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data = toml_disabled,
        .extensions = &.{from_toml.extension("secrets")},
    });
    try testing.expectEqual(1, from_toml.calls);
    try testing.expect(toml_opts.tls == null);
    try testing.expect(from_toml.tls_disabled);

    // TEMPORAL_TLS=false and TEMPORAL_TLS=0 set tls_disabled even without a TOML tls table.
    for ([_][]const u8{ "false", "0" }) |val| {
        var env: std.process.Environ.Map = .init(testing.allocator);
        defer env.deinit();
        try env.put("TEMPORAL_TLS", val);
        var from_env: RecordingExtension = .{};
        const opts = try client_mod.loadOptions(arena.allocator(), .{
            .env = &env,
            .disable_file = true,
            .extensions = &.{from_env.extension("secrets")},
        });
        try testing.expectEqual(1, from_env.calls);
        try testing.expect(opts.tls == null);
        try testing.expect(from_env.tls_disabled);
    }

    // TEMPORAL_TLS=true and TEMPORAL_TLS=1 override TOML tls.disabled = true.
    for ([_][]const u8{ "true", "1" }) |val| {
        var env: std.process.Environ.Map = .init(testing.allocator);
        defer env.deinit();
        try env.put("TEMPORAL_TLS", val);
        var overridden: RecordingExtension = .{};
        const opts = try client_mod.loadOptions(arena.allocator(), .{
            .env = &env,
            .config_data = toml_disabled,
            .extensions = &.{overridden.extension("secrets")},
        });
        try testing.expectEqual(1, overridden.calls);
        try testing.expect(opts.tls != null);
        try testing.expect(!overridden.tls_disabled);
    }
}

test "a config extension sees LoadOptions.strict and ConfigExtensionInput defaults" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var default_ext: RecordingExtension = .{};
    _ = try client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data = "",
        .extensions = &.{default_ext.extension("secrets")},
    });
    try testing.expectEqual(1, default_ext.calls);
    try testing.expect(!default_ext.strict);

    var strict_ext: RecordingExtension = .{};
    _ = try client_mod.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .strict = true,
        .config_data = "",
        .extensions = &.{strict_ext.extension("secrets")},
    });
    try testing.expectEqual(1, strict_ext.calls);
    try testing.expect(strict_ext.strict);

    // Struct literals omitting tls_disabled and strict continue to compile with false defaults.
    const input: client_mod.ConfigExtensionInput = .{
        .arena = arena.allocator(),
        .profile = "default",
        .table = null,
        .env = null,
    };
    try testing.expect(!input.tls_disabled);
    try testing.expect(!input.strict);
}

test "ConfigEnv reads a map, or the process environment without one" {
    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put("SOME_VAR", "x");
    const from_map: client_mod.ConfigEnv = .{ .map = &env };
    try testing.expectEqualStrings("x", from_map.get("SOME_VAR").?);
    try testing.expect(from_map.get("SOME") == null);

    const process: client_mod.ConfigEnv = .{ .map = null };
    const path = std.mem.span(std.c.getenv("PATH") orelse return error.SkipZigTest);
    try testing.expectEqualStrings(path, process.get("PATH").?);
    try testing.expect(process.get("PAT") == null);
    try testing.expect(process.get("temporal-sdk-zig no such variable") == null);
}

// ---------------------------------------------------------------- Nexus contexts of client reads

const failure_mod = @import("failure.zig");
const nexus_system = @import("nexus/system.zig");

/// A codec for the Nexus endpoint `endpoint`. It decodes a payload of encoding `binary/nexus`
/// only with a context whose Nexus endpoint is `endpoint`, giving it encoding `json/plain`,
/// and any other payload only with a context without Nexus; otherwise it fails with
/// `error.CodecFailed`. It records each payload's context: `nexus=<endpoint>`,
/// `wf=<workflow ID>` or `act=<activity ID>`.
const NexusEndpointCodec = struct {
    arena: Allocator,
    endpoint: []const u8,
    seen: std.ArrayList([]const u8) = .empty,

    fn codec(r: *NexusEndpointCodec) converter.PayloadCodec {
        return .{ .ptr = r, .vtable = &.{ .encode = plain, .decode = plain, .decodeWithContext = decode } };
    }

    fn plain(_: *anyopaque, arena: Allocator, _: std.Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }

    fn decode(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const r: *NexusEndpointCodec = @ptrCast(@alignCast(ptr));
        const out = try arena.dupe(converter.Payload, payloads);
        for (out) |*p| {
            try r.seen.append(r.arena, try contextLabel(r.arena, context));
            const marked = std.mem.eql(u8, converter.encodingOf(p.*) orelse "", "binary/nexus");
            const ours = if (context.nexus) |n| std.mem.eql(u8, n.endpoint, r.endpoint) else false;
            if (marked != ours) return error.CodecFailed;
            if (marked) p.* = try withEncoding(arena, p.*, "json/plain");
        }
        return out;
    }

    fn count(r: *const NexusEndpointCodec, label: []const u8) usize {
        var n: usize = 0;
        for (r.seen.items) |s| n += @intFromBool(std.mem.eql(u8, s, label));
        return n;
    }
};

fn contextLabel(arena: Allocator, context: *const converter.Context) error{OutOfMemory}![]const u8 {
    if (context.nexus) |n| return arena.print("nexus={s}", .{n.endpoint});
    if (context.activity_id.len > 0) return arena.print("act={s}", .{context.activity_id});
    return arena.print("wf={s}", .{context.workflow_id});
}

/// A failure converter that records the context of each failure it is given, as
/// `contextLabel` writes it, and returns the failure as it is.
const RecordingFailureConverter = struct {
    arena: Allocator,
    seen: std.ArrayList([]const u8) = .empty,

    fn converter_(r: *RecordingFailureConverter) converter.FailureConverter {
        return .{ .ptr = r, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
    }

    fn toFailure(_: *anyopaque, _: Allocator, _: *const converter.Context, _: ?anyerror, f: failure_v1.Failure) error{OutOfMemory}!failure_v1.Failure {
        return f;
    }

    fn fromFailure(ptr: *anyopaque, _: Allocator, context: *const converter.Context, f: failure_v1.Failure) error{OutOfMemory}!failure_v1.Failure {
        const r: *RecordingFailureConverter = @ptrCast(@alignCast(ptr));
        try r.seen.append(r.arena, try contextLabel(r.arena, context));
        return f;
    }
};

fn withEncoding(arena: Allocator, p: converter.Payload, encoding: []const u8) error{OutOfMemory}!converter.Payload {
    var out: converter.Payload = .{ .data = p.data };
    try out.metadata.append(arena, .{ .key = "encoding", .value = encoding });
    return out;
}

/// The JSON string `text` as a payload a codec for the endpoint must decode (`nexus`) or as
/// a plain one.
fn stringPayload(arena: Allocator, text: []const u8, nexus_encoded: bool) !converter.Payload {
    const p = try converter.toPayload(arena, text);
    return if (nexus_encoded) withEncoding(arena, p, "binary/nexus") else p;
}

/// An application failure whose message is in its encoded attributes, which are encoded for
/// the endpoint (`nexus`) or plain.
fn encodedFailure(arena: Allocator, message: []const u8, nexus_encoded: bool) !failure_v1.Failure {
    var f: failure_v1.Failure = .{ .message = message, .failure_info = .{ .application_failure_info = .{} } };
    try failure_mod.encodeAttributes(failure_v1.Failure, &f, arena);
    if (nexus_encoded) f.encoded_attributes = try withEncoding(arena, f.encoded_attributes.?, "binary/nexus");
    return f;
}

const caller_context: proto.temporal.api.nexus.v1.PropagatedSerializationContext = .{ .endpoint = "caller-ep", .service = "caller-svc", .operation = "caller-op" };

const NexusReadFixture = struct {
    arena_state: std.heap.ArenaAllocator,
    codec: NexusEndpointCodec,
    failures: RecordingFailureConverter,
    codecs: [1]converter.PayloadCodec,
    client: Client,
    server: Server,

    fn init(f: *NexusReadFixture, answers: []const Answer) !void {
        f.arena_state = .init(testing.allocator);
        errdefer f.arena_state.deinit();
        const a = f.arena_state.allocator();
        f.codec = .{ .arena = a, .endpoint = caller_context.endpoint };
        f.failures = .{ .arena = a };
        f.codecs = .{f.codec.codec()};
        f.client = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .codecs = &f.codecs, .failure_converter = f.failures.converter_() });
        errdefer f.client.close();
        f.server = .{ .answers = answers };
        try connectToServer(&f.client, &f.server);
    }

    fn deinit(f: *NexusReadFixture) void {
        f.client.close();
        f.arena_state.deinit();
    }
};

fn updateOutcome(arena: Allocator, success: bool, nexus_encoded: bool) !proto.temporal.api.update.v1.Outcome {
    if (!success) return .{ .value = .{ .failure = try encodedFailure(arena, "update failed", nexus_encoded) } };
    var payloads: common.Payloads = .{};
    try payloads.payloads.append(arena, try stringPayload(arena, "done", nexus_encoded));
    return .{ .value = .{ .success = payloads } };
}

fn updateResponse(arena: Allocator, success: bool, propagated: bool) !wfs.UpdateWorkflowExecutionResponse {
    return .{
        .update_ref = .{ .workflow_execution = .{ .workflow_id = "wf-u", .run_id = "run-1" }, .update_id = "upd-1" },
        .outcome = try updateOutcome(arena, success, propagated),
        .stage = .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
        .propagated_nexus_serialization_context = if (propagated) caller_context else null,
    };
}

fn pollUpdateAnswer(arena: Allocator, success: bool, propagated: bool) !Answer {
    return .{ .rpc = "PollWorkflowExecutionUpdate", .proto = try encodeMessage(arena, wfs.PollWorkflowExecutionUpdateResponse{
        .outcome = try updateOutcome(arena, success, propagated),
        .stage = .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
        .propagated_nexus_serialization_context = if (propagated) caller_context else null,
    }) };
}

fn multiOperationAnswer(arena: Allocator, success: bool, propagated: bool) !Answer {
    var response: wfs.ExecuteMultiOperationResponse = .{};
    try response.responses.append(arena, .{ .response = .{ .start_workflow = .{ .run_id = "run-1", .started = true } } });
    try response.responses.append(arena, .{ .response = .{ .update_workflow = try updateResponse(arena, success, propagated) } });
    return .{ .rpc = "ExecuteMultiOperation", .proto = try encodeMessage(arena, response) };
}

fn pollActivityAnswer(arena: Allocator, success: bool, propagated: bool) !Answer {
    const outcome: proto.temporal.api.activity.v1.ActivityExecutionOutcome = if (success) blk: {
        var payloads: common.Payloads = .{};
        try payloads.payloads.append(arena, try stringPayload(arena, "done", propagated));
        break :blk .{ .value = .{ .result = payloads } };
    } else .{ .value = .{ .failure = try encodedFailure(arena, "activity failed", propagated) } };
    return .{ .rpc = "PollActivityExecution", .proto = try encodeMessage(arena, wfs.PollActivityExecutionResponse{
        .run_id = "act-run",
        .outcome = outcome,
        .propagated_nexus_serialization_context = if (propagated) caller_context else null,
    }) };
}

test "describeWorkflow decodes a pending Nexus operation's last failures with the operation's context, and the rest with the workflow's" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var memo: common.Memo = .{};
    try memo.fields.append(a, .{ .key = "note", .value = try stringPayload(a, "memo", false) });
    var response: wfs.DescribeWorkflowExecutionResponse = .{ .workflow_execution_info = .{
        .execution = .{ .workflow_id = "wf-d", .run_id = "run-1" },
        .status = .WORKFLOW_EXECUTION_STATUS_RUNNING,
        .memo = memo,
    } };
    try response.pending_nexus_operations.append(a, .{ .endpoint = nexus_system.endpoint, .service = "s", .operation = "o", .last_attempt_failure = try encodedFailure(a, "system failed", false) });
    try response.pending_nexus_operations.append(a, .{
        .endpoint = caller_context.endpoint,
        .service = caller_context.service,
        .operation = caller_context.operation,
        .last_attempt_failure = try encodedFailure(a, "start failed", true),
        .cancellation_info = .{ .last_attempt_failure = try encodedFailure(a, "cancel failed", true) },
    });
    const answers = [_]Answer{.{ .rpc = describe_rpc, .proto = try encodeMessage(a, response) }};
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    const d = try f.client.describeWorkflow(a, "wf-d", "run-1");
    const ops = d.raw.pending_nexus_operations.items;
    try testing.expectEqual(@as(usize, 2), ops.len);
    try testing.expectEqualStrings(nexus_system.endpoint, ops[0].endpoint);
    try testing.expectEqualStrings("system failed", ops[0].last_attempt_failure.?.message);
    try testing.expectEqualStrings(caller_context.endpoint, ops[1].endpoint);
    try testing.expectEqualStrings("start failed", ops[1].last_attempt_failure.?.message);
    try testing.expect(ops[1].last_attempt_failure.?.encoded_attributes == null);
    try testing.expectEqualStrings("cancel failed", ops[1].cancellation_info.?.last_attempt_failure.?.message);
    try testing.expectEqualStrings("memo", (try d.memoValue([]const u8, a, "note")).?);
    // Each payload is decoded once: the operation's two with its context, the system
    // operation's and the memo with the workflow's.
    try testing.expectEqual(@as(usize, 2), f.codec.count("nexus=caller-ep"));
    try testing.expectEqual(@as(usize, 2), f.codec.count("wf=wf-d"));
    try testing.expectEqual(@as(usize, 4), f.codec.seen.items.len);
}

test "describeWorkflow lifts the run's versioning behavior and deployment version, ignoring the deprecated fields" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const execution: common.WorkflowExecution = .{ .workflow_id = "wf-v", .run_id = "run-1" };
    const versioned: wfs.DescribeWorkflowExecutionResponse = .{ .workflow_execution_info = .{ .execution = execution, .versioning_info = .{
        .behavior = .VERSIONING_BEHAVIOR_PINNED,
        .deployment_version = .{ .deployment_name = "shop", .build_id = "b2" },
        .version = "shop.b1",
        .deployment = .{ .series_name = "old", .build_id = "b0" },
    } } };
    // A behavior this SDK has no name for, and a version with no build ID.
    const unknown: wfs.DescribeWorkflowExecutionResponse = .{ .workflow_execution_info = .{ .execution = execution, .versioning_info = .{
        .behavior = @fromBackingInt(7),
        .deployment_version = .{ .deployment_name = "shop", .build_id = "" },
        .version = "shop.b1",
    } } };
    const unversioned: wfs.DescribeWorkflowExecutionResponse = .{ .workflow_execution_info = .{ .execution = execution } };
    const answers = [_]Answer{
        .{ .rpc = describe_rpc, .proto = try encodeMessage(a, versioned) },
        .{ .rpc = describe_rpc, .proto = try encodeMessage(a, unknown) },
        .{ .rpc = describe_rpc, .proto = try encodeMessage(a, unversioned) },
    };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    const d = try f.client.describeWorkflow(a, "wf-v", "run-1");
    try testing.expectEqual(workflow.VersioningBehavior.pinned, d.versioning_behavior);
    try testing.expectEqualStrings("shop", d.deployment_version.?.deployment_name);
    try testing.expectEqualStrings("b2", d.deployment_version.?.build_id);
    for (0..2) |_| {
        const none = try f.client.describeWorkflow(a, "wf-v", "run-1");
        try testing.expectEqual(workflow.VersioningBehavior.unspecified, none.versioning_behavior);
        try testing.expectEqual(@as(?deployment.Version, null), none.deployment_version);
    }
}

test "an update handle from updateWorkflowByName decodes its result and failure with the propagated Nexus context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{
        .{ .rpc = "UpdateWorkflowExecution", .proto = try encodeMessage(a, try updateResponse(a, true, true)) },
        .{ .rpc = "UpdateWorkflowExecution", .proto = try encodeMessage(a, try updateResponse(a, false, true)) },
    };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var ok = try f.client.updateWorkflowByName([]const u8, "upd", "wf-u", "run-1", .{}, .{});
    defer ok.deinit();
    try testing.expectEqualStrings(caller_context.operation, ok.outcome_nexus_context.?.operation);
    try testing.expectEqualStrings("done", try ok.get(a));

    var failed = try f.client.updateWorkflowByName([]const u8, "upd", "wf-u", "run-1", .{}, .{});
    defer failed.deinit();
    try testing.expectError(error.UpdateFailed, failed.get(a));
    try testing.expectEqualStrings("update failed", failed.failure().?.message);
    try testing.expectEqual(@as(usize, 1), f.failures.seen.items.len);
    try testing.expectEqualStrings("nexus=caller-ep", f.failures.seen.items[0]);
}

test "an update handle from getWorkflowUpdateHandle decodes a polled result and failure with the propagated Nexus context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{ try pollUpdateAnswer(a, true, true), try pollUpdateAnswer(a, false, true) };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var ok = try f.client.getWorkflowUpdateHandle([]const u8, "wf-u", "run-1", "upd-1");
    defer ok.deinit();
    try testing.expect(ok.outcome_nexus_context == null);
    try testing.expectEqualStrings("done", try ok.get(a));

    var failed = try f.client.getWorkflowUpdateHandle([]const u8, "wf-u", "run-1", "upd-1");
    defer failed.deinit();
    try testing.expectError(error.UpdateFailed, failed.get(a));
    try testing.expectEqualStrings("update failed", failed.failure().?.message);
    try testing.expectEqualStrings("nexus=caller-ep", f.failures.seen.items[0]);
}

test "an update-with-start handle decodes its result and failure with the propagated Nexus context of the update's response" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{ try multiOperationAnswer(a, true, true), try multiOperationAnswer(a, false, true) };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();
    const start: client_mod.StartWorkflowOptions = .{ .id = "wf-u", .task_queue = "tq", .id_conflict_policy = .use_existing };

    var ok = try f.client.updateWithStartWorkflowByName([]const u8, "Wf", start, .{}, "upd", .{}, .{});
    defer ok.deinit();
    try testing.expectEqualStrings("done", try ok.get(a));

    var failed = try f.client.updateWithStartWorkflowByName([]const u8, "Wf", start, .{}, "upd", .{}, .{});
    defer failed.deinit();
    try testing.expectError(error.UpdateFailed, failed.get(a));
    try testing.expectEqualStrings("update failed", failed.failure().?.message);
    try testing.expectEqualStrings("nexus=caller-ep", f.failures.seen.items[0]);
}

test "a standalone activity handle decodes its result and failure with the propagated Nexus context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{ try pollActivityAnswer(a, true, true), try pollActivityAnswer(a, false, true) };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var ok = try f.client.getActivityHandle([]const u8, "act-1", "");
    defer ok.deinit();
    try testing.expectEqualStrings("done", try ok.get(a));

    var failed = try f.client.getActivityHandle([]const u8, "act-1", "");
    defer failed.deinit();
    try testing.expectError(error.ActivityFailed, failed.get(a));
    try testing.expectEqualStrings("activity failed", failed.failure().?.message);
    try testing.expectEqualStrings("nexus=caller-ep", f.failures.seen.items[0]);
}

test "update and standalone activity handles decode with the workflow's or activity's context when the server sends no propagated Nexus context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{
        .{ .rpc = "UpdateWorkflowExecution", .proto = try encodeMessage(a, try updateResponse(a, true, false)) },
        try pollUpdateAnswer(a, false, false),
        try multiOperationAnswer(a, true, false),
        try pollActivityAnswer(a, true, false),
        try pollActivityAnswer(a, false, false),
    };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var updated = try f.client.updateWorkflowByName([]const u8, "upd", "wf-u", "run-1", .{}, .{});
    defer updated.deinit();
    try testing.expect(updated.outcome_nexus_context == null);
    try testing.expectEqualStrings("done", try updated.get(a));

    var polled = try f.client.getWorkflowUpdateHandle([]const u8, "wf-u", "run-1", "upd-1");
    defer polled.deinit();
    try testing.expectError(error.UpdateFailed, polled.get(a));
    try testing.expectEqualStrings("update failed", polled.failure().?.message);

    var with_start = try f.client.updateWithStartWorkflowByName([]const u8, "Wf", .{ .id = "wf-u", .task_queue = "tq", .id_conflict_policy = .use_existing }, .{}, "upd", .{}, .{});
    defer with_start.deinit();
    try testing.expectEqualStrings("done", try with_start.get(a));

    var activity = try f.client.getActivityHandle([]const u8, "act-1", "");
    defer activity.deinit();
    try testing.expectEqualStrings("done", try activity.get(a));
    var failed_activity = try f.client.getActivityHandle([]const u8, "act-1", "");
    defer failed_activity.deinit();
    try testing.expectError(error.ActivityFailed, failed_activity.get(a));

    // Five payloads, none decoded with a Nexus context. (A polled update's codec context
    // names no workflow: its request names it only inside `update_ref`.)
    try testing.expectEqual(@as(usize, 5), f.codec.seen.items.len);
    for (f.codec.seen.items) |label| try testing.expect(!std.mem.startsWith(u8, label, "nexus="));
    try testing.expectEqual(@as(usize, 2), f.codec.count("wf=wf-u"));
    try testing.expectEqual(@as(usize, 2), f.codec.count("act=act-1"));
    try testing.expectEqual(@as(usize, 2), f.failures.seen.items.len);
    try testing.expectEqualStrings("wf=wf-u", f.failures.seen.items[0]);
    try testing.expectEqualStrings("act=act-1", f.failures.seen.items[1]);
}

/// A string the payload converter decodes with a context hook, recording the context's
/// label (`contextLabel`) beside it.
const LabeledText = struct {
    text: []const u8,
    label: []const u8,

    pub fn toPayloadWithContext(v: LabeledText, arena: Allocator, _: *const converter.Context) error{OutOfMemory}!converter.Payload {
        return converter.toPayload(arena, v.text);
    }

    pub fn fromPayloadWithContext(arena: Allocator, context: *const converter.Context, p: converter.Payload) converter.DecodeError!LabeledText {
        return .{ .text = try converter.fromPayload([]const u8, arena, p), .label = try contextLabel(arena, context) };
    }
};

fn describeActivityAnswer(arena: Allocator, propagated: bool) !Answer {
    var details: common.Payloads = .{};
    try details.payloads.append(arena, try stringPayload(arena, "halfway", propagated));
    // The summary is the starter's, encoded with the activity's context either way.
    const info: proto.temporal.api.activity.v1.ActivityExecutionInfo = .{
        .activity_id = "act-1",
        .run_id = "act-run",
        .activity_type = .{ .name = "Act" },
        .heartbeat_details = details,
        .last_failure = try encodedFailure(arena, "attempt failed", propagated),
        .user_metadata = .{ .summary = try stringPayload(arena, "the summary", false) },
        .propagated_nexus_serialization_context = if (propagated) caller_context else null,
    };
    return .{ .rpc = "DescribeActivityExecution", .proto = try encodeMessage(arena, wfs.DescribeActivityExecutionResponse{ .info = info }) };
}

test "ActivityHandle.describe decodes the heartbeat details and last failure of a Nexus-started activity with the propagated Nexus context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{try describeActivityAnswer(a, true)};
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var h = try f.client.getActivityHandle([]const u8, "act-1", "");
    defer h.deinit();
    const d = try h.describe(a);
    const n = d.heartbeat_details.context.nexus.?;
    try testing.expectEqualStrings(caller_context.endpoint, n.endpoint);
    try testing.expectEqualStrings(caller_context.service, n.service);
    try testing.expectEqualStrings(caller_context.operation, n.operation);
    try testing.expectEqualStrings("", d.heartbeat_details.context.activity_id);
    const progress = try d.heartbeat_details.get(LabeledText, a, 0);
    try testing.expectEqualStrings("halfway", progress.text);
    try testing.expectEqualStrings("nexus=caller-ep", progress.label);
    try testing.expectEqualStrings("attempt failed", d.raw.last_failure.?.message);
    try testing.expectEqualStrings("the summary", d.summary);
    // The details and the failure's attributes with the Nexus context, the summary with the
    // activity's; the failure converter saw the failure with the Nexus context.
    try testing.expectEqual(@as(usize, 2), f.codec.count("nexus=caller-ep"));
    try testing.expectEqual(@as(usize, 1), f.codec.count("act=act-1"));
    try testing.expectEqual(@as(usize, 3), f.codec.seen.items.len);
    try testing.expectEqual(@as(usize, 1), f.failures.seen.items.len);
    try testing.expectEqualStrings("nexus=caller-ep", f.failures.seen.items[0]);
}

test "ActivityHandle.describe decodes with the activity's context when the server sends no propagated Nexus context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{try describeActivityAnswer(a, false)};
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var h = try f.client.getActivityHandle([]const u8, "act-1", "");
    defer h.deinit();
    const d = try h.describe(a);
    try testing.expect(d.heartbeat_details.context.nexus == null);
    try testing.expectEqualStrings("act-1", d.heartbeat_details.context.activity_id);
    try testing.expectEqualStrings("Act", d.heartbeat_details.context.activity_type);
    const progress = try d.heartbeat_details.get(LabeledText, a, 0);
    try testing.expectEqualStrings("halfway", progress.text);
    try testing.expectEqualStrings("act=act-1", progress.label);
    try testing.expectEqualStrings("attempt failed", d.raw.last_failure.?.message);
    try testing.expectEqualStrings("the summary", d.summary);
    try testing.expectEqual(@as(usize, 3), f.codec.count("act=act-1"));
    try testing.expectEqual(@as(usize, 3), f.codec.seen.items.len);
    try testing.expectEqual(@as(usize, 1), f.failures.seen.items.len);
    try testing.expectEqualStrings("act=act-1", f.failures.seen.items[0]);
}

fn pollNexusOperationAnswer(arena: Allocator, success: bool, nexus_encoded: bool, propagated: ?proto.temporal.api.nexus.v1.PropagatedSerializationContext) !Answer {
    const Response = wfs.PollNexusOperationExecutionResponse;
    const outcome: Response.outcome_union = if (success)
        .{ .result = try stringPayload(arena, "done", nexus_encoded) }
    else
        .{ .failure = try encodedFailure(arena, "operation failed", nexus_encoded) };
    return .{ .rpc = "PollNexusOperationExecution", .proto = try encodeMessage(arena, Response{
        .run_id = "op-run",
        .wait_stage = .NEXUS_OPERATION_WAIT_STAGE_CLOSED,
        .outcome = outcome,
        .propagated_nexus_serialization_context = propagated,
    }) };
}

fn startNexusOperationAnswer(arena: Allocator) !Answer {
    return .{ .rpc = "StartNexusOperationExecution", .proto = try encodeMessage(arena, wfs.StartNexusOperationExecutionResponse{ .run_id = "op-run", .started = true }) };
}

test "NexusOperationHandle.get decodes its result and failure with the propagated Nexus context the server sends" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{
        try pollNexusOperationAnswer(a, true, true, caller_context),
        try pollNexusOperationAnswer(a, false, true, caller_context),
        try startNexusOperationAnswer(a),
        try pollNexusOperationAnswer(a, true, true, caller_context),
    };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var ok = try f.client.getNexusOperationHandle(LabeledText, "op-1", "");
    defer ok.deinit();
    try testing.expect(ok.nexus_context == null);
    const result = try ok.get(a);
    try testing.expectEqualStrings("done", result.text);
    try testing.expectEqualStrings("nexus=caller-ep", result.label);

    var failed = try f.client.getNexusOperationHandle([]const u8, "op-1", "");
    defer failed.deinit();
    try testing.expectError(error.NexusOperationFailed, failed.get(a));
    try testing.expectEqualStrings("operation failed", failed.failure().?.message);
    try testing.expectEqualStrings("nexus=caller-ep", f.failures.seen.items[0]);

    // The response's context wins over the names the handle has from the start.
    var started = try f.client.executeNexusOperationByName([]const u8, "other-svc", "other-op", .{ .endpoint = "other-ep", .id = "op-2" }, "input");
    defer started.deinit();
    try testing.expectEqualStrings("other-ep", started.nexus_context.?.endpoint);
    try testing.expectEqualStrings("done", try started.get(a));
    try testing.expectEqual(@as(usize, 3), f.codec.count("nexus=caller-ep"));
    try testing.expectEqual(@as(usize, 3), f.codec.seen.items.len);
}

test "NexusOperationHandle.get from executeNexusOperation decodes with the start's endpoint, service and operation when the server sends no context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{
        try startNexusOperationAnswer(a),
        try pollNexusOperationAnswer(a, true, true, null),
        try startNexusOperationAnswer(a),
        try pollNexusOperationAnswer(a, false, true, null),
    };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();
    const options: client_mod.StartNexusOperationOptions = .{ .endpoint = caller_context.endpoint, .id = "op-1" };

    var ok = try f.client.executeNexusOperationByName(LabeledText, caller_context.service, caller_context.operation, options, "input");
    defer ok.deinit();
    const n = ok.nexus_context.?;
    try testing.expectEqualStrings(caller_context.endpoint, n.endpoint);
    try testing.expectEqualStrings(caller_context.service, n.service);
    try testing.expectEqualStrings(caller_context.operation, n.operation);
    const result = try ok.get(a);
    try testing.expectEqualStrings("done", result.text);
    try testing.expectEqualStrings("nexus=caller-ep", result.label);

    var failed = try f.client.executeNexusOperationByName([]const u8, caller_context.service, caller_context.operation, options, "input");
    defer failed.deinit();
    try testing.expectError(error.NexusOperationFailed, failed.get(a));
    try testing.expectEqualStrings("operation failed", failed.failure().?.message);
    try testing.expectEqual(@as(usize, 1), f.failures.seen.items.len);
    try testing.expectEqualStrings("nexus=caller-ep", f.failures.seen.items[0]);
    try testing.expectEqual(@as(usize, 2), f.codec.count("nexus=caller-ep"));
}

test "NexusOperationHandle.get decodes with the namespace alone when neither the server nor the handle has a Nexus context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{
        try pollNexusOperationAnswer(a, true, false, null),
        try pollNexusOperationAnswer(a, false, false, null),
        try startNexusOperationAnswer(a),
        try pollNexusOperationAnswer(a, true, false, null),
    };
    var f: NexusReadFixture = undefined;
    try f.init(&answers);
    defer f.deinit();

    var ok = try f.client.getNexusOperationHandle(LabeledText, "op-1", "");
    defer ok.deinit();
    const result = try ok.get(a);
    try testing.expectEqualStrings("done", result.text);
    try testing.expectEqualStrings("wf=", result.label);

    var failed = try f.client.getNexusOperationHandle([]const u8, "op-1", "");
    defer failed.deinit();
    try testing.expectError(error.NexusOperationFailed, failed.get(a));
    try testing.expectEqualStrings("operation failed", failed.failure().?.message);

    // An operation on the system endpoint is the SDK's own and keeps no Nexus context.
    var system = try f.client.executeNexusOperationByName([]const u8, "s", "o", .{ .endpoint = nexus_system.endpoint, .id = "op-2" }, "input");
    defer system.deinit();
    try testing.expect(system.nexus_context == null);
    try testing.expectEqualStrings("done", try system.get(a));

    try testing.expectEqual(@as(usize, 3), f.codec.seen.items.len);
    for (f.codec.seen.items) |label| try testing.expectEqualStrings("wf=", label);
    try testing.expectEqual(@as(usize, 1), f.failures.seen.items.len);
    try testing.expectEqualStrings("wf=", f.failures.seen.items[0]);
}

/// A codec that records, per payload, `encode <label>` or `decode <label>`, where the label is
/// `nexusContextLabel`'s, and returns the payloads unchanged.
const NexusStartContextCodec = struct {
    arena: Allocator,
    seen: std.ArrayList([]const u8) = .empty,

    fn codec(r: *NexusStartContextCodec) converter.PayloadCodec {
        return .{ .ptr = r, .vtable = &.{ .encodeWithContext = encode, .decodeWithContext = decode } };
    }

    fn encode(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return record(@ptrCast(@alignCast(ptr)), "encode", arena, context, payloads);
    }

    fn decode(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return record(@ptrCast(@alignCast(ptr)), "decode", arena, context, payloads);
    }

    fn record(r: *NexusStartContextCodec, direction: []const u8, arena: Allocator, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        for (payloads) |_| try r.seen.append(r.arena, try r.arena.print("{s} {s}", .{ direction, try nexusContextLabel(r.arena, context) }));
        return arena.dupe(converter.Payload, payloads);
    }
};

/// `nexus=<endpoint>/<service>/<operation>` for a context with a Nexus context, `no-nexus`
/// for one without.
fn nexusContextLabel(arena: Allocator, context: *const converter.Context) error{OutOfMemory}![]const u8 {
    const n = context.nexus orelse return "no-nexus";
    return arena.print("nexus={s}/{s}/{s}", .{ n.endpoint, n.service, n.operation });
}

/// A value whose payload is the string `nexusContextLabel` gives for the context its hook was
/// called with.
const NexusContextTagged = struct {
    pub fn toPayloadWithContext(_: NexusContextTagged, a: Allocator, context: *const converter.Context) error{OutOfMemory}!converter.Payload {
        return converter.toPayload(a, try nexusContextLabel(a, context));
    }

    pub fn fromPayloadWithContext(_: Allocator, _: *const converter.Context, _: converter.Payload) converter.DecodeError!NexusContextTagged {
        return .{};
    }
};

fn expectAllSeen(expected: []const u8, count: usize, seen: []const []const u8) !void {
    try testing.expectEqual(count, seen.len);
    for (seen) |label| try testing.expectEqualStrings(expected, label);
}

test "executeNexusOperation encodes its input and summary with the operation's Nexus context" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{ try startNexusOperationAnswer(a), try startNexusOperationAnswer(a) };
    var codec: NexusStartContextCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{codec.codec()};
    var r: Recorded = undefined;
    try r.startWithCodecs(&answers, &codecs);
    defer r.deinit();

    var handle = try r.client.executeNexusOperationByName(void, "svc", "op", .{ .endpoint = "ep", .id = "op-1", .summary = "s" }, NexusContextTagged{});
    defer handle.deinit();
    const request = try r.request(wfs.StartNexusOperationExecutionRequest, a, 0);
    try testing.expectEqualStrings("nexus=ep/svc/op", try converter.fromPayload([]const u8, a, request.input.?));
    try testing.expectEqualStrings("s", try converter.fromPayload([]const u8, a, request.user_metadata.?.summary.?));
    try expectAllSeen("encode nexus=ep/svc/op", 2, codec.seen.items);
    try testing.expectEqualStrings("ep", handle.nexus_context.?.endpoint);

    codec.seen.clearRetainingCapacity();
    var typed = try r.client.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{ .endpoint = "typed-ep", .id = "op-2" }, "hello");
    defer typed.deinit();
    try expectAllSeen("encode nexus=typed-ep/zig-client-standalone-service/echo", 1, codec.seen.items);
}

test "executeNexusOperation on the system endpoint encodes its input and summary without a Nexus context" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{try startNexusOperationAnswer(a)};
    var codec: NexusStartContextCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{codec.codec()};
    var r: Recorded = undefined;
    try r.startWithCodecs(&answers, &codecs);
    defer r.deinit();

    var handle = try r.client.executeNexusOperationByName(void, "svc", "op", .{ .endpoint = nexus_system.endpoint, .id = "op-1", .summary = "s" }, NexusContextTagged{});
    defer handle.deinit();
    const request = try r.request(wfs.StartNexusOperationExecutionRequest, a, 0);
    try testing.expectEqualStrings("no-nexus", try converter.fromPayload([]const u8, a, request.input.?));
    try expectAllSeen("encode no-nexus", 2, codec.seen.items);
    try testing.expect(handle.nexus_context == null);
}

fn describeNexusAnswerAt(arena: Allocator, endpoint: []const u8) !Answer {
    return .{ .rpc = "DescribeNexusOperationExecution", .proto = try encodeMessage(arena, wfs.DescribeNexusOperationExecutionResponse{ .run_id = "run-1", .info = .{
        .operation_id = "op-1",
        .run_id = "run-1",
        .endpoint = endpoint,
        .service = "svc",
        .operation = "op",
        .status = .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
        .user_metadata = .{ .summary = try converter.toPayload(arena, "s") },
    } }) };
}

test "NexusOperationHandle.describe decodes the record with the operation's Nexus context, and without one for the system endpoint or none" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const answers = [_]Answer{
        try describeNexusAnswerAt(a, "ep"),
        try describeNexusAnswerAt(a, nexus_system.endpoint),
        try describeNexusAnswerAt(a, ""),
    };
    var codec: NexusStartContextCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{codec.codec()};
    var r: Recorded = undefined;
    try r.startWithCodecs(&answers, &codecs);
    defer r.deinit();
    // A handle with no names of its own: the context comes from the record.
    var handle = try r.client.getNexusOperationHandle(void, "op-1", "");
    defer handle.deinit();

    const described = try handle.describe(a);
    try testing.expectEqualStrings("s", described.summary);
    try expectAllSeen("decode nexus=ep/svc/op", 1, codec.seen.items);

    codec.seen.clearRetainingCapacity();
    _ = try handle.describe(a);
    try expectAllSeen("decode no-nexus", 1, codec.seen.items);

    codec.seen.clearRetainingCapacity();
    _ = try handle.describe(a);
    try expectAllSeen("decode no-nexus", 1, codec.seen.items);
}

// ---------------------------------------------------------------- reset retries

/// Resets wf-reset through a client view with `rpc_options` against `answers` and returns
/// the new run's ID, with how many calls the server answered.
fn resetAgainst(arena: Allocator, answers: []const Answer, rpc_options: client_mod.RpcOptions) !struct { result: client_mod.ResetError![]const u8, calls: usize } {
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = answers };
    try connectToServer(&c, &server);
    var view = try c.withRpcOptions(rpc_options);
    defer view.close();
    const result = view.resetWorkflow(arena, "wf-reset", "run-1", .{ .workflow_task_finish_event_id = 3 });
    return .{ .result = result, .calls = server.callCount() };
}

test "a reset is sent again after RESOURCE_EXHAUSTED, and once after DEADLINE_EXCEEDED, UNAVAILABLE or a response too large" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const reset_ok: Answer = .{ .rpc = reset_rpc, .proto = try encodeMessage(a, wfs.ResetWorkflowExecutionResponse{ .run_id = "run-2" }) };

    // The retry after the server's rate limiting waits sdk-core's throttle delay, about 1 s.
    const throttled = try resetAgainst(a, &.{ .{ .rpc = reset_rpc, .proto = "", .status_code = 8, .message = "namespace rate limit exceeded" }, reset_ok }, .{});
    try testing.expectEqualStrings("run-2", try throttled.result);
    try testing.expectEqual(@as(usize, 2), throttled.calls);

    for ([_]Answer{
        .{ .rpc = reset_rpc, .proto = "", .status_code = 4, .message = "context deadline exceeded" },
        .{ .rpc = reset_rpc, .proto = "", .status_code = 14, .message = "connection reset by peer" },
        .{ .rpc = reset_rpc, .proto = "", .status_code = 8, .message = "grpc: received message larger than max (5000 vs. 4000)" },
    }) |failure| {
        const once = try resetAgainst(a, &.{ failure, reset_ok }, .{});
        try testing.expectError(error.RpcFailed, once.result);
        try testing.expectEqual(@as(usize, 1), once.calls);
    }

    // `retry = true` doesn't make a reset retry UNAVAILABLE; `retry = false` stops the
    // RESOURCE_EXHAUSTED retry.
    const forced = try resetAgainst(a, &.{ .{ .rpc = reset_rpc, .proto = "", .status_code = 14, .message = "unavailable" }, reset_ok }, .{ .retry = true });
    try testing.expectError(error.RpcFailed, forced.result);
    try testing.expectEqual(@as(usize, 1), forced.calls);
    const unretried = try resetAgainst(a, &.{ .{ .rpc = reset_rpc, .proto = "", .status_code = 8, .message = "namespace rate limit exceeded" }, reset_ok }, .{ .retry = false });
    try testing.expectError(error.RpcFailed, unretried.result);
    try testing.expectEqual(@as(usize, 1), unretried.calls);
}

test "a call other than a reset is still retried by sdk-core after UNAVAILABLE" {
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = &.{
        .{ .rpc = "TerminateWorkflowExecution", .proto = "", .status_code = 14, .message = "unavailable" },
        .{ .rpc = "TerminateWorkflowExecution", .proto = "" },
    } };
    try connectToServer(&c, &server);
    try c.terminateWorkflow("wf-reset", "run-1", "done");
    try testing.expectEqual(@as(usize, 2), server.callCount());
}

test "callService sends a reset once after UNAVAILABLE through a view with retry = true" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const reset_ok: Answer = .{ .rpc = reset_rpc, .proto = try encodeMessage(a, wfs.ResetWorkflowExecutionResponse{ .run_id = "run-2" }) };
    var c = try initClient();
    defer c.close();
    var server: Server = .{ .answers = &.{ .{ .rpc = reset_rpc, .proto = "", .status_code = 14, .message = "connection reset by peer" }, reset_ok } };
    try connectToServer(&c, &server);
    var view = try c.withRpcOptions(.{ .retry = true });
    defer view.close();
    var failure: ?client_mod.RpcFailure = null;
    const result = view.callService(.workflow, reset_rpc, a, .{ .namespace = "default", .workflow_execution = .{ .workflow_id = "wf-reset", .run_id = "run-1" }, .workflow_task_finish_event_id = 3 }, &failure);
    // README: "A workflow reset is retried only after RESOURCE_EXHAUSTED, even with
    // `retry = true`": the server may have applied the first attempt.
    try testing.expectEqual(@as(usize, 1), server.callCount());
    try testing.expect(std.meta.isError(result));
}

// ---------------------------------------------------------------- legacy build-ID versioning

const legacy_versioning_args = [_][]const u8{
    "--dynamic-config-value", "frontend.workerVersioningDataAPIs=true",
    "--dynamic-config-value", "frontend.workerVersioningWorkflowAPIs=true",
};

const legacy_versioning_disabled_args = [_][]const u8{
    "--dynamic-config-value", "frontend.workerVersioningDataAPIs=false",
    "--dynamic-config-value", "frontend.workerVersioningWorkflowAPIs=false",
};

fn expectBuildIdStrings(expected: []const []const u8, actual: []const []const u8) !void {
    try testing.expectEqual(expected.len, actual.len);
    for (expected, actual) |e, a| try testing.expectEqualStrings(e, a);
}

// zlinter-disable-next-line no_deprecated - test helper for deprecated legacy build-ID task reachability API
fn containsReachability(list: []const client_mod.TaskReachability, want: client_mod.TaskReachability) bool {
    for (list) |r| if (r == want) return true;
    return false;
}

test "build-ID compatibility and task reachability reject invalid options locally without sending an RPC" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .logger = recorder.sink(),
    });
    defer c.close();
    var server: Server = .{ .answers = &.{} };
    try connectToServer(&c, &server);
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // UpdateWorkerBuildIdCompatibility: empty task queue or empty build ID in any operation.
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("", .{ .add_new_default_set = "1.0" }));
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("tq", .{ .add_new_default_set = "" }));
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("tq", .{ .add_new_compatible = .{ .new_build_id = "", .existing_compatible_build_id = "1.0" } }));
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("tq", .{ .add_new_compatible = .{ .new_build_id = "1.1", .existing_compatible_build_id = "" } }));
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("tq", .{ .promote_set_by_build_id = "" }));
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("tq", .{ .promote_build_id_within_set = "" }));
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("tq", .{ .merge_sets = .{ .primary_set_build_id = "", .secondary_set_build_id = "1.0" } }));
    try testing.expectError(error.InvalidOptions, c.updateWorkerBuildIdCompatibility("tq", .{ .merge_sets = .{ .primary_set_build_id = "2.0", .secondary_set_build_id = "" } }));

    // GetWorkerBuildIdCompatibility: empty task queue.
    try testing.expectError(error.InvalidOptions, c.getWorkerBuildIdCompatibility(a, "", .{}));

    // GetWorkerTaskReachability: empty build_ids, empty task queue entry, or "" build ID with empty task_queues.
    try testing.expectError(error.InvalidOptions, c.getWorkerTaskReachability(a, .{ .build_ids = &.{} }));
    try testing.expectError(error.InvalidOptions, c.getWorkerTaskReachability(a, .{ .build_ids = &.{"1.0"}, .task_queues = &.{ "tq", "" } }));
    try testing.expectError(error.InvalidOptions, c.getWorkerTaskReachability(a, .{ .build_ids = &.{""} }));
    try testing.expectError(error.InvalidOptions, c.getWorkerTaskReachability(a, .{ .build_ids = &.{ "1.0", "" }, .task_queues = &.{} }));

    try testing.expectEqual(@as(usize, 0), server.callCount());
    const records = try recorder.records(a);
    try testing.expectEqual(@as(usize, 13), records.len);
    for (records) |rec| try testing.expectEqual(std.log.Level.warn, rec.level);
}

test "build-ID compatibility and task reachability encode requests, lift responses, and go through interceptors, withRpcOptions, and forNamespace" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const tq_pb = proto.temporal.api.taskqueue.v1;

    // Build preset GetWorkerBuildIdCompatibility response (two sets, oldest to newest) and
    // an empty-default-set response.
    var compat_resp: wfs.GetWorkerBuildIdCompatibilityResponse = .{};
    var set0: tq_pb.CompatibleVersionSet = .{};
    try set0.build_ids.appendSlice(a, &.{ "1.0", "1.1" });
    var set1: tq_pb.CompatibleVersionSet = .{};
    try set1.build_ids.appendSlice(a, &.{ "2.0", "2.1" });
    try compat_resp.major_version_sets.appendSlice(a, &.{ set0, set1 });

    // Build preset GetWorkerTaskReachability response covering:
    // - reachable build ID with multiple entries
    // - unreachable build ID with an empty reachability slice
    // - scan-limited task queue with a single .unspecified entry
    // - unversioned "" build ID
    // zlinter-disable-next-line no_deprecated - tests deprecated legacy build-ID task reachability RPC
    var reach_resp: wfs.GetWorkerTaskReachabilityResponse = .{};
    {
        var tq_ok: tq_pb.TaskQueueReachability = .{ .task_queue = "tq-a" };
        try tq_ok.reachability.appendSlice(a, &.{ .TASK_REACHABILITY_NEW_WORKFLOWS, .TASK_REACHABILITY_OPEN_WORKFLOWS });
        var tq_limited: tq_pb.TaskQueueReachability = .{ .task_queue = "tq-b" };
        try tq_limited.reachability.append(a, .TASK_REACHABILITY_UNSPECIFIED);
        var b_v2: tq_pb.BuildIdReachability = .{ .build_id = "2.1" };
        try b_v2.task_queue_reachability.appendSlice(a, &.{ tq_ok, tq_limited });

        const tq_empty: tq_pb.TaskQueueReachability = .{ .task_queue = "tq-a" };
        var b_old: tq_pb.BuildIdReachability = .{ .build_id = "1.0" };
        try b_old.task_queue_reachability.append(a, tq_empty);

        var tq_unver: tq_pb.TaskQueueReachability = .{ .task_queue = "tq-a" };
        try tq_unver.reachability.append(a, .TASK_REACHABILITY_CLOSED_WORKFLOWS);
        var b_unver: tq_pb.BuildIdReachability = .{ .build_id = "" };
        try b_unver.task_queue_reachability.append(a, tq_unver);

        try reach_resp.build_id_reachability.appendSlice(a, &.{ b_v2, b_old, b_unver });
    }

    const answers = [_]Answer{
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "" },
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "" },
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "" },
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "" },
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "" },
        .{ .rpc = "GetWorkerBuildIdCompatibility", .proto = try encodeMessage(a, compat_resp) },
        .{ .rpc = "GetWorkerBuildIdCompatibility", .proto = "" },
        .{ .rpc = "GetWorkerTaskReachability", .proto = try encodeMessage(a, reach_resp) },
    };

    const RecorderInterceptor = struct {
        arena: Allocator,
        methods: std.ArrayList([]const u8) = .empty,
        refuse_next: bool = false,

        fn asInterceptor(self: *@This()) @import("interceptor.zig").Client {
            return .{ .ptr = self, .vtable = &.{ .call = call } };
        }

        fn call(ptr: *anyopaque, input: *@import("interceptor.zig").ClientCall, next: @import("interceptor.zig").Client.Next) @import("interceptor.zig").ClientError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.methods.append(self.arena, input.method);
            if (self.refuse_next) {
                self.refuse_next = false;
                return input.refuse(error.BlockedByPolicy);
            }
            return next.call(input);
        }
    };

    var spy: RecorderInterceptor = .{ .arena = a };
    const interceptors = [_]@import("interceptor.zig").Client{spy.asInterceptor()};
    var record_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer record_arena.deinit();
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .interceptors = &interceptors,
    });
    defer c.close();
    var server: Server = .{ .answers = &answers, .record = record_arena.allocator() };
    try connectToServer(&c, &server);

    var ns_client = try c.forNamespace("custom-ns");
    defer ns_client.close();
    var refusal: ?anyerror = null;
    var view = try ns_client.withRpcOptions(.{ .refusal = &refusal });
    defer view.close();

    // All 5 update operations.
    try view.updateWorkerBuildIdCompatibility("tq-a", .{ .add_new_default_set = "1.0" });
    try view.updateWorkerBuildIdCompatibility("tq-a", .{ .add_new_compatible = .{
        .new_build_id = "1.1",
        .existing_compatible_build_id = "1.0",
        .make_set_default = true,
    } });
    try view.updateWorkerBuildIdCompatibility("tq-a", .{ .promote_set_by_build_id = "1.0" });
    try view.updateWorkerBuildIdCompatibility("tq-a", .{ .promote_build_id_within_set = "1.0" });
    try view.updateWorkerBuildIdCompatibility("tq-a", .{ .merge_sets = .{
        .primary_set_build_id = "2.0",
        .secondary_set_build_id = "1.0",
    } });

    // Verify encoded requests.
    {
        const r0 = try decodeRequest(wfs.UpdateWorkerBuildIdCompatibilityRequest, a, server.request(0).?);
        try testing.expectEqualStrings("custom-ns", r0.namespace);
        try testing.expectEqualStrings("tq-a", r0.task_queue);
        try testing.expectEqualStrings("1.0", r0.operation.?.add_new_build_id_in_new_default_set);

        const r1 = try decodeRequest(wfs.UpdateWorkerBuildIdCompatibilityRequest, a, server.request(1).?);
        const compat_op = r1.operation.?.add_new_compatible_build_id;
        try testing.expectEqualStrings("1.1", compat_op.new_build_id);
        try testing.expectEqualStrings("1.0", compat_op.existing_compatible_build_id);
        try testing.expect(compat_op.make_set_default);

        const r2 = try decodeRequest(wfs.UpdateWorkerBuildIdCompatibilityRequest, a, server.request(2).?);
        try testing.expectEqualStrings("1.0", r2.operation.?.promote_set_by_build_id);

        const r3 = try decodeRequest(wfs.UpdateWorkerBuildIdCompatibilityRequest, a, server.request(3).?);
        try testing.expectEqualStrings("1.0", r3.operation.?.promote_build_id_within_set);

        const r4 = try decodeRequest(wfs.UpdateWorkerBuildIdCompatibilityRequest, a, server.request(4).?);
        try testing.expectEqualStrings("2.0", r4.operation.?.merge_sets.primary_set_build_id);
        try testing.expectEqualStrings("1.0", r4.operation.?.merge_sets.secondary_set_build_id);
    }

    // GetWorkerBuildIdCompatibility with max_sets and empty response helpers.
    const sets = try view.getWorkerBuildIdCompatibility(a, "tq-a", .{ .max_sets = 2 });
    const r5 = try decodeRequest(wfs.GetWorkerBuildIdCompatibilityRequest, a, server.request(5).?);
    try testing.expectEqualStrings("custom-ns", r5.namespace);
    try testing.expectEqualStrings("tq-a", r5.task_queue);
    try testing.expectEqual(@as(i32, 2), r5.max_sets);
    try testing.expectEqual(@as(usize, 2), sets.version_sets.len);
    try expectBuildIdStrings(&.{ "1.0", "1.1" }, sets.version_sets[0].build_ids);
    try expectBuildIdStrings(&.{ "2.0", "2.1" }, sets.version_sets[1].build_ids);
    try testing.expectEqualStrings("1.1", sets.version_sets[0].defaultBuildId().?);
    try testing.expectEqualStrings("2.1", sets.defaultBuildId().?);
    try expectBuildIdStrings(&.{ "2.0", "2.1" }, sets.defaultSet().?.build_ids);

    const empty_sets = try view.getWorkerBuildIdCompatibility(a, "tq-empty", .{});
    try testing.expectEqual(@as(usize, 0), empty_sets.version_sets.len);
    try testing.expect(empty_sets.defaultSet() == null);
    try testing.expect(empty_sets.defaultBuildId() == null);

    // GetWorkerTaskReachability including "" unversioned build ID, empty slice, and .unspecified scan limit.
    const reach = try view.getWorkerTaskReachability(a, .{
        .build_ids = &.{ "2.1", "1.0", "" },
        .task_queues = &.{ "tq-a", "tq-b" },
        .reachability = .open_workflows,
    });
    // zlinter-disable no_deprecated - verifies deprecated legacy build-ID task reachability request and response
    const r7 = try decodeRequest(wfs.GetWorkerTaskReachabilityRequest, a, server.request(7).?);
    try testing.expectEqualStrings("custom-ns", r7.namespace);
    try expectBuildIdStrings(&.{ "2.1", "1.0", "" }, r7.build_ids.items);
    try expectBuildIdStrings(&.{ "tq-a", "tq-b" }, r7.task_queues.items);
    try testing.expectEqual(enums.TaskReachability.TASK_REACHABILITY_OPEN_WORKFLOWS, r7.reachability);

    try testing.expectEqual(@as(usize, 3), reach.build_ids.len);
    const b21 = reach.buildId("2.1").?;
    try testing.expectEqualSlices(client_mod.TaskReachability, &.{ .new_workflows, .open_workflows }, b21.taskQueue("tq-a").?.reachability);
    try testing.expectEqualSlices(client_mod.TaskReachability, &.{.unspecified}, b21.taskQueue("tq-b").?.reachability);
    try testing.expect(b21.taskQueue("missing") == null);
    try testing.expectEqual(@as(usize, 0), reach.buildId("1.0").?.taskQueue("tq-a").?.reachability.len);
    try testing.expectEqualSlices(client_mod.TaskReachability, &.{.closed_workflows}, reach.buildId("").?.taskQueue("tq-a").?.reachability);
    try testing.expect(reach.buildId("unknown") == null);
    // zlinter-enable no_deprecated

    // Interceptor refusal flows through withRpcOptions.refusal.
    spy.refuse_next = true;
    try testing.expectError(error.RpcFailed, view.getWorkerBuildIdCompatibility(a, "tq-a", .{}));
    try testing.expectEqual(@as(?anyerror, error.BlockedByPolicy), refusal);
    try testing.expectEqual(@as(usize, 9), spy.methods.items.len);
    try testing.expectEqualStrings("UpdateWorkerBuildIdCompatibility", spy.methods.items[0]);
    try testing.expectEqualStrings("GetWorkerBuildIdCompatibility", spy.methods.items[5]);
    try testing.expectEqualStrings("GetWorkerTaskReachability", spy.methods.items[7]);
}

test "build-ID compatibility and task reachability map server refusals cleanly and log warnings" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .logger = recorder.sink(),
    });
    defer c.close();
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const answers = [_]Answer{
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "", .status_code = 5, .message = "build id not found" },
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "", .status_code = 9, .message = "worker versioning APIs disabled" },
        .{ .rpc = "UpdateWorkerBuildIdCompatibility", .proto = "", .status_code = 6, .message = "already exists" },
        .{ .rpc = "GetWorkerBuildIdCompatibility", .proto = "", .status_code = 5, .message = "namespace not found" },
        .{ .rpc = "GetWorkerBuildIdCompatibility", .proto = "", .status_code = 9, .message = "worker versioning APIs disabled" },
        .{ .rpc = "GetWorkerBuildIdCompatibility", .proto = "", .status_code = 6, .message = "already exists" },
        .{ .rpc = "GetWorkerTaskReachability", .proto = "", .status_code = 5, .message = "namespace not found" },
        .{ .rpc = "GetWorkerTaskReachability", .proto = "", .status_code = 9, .message = "worker versioning APIs disabled" },
        .{ .rpc = "GetWorkerTaskReachability", .proto = "", .status_code = 6, .message = "already exists" },
    };
    var server: Server = .{ .answers = &answers };
    try connectToServer(&c, &server);

    try testing.expectError(error.NotFound, c.updateWorkerBuildIdCompatibility("tq-refusal", .{ .promote_set_by_build_id = "missing" }));
    try testing.expectError(error.RpcFailed, c.updateWorkerBuildIdCompatibility("tq-refusal", .{ .add_new_default_set = "1.0" }));
    try testing.expectError(error.InvalidResponse, c.updateWorkerBuildIdCompatibility("tq-refusal", .{ .add_new_default_set = "1.0" }));

    try testing.expectError(error.NotFound, c.getWorkerBuildIdCompatibility(a, "tq-refusal", .{}));
    try testing.expectError(error.RpcFailed, c.getWorkerBuildIdCompatibility(a, "tq-refusal", .{}));
    try testing.expectError(error.InvalidResponse, c.getWorkerBuildIdCompatibility(a, "tq-refusal", .{}));

    try testing.expectError(error.NotFound, c.getWorkerTaskReachability(a, .{ .build_ids = &.{"1.0"}, .task_queues = &.{"tq-refusal"} }));
    try testing.expectError(error.RpcFailed, c.getWorkerTaskReachability(a, .{ .build_ids = &.{"1.0"}, .task_queues = &.{"tq-refusal"} }));
    try testing.expectError(error.InvalidResponse, c.getWorkerTaskReachability(a, .{ .build_ids = &.{"1.0"}, .task_queues = &.{"tq-refusal"} }));

    // Only the three FAILED_PRECONDITION (status 9) refusals are logged as warnings;
    // NOT_FOUND and ALREADY_EXISTS are not logged.
    const records = try recorder.records(a);
    try testing.expectEqual(@as(usize, 3), records.len);
    for (records) |rec| {
        try testing.expectEqual(std.log.Level.warn, rec.level);
        try testing.expect(std.mem.find(u8, rec.message, "tq-refusal") != null);
        try testing.expect(std.mem.find(u8, rec.message, "gRPC status 9") != null);
    }
    try testing.expect(std.mem.find(u8, records[0].message, "add_new_default_set") != null);
}

test "legacy build-ID compatibility sets and task reachability work against a dev server with legacy versioning enabled" {
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &legacy_versioning_args },
    });
    defer env.deinit();
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const c = &env.client;
    const tq = "legacy-build-id-compat-tq";

    // Unconfigured task queue returns empty version sets, not an error.
    const initial = try c.getWorkerBuildIdCompatibility(a, tq, .{});
    try testing.expectEqual(@as(usize, 0), initial.version_sets.len);
    try testing.expect(initial.defaultSet() == null);
    try testing.expect(initial.defaultBuildId() == null);

    // 1. Add new default set "1.0".
    try c.updateWorkerBuildIdCompatibility(tq, .{ .add_new_default_set = "1.0" });
    {
        const sets = try c.getWorkerBuildIdCompatibility(a, tq, .{});
        try testing.expectEqual(@as(usize, 1), sets.version_sets.len);
        try expectBuildIdStrings(&.{"1.0"}, sets.version_sets[0].build_ids);
        try testing.expectEqualStrings("1.0", sets.defaultBuildId().?);
    }

    // 2. Add new compatible build ID "1.1" to set containing "1.0" (make_set_default = false).
    try c.updateWorkerBuildIdCompatibility(tq, .{ .add_new_compatible = .{
        .new_build_id = "1.1",
        .existing_compatible_build_id = "1.0",
    } });
    {
        const sets = try c.getWorkerBuildIdCompatibility(a, tq, .{});
        try testing.expectEqual(@as(usize, 1), sets.version_sets.len);
        try expectBuildIdStrings(&.{ "1.0", "1.1" }, sets.version_sets[0].build_ids);
        try testing.expectEqualStrings("1.1", sets.defaultBuildId().?);
    }

    // Add second default set "2.0" and verify max_sets = 1 vs 0.
    try c.updateWorkerBuildIdCompatibility(tq, .{ .add_new_default_set = "2.0" });
    {
        const all = try c.getWorkerBuildIdCompatibility(a, tq, .{});
        try testing.expectEqual(@as(usize, 2), all.version_sets.len);
        try expectBuildIdStrings(&.{ "1.0", "1.1" }, all.version_sets[0].build_ids);
        try expectBuildIdStrings(&.{"2.0"}, all.version_sets[1].build_ids);
        try testing.expectEqualStrings("2.0", all.defaultBuildId().?);

        const limited = try c.getWorkerBuildIdCompatibility(a, tq, .{ .max_sets = 1 });
        try testing.expectEqual(@as(usize, 1), limited.version_sets.len);
        try expectBuildIdStrings(&.{"2.0"}, limited.version_sets[0].build_ids);
        try testing.expectEqualStrings("2.0", limited.defaultBuildId().?);
    }

    // 2b. Add new compatible build ID "1.2" to older set with make_set_default = true.
    try c.updateWorkerBuildIdCompatibility(tq, .{ .add_new_compatible = .{
        .new_build_id = "1.2",
        .existing_compatible_build_id = "1.0",
        .make_set_default = true,
    } });
    {
        const sets = try c.getWorkerBuildIdCompatibility(a, tq, .{});
        try testing.expectEqual(@as(usize, 2), sets.version_sets.len);
        try expectBuildIdStrings(&.{"2.0"}, sets.version_sets[0].build_ids);
        try expectBuildIdStrings(&.{ "1.0", "1.1", "1.2" }, sets.version_sets[1].build_ids);
        try testing.expectEqualStrings("1.2", sets.defaultBuildId().?);
    }

    // 3. Promote set by build ID ("2.0" becomes default set again).
    try c.updateWorkerBuildIdCompatibility(tq, .{ .promote_set_by_build_id = "2.0" });
    {
        const sets = try c.getWorkerBuildIdCompatibility(a, tq, .{});
        try testing.expectEqual(@as(usize, 2), sets.version_sets.len);
        try expectBuildIdStrings(&.{ "1.0", "1.1", "1.2" }, sets.version_sets[0].build_ids);
        try expectBuildIdStrings(&.{"2.0"}, sets.version_sets[1].build_ids);
        try testing.expectEqualStrings("2.0", sets.defaultBuildId().?);
    }

    // 4. Promote build ID within set ("1.1" becomes default of set 0).
    try c.updateWorkerBuildIdCompatibility(tq, .{ .promote_build_id_within_set = "1.1" });
    {
        const sets = try c.getWorkerBuildIdCompatibility(a, tq, .{});
        try testing.expectEqual(@as(usize, 2), sets.version_sets.len);
        try testing.expectEqualStrings("1.1", sets.version_sets[0].defaultBuildId().?);
        try testing.expectEqualStrings("2.0", sets.defaultBuildId().?);
    }

    // 5. Merge sets (merge set holding "1.1" into primary set holding "2.0").
    try c.updateWorkerBuildIdCompatibility(tq, .{ .merge_sets = .{
        .primary_set_build_id = "2.0",
        .secondary_set_build_id = "1.1",
    } });
    {
        const sets = try c.getWorkerBuildIdCompatibility(a, tq, .{});
        try testing.expectEqual(@as(usize, 1), sets.version_sets.len);
        try testing.expectEqualStrings("2.0", sets.defaultBuildId().?);
        try testing.expectEqual(@as(usize, 4), sets.version_sets[0].build_ids.len);
    }

    // Unknown target build ID and missing namespace return error.NotFound.
    try testing.expectError(error.NotFound, c.updateWorkerBuildIdCompatibility(tq, .{ .promote_set_by_build_id = "no-such-build" }));
    var missing_ns = try c.forNamespace("no-such-namespace-build-id");
    defer missing_ns.close();
    try testing.expectError(error.NotFound, missing_ns.updateWorkerBuildIdCompatibility(tq, .{ .add_new_default_set = "1.0" }));
    try testing.expectError(error.NotFound, missing_ns.getWorkerBuildIdCompatibility(a, tq, .{}));
    try testing.expectError(error.NotFound, missing_ns.getWorkerTaskReachability(a, .{ .build_ids = &.{"1.0"}, .task_queues = &.{tq} }));

    // GetWorkerTaskReachability: add a new default set "3.0" so "3.0" (overall default)
    // is reachable for new workflows, while "1.0" (superseded within its compatible set
    // by "2.0") is unreachable (empty reachability slice).
    try c.updateWorkerBuildIdCompatibility(tq, .{ .add_new_default_set = "3.0" });
    {
        const reach = try c.getWorkerTaskReachability(a, .{
            .build_ids = &.{ "3.0", "1.0", "" },
            .task_queues = &.{tq},
            .reachability = .open_workflows,
        });
        const b3 = reach.buildId("3.0") orelse return error.TestUnexpectedResult;
        const b3_tq = b3.taskQueue(tq) orelse return error.TestUnexpectedResult;
        try testing.expect(containsReachability(b3_tq.reachability, .new_workflows));

        const b1 = reach.buildId("1.0") orelse return error.TestUnexpectedResult;
        const b1_tq = b1.taskQueue(tq) orelse return error.TestUnexpectedResult;
        try testing.expectEqual(@as(usize, 0), b1_tq.reachability.len);

        // Unversioned worker entry ("") is returned for the requested task queue.
        const unversioned = reach.buildId("") orelse return error.TestUnexpectedResult;
        const unversioned_tq = unversioned.taskQueue(tq) orelse return error.TestUnexpectedResult;
        try testing.expect(containsReachability(unversioned_tq.reachability, .new_workflows));
    }

    // Omitting task_queues queries all task queues associated with the build IDs.
    {
        const all_tqs = try c.getWorkerTaskReachability(a, .{ .build_ids = &.{"3.0"} });
        const b3 = all_tqs.buildId("3.0") orelse return error.TestUnexpectedResult;
        const b3_tq = b3.taskQueue(tq) orelse return error.TestUnexpectedResult;
        try testing.expect(containsReachability(b3_tq.reachability, .new_workflows));
    }
}

test "legacy build-ID compatibility and task reachability return RpcFailed when legacy versioning is disabled on the server" {
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &legacy_versioning_disabled_args },
    });
    defer env.deinit();
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const c = &env.client;

    try testing.expectError(error.RpcFailed, c.updateWorkerBuildIdCompatibility("tq-disabled", .{ .add_new_default_set = "1.0" }));
    try testing.expectError(error.RpcFailed, c.getWorkerBuildIdCompatibility(a, "tq-disabled", .{}));
    try testing.expectError(error.RpcFailed, c.getWorkerTaskReachability(a, .{ .build_ids = &.{"1.0"}, .task_queues = &.{"tq-disabled"} }));
}

fn describeActivityStatusAnswer(arena: Allocator, status: enums.ActivityExecutionStatus, poisoned_payloads: bool) !Answer {
    var info: proto.temporal.api.activity.v1.ActivityExecutionInfo = .{
        .activity_id = "act-1",
        .run_id = "act-run",
        .activity_type = .{ .name = "Act" },
        .status = status,
    };
    if (poisoned_payloads) {
        var poisoned: common.Payload = .{ .data = "encrypted-without-key" };
        try poisoned.metadata.append(arena, .{ .key = "encoding", .value = "binary/poison" });
        var details: common.Payloads = .{};
        try details.payloads.append(arena, poisoned);
        info.heartbeat_details = details;
        info.user_metadata = .{ .summary = poisoned };
    }
    return .{ .rpc = "DescribeActivityExecution", .proto = try encodeMessage(arena, wfs.DescribeActivityExecutionResponse{ .info = info }) };
}

test "ActivityHandle control RPCs map NOT_FOUND and FAILED_PRECONDITION on closed activities to ActivityClosed without decoding payloads" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const closed_statuses = [_]enums.ActivityExecutionStatus{
        .ACTIVITY_EXECUTION_STATUS_COMPLETED,
        .ACTIVITY_EXECUTION_STATUS_FAILED,
        .ACTIVITY_EXECUTION_STATUS_CANCELED,
        .ACTIVITY_EXECUTION_STATUS_TERMINATED,
        .ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
    };
    const ControlOp = enum { cancel, terminate, pause, unpause };
    const control_ops = [_]struct { op: ControlOp, rpc: []const u8 }{
        .{ .op = .cancel, .rpc = "RequestCancelActivityExecution" },
        .{ .op = .terminate, .rpc = "TerminateActivityExecution" },
        .{ .op = .pause, .rpc = "PauseActivityExecution" },
        .{ .op = .unpause, .rpc = "UnpauseActivityExecution" },
    };

    // Server 1.33+ returns gRPC NOT_FOUND (code 5) for control RPCs on a closed activity;
    // older servers return FAILED_PRECONDITION (code 9). Test both with a client whose codec
    // rejects the activity's payloads and with a client that has no codecs at all (so
    // decoding the undecodable summary would also fail).
    var answers: std.ArrayList(Answer) = .empty;
    for (closed_statuses) |closed_status| {
        const describe_closed = try describeActivityStatusAnswer(a, closed_status, true);
        for (control_ops) |entry| {
            for ([_]u32{ 5, 9 }) |code| {
                try answers.append(a, .{ .rpc = entry.rpc, .proto = "", .status_code = code, .message = "activity closed" });
                if (code == 5 or entry.op == .pause or entry.op == .unpause) try answers.append(a, describe_closed);
            }
        }
    }
    try answers.append(a, try describeActivityStatusAnswer(a, .ACTIVITY_EXECUTION_STATUS_COMPLETED, true));

    const codecs = [_]converter.PayloadCodec{PoisonCodec.codec()};
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    for ([_]struct { codecs: []const converter.PayloadCodec, describe_err: anyerror }{
        .{ .codecs = &codecs, .describe_err = error.CodecFailed },
        .{ .codecs = &.{}, .describe_err = error.InvalidResponse },
    }) |case| {
        var c = try Client.init(testing.allocator, testing.io, .{ .host_port = closed_port, .core_log_level = null, .codecs = case.codecs, .logger = recorder.sink() });
        defer c.close();
        var server: Server = .{ .answers = answers.items };
        try connectToServer(&c, &server);
        var h = try c.getActivityHandle([]const u8, "act-1", "act-run");
        defer h.deinit();
        for (closed_statuses) |_| {
            for (control_ops) |entry| {
                for ([_]u32{ 5, 9 }) |_| {
                    const res = switch (entry.op) {
                        .cancel => h.cancel("too late"),
                        .terminate => h.terminate("too late"),
                        .pause => h.pause("too late"),
                        .unpause => h.unpause(.{}),
                    };
                    try testing.expectError(error.ActivityClosed, res);
                }
            }
        }
        // Public describe still fails on the poisoned payloads.
        try testing.expectError(case.describe_err, h.describe(a));
        try testing.expectEqual(answers.items.len, server.callCount());
    }
}

test "ActivityHandle control RPCs preserve NotFound for missing activities, RpcFailed for invalid pause states, and delete never returns ActivityClosed" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const missing_describe: Answer = .{ .rpc = "DescribeActivityExecution", .proto = "", .status_code = 5, .message = "not found" };
    const running_describe = try describeActivityStatusAnswer(a, .ACTIVITY_EXECUTION_STATUS_RUNNING, false);
    const paused_describe = try describeActivityStatusAnswer(a, .ACTIVITY_EXECUTION_STATUS_PAUSED, false);

    var c = try initClient();
    defer c.close();
    var server: Server = .{
        .answers = &.{
            // Nonexistent activity: NOT_FOUND on control RPC + NOT_FOUND on describe -> NotFound.
            .{ .rpc = "RequestCancelActivityExecution", .proto = "", .status_code = 5, .message = "not found" },
            missing_describe,
            .{ .rpc = "TerminateActivityExecution", .proto = "", .status_code = 5, .message = "not found" },
            missing_describe,
            .{ .rpc = "PauseActivityExecution", .proto = "", .status_code = 5, .message = "not found" },
            missing_describe,
            .{ .rpc = "UnpauseActivityExecution", .proto = "", .status_code = 5, .message = "not found" },
            missing_describe,
            .{ .rpc = "DeleteActivityExecution", .proto = "", .status_code = 5, .message = "not found" },
            // delete never returns ActivityClosed, even on FAILED_PRECONDITION (code 9), and an
            // empty run_id on a missing activity still returns NotFound.
            .{ .rpc = "DeleteActivityExecution", .proto = "", .status_code = 9, .message = "cannot delete" },
            missing_describe,
            // NOT_FOUND on a control RPC whose describe sees a non-closed status stays NotFound.
            .{ .rpc = "RequestCancelActivityExecution", .proto = "", .status_code = 5, .message = "not found" },
            running_describe,
            // pause on a paused activity and unpause on a running activity still return RpcFailed.
            .{ .rpc = "PauseActivityExecution", .proto = "", .status_code = 9, .message = "already paused" },
            paused_describe,
            .{ .rpc = "UnpauseActivityExecution", .proto = "", .status_code = 9, .message = "not paused" },
            running_describe,
        },
    };
    try connectToServer(&c, &server);
    var h = try c.getActivityHandle([]const u8, "act-1", "act-run");
    defer h.deinit();

    try testing.expectError(error.NotFound, h.cancel("gone"));
    try testing.expectError(error.NotFound, h.terminate("gone"));
    try testing.expectError(error.NotFound, h.pause("gone"));
    try testing.expectError(error.NotFound, h.unpause(.{}));
    try testing.expectError(error.NotFound, h.delete());

    try testing.expectError(error.RpcFailed, h.delete());
    var missing_latest = try c.getActivityHandle([]const u8, "act-missing", "");
    defer missing_latest.deinit();
    try testing.expectError(error.NotFound, missing_latest.delete());

    try testing.expectError(error.NotFound, h.cancel("race"));

    try testing.expectError(error.RpcFailed, h.pause("again"));
    try testing.expectError(error.RpcFailed, h.unpause(.{}));
    try testing.expectEqual(@as(usize, 17), server.callCount());
}

// ---------------------------------------------------------------- standalone Nexus completion callbacks

const CompletionOrderCtx = struct {
    order_id: []const u8,
    priority: u32,
};

const CompletionVoidOp = nexus.OperationDef("on-complete-void", nexus.OnCompleteRequest([]const u8, void), nexus.OnCompleteResponse);
const CompletionOrderOp = nexus.OperationDef("on-complete-order", nexus.OnCompleteRequest([]const u8, CompletionOrderCtx), nexus.OnCompleteResponse);
const CompletionSliceOp = nexus.OperationDef("on-complete-slice", nexus.OnCompleteRequest(void, []const u8), nexus.OnCompleteResponse);
const CompletionRegularOp = nexus.OperationDef("regular-op", []const u8, []const u8);
const CompletionCbService = nexus.ServiceDef("cb-service", .{ CompletionVoidOp, CompletionOrderOp, CompletionSliceOp, CompletionRegularOp });

test "completion callback init validates contracts at compile time and supports void, typed, and heterogeneous source contexts" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const Callback = client_mod.NexusCompletionCallback;
    const MissingOp = nexus.OperationDef("missing", nexus.OnCompleteRequest(void, void), nexus.OnCompleteResponse);
    const WrongSigOp = nexus.OperationDef("on-complete-void", nexus.OnCompleteRequest(i32, void), nexus.OnCompleteResponse);
    const FakeBadOutOp = struct {
        pub const operation_name = "bad-out";
        pub const Input = nexus.OnCompleteRequest(i32, void);
        pub const Output = i32;
    };
    const FakeBadOutService = nexus.ServiceDef("fake-cb-service", .{FakeBadOutOp});

    try testing.expectEqual(@as(?[]const u8, null), comptime Callback.callbackInitError(CompletionCbService, CompletionVoidOp));
    try testing.expectEqual(@as(?[]const u8, null), comptime Callback.callbackInitError(CompletionCbService, CompletionOrderOp));
    try testing.expectEqualStrings(
        "NexusCompletionCallback.init: Service must be a nexus.ServiceDef, not u8",
        comptime Callback.callbackInitError(u8, CompletionVoidOp).?,
    );
    try testing.expectEqualStrings(
        "NexusCompletionCallback.init on nexus service \"cb-service\": Operation must be a nexus.OperationDef, not u8",
        comptime Callback.callbackInitError(CompletionCbService, u8).?,
    );
    try testing.expectEqualStrings(
        "NexusCompletionCallback.init on nexus service \"cb-service\": the service has no operation \"missing\"; its operations are \"on-complete-void\", \"on-complete-order\", \"on-complete-slice\", \"regular-op\"",
        comptime Callback.callbackInitError(CompletionCbService, MissingOp).?,
    );
    try testing.expect(std.mem.find(u8, comptime Callback.callbackInitError(CompletionCbService, WrongSigOp).?, "on-complete-void") != null);
    try testing.expect(std.mem.find(u8, comptime Callback.callbackInitError(CompletionCbService, WrongSigOp).?, "call it with the service's own OperationDef") != null);
    try testing.expectEqualStrings(
        "NexusCompletionCallback.init on nexus service \"cb-service\" operation \"regular-op\": completion callback operation must take nexus.OnCompleteRequest(Out, SourceContext), not []const u8",
        comptime Callback.callbackInitError(CompletionCbService, CompletionRegularOp).?,
    );
    try testing.expectEqualStrings(
        "NexusCompletionCallback.init on nexus service \"fake-cb-service\" operation \"bad-out\": completion callback operation must return nexus.OnCompleteResponse, not i32",
        comptime Callback.callbackInitError(FakeBadOutService, FakeBadOutOp).?,
    );

    try testing.expect(!@hasField(Callback.InitOptions(void), "source_context"));
    try testing.expect(@hasField(Callback.InitOptions(CompletionOrderCtx), "source_context"));
    try testing.expectEqual(?*const CompletionOrderCtx, @FieldType(Callback.InitOptions(CompletionOrderCtx), "source_context"));

    // SourceContext.ofError rejects non-pointers, slices, optionals, and unconvertible types.
    inline for (.{ i32, []const u8, [*]const u8, [*c]const u8, ?*const i32 }) |Bad| {
        try testing.expect(std.mem.find(u8, comptime Callback.SourceContext.ofError(Bad).?, "single-item pointer") != null);
    }
    inline for (.{ *const fn () void, *const anyopaque }) |Bad| {
        try testing.expect(std.mem.find(u8, comptime Callback.SourceContext.ofError(Bad).?, "can't be encoded") != null);
    }

    // SourceContext.of encodes structs, primitives, slices, string literals, Payload, and RawValue.
    var order: CompletionOrderCtx = .{ .order_id = "ord-9", .priority = 2 };
    const count: i32 = 42;
    const tag: []const u8 = "slice-tag";
    const raw_payload = try converter.payloadWithEncoding(arena, "binary/plain", "raw-bytes");
    const raw_value: converter.RawValue = .{ .payload = try converter.payloadWithEncoding(arena, "custom/raw", "opaque") };

    const sc_struct = Callback.SourceContext.of(&order);
    const sc_prim = Callback.SourceContext.of(&count);
    const sc_slice = Callback.SourceContext.of(&tag);
    const sc_literal = Callback.SourceContext.of("literal-ctx");
    const sc_payload = Callback.SourceContext.of(&raw_payload);
    const sc_raw = Callback.SourceContext.of(&raw_value);

    const empty_ctx: converter.Context = .{};
    const decoded_order = try converter.fromPayload(CompletionOrderCtx, arena, try sc_struct.encode(sc_struct.ptr, arena, &empty_ctx));
    try testing.expectEqualStrings("ord-9", decoded_order.order_id);
    try testing.expectEqual(@as(u32, 2), decoded_order.priority);
    try testing.expectEqual(@as(i32, 42), try converter.fromPayload(i32, arena, try sc_prim.encode(sc_prim.ptr, arena, &empty_ctx)));
    try testing.expectEqualStrings("slice-tag", try converter.fromPayload([]const u8, arena, try sc_slice.encode(sc_slice.ptr, arena, &empty_ctx)));
    try testing.expectEqualStrings("literal-ctx", try converter.fromPayload([]const u8, arena, try sc_literal.encode(sc_literal.ptr, arena, &empty_ctx)));
    const p_out = try sc_payload.encode(sc_payload.ptr, arena, &empty_ctx);
    try testing.expectEqualStrings("binary/plain", converter.encodingOf(p_out).?);
    try testing.expectEqualStrings("raw-bytes", p_out.data);
    const r_out = try sc_raw.encode(sc_raw.ptr, arena, &empty_ctx);
    try testing.expectEqualStrings("custom/raw", converter.encodingOf(r_out).?);
    try testing.expectEqualStrings("opaque", r_out.data);

    // Heterogeneous SourceContext types fit in a single []const NexusCompletionCallback slice.
    const cb_link: nexus.Link = .{ .variant = .{ .workflow_event = .{ .namespace = "default", .workflow_id = "wf-1", .run_id = "r-1" } } };
    const callbacks = [_]Callback{
        Callback.init(CompletionCbService, CompletionVoidOp, .{ .task_queue = "tq-void" }),
        Callback.init(CompletionCbService, CompletionOrderOp, .{ .task_queue = "tq-order", .source_context = &order, .links = &.{cb_link} }),
        Callback.init(CompletionCbService, CompletionOrderOp, .{ .task_queue = "tq-order-null" }),
        Callback.init(CompletionCbService, CompletionSliceOp, .{ .task_queue = "tq-slice", .source_context = &tag }),
        .{ .task_queue = "tq-lit", .service = "dyn-svc", .operation = "dyn-op", .source_context = sc_literal },
    };
    try testing.expectEqual(@as(usize, 5), callbacks.len);
    try testing.expect(callbacks[0].source_context == null);
    try testing.expect(callbacks[1].source_context != null);
    try testing.expectEqual(@as(usize, 1), callbacks[1].links.len);
    try testing.expect(callbacks[2].source_context == null);
    try testing.expect(callbacks[3].source_context != null);
    try testing.expect(callbacks[4].source_context != null);
}

test "executeNexusOperation sends completion callbacks, on_conflict_options, and links on the wire" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const answers = [_]Answer{
        .{ .rpc = start_nexus_rpc, .proto = try encodeMessage(arena, wfs.StartNexusOperationExecutionResponse{ .run_id = "run-cb-1", .started = true }) },
        .{ .rpc = start_nexus_rpc, .proto = try encodeMessage(arena, wfs.StartNexusOperationExecutionResponse{ .run_id = "run-cb-2", .started = true }) },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    const Callback = client_mod.NexusCompletionCallback;
    const order: CompletionOrderCtx = .{ .order_id = "ord-42", .priority = 7 };
    const cb_link: nexus.Link = .{ .variant = .{ .workflow_event = .{
        .namespace = "ns-cb",
        .workflow_id = "wf-cb",
        .run_id = "run-cb",
    } } };
    const op_link_1: nexus.Link = .{ .variant = .{ .workflow_event = .{
        .namespace = "ns-op",
        .workflow_id = "wf-op-1",
        .run_id = "run-op-1",
    } } };
    const op_link_2: nexus.Link = .{ .variant = .{ .workflow_event = .{
        .namespace = "ns-op",
        .workflow_id = "wf-op-2",
        .run_id = "run-op-2",
    } } };

    var handle = try r.client.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{
        .id = "op-with-cbs",
        .endpoint = "my-ep",
        .id_conflict_policy = .use_existing,
        .on_conflict_options = .{
            .attach_request_id = true,
            .attach_completion_callbacks = true,
            .attach_links = true,
        },
        .completion_callbacks = &.{
            Callback.init(CompletionCbService, CompletionOrderOp, .{
                .task_queue = "cb-tq-1",
                .source_context = &order,
                .links = &.{cb_link},
            }),
            Callback.init(CompletionCbService, CompletionVoidOp, .{
                .task_queue = "cb-tq-2",
            }),
            .{
                .task_queue = "cb-tq-3",
                .service = "raw-cb-svc",
                .operation = "raw-cb-op",
                .source_context = Callback.SourceContext.of("literal-ctx"),
            },
        },
        .links = &.{ op_link_1, op_link_2 },
    }, "hello");
    defer handle.deinit();

    const req1 = try r.request(wfs.StartNexusOperationExecutionRequest, arena, 0);
    const oco = req1.on_conflict_options.?;
    try testing.expect(oco.attach_request_id);
    try testing.expect(oco.attach_completion_callbacks);
    try testing.expect(oco.attach_links);

    try testing.expectEqual(@as(usize, 2), req1.links.items.len);
    try testing.expectEqualStrings("wf-op-1", req1.links.items[0].variant.?.workflow_event.workflow_id);
    try testing.expectEqualStrings("wf-op-2", req1.links.items[1].variant.?.workflow_event.workflow_id);

    try testing.expectEqual(@as(usize, 3), req1.completion_callbacks.items.len);
    const wire_cb0 = req1.completion_callbacks.items[0];
    const nh0 = wire_cb0.variant.?.nexus_handler;
    try testing.expectEqualStrings("cb-tq-1", nh0.task_queue_name);
    try testing.expectEqualStrings("cb-service", nh0.service);
    try testing.expectEqualStrings("on-complete-order", nh0.operation);
    const decoded_order = try converter.fromPayload(CompletionOrderCtx, arena, nh0.source_context.?);
    try testing.expectEqualStrings("ord-42", decoded_order.order_id);
    try testing.expectEqual(@as(u32, 7), decoded_order.priority);
    try testing.expectEqual(@as(usize, 1), wire_cb0.links.items.len);
    try testing.expectEqualStrings("wf-cb", wire_cb0.links.items[0].variant.?.workflow_event.workflow_id);

    const wire_cb1 = req1.completion_callbacks.items[1];
    const nh1 = wire_cb1.variant.?.nexus_handler;
    try testing.expectEqualStrings("cb-tq-2", nh1.task_queue_name);
    try testing.expectEqualStrings("cb-service", nh1.service);
    try testing.expectEqualStrings("on-complete-void", nh1.operation);
    try testing.expect(nh1.source_context == null);
    try testing.expectEqual(@as(usize, 0), wire_cb1.links.items.len);

    const wire_cb2 = req1.completion_callbacks.items[2];
    const nh2 = wire_cb2.variant.?.nexus_handler;
    try testing.expectEqualStrings("cb-tq-3", nh2.task_queue_name);
    try testing.expectEqualStrings("raw-cb-svc", nh2.service);
    try testing.expectEqualStrings("raw-cb-op", nh2.operation);
    try testing.expectEqualStrings("literal-ctx", try converter.fromPayload([]const u8, arena, nh2.source_context.?));

    // Also test executeNexusOperationByName with Payload and RawValue source contexts and defaults.
    const raw_payload = try converter.payloadWithEncoding(arena, "binary/plain", "bytes-ctx");
    const raw_val: converter.RawValue = .{ .payload = try converter.payloadWithEncoding(arena, "custom/x", "raw-ctx") };
    var handle2 = try r.client.executeNexusOperationByName(void, "svc", "op", .{
        .endpoint = "my-ep",
        .completion_callbacks = &.{
            .{ .task_queue = "tq-p", .service = "s1", .operation = "o1", .source_context = Callback.SourceContext.of(&raw_payload) },
            .{ .task_queue = "tq-r", .service = "s2", .operation = "o2", .source_context = Callback.SourceContext.of(&raw_val) },
        },
    }, {});
    defer handle2.deinit();

    const req2 = try r.request(wfs.StartNexusOperationExecutionRequest, arena, 1);
    try testing.expect(req2.on_conflict_options == null);
    try testing.expectEqual(@as(usize, 0), req2.links.items.len);
    try testing.expectEqual(@as(usize, 2), req2.completion_callbacks.items.len);
    try testing.expectEqualStrings("bytes-ctx", req2.completion_callbacks.items[0].variant.?.nexus_handler.source_context.?.data);
    try testing.expectEqualStrings("raw-ctx", req2.completion_callbacks.items[1].variant.?.nexus_handler.source_context.?.data);
}

test "executeNexusOperation rejects completion callbacks with empty task_queue, service, or operation before any RPC" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .logger = recorder.sink(),
    });
    defer c.close();
    var server: Server = .{ .answers = &.{} };
    try connectToServer(&c, &server);

    const Callback = client_mod.NexusCompletionCallback;
    const valid: Callback = .{ .task_queue = "tq", .service = "svc", .operation = "op" };

    try testing.expectError(error.InvalidOptions, c.executeNexusOperation(NexusFixtures.Service, NexusFixtures.Echo, .{
        .endpoint = "ep",
        .completion_callbacks = &.{.{ .task_queue = "", .service = "svc", .operation = "op" }},
    }, "x"));
    try testing.expectError(error.InvalidOptions, c.executeNexusOperationByName(void, "s", "o", .{
        .endpoint = "ep",
        .completion_callbacks = &.{ valid, .{ .task_queue = "tq", .service = "", .operation = "op" } },
    }, {}));
    try testing.expectError(error.InvalidOptions, c.executeNexusOperationByName(void, "s", "o", .{
        .endpoint = "ep",
        .completion_callbacks = &.{.{ .task_queue = "tq", .service = "svc", .operation = "" }},
    }, {}));

    try testing.expectEqual(@as(usize, 0), server.callCount());
    const entries = recorder.entries.items;
    try testing.expectEqual(@as(usize, 3), entries.len);
    try testing.expect(std.mem.find(u8, entries[0].message, "completion_callbacks[0].task_queue") != null);
    try testing.expect(std.mem.find(u8, entries[1].message, "completion_callbacks[1].service") != null);
    try testing.expect(std.mem.find(u8, entries[2].message, "completion_callbacks[0].operation") != null);
}

const ContextKeyedCodec = struct {
    const encoding = "test/cb-ctx";
    arena: Allocator,
    seen: std.ArrayList([]const u8) = .empty,
    values_seen: std.ArrayList(*const propagation.Values) = .empty,

    fn codec(self: *ContextKeyedCodec) converter.PayloadCodec {
        return .{ .ptr = self, .vtable = &.{ .encodeWithContext = encode, .decodeWithContext = decode } };
    }

    fn encode(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const self: *ContextKeyedCodec = @ptrCast(@alignCast(ptr));
        const label = try nexusContextLabel(self.arena, context);
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *dst| {
            try self.seen.append(self.arena, try self.arena.print("encode {s}", .{label}));
            try self.values_seen.append(self.arena, context.values);
            var buf: std.Io.Writer.Allocating = .init(arena);
            buf.writer.writeAll(label) catch return error.OutOfMemory;
            buf.writer.writeByte(0) catch return error.OutOfMemory;
            p.encode(&buf.writer, arena) catch return error.OutOfMemory;
            dst.* = try converter.payloadWithEncoding(arena, encoding, buf.written());
        }
        return out;
    }

    fn decode(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const self: *ContextKeyedCodec = @ptrCast(@alignCast(ptr));
        const label = try nexusContextLabel(self.arena, context);
        const out = try arena.dupe(converter.Payload, payloads);
        for (out) |*p| {
            try self.seen.append(self.arena, try self.arena.print("decode {s}", .{label}));
            if (!std.mem.eql(u8, converter.encodingOf(p.*) orelse "", encoding)) continue;
            const nul = std.mem.findScalar(u8, p.data, 0) orelse return error.CodecFailed;
            if (!std.mem.eql(u8, p.data[0..nul], label)) return error.CodecFailed;
            var reader: std.Io.Reader = .fixed(p.data[nul + 1 ..]);
            p.* = converter.Payload.decode(&reader, arena) catch return error.CodecFailed;
        }
        return out;
    }
};

const ContextMemoryStorage = struct {
    arena: Allocator,
    stored: std.ArrayList(converter.Payload) = .empty,
    store_contexts: std.ArrayList([]const u8) = .empty,
    retrieve_count: usize = 0,

    fn driver(self: *ContextMemoryStorage) converter.StorageDriver {
        return .{ .name = "cb-mem", .driver_type = "memory", .ptr = self, .vtable = &.{ .store = storeFn, .retrieve = retrieveFn } };
    }

    fn storeFn(ptr: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.StorageError![]converter.StorageClaim {
        const self: *ContextMemoryStorage = @ptrCast(@alignCast(ptr));
        const label = try nexusContextLabel(self.arena, context);
        const claims = try arena.alloc(converter.StorageClaim, payloads.len);
        for (payloads, claims) |p, *claim| {
            try self.store_contexts.append(self.arena, label);
            const id = self.stored.items.len;
            try self.stored.append(self.arena, try p.dupe(self.arena));
            const entry = try arena.create(converter.StorageClaim.Entry);
            entry.* = .{ .key = "id", .value = try arena.print("{d}", .{id}) };
            claim.* = .{ .data = entry[0..1] };
        }
        return claims;
    }

    fn retrieveFn(ptr: *anyopaque, arena: Allocator, _: std.Io, claims: []const converter.StorageClaim) converter.StorageError![]converter.Payload {
        const self: *ContextMemoryStorage = @ptrCast(@alignCast(ptr));
        self.retrieve_count += claims.len;
        const out = try arena.alloc(converter.Payload, claims.len);
        for (claims, out) |claim, *dst| {
            const id = std.fmt.parseInt(usize, claim.get("id") orelse return error.StorageFailed, 10) catch return error.StorageFailed;
            if (id >= self.stored.items.len) return error.StorageFailed;
            dst.* = try self.stored.items[id].dupe(arena);
        }
        return out;
    }
};

const CallbackFailureConverter = struct {
    fn converter_() converter.FailureConverter {
        return .{ .ptr = undefined, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
    }

    fn toFailure(_: *anyopaque, _: Allocator, _: *const converter.Context, _: ?anyerror, f: failure_v1.Failure) error{OutOfMemory}!failure_v1.Failure {
        return f;
    }

    fn fromFailure(_: *anyopaque, arena: Allocator, context: *const converter.Context, f: failure_v1.Failure) error{OutOfMemory}!failure_v1.Failure {
        var out = f;
        out.message = try arena.print("[{s}] {s}", .{ try nexusContextLabel(arena, context), f.message });
        return out;
    }
};

test "completion callback codecs, external storage, and failure converter use per-callback NexusContext on start and describe" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var codec_state: ContextKeyedCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{codec_state.codec()};
    var storage_state: ContextMemoryStorage = .{ .arena = a };
    const drivers = [_]converter.StorageDriver{storage_state.driver()};
    const ext_storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 0 };

    const op_ctx: converter.Context = .{ .namespace = "default", .nexus = .{ .endpoint = "src-ep", .service = "src-svc", .operation = "src-op" } };
    const cb1_ctx: converter.Context = .{ .namespace = "default", .nexus = .{ .endpoint = "", .service = "cb-svc-1", .operation = "cb-op-1" } };
    const cb2_ctx: converter.Context = .{ .namespace = "default", .nexus = .{ .endpoint = "", .service = "cb-svc-2", .operation = "cb-op-2" } };
    const no_nexus_ctx: converter.Context = .{ .namespace = "default" };

    // Build pre-encoded + stored DescribeNexusOperationExecutionResponse payloads for:
    // 1) Normal endpoint with two NexusHandler callbacks (one with encoded failure + details).
    const op_summary_stored = (try converter.encodeStoredPayloads(&codecs, &ext_storage, a, testing.io, &op_ctx, &.{try converter.toPayload(a, @as([]const u8, "op-summary"))}))[0];
    const cb1_src_stored = (try converter.encodeStoredPayloads(&codecs, &ext_storage, a, testing.io, &cb1_ctx, &.{try converter.toPayload(a, @as([]const u8, "cb1-ctx-value"))}))[0];
    const cb2_src_stored = (try converter.encodeStoredPayloads(&codecs, &ext_storage, a, testing.io, &cb2_ctx, &.{try converter.toPayload(a, @as([]const u8, "cb2-ctx-value"))}))[0];
    var cb1_details: common.Payloads = .{};
    try cb1_details.payloads.append(a, try converter.toPayload(a, @as([]const u8, "detail-secret")));
    var cb1_fail: failure_v1.Failure = .{
        .message = "cb1 failed",
        .failure_info = .{ .application_failure_info = .{ .details = cb1_details } },
    };
    try failure_mod.encodeAttributes(failure_v1.Failure, &cb1_fail, a);
    try @import("converter/storage.zig").encodeMessage(failure_v1.Failure, &cb1_fail, .{ .codecs = &codecs, .storage = &ext_storage }, a, testing.io, &cb1_ctx, &.{});

    var desc_resp: wfs.DescribeNexusOperationExecutionResponse = .{
        .run_id = "run-1",
        .info = .{
            .operation_id = "op-1",
            .run_id = "run-1",
            .endpoint = "src-ep",
            .service = "src-svc",
            .operation = "src-op",
            .status = .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
            .user_metadata = .{ .summary = op_summary_stored },
        },
    };
    try desc_resp.completion_callbacks.append(a, .{
        .info = .{
            .state = .CALLBACK_STATE_BACKING_OFF,
            .attempt = 2,
            .callback = .{ .variant = .{ .nexus_handler = .{
                .task_queue_name = "tq-1",
                .service = "cb-svc-1",
                .operation = "cb-op-1",
                .source_context = cb1_src_stored,
            } } },
            .last_attempt_failure = cb1_fail,
        },
    });
    try desc_resp.completion_callbacks.append(a, .{
        .info = .{
            .state = .CALLBACK_STATE_SUCCEEDED,
            .attempt = 1,
            .callback = .{ .variant = .{ .nexus_handler = .{
                .task_queue_name = "tq-2",
                .service = "cb-svc-2",
                .operation = "cb-op-2",
                .source_context = cb2_src_stored,
            } } },
        },
    });

    // 2) System endpoint describe response: op summary uses no-nexus, callback still uses cb1_ctx.
    const sys_summary_stored = (try converter.encodeStoredPayloads(&codecs, &ext_storage, a, testing.io, &no_nexus_ctx, &.{try converter.toPayload(a, @as([]const u8, "sys-summary"))}))[0];
    var sys_desc_resp: wfs.DescribeNexusOperationExecutionResponse = .{
        .run_id = "run-sys",
        .info = .{
            .operation_id = "op-sys",
            .run_id = "run-sys",
            .endpoint = nexus_system.endpoint,
            .service = "src-svc",
            .operation = "src-op",
            .status = .NEXUS_OPERATION_EXECUTION_STATUS_RUNNING,
            .user_metadata = .{ .summary = sys_summary_stored },
        },
    };
    try sys_desc_resp.completion_callbacks.append(a, .{
        .info = .{
            .state = .CALLBACK_STATE_SCHEDULED,
            .callback = .{ .variant = .{ .nexus_handler = .{
                .task_queue_name = "tq-1",
                .service = "cb-svc-1",
                .operation = "cb-op-1",
                .source_context = cb1_src_stored,
            } } },
        },
    });

    // Reset recording counters after fixture preparation.
    codec_state.seen.clearRetainingCapacity();
    codec_state.values_seen.clearRetainingCapacity();
    storage_state.store_contexts.clearRetainingCapacity();
    storage_state.retrieve_count = 0;

    const answers = [_]Answer{
        try startNexusOperationAnswer(a),
        try startNexusOperationAnswer(a),
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try encodeMessage(a, desc_resp) },
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try encodeMessage(a, sys_desc_resp) },
    };
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .codecs = &codecs,
        .external_storage = ext_storage,
        .failure_converter = CallbackFailureConverter.converter_(),
    });
    defer c.close();
    var server: Server = .{ .answers = &answers, .record = a };
    try connectToServer(&c, &server);

    const tenant_key = comptime propagation.key([]const u8, "tenant");
    var prop_values: propagation.Values = .init(a);
    try prop_values.put(tenant_key, "acme");

    const Callback = client_mod.NexusCompletionCallback;
    const cb_tagged: NexusContextTagged = .{};
    var h1 = try c.executeNexusOperationByName(void, "src-svc", "src-op", .{
        .endpoint = "src-ep",
        .id = "op-1",
        .summary = "src-summary",
        .context = &prop_values,
        .completion_callbacks = &.{
            .{ .task_queue = "tq-1", .service = "cb-svc-1", .operation = "cb-op-1", .source_context = Callback.SourceContext.of(&cb_tagged) },
            .{ .task_queue = "tq-2", .service = "cb-svc-2", .operation = "cb-op-2", .source_context = null },
        },
    }, NexusContextTagged{});
    defer h1.deinit();

    // Verify wire request carries storage references and each payload used its own context.
    const req1 = try decodeRequest(wfs.StartNexusOperationExecutionRequest, a, server.request(0).?);
    try testing.expect(converter.isStorageReference(req1.input.?));
    try testing.expect(converter.isStorageReference(req1.user_metadata.?.summary.?));
    const cb0_wire_sc = req1.completion_callbacks.items[0].variant.?.nexus_handler.source_context.?;
    try testing.expect(converter.isStorageReference(cb0_wire_sc));
    try testing.expect(req1.completion_callbacks.items[1].variant.?.nexus_handler.source_context == null);

    try testing.expectEqualDeep(&[_][]const u8{
        "encode nexus=src-ep/src-svc/src-op",
        "encode nexus=src-ep/src-svc/src-op",
        "encode nexus=/cb-svc-1/cb-op-1",
    }, codec_state.seen.items);
    for (codec_state.values_seen.items) |v| try testing.expectEqual(&prop_values, v);

    try testing.expectEqualDeep(&[_][]const u8{
        "nexus=src-ep/src-svc/src-op",
        "nexus=src-ep/src-svc/src-op",
        "nexus=/cb-svc-1/cb-op-1",
    }, storage_state.store_contexts.items);

    // Decode the stored input and callback source_context back to confirm the converter context hooks too.
    const decoded_in = (try converter.decodeStoredPayloads(&codecs, &ext_storage, .resolve, a, testing.io, &op_ctx, &.{req1.input.?}))[0];
    try testing.expectEqualStrings("nexus=src-ep/src-svc/src-op", try converter.fromPayload([]const u8, a, decoded_in));
    const decoded_cb_sc = (try converter.decodeStoredPayloads(&codecs, &ext_storage, .resolve, a, testing.io, &cb1_ctx, &.{cb0_wire_sc}))[0];
    try testing.expectEqualStrings("nexus=/cb-svc-1/cb-op-1", try converter.fromPayload([]const u8, a, decoded_cb_sc));

    // System endpoint start: source operation gets no-nexus, callback still gets nexus=/cb-svc-1/cb-op-1.
    codec_state.seen.clearRetainingCapacity();
    storage_state.store_contexts.clearRetainingCapacity();
    var h_sys = try c.executeNexusOperationByName(void, "src-svc", "src-op", .{
        .endpoint = nexus_system.endpoint,
        .id = "op-sys",
        .summary = "sys",
        .completion_callbacks = &.{
            .{ .task_queue = "tq-1", .service = "cb-svc-1", .operation = "cb-op-1", .source_context = Callback.SourceContext.of(&cb_tagged) },
        },
    }, NexusContextTagged{});
    defer h_sys.deinit();
    try testing.expectEqualDeep(&[_][]const u8{ "encode no-nexus", "encode no-nexus", "encode nexus=/cb-svc-1/cb-op-1" }, codec_state.seen.items);
    try testing.expectEqualDeep(&[_][]const u8{ "no-nexus", "no-nexus", "nexus=/cb-svc-1/cb-op-1" }, storage_state.store_contexts.items);

    // Describe on normal endpoint: operation summary under src-ep/src-svc/src-op, callbacks under ("", cb.service, cb.operation).
    codec_state.seen.clearRetainingCapacity();
    storage_state.retrieve_count = 0;
    const d1 = try h1.describe(a);
    try testing.expectEqualStrings("op-summary", d1.summary);
    try testing.expectEqual(@as(usize, 2), d1.completion_callbacks.len);
    const d_cb0 = d1.completion_callbacks[0];
    try testing.expectEqualStrings(
        "cb1-ctx-value",
        try converter.fromPayload([]const u8, a, d_cb0.raw.info.?.callback.?.variant.?.nexus_handler.source_context.?),
    );
    const d_fail = d_cb0.last_attempt_failure.?;
    try testing.expectEqualStrings("[nexus=/cb-svc-1/cb-op-1] cb1 failed", d_fail.message);
    try testing.expectEqualStrings(
        "detail-secret",
        try converter.fromPayload([]const u8, a, d_fail.failure_info.?.application_failure_info.details.?.payloads.items[0]),
    );
    try testing.expectEqualStrings(
        "cb2-ctx-value",
        try converter.fromPayload([]const u8, a, d1.completion_callbacks[1].raw.info.?.callback.?.variant.?.nexus_handler.source_context.?),
    );
    try testing.expectEqual(@as(usize, 5), storage_state.retrieve_count);
    try testing.expectEqualDeep(&[_][]const u8{
        "decode nexus=src-ep/src-svc/src-op",
        "decode nexus=/cb-svc-1/cb-op-1",
        "decode nexus=/cb-svc-1/cb-op-1",
        "decode nexus=/cb-svc-1/cb-op-1",
        "decode nexus=/cb-svc-2/cb-op-2",
    }, codec_state.seen.items);

    // Describe on system endpoint: op summary decodes with no-nexus, callback still decodes with nexus=/cb-svc-1/cb-op-1.
    codec_state.seen.clearRetainingCapacity();
    const d_sys = try h_sys.describe(a);
    try testing.expectEqualStrings("sys-summary", d_sys.summary);
    try testing.expectEqualStrings(
        "cb1-ctx-value",
        try converter.fromPayload([]const u8, a, d_sys.completion_callbacks[0].raw.info.?.callback.?.variant.?.nexus_handler.source_context.?),
    );
    try testing.expectEqualDeep(&[_][]const u8{ "decode no-nexus", "decode nexus=/cb-svc-1/cb-op-1" }, codec_state.seen.items);
}

test "NexusOperationHandle.describe lifts completion callbacks with CallbackState, timestamps, failure, and raw record" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // CallbackState enum values match the server proto enum and handle unknown values.
    const cb_state_info = @typeInfo(client_mod.CallbackState).@"enum";
    inline for (cb_state_info.field_names, cb_state_info.field_values) |field_name, value| {
        const upper = comptime blk: {
            var buf: [field_name.len]u8 = undefined;
            _ = std.ascii.upperString(&buf, field_name);
            break :blk buf;
        };
        const server_val = @field(enums.CallbackState, "CALLBACK_STATE_" ++ upper);
        try testing.expectEqual(value, @backingInt(server_val));
        try testing.expectEqualStrings(field_name, @field(client_mod.CallbackState, field_name).name());
    }

    var resp: wfs.DescribeNexusOperationExecutionResponse = .{
        .run_id = "run-1",
        .info = .{
            .operation_id = "op-1",
            .run_id = "run-1",
            .endpoint = "ep",
            .service = "svc",
            .operation = "op",
            .status = .NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED,
        },
    };
    try resp.completion_callbacks.append(arena, .{
        .trigger = .{ .operation_completed = .{} },
        .info = .{
            .callback = .{ .variant = .{ .nexus_handler = .{
                .task_queue_name = "cb-tq",
                .service = "cb-svc",
                .operation = "cb-op",
                .source_context = try converter.toPayload(arena, @as([]const u8, "ctx-1")),
            } } },
            .registration_time = .{ .seconds = 1000, .nanos = 500 },
            .state = .CALLBACK_STATE_BACKING_OFF,
            .attempt = 3,
            .last_attempt_complete_time = .{ .seconds = 1010, .nanos = 250 },
            .last_attempt_failure = .{ .message = "handler unavailable" },
            .next_attempt_schedule_time = .{ .seconds = 1020 },
            .blocked_reason = "rate limited",
            .request_id = "cb-req-1",
        },
    });
    try resp.completion_callbacks.append(arena, .{
        .info = .{
            .state = @fromBackingInt(@as(i32, 99)),
            .attempt = 0,
        },
    });
    try resp.completion_callbacks.append(arena, .{
        .trigger = .{ .operation_completed = .{} },
        .info = null,
    });

    const answers = [_]Answer{
        .{ .rpc = "DescribeNexusOperationExecution", .proto = try encodeMessage(arena, resp) },
    };
    var r: Recorded = undefined;
    try r.start(&answers);
    defer r.deinit();

    var h = try r.client.getNexusOperationHandle(void, "op-1", "run-1");
    defer h.deinit();
    const d = try h.describe(arena);
    try testing.expectEqual(@as(usize, 3), d.completion_callbacks.len);

    const cb0 = d.completion_callbacks[0];
    try testing.expectEqual(client_mod.CallbackState.backing_off, cb0.state);
    try testing.expectEqualStrings("backing_off", cb0.state.name());
    try testing.expectEqual(@as(i32, 3), cb0.attempt);
    try testing.expectEqual(@as(i96, 1000 * std.time.ns_per_s + 500), cb0.registration_time.?.nanoseconds);
    try testing.expectEqual(@as(i96, 1010 * std.time.ns_per_s + 250), cb0.last_attempt_complete_time.?.nanoseconds);
    try testing.expectEqual(@as(i96, 1020 * std.time.ns_per_s), cb0.next_attempt_schedule_time.?.nanoseconds);
    try testing.expectEqualStrings("handler unavailable", cb0.last_attempt_failure.?.message);
    try testing.expectEqualStrings("rate limited", cb0.blocked_reason);
    try testing.expectEqualStrings("cb-req-1", cb0.request_id);
    try testing.expect(cb0.raw.trigger.?.operation_completed != null);
    try testing.expectEqualStrings("cb-tq", cb0.raw.info.?.callback.?.variant.?.nexus_handler.task_queue_name);
    try testing.expectEqualStrings("ctx-1", try converter.fromPayload([]const u8, arena, cb0.raw.info.?.callback.?.variant.?.nexus_handler.source_context.?));

    const cb1 = d.completion_callbacks[1];
    try testing.expectEqual(@as(i32, 99), @backingInt(cb1.state));
    try testing.expectEqualStrings("unknown", cb1.state.name());
    try testing.expectEqual(@as(i32, 0), cb1.attempt);
    try testing.expect(cb1.registration_time == null);
    try testing.expect(cb1.last_attempt_complete_time == null);
    try testing.expect(cb1.next_attempt_schedule_time == null);
    try testing.expect(cb1.last_attempt_failure == null);
    try testing.expectEqualStrings("", cb1.blocked_reason);
    try testing.expectEqualStrings("", cb1.request_id);

    const cb2 = d.completion_callbacks[2];
    try testing.expectEqual(client_mod.CallbackState.unspecified, cb2.state);
    try testing.expectEqual(@as(i32, 0), cb2.attempt);
    try testing.expect(cb2.raw.info == null);
    try testing.expect(cb2.raw.trigger.?.operation_completed != null);
}

test "completion callback source_context is encoded once per try when a client interceptor retries next" {
    const icp = @import("interceptor.zig");
    const RetryOnce = struct {
        source_ctx_encoding_before_retry: ?[]const u8 = null,

        pub fn call(self: *@This(), input: *icp.ClientCall, next: icp.Client.Next) icp.ClientError!void {
            next.call(input) catch {
                const req = input.request(wfs.StartNexusOperationExecutionRequest).?;
                self.source_ctx_encoding_before_retry = converter.encodingOf(req.completion_callbacks.items[0].variant.?.nexus_handler.source_context.?);
                return next.call(input);
            };
        }
    };

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var codec_state: ContextKeyedCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{codec_state.codec()};
    var retry: RetryOnce = .{};
    const interceptors = [_]icp.Client{icp.Client.from(RetryOnce, &retry)};
    const answers = [_]Answer{
        .{ .rpc = start_nexus_rpc, .proto = "", .status_code = 3, .message = "first try refused" },
        try startNexusOperationAnswer(a),
    };
    var c = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .codecs = &codecs,
        .interceptors = &interceptors,
    });
    defer c.close();
    var server: Server = .{ .answers = &answers, .record = a };
    try connectToServer(&c, &server);

    const Callback = client_mod.NexusCompletionCallback;
    var h = try c.executeNexusOperationByName(void, "src-svc", "src-op", .{
        .endpoint = "src-ep",
        .id = "op-retry",
        .summary = "sum-value",
        .completion_callbacks = &.{.{
            .task_queue = "tq",
            .service = "cb-svc",
            .operation = "cb-op",
            .source_context = Callback.SourceContext.of("ctx-value"),
        }},
    }, @as([]const u8, "in-value"));
    defer h.deinit();

    try testing.expectEqual(@as(usize, 2), server.callCount());
    try testing.expectEqualStrings("json/plain", retry.source_ctx_encoding_before_retry.?);

    const op_ctx: converter.Context = .{ .namespace = "default", .nexus = .{ .endpoint = "src-ep", .service = "src-svc", .operation = "src-op" } };
    const cb_ctx: converter.Context = .{ .namespace = "default", .nexus = .{ .endpoint = "", .service = "cb-svc", .operation = "cb-op" } };
    for (0..2) |i| {
        const req = try decodeRequest(wfs.StartNexusOperationExecutionRequest, a, server.request(i).?);
        const decoded_in = try ContextKeyedCodec.decode(&codec_state, a, testing.io, &op_ctx, &.{req.input.?});
        try testing.expectEqualStrings("json/plain", converter.encodingOf(decoded_in[0]).?);
        try testing.expectEqualStrings("in-value", try converter.fromPayload([]const u8, a, decoded_in[0]));
        const decoded_sum = try ContextKeyedCodec.decode(&codec_state, a, testing.io, &op_ctx, &.{req.user_metadata.?.summary.?});
        try testing.expectEqualStrings("json/plain", converter.encodingOf(decoded_sum[0]).?);
        try testing.expectEqualStrings("sum-value", try converter.fromPayload([]const u8, a, decoded_sum[0]));
        const decoded_sc = try ContextKeyedCodec.decode(&codec_state, a, testing.io, &cb_ctx, &.{req.completion_callbacks.items[0].variant.?.nexus_handler.source_context.?});
        try testing.expectEqualStrings("json/plain", converter.encodingOf(decoded_sc[0]).?);
        try testing.expectEqualStrings("ctx-value", try converter.fromPayload([]const u8, a, decoded_sc[0]));
    }
}
