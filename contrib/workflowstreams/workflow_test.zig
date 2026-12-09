//! The workflow side on a dev server: external publish, dedup, the offset query, polls with
//! a topic filter, workflow-side publish, the three failure types, getState's publisher TTL,
//! continue-as-new, and the real Client end to end (publish, flush, close, getOffset, a
//! subscription that follows continue-as-new and ends when the workflow completes, and
//! initFromActivity).

const std = @import("std");
const temporal = @import("temporal");
const types = @import("types.zig");
const codec = @import("codec.zig");
const workflow_side = @import("workflow.zig");
const client_side = @import("client.zig");
const workflow = temporal.workflow;
const converter = temporal.converter;
const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;

const WorkflowStream = workflow_side.WorkflowStream;
const WorkflowStreamState = types.WorkflowStreamState;

const Finish = workflow.SignalDef("finish", fn () void);
const Continue = workflow.SignalDef("continue", fn () void);
const Detach = workflow.SignalDef("detach", fn () void);
const Truncate = workflow.UpdateDef("truncate", fn (i64) void);
const GetState = workflow.UpdateDef("get_state", fn (i64) WorkflowStreamState);

/// Hosts a stream until `finish`, or continues as new with the stream's state on `continue`.
const Host = struct {
    ctx: *workflow.Context,
    stream: *WorkflowStream,
    finished: bool = false,
    continuing: bool = false,

    fn finish(h: *Host) void {
        h.finished = true;
    }
    fn startContinue(h: *Host) void {
        h.continuing = true;
    }
    fn detach(h: *Host) void {
        h.stream.detachPollers();
    }
    fn truncate(h: *Host, up_to: i64) !void {
        try h.stream.truncate(up_to);
    }
    fn getState(h: *Host, ttl_seconds: i64) !WorkflowStreamState {
        return h.stream.getState(.fromSeconds(ttl_seconds));
    }
    fn done(h: *Host) bool {
        return h.finished or h.continuing;
    }
    fn args(_: void, state: WorkflowStreamState) HostWorkflow.Args {
        return .{state};
    }
};

fn hostWorkflow(ctx: *workflow.Context, prior: ?WorkflowStreamState) !void {
    const h = try ctx.allocator().create(Host);
    h.* = .{ .ctx = ctx, .stream = try WorkflowStream.init(ctx, prior) };
    try ctx.setSignalHandler(Finish, h, Host.finish);
    try ctx.setSignalHandler(Continue, h, Host.startContinue);
    try ctx.setSignalHandler(Detach, h, Host.detach);
    try ctx.setUpdateHandler(Truncate, h, Host.truncate);
    try ctx.setUpdateHandler(GetState, h, Host.getState);
    try ctx.await(h, Host.done);
    if (h.continuing) return h.stream.continueAsNew(HostWorkflow, .{}, {}, Host.args);
}
const HostWorkflow = workflow.Def("WorkflowStreamHost", hostWorkflow);

/// Publishes from workflow code: a ready binary Payload and a value, then returns the offset.
fn workflowPublish(ctx: *workflow.Context) !i64 {
    const stream = try WorkflowStream.init(ctx, null);
    const events = try stream.topic("events");
    var payload: converter.Payload = .{ .data = "hi" };
    try payload.metadata.append(ctx.allocator(), .{ .key = "encoding", .value = "binary/plain" });
    try events.publish(payload);
    try events.publish(@as(i64, 42));
    try testing.expectEqualStrings("events", (try stream.topic("events")).name());
    const a = ctx.allocator();
    const first = try codec.decodePayloadWire(a, stream.log.items[0].data);
    try testing.expectEqualStrings("binary/plain", converter.encodingOf(first).?);
    try testing.expectEqualStrings("hi", first.data);
    const second = try codec.decodePayloadWire(a, stream.log.items[1].data);
    try testing.expectEqual(@as(i64, 42), try converter.fromPayload(i64, a, second));
    return stream.offset();
}
const WorkflowPublish = workflow.Def("WorkflowStreamPublish", workflowPublish);

fn publishFromActivity(ctx: *temporal.activity.Context) !void {
    const c = try client_side.Client.initFromActivity(ctx, .{});
    defer c.deinit();
    try c.topic("act").publish("from-activity", false);
    try c.close();
}
const PublishFromActivity = temporal.activity.Def("WorkflowStreamPublishFromActivity", publishFromActivity);

/// Runs `PublishFromActivity`, whose signal the stream has handled once the activity has
/// completed, and returns the offset.
fn activityPublisher(ctx: *workflow.Context) !i64 {
    const stream = try WorkflowStream.init(ctx, null);
    try ctx.executeActivity(PublishFromActivity, .{ .start_to_close_timeout = .fromSeconds(30) }, .{}).get();
    return stream.offset();
}
const ActivityPublisher = workflow.Def("WorkflowStreamActivityPublisher", activityPublisher);

const TopicValue = struct { topic: []const u8, value: []const u8 };

fn publishInput(a: Allocator, publisher_id: []const u8, sequence: i64, entries: []const TopicValue) !types.PublishInput {
    const items = try a.alloc(types.PublishEntry, entries.len);
    for (items, entries) |*out, e| out.* = .{ .topic = e.topic, .data = try codec.encodePayloadWire(a, try converter.toPayload(a, e.value)) };
    return .{ .items = items, .publisher_id = publisher_id, .sequence = sequence };
}

fn itemText(a: Allocator, item: types.WireItem) ![]const u8 {
    return converter.fromPayload([]const u8, a, try codec.decodePayloadWire(a, item.data));
}

fn expectFailure(failure: ?temporal.Failure, error_type: []const u8, non_retryable: bool) !void {
    const f = failure orelse return error.TestExpectedFailure;
    try testing.expectEqualStrings(error_type, temporal.failure.applicationType(f).?);
    try testing.expectEqual(non_retryable, f.failure_info.?.application_failure_info.non_retryable);
}

test "external publishes are deduplicated by publisher and sequence, and the offset query counts them" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(HostWorkflow);
    var run = try env.startWorkflow(HostWorkflow, .{}, .{null});
    defer run.deinit();

    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "pub1", 1, &.{ .{ .topic = "events", .value = "a" }, .{ .topic = "events", .value = "b" } })});
    try testing.expectEqual(@as(i64, 2), try env.queryWorkflow(types.OffsetQuery, a, run.id, .{}));
    // The same publisher and sequence again is dropped; the next sequence is kept.
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "pub1", 1, &.{.{ .topic = "events", .value = "dup" }})});
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "pub1", 2, &.{.{ .topic = "events", .value = "c" }})});
    // No publisher ID: never deduplicated. An entry that does not decode is skipped alone.
    const bad = try publishInput(a, "", 0, &.{ .{ .topic = "events", .value = "d" }, .{ .topic = "events", .value = "e" } });
    @constCast(bad.items)[1].data = "%%%";
    try env.signalWorkflow(types.PublishSignal, run.id, .{bad});
    try testing.expectEqual(@as(i64, 4), try env.queryWorkflow(types.OffsetQuery, a, run.id, .{}));

    const polled = try env.updateWorkflow(types.PollUpdate, a, run.id, .{.{}}, null);
    try testing.expectEqual(@as(usize, 4), polled.items.len);
    for (polled.items, [_][]const u8{ "a", "b", "c", "d" }, 0..) |item, want, i| {
        try testing.expectEqualStrings(want, try itemText(a, item));
        try testing.expectEqual(@as(i64, @intCast(i)), item.offset);
    }

    try env.signalWorkflow(Finish, run.id, .{});
    try env.getResult(HostWorkflow, &run, a, null);
}

test "a poll returns only its topics' items with their global offsets" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(HostWorkflow);
    try env.registerWorkflow(WorkflowPublish);
    var run = try env.startWorkflow(HostWorkflow, .{}, .{null});
    defer run.deinit();

    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "pub1", 1, &.{ .{ .topic = "a", .value = "1" }, .{ .topic = "b", .value = "2" }, .{ .topic = "a", .value = "3" } })});
    const topics = [_][]const u8{"a"};
    const result = try env.updateWorkflow(types.PollUpdate, a, run.id, .{.{ .topics = &topics }}, null);
    try testing.expectEqual(@as(usize, 2), result.items.len);
    try testing.expectEqualStrings("a", result.items[0].topic);
    try testing.expectEqual(@as(i64, 0), result.items[0].offset);
    try testing.expectEqual(@as(i64, 2), result.items[1].offset);
    try testing.expectEqualStrings("3", try itemText(a, result.items[1]));
    try testing.expectEqual(@as(i64, 3), result.next_offset);
    try testing.expect(!result.more_ready);

    // A poll from the end waits until something is published.
    var waiting = try env.client.updateWorkflow(types.PollUpdate, run.id, "", .{.{ .from_offset = 3 }}, .{ .wait_for_stage = .accepted });
    defer waiting.deinit();
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "pub1", 2, &.{.{ .topic = "b", .value = "4" }})});
    const later = try waiting.get(a);
    try testing.expectEqual(@as(usize, 1), later.items.len);
    try testing.expectEqual(@as(i64, 3), later.items[0].offset);
    try testing.expectEqual(@as(i64, 4), later.next_offset);

    try env.signalWorkflow(Finish, run.id, .{});
    try env.getResult(HostWorkflow, &run, a, null);

    // Workflow-side publish: a ready Payload as it is, a value through the converter.
    try testing.expectEqual(@as(i64, 2), try env.executeWorkflow(WorkflowPublish, .{}, a, null));
}

test "truncate, a truncated offset and a poll while draining fail with their failure types" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(HostWorkflow);
    var run = try env.startWorkflow(HostWorkflow, .{}, .{null});
    defer run.deinit();
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "pub1", 1, &.{ .{ .topic = "t", .value = "0" }, .{ .topic = "t", .value = "1" }, .{ .topic = "t", .value = "2" } })});

    var failure: ?temporal.Failure = null;
    try testing.expectError(error.UpdateFailed, env.updateWorkflow(Truncate, a, run.id, .{4}, &failure));
    try expectFailure(failure, types.error_type_truncate_out_of_range, true);
    try testing.expectEqualStrings("cannot truncate to offset 4: only 3 items exist", failure.?.message);

    // A poll waiting from offset 3 when truncation passes it fails too.
    var waiting = try env.client.updateWorkflow(types.PollUpdate, run.id, "", .{.{ .from_offset = 1 }}, .{ .wait_for_stage = .accepted });
    defer waiting.deinit();
    _ = try waiting.get(a);
    try env.updateWorkflow(Truncate, a, run.id, .{2}, null);
    // At or before the base offset: nothing happens.
    try env.updateWorkflow(Truncate, a, run.id, .{1}, null);
    try testing.expectEqual(@as(i64, 3), try env.queryWorkflow(types.OffsetQuery, a, run.id, .{}));

    failure = null;
    try testing.expectError(error.UpdateFailed, env.updateWorkflow(types.PollUpdate, a, run.id, .{.{ .from_offset = 1 }}, &failure));
    try expectFailure(failure, types.error_type_truncated_offset, true);
    try testing.expectEqualStrings("requested offset 1 has been truncated; current base offset is 2", failure.?.message);
    const rest = try env.updateWorkflow(types.PollUpdate, a, run.id, .{.{}}, null);
    try testing.expectEqual(@as(usize, 1), rest.items.len);
    try testing.expectEqual(@as(i64, 2), rest.items[0].offset);

    // A poll that is waiting when the stream detaches returns what is available: nothing.
    var parked = try env.client.updateWorkflow(types.PollUpdate, run.id, "", .{.{ .from_offset = 3 }}, .{ .wait_for_stage = .accepted });
    defer parked.deinit();
    try env.signalWorkflow(Detach, run.id, .{});
    const drained = try parked.get(a);
    try testing.expectEqual(@as(usize, 0), drained.items.len);
    try testing.expectEqual(@as(i64, 3), drained.next_offset);

    // The validator's ctx.fail reaches the caller as an application failure of its type.
    failure = null;
    try testing.expectError(error.UpdateFailed, env.updateWorkflow(types.PollUpdate, a, run.id, .{.{}}, &failure));
    try expectFailure(failure, types.error_type_stream_draining, false);
    try testing.expectEqualStrings("workflow is draining for continue-as-new", failure.?.message);

    try env.signalWorkflow(Finish, run.id, .{});
    try env.getResult(HostWorkflow, &run, a, null);

    // A prior state whose log item does not decode fails the stream's init.
    const bad: WorkflowStreamState = .{ .log = &.{.{ .topic = "t", .data = "%%%" }} };
    failure = null;
    try testing.expectError(error.WorkflowFailed, env.executeWorkflow(HostWorkflow, .{bad}, a, &failure));
    try testing.expectEqualStrings("InvalidState", temporal.failure.applicationType(failure.?).?);
}

test "getState drops publishers past the TTL, sorts the rest, and continue-as-new carries the log and base offset" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(HostWorkflow);
    var run = try env.startWorkflow(HostWorkflow, .{}, .{null});
    defer run.deinit();
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "zzzz", 5, &.{ .{ .topic = "t", .value = "0" }, .{ .topic = "t", .value = "1" } })});
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "aaaa", 1, &.{.{ .topic = "t", .value = "2" }})});

    const kept = try env.updateWorkflow(GetState, a, run.id, .{3600}, null);
    try expectKeys(&.{ "aaaa", "zzzz" }, kept.publisher_sequences.map.keys());
    try testing.expectEqualSlices(i64, &.{ 1, 5 }, kept.publisher_sequences.map.values());
    try expectKeys(&.{ "aaaa", "zzzz" }, kept.publisher_last_seen.map.keys());
    const now_seconds: f64 = @floatFromInt(Io.Clock.real.now(testing.io).toSeconds());
    for (kept.publisher_last_seen.map.values()) |seen| {
        try testing.expectEqual(@floor(seen), seen);
        try testing.expect(@abs(now_seconds - seen) < 600);
    }
    try testing.expectEqual(@as(usize, 3), kept.log.len);
    for (kept.log) |item| try testing.expectEqual(@as(i64, 0), item.offset);
    // A TTL of 0 keeps no publisher.
    const expired = try env.updateWorkflow(GetState, a, run.id, .{0}, null);
    try testing.expectEqual(@as(usize, 0), expired.publisher_sequences.map.count());
    try testing.expectEqual(@as(usize, 0), expired.publisher_last_seen.map.count());

    try env.updateWorkflow(Truncate, a, run.id, .{1}, null);
    const first_run_id = try a.dupe(u8, run.run_id);
    try env.signalWorkflow(Continue, run.id, .{});
    const second_run_id = try awaitNewRun(env, a, run.id, first_run_id);

    try testing.expectEqual(@as(i64, 3), try env.queryWorkflow(types.OffsetQuery, a, run.id, .{}));
    const carried = try env.updateWorkflow(types.PollUpdate, a, run.id, .{.{}}, null);
    try testing.expectEqual(@as(usize, 2), carried.items.len);
    try testing.expectEqual(@as(i64, 1), carried.items[0].offset);
    try testing.expectEqualStrings("1", try itemText(a, carried.items[0]));
    // The publishers' dedup state came along: zzzz's sequence 5 is still a duplicate.
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "zzzz", 5, &.{.{ .topic = "t", .value = "dup" }})});
    try testing.expectEqual(@as(i64, 3), try env.queryWorkflow(types.OffsetQuery, a, run.id, .{}));

    try env.signalWorkflow(Finish, run.id, .{});
    var second = try env.client.getWorkflow(void, run.id, second_run_id);
    defer second.deinit();
    try env.getResult(HostWorkflow, &second, a, null);
}

fn expectKeys(want: []const []const u8, got: []const []const u8) !void {
    try testing.expectEqual(want.len, got.len);
    for (want, got) |w, g| try testing.expectEqualStrings(w, g);
}

/// Waits until the latest run of `workflow_id` is not `old_run_id`; returns its run ID.
fn awaitNewRun(env: *temporal.testing.WorkflowEnvironment, a: Allocator, workflow_id: []const u8, old_run_id: []const u8) ![]const u8 {
    while (true) {
        const d = try env.client.describeWorkflow(a, workflow_id, "");
        if (!std.mem.eql(u8, d.run_id, old_run_id)) return d.run_id;
        try testing.io.sleep(.fromMilliseconds(20), .awake);
    }
}

const Collected = struct { topic: []const u8, text: []const u8, offset: i64 };

/// Reads `sub` until it ends, setting `got_all` once `want` items are in.
fn collect(sub: *client_side.Subscription, a: Allocator, out: *std.ArrayList(Collected), want: usize, got_all: *Io.Event) !void {
    while (try sub.next()) |item| {
        try out.append(a, .{ .topic = try a.dupe(u8, item.topic), .text = try converter.fromPayload([]const u8, a, item.data), .offset = item.offset });
        if (out.items.len == want) got_all.set(testing.io);
    }
}

test "a Client publishes with dedup, flushes, closes, reads the offset, and subscribes across continue-as-new until the workflow completes" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(HostWorkflow);
    var run = try env.startWorkflow(HostWorkflow, .{}, .{null});
    defer run.deinit();
    const first_run_id = try a.dupe(u8, run.run_id);

    const streams = try client_side.Client.init(&env.client, run.id, .{ .batch_interval = .fromMilliseconds(50) });
    defer streams.deinit();
    try streams.topic("t").publish("a", false);
    try streams.topic("t").publish("b", false);
    try streams.flush();
    try testing.expectEqual(@as(i64, 2), try streams.getOffset());
    // The batch sent again, with the client's publisher ID and sequence, is dropped.
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, &streams.publisher.publisher_id, 1, &.{.{ .topic = "t", .value = "dup" }})});
    try testing.expectEqual(@as(i64, 2), try streams.getOffset());

    var sub = try streams.subscribe(.{ .poll_cooldown = .fromMilliseconds(20) });
    defer sub.deinit();
    var got: std.ArrayList(Collected) = .empty;
    var got_all: Io.Event = .unset;
    var task = try testing.io.concurrent(collect, .{ &sub, a, &got, 4, &got_all });
    var awaited = false;
    defer if (!awaited) task.cancel(testing.io) catch {};

    try env.signalWorkflow(Continue, run.id, .{});
    const second_run_id = try awaitNewRun(env, a, run.id, first_run_id);
    try streams.topic("t").publish("c", false);
    try streams.topic("u").publish("d", true);
    try streams.close();
    try testing.expectEqual(@as(i64, 4), try streams.getOffset());
    // The workflow ends once the subscriber has everything; it then sees the end as null.
    try got_all.wait(testing.io);
    try env.signalWorkflow(Finish, run.id, .{});
    awaited = true;
    try task.await(testing.io);

    try testing.expectEqual(@as(usize, 4), got.items.len);
    for (got.items, [_][]const u8{ "a", "b", "c", "d" }, 0..) |item, want, i| {
        try testing.expectEqualStrings(want, item.text);
        try testing.expectEqual(@as(i64, @intCast(i)), item.offset);
    }
    try testing.expectEqualStrings("u", got.items[3].topic);
    var second = try env.client.getWorkflow(void, run.id, second_run_id);
    defer second.deinit();
    try env.getResult(HostWorkflow, &second, a, null);
}

test "a Client from an activity publishes to the activity's workflow" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(ActivityPublisher);
    try env.registerActivity(PublishFromActivity);
    try testing.expectEqual(@as(i64, 1), try env.executeWorkflow(ActivityPublisher, .{}, a, null));
}

test "a Client from a standalone activity, which has no workflow, is error.NoParentWorkflow" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    var env: temporal.testing.ActivityEnvironment = .init(testing.io);
    env.info.workflow_id = "";
    env.info.workflow_run_id = "";
    env.info.workflow_type = "";
    try testing.expectError(error.NoParentWorkflow, env.executeActivity(PublishFromActivity, .{}, arena_state.allocator()));
    // With a workflow but no client: error.NoClient.
    var with_workflow: temporal.testing.ActivityEnvironment = .init(testing.io);
    try testing.expectError(error.NoClient, with_workflow.executeActivity(PublishFromActivity, .{}, arena_state.allocator()));
}

test "offsets far out of range neither overflow a poll nor truncate" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(HostWorkflow);
    // A base offset below zero, as a hostile or corrupt prior state may carry.
    const prior: WorkflowStreamState = .{ .base_offset = -5 };
    var run = try env.startWorkflow(HostWorkflow, .{}, .{prior});
    defer run.deinit();
    try env.signalWorkflow(types.PublishSignal, run.id, .{try publishInput(a, "", 0, &.{.{ .topic = "t", .value = "0" }})});

    var failure: ?temporal.Failure = null;
    try testing.expectError(error.UpdateFailed, env.updateWorkflow(Truncate, a, run.id, .{std.math.maxInt(i64)}, &failure));
    try expectFailure(failure, types.error_type_truncate_out_of_range, true);
    try env.updateWorkflow(Truncate, a, run.id, .{std.math.minInt(i64)}, null);

    // maxInt(i64) - (-5) does not fit an i64: the poll waits past the end of the log, and
    // returns nothing once the stream detaches.
    var parked = try env.client.updateWorkflow(types.PollUpdate, run.id, "", .{.{ .from_offset = std.math.maxInt(i64) }}, .{ .wait_for_stage = .accepted });
    defer parked.deinit();
    try env.signalWorkflow(Detach, run.id, .{});
    const drained = try parked.get(a);
    try testing.expectEqual(@as(usize, 0), drained.items.len);
    try testing.expectEqual(@as(i64, -4), drained.next_offset);

    try env.signalWorkflow(Finish, run.id, .{});
    try env.getResult(HostWorkflow, &run, a, null);
}
