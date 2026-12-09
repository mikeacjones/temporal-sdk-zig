//! Tests for the workflowstreams sample. The four workflow tests run on the time-skipping
//! server, so the workflows' timers fire at once; `OrderWorkflow`'s test replaces
//! `ChargeCard` with a stand-in. The last test runs `OrderWorkflow` with the real `ChargeCard`
//! on a dev server and consumes its stream through a subscription, publishing from both the
//! workflow and the activity.

const std = @import("std");
const temporal = @import("temporal");
const workflowstreams = @import("temporal_workflowstreams");
const streams = @import("workflowstreams.zig");

const testing = std.testing;
const WorkflowEnvironment = temporal.testing.WorkflowEnvironment;

/// Answers like `ChargeCard` without publishing. It never fails: a failed activity would be
/// retried, not fail the test. The result names the order, so the test checks the argument.
fn standInChargeCard(ctx: *temporal.activity.Context, order_id: []const u8) ![]const u8 {
    return std.fmt.allocPrint(ctx.allocator(), "charge-{s}", .{order_id});
}

test "OrderWorkflow returns the charge ID from ChargeCard" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const env = try WorkflowEnvironment.startTimeSkipping(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(streams.OrderWorkflow);
    try env.registerActivityAs(streams.ChargeCard, standInChargeCard);

    const result = try env.executeWorkflow(streams.OrderWorkflow, .{.{ .order_id = "order-42" }}, arena.allocator(), null);
    try testing.expectEqualStrings("charge-order-42", result);
}

test "PipelineWorkflow publishes every stage and completes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const env = try WorkflowEnvironment.startTimeSkipping(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(streams.PipelineWorkflow);

    const result = try env.executeWorkflow(streams.PipelineWorkflow, .{.{ .pipeline_id = "p1" }}, arena.allocator(), null);
    try testing.expectEqualStrings("pipeline p1 done", result);
}

test "HubWorkflow closes on the close signal" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const env = try WorkflowEnvironment.startTimeSkipping(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(streams.HubWorkflow);

    var run = try env.startWorkflow(streams.HubWorkflow, .{}, .{.{ .hub_id = "newsroom" }});
    defer run.deinit();
    // The signal arrives a second into the run, as in the test this one ports.
    try env.sleep(.fromSeconds(1));
    try env.signalWorkflow(streams.Close, run.id, .{});
    try testing.expectEqualStrings("hub newsroom closed", try env.getResult(streams.HubWorkflow, &run, a, null));
}

test "TickerWorkflow emits every tick while truncating" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const env = try WorkflowEnvironment.startTimeSkipping(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(streams.TickerWorkflow);

    const result = try env.executeWorkflow(streams.TickerWorkflow, .{.{ .count = 12, .keep_last = 5, .truncate_every = 5 }}, arena.allocator(), null);
    try testing.expectEqualStrings("ticker emitted 12 events", result);
}

test "OrderWorkflow on a dev server: a subscriber sees the workflow's status events and the activity's progress events" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(streams.OrderWorkflow);
    try env.registerActivity(streams.ChargeCard);

    var run = try env.startWorkflow(streams.OrderWorkflow, .{ .id = "workflow-streams-order-test" }, .{.{ .order_id = "order-42" }});
    defer run.deinit();

    const stream = try workflowstreams.Client.init(&env.client, run.id, .{});
    defer stream.deinit();
    defer stream.close() catch {};

    var sub = try stream.subscribe(.{ .topics = &.{ streams.topic_status, streams.topic_progress } });
    defer sub.deinit();
    var statuses: std.ArrayList([]const u8) = .empty;
    var progress: std.ArrayList([]const u8) = .empty;
    while (try sub.next()) |item| {
        if (std.mem.eql(u8, item.topic, streams.topic_status)) {
            const event = try temporal.converter.fromPayload(streams.StatusEvent, a, item.data);
            try testing.expectEqualStrings("order-42", event.order_id);
            try statuses.append(a, event.kind);
            if (std.mem.eql(u8, event.kind, "complete")) break;
        } else {
            try testing.expectEqualStrings(streams.topic_progress, item.topic);
            const event = try temporal.converter.fromPayload(streams.ProgressEvent, a, item.data);
            try progress.append(a, event.message);
        }
    } else return error.TestUnexpectedResult;

    try testing.expectEqual(@as(usize, 3), statuses.items.len);
    for ([_][]const u8{ "received", "shipped", "complete" }, statuses.items) |want, got| try testing.expectEqualStrings(want, got);
    // The activity's two events, then the workflow's charge ID, all before "complete".
    try testing.expectEqual(@as(usize, 3), progress.items.len);
    for ([_][]const u8{ "charging card...", "card charged", "charge id: charge-order-42" }, progress.items) |want, got| try testing.expectEqualStrings(want, got);
    try testing.expectEqualStrings("charge-order-42", try env.getResult(streams.OrderWorkflow, &run, a, null));
}
