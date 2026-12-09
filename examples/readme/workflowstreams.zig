//! README.md examples. The code between `// example: <id>` and `// end-example` is copied into
//! README.md by `zig build readme`; edit it here, never in README.md.

const std = @import("std");
const temporal = @import("temporal");
const workflowstreams = @import("temporal_workflowstreams");

const testing = std.testing;
const WorkflowEnvironment = temporal.testing.WorkflowEnvironment;

// example: workflowstreams-workflow
const workflow = temporal.workflow;
const WorkflowStream = workflowstreams.WorkflowStream;

pub const OrderInput = struct {
    order_id: []const u8,
    /// Set by the previous run when the workflow continues as new.
    stream_state: ?workflowstreams.WorkflowStreamState = null,
};

pub const Close = workflow.SignalDef("close", fn () void);

const Order = struct {
    closed: bool = false,

    fn close(o: *Order) void {
        o.closed = true;
    }
    fn isClosed(o: *Order) bool {
        return o.closed;
    }
};

fn order(ctx: *workflow.Context, input: OrderInput) ![]const u8 {
    // Before the workflow first blocks: it registers the stream's signal, update and query.
    const stream = try WorkflowStream.init(ctx, input.stream_state);
    const status = try stream.topic("status");
    try status.publish("received");
    try status.publish("shipped");

    const o = try ctx.allocator().create(Order);
    o.* = .{};
    try ctx.setSignalHandler(Close, o, Order.close);
    try ctx.await(o, Order.isClosed);
    // Let waiting polls return before the run ends.
    stream.detachPollers();
    try ctx.await(ctx, workflow.Context.allHandlersFinished);
    return "done";
}
pub const OrderWorkflow = workflow.Def("OrderWorkflow", order);
// end-example

// example: workflowstreams-client
/// Publishes progress to the order's stream from outside the workflow, reads the stream's
/// `status` topic until the order has shipped, then closes the workflow.
fn followOrder(client: *temporal.client.Client, arena: std.mem.Allocator, order_id: []const u8, statuses: *std.ArrayList([]const u8)) !void {
    const streams = try workflowstreams.Client.init(client, order_id, .{});
    defer streams.deinit();
    try streams.topic("progress").publish(@as(u32, 40), false);
    try streams.close(); // sends what is buffered

    var sub = try streams.topic("status").subscribe(0);
    defer sub.deinit();
    while (try sub.next()) |item| {
        const text = try temporal.converter.fromPayload([]const u8, arena, item.data);
        try statuses.append(arena, text);
        if (std.mem.eql(u8, text, "shipped")) break;
    }
    try client.signalWorkflow(Close, order_id, "", .{});
}
// end-example

test "an order's subscriber sees its statuses until the workflow completes" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(OrderWorkflow);
    var run = try env.startWorkflow(OrderWorkflow, .{ .id = "order-1" }, .{.{ .order_id = "order-1" }});
    defer run.deinit();
    var statuses: std.ArrayList([]const u8) = .empty;
    try followOrder(&env.client, a, run.id, &statuses);
    try testing.expectEqual(@as(usize, 2), statuses.items.len);
    try testing.expectEqualStrings("received", statuses.items[0]);
    try testing.expectEqualStrings("shipped", statuses.items[1]);
    try testing.expectEqualStrings("done", try env.getResult(OrderWorkflow, &run, a, null));
}
