//! Workflow streams: a durable publish/subscribe log hosted inside a workflow. External code
//! publishes to named topics by signal, subscribers long-poll for new items by update, and a
//! query reads the current offset; module `temporal_workflowstreams` does the work.
//!
//! The four scenarios:
//!
//! 1. `OrderWorkflow` publishes status events from workflow code and runs `ChargeCard`, which
//!    publishes progress events to the same stream from the activity.
//! 2. `PipelineWorkflow` publishes stage events slowly, so a subscriber can disconnect and a
//!    new one resume from the saved offset.
//! 3. `HubWorkflow` only hosts the stream for an external publisher, until the `close` signal.
//! 4. `TickerWorkflow` publishes many ticks and truncates the log as it goes, so a subscriber
//!    resuming from a truncated offset is moved forward to the current base offset.
//!
//! Each input carries an optional `WorkflowStreamState`, so a workflow could carry its stream
//! across continue-as-new; it is null on a fresh start.

const std = @import("std");
const temporal = @import("temporal");
const workflowstreams = @import("temporal_workflowstreams");
const workflow = temporal.workflow;
const activity = temporal.activity;

pub const WorkflowStreamState = workflowstreams.WorkflowStreamState;

pub const task_queue = "workflow-streams";

pub const topic_status = "status";
pub const topic_progress = "progress";
pub const topic_news = "news";
pub const topic_tick = "tick";

/// Tells `HubWorkflow` to stop hosting its stream.
pub const Close = workflow.SignalDef("close", fn () void);

/// Gives subscribers a moment to poll for the last items before the workflow completes and
/// the stream stops serving polls.
pub const drain_delay: std.Io.Duration = .fromMilliseconds(500);

/// The input of `OrderWorkflow` (scenario 1).
pub const OrderInput = struct {
    order_id: []const u8,
    stream_state: ?WorkflowStreamState = null,
};

/// The input of `PipelineWorkflow` (scenario 2).
pub const PipelineInput = struct {
    pipeline_id: []const u8,
    stream_state: ?WorkflowStreamState = null,
};

/// The input of `HubWorkflow` (scenario 3).
pub const HubInput = struct {
    hub_id: []const u8,
    stream_state: ?WorkflowStreamState = null,
};

/// The input of `TickerWorkflow` (scenario 4). A zero field takes the workflow's default.
pub const TickerInput = struct {
    count: u32 = 0,
    keep_last: u32 = 0,
    truncate_every: u32 = 0,
    interval: std.Io.Duration = .zero,
    stream_state: ?WorkflowStreamState = null,
};

/// An order's lifecycle stage, on topic `status`.
pub const StatusEvent = struct { kind: []const u8, order_id: []const u8 };
/// Fine-grained progress, on topic `progress`.
pub const ProgressEvent = struct { message: []const u8 };
/// A pipeline stage, on topic `status`.
pub const StageEvent = struct { stage: []const u8 };
/// A headline from the external publisher, on topic `news`.
pub const NewsEvent = struct { headline: []const u8 };
/// One tick of the ticker, on topic `tick`.
pub const TickEvent = struct { n: u32 };

/// Charges a card and publishes progress events to the stream of the workflow that scheduled
/// it, through a stream client made from the activity's context.
fn chargeCard(ctx: *activity.Context, order_id: []const u8) ![]const u8 {
    const stream = try workflowstreams.Client.initFromActivity(ctx, .{ .batch_interval = .fromMilliseconds(200) });
    defer stream.deinit();
    // On an early return, still send what is buffered.
    errdefer stream.close() catch {
        // best-effort flush on early return
    };

    const progress = stream.topic(topic_progress);
    try progress.publish(ProgressEvent{ .message = "charging card..." }, false);

    ctx.logger().info("charging card", .{ .order_id = order_id });
    try ctx.io().sleep(.fromSeconds(1), .awake);

    try progress.publish(ProgressEvent{ .message = "card charged" }, false);
    // Close sends the buffered items before the activity returns.
    try stream.close();
    return std.fmt.allocPrint(ctx.allocator(), "charge-{s}", .{order_id});
}

pub const ChargeCard = activity.Def("ChargeCard", chargeCard);

/// Scenario 1: publishes status events from workflow code and runs `ChargeCard`, which
/// publishes progress events to the same stream.
fn orderWorkflow(ctx: *workflow.Context, input: OrderInput) ![]const u8 {
    const stream = try workflowstreams.WorkflowStream.init(ctx, input.stream_state);
    const status = try stream.topic(topic_status);
    const progress = try stream.topic(topic_progress);

    try status.publish(StatusEvent{ .kind = "received", .order_id = input.order_id });

    const charge_id = try ctx.executeActivity(ChargeCard, .{ .start_to_close_timeout = .fromSeconds(60) }, .{input.order_id}).get();

    try status.publish(StatusEvent{ .kind = "shipped", .order_id = input.order_id });
    try progress.publish(ProgressEvent{ .message = try std.fmt.allocPrint(ctx.allocator(), "charge id: {s}", .{charge_id}) });
    try status.publish(StatusEvent{ .kind = "complete", .order_id = input.order_id });

    try ctx.sleep(drain_delay, .{});
    return charge_id;
}

pub const OrderWorkflow = workflow.Def("OrderWorkflow", orderWorkflow);

pub const pipeline_stages = [_][]const u8{ "validating", "loading data", "transforming", "writing output", "verifying", "complete" };

/// Scenario 2: publishes a stage event every two seconds, giving a subscriber time to
/// disconnect and reconnect mid-stream.
fn pipelineWorkflow(ctx: *workflow.Context, input: PipelineInput) ![]const u8 {
    const stream = try workflowstreams.WorkflowStream.init(ctx, input.stream_state);
    const status = try stream.topic(topic_status);

    for (pipeline_stages) |stage| {
        try status.publish(StageEvent{ .stage = stage });
        if (!std.mem.eql(u8, stage, "complete")) try ctx.sleep(.fromSeconds(2), .{});
    }

    try ctx.sleep(drain_delay, .{});
    return std.fmt.allocPrint(ctx.allocator(), "pipeline {s} done", .{input.pipeline_id});
}

pub const PipelineWorkflow = workflow.Def("PipelineWorkflow", pipelineWorkflow);

/// Scenario 3: does no work of its own; it hosts the stream for an external publisher until
/// the `close` signal.
fn hubWorkflow(ctx: *workflow.Context, input: HubInput) ![]const u8 {
    _ = try workflowstreams.WorkflowStream.init(ctx, input.stream_state);

    const closed = try ctx.allocator().create(bool);
    closed.* = false;
    try ctx.setSignalHandler(Close, closed, setClosed);
    try ctx.await(closed, isClosed);

    try ctx.sleep(drain_delay, .{});
    return std.fmt.allocPrint(ctx.allocator(), "hub {s} closed", .{input.hub_id});
}

fn setClosed(closed: *bool) void {
    closed.* = true;
}

fn isClosed(closed: *bool) bool {
    return closed.*;
}

pub const HubWorkflow = workflow.Def("HubWorkflow", hubWorkflow);

/// Scenario 4: publishes `count` ticks, one per `interval`, and every `truncate_every` ticks
/// truncates all but the last `keep_last` items, bounding the log. A subscriber that falls
/// behind the truncation point is moved forward to the new base offset.
fn tickerWorkflow(ctx: *workflow.Context, input: TickerInput) ![]const u8 {
    const count = if (input.count == 0) 50 else input.count;
    const keep_last = if (input.keep_last == 0) 10 else input.keep_last;
    const truncate_every = if (input.truncate_every == 0) 5 else input.truncate_every;
    const interval: std.Io.Duration = if (input.interval.nanoseconds == 0) .fromMilliseconds(200) else input.interval;

    const stream = try workflowstreams.WorkflowStream.init(ctx, input.stream_state);
    const tick = try stream.topic(topic_tick);

    var published: u32 = 0;
    for (0..count) |n| {
        try tick.publish(TickEvent{ .n = @intCast(n) });
        published += 1;
        try ctx.sleep(interval, .{});

        if (published % truncate_every == 0 and published > keep_last) {
            try stream.truncate(published - keep_last);
        }
    }

    try ctx.sleep(drain_delay, .{});
    return std.fmt.allocPrint(ctx.allocator(), "ticker emitted {d} events", .{published});
}

pub const TickerWorkflow = workflow.Def("TickerWorkflow", tickerWorkflow);
