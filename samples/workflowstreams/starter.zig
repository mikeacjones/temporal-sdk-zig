//! Runs the four workflow streams scenarios one after another, each against a workflow of its
//! own, and prints what its publishers and subscribers see:
//!
//! 1. `publisher`: subscribe to an order's `status` and `progress` topics until it completes.
//! 2. `reconnecting`: read two pipeline stages, disconnect, and resume with a new client from
//!    the saved offset, missing nothing and seeing nothing twice.
//! 3. `external-publisher`: publish headlines into a hub workflow while a subscriber reads
//!    them, then signal the hub to close.
//! 4. `truncating-ticker`: a fast subscriber sees every tick; a late one resumes from an
//!    offset the ticker has truncated and is moved forward to the current base offset.
//!
//! An optional argument, a scenario's number or name, runs that scenario alone.

const std = @import("std");
const temporal = @import("temporal");
const workflowstreams = @import("temporal_workflowstreams");
const streams = @import("workflowstreams.zig");

const Client = temporal.client.Client;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const fromPayload = temporal.converter.fromPayload;

const Scenario = struct {
    number: []const u8,
    name: []const u8,
    run: *const fn (*Client, Io, std.mem.Allocator) anyerror!void,
};

const scenarios = [_]Scenario{
    .{ .number = "1", .name = "publisher", .run = publisher },
    .{ .number = "2", .name = "reconnecting", .run = reconnecting },
    .{ .number = "3", .name = "external-publisher", .run = externalPublisher },
    .{ .number = "4", .name = "truncating-ticker", .run = truncatingTicker },
};

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();

    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const only = args.next();
    if (only) |wanted| for (scenarios) |s| {
        if (std.mem.eql(u8, wanted, s.number) or std.mem.eql(u8, wanted, s.name)) break;
    } else {
        std.log.err("Unknown scenario {s}: give 1 to 4, or publisher, reconnecting, external-publisher or truncating-ticker", .{wanted});
        std.process.exit(2);
    };

    // The client is a heavyweight object that should be created once per process.
    const options = try temporal.client.loadDefaultOptions(arena);
    var client = Client.connect(gpa, io, options) catch |err| {
        std.log.err("Unable to create client: {t}", .{err});
        std.process.exit(1);
    };
    defer client.close();

    for (scenarios) |s| {
        if (only) |wanted| if (!std.mem.eql(u8, wanted, s.number) and !std.mem.eql(u8, wanted, s.name)) continue;
        std.log.info("=== scenario {s}: {s} ===", .{ s.number, s.name });
        var scenario_arena: std.heap.ArenaAllocator = .init(gpa);
        defer scenario_arena.deinit();
        s.run(&client, io, scenario_arena.allocator()) catch |err| {
            std.log.err("Scenario {s} failed: {t}", .{ s.name, err });
            std.process.exit(1);
        };
    }
}

fn startWorkflow(client: *Client, arena: Allocator, io: Io, comptime Workflow: type, prefix: []const u8, input: Workflow.Args) ![]const u8 {
    const workflow_id = try std.fmt.allocPrint(arena, "workflow-streams-{s}-{s}", .{ prefix, try temporal.client.uuid(arena, io) });
    var run = client.executeWorkflow(Workflow, .{ .id = workflow_id, .task_queue = streams.task_queue }, input) catch |err| {
        std.log.err("Unable to execute workflow: {t}", .{err});
        return err;
    };
    defer run.deinit();
    std.log.info("Started workflow WorkflowID={s} RunID={s}", .{ run.id, run.run_id });
    return workflow_id;
}

/// Scenario 1: subscribes to an order's `status` and `progress` topics, which the workflow
/// and its activity publish to, until the order completes.
fn publisher(client: *Client, io: Io, arena: Allocator) anyerror!void {
    const workflow_id = try startWorkflow(client, arena, io, streams.OrderWorkflow, "order", .{.{ .order_id = "order-42" }});

    const stream = try workflowstreams.Client.init(client, workflow_id, .{});
    defer stream.deinit();
    defer stream.close() catch {
        // best-effort stream cleanup
    };

    var sub = try stream.subscribe(.{ .topics = &.{ streams.topic_status, streams.topic_progress } });
    defer sub.deinit();
    while (try sub.next()) |item| {
        if (std.mem.eql(u8, item.topic, streams.topic_status)) {
            const event = try fromPayload(streams.StatusEvent, arena, item.data);
            std.log.info("[status]   {s}: order={s}", .{ event.kind, event.order_id });
            if (std.mem.eql(u8, event.kind, "complete")) return;
        } else if (std.mem.eql(u8, item.topic, streams.topic_progress)) {
            const event = try fromPayload(streams.ProgressEvent, arena, item.data);
            std.log.info("[progress] {s}", .{event.message});
        }
    }
    return error.StreamEndedEarly;
}

/// How many events the first subscriber of scenario 2 reads before disconnecting.
const phase1_events = 2;

/// Scenario 2: reads a couple of pipeline stages, drops the connection, then a new client
/// resumes from the saved offset. The events are durable in the workflow's history, so
/// nothing is missed and nothing is seen twice.
fn reconnecting(client: *Client, io: Io, arena: Allocator) anyerror!void {
    const workflow_id = try startWorkflow(client, arena, io, streams.PipelineWorkflow, "pipeline", .{.{ .pipeline_id = "pipeline-7" }});

    // The offset to resume from: one past the last item consumed.
    var next: i64 = 0;

    std.log.info("--- phase 1: initial subscriber ---", .{});
    {
        const stream1 = try workflowstreams.Client.init(client, workflow_id, .{});
        defer stream1.deinit();
        defer stream1.close() catch {
            // best-effort stream cleanup
        };
        var sub = try stream1.topic(streams.topic_status).subscribe(0);
        defer sub.deinit();
        var seen: usize = 0;
        while (seen < phase1_events) : (seen += 1) {
            const item = (try sub.next()) orelse return error.StreamEndedEarly;
            const event = try fromPayload(streams.StageEvent, arena, item.data);
            next = item.offset + 1;
            std.log.info("offset={d}  stage={s}", .{ item.offset, event.stage });
        }
    }

    std.log.info("--- disconnected; will resume from offset {d} ---", .{next});

    std.log.info("--- phase 2: reconnected subscriber ---", .{});
    const stream2 = try workflowstreams.Client.init(client, workflow_id, .{});
    defer stream2.deinit();
    defer stream2.close() catch {
        // best-effort stream cleanup
    };
    var sub = try stream2.topic(streams.topic_status).subscribe(next);
    defer sub.deinit();
    while (try sub.next()) |item| {
        const event = try fromPayload(streams.StageEvent, arena, item.data);
        std.log.info("offset={d}  stage={s}", .{ item.offset, event.stage });
        if (std.mem.eql(u8, event.stage, "complete")) return;
    }
    return error.StreamEndedEarly;
}

const headlines = [_][]const u8{
    "markets open higher",
    "new bridge opens downtown",
    "local team wins championship",
};

/// The headline the publisher sends last, so the subscriber knows to stop.
const done_headline = "-- end of feed --";

/// Scenario 3: the hub workflow only hosts the stream. A publisher outside it publishes news
/// with the same client type a subscriber uses, then signals the hub to close. The publisher
/// and the subscriber run as two concurrent tasks.
fn externalPublisher(client: *Client, io: Io, arena: Allocator) anyerror!void {
    const workflow_id = try startWorkflow(client, arena, io, streams.HubWorkflow, "hub", .{.{ .hub_id = "newsroom" }});

    var subscriber = try io.concurrent(newsSubscriber, .{ client, workflow_id });
    defer subscriber.cancel(io) catch {
        // best-effort subscriber cleanup
    };
    var producer = try io.concurrent(newsPublisher, .{ client, io, workflow_id });
    defer producer.cancel(io) catch {
        // best-effort producer cleanup
    };

    // Without the publisher's sentinel and close, the subscriber would wait for ever.
    producer.await(io) catch |err| {
        subscriber.cancel(io) catch {
            // best-effort cleanup; return the producer error below
        };
        return err;
    };
    try subscriber.await(io);
}

fn newsSubscriber(client: *Client, workflow_id: []const u8) !void {
    var arena_state: std.heap.ArenaAllocator = .init(client.gpa);
    defer arena_state.deinit();
    const stream = try workflowstreams.Client.init(client, workflow_id, .{});
    defer stream.deinit();
    defer stream.close() catch {
        // best-effort stream cleanup
    };
    var sub = try stream.topic(streams.topic_news).subscribe(0);
    defer sub.deinit();
    while (try sub.next()) |item| {
        const event = try fromPayload(streams.NewsEvent, arena_state.allocator(), item.data);
        if (std.mem.eql(u8, event.headline, done_headline)) return;
        std.log.info("[subscriber] {s}", .{event.headline});
    }
    return error.StreamEndedEarly;
}

fn newsPublisher(client: *Client, io: Io, workflow_id: []const u8) !void {
    const producer = try workflowstreams.Client.init(client, workflow_id, .{});
    defer producer.deinit();
    defer producer.close() catch {
        // best-effort stream cleanup
    };
    const news = producer.topic(streams.topic_news);
    for (headlines) |headline| {
        try news.publish(streams.NewsEvent{ .headline = headline }, false);
        std.log.info("[publisher]  sent: {s}", .{headline});
        try io.sleep(.fromMilliseconds(500), .awake);
    }
    // Force-flush the sentinel and wait for the server to confirm delivery.
    try news.publish(streams.NewsEvent{ .headline = done_headline }, true);
    try producer.flush();
    try client.signalWorkflow(streams.Close, workflow_id, "", .{});
    std.log.info("[publisher]  signaled close", .{});
}

const tick_count = 30;
/// The ticker keeps its last `keep_last` ticks and truncates every `truncate_every` ticks;
/// both are small so the early offsets are dropped quickly.
const keep_last = 5;
const truncate_every = 5;
/// The early offset the late subscriber resumes from, which the ticker has truncated by then.
const stale_offset = 1;

/// Scenario 4: the ticker truncates old entries to bound its log. A fast subscriber that
/// reads from the start keeps up and sees every tick; a late one that resumes from a stale
/// offset after truncation is moved forward to the current base offset.
fn truncatingTicker(client: *Client, io: Io, arena: Allocator) anyerror!void {
    const workflow_id = try startWorkflow(client, arena, io, streams.TickerWorkflow, "ticker", .{.{
        .count = tick_count,
        .keep_last = keep_last,
        .truncate_every = truncate_every,
    }});

    var fast = try io.concurrent(fastSubscriber, .{ client, workflow_id });
    defer fast.cancel(io) catch {
        // best-effort subscriber cleanup
    };
    var late = try io.concurrent(lateSubscriber, .{ client, io, workflow_id });
    defer late.cancel(io) catch {
        // best-effort subscriber cleanup
    };

    const fast_result = fast.await(io);
    const late_result = late.await(io);
    try fast_result;
    try late_result;
}

const last_n = tick_count - 1;

/// Zig prints a `+` before a signed integer formatted with a width, so an offset is printed
/// as unsigned. A stream's offsets start at 0; a negative one is an error, not a panic.
fn printableOffset(offset: i64) error{NegativeStreamOffset}!u64 {
    return std.math.cast(u64, offset) orelse {
        std.log.err("the stream returned the negative offset {d}; offsets start at 0", .{offset});
        return error.NegativeStreamOffset;
    };
}

/// Reads from the beginning and keeps up with every tick.
fn fastSubscriber(client: *Client, workflow_id: []const u8) !void {
    var arena_state: std.heap.ArenaAllocator = .init(client.gpa);
    defer arena_state.deinit();
    const stream = try workflowstreams.Client.init(client, workflow_id, .{});
    defer stream.deinit();
    defer stream.close() catch {
        // best-effort stream cleanup
    };
    var sub = try stream.topic(streams.topic_tick).subscribe(0);
    defer sub.deinit();
    while (try sub.next()) |item| {
        const event = try fromPayload(streams.TickEvent, arena_state.allocator(), item.data);
        std.log.info("[fast] offset={d:>3}  n={d}", .{ try printableOffset(item.offset), event.n });
        if (event.n == last_n) return;
    }
    return error.StreamEndedEarly;
}

/// Waits until the ticker has truncated past `stale_offset`, then resumes from it. The stream
/// moves it forward to the current base offset, so its first item skips the truncated ticks.
fn lateSubscriber(client: *Client, io: Io, workflow_id: []const u8) !void {
    var arena_state: std.heap.ArenaAllocator = .init(client.gpa);
    defer arena_state.deinit();
    const stream = try workflowstreams.Client.init(client, workflow_id, .{});
    defer stream.deinit();
    defer stream.close() catch {
        // best-effort stream cleanup
    };

    // The first truncation happens once the ticker has published the first multiple of
    // `truncate_every` above `keep_last`; it then sets the base offset to published minus
    // `keep_last`. Once the head has passed that point, the base is past `stale_offset`.
    const first_truncate = ((keep_last / truncate_every) + 1) * truncate_every;
    while (try stream.getOffset() <= first_truncate) try io.sleep(.fromMilliseconds(200), .awake);

    var first = true;
    var sub = try stream.topic(streams.topic_tick).subscribe(stale_offset);
    defer sub.deinit();
    while (try sub.next()) |item| {
        const event = try fromPayload(streams.TickEvent, arena_state.allocator(), item.data);
        if (first) {
            if (item.offset > stale_offset) {
                std.log.info("[late] requested offset {d} but it was truncated; fast-forwarded to offset {d} (skipped {d} tick(s))", .{
                    stale_offset, item.offset, item.offset - stale_offset,
                });
            }
            first = false;
        }
        std.log.info("[late] offset={d:>3}  n={d}", .{ try printableOffset(item.offset), event.n });
        if (event.n == last_n) return;
    }
    return error.StreamEndedEarly;
}
