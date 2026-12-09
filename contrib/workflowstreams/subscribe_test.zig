//! The subscription's poll loop on a scripted fake transport: offsets, truncation,
//! continue-as-new, draining, terminal runs, errors, cancellation and the cooldown.

const std = @import("std");
const temporal = @import("temporal");
const types = @import("types.zig");
const codec = @import("codec.zig");
const client = @import("client.zig");
const converter = temporal.converter;
const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Status = temporal.client.WorkflowExecutionStatus;

/// One scripted reply to a poll: an error with an optional application failure type, or a
/// result. `run_id` is the run the poll is admitted to.
const Step = struct {
    run_id: []const u8 = "",
    err: ?client.Transport.PollError = null,
    failure_type: ?[]const u8 = null,
    result: types.PollResult = .{},
};

const RunStatus = struct { run_id: []const u8, status: Status };

/// Scripts poll and describe replies. Out of steps, a poll fails and every run describes
/// as completed, so a loop that does not stop ends cleanly.
const FakeSubscribe = struct {
    arena: std.heap.ArenaAllocator,
    steps: []const Step,
    index: usize = 0,
    polls: std.ArrayList(types.PollInput) = .empty,
    statuses: []const RunStatus = &.{},
    describe_error: bool = false,
    described: std.ArrayList([]const u8) = .empty,
    /// Set at the end of each poll, after its allocations.
    polled: Io.Event = .unset,

    fn init(steps: []const Step) FakeSubscribe {
        return .{ .arena = .init(testing.allocator), .steps = steps };
    }

    fn deinit(f: *FakeSubscribe) void {
        f.arena.deinit();
    }

    fn transport(f: *FakeSubscribe) client.Transport {
        return .{ .ptr = f, .vtable = &vtable };
    }

    const vtable: client.Transport.VTable = .{ .signal = unusedSignal, .poll = poll, .describe = describe, .queryOffset = unusedQuery };

    fn poll(ptr: *anyopaque, arena: Allocator, input: types.PollInput, outcome: *client.Transport.PollOutcome) client.Transport.PollError!types.PollResult {
        const f: *FakeSubscribe = @ptrCast(@alignCast(ptr));
        const a = f.arena.allocator();
        const topics = try a.alloc([]const u8, input.topics.len);
        for (topics, input.topics) |*out, t| out.* = try a.dupe(u8, t);
        try f.polls.append(a, .{ .topics = topics, .from_offset = input.from_offset });
        if (f.index >= f.steps.len) return error.RpcFailed;
        const step = f.steps[f.index];
        f.index += 1;
        outcome.run_id = step.run_id;
        defer f.polled.set(testing.io);
        if (step.err) |err| {
            if (step.failure_type) |t| {
                const failure = try arena.create(temporal.Failure);
                failure.* = try temporal.failure.application(arena, .{ .message = "scripted", .type = t });
                outcome.failure = failure;
            }
            return err;
        }
        return step.result;
    }

    fn describe(ptr: *anyopaque, _: Allocator, run_id: []const u8) client.Transport.DescribeError!Status {
        const f: *FakeSubscribe = @ptrCast(@alignCast(ptr));
        try f.described.append(f.arena.allocator(), try f.arena.allocator().dupe(u8, run_id));
        if (f.describe_error) return error.RpcFailed;
        for (f.statuses) |s| if (std.mem.eql(u8, s.run_id, run_id)) return s.status;
        return .completed;
    }

    fn unusedSignal(_: *anyopaque, _: types.PublishInput) temporal.client.SignalError!void {
        return error.RpcFailed;
    }
    fn unusedQuery(_: *anyopaque, _: Allocator) temporal.client.QueryError!i64 {
        return error.RpcFailed;
    }
};

fn wireItem(a: Allocator, topic: []const u8, value: []const u8, offset: i64) !types.WireItem {
    return .{ .topic = topic, .data = try codec.encodePayloadWire(a, try converter.toPayload(a, value)), .offset = offset };
}

fn text(a: Allocator, item: client.WorkflowStreamItem) ![]const u8 {
    return converter.fromPayload([]const u8, a, item.data);
}

const Harness = struct {
    items: std.heap.ArenaAllocator,
    fake: FakeSubscribe,
    client: *client.Client,

    fn init(h: *Harness, steps: []const Step) !void {
        h.fake = .init(steps);
        h.client = try client.initWithTransport(testing.allocator, testing.io, "wf", .{}, h.fake.transport());
    }

    fn deinit(h: *Harness) void {
        h.client.deinit();
        h.fake.deinit();
    }
};

test "a subscription delivers items in order and polls from each result's next offset" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .result = .{ .items = &.{try wireItem(a, "evt", "a", 1)}, .next_offset = 2, .more_ready = true } },
        .{ .result = .{ .items = &.{try wireItem(a, "evt", "b", 2)}, .next_offset = 3, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    var sub = try h.client.subscribe(.{ .from_offset = 1 });
    defer sub.deinit();
    const first = (try sub.next()).?;
    try testing.expectEqualStrings("a", try text(a, first));
    try testing.expectEqual(@as(i64, 1), first.offset);
    try testing.expectEqualStrings("evt", first.topic);
    const second = (try sub.next()).?;
    try testing.expectEqualStrings("b", try text(a, second));
    try testing.expectEqual(@as(i64, 2), second.offset);
    try testing.expectEqual(@as(usize, 2), h.fake.polls.items.len);
    try testing.expectEqual(@as(i64, 1), h.fake.polls.items[0].from_offset);
    try testing.expectEqual(@as(i64, 2), h.fake.polls.items[1].from_offset);
    // No topics is sent as an empty list: every topic.
    try testing.expectEqual(@as(usize, 0), h.fake.polls.items[0].topics.len);
}

test "a TruncatedOffset failure restarts the subscription from offset 0 without describing the run" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .err = error.UpdateFailed, .failure_type = types.error_type_truncated_offset },
        .{ .result = .{ .items = &.{try wireItem(a, "evt", "a", 0)}, .next_offset = 1, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    var sub = try h.client.subscribe(.{ .from_offset = 5, .topics = &.{"evt"} });
    defer sub.deinit();
    try testing.expectEqualStrings("a", try text(a, (try sub.next()).?));
    try testing.expectEqual(@as(i64, 5), h.fake.polls.items[0].from_offset);
    try testing.expectEqual(@as(i64, 0), h.fake.polls.items[1].from_offset);
    try testing.expectEqualStrings("evt", h.fake.polls.items[1].topics[0]);
    try testing.expectEqual(@as(usize, 0), h.fake.described.items.len);
}

test "a poll that fails on a completed run ends the subscription with null" {
    const steps = [_]Step{.{ .run_id = "R1", .err = error.RpcFailed }};
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    h.fake.statuses = &.{.{ .run_id = "R1", .status = .completed }};
    var sub = try h.client.subscribe(.{});
    defer sub.deinit();
    try testing.expectEqual(null, try sub.next());
    try testing.expectEqualStrings("R1", h.fake.described.items[0]);
    // Ended: no more polls.
    try testing.expectEqual(null, try sub.next());
    try testing.expectEqual(@as(usize, 1), h.fake.polls.items.len);
}

test "a poll that fails on a run that continued as new is sent again to the latest run" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .run_id = "R1", .err = error.UpdateFailed, .failure_type = "SomethingElse" },
        .{ .run_id = "R2", .result = .{ .items = &.{try wireItem(a, "evt", "after-can", 1)}, .next_offset = 2, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    h.fake.statuses = &.{.{ .run_id = "R1", .status = .continued_as_new }};
    var sub = try h.client.subscribe(.{});
    defer sub.deinit();
    try testing.expectEqualStrings("after-can", try text(a, (try sub.next()).?));
    try testing.expectEqual(@as(usize, 2), h.fake.polls.items.len);
    try testing.expectEqual(@as(usize, 1), h.fake.described.items.len);
    try testing.expectEqualStrings("R1", h.fake.described.items[0]);
}

test "a StreamDraining rejection is retried after the cooldown without describing the run" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .run_id = "R1", .err = error.UpdateFailed, .failure_type = types.error_type_stream_draining },
        .{ .run_id = "R2", .result = .{ .items = &.{try wireItem(a, "evt", "after-can", 1)}, .next_offset = 2, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    var sub = try h.client.subscribe(.{ .poll_cooldown = .fromMilliseconds(1) });
    defer sub.deinit();
    try testing.expectEqualStrings("after-can", try text(a, (try sub.next()).?));
    try testing.expectEqual(@as(usize, 2), h.fake.polls.items.len);
    try testing.expectEqual(@as(usize, 0), h.fake.described.items.len);
}

test "a poll error on a running run is returned, with its failure, and ends the subscription" {
    const steps = [_]Step{.{ .run_id = "R1", .err = error.UpdateFailed, .failure_type = "Boom" }};
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    h.fake.statuses = &.{.{ .run_id = "R1", .status = .running }};
    var sub = try h.client.subscribe(.{});
    defer sub.deinit();
    try testing.expectError(error.UpdateFailed, sub.next());
    try testing.expectEqualStrings("Boom", temporal.failure.applicationType(sub.failure().?.*).?);
    try testing.expectEqual(null, try sub.next());
    try testing.expectEqual(@as(usize, 1), h.fake.polls.items.len);
}

test "a poll error is returned when describing the run fails too" {
    const steps = [_]Step{.{ .run_id = "R1", .err = error.RpcFailed }};
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    h.fake.describe_error = true;
    var sub = try h.client.subscribe(.{});
    defer sub.deinit();
    try testing.expectError(error.RpcFailed, sub.next());
}

test "a poll error before any poll was admitted describes the latest run" {
    const steps = [_]Step{.{ .err = error.NotFound }};
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    h.fake.statuses = &.{.{ .run_id = "", .status = .running }};
    var sub = try h.client.subscribe(.{});
    defer sub.deinit();
    try testing.expectError(error.NotFound, sub.next());
    try testing.expectEqualStrings("", h.fake.described.items[0]);
}

fn nextInTask(sub: *client.Subscription) client.Subscription.NextError!?client.WorkflowStreamItem {
    return sub.next();
}

test "a subscription canceled in its cooldown returns error.Canceled" {
    const steps = [_]Step{.{ .result = .{ .next_offset = 1, .more_ready = false } }};
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    var sub = try h.client.subscribe(.{ .poll_cooldown = .fromSeconds(3600) });
    defer sub.deinit();
    var task = try testing.io.concurrent(nextInTask, .{&sub});
    // Canceled once the poll's allocations are done, so the cancel lands in the hour-long
    // cooldown (or just before it): in Debug on macOS, an allocation can swallow a cancel.
    h.fake.polled.waitUncancelable(testing.io);
    try testing.expectError(error.Canceled, task.cancel(testing.io));
    try testing.expectEqual(null, try sub.next());
    try testing.expectEqual(@as(usize, 1), h.fake.polls.items.len);
}

test "a task canceled in the cooldown before its next poll gets error.Canceled and polls nothing" {
    const steps = [_]Step{};
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    // As after a batch with nothing more ready: next sleeps the cooldown before it polls,
    // and allocates nothing before the sleep.
    var sub = try h.client.subscribe(.{ .poll_cooldown = .fromSeconds(3600) });
    defer sub.deinit();
    sub.polled = true;
    var task = try testing.io.concurrent(nextInTask, .{&sub});
    try testing.expectError(error.Canceled, task.cancel(testing.io));
    try testing.expectEqual(@as(usize, 0), h.fake.polls.items.len);
}

test "the cooldown is applied between polls when the last result had no more ready" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .result = .{ .next_offset = 1, .more_ready = false } },
        .{ .result = .{ .items = &.{try wireItem(a, "evt", "a", 1)}, .next_offset = 2, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    const cooldown: Io.Duration = .fromMilliseconds(60);
    var sub = try h.client.subscribe(.{ .poll_cooldown = cooldown });
    defer sub.deinit();
    const start = Io.Clock.awake.now(testing.io);
    try testing.expectEqualStrings("a", try text(a, (try sub.next()).?));
    try testing.expect(start.durationTo(Io.Clock.awake.now(testing.io)).nanoseconds >= cooldown.nanoseconds);
    try testing.expectEqual(@as(i64, 1), h.fake.polls.items[1].from_offset);
}

test "an item whose data does not decode returns error.InvalidBase64 and ends the subscription" {
    const steps = [_]Step{.{ .result = .{ .items = &.{.{ .topic = "evt", .data = "%%%", .offset = 0 }}, .next_offset = 1, .more_ready = true } }};
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    var sub = try h.client.subscribe(.{});
    defer sub.deinit();
    try testing.expectError(error.InvalidBase64, sub.next());
    try testing.expectEqual(null, try sub.next());
}

/// Answers the first poll with an item from run "A", blocks the second poll on a cancelable
/// wait (as a real poll RPC does) until its task is canceled, and answers any later poll with
/// an item. Run "A" describes as continued as new.
const CancelInPoll = struct {
    calls: usize = 0,
    /// Set when the second poll is blocked.
    entered: Io.Event = .unset,
    /// Never set: the second poll waits on it until canceled.
    gate: Io.Event = .unset,
    after: [1]types.WireItem,

    fn transport(f: *CancelInPoll) client.Transport {
        return .{ .ptr = f, .vtable = &vtable };
    }

    const vtable: client.Transport.VTable = .{ .signal = FakeSubscribe.unusedSignal, .poll = poll, .describe = describe, .queryOffset = FakeSubscribe.unusedQuery };

    fn poll(ptr: *anyopaque, _: Allocator, _: types.PollInput, outcome: *client.Transport.PollOutcome) client.Transport.PollError!types.PollResult {
        const f: *CancelInPoll = @ptrCast(@alignCast(ptr));
        f.calls += 1;
        switch (f.calls) {
            1 => {
                outcome.run_id = "A";
                return .{ .items = &f.after, .next_offset = 1, .more_ready = true };
            },
            2 => {
                f.entered.set(testing.io);
                try f.gate.wait(testing.io);
                return .{ .next_offset = 1, .more_ready = true };
            },
            else => return .{ .items = &f.after, .next_offset = 2, .more_ready = true },
        }
    }

    fn describe(_: *anyopaque, _: Allocator, run_id: []const u8) client.Transport.DescribeError!Status {
        return if (std.mem.eql(u8, run_id, "A")) .continued_as_new else .running;
    }
};

test "a subscription canceled in a poll returns error.Canceled even when the last polled run continued as new" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var fake: CancelInPoll = .{ .after = .{try wireItem(a, "evt", "x", 0)} };
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf", .{}, fake.transport());
    defer c.deinit();
    var sub = try c.subscribe(.{});
    defer sub.deinit();
    _ = (try sub.next()).?;
    var task = try testing.io.concurrent(nextInTask, .{&sub});
    fake.entered.waitUncancelable(testing.io);
    // The cancel is delivered to the blocked poll. Describing run "A" afterwards must not
    // turn it into another poll: that poll would run uncanceled, long-polling for as long
    // as the workflow publishes nothing.
    try testing.expectError(error.Canceled, task.cancel(testing.io));
    try testing.expectEqual(@as(usize, 2), fake.calls);
}

/// After a first poll admitted to run "A", blocks the second poll or the describe that
/// follows its failure on a cancelable wait until the task is canceled. Run "A" describes
/// as `status`.
const CancelAt = struct {
    block_in: enum { poll, describe },
    status: Status,
    polls: usize = 0,
    entered: Io.Event = .unset,
    gate: Io.Event = .unset,
    first: [1]types.WireItem,

    fn transport(f: *CancelAt) client.Transport {
        return .{ .ptr = f, .vtable = &vtable };
    }

    const vtable: client.Transport.VTable = .{ .signal = FakeSubscribe.unusedSignal, .poll = poll, .describe = describe, .queryOffset = FakeSubscribe.unusedQuery };

    fn poll(ptr: *anyopaque, _: Allocator, _: types.PollInput, outcome: *client.Transport.PollOutcome) client.Transport.PollError!types.PollResult {
        const f: *CancelAt = @ptrCast(@alignCast(ptr));
        f.polls += 1;
        if (f.polls == 1) {
            outcome.run_id = "A";
            return .{ .items = &f.first, .next_offset = 1, .more_ready = true };
        }
        if (f.block_in == .poll) {
            f.entered.set(testing.io);
            try f.gate.wait(testing.io);
        }
        return error.RpcFailed;
    }

    fn describe(ptr: *anyopaque, _: Allocator, _: []const u8) client.Transport.DescribeError!Status {
        const f: *CancelAt = @ptrCast(@alignCast(ptr));
        if (f.block_in == .describe) {
            f.entered.set(testing.io);
            try f.gate.wait(testing.io);
        }
        return f.status;
    }

    fn run(block_in: @FieldType(CancelAt, "block_in"), status: Status) !void {
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        var fake: CancelAt = .{ .block_in = block_in, .status = status, .first = .{try wireItem(arena_state.allocator(), "evt", "x", 0)} };
        const c = try client.initWithTransport(testing.allocator, testing.io, "wf", .{}, fake.transport());
        defer c.deinit();
        var sub = try c.subscribe(.{});
        defer sub.deinit();
        _ = (try sub.next()).?;
        var task = try testing.io.concurrent(nextInTask, .{&sub});
        fake.entered.waitUncancelable(testing.io);
        try testing.expectError(error.Canceled, task.cancel(testing.io));
        try testing.expectEqual(@as(usize, 2), fake.polls);
        // Ended: no more polls.
        try testing.expectEqual(null, try sub.next());
        try testing.expectEqual(@as(usize, 2), fake.polls);
    }
};

test "a subscription canceled in a poll returns error.Canceled, not null, when the last polled run completed" {
    try CancelAt.run(.poll, .completed);
}

test "a subscription canceled while describing the polled run returns error.Canceled" {
    try CancelAt.run(.describe, .running);
    try CancelAt.run(.describe, .continued_as_new);
}

test "a poll_cooldown of Duration.max sleeps until canceled, between polls and after a StreamDraining rejection" {
    // Between polls: as after a batch with nothing more ready.
    {
        const steps = [_]Step{};
        var h: Harness = undefined;
        try h.init(&steps);
        defer h.deinit();
        var sub = try h.client.subscribe(.{ .poll_cooldown = .max });
        defer sub.deinit();
        sub.polled = true;
        var task = try testing.io.concurrent(nextInTask, .{&sub});
        try testing.expectError(error.Canceled, task.cancel(testing.io));
        try testing.expectEqual(@as(usize, 0), h.fake.polls.items.len);
    }
    // After a draining rejection, canceled once the poll's allocations are done.
    {
        const steps = [_]Step{.{ .run_id = "R1", .err = error.UpdateFailed, .failure_type = types.error_type_stream_draining }};
        var h: Harness = undefined;
        try h.init(&steps);
        defer h.deinit();
        var sub = try h.client.subscribe(.{ .poll_cooldown = .max });
        defer sub.deinit();
        var task = try testing.io.concurrent(nextInTask, .{&sub});
        h.fake.polled.waitUncancelable(testing.io);
        try testing.expectError(error.Canceled, task.cancel(testing.io));
        try testing.expectEqual(@as(usize, 1), h.fake.polls.items.len);
    }
}

/// Passes polls and describes to a `FakeSubscribe`, but fails every poll after `limit` with
/// error.Canceled, so a subscription that polls without end stops instead of hanging.
const BoundedPolls = struct {
    inner: *FakeSubscribe,
    limit: usize,
    polls: usize = 0,

    fn transport(b: *BoundedPolls) client.Transport {
        return .{ .ptr = b, .vtable = &vtable };
    }

    const vtable: client.Transport.VTable = .{ .signal = FakeSubscribe.unusedSignal, .poll = poll, .describe = describe, .queryOffset = FakeSubscribe.unusedQuery };

    fn poll(ptr: *anyopaque, arena: Allocator, input: types.PollInput, outcome: *client.Transport.PollOutcome) client.Transport.PollError!types.PollResult {
        const b: *BoundedPolls = @ptrCast(@alignCast(ptr));
        b.polls += 1;
        if (b.polls > b.limit) return error.Canceled;
        return FakeSubscribe.poll(b.inner, arena, input, outcome);
    }

    fn describe(ptr: *anyopaque, arena: Allocator, run_id: []const u8) client.Transport.DescribeError!Status {
        const b: *BoundedPolls = @ptrCast(@alignCast(ptr));
        return FakeSubscribe.describe(b.inner, arena, run_id);
    }
};

test "a subscription ends with null when its run continued as new and the new run completed before the next poll" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // The last poll was admitted to R1. R1 then continued as new, and the new run completed
    // before the next poll: every poll after that fails without being admitted (the server's
    // NotFound for a closed workflow), R1 still describes as continued_as_new, and the latest
    // run describes as completed.
    const steps = [_]Step{
        .{ .run_id = "R1", .result = .{ .items = &.{try wireItem(a, "evt", "a", 0)}, .next_offset = 1, .more_ready = true } },
        .{ .err = error.NotFound },
        .{ .err = error.NotFound },
        .{ .err = error.NotFound },
        .{ .err = error.NotFound },
        .{ .err = error.NotFound },
    };
    var fake: FakeSubscribe = .init(&steps);
    defer fake.deinit();
    fake.statuses = &.{.{ .run_id = "R1", .status = .continued_as_new }};
    var bounded: BoundedPolls = .{ .inner = &fake, .limit = steps.len };
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf", .{}, bounded.transport());
    defer c.deinit();
    var sub = try c.subscribe(.{});
    defer sub.deinit();
    try testing.expectEqualStrings("a", try text(a, (try sub.next()).?));
    // Not a poll and describe of R1 again and again: the stream has ended.
    try testing.expectEqual(null, try sub.next());
}

test "a subscription follows a chain of continued runs to the latest and ends with null once it completed" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // R1 continued as new to R2, which took a poll and then continued as new too; the run
    // after it has completed, so a poll is no longer admitted anywhere.
    const steps = [_]Step{
        .{ .run_id = "R1", .result = .{ .items = &.{try wireItem(a, "evt", "a", 0)}, .next_offset = 1, .more_ready = true } },
        .{ .run_id = "R2", .err = error.UpdateFailed, .failure_type = "SomethingElse" },
        .{ .err = error.NotFound },
    };
    var fake: FakeSubscribe = .init(&steps);
    defer fake.deinit();
    fake.statuses = &.{ .{ .run_id = "R1", .status = .continued_as_new }, .{ .run_id = "R2", .status = .continued_as_new } };
    var bounded: BoundedPolls = .{ .inner = &fake, .limit = steps.len };
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf", .{}, bounded.transport());
    defer c.deinit();
    var sub = try c.subscribe(.{ .poll_cooldown = .fromSeconds(3600) });
    defer sub.deinit();
    try testing.expectEqualStrings("a", try text(a, (try sub.next()).?));
    try testing.expectEqual(null, try sub.next());
    try testing.expectEqual(@as(usize, 2), fake.described.items.len);
    try testing.expectEqualStrings("R2", fake.described.items[0]);
    try testing.expectEqualStrings("", fake.described.items[1]);
}

/// Runs `next` until it returns an item and checks that it took at least `waits` cooldowns.
fn expectItemAfterCooldowns(sub: *client.Subscription, cooldown: Io.Duration, waits: i96) !void {
    const start = Io.Clock.awake.now(testing.io);
    _ = (try sub.next()).?;
    const elapsed = start.durationTo(Io.Clock.awake.now(testing.io)).nanoseconds;
    try testing.expect(elapsed >= waits * cooldown.nanoseconds);
}

test "a run that describes as continued as new again after it was followed is polled again only after the cooldown" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Not a real server's answer (a closed run admits no poll), but the loop must not spin
    // on it: the first follow of R1 is at once, the ones after it wait.
    const steps = [_]Step{
        .{ .run_id = "R1", .err = error.UpdateFailed, .failure_type = "SomethingElse" },
        .{ .run_id = "R1", .err = error.UpdateFailed, .failure_type = "SomethingElse" },
        .{ .run_id = "R1", .err = error.UpdateFailed, .failure_type = "SomethingElse" },
        .{ .run_id = "R2", .result = .{ .items = &.{try wireItem(a, "evt", "a", 0)}, .next_offset = 1, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    h.fake.statuses = &.{.{ .run_id = "R1", .status = .continued_as_new }};
    const cooldown: Io.Duration = .fromMilliseconds(40);
    var sub = try h.client.subscribe(.{ .poll_cooldown = cooldown });
    defer sub.deinit();
    try expectItemAfterCooldowns(&sub, cooldown, 2);
    try testing.expectEqual(@as(usize, 4), h.fake.polls.items.len);
}

test "a latest run that describes as continued as new is polled again only after the cooldown" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .err = error.NotFound },
        .{ .err = error.NotFound },
        .{ .run_id = "R2", .result = .{ .items = &.{try wireItem(a, "evt", "a", 0)}, .next_offset = 1, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    h.fake.statuses = &.{.{ .run_id = "", .status = .continued_as_new }};
    const cooldown: Io.Duration = .fromMilliseconds(40);
    var sub = try h.client.subscribe(.{ .poll_cooldown = cooldown });
    defer sub.deinit();
    try expectItemAfterCooldowns(&sub, cooldown, 2);
}

test "a TruncatedOffset failure for offset 0 is retried after the cooldown" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .err = error.UpdateFailed, .failure_type = types.error_type_truncated_offset },
        .{ .err = error.UpdateFailed, .failure_type = types.error_type_truncated_offset },
        .{ .result = .{ .items = &.{try wireItem(a, "evt", "a", 0)}, .next_offset = 1, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    const cooldown: Io.Duration = .fromMilliseconds(40);
    var sub = try h.client.subscribe(.{ .poll_cooldown = cooldown });
    defer sub.deinit();
    try expectItemAfterCooldowns(&sub, cooldown, 2);
    try testing.expectEqual(@as(usize, 0), h.fake.described.items.len);
}

test "a result with more ready but no items is polled again only after the cooldown" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const steps = [_]Step{
        .{ .result = .{ .next_offset = 0, .more_ready = true } },
        .{ .result = .{ .next_offset = 0, .more_ready = true } },
        .{ .result = .{ .items = &.{try wireItem(a, "evt", "a", 0)}, .next_offset = 1, .more_ready = true } },
    };
    var h: Harness = undefined;
    try h.init(&steps);
    defer h.deinit();
    const cooldown: Io.Duration = .fromMilliseconds(40);
    var sub = try h.client.subscribe(.{ .poll_cooldown = cooldown });
    defer sub.deinit();
    try expectItemAfterCooldowns(&sub, cooldown, 2);
}
