//! The publish path on a fake transport: batching, sequences and dedup keys, size and
//! forced flushes, close, and the flush timeout.

const std = @import("std");
const temporal = @import("temporal");
const types = @import("types.zig");
const codec = @import("codec.zig");
const client = @import("client.zig");
const converter = temporal.converter;
const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// Records each publish signal (deep-copied into its arena) and can fail them.
pub const FakePublish = struct {
    io: Io,
    mutex: Io.Mutex = .init,
    cond: Io.Condition = .init,
    arena: std.heap.ArenaAllocator,
    signals: std.ArrayList(types.PublishInput) = .empty,
    signal_error: ?temporal.client.SignalError = null,

    pub fn init(io: Io) FakePublish {
        return .{ .io = io, .arena = .init(testing.allocator) };
    }

    pub fn deinit(f: *FakePublish) void {
        f.arena.deinit();
    }

    pub fn transport(f: *FakePublish) client.Transport {
        return .{ .ptr = f, .vtable = &vtable };
    }

    const vtable: client.Transport.VTable = .{ .signal = signal, .poll = unusedPoll, .describe = unusedDescribe, .queryOffset = unusedQuery };

    fn signal(ptr: *anyopaque, input: types.PublishInput) temporal.client.SignalError!void {
        const f: *FakePublish = @ptrCast(@alignCast(ptr));
        f.mutex.lockUncancelable(f.io);
        defer f.mutex.unlock(f.io);
        if (f.signal_error) |err| return err;
        const a = f.arena.allocator();
        const items = try a.alloc(types.PublishEntry, input.items.len);
        for (items, input.items) |*out, in| out.* = .{ .topic = try a.dupe(u8, in.topic), .data = try a.dupe(u8, in.data) };
        try f.signals.append(a, .{ .items = items, .publisher_id = try a.dupe(u8, input.publisher_id), .sequence = input.sequence });
        f.cond.broadcast(f.io);
    }

    fn unusedPoll(_: *anyopaque, _: Allocator, _: types.PollInput, _: *client.Transport.PollOutcome) client.Transport.PollError!types.PollResult {
        return error.RpcFailed;
    }
    fn unusedDescribe(_: *anyopaque, _: Allocator, _: []const u8) client.Transport.DescribeError!temporal.client.WorkflowExecutionStatus {
        return error.RpcFailed;
    }
    fn unusedQuery(_: *anyopaque, _: Allocator) temporal.client.QueryError!i64 {
        return error.RpcFailed;
    }

    pub fn count(f: *FakePublish) usize {
        f.mutex.lockUncancelable(f.io);
        defer f.mutex.unlock(f.io);
        return f.signals.items.len;
    }

    /// Waits until `n` signals have been recorded.
    pub fn waitFor(f: *FakePublish, n: usize) !void {
        f.mutex.lockUncancelable(f.io);
        defer f.mutex.unlock(f.io);
        while (f.signals.items.len < n) try f.cond.wait(f.io, &f.mutex);
    }
};

fn itemText(a: Allocator, entry: types.PublishEntry) ![]const u8 {
    return converter.fromPayload([]const u8, a, try codec.decodePayloadWire(a, entry.data));
}

test "flush sends the buffered items as one batch with sequence 1 and a publisher ID" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{}, fake.transport());
    defer c.deinit();
    try c.topic("events").publish("a", false);
    try c.topic("events").publish("b", false);
    try c.flush();

    try testing.expectEqual(@as(usize, 1), fake.count());
    const sent = fake.signals.items[0];
    try testing.expectEqual(@as(usize, 2), sent.items.len);
    try testing.expectEqual(@as(i64, 1), sent.sequence);
    try testing.expectEqual(@as(usize, 16), sent.publisher_id.len);
    for (sent.publisher_id) |ch| try testing.expect(std.ascii.isDigit(ch) or (ch >= 'a' and ch <= 'f'));
    try testing.expectEqualStrings("events", sent.items[0].topic);
    try testing.expectEqualStrings("a", try itemText(fake.arena.allocator(), sent.items[0]));
    try testing.expectEqualStrings("b", try itemText(fake.arena.allocator(), sent.items[1]));
    try c.close();
}

test "a ready Payload is published unchanged" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{}, fake.transport());
    defer c.deinit();
    var payload: converter.Payload = .{ .data = "hi" };
    try payload.metadata.append(fake.arena.allocator(), .{ .key = "encoding", .value = "binary/plain" });
    try c.topic("events").publish(payload, false);
    try c.flush();
    const got = try codec.decodePayloadWire(fake.arena.allocator(), fake.signals.items[0].items[0].data);
    try testing.expectEqualStrings("binary/plain", converter.encodingOf(got).?);
    try testing.expectEqualStrings("hi", got.data);
    try c.close();
}

test "flush with nothing buffered sends nothing" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{}, fake.transport());
    defer c.deinit();
    try c.flush();
    try testing.expectEqual(@as(usize, 0), fake.count());
    try c.close();
}

test "the sequence advances across flushes and the publisher ID stays the same" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{}, fake.transport());
    defer c.deinit();
    try c.topic("t").publish("x", false);
    try c.flush();
    try c.topic("t").publish("y", false);
    try c.flush();
    try testing.expectEqual(@as(usize, 2), fake.count());
    try testing.expectEqual(@as(i64, 1), fake.signals.items[0].sequence);
    try testing.expectEqual(@as(i64, 2), fake.signals.items[1].sequence);
    try testing.expectEqualStrings(fake.signals.items[0].publisher_id, fake.signals.items[1].publisher_id);
    try c.close();
}

test "reaching max_batch_size wakes the background flusher" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    // A long interval, so only the size can trigger the send.
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{ .batch_interval = .fromSeconds(3600), .max_batch_size = 2 }, fake.transport());
    defer c.deinit();
    try c.topic("t").publish("a", false);
    try c.topic("t").publish("b", false);
    try fake.waitFor(1);
    try testing.expectEqual(@as(usize, 2), fake.signals.items[0].items.len);
    try c.close();
    try testing.expectEqual(@as(usize, 1), fake.count());
}

test "close sends what is still buffered" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{ .batch_interval = .fromSeconds(3600) }, fake.transport());
    defer c.deinit();
    try c.topic("t").publish("a", false);
    try c.close();
    try testing.expectEqual(@as(usize, 1), fake.count());
    try testing.expectEqual(@as(usize, 1), fake.signals.items[0].items.len);
    // A second close returns at once; a publish after close is sent only by flush.
    try c.close();
    try c.topic("t").publish("late", false);
    try testing.expectEqual(@as(usize, 1), fake.count());
    try c.flush();
    try testing.expectEqual(@as(usize, 2), fake.count());
}

test "force_flush wakes the background flusher" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{ .batch_interval = .fromSeconds(3600) }, fake.transport());
    defer c.deinit();
    try c.topic("t").publish("a", true);
    try fake.waitFor(1);
    try c.close();
}

test "a batch the signal fails keeps its sequence and items for the next flush" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{ .batch_interval = .fromSeconds(3600) }, fake.transport());
    defer c.deinit();
    try c.topic("t").publish("a", false);
    fake.signal_error = error.RpcFailed;
    try testing.expectError(error.RpcFailed, c.flush());
    try c.topic("t").publish("b", false);
    fake.signal_error = null;
    try c.flush();
    // The retried batch first, with sequence 1, then the new item with sequence 2.
    try testing.expectEqual(@as(usize, 2), fake.count());
    try testing.expectEqual(@as(i64, 1), fake.signals.items[0].sequence);
    try testing.expectEqualStrings("a", try itemText(fake.arena.allocator(), fake.signals.items[0].items[0]));
    try testing.expectEqual(@as(i64, 2), fake.signals.items[1].sequence);
    try testing.expectEqualStrings("b", try itemText(fake.arena.allocator(), fake.signals.items[1].items[0]));
    try c.close();
}

test "a batch retried past max_retry_duration is dropped with error.FlushTimeout and the next batch gets a new sequence" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{ .batch_interval = .fromSeconds(3600), .max_retry_duration = .fromNanoseconds(1) }, fake.transport());
    defer c.deinit();
    try c.topic("t").publish("a", false);
    fake.signal_error = error.RpcFailed;
    try testing.expectError(error.RpcFailed, c.flush());
    // Wait until the awake clock has passed the pending batch's start by more than the limit.
    const start = c.publisher.pending_start;
    while (start.durationTo(Io.Clock.awake.now(testing.io)).nanoseconds <= 1) std.Thread.yield() catch {};
    try testing.expectError(error.FlushTimeout, c.flush());
    fake.signal_error = null;
    try c.topic("t").publish("b", false);
    try c.flush();
    try testing.expectEqual(@as(usize, 1), fake.count());
    try testing.expectEqual(@as(i64, 2), fake.signals.items[0].sequence);
    try c.close();
}

test "deinit without close frees what is buffered and pending" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{ .batch_interval = .fromSeconds(3600) }, fake.transport());
    try c.topic("t").publish("a", false);
    fake.signal_error = error.RpcFailed;
    try testing.expectError(error.RpcFailed, c.flush());
    try c.topic("t").publish("b", false);
    c.deinit();
    try testing.expectEqual(@as(usize, 0), fake.count());
}

test "a batch_interval of Duration.max leaves sends to flush without overflowing the flusher's wait" {
    var fake: FakePublish = .init(testing.io);
    defer fake.deinit();
    // Duration.max, the SDK's usual "no time limit", so only flush and close send.
    const c = try client.initWithTransport(testing.allocator, testing.io, "wf-1", .{ .batch_interval = .max }, fake.transport());
    defer c.deinit();
    try c.topic("t").publish("a", false);
    // The publish started the background flusher; wait until it is waiting for a wake.
    while (c.publisher.cond.state.load(.monotonic).waiters == 0) std.Thread.yield() catch {};
    try testing.expectEqual(@as(usize, 0), fake.count());
    try c.flush();
    try testing.expectEqual(@as(usize, 1), fake.count());
    try c.close();
}
