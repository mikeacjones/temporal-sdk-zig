//! The client's publish path: buffers encoded items, sends them to the workflow in batches
//! through the publish signal, and gives each batch the publisher's dedup key (a fixed
//! publisher ID and a sequence advanced only on a confirmed send), so a batch sent again
//! after a failure the workflow did see is dropped there.

const std = @import("std");
const temporal = @import("temporal");
const types = @import("types.zig");
const client_mod = temporal.client;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Duration = Io.Duration;

const log = std.log.scoped(.temporal_workflowstreams);

/// How the client reaches the workflow. The real one calls the Temporal client; tests use
/// fakes. Every operation may be called from several threads at once.
pub const Transport = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const PollError = client_mod.UpdateError || client_mod.UpdateResultError;
    pub const DescribeError = client_mod.DescribeError;

    /// What a poll learned besides its result, in the poll's arena.
    pub const PollOutcome = struct {
        /// The run the update was admitted to; empty if it was not admitted.
        run_id: []const u8 = "",
        /// Why the update failed, after `error.UpdateFailed`.
        failure: ?*const temporal.Failure = null,
    };

    pub const VTable = struct {
        signal: *const fn (ptr: *anyopaque, input: types.PublishInput) client_mod.SignalError!void,
        poll: *const fn (ptr: *anyopaque, arena: Allocator, input: types.PollInput, outcome: *PollOutcome) PollError!types.PollResult,
        /// The status of run `run_id` (empty: the latest run).
        describe: *const fn (ptr: *anyopaque, arena: Allocator, run_id: []const u8) DescribeError!client_mod.WorkflowExecutionStatus,
        queryOffset: *const fn (ptr: *anyopaque, arena: Allocator) client_mod.QueryError!i64,
    };

    pub fn signal(t: Transport, input: types.PublishInput) client_mod.SignalError!void {
        return t.vtable.signal(t.ptr, input);
    }
    pub fn poll(t: Transport, arena: Allocator, input: types.PollInput, outcome: *PollOutcome) PollError!types.PollResult {
        return t.vtable.poll(t.ptr, arena, input, outcome);
    }
    pub fn describe(t: Transport, arena: Allocator, run_id: []const u8) DescribeError!client_mod.WorkflowExecutionStatus {
        return t.vtable.describe(t.ptr, arena, run_id);
    }
    pub fn queryOffset(t: Transport, arena: Allocator) client_mod.QueryError!i64 {
        return t.vtable.queryOffset(t.ptr, arena);
    }
};

pub const Options = struct {
    batch_interval: Duration = .fromSeconds(2),
    max_batch_size: usize = 0,
    max_retry_duration: Duration = .fromSeconds(10 * 60),
};

pub const FlushError = error{FlushTimeout} || client_mod.SignalError;

/// The longest single wait or sleep handed to std.Io. std.Io adds a timeout to the clock's
/// current time and overflows (a panic in safe builds) for a duration near `Duration.max`,
/// so longer durations from options are waited in parts of this size.
pub const max_io_wait: Duration = .fromSeconds(60 * 60);

/// Sleeps `duration` on the awake clock, in parts of at most `max_io_wait`, so any duration
/// is safe: `Duration.max` sleeps until canceled. Zero or negative returns at once.
pub fn sleep(io: Io, duration: Duration) Io.Cancelable!void {
    var remaining = duration.nanoseconds;
    while (remaining > 0) {
        const part = @min(remaining, max_io_wait.nanoseconds);
        try io.sleep(.{ .nanoseconds = part }, .awake);
        remaining -= part;
    }
}

/// One buffered item; both slices are owned with the publisher's gpa.
const Item = struct {
    topic: []u8,
    data: []u8,

    fn free(item: Item, gpa: Allocator) void {
        gpa.free(item.topic);
        gpa.free(item.data);
    }
};

/// Thread-safe, except `deinit`.
pub const Publisher = struct {
    gpa: Allocator,
    io: Io,
    transport: Transport,
    publisher_id: [16]u8,
    batch_interval: Duration,
    max_batch_size: usize,
    max_retry_duration: Duration,

    /// Guards every field below except `flush_mutex`. Never held across a signal.
    mutex: Io.Mutex = .init,
    /// Wakes the background task: on `wake` and on `stopping`.
    cond: Io.Condition = .init,
    buffer: std.ArrayList(Item) = .empty,
    /// The batch being sent or to send again, with its sequence; null when none.
    pending: ?[]Item = null,
    pending_sequence: i64 = 0,
    /// When the pending batch was first taken, on the awake clock.
    pending_start: Io.Timestamp = .zero,
    /// The last sequence the workflow confirmed.
    sequence: i64 = 0,
    started: bool = false,
    closed: bool = false,
    stopping: bool = false,
    wake: bool = false,
    /// A FlushTimeout the background task hit, for the next `flush` or `close` to return.
    timed_out: bool = false,
    task: ?Io.Future(void) = null,

    /// Serializes sends.
    flush_mutex: Io.Mutex = .init,

    pub fn init(gpa: Allocator, io: Io, transport: Transport, options: Options) Publisher {
        var random: [8]u8 = undefined;
        io.random(&random);
        return .{
            .gpa = gpa,
            .io = io,
            .transport = transport,
            .publisher_id = std.fmt.bytesToHex(random, .lower),
            .batch_interval = if (options.batch_interval.nanoseconds <= 0) (Options{}).batch_interval else options.batch_interval,
            .max_batch_size = options.max_batch_size,
            .max_retry_duration = if (options.max_retry_duration.nanoseconds <= 0) (Options{}).max_retry_duration else options.max_retry_duration,
        };
    }

    /// Stops the background task without sending, and frees everything still buffered.
    pub fn deinit(p: *Publisher) void {
        p.stopTask();
        for (p.buffer.items) |item| item.free(p.gpa);
        p.buffer.deinit(p.gpa);
        if (p.pending) |batch| freeBatch(p.gpa, batch);
        p.* = undefined;
    }

    /// Buffers an item whose data is already wire text; both are copied. Starts the
    /// background task on first use, and wakes it on `force_flush` or a full batch.
    pub fn publish(p: *Publisher, topic: []const u8, data: []const u8, force_flush: bool) error{OutOfMemory}!void {
        const owned_topic = try p.gpa.dupe(u8, topic);
        const item: Item = .{ .topic = owned_topic, .data = p.gpa.dupe(u8, data) catch |err| {
            p.gpa.free(owned_topic);
            return err;
        } };
        p.mutex.lockUncancelable(p.io);
        defer p.mutex.unlock(p.io);
        p.buffer.append(p.gpa, item) catch |err| {
            item.free(p.gpa);
            return err;
        };
        if (force_flush or (p.max_batch_size > 0 and p.buffer.items.len >= p.max_batch_size)) {
            p.wake = true;
            p.cond.signal(p.io);
        }
        if (!p.started and !p.closed) {
            p.started = true;
            // Started under the mutex so `close` sees the task; the task waits for it.
            p.task = p.io.concurrent(run, .{p}) catch blk: {
                log.warn("workflow stream publisher {s}: no concurrent task is available for the background flusher; items are sent only by flush and close", .{&p.publisher_id});
                break :blk null;
            };
        }
    }

    fn run(p: *Publisher) void {
        p.mutex.lockUncancelable(p.io);
        outer: while (!p.stopping) {
            // Waits until woken, stopped or `batch_interval` has passed, in parts of at most
            // `max_io_wait`, so any interval (Duration.max included) is safe.
            const deadline = Io.Clock.awake.now(p.io).nanoseconds +| p.batch_interval.nanoseconds;
            while (!p.wake and !p.stopping) {
                const now = Io.Clock.awake.now(p.io).nanoseconds;
                if (now >= deadline) break;
                const part: Duration = .{ .nanoseconds = @min(deadline - now, max_io_wait.nanoseconds) };
                p.cond.waitTimeout(p.io, &p.mutex, .{ .duration = .{ .raw = part, .clock = .awake } }) catch |err| switch (err) {
                    error.Timeout => {},
                    error.Canceled => break :outer,
                };
            }
            if (p.stopping) break;
            p.wake = false;
            p.mutex.unlock(p.io);
            p.send() catch |err| switch (err) {
                error.FlushTimeout => {
                    p.mutex.lockUncancelable(p.io);
                    p.timed_out = true;
                    break;
                },
                error.Canceled => {
                    p.mutex.lockUncancelable(p.io);
                    break;
                },
                // The batch stays pending and is sent again next time.
                else => {},
            };
            p.mutex.lockUncancelable(p.io);
        }
        p.mutex.unlock(p.io);
    }

    /// Sends the pending batch again, or else makes the buffer the pending batch and sends
    /// it. Drops a pending batch older than `max_retry_duration` with `error.FlushTimeout`.
    fn send(p: *Publisher) FlushError!void {
        p.flush_mutex.lock(p.io) catch return error.Canceled;
        defer p.flush_mutex.unlock(p.io);

        p.mutex.lockUncancelable(p.io);
        const now = Io.Clock.awake.now(p.io);
        const batch: []Item, const sequence: i64 = if (p.pending) |batch| blk: {
            if (p.pending_start.durationTo(now).nanoseconds > p.max_retry_duration.nanoseconds) {
                // The workflow may have accepted this sequence, so the next batch takes the
                // one after it, or it would be dropped as a duplicate.
                p.sequence = p.pending_sequence;
                p.pending = null;
                p.mutex.unlock(p.io);
                log.warn("workflow stream publisher {s}: a batch of {d} items with sequence {d} was not confirmed within max_retry_duration ({d} ms); it is dropped", .{ &p.publisher_id, batch.len, p.sequence, @divTrunc(p.max_retry_duration.nanoseconds, std.time.ns_per_ms) });
                freeBatch(p.gpa, batch);
                return error.FlushTimeout;
            }
            break :blk .{ batch, p.pending_sequence };
        } else if (p.buffer.items.len > 0) blk: {
            const batch = p.buffer.toOwnedSlice(p.gpa) catch {
                p.mutex.unlock(p.io);
                return error.OutOfMemory;
            };
            p.pending = batch;
            p.pending_sequence = p.sequence + 1;
            p.pending_start = now;
            break :blk .{ batch, p.pending_sequence };
        } else {
            p.mutex.unlock(p.io);
            return;
        };
        p.mutex.unlock(p.io);

        // Only `send`, under flush_mutex, changes `pending`, so `batch` stays alive here.
        var arena_state: std.heap.ArenaAllocator = .init(p.gpa);
        defer arena_state.deinit();
        const entries = try arena_state.allocator().alloc(types.PublishEntry, batch.len);
        for (entries, batch) |*entry, item| entry.* = .{ .topic = item.topic, .data = item.data };
        try p.transport.signal(.{ .items = entries, .publisher_id = &p.publisher_id, .sequence = sequence });

        p.mutex.lockUncancelable(p.io);
        p.sequence = sequence;
        p.pending = null;
        p.mutex.unlock(p.io);
        freeBatch(p.gpa, batch);
    }

    /// Sends what was buffered or pending when called and returns once the workflow has
    /// confirmed it.
    pub fn flush(p: *Publisher) FlushError!void {
        try p.takeTimeout();
        p.mutex.lockUncancelable(p.io);
        if (p.pending == null and p.buffer.items.len == 0) {
            p.mutex.unlock(p.io);
            return;
        }
        const base = if (p.pending != null) p.pending_sequence else p.sequence;
        const target = if (p.buffer.items.len > 0) base + 1 else base;
        p.mutex.unlock(p.io);
        while (true) {
            p.mutex.lockUncancelable(p.io);
            const confirmed = p.sequence;
            p.mutex.unlock(p.io);
            if (confirmed >= target) break;
            try p.send();
        }
        try p.takeTimeout();
    }

    /// Stops the background task and sends everything left. A second call returns at once.
    pub fn close(p: *Publisher) FlushError!void {
        p.mutex.lockUncancelable(p.io);
        if (p.closed) {
            p.mutex.unlock(p.io);
            return;
        }
        p.closed = true;
        p.mutex.unlock(p.io);
        p.stopTask();
        while (true) {
            p.mutex.lockUncancelable(p.io);
            const more = p.pending != null or p.buffer.items.len > 0;
            p.mutex.unlock(p.io);
            if (!more) break;
            try p.send();
        }
        try p.takeTimeout();
    }

    /// Stops the background task, if one runs, by flag and condition, and waits for it.
    fn stopTask(p: *Publisher) void {
        p.mutex.lockUncancelable(p.io);
        p.stopping = true;
        p.cond.broadcast(p.io);
        var task = p.task;
        p.task = null;
        p.mutex.unlock(p.io);
        if (task) |*t| t.await(p.io);
    }

    fn takeTimeout(p: *Publisher) error{FlushTimeout}!void {
        p.mutex.lockUncancelable(p.io);
        defer p.mutex.unlock(p.io);
        if (!p.timed_out) return;
        p.timed_out = false;
        return error.FlushTimeout;
    }

    /// For tests: the number of items buffered and not yet taken into a batch.
    pub fn buffered(p: *Publisher) usize {
        p.mutex.lockUncancelable(p.io);
        defer p.mutex.unlock(p.io);
        return p.buffer.items.len;
    }
};

fn freeBatch(gpa: Allocator, batch: []Item) void {
    for (batch) |item| item.free(gpa);
    gpa.free(batch);
}
