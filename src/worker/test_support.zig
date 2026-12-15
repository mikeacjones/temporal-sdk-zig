//! Test helpers that worker.zig's tests and the activity runner's tests
//! (`activity_runner_test.zig`) share.
//!
//! Internal: not reachable from `@import("temporal")`.
const std = @import("std");
const log_mod = @import("../log.zig");
const Io = std.Io;
const testing = std.testing;

/// A thread-safe sink that keeps SDK records and counts forwarded core records (those with a
/// `target` field) without keeping them.
pub const RecordingSink = struct {
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator = .init(testing.allocator),
    records: std.ArrayList(Record) = .empty,
    core_records: usize = 0,
    /// Broadcast for each record kept.
    changed: Io.Condition = .init,

    pub const Record = struct { level: log_mod.Level, message: []const u8, fields: []const log_mod.Field };

    pub fn sink(r: *RecordingSink) log_mod.Sink {
        return .{ .ptr = r, .vtable = &.{ .log = record } };
    }

    pub fn deinit(r: *RecordingSink) void {
        r.arena.deinit();
    }

    fn record(ptr: ?*anyopaque, level: log_mod.Level, message: []const u8, fields: []const log_mod.Field) void {
        const r: *RecordingSink = @ptrCast(@alignCast(ptr.?));
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        for (fields) |f| if (std.mem.eql(u8, f.key, "target")) {
            r.core_records += 1;
            r.changed.broadcast(testing.io);
            return;
        };
        const a = r.arena.allocator();
        const copy = a.alloc(log_mod.Field, fields.len) catch return;
        for (fields, copy) |f, *c| c.* = .{ .key = a.dupe(u8, f.key) catch return, .value = a.dupe(u8, f.value) catch return };
        r.records.append(a, .{ .level = level, .message = a.dupe(u8, message) catch return, .fields = copy }) catch return;
        r.changed.broadcast(testing.io);
    }

    /// How many records have `message` and, for each pair in `want`, a field with that value.
    pub fn count(r: *RecordingSink, message: []const u8, want: []const log_mod.Field) usize {
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        return r.countLocked(message, want, null);
    }

    /// Like `count`, only counting records at `level`.
    pub fn countAt(r: *RecordingSink, level: log_mod.Level, message: []const u8, want: []const log_mod.Field) usize {
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        return r.countLocked(message, want, level);
    }

    /// Waits up to `timeout` for a record that `count` would count.
    pub fn waitFor(r: *RecordingSink, message: []const u8, want: []const log_mod.Field, timeout: Io.Duration) Io.Condition.WaitTimeoutError!void {
        const deadline = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = timeout, .clock = .awake });
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        while (r.countLocked(message, want, null) == 0) try r.changed.waitTimeout(testing.io, &r.mutex, .{ .deadline = deadline });
    }

    fn countLocked(r: *RecordingSink, message: []const u8, want: []const log_mod.Field, level: ?log_mod.Level) usize {
        var n: usize = 0;
        records: for (r.records.items) |rec| {
            if (!std.mem.eql(u8, rec.message, message)) continue;
            if (level) |l| if (rec.level != l) continue;
            for (want) |w| {
                const found = for (rec.fields) |f| {
                    if (std.mem.eql(u8, f.key, w.key)) break std.mem.eql(u8, f.value, w.value);
                } else false;
                if (!found) continue :records;
            }
            n += 1;
        }
        return n;
    }

    pub fn coreRecords(r: *RecordingSink) usize {
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        return r.core_records;
    }

    /// Waits up to `timeout` for more than `seen` core records.
    pub fn waitForCoreRecordsPast(r: *RecordingSink, seen: usize, timeout: Io.Duration) Io.Condition.WaitTimeoutError!void {
        const deadline = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = timeout, .clock = .awake });
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        while (r.core_records <= seen) try r.changed.waitTimeout(testing.io, &r.mutex, .{ .deadline = deadline });
    }
};

/// An Io whose `concurrent` and `groupConcurrent` succeed until the test sets the matching
/// flag, then fail, standing in for a machine that runs out of threads while the worker's
/// poll loops run.
pub const RefusingConcurrency = struct {
    var inner: Io = undefined;
    var vtable: Io.VTable = undefined;
    pub var refuse_concurrent: std.atomic.Value(bool) = .init(false);
    pub var refuse_group: std.atomic.Value(bool) = .init(false);
    pub var refused: std.atomic.Value(usize) = .init(0);

    pub fn io(base: Io) Io {
        inner = base;
        refuse_concurrent.store(false, .release);
        refuse_group.store(false, .release);
        refused.store(0, .release);
        vtable = base.vtable.*;
        vtable.concurrent = concurrent;
        vtable.groupConcurrent = groupConcurrent;
        return .{ .userdata = base.userdata, .vtable = &vtable };
    }

    fn concurrent(
        userdata: ?*anyopaque,
        result_len: usize,
        result_alignment: std.mem.Alignment,
        context: []const u8,
        context_alignment: std.mem.Alignment,
        start: *const fn (context: *const anyopaque, result: *anyopaque) void,
    ) Io.ConcurrentError!*Io.AnyFuture {
        if (refuse_concurrent.load(.acquire)) {
            _ = refused.fetchAdd(1, .acq_rel);
            return error.ConcurrencyUnavailable;
        }
        return inner.vtable.concurrent(userdata, result_len, result_alignment, context, context_alignment, start);
    }

    fn groupConcurrent(
        userdata: ?*anyopaque,
        group: *Io.Group,
        context: []const u8,
        context_alignment: std.mem.Alignment,
        start: *const fn (context: *const anyopaque) void,
    ) Io.ConcurrentError!void {
        if (refuse_group.load(.acquire)) {
            _ = refused.fetchAdd(1, .acq_rel);
            return error.ConcurrencyUnavailable;
        }
        return inner.vtable.groupConcurrent(userdata, group, context, context_alignment, start);
    }
};

/// A `FailingAllocator` that also counts the allocations it refused. The sweep can't tell
/// which allocation fails from its index alone: how many allocations a task takes varies
/// from one iteration to the next (the running map keeps the capacity an earlier task gave
/// it, and the server's IDs, timestamps and token move arena chunk boundaries). Once the
/// failure is induced every later allocation fails too, so one refusal means the induced
/// failure was the last allocation the task tried.
pub const CountingFailures = struct {
    failing: std.testing.FailingAllocator,
    refused: std.atomic.Value(usize) = .init(0),

    pub fn allocator(c: *CountingFailures) std.mem.Allocator {
        return .{ .ptr = c, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const c: *CountingFailures = @ptrCast(@alignCast(ctx));
        const ptr = c.failing.allocator().rawAlloc(len, alignment, ra);
        if (ptr == null) _ = c.refused.fetchAdd(1, .monotonic);
        return ptr;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const c: *CountingFailures = @ptrCast(@alignCast(ctx));
        return c.failing.allocator().rawResize(memory, alignment, new_len, ra);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const c: *CountingFailures = @ptrCast(@alignCast(ctx));
        return c.failing.allocator().rawRemap(memory, alignment, new_len, ra);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const c: *CountingFailures = @ptrCast(@alignCast(ctx));
        c.failing.allocator().rawFree(memory, alignment, ra);
    }
};
