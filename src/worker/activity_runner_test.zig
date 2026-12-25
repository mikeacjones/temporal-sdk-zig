//! The activity runner's tests, through its public declarations only, with no server and no
//! core: a `Recorder` stands in for the link to the core and the client.
const std = @import("std");
const proto = @import("../proto.zig");
const converter = @import("../converter.zig");
const activity = @import("../activity.zig");
const interceptor = @import("../interceptor.zig");
const log_mod = @import("../log.zig");
const Instance = @import("../workflow/Instance.zig");
const ActivityRunner = @import("ActivityRunner.zig");
const test_support = @import("test_support.zig");
const RecordingSink = test_support.RecordingSink;
const RefusingConcurrency = test_support.RefusingConcurrency;
const CountingFailures = test_support.CountingFailures;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

const task_pb = proto.coresdk.activity_task;
const Completion = proto.coresdk.self.ActivityTaskCompletion;
const Failure = proto.temporal.api.failure.v1.Failure;

/// How long a test waits for something the runner does on another thread before it fails.
const patience: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } };

/// The runner's link for tests: keeps, decoded into memory of its own and in order, what the
/// runner sent, and answers `cancelRequested` as told. Thread-safe.
const Recorder = struct {
    mutex: Io.Mutex = .init,
    /// Broadcast for each completion and heartbeat kept.
    changed: Io.Condition = .init,
    arena: std.heap.ArenaAllocator = .init(testing.allocator),
    completions: std.ArrayList(Completion) = .empty,
    /// For each completion, how many heartbeats came before it.
    heartbeats_before: std.ArrayList(usize) = .empty,
    heartbeats: std.ArrayList(proto.coresdk.self.ActivityHeartbeat) = .empty,
    /// The task tokens `cancelRequested` was asked about.
    questions: std.ArrayList([]const u8) = .empty,
    /// What `cancelRequested` answers.
    cancel_requested: interceptor.ClientError!bool = false,
    /// `complete` calls that returned `error.OutOfMemory` because `gpa` refused the cell.
    cells_refused: usize = 0,

    fn link(r: *Recorder) ActivityRunner.Link {
        return .{ .ptr = r, .vtable = &.{ .complete = complete, .heartbeat = heartbeat, .cancelRequested = cancelRequested } };
    }

    fn deinit(r: *Recorder) void {
        r.arena.deinit();
    }

    // zlinter-disable no_panic - fake Link test callbacks cannot return harness errors
    /// Takes its cell from `gpa` and frees it before returning, as the bridge does, so a
    /// refusal hands nothing over.
    fn complete(ptr: *anyopaque, gpa: Allocator, encoded: []const u8, _: ?*?[]u8) ActivityRunner.Link.CompleteError!void {
        const r: *Recorder = @ptrCast(@alignCast(ptr));
        const cell = gpa.alloc(u8, 64) catch {
            r.mutex.lockUncancelable(testing.io);
            defer r.mutex.unlock(testing.io);
            r.cells_refused += 1;
            return error.OutOfMemory;
        };
        defer gpa.free(cell);
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        var reader: Io.Reader = .fixed(encoded);
        const decoded = Completion.decode(&reader, r.arena.allocator()) catch @panic("the runner sent a completion that doesn't decode");
        r.completions.append(r.arena.allocator(), decoded) catch @panic("out of memory recording a completion");
        r.heartbeats_before.append(r.arena.allocator(), r.heartbeats.items.len) catch @panic("out of memory recording a completion");
        r.changed.broadcast(testing.io);
    }

    fn heartbeat(ptr: *anyopaque, _: Allocator, encoded: []const u8, _: ?*?[]u8) error{HeartbeatFailed}!void {
        const r: *Recorder = @ptrCast(@alignCast(ptr));
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        var reader: Io.Reader = .fixed(encoded);
        const decoded = proto.coresdk.self.ActivityHeartbeat.decode(&reader, r.arena.allocator()) catch @panic("the runner sent a heartbeat that doesn't decode");
        r.heartbeats.append(r.arena.allocator(), decoded) catch @panic("out of memory recording a heartbeat");
        r.changed.broadcast(testing.io);
    }

    fn cancelRequested(ptr: *anyopaque, _: Allocator, task_token: []const u8, _: []const converter.Payload, _: *const converter.Context) interceptor.ClientError!bool {
        const r: *Recorder = @ptrCast(@alignCast(ptr));
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        r.questions.append(r.arena.allocator(), r.arena.allocator().dupe(u8, task_token) catch @panic("out of memory")) catch @panic("out of memory");
        return r.cancel_requested;
    }
    // zlinter-enable no_panic

    /// The `n`-th completion (1-based), waiting for it.
    fn completion(r: *Recorder, n: usize) !Completion {
        const deadline = patience.toTimestamp(testing.io).?;
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        while (r.completions.items.len < n) try r.changed.waitTimeout(testing.io, &r.mutex, .{ .deadline = deadline });
        return r.completions.items[n - 1];
    }

    /// The `n`-th heartbeat (1-based), waiting for it.
    fn nthHeartbeat(r: *Recorder, n: usize) !proto.coresdk.self.ActivityHeartbeat {
        const deadline = patience.toTimestamp(testing.io).?;
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        while (r.heartbeats.items.len < n) try r.changed.waitTimeout(testing.io, &r.mutex, .{ .deadline = deadline });
        return r.heartbeats.items[n - 1];
    }

    fn count(r: *Recorder) usize {
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        return r.completions.items.len;
    }
};

/// A task's bytes, and how many times the runner released them.
const Polled = struct {
    bytes: []const u8,
    released: std.atomic.Value(u32) = .init(0),

    fn task(p: *Polled) ActivityRunner.Task {
        return .{ .bytes = p.bytes, .owner = .{ @intFromPtr(p), 0 }, .release = release };
    }

    fn release(owner: [2]usize) void {
        const p: *Polled = @ptrFromInt(owner[0]);
        _ = p.released.fetchAdd(1, .acq_rel);
    }

    fn releases(p: *const Polled) u32 {
        return p.released.load(.acquire);
    }
};

/// The test activities. Each test resets them first.
const Probe = struct {
    var started: Io.Event = .unset;
    var release: Io.Event = .unset;
    var calls: std.atomic.Value(u32) = .init(0);
    var ctx: std.atomic.Value(?*activity.Context) = .init(null);

    fn reset() void {
        started = .unset;
        release = .unset;
        calls.store(0, .release);
        ctx.store(null, .release);
    }

    fn done(_: *activity.Context) ![]const u8 {
        _ = calls.fetchAdd(1, .acq_rel);
        return "done";
    }
    const Done = activity.Def("Done", done);

    /// Waits for its cancel.
    fn waitCancel(c: *activity.Context) ![]const u8 {
        _ = calls.fetchAdd(1, .acq_rel);
        started.set(c.io());
        var never: Io.Event = .unset;
        try never.wait(c.io());
        return "not canceled";
    }
    const WaitCancel = activity.Def("WaitCancel", waitCancel);

    /// Shows its context, then holds on until `release`, whatever cancel arrives; then ends
    /// canceled if a cancel reached its task, or "not canceled" after 30 s.
    fn holdThenCancel(c: *activity.Context) ![]const u8 {
        ctx.store(c, .release);
        started.set(c.io());
        release.waitUncancelable(c.io());
        var never: Io.Event = .unset;
        never.waitTimeout(c.io(), patience) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.Timeout => {},
        };
        return "not canceled";
    }
    const HoldThenCancel = activity.Def("HoldThenCancel", holdThenCancel);

    fn waitStop(c: *activity.Context) ![]const u8 {
        started.set(c.io());
        try c.waitForWorkerStop();
        return "stopped";
    }
    const WaitStop = activity.Def("WaitStop", waitStop);

    fn stopping(c: *activity.Context) ![]const u8 {
        return if (c.isWorkerStopping()) "stopping" else "running";
    }
    const Stopping = activity.Def("Stopping", stopping);

    /// A result large enough that encoding it needs memory of its own.
    fn fill(c: *activity.Context) ![]const u8 {
        const result = try c.allocator().alloc(u8, fill_len);
        @memset(result, 'x');
        return result;
    }
    const Fill = activity.Def("Fill", fill);
    const fill_len = 64 * 1024;
};

/// A runner on one queue, its link a `Recorder` and its sink a `RecordingSink`. Don't move it
/// after `init`.
const Harness = struct {
    sink: RecordingSink,
    recorder: Recorder,
    activities: std.StringHashMapUnmanaged(activity.Registered),
    arena: std.heap.ArenaAllocator,
    runner: ActivityRunner,
    queue: ActivityRunner.Queue,

    const task_queue = "runner-tests";

    fn init(h: *Harness, gpa: Allocator, io: Io) !void {
        Probe.reset();
        h.sink = .{};
        h.recorder = .{};
        h.activities = .empty;
        h.arena = .init(testing.allocator);
        inline for (.{ Probe.Done, Probe.WaitCancel, Probe.HoldThenCancel, Probe.WaitStop, Probe.Stopping, Probe.Fill }) |Def|
            try h.activities.put(h.arena.allocator(), Def.activity_name, Def.registered);
        h.runner = .init(.{ .gpa = gpa, .io = io, .namespace = "default", .logger = h.sink.sink(), .activities = &h.activities });
        h.queue = h.runner.queue(task_queue, h.recorder.link());
    }

    /// Drains the queue and frees everything.
    fn deinit(h: *Harness) void {
        h.queue.drain();
        h.runner.deinit();
        h.recorder.deinit();
        h.sink.deinit();
        h.arena.deinit();
    }

    fn start(h: *Harness, token: []const u8, comptime Activity: type) !*Polled {
        return h.polled(.{ .task_token = token, .variant = .{ .start = .{
            .activity_id = "act-1",
            .activity_type = Activity.activity_name,
            .workflow_type = "Workflow",
            .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
            .attempt = 1,
        } } });
    }

    fn cancel(h: *Harness, token: []const u8, reason: task_pb.ActivityCancelReason) !*Polled {
        return h.polled(.{ .task_token = token, .variant = .{ .cancel = .{ .reason = reason } } });
    }

    fn cancelWithDetails(h: *Harness, token: []const u8, reason: task_pb.ActivityCancelReason, details: task_pb.ActivityCancellationDetails) !*Polled {
        return h.polled(.{ .task_token = token, .variant = .{ .cancel = .{ .reason = reason, .details = details } } });
    }

    fn polled(h: *Harness, task: task_pb.ActivityTask) !*Polled {
        const a = h.arena.allocator();
        var encoded: Io.Writer.Allocating = .init(a);
        try task.encode(&encoded.writer, a);
        const p = try a.create(Polled);
        p.* = .{ .bytes = encoded.written() };
        return p;
    }
};

fn expectCompleted(c: Completion, token: []const u8, result: []const u8) !void {
    try testing.expectEqualStrings(token, c.task_token);
    try testing.expect(c.result.?.status.? == .completed);
    const payload = c.result.?.status.?.completed.result.?;
    try testing.expect(std.mem.find(u8, payload.data, result) != null);
}

fn expectFailed(c: Completion, token: []const u8, failure_type: []const u8, non_retryable: bool) !Failure {
    try testing.expectEqualStrings(token, c.task_token);
    try testing.expect(c.result.?.status.? == .failed);
    const f = c.result.?.status.?.failed.failure.?;
    const info = f.failure_info.?.application_failure_info;
    try testing.expectEqualStrings(failure_type, info.type);
    try testing.expectEqual(non_retryable, info.non_retryable);
    return f;
}

fn expectCanceled(c: Completion, token: []const u8, message: []const u8) !void {
    try testing.expectEqualStrings(token, c.task_token);
    try testing.expect(c.result.?.status.? == .cancelled);
    const f = c.result.?.status.?.cancelled.failure.?;
    try testing.expectEqualStrings(message, f.message);
}

test "a Start task becomes exactly one completed completion and its task is released once" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const start = try h.start("token-1", Probe.Done);
    h.queue.receive(start.task());
    h.queue.drain();
    try testing.expectEqual(1, h.recorder.count());
    try expectCompleted(try h.recorder.completion(1), "token-1", "\"done\"");
    try testing.expectEqual(1, start.releases());
    try testing.expectEqual(1, Probe.calls.load(.acquire));
}

test "a Cancel task reaches its running attempt, which ends canceled with the reason sent" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const start = try h.start("token-1", Probe.WaitCancel);
    h.queue.receive(start.task());
    try Probe.started.waitTimeout(testing.io, patience);
    const cancel = try h.cancel("token-1", .TIMED_OUT);
    h.queue.receive(cancel.task());
    // The Cancel's task is released at once; the Start's once its completion is sent.
    try testing.expectEqual(1, cancel.releases());
    h.queue.drain();
    try testing.expectEqual(1, h.recorder.count());
    try expectCanceled(try h.recorder.completion(1), "token-1", "activity canceled: timed_out");
    try testing.expectEqual(1, start.releases());
}

/// An allocator that passes through to `testing.allocator` until `refusing` is set, then
/// refuses, counting each refusal.
const Switchable = struct {
    refusing: std.atomic.Value(bool) = .init(false),
    refused: std.atomic.Value(usize) = .init(0),

    fn allocator(s: *Switchable) Allocator {
        return .{ .ptr = s, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn refuse(s: *Switchable) bool {
        if (!s.refusing.load(.acquire)) return false;
        _ = s.refused.fetchAdd(1, .acq_rel);
        return true;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const s: *Switchable = @ptrCast(@alignCast(ctx));
        if (s.refuse()) return null;
        return testing.allocator.rawAlloc(len, alignment, ra);
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const s: *Switchable = @ptrCast(@alignCast(ctx));
        if (s.refuse()) return false;
        return testing.allocator.rawResize(memory, alignment, new_len, ra);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const s: *Switchable = @ptrCast(@alignCast(ctx));
        if (s.refuse()) return null;
        return testing.allocator.rawRemap(memory, alignment, new_len, ra);
    }

    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        testing.allocator.rawFree(memory, alignment, ra);
    }
};

test "a cancel task reaches its running activity without allocating" {
    var gpa: Switchable = .{};
    var h: Harness = undefined;
    try h.init(gpa.allocator(), testing.io);
    defer h.deinit();
    const start = try h.start("token-1", Probe.HoldThenCancel);
    h.queue.receive(start.task());
    try Probe.started.waitTimeout(testing.io, patience);
    const ctx = Probe.ctx.load(.acquire).?;

    gpa.refusing.store(true, .release);
    const first = try h.cancel("token-1", .CANCELLED);
    h.queue.receive(first.task());
    try testing.expectEqual(activity.CancelReason.canceled, ctx.cancelReason().?);
    try testing.expectEqual(activity.CancellationDetails{ .cancel_requested = true }, ctx.cancellationDetails().?);
    // A later cancel keeps the first reason; one for an activity not running is ignored.
    const later = try h.cancel("token-1", .TIMED_OUT);
    h.queue.receive(later.task());
    const elsewhere = try h.cancel("token-2", .TIMED_OUT);
    h.queue.receive(elsewhere.task());
    try testing.expectEqual(activity.CancelReason.canceled, ctx.cancelReason().?);
    try testing.expectEqual(activity.CancellationDetails{ .cancel_requested = true }, ctx.cancellationDetails().?);
    gpa.refusing.store(false, .release);
    try testing.expectEqual(0, gpa.refused.load(.acquire));

    // The first cancel woke the supervisor, which canceled the attempt's task.
    Probe.release.set(testing.io);
    h.queue.drain();
    try expectCanceled(try h.recorder.completion(1), "token-1", "activity canceled: canceled");
    for ([_]*Polled{ start, first, later, elsewhere }) |p| try testing.expectEqual(1, p.releases());
}

test "a cancel task delivers full ActivityCancellationDetails without allocating" {
    var gpa: Switchable = .{};
    var h: Harness = undefined;
    try h.init(gpa.allocator(), testing.io);
    defer h.deinit();
    const start = try h.start("token-1", Probe.HoldThenCancel);
    h.queue.receive(start.task());
    try Probe.started.waitTimeout(testing.io, patience);
    const ctx = Probe.ctx.load(.acquire).?;

    const cancel = try h.cancelWithDetails("token-1", .RESET, .{
        .is_paused = true,
        .is_reset = true,
    });
    gpa.refusing.store(true, .release);
    h.queue.receive(cancel.task());
    try testing.expectEqual(activity.CancelReason.reset, ctx.cancelReason().?);
    try testing.expectEqual(activity.CancellationDetails{ .paused = true, .reset = true }, ctx.cancellationDetails().?);
    gpa.refusing.store(false, .release);
    try testing.expectEqual(0, gpa.refused.load(.acquire));

    Probe.release.set(testing.io);
    h.queue.drain();
    _ = try expectFailed(try h.recorder.completion(1), "token-1", "ActivityReset", false);
    try testing.expectEqual(1, cancel.releases());
    try testing.expectEqual(1, start.releases());
}

test "a cancel task with cancel_requested alongside paused ends canceled without asking the server" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const start = try h.start("token-1", Probe.HoldThenCancel);
    h.queue.receive(start.task());
    try Probe.started.waitTimeout(testing.io, patience);
    const ctx = Probe.ctx.load(.acquire).?;

    const cancel = try h.cancelWithDetails("token-1", .CANCELLED, .{
        .is_cancelled = true,
        .is_paused = true,
    });
    h.queue.receive(cancel.task());
    try testing.expectEqual(activity.CancelReason.canceled, ctx.cancelReason().?);
    try testing.expectEqual(activity.CancellationDetails{ .cancel_requested = true, .paused = true }, ctx.cancellationDetails().?);
    Probe.release.set(testing.io);
    h.queue.drain();
    try expectCanceled(try h.recorder.completion(1), "token-1", "activity canceled: canceled");
    try testing.expectEqual(@as(usize, 0), h.recorder.questions.items.len);
}

test "notifyStop reaches an attempt that is running, and one that starts after it" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    // From the stop side: the attempt is tracked when the stop comes.
    const running = try h.start("token-1", Probe.WaitStop);
    h.queue.receive(running.task());
    try Probe.started.waitTimeout(testing.io, patience);
    h.runner.notifyStop();
    try expectCompleted(try h.recorder.completion(1), "token-1", "\"stopped\"");
    // From the receive side: the stop came first.
    const later = try h.start("token-2", Probe.Stopping);
    h.queue.receive(later.task());
    try expectCompleted(try h.recorder.completion(2), "token-2", "\"stopping\"");
    // Telling it again changes nothing.
    h.runner.notifyStop();
    h.queue.drain();
    try testing.expectEqual(2, h.recorder.count());
    try testing.expectEqual(1, running.releases());
    try testing.expectEqual(1, later.releases());
}

test "an attempt that runs out of memory anywhere from receive to its completion is completed once as a retryable failure" {
    var paths_reached: [4]bool = @splat(false);
    const paths = [_][]const u8{ "receiving an activity task", "decoding an activity task", "tracking an activity for cancellation", "reporting an activity" };
    var sent_from_stack: usize = 0;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        if (fail_index == 10_000) return error.TestSweepDidNotEnd;
        var counting: CountingFailures = .{ .failing = .init(testing.allocator, .{ .fail_index = fail_index }) };
        var h: Harness = undefined;
        try h.init(counting.allocator(), testing.io);
        defer h.deinit();
        const start = try h.start("token-1", Probe.Fill);
        h.queue.receive(start.task());
        h.queue.drain();
        try testing.expectEqual(1, start.releases());
        try testing.expectEqual(1, h.recorder.count());
        inline for (paths, &paths_reached) |what, *reached| {
            if (h.sink.countAt(.err, "Out of memory " ++ what ++ "; failing it as retryable so the server retries it", &.{}) > 0) reached.* = true;
        }
        const c = try h.recorder.completion(1);
        if (!counting.failing.has_induced_failure) {
            try expectCompleted(c, "token-1", "xxxx");
            try testing.expect(c.result.?.status.?.completed.result.?.data.len > Probe.fill_len);
            break;
        }
        switch (c.result.?.status.?) {
            .completed => {
                // Only the link's cell for the completion failed, the last allocation: the
                // completion was sent again with the cell on the stack. An allocation failure
                // swallowed before it would show as a second refusal, the cell's.
                try testing.expectEqual(1, counting.refused.load(.monotonic));
                try testing.expectEqual(1, h.recorder.cells_refused);
                sent_from_stack += 1;
            },
            else => {
                // Failed retryably, as an activity returning error.OutOfMemory is, wherever the
                // failure hit; never run untracked to a result.
                const f = try expectFailed(c, "token-1", "OutOfMemory", false);
                if (fail_index == 0) try testing.expectEqualStrings("the worker ran out of memory receiving the activity task", f.message);
            },
        }
    }
    try testing.expect(sent_from_stack > 0);
    for (paths, paths_reached) |what, reached| if (!reached) {
        std.debug.print("the sweep never ran out of memory {s}\n", .{what});
        return error.TestPathNotReached;
    };
}

test "an attempt the Io has no thread for fails retryably, from receive and from its supervisor, without running" {
    var h: Harness = undefined;
    try h.init(testing.allocator, RefusingConcurrency.io(testing.io));
    defer h.deinit();
    defer {
        RefusingConcurrency.refuse_group.store(false, .release);
        RefusingConcurrency.refuse_concurrent.store(false, .release);
    }

    // No supervisor: the completion is sent before `receive` returns.
    RefusingConcurrency.refuse_group.store(true, .release);
    const unsupervised = try h.start("token-1", Probe.Done);
    h.queue.receive(unsupervised.task());
    try testing.expectEqual(1, h.recorder.count());
    // Retry policies list this type as non-retryable by its literal name, so it must not change.
    const f = try expectFailed(try h.recorder.completion(1), "token-1", "NoThreadAvailable", false);
    try testing.expectEqualStrings("the worker's Io has no thread free to run activity act-1", f.message);
    try testing.expectEqual(1, unsupervised.releases());
    RefusingConcurrency.refuse_group.store(false, .release);

    // No task for the attempt: its supervisor sends the completion.
    RefusingConcurrency.refuse_concurrent.store(true, .release);
    const unstarted = try h.start("token-2", Probe.Done);
    h.queue.receive(unstarted.task());
    h.queue.drain();
    _ = try expectFailed(try h.recorder.completion(2), "token-2", ActivityRunner.no_thread_failure_type, false);
    try testing.expectEqual(1, unstarted.releases());
    try testing.expect(RefusingConcurrency.refused.load(.acquire) >= 2);
    try testing.expectEqual(0, Probe.calls.load(.acquire));
}

test "a paused or reset attempt ends as ActivityPause or ActivityReset unless the server asked to cancel it" {
    const Case = struct { reason: task_pb.ActivityCancelReason, answer: interceptor.ClientError!bool, failure_type: ?[]const u8 };
    const cases = [_]Case{
        .{ .reason = .PAUSED, .answer = false, .failure_type = "ActivityPause" },
        .{ .reason = .RESET, .answer = false, .failure_type = "ActivityReset" },
        .{ .reason = .PAUSED, .answer = true, .failure_type = null },
        .{ .reason = .RESET, .answer = true, .failure_type = null },
        // Asking failed: as if no cancel was requested.
        .{ .reason = .PAUSED, .answer = error.RpcFailed, .failure_type = "ActivityPause" },
    };
    for (cases) |case| {
        var h: Harness = undefined;
        try h.init(testing.allocator, testing.io);
        defer h.deinit();
        h.recorder.cancel_requested = case.answer;
        const start = try h.start("token-1", Probe.WaitCancel);
        h.queue.receive(start.task());
        try Probe.started.waitTimeout(testing.io, patience);
        const cancel = try h.cancel("token-1", case.reason);
        h.queue.receive(cancel.task());
        h.queue.drain();
        const c = try h.recorder.completion(1);
        if (case.failure_type) |t| {
            const f = try expectFailed(c, "token-1", t, false);
            const what = if (case.reason == .PAUSED) "paused" else "reset";
            var buf: [64]u8 = undefined;
            try testing.expectEqualStrings(try std.mem.print(&buf, "activity attempt ended because the activity was {s}", .{what}), f.message);
        } else try expectCanceled(c, "token-1", "activity canceled: canceled");
        // Asked once, about this attempt.
        try testing.expectEqual(1, h.recorder.questions.items.len);
        try testing.expectEqualStrings("token-1", h.recorder.questions.items[0]);
        if (case.answer) |_| {} else |_| try testing.expectEqual(1, h.sink.countAt(.debug, "asking whether a paused or reset activity was canceled failed: RpcFailed", &.{}));
        try testing.expectEqual(1, start.releases());
    }
}

test "a running attempt canceled for each reason the core sends ends canceled with that reason" {
    const Case = struct { reason: task_pb.ActivityCancelReason, message: []const u8 };
    const cases = [_]Case{
        .{ .reason = .NOT_FOUND, .message = "activity canceled: not_found" },
        .{ .reason = .CANCELLED, .message = "activity canceled: canceled" },
        .{ .reason = .TIMED_OUT, .message = "activity canceled: timed_out" },
        .{ .reason = .WORKER_SHUTDOWN, .message = "activity canceled: worker_shutdown" },
        // A reason this SDK doesn't know is a plain cancel.
        .{ .reason = @fromBackingInt(99), .message = "activity canceled: canceled" },
    };
    for (cases) |case| {
        var h: Harness = undefined;
        try h.init(testing.allocator, testing.io);
        defer h.deinit();
        const start = try h.start("token-1", Probe.WaitCancel);
        h.queue.receive(start.task());
        try Probe.started.waitTimeout(testing.io, patience);
        const cancel = try h.cancel("token-1", case.reason);
        h.queue.receive(cancel.task());
        h.queue.drain();
        try testing.expectEqual(1, h.recorder.count());
        try expectCanceled(try h.recorder.completion(1), "token-1", case.message);
        // Only a paused or reset attempt asks the server.
        try testing.expectEqual(0, h.recorder.questions.items.len);
    }
}

test "a Cancel for an attempt that already completed is ignored and released" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const start = try h.start("token-1", Probe.Done);
    h.queue.receive(start.task());
    h.queue.drain();
    try expectCompleted(try h.recorder.completion(1), "token-1", "\"done\"");
    const cancel = try h.cancel("token-1", .CANCELLED);
    h.queue.receive(cancel.task());
    // notifyStop after the attempt ended has nothing to tell.
    h.runner.notifyStop();
    h.queue.drain();
    try testing.expectEqual(1, h.recorder.count());
    try testing.expectEqual(1, h.sink.countAt(.debug, "a cancel task (canceled) arrived for an activity this worker is not running; ignoring it", &.{}));
    try testing.expectEqual(1, cancel.releases());
    try testing.expectEqual(1, start.releases());
}

test "a malformed task is released once, and failed as non-retryable when it names a token and a Start" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const a = h.arena.allocator();
    const valid_start = try h.start("token-1", Probe.Done);
    const valid_cancel = try h.cancel("token-1", .CANCELLED);
    const Raw = struct {
        fn polled(arena: Allocator, bytes: []const u8) !*Polled {
            const p = try arena.create(Polled);
            p.* = .{ .bytes = try arena.dupe(u8, bytes) };
            return p;
        }
    };
    // No bytes, and the Start cut off inside its Start: no token or no variant to read.
    const empty = try Raw.polled(a, "");
    const cut = try Raw.polled(a, valid_start.bytes[0 .. valid_start.bytes.len - 1]);
    // A Start whose body isn't protobuf: field 1 with wire type 7.
    const garbled = try Raw.polled(a, "\x0a\x07token-2\x1a\x01\x0f");
    // A Start followed by a Cancel: the Cancel, decoded last, replaces it.
    const other_start = try h.start("token-3", Probe.Done);
    const both = try Raw.polled(a, try std.mem.concat(a, u8, &.{ other_start.bytes, valid_cancel.bytes }));
    for ([_]*Polled{ empty, cut, garbled, both }) |p| h.queue.receive(p.task());
    h.queue.drain();
    for ([_]*Polled{ empty, cut, garbled, both }) |p| try testing.expectEqual(1, p.releases());
    try testing.expectEqual(2, h.sink.countAt(.err, "An activity task with no task token; it can't be completed", &.{.{ .key = "TaskQueue", .value = Harness.task_queue }}));
    try testing.expectEqual(2, h.recorder.count());
    const decode_failed = try expectFailed(try h.recorder.completion(1), "token-2", "ActivityTaskDecodeFailed", true);
    try testing.expect(std.mem.startsWith(u8, decode_failed.message, "the worker couldn't decode the activity task: "));
    // Failed under the token read first, the Start's.
    const no_start = try expectFailed(try h.recorder.completion(2), "token-3", "ActivityTaskDecodeFailed", true);
    try testing.expectEqualStrings("the worker couldn't decode the activity task: it holds no Start", no_start.message);
    try testing.expectEqual(0, Probe.calls.load(.acquire));
}

/// A link whose `complete` rejects every completion with a reason, as the core does for a
/// completion it can't take; its other calls do nothing.
const Rejecting = struct {
    calls: std.atomic.Value(u32) = .init(0),

    fn link(r: *Rejecting) ActivityRunner.Link {
        return .{ .ptr = r, .vtable = &.{ .complete = complete, .heartbeat = heartbeat, .cancelRequested = cancelRequested } };
    }

    fn complete(ptr: *anyopaque, gpa: Allocator, _: []const u8, rejection: ?*?[]u8) ActivityRunner.Link.CompleteError!void {
        const r: *Rejecting = @ptrCast(@alignCast(ptr));
        _ = r.calls.fetchAdd(1, .acq_rel);
        if (rejection) |out| out.* = try gpa.dupe(u8, "the core refused it");
        return error.CompletionFailed;
    }

    fn heartbeat(_: *anyopaque, _: Allocator, _: []const u8, _: ?*?[]u8) error{HeartbeatFailed}!void {}

    fn cancelRequested(_: *anyopaque, _: Allocator, _: []const u8, _: []const converter.Payload, _: *const converter.Context) interceptor.ClientError!bool {
        return false;
    }
};

test "a completion the link rejects is logged with the link's reason, which is freed" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    var rejecting: Rejecting = .{};
    var q = h.runner.queue(Harness.task_queue, rejecting.link());
    const start = try h.start("token-1", Probe.Done);
    q.receive(start.task());
    q.drain();
    // Sent once: a rejected completion isn't retried.
    try testing.expectEqual(1, rejecting.calls.load(.acquire));
    try testing.expectEqual(1, h.sink.countAt(.err, "completing an activity task failed: the core refused it", &.{}));
    try testing.expectEqual(1, start.releases());
}

/// Where an attempt's code runs with cancels blocked: the codecs, the failure converter and
/// the activity function record the protection they were called with.
const Protection = struct {
    var decode: ?Io.CancelProtection = null;
    var function: ?Io.CancelProtection = null;
    var to_failure: ?Io.CancelProtection = null;

    fn reset() void {
        decode = null;
        function = null;
        to_failure = null;
    }

    fn current(io: Io) Io.CancelProtection {
        const p = io.swapCancelProtection(.blocked);
        _ = io.swapCancelProtection(p);
        return p;
    }

    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = passEncode, .decode = passDecode } };
    }

    fn passEncode(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }

    fn passDecode(_: *anyopaque, arena: Allocator, io: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        if (decode == null) decode = current(io);
        return arena.dupe(converter.Payload, payloads);
    }

    fn failureConverter() converter.FailureConverter {
        return .{ .ptr = undefined, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
    }

    fn toFailure(_: *anyopaque, _: Allocator, _: *const converter.Context, _: ?anyerror, f: converter.Failure) error{OutOfMemory}!converter.Failure {
        to_failure = current(testing.io);
        return f;
    }

    fn fromFailure(_: *anyopaque, _: Allocator, _: *const converter.Context, f: converter.Failure) error{OutOfMemory}!converter.Failure {
        return f;
    }

    fn fails(c: *activity.Context) ![]const u8 {
        function = current(c.io());
        return error.Boom;
    }
    const Fails = activity.Def("Fails", fails);
};

test "an attempt's SDK code runs with cancels blocked, and only its activity function sees them" {
    Protection.reset();
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), Protection.Fails.activity_name, Protection.Fails.registered);
    const codecs = [_]converter.PayloadCodec{Protection.codec()};
    h.runner.options.codecs = &codecs;
    h.runner.options.failure_converter = Protection.failureConverter();
    // Heartbeat details from an earlier attempt, so the codecs decode something.
    const a = h.arena.allocator();
    const details = try a.alloc(converter.Payload, 1);
    details[0] = .{ .data = "\"progress\"" };
    const start = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Protection.Fails.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 2,
        .heartbeat_details = .fromOwnedSlice(details),
    } } });
    h.queue.receive(start.task());
    h.queue.drain();
    _ = try expectFailed(try h.recorder.completion(1), "token-1", "Boom", false);
    try testing.expectEqual(Io.CancelProtection.blocked, Protection.decode.?);
    try testing.expectEqual(Io.CancelProtection.unblocked, Protection.function.?);
    try testing.expectEqual(Io.CancelProtection.blocked, Protection.to_failure.?);
}

/// Counts the attempts the worker's interceptors were asked about.
const CountingInterceptor = struct {
    seen: std.atomic.Value(u32) = .init(0),

    pub fn interceptActivity(c: *CountingInterceptor, _: *activity.Context) error{OutOfMemory}!interceptor.Activity {
        _ = c.seen.fetchAdd(1, .acq_rel);
        return .{};
    }
};

/// A session host's lookup that knows one session activity, "SessionDone", run as `Probe.done`.
const OneSession = struct {
    const activity_name = "SessionDone";

    fn registered(_: *anyopaque, activity_type: []const u8) ?activity.Registered {
        if (!std.mem.eql(u8, activity_type, activity_name)) return null;
        return Probe.Done.registered;
    }
};

/// An activity type no runner registers.
const Unknown = struct {
    const activity_name = "Unknown";
};

test "a side effect and a session activity skip the worker's interceptors, which see other attempts" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    var counting: CountingInterceptor = .{};
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(CountingInterceptor, &counting)};
    h.runner.options.interceptors = &interceptors;
    var host: u8 = 0;
    h.runner.options.sessions = .{ .ptr = &host, .registered = OneSession.registered };
    const a = h.arena.allocator();
    const value = try a.alloc(converter.Payload, 1);
    value[0] = .{ .data = "\"recorded\"" };
    const side_effect = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "1",
        .activity_type = Instance.side_effect_activity_type,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .is_local = true,
        .attempt = 1,
        .input = .fromOwnedSlice(value),
    } } });
    h.queue.receive(side_effect.task());
    h.queue.drain();
    try expectCompleted(try h.recorder.completion(1), "token-1", "\"recorded\"");
    const session = try h.start("token-2", OneSession);
    h.queue.receive(session.task());
    h.queue.drain();
    try expectCompleted(try h.recorder.completion(2), "token-2", "\"done\"");
    try testing.expectEqual(0, counting.seen.load(.acquire));
    const plain = try h.start("token-3", Probe.Done);
    h.queue.receive(plain.task());
    h.queue.drain();
    try expectCompleted(try h.recorder.completion(3), "token-3", "\"done\"");
    try testing.expectEqual(1, counting.seen.load(.acquire));
}

/// A link that keeps the data of the one detail `cancelRequested` was asked with, and
/// answers false; its completions and heartbeats go to `recorder`.
const DetailsLink = struct {
    recorder: *Recorder,
    asked_with: ?[]const u8 = null,
    buffer: [64]u8 = undefined,

    fn link(d: *DetailsLink) ActivityRunner.Link {
        return .{ .ptr = d, .vtable = &.{ .complete = complete, .heartbeat = heartbeat, .cancelRequested = cancelRequested } };
    }

    fn complete(ptr: *anyopaque, gpa: Allocator, encoded: []const u8, rejection: ?*?[]u8) ActivityRunner.Link.CompleteError!void {
        const d: *DetailsLink = @ptrCast(@alignCast(ptr));
        return Recorder.complete(d.recorder, gpa, encoded, rejection);
    }

    fn heartbeat(ptr: *anyopaque, gpa: Allocator, encoded: []const u8, failure: ?*?[]u8) error{HeartbeatFailed}!void {
        const d: *DetailsLink = @ptrCast(@alignCast(ptr));
        return Recorder.heartbeat(d.recorder, gpa, encoded, failure);
    }

    fn cancelRequested(ptr: *anyopaque, _: Allocator, _: []const u8, details: []const converter.Payload, _: *const converter.Context) interceptor.ClientError!bool {
        const d: *DetailsLink = @ptrCast(@alignCast(ptr));
        if (details.len == 1 and details[0].data.len <= d.buffer.len) {
            @memcpy(d.buffer[0..details[0].data.len], details[0].data);
            d.asked_with = d.buffer[0..details[0].data.len];
        }
        return false;
    }
};

const Beats = struct {
    /// Heartbeats twice, then waits for its cancel.
    fn beatThenWait(c: *activity.Context) ![]const u8 {
        c.heartbeat("first");
        c.heartbeat("latest");
        Probe.started.set(c.io());
        var never: Io.Event = .unset;
        try never.wait(c.io());
        return "not canceled";
    }
    const BeatThenWait = activity.Def("BeatThenWait", beatThenWait);

    fn beatOnce(c: *activity.Context) ![]const u8 {
        c.heartbeat("tick");
        return "beat";
    }
    const BeatOnce = activity.Def("BeatOnce", beatOnce);
};

test "heartbeats reach the link for an activity, not for a local one, and a paused attempt asks with the latest details" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), Beats.BeatThenWait.activity_name, Beats.BeatThenWait.registered);
    try h.activities.put(h.arena.allocator(), Beats.BeatOnce.activity_name, Beats.BeatOnce.registered);
    var details: DetailsLink = .{ .recorder = &h.recorder };
    var q = h.runner.queue(Harness.task_queue, details.link());

    const local = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "1",
        .activity_type = Beats.BeatOnce.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .is_local = true,
        .attempt = 1,
    } } });
    q.receive(local.task());
    q.drain();
    try expectCompleted(try h.recorder.completion(1), "token-1", "\"beat\"");
    // The core keeps no heartbeat state for local activities.
    try testing.expectEqual(0, h.recorder.heartbeats.items.len);

    const start = try h.start("token-2", Beats.BeatThenWait);
    q.receive(start.task());
    try Probe.started.waitTimeout(testing.io, patience);
    const pause = try h.cancel("token-2", .PAUSED);
    q.receive(pause.task());
    q.drain();
    _ = try expectFailed(try h.recorder.completion(2), "token-2", "ActivityPause", false);
    try testing.expectEqual(2, h.recorder.heartbeats.items.len);
    for (h.recorder.heartbeats.items) |hb| try testing.expectEqualStrings("token-2", hb.task_token);
    try testing.expect(std.mem.find(u8, h.recorder.heartbeats.items[1].details.items[0].data, "latest") != null);
    // Asked with the latest details, so asking doesn't clear them.
    try testing.expect(std.mem.find(u8, details.asked_with.?, "latest") != null);
}

test "a reset attempt flushes throttled heartbeats and asks cancelRequested with the latest details" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), Beats.BeatThenWait.activity_name, Beats.BeatThenWait.registered);
    var details: DetailsLink = .{ .recorder = &h.recorder };
    var q = h.runner.queue(Harness.task_queue, details.link());

    const start = try h.start("token-reset", Beats.BeatThenWait);
    q.receive(start.task());
    try Probe.started.waitTimeout(testing.io, patience);
    const reset_cancel = try h.cancelWithDetails("token-reset", .RESET, .{ .is_reset = true });
    q.receive(reset_cancel.task());
    q.drain();
    _ = try expectFailed(try h.recorder.completion(1), "token-reset", "ActivityReset", false);
    // Guarantee S4: the throttled "latest" heartbeat is flushed before the failure completion.
    try testing.expectEqual(@as(usize, 2), h.recorder.heartbeats.items.len);
    for (h.recorder.heartbeats.items) |hb| try testing.expectEqualStrings("token-reset", hb.task_token);
    try testing.expect(std.mem.find(u8, h.recorder.heartbeats.items[1].details.items[0].data, "latest") != null);
    // cancelRequested repeats the latest details so the probe does not clear them when reset_heartbeat = false.
    try testing.expect(std.mem.find(u8, details.asked_with.?, "latest") != null);
}

const Failing = struct {
    fn boom(_: *activity.Context) ![]const u8 {
        return error.Boom;
    }
    const Boom = activity.Def("Boom", boom);

    fn benign(c: *activity.Context) ![]const u8 {
        return c.fail(.{ .message = "nothing to do", .category = .benign });
    }
    const Benign = activity.Def("Benign", benign);
};

test "an activity's failure carries no stack trace when failure_stack_traces is off, and a benign one is logged at debug" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), Failing.Boom.activity_name, Failing.Boom.registered);
    try h.activities.put(h.arena.allocator(), Failing.Benign.activity_name, Failing.Benign.registered);
    h.runner.options.failure_stack_traces = false;
    const boom = try h.start("token-1", Failing.Boom);
    h.queue.receive(boom.task());
    h.queue.drain();
    const f = try expectFailed(try h.recorder.completion(1), "token-1", "Boom", false);
    try testing.expectEqualStrings("", f.stack_trace);
    try testing.expectEqual(1, h.sink.countAt(.warn, "Activity failed", &.{.{ .key = "ActivityID", .value = "act-1" }}));
    const benign = try h.start("token-2", Failing.Benign);
    h.queue.receive(benign.task());
    h.queue.drain();
    _ = try h.recorder.completion(2);
    try testing.expectEqual(1, h.sink.countAt(.debug, "Activity failed", &.{.{ .key = "Error", .value = "nothing to do" }}));
    try testing.expectEqual(1, h.sink.countAt(.warn, "Activity failed", &.{}));
}

test "an activity type the runner doesn't know fails as ActivityNotRegistered, naming the registered ones" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const start = try h.start("token-1", Unknown);
    h.queue.receive(start.task());
    h.queue.drain();
    const f = try expectFailed(try h.recorder.completion(1), "token-1", "ActivityNotRegistered", false);
    try testing.expect(std.mem.startsWith(u8, f.message, "activity type \"Unknown\" is not registered on this worker; registered: "));
    try testing.expect(std.mem.find(u8, f.message, "WaitCancel") != null);
}

/// A codec that fails one direction and passes the other through.
const FailingCodec = struct {
    fn decodeFails() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = pass, .decode = fail } };
    }

    fn encodeFails() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = fail, .decode = pass } };
    }

    fn pass(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }

    fn fail(_: *anyopaque, _: Allocator, _: Io, _: []const converter.Payload) converter.CodecError![]converter.Payload {
        return error.CodecFailed;
    }
};

test "an attempt whose payloads the codecs can't decode or encode fails as PayloadCodecFailed" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const a = h.arena.allocator();
    const details = try a.alloc(converter.Payload, 1);
    details[0] = .{ .data = "\"progress\"" };
    const decode_codecs = [_]converter.PayloadCodec{FailingCodec.decodeFails()};
    h.runner.options.codecs = &decode_codecs;
    const undecodable = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Probe.Done.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 2,
        .heartbeat_details = .fromOwnedSlice(details),
    } } });
    h.queue.receive(undecodable.task());
    h.queue.drain();
    const decode = try expectFailed(try h.recorder.completion(1), "token-1", "PayloadCodecFailed", false);
    try testing.expectEqualStrings("decoding the input of activity act-1 with the client's codecs failed: CodecFailed", decode.message);
    try testing.expectEqual(0, Probe.calls.load(.acquire));

    const encode_codecs = [_]converter.PayloadCodec{FailingCodec.encodeFails()};
    h.runner.options.codecs = &encode_codecs;
    const unencodable = try h.start("token-2", Probe.Done);
    h.queue.receive(unencodable.task());
    h.queue.drain();
    const encode = try expectFailed(try h.recorder.completion(2), "token-2", "PayloadCodecFailed", false);
    try testing.expectEqualStrings("encoding the result of activity act-1 with the client's codecs failed: CodecFailed", encode.message);
}

test "a Start whose token is too long to fail without memory is logged, released, and not completed" {
    var gpa: Switchable = .{};
    var h: Harness = undefined;
    try h.init(gpa.allocator(), testing.io);
    defer h.deinit();
    const token = try h.arena.allocator().alloc(u8, ActivityRunner.failed_activity_completion_len);
    @memset(token, 't');
    const start = try h.start(token, Probe.Done);
    gpa.refusing.store(true, .release);
    h.queue.receive(start.task());
    gpa.refusing.store(false, .release);
    h.queue.drain();
    try testing.expectEqual(0, h.recorder.count());
    try testing.expectEqual(1, h.sink.countAt(.err, "Out of memory receiving an activity task; failing it as retryable so the server retries it", &.{}));
    var len_buf: [16]u8 = undefined;
    const len_text = try std.mem.print(&len_buf, "{d}", .{token.len});
    try testing.expectEqual(1, h.sink.countAt(.err, "Activity task token is too long to fail without memory; its slot stays held until the worker stops", &.{.{ .key = "TaskTokenLength", .value = len_text }}));
    try testing.expectEqual(1, start.releases());
}

const Stress = struct {
    /// Returns after a few milliseconds unless canceled first.
    fn brief(c: *activity.Context) ![]const u8 {
        var never: Io.Event = .unset;
        never.waitTimeout(c.io(), .{ .duration = .{ .raw = .fromMilliseconds(2), .clock = .awake } }) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.Timeout => {},
        };
        return if (c.isWorkerStopping()) "stopping" else "done";
    }
    const Brief = activity.Def("Brief", brief);

    fn feed(q: *ActivityRunner.Queue, tasks: []const *Polled) void {
        for (tasks) |p| q.receive(p.task());
        q.drain();
    }

    fn stop(r: *ActivityRunner, times: usize) void {
        for (0..times) |_| r.notifyStop();
    }
};

test "attempts on three queues at once, with cancels and notifyStop from another thread, each complete once" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), Stress.Brief.activity_name, Stress.Brief.registered);
    const queue_count = 3;
    const per_queue = 100;
    var recorders: [queue_count]Recorder = @splat(.{});
    defer for (&recorders) |*r| r.deinit();
    var queues: [queue_count]ActivityRunner.Queue = undefined;
    for (&queues, &recorders) |*q, *r| q.* = h.runner.queue(Harness.task_queue, r.link());
    var tasks: [queue_count]std.ArrayList(*Polled) = @splat(.empty);
    defer for (&tasks) |*t| t.deinit(testing.allocator);
    const a = h.arena.allocator();
    const reasons = [_]task_pb.ActivityCancelReason{ .CANCELLED, .TIMED_OUT, .WORKER_SHUTDOWN, .NOT_FOUND, .PAUSED, .RESET };
    for (0..queue_count) |qi| for (0..per_queue) |i| {
        const token = try a.print("q{d}-t{d}", .{ qi, i });
        try tasks[qi].append(testing.allocator, try h.start(token, Stress.Brief));
        if (i % 2 == 0) try tasks[qi].append(testing.allocator, try h.cancel(token, reasons[i % reasons.len]));
        if (i % 7 == 0) try tasks[qi].append(testing.allocator, try h.cancel(token, .CANCELLED));
        if (i % 11 == 0) try tasks[qi].append(testing.allocator, try h.cancel("not-running", .CANCELLED));
    };
    var threads: [queue_count + 1]std.Thread = undefined;
    for (0..queue_count) |qi| threads[qi] = try std.Thread.spawn(.{}, Stress.feed, .{ &queues[qi], tasks[qi].items });
    threads[queue_count] = try std.Thread.spawn(.{}, Stress.stop, .{ &h.runner, 200 });
    for (threads) |t| t.join();
    for (0..queue_count) |qi| {
        try testing.expectEqual(per_queue, recorders[qi].count());
        for (tasks[qi].items) |p| try testing.expectEqual(1, p.releases());
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        defer seen.deinit(testing.allocator);
        for (recorders[qi].completions.items) |c| try testing.expect(!(try seen.getOrPut(testing.allocator, c.task_token)).found_existing);
    }
}

/// The allocator `RunsOutAfterReturning` refuses from once it has made its result.
var refuse_after_result: ?*Switchable = null;

const RunsOutAfterReturning = struct {
    /// Makes a result too large for the arena's current chunk, then has the runner's
    /// allocator refuse everything, so only reporting the result runs out of memory.
    fn run(c: *activity.Context) ![]const u8 {
        const result = try c.allocator().alloc(u8, 64 * 1024);
        @memset(result, 'x');
        refuse_after_result.?.refusing.store(true, .release);
        return result;
    }
    const Def = activity.Def("RunsOutAfterReturning", run);
};

test "an attempt that runs out of memory reporting its result is failed retryably, naming the activity" {
    var gpa: Switchable = .{};
    var h: Harness = undefined;
    try h.init(gpa.allocator(), testing.io);
    defer h.deinit();
    refuse_after_result = &gpa;
    defer refuse_after_result = null;
    try h.activities.put(h.arena.allocator(), RunsOutAfterReturning.Def.activity_name, RunsOutAfterReturning.Def.registered);
    const start = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = RunsOutAfterReturning.Def.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 1,
    } } });
    h.queue.receive(start.task());
    h.queue.drain();
    gpa.refusing.store(false, .release);
    const f = try expectFailed(try h.recorder.completion(1), "token-1", "OutOfMemory", false);
    try testing.expectEqualStrings("the worker ran out of memory reporting activity act-1", f.message);
    try testing.expectEqual(1, h.sink.countAt(.err, "Out of memory reporting an activity; failing it as retryable so the server retries it", &.{.{ .key = "ActivityID", .value = "act-1" }}));
    try testing.expectEqual(1, start.releases());
}

/// A pass-through codec that records whether it decoded each payload with a Nexus context.
const NexusSeeingCodec = struct {
    var progress_had_nexus: ?bool = null;

    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = pass, .decode = pass, .decodeWithContext = decode } };
    }

    fn pass(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }

    fn decode(_: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        for (payloads) |p| if (std.mem.eql(u8, p.data, "\"progress\"")) {
            progress_had_nexus = context.nexus != null;
        };
        return arena.dupe(converter.Payload, payloads);
    }
};

test "an activity a Nexus handler started decodes its earlier heartbeat details with the caller's Nexus context" {
    NexusSeeingCodec.progress_had_nexus = null;
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const codecs = [_]converter.PayloadCodec{NexusSeeingCodec.codec()};
    h.runner.options.codecs = &codecs;
    const a = h.arena.allocator();
    const details = try a.alloc(converter.Payload, 1);
    details[0] = .{ .data = "\"progress\"" };
    const start = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Probe.Done.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 2,
        .heartbeat_details = .fromOwnedSlice(details),
        .propagated_nexus_serialization_context = .{ .endpoint = "endpoint", .service = "service", .operation = "operation" },
    } } });
    h.queue.receive(start.task());
    h.queue.drain();
    try expectCompleted(try h.recorder.completion(1), "token-1", "\"done\"");
    try testing.expectEqual(true, NexusSeeingCodec.progress_had_nexus.?);
}

/// Stands in for SDK code on an attempt's task that waits where a cancel could interrupt it
/// and drops the error, as std's stack capture does in Debug while another thread holds its
/// debug info lock. Armed for one thread, `wait` there takes a pending cancel unless cancels
/// are blocked. Its allocator and its codec's `encode` wait before they pass through.
const SdkWait = struct {
    /// The thread `wait` waits on; 0 for none.
    var armed: std.atomic.Value(std.Thread.Id) = .init(0);
    /// How many times `wait` ran on the armed thread.
    var waits: std.atomic.Value(u32) = .init(0);

    fn reset() void {
        armed.store(0, .release);
        waits.store(0, .release);
    }

    fn arm() void {
        armed.store(std.Thread.getCurrentId(), .release);
    }

    fn disarm() void {
        armed.store(0, .release);
    }

    fn onArmedThread() bool {
        return armed.load(.acquire) == std.Thread.getCurrentId();
    }

    fn wait() void {
        if (!onArmedThread()) return;
        _ = waits.fetchAdd(1, .acq_rel);
        testing.io.checkCancel() catch {
            // probe intentionally consumes any pending cancel
        };
    }

    fn allocator() Allocator {
        return .{ .ptr = undefined, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(_: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        wait();
        return testing.allocator.rawAlloc(len, alignment, ra);
    }

    fn resize(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        wait();
        return testing.allocator.rawResize(memory, alignment, new_len, ra);
    }

    fn remap(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        wait();
        return testing.allocator.rawRemap(memory, alignment, new_len, ra);
    }

    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        testing.allocator.rawFree(memory, alignment, ra);
    }

    /// On the armed thread, `encode` tells the test it has started, and waits only once the
    /// test's cancel is pending there.
    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = encode, .decode = pass } };
    }

    fn encode(_: *anyopaque, arena: Allocator, io: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        if (onArmedThread()) {
            Probe.started.set(io);
            waitForPendingCancel(io) catch {
                // timeout falls through to test assertions
            };
            wait();
        }
        return arena.dupe(converter.Payload, payloads);
    }

    fn pass(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }
};

/// Whether a cancel is pending on the calling task; it stays pending.
fn cancelPending(io: Io) bool {
    const prev = io.swapCancelProtection(.unblocked);
    defer _ = io.swapCancelProtection(prev);
    io.checkCancel() catch {
        io.recancel();
        return true;
    };
    return false;
}

/// Waits until a cancel is pending on the calling task, and leaves it pending, so what
/// `SdkWait` waits with is the attempt's one cancel.
fn waitForPendingCancel(io: Io) error{Timeout}!void {
    const prev = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prev);
    const deadline = Io.Clock.Timestamp.fromNow(io, patience.duration);
    while (!cancelPending(io)) {
        if (deadline.durationFromNow(io).raw.nanoseconds <= 0) return error.Timeout;
        io.sleep(.fromMilliseconds(1), .awake) catch {
            // loop re-checks cancelPending and deadline
        };
    }
}

/// Activities whose attempt reaches `SdkWait` with a cancel pending, then waits for the
/// cancel.
const SdkWaiters = struct {
    /// Returns error.Canceled once its cancel arrives, or "not canceled" after 30 s.
    fn awaitCancel(c: *activity.Context) ![]const u8 {
        SdkWait.disarm();
        var never: Io.Event = .unset;
        never.waitTimeout(c.io(), patience) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.Timeout => {},
        };
        return "not canceled";
    }

    fn heartbeatThroughCodec(c: *activity.Context) ![]const u8 {
        SdkWait.arm();
        c.heartbeat(@as(u32, 1));
        return awaitCancel(c);
    }
    const HeartbeatThroughCodec = activity.Def("HeartbeatThroughCodec", heartbeatThroughCodec);

    fn heartbeatAllocating(c: *activity.Context) ![]const u8 {
        SdkWait.arm();
        Probe.started.set(c.io());
        try waitForPendingCancel(c.io());
        c.heartbeat(@as(u32, 1));
        return awaitCancel(c);
    }
    const HeartbeatAllocating = activity.Def("HeartbeatAllocating", heartbeatAllocating);

    fn allocateFromContext(c: *activity.Context) ![]const u8 {
        SdkWait.arm();
        Probe.started.set(c.io());
        try waitForPendingCancel(c.io());
        const block = try c.allocator().alloc(u8, 1 << 20);
        @memset(block, 0);
        return awaitCancel(c);
    }
    const AllocateFromContext = activity.Def("AllocateFromContext", allocateFromContext);

    /// Its input is large enough that decoding it grows the attempt's arena.
    fn bigInput(c: *activity.Context, input: []const u64) ![]const u8 {
        if (input.len != big_input_len) return error.TestUnexpectedInput;
        return awaitCancel(c);
    }
    const BigInput = activity.Def("BigInput", bigInput);
    const big_input_len = 100_000;

    /// Holds `BigInput`'s attempt in its interceptor, before the SDK decodes its arguments,
    /// until the cancel is pending.
    const HoldBigInput = struct {
        pub fn interceptActivity(_: *HoldBigInput, ctx: *activity.Context) error{OutOfMemory}!interceptor.Activity {
            if (!std.mem.eql(u8, ctx.info().activity_type, BigInput.activity_name)) return .{};
            SdkWait.arm();
            Probe.started.set(ctx.io());
            waitForPendingCancel(ctx.io()) catch {
                // timeout falls through to test assertions
            };
            return .{};
        }
    };

    /// Runs `Def`'s attempt on a runner whose allocator and codec are `SdkWait`'s, sends it
    /// the worker's stop cancel once it has started, and expects it to end canceled after
    /// `SdkWait` waited with the cancel pending.
    fn expectCancelReachesActivity(comptime Def: type, interceptors: []const interceptor.Worker, input: []const converter.Payload) !void {
        SdkWait.reset();
        defer SdkWait.reset();
        var h: Harness = undefined;
        try h.init(SdkWait.allocator(), testing.io);
        defer h.deinit();
        try h.activities.put(h.arena.allocator(), Def.activity_name, Def.registered);
        const codecs = [_]converter.PayloadCodec{SdkWait.codec()};
        h.runner.options.codecs = &codecs;
        h.runner.options.interceptors = interceptors;
        const start = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
            .activity_id = "act-1",
            .activity_type = Def.activity_name,
            .workflow_type = "Workflow",
            .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
            .attempt = 1,
            .input = .fromOwnedSlice(try h.arena.allocator().dupe(converter.Payload, input)),
        } } });
        h.queue.receive(start.task());
        try Probe.started.waitTimeout(testing.io, patience);
        const cancel = try h.cancel("token-1", .WORKER_SHUTDOWN);
        h.queue.receive(cancel.task());
        h.queue.drain();
        try expectCanceled(try h.recorder.completion(1), "token-1", "activity canceled: worker_shutdown");
        try testing.expect(SdkWait.waits.load(.acquire) > 0);
        try testing.expectEqual(1, start.releases());
    }
};

// Replaces the server test "a cancel that arrives while a heartbeat's codec waits still
// reaches the activity".
test "a cancel pending while a heartbeat's codec waits on the attempt's task still reaches the activity" {
    try SdkWaiters.expectCancelReachesActivity(SdkWaiters.HeartbeatThroughCodec, &.{}, &.{});
}

// Replaces the server test "a cancel pending while a heartbeat waits for std's debug info
// lock still reaches the activity": `SdkWait`'s allocator waits as std's stack capture does
// for that lock, in every build mode.
test "a cancel pending while a heartbeat allocates on the attempt's task still reaches the activity" {
    try SdkWaiters.expectCancelReachesActivity(SdkWaiters.HeartbeatAllocating, &.{}, &.{});
}

// Replaces the server test "a cancel pending while the SDK decodes an activity's arguments
// and std's debug info lock is held still reaches the activity".
test "a cancel pending while the SDK decodes an attempt's arguments still reaches the activity" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const input = try arena.allocator().alloc(u64, SdkWaiters.big_input_len);
    @memset(input, 0);
    const payload = try converter.toPayload(arena.allocator(), @as([]const u64, input));
    var hold: SdkWaiters.HoldBigInput = .{};
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(SdkWaiters.HoldBigInput, &hold)};
    try SdkWaiters.expectCancelReachesActivity(SdkWaiters.BigInput, &interceptors, &.{payload});
}

// Replaces the server test "a cancel pending while an activity allocates from its context
// and std's debug info lock is held still reaches the activity".
test "a cancel pending while an activity allocates from its context still reaches the activity" {
    try SdkWaiters.expectCancelReachesActivity(SdkWaiters.AllocateFromContext, &.{}, &.{});
}

/// Records the context the codecs encode a no-thread failure's attributes with.
const NoThreadContextCodec = struct {
    mutex: Io.Mutex = .init,
    buffer: [256]u8 = undefined,
    recorded: ?[]const u8 = null,

    fn codec(r: *NoThreadContextCodec) converter.PayloadCodec {
        return .{ .ptr = r, .vtable = &.{ .encode = pass, .decode = pass, .encodeWithContext = encode } };
    }

    fn pass(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }

    fn encode(ptr: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const r: *NoThreadContextCodec = @ptrCast(@alignCast(ptr));
        for (payloads) |p| if (std.mem.find(u8, p.data, "no thread") != null) {
            r.mutex.lockUncancelable(testing.io);
            defer r.mutex.unlock(testing.io);
            if (r.recorded == null) r.recorded = std.mem.print(&r.buffer, "{s}/{s}/{s}/{s}", .{ context.namespace, context.workflow_id, context.activity_type, context.activity_id }) catch "too long";
        };
        return arena.dupe(converter.Payload, payloads);
    }
};

// Replaces the server test "the codecs encode an activity's no-thread failure in the
// activity's context".
test "the codecs encode an attempt's no-thread failure in the activity's context, from receive and from its supervisor" {
    var h: Harness = undefined;
    try h.init(testing.allocator, RefusingConcurrency.io(testing.io));
    defer h.deinit();
    defer {
        RefusingConcurrency.refuse_group.store(false, .release);
        RefusingConcurrency.refuse_concurrent.store(false, .release);
    }
    var recording: NoThreadContextCodec = .{};
    const codecs = [_]converter.PayloadCodec{recording.codec()};
    h.runner.options.codecs = &codecs;
    h.runner.options.encode_failure_attributes = true;
    const flags = [_]*std.atomic.Value(bool){ &RefusingConcurrency.refuse_group, &RefusingConcurrency.refuse_concurrent };
    const tokens = [_][]const u8{ "token-1", "token-2" };
    for (flags, tokens, 1..) |flag, token, n| {
        recording.recorded = null;
        flag.store(true, .release);
        const start = try h.start(token, Probe.Done);
        h.queue.receive(start.task());
        h.queue.drain();
        flag.store(false, .release);
        const c = try h.recorder.completion(n);
        try testing.expectEqualStrings(token, c.task_token);
        try testing.expect(c.result.?.status.? == .failed);
        try testing.expectEqualStrings("default/wf-1/Done/act-1", recording.recorded orelse return error.TestNoThreadFailureNotEncoded);
    }
    try testing.expectEqual(0, Probe.calls.load(.acquire));
}

/// Waits for the worker to stop; says whether it was already stopping when it started.
const StopWaiters = struct {
    fn waitStop(c: *activity.Context) ![]const u8 {
        const before = c.isWorkerStopping();
        Probe.started.set(c.io());
        try c.waitForWorkerStop();
        return if (before) "stopping before it waited" else "stopped";
    }
    const Local = activity.Def("LocalWaitStop", waitStop);
    const InSession = activity.Def("SessionWaitStop", waitStop);

    /// A session host's lookup that knows only `InSession`.
    fn registered(_: *anyopaque, activity_type: []const u8) ?activity.Registered {
        if (!std.mem.eql(u8, activity_type, InSession.activity_name)) return null;
        return InSession.registered;
    }
};

// Replaces the server tests "a local activity waiting in waitForWorkerStop returns when the
// worker stops" and "an activity in a session waiting in waitForWorkerStop returns when the
// worker stops".
test "notifyStop reaches a local attempt and a session attempt waiting in waitForWorkerStop, which complete" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), StopWaiters.Local.activity_name, StopWaiters.Local.registered);
    var host: u8 = 0;
    h.runner.options.sessions = .{ .ptr = &host, .registered = StopWaiters.registered };
    var session_recorder: Recorder = .{};
    defer session_recorder.deinit();
    var session_queue = h.runner.queue("session-queue", session_recorder.link());
    defer session_queue.drain();
    // Ends an attempt the stop didn't reach, so the drains return; ignored once it ended.
    defer {
        if (h.cancel("local", .CANCELLED)) |p| h.queue.receive(p.task()) else |_| {}
        if (h.cancel("session", .CANCELLED)) |p| session_queue.receive(p.task()) else |_| {}
    }

    const local = try h.polled(.{ .task_token = "local", .variant = .{ .start = .{
        .activity_id = "1",
        .activity_type = StopWaiters.Local.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .is_local = true,
        .attempt = 1,
    } } });
    h.queue.receive(local.task());
    try Probe.started.waitTimeout(testing.io, patience);
    Probe.started = .unset;
    const session = try h.start("session", StopWaiters.InSession);
    session_queue.receive(session.task());
    try Probe.started.waitTimeout(testing.io, patience);

    h.runner.notifyStop();
    try expectCompleted(try h.recorder.completion(1), "local", "\"stopped\"");
    try expectCompleted(try session_recorder.completion(1), "session", "\"stopped\"");
}

const Refuse = struct {
    fn refuse(c: *activity.Context) !void {
        c.logger().info("Refusing", .{});
        return c.fail(.{ .message = "not today", .non_retryable = true });
    }
    const Def = activity.Def("Refuse", refuse);
};

// Replaces the server test "a standalone activity's logs carry its activity fields and no
// empty workflow fields".
test "a standalone attempt's logs carry its activity fields and no empty workflow fields" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), Refuse.Def.activity_name, Refuse.Def.registered);
    // A standalone activity's Start names no workflow.
    const start = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "standalone-act",
        .activity_type = Refuse.Def.activity_name,
        .attempt = 1,
    } } });
    h.queue.receive(start.task());
    h.queue.drain();
    const c = try h.recorder.completion(1);
    try testing.expect(c.result.?.status.? == .failed);
    const fields = [_]log_mod.Field{
        .{ .key = "ActivityID", .value = "standalone-act" },
        .{ .key = "ActivityType", .value = "Refuse" },
        .{ .key = "Attempt", .value = "1" },
    };
    try testing.expectEqual(1, h.sink.count("Activity failed", &fields));
    try testing.expectEqual(1, h.sink.count("Refusing", &fields));
    h.sink.mutex.lockUncancelable(testing.io);
    defer h.sink.mutex.unlock(testing.io);
    var checked: usize = 0;
    for (h.sink.records.items) |rec| {
        if (!std.mem.eql(u8, rec.message, "Activity failed") and !std.mem.eql(u8, rec.message, "Refusing")) continue;
        checked += 1;
        for (rec.fields) |f| for ([_][]const u8{ "WorkflowType", "WorkflowID", "RunID" }) |absent| {
            if (std.mem.eql(u8, f.key, absent)) {
                std.log.err("record \"{s}\" has the field {s}=\"{s}\"", .{ rec.message, f.key, f.value });
                return error.TestUnexpectedResult;
            }
        };
    }
    try testing.expectEqual(2, checked);
}

test "an attempt whose payloads external storage can't retrieve or store fails with EXTERNAL_STORAGE_FAILURE and ExternalStorageError" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const a = h.arena.allocator();
    var memory: @import("../testing.zig").MemoryStorageDriver = .init(testing.allocator, .{});
    defer memory.deinit();
    const drivers = [_]converter.StorageDriver{memory.driver()};
    h.runner.options.external_storage = .{ .drivers = &drivers, .payload_size_threshold = 0 };

    // The previous attempt's heartbeat details are a reference the driver can't retrieve.
    const details = try a.alloc(converter.Payload, 1);
    details[0] = try (converter.StorageReference{ .driver_name = "memory", .claim = .{ .data = &.{.{ .key = "key", .value = "0" }} } }).encode(a);
    memory.setFailing(testing.io, .{ .retrieve = true });
    const unretrievable = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Probe.Done.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 2,
        .heartbeat_details = .fromOwnedSlice(details),
    } } });
    h.queue.receive(unretrievable.task());
    h.queue.drain();
    const c1 = try h.recorder.completion(1);
    try testing.expectEqual(.ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, c1.result.?.status.?.failed.cause);
    const retrieve = try expectFailed(c1, "token-1", "ExternalStorageError", false);
    try testing.expectEqualStrings("retrieving the input of activity act-1 from external storage failed: StorageFailed", retrieve.message);
    try testing.expectEqual(0, Probe.calls.load(.acquire));

    // Activity input retrieval failure.
    const input_refs = try a.alloc(converter.Payload, 1);
    input_refs[0] = details[0];
    const bad_input = try h.polled(.{ .task_token = "token-1b", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Probe.Done.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 1,
        .input = .fromOwnedSlice(input_refs),
    } } });
    h.queue.receive(bad_input.task());
    h.queue.drain();
    const c1b = try h.recorder.completion(2);
    try testing.expectEqual(.ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, c1b.result.?.status.?.failed.cause);
    _ = try expectFailed(c1b, "token-1b", "ExternalStorageError", false);

    // Activity header retrieval failure.
    var bad_headers: std.ArrayList(task_pb.Start.HeaderFieldsEntry) = .empty;
    try bad_headers.append(a, .{ .key = "trace", .value = details[0] });
    const bad_header = try h.polled(.{ .task_token = "token-1c", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Probe.Done.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 1,
        .header_fields = bad_headers,
    } } });
    h.queue.receive(bad_header.task());
    h.queue.drain();
    const c1c = try h.recorder.completion(3);
    try testing.expectEqual(.ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, c1c.result.?.status.?.failed.cause);
    _ = try expectFailed(c1c, "token-1c", "ExternalStorageError", false);

    // Result storage failure.
    memory.setFailing(testing.io, .{ .store = true });
    const unstorable = try h.start("token-2", Probe.Done);
    h.queue.receive(unstorable.task());
    h.queue.drain();
    const c2 = try h.recorder.completion(4);
    try testing.expectEqual(.ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, c2.result.?.status.?.failed.cause);
    const store = try expectFailed(c2, "token-2", "ExternalStorageError", false);
    try testing.expectEqualStrings("storing the result of activity act-1 in external storage failed: StorageFailed", store.message);

    // Failure-details storage failure (activity fails with details that cannot be stored).
    const DetailFail = struct {
        fn run(ctx: *activity.Context) !void {
            const d = try converter.toPayload(ctx.allocator(), @as([]const u8, "detail-body"));
            return ctx.fail(.{ .message = "boom", .type = "AppErr", .details = &.{d} });
        }
        const Def = activity.Def("DetailFail", run);
    };
    try h.activities.put(a, DetailFail.Def.activity_name, DetailFail.Def.registered);
    const unstorable_fail = try h.start("token-2b", DetailFail.Def);
    h.queue.receive(unstorable_fail.task());
    h.queue.drain();
    const c2b = try h.recorder.completion(5);
    try testing.expectEqual(.ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, c2b.result.?.status.?.failed.cause);
    _ = try expectFailed(c2b, "token-2b", "ExternalStorageError", false);

    // Ordinary application error (no payloads to store) must NOT set EXTERNAL_STORAGE_FAILURE.
    const PlainFail = struct {
        fn run(_: *activity.Context) !void {
            return error.Boom;
        }
        const Def = activity.Def("PlainFail", run);
    };
    try h.activities.put(a, PlainFail.Def.activity_name, PlainFail.Def.registered);
    const plain_fail = try h.start("token-2c", PlainFail.Def);
    h.queue.receive(plain_fail.task());
    h.queue.drain();
    const c2c = try h.recorder.completion(6);
    try testing.expectEqual(.ACTIVITY_TASK_FAILED_CAUSE_UNSPECIFIED, c2c.result.?.status.?.failed.cause);
    _ = try expectFailed(c2c, "token-2c", "Boom", false);

    // Non-storage codec failure must NOT set EXTERNAL_STORAGE_FAILURE or ExternalStorageError.
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    h.runner.options.codecs = &codecs;
    memory.setFailing(testing.io, .{});
    const corrupt = try a.alloc(converter.Payload, 1);
    corrupt[0] = try converter.payloadWithEncoding(a, converter.ZlibCodec.encoding, "not-zlib");
    const bad_codec = try h.polled(.{ .task_token = "token-2d", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Probe.Done.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 1,
        .input = .fromOwnedSlice(corrupt),
    } } });
    h.queue.receive(bad_codec.task());
    h.queue.drain();
    const c2d = try h.recorder.completion(7);
    try testing.expectEqual(.ACTIVITY_TASK_FAILED_CAUSE_UNSPECIFIED, c2d.result.?.status.?.failed.cause);
    _ = try expectFailed(c2d, "token-2d", "PayloadCodecFailed", false);
    h.runner.options.codecs = &.{};

    // With the driver working, the result goes out as a reference.
    memory.setFailing(testing.io, .{});
    const stored = try h.start("token-3", Probe.Done);
    h.queue.receive(stored.task());
    h.queue.drain();
    const completion = try h.recorder.completion(8);
    const result = completion.result.?.status.?.completed.result.?;
    try testing.expect(converter.isStorageReference(result));
    try testing.expectEqual(@as(usize, 1), memory.count(testing.io));
}

test "an activity decodes codec-encoded storage references in input, header, and heartbeat details and passes namespace to store without workflow identity" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    const a = h.arena.allocator();

    // Driver that records the converter.Context passed to store (copied, since context is
    // borrowed for the store call).
    const RecordingDriver = struct {
        inner: @import("../testing.zig").MemoryStorageDriver,
        ns_buf: [64]u8 = undefined,
        ns_len: usize = 0,
        wf_buf: [64]u8 = undefined,
        wf_len: usize = 0,
        act_buf: [64]u8 = undefined,
        act_len: usize = 0,
        stored: bool = false,

        fn driver(d: *@This()) converter.StorageDriver {
            return .{ .name = "memory", .driver_type = "memory", .ptr = d, .vtable = &.{ .store = store, .retrieve = retrieve } };
        }
        fn store(ptr: *anyopaque, arena_: Allocator, io_: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.StorageError![]converter.StorageClaim {
            const d: *@This() = @ptrCast(@alignCast(ptr));
            d.ns_len = @min(context.namespace.len, d.ns_buf.len);
            @memcpy(d.ns_buf[0..d.ns_len], context.namespace[0..d.ns_len]);
            d.wf_len = @min(context.workflow_id.len, d.wf_buf.len);
            @memcpy(d.wf_buf[0..d.wf_len], context.workflow_id[0..d.wf_len]);
            d.act_len = @min(context.activity_id.len, d.act_buf.len);
            @memcpy(d.act_buf[0..d.act_len], context.activity_id[0..d.act_len]);
            d.stored = true;
            return d.inner.driver().store(arena_, io_, context, payloads);
        }
        fn retrieve(ptr: *anyopaque, arena_: Allocator, io_: Io, claims: []const converter.StorageClaim) converter.StorageError![]converter.Payload {
            const d: *@This() = @ptrCast(@alignCast(ptr));
            return d.inner.driver().retrieve(arena_, io_, claims);
        }
    };

    var rec: RecordingDriver = .{ .inner = .init(testing.allocator, .{}) };
    defer rec.inner.deinit();
    const drivers = [_]converter.StorageDriver{rec.driver()};
    const storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 0 };
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    h.runner.options.namespace = "standalone-ns";
    h.runner.options.codecs = &codecs;
    h.runner.options.external_storage = storage;

    const Inspect = struct {
        fn run(ctx: *activity.Context, arg: []const u8) ![]const u8 {
            const hdr = (try ctx.headers().value([]const u8, ctx.allocator(), "trace")) orelse "missing";
            const hb = try ctx.heartbeatDetails([]const u8);
            return ctx.allocator().print("{s}|{s}|{s}", .{ arg, hdr, hb });
        }
        const Def = activity.Def("InspectCodecRefs", run);
    };
    try h.activities.put(a, Inspect.Def.activity_name, Inspect.Def.registered);

    const makeRef = struct {
        fn build(cs: []const converter.PayloadCodec, s: *const converter.ExternalStorage, arena_: Allocator, text: []const u8) !converter.Payload {
            const plain = (try converter.encodeStoredPayloads(cs, s, arena_, testing.io, &.{}, &.{try converter.toPayload(arena_, text)}))[0];
            return @import("../converter/storage.zig").testCodecEncodedRef(cs, arena_, testing.io, &.{}, plain, true);
        }
    }.build;

    const input_slice = try a.alloc(converter.Payload, 1);
    input_slice[0] = try makeRef(&codecs, &storage, a, "arg-v");
    const hb_slice = try a.alloc(converter.Payload, 1);
    hb_slice[0] = try makeRef(&codecs, &storage, a, "hb-v");
    var headers: std.ArrayList(task_pb.Start.HeaderFieldsEntry) = .empty;
    try headers.append(a, .{ .key = "trace", .value = try makeRef(&codecs, &storage, a, "hdr-v") });

    // Standalone activity: no workflow_execution and empty workflow_type.
    const polled = try h.polled(.{ .task_token = "token-standalone", .variant = .{ .start = .{
        .activity_id = "standalone-act",
        .activity_type = Inspect.Def.activity_name,
        .attempt = 2,
        .input = .fromOwnedSlice(input_slice),
        .header_fields = headers,
        .heartbeat_details = .fromOwnedSlice(hb_slice),
    } } });
    h.queue.receive(polled.task());
    h.queue.drain();

    const completion = try h.recorder.completion(1);
    const result_ref = completion.result.?.status.?.completed.result.?;
    try testing.expect(converter.isStorageReference(result_ref));
    const decoded = try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, &.{result_ref});
    try testing.expectEqualStrings("arg-v|hdr-v|hb-v", try converter.fromPayload([]const u8, a, decoded[0]));
    // StorageDriver.store received the worker namespace even without workflow identity.
    try testing.expect(rec.stored);
    try testing.expectEqualStrings("standalone-ns", rec.ns_buf[0..rec.ns_len]);
    try testing.expectEqualStrings("", rec.wf_buf[0..rec.wf_len]);
    try testing.expectEqualStrings("standalone-act", rec.act_buf[0..rec.act_len]);
}

/// Activities that heartbeat `beat_count` times in a row, each time with details
/// "beat-<i>", then end as their name says.
const Bursts = struct {
    const beat_count = 50;
    const last_beat = std.fmt.comptimePrint("beat-{d}", .{beat_count - 1});

    fn burst(c: *activity.Context) void {
        var buf: [16]u8 = undefined;
        for (0..beat_count) |i| c.heartbeat(std.mem.print(&buf, "beat-{d}", .{i}) catch unreachable);
    }

    fn thenFail(c: *activity.Context) ![]const u8 {
        burst(c);
        return error.Boom;
    }
    const ThenFail = activity.Def("BurstThenFail", thenFail);

    fn thenWait(c: *activity.Context) ![]const u8 {
        burst(c);
        Probe.started.set(c.io());
        var never: Io.Event = .unset;
        try never.wait(c.io());
        return "not canceled";
    }
    const ThenWait = activity.Def("BurstThenWait", thenWait);

    fn thenComplete(c: *activity.Context) ![]const u8 {
        burst(c);
        return "done";
    }
    const ThenComplete = activity.Def("BurstThenComplete", thenComplete);

    /// Heartbeats twice, then waits for its cancel.
    fn twiceThenWait(c: *activity.Context) ![]const u8 {
        c.heartbeat("one");
        c.heartbeat("two");
        Probe.started.set(c.io());
        var never: Io.Event = .unset;
        try never.wait(c.io());
        return "not canceled";
    }
    const TwiceThenWait = activity.Def("TwiceThenWait", twiceThenWait);

    fn register(h: *Harness) !void {
        inline for (.{ ThenFail, ThenWait, ThenComplete, TwiceThenWait }) |Def|
            try h.activities.put(h.arena.allocator(), Def.activity_name, Def.registered);
    }

    /// Expects heartbeat `hb`'s one detail, resolved through `storage` if it is a reference,
    /// to hold `want`.
    fn expectDetail(storage: ?*const converter.ExternalStorage, hb: proto.coresdk.self.ActivityHeartbeat, want: []const u8) !void {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        try testing.expectEqual(1, hb.details.items.len);
        const details = if (storage) |s| try converter.retrievePayloads(s, arena.allocator(), testing.io, hb.details.items) else hb.details.items;
        try testing.expect(std.mem.find(u8, details[0].data, want) != null);
    }
};

/// On a failed check, cancels the attempt `token` waiting for it, so the harness's drain
/// returns.
fn cancelOnFailure(h: *Harness, token: []const u8) void {
    // zlinter-disable-next-line no_panic - errdefer cleanup cannot return an error
    const cancel = h.cancel(token, .CANCELLED) catch @panic("out of memory");
    h.queue.receive(cancel.task());
}

/// A runner whose external storage stores every payload in `memory`.
const StoringHarness = struct {
    h: Harness,
    memory: @import("../testing.zig").MemoryStorageDriver,
    drivers: [1]converter.StorageDriver,

    fn init(s: *StoringHarness) !void {
        try s.h.init(testing.allocator, testing.io);
        try Bursts.register(&s.h);
        s.memory = .init(testing.allocator, .{});
        s.drivers = .{s.memory.driver()};
        s.h.runner.options.external_storage = .{ .drivers = &s.drivers, .payload_size_threshold = 0 };
    }

    fn deinit(s: *StoringHarness) void {
        s.h.deinit();
        s.memory.deinit();
    }

    fn storage(s: *const StoringHarness) *const converter.ExternalStorage {
        return &s.h.runner.options.external_storage.?;
    }
};

test "an activity heartbeating large details many times in one window stores the first and, before its failure, the latest" {
    var s: StoringHarness = undefined;
    try s.init();
    defer s.deinit();
    const start = try s.h.start("token-1", Bursts.ThenFail);
    s.h.queue.receive(start.task());
    s.h.queue.drain();
    _ = try expectFailed(try s.h.recorder.completion(1), "token-1", "Boom", false);
    // The first heartbeat opens the 30 s window; the latest is sent before the failure.
    try testing.expectEqual(2, s.memory.calls(testing.io).store);
    try testing.expectEqual(2, s.h.recorder.heartbeats.items.len);
    try Bursts.expectDetail(s.storage(), s.h.recorder.heartbeats.items[0], "beat-0");
    try Bursts.expectDetail(s.storage(), s.h.recorder.heartbeats.items[1], Bursts.last_beat);
    try testing.expectEqual(2, s.h.recorder.heartbeats_before.items[0]);
}

test "an activity heartbeating many times in one window and then canceled hands its latest details over before the cancel" {
    var s: StoringHarness = undefined;
    try s.init();
    defer s.deinit();
    const start = try s.h.start("token-1", Bursts.ThenWait);
    s.h.queue.receive(start.task());
    errdefer cancelOnFailure(&s.h, "token-1");
    try Probe.started.waitTimeout(testing.io, patience);
    const cancel = try s.h.cancel("token-1", .CANCELLED);
    s.h.queue.receive(cancel.task());
    s.h.queue.drain();
    try expectCanceled(try s.h.recorder.completion(1), "token-1", "activity canceled: canceled");
    try testing.expectEqual(2, s.memory.calls(testing.io).store);
    try testing.expectEqual(2, s.h.recorder.heartbeats.items.len);
    try Bursts.expectDetail(s.storage(), s.h.recorder.heartbeats.items[1], Bursts.last_beat);
    try testing.expectEqual(2, s.h.recorder.heartbeats_before.items[0]);
}

test "an activity heartbeating many times in one window and then completing stores one heartbeat" {
    var s: StoringHarness = undefined;
    try s.init();
    defer s.deinit();
    const start = try s.h.start("token-1", Bursts.ThenComplete);
    s.h.queue.receive(start.task());
    s.h.queue.drain();
    const completion = try s.h.recorder.completion(1);
    try testing.expect(completion.result.?.status.? == .completed);
    // The first heartbeat and the result; the core drops details on success.
    try testing.expectEqual(2, s.memory.calls(testing.io).store);
    try testing.expectEqual(1, s.h.recorder.heartbeats.items.len);
    try Bursts.expectDetail(s.storage(), s.h.recorder.heartbeats.items[0], "beat-0");
}

test "a heartbeat held back in a window is sent when the window ends, while the activity runs" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try Bursts.register(&h);
    h.runner.options.default_heartbeat_throttle_interval = .fromMilliseconds(20);
    const start = try h.start("token-1", Bursts.TwiceThenWait);
    h.queue.receive(start.task());
    errdefer cancelOnFailure(&h, "token-1");
    try Probe.started.waitTimeout(testing.io, patience);
    try Bursts.expectDetail(null, try h.recorder.nthHeartbeat(1), "one");
    try Bursts.expectDetail(null, try h.recorder.nthHeartbeat(2), "two");
    try testing.expectEqual(0, h.recorder.count());
    const cancel = try h.cancel("token-1", .CANCELLED);
    h.queue.receive(cancel.task());
    h.queue.drain();
    try expectCanceled(try h.recorder.completion(1), "token-1", "activity canceled: canceled");
    // Nothing was left to flush.
    try testing.expectEqual(2, h.recorder.heartbeats.items.len);
}

/// A pass-through codec that counts the encode calls for burst heartbeat details.
const BeatCountingCodec = struct {
    var encodes: std.atomic.Value(usize) = .init(0);

    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = encode, .decode = pass } };
    }

    fn encode(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        for (payloads) |p| if (std.mem.find(u8, p.data, "beat-") != null) {
            _ = encodes.fetchAdd(1, .acq_rel);
            break;
        };
        return arena.dupe(converter.Payload, payloads);
    }

    fn pass(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }
};

test "the codecs encode the heartbeat details of a burst in one window twice before a failure, not once per heartbeat" {
    BeatCountingCodec.encodes.store(0, .release);
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try Bursts.register(&h);
    const codecs = [_]converter.PayloadCodec{BeatCountingCodec.codec()};
    h.runner.options.codecs = &codecs;
    const start = try h.start("token-1", Bursts.ThenFail);
    h.queue.receive(start.task());
    h.queue.drain();
    _ = try expectFailed(try h.recorder.completion(1), "token-1", "Boom", false);
    try testing.expectEqual(2, BeatCountingCodec.encodes.load(.acquire));
    try testing.expectEqual(2, h.recorder.heartbeats.items.len);
    try Bursts.expectDetail(null, h.recorder.heartbeats.items[1], Bursts.last_beat);
}

test "with a zero throttle interval every heartbeat reaches the link" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try Bursts.register(&h);
    h.runner.options.default_heartbeat_throttle_interval = .zero;
    h.runner.options.max_heartbeat_throttle_interval = .zero;
    const start = try h.start("token-1", Bursts.ThenFail);
    h.queue.receive(start.task());
    h.queue.drain();
    _ = try expectFailed(try h.recorder.completion(1), "token-1", "Boom", false);
    try testing.expectEqual(Bursts.beat_count, h.recorder.heartbeats.items.len);
    try Bursts.expectDetail(null, h.recorder.heartbeats.items[Bursts.beat_count - 1], Bursts.last_beat);
}

test "an attempt with a heartbeat timeout throttles its heartbeats to 80% of it, not to the default interval" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try Bursts.register(&h);
    const start = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Bursts.TwiceThenWait.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 1,
        .heartbeat_timeout = .{ .nanos = 50 * std.time.ns_per_ms },
    } } });
    h.queue.receive(start.task());
    errdefer cancelOnFailure(&h, "token-1");
    try Probe.started.waitTimeout(testing.io, patience);
    // Within the default 30 s window it would wait for the cancel.
    try Bursts.expectDetail(null, try h.recorder.nthHeartbeat(2), "two");
    try testing.expectEqual(0, h.recorder.count());
    const cancel = try h.cancel("token-1", .CANCELLED);
    h.queue.receive(cancel.task());
    h.queue.drain();
    try expectCanceled(try h.recorder.completion(1), "token-1", "activity canceled: canceled");
}

/// An activity whose one heartbeat is sent while external storage fails, and which fails
/// once storage works again.
const FlakyStore = struct {
    var memory: ?*@import("../testing.zig").MemoryStorageDriver = null;

    fn heartbeatThenFail(c: *activity.Context) ![]const u8 {
        const m = memory.?;
        m.setFailing(c.io(), .{ .store = true });
        c.heartbeat("only-beat");
        m.setFailing(c.io(), .{});
        return error.Boom;
    }
    const HeartbeatThenFail = activity.Def("HeartbeatThenFail", heartbeatThenFail);
};

test "a heartbeat whose send failed in external storage is still flushed before the failure" {
    var s: StoringHarness = undefined;
    try s.init();
    defer s.deinit();
    FlakyStore.memory = &s.memory;
    defer FlakyStore.memory = null;
    try s.h.activities.put(s.h.arena.allocator(), FlakyStore.HeartbeatThenFail.activity_name, FlakyStore.HeartbeatThenFail.registered);
    const start = try s.h.start("token-1", FlakyStore.HeartbeatThenFail);
    s.h.queue.receive(start.task());
    s.h.queue.drain();
    _ = try expectFailed(try s.h.recorder.completion(1), "token-1", "Boom", false);
    // The send at the window's start failed and dropped only that send: the details stay
    // the latest, so the flush before the failure still hands them to the link.
    try testing.expectEqual(1, s.h.recorder.heartbeats_before.items[0]);
    try Bursts.expectDetail(s.storage(), s.h.recorder.heartbeats.items[0], "only-beat");
}

/// An activity whose one heartbeat is sent while external storage fails, and which then
/// waits for its cancel with storage working.
const FlakyStoreThenWait = struct {
    fn heartbeatThenWait(c: *activity.Context) ![]const u8 {
        const m = FlakyStore.memory.?;
        m.setFailing(c.io(), .{ .store = true });
        c.heartbeat("only-beat");
        m.setFailing(c.io(), .{});
        Probe.started.set(c.io());
        var never: Io.Event = .unset;
        try never.wait(c.io());
        return "not canceled";
    }
    const Def = activity.Def("HeartbeatThenWait", heartbeatThenWait);
};

test "a heartbeat whose send failed in external storage is sent again when its window ends" {
    var s: StoringHarness = undefined;
    try s.init();
    defer s.deinit();
    FlakyStore.memory = &s.memory;
    defer FlakyStore.memory = null;
    try s.h.activities.put(s.h.arena.allocator(), FlakyStoreThenWait.Def.activity_name, FlakyStoreThenWait.Def.registered);
    s.h.runner.options.default_heartbeat_throttle_interval = .fromMilliseconds(20);
    const start = try s.h.start("token-1", FlakyStoreThenWait.Def);
    s.h.queue.receive(start.task());
    errdefer cancelOnFailure(&s.h, "token-1");
    try Probe.started.waitTimeout(testing.io, patience);
    try Bursts.expectDetail(s.storage(), try s.h.recorder.nthHeartbeat(1), "only-beat");
    try testing.expectEqual(0, s.h.recorder.count());
    const cancel = try s.h.cancel("token-1", .CANCELLED);
    s.h.queue.receive(cancel.task());
    s.h.queue.drain();
    try expectCanceled(try s.h.recorder.completion(1), "token-1", "activity canceled: canceled");
    try testing.expectEqual(1, s.h.recorder.heartbeats.items.len);
}

/// A pass-through codec that fails to encode any payload holding "unencodable".
const ResultRefusingCodec = struct {
    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = encode, .decode = pass } };
    }

    fn encode(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        for (payloads) |p| if (std.mem.find(u8, p.data, "unencodable") != null) return error.CodecFailed;
        return arena.dupe(converter.Payload, payloads);
    }

    fn pass(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }

    /// Heartbeats a burst in one window, then returns a result the codec refuses.
    fn burstThenUnencodable(c: *activity.Context) ![]const u8 {
        Bursts.burst(c);
        return "unencodable result";
    }
    const BurstThenUnencodable = activity.Def("BurstThenUnencodable", burstThenUnencodable);
};

test "an attempt whose result can't be encoded after a burst of heartbeats hands its latest details over before the failure" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try h.activities.put(h.arena.allocator(), ResultRefusingCodec.BurstThenUnencodable.activity_name, ResultRefusingCodec.BurstThenUnencodable.registered);
    const codecs = [_]converter.PayloadCodec{ResultRefusingCodec.codec()};
    h.runner.options.codecs = &codecs;
    const start = try h.start("token-1", ResultRefusingCodec.BurstThenUnencodable);
    h.queue.receive(start.task());
    h.queue.drain();
    // The attempt ends as a failure, which carries the last details the link was handed, so
    // the latest must reach the link before it, as for an activity that fails itself.
    _ = try expectFailed(try h.recorder.completion(1), "token-1", "PayloadCodecFailed", false);
    const before = h.recorder.heartbeats_before.items[0];
    try testing.expect(before >= 1);
    try Bursts.expectDetail(null, h.recorder.heartbeats.items[before - 1], Bursts.last_beat);
}

test "an attempt heartbeating with the longest throttle intervals the worker accepts sends its first heartbeat and fails, without overflowing the window's end" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try Bursts.register(&h);
    // `worker.Options` accepts any interval that is not negative; the core caps its own.
    h.runner.options.default_heartbeat_throttle_interval = .max;
    h.runner.options.max_heartbeat_throttle_interval = .max;
    const start = try h.start("token-1", Bursts.ThenFail);
    h.queue.receive(start.task());
    h.queue.drain();
    _ = try expectFailed(try h.recorder.completion(1), "token-1", "Boom", false);
    try Bursts.expectDetail(null, h.recorder.heartbeats.items[0], "beat-0");
    try Bursts.expectDetail(null, h.recorder.heartbeats.items[h.recorder.heartbeats_before.items[0] - 1], Bursts.last_beat);
}

test "an attempt with the longest heartbeat timeout the proto holds throttles to 80% of it without overflowing" {
    var h: Harness = undefined;
    try h.init(testing.allocator, testing.io);
    defer h.deinit();
    try Bursts.register(&h);
    h.runner.options.max_heartbeat_throttle_interval = .max;
    const start = try h.polled(.{ .task_token = "token-1", .variant = .{ .start = .{
        .activity_id = "act-1",
        .activity_type = Bursts.ThenFail.activity_name,
        .workflow_type = "Workflow",
        .workflow_execution = .{ .workflow_id = "wf-1", .run_id = "run-1" },
        .attempt = 1,
        .heartbeat_timeout = .{ .seconds = std.math.maxInt(i64), .nanos = 999_999_999 },
    } } });
    h.queue.receive(start.task());
    h.queue.drain();
    _ = try expectFailed(try h.recorder.completion(1), "token-1", "Boom", false);
    // One window: the first heartbeat, then the latest before the failure.
    try testing.expectEqual(2, h.recorder.heartbeats.items.len);
    try Bursts.expectDetail(null, h.recorder.heartbeats.items[1], Bursts.last_beat);
}
