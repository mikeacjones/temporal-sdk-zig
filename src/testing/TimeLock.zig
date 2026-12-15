//! Who holds the time-skipping server's time lock, for `WorkflowEnvironment`. The server
//! counts locks and unlocks; the environment's share of that count is 1 while `open` is 0
//! and 0 while it isn't (unless the lock is lost). Every change of `open` and the RPC for its
//! crossing of 0 happen in one hold of `mutex`, so the RPCs reach the server in that order.
//! `mutex` is a leaf: nothing else is locked while it is held, apart from that one RPC.
//!
//! The server is reached only through `Host`: the environment passes one that sends the
//! TestService and Describe calls, and src/testing/time_lock_property_test.zig one that
//! drives a fake server.

const std = @import("std");
const builtin = @import("builtin");
const proto = @import("../proto.zig");
const worker_mod = @import("../worker.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const TimeLock = @This();

const log = std.log.scoped(.temporal);

mutex: Io.Mutex = .init,
/// Awaits in progress (intrusive; each `Await` lives on its getResult call's stack).
awaits: std.DoublyLinkedList = .{},
/// Awaits not settled. The environment holds its server lock exactly while this is 0.
open: usize = 0,
/// The latest runs the worker sent a closing completion for, oldest first, at most
/// `max_closed`: an await of such a run that begins while time is locked starts
/// settled on it, without unlocking time, even before the server reports the run
/// closed, including a second await of a run whose close settled the first. A later
/// completion of the run that leaves it open removes its entry, a later closing one
/// replaces it, and either reopens such awaits when it doesn't end what they wait for.
/// Past `max_closed` later closes, an older one is forgotten: an await of it then
/// unlocks time for the read, as for a run the worker didn't close.
closed: std.ArrayList(Closed) = .empty,

pub const max_closed = 32;
pub const Closing = worker_mod.WorkflowCompletionHook.Closing;
pub const Status = proto.temporal.api.enums.v1.WorkflowExecutionStatus;
/// The error set of the environment's TestService calls.
pub const CallError = error{ OutOfMemory, Canceled, RpcFailed, InvalidResponse };

/// What the lock works through: the environment's allocator, Io and lost flag, and the
/// server calls. A plain value, built per call. The same `gpa` must be passed on every call.
pub const Host = struct {
    gpa: Allocator,
    io: Io,
    /// `WorkflowEnvironment.time_lock_lost`, or a test's own flag. Read and written only
    /// under `mutex`.
    lost: *bool,
    ptr: *anyopaque,
    vtable: *const VTable,

    /// Called with `mutex` held; none may call back into the TimeLock.
    pub const VTable = struct {
        /// LockTimeSkipping, sent once, never retried.
        lock: *const fn (ptr: *anyopaque) CallError!void,
        /// UnlockTimeSkipping, sent once, never retried.
        unlock: *const fn (ptr: *anyopaque) CallError!void,
        /// The server's status of the run (DescribeWorkflowExecution), or null when the call
        /// failed or returned no execution info. Must not log and must not be cancelable.
        describe: *const fn (ptr: *anyopaque, workflow_id: []const u8, run_id: []const u8) ?Status,
    };
};

pub const Closed = struct {
    /// Owned, allocated with the host's gpa.
    run_id: []u8,
    /// `closing.workflow_id` is owned, allocated with the host's gpa.
    closing: Closing,

    fn deinit(c: Closed, gpa: Allocator) void {
        gpa.free(c.run_id);
        gpa.free(c.closing.workflow_id);
    }
};

pub const Await = struct {
    node: std.DoublyLinkedList.Node = .{},
    /// Borrowed from the awaited `WorkflowRun.id`.
    workflow_id: []const u8,
    /// The pinned run ID when the await does not follow runs (borrowed from
    /// `run.run_id`, which then never moves); null when it follows runs.
    run_id: ?[]const u8,
    /// Set by the worker hook: the run whose closing completion settled this await.
    /// Owned, allocated with the host's gpa.
    settled_run: ?[]u8 = null,
    /// Set by `beginAwait` when the server reports that what the await waits for has
    /// closed already: the close is read with time locked, and the await is never in
    /// `awaits`.
    locked_read: bool = false,

    /// Whether a closing completion of run `run_id` ends what this await waits for:
    /// any closing command of its pinned run, or one that surely ends the chain of
    /// runs it follows.
    pub fn matches(a: *const Await, run_id: []const u8, closing: Closing) bool {
        if (a.run_id) |pinned| return std.mem.eql(u8, pinned, run_id);
        if (!std.mem.eql(u8, a.workflow_id, closing.workflow_id)) return false;
        return switch (closing.command) {
            .canceled => true,
            .completed => !closing.cron,
            .failed => !closing.cron and !closing.retries,
            .continued_as_new => false,
        };
    }

    pub fn fromNode(node: *std.DoublyLinkedList.Node) *Await {
        return @fieldParentPtr("node", node);
    }
};

/// Asserts that no await is in progress and `open` is 0, then frees `closed`.
pub fn deinit(tl: *TimeLock, gpa: Allocator) void {
    // Every await ends before its getResult call returns.
    std.debug.assert(tl.awaits.first == null);
    std.debug.assert(tl.open == 0);
    for (tl.closed.items) |c| c.deinit(gpa);
    tl.closed.deinit(gpa);
}

// Test hook, read only when builtin.is_test. Tests that set it reset it.
/// When set, `logLost` writes its line here, with a newline, instead of logging it.
pub var test_log: ?*Io.Writer = null;

/// Logs that `method` failed in `getResult`, losing the environment's time lock.
fn logLost(comptime method: []const u8, err: anyerror) void {
    const format = "WorkflowEnvironment.getResult: " ++ method ++ " failed ({t}); the time-skipping server's time lock is unknown and time may keep skipping, so the environment can't be used again";
    if (builtin.is_test) if (test_log) |w| {
        w.print(format ++ "\n", .{err}) catch {};
        return;
    };
    log.err(format, .{err});
}

/// Remembers that run `run_id` sent `closing`. Out of memory remembers nothing.
/// Replaces any earlier entry of the run: only its latest closing completion counts.
fn remember(tl: *TimeLock, gpa: Allocator, run_id: []const u8, closing: Closing) void {
    tl.forget(gpa, run_id);
    if (tl.closed.items.len == max_closed) tl.closed.orderedRemove(0).deinit(gpa);
    tl.closed.ensureUnusedCapacity(gpa, 1) catch return;
    const owned_run = gpa.dupe(u8, run_id) catch return;
    var owned = closing;
    owned.workflow_id = gpa.dupe(u8, closing.workflow_id) catch {
        gpa.free(owned_run);
        return;
    };
    tl.closed.appendAssumeCapacity(.{ .run_id = owned_run, .closing = owned });
}

/// Forgets run `run_id`'s closing completion: the run went on.
fn forget(tl: *TimeLock, gpa: Allocator, run_id: []const u8) void {
    var i: usize = 0;
    while (i < tl.closed.items.len) {
        if (std.mem.eql(u8, tl.closed.items[i].run_id, run_id)) {
            tl.closed.orderedRemove(i).deinit(gpa);
        } else i += 1;
    }
}

/// Whether the worker sent a closing completion that ends what `a` waits for, which
/// begins at run `handle_run_id`. Only the run the await begins at counts: a followed
/// chain may have moved on to runs the await can't link to it, and its workflow ID may
/// since name another workflow.
fn sawClose(tl: *const TimeLock, a: *const Await, handle_run_id: []const u8) bool {
    for (tl.closed.items) |c| {
        if (!std.mem.eql(u8, c.run_id, handle_run_id)) continue;
        if (a.matches(c.run_id, c.closing)) return true;
    }
    return false;
}

/// Adds `a` to the awaits in progress; the first open one unlocks time skipping. On a
/// failed unlock, `a` is removed again and the time lock is lost.
pub fn beginAwait(tl: *TimeLock, host: Host, a: *Await, handle_run_id: []const u8) error{TimeLockLost}!void {
    tl.mutex.lockUncancelable(host.io);
    defer tl.mutex.unlock(host.io);
    if (host.lost.*) return error.TimeLockLost;
    // Time is locked, and the worker's hook waits for the mutex, so a run that is open
    // here closes only after the await is in place to settle it.
    if (tl.open == 0) {
        // The worker sent the run's closing completion while time was locked, which the
        // server may still turn down: the await starts settled on that run, so a later
        // completion of the run that leaves it open reopens it and unlocks time, as for
        // an await the hook settled. Out of memory unlocks time for the wait instead.
        if (tl.sawClose(a, handle_run_id)) if (host.gpa.dupe(u8, handle_run_id)) |settled| {
            a.settled_run = settled;
            tl.awaits.append(&a.node);
            return;
        } else |_| {
            // OOM falls through to unlock time for the wait
        };
        // The server reports it closed, which is final: nothing of the run can reopen it.
        if (awaitedClosed(host, a, handle_run_id)) {
            a.locked_read = true;
            return;
        }
    }
    tl.awaits.append(&a.node);
    tl.open += 1;
    if (tl.open > 1) return;
    host.vtable.unlock(host.ptr) catch |err| {
        host.lost.* = true;
        logLost("UnlockTimeSkipping", err);
        tl.awaits.remove(&a.node);
        tl.open -= 1;
        // The cancel this consumed is the caller's: re-arm it, as TimeLockLost replaces it.
        if (err == error.Canceled) host.io.recancel();
        return error.TimeLockLost;
    };
}

/// Removes `a` from the awaits in progress. An await the worker settled leaves the lock
/// to the worker, which took it before the run's closing completion; otherwise the last
/// open await locks time skipping again. Runs even when the task is canceled. Returns
/// `error.TimeLockLost` once the time lock is lost, by this call or another.
pub fn endAwait(tl: *TimeLock, host: Host, a: *Await) error{TimeLockLost}!void {
    if (a.locked_read) return tl.check(host);
    // Blocked: a cancellation (one that also ended the wait) must not stop the lock,
    // which would leave time skipping.
    const prev = host.io.swapCancelProtection(.blocked);
    defer _ = host.io.swapCancelProtection(prev);
    tl.mutex.lockUncancelable(host.io);
    defer tl.mutex.unlock(host.io);
    tl.awaits.remove(&a.node);
    if (a.settled_run) |settled| {
        host.gpa.free(settled);
        a.settled_run = null;
    } else {
        tl.open -= 1;
        if (tl.open == 0 and !host.lost.*) lockServer(host);
    }
    if (host.lost.*) return error.TimeLockLost;
}

/// Whether what `a` waits for has closed already, from the server's status of run
/// `handle_run_id`, the run the wait begins at: for a pinned await, any close of it; for
/// one that follows runs, only a close that ends every chain, terminated or canceled. A
/// run that completed, failed, timed out or continued as new may be followed by a cron,
/// retry or continue-as-new run, which then needs time to skip. Asked with cancel
/// protection blocked and without logging; a failed call counts as open, so the wait
/// unlocks time as it would otherwise.
fn awaitedClosed(host: Host, a: *const Await, handle_run_id: []const u8) bool {
    const prev = host.io.swapCancelProtection(.blocked);
    defer _ = host.io.swapCancelProtection(prev);
    const status = host.vtable.describe(host.ptr, a.workflow_id, a.run_id orelse handle_run_id) orelse return false;
    if (a.run_id == null) return switch (status) {
        .WORKFLOW_EXECUTION_STATUS_TERMINATED, .WORKFLOW_EXECUTION_STATUS_CANCELED => true,
        else => false,
    };
    return switch (status) {
        .WORKFLOW_EXECUTION_STATUS_UNSPECIFIED, .WORKFLOW_EXECUTION_STATUS_RUNNING, .WORKFLOW_EXECUTION_STATUS_PAUSED => false,
        else => true,
    };
}

/// The environment worker's `worker.WorkflowCompletionHook`: before a completion of run
/// `run_id` is sent, settles the awaits it closes, or reopens those a closing completion
/// of the same run settled when the run went on after all, and takes or gives back the
/// server's time lock when that brings `open` to 0 or away from it. So time can't skip
/// between an awaited run's close and its result being read.
pub fn beforeCompletion(tl: *TimeLock, host: Host, run_id: []const u8, closing: ?Closing) void {
    const prev = host.io.swapCancelProtection(.blocked);
    defer _ = host.io.swapCancelProtection(prev);
    tl.mutex.lockUncancelable(host.io);
    defer tl.mutex.unlock(host.io);
    if (host.lost.*) return;
    const was_open = tl.open;
    if (closing) |c| tl.remember(host.gpa, run_id, c) else tl.forget(host.gpa, run_id);
    var node = tl.awaits.first;
    while (node) |n| : (node = n.next) {
        const a = Await.fromNode(n);
        // An await stays settled only while its settled run's latest completion closes it
        // in a way that ends what it waits for: any other completion of that run, closing
        // or not (a continue-as-new after a close the server turned down), reopens it.
        const matching = if (closing) |c| a.matches(run_id, c) else false;
        if (a.settled_run) |settled| {
            if (matching or !std.mem.eql(u8, settled, run_id)) continue;
            host.gpa.free(settled);
            a.settled_run = null;
            tl.open += 1;
        } else if (matching) {
            // Out of memory leaves the await open: getResult locks after the read.
            a.settled_run = host.gpa.dupe(u8, run_id) catch continue;
            tl.open -= 1;
        }
    }
    if (was_open > 0 and tl.open == 0) {
        lockServer(host);
    } else if (was_open == 0 and tl.open > 0) {
        _ = unlockServer(host);
    }
}

/// Sends LockTimeSkipping, once. On failure the time lock is lost: sets `host.lost` and
/// logs it. Called with `mutex` held.
fn lockServer(host: Host) void {
    host.vtable.lock(host.ptr) catch |err| {
        host.lost.* = true;
        logLost("LockTimeSkipping", err);
    };
}

/// Sends UnlockTimeSkipping, once. On failure the time lock is lost: sets `host.lost`,
/// logs it and returns false. Called with `mutex` held.
fn unlockServer(host: Host) bool {
    host.vtable.unlock(host.ptr) catch |err| {
        host.lost.* = true;
        logLost("UnlockTimeSkipping", err);
        return false;
    };
    return true;
}

/// `error.TimeLockLost` once the time lock is lost (`host.lost`).
pub fn check(tl: *TimeLock, host: Host) error{TimeLockLost}!void {
    tl.mutex.lockUncancelable(host.io);
    defer tl.mutex.unlock(host.io);
    if (host.lost.*) return error.TimeLockLost;
}
