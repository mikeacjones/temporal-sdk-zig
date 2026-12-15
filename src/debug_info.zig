//! Internal: not reachable from `@import("temporal")`. The SDK's own reader of the
//! executable's debug info (`reader`), which the stack traces of failures
//! (`failure.addressesText`) and the `__stack_trace` and `__enhanced_stack_trace` answers read
//! through, and the process's one background read of it (`start`). Workers start that read as
//! they start (`Worker.run`), and so does a stack trace query that finds no read has ended
//! (`workflow/call_sites.zig`); neither waits for it.

const std = @import("std");
const builtin = @import("builtin");
const failure = @import("failure.zig");

/// The SDK's own reader of the executable's debug info, which `failure.addressesText` reads
/// through, and the stack trace queries too once a read has ended (`loadedReader`). Not std's
/// (`std.debug.getSelfDebugInfo`): std's holds its one mutex for the whole of a lookup, the
/// first of which loads and parses the executable's debug info, and in a Debug build every
/// allocation's stack capture takes that mutex too (on macOS, once per frame). Measured for
/// bead temporal-sdk-zig-d51.1.34: a failed activity's first trace took 2.1 s of the unit
/// tests on an Apple-silicon Mac, with every allocation of the process waiting behind it, and
/// on an x86_64 macOS runner it outlasted the activity's 10 s StartToClose timeout. With an
/// instance of its own the SDK neither waits for nor holds std's mutex, and the worker starts
/// loading it as it starts (`start`), on a thread beside its poll loops. The trace of a failed
/// activity, workflow, signal handler or update doesn't wait for that read
/// (`failure.addressesTextIfLoaded`), and nor does a stack trace query (`loadedReader`). It is
/// never freed, like std's.
pub var reader: if (std.debug.SelfInfo == void) void else std.debug.SelfInfo = if (std.debug.SelfInfo == void) {} else .init;

/// Set once a call of `failure.addressesText` has finished its lookups through `reader`.
pub var loaded: std.atomic.Value(bool) = .init(false);

/// `reader` once a read of the executable's debug info has ended in this process (`loaded`);
/// null before, at once, without reading it or waiting for a read in progress. Null too where
/// the build or target has no debug info reader. For the `__stack_trace` and
/// `__enhanced_stack_trace` answers (`workflow/call_sites.zig`), which are given inside a
/// workflow task.
pub fn loadedReader() ?*std.debug.SelfInfo {
    if (comptime !std.options.allow_stack_tracing or std.debug.SelfInfo == void) return null;
    if (builtin.is_test and test_unloaded) return null;
    if (!loaded.load(.acquire)) return null;
    return &reader;
}

/// Set once `warm` has read the executable's debug info, the first time in the process;
/// stack traces resolve without loading it from then on.
pub var warm_done: std.atomic.Value(bool) = .init(false);

// Test hooks, read only when builtin.is_test. Tests that set them reset them.
/// When set, `failure.addressesTextIfLoaded` and `loadedReader` answer as if no read had
/// ended in the process.
pub var test_unloaded: bool = false;
/// When set, `warm` calls it before it reads the debug info, standing in for a first read
/// that takes seconds under load.
pub var test_start_hold: ?*const fn () void = null;

/// The thread of the process's one read of the debug info (`warm`), started by the first
/// worker or stack trace query that needs it. It belongs to the process, and nothing waits
/// for it: the read is CPU-bound and its time grows with the executable and the machine's
/// load, so it can outlast a whole worker. Bead temporal-sdk-zig-97h: when `Worker.deinit`
/// joined it, a helloworldmtls worker under `zig build samples-test` logged "Stopped Worker"
/// and then waited in that join past the runner's 20 s grace for SIGTERM. The thread detaches
/// itself when the read ends, unless a test is joining it (`wait`); a process that exits
/// during the read ends it with the process.
const Read = struct {
    /// A spin lock, because the reader thread has no `Io`. Held only to spawn the thread or
    /// to hand it over.
    var mutex: std.atomic.Mutex = .unlocked;
    /// The reader, while it runs and nobody has taken it to join.
    var thread: ?std.Thread = null;
    /// Set while `wait` joins the reader, which then must not detach itself.
    var joining = false;

    fn lock() void {
        while (!mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn run() void {
        warm();
        lock();
        defer mutex.unlock();
        if (joining) return;
        // Not yet stored when the read ended before `spawn` returned: `start` holds the lock
        // until it is.
        thread.?.detach();
        thread = null;
    }
};

/// Starts the read on a thread of its own unless it is running or has ended, and returns
/// without waiting for it. When the thread can't be spawned, a later call tries again; until
/// a read ends, failed activities, workflows, signal handlers and updates carry no stack
/// trace, and stack trace queries list no call sites.
pub fn start() void {
    if (warm_done.load(.acquire)) return;
    Read.lock();
    defer Read.mutex.unlock();
    // The reader sets `warm_done` before it gives up `thread`.
    if (Read.thread != null or Read.joining or warm_done.load(.acquire)) return;
    Read.thread = std.Thread.spawn(.{}, Read.run, .{}) catch null;
}

/// For tests: waits for a read in progress to end, so that once `warm_done` is cleared the
/// next `start` reads again.
pub fn wait() void {
    Read.lock();
    const t = Read.thread orelse {
        Read.mutex.unlock();
        return;
    };
    Read.thread = null;
    Read.joining = true;
    Read.mutex.unlock();
    t.join();
    Read.lock();
    Read.joining = false;
    Read.mutex.unlock();
}

/// For tests: whether a read started by `start` is running.
pub fn running() bool {
    Read.lock();
    defer Read.mutex.unlock();
    return Read.thread != null;
}

/// Reads the executable's debug info for stack traces (`failure.addressesText`), so failed
/// activities, workflows, signal handlers and updates get them, and stack trace queries list
/// call sites. The first read loads and parses the debug info, and its time grows with the
/// executable and the machine's load: bead temporal-sdk-zig-d51.1.34 measured 0.6 s alone and
/// 2.1 s within the unit tests on an Apple-silicon Mac in Debug, all of it on the failed
/// activity's thread before its completion, and on an x86_64 macOS runner the activity's 10 s
/// StartToClose timeout ran out first. `Worker.run` starts it as the worker starts, on a
/// thread of its own that takes no `concurrent` slot of the worker's Io, and polls without
/// waiting for it: when `run` waited, bead temporal-sdk-zig-ww7 measured workers under
/// `zig build samples-test` waiting 2.2 s on average and up to 9.4 s before their first poll,
/// past the request deadline of a Nexus operation started beside them. An activity, workflow,
/// signal handler or update that fails before the read has ended doesn't wait for it, and goes
/// without a stack trace (`failure.addressesTextIfLoaded`): an activity's wait outlasted a 2 s
/// heartbeat timeout, and a workflow task's the 10 s workflow task timeout, so the task's next
/// attempt ran the workflow code, and logged, a second time. A stack trace query doesn't wait
/// either, and says the debug info is still being read (`call_sites.debug_info_loading`).
/// `start` starts it and `Read` owns its thread.
noinline fn warm() void {
    defer warm_done.store(true, .release);
    if (builtin.is_test) if (test_start_hold) |hold| hold();
    // Scratch that belongs to no worker or activity, freed here.
    var scratch: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer scratch.deinit();
    // An address in the SDK's code and one in std's: where a build has a compile unit per
    // module, each unit's line table is parsed on its first lookup. `addressesText` looks up
    // the byte before each address.
    const addresses = [_]usize{ @intFromPtr(&warm) + 1, @intFromPtr(std.heap.page_allocator.vtable.alloc) + 1 };
    _ = failure.addressesText(scratch.allocator(), &addresses) catch {
        // best-effort warm-up; callers fall back if loading fails
    };
}
