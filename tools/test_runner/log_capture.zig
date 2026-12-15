//! The per-test log buffer of the project's test runner (tools/test_runner/main.zig).
//!
//! While a test runs, the runner's `log` hands each std.log record to `record`, which appends
//! it, formatted as `log` always has, to a buffer instead of writing it to stderr. When the test
//! fails, leaks or logs an error, the runner calls `flush` just before it reports the test, so
//! the report shows that test's own lines and no other's; when the test passes or skips, `end`
//! discards them. The buffer keeps the last `capacity` bytes and, when it had to drop some, says
//! how many before the rest. AGENTS.md ("Hang reports") describes what a failure report holds.
//!
//! A test that hangs, panics or dies of a signal never reaches its report, so the hang report's
//! watchdog drains the buffer before its first line (`flushTo`), and the panic handler, std's
//! segfault handler and a SIGABRT handler drain it before std prints the crash (`flushOnCrash`).
//!
//! The invariants: nothing here allocates, fails or ends the process (except `panic`,
//! `handleSegfault` and the SIGABRT handler, which hand over to std's or the OS's default), and
//! nothing here waits without end on a lock another thread may hold while it is stuck. The
//! buffer has one lock, a spin lock that yields between tries. `record` holds it for one record
//! and never takes std's stderr lock while it does. `flush` takes std's stderr lock first and
//! the buffer's second, never the other way round, so a thread that logs while it holds stderr
//! cannot deadlock it. The hang watchdog and a crashing thread wait at most `lock_wait` for each
//! lock and then go on without it: a torn read of the static buffer is acceptable, an endless
//! wait is not. A crash writes with raw `write(2, ...)` and never through std's locked writer,
//! whose state the interrupted thread may own.
//!
//! Each record is formatted through a `record_buffer_len`-byte buffer on `record`'s stack, as
//! std.debug.print formats through its own, so a format method may use `writableArray` and
//! `writableSlice`. The buffer goes to the ring, under the lock, when the record ends and before a
//! record nested in its formatting starts, so the nested record lands after what its outer one
//! wrote. A crash on the formatting thread appends that thread's buffer first. The limit: the
//! bytes of a record still being formatted (at most `record_buffer_len`) live on that thread's
//! stack, so the hang watchdog and a crash on another thread do not see them. Complete records are
//! always in the ring.
//!
//! Direct writes to stderr (std.debug.print, sdk-core's own output) are not buffered.

const builtin = @import("builtin");
const std = @import("std");
const Io = std.Io;
const posix = std.posix;

const os = builtin.os.tag;
/// Where the SIGABRT handler is installed and a crash writes with raw `write`.
const have_signals = os == .linux or os.isDarwin();

/// Bytes of one test's log output that are kept (the tail).
pub const capacity: usize = 1 << 20;

/// The longest the hang watchdog or a crashing thread waits for a lock another thread holds.
const lock_wait: Io.Duration = .fromSeconds(1);

/// A byte ring that keeps the last `size` bytes appended to it and counts the ones it dropped.
/// Its indexes stay in range even when it is read and written at once without the lock (by the
/// watchdog or a crash after `lock_wait`), so such a read is torn but never out of bounds.
fn Ring(comptime size: usize) type {
    return struct {
        const Self = @This();

        bytes: [size]u8 = undefined,
        /// The index of the oldest kept byte; below `size`.
        head: usize = 0,
        /// The number of kept bytes; at most `size`.
        len: usize = 0,
        /// Bytes appended since the last `clear` that are no longer kept.
        dropped: u64 = 0,

        fn clear(r: *Self) void {
            r.head = 0;
            r.len = 0;
            r.dropped = 0;
        }

        fn append(r: *Self, data: []const u8) void {
            var rest = data;
            if (rest.len >= size) {
                r.dropped +%= r.len + (rest.len - size);
                rest = rest[rest.len - size ..];
                @memcpy(r.bytes[0..], rest);
                r.head = 0;
                r.len = size;
                return;
            }
            const len = @min(r.len, size);
            const overflow = (len + rest.len) -| size;
            const head = (@min(r.head, size - 1) + overflow) % size;
            const kept = len - overflow;
            r.dropped +%= overflow;
            const tail = (head + kept) % size;
            const first = @min(rest.len, size - tail);
            @memcpy(r.bytes[tail..][0..first], rest[0..first]);
            @memcpy(r.bytes[0 .. rest.len - first], rest[first..]);
            r.head = head;
            r.len = kept + rest.len;
        }

        /// The kept bytes, oldest first, as at most two slices.
        fn slices(r: *const Self) [2][]const u8 {
            const head = @min(r.head, size - 1);
            const len = @min(r.len, size);
            const first = @min(len, size - head);
            return .{ r.bytes[head..][0..first], r.bytes[0 .. len - first] };
        }

        /// The bytes to write for a drain: the kept bytes, or, when some were dropped, the dropped
        /// line and the kept bytes after their first newline. `line` holds the dropped line.
        fn output(r: *const Self, line: *[128]u8) [3][]const u8 {
            var parts = r.slices();
            if (r.dropped == 0) return .{ &.{}, parts[0], parts[1] };
            var cut: usize = 0;
            for (&parts) |*part| {
                if (std.mem.indexOfScalar(u8, part.*, '\n')) |i| {
                    cut += i + 1;
                    part.* = part.*[i + 1 ..];
                    break;
                }
                cut += part.len;
                part.* = &.{};
            }
            const text = std.fmt.bufPrint(line, "test-runner: the first {d} bytes of this test's log output were dropped; the rest follows\n", .{r.dropped +% cut}) catch line[0..0];
            return .{ text, parts[0], parts[1] };
        }
    };
}

var ring: Ring(capacity) = .{};

/// True between `begin` and `end` (or `flushOnCrash`): records go to the ring.
var capturing: std.atomic.Value(bool) = .init(false);
/// Set by `flushOnCrash`: capture stays off until the process ends.
var crashed: std.atomic.Value(bool) = .init(false);

/// The ring's lock, and whether this thread holds it.
var locked: std.atomic.Value(bool) = .init(false);
threadlocal var holding: bool = false;
/// The writer of the record this thread is formatting now (the innermost one), or null. Only
/// the owning thread reads or writes it; it points into `record`'s stack frame.
threadlocal var active: ?*Io.Writer = null;

/// The size of one record's stack buffer. It equals std.debug.print's buffer, so a format method
/// may ask `writableArray`/`writableSlice` for up to 64 bytes, as on the uncaptured path.
const record_buffer_len: usize = 64;

fn io() Io {
    return Io.Threaded.global_single_threaded.io();
}

fn tryLock() bool {
    if (locked.cmpxchgStrong(false, true, .acquire, .monotonic) != null) return false;
    holding = true;
    return true;
}

fn lock() void {
    while (!tryLock()) std.Thread.yield() catch {
        // yield is only a scheduling hint
    };
}

/// Takes the ring's lock within `lock_wait`, or returns false.
fn lockWithin() bool {
    const deadline = Io.Clock.awake.now(io()).addDuration(lock_wait);
    while (!tryLock()) {
        if (Io.Clock.awake.now(io()).compare(.gte, deadline)) return false;
        std.Thread.yield() catch {
            // yield is only a scheduling hint
        };
    }
    return true;
}

fn unlock() void {
    holding = false;
    locked.store(false, .release);
}

/// Called once from main() beside hang_report.start, never in a builtin.fuzz build and never
/// from mainSimple. On Linux and macOS it installs the SIGABRT handler; elsewhere it does nothing.
pub fn start() void {
    if (!have_signals) return;
    const action: posix.Sigaction = .{
        .handler = .{ .handler = onAbort },
        .mask = posix.sigemptyset(),
        .flags = posix.SA.RESETHAND | posix.SA.ONSTACK,
    };
    posix.sigaction(.ABRT, &action, null);
}

/// A test starts on this thread: empties the buffer, zeroes the dropped count, turns capture on.
pub fn begin() void {
    lock();
    defer unlock();
    ring.clear();
    if (!crashed.load(.acquire)) capturing.store(true, .release);
}

/// The test's report is done: discards what is buffered and turns capture off.
pub fn end() void {
    lock();
    defer unlock();
    ring.clear();
    capturing.store(false, .release);
}

/// One log record. While capture is on it is appended to the buffer (one record is never
/// interleaved with another thread's); otherwise it goes to stderr through std.debug.print,
/// exactly as the runner's `log` does today. Never allocates, never fails.
pub fn record(comptime format: []const u8, args: anytype) void {
    @disableInstrumentation();
    if (capturing.load(.acquire)) {
        // A record logged while this thread formats another is already under the lock.
        const nested = holding;
        if (!nested) lock();
        const captured = capturing.load(.acquire);
        if (captured) {
            var buffer: [record_buffer_len]u8 = undefined;
            var w: Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &buffer };
            // The outer record's buffered bytes go to the ring before this one's.
            const outer = active;
            if (outer) |o| appendBuffered(o);
            active = &w;
            w.print(format, args) catch {
                // fixed stack buffer full; appendBuffered flushes the prefix
            };
            // The record's end, still under the lock.
            appendBuffered(&w);
            active = outer;
        }
        if (!nested) unlock();
        if (captured) return;
    }
    std.debug.print(format, args);
}

/// The ring's writer: appends the buffered bytes, then `data`, and returns the count taken from
/// `data`. A nested record appends its outer writer's buffered bytes before its own (`record`),
/// so it lands after what its outer one wrote.
fn drain(w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
    appendBuffered(w);
    var written: usize = 0;
    for (data[0 .. data.len - 1]) |bytes| {
        ring.append(bytes);
        written += bytes.len;
    }
    const pattern = data[data.len - 1];
    for (0..splat) |_| ring.append(pattern);
    return written + pattern.len * splat;
}

/// Appends `w`'s buffered bytes to the ring and empties its buffer. No vtable call, so it is safe
/// on the crash path; the caller holds the ring's lock (or a crash gave up waiting for it).
fn appendBuffered(w: *Io.Writer) void {
    ring.append(w.buffer[0..@min(w.end, w.buffer.len)]);
    w.end = 0;
}

/// Writes the drain's parts through `write` and empties the ring. The caller holds the ring's
/// lock, or gave up waiting for it.
fn drainTo(write: *const fn (bytes: []const u8) void) void {
    var line: [128]u8 = undefined;
    for (ring.output(&line)) |part| {
        if (part.len != 0) write(part);
    }
    ring.clear();
}

/// Test thread, normal path: writes the buffered bytes to fd 2 under std's stderr lock
/// (std.debug.lockStderr) and empties the buffer. Capture stays on. Writes nothing when empty.
pub fn flush() void {
    const debug_io = std.Options.debug_io;
    const prev = debug_io.swapCancelProtection(.blocked);
    defer _ = debug_io.swapCancelProtection(prev);
    // std's stderr lock first, the ring's second: see the top comment.
    locked_stderr = std.debug.lockStderr(&.{});
    defer std.debug.unlockStderr();
    lock();
    defer unlock();
    drainTo(writeLockedStderr);
}

var locked_stderr: Io.LockedStderr = undefined;

fn writeLockedStderr(bytes: []const u8) void {
    locked_stderr.file_writer.interface.writeAll(bytes) catch {
        // best-effort log flush to stderr
    };
}

/// Hang watchdog: the same drain through `write`, waiting at most 1 s for the buffer's lock
/// and reading without it after that. Capture stays on.
pub fn flushTo(write: *const fn (bytes: []const u8) void) void {
    const got = lockWithin();
    defer if (got) unlock();
    drainTo(write);
}

/// Set by the first `flushOnCrash`; later calls return at once.
var crash_flushed: std.atomic.Value(bool) = .init(false);

/// Panic and fatal-signal path: drains to fd 2 with raw writes, waiting at most 1 s each for the
/// buffer's lock and std's stderr lock, then turns capture off for good, so later records from
/// any thread go straight to stderr. Safe to call more than once.
pub fn flushOnCrash() void {
    if (crash_flushed.swap(true, .acq_rel)) return;
    defer {
        crashed.store(true, .release);
        capturing.store(false, .release);
    }
    // A thread that crashes inside a record already holds the ring's lock.
    const got = holding or lockWithin();
    defer if (got) unlock();
    // A thread inside a record holds the ring's lock; its record's bytes so far go first.
    if (active) |w| appendBuffered(w);
    const debug_io = std.Options.debug_io;
    const prev = debug_io.swapCancelProtection(.blocked);
    defer _ = debug_io.swapCancelProtection(prev);
    // std's stderr lock only keeps these bytes apart from other threads' writes.
    const stderr = stderrWithin(debug_io);
    defer if (stderr) debug_io.unlockStderr();
    drainTo(writeUnlocked);
}

/// Takes std's stderr lock within `lock_wait` (it is recursive, so a thread that holds it gets
/// it at once), or returns false.
fn stderrWithin(debug_io: Io) bool {
    const deadline = Io.Clock.awake.now(io()).addDuration(lock_wait);
    while (true) {
        const got = debug_io.tryLockStderr(&.{}, null) catch null;
        if (got != null) return true;
        if (Io.Clock.awake.now(io()).compare(.gte, deadline)) return false;
        std.Thread.yield() catch {
            // yield is only a scheduling hint
        };
    }
}

/// Writes to fd 2 without std's stderr lock or its writer.
fn writeUnlocked(bytes: []const u8) void {
    if (!have_signals) {
        Io.File.stderr().writeStreamingAll(io(), bytes) catch {
            // best-effort crash log output to stderr
        };
        return;
    }
    var rest = bytes;
    while (rest.len != 0) {
        const rc = posix.system.write(posix.STDERR_FILENO, rest.ptr, rest.len);
        switch (posix.errno(rc)) {
            .SUCCESS => {
                const written: usize = @intCast(rc);
                if (written == 0) return;
                rest = rest[@min(written, rest.len)..];
            },
            .INTR => {},
            else => return,
        }
    }
}

/// For main.zig's `panic` namespace: flushOnCrash(), then std.debug.defaultPanic(msg, first_trace_addr).
pub fn panic(msg: []const u8, first_trace_addr: ?usize) noreturn {
    @branchHint(.cold);
    flushOnCrash();
    // From the caller, so the trace does not start in this function.
    std.debug.defaultPanic(msg, first_trace_addr orelse @returnAddress());
}

/// For main.zig's `debug.handleSegfault`: flushOnCrash(), then std.debug.defaultHandleSegfault(addr, name, opt_ctx).
pub fn handleSegfault(addr: ?usize, name: []const u8, opt_ctx: ?std.debug.CpuContextPtr) noreturn {
    flushOnCrash();
    std.debug.defaultHandleSegfault(addr, name, opt_ctx);
}

/// SIGABRT, from libc's abort, std.process.abort or another process. Installed with
/// SA.RESETHAND, so the signal raised again ends the process by its default action once this
/// returns (or at once, where the handler does not block it).
fn onAbort(sig: posix.SIG) callconv(.c) void {
    flushOnCrash();
    posix.raise(sig) catch {
        // signal handler cannot propagate errors
    };
}

const testing = std.testing;

fn expectKept(r: anytype, expected: []const u8) !void {
    const parts = r.slices();
    var buffer: [64]u8 = undefined;
    const joined = try std.fmt.bufPrint(&buffer, "{s}{s}", .{ parts[0], parts[1] });
    try testing.expectEqualStrings(expected, joined);
}

fn expectOutput(r: anytype, expected: []const u8) !void {
    var line: [128]u8 = undefined;
    const parts = r.output(&line);
    var buffer: [256]u8 = undefined;
    const joined = try std.fmt.bufPrint(&buffer, "{s}{s}{s}", .{ parts[0], parts[1], parts[2] });
    try testing.expectEqualStrings(expected, joined);
}

test "Ring keeps what fits, in order, with nothing dropped" {
    var r: Ring(16) = .{};
    r.append("a\n");
    r.append("bc\n");
    try expectKept(&r, "a\nbc\n");
    try testing.expectEqual(@as(u64, 0), r.dropped);
    try expectOutput(&r, "a\nbc\n");
}

test "Ring wraps and keeps the tail" {
    var r: Ring(8) = .{};
    r.append("one\n");
    r.append("two\n");
    r.append("three\n");
    try expectKept(&r, "o\nthree\n");
    try testing.expectEqual(@as(u64, 6), r.dropped);
    const parts = r.slices();
    try testing.expect(parts[1].len != 0); // the kept bytes wrap around the end
    r.append("4\n");
    try expectKept(&r, "three\n4\n");
    try testing.expectEqual(@as(u64, 8), r.dropped);
}

test "Ring output cuts the kept bytes to the first newline and counts the cut" {
    var r: Ring(8) = .{};
    r.append("one\n");
    r.append("two\n");
    r.append("three\n");
    try expectOutput(&r, "test-runner: the first 8 bytes of this test's log output were dropped; the rest follows\nthree\n");
}

test "Ring output cuts across the wrap" {
    var r: Ring(8) = .{};
    r.append("123456");
    r.append("78\nab");
    // Kept "45678" before the end and "\nab" after it: cut 6, dropped 3.
    const parts = r.slices();
    try testing.expectEqualStrings("45678", parts[0]);
    try testing.expectEqualStrings("\nab", parts[1]);
    try expectOutput(&r, "test-runner: the first 9 bytes of this test's log output were dropped; the rest follows\nab");
}

test "Ring keeps the tail of a record larger than the capacity" {
    var r: Ring(8) = .{};
    r.append("ab\n");
    r.append("0123456789abc\n");
    try expectKept(&r, "6789abc\n");
    try testing.expectEqual(@as(u64, 9), r.dropped);
    // The kept bytes start inside the record, so they are cut up to and with its newline.
    try expectOutput(&r, "test-runner: the first 17 bytes of this test's log output were dropped; the rest follows\n");
    var exact: Ring(4) = .{};
    exact.append("abc\n");
    try expectKept(&exact, "abc\n");
    try testing.expectEqual(@as(u64, 0), exact.dropped);
}

test "Ring clear empties it and zeroes the count" {
    var r: Ring(4) = .{};
    r.append("abcdef");
    r.clear();
    try expectKept(&r, "");
    try testing.expectEqual(@as(u64, 0), r.dropped);
    try expectOutput(&r, "");
    r.append("xy");
    try expectKept(&r, "xy");
}

test "Ring stays in bounds with torn indexes" {
    var r: Ring(4) = .{};
    r.head = 99;
    r.len = 99;
    const parts = r.slices();
    try testing.expect(parts[0].len + parts[1].len <= 4);
    r.append("ab");
    try testing.expect(r.len <= 4 and r.head < 4);
}

var drained: [256]u8 = undefined;
var drained_len: usize = 0;

fn collect(bytes: []const u8) void {
    @memcpy(drained[drained_len..][0..bytes.len], bytes);
    drained_len += bytes.len;
}

test "a drain writes the records once and empties the buffer" {
    begin();
    defer end();
    record("[{s}] (warn): {s} {d}\n", .{ "scope", "first", 1 });
    record("[scope] (warn): second\n", .{});
    drained_len = 0;
    flushTo(collect);
    try testing.expectEqualStrings("[scope] (warn): first 1\n[scope] (warn): second\n", drained[0..drained_len]);
    const once = drained_len;
    flushTo(collect);
    try testing.expectEqual(once, drained_len);
    try testing.expect(capturing.load(.acquire));
}

test "end discards and turns capture off" {
    begin();
    record("discarded\n", .{});
    end();
    try testing.expect(!capturing.load(.acquire));
    drained_len = 0;
    flushTo(collect);
    try testing.expectEqual(@as(usize, 0), drained_len);
}

test "a format method that asks for writableArray is captured" {
    const Array = struct {
        pub fn format(_: @This(), w: *Io.Writer) Io.Writer.Error!void {
            (try w.writableArray(4)).* = "abcd".*;
        }
    };
    const Slice = struct {
        pub fn format(_: @This(), w: *Io.Writer) Io.Writer.Error!void {
            @memcpy(try w.writableSlice(4), "wxyz");
        }
    };
    begin();
    defer end();
    record("custom {f}\n", .{Array{}});
    drained_len = 0;
    flushTo(collect);
    try testing.expectEqualStrings("custom abcd\n", drained[0..drained_len]);
    record("custom {f}\n", .{Slice{}});
    drained_len = 0;
    flushTo(collect);
    try testing.expectEqualStrings("custom wxyz\n", drained[0..drained_len]);
}

test "a nested record lands after the bytes its outer record has buffered" {
    const Outer = struct {
        pub fn format(_: @This(), w: *Io.Writer) Io.Writer.Error!void {
            try w.writeAll("<");
            record("inner\n", .{});
            try w.writeAll(">");
        }
    };
    begin();
    defer end();
    record("outer {f}\n", .{Outer{}});
    drained_len = 0;
    flushTo(collect);
    try testing.expectEqualStrings("outer <inner\n>\n", drained[0..drained_len]);
    try testing.expect(active == null);
}

test "a record longer than its buffer is captured whole" {
    const long = "0123456789012345678901234567890123456789012345678901234567890123456789";
    begin();
    defer end();
    record("{s: >100}|{s}\n", .{ "ab", long });
    drained_len = 0;
    flushTo(collect);
    try testing.expectEqualStrings("                                                                                                  ab|" ++ long ++ "\n", drained[0..drained_len]);
}
