//! Internal: not reachable from `@import("temporal")`. The lock of a debug-info reader, for
//! tests that hold it the way a slow first read does.
//!
//! Under this project's test runner `std.debug.SelfInfo` is the hang report's forwarding
//! wrapper (tools/test_runner/hang_report.zig), and std's reader, with its lock, is the
//! wrapper's `target`; under Zig's own runner (`zig build tsan`) it is std's reader itself.
//! This file is the one place that tells the two apart.

const std = @import("std");
const builtin = @import("builtin");
const testing = std.testing;

/// std's debug-info reader type for this target: the `target` field's type when the project's
/// test runner has installed its forwarding wrapper (tools/test_runner/hang_report.zig) as
/// `std.debug.SelfInfo`, else `std.debug.SelfInfo` itself. `void` where std has no reader.
pub const Reader: type = if (std.debug.SelfInfo != void and @hasField(std.debug.SelfInfo, "target"))
    @FieldType(std.debug.SelfInfo, "target")
else
    std.debug.SelfInfo;

/// Whether a test can hold a reader's lock here: a Debug build, `std.debug.sys_can_stack_trace`,
/// a reader for this target (`Reader != void`), and a reader whose lock is an `Io.Mutex` field
/// named `mutex` (the Mach-O reader; the ELF reader has `rwlock`, so this is false on Linux).
pub const holdable: bool = builtin.mode == .debug and std.debug.sys_can_stack_trace and
    Reader != void and @hasField(Reader, "mutex");

/// The lock of the reader `si`, through the wrapper when it is installed. `@compileError`
/// where `holdable` is false, so call it only from code reached under `if (comptime holdable)`
/// or after a comptime `!holdable` skip.
pub fn mutex(si: *std.debug.SelfInfo) *std.Io.Mutex {
    if (comptime !holdable) {
        @compileError("debug_info_lock: no holdable reader lock on this target; check `holdable` first");
    }
    return if (@hasField(std.debug.SelfInfo, "target")) &si.target.mutex else &si.mutex;
}

/// The lock of std's own process-wide reader, the instance `std.debug.getSelfDebugInfo()`
/// returns and std's trace printers and Debug stack captures lock. Same `holdable` rule.
pub fn stdMutex() *std.Io.Mutex {
    if (comptime !holdable) {
        @compileError("debug_info_lock: no holdable reader lock on this target; check `holdable` first");
    }
    // With `holdable` true `SelfInfo` is not `void`, and `error.UnsupportedTarget`, its only
    // error, is returned only for `void`.
    return mutex(std.debug.getSelfDebugInfo() catch unreachable);
}

test "std's debug info reader lock is holdable on macOS Debug and is the mutex of the reader getSelfDebugInfo returns" {
    // A runner change that hides the lock again breaks the build here instead of turning the
    // tests that hold it into silent skips.
    comptime {
        if (builtin.mode == .debug and builtin.os.tag.isDarwin()) std.debug.assert(holdable);
    }
    if (comptime !holdable) return;
    comptime std.debug.assert(Reader == std.debug.TargetInfo(builtin.os.tag, builtin.cpu.arch));

    const si = try std.debug.getSelfDebugInfo();
    const m = stdMutex();
    try testing.expectEqual(@as(*std.Io.Mutex, if (@hasField(std.debug.SelfInfo, "target")) &si.target.mutex else &si.mutex), m);
    try testing.expect(@intFromPtr(m) >= @intFromPtr(si));
    try testing.expect(@intFromPtr(m) < @intFromPtr(si) + @sizeOf(std.debug.SelfInfo));

    m.lockUncancelable(testing.io);
    m.unlock(testing.io);
}
