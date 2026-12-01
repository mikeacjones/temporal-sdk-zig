//! A test that logs and then stores to an unmapped address, for the "check test runner shows a
//! crashing test's log lines" case (tools/checks/test_runner_output.zig): std's SIGSEGV/SIGBUS
//! handler runs, and the test's log line must reach stderr.

const std = @import("std");

/// Runtime-known, so the compiler cannot reject the store as a null dereference.
var unmapped_address: usize = 16;

test "logs and then crashes with a fatal signal" {
    std.log.warn("s-line", .{});
    const pointer: *volatile u8 = @ptrFromInt(unmapped_address);
    pointer.* = 1;
}
