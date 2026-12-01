//! A test that logs and then panics, for the "check test runner shows a panicking test's log
//! lines" case (tools/checks/test_runner_output.zig): its log line must reach stderr.

const std = @import("std");

test "logs and then panics" {
    std.log.warn("p-line", .{});
    @panic("the panics fixture panicked");
}
