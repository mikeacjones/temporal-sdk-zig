//! A test that logs and then never ends, for the "check hang report shows the hanging test's log
//! lines" case: the report must show the line the test logged before it hung, and the waiting
//! function. The check kills the process.

const std = @import("std");

test "logs and then waits forever on an event nothing sets" {
    std.log.warn("h-line", .{});
    try waitsAfterLogging();
}

noinline fn waitsAfterLogging() !void {
    var event: std.Io.Event = .unset;
    try event.wait(std.testing.io);
}
