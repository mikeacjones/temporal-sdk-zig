//! A test that logs and then aborts, for the "check test runner shows an aborting test's log
//! lines" case (tools/checks/test_runner_output.zig): the runner's SIGABRT handler runs, and the
//! test's log line must reach stderr.

const std = @import("std");

test "logs and then aborts" {
    std.log.warn("x-line", .{});
    std.process.abort();
}
