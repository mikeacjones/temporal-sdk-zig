//! Three tests, run in this order, for the "check test runner reports only the failing test's
//! log lines and trace" case (tools/checks/test_runner_output.zig): the report of 'b fails'
//! must show its own log line and the frame of failHelperB, and neither the other tests' log
//! lines nor the frames of the error that 'a skips' caught before it skipped.

const std = @import("std");

noinline fn startA() !void {
    return error.FileNotFound;
}

noinline fn skipHelperA() !void {
    startA() catch return error.SkipZigTest;
}

test "a skips" {
    std.log.warn("a-line", .{});
    try skipHelperA();
}

test "c passes after a handled error" {
    std.log.warn("c-line", .{});
    startA() catch {};
}

noinline fn failHelperB() !void {
    return error.Fixture;
}

test "b fails" {
    std.log.warn("b-line", .{});
    try failHelperB();
}
