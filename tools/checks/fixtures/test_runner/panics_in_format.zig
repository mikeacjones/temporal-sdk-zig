//! A test whose log record's format method panics after it wrote some bytes, for the "check test
//! runner shows the record a panicking format method had begun" case
//! (tools/checks/test_runner_output.zig): the bytes the record had written must reach stderr.

const std = @import("std");

const Panics = struct {
    pub fn format(_: Panics, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.writeAll("partial-");
        @panic("the format fixture panicked");
    }
};

test "panics while a log record is formatted" {
    std.log.warn("f-line {f}", .{Panics{}});
}
