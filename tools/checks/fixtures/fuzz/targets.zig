const std = @import("std");

test "fuzz crashes" {
    try std.testing.fuzz({}, crashes, .{});
}

fn crashes(_: void, smith: *std.testing.Smith) !void {
    var buffer: [16]u8 = undefined;
    if (smith.slice(&buffer) != 0) @panic("non-empty input");
}

test "fuzz clean" {
    try std.testing.fuzz({}, clean, .{});
}

fn clean(_: void, smith: *std.testing.Smith) !void {
    var buffer: [16]u8 = undefined;
    const data = buffer[0..smith.slice(&buffer)];
    const copy = try std.testing.allocator.dupe(u8, data);
    defer std.testing.allocator.free(copy);
    try std.testing.expectEqualSlices(u8, data, copy);
}

// One corpus input whose slice is non-empty, so the warm-up's replay of the corpus hangs.
test "fuzz hangs_on_corpus" {
    try std.testing.fuzz({}, hangsOnCorpus, .{ .corpus = &.{"\x04\x00\x00\x00hang"} });
}

fn hangsOnCorpus(_: void, smith: *std.testing.Smith) !void {
    var buffer: [16]u8 = undefined;
    if (smith.slice(&buffer) != 0) {
        while (true) std.atomic.spinLoopHint();
    }
}

/// The number of inputs this process has run. The warm-up (--fuzz=1) stays below the
/// threshold, so only the timed run hangs.
var hangs_late_calls: u32 = 0;

test "fuzz hangs_late" {
    try std.testing.fuzz({}, hangsLate, .{});
}

fn hangsLate(_: void, smith: *std.testing.Smith) !void {
    var buffer: [16]u8 = undefined;
    hangs_late_calls +|= 1;
    if (smith.slice(&buffer) != 0 and hangs_late_calls > 5000) {
        while (true) std.atomic.spinLoopHint();
    }
}

// The same corpus entry as hangs_on_corpus, but a loop only in a fuzzing build, so the
// plain test run passes and the warm-up's fuzzer hangs on the entry.
test "fuzz hangs_when_fuzzed" {
    try std.testing.fuzz({}, hangsWhenFuzzed, .{ .corpus = &.{"\x04\x00\x00\x00hang"} });
}

fn hangsWhenFuzzed(_: void, smith: *std.testing.Smith) !void {
    var buffer: [16]u8 = undefined;
    if (smith.slice(&buffer) != 0 and @import("builtin").fuzz) {
        while (true) std.atomic.spinLoopHint();
    }
}

// Never fuzzed in the timed run: the fixture's build stops that run before the test starts.
test "fuzz never_starts" {
    try std.testing.fuzz({}, neverStarts, .{});
}

fn neverStarts(_: void, smith: *std.testing.Smith) !void {
    var buffer: [16]u8 = undefined;
    _ = smith.slice(&buffer);
}
