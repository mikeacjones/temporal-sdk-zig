//! test-failure-name-check <expected text> -- <program> [<argument>...]
//!
//! Runs a test binary built with the project's runner (tools/test_runner/main.zig) the way
//! the build runner does, with `--listen=-` after the given arguments: it asks over the
//! build runner's protocol (std.zig.Client and std.zig.Server messages) for the first test
//! to run, reads until its `test_results`, and asks the runner to exit. The check passes
//! when the result's status is fail and the program's stderr contains <expected text>, the
//! line that names the failed test's error.
//!
//! Exit 0: both held. Exit 1: one line naming the problem, then the captured stderr, also
//! when the program could not be run or did not answer within 60 s. Exit 2: usage.

const std = @import("std");
const Io = std.Io;
const InMessage = std.zig.Server.Message;
const OutMessage = std.zig.Client.Message;

const usage_text = "test-failure-name-check: usage: test-failure-name-check <expected text> -- <program> [<argument>...]\n";

/// How long the program may take to run the test, answer and exit.
const within_seconds = 60;

const Args = struct {
    expected: []const u8,
    argv: []const []const u8,
};

/// Parses the arguments after the program name, or returns error.Usage.
fn parseArgs(args: []const []const u8) error{Usage}!Args {
    if (args.len < 3) return error.Usage;
    if (args[0].len == 0 or !std.mem.eql(u8, args[1], "--")) return error.Usage;
    return .{ .expected = args[0], .argv = args[2..] };
}

/// The requests: run the first test, then exit.
fn requests() [2 * @sizeOf(OutMessage.Header) + @sizeOf(u32)]u8 {
    var bytes: [2 * @sizeOf(OutMessage.Header) + @sizeOf(u32)]u8 = undefined;
    var w: Io.Writer = .fixed(&bytes);
    w.writeStruct(OutMessage.Header{ .tag = .run_test, .bytes_len = @sizeOf(u32) }, .little) catch unreachable;
    w.writeInt(u32, 0, .little) catch unreachable;
    w.writeStruct(OutMessage.Header{ .tag = .exit, .bytes_len = 0 }, .little) catch unreachable;
    return bytes;
}

/// The first `test_results` message among the runner's messages on stdout, or null when
/// there is none or the messages are cut short.
fn testResults(stdout: []const u8) ?InMessage.TestResults {
    var r: Io.Reader = .fixed(stdout);
    while (true) {
        const header = r.takeStruct(InMessage.Header, .little) catch return null;
        if (header.tag == .test_results) {
            if (header.bytes_len != @sizeOf(InMessage.TestResults)) return null;
            return r.takeStruct(InMessage.TestResults, .little) catch null;
        }
        r.discardAll(header.bytes_len) catch return null;
    }
}

pub fn main(init: std.process.Init) void {
    const arena = init.arena.allocator();
    const all = init.minimal.args.toSlice(arena) catch {
        std.debug.print("test-failure-name-check: cannot read the arguments\n", .{});
        std.process.exit(1);
    };
    const args = parseArgs(if (all.len > 0) all[1..] else all) catch {
        std.debug.print(usage_text, .{});
        std.process.exit(2);
    };
    std.process.exit(check(init.io, arena, args));
}

fn check(io: Io, arena: std.mem.Allocator, args: Args) u8 {
    const program = args.argv[0];
    const argv = std.mem.concat(arena, []const u8, &.{ args.argv, &.{"--listen=-"} }) catch {
        std.debug.print("test-failure-name-check: out of memory\n", .{});
        return 1;
    };
    var child = std.process.spawn(io, .{
        .argv = argv,
        .stdin = .pipe,
        .stdout = .pipe,
        .stderr = .pipe,
    }) catch |err| {
        std.debug.print("test-failure-name-check: cannot start {s}: {t}\n", .{ program, err });
        return 1;
    };
    // SIGKILL first, to the child this handle owns (not yet reaped, so its pid cannot have been
    // reused): kill sends SIGTERM and then waits, and the wait must not depend on the program.
    defer if (child.id) |pid| {
        std.posix.kill(pid, .KILL) catch {};
        child.kill(io);
    };

    // A few bytes, well within a pipe's buffer: the write does not wait on the program.
    const bytes = requests();
    const sent = child.stdin.?.writeStreamingAll(io, &bytes);
    child.stdin.?.close(io);
    child.stdin = null;
    sent catch |err| {
        std.debug.print("test-failure-name-check: cannot write to {s}: {t}\n", .{ program, err });
        return 1;
    };

    var buffer: Io.File.MultiReader.Buffer(2) = undefined;
    var reader: Io.File.MultiReader = undefined;
    reader.init(arena, io, buffer.toStreams(), &.{ child.stdout.?, child.stderr.? });
    defer reader.deinit();
    const stdout = reader.reader(0);
    const stderr = reader.reader(1);

    const within: Io.Timeout = (Io.Timeout{ .duration = .{ .raw = .fromSeconds(within_seconds), .clock = .awake } }).toDeadline(io);
    reader.fillRemaining(within) catch |err| switch (err) {
        error.Timeout => return fail(program, stderr.buffered(), "did not exit within {d}s", .{within_seconds}),
        else => |e| return fail(program, stderr.buffered(), "cannot read its output: {t}", .{e}),
    };
    reader.checkAnyError() catch |err| return fail(program, stderr.buffered(), "cannot read its output: {t}", .{err});

    const result = testResults(stdout.buffered()) orelse
        return fail(program, stderr.buffered(), "sent no test result", .{});
    if (result.flags.status != .fail)
        return fail(program, stderr.buffered(), "reported the test as {t}, not fail", .{result.flags.status});
    if (std.mem.find(u8, stderr.buffered(), args.expected) == null)
        return fail(program, stderr.buffered(), "printed no '{s}'", .{args.expected});
    return 0;
}

fn fail(program: []const u8, output: []const u8, comptime format: []const u8, args: anytype) u8 {
    std.debug.print("test-failure-name-check: {s} " ++ format ++ "\n--- stderr of {s} ---\n{s}", .{program} ++ args ++ .{ program, output });
    return 1;
}

test "parseArgs splits the text and the command" {
    const args = try parseArgs(&.{ "failed with error.X", "--", "./fixture", "--hang-report=0" });
    try std.testing.expectEqualStrings("failed with error.X", args.expected);
    try std.testing.expectEqual(@as(usize, 2), args.argv.len);
    try std.testing.expectEqualStrings("./fixture", args.argv[0]);
}

test "parseArgs rejects a missing or bad part" {
    const bad = [_][]const []const u8{
        &.{},
        &.{"text"},
        &.{ "text", "--" },
        &.{ "text", "prog" },
        &.{ "text", "prog", "arg" },
        &.{ "", "--", "prog" },
    };
    for (bad) |args| try std.testing.expectError(error.Usage, parseArgs(args));
}

test "requests asks to run test 0 and then to exit" {
    const bytes = requests();
    var r: Io.Reader = .fixed(&bytes);
    const run = try r.takeStruct(OutMessage.Header, .little);
    try std.testing.expectEqual(OutMessage.Tag.run_test, run.tag);
    try std.testing.expectEqual(@as(u32, 4), run.bytes_len);
    try std.testing.expectEqual(@as(u32, 0), try r.takeInt(u32, .little));
    const exit = try r.takeStruct(OutMessage.Header, .little);
    try std.testing.expectEqual(OutMessage.Tag.exit, exit.tag);
    try std.testing.expectEqual(@as(u32, 0), exit.bytes_len);
    try std.testing.expectEqual(@as(usize, 0), r.bufferedLen());
}

test "testResults skips other messages and reads the result" {
    var bytes: [128]u8 = undefined;
    var w: Io.Writer = .fixed(&bytes);
    try w.writeStruct(InMessage.Header{ .tag = .zig_version, .bytes_len = 6 }, .little);
    try w.writeAll("0.17.1");
    try w.writeStruct(InMessage.Header{ .tag = .test_started, .bytes_len = 0 }, .little);
    try w.writeStruct(InMessage.Header{ .tag = .test_results, .bytes_len = @sizeOf(InMessage.TestResults) }, .little);
    try w.writeStruct(InMessage.TestResults{ .index = 0, .flags = .{ .status = .fail, .fuzz = false, .log_err_count = 0, .leak_count = 0 } }, .little);
    const result = testResults(w.buffered()).?;
    try std.testing.expectEqual(InMessage.TestResults.Status.fail, result.flags.status);
    // Cut short: no result.
    try std.testing.expectEqual(null, testResults(w.buffered()[0 .. w.end - 1]));
    try std.testing.expectEqual(null, testResults(w.buffered()[0..14]));
}
