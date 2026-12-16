//! test-runner-output-check <fails|crashes> <tests> [--has=<text>]... [--lacks=<text>]... -- <program> [<argument>...]
//!
//! Runs a test binary built with the project's runner (tools/test_runner/main.zig) the way
//! the build runner does, with `--listen=-` after the given arguments: it asks over the
//! build runner's protocol (std.zig.Client and std.zig.Server messages) to run the tests at
//! indexes 0 to <tests> - 1, in order, and then to exit, and reads the program's stdout and
//! stderr to their end.
//!
//! `fails`: a `test_results` arrived for every test, the last has status fail and none before
//! it has. `crashes`: a result arrived for every test but the last, none for the last, and a
//! signal other than SIGKILL (which the check itself sends once the output ends) ended the
//! program. Then every `--has` text must be in the program's stderr and no
//! `--lacks` text may be.
//!
//! Exit 0: all held. Exit 1: one line naming the problem, then the captured stderr, also
//! when the program could not be run or did not end within 60 s. Exit 2: usage.

const std = @import("std");
const Io = std.Io;
const InMessage = std.zig.Server.Message;
const OutMessage = std.zig.Client.Message;

const usage_text = "test-runner-output-check: usage: test-runner-output-check <fails|crashes> <tests> [--has=<text>]... [--lacks=<text>]... -- <program> [<argument>...]\n";

/// How long the program may take to run the tests, answer and end.
const within_seconds = 60;

/// The most tests one run asks for.
const max_tests = 64;

const Outcome = enum { fails, crashes };

const Args = struct {
    outcome: Outcome,
    tests: u32,
    has: []const []const u8,
    lacks: []const []const u8,
    argv: []const []const u8,
};

/// Parses the arguments after the program name, or returns error.Usage. The texts are
/// collected into `has` and `lacks`, which must each have room for every argument.
fn parseArgs(args: []const []const u8, has: [][]const u8, lacks: [][]const u8) error{Usage}!Args {
    if (args.len < 2) return error.Usage;
    const outcome = std.meta.stringToEnum(Outcome, args[0]) orelse return error.Usage;
    const tests = std.fmt.parseUnsigned(u32, args[1], 10) catch return error.Usage;
    if (tests == 0 or tests > max_tests) return error.Usage;
    var has_len: usize = 0;
    var lacks_len: usize = 0;
    for (args[2..], 2..) |arg, i| {
        if (std.mem.eql(u8, arg, "--")) {
            const argv = args[i + 1 ..];
            if (argv.len == 0 or has_len + lacks_len == 0) return error.Usage;
            return .{ .outcome = outcome, .tests = tests, .has = has[0..has_len], .lacks = lacks[0..lacks_len], .argv = argv };
        }
        if (std.mem.startsWith(u8, arg, "--has=")) {
            const text = arg["--has=".len..];
            if (text.len == 0 or has_len == has.len) return error.Usage;
            has[has_len] = text;
            has_len += 1;
        } else if (std.mem.startsWith(u8, arg, "--lacks=")) {
            const text = arg["--lacks=".len..];
            if (text.len == 0 or lacks_len == lacks.len) return error.Usage;
            lacks[lacks_len] = text;
            lacks_len += 1;
        } else return error.Usage;
    }
    return error.Usage;
}

const request_len = @sizeOf(OutMessage.Header) + @sizeOf(u32);

/// The requests: run tests 0 to `tests` - 1, then exit. `buffer` holds at least
/// `requestsLen(tests)` bytes.
fn requests(buffer: []u8, tests: u32) []const u8 {
    var w: Io.Writer = .fixed(buffer);
    for (0..tests) |i| {
        w.writeStruct(OutMessage.Header{ .tag = .run_test, .bytes_len = @sizeOf(u32) }, .little) catch unreachable;
        w.writeInt(u32, @intCast(i), .little) catch unreachable;
    }
    w.writeStruct(OutMessage.Header{ .tag = .exit, .bytes_len = 0 }, .little) catch unreachable;
    return w.buffered();
}

fn requestsLen(tests: u32) usize {
    return tests * request_len + @sizeOf(OutMessage.Header);
}

/// The `test_results` messages among the runner's messages on stdout, in order, up to
/// `results.len`. A message cut short ends the list.
fn testResults(stdout: []const u8, results: []InMessage.TestResults) []const InMessage.TestResults {
    var r: Io.Reader = .fixed(stdout);
    var count: usize = 0;
    while (count < results.len) {
        const header = r.takeStruct(InMessage.Header, .little) catch break;
        if (header.tag == .test_results) {
            if (header.bytes_len != @sizeOf(InMessage.TestResults)) break;
            results[count] = r.takeStruct(InMessage.TestResults, .little) catch break;
            count += 1;
        } else r.discardAll(header.bytes_len) catch break;
    }
    return results[0..count];
}

/// What is wrong with the results for `outcome`, or null when they are as expected.
/// `signaled` tells whether a signal ended the program.
fn resultProblem(w: *Io.Writer, outcome: Outcome, tests: u32, results: []const InMessage.TestResults, signaled: bool) ?[]const u8 {
    const expected_count = switch (outcome) {
        .fails => tests,
        .crashes => tests - 1,
    };
    for (results, 0..) |result, i| {
        if (result.index != i) return problem(w, "sent a result for test {d} where test {d}'s was due", .{ result.index, i });
        if (i + 1 < tests and result.flags.status == .fail) return problem(w, "reported test {d} as failed, before the last", .{i});
    }
    if (results.len < expected_count) return problem(w, "sent results for {d} of the first {d} tests", .{ results.len, expected_count });
    switch (outcome) {
        .fails => {
            const last = results[tests - 1];
            if (last.flags.status != .fail) return problem(w, "reported the last test as {t}, not fail", .{last.flags.status});
        },
        .crashes => {
            if (results.len > expected_count) return problem(w, "sent a result for the last test, which should have crashed", .{});
            if (!signaled) return problem(w, "was not ended by a signal", .{});
        },
    }
    return null;
}

fn problem(w: *Io.Writer, comptime format: []const u8, args: anytype) []const u8 {
    w.print(format, args) catch {
        // fixed buffer full; return the formatted prefix
    };
    return w.buffered();
}

/// The first `has` text that `output` does not contain, or the first `lacks` text it does.
fn textProblem(w: *Io.Writer, output: []const u8, has: []const []const u8, lacks: []const []const u8) ?[]const u8 {
    for (has) |text| {
        if (std.mem.find(u8, output, text) == null) return problem(w, "printed no '{s}'", .{text});
    }
    for (lacks) |text| {
        if (std.mem.find(u8, output, text) != null) return problem(w, "printed '{s}'", .{text});
    }
    return null;
}

pub fn main(init: std.process.Init) void {
    const arena = init.arena.allocator();
    const all = init.minimal.args.toSlice(arena) catch {
        std.debug.print("test-runner-output-check: cannot read the arguments\n", .{});
        std.process.exit(1);
    };
    const rest = if (all.len > 0) all[1..] else all;
    const has = arena.alloc([]const u8, rest.len) catch {
        std.debug.print("test-runner-output-check: out of memory\n", .{});
        std.process.exit(1);
    };
    const lacks = arena.alloc([]const u8, rest.len) catch {
        std.debug.print("test-runner-output-check: out of memory\n", .{});
        std.process.exit(1);
    };
    const args = parseArgs(rest, has, lacks) catch {
        std.debug.print(usage_text, .{});
        std.process.exit(2);
    };
    std.process.exit(check(init.io, arena, args));
}

fn check(io: Io, arena: std.mem.Allocator, args: Args) u8 {
    const program = args.argv[0];
    const argv = std.mem.concat(arena, []const u8, &.{ args.argv, &.{"--listen=-"} }) catch {
        std.debug.print("test-runner-output-check: out of memory\n", .{});
        return 1;
    };
    var child = std.process.spawn(io, .{
        .argv = argv,
        .stdin = .pipe,
        .stdout = .pipe,
        .stderr = .pipe,
    }) catch |err| {
        std.debug.print("test-runner-output-check: cannot start {s}: {t}\n", .{ program, err });
        return 1;
    };
    // SIGKILL first, to the child this handle owns (not yet reaped, so its pid cannot have been
    // reused): kill sends SIGTERM and then waits, and the wait must not depend on the program.
    defer if (child.id) |pid| {
        std.posix.kill(pid, .KILL) catch {
            // child may have already exited
        };
        child.kill(io);
    };

    // At most max_tests requests of 12 bytes, well within a pipe's buffer: the write does not
    // wait on the program.
    var request_buffer: [max_tests * request_len + @sizeOf(OutMessage.Header)]u8 = undefined;
    const bytes = requests(&request_buffer, args.tests);
    const sent = child.stdin.?.writeStreamingAll(io, bytes);
    child.stdin.?.close(io);
    child.stdin = null;
    sent catch |err| switch (err) {
        // A program that crashes on its first test may close stdin before the write ends.
        error.BrokenPipe => {},
        else => {
            std.debug.print("test-runner-output-check: cannot write to {s}: {t}\n", .{ program, err });
            return 1;
        },
    };

    var buffer: Io.File.MultiReader.Buffer(2) = undefined;
    var reader: Io.File.MultiReader = undefined;
    reader.init(arena, io, buffer.toStreams(), &.{ child.stdout.?, child.stderr.? });
    defer reader.deinit();
    const stdout = reader.reader(0);
    const stderr = reader.reader(1);

    const within: Io.Timeout = (Io.Timeout{ .duration = .{ .raw = .fromSeconds(within_seconds), .clock = .awake } }).toDeadline(io);
    reader.fillRemaining(within) catch |err| switch (err) {
        error.Timeout => return fail(program, stderr.buffered(), "did not end within {d}s", .{within_seconds}),
        else => |e| return fail(program, stderr.buffered(), "cannot read its output: {t}", .{e}),
    };
    reader.checkAnyError() catch |err| return fail(program, stderr.buffered(), "cannot read its output: {t}", .{err});

    // Both pipes are at their end: the program has exited or is exiting. Reap it to learn how.
    // SIGKILL is the one `stop` sends, so it does not count as the program's own crash.
    const term = stop(io, &child);
    const signaled = term == .signal and term.signal != .KILL;

    var results_buffer: [max_tests]InMessage.TestResults = undefined;
    const results = testResults(stdout.buffered(), results_buffer[0..args.tests]);
    var problem_buffer: [512]u8 = undefined;
    var w: Io.Writer = .fixed(&problem_buffer);
    if (resultProblem(&w, args.outcome, args.tests, results, signaled)) |text|
        return fail(program, stderr.buffered(), "{s} ({f})", .{ text, term });
    if (textProblem(&w, stderr.buffered(), args.has, args.lacks)) |text|
        return fail(program, stderr.buffered(), "{s}", .{text});
    return 0;
}

/// The program closed its output: it has exited or is exiting. Reaps it and returns how it
/// ended. A program that closed both pipes and goes on running is killed, and shows as SIGKILL.
fn stop(io: Io, child: *std.process.Child) std.process.Child.Term {
    const pid = child.id orelse return .{ .unknown = 0 };
    std.posix.kill(pid, .KILL) catch {
        // child may have already exited
    };
    return child.wait(io) catch .{ .unknown = 0 };
}

fn fail(program: []const u8, output: []const u8, comptime format: []const u8, args: anytype) u8 {
    std.debug.print("test-runner-output-check: {s} " ++ format ++ "\n--- stderr of {s} ---\n{s}", .{program} ++ args ++ .{ program, output });
    return 1;
}

fn parseForTest(args: []const []const u8) error{Usage}!Args {
    const S = struct {
        var has: [8][]const u8 = undefined;
        var lacks: [8][]const u8 = undefined;
    };
    return parseArgs(args, &S.has, &S.lacks);
}

test "parseArgs splits the outcome, the count, the texts and the command" {
    const args = try parseForTest(&.{ "fails", "3", "--has=b-line", "--lacks=a-line", "--has=in failHelperB (", "--", "./fixture", "--hang-report=0" });
    try std.testing.expectEqual(Outcome.fails, args.outcome);
    try std.testing.expectEqual(@as(u32, 3), args.tests);
    try std.testing.expectEqual(@as(usize, 2), args.has.len);
    try std.testing.expectEqualStrings("b-line", args.has[0]);
    try std.testing.expectEqualStrings("in failHelperB (", args.has[1]);
    try std.testing.expectEqual(@as(usize, 1), args.lacks.len);
    try std.testing.expectEqualStrings("a-line", args.lacks[0]);
    try std.testing.expectEqual(@as(usize, 2), args.argv.len);
    try std.testing.expectEqualStrings("./fixture", args.argv[0]);

    const crash = try parseForTest(&.{ "crashes", "1", "--lacks=x", "--", "prog", "--", "y" });
    try std.testing.expectEqual(Outcome.crashes, crash.outcome);
    try std.testing.expectEqual(@as(usize, 0), crash.has.len);
    try std.testing.expectEqual(@as(usize, 3), crash.argv.len);
}

test "parseArgs rejects a missing or bad part" {
    const bad = [_][]const []const u8{
        &.{},
        &.{"fails"},
        &.{ "fails", "1", "--", "prog" },
        &.{ "fails", "1", "--has=x", "--" },
        &.{ "fails", "1", "--has=x", "prog" },
        &.{ "hangs", "1", "--has=x", "--", "prog" },
        &.{ "fails", "0", "--has=x", "--", "prog" },
        &.{ "fails", "one", "--has=x", "--", "prog" },
        &.{ "fails", "-1", "--has=x", "--", "prog" },
        &.{ "fails", "65", "--has=x", "--", "prog" },
        &.{ "fails", "1", "--has=", "--", "prog" },
        &.{ "fails", "1", "--lacks=", "--", "prog" },
        &.{ "fails", "1", "--has=x", "text", "--", "prog" },
    };
    for (bad) |args| try std.testing.expectError(error.Usage, parseForTest(args));
}

test "requests asks to run each test in order and then to exit" {
    var buffer: [max_tests * request_len + @sizeOf(OutMessage.Header)]u8 = undefined;
    const bytes = requests(&buffer, 3);
    try std.testing.expectEqual(requestsLen(3), bytes.len);
    var r: Io.Reader = .fixed(bytes);
    for (0..3) |i| {
        const run = try r.takeStruct(OutMessage.Header, .little);
        try std.testing.expectEqual(OutMessage.Tag.run_test, run.tag);
        try std.testing.expectEqual(@as(u32, 4), run.bytes_len);
        try std.testing.expectEqual(@as(u32, @intCast(i)), try r.takeInt(u32, .little));
    }
    const exit = try r.takeStruct(OutMessage.Header, .little);
    try std.testing.expectEqual(OutMessage.Tag.exit, exit.tag);
    try std.testing.expectEqual(@as(u32, 0), exit.bytes_len);
    try std.testing.expectEqual(@as(usize, 0), r.bufferedLen());
}

fn writeResult(w: *Io.Writer, index: u32, status: InMessage.TestResults.Status) !void {
    try w.writeStruct(InMessage.Header{ .tag = .test_started, .bytes_len = 0 }, .little);
    try w.writeStruct(InMessage.Header{ .tag = .test_results, .bytes_len = @sizeOf(InMessage.TestResults) }, .little);
    try w.writeStruct(InMessage.TestResults{ .index = index, .flags = .{ .status = status, .fuzz = false, .log_err_count = 0, .leak_count = 0 } }, .little);
}

test "testResults skips other messages and reads every result" {
    var bytes: [256]u8 = undefined;
    var w: Io.Writer = .fixed(&bytes);
    try w.writeStruct(InMessage.Header{ .tag = .zig_version, .bytes_len = 6 }, .little);
    try w.writeAll("0.17.1");
    try writeResult(&w, 0, .skip);
    try writeResult(&w, 1, .pass);
    try writeResult(&w, 2, .fail);
    var results: [3]InMessage.TestResults = undefined;
    const all = testResults(w.buffered(), &results);
    try std.testing.expectEqual(@as(usize, 3), all.len);
    try std.testing.expectEqual(InMessage.TestResults.Status.skip, all[0].flags.status);
    try std.testing.expectEqual(InMessage.TestResults.Status.fail, all[2].flags.status);
    // Cut short: the last result is not read.
    try std.testing.expectEqual(@as(usize, 2), testResults(w.buffered()[0 .. w.end - 1], &results).len);
    try std.testing.expectEqual(@as(usize, 0), testResults(w.buffered()[0..14], &results).len);
    // No more than asked for.
    try std.testing.expectEqual(@as(usize, 1), testResults(w.buffered(), results[0..1]).len);
}

test "resultProblem accepts a failing last test and a crashing last test" {
    const ok: InMessage.TestResults.Flags = .{ .status = .pass, .fuzz = false, .log_err_count = 0, .leak_count = 0 };
    var failed = ok;
    failed.status = .fail;
    const fails = [_]InMessage.TestResults{ .{ .index = 0, .flags = ok }, .{ .index = 1, .flags = failed } };
    var buffer: [256]u8 = undefined;
    var w: Io.Writer = .fixed(&buffer);
    try std.testing.expectEqual(null, resultProblem(&w, .fails, 2, &fails, false));
    try std.testing.expectEqual(null, resultProblem(&w, .crashes, 2, fails[0..1], true));
    try std.testing.expectEqual(null, resultProblem(&w, .crashes, 1, &.{}, true));

    try std.testing.expectEqualStrings("reported the last test as pass, not fail", resultProblem(&w, .fails, 1, fails[0..1], false).?);
    w.end = 0;
    try std.testing.expectEqualStrings("sent results for 1 of the first 2 tests", resultProblem(&w, .fails, 2, fails[0..1], false).?);
    w.end = 0;
    try std.testing.expectEqualStrings("reported test 0 as failed, before the last", resultProblem(&w, .fails, 2, &.{ .{ .index = 0, .flags = failed }, fails[1] }, false).?);
    w.end = 0;
    try std.testing.expectEqualStrings("sent a result for test 1 where test 0's was due", resultProblem(&w, .fails, 2, &.{ fails[1], fails[1] }, false).?);
    w.end = 0;
    try std.testing.expectEqualStrings("was not ended by a signal", resultProblem(&w, .crashes, 1, &.{}, false).?);
    w.end = 0;
    try std.testing.expectEqualStrings("sent a result for the last test, which should have crashed", resultProblem(&w, .crashes, 2, &fails, true).?);
}

test "textProblem names the first missing or present text" {
    var buffer: [256]u8 = undefined;
    var w: Io.Writer = .fixed(&buffer);
    const output = "[fixture] (warn): b-line\nin failHelperB (\n";
    try std.testing.expectEqual(null, textProblem(&w, output, &.{ "b-line", "in failHelperB (" }, &.{"a-line"}));
    try std.testing.expectEqualStrings("printed no 'c-line'", textProblem(&w, output, &.{"c-line"}, &.{}).?);
    w.end = 0;
    try std.testing.expectEqualStrings("printed 'b-line'", textProblem(&w, output, &.{}, &.{"b-line"}).?);
}
