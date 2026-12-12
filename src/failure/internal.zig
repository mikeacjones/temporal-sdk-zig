//! The failure helpers the SDK's worker, workflow runtime, activities and Nexus handlers
//! share, and users don't call: copying an application failure and its cause chain out of
//! the caller's memory, and capturing and printing error return traces. `failure.zig`
//! imports this file without `pub`, and src/temporal.zig doesn't re-export it, so none of
//! it is part of `temporal.failure`.

const std = @import("std");
const failure = @import("../failure.zig");
const converter = @import("../converter.zig");
const Allocator = std.mem.Allocator;
const Failure = failure.Failure;
const Application = failure.Application;

/// `a` with its details list and cause chain copied into `arena`, for a function that stores
/// `a` past its return (`ctx.fail`, `nexus.Context.handlerError`) before
/// `failure.application` turns it into a failure: both are often built on the caller's
/// stack. The chain is copied whole (`copyChain`); `a`'s own strings and the details' payload
/// data are not copied.
pub fn keep(arena: Allocator, a: Application) error{OutOfMemory}!Application {
    var kept = a;
    kept.details = try arena.dupe(converter.Payload, a.details);
    kept.cause = try copyChain(arena, a.cause);
    return kept;
}

/// A deep copy of the cause chain `cause` in `arena`, strings and payloads included. Null
/// stays null. Walks the chain in a loop, one failure at a time, so its stack use doesn't
/// grow with the chain's length: it runs on workflow coroutine stacks (`ctx.fail`).
pub fn copyChain(arena: Allocator, cause: ?*const Failure) error{OutOfMemory}!?*const Failure {
    const first = cause orelse return null;
    var head: ?*Failure = null;
    var tail: *?*Failure = &head;
    var it: ?*const Failure = first;
    while (it) |f| : (it = f.cause) {
        var node = f.*;
        // Copied below, iteratively: the generated dupe would recurse down the chain.
        node.cause = null;
        const copy = try arena.create(Failure);
        copy.* = try node.dupe(arena);
        tail.* = copy;
        tail = &copy.cause;
    }
    return head;
}

// ---------------------------------------------------------------- stack traces

/// `failure.addressesText` for the frames of the error return trace `trace`: empty when
/// `trace` is null, in a build without error return tracing.
pub fn traceText(arena: Allocator, trace: ?*const std.builtin.StackTrace) error{OutOfMemory}![]const u8 {
    const t = trace orelse return "";
    return failure.addressesText(arena, t.instruction_addresses[0..@min(t.instruction_addresses.len, t.index)]);
}

/// Starts an empty error return trace for one call into user code on a thread whose trace
/// may already hold frames: a pooled thread keeps its trace from one task to the next, so
/// without this an activity's trace would start with frames of whatever failed on the
/// thread before (or have no room left for its own, as frames past the trace's capacity are
/// dropped). `end` puts the thread's trace back as it was. A no-op without error return
/// tracing.
pub const TraceScope = struct {
    trace: ?*std.builtin.StackTrace,
    index: usize = 0,
    saved: [max_saved]usize = undefined,

    const max_saved = 64;

    pub fn begin(trace: ?*std.builtin.StackTrace) TraceScope {
        var s: TraceScope = .{ .trace = trace };
        const t = trace orelse return s;
        s.index = t.index;
        const n = @min(t.instruction_addresses.len, max_saved);
        @memcpy(s.saved[0..n], t.instruction_addresses[0..n]);
        t.index = 0;
        return s;
    }

    pub fn end(s: *const TraceScope) void {
        const t = s.trace orelse return;
        const n = @min(t.instruction_addresses.len, max_saved);
        @memcpy(t.instruction_addresses[0..n], s.saved[0..n]);
        t.index = s.index;
    }
};

/// The return addresses of the current error return trace, copied into `arena`, or empty
/// when the build has no error return tracing. Call it where the error is caught, before
/// anything else returns an error.
pub fn captureTrace(arena: Allocator, trace: ?*const std.builtin.StackTrace) error{OutOfMemory}![]const usize {
    const t = trace orelse return &.{};
    return arena.dupe(usize, t.instruction_addresses[0..@min(t.instruction_addresses.len, t.index)]);
}
// ---------------------------------------------------------------- tests

const testing = std.testing;

test "copyChain copies a cause chain, so changing the original afterwards changes nothing" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var root = try failure.application(a, .{ .message = "card declined", .type = "Declined" });
    const middle = try failure.application(a, .{ .message = "charge failed", .cause = &root });

    const copy = (try copyChain(a, &middle)).?;
    root.message = "changed";
    try testing.expectEqualStrings("charge failed", copy.message);
    try testing.expectEqualStrings("card declined", copy.cause.?.message);
    try testing.expectEqual(null, try copyChain(a, null));
}

fn traceLeaf() error{Leaf}!void {
    return error.Leaf;
}

fn traceMiddle() error{Leaf}!void {
    try traceLeaf();
}

test "traceText names the source of each frame of an error return trace, or is empty without one" {
    traceMiddle() catch {
        const text = try traceText(testing.allocator, @errorReturnTrace());
        defer testing.allocator.free(text);
        if (@errorReturnTrace() == null) {
            try testing.expectEqualStrings("", text);
        } else {
            try testing.expect(std.mem.indexOf(u8, text, "internal.zig:") != null);
            try testing.expect(std.mem.indexOf(u8, text, "traceLeaf") != null);
            try testing.expect(isSourceFrameLines(text));
        }
    };
    try testing.expectEqualStrings("", try traceText(testing.allocator, null));
}

/// Whether every line of `text` is a source frame as `failure.addressesText` prints it,
/// `<file>:<line>:<col>: in <name>`, and so not a raw address such as std's trace printers
/// write (`<file>:<line>:<col>: 0x<addr> in <name> (<module>)`, or `0x<addr> in ??? (???)`
/// without a source location). It parses from the right of each line, so it ignores what the
/// file path holds: a checkout path may itself contain "0x", or a drive letter's colon.
fn isSourceFrameLines(text: []const u8) bool {
    if (text.len == 0) return true;
    if (text[text.len - 1] != '\n') return false;
    var lines = std.mem.splitScalar(u8, text[0 .. text.len - 1], '\n');
    while (lines.next()) |line| {
        const sep = std.mem.lastIndexOf(u8, line, ": in ") orelse return false;
        const name = line[sep + ": in ".len ..];
        // A symbol name never looks like an address; std prints an unknown one as "???".
        if (name.len == 0 or std.mem.startsWith(u8, name, "0x")) return false;
        const loc = line[0..sep];
        const col_colon = std.mem.lastIndexOfScalar(u8, loc, ':') orelse return false;
        if (!isDecimal(loc[col_colon + 1 ..])) return false;
        const line_colon = std.mem.lastIndexOfScalar(u8, loc[0..col_colon], ':') orelse return false;
        if (line_colon == 0 or !isDecimal(loc[line_colon + 1 .. col_colon])) return false;
    }
    return true;
}

fn isDecimal(digits: []const u8) bool {
    if (digits.len == 0) return false;
    for (digits) |c| if (!std.ascii.isDigit(c)) return false;
    return true;
}

test "the source frame check accepts a path containing 0x and refuses a raw address" {
    try testing.expect(isSourceFrameLines(""));
    try testing.expect(isSourceFrameLines("/tmp/0xcheck/src/failure.zig:862:5: in failure.traceLeaf\n" ++
        "/tmp/0xcheck/src/failure.zig:866:5: in failure.traceMiddle\n"));
    try testing.expect(isSourceFrameLines("C:\\0x1f\\src\\failure.zig:1:2: in main\n"));

    const raw = [_][]const u8{
        // std's own trace line, which carries the address beside the location.
        "/tmp/0xcheck/src/failure.zig:862:5: 0x100a3f4c8 in traceLeaf (test)\n",
        // An address with no source location.
        "0x100a3f4c8 in ??? (???)\n",
        "0x100a3f4c8\n",
        "/src/failure.zig:862:5: in 0x100a3f4c8\n",
        "/src/failure.zig:0x1f:5: in traceLeaf\n",
        "/src/failure.zig:862:5: in traceLeaf",
    };
    for (raw) |text| try testing.expect(!isSourceFrameLines(text));
}
/// Its body is its own: in release builds the linker folds functions with identical code
/// into one, and the frame would then name another.
noinline fn scopeLeaf(n: u32) error{Scoped}!u32 {
    if (n > 3) return error.Scoped;
    return n * 7 + 1;
}

test "TraceScope gives a call an empty trace, even after the thread's trace filled up, and restores it" {
    const t = @errorReturnTrace() orelse return; // no error return tracing in this build
    const before_index = t.index;
    // As a pooled thread whose earlier tasks failed: the trace is full.
    t.index = t.instruction_addresses.len + 5;
    const marker = t.instruction_addresses[0];
    {
        const scope: TraceScope = .begin(t);
        defer scope.end();
        try testing.expectEqual(0, t.index);
        _ = scopeLeaf(5) catch {
            const text = try traceText(testing.allocator, t);
            defer testing.allocator.free(text);
            try testing.expect(std.mem.indexOf(u8, text, "scopeLeaf") != null);
            try testing.expect(t.index <= 2);
        };
    }
    try testing.expectEqual(t.instruction_addresses.len + 5, t.index);
    try testing.expectEqual(marker, t.instruction_addresses[0]);
    t.index = before_index;
}
