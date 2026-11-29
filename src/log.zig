//! Loggers handed to workflow and activity code, and the sinks their messages go to.
//!
//! A call names a message and a struct of key-value fields:
//!
//!     ctx.logger().info("HelloWorld workflow started", .{ .name = name });
//!
//! The fields are rendered as text when the call is made and passed, together with the
//! logger's context fields (workflow ID, run ID, and so on), to a `Sink`. The default sink,
//! `Sink.std_log`, writes them to `std.log` under the `temporal` scope in logfmt style:
//! `HelloWorld workflow started name=Temporal WorkflowType=Workflow WorkflowID=...`.
//!
//! A workflow logger stays silent while the workflow replays history, so each message is
//! logged once, not once per replay (see `worker.Options.log_during_replay`).
//!
//! Set `client.Options.logger` (inherited by every worker on the client) or
//! `worker.Options.logger` to send logs elsewhere. The client's sink also receives sdk-core's
//! own logs (see `client.Options.core_log_level`).
//!
//! The SDK's own lines go to the same sinks. Everything `client.Client` and `worker.Worker`
//! log (connection, option, and RPC failures, poll and shutdown failures, a failing workflow
//! task, and the "Started Worker", "Stopped Worker", and "Worker received a stop signal,
//! shutting down" records) goes to the client's sink, or to the worker's for a worker's
//! lines, and `testing.WorkflowReplayer`'s go to its `Options.logger`. The lifecycle records
//! carry their values as fields; the other lines arrive through `Logger.print` as a finished
//! message. Lines logged before any client or option exists (`client.loadOptions`), and those
//! of propagators, schedules, search attributes, payload converters and codecs, and the test
//! servers, still go to `std.log`.
//!
//! A sink that writes JSON lines:
//!
//!     const JsonLines = struct {
//!         mutex: std.Io.Mutex = .init,
//!         io: std.Io,
//!         out: *std.Io.Writer,
//!
//!         fn sink(j: *JsonLines) temporal.log.Sink {
//!             return .{ .ptr = j, .vtable = &.{ .log = write } };
//!         }
//!
//!         fn write(ptr: ?*anyopaque, level: temporal.log.Level, message: []const u8, fields: []const temporal.log.Field) void {
//!             const j: *JsonLines = @ptrCast(@alignCast(ptr.?));
//!             j.mutex.lockUncancelable(j.io);
//!             defer j.mutex.unlock(j.io);
//!             var s: std.json.Stringify = .{ .writer = j.out };
//!             s.beginObject() catch return;
//!             s.objectField("level") catch return;
//!             s.write(@tagName(level)) catch return;
//!             s.objectField("msg") catch return;
//!             s.write(message) catch return;
//!             for (fields) |f| {
//!                 s.objectField(f.key) catch return;
//!                 s.write(f.value) catch return;
//!             }
//!             s.endObject() catch return;
//!             j.out.writeByte('\n') catch return;
//!             j.out.flush() catch return;
//!         }
//!     };
//!
//! A sink is called concurrently from workflow and activity threads and from sdk-core's
//! threads, so it must be thread-safe, and it must outlive every client and worker using it.
//! The message and fields are only valid during the call.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Level = std.log.Level;

/// One key-value pair of a log record. Values are rendered as text: strings as they are,
/// errors by name, and other values with their default formatting.
pub const Field = struct {
    key: []const u8,
    value: []const u8,
};

/// Where log records go. See the namespace documentation for thread-safety and lifetime.
pub const Sink = struct {
    ptr: ?*anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// `message` and `fields` (the call's fields, then the logger's context fields) are
        /// only valid during the call.
        log: *const fn (ptr: ?*anyopaque, level: Level, message: []const u8, fields: []const Field) void,
    };

    pub fn log(s: Sink, level: Level, message: []const u8, fields: []const Field) void {
        s.vtable.log(s.ptr, level, message, fields);
    }

    /// Writes to `std.log` under the `temporal` scope: the message, then ` key=value` per
    /// field, with values quoted when they contain spaces, tabs, or quotes.
    pub const std_log: Sink = .{ .ptr = null, .vtable = &.{ .log = stdLog } };

    fn stdLog(_: ?*anyopaque, level: Level, message: []const u8, fields: []const Field) void {
        const scoped = std.log.scoped(.temporal);
        switch (level) {
            inline else => |l| @field(scoped, @tagName(l))("{s}{f}", .{ message, Logfmt{ .fields = fields } }),
        }
    }
};

/// The most context fields a logger passes to its sink; `with` keeps more, but only the first
/// `max_context_fields` are logged.
pub const max_context_fields = 32;

/// The most bytes of a `Logger.print` message a sink other than `Sink.std_log` receives; the
/// rest is cut.
pub const max_print_len = 2048;

pub const Logger = struct {
    sink: Sink = .std_log,
    /// Fields added to every message, after the call's own.
    context: []const Field = &.{},
    /// When set and true, messages are dropped (the workflow is replaying or its run is being
    /// evicted).
    replaying: ?*const bool = null,

    /// Returns a logger that adds `fields` (a struct, rendered now) to every message, after
    /// this logger's context fields. Memory comes from `arena`, which must outlive the logger.
    pub fn with(l: Logger, arena: Allocator, fields: anytype) error{OutOfMemory}!Logger {
        const names = comptime fieldNames(@TypeOf(fields));
        const context = try arena.alloc(Field, l.context.len + names.len);
        @memcpy(context[0..l.context.len], l.context);
        inline for (names, 0..) |name, i| {
            var out: std.Io.Writer.Allocating = .init(arena);
            writeValue(&out.writer, @field(fields, name)) catch return error.OutOfMemory;
            context[l.context.len + i] = .{ .key = name, .value = out.written() };
        }
        var result = l;
        result.context = context;
        return result;
    }

    pub fn debug(l: Logger, comptime message: []const u8, fields: anytype) void {
        l.log(.debug, message, fields);
    }

    pub fn info(l: Logger, comptime message: []const u8, fields: anytype) void {
        l.log(.info, message, fields);
    }

    pub fn warn(l: Logger, comptime message: []const u8, fields: anytype) void {
        l.log(.warn, message, fields);
    }

    pub fn err(l: Logger, comptime message: []const u8, fields: anytype) void {
        l.log(.err, message, fields);
    }

    /// Logs a message built at run time, such as a failure message that is also returned
    /// elsewhere, so both carry the same text.
    pub fn log(l: Logger, level: Level, message: []const u8, fields: anytype) void {
        if (l.silenced()) return;
        const names = comptime fieldNames(@TypeOf(fields));
        // Values that don't fit are truncated rather than allocated: this runs on workflow
        // coroutine stacks and must not fail.
        var text: [1024]u8 = undefined;
        var w: std.Io.Writer = .fixed(&text);
        var all: [names.len + max_context_fields]Field = undefined;
        inline for (names, 0..) |name, i| {
            const start = w.end;
            writeValue(&w, @field(fields, name)) catch {};
            all[i] = .{ .key = name, .value = text[start..w.end] };
        }
        const context = l.context[0..@min(l.context.len, max_context_fields)];
        @memcpy(all[names.len..][0..context.len], context);
        l.sink.log(level, message, all[0 .. names.len + context.len]);
    }

    /// Logs a message formatted from `format` and `args`, with the logger's context fields.
    /// For the SDK's own diagnostics, whose text interpolates values. With the default sink
    /// the line goes to `std.log` as it is, so levels disabled at compile time cost nothing;
    /// any other sink receives the message rendered on the caller's stack, cut at
    /// `max_print_len` bytes, and no fields but the context's.
    pub fn print(l: Logger, level: Level, comptime format: []const u8, args: anytype) void {
        if (l.silenced()) return;
        const context = l.context[0..@min(l.context.len, max_context_fields)];
        if (l.sink.ptr == null and l.sink.vtable.log == Sink.std_log.vtable.log) {
            const scoped = std.log.scoped(.temporal);
            switch (level) {
                inline else => |lv| @field(scoped, @tagName(lv))(format ++ "{f}", args ++ .{Logfmt{ .fields = context }}),
            }
            return;
        }
        var text: [max_print_len]u8 = undefined;
        var w: std.Io.Writer = .fixed(&text);
        w.print(format, args) catch {};
        l.sink.log(level, w.buffered(), context);
    }

    fn silenced(l: Logger) bool {
        const r = l.replaying orelse return false;
        return r.*;
    }
};

fn fieldNames(comptime T: type) []const []const u8 {
    return switch (@typeInfo(T)) {
        .@"struct" => |s| s.field_names,
        else => &.{},
    };
}

fn writeValue(w: *std.Io.Writer, value: anytype) std.Io.Writer.Error!void {
    const V = @TypeOf(value);
    if (comptime isString(V)) return w.writeAll(value);
    if (@typeInfo(V) == .error_set) return w.writeAll(@errorName(value));
    return w.print("{any}", .{value});
}

fn isString(comptime V: type) bool {
    return switch (@typeInfo(V)) {
        .pointer => |p| (p.size == .slice and p.child == u8) or
            (p.size == .one and @typeInfo(p.child) == .array and @typeInfo(p.child).array.child == u8),
        else => false,
    };
}

/// Renders fields as ` key=value key=value`, quoting values that contain spaces, tabs, or
/// quotes.
const Logfmt = struct {
    fields: []const Field,

    pub fn format(self: Logfmt, w: *std.Io.Writer) std.Io.Writer.Error!void {
        for (self.fields) |f| {
            if (std.mem.indexOfAny(u8, f.value, " \t\"") != null)
                try w.print(" {s}=\"{s}\"", .{ f.key, f.value })
            else
                try w.print(" {s}={s}", .{ f.key, f.value });
        }
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

const LogRecorder = @import("testing.zig").LogRecorder;

/// The last record `r` received; its strings stay valid until `r.deinit()`.
fn lastRecord(r: *LogRecorder) !LogRecorder.Record {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try r.records(arena.allocator());
    if (records.len == 0) return error.TestUnexpectedResult;
    return records[records.len - 1];
}

test "the default sink renders the message and fields as logfmt" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const base: Logger = .{ .sink = recorder.sink() };
    const l = try base.with(arena.allocator(), .{ .WorkflowType = "Workflow", .WorkflowID = @as([]const u8, "wf-1") });
    l.info("HelloWorld workflow started", .{ .name = @as([]const u8, "Temporal"), .count = @as(u32, 3), .note = "two words" });

    const rec = try lastRecord(&recorder);
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.print("{s}{f}", .{ rec.message, Logfmt{ .fields = rec.fields } });
    try testing.expectEqualStrings("HelloWorld workflow started name=Temporal count=3 note=\"two words\" WorkflowType=Workflow WorkflowID=wf-1", w.buffered());
}

test "with adds context fields after the call's fields and keeps the parent's" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const parent = try (Logger{ .sink = recorder.sink() }).with(arena.allocator(), .{ .WorkflowID = "wf-1" });
    const child = try parent.with(arena.allocator(), .{ .Attempt = @as(u32, 2), .Error = error.Timeout });

    child.warn("retrying", .{ .after = "1s" });
    const warned = try lastRecord(&recorder);
    try testing.expectEqual(Level.warn, warned.level);
    try testing.expectEqualStrings("retrying", warned.message);
    try testing.expectEqual(4, warned.fields.len);
    try testing.expectEqualStrings("after", warned.fields[0].key);
    try testing.expectEqualStrings("WorkflowID", warned.fields[1].key);
    try testing.expectEqualStrings("2", warned.get("Attempt").?);
    try testing.expectEqualStrings("Timeout", warned.get("Error").?);

    parent.err("failed", .{});
    const failed = try lastRecord(&recorder);
    try testing.expectEqual(Level.err, failed.level);
    try testing.expectEqual(1, failed.fields.len);
}

test "a custom sink receives workflow context fields as separate keys, unquoted" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const l = try (Logger{ .sink = recorder.sink() }).with(arena.allocator(), .{
        .WorkflowType = "Greeting Workflow",
        .WorkflowID = "wf-1",
        .RunID = "run-1",
    });
    l.debug("started", .{ .name = "two words" });
    const rec = try lastRecord(&recorder);
    try testing.expectEqual(Level.debug, rec.level);
    try testing.expectEqualStrings("two words", rec.get("name").?);
    try testing.expectEqualStrings("Greeting Workflow", rec.get("WorkflowType").?);
    try testing.expectEqualStrings("wf-1", rec.get("WorkflowID").?);
    try testing.expectEqualStrings("run-1", rec.get("RunID").?);
}

test "a replaying logger is silent" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var replaying = true;
    const l: Logger = .{ .sink = recorder.sink(), .replaying = &replaying };
    l.info("dropped", .{});
    try testing.expectEqual(0, recorder.count(.info, "dropped"));
    replaying = false;
    l.info("kept", .{});
    try testing.expectEqual(1, recorder.count(.info, "kept"));
    try testing.expectEqual(0, recorder.count(.info, "dropped"));
}

test "values longer than the render buffer are truncated" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    const long: [2000]u8 = @splat('x');
    (Logger{ .sink = recorder.sink() }).info("long", .{ .a = @as([]const u8, &long), .b = "after" });
    const rec = try lastRecord(&recorder);
    try testing.expectEqual(1024, rec.get("a").?.len);
    try testing.expectEqualStrings("", rec.get("b").?);
}

test "print renders the message for a custom sink, with the context fields" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const l = try (Logger{ .sink = recorder.sink() }).with(arena.allocator(), .{ .TaskQueue = "q" });
    l.print(.warn, "polling {s} failed: {d} times", .{ "q", @as(u32, 3) });
    const rec = try lastRecord(&recorder);
    try testing.expectEqual(Level.warn, rec.level);
    try testing.expectEqualStrings("polling q failed: 3 times", rec.message);
    try testing.expectEqual(1, rec.fields.len);
    try testing.expectEqualStrings("q", rec.get("TaskQueue").?);
}

test "print cuts a long message at max_print_len for a custom sink" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    const long: [max_print_len + 100]u8 = @splat('x');
    (Logger{ .sink = recorder.sink() }).print(.info, "long: {s}", .{@as([]const u8, &long)});
    const rec = try lastRecord(&recorder);
    try testing.expectEqual(max_print_len, rec.message.len);
    try testing.expect(std.mem.startsWith(u8, rec.message, "long: xxx"));
}

test "print is silent while the logger replays" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var replaying = true;
    const l: Logger = .{ .sink = recorder.sink(), .replaying = &replaying };
    l.print(.info, "dropped {d}", .{1});
    try testing.expectEqual(0, recorder.count(.info, "dropped 1"));
    replaying = false;
    l.print(.info, "kept {d}", .{1});
    try testing.expectEqual(1, recorder.count(.info, "kept 1"));
}

test "print on the default sink compiles for every level" {
    // Debug and info lines are the only ones the test runner doesn't count as failures.
    const l: Logger = .{};
    l.print(.debug, "print on the default sink: {d}", .{1});
    l.print(.info, "print on the default sink: {s}", .{"two"});
}
