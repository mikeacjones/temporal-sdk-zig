//! Loggers handed to workflow and activity code, and the sinks their messages go to.
//!
//! A call names a message and a struct of key-value fields:
//!
//!     ctx.logger().info("HelloWorld workflow started", .{ .name = name });
//!
//! The fields are rendered as text when the call is made and passed, together with the
//! logger's context fields (workflow ID, run ID, and so on), to a `Sink`. The default sink,
//! `Sink.std_log`, writes them to `std.log` under the `temporal` scope in logfmt style:
//! `HelloWorld workflow started name=Temporal WorkflowType=Workflow WorkflowID=...`. Each
//! record is one line: a value holding a space, `"`, `\` or a control character is quoted and
//! escaped (see `escaped`), and control characters in the message are escaped.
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
//! message, with the workflow IDs, task queues, names and server messages in it escaped. Lines logged before any client or option exists (`client.loadOptions`), and those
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

    /// Writes to `std.log` under the `temporal` scope, one line per record: the message, with
    /// control characters escaped as `escaped` does (quotes and backslashes are left as they
    /// are), then ` key=value` per field. A value holding a space, `"`, `\` or a control
    /// character is written as ` key="..."`, escaped as `escaped` does.
    pub const std_log: Sink = .{ .ptr = null, .vtable = &.{ .log = stdLog } };

    fn stdLog(_: ?*anyopaque, level: Level, message: []const u8, fields: []const Field) void {
        const scoped = std.log.scoped(.temporal);
        const text: ControlsEscaped = .{ .bytes = message };
        switch (level) {
            inline else => |l| @field(scoped, @tagName(l))("{f}{f}", .{ text, Logfmt{ .fields = fields } }),
        }
    }
};

/// The most context fields a logger passes to its sink; `with` keeps more, but only the first
/// `max_context_fields` are logged.
pub const max_context_fields = 32;

/// The most bytes of a `Logger.print` message a sink other than `Sink.std_log` receives; the
/// rest is cut.
pub const max_print_len = 2048;

/// Structured logger handed to workflow and activity code (`ctx.logger()`). Drops messages
/// while `replaying` is true; attach context fields with `with` and emit records with `debug`,
/// `info`, `warn`, `err`, `log`, or `print`.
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
    /// elsewhere, so both carry the same text. Field values that are not strings, and on a
    /// sink other than `Sink.std_log` every field value, are rendered into 1024 bytes on the
    /// caller's stack; a value that does not fit is cut at the end of its last whole UTF-8
    /// sequence, and the values after it are empty. On `Sink.std_log` string values are
    /// written whole.
    pub fn log(l: Logger, level: Level, message: []const u8, fields: anytype) void {
        if (l.silenced()) return;
        // On the default sink a string value is passed as it is, so it is never cut: the
        // worker's lifecycle records carry task queue names of up to 1000 bytes each.
        l.logFields(level, message, fields, l.isStdLog());
    }

    /// `log` without the silenced check, passing string values to the sink as they are when
    /// `borrow` is set.
    fn logFields(l: Logger, level: Level, message: []const u8, fields: anytype, borrow: bool) void {
        const names = comptime fieldNames(@TypeOf(fields));
        // Values that don't fit are truncated rather than allocated: this runs on workflow
        // coroutine stacks and must not fail.
        var text: [max_field_text_len]u8 = undefined;
        var w: std.Io.Writer = .fixed(&text);
        var all: [names.len + max_context_fields]Field = undefined;
        inline for (names, 0..) |name, i| {
            const value = @field(fields, name);
            all[i] = .{ .key = name, .value = fieldValue(&w, value, borrow) };
        }
        const context = l.context[0..@min(l.context.len, max_context_fields)];
        @memcpy(all[names.len..][0..context.len], context);
        l.sink.log(level, message, all[0 .. names.len + context.len]);
    }

    /// Logs a message formatted from `format` and `args`, with the logger's context fields.
    /// For the SDK's own diagnostics, whose text interpolates values. With the default sink
    /// the line goes to `std.log` as it is, so levels disabled at compile time cost nothing;
    /// any other sink receives the message rendered on the caller's stack, and no fields but
    /// the context's. A message longer than `max_print_len` bytes is cut there, then backed
    /// up to the end of its last whole escape (see `escaped`) and whole UTF-8 sequence.
    pub fn print(l: Logger, level: Level, comptime format: []const u8, args: anytype) void {
        if (l.silenced()) return;
        const context = l.context[0..@min(l.context.len, max_context_fields)];
        if (l.isStdLog()) {
            const scoped = std.log.scoped(.temporal);
            switch (level) {
                inline else => |lv| @field(scoped, @tagName(lv))(format ++ "{f}", args ++ .{Logfmt{ .fields = context }}),
            }
            return;
        }
        var text: [max_print_len]u8 = undefined;
        var w: std.Io.Writer = .fixed(&text);
        const cut = if (w.print(format, args)) |_| false else |_| true;
        const rendered = w.buffered();
        l.sink.log(level, if (cut) rendered[0..printCut(rendered)] else rendered, context);
    }

    /// Whether the sink is `Sink.std_log`.
    fn isStdLog(l: Logger) bool {
        return l.sink.ptr == null and l.sink.vtable.log == Sink.std_log.vtable.log;
    }

    fn silenced(l: Logger) bool {
        const r = l.replaying orelse return false;
        return r.*;
    }
};

/// The bytes `Logger.log` renders a call's field values into, for a sink other than
/// `Sink.std_log` (and for values that are not strings on that one); the rest is cut.
const max_field_text_len = 1024;

/// `value` as a field value: a string as it is when `borrow` is set, otherwise rendered into
/// what is left of `w`'s buffer, cut on a whole UTF-8 sequence when it does not fit.
fn fieldValue(w: *std.Io.Writer, value: anytype, borrow: bool) []const u8 {
    if (comptime isString(@TypeOf(value))) {
        if (borrow) return value;
    }
    const start = w.end;
    const cut = if (writeValue(w, value)) |_| false else |_| true;
    const written = w.buffered()[start..];
    return if (cut) written[0..utf8Cut(written)] else written;
}

/// The length of the longest prefix of `bytes`, cut at a buffer's end, that does not end
/// inside a UTF-8 sequence. Bytes that are not valid UTF-8 are left as they are.
fn utf8Cut(bytes: []const u8) usize {
    var i = bytes.len;
    // A sequence is at most 4 bytes: look back over at most 3 continuation bytes for its lead.
    while (i > 0 and bytes.len - i < 4) {
        i -= 1;
        const b = bytes[i];
        if (b & 0xc0 == 0x80) continue;
        const len = std.unicode.utf8ByteSequenceLength(b) catch return bytes.len;
        return if (i + len > bytes.len) i else bytes.len;
    }
    return bytes.len;
}

/// The length of the longest prefix of a `Logger.print` message, cut at `max_print_len`,
/// that ends on a whole escape written by `escaped` and on a whole UTF-8 sequence, so the
/// prefix unescapes to valid UTF-8 when the message did. Every `\` starts an escape (the
/// SDK's messages write their run-time strings through `escaped`): `\x` and two hex digits,
/// or `\` and one character. A trailing `\xc2` is dropped too, since `escaped` writes 0xc2
/// as an escape only as the first byte of a C1 control.
fn printCut(bytes: []const u8) usize {
    var end: usize = 0; // where the last whole escape or plain byte ends
    var last_escape: ?usize = null; // where the escape ending at `end` starts
    var i: usize = 0;
    while (i < bytes.len) {
        if (bytes[i] != '\\') {
            i += 1;
            end = i;
            last_escape = null;
            continue;
        }
        const len: usize = if (i + 1 < bytes.len and bytes[i + 1] == 'x') 4 else 2;
        if (i + len > bytes.len) break;
        last_escape = i;
        i += len;
        end = i;
    }
    if (last_escape) |start| {
        if (end - start == 4 and std.ascii.eqlIgnoreCase(bytes[start..end], "\\xc2")) end = start;
    }
    return utf8Cut(bytes[0..end]);
}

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

/// Returns `bytes` for a log line, with `{f}`: `"` as `\"`, `\` as `\\`, newline, carriage
/// return and tab as `\n`, `\r`, `\t`, and every other control character as `\xNN` per byte
/// (two lowercase hex digits). No surrounding quotes. Borrowed: `bytes` must outlive the
/// formatting.
///
/// Control characters are Unicode category Cc: bytes 0x00 to 0x1F, 0x7F, and U+0080 to U+009F
/// in their UTF-8 form (0xC2 followed by 0x80 to 0x9F, written as `\xc2\xNN`). Every other byte
/// passes through, so undoing the escapes gives the original bytes. The SDK's own log lines
/// write workflow IDs, task queues, type names and server messages through it, so such a
/// value cannot split or forge a line.
pub fn escaped(bytes: []const u8) Escaped {
    return .{ .bytes = bytes };
}

/// `bytes` escaped for a log line; see `escaped`.
pub const Escaped = struct {
    bytes: []const u8,

    pub fn format(e: Escaped, w: *std.Io.Writer) std.Io.Writer.Error!void {
        return writeEscaped(w, e.bytes, true);
    }
};

/// `bytes` with only control characters escaped, as `escaped` does: `Sink.std_log`'s message.
const ControlsEscaped = struct {
    bytes: []const u8,

    pub fn format(e: ControlsEscaped, w: *std.Io.Writer) std.Io.Writer.Error!void {
        return writeEscaped(w, e.bytes, false);
    }
};

/// Writes `bytes` with control characters escaped, and `"` and `\` too when `quotes` is set.
fn writeEscaped(w: *std.Io.Writer, bytes: []const u8, quotes: bool) std.Io.Writer.Error!void {
    var start: usize = 0;
    var i: usize = 0;
    while (i < bytes.len) {
        const len = controlLen(bytes[i..]);
        const b = bytes[i];
        if (len == 0 and !(quotes and (b == '"' or b == '\\'))) {
            i += 1;
            continue;
        }
        try w.writeAll(bytes[start..i]);
        if (len == 0) {
            try w.writeAll(&.{ '\\', b });
            i += 1;
        } else {
            for (bytes[i..][0..len]) |c| switch (c) {
                '\n' => try w.writeAll("\\n"),
                '\r' => try w.writeAll("\\r"),
                '\t' => try w.writeAll("\\t"),
                else => try w.print("\\x{x:0>2}", .{c}),
            };
            i += len;
        }
        start = i;
    }
    try w.writeAll(bytes[start..]);
}

/// The length of the control character `bytes` starts with (1 for a C0 control or DEL, 2 for
/// a C1 control in UTF-8), or 0 when it starts with none.
fn controlLen(bytes: []const u8) usize {
    const b = bytes[0];
    if (b < 0x20 or b == 0x7f) return 1;
    if (b == 0xc2 and bytes.len > 1 and bytes[1] >= 0x80 and bytes[1] <= 0x9f) return 2;
    return 0;
}

/// Whether a logfmt value must be quoted: it holds a space, `"`, `\` or a control character.
fn needsQuotes(value: []const u8) bool {
    for (value, 0..) |b, i| {
        if (b == ' ' or b == '"' or b == '\\' or controlLen(value[i..]) > 0) return true;
    }
    return false;
}

/// Renders fields as ` key=value key=value`, quoting values that hold a space, `"`, `\` or a
/// control character, with those escaped inside the quotes as `escaped` does.
const Logfmt = struct {
    fields: []const Field,

    pub fn format(self: Logfmt, w: *std.Io.Writer) std.Io.Writer.Error!void {
        for (self.fields) |f| {
            if (needsQuotes(f.value))
                try w.print(" {s}=\"{f}\"", .{ f.key, escaped(f.value) })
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

test "print cuts a non-default sink's message on a whole UTF-8 sequence" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    // "m: " is 3 bytes and each é 2, so byte max_print_len falls inside an é.
    const long: [max_print_len + 1]u8 = comptime blk: {
        @setEvalBranchQuota(4 * max_print_len);
        var b: [max_print_len + 1]u8 = undefined;
        for (0..b.len / 2) |i| b[i * 2 ..][0..2].* = "\xc3\xa9".*;
        b[b.len - 1] = 'x';
        break :blk b;
    };
    (Logger{ .sink = recorder.sink() }).print(.info, "m: {s}", .{@as([]const u8, &long)});
    const rec = try lastRecord(&recorder);
    try testing.expect(std.unicode.utf8ValidateSlice(rec.message));
    try testing.expectEqual(max_print_len - 1, rec.message.len);
    try testing.expect(std.mem.startsWith(u8, "m: " ++ long, rec.message));
}

test "print cuts a non-default sink's message on a whole escape" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    const l: Logger = .{ .sink = recorder.sink() };
    // Each case pads the message so that byte max_print_len falls `offset` bytes into
    // `tail`'s escaped form; the cut must end before that escape.
    const cases = [_]struct { tail: []const u8, offset: usize, keep: usize }{
        .{ .tail = "\x01", .offset = 1, .keep = 0 }, // "\"
        .{ .tail = "\x01", .offset = 2, .keep = 0 }, // "\x"
        .{ .tail = "\x01", .offset = 3, .keep = 0 }, // "\x0"
        .{ .tail = "\x01", .offset = 4, .keep = 4 }, // "\x01" is whole
        .{ .tail = "\"", .offset = 1, .keep = 0 }, // "\"
        .{ .tail = "\\", .offset = 1, .keep = 0 }, // "\"
        .{ .tail = "\\", .offset = 2, .keep = 2 }, // "\\" is whole
        .{ .tail = "\n", .offset = 1, .keep = 0 }, // "\"
        .{ .tail = "\xc2\x85", .offset = 6, .keep = 0 }, // "\xc2\x8": a C1 control's first half goes too
        .{ .tail = "\xc2\x85", .offset = 4, .keep = 0 }, // "\xc2"
        .{ .tail = "\xc2\x85", .offset = 8, .keep = 8 }, // whole
        .{ .tail = "\xc3\xa9", .offset = 1, .keep = 0 }, // inside é
    };
    for (cases) |c| {
        var value_buf: [max_print_len + 8]u8 = undefined;
        const pad = max_print_len - c.offset;
        @memset(value_buf[0..pad], 'a');
        @memcpy(value_buf[pad..][0..c.tail.len], c.tail);
        const value = value_buf[0 .. pad + c.tail.len];
        l.print(.info, "{f}", .{escaped(value)});
        const rec = try lastRecord(&recorder);

        var full_buf: [max_print_len + 32]u8 = undefined;
        var full: std.Io.Writer = .fixed(&full_buf);
        try full.print("{f}", .{escaped(value)});
        try testing.expect(std.mem.startsWith(u8, full.buffered(), rec.message));
        try testing.expectEqual(pad + c.keep, rec.message.len);

        var back_buf: [max_print_len + 8]u8 = undefined;
        var back: std.Io.Writer = .fixed(&back_buf);
        try unescape(&back, rec.message);
        try testing.expect(std.unicode.utf8ValidateSlice(back.buffered()));
        try testing.expect(std.mem.startsWith(u8, value, back.buffered()));
    }
}

test "a field value cut at the render buffer ends on a whole UTF-8 sequence" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    // "ab" takes 2 bytes, so byte 1024 falls inside one of the second field's € (3 bytes each).
    const euros: [1026]u8 = comptime blk: {
        @setEvalBranchQuota(4096);
        var b: [1026]u8 = undefined;
        for (0..b.len / 3) |i| b[i * 3 ..][0..3].* = "\xe2\x82\xac".*;
        break :blk b;
    };
    (Logger{ .sink = recorder.sink() }).info("cut", .{ .a = "ab", .b = @as([]const u8, &euros) });
    const rec = try lastRecord(&recorder);
    const b = rec.get("b").?;
    try testing.expect(std.unicode.utf8ValidateSlice(b));
    try testing.expectEqual(1020, b.len);
    try testing.expect(std.mem.startsWith(u8, &euros, b));
}

test "a record on the default sink keeps string values whole past the render buffer" {
    const queue: [1000]u8 = @splat('q');
    const session: [1000]u8 = @splat('s');
    const fields = .{ .Namespace = @as([]const u8, "default"), .TaskQueue = @as([]const u8, &queue), .SessionTaskQueue = @as([]const u8, &session) };
    // The default sink's own path, with a recorder in its place to read the record back.
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    (Logger{ .sink = recorder.sink() }).logFields(.info, "Worker hosts sessions", fields, true);
    const rec = try lastRecord(&recorder);
    try testing.expectEqualStrings("default", rec.get("Namespace").?);
    try testing.expectEqualStrings(&queue, rec.get("TaskQueue").?);
    try testing.expectEqualStrings(&session, rec.get("SessionTaskQueue").?);

    var line_buf: [4096]u8 = undefined;
    var line: std.Io.Writer = .fixed(&line_buf);
    try line.print("{f}{f}", .{ ControlsEscaped{ .bytes = rec.message }, Logfmt{ .fields = rec.fields } });
    try testing.expectEqualStrings("Worker hosts sessions Namespace=default TaskQueue=" ++ queue ++ " SessionTaskQueue=" ++ session, line.buffered());

    // The default sink takes that path, and a value that is not a string is still rendered.
    try testing.expect((Logger{}).isStdLog());
    try testing.expect(!(Logger{ .sink = recorder.sink() }).isStdLog());
    (Logger{}).info("a long record on the default sink", fields);
    (Logger{}).info("a record on the default sink with a number", .{ .TaskQueue = @as([]const u8, &queue), .Count = @as(u32, 3) });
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

/// Undoes `escaped`: the inverse the tests check it against.
fn unescape(out: *std.Io.Writer, text: []const u8) !void {
    var i: usize = 0;
    while (i < text.len) : (i += 1) {
        if (text[i] != '\\') {
            try out.writeByte(text[i]);
            continue;
        }
        i += 1;
        if (i >= text.len) return error.TestUnexpectedResult;
        switch (text[i]) {
            'n' => try out.writeByte('\n'),
            'r' => try out.writeByte('\r'),
            't' => try out.writeByte('\t'),
            '"', '\\' => try out.writeByte(text[i]),
            'x' => {
                if (i + 2 >= text.len) return error.TestUnexpectedResult;
                try out.writeByte(try std.fmt.parseInt(u8, text[i + 1 .. i + 3], 16));
                i += 2;
            },
            else => return error.TestUnexpectedResult,
        }
    }
}

/// Parses ` key=value` or ` key="escaped"` at the start of `line` the way a logfmt reader
/// does, writing the value to `out`; returns the rest of the line.
fn parseLogfmtField(line: []const u8, key: []const u8, out: *std.Io.Writer) ![]const u8 {
    if (!std.mem.startsWith(u8, line, " ")) return error.TestUnexpectedResult;
    const rest = line[1..];
    if (!std.mem.startsWith(u8, rest, key) or rest.len == key.len or rest[key.len] != '=') return error.TestUnexpectedResult;
    const value = rest[key.len + 1 ..];
    if (value.len == 0 or value[0] != '"') {
        const end = std.mem.findScalar(u8, value, ' ') orelse value.len;
        try out.writeAll(value[0..end]);
        return value[end..];
    }
    var i: usize = 1;
    while (i < value.len and value[i] != '"') : (i += 1) {
        if (value[i] == '\\') i += 1;
    }
    if (i >= value.len) return error.TestUnexpectedResult;
    try unescape(out, value[1..i]);
    return value[i + 1 ..];
}

test "escaped escapes quotes, backslashes and control characters and undoes to the original" {
    const original = "a\"b\\c\nd\re\tf\x1b[31mg\x00h\x7fi\xc2\x85j\xc2\xa0k\xc3\xa9l";
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.print("{f}", .{escaped(original)});
    try testing.expectEqualStrings("a\\\"b\\\\c\\nd\\re\\tf\\x1b[31mg\\x00h\\x7fi\\xc2\\x85j\xc2\xa0k\xc3\xa9l", w.buffered());
    for (w.buffered()) |b| try testing.expect(b >= 0x20 and b != 0x7f);

    var back_buf: [256]u8 = undefined;
    var back: std.Io.Writer = .fixed(&back_buf);
    try unescape(&back, w.buffered());
    try testing.expectEqualStrings(original, back.buffered());
}

test "escaped passes plain text and a trailing lone 0xc2 through" {
    var buf: [64]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.print("{f}|{f}", .{ escaped("wf-1 plain"), escaped("x\xc2") });
    try testing.expectEqualStrings("wf-1 plain|x\xc2", w.buffered());
}

test "a logfmt value with a quote, a backslash, a newline and ESC renders as one line that parses back" {
    const value = "say \"hi\"\\now\nnext\x1b[2Jend";
    const fields = [_]Field{ .{ .key = "WorkflowID", .value = value }, .{ .key = "RunID", .value = "run-1" } };
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.print("{f}", .{Logfmt{ .fields = &fields }});
    const line = w.buffered();
    try testing.expect(std.mem.findAny(u8, line, "\r\n\x1b") == null);
    try testing.expectEqualStrings(" WorkflowID=\"say \\\"hi\\\"\\\\now\\nnext\\x1b[2Jend\" RunID=run-1", line);

    var parsed_buf: [128]u8 = undefined;
    var parsed: std.Io.Writer = .fixed(&parsed_buf);
    const rest = try parseLogfmtField(line, "WorkflowID", &parsed);
    try testing.expectEqualStrings(value, parsed.buffered());
    var run_buf: [16]u8 = undefined;
    var run: std.Io.Writer = .fixed(&run_buf);
    try testing.expectEqualStrings("", try parseLogfmtField(rest, "RunID", &run));
    try testing.expectEqualStrings("run-1", run.buffered());
}

test "logfmt quotes a value only when it holds a space, quote, backslash or control character" {
    const fields = [_]Field{
        .{ .key = "a", .value = "plain" },
        .{ .key = "b", .value = "back\\slash" },
        .{ .key = "c", .value = "tab\there" },
        .{ .key = "d", .value = "c1\xc2\x9b" },
        .{ .key = "e", .value = "" },
        .{ .key = "f", .value = "caf\xc3\xa9" },
    };
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.print("{f}", .{Logfmt{ .fields = &fields }});
    try testing.expectEqualStrings(" a=plain b=\"back\\\\slash\" c=\"tab\\there\" d=\"c1\\xc2\\x9b\" e= f=caf\xc3\xa9", w.buffered());
}

test "the default sink's message escapes control characters but not quotes or backslashes" {
    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.print("{f}", .{ControlsEscaped{ .bytes = "workflow \"a\\b\"\nForged line\x1b[0m" }});
    try testing.expectEqualStrings("workflow \"a\\b\"\\nForged line\\x1b[0m", w.buffered());
}

test "print with an escaped argument hands a custom sink a one-line message" {
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    (Logger{ .sink = recorder.sink() }).print(.warn, "resetting workflow {f} failed", .{escaped("wf\nINFO forged")});
    const rec = try lastRecord(&recorder);
    try testing.expectEqualStrings("resetting workflow wf\\nINFO forged failed", rec.message);
}
