//! Temporal failures and how they meet Zig errors.
//!
//! Zig errors carry no data, while Temporal failures carry a message, a type, details, and a
//! cause chain. The SDK uses both:
//!
//! - Operations return small error sets that say what went wrong at the level the caller
//!   handles: `error.ActivityFailed`, `error.WorkflowFailed`, `error.Canceled`, and so on.
//! - The full failure is read from the handle that failed, after the error:
//!   `future.failure()`, `run.failure()`. It is a `Failure` (the
//!   `temporal.api.failure.v1.Failure` protobuf), allocated with the handle's memory.
//! - Code that raises a failure returns a Zig error. A plain error becomes an application
//!   failure whose type and message are the error's name, so `error.InsufficientFunds`
//!   arrives as type "InsufficientFunds", which other SDKs can match on. To control the
//!   message, type, retryability, or details, set them with `ctx.fail(.{...})` and return
//!   the error it gives back. `cause` puts another failure under it.
//! - When the SDK builds a failure from an error a workflow, handler or activity returned,
//!   `stack_trace` holds the error's return trace (`traceText`), unless
//!   `worker.Options.failure_stack_traces` is off.
//! - `client.Options.encode_failure_attributes` moves `message` and `stack_trace` into
//!   `encoded_attributes` on the way out (`encodeAttributes`), so payload codecs encode them;
//!   `decodeAttributes` restores them on the way in.
//! - `kind` reads a failure as a tagged union of the kinds the server defines, with details
//!   as `converter.EncodedValues`.

const std = @import("std");
const proto = @import("proto.zig");
const proto_time = @import("proto_time.zig");
const converter = @import("converter.zig");
const Allocator = std.mem.Allocator;

pub const Failure = proto.temporal.api.failure.v1.Failure;

/// The source recorded on failures this SDK creates.
pub const source = "ZigSDK";

pub const Application = struct {
    message: []const u8,
    /// Matched by retry policies' non-retryable types and by callers. Empty for none.
    type: []const u8 = "",
    non_retryable: bool = false,
    /// Values attached to the failure, encoded with the default converter.
    details: []const converter.Payload = &.{},
    category: Category = .unspecified,
    /// Overrides the retry policy's backoff before the next attempt of the activity this
    /// fails. Ignored when the failure isn't retried. A duration longer than protobuf can carry
    /// (about 10,000 years), such as `Duration.max`, is sent as the longest one it can; a
    /// negative one is sent as it is.
    next_retry_delay: ?std.Io.Duration = null,
    /// The failure that caused this one, such as a failure read from a future
    /// (`future.failure()`). Borrowed only until the call it is given to returns: every
    /// function that takes an `Application` (`ctx.fail`, `Client.failActivity`,
    /// `interceptor.rejectActivity`, ...) copies the chain, so it may live on the stack.
    cause: ?*const Failure = null,

    pub const Category = enum {
        unspecified,
        /// An expected failure, such as polling for something that isn't ready yet: workers
        /// log it at debug level instead of warn, and the server and metrics don't count it
        /// as an error.
        benign,
    };
};

/// An application failure. Memory comes from `arena`; the details list and the cause chain
/// are copied into it, so the failure doesn't borrow them from `a`.
pub fn application(arena: Allocator, a: Application) error{OutOfMemory}!Failure {
    var details: ?converter.Payloads = null;
    if (a.details.len > 0) {
        details = .{};
        try details.?.payloads.appendSlice(arena, a.details);
    }
    return .{
        .message = a.message,
        .source = source,
        .cause = @constCast(try copyChain(arena, a.cause)),
        .failure_info = .{ .application_failure_info = .{
            .type = a.type,
            .non_retryable = a.non_retryable,
            .details = details,
            .next_retry_delay = proto_time.durationToProto(a.next_retry_delay),
            .category = switch (a.category) {
                .unspecified => .APPLICATION_ERROR_CATEGORY_UNSPECIFIED,
                .benign => .APPLICATION_ERROR_CATEGORY_BENIGN,
            },
        } },
    };
}

/// The category of `f`, or null if it is not an application failure. A category added by a
/// newer server reads as `unspecified`.
pub fn applicationCategory(f: Failure) ?Application.Category {
    const info = f.failure_info orelse return null;
    return switch (info) {
        .application_failure_info => |a| if (a.category == .APPLICATION_ERROR_CATEGORY_BENIGN) .benign else .unspecified,
        else => null,
    };
}

/// The application failure for a plain Zig error: type and message are the error name.
pub fn fromError(arena: Allocator, err: anyerror) error{OutOfMemory}!Failure {
    return application(arena, .{ .message = @errorName(err), .type = @errorName(err) });
}

/// The application type of `f`, or null if it is not an application failure.
pub fn applicationType(f: Failure) ?[]const u8 {
    const info = f.failure_info orelse return null;
    return switch (info) {
        .application_failure_info => |a| a.type,
        else => null,
    };
}

/// The innermost failure in the cause chain.
pub fn rootCause(f: *const Failure) *const Failure {
    var it = f;
    while (it.cause) |next| it = next;
    return it;
}

/// Writes `message` for each failure in the cause chain, joined by ": " ("activity error (type: Activity, ...): Hello failed").
pub fn format(f: Failure, w: *std.Io.Writer) std.Io.Writer.Error!void {
    var it: ?*const Failure = &f;
    var first = true;
    while (it) |cur| : (it = cur.cause) {
        if (!first) try w.writeAll(": ");
        first = false;
        try w.writeAll(if (cur.message.len > 0) cur.message else kindName(cur.*));
        if (applicationType(cur.*)) |t| if (t.len > 0 and !std.mem.eql(u8, t, cur.message)) {
            try w.print(" ({s})", .{t});
        };
    }
}

/// `f` and its cause chain as a value `{f}` prints, with the text `format` writes:
/// `std.log.err("workflow failed: {f}", .{temporal.failure.chain(f.*)})`. The value holds a
/// shallow copy of `f`: its strings and causes stay in the memory `f` came from (the handle's,
/// for `run.failure()` or `future.failure()`), so print it while that memory is live.
pub fn chain(f: Failure) std.fmt.Alt(Failure, format) {
    return .{ .data = f };
}

fn kindName(f: Failure) []const u8 {
    const info = f.failure_info orelse return "failure";
    return switch (info) {
        .application_failure_info => "application error",
        .timeout_failure_info => "timeout",
        .canceled_failure_info => "canceled",
        .terminated_failure_info => "terminated",
        .server_failure_info => "server error",
        .reset_workflow_failure_info => "reset",
        .activity_failure_info => "activity error",
        .child_workflow_execution_failure_info => "child workflow error",
        .nexus_operation_execution_failure_info => "nexus operation error",
        .nexus_handler_failure_info => "nexus handler error",
    };
}

/// `a` with its details list and cause chain copied into `arena`, for a function that stores
/// `a` past its return (`ctx.fail`, `nexus.Context.handlerError`) before `application` turns
/// it into a failure: both are often built on the caller's stack. The chain is copied whole
/// (`copyChain`); `a`'s own strings and the details' payload data are not copied.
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

/// The error return trace `trace` as text, one line per frame that debug info resolves to a
/// source location: "path/to/file.zig:12:5: in function_name". Memory comes from `arena`.
/// Empty when `trace` is null (a build without error return tracing), when the target has no
/// debug info to read, or when no frame resolves; frames without a source location are
/// left out, so the text never holds bare addresses. Reads the executable's debug info, which
/// takes file I/O and stack the first time: call it on a thread's own stack, not a
/// workflow coroutine's. A cancel pending on the calling thread doesn't interrupt it and stays
/// pending.
pub fn traceText(arena: Allocator, trace: ?*const std.builtin.StackTrace) error{OutOfMemory}![]const u8 {
    const t = trace orelse return "";
    return addressesText(arena, t.instruction_addresses[0..@min(t.instruction_addresses.len, t.index)]);
}

/// The SDK's own reader of the executable's debug info, which `addressesText` reads through.
/// Not std's (`std.debug.getSelfDebugInfo`): std's holds its one mutex for the whole of a
/// lookup, the first of which loads and parses the executable's debug info, and in a Debug
/// build every allocation's stack capture takes that mutex too (on macOS, once per frame).
/// Measured for bead temporal-sdk-zig-d51.1.34: a failed activity's first trace took 2.1 s of
/// the unit tests on an Apple-silicon Mac, with every allocation of the process waiting
/// behind it, and on an x86_64 macOS runner it outlasted the activity's 10 s StartToClose
/// timeout. With an instance of its own the SDK neither waits for nor holds std's mutex, and
/// the worker starts loading it as it starts (`worker.zig`'s `warmDebugInfo`), on a thread
/// beside its poll loops. The trace of a failed activity, workflow, signal handler or update
/// doesn't wait for that read (`addressesTextIfLoaded`). It is never freed, like std's.
var sdk_debug_info: if (std.debug.SelfInfo == void) void else std.debug.SelfInfo = if (std.debug.SelfInfo == void) {} else .init;

/// Set once a call of `addressesText` has finished its lookups through `sdk_debug_info`.
var debug_info_loaded: std.atomic.Value(bool) = .init(false);

// Test hook, read only when builtin.is_test. Tests that set it reset it.
/// When set, `addressesTextIfLoaded` answers as if no read had ended.
var test_debug_info_unloaded: bool = false;

/// `addressesText`, unless no read of the executable's debug info has ended in this process
/// yet: then "" at once, without reading it or waiting for a read in progress. For code that
/// must not be delayed by the process's first read, which takes seconds under load: a failed
/// activity's completion and a workflow task's completion.
pub fn addressesTextIfLoaded(arena: Allocator, addresses: []const usize) error{OutOfMemory}![]const u8 {
    if (comptime !std.options.allow_stack_tracing or std.debug.SelfInfo == void) return "";
    if (addresses.len == 0) return "";
    if (@import("builtin").is_test and test_debug_info_unloaded) return "";
    if (!debug_info_loaded.load(.acquire)) return "";
    return addressesText(arena, addresses);
}

/// `traceText` for return addresses copied out of an error return trace.
pub fn addressesText(arena: Allocator, addresses: []const usize) error{OutOfMemory}![]const u8 {
    if (comptime !std.options.allow_stack_tracing or std.debug.SelfInfo == void) return "";
    if (addresses.len == 0) return "";
    const di = &sdk_debug_info;
    const io = std.Options.debug_io;
    // As std's own trace printers do: a cancel pending on this thread (an activity's) would
    // otherwise fail the debug-info file open, and the reader caches that failure, losing
    // every later stack trace in the process.
    const prev = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prev);
    // Not std's shared debug-info allocator: its arena frees only its latest allocation, so
    // scratch memory of concurrent callers would stay behind.
    var text: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer text.deinit();
    var out: std.Io.Writer.Allocating = .init(arena);
    errdefer out.deinit();
    for (addresses) |addr| {
        defer _ = text.reset(.retain_capacity);
        const ta = text.allocator();
        var symbols: std.ArrayList(std.debug.Symbol) = .empty;
        // A return address is just past the call: step back into the call for its line.
        di.getSymbols(io, ta, ta, addr -| 1, true, &symbols) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => continue,
        };
        for (symbols.items) |sym| {
            const loc = sym.source_location orelse continue;
            if (loc.file_name.len == 0) continue;
            out.writer.print("{s}:{d}:{d}: in {s}\n", .{ loc.file_name, loc.line, loc.column, sym.name orelse "???" }) catch return error.OutOfMemory;
        }
    }
    // Also after lookups that failed: the reader caches that failure, so later ones are quick.
    debug_info_loaded.store(true, .release);
    return out.toOwnedSlice() catch return error.OutOfMemory;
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

// ---------------------------------------------------------------- encoded attributes

/// What `encodeAttributes` writes in `encoded_attributes`: a `json/plain` payload of this
/// object, the format other Temporal SDKs read and write.
pub const EncodedAttributes = struct {
    message: []const u8 = "",
    stack_trace: []const u8 = "",
};

/// The message a failure with encoded attributes carries in the clear.
pub const encoded_message = "Encoded failure";

/// Moves `message` and `stack_trace` of every failure in `msg` (a generated protobuf message,
/// or a `Failure`), and of every cause in each chain, into `encoded_attributes`
/// (`EncodedAttributes`), leaving the message "Encoded failure" and the stack trace empty.
/// Run before the payload codecs, so they encode the attributes. Copies into `arena` what it
/// changes and every message on the way to it; memory `msg` borrows is never written.
pub fn encodeAttributes(comptime T: type, msg: *T, arena: Allocator) error{OutOfMemory}!void {
    return visitFailures(T, msg, arena, true);
}

/// Undoes `encodeAttributes` for every failure in `msg`: one whose `encoded_attributes`
/// decodes as `EncodedAttributes` gets its message and stack trace back and loses the
/// payload; one that doesn't (no attributes, another encoding, a codec this side lacks) is
/// left as received. Run after the payload codecs. Memory as `encodeAttributes`.
pub fn decodeAttributes(comptime T: type, msg: *T, arena: Allocator) error{OutOfMemory}!void {
    return visitFailures(T, msg, arena, false);
}

fn visitFailures(comptime T: type, value: *T, arena: Allocator, encode: bool) error{OutOfMemory}!void {
    if (comptime !mayHoldFailures(T)) return;
    if (T == Failure) return visitChain(value, arena, encode);
    switch (@typeInfo(T)) {
        .optional => |o| if (value.*) |*inner| try visitFailures(o.child, inner, arena, encode),
        .pointer => |p| {
            const copy = try arena.create(p.child);
            copy.* = value.*.*;
            try visitFailures(p.child, copy, arena, encode);
            value.* = copy;
        },
        .@"union" => switch (value.*) {
            inline else => |*field| try visitFailures(@TypeOf(field.*), field, arena, encode),
        },
        .@"struct" => |s| if (comptime isArrayList(T)) {
            const E = @typeInfo(@FieldType(T, "items")).pointer.child;
            const items = try arena.dupe(E, value.items);
            for (items) |*item| try visitFailures(E, item, arena, encode);
            value.* = .fromOwnedSlice(items);
        } else {
            inline for (s.field_names) |name| try visitFailures(@FieldType(T, name), &@field(value, name), arena, encode);
        },
        else => {},
    }
}

/// Encodes or decodes the attributes of `f` and of each cause under it, in a loop, so stack
/// use doesn't grow with the chain's length. Each cause is copied into `arena` before it is
/// changed: the chain `f` points to may be borrowed.
fn visitChain(f: *Failure, arena: Allocator, encode: bool) error{OutOfMemory}!void {
    comptime for (@typeInfo(Failure).@"struct".field_names) |name| {
        // Only `cause` may lead to another failure; the loop below relies on it.
        if (!std.mem.eql(u8, name, "cause") and mayHoldFailures(@FieldType(Failure, name))) @compileError("Failure." ++ name ++ " can hold a failure; visitChain must visit it");
    };
    var cur = f;
    while (true) {
        if (encode) try encodeOne(cur, arena) else try decodeOne(cur, arena);
        const next = cur.cause orelse return;
        const copy = try arena.create(Failure);
        copy.* = next.*;
        cur.cause = copy;
        cur = copy;
    }
}

fn encodeOne(f: *Failure, arena: Allocator) error{OutOfMemory}!void {
    // Attributes that arrived encoded and didn't decode here (a codec this side lacks) are
    // passed on as received: overwriting them would lose the original message.
    if (f.encoded_attributes != null) return;
    // JSON strings must be UTF-8: bytes that aren't would be written as an array of numbers,
    // which other SDKs can't read.
    f.encoded_attributes = try converter.toPayload(arena, EncodedAttributes{
        .message = try validUtf8(arena, f.message),
        .stack_trace = try validUtf8(arena, f.stack_trace),
    });
    f.message = encoded_message;
    f.stack_trace = "";
}

/// What other SDKs may write: either field may be null or missing.
const ReceivedAttributes = struct {
    message: ?[]const u8 = null,
    stack_trace: ?[]const u8 = null,
};

fn decodeOne(f: *Failure, arena: Allocator) error{OutOfMemory}!void {
    const p = f.encoded_attributes orelse return;
    const enc = converter.encodingOf(p) orelse return;
    if (!std.mem.eql(u8, enc, converter.Encoding.json.text())) return;
    const attrs = parseAttributes(arena, p.data) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        // A JavaScript sender can write a lone UTF-16 surrogate escape, which std.json
        // rejects; read it as U+FFFD, as other SDKs' JSON readers do.
        else => parseAttributes(arena, try repairSurrogates(arena, p.data)) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return,
        },
    };
    f.message = attrs.message orelse "";
    f.stack_trace = attrs.stack_trace orelse "";
    f.encoded_attributes = null;
}

fn parseAttributes(arena: Allocator, json: []const u8) std.json.ParseError(std.json.Scanner)!ReceivedAttributes {
    return std.json.parseFromSliceLeaky(ReceivedAttributes, arena, json, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
        .duplicate_field_behavior = .use_last,
    });
}

/// `s`, with each byte that doesn't start a valid UTF-8 sequence replaced by U+FFFD.
fn validUtf8(arena: Allocator, s: []const u8) error{OutOfMemory}![]const u8 {
    if (std.unicode.utf8ValidateSlice(s)) return s;
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < s.len) {
        const len = std.unicode.utf8ByteSequenceLength(s[i]) catch 0;
        if (len > 0 and i + len <= s.len) if (std.unicode.utf8Decode(s[i..][0..len])) |_| {
            try out.appendSlice(arena, s[i..][0..len]);
            i += len;
            continue;
        } else |_| {};
        try out.appendSlice(arena, "\u{fffd}");
        i += 1;
    }
    return out.items;
}

/// The JSON text `json` with each `\u` escape of an unpaired UTF-16 surrogate replaced by
/// `\ufffd`. Escapes are read in order, so an escaped backslash before "u" isn't mistaken
/// for one.
fn repairSurrogates(arena: Allocator, json: []const u8) error{OutOfMemory}![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < json.len) {
        if (json[i] != '\\' or i + 1 >= json.len) {
            try out.append(arena, json[i]);
            i += 1;
            continue;
        }
        if (json[i + 1] != 'u') {
            try out.appendSlice(arena, json[i .. i + 2]);
            i += 2;
            continue;
        }
        const unit = escapeUnit(json, i) orelse {
            try out.appendSlice(arena, json[i .. i + 2]);
            i += 2;
            continue;
        };
        if (unit >= 0xd800 and unit <= 0xdbff) {
            if (escapeUnit(json, i + 6)) |low| if (low >= 0xdc00 and low <= 0xdfff) {
                try out.appendSlice(arena, json[i .. i + 12]);
                i += 12;
                continue;
            };
            try out.appendSlice(arena, "\\ufffd");
        } else if (unit >= 0xdc00 and unit <= 0xdfff) {
            try out.appendSlice(arena, "\\ufffd");
        } else {
            try out.appendSlice(arena, json[i .. i + 6]);
        }
        i += 6;
    }
    return out.items;
}

/// The code unit of the `\uXXXX` escape at `json[i..]`, or null if there isn't one.
fn escapeUnit(json: []const u8, i: usize) ?u16 {
    if (i + 6 > json.len or json[i] != '\\' or json[i + 1] != 'u') return null;
    return std.fmt.parseInt(u16, json[i + 2 .. i + 6], 16) catch null;
}

fn isArrayList(comptime T: type) bool {
    return @typeInfo(T) == .@"struct" and @hasField(T, "items") and @hasField(T, "capacity");
}

/// Whether a value of `T` can reach a `Failure`.
fn mayHoldFailures(comptime T: type) bool {
    @setEvalBranchQuota(1_000_000);
    if (T == Failure) return true;
    if (T == converter.Payload) return false;
    return switch (@typeInfo(T)) {
        .optional => |o| mayHoldFailures(o.child),
        // Generated messages refer to themselves only through single-item pointers (a
        // failure's `cause`); answering yes here keeps the check from recursing forever.
        .pointer => |p| p.size == .one,
        .@"struct" => |s| blk: {
            if (isArrayList(T)) break :blk mayHoldFailures(@typeInfo(@FieldType(T, "items")).pointer.child);
            for (s.field_types) |F| if (mayHoldFailures(F)) break :blk true;
            break :blk false;
        },
        .@"union" => |u| blk: {
            for (u.field_types) |F| if (mayHoldFailures(F)) break :blk true;
            break :blk false;
        },
        else => false,
    };
}

// ---------------------------------------------------------------- typed view

/// A failure's kind and the fields of its kind, as Zig values: `kind(f)`. One case per
/// failure kind the server defines, and `unknown` for a failure with no info or of a kind
/// newer than this SDK. A view of the failure it was read from: strings and payloads borrow
/// it, so it lives as long as that failure.
///
///     switch (failure.kind(failure.rootCause(f))) {
///         .timeout => |t| if (t.timeout_type == .start_to_close) ...,
///         .application => |app| const code = try app.details.get(u32, arena, 0),
///         else => ...,
///     }
pub const Kind = union(enum) {
    application: ApplicationKind,
    timeout: TimeoutKind,
    canceled: CanceledKind,
    terminated: TerminatedKind,
    server: ServerKind,
    reset_workflow: ResetWorkflowKind,
    activity: ActivityKind,
    child_workflow: ChildWorkflowKind,
    nexus_operation: NexusOperationKind,
    nexus_handler: NexusHandlerKind,
    unknown,

    pub const ApplicationKind = struct {
        type: []const u8,
        non_retryable: bool,
        details: converter.EncodedValues,
        /// Null when the failure sets none.
        next_retry_delay: ?std.Io.Duration,
        category: Application.Category,
    };

    pub const TimeoutKind = struct {
        timeout_type: TimeoutType,
        /// The details of the last heartbeat before a heartbeat timeout.
        last_heartbeat_details: converter.EncodedValues,
    };

    pub const CanceledKind = struct {
        details: converter.EncodedValues,
        identity: []const u8,
    };

    pub const TerminatedKind = struct {
        identity: []const u8,
    };

    pub const ServerKind = struct {
        non_retryable: bool,
    };

    pub const ResetWorkflowKind = struct {
        last_heartbeat_details: converter.EncodedValues,
    };

    /// An activity that failed; its cause says why.
    pub const ActivityKind = struct {
        activity_type: []const u8,
        activity_id: []const u8,
        identity: []const u8,
        retry_state: RetryState,
        scheduled_event_id: i64,
        started_event_id: i64,
    };

    /// A child workflow that failed; its cause says why.
    pub const ChildWorkflowKind = struct {
        namespace: []const u8,
        workflow_id: []const u8,
        run_id: []const u8,
        workflow_type: []const u8,
        retry_state: RetryState,
        initiated_event_id: i64,
        started_event_id: i64,
    };

    /// A Nexus operation that failed; its cause says why.
    pub const NexusOperationKind = struct {
        endpoint: []const u8,
        service: []const u8,
        operation: []const u8,
        operation_token: []const u8,
        scheduled_event_id: i64,
    };

    /// A Nexus handler that failed the request (`nexus.HandlerError`).
    pub const NexusHandlerKind = struct {
        /// The handler error's type as sent, such as "BAD_REQUEST".
        type: []const u8,
        retry_behavior: RetryBehavior,

        pub const RetryBehavior = enum { unspecified, retryable, non_retryable, unknown };
    };

    pub const TimeoutType = enum { unspecified, start_to_close, schedule_to_start, schedule_to_close, heartbeat, unknown };

    pub const RetryState = enum {
        unspecified,
        in_progress,
        non_retryable_failure,
        timeout,
        maximum_attempts_reached,
        retry_policy_not_set,
        internal_server_error,
        cancel_requested,
        unknown,
    };
};

/// The kind of `f` with its fields; see `Kind`. Borrows `f`.
pub fn kind(f: *const Failure) Kind {
    const info = if (f.failure_info) |*i| i else return .unknown;
    return switch (info.*) {
        .application_failure_info => |*a| .{ .application = .{
            .type = a.type,
            .non_retryable = a.non_retryable,
            .details = values(a.details),
            .next_retry_delay = proto_time.durationFromProto(a.next_retry_delay),
            .category = applicationCategory(f.*).?,
        } },
        .timeout_failure_info => |*t| .{ .timeout = .{
            .timeout_type = switch (t.timeout_type) {
                .TIMEOUT_TYPE_UNSPECIFIED => .unspecified,
                .TIMEOUT_TYPE_START_TO_CLOSE => .start_to_close,
                .TIMEOUT_TYPE_SCHEDULE_TO_START => .schedule_to_start,
                .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE => .schedule_to_close,
                .TIMEOUT_TYPE_HEARTBEAT => .heartbeat,
                _ => .unknown,
            },
            .last_heartbeat_details = values(t.last_heartbeat_details),
        } },
        .canceled_failure_info => |*c| .{ .canceled = .{ .details = values(c.details), .identity = c.identity } },
        .terminated_failure_info => |*t| .{ .terminated = .{ .identity = t.identity } },
        .server_failure_info => |*s| .{ .server = .{ .non_retryable = s.non_retryable } },
        .reset_workflow_failure_info => |*r| .{ .reset_workflow = .{ .last_heartbeat_details = values(r.last_heartbeat_details) } },
        .activity_failure_info => |*a| .{ .activity = .{
            .activity_type = if (a.activity_type) |t| t.name else "",
            .activity_id = a.activity_id,
            .identity = a.identity,
            .retry_state = retryState(a.retry_state),
            .scheduled_event_id = a.scheduled_event_id,
            .started_event_id = a.started_event_id,
        } },
        .child_workflow_execution_failure_info => |*c| .{ .child_workflow = .{
            .namespace = c.namespace,
            .workflow_id = if (c.workflow_execution) |e| e.workflow_id else "",
            .run_id = if (c.workflow_execution) |e| e.run_id else "",
            .workflow_type = if (c.workflow_type) |t| t.name else "",
            .retry_state = retryState(c.retry_state),
            .initiated_event_id = c.initiated_event_id,
            .started_event_id = c.started_event_id,
        } },
        .nexus_operation_execution_failure_info => |*n| .{ .nexus_operation = .{
            .endpoint = n.endpoint,
            .service = n.service,
            .operation = n.operation,
            .operation_token = if (n.operation_token.len > 0) n.operation_token else n.operation_id,
            .scheduled_event_id = n.scheduled_event_id,
        } },
        .nexus_handler_failure_info => |*n| .{ .nexus_handler = .{
            .type = n.type,
            .retry_behavior = switch (n.retry_behavior) {
                .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_UNSPECIFIED => .unspecified,
                .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE => .retryable,
                .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE => .non_retryable,
                _ => .unknown,
            },
        } },
    };
}

fn values(p: ?converter.Payloads) converter.EncodedValues {
    return .{ .payloads = if (p) |ps| ps.payloads.items else &.{} };
}

fn retryState(s: proto.temporal.api.enums.v1.RetryState) Kind.RetryState {
    return switch (s) {
        .RETRY_STATE_UNSPECIFIED => .unspecified,
        .RETRY_STATE_IN_PROGRESS => .in_progress,
        .RETRY_STATE_NON_RETRYABLE_FAILURE => .non_retryable_failure,
        .RETRY_STATE_TIMEOUT => .timeout,
        .RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED => .maximum_attempts_reached,
        .RETRY_STATE_RETRY_POLICY_NOT_SET => .retry_policy_not_set,
        .RETRY_STATE_INTERNAL_SERVER_ERROR => .internal_server_error,
        .RETRY_STATE_CANCEL_REQUESTED => .cancel_requested,
        _ => .unknown,
    };
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "a plain Zig error becomes an application failure named after it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const f = try fromError(arena.allocator(), error.InsufficientFunds);
    try testing.expectEqualStrings("InsufficientFunds", f.message);
    try testing.expectEqualStrings("InsufficientFunds", applicationType(f).?);
    try testing.expectEqualStrings(source, f.source);
}

test "application failures carry type, retryability and details, and format with causes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const detail = try converter.toPayload(a, @as(u32, 42));
    var inner = try application(a, .{ .message = "card declined", .type = "PaymentError", .non_retryable = true, .details = &.{detail} });
    var outer: Failure = .{ .message = "activity error", .cause = &inner, .failure_info = .{ .activity_failure_info = .{} } };
    try testing.expect(inner.failure_info.?.application_failure_info.non_retryable);
    try testing.expectEqual(&inner, rootCause(&outer));

    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try format(outer, &w);
    try testing.expectEqualStrings("activity error: card declined (PaymentError)", w.buffered());
}

test "chain prints a failure and its causes through {f}" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var inner = try application(arena.allocator(), .{ .message = "card declined", .type = "PaymentError" });
    const outer: Failure = .{ .message = "activity error", .cause = &inner, .failure_info = .{ .activity_failure_info = .{} } };

    var buf: [128]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.print("{f}", .{chain(outer)});
    try testing.expectEqualStrings("activity error: card declined (PaymentError)", w.buffered());
}

test "application failures carry their category and next retry delay" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const f = try application(arena.allocator(), .{ .message = "not ready", .category = .benign, .next_retry_delay = .fromMilliseconds(2500) });
    const info = f.failure_info.?.application_failure_info;
    try testing.expectEqual(@as(i64, 2), info.next_retry_delay.?.seconds);
    try testing.expectEqual(@as(i32, 500_000_000), info.next_retry_delay.?.nanos);
    try testing.expectEqual(Application.Category.benign, applicationCategory(f).?);

    const plain = try application(arena.allocator(), .{ .message = "boom" });
    try testing.expectEqual(null, plain.failure_info.?.application_failure_info.next_retry_delay);

    // The longest delay protobuf can carry, not maxInt(i64) seconds, which it can't.
    const forever = try application(arena.allocator(), .{ .message = "later", .next_retry_delay = .max });
    const delay = forever.failure_info.?.application_failure_info.next_retry_delay.?;
    try testing.expectEqual(proto.google.protobuf.Duration{ .seconds = 315_576_000_000, .nanos = 999_999_999 }, delay);
    try testing.expectEqual(proto_time.max_duration, kind(&forever).application.next_retry_delay.?);
    try testing.expectEqual(Application.Category.unspecified, applicationCategory(plain).?);
    try testing.expectEqual(null, applicationCategory(.{ .failure_info = .{ .canceled_failure_info = .{} } }));
}

test "an application failure carries a copy of its cause chain, and so does ctx.fail's" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var root = try application(a, .{ .message = "card declined", .type = "Declined" });
    const middle = try application(a, .{ .message = "charge failed", .cause = &root });
    const top = try application(a, .{ .message = "order failed", .type = "OrderFailed", .cause = &middle });
    // application copies the chain: changing the original afterwards changes nothing.
    try testing.expect(top.cause.? != &middle);
    root.message = "changed before the copy was read";
    try testing.expectEqualStrings("charge failed", top.cause.?.message);
    try testing.expectEqualStrings("card declined", rootCause(&top).message);
    root.message = "card declined";

    const copy = (try copyChain(a, &middle)).?;
    root.message = "changed";
    try testing.expectEqualStrings("charge failed", copy.message);
    try testing.expectEqualStrings("card declined", copy.cause.?.message);
    try testing.expectEqual(null, try copyChain(a, null));
}

test "encoded attributes move message and stack trace of a cause chain into a payload and back" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var root = try application(a, .{ .message = "card declined", .type = "Declined" });
    root.stack_trace = "pay.zig:3:5: in charge\n";
    const top: Failure = .{ .message = "activity error", .cause = &root, .failure_info = .{ .activity_failure_info = .{} } };

    var sent = top;
    try encodeAttributes(Failure, &sent, a);
    // The original chain is left as it was.
    try testing.expectEqualStrings("card declined", root.message);
    try testing.expectEqual(null, top.encoded_attributes);
    for ([_]*const Failure{ &sent, sent.cause.? }) |f| {
        try testing.expectEqualStrings(encoded_message, f.message);
        try testing.expectEqualStrings("", f.stack_trace);
        try testing.expectEqualStrings("json/plain", converter.encodingOf(f.encoded_attributes.?).?);
    }
    try testing.expectEqualStrings("{\"message\":\"card declined\",\"stack_trace\":\"pay.zig:3:5: in charge\\n\"}", sent.cause.?.encoded_attributes.?.data);
    try testing.expectEqualStrings("Declined", applicationType(sent.cause.?.*).?);

    var received = sent;
    try decodeAttributes(Failure, &received, a);
    try testing.expectEqualStrings("activity error", received.message);
    try testing.expectEqual(null, received.encoded_attributes);
    try testing.expectEqualStrings("card declined", received.cause.?.message);
    try testing.expectEqualStrings("pay.zig:3:5: in charge\n", received.cause.?.stack_trace);
    try testing.expectEqual(null, received.cause.?.encoded_attributes);
}

test "encoded attributes reach failures nested in other messages, and ones that don't decode stay as received" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Completion = proto.coresdk.workflow_completion.WorkflowActivationCompletion;
    var completion: Completion = .{ .run_id = "r", .status = .{ .failed = .{ .failure = try application(a, .{ .message = "boom" }) } } };
    try encodeAttributes(Completion, &completion, a);
    try testing.expectEqualStrings(encoded_message, completion.status.?.failed.failure.?.message);
    try decodeAttributes(Completion, &completion, a);
    try testing.expectEqualStrings("boom", completion.status.?.failed.failure.?.message);

    // A codec this side doesn't have, and JSON that isn't the object.
    const foreign = try converter.payloadWithEncoding(a, "binary/encrypted", "xyz");
    const not_object = try converter.payloadWithEncoding(a, "json/plain", "[1]");
    for ([_]converter.Payload{ foreign, not_object }) |p| {
        var f: Failure = .{ .message = encoded_message, .encoded_attributes = p };
        try decodeAttributes(Failure, &f, a);
        try testing.expectEqualStrings(encoded_message, f.message);
        try testing.expect(f.encoded_attributes != null);
    }
}

test "kind reads every failure kind with Zig values" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const common = proto.temporal.api.common.v1;
    var details: converter.Payloads = .{};
    try details.payloads.append(a, try converter.toPayload(a, @as(u32, 7)));

    const app = try application(a, .{ .message = "m", .type = "T", .non_retryable = true, .details = details.payloads.items, .next_retry_delay = .fromMilliseconds(1500), .category = .benign });
    const k = kind(&app).application;
    try testing.expectEqualStrings("T", k.type);
    try testing.expect(k.non_retryable);
    try testing.expectEqual(@as(u32, 7), try k.details.get(u32, a, 0));
    try testing.expectEqual(@as(i96, 1500 * std.time.ns_per_ms), k.next_retry_delay.?.nanoseconds);
    try testing.expectEqual(Application.Category.benign, k.category);

    const timeout: Failure = .{ .failure_info = .{ .timeout_failure_info = .{ .timeout_type = .TIMEOUT_TYPE_HEARTBEAT, .last_heartbeat_details = details } } };
    try testing.expectEqual(Kind.TimeoutType.heartbeat, kind(&timeout).timeout.timeout_type);
    try testing.expectEqual(@as(u32, 7), try kind(&timeout).timeout.last_heartbeat_details.get(u32, a, 0));
    const newer_timeout: Failure = .{ .failure_info = .{ .timeout_failure_info = .{ .timeout_type = @fromBackingInt(@intCast(99)) } } };
    try testing.expectEqual(Kind.TimeoutType.unknown, kind(&newer_timeout).timeout.timeout_type);

    const canceled: Failure = .{ .failure_info = .{ .canceled_failure_info = .{ .details = details, .identity = "me" } } };
    try testing.expectEqual(@as(usize, 1), kind(&canceled).canceled.details.len());
    try testing.expectEqualStrings("me", kind(&canceled).canceled.identity);

    const terminated: Failure = .{ .failure_info = .{ .terminated_failure_info = .{ .identity = "op" } } };
    try testing.expectEqualStrings("op", kind(&terminated).terminated.identity);

    const server: Failure = .{ .failure_info = .{ .server_failure_info = .{ .non_retryable = true } } };
    try testing.expect(kind(&server).server.non_retryable);

    const reset: Failure = .{ .failure_info = .{ .reset_workflow_failure_info = .{ .last_heartbeat_details = details } } };
    try testing.expectEqual(@as(usize, 1), kind(&reset).reset_workflow.last_heartbeat_details.len());

    const activity: Failure = .{ .failure_info = .{ .activity_failure_info = .{ .activity_type = .{ .name = "Charge" }, .activity_id = "1", .identity = "w", .retry_state = .RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, .scheduled_event_id = 5, .started_event_id = 6 } } };
    const ak = kind(&activity).activity;
    try testing.expectEqualStrings("Charge", ak.activity_type);
    try testing.expectEqualStrings("1", ak.activity_id);
    try testing.expectEqual(Kind.RetryState.maximum_attempts_reached, ak.retry_state);
    try testing.expectEqual(@as(i64, 6), ak.started_event_id);
    const newer_retry: Failure = .{ .failure_info = .{ .activity_failure_info = .{ .retry_state = @fromBackingInt(@intCast(42)) } } };
    try testing.expectEqual(Kind.RetryState.unknown, kind(&newer_retry).activity.retry_state);

    const child: Failure = .{ .failure_info = .{ .child_workflow_execution_failure_info = .{
        .namespace = "ns",
        .workflow_execution = common.WorkflowExecution{ .workflow_id = "kid", .run_id = "run" },
        .workflow_type = .{ .name = "Kid" },
        .retry_state = .RETRY_STATE_NON_RETRYABLE_FAILURE,
        .initiated_event_id = 3,
    } } };
    const ck = kind(&child).child_workflow;
    try testing.expectEqualStrings("kid", ck.workflow_id);
    try testing.expectEqualStrings("run", ck.run_id);
    try testing.expectEqualStrings("Kid", ck.workflow_type);
    try testing.expectEqual(Kind.RetryState.non_retryable_failure, ck.retry_state);
    try testing.expectEqual(@as(i64, 3), ck.initiated_event_id);

    const nexus_op: Failure = .{ .failure_info = .{ .nexus_operation_execution_failure_info = .{ .endpoint = "e", .service = "s", .operation = "o", .operation_token = "tok", .scheduled_event_id = 9 } } };
    const nk = kind(&nexus_op).nexus_operation;
    try testing.expectEqualStrings("e", nk.endpoint);
    try testing.expectEqualStrings("tok", nk.operation_token);
    try testing.expectEqual(@as(i64, 9), nk.scheduled_event_id);

    const handler: Failure = .{ .failure_info = .{ .nexus_handler_failure_info = .{ .type = "BAD_REQUEST", .retry_behavior = .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE } } };
    try testing.expectEqualStrings("BAD_REQUEST", kind(&handler).nexus_handler.type);
    try testing.expectEqual(Kind.NexusHandlerKind.RetryBehavior.non_retryable, kind(&handler).nexus_handler.retry_behavior);

    try testing.expectEqual(Kind.unknown, kind(&.{ .message = "no info" }));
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
            try testing.expect(std.mem.indexOf(u8, text, "failure.zig:") != null);
            try testing.expect(std.mem.indexOf(u8, text, "traceLeaf") != null);
            try testing.expect(isSourceFrameLines(text));
        }
    };
    try testing.expectEqualStrings("", try traceText(testing.allocator, null));
}

/// Whether every line of `text` is a source frame as `addressesText` prints it,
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

test "encoding attributes keeps a failure whose attributes are already encoded as it was received" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Received from a worker with a codec this side lacks, so `decodeAttributes` left it.
    const foreign = try converter.payloadWithEncoding(a, "binary/encrypted", "secret message");
    var root = try application(a, .{ .message = encoded_message, .type = "Declined" });
    root.encoded_attributes = foreign;
    var sent: Failure = .{ .message = "activity error", .cause = &root, .failure_info = .{ .activity_failure_info = .{} } };
    try encodeAttributes(Failure, &sent, a);
    try testing.expectEqualStrings("binary/encrypted", converter.encodingOf(sent.cause.?.encoded_attributes.?).?);
    try testing.expectEqualStrings("secret message", sent.cause.?.encoded_attributes.?.data);
}

test "encoded attributes write invalid UTF-8 as a JSON string and read what other SDKs write" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var bad: Failure = .{ .message = "bad \xff", .stack_trace = "ok" };
    try encodeAttributes(Failure, &bad, a);
    try testing.expectEqualStrings("{\"message\":\"bad \u{fffd}\",\"stack_trace\":\"ok\"}", bad.encoded_attributes.?.data);
    try decodeAttributes(Failure, &bad, a);
    try testing.expectEqualStrings("bad \u{fffd}", bad.message);

    const cases = [_]struct { json: []const u8, message: []const u8 }{
        .{ .json = "{\"message\":\"\\ud800x\",\"stack_trace\":\"\"}", .message = "\u{fffd}x" },
        .{ .json = "{\"message\":\"\\udc00\"}", .message = "\u{fffd}" },
        .{ .json = "{\"message\":\"\\ud83d\\ude00 \\\\ud800\"}", .message = "\u{1f600} \\ud800" },
        .{ .json = "{\"message\":\"a\",\"message\":\"b\"}", .message = "b" },
        .{ .json = "{\"message\":null,\"stack_trace\":null}", .message = "" },
        .{ .json = "{}", .message = "" },
    };
    for (cases) |c| {
        var f: Failure = .{ .message = encoded_message, .encoded_attributes = try converter.payloadWithEncoding(a, "json/plain", c.json) };
        try decodeAttributes(Failure, &f, a);
        try testing.expectEqualStrings(c.message, f.message);
        try testing.expectEqual(null, f.encoded_attributes);
    }
}

const Scheduler = @import("workflow/Scheduler.zig");

const DeepChain = struct {
    const depth = 10_000;

    fn run(result: *anyerror!void) void {
        result.* = walk();
    }

    fn walk() !void {
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const nodes = try a.alloc(Failure, depth);
        for (nodes, 0..) |*n, i| n.* = .{ .message = "link", .cause = if (i + 1 < depth) &nodes[i + 1] else null };
        nodes[depth - 1].message = "root";

        const app = try application(a, .{ .message = "top", .cause = &nodes[0] });
        const kept = try keep(a, .{ .message = "top", .cause = &nodes[0] });
        nodes[depth - 1].message = "changed";
        try testing.expectEqualStrings("root", rootCause(&app).message);
        try testing.expectEqualStrings("root", rootCause(kept.cause.?).message);

        var sent = app;
        try encodeAttributes(Failure, &sent, a);
        try testing.expectEqualStrings(encoded_message, rootCause(&sent).message);
        try decodeAttributes(Failure, &sent, a);
        try testing.expectEqualStrings("root", rootCause(&sent).message);
    }
};

test "copying, encoding and decoding a deep cause chain use the same stack whatever its length" {
    // On a workflow coroutine with the default stack size (worker.Options.workflow_stack_size),
    // where workflow code calls these functions: recursion down a 10,000-link chain would
    // overflow it. Not on a thread: glibc counts static TLS against a thread's stack size and
    // refuses a stack too small to hold it, and std's per-thread signal stack
    // (std.options.signal_stack_size) alone is 256 KiB of TLS.
    var scheduler: Scheduler = .init(testing.allocator, .{ .stack_size = 256 * 1024 });
    defer scheduler.deinit();
    var result: anyerror!void = error.NotRun;
    _ = try scheduler.spawn("deep cause chain", DeepChain.run, .{&result});
    scheduler.run();
    try result;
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

noinline fn pendingCancelLeaf() error{Interrupted}!void {
    return error.Interrupted;
}

/// Symbolizes `addresses` on a task that ends with a cancel pending, as an activity's thread
/// does when the worker cancels its task while the activity returns an error of its own, or
/// when code it calls turns a cancel into another error and re-arms it with `Io.recancel`.
fn symbolizeWithCancelPending(io: std.Io, addresses: []const usize, started: *std.Io.Event, out: *[]const u8) void {
    started.set(io);
    var never: std.Io.Event = .unset;
    never.wait(io) catch io.recancel();
    out.* = addressesText(testing.allocator, addresses) catch "";
}

test "addressesText symbolizes a trace on a thread with a cancel pending, and debug info stays readable after" {
    var addresses: []const usize = &.{};
    pendingCancelLeaf() catch {
        addresses = try captureTrace(testing.allocator, @errorReturnTrace());
    };
    defer testing.allocator.free(addresses);
    if (addresses.len == 0) return; // no error return tracing in this build
    const io = testing.io;
    var started: std.Io.Event = .unset;
    var canceled_text: []const u8 = "";
    var task = try io.concurrent(symbolizeWithCancelPending, .{ io, addresses, &started, &canceled_text });
    try started.wait(io);
    task.cancel(io);
    defer if (canceled_text.len > 0) testing.allocator.free(canceled_text);
    // The cancel belongs to the task, not to reading debug info: std's own trace printers
    // block cancelation around it. Read with the cancel pending, the executable's debug info
    // fails to load, and std keeps that failure: no trace in the process symbolizes again.
    const later = try addressesText(testing.allocator, addresses);
    defer testing.allocator.free(later);
    try testing.expect(std.mem.indexOf(u8, later, "pendingCancelLeaf") != null);
    try testing.expect(std.mem.indexOf(u8, canceled_text, "pendingCancelLeaf") != null);
}

const debug_info_lock = @import("debug_info_lock.zig");

/// The lock of the SDK's debug info reader (`sdk_debug_info`), for the tests that hold it the
/// way a slow first read does: SlowFirstRead, StoppedWhileReading, WaitingForRead,
/// StoppedActivityWorker. Whether std's reader is reached through the hang report's forwarding
/// wrapper (this project's test runner) or directly (Zig's own runner, `zig build tsan`) is
/// resolved in debug_info_lock.zig.
const DebugInfoLock = struct {
    /// Whether a test can hold the reader's lock here (see `debug_info_lock.holdable`): false on
    /// Linux, whose reader has a read-write lock instead, and outside Debug.
    const holdable = debug_info_lock.holdable;

    /// The reader's lock. Only call it where `holdable` is true.
    fn mutex() *std.Io.Mutex {
        return debug_info_lock.mutex(&sdk_debug_info);
    }
};

/// An activity that fails while the executable's debug info is still being read for the first
/// time: `SlowFirstRead`'s test holds the SDK's debug info reader the way a slow first load
/// does, from before the worker starts until the workflow has seen the activity's failure.
/// The failure must not wait for the read: under load that wait outlasted a 2 s heartbeat
/// timeout, the server timed the attempt out and retried an activity whose failure was
/// non-retryable.
const SlowFirstRead = struct {
    const activity_mod = @import("activity.zig");
    const workflow_mod = @import("workflow.zig");

    /// The most the test holds the reader, below `Order`'s 60 s StartToClose timeout: an
    /// activity that waits for the reader fails the test with `timed_out` set rather than
    /// with an activity timeout.
    const hold_limit: std.Io.Duration = .fromSeconds(20);

    var held: std.Io.Event = .unset;
    var seen: std.Io.Event = .unset;
    /// Whether `hold` let go of the reader because `hold_limit` passed, not because the
    /// workflow saw the failure.
    var timed_out = false;

    /// Fails on every attempt (attempts count from 1). Takes the attempt so that its code
    /// isn't that of `pendingCancelLeaf`: in ReleaseSafe a leaf that only returns an error
    /// compiles to the same instructions as any other, and the linker keeps one of them, so
    /// the other test's trace would name this function.
    noinline fn declined(attempt: u32) error{Declined}!void {
        if (attempt > 0) return error.Declined;
    }

    fn charge(ctx: *activity_mod.Context) !void {
        try declined(ctx.info().attempt);
    }
    const Charge = activity_mod.Def("SlowFirstReadCharge", charge);

    /// Returns the stack trace of the activity's failure. No heartbeat timeout and one
    /// attempt, so the test itself races no short timer.
    fn order(ctx: *workflow_mod.Context) ![]const u8 {
        const charged = ctx.executeActivity(Charge, .{ .start_to_close_timeout = .fromSeconds(60), .retry_policy = .{ .maximum_attempts = 1 } }, .{});
        charged.get() catch |err| switch (err) {
            error.ActivityFailed => {
                seen.set(ctx.io());
                return rootCause(charged.failure().?).stack_trace;
            },
            else => return err,
        };
        return "charged";
    }
    const Order = workflow_mod.Def("SlowFirstReadOrder", order);

    /// Holds the SDK's reader until `seen` is set (by the workflow, or by the test's error
    /// paths) or `hold_limit` passes, and records which in `timed_out`. Allocates and logs
    /// nothing while it holds the lock.
    fn hold() void {
        const io = std.Options.debug_io;
        const mutex = DebugInfoLock.mutex();
        mutex.lockUncancelable(io);
        defer mutex.unlock(io);
        held.set(io);
        seen.waitTimeout(io, .{ .duration = .{ .raw = hold_limit, .clock = .awake } }) catch {
            timed_out = true;
        };
    }
};

test "an activity that fails while the executable's debug info is still loading completes without waiting for it, and later failures carry their stack traces" {
    if (comptime !std.options.allow_stack_tracing or std.debug.SelfInfo == void) return error.SkipZigTest;
    if (@errorReturnTrace() == null) return error.SkipZigTest;
    SlowFirstRead.held = .unset;
    SlowFirstRead.seen = .unset;
    SlowFirstRead.timed_out = false;
    // An earlier test or worker may have ended a read already: answer as if none had.
    test_debug_info_unloaded = true;
    defer test_debug_info_unloaded = false;
    const env = try @import("testing.zig").WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(SlowFirstRead.Order);
    try env.registerActivity(SlowFirstRead.Charge);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Where the reader's lock can be held, the read is also "in progress": a failure that
    // waited for it would block until `hold_limit`.
    var holder: ?std.Io.Future(void) = if (comptime DebugInfoLock.holdable) try testing.io.concurrent(SlowFirstRead.hold, .{}) else null;
    defer if (holder) |*h| {
        SlowFirstRead.seen.set(testing.io);
        h.await(testing.io);
    };
    if (holder != null) try SlowFirstRead.held.wait(testing.io);
    // The worker starts here, while the debug info is still "loading".
    const first = try env.executeWorkflow(SlowFirstRead.Order, .{}, arena.allocator(), null);
    if (holder) |*h| {
        h.await(testing.io);
        holder = null;
        if (SlowFirstRead.timed_out) {
            std.debug.print("the activity's failure waited for the debug info read\n", .{});
            return error.TestUnexpectedResult;
        }
    }
    try testing.expectEqualStrings("", first);

    test_debug_info_unloaded = false;
    // Ends a read, as the worker's own read does once it finishes.
    _ = try addressesText(arena.allocator(), &.{@returnAddress()});
    const trace = try env.executeWorkflow(SlowFirstRead.Order, .{}, arena.allocator(), null);
    if (std.mem.indexOf(u8, trace, "failure.zig:") == null or std.mem.indexOf(u8, trace, "declined") == null) {
        std.debug.print("the activity's failure arrived without its stack trace:\n{s}\n", .{trace});
        return error.TestUnexpectedResult;
    }
}

/// A workflow that fails, and an update that fails, while the executable's debug info is still
/// being read for the first time. Its first test holds the SDK's reader as `SlowFirstRead`'s
/// does. A workflow task completion that waited for the read outlasted the 10 s workflow task
/// timeout under load: the server timed the task out, and attempt 2 ran the workflow code, and
/// logged its error, a second time.
const SlowFirstReadWorkflow = struct {
    const workflow_mod = @import("workflow.zig");

    const message = "refused: the order has no items";

    /// Takes the attempt for the same reason as `SlowFirstRead.declined`: so that the linker
    /// doesn't fold it into another leaf that only returns an error.
    noinline fn empty(attempt: u32) error{EmptyOrder}!void {
        if (attempt > 0) return error.EmptyOrder;
    }

    /// Logs once per non-replay execution, then fails.
    fn refuse(ctx: *workflow_mod.Context) !void {
        ctx.logger().err(message, .{});
        try empty(ctx.info().attempt);
    }
    const Refuse = workflow_mod.Def("SlowFirstReadRefuse", refuse);

    const Check = workflow_mod.UpdateDef("SlowFirstReadCheck", fn () void);
    const Done = workflow_mod.SignalDef("SlowFirstReadDone", fn () void);

    const State = struct {
        done: bool = false,
        attempt: u32,

        fn check(s: *State) !void {
            try empty(s.attempt);
        }
        fn finish(s: *State) void {
            s.done = true;
        }
        fn finished(s: *State) bool {
            return s.done;
        }
    };

    /// Answers `Check` with a failure until `Done` arrives.
    fn store(ctx: *workflow_mod.Context) !void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .attempt = ctx.info().attempt };
        try ctx.setUpdateHandler(Check, s, State.check);
        try ctx.setSignalHandler(Done, s, State.finish);
        try ctx.await(s, State.finished);
    }
    const Store = workflow_mod.Def("SlowFirstReadStore", store);
};

test "a workflow that fails while the executable's debug info is still loading completes its task without waiting for it and logs once, and later failures carry their stack traces" {
    if (comptime !std.options.allow_stack_tracing or std.debug.SelfInfo == void) return error.SkipZigTest;
    if (@errorReturnTrace() == null) return error.SkipZigTest;
    const testing_mod = @import("testing.zig");
    SlowFirstRead.held = .unset;
    SlowFirstRead.seen = .unset;
    SlowFirstRead.timed_out = false;
    // An earlier test or worker may have ended a read already: answer as if none had.
    test_debug_info_unloaded = true;
    defer test_debug_info_unloaded = false;
    // The workflow logs at error level, which fails a Zig test through `std.log`; the recorder
    // keeps the records instead. It must outlive the environment.
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    const env = try testing_mod.WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{ .logger = recorder.sink() });
    defer env.deinit();
    try env.registerWorkflow(SlowFirstReadWorkflow.Refuse);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Where the reader's lock can be held, the read is also "in progress": a workflow task
    // completion that waited for it would block until `hold_limit`, past the workflow task
    // timeout, and the task's second attempt would run the workflow again.
    var holder: ?std.Io.Future(void) = if (comptime DebugInfoLock.holdable) try testing.io.concurrent(SlowFirstRead.hold, .{}) else null;
    defer if (holder) |*h| {
        SlowFirstRead.seen.set(testing.io);
        h.await(testing.io);
    };
    if (holder != null) try SlowFirstRead.held.wait(testing.io);
    var failure: ?Failure = null;
    try testing.expectError(error.WorkflowFailed, env.executeWorkflow(SlowFirstReadWorkflow.Refuse, .{}, a, &failure));
    if (holder) |*h| {
        SlowFirstRead.seen.set(testing.io);
        h.await(testing.io);
        holder = null;
    }
    if (SlowFirstRead.timed_out) {
        std.debug.print("the workflow's failure waited for the debug info read\n", .{});
        return error.TestUnexpectedResult;
    }
    try testing.expectEqual(1, recorder.count(.err, SlowFirstReadWorkflow.message));
    try testing.expectEqualStrings("", failure.?.stack_trace);

    test_debug_info_unloaded = false;
    // Ends a read, as the worker's own read does once it finishes.
    _ = try addressesText(a, &.{@returnAddress()});
    failure = null;
    try testing.expectError(error.WorkflowFailed, env.executeWorkflow(SlowFirstReadWorkflow.Refuse, .{}, a, &failure));
    const trace = failure.?.stack_trace;
    if (std.mem.indexOf(u8, trace, "failure.zig:") == null or std.mem.indexOf(u8, trace, "empty") == null) {
        std.debug.print("the workflow's failure arrived without its stack trace:\n{s}\n", .{trace});
        return error.TestUnexpectedResult;
    }
}

test "an update that fails while the executable's debug info is still loading is answered without a stack trace" {
    if (comptime !std.options.allow_stack_tracing or std.debug.SelfInfo == void) return error.SkipZigTest;
    if (@errorReturnTrace() == null) return error.SkipZigTest;
    // An earlier test or worker may have ended a read already: answer as if none had.
    test_debug_info_unloaded = true;
    defer test_debug_info_unloaded = false;
    const env = try @import("testing.zig").WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(SlowFirstReadWorkflow.Store);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var run = try env.startWorkflow(SlowFirstReadWorkflow.Store, .{ .task_queue = "" }, .{});
    defer run.deinit();
    var checked = try env.client.updateWorkflow(SlowFirstReadWorkflow.Check, run.id, run.run_id, .{}, .{});
    defer checked.deinit();
    try testing.expectError(error.UpdateFailed, checked.get(a));
    try testing.expectEqualStrings("EmptyOrder", checked.failure().?.message);
    try testing.expectEqualStrings("", checked.failure().?.stack_trace);
    try env.client.signalWorkflow(SlowFirstReadWorkflow.Done, run.id, run.run_id, .{});
    try env.getResult(SlowFirstReadWorkflow.Store, &run, a, null);
}

/// A worker stopped before it runs, while the executable's debug info is still being read for
/// the first time: `StoppedWhileReading`'s test holds the SDK's debug info reader the way a
/// slow first load does (seconds on a loaded runner, past 10 s on an x86_64 macOS runner).
const StoppedWhileReading = struct {
    const workflow_mod = @import("workflow.zig");

    /// How long the test holds the reader at most, as a first load on a slow runner would.
    const hold_limit: std.Io.Duration = .fromSeconds(12);

    var held: std.Io.Event = .unset;
    var returned: std.Io.Event = .unset;

    fn idle(_: *workflow_mod.Context) ![]const u8 {
        return "idle";
    }
    const Idle = workflow_mod.Def("StoppedWhileReadingIdle", idle);

    /// Holds the SDK's reader until `run` returned, or `hold_limit`. Allocates nothing while
    /// it holds it.
    fn hold() void {
        const io = std.Options.debug_io;
        const mutex = DebugInfoLock.mutex();
        mutex.lockUncancelable(io);
        defer mutex.unlock(io);
        held.set(io);
        returned.waitTimeout(io, .{ .duration = .{ .raw = hold_limit, .clock = .awake } }) catch {};
    }
};

test "a worker stopped before run returns from run at once while the executable's debug info is still loading" {
    if (comptime !DebugInfoLock.holdable) return error.SkipZigTest;
    if (@errorReturnTrace() == null) return error.SkipZigTest;
    const client_mod = @import("client.zig");
    const worker_mod = @import("worker.zig");
    // The abandoned connection is logged as a warning.
    testing.log_level = .err;
    StoppedWhileReading.held = .unset;
    StoppedWhileReading.returned = .unset;
    // A listener that never accepts: connecting waits until the client gives up.
    const any: std.Io.net.IpAddress = try .parseIp4("127.0.0.1", 0);
    var silent = try any.listen(testing.io, .{});
    defer silent.deinit(testing.io);
    var buf: [32]u8 = undefined;
    const host_port = try std.fmt.bufPrint(&buf, "127.0.0.1:{d}", .{silent.socket.address.getPort()});
    var client = try client_mod.Client.init(testing.allocator, testing.io, .{ .host_port = host_port, .core_log_level = null, .rpc_timeout = .fromSeconds(20) });
    defer client.close();
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &client, "stopped-while-reading", .{});
    defer w.deinit();
    try w.registerWorkflow(StoppedWhileReading.Idle);

    var holder = try testing.io.concurrent(StoppedWhileReading.hold, .{});
    defer holder.await(testing.io);
    defer StoppedWhileReading.returned.set(testing.io);
    try StoppedWhileReading.held.wait(testing.io);
    // `run` documents that a worker stopped before its client connected returns at once.
    w.stop();
    const start = std.Io.Clock.awake.now(testing.io);
    const result = w.run();
    const waited = start.durationTo(std.Io.Clock.awake.now(testing.io));
    StoppedWhileReading.returned.set(testing.io);
    if (waited.nanoseconds >= 5 * std.time.ns_per_s) {
        std.debug.print("run took {d} ms to return after stop while the debug info was loading\n", .{waited.toMilliseconds()});
        return error.TestUnexpectedResult;
    }
    try result;
}

/// A worker stopped after it connected and created its core, while the process's first read
/// of the executable's debug info is still running: `WaitingForRead`'s test holds the SDK's
/// debug info reader the way a slow first load does.
const WaitingForRead = struct {
    /// How long the test holds the reader at most, as a first load on a slow runner would.
    const hold_limit: std.Io.Duration = .fromSeconds(12);

    var held: std.Io.Event = .unset;
    var returned: std.Io.Event = .unset;

    /// Holds the SDK's reader until `run` returned, or `hold_limit`. Allocates nothing while
    /// it holds it.
    fn hold() void {
        const io = std.Options.debug_io;
        const mutex = DebugInfoLock.mutex();
        mutex.lockUncancelable(io);
        defer mutex.unlock(io);
        held.set(io);
        returned.waitTimeout(io, .{ .duration = .{ .raw = hold_limit, .clock = .awake } }) catch {};
    }
};

test "a worker stopped while the process's first read of its debug info is still running returns from run at once" {
    if (comptime !DebugInfoLock.holdable) return error.SkipZigTest;
    if (@errorReturnTrace() == null) return error.SkipZigTest;
    const worker_mod = @import("worker.zig");
    WaitingForRead.held = .unset;
    WaitingForRead.returned = .unset;
    const env = try @import("testing.zig").WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &env.client, "stopped-while-waiting-for-read", .{});
    defer w.deinit();
    try w.registerWorkflow(StoppedWhileReading.Idle);

    var holder = try testing.io.concurrent(WaitingForRead.hold, .{});
    defer holder.await(testing.io);
    defer WaitingForRead.returned.set(testing.io);
    try WaitingForRead.held.wait(testing.io);
    var running = try testing.io.concurrent(worker_mod.Worker.run, .{&w});
    // Until `run` has connected and created its core.
    const deadline = std.Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(30), .clock = .awake });
    while (true) {
        const created = created: {
            w.stop_mutex.lockUncancelable(testing.io);
            defer w.stop_mutex.unlock(testing.io);
            break :created w.core_ptrs[0] != null;
        };
        if (created) break;
        if (deadline.durationFromNow(testing.io).raw.nanoseconds <= 0) {
            w.stop();
            _ = running.await(testing.io) catch {};
            return error.Timeout;
        }
        try testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    w.stop();
    const start = std.Io.Clock.awake.now(testing.io);
    const result = running.await(testing.io);
    const waited = start.durationTo(std.Io.Clock.awake.now(testing.io));
    WaitingForRead.returned.set(testing.io);
    if (waited.nanoseconds >= 5 * std.time.ns_per_s) {
        std.debug.print("run took {d} ms to return after stop while the debug info was loading\n", .{waited.toMilliseconds()});
        return error.TestUnexpectedResult;
    }
    try result;
}

/// A worker with an activity registered, stopped after it connected and created its core,
/// while the process's first read of the executable's debug info is still running:
/// `StoppedActivityWorker`'s test holds the SDK's debug info reader the way a slow first load
/// does.
const StoppedActivityWorker = struct {
    const activity_mod = @import("activity.zig");
    const worker_mod = @import("worker.zig");

    /// How long the test holds the reader at most, as a first load on a slow runner would.
    const hold_limit: std.Io.Duration = .fromSeconds(12);
    /// How long `run` may take to return after `stop`, read included, before the test calls
    /// it hung. A hung `run` can't be cleaned up after, so the test panics.
    const return_limit: std.Io.Duration = .fromSeconds(30);

    var held: std.Io.Event = .unset;
    var returned: std.Io.Event = .unset;

    fn ship(_: *activity_mod.Context) !void {}
    const Ship = activity_mod.Def("StoppedActivityWorkerShip", ship);

    /// Holds the SDK's reader until `run` returned, or `hold_limit`. Allocates nothing while
    /// it holds it.
    fn hold() void {
        const io = std.Options.debug_io;
        const mutex = DebugInfoLock.mutex();
        mutex.lockUncancelable(io);
        defer mutex.unlock(io);
        held.set(io);
        returned.waitTimeout(io, .{ .duration = .{ .raw = hold_limit, .clock = .awake } }) catch {};
    }

    fn run(w: *worker_mod.Worker) worker_mod.Worker.RunError!void {
        defer returned.set(testing.io);
        return w.run();
    }
};

test "a worker with an activity stopped while the process's first read of its debug info is still running returns from run" {
    if (comptime !DebugInfoLock.holdable) return error.SkipZigTest;
    if (@errorReturnTrace() == null) return error.SkipZigTest;
    const worker_mod = StoppedActivityWorker.worker_mod;
    StoppedActivityWorker.held = .unset;
    StoppedActivityWorker.returned = .unset;
    const env = try @import("testing.zig").WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &env.client, "stopped-activity-worker", .{});
    defer w.deinit();
    try w.registerActivity(StoppedActivityWorker.Ship);

    var holder = try testing.io.concurrent(StoppedActivityWorker.hold, .{});
    defer holder.await(testing.io);
    defer StoppedActivityWorker.returned.set(testing.io);
    try StoppedActivityWorker.held.wait(testing.io);
    var running = try testing.io.concurrent(StoppedActivityWorker.run, .{&w});
    // Until `run` has connected and created its core.
    const deadline = std.Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(30), .clock = .awake });
    while (true) {
        const created = created: {
            w.stop_mutex.lockUncancelable(testing.io);
            defer w.stop_mutex.unlock(testing.io);
            break :created w.core_ptrs[0] != null;
        };
        if (created) break;
        if (deadline.durationFromNow(testing.io).raw.nanoseconds <= 0) {
            w.stop();
            _ = running.await(testing.io) catch {};
            return error.Timeout;
        }
        try testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    w.stop();
    StoppedActivityWorker.returned.waitTimeout(testing.io, .{ .duration = .{ .raw = StoppedActivityWorker.return_limit, .clock = .awake } }) catch |err| switch (err) {
        error.Timeout => {
            // Nothing can free a hung worker: end the environment's server first, so it doesn't
            // outlive the test's process.
            env.server.dev.stop(testing.io);
            std.debug.panic("Worker.run didn't return within {d} s of stop: a worker with an activity, stopped while the debug info was loading, hangs", .{StoppedActivityWorker.return_limit.toSeconds()});
        },
        else => |e| return e,
    };
    try running.await(testing.io);
}
