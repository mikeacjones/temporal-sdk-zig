//! Byte buffers crossing the sdk-core C boundary.
//!
//! Ownership rules:
//!
//! - Data passed into the core is borrowed (`TemporalCoreByteArrayRef`). The caller keeps it
//!   alive for the duration the core function documents: until it returns for synchronous
//!   calls, and until the callback fires for asynchronous ones. Build these refs from memory
//!   the caller owns (an arena for the call works well).
//! - Data the core returns (`TemporalCoreByteArray`) is owned by the caller and must be freed
//!   exactly once with `temporal_core_byte_array_free`. Wrap it in `Owned` and call `deinit`.
//!
//! The core turns refs into Rust slices even when they are empty, and a Rust slice may not
//! have a null pointer, so empty refs here always point at a static empty buffer.

const std = @import("std");
const c = @import("core_c");

pub const Ref = c.TemporalCoreByteArrayRef;
pub const RefArray = c.TemporalCoreByteArrayRefArray;
pub const MetadataRef = c.TemporalCoreMetadataRef;

const empty_bytes: [0]u8 = .{};
const empty_refs: [0]Ref = .{};

/// A borrowed view of `bytes` for passing into the core.
pub fn ref(bytes: []const u8) Ref {
    return .{ .data = if (bytes.len == 0) &empty_bytes else bytes.ptr, .size = bytes.len };
}

/// A borrowed view of `refs` for passing into the core.
pub fn refArray(refs: []const Ref) RefArray {
    return .{ .data = if (refs.len == 0) &empty_refs else refs.ptr, .size = refs.len };
}

/// The bytes a ref points to. Only valid while the memory behind the ref is.
pub fn slice(r: Ref) []const u8 {
    if (r.size == 0) return &.{};
    return r.data[0..r.size];
}

pub const MetadataEntry = struct {
    key: []const u8,
    value: []const u8,
};

pub const EncodeError = error{ OutOfMemory, NewlineInKey, NewlineInValue };

/// Encodes gRPC metadata as the core expects: one ref per entry, each `key\nvalue`. The core
/// splits at the first newline, so keys may not contain one; values may. All memory comes
/// from `arena` and must outlive the core call.
pub fn metadata(arena: std.mem.Allocator, entries: []const MetadataEntry) EncodeError!MetadataRef {
    const refs = try arena.alloc(Ref, entries.len);
    for (entries, refs) |e, *r| {
        if (std.mem.indexOfScalar(u8, e.key, '\n') != null) return error.NewlineInKey;
        const joined = try std.mem.concat(arena, u8, &.{ e.key, "\n", e.value });
        r.* = ref(joined);
    }
    return refArray(refs);
}

/// Encodes a string map as `k1\nv1\nk2\nv2`, the core's newline-delimited map (used for
/// metric tags, OTLP headers, and similar). Neither keys nor values may contain a newline.
/// Memory comes from `arena` and must outlive the core call.
pub fn newlineMap(arena: std.mem.Allocator, entries: []const MetadataEntry) EncodeError!Ref {
    var out: std.ArrayList(u8) = .empty;
    for (entries, 0..) |e, i| {
        if (std.mem.indexOfScalar(u8, e.key, '\n') != null) return error.NewlineInKey;
        if (std.mem.indexOfScalar(u8, e.value, '\n') != null) return error.NewlineInValue;
        if (i > 0) try out.append(arena, '\n');
        try out.appendSlice(arena, e.key);
        try out.append(arena, '\n');
        try out.appendSlice(arena, e.value);
    }
    return ref(out.items);
}

/// A byte array the core returned, owned by the caller until `deinit`.
pub const Owned = struct {
    array: *const c.TemporalCoreByteArray,
    /// The runtime that allocated the array. Null for calls made without one (for example
    /// env config loading); freeing works either way, the runtime only recycles the buffer.
    runtime: ?*c.TemporalCoreRuntime,

    /// Takes ownership of `array` if it is non-null.
    pub fn take(runtime: ?*c.TemporalCoreRuntime, array: ?*const c.TemporalCoreByteArray) ?Owned {
        return .{ .array = array orelse return null, .runtime = runtime };
    }

    /// The contents. Valid until `deinit`.
    pub fn bytes(o: Owned) []const u8 {
        if (o.array.size == 0) return &.{};
        return o.array.data[0..o.array.size];
    }

    /// Copies the contents into memory from `gpa`, so the array can be freed right away.
    pub fn dupe(o: Owned, gpa: std.mem.Allocator) error{OutOfMemory}![]u8 {
        return gpa.dupe(u8, o.bytes());
    }

    pub fn deinit(o: Owned) void {
        c.temporal_core_byte_array_free(o.runtime, o.array);
    }
};

/// Frees what a `failure: ?*?[]u8` slot holds and sets it to null; a null `failure` is left
/// alone. Every bridge function that takes such a slot calls this before anything else (see
/// the failure-slot paragraph in the module doc comment of `Worker.zig`), so `gpa` must be the
/// allocator the slot's message came from.
pub fn clearFailure(gpa: std.mem.Allocator, failure: ?*?[]u8) void {
    const f = failure orelse return;
    if (f.*) |m| gpa.free(m);
    f.* = null;
}

/// Checks that every string in `options` is valid UTF-8. On the first that is not, returns
/// `error.InvalidOptions` and `failure` (if given) receives "<what> <path> is not valid UTF-8",
/// allocated with `gpa`, or stays null when that allocation fails. The message names the field
/// only, never the bytes in it. Allocates nothing on success.
///
/// sdk-core's C bridge turns the strings it is given into Rust `&str` without checking them
/// (`ByteArrayRef::to_str` in `crates/sdk-core-c-bridge/src/lib.rs`), and bytes that are not
/// UTF-8 there are undefined behaviour. Run this on an options struct before building the
/// refs from it.
///
/// The walk follows `@TypeOf(options)` in field declaration order:
///
/// - `[]const u8` and `[]u8` (and their sentinel forms) are strings. The empty string is valid.
/// - Other slices and arrays: each element. Structs: each field. Optionals: the payload if
///   present. Tagged unions: the active payload only.
/// - Bools, ints, floats, enums and void are skipped, and so are single-item, many-item and
///   C pointers, which are not followed.
/// - Any other kind of type is a compile error, so a new kind of field forces a decision.
///
/// A path is the field names joined with `.`; a slice or array element appends `[<index>]`
/// and a union payload `.<tag>`; optionals add nothing. `not_text` lists paths that may hold
/// any bytes, written with `[]` in place of each index (for example `"binary_metadata[].value"`);
/// they are not descended into.
///
/// `failure` must be null when this is called (callers clear the slot on entry). For strings
/// passed as call arguments rather than in an options struct, use `checkUtf8Arguments`.
pub fn checkUtf8(
    gpa: std.mem.Allocator,
    comptime what: []const u8,
    options: anytype,
    comptime not_text: []const []const u8,
    failure: ?*?[]u8,
) error{InvalidOptions}!void {
    var indices: [max_utf8_depth]usize = undefined;
    const pattern = findNotUtf8(@TypeOf(options), options, "", 0, not_text, &indices) orelse return;
    if (failure) |f| f.* = std.fmt.allocPrint(gpa, what ++ " {f} is not valid UTF-8", .{Utf8Path{ .pattern = pattern, .indices = &indices }}) catch null;
    return error.InvalidOptions;
}

/// As `checkUtf8`, for strings passed as call arguments rather than in an options struct: the
/// same walk, message ("<what> <path> is not valid UTF-8"), `not_text` and failure-slot rules,
/// but returns `error.InvalidArgument`. Pass an anonymous struct whose fields are the
/// function's own `[]const u8` (or slice) parameters, so each field name is the path, for
/// example `.{ .workflow_id = workflow_id }`. A string literal placed there directly is a
/// single-item pointer, which the walk skips; coerce it to `[]const u8` first.
pub fn checkUtf8Arguments(
    gpa: std.mem.Allocator,
    comptime what: []const u8,
    arguments: anytype,
    comptime not_text: []const []const u8,
    failure: ?*?[]u8,
) error{InvalidArgument}!void {
    checkUtf8(gpa, what, arguments, not_text, failure) catch return error.InvalidArgument;
}

/// How many slices or arrays `checkUtf8` may find nested inside each other.
const max_utf8_depth = 8;

/// The path pattern (with `[]` for each index) of the first string in `value` that is not
/// UTF-8, its indices in `indices[0..]`, or null if every string is.
fn findNotUtf8(
    comptime T: type,
    value: T,
    comptime path: []const u8,
    comptime depth: usize,
    comptime not_text: []const []const u8,
    indices: *[max_utf8_depth]usize,
) ?[]const u8 {
    inline for (not_text) |skip| if (comptime std.mem.eql(u8, skip, path)) return null;
    switch (@typeInfo(T)) {
        .bool, .int, .float, .@"enum", .void => return null,
        .optional => |o| return findNotUtf8(o.child, value orelse return null, path, depth, not_text, indices),
        .@"struct" => |s| {
            inline for (s.field_names) |name| {
                const sub = if (path.len == 0) name else path ++ "." ++ name;
                if (findNotUtf8(@FieldType(T, name), @field(value, name), sub, depth, not_text, indices)) |bad| return bad;
            }
            return null;
        },
        .@"union" => |u| {
            if (u.tag_type == null) @compileError("checkUtf8 cannot tell the active field of the untagged union " ++ @typeName(T));
            switch (value) {
                inline else => |payload, tag| {
                    const name = @tagName(tag);
                    const sub = if (path.len == 0) name else path ++ "." ++ name;
                    return findNotUtf8(@TypeOf(payload), payload, sub, depth, not_text, indices);
                },
            }
        },
        .array => |a| return findNotUtf8Elements(a.child, &value, path, depth, not_text, indices),
        .pointer => |p| switch (p.size) {
            .one, .many, .c => return null,
            .slice => {
                if (p.child == u8) return if (std.unicode.utf8ValidateSlice(value)) null else path;
                return findNotUtf8Elements(p.child, value, path, depth, not_text, indices);
            },
        },
        else => @compileError("checkUtf8 does not know whether " ++ @typeName(T) ++ " at " ++ path ++ " holds text"),
    }
}

fn findNotUtf8Elements(
    comptime E: type,
    elements: []const E,
    comptime path: []const u8,
    comptime depth: usize,
    comptime not_text: []const []const u8,
    indices: *[max_utf8_depth]usize,
) ?[]const u8 {
    if (depth == max_utf8_depth) @compileError("checkUtf8 found slices nested deeper than max_utf8_depth at " ++ path);
    for (elements, 0..) |e, i| {
        indices[depth] = i;
        if (findNotUtf8(E, e, path ++ "[]", depth + 1, not_text, indices)) |bad| return bad;
    }
    return null;
}

/// Formats a `findNotUtf8` pattern with each `[]` replaced by its index.
const Utf8Path = struct {
    pattern: []const u8,
    indices: []const usize,

    pub fn format(p: Utf8Path, w: *std.Io.Writer) std.Io.Writer.Error!void {
        var rest = p.pattern;
        var depth: usize = 0;
        while (std.mem.indexOf(u8, rest, "[]")) |at| : (depth += 1) {
            try w.print("{s}[{d}]", .{ rest[0..at], p.indices[depth] });
            rest = rest[at + 2 ..];
        }
        try w.writeAll(rest);
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "empty refs never carry a null pointer" {
    const r = ref("");
    try testing.expectEqual(@as(usize, 0), r.size);
    try testing.expect(@intFromPtr(r.data) != 0);
    const ra = refArray(&.{});
    try testing.expect(@intFromPtr(ra.data) != 0);
    try testing.expectEqualStrings("", slice(r));
    try testing.expectEqualStrings("abc", slice(ref("abc")));
}

test "metadata entries are key-newline-value, and keys may not contain a newline" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const md = try metadata(a, &.{
        .{ .key = "authorization", .value = "Bearer abc" },
        .{ .key = "x-multiline", .value = "line1\nline2" },
    });
    try testing.expectEqual(@as(usize, 2), md.size);
    try testing.expectEqualStrings("authorization\nBearer abc", slice(md.data[0]));
    try testing.expectEqualStrings("x-multiline\nline1\nline2", slice(md.data[1]));
    try testing.expectError(error.NewlineInKey, metadata(a, &.{.{ .key = "bad\nkey", .value = "v" }}));
}

test "newline maps join keys and values, and reject newlines in either" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const m = try newlineMap(a, &.{ .{ .key = "service", .value = "billing" }, .{ .key = "env", .value = "prod" } });
    try testing.expectEqualStrings("service\nbilling\nenv\nprod", slice(m));
    try testing.expectEqualStrings("", slice(try newlineMap(a, &.{})));
    try testing.expectError(error.NewlineInValue, newlineMap(a, &.{.{ .key = "k", .value = "a\nb" }}));
}

test "byte arrays returned by the core are read and freed" {
    // Env config loading needs no runtime and returns JSON on success or a message on failure.
    const good = c.temporal_core_client_env_config_load(&.{
        .path = ref(""),
        .data = ref(
            \\[profile.default]
            \\address = "localhost:7233"
            \\namespace = "samples"
        ),
        .config_file_strict = false,
        .env_vars = ref(""),
    });
    try testing.expect(good.fail == null);
    const json = Owned.take(null, good.success).?;
    defer json.deinit();
    try testing.expect(std.mem.indexOf(u8, json.bytes(), "\"samples\"") != null);

    const bad = c.temporal_core_client_env_config_load(&.{
        .path = ref(""),
        .data = ref("[profile.default\naddress ="),
        .config_file_strict = true,
        .env_vars = ref(""),
    });
    try testing.expect(bad.success == null);
    const message = Owned.take(null, bad.fail).?;
    defer message.deinit();
    try testing.expect(message.bytes().len > 0);
    const copy = try message.dupe(testing.allocator);
    defer testing.allocator.free(copy);
    try testing.expectEqualStrings(message.bytes(), copy);
}

// Writers set the slot without freeing it, so a slot reused across calls leaked the earlier
// message, and a call that couldn't copy its own left the earlier text behind.
test "clearFailure frees and nulls a slot's message and accepts no slot" {
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    clearFailure(testing.allocator, &failure);
    try testing.expectEqual(null, failure);
    clearFailure(testing.allocator, &failure);
    try testing.expectEqual(null, failure);
    clearFailure(testing.allocator, null);
}

fn expectUtf8Failure(expected: ?[]const u8, options: anytype, comptime not_text: []const []const u8) !void {
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    if (expected) |message| {
        try testing.expectError(error.InvalidOptions, checkUtf8(testing.allocator, "test option", options, not_text, &failure));
        try testing.expectEqualStrings(message, failure orelse return error.TestExpectedMessage);
    } else {
        try checkUtf8(testing.allocator, "test option", options, not_text, &failure);
        try testing.expectEqual(null, failure);
    }
}

// sdk-core reads every string it is given as UTF-8 without checking (`from_utf8_unchecked`),
// so the bridge checks the options it hands over, naming the field but never its bytes.
test "checkUtf8 finds the first string that is not UTF-8 and names its path" {
    const Inner = struct { build_id: []const u8 = "", count: u32 = 0 };
    const Entry = struct { key: []const u8, value: []const u8 };
    const Options = struct {
        name: []const u8 = "ok",
        flag: bool = true,
        ratio: f64 = 0.5,
        kind: enum { a, b } = .a,
        nothing: void = {},
        nested: Inner = .{},
        maybe: ?Inner = null,
        choice: union(enum) { none: void, deployment: Inner } = .none,
        list: []const []const u8 = &.{},
        entries: []const Entry = &.{},
        fixed: [2][]const u8 = .{ "", "" },
        pointer: ?*const []const u8 = null,
        opaque_ptr: ?*anyopaque = null,
        callback: ?*const fn () void = null,
        mutable: []u8 = &.{},
    };
    const bad = "\xff";
    var buf = "ok\xc3".*;

    // Valid, including the empty string and non-ASCII.
    try expectUtf8Failure(null, Options{}, &.{});
    try expectUtf8Failure(null, Options{ .name = "", .list = &.{ "größe", "名前" }, .maybe = .{ .build_id = "é" } }, &.{});

    try expectUtf8Failure("test option name is not valid UTF-8", Options{ .name = bad }, &.{});
    try expectUtf8Failure("test option nested.build_id is not valid UTF-8", Options{ .nested = .{ .build_id = bad } }, &.{});
    try expectUtf8Failure("test option maybe.build_id is not valid UTF-8", Options{ .maybe = .{ .build_id = bad } }, &.{});
    try expectUtf8Failure("test option choice.deployment.build_id is not valid UTF-8", Options{ .choice = .{ .deployment = .{ .build_id = bad } } }, &.{});
    try expectUtf8Failure("test option list[2] is not valid UTF-8", Options{ .list = &.{ "a", "b", bad } }, &.{});
    try expectUtf8Failure("test option entries[1].value is not valid UTF-8", Options{ .entries = &.{ .{ .key = "k", .value = "v" }, .{ .key = "k", .value = bad } } }, &.{});
    try expectUtf8Failure("test option fixed[1] is not valid UTF-8", Options{ .fixed = .{ "", bad } }, &.{});
    try expectUtf8Failure("test option mutable is not valid UTF-8", Options{ .mutable = &buf }, &.{});
    // The first in declaration order wins.
    try expectUtf8Failure("test option name is not valid UTF-8", Options{ .name = bad, .list = &.{bad} }, &.{});
    // A truncated sequence is not valid either.
    try expectUtf8Failure("test option name is not valid UTF-8", Options{ .name = "caf\xc3" }, &.{});

    // Opted-out paths are skipped, at any index; others in the same element are not.
    const binary: Options = .{ .entries = &.{ .{ .key = "k", .value = "v" }, .{ .key = "k", .value = bad } } };
    try expectUtf8Failure(null, binary, &.{"entries[].value"});
    try expectUtf8Failure(null, binary, &.{"entries"});
    try expectUtf8Failure("test option entries[0].key is not valid UTF-8", Options{ .entries = &.{.{ .key = bad, .value = bad }} }, &.{"entries[].value"});
    try expectUtf8Failure(null, Options{ .maybe = .{ .build_id = bad } }, &.{"maybe.build_id"});

    // Pointers are not followed.
    const pointee: []const u8 = bad;
    try expectUtf8Failure(null, Options{ .pointer = &pointee }, &.{});
}

test "checkUtf8 indexes nested slices and works on a bare slice" {
    const Row = struct { cells: []const []const u8 };
    try expectUtf8Failure("test option rows[1].cells[2] is not valid UTF-8", struct { rows: []const Row }{ .rows = &.{
        .{ .cells = &.{"a"} },
        .{ .cells = &.{ "a", "b", "\xfe" } },
    } }, &.{});
    try expectUtf8Failure("test option [1] is not valid UTF-8", @as([]const []const u8, &.{ "a", "\x80" }), &.{});
}

test "checkUtf8 still returns InvalidOptions without a slot or when the message can't be allocated" {
    const Options = struct { name: []const u8 };
    try testing.expectError(error.InvalidOptions, checkUtf8(testing.allocator, "test option", Options{ .name = "\xff" }, &.{}, null));
    var failing: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = 0 });
    var failure: ?[]u8 = null;
    try testing.expectError(error.InvalidOptions, checkUtf8(failing.allocator(), "test option", Options{ .name = "\xff" }, &.{}, &failure));
    try testing.expectEqual(null, failure);
    // Success allocates nothing.
    try checkUtf8(failing.allocator(), "test option", Options{ .name = "ok" }, &.{}, &failure);
    try testing.expectEqual(null, failure);
}

// Strings passed as call arguments (a workflow ID, a method name, metadata) reached sdk-core
// unchecked, where a byte that is not UTF-8 is undefined behaviour in `to_str`.
test "checkUtf8Arguments names the argument that is not UTF-8 and returns InvalidArgument" {
    const Entry = struct { key: []const u8, value: []const u8 };
    const bad: []const u8 = "\xff";
    const good: []const u8 = "wf-1";
    const empty: []const u8 = "";
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);

    try checkUtf8Arguments(testing.allocator, "test argument", .{ .workflow_id = good }, &.{}, &failure);
    try checkUtf8Arguments(testing.allocator, "test argument", .{ .workflow_id = empty }, &.{}, &failure);
    try testing.expectEqual(null, failure);

    try testing.expectError(error.InvalidArgument, checkUtf8Arguments(testing.allocator, "test argument", .{ .workflow_id = bad }, &.{}, &failure));
    try testing.expectEqualStrings("test argument workflow_id is not valid UTF-8", failure orelse return error.TestExpectedMessage);
    clearFailure(testing.allocator, &failure);

    const entries: []const Entry = &.{ .{ .key = "k", .value = "v" }, .{ .key = "k", .value = "\xff\x00" } };
    try testing.expectError(error.InvalidArgument, checkUtf8Arguments(testing.allocator, "test argument", .{ .metadata = entries }, &.{}, &failure));
    try testing.expectEqualStrings("test argument metadata[1].value is not valid UTF-8", failure orelse return error.TestExpectedMessage);
    clearFailure(testing.allocator, &failure);
    try checkUtf8Arguments(testing.allocator, "test argument", .{ .binary_metadata = entries }, &.{"binary_metadata[].value"}, &failure);
    try testing.expectEqual(null, failure);

    // No slot: still the error, and nothing allocated.
    try testing.expectError(error.InvalidArgument, checkUtf8Arguments(testing.allocator, "test argument", .{ .workflow_id = bad }, &.{}, null));
}
