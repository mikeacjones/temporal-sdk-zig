//! Internal worker helpers: small readers of serialized protobuf, the list of registered
//! names, and per-item payload coding (`codeWithOwnContexts`).
//!
//! Internal: not reachable from `@import("temporal")`.
const std = @import("std");
const converter = @import("../converter.zig");
const payload_pass = @import("../converter/storage.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The run ID of a serialized WorkflowActivation (field 1), read without decoding or
/// allocating; null if it is missing, empty, or the bytes are malformed.
pub fn runId(bytes: []const u8) ?[]const u8 {
    const id = bytesField(bytes, 1) orelse return null;
    return if (id.len > 0) id else null;
}

/// The first length-delimited field `number` of serialized protobuf `bytes`, read without
/// decoding or allocating. A field that is present but empty gives an empty slice; a missing
/// field, or malformed bytes before it, gives null.
pub fn bytesField(bytes: []const u8, number: u64) ?[]const u8 {
    var i: usize = 0;
    while (i < bytes.len) {
        const field = nextField(bytes, &i) orelse return null;
        if (field.number == number) switch (field.value) {
            .bytes => |b| return b,
            else => {},
        };
    }
    return null;
}

/// The first varint field `number` of serialized protobuf `bytes`, read as `bytesField` reads
/// its field; null if it is missing or the bytes before it are malformed.
pub fn varintField(bytes: []const u8, number: u64) ?u64 {
    var i: usize = 0;
    while (i < bytes.len) {
        const field = nextField(bytes, &i) orelse return null;
        if (field.number == number) switch (field.value) {
            .varint => |v| return v,
            else => {},
        };
    }
    return null;
}

/// The protobuf field at `i.*`, which is moved past it; null for malformed bytes.
fn nextField(bytes: []const u8, i: *usize) ?struct { number: u64, value: union(enum) { varint: u64, bytes: []const u8, fixed } } {
    const tag = readVarint(bytes, i) orelse return null;
    const number = tag >> 3;
    switch (tag & 7) {
        0 => return .{ .number = number, .value = .{ .varint = readVarint(bytes, i) orelse return null } },
        2 => {
            const len = std.math.cast(usize, readVarint(bytes, i) orelse return null) orelse return null;
            if (len > bytes.len - i.*) return null;
            defer i.* += len;
            return .{ .number = number, .value = .{ .bytes = bytes[i.*..][0..len] } };
        },
        1, 5 => |t| {
            const size: usize = if (t == 1) 8 else 4;
            if (size > bytes.len - i.*) return null;
            i.* += size;
            return .{ .number = number, .value = .fixed };
        },
        else => return null,
    }
}

fn readVarint(bytes: []const u8, i: *usize) ?u64 {
    var value: u64 = 0;
    var shift: u7 = 0;
    while (shift < 64) : (shift += 7) {
        if (i.* >= bytes.len) return null;
        const b = bytes[i.*];
        i.* += 1;
        value |= @as(u64, b & 0x7f) << @intCast(shift);
        if (b & 0x80 == 0) return value;
    }
    return null;
}

pub fn registeredNames(a: Allocator, map: anytype) error{OutOfMemory}![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var it = map.keyIterator();
    while (it.next()) |k| {
        if (out.items.len > 0) try out.appendSlice(a, ", ");
        try out.appendSlice(a, k.*);
    }
    return out.items;
}

/// Codes `msg` (`.encode` or `.decode`) with `run_context`, except the items of `list`, a list
/// inside `msg`, that `contextOf` gives a context of their own or, when encoding, that
/// `headerFieldsOf` names header fields to encode for: each of those is coded alone, with its
/// context (or `run_context`) and those names. When an item carries `event_group_markers`,
/// those markers stay on the outer pass and are coded with `run_context` and no header fields,
/// since they belong to the calling workflow's history. An encoding pass leaves every other
/// header field as it is; a decoding pass decodes them all. `list` is replaced by a copy
/// first, so the caller's items are left as they were. `a` must be an arena allocator.
pub fn codeWithOwnContexts(
    comptime Msg: type,
    msg: *Msg,
    list: anytype,
    comptime contextOf: anytype,
    comptime headerFieldsOf: anytype,
    ctx: anytype,
    pipeline: payload_pass.Pipeline,
    a: Allocator,
    io: Io,
    run_context: *const converter.Context,
    comptime direction: enum { encode, decode },
) converter.StoredPayloadsError!void {
    const Code = struct {
        fn code(comptime T: type, m: *T, cs: payload_pass.Pipeline, arena: Allocator, i: Io, context: *const converter.Context, header_fields: []const []const u8) converter.StoredPayloadsError!void {
            return switch (direction) {
                .encode => payload_pass.encodeMessage(T, m, cs, arena, i, context, header_fields),
                .decode => payload_pass.decodeMessage(T, m, cs, arena, i, context),
            };
        }
    };
    const Item = @typeInfo(@TypeOf(list.items)).pointer.child;
    const has_markers = @hasField(Item, "event_group_markers");
    const items = try a.dupe(Item, list.items);
    list.* = .fromOwnedSlice(items);
    var own: std.ArrayList(struct { index: usize, item: Item }) = .empty;
    for (items, 0..) |*item, i| {
        const own_context = contextOf(ctx, item);
        const header_fields: []const []const u8 = if (direction == .encode) headerFieldsOf(ctx, item) else &.{};
        if (own_context == null and header_fields.len == 0) continue;
        var copy = item.*;
        const placeholder: Item = if (has_markers) blk: {
            const markers = copy.event_group_markers;
            copy.event_group_markers = .empty;
            break :blk .{ .event_group_markers = markers };
        } else .{};
        try Code.code(Item, &copy, pipeline, a, io, own_context orelse run_context, header_fields);
        try own.append(a, .{ .index = i, .item = copy });
        item.* = placeholder;
    }
    try Code.code(Msg, msg, pipeline, a, io, run_context, &.{});
    // Coding copied the list, keeping its length and order; the items coded alone go back
    // into the copy, keeping the markers coded under `run_context`.
    for (own.items) |o| {
        if (has_markers) {
            var restored = o.item;
            restored.event_group_markers = list.items[o.index].event_group_markers;
            list.items[o.index] = restored;
        } else {
            list.items[o.index] = o.item;
        }
    }
}
