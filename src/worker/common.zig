//! The small readers of serialized protobuf, and the list of registered names, that the
//! worker and its activity runner (`ActivityRunner.zig`) both use.
//!
//! Internal: not reachable from `@import("temporal")`.
const std = @import("std");
const Allocator = std.mem.Allocator;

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
