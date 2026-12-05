//! Deterministic views of hash maps for workflow code: `sortedKeys` and `sortedEntries`
//! return a map's keys or entries sorted by key, so a loop over them runs in the same order
//! on every replay. Iterating a `std.HashMap` directly visits its entries in an order that
//! depends on the hash function and on the order of earlier inserts and removals, which can
//! differ between the original run and a replay.
//!
//! Both are pure, keep nothing between calls and may be called from any thread. A key type
//! with no order is a compile error, for example (a fixture can't be a runtime test):
//!
//!     var map: std.AutoHashMap(bool, u8) = .init(gpa);
//!     _ = try sortedKeys(arena, &map);
//!     // error: workflow.sortedKeys: key type bool has no order; keys must be an integer, an enum or []const u8

const std = @import("std");
const Allocator = std.mem.Allocator;

/// The keys of `map`, sorted ascending, in a slice allocated from `arena`.
///
/// `map` is a map or a single-item pointer to one: `std.HashMap`, `std.AutoHashMap`,
/// `std.StringHashMap`, their `Unmanaged` forms, `std.ArrayHashMapUnmanaged`,
/// `std.AutoArrayHashMapUnmanaged` or `std.StringArrayHashMapUnmanaged`. Integers sort
/// numerically, enums by their integer value, and `[]const u8` keys bytewise. Any other key
/// type is a compile error. The slice is one allocation of `map.count()` keys; nothing is
/// left allocated when it fails. String keys still point into the memory the map's keys
/// point to.
pub fn sortedKeys(arena: Allocator, map: anytype) error{OutOfMemory}![]KeyOf(@TypeOf(map)) {
    const K = KeyOf(@TypeOf(map));
    comptime checkOrdered(K, "sortedKeys");
    const keys = try arena.alloc(K, map.count());
    var it = map.iterator();
    for (keys) |*key| key.* = it.next().?.key_ptr.*;
    std.debug.assert(it.next() == null);
    std.mem.sortUnstable(K, keys, {}, keyLessThan(K));
    return keys;
}

/// The entries of `map` as `KV` copies (`struct { key: K, value: V }`), sorted ascending by
/// key, in a slice allocated from `arena`. `map` and the key order are as for `sortedKeys`.
/// Keys and values are copied by value: string keys, and anything a value points to, still
/// borrow the map's memory.
pub fn sortedEntries(arena: Allocator, map: anytype) error{OutOfMemory}![]MapOf(@TypeOf(map)).KV {
    const Map = MapOf(@TypeOf(map));
    const K = KeyOf(@TypeOf(map));
    comptime checkOrdered(K, "sortedEntries");
    const entries = try arena.alloc(Map.KV, map.count());
    var it = map.iterator();
    for (entries) |*entry| {
        const e = it.next().?;
        entry.* = .{ .key = e.key_ptr.*, .value = e.value_ptr.* };
    }
    std.debug.assert(it.next() == null);
    std.mem.sortUnstable(Map.KV, entries, {}, struct {
        fn lessThan(_: void, a: Map.KV, b: Map.KV) bool {
            return keyLessThan(K)({}, a.key, b.key);
        }
    }.lessThan);
    return entries;
}

/// The map type of `T`: `T` itself, or what a single-item pointer `T` points to. A type
/// without `KV`, `count` and `iterator` is a compile error naming it.
fn MapOf(comptime T: type) type {
    const M = switch (@typeInfo(T)) {
        .pointer => |p| if (p.size == .one) p.child else T,
        else => T,
    };
    const is_map = switch (@typeInfo(M)) {
        .@"struct", .@"union", .@"enum", .@"opaque" => @hasDecl(M, "KV") and @hasDecl(M, "count") and @hasDecl(M, "iterator"),
        else => false,
    };
    if (!is_map) @compileError("workflow.sortedKeys: " ++ @typeName(T) ++ " is not a hash map; pass a std.HashMap, AutoHashMap, StringHashMap, their Unmanaged forms, an array hash map, or a pointer to one");
    return M;
}

/// The key type of the map `T` (see `MapOf`).
fn KeyOf(comptime T: type) type {
    return @FieldType(MapOf(T).KV, "key");
}

/// A compile error naming `K` unless `keyLessThan` can order it.
fn checkOrdered(comptime K: type, comptime caller: []const u8) void {
    const ordered = switch (@typeInfo(K)) {
        .int, .@"enum" => true,
        .pointer => |p| p.size == .slice and p.child == u8,
        else => false,
    };
    if (!ordered) @compileError("workflow." ++ caller ++ ": key type " ++ @typeName(K) ++ " has no order; keys must be an integer, an enum or []const u8");
}

/// Ascending key order: integers numerically, enums by integer value, byte strings bytewise.
fn keyLessThan(comptime K: type) fn (void, K, K) bool {
    return struct {
        fn lessThan(_: void, a: K, b: K) bool {
            return switch (@typeInfo(K)) {
                .int => a < b,
                .@"enum" => @backingInt(a) < @backingInt(b),
                .pointer => std.mem.order(u8, a, b) == .lt,
                else => comptime unreachable,
            };
        }
    }.lessThan;
}

const testing = std.testing;

const Color = enum(u8) { red = 3, green = 1, blue = 2 };

test "sortedKeys and sortedEntries sort an AutoHashMap with integer keys" {
    var map: std.AutoHashMap(i32, u8) = .init(testing.allocator);
    defer map.deinit();
    for ([_]i32{ 40, -7, 0, 1000, 3 }, 0..) |k, i| try map.put(k, @intCast(i));

    const keys = try sortedKeys(testing.allocator, &map);
    defer testing.allocator.free(keys);
    try testing.expectEqualSlices(i32, &.{ -7, 0, 3, 40, 1000 }, keys);

    const entries = try sortedEntries(testing.allocator, map);
    defer testing.allocator.free(entries);
    try testing.expectEqual(5, entries.len);
    const want_values = [_]u8{ 1, 2, 4, 0, 3 };
    for (entries, keys, want_values) |e, k, v| {
        try testing.expectEqual(k, e.key);
        try testing.expectEqual(v, e.value);
    }
}

test "sortedKeys and sortedEntries sort an AutoHashMapUnmanaged with enum keys by value" {
    var map: std.AutoHashMapUnmanaged(Color, []const u8) = .empty;
    defer map.deinit(testing.allocator);
    try map.put(testing.allocator, .red, "r");
    try map.put(testing.allocator, .blue, "b");
    try map.put(testing.allocator, .green, "g");

    const keys = try sortedKeys(testing.allocator, map);
    defer testing.allocator.free(keys);
    try testing.expectEqualSlices(Color, &.{ .green, .blue, .red }, keys);

    const entries = try sortedEntries(testing.allocator, &map);
    defer testing.allocator.free(entries);
    try testing.expectEqualStrings("g", entries[0].value);
    try testing.expectEqualStrings("b", entries[1].value);
    try testing.expectEqualStrings("r", entries[2].value);
}

test "sortedKeys and sortedEntries sort a StringHashMap bytewise" {
    var map: std.StringHashMap(u32) = .init(testing.allocator);
    defer map.deinit();
    for ([_][]const u8{ "beta", "Alpha", "alpha", "", "alphabet", "\xff" }, 0..) |k, i| try map.put(k, @intCast(i));

    const keys = try sortedKeys(testing.allocator, &map);
    defer testing.allocator.free(keys);
    const want = [_][]const u8{ "", "Alpha", "alpha", "alphabet", "beta", "\xff" };
    try testing.expectEqual(want.len, keys.len);
    for (want, keys) |w, k| try testing.expectEqualStrings(w, k);

    const entries = try sortedEntries(testing.allocator, &map);
    defer testing.allocator.free(entries);
    for (want, entries) |w, e| {
        try testing.expectEqualStrings(w, e.key);
        try testing.expectEqual(map.get(w).?, e.value);
    }
}

test "sortedKeys and sortedEntries sort a StringHashMapUnmanaged with mutable string keys" {
    var map: std.HashMapUnmanaged([]u8, u8, struct {
        pub fn hash(_: @This(), s: []u8) u64 {
            return std.hash_map.hashString(s);
        }
        pub fn eql(_: @This(), a: []u8, b: []u8) bool {
            return std.mem.eql(u8, a, b);
        }
    }, std.hash_map.default_max_load_percentage) = .empty;
    defer map.deinit(testing.allocator);
    var b = "b".*;
    var a = "a".*;
    try map.put(testing.allocator, &b, 2);
    try map.put(testing.allocator, &a, 1);

    const entries = try sortedEntries(testing.allocator, &map);
    defer testing.allocator.free(entries);
    try testing.expectEqualStrings("a", entries[0].key);
    try testing.expectEqualStrings("b", entries[1].key);

    var strings: std.StringHashMapUnmanaged(void) = .empty;
    defer strings.deinit(testing.allocator);
    try strings.put(testing.allocator, "z", {});
    try strings.put(testing.allocator, "m", {});
    const keys = try sortedKeys(testing.allocator, strings);
    defer testing.allocator.free(keys);
    try testing.expectEqualStrings("m", keys[0]);
    try testing.expectEqualStrings("z", keys[1]);
}

test "sortedKeys and sortedEntries sort a HashMap with a custom context" {
    const Ctx = struct {
        pub fn hash(_: @This(), k: u64) u64 {
            return k *% 0x9e3779b97f4a7c15;
        }
        pub fn eql(_: @This(), x: u64, y: u64) bool {
            return x == y;
        }
    };
    var map: std.HashMap(u64, bool, Ctx, std.hash_map.default_max_load_percentage) = .init(testing.allocator);
    defer map.deinit();
    for ([_]u64{ 9, std.math.maxInt(u64), 0, 5 }) |k| try map.put(k, k % 2 == 0);

    const keys = try sortedKeys(testing.allocator, &map);
    defer testing.allocator.free(keys);
    try testing.expectEqualSlices(u64, &.{ 0, 5, 9, std.math.maxInt(u64) }, keys);
    const entries = try sortedEntries(testing.allocator, &map);
    defer testing.allocator.free(entries);
    try testing.expect(entries[0].value);
    try testing.expect(!entries[1].value);
}

test "sortedKeys and sortedEntries sort the array hash maps by key, not insertion order" {
    var auto: std.AutoArrayHashMapUnmanaged(u16, u8) = .empty;
    defer auto.deinit(testing.allocator);
    for ([_]u16{ 30, 10, 20 }) |k| try auto.put(testing.allocator, k, @intCast(k / 10));
    const auto_keys = try sortedKeys(testing.allocator, &auto);
    defer testing.allocator.free(auto_keys);
    try testing.expectEqualSlices(u16, &.{ 10, 20, 30 }, auto_keys);
    const auto_entries = try sortedEntries(testing.allocator, auto);
    defer testing.allocator.free(auto_entries);
    for (auto_entries, [_]u8{ 1, 2, 3 }) |e, v| try testing.expectEqual(v, e.value);

    var strings: std.StringArrayHashMapUnmanaged(u8) = .empty;
    defer strings.deinit(testing.allocator);
    try strings.put(testing.allocator, "second", 2);
    try strings.put(testing.allocator, "first", 1);
    const string_entries = try sortedEntries(testing.allocator, &strings);
    defer testing.allocator.free(string_entries);
    try testing.expectEqualStrings("first", string_entries[0].key);
    try testing.expectEqualStrings("second", string_entries[1].key);

    var custom: std.ArrayHashMapUnmanaged(Color, void, std.array_hash_map.AutoContext(Color), false) = .empty;
    defer custom.deinit(testing.allocator);
    try custom.put(testing.allocator, .red, {});
    try custom.put(testing.allocator, .green, {});
    const custom_keys = try sortedKeys(testing.allocator, custom);
    defer testing.allocator.free(custom_keys);
    try testing.expectEqualSlices(Color, &.{ .green, .red }, custom_keys);
}

test "sortedKeys and sortedEntries of an empty map are empty" {
    var map: std.StringHashMap(u8) = .init(testing.allocator);
    defer map.deinit();
    const keys = try sortedKeys(testing.allocator, &map);
    defer testing.allocator.free(keys);
    try testing.expectEqual(0, keys.len);
    const entries = try sortedEntries(testing.allocator, &map);
    defer testing.allocator.free(entries);
    try testing.expectEqual(0, entries.len);

    const array: std.AutoArrayHashMapUnmanaged(u8, u8) = .empty;
    const array_keys = try sortedKeys(testing.allocator, array);
    defer testing.allocator.free(array_keys);
    try testing.expectEqual(0, array_keys.len);
}

test "sortedKeys and sortedEntries give one order for the same contents inserted in different orders" {
    // Insert in opposite orders, with removals in between in one map, so the two maps'
    // slot layouts (and so their iteration orders) differ.
    var forward: std.AutoHashMap(u32, u32) = .init(testing.allocator);
    defer forward.deinit();
    var backward: std.AutoHashMap(u32, u32) = .init(testing.allocator);
    defer backward.deinit();
    var i: u32 = 0;
    while (i < 200) : (i += 1) try forward.put(i * 7919 % 1000, i);
    i = 200;
    while (i > 0) {
        i -= 1;
        try backward.put(i * 7919 % 1000 + 1000, 0);
        try backward.put(i * 7919 % 1000, i);
    }
    i = 0;
    while (i < 200) : (i += 1) _ = backward.remove(i * 7919 % 1000 + 1000);

    var raw_differs = false;
    var fit = forward.keyIterator();
    var bit = backward.keyIterator();
    while (fit.next()) |fk| {
        if (fk.* != bit.next().?.*) raw_differs = true;
    }
    try testing.expect(raw_differs);

    const a = try sortedEntries(testing.allocator, &forward);
    defer testing.allocator.free(a);
    const b = try sortedEntries(testing.allocator, &backward);
    defer testing.allocator.free(b);
    try testing.expectEqualSlices(std.AutoHashMap(u32, u32).KV, a, b);
    for (a[0 .. a.len - 1], a[1..]) |x, y| try testing.expect(x.key < y.key);

    var s1: std.StringHashMapUnmanaged(u8) = .empty;
    defer s1.deinit(testing.allocator);
    var s2: std.StringHashMapUnmanaged(u8) = .empty;
    defer s2.deinit(testing.allocator);
    const words = [_][]const u8{ "pear", "apple", "fig", "kiwi", "date", "lime", "plum" };
    for (words, 0..) |w, n| try s1.put(testing.allocator, w, @intCast(n));
    var n: usize = words.len;
    while (n > 0) {
        n -= 1;
        try s2.put(testing.allocator, words[n], @intCast(n));
    }
    const k1 = try sortedKeys(testing.allocator, &s1);
    defer testing.allocator.free(k1);
    const k2 = try sortedKeys(testing.allocator, &s2);
    defer testing.allocator.free(k2);
    for (k1, k2) |x, y| try testing.expectEqualStrings(x, y);
}

test "sortedKeys and sortedEntries return OutOfMemory and leave nothing allocated" {
    var map: std.AutoHashMap(u8, u8) = .init(testing.allocator);
    defer map.deinit();
    try map.put(1, 1);
    var failing: testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = 0 });
    try testing.expectError(error.OutOfMemory, sortedKeys(failing.allocator(), &map));
    try testing.expectError(error.OutOfMemory, sortedEntries(failing.allocator(), &map));
    try testing.expectEqual(0, failing.allocated_bytes);
}
