//! Wire compatibility: each fixture in testdata/golden is what the committed Go program
//! (testdata/gen) writes for a value of the protocol's types. Encoding the same value here
//! must give the same bytes, and decoding the fixture must give the value back.

const std = @import("std");
const temporal = @import("temporal");
const types = @import("types.zig");
const codec = @import("codec.zig");
const converter = temporal.converter;
const testing = std.testing;
const Allocator = std.mem.Allocator;

fn wire(a: Allocator, encoding: []const u8, data: []const u8) ![]const u8 {
    var payload: converter.Payload = .{ .data = data };
    try payload.metadata.append(a, .{ .key = "encoding", .value = encoding });
    return codec.encodePayloadWire(a, payload);
}

fn publishInput(a: Allocator) !types.PublishInput {
    const items = try a.dupe(types.PublishEntry, &.{
        .{ .topic = "status", .data = try wire(a, "json/plain", "\"charged\"") },
        .{ .topic = "progress", .data = try wire(a, "json/plain", "{\"step\":2,\"of\":5}") },
    });
    return .{ .items = items, .publisher_id = "0123456789abcdef", .sequence = 7 };
}

fn pollInput(_: Allocator) !types.PollInput {
    return .{ .topics = &.{ "status", "progress" }, .from_offset = 42 };
}

fn pollResult(a: Allocator) !types.PollResult {
    const items = try a.dupe(types.WireItem, &.{
        .{ .topic = "status", .data = try wire(a, "json/plain", "\"shipped\""), .offset = 42 },
        .{ .topic = "news", .data = try wire(a, "json/plain", "17"), .offset = 44 },
    });
    return .{ .items = items, .next_offset = 45, .more_ready = true };
}

fn pollResultBinary(a: Allocator) !types.PollResult {
    const items = try a.dupe(types.WireItem, &.{
        .{ .topic = "blob", .data = try wire(a, "binary/plain", &.{ 0x00, 0x01, 0xff }), .offset = 0 },
    });
    return .{ .items = items, .next_offset = 1 };
}

fn state(a: Allocator) !types.WorkflowStreamState {
    var s: types.WorkflowStreamState = .{ .base_offset = 10 };
    s.log = try a.dupe(types.WireItem, &.{
        .{ .topic = "tick", .data = try wire(a, "json/plain", "1") },
        .{ .topic = "tick", .data = try wire(a, "json/plain", "2") },
    });
    try s.publisher_sequences.map.put(a, "aaaa000000000001", 3);
    try s.publisher_last_seen.map.put(a, "aaaa000000000001", 1700000000);
    return s;
}

/// Go writes map keys sorted, whatever order they were added in, as `getState` does.
fn stateTwoPublishers(a: Allocator) !types.WorkflowStreamState {
    var s: types.WorkflowStreamState = .{};
    try s.publisher_sequences.map.put(a, "aaaa000000000001", 4);
    try s.publisher_sequences.map.put(a, "zzzz000000000002", 9);
    try s.publisher_last_seen.map.put(a, "aaaa000000000001", 1700000050);
    try s.publisher_last_seen.map.put(a, "zzzz000000000002", 1700000100);
    return s;
}

fn fixture(comptime name: []const u8) []const u8 {
    return @embedFile("testdata/golden/" ++ name ++ ".json");
}

fn expectGolden(comptime T: type, comptime name: []const u8, comptime build: fn (Allocator) anyerror!T) !void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const want = fixture(name);
    const value = try build(a);
    const payload = try converter.toPayload(a, value);
    try testing.expectEqualStrings(want, payload.data);
    const decoded = try converter.fromPayload(T, a, .{ .metadata = payload.metadata, .data = want });
    try expectEqualValues(T, value, decoded);
}

fn expectEqualValues(comptime T: type, want: T, got: T) !void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Both re-encoded: equal JSON is equal values, map entries in order included.
    try testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, want, .{}), try std.json.Stringify.valueAlloc(a, got, .{}));
}

test "PublishInput encodes to and decodes from the Go fixture" {
    try expectGolden(types.PublishInput, "publish_input", publishInput);
}

test "PollInput encodes to and decodes from the Go fixture" {
    try expectGolden(types.PollInput, "poll_input", pollInput);
}

test "PollResult encodes to and decodes from the Go fixtures, binary payload data included" {
    try expectGolden(types.PollResult, "poll_result", pollResult);
    try expectGolden(types.PollResult, "poll_result_binary", pollResultBinary);
}

test "WorkflowStreamState encodes to and decodes from the Go fixtures, publishers in sorted order" {
    try expectGolden(types.WorkflowStreamState, "state", state);
    try expectGolden(types.WorkflowStreamState, "state_two_publishers", stateTwoPublishers);
}

test "Go's zero values, with null lists and maps, decode as empty values" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const Case = struct {
        fn check(comptime T: type, arena: Allocator, comptime name: []const u8) !void {
            const payload = try converter.toPayload(arena, T{});
            const decoded = try converter.fromPayload(T, arena, .{ .metadata = payload.metadata, .data = fixture(name) });
            try expectEqualValues(T, .{}, decoded);
        }
    };
    try Case.check(types.PublishInput, a, "publish_input_zero");
    try Case.check(types.PollInput, a, "poll_input_zero");
    try Case.check(types.PollResult, a, "poll_result_zero");
    try Case.check(types.WorkflowStreamState, a, "state_zero");
}

test "a missing field keeps its default and an unknown field is ignored" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const parsed = try std.json.parseFromSliceLeaky(types.PollResult, a, "{\"next_offset\":3,\"extra\":[1,{\"x\":null}],\"items\":[{\"topic\":\"t\",\"data\":\"\",\"offset\":2,\"new\":true}]}", .{ .allocate = .alloc_always });
    try testing.expectEqual(@as(i64, 3), parsed.next_offset);
    try testing.expect(!parsed.more_ready);
    try testing.expectEqual(@as(usize, 1), parsed.items.len);
    try testing.expectEqual(@as(i64, 2), parsed.items[0].offset);
}

test "a null field of any type keeps its zero value, in nested items too, as Go reads it" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const opts: std.json.ParseOptions = .{ .allocate = .alloc_always };
    const publish = try std.json.parseFromSliceLeaky(types.PublishInput, a, "{\"items\":[{\"topic\":null,\"data\":\"eA==\"}],\"publisher_id\":null,\"sequence\":null}", opts);
    try testing.expectEqualStrings("", publish.publisher_id);
    try testing.expectEqual(@as(i64, 0), publish.sequence);
    try testing.expectEqualStrings("", publish.items[0].topic);
    try testing.expectEqualStrings("eA==", publish.items[0].data);
    const poll = try std.json.parseFromSliceLeaky(types.PollInput, a, "{\"topics\":null,\"from_offset\":null}", opts);
    try testing.expectEqual(@as(i64, 0), poll.from_offset);
    const result = try std.json.parseFromSliceLeaky(types.PollResult, a, "{\"items\":[{\"topic\":\"t\",\"data\":null,\"offset\":null}],\"next_offset\":null,\"more_ready\":null}", opts);
    try testing.expectEqualStrings("", result.items[0].data);
    try testing.expectEqual(@as(i64, 0), result.items[0].offset);
    try testing.expect(!result.more_ready);
    // A missing field in an item is its zero value too.
    const missing = try std.json.parseFromSliceLeaky(types.PollResult, a, "{\"items\":[{\"offset\":4}]}", opts);
    try testing.expectEqualStrings("", missing.items[0].topic);
    const empty_state = try std.json.parseFromSliceLeaky(types.WorkflowStreamState, a, "{\"log\":null,\"base_offset\":null,\"publisher_sequences\":null,\"publisher_last_seen\":null}", opts);
    try testing.expectEqual(@as(i64, 0), empty_state.base_offset);
}
