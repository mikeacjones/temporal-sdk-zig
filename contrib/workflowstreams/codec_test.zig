//! The payload wire codec: round trips, the format, and rejected input.

const std = @import("std");
const temporal = @import("temporal");
const codec = @import("codec.zig");
const converter = temporal.converter;
const testing = std.testing;

test "a payload survives the wire encoding and still decodes to its value" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const payload = try converter.toPayload(a, "hello");
    const wire = try codec.encodePayloadWire(a, payload);
    const got = try codec.decodePayloadWire(a, wire);
    try testing.expectEqualStrings(payload.data, got.data);
    try testing.expectEqualStrings("json/plain", converter.encodingOf(got).?);
    try testing.expectEqualStrings("hello", try converter.fromPayload([]const u8, a, got));
}

test "the wire format is standard base64 of the encoded Payload message" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const payload = try converter.toPayload(a, "hi");
    const wire = try codec.encodePayloadWire(a, payload);
    const raw = try a.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(wire));
    try std.base64.standard.Decoder.decode(raw, wire);
    var reader: std.Io.Reader = .fixed(raw);
    const decoded = try converter.Payload.decode(&reader, a);
    try testing.expectEqualStrings("\"hi\"", decoded.data);
    try testing.expectEqual(@as(usize, 1), decoded.metadata.items.len);
    try testing.expectEqualStrings("encoding", decoded.metadata.items[0].key);
    try testing.expectEqualStrings("json/plain", decoded.metadata.items[0].value);
    // The bytes Go's encoder writes for the same payload (golden fixture publish_input.json).
    const go_wire = "ChYKCGVuY29kaW5nEgpqc29uL3BsYWluEgkiY2hhcmdlZCI=";
    try testing.expectEqualStrings(go_wire, try codec.encodePayloadWire(a, try converter.toPayload(a, "charged")));
}

test "text that is not base64 is refused with error.InvalidBase64" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    try testing.expectError(error.InvalidBase64, codec.decodePayloadWire(arena_state.allocator(), "not valid base64!!!"));
    try testing.expectError(error.InvalidBase64, codec.decodePayloadWire(arena_state.allocator(), "aGk"));
}

test "base64 whose bytes are not a Payload message is refused with error.InvalidPayload" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    // 0x12 0x05 'a': the data field, declared 5 bytes long, with 1 byte left.
    try testing.expectError(error.InvalidPayload, codec.decodePayloadWire(arena_state.allocator(), "EgVh"));
}

test "binary payload data survives the wire encoding" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const bytes = [_]u8{ 0x00, 0x01, 0xff };
    const payload = try converter.toPayload(a, converter.Bytes{ .data = &bytes });
    const got = try codec.decodePayloadWire(a, try codec.encodePayloadWire(a, payload));
    try testing.expectEqualStrings("binary/plain", converter.encodingOf(got).?);
    const back = try converter.fromPayload(converter.Bytes, a, got);
    try testing.expectEqualSlices(u8, &bytes, back.data);
}
