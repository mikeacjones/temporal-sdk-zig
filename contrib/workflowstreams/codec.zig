//! The payload wire encoding of a stream item: standard base64 (with padding) of the
//! protobuf-encoded `temporal.api.common.v1.Payload`.

const std = @import("std");
const temporal = @import("temporal");
const converter = temporal.converter;
const Allocator = std.mem.Allocator;
const base64 = std.base64.standard;

/// Encodes `payload` as wire text, allocated from `arena` (scratch memory too).
pub fn encodePayloadWire(arena: Allocator, payload: converter.Payload) error{OutOfMemory}![]const u8 {
    var w: std.Io.Writer.Allocating = .init(arena);
    payload.encode(&w.writer, arena) catch return error.OutOfMemory;
    const raw = w.written();
    const out = try arena.alloc(u8, base64.Encoder.calcSize(raw.len));
    return base64.Encoder.encode(out, raw);
}

pub const DecodeWireError = error{ OutOfMemory, InvalidBase64, InvalidPayload };

/// Decodes wire text into a payload, allocated from `arena`. `error.InvalidBase64` when
/// `wire` is not padded standard base64, `error.InvalidPayload` when its bytes are not a
/// `Payload` message.
pub fn decodePayloadWire(arena: Allocator, wire: []const u8) DecodeWireError!converter.Payload {
    const size = base64.Decoder.calcSizeForSlice(wire) catch return error.InvalidBase64;
    const raw = try arena.alloc(u8, size);
    base64.Decoder.decode(raw, wire) catch return error.InvalidBase64;
    var reader: std.Io.Reader = .fixed(raw);
    return converter.Payload.decode(&reader, arena) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidPayload,
    };
}
