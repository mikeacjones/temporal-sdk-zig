//! AWS Secrets Manager response decoding and JSON secret field extraction.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const PayloadError = error{
    OutOfMemory,
    InvalidSecretResponse,
    MissingSecretValue,
    InvalidSecretBinary,
    InvalidSecretJson,
    MissingSecretJsonKey,
    InvalidSecretJsonValue,
    InvalidApiKeyUtf8,
};

/// Decodes a Secrets Manager `GetSecretValue` (or Lambda extension) JSON response body.
/// Prefers `"SecretString"` when present and non-null, otherwise base64-decodes
/// `"SecretBinary"` using standard RFC 4648 base64.
pub fn decodeSecretResponse(arena: Allocator, response_body: []const u8) PayloadError![]const u8 {
    const parsed = std.json.parseFromSlice(std.json.Value, arena, response_body, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidSecretResponse,
    };
    defer parsed.deinit();

    const obj = switch (parsed.value) {
        .object => |o| o,
        else => return error.InvalidSecretResponse,
    };

    if (obj.get("SecretString")) |val| {
        switch (val) {
            .string => |s| return try arena.dupe(u8, s),
            .null => {},
            else => return error.InvalidSecretResponse,
        }
    }

    if (obj.get("SecretBinary")) |val| {
        switch (val) {
            .string => |encoded| {
                const decoder = std.base64.standard.Decoder;
                const decoded_len = decoder.calcSizeForSlice(encoded) catch return error.InvalidSecretBinary;
                const decoded = try arena.alloc(u8, decoded_len);
                errdefer arena.free(decoded);
                decoder.decode(decoded, encoded) catch return error.InvalidSecretBinary;
                return decoded;
            },
            .null => {},
            else => return error.InvalidSecretResponse,
        }
    }

    return error.MissingSecretValue;
}

/// Extracts a secret value from raw secret bytes.
/// When `json_key` is empty, returns `raw_bytes` verbatim.
/// When `json_key` is non-empty, parses `raw_bytes` as a JSON object and returns the duped
/// string value at `json_key`.
pub fn extractSecretField(arena: Allocator, raw_bytes: []const u8, json_key: []const u8) PayloadError![]const u8 {
    if (json_key.len == 0) return raw_bytes;

    const parsed = std.json.parseFromSlice(std.json.Value, arena, raw_bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidSecretJson,
    };
    defer parsed.deinit();

    const obj = switch (parsed.value) {
        .object => |o| o,
        else => return error.InvalidSecretJson,
    };

    const field = obj.get(json_key) orelse return error.MissingSecretJsonKey;
    return switch (field) {
        .string => |s| try arena.dupe(u8, s),
        else => error.InvalidSecretJsonValue,
    };
}

/// Validates that `bytes` is valid UTF-8 suitable for a Temporal API key.
pub fn validateApiKeyUtf8(bytes: []const u8) error{InvalidApiKeyUtf8}![]const u8 {
    if (!std.unicode.utf8ValidateSlice(bytes)) return error.InvalidApiKeyUtf8;
    return bytes;
}
