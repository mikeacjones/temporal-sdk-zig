const std = @import("std");
const testing = std.testing;
const payload = @import("payload.zig");

test "decodeSecretResponse prefers SecretString and falls back to base64 SecretBinary" {
    const alloc = testing.allocator;

    const str_only = try payload.decodeSecretResponse(
        alloc,
        "{\"ARN\":\"arn:aws:secretsmanager:us-east-1:123456789012:secret:k\",\"SecretString\":\"my-api-key\"}",
    );
    defer alloc.free(str_only);
    try testing.expectEqualStrings("my-api-key", str_only);

    // When both are present and non-null, SecretString wins.
    const both = try payload.decodeSecretResponse(
        alloc,
        "{\"SecretString\":\"preferred\",\"SecretBinary\":\"ZmFsbGJhY2s=\"}",
    );
    defer alloc.free(both);
    try testing.expectEqualStrings("preferred", both);

    // When SecretString is null, falls back to base64-decoded SecretBinary.
    const null_str_binary = try payload.decodeSecretResponse(
        alloc,
        "{\"SecretString\":null,\"SecretBinary\":\"ZmFsbGJhY2s=\"}",
    );
    defer alloc.free(null_str_binary);
    try testing.expectEqualStrings("fallback", null_str_binary);

    // SecretBinary only with raw binary bytes.
    const bin_only = try payload.decodeSecretResponse(
        alloc,
        "{\"SecretBinary\":\"AAEC/w==\"}",
    );
    defer alloc.free(bin_only);
    try testing.expectEqualSlices(u8, &.{ 0x00, 0x01, 0x02, 0xff }, bin_only);
}

test "decodeSecretResponse returns specific errors on missing or invalid payloads" {
    const alloc = testing.allocator;

    try testing.expectError(error.MissingSecretValue, payload.decodeSecretResponse(alloc, "{}"));
    try testing.expectError(
        error.MissingSecretValue,
        payload.decodeSecretResponse(alloc, "{\"SecretString\":null,\"SecretBinary\":null}"),
    );

    const invalid_responses = [_][]const u8{
        "",
        "not json",
        "[]",
        "\"string\"",
        "123",
        "null",
        "{\"SecretString\":123}",
        "{\"SecretString\":true}",
        "{\"SecretString\":{}}",
        "{\"SecretBinary\":42}",
        "{\"SecretBinary\":[]}",
    };
    for (invalid_responses) |body| {
        try testing.expectError(error.InvalidSecretResponse, payload.decodeSecretResponse(alloc, body));
    }

    const invalid_binaries = [_][]const u8{
        "{\"SecretBinary\":\"!!!\"}",
        "{\"SecretBinary\":\"AB\"}",
        "{\"SecretBinary\":\"A===\"}",
        "{\"SecretBinary\":\"====\"}",
        "{\"SecretBinary\":\"ZmFs bGJhY2s=\"}",
    };
    for (invalid_binaries) |body| {
        try testing.expectError(error.InvalidSecretBinary, payload.decodeSecretResponse(alloc, body));
    }
}

test "extractSecretField returns raw bytes when json_key is empty or extracts string field" {
    const alloc = testing.allocator;

    const raw = "plain-secret-not-json";
    const passthrough = try payload.extractSecretField(alloc, raw, "");
    try testing.expectEqualStrings(raw, passthrough);
    try testing.expectEqual(raw.ptr, passthrough.ptr);

    const extracted = try payload.extractSecretField(
        alloc,
        "{\"temporal_api_key\":\"tok-123\",\"nested\":{\"a\":1},\"count\":2}",
        "temporal_api_key",
    );
    defer alloc.free(extracted);
    try testing.expectEqualStrings("tok-123", extracted);
}

test "extractSecretField returns specific errors on non-JSON, missing key, or non-string value" {
    const alloc = testing.allocator;

    const invalid_json = [_][]const u8{
        "",
        "not json",
        "[]",
        "\"just-a-string\"",
        "42",
        "true",
        "null",
    };
    for (invalid_json) |raw| {
        try testing.expectError(error.InvalidSecretJson, payload.extractSecretField(alloc, raw, "api_key"));
    }

    try testing.expectError(
        error.MissingSecretJsonKey,
        payload.extractSecretField(alloc, "{\"other\":\"val\"}", "api_key"),
    );

    const non_string_values = [_][]const u8{
        "{\"api_key\":123}",
        "{\"api_key\":1.5}",
        "{\"api_key\":true}",
        "{\"api_key\":false}",
        "{\"api_key\":null}",
        "{\"api_key\":[\"a\"]}",
        "{\"api_key\":{\"inner\":\"v\"}}",
    };
    for (non_string_values) |raw| {
        try testing.expectError(error.InvalidSecretJsonValue, payload.extractSecretField(alloc, raw, "api_key"));
    }
}

test "validateApiKeyUtf8 accepts valid UTF-8 and rejects invalid byte sequences" {
    try testing.expectEqualStrings("", try payload.validateApiKeyUtf8(""));
    try testing.expectEqualStrings("tok-abc-123", try payload.validateApiKeyUtf8("tok-abc-123"));
    try testing.expectEqualStrings("tok-caf\xc3\xa9", try payload.validateApiKeyUtf8("tok-caf\xc3\xa9"));

    const invalid = [_][]const u8{
        "\xff",
        "\xc3",
        "\xc0\x80",
        "\xed\xa0\x80",
        "valid-prefix-\xfe-suffix",
    };
    for (invalid) |bytes| {
        try testing.expectError(error.InvalidApiKeyUtf8, payload.validateApiKeyUtf8(bytes));
    }
}

test {
    _ = @import("transport_test.zig");
}
