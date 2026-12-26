const std = @import("std");
const testing = std.testing;
const root = @import("root.zig");
const sigv4 = @import("sigv4.zig");

test "root exports expected public constants and types" {
    try testing.expectEqualStrings("aws_secrets_manager", root.extension_name);
    try testing.expectEqualStrings("temporal-sdk-zig.aws-secrets-manager", root.plugin_name);
    const mode: root.TransportMode = .auto;
    try testing.expectEqual(root.TransportMode.auto, mode);
    const creds: root.Credentials = .{
        .access_key_id = "TESTACCESSKEYID00001",
        .secret_access_key = "test-secret",
    };
    try testing.expectEqualStrings("", creds.session_token);
    const err: root.InitError = error.InvalidOptions;
    try testing.expectEqual(error.InvalidOptions, err);
}

test "formatAmzDate converts UTC timestamps including leap years and century boundaries" {
    const cases = [_]struct { ts: i64, full: []const u8, date: []const u8 }{
        .{ .ts = 0, .full = "19700101T000000Z", .date = "19700101" },
        .{ .ts = 951_825_600, .full = "20000229T120000Z", .date = "20000229" },
        .{ .ts = 1_440_938_160, .full = "20150830T123600Z", .date = "20150830" },
        .{ .ts = 1_709_251_199, .full = "20240229T235959Z", .date = "20240229" },
        .{ .ts = 1_776_256_245, .full = "20260415T123045Z", .date = "20260415" },
        .{ .ts = 4_107_542_399, .full = "21000228T235959Z", .date = "21000228" },
        .{ .ts = 4_107_542_400, .full = "21000301T000000Z", .date = "21000301" },
        .{ .ts = 253_402_300_799, .full = "99991231T235959Z", .date = "99991231" },
    };

    for (cases) |c| {
        const formatted = try sigv4.formatAmzDate(c.ts);
        try testing.expectEqualStrings(c.full, &formatted.full);
        try testing.expectEqualStrings(c.date, &formatted.date);
    }
}

test "formatAmzDate rejects timestamps outside 1970..=9999" {
    try testing.expectError(error.InvalidTimestamp, sigv4.formatAmzDate(-1));
    try testing.expectError(error.InvalidTimestamp, sigv4.formatAmzDate(std.math.minInt(i64)));
    try testing.expectError(error.InvalidTimestamp, sigv4.formatAmzDate(253_402_300_800));
    try testing.expectError(error.InvalidTimestamp, sigv4.formatAmzDate(std.math.maxInt(i64)));
}

test "uriEncode percent-encodes ARNs, spaces, and non-ASCII with uppercase hex" {
    const alloc = testing.allocator;

    const unreserved = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~";
    const encoded_unreserved = try sigv4.uriEncode(alloc, unreserved, true);
    defer alloc.free(encoded_unreserved);
    try testing.expectEqualStrings(unreserved, encoded_unreserved);

    const arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/temporal api-caf\xc3\xa9";
    const with_slash_encoded = try sigv4.uriEncode(alloc, arn, true);
    defer alloc.free(with_slash_encoded);
    try testing.expectEqualStrings(
        "arn%3Aaws%3Asecretsmanager%3Aus-east-1%3A123456789012%3Asecret%3Aprod%2Ftemporal%20api-caf%C3%A9",
        with_slash_encoded,
    );

    const with_slash_preserved = try sigv4.uriEncode(alloc, arn, false);
    defer alloc.free(with_slash_preserved);
    try testing.expectEqualStrings(
        "arn%3Aaws%3Asecretsmanager%3Aus-east-1%3A123456789012%3Asecret%3Aprod/temporal%20api-caf%C3%A9",
        with_slash_preserved,
    );

    const empty = try sigv4.uriEncode(alloc, "", true);
    defer alloc.free(empty);
    try testing.expectEqualStrings("", empty);
}

test "formatHostHeader normalizes default ports and preserves non-default ports" {
    const alloc = testing.allocator;
    const cases = [_]struct { url: []const u8, expected: []const u8 }{
        .{ .url = "https://secretsmanager.us-east-1.amazonaws.com", .expected = "secretsmanager.us-east-1.amazonaws.com" },
        .{ .url = "https://secretsmanager.us-east-1.amazonaws.com:443", .expected = "secretsmanager.us-east-1.amazonaws.com" },
        .{ .url = "https://secretsmanager.us-east-1.amazonaws.com:8443", .expected = "secretsmanager.us-east-1.amazonaws.com:8443" },
        .{ .url = "https://secretsmanager.us-east-1.amazonaws.com:80", .expected = "secretsmanager.us-east-1.amazonaws.com:80" },
        .{ .url = "http://127.0.0.1", .expected = "127.0.0.1" },
        .{ .url = "http://127.0.0.1:80", .expected = "127.0.0.1" },
        .{ .url = "http://127.0.0.1:2773", .expected = "127.0.0.1:2773" },
        .{ .url = "http://localhost:443", .expected = "localhost:443" },
    };

    for (cases) |c| {
        const uri = try std.Uri.parse(c.url);
        const host = try sigv4.formatHostHeader(alloc, uri);
        defer alloc.free(host);
        try testing.expectEqualStrings(c.expected, host);
    }

    const bad_scheme = try std.Uri.parse("ftp://example.com");
    try testing.expectError(error.InvalidEndpoint, sigv4.formatHostHeader(alloc, bad_scheme));

    const upper_scheme = try std.Uri.parse("HTTPS://example.com");
    try testing.expectError(error.InvalidEndpoint, sigv4.formatHostHeader(alloc, upper_scheme));

    const ipv6 = try std.Uri.parse("http://[::1]:2773");
    try testing.expectError(error.InvalidEndpoint, sigv4.formatHostHeader(alloc, ipv6));
}

test "signGetSecretValue matches reference SigV4 vector without session token" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_776_256_245); // 20260415T123045Z
    const uri = try std.Uri.parse("https://secretsmanager.us-east-1.amazonaws.com:443");
    const host = try sigv4.formatHostHeader(alloc, uri);
    defer alloc.free(host);

    const signed = try sigv4.signGetSecretValue(alloc, .{
        .method = "POST",
        .canonical_uri = "/",
        .host = host,
        .region = "us-east-1",
        .amz_date = amz_date,
        .payload = "{\"SecretId\":\"prod/temporal/api-key\"}",
        .credentials = .{
            .access_key_id = "TESTACCESSKEYID00001",
            .secret_access_key = "test-secret-access-key-00000000000000001",
        },
    });
    defer signed.deinit(alloc);

    try testing.expectEqualStrings("20260415T123045Z", &signed.x_amz_date);
    try testing.expectEqualStrings(
        "cec219cc6627a74643fa296662ec39af9490213dd5668c004b594b729ae014fe",
        &signed.payload_sha256_hex,
    );
    try testing.expectEqualStrings("content-type;host;x-amz-date;x-amz-target", signed.signed_headers);
    try testing.expectEqualStrings(
        "AWS4-HMAC-SHA256 Credential=TESTACCESSKEYID00001/20260415/us-east-1/secretsmanager/aws4_request, SignedHeaders=content-type;host;x-amz-date;x-amz-target, Signature=e133a2e5b6bb02e74e4a5d000be1e62ff97a5a952090fc4e1dddc7116ea046ad",
        signed.authorization,
    );
}

test "signGetSecretValue matches reference SigV4 vector with session token and non-default port" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_776_256_245); // 20260415T123045Z
    const uri = try std.Uri.parse("http://127.0.0.1:4566");
    const host = try sigv4.formatHostHeader(alloc, uri);
    defer alloc.free(host);

    const signed = try sigv4.signGetSecretValue(alloc, .{
        .method = "POST",
        .canonical_uri = "/",
        .host = host,
        .region = "eu-central-1",
        .amz_date = amz_date,
        .payload = "{\"SecretId\":\"arn:aws:secretsmanager:eu-central-1:123456789012:secret:my-secret-AbCdEf\"}",
        .credentials = .{
            .access_key_id = "TESTACCESSKEYID00002",
            .secret_access_key = "test-secret-access-key-00000000000000002",
            .session_token = "test-session-token-value-123",
        },
    });
    defer signed.deinit(alloc);

    try testing.expectEqualStrings("20260415T123045Z", &signed.x_amz_date);
    try testing.expectEqualStrings(
        "b045178110fe9d999dd260b7ecfcd84bb5a8eb04d9f35855314fe99f7e37b470",
        &signed.payload_sha256_hex,
    );
    try testing.expectEqualStrings(
        "content-type;host;x-amz-date;x-amz-security-token;x-amz-target",
        signed.signed_headers,
    );
    try testing.expectEqualStrings(
        "AWS4-HMAC-SHA256 Credential=TESTACCESSKEYID00002/20260415/eu-central-1/secretsmanager/aws4_request, SignedHeaders=content-type;host;x-amz-date;x-amz-security-token;x-amz-target, Signature=5734620d7960be5a5cf0563281f94ec8597ed34f83b50d9b42248680137ca1f1",
        signed.authorization,
    );
}

test "signGetSecretValue handles long secret keys (>64 bytes) and custom URI/query" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_709_251_199); // 20240229T235959Z
    const long_secret: [80]u8 = @splat('s');

    const signed = try sigv4.signGetSecretValue(alloc, .{
        .method = "POST",
        .canonical_uri = "/custom/path",
        .canonical_query = "foo=bar",
        .host = "localhost:8080",
        .region = "us-west-2",
        .amz_date = amz_date,
        .payload = "{}",
        .credentials = .{
            .access_key_id = "TESTACCESSKEYID00003",
            .secret_access_key = &long_secret,
        },
    });
    defer signed.deinit(alloc);

    try testing.expectEqualStrings(
        "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
        &signed.payload_sha256_hex,
    );
    try testing.expectEqualStrings(
        "AWS4-HMAC-SHA256 Credential=TESTACCESSKEYID00003/20240229/us-west-2/secretsmanager/aws4_request, SignedHeaders=content-type;host;x-amz-date;x-amz-target, Signature=a0a2aa3e1b24bc314b9501c980f3401018c9dff3269d562fc3f1c148432448d1",
        signed.authorization,
    );
}

test "signGetSecretValue normalizes empty canonical_uri to slash and trims header whitespace" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_776_256_245);

    const a = try sigv4.signGetSecretValue(alloc, .{
        .method = "POST",
        .canonical_uri = "",
        .host = "  secretsmanager.us-east-1.amazonaws.com  ",
        .region = "us-east-1",
        .amz_date = amz_date,
        .content_type = " application/x-amz-json-1.1 ",
        .amz_target = " secretsmanager.GetSecretValue ",
        .payload = "{\"SecretId\":\"prod/temporal/api-key\"}",
        .credentials = .{
            .access_key_id = "TESTACCESSKEYID00001",
            .secret_access_key = "test-secret-access-key-00000000000000001",
        },
    });
    defer a.deinit(alloc);

    const b = try sigv4.signGetSecretValue(alloc, .{
        .method = "POST",
        .canonical_uri = "/",
        .host = "secretsmanager.us-east-1.amazonaws.com",
        .region = "us-east-1",
        .amz_date = amz_date,
        .payload = "{\"SecretId\":\"prod/temporal/api-key\"}",
        .credentials = .{
            .access_key_id = "TESTACCESSKEYID00001",
            .secret_access_key = "test-secret-access-key-00000000000000001",
        },
    });
    defer b.deinit(alloc);

    try testing.expectEqualStrings(b.authorization, a.authorization);
}
