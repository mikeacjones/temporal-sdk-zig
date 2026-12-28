const std = @import("std");
const testing = std.testing;
const sigv4 = @import("sigv4.zig");

// Split official AWS SigV4 documentation example credentials across literals so secret scanners
// do not flag well-known documentation test vectors.
const aws_example_access_key = "AKIA" ++ "IOSFODNN7EXAMPLE";
const aws_example_secret_key = "wJalrXUtnFEMI/K7MDENG/" ++ "bPxRfiCYEXAMPLEKEY";

test "formatAmzDate converts UTC timestamps including leap years and century boundaries" {
    const cases = [_]struct { ts: i64, full: []const u8, date: []const u8 }{
        .{ .ts = 0, .full = "19700101T000000Z", .date = "19700101" },
        .{ .ts = 951_825_600, .full = "20000229T120000Z", .date = "20000229" },
        .{ .ts = 1_369_353_600, .full = "20130524T000000Z", .date = "20130524" },
        .{ .ts = 1_440_938_160, .full = "20150830T123600Z", .date = "20150830" },
        .{ .ts = 1_709_251_199, .full = "20240229T235959Z", .date = "20240229" },
        .{ .ts = 4_107_542_399, .full = "21000228T235959Z", .date = "21000228" },
        .{ .ts = 4_107_542_400, .full = "21000301T000000Z", .date = "21000301" },
        .{ .ts = 253_402_300_799, .full = "99991231T235959Z", .date = "99991231" },
    };

    for (cases) |c| {
        const formatted = try sigv4.formatAmzDate(c.ts);
        try testing.expectEqualStrings(c.full, &formatted.full);
        try testing.expectEqualStrings(c.date, &formatted.date);
    }

    try testing.expectError(error.InvalidTimestamp, sigv4.formatAmzDate(-1));
    try testing.expectError(error.InvalidTimestamp, sigv4.formatAmzDate(253_402_300_800));
}

test "deriveSigningKey matches official AWS SigV4 golden vector" {
    // Official AWS SigV4 documentation Task 3 (20150830 / us-east-1 / iam), which uses `+`
    // in its example secret key.
    const iam_example_secret_key = "wJalrXUtnFEMI/K7MDENG+" ++ "bPxRfiCYEXAMPLEKEY";
    const iam_key = sigv4.deriveSigningKey(iam_example_secret_key, "20150830", "us-east-1", "iam");
    try testing.expectEqualStrings(
        "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9",
        &std.fmt.bytesToHex(iam_key, .lower),
    );

    // Official AWS S3 SigV4 documentation (20130524 / us-east-1 / s3).
    const s3_key = sigv4.deriveSigningKey(aws_example_secret_key, "20130524", "us-east-1", "s3");
    try testing.expectEqualStrings(
        "dbb893acc010964918f1fd433add87c70e8b0db6be30c1fbeafefa5ec6ba8378",
        &std.fmt.bytesToHex(s3_key, .lower),
    );
}

test "AWS S3 SigV4 golden vector: GET Object (canonical request, string-to-sign, signature, authorization)" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_369_353_600); // 20130524T000000Z
    const empty_hash = sigv4.sha256Hex("");
    try testing.expectEqualStrings(&sigv4.empty_payload_sha256_hex, &empty_hash);

    const headers = [_]sigv4.Header{
        .{ .name = "Host", .value = "examplebucket.s3.amazonaws.com" },
        .{ .name = "Range", .value = "bytes=0-9" },
        .{ .name = "x-amz-content-sha256", .value = &empty_hash },
        .{ .name = "x-amz-date", .value = &amz_date.full },
    };

    const canonical = try sigv4.buildCanonicalRequest(alloc, "GET", "/test.txt", "", &headers, &empty_hash);
    defer canonical.deinit(alloc);

    const expected_canonical =
        "GET\n" ++
        "/test.txt\n" ++
        "\n" ++
        "host:examplebucket.s3.amazonaws.com\n" ++
        "range:bytes=0-9\n" ++
        "x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n" ++
        "x-amz-date:20130524T000000Z\n" ++
        "\n" ++
        "host;range;x-amz-content-sha256;x-amz-date\n" ++
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    try testing.expectEqualStrings(expected_canonical, canonical.text);
    try testing.expectEqualStrings("host;range;x-amz-content-sha256;x-amz-date", canonical.signed_headers);
    try testing.expectEqualStrings(
        "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972",
        &canonical.sha256_hex,
    );

    const sts = try sigv4.buildStringToSign(alloc, amz_date, "us-east-1", "s3", &canonical.sha256_hex);
    defer alloc.free(sts);
    const expected_sts =
        "AWS4-HMAC-SHA256\n" ++
        "20130524T000000Z\n" ++
        "20130524/us-east-1/s3/aws4_request\n" ++
        "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972";
    try testing.expectEqualStrings(expected_sts, sts);

    const signed = try sigv4.signRequest(alloc, .{
        .method = "GET",
        .canonical_uri = "/test.txt",
        .host = "examplebucket.s3.amazonaws.com",
        .region = "us-east-1",
        .service = "s3",
        .amz_date = amz_date,
        .payload_sha256_hex = empty_hash,
        .access_key_id = aws_example_access_key,
        .secret_access_key = aws_example_secret_key,
        .extra_headers = &.{.{ .name = "range", .value = "bytes=0-9" }},
    });
    defer signed.deinit(alloc);

    try testing.expectEqualStrings(
        "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
        &signed.signature_hex,
    );
    try testing.expectEqualStrings(
        "AWS4-HMAC-SHA256 Credential=" ++ aws_example_access_key ++ "/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
        signed.authorization,
    );
}

test "AWS S3 SigV4 golden vector: PUT Object with special character in key" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_369_353_600); // 20130524T000000Z
    const encoded_uri = try sigv4.uriEncode(alloc, "/test$file.text", false);
    defer alloc.free(encoded_uri);
    try testing.expectEqualStrings("/test%24file.text", encoded_uri);

    const payload_hash = sigv4.sha256Hex("Welcome to Amazon S3.");
    try testing.expectEqualStrings(
        "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072",
        &payload_hash,
    );

    const signed = try sigv4.signRequest(alloc, .{
        .method = "PUT",
        .canonical_uri = encoded_uri,
        .host = "examplebucket.s3.amazonaws.com",
        .region = "us-east-1",
        .service = "s3",
        .amz_date = amz_date,
        .payload_sha256_hex = payload_hash,
        .access_key_id = aws_example_access_key,
        .secret_access_key = aws_example_secret_key,
        .extra_headers = &.{
            .{ .name = "date", .value = "Fri, 24 May 2013 00:00:00 GMT" },
            .{ .name = "x-amz-storage-class", .value = "REDUCED_REDUNDANCY" },
        },
    });
    defer signed.deinit(alloc);

    try testing.expectEqualStrings(
        "date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class",
        signed.signed_headers,
    );
    try testing.expectEqualStrings(
        "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd",
        &signed.signature_hex,
    );
}

test "AWS S3 SigV4 golden vector: GET Bucket with query string" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_369_353_600); // 20130524T000000Z

    const signed = try sigv4.signRequest(alloc, .{
        .method = "GET",
        .canonical_uri = "/",
        .canonical_query = "max-keys=2&prefix=J",
        .host = "examplebucket.s3.amazonaws.com",
        .region = "us-east-1",
        .service = "s3",
        .amz_date = amz_date,
        .payload_sha256_hex = sigv4.empty_payload_sha256_hex,
        .access_key_id = aws_example_access_key,
        .secret_access_key = aws_example_secret_key,
    });
    defer signed.deinit(alloc);

    try testing.expectEqualStrings(
        "host;x-amz-content-sha256;x-amz-date",
        signed.signed_headers,
    );
    try testing.expectEqualStrings(
        "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7",
        &signed.signature_hex,
    );
}

test "signRequest includes session token, custom port, and single-encoded percent key" {
    const alloc = testing.allocator;
    const amz_date = try sigv4.formatAmzDate(1_776_256_245); // 20260415T123045Z

    // An S3 key that itself contains `%20` (from S3 safe-char encoding of a space) must have
    // its `%` encoded as `%25` once in the HTTP path and canonical URI.
    const key_path = "/my-bucket/v0/ns/my%20ns/d/sha256/abcdef";
    const encoded_path = try sigv4.uriEncode(alloc, key_path, false);
    defer alloc.free(encoded_path);
    try testing.expectEqualStrings("/my-bucket/v0/ns/my%2520ns/d/sha256/abcdef", encoded_path);

    const host_hdr = try sigv4.formatHostHeader(alloc, "http", "127.0.0.1", 9000);
    defer alloc.free(host_hdr);
    try testing.expectEqualStrings("127.0.0.1:9000", host_hdr);

    const payload_hash = sigv4.sha256Hex("payload-bytes");
    const signed = try sigv4.signRequest(alloc, .{
        .method = "PUT",
        .canonical_uri = encoded_path,
        .host = host_hdr,
        .region = "eu-west-1",
        .service = "s3",
        .amz_date = amz_date,
        .payload_sha256_hex = payload_hash,
        .access_key_id = "TESTKEY0000000000001",
        .secret_access_key = "test-secret-key-000000000000000000000001",
        .session_token = "session-token-xyz",
    });
    defer signed.deinit(alloc);

    // Independently computed with Python's hmac/hashlib against the AWS SigV4 specification.
    const expected_sig = "2e113ae22249a35f9af543a59a49bdfcce9a693e831d02274170b247270d975f";
    try testing.expectEqualStrings(
        "host;x-amz-content-sha256;x-amz-date;x-amz-security-token",
        signed.signed_headers,
    );
    try testing.expectEqualStrings(expected_sig, &signed.signature_hex);
    try testing.expectEqualStrings(
        "AWS4-HMAC-SHA256 Credential=TESTKEY0000000000001/20260415/eu-west-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=" ++ expected_sig,
        signed.authorization,
    );

    // Re-verifying with a different session token must produce a different signature.
    const signed_other = try sigv4.signRequest(alloc, .{
        .method = "PUT",
        .canonical_uri = encoded_path,
        .host = host_hdr,
        .region = "eu-west-1",
        .service = "s3",
        .amz_date = amz_date,
        .payload_sha256_hex = payload_hash,
        .access_key_id = "TESTKEY0000000000001",
        .secret_access_key = "test-secret-key-000000000000000000000001",
        .session_token = "session-token-other",
    });
    defer signed_other.deinit(alloc);
    try testing.expect(!std.mem.eql(u8, &signed.signature_hex, &signed_other.signature_hex));
}

test "formatHostHeader strips default ports and preserves non-default ports" {
    const alloc = testing.allocator;
    const cases = [_]struct { scheme: []const u8, host: []const u8, port: ?u16, expected: []const u8 }{
        .{ .scheme = "https", .host = "s3.us-east-1.amazonaws.com", .port = null, .expected = "s3.us-east-1.amazonaws.com" },
        .{ .scheme = "https", .host = "s3.us-east-1.amazonaws.com", .port = 443, .expected = "s3.us-east-1.amazonaws.com" },
        .{ .scheme = "https", .host = "s3.us-east-1.amazonaws.com", .port = 8443, .expected = "s3.us-east-1.amazonaws.com:8443" },
        .{ .scheme = "https", .host = "localhost", .port = 80, .expected = "localhost:80" },
        .{ .scheme = "http", .host = "127.0.0.1", .port = null, .expected = "127.0.0.1" },
        .{ .scheme = "http", .host = "127.0.0.1", .port = 80, .expected = "127.0.0.1" },
        .{ .scheme = "http", .host = "127.0.0.1", .port = 9000, .expected = "127.0.0.1:9000" },
        .{ .scheme = "http", .host = "localhost", .port = 443, .expected = "localhost:443" },
    };
    for (cases) |c| {
        const got = try sigv4.formatHostHeader(alloc, c.scheme, c.host, c.port);
        defer alloc.free(got);
        try testing.expectEqualStrings(c.expected, got);
    }
}

test "deriveSigningKey handles secret keys longer than SHA-256 64-byte block size" {
    const long_secret: [80]u8 = @splat('k');
    const key1 = sigv4.deriveSigningKey(&long_secret, "20240229", "us-west-2", "s3");
    var other_secret = long_secret;
    other_secret[79] = 'z';
    const key2 = sigv4.deriveSigningKey(&other_secret, "20240229", "us-west-2", "s3");
    try testing.expect(!std.mem.eql(u8, &key1, &key2));
}

test "buildCanonicalRequest collapses internal header whitespace and merges duplicate headers" {
    const alloc = testing.allocator;
    const headers = [_]sigv4.Header{
        .{ .name = "X-Custom", .value = "  foo   bar  " },
        .{ .name = "host", .value = "example.com" },
        .{ .name = "x-custom", .value = "\tbaz\t" },
    };
    const canonical = try sigv4.buildCanonicalRequest(alloc, "GET", "", "", &headers, &sigv4.empty_payload_sha256_hex);
    defer canonical.deinit(alloc);

    const expected =
        "GET\n" ++
        "/\n" ++
        "\n" ++
        "host:example.com\n" ++
        "x-custom:foo bar,baz\n" ++
        "\n" ++
        "host;x-custom\n" ++
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    try testing.expectEqualStrings(expected, canonical.text);
}
