//! Unit tests for cross-SDK object key layout, GCS JSON API path-segment and query
//! percent-encoding, SHA-256 hex digests, bucket validation, and claim construction/validation.

const std = @import("std");
const temporal = @import("temporal");
const key = @import("key.zig");
const testing = std.testing;
const Context = temporal.converter.Context;

fn repeatBytes(comptime s: []const u8, comptime n: usize) [s.len * n]u8 {
    var out: [s.len * n]u8 = undefined;
    for (0..n) |i| {
        @memcpy(out[i * s.len ..][0..s.len], s);
    }
    return out;
}

test "sha256Hex computes 64-character lowercase hex digests" {
    const empty_hex = key.sha256Hex("");
    try testing.expectEqualStrings(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        &empty_hex,
    );

    const hello_hex = key.sha256Hex("hello");
    try testing.expectEqualStrings(
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
        &hello_hex,
    );
}

test "buildObjectKey matches cross-SDK layout across empty, namespace, workflow, and activity contexts" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    // Empty context
    {
        const ctx: Context = .{};
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings("v0/d/sha256/" ++ hash, got);
    }

    // Namespace-only context
    {
        const ctx: Context = .{ .namespace = "default" };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings("v0/ns/default/d/sha256/" ++ hash, got);
    }

    // Nexus context (namespace-only key, workflow/activity empty)
    {
        const ctx: Context = .{
            .namespace = "nexus-ns",
            .nexus = .{ .endpoint = "ep", .service = "svc", .operation = "op" },
        };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings("v0/ns/nexus-ns/d/sha256/" ++ hash, got);
    }

    // Workflow target
    {
        const ctx: Context = .{
            .namespace = "prod",
            .workflow_type = "OrderWorkflow",
            .workflow_id = "order-42",
        };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings("v0/ns/prod/wt/OrderWorkflow/wi/order-42/ri/null/d/sha256/" ++ hash, got);
    }

    // Workflow target with partial fields uses "null" for missing components
    {
        const ctx: Context = .{
            .namespace = "prod",
            .workflow_id = "wf-only-id",
        };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings("v0/ns/prod/wt/null/wi/wf-only-id/ri/null/d/sha256/" ++ hash, got);
    }

    // Activity target takes precedence over workflow fields
    {
        const ctx: Context = .{
            .namespace = "prod",
            .workflow_type = "OrderWorkflow",
            .workflow_id = "order-42",
            .activity_type = "ChargeCard",
            .activity_id = "act-7",
        };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings("v0/ns/prod/at/ChargeCard/ai/act-7/ri/null/d/sha256/" ++ hash, got);
    }

    // Activity target with missing namespace and activity_type
    {
        const ctx: Context = .{
            .activity_id = "standalone-1",
        };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings("v0/ns/null/at/null/ai/standalone-1/ri/null/d/sha256/" ++ hash, got);
    }
}

test "buildObjectKey encodes GCS object key segments per cross-SDK rules" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    // Cross-SDK key case with raw space, escaped slash, and raw plus sign.
    {
        const ctx: Context = .{
            .namespace = "my namespace",
            .workflow_type = "my/workflow",
            .workflow_id = "wf id+1",
        };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings(
            "v0/ns/my namespace/wt/my%2Fworkflow/wi/wf id+1/ri/null/d/sha256/" ++ hash,
            got,
        );
    }

    // Spaces, +, =, &, and valid non-ASCII UTF-8 stay raw; only GCS-unsafe chars are escaped.
    {
        const ctx: Context = .{
            .namespace = "ns/1",
            .workflow_type = "Wf Type?v=1&x=2",
            .workflow_id = "id%20with+plus#hash~ok_.-日本語",
        };
        const got = try key.buildObjectKey(a, &ctx, hash);
        try testing.expectEqualStrings(
            "v0/ns/ns%2F1/wt/Wf Type%3Fv=1&x=2/wi/id%2520with+plus%23hash~ok_.-日本語/ri/null/d/sha256/" ++ hash,
            got,
        );
    }

    // Exact unsafe ASCII set: # [ ] * ? : " < > | / %
    try testing.expectEqualStrings(
        "%23%5B%5D%2A%3F%3A%22%3C%3E%7C%2F%25",
        try key.encodeKeySegment(a, "#[]*?:\"<>|/%"),
    );

    // Safe ASCII symbols remain raw (including space, +, =, &, !, $, ', (, ), ,, ;, @, \, ^, _, `, {, }, ~, -, .)
    const raw_ascii = " !$&'()+,-.;=@\\^_`{}~";
    try testing.expectEqualStrings(raw_ascii, try key.encodeKeySegment(a, raw_ascii));

    // Whole segments "." and ".." encode as %2E and %2E%2E; dots inside other segments remain raw.
    try testing.expectEqualStrings("%2E", try key.encodeKeySegment(a, "."));
    try testing.expectEqualStrings("%2E%2E", try key.encodeKeySegment(a, ".."));
    try testing.expectEqualStrings("...", try key.encodeKeySegment(a, "..."));
    try testing.expectEqualStrings(".hidden", try key.encodeKeySegment(a, ".hidden"));
    try testing.expectEqualStrings("a..b", try key.encodeKeySegment(a, "a..b"));

    // C0 control characters (0x00..=0x1F) and DEL (0x7F) are percent-encoded.
    try testing.expectEqualStrings(
        "%00%01%09%0A%0D%1F%7F",
        try key.encodeKeySegment(a, "\x00\x01\x09\x0a\x0d\x1f\x7f"),
    );

    // C1 control characters (U+0080..=U+009F) have their UTF-8 bytes percent-encoded,
    // while U+00A0 and higher valid UTF-8 code points stay raw.
    try testing.expectEqualStrings(
        "%C2%80%C2%85%C2%9F\xc2\xa0café%2F日本語🚀",
        try key.encodeKeySegment(a, "\xc2\x80\xc2\x85\xc2\x9f\xc2\xa0café/日本語🚀"),
    );

    // Invalid UTF-8 bytes are percent-encoded so the object key remains valid UTF-8.
    const encoded_invalid = try key.encodeKeySegment(a, "a\xff\x80\xc2b");
    try testing.expectEqualStrings("a%FF%80%C2b", encoded_invalid);
    try testing.expect(std.unicode.utf8ValidateSlice(encoded_invalid));

    // Exhaustive check across all ASCII bytes (0x00..=0x7F) inside a multi-byte segment.
    for (0..128) |byte_usize| {
        const b: u8 = @intCast(byte_usize);
        const input = [3]u8{ 'x', b, 'y' };
        const encoded = try key.encodeKeySegment(a, &input);
        const should_escape = b <= 0x1f or b == 0x7f or
            std.mem.findScalar(u8, "#[]*?:\"<>|/%", b) != null;
        if (should_escape) {
            const expected = try a.print("x%{X:0>2}y", .{b});
            try testing.expectEqualStrings(expected, encoded);
        } else {
            try testing.expectEqualStrings(&input, encoded);
        }
    }

    // Exhaustive check across all C1 control code points (U+0080..=U+009F).
    for (0x80..0xa0) |second_usize| {
        const b2: u8 = @intCast(second_usize);
        const input = [2]u8{ 0xc2, b2 };
        const expected = try a.print("%C2%{X:0>2}", .{b2});
        try testing.expectEqualStrings(expected, try key.encodeKeySegment(a, &input));
    }
}

test "buildObjectKey keeps keys up to 1024 bytes and falls back to namespace scope at 1025 bytes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const expected_ns_fallback = "v0/ns/default/d/sha256/" ++ hash;
    const expected_bare_fallback = "v0/d/sha256/" ++ hash;

    // Workflow target: "v0/ns/default/wt/OrderWorkflow/wi/" (34) + wi + "/ri/null/d/sha256/" (18) + hash (64) = 116 + wi.len.
    {
        const wi_1024: []const u8 = &@as([908]u8, @splat('w'));
        const got_1024 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = wi_1024,
        }, hash);
        try testing.expectEqual(key.max_object_name_bytes, got_1024.len);
        try testing.expectEqualStrings(
            "v0/ns/default/wt/OrderWorkflow/wi/" ++ wi_1024 ++ "/ri/null/d/sha256/" ++ hash,
            got_1024,
        );

        const wi_1025: []const u8 = &@as([909]u8, @splat('w'));
        const got_1025 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = wi_1025,
        }, hash);
        try testing.expectEqualStrings(expected_ns_fallback, got_1025);

        // Temporal's default 1000-byte ASCII workflow ID limit (1116-byte full key).
        const wi_1000: []const u8 = &@as([1000]u8, @splat('w'));
        const got_1000 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = wi_1000,
        }, hash);
        try testing.expectEqualStrings(expected_ns_fallback, got_1000);
    }

    // Activity target: "v0/ns/default/at/ChargeCard/ai/" (31) + ai + "/ri/null/d/sha256/" (18) + hash (64) = 113 + ai.len.
    {
        const ai_1024: []const u8 = &@as([911]u8, @splat('a'));
        const got_1024 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = "short",
            .activity_type = "ChargeCard",
            .activity_id = ai_1024,
        }, hash);
        try testing.expectEqual(key.max_object_name_bytes, got_1024.len);
        try testing.expectEqualStrings(
            "v0/ns/default/at/ChargeCard/ai/" ++ ai_1024 ++ "/ri/null/d/sha256/" ++ hash,
            got_1024,
        );

        // At 1025 bytes, drops activity segments and falls back to namespace scope (not workflow scope).
        const ai_1025: []const u8 = &@as([912]u8, @splat('a'));
        const got_1025 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = "short",
            .activity_type = "ChargeCard",
            .activity_id = ai_1025,
        }, hash);
        try testing.expectEqualStrings(expected_ns_fallback, got_1025);
    }

    // Multi-byte UTF-8 characters remain raw (3 bytes per CJK rune) and still respect the 1024-byte UTF-8 limit.
    {
        const cjk = "中";
        const cjk_302 = comptime repeatBytes(cjk, 302);
        const wi_utf8_1024 = cjk_302 ++ "aa".*; // 116 + 906 + 2 = 1024
        const got_utf8_1024 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = &wi_utf8_1024,
        }, hash);
        try testing.expectEqual(key.max_object_name_bytes, got_utf8_1024.len);
        try testing.expect(std.mem.startsWith(u8, got_utf8_1024, "v0/ns/default/wt/OrderWorkflow/wi/中"));

        const wi_utf8_1025 = comptime repeatBytes(cjk, 303); // 116 + 909 = 1025
        const got_utf8_1025 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = &wi_utf8_1025,
        }, hash);
        try testing.expectEqualStrings(expected_ns_fallback, got_utf8_1025);

        const ai_utf8_over = comptime repeatBytes(cjk, 304); // 113 + 912 = 1025
        const got_act_utf8 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .activity_type = "ChargeCard",
            .activity_id = &ai_utf8_over,
        }, hash);
        try testing.expectEqualStrings(expected_ns_fallback, got_act_utf8);
    }

    // Escaped unsafe characters expand 3x ('/' -> "%2F") and trigger fallback at 1025 encoded bytes.
    {
        const slashes_302: [302]u8 = @splat('/');
        const wi_slash_1024 = slashes_302 ++ "aa".*; // 116 + 302*3 + 2 = 1024
        const got_slash_1024 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = &wi_slash_1024,
        }, hash);
        try testing.expectEqual(key.max_object_name_bytes, got_slash_1024.len);
        try testing.expect(std.mem.startsWith(u8, got_slash_1024, "v0/ns/default/wt/OrderWorkflow/wi/%2F"));

        const wi_slash_1025: [303]u8 = @splat('/'); // 116 + 303*3 = 1025
        const got_slash_1025 = try key.buildObjectKey(a, &.{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = &wi_slash_1025,
        }, hash);
        try testing.expectEqualStrings(expected_ns_fallback, got_slash_1025);
    }

    // Empty namespace or overlong namespace falls back to bare content-addressed key.
    {
        const long_id: []const u8 = &@as([1000]u8, @splat('x'));
        try testing.expectEqualStrings(
            expected_bare_fallback,
            try key.buildObjectKey(a, &.{ .workflow_id = long_id }, hash),
        );
        try testing.expectEqualStrings(
            expected_bare_fallback,
            try key.buildObjectKey(a, &.{ .activity_id = long_id }, hash),
        );

        // "v0/ns/" (6) + ns + "/d/sha256/" (10) + hash (64) = 80 + ns.len.
        const ns_1024: []const u8 = &@as([944]u8, @splat('n'));
        const got_ns_1024 = try key.buildObjectKey(a, &.{ .namespace = ns_1024 }, hash);
        try testing.expectEqual(key.max_object_name_bytes, got_ns_1024.len);
        try testing.expectEqualStrings("v0/ns/" ++ ns_1024 ++ "/d/sha256/" ++ hash, got_ns_1024);

        const ns_1025: []const u8 = &@as([945]u8, @splat('n'));
        const got_ns_1025 = try key.buildObjectKey(a, &.{ .namespace = ns_1025 }, hash);
        try testing.expectEqualStrings(expected_bare_fallback, got_ns_1025);
    }
}

test "encodePathSegment and encodeQueryValue encode slashes, percents, delimiters, and UTF-8" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const obj_key = "v0/ns/my namespace/wt/my%2Fworkflow/wi/wf id+1&a=b中/ri/null/d/sha256/deadbeef";
    const path_seg = try key.encodePathSegment(a, obj_key);
    try testing.expectEqualStrings(
        "v0%2Fns%2Fmy%20namespace%2Fwt%2Fmy%252Fworkflow%2Fwi%2Fwf%20id%2B1%26a%3Db%E4%B8%AD%2Fri%2Fnull%2Fd%2Fsha256%2Fdeadbeef",
        path_seg,
    );
    try testing.expect(std.mem.findScalar(u8, path_seg, '/') == null);

    const query_val = try key.encodeQueryValue(a, "dir/file name&a=b+c?d#e%2F中");
    try testing.expectEqualStrings("dir%2Ffile%20name%26a%3Db%2Bc%3Fd%23e%252F%E4%B8%AD", query_val);
}

test "isValidBucketName accepts valid GCS names and rejects invalid or unsafe ones" {
    const valid = [_][]const u8{
        "b",
        "my-bucket",
        "bucket_123",
        "a.b.c",
        "0123-abc_def.9",
    };
    for (valid) |name| {
        try testing.expect(key.isValidBucketName(name));
    }

    const invalid = [_][]const u8{
        "",
        "MyBucket",
        "bad/bucket",
        "bad\\bucket",
        "bad bucket",
        "bad\rbucket",
        "bad\nbucket",
        "bad\r\nbucket",
        "bad?query",
        "bad#frag",
        "bad%20bucket",
        "-leading",
        "trailing-",
        ".leading",
        "trailing.",
        "_leading",
        "trailing_",
        "a..b",
        ".",
        "..",
    };
    for (invalid) |name| {
        try testing.expect(!key.isValidBucketName(name));
    }

    // Over 222 characters is rejected
    const too_long: []const u8 = &@as([223]u8, @splat('a'));
    try testing.expect(!key.isValidBucketName(too_long));
}

test "buildClaim and parseClaim validate all required fields" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const expected_key = "v0/ns/default/d/sha256/" ++ hash;
    const claim = try key.buildClaim(a, "my-bucket", expected_key, hash);
    try testing.expectEqual(@as(usize, 5), claim.data.len);
    try testing.expectEqualStrings(expected_key, claim.get(key.claim_object_name).?);
    try testing.expectEqualStrings(expected_key, claim.get(key.claim_key).?);

    const parsed = try key.parseClaim(claim);
    try testing.expectEqualStrings("my-bucket", parsed.bucket);
    try testing.expectEqualStrings(expected_key, parsed.key);
    try testing.expectEqualStrings("sha256", parsed.hash_algorithm);
    try testing.expectEqualStrings(hash, parsed.hash_value);

    // Go gcsdriver v0.3.0 object_name-only claim (no "key" entry)
    const object_name_only: temporal.converter.StorageClaim = .{ .data = &.{
        .{ .key = "bucket", .value = "legacy-bucket" },
        .{ .key = "object_name", .value = "custom/prefix with spaces/object%2F1.bin" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } };
    const parsed_object_name_only = try key.parseClaim(object_name_only);
    try testing.expectEqualStrings("legacy-bucket", parsed_object_name_only.bucket);
    try testing.expectEqualStrings("custom/prefix with spaces/object%2F1.bin", parsed_object_name_only.key);

    // When both object_name and key are present and non-empty, object_name is preferred
    const parsed_both = try key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "object_name", .value = "preferred/object" },
        .{ .key = "key", .value = "fallback/key" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } });
    try testing.expectEqualStrings("preferred/object", parsed_both.key);

    // Fallback to key when object_name is absent
    const parsed_key_only = try key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "key", .value = "fallback/key-only" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } });
    try testing.expectEqualStrings("fallback/key-only", parsed_key_only.key);

    // Fallback to key when object_name is empty
    const parsed_empty_object_name = try key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "object_name", .value = "" },
        .{ .key = "key", .value = "fallback/after-empty" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } });
    try testing.expectEqualStrings("fallback/after-empty", parsed_empty_object_name.key);

    // Missing bucket
    try testing.expectError(error.MissingBucket, key.parseClaim(.{ .data = &.{
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } }));
    // Invalid bucket
    try testing.expectError(error.InvalidBucket, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "bad/bucket" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } }));
    // Missing object_name and key (absent or empty)
    try testing.expectError(error.MissingKey, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } }));
    try testing.expectError(error.MissingKey, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "object_name", .value = "" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } }));
    try testing.expectError(error.MissingKey, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "key", .value = "" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } }));
    try testing.expectError(error.MissingKey, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "object_name", .value = "" },
        .{ .key = "key", .value = "" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = hash },
    } }));
    // Missing hash_algorithm
    try testing.expectError(error.MissingHashAlgorithm, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_value", .value = hash },
    } }));
    // Unsupported hash_algorithm
    try testing.expectError(error.UnsupportedHashAlgorithm, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "md5" },
        .{ .key = "hash_value", .value = hash },
    } }));
    // Missing hash_value
    try testing.expectError(error.MissingHashValue, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
    } }));
    // Invalid hash_value (wrong length or non-hex)
    try testing.expectError(error.InvalidHashValue, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = "abcd" },
    } }));
    const non_hex_hash: []const u8 = &@as([64]u8, @splat('z'));
    try testing.expectError(error.InvalidHashValue, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = non_hex_hash },
    } }));
}
