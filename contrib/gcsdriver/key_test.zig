//! Unit tests for cross-SDK object key layout, GCS JSON API path-segment and query
//! percent-encoding, SHA-256 hex digests, bucket validation, and claim construction/validation.

const std = @import("std");
const temporal = @import("temporal");
const key = @import("key.zig");
const testing = std.testing;
const Context = temporal.converter.Context;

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

test "buildObjectKey percent-encodes unsafe characters in key segments" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const ctx: Context = .{
        .namespace = "ns/1",
        .workflow_type = "Wf Type?v=1&x=2",
        .workflow_id = "id%20with+plus#hash~ok_.-",
    };
    const got = try key.buildObjectKey(a, &ctx, hash);
    try testing.expectEqualStrings(
        "v0/ns/ns%2F1/wt/Wf%20Type%3Fv%3D1%26x%3D2/wi/id%2520with%2Bplus%23hash~ok_.-/ri/null/d/sha256/" ++ hash,
        got,
    );
}

test "encodePathSegment and encodeQueryValue encode slashes, percents, and delimiters" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const obj_key = "v0/ns/a%2Fb/d/sha256/deadbeef";
    const path_seg = try key.encodePathSegment(a, obj_key);
    try testing.expectEqualStrings("v0%2Fns%2Fa%252Fb%2Fd%2Fsha256%2Fdeadbeef", path_seg);
    try testing.expect(std.mem.findScalar(u8, path_seg, '/') == null);

    const query_val = try key.encodeQueryValue(a, "dir/file name&a=b+c?d#e%2F");
    try testing.expectEqualStrings("dir%2Ffile%20name%26a%3Db%2Bc%3Fd%23e%252F", query_val);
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
    const claim = try key.buildClaim(a, "my-bucket", "v0/ns/default/d/sha256/" ++ hash, hash);
    const parsed = try key.parseClaim(claim);
    try testing.expectEqualStrings("my-bucket", parsed.bucket);
    try testing.expectEqualStrings("v0/ns/default/d/sha256/" ++ hash, parsed.key);
    try testing.expectEqualStrings("sha256", parsed.hash_algorithm);
    try testing.expectEqualStrings(hash, parsed.hash_value);

    // Arbitrary/cross-SDK object keys remain accepted by parseClaim
    const cross_claim = try key.buildClaim(a, "legacy-bucket", "custom/prefix with spaces/object%2F1.bin", hash);
    const parsed_cross = try key.parseClaim(cross_claim);
    try testing.expectEqualStrings("custom/prefix with spaces/object%2F1.bin", parsed_cross.key);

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
    // Missing key
    try testing.expectError(error.MissingKey, key.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "my-bucket" },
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
