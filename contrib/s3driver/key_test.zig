const std = @import("std");
const testing = std.testing;
const temporal = @import("temporal");
const key_mod = @import("key.zig");
const Context = temporal.converter.Context;
const StorageClaim = temporal.converter.StorageClaim;

const sample_hash: [64]u8 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".*;

test "encodeSegment preserves S3 safe characters and percent-encodes everything else uppercase" {
    const alloc = testing.allocator;

    const safe = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!-_.*'()";
    const encoded_safe = try key_mod.encodeSegment(alloc, safe);
    defer alloc.free(encoded_safe);
    try testing.expectEqualStrings(safe, encoded_safe);

    // Spaces, slashes, percent, tilde, plus, colon, and UTF-8 bytes must be percent-encoded.
    const special = "a b/c%20~+:caf\xc3\xa9";
    const encoded_special = try key_mod.encodeSegment(alloc, special);
    defer alloc.free(encoded_special);
    try testing.expectEqualStrings("a%20b%2Fc%2520%7E%2B%3Acaf%C3%A9", encoded_special);

    const empty = try key_mod.encodeSegment(alloc, "");
    defer alloc.free(empty);
    try testing.expectEqualStrings("", empty);

    const empty_or_null = try key_mod.encodeSegmentOrNull(alloc, "");
    defer alloc.free(empty_or_null);
    try testing.expectEqualStrings("null", empty_or_null);
}

test "buildObjectKey formats activity, workflow, namespace-only, and empty contexts per cross-SDK layout" {
    const alloc = testing.allocator;

    // 1. Empty context
    {
        const ctx: Context = .{};
        const k = try key_mod.buildObjectKey(alloc, &ctx, &sample_hash);
        defer alloc.free(k);
        try testing.expectEqualStrings(
            "v0/d/sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            k,
        );
    }

    // 2. Namespace only
    {
        const ctx: Context = .{ .namespace = "my ns/prod" };
        const k = try key_mod.buildObjectKey(alloc, &ctx, &sample_hash);
        defer alloc.free(k);
        try testing.expectEqualStrings(
            "v0/ns/my%20ns%2Fprod/d/sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            k,
        );
    }

    // 3. Workflow target (both workflow_type and workflow_id)
    {
        const ctx: Context = .{
            .namespace = "default",
            .workflow_type = "Order/Workflow",
            .workflow_id = "order:123",
        };
        const k = try key_mod.buildObjectKey(alloc, &ctx, &sample_hash);
        defer alloc.free(k);
        try testing.expectEqualStrings(
            "v0/ns/default/wt/Order%2FWorkflow/wi/order%3A123/ri/null/d/sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            k,
        );
    }

    // 4. Workflow target with partial fields -> missing segments encoded as "null"
    {
        const ctx: Context = .{ .workflow_id = "wf-only" };
        const k = try key_mod.buildObjectKey(alloc, &ctx, &sample_hash);
        defer alloc.free(k);
        try testing.expectEqualStrings(
            "v0/ns/null/wt/null/wi/wf-only/ri/null/d/sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            k,
        );
    }

    // 5. Activity target takes precedence over workflow fields when both are present
    {
        const ctx: Context = .{
            .namespace = "prod",
            .workflow_type = "OrderWorkflow",
            .workflow_id = "wf-1",
            .activity_type = "Charge Card",
            .activity_id = "act-42",
        };
        const k = try key_mod.buildObjectKey(alloc, &ctx, &sample_hash);
        defer alloc.free(k);
        try testing.expectEqualStrings(
            "v0/ns/prod/at/Charge%20Card/ai/act-42/ri/null/d/sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            k,
        );
    }

    // 6. Activity target with only activity_type -> empty namespace & activity_id become "null"
    {
        const ctx: Context = .{ .activity_type = "SendEmail" };
        const k = try key_mod.buildObjectKey(alloc, &ctx, &sample_hash);
        defer alloc.free(k);
        try testing.expectEqualStrings(
            "v0/ns/null/at/SendEmail/ai/null/ri/null/d/sha256/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            k,
        );
    }
}

test "buildClaim and parseClaim validate required claim fields and hash_algorithm" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const claim = try key_mod.buildClaim(a, "my-bucket", "v0/d/sha256/" ++ &sample_hash, &sample_hash);
    try testing.expectEqual(@as(usize, 4), claim.data.len);
    const parsed = try key_mod.parseClaim(claim);
    try testing.expectEqualStrings("my-bucket", parsed.bucket);
    try testing.expectEqualStrings("v0/d/sha256/" ++ &sample_hash, parsed.key);
    try testing.expectEqualStrings(&sample_hash, parsed.hash_value);

    // Missing bucket
    try testing.expectError(error.MissingLocation, key_mod.parseClaim(.{ .data = &.{
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &sample_hash },
    } }));
    // Empty bucket
    try testing.expectError(error.MissingLocation, key_mod.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &sample_hash },
    } }));
    // Missing key
    try testing.expectError(error.MissingLocation, key_mod.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "b" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &sample_hash },
    } }));
    // Missing hash_algorithm
    try testing.expectError(error.MissingHash, key_mod.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "b" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_value", .value = &sample_hash },
    } }));
    // Missing hash_value
    try testing.expectError(error.MissingHash, key_mod.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "b" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "sha256" },
    } }));
    // Unsupported hash_algorithm
    try testing.expectError(error.UnsupportedHashAlgorithm, key_mod.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "b" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "md5" },
        .{ .key = "hash_value", .value = &sample_hash },
    } }));
    // Case-sensitive hash_algorithm check
    try testing.expectError(error.UnsupportedHashAlgorithm, key_mod.parseClaim(.{ .data = &.{
        .{ .key = "bucket", .value = "b" },
        .{ .key = "key", .value = "k" },
        .{ .key = "hash_algorithm", .value = "SHA256" },
        .{ .key = "hash_value", .value = &sample_hash },
    } }));
}
