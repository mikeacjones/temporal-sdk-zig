//! Cross-SDK S3 object key layout, S3 safe-character percent-encoding, SHA-256 hashing,
//! and storage claim construction/validation.

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Context = temporal.converter.Context;
const StorageClaim = temporal.converter.StorageClaim;
const sigv4 = @import("sigv4.zig");

pub const claim_bucket = "bucket";
pub const claim_key = "key";
pub const claim_hash_algorithm = "hash_algorithm";
pub const claim_hash_value = "hash_value";
pub const hash_algorithm_sha256 = "sha256";
pub const null_segment = "null";

/// Computes the 64-character lowercase hex SHA-256 digest of `data`.
pub fn sha256Hex(data: []const u8) [64]u8 {
    return sigv4.sha256Hex(data);
}

/// Returns whether `c` is in S3's safe key character set: `[A-Za-z0-9!-_.*'()]`.
fn isS3SafeChar(c: u8) bool {
    return switch (c) {
        'A'...'Z', 'a'...'z', '0'...'9', '!', '-', '_', '.', '*', '\'', '(', ')' => true,
        else => false,
    };
}

/// Percent-encodes every byte of `value` outside S3's safe character set
/// (`[A-Za-z0-9!-_.*'()]`) as uppercase `%XX`.
pub fn encodeSegment(allocator: Allocator, value: []const u8) error{OutOfMemory}![]u8 {
    var out_len: usize = 0;
    for (value) |c| {
        out_len += if (isS3SafeChar(c)) 1 else 3;
    }

    const out = try allocator.alloc(u8, out_len);
    const hex_upper = "0123456789ABCDEF";
    var idx: usize = 0;
    for (value) |c| {
        if (isS3SafeChar(c)) {
            out[idx] = c;
            idx += 1;
        } else {
            out[idx] = '%';
            out[idx + 1] = hex_upper[c >> 4];
            out[idx + 2] = hex_upper[c & 0x0f];
            idx += 3;
        }
    }
    return out;
}

/// Encodes `value` with `encodeSegment`, or returns `"null"` when `value` is empty.
pub fn encodeSegmentOrNull(allocator: Allocator, value: []const u8) error{OutOfMemory}![]u8 {
    if (value.len == 0) return allocator.dupe(u8, null_segment);
    return encodeSegment(allocator, value);
}

/// Builds the cross-SDK S3 object key for `context` and `hex_digest`:
/// - Activity target (`activity_type` or `activity_id` non-empty):
///   `v0/ns/{ns}/at/{activity_type}/ai/{activity_id}/ri/null/d/sha256/{hex_digest}`
/// - Workflow target (`workflow_type` or `workflow_id` non-empty):
///   `v0/ns/{ns}/wt/{workflow_type}/wi/{workflow_id}/ri/null/d/sha256/{hex_digest}`
/// - Namespace only (`namespace` non-empty):
///   `v0/ns/{ns}/d/sha256/{hex_digest}`
/// - Empty context:
///   `v0/d/sha256/{hex_digest}`
pub fn buildObjectKey(
    allocator: Allocator,
    context: *const Context,
    hex_digest: *const [64]u8,
) error{OutOfMemory}![]u8 {
    if (context.activity_type.len > 0 or context.activity_id.len > 0) {
        const ns = try encodeSegmentOrNull(allocator, context.namespace);
        defer allocator.free(ns);
        const at = try encodeSegmentOrNull(allocator, context.activity_type);
        defer allocator.free(at);
        const ai = try encodeSegmentOrNull(allocator, context.activity_id);
        defer allocator.free(ai);
        return allocator.print(
            "v0/ns/{s}/at/{s}/ai/{s}/ri/{s}/d/sha256/{s}",
            .{ ns, at, ai, null_segment, hex_digest.* },
        );
    }

    if (context.workflow_type.len > 0 or context.workflow_id.len > 0) {
        const ns = try encodeSegmentOrNull(allocator, context.namespace);
        defer allocator.free(ns);
        const wt = try encodeSegmentOrNull(allocator, context.workflow_type);
        defer allocator.free(wt);
        const wi = try encodeSegmentOrNull(allocator, context.workflow_id);
        defer allocator.free(wi);
        return allocator.print(
            "v0/ns/{s}/wt/{s}/wi/{s}/ri/{s}/d/sha256/{s}",
            .{ ns, wt, wi, null_segment, hex_digest.* },
        );
    }

    if (context.namespace.len > 0) {
        const ns = try encodeSegment(allocator, context.namespace);
        defer allocator.free(ns);
        return allocator.print("v0/ns/{s}/d/sha256/{s}", .{ ns, hex_digest.* });
    }

    return allocator.print("v0/d/sha256/{s}", .{hex_digest.*});
}

/// Allocates a 4-entry S3 storage claim in `arena` (`bucket`, `key`, `hash_algorithm`,
/// `hash_value`). All strings are copied into `arena`.
pub fn buildClaim(
    arena: Allocator,
    bucket: []const u8,
    object_key: []const u8,
    hash_value: []const u8,
) error{OutOfMemory}!StorageClaim {
    const entries = try arena.alloc(StorageClaim.Entry, 4);
    entries[0] = .{ .key = claim_bucket, .value = try arena.dupe(u8, bucket) };
    entries[1] = .{ .key = claim_key, .value = try arena.dupe(u8, object_key) };
    entries[2] = .{ .key = claim_hash_algorithm, .value = hash_algorithm_sha256 };
    entries[3] = .{ .key = claim_hash_value, .value = try arena.dupe(u8, hash_value) };
    return .{ .data = entries };
}

/// Validated claim fields required to retrieve and verify an object from S3.
pub const ParsedClaim = struct {
    bucket: []const u8,
    key: []const u8,
    hash_value: []const u8,
};

pub const ClaimError = error{
    MissingLocation,
    MissingHash,
    UnsupportedHashAlgorithm,
};

/// Validates that `claim` contains non-empty `bucket`, `key`, `hash_algorithm` (`"sha256"`),
/// and `hash_value` entries.
pub fn parseClaim(claim: StorageClaim) ClaimError!ParsedClaim {
    const bucket = nonEmpty(claim.get(claim_bucket)) orelse return error.MissingLocation;
    const object_key = nonEmpty(claim.get(claim_key)) orelse return error.MissingLocation;
    const alg = nonEmpty(claim.get(claim_hash_algorithm)) orelse return error.MissingHash;
    const hash_value = nonEmpty(claim.get(claim_hash_value)) orelse return error.MissingHash;
    if (!std.mem.eql(u8, alg, hash_algorithm_sha256)) {
        return error.UnsupportedHashAlgorithm;
    }
    return .{
        .bucket = bucket,
        .key = object_key,
        .hash_value = hash_value,
    };
}

fn nonEmpty(v: ?[]const u8) ?[]const u8 {
    const s = v orelse return null;
    return if (s.len > 0) s else null;
}
