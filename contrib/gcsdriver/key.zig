//! Cross-SDK object key builder, percent-encoding for GCS JSON API path segments and query
//! parameters, SHA-256 hex digest computation, and storage claim construction/validation.

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const StorageClaim = temporal.converter.StorageClaim;
const Context = temporal.converter.Context;

pub const hash_algorithm = "sha256";
pub const sha256_hex_len: usize = 64;
/// Maximum GCS object name length in UTF-8 bytes.
pub const max_object_name_bytes: usize = 1024;

pub const claim_bucket = "bucket";
pub const claim_object_name = "object_name";
pub const claim_key = "key";
pub const claim_hash_algorithm = "hash_algorithm";
pub const claim_hash_value = "hash_value";

pub const ParsedClaim = struct {
    bucket: []const u8,
    key: []const u8,
    hash_algorithm: []const u8,
    hash_value: []const u8,
};

pub const ClaimError = error{
    MissingBucket,
    InvalidBucket,
    MissingKey,
    MissingHashAlgorithm,
    UnsupportedHashAlgorithm,
    MissingHashValue,
    InvalidHashValue,
};

/// Computes the 64-character lowercase hex SHA-256 digest of `data`.
pub fn sha256Hex(data: []const u8) [sha256_hex_len]u8 {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(data, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

/// Validates a GCS bucket name: non-empty, at most 222 bytes, starts and ends with a
/// lowercase ASCII letter or digit, contains only `[a-z0-9._-]`, and contains no `..`.
pub fn isValidBucketName(bucket: []const u8) bool {
    if (bucket.len == 0 or bucket.len > 222) return false;
    if (!isLowerAlnum(bucket[0]) or !isLowerAlnum(bucket[bucket.len - 1])) return false;
    var prev_dot = false;
    for (bucket) |c| {
        const ok = isLowerAlnum(c) or c == '-' or c == '_' or c == '.';
        if (!ok) return false;
        if (c == '.') {
            if (prev_dot) return false;
            prev_dot = true;
        } else {
            prev_dot = false;
        }
    }
    return true;
}

fn isLowerAlnum(c: u8) bool {
    return (c >= 'a' and c <= 'z') or (c >= '0' and c <= '9');
}

/// Returns true for RFC 3986 unreserved characters (`[A-Za-z0-9._~-]`).
pub fn isUnreserved(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '-' or c == '.' or c == '_' or c == '~';
}

/// Percent-encodes every byte outside RFC 3986 unreserved characters (`[A-Za-z0-9._~-]`) as
/// uppercase `%XX`. Used for GCS JSON API single-path-segment object names (`/` -> `%2F`) and
/// query parameter values (`name=...`).
pub fn percentEncode(arena: Allocator, input: []const u8) error{OutOfMemory}![]const u8 {
    var extra: usize = 0;
    for (input) |c| {
        if (!isUnreserved(c)) extra += 2;
    }
    if (extra == 0) return arena.dupe(u8, input);

    const out = try arena.alloc(u8, input.len + extra);
    const hex_digits = "0123456789ABCDEF";
    var idx: usize = 0;
    for (input) |c| {
        if (isUnreserved(c)) {
            out[idx] = c;
            idx += 1;
        } else {
            out[idx] = '%';
            out[idx + 1] = hex_digits[c >> 4];
            out[idx + 2] = hex_digits[c & 0x0f];
            idx += 3;
        }
    }
    return out;
}

fn isUnsafeKeySegmentByte(c: u8) bool {
    return c <= 0x1f or c == 0x7f or switch (c) {
        '#', '[', ']', '*', '?', ':', '"', '<', '>', '|', '/', '%' => true,
        else => false,
    };
}

const KeySegmentRun = struct {
    len: usize,
    escape: bool,
};

fn nextKeySegmentRun(value: []const u8, i: usize) KeySegmentRun {
    const b = value[i];
    if (b < 0x80) {
        return .{ .len = 1, .escape = isUnsafeKeySegmentByte(b) };
    }
    if (std.unicode.utf8ByteSequenceLength(b)) |len| {
        if (i + len <= value.len) {
            if (std.unicode.utf8Decode(value[i .. i + len])) |cp| {
                // Escape C1 control characters (U+0080..=U+009F); leave all other valid UTF-8 raw.
                return .{ .len = len, .escape = cp >= 0x80 and cp <= 0x9f };
            } else |_| {}
        }
    } else |_| {}
    // Escape invalid UTF-8 bytes so the resulting GCS object name remains valid UTF-8.
    return .{ .len = 1, .escape = true };
}

/// Encodes one cross-SDK GCS object key segment:
/// - Empty values encode as `"null"` to match `ri/null` and avoid empty path components.
/// - Whole segments `"."` and `".."` encode as `"%2E"` and `"%2E%2E"`.
/// - C0 control bytes (`0x00..=0x1F`), DEL (`0x7F`), C1 control code points
///   (`U+0080..=U+009F`), invalid UTF-8 bytes, and `# [ ] * ? : " < > | / %` are
///   percent-encoded as uppercase `%XX`.
/// - Spaces, `+`, `=`, `&`, and valid non-ASCII UTF-8 outside C1 controls are left raw.
pub fn encodeKeySegment(arena: Allocator, value: []const u8) error{OutOfMemory}![]const u8 {
    if (value.len == 0) return "null";
    if (std.mem.eql(u8, value, ".")) return "%2E";
    if (std.mem.eql(u8, value, "..")) return "%2E%2E";

    var extra: usize = 0;
    var i: usize = 0;
    while (i < value.len) {
        const run = nextKeySegmentRun(value, i);
        if (run.escape) extra += run.len * 2;
        i += run.len;
    }
    if (extra == 0) return arena.dupe(u8, value);

    const out = try arena.alloc(u8, value.len + extra);
    const hex_digits = "0123456789ABCDEF";
    var idx: usize = 0;
    i = 0;
    while (i < value.len) {
        const run = nextKeySegmentRun(value, i);
        const slice = value[i .. i + run.len];
        if (run.escape) {
            for (slice) |c| {
                out[idx] = '%';
                out[idx + 1] = hex_digits[c >> 4];
                out[idx + 2] = hex_digits[c & 0x0f];
                idx += 3;
            }
        } else {
            @memcpy(out[idx .. idx + run.len], slice);
            idx += run.len;
        }
        i += run.len;
    }
    std.debug.assert(idx == out.len);
    return out;
}

/// Encodes a GCS JSON API path segment (bucket name after `/b/` or object name after `/o/`),
/// encoding `/` as `%2F` and `%` as `%25` so the entire key travels as a single path segment.
pub fn encodePathSegment(arena: Allocator, value: []const u8) error{OutOfMemory}![]const u8 {
    return percentEncode(arena, value);
}

/// Encodes a GCS JSON API query parameter value (such as `name=...`).
pub fn encodeQueryValue(arena: Allocator, value: []const u8) error{OutOfMemory}![]const u8 {
    return percentEncode(arena, value);
}

/// Builds the cross-SDK content-addressed object key for `context` and lowercase SHA-256 hex
/// `hash_hex`:
/// - Activity target (`activity_type.len > 0 or activity_id.len > 0`):
///   `v0/ns/{ns}/at/{at}/ai/{ai}/ri/null/d/sha256/{hash_hex}`
/// - Workflow target (`workflow_type.len > 0 or workflow_id.len > 0`):
///   `v0/ns/{ns}/wt/{wt}/wi/{wi}/ri/null/d/sha256/{hash_hex}`
/// - Namespace-only (`namespace.len > 0`):
///   `v0/ns/{ns}/d/sha256/{hash_hex}`
/// - Empty context:
///   `v0/d/sha256/{hash_hex}`
///
/// When an activity- or workflow-scoped key exceeds `max_object_name_bytes` (1024 bytes),
/// the activity/workflow segments are dropped and the key falls back to the namespace-scoped
/// form `v0/ns/{ns}/d/sha256/{hash_hex}` (or `v0/d/sha256/{hash_hex}` when the namespace is
/// empty or itself exceeds the limit).
pub fn buildObjectKey(arena: Allocator, context: *const Context, hash_hex: []const u8) error{OutOfMemory}![]const u8 {
    const encoded_ns: ?[]const u8 = if (context.namespace.len > 0)
        try encodeKeySegment(arena, context.namespace)
    else
        null;
    const ns = encoded_ns orelse "null";

    if (context.activity_type.len > 0 or context.activity_id.len > 0) {
        const at = try encodeKeySegment(arena, context.activity_type);
        const ai = try encodeKeySegment(arena, context.activity_id);
        const full = try arena.print("v0/ns/{s}/at/{s}/ai/{s}/ri/null/d/{s}/{s}", .{ ns, at, ai, hash_algorithm, hash_hex });
        if (full.len <= max_object_name_bytes) return full;
    } else if (context.workflow_type.len > 0 or context.workflow_id.len > 0) {
        const wt = try encodeKeySegment(arena, context.workflow_type);
        const wi = try encodeKeySegment(arena, context.workflow_id);
        const full = try arena.print("v0/ns/{s}/wt/{s}/wi/{s}/ri/null/d/{s}/{s}", .{ ns, wt, wi, hash_algorithm, hash_hex });
        if (full.len <= max_object_name_bytes) return full;
    }
    if (encoded_ns) |ns_seg| {
        const ns_key = try arena.print("v0/ns/{s}/d/{s}/{s}", .{ ns_seg, hash_algorithm, hash_hex });
        if (ns_key.len <= max_object_name_bytes) return ns_key;
    }
    return arena.print("v0/d/{s}/{s}", .{ hash_algorithm, hash_hex });
}

/// Builds a GCS `StorageClaim` allocated from `arena`.
pub fn buildClaim(
    arena: Allocator,
    bucket: []const u8,
    object_key: []const u8,
    hash_hex: []const u8,
) error{OutOfMemory}!StorageClaim {
    const entries = try arena.alloc(StorageClaim.Entry, 5);
    const owned_key = try arena.dupe(u8, object_key);
    entries[0] = .{ .key = claim_bucket, .value = try arena.dupe(u8, bucket) };
    entries[1] = .{ .key = claim_object_name, .value = owned_key };
    entries[2] = .{ .key = claim_key, .value = owned_key };
    entries[3] = .{ .key = claim_hash_algorithm, .value = hash_algorithm };
    entries[4] = .{ .key = claim_hash_value, .value = try arena.dupe(u8, hash_hex) };
    return .{ .data = entries };
}

/// Validates and extracts the required GCS claim fields before making any network request.
pub fn parseClaim(claim: StorageClaim) ClaimError!ParsedClaim {
    const bucket = claim.get(claim_bucket) orelse return error.MissingBucket;
    if (bucket.len == 0) return error.MissingBucket;
    if (!isValidBucketName(bucket)) return error.InvalidBucket;

    const object_key = blk: {
        if (claim.get(claim_object_name)) |name| {
            if (name.len > 0) break :blk name;
        }
        if (claim.get(claim_key)) |k| {
            if (k.len > 0) break :blk k;
        }
        return error.MissingKey;
    };

    const alg = claim.get(claim_hash_algorithm) orelse return error.MissingHashAlgorithm;
    if (alg.len == 0) return error.MissingHashAlgorithm;
    if (!std.mem.eql(u8, alg, hash_algorithm)) return error.UnsupportedHashAlgorithm;

    const hash_val = claim.get(claim_hash_value) orelse return error.MissingHashValue;
    if (hash_val.len == 0) return error.MissingHashValue;
    if (!isValidSha256Hex(hash_val)) return error.InvalidHashValue;

    return .{
        .bucket = bucket,
        .key = object_key,
        .hash_algorithm = alg,
        .hash_value = hash_val,
    };
}

/// Returns true when `value` is a 64-character ASCII hexadecimal SHA-256 digest.
pub fn isValidSha256Hex(value: []const u8) bool {
    if (value.len != sha256_hex_len) return false;
    for (value) |c| {
        if (!std.ascii.isHex(c)) return false;
    }
    return true;
}
