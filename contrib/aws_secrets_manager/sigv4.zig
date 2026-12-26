//! Pure Zig AWS Signature Version 4 signing helpers for AWS Secrets Manager requests.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const HmacSha256 = std.crypto.auth.hmac.sha2.HmacSha256;
const Credentials = @import("root.zig").Credentials;

/// UTC timestamp formatted as AWS SigV4 `YYYYMMDDTHHMMSSZ` and `YYYYMMDD`.
pub const AmzDate = struct {
    full: [16]u8,
    date: [8]u8,
};

/// 9999-12-31T23:59:59Z in Unix seconds.
const max_valid_unix_seconds: i64 = 253_402_300_799;

/// Converts Unix epoch seconds to UTC `AmzDate`. Rejects timestamps outside 4-digit UTC
/// years `1970..=9999`.
pub fn formatAmzDate(unix_seconds: i64) error{InvalidTimestamp}!AmzDate {
    if (unix_seconds < 0 or unix_seconds > max_valid_unix_seconds) {
        return error.InvalidTimestamp;
    }

    const secs_u64: u64 = @intCast(unix_seconds);
    const days: u64 = secs_u64 / 86_400;
    const secs_of_day: u64 = secs_u64 % 86_400;

    // Howard Hinnant's civil-from-days algorithm (proleptic Gregorian calendar).
    const z = days + 719_468;
    const era = z / 146_097;
    const doe = z - era * 146_097;
    const yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    const y = yoe + era * 400;
    const doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const mp = (5 * doy + 2) / 153;
    const day = doy - (153 * mp + 2) / 5 + 1;
    const month = if (mp < 10) mp + 3 else mp - 9;
    const year = y + @intFromBool(month <= 2);

    const hour = secs_of_day / 3600;
    const minute = (secs_of_day % 3600) / 60;
    const second = secs_of_day % 60;

    var result: AmzDate = .{
        .full = undefined,
        .date = undefined,
    };
    _ = std.mem.print(&result.date, "{d:0>4}{d:0>2}{d:0>2}", .{ year, month, day }) catch unreachable;
    _ = std.mem.print(&result.full, "{s}T{d:0>2}{d:0>2}{d:0>2}Z", .{
        result.date,
        hour,
        minute,
        second,
    }) catch unreachable;
    return result;
}

/// RFC 3986 percent-encoding using uppercase hex digits.
/// Unreserved characters (`A-Z a-z 0-9 - _ . ~`) are preserved. When `encode_slash` is false,
/// `'/'` is also preserved (for canonical URI paths); when true, `'/'` is encoded as `%2F`
/// (for query parameter values such as Lambda `secretId`).
pub fn uriEncode(allocator: Allocator, input: []const u8, encode_slash: bool) error{OutOfMemory}![]u8 {
    var out_len: usize = 0;
    for (input) |c| {
        out_len += if (isUriUnreserved(c, encode_slash)) 1 else 3;
    }

    const out = try allocator.alloc(u8, out_len);
    const hex_upper = "0123456789ABCDEF";
    var idx: usize = 0;
    for (input) |c| {
        if (isUriUnreserved(c, encode_slash)) {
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

fn isUriUnreserved(c: u8, encode_slash: bool) bool {
    return switch (c) {
        'A'...'Z', 'a'...'z', '0'...'9', '-', '_', '.', '~' => true,
        '/' => !encode_slash,
        else => false,
    };
}

/// Formats the HTTP `Host` header for `uri`, omitting default ports (80 for `http`, 443 for
/// `https`) and preserving non-default ports as `host:port`.
pub fn formatHostHeader(allocator: Allocator, uri: std.Uri) error{ OutOfMemory, InvalidEndpoint }![]u8 {
    if (!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) {
        return error.InvalidEndpoint;
    }
    var host_buf: [std.Io.net.HostName.max_len]u8 = undefined;
    const host = std.Io.net.HostName.fromUri(uri, &host_buf) catch return error.InvalidEndpoint;
    const default_port: u16 = if (std.mem.eql(u8, uri.scheme, "https")) 443 else 80;
    if (uri.port) |port| {
        if (port != default_port) {
            return allocator.print("{s}:{d}", .{ host.bytes, port });
        }
    }
    return allocator.dupe(u8, host.bytes);
}

pub const SignRequestParams = struct {
    method: []const u8,
    canonical_uri: []const u8,
    canonical_query: []const u8 = "",
    host: []const u8,
    region: []const u8,
    service: []const u8 = "secretsmanager",
    amz_date: AmzDate,
    content_type: []const u8 = "application/x-amz-json-1.1",
    amz_target: []const u8 = "secretsmanager.GetSecretValue",
    payload: []const u8,
    credentials: Credentials,
};

pub const SignedHeaders = struct {
    authorization: []u8,
    x_amz_date: [16]u8,
    signed_headers: []u8,
    payload_sha256_hex: [64]u8,

    pub fn deinit(self: SignedHeaders, allocator: Allocator) void {
        allocator.free(self.authorization);
        allocator.free(self.signed_headers);
    }
};

const signed_headers_no_token = "content-type;host;x-amz-date;x-amz-target";
const signed_headers_with_token = "content-type;host;x-amz-date;x-amz-security-token;x-amz-target";

/// Signs an AWS Secrets Manager `GetSecretValue` (or compatible JSON-RPC) request with AWS
/// Signature Version 4 (`AWS4-HMAC-SHA256`).
pub fn signGetSecretValue(allocator: Allocator, params: SignRequestParams) error{OutOfMemory}!SignedHeaders {
    var payload_digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(params.payload, &payload_digest, .{});
    const payload_sha256_hex = std.fmt.bytesToHex(payload_digest, .lower);

    const has_session_token = params.credentials.session_token.len > 0;
    const signed_headers_str = if (has_session_token) signed_headers_with_token else signed_headers_no_token;

    // 1. Hash CanonicalRequest directly without allocating an intermediate buffer.
    var canonical_hasher = Sha256.init(.{});
    canonical_hasher.update(params.method);
    canonical_hasher.update("\n");
    canonical_hasher.update(if (params.canonical_uri.len == 0) "/" else params.canonical_uri);
    canonical_hasher.update("\n");
    canonical_hasher.update(params.canonical_query);
    canonical_hasher.update("\n");

    // Canonical headers, strictly sorted by lowercase header name.
    hashCanonicalHeader(&canonical_hasher, "content-type", params.content_type);
    hashCanonicalHeader(&canonical_hasher, "host", params.host);
    hashCanonicalHeader(&canonical_hasher, "x-amz-date", &params.amz_date.full);
    if (has_session_token) {
        hashCanonicalHeader(&canonical_hasher, "x-amz-security-token", params.credentials.session_token);
    }
    hashCanonicalHeader(&canonical_hasher, "x-amz-target", params.amz_target);

    canonical_hasher.update("\n");
    canonical_hasher.update(signed_headers_str);
    canonical_hasher.update("\n");
    canonical_hasher.update(&payload_sha256_hex);

    var canonical_digest: [Sha256.digest_length]u8 = undefined;
    canonical_hasher.final(&canonical_digest);
    const canonical_hash_hex = std.fmt.bytesToHex(canonical_digest, .lower);

    // 2. Derive the SigV4 signing key: kDate -> kRegion -> kService -> kSigning.
    var k_date: [HmacSha256.mac_length]u8 = undefined;
    deriveKDate(&k_date, params.credentials.secret_access_key, &params.amz_date.date);
    defer std.crypto.secureZero(u8, &k_date);

    var k_region: [HmacSha256.mac_length]u8 = undefined;
    HmacSha256.create(&k_region, params.region, &k_date);
    defer std.crypto.secureZero(u8, &k_region);

    var k_service: [HmacSha256.mac_length]u8 = undefined;
    HmacSha256.create(&k_service, params.service, &k_region);
    defer std.crypto.secureZero(u8, &k_service);

    var k_signing: [HmacSha256.mac_length]u8 = undefined;
    HmacSha256.create(&k_signing, "aws4_request", &k_service);
    defer std.crypto.secureZero(u8, &k_signing);

    // 3. Compute Signature = HMAC-SHA256(kSigning, StringToSign).
    var sig_mac = HmacSha256.init(&k_signing);
    sig_mac.update("AWS4-HMAC-SHA256\n");
    sig_mac.update(&params.amz_date.full);
    sig_mac.update("\n");
    sig_mac.update(&params.amz_date.date);
    sig_mac.update("/");
    sig_mac.update(params.region);
    sig_mac.update("/");
    sig_mac.update(params.service);
    sig_mac.update("/aws4_request\n");
    sig_mac.update(&canonical_hash_hex);

    var signature_raw: [HmacSha256.mac_length]u8 = undefined;
    sig_mac.final(&signature_raw);
    const signature_hex = std.fmt.bytesToHex(signature_raw, .lower);

    // 4. Format returned buffers.
    const signed_headers_owned = try allocator.dupe(u8, signed_headers_str);
    errdefer allocator.free(signed_headers_owned);

    const authorization = try allocator.print(
        "AWS4-HMAC-SHA256 Credential={s}/{s}/{s}/{s}/aws4_request, SignedHeaders={s}, Signature={s}",
        .{
            params.credentials.access_key_id,
            params.amz_date.date,
            params.region,
            params.service,
            signed_headers_str,
            signature_hex,
        },
    );

    return .{
        .authorization = authorization,
        .x_amz_date = params.amz_date.full,
        .signed_headers = signed_headers_owned,
        .payload_sha256_hex = payload_sha256_hex,
    };
}

/// Computes `HMAC-SHA256("AWS4" + secret_access_key, date)` without heap allocation.
/// Keys longer than SHA-256's 64-byte block size are pre-hashed with SHA-256 per RFC 2104.
fn deriveKDate(out: *[HmacSha256.mac_length]u8, secret_access_key: []const u8, date: []const u8) void {
    const prefix = "AWS4";
    if (prefix.len + secret_access_key.len <= Sha256.block_length) {
        var key_buf: [Sha256.block_length]u8 = undefined;
        defer std.crypto.secureZero(u8, &key_buf);
        @memcpy(key_buf[0..prefix.len], prefix);
        @memcpy(key_buf[prefix.len .. prefix.len + secret_access_key.len], secret_access_key);
        HmacSha256.create(out, date, key_buf[0 .. prefix.len + secret_access_key.len]);
    } else {
        var key_hasher = Sha256.init(.{});
        key_hasher.update(prefix);
        key_hasher.update(secret_access_key);
        var hashed_key: [Sha256.digest_length]u8 = undefined;
        defer std.crypto.secureZero(u8, &hashed_key);
        key_hasher.final(&hashed_key);
        HmacSha256.create(out, date, &hashed_key);
    }
}

fn hashCanonicalHeader(hasher: *Sha256, lowercase_name: []const u8, raw_value: []const u8) void {
    hasher.update(lowercase_name);
    hasher.update(":");
    const trimmed = std.mem.trim(u8, raw_value, " \t");
    var in_space = false;
    for (trimmed) |c| {
        if (c == ' ' or c == '\t') {
            if (!in_space) {
                hasher.update(" ");
                in_space = true;
            }
        } else {
            hasher.update(&.{c});
            in_space = false;
        }
    }
    hasher.update("\n");
}
