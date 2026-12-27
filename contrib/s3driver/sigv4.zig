//! Pure-Zig AWS Signature Version 4 (`AWS4-HMAC-SHA256`) request signing for Amazon S3
//! and S3-compatible object stores.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Sha256 = std.crypto.hash.sha2.Sha256;
const HmacSha256 = std.crypto.auth.hmac.sha2.HmacSha256;

/// SHA-256 hex digest of an empty payload (`""`).
pub const empty_payload_sha256_hex: [64]u8 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".*;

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

    const es: std.time.epoch.EpochSeconds = .{ .secs = @intCast(unix_seconds) };
    const yd = es.getEpochDay().calculateYearDay();
    const md = yd.calculateMonthDay();
    const ds = es.getDaySeconds();

    var result: AmzDate = .{ .full = @splat(0), .date = @splat(0) };
    _ = std.mem.print(&result.date, "{d:0>4}{d:0>2}{d:0>2}", .{
        yd.year,
        md.month.numeric(),
        md.day_index + 1,
    }) catch unreachable;
    _ = std.mem.print(&result.full, "{s}T{d:0>2}{d:0>2}{d:0>2}Z", .{
        result.date,
        ds.getHoursIntoDay(),
        ds.getMinutesIntoHour(),
        ds.getSecondsIntoMinute(),
    }) catch unreachable;
    return result;
}

/// Computes the 64-character lowercase hex SHA-256 digest of `data`.
pub fn sha256Hex(data: []const u8) [64]u8 {
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(data, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

/// RFC 3986 percent-encoding with uppercase hex digits.
/// Unreserved bytes (`A-Z`, `a-z`, `0-9`, `-`, `_`, `.`, `~`) are preserved. When
/// `encode_slash` is false, `'/'` is preserved as well (used for S3 request paths and
/// single-encoded S3 canonical URIs).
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

/// Formats the HTTP `Host` header value for `scheme`, `host`, and optional `port`, omitting
/// default ports (`80` for `http`, `443` for `https`) and preserving non-default ports as
/// `host:port`.
pub fn formatHostHeader(allocator: Allocator, scheme: []const u8, host: []const u8, port: ?u16) error{OutOfMemory}![]u8 {
    const default_port: u16 = if (std.mem.eql(u8, scheme, "https")) 443 else 80;
    if (port) |p| {
        if (p != default_port) {
            return allocator.print("{s}:{d}", .{ host, p });
        }
    }
    return allocator.dupe(u8, host);
}

/// A header name/value pair supplied for SigV4 canonicalization and signing.
pub const Header = struct {
    name: []const u8,
    value: []const u8,
};

/// Result of canonicalizing an HTTP request for AWS SigV4.
pub const CanonicalRequest = struct {
    text: []u8,
    signed_headers: []u8,
    sha256_hex: [64]u8,

    pub fn deinit(self: CanonicalRequest, allocator: Allocator) void {
        allocator.free(self.text);
        allocator.free(self.signed_headers);
    }
};

const NormalizedHeader = struct {
    name: []u8,
    value: []u8,

    fn lessThan(_: void, a: NormalizedHeader, b: NormalizedHeader) bool {
        return std.mem.lessThan(u8, a.name, b.name);
    }
};

/// Builds an AWS SigV4 canonical request, its semicolon-delimited `SignedHeaders` list, and
/// its lowercase SHA-256 hex digest. Header names are lowercased and sorted lexicographically;
/// duplicate header names are combined with `,`; header values are trimmed with internal runs
/// of spaces/tabs collapsed to a single space.
pub fn buildCanonicalRequest(
    allocator: Allocator,
    method: []const u8,
    canonical_uri: []const u8,
    canonical_query: []const u8,
    headers: []const Header,
    payload_sha256_hex: []const u8,
) error{OutOfMemory}!CanonicalRequest {
    var normalized = try allocator.alloc(NormalizedHeader, headers.len);
    var initialized: usize = 0;
    defer {
        for (normalized[0..initialized]) |h| {
            allocator.free(h.name);
            allocator.free(h.value);
        }
        allocator.free(normalized);
    }

    for (headers, 0..) |h, i| {
        const lower_name = try std.ascii.allocLowerString(allocator, h.name);
        errdefer allocator.free(lower_name);
        const norm_val = try normalizeHeaderValue(allocator, h.value);
        normalized[i] = .{ .name = lower_name, .value = norm_val };
        initialized = i + 1;
    }

    std.mem.sort(NormalizedHeader, normalized, {}, NormalizedHeader.lessThan);

    var req_out: std.Io.Writer.Allocating = .init(allocator);
    defer req_out.deinit();
    var signed_out: std.Io.Writer.Allocating = .init(allocator);
    defer signed_out.deinit();

    const rw = &req_out.writer;
    const sw = &signed_out.writer;

    rw.writeAll(method) catch return error.OutOfMemory;
    rw.writeByte('\n') catch return error.OutOfMemory;
    rw.writeAll(if (canonical_uri.len == 0) "/" else canonical_uri) catch return error.OutOfMemory;
    rw.writeByte('\n') catch return error.OutOfMemory;
    rw.writeAll(canonical_query) catch return error.OutOfMemory;
    rw.writeByte('\n') catch return error.OutOfMemory;

    var i: usize = 0;
    var first_signed = true;
    while (i < normalized.len) {
        const name = normalized[i].name;
        if (!first_signed) sw.writeByte(';') catch return error.OutOfMemory;
        first_signed = false;
        sw.writeAll(name) catch return error.OutOfMemory;

        rw.writeAll(name) catch return error.OutOfMemory;
        rw.writeByte(':') catch return error.OutOfMemory;
        rw.writeAll(normalized[i].value) catch return error.OutOfMemory;
        var j = i + 1;
        while (j < normalized.len and std.mem.eql(u8, normalized[j].name, name)) : (j += 1) {
            rw.writeByte(',') catch return error.OutOfMemory;
            rw.writeAll(normalized[j].value) catch return error.OutOfMemory;
        }
        rw.writeByte('\n') catch return error.OutOfMemory;
        i = j;
    }

    rw.writeByte('\n') catch return error.OutOfMemory;
    rw.writeAll(signed_out.written()) catch return error.OutOfMemory;
    rw.writeByte('\n') catch return error.OutOfMemory;
    rw.writeAll(payload_sha256_hex) catch return error.OutOfMemory;

    const text = try req_out.toOwnedSlice();
    errdefer allocator.free(text);
    const signed_headers = try signed_out.toOwnedSlice();

    return .{
        .text = text,
        .signed_headers = signed_headers,
        .sha256_hex = sha256Hex(text),
    };
}

fn normalizeHeaderValue(allocator: Allocator, raw: []const u8) error{OutOfMemory}![]u8 {
    const trimmed = std.mem.trim(u8, raw, " \t");
    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();
    var in_space = false;
    for (trimmed) |c| {
        if (c == ' ' or c == '\t') {
            if (!in_space) {
                out.writer.writeByte(' ') catch return error.OutOfMemory;
                in_space = true;
            }
        } else {
            out.writer.writeByte(c) catch return error.OutOfMemory;
            in_space = false;
        }
    }
    return out.toOwnedSlice();
}

/// Builds the AWS SigV4 StringToSign for `AWS4-HMAC-SHA256`.
pub fn buildStringToSign(
    allocator: Allocator,
    amz_date: AmzDate,
    region: []const u8,
    service: []const u8,
    canonical_request_sha256_hex: []const u8,
) error{OutOfMemory}![]u8 {
    return allocator.print(
        "AWS4-HMAC-SHA256\n{s}\n{s}/{s}/{s}/aws4_request\n{s}",
        .{ amz_date.full, amz_date.date, region, service, canonical_request_sha256_hex },
    );
}

/// Derives the 32-byte AWS SigV4 signing key (`kDate -> kRegion -> kService -> kSigning`)
/// without heap allocation and zeroes all intermediate key buffers before returning.
pub fn deriveSigningKey(
    secret_access_key: []const u8,
    date: []const u8,
    region: []const u8,
    service: []const u8,
) [HmacSha256.mac_length]u8 {
    var key: [HmacSha256.mac_length]u8 = undefined;
    deriveKDate(&key, secret_access_key, date);
    for ([_][]const u8{ region, service, "aws4_request" }) |step| {
        HmacSha256.create(&key, step, &key);
    }
    return key;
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

/// Inputs for signing a general AWS SigV4 request (used for S3 and golden vector tests).
pub const SignParams = struct {
    method: []const u8,
    canonical_uri: []const u8,
    canonical_query: []const u8 = "",
    host: []const u8,
    region: []const u8,
    service: []const u8 = "s3",
    amz_date: AmzDate,
    payload_sha256_hex: [64]u8,
    access_key_id: []const u8,
    secret_access_key: []const u8,
    session_token: ?[]const u8 = null,
    /// Additional headers to include in the signature besides `host`, `x-amz-content-sha256`,
    /// `x-amz-date`, and optional `x-amz-security-token`.
    extra_headers: []const Header = &.{},
};

/// Result of signing an AWS SigV4 request. Holds no secret material.
pub const SignedRequest = struct {
    authorization: []u8,
    signature_hex: [64]u8,
    x_amz_date: [16]u8,
    x_amz_content_sha256: [64]u8,
    signed_headers: []u8,

    pub fn deinit(self: SignedRequest, allocator: Allocator) void {
        allocator.free(self.authorization);
        allocator.free(self.signed_headers);
    }
};

/// Signs an S3 (or general AWS SigV4) request with `AWS4-HMAC-SHA256`, automatically
/// including `host`, `x-amz-content-sha256`, `x-amz-date`, optional `x-amz-security-token`,
/// and any `extra_headers`. Zeroes the derived signing key before returning.
pub fn signRequest(allocator: Allocator, params: SignParams) error{OutOfMemory}!SignedRequest {
    const has_token = if (params.session_token) |tok| tok.len > 0 else false;
    const base_count: usize = if (has_token) 4 else 3;
    const all_headers = try allocator.alloc(Header, base_count + params.extra_headers.len);
    defer allocator.free(all_headers);

    all_headers[0] = .{ .name = "host", .value = params.host };
    all_headers[1] = .{ .name = "x-amz-content-sha256", .value = &params.payload_sha256_hex };
    all_headers[2] = .{ .name = "x-amz-date", .value = &params.amz_date.full };
    if (has_token) {
        all_headers[3] = .{ .name = "x-amz-security-token", .value = params.session_token.? };
    }
    @memcpy(all_headers[base_count..], params.extra_headers);

    const canonical = try buildCanonicalRequest(
        allocator,
        params.method,
        params.canonical_uri,
        params.canonical_query,
        all_headers,
        &params.payload_sha256_hex,
    );
    defer allocator.free(canonical.text);
    errdefer allocator.free(canonical.signed_headers);

    const string_to_sign = try buildStringToSign(
        allocator,
        params.amz_date,
        params.region,
        params.service,
        &canonical.sha256_hex,
    );
    defer allocator.free(string_to_sign);

    var signing_key = deriveSigningKey(
        params.secret_access_key,
        &params.amz_date.date,
        params.region,
        params.service,
    );
    defer std.crypto.secureZero(u8, &signing_key);

    var sig_raw: [HmacSha256.mac_length]u8 = undefined;
    HmacSha256.create(&sig_raw, string_to_sign, &signing_key);
    const sig_hex = std.fmt.bytesToHex(sig_raw, .lower);

    const authorization = try allocator.print(
        "AWS4-HMAC-SHA256 Credential={s}/{s}/{s}/{s}/aws4_request, SignedHeaders={s}, Signature={s}",
        .{
            params.access_key_id,
            params.amz_date.date,
            params.region,
            params.service,
            canonical.signed_headers,
            sig_hex,
        },
    );

    return .{
        .authorization = authorization,
        .signature_hex = sig_hex,
        .x_amz_date = params.amz_date.full,
        .x_amz_content_sha256 = params.payload_sha256_hex,
        .signed_headers = canonical.signed_headers,
    };
}
