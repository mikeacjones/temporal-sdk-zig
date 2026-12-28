//! Lightweight, thread-safe, in-memory S3-compatible mock HTTP server for local
//! development and `samples-test`.
//!
//! Serves path-style `HEAD`, `PUT`, and `GET` requests at `/{bucket}/{key}` and verifies
//! AWS Signature Version 4 (`AWS4-HMAC-SHA256`) headers (`Host`, `Authorization`,
//! `x-amz-date`, `x-amz-content-sha256`, and optional `x-amz-security-token`) on every
//! request. All state lives in memory and is freed cleanly on `stop()`.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const Sha256 = std.crypto.hash.sha2.Sha256;
const HmacSha256 = std.crypto.auth.hmac.sha2.HmacSha256;

const log = std.log.scoped(.mock_s3);

pub const Options = struct {
    access_key_id: []const u8,
    secret_access_key: []const u8,
    region: []const u8,
    session_token: ?[]const u8 = null,
};

pub const Stats = struct {
    objects: usize,
    head_count: usize,
    put_count: usize,
    get_count: usize,
    sig_verified_count: usize,
    sig_failed_count: usize,
};

pub const StartError = Allocator.Error || Io.net.IpAddress.ListenError || Io.ConcurrentError;

/// In-memory S3-compatible HTTP server. Heap-allocated so its background accept task holds
/// a stable pointer until `stop()` cancels it and releases all resources.
pub const MockS3Server = struct {
    gpa: Allocator,
    io: Io,
    listener: Io.net.Server,
    serving: ?Io.Future(void) = null,
    mutex: Io.Mutex = .init,
    objects: std.StringHashMapUnmanaged([]u8) = .empty,
    expected_access_key: []const u8,
    expected_secret_key: []const u8,
    expected_region: []const u8,
    expected_session_token: ?[]const u8,
    head_count: usize = 0,
    put_count: usize = 0,
    get_count: usize = 0,
    sig_verified_count: usize = 0,
    sig_failed_count: usize = 0,

    pub fn start(
        gpa: Allocator,
        io: Io,
        address: Io.net.IpAddress,
        options: Options,
    ) StartError!*MockS3Server {
        const s = try gpa.create(MockS3Server);
        errdefer gpa.destroy(s);

        const listener = try address.listen(io, .{ .reuse_address = true });
        errdefer {
            var l = listener;
            l.deinit(io);
        }

        s.* = .{
            .gpa = gpa,
            .io = io,
            .listener = listener,
            .expected_access_key = options.access_key_id,
            .expected_secret_key = options.secret_access_key,
            .expected_region = options.region,
            .expected_session_token = options.session_token,
        };
        s.serving = try io.concurrent(serveLoop, .{s});
        return s;
    }

    pub fn stop(s: *MockS3Server) void {
        const gpa = s.gpa;
        const io = s.io;
        if (s.serving) |*fut| fut.cancel(io);
        s.listener.deinit(io);
        var it = s.objects.iterator();
        while (it.next()) |entry| {
            gpa.free(entry.key_ptr.*);
            gpa.free(entry.value_ptr.*);
        }
        s.objects.deinit(gpa);
        gpa.destroy(s);
    }

    pub fn port(s: *const MockS3Server) u16 {
        return s.listener.socket.address.getPort();
    }

    pub fn endpointUrl(s: *const MockS3Server, allocator: Allocator) error{OutOfMemory}![]u8 {
        return allocator.print("http://127.0.0.1:{d}", .{s.port()});
    }

    pub fn stats(s: *MockS3Server) Stats {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return .{
            .objects = s.objects.count(),
            .head_count = s.head_count,
            .put_count = s.put_count,
            .get_count = s.get_count,
            .sig_verified_count = s.sig_verified_count,
            .sig_failed_count = s.sig_failed_count,
        };
    }

    pub fn objectCount(s: *MockS3Server) usize {
        return s.stats().objects;
    }

    pub fn hasObject(
        s: *MockS3Server,
        allocator: Allocator,
        bucket: []const u8,
        object_key: []const u8,
    ) error{OutOfMemory}!bool {
        const map_key = try allocator.print("{s}\x00{s}", .{ bucket, object_key });
        defer allocator.free(map_key);
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.objects.contains(map_key);
    }

    fn putObjectLocked(s: *MockS3Server, bucket: []const u8, object_key: []const u8, data: []const u8) error{OutOfMemory}!void {
        const map_key = try s.gpa.print("{s}\x00{s}", .{ bucket, object_key });
        errdefer s.gpa.free(map_key);
        const dup_data = try s.gpa.dupe(u8, data);
        errdefer s.gpa.free(dup_data);
        const gop = try s.objects.getOrPut(s.gpa, map_key);
        if (gop.found_existing) {
            s.gpa.free(map_key);
            s.gpa.free(gop.value_ptr.*);
        }
        gop.value_ptr.* = dup_data;
    }

    fn serveLoop(s: *MockS3Server) void {
        var group: Io.Group = .init;
        defer group.cancel(s.io);
        while (true) {
            const stream = s.listener.accept(s.io) catch |err| switch (err) {
                error.Canceled => return,
                else => {
                    log.warn("mock S3 accept stopped: {t}", .{err});
                    return;
                },
            };
            group.concurrent(s.io, handleConnection, .{ s, stream }) catch |err| {
                log.warn("mock S3 could not spawn connection handler: {t}", .{err});
                stream.close(s.io);
            };
        }
    }

    fn handleConnection(s: *MockS3Server, stream: Io.net.Stream) void {
        defer stream.close(s.io);
        var read_buf: [16 * 1024]u8 = undefined;
        var write_buf: [16 * 1024]u8 = undefined;
        var reader = stream.reader(s.io, &read_buf);
        var writer = stream.writer(s.io, &write_buf);
        var server = http.Server.init(&reader.interface, &writer.interface);

        while (server.reader.state == .ready) {
            var req = server.receiveHead() catch |err| switch (err) {
                error.HttpConnectionClosing => return,
                else => return,
            };
            const keep_going = s.handleRequest(&req) catch |err| {
                log.warn("mock S3 request failed for {s}: {t}", .{ req.head.target, err });
                return;
            };
            if (!keep_going) return;
        }
    }

    const RequestError = Allocator.Error || Io.Reader.StreamError || http.Server.Request.RespondError || error{WriteFailed};

    fn handleRequest(s: *MockS3Server, req: *http.Server.Request) RequestError!bool {
        var arena_state: std.heap.ArenaAllocator = .init(s.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        const method = req.head.method;
        const target = try arena.dupe(u8, req.head.target);

        var host_hdr: ?[]const u8 = null;
        var auth_hdr: ?[]const u8 = null;
        var date_hdr: ?[]const u8 = null;
        var sha_hdr: ?[]const u8 = null;
        var token_hdr: ?[]const u8 = null;

        var it = req.iterateHeaders();
        while (it.next()) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "host")) {
                host_hdr = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "authorization")) {
                auth_hdr = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-amz-date")) {
                date_hdr = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-amz-content-sha256")) {
                sha_hdr = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-amz-security-token")) {
                token_hdr = try arena.dupe(u8, h.value);
            }
        }

        var body_buf: Io.Writer.Allocating = .init(arena);
        if (method == .PUT) {
            var transfer_buf: [4096]u8 = undefined;
            const body_reader = req.readerExpectNone(&transfer_buf);
            _ = try body_reader.streamRemaining(&body_buf.writer);
        }
        const body = body_buf.written();

        const sig_ok = try verifySigV4(
            arena,
            @tagName(method),
            target,
            host_hdr,
            auth_hdr,
            date_hdr,
            sha_hdr,
            token_hdr,
            body,
            s.expected_access_key,
            s.expected_secret_key,
            s.expected_session_token,
            s.expected_region,
        );

        s.mutex.lockUncancelable(s.io);
        if (sig_ok) {
            s.sig_verified_count += 1;
        } else {
            s.sig_failed_count += 1;
        }
        s.mutex.unlock(s.io);

        if (!sig_ok) {
            try req.respond("Forbidden: invalid or missing AWS SigV4 signature", .{
                .status = .forbidden,
                .keep_alive = false,
            });
            return false;
        }

        const path = if (std.mem.findScalar(u8, target, '?')) |q| target[0..q] else target;
        if (path.len < 2 or path[0] != '/') {
            try req.respond("Bad Request: expected path-style /{bucket}/{key}", .{ .status = .bad_request });
            return true;
        }
        const rest = path[1..];
        const slash = std.mem.findScalar(u8, rest, '/') orelse {
            try req.respond("Bad Request: expected path-style /{bucket}/{key}", .{ .status = .bad_request });
            return true;
        };
        if (slash == 0 or slash + 1 >= rest.len) {
            try req.respond("Bad Request: bucket and key must not be empty", .{ .status = .bad_request });
            return true;
        }

        const bucket = std.Uri.percentDecodeInPlace(try arena.dupe(u8, rest[0..slash]));
        const object_key = std.Uri.percentDecodeInPlace(try arena.dupe(u8, rest[slash + 1 ..]));

        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);

        switch (method) {
            .HEAD => {
                s.head_count += 1;
                const map_key = try arena.print("{s}\x00{s}", .{ bucket, object_key });
                if (s.objects.get(map_key)) |data| {
                    try req.respond(data, .{ .status = .ok, .keep_alive = true });
                } else {
                    try req.respond("", .{ .status = .not_found, .keep_alive = true });
                }
            },
            .PUT => {
                s.put_count += 1;
                try s.putObjectLocked(bucket, object_key, body);
                try req.respond("", .{ .status = .ok, .keep_alive = true });
            },
            .GET => {
                s.get_count += 1;
                const map_key = try arena.print("{s}\x00{s}", .{ bucket, object_key });
                if (s.objects.get(map_key)) |data| {
                    try req.respond(data, .{ .status = .ok, .keep_alive = true });
                } else {
                    try req.respond("", .{ .status = .not_found, .keep_alive = true });
                }
            },
            else => {
                try req.respond("Method Not Allowed", .{ .status = .method_not_allowed, .keep_alive = false });
                return false;
            },
        }
        return true;
    }
};

fn sha256Hex(data: []const u8) [64]u8 {
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(data, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

fn deriveSigningKey(
    secret_access_key: []const u8,
    date: []const u8,
    region: []const u8,
    service: []const u8,
) [HmacSha256.mac_length]u8 {
    var key: [HmacSha256.mac_length]u8 = undefined;
    const prefix = "AWS4";
    if (prefix.len + secret_access_key.len <= Sha256.block_length) {
        var key_buf: [Sha256.block_length]u8 = undefined;
        defer std.crypto.secureZero(u8, &key_buf);
        @memcpy(key_buf[0..prefix.len], prefix);
        @memcpy(key_buf[prefix.len .. prefix.len + secret_access_key.len], secret_access_key);
        HmacSha256.create(&key, date, key_buf[0 .. prefix.len + secret_access_key.len]);
    } else {
        var key_hasher = Sha256.init(.{});
        key_hasher.update(prefix);
        key_hasher.update(secret_access_key);
        var hashed_key: [Sha256.digest_length]u8 = undefined;
        defer std.crypto.secureZero(u8, &hashed_key);
        key_hasher.final(&hashed_key);
        HmacSha256.create(&key, date, &hashed_key);
    }
    for ([_][]const u8{ region, service, "aws4_request" }) |step| {
        HmacSha256.create(&key, step, &key);
    }
    return key;
}

fn verifySigV4(
    arena: Allocator,
    method: []const u8,
    target: []const u8,
    host_hdr: ?[]const u8,
    auth_hdr: ?[]const u8,
    date_hdr: ?[]const u8,
    sha_hdr: ?[]const u8,
    token_hdr: ?[]const u8,
    body: []const u8,
    access_key: []const u8,
    secret_key: []const u8,
    expected_token: ?[]const u8,
    region: []const u8,
) error{OutOfMemory}!bool {
    const host = std.mem.trim(u8, host_hdr orelse return false, " \t");
    const auth = auth_hdr orelse return false;
    const amz_date = std.mem.trim(u8, date_hdr orelse return false, " \t");
    const content_sha = std.mem.trim(u8, sha_hdr orelse return false, " \t");
    if (amz_date.len != 16 or amz_date[8] != 'T' or amz_date[15] != 'Z') return false;

    const actual_sha = sha256Hex(body);
    if (!std.mem.eql(u8, content_sha, &actual_sha)) return false;

    if (expected_token) |exp| {
        const got = token_hdr orelse return false;
        if (!std.mem.eql(u8, std.mem.trim(u8, got, " \t"), exp)) return false;
    } else if (token_hdr != null) {
        return false;
    }

    const canonical_uri = if (std.mem.findScalar(u8, target, '?')) |q| target[0..q] else target;
    const canonical_query = if (std.mem.findScalar(u8, target, '?')) |q| target[q + 1 ..] else "";
    const signed_headers = if (expected_token != null)
        "host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
    else
        "host;x-amz-content-sha256;x-amz-date";

    const canonical_request = if (expected_token) |tok|
        try arena.print(
            "{s}\n{s}\n{s}\nhost:{s}\nx-amz-content-sha256:{s}\nx-amz-date:{s}\nx-amz-security-token:{s}\n\n{s}\n{s}",
            .{ method, canonical_uri, canonical_query, host, content_sha, amz_date, tok, signed_headers, content_sha },
        )
    else
        try arena.print(
            "{s}\n{s}\n{s}\nhost:{s}\nx-amz-content-sha256:{s}\nx-amz-date:{s}\n\n{s}\n{s}",
            .{ method, canonical_uri, canonical_query, host, content_sha, amz_date, signed_headers, content_sha },
        );

    const canonical_sha = sha256Hex(canonical_request);
    const date_stamp = amz_date[0..8];
    const string_to_sign = try arena.print(
        "AWS4-HMAC-SHA256\n{s}\n{s}/{s}/s3/aws4_request\n{s}",
        .{ amz_date, date_stamp, region, canonical_sha },
    );

    var signing_key = deriveSigningKey(secret_key, date_stamp, region, "s3");
    defer std.crypto.secureZero(u8, &signing_key);

    var sig_raw: [HmacSha256.mac_length]u8 = undefined;
    HmacSha256.create(&sig_raw, string_to_sign, &signing_key);
    const expected_sig = std.fmt.bytesToHex(sig_raw, .lower);

    const expected_prefix = try arena.print(
        "AWS4-HMAC-SHA256 Credential={s}/{s}/{s}/s3/aws4_request, SignedHeaders={s}, Signature=",
        .{ access_key, date_stamp, region, signed_headers },
    );
    if (!std.mem.startsWith(u8, auth, expected_prefix)) return false;
    const actual_sig = auth[expected_prefix.len..];
    if (actual_sig.len != expected_sig.len) return false;
    return std.crypto.timing_safe.eql([64]u8, actual_sig[0..64].*, expected_sig);
}
