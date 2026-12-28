const std = @import("std");
const testing = std.testing;
const temporal = @import("temporal");
const s3 = @import("root.zig");
const sigv4 = @import("sigv4.zig");
const key_mod = @import("key.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const Context = temporal.converter.Context;
const Payload = temporal.converter.Payload;
const StorageClaim = temporal.converter.StorageClaim;

const test_access_key = "TESTACCESSKEY0000001";
const test_secret_key = "test-secret-access-key-00000000000000001";
const test_region = "us-east-1";

/// Local loopback S3-compatible mock HTTP server with full SigV4 signature verification.
/// Runs exclusively on `127.0.0.1` with an ephemeral port (zero external network calls).
const MockS3Server = struct {
    io: Io,
    gpa: Allocator,
    listener: Io.net.Server,
    serving: Io.Future(void),
    mutex: Io.Mutex = .init,
    objects: std.StringHashMapUnmanaged([]u8) = .empty,
    expected_access_key: []const u8 = test_access_key,
    expected_secret_key: []const u8 = test_secret_key,
    expected_session_token: ?[]const u8 = null,
    expected_region: []const u8 = test_region,
    base_prefix: []const u8 = "",
    head_count: usize = 0,
    put_count: usize = 0,
    get_count: usize = 0,
    connection_count: usize = 0,
    sig_verified_count: usize = 0,
    sig_failed_count: usize = 0,
    put_content_type_ok: bool = true,
    override_head_status: ?http.Status = null,
    override_put_status: ?http.Status = null,
    override_get_status: ?http.Status = null,
    corrupt_get_body: bool = false,
    /// When true, responds with keep-alive (omitting `Connection: close`) and then silently
    /// closes the socket after each handled request, leaving a stale pooled connection on the client.
    close_after_one: bool = false,
    /// When true, extracts the bucket from the first label of `Host` before `.` and treats the
    /// entire path after `base_prefix` as the object key.
    virtual_hosted_mode: bool = false,
    silent_mode: bool = false,
    never: Io.Event = .unset,
    endpoint_buf: [128]u8 = @splat(0),

    fn start(s: *MockS3Server, gpa: Allocator, io: Io) !void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        s.* = .{
            .io = io,
            .gpa = gpa,
            .listener = try address.listen(io, .{ .reuse_address = true }),
            .serving = undefined,
        };
        errdefer s.listener.deinit(io);
        s.serving = try io.concurrent(serveLoop, .{s});
    }

    fn stop(s: *MockS3Server) void {
        s.serving.cancel(s.io);
        s.listener.deinit(s.io);
        var it = s.objects.iterator();
        while (it.next()) |entry| {
            s.gpa.free(entry.key_ptr.*);
            s.gpa.free(entry.value_ptr.*);
        }
        s.objects.deinit(s.gpa);
    }

    fn endpoint(s: *MockS3Server, suffix: []const u8) []const u8 {
        return std.mem.print(
            &s.endpoint_buf,
            "http://127.0.0.1:{d}{s}",
            .{ s.listener.socket.address.getPort(), suffix },
        ) catch unreachable;
    }

    fn seedObject(s: *MockS3Server, bucket: []const u8, object_key: []const u8, data: []const u8) !void {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        try s.putObjectLocked(bucket, object_key, data);
    }

    fn putObjectLocked(s: *MockS3Server, bucket: []const u8, object_key: []const u8, data: []const u8) !void {
        const map_key = try std.fmt.allocPrint(s.gpa, "{s}\x00{s}", .{ bucket, object_key });
        errdefer s.gpa.free(map_key);
        const dup_data = try s.gpa.dupe(u8, data);
        errdefer s.gpa.free(dup_data);
        const gop = try s.objects.getOrPut(s.gpa, map_key);
        if (gop.found_existing) {
            s.gpa.free(map_key);
            s.gpa.free(gop.value_ptr.*);
            gop.value_ptr.* = dup_data;
        } else {
            gop.value_ptr.* = dup_data;
        }
    }

    fn hasObject(s: *MockS3Server, bucket: []const u8, object_key: []const u8) !bool {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        const map_key = try std.fmt.allocPrint(s.gpa, "{s}\x00{s}", .{ bucket, object_key });
        defer s.gpa.free(map_key);
        return s.objects.contains(map_key);
    }

    fn counts(s: *MockS3Server) struct { head: usize, put: usize, get: usize, connections: usize, verified: usize, failed: usize, objects: usize } {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return .{
            .head = s.head_count,
            .put = s.put_count,
            .get = s.get_count,
            .connections = s.connection_count,
            .verified = s.sig_verified_count,
            .failed = s.sig_failed_count,
            .objects = s.objects.count(),
        };
    }

    fn serveLoop(s: *MockS3Server) void {
        var group: Io.Group = .init;
        defer group.cancel(s.io);
        while (true) {
            const stream = s.listener.accept(s.io) catch |err| switch (err) {
                error.Canceled => return,
                else => return,
            };
            group.concurrent(s.io, handleConnection, .{ s, stream }) catch {
                stream.close(s.io);
            };
        }
    }

    fn handleConnection(s: *MockS3Server, stream: Io.net.Stream) void {
        defer stream.close(s.io);
        {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            s.connection_count += 1;
        }
        var read_buf: [16 * 1024]u8 = undefined;
        var write_buf: [16 * 1024]u8 = undefined;
        var reader = stream.reader(s.io, &read_buf);
        var writer = stream.writer(s.io, &write_buf);
        var server = http.Server.init(&reader.interface, &writer.interface);

        while (true) {
            var req = server.receiveHead() catch return;
            const keep_going = s.handleRequest(&req) catch return;
            if (!keep_going) return;
        }
    }

    fn handleRequest(s: *MockS3Server, req: *http.Server.Request) !bool {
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
        var content_type_hdr: ?[]const u8 = null;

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
            } else if (std.ascii.eqlIgnoreCase(h.name, "content-type")) {
                content_type_hdr = try arena.dupe(u8, h.value);
            }
        }

        // Read request body (if PUT).
        var body_buf: Io.Writer.Allocating = .init(arena);
        if (method == .PUT) {
            var transfer_buf: [4096]u8 = undefined;
            const body_reader = req.readerExpectNone(&transfer_buf);
            _ = try body_reader.streamRemaining(&body_buf.writer);
        }
        const body = body_buf.written();

        // Check silent mode (for timeout test).
        {
            s.mutex.lockUncancelable(s.io);
            const silent = s.silent_mode;
            s.mutex.unlock(s.io);
            if (silent) {
                s.never.wait(s.io) catch return false;
                return false;
            }
        }

        // Snapshot config and check SigV4.
        s.mutex.lockUncancelable(s.io);
        const access_key = s.expected_access_key;
        const secret_key = s.expected_secret_key;
        const expected_token = s.expected_session_token;
        const region = s.expected_region;
        const base_prefix = s.base_prefix;
        const close_after_one = s.close_after_one;
        const virtual_hosted_mode = s.virtual_hosted_mode;
        s.mutex.unlock(s.io);

        const sig_ok = verifySigV4(
            arena,
            @tagName(method),
            target,
            host_hdr,
            auth_hdr,
            date_hdr,
            sha_hdr,
            token_hdr,
            body,
            access_key,
            secret_key,
            expected_token,
            region,
        );

        s.mutex.lockUncancelable(s.io);
        if (sig_ok) {
            s.sig_verified_count += 1;
        } else {
            s.sig_failed_count += 1;
        }
        s.mutex.unlock(s.io);

        if (!sig_ok) {
            try req.respond("", .{ .status = .forbidden, .keep_alive = false });
            return false;
        }

        // Parse virtual-hosted (`{bucket}.{host}` + `{base_prefix}/{encoded_key}`) or
        // path-style (`{base_prefix}/{bucket}/{encoded_key}`).
        const trimmed_target = if (base_prefix.len > 0 and std.mem.startsWith(u8, target, base_prefix))
            target[base_prefix.len..]
        else
            target;
        if (trimmed_target.len < 2 or trimmed_target[0] != '/') {
            try req.respond("", .{ .status = .bad_request });
            return true;
        }
        const rest = trimmed_target[1..];
        const bucket, const object_key = if (virtual_hosted_mode) blk: {
            const host_val = host_hdr orelse {
                try req.respond("", .{ .status = .bad_request });
                return true;
            };
            const dot = std.mem.findScalar(u8, host_val, '.') orelse {
                try req.respond("", .{ .status = .bad_request });
                return true;
            };
            if (dot == 0) {
                try req.respond("", .{ .status = .bad_request });
                return true;
            }
            break :blk .{ host_val[0..dot], try percentDecode(arena, rest) };
        } else blk: {
            const slash = std.mem.findScalar(u8, rest, '/') orelse {
                try req.respond("", .{ .status = .bad_request });
                return true;
            };
            break :blk .{
                try percentDecode(arena, rest[0..slash]),
                try percentDecode(arena, rest[slash + 1 ..]),
            };
        };

        const keep_going = !close_after_one;

        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);

        switch (method) {
            .HEAD => {
                s.head_count += 1;
                if (s.override_head_status) |st| {
                    try req.respond("", .{ .status = st, .keep_alive = true });
                    return keep_going;
                }
                const map_key = try std.fmt.allocPrint(arena, "{s}\x00{s}", .{ bucket, object_key });
                if (s.objects.get(map_key)) |data| {
                    // `std.http.Server.Request.respond` emits `content-length: data.len` and
                    // omits the body automatically for HEAD, matching real S3 responses.
                    try req.respond(data, .{ .status = .ok, .keep_alive = true });
                } else {
                    try req.respond("", .{ .status = .not_found, .keep_alive = true });
                }
            },
            .PUT => {
                s.put_count += 1;
                if (content_type_hdr == null or !std.mem.eql(u8, content_type_hdr.?, "application/octet-stream")) {
                    s.put_content_type_ok = false;
                }
                if (s.override_put_status) |st| {
                    try req.respond("", .{ .status = st, .keep_alive = true });
                    return keep_going;
                }
                try s.putObjectLocked(bucket, object_key, body);
                try req.respond("", .{ .status = .ok, .keep_alive = true });
            },
            .GET => {
                s.get_count += 1;
                if (s.override_get_status) |st| {
                    try req.respond("", .{ .status = st, .keep_alive = true });
                    return keep_going;
                }
                const map_key = try std.fmt.allocPrint(arena, "{s}\x00{s}", .{ bucket, object_key });
                if (s.objects.get(map_key)) |data| {
                    if (s.corrupt_get_body and data.len > 0) {
                        const bad = try arena.dupe(u8, data);
                        bad[0] ^= 0xff;
                        try req.respond(bad, .{ .status = .ok, .keep_alive = true });
                    } else {
                        try req.respond(data, .{ .status = .ok, .keep_alive = true });
                    }
                } else {
                    try req.respond("", .{ .status = .not_found, .keep_alive = true });
                }
            },
            else => {
                try req.respond("", .{ .status = .method_not_allowed, .keep_alive = false });
                return false;
            },
        }
        return keep_going;
    }
};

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
) bool {
    const host = host_hdr orelse return false;
    const auth = auth_hdr orelse return false;
    const amz_date_str = date_hdr orelse return false;
    const content_sha = sha_hdr orelse return false;
    if (amz_date_str.len != 16) return false;

    const actual_sha = sigv4.sha256Hex(body);
    if (!std.mem.eql(u8, content_sha, &actual_sha)) return false;

    if (expected_token) |exp| {
        const got = token_hdr orelse return false;
        if (!std.mem.eql(u8, got, exp)) return false;
    } else if (token_hdr != null) {
        return false;
    }

    var amz_date: sigv4.AmzDate = .{ .full = @splat(0), .date = @splat(0) };
    @memcpy(&amz_date.full, amz_date_str);
    @memcpy(&amz_date.date, amz_date_str[0..8]);

    const expected = sigv4.signRequest(arena, .{
        .method = method,
        .canonical_uri = target,
        .host = host,
        .region = region,
        .service = "s3",
        .amz_date = amz_date,
        .payload_sha256_hex = actual_sha,
        .access_key_id = access_key,
        .secret_access_key = secret_key,
        .session_token = expected_token,
    }) catch return false;

    return std.mem.eql(u8, auth, expected.authorization);
}

fn percentDecode(allocator: Allocator, input: []const u8) error{OutOfMemory}![]u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < input.len) {
        if (input[i] == '%' and i + 2 < input.len) {
            if (std.fmt.parseInt(u8, input[i + 1 .. i + 3], 16)) |byte| {
                try out.append(allocator, byte);
                i += 3;
                continue;
            } else |_| {}
        }
        try out.append(allocator, input[i]);
        i += 1;
    }
    return out.toOwnedSlice(allocator);
}

fn defaultOptions(endpoint: []const u8) s3.Options {
    return .{
        .bucket = .{ .name = "test-bucket" },
        .region = test_region,
        .endpoint = endpoint,
        .credentials = .{ .static = .{
            .access_key_id = test_access_key,
            .secret_access_key = test_secret_key,
        } },
    };
}

test "Driver.init rejects invalid options without network calls" {
    const valid_ep = "http://127.0.0.1:1"; // unreachable port; init must never touch network.
    const valid_creds: s3.CredentialsProvider = .{ .static = .{
        .access_key_id = test_access_key,
        .secret_access_key = test_secret_key,
    } };

    // Empty region
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = "",
        .endpoint = valid_ep,
        .credentials = valid_creds,
    }));
    // Invalid region characters
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = "us-east-1/bad",
        .endpoint = valid_ep,
        .credentials = valid_creds,
    }));
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = "us_east_1",
        .credentials = valid_creds,
    }));

    // Empty driver_name
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .driver_name = "",
        .credentials = valid_creds,
    }));

    // Invalid endpoints: bad URL, non-http(s), uppercase scheme, missing host, IPv6, query,
    // fragment, userinfo, non-digit port, invalid path bytes, and malformed percent-encoding.
    const bad_endpoints = [_][]const u8{
        "not a url",
        "ftp://127.0.0.1:9000",
        "HTTP://127.0.0.1:9000",
        "http://",
        "http://[::1]:9000",
        "http://127.0.0.1:9000?foo=bar",
        "http://127.0.0.1:9000#frag",
        "http://user:pass@127.0.0.1:9000",
        "http://127.0.0.1:+9000",
        "http://127.0.0.1:-0",
        "http://127.0.0.1:9_000",
        "http://127.0.0.1:9000/bad path",
        "http://127.0.0.1:1/%zz",
        "http://127.0.0.1:1/a%2",
        "http://127.0.0.1:1/a%",
        "http://127.0.0.1:1/%2g",
        "http://127.0.0.1:1/%%20",
        "http://127.0.0.1:1/a\"b",
        "http://127.0.0.1:1/a\\b",
        "http://127.0.0.1:1/a<b>c",
        "http://127.0.0.1:1/a{b}",
    };
    for (bad_endpoints) |ep| {
        try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
            .bucket = .{ .name = "b" },
            .region = test_region,
            .endpoint = ep,
            .credentials = valid_creds,
        }));
    }

    // Valid percent-encoded base paths are accepted without network calls.
    for ([_][]const u8{ "http://127.0.0.1:1/a%20b", "http://127.0.0.1:1/v1%2fprefix/" }) |ep| {
        var ok = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(ep));
        ok.deinit();
    }

    // Empty or invalid static bucket
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = valid_creds,
    }));
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "bad/bucket" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = valid_creds,
    }));

    // Empty or CR/LF static credentials
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = .{ .static = .{ .access_key_id = "", .secret_access_key = test_secret_key } },
    }));
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = .{ .static = .{ .access_key_id = test_access_key, .secret_access_key = "" } },
    }));
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = .{ .static = .{ .access_key_id = test_access_key, .secret_access_key = "bad\r\nkey" } },
    }));
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = .{ .static = .{ .access_key_id = test_access_key, .secret_access_key = test_secret_key, .session_token = "bad\ntok" } },
    }));

    // Zero max_payload_size
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = valid_creds,
        .max_payload_size = 0,
    }));

    // Zero and negative timeout
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = valid_creds,
        .timeout = .zero,
    }));
    try testing.expectError(error.InvalidOptions, s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "b" },
        .region = test_region,
        .endpoint = valid_ep,
        .credentials = valid_creds,
        .timeout = .fromNanoseconds(-1),
    }));

    // Valid default AWS endpoint (null endpoint -> virtual-hosted-style, no network call in init)
    var default_aws = try s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "my-bucket" },
        .region = "us-west-2",
        .credentials = valid_creds,
        .timeout = null,
    });
    defer default_aws.deinit();
    const iface = default_aws.driver();
    try testing.expectEqualStrings(s3.default_driver_name, iface.name);
    try testing.expectEqualStrings(s3.driver_type, iface.driver_type);
}

test "Driver round-trips payloads across all context key layouts with SigV4 verification" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    const drv = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
    // Verify Driver may be moved by value while driver() remains valid.
    var moved = drv;
    defer moved.deinit();
    const iface = moved.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p1 = try temporal.converter.toPayload(a, @as([]const u8, "hello-workflow"));
    const p2 = try temporal.converter.toPayload(a, @as([]const u8, "hello-activity"));
    const p3 = try temporal.converter.toPayload(a, @as([]const u8, "hello-namespace"));
    const p4 = try temporal.converter.toPayload(a, @as([]const u8, "hello-empty"));

    const wf_ctx: Context = .{ .namespace = "my ns", .workflow_type = "Order/Wf", .workflow_id = "wf:1" };
    const act_ctx: Context = .{ .namespace = "my ns", .workflow_type = "Order/Wf", .workflow_id = "wf:1", .activity_type = "Charge Card", .activity_id = "act#2" };
    const ns_ctx: Context = .{ .namespace = "ns only" };
    const empty_ctx: Context = .{};

    const c1 = try iface.store(a, testing.io, &wf_ctx, &.{p1});
    const c2 = try iface.store(a, testing.io, &act_ctx, &.{p2});
    const c3 = try iface.store(a, testing.io, &ns_ctx, &.{p3});
    const c4 = try iface.store(a, testing.io, &empty_ctx, &.{p4});

    try testing.expect(std.mem.startsWith(u8, c1[0].get("key").?, "v0/ns/my%20ns/wt/Order%2FWf/wi/wf%3A1/ri/null/d/sha256/"));
    try testing.expect(std.mem.startsWith(u8, c2[0].get("key").?, "v0/ns/my%20ns/at/Charge%20Card/ai/act%232/ri/null/d/sha256/"));
    try testing.expect(std.mem.startsWith(u8, c3[0].get("key").?, "v0/ns/ns%20only/d/sha256/"));
    try testing.expect(std.mem.startsWith(u8, c4[0].get("key").?, "v0/d/sha256/"));

    // Verify S3 stored keys preserved `%20` literally (because Driver encoded `%` as `%25`).
    try testing.expect(try mock.hasObject("test-bucket", c1[0].get("key").?));
    try testing.expect(try mock.hasObject("test-bucket", c2[0].get("key").?));
    try testing.expect(try mock.hasObject("test-bucket", c3[0].get("key").?));
    try testing.expect(try mock.hasObject("test-bucket", c4[0].get("key").?));

    const all_claims = [_]StorageClaim{ c1[0], c2[0], c3[0], c4[0] };
    const got = try iface.retrieve(a, testing.io, &all_claims);
    try testing.expectEqual(@as(usize, 4), got.len);
    try testing.expectEqualStrings("hello-workflow", try temporal.converter.fromPayload([]const u8, a, got[0]));
    try testing.expectEqualStrings("hello-activity", try temporal.converter.fromPayload([]const u8, a, got[1]));
    try testing.expectEqualStrings("hello-namespace", try temporal.converter.fromPayload([]const u8, a, got[2]));
    try testing.expectEqualStrings("hello-empty", try temporal.converter.fromPayload([]const u8, a, got[3]));

    const stats = mock.counts();
    try testing.expectEqual(@as(usize, 0), stats.failed);
    try testing.expectEqual(@as(usize, 12), stats.verified); // 4 HEAD + 4 PUT + 4 GET
    try testing.expect(mock.put_content_type_ok);
}

test "Driver round-trips payloads in virtual-hosted style over loopback with SigV4 verification" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();
    mock.virtual_hosted_mode = true;

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Virtual-hosted style prepends `{bucket}.` to the endpoint host, so bucket "127" +
    // endpoint "http://0.0.1:<port>" resolves to loopback "127.0.0.1:<port>" with zero DNS.
    const vh_endpoint = try a.print("http://0.0.1:{d}", .{mock.listener.socket.address.getPort()});
    var drv = try s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "127" },
        .region = test_region,
        .endpoint = vh_endpoint,
        .force_path_style = false,
        .credentials = .{ .static = .{
            .access_key_id = test_access_key,
            .secret_access_key = test_secret_key,
        } },
    });
    defer drv.deinit();
    const iface = drv.driver();

    const p = try temporal.converter.toPayload(a, @as([]const u8, "virtual-hosted-payload"));
    const ctx: Context = .{ .namespace = "vh ns", .workflow_type = "VhWf", .workflow_id = "wf:1" };

    const claims = try iface.store(a, testing.io, &ctx, &.{p});
    try testing.expectEqual(@as(usize, 1), claims.len);
    try testing.expectEqualStrings("127", claims[0].get("bucket").?);
    try testing.expect(try mock.hasObject("127", claims[0].get("key").?));

    // Replay store must hit skip-if-exists HEAD 200 and avoid a second PUT.
    const replay_claims = try iface.store(a, testing.io, &ctx, &.{p});
    try testing.expectEqualStrings(claims[0].get("key").?, replay_claims[0].get("key").?);

    const got = try iface.retrieve(a, testing.io, claims);
    try testing.expectEqual(@as(usize, 1), got.len);
    try testing.expectEqualStrings("virtual-hosted-payload", try temporal.converter.fromPayload([]const u8, a, got[0]));

    const stats = mock.counts();
    try testing.expectEqual(@as(usize, 0), stats.failed);
    try testing.expectEqual(@as(usize, 2), stats.head);
    try testing.expectEqual(@as(usize, 1), stats.put);
    try testing.expectEqual(@as(usize, 1), stats.get);
    try testing.expectEqual(@as(usize, 4), stats.verified);
    try testing.expect(mock.put_content_type_ok);
}

test "Driver skip-if-exists avoids duplicate PUT on replay and deduplicates in-batch duplicates" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    var drv = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
    defer drv.deinit();
    const iface = drv.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p1 = try temporal.converter.toPayload(a, @as([]const u8, "dup-one"));
    const p2 = try temporal.converter.toPayload(a, @as([]const u8, "dup-two"));
    const ctx: Context = .{ .namespace = "default", .workflow_type = "Wf", .workflow_id = "id-1" };

    // Single batch with duplicates: 4 inputs, 2 unique payloads -> 2 HEAD + 2 PUT.
    const claims1 = try iface.store(a, testing.io, &ctx, &.{ p1, p2, p1, p2 });
    try testing.expectEqual(@as(usize, 4), claims1.len);
    try testing.expectEqualStrings(claims1[0].get("key").?, claims1[2].get("key").?);
    try testing.expectEqualStrings(claims1[1].get("key").?, claims1[3].get("key").?);

    const after_first = mock.counts();
    try testing.expectEqual(@as(usize, 2), after_first.head);
    try testing.expectEqual(@as(usize, 2), after_first.put);

    // Replay / repeated store: HEAD returns 200 -> 0 new PUTs.
    const claims2 = try iface.store(a, testing.io, &ctx, &.{ p1, p2 });
    try testing.expectEqual(@as(usize, 2), claims2.len);
    const after_second = mock.counts();
    try testing.expectEqual(@as(usize, 4), after_second.head);
    try testing.expectEqual(@as(usize, 2), after_second.put);

    // PUT returning 412 Precondition Failed is treated as idempotent success.
    mock.override_put_status = .precondition_failed;
    const p3 = try temporal.converter.toPayload(a, @as([]const u8, "race-412"));
    const claims3 = try iface.store(a, testing.io, &ctx, &.{p3});
    try testing.expectEqual(@as(usize, 1), claims3.len);
    mock.override_put_status = null;

    // Empty batches make zero network calls.
    const empty_claims = try iface.store(a, testing.io, &ctx, &.{});
    try testing.expectEqual(@as(usize, 0), empty_claims.len);
    const empty_payloads = try iface.retrieve(a, testing.io, &.{});
    try testing.expectEqual(@as(usize, 0), empty_payloads.len);
}

test "Driver supports dynamic Bucket.selector and CredentialsProvider.custom with session token" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();
    mock.expected_session_token = "dynamic-session-tok-99";
    mock.base_prefix = "/s3prefix";

    const SelectorState = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn select(ptr: *anyopaque, arena: Allocator, ctx: *const Context, _: Payload) s3.BucketSelectError![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            return arena.print("bucket-{s}", .{ctx.namespace});
        }
    };
    const CredsState = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn get(ptr: *anyopaque, arena: Allocator, _: Io) s3.CredentialsError!s3.Credentials {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            return .{
                .access_key_id = try arena.dupe(u8, test_access_key),
                .secret_access_key = try arena.dupe(u8, test_secret_key),
                .session_token = try arena.dupe(u8, "dynamic-session-tok-99"),
            };
        }
    };

    var sel_state: SelectorState = .{};
    var creds_state: CredsState = .{};
    var drv = try s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .selector = .{ .ptr = &sel_state, .select = SelectorState.select } },
        .region = test_region,
        .endpoint = mock.endpoint("/s3prefix/"),
        .credentials = .{ .custom = .{ .ptr = &creds_state, .get = CredsState.get } },
    });
    defer drv.deinit();
    const iface = drv.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p_alpha = try temporal.converter.toPayload(a, @as([]const u8, "alpha-data"));
    const p_beta = try temporal.converter.toPayload(a, @as([]const u8, "beta-data"));
    const c_alpha = try iface.store(a, testing.io, &.{ .namespace = "alpha" }, &.{p_alpha});
    const c_beta = try iface.store(a, testing.io, &.{ .namespace = "beta" }, &.{p_beta});

    try testing.expectEqualStrings("bucket-alpha", c_alpha[0].get("bucket").?);
    try testing.expectEqualStrings("bucket-beta", c_beta[0].get("bucket").?);
    try testing.expect(try mock.hasObject("bucket-alpha", c_alpha[0].get("key").?));
    try testing.expect(try mock.hasObject("bucket-beta", c_beta[0].get("key").?));
    try testing.expectEqual(@as(usize, 2), sel_state.calls.load(.monotonic));
    try testing.expectEqual(@as(usize, 2), creds_state.calls.load(.monotonic));

    const retrieved = try iface.retrieve(a, testing.io, &.{ c_alpha[0], c_beta[0] });
    try testing.expectEqualStrings("alpha-data", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    try testing.expectEqualStrings("beta-data", try temporal.converter.fromPayload([]const u8, a, retrieved[1]));
    try testing.expectEqual(@as(usize, 0), mock.counts().failed);
}

test "Driver retrieves pre-existing objects under arbitrary cross-SDK keys" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    var drv = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
    defer drv.deinit();
    const iface = drv.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const orig = try temporal.converter.toPayload(a, @as([]const u8, "written-by-go-or-rust-sdk"));
    var encoded: Io.Writer.Allocating = .init(a);
    try orig.encode(&encoded.writer, a);
    const raw_bytes = encoded.written();
    const digest = key_mod.sha256Hex(raw_bytes);

    // Cross-SDK key with real run_id, plus an arbitrary legacy key in a different bucket.
    const cross_sdk_key = try a.print("v0/ns/prod/wt/OrderWorkflow/wi/wf-99/ri/9b2e-run-id/d/sha256/{s}", .{digest});
    const legacy_key = "legacy/custom prefix/item%201.bin";
    try mock.seedObject("cross-sdk-bucket", cross_sdk_key, raw_bytes);
    try mock.seedObject("legacy-bucket", legacy_key, raw_bytes);

    const claim1 = try key_mod.buildClaim(a, "cross-sdk-bucket", cross_sdk_key, &digest);
    const claim2 = try key_mod.buildClaim(a, "legacy-bucket", legacy_key, &digest);
    const got = try iface.retrieve(a, testing.io, &.{ claim1, claim2 });

    try testing.expectEqualStrings("written-by-go-or-rust-sdk", try temporal.converter.fromPayload([]const u8, a, got[0]));
    try testing.expectEqualStrings("written-by-go-or-rust-sdk", try temporal.converter.fromPayload([]const u8, a, got[1]));
}

test "Driver rejects invalid claims, corrupted bodies, non-200 HTTP, and invalid protobuf on retrieve" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    var drv = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
    defer drv.deinit();
    const iface = drv.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Invalid claims fail before any HTTP request.
    const bad_claims = [_]StorageClaim{
        .{ .data = &.{ .{ .key = "key", .value = "k" }, .{ .key = "hash_algorithm", .value = "sha256" }, .{ .key = "hash_value", .value = "aa" } } },
        .{ .data = &.{ .{ .key = "bucket", .value = "b" }, .{ .key = "hash_algorithm", .value = "sha256" }, .{ .key = "hash_value", .value = "aa" } } },
        .{ .data = &.{ .{ .key = "bucket", .value = "b" }, .{ .key = "key", .value = "k" }, .{ .key = "hash_value", .value = "aa" } } },
        .{ .data = &.{ .{ .key = "bucket", .value = "b" }, .{ .key = "key", .value = "k" }, .{ .key = "hash_algorithm", .value = "sha256" } } },
        .{ .data = &.{ .{ .key = "bucket", .value = "b" }, .{ .key = "key", .value = "k" }, .{ .key = "hash_algorithm", .value = "sha512" }, .{ .key = "hash_value", .value = "aa" } } },
    };
    for (bad_claims) |c| {
        try testing.expectError(error.StorageFailed, iface.retrieve(a, testing.io, &.{c}));
    }
    try testing.expectEqual(@as(usize, 0), mock.counts().get);

    // Store one valid payload for subsequent error tests.
    const p = try temporal.converter.toPayload(a, @as([]const u8, "integrity-check"));
    const claims = try iface.store(a, testing.io, &.{}, &.{p});

    // 2. Corrupted object (SHA-256 mismatch) -> error.StorageFailed.
    mock.corrupt_get_body = true;
    try testing.expectError(error.StorageFailed, iface.retrieve(a, testing.io, claims));
    mock.corrupt_get_body = false;

    // 3. Non-200 HTTP responses (403, 404, 500) -> error.StorageFailed.
    for ([_]http.Status{ .forbidden, .not_found, .internal_server_error }) |st| {
        mock.override_get_status = st;
        try testing.expectError(error.StorageFailed, iface.retrieve(a, testing.io, claims));
    }
    mock.override_get_status = null;

    // 4. Invalid protobuf bytes with matching SHA-256 -> error.StorageFailed.
    const malformed_protos = [_][]const u8{
        "\x0a\x20truncated", // wire field 1, length 32, only 9 bytes present
        "\x80", // single-byte unterminated field tag varint
        "\xff\xff", // multi-byte unterminated field tag varint
        "\x80\x80\x80\x80", // 4-byte unterminated field tag varint
        "\x12\x03abc\x80", // valid `data` field followed by unterminated tag varint
        "\x12\x03abc\xff\xff", // valid `data` field followed by 2-byte unterminated tag varint
        "\x0a\x01\x80", // metadata submessage with unterminated tag varint at EOF
        "\x0a\x02\xff\xff\x12\x03abc", // metadata submessage with unterminated tag overflowing into outer message
        "\x80\x80\x80\x80\x10", // 5-byte tag exceeding u32 range
        "\x00", // field number 0
        "\x0e", // invalid wire type 6
        "\x0f", // invalid wire type 7
        "\x20\x80", // unknown varint field with truncated value
        "\x21\x01\x02\x03", // unknown fixed64 field with truncated value
        "\x25\x01\x02", // unknown fixed32 field with truncated value
        "\x23\x20\x01", // unclosed sgroup
        "\x24", // unmatched top-level egroup
        "\x23\x2c", // mismatched egroup field number
        "\x0a\x03\x0a\x01\xff", // metadata entry with invalid UTF-8 key
        "\x12\x83\x80\x80\x80\x80\x80\x80\x80\x80\x02abc", // data field with 64-bit-overflowing length varint (10th byte = 0x02)
        "\x20\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02", // top-level unknown varint with 10th byte > 0x01
        "\x20\xff\xff\xff\xff\xff\xff\xff\xff\xff\x7f", // top-level unknown varint with 10th byte = 0x7f
        "\x0a\x0b\x20\xff\xff\xff\xff\xff\xff\xff\xff\xff\x7f", // overflowing varint nested inside metadata entry
        "\x0a\x0e\x0a\x83\x80\x80\x80\x80\x80\x80\x80\x80\x02abc", // overflowing length varint nested inside metadata entry
        "\x1a\x0b\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x7f", // overflowing size_bytes varint inside external_payloads entry
        "\x1a\x0b\x20\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02", // overflowing unknown varint inside external_payloads entry
        "\x2b\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x02\x2c", // overflowing varint inside unknown group
    };
    for (malformed_protos, 0..) |bad_proto, idx| {
        const bad_key = try a.print("bad-proto-key-{d}", .{idx});
        const bad_proto_hash = key_mod.sha256Hex(bad_proto);
        try mock.seedObject("test-bucket", bad_key, bad_proto);
        const bad_proto_claim = try key_mod.buildClaim(a, "test-bucket", bad_key, &bad_proto_hash);
        try testing.expectError(error.StorageFailed, iface.retrieve(a, testing.io, &.{bad_proto_claim}));
    }

    // 5. Valid empty Payload, valid 10-byte varints (10th byte <= 0x01), and Payload with unknown fields still decode cleanly.
    const empty_proto: []const u8 = "";
    const empty_hash = key_mod.sha256Hex(empty_proto);
    try mock.seedObject("test-bucket", "empty-proto", empty_proto);
    const empty_claim = try key_mod.buildClaim(a, "test-bucket", "empty-proto", &empty_hash);
    const empty_got = try iface.retrieve(a, testing.io, &.{empty_claim});
    try testing.expectEqualStrings("", empty_got[0].data);

    // Valid `data="abc"` + unknown field 4 varint=maxInt(u64) (10th byte 0x01) +
    // external_payloads[0].size_bytes=-1 (10th byte 0x01) + unknown group 5 (field 1 varint=7) + end group 5.
    const fwd_compat_proto = "\x12\x03abc\x20\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\x1a\x0b\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\x2b\x08\x07\x2c";
    const fwd_hash = key_mod.sha256Hex(fwd_compat_proto);
    try mock.seedObject("test-bucket", "fwd-proto", fwd_compat_proto);
    const fwd_claim = try key_mod.buildClaim(a, "test-bucket", "fwd-proto", &fwd_hash);
    const fwd_got = try iface.retrieve(a, testing.io, &.{fwd_claim});
    try testing.expectEqualStrings("abc", fwd_got[0].data);
    try testing.expectEqual(@as(usize, 1), fwd_got[0].external_payloads.items.len);
    try testing.expectEqual(@as(i64, -1), fwd_got[0].external_payloads.items[0].size_bytes);
}

test "Driver copies bucket returned by Bucket.selector reusing an internal scratch buffer" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    // Single-threaded regression test verifying that Driver copies each bucket name before
    // calling `select` for the next payload in a batch. Real selectors shared across worker
    // threads must be thread-safe and allocate dynamic names from `arena`.
    const ReusingSelector = struct {
        buf: [32]u8 = @splat(0),
        counter: usize = 0,

        fn select(ptr: *anyopaque, _: Allocator, _: *const Context, _: Payload) s3.BucketSelectError![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.counter += 1;
            return std.mem.print(&self.buf, "bucket-{d}", .{self.counter}) catch unreachable;
        }
    };

    var sel: ReusingSelector = .{};
    var opts = defaultOptions(mock.endpoint(""));
    opts.bucket = .{ .selector = .{ .ptr = &sel, .select = ReusingSelector.select } };

    var drv = try s3.Driver.init(testing.allocator, testing.io, opts);
    defer drv.deinit();
    const iface = drv.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p1 = try temporal.converter.toPayload(a, @as([]const u8, "first-bucket-payload"));
    const p2 = try temporal.converter.toPayload(a, @as([]const u8, "second-bucket-payload"));
    const claims = try iface.store(a, testing.io, &.{}, &.{ p1, p2 });

    try testing.expectEqualStrings("bucket-1", claims[0].get("bucket").?);
    try testing.expectEqualStrings("bucket-2", claims[1].get("bucket").?);
    try testing.expect(try mock.hasObject("bucket-1", claims[0].get("key").?));
    try testing.expect(try mock.hasObject("bucket-2", claims[1].get("key").?));

    const got = try iface.retrieve(a, testing.io, claims);
    try testing.expectEqualStrings("first-bucket-payload", try temporal.converter.fromPayload([]const u8, a, got[0]));
    try testing.expectEqualStrings("second-bucket-payload", try temporal.converter.fromPayload([]const u8, a, got[1]));
}

test "Driver rejects oversized payloads, empty selector bucket, HEAD/PUT errors, and credentials failure on store" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Payload exceeding max_payload_size fails before any HTTP request.
    {
        var opts = defaultOptions(mock.endpoint(""));
        opts.max_payload_size = 16;
        var drv = try s3.Driver.init(testing.allocator, testing.io, opts);
        defer drv.deinit();
        const big = try temporal.converter.toPayload(a, @as([]const u8, "this payload is definitely larger than 16 bytes"));
        try testing.expectError(error.StorageFailed, drv.driver().store(a, testing.io, &.{}, &.{big}));
        try testing.expectEqual(@as(usize, 0), mock.counts().head);
    }

    // 2. Empty bucket returned by Bucket.selector fails before any HTTP request.
    {
        const EmptySel = struct {
            fn select(_: *anyopaque, _: Allocator, _: *const Context, _: Payload) s3.BucketSelectError![]const u8 {
                return "";
            }
        };
        var dummy: u8 = 0;
        var opts = defaultOptions(mock.endpoint(""));
        opts.bucket = .{ .selector = .{ .ptr = &dummy, .select = EmptySel.select } };
        var drv = try s3.Driver.init(testing.allocator, testing.io, opts);
        defer drv.deinit();
        const p = try temporal.converter.toPayload(a, @as([]const u8, "x"));
        try testing.expectError(error.StorageFailed, drv.driver().store(a, testing.io, &.{}, &.{p}));
        try testing.expectEqual(@as(usize, 0), mock.counts().head);
    }

    // 3. Bucket.selector returning error.InvalidBucket fails before any HTTP request.
    {
        const ErrSel = struct {
            fn select(_: *anyopaque, _: Allocator, _: *const Context, _: Payload) s3.BucketSelectError![]const u8 {
                return error.InvalidBucket;
            }
        };
        var dummy: u8 = 0;
        var opts = defaultOptions(mock.endpoint(""));
        opts.bucket = .{ .selector = .{ .ptr = &dummy, .select = ErrSel.select } };
        var drv = try s3.Driver.init(testing.allocator, testing.io, opts);
        defer drv.deinit();
        const p = try temporal.converter.toPayload(a, @as([]const u8, "x"));
        try testing.expectError(error.StorageFailed, drv.driver().store(a, testing.io, &.{}, &.{p}));
        try testing.expectEqual(@as(usize, 0), mock.counts().head);
    }

    // 4. HEAD 403 / 500 fails without issuing PUT.
    {
        var drv = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
        defer drv.deinit();
        const p = try temporal.converter.toPayload(a, @as([]const u8, "head-fail"));
        for ([_]http.Status{ .forbidden, .internal_server_error }) |st| {
            mock.override_head_status = st;
            try testing.expectError(error.StorageFailed, drv.driver().store(a, testing.io, &.{}, &.{p}));
        }
        mock.override_head_status = null;
        try testing.expectEqual(@as(usize, 0), mock.counts().put);
    }

    // 5. PUT 403 / 500 fails with StorageFailed.
    {
        var drv = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
        defer drv.deinit();
        const p = try temporal.converter.toPayload(a, @as([]const u8, "put-fail"));
        for ([_]http.Status{ .forbidden, .internal_server_error }) |st| {
            mock.override_put_status = st;
            try testing.expectError(error.StorageFailed, drv.driver().store(a, testing.io, &.{}, &.{p}));
        }
        mock.override_put_status = null;
    }

    // 6. Credentials provider failure returns StorageFailed without HTTP calls.
    {
        const FailCreds = struct {
            fn get(_: *anyopaque, _: Allocator, _: Io) s3.CredentialsError!s3.Credentials {
                return error.CredentialsFailed;
            }
        };
        var dummy: u8 = 0;
        var opts = defaultOptions(mock.endpoint(""));
        opts.credentials = .{ .custom = .{ .ptr = &dummy, .get = FailCreds.get } };
        var drv = try s3.Driver.init(testing.allocator, testing.io, opts);
        defer drv.deinit();
        const before_heads = mock.counts().head;
        const p = try temporal.converter.toPayload(a, @as([]const u8, "creds-fail"));
        try testing.expectError(error.StorageFailed, drv.driver().store(a, testing.io, &.{}, &.{p}));
        try testing.expectEqual(before_heads, mock.counts().head);
    }
}

test "Driver retries once after stale pooled connection and honors timeout" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();
    mock.close_after_one = true;

    var opts = defaultOptions(mock.endpoint(""));
    opts.timeout = .fromMilliseconds(200);
    var drv = try s3.Driver.init(testing.allocator, testing.io, opts);
    defer drv.deinit();
    const iface = drv.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Each response omits `Connection: close` so the client pools the connection, then the server
    // silently closes the socket; PUT and GET must each hit the stale pooled connection and retry
    // on a fresh connection (3 connections total for HEAD, PUT, GET).
    const p = try temporal.converter.toPayload(a, @as([]const u8, "retry-me"));
    const claims = try iface.store(a, testing.io, &.{}, &.{p});
    const got = try iface.retrieve(a, testing.io, claims);
    try testing.expectEqualStrings("retry-me", try temporal.converter.fromPayload([]const u8, a, got[0]));

    const stats = mock.counts();
    try testing.expectEqual(@as(usize, 1), stats.head);
    try testing.expectEqual(@as(usize, 1), stats.put);
    try testing.expectEqual(@as(usize, 1), stats.get);
    try testing.expectEqual(@as(usize, 3), stats.connections);

    // Silent server triggers bounded timeout -> error.StorageFailed.
    mock.mutex.lockUncancelable(testing.io);
    mock.silent_mode = true;
    mock.mutex.unlock(testing.io);
    try testing.expectError(error.StorageFailed, iface.retrieve(a, testing.io, claims));
}

test "Driver is thread-safe for concurrent store and retrieve calls" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    var drv = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
    defer drv.deinit();
    const iface = drv.driver();

    const Worker = struct {
        fn run(driver: temporal.converter.StorageDriver, id: usize) anyerror!void {
            var arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const msg = try a.print("concurrent-payload-{d}", .{id});
            const p = try temporal.converter.toPayload(a, msg);
            const ctx: Context = .{ .namespace = "conc", .workflow_id = try a.print("wf-{d}", .{id}) };
            const claims = try driver.store(a, testing.io, &ctx, &.{p});
            const got = try driver.retrieve(a, testing.io, claims);
            try testing.expectEqualStrings(msg, try temporal.converter.fromPayload([]const u8, a, got[0]));
        }
    };

    var futures: [4]Io.Future(anyerror!void) = undefined;
    for (0..4) |i| {
        futures[i] = try testing.io.concurrent(Worker.run, .{ iface, i });
    }
    for (&futures) |*f| {
        try f.await(testing.io);
    }
    try testing.expectEqual(@as(usize, 0), mock.counts().failed);
}

test "Driver supports concurrent store and retrieve with thread-safe custom callbacks" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();
    mock.expected_session_token = "concurrent-session-tok";

    const ConcurrentSelector = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn select(ptr: *anyopaque, arena: Allocator, ctx: *const Context, _: Payload) s3.BucketSelectError![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.calls.fetchAdd(1, .monotonic);
            return arena.print("conc-bucket-{s}", .{ctx.namespace});
        }
    };
    const ConcurrentCreds = struct {
        mutex: Io.Mutex = .init,
        calls: usize = 0,
        fn get(ptr: *anyopaque, arena: Allocator, io: Io) s3.CredentialsError!s3.Credentials {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            self.calls += 1;
            return .{
                .access_key_id = try arena.dupe(u8, test_access_key),
                .secret_access_key = try arena.dupe(u8, test_secret_key),
                .session_token = try arena.dupe(u8, "concurrent-session-tok"),
            };
        }
    };

    var sel_state: ConcurrentSelector = .{};
    var creds_state: ConcurrentCreds = .{};
    var drv = try s3.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .selector = .{ .ptr = &sel_state, .select = ConcurrentSelector.select } },
        .region = test_region,
        .endpoint = mock.endpoint(""),
        .credentials = .{ .custom = .{ .ptr = &creds_state, .get = ConcurrentCreds.get } },
    });
    defer drv.deinit();
    const iface = drv.driver();

    const Worker = struct {
        fn run(driver: temporal.converter.StorageDriver, id: usize) anyerror!void {
            var arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const msg1 = try a.print("conc-cb-{d}-a", .{id});
            const msg2 = try a.print("conc-cb-{d}-b", .{id});
            const p1 = try temporal.converter.toPayload(a, msg1);
            const p2 = try temporal.converter.toPayload(a, msg2);
            const ctx: Context = .{ .namespace = try a.print("ns{d}", .{id}) };
            const claims = try driver.store(a, testing.io, &ctx, &.{ p1, p2 });
            const got = try driver.retrieve(a, testing.io, claims);
            try testing.expectEqualStrings(msg1, try temporal.converter.fromPayload([]const u8, a, got[0]));
            try testing.expectEqualStrings(msg2, try temporal.converter.fromPayload([]const u8, a, got[1]));
        }
    };

    var futures: [4]Io.Future(anyerror!void) = undefined;
    for (0..4) |i| {
        futures[i] = try testing.io.concurrent(Worker.run, .{ iface, i });
    }
    for (&futures) |*f| {
        try f.await(testing.io);
    }
    try testing.expectEqual(@as(usize, 8), sel_state.calls.load(.monotonic));
    try testing.expectEqual(@as(usize, 8), creds_state.calls);
    try testing.expectEqual(@as(usize, 0), mock.counts().failed);
}

const E2EFixtures = struct {
    const threshold: usize = 256;

    fn transform(ctx: *temporal.activity.Context, text: []const u8) ![]const u8 {
        const upper = try std.ascii.allocUpperString(ctx.allocator(), text);
        return ctx.allocator().print("act:{s}", .{upper});
    }
    const Transform = temporal.activity.Def("S3Transform", transform);

    fn echo(ctx: *temporal.workflow.Context, text: []const u8) ![]const u8 {
        const act_res = try ctx.executeActivity(Transform, .{
            .start_to_close_timeout = .fromSeconds(30),
        }, .{text}).get();
        return ctx.allocator().print("wf:{s}|{d}", .{ act_res, text.len });
    }
    const Echo = temporal.workflow.Def("S3Echo", echo);
};

test "end-to-end WorkflowEnvironment offloads large payloads through temporal_s3driver" {
    var mock: MockS3Server = undefined;
    try mock.start(testing.allocator, testing.io);
    defer mock.stop();

    var s3_driver = try s3.Driver.init(testing.allocator, testing.io, defaultOptions(mock.endpoint("")));
    defer s3_driver.deinit();

    const drivers = [_]temporal.converter.StorageDriver{s3_driver.driver()};
    const storage: temporal.converter.ExternalStorage = .{
        .drivers = &drivers,
        .payload_size_threshold = E2EFixtures.threshold,
    };

    const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .external_storage = storage,
    });
    defer env.deinit();
    try env.registerWorkflow(E2EFixtures.Echo);
    try env.registerActivity(E2EFixtures.Transform);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const big_input = try a.alloc(u8, 2 * E2EFixtures.threshold);
    @memset(big_input, 'z');

    var run = try env.startWorkflow(E2EFixtures.Echo, .{ .task_queue = "" }, .{big_input});
    defer run.deinit();

    const result = try env.getResult(E2EFixtures.Echo, &run, a, null);
    const expected_upper = try std.ascii.allocUpperString(a, big_input);
    const expected = try a.print("wf:act:{s}|{d}", .{ expected_upper, big_input.len });
    try testing.expectEqualStrings(expected, result);

    // Fetch raw history with a client that has no external storage configured and verify raw
    // payload bytes never appear in history and storage references name aws.s3driver.
    var plain = try temporal.client.Client.connect(testing.allocator, testing.io, env.server.dev.clientOptions());
    defer plain.close();
    const history = try plain.fetchHistory(a, run.id, run.run_id);

    var history_bytes: Io.Writer.Allocating = .init(a);
    try history.encode(&history_bytes.writer, a);
    try testing.expect(std.mem.find(u8, history_bytes.written(), "zzzzzzzzzzzzzzzz") == null);
    try testing.expect(std.mem.find(u8, history_bytes.written(), "ZZZZZZZZZZZZZZZZ") == null);
    try testing.expect(std.mem.find(u8, history_bytes.written(), s3.default_driver_name) != null);

    // Verify S3 mock stored objects (with both workflow and activity target-scoped keys)
    // and verified every SigV4 signature.
    const stats = mock.counts();
    try testing.expectEqual(@as(usize, 0), stats.failed);
    try testing.expect(stats.objects >= 3);
    try testing.expect(stats.put >= 3);
    try testing.expect(stats.get >= 3);
    try testing.expect(mock.put_content_type_ok);

    var saw_wf_key = false;
    var saw_act_key = false;
    mock.mutex.lockUncancelable(testing.io);
    var it = mock.objects.keyIterator();
    while (it.next()) |k| {
        if (std.mem.find(u8, k.*, "/wt/S3Echo/") != null) saw_wf_key = true;
        if (std.mem.find(u8, k.*, "/at/S3Transform/") != null) saw_act_key = true;
    }
    mock.mutex.unlock(testing.io);
    try testing.expect(saw_wf_key);
    try testing.expect(saw_act_key);
}
