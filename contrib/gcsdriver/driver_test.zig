//! Unit tests and Temporal `WorkflowEnvironment` end-to-end integration test for `Driver`
//! against a local loopback HTTP GCS JSON API v1 mock server (zero external network calls).

const std = @import("std");
const temporal = @import("temporal");
const gcs = @import("root.zig");
const key = @import("key.zig");
const token_test = @import("token_test.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const testing = std.testing;
const Payload = temporal.converter.Payload;
const Context = temporal.converter.Context;
const StorageClaim = temporal.converter.StorageClaim;
const ExternalStorage = temporal.converter.ExternalStorage;

const MockGcsServer = struct {
    io: Io,
    listener: Io.net.Server,
    serving: Io.Future(void) = undefined,
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator,
    objects: std.StringHashMapUnmanaged([]const u8) = .empty,
    upload_count: usize = 0,
    download_count: usize = 0,
    precondition_failed_count: usize = 0,
    last_upload_target: ?[]const u8 = null,
    last_download_target: ?[]const u8 = null,
    last_upload_content_type: ?[]const u8 = null,
    last_authorization: ?[]const u8 = null,
    upload_authorizations: std.ArrayList([]const u8) = .empty,
    download_authorizations: std.ArrayList([]const u8) = .empty,
    saw_unencoded_slash_in_download_key: bool = false,
    force_upload_status: ?http.Status = null,
    force_download_status: ?http.Status = null,
    corrupt_download: bool = false,
    drop_next_connections: usize = 0,
    silent: bool = false,
    release_silent: Io.Event = .unset,
    url_buf: [64]u8 = undefined,

    const StartError = Io.net.IpAddress.ListenError || Io.ConcurrentError;

    fn start(s: *MockGcsServer) StartError!void {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        s.* = .{
            .io = testing.io,
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .arena = .init(testing.allocator),
        };
        errdefer {
            s.listener.deinit(s.io);
            s.arena.deinit();
        }
        s.serving = try s.io.concurrent(serve, .{s});
    }

    fn stop(s: *MockGcsServer) void {
        s.release_silent.set(s.io);
        s.serving.cancel(s.io);
        s.listener.deinit(s.io);
        s.arena.deinit();
    }

    fn endpoint(s: *MockGcsServer) []const u8 {
        return std.mem.print(&s.url_buf, "http://127.0.0.1:{d}", .{
            s.listener.socket.address.getPort(),
        }) catch unreachable;
    }

    fn seedObject(s: *MockGcsServer, bucket: []const u8, object_key: []const u8, bytes: []const u8) error{OutOfMemory}!void {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        const a = s.arena.allocator();
        const map_key = try a.print("{s}\x00{s}", .{ bucket, object_key });
        const owned = try a.dupe(u8, bytes);
        try s.objects.put(a, map_key, owned);
    }

    fn stats(s: *MockGcsServer) struct {
        uploads: usize,
        downloads: usize,
        precondition_failed: usize,
        last_upload_target: ?[]const u8,
        last_download_target: ?[]const u8,
        last_upload_content_type: ?[]const u8,
        last_authorization: ?[]const u8,
        saw_unencoded_slash: bool,
        object_count: usize,
    } {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return .{
            .uploads = s.upload_count,
            .downloads = s.download_count,
            .precondition_failed = s.precondition_failed_count,
            .last_upload_target = s.last_upload_target,
            .last_download_target = s.last_download_target,
            .last_upload_content_type = s.last_upload_content_type,
            .last_authorization = s.last_authorization,
            .saw_unencoded_slash = s.saw_unencoded_slash_in_download_key,
            .object_count = s.objects.count(),
        };
    }

    fn serve(s: *MockGcsServer) void {
        var group: Io.Group = .init;
        defer group.cancel(s.io);
        while (true) {
            const stream = s.listener.accept(s.io) catch return;
            group.concurrent(s.io, serveConn, .{ s, stream }) catch {
                stream.close(s.io);
                return;
            };
        }
    }

    fn serveConn(s: *MockGcsServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(s.io);

        {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            if (s.drop_next_connections > 0) {
                s.drop_next_connections -= 1;
                return;
            }
        }

        var recv_buf: [8192]u8 = undefined;
        var send_buf: [8192]u8 = undefined;
        var conn_reader = stream.reader(s.io, &recv_buf);
        var conn_writer = stream.writer(s.io, &send_buf);
        var server = http.Server.init(&conn_reader.interface, &conn_writer.interface);

        while (true) {
            var request = server.receiveHead() catch return;

            const is_silent = blk: {
                s.mutex.lockUncancelable(s.io);
                defer s.mutex.unlock(s.io);
                break :blk s.silent;
            };
            if (is_silent) {
                try s.release_silent.wait(s.io);
                return;
            }

            var auth_header: ?[]const u8 = null;
            var content_type: ?[]const u8 = null;
            var it = request.iterateHeaders();
            while (it.next()) |h| {
                if (std.ascii.eqlIgnoreCase(h.name, "authorization")) {
                    auth_header = h.value;
                } else if (std.ascii.eqlIgnoreCase(h.name, "content-type")) {
                    content_type = h.value;
                }
            }

            switch (request.head.method) {
                .POST => {
                    if (!s.handleUpload(&request, auth_header, content_type)) return;
                },
                .GET => {
                    if (!s.handleDownload(&request, auth_header)) return;
                },
                else => {
                    request.respond("method not allowed", .{ .status = .method_not_allowed }) catch return;
                    return;
                },
            }
        }
    }

    fn handleUpload(
        s: *MockGcsServer,
        request: *http.Server.Request,
        auth_header_raw: ?[]const u8,
        content_type_raw: ?[]const u8,
    ) bool {
        var req_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer req_arena.deinit();
        const ra = req_arena.allocator();

        // Copy head slices before reading the body, as `readerExpectNone` invalidates `request.head`.
        const target = ra.dupe(u8, request.head.target) catch return false;
        const auth_header = if (auth_header_raw) |ah| ra.dupe(u8, ah) catch return false else null;
        const content_type = if (content_type_raw) |ct| ra.dupe(u8, ct) catch return false else null;

        var body_buf: [4096]u8 = undefined;
        const body_reader = request.readerExpectNone(&body_buf);
        const body = body_reader.allocRemaining(ra, .limited(64 * 1024 * 1024)) catch return false;

        const qmark = std.mem.findScalar(u8, target, '?') orelse {
            request.respond("missing query", .{ .status = .bad_request }) catch return false;
            return true;
        };
        const path = target[0..qmark];
        const query = target[qmark + 1 ..];

        const prefix = "/upload/storage/v1/b/";
        if (!std.mem.startsWith(u8, path, prefix) or !std.mem.endsWith(u8, path, "/o")) {
            request.respond("bad upload path", .{ .status = .bad_request }) catch return false;
            return true;
        }
        const encoded_bucket = path[prefix.len .. path.len - "/o".len];
        const bucket = percentDecodeAlloc(ra, encoded_bucket) catch return false;

        var upload_type_ok = false;
        var if_gen_zero = false;
        var encoded_name: ?[]const u8 = null;
        var qit = std.mem.splitScalar(u8, query, '&');
        while (qit.next()) |param| {
            const eq = std.mem.findScalar(u8, param, '=') orelse continue;
            const k = param[0..eq];
            const v = param[eq + 1 ..];
            if (std.mem.eql(u8, k, "uploadType") and std.mem.eql(u8, v, "media")) {
                upload_type_ok = true;
            } else if (std.mem.eql(u8, k, "ifGenerationMatch") and std.mem.eql(u8, v, "0")) {
                if_gen_zero = true;
            } else if (std.mem.eql(u8, k, "name")) {
                encoded_name = v;
            }
        }
        if (!upload_type_ok or encoded_name == null) {
            request.respond("missing uploadType or name", .{ .status = .bad_request }) catch return false;
            return true;
        }
        const object_key = percentDecodeAlloc(ra, encoded_name.?) catch return false;

        s.mutex.lockUncancelable(s.io);
        const a = s.arena.allocator();
        s.upload_count += 1;
        s.last_upload_target = a.dupe(u8, target) catch null;
        s.last_upload_content_type = if (content_type) |ct| a.dupe(u8, ct) catch null else null;
        s.last_authorization = if (auth_header) |ah| a.dupe(u8, ah) catch null else null;
        if (s.last_authorization) |ah| s.upload_authorizations.append(a, ah) catch {};
        const forced = s.force_upload_status;

        if (forced) |status| {
            s.mutex.unlock(s.io);
            request.respond("forced upload error", .{ .status = status }) catch return false;
            return true;
        }

        if (object_key.len == 0 or object_key.len > key.max_object_name_bytes) {
            s.mutex.unlock(s.io);
            request.respond("object name exceeds 1024-byte GCS limit", .{ .status = .bad_request }) catch return false;
            return true;
        }

        const map_key = a.print("{s}\x00{s}", .{ bucket, object_key }) catch {
            s.mutex.unlock(s.io);
            return false;
        };
        if (if_gen_zero and s.objects.contains(map_key)) {
            s.precondition_failed_count += 1;
            s.mutex.unlock(s.io);
            request.respond("{\"error\":{\"code\":412,\"message\":\"Precondition Failed\"}}", .{
                .status = .precondition_failed,
                .extra_headers = &.{.{ .name = "Content-Type", .value = "application/json" }},
            }) catch return false;
            return true;
        }
        const owned = a.dupe(u8, body) catch {
            s.mutex.unlock(s.io);
            return false;
        };
        s.objects.put(a, map_key, owned) catch {
            s.mutex.unlock(s.io);
            return false;
        };
        s.mutex.unlock(s.io);

        request.respond("{\"kind\":\"storage#object\"}", .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "Content-Type", .value = "application/json" }},
        }) catch return false;
        return true;
    }

    fn handleDownload(s: *MockGcsServer, request: *http.Server.Request, auth_header: ?[]const u8) bool {
        var req_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer req_arena.deinit();
        const ra = req_arena.allocator();

        const target = request.head.target;
        const qmark = std.mem.findScalar(u8, target, '?') orelse {
            request.respond("missing query", .{ .status = .bad_request }) catch return false;
            return true;
        };
        const path = target[0..qmark];
        const query = target[qmark + 1 ..];

        const prefix = "/storage/v1/b/";
        if (!std.mem.startsWith(u8, path, prefix)) {
            request.respond("bad download path", .{ .status = .bad_request }) catch return false;
            return true;
        }
        const after_b = path[prefix.len..];
        const o_sep = std.mem.find(u8, after_b, "/o/") orelse {
            request.respond("missing /o/", .{ .status = .bad_request }) catch return false;
            return true;
        };
        const encoded_bucket = after_b[0..o_sep];
        const encoded_key = after_b[o_sep + "/o/".len ..];

        const has_unencoded_slash = std.mem.findScalar(u8, encoded_key, '/') != null;
        if (!std.mem.eql(u8, query, "alt=media")) {
            request.respond("missing alt=media", .{ .status = .bad_request }) catch return false;
            return true;
        }

        const bucket = percentDecodeAlloc(ra, encoded_bucket) catch return false;
        const object_key = percentDecodeAlloc(ra, encoded_key) catch return false;

        s.mutex.lockUncancelable(s.io);
        const a = s.arena.allocator();
        s.download_count += 1;
        s.last_download_target = a.dupe(u8, target) catch null;
        s.last_authorization = if (auth_header) |ah| a.dupe(u8, ah) catch null else null;
        if (s.last_authorization) |ah| s.download_authorizations.append(a, ah) catch {};
        if (has_unencoded_slash) s.saw_unencoded_slash_in_download_key = true;
        const forced = s.force_download_status;
        const corrupt = s.corrupt_download;

        if (forced) |status| {
            s.mutex.unlock(s.io);
            request.respond("forced download error", .{ .status = status }) catch return false;
            return true;
        }

        if (has_unencoded_slash) {
            s.mutex.unlock(s.io);
            request.respond("object key path segment must encode / as %2F", .{ .status = .bad_request }) catch return false;
            return true;
        }

        if (object_key.len == 0 or object_key.len > key.max_object_name_bytes) {
            s.mutex.unlock(s.io);
            request.respond("object name exceeds 1024-byte GCS limit", .{ .status = .bad_request }) catch return false;
            return true;
        }

        const map_key = ra.print("{s}\x00{s}", .{ bucket, object_key }) catch {
            s.mutex.unlock(s.io);
            return false;
        };
        const stored = s.objects.get(map_key);
        s.mutex.unlock(s.io);

        const data = stored orelse {
            request.respond("not found", .{ .status = .not_found }) catch return false;
            return true;
        };

        if (corrupt and data.len > 0) {
            const mutated = ra.dupe(u8, data) catch return false;
            mutated[0] ^= 0xff;
            request.respond(mutated, .{
                .status = .ok,
                .extra_headers = &.{.{ .name = "Content-Type", .value = "application/octet-stream" }},
            }) catch return false;
            return true;
        }

        request.respond(data, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "Content-Type", .value = "application/octet-stream" }},
        }) catch return false;
        return true;
    }
};

fn percentDecodeAlloc(arena: Allocator, input: []const u8) error{ OutOfMemory, InvalidEncoding }![]u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < input.len) {
        if (input[i] == '%') {
            if (i + 2 >= input.len) return error.InvalidEncoding;
            const byte = std.fmt.parseInt(u8, input[i + 1 .. i + 3], 16) catch return error.InvalidEncoding;
            try out.append(arena, byte);
            i += 3;
        } else {
            try out.append(arena, input[i]);
            i += 1;
        }
    }
    return out.items;
}

fn makePayload(arena: Allocator, text: []const u8) error{OutOfMemory}!Payload {
    return temporal.converter.toPayload(arena, text);
}

test "Driver.init rejects invalid options with error.InvalidOptions and makes zero network calls" {
    const valid_opts: gcs.Options = .{
        .bucket = .{ .name = "test-bucket" },
        .endpoint = "http://127.0.0.1:1",
        .token_provider = .none,
    };

    // Invalid endpoints
    const long_user: [300]u8 = @splat('u');
    const long_pass: [300]u8 = @splat('p');
    const long_userinfo_endpoint = "http://" ++ long_user ++ ":" ++ long_pass ++ "@127.0.0.1:8080";
    const bad_endpoints = [_][]const u8{
        "",
        "ftp://storage.googleapis.com",
        "HTTPS://storage.googleapis.com",
        "http:///no-host",
        "http://127.0.0.1:8080?query=1",
        "http://127.0.0.1:8080#frag",
        "http://127.0.0.1:8080/bad path",
        "http://[::1]:8080",
        "http://user@127.0.0.1:8080",
        "http://user:pass@127.0.0.1:8080",
        "http://:pass@127.0.0.1:8080",
        long_userinfo_endpoint,
    };
    for (bad_endpoints) |ep| {
        var opts = valid_opts;
        opts.endpoint = ep;
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
    }

    // Empty or invalid UTF-8 driver_name
    {
        var opts = valid_opts;
        opts.driver_name = "";
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
        opts.driver_name = "\xff\xfe";
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
    }

    // Empty static bucket or invalid characters
    const bad_buckets = [_][]const u8{ "", "BadUpper", "bad/bucket", "bad\r\nbucket", "bad bucket", "a..b", "-bad" };
    for (bad_buckets) |b| {
        var opts = valid_opts;
        opts.bucket = .{ .name = b };
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
    }

    // Empty static token or CR/LF in static token
    for ([_][]const u8{ "", "tok\r\nfoo", "tok\nfoo", "tok\rfoo", "tok foo" }) |tok| {
        var opts = valid_opts;
        opts.token_provider = .{ .static = tok };
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
    }

    // Invalid metadata_server URL or non-positive metadata_server timeout
    {
        var opts = valid_opts;
        opts.token_provider = .{ .metadata_server = .{ .url = "not-a-url" } };
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
        opts.token_provider = .{ .metadata_server = .{ .url = "http://user:pass@127.0.0.1:1/token" } };
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
        opts.token_provider = .{ .metadata_server = .{ .url = "http://127.0.0.1:1/token", .timeout = .fromNanoseconds(0) } };
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
    }

    // Zero max_payload_size
    {
        var opts = valid_opts;
        opts.max_payload_size = 0;
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
    }

    // Non-positive timeout
    {
        var opts = valid_opts;
        opts.timeout = .fromNanoseconds(0);
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
        opts.timeout = .fromSeconds(-5);
        try testing.expectError(error.InvalidOptions, gcs.Driver.init(testing.allocator, testing.io, opts));
    }
}

test "Driver stores and retrieves payloads with cross-SDK keys, GCS JSON API URLs, and %2F path encoding" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    const d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "my-gcs-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .{ .static = "secret-bearer-token" },
    });
    // Verify Driver may be moved by value before calling driver()/deinit().
    var moved = d;
    defer moved.deinit();

    const sd = moved.driver();
    try testing.expectEqualStrings(gcs.default_driver_name, sd.name);
    try testing.expectEqualStrings(gcs.driver_type, sd.driver_type);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Empty batches make zero HTTP requests.
    try testing.expectEqual(@as(usize, 0), (try sd.store(a, testing.io, &.{}, &.{})).len);
    try testing.expectEqual(@as(usize, 0), (try sd.retrieve(a, testing.io, &.{})).len);
    try testing.expectEqual(@as(usize, 0), server.stats().uploads);
    try testing.expectEqual(@as(usize, 0), server.stats().downloads);

    const cases = [_]struct {
        ctx: Context,
        prefix: []const u8,
        text: []const u8,
    }{
        .{ .ctx = .{}, .prefix = "v0/d/sha256/", .text = "empty-ctx-payload" },
        .{ .ctx = .{ .namespace = "default" }, .prefix = "v0/ns/default/d/sha256/", .text = "ns-ctx-payload" },
        .{
            .ctx = .{ .namespace = "prod/1", .workflow_type = "OrderWf", .workflow_id = "wf/42" },
            .prefix = "v0/ns/prod%2F1/wt/OrderWf/wi/wf%2F42/ri/null/d/sha256/",
            .text = "wf-ctx-payload",
        },
        .{
            .ctx = .{
                .namespace = "prod",
                .workflow_type = "OrderWf",
                .workflow_id = "wf-42",
                .activity_type = "Charge",
                .activity_id = "act-1",
            },
            .prefix = "v0/ns/prod/at/Charge/ai/act-1/ri/null/d/sha256/",
            .text = "act-ctx-payload",
        },
    };

    for (cases) |tc| {
        const p = try makePayload(a, tc.text);
        const claims = try sd.store(a, testing.io, &tc.ctx, &.{p});
        try testing.expectEqual(@as(usize, 1), claims.len);
        try testing.expectEqualStrings("my-gcs-bucket", claims[0].get("bucket").?);
        try testing.expectEqualStrings("sha256", claims[0].get("hash_algorithm").?);
        const obj_key = claims[0].get("key").?;
        const obj_name = claims[0].get("object_name").?;
        try testing.expectEqualStrings(obj_key, obj_name);
        try testing.expect(std.mem.startsWith(u8, obj_key, tc.prefix));
        const hash_val = claims[0].get("hash_value").?;
        try testing.expectEqual(@as(usize, 64), hash_val.len);
        try testing.expect(std.mem.endsWith(u8, obj_key, hash_val));

        const st_up = server.stats();
        try testing.expectEqualStrings("application/octet-stream", st_up.last_upload_content_type.?);
        try testing.expectEqualStrings("Bearer secret-bearer-token", st_up.last_authorization.?);
        try testing.expect(std.mem.startsWith(u8, st_up.last_upload_target.?, "/upload/storage/v1/b/my-gcs-bucket/o?uploadType=media&name="));
        try testing.expect(std.mem.endsWith(u8, st_up.last_upload_target.?, "&ifGenerationMatch=0"));

        const retrieved = try sd.retrieve(a, testing.io, claims);
        try testing.expectEqual(@as(usize, 1), retrieved.len);
        const decoded = try temporal.converter.fromPayload([]const u8, a, retrieved[0]);
        try testing.expectEqualStrings(tc.text, decoded);

        const st_dl = server.stats();
        try testing.expect(!st_dl.saw_unencoded_slash);
        try testing.expectEqualStrings("Bearer secret-bearer-token", st_dl.last_authorization.?);
        try testing.expect(std.mem.startsWith(u8, st_dl.last_download_target.?, "/storage/v1/b/my-gcs-bucket/o/v0%2F"));
        try testing.expect(std.mem.endsWith(u8, st_dl.last_download_target.?, "?alt=media"));
    }
}

test "Driver treats HTTP 412 Precondition Failed as idempotent success and deduplicates in-batch duplicates" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "dedup-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .none,
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p1 = try makePayload(a, "payload-alpha");
    const p2 = try makePayload(a, "payload-beta");
    const ctx: Context = .{ .namespace = "default" };

    // In-batch duplicates [p1, p2, p1, p2, p1] upload only 2 times.
    const batch_claims = try sd.store(a, testing.io, &ctx, &.{ p1, p2, p1, p2, p1 });
    try testing.expectEqual(@as(usize, 5), batch_claims.len);
    try testing.expectEqual(@as(usize, 2), server.stats().uploads);
    try testing.expectEqual(@as(usize, 0), server.stats().precondition_failed);
    try testing.expectEqualStrings(batch_claims[0].get("key").?, batch_claims[2].get("key").?);
    try testing.expectEqualStrings(batch_claims[0].get("key").?, batch_claims[4].get("key").?);
    try testing.expectEqualStrings(batch_claims[1].get("key").?, batch_claims[3].get("key").?);

    // Separate store of the same payload gets 412 Precondition Failed from GCS mock -> succeeds idempotently.
    const replay_claims = try sd.store(a, testing.io, &ctx, &.{p1});
    try testing.expectEqual(@as(usize, 1), replay_claims.len);
    try testing.expectEqual(@as(usize, 3), server.stats().uploads);
    try testing.expectEqual(@as(usize, 1), server.stats().precondition_failed);
    try testing.expectEqualStrings(batch_claims[0].get("key").?, replay_claims[0].get("key").?);

    // No Authorization header sent when token_provider is .none.
    try testing.expectEqual(@as(?[]const u8, null), server.stats().last_authorization);
}

test "Driver supports dynamic Bucket.selector routing and rejects invalid selector outputs" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    const Router = struct {
        fail_invalid: bool = false,
        bad_name: bool = false,

        fn select(ptr: *anyopaque, a: Allocator, ctx: *const Context, _: Payload) gcs.BucketSelectError![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail_invalid) return error.InvalidBucket;
            if (self.bad_name) return "bad/bucket";
            if (std.mem.eql(u8, ctx.namespace, "tenant-a")) return a.dupe(u8, "bucket-a");
            return a.dupe(u8, "bucket-b");
        }
    };

    var router: Router = .{};
    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .selector = .{ .ptr = &router, .select = Router.select } },
        .endpoint = server.endpoint(),
        .token_provider = .none,
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p_a = try makePayload(a, "for-a");
    const p_b = try makePayload(a, "for-b");
    const claims_a = try sd.store(a, testing.io, &.{ .namespace = "tenant-a" }, &.{p_a});
    const claims_b = try sd.store(a, testing.io, &.{ .namespace = "tenant-b" }, &.{p_b});
    try testing.expectEqualStrings("bucket-a", claims_a[0].get("bucket").?);
    try testing.expectEqualStrings("bucket-b", claims_b[0].get("bucket").?);

    const retrieved = try sd.retrieve(a, testing.io, &.{ claims_a[0], claims_b[0] });
    try testing.expectEqualStrings("for-a", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    try testing.expectEqualStrings("for-b", try temporal.converter.fromPayload([]const u8, a, retrieved[1]));

    const uploads_before = server.stats().uploads;
    router.fail_invalid = true;
    try testing.expectError(error.StorageFailed, sd.store(a, testing.io, &.{ .namespace = "tenant-a" }, &.{p_a}));
    router.fail_invalid = false;
    router.bad_name = true;
    try testing.expectError(error.StorageFailed, sd.store(a, testing.io, &.{ .namespace = "tenant-a" }, &.{p_a}));
    try testing.expectEqual(uploads_before, server.stats().uploads);
}

test "Driver propagates Bearer tokens from custom and metadata_server providers" {
    var gcs_server: MockGcsServer = undefined;
    try gcs_server.start();
    defer gcs_server.stop();

    var meta_server: token_test.MockMetadataServer = undefined;
    try meta_server.start(.sequence, 300);
    defer meta_server.stop();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Metadata server provider caches across upload + download and sends Authorization: Bearer
    {
        var d = try gcs.Driver.init(testing.allocator, testing.io, .{
            .bucket = .{ .name = "meta-bucket" },
            .endpoint = gcs_server.endpoint(),
            .token_provider = .{ .metadata_server = .{ .url = meta_server.url(), .timeout = .fromSeconds(5) } },
        });
        defer d.deinit();
        const sd = d.driver();

        const p = try makePayload(a, "meta-auth-payload");
        const claims = try sd.store(a, testing.io, &.{ .namespace = "default" }, &.{p});
        try testing.expectEqualStrings("Bearer meta-tok-1", gcs_server.stats().last_authorization.?);

        const got = try sd.retrieve(a, testing.io, claims);
        try testing.expectEqualStrings("meta-auth-payload", try temporal.converter.fromPayload([]const u8, a, got[0]));
        try testing.expectEqualStrings("Bearer meta-tok-1", gcs_server.stats().last_authorization.?);
        try testing.expectEqual(@as(usize, 1), meta_server.snapshot().count);
        try testing.expectEqualStrings("Google", meta_server.snapshot().flavor.?);
    }

    // Custom provider propagation and failure handling
    {
        const CustomAuth = struct {
            should_fail: bool = false,
            fn token(ptr: *anyopaque, alloc: Allocator, _: Io) gcs.TokenError![]const u8 {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (self.should_fail) return error.TokenFailed;
                return alloc.dupe(u8, "custom-live-token");
            }
        };
        var auth: CustomAuth = .{};
        var d = try gcs.Driver.init(testing.allocator, testing.io, .{
            .bucket = .{ .name = "custom-bucket" },
            .endpoint = gcs_server.endpoint(),
            .token_provider = .{ .custom = .{ .ptr = &auth, .token = CustomAuth.token } },
        });
        defer d.deinit();
        const sd = d.driver();

        const p = try makePayload(a, "custom-auth-payload");
        const claims = try sd.store(a, testing.io, &.{}, &.{p});
        try testing.expectEqualStrings("Bearer custom-live-token", gcs_server.stats().last_authorization.?);

        auth.should_fail = true;
        try testing.expectError(error.StorageFailed, sd.store(a, testing.io, &.{}, &.{p}));
        try testing.expectError(error.StorageFailed, sd.retrieve(a, testing.io, claims));
    }
}

test "Driver retrieves pre-existing objects with arbitrary cross-SDK keys" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const payload = try makePayload(a, "cross-sdk-value");
    var wire: Io.Writer.Allocating = .init(a);
    try payload.encode(&wire.writer, a);
    const bytes = wire.written();
    const hash_hex = key.sha256Hex(bytes);

    const arbitrary_key = "legacy/go-sdk/ns/team a/obj%2Fwith spaces & ?chars=1.pb";
    const fallback_key = "legacy/zig-key-only/obj.pb";
    try server.seedObject("cross-bucket", arbitrary_key, bytes);
    try server.seedObject("cross-bucket", fallback_key, bytes);

    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "other-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .none,
    });
    defer d.deinit();
    const sd = d.driver();

    // Go gcsdriver v0.3.0 object_name-only claim (constructed directly, without "key")
    const object_name_only_claim: StorageClaim = .{ .data = &.{
        .{ .key = "bucket", .value = "cross-bucket" },
        .{ .key = "object_name", .value = arbitrary_key },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &hash_hex },
    } };
    const retrieved = try sd.retrieve(a, testing.io, &.{object_name_only_claim});
    try testing.expectEqual(@as(usize, 1), retrieved.len);
    try testing.expectEqualStrings("cross-sdk-value", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    try testing.expect(!server.stats().saw_unencoded_slash);

    // When both object_name and key are present, object_name is preferred (key points at missing object)
    const prefer_object_name_claim: StorageClaim = .{ .data = &.{
        .{ .key = "bucket", .value = "cross-bucket" },
        .{ .key = "object_name", .value = arbitrary_key },
        .{ .key = "key", .value = "does/not/exist" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &hash_hex },
    } };
    const retrieved_pref = try sd.retrieve(a, testing.io, &.{prefer_object_name_claim});
    try testing.expectEqualStrings("cross-sdk-value", try temporal.converter.fromPayload([]const u8, a, retrieved_pref[0]));

    // Fallback to key when object_name is absent or empty
    const key_only_claim: StorageClaim = .{ .data = &.{
        .{ .key = "bucket", .value = "cross-bucket" },
        .{ .key = "key", .value = fallback_key },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &hash_hex },
    } };
    const empty_object_name_claim: StorageClaim = .{ .data = &.{
        .{ .key = "bucket", .value = "cross-bucket" },
        .{ .key = "object_name", .value = "" },
        .{ .key = "key", .value = fallback_key },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &hash_hex },
    } };
    const retrieved_fallbacks = try sd.retrieve(a, testing.io, &.{ key_only_claim, empty_object_name_claim });
    try testing.expectEqual(@as(usize, 2), retrieved_fallbacks.len);
    try testing.expectEqualStrings("cross-sdk-value", try temporal.converter.fromPayload([]const u8, a, retrieved_fallbacks[0]));
    try testing.expectEqualStrings("cross-sdk-value", try temporal.converter.fromPayload([]const u8, a, retrieved_fallbacks[1]));

    // Reject claims where both object_name and key are empty without making HTTP calls
    const downloads_before = server.stats().downloads;
    const both_empty_claim: StorageClaim = .{ .data = &.{
        .{ .key = "bucket", .value = "cross-bucket" },
        .{ .key = "object_name", .value = "" },
        .{ .key = "key", .value = "" },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = &hash_hex },
    } };
    try testing.expectError(error.StorageFailed, sd.retrieve(a, testing.io, &.{both_empty_claim}));
    try testing.expectEqual(downloads_before, server.stats().downloads);
}

test "Driver resolves authorization before each distinct HTTP request in store and retrieve batches" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    const RotatingAuth = struct {
        calls: usize = 0,
        scratch: [32]u8 = undefined,

        fn token(ptr: *anyopaque, _: Allocator, _: Io) gcs.TokenError![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return std.mem.print(&self.scratch, "rot-tok-{d}", .{self.calls}) catch unreachable;
        }
    };

    var auth: RotatingAuth = .{};
    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "auth-batch-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .{ .custom = .{ .ptr = &auth, .token = RotatingAuth.token } },
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p1 = try makePayload(a, "batch-item-1");
    const p2 = try makePayload(a, "batch-item-2");
    const p3 = try makePayload(a, "batch-item-3");

    // 5 payloads with 3 distinct items: resolves token 3 times (skipping the 2 duplicates).
    const claims = try sd.store(a, testing.io, &.{ .namespace = "default" }, &.{ p1, p2, p1, p3, p2 });
    try testing.expectEqual(@as(usize, 5), claims.len);
    try testing.expectEqual(@as(usize, 3), auth.calls);
    try testing.expectEqual(@as(usize, 3), server.stats().uploads);

    // Pure duplicate batch [p1, p1, p1]: resolves token once for the single upload (412 -> ok).
    const dup_claims = try sd.store(a, testing.io, &.{ .namespace = "default" }, &.{ p1, p1, p1 });
    try testing.expectEqual(@as(usize, 3), dup_claims.len);
    try testing.expectEqual(@as(usize, 4), auth.calls);
    try testing.expectEqual(@as(usize, 4), server.stats().uploads);

    // Multi-item retrieve batch [claims[0], claims[1], claims[3]]: resolves token before each GET.
    const retrieved = try sd.retrieve(a, testing.io, &.{ claims[0], claims[1], claims[3] });
    try testing.expectEqual(@as(usize, 3), retrieved.len);
    try testing.expectEqualStrings("batch-item-1", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    try testing.expectEqualStrings("batch-item-2", try temporal.converter.fromPayload([]const u8, a, retrieved[1]));
    try testing.expectEqualStrings("batch-item-3", try temporal.converter.fromPayload([]const u8, a, retrieved[2]));
    try testing.expectEqual(@as(usize, 7), auth.calls);
    try testing.expectEqual(@as(usize, 3), server.stats().downloads);

    server.mutex.lockUncancelable(testing.io);
    defer server.mutex.unlock(testing.io);
    try testing.expectEqual(@as(usize, 4), server.upload_authorizations.items.len);
    try testing.expectEqualStrings("Bearer rot-tok-1", server.upload_authorizations.items[0]);
    try testing.expectEqualStrings("Bearer rot-tok-2", server.upload_authorizations.items[1]);
    try testing.expectEqualStrings("Bearer rot-tok-3", server.upload_authorizations.items[2]);
    try testing.expectEqualStrings("Bearer rot-tok-4", server.upload_authorizations.items[3]);

    try testing.expectEqual(@as(usize, 3), server.download_authorizations.items.len);
    try testing.expectEqualStrings("Bearer rot-tok-5", server.download_authorizations.items[0]);
    try testing.expectEqualStrings("Bearer rot-tok-6", server.download_authorizations.items[1]);
    try testing.expectEqualStrings("Bearer rot-tok-7", server.download_authorizations.items[2]);
}

test "Driver rejects invalid claims, corrupted bodies, malformed protobufs, HTTP errors, and oversized payloads" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "neg-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .none,
        .max_payload_size = 64,
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Store rejects payload exceeding max_payload_size BEFORE any HTTP request.
    const huge_text: []const u8 = &@as([128]u8, @splat('x'));
    const huge = try makePayload(a, huge_text);
    try testing.expectError(error.StorageFailed, sd.store(a, testing.io, &.{}, &.{huge}));
    try testing.expectEqual(@as(usize, 0), server.stats().uploads);

    // Retrieve rejects invalid claims BEFORE any HTTP request.
    const valid_hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const bad_claims = [_]StorageClaim{
        .{ .data = &.{
            .{ .key = "key", .value = "k" },
            .{ .key = "hash_algorithm", .value = "sha256" },
            .{ .key = "hash_value", .value = valid_hash },
        } },
        .{ .data = &.{
            .{ .key = "bucket", .value = "neg-bucket" },
            .{ .key = "hash_algorithm", .value = "sha256" },
            .{ .key = "hash_value", .value = valid_hash },
        } },
        .{ .data = &.{
            .{ .key = "bucket", .value = "neg-bucket" },
            .{ .key = "key", .value = "k" },
            .{ .key = "hash_algorithm", .value = "sha512" },
            .{ .key = "hash_value", .value = valid_hash },
        } },
        .{ .data = &.{
            .{ .key = "bucket", .value = "neg-bucket" },
            .{ .key = "key", .value = "k" },
            .{ .key = "hash_algorithm", .value = "sha256" },
        } },
        .{ .data = &.{
            .{ .key = "bucket", .value = "neg-bucket" },
            .{ .key = "key", .value = "k" },
            .{ .key = "hash_algorithm", .value = "sha256" },
            .{ .key = "hash_value", .value = "not-a-sha256" },
        } },
    };
    for (bad_claims) |bad_claim| {
        try testing.expectError(error.StorageFailed, sd.retrieve(a, testing.io, &.{bad_claim}));
    }
    try testing.expectEqual(@as(usize, 0), server.stats().downloads);

    // Store one valid small payload for subsequent download failure tests.
    const small = try makePayload(a, "ok");
    const claims = try sd.store(a, testing.io, &.{}, &.{small});

    // Store HTTP 401/403/500 errors
    for ([_]http.Status{ .unauthorized, .forbidden, .internal_server_error }) |status| {
        server.mutex.lockUncancelable(testing.io);
        server.force_upload_status = status;
        server.mutex.unlock(testing.io);
        try testing.expectError(error.StorageFailed, sd.store(a, testing.io, &.{}, &.{small}));
    }
    server.mutex.lockUncancelable(testing.io);
    server.force_upload_status = null;
    server.mutex.unlock(testing.io);

    // Retrieve HTTP 401/403/404/500 errors
    for ([_]http.Status{ .unauthorized, .forbidden, .not_found, .internal_server_error }) |status| {
        server.mutex.lockUncancelable(testing.io);
        server.force_download_status = status;
        server.mutex.unlock(testing.io);
        try testing.expectError(error.StorageFailed, sd.retrieve(a, testing.io, claims));
    }
    server.mutex.lockUncancelable(testing.io);
    server.force_download_status = null;
    server.mutex.unlock(testing.io);

    // Corrupted object whose SHA-256 mismatches claim hash_value
    server.mutex.lockUncancelable(testing.io);
    server.corrupt_download = true;
    server.mutex.unlock(testing.io);
    try testing.expectError(error.StorageFailed, sd.retrieve(a, testing.io, claims));
    server.mutex.lockUncancelable(testing.io);
    server.corrupt_download = false;
    server.mutex.unlock(testing.io);

    // Malformed protobuf bytes whose SHA-256 DOES match claim hash_value -> fails Payload.decode
    const malformed_protos = [_][]const u8{
        "\x0a\x99\x01abc",
        "\x80",
        "\xff\xff",
        "\x12\x03abc\x80",
    };
    for (malformed_protos, 0..) |malformed_proto, idx| {
        const malformed_hash = key.sha256Hex(malformed_proto);
        const obj_key = try a.print("v0/d/sha256/malformed-{d}", .{idx});
        try server.seedObject("neg-bucket", obj_key, malformed_proto);
        const malformed_claim = try key.buildClaim(a, "neg-bucket", obj_key, &malformed_hash);
        try testing.expectError(error.StorageFailed, sd.retrieve(a, testing.io, &.{malformed_claim}));
    }
}

test "Driver retries once on dropped transport connection and enforces request timeout" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "retry-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .none,
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // First connection drops immediately; single transport retry succeeds.
    server.mutex.lockUncancelable(testing.io);
    server.drop_next_connections = 1;
    server.mutex.unlock(testing.io);

    const p = try makePayload(a, "retried-payload");
    const claims = try sd.store(a, testing.io, &.{}, &.{p});
    const got = try sd.retrieve(a, testing.io, claims);
    try testing.expectEqualStrings("retried-payload", try temporal.converter.fromPayload([]const u8, a, got[0]));

    // Silent server triggers bounded timeout -> error.StorageFailed without hanging.
    var timeout_driver = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "retry-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .none,
        .timeout = .fromMilliseconds(200),
    });
    defer timeout_driver.deinit();

    server.mutex.lockUncancelable(testing.io);
    server.silent = true;
    server.mutex.unlock(testing.io);
    try testing.expectError(error.StorageFailed, timeout_driver.driver().retrieve(a, testing.io, claims));
}

fn echoLargeActivity(ctx: *temporal.activity.Context, input: []const u8) error{OutOfMemory}![]const u8 {
    return std.mem.concat(ctx.allocator(), u8, &.{ "activity:", input });
}
const EchoLargeActivity = temporal.activity.Def("GcsEchoLargeActivity", echoLargeActivity);

fn echoLargeWorkflow(ctx: *temporal.workflow.Context, input: []const u8) temporal.workflow.ActivityError![]const u8 {
    const act_result = try ctx.executeActivity(
        EchoLargeActivity,
        .{ .start_to_close_timeout = .fromSeconds(30) },
        .{input},
    ).get();
    return std.mem.concat(ctx.allocator(), u8, &.{ "workflow:", act_result });
}
const EchoLargeWorkflow = temporal.workflow.Def("GcsEchoLargeWorkflow", echoLargeWorkflow);

test "WorkflowEnvironment end-to-end offloads large workflow and activity payloads via temporal_gcsdriver" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    var gcs_driver = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "e2e-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .{ .static = "e2e-token" },
    });
    defer gcs_driver.deinit();

    const drivers = [_]temporal.converter.StorageDriver{gcs_driver.driver()};
    const ext_storage: ExternalStorage = .{
        .drivers = &drivers,
        .payload_size_threshold = 256,
    };

    const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .external_storage = ext_storage,
    });
    defer env.deinit();

    try env.registerWorkflow(EchoLargeWorkflow);
    try env.registerActivity(EchoLargeActivity);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const large_input: []const u8 = &@as([1024]u8, @splat('L'));
    const result = try env.executeWorkflow(EchoLargeWorkflow, .{large_input}, a, null);
    const expected = try std.mem.concat(a, u8, &.{ "workflow:activity:", large_input });
    try testing.expectEqualStrings(expected, result);

    const st = server.stats();
    try testing.expect(st.uploads >= 3);
    try testing.expect(st.downloads >= 3);
    try testing.expect(!st.saw_unencoded_slash);
    try testing.expectEqualStrings("Bearer e2e-token", st.last_authorization.?);

    // Verify both workflow-scoped and activity-scoped keys were written to GCS.
    var saw_wf_key = false;
    var saw_act_key = false;
    server.mutex.lockUncancelable(testing.io);
    var kit = server.objects.keyIterator();
    while (kit.next()) |k| {
        if (std.mem.find(u8, k.*, "/wt/GcsEchoLargeWorkflow/") != null) saw_wf_key = true;
        if (std.mem.find(u8, k.*, "/at/GcsEchoLargeActivity/") != null) saw_act_key = true;
    }
    server.mutex.unlock(testing.io);
    try testing.expect(saw_wf_key);
    try testing.expect(saw_act_key);
}

fn serveSplitUploadResponses(listener: *Io.net.Server, head: []const u8, body: []const u8) void {
    const stream = listener.accept(testing.io) catch return;
    defer stream.close(testing.io);
    var recv_buf: [8192]u8 = undefined;
    var send_buf: [1024]u8 = undefined;
    var reader = stream.reader(testing.io, &recv_buf);
    var writer = stream.writer(testing.io, &send_buf);
    var server = http.Server.init(&reader.interface, &writer.interface);
    // Serve two requests on the same connection to also verify keep-alive after draining.
    for (0..2) |_| {
        var request = server.receiveHead() catch return;
        var body_buf: [1024]u8 = undefined;
        _ = request.readerExpectNone(&body_buf).discardRemaining() catch return;
        writer.interface.writeAll(head) catch return;
        writer.interface.flush() catch return;
        testing.io.sleep(.fromMilliseconds(50), .awake) catch return;
        writer.interface.writeAll(body) catch return;
        writer.interface.flush() catch return;
    }
}

fn expectSplitUploadSucceeds(head: []const u8, body: []const u8) !void {
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var listener = try address.listen(testing.io, .{ .reuse_address = true });
    defer listener.deinit(testing.io);
    var serving = try testing.io.concurrent(serveSplitUploadResponses, .{ &listener, head, body });
    defer serving.cancel(testing.io);

    var url_buf: [64]u8 = undefined;
    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "split-bucket" },
        .endpoint = try std.mem.print(&url_buf, "http://127.0.0.1:{d}", .{listener.socket.address.getPort()}),
        .token_provider = .none,
    });
    defer d.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p1 = try makePayload(a, "first");
    const p2 = try makePayload(a, "second");
    const claims = try d.driver().store(a, testing.io, &.{}, &.{ p1, p2 });
    try testing.expectEqual(@as(usize, 2), claims.len);
}

test "Driver.store succeeds when HTTP 200 or 412 upload response body arrives in a later TCP segment" {
    try expectSplitUploadSucceeds("HTTP/1.1 200 OK\r\nContent-Length: 25\r\n\r\n", "{\"kind\":\"storage#object\"}");
    try expectSplitUploadSucceeds("HTTP/1.1 412 Precondition Failed\r\nContent-Length: 2\r\n\r\n", "{}");
}

test "Driver.store isolates Bucket.selector results when selector reuses a scratch buffer across a batch" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    const ScratchSelector = struct {
        buf: [32]u8 = undefined,
        next: usize = 0,

        fn select(ptr: *anyopaque, _: Allocator, _: *const Context, _: Payload) gcs.BucketSelectError![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.next += 1;
            return std.mem.print(&self.buf, "scratch-bucket-{d}", .{self.next}) catch unreachable;
        }
    };

    var selector: ScratchSelector = .{};
    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .selector = .{ .ptr = &selector, .select = ScratchSelector.select } },
        .endpoint = server.endpoint(),
        .token_provider = .none,
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const p1 = try makePayload(a, "item-one");
    const p2 = try makePayload(a, "item-two");
    const claims = try sd.store(a, testing.io, &.{}, &.{ p1, p2 });
    try testing.expectEqual(@as(usize, 2), claims.len);
    try testing.expectEqualStrings("scratch-bucket-1", claims[0].get("bucket").?);
    try testing.expectEqualStrings("scratch-bucket-2", claims[1].get("bucket").?);

    // Retrieving both claims proves each payload was uploaded to its own bucket, not the last scratch value.
    const retrieved = try sd.retrieve(a, testing.io, claims);
    try testing.expectEqualStrings("item-one", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    try testing.expectEqualStrings("item-two", try temporal.converter.fromPayload([]const u8, a, retrieved[1]));
}

test "Driver.store returns StorageFailed when metadata server returns out-of-range float expires_in" {
    var gcs_server: MockGcsServer = undefined;
    try gcs_server.start();
    defer gcs_server.stop();

    var meta_server: token_test.MockMetadataServer = undefined;
    try meta_server.start(.overflow_float_expires_in, 0);
    defer meta_server.stop();

    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "meta-overflow-bucket" },
        .endpoint = gcs_server.endpoint(),
        .token_provider = .{ .metadata_server = .{ .url = meta_server.url(), .timeout = .fromSeconds(5) } },
    });
    defer d.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const p = try makePayload(arena.allocator(), "payload");
    try testing.expectError(error.StorageFailed, d.driver().store(arena.allocator(), testing.io, &.{}, &.{p}));
}

test "Driver round-trips cross-SDK keys with spaces, +, =, &, non-ASCII UTF-8, and dot segments" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "cross-sdk-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .none,
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Cross-SDK key case with raw space, escaped slash, and raw plus sign.
    {
        const p = try makePayload(a, "cross-sdk-key-payload");
        const ctx: Context = .{
            .namespace = "my namespace",
            .workflow_type = "my/workflow",
            .workflow_id = "wf id+1",
        };
        const claims = try sd.store(a, testing.io, &ctx, &.{p});
        const hash_val = claims[0].get("hash_value").?;
        const expected_key = try a.print(
            "v0/ns/my namespace/wt/my%2Fworkflow/wi/wf id+1/ri/null/d/sha256/{s}",
            .{hash_val},
        );
        try testing.expectEqualStrings(expected_key, claims[0].get("key").?);

        const expected_encoded = try a.print(
            "v0%2Fns%2Fmy%20namespace%2Fwt%2Fmy%252Fworkflow%2Fwi%2Fwf%20id%2B1%2Fri%2Fnull%2Fd%2Fsha256%2F{s}",
            .{hash_val},
        );
        const st_up = server.stats();
        const expected_upload = try a.print(
            "/upload/storage/v1/b/cross-sdk-bucket/o?uploadType=media&name={s}&ifGenerationMatch=0",
            .{expected_encoded},
        );
        try testing.expectEqualStrings(expected_upload, st_up.last_upload_target.?);

        const retrieved = try sd.retrieve(a, testing.io, claims);
        try testing.expectEqualStrings(
            "cross-sdk-key-payload",
            try temporal.converter.fromPayload([]const u8, a, retrieved[0]),
        );

        const st_dl = server.stats();
        try testing.expect(!st_dl.saw_unencoded_slash);
        const expected_download = try a.print(
            "/storage/v1/b/cross-sdk-bucket/o/{s}?alt=media",
            .{expected_encoded},
        );
        try testing.expectEqualStrings(expected_download, st_dl.last_download_target.?);
    }

    // Keys with =, &, valid non-ASCII UTF-8, dot segments, and control characters round-trip cleanly.
    {
        const p = try makePayload(a, "utf8-and-delims-payload");
        const ctx: Context = .{
            .namespace = "..",
            .workflow_type = "a=1&b=2+café",
            .workflow_id = "日本語\xc2\x80.",
        };
        const claims = try sd.store(a, testing.io, &ctx, &.{p});
        const hash_val = claims[0].get("hash_value").?;
        const expected_key = try a.print(
            "v0/ns/%2E%2E/wt/a=1&b=2+café/wi/日本語%C2%80./ri/null/d/sha256/{s}",
            .{hash_val},
        );
        try testing.expectEqualStrings(expected_key, claims[0].get("key").?);

        const retrieved = try sd.retrieve(a, testing.io, claims);
        try testing.expectEqualStrings(
            "utf8-and-delims-payload",
            try temporal.converter.fromPayload([]const u8, a, retrieved[0]),
        );
        try testing.expect(!server.stats().saw_unencoded_slash);
    }
}

test "Driver offloads and retrieves payloads when workflow or activity IDs hit or exceed GCS 1024-byte limit" {
    var server: MockGcsServer = undefined;
    try server.start();
    defer server.stop();

    var d = try gcs.Driver.init(testing.allocator, testing.io, .{
        .bucket = .{ .name = "long-id-bucket" },
        .endpoint = server.endpoint(),
        .token_provider = .none,
    });
    defer d.deinit();
    const sd = d.driver();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Exact 1024-byte workflow key (including raw multi-byte UTF-8) stays target-scoped and round-trips.
    {
        const p = try makePayload(a, "exact-1024-utf8");
        var wf_id: [908]u8 = undefined;
        for (0..302) |i| @memcpy(wf_id[i * 3 ..][0..3], "中");
        @memset(wf_id[906..], 'a');
        const ctx: Context = .{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = &wf_id,
        };
        const claims = try sd.store(a, testing.io, &ctx, &.{p});
        const obj_key = claims[0].get("key").?;
        try testing.expectEqual(key.max_object_name_bytes, obj_key.len);
        try testing.expect(std.mem.startsWith(u8, obj_key, "v0/ns/default/wt/OrderWorkflow/wi/中"));

        const retrieved = try sd.retrieve(a, testing.io, claims);
        try testing.expectEqualStrings("exact-1024-utf8", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    }

    // 1000-byte ASCII workflow ID (1116-byte full key) falls back to namespace-scoped key and succeeds against 1024-byte limit.
    {
        const p = try makePayload(a, "long-workflow-id");
        const long_wf_id: []const u8 = &@as([1000]u8, @splat('w'));
        const ctx: Context = .{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = long_wf_id,
        };
        const claims = try sd.store(a, testing.io, &ctx, &.{p});
        const obj_key = claims[0].get("key").?;
        try testing.expect(obj_key.len <= key.max_object_name_bytes);
        try testing.expect(std.mem.startsWith(u8, obj_key, "v0/ns/default/d/sha256/"));

        const retrieved = try sd.retrieve(a, testing.io, claims);
        try testing.expectEqualStrings("long-workflow-id", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    }

    // Long non-ASCII activity ID (1025 UTF-8 bytes) falls back to namespace-scoped key (not workflow-scoped) and round-trips.
    {
        const p = try makePayload(a, "long-activity-id");
        var act_id: [912]u8 = undefined;
        for (0..304) |i| @memcpy(act_id[i * 3 ..][0..3], "中");
        const ctx: Context = .{
            .namespace = "default",
            .workflow_type = "OrderWorkflow",
            .workflow_id = "short",
            .activity_type = "ChargeCard",
            .activity_id = &act_id,
        };
        const claims = try sd.store(a, testing.io, &ctx, &.{p});
        const obj_key = claims[0].get("key").?;
        try testing.expect(obj_key.len <= key.max_object_name_bytes);
        try testing.expect(std.mem.startsWith(u8, obj_key, "v0/ns/default/d/sha256/"));

        const retrieved = try sd.retrieve(a, testing.io, claims);
        try testing.expectEqualStrings("long-activity-id", try temporal.converter.fromPayload([]const u8, a, retrieved[0]));
    }
}

const StallingDrainServer = struct {
    listener: Io.net.Server,
    serving: Io.Future(void) = undefined,
    first_head: []const u8,
    request_count: std.atomic.Value(usize) = .init(0),
    first_head_sent: Io.Event = .unset,
    release_first_body: Io.Event = .unset,
    url_buf: [64]u8 = undefined,

    fn start(s: *StallingDrainServer, first_head: []const u8) (Io.net.IpAddress.ListenError || Io.ConcurrentError)!void {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        s.* = .{
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .first_head = first_head,
        };
        errdefer s.listener.deinit(testing.io);
        s.serving = try testing.io.concurrent(serve, .{s});
    }

    fn stop(s: *StallingDrainServer) void {
        s.release_first_body.set(testing.io);
        s.serving.cancel(testing.io);
        s.listener.deinit(testing.io);
    }

    fn endpoint(s: *StallingDrainServer) []const u8 {
        return std.mem.print(&s.url_buf, "http://127.0.0.1:{d}", .{
            s.listener.socket.address.getPort(),
        }) catch unreachable;
    }

    fn serve(s: *StallingDrainServer) void {
        var group: Io.Group = .init;
        defer group.cancel(testing.io);
        while (true) {
            const stream = s.listener.accept(testing.io) catch return;
            group.concurrent(testing.io, serveConn, .{ s, stream }) catch {
                stream.close(testing.io);
                return;
            };
        }
    }

    fn serveConn(s: *StallingDrainServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(testing.io);
        var recv_buf: [8192]u8 = undefined;
        var send_buf: [1024]u8 = undefined;
        var reader = stream.reader(testing.io, &recv_buf);
        var writer = stream.writer(testing.io, &send_buf);
        var server = http.Server.init(&reader.interface, &writer.interface);

        while (true) {
            var request = server.receiveHead() catch return;
            var body_buf: [1024]u8 = undefined;
            _ = request.readerExpectNone(&body_buf).discardRemaining() catch return;

            const idx = s.request_count.fetchAdd(1, .acq_rel);
            if (idx == 0) {
                writer.interface.writeAll(s.first_head) catch return;
                writer.interface.flush() catch return;
                s.first_head_sent.set(testing.io);
                try s.release_first_body.wait(testing.io);
                return;
            }
            request.respond("{}", .{
                .status = .ok,
                .extra_headers = &.{.{ .name = "Content-Type", .value = "application/json" }},
            }) catch return;
        }
    }
};

fn storeBatchTask(
    sd: temporal.converter.StorageDriver,
    arena: Allocator,
    payloads: []const Payload,
) temporal.converter.StorageError![]StorageClaim {
    return sd.store(arena, testing.io, &.{}, payloads);
}

test "Driver.store propagates error.Canceled when canceled during upload response drain" {
    var payload_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer payload_arena.deinit();
    const pa = payload_arena.allocator();
    const p1 = try makePayload(pa, "cancel-drain-one");
    const p2 = try makePayload(pa, "cancel-drain-two");

    const heads = [_][]const u8{
        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n",
        "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 2\r\n\r\n",
    };

    for ([_]?Io.Duration{ null, .fromSeconds(20) }) |timeout| {
        for (heads) |head| {
            var server: StallingDrainServer = undefined;
            try server.start(head);
            defer server.stop();

            var d = try gcs.Driver.init(testing.allocator, testing.io, .{
                .bucket = .{ .name = "cancel-drain-bucket" },
                .endpoint = server.endpoint(),
                .token_provider = .none,
                .timeout = timeout,
            });
            defer d.deinit();

            var call_arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer call_arena.deinit();

            var future = try testing.io.concurrent(storeBatchTask, .{ d.driver(), call_arena.allocator(), &.{ p1, p2 } });
            server.first_head_sent.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } }) catch |err| {
                _ = future.cancel(testing.io) catch {};
                return err;
            };
            // Give the client a moment to consume the response head and enter body draining.
            try testing.io.sleep(.fromMilliseconds(20), .awake);
            try testing.expectError(error.Canceled, future.cancel(testing.io));
            try testing.expectEqual(@as(usize, 1), server.request_count.load(.acquire));
        }
    }
}

test "Driver.store still accepts received 200 or 412 when its own timeout expires during upload drain" {
    var payload_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer payload_arena.deinit();
    const pa = payload_arena.allocator();
    const p1 = try makePayload(pa, "timeout-drain-payload");

    const heads = [_][]const u8{
        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n",
        "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 2\r\n\r\n",
    };

    for (heads) |head| {
        var server: StallingDrainServer = undefined;
        try server.start(head);
        defer server.stop();

        var d = try gcs.Driver.init(testing.allocator, testing.io, .{
            .bucket = .{ .name = "timeout-drain-bucket" },
            .endpoint = server.endpoint(),
            .token_provider = .none,
            .timeout = .fromMilliseconds(100),
        });
        defer d.deinit();

        var call_arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer call_arena.deinit();

        const claims = try d.driver().store(call_arena.allocator(), testing.io, &.{}, &.{p1});
        try testing.expectEqual(@as(usize, 1), claims.len);
        try testing.expectEqual(@as(usize, 1), server.request_count.load(.acquire));
    }
}
