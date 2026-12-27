const std = @import("std");
const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

const root = @import("root.zig");
const aws_config = @import("aws_config.zig");
const sigv4 = @import("sigv4.zig");
const transport = @import("transport.zig");

const HttpTransport = transport.HttpTransport;
const Credentials = root.Credentials;

const test_creds_no_token: Credentials = .{
    .access_key_id = "TESTACCESSKEYID00001",
    .secret_access_key = "test-secret-access-key-00000000000000001",
};

const test_creds_with_token: Credentials = .{
    .access_key_id = "TESTACCESSKEYID00002",
    .secret_access_key = "test-secret-access-key-00000000000000002",
    .session_token = "test-session-token-value-for-sigv4",
};

/// Local loopback HTTP server bound to `127.0.0.1:0` for testing `HttpTransport` without
/// external network calls.
const MockServer = struct {
    io: Io,
    listener: Io.net.Server,
    behavior: Behavior,
    serving: ?Io.Future(void) = null,
    mutex: Io.Mutex = .init,
    record_arena: std.heap.ArenaAllocator,
    requests: std.ArrayList(RecordedRequest) = .empty,
    received: Io.Event = .unset,
    never: Io.Event = .unset,
    endpoint_buf: [64]u8 = undefined,

    const Behavior = union(enum) {
        /// Returns HTTP 200 with the provided raw JSON body.
        json_200: []const u8,
        /// Echoes the requested secret ID (from Lambda query or direct JSON body) inside
        /// `{"SecretString":"secret:<id>"}` for concurrency verification.
        echo_secret_id,
        /// Returns the given HTTP status with a dummy body that must never be logged.
        http_status: http.Status,
        /// Accepts the TCP connection and immediately closes it before sending any HTTP head.
        close_before_head,
        /// Reads the request and stalls indefinitely without sending response headers.
        silent_head,
        /// Sends HTTP 200 headers with Content-Length: 100 and a partial body, then stalls.
        silent_body,
        /// Sends HTTP 200 headers with Content-Length: 100 and a partial body, then closes.
        truncated_body,
        /// Sends HTTP 200 with a Content-Length exceeding `max_response_body_bytes`.
        oversized_content_length: usize,
        /// Sends HTTP 200 with chunked transfer encoding exceeding `max_response_body_bytes`.
        oversized_chunked: usize,
    };

    const RecordedRequest = struct {
        method: http.Method,
        target: []const u8,
        host: ?[]const u8 = null,
        host_count: usize = 0,
        content_type: ?[]const u8 = null,
        content_type_count: usize = 0,
        authorization: ?[]const u8 = null,
        authorization_count: usize = 0,
        amz_target: ?[]const u8 = null,
        amz_date: ?[]const u8 = null,
        amz_security_token: ?[]const u8 = null,
        lambda_token: ?[]const u8 = null,
        body: []const u8 = "",
    };

    fn start(s: *MockServer, behavior: Behavior) anyerror!void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        s.* = .{
            .io = testing.io,
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .behavior = behavior,
            .record_arena = .init(testing.allocator),
        };
        errdefer {
            s.listener.deinit(s.io);
            s.record_arena.deinit();
        }
        s.serving = try s.io.concurrent(serve, .{s});
    }

    fn stop(s: *MockServer) void {
        if (s.serving) |*f| f.cancel(s.io);
        s.listener.deinit(s.io);
        s.record_arena.deinit();
    }

    fn port(s: *const MockServer) u16 {
        return s.listener.socket.address.getPort();
    }

    fn endpoint(s: *MockServer, path: []const u8) []const u8 {
        return std.mem.print(&s.endpoint_buf, "http://127.0.0.1:{d}{s}", .{ s.port(), path }) catch unreachable;
    }

    fn requestCount(s: *MockServer) usize {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.requests.items.len;
    }

    fn snapshotRequests(s: *MockServer) []const RecordedRequest {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.requests.items;
    }

    fn serve(s: *MockServer) void {
        var group: Io.Group = .init;
        defer group.cancel(s.io);
        while (true) {
            const stream = s.listener.accept(s.io) catch return;
            group.concurrent(s.io, serveConnection, .{ s, stream }) catch {
                stream.close(s.io);
                return;
            };
        }
    }

    fn serveConnection(s: *MockServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(s.io);
        if (s.behavior == .close_before_head) {
            s.received.set(s.io);
            return;
        }
        var recv_buffer: [8192]u8 = undefined;
        var send_buffer: [4096]u8 = undefined;
        var conn_reader = stream.reader(s.io, &recv_buffer);
        var conn_writer = stream.writer(s.io, &send_buffer);
        var server = http.Server.init(&conn_reader.interface, &conn_writer.interface);
        while (server.reader.state == .ready) {
            var request = server.receiveHead() catch return;
            var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena_state.deinit();
            s.handle(arena_state.allocator(), &request) catch return;
            switch (s.behavior) {
                .truncated_body, .oversized_content_length, .oversized_chunked => return,
                else => {},
            }
        }
    }

    fn handle(s: *MockServer, arena: Allocator, request: *http.Server.Request) anyerror!void {
        // Read head fields and headers BEFORE calling readerExpectContinue, which invalidates head strings.
        const method = request.head.method;
        const target = try arena.dupe(u8, request.head.target);
        var host: ?[]const u8 = null;
        var host_count: usize = 0;
        var content_type: ?[]const u8 = null;
        var content_type_count: usize = 0;
        var authorization: ?[]const u8 = null;
        var authorization_count: usize = 0;
        var amz_target: ?[]const u8 = null;
        var amz_date: ?[]const u8 = null;
        var amz_security_token: ?[]const u8 = null;
        var lambda_token: ?[]const u8 = null;

        var it = request.iterateHeaders();
        while (it.next()) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "host")) {
                host = try arena.dupe(u8, h.value);
                host_count += 1;
            } else if (std.ascii.eqlIgnoreCase(h.name, "content-type")) {
                content_type = try arena.dupe(u8, h.value);
                content_type_count += 1;
            } else if (std.ascii.eqlIgnoreCase(h.name, "authorization")) {
                authorization = try arena.dupe(u8, h.value);
                authorization_count += 1;
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-amz-target")) {
                amz_target = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-amz-date")) {
                amz_date = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-amz-security-token")) {
                amz_security_token = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-aws-parameters-secrets-token")) {
                lambda_token = try arena.dupe(u8, h.value);
            }
        }

        var transfer: [4096]u8 = undefined;
        const body = try (try request.readerExpectContinue(&transfer)).allocRemaining(arena, .unlimited);

        {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            const a = s.record_arena.allocator();
            try s.requests.append(a, .{
                .method = method,
                .target = try a.dupe(u8, target),
                .host = if (host) |v| try a.dupe(u8, v) else null,
                .host_count = host_count,
                .content_type = if (content_type) |v| try a.dupe(u8, v) else null,
                .content_type_count = content_type_count,
                .authorization = if (authorization) |v| try a.dupe(u8, v) else null,
                .authorization_count = authorization_count,
                .amz_target = if (amz_target) |v| try a.dupe(u8, v) else null,
                .amz_date = if (amz_date) |v| try a.dupe(u8, v) else null,
                .amz_security_token = if (amz_security_token) |v| try a.dupe(u8, v) else null,
                .lambda_token = if (lambda_token) |v| try a.dupe(u8, v) else null,
                .body = try a.dupe(u8, body),
            });
        }

        switch (s.behavior) {
            .json_200 => |resp_json| {
                try request.respond(resp_json, .{
                    .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
                });
            },
            .echo_secret_id => {
                const secret_id = try extractSecretIdForEcho(arena, method, target, body);
                const val = try arena.print("secret:{s}", .{secret_id});
                const PayloadObj = struct { SecretString: []const u8 };
                const resp_json = try std.json.Stringify.valueAlloc(arena, PayloadObj{ .SecretString = val }, .{});
                try request.respond(resp_json, .{
                    .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
                });
            },
            .http_status => |status| {
                try request.respond("{\"__type\":\"AccessDeniedException\",\"Message\":\"sensitive-error-body\"}", .{
                    .status = status,
                });
            },
            .close_before_head => unreachable,
            .silent_head => {
                s.received.set(s.io);
                try s.never.wait(s.io);
            },
            .silent_body => {
                try request.server.out.writeAll("HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{\"Secret");
                try request.server.out.flush();
                s.received.set(s.io);
                try s.never.wait(s.io);
            },
            .truncated_body => {
                try request.server.out.writeAll("HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\n{\"Secret");
                try request.server.out.flush();
            },
            .oversized_content_length => |total_len| {
                try request.server.out.print("HTTP/1.1 200 OK\r\ncontent-length: {d}\r\n\r\n", .{total_len});
                try writePaddingBytes(request.server.out, total_len);
                try request.server.out.flush();
            },
            .oversized_chunked => |total_len| {
                try request.server.out.writeAll("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n");
                var remaining = total_len;
                var chunk_buf: [8192]u8 = @splat('a');
                while (remaining > 0) {
                    const n = @min(remaining, chunk_buf.len);
                    try request.server.out.print("{x}\r\n", .{n});
                    try request.server.out.writeAll(chunk_buf[0..n]);
                    try request.server.out.writeAll("\r\n");
                    remaining -= n;
                }
                try request.server.out.writeAll("0\r\n\r\n");
                try request.server.out.flush();
            },
        }
    }
};

fn writePaddingBytes(w: *Io.Writer, total_len: usize) Io.Writer.Error!void {
    var chunk: [4096]u8 = @splat('x');
    var remaining = total_len;
    while (remaining > 0) {
        const n = @min(remaining, chunk.len);
        try w.writeAll(chunk[0..n]);
        remaining -= n;
    }
}

fn extractSecretIdForEcho(arena: Allocator, method: http.Method, target: []const u8, body: []const u8) anyerror![]const u8 {
    if (method == .GET) {
        const prefix = "/secretsmanager/get?secretId=";
        if (std.mem.cutPrefix(u8, target, prefix)) |encoded| {
            return arena.dupe(u8, encoded);
        }
        return error.TestUnexpectedResult;
    }
    const parsed = try std.json.parseFromSlice(std.json.Value, arena, body, .{});
    defer parsed.deinit();
    return arena.dupe(u8, parsed.value.object.get("SecretId").?.string);
}

fn allocateClosedLoopbackPort() anyerror!u16 {
    const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(testing.io, .{});
    const closed_port = listener.socket.address.getPort();
    listener.deinit(testing.io);
    return closed_port;
}

/// Recomputes the expected SigV4 `Authorization` header from the raw HTTP request received
/// by the mock server and asserts exact cryptographic equality.
fn verifyRecordedSigV4(
    allocator: Allocator,
    rec: MockServer.RecordedRequest,
    region: []const u8,
    creds: Credentials,
) anyerror!void {
    try testing.expectEqual(http.Method.POST, rec.method);
    try testing.expectEqual(@as(usize, 1), rec.host_count);
    try testing.expectEqual(@as(usize, 1), rec.content_type_count);
    try testing.expectEqual(@as(usize, 1), rec.authorization_count);
    try testing.expectEqualStrings("application/x-amz-json-1.1", rec.content_type.?);
    try testing.expectEqualStrings("secretsmanager.GetSecretValue", rec.amz_target.?);

    const amz_date_str = rec.amz_date.?;
    try testing.expectEqual(@as(usize, 16), amz_date_str.len);
    try testing.expectEqual(@as(u8, 'T'), amz_date_str[8]);
    try testing.expectEqual(@as(u8, 'Z'), amz_date_str[15]);

    if (creds.session_token.len > 0) {
        try testing.expectEqualStrings(creds.session_token, rec.amz_security_token.?);
    } else {
        try testing.expectEqual(@as(?[]const u8, null), rec.amz_security_token);
    }

    var amz_date: sigv4.AmzDate = .{ .full = undefined, .date = undefined };
    @memcpy(&amz_date.full, amz_date_str[0..16]);
    @memcpy(&amz_date.date, amz_date_str[0..8]);

    const expected = try sigv4.signGetSecretValue(allocator, .{
        .method = "POST",
        .canonical_uri = rec.target,
        .host = rec.host.?,
        .region = region,
        .amz_date = amz_date,
        .content_type = rec.content_type.?,
        .amz_target = rec.amz_target.?,
        .payload = rec.body,
        .credentials = creds,
    });
    defer expected.deinit(allocator);

    try testing.expectEqualStrings(expected.authorization, rec.authorization.?);
}

test "Lambda Extension fetches SecretString and SecretBinary with percent-encoded ARN and token header" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const secret_arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/temporal api-key";
    const expected_target = "/secretsmanager/get?secretId=arn%3Aaws%3Asecretsmanager%3Aus-east-1%3A123456789012%3Asecret%3Aprod%2Ftemporal%20api-key";

    // 1. SecretString via explicit Lambda endpoint with trailing slash and explicit lambda_session_token
    {
        var server: MockServer = undefined;
        try server.start(.{ .json_200 = "{\"ARN\":\"arn:...\",\"SecretString\":\"my-temporal-api-key\"}" });
        defer server.stop();

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = secret_arn,
            .mode = .lambda_extension,
            .explicit_lambda_endpoint = server.endpoint("/"),
            .lambda_session_token = "explicit-lambda-token-123",
            .env = .disabled,
        });
        try testing.expectEqualStrings("my-temporal-api-key", secret);

        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 1), reqs.len);
        try testing.expectEqual(http.Method.GET, reqs[0].method);
        try testing.expectEqualStrings(expected_target, reqs[0].target);
        try testing.expectEqualStrings("explicit-lambda-token-123", reqs[0].lambda_token.?);
    }

    // 2. SecretBinary via AWS_SESSION_TOKEN env and prefix path
    {
        // Raw bytes [0x00, 0x01, 0xfe, 0xff, 'A'] -> base64 "AAH+/0E="
        var server: MockServer = undefined;
        try server.start(.{ .json_200 = "{\"SecretBinary\":\"AAH+/0E=\"}" });
        defer server.stop();

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "env-session-token-456");

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = secret_arn,
            .mode = .lambda_extension,
            .explicit_lambda_endpoint = server.endpoint("/ext/"),
            .env = .{ .map = &env_map },
        });
        try testing.expectEqualSlices(u8, &[_]u8{ 0x00, 0x01, 0xfe, 0xff, 'A' }, secret);

        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 1), reqs.len);
        try testing.expectEqualStrings("/ext" ++ expected_target, reqs[0].target);
        try testing.expectEqualStrings("env-session-token-456", reqs[0].lambda_token.?);
    }
}

test "Lambda Extension fails closed on HTTP 4xx/5xx, missing token, CR/LF token, and invalid port" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    // HTTP 400, 403, 500
    for ([_]http.Status{ .bad_request, .forbidden, .internal_server_error }) |status| {
        var server: MockServer = undefined;
        try server.start(.{ .http_status = status });
        defer server.stop();

        try testing.expectError(error.HttpError, t.fetchSecret(arena, .{
            .secret_id = "prod/secret",
            .mode = .lambda_extension,
            .explicit_lambda_endpoint = server.endpoint(""),
            .lambda_session_token = "tok",
            .env = .disabled,
        }));
        try testing.expectEqual(@as(usize, 1), server.requestCount());
    }

    // Missing session token
    try testing.expectError(error.MissingLambdaToken, t.fetchSecret(arena, .{
        .secret_id = "prod/secret",
        .mode = .lambda_extension,
        .explicit_lambda_endpoint = "http://127.0.0.1:2773",
        .env = .disabled,
    }));

    // Token with CR/LF rejected
    try testing.expectError(error.InvalidConfig, t.fetchSecret(arena, .{
        .secret_id = "prod/secret",
        .mode = .lambda_extension,
        .explicit_lambda_endpoint = "http://127.0.0.1:2773",
        .lambda_session_token = "bad\r\ntoken",
        .env = .disabled,
    }));

    // Invalid PARAMETERS_SECRETS_EXTENSION_HTTP_PORT
    for ([_][]const u8{ "0", "65536", "not-a-port", " 2773" }) |bad_port| {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "tok");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", bad_port);

        try testing.expectError(error.InvalidConfig, t.fetchSecret(arena, .{
            .secret_id = "prod/secret",
            .mode = .lambda_extension,
            .env = .{ .map = &env_map },
        }));
    }

    // Invalid explicit Lambda endpoint (userinfo / unsupported scheme)
    try testing.expectError(error.InvalidEndpoint, t.fetchSecret(arena, .{
        .secret_id = "prod/secret",
        .mode = .lambda_extension,
        .explicit_lambda_endpoint = "http://user:secretpass@127.0.0.1:2773",
        .lambda_session_token = "tok",
        .env = .disabled,
    }));

    // Empty secret_id
    try testing.expectError(error.InvalidConfig, t.fetchSecret(arena, .{
        .secret_id = "",
        .mode = .lambda_extension,
        .explicit_lambda_endpoint = "http://127.0.0.1:2773",
        .lambda_session_token = "tok",
        .env = .disabled,
    }));
}

test "Direct SigV4 GetSecretValue sends cryptographically valid signature with and without session token" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // 1. Without session token, SecretString, with JSON-escapable characters in secret_id
    {
        var server: MockServer = undefined;
        try server.start(.{ .json_200 = "{\"SecretString\":\"direct-secret-value\"}" });
        defer server.stop();

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const secret_id = "prod/\"quoted\"\\secret";
        const secret = try t.fetchSecret(arena, .{
            .secret_id = secret_id,
            .mode = .direct,
            .explicit_direct_endpoint = server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .disabled,
        });
        try testing.expectEqualStrings("direct-secret-value", secret);

        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 1), reqs.len);
        try testing.expectEqualStrings("/", reqs[0].target);
        try testing.expectEqualStrings("{\"SecretId\":\"prod/\\\"quoted\\\"\\\\secret\"}", reqs[0].body);
        try verifyRecordedSigV4(testing.allocator, reqs[0], "us-east-1", test_creds_no_token);
    }

    // 2. With session token, SecretBinary, custom endpoint path, and AWS_ENDPOINT_URL_SECRETSMANAGER
    {
        var server: MockServer = undefined;
        try server.start(.{ .json_200 = "{\"SecretBinary\":\"aGVsbG8td29ybGQ=\"}" });
        defer server.stop();

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_ENDPOINT_URL_SECRETSMANAGER", server.endpoint("/proxy/sm"));
        try env_map.put("AWS_ACCESS_KEY_ID", test_creds_with_token.access_key_id);
        try env_map.put("AWS_SECRET_ACCESS_KEY", test_creds_with_token.secret_access_key);
        try env_map.put("AWS_SESSION_TOKEN", test_creds_with_token.session_token);
        try env_map.put("AWS_REGION", "eu-west-1");

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = "prod/temporal/binary",
            .mode = .direct,
            .env = .{ .map = &env_map },
        });
        try testing.expectEqualStrings("hello-world", secret);

        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 1), reqs.len);
        try testing.expectEqualStrings("/proxy/sm", reqs[0].target);
        try testing.expectEqualStrings("{\"SecretId\":\"prod/temporal/binary\"}", reqs[0].body);
        try verifyRecordedSigV4(testing.allocator, reqs[0], "eu-west-1", test_creds_with_token);
    }

    // 3. AWS_ENDPOINT_URL fallback when AWS_ENDPOINT_URL_SECRETSMANAGER is unset, and timeout = null
    {
        var server: MockServer = undefined;
        try server.start(.{ .json_200 = "{\"SecretString\":\"from-generic-endpoint\"}" });
        defer server.stop();

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_ENDPOINT_URL", server.endpoint(""));
        try env_map.put("AWS_ACCESS_KEY_ID", test_creds_no_token.access_key_id);
        try env_map.put("AWS_SECRET_ACCESS_KEY", test_creds_no_token.secret_access_key);
        try env_map.put("AWS_REGION", "ap-southeast-1");

        const t = try HttpTransport.init(testing.allocator, testing.io, null);
        defer t.deinit();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = "prod/generic-ep",
            .mode = .direct,
            .env = .{ .map = &env_map },
        });
        try testing.expectEqualStrings("from-generic-endpoint", secret);

        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 1), reqs.len);
        try verifyRecordedSigV4(testing.allocator, reqs[0], "ap-southeast-1", test_creds_no_token);
    }

    // 4. Huge timeout is clamped without overflowing clock deadline calculation
    {
        var server: MockServer = undefined;
        try server.start(.{ .json_200 = "{\"SecretString\":\"clamped-timeout-ok\"}" });
        defer server.stop();

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromNanoseconds(std.math.maxInt(i96)));
        defer t.deinit();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = "prod/max-timeout",
            .mode = .direct,
            .explicit_direct_endpoint = server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .disabled,
        });
        try testing.expectEqualStrings("clamped-timeout-ok", secret);
    }
}

test "Direct SigV4 fails closed on HTTP 4xx/5xx, missing credentials, missing region, and invalid endpoint" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    // HTTP 400, 403, 500
    for ([_]http.Status{ .bad_request, .forbidden, .internal_server_error }) |status| {
        var server: MockServer = undefined;
        try server.start(.{ .http_status = status });
        defer server.stop();

        try testing.expectError(error.HttpError, t.fetchSecret(arena, .{
            .secret_id = "prod/secret",
            .mode = .direct,
            .explicit_direct_endpoint = server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .disabled,
        }));
        try testing.expectEqual(@as(usize, 1), server.requestCount());
    }

    // Missing credentials
    try testing.expectError(error.MissingCredentials, t.fetchSecret(arena, .{
        .secret_id = "prod/secret",
        .mode = .direct,
        .explicit_direct_endpoint = "http://127.0.0.1:8080",
        .explicit_region = "us-east-1",
        .env = .disabled,
    }));

    // Missing region
    try testing.expectError(error.MissingRegion, t.fetchSecret(arena, .{
        .secret_id = "prod/secret",
        .mode = .direct,
        .explicit_direct_endpoint = "http://127.0.0.1:8080",
        .explicit_credentials = test_creds_no_token,
        .env = .disabled,
    }));

    // Invalid endpoint URL
    try testing.expectError(error.InvalidEndpoint, t.fetchSecret(arena, .{
        .secret_id = "prod/secret",
        .mode = .direct,
        .explicit_direct_endpoint = "https://user:pass@secretsmanager.us-east-1.amazonaws.com",
        .explicit_region = "us-east-1",
        .explicit_credentials = test_creds_no_token,
        .env = .disabled,
    }));
}

test "auto mode with explicit Lambda endpoint fails closed on connection error and never falls back" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const closed_port = try allocateClosedLoopbackPort();
    var closed_buf: [64]u8 = undefined;
    const closed_lambda_endpoint = try std.mem.print(&closed_buf, "http://127.0.0.1:{d}", .{closed_port});

    var direct_server: MockServer = undefined;
    try direct_server.start(.{ .json_200 = "{\"SecretString\":\"should-never-be-called\"}" });
    defer direct_server.stop();

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    try testing.expectError(error.TransportFailed, t.fetchSecret(arena, .{
        .secret_id = "prod/secret",
        .mode = .auto,
        .explicit_lambda_endpoint = closed_lambda_endpoint,
        .lambda_session_token = "tok",
        .explicit_direct_endpoint = direct_server.endpoint(""),
        .explicit_region = "us-east-1",
        .explicit_credentials = test_creds_no_token,
        .env = .disabled,
    }));
    try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
}

test "auto mode falls back from unreachable auto-detected Lambda Extension to direct SigV4" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Case 1: closed loopback port (TCP connection refused)
    {
        const closed_port = try allocateClosedLoopbackPort();
        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{closed_port});

        var direct_server: MockServer = undefined;
        try direct_server.start(.{ .json_200 = "{\"SecretString\":\"fallback-secret-refused\"}" });
        defer direct_server.stop();

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", test_creds_with_token.session_token);
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);
        try env_map.put("AWS_ACCESS_KEY_ID", test_creds_with_token.access_key_id);
        try env_map.put("AWS_SECRET_ACCESS_KEY", test_creds_with_token.secret_access_key);
        try env_map.put("AWS_REGION", "us-west-2");

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = "prod/fallback",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .env = .{ .map = &env_map },
        });
        try testing.expectEqualStrings("fallback-secret-refused", secret);

        const reqs = direct_server.snapshotRequests();
        try testing.expectEqual(@as(usize, 1), reqs.len);
        try verifyRecordedSigV4(testing.allocator, reqs[0], "us-west-2", test_creds_with_token);
    }

    // Case 2: Lambda socket accepts and immediately closes before sending HTTP head
    {
        var lambda_server: MockServer = undefined;
        try lambda_server.start(.close_before_head);
        defer lambda_server.stop();
        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{lambda_server.port()});

        var direct_server: MockServer = undefined;
        try direct_server.start(.{ .json_200 = "{\"SecretString\":\"fallback-secret-reset\"}" });
        defer direct_server.stop();

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", test_creds_with_token.session_token);
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = "prod/fallback-reset",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_with_token,
            .env = .{ .map = &env_map },
        });
        try testing.expectEqualStrings("fallback-secret-reset", secret);
        try testing.expectEqual(@as(usize, 1), direct_server.requestCount());
    }

    // Case 3: Auto-detected Lambda fails pre-head, but direct credentials are NOT resolvable -> TransportFailed
    {
        const closed_port = try allocateClosedLoopbackPort();
        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{closed_port});

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "lambda-only-token");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);
        try env_map.put("AWS_REGION", "us-east-1");

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        try testing.expectError(error.TransportFailed, t.fetchSecret(arena, .{
            .secret_id = "prod/no-direct-creds",
            .mode = .auto,
            .env = .{ .map = &env_map },
        }));
    }
}

test "auto mode fails closed when auto-detected Lambda returns HTTP 4xx/5xx, malformed 200, or truncated body" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var direct_server: MockServer = undefined;
    try direct_server.start(.{ .json_200 = "{\"SecretString\":\"must-not-be-reached\"}" });
    defer direct_server.stop();

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    // HTTP 403 and 500
    for ([_]http.Status{ .forbidden, .internal_server_error }) |status| {
        var lambda_server: MockServer = undefined;
        try lambda_server.start(.{ .http_status = status });
        defer lambda_server.stop();

        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{lambda_server.port()});

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "lambda-token");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);

        try testing.expectError(error.HttpError, t.fetchSecret(arena, .{
            .secret_id = "prod/secret",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .{ .map = &env_map },
        }));
        try testing.expectEqual(@as(usize, 1), lambda_server.requestCount());
        try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
    }

    // Malformed HTTP 200 JSON payload
    {
        var lambda_server: MockServer = undefined;
        try lambda_server.start(.{ .json_200 = "not-json" });
        defer lambda_server.stop();

        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{lambda_server.port()});

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "lambda-token");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);

        try testing.expectError(error.InvalidSecretResponse, t.fetchSecret(arena, .{
            .secret_id = "prod/secret",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .{ .map = &env_map },
        }));
        try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
    }

    // Post-head truncated body (HTTP 200 head arrived, connection closed mid-body -> no fallback)
    {
        var lambda_server: MockServer = undefined;
        try lambda_server.start(.truncated_body);
        defer lambda_server.stop();

        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{lambda_server.port()});

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "lambda-token");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);

        try testing.expectError(error.TransportFailed, t.fetchSecret(arena, .{
            .secret_id = "prod/secret",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .{ .map = &env_map },
        }));
        try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
    }
}

test "auto mode uses direct SigV4 when Lambda environment is not detected" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var direct_server: MockServer = undefined;
    try direct_server.start(.{ .json_200 = "{\"SecretString\":\"direct-auto-secret\"}" });
    defer direct_server.stop();

    // Even with AWS_LAMBDA_FUNCTION_NAME set, missing session token means Lambda is not detected.
    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    try env_map.put("AWS_LAMBDA_FUNCTION_NAME", "my-fn");

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    const secret = try t.fetchSecret(arena, .{
        .secret_id = "prod/direct-auto",
        .mode = .auto,
        .explicit_direct_endpoint = direct_server.endpoint(""),
        .explicit_region = "us-east-1",
        .explicit_credentials = test_creds_no_token,
        .env = .{ .map = &env_map },
    });
    try testing.expectEqualStrings("direct-auto-secret", secret);
    try testing.expectEqual(@as(usize, 1), direct_server.requestCount());
}

test "per-request timeout cancels stalled exchange cleanly with zero leaks" {
    for ([_]MockServer.Behavior{ .silent_head, .silent_body }) |behavior| {
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        var server: MockServer = undefined;
        try server.start(behavior);
        defer server.stop();

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromMilliseconds(200));
        defer t.deinit();

        try testing.expectError(error.Timeout, t.fetchSecret(arena, .{
            .secret_id = "prod/stalled",
            .mode = .direct,
            .explicit_direct_endpoint = server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .disabled,
        }));
        try testing.expectEqual(@as(usize, 1), server.requestCount());
    }

    // Auto-detected Lambda timing out returns Timeout and does NOT fall back to direct
    {
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        var lambda_server: MockServer = undefined;
        try lambda_server.start(.silent_head);
        defer lambda_server.stop();

        var direct_server: MockServer = undefined;
        try direct_server.start(.{ .json_200 = "{\"SecretString\":\"must-not-fallback-on-timeout\"}" });
        defer direct_server.stop();

        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{lambda_server.port()});

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "lambda-token");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromMilliseconds(200));
        defer t.deinit();

        try testing.expectError(error.Timeout, t.fetchSecret(arena, .{
            .secret_id = "prod/stalled-lambda",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .{ .map = &env_map },
        }));
        try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
    }
}

test "oversized response body exceeding 1 MiB returns ResponseTooLarge while exact 1 MiB succeeds" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    // 1. Oversized Content-Length (1 byte over cap)
    {
        var server: MockServer = undefined;
        try server.start(.{ .oversized_content_length = transport.max_response_body_bytes + 1 });
        defer server.stop();

        try testing.expectError(error.ResponseTooLarge, t.fetchSecret(arena, .{
            .secret_id = "prod/huge-cl",
            .mode = .lambda_extension,
            .explicit_lambda_endpoint = server.endpoint(""),
            .lambda_session_token = "tok",
            .env = .disabled,
        }));
    }

    // 2. Oversized chunked response (no Content-Length header)
    {
        var server: MockServer = undefined;
        try server.start(.{ .oversized_chunked = transport.max_response_body_bytes + 64 });
        defer server.stop();

        try testing.expectError(error.ResponseTooLarge, t.fetchSecret(arena, .{
            .secret_id = "prod/huge-chunked",
            .mode = .direct,
            .explicit_direct_endpoint = server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .disabled,
        }));
    }

    // 3. Exact 1 MiB valid JSON response succeeds
    {
        const prefix = "{\"SecretString\":\"";
        const suffix = "\"}";
        const body = try arena.alloc(u8, transport.max_response_body_bytes);
        const value_len = transport.max_response_body_bytes - prefix.len - suffix.len;
        @memcpy(body[0..prefix.len], prefix);
        @memset(body[prefix.len .. prefix.len + value_len], 'k');
        @memcpy(body[prefix.len + value_len ..], suffix);

        var server: MockServer = undefined;
        try server.start(.{ .json_200 = body });
        defer server.stop();

        const secret = try t.fetchSecret(arena, .{
            .secret_id = "prod/exact-1mib",
            .mode = .lambda_extension,
            .explicit_lambda_endpoint = server.endpoint(""),
            .lambda_session_token = "tok",
            .env = .disabled,
        });
        try testing.expectEqual(value_len, secret.len);
        try testing.expectEqual(@as(u8, 'k'), secret[0]);
        try testing.expectEqual(@as(u8, 'k'), secret[secret.len - 1]);
    }
}

const ConcurrentTaskResult = struct {
    err: ?HttpTransport.FetchError = null,
    matched: bool = false,
};

fn runConcurrentFetch(
    t: *HttpTransport,
    endpoint: []const u8,
    index: usize,
    use_lambda: bool,
    out: *ConcurrentTaskResult,
) void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var id_buf: [64]u8 = undefined;
    const secret_id = std.mem.print(&id_buf, "concurrent-secret-{d}", .{index}) catch unreachable;
    var expected_buf: [80]u8 = undefined;
    const expected = std.mem.print(&expected_buf, "secret:{s}", .{secret_id}) catch unreachable;

    const req: HttpTransport.FetchRequest = if (use_lambda) .{
        .secret_id = secret_id,
        .mode = .lambda_extension,
        .explicit_lambda_endpoint = endpoint,
        .lambda_session_token = "shared-lambda-token",
        .env = .disabled,
    } else .{
        .secret_id = secret_id,
        .mode = .direct,
        .explicit_direct_endpoint = endpoint,
        .explicit_region = "us-east-1",
        .explicit_credentials = test_creds_with_token,
        .env = .disabled,
    };

    const actual = t.fetchSecret(arena, req) catch |err| {
        out.err = err;
        return;
    };
    out.matched = std.mem.eql(u8, expected, actual);
}

test "concurrent fetchSecret calls share one HttpTransport safely without races or leaks" {
    var lambda_server: MockServer = undefined;
    try lambda_server.start(.echo_secret_id);
    defer lambda_server.stop();

    var direct_server: MockServer = undefined;
    try direct_server.start(.echo_secret_id);
    defer direct_server.stop();

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    const worker_count = 16;
    var results: [worker_count]ConcurrentTaskResult = @splat(.{});
    var futures: [worker_count]?Io.Future(void) = @splat(null);
    defer {
        for (&futures) |*maybe_f| {
            if (maybe_f.*) |*f| f.cancel(testing.io);
        }
    }

    const lambda_ep = lambda_server.endpoint("");
    const direct_ep = direct_server.endpoint("");
    for (0..worker_count) |i| {
        const use_lambda = (i % 2 == 0);
        const ep = if (use_lambda) lambda_ep else direct_ep;
        futures[i] = try testing.io.concurrent(runConcurrentFetch, .{ t, ep, i, use_lambda, &results[i] });
    }

    for (&futures) |*maybe_f| {
        if (maybe_f.*) |*f| {
            f.await(testing.io);
            maybe_f.* = null;
        }
    }

    for (results) |res| {
        try testing.expectEqual(@as(?HttpTransport.FetchError, null), res.err);
        try testing.expect(res.matched);
    }
    try testing.expectEqual(@as(usize, worker_count / 2), lambda_server.requestCount());
    try testing.expectEqual(@as(usize, worker_count / 2), direct_server.requestCount());
}

/// Loopback server that drains one HTTP request head per connection and writes `raw` verbatim.
const RawResponseServer = struct {
    listener: Io.net.Server,
    raw: []const u8,
    close_immediately: bool = false,
    hits: std.atomic.Value(usize) = .init(0),
    serving: ?Io.Future(void) = null,

    fn start(s: *RawResponseServer, raw: []const u8, close_immediately: bool) anyerror!void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        s.* = .{
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .raw = raw,
            .close_immediately = close_immediately,
        };
        errdefer s.listener.deinit(testing.io);
        s.serving = try testing.io.concurrent(serve, .{s});
    }

    fn stop(s: *RawResponseServer) void {
        if (s.serving) |*f| f.cancel(testing.io);
        s.listener.deinit(testing.io);
    }

    fn port(s: *const RawResponseServer) u16 {
        return s.listener.socket.address.getPort();
    }

    fn serve(s: *RawResponseServer) void {
        var group: Io.Group = .init;
        defer group.cancel(testing.io);
        while (true) {
            const stream = s.listener.accept(testing.io) catch return;
            group.concurrent(testing.io, serveConnection, .{ s, stream }) catch {
                stream.close(testing.io);
                return;
            };
        }
    }

    fn serveConnection(s: *RawResponseServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(testing.io);
        var rb: [8192]u8 = undefined;
        var wb: [4096]u8 = undefined;
        var r = stream.reader(testing.io, &rb);
        var w = stream.writer(testing.io, &wb);
        var server = http.Server.init(&r.interface, &w.interface);
        _ = server.receiveHead() catch return;
        _ = s.hits.fetchAdd(1, .release);
        w.interface.writeAll(s.raw) catch return;
        w.interface.flush() catch return;
        if (!s.close_immediately) {
            // Wait for the client to close so response bytes are not lost to a reset.
            _ = r.interface.discardRemaining() catch return;
        }
    }
};

fn expectAutoLambdaRawResponseFailsClosed(
    raw: []const u8,
    close_immediately: bool,
    expected_err: HttpTransport.FetchError,
) anyerror!void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();

    var lambda_server: RawResponseServer = undefined;
    try lambda_server.start(raw, close_immediately);
    defer lambda_server.stop();

    var direct_server: MockServer = undefined;
    try direct_server.start(.{ .json_200 = "{\"SecretString\":\"must-not-be-reached\"}" });
    defer direct_server.stop();

    var port_buf: [16]u8 = undefined;
    const port_str = try std.mem.print(&port_buf, "{d}", .{lambda_server.port()});

    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    try env_map.put("AWS_SESSION_TOKEN", "lambda-token");
    try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    try testing.expectError(expected_err, t.fetchSecret(arena_state.allocator(), .{
        .secret_id = "prod/secret",
        .mode = .auto,
        .explicit_direct_endpoint = direct_server.endpoint(""),
        .explicit_region = "us-east-1",
        .explicit_credentials = test_creds_no_token,
        .env = .{ .map = &env_map },
    }));
    try testing.expectEqual(@as(usize, 1), lambda_server.hits.load(.acquire));
    try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
}

test "auto mode fails closed on Lambda response-head size, encoding, transfer-coding, and framing errors" {
    // 403 with > 8 KiB headers (HttpHeadersOversize) -> HttpError, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nx-detail: " ++ @as([9000]u8, @splat('d')) ++ "\r\n\r\n",
        false,
        error.HttpError,
    );

    // 503 with unsupported transfer-encoding -> HttpError, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "HTTP/1.1 503 Service Unavailable\r\ntransfer-encoding: foo, chunked\r\n\r\n0\r\n\r\n",
        false,
        error.HttpError,
    );

    // 403 with unsupported content-encoding -> HttpError, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "HTTP/1.1 403 Forbidden\r\ncontent-encoding: br\r\ncontent-length: 0\r\n\r\n",
        false,
        error.HttpError,
    );

    // 200 with > 8 KiB headers -> TransportFailed, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nx-detail: " ++ @as([9000]u8, @splat('d')) ++ "\r\n\r\n{}",
        false,
        error.TransportFailed,
    );

    // 200 with unsupported transfer-encoding -> TransportFailed, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "HTTP/1.1 200 OK\r\ntransfer-encoding: foo, chunked\r\n\r\n0\r\n\r\n",
        false,
        error.TransportFailed,
    );

    // 200 with unsupported content-encoding -> InvalidSecretResponse, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "HTTP/1.1 200 OK\r\ncontent-encoding: br\r\ncontent-length: 2\r\n\r\n{}",
        false,
        error.InvalidSecretResponse,
    );

    // Truncated response head after bytes arrived -> TransportFailed, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "HTTP/1.1 500 Internal Server Error\r\n",
        true,
        error.TransportFailed,
    );

    // Non-HTTP response bytes -> TransportFailed, no fallback
    try expectAutoLambdaRawResponseFailsClosed(
        "NOT-HTTP\r\n\r\n",
        false,
        error.TransportFailed,
    );
}

const CanceledFetchTask = struct {
    transport: *HttpTransport,
    direct_endpoint: []const u8,
    env: aws_config.EnvLookup,
    result: HttpTransport.FetchError!void = {},
    after_fetch_cancel: Io.Cancelable!void = {},

    fn run(task: *CanceledFetchTask) void {
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        _ = task.transport.fetchSecret(arena_state.allocator(), .{
            .secret_id = "prod/canceled-auto",
            .mode = .auto,
            .explicit_direct_endpoint = task.direct_endpoint,
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = task.env,
        }) catch |err| {
            task.result = err;
            task.after_fetch_cancel = testing.io.checkCancel();
            return;
        };
        task.after_fetch_cancel = testing.io.checkCancel();
    }
};

test "canceling stalled auto-mode Lambda fetch fails closed without falling back to direct" {
    for ([_]?Io.Duration{ null, .fromSeconds(10) }) |timeout| {
        var lambda_server: MockServer = undefined;
        try lambda_server.start(.silent_head);
        defer lambda_server.stop();

        var direct_server: MockServer = undefined;
        try direct_server.start(.{ .json_200 = "{\"SecretString\":\"must-not-be-reached\"}" });
        defer direct_server.stop();

        var port_buf: [16]u8 = undefined;
        const port_str = try std.mem.print(&port_buf, "{d}", .{lambda_server.port()});

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "lambda-token");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", port_str);

        const t = try HttpTransport.init(testing.allocator, testing.io, timeout);
        defer t.deinit();

        var task: CanceledFetchTask = .{
            .transport = t,
            .direct_endpoint = direct_server.endpoint(""),
            .env = .{ .map = &env_map },
        };
        var future = try testing.io.concurrent(CanceledFetchTask.run, .{&task});
        errdefer future.cancel(testing.io);
        try lambda_server.received.wait(testing.io);
        future.cancel(testing.io);

        try testing.expectError(error.TransportFailed, task.result);
        try testing.expectError(error.Canceled, task.after_fetch_cancel);
        try testing.expectEqual(@as(usize, 1), lambda_server.requestCount());
        try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
    }
}

/// Loopback server that writes a raw response immediately (or after reading 1 byte)
/// and closes the connection without reading the rest of the HTTP request.
const EarlyRejectServer = struct {
    listener: Io.net.Server,
    raw: []const u8,
    wait_first_byte: bool,
    serving: ?Io.Future(void) = null,

    fn start(s: *EarlyRejectServer, raw: []const u8, wait_first_byte: bool) anyerror!void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        s.* = .{
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .raw = raw,
            .wait_first_byte = wait_first_byte,
        };
        errdefer s.listener.deinit(testing.io);
        s.serving = try testing.io.concurrent(serve, .{s});
    }

    fn stop(s: *EarlyRejectServer) void {
        if (s.serving) |*f| f.cancel(testing.io);
        s.listener.deinit(testing.io);
    }

    fn port(s: *const EarlyRejectServer) u16 {
        return s.listener.socket.address.getPort();
    }

    fn serve(s: *EarlyRejectServer) void {
        var group: Io.Group = .init;
        defer group.cancel(testing.io);
        while (true) {
            const stream = s.listener.accept(testing.io) catch return;
            group.concurrent(testing.io, serveConnection, .{ s, stream }) catch {
                stream.close(testing.io);
                return;
            };
        }
    }

    fn serveConnection(s: *EarlyRejectServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(testing.io);
        if (s.wait_first_byte) {
            var rb: [1]u8 = undefined;
            var r = stream.reader(testing.io, &rb);
            _ = r.interface.takeByte() catch return;
        }
        var wb: [256]u8 = undefined;
        var w = stream.writer(testing.io, &wb);
        w.interface.writeAll(s.raw) catch return;
        w.interface.flush() catch return;
    }
};

test "auto mode fails closed when Lambda sends HTTP 503 early reject before reading full request" {
    const raw_503 = "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    for ([_]usize{ 12, 1200, 4000, 16 << 20 }) |token_len| {
        for ([_]bool{ false, true }) |wait_first_byte| {
            var lambda: EarlyRejectServer = undefined;
            try lambda.start(raw_503, wait_first_byte);
            defer lambda.stop();

            var direct: MockServer = undefined;
            try direct.start(.{ .json_200 = "{\"SecretString\":\"must-not-be-reached\"}" });
            defer direct.stop();

            var port_buf: [16]u8 = undefined;
            var env_map: std.process.Environ.Map = .init(testing.allocator);
            defer env_map.deinit();
            const token = try testing.allocator.alloc(u8, token_len);
            defer testing.allocator.free(token);
            @memset(token, 't');
            try env_map.put("AWS_SESSION_TOKEN", token);
            try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", try std.mem.print(&port_buf, "{d}", .{lambda.port()}));

            const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
            defer t.deinit();

            const iterations: usize = if (token_len > 1 << 20) 3 else 50;
            for (0..iterations) |_| {
                var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
                defer arena_state.deinit();
                try testing.expectError(error.HttpError, t.fetchSecret(arena_state.allocator(), .{
                    .secret_id = "prod/secret",
                    .mode = .auto,
                    .explicit_direct_endpoint = direct.endpoint(""),
                    .explicit_region = "us-east-1",
                    .explicit_credentials = test_creds_no_token,
                    .env = .{ .map = &env_map },
                }));
            }
            try testing.expectEqual(@as(usize, 0), direct.requestCount());
        }
    }
}

fn expectAutoLambdaEarlyRejectFailsClosed(
    raw: []const u8,
    token_len: usize,
    expected_err: HttpTransport.FetchError,
) anyerror!void {
    var lambda: EarlyRejectServer = undefined;
    try lambda.start(raw, false);
    defer lambda.stop();

    var direct: MockServer = undefined;
    try direct.start(.{ .json_200 = "{\"SecretString\":\"must-not-be-reached\"}" });
    defer direct.stop();

    var port_buf: [16]u8 = undefined;
    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    const token = try testing.allocator.alloc(u8, token_len);
    defer testing.allocator.free(token);
    @memset(token, 't');
    try env_map.put("AWS_SESSION_TOKEN", token);
    try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", try std.mem.print(&port_buf, "{d}", .{lambda.port()}));

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    try testing.expectError(expected_err, t.fetchSecret(arena_state.allocator(), .{
        .secret_id = "prod/secret",
        .mode = .auto,
        .explicit_direct_endpoint = direct.endpoint(""),
        .explicit_region = "us-east-1",
        .explicit_credentials = test_creds_no_token,
        .env = .{ .map = &env_map },
    }));
    try testing.expectEqual(@as(usize, 0), direct.requestCount());
}

test "auto mode fails closed on early Lambda 403, oversize 431, truncated head, early 200, and non-HTTP bytes" {
    // 403 without connection: close header (must not reuse broken connection)
    try expectAutoLambdaEarlyRejectFailsClosed(
        "HTTP/1.1 403 Forbidden\r\ncontent-length: 12\r\n\r\naccessdenied",
        16 << 20,
        error.HttpError,
    );

    // 431 with > 8 KiB headers -> HttpError, no fallback
    try expectAutoLambdaEarlyRejectFailsClosed(
        "HTTP/1.1 431 Request Header Fields Too Large\r\ncontent-length: 0\r\nx-detail: " ++
            @as([9000]u8, @splat('d')) ++ "\r\n\r\n",
        16 << 20,
        error.HttpError,
    );

    // Truncated response head -> TransportFailed, no fallback
    try expectAutoLambdaEarlyRejectFailsClosed(
        "HTTP/1.1 503 Service Unavailable\r\n",
        16 << 20,
        error.TransportFailed,
    );

    // Early 200 OK sent before request write finishes -> fail closed (TransportFailed), no fallback
    try expectAutoLambdaEarlyRejectFailsClosed(
        "HTTP/1.1 200 OK\r\ncontent-length: 22\r\n\r\n{\"SecretString\":\"bad\"}",
        16 << 20,
        error.TransportFailed,
    );

    // Non-HTTP garbage bytes -> TransportFailed, no fallback
    try expectAutoLambdaEarlyRejectFailsClosed(
        "NOT-HTTP\r\n\r\n",
        16 << 20,
        error.TransportFailed,
    );
}

test "auto mode still falls back to direct SigV4 when Lambda closes before head during large-token send" {
    for ([_]usize{ 4000, 16 << 20 }) |token_len| {
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();

        var lambda_server: MockServer = undefined;
        try lambda_server.start(.close_before_head);
        defer lambda_server.stop();

        var direct_server: MockServer = undefined;
        try direct_server.start(.{ .json_200 = "{\"SecretString\":\"fallback-large-token-ok\"}" });
        defer direct_server.stop();

        var port_buf: [16]u8 = undefined;
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        const token = try testing.allocator.alloc(u8, token_len);
        defer testing.allocator.free(token);
        @memset(token, 't');
        try env_map.put("AWS_SESSION_TOKEN", token);
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", try std.mem.print(&port_buf, "{d}", .{lambda_server.port()}));

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const secret = try t.fetchSecret(arena_state.allocator(), .{
            .secret_id = "prod/fallback-large-token",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .{ .map = &env_map },
        });
        try testing.expectEqualStrings("fallback-large-token-ok", secret);
        try testing.expectEqual(@as(usize, 1), direct_server.requestCount());
    }
}

test "direct mode surfaces HttpError when server sends HTTP 503 early reject on large POST body" {
    var server: EarlyRejectServer = undefined;
    try server.start("HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n", false);
    defer server.stop();

    var endpoint_buf: [64]u8 = undefined;
    const endpoint = try std.mem.print(&endpoint_buf, "http://127.0.0.1:{d}", .{server.port()});

    const large_secret_id = try testing.allocator.alloc(u8, 16 << 20);
    defer testing.allocator.free(large_secret_id);
    @memset(large_secret_id, 's');

    const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
    defer t.deinit();

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    try testing.expectError(error.HttpError, t.fetchSecret(arena_state.allocator(), .{
        .secret_id = large_secret_id,
        .mode = .direct,
        .explicit_direct_endpoint = endpoint,
        .explicit_region = "us-east-1",
        .explicit_credentials = test_creds_no_token,
        .env = .disabled,
    }));
}

/// Loopback server that answers one request per connection with a complete HTTP/1.1 200
/// response without `Connection: close`, then immediately closes the socket (allowed by
/// RFC 9112 section 9.5). This leaves idle connections in `HttpTransport`'s pool stale.
const OneShotKeepAliveServer = struct {
    listener: Io.net.Server,
    body: []const u8,
    serving: ?Io.Future(void) = null,

    fn start(s: *OneShotKeepAliveServer, body: []const u8) anyerror!void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        s.* = .{
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .body = body,
        };
        errdefer s.listener.deinit(testing.io);
        s.serving = try testing.io.concurrent(serve, .{s});
    }

    fn stop(s: *OneShotKeepAliveServer) void {
        if (s.serving) |*f| f.cancel(testing.io);
        s.listener.deinit(testing.io);
    }

    fn port(s: *const OneShotKeepAliveServer) u16 {
        return s.listener.socket.address.getPort();
    }

    fn serve(s: *OneShotKeepAliveServer) void {
        var group: Io.Group = .init;
        defer group.cancel(testing.io);
        while (true) {
            const stream = s.listener.accept(testing.io) catch return;
            group.concurrent(testing.io, serveConnection, .{ s, stream }) catch {
                stream.close(testing.io);
                return;
            };
        }
    }

    fn serveConnection(s: *OneShotKeepAliveServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(testing.io);
        var rb: [8192]u8 = undefined;
        var wb: [512]u8 = undefined;
        var r = stream.reader(testing.io, &rb);
        var w = stream.writer(testing.io, &wb);
        var server = http.Server.init(&r.interface, &w.interface);
        var request = server.receiveHead() catch return;
        if (request.head.content_length != null or request.head.transfer_encoding != .none) {
            var transfer: [1024]u8 = undefined;
            const body_reader = request.readerExpectContinue(&transfer) catch return;
            _ = body_reader.discardRemaining() catch return;
        }
        w.interface.print("HTTP/1.1 200 OK\r\ncontent-length: {d}\r\n\r\n{s}", .{ s.body.len, s.body }) catch return;
        w.interface.flush() catch return;
    }
};

const StalePoolWorker = struct {
    fn run(
        t: *HttpTransport,
        req: HttpTransport.FetchRequest,
        expected_value: []const u8,
        calls: usize,
        failures: *std.atomic.Value(usize),
    ) Io.Cancelable!void {
        for (0..calls) |_| {
            var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena_state.deinit();
            const val = t.fetchSecret(arena_state.allocator(), req) catch {
                _ = failures.fetchAdd(1, .monotonic);
                continue;
            };
            if (!std.mem.eql(u8, expected_value, val)) {
                _ = failures.fetchAdd(1, .monotonic);
            }
        }
    }
};

test "concurrent fetches survive stale pooled connections without spurious errors or auto fallback" {
    var server: OneShotKeepAliveServer = undefined;
    try server.start("{\"SecretString\":\"from-one-shot\"}");
    defer server.stop();

    var ep_buf: [64]u8 = undefined;
    const endpoint = try std.mem.print(&ep_buf, "http://127.0.0.1:{d}", .{server.port()});

    // 1. Explicit Lambda Extension mode: sequential (1 worker) and concurrent (16 workers).
    for ([_]usize{ 1, 16 }) |workers| {
        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const req: HttpTransport.FetchRequest = .{
            .secret_id = "prod/secret",
            .mode = .lambda_extension,
            .explicit_lambda_endpoint = endpoint,
            .lambda_session_token = "tok",
            .env = .disabled,
        };
        var failures: std.atomic.Value(usize) = .init(0);
        var group: Io.Group = .init;
        defer group.cancel(testing.io);
        for (0..workers) |_| {
            try group.concurrent(testing.io, StalePoolWorker.run, .{ t, req, "from-one-shot", 100, &failures });
        }
        try group.await(testing.io);
        try testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
    }

    // 2. Auto mode with healthy Lambda Extension closing idle connections must never fall back to direct.
    {
        var direct_server: MockServer = undefined;
        try direct_server.start(.{ .json_200 = "{\"SecretString\":\"unwarranted-direct-fallback\"}" });
        defer direct_server.stop();

        var port_buf: [16]u8 = undefined;
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_SESSION_TOKEN", "lambda-token");
        try env_map.put("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", try std.mem.print(&port_buf, "{d}", .{server.port()}));

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        const req: HttpTransport.FetchRequest = .{
            .secret_id = "prod/secret",
            .mode = .auto,
            .explicit_direct_endpoint = direct_server.endpoint(""),
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .{ .map = &env_map },
        };
        var failures: std.atomic.Value(usize) = .init(0);
        var group: Io.Group = .init;
        defer group.cancel(testing.io);
        for (0..16) |_| {
            try group.concurrent(testing.io, StalePoolWorker.run, .{ t, req, "from-one-shot", 50, &failures });
        }
        try group.await(testing.io);
        try testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
        try testing.expectEqual(@as(usize, 0), direct_server.requestCount());
    }

    // 3. Direct SigV4 mode under concurrency with stale pooled connections (with timeout = null).
    {
        const t = try HttpTransport.init(testing.allocator, testing.io, null);
        defer t.deinit();

        const req: HttpTransport.FetchRequest = .{
            .secret_id = "prod/secret",
            .mode = .direct,
            .explicit_direct_endpoint = endpoint,
            .explicit_region = "us-east-1",
            .explicit_credentials = test_creds_no_token,
            .env = .disabled,
        };
        var failures: std.atomic.Value(usize) = .init(0);
        var group: Io.Group = .init;
        defer group.cancel(testing.io);
        for (0..16) |_| {
            try group.concurrent(testing.io, StalePoolWorker.run, .{ t, req, "from-one-shot", 50, &failures });
        }
        try group.await(testing.io);
        try testing.expectEqual(@as(usize, 0), failures.load(.monotonic));
    }
}

test "keep-alive pooling reuses one socket sequentially and fresh close_before_head does not retry" {
    const CountingServer = struct {
        listener: Io.net.Server,
        close_before_head: bool,
        accepts: std.atomic.Value(usize) = .init(0),
        serving: ?Io.Future(void) = null,

        fn start(s: *@This(), close_before_head: bool) anyerror!void {
            const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
            s.* = .{
                .listener = try address.listen(testing.io, .{ .reuse_address = true }),
                .close_before_head = close_before_head,
            };
            errdefer s.listener.deinit(testing.io);
            s.serving = try testing.io.concurrent(serve, .{s});
        }

        fn stop(s: *@This()) void {
            if (s.serving) |*f| f.cancel(testing.io);
            s.listener.deinit(testing.io);
        }

        fn serve(s: *@This()) void {
            var group: Io.Group = .init;
            defer group.cancel(testing.io);
            while (true) {
                const stream = s.listener.accept(testing.io) catch return;
                _ = s.accepts.fetchAdd(1, .acq_rel);
                group.concurrent(testing.io, serveConnection, .{ s, stream }) catch {
                    stream.close(testing.io);
                    return;
                };
            }
        }

        fn serveConnection(s: *@This(), stream: Io.net.Stream) Io.Cancelable!void {
            defer stream.close(testing.io);
            if (s.close_before_head) return;
            var rb: [8192]u8 = undefined;
            var wb: [512]u8 = undefined;
            var r = stream.reader(testing.io, &rb);
            var w = stream.writer(testing.io, &wb);
            var server = http.Server.init(&r.interface, &w.interface);
            while (server.reader.state == .ready) {
                var request = server.receiveHead() catch return;
                request.respond("{\"SecretString\":\"pooled-ok\"}", .{}) catch return;
            }
        }
    };

    // 1. Sequential calls reuse a single pooled keep-alive connection.
    {
        var server: CountingServer = undefined;
        try server.start(false);
        defer server.stop();

        var ep_buf: [64]u8 = undefined;
        const endpoint = try std.mem.print(&ep_buf, "http://127.0.0.1:{d}", .{server.listener.socket.address.getPort()});

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        for (0..5) |_| {
            var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena_state.deinit();
            const val = try t.fetchSecret(arena_state.allocator(), .{
                .secret_id = "prod/pooled",
                .mode = .lambda_extension,
                .explicit_lambda_endpoint = endpoint,
                .lambda_session_token = "tok",
                .env = .disabled,
            });
            try testing.expectEqualStrings("pooled-ok", val);
        }
        try testing.expectEqual(@as(usize, 1), server.accepts.load(.acquire));
    }

    // 2. Fresh connection closed before head on an unused pool makes only 1 attempt (no retry).
    {
        var server: CountingServer = undefined;
        try server.start(true);
        defer server.stop();

        var ep_buf: [64]u8 = undefined;
        const endpoint = try std.mem.print(&ep_buf, "http://127.0.0.1:{d}", .{server.listener.socket.address.getPort()});

        const t = try HttpTransport.init(testing.allocator, testing.io, .fromSeconds(10));
        defer t.deinit();

        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        try testing.expectError(error.TransportFailed, t.fetchSecret(arena_state.allocator(), .{
            .secret_id = "prod/fresh-close",
            .mode = .lambda_extension,
            .explicit_lambda_endpoint = endpoint,
            .lambda_session_token = "tok",
            .env = .disabled,
        }));
        try testing.expectEqual(@as(usize, 1), server.accepts.load(.acquire));
    }
}

const PendingCancelDirectIniTask = struct {
    transport: *HttpTransport,
    direct_endpoint: []const u8,
    env: aws_config.EnvLookup,
    ready: Io.Event = .unset,
    gate: Io.Event = .unset,
    result: HttpTransport.FetchError!void = {},
    after_fetch_cancel: Io.Cancelable!void = {},

    fn run(task: *PendingCancelDirectIniTask) void {
        task.ready.set(testing.io);
        task.gate.wait(testing.io) catch |err| switch (err) {
            error.Canceled => testing.io.recancel(),
        };

        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        _ = task.transport.fetchSecret(arena_state.allocator(), .{
            .secret_id = "prod/pending-cancel-ini",
            .mode = .direct,
            .explicit_direct_endpoint = task.direct_endpoint,
            .env = task.env,
        }) catch |err| {
            task.result = err;
            task.after_fetch_cancel = testing.io.checkCancel();
            return;
        };
        task.after_fetch_cancel = testing.io.checkCancel();
    }
};

fn runDirectFetchWithPendingCancel(
    timeout: ?Io.Duration,
    direct_endpoint: []const u8,
    env: aws_config.EnvLookup,
    expected_err: HttpTransport.FetchError,
) anyerror!void {
    const t = try HttpTransport.init(testing.allocator, testing.io, timeout);
    defer t.deinit();

    var task: PendingCancelDirectIniTask = .{
        .transport = t,
        .direct_endpoint = direct_endpoint,
        .env = env,
    };
    var future = try testing.io.concurrent(PendingCancelDirectIniTask.run, .{&task});
    errdefer future.cancel(testing.io);
    try task.ready.wait(testing.io);
    future.cancel(testing.io);

    try testing.expectError(expected_err, task.result);
    try testing.expectError(error.Canceled, task.after_fetch_cancel);
}

test "pending caller cancel survives AWS INI config and credentials resolution in direct mode" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "config_valid",
        .data =
        \\[default]
        \\region = us-east-1
        \\
        ,
    });
    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "config_no_region",
        .data =
        \\[default]
        \\output = json
        \\
        ,
    });
    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "creds_valid",
        .data =
        \\[default]
        \\aws_access_key_id = TESTKEYPENDING00001
        \\aws_secret_access_key = test-secret-pending-0000000000000001
        \\
        ,
    });
    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "creds_empty",
        .data =
        \\[default]
        \\
        ,
    });

    var path_arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer path_arena_state.deinit();
    const path_arena = path_arena_state.allocator();

    const valid_config = try std.Io.Dir.path.join(path_arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "config_valid" });
    const no_region_config = try std.Io.Dir.path.join(path_arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "config_no_region" });
    const valid_creds = try std.Io.Dir.path.join(path_arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "creds_valid" });
    const empty_creds = try std.Io.Dir.path.join(path_arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "creds_empty" });

    var server: MockServer = undefined;
    try server.start(.silent_head);
    defer server.stop();

    // 1. Valid config and credentials files: cancel survives INI reads and cancels the HTTP exchange.
    {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_CONFIG_FILE", valid_config);
        try env_map.put("AWS_SHARED_CREDENTIALS_FILE", valid_creds);

        for ([_]?Io.Duration{ null, .fromSeconds(10) }) |timeout| {
            try runDirectFetchWithPendingCancel(
                timeout,
                server.endpoint(""),
                .{ .map = &env_map },
                error.TransportFailed,
            );
        }
    }

    // 2. Config file lacking a region: returns MissingRegion (not InvalidConfig) with cancel still pending.
    {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_CONFIG_FILE", no_region_config);
        try env_map.put("AWS_SHARED_CREDENTIALS_FILE", valid_creds);

        try runDirectFetchWithPendingCancel(
            .fromSeconds(10),
            server.endpoint(""),
            .{ .map = &env_map },
            error.MissingRegion,
        );
    }

    // 3. Credentials file lacking credentials: returns MissingCredentials (not InvalidConfig) with cancel still pending.
    {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("AWS_CONFIG_FILE", valid_config);
        try env_map.put("AWS_SHARED_CREDENTIALS_FILE", empty_creds);

        try runDirectFetchWithPendingCancel(
            .fromSeconds(10),
            server.endpoint(""),
            .{ .map = &env_map },
            error.MissingCredentials,
        );
    }
}
