const std = @import("std");
const testing = std.testing;
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

const root = @import("root.zig");
const Extension = root.Extension;
const Options = root.Options;
const Credentials = root.Credentials;

const test_creds: Credentials = .{
    .access_key_id = "TESTACCESSKEYID10001",
    .secret_access_key = "test-secret-access-key-10000000000000001",
};

const test_creds_with_token: Credentials = .{
    .access_key_id = "TESTACCESSKEYID10002",
    .secret_access_key = "test-secret-access-key-10000000000000002",
    .session_token = "test-session-token-10002",
};

const SecretEntry = struct {
    id: []const u8,
    response_json: []const u8,
};

/// Local loopback HTTP server bound to `127.0.0.1:0` for end-to-end `Extension` tests.
const SecretMockServer = struct {
    io: Io,
    listener: Io.net.Server,
    behavior: Behavior,
    serving: ?Io.Future(void) = null,
    mutex: Io.Mutex = .init,
    record_arena: std.heap.ArenaAllocator,
    requests: std.ArrayList(RecordedRequest) = .empty,
    endpoint_buf: [64]u8 = undefined,

    const Behavior = union(enum) {
        /// Looks up the requested secret ID in `entries` and returns HTTP 200 with its JSON
        /// response body, or HTTP 404 if not found.
        entries: []const SecretEntry,
        /// Echoes the requested secret ID as `{"SecretString":"secret:<id>"}`.
        echo_secret_id,
        /// Always returns the specified HTTP status code.
        http_status: http.Status,
    };

    const RecordedRequest = struct {
        method: http.Method,
        target: []const u8,
        secret_id: []const u8,
        authorization: ?[]const u8 = null,
        amz_target: ?[]const u8 = null,
        lambda_token: ?[]const u8 = null,
    };

    fn start(s: *SecretMockServer, behavior: Behavior) anyerror!void {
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

    fn stop(s: *SecretMockServer) void {
        if (s.serving) |*f| f.cancel(s.io);
        s.listener.deinit(s.io);
        s.record_arena.deinit();
    }

    fn endpoint(s: *SecretMockServer) []const u8 {
        const port = s.listener.socket.address.getPort();
        return std.mem.print(&s.endpoint_buf, "http://127.0.0.1:{d}", .{port}) catch unreachable;
    }

    fn requestCount(s: *SecretMockServer) usize {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.requests.items.len;
    }

    fn snapshotRequests(s: *SecretMockServer) []const RecordedRequest {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.requests.items;
    }

    fn serve(s: *SecretMockServer) void {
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

    fn serveConnection(s: *SecretMockServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(s.io);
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
        }
    }

    fn handle(s: *SecretMockServer, arena: Allocator, request: *http.Server.Request) anyerror!void {
        const method = request.head.method;
        const target = try arena.dupe(u8, request.head.target);
        var authorization: ?[]const u8 = null;
        var amz_target: ?[]const u8 = null;
        var lambda_token: ?[]const u8 = null;

        var it = request.iterateHeaders();
        while (it.next()) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "authorization")) {
                authorization = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-amz-target")) {
                amz_target = try arena.dupe(u8, h.value);
            } else if (std.ascii.eqlIgnoreCase(h.name, "x-aws-parameters-secrets-token")) {
                lambda_token = try arena.dupe(u8, h.value);
            }
        }

        var transfer: [4096]u8 = undefined;
        const body = try (try request.readerExpectContinue(&transfer)).allocRemaining(arena, .unlimited);

        const secret_id: []const u8 = if (method == .GET) blk: {
            const raw_q = std.mem.cutPrefix(u8, target, "/secretsmanager/get?secretId=") orelse "";
            const buf = try arena.dupe(u8, raw_q);
            break :blk std.Uri.percentDecodeInPlace(buf);
        } else blk: {
            const parsed = std.json.parseFromSlice(std.json.Value, arena, body, .{}) catch break :blk "";
            defer parsed.deinit();
            const obj = switch (parsed.value) {
                .object => |o| o,
                else => break :blk "",
            };
            const val = obj.get("SecretId") orelse break :blk "";
            break :blk switch (val) {
                .string => |str| try arena.dupe(u8, str),
                else => "",
            };
        };

        {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            const a = s.record_arena.allocator();
            try s.requests.append(a, .{
                .method = method,
                .target = try a.dupe(u8, target),
                .secret_id = try a.dupe(u8, secret_id),
                .authorization = if (authorization) |v| try a.dupe(u8, v) else null,
                .amz_target = if (amz_target) |v| try a.dupe(u8, v) else null,
                .lambda_token = if (lambda_token) |v| try a.dupe(u8, v) else null,
            });
        }

        switch (s.behavior) {
            .entries => |entries| {
                for (entries) |entry| {
                    if (std.mem.eql(u8, entry.id, secret_id)) {
                        try request.respond(entry.response_json, .{
                            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
                        });
                        return;
                    }
                }
                try request.respond("{\"__type\":\"ResourceNotFoundException\"}", .{ .status = .not_found });
            },
            .echo_secret_id => {
                const val = try arena.print("secret:{s}", .{secret_id});
                const PayloadObj = struct { SecretString: []const u8 };
                const resp_json = try std.json.Stringify.valueAlloc(arena, PayloadObj{ .SecretString = val }, .{});
                try request.respond(resp_json, .{
                    .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
                });
            },
            .http_status => |status| {
                try request.respond("{\"__type\":\"InternalServiceError\"}", .{ .status = status });
            },
        }
    }
};

/// Second plugin placed after `Extension.plugin()` in `Client.init` to observe the exact
/// `client.Options` populated by `Extension.plugin().configureClient`.
const OptionsObserver = struct {
    calls: usize = 0,
    api_key: []const u8 = "",
    tls: ?temporal.client.Options.Tls = null,
    arena: std.heap.ArenaAllocator,

    fn init() OptionsObserver {
        return .{ .arena = .init(testing.allocator) };
    }

    fn deinit(o: *OptionsObserver) void {
        o.arena.deinit();
    }

    fn plugin(o: *OptionsObserver) temporal.Plugin {
        return .{
            .name = "test-observer",
            .version = "0.0.1",
            .ptr = o,
            .configureClient = configureClient,
        };
    }

    fn configureClient(ptr: ?*anyopaque, _: Allocator, options: *temporal.client.Options) temporal.Plugin.ConfigureError!void {
        const o: *OptionsObserver = @ptrCast(@alignCast(ptr.?));
        const a = o.arena.allocator();
        o.calls += 1;
        o.api_key = try a.dupe(u8, options.api_key);
        o.tls = if (options.tls) |t| .{
            .server_root_ca_cert = try a.dupe(u8, t.server_root_ca_cert),
            .server_name = try a.dupe(u8, t.server_name),
            .client_cert = try a.dupe(u8, t.client_cert),
            .client_private_key = try a.dupe(u8, t.client_private_key),
            .server_root_ca_cert_path = try a.dupe(u8, t.server_root_ca_cert_path),
            .client_cert_path = try a.dupe(u8, t.client_cert_path),
            .client_private_key_path = try a.dupe(u8, t.client_private_key_path),
        } else null;
    }
};

test "root exports exact public facade and keeps internal submodules private" {
    try testing.expectEqualStrings("aws_secrets_manager", root.extension_name);
    try testing.expectEqualStrings("temporal-sdk-zig.aws-secrets-manager", root.plugin_name);
    try testing.expect(@hasDecl(root, "TransportMode"));
    try testing.expect(@hasDecl(root, "Credentials"));
    try testing.expect(@hasDecl(root, "Options"));
    try testing.expect(@hasDecl(root, "InitError"));
    try testing.expect(@hasDecl(root, "Extension"));
    try testing.expect(!@hasDecl(root, "sigv4"));
    try testing.expect(!@hasDecl(root, "aws_config"));
    try testing.expect(!@hasDecl(root, "payload"));
    try testing.expect(!@hasDecl(root, "transport"));
    try testing.expect(!@hasDecl(root, "extension"));
}

test "Extension.init validates timeout, endpoints, credentials, region, and lambda_session_token" {
    // Non-positive timeouts fail.
    try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
        .timeout = .zero,
    }));
    try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
        .timeout = .fromSeconds(-5),
    }));

    // Invalid endpoint URLs fail.
    const bad_endpoints = [_][]const u8{
        "ftp://example.com",
        "HTTPS://example.com",
        "HTTP://127.0.0.1:2773",
        "https://example.com?secretId=foo",
        "https://example.com#frag",
        "https://user:pass@example.com",
        "http://bad_host.example.com",
        "not-a-uri",
    };
    for (bad_endpoints) |bad_url| {
        try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
            .endpoint_url = bad_url,
        }));
        try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
            .lambda_extension_endpoint = bad_url,
        }));
    }

    // Empty or CR/LF credentials fail.
    const bad_creds = [_]Credentials{
        .{ .access_key_id = "", .secret_access_key = "secret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "" },
        .{ .access_key_id = "TEST\rKEY", .secret_access_key = "secret" },
        .{ .access_key_id = "TEST\nKEY", .secret_access_key = "secret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "sec\rret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "sec\nret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "secret", .session_token = "tok\r\nen" },
    };
    for (bad_creds) |creds| {
        try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
            .credentials = creds,
        }));
    }

    // CR/LF in region or lambda_session_token fails.
    try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
        .region = "us-east-1\r\n",
    }));
    try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
        .region = "us-east-1\n",
    }));
    try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
        .lambda_session_token = "tok\ren",
    }));
    try testing.expectError(error.InvalidOptions, Extension.init(testing.allocator, testing.io, .{
        .lambda_session_token = "tok\nen",
    }));

    // Valid options including null timeout succeed without any network calls.
    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .region = "us-east-1",
        .endpoint_url = "https://secretsmanager.us-east-1.amazonaws.com",
        .lambda_extension_endpoint = "http://127.0.0.1:2773",
        .credentials = test_creds_with_token,
        .lambda_session_token = "session-token",
        .timeout = null,
    });
    ext.deinit();
}

test "Extension.init deep-copies option strings so mutating caller buffers has no effect" {
    const entries = [_]SecretEntry{
        .{ .id = "copied-secret", .response_json = "{\"SecretString\":\"copied-api-key\"}" },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    var id_buf = "copied-secret".*;
    var region_buf = "us-east-1".*;
    var endpoint_buf: [64]u8 = undefined;
    const ep = std.mem.print(&endpoint_buf, "{s}", .{server.endpoint()}) catch unreachable;
    var key_id_buf = "TESTACCESSKEYID10001".*;
    var secret_buf = "test-secret-access-key-10000000000000001".*;

    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .region = &region_buf,
        .endpoint_url = ep,
        .credentials = .{
            .access_key_id = &key_id_buf,
            .secret_access_key = &secret_buf,
        },
        .api_key_id = &id_buf,
    });
    defer ext.deinit();

    // Overwrite every caller buffer immediately after init.
    @memset(&id_buf, 'X');
    @memset(&region_buf, 'X');
    @memset(ep, 'X');
    @memset(&key_id_buf, 'X');
    @memset(&secret_buf, 'X');

    var load_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer load_arena.deinit();
    const opts = try temporal.client.loadOptions(load_arena.allocator(), .{
        .disable_env = true,
        .config_data = "[profile.default]\naddress = \"localhost:7233\"\n",
        .extensions = &.{ext.configExtension()},
    });
    try testing.expectEqualStrings("copied-api-key", opts.api_key);
    try testing.expectEqual(@as(usize, 1), server.requestCount());
}

test "loadOptions with configExtension resolves api_key and TLS fields from TOML and survives Extension.deinit" {
    // base64("-----BEGIN CERT-----\nBIN-CERT\n-----END CERT-----")
    const cert_pem = "-----BEGIN CERT-----\nBIN-CERT\n-----END CERT-----";
    var cert_b64_buf: [128]u8 = undefined;
    const cert_b64 = std.base64.standard.Encoder.encode(&cert_b64_buf, cert_pem);

    var json_bin_buf: [256]u8 = undefined;
    const ca_json = "{\"ca\":\"-----BEGIN CA-----\\nFROM-BINARY-JSON\\n-----END CA-----\"}";
    const ca_b64 = std.base64.standard.Encoder.encode(&json_bin_buf, ca_json);

    var resp_cert_buf: [256]u8 = undefined;
    const resp_cert = std.mem.print(&resp_cert_buf, "{{\"SecretBinary\":\"{s}\"}}", .{cert_b64}) catch unreachable;

    var resp_ca_buf: [512]u8 = undefined;
    const resp_ca = std.mem.print(&resp_ca_buf, "{{\"SecretBinary\":\"{s}\"}}", .{ca_b64}) catch unreachable;

    const entries = [_]SecretEntry{
        .{ .id = "prod/api-key", .response_json = "{\"SecretString\":\"{\\\"token\\\":\\\"api-key-from-json\\\"}\"}" },
        .{ .id = "prod/client-cert", .response_json = resp_cert },
        .{ .id = "prod/client-key", .response_json = "{\"SecretString\":\"-----BEGIN KEY-----\\nRAW-KEY\\n-----END KEY-----\"}" },
        .{ .id = "prod/server-ca", .response_json = resp_ca },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    var toml_buf: [1024]u8 = undefined;
    const toml = std.mem.print(&toml_buf,
        \\[profile.prod]
        \\address = "prod.tmprl.cloud:7233"
        \\namespace = "prod.ns"
        \\
        \\[profile.prod.ext.aws_secrets_manager]
        \\region = "us-west-2"
        \\endpoint_url = "{s}"
        \\api_key_id = "prod/api-key"
        \\api_key_json_key = "token"
        \\
        \\[profile.prod.ext.aws_secrets_manager.tls]
        \\client_cert_id = "prod/client-cert"
        \\client_key_id = "prod/client-key"
        \\server_ca_cert_id = "prod/server-ca"
        \\server_ca_cert_json_key = "ca"
        \\
    , .{server.endpoint()}) catch unreachable;

    var load_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer load_arena.deinit();

    const opts = blk: {
        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .credentials = test_creds,
        });
        defer ext.deinit();

        break :blk try temporal.client.loadOptions(load_arena.allocator(), .{
            .profile = "prod",
            .disable_env = true,
            .strict = true,
            .config_data = toml,
            .extensions = &.{ext.configExtension()},
        });
    };
    // Extension is now deinited; all populated strings must remain valid in load_arena.
    try testing.expectEqualStrings("prod.tmprl.cloud:7233", opts.host_port);
    try testing.expectEqualStrings("prod.ns", opts.namespace);
    try testing.expectEqualStrings("api-key-from-json", opts.api_key);
    try testing.expect(opts.tls != null);
    try testing.expectEqualStrings(cert_pem, opts.tls.?.client_cert);
    try testing.expectEqualStrings("-----BEGIN KEY-----\nRAW-KEY\n-----END KEY-----", opts.tls.?.client_private_key);
    try testing.expectEqualStrings("-----BEGIN CA-----\nFROM-BINARY-JSON\n-----END CA-----", opts.tls.?.server_root_ca_cert);
    // configExtension() must NOT auto-append plugin() to options.plugins.
    try testing.expectEqual(@as(usize, 0), opts.plugins.len);
    try testing.expectEqual(@as(usize, 4), server.requestCount());
}

test "precedence: Options > TEMPORAL_EXT_AWS_SECRETS_MANAGER_* env > TOML and explicit empty env clears TOML" {
    const entries = [_]SecretEntry{
        .{ .id = "opt-secret", .response_json = "{\"SecretString\":\"{\\\"opt_k\\\":\\\"val-from-options\\\",\\\"env_k\\\":\\\"val-from-env\\\"}\"}" },
        .{ .id = "env-secret", .response_json = "{\"SecretString\":\"raw-env-secret\"}" },
        .{ .id = "toml-secret", .response_json = "{\"SecretString\":\"{\\\"toml_k\\\":\\\"val-from-toml\\\"}\"}" },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    const toml =
        \\[profile.default]
        \\address = "localhost:7233"
        \\[profile.default.ext.aws_secrets_manager]
        \\region = "ap-south-1"
        \\endpoint_url = "http://127.0.0.1:1"
        \\api_key_id = "toml-secret"
        \\api_key_json_key = "toml_k"
        \\[profile.default.ext.aws_secrets_manager.tls]
        \\client_cert_id = "toml-secret"
        \\client_cert_json_key = "toml_k"
        \\
    ;

    // 1) Options overrides env and TOML; env overrides TOML.
    {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL", server.endpoint());
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION", "eu-west-1");
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID", "env-secret");
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_JSON_KEY", "env_k");
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_ID", "env-secret");
        // Explicit empty json_key clears TOML's client_cert_json_key = "toml_k" -> raw secret.
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_JSON_KEY", "");

        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .region = "us-east-2",
            .credentials = test_creds,
            .api_key_id = "opt-secret",
            .api_key_json_key = "opt_k",
        });
        defer ext.deinit();

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const opts = try temporal.client.loadOptions(arena.allocator(), .{
            .config_data = toml,
            .env = &env_map,
            .extensions = &.{ext.configExtension()},
        });

        try testing.expectEqualStrings("val-from-options", opts.api_key);
        try testing.expectEqualStrings("raw-env-secret", opts.tls.?.client_cert);

        // Verify SigV4 signed with Options.region ("us-east-2"), beating env ("eu-west-1") and TOML ("ap-south-1").
        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 2), reqs.len);
        try testing.expect(std.mem.find(u8, reqs[0].authorization.?, "/us-east-2/secretsmanager/aws4_request") != null);
    }

    // 2) Explicit empty TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION="" clears TOML region so AWS_REGION wins.
    {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL", server.endpoint());
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION", "");
        try env_map.put("AWS_REGION", "ca-central-1");
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_ID", "");

        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .credentials = test_creds,
        });
        defer ext.deinit();

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const opts = try temporal.client.loadOptions(arena.allocator(), .{
            .config_data = toml,
            .env = &env_map,
            .extensions = &.{ext.configExtension()},
        });
        try testing.expectEqualStrings("val-from-toml", opts.api_key);
        // client_cert_id was cleared by "" so only api_key was fetched; tls auto-enabled with empty client_cert.
        try testing.expectEqualStrings("", opts.tls.?.client_cert);

        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 3), reqs.len);
        try testing.expect(std.mem.find(u8, reqs[2].authorization.?, "/ca-central-1/secretsmanager/aws4_request") != null);
    }

    // 3) Explicit empty env vars clearing ALL TOML secret IDs turns extension into a no-op (0 calls, no creds/region).
    {
        const before = server.requestCount();
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID", "");
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_ID", "");

        var ext = try Extension.init(testing.allocator, testing.io, .{});
        defer ext.deinit();

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const opts = try temporal.client.loadOptions(arena.allocator(), .{
            .config_data = toml,
            .env = &env_map,
            .extensions = &.{ext.configExtension()},
        });
        try testing.expectEqualStrings("", opts.api_key);
        try testing.expectEqual(@as(?temporal.client.Options.Tls, null), opts.tls);
        try testing.expectEqual(before, server.requestCount());
    }

    // 4) TOML lambda_extension_endpoint routes auto mode to Lambda extension, and env overrides TOML.
    {
        var toml_lambda_buf: [512]u8 = undefined;
        const toml_lambda = std.mem.print(&toml_lambda_buf,
            \\[profile.default]
            \\address = "localhost:7233"
            \\[profile.default.ext.aws_secrets_manager]
            \\lambda_extension_endpoint = "http://127.0.0.1:1"
            \\api_key_id = "env-secret"
            \\
        , .{}) catch unreachable;

        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_LAMBDA_EXTENSION_ENDPOINT", server.endpoint());
        try env_map.put("AWS_SESSION_TOKEN", "lambda-env-tok");

        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .auto,
        });
        defer ext.deinit();

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const opts = try temporal.client.loadOptions(arena.allocator(), .{
            .config_data = toml_lambda,
            .env = &env_map,
            .extensions = &.{ext.configExtension()},
        });
        try testing.expectEqualStrings("raw-env-secret", opts.api_key);
        const reqs = server.snapshotRequests();
        const last = reqs[reqs.len - 1];
        try testing.expectEqual(http.Method.GET, last.method);
        try testing.expectEqualStrings("lambda-env-tok", last.lambda_token.?);
    }
}

test "LoadOptions.disable_env ignores TEMPORAL_EXT_AWS_SECRETS_MANAGER_* env vars" {
    var server: SecretMockServer = undefined;
    try server.start(.{ .http_status = .internal_server_error });
    defer server.stop();

    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID", "should-be-ignored");
    try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL", server.endpoint());
    try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION", "us-east-1");

    // Even if Extension.Options.env is set, configExtension() reads ONLY LoadOptions's input.env.
    var ext = try Extension.init(testing.allocator, testing.io, .{
        .credentials = test_creds,
        .env = &env_map,
    });
    defer ext.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const opts = try temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .env = &env_map,
        .config_data = "[profile.default]\naddress = \"localhost:7233\"\n",
        .extensions = &.{ext.configExtension()},
    });
    try testing.expectEqualStrings("", opts.api_key);
    try testing.expectEqual(@as(?temporal.client.Options.Tls, null), opts.tls);
    try testing.expectEqual(@as(usize, 0), server.requestCount());
}

test "strict mode rejects unknown keys, non-strict ignores them, and wrong TOML value types always fail" {
    var ext = try Extension.init(testing.allocator, testing.io, .{});
    defer ext.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Unknown top-level key in ext.aws_secrets_manager.
    const unknown_top =
        \\[profile.default]
        \\address = "localhost:7233"
        \\[profile.default.ext.aws_secrets_manager]
        \\mystery_key = "hello"
        \\
    ;
    try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .strict = true,
        .config_data = unknown_top,
        .extensions = &.{ext.configExtension()},
    }));
    _ = try temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .strict = false,
        .config_data = unknown_top,
        .extensions = &.{ext.configExtension()},
    });

    // Unknown key in ext.aws_secrets_manager.tls.
    const unknown_tls =
        \\[profile.default]
        \\address = "localhost:7233"
        \\[profile.default.ext.aws_secrets_manager.tls]
        \\extra_tls_key = "hello"
        \\
    ;
    try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .strict = true,
        .config_data = unknown_tls,
        .extensions = &.{ext.configExtension()},
    }));
    _ = try temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .strict = false,
        .config_data = unknown_tls,
        .extensions = &.{ext.configExtension()},
    });

    // Wrong value types always fail regardless of strict.
    const wrong_types = [_][]const u8{
        "[profile.default.ext.aws_secrets_manager]\napi_key_id = 123\n",
        "[profile.default.ext.aws_secrets_manager]\nregion = true\n",
        "[profile.default.ext.aws_secrets_manager]\nendpoint_url = [\"http://localhost\"]\n",
        "[profile.default.ext.aws_secrets_manager]\ntls = \"not-a-table\"\n",
        "[profile.default.ext.aws_secrets_manager.tls]\nclient_cert_id = 42\n",
        "[profile.default.ext.aws_secrets_manager.tls]\nserver_ca_cert_json_key = false\n",
    };
    for (wrong_types) |bad_toml| {
        try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
            .disable_env = true,
            .strict = false,
            .config_data = bad_toml,
            .extensions = &.{ext.configExtension()},
        }));
        try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
            .disable_env = true,
            .strict = true,
            .config_data = bad_toml,
            .extensions = &.{ext.configExtension()},
        }));
    }
}

test "no-op when no secret IDs are configured makes zero HTTP calls and needs no credentials or region" {
    var server: SecretMockServer = undefined;
    try server.start(.{ .http_status = .internal_server_error });
    defer server.stop();

    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .endpoint_url = server.endpoint(),
    });
    defer ext.deinit();

    var empty_env: std.process.Environ.Map = .init(testing.allocator);
    defer empty_env.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const opts = try temporal.client.loadOptions(arena.allocator(), .{
        .disable_file = true,
        .env = &empty_env,
        .extensions = &.{ext.configExtension()},
    });
    try testing.expectEqualStrings("", opts.api_key);
    try testing.expectEqual(@as(?temporal.client.Options.Tls, null), opts.tls);
    try testing.expectEqual(@as(usize, 0), server.requestCount());
}

test "per-load deduplication fetches a shared secret ID exactly once across all fields" {
    const bundle_body =
        \\{"SecretString":"{\"api_key\":\"dedup-api-key\",\"cert\":\"DEDUP-CERT\",\"key\":\"DEDUP-KEY\",\"ca\":\"DEDUP-CA\"}"}
    ;
    const entries = [_]SecretEntry{
        .{ .id = "shared/temporal-bundle", .response_json = bundle_body },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .region = "us-east-1",
        .endpoint_url = server.endpoint(),
        .credentials = test_creds,
    });
    defer ext.deinit();

    const toml =
        \\[profile.default]
        \\address = "cloud.example.com:7233"
        \\[profile.default.ext.aws_secrets_manager]
        \\api_key_id = "shared/temporal-bundle"
        \\api_key_json_key = "api_key"
        \\[profile.default.ext.aws_secrets_manager.tls]
        \\client_cert_id = "shared/temporal-bundle"
        \\client_cert_json_key = "cert"
        \\client_key_id = "shared/temporal-bundle"
        \\client_key_json_key = "key"
        \\server_ca_cert_id = "shared/temporal-bundle"
        \\server_ca_cert_json_key = "ca"
        \\
    ;

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const opts = try temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data = toml,
        .extensions = &.{ext.configExtension()},
    });

    try testing.expectEqual(@as(usize, 1), server.requestCount());
    try testing.expectEqualStrings("dedup-api-key", opts.api_key);
    try testing.expectEqualStrings("DEDUP-CERT", opts.tls.?.client_cert);
    try testing.expectEqualStrings("DEDUP-KEY", opts.tls.?.client_private_key);
    try testing.expectEqualStrings("DEDUP-CA", opts.tls.?.server_root_ca_cert);
}

test "tls.disabled = true in TOML and TEMPORAL_TLS=false skip TLS fetches and keep options.tls null" {
    const entries = [_]SecretEntry{
        .{ .id = "key-secret", .response_json = "{\"SecretString\":\"plaintext-api-key\"}" },
        .{ .id = "cert-secret", .response_json = "{\"SecretString\":\"SHOULD-NOT-BE-FETCHED\"}" },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .region = "us-east-1",
        .endpoint_url = server.endpoint(),
        .credentials = test_creds,
    });
    defer ext.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // 1) TOML tls.disabled = true: skips TLS secrets, still fetches api_key, leaves options.tls null.
    {
        const opts = try temporal.client.loadOptions(arena.allocator(), .{
            .disable_env = true,
            .config_data =
            \\[profile.default]
            \\address = "localhost:7233"
            \\[profile.default.tls]
            \\disabled = true
            \\[profile.default.ext.aws_secrets_manager]
            \\api_key_id = "key-secret"
            \\[profile.default.ext.aws_secrets_manager.tls]
            \\client_cert_id = "cert-secret"
            \\client_key_id = "cert-secret"
            \\server_ca_cert_id = "cert-secret"
            ,
            .extensions = &.{ext.configExtension()},
        });
        try testing.expectEqualStrings("plaintext-api-key", opts.api_key);
        try testing.expectEqual(@as(?temporal.client.Options.Tls, null), opts.tls);
        try testing.expectEqual(@as(usize, 1), server.requestCount());
        try testing.expectEqualStrings("key-secret", server.snapshotRequests()[0].secret_id);
    }

    // 2) TEMPORAL_TLS=false: skips TLS secrets, still fetches api_key, leaves options.tls null.
    {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("TEMPORAL_TLS", "false");

        const opts = try temporal.client.loadOptions(arena.allocator(), .{
            .env = &env_map,
            .config_data =
            \\[profile.default]
            \\address = "localhost:7233"
            \\[profile.default.ext.aws_secrets_manager]
            \\api_key_id = "key-secret"
            \\[profile.default.ext.aws_secrets_manager.tls]
            \\client_cert_id = "cert-secret"
            ,
            .extensions = &.{ext.configExtension()},
        });
        try testing.expectEqualStrings("plaintext-api-key", opts.api_key);
        try testing.expectEqual(@as(?temporal.client.Options.Tls, null), opts.tls);
        try testing.expectEqual(@as(usize, 2), server.requestCount());
        try testing.expectEqualStrings("key-secret", server.snapshotRequests()[1].secret_id);
    }

    // 3) tls.disabled = true with ONLY TLS secrets configured: complete no-op (0 requests, no creds/region).
    {
        var bare_ext = try Extension.init(testing.allocator, testing.io, .{});
        defer bare_ext.deinit();

        const before = server.requestCount();
        const opts = try temporal.client.loadOptions(arena.allocator(), .{
            .disable_env = true,
            .config_data =
            \\[profile.default]
            \\address = "localhost:7233"
            \\[profile.default.tls]
            \\disabled = true
            \\[profile.default.ext.aws_secrets_manager.tls]
            \\client_cert_id = "cert-secret"
            ,
            .extensions = &.{bare_ext.configExtension()},
        });
        try testing.expectEqual(@as(?temporal.client.Options.Tls, null), opts.tls);
        try testing.expectEqual(before, server.requestCount());
    }
}

test "TLS auto-enable and *_path conflict clearing preserve server_name and untouched fields and pass Client.init" {
    const entries = [_]SecretEntry{
        .{ .id = "api-only", .response_json = "{\"SecretString\":\"cloud-api-key\"}" },
        .{ .id = "mtls-cert", .response_json = "{\"SecretString\":\"INLINE-CERT\"}" },
        .{ .id = "mtls-key", .response_json = "{\"SecretString\":\"INLINE-KEY\"}" },
        .{ .id = "mtls-ca", .response_json = "{\"SecretString\":\"INLINE-CA\"}" },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .region = "us-east-1",
        .endpoint_url = server.endpoint(),
        .credentials = test_creds,
    });
    defer ext.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // 1) Omitted TLS auto-enables options.tls = .{} when api_key is set.
    {
        var opts = try temporal.client.loadOptions(arena.allocator(), .{
            .disable_env = true,
            .config_data =
            \\[profile.default]
            \\address = "127.0.0.1:1"
            \\[profile.default.ext.aws_secrets_manager]
            \\api_key_id = "api-only"
            ,
            .extensions = &.{ext.configExtension()},
        });
        try testing.expectEqualStrings("cloud-api-key", opts.api_key);
        try testing.expect(opts.tls != null);
        opts.core_log_level = null;
        var c = try temporal.client.Client.init(testing.allocator, testing.io, opts);
        defer c.close();
    }

    // 2) Setting inline client_cert + client_key clears conflicting *_path while preserving server_name
    //    and untouched server_root_ca_cert_path, and resulting options pass Client.init.
    {
        var opts = try temporal.client.loadOptions(arena.allocator(), .{
            .disable_env = true,
            .config_data =
            \\[profile.default]
            \\address = "127.0.0.1:1"
            \\[profile.default.tls]
            \\server_name = "custom.temporal.example"
            \\server_ca_cert_path = "/keep/this/ca.pem"
            \\client_cert_path = "/conflict/client.pem"
            \\client_key_path = "/conflict/client.key"
            \\[profile.default.ext.aws_secrets_manager.tls]
            \\client_cert_id = "mtls-cert"
            \\client_key_id = "mtls-key"
            ,
            .extensions = &.{ext.configExtension()},
        });
        const tls = opts.tls.?;
        try testing.expectEqualStrings("custom.temporal.example", tls.server_name);
        try testing.expectEqualStrings("/keep/this/ca.pem", tls.server_root_ca_cert_path);
        try testing.expectEqualStrings("", tls.server_root_ca_cert);
        try testing.expectEqualStrings("INLINE-CERT", tls.client_cert);
        try testing.expectEqualStrings("", tls.client_cert_path);
        try testing.expectEqualStrings("INLINE-KEY", tls.client_private_key);
        try testing.expectEqualStrings("", tls.client_private_key_path);

        opts.core_log_level = null;
        var c = try temporal.client.Client.init(testing.allocator, testing.io, opts);
        defer c.close();
    }

    // 3) Replacing server_ca_cert clears server_root_ca_cert_path too while preserving server_name.
    {
        var opts = try temporal.client.loadOptions(arena.allocator(), .{
            .disable_env = true,
            .config_data =
            \\[profile.default]
            \\address = "127.0.0.1:1"
            \\[profile.default.tls]
            \\server_name = "ca-override.example"
            \\server_ca_cert_path = "/conflict/ca.pem"
            \\[profile.default.ext.aws_secrets_manager.tls]
            \\server_ca_cert_id = "mtls-ca"
            ,
            .extensions = &.{ext.configExtension()},
        });
        const tls = opts.tls.?;
        try testing.expectEqualStrings("ca-override.example", tls.server_name);
        try testing.expectEqualStrings("INLINE-CA", tls.server_root_ca_cert);
        try testing.expectEqualStrings("", tls.server_root_ca_cert_path);

        opts.core_log_level = null;
        var c = try temporal.client.Client.init(testing.allocator, testing.io, opts);
        defer c.close();
    }
}

test "non-UTF-8 api_key from SecretBinary and missing JSON keys fail loadOptions with InvalidConfig" {
    // base64 of invalid UTF-8 bytes 0xff, 0xfe, 0xfd is "//79"
    const entries = [_]SecretEntry{
        .{ .id = "bad-utf8", .response_json = "{\"SecretBinary\":\"//79\"}" },
        .{ .id = "json-secret", .response_json = "{\"SecretString\":\"{\\\"other\\\":\\\"val\\\"}\"}" },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .region = "us-east-1",
        .endpoint_url = server.endpoint(),
        .credentials = test_creds,
    });
    defer ext.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data =
        \\[profile.default.ext.aws_secrets_manager]
        \\api_key_id = "bad-utf8"
        ,
        .extensions = &.{ext.configExtension()},
    }));

    try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data =
        \\[profile.default.ext.aws_secrets_manager]
        \\api_key_id = "json-secret"
        \\api_key_json_key = "missing"
        ,
        .extensions = &.{ext.configExtension()},
    }));

    try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
        .disable_env = true,
        .config_data =
        \\[profile.default.ext.aws_secrets_manager]
        \\api_key_id = "does-not-exist"
        ,
        .extensions = &.{ext.configExtension()},
    }));
}

test "empty resolved secret values fail configExtension with InvalidConfig and plugin with InvalidOptions without mutating options" {
    const entries = [_]SecretEntry{
        .{ .id = "valid/api-key", .response_json = "{\"SecretString\":\"valid-api-key\"}" },
        .{ .id = "empty/string", .response_json = "{\"SecretString\":\"\"}" },
        .{ .id = "empty/binary", .response_json = "{\"SecretBinary\":\"\"}" },
        .{ .id = "empty/json-ca", .response_json = "{\"SecretString\":\"{\\\"ca\\\":\\\"\\\"}\"}" },
        .{ .id = "empty/json-cert", .response_json = "{\"SecretString\":\"{\\\"cert\\\":\\\"\\\"}\"}" },
        .{ .id = "empty/json-key", .response_json = "{\"SecretString\":\"{\\\"key\\\":\\\"\\\"}\"}" },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    // 1) configExtension(): empty resolved values fail loadOptions with error.InvalidConfig.
    {
        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .region = "us-east-1",
            .endpoint_url = server.endpoint(),
            .credentials = test_creds,
        });
        defer ext.deinit();

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();

        const cases = [_][]const u8{
            "[profile.default.ext.aws_secrets_manager]\napi_key_id = \"empty/string\"\n",
            "[profile.default.ext.aws_secrets_manager]\napi_key_id = \"empty/binary\"\n",
            "[profile.default.ext.aws_secrets_manager.tls]\nserver_ca_cert_id = \"empty/json-ca\"\nserver_ca_cert_json_key = \"ca\"\n",
            "[profile.default.ext.aws_secrets_manager.tls]\nclient_cert_id = \"empty/string\"\n",
            "[profile.default.ext.aws_secrets_manager.tls]\nclient_cert_id = \"empty/json-cert\"\nclient_cert_json_key = \"cert\"\n",
            "[profile.default.ext.aws_secrets_manager.tls]\nclient_key_id = \"empty/binary\"\n",
            "[profile.default.ext.aws_secrets_manager.tls]\nclient_key_id = \"empty/json-key\"\nclient_key_json_key = \"key\"\n",
        };
        for (cases) |toml| {
            try testing.expectError(error.InvalidConfig, temporal.client.loadOptions(arena.allocator(), .{
                .disable_env = true,
                .config_data = toml,
                .extensions = &.{ext.configExtension()},
            }));
        }

        // Verify options are not mutated when an earlier field succeeds and a later field resolves empty.
        var opts: temporal.client.Options = .{
            .api_key = "existing-api-key",
            .tls = .{
                .server_name = "keep.example",
                .server_root_ca_cert_path = "/keep/ca.pem",
            },
        };
        var toml_tbl: std.json.ObjectMap = .empty;
        defer toml_tbl.deinit(testing.allocator);
        var tls_tbl: std.json.ObjectMap = .empty;
        defer tls_tbl.deinit(testing.allocator);
        try tls_tbl.put(testing.allocator, "server_ca_cert_id", .{ .string = "empty/json-ca" });
        try tls_tbl.put(testing.allocator, "server_ca_cert_json_key", .{ .string = "ca" });
        try toml_tbl.put(testing.allocator, "api_key_id", .{ .string = "valid/api-key" });
        try toml_tbl.put(testing.allocator, "tls", .{ .object = tls_tbl });

        const cfg_ext = ext.configExtension();
        try testing.expectError(error.MissingSecretValue, cfg_ext.apply(cfg_ext.ptr, .{
            .arena = arena.allocator(),
            .profile = "default",
            .table = toml_tbl,
            .env = null,
            .strict = true,
            .tls_disabled = false,
        }, &opts));
        try testing.expectEqualStrings("existing-api-key", opts.api_key);
        try testing.expectEqualStrings("keep.example", opts.tls.?.server_name);
        try testing.expectEqualStrings("/keep/ca.pem", opts.tls.?.server_root_ca_cert_path);
        try testing.expectEqualStrings("", opts.tls.?.server_root_ca_cert);
    }

    // 2) plugin(): empty resolved values fail Client.init with error.InvalidOptions and leave options unchanged.
    {
        const ErrorCounter = struct {
            count: usize = 0,

            fn sink(self: *@This()) temporal.log.Sink {
                return .{ .ptr = self, .vtable = &.{ .log = onLog } };
            }

            fn onLog(ptr: ?*anyopaque, level: temporal.log.Level, _: []const u8, _: []const temporal.log.Field) void {
                const self: *@This() = @ptrCast(@alignCast(ptr.?));
                if (level == .err) self.count += 1;
            }
        };
        var err_counter: ErrorCounter = .{};

        const plugin_cases = [_]Options{
            .{ .api_key_id = "empty/string" },
            .{ .api_key_id = "empty/binary" },
            .{ .tls_server_ca_cert_id = "empty/json-ca", .tls_server_ca_cert_json_key = "ca" },
            .{ .tls_client_cert_id = "empty/string" },
            .{ .tls_client_cert_id = "empty/json-cert", .tls_client_cert_json_key = "cert" },
            .{ .tls_client_key_id = "empty/binary" },
            .{ .tls_client_key_id = "empty/json-key", .tls_client_key_json_key = "key" },
        };
        for (plugin_cases) |base| {
            var ext_opts = base;
            ext_opts.transport = .direct;
            ext_opts.region = "us-east-1";
            ext_opts.endpoint_url = server.endpoint();
            ext_opts.credentials = test_creds;
            ext_opts.disable_env = true;

            var ext = try Extension.init(testing.allocator, testing.io, ext_opts);
            defer ext.deinit();

            try testing.expectError(error.InvalidOptions, temporal.client.Client.init(testing.allocator, testing.io, .{
                .host_port = "127.0.0.1:1",
                .core_log_level = null,
                .logger = err_counter.sink(),
                .plugins = &.{ext.plugin()},
            }));
        }
        try testing.expectEqual(plugin_cases.len, err_counter.count);

        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .region = "us-east-1",
            .endpoint_url = server.endpoint(),
            .credentials = test_creds,
            .api_key_id = "valid/api-key",
            .tls_server_ca_cert_id = "empty/json-ca",
            .tls_server_ca_cert_json_key = "ca",
            .disable_env = true,
        });
        defer ext.deinit();

        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var opts: temporal.client.Options = .{
            .api_key = "existing-api-key",
            .tls = .{
                .server_name = "keep.example",
                .server_root_ca_cert_path = "/keep/ca.pem",
            },
        };
        const p = ext.plugin();
        try testing.expectError(error.InvalidOptions, p.configureClient.?(p.ptr, arena.allocator(), &opts));
        try testing.expectEqualStrings("existing-api-key", opts.api_key);
        try testing.expectEqualStrings("keep.example", opts.tls.?.server_name);
        try testing.expectEqualStrings("/keep/ca.pem", opts.tls.?.server_root_ca_cert_path);
        try testing.expectEqualStrings("", opts.tls.?.server_root_ca_cert);
    }
}

test "Extension.plugin exposes plugin_name and version, populates Client.init options, respects env/disable_env, and maps failures" {
    const bundle =
        \\{"SecretString":"{\"api\":\"plugin-api-key\",\"cert\":\"PLUGIN-CERT\",\"key\":\"PLUGIN-KEY\",\"ca\":\"PLUGIN-CA\"}"}
    ;
    const entries = [_]SecretEntry{
        .{ .id = "plugin/bundle", .response_json = bundle },
        .{ .id = "plugin/env-key", .response_json = "{\"SecretString\":\"env-api-key\"}" },
        .{ .id = "plugin/bad-utf8", .response_json = "{\"SecretBinary\":\"//79\"}" },
    };
    var server: SecretMockServer = undefined;
    try server.start(.{ .entries = &entries });
    defer server.stop();

    // 1) Explicit Options via Lambda extension mode: populates api_key + TLS, deduplicates 1 fetch,
    //    clears conflicting *_path, preserves server_name, and reports plugin_name + temporal.version.
    {
        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .lambda_extension,
            .lambda_extension_endpoint = server.endpoint(),
            .lambda_session_token = "lambda-tok-1",
            .api_key_id = "plugin/bundle",
            .api_key_json_key = "api",
            .tls_client_cert_id = "plugin/bundle",
            .tls_client_cert_json_key = "cert",
            .tls_client_key_id = "plugin/bundle",
            .tls_client_key_json_key = "key",
            .tls_server_ca_cert_id = "plugin/bundle",
            .tls_server_ca_cert_json_key = "ca",
            .disable_env = true,
        });
        defer ext.deinit();

        const p = ext.plugin();
        try testing.expectEqualStrings(root.plugin_name, p.name);
        try testing.expectEqualStrings(temporal.version, p.version);

        var observer: OptionsObserver = .init();
        defer observer.deinit();

        var c = try temporal.client.Client.init(testing.allocator, testing.io, .{
            .host_port = "127.0.0.1:1",
            .core_log_level = null,
            .tls = .{
                .server_name = "plugin.temporal.example",
                .client_cert_path = "/old/cert.pem",
                .client_private_key_path = "/old/key.pem",
                .server_root_ca_cert_path = "/old/ca.pem",
            },
            .plugins = &.{ p, observer.plugin() },
        });
        defer c.close();

        try testing.expectEqual(@as(usize, 1), observer.calls);
        try testing.expectEqualStrings("plugin-api-key", observer.api_key);
        const tls = observer.tls.?;
        try testing.expectEqualStrings("plugin.temporal.example", tls.server_name);
        try testing.expectEqualStrings("PLUGIN-CERT", tls.client_cert);
        try testing.expectEqualStrings("", tls.client_cert_path);
        try testing.expectEqualStrings("PLUGIN-KEY", tls.client_private_key);
        try testing.expectEqualStrings("", tls.client_private_key_path);
        try testing.expectEqualStrings("PLUGIN-CA", tls.server_root_ca_cert);
        try testing.expectEqualStrings("", tls.server_root_ca_cert_path);

        try testing.expectEqual(@as(usize, 2), c.plugins.len);
        try testing.expectEqualStrings(root.plugin_name, c.plugins[0].name);
        try testing.expectEqualStrings(temporal.version, c.plugins[0].version);

        const reqs = server.snapshotRequests();
        try testing.expectEqual(@as(usize, 1), reqs.len);
        try testing.expectEqual(http.Method.GET, reqs[0].method);
        try testing.expectEqualStrings("lambda-tok-1", reqs[0].lambda_token.?);
    }

    // 2) Reads from Options.env when disable_env = false and auto-enables TLS.
    {
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID", "plugin/env-key");
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL", server.endpoint());
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION", "us-west-1");

        var ext = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .credentials = test_creds,
            .env = &env_map,
            .disable_env = false,
        });
        defer ext.deinit();

        var observer: OptionsObserver = .init();
        defer observer.deinit();

        var c = try temporal.client.Client.init(testing.allocator, testing.io, .{
            .host_port = "127.0.0.1:1",
            .core_log_level = null,
            .plugins = &.{ ext.plugin(), observer.plugin() },
        });
        defer c.close();

        try testing.expectEqualStrings("env-api-key", observer.api_key);
        try testing.expect(observer.tls != null);
    }

    // 3) Respects Options.disable_env = true (ignores Options.env; 0 HTTP calls when no explicit IDs).
    {
        const before = server.requestCount();
        var env_map: std.process.Environ.Map = .init(testing.allocator);
        defer env_map.deinit();
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID", "plugin/env-key");
        try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL", server.endpoint());

        var ext = try Extension.init(testing.allocator, testing.io, .{
            .env = &env_map,
            .disable_env = true,
        });
        defer ext.deinit();

        var observer: OptionsObserver = .init();
        defer observer.deinit();

        var c = try temporal.client.Client.init(testing.allocator, testing.io, .{
            .host_port = "127.0.0.1:1",
            .core_log_level = null,
            .plugins = &.{ ext.plugin(), observer.plugin() },
        });
        defer c.close();

        try testing.expectEqualStrings("", observer.api_key);
        try testing.expectEqual(@as(?temporal.client.Options.Tls, null), observer.tls);
        try testing.expectEqual(before, server.requestCount());
    }

    // 3b) With env = null and disable_env = false (process env) and no explicit secret IDs,
    //     when no TEMPORAL_EXT_AWS_SECRETS_MANAGER_* env vars are set in the process, plugin() is a no-op.
    {
        const before = server.requestCount();
        var ext = try Extension.init(testing.allocator, testing.io, .{
            .endpoint_url = server.endpoint(),
            .env = null,
            .disable_env = false,
        });
        defer ext.deinit();

        var observer: OptionsObserver = .init();
        defer observer.deinit();

        var c = try temporal.client.Client.init(testing.allocator, testing.io, .{
            .host_port = "127.0.0.1:1",
            .core_log_level = null,
            .plugins = &.{ ext.plugin(), observer.plugin() },
        });
        defer c.close();

        try testing.expectEqualStrings("", observer.api_key);
        try testing.expectEqual(@as(?temporal.client.Options.Tls, null), observer.tls);
        try testing.expectEqual(before, server.requestCount());
    }

    // 4) Fetch failures and non-UTF-8 api_key map to error.InvalidOptions from Client.init.
    {
        const ErrorCounter = struct {
            count: usize = 0,
            saw_plugin_name: bool = false,

            fn sink(self: *@This()) temporal.log.Sink {
                return .{ .ptr = self, .vtable = &.{ .log = onLog } };
            }

            fn onLog(ptr: ?*anyopaque, level: temporal.log.Level, message: []const u8, _: []const temporal.log.Field) void {
                const self: *@This() = @ptrCast(@alignCast(ptr.?));
                if (level == .err) {
                    self.count += 1;
                    if (std.mem.find(u8, message, root.plugin_name) != null) {
                        self.saw_plugin_name = true;
                    }
                }
            }
        };
        var err_counter: ErrorCounter = .{};

        var ext_missing = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .region = "us-east-1",
            .endpoint_url = server.endpoint(),
            .credentials = test_creds,
            .api_key_id = "missing-secret",
            .disable_env = true,
        });
        defer ext_missing.deinit();

        try testing.expectError(error.InvalidOptions, temporal.client.Client.init(testing.allocator, testing.io, .{
            .host_port = "127.0.0.1:1",
            .core_log_level = null,
            .logger = err_counter.sink(),
            .plugins = &.{ext_missing.plugin()},
        }));

        var ext_bad_utf8 = try Extension.init(testing.allocator, testing.io, .{
            .transport = .direct,
            .region = "us-east-1",
            .endpoint_url = server.endpoint(),
            .credentials = test_creds,
            .api_key_id = "plugin/bad-utf8",
            .disable_env = true,
        });
        defer ext_bad_utf8.deinit();

        try testing.expectError(error.InvalidOptions, temporal.client.Client.init(testing.allocator, testing.io, .{
            .host_port = "127.0.0.1:1",
            .core_log_level = null,
            .logger = err_counter.sink(),
            .plugins = &.{ext_bad_utf8.plugin()},
        }));

        try testing.expectEqual(@as(usize, 2), err_counter.count);
        try testing.expect(err_counter.saw_plugin_name);
    }
}

test "concurrent loadOptions calls sharing one Extension succeed cleanly with zero leaks" {
    var server: SecretMockServer = undefined;
    try server.start(.echo_secret_id);
    defer server.stop();

    var ext = try Extension.init(testing.allocator, testing.io, .{
        .transport = .direct,
        .region = "us-east-1",
        .endpoint_url = server.endpoint(),
        .credentials = test_creds,
    });
    defer ext.deinit();

    const worker_count = 8;
    const Runner = struct {
        ext: *const Extension,
        idx: usize,
        err: ?anyerror = null,

        fn run(r: *@This()) void {
            r.runInner() catch |e| {
                r.err = e;
            };
        }

        fn runInner(r: *@This()) anyerror!void {
            var arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena.deinit();

            var toml_buf: [256]u8 = undefined;
            const toml = std.mem.print(&toml_buf,
                \\[profile.default]
                \\address = "localhost:7233"
                \\[profile.default.ext.aws_secrets_manager]
                \\api_key_id = "concurrent-secret-{d}"
                \\
            , .{r.idx}) catch unreachable;

            const opts = try temporal.client.loadOptions(arena.allocator(), .{
                .disable_env = true,
                .config_data = toml,
                .extensions = &.{r.ext.configExtension()},
            });

            var expected_buf: [64]u8 = undefined;
            const expected = std.mem.print(&expected_buf, "secret:concurrent-secret-{d}", .{r.idx}) catch unreachable;
            try testing.expectEqualStrings(expected, opts.api_key);
        }
    };

    var runners: [worker_count]Runner = undefined;
    for (&runners, 0..) |*r, i| {
        r.* = .{ .ext = &ext, .idx = i };
    }

    var group: Io.Group = .init;
    for (&runners) |*r| {
        group.async(testing.io, Runner.run, .{r});
    }
    try group.await(testing.io);

    for (runners) |r| {
        if (r.err) |e| return e;
    }
    try testing.expectEqual(@as(usize, worker_count), server.requestCount());
}
