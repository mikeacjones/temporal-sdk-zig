//! README.md examples. The code between `// example: <id>` and `// end-example` is copied into
//! README.md by `zig build readme`; edit it here, never in README.md.

const std = @import("std");
const temporal = @import("temporal");
const aws_secrets_manager = @import("temporal_aws_secrets_manager");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const testing = std.testing;

fn loadAndInitWithAwsSecrets(
    gpa: Allocator,
    io: Io,
    arena: Allocator,
    config_data: []const u8,
    env: ?*const std.process.Environ.Map,
    out_options: *temporal.client.Options,
) !void {
    // example: aws-secrets-manager-load
    var ext = try aws_secrets_manager.Extension.init(gpa, io, .{});
    defer ext.deinit();

    // Strings populated by `configExtension()` live in `arena`, so `ext` can be released
    // once `loadOptions` returns.
    const options = try temporal.client.loadOptions(arena, .{
        .profile = "prod",
        .config_data = config_data,
        .env = env,
        .extensions = &.{ext.configExtension()},
    });
    var client = try temporal.client.Client.init(gpa, io, options);
    defer client.close();
    // end-example
    out_options.* = options;
}

fn initClientWithAwsSecretsPlugin(
    gpa: Allocator,
    io: Io,
    env: ?*const std.process.Environ.Map,
    observer: *OptionsObserver,
) !void {
    // example: aws-secrets-manager-plugin
    // Keep `ext` alive for the lifetime of every client and worker using `ext.plugin()`.
    var ext = try aws_secrets_manager.Extension.init(gpa, io, .{
        .region = "us-east-1",
        .api_key_id = "temporal/prod/api-key",
        .tls_client_cert_id = "temporal/prod/mtls",
        .tls_client_cert_json_key = "client_cert",
        .tls_client_key_id = "temporal/prod/mtls",
        .tls_client_key_json_key = "client_key",
        .env = env,
    });
    defer ext.deinit();

    var client = try temporal.client.Client.init(gpa, io, .{
        .host_port = "my-namespace.a1b2c.tmprl.cloud:7233",
        .namespace = "my-namespace.a1b2c",
        .plugins = &.{ext.plugin()},
    });
    defer client.close();
    // end-example

    var observed = try temporal.client.Client.init(gpa, io, .{
        .host_port = "my-namespace.a1b2c.tmprl.cloud:7233",
        .namespace = "my-namespace.a1b2c",
        .plugins = &.{ ext.plugin(), observer.plugin() },
    });
    defer observed.close();
}

const OptionsObserver = struct {
    arena: std.heap.ArenaAllocator,
    api_key: []const u8 = "",
    tls: ?temporal.client.Options.Tls = null,

    fn init() OptionsObserver {
        return .{ .arena = .init(testing.allocator) };
    }

    fn deinit(o: *OptionsObserver) void {
        o.arena.deinit();
    }

    fn plugin(o: *OptionsObserver) temporal.Plugin {
        return .{
            .name = "readme-aws-secrets-observer",
            .ptr = o,
            .configureClient = configureClient,
        };
    }

    fn configureClient(
        ptr: ?*anyopaque,
        _: Allocator,
        options: *temporal.client.Options,
    ) temporal.Plugin.ConfigureError!void {
        const o: *OptionsObserver = @ptrCast(@alignCast(ptr.?));
        const a = o.arena.allocator();
        o.api_key = try a.dupe(u8, options.api_key);
        if (options.tls) |t| {
            o.tls = .{
                .server_root_ca_cert = try a.dupe(u8, t.server_root_ca_cert),
                .server_name = try a.dupe(u8, t.server_name),
                .client_cert = try a.dupe(u8, t.client_cert),
                .client_private_key = try a.dupe(u8, t.client_private_key),
                .server_root_ca_cert_path = try a.dupe(u8, t.server_root_ca_cert_path),
                .client_cert_path = try a.dupe(u8, t.client_cert_path),
                .client_private_key_path = try a.dupe(u8, t.client_private_key_path),
            };
        }
    }
};

const MockSecretsServer = struct {
    io: Io,
    listener: Io.net.Server,
    serving: ?Io.Future(void) = null,
    mutex: Io.Mutex = .init,
    request_count: usize = 0,
    endpoint_buf: [64]u8 = undefined,

    const api_key_response =
        \\{"SecretString":"prod-api-key-value"}
    ;
    const mtls_response =
        \\{"SecretString":"{\"client_cert\":\"PROD-CLIENT-CERT\",\"client_key\":\"PROD-CLIENT-KEY\",\"server_ca\":\"PROD-SERVER-CA\"}"}
    ;

    fn start(s: *MockSecretsServer) anyerror!void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        s.* = .{
            .io = testing.io,
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
        };
        errdefer s.listener.deinit(s.io);
        s.serving = try s.io.concurrent(serve, .{s});
    }

    fn stop(s: *MockSecretsServer) void {
        if (s.serving) |*f| f.cancel(s.io);
        s.listener.deinit(s.io);
    }

    fn endpoint(s: *MockSecretsServer) []const u8 {
        const port = s.listener.socket.address.getPort();
        return std.mem.print(&s.endpoint_buf, "http://127.0.0.1:{d}", .{port}) catch unreachable;
    }

    fn count(s: *MockSecretsServer) usize {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.request_count;
    }

    fn serve(s: *MockSecretsServer) void {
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

    fn serveConnection(s: *MockSecretsServer, stream: Io.net.Stream) Io.Cancelable!void {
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

    fn handle(s: *MockSecretsServer, arena: Allocator, request: *http.Server.Request) anyerror!void {
        var transfer: [4096]u8 = undefined;
        const body = try (try request.readerExpectContinue(&transfer)).allocRemaining(arena, .unlimited);

        const parsed = try std.json.parseFromSlice(std.json.Value, arena, body, .{});
        defer parsed.deinit();
        const obj = switch (parsed.value) {
            .object => |o| o,
            else => return request.respond("{}", .{ .status = .bad_request }),
        };
        const secret_id = switch (obj.get("SecretId") orelse return request.respond("{}", .{ .status = .bad_request })) {
            .string => |str| str,
            else => return request.respond("{}", .{ .status = .bad_request }),
        };

        {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            s.request_count += 1;
        }

        const response_body: []const u8 = if (std.mem.eql(u8, secret_id, "temporal/prod/api-key"))
            api_key_response
        else if (std.mem.eql(u8, secret_id, "temporal/prod/mtls"))
            mtls_response
        else
            return request.respond("{}", .{ .status = .not_found });

        try request.respond(response_body, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/x-amz-json-1.1" }},
        });
    }
};

test "aws_secrets_manager: loadOptions and plugin populate api_key and TLS fields" {
    var server: MockSecretsServer = undefined;
    try server.start();
    defer server.stop();

    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    try env_map.put("AWS_ACCESS_KEY_ID", "TESTACCESSKEYID00001");
    try env_map.put("AWS_SECRET_ACCESS_KEY", "test-secret-access-key-00000000000000001");
    try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL", server.endpoint());

    const config_data =
        \\[profile.prod]
        \\address = "my-namespace.a1b2c.tmprl.cloud:7233"
        \\namespace = "my-namespace.a1b2c"
        \\
        \\[profile.prod.ext.aws_secrets_manager]
        \\api_key_id = "temporal/prod/api-key"
        \\region = "us-east-1"
        \\
        \\[profile.prod.ext.aws_secrets_manager.tls]
        \\client_cert_id = "temporal/prod/mtls"
        \\client_cert_json_key = "client_cert"
        \\client_key_id = "temporal/prod/mtls"
        \\client_key_json_key = "client_key"
        \\server_ca_cert_id = "temporal/prod/mtls"
        \\server_ca_cert_json_key = "server_ca"
        \\
    ;

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var loaded: temporal.client.Options = .{};
    try loadAndInitWithAwsSecrets(testing.allocator, testing.io, arena.allocator(), config_data, &env_map, &loaded);

    try testing.expectEqualStrings("prod-api-key-value", loaded.api_key);
    const loaded_tls = loaded.tls.?;
    try testing.expectEqualStrings("PROD-CLIENT-CERT", loaded_tls.client_cert);
    try testing.expectEqualStrings("PROD-CLIENT-KEY", loaded_tls.client_private_key);
    try testing.expectEqualStrings("PROD-SERVER-CA", loaded_tls.server_root_ca_cert);
    // Per-load deduplication fetches the shared mTLS secret only once (2 requests total).
    try testing.expectEqual(@as(usize, 2), server.count());

    var observer: OptionsObserver = .init();
    defer observer.deinit();
    try initClientWithAwsSecretsPlugin(testing.allocator, testing.io, &env_map, &observer);

    try testing.expectEqualStrings("prod-api-key-value", observer.api_key);
    const plugin_tls = observer.tls.?;
    try testing.expectEqualStrings("PROD-CLIENT-CERT", plugin_tls.client_cert);
    try testing.expectEqualStrings("PROD-CLIENT-KEY", plugin_tls.client_private_key);
}
