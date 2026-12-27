//! README.md examples. The code between `// example: <id>` and `// end-example` is copied into
//! README.md by `zig build readme`; edit it here, never in README.md.

const std = @import("std");
const temporal = @import("temporal");
const aws_secrets_manager = @import("temporal_aws_secrets_manager");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const testing = std.testing;

const OptionsObserver = struct {
    arena: Allocator,
    api_key: []const u8 = "",
    client_cert: []const u8 = "",
    client_private_key: []const u8 = "",

    fn configureClient(
        ptr: ?*anyopaque,
        _: Allocator,
        options: *temporal.client.Options,
    ) temporal.Plugin.ConfigureError!void {
        const o: *OptionsObserver = @ptrCast(@alignCast(ptr.?));
        o.api_key = try o.arena.dupe(u8, options.api_key);
        if (options.tls) |t| {
            o.client_cert = try o.arena.dupe(u8, t.client_cert);
            o.client_private_key = try o.arena.dupe(u8, t.client_private_key);
        }
    }
};

fn serveSecrets(io: Io, listener: *Io.net.Server, request_count: *std.atomic.Value(usize)) void {
    var group: Io.Group = .init;
    defer group.cancel(io);
    while (true) {
        const stream = listener.accept(io) catch return;
        group.concurrent(io, serveSecretsConnection, .{ io, stream, request_count }) catch {
            stream.close(io);
            return;
        };
    }
}

fn serveSecretsConnection(io: Io, stream: Io.net.Stream, request_count: *std.atomic.Value(usize)) Io.Cancelable!void {
    defer stream.close(io);
    var recv_buffer: [8192]u8 = undefined;
    var send_buffer: [4096]u8 = undefined;
    var conn_reader = stream.reader(io, &recv_buffer);
    var conn_writer = stream.writer(io, &send_buffer);
    var server = http.Server.init(&conn_reader.interface, &conn_writer.interface);
    while (server.reader.state == .ready) {
        var request = server.receiveHead() catch return;
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        handleSecretRequest(arena_state.allocator(), &request, request_count) catch return;
    }
}

fn handleSecretRequest(arena: Allocator, request: *http.Server.Request, request_count: *std.atomic.Value(usize)) anyerror!void {
    var transfer: [4096]u8 = undefined;
    const body = try (try request.readerExpectContinue(&transfer)).allocRemaining(arena, .unlimited);
    const req = try std.json.parseFromSliceLeaky(struct { SecretId: []const u8 }, arena, body, .{ .ignore_unknown_fields = true });
    _ = request_count.fetchAdd(1, .monotonic);

    const response_body: []const u8 = if (std.mem.eql(u8, req.SecretId, "temporal/prod/api-key"))
        \\{"SecretString":"prod-api-key-value"}
    else if (std.mem.eql(u8, req.SecretId, "temporal/prod/mtls"))
        \\{"SecretString":"{\"client_cert\":\"PROD-CLIENT-CERT\",\"client_key\":\"PROD-CLIENT-KEY\",\"server_ca\":\"PROD-SERVER-CA\"}"}
    else
        return request.respond("{}", .{ .status = .not_found });

    try request.respond(response_body, .{
        .status = .ok,
        .extra_headers = &.{.{ .name = "content-type", .value = "application/x-amz-json-1.1" }},
    });
}

test "aws_secrets_manager: loadOptions and plugin populate api_key and TLS fields" {
    const gpa = testing.allocator;
    const io = testing.io;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var listener = try (try Io.net.IpAddress.parse("127.0.0.1", 0)).listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    var request_count: std.atomic.Value(usize) = .init(0);
    var serving = try io.concurrent(serveSecrets, .{ io, &listener, &request_count });
    defer serving.cancel(io);
    const endpoint = try arena.print("http://127.0.0.1:{d}", .{listener.socket.address.getPort()});

    var env_map: std.process.Environ.Map = .init(gpa);
    defer env_map.deinit();
    try env_map.put("AWS_ACCESS_KEY_ID", "TESTACCESSKEYID00001");
    try env_map.put("AWS_SECRET_ACCESS_KEY", "test-secret-access-key-00000000000000001");
    try env_map.put("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL", endpoint);
    const env: ?*const std.process.Environ.Map = &env_map;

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

    {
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

        try testing.expectEqualStrings("prod-api-key-value", options.api_key);
        const loaded_tls = options.tls.?;
        try testing.expectEqualStrings("PROD-CLIENT-CERT", loaded_tls.client_cert);
        try testing.expectEqualStrings("PROD-CLIENT-KEY", loaded_tls.client_private_key);
        try testing.expectEqualStrings("PROD-SERVER-CA", loaded_tls.server_root_ca_cert);
        // Per-load deduplication fetches the shared mTLS secret only once (2 requests total).
        try testing.expectEqual(@as(usize, 2), request_count.load(.monotonic));
    }

    {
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

        var observer: OptionsObserver = .{ .arena = arena };
        var observed = try temporal.client.Client.init(gpa, io, .{
            .host_port = "my-namespace.a1b2c.tmprl.cloud:7233",
            .namespace = "my-namespace.a1b2c",
            .plugins = &.{ ext.plugin(), .{
                .name = "readme-aws-secrets-observer",
                .ptr = &observer,
                .configureClient = OptionsObserver.configureClient,
            } },
        });
        defer observed.close();

        try testing.expectEqualStrings("prod-api-key-value", observer.api_key);
        try testing.expectEqualStrings("PROD-CLIENT-CERT", observer.client_cert);
        try testing.expectEqualStrings("PROD-CLIENT-KEY", observer.client_private_key);
    }
}
