//! Dedicated Cloud Operations API client (`CloudOperationsClient`): defaults, header
//! injection (`temporal-cloud-api-version`, API key Bearer authorization, custom headers),
//! typed CloudService protobuf round-trips, UTF-8 validation, gRPC status mapping,
//! per-call `withRpcOptions` views, credential/header updates, and dev-server integration.

const std = @import("std");
const client_mod = @import("client.zig");
const bridge = @import("bridge.zig");
const proto = @import("proto.zig");
const testing_mod = @import("testing.zig");
const CloudOperationsClient = client_mod.CloudOperationsClient;
const GrpcRequest = bridge.Connection.GrpcRequest;

const testing = std.testing;
const cloudservice = proto.temporal.api.cloud.cloudservice.v1;
const cloud_operation = proto.temporal.api.cloud.operation.v1;
const cloud_resource = proto.temporal.api.cloud.resource.v1;

/// Nothing listens here: the in-process tests serve the client's calls themselves.
const closed_port = "127.0.0.1:1";

fn encodeMessage(arena: std.mem.Allocator, message: anytype) ![]const u8 {
    var out: std.Io.Writer.Allocating = .init(arena);
    try message.encode(&out.writer, arena);
    return out.written();
}

/// Decodes a binary header's value as gRPC sends it, base64 with or without padding.
fn decodeBinaryHeader(buf: []u8, sent: []const u8) ![]const u8 {
    const unpadded = std.mem.trimEnd(u8, sent, "=");
    const decoder = std.base64.standard_no_pad.Decoder;
    const out = buf[0..try decoder.calcSizeForSlice(unpadded)];
    try decoder.decode(out, unpadded);
    return out;
}

/// Serves a CloudOperationsClient's calls in Zig: answers GetSystemInfo, records the service,
/// RPC name, request bytes, and selected headers of every other call, and replies with either
/// a configured status/message or a custom handler's response bytes.
const MockCloudServer = struct {
    status_code: u32 = 0,
    message: []const u8 = "answered by mock cloud server",
    /// Serialized response bytes when `status_code == 0` and `responder == null`.
    response_proto: []const u8 = "",
    /// Optional per-RPC responder for typed request/response round-trip tests.
    responder: ?*const fn (arena: std.mem.Allocator, rpc: []const u8, req_bytes: []const u8) anyerror![]const u8 = null,

    mutex: std.Io.Mutex = .init,
    calls: usize = 0,
    last_service: ?[]u8 = null,
    last_rpc: ?[]u8 = null,
    values: [names.len]?[]u8 = @splat(null),
    override: bridge.Connection.GrpcOverride = .{ .handle = handle },

    const names = [_][]const u8{
        "temporal-cloud-api-version",
        "authorization",
        "x-tenant",
        "x-caller",
        "x-call",
        "x-shared",
        "trace-bin",
        "grpc-timeout",
    };

    fn deinit(s: *MockCloudServer) void {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        if (s.last_service) |v| testing.allocator.free(v);
        s.last_service = null;
        if (s.last_rpc) |v| testing.allocator.free(v);
        s.last_rpc = null;
        for (&s.values) |*v| {
            if (v.*) |b| testing.allocator.free(b);
            v.* = null;
        }
    }

    const Plan = struct {
        status_code: u32,
        message: []const u8,
        response_proto: []const u8,
        responder: ?*const fn (arena: std.mem.Allocator, rpc: []const u8, req_bytes: []const u8) anyerror![]const u8,
    };

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *MockCloudServer = @ptrCast(@alignCast(ctx.?));
        if (std.mem.eql(u8, req.rpc(), "GetSystemInfo")) return req.respond(testing.allocator, .{});
        const plan = s.record(req) catch return req.respond(testing.allocator, .{ .status_code = 13, .message = "recording failed" });
        if (plan.status_code != 0) {
            return req.respond(testing.allocator, .{ .status_code = plan.status_code, .message = plan.message });
        }
        if (plan.responder) |respond_fn| {
            var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena_state.deinit();
            const out = respond_fn(arena_state.allocator(), req.rpc(), req.proto()) catch |err| {
                var buf: [128]u8 = undefined;
                const msg = std.fmt.bufPrint(&buf, "responder failed: {t}", .{err}) catch "responder failed";
                return req.respond(testing.allocator, .{ .status_code = 13, .message = msg });
            };
            return req.respond(testing.allocator, .{ .status_code = 0, .proto = out });
        }
        req.respond(testing.allocator, .{ .status_code = 0, .proto = plan.response_proto });
    }

    fn record(s: *MockCloudServer, req: GrpcRequest) error{OutOfMemory}!Plan {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        s.calls += 1;
        if (s.last_service) |v| testing.allocator.free(v);
        s.last_service = try testing.allocator.dupe(u8, req.service());
        if (s.last_rpc) |v| testing.allocator.free(v);
        s.last_rpc = try testing.allocator.dupe(u8, req.rpc());
        for (names, &s.values) |name, *v| {
            if (v.*) |b| testing.allocator.free(b);
            v.* = null;
            if (req.header(name)) |found| v.* = try testing.allocator.dupe(u8, found);
        }
        return .{
            .status_code = s.status_code,
            .message = s.message,
            .response_proto = s.response_proto,
            .responder = s.responder,
        };
    }

    fn setAnswer(s: *MockCloudServer, status_code: u32, message: []const u8) void {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        s.status_code = status_code;
        s.message = message;
    }

    fn callCount(s: *MockCloudServer) usize {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return s.calls;
    }

    fn service(s: *MockCloudServer, arena: std.mem.Allocator) error{OutOfMemory}!?[]u8 {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        return if (s.last_service) |v| try arena.dupe(u8, v) else null;
    }

    fn value(s: *MockCloudServer, arena: std.mem.Allocator, comptime name: []const u8) error{OutOfMemory}!?[]u8 {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        inline for (names, 0..) |n, i| if (comptime std.mem.eql(u8, n, name)) {
            return if (s.values[i]) |v| try arena.dupe(u8, v) else null;
        };
        @compileError("not recorded: " ++ name);
    }
};

/// Connects an unconnected `CloudOperationsClient` (from `init`) to `server`, preserving
/// the headers and API key prepared by `CloudOperationsClient.init` (or `updateHeaders` /
/// `updateApiKey`).
fn connectToMock(c: *CloudOperationsClient, server: *MockCloudServer) !void {
    server.override.ctx = server;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    c.client.shared.connection_mutex.lockUncancelable(testing.io);
    const pending = c.client.shared.pending_connection.?.options;
    var ascii_list: std.ArrayList(bridge.bytes.MetadataEntry) = .empty;
    var binary_list: std.ArrayList(bridge.bytes.MetadataEntry) = .empty;
    for (pending.headers) |h| {
        if (std.ascii.endsWithIgnoreCase(h.key, "-bin")) {
            try binary_list.append(arena, .{ .key = try arena.dupe(u8, h.key), .value = try arena.dupe(u8, h.value) });
        } else {
            try ascii_list.append(arena, .{ .key = try arena.dupe(u8, h.key), .value = try arena.dupe(u8, h.value) });
        }
    }
    const api_key = try arena.dupe(u8, pending.api_key);
    c.client.shared.connection_mutex.unlock(testing.io);

    const conn = try bridge.Connection.connect(testing.allocator, testing.io, c.client.shared.runtime, .{
        .target_url = "http://" ++ closed_port,
        .identity = c.client.identity,
        .api_key = api_key,
        .metadata = ascii_list.items,
        .binary_metadata = binary_list.items,
        .grpc_override = &server.override,
        .retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 3, .max_elapsed_time_ms = 0 },
    }, null);
    c.client.shared.connection_mutex.lockUncancelable(testing.io);
    c.client.shared.connection = conn;
    c.client.shared.connection_mutex.unlock(testing.io);
}

fn findHeader(headers: []const bridge.bytes.MetadataEntry, key: []const u8) ?[]const u8 {
    for (headers) |h| {
        if (std.ascii.eqlIgnoreCase(h.key, key)) return h.value;
    }
    return null;
}

test "CloudOperationsClient.Options defaults and overrides" {
    const defaults: CloudOperationsClient.Options = .{};
    try testing.expectEqualStrings("saas-api.tmprl.cloud:443", defaults.host_port);
    try testing.expectEqualStrings(CloudOperationsClient.default_host_port, defaults.host_port);
    try testing.expectEqualStrings("v0.17.0", defaults.version);
    try testing.expectEqualStrings(CloudOperationsClient.default_version, defaults.version);
    try testing.expect(defaults.tls != null);
    try testing.expectEqualStrings("", defaults.tls.?.server_root_ca_cert);
    try testing.expectEqualStrings("", defaults.tls.?.server_name);
    try testing.expectEqualStrings("", defaults.tls.?.client_cert);
    try testing.expectEqualStrings("", defaults.tls.?.client_private_key);

    // Lazy init with default host_port, TLS, and version makes no network call.
    var default_client = try CloudOperationsClient.init(testing.allocator, testing.io, .{ .core_log_level = null });
    defer default_client.close();
    const default_pending = default_client.client.shared.pending_connection.?.options;
    try testing.expectEqualStrings("saas-api.tmprl.cloud:443", default_pending.host_port);
    try testing.expect(default_pending.tls != null);
    try testing.expectEqualStrings("v0.17.0", findHeader(default_pending.headers, "temporal-cloud-api-version").?);

    // Plaintext and custom host_port, version, api_key, and headers overrides.
    var custom = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .api_key = "cloud-secret",
        .version = "2024-10-01-00",
        .headers = &.{.{ .key = "x-tenant", .value = "acme" }},
        .core_log_level = null,
        .rpc_timeout = .fromSeconds(7),
    });
    defer custom.close();
    const custom_pending = custom.client.shared.pending_connection.?.options;
    try testing.expectEqualStrings(closed_port, custom_pending.host_port);
    try testing.expect(custom_pending.tls == null);
    try testing.expectEqualStrings("cloud-secret", custom_pending.api_key);
    try testing.expectEqualStrings("2024-10-01-00", findHeader(custom_pending.headers, "temporal-cloud-api-version").?);
    try testing.expectEqualStrings("acme", findHeader(custom_pending.headers, "x-tenant").?);
    try testing.expectEqual(@as(u32, 7000), custom.client.rpc_timeout_ms);

    // Invalid options (version, headers, api_key, rpc_timeout) are rejected with error.InvalidOptions.
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    try testing.expectError(error.InvalidOptions, CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .version = "v0.17.0\nbad",
        .logger = recorder.sink(),
        .core_log_level = null,
    }));
    try testing.expectError(error.InvalidOptions, CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .version = "v0.17.\xff",
        .logger = recorder.sink(),
        .core_log_level = null,
    }));
    try testing.expectError(error.InvalidOptions, CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .api_key = "bad\xffkey",
        .logger = recorder.sink(),
        .core_log_level = null,
    }));
    try testing.expectError(error.InvalidOptions, CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .headers = &.{.{ .key = "bad header", .value = "v" }},
        .logger = recorder.sink(),
        .core_log_level = null,
    }));
    try testing.expectError(error.InvalidOptions, CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .headers = &.{
            .{ .key = "temporal-cloud-api-version", .value = "v0.17.0" },
            .{ .key = "Temporal-Cloud-Api-Version", .value = "v0.18.0" },
        },
        .logger = recorder.sink(),
        .core_log_level = null,
    }));
    try testing.expectError(error.InvalidOptions, CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .rpc_timeout = .zero,
        .logger = recorder.sink(),
        .core_log_level = null,
    }));
}

test "CloudOperationsClient injects temporal-cloud-api-version and api_key Bearer authorization" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Default version + api_key + extra ASCII and binary headers.
    {
        var server: MockCloudServer = .{};
        defer server.deinit();
        var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
            .host_port = closed_port,
            .tls = null,
            .api_key = "my-cloud-key",
            .headers = &.{
                .{ .key = "x-tenant", .value = "blue" },
                .{ .key = "trace-bin", .value = "\x00\xffz" },
            },
            .core_log_level = null,
        });
        defer cloud.close();
        try connectToMock(&cloud, &server);

        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expectEqualStrings("temporal.api.cloud.cloudservice.v1.CloudService", (try server.service(arena)).?);
        try testing.expectEqualStrings("v0.17.0", (try server.value(arena, "temporal-cloud-api-version")).?);
        try testing.expectEqualStrings("Bearer my-cloud-key", (try server.value(arena, "authorization")).?);
        try testing.expectEqualStrings("blue", (try server.value(arena, "x-tenant")).?);
        var buf: [32]u8 = undefined;
        try testing.expectEqualStrings("\x00\xffz", try decodeBinaryHeader(&buf, (try server.value(arena, "trace-bin")).?));
    }

    // Empty version omits temporal-cloud-api-version.
    {
        var server: MockCloudServer = .{};
        defer server.deinit();
        var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
            .host_port = closed_port,
            .tls = null,
            .version = "",
            .api_key = "key-no-version",
            .core_log_level = null,
        });
        defer cloud.close();
        try connectToMock(&cloud, &server);

        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expect((try server.value(arena, "temporal-cloud-api-version")) == null);
        try testing.expectEqualStrings("Bearer key-no-version", (try server.value(arena, "authorization")).?);
    }

    // Options.headers specifying Temporal-Cloud-Api-Version in mixed case overrides Options.version.
    {
        var server: MockCloudServer = .{};
        defer server.deinit();
        var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
            .host_port = closed_port,
            .tls = null,
            .version = "v0.17.0",
            .headers = &.{.{ .key = "Temporal-Cloud-Api-Version", .value = "v0.18.0" }},
            .core_log_level = null,
        });
        defer cloud.close();
        try connectToMock(&cloud, &server);

        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expectEqualStrings("v0.18.0", (try server.value(arena, "temporal-cloud-api-version")).?);
    }
}

test "CloudOperationsClient.call round-trips typed CloudService protobuf requests and responses" {
    const responder = struct {
        fn handle(arena: std.mem.Allocator, rpc: []const u8, req_bytes: []const u8) ![]const u8 {
            var reader: std.Io.Reader = .fixed(req_bytes);
            if (std.mem.eql(u8, rpc, "GetNamespaces")) {
                const req = try cloudservice.GetNamespacesRequest.decode(&reader, arena);
                try testing.expectEqual(@as(i32, 25), req.page_size);
                try testing.expectEqualStrings("tok-1", req.page_token);
                try testing.expectEqualStrings("orders", req.name);
                var resp: cloudservice.GetNamespacesResponse = .{ .next_page_token = "tok-2" };
                try resp.namespaces.append(arena, .{
                    .namespace = "orders.a1b2c",
                    .resource_version = "rv-1",
                    .state = cloud_resource.ResourceState.RESOURCE_STATE_ACTIVE,
                    .active_region = "aws-us-east-1",
                });
                return encodeMessage(arena, resp);
            }
            if (std.mem.eql(u8, rpc, "GetNamespace")) {
                const req = try cloudservice.GetNamespaceRequest.decode(&reader, arena);
                try testing.expectEqualStrings("orders.a1b2c", req.namespace);
                return encodeMessage(arena, cloudservice.GetNamespaceResponse{
                    .namespace = .{
                        .namespace = "orders.a1b2c",
                        .resource_version = "rv-9",
                        .state = cloud_resource.ResourceState.RESOURCE_STATE_ACTIVE,
                    },
                });
            }
            if (std.mem.eql(u8, rpc, "GetAsyncOperation")) {
                const req = try cloudservice.GetAsyncOperationRequest.decode(&reader, arena);
                try testing.expectEqualStrings("op-42", req.async_operation_id);
                return encodeMessage(arena, cloudservice.GetAsyncOperationResponse{
                    .async_operation = .{
                        .id = "op-42",
                        .state = cloud_operation.AsyncOperation.State.STATE_FULFILLED,
                        .operation_type = "create-namespace",
                    },
                });
            }
            return error.UnexpectedRpc;
        }
    }.handle;

    var server: MockCloudServer = .{ .responder = responder };
    defer server.deinit();
    var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .api_key = "cloud-key",
        .core_log_level = null,
    });
    defer cloud.close();
    try connectToMock(&cloud, &server);

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var failure: ?client_mod.RpcFailure = .{ .code = .internal, .message = "stale", .details = "" };
    const list = try cloud.call("GetNamespaces", arena, .{
        .page_size = 25,
        .page_token = "tok-1",
        .name = "orders",
    }, &failure);
    try testing.expect(failure == null);
    try testing.expectEqualStrings("tok-2", list.next_page_token);
    try testing.expectEqual(@as(usize, 1), list.namespaces.items.len);
    try testing.expectEqualStrings("orders.a1b2c", list.namespaces.items[0].namespace);
    try testing.expectEqualStrings("aws-us-east-1", list.namespaces.items[0].active_region);
    try testing.expectEqual(cloud_resource.ResourceState.RESOURCE_STATE_ACTIVE, list.namespaces.items[0].state);

    const ns = try cloud.call("GetNamespace", arena, .{ .namespace = "orders.a1b2c" }, &failure);
    try testing.expect(failure == null);
    try testing.expectEqualStrings("orders.a1b2c", ns.namespace.?.namespace);
    try testing.expectEqualStrings("rv-9", ns.namespace.?.resource_version);

    const op = try cloud.call("GetAsyncOperation", arena, .{ .async_operation_id = "op-42" }, &failure);
    try testing.expect(failure == null);
    try testing.expectEqualStrings("op-42", op.async_operation.?.id);
    try testing.expectEqual(cloud_operation.AsyncOperation.State.STATE_FULFILLED, op.async_operation.?.state);
    try testing.expectEqualStrings("create-namespace", op.async_operation.?.operation_type);
}

test "CloudOperationsClient.call validates UTF-8 before connecting and maps gRPC statuses to CallServiceError" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Unconnected: invalid UTF-8 fails locally without attempting a connection.
    var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .core_log_level = null,
    });
    defer cloud.close();

    var failure: ?client_mod.RpcFailure = null;
    try testing.expectError(error.InvalidArgument, cloud.call("GetNamespace", arena, .{ .namespace = "bad\xff" }, &failure));
    try testing.expect(cloud.client.shared.connection == null);
    try testing.expectEqual(client_mod.RpcCode.invalid_argument, failure.?.code.?);
    try testing.expectEqualStrings("the request's field namespace is not valid UTF-8; no call was made", failure.?.message);

    // Connected: invalid UTF-8 makes zero RPCs; gRPC statuses map to CallServiceError + RpcFailure.
    var server: MockCloudServer = .{};
    defer server.deinit();
    try connectToMock(&cloud, &server);

    try testing.expectError(error.InvalidArgument, cloud.call("GetAsyncOperation", arena, .{ .async_operation_id = "op\xc0" }, &failure));
    try testing.expectEqual(@as(usize, 0), server.callCount());
    try testing.expectEqualStrings("the request's field async_operation_id is not valid UTF-8; no call was made", failure.?.message);

    const cases = [_]struct { code: u32, message: []const u8 = "cloud error", err: client_mod.CallServiceError }{
        .{ .code = 1, .message = "Timeout expired", .err = error.DeadlineExceeded },
        .{ .code = 3, .err = error.InvalidArgument },
        .{ .code = 4, .err = error.DeadlineExceeded },
        .{ .code = 5, .err = error.NotFound },
        .{ .code = 7, .err = error.PermissionDenied },
        .{ .code = 12, .err = error.Unimplemented },
        .{ .code = 13, .err = error.Internal },
        .{ .code = 14, .err = error.Unavailable },
        .{ .code = 16, .err = error.Unauthenticated },
    };
    for (cases) |case| {
        server.setAnswer(case.code, case.message);
        failure = null;
        try testing.expectError(case.err, cloud.call("GetNamespaces", arena, .{}, &failure));
        try testing.expectEqual(@as(client_mod.RpcCode, @fromBackingInt(@intCast(case.code))), failure.?.code.?);
        try testing.expectEqualStrings(case.message, failure.?.message);
    }
}

test "CloudOperationsClient.withRpcOptions returns a borrowed view preserving or overriding version" {
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var server: MockCloudServer = .{ .status_code = 14, .message = "try again" };
    defer server.deinit();
    var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .api_key = "cloud-key",
        .headers = &.{.{ .key = "x-shared", .value = "client" }},
        .rpc_timeout = .fromSeconds(30),
        .logger = recorder.sink(),
        .core_log_level = null,
    });
    defer cloud.close();
    try connectToMock(&cloud, &server);

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Base client makes one attempt and sends default version + client headers.
    try testing.expectError(error.Unavailable, cloud.call("GetNamespaces", arena, .{}, null));
    try testing.expectEqual(@as(usize, 1), server.callCount());
    try testing.expectEqualStrings("v0.17.0", (try server.value(arena, "temporal-cloud-api-version")).?);
    try testing.expectEqualStrings("client", (try server.value(arena, "x-shared")).?);
    try testing.expectEqualStrings("30000000u", (try server.value(arena, "grpc-timeout")).?);

    // View overrides timeout, retry, metadata, and binary_metadata while preserving temporal-cloud-api-version.
    var view = try cloud.withRpcOptions(.{
        .timeout = .fromSeconds(4),
        .retry = true,
        .metadata = &.{ .{ .key = "x-call", .value = "per-call" }, .{ .key = "x-shared", .value = "view" } },
        .binary_metadata = &.{.{ .key = "trace-bin", .value = "\x00\xffz" }},
    });
    try testing.expectError(error.Unavailable, view.call("GetNamespaces", arena, .{}, null));
    try testing.expect(server.callCount() > 2);
    try testing.expectEqualStrings("v0.17.0", (try server.value(arena, "temporal-cloud-api-version")).?);
    try testing.expectEqualStrings("Bearer cloud-key", (try server.value(arena, "authorization")).?);
    try testing.expectEqualStrings("per-call", (try server.value(arena, "x-call")).?);
    try testing.expectEqualStrings("view", (try server.value(arena, "x-shared")).?);
    try testing.expectEqualStrings("AP96", (try server.value(arena, "trace-bin")).?);
    try testing.expectEqualStrings("4000000u", (try server.value(arena, "grpc-timeout")).?);

    // Closing the borrowed view is a no-op and leaves the parent usable.
    view.close();

    // View explicitly overriding temporal-cloud-api-version in RpcOptions.metadata.
    server.setAnswer(0, "");
    var override_view = try cloud.withRpcOptions(.{
        .metadata = &.{.{ .key = "temporal-cloud-api-version", .value = "v0.18.0" }},
    });
    defer override_view.close();
    _ = try override_view.call("GetNamespaces", arena, .{}, null);
    try testing.expectEqualStrings("v0.18.0", (try server.value(arena, "temporal-cloud-api-version")).?);

    // Parent still sends original version and client headers.
    _ = try cloud.call("GetNamespaces", arena, .{}, null);
    try testing.expectEqualStrings("v0.17.0", (try server.value(arena, "temporal-cloud-api-version")).?);
    try testing.expectEqualStrings("client", (try server.value(arena, "x-shared")).?);
    try testing.expect((try server.value(arena, "x-call")) == null);
    try testing.expectEqualStrings("30000000u", (try server.value(arena, "grpc-timeout")).?);

    // Invalid RpcOptions returns error.InvalidOptions.
    try testing.expectError(error.InvalidOptions, cloud.withRpcOptions(.{ .timeout = .zero }));
    try testing.expectError(error.InvalidOptions, cloud.withRpcOptions(.{
        .metadata = &.{.{ .key = "trace-bin", .value = "ascii-disallows-bin" }},
    }));
}

test "CloudOperationsClient.updateApiKey and updateHeaders work connected and unconnected without mutating on error" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Unconnected client.
    var recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .api_key = "key-1",
        .version = "v0.17.0",
        .logger = recorder.sink(),
        .core_log_level = null,
    });
    defer cloud.close();

    try cloud.updateApiKey("key-2");
    try testing.expectEqualStrings("key-2", cloud.client.shared.pending_connection.?.options.api_key);
    try testing.expectError(error.InvalidOptions, cloud.updateApiKey("bad\xff"));
    try testing.expectEqualStrings("key-2", cloud.client.shared.pending_connection.?.options.api_key);

    try cloud.updateHeaders(&.{.{ .key = "x-tenant", .value = "blue" }});
    {
        const headers = cloud.client.shared.pending_connection.?.options.headers;
        try testing.expectEqualStrings("v0.17.0", findHeader(headers, "temporal-cloud-api-version").?);
        try testing.expectEqualStrings("blue", findHeader(headers, "x-tenant").?);
    }
    try testing.expectError(error.InvalidOptions, cloud.updateHeaders(&.{.{ .key = "x-tenant", .value = "\xc3\xa9" }}));
    {
        const headers = cloud.client.shared.pending_connection.?.options.headers;
        try testing.expectEqualStrings("v0.17.0", findHeader(headers, "temporal-cloud-api-version").?);
        try testing.expectEqualStrings("blue", findHeader(headers, "x-tenant").?);
    }

    // Connected client receives the unconnected updates and supports live updates.
    var server: MockCloudServer = .{};
    defer server.deinit();
    try connectToMock(&cloud, &server);

    _ = try cloud.call("GetNamespaces", arena, .{}, null);
    try testing.expectEqualStrings("Bearer key-2", (try server.value(arena, "authorization")).?);
    try testing.expectEqualStrings("v0.17.0", (try server.value(arena, "temporal-cloud-api-version")).?);
    try testing.expectEqualStrings("blue", (try server.value(arena, "x-tenant")).?);

    // Live updateApiKey and invalid updateApiKey preserving previous key.
    try cloud.updateApiKey("key-3");
    try testing.expectError(error.InvalidOptions, cloud.updateApiKey("\xc0"));
    _ = try cloud.call("GetNamespaces", arena, .{}, null);
    try testing.expectEqualStrings("Bearer key-3", (try server.value(arena, "authorization")).?);

    // Live updateHeaders preserves version header, adds binary header; invalid update leaves state untouched.
    try cloud.updateHeaders(&.{
        .{ .key = "x-tenant", .value = "green" },
        .{ .key = "trace-bin", .value = "\x01\x02\n" },
    });
    try testing.expectError(error.InvalidOptions, cloud.updateHeaders(&.{.{ .key = "bad header", .value = "x" }}));
    _ = try cloud.call("GetNamespaces", arena, .{}, null);
    try testing.expectEqualStrings("v0.17.0", (try server.value(arena, "temporal-cloud-api-version")).?);
    try testing.expectEqualStrings("green", (try server.value(arena, "x-tenant")).?);
    var buf: [32]u8 = undefined;
    try testing.expectEqualStrings("\x01\x02\n", try decodeBinaryHeader(&buf, (try server.value(arena, "trace-bin")).?));

    // Explicit temporal-cloud-api-version in updateHeaders (mixed case) overrides Options.version.
    try cloud.updateHeaders(&.{.{ .key = "Temporal-Cloud-Api-Version", .value = "v0.19.0" }});
    _ = try cloud.call("GetNamespaces", arena, .{}, null);
    try testing.expectEqualStrings("v0.19.0", (try server.value(arena, "temporal-cloud-api-version")).?);
    try testing.expect((try server.value(arena, "x-tenant")) == null);
    try testing.expect((try server.value(arena, "trace-bin")) == null);

    // Clearing headers restores Options.version.
    try cloud.updateHeaders(&.{});
    _ = try cloud.call("GetNamespaces", arena, .{}, null);
    try testing.expectEqualStrings("v0.17.0", (try server.value(arena, "temporal-cloud-api-version")).?);

    // When Options.version is empty, updateHeaders does not inject temporal-cloud-api-version.
    var no_ver = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .tls = null,
        .version = "",
        .core_log_level = null,
    });
    defer no_ver.close();
    try connectToMock(&no_ver, &server);
    try no_ver.updateHeaders(&.{.{ .key = "x-tenant", .value = "only" }});
    _ = try no_ver.call("GetNamespaces", arena, .{}, null);
    try testing.expect((try server.value(arena, "temporal-cloud-api-version")) == null);
    try testing.expectEqualStrings("only", (try server.value(arena, "x-tenant")).?);
}

test "CloudOperationsClient.updateHeaders preserves initial version from Options.headers" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Mixed-case version header in Options.headers overrides default Options.version and is
    // preserved across updateHeaders calls, including clearing headers.
    {
        var server: MockCloudServer = .{};
        defer server.deinit();
        var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
            .host_port = closed_port,
            .tls = null,
            .headers = &.{.{ .key = "Temporal-Cloud-Api-Version", .value = "v0.18.0" }},
            .core_log_level = null,
        });
        defer cloud.close();
        try connectToMock(&cloud, &server);

        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expectEqualStrings("v0.18.0", (try server.value(arena, "temporal-cloud-api-version")).?);

        try cloud.updateHeaders(&.{.{ .key = "x-caller", .value = "ops" }});
        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expectEqualStrings("v0.18.0", (try server.value(arena, "temporal-cloud-api-version")).?);
        try testing.expectEqualStrings("ops", (try server.value(arena, "x-caller")).?);

        try cloud.updateHeaders(&.{});
        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expectEqualStrings("v0.18.0", (try server.value(arena, "temporal-cloud-api-version")).?);
        try testing.expect((try server.value(arena, "x-caller")) == null);
    }

    // Repeated exact-case version headers in Options.headers keep the last value (matching
    // sdk-core's last-wins semantics) across updateHeaders calls.
    {
        var server: MockCloudServer = .{};
        defer server.deinit();
        var cloud = try CloudOperationsClient.init(testing.allocator, testing.io, .{
            .host_port = closed_port,
            .tls = null,
            .headers = &.{
                .{ .key = "temporal-cloud-api-version", .value = "v0.17.0" },
                .{ .key = "temporal-cloud-api-version", .value = "v0.20.0" },
            },
            .core_log_level = null,
        });
        defer cloud.close();
        try connectToMock(&cloud, &server);

        try cloud.updateHeaders(&.{.{ .key = "x-caller", .value = "ops" }});
        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expectEqualStrings("v0.20.0", (try server.value(arena, "temporal-cloud-api-version")).?);
        try testing.expectEqualStrings("ops", (try server.value(arena, "x-caller")).?);

        try cloud.updateHeaders(&.{});
        _ = try cloud.call("GetNamespaces", arena, .{}, null);
        try testing.expectEqualStrings("v0.20.0", (try server.value(arena, "temporal-cloud-api-version")).?);
        try testing.expect((try server.value(arena, "x-caller")) == null);
    }
}

fn startDevServer() !testing_mod.DevServer {
    return testing_mod.DevServer.start(testing.allocator, testing.io, .{});
}

test "CloudOperationsClient against a throwaway Temporal dev server" {
    var server = try startDevServer();
    defer server.stop(testing.io);

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Eager connect over plaintext with custom host_port, api_key, and version.
    var cloud = try CloudOperationsClient.connect(testing.allocator, testing.io, .{
        .host_port = server.address(),
        .tls = null,
        .api_key = "test-cloud-api-key",
        .version = "v0.17.0",
        .rpc_timeout = .fromSeconds(5),
        .core_log_level = null,
    });
    defer cloud.close();

    var failure: ?client_mod.RpcFailure = null;
    try testing.expectError(error.Unimplemented, cloud.call("GetNamespaces", arena, .{}, &failure));
    try testing.expectEqual(client_mod.RpcCode.unimplemented, failure.?.code.?);

    // Per-call deadline and metadata via withRpcOptions; closing the view does not close the client.
    var view = try cloud.withRpcOptions(.{
        .timeout = .fromSeconds(2),
        .metadata = &.{.{ .key = "x-request-id", .value = "dev-cloud-1" }},
    });
    failure = null;
    try testing.expectError(error.Unimplemented, view.call("GetNamespaces", arena, .{}, &failure));
    try testing.expectEqual(client_mod.RpcCode.unimplemented, failure.?.code.?);
    view.close();

    // Credential and header updates on a live dev-server connection, followed by another call.
    try cloud.updateApiKey("rotated-cloud-api-key");
    try cloud.updateHeaders(&.{.{ .key = "x-caller", .value = "integration-test" }});
    failure = null;
    try testing.expectError(error.Unimplemented, cloud.call("GetNamespaces", arena, .{}, &failure));
    try testing.expectEqual(client_mod.RpcCode.unimplemented, failure.?.code.?);

    // Lazy init connects on first call against the dev server.
    var lazy = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = server.address(),
        .tls = null,
        .api_key = "lazy-cloud-api-key",
        .version = "v0.17.0",
        .rpc_timeout = .fromSeconds(5),
        .core_log_level = null,
    });
    defer lazy.close();
    try testing.expect(lazy.client.shared.connection == null);
    failure = null;
    try testing.expectError(error.Unimplemented, lazy.call("GetNamespaces", arena, .{}, &failure));
    try testing.expectEqual(client_mod.RpcCode.unimplemented, failure.?.code.?);
    try testing.expect(lazy.client.shared.connection != null);

    // Connect deadline: a silent listener that never completes the handshake times out within rpc_timeout.
    const any: std.Io.net.IpAddress = try .parseIp4("127.0.0.1", 0);
    var silent = try any.listen(testing.io, .{});
    var listening = true;
    defer if (listening) silent.deinit(testing.io);
    var host_buf: [32]u8 = undefined;
    const silent_host = try std.fmt.bufPrint(&host_buf, "127.0.0.1:{d}", .{silent.socket.address.getPort()});
    var timed_recorder: testing_mod.LogRecorder = .init(testing.allocator, testing.io);
    defer timed_recorder.deinit();
    var timed = try CloudOperationsClient.init(testing.allocator, testing.io, .{
        .host_port = silent_host,
        .tls = .{},
        .rpc_timeout = .fromMilliseconds(100),
        .logger = timed_recorder.sink(),
        .core_log_level = null,
    });
    defer timed.close();
    const start = std.Io.Clock.awake.now(testing.io);
    try testing.expectError(error.ConnectFailed, timed.ensureConnected());
    try testing.expect(start.durationTo(std.Io.Clock.awake.now(testing.io)).nanoseconds < 10 * std.time.ns_per_s);

    // Close the silent listener and wait for the abandoned attempt to finish so `timed.close()` frees the runtime cleanly.
    listening = false;
    silent.deinit(testing.io);
    const wait_deadline: std.Io.Clock.Timestamp = .fromNow(testing.io, .{ .raw = .fromSeconds(30), .clock = .awake });
    if (timed.client.shared.connecting) |pending| {
        try pending.wait(wait_deadline, null);
    }
    for (timed.client.shared.abandoned_attempts.items) |pending| {
        try pending.wait(wait_deadline, null);
    }
}
