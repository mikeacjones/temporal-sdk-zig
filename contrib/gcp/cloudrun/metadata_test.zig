//! Unit tests for Cloud Run metadata resolution, loopback GCE metadata server lookup,
//! timeout/error fallback, and `IdPlugin` client/worker identity configuration.

const std = @import("std");
const temporal = @import("temporal");
const cloudrun = @import("root.zig");
const Io = std.Io;
const http = std.http;
const testing = std.testing;

const MockMetadataServer = struct {
    io: Io,
    listener: Io.net.Server,
    mode: Mode,
    serving: Io.Future(void) = undefined,
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator,
    request_count: usize = 0,
    last_flavor: ?[]const u8 = null,
    last_target: ?[]const u8 = null,
    last_accept_encoding: ?[]const u8 = null,
    received: Io.Event = .unset,
    release_silent: Io.Event = .unset,
    url_buf: [96]u8 = undefined,

    const Mode = enum {
        ok,
        status_500,
        gzip_encoded,
        silent,
        control_chars,
        whitespace_only,
    };

    const StartError = Io.net.IpAddress.ListenError || Io.ConcurrentError;

    fn start(s: *MockMetadataServer, mode: Mode) StartError!void {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        s.* = .{
            .io = testing.io,
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .mode = mode,
            .arena = .init(testing.allocator),
        };
        errdefer {
            s.listener.deinit(s.io);
            s.arena.deinit();
        }
        s.serving = try s.io.concurrent(serve, .{s});
    }

    fn stop(s: *MockMetadataServer) void {
        s.release_silent.set(s.io);
        s.serving.cancel(s.io);
        s.listener.deinit(s.io);
        s.arena.deinit();
    }

    fn url(s: *MockMetadataServer) []const u8 {
        return std.mem.print(&s.url_buf, "http://127.0.0.1:{d}/computeMetadata/v1/instance/id", .{
            s.listener.socket.address.getPort(),
        }) catch unreachable;
    }

    fn snapshot(s: *MockMetadataServer) struct {
        count: usize,
        flavor: ?[]const u8,
        target: ?[]const u8,
        accept_encoding: ?[]const u8,
    } {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return .{
            .count = s.request_count,
            .flavor = s.last_flavor,
            .target = s.last_target,
            .accept_encoding = s.last_accept_encoding,
        };
    }

    fn serve(s: *MockMetadataServer) void {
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

    fn serveConn(s: *MockMetadataServer, stream: Io.net.Stream) Io.Cancelable!void {
        defer stream.close(s.io);
        var recv_buf: [4096]u8 = undefined;
        var send_buf: [4096]u8 = undefined;
        var conn_reader = stream.reader(s.io, &recv_buf);
        var conn_writer = stream.writer(s.io, &send_buf);
        var server = http.Server.init(&conn_reader.interface, &conn_writer.interface);
        var request = server.receiveHead() catch return;

        {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            const a = s.arena.allocator();
            s.request_count += 1;
            s.last_target = a.dupe(u8, request.head.target) catch null;
            var it = request.iterateHeaders();
            while (it.next()) |h| {
                if (std.ascii.eqlIgnoreCase(h.name, "metadata-flavor")) {
                    s.last_flavor = a.dupe(u8, h.value) catch null;
                } else if (std.ascii.eqlIgnoreCase(h.name, "accept-encoding")) {
                    s.last_accept_encoding = a.dupe(u8, h.value) catch null;
                }
            }
        }

        switch (s.mode) {
            .ok => request.respond("00b962d7a4776f4024f0c41e1234567890abcdef\n", .{}) catch return,
            .status_500 => request.respond("unavailable", .{ .status = .internal_server_error }) catch return,
            .gzip_encoded => request.respond("00b962d7a4776f4024f0c41e1234567890abcdef\n", .{
                .extra_headers = &.{
                    .{ .name = "Content-Encoding", .value = "gzip" },
                },
            }) catch return,
            .control_chars => request.respond("bad\x07id", .{}) catch return,
            .whitespace_only => request.respond("  \r\n\t ", .{}) catch return,
            .silent => {
                s.received.set(s.io);
                try s.release_silent.wait(s.io);
            },
        }
    }
};

fn makeEnv(entries: []const struct { []const u8, []const u8 }) error{OutOfMemory}!std.process.Environ.Map {
    var env: std.process.Environ.Map = .init(testing.allocator);
    errdefer env.deinit();
    for (entries) |entry| try env.put(entry[0], entry[1]);
    return env;
}

test "resolveMetadata reads all Cloud Run env vars and formats pool/service/revision fallbacks" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // All Cloud Run vars present, metadata server disabled -> <worker_pool>@<revision>.
    {
        var env = try makeEnv(&.{
            .{ "K_SERVICE", "orders-svc" },
            .{ "K_REVISION", "orders-pool-00001-abc" },
            .{ "K_CONFIGURATION", "orders-cfg" },
            .{ "CLOUD_RUN_WORKER_POOL", "orders-pool" },
            .{ "CLOUD_RUN_EXECUTION", "orders-exec-1" },
            .{ "CLOUD_RUN_TASK_INDEX", "3" },
        });
        defer env.deinit();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("orders-svc", meta.service);
        try testing.expectEqualStrings("orders-pool-00001-abc", meta.revision);
        try testing.expectEqualStrings("orders-cfg", meta.configuration);
        try testing.expectEqualStrings("orders-pool", meta.worker_pool);
        try testing.expectEqualStrings("orders-exec-1", meta.execution);
        try testing.expectEqualStrings("3", meta.task_index);
        try testing.expectEqualStrings("orders-pool@orders-pool-00001-abc", meta.identity);
    }

    // Service + revision without worker pool -> <service>@<revision>.
    {
        var env = try makeEnv(&.{
            .{ "K_SERVICE", "billing-svc" },
            .{ "K_REVISION", "billing-svc-00002-xyz" },
        });
        defer env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("billing-svc@billing-svc-00002-xyz", meta.identity);
    }

    // Revision only -> <revision>.
    {
        var env = try makeEnv(&.{.{ "K_REVISION", "solo-rev-00003" }});
        defer env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("solo-rev-00003", meta.identity);
    }

    // Worker pool only (no revision) -> <worker_pool>.
    {
        var env = try makeEnv(&.{.{ "CLOUD_RUN_WORKER_POOL", "pool-only" }});
        defer env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("pool-only", meta.identity);
    }

    // Cloud Run job execution + task index -> <execution>-<task_index>.
    {
        var env = try makeEnv(&.{
            .{ "CLOUD_RUN_EXECUTION", "nightly-job-abc" },
            .{ "CLOUD_RUN_TASK_INDEX", "2" },
        });
        defer env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("nightly-job-abc-2", meta.identity);
    }

    // No Cloud Run markers -> empty identity.
    {
        var env = try makeEnv(&.{});
        defer env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("", meta.identity);
    }
}

test "resolveMetadata queries loopback metadata server with Metadata-Flavor: Google and formats instance_id@revision" {
    var server: MockMetadataServer = undefined;
    try server.start(.ok);
    defer server.stop();

    var env = try makeEnv(&.{
        .{ "K_REVISION", "orders-pool-00009-def" },
        .{ "CLOUD_RUN_WORKER_POOL", "orders-pool" },
    });
    defer env.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Auto mode (query_metadata_server = null) queries because K_REVISION / CLOUD_RUN_WORKER_POOL are present.
    const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
        .env = &env,
        .metadata_url = server.url(),
    });
    try testing.expectEqualStrings("00b962d7a4776f4024f0c41e1234567890abcdef", meta.instance_id);
    try testing.expectEqualStrings("00b962d7a4776f4024f0c41e1234567890abcdef@orders-pool-00009-def", meta.identity);

    const snap = server.snapshot();
    try testing.expectEqual(@as(usize, 1), snap.count);
    try testing.expectEqualStrings("Google", snap.flavor.?);
    try testing.expectEqualStrings("/computeMetadata/v1/instance/id", snap.target.?);
    try testing.expectEqual(@as(?[]const u8, null), snap.accept_encoding);
}

test "resolveMetadata falls back to CLOUD_RUN_REVISION when K_REVISION is unset or empty" {
    var server: MockMetadataServer = undefined;
    try server.start(.ok);
    defer server.stop();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Real Cloud Run worker pool environment: CLOUD_RUN_WORKER_POOL + CLOUD_RUN_REVISION (no K_REVISION).
    {
        var env = try makeEnv(&.{
            .{ "CLOUD_RUN_WORKER_POOL", "orders-pool" },
            .{ "CLOUD_RUN_REVISION", "orders-pool-00012-xyz" },
        });
        defer env.deinit();

        const no_net = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("orders-pool-00012-xyz", no_net.revision);
        try testing.expectEqualStrings("orders-pool@orders-pool-00012-xyz", no_net.identity);

        // Auto mode queries metadata server and formats <instance_id>@<revision>.
        const with_net = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("orders-pool-00012-xyz", with_net.revision);
        try testing.expectEqualStrings("00b962d7a4776f4024f0c41e1234567890abcdef", with_net.instance_id);
        try testing.expectEqualStrings("00b962d7a4776f4024f0c41e1234567890abcdef@orders-pool-00012-xyz", with_net.identity);
        try testing.expectEqual(@as(usize, 1), server.snapshot().count);
        try testing.expectEqual(@as(?[]const u8, null), server.snapshot().accept_encoding);
    }

    // CLOUD_RUN_REVISION alone triggers auto metadata query.
    {
        var env = try makeEnv(&.{
            .{ "CLOUD_RUN_REVISION", "solo-cr-rev-00002" },
        });
        defer env.deinit();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("solo-cr-rev-00002", meta.revision);
        try testing.expectEqualStrings("00b962d7a4776f4024f0c41e1234567890abcdef@solo-cr-rev-00002", meta.identity);
        try testing.expectEqual(@as(usize, 2), server.snapshot().count);
    }

    // K_REVISION takes precedence when both K_REVISION and CLOUD_RUN_REVISION are set.
    {
        var env = try makeEnv(&.{
            .{ "K_REVISION", "k-rev-preferred" },
            .{ "CLOUD_RUN_REVISION", "cr-rev-fallback" },
        });
        defer env.deinit();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("k-rev-preferred", meta.revision);
        try testing.expectEqualStrings("k-rev-preferred", meta.identity);
    }

    // Empty K_REVISION falls back to CLOUD_RUN_REVISION.
    {
        var env = try makeEnv(&.{
            .{ "K_REVISION", "" },
            .{ "CLOUD_RUN_REVISION", "cr-rev-when-k-empty" },
        });
        defer env.deinit();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        try testing.expectEqualStrings("cr-rev-when-k-empty", meta.revision);
        try testing.expectEqualStrings("cr-rev-when-k-empty", meta.identity);
    }
}

test "resolveMetadata skips network query when query_metadata_server is false or Cloud Run markers are absent" {
    var server: MockMetadataServer = undefined;
    try server.start(.ok);
    defer server.stop();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Absent markers with query_metadata_server = null -> zero network requests.
    {
        var empty_env = try makeEnv(&.{.{ "K_SERVICE", "local-only" }});
        defer empty_env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &empty_env,
            .query_metadata_server = null,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("local-only", meta.identity);
        try testing.expectEqual(@as(usize, 0), server.snapshot().count);
    }

    // Explicit false with Cloud Run markers present -> zero network requests.
    {
        var cr_env = try makeEnv(&.{
            .{ "K_REVISION", "rev-1" },
            .{ "CLOUD_RUN_WORKER_POOL", "pool-1" },
        });
        defer cr_env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &cr_env,
            .query_metadata_server = false,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("pool-1@rev-1", meta.identity);
        try testing.expectEqual(@as(usize, 0), server.snapshot().count);
    }

    // CLOUD_RUN_WORKER_POOL alone triggers auto query (even without K_REVISION).
    {
        var pool_env = try makeEnv(&.{.{ "CLOUD_RUN_WORKER_POOL", "pool-only" }});
        defer pool_env.deinit();
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &pool_env,
            .query_metadata_server = null,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("00b962d7a4776f4024f0c41e1234567890abcdef", meta.instance_id);
        try testing.expectEqualStrings("00b962d7a4776f4024f0c41e1234567890abcdef@pool-only", meta.identity);
        try testing.expectEqual(@as(usize, 1), server.snapshot().count);
    }
}

test "resolveMetadata falls back cleanly on non-200, timeout, bad body, invalid URL, and unreachable endpoint" {
    var env = try makeEnv(&.{
        .{ "K_REVISION", "rev-fallback" },
        .{ "CLOUD_RUN_WORKER_POOL", "pool-fallback" },
    });
    defer env.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Non-200 status.
    {
        var server: MockMetadataServer = undefined;
        try server.start(.status_500);
        defer server.stop();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = true,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("pool-fallback@rev-fallback", meta.identity);
    }

    // Unsupported non-identity content-encoding.
    {
        var server: MockMetadataServer = undefined;
        try server.start(.gzip_encoded);
        defer server.stop();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = true,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("pool-fallback@rev-fallback", meta.identity);
        try testing.expectEqual(@as(usize, 1), server.snapshot().count);
        try testing.expectEqual(@as(?[]const u8, null), server.snapshot().accept_encoding);
    }

    // Timeout on a silent server.
    {
        var server: MockMetadataServer = undefined;
        try server.start(.silent);
        defer server.stop();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = true,
            .metadata_url = server.url(),
            .metadata_timeout = .fromMilliseconds(50),
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("pool-fallback@rev-fallback", meta.identity);
    }

    // Invalid body (control characters / whitespace only).
    inline for (.{ MockMetadataServer.Mode.control_chars, MockMetadataServer.Mode.whitespace_only }) |mode| {
        var server: MockMetadataServer = undefined;
        try server.start(mode);
        defer server.stop();

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = true,
            .metadata_url = server.url(),
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("pool-fallback@rev-fallback", meta.identity);
    }

    // Unreachable loopback port (bind ephemeral port then close immediately).
    {
        const addr: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        var listener = try addr.listen(testing.io, .{ .reuse_address = true });
        const closed_port = listener.socket.address.getPort();
        listener.deinit(testing.io);

        var url_buf: [96]u8 = undefined;
        const closed_url = try std.mem.print(&url_buf, "http://127.0.0.1:{d}/computeMetadata/v1/instance/id", .{closed_port});

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = true,
            .metadata_url = closed_url,
            .metadata_timeout = .fromSeconds(2),
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("pool-fallback@rev-fallback", meta.identity);
    }

    // Invalid URL or non-positive timeout.
    {
        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = true,
            .metadata_url = "not-a-url",
        });
        try testing.expectEqualStrings("", meta.instance_id);
        try testing.expectEqualStrings("pool-fallback@rev-fallback", meta.identity);

        const meta_zero = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = true,
            .metadata_url = "http://127.0.0.1:1/id",
            .metadata_timeout = .zero,
        });
        try testing.expectEqualStrings("", meta_zero.instance_id);
    }
}

test "IdPlugin sets empty client and worker identity without clobbering caller-specified identity" {
    var server: MockMetadataServer = undefined;
    try server.start(.ok);
    defer server.stop();

    var env = try makeEnv(&.{
        .{ "K_REVISION", "orders-rev-00004" },
    });
    defer env.deinit();

    const init_plugin = try cloudrun.IdPlugin.init(testing.allocator, testing.io, .{
        .env = &env,
        .metadata_url = server.url(),
    });
    // Move by value to verify heap-backed plugin state remains valid after move.
    var id_plugin = init_plugin;
    defer id_plugin.deinit();

    const expected_id = "00b962d7a4776f4024f0c41e1234567890abcdef@orders-rev-00004";
    try testing.expectEqualStrings(expected_id, id_plugin.metadata().identity);

    const p = id_plugin.plugin();
    try testing.expectEqualStrings("temporal.gcp.cloudrun.id", p.name);

    // Client with empty identity receives Cloud Run identity.
    const plugins = [_]temporal.Plugin{p};
    var default_client = try temporal.client.Client.init(testing.allocator, testing.io, .{
        .host_port = "127.0.0.1:1",
        .core_log_level = null,
        .plugins = &plugins,
    });
    defer default_client.close();
    try testing.expectEqualStrings(expected_id, default_client.identity);

    // Worker with empty identity receives Cloud Run identity (via client's plugin).
    var default_worker = try temporal.worker.Worker.init(testing.allocator, testing.io, &default_client, "cr-tq", .{});
    defer default_worker.deinit();
    try testing.expectEqualStrings(expected_id, default_worker.options.identity);

    // Worker with explicit identity is NOT clobbered.
    var explicit_worker = try temporal.worker.Worker.init(testing.allocator, testing.io, &default_client, "cr-tq", .{
        .identity = "custom-worker-id",
    });
    defer explicit_worker.deinit();
    try testing.expectEqualStrings("custom-worker-id", explicit_worker.options.identity);

    // Client with explicit identity is NOT clobbered.
    var explicit_client = try temporal.client.Client.init(testing.allocator, testing.io, .{
        .host_port = "127.0.0.1:1",
        .identity = "custom-client-id",
        .core_log_level = null,
        .plugins = &plugins,
    });
    defer explicit_client.close();
    try testing.expectEqualStrings("custom-client-id", explicit_client.identity);
}

test "resolveMetadata re-arms task cancellation when canceled during metadata query" {
    var server: MockMetadataServer = undefined;
    try server.start(.silent);
    defer server.stop();

    var env = try makeEnv(&.{
        .{ "K_REVISION", "rev-cancel" },
        .{ "CLOUD_RUN_WORKER_POOL", "pool-cancel" },
    });
    defer env.deinit();

    const TaskResult = struct {
        instance_id_empty: bool = false,
        identity_matches_fallback: bool = false,
        cancel_preserved: bool = false,
    };

    const Task = struct {
        fn run(io: Io, env_map: *const std.process.Environ.Map, url: []const u8) error{OutOfMemory}!TaskResult {
            var arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena.deinit();

            const meta = try cloudrun.resolveMetadata(arena.allocator(), io, .{
                .env = env_map,
                .query_metadata_server = true,
                .metadata_url = url,
                .metadata_timeout = .fromSeconds(30),
            });

            const cancel_preserved = if (io.checkCancel()) |_| false else |err| err == error.Canceled;
            return .{
                .instance_id_empty = meta.instance_id.len == 0,
                .identity_matches_fallback = std.mem.eql(u8, meta.identity, "pool-cancel@rev-cancel"),
                .cancel_preserved = cancel_preserved,
            };
        }
    };

    var future = try testing.io.concurrent(Task.run, .{ testing.io, &env, server.url() });
    try server.received.wait(testing.io);
    const result = try future.cancel(testing.io);

    try testing.expect(result.instance_id_empty);
    try testing.expect(result.identity_matches_fallback);
    try testing.expect(result.cancel_preserved);
}
