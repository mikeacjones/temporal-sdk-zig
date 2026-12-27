//! Unit tests for `TokenProvider` (`.none`, `.static`, `.custom`, and `.metadata_server`
//! against a local loopback HTTP mock metadata server).

const std = @import("std");
const root = @import("root.zig");
const token_mod = @import("token.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const testing = std.testing;

const TokenCache = token_mod.TokenCache;

pub const MockMetadataServer = struct {
    io: Io,
    listener: Io.net.Server,
    serving: Io.Future(void) = undefined,
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator,
    mode: Mode = .sequence,
    expires_in: i64 = 10,
    request_count: usize = 0,
    last_flavor: ?[]const u8 = null,
    last_target: ?[]const u8 = null,
    release_silent: Io.Event = .unset,
    url_buf: [128]u8 = undefined,

    pub const Mode = enum {
        sequence,
        status_500,
        status_404,
        malformed_json,
        non_object_json,
        missing_access_token,
        empty_access_token,
        crlf_access_token,
        negative_expires_in,
        overflow_float_expires_in,
        huge_int_expires_in,
        max_valid_float_expires_in,
        wrong_token_type,
        silent,
    };

    const StartError = Io.net.IpAddress.ListenError || Io.ConcurrentError;

    pub fn start(s: *MockMetadataServer, mode: Mode, expires_in: i64) StartError!void {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        s.* = .{
            .io = testing.io,
            .listener = try address.listen(testing.io, .{ .reuse_address = true }),
            .arena = .init(testing.allocator),
            .mode = mode,
            .expires_in = expires_in,
        };
        errdefer {
            s.listener.deinit(s.io);
            s.arena.deinit();
        }
        s.serving = try s.io.concurrent(serve, .{s});
    }

    pub fn stop(s: *MockMetadataServer) void {
        s.release_silent.set(s.io);
        s.serving.cancel(s.io);
        s.listener.deinit(s.io);
        s.arena.deinit();
    }

    pub fn url(s: *MockMetadataServer) []const u8 {
        return std.mem.print(
            &s.url_buf,
            "http://127.0.0.1:{d}/computeMetadata/v1/instance/service-accounts/default/token",
            .{s.listener.socket.address.getPort()},
        ) catch unreachable;
    }

    pub fn snapshot(s: *MockMetadataServer) struct {
        count: usize,
        flavor: ?[]const u8,
        target: ?[]const u8,
    } {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return .{
            .count = s.request_count,
            .flavor = s.last_flavor,
            .target = s.last_target,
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

        while (true) {
            var request = server.receiveHead() catch return;

            var seq: usize = 0;
            var flavor_ok = false;
            var mode: Mode = .sequence;
            var expires_in: i64 = 10;
            {
                s.mutex.lockUncancelable(s.io);
                defer s.mutex.unlock(s.io);
                const a = s.arena.allocator();
                s.request_count += 1;
                seq = s.request_count;
                mode = s.mode;
                expires_in = s.expires_in;
                s.last_target = a.dupe(u8, request.head.target) catch null;
                s.last_flavor = null;
                var it = request.iterateHeaders();
                while (it.next()) |h| {
                    if (std.ascii.eqlIgnoreCase(h.name, "metadata-flavor")) {
                        s.last_flavor = a.dupe(u8, h.value) catch null;
                        if (std.mem.eql(u8, h.value, "Google")) flavor_ok = true;
                    }
                }
            }

            if (!flavor_ok) {
                request.respond("missing Metadata-Flavor: Google", .{ .status = .forbidden }) catch return;
                return;
            }

            switch (mode) {
                .sequence => {
                    var body_buf: [256]u8 = undefined;
                    const body = std.mem.print(
                        &body_buf,
                        "{{\"access_token\":\"meta-tok-{d}\",\"expires_in\":{d},\"token_type\":\"Bearer\"}}",
                        .{ seq, expires_in },
                    ) catch return;
                    request.respond(body, .{
                        .extra_headers = &.{.{ .name = "Content-Type", .value = "application/json" }},
                    }) catch return;
                },
                .status_500 => {
                    request.respond("internal error", .{ .status = .internal_server_error }) catch return;
                    return;
                },
                .status_404 => {
                    request.respond("not found", .{ .status = .not_found }) catch return;
                    return;
                },
                .malformed_json => {
                    request.respond("{not-json", .{}) catch return;
                    return;
                },
                .non_object_json => {
                    request.respond("[\"array\"]", .{}) catch return;
                    return;
                },
                .missing_access_token => {
                    request.respond("{\"expires_in\":60,\"token_type\":\"Bearer\"}", .{}) catch return;
                    return;
                },
                .empty_access_token => {
                    request.respond("{\"access_token\":\"\",\"expires_in\":60}", .{}) catch return;
                    return;
                },
                .crlf_access_token => {
                    request.respond("{\"access_token\":\"bad\\r\\ntoken\",\"expires_in\":60}", .{}) catch return;
                    return;
                },
                .negative_expires_in => {
                    request.respond("{\"access_token\":\"ok-tok\",\"expires_in\":-5}", .{}) catch return;
                    return;
                },
                .overflow_float_expires_in => {
                    request.respond("{\"access_token\":\"ok-tok\",\"expires_in\":9.223372036854775808e18}", .{}) catch return;
                    return;
                },
                .huge_int_expires_in => {
                    request.respond("{\"access_token\":\"ok-tok\",\"expires_in\":9223372036854775808}", .{}) catch return;
                    return;
                },
                .max_valid_float_expires_in => {
                    request.respond("{\"access_token\":\"ok-tok\",\"expires_in\":9.223372036854774784e18}", .{}) catch return;
                    return;
                },
                .wrong_token_type => {
                    request.respond("{\"access_token\":\"ok-tok\",\"expires_in\":60,\"token_type\":\"Basic\"}", .{}) catch return;
                    return;
                },
                .silent => {
                    try s.release_silent.wait(s.io);
                    return;
                },
            }
        }
    }
};

const FakeClock = struct {
    now_ns: i96 = 0,

    fn now(ctx: ?*anyopaque, _: Io) i96 {
        const self: *const FakeClock = @ptrCast(@alignCast(ctx.?));
        return self.now_ns;
    }

    fn advanceSeconds(c: *FakeClock, secs: i64) void {
        c.now_ns += @as(i96, secs) * std.time.ns_per_s;
    }
};

test "TokenProvider.none returns null authorization header" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var cache = try TokenCache.init(testing.allocator, testing.io, .none);
    defer cache.deinit();

    try testing.expectEqual(@as(?[]const u8, null), try cache.token(arena.allocator(), testing.io));
    try testing.expectEqual(@as(?[]const u8, null), try cache.authorizationHeader(arena.allocator(), testing.io));
}

test "TokenProvider.static returns Bearer header and rejects empty or CR/LF tokens" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var cache = try TokenCache.init(testing.allocator, testing.io, .{ .static = "static-tok-123" });
    defer cache.deinit();

    try testing.expectEqualStrings("static-tok-123", (try cache.token(arena.allocator(), testing.io)).?);
    try testing.expectEqualStrings("Bearer static-tok-123", (try cache.authorizationHeader(arena.allocator(), testing.io)).?);

    const bad_tokens = [_][]const u8{
        "",
        "tok\r\nX-Injected: 1",
        "tok\nline2",
        "tok\rline2",
        "tok with space",
        "tok\twith\ttab",
        "tok\x00nul",
    };
    for (bad_tokens) |bad| {
        try testing.expectError(
            error.InvalidOptions,
            TokenCache.init(testing.allocator, testing.io, .{ .static = bad }),
        );
    }
}

test "TokenProvider.custom invokes callback and validates returned token" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    const MockCustom = struct {
        calls: usize = 0,
        next_token: []const u8 = "custom-tok-1",
        fail: ?root.TokenError = null,

        fn getToken(ptr: *anyopaque, a: Allocator, _: Io) root.TokenError![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.fail) |err| return err;
            return a.dupe(u8, self.next_token);
        }
    };

    var mock: MockCustom = .{};
    var cache = try TokenCache.init(testing.allocator, testing.io, .{ .custom = .{
        .ptr = &mock,
        .token = MockCustom.getToken,
    } });
    defer cache.deinit();

    try testing.expectEqualStrings("Bearer custom-tok-1", (try cache.authorizationHeader(arena.allocator(), testing.io)).?);
    try testing.expectEqual(@as(usize, 1), mock.calls);

    // Custom provider returning CR/LF or empty token is rejected with TokenFailed.
    mock.next_token = "bad\r\ntok";
    try testing.expectError(error.TokenFailed, cache.authorizationHeader(arena.allocator(), testing.io));
    mock.next_token = "";
    try testing.expectError(error.TokenFailed, cache.authorizationHeader(arena.allocator(), testing.io));

    // Propagates explicit TokenError variants.
    mock.fail = error.TokenFailed;
    try testing.expectError(error.TokenFailed, cache.authorizationHeader(arena.allocator(), testing.io));
    mock.fail = error.Canceled;
    try testing.expectError(error.Canceled, cache.authorizationHeader(arena.allocator(), testing.io));
}

test "TokenProvider.metadata_server validates URL and timeout in init without network calls" {
    const long_user: [300]u8 = @splat('u');
    const long_pass: [300]u8 = @splat('p');
    const long_userinfo_url = "http://" ++ long_user ++ ":" ++ long_pass ++ "@127.0.0.1:8080/token";
    const bad_urls = [_][]const u8{
        "",
        "ftp://metadata.google.internal/token",
        "HTTP://127.0.0.1:8080/token",
        "http:///no-host",
        "http://127.0.0.1:8080/token#frag",
        "http://127.0.0.1:8080/bad path",
        "http://[::1]:8080/token",
        "http://user@127.0.0.1:8080/token",
        "http://user:pass@127.0.0.1:8080/token",
        "http://:pass@127.0.0.1:8080/token",
        long_userinfo_url,
    };
    for (bad_urls) |bad_url| {
        try testing.expectError(
            error.InvalidOptions,
            TokenCache.init(testing.allocator, testing.io, .{ .metadata_server = .{ .url = bad_url } }),
        );
    }

    try testing.expectError(
        error.InvalidOptions,
        TokenCache.init(testing.allocator, testing.io, .{ .metadata_server = .{
            .url = "http://127.0.0.1:1/token",
            .timeout = .fromNanoseconds(0),
        } }),
    );
    try testing.expectError(
        error.InvalidOptions,
        TokenCache.init(testing.allocator, testing.io, .{ .metadata_server = .{
            .url = "http://127.0.0.1:1/token",
            .timeout = .fromSeconds(-1),
        } }),
    );
}

test "TokenProvider.metadata_server sends Metadata-Flavor: Google, caches across requests, and refreshes after expiry" {
    var server: MockMetadataServer = undefined;
    try server.start(.sequence, 10);
    defer server.stop();

    var clock: FakeClock = .{ .now_ns = 1_000 * std.time.ns_per_s };
    var cache = try TokenCache.initWithClock(
        testing.allocator,
        testing.io,
        .{ .metadata_server = .{ .url = server.url(), .timeout = .fromSeconds(5) } },
        FakeClock.now,
        &clock,
    );
    defer cache.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // First request hits metadata server with Metadata-Flavor: Google.
    const h1 = (try cache.authorizationHeader(arena.allocator(), testing.io)).?;
    try testing.expectEqualStrings("Bearer meta-tok-1", h1);
    const snap1 = server.snapshot();
    try testing.expectEqual(@as(usize, 1), snap1.count);
    try testing.expectEqualStrings("Google", snap1.flavor.?);

    // Repeated requests before expiry hit cache (no extra HTTP requests).
    clock.advanceSeconds(9);
    const h2 = (try cache.authorizationHeader(arena.allocator(), testing.io)).?;
    try testing.expectEqualStrings("Bearer meta-tok-1", h2);
    try testing.expectEqual(@as(usize, 1), server.snapshot().count);

    // At expiry (t+10s), cache refreshes and returns the new token.
    clock.advanceSeconds(1);
    const h3 = (try cache.authorizationHeader(arena.allocator(), testing.io)).?;
    try testing.expectEqualStrings("Bearer meta-tok-2", h3);
    try testing.expectEqual(@as(usize, 2), server.snapshot().count);
}

test "TokenProvider.metadata_server applies 60s early refresh leeway for long-lived tokens" {
    var server: MockMetadataServer = undefined;
    try server.start(.sequence, 3600);
    defer server.stop();

    var clock: FakeClock = .{ .now_ns = 100 * std.time.ns_per_s };
    var cache = try TokenCache.initWithClock(
        testing.allocator,
        testing.io,
        .{ .metadata_server = .{ .url = server.url(), .timeout = .fromSeconds(5) } },
        FakeClock.now,
        &clock,
    );
    defer cache.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    try testing.expectEqualStrings("Bearer meta-tok-1", (try cache.authorizationHeader(arena.allocator(), testing.io)).?);
    try testing.expectEqual(@as(usize, 1), server.snapshot().count);

    // 3539s elapsed (< 3600 - 60): still cached.
    clock.advanceSeconds(3539);
    try testing.expectEqualStrings("Bearer meta-tok-1", (try cache.authorizationHeader(arena.allocator(), testing.io)).?);
    try testing.expectEqual(@as(usize, 1), server.snapshot().count);

    // 3540s elapsed (== 3600 - 60): refreshed proactively.
    clock.advanceSeconds(1);
    try testing.expectEqualStrings("Bearer meta-tok-2", (try cache.authorizationHeader(arena.allocator(), testing.io)).?);
    try testing.expectEqual(@as(usize, 2), server.snapshot().count);
}

test "TokenProvider.metadata_server rejects HTTP errors, malformed JSON, invalid tokens, and timeouts" {
    const failure_modes = [_]MockMetadataServer.Mode{
        .status_500,
        .status_404,
        .malformed_json,
        .non_object_json,
        .missing_access_token,
        .empty_access_token,
        .crlf_access_token,
        .negative_expires_in,
        .overflow_float_expires_in,
        .huge_int_expires_in,
        .wrong_token_type,
    };

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    for (failure_modes) |mode| {
        var server: MockMetadataServer = undefined;
        try server.start(mode, 60);
        defer server.stop();

        var cache = try TokenCache.init(testing.allocator, testing.io, .{
            .metadata_server = .{ .url = server.url(), .timeout = .fromSeconds(5) },
        });
        defer cache.deinit();

        try testing.expectError(error.TokenFailed, cache.authorizationHeader(arena.allocator(), testing.io));
    }

    // Timeout against silent metadata server
    var silent: MockMetadataServer = undefined;
    try silent.start(.silent, 60);
    defer silent.stop();

    var cache = try TokenCache.init(testing.allocator, testing.io, .{
        .metadata_server = .{ .url = silent.url(), .timeout = .fromMilliseconds(150) },
    });
    defer cache.deinit();

    try testing.expectError(error.TokenFailed, cache.authorizationHeader(arena.allocator(), testing.io));
}

test "TokenProvider.metadata_server handles maximum representable float expires_in without overflow" {
    var server: MockMetadataServer = undefined;
    try server.start(.max_valid_float_expires_in, 0);
    defer server.stop();

    var clock: FakeClock = .{ .now_ns = 1_000 * std.time.ns_per_s };
    var cache = try TokenCache.initWithClock(
        testing.allocator,
        testing.io,
        .{ .metadata_server = .{ .url = server.url(), .timeout = .fromSeconds(5) } },
        FakeClock.now,
        &clock,
    );
    defer cache.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    const header = (try cache.authorizationHeader(arena.allocator(), testing.io)).?;
    try testing.expectEqualStrings("Bearer ok-tok", header);
    try testing.expectEqual(@as(usize, 1), server.snapshot().count);
}
