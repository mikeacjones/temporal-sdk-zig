//! Pluggable OAuth2 Bearer token provider and thread-safe GCE/Cloud Run metadata server
//! token cache (`Metadata-Flavor: Google`) with expiry-aware refresh.
//!
//! Bearer token values and raw metadata response bodies are never written to logs.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

const root = @import("root.zig");
const InitError = root.InitError;
const TokenError = root.TokenError;
const TokenProvider = root.TokenProvider;

const log = std.log.scoped(.temporal);

/// Maximum response body accepted from the GCE metadata server token endpoint.
const max_metadata_body_bytes: usize = 64 * 1024;

/// Upper bound on timeout duration to avoid clock addition overflow.
const max_timeout: Io.Duration = .fromSeconds(std.math.maxInt(i64));

/// Early-refresh safety margin applied when `expires_in` exceeds `leeway_threshold_secs`.
const refresh_leeway_secs: i64 = 60;
const leeway_threshold_secs: i64 = 120;

/// Optional clock callback for deterministic expiry testing without wall-clock sleeps.
pub const NowFn = *const fn (ctx: ?*anyopaque, io: Io) i96;

/// Wraps a backing `Allocator` and blocks `std.Io` cancels around each call so a Debug
/// allocator waiting on locks cannot swallow a timeout cancellation meant for HTTP I/O.
pub const CancelBlockingAllocator = struct {
    io: Io,
    backing: Allocator,

    pub fn allocator(self: *CancelBlockingAllocator) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: Allocator.VTable = .{
        .alloc = alloc,
        .resize = resize,
        .remap = remap,
        .free = free,
    };

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *CancelBlockingAllocator = @ptrCast(@alignCast(ptr));
        const prev = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(prev);
        return self.backing.rawAlloc(len, alignment, ret_addr);
    }

    fn resize(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *CancelBlockingAllocator = @ptrCast(@alignCast(ptr));
        const prev = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(prev);
        return self.backing.rawResize(memory, alignment, new_len, ret_addr);
    }

    fn remap(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *CancelBlockingAllocator = @ptrCast(@alignCast(ptr));
        const prev = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(prev);
        return self.backing.rawRemap(memory, alignment, new_len, ret_addr);
    }

    fn free(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *CancelBlockingAllocator = @ptrCast(@alignCast(ptr));
        const prev = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(prev);
        self.backing.rawFree(memory, alignment, ret_addr);
    }
};

/// Formats a URL for logging with any URI userinfo before `@` redacted as `***`.
pub fn redactedUrl(url: []const u8) RedactedUrl {
    return .{ .url = url };
}

pub const RedactedUrl = struct {
    url: []const u8,

    pub fn format(r: RedactedUrl, w: *Io.Writer) Io.Writer.Error!void {
        const u = r.url;
        const start = if (std.mem.find(u8, u, "://")) |i| i + 3 else 0;
        const at = std.mem.findScalarLast(u8, u[start..], '@') orelse
            return w.print("{f}", .{std.zig.fmtString(u)});
        return w.print("{f}***{f}", .{ std.zig.fmtString(u[0..start]), std.zig.fmtString(u[start + at ..]) });
    }
};

fn isVisibleAscii(s: []const u8) bool {
    for (s) |c| {
        if (c < 0x21 or c > 0x7e) return false;
    }
    return true;
}

/// Returns true when `tok` is non-empty and contains only visible ASCII characters
/// (rejecting CR, LF, NUL, spaces, tabs, control chars, and non-ASCII bytes).
pub fn isValidBearerToken(tok: []const u8) bool {
    return tok.len > 0 and isVisibleAscii(tok);
}

/// Validates an `http://` or `https://` URL (valid host, no credentials, no fragment,
/// visible ASCII path, and optional visible ASCII query when `allow_query` is true).
pub fn validateHttpUrl(url: []const u8, label: []const u8, allow_query: bool) error{InvalidOptions}!std.Uri {
    const uri = std.Uri.parse(url) catch |err| {
        log.warn("gcsdriver: {s} \"{f}\" is not a valid URL ({t})", .{ label, redactedUrl(url), err });
        return error.InvalidOptions;
    };
    if (!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) {
        log.warn(
            "gcsdriver: {s} \"{f}\" has scheme \"{f}\"; use lowercase http:// or https://",
            .{ label, redactedUrl(url), std.zig.fmtString(uri.scheme) },
        );
        return error.InvalidOptions;
    }
    const has_host = if (uri.host) |h| !h.isEmpty() else false;
    if (!has_host) {
        log.warn("gcsdriver: {s} \"{f}\" has no host", .{ label, redactedUrl(url) });
        return error.InvalidOptions;
    }
    var host_buf: [Io.net.HostName.max_len]u8 = undefined;
    _ = Io.net.HostName.fromUri(uri, &host_buf) catch |err| {
        log.warn("gcsdriver: {s} \"{f}\" has an unsupported host ({t})", .{ label, redactedUrl(url), err });
        return error.InvalidOptions;
    };
    if (uri.user != null or uri.password != null) {
        log.warn("gcsdriver: {s} \"{f}\" must not contain credentials", .{ label, redactedUrl(url) });
        return error.InvalidOptions;
    }
    if (!allow_query and uri.query != null) {
        log.warn("gcsdriver: {s} \"{f}\" must not have a query", .{ label, redactedUrl(url) });
        return error.InvalidOptions;
    }
    if (uri.fragment != null) {
        log.warn("gcsdriver: {s} \"{f}\" must not have a fragment", .{ label, redactedUrl(url) });
        return error.InvalidOptions;
    }
    const path = switch (uri.path) {
        .raw, .percent_encoded => |p| p,
    };
    if (!isVisibleAscii(path)) {
        log.warn("gcsdriver: {s} \"{f}\" has invalid characters in its path", .{ label, redactedUrl(url) });
        return error.InvalidOptions;
    }
    if (uri.query) |q| {
        const query = switch (q) {
            .raw, .percent_encoded => |s| s,
        };
        if (!isVisibleAscii(query)) {
            log.warn("gcsdriver: {s} \"{f}\" has invalid characters in its query", .{ label, redactedUrl(url) });
            return error.InvalidOptions;
        }
    }
    return uri;
}

/// Validates that an optional timeout is positive and clamps it to `max_timeout`.
pub fn validateTimeout(timeout: ?Io.Duration, label: []const u8) error{InvalidOptions}!?Io.Duration {
    const t = timeout orelse return null;
    if (t.nanoseconds <= 0) {
        log.warn("gcsdriver: {s} must be positive, not {f}; set it to null for no limit", .{ label, t });
        return error.InvalidOptions;
    }
    return .fromNanoseconds(@min(t.nanoseconds, max_timeout.nanoseconds));
}

/// Thread-safe Bearer token provider and metadata-server cache.
pub const TokenCache = struct {
    gpa: Allocator,
    kind: Kind,

    const Kind = union(enum) {
        none,
        static: []u8,
        custom: TokenProvider.Custom,
        metadata_server: *MetadataState,
    };

    /// Heap-pinned state for `.metadata_server` so `client.allocator` remains valid when
    /// `TokenCache` is moved by value.
    const MetadataState = struct {
        gpa: Allocator,
        io: Io,
        allocator: CancelBlockingAllocator,
        client: http.Client,
        url_buf: []u8,
        uri: std.Uri,
        tls: bool,
        timeout: ?Io.Duration,
        handshake_lock: Io.RwLock = .init,
        mutex: Io.Mutex = .init,
        cached_token: ?[]u8 = null,
        expires_at_ns: i96 = 0,
        now_fn: ?NowFn = null,
        now_ctx: ?*anyopaque = null,

        fn currentNowNs(ms: *const MetadataState, io: Io) i96 {
            if (ms.now_fn) |f| return f(ms.now_ctx, io);
            // `boot` is monotonic and includes suspended time for OAuth2 TTL tracking.
            return Io.Clock.boot.now(io).nanoseconds;
        }
    };

    /// Validates `provider` and initializes a `TokenCache`. Makes zero network calls.
    pub fn init(gpa: Allocator, io: Io, provider: TokenProvider) InitError!TokenCache {
        return initWithClock(gpa, io, provider, null, null);
    }

    /// Internal initializer allowing tests to inject a deterministic clock for expiry testing.
    pub fn initWithClock(
        gpa: Allocator,
        io: Io,
        provider: TokenProvider,
        now_fn: ?NowFn,
        now_ctx: ?*anyopaque,
    ) InitError!TokenCache {
        return switch (provider) {
            .none => .{ .gpa = gpa, .kind = .none },
            .static => |tok| blk: {
                if (!isValidBearerToken(tok)) {
                    log.warn("gcsdriver: TokenProvider.static must be non-empty and contain no CR, LF, whitespace, or control characters", .{});
                    return error.InvalidOptions;
                }
                const owned = try gpa.dupe(u8, tok);
                break :blk .{ .gpa = gpa, .kind = .{ .static = owned } };
            },
            .custom => |custom| .{ .gpa = gpa, .kind = .{ .custom = custom } },
            .metadata_server => |opts| blk: {
                _ = try validateHttpUrl(opts.url, "MetadataServerOptions.url", true);
                const clamped_timeout = try validateTimeout(opts.timeout, "MetadataServerOptions.timeout");

                const ms = try gpa.create(MetadataState);
                errdefer gpa.destroy(ms);
                const url_copy = try gpa.dupe(u8, opts.url);
                errdefer gpa.free(url_copy);
                const uri = std.Uri.parse(url_copy) catch unreachable;
                ms.* = .{
                    .gpa = gpa,
                    .io = io,
                    .allocator = .{ .io = io, .backing = gpa },
                    .client = undefined,
                    .url_buf = url_copy,
                    .uri = uri,
                    .tls = std.mem.eql(u8, uri.scheme, "https"),
                    .timeout = clamped_timeout,
                    .now_fn = now_fn,
                    .now_ctx = now_ctx,
                };
                ms.client = .{ .allocator = ms.allocator.allocator(), .io = io };
                break :blk .{ .gpa = gpa, .kind = .{ .metadata_server = ms } };
            },
        };
    }

    /// Releases cached tokens and closes pooled metadata connections.
    pub fn deinit(c: *TokenCache) void {
        switch (c.kind) {
            .none, .custom => {},
            .static => |tok| c.gpa.free(tok),
            .metadata_server => |ms| {
                if (ms.cached_token) |tok| ms.gpa.free(tok);
                ms.client.deinit();
                ms.gpa.free(ms.url_buf);
                ms.gpa.destroy(ms);
            },
        }
        c.* = undefined;
    }

    /// Resolves a raw Bearer token into `arena`, or returns `null` for `.none`.
    pub fn token(c: *TokenCache, arena: Allocator, io: Io) TokenError!?[]const u8 {
        return switch (c.kind) {
            .none => null,
            .static => |tok| try arena.dupe(u8, tok),
            .custom => |custom| blk: {
                const tok = try custom.token(custom.ptr, arena, io);
                if (!isValidBearerToken(tok)) {
                    log.warn("gcsdriver: custom TokenProvider returned an empty token or one containing CR, LF, whitespace, or control characters", .{});
                    return error.TokenFailed;
                }
                break :blk tok;
            },
            .metadata_server => |ms| try fetchOrGetCached(ms, arena, io),
        };
    }

    /// Resolves a formatted `"Bearer <token>"` Authorization header value into `arena`,
    /// or returns `null` when `TokenProvider` is `.none`.
    pub fn authorizationHeader(c: *TokenCache, arena: Allocator, io: Io) TokenError!?[]const u8 {
        const tok = (try c.token(arena, io)) orelse return null;
        return try std.mem.concat(arena, u8, &.{ "Bearer ", tok });
    }
};

fn fetchOrGetCached(ms: *TokenCache.MetadataState, call_arena: Allocator, io: Io) TokenError![]const u8 {
    try ms.mutex.lock(io);
    defer ms.mutex.unlock(io);

    const now_ns = ms.currentNowNs(io);
    if (ms.cached_token) |cached| {
        if (now_ns < ms.expires_at_ns) {
            return try call_arena.dupe(u8, cached);
        }
    }

    const fetch_started_ns = now_ns;
    var scratch_arena: std.heap.ArenaAllocator = .init(ms.gpa);
    defer scratch_arena.deinit();
    var blocking: CancelBlockingAllocator = .{ .io = io, .backing = scratch_arena.allocator() };
    const scratch = blocking.allocator();

    const fetched = try fetchMetadataToken(ms, scratch, io);
    const owned = try ms.gpa.dupe(u8, fetched.access_token);
    errdefer ms.gpa.free(owned);

    const result = try call_arena.dupe(u8, owned);

    if (ms.cached_token) |old| ms.gpa.free(old);
    ms.cached_token = owned;

    const effective_secs: i64 = if (fetched.expires_in > leeway_threshold_secs)
        fetched.expires_in - refresh_leeway_secs
    else
        fetched.expires_in;
    const ttl_ns: i96 = @as(i96, effective_secs) * std.time.ns_per_s;
    ms.expires_at_ns = fetch_started_ns +| ttl_ns;

    return result;
}

const ParsedMetadataToken = struct {
    access_token: []const u8,
    expires_in: i64,
};

pub const HttpExchange = union(enum) {
    response: struct {
        status: http.Status,
        body: []const u8,
        body_too_large: bool = false,
        body_error: ?anyerror = null,
    },
    transport: anyerror,
};

/// Executes an idempotent HTTP attempt with optional HTTPS CA bundle preloading, bounded
/// timeout via `call_io.concurrent`, and a single transport retry after closing idle pooled
/// connections.
pub fn executeHttpExchange(
    client: *http.Client,
    client_io: Io,
    call_io: Io,
    tls: bool,
    timeout: ?Io.Duration,
    url: []const u8,
    op_label: []const u8,
    ctx: anytype,
    comptime attempt_fn: fn (@TypeOf(ctx), *const std.atomic.Value(bool)) error{ OutOfMemory, Canceled }!HttpExchange,
) error{ OutOfMemory, Canceled, ExchangeFailed }!HttpExchange {
    if (tls) {
        loadCertificateBundle(client, client_io) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => {
                log.warn(
                    "gcsdriver: {s} to \"{f}\" failed: could not load system CA bundle ({t})",
                    .{ op_label, redactedUrl(url), err },
                );
                return error.ExchangeFailed;
            },
        };
    }

    const Ctx = @TypeOf(ctx);
    const Job = struct {
        client: *http.Client,
        client_io: Io,
        call_io: Io,
        ctx: Ctx,
        result: error{ OutOfMemory, Canceled }!HttpExchange = error.Canceled,
        done: Io.Event = .unset,
        gave_up: std.atomic.Value(bool) = .init(false),

        fn run(job: *@This()) void {
            defer job.done.set(job.call_io);
            job.result = job.exchange();
        }

        fn exchange(job: *@This()) error{ OutOfMemory, Canceled }!HttpExchange {
            const first = try attempt_fn(job.ctx, &job.gave_up);
            if (first == .response or job.gave_up.load(.acquire)) return first;
            // Close idle pooled connections before retrying once on a fresh connection.
            // Metadata GET, GCS upload (`ifGenerationMatch=0`, 412 treated as success),
            // and GCS download (GET) are all idempotent, so a single transport retry is safe.
            closeIdleConnections(job.client, job.client_io);
            return attempt_fn(job.ctx, &job.gave_up);
        }
    };

    var job: Job = .{
        .client = client,
        .client_io = client_io,
        .call_io = call_io,
        .ctx = ctx,
    };

    if (timeout) |t| {
        const prev = call_io.swapCancelProtection(.blocked);
        const started = call_io.concurrent(Job.run, .{&job});
        _ = call_io.swapCancelProtection(prev);

        var future = started catch |err| switch (err) {
            error.ConcurrencyUnavailable => {
                log.warn(
                    "gcsdriver: {s} to \"{f}\" failed: timeout requires concurrent task support ({t})",
                    .{ op_label, redactedUrl(url), err },
                );
                return error.ExchangeFailed;
            },
        };

        job.done.waitTimeout(call_io, .{ .duration = .{ .raw = t, .clock = .awake } }) catch |err| {
            job.gave_up.store(true, .release);
            future.cancel(call_io);
            switch (err) {
                error.Canceled => return error.Canceled,
                error.Timeout => {
                    if (job.result catch null) |ex| {
                        if (ex == .response) return ex;
                    }
                    log.warn(
                        "gcsdriver: {s} to \"{f}\" timed out after {f}",
                        .{ op_label, redactedUrl(url), t },
                    );
                    return error.ExchangeFailed;
                },
            }
        };
        future.await(call_io);
    } else {
        job.run();
    }

    return try job.result;
}

const MetadataAttemptCtx = struct {
    ms: *TokenCache.MetadataState,
    arena: Allocator,
};

fn fetchMetadataToken(ms: *TokenCache.MetadataState, arena: Allocator, io: Io) TokenError!ParsedMetadataToken {
    const exchange = executeHttpExchange(
        &ms.client,
        ms.io,
        io,
        ms.tls,
        ms.timeout,
        ms.url_buf,
        "metadata token fetch",
        MetadataAttemptCtx{ .ms = ms, .arena = arena },
        attemptMetadata,
    ) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Canceled => return error.Canceled,
        error.ExchangeFailed => return error.TokenFailed,
    };
    return parseMetadataExchange(ms.url_buf, arena, exchange);
}

fn rejectMetadata(url: []const u8, msg: []const u8) error{TokenFailed} {
    log.warn("gcsdriver: metadata token response from \"{f}\" {s}", .{ redactedUrl(url), msg });
    return error.TokenFailed;
}

fn parseMetadataExchange(url: []const u8, arena: Allocator, exchange: HttpExchange) TokenError!ParsedMetadataToken {
    switch (exchange) {
        .transport => |err| {
            log.warn("gcsdriver: metadata token fetch from \"{f}\" failed: {t}", .{ redactedUrl(url), err });
            return error.TokenFailed;
        },
        .response => |resp| {
            if (resp.status != .ok) {
                log.warn(
                    "gcsdriver: metadata token fetch from \"{f}\" returned HTTP {d}",
                    .{ redactedUrl(url), @backingInt(resp.status) },
                );
                return error.TokenFailed;
            }
            if (resp.body_too_large) {
                log.warn(
                    "gcsdriver: metadata token response from \"{f}\" exceeded {d} byte limit",
                    .{ redactedUrl(url), max_metadata_body_bytes },
                );
                return error.TokenFailed;
            }
            if (resp.body_error != null) {
                return rejectMetadata(url, "had unsupported content-encoding");
            }
            return parseMetadataTokenJson(url, arena, resp.body);
        },
    }
}

fn parseMetadataTokenJson(url: []const u8, arena: Allocator, body: []const u8) TokenError!ParsedMetadataToken {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, body, .{}) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return rejectMetadata(url, "was not valid JSON"),
    };
    const obj = switch (parsed) {
        .object => |o| o,
        else => return rejectMetadata(url, "was not a JSON object"),
    };

    const access_token_val = obj.get("access_token") orelse return rejectMetadata(url, "missing access_token");
    const access_token = switch (access_token_val) {
        .string => |s| s,
        else => return rejectMetadata(url, "has non-string access_token"),
    };
    if (!isValidBearerToken(access_token)) {
        return rejectMetadata(url, "returned an empty or invalid access_token");
    }

    if (obj.get("token_type")) |tt| switch (tt) {
        .null => {},
        .string => |s| {
            if (s.len > 0 and !std.ascii.eqlIgnoreCase(s, "Bearer")) {
                return rejectMetadata(url, "returned unsupported token_type");
            }
        },
        else => return rejectMetadata(url, "has non-string token_type"),
    };

    var expires_in: i64 = 0;
    if (obj.get("expires_in")) |ei| switch (ei) {
        .integer => |n| {
            if (n < 0) return rejectMetadata(url, "had negative expires_in");
            expires_in = n;
        },
        .float => |f| {
            // `@floatFromInt(maxInt(i64))` rounds up to 2^63 in f64, so `>=` is required to
            // keep `@intFromFloat(f)` strictly within `i64` bounds.
            if (!std.math.isFinite(f) or f < 0 or f >= @as(f64, @floatFromInt(std.math.maxInt(i64)))) {
                return rejectMetadata(url, "had invalid expires_in");
            }
            expires_in = @intFromFloat(f);
        },
        else => return rejectMetadata(url, "had non-numeric expires_in"),
    };

    return .{
        .access_token = access_token,
        .expires_in = expires_in,
    };
}

fn attemptMetadata(
    ctx: MetadataAttemptCtx,
    gave_up: *const std.atomic.Value(bool),
) error{ OutOfMemory, Canceled }!HttpExchange {
    const ms = ctx.ms;
    const arena = ctx.arena;
    if (gave_up.load(.acquire)) return error.Canceled;
    if (ms.tls) {
        refreshCertificateClock(&ms.client, &ms.handshake_lock, ms.io);
        ms.handshake_lock.lockSharedUncancelable(ms.io);
    }
    const requested = ms.client.request(.GET, ms.uri, .{
        .redirect_behavior = .unhandled,
        .headers = .{
            .authorization = .omit,
            .accept_encoding = .omit,
        },
        .extra_headers = &.{
            .{ .name = "Metadata-Flavor", .value = "Google" },
        },
    });
    if (ms.tls) ms.handshake_lock.unlockShared(ms.io);

    var request = requested catch |err| {
        if (gave_up.load(.acquire)) return error.Canceled;
        return transportFailure(err, null);
    };
    defer request.deinit();

    var keep_connection = false;
    defer if (!keep_connection) {
        if (request.connection) |c| c.closing = true;
    };

    if (gave_up.load(.acquire)) return error.Canceled;

    request.sendBodiless() catch |err| {
        if (gave_up.load(.acquire)) return error.Canceled;
        return transportFailure(err, request.connection);
    };

    var response = request.receiveHead(&.{}) catch |err| {
        if (gave_up.load(.acquire)) return error.Canceled;
        return transportFailure(err, request.connection);
    };

    const status = response.head.status;
    if (status != .ok) {
        return .{ .response = .{ .status = status, .body = "" } };
    }
    if (response.head.content_encoding != .identity) {
        return .{ .response = .{ .status = status, .body = "", .body_error = error.HttpContentEncodingUnsupported } };
    }

    var transfer_buffer: [1024]u8 = undefined;
    const reader = response.reader(&transfer_buffer);
    const body = reader.allocRemaining(arena, .limited(max_metadata_body_bytes)) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.StreamTooLong => return .{ .response = .{ .status = status, .body = "", .body_too_large = true } },
        error.ReadFailed => {
            if (gave_up.load(.acquire)) return error.Canceled;
            return transportFailure(response.bodyErr() orelse error.ReadFailed, request.connection);
        },
    };

    if (bodyCutShort(&request.reader)) {
        return .{ .transport = error.ResponseBodyTruncated };
    }
    keep_connection = true;
    return .{ .response = .{ .status = status, .body = body } };
}

pub fn bodyCutShort(reader: *const http.Reader) bool {
    return switch (reader.state) {
        .body_remaining_content_length, .body_remaining_chunk_len => true,
        else => false,
    };
}

pub fn effectiveTransportError(err: anyerror, connection: ?*http.Client.Connection) anyerror {
    const cause: ?anyerror = if (connection) |c| switch (err) {
        error.ReadFailed => c.stream_reader.err,
        error.WriteFailed => c.stream_writer.err,
        else => null,
    } else null;
    return cause orelse err;
}

pub fn transportFailure(err: anyerror, connection: ?*http.Client.Connection) error{ OutOfMemory, Canceled }!HttpExchange {
    switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Canceled => return error.Canceled,
        else => {},
    }
    const effective = effectiveTransportError(err, connection);
    if (effective == error.Canceled) return error.Canceled;
    return .{ .transport = effective };
}

/// Preloads the system CA bundle once on the first HTTPS call with cancels blocked.
fn loadCertificateBundle(client: *http.Client, io: Io) std.crypto.Certificate.Bundle.RescanError!void {
    const prev = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prev);
    const ca_lock = &client.ca_bundle_lock;
    ca_lock.lockUncancelable(io);
    defer ca_lock.unlock(io);
    if (client.now != null) return;
    const now = Io.Clock.real.now(io);
    try client.ca_bundle.rescan(client.allocator, io, now);
    client.now = now;
}

/// Refreshes `client.now` when at least one minute stale so long-lived clients validate
/// renewed/expired certificates against current wall-clock time.
pub fn refreshCertificateClock(client: *http.Client, handshake_lock: *Io.RwLock, io: Io) void {
    const ca_lock = &client.ca_bundle_lock;
    const now = Io.Clock.real.now(io);
    {
        ca_lock.lockSharedUncancelable(io);
        defer ca_lock.unlockShared(io);
        const as_of = client.now orelse return;
        if (@abs(as_of.durationTo(now).nanoseconds) < std.time.ns_per_min) return;
    }
    if (!handshake_lock.tryLock(io)) return;
    defer handshake_lock.unlock(io);
    ca_lock.lockUncancelable(io);
    defer ca_lock.unlock(io);
    if (client.now != null) client.now = now;
}

/// Closes every idle pooled connection on `client`.
fn closeIdleConnections(client: *http.Client, io: Io) void {
    const pool = &client.connection_pool;
    pool.mutex.lockUncancelable(io);
    defer pool.mutex.unlock(io);
    while (pool.free.popFirst()) |node| {
        const connection: *http.Client.Connection = @alignCast(@fieldParentPtr("pool_node", node));
        pool.free_len -= 1;
        connection.destroy(io);
    }
}
