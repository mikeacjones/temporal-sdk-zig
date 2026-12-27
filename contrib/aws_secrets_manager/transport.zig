//! HTTP transport for AWS Secrets Manager via the AWS Parameters and Secrets Lambda
//! Extension local HTTP endpoint or direct AWS Secrets Manager `GetSecretValue` calls
//! signed with AWS Signature Version 4.

const builtin = @import("builtin");
const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

const root = @import("root.zig");
const aws_config = @import("aws_config.zig");
const sigv4 = @import("sigv4.zig");
const payload = @import("payload.zig");

const TransportMode = root.TransportMode;
const Credentials = root.Credentials;

const log = std.log.scoped(.temporal_aws_secrets_manager);

/// Maximum response body size accepted from either Lambda Extension or Secrets Manager (1 MiB).
pub const max_response_body_bytes: usize = 1 * 1024 * 1024;

/// Default local HTTP port of the AWS Parameters and Secrets Lambda Extension.
const default_lambda_port: u16 = 2773;

/// Upper bound on request timeouts to avoid deadline overflow when added to a monotonic clock.
const max_timeout: Io.Duration = .fromSeconds(std.math.maxInt(i64));

/// Wraps a backing `Allocator` and blocks `std.Io` cancels around each call so Debug
/// stack-capture locks cannot swallow a timeout cancellation meant for an in-flight HTTP call.
const CancelBlockingAllocator = struct {
    io: Io,
    backing: Allocator,

    fn allocator(self: *CancelBlockingAllocator) Allocator {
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

/// Formats an endpoint URL for logging with any URI userinfo before `@` redacted as `***`.
fn redacted(endpoint: []const u8) Redacted {
    return .{ .endpoint = endpoint };
}

const Redacted = struct {
    endpoint: []const u8,

    pub fn format(r: Redacted, w: *Io.Writer) Io.Writer.Error!void {
        const e = r.endpoint;
        const start = if (std.mem.find(u8, e, "://")) |i| i + 3 else 0;
        const at = std.mem.findScalarLast(u8, e[start..], '@') orelse
            return w.print("{f}", .{std.zig.fmtString(e)});
        return w.print("{f}***{f}", .{ std.zig.fmtString(e[0..start]), std.zig.fmtString(e[start + at ..]) });
    }
};

/// Thread-safe, heap-pinned HTTP transport shared across concurrent secret fetches.
///
/// Supports AWS Parameters and Secrets Lambda Extension (`GET /secretsmanager/get`) and
/// direct AWS Secrets Manager (`POST /` with `X-Amz-Target: secretsmanager.GetSecretValue`
/// and AWS SigV4), with `.auto` detection and pre-head fallback.
pub const HttpTransport = struct {
    gpa: Allocator,
    io: Io,
    /// Embedded on the heap-pinned `HttpTransport` so `client.allocator` and
    /// `fresh_client.allocator` remain valid.
    allocator: CancelBlockingAllocator,
    client: http.Client,
    /// Non-pooling HTTP client (`connection_pool.free_size = 0`) used for stale-pool retries
    /// so concurrent releases into `client.connection_pool` cannot hand a retry another stale
    /// socket.
    fresh_client: http.Client,
    /// Tracks releases of keep-alive connections into `client.connection_pool.free` so a call
    /// whose initial pool lookup missed can detect if a concurrent release could have fed
    /// `client.request` a reused pooled socket.
    pool_releases_in_flight: std.atomic.Value(u64) = .init(0),
    pool_releases_done: std.atomic.Value(u64) = .init(0),
    /// Held shared across `client.request` on HTTPS calls where `std.crypto.tls.Client` reads
    /// `client.now` without a lock, and exclusively via `tryLock` in `refreshCertificateClock`.
    handshake_lock: Io.RwLock = .init,
    timeout: ?Io.Duration,

    pub const FetchError = error{
        OutOfMemory,
        InvalidConfig,
        MissingLambdaToken,
        MissingCredentials,
        MissingRegion,
        InvalidEndpoint,
        TransportFailed,
        HttpError,
        Timeout,
        ResponseTooLarge,
        InvalidSecretResponse,
        MissingSecretValue,
        InvalidSecretBinary,
    };

    pub const FetchRequest = struct {
        secret_id: []const u8,
        mode: TransportMode,
        explicit_lambda_endpoint: []const u8 = "",
        lambda_session_token: []const u8 = "",
        explicit_direct_endpoint: []const u8 = "",
        explicit_region: []const u8 = "",
        env_ext_region: []const u8 = "",
        toml_region: []const u8 = "",
        explicit_credentials: ?Credentials = null,
        env: aws_config.EnvLookup,
    };

    /// Allocates and initializes a heap-pinned `HttpTransport`.
    /// `gpa` must be thread-safe and outlive the transport.
    pub fn init(gpa: Allocator, io: Io, timeout: ?Io.Duration) error{OutOfMemory}!*HttpTransport {
        const t = try gpa.create(HttpTransport);
        const clamped_timeout: ?Io.Duration = if (timeout) |d|
            .fromNanoseconds(@max(0, @min(d.nanoseconds, max_timeout.nanoseconds)))
        else
            null;
        t.* = .{
            .gpa = gpa,
            .io = io,
            .allocator = .{ .io = io, .backing = gpa },
            .client = undefined,
            .fresh_client = undefined,
            .handshake_lock = .init,
            .timeout = clamped_timeout,
        };
        t.client = .{ .allocator = t.allocator.allocator(), .io = io };
        t.fresh_client = .{
            .allocator = t.allocator.allocator(),
            .io = io,
            .connection_pool = .{ .free_size = 0 },
        };
        return t;
    }

    /// Closes all pooled HTTP connections and frees `t`. No `fetchSecret` call may be in flight.
    pub fn deinit(t: *HttpTransport) void {
        const gpa = t.gpa;
        t.client.deinit();
        t.fresh_client.deinit();
        gpa.destroy(t);
    }

    /// Fetches and decodes a secret's raw payload bytes (`SecretString` or decoded `SecretBinary`)
    /// into `call_arena`. Safe to call concurrently from multiple threads on one `*HttpTransport`.
    pub fn fetchSecret(t: *HttpTransport, call_arena: Allocator, req: FetchRequest) FetchError![]const u8 {
        var blocking: CancelBlockingAllocator = .{ .io = t.io, .backing = call_arena };
        const arena = blocking.allocator();

        if (req.secret_id.len == 0) {
            log.warn("aws_secrets_manager: fetchSecret failed: secret_id must not be empty", .{});
            return error.InvalidConfig;
        }

        return switch (req.mode) {
            .lambda_extension => (try t.fetchLambda(arena, req)) orelse error.TransportFailed,
            .direct => t.fetchDirect(arena, req),
            .auto => blk: {
                if (req.explicit_lambda_endpoint.len > 0) {
                    // Explicit Lambda endpoint always fails closed; never falls back to direct.
                    break :blk (try t.fetchLambda(arena, req)) orelse error.TransportFailed;
                }
                if (isLambdaAutoDetected(req)) {
                    if (try t.fetchLambda(arena, req)) |bytes| break :blk bytes;
                    const resolved = resolveDirectConfig(arena, t.io, req) catch |err| switch (err) {
                        error.OutOfMemory => return error.OutOfMemory,
                        else => {
                            log.warn(
                                "aws_secrets_manager: auto-detected Lambda extension failed before response head for secret \"{f}\", and direct AWS credentials/region are not resolvable for fallback",
                                .{std.zig.fmtString(req.secret_id)},
                            );
                            return error.TransportFailed;
                        },
                    };
                    log.warn(
                        "aws_secrets_manager: auto-detected Lambda extension unreachable for secret \"{f}\"; falling back to direct AWS Secrets Manager in region \"{s}\"",
                        .{ std.zig.fmtString(req.secret_id), resolved.region },
                    );
                    break :blk t.fetchDirectWithResolved(arena, req, resolved.region, resolved.credentials);
                }
                break :blk t.fetchDirect(arena, req);
            },
        };
    }

    /// Returns `null` on a pre-head transport failure so `.auto` mode can fall back to direct.
    fn fetchLambda(t: *HttpTransport, arena: Allocator, req: FetchRequest) FetchError!?[]const u8 {
        const token = nonEmpty(req.lambda_session_token) orelse
            nonEmpty(req.env.get("AWS_SESSION_TOKEN")) orelse {
            log.warn(
                "aws_secrets_manager: Lambda extension fetch failed for secret \"{f}\": missing session token (set lambda_session_token or AWS_SESSION_TOKEN)",
                .{std.zig.fmtString(req.secret_id)},
            );
            return error.MissingLambdaToken;
        };
        aws_config.validateNoCrLf(token) catch {
            log.warn(
                "aws_secrets_manager: Lambda extension fetch failed for secret \"{f}\": session token contains invalid CR/LF bytes",
                .{std.zig.fmtString(req.secret_id)},
            );
            return error.InvalidConfig;
        };

        const base_endpoint: []const u8 = if (req.explicit_lambda_endpoint.len > 0) blk: {
            _ = aws_config.validateEndpointUrl(req.explicit_lambda_endpoint) catch {
                log.warn(
                    "aws_secrets_manager: Lambda extension endpoint \"{f}\" is invalid for secret \"{f}\"",
                    .{ redacted(req.explicit_lambda_endpoint), std.zig.fmtString(req.secret_id) },
                );
                return error.InvalidEndpoint;
            };
            break :blk std.mem.trimEnd(u8, req.explicit_lambda_endpoint, "/");
        } else blk: {
            const port: u16 = if (nonEmpty(req.env.get("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT"))) |port_text|
                aws_config.parseLambdaPort(port_text) catch {
                    log.warn(
                        "aws_secrets_manager: invalid PARAMETERS_SECRETS_EXTENSION_HTTP_PORT \"{f}\" for secret \"{f}\"",
                        .{ std.zig.fmtString(port_text), std.zig.fmtString(req.secret_id) },
                    );
                    return error.InvalidConfig;
                }
            else
                default_lambda_port;
            break :blk try arena.print("http://localhost:{d}", .{port});
        };

        const encoded_secret_id = try sigv4.uriEncode(arena, req.secret_id, true);
        const request_url = try arena.print("{s}/secretsmanager/get?secretId={s}", .{ base_endpoint, encoded_secret_id });
        const uri = std.Uri.parse(request_url) catch return error.InvalidEndpoint;
        const host_header = try sigv4.formatHostHeader(arena, uri);

        const extra_headers = [_]http.Header{
            .{ .name = "X-Aws-Parameters-Secrets-Token", .value = token },
        };
        return t.executeHttpRequest(arena, .{
            .source_name = "Lambda extension",
            .method = .GET,
            .uri = uri,
            .host_header = host_header,
            .extra_headers = &extra_headers,
            .log_endpoint = base_endpoint,
            .secret_id = req.secret_id,
        });
    }

    fn fetchDirect(t: *HttpTransport, arena: Allocator, req: FetchRequest) FetchError![]const u8 {
        const resolved = resolveDirectConfig(arena, t.io, req) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.MissingRegion => {
                log.warn(
                    "aws_secrets_manager: direct Secrets Manager fetch failed for secret \"{f}\": AWS region could not be resolved",
                    .{std.zig.fmtString(req.secret_id)},
                );
                return error.MissingRegion;
            },
            error.MissingCredentials => {
                log.warn(
                    "aws_secrets_manager: direct Secrets Manager fetch failed for secret \"{f}\": AWS credentials could not be resolved",
                    .{std.zig.fmtString(req.secret_id)},
                );
                return error.MissingCredentials;
            },
            error.InvalidRegion, error.ConfigFileReadFailed => {
                log.warn(
                    "aws_secrets_manager: direct Secrets Manager region resolution failed for secret \"{f}\": {t}",
                    .{ std.zig.fmtString(req.secret_id), err },
                );
                return error.InvalidConfig;
            },
            error.InvalidCredentials,
            error.IncompleteEnvCredentials,
            error.CredentialsFileReadFailed,
            error.IncompleteFileCredentials,
            => {
                log.warn(
                    "aws_secrets_manager: direct Secrets Manager credentials resolution failed for secret \"{f}\": {t}",
                    .{ std.zig.fmtString(req.secret_id), err },
                );
                return error.InvalidConfig;
            },
        };

        return t.fetchDirectWithResolved(arena, req, resolved.region, resolved.credentials);
    }

    fn fetchDirectWithResolved(
        t: *HttpTransport,
        arena: Allocator,
        req: FetchRequest,
        region: []const u8,
        credentials: Credentials,
    ) FetchError![]const u8 {
        const endpoint_url: []const u8 = nonEmpty(req.explicit_direct_endpoint) orelse
            nonEmpty(req.env.get("AWS_ENDPOINT_URL_SECRETSMANAGER")) orelse
            nonEmpty(req.env.get("AWS_ENDPOINT_URL")) orelse
            (aws_config.defaultSecretsManagerEndpoint(arena, region) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidRegion => return error.InvalidConfig,
            });

        const uri = aws_config.validateEndpointUrl(endpoint_url) catch {
            log.warn(
                "aws_secrets_manager: direct Secrets Manager endpoint \"{f}\" is invalid for secret \"{f}\"",
                .{ redacted(endpoint_url), std.zig.fmtString(req.secret_id) },
            );
            return error.InvalidEndpoint;
        };

        const host_header = try sigv4.formatHostHeader(arena, uri);

        const GetSecretValueRequest = struct {
            SecretId: []const u8,
        };
        const request_body = try std.json.Stringify.valueAlloc(
            arena,
            GetSecretValueRequest{ .SecretId = req.secret_id },
            .{},
        );

        const now = Io.Clock.real.now(t.io);
        const amz_date = sigv4.formatAmzDate(now.toSeconds()) catch {
            log.warn(
                "aws_secrets_manager: system clock timestamp {d} is out of valid SigV4 range for secret \"{f}\"",
                .{ now.toSeconds(), std.zig.fmtString(req.secret_id) },
            );
            return error.TransportFailed;
        };

        const canonical_uri = switch (uri.path) {
            .raw, .percent_encoded => |p| p,
        };

        const signed = try sigv4.signGetSecretValue(arena, .{
            .method = "POST",
            .canonical_uri = canonical_uri,
            .host = host_header,
            .region = region,
            .amz_date = amz_date,
            .payload = request_body,
            .credentials = credentials,
        });

        const extra_headers_buf = [_]http.Header{
            .{ .name = "X-Amz-Target", .value = "secretsmanager.GetSecretValue" },
            .{ .name = "X-Amz-Date", .value = &signed.x_amz_date },
            .{ .name = "X-Amz-Security-Token", .value = credentials.session_token },
        };
        const extra_len: usize = if (credentials.session_token.len > 0) 3 else 2;

        return (try t.executeHttpRequest(arena, .{
            .source_name = "direct GetSecretValue",
            .method = .POST,
            .uri = uri,
            .host_header = host_header,
            .content_type = .{ .override = "application/x-amz-json-1.1" },
            .authorization = .{ .override = signed.authorization },
            .extra_headers = extra_headers_buf[0..extra_len],
            .body = request_body,
            .log_endpoint = endpoint_url,
            .secret_id = req.secret_id,
        })) orelse error.TransportFailed;
    }

    const HttpSpec = struct {
        source_name: []const u8,
        method: http.Method,
        uri: std.Uri,
        host_header: []const u8,
        content_type: http.Client.Request.Headers.Value = .default,
        authorization: http.Client.Request.Headers.Value = .default,
        extra_headers: []const http.Header = &.{},
        body: ?[]const u8 = null,
        log_endpoint: []const u8,
        secret_id: []const u8,

        fn isTls(spec: HttpSpec) bool {
            return std.mem.eql(u8, spec.uri.scheme, "https");
        }
    };

    const ResponseData = struct {
        status: http.Status,
        body: []const u8,
        body_error: ?anyerror = null,
    };

    const PreHeadTransportError = struct {
        err: anyerror,
        during_send: bool = false,
    };

    const Exchange = union(enum) {
        response: ResponseData,
        response_too_large: http.Status,
        pre_head_transport: PreHeadTransportError,
        post_head_transport: anyerror,
    };

    const Job = struct {
        transport: *HttpTransport,
        arena: Allocator,
        spec: HttpSpec,
        result: error{ OutOfMemory, Canceled }!Exchange = error.Canceled,
        done: Io.Event = .unset,
        gave_up: std.atomic.Value(bool) = .init(false),

        fn run(job: *Job) void {
            defer job.done.set(job.transport.io);
            job.result = job.exchange();
        }

        fn exchange(job: *Job) error{ OutOfMemory, Canceled }!Exchange {
            var may_have_reused = false;
            const first = try job.transport.attempt(job.arena, job.spec, &job.gave_up, &may_have_reused);
            if (!may_have_reused or job.gave_up.load(.acquire)) return first;
            switch (first) {
                .pre_head_transport => |failure| {
                    if (!isStalePoolError(builtin.os.tag, failure.err, failure.during_send)) return first;
                    job.transport.closeIdleConnections();
                    return job.transport.attempt(job.arena, job.spec, &job.gave_up, null);
                },
                else => return first,
            }
        }
    };

    /// Executes `spec`, logs and decodes the response, or returns `null` if the exchange
    /// failed before any response head arrived.
    fn executeHttpRequest(t: *HttpTransport, arena: Allocator, spec: HttpSpec) FetchError!?[]const u8 {
        const exchange: Exchange = blk: {
            if (spec.isTls()) {
                t.loadCertificateBundle(&t.client) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    else => break :blk .{ .pre_head_transport = .{ .err = err } },
                };
            }

            var job: Job = .{
                .transport = t,
                .arena = arena,
                .spec = spec,
            };
            if (t.timeout) |timeout| {
                try t.runWithTimeout(&job, spec, timeout);
            } else {
                job.run();
            }
            break :blk job.result catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.Canceled => {
                    log.warn(
                        "aws_secrets_manager: request to \"{f}\" canceled for secret \"{f}\"",
                        .{ redacted(spec.log_endpoint), std.zig.fmtString(spec.secret_id) },
                    );
                    // Re-arm cancel only when `job.run()` ran on the caller's task (`timeout == null`);
                    // with a timeout, `job.result == error.Canceled` belongs to the child task.
                    if (t.timeout == null) t.io.recancel();
                    return error.TransportFailed;
                },
            };
        };

        switch (exchange) {
            .pre_head_transport => |failure| {
                log.warn(
                    "aws_secrets_manager: {s} request to \"{f}\" failed before response head for secret \"{f}\": {t}",
                    .{ spec.source_name, redacted(spec.log_endpoint), std.zig.fmtString(spec.secret_id), failure.err },
                );
                return null;
            },
            .post_head_transport => |err| {
                log.warn(
                    "aws_secrets_manager: {s} response from \"{f}\" failed while reading response for secret \"{f}\": {t}",
                    .{ spec.source_name, redacted(spec.log_endpoint), std.zig.fmtString(spec.secret_id), err },
                );
                return error.TransportFailed;
            },
            .response_too_large => |status| {
                log.warn(
                    "aws_secrets_manager: {s} response from \"{f}\" (HTTP {d}) exceeded {d} byte limit for secret \"{f}\"",
                    .{ spec.source_name, redacted(spec.log_endpoint), @backingInt(status), max_response_body_bytes, std.zig.fmtString(spec.secret_id) },
                );
                return error.ResponseTooLarge;
            },
            .response => |resp| {
                return try decodeHttpResponse(arena, spec.source_name, spec.log_endpoint, spec.secret_id, resp);
            },
        }
    }

    fn runWithTimeout(t: *HttpTransport, job: *Job, spec: HttpSpec, timeout: Io.Duration) FetchError!void {
        const io = t.io;
        const prev = io.swapCancelProtection(.blocked);
        const started = io.concurrent(Job.run, .{job});
        _ = io.swapCancelProtection(prev);

        var future = started catch |err| switch (err) {
            error.ConcurrencyUnavailable => {
                log.warn(
                    "aws_secrets_manager: request to \"{f}\" failed for secret \"{f}\": timeout requires concurrent task support ({t})",
                    .{ redacted(spec.log_endpoint), std.zig.fmtString(spec.secret_id), err },
                );
                return error.TransportFailed;
            },
        };

        job.done.waitTimeout(io, .{ .duration = .{ .raw = timeout, .clock = .awake } }) catch |err| {
            job.gave_up.store(true, .release);
            future.cancel(io);
            switch (err) {
                error.Canceled => {
                    log.warn(
                        "aws_secrets_manager: request to \"{f}\" canceled for secret \"{f}\"",
                        .{ redacted(spec.log_endpoint), std.zig.fmtString(spec.secret_id) },
                    );
                    io.recancel();
                    return error.TransportFailed;
                },
                error.Timeout => {
                    if (job.result catch null) |exchange| {
                        if (exchange == .response or exchange == .response_too_large) return;
                    }
                    log.warn(
                        "aws_secrets_manager: request to \"{f}\" timed out after {f} for secret \"{f}\"",
                        .{ redacted(spec.log_endpoint), timeout, std.zig.fmtString(spec.secret_id) },
                    );
                    return error.Timeout;
                },
            }
        };
        future.await(io);
    }

    /// Preloads the system CA bundle once on the first HTTPS request for `client`, with cancels
    /// blocked so a timeout cancel cannot be swallowed inside local file reads during rescan.
    fn loadCertificateBundle(t: *HttpTransport, client: *http.Client) std.crypto.Certificate.Bundle.RescanError!void {
        const io = t.io;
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

    /// Refreshes `client.now` when at least 1 minute stale so long-lived transports verify
    /// renewed/expired TLS certificates against current wall-clock time.
    fn refreshCertificateClock(t: *HttpTransport, client: *http.Client) void {
        const ca_lock = &client.ca_bundle_lock;
        const now = Io.Clock.real.now(t.io);
        {
            ca_lock.lockSharedUncancelable(t.io);
            defer ca_lock.unlockShared(t.io);
            const as_of = client.now orelse return;
            if (@abs(as_of.durationTo(now).nanoseconds) < std.time.ns_per_min) return;
        }
        if (!t.handshake_lock.tryLock(t.io)) return;
        defer t.handshake_lock.unlock(t.io);
        ca_lock.lockUncancelable(t.io);
        defer ca_lock.unlock(t.io);
        if (client.now != null) client.now = now;
    }

    fn findPooledConnection(t: *HttpTransport, uri: std.Uri) Io.Cancelable!?*http.Client.Connection {
        const protocol = http.Client.Protocol.fromUri(uri) orelse return null;
        var host_name_buffer: [Io.net.HostName.max_len]u8 = undefined;
        const host_name = Io.net.HostName.fromUri(uri, &host_name_buffer) catch return null;
        const port: u16 = uri.port orelse switch (protocol) {
            .plain => 80,
            .tls => 443,
        };
        return t.client.connection_pool.findConnection(t.io, .{
            .host = host_name,
            .port = port,
            .protocol = protocol,
        });
    }

    fn closeIdleConnections(t: *HttpTransport) void {
        const pool = &t.client.connection_pool;
        pool.mutex.lockUncancelable(t.io);
        defer pool.mutex.unlock(t.io);
        while (pool.free.popFirst()) |node| {
            const connection: *http.Client.Connection = @alignCast(@fieldParentPtr("pool_node", node));
            pool.free_len -= 1;
            connection.destroy(t.io);
        }
    }

    /// Executes a single HTTP attempt. When `may_have_reused_out` is non-null, runs on the
    /// pooled `t.client` with keep-alive and reports whether a pooled socket may have been
    /// reused; when null, runs a fresh non-pooled retry on `t.fresh_client`.
    fn attempt(
        t: *HttpTransport,
        arena: Allocator,
        spec: HttpSpec,
        gave_up: *const std.atomic.Value(bool),
        may_have_reused_out: ?*bool,
    ) error{ OutOfMemory, Canceled }!Exchange {
        if (gave_up.load(.acquire)) return error.Canceled;
        const pooled = may_have_reused_out != null;
        const client = if (pooled) &t.client else &t.fresh_client;
        const is_tls = spec.isTls();

        var pooled_conn: ?*http.Client.Connection = null;
        var releases_before: u64 = 0;
        if (pooled) {
            releases_before = t.pool_releases_done.load(.seq_cst);
            pooled_conn = try t.findPooledConnection(spec.uri);
        } else if (is_tls) {
            t.loadCertificateBundle(client) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return .{ .pre_head_transport = .{ .err = err } },
            };
            if (gave_up.load(.acquire)) return error.Canceled;
        }

        if (is_tls) {
            t.refreshCertificateClock(client);
            t.handshake_lock.lockSharedUncancelable(t.io);
        }
        const requested = client.request(spec.method, spec.uri, .{
            .connection = pooled_conn,
            .keep_alive = pooled,
            .redirect_behavior = .unhandled,
            .headers = .{
                .host = .{ .override = spec.host_header },
                .content_type = spec.content_type,
                .authorization = spec.authorization,
            },
            .extra_headers = spec.extra_headers,
        });
        if (is_tls) t.handshake_lock.unlockShared(t.io);

        var request = requested catch |err| {
            if (pooled_conn) |c| {
                c.closing = true;
                client.connection_pool.release(c, t.io);
            }
            if (gave_up.load(.acquire)) return error.Canceled;
            return transportFailure(err, null, .pre_head);
        };
        defer {
            const may_pool = pooled and if (request.connection) |c| !c.closing else false;
            if (may_pool) _ = t.pool_releases_in_flight.fetchAdd(1, .seq_cst);
            request.deinit();
            if (may_pool) {
                _ = t.pool_releases_done.fetchAdd(1, .seq_cst);
                _ = t.pool_releases_in_flight.fetchSub(1, .seq_cst);
            }
        }
        var keep_connection = false;
        defer if (!keep_connection) {
            if (request.connection) |c| c.closing = true;
        };

        if (may_have_reused_out) |out| {
            out.* = pooled_conn != null or
                t.pool_releases_in_flight.load(.seq_cst) != 0 or
                t.pool_releases_done.load(.seq_cst) != releases_before;
        }

        if (gave_up.load(.acquire)) return error.Canceled;

        // Send request head and optional body. If writing fails (for example, EPIPE/ECONNRESET
        // because the server rejected the request early with an HTTP 4xx/5xx response and closed
        // before reading all request bytes), still inspect for a response head already buffered
        // on the socket before deciding whether the failure occurred before any server response.
        var send_err: ?anyerror = null;
        sendRequestPayload(&request, spec.body) catch |err| {
            request.keep_alive = false;
            if (gave_up.load(.acquire)) return error.Canceled;
            if (effectiveTransportError(err, request.connection) == error.Canceled) return error.Canceled;
            send_err = err;
        };

        // Inspect the response head before `receiveHead` so response-head errors raised
        // after bytes arrive from the server fail closed instead of falling back as
        // unreachable, while pre-response EOF/reset still classifies as pre-head transport.
        switch (inspectResponseHead(&request.reader)) {
            .ok => {},
            .non_ok_status => |status| return .{ .response = .{ .status = status, .body = "" } },
            .ok_unsupported_content_encoding => return .{ .response = .{
                .status = .ok,
                .body = "",
                .body_error = error.HttpContentEncodingUnsupported,
            } },
            .response_head_failed => |err| {
                if (gave_up.load(.acquire)) return error.Canceled;
                return transportFailure(err, request.connection, .post_head);
            },
            .pre_head_read_failed => |err| {
                if (gave_up.load(.acquire)) return error.Canceled;
                if (effectiveTransportError(err, request.connection) == error.Canceled) return error.Canceled;
                if (send_err) |write_err| {
                    return transportFailure(write_err, request.connection, .pre_head_send);
                }
                return transportFailure(err, request.connection, .pre_head);
            },
        }

        request.accept_encoding = @splat(true);
        var response = request.receiveHead(&.{}) catch |err| {
            if (gave_up.load(.acquire)) return error.Canceled;
            // At least one complete HTTP response head already arrived in `inspectResponseHead`,
            // so any subsequent `receiveHead` failure (e.g. after a 100 Continue) must fail closed.
            return transportFailure(err, request.connection, .post_head);
        };

        const status = response.head.status;
        if (status != .ok) {
            // Non-200 bodies are never read or logged; close the connection instead of draining.
            return .{ .response = .{ .status = status, .body = "" } };
        }
        if (send_err) |err| {
            // Never accept an HTTP 200 payload for an incompletely written request, and never
            // fall back to direct once the server has answered.
            return transportFailure(err, request.connection, .post_head);
        }

        const encoding = response.head.content_encoding;
        if (encoding == .compress) {
            return .{ .response = .{
                .status = status,
                .body = "",
                .body_error = error.UnsupportedCompressionMethod,
            } };
        }
        if (encoding == .identity) {
            if (response.head.content_length) |content_len| {
                if (content_len > max_response_body_bytes) {
                    return .{ .response_too_large = status };
                }
            }
        }

        const decompress_buffer: []u8 = switch (encoding) {
            .identity => &.{},
            .zstd => try arena.alloc(u8, std.compress.zstd.default_window_len + std.compress.zstd.block_size_max),
            .deflate, .gzip => try arena.alloc(u8, std.compress.flate.max_window_len),
            .compress => unreachable,
        };
        var transfer_buffer: [64]u8 = undefined;
        var decompress: http.Decompress = .{ .none = request.reader.in };
        const reader = response.readerDecompressing(&transfer_buffer, &decompress, decompress_buffer);
        const body = reader.allocRemaining(arena, .limited(max_response_body_bytes)) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.StreamTooLong => return .{ .response_too_large = status },
            error.ReadFailed => {
                const decompress_err: ?anyerror = switch (encoding) {
                    .identity, .compress => null,
                    .deflate, .gzip => decompress.flate.err,
                    .zstd => decompress.zstd.err,
                };
                if (decompress_err) |e| {
                    if (e != error.ReadFailed) {
                        if (e == error.EndOfStream and bodyCutShort(&request.reader)) {
                            return .{ .post_head_transport = error.ResponseBodyTruncated };
                        }
                        return .{ .response = .{ .status = status, .body = "", .body_error = e } };
                    }
                }
                if (gave_up.load(.acquire)) return error.Canceled;
                return transportFailure(response.bodyErr() orelse error.ReadFailed, request.connection, .post_head);
            },
        };

        if (encoding == .identity and bodyCutShort(&request.reader)) {
            return .{ .post_head_transport = error.ResponseBodyTruncated };
        }
        keep_connection = true;
        return .{ .response = .{ .status = status, .body = body } };
    }
};

fn sendRequestPayload(request: *http.Client.Request, body: ?[]const u8) Io.Writer.Error!void {
    if (body) |bytes| {
        request.transfer_encoding = .{ .content_length = bytes.len };
        var body_writer = try request.sendBodyUnflushed(&.{});
        try body_writer.writer.writeAll(bytes);
        try body_writer.end();
        try request.connection.?.flush();
    } else {
        try request.sendBodiless();
    }
}

fn decodeHttpResponse(
    arena: Allocator,
    source_name: []const u8,
    endpoint: []const u8,
    secret_id: []const u8,
    resp: HttpTransport.ResponseData,
) HttpTransport.FetchError![]const u8 {
    if (resp.status != .ok) {
        log.warn(
            "aws_secrets_manager: {s} request to \"{f}\" returned HTTP {d} for secret \"{f}\"",
            .{ source_name, redacted(endpoint), @backingInt(resp.status), std.zig.fmtString(secret_id) },
        );
        return error.HttpError;
    }
    if (resp.body_error) |err| {
        log.warn(
            "aws_secrets_manager: {s} response from \"{f}\" (HTTP 200) could not be decoded for secret \"{f}\": {t}",
            .{ source_name, redacted(endpoint), std.zig.fmtString(secret_id), err },
        );
        return error.InvalidSecretResponse;
    }

    return payload.decodeSecretResponse(arena, resp.body) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidSecretResponse => {
            log.warn(
                "aws_secrets_manager: {s} response from \"{f}\" was not valid secret JSON for secret \"{f}\"",
                .{ source_name, redacted(endpoint), std.zig.fmtString(secret_id) },
            );
            return error.InvalidSecretResponse;
        },
        error.MissingSecretValue => {
            log.warn(
                "aws_secrets_manager: {s} response from \"{f}\" had neither SecretString nor SecretBinary for secret \"{f}\"",
                .{ source_name, redacted(endpoint), std.zig.fmtString(secret_id) },
            );
            return error.MissingSecretValue;
        },
        error.InvalidSecretBinary => {
            log.warn(
                "aws_secrets_manager: {s} response from \"{f}\" had invalid base64 SecretBinary for secret \"{f}\"",
                .{ source_name, redacted(endpoint), std.zig.fmtString(secret_id) },
            );
            return error.InvalidSecretBinary;
        },
        else => return error.InvalidSecretResponse,
    };
}

const ResolvedDirect = struct {
    region: []const u8,
    credentials: Credentials,
};

const ResolveDirectConfigError = aws_config.ResolveRegionError || aws_config.ResolveCredentialsError || error{
    MissingRegion,
    MissingCredentials,
};

fn resolveDirectConfig(
    arena: Allocator,
    io: Io,
    req: HttpTransport.FetchRequest,
) ResolveDirectConfigError!ResolvedDirect {
    // `aws_config.readAwsIniFile` maps `error.Canceled` to `error.ReadFailed`; block cancels
    // across these short local INI reads so any pending caller cancel stays armed for the
    // HTTP exchange or the caller's next cancellation point (matching `loadCertificateBundle`).
    const prev = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prev);

    const region = (try aws_config.resolveRegion(
        arena,
        io,
        req.explicit_region,
        req.env_ext_region,
        req.toml_region,
        req.secret_id,
        req.env,
    )) orelse return error.MissingRegion;

    const credentials = (try aws_config.resolveCredentials(
        arena,
        io,
        req.explicit_credentials,
        req.env,
    )) orelse return error.MissingCredentials;

    return .{ .region = region, .credentials = credentials };
}

fn isLambdaAutoDetected(req: HttpTransport.FetchRequest) bool {
    const has_token = req.lambda_session_token.len > 0 or nonEmpty(req.env.get("AWS_SESSION_TOKEN")) != null;
    if (!has_token) return false;
    return nonEmpty(req.env.get("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT")) != null or
        nonEmpty(req.env.get("AWS_LAMBDA_FUNCTION_NAME")) != null;
}

fn nonEmpty(value: ?[]const u8) ?[]const u8 {
    const v = value orelse return null;
    return if (v.len > 0) v else null;
}

/// Reports whether a pre-head transport failure on `os_tag` indicates a stale pooled
/// keep-alive socket that may be retried once on a fresh connection.
///
/// On Darwin (XNU `bsd/kern/uipc_socket.c`), `sendmsg()` on a TCP socket whose peer is
/// concurrently tearing down the connection can fail with `EPROTOTYPE` (errno 41), which
/// Zig's `std.Io.Threaded.netWritePosix` maps to `error.Unexpected`. Only write-phase
/// (`during_send == true`) `error.Unexpected` failures on Darwin qualify; connect, TLS
/// setup, and pre-head read failures stay fail-closed.
pub fn isStalePoolError(os_tag: std.Target.Os.Tag, err: anyerror, during_send: bool) bool {
    if (err == error.HttpConnectionClosing or
        err == error.EndOfStream or
        err == error.ConnectionResetByPeer or
        err == error.BrokenPipe or
        err == error.SocketUnconnected)
    {
        return true;
    }
    return os_tag.isDarwin() and during_send and err == error.Unexpected;
}

fn bodyCutShort(reader: *const http.Reader) bool {
    return switch (reader.state) {
        .body_remaining_content_length, .body_remaining_chunk_len => true,
        else => false,
    };
}

const HeadInspection = union(enum) {
    /// A complete, parseable response head is buffered; proceed to `request.receiveHead`.
    ok,
    /// Response bytes arrived with a valid non-200 HTTP status line, even though the
    /// full header block could not be parsed by `std.http.Client`.
    non_ok_status: http.Status,
    /// Response head had status 200 with a `Content-Encoding` unsupported by `std.http.Client`.
    ok_unsupported_content_encoding,
    /// Response bytes arrived, then reading or parsing the response head failed.
    /// Must fail closed (never fall back to direct or retry as a stale pooled connection).
    response_head_failed: anyerror,
    /// EOF or read error occurred before any response byte arrived (`head_len == 0`).
    pre_head_read_failed: anyerror,
};

fn inspectResponseHead(reader: *http.Reader) HeadInspection {
    const in = reader.in;
    var hp: http.HeadParser = .{};
    var head_len: usize = 0;
    while (hp.state != .finished) {
        if (head_len >= reader.max_head_len) {
            if (parseStatusLine(in.buffered()[0..head_len])) |status| {
                if (status != .ok and status != .@"continue") {
                    return .{ .non_ok_status = status };
                }
            }
            return .{ .response_head_failed = error.HttpHeadersOversize };
        }
        const remaining = in.buffered()[head_len..];
        if (remaining.len == 0) {
            in.fillMore() catch |err| {
                if (head_len == 0) {
                    return .{ .pre_head_read_failed = if (err == error.EndOfStream) error.HttpConnectionClosing else error.ReadFailed };
                }
                return .{ .response_head_failed = if (err == error.EndOfStream) error.HttpRequestTruncated else error.ReadFailed };
            };
            continue;
        }
        head_len += hp.feed(remaining);
    }

    const head_bytes = in.buffered()[0..head_len];
    _ = http.Client.Response.Head.parse(head_bytes) catch |err| {
        if (parseStatusLine(head_bytes)) |status| {
            if (status == .ok and err == error.HttpContentEncodingUnsupported) {
                return .ok_unsupported_content_encoding;
            }
            if (status != .ok and status != .@"continue") {
                return .{ .non_ok_status = status };
            }
        }
        return .{ .response_head_failed = err };
    };
    return .ok;
}

fn parseStatusLine(bytes: []const u8) ?http.Status {
    const crlf = std.mem.find(u8, bytes, "\r\n") orelse return null;
    const first_line = bytes[0..crlf];
    if (first_line.len < 12) return null;
    if (!std.mem.startsWith(u8, first_line, "HTTP/1.1 ") and
        !std.mem.startsWith(u8, first_line, "HTTP/1.0 "))
    {
        return null;
    }
    if (first_line.len > 12 and first_line[12] != ' ') return null;
    if (!std.ascii.isDigit(first_line[9]) or
        !std.ascii.isDigit(first_line[10]) or
        !std.ascii.isDigit(first_line[11]))
    {
        return null;
    }
    const code = std.fmt.parseInt(u10, first_line[9..12], 10) catch return null;
    if (code < 100 or code > 599) return null;
    return @fromBackingInt(code);
}

fn effectiveTransportError(err: anyerror, connection: ?*http.Client.Connection) anyerror {
    const cause: ?anyerror = if (connection) |c| switch (err) {
        error.ReadFailed => c.stream_reader.err,
        error.WriteFailed => c.stream_writer.err,
        else => null,
    } else null;
    return cause orelse err;
}

const FailurePhase = enum {
    pre_head,
    pre_head_send,
    post_head,
};

fn transportFailure(
    err: anyerror,
    connection: ?*http.Client.Connection,
    phase: FailurePhase,
) error{ OutOfMemory, Canceled }!HttpTransport.Exchange {
    switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Canceled => return error.Canceled,
        else => {},
    }
    const effective = effectiveTransportError(err, connection);
    if (effective == error.Canceled) return error.Canceled;
    return switch (phase) {
        .pre_head => .{ .pre_head_transport = .{ .err = effective, .during_send = false } },
        .pre_head_send => .{ .pre_head_transport = .{ .err = effective, .during_send = true } },
        .post_head => .{ .post_head_transport = effective },
    };
}
