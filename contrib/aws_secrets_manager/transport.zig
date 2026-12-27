//! HTTP transport for AWS Secrets Manager via the AWS Parameters and Secrets Lambda
//! Extension local HTTP endpoint or direct AWS Secrets Manager `GetSecretValue` calls
//! signed with AWS Signature Version 4.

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

        switch (req.mode) {
            .lambda_extension => return switch (try t.fetchLambdaOutcome(arena, req)) {
                .ok => |bytes| bytes,
                .pre_head_transport => error.TransportFailed,
            },
            .direct => return t.fetchDirect(arena, req),
            .auto => {
                if (req.explicit_lambda_endpoint.len > 0) {
                    // Explicit Lambda endpoint always fails closed; never falls back to direct.
                    return switch (try t.fetchLambdaOutcome(arena, req)) {
                        .ok => |bytes| bytes,
                        .pre_head_transport => error.TransportFailed,
                    };
                }
                if (isLambdaAutoDetected(req)) {
                    switch (try t.fetchLambdaOutcome(arena, req)) {
                        .ok => |bytes| return bytes,
                        .pre_head_transport => {
                            const resolved = (try resolveDirectRegionAndCredentialsForFallback(arena, t.io, req)) orelse {
                                log.warn(
                                    "aws_secrets_manager: auto-detected Lambda extension failed before response head for secret \"{f}\", and direct AWS credentials/region are not resolvable for fallback",
                                    .{std.zig.fmtString(req.secret_id)},
                                );
                                return error.TransportFailed;
                            };
                            log.warn(
                                "aws_secrets_manager: auto-detected Lambda extension unreachable for secret \"{f}\"; falling back to direct AWS Secrets Manager in region \"{s}\"",
                                .{ std.zig.fmtString(req.secret_id), resolved.region },
                            );
                            return t.fetchDirectWithResolved(arena, req, resolved.region, resolved.credentials);
                        },
                    }
                }
                return t.fetchDirect(arena, req);
            },
        }
    }

    const LambdaOutcome = union(enum) {
        ok: []const u8,
        pre_head_transport: void,
    };

    fn fetchLambdaOutcome(t: *HttpTransport, arena: Allocator, req: FetchRequest) FetchError!LambdaOutcome {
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
        const uri = std.Uri.parse(request_url) catch {
            log.warn(
                "aws_secrets_manager: Lambda extension URL under \"{f}\" could not be parsed for secret \"{f}\"",
                .{ redacted(base_endpoint), std.zig.fmtString(req.secret_id) },
            );
            return error.InvalidEndpoint;
        };
        const host_header = sigv4.formatHostHeader(arena, uri) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidEndpoint => {
                log.warn(
                    "aws_secrets_manager: Lambda extension endpoint \"{f}\" has an invalid host for secret \"{f}\"",
                    .{ redacted(base_endpoint), std.zig.fmtString(req.secret_id) },
                );
                return error.InvalidEndpoint;
            },
        };

        const extra_headers = [_]http.Header{
            .{ .name = "X-Aws-Parameters-Secrets-Token", .value = token },
        };
        const exchange = try t.executeHttpRequest(arena, .{
            .method = .GET,
            .uri = uri,
            .is_tls = std.mem.eql(u8, uri.scheme, "https"),
            .host_header = host_header,
            .extra_headers = &extra_headers,
            .body = null,
            .log_endpoint = base_endpoint,
            .secret_id = req.secret_id,
        });

        switch (exchange) {
            .pre_head_transport => |err| {
                log.warn(
                    "aws_secrets_manager: Lambda extension request to \"{f}\" failed before response head for secret \"{f}\": {t}",
                    .{ redacted(base_endpoint), std.zig.fmtString(req.secret_id), err },
                );
                return .pre_head_transport;
            },
            .post_head_transport => |err| {
                log.warn(
                    "aws_secrets_manager: Lambda extension response from \"{f}\" failed while reading response for secret \"{f}\": {t}",
                    .{ redacted(base_endpoint), std.zig.fmtString(req.secret_id), err },
                );
                return error.TransportFailed;
            },
            .response_too_large => |status| {
                log.warn(
                    "aws_secrets_manager: Lambda extension response from \"{f}\" (HTTP {d}) exceeded {d} byte limit for secret \"{f}\"",
                    .{ redacted(base_endpoint), @backingInt(status), max_response_body_bytes, std.zig.fmtString(req.secret_id) },
                );
                return error.ResponseTooLarge;
            },
            .response => |resp| {
                const decoded = try decodeHttpResponse(arena, "Lambda extension", base_endpoint, req.secret_id, resp);
                return .{ .ok = decoded };
            },
        }
    }

    fn fetchDirect(t: *HttpTransport, arena: Allocator, req: FetchRequest) FetchError![]const u8 {
        const resolved: ResolvedDirect = blk: {
            // `aws_config.readAwsIniFile` maps `error.Canceled` to `error.ReadFailed`; block
            // cancels across these short local INI reads so any pending caller cancel stays
            // armed for the HTTP exchange or the caller's next cancellation point (matching
            // `loadCertificateBundle`).
            const prev = t.io.swapCancelProtection(.blocked);
            defer _ = t.io.swapCancelProtection(prev);

            const region = (aws_config.resolveRegion(
                arena,
                t.io,
                req.explicit_region,
                req.env_ext_region,
                req.toml_region,
                req.secret_id,
                req.env,
            ) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidRegion, error.ConfigFileReadFailed => {
                    log.warn(
                        "aws_secrets_manager: direct Secrets Manager region resolution failed for secret \"{f}\": {t}",
                        .{ std.zig.fmtString(req.secret_id), err },
                    );
                    return error.InvalidConfig;
                },
            }) orelse {
                log.warn(
                    "aws_secrets_manager: direct Secrets Manager fetch failed for secret \"{f}\": AWS region could not be resolved",
                    .{std.zig.fmtString(req.secret_id)},
                );
                return error.MissingRegion;
            };

            const credentials = (aws_config.resolveCredentials(
                arena,
                t.io,
                req.explicit_credentials,
                req.env,
            ) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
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
            }) orelse {
                log.warn(
                    "aws_secrets_manager: direct Secrets Manager fetch failed for secret \"{f}\": AWS credentials could not be resolved",
                    .{std.zig.fmtString(req.secret_id)},
                );
                return error.MissingCredentials;
            };

            break :blk .{ .region = region, .credentials = credentials };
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
                error.InvalidRegion => {
                    log.warn(
                        "aws_secrets_manager: direct Secrets Manager region \"{f}\" is invalid for secret \"{f}\"",
                        .{ std.zig.fmtString(region), std.zig.fmtString(req.secret_id) },
                    );
                    return error.InvalidConfig;
                },
            });

        const uri = aws_config.validateEndpointUrl(endpoint_url) catch {
            log.warn(
                "aws_secrets_manager: direct Secrets Manager endpoint \"{f}\" is invalid for secret \"{f}\"",
                .{ redacted(endpoint_url), std.zig.fmtString(req.secret_id) },
            );
            return error.InvalidEndpoint;
        };

        const host_header = sigv4.formatHostHeader(arena, uri) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidEndpoint => {
                log.warn(
                    "aws_secrets_manager: direct Secrets Manager endpoint \"{f}\" has an invalid host for secret \"{f}\"",
                    .{ redacted(endpoint_url), std.zig.fmtString(req.secret_id) },
                );
                return error.InvalidEndpoint;
            },
        };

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

        const raw_path = switch (uri.path) {
            .raw, .percent_encoded => |p| p,
        };
        const canonical_uri = if (raw_path.len == 0) "/" else raw_path;

        const signed = try sigv4.signGetSecretValue(arena, .{
            .method = "POST",
            .canonical_uri = canonical_uri,
            .host = host_header,
            .region = region,
            .amz_date = amz_date,
            .payload = request_body,
            .credentials = credentials,
        });

        var extra_headers_buf: [3]http.Header = undefined;
        var extra_len: usize = 2;
        extra_headers_buf[0] = .{ .name = "X-Amz-Target", .value = "secretsmanager.GetSecretValue" };
        extra_headers_buf[1] = .{ .name = "X-Amz-Date", .value = &signed.x_amz_date };
        if (credentials.session_token.len > 0) {
            extra_headers_buf[2] = .{ .name = "X-Amz-Security-Token", .value = credentials.session_token };
            extra_len = 3;
        }

        const exchange = try t.executeHttpRequest(arena, .{
            .method = .POST,
            .uri = uri,
            .is_tls = std.mem.eql(u8, uri.scheme, "https"),
            .host_header = host_header,
            .content_type = .{ .override = "application/x-amz-json-1.1" },
            .authorization = .{ .override = signed.authorization },
            .extra_headers = extra_headers_buf[0..extra_len],
            .body = request_body,
            .log_endpoint = endpoint_url,
            .secret_id = req.secret_id,
        });

        switch (exchange) {
            .pre_head_transport => |err| {
                log.warn(
                    "aws_secrets_manager: direct GetSecretValue to \"{f}\" failed before response head for secret \"{f}\": {t}",
                    .{ redacted(endpoint_url), std.zig.fmtString(req.secret_id), err },
                );
                return error.TransportFailed;
            },
            .post_head_transport => |err| {
                log.warn(
                    "aws_secrets_manager: direct GetSecretValue from \"{f}\" failed while reading response for secret \"{f}\": {t}",
                    .{ redacted(endpoint_url), std.zig.fmtString(req.secret_id), err },
                );
                return error.TransportFailed;
            },
            .response_too_large => |status| {
                log.warn(
                    "aws_secrets_manager: direct GetSecretValue response from \"{f}\" (HTTP {d}) exceeded {d} byte limit for secret \"{f}\"",
                    .{ redacted(endpoint_url), @backingInt(status), max_response_body_bytes, std.zig.fmtString(req.secret_id) },
                );
                return error.ResponseTooLarge;
            },
            .response => |resp| {
                return decodeHttpResponse(arena, "direct GetSecretValue", endpoint_url, req.secret_id, resp);
            },
        }
    }

    const HttpSpec = struct {
        method: http.Method,
        uri: std.Uri,
        is_tls: bool,
        host_header: []const u8,
        content_type: http.Client.Request.Headers.Value = .default,
        authorization: http.Client.Request.Headers.Value = .default,
        extra_headers: []const http.Header = &.{},
        body: ?[]const u8 = null,
        log_endpoint: []const u8,
        secret_id: []const u8,
    };

    const ResponseData = struct {
        status: http.Status,
        body: []const u8,
        body_error: ?anyerror = null,
    };

    const Exchange = union(enum) {
        response: ResponseData,
        response_too_large: http.Status,
        pre_head_transport: anyerror,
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
            const first = try job.transport.attemptPooled(job.arena, job.spec, &job.gave_up);
            if (!first.may_have_reused or job.gave_up.load(.acquire)) return first.exchange;
            switch (first.exchange) {
                .pre_head_transport => |err| {
                    if (!isStalePoolError(err)) return first.exchange;
                    job.transport.closeIdleConnections();
                    return job.transport.attemptFresh(job.arena, job.spec, &job.gave_up);
                },
                else => return first.exchange,
            }
        }
    };

    fn executeHttpRequest(t: *HttpTransport, arena: Allocator, spec: HttpSpec) FetchError!Exchange {
        if (spec.is_tls) {
            t.loadCertificateBundle(&t.client) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return .{ .pre_head_transport = err },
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
        return job.result catch |err| switch (err) {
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

    const AttemptOutcome = struct {
        exchange: Exchange,
        may_have_reused: bool,
    };

    const AttemptMode = struct {
        pooled_conn: ?*http.Client.Connection,
        releases_before: u64,
        keep_alive: bool,
        may_have_reused_out: ?*bool,
    };

    fn attemptPooled(
        t: *HttpTransport,
        arena: Allocator,
        spec: HttpSpec,
        gave_up: *const std.atomic.Value(bool),
    ) error{ OutOfMemory, Canceled }!AttemptOutcome {
        if (gave_up.load(.acquire)) return error.Canceled;
        const releases_before = t.pool_releases_done.load(.seq_cst);
        const pooled_conn = t.findPooledConnection(spec.uri) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
        };
        var may_have_reused = false;
        const exchange = try t.attemptOnClient(&t.client, arena, spec, gave_up, .{
            .pooled_conn = pooled_conn,
            .releases_before = releases_before,
            .keep_alive = true,
            .may_have_reused_out = &may_have_reused,
        });
        return .{ .exchange = exchange, .may_have_reused = may_have_reused };
    }

    fn attemptFresh(
        t: *HttpTransport,
        arena: Allocator,
        spec: HttpSpec,
        gave_up: *const std.atomic.Value(bool),
    ) error{ OutOfMemory, Canceled }!Exchange {
        if (gave_up.load(.acquire)) return error.Canceled;
        if (spec.is_tls) {
            t.loadCertificateBundle(&t.fresh_client) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return .{ .pre_head_transport = err },
            };
            if (gave_up.load(.acquire)) return error.Canceled;
        }
        return t.attemptOnClient(&t.fresh_client, arena, spec, gave_up, .{
            .pooled_conn = null,
            .releases_before = 0,
            .keep_alive = false,
            .may_have_reused_out = null,
        });
    }

    fn attemptOnClient(
        t: *HttpTransport,
        client: *http.Client,
        arena: Allocator,
        spec: HttpSpec,
        gave_up: *const std.atomic.Value(bool),
        mode: AttemptMode,
    ) error{ OutOfMemory, Canceled }!Exchange {
        if (spec.is_tls) {
            t.refreshCertificateClock(client);
            t.handshake_lock.lockSharedUncancelable(t.io);
        }
        const requested = client.request(spec.method, spec.uri, .{
            .connection = mode.pooled_conn,
            .keep_alive = mode.keep_alive,
            .redirect_behavior = .unhandled,
            .headers = .{
                .host = .{ .override = spec.host_header },
                .content_type = spec.content_type,
                .authorization = spec.authorization,
            },
            .extra_headers = spec.extra_headers,
        });
        if (spec.is_tls) t.handshake_lock.unlockShared(t.io);

        var request = requested catch |err| {
            if (mode.pooled_conn) |c| {
                c.closing = true;
                client.connection_pool.release(c, t.io);
            }
            if (gave_up.load(.acquire)) return error.Canceled;
            return transportFailure(err, null, false);
        };
        defer {
            const may_pool = mode.may_have_reused_out != null and if (request.connection) |c| !c.closing else false;
            if (may_pool) _ = t.pool_releases_in_flight.fetchAdd(1, .seq_cst);
            request.deinit();
            if (may_pool) {
                _ = t.pool_releases_done.fetchAdd(1, .seq_cst);
                _ = t.pool_releases_in_flight.fetchSub(1, .seq_cst);
            }
        }

        if (mode.may_have_reused_out) |out| {
            out.* = if (mode.pooled_conn != null) true else blk: {
                const in_flight_after = t.pool_releases_in_flight.load(.seq_cst);
                const releases_after = t.pool_releases_done.load(.seq_cst);
                break :blk in_flight_after != 0 or releases_after != mode.releases_before;
            };
        }

        if (gave_up.load(.acquire)) {
            if (request.connection) |c| c.closing = true;
            return error.Canceled;
        }

        // Send request head and optional body. If writing fails (for example, EPIPE/ECONNRESET
        // because the server rejected the request early with an HTTP 4xx/5xx response and closed
        // before reading all request bytes), still inspect for a response head already buffered
        // on the socket before deciding whether the failure occurred before any server response.
        var send_err: ?anyerror = null;
        sendRequestPayload(&request, spec.body) catch |err| {
            request.keep_alive = false;
            if (request.connection) |c| c.closing = true;
            if (gave_up.load(.acquire)) return error.Canceled;
            if (transportErrorIsCanceled(err, request.connection)) return error.Canceled;
            send_err = err;
        };

        // Inspect the response head before `receiveHead` so response-head errors raised
        // after bytes arrive from the server fail closed instead of falling back as
        // unreachable, while pre-response EOF/reset still classifies as pre-head transport.
        switch (inspectResponseHead(&request.reader)) {
            .ok => {},
            .non_ok_status => |status| {
                if (request.connection) |c| c.closing = true;
                return .{ .response = .{ .status = status, .body = "" } };
            },
            .ok_unsupported_content_encoding => {
                if (request.connection) |c| c.closing = true;
                return .{ .response = .{
                    .status = .ok,
                    .body = "",
                    .body_error = error.HttpContentEncodingUnsupported,
                } };
            },
            .response_head_failed => |err| {
                if (request.connection) |c| c.closing = true;
                if (gave_up.load(.acquire)) return error.Canceled;
                return transportFailure(err, request.connection, true);
            },
            .pre_head_read_failed => |err| {
                if (request.connection) |c| c.closing = true;
                if (gave_up.load(.acquire)) return error.Canceled;
                if (transportErrorIsCanceled(err, request.connection)) return error.Canceled;
                return transportFailure(send_err orelse err, request.connection, false);
            },
        }

        request.accept_encoding = @splat(true);
        var response = request.receiveHead(&.{}) catch |err| {
            if (request.connection) |c| c.closing = true;
            if (gave_up.load(.acquire)) return error.Canceled;
            // At least one complete HTTP response head already arrived in `inspectResponseHead`,
            // so any subsequent `receiveHead` failure (e.g. after a 100 Continue) must fail closed.
            return transportFailure(err, request.connection, true);
        };

        const status = response.head.status;
        if (status != .ok) {
            // Non-200 bodies are never read or logged; close the connection instead of draining.
            if (request.connection) |c| c.closing = true;
            return .{ .response = .{ .status = status, .body = "" } };
        }
        if (send_err) |err| {
            // Never accept an HTTP 200 payload for an incompletely written request, and never
            // fall back to direct once the server has answered.
            if (request.connection) |c| c.closing = true;
            return transportFailure(err, request.connection, true);
        }

        const encoding = response.head.content_encoding;
        if (encoding == .compress) {
            if (request.connection) |c| c.closing = true;
            return .{ .response = .{
                .status = status,
                .body = "",
                .body_error = error.UnsupportedCompressionMethod,
            } };
        }
        if (encoding == .identity) {
            if (response.head.content_length) |content_len| {
                if (content_len > max_response_body_bytes) {
                    if (request.connection) |c| c.closing = true;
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
        const body = reader.allocRemaining(arena, .limited(max_response_body_bytes)) catch |err| {
            if (request.connection) |c| c.closing = true;
            switch (err) {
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
                    return transportFailure(response.bodyErr() orelse error.ReadFailed, request.connection, true);
                },
            }
        };

        if (encoding == .identity and bodyCutShort(&request.reader)) {
            if (request.connection) |c| c.closing = true;
            return .{ .post_head_transport = error.ResponseBodyTruncated };
        }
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

fn resolveDirectRegionAndCredentialsForFallback(
    arena: Allocator,
    io: Io,
    req: HttpTransport.FetchRequest,
) error{OutOfMemory}!?ResolvedDirect {
    // `aws_config.readAwsIniFile` maps `error.Canceled` to `error.ReadFailed`; block cancels
    // across these short local INI reads so any pending caller cancel stays armed for the
    // fallback HTTP exchange or the caller's next cancellation point.
    const prev = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prev);

    const region = (aws_config.resolveRegion(
        arena,
        io,
        req.explicit_region,
        req.env_ext_region,
        req.toml_region,
        req.secret_id,
        req.env,
    ) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidRegion, error.ConfigFileReadFailed => return null,
    }) orelse return null;

    const credentials = (aws_config.resolveCredentials(
        arena,
        io,
        req.explicit_credentials,
        req.env,
    ) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidCredentials,
        error.IncompleteEnvCredentials,
        error.CredentialsFileReadFailed,
        error.IncompleteFileCredentials,
        => return null,
    }) orelse return null;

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

fn isStalePoolError(err: anyerror) bool {
    return err == error.HttpConnectionClosing or
        err == error.EndOfStream or
        err == error.ConnectionResetByPeer or
        err == error.BrokenPipe or
        err == error.SocketUnconnected;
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
            in.fillMore() catch |err| switch (err) {
                error.EndOfStream => return if (head_len == 0)
                    .{ .pre_head_read_failed = error.HttpConnectionClosing }
                else
                    .{ .response_head_failed = error.HttpRequestTruncated },
                error.ReadFailed => return if (head_len == 0)
                    .{ .pre_head_read_failed = error.ReadFailed }
                else
                    .{ .response_head_failed = error.ReadFailed },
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
    if (!std.mem.eql(u8, first_line[0..8], "HTTP/1.1") and
        !std.mem.eql(u8, first_line[0..8], "HTTP/1.0"))
    {
        return null;
    }
    if (first_line[8] != ' ') return null;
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

fn transportErrorIsCanceled(err: anyerror, connection: ?*http.Client.Connection) bool {
    return effectiveTransportError(err, connection) == error.Canceled;
}

fn transportFailure(
    err: anyerror,
    connection: ?*http.Client.Connection,
    after_head: bool,
) error{ OutOfMemory, Canceled }!HttpTransport.Exchange {
    switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Canceled => return error.Canceled,
        else => {},
    }
    const effective = effectiveTransportError(err, connection);
    if (effective == error.Canceled) return error.Canceled;
    return if (after_head)
        .{ .post_head_transport = effective }
    else
        .{ .pre_head_transport = effective };
}
