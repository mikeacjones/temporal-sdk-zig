//! Google Cloud Storage external payload storage driver implementation.
//!
//! Speaks the GCS JSON API v1:
//! - Upload (`store`):
//!   `POST {endpoint}/upload/storage/v1/b/{encoded_bucket}/o?uploadType=media&name={query_encoded_key}&ifGenerationMatch=0`
//!   HTTP 200 and HTTP 412 (Precondition Failed) both succeed idempotently.
//! - Download (`retrieve`):
//!   `GET {endpoint}/storage/v1/b/{encoded_bucket}/o/{path_segment_encoded_key}?alt=media`
//!   Verifies SHA-256 integrity against the claim's `hash_value` before protobuf `Payload.decode`.

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

const Payload = temporal.converter.Payload;
const Context = temporal.converter.Context;
const StorageDriver = temporal.converter.StorageDriver;
const StorageClaim = temporal.converter.StorageClaim;
const StorageError = temporal.converter.StorageError;

const root = @import("root.zig");
const key = @import("key.zig");
const token_mod = @import("token.zig");

const CancelBlockingAllocator = token_mod.CancelBlockingAllocator;
const redactedUrl = token_mod.redactedUrl;

const log = std.log.scoped(.temporal);

/// Upper bound on timeout duration to avoid clock addition overflow.
const max_timeout: Io.Duration = .fromSeconds(std.math.maxInt(i64));

/// Maximum upload response body drained to preserve keep-alive pooling.
const max_upload_response_drain_bytes: usize = 256 * 1024;

/// Experimental: may change or be removed without notice.
/// Thread-safe Google Cloud Storage external payload storage driver.
///
/// Holds a heap-allocated state pointer so `Driver` may be copied or moved by value while
/// `driver()` remains valid until `deinit`.
pub const Driver = struct {
    state: *State,

    /// Experimental: may change or be removed without notice.
    /// Validates and copies `options` and initializes the driver without making any network
    /// calls. `gpa` must be thread-safe and outlive the driver; `io` is used for pooled HTTP
    /// connections and `deinit`.
    pub fn init(gpa: Allocator, io: Io, options: root.Options) root.InitError!Driver {
        const state = try gpa.create(State);
        errdefer gpa.destroy(state);
        state.* = .{
            .gpa = gpa,
            .io = io,
            .allocator = .{ .io = io, .backing = gpa },
            .client = undefined,
            .arena = .init(gpa),
            .driver_name = "",
            .endpoint = "",
            .tls = false,
            .bucket = .{ .name = "" },
            .token_cache = .{ .gpa = gpa, .kind = .none },
            .max_payload_size = options.max_payload_size,
            .timeout = null,
        };
        errdefer state.arena.deinit();
        errdefer state.token_cache.deinit();

        try state.configure(options);
        state.client = .{ .allocator = state.allocator.allocator(), .io = io };
        return .{ .state = state };
    }

    /// Experimental: may change or be removed without notice.
    /// Closes pooled HTTP connections and releases all resources owned by the driver.
    /// Call after every client and worker using the driver has been closed; no `store` or
    /// `retrieve` call may be in flight.
    pub fn deinit(d: *Driver) void {
        const state = d.state;
        const gpa = state.gpa;
        state.client.deinit();
        state.token_cache.deinit();
        state.arena.deinit();
        gpa.destroy(state);
        d.* = undefined;
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the `temporal.converter.StorageDriver` value to configure in
    /// `client.Options.external_storage`. Valid until `deinit`.
    pub fn driver(d: *const Driver) StorageDriver {
        return .{
            .name = d.state.driver_name,
            .driver_type = root.driver_type,
            .ptr = d.state,
            .vtable = &vtable,
        };
    }

    const vtable: StorageDriver.VTable = .{
        .store = storeVtable,
        .retrieve = retrieveVtable,
    };

    fn storeVtable(
        ptr: *anyopaque,
        call_arena: Allocator,
        io: Io,
        context: *const Context,
        payloads: []const Payload,
    ) StorageError![]StorageClaim {
        const state: *State = @ptrCast(@alignCast(ptr));
        return state.store(call_arena, io, context, payloads);
    }

    fn retrieveVtable(
        ptr: *anyopaque,
        call_arena: Allocator,
        io: Io,
        claims: []const StorageClaim,
    ) StorageError![]Payload {
        const state: *State = @ptrCast(@alignCast(ptr));
        return state.retrieve(call_arena, io, claims);
    }
};

fn reject(comptime fmt: []const u8, args: anytype) error{InvalidOptions} {
    log.warn("gcsdriver.Driver.init: " ++ fmt, args);
    return error.InvalidOptions;
}

const BucketKey = struct {
    bucket: []const u8,
    object_key: []const u8,
};

const BucketKeyContext = struct {
    pub fn hash(_: BucketKeyContext, k: BucketKey) u64 {
        var h = std.hash.Wyhash.init(0);
        h.update(k.bucket);
        h.update(&.{0});
        h.update(k.object_key);
        return h.final();
    }

    pub fn eql(_: BucketKeyContext, a: BucketKey, b: BucketKey) bool {
        return std.mem.eql(u8, a.bucket, b.bucket) and std.mem.eql(u8, a.object_key, b.object_key);
    }
};

const PreparedStoreItem = struct {
    bucket: []const u8,
    object_key: []const u8,
    bytes: []const u8,
    claim: StorageClaim,
};

const RequestKind = enum {
    upload,
    download,
};

const RequestSpec = struct {
    kind: RequestKind,
    uri: std.Uri,
    authorization: http.Client.Request.Headers.Value,
    body: ?[]const u8 = null,
    max_response_bytes: usize,
};

const Exchange = union(enum) {
    response: struct {
        status: http.Status,
        body: []const u8,
        body_too_large: bool = false,
        body_error: ?anyerror = null,
    },
    transport: anyerror,
};

const Job = struct {
    state: *State,
    io: Io,
    arena: Allocator,
    spec: RequestSpec,
    result: error{ OutOfMemory, Canceled }!Exchange = error.Canceled,
    done: Io.Event = .unset,
    gave_up: std.atomic.Value(bool) = .init(false),

    fn run(job: *Job) void {
        defer job.done.set(job.io);
        job.result = job.exchange();
    }

    fn exchange(job: *Job) error{ OutOfMemory, Canceled }!Exchange {
        const first = try job.state.attempt(job.arena, job.spec, &job.gave_up);
        if (first == .response or job.gave_up.load(.acquire)) return first;
        // Close idle pooled connections before retrying once on a fresh connection.
        // Both GCS upload (`ifGenerationMatch=0`, 412 treated as success) and download (GET)
        // are idempotent, so a single transport retry is safe.
        token_mod.closeIdleConnections(&job.state.client, job.state.io);
        return job.state.attempt(job.arena, job.spec, &job.gave_up);
    }
};

const State = struct {
    gpa: Allocator,
    io: Io,
    allocator: CancelBlockingAllocator,
    client: http.Client,
    arena: std.heap.ArenaAllocator,
    driver_name: []const u8,
    endpoint: []const u8,
    tls: bool,
    bucket: root.Bucket,
    token_cache: token_mod.TokenCache,
    max_payload_size: usize,
    timeout: ?Io.Duration,
    handshake_lock: Io.RwLock = .init,

    fn configure(s: *State, options: root.Options) root.InitError!void {
        const arena = s.arena.allocator();

        if (options.driver_name.len == 0) {
            return reject("Options.driver_name must not be empty", .{});
        }
        if (!std.unicode.utf8ValidateSlice(options.driver_name)) {
            return reject("Options.driver_name must be valid UTF-8", .{});
        }

        const endpoint = options.endpoint;
        const uri = std.Uri.parse(endpoint) catch |err|
            return reject("Options.endpoint \"{f}\" is not a valid URL ({t})", .{ redactedUrl(endpoint), err });
        if (!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) {
            return reject("Options.endpoint \"{f}\" has scheme \"{f}\"; use lowercase http:// or https://", .{ redactedUrl(endpoint), std.zig.fmtString(uri.scheme) });
        }
        const has_host = if (uri.host) |h| !h.isEmpty() else false;
        if (!has_host) {
            return reject("Options.endpoint \"{f}\" has no host", .{redactedUrl(endpoint)});
        }
        var host_buf: [Io.net.HostName.max_len]u8 = undefined;
        _ = Io.net.HostName.fromUri(uri, &host_buf) catch |err|
            return reject("Options.endpoint \"{f}\" has an unsupported host ({t})", .{ redactedUrl(endpoint), err });
        if (uri.user != null or uri.password != null) {
            return reject("Options.endpoint \"{f}\" must not contain credentials", .{redactedUrl(endpoint)});
        }
        if (uri.query != null or uri.fragment != null) {
            return reject("Options.endpoint \"{f}\" must not have a query or fragment", .{redactedUrl(endpoint)});
        }
        const path = switch (uri.path) {
            .raw, .percent_encoded => |p| p,
        };
        for (path) |c| {
            if (c < 0x21 or c > 0x7e) {
                return reject("Options.endpoint \"{f}\" has invalid characters in its path", .{redactedUrl(endpoint)});
            }
        }

        if (options.max_payload_size == 0) {
            return reject("Options.max_payload_size must be greater than zero", .{});
        }

        if (options.timeout) |t| {
            if (t.nanoseconds <= 0) {
                return reject("Options.timeout must be positive, not {f}; set it to null for no limit", .{t});
            }
            s.timeout = .fromNanoseconds(@min(t.nanoseconds, max_timeout.nanoseconds));
        }

        const configured_bucket: root.Bucket = switch (options.bucket) {
            .name => |name| blk: {
                if (!key.isValidBucketName(name)) {
                    return reject("Options.bucket.name \"{f}\" is not a valid GCS bucket name", .{std.zig.fmtString(name)});
                }
                break :blk .{ .name = try arena.dupe(u8, name) };
            },
            .selector => |sel| .{ .selector = sel },
        };

        const token_cache = try token_mod.TokenCache.init(s.gpa, s.io, options.token_provider);
        errdefer {
            var tc = token_cache;
            tc.deinit();
        }

        const trimmed_endpoint = std.mem.trimEnd(u8, endpoint, "/");
        s.driver_name = try arena.dupe(u8, options.driver_name);
        s.endpoint = try arena.dupe(u8, trimmed_endpoint);
        s.tls = std.mem.eql(u8, uri.scheme, "https");
        s.bucket = configured_bucket;
        s.token_cache = token_cache;
        s.max_payload_size = options.max_payload_size;
    }

    fn store(
        s: *State,
        call_arena: Allocator,
        io: Io,
        context: *const Context,
        payloads: []const Payload,
    ) StorageError![]StorageClaim {
        if (payloads.len == 0) return call_arena.alloc(StorageClaim, 0);

        var blocking: CancelBlockingAllocator = .{ .io = io, .backing = call_arena };
        const arena = blocking.allocator();

        // Prepare, validate, and encode every payload before making any network request.
        const prepared = try arena.alloc(PreparedStoreItem, payloads.len);
        for (payloads, prepared, 0..) |p, *item, i| {
            var encoded: Io.Writer.Allocating = .init(arena);
            p.encode(&encoded.writer, arena) catch return error.OutOfMemory;
            const bytes = encoded.written();
            if (bytes.len > s.max_payload_size) {
                log.warn(
                    "gcsdriver: storing payload {d} failed: encoded size {d} exceeds max_payload_size ({d})",
                    .{ i, bytes.len, s.max_payload_size },
                );
                return error.StorageFailed;
            }

            const bucket: []const u8 = switch (s.bucket) {
                .name => |name| name,
                .selector => |sel| blk: {
                    const selected = sel.select(sel.ptr, arena, context, p) catch |err| switch (err) {
                        error.OutOfMemory => return error.OutOfMemory,
                        error.InvalidBucket => {
                            log.warn("gcsdriver: bucket selector rejected payload {d} with error.InvalidBucket", .{i});
                            return error.StorageFailed;
                        },
                    };
                    if (!key.isValidBucketName(selected)) {
                        log.warn(
                            "gcsdriver: bucket selector returned invalid GCS bucket name \"{f}\" for payload {d}",
                            .{ std.zig.fmtString(selected), i },
                        );
                        return error.StorageFailed;
                    }
                    break :blk selected;
                },
            };

            const hash_hex = key.sha256Hex(bytes);
            const object_key = try key.buildObjectKey(arena, context, &hash_hex);
            const claim = try key.buildClaim(arena, bucket, object_key, &hash_hex);

            item.* = .{
                // Use the arena-owned copy in `claim` so selectors reusing a scratch buffer
                // across payloads in one batch cannot overwrite earlier items' bucket names.
                .bucket = claim.get(key.claim_bucket).?,
                .object_key = object_key,
                .bytes = bytes,
                .claim = claim,
            };
        }

        const claims = try arena.alloc(StorageClaim, payloads.len);
        var uploaded: std.HashMapUnmanaged(BucketKey, StorageClaim, BucketKeyContext, 80) = .empty;

        for (prepared, claims) |item, *claim_out| {
            const dedup_key: BucketKey = .{ .bucket = item.bucket, .object_key = item.object_key };
            if (uploaded.get(dedup_key)) |existing| {
                claim_out.* = existing;
                continue;
            }

            const authorization = try s.resolveAuthorization(arena, io, "store");
            const encoded_bucket = try key.encodePathSegment(arena, item.bucket);
            const encoded_name = try key.encodeQueryValue(arena, item.object_key);
            const upload_url = try arena.print(
                "{s}/upload/storage/v1/b/{s}/o?uploadType=media&name={s}&ifGenerationMatch=0",
                .{ s.endpoint, encoded_bucket, encoded_name },
            );
            const uri = std.Uri.parse(upload_url) catch {
                log.warn(
                    "gcsdriver: storing object \"{f}\" in bucket \"{s}\" failed: invalid upload URI",
                    .{ std.zig.fmtString(item.object_key), item.bucket },
                );
                return error.StorageFailed;
            };

            const exchange = try s.executeExchange(arena, io, .{
                .kind = .upload,
                .uri = uri,
                .authorization = authorization,
                .body = item.bytes,
                .max_response_bytes = max_upload_response_drain_bytes,
            }, "store");

            switch (exchange) {
                .transport => |err| {
                    log.warn(
                        "gcsdriver: uploading object \"{f}\" to bucket \"{s}\" at \"{f}\" failed: {t}",
                        .{ std.zig.fmtString(item.object_key), item.bucket, redactedUrl(s.endpoint), err },
                    );
                    return error.StorageFailed;
                },
                .response => |resp| {
                    if (resp.status != .ok and resp.status != .precondition_failed) {
                        log.warn(
                            "gcsdriver: uploading object \"{f}\" to bucket \"{s}\" at \"{f}\" returned HTTP {d}",
                            .{ std.zig.fmtString(item.object_key), item.bucket, redactedUrl(s.endpoint), @backingInt(resp.status) },
                        );
                        return error.StorageFailed;
                    }
                },
            }

            try uploaded.put(arena, dedup_key, item.claim);
            claim_out.* = item.claim;
        }

        return claims;
    }

    fn retrieve(
        s: *State,
        call_arena: Allocator,
        io: Io,
        claims: []const StorageClaim,
    ) StorageError![]Payload {
        if (claims.len == 0) return call_arena.alloc(Payload, 0);

        var blocking: CancelBlockingAllocator = .{ .io = io, .backing = call_arena };
        const arena = blocking.allocator();

        // Validate every claim before making any network request.
        const parsed_claims = try arena.alloc(key.ParsedClaim, claims.len);
        for (claims, parsed_claims, 0..) |claim, *parsed, i| {
            parsed.* = key.parseClaim(claim) catch |err| {
                log.warn("gcsdriver: retrieving claim {d} failed: invalid claim ({t})", .{ i, err });
                return error.StorageFailed;
            };
        }

        const download_limit = @max(s.max_payload_size, root.default_max_payload_size);
        const out = try arena.alloc(Payload, claims.len);

        for (parsed_claims, out) |parsed, *payload_out| {
            const authorization = try s.resolveAuthorization(arena, io, "retrieve");
            const encoded_bucket = try key.encodePathSegment(arena, parsed.bucket);
            const encoded_key = try key.encodePathSegment(arena, parsed.key);
            const download_url = try arena.print(
                "{s}/storage/v1/b/{s}/o/{s}?alt=media",
                .{ s.endpoint, encoded_bucket, encoded_key },
            );
            const uri = std.Uri.parse(download_url) catch {
                log.warn(
                    "gcsdriver: retrieving object \"{f}\" from bucket \"{s}\" failed: invalid download URI",
                    .{ std.zig.fmtString(parsed.key), parsed.bucket },
                );
                return error.StorageFailed;
            };

            const exchange = try s.executeExchange(arena, io, .{
                .kind = .download,
                .uri = uri,
                .authorization = authorization,
                .body = null,
                .max_response_bytes = download_limit,
            }, "retrieve");

            const body = switch (exchange) {
                .transport => |err| {
                    log.warn(
                        "gcsdriver: downloading object \"{f}\" from bucket \"{s}\" at \"{f}\" failed: {t}",
                        .{ std.zig.fmtString(parsed.key), parsed.bucket, redactedUrl(s.endpoint), err },
                    );
                    return error.StorageFailed;
                },
                .response => |resp| blk: {
                    if (resp.status != .ok) {
                        log.warn(
                            "gcsdriver: downloading object \"{f}\" from bucket \"{s}\" at \"{f}\" returned HTTP {d}",
                            .{ std.zig.fmtString(parsed.key), parsed.bucket, redactedUrl(s.endpoint), @backingInt(resp.status) },
                        );
                        return error.StorageFailed;
                    }
                    if (resp.body_too_large) {
                        log.warn(
                            "gcsdriver: downloaded object \"{f}\" from bucket \"{s}\" exceeded {d} byte limit",
                            .{ std.zig.fmtString(parsed.key), parsed.bucket, download_limit },
                        );
                        return error.StorageFailed;
                    }
                    if (resp.body_error) |err| {
                        log.warn(
                            "gcsdriver: downloaded object \"{f}\" from bucket \"{s}\" could not be decoded ({t})",
                            .{ std.zig.fmtString(parsed.key), parsed.bucket, err },
                        );
                        return error.StorageFailed;
                    }
                    break :blk resp.body;
                },
            };

            // Verify SHA-256 integrity BEFORE decoding protobuf Payload.
            const actual_hash = key.sha256Hex(body);
            if (!std.ascii.eqlIgnoreCase(&actual_hash, parsed.hash_value)) {
                log.warn(
                    "gcsdriver: retrieving object \"{f}\" from bucket \"{s}\" failed: SHA-256 mismatch (expected {s}, got {s})",
                    .{ std.zig.fmtString(parsed.key), parsed.bucket, parsed.hash_value, actual_hash },
                );
                return error.StorageFailed;
            }

            validateProtobufWire(body) catch {
                log.warn(
                    "gcsdriver: retrieving object \"{f}\" from bucket \"{s}\" failed: malformed protobuf wire framing",
                    .{ std.zig.fmtString(parsed.key), parsed.bucket },
                );
                return error.StorageFailed;
            };

            var reader: Io.Reader = .fixed(body);
            payload_out.* = Payload.decode(&reader, arena) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => {
                    log.warn(
                        "gcsdriver: retrieving object \"{f}\" from bucket \"{s}\" failed: malformed protobuf Payload ({t})",
                        .{ std.zig.fmtString(parsed.key), parsed.bucket, err },
                    );
                    return error.StorageFailed;
                },
            };
        }

        return out;
    }

    fn resolveAuthorization(
        s: *State,
        arena: Allocator,
        io: Io,
        op_name: []const u8,
    ) StorageError!http.Client.Request.Headers.Value {
        const maybe_header = s.token_cache.authorizationHeader(arena, io) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.Canceled => return error.Canceled,
            error.TokenFailed => {
                log.warn("gcsdriver: {s} failed: could not obtain authorization token", .{op_name});
                return error.StorageFailed;
            },
        };
        return if (maybe_header) |h| .{ .override = h } else .omit;
    }

    fn executeExchange(
        s: *State,
        arena: Allocator,
        io: Io,
        spec: RequestSpec,
        op_name: []const u8,
    ) StorageError!Exchange {
        if (s.tls) {
            token_mod.loadCertificateBundle(&s.client, s.io) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => {
                    log.warn(
                        "gcsdriver: {s} request to \"{f}\" failed: could not load system CA bundle ({t})",
                        .{ op_name, redactedUrl(s.endpoint), err },
                    );
                    return error.StorageFailed;
                },
            };
        }

        var job: Job = .{
            .state = s,
            .io = io,
            .arena = arena,
            .spec = spec,
        };

        if (s.timeout) |timeout| {
            const prev = io.swapCancelProtection(.blocked);
            const started = io.concurrent(Job.run, .{&job});
            _ = io.swapCancelProtection(prev);

            var future = started catch |err| switch (err) {
                error.ConcurrencyUnavailable => {
                    log.warn(
                        "gcsdriver: {s} request to \"{f}\" failed: Options.timeout requires concurrent task support ({t})",
                        .{ op_name, redactedUrl(s.endpoint), err },
                    );
                    return error.StorageFailed;
                },
            };

            job.done.waitTimeout(io, .{ .duration = .{ .raw = timeout, .clock = .awake } }) catch |err| {
                job.gave_up.store(true, .release);
                future.cancel(io);
                switch (err) {
                    error.Canceled => return error.Canceled,
                    error.Timeout => {
                        if (job.result catch null) |ex| {
                            if (ex == .response) return ex;
                        }
                        log.warn(
                            "gcsdriver: {s} request to \"{f}\" timed out after {f}",
                            .{ op_name, redactedUrl(s.endpoint), timeout },
                        );
                        return error.StorageFailed;
                    },
                }
            };
            future.await(io);
        } else {
            job.run();
        }

        return try job.result;
    }

    fn attempt(
        s: *State,
        arena: Allocator,
        spec: RequestSpec,
        gave_up: *const std.atomic.Value(bool),
    ) error{ OutOfMemory, Canceled }!Exchange {
        if (gave_up.load(.acquire)) return error.Canceled;

        if (s.tls) {
            token_mod.refreshCertificateClock(&s.client, &s.handshake_lock, s.io);
            s.handshake_lock.lockSharedUncancelable(s.io);
        }
        const method: http.Method = switch (spec.kind) {
            .upload => .POST,
            .download => .GET,
        };
        const content_type: http.Client.Request.Headers.Value = switch (spec.kind) {
            .upload => .{ .override = "application/octet-stream" },
            .download => .omit,
        };
        const requested = s.client.request(method, spec.uri, .{
            .redirect_behavior = .unhandled,
            .headers = .{
                .content_type = content_type,
                .authorization = spec.authorization,
                .accept_encoding = .omit,
            },
        });
        if (s.tls) s.handshake_lock.unlockShared(s.io);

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

        var send_err: ?anyerror = null;
        sendRequestPayload(&request, spec.body) catch |err| {
            if (gave_up.load(.acquire)) return error.Canceled;
            if (effectiveTransportError(err, request.connection) == error.Canceled) return error.Canceled;
            send_err = err;
        };

        if (spec.kind == .download) {
            const unknown_status = unknownEncodingStatus(&request.reader) catch |err| {
                if (gave_up.load(.acquire)) return error.Canceled;
                if (effectiveTransportError(err, request.connection) == error.Canceled) return error.Canceled;
                return transportFailure(send_err orelse err, request.connection);
            };
            if (unknown_status) |status| {
                return .{ .response = .{
                    .status = status,
                    .body = "",
                    .body_error = error.HttpContentEncodingUnsupported,
                } };
            }
            request.accept_encoding = @splat(true);
        }

        if (gave_up.load(.acquire)) return error.Canceled;

        var response = request.receiveHead(&.{}) catch |err| {
            if (gave_up.load(.acquire)) return error.Canceled;
            if (effectiveTransportError(err, request.connection) == error.Canceled) return error.Canceled;
            return transportFailure(send_err orelse err, request.connection);
        };

        const status = response.head.status;

        switch (spec.kind) {
            .upload => {
                // Never treat a 200 OK as valid if the upload body failed to write completely.
                if (send_err) |err| {
                    if (status == .ok) return transportFailure(err, request.connection);
                    return .{ .response = .{ .status = status, .body = "" } };
                }
                if (status == .ok or status == .precondition_failed) {
                    // Drain small fixed-length JSON responses so the connection stays pooled.
                    if (response.head.content_encoding == .identity and response.head.transfer_encoding == .none) {
                        const drainable = if (response.head.content_length) |len| len <= spec.max_response_bytes else false;
                        if (drainable) {
                            var drain_buf: [1024]u8 = undefined;
                            const r = response.reader(&drain_buf);
                            if (r.discardRemaining()) |_| {
                                if (!bodyCutShort(&request.reader)) keep_connection = true;
                            } else |err| {
                                if (!gave_up.load(.acquire) and effectiveTransportError(err, request.connection) == error.Canceled) {
                                    return error.Canceled;
                                }
                            }
                        }
                    }
                }
                return .{ .response = .{ .status = status, .body = "" } };
            },
            .download => {
                if (status != .ok) {
                    return .{ .response = .{ .status = status, .body = "" } };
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
                        if (content_len > spec.max_response_bytes) {
                            return .{ .response = .{ .status = status, .body = "", .body_too_large = true } };
                        }
                    }
                }

                const decompress_buffer: []u8 = switch (encoding) {
                    .identity => &.{},
                    .zstd => try arena.alloc(u8, std.compress.zstd.default_window_len + std.compress.zstd.block_size_max),
                    .deflate, .gzip => try arena.alloc(u8, std.compress.flate.max_window_len),
                    .compress => unreachable,
                };
                var transfer_buffer: [1024]u8 = undefined;
                var decompress: http.Decompress = .{ .none = request.reader.in };
                const reader = response.readerDecompressing(&transfer_buffer, &decompress, decompress_buffer);
                const body = reader.allocRemaining(arena, .limited(spec.max_response_bytes)) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    error.StreamTooLong => return .{ .response = .{ .status = status, .body = "", .body_too_large = true } },
                    error.ReadFailed => {
                        const decompress_err: ?anyerror = switch (encoding) {
                            .identity, .compress => null,
                            .deflate, .gzip => decompress.flate.err,
                            .zstd => decompress.zstd.err,
                        };
                        if (decompress_err) |e| {
                            if (e != error.ReadFailed) {
                                if (e == error.EndOfStream and bodyCutShort(&request.reader)) {
                                    return .{ .transport = error.ResponseBodyTruncated };
                                }
                                return .{ .response = .{ .status = status, .body = "", .body_error = e } };
                            }
                        }
                        if (gave_up.load(.acquire)) return error.Canceled;
                        return transportFailure(response.bodyErr() orelse error.ReadFailed, request.connection);
                    },
                };

                if (encoding == .identity and bodyCutShort(&request.reader)) {
                    return .{ .transport = error.ResponseBodyTruncated };
                }
                keep_connection = true;
                return .{ .response = .{ .status = status, .body = body } };
            },
        }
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

fn bodyCutShort(reader: *const http.Reader) bool {
    return switch (reader.state) {
        .body_remaining_content_length, .body_remaining_chunk_len => true,
        else => false,
    };
}

const HeadPeekError = error{
    HttpHeadersOversize,
    HttpConnectionClosing,
    HttpRequestTruncated,
    ReadFailed,
};

fn unknownEncodingStatus(reader: *http.Reader) HeadPeekError!?http.Status {
    const in = reader.in;
    var hp: http.HeadParser = .{};
    var head_len: usize = 0;
    while (hp.state != .finished) {
        if (head_len >= reader.max_head_len) return error.HttpHeadersOversize;
        const remaining = in.buffered()[head_len..];
        if (remaining.len == 0) {
            in.fillMore() catch |err| switch (err) {
                error.EndOfStream => return if (head_len == 0) error.HttpConnectionClosing else error.HttpRequestTruncated,
                error.ReadFailed => return error.ReadFailed,
            };
            continue;
        }
        head_len += hp.feed(remaining);
    }
    _ = http.Client.Response.Head.parse(in.buffered()[0..head_len]) catch |err| switch (err) {
        error.HttpContentEncodingUnsupported => {
            if (head_len >= 12) {
                const code = std.fmt.parseInt(u10, in.buffered()[9..12], 10) catch return null;
                return @fromBackingInt(code);
            }
            return null;
        },
        else => {},
    };
    return null;
}

fn effectiveTransportError(err: anyerror, connection: ?*http.Client.Connection) anyerror {
    const cause: ?anyerror = if (connection) |c| switch (err) {
        error.ReadFailed => c.stream_reader.err,
        error.WriteFailed => c.stream_writer.err,
        else => null,
    } else null;
    return cause orelse err;
}

fn transportFailure(err: anyerror, connection: ?*http.Client.Connection) error{ OutOfMemory, Canceled }!Exchange {
    switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Canceled => return error.Canceled,
        else => {},
    }
    const effective = effectiveTransportError(err, connection);
    if (effective == error.Canceled) return error.Canceled;
    return .{ .transport = effective };
}

const max_protobuf_group_depth: u32 = 100;

/// Strictly validates top-level protobuf wire framing before `Payload.decode`.
///
/// zig-protobuf's top-level `decodeMessage` treats `error.EndOfStream` from `Tag.decode` as clean
/// EOF even after consuming continuation bytes of an unterminated field tag varint.
fn validateProtobufWire(bytes: []const u8) error{InvalidProtobuf}!void {
    var pos: usize = 0;
    try validateProtobufFields(bytes, &pos, null, 0);
    if (pos != bytes.len) return error.InvalidProtobuf;
}

fn validateProtobufFields(
    bytes: []const u8,
    pos: *usize,
    group_field: ?u29,
    depth: u32,
) error{InvalidProtobuf}!void {
    while (pos.* < bytes.len) {
        const raw_tag = try readProtobufTag(bytes, pos);
        const wire_type: u3 = @intCast(raw_tag & 0x7);
        const field_num: u29 = @intCast(raw_tag >> 3);
        if (field_num == 0 or wire_type > 5) return error.InvalidProtobuf;

        switch (wire_type) {
            0 => _ = try readProtobufVarint(bytes, pos),
            1 => {
                if (bytes.len - pos.* < 8) return error.InvalidProtobuf;
                pos.* += 8;
            },
            2 => {
                const len_u64 = try readProtobufVarint(bytes, pos);
                const len = std.math.cast(usize, len_u64) orelse return error.InvalidProtobuf;
                if (len > bytes.len - pos.*) return error.InvalidProtobuf;
                pos.* += len;
            },
            3 => {
                if (depth >= max_protobuf_group_depth) return error.InvalidProtobuf;
                try validateProtobufFields(bytes, pos, field_num, depth + 1);
            },
            4 => {
                if (group_field) |gf| {
                    if (gf == field_num) return;
                }
                return error.InvalidProtobuf;
            },
            5 => {
                if (bytes.len - pos.* < 4) return error.InvalidProtobuf;
                pos.* += 4;
            },
            else => return error.InvalidProtobuf,
        }
    }
    if (group_field != null) return error.InvalidProtobuf;
}

fn readProtobufTag(bytes: []const u8, pos: *usize) error{InvalidProtobuf}!u32 {
    var val: u32 = 0;
    for (0..5) |i| {
        if (pos.* >= bytes.len) return error.InvalidProtobuf;
        const b = bytes[pos.*];
        pos.* += 1;
        if (i == 4 and b > 0x0f) return error.InvalidProtobuf;
        val |= @as(u32, b & 0x7f) << @intCast(7 * i);
        if ((b & 0x80) == 0) return val;
    }
    return error.InvalidProtobuf;
}

fn readProtobufVarint(bytes: []const u8, pos: *usize) error{InvalidProtobuf}!u64 {
    var val: u64 = 0;
    for (0..10) |i| {
        if (pos.* >= bytes.len) return error.InvalidProtobuf;
        const b = bytes[pos.*];
        pos.* += 1;
        if (i == 9 and b > 0x01) return error.InvalidProtobuf;
        val |= @as(u64, b & 0x7f) << @intCast(7 * i);
        if ((b & 0x80) == 0) return val;
    }
    return error.InvalidProtobuf;
}
