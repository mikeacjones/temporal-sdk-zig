//! Pure-Zig S3 external payload storage driver implementation.

const std = @import("std");
const temporal = @import("temporal");
const root = @import("root.zig");
const sigv4 = @import("sigv4.zig");
const key_mod = @import("key.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const Context = temporal.converter.Context;
const Payload = temporal.converter.Payload;
const StorageClaim = temporal.converter.StorageClaim;
const StorageDriver = temporal.converter.StorageDriver;
const StorageError = temporal.converter.StorageError;

const log = std.log.scoped(.temporal);

/// Upper bound on request timeouts to avoid deadline overflow when added to a monotonic clock.
const max_timeout: Io.Duration = .fromSeconds(std.math.maxInt(i64));

/// Wraps a backing `Allocator` and blocks `std.Io` cancels around each call so a Debug
/// allocator waiting on an `Io` lock cannot swallow a timeout cancellation meant for an
/// in-flight HTTP exchange.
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

/// Formats an endpoint URL for logging with any userinfo before `@` redacted as `***`.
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

fn reject(comptime fmt: []const u8, args: anytype) error{InvalidOptions} {
    log.warn("s3driver.Driver.init: " ++ fmt, args);
    return error.InvalidOptions;
}

/// Experimental: may change or be removed without notice.
///
/// Pure-Zig S3-compatible external payload storage driver. Thread-safe for concurrent
/// `store` and `retrieve` calls across client, workflow-task, activity, and Nexus handler
/// threads. Safe to copy or move by value: `driver()` references heap-allocated state that
/// remains valid until `deinit()`. Release with `deinit()`.
pub const Driver = struct {
    state: *State,

    /// Experimental: may change or be removed without notice.
    ///
    /// Validates and deep-copies string options (including `Bucket.name` and
    /// `CredentialsProvider.static`) without making any network calls. Callback `ptr` values
    /// in `Bucket.selector` and `CredentialsProvider.custom` are borrowed and must outlive
    /// the driver. `gpa` must be thread-safe and outlive the driver; `io` must outlive the
    /// driver and support `io.concurrent` when `options.timeout` is non-null. Release the
    /// returned `Driver` with `deinit()`.
    pub fn init(gpa: Allocator, io: Io, options: root.Options) root.InitError!Driver {
        const state = try gpa.create(State);
        errdefer gpa.destroy(state);

        state.* = .{
            .gpa = gpa,
            .io = io,
            .allocator = .{ .io = io, .backing = gpa },
            .client = .{ .allocator = gpa, .io = io },
            .arena = .init(gpa),
            .static_access_key_id = null,
            .static_secret_access_key = null,
            .static_session_token = null,
            .custom_credentials = null,
            .bucket_name = null,
            .bucket_selector = null,
            .region = "",
            .driver_name = "",
            .scheme = "https",
            .host = "",
            .port = null,
            .base_path = "",
            .force_path_style = false,
            .tls = true,
            .max_payload_size = options.max_payload_size,
            .timeout = options.timeout,
            .handshake_lock = .init,
        };
        errdefer state.freeOwnedSecrets();
        errdefer state.arena.deinit();

        try state.configure(options);
        state.client = .{ .allocator = state.allocator.allocator(), .io = io };
        return .{ .state = state };
    }

    /// Experimental: may change or be removed without notice.
    ///
    /// Closes pooled HTTP connections, zeroes any static credentials, and frees all driver
    /// state. Call after every client and worker using this driver has closed and no `store`
    /// or `retrieve` call is in flight.
    pub fn deinit(d: *Driver) void {
        const state = d.state;
        const gpa = state.gpa;
        state.client.deinit();
        state.freeOwnedSecrets();
        state.arena.deinit();
        gpa.destroy(state);
    }

    /// Experimental: may change or be removed without notice.
    ///
    /// Returns the `temporal.converter.StorageDriver` interface backed by this driver's heap
    /// state. Valid until `deinit()`; `store` and `retrieve` are safe to call concurrently.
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
        arena: Allocator,
        io: Io,
        context: *const Context,
        payloads: []const Payload,
    ) StorageError![]StorageClaim {
        const state: *State = @ptrCast(@alignCast(ptr));
        return state.store(arena, io, context, payloads);
    }

    fn retrieveVtable(
        ptr: *anyopaque,
        arena: Allocator,
        io: Io,
        claims: []const StorageClaim,
    ) StorageError![]Payload {
        const state: *State = @ptrCast(@alignCast(ptr));
        return state.retrieve(arena, io, claims);
    }
};

const State = struct {
    gpa: Allocator,
    io: Io,
    /// Embedded on the heap-pinned `State` so `client.allocator` stays valid across moves.
    allocator: CancelBlockingAllocator,
    client: http.Client,
    /// Holds copied non-secret options (region, driver_name, URL parts, static bucket).
    arena: std.heap.ArenaAllocator,
    /// Owned on `gpa` so static credentials are explicitly zeroed on `deinit`.
    static_access_key_id: ?[]u8,
    static_secret_access_key: ?[]u8,
    static_session_token: ?[]u8,
    custom_credentials: ?root.CredentialsProvider.Custom,
    bucket_name: ?[]const u8,
    bucket_selector: ?root.Bucket.Selector,
    region: []const u8,
    driver_name: []const u8,
    scheme: []const u8,
    host: []const u8,
    port: ?u16,
    base_path: []const u8,
    force_path_style: bool,
    tls: bool,
    max_payload_size: usize,
    timeout: ?Io.Duration,
    /// Held shared across HTTPS `client.request` calls where `std.crypto.tls.Client` reads
    /// `client.now` without a lock, and exclusively via `tryLock` in `refreshCertificateClock`.
    handshake_lock: Io.RwLock,

    fn freeOwnedSecrets(s: *State) void {
        if (s.static_access_key_id) |buf| {
            std.crypto.secureZero(u8, buf);
            s.gpa.free(buf);
            s.static_access_key_id = null;
        }
        if (s.static_secret_access_key) |buf| {
            std.crypto.secureZero(u8, buf);
            s.gpa.free(buf);
            s.static_secret_access_key = null;
        }
        if (s.static_session_token) |buf| {
            std.crypto.secureZero(u8, buf);
            s.gpa.free(buf);
            s.static_session_token = null;
        }
    }

    fn configure(s: *State, options: root.Options) root.InitError!void {
        const arena = s.arena.allocator();

        if (options.driver_name.len == 0) {
            return reject("Options.driver_name must not be empty", .{});
        }
        if (!std.unicode.utf8ValidateSlice(options.driver_name)) {
            return reject("Options.driver_name must be valid UTF-8", .{});
        }

        if (options.region.len == 0) {
            return reject("Options.region must not be empty", .{});
        }
        for (options.region) |c| {
            if (c < 0x21 or c > 0x7e or c == '/' or c == '?' or c == '#' or c == ':' or c == '@') {
                return reject("Options.region \"{f}\" contains invalid characters", .{std.zig.fmtString(options.region)});
            }
        }

        if (options.max_payload_size == 0) {
            return reject("Options.max_payload_size must be positive", .{});
        }

        if (options.timeout) |t| {
            if (t.nanoseconds <= 0) {
                return reject("Options.timeout must be positive, not {f}; set it to null for no limit", .{t});
            }
            s.timeout = .fromNanoseconds(@min(t.nanoseconds, max_timeout.nanoseconds));
        }

        if (options.endpoint) |endpoint| {
            const uri = std.Uri.parse(endpoint) catch |err| {
                return reject("Options.endpoint \"{f}\" is not a valid URL ({t})", .{ redacted(endpoint), err });
            };
            if (!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) {
                return reject("Options.endpoint \"{f}\" has scheme \"{f}\"; use lowercase http:// or https://", .{ redacted(endpoint), std.zig.fmtString(uri.scheme) });
            }
            if (uri.user != null or uri.password != null) {
                return reject("Options.endpoint \"{f}\" must not include userinfo; pass credentials via Options.credentials", .{redacted(endpoint)});
            }
            const has_host = if (uri.host) |h| !h.isEmpty() else false;
            if (!has_host) {
                return reject("Options.endpoint \"{f}\" has no host", .{redacted(endpoint)});
            }
            var host_buf: [Io.net.HostName.max_len]u8 = undefined;
            const parsed_host = Io.net.HostName.fromUri(uri, &host_buf) catch |err| {
                return reject("Options.endpoint \"{f}\" has an unsupported host ({t})", .{ redacted(endpoint), err });
            };
            if (uri.port != null) {
                const after_scheme = endpoint[uri.scheme.len + 3 ..];
                const authority_end = std.mem.findAny(u8, after_scheme, "/?#") orelse after_scheme.len;
                const authority = after_scheme[0..authority_end];
                const colon = std.mem.findScalarLast(u8, authority, ':') orelse {
                    return reject("Options.endpoint \"{f}\" has an invalid port", .{redacted(endpoint)});
                };
                const raw_port = authority[colon + 1 ..];
                if (raw_port.len == 0) {
                    return reject("Options.endpoint \"{f}\" has an empty port", .{redacted(endpoint)});
                }
                for (raw_port) |c| {
                    if (!std.ascii.isDigit(c)) {
                        return reject("Options.endpoint \"{f}\" has a non-numeric port", .{redacted(endpoint)});
                    }
                }
            }
            if (uri.query != null or uri.fragment != null) {
                return reject("Options.endpoint \"{f}\" must not contain a query or fragment", .{redacted(endpoint)});
            }
            const raw_path = switch (uri.path) {
                .raw, .percent_encoded => |p| p,
            };
            var path_i: usize = 0;
            while (path_i < raw_path.len) : (path_i += 1) {
                const c = raw_path[path_i];
                if (c == '%') {
                    if (path_i + 2 >= raw_path.len or !std.ascii.isHex(raw_path[path_i + 1]) or !std.ascii.isHex(raw_path[path_i + 2])) {
                        return reject("Options.endpoint \"{f}\" contains malformed percent-encoding in its path", .{redacted(endpoint)});
                    }
                    path_i += 2;
                } else if (!isUriPathChar(c)) {
                    return reject("Options.endpoint \"{f}\" contains an invalid byte in its path", .{redacted(endpoint)});
                }
            }
            const trimmed_path = std.mem.trimEnd(u8, raw_path, "/");
            s.scheme = try arena.dupe(u8, uri.scheme);
            s.tls = std.mem.eql(u8, uri.scheme, "https");
            s.host = try arena.dupe(u8, parsed_host.bytes);
            s.port = uri.port;
            s.base_path = if (trimmed_path.len == 0) "" else if (trimmed_path[0] == '/')
                try arena.dupe(u8, trimmed_path)
            else
                try arena.print("/{s}", .{trimmed_path});
            s.force_path_style = options.force_path_style orelse true;
        } else {
            s.scheme = "https";
            s.tls = true;
            s.host = try arena.print("s3.{s}.amazonaws.com", .{options.region});
            var host_buf: [Io.net.HostName.max_len]u8 = undefined;
            const default_uri: std.Uri = .{ .scheme = "https", .host = .{ .raw = s.host } };
            _ = Io.net.HostName.fromUri(default_uri, &host_buf) catch |err| {
                return reject("Options.region \"{f}\" does not form a valid AWS S3 host ({t})", .{ std.zig.fmtString(options.region), err });
            };
            s.port = null;
            s.base_path = "";
            s.force_path_style = options.force_path_style orelse false;
        }

        switch (options.bucket) {
            .name => |name| {
                if (!isValidBucketName(name, s.usePathStyle(name), s.host)) {
                    return reject("Options.bucket.name must be a non-empty valid bucket name", .{});
                }
                s.bucket_name = try arena.dupe(u8, name);
            },
            .selector => |sel| {
                s.bucket_selector = sel;
            },
        }

        switch (options.credentials) {
            .static => |creds| {
                if (!areValidCredentials(creds)) {
                    return reject("Options.credentials.static must have non-empty access_key_id and secret_access_key without CR or LF", .{});
                }
                s.static_access_key_id = try s.gpa.dupe(u8, creds.access_key_id);
                s.static_secret_access_key = try s.gpa.dupe(u8, creds.secret_access_key);
                if (creds.session_token) |tok| {
                    if (tok.len > 0) {
                        s.static_session_token = try s.gpa.dupe(u8, tok);
                    }
                }
            },
            .custom => |custom| {
                s.custom_credentials = custom;
            },
        }

        s.region = try arena.dupe(u8, options.region);
        s.driver_name = try arena.dupe(u8, options.driver_name);
        s.max_payload_size = options.max_payload_size;
    }

    fn resolveCredentials(s: *State, arena: Allocator, call_io: Io) StorageError!ResolvedCredentials {
        if (s.custom_credentials) |custom| {
            const creds = custom.get(custom.ptr, arena, call_io) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.Canceled => return error.Canceled,
                error.CredentialsFailed => {
                    log.warn("s3driver \"{s}\": custom credentials provider failed", .{s.driver_name});
                    return error.StorageFailed;
                },
            };
            if (!areValidCredentials(creds)) {
                log.warn("s3driver \"{s}\": custom credentials provider returned empty or malformed credentials", .{s.driver_name});
                return error.StorageFailed;
            }
            // Copy custom credentials for the duration of the batch and zero them on exit so
            // credentials remain stable across all HEAD/PUT/GET requests in this call.
            const alloc = s.allocator.allocator();
            var resolved: ResolvedCredentials = .{ .creds = .{
                .access_key_id = "",
                .secret_access_key = "",
            } };
            errdefer resolved.deinit(alloc);
            const ak = try alloc.dupe(u8, creds.access_key_id);
            resolved.owned_access_key_id = ak;
            const sk = try alloc.dupe(u8, creds.secret_access_key);
            resolved.owned_secret_access_key = sk;
            const st: ?[]const u8 = if (creds.session_token) |tok| blk: {
                if (tok.len == 0) break :blk null;
                const dup = try alloc.dupe(u8, tok);
                resolved.owned_session_token = dup;
                break :blk dup;
            } else null;
            resolved.creds = .{
                .access_key_id = ak,
                .secret_access_key = sk,
                .session_token = st,
            };
            return resolved;
        }

        return .{ .creds = .{
            .access_key_id = s.static_access_key_id orelse return error.StorageFailed,
            .secret_access_key = s.static_secret_access_key orelse return error.StorageFailed,
            .session_token = s.static_session_token,
        } };
    }

    fn store(
        s: *State,
        call_arena: Allocator,
        call_io: Io,
        context: *const Context,
        payloads: []const Payload,
    ) StorageError![]StorageClaim {
        if (payloads.len == 0) return call_arena.alloc(StorageClaim, 0);

        var blocking: CancelBlockingAllocator = .{ .io = s.io, .backing = call_arena };
        const arena = blocking.allocator();

        const PendingUpload = struct {
            bucket: []const u8,
            object_key: []const u8,
            hash_hex: [64]u8,
            data: []const u8,
        };

        const claims = try arena.alloc(StorageClaim, payloads.len);
        var unique_uploads: std.ArrayList(PendingUpload) = .empty;
        var seen: std.StringHashMapUnmanaged(void) = .empty;

        for (payloads, 0..) |p, i| {
            const bucket = if (s.bucket_name) |name|
                name
            else blk: {
                const sel = s.bucket_selector orelse return error.StorageFailed;
                break :blk sel.select(sel.ptr, arena, context, p) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    error.InvalidBucket => {
                        log.warn("s3driver \"{s}\": bucket selector rejected payload {d}", .{ s.driver_name, i });
                        return error.StorageFailed;
                    },
                };
            };

            if (!isValidBucketName(bucket, s.usePathStyle(bucket), s.host)) {
                log.warn("s3driver \"{s}\": bucket name for payload {d} is empty or invalid", .{ s.driver_name, i });
                return error.StorageFailed;
            }

            var encoded: Io.Writer.Allocating = .init(arena);
            p.encode(&encoded.writer, arena) catch return error.OutOfMemory;
            const data = encoded.written();
            if (data.len > s.max_payload_size) {
                log.warn(
                    "s3driver \"{s}\": payload {d} serialized size {d} bytes exceeds max_payload_size of {d} bytes",
                    .{ s.driver_name, i, data.len, s.max_payload_size },
                );
                return error.StorageFailed;
            }

            const hash_hex = key_mod.sha256Hex(data);
            const object_key = try key_mod.buildObjectKey(arena, context, &hash_hex);
            claims[i] = try key_mod.buildClaim(arena, bucket, object_key, &hash_hex);
            const claim_bucket = claims[i].get(key_mod.claim_bucket).?;

            const dedup_key = try arena.print("{s}\x00{s}", .{ claim_bucket, object_key });
            const gop = try seen.getOrPut(arena, dedup_key);
            if (!gop.found_existing) {
                try unique_uploads.append(arena, .{
                    .bucket = claim_bucket,
                    .object_key = object_key,
                    .hash_hex = hash_hex,
                    .data = data,
                });
            }
        }

        var resolved_creds = try s.resolveCredentials(arena, call_io);
        defer resolved_creds.deinit(s.allocator.allocator());
        try s.ensureTlsReady();

        for (unique_uploads.items) |item| {
            try s.uploadIfAbsent(arena, resolved_creds.creds, item.bucket, item.object_key, item.hash_hex, item.data);
        }

        return claims;
    }

    fn retrieve(
        s: *State,
        call_arena: Allocator,
        call_io: Io,
        claims: []const StorageClaim,
    ) StorageError![]Payload {
        if (claims.len == 0) return call_arena.alloc(Payload, 0);

        var blocking: CancelBlockingAllocator = .{ .io = s.io, .backing = call_arena };
        const arena = blocking.allocator();

        const parsed = try arena.alloc(key_mod.ParsedClaim, claims.len);
        for (claims, 0..) |claim, i| {
            parsed[i] = key_mod.parseClaim(claim) catch |err| {
                switch (err) {
                    error.MissingLocation => log.warn(
                        "s3driver \"{s}\": claim {d} is missing required 'bucket' or 'key' field",
                        .{ s.driver_name, i },
                    ),
                    error.MissingHash => log.warn(
                        "s3driver \"{s}\": claim {d} is missing required 'hash_algorithm' or 'hash_value' field",
                        .{ s.driver_name, i },
                    ),
                    error.UnsupportedHashAlgorithm => log.warn(
                        "s3driver \"{s}\": claim {d} has unsupported hash_algorithm \"{f}\" (expected \"sha256\")",
                        .{ s.driver_name, i, std.zig.fmtString(claim.get(key_mod.claim_hash_algorithm) orelse "") },
                    ),
                }
                return error.StorageFailed;
            };
            if (!isValidBucketName(parsed[i].bucket, s.usePathStyle(parsed[i].bucket), s.host)) {
                log.warn("s3driver \"{s}\": claim {d} contains an invalid bucket name", .{ s.driver_name, i });
                return error.StorageFailed;
            }
        }

        var resolved_creds = try s.resolveCredentials(arena, call_io);
        defer resolved_creds.deinit(s.allocator.allocator());
        try s.ensureTlsReady();

        const out = try arena.alloc(Payload, claims.len);
        for (parsed, 0..) |item, i| {
            const resp = try s.executeSigned(
                arena,
                .GET,
                resolved_creds.creds,
                item.bucket,
                item.key,
                sigv4.empty_payload_sha256_hex,
                null,
            );
            if (resp.body_error) |err| {
                log.warn(
                    "s3driver \"{s}\": GET failed for bucket \"{s}\" key \"{f}\": HTTP {d} body could not be decoded ({t})",
                    .{ s.driver_name, item.bucket, std.zig.fmtString(item.key), @backingInt(resp.status), err },
                );
                return error.StorageFailed;
            }
            if (resp.status != .ok) {
                log.warn(
                    "s3driver \"{s}\": GET failed for bucket \"{s}\" key \"{f}\": HTTP {d}",
                    .{ s.driver_name, item.bucket, std.zig.fmtString(item.key), @backingInt(resp.status) },
                );
                return error.StorageFailed;
            }

            const actual_hash = key_mod.sha256Hex(resp.body);
            if (!std.mem.eql(u8, &actual_hash, item.hash_value)) {
                log.warn(
                    "s3driver \"{s}\": integrity check failed for bucket \"{s}\" key \"{f}\": expected sha256:{f}, got sha256:{s}",
                    .{ s.driver_name, item.bucket, std.zig.fmtString(item.key), std.zig.fmtString(item.hash_value), actual_hash },
                );
                return error.StorageFailed;
            }

            validateProtobufWire(resp.body) catch {
                log.warn(
                    "s3driver \"{s}\": invalid protobuf wire framing for bucket \"{s}\" key \"{f}\"",
                    .{ s.driver_name, item.bucket, std.zig.fmtString(item.key) },
                );
                return error.StorageFailed;
            };

            var reader: Io.Reader = .fixed(resp.body);
            out[i] = Payload.decode(&reader, arena) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => {
                    log.warn(
                        "s3driver \"{s}\": failed to decode protobuf payload for bucket \"{s}\" key \"{f}\": {t}",
                        .{ s.driver_name, item.bucket, std.zig.fmtString(item.key), err },
                    );
                    return error.StorageFailed;
                },
            };
            if (reader.bufferedLen() != 0) {
                log.warn(
                    "s3driver \"{s}\": protobuf decode left {d} trailing bytes for bucket \"{s}\" key \"{f}\"",
                    .{ s.driver_name, reader.bufferedLen(), item.bucket, std.zig.fmtString(item.key) },
                );
                return error.StorageFailed;
            }
        }

        return out;
    }

    fn uploadIfAbsent(
        s: *State,
        arena: Allocator,
        creds: root.Credentials,
        bucket: []const u8,
        object_key: []const u8,
        hash_hex: [64]u8,
        data: []const u8,
    ) StorageError!void {
        const head_resp = try s.executeSigned(
            arena,
            .HEAD,
            creds,
            bucket,
            object_key,
            sigv4.empty_payload_sha256_hex,
            null,
        );
        switch (head_resp.status) {
            .ok => return,
            .not_found => {},
            else => {
                log.warn(
                    "s3driver \"{s}\": HEAD failed for bucket \"{s}\" key \"{f}\": HTTP {d}",
                    .{ s.driver_name, bucket, std.zig.fmtString(object_key), @backingInt(head_resp.status) },
                );
                return error.StorageFailed;
            },
        }

        const put_resp = try s.executeSigned(
            arena,
            .PUT,
            creds,
            bucket,
            object_key,
            hash_hex,
            data,
        );
        switch (put_resp.status) {
            .ok, .no_content, .precondition_failed => return,
            else => {
                log.warn(
                    "s3driver \"{s}\": PUT failed for bucket \"{s}\" key \"{f}\": HTTP {d}",
                    .{ s.driver_name, bucket, std.zig.fmtString(object_key), @backingInt(put_resp.status) },
                );
                return error.StorageFailed;
            },
        }
    }

    /// Dotted bucket names over HTTPS cannot use virtual-hosted style because S3's wildcard TLS
    /// certificate (`*.s3.<region>.amazonaws.com`) only matches a single DNS label.
    fn usePathStyle(s: *const State, bucket: []const u8) bool {
        return s.force_path_style or (s.tls and std.mem.findScalar(u8, bucket, '.') != null);
    }

    fn buildObjectTarget(
        s: *const State,
        arena: Allocator,
        bucket: []const u8,
        object_key: []const u8,
    ) StorageError!ObjectTarget {
        const path_style = s.usePathStyle(bucket);
        const encoded_key = try sigv4.uriEncode(arena, object_key, false);
        const request_host = if (path_style)
            s.host
        else
            try arena.print("{s}.{s}", .{ bucket, s.host });

        const request_path = if (path_style) blk: {
            const encoded_bucket = try sigv4.uriEncode(arena, bucket, true);
            break :blk try arena.print("{s}/{s}/{s}", .{ s.base_path, encoded_bucket, encoded_key });
        } else try arena.print("{s}/{s}", .{ s.base_path, encoded_key });

        const host_header = try sigv4.formatHostHeader(arena, s.scheme, request_host, s.port);

        return .{
            .uri = .{
                .scheme = s.scheme,
                .host = .{ .raw = request_host },
                .port = s.port,
                .path = .{ .percent_encoded = request_path },
            },
            .canonical_uri = request_path,
            .host_header = host_header,
        };
    }

    fn executeSigned(
        s: *State,
        arena: Allocator,
        method: http.Method,
        creds: root.Credentials,
        bucket: []const u8,
        object_key: []const u8,
        payload_sha256_hex: [64]u8,
        body: ?[]const u8,
    ) StorageError!ResponseData {
        const target = try s.buildObjectTarget(arena, bucket, object_key);
        const now_ts = Io.Clock.real.now(s.io);
        const unix_secs = std.math.cast(i64, @divFloor(now_ts.nanoseconds, std.time.ns_per_s)) orelse {
            log.warn("s3driver \"{s}\": system clock timestamp is out of range for SigV4", .{s.driver_name});
            return error.StorageFailed;
        };
        const amz_date = sigv4.formatAmzDate(unix_secs) catch {
            log.warn("s3driver \"{s}\": system clock timestamp {d} is outside 1970..=9999 for SigV4", .{ s.driver_name, unix_secs });
            return error.StorageFailed;
        };

        const signed = try sigv4.signRequest(arena, .{
            .method = @tagName(method),
            .canonical_uri = target.canonical_uri,
            .host = target.host_header,
            .region = s.region,
            .service = "s3",
            .amz_date = amz_date,
            .payload_sha256_hex = payload_sha256_hex,
            .access_key_id = creds.access_key_id,
            .secret_access_key = creds.secret_access_key,
            .session_token = creds.session_token,
        });

        const has_token = if (creds.session_token) |tok| tok.len > 0 else false;
        const extra_count: usize = if (has_token) 3 else 2;
        const extra_headers = try arena.alloc(http.Header, extra_count);
        extra_headers[0] = .{ .name = "x-amz-date", .value = try arena.dupe(u8, &signed.x_amz_date) };
        extra_headers[1] = .{ .name = "x-amz-content-sha256", .value = try arena.dupe(u8, &signed.x_amz_content_sha256) };
        if (has_token) {
            extra_headers[2] = .{ .name = "x-amz-security-token", .value = creds.session_token.? };
        }

        const spec: RequestSpec = .{
            .method = method,
            .uri = target.uri,
            .host_header = target.host_header,
            .authorization = signed.authorization,
            .content_type = if (method == .PUT) .{ .override = "application/octet-stream" } else .default,
            .extra_headers = extra_headers,
            .body = body,
        };

        var job: Job = .{
            .state = s,
            .arena = arena,
            .spec = spec,
        };

        if (s.timeout) |timeout| {
            try s.runWithTimeout(&job, method, bucket, object_key, timeout);
        } else {
            job.run();
        }

        const exchange = try job.result;
        switch (exchange) {
            .transport => |err| {
                log.warn(
                    "s3driver \"{s}\": {s} failed for bucket \"{s}\" key \"{f}\": {t} (after retry)",
                    .{ s.driver_name, @tagName(method), bucket, std.zig.fmtString(object_key), err },
                );
                return error.StorageFailed;
            },
            .response => |resp| return resp,
        }
    }

    fn ensureTlsReady(s: *State) StorageError!void {
        if (!s.tls) return;
        s.loadCertificateBundle() catch |err| switch (err) {
            error.OutOfMemory, error.Canceled => |e| return e,
            else => {
                log.warn("s3driver \"{s}\": failed to load system CA bundle for HTTPS: {t}", .{ s.driver_name, err });
                return error.StorageFailed;
            },
        };
    }

    fn loadCertificateBundle(s: *State) std.crypto.Certificate.Bundle.RescanError!void {
        if (!s.tls) return;
        const io = s.io;
        const prev = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(prev);
        const ca_lock = &s.client.ca_bundle_lock;
        ca_lock.lockUncancelable(io);
        defer ca_lock.unlock(io);
        if (s.client.now != null) return;
        const now = Io.Clock.real.now(io);
        try s.client.ca_bundle.rescan(s.client.allocator, io, now);
        s.client.now = now;
    }

    fn refreshCertificateClock(s: *State) void {
        if (!s.tls) return;
        const ca_lock = &s.client.ca_bundle_lock;
        const now = Io.Clock.real.now(s.io);
        {
            ca_lock.lockSharedUncancelable(s.io);
            defer ca_lock.unlockShared(s.io);
            const as_of = s.client.now orelse return;
            if (@abs(as_of.durationTo(now).nanoseconds) < std.time.ns_per_min) return;
        }
        if (!s.handshake_lock.tryLock(s.io)) return;
        defer s.handshake_lock.unlock(s.io);
        ca_lock.lockUncancelable(s.io);
        defer ca_lock.unlock(s.io);
        if (s.client.now != null) s.client.now = now;
    }

    fn closeIdleConnections(s: *State) void {
        const pool = &s.client.connection_pool;
        pool.mutex.lockUncancelable(s.io);
        defer pool.mutex.unlock(s.io);
        while (pool.free.popFirst()) |node| {
            const connection: *http.Client.Connection = @alignCast(@fieldParentPtr("pool_node", node));
            pool.free_len -= 1;
            connection.destroy(s.io);
        }
    }

    fn runWithTimeout(
        s: *State,
        job: *Job,
        method: http.Method,
        bucket: []const u8,
        object_key: []const u8,
        timeout: Io.Duration,
    ) StorageError!void {
        const io = s.io;
        const prev = io.swapCancelProtection(.blocked);
        const started = io.concurrent(Job.run, .{job});
        _ = io.swapCancelProtection(prev);

        var future = started catch |err| switch (err) {
            error.ConcurrencyUnavailable => {
                log.warn(
                    "s3driver \"{s}\": {s} for bucket \"{s}\" key \"{f}\" failed: Options.timeout requires an Io supporting concurrent tasks ({t})",
                    .{ s.driver_name, @tagName(method), bucket, std.zig.fmtString(object_key), err },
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
                    if (job.result catch null) |exchange| {
                        if (exchange == .response) return;
                    }
                    log.warn(
                        "s3driver \"{s}\": {s} for bucket \"{s}\" key \"{f}\" timed out after {f}",
                        .{ s.driver_name, @tagName(method), bucket, std.zig.fmtString(object_key), timeout },
                    );
                    return error.StorageFailed;
                },
            }
        };
        future.await(io);
    }

    fn attempt(
        s: *State,
        arena: Allocator,
        spec: RequestSpec,
        gave_up: *const std.atomic.Value(bool),
    ) error{ OutOfMemory, Canceled }!Exchange {
        if (gave_up.load(.acquire)) return error.Canceled;
        s.refreshCertificateClock();
        if (s.tls) s.handshake_lock.lockSharedUncancelable(s.io);
        const requested = s.client.request(spec.method, spec.uri, .{
            .redirect_behavior = .unhandled,
            .headers = .{
                .host = .{ .override = spec.host_header },
                .authorization = .{ .override = spec.authorization },
                .content_type = spec.content_type,
            },
            .extra_headers = spec.extra_headers,
        });
        if (s.tls) s.handshake_lock.unlockShared(s.io);

        var request = requested catch |err| {
            if (gave_up.load(.acquire)) return error.Canceled;
            return transportFailure(err, null);
        };
        defer request.deinit();

        if (gave_up.load(.acquire)) {
            if (request.connection) |c| c.closing = true;
            return error.Canceled;
        }

        var response_body: Io.Writer.Allocating = .init(arena);
        const answer = send(&request, arena, spec.method, spec.body, &response_body.writer) catch |err| {
            if (request.connection) |c| c.closing = true;
            return transportFailure(err, request.connection);
        };
        if (answer.body_error != null) {
            if (request.connection) |c| c.closing = true;
        }
        return .{ .response = .{
            .status = answer.status,
            .body = response_body.written(),
            .body_error = answer.body_error,
        } };
    }
};

const ResolvedCredentials = struct {
    creds: root.Credentials,
    owned_access_key_id: ?[]u8 = null,
    owned_secret_access_key: ?[]u8 = null,
    owned_session_token: ?[]u8 = null,

    fn deinit(r: *ResolvedCredentials, allocator: Allocator) void {
        if (r.owned_access_key_id) |buf| {
            std.crypto.secureZero(u8, buf);
            allocator.free(buf);
            r.owned_access_key_id = null;
        }
        if (r.owned_secret_access_key) |buf| {
            std.crypto.secureZero(u8, buf);
            allocator.free(buf);
            r.owned_secret_access_key = null;
        }
        if (r.owned_session_token) |buf| {
            std.crypto.secureZero(u8, buf);
            allocator.free(buf);
            r.owned_session_token = null;
        }
    }
};

const ObjectTarget = struct {
    uri: std.Uri,
    canonical_uri: []const u8,
    host_header: []const u8,
};

const RequestSpec = struct {
    method: http.Method,
    uri: std.Uri,
    host_header: []const u8,
    authorization: []const u8,
    content_type: http.Client.Request.Headers.Value,
    extra_headers: []const http.Header,
    body: ?[]const u8,
};

const ResponseData = struct {
    status: http.Status,
    body: []const u8,
    body_error: ?anyerror = null,
};

const Exchange = union(enum) {
    response: ResponseData,
    transport: anyerror,
};

const Job = struct {
    state: *State,
    arena: Allocator,
    spec: RequestSpec,
    result: error{ OutOfMemory, Canceled }!Exchange = error.Canceled,
    done: Io.Event = .unset,
    gave_up: std.atomic.Value(bool) = .init(false),

    fn run(job: *Job) void {
        defer job.done.set(job.state.io);
        job.result = job.exchange();
    }

    fn exchange(job: *Job) error{ OutOfMemory, Canceled }!Exchange {
        const first = try job.state.attempt(job.arena, job.spec, &job.gave_up);
        if (first == .response or job.gave_up.load(.acquire)) return first;
        job.state.closeIdleConnections();
        return job.state.attempt(job.arena, job.spec, &job.gave_up);
    }
};

const Answer = struct {
    status: http.Status,
    body_error: ?anyerror = null,
};

fn send(
    request: *http.Client.Request,
    arena: Allocator,
    method: http.Method,
    body: ?[]const u8,
    out: *Io.Writer,
) anyerror!Answer {
    if (body) |bytes| {
        request.transfer_encoding = .{ .content_length = bytes.len };
        var body_writer = try request.sendBodyUnflushed(&.{});
        try body_writer.writer.writeAll(bytes);
        try body_writer.end();
        try request.connection.?.flush();
    } else {
        try request.sendBodiless();
    }

    if (try unknownEncodingStatus(&request.reader)) |status| {
        return .{ .status = status, .body_error = error.HttpContentEncodingUnsupported };
    }
    request.accept_encoding = @splat(true);
    var response = try request.receiveHead(&.{});
    const status = response.head.status;

    if (method == .HEAD) {
        return .{ .status = status };
    }

    if (method == .PUT) {
        const empty_body = status == .no_content or
            (response.head.transfer_encoding == .none and response.head.content_length != null and response.head.content_length.? == 0);
        if (!empty_body) {
            if (request.connection) |c| c.closing = true;
        }
        return .{ .status = status };
    }

    // GET: only read the body on 200 OK.
    if (status != .ok) {
        if (request.connection) |c| c.closing = true;
        return .{ .status = status };
    }

    const encoding = response.head.content_encoding;
    const decompress_buffer: []u8 = switch (encoding) {
        .identity => &.{},
        .zstd => try arena.alloc(u8, std.compress.zstd.default_window_len + std.compress.zstd.block_size_max),
        .deflate, .gzip => try arena.alloc(u8, std.compress.flate.max_window_len),
        .compress => return .{ .status = status, .body_error = error.UnsupportedCompressionMethod },
    };
    var transfer_buffer: [64]u8 = undefined;
    var decompress: http.Decompress = .{ .none = request.reader.in };
    const reader = response.readerDecompressing(&transfer_buffer, &decompress, decompress_buffer);
    _ = reader.streamRemaining(out) catch |err| switch (err) {
        error.ReadFailed => {
            const decompress_err: ?anyerror = switch (encoding) {
                .identity, .compress => null,
                .deflate, .gzip => decompress.flate.err,
                .zstd => decompress.zstd.err,
            };
            if (decompress_err) |e| if (e != error.ReadFailed) {
                if (e == error.EndOfStream and bodyCutShort(&request.reader)) return error.ResponseBodyTruncated;
                return .{ .status = status, .body_error = e };
            };
            return response.bodyErr() orelse error.ReadFailed;
        },
        error.WriteFailed => return error.OutOfMemory,
    };
    if (encoding == .identity and bodyCutShort(&request.reader)) return error.ResponseBodyTruncated;
    return .{ .status = status };
}

fn bodyCutShort(reader: *const http.Reader) bool {
    return switch (reader.state) {
        .body_remaining_content_length, .body_remaining_chunk_len => true,
        else => false,
    };
}

fn unknownEncodingStatus(reader: *http.Reader) anyerror!?http.Status {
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
            const code = std.fmt.parseInt(u10, in.buffered()[9..12], 10) catch return null;
            return @fromBackingInt(code);
        },
        else => {},
    };
    return null;
}

fn transportFailure(err: anyerror, connection: ?*http.Client.Connection) error{ OutOfMemory, Canceled }!Exchange {
    switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Canceled => return error.Canceled,
        else => {},
    }
    const cause: ?anyerror = if (connection) |c| switch (err) {
        error.ReadFailed => c.stream_reader.err,
        error.WriteFailed => c.stream_writer.err,
        else => null,
    } else null;
    if (cause) |e| {
        if (e == error.Canceled) return error.Canceled;
        return .{ .transport = e };
    }
    return .{ .transport = err };
}

fn isUriPathChar(c: u8) bool {
    return switch (c) {
        // RFC 3986 section 3.3: unreserved / sub-delims / ":" / "@" / "/"
        'A'...'Z',
        'a'...'z',
        '0'...'9',
        '-',
        '.',
        '_',
        '~',
        '!',
        '$',
        '&',
        '\'',
        '(',
        ')',
        '*',
        '+',
        ',',
        ';',
        '=',
        ':',
        '@',
        '/',
        => true,
        else => false,
    };
}

fn areValidCredentials(creds: root.Credentials) bool {
    if (creds.access_key_id.len == 0 or creds.secret_access_key.len == 0) return false;
    if (std.mem.findAny(u8, creds.access_key_id, "\r\n") != null) return false;
    if (std.mem.findAny(u8, creds.secret_access_key, "\r\n") != null) return false;
    if (creds.session_token) |tok| {
        if (std.mem.findAny(u8, tok, "\r\n") != null) return false;
    }
    return true;
}

fn isValidBucketName(name: []const u8, path_style: bool, base_host: []const u8) bool {
    if (name.len == 0) return false;
    for (name) |c| {
        if (c < 0x21 or c > 0x7e or c == '/' or c == '?' or c == '#' or c == '@' or c == ':') {
            return false;
        }
    }
    if (!path_style) {
        if (name.len + 1 + base_host.len > Io.net.HostName.max_len) return false;
        var combined: [Io.net.HostName.max_len]u8 = undefined;
        @memcpy(combined[0..name.len], name);
        combined[name.len] = '.';
        @memcpy(combined[name.len + 1 .. name.len + 1 + base_host.len], base_host);
        const candidate = combined[0 .. name.len + 1 + base_host.len];
        var check_buf: [Io.net.HostName.max_len]u8 = undefined;
        const uri: std.Uri = .{ .scheme = "https", .host = .{ .raw = candidate } };
        _ = Io.net.HostName.fromUri(uri, &check_buf) catch return false;
    }
    return true;
}

const max_protobuf_recursion_depth: u32 = 100;

const ProtobufMessageKind = enum {
    payload,
    metadata_entry,
    external_payload_details,
    unknown_group,
};

/// Validates protobuf wire framing for `Payload` (including nested `MetadataEntry` and
/// `ExternalPayloadDetails` submessages) strictly before calling `Payload.decode`.
/// `zig-protobuf` treats `EndOfStream` from top-level `Tag.decode` as clean EOF (accepting
/// truncated tag varints) and shifts off overflowing bits in 10-byte varints (10th byte > 0x01)
/// instead of rejecting them as `protoc` and `prost` do.
fn validateProtobufWire(bytes: []const u8) error{InvalidProtobuf}!void {
    var pos: usize = 0;
    try validateProtobufMessage(bytes, &pos, .payload, null, 0);
}

fn validateProtobufMessage(
    bytes: []const u8,
    pos: *usize,
    kind: ProtobufMessageKind,
    expected_group: ?u29,
    depth: u32,
) error{InvalidProtobuf}!void {
    if (depth > max_protobuf_recursion_depth) return error.InvalidProtobuf;

    while (pos.* < bytes.len) {
        const raw_tag = try readProtobufTag(bytes, pos);
        const wire_type: u3 = @truncate(raw_tag);
        const field_number: u29 = @intCast(raw_tag >> 3);
        if (field_number == 0) return error.InvalidProtobuf;

        if (wire_type == 4) {
            if (expected_group) |eg| {
                if (eg == field_number) return;
            }
            return error.InvalidProtobuf;
        }

        const expected_wire: ?u3 = switch (kind) {
            .payload => switch (field_number) {
                1, 2, 3 => 2,
                else => null,
            },
            .metadata_entry => switch (field_number) {
                1, 2 => 2,
                else => null,
            },
            .external_payload_details => switch (field_number) {
                1 => 0,
                else => null,
            },
            .unknown_group => null,
        };
        if (expected_wire) |ew| {
            if (wire_type != ew) return error.InvalidProtobuf;
        }

        switch (wire_type) {
            0 => _ = try readProtobufVarint(bytes, pos),
            1 => {
                if (bytes.len - pos.* < 8) return error.InvalidProtobuf;
                pos.* += 8;
            },
            2 => {
                const len_u64 = try readProtobufVarint(bytes, pos);
                if (len_u64 > std.math.maxInt(i32)) return error.InvalidProtobuf;
                const len: usize = @intCast(len_u64);
                if (bytes.len - pos.* < len) return error.InvalidProtobuf;
                const slice = bytes[pos.* .. pos.* + len];
                pos.* += len;

                switch (kind) {
                    .payload => switch (field_number) {
                        1 => {
                            var sub_pos: usize = 0;
                            try validateProtobufMessage(slice, &sub_pos, .metadata_entry, null, depth + 1);
                        },
                        3 => {
                            var sub_pos: usize = 0;
                            try validateProtobufMessage(slice, &sub_pos, .external_payload_details, null, depth + 1);
                        },
                        else => {},
                    },
                    .metadata_entry => {
                        if (field_number == 1 and !std.unicode.utf8ValidateSlice(slice)) {
                            return error.InvalidProtobuf;
                        }
                    },
                    .external_payload_details, .unknown_group => {},
                }
            },
            3 => try validateProtobufMessage(bytes, pos, .unknown_group, field_number, depth + 1),
            5 => {
                if (bytes.len - pos.* < 4) return error.InvalidProtobuf;
                pos.* += 4;
            },
            else => return error.InvalidProtobuf,
        }
    }

    if (expected_group != null) return error.InvalidProtobuf;
}

fn readProtobufTag(bytes: []const u8, pos: *usize) error{InvalidProtobuf}!u32 {
    var result: u32 = 0;
    for (0..5) |i| {
        if (pos.* >= bytes.len) return error.InvalidProtobuf;
        const b = bytes[pos.*];
        pos.* += 1;
        if (i == 4 and b > 0x0f) return error.InvalidProtobuf;
        result |= @as(u32, b & 0x7f) << @intCast(7 * i);
        if (b & 0x80 == 0) return result;
    }
    return error.InvalidProtobuf;
}

fn readProtobufVarint(bytes: []const u8, pos: *usize) error{InvalidProtobuf}!u64 {
    var result: u64 = 0;
    for (0..10) |i| {
        if (pos.* >= bytes.len) return error.InvalidProtobuf;
        const b = bytes[pos.*];
        pos.* += 1;
        if (i == 9 and b > 0x01) return error.InvalidProtobuf;
        result |= @as(u64, b & 0x7f) << @intCast(7 * i);
        if (b & 0x80 == 0) return result;
    }
    return error.InvalidProtobuf;
}

test "buildObjectTarget uses path-style for dotted buckets over HTTPS and virtual-hosted otherwise" {
    const testing = std.testing;
    const creds: root.CredentialsProvider = .{ .static = .{
        .access_key_id = "TESTACCESSKEY0000001",
        .secret_access_key = "test-secret-access-key-00000000000000001",
    } };
    const object_key = "v0/ns/my%20ns/d/sha256/abcdef";

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Dotted bucket over HTTPS with force_path_style = false falls back to path-style.
    {
        var drv = try Driver.init(testing.allocator, testing.io, .{
            .bucket = .{ .name = "my.dotted.bucket" },
            .region = "us-west-2",
            .force_path_style = false,
            .credentials = creds,
        });
        defer drv.deinit();

        const target = try drv.state.buildObjectTarget(a, "my.dotted.bucket", object_key);
        try testing.expectEqualStrings("s3.us-west-2.amazonaws.com", target.uri.host.?.raw);
        try testing.expectEqualStrings("s3.us-west-2.amazonaws.com", target.host_header);
        try testing.expectEqualStrings("/my.dotted.bucket/v0/ns/my%2520ns/d/sha256/abcdef", target.uri.path.percent_encoded);
        try testing.expectEqualStrings("/my.dotted.bucket/v0/ns/my%2520ns/d/sha256/abcdef", target.canonical_uri);

        // Non-dotted bucket on the same HTTPS driver keeps virtual-hosted style.
        const vh_target = try drv.state.buildObjectTarget(a, "plain-bucket", object_key);
        try testing.expectEqualStrings("plain-bucket.s3.us-west-2.amazonaws.com", vh_target.uri.host.?.raw);
        try testing.expectEqualStrings("plain-bucket.s3.us-west-2.amazonaws.com", vh_target.host_header);
        try testing.expectEqualStrings("/v0/ns/my%2520ns/d/sha256/abcdef", vh_target.uri.path.percent_encoded);
        try testing.expectEqualStrings("/v0/ns/my%2520ns/d/sha256/abcdef", vh_target.canonical_uri);
    }

    // 2. Dotted bucket over plain HTTP with force_path_style = false keeps virtual-hosted style.
    {
        var drv = try Driver.init(testing.allocator, testing.io, .{
            .bucket = .{ .name = "my.dotted.bucket" },
            .region = "us-west-2",
            .endpoint = "http://s3.local:9000",
            .force_path_style = false,
            .credentials = creds,
        });
        defer drv.deinit();

        const target = try drv.state.buildObjectTarget(a, "my.dotted.bucket", object_key);
        try testing.expectEqualStrings("my.dotted.bucket.s3.local", target.uri.host.?.raw);
        try testing.expectEqualStrings("my.dotted.bucket.s3.local:9000", target.host_header);
        try testing.expectEqualStrings("/v0/ns/my%2520ns/d/sha256/abcdef", target.uri.path.percent_encoded);
        try testing.expectEqualStrings("/v0/ns/my%2520ns/d/sha256/abcdef", target.canonical_uri);
    }
}
