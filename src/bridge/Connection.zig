//! A connection to a Temporal server through sdk-core, and raw gRPC calls over it.
//!
//! Requests and responses are serialized protobuf bytes; typed calls are built on top of
//! `call`. A connection is safe to use from many threads and must not outlive its runtime.
//!
//! The `failure: ?*?[]u8` slot that `connect` and `Connecting.start` take belongs to the
//! caller, who sets it to null before the first call and frees it when done. It must be null
//! or hold memory from the same `gpa` passed to the call. Each frees what the slot holds and
//! sets it to null before doing anything else, so after the call the slot holds this call's
//! message or null: never an earlier call's text, also when the call succeeded, returned
//! `error.OutOfMemory` or `error.InvalidOptions` before reaching the core, or could not copy
//! the core's message. This is the same contract as `Worker.zig`'s. `call`'s
//! `?*?RpcFailure` slot is different; see `call`.

const Connection = @This();

const std = @import("std");
const c = @import("core_c");
const bytes = @import("bytes.zig");
const Runtime = @import("Runtime.zig");
const Completion = @import("completion.zig").Completion;
const handToCore = @import("tsan.zig").handToCore;
const takeFromCore = @import("tsan.zig").takeFromCore;
const Allocator = std.mem.Allocator;
const Io = std.Io;

ptr: *c.TemporalCoreConnection,
runtime: Runtime,
/// The connection's retry policy, for calls whose retries are driven here
/// (`CallOptions.no_retry_on`). Written once when the connection is made.
retry: Options.Retry = .{},

/// The client name and version sent to the server (as the `client-name` and
/// `client-version` headers) unless the options name others.
pub const default_client_name = "temporal-zig";
pub const default_client_version = @import("../temporal.zig").version;

pub const Options = struct {
    /// Server URL including the scheme, such as "http://localhost:7233" or
    /// "https://my-namespace.a1b2c.tmprl.cloud:7233".
    target_url: []const u8,
    /// Identity reported to the server for this client and its workers.
    identity: []const u8,
    client_name: []const u8 = default_client_name,
    client_version: []const u8 = default_client_version,
    /// gRPC headers sent with every call.
    metadata: []const bytes.MetadataEntry = &.{},
    /// Binary gRPC headers (keys end in "-bin") sent with every call.
    binary_metadata: []const bytes.MetadataEntry = &.{},
    /// Sent as a bearer token. Empty sends none.
    api_key: []const u8 = "",
    tls: ?Tls = null,
    retry: ?Retry = null,
    /// Null turns keep-alive pings off.
    keep_alive: ?KeepAlive = .{},
    http_connect_proxy: ?HttpConnectProxy = null,
    /// Re-resolve DNS this often (milliseconds) and spread calls over all addresses. Null
    /// connects to one address.
    dns_load_balancing_interval_ms: ?u64 = null,
    compression: enum { gzip, none } = .gzip,
    /// The core logs a warning when a payload-carrying field of a request on this connection
    /// is larger than this many bytes; the request is still sent. 0 turns the warning off.
    /// The default is sdk-core's `DEFAULT_PAYLOADS_WARN_SIZE` (crates/client/src/options_structs.rs),
    /// which the C header does not export: recheck it when the core is bumped.
    payloads_warn_size: u64 = 512 * 1024,
    /// The same for a request's memo. The default is sdk-core's `DEFAULT_MEMO_WARN_SIZE`, in
    /// the same file.
    memo_warn_size: u64 = 2 * 1024,
    /// Serves every gRPC call of the connection, including the GetSystemInfo that `connect`
    /// makes, in Zig instead of over the network. `target_url` must still be a valid URL;
    /// TLS, keep-alive, proxy, DNS load balancing and compression are ignored. Per-call
    /// timeouts are not enforced either: `CallOptions.timeout_ms` reaches the handler only as
    /// the request's `grpc-timeout` header, and the call waits until the handler responds,
    /// however long that takes. The pointee must outlive the connection.
    grpc_override: ?*const GrpcOverride = null,

    /// Checks that every string of `options` the core reads as text is valid UTF-8
    /// (`bytes.checkUtf8`). On the first that is not, returns `error.InvalidOptions`, and
    /// `failure` (if given) receives "connection option <path> is not valid UTF-8", allocated
    /// with `gpa`, or stays null when that allocation fails. Binary metadata values and TLS
    /// PEM data may hold any bytes. `failure` must be null when this is called. Allocates
    /// nothing on success.
    pub fn checkUtf8(options: Options, gpa: Allocator, failure: ?*?[]u8) error{InvalidOptions}!void {
        return bytes.checkUtf8(gpa, "connection option", options, &.{ "binary_metadata[].value", "tls.server_root_ca_cert", "tls.client_cert", "tls.client_private_key" }, failure);
    }

    pub const Tls = struct {
        /// PEM. Empty uses the system roots.
        server_root_ca_cert: []const u8 = "",
        /// Overrides the server name checked against the certificate.
        domain: []const u8 = "",
        /// PEM client certificate and key for mutual TLS. Empty for none.
        client_cert: []const u8 = "",
        client_private_key: []const u8 = "",
    };

    /// Retries of failed calls inside the core: calls made with `CallOptions.retry`, and
    /// workers' calls other than polls (which have their own policy). Null, and the field
    /// defaults, are the core's default policy.
    pub const Retry = struct {
        initial_interval_ms: u64 = 100,
        randomization_factor: f64 = 0.2,
        multiplier: f64 = 1.7,
        max_interval_ms: u64 = 5_000,
        /// 0 means no limit.
        max_elapsed_time_ms: u64 = 10_000,
        /// 0 means no limit.
        max_retries: usize = 10,
    };

    /// The core's defaults.
    pub const KeepAlive = struct {
        interval_ms: u64 = 30_000,
        timeout_ms: u64 = 15_000,
    };

    pub const HttpConnectProxy = struct {
        /// host:port of the proxy.
        target_host: []const u8,
        username: []const u8 = "",
        password: []const u8 = "",
    };
};

/// A handler for all of a connection's gRPC calls (see `Options.grpc_override`).
///
/// `handle` runs on one of the core's blocking threads, once per call and possibly
/// concurrently, so it and `ctx` must be thread-safe. It must call `GrpcRequest.respond`
/// exactly once for each request, during the call or later from any thread: until then the
/// caller waits and the request's memory stays allocated. It should return quickly and do
/// slow work elsewhere.
pub const GrpcOverride = struct {
    ctx: ?*anyopaque = null,
    handle: *const fn (ctx: ?*anyopaque, request: GrpcRequest) void,

    fn onRequest(req: ?*c.TemporalCoreClientGrpcOverrideRequest, user_data: ?*anyopaque) callconv(.c) void {
        takeFromCore(user_data.?);
        const o: *const GrpcOverride = @ptrCast(@alignCast(user_data.?));
        o.handle(o.ctx, .{ .ptr = req.? });
    }
};

/// One gRPC call handed to a `GrpcOverride`. Everything read from it is borrowed from the
/// core and valid only until `respond`.
pub const GrpcRequest = struct {
    ptr: *c.TemporalCoreClientGrpcOverrideRequest,

    /// Fully qualified service name, such as "temporal.api.workflowservice.v1.WorkflowService".
    pub fn service(r: GrpcRequest) []const u8 {
        return bytes.slice(c.temporal_core_client_grpc_override_request_service(r.ptr));
    }

    /// Method name, such as "GetSystemInfo".
    pub fn rpc(r: GrpcRequest) []const u8 {
        return bytes.slice(c.temporal_core_client_grpc_override_request_rpc(r.ptr));
    }

    /// Serialized request message.
    pub fn proto(r: GrpcRequest) []const u8 {
        return bytes.slice(c.temporal_core_client_grpc_override_request_proto(r.ptr));
    }

    /// The call's ASCII headers (the core leaves out values that aren't visible ASCII).
    pub fn headers(r: GrpcRequest) HeaderIterator {
        const md = c.temporal_core_client_grpc_override_request_headers(r.ptr);
        return .{ .refs = if (md.size == 0) &.{} else md.data[0..md.size] };
    }

    /// The value of the first header named `key` (lower-case, as gRPC sends names), or null.
    pub fn header(r: GrpcRequest, key: []const u8) ?[]const u8 {
        var it = r.headers();
        while (it.next()) |e| if (std.mem.eql(u8, e.key, key)) return e.value;
        return null;
    }

    pub const HeaderIterator = struct {
        refs: []const bytes.Ref,
        i: usize = 0,

        pub fn next(it: *HeaderIterator) ?bytes.MetadataEntry {
            while (it.i < it.refs.len) {
                const entry = bytes.slice(it.refs[it.i]);
                it.i += 1;
                const nl = std.mem.indexOfScalar(u8, entry, '\n') orelse continue;
                return .{ .key = entry[0..nl], .value = entry[nl + 1 ..] };
            }
            return null;
        }
    };

    /// Completes the call and frees the request; `r` and everything read from it is invalid
    /// afterwards. The core copies `response` before this returns. `gpa` is used only while
    /// encoding the response headers. The call fails with INTERNAL and a fixed message
    /// instead when encoding them fails (out of memory, or a newline in a key), when a
    /// response header key is not valid UTF-8, or when `status_code` is not 0 and `message`
    /// is not valid UTF-8: the core reads both as Rust strings without checking them (see
    /// `bytes.checkUtf8`). Header values, `proto` and `details` may hold any bytes.
    pub fn respond(r: GrpcRequest, gpa: Allocator, response: GrpcResponse) void {
        if (response.status_code != 0 and !std.unicode.utf8ValidateSlice(response.message))
            return r.respondInternal("gRPC override response: the failure message is not valid UTF-8");
        for (response.headers) |h| if (!std.unicode.utf8ValidateSlice(h.key))
            return r.respondInternal("gRPC override response: a response header key is not valid UTF-8");
        var arena_state: std.heap.ArenaAllocator = .init(gpa);
        defer arena_state.deinit();
        const md = bytes.metadata(arena_state.allocator(), response.headers) catch |err| return r.respondInternal(switch (err) {
            error.OutOfMemory => "gRPC override response: out of memory encoding the response headers",
            error.NewlineInKey, error.NewlineInValue => "gRPC override response: a response header key contains a newline",
        });
        c.temporal_core_client_grpc_override_request_respond(r.ptr, .{
            .status_code = @bitCast(response.status_code),
            .headers = md,
            .success_proto = bytes.ref(response.proto),
            .fail_message = bytes.ref(response.message),
            .fail_details = bytes.ref(response.details),
        });
    }

    /// Fails the call with INTERNAL and `message`, which must be valid UTF-8.
    fn respondInternal(r: GrpcRequest, message: []const u8) void {
        c.temporal_core_client_grpc_override_request_respond(r.ptr, .{
            .status_code = grpc_internal,
            .headers = bytes.refArray(&.{}),
            .success_proto = bytes.ref(""),
            .fail_message = bytes.ref(message),
            .fail_details = bytes.ref(""),
        });
    }

    const grpc_internal = 13;
};

/// The answer to a `GrpcRequest`. Borrowed by `GrpcRequest.respond` until it returns.
pub const GrpcResponse = struct {
    /// gRPC status code; 0 is success.
    status_code: u32 = 0,
    /// Response headers (user metadata, not gRPC's own like content-type).
    headers: []const bytes.MetadataEntry = &.{},
    /// Serialized response message. Ignored unless `status_code` is 0.
    proto: []const u8 = "",
    /// Failure message. Ignored when `status_code` is 0.
    message: []const u8 = "",
    /// Serialized google.rpc.Status, or empty. Ignored when `status_code` is 0.
    details: []const u8 = "",
};

pub const ConnectError = error{ OutOfMemory, InvalidOptions, ConnectFailed };

/// Connects and checks the server (GetSystemInfo). Waits without cancellation, because the
/// core reads `options` until it calls back. On `error.ConnectFailed`, `failure` (if given)
/// receives the core's message, allocated with `gpa`. Returns `error.InvalidOptions` before
/// reaching the core when a string in `options` is not valid UTF-8, with a message naming the
/// field in `failure`, such as "connection option identity is not valid UTF-8", or when a
/// metadata key contains a newline, with `failure` null. `failure` is cleared on entry (see
/// the module doc comment).
pub fn connect(gpa: Allocator, io: Io, runtime: Runtime, options: Options, failure: ?*?[]u8) ConnectError!Connection {
    bytes.clearFailure(gpa, failure);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    var core: CoreOptions = undefined;
    try core.init(gpa, arena_state.allocator(), options, failure);

    const done = try Completion(ConnectResult).create(gpa, io, ConnectResult.free);
    // `onConnect` carries the runtime over into its result, for `ConnectResult.free`.
    done.result = .{ .conn = null, .fail = null, .runtime = runtime };
    handToCore(done);
    c.temporal_core_client_connect(runtime.ptr, &core.connection, done, onConnect);
    const result = done.waitUncancelable();
    const conn = result.conn orelse {
        defer if (result.fail) |f| f.deinit();
        if (failure) |f| f.* = if (result.fail) |msg| msg.dupe(gpa) catch null else null;
        return error.ConnectFailed;
    };
    if (result.fail) |f| f.deinit();
    return .{ .ptr = conn, .runtime = runtime, .retry = options.retry orelse .{} };
}

/// A connection the core is making, which any number of threads may wait for, each until
/// its own deadline, while the core's attempt runs on without a deadline of its own. The core
/// copies the options before `start` returns, so nothing the caller passed is read after it.
///
/// Ownership. The caller's references (`start` returns one; `ref` adds more) are counted;
/// the core's callback holds none. The callback only stores its result, wakes the waiters,
/// and marks the attempt finished as its last write. The last `unref` frees the attempt, and
/// any connection nobody took, on the calling thread once the callback has finished (waiting
/// out a callback that is running, which takes microseconds). If the callback hasn't
/// started, the last `unref` instead hands the attempt to it and returns `.orphaned`: the
/// callback frees it, and the caller must then never free the runtime, because the core's
/// task uses it until it calls back, and the callback could free a connection holding
/// the last reference to the core on the core's own thread. The waiters' `io` must stay
/// valid until the last `unref`.
pub const Connecting = struct {
    /// The flags below and a wake counter in the bits above them; waited on with the futex.
    word: std.atomic.Value(u32) = .init(0),
    refs: std.atomic.Value(u32) = .init(1),
    /// Set by the callback before `done`.
    conn: ?*c.TemporalCoreConnection = null,
    fail: ?bytes.Owned = null,
    /// Whether `take` handed `conn` out.
    taken: bool = false,
    io: Io,
    runtime: Runtime,
    retry: Options.Retry,

    /// The callback stored its result.
    const done: u32 = 1;
    /// `supersede` was called.
    const superseded: u32 = 2;
    /// The callback started.
    const calling: u32 = 4;
    /// The callback made its last write to the attempt.
    const finished: u32 = 8;
    /// The last reference was released before the callback started: the callback frees it.
    const orphaned: u32 = 16;
    /// `wakeWaiters` adds this, leaving the flags alone.
    const wake_step: u32 = 32;
    /// The callback may run after the caller's allocator is gone.
    const allocator = std.heap.smp_allocator;

    /// Starts connecting with `options` and checking the server (GetSystemInfo). Release
    /// the reference it returns with `unref`. Returns `error.InvalidOptions` before reaching
    /// the core when a string in `options` is not valid UTF-8, with a message naming the
    /// field in `failure` (if given), or when a metadata key contains a newline, with
    /// `failure` null. `failure` is cleared on entry (see the module doc comment).
    pub fn start(gpa: Allocator, io: Io, runtime: Runtime, options: Options, failure: ?*?[]u8) error{ OutOfMemory, InvalidOptions }!*Connecting {
        bytes.clearFailure(gpa, failure);
        var arena_state: std.heap.ArenaAllocator = .init(gpa);
        defer arena_state.deinit();
        var core: CoreOptions = undefined;
        try core.init(gpa, arena_state.allocator(), options, failure);
        const self = try allocator.create(Connecting);
        self.* = .{ .io = io, .runtime = runtime, .retry = options.retry orelse .{} };
        handToCore(self);
        c.temporal_core_client_connect(runtime.ptr, &core.connection, self, onConnecting);
        return self;
    }

    pub fn ref(self: *Connecting) void {
        _ = self.refs.fetchAdd(1, .monotonic);
    }

    pub const Released = enum {
        /// Other references remain.
        kept,
        /// The attempt and its connection, if nobody took it, are freed.
        freed,
        /// The core hasn't called back: the callback will free the attempt, and the runtime
        /// must never be freed.
        orphaned,
    };

    pub fn unref(self: *Connecting) Released {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return .kept;
        var w = self.word.load(.acquire);
        while (true) {
            if (w & finished != 0) break;
            if (w & calling != 0) {
                // The callback is running and touches nothing that can block.
                std.atomic.spinLoopHint();
                w = self.word.load(.acquire);
                continue;
            }
            w = self.word.cmpxchgWeak(w, w | orphaned, .acq_rel, .acquire) orelse return .orphaned;
        }
        self.free();
        return .freed;
    }

    fn free(self: *Connecting) void {
        if (self.conn) |p| if (!self.taken) self.runtime.release(.{ .connection = p });
        if (self.fail) |f| f.deinit();
        allocator.destroy(self);
    }

    /// Whether the callback has finished with the attempt.
    pub fn calledBack(self: *const Connecting) bool {
        return self.word.load(.acquire) & finished != 0;
    }

    pub fn isDone(self: *const Connecting) bool {
        return self.word.load(.acquire) & done != 0;
    }

    /// Wakes every waiter, for an owner that no longer needs the connection (it connected
    /// another way). The attempt goes on, and `isDone` is still false until it ends.
    pub fn supersede(self: *Connecting) void {
        _ = self.word.fetchOr(superseded, .acq_rel);
        self.io.futexWake(u32, &self.word.raw, std.math.maxInt(u32));
    }

    /// Wakes every waiter to check its own `stop` flag again; set the flag first.
    pub fn wakeWaiters(self: *Connecting) void {
        _ = self.word.fetchAdd(wake_step, .acq_rel);
        self.io.futexWake(u32, &self.word.raw, std.math.maxInt(u32));
    }

    /// Waits until the core calls back or `supersede` is called (then returns), or until
    /// `deadline` passes (null: no deadline), `stop` is set (with a `wakeWaiters` after it), or
    /// the calling task is canceled. The attempt goes on whatever this returns.
    pub fn wait(self: *Connecting, deadline: ?Io.Clock.Timestamp, stop: ?*const std.atomic.Value(bool)) error{ Timeout, Canceled, Stopped }!void {
        while (true) {
            const seen = self.word.load(.acquire);
            if (seen & (done | superseded) != 0) return;
            if (stop) |f| if (f.load(.acquire)) return error.Stopped;
            const d = deadline orelse {
                try self.io.futexWait(u32, &self.word.raw, seen);
                continue;
            };
            if (d.durationFromNow(self.io).raw.nanoseconds <= 0) return error.Timeout;
            try self.io.futexWaitTimeout(u32, &self.word.raw, seen, .{ .deadline = d });
        }
    }

    /// `wait` without a deadline, a stop flag or cancellation.
    pub fn waitUncancelable(self: *Connecting) void {
        while (true) {
            const seen = self.word.load(.acquire);
            if (seen & (done | superseded) != 0) return;
            self.io.futexWaitUncancelable(u32, &self.word.raw, seen);
        }
    }

    /// The connection, once done: the first call gets it and owns it, later calls and a
    /// failed attempt get null. Callers serialize calls to it.
    pub fn take(self: *Connecting) ?Connection {
        std.debug.assert(self.isDone());
        if (self.taken) return null;
        const p = self.conn orelse return null;
        self.taken = true;
        return .{ .ptr = p, .runtime = self.runtime, .retry = self.retry };
    }

    /// Why a done attempt failed: the core's message. Valid until the last `unref`.
    pub fn failureMessage(self: *const Connecting) []const u8 {
        std.debug.assert(self.isDone());
        return if (self.fail) |f| f.bytes() else "the core gave no reason";
    }

    fn onConnecting(user_data: ?*anyopaque, conn: ?*c.TemporalCoreConnection, fail: ?*const c.TemporalCoreByteArray) callconv(.c) void {
        takeFromCore(user_data.?);
        const self: *Connecting = @ptrCast(@alignCast(user_data.?));
        const fail_bytes = bytes.Owned.take(null, fail);
        if (self.word.fetchOr(calling, .acq_rel) & orphaned != 0) {
            // Nobody holds the attempt, and its runtime is never freed: the connection can't
            // hold the last reference to the core.
            if (conn) |p| self.runtime.release(.{ .connection = p });
            if (fail_bytes) |f| f.deinit();
            allocator.destroy(self);
            return;
        }
        // Once `calling` is set, the last `unref` waits for `finished`: `self` and `io` stay
        // valid until then.
        const io = self.io;
        self.conn = conn;
        self.fail = fail_bytes;
        _ = self.word.fetchOr(done, .acq_rel);
        io.futexWake(u32, &self.word.raw, std.math.maxInt(u32));
        _ = self.word.fetchOr(finished, .release);
    }
};

/// The core's connection options and the structs they point at, which point into this value
/// and the arena passed to `init`: don't move it while the core reads it.
const CoreOptions = struct {
    connection: c.TemporalCoreConnectionOptions,
    tls: c.TemporalCoreClientTlsOptions,
    retry: c.TemporalCoreClientRetryOptions,
    keep_alive: c.TemporalCoreClientKeepAliveOptions,
    proxy: c.TemporalCoreClientHttpConnectProxyOptions,
    dns: c.TemporalCoreClientDnsLoadBalancingOptions,

    /// Borrows the strings in `options`. Returns `error.InvalidOptions` when a string the core
    /// reads as text is not valid UTF-8 (`failure`, if given, receives a message naming the
    /// field; `Options.checkUtf8` lists the fields that may hold any bytes), or when a
    /// metadata key contains a newline (`failure` stays null).
    fn init(o: *CoreOptions, gpa: Allocator, arena: Allocator, options: Options, failure: ?*?[]u8) error{ OutOfMemory, InvalidOptions }!void {
        try options.checkUtf8(gpa, failure);
        const core = &o.connection;
        core.* = std.mem.zeroes(c.TemporalCoreConnectionOptions);
        core.target_url = bytes.ref(options.target_url);
        core.client_name = bytes.ref(options.client_name);
        core.client_version = bytes.ref(options.client_version);
        core.metadata = bytes.metadata(arena, options.metadata) catch |err| return encodeError(err);
        core.binary_metadata = bytes.metadata(arena, options.binary_metadata) catch |err| return encodeError(err);
        core.api_key = bytes.ref(options.api_key);
        core.identity = bytes.ref(options.identity);
        if (options.tls) |t| {
            o.tls = .{
                .server_root_ca_cert = bytes.ref(t.server_root_ca_cert),
                .domain = bytes.ref(t.domain),
                .client_cert = bytes.ref(t.client_cert),
                .client_private_key = bytes.ref(t.client_private_key),
            };
            core.tls_options = &o.tls;
        }
        if (options.retry) |r| {
            o.retry = .{
                .initial_interval_millis = r.initial_interval_ms,
                .randomization_factor = r.randomization_factor,
                .multiplier = r.multiplier,
                .max_interval_millis = r.max_interval_ms,
                .max_elapsed_time_millis = r.max_elapsed_time_ms,
                .max_retries = r.max_retries,
            };
            core.retry_options = &o.retry;
        }
        if (options.keep_alive) |k| {
            o.keep_alive = .{ .interval_millis = k.interval_ms, .timeout_millis = k.timeout_ms };
            core.keep_alive_options = &o.keep_alive;
        }
        if (options.http_connect_proxy) |p| {
            o.proxy = .{ .target_host = bytes.ref(p.target_host), .username = bytes.ref(p.username), .password = bytes.ref(p.password) };
            core.http_connect_proxy_options = &o.proxy;
        }
        if (options.dns_load_balancing_interval_ms) |ms| {
            o.dns = .{ .resolution_interval_millis = ms };
            core.dns_load_balancing_options = &o.dns;
        }
        if (options.grpc_override) |handler| {
            core.grpc_override_callback = GrpcOverride.onRequest;
            core.grpc_override_callback_user_data = @constCast(handler);
            handToCore(handler);
        }
        core.grpc_compression = switch (options.compression) {
            .gzip => c.TemporalCoreClientGrpcCompression_Gzip,
            .none => c.TemporalCoreClientGrpcCompression_None,
        };
        core.payloads_warn_size = options.payloads_warn_size;
        core.memo_warn_size = options.memo_warn_size;
    }
};

/// Frees the connection through `Runtime.release`, which keeps it until the runtime is freed
/// if the runtime forwards logs.
pub fn deinit(conn: Connection) void {
    conn.runtime.release(.{ .connection = conn.ptr });
}

pub const SetMetadataError = bytes.EncodeError || error{InvalidArgument};

/// Replaces the gRPC headers sent with every call. Returns `error.InvalidArgument` when a key
/// or value is not valid UTF-8, and `error.NewlineInKey` when a key holds a newline; the
/// headers are then unchanged. The core reads both as Rust strings without checking them.
pub fn setMetadata(conn: Connection, gpa: Allocator, entries: []const bytes.MetadataEntry) SetMetadataError!void {
    bytes.checkUtf8(gpa, "header", entries, &.{}, null) catch return error.InvalidArgument;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    c.temporal_core_client_update_metadata(conn.ptr, try bytes.metadata(arena_state.allocator(), entries));
}

/// Replaces the binary gRPC headers sent with every call. Values may hold any bytes; a key
/// that is not valid UTF-8 returns `error.InvalidArgument`, and one that holds a newline
/// `error.NewlineInKey`, and the headers are then unchanged.
pub fn setBinaryMetadata(conn: Connection, gpa: Allocator, entries: []const bytes.MetadataEntry) SetMetadataError!void {
    bytes.checkUtf8(gpa, "binary header", entries, &.{"[].value"}, null) catch return error.InvalidArgument;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    c.temporal_core_client_update_binary_metadata(conn.ptr, try bytes.metadata(arena_state.allocator(), entries));
}

/// Replaces the API key. Empty stops sending one. Returns `error.InvalidArgument`, and keeps
/// the current key, when `api_key` is not valid UTF-8: the core reads it as a Rust string
/// without checking.
pub fn setApiKey(conn: Connection, api_key: []const u8) error{InvalidArgument}!void {
    if (!std.unicode.utf8ValidateSlice(api_key)) return error.InvalidArgument;
    c.temporal_core_client_update_api_key(conn.ptr, bytes.ref(api_key));
}

pub const Service = enum {
    workflow,
    operator,
    cloud,
    test_service,
    health,

    fn toC(s: Service) c.TemporalCoreRpcService {
        return switch (s) {
            .workflow => c.TemporalCoreRpcService_Workflow,
            .operator => c.TemporalCoreRpcService_Operator,
            .cloud => c.TemporalCoreRpcService_Cloud,
            .test_service => c.TemporalCoreRpcService_Test,
            .health => c.TemporalCoreRpcService_Health,
        };
    }
};

pub const CallOptions = struct {
    /// Retry retryable failures with the connection's retry policy.
    retry: bool = false,
    /// Only read with `retry`. Called for each failed attempt whose status the retry policy
    /// would retry; returning true returns that failure to the caller at once instead. With
    /// it set, the attempts are driven from Zig with the connection's `Options.Retry`,
    /// because the core's C API carries only the bool. `message` is borrowed for the call.
    /// Must be safe to call from any thread.
    no_retry_on: ?*const fn (status_code: u32, message: []const u8) bool = null,
    metadata: []const bytes.MetadataEntry = &.{},
    binary_metadata: []const bytes.MetadataEntry = &.{},
    /// 0 means no timeout.
    timeout_ms: u32 = 0,
};

/// Details of a failed call, owned by the allocator passed to `call`.
pub const RpcFailure = struct {
    /// gRPC status code (https://grpc.io/docs/guides/status-codes/). 0 when the call failed
    /// without a gRPC status, for example a transport error.
    status_code: u32,
    message: []u8,
    /// Serialized google.rpc.Status, possibly empty. Its details carry Temporal's typed
    /// failures (temporal.api.errordetails.v1).
    details: []u8,

    pub fn deinit(f: RpcFailure, gpa: Allocator) void {
        gpa.free(f.message);
        gpa.free(f.details);
    }
};

pub const CallError = error{ OutOfMemory, InvalidOptions, Canceled, RpcFailed };

/// Calls `rpc` (for example "GetSystemInfo") on `service` with a serialized request and
/// returns the serialized response, allocated with `gpa`. On `error.RpcFailed`, `failure`
/// (if given) receives the last attempt's status. Canceling the calling task cancels the
/// call in the core, or the wait between two attempts.
///
/// Returns `error.InvalidOptions` without making the call when `rpc`, a key or value of
/// `options.metadata`, or a key of `options.binary_metadata` is not valid UTF-8 (the core
/// reads them as Rust strings without checking), or when a metadata key holds a newline.
/// Binary metadata values may hold any bytes.
///
/// `failure` is not cleared on entry, unlike the `?*?[]u8` slots of this module: it must be
/// null when passed, and `call` never frees what it holds. It is written only when
/// `error.RpcFailed` is returned, and the caller frees it with `RpcFailure.deinit` and `gpa`.
/// When the status cannot be copied, `call` returns `error.OutOfMemory` and leaves the slot
/// untouched.
pub fn call(
    conn: Connection,
    gpa: Allocator,
    io: Io,
    service: Service,
    rpc: []const u8,
    request: []const u8,
    options: CallOptions,
    failure: ?*?RpcFailure,
) CallError![]u8 {
    try bytes.checkUtf8(gpa, "call", .{ .rpc = rpc, .metadata = options.metadata, .binary_metadata = options.binary_metadata }, &.{"binary_metadata[].value"}, null);
    const no_retry_on = options.no_retry_on orelse return conn.callOnce(gpa, io, service, rpc, request, options, failure);
    if (!options.retry) return conn.callOnce(gpa, io, service, rpc, request, options, failure);

    // The core's retry handler (crates/client/src/retry.rs, `TonicErrorHandler::handle`),
    // with the predicate it applies to `NoRetryOnMatching` calls.
    var once = options;
    once.retry = false;
    const started = Io.Timestamp.now(io, .awake);
    var attempt: usize = 1;
    var throttled: u32 = 0;
    while (true) : (attempt += 1) {
        var last: ?RpcFailure = null;
        const response = conn.callOnce(gpa, io, service, rpc, request, once, &last) catch |err| switch (err) {
            error.RpcFailed => null,
            else => return err,
        };
        if (response) |r| return r;
        const f = last.?;
        const delay_ns: ?u64 = delay: {
            if (conn.retry.max_retries > 0 and attempt >= conn.retry.max_retries) break :delay null;
            if (no_retry_on(f.status_code, f.message)) break :delay null;
            if (!retryable(f.status_code, f.message)) break :delay null;
            var random: [2]u64 = undefined;
            io.random(std.mem.sliceAsBytes(&random));
            const unit: [2]f64 = .{ unitInterval(random[0]), unitInterval(random[1]) };
            // As in the core, the time limit is checked against the policy's wait alone.
            const policy = nextDelay(conn.retry, attempt - 1, throttled, false, unit);
            const elapsed = started.durationTo(Io.Timestamp.now(io, .awake)).nanoseconds;
            if (conn.retry.max_elapsed_time_ms > 0 and elapsed + policy > @as(i96, conn.retry.max_elapsed_time_ms) * std.time.ns_per_ms) break :delay null;
            if (f.status_code != resource_exhausted) break :delay policy;
            throttled +|= 1;
            break :delay nextDelay(conn.retry, attempt - 1, throttled - 1, true, unit);
        };
        const ns = delay_ns orelse {
            if (failure) |out| out.* = f else f.deinit(gpa);
            return error.RpcFailed;
        };
        f.deinit(gpa);
        io.sleep(.fromNanoseconds(ns), .awake) catch return error.Canceled;
    }
}

const resource_exhausted = 8;

/// The statuses the core retries (`RETRYABLE_ERROR_CODES`), less the RESOURCE_EXHAUSTED
/// failures it forwards because the server answered with a message too large for the client.
/// Status 0, a failure with no gRPC status, is never retried.
fn retryable(status_code: u32, message: []const u8) bool {
    return switch (status_code) {
        2, 10, 11, 13, 14, 15 => true,
        resource_exhausted => !messageTooLarge(message),
        else => false,
    };
}

/// Whether a RESOURCE_EXHAUSTED `message` is the client's own rejection of a response larger
/// than it accepts.
pub fn messageTooLarge(message: []const u8) bool {
    for ([_][]const u8{
        "grpc: received message larger than max",
        "grpc: message after decompression larger than max",
        "grpc: received message after decompression larger than max",
    }) |prefix| {
        if (std.mem.startsWith(u8, message, prefix)) return true;
    }
    return false;
}

/// The wait in nanoseconds before retry number `retries + 1`: the policy's exponential
/// interval, jittered with `random[0]` in [0, 1). For a RESOURCE_EXHAUSTED failure
/// (`throttle`), the larger of that and the core's throttle interval after `throttled`
/// earlier throttled retries, jittered with `random[1]`.
fn nextDelay(retry: Options.Retry, retries: usize, throttled: u32, throttle: bool, random: [2]f64) u64 {
    const ms: f64 = std.time.ns_per_ms;
    const policy = jittered(exponential(@as(f64, @floatFromInt(retry.initial_interval_ms)) * ms, retry.multiplier, @as(f64, @floatFromInt(retry.max_interval_ms)) * ms, retries), retry.randomization_factor, random[0]);
    if (!throttle) return policy;
    // RetryOptions::throttle_retry_policy.
    return @max(policy, jittered(exponential(std.time.ns_per_s, 2, 10 * std.time.ns_per_s, throttled), 0.2, random[1]));
}

fn exponential(initial_ns: f64, multiplier: f64, max_ns: f64, retries: usize) f64 {
    const grown = initial_ns * std.math.pow(f64, multiplier, @floatFromInt(retries));
    return if (std.math.isNan(grown)) max_ns else @min(grown, max_ns);
}

/// The core's `jittered`: `base_ns` times a value in [1 - factor, 1 + factor], not below
/// zero.
fn jittered(base_ns: f64, factor: f64, random: f64) u64 {
    const v = if (factor <= 0) base_ns else base_ns + factor * base_ns * (2 * random - 1);
    const max: f64 = @floatFromInt(std.math.maxInt(u64));
    if (!(v > 0)) return 0;
    return if (v >= max) std.math.maxInt(u64) else @intFromFloat(v);
}

fn unitInterval(x: u64) f64 {
    return @as(f64, @floatFromInt(x >> 11)) / (1 << 53);
}

/// One attempt of `call`; the core retries it when `options.retry` is set.
fn callOnce(
    conn: Connection,
    gpa: Allocator,
    io: Io,
    service: Service,
    rpc: []const u8,
    request: []const u8,
    options: CallOptions,
    failure: ?*?RpcFailure,
) CallError![]u8 {
    // The core reads these until it calls back, and the wait below always lasts that long.
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const token = c.temporal_core_cancellation_token_new() orelse return error.OutOfMemory;
    defer c.temporal_core_cancellation_token_free(token);

    const core: c.TemporalCoreRpcCallOptions = .{
        .service = service.toC(),
        .rpc = bytes.ref(rpc),
        .req = bytes.ref(request),
        .retry = options.retry,
        .metadata = bytes.metadata(arena, options.metadata) catch |err| return encodeError(err),
        .binary_metadata = bytes.metadata(arena, options.binary_metadata) catch |err| return encodeError(err),
        .timeout_millis = options.timeout_ms,
        .cancellation_token = token,
    };
    const done = try Completion(CallResult).create(gpa, io, CallResult.free);
    handToCore(done);
    c.temporal_core_client_rpc_call(conn.ptr, &core, done, onCall);
    const result = try done.waitCancelingWith(token, cancelToken);
    defer result.free();

    if (result.success) |s| return gpa.dupe(u8, s.bytes());
    if (failure) |f| {
        const message = try gpa.dupe(u8, if (result.message) |m| m.bytes() else "");
        errdefer gpa.free(message);
        f.* = .{
            .status_code = result.status_code,
            .message = message,
            .details = try gpa.dupe(u8, if (result.details) |d| d.bytes() else ""),
        };
    }
    return error.RpcFailed;
}

fn cancelToken(ctx: *anyopaque) void {
    c.temporal_core_cancellation_token_cancel(@ptrCast(@alignCast(ctx)));
}

fn encodeError(err: bytes.EncodeError) error{ OutOfMemory, InvalidOptions } {
    return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.NewlineInKey, error.NewlineInValue => error.InvalidOptions,
    };
}

const ConnectResult = struct {
    conn: ?*c.TemporalCoreConnection,
    fail: ?bytes.Owned,
    runtime: Runtime,

    fn free(r: ConnectResult) void {
        if (r.fail) |f| f.deinit();
        if (r.conn) |p| r.runtime.release(.{ .connection = p });
    }
};

fn onConnect(user_data: ?*anyopaque, conn: ?*c.TemporalCoreConnection, fail: ?*const c.TemporalCoreByteArray) callconv(.c) void {
    takeFromCore(user_data.?);
    const done: *Completion(ConnectResult) = @ptrCast(@alignCast(user_data.?));
    done.complete(.{ .conn = conn, .fail = bytes.Owned.take(null, fail), .runtime = done.result.runtime });
}

const CallResult = struct {
    success: ?bytes.Owned,
    status_code: u32,
    message: ?bytes.Owned,
    details: ?bytes.Owned,

    fn free(r: CallResult) void {
        if (r.success) |v| v.deinit();
        if (r.message) |v| v.deinit();
        if (r.details) |v| v.deinit();
    }
};

fn onCall(
    user_data: ?*anyopaque,
    success: ?*const c.TemporalCoreByteArray,
    status_code: u32,
    message: ?*const c.TemporalCoreByteArray,
    details: ?*const c.TemporalCoreByteArray,
) callconv(.c) void {
    takeFromCore(user_data.?);
    const done: *Completion(CallResult) = @ptrCast(@alignCast(user_data.?));
    done.complete(.{
        .success = bytes.Owned.take(null, success),
        .status_code = status_code,
        .message = bytes.Owned.take(null, message),
        .details = bytes.Owned.take(null, details),
    });
}

// ---------------------------------------------------------------- tests

const testing = std.testing;
const EphemeralServer = @import("EphemeralServer.zig");
const proto = @import("../proto.zig");
const wfs = proto.temporal.api.workflowservice.v1;

const TestEnv = struct {
    rt: Runtime,
    server: EphemeralServer,
    conn: Connection,
    url: []u8,

    fn init(e: *TestEnv) !void {
        e.rt = try Runtime.init(testing.allocator, .{}, null);
        errdefer e.rt.deinit();
        e.server = try EphemeralServer.startDevServer(testing.allocator, testing.io, e.rt, .{}, null);
        errdefer e.server.shutdown(testing.io, null) catch {
            // best-effort shutdown
        };
        e.url = try std.fmt.allocPrint(testing.allocator, "http://{s}", .{e.server.target});
        errdefer testing.allocator.free(e.url);
        e.conn = try connect(testing.allocator, testing.io, e.rt, .{ .target_url = e.url, .identity = "test@zig" }, null);
    }

    fn deinit(e: *TestEnv) void {
        e.conn.deinit();
        testing.allocator.free(e.url);
        e.server.shutdown(testing.io, null) catch {
            // best-effort shutdown
        };
        e.rt.deinit();
    }
};

fn encode(msg: anytype, a: Allocator) ![]const u8 {
    var aw: std.Io.Writer.Allocating = .init(a);
    try msg.encode(&aw.writer, a);
    return aw.written();
}

test "connect to a dev server and make typed calls through raw bytes" {
    var e: TestEnv = undefined;
    try e.init();
    defer e.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // GetSystemInfo succeeds and reports server capabilities.
    const info_bytes = try e.conn.call(testing.allocator, testing.io, .workflow, "GetSystemInfo", try encode(wfs.GetSystemInfoRequest{}, a), .{}, null);
    defer testing.allocator.free(info_bytes);
    var r: std.Io.Reader = .fixed(info_bytes);
    const info = try wfs.GetSystemInfoResponse.decode(&r, a);
    try testing.expect(info.server_version.len > 0);

    // A missing namespace fails with gRPC NOT_FOUND (5) and a message.
    var failure: ?RpcFailure = null;
    defer if (failure) |f| f.deinit(testing.allocator);
    try testing.expectError(error.RpcFailed, e.conn.call(testing.allocator, testing.io, .workflow, "DescribeNamespace", try encode(wfs.DescribeNamespaceRequest{ .namespace = "does-not-exist" }, a), .{}, &failure));
    try testing.expectEqual(@as(u32, 5), failure.?.status_code);
    try testing.expect(failure.?.message.len > 0);

    // Header and API key updates apply to later calls.
    try e.conn.setMetadata(testing.allocator, &.{.{ .key = "x-test", .value = "1" }});
    try e.conn.setApiKey("");
    const again = try e.conn.call(testing.allocator, testing.io, .workflow, "GetSystemInfo", try encode(wfs.GetSystemInfoRequest{}, a), .{ .metadata = &.{.{ .key = "x-call", .value = "2" }} }, null);
    testing.allocator.free(again);
}

fn longPoll(conn: Connection, request: []const u8) CallError!void {
    const resp = try conn.call(testing.allocator, testing.io, .workflow, "PollWorkflowTaskQueue", request, .{}, null);
    testing.allocator.free(resp);
}

test "canceling the calling task cancels a long-poll in the core" {
    var e: TestEnv = undefined;
    try e.init();
    defer e.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const request = try encode(wfs.PollWorkflowTaskQueueRequest{
        .namespace = "default",
        .task_queue = .{ .name = "nobody-starts-workflows-here", .kind = .TASK_QUEUE_KIND_NORMAL },
        .identity = "test@zig",
    }, arena.allocator());

    // The poll would wait about a minute for a task that never comes.
    var poll = try testing.io.concurrent(longPoll, .{ e.conn, request });
    try testing.io.sleep(.fromMilliseconds(200), .awake);
    const start = std.Io.Timestamp.now(testing.io, .awake);
    try testing.expectError(error.Canceled, poll.cancel(testing.io));
    const waited = start.durationTo(std.Io.Timestamp.now(testing.io, .awake));
    try testing.expect(waited.nanoseconds < 5 * std.time.ns_per_s);
}

test "an invalid URL fails to connect with the core's message" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.ConnectFailed, connect(testing.allocator, testing.io, rt, .{ .target_url = "not a url", .identity = "test" }, &failure));
    try testing.expect(failure != null and failure.?.len > 0);
}

// `connect` set the slot without freeing it, so a reused slot leaked the earlier message.
test "a failed connect replaces a reused failure slot's message without a leak" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    const earlier = "an earlier failure";
    var failure: ?[]u8 = try testing.allocator.dupe(u8, earlier);
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.ConnectFailed, connect(testing.allocator, testing.io, rt, .{ .target_url = "not a url", .identity = "test" }, &failure));
    try testing.expect(failure != null and failure.?.len > 0);
    try testing.expect(!std.mem.eql(u8, failure.?, earlier));
}

// sdk-core reads the connection's strings as Rust &str without checking them, so bytes that
// are not UTF-8 were undefined behaviour in the core instead of an error here.
test "connection options with a string that is not UTF-8 are refused with the field's path" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    // The URL is refused by the core too, but only after the strings are checked.
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.InvalidOptions, connect(testing.allocator, testing.io, rt, .{ .target_url = "not a url", .identity = "\xff" }, &failure));
    try testing.expectEqualStrings("connection option identity is not valid UTF-8", failure orelse return error.TestExpectedMessage);

    try testing.expectError(error.InvalidOptions, Connecting.start(testing.allocator, testing.io, rt, .{
        .target_url = "not a url",
        .identity = "id",
        .metadata = &.{ .{ .key = "a", .value = "b" }, .{ .key = "x-team", .value = "caf\xc3" } },
    }, &failure));
    try testing.expectEqualStrings("connection option metadata[1].value is not valid UTF-8", failure orelse return error.TestExpectedMessage);

    try testing.expectError(error.InvalidOptions, Connecting.start(testing.allocator, testing.io, rt, .{
        .target_url = "not a url",
        .identity = "id",
        .tls = .{ .domain = "\xfe" },
    }, &failure));
    try testing.expectEqualStrings("connection option tls.domain is not valid UTF-8", failure orelse return error.TestExpectedMessage);

    // A newline in a metadata key is refused too, without a message; the earlier one is gone.
    try testing.expectError(error.InvalidOptions, Connecting.start(testing.allocator, testing.io, rt, .{
        .target_url = "not a url",
        .identity = "id",
        .metadata = &.{.{ .key = "a\nb", .value = "v" }},
    }, &failure));
    try testing.expectEqual(null, failure);
}

test "Options.checkUtf8 names the field that is not UTF-8 and lets binary data through" {
    try (Options{
        .target_url = "http://localhost:7233",
        .identity = "id",
        .binary_metadata = &.{.{ .key = "x-trace-bin", .value = "\xff\x00\xfe" }},
        .tls = .{ .server_root_ca_cert = "\xff", .client_cert = "\xfe", .client_private_key = "\x80" },
    }).checkUtf8(testing.allocator, null);

    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.InvalidOptions, (Options{ .target_url = "http://localhost:7233", .identity = "\xff" }).checkUtf8(testing.allocator, &failure));
    try testing.expectEqualStrings("connection option identity is not valid UTF-8", failure orelse return error.TestExpectedMessage);
}

// The core reads TLS PEM data and binary header values as bytes, so they may hold any.
test "binary metadata values and TLS data that are not UTF-8 reach the core" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var core: CoreOptions = undefined;
    var failure: ?[]u8 = null;
    try core.init(testing.allocator, arena.allocator(), .{
        .target_url = "http://localhost:7233",
        .identity = "идентификатор",
        .binary_metadata = &.{.{ .key = "x-trace-bin", .value = "\xff\x00\xfe" }},
        .tls = .{ .server_root_ca_cert = "\xff", .client_cert = "\xfe", .client_private_key = "\x80", .domain = "example.com" },
    }, &failure);
    try testing.expectEqual(null, failure);
    try testing.expectEqualStrings("x-trace-bin\n\xff\x00\xfe", bytes.slice(core.connection.binary_metadata.data[0]));
    try testing.expectEqualStrings("\xff", bytes.slice(core.tls.server_root_ca_cert));

    // A binary key is still checked.
    try testing.expectError(error.InvalidOptions, core.init(testing.allocator, arena.allocator(), .{
        .target_url = "http://localhost:7233",
        .identity = "id",
        .binary_metadata = &.{.{ .key = "x-\xff-bin", .value = "v" }},
    }, &failure));
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectEqualStrings("connection option binary_metadata[0].key is not valid UTF-8", failure orelse return error.TestExpectedMessage);
}

/// Answers every call with success, and keeps the headers named in `names` of the last call
/// other than connect's GetSystemInfo, and the number of those calls.
const HeaderRecorder = struct {
    mutex: std.Io.Mutex = .init,
    calls: u32 = 0,
    values: [names.len]?[]u8 = @splat(null),
    override: GrpcOverride = .{ .handle = handle },

    const names = [_][]const u8{ "authorization", "x-team", "trace-bin" };

    fn connect(r: *HeaderRecorder, rt: Runtime) !Connection {
        r.override.ctx = r;
        return Connection.connect(testing.allocator, testing.io, rt, .{
            .target_url = "http://127.0.0.1:1",
            .identity = "test@zig",
            .grpc_override = &r.override,
        }, null);
    }

    fn deinit(r: *HeaderRecorder) void {
        for (r.values) |v| if (v) |s| testing.allocator.free(s);
    }

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const r: *HeaderRecorder = @ptrCast(@alignCast(ctx.?));
        if (!std.mem.eql(u8, req.rpc(), "GetSystemInfo")) {
            r.mutex.lockUncancelable(testing.io);
            defer r.mutex.unlock(testing.io);
            r.calls += 1;
            for (names, &r.values) |name, *v| {
                if (v.*) |old| testing.allocator.free(old);
                v.* = if (req.header(name)) |found| testing.allocator.dupe(u8, found) catch null else null;
            }
        }
        req.respond(testing.allocator, .{});
    }

    /// Makes a call that `handle` records, and returns how many it has recorded.
    fn call(r: *HeaderRecorder, conn: Connection, options: CallOptions) !u32 {
        const response = try conn.call(testing.allocator, testing.io, .workflow, "DescribeNamespace", "", options, null);
        testing.allocator.free(response);
        return r.count();
    }

    fn count(r: *HeaderRecorder) u32 {
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        return r.calls;
    }

    /// The last recorded call's header `name`, as `expected` must equal it, or null.
    fn expectHeader(r: *HeaderRecorder, comptime name: []const u8, expected: ?[]const u8) !void {
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        const i = comptime for (names, 0..) |n, i| {
            if (std.mem.eql(u8, n, name)) break i;
        } else @compileError("not recorded: " ++ name);
        const got = r.values[i];
        if (expected) |e| return testing.expectEqualStrings(e, got orelse return error.TestExpectedHeader);
        try testing.expectEqual(null, got);
    }
};

// The core reads the key as a Rust string without checking it, so bytes that are not UTF-8
// were undefined behaviour there instead of an error here.
test "setApiKey refuses an API key that is not UTF-8" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var recorder: HeaderRecorder = .{};
    defer recorder.deinit();
    const conn = try recorder.connect(rt);
    defer conn.deinit();

    try conn.setApiKey("key-1");
    _ = try recorder.call(conn, .{});
    try recorder.expectHeader("authorization", "Bearer key-1");

    // Refused, and the connection keeps sending the key it had.
    try testing.expectError(error.InvalidArgument, conn.setApiKey("key-\xff"));
    _ = try recorder.call(conn, .{});
    try recorder.expectHeader("authorization", "Bearer key-1");

    // Valid non-ASCII UTF-8 is accepted as before (the core sends no header it can't encode).
    try conn.setApiKey("ключ-é");
    try conn.setApiKey("");
    _ = try recorder.call(conn, .{});
    try recorder.expectHeader("authorization", null);
}

test "setMetadata refuses a header that is not UTF-8" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var recorder: HeaderRecorder = .{};
    defer recorder.deinit();
    const conn = try recorder.connect(rt);
    defer conn.deinit();

    try conn.setMetadata(testing.allocator, &.{.{ .key = "x-team", .value = "blue" }});
    _ = try recorder.call(conn, .{});
    try recorder.expectHeader("x-team", "blue");

    // A value or a key that is not UTF-8 is refused, and the headers stay as they were.
    try testing.expectError(error.InvalidArgument, conn.setMetadata(testing.allocator, &.{.{ .key = "x-team", .value = "gr\xfcn" }}));
    try testing.expectError(error.InvalidArgument, conn.setMetadata(testing.allocator, &.{ .{ .key = "x-team", .value = "red" }, .{ .key = "x-\xff", .value = "v" } }));
    _ = try recorder.call(conn, .{});
    try recorder.expectHeader("x-team", "blue");

    // Binary values may hold any bytes; a binary key may not.
    try conn.setBinaryMetadata(testing.allocator, &.{.{ .key = "trace-bin", .value = "\x00\xff\xfe" }});
    try testing.expectError(error.InvalidArgument, conn.setBinaryMetadata(testing.allocator, &.{.{ .key = "trace-\xff-bin", .value = "v" }}));

    // Valid non-ASCII UTF-8 passes the check and reaches the core as before, which keeps
    // its headers when given one it can't send.
    try conn.setMetadata(testing.allocator, &.{.{ .key = "x-team", .value = "ключ-é" }});
    try testing.expectError(error.NewlineInKey, conn.setMetadata(testing.allocator, &.{.{ .key = "x\nteam", .value = "v" }}));
}

test "a raw call refuses an rpc name or metadata that is not UTF-8" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var recorder: HeaderRecorder = .{};
    defer recorder.deinit();
    const conn = try recorder.connect(rt);
    defer conn.deinit();

    const made = try recorder.call(conn, .{ .metadata = &.{.{ .key = "x-team", .value = "blue" }} });
    try recorder.expectHeader("x-team", "blue");

    // Each is refused before the call is made: the handler sees none of them.
    try testing.expectError(error.InvalidOptions, conn.call(testing.allocator, testing.io, .workflow, "Describe\xffNamespace", "", .{}, null));
    try testing.expectError(error.InvalidOptions, conn.call(testing.allocator, testing.io, .workflow, "DescribeNamespace", "", .{ .metadata = &.{.{ .key = "x-team", .value = "\xc3" }} }, null));
    try testing.expectError(error.InvalidOptions, conn.call(testing.allocator, testing.io, .workflow, "DescribeNamespace", "", .{ .metadata = &.{.{ .key = "x-\xfe", .value = "v" }} }, null));
    try testing.expectError(error.InvalidOptions, conn.call(testing.allocator, testing.io, .workflow, "DescribeNamespace", "", .{ .binary_metadata = &.{.{ .key = "trace-\xff-bin", .value = "v" }} }, null));
    // With a retry predicate too, whose attempts are driven from Zig.
    try testing.expectError(error.InvalidOptions, conn.call(testing.allocator, testing.io, .workflow, "Describe\xffNamespace", "", .{ .retry = true, .no_retry_on = neverStop }, null));
    try testing.expectEqual(made, recorder.count());

    // A binary value that is not UTF-8 is still sent, and so is non-ASCII UTF-8.
    try testing.expectEqual(made + 1, try recorder.call(conn, .{ .binary_metadata = &.{.{ .key = "trace-bin", .value = "\x00\xff\xfe" }} }));
    try recorder.expectHeader("trace-bin", "AP/+");
    try testing.expectEqual(made + 2, try recorder.call(conn, .{ .metadata = &.{.{ .key = "x-label", .value = "插件" }} }));
}

test "connection options reach the core's C structs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Defaults: keep-alive at the core's values, no retry options or proxy, the SDK's name.
    var core: CoreOptions = undefined;
    try core.init(testing.allocator, a, .{ .target_url = "http://localhost:7233", .identity = "id" }, null);
    try testing.expectEqualStrings(default_client_name, bytes.slice(core.connection.client_name));
    try testing.expectEqualStrings(default_client_version, bytes.slice(core.connection.client_version));
    try testing.expectEqual(@as(u64, 30_000), core.connection.keep_alive_options.*.interval_millis);
    try testing.expectEqual(@as(u64, 15_000), core.connection.keep_alive_options.*.timeout_millis);
    try testing.expect(core.connection.retry_options == null);
    try testing.expect(core.connection.http_connect_proxy_options == null);
    try testing.expectEqual(@as(u64, 512 * 1024), core.connection.payloads_warn_size);
    try testing.expectEqual(@as(u64, 2 * 1024), core.connection.memo_warn_size);

    // Custom values, and null keep-alive.
    try core.init(testing.allocator, a, .{
        .target_url = "http://localhost:7233",
        .identity = "id",
        .client_name = "wrapper",
        .client_version = "9.9.9",
        .keep_alive = null,
        .retry = .{ .max_elapsed_time_ms = 0, .max_retries = 3 },
        .http_connect_proxy = .{ .target_host = "proxy.corp:3128", .username = "svc", .password = "pw" },
        .payloads_warn_size = 0,
        .memo_warn_size = 7,
    }, null);
    try testing.expectEqual(@as(u64, 0), core.connection.payloads_warn_size);
    try testing.expectEqual(@as(u64, 7), core.connection.memo_warn_size);
    try testing.expectEqualStrings("wrapper", bytes.slice(core.connection.client_name));
    try testing.expectEqualStrings("9.9.9", bytes.slice(core.connection.client_version));
    try testing.expect(core.connection.keep_alive_options == null);
    const retry = core.connection.retry_options.*;
    try testing.expectEqual(@as(u64, 100), retry.initial_interval_millis);
    try testing.expectEqual(@as(f64, 0.2), retry.randomization_factor);
    try testing.expectEqual(@as(f64, 1.7), retry.multiplier);
    try testing.expectEqual(@as(u64, 5_000), retry.max_interval_millis);
    try testing.expectEqual(@as(u64, 0), retry.max_elapsed_time_millis);
    try testing.expectEqual(@as(usize, 3), retry.max_retries);
    const proxy = core.connection.http_connect_proxy_options.*;
    try testing.expectEqualStrings("proxy.corp:3128", bytes.slice(proxy.target_host));
    try testing.expectEqualStrings("svc", bytes.slice(proxy.username));
    try testing.expectEqualStrings("pw", bytes.slice(proxy.password));

    try core.init(testing.allocator, a, .{ .target_url = "http://localhost:7233", .identity = "id", .keep_alive = .{ .interval_ms = 10_000, .timeout_ms = 2_000 } }, null);
    try testing.expectEqual(@as(u64, 10_000), core.connection.keep_alive_options.*.interval_millis);
    try testing.expectEqual(@as(u64, 2_000), core.connection.keep_alive_options.*.timeout_millis);
}

/// Answers calls from Zig: GetSystemInfo, DescribeNamespace (found only for "fake"), and
/// SignalWorkflowExecution, which it leaves pending for the test to answer.
const FakeService = struct {
    requests: std.atomic.Value(u32) = .init(0),
    responses: std.atomic.Value(u32) = .init(0),
    system_info_calls: std.atomic.Value(u32) = .init(0),
    pending: ?GrpcRequest = null,
    pending_set: std.Io.Event = .unset,
    override: GrpcOverride = .{ .handle = handle },

    fn respond(f: *FakeService, req: GrpcRequest, response: GrpcResponse) void {
        _ = f.responses.fetchAdd(1, .monotonic);
        req.respond(testing.allocator, response);
    }

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const f: *FakeService = @ptrCast(@alignCast(ctx.?));
        _ = f.requests.fetchAdd(1, .monotonic);
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const service = "temporal.api.workflowservice.v1.WorkflowService";
        if (!std.mem.eql(u8, req.service(), service))
            return f.respond(req, .{ .status_code = 12, .message = "unexpected service" });

        const rpc = req.rpc();
        if (std.mem.eql(u8, rpc, "GetSystemInfo")) {
            _ = f.system_info_calls.fetchAdd(1, .monotonic);
            const resp = encode(wfs.GetSystemInfoResponse{ .server_version = "zig-fake" }, a) catch
                return f.respond(req, .{ .status_code = 13, .message = "encode failed" });
            return f.respond(req, .{ .proto = resp, .headers = &.{.{ .key = "x-fake", .value = "1" }} });
        }
        if (std.mem.eql(u8, rpc, "DescribeNamespace")) {
            var r: std.Io.Reader = .fixed(req.proto());
            const in = wfs.DescribeNamespaceRequest.decode(&r, a) catch
                return f.respond(req, .{ .status_code = 3, .message = "bad request" });
            if (!std.mem.eql(u8, in.namespace, "fake")) {
                const message = std.fmt.allocPrint(a, "namespace {s} not found (x-call={s})", .{ in.namespace, req.header("x-call") orelse "" }) catch "oom";
                return f.respond(req, .{ .status_code = 5, .message = message, .details = "\x08\x05" });
            }
            const resp = encode(wfs.DescribeNamespaceResponse{ .namespace_info = .{ .name = "fake" } }, a) catch
                return f.respond(req, .{ .status_code = 13, .message = "encode failed" });
            return f.respond(req, .{ .proto = resp });
        }
        if (std.mem.eql(u8, rpc, "SignalWorkflowExecution")) {
            f.pending = req;
            f.pending_set.set(testing.io);
            return;
        }
        if (std.mem.eql(u8, rpc, "DeleteWorkflowExecution"))
            return f.respond(req, .{ .headers = &.{.{ .key = "bad\nkey", .value = "v" }} });
        if (std.mem.eql(u8, rpc, "TerminateWorkflowExecution"))
            return f.respond(req, .{ .status_code = 5, .message = "not found \xff", .details = "\x08\x05" });
        if (std.mem.eql(u8, rpc, "ResetStickyTaskQueue"))
            return f.respond(req, .{ .headers = &.{.{ .key = "x-\xff", .value = "v" }} });
        if (std.mem.eql(u8, rpc, "RequestCancelWorkflowExecution"))
            return f.respond(req, .{ .status_code = 9, .message = "grün", .headers = &.{.{ .key = "x-raw", .value = "v\xff" }} });
        // A success's message is ignored, so it may hold any bytes.
        if (std.mem.eql(u8, rpc, "RespondQueryTaskCompleted"))
            return f.respond(req, .{ .message = "\xff", .headers = &.{.{ .key = "x-ok", .value = "1" }} });
        f.respond(req, .{ .status_code = 12, .message = "unimplemented" });
    }
};

fn signalCall(conn: Connection, request: []const u8) CallError!void {
    const resp = try conn.call(testing.allocator, testing.io, .workflow, "SignalWorkflowExecution", request, .{}, null);
    testing.allocator.free(resp);
}

test "a gRPC override serves the connection's calls from Zig and answers each once" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var fake: FakeService = .{};
    fake.override.ctx = &fake;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    {
        // Nothing listens on this port: every call, including connect's, goes to the fake.
        const conn = try connect(testing.allocator, testing.io, rt, .{
            .target_url = "http://127.0.0.1:1",
            .identity = "test@zig",
            .grpc_override = &fake.override,
        }, null);
        defer conn.deinit();
        try testing.expect(fake.system_info_calls.load(.monotonic) >= 1);

        const info_bytes = try conn.call(testing.allocator, testing.io, .workflow, "GetSystemInfo", try encode(wfs.GetSystemInfoRequest{}, a), .{}, null);
        defer testing.allocator.free(info_bytes);
        var r: std.Io.Reader = .fixed(info_bytes);
        try testing.expectEqualStrings("zig-fake", (try wfs.GetSystemInfoResponse.decode(&r, a)).server_version);

        // The request bytes reach the handler and its response comes back.
        const ns_bytes = try conn.call(testing.allocator, testing.io, .workflow, "DescribeNamespace", try encode(wfs.DescribeNamespaceRequest{ .namespace = "fake" }, a), .{}, null);
        defer testing.allocator.free(ns_bytes);
        r = .fixed(ns_bytes);
        try testing.expectEqualStrings("fake", (try wfs.DescribeNamespaceResponse.decode(&r, a)).namespace_info.?.name);

        // A failure carries the handler's status, message (which saw the call's header) and details.
        var failure: ?RpcFailure = null;
        defer if (failure) |f| f.deinit(testing.allocator);
        try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "DescribeNamespace", try encode(wfs.DescribeNamespaceRequest{ .namespace = "other" }, a), .{ .metadata = &.{.{ .key = "x-call", .value = "42" }} }, &failure));
        try testing.expectEqual(@as(u32, 5), failure.?.status_code);
        try testing.expectEqualStrings("namespace other not found (x-call=42)", failure.?.message);
        try testing.expectEqualStrings("\x08\x05", failure.?.details);

        // A response header that can't be encoded fails the call with INTERNAL.
        var bad: ?RpcFailure = null;
        defer if (bad) |f| f.deinit(testing.allocator);
        try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "DeleteWorkflowExecution", "", .{}, &bad));
        try testing.expectEqual(@as(u32, 13), bad.?.status_code);
        try testing.expect(std.mem.indexOf(u8, bad.?.message, "newline") != null);

        // A request answered after the handler returned, from another thread.
        var signal = try testing.io.concurrent(signalCall, .{ conn, try encode(wfs.SignalWorkflowExecutionRequest{ .namespace = "fake" }, a) });
        try fake.pending_set.wait(testing.io);
        fake.respond(fake.pending.?, .{});
        try signal.await(testing.io);
    }
    try testing.expectEqual(fake.requests.load(.monotonic), fake.responses.load(.monotonic));
    try testing.expect(fake.requests.load(.monotonic) >= 6);
}

test "a gRPC override response whose message or header key is not valid UTF-8 fails the call with INTERNAL before sdk-core" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var fake: FakeService = .{};
    fake.override.ctx = &fake;
    {
        const conn = try connect(testing.allocator, testing.io, rt, .{
            .target_url = "http://127.0.0.1:1",
            .identity = "test@zig",
            .grpc_override = &fake.override,
        }, null);
        defer conn.deinit();

        // A failure message or a header key that is not UTF-8 becomes INTERNAL, with a fixed
        // message that doesn't echo the bytes.
        for ([_][]const u8{ "TerminateWorkflowExecution", "ResetStickyTaskQueue" }) |rpc| {
            var failure: ?RpcFailure = null;
            defer if (failure) |f| f.deinit(testing.allocator);
            try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, rpc, "", .{}, &failure));
            try testing.expectEqual(@as(u32, 13), failure.?.status_code);
            try testing.expect(std.mem.indexOf(u8, failure.?.message, "not valid UTF-8") != null);
            try testing.expect(std.unicode.utf8ValidateSlice(failure.?.message));
            try testing.expectEqualStrings("", failure.?.details);
        }

        // UTF-8 failure messages and header values of any bytes reach the caller as before.
        var failure: ?RpcFailure = null;
        defer if (failure) |f| f.deinit(testing.allocator);
        try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "RequestCancelWorkflowExecution", "", .{}, &failure));
        try testing.expectEqual(@as(u32, 9), failure.?.status_code);
        try testing.expectEqualStrings("grün", failure.?.message);

        // A success ignores its message, whatever its bytes.
        const ok = try conn.call(testing.allocator, testing.io, .workflow, "RespondQueryTaskCompleted", "", .{}, null);
        testing.allocator.free(ok);
    }
    try testing.expectEqual(fake.requests.load(.monotonic), fake.responses.load(.monotonic));
}

test "connection options pass a gRPC override to the core" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var core: CoreOptions = undefined;
    try core.init(testing.allocator, arena.allocator(), .{ .target_url = "http://localhost:7233", .identity = "id" }, null);
    try testing.expect(core.connection.grpc_override_callback == null);
    var fake: FakeService = .{};
    try core.init(testing.allocator, arena.allocator(), .{ .target_url = "http://localhost:7233", .identity = "id", .grpc_override = &fake.override }, null);
    try testing.expect(core.connection.grpc_override_callback == GrpcOverride.onRequest);
    try testing.expectEqual(@as(?*anyopaque, @ptrCast(&fake.override)), core.connection.grpc_override_callback_user_data);
}

test "Retry defaults are the core's default policy" {
    // deps/sdk-core/crates/client/src/retry.rs: RetryOptions::default().
    const r: Options.Retry = .{};
    try testing.expectEqual(@as(u64, 100), r.initial_interval_ms);
    try testing.expectEqual(@as(f64, 0.2), r.randomization_factor);
    try testing.expectEqual(@as(f64, 1.7), r.multiplier);
    try testing.expectEqual(@as(u64, 5_000), r.max_interval_ms);
    try testing.expectEqual(@as(u64, 10_000), r.max_elapsed_time_ms);
    try testing.expectEqual(@as(usize, 10), r.max_retries);
}

/// Answers GetSystemInfo, and the calls after it with `statuses` in turn (0 is success, with
/// `success` as the response; past the end, success), each failure's message naming the
/// attempt. Sets `answered` before responding to each.
const ScriptedService = struct {
    /// A ResetWorkflowExecutionResponse.
    const success = "\x0a\x05run-2";

    statuses: []const u32,
    calls: std.atomic.Value(u32) = .init(0),
    answered: std.Io.Event = .unset,
    override: GrpcOverride = .{ .handle = handle },

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *ScriptedService = @ptrCast(@alignCast(ctx.?));
        if (std.mem.eql(u8, req.rpc(), "GetSystemInfo")) return req.respond(testing.allocator, .{});
        const i = s.calls.fetchAdd(1, .acq_rel);
        const status = if (i < s.statuses.len) s.statuses[i] else 0;
        var buf: [32]u8 = undefined;
        const message = std.fmt.bufPrint(&buf, "attempt {d}", .{i + 1}) catch unreachable;
        // Set before responding so `handle` does not touch `s` after the caller can tear it down.
        s.answered.set(testing.io);
        req.respond(testing.allocator, .{ .status_code = status, .message = message, .proto = success });
    }

    fn connect(s: *ScriptedService, rt: Runtime, retry: Options.Retry) !Connection {
        s.override.ctx = s;
        return Connection.connect(testing.allocator, testing.io, rt, .{
            .target_url = "http://127.0.0.1:1",
            .identity = "test@zig",
            .grpc_override = &s.override,
            .retry = retry,
        }, null);
    }
};

/// Exact millisecond waits, three attempts in all, no time limit.
const fast_retry: Options.Retry = .{ .initial_interval_ms = 1, .randomization_factor = 0, .max_interval_ms = 2, .max_elapsed_time_ms = 0, .max_retries = 3 };

fn neverStop(_: u32, _: []const u8) bool {
    return false;
}

fn stopOnUnavailable(status_code: u32, _: []const u8) bool {
    return status_code == 14;
}

test "a call with a retry predicate is retried from Zig on retryable statuses the predicate lets through" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var s: ScriptedService = .{ .statuses = &.{ 14, 13 } };
    const conn = try s.connect(rt, fast_retry);
    defer conn.deinit();
    try testing.expectEqual(@as(u64, 3), conn.retry.max_retries);
    const resp = try conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .retry = true, .no_retry_on = neverStop }, null);
    defer testing.allocator.free(resp);
    try testing.expectEqualStrings(ScriptedService.success, resp);
    try testing.expectEqual(@as(u32, 3), s.calls.load(.acquire));
}

test "a call with a retry predicate returns at once the failure the predicate stops on, and is not retried by the core" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var s: ScriptedService = .{ .statuses = &.{ 14, 14, 14 } };
    const conn = try s.connect(rt, fast_retry);
    defer conn.deinit();
    var failure: ?RpcFailure = null;
    defer if (failure) |f| f.deinit(testing.allocator);
    try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .retry = true, .no_retry_on = stopOnUnavailable }, &failure));
    try testing.expectEqual(@as(u32, 1), s.calls.load(.acquire));
    try testing.expectEqual(@as(u32, 14), failure.?.status_code);
    try testing.expectEqualStrings("attempt 1", failure.?.message);
}

test "a call with a retry predicate is not retried after a status the core does not retry" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    // DEADLINE_EXCEEDED and CANCELLED; a RESOURCE_EXHAUSTED of a response too large.
    // Separate slots so a second iteration cannot overwrite `s` while the runtime is still live.
    const cases = [_][2]u32{ .{ 4, 4 }, .{ 1, 1 } };
    var services: [cases.len]ScriptedService = undefined;
    for (&cases, &services) |*statuses, *s| {
        s.* = .{ .statuses = statuses };
        const conn = try s.connect(rt, fast_retry);
        defer conn.deinit();
        try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .retry = true, .no_retry_on = neverStop }, null));
        try testing.expectEqual(@as(u32, 1), s.calls.load(.acquire));
    }
    try testing.expect(!retryable(8, "grpc: received message larger than max (5000 vs. 4000)"));
    try testing.expect(retryable(8, "namespace rate limit exceeded"));
    try testing.expect(!retryable(0, "transport error"));
}

test "a call with a retry predicate stops at the policy's attempt limit and returns the last failure" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var s: ScriptedService = .{ .statuses = &.{ 14, 14, 14, 14, 14 } };
    const conn = try s.connect(rt, fast_retry);
    defer conn.deinit();
    var failure: ?RpcFailure = null;
    defer if (failure) |f| f.deinit(testing.allocator);
    try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .retry = true, .no_retry_on = neverStop }, &failure));
    try testing.expectEqual(@as(u32, 3), s.calls.load(.acquire));
    try testing.expectEqualStrings("attempt 3", failure.?.message);
}

test "a call with a retry predicate stops when the next wait would pass the policy's time limit" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var s: ScriptedService = .{ .statuses = &.{ 14, 14 } };
    const conn = try s.connect(rt, .{ .initial_interval_ms = 60_000, .randomization_factor = 0, .max_interval_ms = 60_000, .max_elapsed_time_ms = 1_000, .max_retries = 0 });
    defer conn.deinit();
    try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .retry = true, .no_retry_on = neverStop }, null));
    try testing.expectEqual(@as(u32, 1), s.calls.load(.acquire));
}

test "a retry predicate is ignored without retry, and without one the core retries as before" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var s_no_retry: ScriptedService = .{ .statuses = &.{14} };
    {
        const conn = try s_no_retry.connect(rt, fast_retry);
        defer conn.deinit();
        try testing.expectError(error.RpcFailed, conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .no_retry_on = neverStop }, null));
        try testing.expectEqual(@as(u32, 1), s_no_retry.calls.load(.acquire));
    }
    var s_core_retry: ScriptedService = .{ .statuses = &.{14} };
    {
        const conn = try s_core_retry.connect(rt, fast_retry);
        defer conn.deinit();
        const resp = try conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .retry = true }, null);
        testing.allocator.free(resp);
        try testing.expectEqual(@as(u32, 2), s_core_retry.calls.load(.acquire));
    }
}

fn retriedCall(conn: Connection) CallError!void {
    const resp = try conn.call(testing.allocator, testing.io, .workflow, "ResetWorkflowExecution", "", .{ .retry = true, .no_retry_on = neverStop }, null);
    testing.allocator.free(resp);
}

test "canceling the calling task stops a call with a retry predicate while it waits to retry" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var s: ScriptedService = .{ .statuses = &.{ 14, 14 } };
    const conn = try s.connect(rt, .{ .initial_interval_ms = 600_000, .randomization_factor = 0, .max_interval_ms = 600_000, .max_elapsed_time_ms = 0, .max_retries = 0 });
    defer conn.deinit();
    var task = try testing.io.concurrent(retriedCall, .{conn});
    try s.answered.wait(testing.io);
    try testing.expectError(error.Canceled, task.cancel(testing.io));
    try testing.expectEqual(@as(u32, 1), s.calls.load(.acquire));
}

test "the wait before a retry grows by the multiplier up to the maximum, is jittered, and throttles RESOURCE_EXHAUSTED" {
    const ms = std.time.ns_per_ms;
    const r: Options.Retry = .{ .initial_interval_ms = 100, .randomization_factor = 0, .multiplier = 2, .max_interval_ms = 500 };
    const mid: [2]f64 = .{ 0.5, 0.5 };
    try testing.expectEqual(@as(u64, 100 * ms), nextDelay(r, 0, 0, false, mid));
    try testing.expectEqual(@as(u64, 200 * ms), nextDelay(r, 1, 0, false, mid));
    try testing.expectEqual(@as(u64, 400 * ms), nextDelay(r, 2, 0, false, mid));
    try testing.expectEqual(@as(u64, 500 * ms), nextDelay(r, 3, 0, false, mid));
    try testing.expectEqual(@as(u64, 500 * ms), nextDelay(r, 1000, 0, false, mid));

    // The factor spreads the wait over [1 - f, 1 + f] of the interval.
    var jit = r;
    jit.randomization_factor = 0.5;
    try testing.expectEqual(@as(u64, 50 * ms), nextDelay(jit, 0, 0, false, .{ 0, 0.5 }));
    try testing.expectEqual(@as(u64, 100 * ms), nextDelay(jit, 0, 0, false, mid));
    try testing.expectEqual(@as(u64, 0), nextDelay(.{ .initial_interval_ms = 100, .randomization_factor = 2 }, 0, 0, false, .{ 0, 0.5 }));

    // RESOURCE_EXHAUSTED waits at least the throttle interval: 1 s, doubling, up to 10 s.
    try testing.expectEqual(@as(u64, 1000 * ms), nextDelay(r, 0, 0, true, mid));
    try testing.expectEqual(@as(u64, 2000 * ms), nextDelay(r, 5, 1, true, mid));
    try testing.expectEqual(@as(u64, 10_000 * ms), nextDelay(r, 5, 9, true, mid));
    try testing.expectEqual(@as(u64, 800 * ms), nextDelay(r, 0, 0, true, .{ 0.5, 0 }));
    const slow: Options.Retry = .{ .initial_interval_ms = 30_000, .randomization_factor = 0, .max_interval_ms = 60_000 };
    try testing.expectEqual(@as(u64, 30_000 * ms), nextDelay(slow, 0, 0, true, mid));

    // Extreme policies don't overflow.
    try testing.expectEqual(@as(u64, std.math.maxInt(u64)), nextDelay(.{ .initial_interval_ms = std.math.maxInt(u64), .randomization_factor = 0, .max_interval_ms = std.math.maxInt(u64) }, 50, 0, false, mid));
    try testing.expectEqual(@as(u64, 5_000 * ms), nextDelay(.{ .initial_interval_ms = 0, .randomization_factor = 0, .multiplier = std.math.inf(f64) }, 3, 0, false, mid));
}
