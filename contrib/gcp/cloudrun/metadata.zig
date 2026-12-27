//! Google Cloud Run environment metadata and worker identity plugin (`IdPlugin`).
//!
//! Reads Cloud Run environment variables (`K_SERVICE`, `K_REVISION`, `CLOUD_RUN_REVISION`,
//! `K_CONFIGURATION`, `CLOUD_RUN_WORKER_POOL`, `CLOUD_RUN_EXECUTION`,
//! `CLOUD_RUN_TASK_INDEX`), optionally queries the GCE metadata server
//! (`Metadata-Flavor: Google`) with a bounded timeout, and formats a default Temporal
//! client/worker identity without overriding caller-supplied values.

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

const log = std.log.scoped(.temporal_gcp_cloudrun);

/// Experimental: may change or be removed without notice.
/// Default GCE metadata server endpoint for the Cloud Run container instance ID.
pub const default_metadata_url = "http://metadata.google.internal/computeMetadata/v1/instance/id";

/// Experimental: may change or be removed without notice.
/// Name under which `IdPlugin` registers with Temporal clients and workers.
pub const id_plugin_name = "temporal.gcp.cloudrun.id";

/// Maximum metadata response body accepted from the GCE metadata endpoint.
const max_metadata_body_bytes: usize = 4096;

/// Upper bound on timeout duration to avoid clock addition overflow.
const max_timeout: Io.Duration = .fromSeconds(std.math.maxInt(i64));

/// Experimental: may change or be removed without notice.
/// Cloud Run runtime metadata resolved from environment variables and optionally the GCE
/// metadata server. Slices are borrowed from the arena passed to `resolveMetadata` or from
/// the owning `IdPlugin`.
pub const Metadata = struct {
    instance_id: []const u8 = "",
    revision: []const u8 = "",
    service: []const u8 = "",
    worker_pool: []const u8 = "",
    configuration: []const u8 = "",
    execution: []const u8 = "",
    task_index: []const u8 = "",
    identity: []const u8 = "",
};

/// Experimental: may change or be removed without notice.
/// Options for `resolveMetadata` and `IdPlugin.init`.
pub const IdentityOptions = struct {
    /// Environment map to read instead of the process environment. Null reads the process
    /// environment.
    env: ?*const std.process.Environ.Map = null,
    /// Whether to query the GCE metadata server for the instance ID. Null (default) queries
    /// only when Cloud Run markers (`K_REVISION`, `CLOUD_RUN_REVISION`, or
    /// `CLOUD_RUN_WORKER_POOL`) are present.
    query_metadata_server: ?bool = null,
    /// Metadata server URL to query with `Metadata-Flavor: Google`. Injectable for testing.
    metadata_url: []const u8 = default_metadata_url,
    /// Timeout bounding the metadata server HTTP request. Non-positive skips the query.
    ///
    /// On glibc targets, DNS resolution for a hostname `metadata_url` (including
    /// `default_metadata_url`'s `metadata.google.internal`) uses blocking `getaddrinfo` in
    /// Zig's `std.Io.Threaded` and may exceed `metadata_timeout` until the resolver returns.
    /// Supply an IP-literal `metadata_url` (such as
    /// `http://169.254.169.254/computeMetadata/v1/instance/id`) to avoid DNS lookup.
    metadata_timeout: Io.Duration = .fromSeconds(2),
};

/// Experimental: may change or be removed without notice.
/// Temporal plugin that populates empty client and worker `identity` fields with resolved
/// Cloud Run metadata without clobbering caller-specified identities.
pub const IdPlugin = struct {
    state: *State,

    const State = struct {
        gpa: Allocator,
        arena: std.heap.ArenaAllocator,
        meta: Metadata,
    };

    /// Experimental: may change or be removed without notice.
    /// Resolves Cloud Run metadata and creates an `IdPlugin`. The returned value holds a
    /// heap-allocated state pointer, so moving it by value does not invalidate `plugin()`.
    pub fn init(gpa: Allocator, io: Io, options: IdentityOptions) error{OutOfMemory}!IdPlugin {
        const state = try gpa.create(State);
        errdefer gpa.destroy(state);
        state.* = .{
            .gpa = gpa,
            .arena = .init(gpa),
            .meta = .{},
        };
        errdefer state.arena.deinit();
        state.meta = try resolveMetadataWithScratch(gpa, state.arena.allocator(), io, options);
        return .{ .state = state };
    }

    /// Experimental: may change or be removed without notice.
    /// Releases all memory owned by the plugin. Call after every client and worker using the
    /// plugin has been closed or deinited.
    pub fn deinit(p: *IdPlugin) void {
        const state = p.state;
        const gpa = state.gpa;
        state.arena.deinit();
        gpa.destroy(state);
        p.* = undefined;
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the resolved Cloud Run metadata. Slices remain valid until `deinit`.
    pub fn metadata(p: *const IdPlugin) Metadata {
        return p.state.meta;
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the `temporal.Plugin` value to attach to `client.Options.plugins` or
    /// `worker.Options.plugins`. Valid until `deinit`.
    pub fn plugin(p: *IdPlugin) temporal.Plugin {
        return .{
            .name = id_plugin_name,
            .version = temporal.version,
            .ptr = p.state,
            .configureClient = configureClient,
            .configureWorker = configureWorker,
        };
    }

    fn configureClient(ptr: ?*anyopaque, arena: Allocator, options: *temporal.client.Options) temporal.Plugin.ConfigureError!void {
        const state: *const State = @ptrCast(@alignCast(ptr.?));
        if (options.identity.len == 0 and state.meta.identity.len > 0) {
            options.identity = try arena.dupe(u8, state.meta.identity);
        }
    }

    fn configureWorker(ptr: ?*anyopaque, arena: Allocator, _: []const u8, options: *temporal.worker.Options) temporal.Plugin.ConfigureError!void {
        const state: *const State = @ptrCast(@alignCast(ptr.?));
        if (options.identity.len == 0 and state.meta.identity.len > 0) {
            options.identity = try arena.dupe(u8, state.meta.identity);
        }
    }
};

/// Experimental: may change or be removed without notice.
/// Resolves Cloud Run metadata from environment variables and optionally the GCE metadata
/// server. Allocated slices live in `arena`. Network, timeout, or non-200 metadata server
/// failures fall back cleanly with an empty `instance_id`.
pub fn resolveMetadata(arena: Allocator, io: Io, options: IdentityOptions) error{OutOfMemory}!Metadata {
    return resolveMetadataWithScratch(arena, arena, io, options);
}

fn resolveMetadataWithScratch(scratch: Allocator, arena: Allocator, io: Io, options: IdentityOptions) error{OutOfMemory}!Metadata {
    const env: temporal.client.ConfigEnv = .{ .map = options.env };

    const service = try dupeEnv(arena, env, "K_SERVICE");
    const k_revision = try dupeEnv(arena, env, "K_REVISION");
    const revision = if (k_revision.len > 0) k_revision else try dupeEnv(arena, env, "CLOUD_RUN_REVISION");
    const configuration = try dupeEnv(arena, env, "K_CONFIGURATION");
    const worker_pool = try dupeEnv(arena, env, "CLOUD_RUN_WORKER_POOL");
    const execution = try dupeEnv(arena, env, "CLOUD_RUN_EXECUTION");
    const task_index = try dupeEnv(arena, env, "CLOUD_RUN_TASK_INDEX");

    const should_query = options.query_metadata_server orelse (revision.len > 0 or worker_pool.len > 0);
    const instance_id: []const u8 = if (should_query)
        try fetchMetadataInstanceId(scratch, arena, io, options.metadata_url, options.metadata_timeout)
    else
        "";

    const identity = try formatIdentity(arena, .{
        .instance_id = instance_id,
        .revision = revision,
        .service = service,
        .worker_pool = worker_pool,
        .execution = execution,
        .task_index = task_index,
    });

    return .{
        .instance_id = instance_id,
        .revision = revision,
        .service = service,
        .worker_pool = worker_pool,
        .configuration = configuration,
        .execution = execution,
        .task_index = task_index,
        .identity = identity,
    };
}

fn dupeEnv(arena: Allocator, env: temporal.client.ConfigEnv, name: []const u8) error{OutOfMemory}![]const u8 {
    const value = env.get(name) orelse return "";
    if (value.len == 0) return "";
    return arena.dupe(u8, value);
}

const IdentityParts = struct {
    instance_id: []const u8,
    revision: []const u8,
    service: []const u8,
    worker_pool: []const u8,
    execution: []const u8,
    task_index: []const u8,
};

fn formatIdentity(arena: Allocator, parts: IdentityParts) error{OutOfMemory}![]const u8 {
    if (parts.instance_id.len > 0) {
        if (parts.revision.len > 0) return arena.print("{s}@{s}", .{ parts.instance_id, parts.revision });
        if (parts.worker_pool.len > 0) return arena.print("{s}@{s}", .{ parts.instance_id, parts.worker_pool });
        if (parts.service.len > 0) return arena.print("{s}@{s}", .{ parts.instance_id, parts.service });
        if (parts.execution.len > 0) {
            if (parts.task_index.len > 0) {
                return arena.print("{s}@{s}-{s}", .{ parts.instance_id, parts.execution, parts.task_index });
            }
            return arena.print("{s}@{s}", .{ parts.instance_id, parts.execution });
        }
        return arena.dupe(u8, parts.instance_id);
    }

    if (parts.revision.len > 0) {
        if (parts.worker_pool.len > 0) return arena.print("{s}@{s}", .{ parts.worker_pool, parts.revision });
        if (parts.service.len > 0) return arena.print("{s}@{s}", .{ parts.service, parts.revision });
        return arena.dupe(u8, parts.revision);
    }

    if (parts.worker_pool.len > 0) return arena.dupe(u8, parts.worker_pool);
    if (parts.service.len > 0) return arena.dupe(u8, parts.service);
    if (parts.execution.len > 0) {
        if (parts.task_index.len > 0) {
            return arena.print("{s}-{s}", .{ parts.execution, parts.task_index });
        }
        return arena.dupe(u8, parts.execution);
    }
    return "";
}

/// Blocks `std.Io` cancellation around backing allocator calls so a Debug allocator waiting on
/// debug info cannot swallow a timeout cancellation intended for the HTTP exchange.
const CancelBlockingAllocator = struct {
    io: Io,
    backing: Allocator,

    fn allocator(self: *CancelBlockingAllocator) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };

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

const FetchResult = union(enum) {
    ok: []u8,
    failed: []const u8,
    oom,
};

const FetchJob = struct {
    io: Io,
    scratch: Allocator,
    uri: std.Uri,
    done: Io.Event = .unset,
    gave_up: std.atomic.Value(bool) = .init(false),
    result: FetchResult = .{ .failed = "canceled" },

    fn run(job: *FetchJob) void {
        defer job.done.set(job.io);
        job.result = job.execute();
    }

    fn execute(job: *FetchJob) FetchResult {
        var blocking: CancelBlockingAllocator = .{ .io = job.io, .backing = job.scratch };
        const alloc = blocking.allocator();

        var client: http.Client = .{ .allocator = alloc, .io = job.io };
        defer client.deinit();

        var request = client.request(.GET, job.uri, .{
            .redirect_behavior = .unhandled,
            .headers = .{ .accept_encoding = .omit },
            .extra_headers = &.{
                .{ .name = "Metadata-Flavor", .value = "Google" },
            },
        }) catch |err| {
            if (err == error.OutOfMemory) return .oom;
            if (job.gave_up.load(.acquire)) return .{ .failed = "timeout" };
            return .{ .failed = @errorName(err) };
        };
        defer request.deinit();

        if (job.gave_up.load(.acquire)) {
            if (request.connection) |c| c.closing = true;
            return .{ .failed = "timeout" };
        }

        request.sendBodiless() catch |err| {
            if (request.connection) |c| c.closing = true;
            return .{ .failed = @errorName(err) };
        };

        var response = request.receiveHead(&.{}) catch |err| {
            if (request.connection) |c| c.closing = true;
            return .{ .failed = @errorName(err) };
        };

        if (response.head.status != .ok) {
            if (request.connection) |c| c.closing = true;
            return .{ .failed = "non-200 status" };
        }
        if (response.head.content_encoding != .identity) {
            if (request.connection) |c| c.closing = true;
            return .{ .failed = "unsupported content-encoding" };
        }

        var transfer_buffer: [1024]u8 = undefined;
        const reader = response.reader(&transfer_buffer);
        const raw = reader.allocRemaining(alloc, .limited(max_metadata_body_bytes)) catch |err| {
            if (request.connection) |c| c.closing = true;
            if (err == error.OutOfMemory) return .oom;
            return .{ .failed = @errorName(err) };
        };
        if (request.connection) |c| c.closing = true;
        return .{ .ok = raw };
    }
};

fn fetchMetadataInstanceId(
    scratch: Allocator,
    arena: Allocator,
    io: Io,
    metadata_url: []const u8,
    timeout: Io.Duration,
) error{OutOfMemory}![]const u8 {
    if (metadata_url.len == 0 or timeout.nanoseconds <= 0) return "";

    const uri = std.Uri.parse(metadata_url) catch |err| {
        log.warn("cloudrun metadata query skipped: invalid metadata_url ({t})", .{err});
        return "";
    };
    if (!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) {
        log.warn("cloudrun metadata query skipped: metadata_url scheme must be http or https", .{});
        return "";
    }
    var host_buf: [Io.net.HostName.max_len]u8 = undefined;
    _ = Io.net.HostName.fromUri(uri, &host_buf) catch |err| {
        log.warn("cloudrun metadata query skipped: invalid metadata_url host ({t})", .{err});
        return "";
    };

    const clamped_timeout: Io.Duration = .fromNanoseconds(@min(timeout.nanoseconds, max_timeout.nanoseconds));
    var job: FetchJob = .{
        .io = io,
        .scratch = scratch,
        .uri = uri,
    };

    const prev = io.swapCancelProtection(.blocked);
    const started = io.concurrent(FetchJob.run, .{&job});
    _ = io.swapCancelProtection(prev);

    var future = started catch |err| {
        log.warn("cloudrun metadata query skipped: could not start concurrent task ({t})", .{err});
        return "";
    };

    var timed_out = false;
    job.done.waitTimeout(io, .{ .duration = .{ .raw = clamped_timeout, .clock = .awake } }) catch |err| {
        job.gave_up.store(true, .release);
        future.cancel(io);
        timed_out = true;
        switch (err) {
            error.Timeout => log.debug("cloudrun metadata query timed out after {f}; falling back to environment metadata", .{clamped_timeout}),
            error.Canceled => {
                // `resolveMetadata` cannot return Canceled: keep the request for the caller's
                // next cancelation point now that `future.cancel(io)` has completed.
                io.recancel();
            },
        }
    };
    if (!timed_out) future.await(io);

    switch (job.result) {
        .ok => |raw| {
            defer scratch.free(raw);
            const trimmed = std.mem.trim(u8, raw, " \t\r\n");
            if (trimmed.len == 0 or !isValidMetadataText(trimmed)) {
                log.debug("cloudrun metadata server returned empty or invalid instance ID; falling back", .{});
                return "";
            }
            return arena.dupe(u8, trimmed);
        },
        .failed => |reason| {
            if (!timed_out) {
                log.debug("cloudrun metadata query failed ({s}); falling back to environment metadata", .{reason});
            }
            return "";
        },
        .oom => return error.OutOfMemory,
    }
}

fn isValidMetadataText(text: []const u8) bool {
    if (!std.unicode.utf8ValidateSlice(text)) return false;
    for (text) |c| {
        if (c < 0x20 or c == 0x7f) return false;
    }
    return true;
}
