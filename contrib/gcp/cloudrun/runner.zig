//! Google Cloud Run worker pool lifecycle runner.
//!
//! Configures Cloud Run shutdown defaults (`graceful_shutdown_period = 8s` inside
//! `shutdown_grace_period = 10s`), attaches `IdPlugin`, resolves optional Worker Deployment
//! versioning from `K_REVISION` or `CLOUD_RUN_REVISION`, handles `SIGTERM`/`SIGINT` (and
//! programmatic `StopHandle`), drains in-flight activity attempts and workflows, and runs
//! `shutdown_hooks` in registration order with the remaining shutdown grace budget.

const std = @import("std");
const temporal = @import("temporal");
const metadata_mod = @import("metadata.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// Experimental: may change or be removed without notice.
/// Cloud Run's default 10-second shutdown grace period between `SIGTERM` and `SIGKILL`.
pub const default_shutdown_grace_period: Io.Duration = .fromSeconds(10);

/// Experimental: may change or be removed without notice.
/// Default worker graceful shutdown period (8s), leaving ~2s headroom inside Cloud Run's
/// 10-second grace period for final teardown and `shutdown_hooks`.
pub const default_graceful_shutdown_period: Io.Duration = .fromSeconds(8);

/// Experimental: may change or be removed without notice.
/// Error set returned by a `Registrar`'s `register` callback.
pub const RegisterError = error{ OutOfMemory, AlreadyRegistered, ReservedActivityName, RegistrationFailed };

/// Experimental: may change or be removed without notice.
/// Error set returned by a `ShutdownHook`'s `run` callback.
pub const ShutdownHookError = error{ OutOfMemory, ShutdownHookFailed };

/// Experimental: may change or be removed without notice.
/// Error set returned by `Runner.init`.
pub const InitError = error{ OutOfMemory, InvalidOptions, InvalidConfig, RuntimeInitFailed, ConnectFailed };

/// Experimental: may change or be removed without notice.
/// Error set returned by `Runner.run`.
pub const RunError = temporal.worker.Worker.RunError || RegisterError || error{ShutdownHookFailed};

/// Experimental: may change or be removed without notice.
/// Callback registering workflows, activities, and Nexus services on the worker before polling.
pub const Registrar = struct {
    ptr: ?*anyopaque = null,
    register: *const fn (ptr: ?*anyopaque, w: *temporal.worker.Worker) RegisterError!void,
};

/// Experimental: may change or be removed without notice.
/// Context handed to each `ShutdownHook` after the worker has finished draining.
pub const ShutdownContext = struct {
    io: Io,
    allocator: Allocator,
    /// Remaining duration within `Options.shutdown_grace_period` after worker drain and prior
    /// hooks, clamped at `.zero`.
    remaining: Io.Duration,
};

/// Experimental: may change or be removed without notice.
/// Teardown hook executed in registration order after `Worker.run`/`runUntilSignal` returns.
pub const ShutdownHook = struct {
    name: []const u8 = "",
    ptr: ?*anyopaque = null,
    run: *const fn (ptr: ?*anyopaque, ctx: ShutdownContext) ShutdownHookError!void,
};

/// Experimental: may change or be removed without notice.
/// Thread-safe handle allowing tests and callers to trigger graceful worker shutdown
/// programmatically without sending process-wide signals.
pub const StopHandle = struct {
    lock: std.atomic.Mutex = .unlocked,
    stopped: bool = false,
    worker: ?*temporal.worker.Worker = null,
    stop_timestamp: ?Io.Timestamp = null,
    io: ?Io = null,

    /// Experimental: may change or be removed without notice.
    /// Creates a new un-triggered stop handle.
    pub fn init() StopHandle {
        return .{};
    }

    /// Experimental: may change or be removed without notice.
    /// Requests graceful shutdown of the attached worker, or marks the handle stopped so a
    /// subsequent `Runner.run` stops promptly without hanging. Safe to call from any thread
    /// and safe to call multiple times.
    pub fn stop(s: *StopHandle) void {
        s.acquire();
        defer s.lock.unlock();
        const first = !s.stopped;
        s.stopped = true;
        if (first) {
            if (s.io) |io| {
                s.stop_timestamp = Io.Clock.awake.now(io);
            }
        }
        if (s.worker) |w| {
            w.stop();
        }
    }

    fn acquire(s: *StopHandle) void {
        while (!s.lock.tryLock()) std.atomic.spinLoopHint();
    }

    fn attach(s: *StopHandle, io: Io, w: *temporal.worker.Worker) void {
        s.acquire();
        defer s.lock.unlock();
        s.io = io;
        s.worker = w;
        if (s.stopped) {
            if (s.stop_timestamp == null) {
                s.stop_timestamp = Io.Clock.awake.now(io);
            }
            w.stop();
        }
    }

    fn detach(s: *StopHandle) ?Io.Timestamp {
        s.acquire();
        defer s.lock.unlock();
        s.worker = null;
        s.io = null;
        return s.stop_timestamp;
    }
};

/// Experimental: may change or be removed without notice.
/// Configuration for `Runner.init`, `resolveWorkerOptions`, and `run`.
///
/// Ownership and lifetime:
/// - Copied or consumed during `Runner.init`: `task_queue`, `deployment_name`,
///   `deployment_version` strings (`deployment_name` and `build_id`), the `shutdown_hooks`
///   slice, and each hook's `name` are copied into `Runner`'s internal arena;
///   `identity_options` and `load_options` are read only during `Runner.init`.
/// - Borrowed: `client` (when non-null) and borrowed fields of `client_options` (when
///   `client` is null, per `temporal.client.Options`) must outlive `Runner` (remain valid
///   through `Runner.deinit()`). `stop_handle`, `registrar.ptr`, each `ShutdownHook.ptr`,
///   and all slices, strings, and pointers inside `worker_options` (`identity`, `build_id`,
///   `deployment` strings, `plugins` slice and plugin `ptr`s, `interceptors`,
///   `workflow_task_failure_errors`, `logger`, and custom `tuner` suppliers) are borrowed
///   and must remain valid through `Runner.run()` because `Worker.init` is deferred until
///   `Runner.run()`.
pub const Options = struct {
    /// Temporal task queue the worker polls. Must not be empty. Copied by `Runner.init`.
    task_queue: []const u8,
    /// Callback registering workflows, activities, and Nexus services on the worker.
    /// `registrar.ptr` is borrowed and must remain valid through `Runner.run()`.
    registrar: Registrar,
    /// Explicit Worker Deployment version. Mutually exclusive with `deployment_name` and
    /// `worker_options.deployment`. Strings are copied by `Runner.init`.
    deployment_version: ?temporal.deployment.Version = null,
    /// Worker Deployment name whose `build_id` is resolved from `K_REVISION` or
    /// `CLOUD_RUN_REVISION`. Mutually exclusive with `deployment_version` and
    /// `worker_options.deployment`. Copied by `Runner.init`.
    deployment_name: []const u8 = "",
    /// Default versioning behavior applied when `deployment_version` or `deployment_name` is set.
    default_versioning_behavior: temporal.workflow.VersioningBehavior = .pinned,
    /// Borrowed client to reuse without closing on `deinit`. Must outlive `Runner` (remain
    /// valid through `Runner.deinit()`). When null, `Runner.init` connects and owns a client.
    client: ?*temporal.client.Client = null,
    /// Explicit client options used when `client` is null instead of `load_options`.
    /// Borrowed fields (per `temporal.client.Options`) must outlive `Runner` (remain valid
    /// through `Runner.deinit()`).
    client_options: ?temporal.client.Options = null,
    /// Environment-config loading options used when both `client` and `client_options` are null.
    /// Read only during `Runner.init`.
    load_options: temporal.client.LoadOptions = .{},
    /// Base worker options forwarded to `temporal.worker.Worker.init` during `Runner.run()`.
    /// `Options.graceful_shutdown_period` always overrides
    /// `worker_options.graceful_shutdown_period`. Because `Worker.init` is deferred until
    /// `Runner.run()`, all slices, strings, and pointers inside `worker_options` (`identity`,
    /// `build_id`, `deployment` strings, `plugins` slice and plugin `ptr`s, `interceptors`,
    /// `workflow_task_failure_errors`, `logger`, and custom `tuner` suppliers) are borrowed
    /// and must remain valid through `Runner.run()`.
    worker_options: temporal.worker.Options = .{},
    /// Graceful drain period for in-flight activity attempts and Nexus operations. Always
    /// overrides `worker_options.graceful_shutdown_period` (a differing non-zero value there
    /// emits a warning). Must be non-negative and `<= shutdown_grace_period`.
    graceful_shutdown_period: Io.Duration = default_graceful_shutdown_period,
    /// Total Cloud Run shutdown grace budget covering worker drain and `shutdown_hooks`.
    /// Must be non-negative and `>= graceful_shutdown_period`.
    shutdown_grace_period: Io.Duration = default_shutdown_grace_period,
    /// Cloud Run environment and GCE metadata server lookup options. Read only during
    /// `Runner.init`.
    identity_options: metadata_mod.IdentityOptions = .{},
    /// When true (default), `SIGTERM`/`SIGINT` trigger graceful shutdown via `runUntilSignal`.
    handle_signals: bool = true,
    /// Optional handle for triggering graceful shutdown programmatically. Borrowed: must
    /// remain valid through `Runner.run()`.
    stop_handle: ?*StopHandle = null,
    /// Teardown hooks executed in registration order after `Worker.run`/`runUntilSignal`
    /// returns—whether after normal drain or a `Worker.RunError` (without masking that
    /// error). Hooks do not run if `Runner.init`, `Worker.init`, or `registrar` fails.
    /// The slice and each hook's `name` are copied by `Runner.init`; each hook's `ptr` is
    /// borrowed and must remain valid through `Runner.run()`.
    shutdown_hooks: []const ShutdownHook = &.{},
};

/// Experimental: may change or be removed without notice.
/// Cloud Run worker pool runner managing client connection, Cloud Run identity metadata,
/// graceful signal/handle-driven shutdown, and ordered teardown hooks.
pub const Runner = struct {
    gpa: Allocator,
    io: Io,
    id_plugin: metadata_mod.IdPlugin,
    options_arena: std.heap.ArenaAllocator,
    client: *temporal.client.Client,
    owned_client: bool,
    task_queue: []const u8,
    registrar: Registrar,
    worker_options: temporal.worker.Options,
    shutdown_grace_period: Io.Duration,
    handle_signals: bool,
    stop_handle: ?*StopHandle,
    shutdown_hooks: []const ShutdownHook,

    /// Experimental: may change or be removed without notice.
    /// Resolves Cloud Run metadata, validates options, and connects a client (when
    /// `options.client` is null) with `IdPlugin` attached. See `Options` for which fields are
    /// copied and which are borrowed. Release with `deinit`.
    pub fn init(gpa: Allocator, io: Io, options: Options) InitError!Runner {
        var id_plugin = try metadata_mod.IdPlugin.init(gpa, io, options.identity_options);
        errdefer id_plugin.deinit();

        const meta = id_plugin.metadata();

        var options_arena: std.heap.ArenaAllocator = .init(gpa);
        errdefer options_arena.deinit();
        const arena = options_arena.allocator();

        var worker_opts = try resolveWorkerOptions(arena, options, meta);
        const task_queue = try arena.dupe(u8, options.task_queue);
        const shutdown_hooks = try dupeShutdownHooks(arena, options.shutdown_hooks);

        const owned_client = options.client == null;
        const client_ptr: *temporal.client.Client = if (options.client) |borrowed| blk: {
            if (!hasPluginName(borrowed.plugins, metadata_mod.id_plugin_name) and
                !hasPluginName(worker_opts.plugins, metadata_mod.id_plugin_name))
            {
                worker_opts.plugins = try appendPlugin(arena, worker_opts.plugins, id_plugin.plugin());
            }
            break :blk borrowed;
        } else blk: {
            io.checkCancel() catch {
                // `init` cannot return Canceled: keep the request for the caller's next
                // cancelation point and skip connecting.
                io.recancel();
                return error.ConnectFailed;
            };

            // `Client` borrows slices and state that `loadOptions` and its `ConfigExtension`s
            // store in `Options` (e.g. `codecs`, `interceptors`, `propagators`), so they must
            // live in `options_arena` until `deinit` closes the client.
            var client_opts = if (options.client_options) |explicit|
                explicit
            else
                try temporal.client.loadOptions(arena, options.load_options);

            if (!hasPluginName(client_opts.plugins, metadata_mod.id_plugin_name)) {
                client_opts.plugins = try appendPlugin(arena, client_opts.plugins, id_plugin.plugin());
            }

            const ptr = try gpa.create(temporal.client.Client);
            errdefer gpa.destroy(ptr);

            ptr.* = temporal.client.Client.connect(gpa, io, client_opts) catch |err| return switch (err) {
                error.OutOfMemory => error.OutOfMemory,
                error.InvalidOptions => error.InvalidOptions,
                error.RuntimeInitFailed => error.RuntimeInitFailed,
                error.ConnectFailed => error.ConnectFailed,
                error.Canceled => {
                    // `init` cannot return Canceled: keep the request for the caller's next
                    // cancelation point.
                    io.recancel();
                    return error.ConnectFailed;
                },
            };
            errdefer ptr.close();

            if (options.worker_options.identity.len == 0) {
                if (client_opts.identity.len > 0 or (meta.identity.len > 0 and !std.mem.eql(u8, ptr.identity, meta.identity))) {
                    worker_opts.identity = try arena.dupe(u8, ptr.identity);
                }
            }
            break :blk ptr;
        };

        return .{
            .gpa = gpa,
            .io = io,
            .id_plugin = id_plugin,
            .options_arena = options_arena,
            .client = client_ptr,
            .owned_client = owned_client,
            .task_queue = task_queue,
            .registrar = options.registrar,
            .worker_options = worker_opts,
            .shutdown_grace_period = options.shutdown_grace_period,
            .handle_signals = options.handle_signals,
            .stop_handle = options.stop_handle,
            .shutdown_hooks = shutdown_hooks,
        };
    }

    /// Experimental: may change or be removed without notice.
    /// Closes the owned client (when `Runner.init` created one) and releases all owned
    /// memory. A borrowed client passed in `Options.client` is not closed.
    pub fn deinit(r: *Runner) void {
        if (r.owned_client) {
            r.client.close();
            r.gpa.destroy(r.client);
        }
        r.id_plugin.deinit();
        r.options_arena.deinit();
        r.* = undefined;
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the resolved Cloud Run metadata. Slices remain valid until `deinit`.
    pub fn metadata(r: *const Runner) metadata_mod.Metadata {
        return r.id_plugin.metadata();
    }

    /// Experimental: may change or be removed without notice.
    /// Creates the Temporal worker, invokes `registrar`, runs the worker until signal or
    /// `StopHandle.stop()`, logs any fatal worker error cleanly, and runs `shutdown_hooks` in
    /// registration order with the remaining shutdown grace budget after
    /// `Worker.run`/`runUntilSignal` returns—whether after normal drain or a
    /// `Worker.RunError` (without masking that error). `shutdown_hooks` do not run if
    /// `Runner.init`, `Worker.init`, or `registrar` fails.
    pub fn run(r: *Runner) RunError!void {
        // Declared before `w` so the observer outlives `defer w.deinit()`.
        var observer: ShutdownObserver = .{
            .io = r.io,
            .inner = .std_log,
        };

        var w = try temporal.worker.Worker.init(r.gpa, r.io, r.client, r.task_queue, r.worker_options);
        defer w.deinit();

        const inner_sink = w.options.logger orelse r.client.logger;
        observer.inner = inner_sink;
        w.options.logger = observer.sink();

        const inner_logger: temporal.log.Logger = .{ .sink = inner_sink };

        r.registrar.register(r.registrar.ptr, &w) catch |err| {
            inner_logger.print(.warn, "cloudrun worker registration on task queue {f} failed: {t}", .{
                temporal.log.escaped(r.task_queue),
                err,
            });
            return err;
        };

        if (r.stop_handle) |handle| handle.attach(r.io, &w);
        const worker_result = if (r.handle_signals) w.runUntilSignal() else w.run();
        const handle_stop_ts = if (r.stop_handle) |handle| handle.detach() else null;

        const shutdown_start = earliestTimestamp(handle_stop_ts, observer.stopTimestamp()) orelse Io.Clock.awake.now(r.io);

        const worker_err: ?temporal.worker.Worker.RunError = if (worker_result) |_| null else |err| blk: {
            logWorkerRunError(inner_logger, r.task_queue, err, w.fatalMessage());
            break :blk err;
        };

        var hook_failed = false;
        for (r.shutdown_hooks, 0..) |hook, i| {
            const remaining = remainingGracePeriod(r.io, shutdown_start, r.shutdown_grace_period);
            hook.run(hook.ptr, .{
                .io = r.io,
                .allocator = r.gpa,
                .remaining = remaining,
            }) catch |err| {
                hook_failed = true;
                if (hook.name.len > 0) {
                    inner_logger.print(.warn, "cloudrun worker shutdown hook \"{f}\" (index {d}) failed: {t}", .{
                        temporal.log.escaped(hook.name),
                        i,
                        err,
                    });
                } else {
                    inner_logger.print(.warn, "cloudrun worker shutdown hook at index {d} failed: {t}", .{
                        i,
                        err,
                    });
                }
            };
        }

        if (worker_err) |err| return err;
        if (hook_failed) return error.ShutdownHookFailed;
    }
};

/// Experimental: may change or be removed without notice.
/// Validates Cloud Run options and produces the resolved `temporal.worker.Options`, applying
/// `Options.graceful_shutdown_period` (always overriding `worker_options.graceful_shutdown_period`
/// with a warning if a differing non-zero value was supplied), optional Worker Deployment
/// versioning (`deployment_version` or `deployment_name` + `meta.revision` from `K_REVISION`
/// or `CLOUD_RUN_REVISION`), and default worker identity from an explicit client identity
/// (`options.client` or `options.client_options`) or `meta.identity` when unset.
pub fn resolveWorkerOptions(
    arena: Allocator,
    options: Options,
    meta: metadata_mod.Metadata,
) error{ OutOfMemory, InvalidOptions }!temporal.worker.Options {
    const sink: temporal.log.Sink = options.worker_options.logger orelse
        (if (options.client) |c| c.logger else if (options.client_options) |co| co.logger orelse .std_log else .std_log);
    const logger: temporal.log.Logger = .{ .sink = sink };

    if (options.task_queue.len == 0) {
        logger.print(.warn, "cloudrun options invalid: Options.task_queue must not be empty", .{});
        return error.InvalidOptions;
    }
    if (options.graceful_shutdown_period.nanoseconds < 0) {
        logger.print(.warn, "cloudrun options invalid: Options.graceful_shutdown_period must not be negative (got {f})", .{options.graceful_shutdown_period});
        return error.InvalidOptions;
    }
    if (options.shutdown_grace_period.nanoseconds < 0) {
        logger.print(.warn, "cloudrun options invalid: Options.shutdown_grace_period must not be negative (got {f})", .{options.shutdown_grace_period});
        return error.InvalidOptions;
    }
    if (options.graceful_shutdown_period.nanoseconds > options.shutdown_grace_period.nanoseconds) {
        logger.print(.warn, "cloudrun options invalid: Options.graceful_shutdown_period ({f}) exceeds Options.shutdown_grace_period ({f})", .{
            options.graceful_shutdown_period,
            options.shutdown_grace_period,
        });
        return error.InvalidOptions;
    }

    const has_version = options.deployment_version != null;
    const has_name = options.deployment_name.len > 0;
    const has_worker_deployment = options.worker_options.deployment != null;

    if (has_version and has_worker_deployment) {
        logger.print(.warn, "cloudrun options invalid: Options.deployment_version and Options.worker_options.deployment cannot both be set", .{});
        return error.InvalidOptions;
    }
    if (has_version and has_name) {
        logger.print(.warn, "cloudrun options invalid: Options.deployment_version and Options.deployment_name cannot both be set", .{});
        return error.InvalidOptions;
    }
    if (has_name and has_worker_deployment) {
        logger.print(.warn, "cloudrun options invalid: Options.deployment_name and Options.worker_options.deployment cannot both be set", .{});
        return error.InvalidOptions;
    }
    if (options.deployment_version) |dv| {
        if (dv.deployment_name.len == 0 or dv.build_id.len == 0) {
            logger.print(.warn, "cloudrun options invalid: Options.deployment_version requires non-empty deployment_name and build_id", .{});
            return error.InvalidOptions;
        }
    } else if (has_name and meta.revision.len == 0) {
        logger.print(.warn, "cloudrun options invalid: Options.deployment_name \"{f}\" requires K_REVISION or CLOUD_RUN_REVISION to resolve build_id (or set Options.deployment_version explicitly)", .{
            temporal.log.escaped(options.deployment_name),
        });
        return error.InvalidOptions;
    }

    var worker_opts = options.worker_options;
    if (worker_opts.graceful_shutdown_period.nanoseconds != 0 and
        worker_opts.graceful_shutdown_period.nanoseconds != options.graceful_shutdown_period.nanoseconds)
    {
        logger.print(
            .warn,
            "cloudrun options: worker_options.graceful_shutdown_period ({f}) is overridden by Options.graceful_shutdown_period ({f}); set Options.graceful_shutdown_period instead",
            .{ worker_opts.graceful_shutdown_period, options.graceful_shutdown_period },
        );
    }
    worker_opts.graceful_shutdown_period = options.graceful_shutdown_period;

    if (worker_opts.identity.len == 0) {
        const client_identity = if (options.client) |borrowed|
            if (!isDefaultClientIdentity(borrowed.identity)) borrowed.identity else ""
        else if (options.client_options) |co|
            co.identity
        else
            "";
        if (client_identity.len > 0) {
            worker_opts.identity = try arena.dupe(u8, client_identity);
        } else if (meta.identity.len > 0) {
            worker_opts.identity = try arena.dupe(u8, meta.identity);
        }
    }

    if (options.deployment_version) |dv| {
        worker_opts.deployment = .{
            .deployment_name = try arena.dupe(u8, dv.deployment_name),
            .build_id = try arena.dupe(u8, dv.build_id),
            .use_worker_versioning = true,
            .default_versioning_behavior = options.default_versioning_behavior,
        };
    } else if (has_name) {
        worker_opts.deployment = .{
            .deployment_name = try arena.dupe(u8, options.deployment_name),
            .build_id = try arena.dupe(u8, meta.revision),
            .use_worker_versioning = true,
            .default_versioning_behavior = options.default_versioning_behavior,
        };
    }

    return worker_opts;
}

/// Experimental: may change or be removed without notice.
/// Convenience function that initializes a `Runner`, runs it until shutdown, and releases all
/// resources.
pub fn run(gpa: Allocator, io: Io, options: Options) (InitError || RunError)!void {
    var runner = try Runner.init(gpa, io, options);
    defer runner.deinit();
    try runner.run();
}

/// Experimental: may change or be removed without notice.
/// Logs an actionable message for a `Worker.RunError`, including the task queue and
/// `Worker.fatalMessage()` when available.
pub fn logWorkerRunError(
    logger: temporal.log.Logger,
    task_queue: []const u8,
    err: temporal.worker.Worker.RunError,
    fatal_message: ?[]const u8,
) void {
    const level: temporal.log.Level = switch (err) {
        error.NothingRegistered, error.InvalidOptions, error.ConnectFailed => .warn,
        else => .err,
    };
    if (fatal_message) |msg| {
        logger.print(level, "cloudrun worker on task queue {f} exited with {t}: {f}", .{
            temporal.log.escaped(task_queue),
            err,
            temporal.log.escaped(msg),
        });
    } else {
        logger.print(level, "cloudrun worker on task queue {f} exited with {t}", .{
            temporal.log.escaped(task_queue),
            err,
        });
    }
}

/// Delegating log sink that observes when `Worker.runUntilSignal` records a stop signal so
/// the runner can measure drain time accurately against `shutdown_grace_period`.
/// Coupled to `SignalWatcher.logStopSignal`'s `"Worker received a stop signal, shutting down"`
/// message in `src/worker.zig` because `Worker` exposes no stop-time hook and `src/**` is out
/// of scope here; the `SIGTERM` drain tests in `runner_test.zig` guard against message drift.
const ShutdownObserver = struct {
    io: Io,
    inner: temporal.log.Sink,
    lock: std.atomic.Mutex = .unlocked,
    stop_ts: ?Io.Timestamp = null,

    fn sink(o: *ShutdownObserver) temporal.log.Sink {
        return .{ .ptr = o, .vtable = &.{ .log = onLog } };
    }

    fn stopTimestamp(o: *ShutdownObserver) ?Io.Timestamp {
        while (!o.lock.tryLock()) std.atomic.spinLoopHint();
        defer o.lock.unlock();
        return o.stop_ts;
    }

    fn onLog(ptr: ?*anyopaque, level: temporal.log.Level, message: []const u8, fields: []const temporal.log.Field) void {
        const o: *ShutdownObserver = @ptrCast(@alignCast(ptr.?));
        if (level == .info and std.mem.eql(u8, message, "Worker received a stop signal, shutting down")) {
            while (!o.lock.tryLock()) std.atomic.spinLoopHint();
            if (o.stop_ts == null) {
                o.stop_ts = Io.Clock.awake.now(o.io);
            }
            o.lock.unlock();
        }
        o.inner.log(level, message, fields);
    }
};

fn earliestTimestamp(a: ?Io.Timestamp, b: ?Io.Timestamp) ?Io.Timestamp {
    if (a) |ta| {
        if (b) |tb| {
            return if (ta.nanoseconds <= tb.nanoseconds) ta else tb;
        }
        return ta;
    }
    return b;
}

fn remainingGracePeriod(io: Io, shutdown_start: Io.Timestamp, grace_period: Io.Duration) Io.Duration {
    const now = Io.Clock.awake.now(io);
    const elapsed_ns = @max(@as(i96, 0), shutdown_start.durationTo(now).nanoseconds);
    const remaining_ns = grace_period.nanoseconds - elapsed_ns;
    return if (remaining_ns <= 0) .zero else .fromNanoseconds(remaining_ns);
}

fn isDefaultClientIdentity(identity: []const u8) bool {
    var host_buf: [std.posix.HOST_NAME_MAX]u8 = undefined;
    const host = std.posix.gethostname(&host_buf) catch "unknown-host";
    var id_buf: [32 + 1 + std.posix.HOST_NAME_MAX]u8 = undefined;
    const default_id = std.mem.print(&id_buf, "{d}@{s}", .{ std.c.getpid(), host }) catch return false;
    return std.mem.eql(u8, identity, default_id);
}

fn hasPluginName(plugins: []const temporal.Plugin, name: []const u8) bool {
    for (plugins) |p| {
        if (std.mem.eql(u8, p.name, name)) return true;
    }
    return false;
}

fn appendPlugin(arena: Allocator, existing: []const temporal.Plugin, extra: temporal.Plugin) error{OutOfMemory}![]const temporal.Plugin {
    const out = try arena.alloc(temporal.Plugin, existing.len + 1);
    @memcpy(out[0..existing.len], existing);
    out[existing.len] = extra;
    return out;
}

fn dupeShutdownHooks(arena: Allocator, hooks: []const ShutdownHook) error{OutOfMemory}![]const ShutdownHook {
    if (hooks.len == 0) return &.{};
    const out = try arena.alloc(ShutdownHook, hooks.len);
    for (hooks, out) |h, *dst| {
        dst.* = .{
            .name = if (h.name.len > 0) try arena.dupe(u8, h.name) else "",
            .ptr = h.ptr,
            .run = h.run,
        };
    }
    return out;
}
