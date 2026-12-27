//! Serverless worker lifecycle management (`Handler`, `runInvocation`, and `runRuntime`).
//!
//! `Handler` keeps a single reusable `temporal.client.Client` across warm Lambda invocations and
//! creates a fresh `temporal.worker.Worker` per invocation (since `Worker.stop` permanently marks
//! a worker stopped).

const std = @import("std");
const temporal = @import("temporal");
const options_mod = @import("options.zig");
const idle_mod = @import("idle.zig");
const runtime_mod = @import("runtime.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const Options = options_mod.Options;
const Invocation = options_mod.Invocation;
const InvocationResult = options_mod.InvocationResult;
const StopReason = options_mod.StopReason;
const Registrar = options_mod.Registrar;
const ShutdownHook = options_mod.ShutdownHook;
const InitError = options_mod.InitError;
const InvokeError = options_mod.InvokeError;
const RuntimeError = options_mod.RuntimeError;
const RuntimeOptions = runtime_mod.RuntimeOptions;
const IdleTracker = idle_mod.IdleTracker;

const log = std.log.scoped(.temporal_aws_lambdaworker);

/// Experimental: may change or be removed without notice.
/// Reusable serverless worker handler that owns (or borrows) a Temporal `Client` across warm AWS
/// Lambda invocations and runs a fresh `temporal.worker.Worker` per invocation.
pub const Handler = struct {
    gpa: Allocator,
    io: Io,
    arena: std.heap.ArenaAllocator,
    client: *temporal.client.Client,
    owns_client: bool,
    task_queue: []const u8,
    registrar: Registrar,
    worker_options: temporal.worker.Options,
    shutdown_deadline_buffer: Io.Duration,
    idle_timeout: ?Io.Duration,
    shutdown_hooks: []const ShutdownHook,

    /// Experimental: may change or be removed without notice.
    /// Validates `options`, resolves worker and idle settings, and connects a Temporal client via
    /// `options.client_options` or `temporal.client.loadOptions` when `options.client` is null.
    /// When `options.client` is provided, `Handler` borrows it and never closes it.
    pub fn init(gpa: Allocator, io: Io, options: Options) InitError!Handler {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        errdefer arena.deinit();
        const a = arena.allocator();

        const resolved_worker = try options_mod.resolveWorkerOptions(a, options, options.load_options.env);
        const idle_timeout = try options_mod.resolveIdleTimeout(options, options.load_options.env);
        const task_queue = try a.dupe(u8, options.task_queue);
        const hooks = try a.dupe(ShutdownHook, options.shutdown_hooks);

        const client_pair: struct { ptr: *temporal.client.Client, owned: bool } = if (options.client) |borrowed|
            .{ .ptr = borrowed, .owned = false }
        else blk: {
            // Allocate loaded options in `arena` (freed in `deinit` after `client.close`) because
            // `Client` borrows slices such as `worker_interceptors`, `codecs`, `interceptors`,
            // `propagators`, `external_storage`, and `failure_converter` that `ConfigExtension`s
            // allocate from `ConfigExtensionInput.arena`.
            var client_opts = if (options.client_options) |explicit|
                explicit
            else
                try temporal.client.loadOptions(a, options.load_options);

            if (client_opts.identity.len == 0) {
                const lambda_id = try options_mod.resolveLambdaIdentity(a, options.load_options.env, options.load_options.disable_env);
                if (lambda_id.len > 0) client_opts.identity = lambda_id;
            }

            const owned_client = try gpa.create(temporal.client.Client);
            errdefer gpa.destroy(owned_client);
            owned_client.* = temporal.client.Client.connect(gpa, io, client_opts) catch |err| {
                return mapConnectError(err);
            };
            break :blk .{ .ptr = owned_client, .owned = true };
        };

        return .{
            .gpa = gpa,
            .io = io,
            .arena = arena,
            .client = client_pair.ptr,
            .owns_client = client_pair.owned,
            .task_queue = task_queue,
            .registrar = options.registrar,
            .worker_options = resolved_worker,
            .shutdown_deadline_buffer = options.shutdown_deadline_buffer,
            .idle_timeout = idle_timeout,
            .shutdown_hooks = hooks,
        };
    }

    /// Experimental: may change or be removed without notice.
    /// Closes the owned Temporal client (borrowed clients are left open) and frees handler state.
    pub fn deinit(h: *Handler) void {
        if (h.owns_client) {
            h.client.close();
            h.gpa.destroy(h.client);
        }
        h.arena.deinit();
        h.* = undefined;
    }

    /// Experimental: may change or be removed without notice.
    /// Runs a fresh `temporal.worker.Worker` for a single Lambda invocation until the invocation
    /// deadline minus `shutdown_deadline_buffer` elapses, `idle_timeout` expires with zero active
    /// tasks, or the worker stops/fails. Executes registered `shutdown_hooks` in order after drain.
    pub fn invoke(h: *Handler, invocation: Invocation) InvokeError!InvocationResult {
        if (invocation.deadline_ms != null and invocation.remaining != null) {
            log.warn("aws.lambdaworker: Invocation.deadline_ms and Invocation.remaining cannot both be set", .{});
            return error.InvalidDeadline;
        }

        const remaining: ?Io.Duration = if (invocation.remaining) |r|
            r
        else if (invocation.deadline_ms) |deadline_ms| blk: {
            const now_real = Io.Clock.real.now(h.io);
            const deadline_ns: i96 = @as(i96, deadline_ms) * std.time.ns_per_ms;
            break :blk Io.Duration.fromNanoseconds(deadline_ns -| now_real.nanoseconds);
        } else null;

        if (remaining) |rem| {
            if (rem.nanoseconds <= h.shutdown_deadline_buffer.nanoseconds) {
                log.warn(
                    "aws.lambdaworker: remaining invocation time ({f}) is at or below shutdown_deadline_buffer ({f}); skipping polling",
                    .{ rem, h.shutdown_deadline_buffer },
                );
                return error.DeadlineExceeded;
            }
        }

        const start_awake = Io.Clock.awake.now(h.io);
        const overall_deadline: ?Io.Timestamp = if (remaining) |rem|
            addDurationSaturating(start_awake, rem)
        else
            null;
        const stop_deadline: ?Io.Timestamp = if (remaining) |rem|
            addDurationSaturating(start_awake, .fromNanoseconds(rem.nanoseconds -| h.shutdown_deadline_buffer.nanoseconds))
        else
            null;

        return h.runWorker(.{
            .use_signals = false,
            .overall_deadline = overall_deadline,
            .stop_deadline = stop_deadline,
        });
    }

    /// Experimental: may change or be removed without notice.
    /// Runs a fresh `temporal.worker.Worker` until `SIGINT`/`SIGTERM` or `idle_timeout` expires,
    /// then drains and executes registered `shutdown_hooks` in order.
    pub fn runUntilSignal(h: *Handler) InvokeError!InvocationResult {
        return h.runWorker(.{
            .use_signals = true,
            .overall_deadline = null,
            .stop_deadline = null,
        });
    }

    /// Experimental: may change or be removed without notice.
    /// Runs the AWS Lambda Custom Runtime API polling loop against `AWS_LAMBDA_RUNTIME_API` (or
    /// `runtime_options.runtime_api`), invoking this handler for each received event.
    pub fn runRuntime(h: *Handler, runtime_options: RuntimeOptions) RuntimeError!void {
        return runtime_mod.runLoop(h, runtime_options);
    }

    const RunSpec = struct {
        use_signals: bool,
        overall_deadline: ?Io.Timestamp,
        stop_deadline: ?Io.Timestamp,
    };

    const WorkerRunState = struct {
        worker: *temporal.worker.Worker,
        tracker: *IdleTracker,
        use_signals: bool,
        result: temporal.worker.Worker.RunError!void = {},
        finished: std.atomic.Value(bool) = .init(false),

        fn run(s: *WorkerRunState) void {
            s.result = if (s.use_signals) s.worker.runUntilSignal() else s.worker.run();
            s.finished.store(true, .release);
            s.tracker.notifyChange();
        }
    };

    const LocalActivityShutdownInterceptor = struct {
        io: Io,
        worker: *temporal.worker.Worker,
        graceful_shutdown_period: Io.Duration,
        mutex: std.atomic.Mutex = .unlocked,
        stop_started_at: ?Io.Timestamp = null,
        grace_elapsed: std.atomic.Value(bool) = .init(false),
        grace_event: Io.Event = .unset,
        /// Intrusive list of currently executing local activity attempts; each node lives on its
        /// `Attempt.execute` stack frame and unlinks via `defer` before returning.
        active_head: ?*ActiveAttempt = null,

        const max_sleep_slice: Io.Duration = .fromSeconds(3600);

        const ActiveAttempt = struct {
            ctx: *temporal.activity.Context,
            prev: ?*ActiveAttempt = null,
            next: ?*ActiveAttempt = null,
        };

        const WatchOutcome = enum {
            grace_elapsed,
            already_canceled,
        };

        const SelectEvent = union(enum) {
            child: void,
            watch: WatchOutcome,
        };

        const ChildState = struct {
            input: temporal.interceptor.ExecuteActivityInput,
            next: temporal.interceptor.ActivityInbound.Next,
            result: anyerror!temporal.converter.Payload = error.Canceled,
            done: std.atomic.Value(bool) = .init(false),

            fn run(s: *ChildState) void {
                s.result = s.next.execute(s.input);
                s.done.store(true, .release);
            }
        };

        const Attempt = struct {
            parent: *LocalActivityShutdownInterceptor,
            ctx: *temporal.activity.Context,

            pub fn execute(
                self: *Attempt,
                input: temporal.interceptor.ExecuteActivityInput,
                next: temporal.interceptor.ActivityInbound.Next,
            ) anyerror!temporal.converter.Payload {
                const io = self.ctx.io();
                var active_node: ActiveAttempt = .{ .ctx = self.ctx };
                if (!self.parent.registerActive(&active_node)) {
                    _ = self.ctx.setCancelReason(.worker_shutdown);
                    return error.Canceled;
                }
                defer self.parent.unlinkActive(&active_node);

                var child_state: ChildState = .{
                    .input = input,
                    .next = next,
                };
                var select_buf: [2]SelectEvent = undefined;
                var select: Io.Select(SelectEvent) = .init(io, &select_buf);

                select.concurrent(.child, ChildState.run, .{&child_state}) catch |err| switch (err) {
                    error.ConcurrencyUnavailable => return self.parent.finalizeResult(self.ctx, next.execute(input)),
                };

                select.concurrent(.watch, watchWorkerStop, .{ self.parent, self.ctx }) catch |err| switch (err) {
                    error.ConcurrencyUnavailable => {
                        _ = select.await() catch {};
                        const prev = io.swapCancelProtection(.blocked);
                        defer _ = io.swapCancelProtection(prev);
                        select.cancelDiscard();
                        return self.parent.finalizeResult(self.ctx, child_state.result);
                    },
                };

                const winner: ?SelectEvent = select.await() catch |err| switch (err) {
                    error.Canceled => null,
                };

                if (winner) |event| switch (event) {
                    .child => {},
                    .watch => |outcome| switch (outcome) {
                        .grace_elapsed => {
                            const child_succeeded = child_state.done.load(.acquire) and if (child_state.result) |_| true else |_| false;
                            if (!child_succeeded) {
                                const prev = io.swapCancelProtection(.blocked);
                                defer _ = io.swapCancelProtection(prev);
                                self.parent.triggerGraceElapsed();
                            }
                        },
                        .already_canceled => {},
                    },
                };

                {
                    const prev = io.swapCancelProtection(.blocked);
                    defer _ = io.swapCancelProtection(prev);
                    select.cancelDiscard();
                }

                return self.parent.finalizeResult(self.ctx, child_state.result);
            }
        };

        fn lock(self: *LocalActivityShutdownInterceptor) void {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        }

        fn registerActive(self: *LocalActivityShutdownInterceptor, node: *ActiveAttempt) bool {
            self.lock();
            defer self.mutex.unlock();
            if (self.grace_elapsed.load(.acquire)) return false;
            node.prev = null;
            node.next = self.active_head;
            if (self.active_head) |head| head.prev = node;
            self.active_head = node;
            return true;
        }

        fn unlinkActive(self: *LocalActivityShutdownInterceptor, node: *ActiveAttempt) void {
            self.lock();
            defer self.mutex.unlock();
            if (node.prev) |p| {
                p.next = node.next;
            } else if (self.active_head == node) {
                self.active_head = node.next;
            }
            if (node.next) |n| n.prev = node.prev;
            node.prev = null;
            node.next = null;
        }

        fn recordStopStarted(self: *LocalActivityShutdownInterceptor, now: Io.Timestamp) Io.Timestamp {
            self.lock();
            defer self.mutex.unlock();
            if (self.stop_started_at) |existing| return existing;
            self.stop_started_at = now;
            return now;
        }

        fn triggerGraceElapsed(self: *LocalActivityShutdownInterceptor) void {
            // Stamp `.worker_shutdown` on every in-flight local activity before evicting runs:
            // `Context.setCancelReason` is first-writer-wins, so attempts still observe
            // `.worker_shutdown` even when eviction immediately queues a core-level cancel.
            {
                self.lock();
                defer self.mutex.unlock();
                self.grace_elapsed.store(true, .release);
                var cur = self.active_head;
                while (cur) |node| : (cur = node.next) {
                    _ = node.ctx.setCancelReason(.worker_shutdown);
                }
            }
            // Evict active workflow runs so sdk-core aborts local activities waiting in local
            // retry backoff or queued for dispatch, and discards canceled in-flight resolutions
            // rather than recording Canceled markers into workflow history.
            _ = self.worker.purgeWorkflowCache();
            if (!self.grace_event.isSet()) self.grace_event.set(self.io);
        }

        fn finalizeResult(
            self: *LocalActivityShutdownInterceptor,
            ctx: *temporal.activity.Context,
            result: anyerror!temporal.converter.Payload,
        ) anyerror!temporal.converter.Payload {
            return result catch |err| {
                if (err != error.Canceled and self.grace_elapsed.load(.acquire)) {
                    _ = ctx.setCancelReason(.worker_shutdown);
                    return error.Canceled;
                }
                return err;
            };
        }

        pub fn interceptActivity(
            self: *LocalActivityShutdownInterceptor,
            ctx: *temporal.activity.Context,
        ) error{OutOfMemory}!temporal.interceptor.Activity {
            if (!ctx.info().is_local) return .{};
            const attempt = try ctx.allocator().create(Attempt);
            attempt.* = .{
                .parent = self,
                .ctx = ctx,
            };
            return .{ .inbound = temporal.interceptor.ActivityInbound.from(Attempt, attempt) };
        }

        fn watchWorkerStop(parent: *LocalActivityShutdownInterceptor, ctx: *temporal.activity.Context) WatchOutcome {
            const io = ctx.io();
            if (parent.grace_elapsed.load(.acquire)) return .grace_elapsed;
            ctx.waitForWorkerStop() catch {
                if (parent.grace_elapsed.load(.acquire)) return .grace_elapsed;
                return .already_canceled;
            };
            const stop_at = parent.recordStopStarted(Io.Clock.awake.now(io));
            const grace_deadline = addDurationSaturating(stop_at, parent.graceful_shutdown_period);
            while (true) {
                if (parent.grace_elapsed.load(.acquire)) return .grace_elapsed;
                if (ctx.cancelReason() != null) return .already_canceled;
                const rem = durationToSaturating(Io.Clock.awake.now(io), grace_deadline);
                if (rem.nanoseconds <= 0) return .grace_elapsed;
                const slice: Io.Duration = if (rem.nanoseconds > max_sleep_slice.nanoseconds)
                    max_sleep_slice
                else
                    rem;
                parent.grace_event.waitTimeout(io, .{
                    .duration = .{ .raw = slice, .clock = .awake },
                }) catch |err| switch (err) {
                    error.Timeout => {},
                    error.Canceled => {
                        if (parent.grace_elapsed.load(.acquire)) return .grace_elapsed;
                        return .already_canceled;
                    },
                };
            }
        }
    };

    const SessionActivityInterceptor = struct {
        tracker: *IdleTracker,
        main_task_queue: []const u8,
        /// True when the main queue's fixed activity supplier was left unwrapped to preserve
        /// `Worker.activitySlotBase` for sessions, so main-queue remote activity attempts must
        /// also be counted here. False for wrapped `.custom` (avoid double-counting) and
        /// unwrapped `.resource_based` suppliers.
        count_main_queue: bool,

        pub fn interceptActivity(
            self: *SessionActivityInterceptor,
            ctx: *temporal.activity.Context,
        ) error{OutOfMemory}!temporal.interceptor.Activity {
            const info = ctx.info();
            if (info.is_local) return .{};
            if (!self.count_main_queue and std.mem.eql(u8, info.task_queue, self.main_task_queue)) return .{};
            return .{ .inbound = temporal.interceptor.ActivityInbound.from(SessionActivityInterceptor, self) };
        }

        pub fn execute(
            self: *SessionActivityInterceptor,
            input: temporal.interceptor.ExecuteActivityInput,
            next: temporal.interceptor.ActivityInbound.Next,
        ) anyerror!temporal.converter.Payload {
            self.tracker.recordTaskStart();
            defer self.tracker.recordTaskFinish();
            return next.execute(input);
        }
    };

    fn runWorker(h: *Handler, spec: RunSpec) InvokeError!InvocationResult {
        // Declare tracker and interceptor storage before `worker` so `worker.deinit()` runs
        // before they are freed.
        var tracker_opt: ?*IdleTracker = null;
        defer if (tracker_opt) |t| t.deinit();

        var local_activity_interceptor: LocalActivityShutdownInterceptor = undefined;
        var session_interceptor: SessionActivityInterceptor = undefined;
        var interceptors_buf: ?[]temporal.interceptor.Worker = null;
        defer if (interceptors_buf) |buf| h.gpa.free(buf);

        var worker = try temporal.worker.Worker.init(h.gpa, h.io, h.client, h.task_queue, h.worker_options);
        defer worker.deinit();

        // Re-validate post-plugin options before wrapping slot suppliers so plugins that enable
        // `sessions`, `.resource_based` slots with `idle_timeout`, or an invalid
        // `graceful_shutdown_period` are rejected cleanly.
        try options_mod.validateGracefulShutdownPeriod(worker.options.graceful_shutdown_period, h.shutdown_deadline_buffer);
        try options_mod.validateWorkerOptionsForTracking(worker.options, h.idle_timeout);

        const tracker = try IdleTracker.init(h.gpa, h.io, h.idle_timeout, worker.options);
        tracker_opt = tracker;
        worker.options = tracker.applyToWorkerOptions(worker.options);

        // sdk-core does not send WORKER_SHUTDOWN cancels to in-flight local activities after
        // `graceful_shutdown_period`, so install an outermost activity interceptor that cancels
        // local activity attempts once the worker has been stopping for that grace period.
        const grace_period: Io.Duration = if (worker.options.graceful_shutdown_period.nanoseconds > 0)
            worker.options.graceful_shutdown_period
        else
            .zero;
        local_activity_interceptor = .{
            .io = h.io,
            .worker = &worker,
            .graceful_shutdown_period = grace_period,
        };

        // Session host cores use internal slot suppliers that bypass `tuner.activity`, and when
        // sessions run (only permitted with `idle_timeout == null`) a fixed activity supplier is
        // left unwrapped so `Worker` preserves its limit when sizing the session host queue.
        // Count session attempts (and unwrapped fixed main-queue attempts) via an outermost
        // remote-activity interceptor so `tasks_executed` stays accurate without double-counting
        // wrapped caller `.custom` suppliers.
        const has_sessions = worker.options.sessions != null;
        const orig = worker.options.interceptors;
        const extra: usize = 1 + @as(usize, @intFromBool(has_sessions));
        const buf = try h.gpa.alloc(temporal.interceptor.Worker, orig.len + extra);
        interceptors_buf = buf;
        buf[0] = temporal.interceptor.Worker.from(LocalActivityShutdownInterceptor, &local_activity_interceptor);
        if (has_sessions) {
            session_interceptor = .{
                .tracker = tracker,
                .main_task_queue = h.task_queue,
                .count_main_queue = worker.options.tuner.?.activity == .fixed,
            };
            buf[1] = temporal.interceptor.Worker.from(SessionActivityInterceptor, &session_interceptor);
            @memcpy(buf[2 .. 2 + orig.len], orig);
        } else {
            @memcpy(buf[1 .. 1 + orig.len], orig);
        }
        worker.options.interceptors = buf;

        try h.registrar.register(h.registrar.ptr, &worker);

        tracker.resetIdleStart(Io.Clock.awake.now(h.io));

        var run_state: WorkerRunState = .{
            .worker = &worker,
            .tracker = tracker,
            .use_signals = spec.use_signals,
        };
        var worker_future = try h.io.concurrent(WorkerRunState.run, .{&run_state});

        // `InvokeError` omits `error.Canceled`; re-arm a consumed cancel request only as
        // `runWorker` exits so drain and shutdown hooks finish uninterrupted.
        var canceled = false;
        defer if (canceled) h.io.recancel();

        var requested_stop: ?StopReason = null;
        var stop_started_at: ?Io.Timestamp = null;
        while (!run_state.finished.load(.acquire)) {
            const gen = tracker.currentGeneration();
            if (run_state.finished.load(.acquire)) break;

            const now = Io.Clock.awake.now(h.io);

            if (requested_stop == null and worker.stopping.load(.acquire)) {
                requested_stop = if (spec.use_signals) .signal else .worker_stopped;
                stop_started_at = local_activity_interceptor.recordStopStarted(now);
            }

            if (requested_stop == null) {
                const deadline_wait: ?Io.Duration = if (spec.stop_deadline) |dl| blk: {
                    const rem = durationToSaturating(now, dl);
                    if (rem.nanoseconds <= 0) {
                        requested_stop = .deadline;
                        stop_started_at = local_activity_interceptor.recordStopStarted(now);
                        worker.stop();
                        break :blk null;
                    }
                    break :blk rem;
                } else null;

                if (requested_stop == null) {
                    const idle_wait: ?Io.Duration = if (tracker.idleRemaining(now)) |rem| blk: {
                        if (rem.nanoseconds <= 0) {
                            requested_stop = .idle;
                            stop_started_at = local_activity_interceptor.recordStopStarted(now);
                            worker.stop();
                            break :blk null;
                        }
                        break :blk rem;
                    } else null;

                    if (requested_stop == null) {
                        // Cap waits so an external stop (SIGINT/SIGTERM in `runUntilSignal` or a
                        // fatal poll failure) is noticed promptly and still enforces the local
                        // activity grace period and workflow cache eviction.
                        const external_stop_poll: Io.Duration = .fromMilliseconds(50);
                        const next_wait = minOptionalDuration(minOptionalDuration(deadline_wait, idle_wait), external_stop_poll);
                        tracker.waitForChange(gen, next_wait) catch |err| switch (err) {
                            error.Canceled => {
                                canceled = true;
                                requested_stop = .signal;
                                stop_started_at = local_activity_interceptor.recordStopStarted(Io.Clock.awake.now(h.io));
                                worker.stop();
                            },
                        };
                        continue;
                    }
                }
            }

            // Worker stop has been requested; wait out `grace_period` while the worker drains,
            // then cancel in-flight local activities and evict active workflow runs so local
            // activities in retry backoff or queued for dispatch abort promptly.
            const stop_at = stop_started_at orelse now;
            const grace_deadline = addDurationSaturating(stop_at, grace_period);
            const grace_rem = durationToSaturating(now, grace_deadline);
            const prev = h.io.swapCancelProtection(.blocked);
            defer _ = h.io.swapCancelProtection(prev);
            if (grace_rem.nanoseconds <= 0) {
                local_activity_interceptor.triggerGraceElapsed();
                tracker.waitForChange(gen, .fromMilliseconds(50)) catch {};
            } else {
                tracker.waitForChange(gen, grace_rem) catch {};
            }
        }

        // Always await worker completion with cancel protection blocked so `worker` and `tracker`
        // stay alive until sdk-core finishes draining and detaching slot suppliers.
        {
            const prev = h.io.swapCancelProtection(.blocked);
            defer _ = h.io.swapCancelProtection(prev);
            worker_future.await(h.io);
        }

        var worker_err: ?temporal.worker.Worker.RunError = null;
        const final_reason: StopReason = if (run_state.result) |_|
            requested_stop orelse if (spec.use_signals) .signal else .worker_stopped
        else |err| blk: {
            worker_err = err;
            break :blk .worker_failed;
        };

        const hook_err = h.runShutdownHooks(final_reason, spec.overall_deadline);

        if (worker_err) |err| return err;
        if (hook_err) |err| return err;

        return .{
            .stop_reason = final_reason,
            .tasks_executed = tracker.tasksExecuted(),
        };
    }

    fn runShutdownHooks(h: *Handler, stop_reason: StopReason, overall_deadline: ?Io.Timestamp) ?error{ShutdownHookFailed} {
        var failed = false;
        for (h.shutdown_hooks) |hook| {
            const rem: Io.Duration = if (overall_deadline) |dl| blk: {
                const d = durationToSaturating(Io.Clock.awake.now(h.io), dl);
                break :blk if (d.nanoseconds > 0) d else .zero;
            } else .zero;
            hook.run(hook.ptr, .{
                .io = h.io,
                .allocator = h.gpa,
                .stop_reason = stop_reason,
                .remaining = rem,
            }) catch |err| {
                log.warn("aws.lambdaworker: shutdown hook \"{f}\" failed: {t}", .{ std.zig.fmtString(hook.name), err });
                failed = true;
            };
        }
        return if (failed) error.ShutdownHookFailed else null;
    }
};

/// Experimental: may change or be removed without notice.
/// Convenience helper that initializes a `Handler`, runs a single `invocation`, and cleans up.
pub fn runInvocation(
    gpa: Allocator,
    io: Io,
    options: Options,
    invocation: Invocation,
) (InitError || InvokeError)!InvocationResult {
    var handler = try Handler.init(gpa, io, options);
    defer handler.deinit();
    return handler.invoke(invocation);
}

/// Experimental: may change or be removed without notice.
/// Convenience helper that validates `AWS_LAMBDA_RUNTIME_API` (or `runtime_options.runtime_api`),
/// initializes a `Handler` (reporting initialization errors to `/2018-06-01/runtime/init/error`),
/// and runs the Lambda Custom Runtime API loop.
pub fn runRuntime(
    gpa: Allocator,
    io: Io,
    options: Options,
    runtime_options: RuntimeOptions,
) RuntimeError!void {
    var api_arena: std.heap.ArenaAllocator = .init(gpa);
    defer api_arena.deinit();
    const base_url = try runtime_mod.resolveBaseUrl(api_arena.allocator(), runtime_options);

    var handler = Handler.init(gpa, io, options) catch |err| {
        runtime_mod.postInitErrorBestEffort(gpa, io, base_url, err);
        return err;
    };
    defer handler.deinit();
    return runtime_mod.runLoopWithBaseUrl(&handler, base_url, runtime_options.max_invocations);
}

fn mapConnectError(err: temporal.client.ConnectError) InitError {
    return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.InvalidOptions => error.InvalidOptions,
        error.RuntimeInitFailed => error.RuntimeInitFailed,
        error.ConnectFailed, error.Canceled => error.ConnectFailed,
    };
}

fn addDurationSaturating(ts: Io.Timestamp, d: Io.Duration) Io.Timestamp {
    return .fromNanoseconds(ts.nanoseconds +| d.nanoseconds);
}

fn durationToSaturating(from: Io.Timestamp, to: Io.Timestamp) Io.Duration {
    return .fromNanoseconds(to.nanoseconds -| from.nanoseconds);
}

fn minOptionalDuration(a: ?Io.Duration, b: ?Io.Duration) ?Io.Duration {
    if (a) |da| {
        if (b) |db| {
            return if (da.nanoseconds <= db.nanoseconds) da else db;
        }
        return da;
    }
    return b;
}
