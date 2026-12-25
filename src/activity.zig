//! Activities.
//!
//! An activity is a function `fn (ctx: *activity.Context, args...) !Result`, named with
//! `Def` so workflows and workers refer to it by the same type:
//!
//!     pub fn greet(ctx: *temporal.activity.Context, name: []const u8) ![]const u8 {
//!         ctx.logger().info("Activity", .{ .name = name });
//!         return ctx.allocator().print("Hello {s}!", .{name});
//!     }
//!     pub const Greet = temporal.activity.Def("Activity", greet);
//!
//! Activities run on the worker's real `std.Io` and may do any I/O. Memory from
//! `ctx.allocator()` lives until the activity's result has been reported.
//!
//! A running activity is canceled when its workflow cancels it, its timeout passes, or the
//! worker shuts down. The cancel arrives as `std.Io` cancellation: the activity's next wait
//! on `ctx.io()` returns `error.Canceled`, and `ctx.cancelReason()` says why. Returning
//! `error.Canceled` reports the activity canceled; returning anything else reports that
//! outcome as usual. A cancel from the workflow reaches the worker in the server's answer to
//! a heartbeat, so an activity that should notice it must call `ctx.heartbeat`. Heartbeats
//! are throttled to 80% of the heartbeat timeout, at most the worker's
//! `max_heartbeat_throttle_interval` (60 seconds by default), and to its
//! `default_heartbeat_throttle_interval` (30 seconds by default) without one; that bounds how
//! late the cancel arrives. Details are encoded by the codecs and stored externally only for
//! heartbeats that are sent, and a failed or canceled attempt sends its latest first. A local
//! activity (`info().is_local`) gets its cancels straight from the worker, without
//! heartbeating, and its heartbeats are dropped.
//!
//! When the worker begins stopping, `ctx.isWorkerStopping()` turns true and
//! `ctx.waitForWorkerStop()` returns, before the worker's graceful shutdown period starts
//! running out; an activity still running when it has passed is canceled with reason
//! `worker_shutdown`. `ctx.info().deadline()` says when the current attempt times out.
//!
//! An activity that finishes elsewhere (a person approves it, another system calls back)
//! returns `ctx.completeAsync()` after handing `ctx.info().task_token` to whatever completes
//! it through the client, with `ctx.info().nexus_context` too when a Nexus handler started it
//! (`client.Client.completeActivityWithOptions`).
//!
//! Activities that share state (a client, a connection pool, configuration) are methods taking the state first and the context second. The worker binds them to an
//! instance with `registerActivityWith`; workflows call them through the same `Def`:
//!
//!     pub const Activities = struct {
//!         greeting: []const u8,
//!         pub fn getGreeting(a: *Activities, ctx: *temporal.activity.Context) ![]const u8 {
//!             _ = ctx;
//!             return a.greeting;
//!         }
//!     };
//!     pub const GetGreeting = temporal.activity.Def("GetGreeting", Activities.getGreeting);
//!     // worker: try w.registerActivityWith(GetGreeting, &activities);
//!
//! A dynamic activity runs every activity type the worker has no `Def` registered for, such
//! as types a workflow calls with `executeActivityByName`. Define it with `DynamicDef`,
//! register it with `Worker.registerDynamicActivity` (or `registerDynamicActivityWith` for a
//! method), and read the type from `ctx.info().activity_type` and the arguments from
//! `converter.EncodedValues`:
//!
//!     fn anyActivity(ctx: *temporal.activity.Context, args: temporal.converter.EncodedValues) ![]const u8 {
//!         const name, const count = try args.decode(struct { []const u8, u32 }, ctx.allocator());
//!         return ctx.allocator().print("{s}: {s} x{d}", .{ ctx.info().activity_type, name, count });
//!     }
//!     pub const AnyActivity = temporal.activity.DynamicDef(anyActivity);
//!     // worker: try w.registerDynamicActivity(AnyActivity);

const std = @import("std");
const converter = @import("converter.zig");
const client_mod = @import("client.zig");
const failure_mod = @import("failure.zig");
const failure_internal = @import("failure/internal.zig");
const log = @import("log.zig");
const propagation = @import("propagation.zig");
const interceptor = @import("interceptor.zig");
const metrics_mod = @import("metrics.zig");
const workflow = @import("workflow.zig");
const Allocator = std.mem.Allocator;

/// Metadata for the running activity attempt: its ID, type, task queue, attempt number,
/// timeouts, and (empty for a standalone activity) its workflow's identity. Borrowed from the
/// attempt's memory: slices remain valid until the activity's result has been reported.
pub const Info = struct {
    activity_id: []const u8,
    activity_type: []const u8,
    task_queue: []const u8,
    workflow_id: []const u8,
    workflow_run_id: []const u8,
    workflow_type: []const u8,
    workflow_namespace: []const u8,
    attempt: u32,
    /// The activity runs as a local activity of its workflow, on this worker.
    is_local: bool = false,
    /// Identifies this attempt to the server. Hand a copy to whoever completes the activity
    /// after `completeAsync`; like the other fields, it is freed once the activity's result
    /// has been reported.
    task_token: []const u8 = "",
    /// When the activity was first scheduled. Null when the core didn't send it.
    scheduled_time: ?std.Io.Timestamp = null,
    /// When this attempt was scheduled: after a retry's backoff, later than `scheduled_time`.
    /// Null when the core didn't send it.
    current_attempt_scheduled_time: ?std.Io.Timestamp = null,
    /// When this attempt started, as the server recorded it. Null when the core didn't send
    /// it.
    started_time: ?std.Io.Timestamp = null,
    /// The session the workflow ran the activity in (`workflow.ActivityOptions.session`), or
    /// empty.
    session_id: []const u8 = "",
    /// How long the activity may take from being scheduled until it closes, across every
    /// attempt. Null when the task carried none.
    schedule_to_close_timeout: ?std.Io.Duration = null,
    /// How long each attempt may run. Null when the task carried none.
    start_to_close_timeout: ?std.Io.Duration = null,
    /// How long the activity may go without heartbeating before the attempt times out. Null
    /// when the task carried none.
    heartbeat_timeout: ?std.Io.Duration = null,
    /// The retry policy the activity was scheduled with, as the server filled it in, or null
    /// when the task carried none. Intervals the server didn't set are null.
    retry_policy: ?workflow.RetryPolicy = null,
    /// The priority the activity was scheduled with. All fields are zero when it carried
    /// none, which means the server's default.
    priority: workflow.Priority = .{},
    /// Experimental: the Nexus operation whose handler started this standalone activity,
    /// as the server propagated it; null otherwise. Borrowed like `task_token`: hand a
    /// copy to whoever completes or heartbeats the activity asynchronously
    /// (`client.ActivityCompletionOptions.nexus_context`).
    nexus_context: ?converter.NexusContext = null,

    /// When this attempt must finish: the earlier of `scheduled_time` plus
    /// `schedule_to_close_timeout` and `started_time` plus `start_to_close_timeout`, or null
    /// when neither pair is known.
    pub fn deadline(info: *const Info) ?std.Io.Timestamp {
        const by_schedule = if (info.scheduled_time) |t| if (info.schedule_to_close_timeout) |d| t.addDuration(d) else null else null;
        const by_start = if (info.started_time) |t| if (info.start_to_close_timeout) |d| t.addDuration(d) else null else null;
        const a = by_schedule orelse return by_start;
        const b = by_start orelse return a;
        return if (a.nanoseconds <= b.nanoseconds) a else b;
    }
};

/// Why an activity was canceled.
pub const CancelReason = enum(u8) {
    /// The server no longer knows the activity (it already completed, timed out, or its
    /// workflow closed).
    not_found,
    /// The workflow requested cancellation.
    canceled,
    /// The activity passed its heartbeat or start-to-close timeout.
    timed_out,
    /// The worker is shutting down and its graceful shutdown period has passed.
    worker_shutdown,
    /// The activity was paused (`client.Client.pauseActivity` for a workflow activity, or
    /// `client.ActivityHandle.pause` for a standalone activity). The worker reports the
    /// attempt's `error.Canceled` as a retryable failure of type `ActivityPause`, which
    /// counts against the retry policy (pausing a running attempt that is the last
    /// `maximum_attempts` allows fails the activity instead); otherwise the next attempt runs
    /// once the activity is unpaused.
    paused,
    /// The activity was reset (`client.Client.resetActivity`). The worker reports the
    /// attempt's `error.Canceled` as a retryable failure of type `ActivityReset`, which
    /// counts against the retry policy: the failure advances the reset counter so the next
    /// attempt runs as attempt 2, and with no attempts left (`maximum_attempts == 1`) the
    /// activity fails instead. On Temporal Server 1.33.0, resetting a running retry attempt
    /// (`attempt >= 2`) reports `.not_found` instead of `.reset`; see
    /// `client.Client.resetActivity`.
    reset,
};

/// All flags the worker or server reported when canceling an activity attempt, from
/// `coresdk.activity_task.ActivityCancellationDetails`. More than one flag may be set — for
/// example, a heartbeat can report `paused` and `reset`, or `cancel_requested` and `paused`,
/// at the same time.
pub const CancellationDetails = struct {
    /// The server no longer knows the activity (it already completed, timed out, or its
    /// workflow closed).
    not_found: bool = false,
    /// Cancellation of the activity was requested.
    cancel_requested: bool = false,
    /// The activity was paused.
    paused: bool = false,
    /// The activity passed its heartbeat or start-to-close timeout.
    timed_out: bool = false,
    /// The worker is shutting down and its graceful shutdown period has passed.
    worker_shutdown: bool = false,
    /// The activity was reset.
    reset: bool = false,

    /// The details corresponding to a single `CancelReason` when no richer details were sent.
    pub fn fromReason(reason: CancelReason) CancellationDetails {
        return switch (reason) {
            .not_found => .{ .not_found = true },
            .canceled => .{ .cancel_requested = true },
            .timed_out => .{ .timed_out = true },
            .worker_shutdown => .{ .worker_shutdown = true },
            .paused => .{ .paused = true },
            .reset => .{ .reset = true },
        };
    }

    fn toBits(d: CancellationDetails) u8 {
        var bits: u8 = 0;
        if (d.not_found) bits |= 1 << 0;
        if (d.cancel_requested) bits |= 1 << 1;
        if (d.paused) bits |= 1 << 2;
        if (d.timed_out) bits |= 1 << 3;
        if (d.worker_shutdown) bits |= 1 << 4;
        if (d.reset) bits |= 1 << 5;
        return bits;
    }

    fn fromBits(bits: u8) CancellationDetails {
        return .{
            .not_found = (bits & (1 << 0)) != 0,
            .cancel_requested = (bits & (1 << 1)) != 0,
            .paused = (bits & (1 << 2)) != 0,
            .timed_out = (bits & (1 << 3)) != 0,
            .worker_shutdown = (bits & (1 << 4)) != 0,
            .reset = (bits & (1 << 5)) != 0,
        };
    }
};

/// An activity's context. The activity uses it from its own task; `cancelReason`,
/// `cancellationDetails`, `isWorkerStopping` and `waitForWorkerStop` are also safe to call
/// from other threads.
pub const Context = struct {
    arena: Allocator,
    io_: std.Io,
    info_: Info,
    logger_: log.Logger,
    /// Set by `fail` and reported instead of the returned error's name.
    pending_failure: ?failure_mod.Application = null,
    /// The previous attempt's last heartbeat details.
    heartbeat_details: []const converter.Payload = &.{},
    /// Where heartbeats go; null drops them (for example outside a worker).
    heartbeat_sink: ?HeartbeatSink = null,
    /// The worker's client; null outside a worker unless the test environment sets one.
    client_: ?*client_mod.Client = null,
    /// The activity's header, sorted by name.
    header_: converter.Header = .{},
    /// What the client's propagators extracted from `header_`.
    propagated_: propagation.Values = .empty,
    /// The activity's converter context (`converterContext`), set by the SDK: the
    /// namespace, the workflow ID and type (empty for a standalone activity), the activity
    /// type and ID, and `values` pointing at `propagated_`.
    converter_context_: converter.Context = .{},
    /// The context of the activity's result, failure and heartbeat details
    /// (`resultConverterContext`) when `info_.nexus_context` is set, set by the SDK: the
    /// namespace, `values` pointing at `propagated_`, and that Nexus context.
    result_converter_context_: converter.Context = .{},
    /// The attempt's outbound interceptors (`interceptor.ActivityOutbound`).
    outbound: []const interceptor.ActivityOutbound = &.{},
    /// Records with the activity's attributes; the worker frees it after the activity.
    metrics_: metrics_mod.Handler = .noop,
    /// Written once by the worker when a cancel arrives, possibly from another thread.
    /// Low byte holds the `CancelReason` (or `not_canceled`); high byte holds the
    /// `CancellationDetails` bitmask so both are published atomically.
    cancel_state_: std.atomic.Value(u16) = .init(not_canceled),
    /// Set once by the worker (any thread) when it begins stopping.
    worker_stopping_: std.atomic.Value(bool) = .init(false),
    /// Set when the worker begins stopping or a cancel arrives; wakes `waitForWorkerStop`.
    stop_wake_: std.Io.Event = .unset,

    const not_canceled: u8 = std.math.maxInt(u8);

    /// Receives an activity's heartbeats: the worker sends them to the server, and the test
    /// environment records them.
    pub const HeartbeatSink = struct {
        gpa: Allocator,
        context: *anyopaque,
        record: *const fn (context: *anyopaque, details: []const converter.Payload) void,
    };

    /// Memory that lives until the activity's result has been reported.
    pub fn allocator(ctx: *Context) Allocator {
        return ctx.arena;
    }

    /// The worker's Io. Activities may block, sleep, and do I/O on it.
    pub fn io(ctx: *Context) std.Io {
        return ctx.io_;
    }

    /// Why the activity was canceled, or null if it hasn't been. Set before the cancel
    /// reaches the activity's `std.Io`, so after a wait returns `error.Canceled` because of a
    /// cancel, this is not null.
    pub fn cancelReason(ctx: *const Context) ?CancelReason {
        const r: u8 = @truncate(ctx.cancel_state_.load(.acquire));
        return if (r == not_canceled) null else @fromBackingInt(r);
    }

    /// All flags the worker or server reported when canceling the activity, or null if it
    /// hasn't been canceled. Set atomically with `cancelReason` before the cancel reaches the
    /// activity's `std.Io`. This is a snapshot of the first cancel: later cancels do not
    /// change it, so a cancel requested after a pause or reset arrived is not reflected in
    /// `cancel_requested`.
    pub fn cancellationDetails(ctx: *const Context) ?CancellationDetails {
        const s = ctx.cancel_state_.load(.acquire);
        const r: u8 = @truncate(s);
        return if (r == not_canceled) null else CancellationDetails.fromBits(@truncate(s >> 8));
    }

    /// Records why the activity is being canceled, before its task is canceled. The first
    /// reason wins; returns whether this call set it. Sets `cancellationDetails` to
    /// `CancellationDetails.fromReason(reason)`. Called by the worker (any thread).
    pub fn setCancelReason(ctx: *Context, reason: CancelReason) bool {
        return ctx.setCancel(reason, .fromReason(reason));
    }

    /// Records why the activity is being canceled together with its full
    /// `CancellationDetails`, before its task is canceled. The first cancel wins; returns
    /// whether this call set it. Called by the worker (any thread).
    pub fn setCancel(ctx: *Context, reason: CancelReason, details: CancellationDetails) bool {
        const packed_state: u16 = @as(u16, @backingInt(reason)) | (@as(u16, details.toBits()) << 8);
        const set = ctx.cancel_state_.cmpxchgStrong(not_canceled, packed_state, .acq_rel, .acquire) == null;
        if (set) ctx.stop_wake_.set(ctx.io_);
        return set;
    }

    /// Whether the worker running the activity has begun stopping (`worker.Worker.stop`, or
    /// `run` ending on a poll failure). It stays true. While the worker's
    /// `graceful_shutdown_period` lasts the activity may still finish and report its result;
    /// after it, the activity is canceled with reason `worker_shutdown`.
    pub fn isWorkerStopping(ctx: *const Context) bool {
        return ctx.worker_stopping_.load(.acquire);
    }

    /// Blocks until the worker running the activity begins stopping (see `isWorkerStopping`),
    /// or returns `error.Canceled` if the activity is canceled first. Run it as a coroutine
    /// beside the activity's work, with `io.concurrent` or as a `std.Io.Select` case started
    /// with `select.concurrent`, to wind the work down, save progress, or heartbeat before the
    /// graceful shutdown period ends. Not with `async`: when the Io has no thread to spare
    /// (always on a one-CPU host), `async` runs the function at once on the caller, which
    /// then blocks here until the worker stops. Its own task being canceled also returns
    /// `error.Canceled`.
    pub fn waitForWorkerStop(ctx: *Context) error{Canceled}!void {
        while (true) {
            if (ctx.cancelReason() != null) return error.Canceled;
            if (ctx.isWorkerStopping()) return;
            try ctx.stop_wake_.wait(ctx.io_);
        }
    }

    /// Records that the worker has begun stopping and wakes `waitForWorkerStop`. Called by
    /// the worker and by `testing.ActivityEnvironment` (any thread).
    pub fn notifyWorkerStop(ctx: *Context) void {
        ctx.worker_stopping_.store(true, .release);
        ctx.stop_wake_.set(ctx.io_);
    }

    /// The client of the worker running the activity, for starting, signaling, querying or
    /// listing workflows from it. The client is safe to use from activities running at the
    /// same time: its calls go through the core connection, which takes concurrent requests,
    /// and otherwise only read the client, whose allocator is shared with the worker and so
    /// must be thread-safe already. Don't `close` it. Returns `error.NoClient` (logged) for
    /// an activity run without one, such as in an `ActivityEnvironment` whose `client` isn't
    /// set.
    pub fn client(ctx: *const Context) error{NoClient}!*client_mod.Client {
        return ctx.client_ orelse {
            ctx.logger_.warn("activity.Context.client: this activity runs without a client; in tests, set ActivityEnvironment.client", .{});
            return error.NoClient;
        };
    }

    /// Metadata for the current activity attempt. Borrowed from the context and valid until
    /// the activity's result has been reported.
    pub fn info(ctx: *const Context) *const Info {
        return &ctx.info_;
    }

    /// The header the activity was scheduled with, written by its workflow's (or client's)
    /// interceptors and propagators. Lives as long as `allocator()` memory.
    pub fn headers(ctx: *const Context) converter.Header {
        return ctx.header_;
    }

    /// The values the client's propagators (`client.Options.propagators`) extracted from the
    /// activity's header.
    pub fn propagated(ctx: *const Context) *const propagation.Values {
        return &ctx.propagated_;
    }

    /// The activity's converter context, as its arguments are converted with: the
    /// namespace, the workflow ID and type (empty for a standalone activity), the activity
    /// type and ID, and `propagated()`. Its result and heartbeat details are converted with
    /// it too, except for an activity a Nexus handler started: encode failure details with
    /// `resultConverterContext()`, `converter.toPayloadWithContext(ctx.allocator(),
    /// ctx.resultConverterContext(), value)`. Valid for the attempt.
    pub fn converterContext(ctx: *const Context) *const converter.Context {
        return &ctx.converter_context_;
    }

    /// Experimental: the context the activity's result, failure and heartbeat details are
    /// converted with: `converterContext()` unless `info().nexus_context` is set, then the
    /// namespace, `propagated()` and that Nexus context, since those payloads go back to the
    /// Nexus caller. Valid for the attempt.
    pub fn resultConverterContext(ctx: *const Context) *const converter.Context {
        if (ctx.info_.nexus_context == null) return &ctx.converter_context_;
        return &ctx.result_converter_context_;
    }

    /// Records metrics through the client's exporter (`client.Options.metrics`) with
    /// `namespace`, `task_queue`, `activity_type`, and `workflow_type` attributes, as
    /// sdk-core's activity metrics have them (a standalone activity has no `workflow_type`);
    /// records nothing without one. Valid until the activity returns: free the metrics created
    /// from it, and handlers from its `with`, before then. Returned as the activity's outbound
    /// interceptors (`interceptor.ActivityOutbound.metrics`) return it. See `temporal.metrics`.
    pub fn metrics(ctx: *const Context) metrics_mod.Handler {
        var h = if (ctx.outbound.len == 0) ctx.metrics_ else ctx.outboundNext().metrics(.{});
        h.owned = false;
        return h;
    }

    /// A logger carrying the activity's ID, type, and attempt and its workflow's type, ID, and
    /// run ID as fields, writing to the worker's sink (`worker.Options.logger`), as the
    /// activity's outbound interceptors (`interceptor.ActivityOutbound.logger`) return it.
    pub fn logger(ctx: *const Context) log.Logger {
        if (ctx.outbound.len == 0) return ctx.logger_;
        return ctx.outboundNext().logger(.{});
    }

    fn outboundNext(ctx: *const Context) interceptor.ActivityOutbound.Next {
        return .{ .chain = ctx.outbound, .root = .{ .ptr = @constCast(ctx), .vtable = &outbound_root } };
    }

    const outbound_root: interceptor.ActivityOutbound.VTable = .{ .logger = rootLogger, .heartbeat = rootHeartbeat, .metrics = rootMetrics };

    fn rootMetrics(ptr: *anyopaque, _: interceptor.MetricsInput, _: interceptor.ActivityOutbound.Next) metrics_mod.Handler {
        const ctx: *const Context = @ptrCast(@alignCast(ptr));
        return ctx.metrics_;
    }

    fn rootLogger(ptr: *anyopaque, _: interceptor.LoggerInput, _: interceptor.ActivityOutbound.Next) log.Logger {
        const ctx: *const Context = @ptrCast(@alignCast(ptr));
        return ctx.logger_;
    }

    fn rootHeartbeat(ptr: *anyopaque, input: interceptor.HeartbeatInput, _: interceptor.ActivityOutbound.Next) void {
        const ctx: *const Context = @ptrCast(@alignCast(ptr));
        const sink = ctx.heartbeat_sink orelse return;
        sink.record(sink.context, input.details);
    }

    /// Fails the activity with a failure you describe. Return the error this gives back.
    /// The `a.details` list and the `a.cause` chain are copied into `allocator()` memory
    /// here, so they may live on the stack; strings and payload data must outlive the
    /// function, as `allocator()` memory does. The failure's stack trace is the return trace
    /// of the error the activity function returns (see `worker.Options.failure_stack_traces`).
    pub fn fail(ctx: *Context, a: failure_mod.Application) error{ApplicationFailure} {
        const app = failure_internal.keep(ctx.arena, a) catch blk: {
            ctx.logger_.warn("out of memory copying the details and cause of an activity failure; the failure is sent without them", .{ .message = a.message });
            var bare = a;
            bare.details = &.{};
            bare.cause = null;
            break :blk bare;
        };
        ctx.pending_failure = app;
        return error.ApplicationFailure;
    }

    /// Ends the activity's function without completing the activity: it stays running on the
    /// server until something completes it with the client (`Client.completeActivity`,
    /// `failActivity`, or `reportActivityCancellation`, by `info().task_token` or by ID), or
    /// until it times out. Return the error this gives back. The worker keeps nothing for
    /// the activity afterwards, so heartbeats and cancellation go through the client
    /// (`Client.recordActivityHeartbeat`). Local activities can't complete asynchronously:
    /// one that tries fails without retrying.
    pub fn completeAsync(ctx: *Context) error{CompleteAsync} {
        _ = ctx;
        return error.CompleteAsync;
    }

    /// Reports that the activity is alive, with progress `details` (any value the converter
    /// encodes, or `{}` for none). A later attempt reads the last details with
    /// `heartbeatDetails`. Heartbeats are throttled by the worker, so calling this often is
    /// cheap: details are encoded by the codecs and stored externally only for heartbeats that
    /// are sent, and a failed or canceled attempt sends its latest first. To report several
    /// values, pass a struct.
    pub fn heartbeat(ctx: *Context, details: anytype) void {
        const sink = ctx.heartbeat_sink orelse return;
        // The worker cancels an activity's task once, and a heartbeat returns nothing: a wait
        // in here that took the cancel would lose it, leaving the activity running for good.
        // Even an allocation can wait (in Debug, std's stack capture locks its debug info).
        // Blocked, the cancel reaches the activity's next wait instead.
        const prev = ctx.io_.swapCancelProtection(.blocked);
        defer _ = ctx.io_.swapCancelProtection(prev);
        var scratch: std.heap.ArenaAllocator = .init(sink.gpa);
        defer scratch.deinit();
        if (@TypeOf(details) == void) return ctx.outboundNext().heartbeat(.{ .details = &.{} });
        const payload = converter.toPayloadWithContext(scratch.allocator(), ctx.resultConverterContext(), details) catch {
            ctx.logger_.warn("dropping a heartbeat: its details could not be encoded", .{});
            return;
        };
        ctx.outboundNext().heartbeat(.{ .details = &.{payload} });
    }

    /// Whether the previous attempt heartbeated with details.
    pub fn hasHeartbeatDetails(ctx: *const Context) bool {
        return ctx.heartbeat_details.len > 0;
    }

    /// The previous attempt's last heartbeat details, decoded as `T` into the activity's
    /// memory.
    pub fn heartbeatDetails(ctx: *Context, comptime T: type) error{ NoHeartbeatDetails, OutOfMemory, InvalidPayload, UnknownEncoding }!T {
        if (ctx.heartbeat_details.len == 0) return error.NoHeartbeatDetails;
        // Cancels blocked, as in `heartbeat`: the decode can't return the error.
        const prev = ctx.io_.swapCancelProtection(.blocked);
        defer _ = ctx.io_.swapCancelProtection(prev);
        return converter.fromPayloadWithContext(T, ctx.arena, ctx.resultConverterContext(), ctx.heartbeat_details[0]) catch |err| switch (err) {
            error.WrongArgumentCount => error.InvalidPayload,
            else => |e| e,
        };
    }

    /// Every payload of the previous attempt's last heartbeat, in order, undecoded; empty on
    /// a first attempt or when it heartbeated without details. Use this when that attempt
    /// may have sent several payloads, such as a worker in another language; `heartbeatDetails`
    /// reads only the first. The payloads live as long as the activity's memory; decode each
    /// with `get(T, ctx.allocator(), index)`.
    pub fn encodedHeartbeatDetails(ctx: *const Context) converter.EncodedValues {
        return .{ .payloads = ctx.heartbeat_details, .context = ctx.resultConverterContext() };
    }
};

/// What a worker registers: a name and a type-erased call that decodes arguments, runs the
/// function (on `receiver` for activities that are methods), and encodes the result.
pub const Registered = struct {
    name: []const u8,
    invoke: *const fn (receiver: ?*anyopaque, ctx: *Context, args: []const converter.Payload) anyerror!converter.Payload,
    receiver: ?*anyopaque = null,
};

/// Names an activity. `func` is `fn (*Context, args...) !Result`, or a method
/// `fn (*Self, *Context, args...) !Result` that the worker calls on an instance registered
/// with `registerActivityWith`. The result is a type that workflows pass to
/// `executeActivity` and workers pass to `registerActivity`.
///
/// Naming rules, enforced when a worker registers the activity:
/// - `name` is the activity type. One function may run under several names; the worker
///   registers and runs each separately. There is no option to forbid this, because each
///   extra name is written in code: a second Def, a pub alias in a struct passed to
///   `Worker.registerActivities` (`pub const legacyCharge = charge;` registers both names),
///   or one struct registered twice under different prefixes. A typical use keeps an old
///   type running for workflows that still schedule it.
/// - A worker holds each name once: registering a name again returns
///   `error.AlreadyRegistered`.
/// - Names starting with "__temporal_" belong to the SDK and return
///   `error.ReservedActivityName`.
/// - `Worker.registerActivityAs`, `Worker.registerActivityImpl` and
///   `testing.WorkflowEnvironment.registerActivityAs` register another implementation under
///   an existing Def's name, such as a test double.
/// - `defs` names each activity method of a struct as the prefix plus the method name, and
///   `Worker.registerActivities` registers the names of that same `defs` value.
pub fn Def(comptime name: []const u8, comptime func: anytype) type {
    const F = @TypeOf(func);
    const params = @typeInfo(F).@"fn".param_types;
    const bound = params.len >= 2 and params[0] != *Context and params[1] == *Context;
    if (!bound and (params.len == 0 or params[0] != *Context))
        @compileError("activity " ++ name ++ " must take *temporal.activity.Context first, or a receiver pointer and then *temporal.activity.Context");
    const Ret = @typeInfo(F).@"fn".return_type.?;
    return struct {
        pub const activity_name = name;
        pub const function = func;
        /// The type activities that are methods are bound to; `void` for plain functions.
        pub const Receiver = if (bound) @typeInfo(params[0].?).pointer.child else void;
        pub const Args = ArgsAfter(F, if (bound) 2 else 1);
        pub const Result = switch (@typeInfo(Ret)) {
            .error_union => |eu| eu.payload,
            else => Ret,
        };

        pub fn invoke(receiver: ?*anyopaque, ctx: *Context, payloads: []const converter.Payload) anyerror!converter.Payload {
            // Cancels blocked, as in `Context.heartbeat`: the decode can't return the error.
            const args = blk: {
                const prev = ctx.io_.swapCancelProtection(.blocked);
                defer _ = ctx.io_.swapCancelProtection(prev);
                break :blk try converter.fromPayloadsWithContext(Args, ctx.arena, ctx.converterContext(), payloads);
            };
            return converter.toPayloadWithContext(ctx.arena, ctx.resultConverterContext(), try call(receiver, ctx, args));
        }

        /// Calls the function directly (receiver ignored for plain functions).
        pub fn call(receiver: ?*anyopaque, ctx: *Context, args: Args) Ret {
            if (bound) {
                const r: *Receiver = @ptrCast(@alignCast(receiver.?));
                return @call(.auto, func, .{ r, ctx } ++ args);
            }
            return @call(.auto, func, .{ctx} ++ args);
        }

        /// The registration for a plain function. Activities that are methods are registered
        /// with `with`.
        pub const registered: Registered = if (bound)
            @compileError("activity " ++ name ++ " is a method; register it with registerActivityWith and an instance")
        else
            .{ .name = name, .invoke = invoke };

        /// The registration binding a method activity to `receiver`, which must outlive the
        /// worker.
        pub fn with(receiver: *Receiver) Registered {
            return .{ .name = name, .invoke = invoke, .receiver = receiver };
        }
    };
}

/// How `defs` names a struct's activity methods.
pub const StructOptions = struct {
    /// Prepended to each method name to form its activity type, for example "Billing." to
    /// register `charge` as "Billing.charge".
    prefix: []const u8 = "",
};

/// The activity Defs for the activity methods of struct `T`, each named `options.prefix`
/// plus the method name. Workflows call them as fields of the result, and workers register
/// the same value with `Worker.registerActivities`, so both sides use the same names:
///
///     pub const billing = activity.defs(Billing, .{ .prefix = "Billing." });
///     _ = try ctx.executeActivity(billing.charge, options, .{order}).get();
///     try worker.registerActivities(&billing_impl, billing);
///
/// Every pub fn shaped `fn (*T, *Context, args...) !Result` (or taking `*const T`) that
/// returns an error union is an activity method, except the dynamic activity shape
/// `fn (*T, *Context, converter.EncodedValues) !Result`, which is skipped so the struct can
/// also hold its dynamic fallback (register that with `registerDynamicActivityWith`). The
/// arguments and result of an activity method must be convertible by the payload converter;
/// one that isn't is a compile error naming the method and the type, so a helper of that
/// shape, such as `fn (*T, *Context, *std.Io.Writer) !void`, must not be pub. Other pub
/// declarations, such as constants, `init`, functions without a `*Context` second
/// parameter, or functions that can't fail, are skipped. A pub alias of an activity method
/// is an activity under the alias's name too. A struct with no activity method is a compile
/// error.
///
/// No pub declaration of `T` may depend on `defs(T, ...)`: finding `T`'s methods reads the
/// type of each pub declaration of `T`, so such a declaration depends on itself and fails to
/// compile with a dependency loop. That covers a pub `defs(T, ...)` constant inside `T` and a
/// pub declaration reading a non-pub one. Declaring the result outside `T` is always safe. A
/// file used as the struct follows the same rule at its top level.
pub fn defs(comptime T: type, comptime options: StructOptions) MethodDefs(T, options) {
    return .{};
}

/// The type of `defs(T, options)`: one comptime field per activity method, holding its Def.
pub fn MethodDefs(comptime T: type, comptime options: StructOptions) type {
    const names = activityMethodNames(T);
    var attrs: [names.len]std.lang.Type.Struct.FieldAttributes = undefined;
    for (names, &attrs) |method, *attr| {
        const D = Def(options.prefix ++ method, @field(T, method));
        attr.* = .{ .@"comptime" = true, .default_value_ptr = &D };
    }
    return @Struct(.auto, null, names, &@splat(type), &attrs);
}

fn activityMethodNames(comptime T: type) []const []const u8 {
    return ActivityMethods(T).names;
}

/// T's activity method names, found and checked in a container-level constant so the
/// check is one comptime evaluation with a branch budget of its own.
fn ActivityMethods(comptime T: type) type {
    return struct {
        const names: []const []const u8 = blk: {
            const info = switch (@typeInfo(T)) {
                .@"struct" => |s| s,
                else => @compileError("activity.defs and registerActivities take a struct type, not " ++ @typeName(T)),
            };
            // One set per direction across all methods: a type proved convertible for one
            // method isn't walked again for the next.
            var decoded: converter.ConvertibleTypes = .{};
            var encoded: converter.ConvertibleTypes = .{};
            var found: []const []const u8 = &.{};
            for (info.decl_names) |name| {
                const F = @TypeOf(@field(T, name));
                if (!isActivityMethod(T, F)) continue;
                checkConvertible(T, name, F, &decoded, &encoded);
                found = found ++ .{name};
            }
            if (found.len == 0)
                @compileError(@typeName(T) ++ " has no activity methods: give it a pub fn (*" ++ @typeName(T) ++ ", *temporal.activity.Context, args...) !Result");
            const array = found[0..found.len].*;
            break :blk &array;
        };
    };
}

fn isActivityMethod(comptime T: type, comptime F: type) bool {
    const f = switch (@typeInfo(F)) {
        .@"fn" => |f| f,
        else => return false,
    };
    if (f.is_generic or f.param_types.len < 2) return false;
    const fallible = if (f.return_type) |R| @typeInfo(R) == .error_union else false;
    const dynamic = f.param_types.len == 3 and f.param_types[2] == converter.EncodedValues;
    return fallible and !dynamic and (f.param_types[0] == *T or f.param_types[0] == *const T) and f.param_types[1] == *Context;
}

fn checkConvertible(comptime T: type, comptime method: []const u8, comptime F: type, comptime decoded: *converter.ConvertibleTypes, comptime encoded: *converter.ConvertibleTypes) void {
    const f = @typeInfo(F).@"fn";
    const what = @typeName(T) ++ "." ++ method;
    const fix = "; if it is a helper rather than an activity, make it non-pub";
    for (f.param_types[2..], 3..) |P, i| {
        if (converter.unconvertibleTypeShared(P.?, .decode, decoded)) |bad| @compileError(std.fmt.comptimePrint(
            "activity method {s}: parameter {d} type {s} can't be decoded by the payload converter (because of {s}){s}",
            .{ what, i, @typeName(P.?), @typeName(bad), fix },
        ));
    }
    const R = @typeInfo(f.return_type.?).error_union.payload;
    if (converter.unconvertibleTypeShared(R, .encode, encoded)) |bad| @compileError(std.fmt.comptimePrint(
        "activity method {s}: result type {s} can't be encoded by the payload converter (because of {s}){s}",
        .{ what, @typeName(R), @typeName(bad), fix },
    ));
}

/// Defines a dynamic activity: one function that runs every activity type the worker has no
/// `Def` registered for. `func` is `fn (*Context, converter.EncodedValues) !Result`, or a
/// method `fn (*Self, *Context, converter.EncodedValues) !Result` bound with
/// `registerDynamicActivityWith`. It reads the type it runs as from `ctx.info().activity_type`
/// and decodes its arguments itself. The result is a type workers pass to
/// `registerDynamicActivity`.
pub fn DynamicDef(comptime func: anytype) type {
    const F = @TypeOf(func);
    const bad = "a dynamic activity must be fn (*temporal.activity.Context, temporal.converter.EncodedValues) !Result, or a method taking a receiver pointer first, not " ++ @typeName(F);
    const params = switch (@typeInfo(F)) {
        .@"fn" => |f| f.param_types,
        else => @compileError(bad),
    };
    const bound = params.len == 3 and params[0] != *Context and params[1] == *Context and params[2] == converter.EncodedValues;
    if (!bound and !(params.len == 2 and params[0] == *Context and params[1] == converter.EncodedValues))
        @compileError(bad);
    const Ret = @typeInfo(F).@"fn".return_type.?;
    return struct {
        pub const function = func;
        /// The type a dynamic activity that is a method is bound to; `void` for a plain
        /// function.
        pub const Receiver = if (bound) @typeInfo(params[0].?).pointer.child else void;
        pub const Result = switch (@typeInfo(Ret)) {
            .error_union => |eu| eu.payload,
            else => Ret,
        };

        pub fn invoke(receiver: ?*anyopaque, ctx: *Context, payloads: []const converter.Payload) anyerror!converter.Payload {
            return converter.toPayloadWithContext(ctx.arena, ctx.resultConverterContext(), try call(receiver, ctx, .{ .payloads = payloads, .context = ctx.converterContext() }));
        }

        /// Calls the function directly (receiver ignored for plain functions).
        pub fn call(receiver: ?*anyopaque, ctx: *Context, args: converter.EncodedValues) Ret {
            if (bound) {
                const r: *Receiver = @ptrCast(@alignCast(receiver.?));
                return func(r, ctx, args);
            }
            return func(ctx, args);
        }

        /// The registration for a plain function; its name is empty because it answers to
        /// every unregistered type. A method is registered with `with`.
        pub const registered: Registered = if (bound)
            @compileError("this dynamic activity is a method; register it with registerDynamicActivityWith and an instance")
        else
            .{ .name = "", .invoke = invoke };

        /// The registration binding a method to `receiver`, which must outlive the worker.
        pub fn with(receiver: *Receiver) Registered {
            return .{ .name = "", .invoke = invoke, .receiver = receiver };
        }
    };
}

/// The parameter types after the context, as a tuple type.
pub fn ArgsOf(comptime F: type) type {
    return ArgsAfter(F, 1);
}

fn ArgsAfter(comptime F: type, comptime skip: usize) type {
    const params = @typeInfo(F).@"fn".param_types;
    var types: [params.len - skip]type = undefined;
    for (params[skip..], &types) |p, *t| t.* = p.?;
    return @Tuple(&types);
}

test "Def decodes arguments, calls the function, and encodes the result" {
    const S = struct {
        fn greet(ctx: *Context, name: []const u8) ![]const u8 {
            return ctx.allocator().print("Hello {s}!", .{name});
        }
    };
    const Greet = Def("Activity", S.greet);
    try std.testing.expectEqualStrings("Activity", Greet.activity_name);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ctx: Context = .{ .arena = a, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    const args = try converter.toPayloads(a, .{@as([]const u8, "World")});
    const out = try Greet.invoke(null, &ctx, args.items);
    try std.testing.expectEqualStrings("\"Hello World!\"", out.data);
}

test "Def binds methods to a receiver" {
    const Activities = struct {
        greeting: []const u8,
        fn say(a: *@This(), ctx: *Context, name: []const u8) ![]const u8 {
            return ctx.allocator().print("{s} {s}!", .{ a.greeting, name });
        }
    };
    const Say = Def("SayGreeting", Activities.say);
    try std.testing.expect(Say.Receiver == Activities);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var impl: Activities = .{ .greeting = "Hello" };
    var ctx: Context = .{ .arena = a, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    const reg = Say.with(&impl);
    const args = try converter.toPayloads(a, .{@as([]const u8, "World")});
    const out = try reg.invoke(reg.receiver, &ctx, args.items);
    try std.testing.expectEqualStrings("\"Hello World!\"", out.data);
}

test "defs names each activity method with the prefix and skips other pub declarations" {
    const Billing = struct {
        fee: u32,

        pub const currency = "EUR";
        // Not pub, so finding the activity methods doesn't read it (see `defs`).
        const own = defs(@This(), .{ .prefix = "Own." });

        pub fn init(fee: u32) @This() {
            return .{ .fee = fee };
        }

        // zlinter-disable no_inferred_error_unions - test activity struct exercising inferred user signatures
        pub fn charge(b: *@This(), ctx: *Context, amount: u32) !u32 {
            _ = ctx;
            return amount + b.fee;
        }

        pub fn refund(b: *const @This(), ctx: *Context, amount: u32) !u32 {
            _ = ctx;
            return amount - b.fee;
        }
        // zlinter-enable no_inferred_error_unions

        pub fn total(b: *@This(), amount: u32) u32 {
            return amount + b.fee;
        }

        pub fn feeFor(b: *@This(), ctx: *Context, amount: u32) u32 {
            _ = ctx;
            return amount * b.fee;
        }

        pub const bill = charge;

        fn audit(b: *@This(), ctx: *Context) !void {
            _ = b;
            _ = ctx;
        }
    };
    const plain = defs(Billing, .{});
    try std.testing.expectEqualStrings("charge", plain.charge.activity_name);
    try std.testing.expectEqualStrings("refund", plain.refund.activity_name);
    try std.testing.expectEqualStrings("bill", plain.bill.activity_name);
    try std.testing.expect(!@hasField(@TypeOf(plain), "feeFor"));
    try std.testing.expectEqual(3, @typeInfo(@TypeOf(plain)).@"struct".field_names.len);
    try std.testing.expectEqualStrings("Own.charge", Billing.own.charge.activity_name);

    const acts = defs(Billing, .{ .prefix = "Billing." });
    try std.testing.expectEqualStrings("Billing.charge", acts.charge.activity_name);
    try std.testing.expectEqualStrings("Billing.refund", acts.refund.activity_name);
    try std.testing.expect(acts.charge.Receiver == Billing);
    try std.testing.expect(acts.refund.Receiver == Billing);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var impl: Billing = .init(5);
    var ctx: Context = .{ .arena = a, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    const args = try converter.toPayloads(a, .{@as(u32, 10)});
    const charged = acts.charge.with(&impl);
    try std.testing.expectEqualStrings("15", (try charged.invoke(charged.receiver, &ctx, args.items)).data);
    const refunded = acts.refund.with(&impl);
    try std.testing.expectEqualStrings("5", (try refunded.invoke(refunded.receiver, &ctx, args.items)).data);
}

test "defs skips the dynamic activity shape and non-pub helpers that take the context" {
    const Reports = struct {
        title: []const u8,

        // zlinter-disable no_inferred_error_unions - test activity struct exercising inferred user signatures
        pub fn render(r: *@This(), ctx: *Context, rows: []const u32) ![]const u8 {
            var out: std.Io.Writer.Allocating = .init(ctx.allocator());
            try r.writeHeader(ctx, &out.writer);
            for (rows) |row| try out.writer.print("{d}\n", .{row});
            return out.written();
        }

        pub fn fallback(r: *@This(), ctx: *Context, args: converter.EncodedValues) ![]const u8 {
            _ = r;
            return ctx.allocator().print("{s} with {d} arguments", .{ ctx.info().activity_type, args.len() });
        }
        // zlinter-enable no_inferred_error_unions

        fn writeHeader(r: *@This(), ctx: *Context, out: *std.Io.Writer) !void {
            _ = ctx;
            try out.print("{s}\n", .{r.title});
        }
    };
    const acts = defs(Reports, .{ .prefix = "Reports." });
    try std.testing.expectEqual(1, @typeInfo(@TypeOf(acts)).@"struct".field_names.len);
    try std.testing.expectEqualStrings("Reports.render", acts.render.activity_name);
    try std.testing.expect(DynamicDef(Reports.fallback).Receiver == Reports);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var impl: Reports = .{ .title = "Totals" };
    var ctx: Context = .{ .arena = a, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    const args = try converter.toPayloads(a, .{@as([]const u32, &.{ 1, 2 })});
    const rendered = acts.render.with(&impl);
    try std.testing.expectEqualStrings("\"Totals\\n1\\n2\\n\"", (try rendered.invoke(rendered.receiver, &ctx, args.items)).data);
}

test "defs checks methods sharing a large nested record without raising the branch quota" {
    const Address = struct {
        line1: []const u8,
        line2: ?[]const u8 = null,
        city: []const u8,
        region: ?[]const u8 = null,
        postal_code: []const u8,
        country: enum { de, fr, nl, us },
    };
    const Money = struct { amount_minor: i64, currency: [3]u8 };
    const Item = struct {
        sku: []const u8,
        name: []const u8,
        quantity: u32,
        unit_price: Money,
        discount: ?Money = null,
        tags: []const []const u8 = &.{},
    };
    const Order = struct {
        id: []const u8,
        customer_id: []const u8,
        customer_email: []const u8,
        status: enum { draft, placed, paid, shipped, delivered, cancelled },
        billing: Address,
        shipping: Address,
        return_to: ?Address = null,
        items: []const Item,
        subtotal: Money,
        tax: Money,
        shipping_fee: Money,
        total: Money,
        coupon: ?[]const u8 = null,
        notes: ?[]const u8 = null,
        gift: bool = false,
        placed_at_unix_ms: ?i64 = null,
        paid_at_unix_ms: ?i64 = null,
        priority: u8 = 0,
        weight_grams: u32 = 0,
        history: []const struct { status: []const u8, at_unix_ms: i64 } = &.{},
    };
    const Shop = struct {
        // zlinter-disable no_inferred_error_unions - test activity struct exercising inferred user signatures
        pub fn place(s: *@This(), ctx: *Context, o: Order) !Order {
            _ = s;
            _ = ctx;
            return o;
        }
        pub fn pay(s: *@This(), ctx: *Context, o: Order, by: Money) !Order {
            _ = s;
            _ = ctx;
            var paid = o;
            paid.status = .paid;
            paid.total = by;
            return paid;
        }
        pub fn ship(s: *@This(), ctx: *Context, o: Order, to: ?Address) !Order {
            _ = s;
            _ = ctx;
            var shipped = o;
            shipped.status = .shipped;
            if (to) |a| shipped.shipping = a;
            return shipped;
        }
        pub fn cancel(s: *@This(), ctx: *Context, o: Order, reason: []const u8) !Order {
            _ = s;
            _ = ctx;
            _ = reason;
            var cancelled = o;
            cancelled.status = .cancelled;
            return cancelled;
        }
        pub fn lines(s: *@This(), ctx: *Context, orders: []const Order) ![]const Item {
            _ = s;
            _ = ctx;
            return if (orders.len > 0) orders[0].items else &.{};
        }
        // zlinter-enable no_inferred_error_unions
    };
    const acts = defs(Shop, .{ .prefix = "Shop." });
    try std.testing.expectEqual(5, @typeInfo(@TypeOf(acts)).@"struct".field_names.len);
    try std.testing.expectEqualStrings("Shop.ship", acts.ship.activity_name);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var impl: Shop = .{};
    var ctx: Context = .{ .arena = a, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    const home: Address = .{ .line1 = "1 Main St", .city = "Springfield", .postal_code = "12345", .country = .us };
    const zero: Money = .{ .amount_minor = 0, .currency = "USD".* };
    const order: Order = .{
        .id = "o-1",
        .customer_id = "c-1",
        .customer_email = "c@example.com",
        .status = .placed,
        .billing = home,
        .shipping = home,
        .items = &.{.{ .sku = "s-1", .name = "Widget", .quantity = 2, .unit_price = zero }},
        .subtotal = zero,
        .tax = zero,
        .shipping_fee = zero,
        .total = zero,
    };
    const args = try converter.toPayloads(a, .{ order, @as(?Address, null) });
    const shipping = acts.ship.with(&impl);
    const shipped = try converter.fromPayload(Order, a, try shipping.invoke(shipping.receiver, &ctx, args.items));
    try std.testing.expectEqual(.shipped, shipped.status);
    try std.testing.expectEqualStrings("Widget", shipped.items[0].name);
}

// A record of about 80 distinct nested types: each level is a struct of its own holding a
// pointer to the next. `tag` keeps two roots distinct so neither check is memoized away.
fn TestNode(comptime tag: u8, comptime n: usize) type {
    if (n == 0) return struct { leaf: u8 };
    return struct {
        id: u32,
        name: []const u8,
        next: ?*const TestNode(tag, n - 1),
    };
}

// About 20 activity methods taking and returning the record of `TestNode(tag, 79)`.
fn ManyMethods(comptime tag: u8) type {
    return struct {
        const R = TestNode(tag, 79);
        fn same(r: R) R {
            return r;
        }
        // zlinter-disable no_inferred_error_unions - test activity struct exercising inferred user signatures
        pub fn m01(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m02(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m03(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m04(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m05(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m06(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m07(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m08(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m09(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m10(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m11(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m12(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m13(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m14(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m15(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m16(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m17(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m18(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m19(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        pub fn m20(_: *@This(), _: *Context, r: R) !R {
            return same(r);
        }
        // zlinter-enable no_inferred_error_unions
    };
}

test "defs checks about 20 methods sharing a record of about 80 nested types" {
    const Big = ManyMethods(1);
    const acts = defs(Big, .{ .prefix = "Big." });
    try std.testing.expectEqual(20, @typeInfo(@TypeOf(acts)).@"struct".field_names.len);
    try std.testing.expectEqualStrings("Big.m20", acts.m20.activity_name);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var impl: Big = .{};
    var ctx: Context = .{ .arena = a, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    const leaf: TestNode(1, 77) = .{ .id = 77, .name = "leaf", .next = null };
    const root: Big.R = .{ .id = 79, .name = "root", .next = &.{ .id = 78, .name = "mid", .next = &leaf } };
    const args = try converter.toPayloads(a, .{root});
    const reg = acts.m07.with(&impl);
    const back = try converter.fromPayload(Big.R, a, try reg.invoke(reg.receiver, &ctx, args.items));
    try std.testing.expectEqual(79, back.id);
    try std.testing.expectEqualStrings("root", back.name);
    try std.testing.expectEqualStrings("leaf", back.next.?.next.?.name);
}

test "defs checks two large structs registered in one function" {
    const first = defs(ManyMethods(2), .{ .prefix = "First." });
    const second = defs(ManyMethods(3), .{ .prefix = "Second." });
    try std.testing.expectEqualStrings("First.m01", first.m01.activity_name);
    try std.testing.expectEqualStrings("Second.m20", second.m20.activity_name);
}

test "heartbeats reach the sink and details decode" {
    const Sink = struct {
        last: ?[]const u8 = null,
        fn record(p: *anyopaque, details: []const converter.Payload) void {
            const self: *@This() = @ptrCast(@alignCast(p));
            self.last = if (details.len > 0) std.testing.allocator.dupe(u8, details[0].data) catch null else null;
        }
    };
    var sink: Sink = .{};
    defer if (sink.last) |l| std.testing.allocator.free(l);
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const previous = try converter.toPayload(arena.allocator(), @as(i64, 5));
    var ctx: Context = .{
        .arena = arena.allocator(),
        .io_ = std.testing.io,
        .info_ = undefined,
        .logger_ = .{},
        .heartbeat_details = &.{previous},
        .heartbeat_sink = .{ .gpa = std.testing.allocator, .context = &sink, .record = Sink.record },
    };
    try std.testing.expect(ctx.hasHeartbeatDetails());
    try std.testing.expectEqual(@as(i64, 5), try ctx.heartbeatDetails(i64));
    ctx.heartbeat(@as(i64, 6));
    try std.testing.expectEqualStrings("6", sink.last.?);
}

test "a cancel reaches the activity's Io and records the first reason" {
    const S = struct {
        fn sleepForever(ctx: *Context) !void {
            while (true) try ctx.io().sleep(.fromSeconds(60), .awake);
        }
    };
    var ctx: Context = .{ .arena = std.testing.allocator, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    try std.testing.expectEqual(null, ctx.cancelReason());
    try std.testing.expectEqual(null, ctx.cancellationDetails());
    var task = try std.testing.io.concurrent(S.sleepForever, .{&ctx});
    try std.testing.expect(ctx.setCancelReason(.timed_out));
    try std.testing.expect(!ctx.setCancelReason(.canceled));
    try std.testing.expectError(error.Canceled, task.cancel(std.testing.io));
    try std.testing.expectEqual(CancelReason.timed_out, ctx.cancelReason().?);
    try std.testing.expectEqual(CancellationDetails{ .timed_out = true }, ctx.cancellationDetails().?);
}

test "setCancel records all cancellation details flags atomically and first cancel wins" {
    var ctx: Context = .{ .arena = std.testing.allocator, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    try std.testing.expectEqual(null, ctx.cancellationDetails());
    const combined: CancellationDetails = .{ .paused = true, .reset = true };
    try std.testing.expect(ctx.setCancel(.reset, combined));
    try std.testing.expect(!ctx.setCancel(.canceled, .{ .cancel_requested = true }));
    try std.testing.expectEqual(CancelReason.reset, ctx.cancelReason().?);
    try std.testing.expectEqual(combined, ctx.cancellationDetails().?);

    const all: CancellationDetails = .{
        .not_found = true,
        .cancel_requested = true,
        .paused = true,
        .timed_out = true,
        .worker_shutdown = true,
        .reset = true,
    };
    try std.testing.expectEqual(all, CancellationDetails.fromBits(all.toBits()));
    for (std.enums.values(CancelReason)) |reason| {
        var c: Context = .{ .arena = std.testing.allocator, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
        try std.testing.expect(c.setCancelReason(reason));
        try std.testing.expectEqual(CancellationDetails.fromReason(reason), c.cancellationDetails().?);
    }
}

test "DynamicDef hands the arguments over undecoded, to a function or a method" {
    const S = struct {
        fn echo(ctx: *Context, args: converter.EncodedValues) ![]const u8 {
            const name = try args.get([]const u8, ctx.allocator(), 0);
            return ctx.allocator().print("{s}: {s} ({d} args)", .{ ctx.info().activity_type, name, args.len() });
        }
        prefix: []const u8,
        fn method(s: *@This(), ctx: *Context, args: converter.EncodedValues) ![]const u8 {
            return ctx.allocator().print("{s}{d}", .{ s.prefix, try args.get(i64, ctx.allocator(), 0) });
        }
    };
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var info: Info = undefined;
    info.activity_type = "Anything";
    var ctx: Context = .{ .arena = a, .io_ = std.testing.io, .info_ = info, .logger_ = .{} };

    const Echo = DynamicDef(S.echo);
    const args = try converter.toPayloads(a, .{ @as([]const u8, "x"), @as(i64, 1) });
    const out = try Echo.registered.invoke(null, &ctx, args.items);
    try std.testing.expectEqualStrings("\"Anything: x (2 args)\"", out.data);

    var impl: S = .{ .prefix = "n=" };
    const reg = DynamicDef(S.method).with(&impl);
    const wrong = try converter.toPayloads(a, .{@as([]const u8, "x")});
    try std.testing.expectError(error.InvalidPayload, reg.invoke(reg.receiver, &ctx, wrong.items));
    const right = try converter.toPayloads(a, .{@as(i64, 7)});
    try std.testing.expectEqualStrings("\"n=7\"", (try reg.invoke(reg.receiver, &ctx, right.items)).data);
}

test "deadline is the earlier of the schedule-to-close and start-to-close ends" {
    var info: Info = .{ .activity_id = "1", .activity_type = "A", .task_queue = "q", .workflow_id = "w", .workflow_run_id = "r", .workflow_type = "W", .workflow_namespace = "default", .attempt = 1 };
    try std.testing.expectEqual(null, info.deadline());
    info.scheduled_time = .fromNanoseconds(100 * std.time.ns_per_s);
    info.started_time = .fromNanoseconds(110 * std.time.ns_per_s);
    try std.testing.expectEqual(null, info.deadline());

    info.schedule_to_close_timeout = .fromSeconds(60);
    try std.testing.expectEqual(@as(i96, 160 * std.time.ns_per_s), info.deadline().?.nanoseconds);

    info.start_to_close_timeout = .fromSeconds(30);
    try std.testing.expectEqual(@as(i96, 140 * std.time.ns_per_s), info.deadline().?.nanoseconds);
    info.start_to_close_timeout = .fromSeconds(90);
    try std.testing.expectEqual(@as(i96, 160 * std.time.ns_per_s), info.deadline().?.nanoseconds);

    info.schedule_to_close_timeout = null;
    try std.testing.expectEqual(@as(i96, 200 * std.time.ns_per_s), info.deadline().?.nanoseconds);
    // A timeout without the time it counts from can't be computed.
    info.started_time = null;
    try std.testing.expectEqual(null, info.deadline());
}

test "waitForWorkerStop returns once the worker stops, or error.Canceled after a cancel" {
    var stopped: Context = .{ .arena = std.testing.allocator, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    try std.testing.expect(!stopped.isWorkerStopping());
    var waiting = try std.testing.io.concurrent(Context.waitForWorkerStop, .{&stopped});
    stopped.notifyWorkerStop();
    try waiting.await(std.testing.io);
    try std.testing.expect(stopped.isWorkerStopping());
    try stopped.waitForWorkerStop();

    var canceled: Context = .{ .arena = std.testing.allocator, .io_ = std.testing.io, .info_ = undefined, .logger_ = .{} };
    var waiting_canceled = try std.testing.io.concurrent(Context.waitForWorkerStop, .{&canceled});
    try std.testing.expect(canceled.setCancelReason(.canceled));
    try std.testing.expectError(error.Canceled, waiting_canceled.await(std.testing.io));
    try std.testing.expect(!canceled.isWorkerStopping());
}
