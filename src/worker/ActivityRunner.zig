//! Runs a worker's activity tasks, from the bytes a poll returned to the completion the
//! worker reports: it tells a Start task from a Cancel, decodes the Start, tracks each activity
//! attempt by its task token so a Cancel or the worker's stop reaches it, runs the attempt on
//! a task of its own under a supervisor, and encodes and sends its result. Heartbeats are
//! throttled here, before the codecs and external storage see them: within a throttle window
//! only the latest details are kept, and the supervisor sends them when the window ends or
//! before a failed or canceled attempt's completion.
//!
//! `worker.Worker.run` builds one runner per run and feeds it from its activity poll loops,
//! each through a `Queue` of its own. Everything the runner asks of the outside goes through
//! a queue's `Link`: the completion, the heartbeat, and whether a paused or reset attempt was
//! also canceled. The worker's link forwards them to the core worker and the client.
//!
//! Internal: not reachable from `@import("temporal")`.
const ActivityRunner = @This();

const std = @import("std");
const proto = @import("../proto.zig");
const proto_time = @import("../proto_time.zig");
const converter = @import("../converter.zig");
const payload_pass = @import("../converter/storage.zig");
const failure_mod = @import("../failure.zig");
const failure_internal = @import("../failure/internal.zig");
const log_mod = @import("../log.zig");
const activity = @import("../activity.zig");
const client_mod = @import("../client.zig");
const propagation = @import("../propagation.zig");
const interceptor = @import("../interceptor.zig");
const metrics_mod = @import("../metrics.zig");
const Instance = @import("../workflow/Instance.zig");
const CancelBlockingAllocator = @import("../CancelBlockingAllocator.zig");
const io_tasks = @import("../io_tasks.zig");
const common = @import("common.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const task_pb = proto.coresdk.activity_task;
const result_pb = proto.coresdk.activity_result;
const bytesField = common.bytesField;
const varintField = common.varintField;
const registeredNames = common.registeredNames;

options: Options,
/// The attempts of every queue, and whether the worker is stopping.
running: RunningActivities = .{},

/// What the runner runs attempts with. Borrowed until `deinit`.
pub const Options = struct {
    /// Attempts and their memory come from it. Thread-safe.
    gpa: Allocator,
    /// Every attempt's `ctx.io()`. Per attempt the runner asks it for two tasks: the
    /// supervisor with `Io.Group.concurrent` on the queue's group, then, from the
    /// supervisor, the attempt's own task with `Io.concurrent`.
    io: Io,
    namespace: []const u8,
    codecs: []const converter.PayloadCodec = &.{},
    /// Experimental: drivers borrowed; see `client.Options.external_storage`.
    external_storage: ?converter.ExternalStorage = null,
    propagators: []const propagation.ContextPropagator = &.{},
    failure_converter: ?converter.FailureConverter = null,
    encode_failure_attributes: bool = false,
    /// Each attempt's `ctx.metrics()` records through it, with the attempt's attributes.
    metrics: metrics_mod.Handler = .noop,
    interceptors: []const interceptor.Worker = &.{},
    failure_stack_traces: bool = true,
    /// The runner's own records and each attempt's `ctx.logger()` go to it.
    logger: log_mod.Sink = .std_log,
    activities: *const std.StringHashMapUnmanaged(activity.Registered),
    /// Runs activity types with no entry in `activities`, if set.
    dynamic_activity: ?activity.Registered = null,
    /// The session activities of the worker's session host, looked up before `activities`.
    sessions: ?SessionLookup = null,
    /// What `ctx.client()` returns in an attempt. The runner never calls it.
    client: ?*client_mod.Client = null,
    /// As `worker.Options.default_heartbeat_throttle_interval`: the runner's own throttle
    /// window for an attempt with no heartbeat timeout.
    default_heartbeat_throttle_interval: Io.Duration = .fromSeconds(30),
    /// As `worker.Options.max_heartbeat_throttle_interval`: the longest window.
    max_heartbeat_throttle_interval: Io.Duration = .fromSeconds(60),
};

/// Finds a session activity by its type. Thread-safe.
pub const SessionLookup = struct {
    ptr: *anyopaque,
    registered: *const fn (ptr: *anyopaque, activity_type: []const u8) ?activity.Registered,
};

/// A polled, serialized coresdk.activity_task.ActivityTask and what owns its bytes.
pub const Task = struct {
    bytes: []const u8,
    /// Two words, so a core byte array (array, runtime) or a heap slice (pointer, length) is
    /// handed over without an allocation.
    owner: [2]usize,
    /// Called exactly once per task received, from any thread, after the runner's last read
    /// of `bytes`. A Start's bytes are kept until its completion is sent: the completion's
    /// task token borrows them.
    release: *const fn (owner: [2]usize) void,

    fn deinit(t: Task) void {
        t.release(t.owner);
    }
};

/// What a queue's attempts ask of the outside. Thread-safe. Each call mirrors the core or
/// client call it stands for; the runner retries and logs as it would for those.
pub const Link = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const CompleteError = error{ OutOfMemory, CompletionFailed };

    pub const VTable = struct {
        /// Hands over a serialized coresdk.ActivityTaskCompletion, read only during the call.
        /// The cell the call waits in comes from `gpa`. `error.OutOfMemory` means nothing was
        /// handed over: the runner calls once more with a 256-byte cell on its stack and no
        /// `rejection`. On `error.CompletionFailed`, `rejection` (if given) receives the
        /// reason, allocated from `gpa`.
        complete: *const fn (ptr: *anyopaque, gpa: Allocator, completion: []const u8, rejection: ?*?[]u8) CompleteError!void,
        /// Records a serialized coresdk.ActivityHeartbeat, its details already encoded.
        /// Called on the attempt's task (cancels blocked) or on the attempt's supervisor, never
        /// both at once for one token, never for a local activity, and never after `complete`
        /// for that token. On failure, `failure` (if given) receives the reason, allocated
        /// from `gpa`.
        heartbeat: *const fn (ptr: *anyopaque, gpa: Allocator, encoded: []const u8, failure: ?*?[]u8) error{HeartbeatFailed}!void,
        /// Whether the server has a cancel request for the attempt `task_token`, asked with a
        /// heartbeat of `details`, the attempt's latest details before the codecs (repeated
        /// so asking doesn't clear them), which the codecs encode under `context`. Memory
        /// comes from `arena`. Asked at most once per attempt, when a paused or reset attempt
        /// ends canceled.
        cancelRequested: *const fn (ptr: *anyopaque, arena: Allocator, task_token: []const u8, details: []const converter.Payload, context: *const converter.Context) interceptor.ClientError!bool,
    };

    fn complete(l: Link, gpa: Allocator, completion: []const u8, rejection: ?*?[]u8) CompleteError!void {
        return l.vtable.complete(l.ptr, gpa, completion, rejection);
    }

    fn heartbeat(l: Link, gpa: Allocator, encoded: []const u8, failure: ?*?[]u8) error{HeartbeatFailed}!void {
        return l.vtable.heartbeat(l.ptr, gpa, encoded, failure);
    }

    fn cancelRequested(l: Link, arena: Allocator, task_token: []const u8, details: []const converter.Payload, context: *const converter.Context) interceptor.ClientError!bool {
        return l.vtable.cancelRequested(l.ptr, arena, task_token, details, context);
    }
};

/// A runner with no attempts. Allocates nothing.
pub fn init(options: Options) ActivityRunner {
    return .{ .options = options };
}

/// Frees the runner. Call once the last `drain` of every queue has returned.
pub fn deinit(r: *ActivityRunner) void {
    r.running.map.deinit(r.options.gpa);
}

/// A queue for the tasks polled from `task_queue`, whose attempts reach the outside through
/// `link`. `task_queue` and what `link` points to must outlive the queue's last `drain`.
pub fn queue(r: *ActivityRunner, task_queue: []const u8, link: Link) Queue {
    return .{ .runner = r, .task_queue = task_queue, .link = link };
}

/// Tells every attempt the runner tracks, and every attempt it starts later, that the worker
/// is stopping (`activity.Context.isWorkerStopping`). Safe from any thread, allocates nothing;
/// calling it again does nothing more, and it can't be undone. It cancels nothing: cancels
/// come as Cancel tasks.
///
/// When it returns, every tracked attempt sees `isWorkerStopping()` (S3).
pub fn notifyStop(r: *ActivityRunner) void {
    r.running.mutex.lockUncancelable(r.options.io);
    defer r.running.mutex.unlock(r.options.io);
    // `receiveActivityTask` reads it after adding a run, under the same mutex, so each run is
    // notified by one side or the other.
    r.running.stopping = true;
    var it = r.running.map.valueIterator();
    while (it.next()) |activity_run| activity_run.*.ctx.notifyWorkerStop();
}

/// One poll loop's side of the runner. One thread at a time may call a queue's `receive` and
/// `drain`; different queues may be used at once. Don't copy or move it after its first
/// `receive`: its attempts point to it.
///
/// What a queue guarantees:
/// - S1: when `receive` returns for a Start, the attempt is tracked: a later Cancel for its
///   token, or `notifyStop`, reaches it; a `notifyStop` before it was already applied.
/// - S2: when `receive` returns for a Cancel, the attempt's cancel reason is set (the first
///   reason wins) and nothing was allocated; the attempt's supervisor cancels its task on
///   the supervisor's own thread.
/// - S4: `Link.complete` for a task token is called only after the attempt's task has ended,
///   or when it never started; no link call for that token follows it. When the completion
///   sent is a failure or a cancel, for whatever reason, the attempt's latest heartbeat
///   details not yet handed to `Link.heartbeat` are handed to it first: the core reports the
///   last details it was handed with a failure, and flushes them before a cancel.
/// - S5: when `drain` returns, every task received on the queue has been completed and
///   released.
/// - S6: a supervisor the Io has no thread for gives a retryable `no_thread_failure_type`
///   completion before `receive` returns; an attempt task it has no thread for gives it from
///   the supervisor. Neither runs interceptors or the activity.
/// - S7: the attempt's task runs with cancels blocked, except inside the inbound interceptor
///   chain and the activity function.
pub const Queue = struct {
    runner: *ActivityRunner,
    task_queue: []const u8,
    link: Link,
    /// The supervisors of this queue's attempts. Private to the queue: `Io.Group`'s `await`
    /// and `cancel` aren't thread-safe.
    group: Io.Group = .init,

    /// Takes one polled task, a Start or a Cancel, and owns it from here (see `Task.release`).
    /// A Start's attempt runs under a supervisor of its own; a Start that can't be decoded or
    /// tracked is failed and never runs. A Cancel is delivered to its attempt.
    pub fn receive(q: *Queue, task: Task) void {
        const r = q.runner;
        const run = receiveActivityTask(q, task) orelse return;
        // Each activity gets its own thread: `async` would run it inline in this loop once the
        // Io has as many busy threads as CPUs, running activities one at a time. The core's
        // activity slots bound how many run at once. Never run on this thread: the cancel for
        // an activity arrives in a later poll of this loop, as do other activities' tasks.
        q.group.concurrent(r.options.io, superviseActivity, .{ q, run }) catch
            finishActivity(q, run, noThreadForActivity(r.logger(), run));
    }

    /// Returns once every task received on this queue has been completed and released.
    pub fn drain(q: *Queue) void {
        q.group.await(q.runner.options.io) catch {
            // Group.await still joins every member on cancel
        };
    }
};

/// The client's codecs and external storage. Points into `r`.
fn pipeline(r: *const ActivityRunner) payload_pass.Pipeline {
    return .{ .codecs = r.options.codecs, .storage = if (r.options.external_storage) |*s| s else null };
}

/// A logger with no context fields on the runner's sink, for its own records.
fn logger(r: *const ActivityRunner) log_mod.Logger {
    return .{ .sink = r.options.logger };
}

/// The activities a worker is running, by task token, so a queue can deliver Cancel tasks to
/// them, and whether the worker is stopping. `receive` adds runs; each run's supervisor removes
/// and frees its own. A run is only touched by `receive` and `notifyStop` while holding `mutex`
/// and finding it in `map`.
const RunningActivities = struct {
    mutex: Io.Mutex = .init,
    /// Keys are the runs' task tokens, owned by the runs.
    map: std.StringHashMapUnmanaged(*RunningActivity) = .empty,
    /// Set by `notifyStop`; a run added later is told at once.
    stopping: bool = false,
};

/// One activity, from its Start task until its result is reported.
const RunningActivity = struct {
    /// The runner's gpa with cancels blocked around each call; backs arena.
    task_gpa: CancelBlockingAllocator,
    arena: std.heap.ArenaAllocator,
    polled: Task,
    /// The task queue of the core that polled the activity; outlives the run.
    task_queue: []const u8,
    task_token: []const u8,
    start: task_pb.Start,
    ctx: activity.Context,
    /// What the codecs see for this activity's payloads: its identity, set when the Start task
    /// is received, and once its header is decoded, `ctx.propagated_`.
    codec_context: converter.Context = .{},
    /// For an activity whose Start carries the caller's propagated Nexus context, what the
    /// codecs see for its result, failure and heartbeat details (`resultCodecContext`): the
    /// namespace, that Nexus context, and once its header is decoded, `ctx.propagated_`.
    /// Unused (`.nexus` null) otherwise. Written before the activity's task starts, as
    /// `codec_context` is.
    result_codec_context: converter.Context = .{},
    /// Set when the activity returns, a cancel arrives, or a heartbeat opens a throttle
    /// window; wakes the supervisor, its only waiter.
    wake: Io.Event = .unset,
    /// Set by `callActivity` before it sets `wake` for the last time.
    returned: std.atomic.Value(bool) = .init(false),
    /// The attempt's heartbeat sink. Here, not on the attempt's task, so the supervisor can
    /// end its windows and flush it.
    heartbeats: Heartbeats,

    /// The codec context of the activity's result, failure and heartbeat details.
    fn resultCodecContext(run: *const RunningActivity) *const converter.Context {
        return if (run.result_codec_context.nexus != null) &run.result_codec_context else &run.codec_context;
    }

    fn destroy(run: *RunningActivity, gpa: Allocator) void {
        run.heartbeats.deinit();
        run.arena.deinit();
        run.polled.deinit();
        gpa.destroy(run);
    }
};

// The declarations from here to `no_thread_failure_type` are pub for worker.zig's tests.

/// An activity task's token and kind, read from its bytes without decoding or allocating.
/// Borrows `bytes`.
pub const ActivityTaskHead = struct {
    token: []const u8,
    kind: union(enum) { start, cancel: Cancel },

    pub const Cancel = struct {
        reason: task_pb.ActivityCancelReason,
        /// Null when the Cancel carried no `details` submessage.
        details: ?activity.CancellationDetails = null,
    };

    /// Null without a token or a variant, or for malformed bytes.
    pub fn read(bytes: []const u8) ?ActivityTaskHead {
        const token = bytesField(bytes, 1) orelse return null;
        if (token.len == 0) return null;
        if (bytesField(bytes, 3) != null) return .{ .token = token, .kind = .start };
        // A Cancel with reason NOT_FOUND (0) and no details is empty on the wire.
        const cancel = bytesField(bytes, 4) orelse return null;
        const reason = varintField(cancel, 1) orelse 0;
        const details: ?activity.CancellationDetails = if (bytesField(cancel, 2)) |d| .{
            .not_found = (varintField(d, 1) orelse 0) != 0,
            .cancel_requested = (varintField(d, 2) orelse 0) != 0,
            .paused = (varintField(d, 3) orelse 0) != 0,
            .timed_out = (varintField(d, 4) orelse 0) != 0,
            .worker_shutdown = (varintField(d, 5) orelse 0) != 0,
            .reset = (varintField(d, 6) orelse 0) != 0,
        } else null;
        return .{ .token = token, .kind = .{ .cancel = .{
            .reason = @fromBackingInt(@as(i32, @bitCast(@as(u32, @truncate(reason))))),
            .details = details,
        } } };
    }
};

/// Room for `encodeFailedActivityCompletion`: the first 4 KiB build the failure, the rest
/// hold its encoding.
pub const failed_activity_completion_len = 3 * 4096;

/// A failed ActivityTaskCompletion for `token`, built and encoded in `buffer` without the
/// heap, for a worker out of memory. Null when it doesn't fit (a token or message longer than
/// about 7 KiB).
pub fn encodeFailedActivityCompletion(buffer: *[failed_activity_completion_len]u8, token: []const u8, failure: failure_mod.Application) ?[]const u8 {
    var fba: std.heap.FixedBufferAllocator = .init(buffer[0..4096]);
    const fa = fba.allocator();
    const f = failure_mod.application(fa, failure) catch return null;
    const completion: proto.coresdk.self.ActivityTaskCompletion = .{ .task_token = token, .result = .{ .status = .{ .failed = .{ .failure = f } } } };
    var writer: Io.Writer = .fixed(buffer[4096..]);
    completion.encode(&writer, fa) catch return null;
    return writer.buffered();
}

/// Completes the activity task `token` as failed with `failure`, without the heap: the core
/// keeps a task's slot until it is completed, and the likeliest reason to need this is
/// running out of memory. `token` must stay valid during the call.
fn failActivityTask(q: *Queue, token: []const u8, failure: failure_mod.Application) void {
    var buffer: [failed_activity_completion_len]u8 = undefined;
    const completion = encodeFailedActivityCompletion(&buffer, token, failure) orelse
        return q.runner.logger().err("Activity task token is too long to fail without memory; its slot stays held until the worker stops", .{ .TaskTokenLength = token.len });
    sendActivityCompletion(q, completion);
}

/// Hands an encoded ActivityTaskCompletion to the link. The link (the bridge, for the core)
/// allocates the cell it waits in before the core sees the completion, so on
/// `error.OutOfMemory` it is sent again with the cell on the stack (safe for the reason
/// `WorkflowRunner.sendCompletion` in worker.zig gives).
fn sendActivityCompletion(q: *Queue, completion: []const u8) void {
    const r = q.runner;
    var message: ?[]u8 = null;
    defer if (message) |m| r.options.gpa.free(m);
    q.link.complete(r.options.gpa, completion, &message) catch |err| switch (err) {
        error.OutOfMemory => {
            var cell: [256]u8 = undefined;
            var fba: std.heap.FixedBufferAllocator = .init(&cell);
            q.link.complete(fba.allocator(), completion, null) catch |e|
                r.logger().print(.err, "completing an activity task failed: {t}", .{e});
        },
        error.CompletionFailed => r.logger().print(.err, "completing an activity task failed: {f}", .{log_mod.escaped(message orelse @errorName(err))}),
    };
}

/// Fails the activity task `token` as retryable after running out of memory, with
/// `message_fmt` formatted on the stack (the plain text of `fallback` if it doesn't fit).
fn failActivityOutOfMemory(q: *Queue, token: []const u8, comptime message_fmt: []const u8, args: anytype, fallback: []const u8) void {
    var buf: [512]u8 = undefined;
    const message = std.mem.print(&buf, message_fmt, args) catch fallback;
    failActivityTask(q, token, .{ .message = message, .type = @errorName(error.OutOfMemory) });
}

/// Delivers a Cancel task to the run it names, if this worker is running it. Allocates
/// nothing, so a cancel reaches its activity however short of memory the worker is.
fn deliverActivityCancel(r: *ActivityRunner, token: []const u8, cancel: ActivityTaskHead.Cancel) void {
    const running = &r.running;
    running.mutex.lockUncancelable(r.options.io);
    defer running.mutex.unlock(r.options.io);
    const c = cancelReason(cancel.reason);
    const details = cancel.details orelse activity.CancellationDetails.fromReason(c);
    // A run that already finished has nothing to cancel.
    const target = running.map.get(token) orelse {
        r.logger().print(.debug, "a cancel task ({t}) arrived for an activity this worker is not running; ignoring it", .{c});
        return;
    };
    if (target.ctx.setCancel(c, details)) {
        r.logger().print(.debug, "activity {f}: cancel task received ({t}); waking its supervisor", .{ log_mod.escaped(target.start.activity_id), c });
        target.wake.set(r.options.io);
    } else r.logger().print(.debug, "activity {f}: cancel task received ({t}) after an earlier cancel ({t}); nothing to do", .{ log_mod.escaped(target.start.activity_id), c, target.ctx.cancelReason().? });
}

/// Takes a polled activity task. Returns a new run for a Start task, tracked in `running` so
/// cancels reach it; delivers a Cancel task to its run and returns null. A Start task that
/// can't be decoded or tracked is failed, so the core releases its slot, and never runs.
fn receiveActivityTask(q: *Queue, polled: Task) ?*RunningActivity {
    const r = q.runner;
    const running = &r.running;
    const task_queue = q.task_queue;
    // `head.token` borrows `polled`: every failure below that uses it comes before the free.
    const head = ActivityTaskHead.read(polled.bytes) orelse {
        r.logger().err("An activity task with no task token; it can't be completed", .{ .TaskQueue = task_queue });
        polled.deinit();
        return null;
    };
    switch (head.kind) {
        .cancel => |cancel| {
            deliverActivityCancel(r, head.token, cancel);
            polled.deinit();
            return null;
        },
        .start => {},
    }
    const run = r.options.gpa.create(RunningActivity) catch {
        r.logger().err("Out of memory receiving an activity task; failing it as retryable so the server retries it", .{ .TaskQueue = task_queue });
        failActivityTask(q, head.token, .{ .message = "the worker ran out of memory receiving the activity task", .type = @errorName(error.OutOfMemory) });
        polled.deinit();
        return null;
    };
    run.* = .{
        .task_gpa = .{ .io = r.options.io, .backing = r.options.gpa },
        .arena = undefined,
        .polled = polled,
        .task_queue = task_queue,
        .task_token = head.token,
        .start = .{},
        .ctx = .{ .arena = undefined, .io_ = r.options.io, .info_ = undefined, .logger_ = .{}, .client_ = r.options.client },
        // Completed below once the Start is decoded.
        .heartbeats = .{ .r = r, .link = q.link, .task_token = head.token, .codec_context = undefined, .interval = .zero, .last = &.{}, .last_arena = .init(r.options.gpa) },
    };
    run.arena = .init(run.task_gpa.allocator());
    var keep = false;
    defer if (!keep) run.destroy(r.options.gpa);

    var reader: Io.Reader = .fixed(polled.bytes);
    const task = task_pb.ActivityTask.decode(&reader, run.arena.allocator()) catch |err| {
        if (err == error.OutOfMemory) {
            r.logger().err("Out of memory decoding an activity task; failing it as retryable so the server retries it", .{ .TaskQueue = task_queue });
            failActivityTask(q, head.token, .{ .message = "the worker ran out of memory decoding the activity task", .type = @errorName(error.OutOfMemory) });
        } else {
            r.logger().err("Decoding an activity task failed; failing it as non-retryable", .{ .TaskQueue = task_queue, .Error = @errorName(err) });
            var buf: [256]u8 = undefined;
            const message = std.mem.print(&buf, "the worker couldn't decode the activity task: {t}", .{err}) catch "the worker couldn't decode the activity task";
            failActivityTask(q, head.token, .{ .message = message, .type = "ActivityTaskDecodeFailed", .non_retryable = true });
        }
        return null;
    };
    const start: ?task_pb.Start = if (task.variant) |v| switch (v) {
        .start => |s| s,
        .cancel => null,
    } else null;
    run.start = start orelse {
        r.logger().err("An activity task read as a Start decoded as something else; failing it as non-retryable", .{ .TaskQueue = task_queue });
        failActivityTask(q, head.token, .{ .message = "the worker couldn't decode the activity task: it holds no Start", .type = "ActivityTaskDecodeFailed", .non_retryable = true });
        return null;
    };
    // Set before anything can report the attempt: a failure the worker reports without
    // running the activity (no thread for it) is encoded in the activity's context too.
    const execution = run.start.workflow_execution orelse proto.temporal.api.common.v1.WorkflowExecution{};
    run.codec_context = .{
        .namespace = r.options.namespace,
        .workflow_id = execution.workflow_id,
        .workflow_type = run.start.workflow_type,
        .activity_type = run.start.activity_type,
        .activity_id = run.start.activity_id,
    };
    // A side effect's value is its workflow run's own: the workflow's worker codes it with the
    // run's identity, which is all this worker can know of it (its command has no header).
    if (run.start.is_local and std.mem.eql(u8, run.start.activity_type, Instance.side_effect_activity_type)) {
        run.codec_context.activity_type = "";
        run.codec_context.activity_id = "";
    }
    if (activityNexusContext(&run.start)) |n| run.result_codec_context = .{ .namespace = r.options.namespace, .nexus = n };
    run.heartbeats.codec_context = run.resultCodecContext();
    run.heartbeats.interval = heartbeatInterval(r.options, &run.start);
    const tracked = tracked: {
        running.mutex.lockUncancelable(r.options.io);
        defer running.mutex.unlock(r.options.io);
        running.map.put(r.options.gpa, run.task_token, run) catch break :tracked false;
        if (running.stopping) run.ctx.notifyWorkerStop();
        break :tracked true;
    };
    if (tracked) {
        keep = true;
        return run;
    }
    // Untracked, the run couldn't be interrupted by a cancel or the worker's shutdown, so it
    // doesn't run at all.
    r.logger().err("Out of memory tracking an activity for cancellation; failing it as retryable so the server retries it", .{ .ActivityID = run.start.activity_id });
    failActivityOutOfMemory(q, head.token, "the worker ran out of memory tracking activity {s} for cancellation", .{run.start.activity_id}, "the worker ran out of memory tracking the activity for cancellation");
    return null;
}

fn cancelReason(reason: task_pb.ActivityCancelReason) activity.CancelReason {
    return switch (reason) {
        .NOT_FOUND => .not_found,
        .CANCELLED => .canceled,
        .TIMED_OUT => .timed_out,
        .WORKER_SHUTDOWN => .worker_shutdown,
        .PAUSED => .paused,
        .RESET => .reset,
        _ => .canceled,
    };
}

/// Runs an activity on a task of its own, waits for it to return or for a cancel, cancels the
/// task through its `std.Io` on a cancel, and reports the result. Reporting happens here, not
/// on the activity's task, so a cancel arriving late can't interrupt the report. While it
/// waits, it ends the attempt's heartbeat windows, sending what they held back. Without a
/// thread for the activity the attempt fails with a retryable failure: run here, the activity
/// couldn't be canceled.
fn superviseActivity(q: *Queue, run: *RunningActivity) void {
    const r = q.runner;
    const io = r.options.io;
    const outcome = blk: {
        var task = io_tasks.concurrent(io, callActivity, .{ q, run }) catch break :blk noThreadForActivity(r.logger(), run);
        const reason = reason: {
            const prev = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(prev);
            while (true) {
                const deadline: Io.Timeout = if (run.heartbeats.windowEnd()) |end| .{ .deadline = end } else .none;
                run.wake.waitTimeout(io, deadline) catch |err| switch (err) {
                    error.Timeout => {
                        run.heartbeats.endWindow();
                        continue;
                    },
                    // Cancels are blocked.
                    error.Canceled => {},
                };
                // Unset before checking, so a set after the checks wakes the next wait.
                // An exchange, not `reset`'s plain store: it reads the latest set, so the
                // checks see what was written before it.
                _ = @atomicRmw(Io.Event, &run.wake, .Xchg, .unset, .acq_rel);
                if (run.ctx.cancelReason()) |reason| break :reason reason;
                if (run.returned.load(.acquire)) break :blk task.await(io);
                // A heartbeat opened a window: wait for its end too.
            }
        };
        r.logger().print(.debug, "activity {f}: canceling its task ({t})", .{ log_mod.escaped(run.start.activity_id), reason });
        const outcome = task.cancel(io);
        r.logger().print(.debug, "activity {f}: its task returned after the cancel", .{log_mod.escaped(run.start.activity_id)});
        break :blk outcome;
    };
    finishActivity(q, run, outcome);
}

/// The `failure.Application.type` of an activity attempt the worker had no thread for, so a
/// retry policy's non-retryable types can name it.
pub const no_thread_failure_type = "NoThreadAvailable";

/// The result of an activity attempt the worker's Io has no thread for: a retryable failure,
/// so the activity's retry policy runs it again.
fn noThreadForActivity(sdk_log: log_mod.Logger, run: *RunningActivity) error{OutOfMemory}!result_pb.ActivityExecutionResult {
    sdk_log.print(.warn, "no thread available for activity {f}; failing the attempt so it is retried", .{log_mod.escaped(run.start.activity_id)});
    const a = run.arena.allocator();
    return .{ .status = .{ .failed = .{ .failure = try failure_mod.application(a, .{
        .message = try a.print("the worker's Io has no thread free to run activity {s}", .{run.start.activity_id}),
        .type = no_thread_failure_type,
    }) } } };
}

/// Reports an activity's result to the link, then forgets and frees the run. Every run
/// `receiveActivityTask` returns ends here exactly once.
fn finishActivity(q: *Queue, run: *RunningActivity, outcome: error{OutOfMemory}!result_pb.ActivityExecutionResult) void {
    const r = q.runner;
    const running = &r.running;
    defer {
        running.mutex.lockUncancelable(r.options.io);
        _ = running.map.remove(run.task_token);
        running.mutex.unlock(r.options.io);
        run.destroy(r.options.gpa);
    }
    const a = run.arena.allocator();
    // Out of memory anywhere below, the task is still completed, as a retryable failure from
    // stack memory: the core holds its slot until it is. The defer above frees `run` after.
    var result = outcome catch return reportOutOfMemory(q, run);
    if (r.options.encode_failure_attributes) failure_mod.encodeAttributes(result_pb.ActivityExecutionResult, &result, a) catch
        return reportOutOfMemory(q, run);
    payload_pass.encodeMessage(result_pb.ActivityExecutionResult, &result, r.pipeline(), a, r.options.io, run.resultCodecContext(), &.{}) catch |err| {
        if (err == error.OutOfMemory) return reportOutOfMemory(q, run);
        // Report a failure without the payloads that couldn't be encoded or stored.
        const stored = err == error.StorageFailed;
        result = .{ .status = .{ .failed = .{
            .failure = failure_mod.application(a, .{
                .message = (if (stored)
                    a.print("storing the result of activity {s} in external storage failed: StorageFailed", .{run.start.activity_id})
                else
                    a.print("encoding the result of activity {s} with the client's codecs failed: {t}", .{ run.start.activity_id, err })) catch
                    return reportOutOfMemory(q, run),
                .type = if (stored) payload_pass.failure_type else "PayloadCodecFailed",
            }) catch return reportOutOfMemory(q, run),
            .cause = if (stored) .ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE else .ACTIVITY_TASK_FAILED_CAUSE_UNSPECIFIED,
        } } };
    };
    var encoded: Io.Writer.Allocating = .init(a);
    (proto.coresdk.self.ActivityTaskCompletion{ .task_token = run.task_token, .result = result }).encode(&encoded.writer, a) catch
        return reportOutOfMemory(q, run);
    // Decided by the status sent, which encoding may have turned into a failure.
    if (result.status) |status| switch (status) {
        .failed, .cancelled => run.heartbeats.flush(),
        .completed, .will_complete_async => {},
    };
    sendActivityCompletion(q, encoded.written());
}

/// Fails `run`'s task as retryable after running out of memory reporting its result, after
/// flushing its heartbeats (which may fail for want of memory too).
fn reportOutOfMemory(q: *Queue, run: *RunningActivity) void {
    run.heartbeats.flush();
    q.runner.logger().err("Out of memory reporting an activity; failing it as retryable so the server retries it", .{ .ActivityID = run.start.activity_id });
    failActivityOutOfMemory(q, run.task_token, "the worker ran out of memory reporting activity {s}", .{run.start.activity_id}, "the worker ran out of memory reporting the activity");
}

// `std.Io.Threaded` futures overrun their allocation for results aligned above 8; see
// `runNexusRequest` in worker.zig.
comptime {
    std.debug.assert(@alignOf(error{OutOfMemory}!result_pb.ActivityExecutionResult) <= @alignOf(usize));
}

/// Pub for worker.zig's test of its return type.
pub fn callActivity(q: *Queue, run: *RunningActivity) error{OutOfMemory}!result_pb.ActivityExecutionResult {
    const io = q.runner.options.io;
    defer {
        run.returned.store(true, .release);
        run.wake.set(io);
    }
    // The worker cancels an activity's task once. SDK code here can wait without returning
    // the error to the activity (in Debug even an allocation can: std's stack capture locks
    // its debug info and drops a cancel), so it runs with cancels blocked, and only the
    // activity's interceptors and function (`executeActivity`) see them.
    const prev = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prev);
    const a = run.arena.allocator();
    return executeActivity(q, run) catch |err| .{
        .status = .{ .failed = .{ .failure = try failure_mod.fromError(a, err) } },
    };
}

/// The throttle window of an attempt's heartbeats, as the core computes its own: 80% of the
/// heartbeat timeout, or the default interval without one, at most the maximum.
fn heartbeatInterval(options: Options, start: *const task_pb.Start) Io.Duration {
    const window: Io.Duration = if (proto_time.positiveDurationFromProto(start.heartbeat_timeout)) |timeout|
        // Widened: a timeout near the proto's longest overflows `i96` times 8.
        .{ .nanoseconds = @intCast(@divTrunc(@as(i128, timeout.nanoseconds) * 8, 10)) }
    else
        options.default_heartbeat_throttle_interval;
    return if (window.nanoseconds < options.max_heartbeat_throttle_interval.nanoseconds) window else options.max_heartbeat_throttle_interval;
}

/// Sends an activity's heartbeats to the link, which for the core reports them to the server.
/// They are throttled here, before the codecs and external storage, which would otherwise
/// encode and store details the core's own throttle then drops: a heartbeat with no window
/// open is sent and opens one; within it only the latest details are kept, and the attempt's
/// supervisor sends them when the window ends (`endWindow`) or before a failed or canceled
/// completion (`flush`).
const Heartbeats = struct {
    r: *ActivityRunner,
    link: Link,
    task_token: []const u8,
    codec_context: *const converter.Context,
    /// The window length. Zero: no window, every heartbeat is sent.
    interval: Io.Duration,
    /// Guards `last`, `last_arena`, `pending` and `window_end`. Never held across a codec, a
    /// driver or a link call, so a heartbeat inside a window never waits on I/O.
    mutex: Io.Mutex = .init,
    /// The latest details, before the codecs: the attempt's last heartbeat's, or those it
    /// started with. `last_arena` owns them once the attempt has heartbeated.
    last: []const converter.Payload,
    last_arena: std.heap.ArenaAllocator,
    /// `last` is newer than what the link was given.
    pending: bool = false,
    /// Counts the details `last` has held, so a failed send can tell whether they changed.
    last_version: u64 = 0,
    /// When the open window ends; null when none is open.
    window_end: ?Io.Clock.Timestamp = null,
    /// Held across a whole send, so the link never gets older details after newer ones.
    send_mutex: Io.Mutex = .init,

    fn deinit(h: *Heartbeats) void {
        h.last_arena.deinit();
    }

    /// The sink, on the attempt's task with cancels blocked (`activity.Context.heartbeat`).
    fn record(context: *anyopaque, details: []const proto.temporal.api.common.v1.Payload) void {
        const h: *Heartbeats = @ptrCast(@alignCast(context));
        const io = h.r.options.io;
        {
            h.mutex.lockUncancelable(io);
            defer h.mutex.unlock(io);
            if (!h.remember(details)) return;
            h.pending = true;
            if (h.interval.nanoseconds > 0) {
                const now: Io.Clock.Timestamp = .now(io, .awake);
                // A window whose end passed without the supervisor ending it (it is canceling
                // the task, which keeps heartbeating) is ended here.
                if (h.window_end) |end| if (now.compare(.lt, end)) return;
                h.window_end = h.windowFrom(now);
            }
        }
        h.send();
        if (h.interval.nanoseconds > 0) {
            const run: *RunningActivity = @fieldParentPtr("heartbeats", h);
            run.wake.set(io);
        }
    }

    /// Copies `details` into `last`; false, keeping the old `last`, out of memory. Call with
    /// `mutex` held.
    fn remember(h: *Heartbeats, details: []const converter.Payload) bool {
        // Copy before resetting: `details` may be the previous copy.
        var next: std.heap.ArenaAllocator = .init(h.r.options.gpa);
        const copy = next.allocator().alloc(converter.Payload, details.len) catch {
            next.deinit();
            return false;
        };
        for (details, copy) |d, *c| c.* = d.dupe(next.allocator()) catch {
            next.deinit();
            return false;
        };
        h.last_arena.deinit();
        h.last_arena = next;
        h.last = copy;
        h.last_version += 1;
        return true;
    }

    /// The end of a window opened at `now`. Saturating: any interval the options accept, up to
    /// `Io.Duration.max`, is a window, however long.
    fn windowFrom(h: *const Heartbeats, now: Io.Clock.Timestamp) Io.Clock.Timestamp {
        return .{ .raw = .{ .nanoseconds = now.raw.nanoseconds +| h.interval.nanoseconds }, .clock = now.clock };
    }

    /// When the open window ends, for the supervisor to wait until; null when none is open.
    fn windowEnd(h: *Heartbeats) ?Io.Clock.Timestamp {
        h.mutex.lockUncancelable(h.r.options.io);
        defer h.mutex.unlock(h.r.options.io);
        return h.window_end;
    }

    /// On the supervisor, once `windowEnd` has passed: sends the details the window held
    /// back, opening the next window, or closes it if there are none.
    fn endWindow(h: *Heartbeats) void {
        const io = h.r.options.io;
        {
            h.mutex.lockUncancelable(io);
            defer h.mutex.unlock(io);
            const end = h.window_end orelse return;
            const now: Io.Clock.Timestamp = .now(io, .awake);
            // A heartbeat already ended it and opened another.
            if (now.compare(.lt, end)) return;
            if (!h.pending) {
                h.window_end = null;
                return;
            }
            h.window_end = h.windowFrom(now);
        }
        h.send();
    }

    /// On the supervisor, after the attempt's task ended: sends the details a window held
    /// back, so the core has the latest for the completion.
    fn flush(h: *Heartbeats) void {
        const pending = pending: {
            h.mutex.lockUncancelable(h.r.options.io);
            defer h.mutex.unlock(h.r.options.io);
            break :pending h.pending;
        };
        if (pending) h.send();
    }

    /// Encodes the latest details and hands them to the link. A failure is logged and drops
    /// this send only: the details stay pending, so the next window's end or the final flush
    /// sends them again.
    fn send(h: *Heartbeats) void {
        const io = h.r.options.io;
        h.send_mutex.lockUncancelable(io);
        defer h.send_mutex.unlock(io);
        var scratch: std.heap.ArenaAllocator = .init(h.r.options.gpa);
        defer scratch.deinit();
        const a = scratch.allocator();
        var heartbeat: proto.coresdk.self.ActivityHeartbeat = .{ .task_token = h.task_token };
        var version: u64 = 0;
        heartbeat.details = .fromOwnedSlice(h.latest(a, .{ .sent = &version }) catch return);
        var sent = false;
        defer if (!sent) h.unsent(version);
        // Cancels are blocked on both callers: a codec waiting here can't take the activity's
        // cancel.
        payload_pass.encodeMessage(proto.coresdk.self.ActivityHeartbeat, &heartbeat, h.r.pipeline(), a, io, h.codec_context, &.{}) catch |err| {
            if (err == error.StorageFailed)
                h.r.logger().print(.warn, "recording an activity heartbeat failed: storing its details in external storage failed: {t}", .{err})
            else
                h.r.logger().print(.warn, "recording an activity heartbeat failed: encoding its details with the client's codecs failed: {t}", .{err});
            return;
        };
        var encoded: Io.Writer.Allocating = .init(a);
        heartbeat.encode(&encoded.writer, a) catch return;
        var message: ?[]u8 = null;
        defer if (message) |m| h.r.options.gpa.free(m);
        h.link.heartbeat(h.r.options.gpa, encoded.written(), &message) catch {
            h.r.logger().print(.warn, "recording an activity heartbeat failed: {f}", .{log_mod.escaped(message orelse "unknown error")});
            return;
        };
        sent = true;
    }

    /// Marks the details of `version` pending again after their send failed, unless newer
    /// ones replaced them (those are pending already).
    fn unsent(h: *Heartbeats, version: u64) void {
        h.mutex.lockUncancelable(h.r.options.io);
        defer h.mutex.unlock(h.r.options.io);
        if (h.last_version == version) h.pending = true;
    }

    /// A copy of `last` in `arena`. To be `.sent`, it is no longer pending, and its version
    /// is stored. Out of memory nothing changes.
    fn latest(h: *Heartbeats, arena: Allocator, use: union(enum) { sent: *u64, asked }) Allocator.Error![]converter.Payload {
        h.mutex.lockUncancelable(h.r.options.io);
        defer h.mutex.unlock(h.r.options.io);
        const copy = try arena.alloc(converter.Payload, h.last.len);
        for (h.last, copy) |p, *c| c.* = try p.dupe(arena);
        switch (use) {
            .sent => |version| {
                h.pending = false;
                version.* = h.last_version;
            },
            .asked => {},
        }
        return copy;
    }

    /// Whether the server has a cancel request for the attempt, asked with a heartbeat that
    /// repeats the latest details so the request doesn't clear them. False when the server
    /// no longer knows the attempt or the call fails.
    fn cancelRequested(h: *Heartbeats) bool {
        var scratch: std.heap.ArenaAllocator = .init(h.r.options.gpa);
        defer scratch.deinit();
        const details = h.latest(scratch.allocator(), .asked) catch return false;
        return h.link.cancelRequested(scratch.allocator(), h.task_token, details, h.codec_context) catch |err| {
            h.r.logger().print(.debug, "asking whether a paused or reset activity was canceled failed: {t}", .{err});
            return false;
        };
    }
};

fn executeActivity(q: *Queue, run: *RunningActivity) !result_pb.ActivityExecutionResult {
    const r = q.runner;
    const a = run.arena.allocator();
    const start = &run.start;
    const execution = start.workflow_execution orelse proto.temporal.api.common.v1.WorkflowExecution{};
    const ctx = &run.ctx;
    ctx.propagated_ = .init(a);
    decodeActivityStart(r, run) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.Canceled, error.CodecFailed => return .{ .status = .{ .failed = .{ .failure = try failure_mod.application(a, .{
            .message = try a.print("decoding the input of activity {s} with the client's codecs failed: {t}", .{ start.activity_id, err }),
            .type = "PayloadCodecFailed",
        }) } } },
        error.StorageFailed => return .{ .status = .{ .failed = .{
            .failure = try failure_mod.application(a, .{
                .message = try a.print("retrieving the input of activity {s} from external storage failed: StorageFailed", .{start.activity_id}),
                .type = payload_pass.failure_type,
            }),
            .cause = .ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE,
        } } },
    };
    // The payload converter sees what the codecs see, propagated values included.
    ctx.converter_context_ = run.codec_context;
    ctx.result_converter_context_ = run.resultCodecContext().*;
    const side_effect = start.is_local and std.mem.eql(u8, start.activity_type, Instance.side_effect_activity_type);
    const session_entry = if (start.is_local) null else if (r.options.sessions) |s| s.registered(s.ptr, start.activity_type) else null;
    const internal = side_effect or session_entry != null;
    const entry = if (side_effect) side_effect_activity else session_entry orelse r.options.activities.get(start.activity_type) orelse r.options.dynamic_activity orelse {
        const known = try registeredNames(a, r.options.activities.*);
        return .{ .status = .{ .failed = .{ .failure = try failure_mod.application(a, .{
            .message = try a.print("activity type \"{s}\" is not registered on this worker; registered: {s}", .{ start.activity_type, known }),
            .type = "ActivityNotRegistered",
        }) } } };
    };
    // The context already exists: a cancel may have set its reason.
    ctx.arena = a;
    ctx.info_ = activityInfo(start, run.task_queue, run.task_token);
    ctx.info_.session_id = if (ctx.header_.value([]const u8, a, Instance.session_id_header)) |id| id orelse "" else |err| blk: {
        r.logger().print(.warn, "activity {f}: its session ID header doesn't decode: {t}", .{ log_mod.escaped(start.activity_id), err });
        break :blk "";
    };
    ctx.logger_ = try (log_mod.Logger{ .sink = r.options.logger }).with(a, .{
        .ActivityID = start.activity_id,
        .ActivityType = start.activity_type,
        .Attempt = start.attempt,
    });
    // A standalone activity has no workflow: leave the workflow fields out rather than empty.
    if (execution.workflow_id.len > 0) ctx.logger_ = try ctx.logger_.with(a, .{
        .WorkflowType = start.workflow_type,
        .WorkflowID = execution.workflow_id,
        .RunID = execution.run_id,
    });
    // As for the logger, a standalone activity gets no workflow_type attribute.
    const metric_attributes = [_]metrics_mod.Attribute{
        .{ .key = "namespace", .value = .{ .string = r.options.namespace } },
        .{ .key = "task_queue", .value = .{ .string = run.task_queue } },
        .{ .key = "activity_type", .value = .{ .string = start.activity_type } },
        .{ .key = "workflow_type", .value = .{ .string = start.workflow_type } },
    };
    ctx.metrics_ = r.options.metrics.with(metric_attributes[0..if (execution.workflow_id.len > 0) 4 else 3]) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        // A client's handler refuses strings that are not UTF-8, which the server doesn't
        // send; a custom handler may refuse others. The attempt fails rather than record
        // the activity's metrics without them.
        error.InvalidArgument => return .{ .status = .{ .failed = .{ .failure = try failure_mod.application(a, .{
            .message = try a.print("activity {s}: the metrics handler refused its metric attributes (namespace, task_queue, activity_type, workflow_type) with error.InvalidArgument", .{start.activity_id}),
            .type = "InvalidMetricAttributes",
        }) } } },
    };
    defer ctx.metrics_.deinit();
    {
        run.heartbeats.mutex.lockUncancelable(r.options.io);
        defer run.heartbeats.mutex.unlock(r.options.io);
        run.heartbeats.last = start.heartbeat_details.items;
    }
    ctx.heartbeat_details = start.heartbeat_details.items;
    // The core keeps no heartbeat state for local activities and warns on each heartbeat.
    if (!start.is_local) ctx.heartbeat_sink = .{ .gpa = r.options.gpa, .context = &run.heartbeats, .record = Heartbeats.record };
    var inbound: std.ArrayList(interceptor.ActivityInbound) = .empty;
    var outbound: std.ArrayList(interceptor.ActivityOutbound) = .empty;
    // Side effects and sessions belong to the SDK: interceptors see their activities in the
    // workflow.
    if (!internal) for (r.options.interceptors) |wi| {
        const attempt = try wi.interceptActivity(ctx);
        if (attempt.inbound) |i| try inbound.append(a, i);
        if (attempt.outbound) |o| try outbound.append(a, o);
    };
    ctx.outbound = outbound.items;
    var call: ActivityCall = .{ .entry = entry, .ctx = ctx };
    const next: interceptor.ActivityInbound.Next = .{ .chain = inbound.items, .root = .{ .ptr = &call, .vtable = &ActivityCall.vtable } };
    // The activity's failure gets the frames its own error recorded, not earlier ones of the
    // pooled thread it runs on.
    const trace_scope: failure_internal.TraceScope = .begin(@errorReturnTrace());
    defer trace_scope.end();
    const payload = user: {
        const sdk = r.options.io.swapCancelProtection(.unblocked);
        defer _ = r.options.io.swapCancelProtection(sdk);
        break :user next.execute(.{ .activity_type = start.activity_type, .args = .{ .payloads = start.input.items, .context = ctx.converterContext() }, .header = ctx.header_ });
    } catch |err| {
        if (err == error.CompleteAsync) {
            if (!start.is_local) return .{ .status = .{ .will_complete_async = .{} } };
            return .{ .status = .{ .failed = .{ .failure = try failure_mod.application(a, .{
                .message = try a.print("local activity \"{s}\" returned completeAsync, but only activities scheduled with executeActivity can complete asynchronously", .{start.activity_type}),
                .type = "LocalActivityCompleteAsync",
                .non_retryable = true,
            }) } } };
        }
        // The server refuses a canceled completion it didn't ask for: a paused or reset
        // attempt ends as a retryable failure, retried once the activity is unpaused. A
        // cancel requested since the pause reached the attempt still wins, but only a
        // heartbeat would tell the core of it, so ask the server.
        if (err == error.Canceled) if (ctx.cancelReason()) |reason| if ((reason == .paused or reason == .reset) and !run.heartbeats.cancelRequested()) {
            ctx.logger_.debug("Activity attempt ended", .{ .Reason = @tagName(reason) });
            return .{ .status = .{ .failed = .{ .failure = try failure_mod.application(a, .{
                .message = try a.print("activity attempt ended because the activity was {s}", .{if (reason == .paused) "paused" else "reset"}),
                .type = if (reason == .paused) "ActivityPause" else "ActivityReset",
            }) } } };
        };
        if (err == error.Canceled) if (ctx.cancelReason()) |reason| return .{ .status = .{ .cancelled = .{ .failure = .{
            .message = try a.print("activity canceled: {t}", .{if (reason == .paused or reason == .reset) .canceled else reason}),
            .source = failure_mod.source,
            .failure_info = .{ .canceled_failure_info = .{} },
        } } } };
        // Copied before anything else can return an error and add to the trace.
        const trace = if (r.options.failure_stack_traces) try failure_internal.captureTrace(a, @errorReturnTrace()) else &.{};
        var f = if (ctx.pending_failure) |p| try failure_mod.application(a, p) else try failure_mod.fromError(a, err);
        // Before a read of the debug info has ended (`warmDebugInfo` in worker.zig), the
        // failure goes out without a stack trace rather than waiting: the wait outlasted a 2 s
        // heartbeat timeout, and the server retried an activity whose failure was non-retryable.
        f.stack_trace = try failure_mod.addressesTextIfLoaded(a, trace);
        if (failure_mod.applicationCategory(f) == .benign)
            ctx.logger_.debug("Activity failed", .{ .Error = f.message })
        else
            ctx.logger_.warn("Activity failed", .{ .Error = f.message });
        if (r.options.failure_converter) |c| f = try c.toFailure(a, ctx.resultConverterContext(), err, f);
        return .{ .status = .{ .failed = .{ .failure = f } } };
    };
    return .{ .status = .{ .completed = .{ .result = payload } } };
}

/// An activity's info from its Start task; borrows `start`'s memory. Pub for worker.zig's
/// tests.
pub fn activityInfo(start: *const task_pb.Start, task_queue: []const u8, task_token: []const u8) activity.Info {
    const execution = start.workflow_execution orelse proto.temporal.api.common.v1.WorkflowExecution{};
    return .{
        .activity_id = start.activity_id,
        .activity_type = start.activity_type,
        .task_queue = task_queue,
        .workflow_id = execution.workflow_id,
        .workflow_run_id = execution.run_id,
        .workflow_type = start.workflow_type,
        .workflow_namespace = start.workflow_namespace,
        .attempt = start.attempt,
        .is_local = start.is_local,
        .task_token = task_token,
        .scheduled_time = proto_time.timestampFromProto(start.scheduled_time),
        .current_attempt_scheduled_time = proto_time.timestampFromProto(start.current_attempt_scheduled_time),
        .started_time = proto_time.timestampFromProto(start.started_time),
        .schedule_to_close_timeout = proto_time.positiveDurationFromProto(start.schedule_to_close_timeout),
        .start_to_close_timeout = proto_time.positiveDurationFromProto(start.start_to_close_timeout),
        .heartbeat_timeout = proto_time.positiveDurationFromProto(start.heartbeat_timeout),
        .retry_policy = if (start.retry_policy) |p| .{
            .initial_interval = proto_time.positiveDurationFromProto(p.initial_interval),
            .backoff_coefficient = p.backoff_coefficient,
            .maximum_interval = proto_time.positiveDurationFromProto(p.maximum_interval),
            .maximum_attempts = p.maximum_attempts,
            .non_retryable_error_types = p.non_retryable_error_types.items,
        } else null,
        .priority = if (start.priority) |p| .{
            .priority_key = p.priority_key,
            .fairness_key = p.fairness_key,
            .fairness_weight = p.fairness_weight,
        } else .{},
        .nexus_context = activityNexusContext(start),
    };
}

/// The caller's Nexus context the server propagated to an activity a Nexus handler started,
/// or null. A local activity never carries one. Borrows `start`'s memory.
fn activityNexusContext(start: *const task_pb.Start) ?converter.NexusContext {
    if (start.is_local) return null;
    const n = start.propagated_nexus_serialization_context orelse return null;
    return .{ .endpoint = n.endpoint, .service = n.service, .operation = n.operation };
}

/// Decodes the activity's header, extracts its propagated values into `run.ctx`, and decodes
/// the rest of its Start task with them in `run.codec_context`, except the previous attempt's
/// heartbeat details, decoded apart with `run.resultCodecContext()`, as they were encoded.
fn decodeActivityStart(r: *ActivityRunner, run: *RunningActivity) converter.StoredPayloadsError!void {
    const a = run.arena.allocator();
    const start = &run.start;
    const codecs = r.pipeline();
    const io = r.options.io;
    try payload_pass.decodeMessage(@TypeOf(start.header_fields), &start.header_fields, codecs, a, io, &run.codec_context);
    run.ctx.header_ = try .fromEntries(a, start.header_fields.items);
    try propagation.extractAll(r.options.propagators, a, run.ctx.header_, &run.ctx.propagated_, "an activity task");
    run.codec_context.values = &run.ctx.propagated_;
    run.result_codec_context.values = &run.ctx.propagated_;
    const header_fields = start.header_fields;
    start.header_fields = .empty;
    defer start.header_fields = header_fields;
    if (run.result_codec_context.nexus != null) {
        try payload_pass.decodeMessage(@TypeOf(start.heartbeat_details), &start.heartbeat_details, codecs, a, io, &run.result_codec_context);
        const heartbeat_details = start.heartbeat_details;
        start.heartbeat_details = .empty;
        defer start.heartbeat_details = heartbeat_details;
        return payload_pass.decodeMessage(task_pb.Start, start, codecs, a, io, &run.codec_context);
    }
    try payload_pass.decodeMessage(task_pb.Start, start, codecs, a, io, &run.codec_context);
}

/// The end of an activity's inbound interceptor chain: the registered activity itself.
const ActivityCall = struct {
    entry: activity.Registered,
    ctx: *activity.Context,

    const vtable: interceptor.ActivityInbound.VTable = .{ .execute = execute };

    fn execute(ptr: *anyopaque, input: interceptor.ExecuteActivityInput, _: interceptor.ActivityInbound.Next) anyerror!converter.Payload {
        const call: *ActivityCall = @ptrCast(@alignCast(ptr));
        return call.entry.invoke(call.entry.receiver, call.ctx, input.args.payloads);
    }
};

/// Every worker's implementation of `Instance.side_effect_activity_type`: returns the value the
/// workflow computed, so the core records it in history. A replayed side effect is scheduled
/// with no input; it reaches here only if history has no recorded value.
const side_effect_activity: activity.Registered = .{
    .name = Instance.side_effect_activity_type,
    .invoke = struct {
        fn echo(_: ?*anyopaque, ctx: *activity.Context, payloads: []const converter.Payload) anyerror!converter.Payload {
            if (payloads.len == 1) return payloads[0];
            return ctx.fail(.{
                .message = "the side effect has no recorded value: the workflow replayed it, but history holds no result for it",
                .type = "SideEffectNotRecorded",
                .non_retryable = true,
            });
        }
    }.echo,
};
