//! Experimental: Time Skipping v2 fast-forward helper (`TimeSkipper`) and client interceptor
//! (`TimeSkipper.Interceptor`, re-exported as `testing.TimeSkippingInterceptor`).

const std = @import("std");
const client_mod = @import("../client.zig");
const interceptor_mod = @import("../interceptor.zig");
const log_mod = @import("../log.zig");
const proto = @import("../proto.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const wfs = proto.temporal.api.workflowservice.v1;

const TimeSkippingConfig = client_mod.TimeSkippingConfig;
const TimeSkippingInfo = client_mod.TimeSkippingInfo;
const TimeSkippingFastForwardInfo = client_mod.TimeSkippingFastForwardInfo;

const grpc_cancelled: u32 = 1;
const grpc_deadline_exceeded: u32 = 4;
const grpc_unimplemented: u32 = 12;

const TimeSkipper = @This();

/// Experimental: client used for Time Skipping v2 update, patch, describe, and poll RPCs.
client: *client_mod.Client,

/// Experimental: wraps `client` in a non-owning `TimeSkipper`. `client` must outlive the
/// returned `TimeSkipper`; no `deinit` is required.
pub fn init(client: *client_mod.Client) TimeSkipper {
    return .{ .client = client };
}

/// Experimental: client interceptor that stamps a default `TimeSkippingConfig` onto outgoing
/// workflow start requests (and onto schedule creation requests when `config` is valid for a
/// schedule) when no explicit `time_skipping_config` was supplied by the caller.
pub const Interceptor = struct {
    /// Experimental: default `TimeSkippingConfig` stamped when enabled and unset on requests.
    config: TimeSkippingConfig,
    /// Experimental: atomic flag controlling whether default stamping is active.
    enabled: std.atomic.Value(bool),

    /// Experimental: initializes the interceptor with `config` and `enabled = true`.
    pub fn init(config: TimeSkippingConfig) Interceptor {
        return .{
            .config = config,
            .enabled = .init(true),
        };
    }

    /// Experimental: returns a `temporal.interceptor.Client` borrowing `self`. Thread-safe;
    /// `self` must not move while in use by a client.
    pub fn interceptor(self: *Interceptor) interceptor_mod.Client {
        return interceptor_mod.Client.from(Interceptor, self);
    }

    /// Experimental: enables or disables stamping default `TimeSkippingConfig` onto outgoing
    /// start/create requests. Thread-safe (atomic release store).
    pub fn setEnabled(self: *Interceptor, enabled: bool) void {
        self.enabled.store(enabled, .release);
    }

    /// Experimental: returns whether default stamping is currently enabled (atomic acquire
    /// load).
    pub fn isEnabled(self: *const Interceptor) bool {
        return self.enabled.load(.acquire);
    }

    /// Experimental: client interceptor hook. When `isEnabled()` is true, stamps
    /// `self.config.toProto()` only when the request's `time_skipping_config` is currently
    /// `null`:
    ///   1. `wfs.StartWorkflowExecutionRequest`
    ///   2. `wfs.SignalWithStartWorkflowExecutionRequest`
    ///   3. `wfs.ExecuteMultiOperationRequest` (each `.start_workflow` operation)
    ///   4. `wfs.CreateScheduleRequest` (creates `initial_patch` if null, else sets
    ///      `initial_patch.?.time_skipping_config` only when null), except when
    ///      `self.config.enabled` is true with `self.config.fast_forward_config == null`
    ///      (Temporal rejects enabled schedule configs without `fast_forward_config`, so
    ///      unbounded auto-skip defaults apply only to workflow starts)
    /// Always delegates to `next.call(input)`. Never overwrites an explicit caller-provided
    /// `time_skipping_config` (including `.{ .enabled = false }`).
    pub fn call(self: *Interceptor, input: *interceptor_mod.ClientCall, next: interceptor_mod.Client.Next) interceptor_mod.ClientError!void {
        if (self.isEnabled()) {
            const pb = self.config.toProto();
            if (input.request(wfs.StartWorkflowExecutionRequest)) |req| {
                if (req.time_skipping_config == null) req.time_skipping_config = pb;
            } else if (input.request(wfs.SignalWithStartWorkflowExecutionRequest)) |req| {
                if (req.time_skipping_config == null) req.time_skipping_config = pb;
            } else if (input.request(wfs.ExecuteMultiOperationRequest)) |req| {
                for (req.operations.items) |*op| {
                    if (op.operation) |*u| switch (u.*) {
                        .start_workflow => |*start_req| {
                            if (start_req.time_skipping_config == null) start_req.time_skipping_config = pb;
                        },
                        .update_workflow => {},
                    };
                }
            } else if (input.request(wfs.CreateScheduleRequest)) |req| {
                if (!self.config.enabled or self.config.fast_forward_config != null) {
                    if (req.initial_patch) |*patch| {
                        if (patch.time_skipping_config == null) patch.time_skipping_config = pb;
                    } else {
                        req.initial_patch = .{ .time_skipping_config = pb };
                    }
                }
            }
        }
        return next.call(input);
    }
};

/// Experimental: options for `TimeSkipper.fastForwardWorkflow`.
pub const FastForwardWorkflowOptions = struct {
    /// Experimental: prevents child workflows from inheriting `enabled`.
    disable_propagation: bool = false,
    /// Experimental: maximum skips allowed in one session; 0 uses the server default.
    max_session_skip_count: i32 = 0,
    /// Experimental: empty generates a random UUID v4.
    fast_forward_id: []const u8 = "",
    /// Experimental: overall caller deadline for update + poll; must be positive if set.
    timeout: ?Io.Duration = null,
};

/// Experimental: options for `TimeSkipper.pollWorkflowFastForward`.
pub const PollWorkflowOptions = struct {
    /// Experimental: overall caller deadline for polling; must be positive if set.
    timeout: ?Io.Duration = null,
};

/// Experimental: options for `TimeSkipper.fastForwardSchedule`.
pub const FastForwardScheduleOptions = struct {
    /// Experimental: prevents workflows started by the schedule from inheriting `enabled`.
    disable_propagation: bool = false,
    /// Experimental: maximum skips allowed in one session; 0 uses the server default.
    max_session_skip_count: i32 = 0,
    /// Experimental: empty generates a random UUID v4.
    fast_forward_id: []const u8 = "",
    /// Experimental: sleep interval between `DescribeSchedule` polls; must be positive.
    poll_interval: Io.Duration = .fromMilliseconds(50),
    /// Experimental: overall caller deadline for patch + poll; must be positive if set.
    timeout: ?Io.Duration = null,
};

/// Experimental: options for `TimeSkipper.pollScheduleFastForward`.
pub const PollScheduleOptions = struct {
    /// Experimental: sleep interval between `DescribeSchedule` polls; must be positive.
    poll_interval: Io.Duration = .fromMilliseconds(50),
    /// Experimental: overall caller deadline for polling; must be positive if set.
    timeout: ?Io.Duration = null,
};

/// Experimental: details populated when a workflow or schedule fast-forward does not complete
/// (`error.FastForwardFailed`).
pub const FastForwardFailure = struct {
    /// Experimental: classification of why a fast-forward did not complete.
    pub const Kind = enum {
        /// Server reported `FAST_FORWARD_FAILED` or time-skipping info is unavailable.
        failed,
        /// Time skipping was disabled before fast-forward completed (e.g., schedule paused,
        /// `end_at` reached, `remaining_actions` exhausted, or disabled externally).
        interrupted,
        /// Another fast-forward ID or unbounded config replaced this fast-forward.
        superseded,
        /// Execution/schedule stopped skipping early because `max_session_skip_count` was reached.
        stopped_early,
    };

    /// Experimental: failure classification.
    kind: Kind,
    /// Experimental: actionable explanation, allocated in caller's `arena`.
    reason: []const u8,
    /// Experimental: latest fast-forward info if available, allocated in caller's `arena`.
    info: ?TimeSkippingFastForwardInfo = null,
};

/// Experimental: errors returned by `TimeSkipper` fast-forward and polling methods.
pub const FastForwardError = error{
    InvalidOptions,
    FastForwardFailed,
    TimedOut,
    NotFound,
    CodecFailed,
    StorageFailed,
    OutOfMemory,
    Canceled,
    RpcFailed,
    InvalidResponse,
};

/// Experimental: starts a bounded fast-forward on `workflow_id` (targeting `run_id`, or the
/// latest run when empty) via `UpdateWorkflowExecutionOptions`, then long-polls
/// `PollWorkflowExecutionTimeSkipping` (with empty `run_id` to follow continue-as-new, retry,
/// and cron chains) until completion. Returned info and any `failure` details are allocated
/// in `arena`.
pub fn fastForwardWorkflow(
    s: TimeSkipper,
    arena: Allocator,
    workflow_id: []const u8,
    run_id: []const u8,
    duration: Io.Duration,
    options: FastForwardWorkflowOptions,
    failure: ?*?FastForwardFailure,
) FastForwardError!TimeSkippingFastForwardInfo {
    if (failure) |out| out.* = null;
    try s.requireNonEmpty(workflow_id, "fast-forwarding workflow", "workflow_id");
    try s.requirePositive(duration, "fast-forwarding workflow", workflow_id, "duration");
    if (options.timeout) |t| try s.requirePositive(t, "fast-forwarding workflow", workflow_id, "timeout");

    const deadline = Deadline.init(s.client.io, options.timeout);
    var scratch_state: std.heap.ArenaAllocator = .init(s.client.gpa);
    defer scratch_state.deinit();
    const scratch = scratch_state.allocator();

    const ff_id = if (options.fast_forward_id.len > 0)
        options.fast_forward_id
    else
        try client_mod.uuid(scratch, s.client.io);

    var view_buf: client_mod.Client = undefined;
    const scoped = try s.clientWithDeadline(deadline, &view_buf);
    const changes: client_mod.WorkflowExecutionOptionsChanges = .{
        .time_skipping_config = .{
            .enabled = true,
            .fast_forward_config = .{ .id = ff_id, .duration = duration },
            .disable_propagation = options.disable_propagation,
            .max_session_skip_count = options.max_session_skip_count,
        },
    };
    _ = try runWithDeadline(
        s.client.io,
        deadline,
        client_mod.Client.updateWorkflowExecutionOptions,
        .{ scoped.client, scratch, workflow_id, run_id, changes },
    );

    return s.pollWorkflowFastForwardWithDeadline(arena, workflow_id, "", ff_id, deadline, failure);
}

/// Experimental: long-polls `PollWorkflowExecutionTimeSkipping` for `fast_forward_id` on
/// `workflow_id` (and optional `run_id`) across poll timeouts and server deadline errors until
/// the fast-forward completes, fails, or `options.timeout` expires. Returned info and any
/// `failure` details are allocated in `arena`.
pub fn pollWorkflowFastForward(
    s: TimeSkipper,
    arena: Allocator,
    workflow_id: []const u8,
    run_id: []const u8,
    fast_forward_id: []const u8,
    options: PollWorkflowOptions,
    failure: ?*?FastForwardFailure,
) FastForwardError!TimeSkippingFastForwardInfo {
    if (failure) |out| out.* = null;
    try s.requireNonEmpty(workflow_id, "polling workflow fast-forward", "workflow_id");
    try s.requireNonEmpty(fast_forward_id, "polling workflow fast-forward", "fast_forward_id");
    if (options.timeout) |t| try s.requirePositive(t, "polling workflow fast-forward", workflow_id, "timeout");

    const deadline = Deadline.init(s.client.io, options.timeout);
    return s.pollWorkflowFastForwardWithDeadline(arena, workflow_id, run_id, fast_forward_id, deadline, failure);
}

fn pollWorkflowFastForwardWithDeadline(
    s: TimeSkipper,
    arena: Allocator,
    workflow_id: []const u8,
    run_id: []const u8,
    fast_forward_id: []const u8,
    deadline: ?Deadline,
    failure: ?*?FastForwardFailure,
) FastForwardError!TimeSkippingFastForwardInfo {
    while (true) {
        var view_buf: client_mod.Client = undefined;
        const scoped = try s.clientWithDeadline(deadline, &view_buf);

        var scratch_state: std.heap.ArenaAllocator = .init(s.client.gpa);
        defer scratch_state.deinit();
        const scratch = scratch_state.allocator();

        var status: ?client_mod.PollTimeSkippingStatus = null;
        const response = runWithDeadline(
            s.client.io,
            deadline,
            client_mod.Client.pollWorkflowExecutionTimeSkipping,
            .{ scoped.client, scratch, workflow_id, run_id, fast_forward_id, scoped.remaining, &status },
        ) catch |err| switch (err) {
            error.RpcFailed => {
                if (status) |st| {
                    if (st.code == grpc_deadline_exceeded or
                        (st.code == grpc_cancelled and std.mem.find(u8, st.message, "Timeout expired") != null))
                    {
                        continue;
                    }
                    if (st.code == grpc_unimplemented) {
                        s.sdkLog().print(
                            .warn,
                            "polling time skipping for workflow {f}: server does not support Time Skipping v2 (PollWorkflowExecutionTimeSkipping is unimplemented; start the dev server with --enable-time-skipping): {f} (gRPC status {d})",
                            .{ log_mod.escaped(workflow_id), log_mod.escaped(st.message), st.code },
                        );
                    } else {
                        s.sdkLog().print(
                            .warn,
                            "polling time skipping for workflow {f} (fast_forward_id={f}) failed: {f} (gRPC status {d})",
                            .{ log_mod.escaped(workflow_id), log_mod.escaped(fast_forward_id), log_mod.escaped(st.message), st.code },
                        );
                    }
                }
                return error.RpcFailed;
            },
            else => |e| return e,
        };

        switch (response.fast_forward_polling_result) {
            .FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT => continue,
            .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED => {
                if (response.fast_forward_info) |fi| {
                    return try TimeSkippingFastForwardInfo.fromProto(fi).dupe(arena);
                }
                return .{
                    .fast_forward_id = try arena.dupe(u8, fast_forward_id),
                    .has_completed = true,
                };
            },
            .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED => {
                const raw_reason = if (response.failed_reason.len > 0) response.failed_reason else "fast-forward failed";
                const info = if (response.fast_forward_info) |fi| TimeSkippingFastForwardInfo.fromProto(fi) else null;
                return s.recordFailure(arena, failure, .failed, raw_reason, info);
            },
            .FAST_FORWARD_POLLING_RESULT_UNSPECIFIED, _ => {
                s.sdkLog().print(
                    .err,
                    "polling time skipping for workflow {f} (fast_forward_id={f}): unexpected fast_forward_polling_result {d}",
                    .{ log_mod.escaped(workflow_id), log_mod.escaped(fast_forward_id), @backingInt(response.fast_forward_polling_result) },
                );
                return error.InvalidResponse;
            },
        }
    }
}

/// Experimental: starts a bounded fast-forward on `schedule_id` via `PatchSchedule`, then
/// polls `DescribeSchedule` at `options.poll_interval` until the fast-forward completes,
/// stops early, is interrupted/superseded, or `options.timeout` expires. Returned info and
/// any `failure` details are allocated in `arena`.
pub fn fastForwardSchedule(
    s: TimeSkipper,
    arena: Allocator,
    schedule_id: []const u8,
    duration: Io.Duration,
    options: FastForwardScheduleOptions,
    failure: ?*?FastForwardFailure,
) FastForwardError!TimeSkippingFastForwardInfo {
    if (failure) |out| out.* = null;
    try s.requireNonEmpty(schedule_id, "fast-forwarding schedule", "schedule_id");
    try s.requirePositive(duration, "fast-forwarding schedule", schedule_id, "duration");
    try s.requirePositive(options.poll_interval, "fast-forwarding schedule", schedule_id, "poll_interval");
    if (options.timeout) |t| try s.requirePositive(t, "fast-forwarding schedule", schedule_id, "timeout");

    const deadline = Deadline.init(s.client.io, options.timeout);
    const generated_id = if (options.fast_forward_id.len == 0) try client_mod.uuid(s.client.gpa, s.client.io) else null;
    defer if (generated_id) |id| s.client.gpa.free(id);
    const ff_id = generated_id orelse options.fast_forward_id;

    var view_buf: client_mod.Client = undefined;
    const scoped = try s.clientWithDeadline(deadline, &view_buf);
    var handle = try scoped.client.getScheduleHandle(schedule_id);
    defer handle.deinit();
    const config: TimeSkippingConfig = .{
        .enabled = true,
        .fast_forward_config = .{ .id = ff_id, .duration = duration },
        .disable_propagation = options.disable_propagation,
        .max_session_skip_count = options.max_session_skip_count,
    };
    try runWithDeadline(s.client.io, deadline, client_mod.ScheduleHandle.setTimeSkippingConfig, .{ &handle, config });

    return s.pollScheduleFastForwardWithDeadline(arena, schedule_id, ff_id, options.poll_interval, deadline, failure);
}

/// Experimental: polls `DescribeSchedule` for `schedule_id` at `options.poll_interval` until
/// `fast_forward_id` completes, stops early, is interrupted/superseded, or `options.timeout`
/// expires. Returned info and any `failure` details are allocated in `arena`.
pub fn pollScheduleFastForward(
    s: TimeSkipper,
    arena: Allocator,
    schedule_id: []const u8,
    fast_forward_id: []const u8,
    options: PollScheduleOptions,
    failure: ?*?FastForwardFailure,
) FastForwardError!TimeSkippingFastForwardInfo {
    if (failure) |out| out.* = null;
    try s.requireNonEmpty(schedule_id, "polling schedule fast-forward", "schedule_id");
    try s.requireNonEmpty(fast_forward_id, "polling schedule fast-forward", "fast_forward_id");
    try s.requirePositive(options.poll_interval, "polling schedule fast-forward", schedule_id, "poll_interval");
    if (options.timeout) |t| try s.requirePositive(t, "polling schedule fast-forward", schedule_id, "timeout");

    const deadline = Deadline.init(s.client.io, options.timeout);
    return s.pollScheduleFastForwardWithDeadline(arena, schedule_id, fast_forward_id, options.poll_interval, deadline, failure);
}

fn pollScheduleFastForwardWithDeadline(
    s: TimeSkipper,
    arena: Allocator,
    schedule_id: []const u8,
    fast_forward_id: []const u8,
    poll_interval: Io.Duration,
    deadline: ?Deadline,
    failure: ?*?FastForwardFailure,
) FastForwardError!TimeSkippingFastForwardInfo {
    var handle = try s.client.getScheduleHandle(schedule_id);
    defer handle.deinit();

    while (true) {
        var view_buf: client_mod.Client = undefined;
        const scoped = try s.clientWithDeadline(deadline, &view_buf);

        var scratch_state: std.heap.ArenaAllocator = .init(s.client.gpa);
        defer scratch_state.deinit();
        const scratch = scratch_state.allocator();

        const desc_handle: client_mod.ScheduleHandle = .{ .client = scoped.client, .id = handle.id };
        const desc = try runWithDeadline(s.client.io, deadline, client_mod.ScheduleHandle.describe, .{ &desc_handle, scratch });
        const ts = desc.info.time_skipping_info orelse {
            return s.recordFailure(arena, failure, .failed, try scratch.print(
                "schedule \"{s}\" has no time_skipping_info; server may not have Time Skipping v2 enabled",
                .{schedule_id},
            ), null);
        };

        if (ts.fast_forward_info) |ff| {
            if (!std.mem.eql(u8, ff.fast_forward_id, fast_forward_id)) {
                return s.recordFailure(arena, failure, .superseded, try scratch.print(
                    "schedule \"{s}\" fast-forward \"{s}\" was superseded by fast-forward \"{s}\"",
                    .{ schedule_id, fast_forward_id, ff.fast_forward_id },
                ), ff);
            }
            if (ff.has_completed) return try ff.dupe(arena);
            if (ts.effective_config) |cfg| if (!cfg.enabled) {
                if (cfg.max_session_skip_count > 0 and ts.current_session_skip_count >= cfg.max_session_skip_count) {
                    return s.recordFailure(arena, failure, .stopped_early, try scratch.print(
                        "schedule \"{s}\" fast-forward \"{s}\" stopped early after reaching max_session_skip_count ({d}/{d})",
                        .{ schedule_id, fast_forward_id, ts.current_session_skip_count, cfg.max_session_skip_count },
                    ), ff);
                }
                return s.recordFailure(arena, failure, .interrupted, try scratch.print(
                    "schedule \"{s}\" fast-forward \"{s}\" was interrupted: time skipping was disabled before completion (schedule may be paused, reached end_at, exhausted remaining_actions, or been disabled externally)",
                    .{ schedule_id, fast_forward_id },
                ), ff);
            };
        } else {
            if (ts.effective_config) |cfg| if (!cfg.enabled) {
                return s.recordFailure(arena, failure, .interrupted, try scratch.print(
                    "schedule \"{s}\" fast-forward \"{s}\" was interrupted: time skipping was disabled and fast-forward state was cleared (schedule may be paused, reached end_at, exhausted remaining_actions, or been disabled externally)",
                    .{ schedule_id, fast_forward_id },
                ), null);
            };
            return s.recordFailure(arena, failure, .superseded, try scratch.print(
                "schedule \"{s}\" fast-forward \"{s}\" was superseded: fast_forward_info was cleared while time skipping remained enabled",
                .{ schedule_id, fast_forward_id },
            ), null);
        }

        const sleep_duration: Io.Duration = if (deadline) |d| blk: {
            const rem = d.remaining(s.client.io) orelse return error.TimedOut;
            break :blk .{ .nanoseconds = @min(rem.nanoseconds, poll_interval.nanoseconds) };
        } else poll_interval;

        try s.client.io.sleep(sleep_duration, .awake);
    }
}

/// Experimental: describes `workflow_id` (and optional `run_id`) and returns its lifted
/// `TimeSkippingInfo`, or null when absent from the server response. Slices in the returned
/// value borrow `arena`.
pub fn workflowInfo(s: TimeSkipper, arena: Allocator, workflow_id: []const u8, run_id: []const u8) client_mod.DescribeError!?TimeSkippingInfo {
    const desc = try s.client.describeWorkflow(arena, workflow_id, run_id);
    return desc.time_skipping_info;
}

/// Experimental: describes `schedule_id` and returns its lifted `TimeSkippingInfo`, or null
/// when absent from the server response. Slices in the returned value borrow `arena`.
pub fn scheduleInfo(s: TimeSkipper, arena: Allocator, schedule_id: []const u8) client_mod.ScheduleError!?TimeSkippingInfo {
    var handle = try s.client.getScheduleHandle(schedule_id);
    defer handle.deinit();
    const desc = try handle.describe(arena);
    return desc.info.time_skipping_info;
}

fn sdkLog(s: TimeSkipper) log_mod.Logger {
    return .{ .sink = s.client.logger };
}

fn requireNonEmpty(s: TimeSkipper, value: []const u8, op: []const u8, field: []const u8) error{InvalidOptions}!void {
    if (value.len > 0) return;
    s.sdkLog().print(.warn, "{s}: {s} is empty", .{ op, field });
    return error.InvalidOptions;
}

fn requirePositive(s: TimeSkipper, value: Io.Duration, op: []const u8, id: []const u8, field: []const u8) error{InvalidOptions}!void {
    if (value.nanoseconds > 0) return;
    s.sdkLog().print(.warn, "{s} {f}: {s} must be positive, not {f}", .{ op, log_mod.escaped(id), field, value });
    return error.InvalidOptions;
}

/// Returns a client handle bounded by `deadline`, preserving any `RpcOptions` already set on
/// `s.client`. When `deadline` is set, initializes `view_buf` with a `withRpcOptions` view
/// whose unary timeout is the remaining deadline (rounded up to whole milliseconds so
/// sdk-core's millisecond truncation does not fire before `Deadline.remaining` elapses),
/// clamped against `s.client.rpc_options.timeout` when set or `Options.rpc_timeout`
/// (`s.client.rpc_timeout_ms`) otherwise, matching `Client.callDeadlineMs()` precedence.
/// `remaining` stays at the remaining overall deadline so `PollWorkflowExecutionTimeSkipping`
/// is not truncated by `Options.rpc_timeout`.
fn clientWithDeadline(
    s: TimeSkipper,
    deadline: ?Deadline,
    view_buf: *client_mod.Client,
) error{ TimedOut, InvalidOptions }!struct { client: *client_mod.Client, remaining: ?Io.Duration } {
    const d = deadline orelse return .{ .client = s.client, .remaining = null };
    const rem = d.remaining(s.client.io) orelse return error.TimedOut;
    const mod = @rem(rem.nanoseconds, std.time.ns_per_ms);
    const call_timeout: Io.Duration = .{
        .nanoseconds = if (mod == 0) rem.nanoseconds else std.math.add(i96, rem.nanoseconds, std.time.ns_per_ms - mod) catch std.math.maxInt(i96),
    };
    var opts = s.client.rpc_options orelse client_mod.RpcOptions{};
    const configured: ?Io.Duration = opts.timeout orelse
        if (s.client.rpc_timeout_ms > 0) .fromMilliseconds(s.client.rpc_timeout_ms) else null;
    opts.timeout = if (configured) |existing|
        .{ .nanoseconds = @min(existing.nanoseconds, call_timeout.nanoseconds) }
    else
        call_timeout;
    view_buf.* = try s.client.withRpcOptions(opts);
    return .{ .client = view_buf, .remaining = call_timeout };
}

fn recordFailure(
    s: TimeSkipper,
    arena: Allocator,
    failure: ?*?FastForwardFailure,
    kind: FastForwardFailure.Kind,
    reason: []const u8,
    info: ?TimeSkippingFastForwardInfo,
) error{ FastForwardFailed, OutOfMemory } {
    if (failure) |out| {
        const duped_reason = try arena.dupe(u8, reason);
        errdefer arena.free(duped_reason);
        const duped_info = if (info) |fi| try fi.dupe(arena) else null;
        out.* = .{
            .kind = kind,
            .reason = duped_reason,
            .info = duped_info,
        };
    } else {
        s.sdkLog().print(.warn, "time skipping fast-forward failed ({s}): {f}", .{ @tagName(kind), log_mod.escaped(reason) });
    }
    return error.FastForwardFailed;
}

/// Runs `func(args)` bounded by `deadline`, canceling the child task (and therefore any
/// in-flight sdk-core RPC or retry backoff sleep) when `deadline` expires, and mapping
/// `error.RpcFailed` to `error.TimedOut` once `deadline` has elapsed. When `deadline` is
/// null, runs `func(args)` directly on the calling task.
fn runWithDeadline(
    io: Io,
    deadline: ?Deadline,
    comptime func: anytype,
    args: std.meta.ArgsTuple(@TypeOf(func)),
) FastForwardError!@typeInfo(@typeInfo(@TypeOf(func)).@"fn".return_type.?).error_union.payload {
    const Result = @typeInfo(@TypeOf(func)).@"fn".return_type.?;
    const Args = @TypeOf(args);
    const d = deadline orelse return @call(.auto, func, args);
    if (d.remaining(io) == null) return error.TimedOut;

    // Write the result through a caller-stack pointer and return `void` from the future so
    // `std.Io.Threaded.Future.create` never allocates an over-aligned (`align(16)`) result
    // slot (Zig 0.17.1's `Future.create` under-sizes allocations when `result_alignment` > 8).
    const Task = struct {
        fn run(out: *Result, ev: *Io.Event, task_io: Io, task_args: *const Args) void {
            defer ev.set(task_io);
            out.* = @call(.auto, func, task_args.*);
        }
    };

    var result: Result = undefined;
    var done: Io.Event = .unset;
    var fut = io.concurrent(Task.run, .{ &result, &done, io, &args }) catch |err| switch (err) {
        error.ConcurrencyUnavailable => {
            return @call(.auto, func, args) catch |e| if (e == error.RpcFailed and d.remaining(io) == null) error.TimedOut else e;
        },
    };

    while (true) {
        const rem = d.remaining(io) orelse {
            fut.cancel(io);
            return error.TimedOut;
        };
        // Cap each wait step so `Io.Timeout.toDeadline` cannot overflow `i96` for huge
        // timeouts such as `Io.Duration.max`.
        const max_wait: Io.Duration = .fromSeconds(3600);
        const wait_dur: Io.Duration = .{ .nanoseconds = @min(rem.nanoseconds, max_wait.nanoseconds) };
        done.waitTimeout(io, .{ .duration = .{ .raw = wait_dur, .clock = .awake } }) catch |err| switch (err) {
            error.Timeout => continue,
            error.Canceled => {
                fut.cancel(io);
                return error.Canceled;
            },
        };
        fut.await(io);
        return result catch |e| if (e == error.RpcFailed and d.remaining(io) == null) error.TimedOut else e;
    }
}

const Deadline = struct {
    start: Io.Timestamp,
    timeout: Io.Duration,

    fn init(io: Io, timeout: ?Io.Duration) ?Deadline {
        const d = timeout orelse return null;
        return .{ .start = Io.Clock.awake.now(io), .timeout = d };
    }

    /// Returns the remaining positive duration, or null once the deadline has elapsed.
    fn remaining(d: Deadline, io: Io) ?Io.Duration {
        const elapsed = d.start.durationTo(Io.Clock.awake.now(io));
        if (elapsed.nanoseconds <= 0) return d.timeout;
        if (elapsed.nanoseconds >= d.timeout.nanoseconds) return null;
        return .{ .nanoseconds = d.timeout.nanoseconds - elapsed.nanoseconds };
    }
};
