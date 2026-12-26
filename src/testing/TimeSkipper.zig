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
/// workflow start and schedule creation requests when no explicit `time_skipping_config` was
/// supplied by the caller.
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
    ///      `initial_patch.?.time_skipping_config` only when null)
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
                if (req.initial_patch) |*patch| {
                    if (patch.time_skipping_config == null) patch.time_skipping_config = pb;
                } else {
                    req.initial_patch = .{ .time_skipping_config = pb };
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
    if (workflow_id.len == 0) {
        s.sdkLog().print(.warn, "fast-forwarding workflow: workflow_id is empty; set it to the workflow execution's ID", .{});
        return error.InvalidOptions;
    }
    if (duration.nanoseconds <= 0) {
        s.sdkLog().print(.warn, "fast-forwarding workflow {f}: duration must be positive, not {f}", .{ log_mod.escaped(workflow_id), duration });
        return error.InvalidOptions;
    }
    if (options.timeout) |t| {
        if (t.nanoseconds <= 0) {
            s.sdkLog().print(.warn, "fast-forwarding workflow {f}: timeout must be positive, not {f}", .{ log_mod.escaped(workflow_id), t });
            return error.InvalidOptions;
        }
    }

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
    _ = scoped.client.updateWorkflowExecutionOptions(scratch, workflow_id, run_id, .{
        .time_skipping_config = .{
            .enabled = true,
            .fast_forward_config = .{
                .id = ff_id,
                .duration = duration,
            },
            .disable_propagation = options.disable_propagation,
            .max_session_skip_count = options.max_session_skip_count,
        },
    }) catch |err| return mapDeadlineError(err, deadline, s.client.io);

    const remaining: ?Io.Duration = if (deadline) |d|
        d.remaining(s.client.io) orelse return error.TimedOut
    else
        null;

    return s.pollWorkflowFastForward(arena, workflow_id, "", ff_id, .{ .timeout = remaining }, failure);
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
    if (workflow_id.len == 0) {
        s.sdkLog().print(.warn, "polling workflow fast-forward: workflow_id is empty; set it to the workflow execution's ID", .{});
        return error.InvalidOptions;
    }
    if (fast_forward_id.len == 0) {
        s.sdkLog().print(.warn, "polling workflow fast-forward for {f}: fast_forward_id is empty; set it to the FastForwardConfig.id being polled", .{log_mod.escaped(workflow_id)});
        return error.InvalidOptions;
    }
    if (options.timeout) |t| {
        if (t.nanoseconds <= 0) {
            s.sdkLog().print(.warn, "polling workflow fast-forward for {f}: timeout must be positive, not {f}", .{ log_mod.escaped(workflow_id), t });
            return error.InvalidOptions;
        }
    }

    const deadline = Deadline.init(s.client.io, options.timeout);

    while (true) {
        var view_buf: client_mod.Client = undefined;
        const scoped = try s.clientWithDeadline(deadline, &view_buf);

        var scratch_state: std.heap.ArenaAllocator = .init(s.client.gpa);
        defer scratch_state.deinit();
        const scratch = scratch_state.allocator();

        var status: ?client_mod.PollTimeSkippingStatus = null;
        const response = scoped.client.pollWorkflowExecutionTimeSkipping(
            scratch,
            workflow_id,
            run_id,
            fast_forward_id,
            scoped.remaining,
            &status,
        ) catch |err| switch (err) {
            error.RpcFailed => {
                if (status) |st| {
                    const is_timeout_cancel = st.code == grpc_cancelled and
                        (std.mem.find(u8, st.message, "Timeout expired") != null or
                            (deadline != null and deadline.?.remaining(s.client.io) == null));
                    if (st.code == grpc_deadline_exceeded or is_timeout_cancel) {
                        if (deadline) |d| {
                            if (d.remaining(s.client.io) == null) return error.TimedOut;
                        }
                        continue;
                    }
                    if (st.code == grpc_unimplemented) {
                        s.sdkLog().print(
                            .warn,
                            "polling time skipping for workflow {f}: server does not support Time Skipping v2 (PollWorkflowExecutionTimeSkipping is unimplemented; start the dev server with --enable-time-skipping): {f} (gRPC status {d})",
                            .{ log_mod.escaped(workflow_id), log_mod.escaped(st.message), st.code },
                        );
                        return error.RpcFailed;
                    }
                    s.sdkLog().print(
                        .warn,
                        "polling time skipping for workflow {f} (fast_forward_id={f}) failed: {f} (gRPC status {d})",
                        .{ log_mod.escaped(workflow_id), log_mod.escaped(fast_forward_id), log_mod.escaped(st.message), st.code },
                    );
                } else if (deadline) |d| {
                    if (d.remaining(s.client.io) == null) return error.TimedOut;
                }
                return error.RpcFailed;
            },
            else => |e| return e,
        };

        switch (response.fast_forward_polling_result) {
            .FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT => {
                if (deadline) |d| {
                    if (d.remaining(s.client.io) == null) return error.TimedOut;
                }
                continue;
            },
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
                try s.recordFailure(arena, failure, .failed, raw_reason, info);
                return error.FastForwardFailed;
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
    if (schedule_id.len == 0) {
        s.sdkLog().print(.warn, "fast-forwarding schedule: schedule_id is empty; set it to the schedule's ID", .{});
        return error.InvalidOptions;
    }
    if (duration.nanoseconds <= 0) {
        s.sdkLog().print(.warn, "fast-forwarding schedule {f}: duration must be positive, not {f}", .{ log_mod.escaped(schedule_id), duration });
        return error.InvalidOptions;
    }
    if (options.poll_interval.nanoseconds <= 0) {
        s.sdkLog().print(.warn, "fast-forwarding schedule {f}: poll_interval must be positive, not {f}", .{ log_mod.escaped(schedule_id), options.poll_interval });
        return error.InvalidOptions;
    }
    if (options.timeout) |t| {
        if (t.nanoseconds <= 0) {
            s.sdkLog().print(.warn, "fast-forwarding schedule {f}: timeout must be positive, not {f}", .{ log_mod.escaped(schedule_id), t });
            return error.InvalidOptions;
        }
    }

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
    var handle = try scoped.client.getScheduleHandle(schedule_id);
    defer handle.deinit();
    handle.setTimeSkippingConfig(.{
        .enabled = true,
        .fast_forward_config = .{
            .id = ff_id,
            .duration = duration,
        },
        .disable_propagation = options.disable_propagation,
        .max_session_skip_count = options.max_session_skip_count,
    }) catch |err| return mapDeadlineError(err, deadline, s.client.io);

    const remaining: ?Io.Duration = if (deadline) |d|
        d.remaining(s.client.io) orelse return error.TimedOut
    else
        null;

    return s.pollScheduleFastForward(
        arena,
        schedule_id,
        ff_id,
        .{ .poll_interval = options.poll_interval, .timeout = remaining },
        failure,
    );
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
    if (schedule_id.len == 0) {
        s.sdkLog().print(.warn, "polling schedule fast-forward: schedule_id is empty; set it to the schedule's ID", .{});
        return error.InvalidOptions;
    }
    if (fast_forward_id.len == 0) {
        s.sdkLog().print(.warn, "polling schedule fast-forward for {f}: fast_forward_id is empty; set it to the FastForwardConfig.id being polled", .{log_mod.escaped(schedule_id)});
        return error.InvalidOptions;
    }
    if (options.poll_interval.nanoseconds <= 0) {
        s.sdkLog().print(.warn, "polling schedule fast-forward for {f}: poll_interval must be positive, not {f}", .{ log_mod.escaped(schedule_id), options.poll_interval });
        return error.InvalidOptions;
    }
    if (options.timeout) |t| {
        if (t.nanoseconds <= 0) {
            s.sdkLog().print(.warn, "polling schedule fast-forward for {f}: timeout must be positive, not {f}", .{ log_mod.escaped(schedule_id), t });
            return error.InvalidOptions;
        }
    }

    const deadline = Deadline.init(s.client.io, options.timeout);
    var handle = try s.client.getScheduleHandle(schedule_id);
    defer handle.deinit();

    while (true) {
        var view_buf: client_mod.Client = undefined;
        const scoped = try s.clientWithDeadline(deadline, &view_buf);

        var scratch_state: std.heap.ArenaAllocator = .init(s.client.gpa);
        defer scratch_state.deinit();
        const scratch = scratch_state.allocator();

        const desc_handle: client_mod.ScheduleHandle = .{ .client = scoped.client, .id = handle.id };
        const desc = desc_handle.describe(scratch) catch |err| return mapDeadlineError(err, deadline, s.client.io);
        const ts = desc.info.time_skipping_info orelse {
            const reason = try scratch.print(
                "schedule \"{s}\" has no time_skipping_info; server may not have Time Skipping v2 enabled",
                .{schedule_id},
            );
            try s.recordFailure(arena, failure, .failed, reason, null);
            return error.FastForwardFailed;
        };

        if (ts.fast_forward_info) |ff| {
            if (std.mem.eql(u8, ff.fast_forward_id, fast_forward_id)) {
                if (ff.has_completed) return try ff.dupe(arena);
                if (ts.effective_config) |cfg| {
                    if (!cfg.enabled) {
                        if (cfg.max_session_skip_count > 0 and ts.current_session_skip_count >= cfg.max_session_skip_count) {
                            const reason = try scratch.print(
                                "schedule \"{s}\" fast-forward \"{s}\" stopped early after reaching max_session_skip_count ({d}/{d})",
                                .{ schedule_id, fast_forward_id, ts.current_session_skip_count, cfg.max_session_skip_count },
                            );
                            try s.recordFailure(arena, failure, .stopped_early, reason, ff);
                            return error.FastForwardFailed;
                        }
                        const reason = try scratch.print(
                            "schedule \"{s}\" fast-forward \"{s}\" was interrupted: time skipping was disabled before completion (schedule may be paused, reached end_at, exhausted remaining_actions, or been disabled externally)",
                            .{ schedule_id, fast_forward_id },
                        );
                        try s.recordFailure(arena, failure, .interrupted, reason, ff);
                        return error.FastForwardFailed;
                    }
                }
            } else {
                const reason = try scratch.print(
                    "schedule \"{s}\" fast-forward \"{s}\" was superseded by fast-forward \"{s}\"",
                    .{ schedule_id, fast_forward_id, ff.fast_forward_id },
                );
                try s.recordFailure(arena, failure, .superseded, reason, ff);
                return error.FastForwardFailed;
            }
        } else {
            if (ts.effective_config) |cfg| {
                if (!cfg.enabled) {
                    const reason = try scratch.print(
                        "schedule \"{s}\" fast-forward \"{s}\" was interrupted: time skipping was disabled and fast-forward state was cleared (schedule may be paused, reached end_at, exhausted remaining_actions, or been disabled externally)",
                        .{ schedule_id, fast_forward_id },
                    );
                    try s.recordFailure(arena, failure, .interrupted, reason, null);
                    return error.FastForwardFailed;
                }
            }
            const reason = try scratch.print(
                "schedule \"{s}\" fast-forward \"{s}\" was superseded: fast_forward_info was cleared while time skipping remained enabled",
                .{ schedule_id, fast_forward_id },
            );
            try s.recordFailure(arena, failure, .superseded, reason, null);
            return error.FastForwardFailed;
        }

        const sleep_duration: Io.Duration = if (deadline) |d| blk: {
            const rem = d.remaining(s.client.io) orelse return error.TimedOut;
            break :blk if (rem.nanoseconds < options.poll_interval.nanoseconds) rem else options.poll_interval;
        } else options.poll_interval;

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

/// Returns a client handle bounded by `deadline`, preserving any `RpcOptions` already set on
/// `s.client`. When `deadline` is set, initializes `view_buf` with a `withRpcOptions` view
/// whose timeout is the remaining deadline (rounded up to whole milliseconds so sdk-core's
/// millisecond truncation does not fire before `Deadline.remaining` elapses), clamped to any
/// tighter timeout already on `s.client.rpc_options`.
fn clientWithDeadline(
    s: TimeSkipper,
    deadline: ?Deadline,
    view_buf: *client_mod.Client,
) error{ TimedOut, InvalidOptions }!struct { client: *client_mod.Client, remaining: ?Io.Duration } {
    const d = deadline orelse return .{ .client = s.client, .remaining = null };
    const rem = d.remaining(s.client.io) orelse return error.TimedOut;
    const call_timeout = ceilMilliseconds(rem);
    var opts = s.client.rpc_options orelse client_mod.RpcOptions{};
    opts.timeout = if (opts.timeout) |existing|
        if (existing.nanoseconds < call_timeout.nanoseconds) existing else call_timeout
    else
        call_timeout;
    view_buf.* = try s.client.withRpcOptions(opts);
    return .{ .client = view_buf, .remaining = call_timeout };
}

/// Maps `error.RpcFailed` to `error.TimedOut` once the caller's overall deadline has elapsed.
fn mapDeadlineError(err: anytype, deadline: ?Deadline, io: Io) FastForwardError {
    if (err == error.RpcFailed) {
        if (deadline) |d| {
            if (d.remaining(io) == null) return error.TimedOut;
        }
    }
    return err;
}

fn ceilMilliseconds(d: Io.Duration) Io.Duration {
    if (d.nanoseconds <= 0) return d;
    const rem = @rem(d.nanoseconds, std.time.ns_per_ms);
    if (rem == 0) return d;
    const add = std.time.ns_per_ms - rem;
    return .{ .nanoseconds = std.math.add(i96, d.nanoseconds, add) catch std.math.maxInt(i96) };
}

fn recordFailure(
    s: TimeSkipper,
    arena: Allocator,
    failure: ?*?FastForwardFailure,
    kind: FastForwardFailure.Kind,
    reason: []const u8,
    info: ?TimeSkippingFastForwardInfo,
) error{OutOfMemory}!void {
    if (failure) |out| {
        out.* = .{
            .kind = kind,
            .reason = try arena.dupe(u8, reason),
            .info = if (info) |fi| try fi.dupe(arena) else null,
        };
    } else {
        s.sdkLog().print(.warn, "time skipping fast-forward failed ({s}): {f}", .{ @tagName(kind), log_mod.escaped(reason) });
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
