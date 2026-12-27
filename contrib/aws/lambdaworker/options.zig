//! Configuration types, duration parsing, AWS Lambda identity resolution, and worker option
//! validation for `temporal_aws_lambdaworker`.

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const log = std.log.scoped(.temporal_aws_lambdaworker);

/// Experimental: may change or be removed without notice.
/// Environment variable specifying the default idle shutdown duration when `Options.idle_timeout`
/// is null.
pub const idle_timeout_env_var = "TEMPORAL_SERVERLESS_WORKER_IDLE_TIMEOUT";

/// Experimental: may change or be removed without notice.
/// Standard AWS Lambda Custom Runtime API host:port environment variable.
pub const runtime_api_env_var = "AWS_LAMBDA_RUNTIME_API";

/// Experimental: may change or be removed without notice.
/// Default grace period given to in-flight activity attempts and Nexus operations after worker
/// shutdown begins before they are canceled.
pub const default_graceful_shutdown_period: Io.Duration = .fromSeconds(5);

/// Experimental: may change or be removed without notice.
/// Default time reserved before the Lambda invocation deadline to stop and drain the worker and
/// run shutdown hooks.
pub const default_shutdown_deadline_buffer: Io.Duration = .fromSeconds(7);

/// Experimental: may change or be removed without notice.
pub const DurationParseError = error{InvalidDuration};

/// Experimental: may change or be removed without notice.
pub const RegisterError = error{ OutOfMemory, AlreadyRegistered, ReservedActivityName, RegistrationFailed };

/// Experimental: may change or be removed without notice.
pub const ShutdownHookError = error{ OutOfMemory, ShutdownHookFailed };

/// Experimental: may change or be removed without notice.
pub const InitError = error{ OutOfMemory, InvalidOptions, InvalidConfig, InvalidDuration, RuntimeInitFailed, ConnectFailed };

/// Experimental: may change or be removed without notice.
pub const InvokeError = temporal.worker.Worker.RunError || RegisterError || error{ InvalidDeadline, DeadlineExceeded, ShutdownHookFailed };

/// Experimental: may change or be removed without notice.
pub const RuntimeError = InitError || InvokeError || error{ MissingRuntimeApi, InvalidRuntimeApi, RuntimeRequestFailed, RuntimeResponseFailed };

/// Experimental: may change or be removed without notice.
/// Why a serverless worker invocation stopped polling.
pub const StopReason = enum {
    deadline,
    idle,
    signal,
    worker_stopped,
    worker_failed,
};

/// Experimental: may change or be removed without notice.
/// Callback invoked for each fresh `temporal.worker.Worker` created per invocation to register
/// workflows, activities, and Nexus services.
pub const Registrar = struct {
    ptr: ?*anyopaque = null,
    register: *const fn (ptr: ?*anyopaque, w: *temporal.worker.Worker) RegisterError!void,
};

/// Experimental: may change or be removed without notice.
/// Context passed to each `ShutdownHook` after the worker has drained.
pub const ShutdownContext = struct {
    io: Io,
    allocator: Allocator,
    stop_reason: StopReason,
    remaining: Io.Duration,
};

/// Experimental: may change or be removed without notice.
/// Hook executed in registration order after the worker stops and drains at the end of an
/// invocation.
pub const ShutdownHook = struct {
    name: []const u8 = "",
    ptr: ?*anyopaque = null,
    run: *const fn (ptr: ?*anyopaque, ctx: ShutdownContext) ShutdownHookError!void,
};

/// Experimental: may change or be removed without notice.
/// Parameters describing a single AWS Lambda invocation. Set at most one of `deadline_ms` or
/// `remaining`; setting both returns `error.InvalidDeadline`.
pub const Invocation = struct {
    request_id: []const u8 = "",
    invoked_function_arn: []const u8 = "",
    deadline_ms: ?i64 = null,
    remaining: ?Io.Duration = null,
    payload: []const u8 = "",
};

/// Experimental: may change or be removed without notice.
/// Summary returned after an invocation's worker has stopped, drained, and run shutdown hooks.
pub const InvocationResult = struct {
    stop_reason: StopReason,
    /// Number of tasks started (`markUsed`) on wrapped fixed and custom slot suppliers during this
    /// invocation, plus activity attempts counted via the session interceptor when
    /// `worker_options.sessions` is enabled (session host-queue attempts and unwrapped fixed
    /// main-queue attempts). Tasks executed on unwrapped `.resource_based` slot suppliers
    /// (permitted only when `idle_timeout` is disabled) are omitted from this count.
    tasks_executed: u64,
};

/// Experimental: may change or be removed without notice.
/// Configuration for a serverless Lambda worker `Handler`.
pub const Options = struct {
    task_queue: []const u8,
    registrar: Registrar,
    deployment_version: ?temporal.deployment.Version = null,
    default_versioning_behavior: temporal.workflow.VersioningBehavior = .pinned,
    client: ?*temporal.client.Client = null,
    client_options: ?temporal.client.Options = null,
    load_options: temporal.client.LoadOptions = .{},
    worker_options: temporal.worker.Options = .{},
    graceful_shutdown_period: Io.Duration = default_graceful_shutdown_period,
    shutdown_deadline_buffer: Io.Duration = default_shutdown_deadline_buffer,
    idle_timeout: ?Io.Duration = null,
    max_cached_workflows: u32 = 0,
    shutdown_hooks: []const ShutdownHook = &.{},
};

/// Experimental: may change or be removed without notice.
/// Parses a non-negative duration string such as `"0"`, `"500ms"`, `"5s"`, `"1m30s"`, `"1.5s"`,
/// `"250us"`, `"250µs"`, `"100ns"`, or `"2h"`. Rejects empty, malformed, negative, or
/// overflowing inputs with `error.InvalidDuration`.
pub fn parseDuration(text: []const u8) DurationParseError!Io.Duration {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    if (trimmed.len == 0) return error.InvalidDuration;
    if (trimmed[0] == '-' or trimmed[0] == '+') return error.InvalidDuration;
    if (std.mem.eql(u8, trimmed, "0")) return .zero;

    var pos: usize = 0;
    var total_ns: u128 = 0;
    const max_ns: u128 = @intCast(std.math.maxInt(i64));
    var segments: usize = 0;

    while (pos < trimmed.len) {
        const num_start = pos;
        var int_part: u128 = 0;
        var int_digits: usize = 0;
        while (pos < trimmed.len and std.ascii.isDigit(trimmed[pos])) : (pos += 1) {
            const digit: u128 = trimmed[pos] - '0';
            int_part = std.math.mul(u128, int_part, 10) catch return error.InvalidDuration;
            int_part = std.math.add(u128, int_part, digit) catch return error.InvalidDuration;
            if (int_part > max_ns) return error.InvalidDuration;
            int_digits += 1;
        }

        var frac_part: u128 = 0;
        var frac_scale: u128 = 1;
        var frac_digits: usize = 0;
        if (pos < trimmed.len and trimmed[pos] == '.') {
            pos += 1;
            while (pos < trimmed.len and std.ascii.isDigit(trimmed[pos])) : (pos += 1) {
                const digit: u128 = trimmed[pos] - '0';
                // Keep up to 9 fractional digits (nanosecond precision for seconds, exact enough
                // for all units up to hours without overflowing u128).
                if (frac_digits < 12) {
                    frac_part = frac_part * 10 + digit;
                    frac_scale *= 10;
                }
                frac_digits += 1;
            }
            if (int_digits == 0 and frac_digits == 0) return error.InvalidDuration;
        }
        if (pos == num_start or (int_digits == 0 and frac_digits == 0)) return error.InvalidDuration;

        const unit_start = pos;
        while (pos < trimmed.len and !std.ascii.isDigit(trimmed[pos]) and trimmed[pos] != '.') : (pos += 1) {}
        const unit = trimmed[unit_start..pos];
        if (unit.len == 0) return error.InvalidDuration;

        const unit_ns: u128 = unitNanoseconds(unit) orelse return error.InvalidDuration;

        const whole_ns = std.math.mul(u128, int_part, unit_ns) catch return error.InvalidDuration;
        if (whole_ns > max_ns) return error.InvalidDuration;

        const frac_num = std.math.mul(u128, frac_part, unit_ns) catch return error.InvalidDuration;
        const frac_ns = frac_num / frac_scale;

        total_ns = std.math.add(u128, total_ns, whole_ns) catch return error.InvalidDuration;
        total_ns = std.math.add(u128, total_ns, frac_ns) catch return error.InvalidDuration;
        if (total_ns > max_ns) return error.InvalidDuration;
        segments += 1;
    }

    if (segments == 0) return error.InvalidDuration;
    return .fromNanoseconds(@intCast(total_ns));
}

fn unitNanoseconds(unit: []const u8) ?u128 {
    if (std.mem.eql(u8, unit, "ns")) return 1;
    if (std.mem.eql(u8, unit, "us") or std.mem.eql(u8, unit, "\xc2\xb5s") or std.mem.eql(u8, unit, "\xce\xbcs")) return std.time.ns_per_us;
    if (std.mem.eql(u8, unit, "ms")) return std.time.ns_per_ms;
    if (std.mem.eql(u8, unit, "s")) return std.time.ns_per_s;
    if (std.mem.eql(u8, unit, "m")) return std.time.ns_per_min;
    if (std.mem.eql(u8, unit, "h")) return std.time.ns_per_hour;
    return null;
}

/// Experimental: may change or be removed without notice.
/// Looks up an environment variable from `override_env`, then `fallback_env`, then the process
/// environment unless `disable_process_env` is true.
pub fn lookupEnv(
    override_env: ?*const std.process.Environ.Map,
    fallback_env: ?*const std.process.Environ.Map,
    disable_process_env: bool,
    name: []const u8,
) ?[]const u8 {
    if (override_env) |m| return m.get(name);
    if (fallback_env) |m| return m.get(name);
    if (disable_process_env) return null;
    const process_env: temporal.client.ConfigEnv = .{ .map = null };
    return process_env.get(name);
}

/// Experimental: may change or be removed without notice.
/// Resolves the effective idle timeout duration (`null` when disabled). Prefers
/// `options.idle_timeout` when non-null; otherwise parses `TEMPORAL_SERVERLESS_WORKER_IDLE_TIMEOUT`.
pub fn resolveIdleTimeout(
    options: Options,
    env: ?*const std.process.Environ.Map,
) error{ InvalidOptions, InvalidDuration }!?Io.Duration {
    if (options.idle_timeout) |d| {
        if (d.nanoseconds < 0) {
            log.warn("aws.lambdaworker: Options.idle_timeout ({f}) must not be negative", .{d});
            return error.InvalidOptions;
        }
        return if (d.nanoseconds == 0) null else d;
    }

    const raw = lookupEnv(env, options.load_options.env, options.load_options.disable_env, idle_timeout_env_var) orelse return null;
    const parsed = parseDuration(raw) catch {
        log.warn("aws.lambdaworker: {s} value \"{f}\" is not a valid non-negative duration (expected e.g. \"500ms\", \"2s\", \"1m\", or \"0\")", .{ idle_timeout_env_var, std.zig.fmtString(raw) });
        return error.InvalidDuration;
    };
    return if (parsed.nanoseconds == 0) null else parsed;
}

/// Experimental: may change or be removed without notice.
/// Builds a default worker/client identity from AWS Lambda environment variables
/// (`AWS_LAMBDA_FUNCTION_NAME`, `AWS_LAMBDA_FUNCTION_VERSION`, `AWS_LAMBDA_LOG_STREAM_NAME`),
/// returning an empty slice when none are set.
pub fn resolveLambdaIdentity(
    arena: Allocator,
    env: ?*const std.process.Environ.Map,
    disable_process_env: bool,
) error{OutOfMemory}![]const u8 {
    const fn_name = lookupEnv(env, null, disable_process_env, "AWS_LAMBDA_FUNCTION_NAME") orelse "";
    const fn_version = lookupEnv(env, null, disable_process_env, "AWS_LAMBDA_FUNCTION_VERSION") orelse "";
    const log_stream = lookupEnv(env, null, disable_process_env, "AWS_LAMBDA_LOG_STREAM_NAME") orelse "";

    if (fn_name.len == 0) {
        if (log_stream.len == 0) return "";
        return arena.dupe(u8, log_stream);
    }

    var buf: std.ArrayList(u8) = .empty;
    try buf.appendSlice(arena, fn_name);
    if (fn_version.len > 0) {
        try buf.append(arena, ':');
        try buf.appendSlice(arena, fn_version);
    }
    if (log_stream.len > 0) {
        try buf.append(arena, '@');
        try buf.appendSlice(arena, log_stream);
    }
    return buf.items;
}

/// Experimental: may change or be removed without notice.
/// Returns true if any slot supplier in `tuner` is `.resource_based`.
pub fn hasResourceBasedSlots(tuner: temporal.worker.Tuner) bool {
    return tuner.workflow == .resource_based or
        tuner.activity == .resource_based or
        tuner.local_activity == .resource_based or
        tuner.nexus == .resource_based;
}

/// Experimental: may change or be removed without notice.
/// Validates `worker_options` against `idle_timeout` and `IdleTracker` wrapping constraints
/// (used both in `resolveWorkerOptions` and after `temporal.worker.Worker.init` applies plugins).
pub fn validateWorkerOptionsForTracking(
    worker_options: temporal.worker.Options,
    idle_timeout: ?Io.Duration,
) error{InvalidOptions}!void {
    if (idle_timeout != null and worker_options.sessions != null) {
        log.warn("aws.lambdaworker: idle_timeout cannot be combined with Options.worker_options.sessions; session cores use internal slot suppliers and internal session-creation activities that cannot be tracked for idle shutdown", .{});
        return error.InvalidOptions;
    }

    if (worker_options.tuner) |tuner| {
        const defaults: temporal.worker.Options = .{};
        inline for (.{
            "max_concurrent_workflow_task_executions",
            "max_concurrent_activity_executions",
            "max_concurrent_local_activity_executions",
            "max_concurrent_nexus_task_executions",
        }) |field| {
            if (@field(worker_options, field) != @field(defaults, field)) {
                log.warn("aws.lambdaworker: Options.worker_options.{s} cannot be changed when Options.worker_options.tuner is set", .{field});
                return error.InvalidOptions;
            }
        }
        if (idle_timeout != null and hasResourceBasedSlots(tuner)) {
            log.warn("aws.lambdaworker: idle_timeout cannot be combined with a resource_based slot supplier; use fixed or custom slots", .{});
            return error.InvalidOptions;
        }
        inline for (.{ "workflow", "activity", "local_activity", "nexus" }) |slot_field| {
            switch (@field(tuner, slot_field)) {
                .fixed => |n| {
                    if (n == 0) {
                        log.warn("aws.lambdaworker: Options.worker_options.tuner.{s}.fixed must be positive", .{slot_field});
                        return error.InvalidOptions;
                    }
                    if (comptime std.mem.eql(u8, slot_field, "workflow")) {
                        if (worker_options.max_cached_workflows > 0 and n < 2) {
                            log.warn("aws.lambdaworker: Options.worker_options.tuner.workflow.fixed must be at least 2 when max_cached_workflows > 0", .{});
                            return error.InvalidOptions;
                        }
                    }
                },
                .resource_based, .custom => {},
            }
        }
    } else {
        inline for (.{
            "max_concurrent_workflow_task_executions",
            "max_concurrent_activity_executions",
            "max_concurrent_local_activity_executions",
            "max_concurrent_nexus_task_executions",
        }) |field| {
            if (@field(worker_options, field) == 0) {
                log.warn("aws.lambdaworker: Options.worker_options.{s} must be positive", .{field});
                return error.InvalidOptions;
            }
        }
        if (worker_options.max_cached_workflows > 0 and worker_options.max_concurrent_workflow_task_executions < 2) {
            log.warn("aws.lambdaworker: Options.worker_options.max_concurrent_workflow_task_executions must be at least 2 when max_cached_workflows > 0", .{});
            return error.InvalidOptions;
        }
    }
}

/// Experimental: may change or be removed without notice.
/// Validates that `graceful_shutdown_period` is non-negative and does not exceed
/// `shutdown_deadline_buffer` when positive. Used both in `resolveWorkerOptions` and after
/// `temporal.worker.Worker.init` applies worker plugins.
pub fn validateGracefulShutdownPeriod(
    graceful_shutdown_period: Io.Duration,
    shutdown_deadline_buffer: Io.Duration,
) error{InvalidOptions}!void {
    if (graceful_shutdown_period.nanoseconds < 0) {
        log.warn(
            "aws.lambdaworker: graceful_shutdown_period ({f}) must not be negative",
            .{graceful_shutdown_period},
        );
        return error.InvalidOptions;
    }
    if (graceful_shutdown_period.nanoseconds > 0 and
        shutdown_deadline_buffer.nanoseconds < graceful_shutdown_period.nanoseconds)
    {
        log.warn(
            "aws.lambdaworker: Options.shutdown_deadline_buffer ({f}) must be at least graceful_shutdown_period ({f}) so in-flight activity attempts can drain before the Lambda deadline",
            .{ shutdown_deadline_buffer, graceful_shutdown_period },
        );
        return error.InvalidOptions;
    }
}

/// Experimental: may change or be removed without notice.
/// Validates `options` and produces the resolved `temporal.worker.Options` with serverless defaults
/// (`max_cached_workflows`, `graceful_shutdown_period`, and pinned worker deployment versioning
/// when `deployment_version` is set). Any allocated strings live in `arena`.
pub fn resolveWorkerOptions(
    arena: Allocator,
    options: Options,
    env: ?*const std.process.Environ.Map,
) error{ OutOfMemory, InvalidOptions, InvalidDuration }!temporal.worker.Options {
    if (options.task_queue.len == 0) {
        log.warn("aws.lambdaworker: Options.task_queue must not be empty", .{});
        return error.InvalidOptions;
    }
    if (options.shutdown_deadline_buffer.nanoseconds < 0) {
        log.warn("aws.lambdaworker: Options.shutdown_deadline_buffer ({f}) must not be negative", .{options.shutdown_deadline_buffer});
        return error.InvalidOptions;
    }
    try validateGracefulShutdownPeriod(options.graceful_shutdown_period, options.shutdown_deadline_buffer);
    if (options.deployment_version != null and options.worker_options.deployment != null) {
        log.warn("aws.lambdaworker: Options.deployment_version and Options.worker_options.deployment cannot both be set; set only one", .{});
        return error.InvalidOptions;
    }

    const idle_timeout = try resolveIdleTimeout(options, env);

    var resolved = options.worker_options;
    resolved.max_cached_workflows = options.max_cached_workflows;
    resolved.graceful_shutdown_period = options.graceful_shutdown_period;

    if (options.deployment_version) |v| {
        if (v.deployment_name.len == 0 or v.build_id.len == 0) {
            log.warn("aws.lambdaworker: Options.deployment_version requires non-empty deployment_name and build_id", .{});
            return error.InvalidOptions;
        }
        if (resolved.build_id.len > 0) {
            log.warn("aws.lambdaworker: Options.deployment_version cannot be combined with Options.worker_options.build_id", .{});
            return error.InvalidOptions;
        }
        resolved.deployment = .{
            .deployment_name = try arena.dupe(u8, v.deployment_name),
            .build_id = try arena.dupe(u8, v.build_id),
            .use_worker_versioning = true,
            .default_versioning_behavior = options.default_versioning_behavior,
        };
    }

    try validateWorkerOptionsForTracking(resolved, idle_timeout);

    return resolved;
}
