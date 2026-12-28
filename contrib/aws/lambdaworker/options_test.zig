//! Unit tests for `options.zig`: duration parsing, AWS Lambda identity resolution, serverless
//! worker option defaults, pinned worker deployment versioning, and invalid option rejection.

const std = @import("std");
const temporal = @import("temporal");
const root = @import("root.zig");
const options_mod = @import("options.zig");
const testing = std.testing;
const Io = std.Io;

fn dummyRegister(_: ?*anyopaque, _: *temporal.worker.Worker) root.RegisterError!void {}

const dummy_registrar: root.Registrar = .{
    .register = dummyRegister,
};

fn baseOptions() root.Options {
    return .{
        .task_queue = "lambda-tq",
        .registrar = dummy_registrar,
        .load_options = .{ .disable_file = true, .disable_env = true },
    };
}

test "parseDuration accepts zero, single units, decimals, microseconds, and compound durations" {
    try testing.expectEqual(Io.Duration.zero, try root.parseDuration("0"));
    try testing.expectEqual(Io.Duration.zero, try root.parseDuration("0s"));
    try testing.expectEqual(Io.Duration.zero, try root.parseDuration("0ms"));
    try testing.expectEqual(Io.Duration.fromNanoseconds(100), try root.parseDuration("100ns"));
    try testing.expectEqual(Io.Duration.fromMicroseconds(250), try root.parseDuration("250us"));
    try testing.expectEqual(Io.Duration.fromMicroseconds(250), try root.parseDuration("250\xc2\xb5s"));
    try testing.expectEqual(Io.Duration.fromMicroseconds(250), try root.parseDuration("250\xce\xbcs"));
    try testing.expectEqual(Io.Duration.fromMilliseconds(500), try root.parseDuration("500ms"));
    try testing.expectEqual(Io.Duration.fromSeconds(5), try root.parseDuration("5s"));
    try testing.expectEqual(Io.Duration.fromMilliseconds(1500), try root.parseDuration("1.5s"));
    try testing.expectEqual(Io.Duration.fromMilliseconds(500), try root.parseDuration(".5s"));
    try testing.expectEqual(Io.Duration.fromSeconds(90), try root.parseDuration("1m30s"));
    try testing.expectEqual(Io.Duration.fromSeconds(3661), try root.parseDuration("1h1m1s"));
    try testing.expectEqual(Io.Duration.fromMilliseconds(1250), try root.parseDuration("  1s250ms  "));
}

test "parseDuration rejects empty, negative, malformed, unknown-unit, and overflowing strings" {
    const invalid = [_][]const u8{
        "",
        "   ",
        "-1s",
        "-0s",
        "-500ms",
        "+5s",
        "5",
        "5d",
        "10x",
        "abc",
        "1.2.3s",
        ".s",
        "1s2",
        "999999999999999999999h",
    };
    for (invalid) |raw| {
        try testing.expectError(error.InvalidDuration, root.parseDuration(raw));
    }
}

test "resolveWorkerOptions applies serverless defaults and pinned deployment versioning" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var opts = baseOptions();
    opts.deployment_version = .{
        .deployment_name = "orders-lambda",
        .build_id = "2026-12-26-v1",
    };

    const resolved = try root.resolveWorkerOptions(arena, opts, null);
    try testing.expectEqual(@as(u32, 0), resolved.max_cached_workflows);
    try testing.expectEqual(root.default_graceful_shutdown_period, resolved.graceful_shutdown_period);
    try testing.expect(resolved.deployment != null);
    const dep = resolved.deployment.?;
    try testing.expectEqualStrings("orders-lambda", dep.deployment_name);
    try testing.expectEqualStrings("2026-12-26-v1", dep.build_id);
    try testing.expect(dep.use_worker_versioning);
    try testing.expectEqual(temporal.workflow.VersioningBehavior.pinned, dep.default_versioning_behavior);

    // Caller can override default_versioning_behavior (e.g. .auto_upgrade) and max_cached_workflows.
    opts.default_versioning_behavior = .auto_upgrade;
    opts.max_cached_workflows = 16;
    const overridden = try root.resolveWorkerOptions(arena, opts, null);
    try testing.expectEqual(@as(u32, 16), overridden.max_cached_workflows);
    try testing.expectEqual(temporal.workflow.VersioningBehavior.auto_upgrade, overridden.deployment.?.default_versioning_behavior);
}

test "resolveIdleTimeout prefers Options.idle_timeout over env and parses TEMPORAL_SERVERLESS_WORKER_IDLE_TIMEOUT" {
    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put(root.idle_timeout_env_var, "750ms");

    var opts = baseOptions();
    opts.load_options.disable_env = false;

    // Reads from env when Options.idle_timeout is null.
    try testing.expectEqual(@as(?Io.Duration, .fromMilliseconds(750)), try options_mod.resolveIdleTimeout(opts, &env));

    // Explicit Options.idle_timeout overrides env, including .zero to disable.
    opts.idle_timeout = .fromSeconds(3);
    try testing.expectEqual(@as(?Io.Duration, .fromSeconds(3)), try options_mod.resolveIdleTimeout(opts, &env));

    opts.idle_timeout = .zero;
    try testing.expectEqual(@as(?Io.Duration, null), try options_mod.resolveIdleTimeout(opts, &env));

    // Env "0" disables idle timeout.
    opts.idle_timeout = null;
    try env.put(root.idle_timeout_env_var, "0");
    try testing.expectEqual(@as(?Io.Duration, null), try options_mod.resolveIdleTimeout(opts, &env));

    // Malformed or negative env strings return error.InvalidDuration.
    try env.put(root.idle_timeout_env_var, "not-a-duration");
    try testing.expectError(error.InvalidDuration, options_mod.resolveIdleTimeout(opts, &env));

    try env.put(root.idle_timeout_env_var, "-2s");
    try testing.expectError(error.InvalidDuration, options_mod.resolveIdleTimeout(opts, &env));

    try env.put(root.idle_timeout_env_var, "");
    try testing.expectError(error.InvalidDuration, options_mod.resolveIdleTimeout(opts, &env));
}

test "resolveLambdaIdentity formats AWS Lambda identity and falls back cleanly" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();

    // Empty when no AWS Lambda vars are present.
    try testing.expectEqualStrings("", try options_mod.resolveLambdaIdentity(arena, &env, true));

    // Log stream alone falls back to log stream.
    try env.put("AWS_LAMBDA_LOG_STREAM_NAME", "2026/12/26/[$LATEST]abc123");
    try testing.expectEqualStrings("2026/12/26/[$LATEST]abc123", try options_mod.resolveLambdaIdentity(arena, &env, true));

    // Function name + version + log stream.
    try env.put("AWS_LAMBDA_FUNCTION_NAME", "temporal-orders-worker");
    try env.put("AWS_LAMBDA_FUNCTION_VERSION", "$LATEST");
    try testing.expectEqualStrings(
        "temporal-orders-worker:$LATEST@2026/12/26/[$LATEST]abc123",
        try options_mod.resolveLambdaIdentity(arena, &env, true),
    );

    // Function name without log stream.
    var env2: std.process.Environ.Map = .init(testing.allocator);
    defer env2.deinit();
    try env2.put("AWS_LAMBDA_FUNCTION_NAME", "worker-fn");
    try env2.put("AWS_LAMBDA_FUNCTION_VERSION", "42");
    try testing.expectEqualStrings("worker-fn:42", try options_mod.resolveLambdaIdentity(arena, &env2, true));
}

test "resolveWorkerOptions rejects invalid options with error.InvalidOptions or error.InvalidDuration" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const hermetic_load: temporal.client.LoadOptions = .{ .disable_file = true, .disable_env = true };
    const invalid_cases = [_]root.Options{
        // Empty task_queue.
        .{ .task_queue = "", .registrar = dummy_registrar, .load_options = hermetic_load },
        // Negative graceful_shutdown_period / shutdown_deadline_buffer / idle_timeout.
        .{ .task_queue = "lambda-tq", .registrar = dummy_registrar, .load_options = hermetic_load, .graceful_shutdown_period = .fromSeconds(-1) },
        .{ .task_queue = "lambda-tq", .registrar = dummy_registrar, .load_options = hermetic_load, .shutdown_deadline_buffer = .fromSeconds(-1) },
        .{ .task_queue = "lambda-tq", .registrar = dummy_registrar, .load_options = hermetic_load, .idle_timeout = .fromMilliseconds(-100) },
        // shutdown_deadline_buffer < graceful_shutdown_period (when graceful > 0).
        .{ .task_queue = "lambda-tq", .registrar = dummy_registrar, .load_options = hermetic_load, .graceful_shutdown_period = .fromSeconds(5), .shutdown_deadline_buffer = .fromSeconds(4) },
        // Conflicting deployment_version + worker_options.deployment, or empty deployment_name.
        .{
            .task_queue = "lambda-tq",
            .registrar = dummy_registrar,
            .load_options = hermetic_load,
            .deployment_version = .{ .deployment_name = "dep-a", .build_id = "b1" },
            .worker_options = .{ .deployment = .{ .deployment_name = "dep-b", .build_id = "b2" } },
        },
        .{
            .task_queue = "lambda-tq",
            .registrar = dummy_registrar,
            .load_options = hermetic_load,
            .deployment_version = .{ .deployment_name = "", .build_id = "b1" },
        },
        // idle_timeout combined with .resource_based slots or worker_options.sessions.
        .{
            .task_queue = "lambda-tq",
            .registrar = dummy_registrar,
            .load_options = hermetic_load,
            .idle_timeout = .fromSeconds(1),
            .worker_options = .{
                .tuner = .{
                    .activity = .{ .resource_based = .{ .maximum_slots = 10 } },
                    .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.8 },
                },
            },
        },
        .{
            .task_queue = "lambda-tq",
            .registrar = dummy_registrar,
            .load_options = hermetic_load,
            .idle_timeout = .fromMilliseconds(500),
            .worker_options = .{ .sessions = .{} },
        },
    };
    for (invalid_cases) |opts| {
        try testing.expectError(error.InvalidOptions, root.resolveWorkerOptions(arena, opts, null));
    }

    // Env-supplied idle_timeout combined with .resource_based slots or worker_options.sessions.
    var env: std.process.Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put(root.idle_timeout_env_var, "500ms");
    {
        var opts = baseOptions();
        opts.worker_options.tuner = .{
            .workflow = .{ .resource_based = .{ .maximum_slots = 10 } },
            .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.8 },
        };
        try testing.expectError(error.InvalidOptions, root.resolveWorkerOptions(arena, opts, &env));
    }
    {
        var opts = baseOptions();
        opts.worker_options.sessions = .{};
        try testing.expectError(error.InvalidOptions, root.resolveWorkerOptions(arena, opts, &env));

        // worker_options.sessions is allowed when idle_timeout is disabled (null or zero).
        try testing.expect((try root.resolveWorkerOptions(arena, opts, null)).sessions != null);
        opts.idle_timeout = .zero;
        try testing.expect((try root.resolveWorkerOptions(arena, opts, null)).sessions != null);
    }

    // Malformed TEMPORAL_SERVERLESS_WORKER_IDLE_TIMEOUT propagates error.InvalidDuration.
    try env.put(root.idle_timeout_env_var, "bad-duration");
    try testing.expectError(error.InvalidDuration, root.resolveWorkerOptions(arena, baseOptions(), &env));
}
