//! Tests for the GCP Cloud Run worker pool sample: the `ComposeGreeting` activity,
//! `GreetingWorkflow`, `runnerOptions` deployment-versioning resolution, and end-to-end
//! execution through `cloudrun.Runner` and `cloudrun.IdPlugin` against a `DevServer`.

const std = @import("std");
const temporal = @import("temporal");
const cloudrun = @import("temporal_gcp_cloudrun");
const gcp = @import("gcp.zig");

const testing = std.testing;
const Environ = std.process.Environ;

fn activityDouble(ctx: *temporal.activity.Context, name: []const u8) error{ OutOfMemory, TestExpectedEqual }![]const u8 {
    try testing.expectEqualStrings("Temporal", name);
    return ctx.allocator().dupe(u8, "Hello from Cloud Run, Temporal!");
}

fn runRunner(r: *cloudrun.Runner) cloudrun.RunError!void {
    return r.run();
}

test "ComposeGreeting activity formats Cloud Run greeting" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var env: temporal.testing.ActivityEnvironment = .init(testing.io);
    const result = try env.executeActivity(gcp.ComposeGreeting, .{"Temporal"}, arena.allocator());
    try testing.expectEqualStrings("Hello from Cloud Run, Temporal!", result);
}

test "GreetingWorkflow executes ComposeGreeting and returns the greeting" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(gcp.GreetingWorkflow);
    try env.registerActivityAs(gcp.ComposeGreeting, activityDouble);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const result = try env.executeWorkflow(gcp.GreetingWorkflow, .{"Temporal"}, arena.allocator(), null);
    try testing.expectEqualStrings("Hello from Cloud Run, Temporal!", result);
}

test "runnerOptions defaults to unversioned worker and enables deployment versioning from env" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    // Default local env: Cloud Run shutdown defaults, shutdown hook attached, no deployment versioning.
    {
        var env: Environ.Map = .init(testing.allocator);
        defer env.deinit();

        const opts = gcp.runnerOptions(&env);
        try testing.expectEqualStrings(gcp.task_queue, opts.task_queue);
        try testing.expectEqual(cloudrun.default_graceful_shutdown_period, opts.graceful_shutdown_period);
        try testing.expectEqual(cloudrun.default_shutdown_grace_period, opts.shutdown_grace_period);
        try testing.expect(opts.handle_signals);
        try testing.expectEqual(@as(usize, 1), opts.shutdown_hooks.len);
        try testing.expectEqualStrings("", opts.deployment_name);
        try testing.expectEqual(@as(?temporal.deployment.Version, null), opts.deployment_version);

        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), opts, .{});
        try testing.expectEqual(@as(?temporal.worker.DeploymentOptions, null), resolved.deployment);
    }

    // TEMPORAL_DEPLOYMENT_NAME alone leaves deployment versioning disabled.
    {
        var env: Environ.Map = .init(testing.allocator);
        defer env.deinit();
        try env.put("TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings");

        const opts = gcp.runnerOptions(&env);
        try testing.expectEqualStrings("", opts.deployment_name);
        try testing.expectEqual(@as(?temporal.deployment.Version, null), opts.deployment_version);
    }

    // TEMPORAL_DEPLOYMENT_NAME + K_REVISION resolves build_id from K_REVISION.
    {
        var env: Environ.Map = .init(testing.allocator);
        defer env.deinit();
        try env.put("TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings");
        try env.put("K_REVISION", "gcp-greetings-00003-xyz");

        const opts = gcp.runnerOptions(&env);
        try testing.expectEqualStrings("gcp-greetings", opts.deployment_name);
        try testing.expectEqual(@as(?temporal.deployment.Version, null), opts.deployment_version);

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), opts, meta);
        const dep = resolved.deployment orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings("gcp-greetings", dep.deployment_name);
        try testing.expectEqualStrings("gcp-greetings-00003-xyz", dep.build_id);
        try testing.expect(dep.use_worker_versioning);
    }

    // TEMPORAL_DEPLOYMENT_NAME + CLOUD_RUN_REVISION resolves build_id from CLOUD_RUN_REVISION.
    {
        var env: Environ.Map = .init(testing.allocator);
        defer env.deinit();
        try env.put("TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings");
        try env.put("CLOUD_RUN_REVISION", "gcp-greetings-00004-pool");

        const opts = gcp.runnerOptions(&env);
        try testing.expectEqualStrings("gcp-greetings", opts.deployment_name);

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), opts, meta);
        const dep = resolved.deployment orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings("gcp-greetings", dep.deployment_name);
        try testing.expectEqualStrings("gcp-greetings-00004-pool", dep.build_id);
    }

    // TEMPORAL_DEPLOYMENT_NAME + TEMPORAL_BUILD_ID takes precedence over K_REVISION.
    {
        var env: Environ.Map = .init(testing.allocator);
        defer env.deinit();
        try env.put("TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings");
        try env.put("TEMPORAL_BUILD_ID", "build-42");
        try env.put("K_REVISION", "gcp-greetings-00005-abc");

        const opts = gcp.runnerOptions(&env);
        try testing.expectEqualStrings("", opts.deployment_name);
        const dv = opts.deployment_version orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings("gcp-greetings", dv.deployment_name);
        try testing.expectEqualStrings("build-42", dv.build_id);

        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), opts, .{});
        const dep = resolved.deployment orelse return error.TestUnexpectedResult;
        try testing.expectEqualStrings("gcp-greetings", dep.deployment_name);
        try testing.expectEqualStrings("build-42", dep.build_id);
    }
}

test "cloudrun.Runner and cloudrun.IdPlugin execute GreetingWorkflow end to end against DevServer" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);

    var env: Environ.Map = .init(testing.allocator);
    defer env.deinit();
    try env.put("TEMPORAL_ADDRESS", server.address());
    try env.put("TEMPORAL_NAMESPACE", server.namespace);
    try env.put("CLOUD_RUN_WORKER_POOL", "gcp-greetings-pool");
    try env.put("K_REVISION", "gcp-greetings-pool-00001-abc");

    const expected_identity = "gcp-greetings-pool@gcp-greetings-pool-00001-abc";

    // Exercise cloudrun.IdPlugin directly on a caller client.
    var id_plugin = try cloudrun.IdPlugin.init(testing.allocator, testing.io, .{
        .env = &env,
        .query_metadata_server = false,
    });
    defer id_plugin.deinit();
    try testing.expectEqualStrings(expected_identity, id_plugin.metadata().identity);

    var caller_opts = server.clientOptions();
    const caller_plugins = [_]temporal.Plugin{id_plugin.plugin()};
    caller_opts.plugins = &caller_plugins;
    var caller = try temporal.client.Client.connect(testing.allocator, testing.io, caller_opts);
    defer caller.close();
    try testing.expectEqualStrings(expected_identity, caller.identity);

    // Exercise cloudrun.Runner configured by gcp.runnerOptions.
    var stop_handle = cloudrun.StopHandle.init();
    var runner_opts = gcp.runnerOptions(&env);
    runner_opts.load_options.disable_file = true;
    runner_opts.identity_options.query_metadata_server = false;
    runner_opts.handle_signals = false;
    runner_opts.stop_handle = &stop_handle;

    var runner = try cloudrun.Runner.init(testing.allocator, testing.io, runner_opts);
    defer runner.deinit();
    try testing.expectEqualStrings(expected_identity, runner.metadata().identity);
    try testing.expectEqualStrings(expected_identity, runner.client.identity);

    var running = try testing.io.concurrent(runRunner, .{&runner});
    var stopped = false;
    defer if (!stopped) {
        stop_handle.stop();
        running.await(testing.io) catch {};
    };

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var wf = try caller.executeWorkflow(gcp.GreetingWorkflow, .{
        .id = "gcp-cloud-run-runner-test",
        .task_queue = gcp.task_queue,
    }, .{"Temporal"});
    defer wf.deinit();

    const result = try wf.get(arena.allocator());
    try testing.expectEqualStrings("Hello from Cloud Run, Temporal!", result);

    stop_handle.stop();
    stopped = true;
    try running.await(testing.io);
}
