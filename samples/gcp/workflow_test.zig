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

    const cases = [_]struct {
        vars: []const [2][]const u8,
        want_deployment: ?temporal.deployment.Version = null,
    }{
        .{ .vars = &.{} },
        .{ .vars = &.{.{ "TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings" }} },
        .{
            .vars = &.{ .{ "TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings" }, .{ "K_REVISION", "gcp-greetings-00003-xyz" } },
            .want_deployment = .{ .deployment_name = "gcp-greetings", .build_id = "gcp-greetings-00003-xyz" },
        },
        .{
            .vars = &.{ .{ "TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings" }, .{ "CLOUD_RUN_REVISION", "gcp-greetings-00004-pool" } },
            .want_deployment = .{ .deployment_name = "gcp-greetings", .build_id = "gcp-greetings-00004-pool" },
        },
        .{
            .vars = &.{
                .{ "TEMPORAL_DEPLOYMENT_NAME", "gcp-greetings" },
                .{ "TEMPORAL_BUILD_ID", "build-42" },
                .{ "K_REVISION", "gcp-greetings-00005-abc" },
            },
            .want_deployment = .{ .deployment_name = "gcp-greetings", .build_id = "build-42" },
        },
    };

    for (cases) |tc| {
        var env: Environ.Map = .init(testing.allocator);
        defer env.deinit();
        for (tc.vars) |kv| try env.put(kv[0], kv[1]);

        const opts = gcp.runnerOptions(&env);
        try testing.expectEqualStrings(gcp.task_queue, opts.task_queue);
        try testing.expectEqual(@as(usize, 1), opts.shutdown_hooks.len);

        const meta = try cloudrun.resolveMetadata(arena.allocator(), testing.io, .{
            .env = &env,
            .query_metadata_server = false,
        });
        const resolved = try cloudrun.resolveWorkerOptions(arena.allocator(), opts, meta);
        if (tc.want_deployment) |want| {
            const dep = resolved.deployment orelse return error.TestUnexpectedResult;
            try testing.expectEqualStrings(want.deployment_name, dep.deployment_name);
            try testing.expectEqualStrings(want.build_id, dep.build_id);
            try testing.expect(dep.use_worker_versioning);
        } else {
            try testing.expectEqual(@as(?temporal.worker.DeploymentOptions, null), resolved.deployment);
        }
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

    var running = try testing.io.concurrent(cloudrun.Runner.run, .{&runner});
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
