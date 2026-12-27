//! Google Cloud Run worker pool sample demonstrating `temporal_gcp_cloudrun`.
//!
//! Shares the workflow (`GreetingWorkflow`), activity (`ComposeGreeting`), task queue
//! (`"gcp-cloud-run"`), `cloudrun.Registrar`, shutdown hook, and `runnerOptions` helper across
//! `worker.zig`, `starter.zig`, and `workflow_test.zig`.
//!
//! `runnerOptions` configures envconfig client loading (`TEMPORAL_*` / `TEMPORAL_CONFIG_FILE`),
//! Cloud Run worker identity (`cloudrun.IdPlugin`), Cloud Run's 8s/10s graceful shutdown
//! defaults, an ordered shutdown hook that logs clean drain, and optional Worker Deployment
//! versioning when `TEMPORAL_DEPLOYMENT_NAME` is paired with `TEMPORAL_BUILD_ID`, `K_REVISION`,
//! or `CLOUD_RUN_REVISION`.

const std = @import("std");
const temporal = @import("temporal");
const cloudrun = @import("temporal_gcp_cloudrun");
const workflow = temporal.workflow;
const activity = temporal.activity;

pub const task_queue = "gcp-cloud-run";
pub const default_workflow_id = "gcp-cloud-run-greeting";

fn greetingWorkflow(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const logger = ctx.logger();
    logger.info("GreetingWorkflow started", .{ .name = name });

    const greeting = ctx.executeActivity(ComposeGreeting, .{
        .start_to_close_timeout = .fromSeconds(10),
    }, .{name});
    const result = greeting.get() catch |err| {
        logger.err("ComposeGreeting activity failed", .{ .err = err });
        return err;
    };

    logger.info("GreetingWorkflow completed", .{ .result = result });
    return result;
}

pub const GreetingWorkflow = workflow.Def("GreetingWorkflow", greetingWorkflow);

fn composeGreeting(ctx: *activity.Context, name: []const u8) error{OutOfMemory}![]const u8 {
    ctx.logger().info("ComposeGreeting", .{ .name = name });
    return ctx.allocator().print("Hello from Cloud Run, {s}!", .{name});
}

pub const ComposeGreeting = activity.Def("ComposeGreeting", composeGreeting);

pub fn register(_: ?*anyopaque, w: *temporal.worker.Worker) cloudrun.RegisterError!void {
    try w.registerWorkflow(GreetingWorkflow);
    try w.registerActivity(ComposeGreeting);
}

pub const registrar: cloudrun.Registrar = .{ .register = register };

fn logShutdownDrain(_: ?*anyopaque, ctx: cloudrun.ShutdownContext) cloudrun.ShutdownHookError!void {
    std.log.info("Cloud Run worker drained cleanly (remaining grace: {f})", .{ctx.remaining});
}

pub const shutdown_hooks = [_]cloudrun.ShutdownHook{
    .{ .name = "log-drain", .run = logShutdownDrain },
};

/// Builds `cloudrun.Options` from `env` using Cloud Run defaults and Temporal envconfig.
///
/// Worker Deployment versioning stays disabled by default so unversioned workflow starts
/// route cleanly in local development and `samples-test`. When `TEMPORAL_DEPLOYMENT_NAME` is
/// set together with `TEMPORAL_BUILD_ID`, explicit deployment versioning is enabled; when set
/// with `K_REVISION` or `CLOUD_RUN_REVISION`, the revision supplies the build ID.
pub fn runnerOptions(env: *const std.process.Environ.Map) cloudrun.Options {
    var opts: cloudrun.Options = .{
        .task_queue = task_queue,
        .registrar = registrar,
        .load_options = .{ .env = env },
        .identity_options = .{ .env = env },
        .shutdown_hooks = &shutdown_hooks,
    };
    if (nonEmpty(env, "TEMPORAL_DEPLOYMENT_NAME")) |deployment_name| {
        if (nonEmpty(env, "TEMPORAL_BUILD_ID")) |build_id| {
            opts.deployment_version = .{
                .deployment_name = deployment_name,
                .build_id = build_id,
            };
        } else if (nonEmpty(env, "K_REVISION") != null or nonEmpty(env, "CLOUD_RUN_REVISION") != null) {
            opts.deployment_name = deployment_name;
        }
    }
    return opts;
}

fn nonEmpty(env: *const std.process.Environ.Map, key: []const u8) ?[]const u8 {
    const value = env.get(key) orelse return null;
    if (value.len == 0) return null;
    return value;
}
