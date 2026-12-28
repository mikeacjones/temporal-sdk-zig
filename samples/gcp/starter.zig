//! Starts `GreetingWorkflow` on the `"gcp-cloud-run"` task queue using Temporal envconfig
//! (`temporal.client.loadDefaultOptions`), waits for completion, and logs the workflow ID,
//! run ID, and greeting result.

const std = @import("std");
const temporal = @import("temporal");
const gcp = @import("gcp.zig");

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();

    // The client is a heavyweight object that should be created once per process.
    const options = try temporal.client.loadDefaultOptions(arena);
    var client = temporal.client.Client.connect(gpa, io, options) catch |err| {
        std.log.err("Unable to create client: {t}", .{err});
        std.process.exit(1);
    };
    defer client.close();

    var run = client.executeWorkflow(gcp.GreetingWorkflow, .{
        .id = "gcp-cloud-run-greeting",
        .task_queue = gcp.task_queue,
    }, .{"Temporal"}) catch |err| {
        std.log.err("Unable to execute workflow: {t}", .{err});
        std.process.exit(1);
    };
    defer run.deinit();

    std.log.info("Started workflow WorkflowID={s} RunID={s}", .{ run.id, run.run_id });

    const result = run.get(arena) catch |err| {
        std.log.err("Unable to get workflow result: {t}", .{err});
        std.process.exit(1);
    };
    std.log.info("Workflow result: {s}", .{result});
}
