const std = @import("std");
const temporal = @import("temporal");
const streams = @import("workflowstreams.zig");

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;

    // The client and worker are heavyweight objects that should be created once per process.
    const options = try temporal.client.loadDefaultOptions(init.arena.allocator());
    var client = temporal.client.Client.connect(gpa, io, options) catch |err| {
        std.log.err("Unable to create client: {t}", .{err});
        std.process.exit(1);
    };
    defer client.close();

    var w = try temporal.worker.Worker.init(gpa, io, &client, streams.task_queue, .{});
    defer w.deinit();

    try w.registerWorkflow(streams.OrderWorkflow);
    try w.registerWorkflow(streams.PipelineWorkflow);
    try w.registerWorkflow(streams.HubWorkflow);
    try w.registerWorkflow(streams.TickerWorkflow);
    try w.registerActivity(streams.ChargeCard);

    w.runUntilSignal() catch |err| {
        std.log.err("Unable to start worker: {t}", .{err});
        std.process.exit(1);
    };
}
