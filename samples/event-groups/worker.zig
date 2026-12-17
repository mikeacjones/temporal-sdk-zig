const std = @import("std");
const temporal = @import("temporal");
const event_groups = @import("event_groups.zig");

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;

    const options = try temporal.client.loadDefaultOptions(init.arena.allocator());
    var client = temporal.client.Client.connect(gpa, io, options) catch |err| {
        std.log.err("Unable to create client: {t}", .{err});
        std.process.exit(1);
    };
    defer client.close();

    var w = try temporal.worker.Worker.init(gpa, io, &client, event_groups.task_queue, .{});
    defer w.deinit();

    try w.registerWorkflow(event_groups.OrderWorkflow);
    try w.registerActivity(event_groups.RecordStep);

    w.runUntilSignal() catch |err| {
        std.log.err("Unable to start worker: {t}", .{err});
        std.process.exit(1);
    };
}
