//! Starts the event-groups order workflow, sends an approval update and a note signal, waits
//! for completion, and prints the event-group markers recorded on each scheduled activity in
//! workflow history.

const std = @import("std");
const temporal = @import("temporal");
const event_groups = @import("event_groups.zig");

fn formatMarkers(arena: std.mem.Allocator, markers: []const temporal.proto.temporal.api.sdk.v1.EventGroupMarker) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (markers, 0..) |m, i| {
        if (i > 0) try out.appendSlice(arena, ", ");
        const v = m.variant orelse continue;
        switch (v) {
            .label => |l| {
                if (l.label) |payload| {
                    const text = try temporal.converter.fromPayload([]const u8, arena, payload);
                    try out.appendSlice(arena, try arena.print("label({s}={s})", .{ l.id, text }));
                } else {
                    try out.appendSlice(arena, try arena.print("label({s})", .{l.id}));
                }
            },
            .inbound_event => |e| {
                try out.appendSlice(arena, try arena.print("inbound_event({d})", .{e.inbound_event_id}));
            },
            .inbound_update => |u| {
                try out.appendSlice(arena, try arena.print("inbound_update({s})", .{u.inbound_update_id}));
            },
        }
    }
    return out.items;
}

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();

    const options = try temporal.client.loadDefaultOptions(arena);
    var client = temporal.client.Client.connect(gpa, io, options) catch |err| {
        std.log.err("Unable to create client: {t}", .{err});
        std.process.exit(1);
    };
    defer client.close();

    const workflow_id = try arena.print("event-groups-{s}", .{try temporal.client.uuid(arena, io)});
    var run = client.executeWorkflow(event_groups.OrderWorkflow, .{
        .id = workflow_id,
        .task_queue = event_groups.task_queue,
    }, .{ "order-42", "Ann" }) catch |err| {
        std.log.err("Unable to execute workflow: {t}", .{err});
        std.process.exit(1);
    };
    defer run.deinit();
    std.log.info("Started workflow WorkflowID={s} RunID={s}", .{ run.id, run.run_id });

    var update_handle = client.updateWorkflow(event_groups.Approve, run.id, run.run_id, .{"Sam"}, .{
        .update_id = "approve-order-42",
        .wait_for_stage = .completed,
    }) catch |err| {
        std.log.err("Unable to update workflow: {t}", .{err});
        std.process.exit(1);
    };
    defer update_handle.deinit();
    const approval = update_handle.get(arena) catch |err| {
        std.log.err("Unable to get update result: {t}", .{err});
        std.process.exit(1);
    };
    std.log.info("Update result: {s}", .{approval});

    client.signalWorkflow(event_groups.AddNote, run.id, run.run_id, .{"rush"}) catch |err| {
        std.log.err("Unable to signal workflow: {t}", .{err});
        std.process.exit(1);
    };

    const result = run.get(arena) catch |err| {
        std.log.err("Unable to get workflow result: {t}", .{err});
        std.process.exit(1);
    };
    std.log.info("Workflow result: {s}", .{result});

    const history = client.fetchHistory(arena, run.id, run.run_id) catch |err| {
        std.log.err("Unable to fetch workflow history: {t}", .{err});
        std.process.exit(1);
    };
    for (history.events.items) |ev| {
        if (ev.event_type != .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) continue;
        const attrs = ev.attributes.?.activity_task_scheduled_event_attributes;
        const step = try temporal.converter.fromPayload([]const u8, arena, attrs.input.?.payloads.items[0]);
        const markers = try formatMarkers(arena, ev.event_group_markers.items);
        std.log.info("Activity {s} markers: {s}", .{ step, markers });
    }
}
