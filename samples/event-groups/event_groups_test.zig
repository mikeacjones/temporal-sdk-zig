//! Tests for the event-groups sample: verifies scoped labels, child coroutine inheritance,
//! and implicit signal and update handler markers recorded in workflow history.

const std = @import("std");
const temporal = @import("temporal");
const event_groups = @import("event_groups.zig");

const testing = std.testing;

test "order workflow records scoped labels and implicit handler markers in history" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(event_groups.OrderWorkflow);
    try env.registerActivity(event_groups.RecordStep);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var run = try env.startWorkflow(event_groups.OrderWorkflow, .{}, .{ "order-42", "Ann" });
    defer run.deinit();

    var update_handle = try env.client.updateWorkflow(event_groups.Approve, run.id, run.run_id, .{"Sam"}, .{
        .update_id = "approve-order-42",
        .wait_for_stage = .completed,
    });
    defer update_handle.deinit();
    try testing.expectEqualStrings("completed:approve:Sam", try update_handle.get(a));

    try env.client.signalWorkflow(event_groups.AddNote, run.id, run.run_id, .{"rush"});

    const result = try env.getResult(event_groups.OrderWorkflow, &run, a, null);
    try testing.expectEqualStrings("completed:notify:Ann | completed:approve:Sam | completed:note:rush", result);

    const history = try env.client.fetchHistory(a, run.id, run.run_id);
    var signal_event_id: i64 = 0;
    for (history.events.items) |ev| {
        if (ev.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) {
            signal_event_id = ev.event_id;
        }
    }
    try testing.expect(signal_event_id > 0);

    var saw_notify = false;
    var saw_approve = false;
    var saw_note = false;
    for (history.events.items) |ev| {
        if (ev.event_type != .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) continue;
        const attrs = ev.attributes.?.activity_task_scheduled_event_attributes;
        const step = try temporal.converter.fromPayload([]const u8, a, attrs.input.?.payloads.items[0]);
        const markers = ev.event_group_markers.items;

        if (std.mem.eql(u8, step, "notify:Ann")) {
            saw_notify = true;
            try testing.expectEqual(@as(usize, 3), markers.len);

            const m0 = markers[0].variant.?.label;
            try testing.expectEqualStrings("order-42", m0.id);
            try testing.expectEqualStrings("Order fulfillment", try temporal.converter.fromPayload([]const u8, a, m0.label.?));

            const m1 = markers[1].variant.?.label;
            try testing.expectEqualStrings("notify", m1.id);
            try testing.expectEqualStrings("Customer notification", try temporal.converter.fromPayload([]const u8, a, m1.label.?));

            const m2 = markers[2].variant.?.label;
            try testing.expectEqualStrings("vip", m2.id);
            try testing.expect(m2.label == null);
        } else if (std.mem.eql(u8, step, "approve:Sam")) {
            saw_approve = true;
            try testing.expectEqual(@as(usize, 1), markers.len);
            try testing.expectEqualStrings("approve-order-42", markers[0].variant.?.inbound_update.inbound_update_id);
        } else if (std.mem.eql(u8, step, "note:rush")) {
            saw_note = true;
            try testing.expectEqual(@as(usize, 1), markers.len);
            try testing.expectEqual(signal_event_id, markers[0].variant.?.inbound_event.inbound_event_id);
        } else {
            return error.TestUnexpectedResult;
        }
    }
    try testing.expect(saw_notify and saw_approve and saw_note);
}

test "RecordStep activity formats the completed step" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var env: temporal.testing.ActivityEnvironment = .init(testing.io);
    const result = try env.executeActivity(event_groups.RecordStep, .{"notify:Ann"}, arena.allocator());
    try testing.expectEqualStrings("completed:notify:Ann", result);
}
