//! Event groups: a workflow that enters nested event-group scopes, spawns a child
//! coroutine that inherits the active scopes, and handles an update and a signal in
//! isolated coroutines carrying automatic inbound markers.

const temporal = @import("temporal");
const workflow = temporal.workflow;
const activity = temporal.activity;

pub const task_queue = "event-groups";

const step_options: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };

/// Records a processing step and returns a short completion string.
pub const RecordStep = activity.Def("RecordStep", recordStep);

fn recordStep(ctx: *activity.Context, step: []const u8) ![]const u8 {
    ctx.logger().info("RecordStep", .{ .step = step });
    return ctx.allocator().print("completed:{s}", .{step});
}

/// Signal handled in an isolated coroutine with an implicit inbound-event marker.
pub const AddNote = workflow.SignalDef("add_note", fn (note: []const u8) void);

/// Update handled in an isolated coroutine with an implicit inbound-update marker.
pub const Approve = workflow.UpdateDef("approve", fn (approver: []const u8) []const u8);

/// Order workflow demonstrating scoped event groups and implicit handler markers.
pub const Order = struct {
    ctx: ?*workflow.Context = null,
    approval: ?[]const u8 = null,
    note: ?[]const u8 = null,

    pub const signals = .{ .addNote = AddNote };
    pub const updates = .{ .approve = Approve };

    pub fn init(o: *Order, ctx: *workflow.Context, _: []const u8, _: []const u8) void {
        o.ctx = ctx;
    }

    pub fn run(o: *Order, ctx: *workflow.Context, order_id: []const u8, customer: []const u8) ![]const u8 {
        var order_group = try ctx.enterEventGroup(.{ .id = order_id, .label = "Order fulfillment" });
        defer order_group.exit();

        // Nested scopes compose; child coroutines inherit the scopes active when they start.
        var notify_group = try ctx.enterEventGroups(&.{
            .{ .id = "notify", .label = "Customer notification" },
        });
        defer notify_group.exit();

        // Conditional scopes can default-initialize an inert EventGroupScope.
        var extra: workflow.EventGroupScope = .{};
        defer extra.exit();
        if (customer.len > 0) extra = try ctx.enterEventGroup(.{ .id = "vip" });

        var notify_task = ctx.io().async(runNotifyStep, .{ ctx, customer });
        const notified = try notify_task.await(ctx.io());

        // Wait while the explicit scopes remain active on the main coroutine; signal and
        // update handlers run in isolated coroutines with implicit inbound markers instead.
        try ctx.await(o, isReady);

        return ctx.allocator().print("{s} | {s} | {s}", .{ notified, o.approval.?, o.note.? });
    }

    pub fn approve(o: *Order, approver: []const u8) ![]const u8 {
        const ctx = o.ctx.?;
        const step = try ctx.allocator().print("approve:{s}", .{approver});
        const result = try ctx.executeActivity(RecordStep, step_options, .{step}).get();
        o.approval = result;
        return result;
    }

    pub fn addNote(o: *Order, note: []const u8) !void {
        const ctx = o.ctx.?;
        const step = try ctx.allocator().print("note:{s}", .{note});
        o.note = try ctx.executeActivity(RecordStep, step_options, .{step}).get();
    }

    fn runNotifyStep(ctx: *workflow.Context, customer: []const u8) ![]const u8 {
        const step = try ctx.allocator().print("notify:{s}", .{customer});
        return ctx.executeActivity(RecordStep, step_options, .{step}).get();
    }

    fn isReady(o: *Order) bool {
        return o.approval != null and o.note != null;
    }
};

/// Runs an order workflow whose activities carry scoped and implicit event-group markers.
pub const OrderWorkflow = workflow.Def("OrderWorkflow", Order);
