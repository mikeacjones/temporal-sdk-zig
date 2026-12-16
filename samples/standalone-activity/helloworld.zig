//! A standalone activity: the same greeting as the hello world sample, but the client runs
//! the activity directly instead of a workflow orchestrating it.

const temporal = @import("temporal");
const activity = temporal.activity;

fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
    ctx.logger().info("Activity", .{ .name = name });
    return ctx.allocator().print("Hello {s}!", .{name});
}

pub const Activity = activity.Def("Activity", greet);
