//! Tests for the sleep-for-days workflow, on the time-skipping server so its 30-day timers
//! take no real time.

const std = @import("std");
const temporal = @import("temporal");
const sleep_for_days = @import("workflow.zig");

const testing = std.testing;

/// Counts the emails sent. Activities run on the worker's threads.
const Emails = struct {
    var count: std.atomic.Value(u32) = .init(0);

    fn send(ctx: *temporal.activity.Context, msg: []const u8) !void {
        _ = ctx;
        _ = msg;
        _ = count.fetchAdd(1, .monotonic);
    }
};

/// Runs SleepForDaysWorkflow on a time-skipping environment of its own and checks one email
/// per 30-day period and none after the complete signal. `late` is how much server time has
/// already passed when the first wait is requested; .zero requests it at once.
fn expectAnEmailPerPeriod(late: std.Io.Duration) !void {
    Emails.count.store(0, .monotonic);
    const env = try temporal.testing.WorkflowEnvironment.startTimeSkipping(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(sleep_for_days.SleepForDaysWorkflow);
    try env.registerActivityAs(sleep_for_days.SendEmailActivity, Emails.send);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    const start = try env.now();
    var run = try env.startWorkflow(sleep_for_days.SleepForDaysWorkflow, .{ .task_queue = "" }, .{});
    defer run.deinit();
    if (late.nanoseconds > 0) try env.sleep(late);

    // Emails go out on days 0, 30 and 60; the count is read on days 15, 45 and 75. `env.sleep`
    // counts from when its request reaches the server, while each of the workflow's periods
    // counts from its previous email, so a wait to an exact multiple of 30 days ends at the
    // same instant as a timer and either may come first.
    const interval = sleep_for_days.email_interval;
    for (1..4) |period| {
        try env.sleep(if (period == 1) .fromNanoseconds(@divExact(interval.nanoseconds, 2)) else interval);
        try testing.expectEqual(period, Emails.count.load(.monotonic));
    }
    const elapsed = start.durationTo(try env.now());
    try testing.expect(elapsed.nanoseconds >= 75 * std.time.ns_per_day);

    // The signal ends the workflow without another email.
    try env.signalWorkflow(sleep_for_days.Complete, run.id, .{});
    try testing.expectEqualStrings("done", try env.getResult(sleep_for_days.SleepForDaysWorkflow, &run, arena.allocator(), null));
    try testing.expectEqual(3, Emails.count.load(.monotonic));
}

test "sends an email every 30 days until completed" {
    try expectAnEmailPerPeriod(.zero);
}

test "sends the same emails when the test starts waiting late" {
    try expectAnEmailPerPeriod(.fromSeconds(std.time.s_per_hour));
}
