//! Tests for the session failure sample. The activities are test doubles: on the
//! environment's worker for the happy path, and on separate session hosts for the recovery,
//! where the first host stops while the long activity runs on it. In the cancel test the long
//! activity is a heartbeating double on the environment's worker.

const std = @import("std");
const temporal = @import("temporal");
const sample = @import("workflow.zig");
const activities = @import("activities.zig");

const testing = std.testing;
const activity = temporal.activity;
const workflow = temporal.workflow;

/// Test-only global state: the activities run on the workers' threads.
const Doubles = struct {
    var prepare_calls: std.atomic.Value(u32) = .init(0);
    var long_calls: std.atomic.Value(u32) = .init(0);
    /// Set when the long activity started on the first host.
    var holding: std.Io.Event = .unset;
    /// Set once `longHeartbeat` has returned; `seen_reason` is written before.
    var stopped: std.Io.Event = .unset;
    var seen_reason: ?activity.CancelReason = null;

    fn reset() void {
        prepare_calls.store(0, .release);
        long_calls.store(0, .release);
        holding = .unset;
        stopped = .unset;
        seen_reason = null;
    }

    fn prepare(ctx: *activity.Context) !void {
        try testing.expect(ctx.info().session_id.len > 0);
        _ = prepare_calls.fetchAdd(1, .acq_rel);
    }

    fn longQuick(ctx: *activity.Context) !void {
        try testing.expect(ctx.info().session_id.len > 0);
        _ = long_calls.fetchAdd(1, .acq_rel);
    }

    /// Runs until it is canceled, as the long activity does on a host that stops.
    fn longHold(ctx: *activity.Context) !void {
        _ = long_calls.fetchAdd(1, .acq_rel);
        holding.set(ctx.io());
        try ctx.io().sleep(.fromSeconds(600), .awake);
    }

    /// Heartbeats until it is canceled, so it learns of a cancel request from the server.
    fn longHeartbeat(ctx: *activity.Context) !void {
        _ = long_calls.fetchAdd(1, .acq_rel);
        holding.set(ctx.io());
        defer stopped.set(ctx.io());
        defer seen_reason = ctx.cancelReason();
        while (true) {
            ctx.heartbeat({});
            try ctx.io().sleep(.fromMilliseconds(20), .awake);
        }
    }

    /// Waits until `longHeartbeat` has stopped, for at most 10 seconds. It never fails, so a
    /// cancel that never arrives shows in the test's assertions rather than as a hang.
    fn awaitStopped(ctx: *activity.Context) !void {
        stopped.waitTimeout(ctx.io(), .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } }) catch {
            // timeout falls through to the test's assertions
        };
    }

    const AwaitStopped = activity.Def("AwaitLongActivityStopped", awaitStopped);
    const Prepare = activity.Def(activities.PrepareWorkerActivity.activity_name, prepare);
    const LongQuick = activity.Def(activities.LongRunningActivity.activity_name, longQuick);
    const LongHold = activity.Def(activities.LongRunningActivity.activity_name, longHold);
};

test "the workflow completes when both activities succeed in a session" {
    Doubles.reset();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    // Important for the worker to take part in sessions; set before the first workflow starts.
    env.worker.options.sessions = .{};
    try env.registerWorkflow(sample.SampleSessionFailureRecoveryWorkflow);
    try env.registerActivityAs(activities.PrepareWorkerActivity, Doubles.prepare);
    try env.registerActivityAs(activities.LongRunningActivity, Doubles.longQuick);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try env.executeWorkflow(sample.SampleSessionFailureRecoveryWorkflow, .{}, arena.allocator(), null);
    try testing.expectEqual(1, Doubles.prepare_calls.load(.acquire));
    try testing.expectEqual(1, Doubles.long_calls.load(.acquire));
}

/// The sample's workflow, waiting one second rather than five minutes between sessions.
fn quickRecovery(ctx: *workflow.Context) !void {
    return sample.recoverFromSessionFailures(ctx, .fromSeconds(1));
}
const QuickRecovery = workflow.Def(sample.SampleSessionFailureRecoveryWorkflow.workflow_name, quickRecovery);

fn runWorker(w: *temporal.worker.Worker) temporal.worker.Worker.RunError!void {
    return w.run();
}

test "the workflow recovers in a new session when its host stops" {
    Doubles.reset();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    // The environment's worker runs the workflow only; the two hosts take the sessions.
    try env.registerWorkflow(QuickRecovery);

    var first = try temporal.worker.Worker.init(testing.allocator, testing.io, &env.client, env.task_queue, .{ .sessions = .{} });
    defer first.deinit();
    try first.registerActivity(Doubles.Prepare);
    try first.registerActivity(Doubles.LongHold);
    var first_running = try testing.io.concurrent(runWorker, .{&first});
    defer {
        first.stop();
        first_running.await(testing.io) catch {};
    }

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try env.startWorkflow(QuickRecovery, .{ .task_queue = "" }, .{});
    defer run.deinit();
    try Doubles.holding.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } });

    // A second host is a second process with its own client. One client cannot hold two
    // workers that poll the same kinds of tasks on one task queue: sdk-core refuses the second
    // ("Registration of multiple workers with overlapping worker task types").
    var second_client = try temporal.client.Client.connect(testing.allocator, testing.io, env.server.dev.clientOptions());
    defer second_client.close();
    var second = try temporal.worker.Worker.init(testing.allocator, testing.io, &second_client, env.task_queue, .{ .sessions = .{} });
    defer second.deinit();
    try second.registerActivity(Doubles.Prepare);
    try second.registerActivity(Doubles.LongQuick);
    var second_running = try testing.io.concurrent(runWorker, .{&second});
    defer {
        second.stop();
        second_running.await(testing.io) catch {};
    }
    try second.waitUntilRunning();

    // The first host goes away while the long activity runs on it: its session fails.
    first.stop();
    try env.getResult(QuickRecovery, &run, arena.allocator(), null);
    try testing.expectEqual(2, Doubles.prepare_calls.load(.acquire));
    try testing.expectEqual(2, Doubles.long_calls.load(.acquire));
}

/// The sample's workflow, held open after it is canceled until the long activity has stopped,
/// so the activity's heartbeats see the cancel request rather than a closed workflow.
fn heldOpenAfterCancel(ctx: *workflow.Context) !void {
    sample.recoverFromSessionFailures(ctx, .fromSeconds(1)) catch |err| {
        if (err == error.Canceled) {
            ctx.executeActivity(Doubles.AwaitStopped, .{ .start_to_close_timeout = .fromSeconds(30) }, .{}).get() catch {
                // best-effort wait; original cancellation error is returned below
            };
        }
        return err;
    };
}
const HeldOpenAfterCancel = workflow.Def(sample.SampleSessionFailureRecoveryWorkflow.workflow_name, heldOpenAfterCancel);

test "canceling the workflow during the session wait cancels the running activity" {
    Doubles.reset();
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    env.worker.options.sessions = .{};
    // Heartbeats reach the server, and its cancel request the activity, within 20 ms.
    env.worker.options.default_heartbeat_throttle_interval = .fromMilliseconds(20);
    env.worker.options.max_heartbeat_throttle_interval = .fromMilliseconds(20);
    try env.registerWorkflow(HeldOpenAfterCancel);
    try env.registerActivityAs(activities.PrepareWorkerActivity, Doubles.prepare);
    try env.registerActivityAs(activities.LongRunningActivity, Doubles.longHeartbeat);
    try env.registerActivity(Doubles.AwaitStopped);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try env.startWorkflow(HeldOpenAfterCancel, .{ .task_queue = "" }, .{});
    defer run.deinit();
    try Doubles.holding.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } });

    try env.client.cancelWorkflow(run.id, run.run_id, "test");
    try testing.expectError(error.WorkflowCanceled, env.getResult(HeldOpenAfterCancel, &run, arena.allocator(), null));
    try testing.expect(Doubles.stopped.isSet());
    try testing.expectEqual(activity.CancelReason.canceled, Doubles.seen_reason.?);
    // Canceled is returned at once: no new session and no retry of either activity.
    try testing.expectEqual(1, Doubles.prepare_calls.load(.acquire));
    try testing.expectEqual(1, Doubles.long_calls.load(.acquire));
}

test "the long-running activity works for its work time, then returns" {
    var acts: activities.Activities = .{ .work_time = .fromMilliseconds(50), .heartbeat_interval = .fromMilliseconds(10) };
    var env: temporal.testing.ActivityEnvironment = .init(testing.io);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const started = std.Io.Timestamp.now(testing.io, .awake);
    try env.executeActivityWith(activities.LongRunningActivity, &acts, .{}, arena.allocator());
    try testing.expect(started.untilNow(testing.io, .awake).nanoseconds >= acts.work_time.nanoseconds);
    try env.executeActivityWith(activities.PrepareWorkerActivity, &acts, .{}, arena.allocator());
}
