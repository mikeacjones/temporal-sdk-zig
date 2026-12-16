//! An unversioned worker on a task queue that has since got versions still gets the tasks
//! of a workflow that started unversioned. The feature's unversioned worker runs the
//! workflow's first task, and the workflow waits for a signal; the queue then gets {1.0} and
//! {2.0, 2.1}; the signal's task must still reach the unversioned worker, which completes
//! the workflow.
const temporal = @import("temporal");
const harness = @import("harness");
const workflow = temporal.workflow;

const Workflow = workflow.Def("Workflow", runWorkflow);
const Unblocker = workflow.SignalDef("unblocker", fn () void);

pub const feature = harness.define(.{
    .workflows = .{Workflow},
    .dev_server_args = &harness.build_ids.dev_server_args,
    .execute = execute,
});

const State = struct {
    unblocked: bool = false,

    fn unblock(state: *State) void {
        state.unblocked = true;
    }

    fn isUnblocked(state: *State) bool {
        return state.unblocked;
    }
};

fn runWorkflow(ctx: *workflow.Context) !void {
    const state = try ctx.allocator().create(State);
    state.* = .{};
    try ctx.setSignalHandler(Unblocker, state, State.unblock);
    try ctx.await(state, State.isUnblocked);
}

fn execute(ctx: *harness.Context) !void {
    var run = try ctx.client.executeWorkflow(Workflow, ctx.startOptions(), .{});
    defer run.deinit();
    // Ends the run on a failed check before the workflow does; harmless after it completed.
    defer ctx.client.terminateWorkflow(run.id, run.run_id, "feature cleanup") catch {
        // best-effort cleanup; run may already be closed
    };
    // The run is unversioned only once an unversioned worker has completed its first task:
    // a first task still queued when the versions arrive goes to the default set, 2.1.
    try ctx.waitForEvent(run.id, run.run_id, .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, .fromSeconds(10));
    try harness.build_ids.addSomeVersions(ctx);
    // The signal's task must reach the unversioned worker through the queue's routing, not
    // through the sticky queue of the worker that ran the first task.
    try harness.build_ids.resetStickyQueue(ctx, run.id, run.run_id);
    try ctx.client.signalWorkflow(Unblocker, run.id, run.run_id, .{});
    run.get(ctx.arena) catch |err| {
        const message = if (run.failure()) |failure| failure.message else "no failure details";
        return ctx.fail("workflow returned error.{t}: {s}", .{ err, message });
    };
    try harness.build_ids.expectAllCompletedBy(ctx, run.id, run.run_id, "");
}
