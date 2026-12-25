# Temporal Server: resetting a running retry attempt causes task-token heartbeats to fail with NotFound

This project's record of a defect in Temporal Server (`temporalio/temporal`) and its
reproduction, kept as evidence; nobody posts it.

---

**Server version:** Temporal CLI 1.11.0 (Temporal Server 1.33.0), linux/x86_64.

## Summary

When `WorkflowService.ResetActivity` is called while a workflow activity is running on a retry
attempt (`attempt >= 2`, `state == STARTED`), Temporal Server immediately resets the pending
activity's `attempt` counter to `1` while leaving the activity `STARTED`. Because the running
worker's task token encodes the running attempt number (`>= 2`), its next
`RecordActivityTaskHeartbeat` RPC fails with gRPC `NOT_FOUND` instead of returning
`RecordActivityTaskHeartbeatResponse { activity_reset: true }`.

As a result:

1. `sdk-core`'s `ActivityHeartbeatManager` sees `tonic::Code::NotFound` and delivers
   `ActivityTask.Cancel { reason: NOT_FOUND, details: { is_not_found: true } }` to the worker
   instead of `RESET` / `{ is_reset: true }`.
2. `sdk-core` marks `known_not_found = true` on the in-flight activity and discards its
   subsequent `ActivityTaskCompletion`, so the activity stays `STARTED` on the server until
   its heartbeat or start-to-close timeout elapses (at which point the timeout increments the
   attempt counter to 2 instead of running attempt 1 immediately).

By contrast:

- On attempt 1, the task token's attempt (`1`) still equals the post-reset pending attempt
  (`1`), so `RecordActivityTaskHeartbeat` succeeds with `activity_reset = true`.
- `RecordActivityTaskHeartbeatById` (which does not validate the task token's attempt field)
  called immediately after `ResetActivity` on attempt 2 succeeds and returns
  `activity_reset = true`, confirming the reset flag was set on the pending activity and the
  `NOT_FOUND` comes solely from the task-token attempt mismatch.
- `PauseActivity` does not modify `attempt`, so a running activity on any attempt (`1`, `2`,
  `3`, ...) receives `activity_paused = true` as expected.

## Expected versus actual

Expected: calling `ResetActivity` on a running activity at attempt >= 2 delivers
`activity_reset = true` to the running attempt's `RecordActivityTaskHeartbeat` (yielding
`ctx.cancelReason() == .reset` and `ctx.cancellationDetails().?.reset == true`), and lets the
worker report its completion so attempt 1 is dispatched promptly.

Actual: `DescribeWorkflowExecution` immediately after `ResetActivity` shows
`attempt = 1, state = STARTED`; `RecordActivityTaskHeartbeat` for the running attempt's task
token returns `NOT_FOUND`; `ctx.cancelReason()` is `.not_found`; and no retry runs until the
activity's heartbeat or start-to-close timeout expires.

## Reproduction

Start a workflow with a heartbeating activity whose first attempt fails transiently (so
`attempt == 2` is `STARTED` and has recorded a heartbeat), then call
`Client.resetActivity(wf_id, run_id, .{ .id = act_id }, .{})` without pausing first.

Observed on Temporal CLI 1.11.0 (Server 1.33.0):

- `Client.describeWorkflow` immediately shows `pending_activities[0].attempt == 1` while
  `state == .started`.
- The running worker's next task-token `RecordActivityTaskHeartbeat` returns gRPC `NOT_FOUND`,
  so `ctx.cancelReason()` is `.not_found` instead of `.reset`.
- Calling `Client.recordActivityHeartbeatById` immediately after `resetActivity` returns
  `reset == true`, confirming the server set the reset flag while rejecting the in-flight task
  token due to the attempt mismatch.

## Workaround

To reset a running retry attempt cleanly without waiting for a timeout, pause it first with
`Client.pauseActivity` (which delivers `.paused` on any attempt), wait until
`Client.describeWorkflow` reports `state == .paused`, and then call `Client.resetActivity`
(or call `Client.unpauseActivity` with `reset_attempts = true`).
