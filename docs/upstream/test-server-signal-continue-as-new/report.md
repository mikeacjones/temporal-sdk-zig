# Test server: a signal from a workflow by workflow ID is refused as "not found" while its target continues as new

This project's record of a defect in the time-skipping test server (temporalio/sdk-java) and
its reproduction, kept as evidence; nobody posts it. The reproduction is the test `time-skipping server: a signal by workflow ID is refused as not
found while its target continues as new (upstream defect; reproduction)` in
[src/testing.zig](../../../src/testing.zig), which runs only when
`TEMPORAL_ZIG_REPRO_SIGNAL_RACE` is set.

---

**Test server version:** temporal-test-server v1.41.1 (the version this SDK pins in
`build.zig`, `verified_test_server_version`), aarch64-macos. The code quoted below is at tag
v1.41.1 of sdk-java, `temporal-test-server/src/main/java/io/temporal/internal/testservice/`.

## Summary

A workflow sends a `SignalExternalWorkflowExecution` command naming the target by workflow ID
only (empty run ID). The target has an open run the whole time, but continues as new at about
the moment the signal is processed. The test server fails the command with
`SignalExternalWorkflowExecutionFailed`, cause
`SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND`, so
the sender's SDK reports the target as not found. Temporal Server delivers such a signal to the
target's new run. A sender that takes "not found" to mean the target is gone stops signaling,
and a target that waits for that signal then waits forever.

## Code path

`TestWorkflowService.signalExternalWorkflowExecution` (TestWorkflowService.java, line 1684)
resolves the target and signals it as two separate steps:

```java
mutableState = getMutableState(executionId);
mutableState.signalFromWorkflow(commandAttributes);
```

`getMutableState(ExecutionId)` (line 167), for an empty run ID, takes the run from
`executionsByWorkflowId` under the service lock and releases the lock. Nothing holds the run
current until `signalFromWorkflow` takes the run's own lock in `update()`.

Between the two, the target's worker can complete a workflow task that continues as new:
`TestWorkflowMutableStateImpl.completeWorkflowTask` (line 449) runs
`processContinueAsNewWorkflowExecution` (line 1750), whose
`workflow.action(Action.CONTINUE_AS_NEW, ...)` puts the old run in a terminal state, and whose
`service.continueAsNew(...)` (TestWorkflowService.java, line 1719) starts the next run and
replaces the `executionsByWorkflowId` entry (`startWorkflowExecutionNoRunningCheckLocked`,
`executionsByWorkflowId.put(workflowId, mutableState)`, line 542).

`signalFromWorkflow` then calls `update()` on the old run (TestWorkflowMutableStateImpl.java,
line 326), which throws:

```java
if (isTerminalState()) {
  throw Status.NOT_FOUND.withDescription("Completed workflow").asRuntimeException();
}
```

`signalExternalWorkflowExecution` catches every `NOT_FOUND` and turns it into
`failSignalExternalWorkflowExecution(..., EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)`, although the
workflow ID has a running run at that moment.

## Expected versus actual

Expected: a signal by workflow ID alone goes to whichever run of that ID is current when it is
delivered, as Temporal Server does. If the run it looked up has closed by continuing as new,
the lookup is repeated (or lookup and delivery happen under one lock).

Actual: the command fails with `EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND`.

## Reproduction

The test starts one target workflow and 8 sender workflows. Each sender sends 50 signals to the
target by workflow ID, one after another, and counts the ones refused as not found (and sends
those again). The target counts signals and continues as new after every batch it receives. No
timer is involved and the test never sleeps or skips time, so the defect does not depend on time
skipping. The same function runs against a dev server (Temporal CLI 1.10.1, Server 1.32.2) in an
always-on test, which expects no refusal.

```sh
TEMPORAL_ZIG_REPRO_SIGNAL_RACE=1 zig build test -Dtest-filter="time-skipping server: a signal by workflow ID is refused"
```

`zig build` caches a passing test run and does not see the environment variable change, so to
run it again, or in a loop, run the test binary that `zig build test --verbose` names, with the
variable set.

Measured on a 16-core aarch64 macOS machine, Debug build, with other tests and CPU burners
loading the machine:

- Time-skipping server: 7 of 160 runs of the test failed (1 of 40 with 8 runs at a time;
  6 of 120 with 8 at a time beside 40 other test processes and 16 CPU burners). Each failing run
  had 1 or 2 of its 400 signals refused, for example:

  ```text
  time-skipping server: a signal by workflow ID is refused as not found while its target continues as new (upstream defect; reproduction)...expected 0, found 1
  ```

- Dev server, the same function in the same runs: 160 of 160 passed, with no signal refused.

On an idle machine the race is rarer; a single run usually passes.

## How it showed up

We found it through a test of a batch sample that keeps a sliding window of child workflows.
Each child, when done, signals its parent by workflow ID (from its `parent` info, without the
run ID, because the parent continues as new while children run). The parent removes the child's
record from its window on that signal, and waits for an empty window before it completes.

On this test server the test hung in CI once, and on our machine 4 times in 2000 runs under CPU
load. In each hung run, inspected with `temporal workflow describe` and `temporal workflow show`
while it hung:

- the parent's run that continued as new never received the child's report; its last event
  was `WORKFLOW_EXECUTION_CONTINUED_AS_NEW`, at the same server time as the child's signal;
- the child's history ended with `SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED`,
  `SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED` (cause
  `SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND`) and
  `WORKFLOW_EXECUTION_FAILED`;
- the parent's new run was `RUNNING`, its input's window still holding that child's record
  (`"current_records":[3,4]`, while the other child's signal had reached it), waiting for a
  signal that would never come.

The same 2000 runs had 2 more hangs in another test of the sample with the same pattern of
signals, and 5 failures of a test whose client sends `SignalWorkflowExecution` by workflow ID
while the workflow continues as new: the server answered `NOT_FOUND`.
`TestWorkflowService.signalWorkflowExecution` (line 1308) has the same two-step shape,
`getMutableState(executionId)` then `mutableState.signal(signalRequest)`, so a client's signal
by workflow ID is refused in the same window.

## Also seen while reading (not reproduced)

`TestWorkflowMutableStateImpl.processCompleteWorkflowExecution` (line 1644), and its siblings
`processFailWorkflowExecution` (line 1597), `processCancelWorkflowExecution` (line 1721) and
`timeoutWorkflow` (line 2649), take a time-skipping lock for a child that has a parent:

```java
ctx.lockTimer("processCompleteWorkflowExecution notify parent"); // unlocked by the parent
```

Only the parent's `childWorkflowCompleted` (and its siblings) release it, inside the parent's
`update()`. When the parent run has already closed (for example it continued as new, or
completed, while an abandoned child ran on), that `update()` throws `NOT_FOUND` before the
release, and the report task swallows it (`// Parent might already close`). The lock is never
released, so time stops skipping for the rest of the server's life and later timers pass at
wall-clock speed. We have not reproduced this one.
