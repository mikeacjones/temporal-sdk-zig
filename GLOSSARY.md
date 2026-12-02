# Temporal SDK for Zig

The words this SDK uses for Temporal's concepts where its code or documents had more than one. Terms Temporal itself defines and the SDK uses unchanged (workflow, activity, task queue, payload, history) are not repeated here.

## Language

**Activity attempt**:
One try at an activity by one worker, from the task that starts it to the result the worker reports for it. A retry is a new attempt.
_Avoid_: Activity run, running activity (a run is a workflow's)
