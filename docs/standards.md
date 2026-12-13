# Coding standards

Use these examples when reviewing a signature, a memory lifetime, or the
placement of a test. The examples come from the SDK source.

## Ownership

- Pair an owning handle or iterator with `deinit` and name it in the doc
  comment. `WorkflowExecutionIterator` owns its query and page token
  through the client's allocator and tells the caller to call `deinit`.
  [src/client.zig](../src/client.zig)
- Name the release method for what it ends. `deinit` is the default for a new
  owning type: it frees what the value owns (memory, core objects, nested
  handles) and leaves the value undefined. Handles, iterators, histories,
  recorders, `Worker.deinit`, `WorkflowEnvironment.deinit`,
  `WorkflowReplayer.deinit` and the bridge types use it.
  [src/client.zig](../src/client.zig) [src/testing.zig](../src/testing.zig)
- Use `close` instead when the value is a connection or session: `close` ends
  it and frees the value, and no `deinit` follows. `Client.close` drops the
  client's share of its connection and runtime, freeing them with the last
  client that shares them, and frees the client.
  `Client.releaseConnection` is not a release of the client: it ends one
  `acquireConnection` hold, and is named after the call it pairs with.
  [src/client.zig](../src/client.zig)
- Use `stop` when the value runs background work or a managed process: `stop`
  ends that work, and `deinit` follows when the type owns more. `Worker.stop`
  asks `run` to return, and `Worker.deinit` then frees the worker.
  [src/worker.zig](../src/worker.zig)
- `DevServer.stop` and `TestServer.stop` are the exception to `stop` then
  `deinit`: stopping the server's process is all their release does beyond
  freeing the runtime, so `stop` also frees the value and they have no
  `deinit`. The names stay because what the caller ends is a running process,
  which is what `stop` means here, and because renaming a public declaration
  is a breaking change ([releasing.md](releasing.md)) that would buy nothing.
  The bridge's `EphemeralServer.shutdown`, which they call, is internal and
  keeps the name of the core function it wraps,
  `temporal_core_ephemeral_server_shutdown`; its `deinit` frees the server
  without stopping it. [src/testing.zig](../src/testing.zig)
  [src/bridge/EphemeralServer.zig](../src/bridge/EphemeralServer.zig)
- Methods that end something other than the value's ownership keep the verb of
  what they do and are not release methods: the `cancel` methods
  (`ActivityEnvironment.cancel`, `CancelExternalFuture.cancel`,
  `Operation.cancel`) ask for work to be canceled, `ActivityEnvironment.stopWorker`
  fires the worker-stop signal, `WorkflowSpan.end` ends a tracing span,
  `CustomSlotSupplier.VTable.release` returns a slot permit, and
  `metrics.VTable.freeMetric` and `freeAttributes` are callbacks a custom
  metrics handler implements. [src/tracing.zig](../src/tracing.zig)
  [src/worker.zig](../src/worker.zig) [src/metrics.zig](../src/metrics.zig)
- Document a resource's lifecycle method at creation. `Client.connect` tells
  the caller to release the returned client with `close`.
  [src/client.zig](../src/client.zig)
- For data returned in a caller's arena, say so in the doc comment. The caller
  releases the arena when done with the data, as with `Client.fetchHistory`.
  [src/client.zig](../src/client.zig)
- For a borrowed view, name the owner and how long the view is usable. `Kind`
  from the failure module borrows strings and payloads for the life of the
  source failure's memory. [src/failure.zig](../src/failure.zig)
- A result can mix owned and borrowed fields. `payloadWithEncoding` documents
  that the metadata list comes from `arena` and the data and encoding still
  borrow their inputs. [src/converter.zig](../src/converter.zig)
- At the C boundary, keep `TemporalCoreByteArrayRef` inputs alive through the
  core's documented last use, which may be the return from a synchronous call
  or a later callback. `Connection.call` keeps its request and metadata valid
  through the callback, including on cancellation.
  [src/bridge/Connection.zig](../src/bridge/Connection.zig)
- Take ownership of each `TemporalCoreByteArray` returned by the core and free
  it exactly once with `temporal_core_byte_array_free`. `Owned.deinit` pairs
  the buffer with its core deallocator. [src/bridge/bytes.zig](../src/bridge/bytes.zig)
- Treat the core callback as a handoff from another thread and document which
  side can clean up. `Completion.wait` gives the result to the waiter on success
  and leaves cleanup of the cell and result to the callback on abandonment.
  [src/bridge/completion.zig](../src/bridge/completion.zig)
- Callback state accessed concurrently must be thread-safe, as `GrpcOverride`
  documents for its handler and context. [src/bridge/Connection.zig](../src/bridge/Connection.zig)

## Error sets

- Declare a narrow error set on every public function so callers can handle
  the outcomes of the operation. `Client.checkHealth` returns
  `CheckHealthError`. [src/client.zig](../src/client.zig) The public
  functions of src/testing.zig follow the same rule, wrappers included:
  `WorkflowEnvironment.start` returns `WorkflowEnvironment.StartError`, and
  `WorkflowEnvironment.registerActivity` returns the set of the
  `Worker.registerActivity` it forwards to.
  [src/testing.zig](../src/testing.zig)
- Use inferred `!T` only for non-public helpers, whose callers can follow the
  operations inside them, such as `registeredNames`.
  [src/worker.zig](../src/worker.zig)
- Use `anyerror` where a callback adapter must carry arbitrary user errors.
  `Def(...).invoke` forwards errors from the registered activity's code.
  [src/activity.zig](../src/activity.zig)
- Translate core and server errors where the SDK can give them meaning.
  `Client.sendInContext` maps expected gRPC statuses to `NotFound` and
  `AlreadyExists`, other RPC failures to `RpcFailed`, and malformed responses
  to `InvalidResponse` while preserving `OutOfMemory` and `Canceled`.
  [src/client.zig](../src/client.zig)
- Return an error for a failed workflow or activity and expose the full
  Temporal failure through the future or handle. `ActivityFuture` returns
  `ActivityFailed` from `get` and exposes the details through `failure()`.
  [src/workflow.zig](../src/workflow.zig)
- Follow the lifetime of the data behind the accessor. `WorkflowRun.get`
  allocates both result and failure data in the caller's arena, which must
  still be live when reading the failure's fields. [src/client.zig](../src/client.zig)
- The low-level service call exposes the gRPC status as a specific error and
  writes its details to an optional output parameter. See `Client.callService`.
  [src/client.zig](../src/client.zig)
- Return an error for bad runtime input from callers, the server, or the core.
  `fromPayloadWithContext` returns `InvalidPayload` for malformed JSON and
  `UnknownEncoding` for an unrecognized payload encoding.
  [src/converter.zig](../src/converter.zig)

## Allocator passing

- Take an explicit `Allocator` when the caller controls individually released
  memory. `Owned.dupe` takes a `gpa` and gives the caller a copy that can
  outlive the core buffer. [src/bridge/bytes.zig](../src/bridge/bytes.zig)
- Take an `Allocator` named `arena` for results and scratch allocations the
  caller can release together. `copyChain` takes that allocator interface and
  deep-copies a failure's cause chain into it.
  [src/failure/internal.zig](../src/failure/internal.zig)
- In workflow code use `Context.allocator()` for memory that lives while the
  run is cached. Inside a query handler it gives you query memory, released
  after the answer is sent. [src/workflow.zig](../src/workflow.zig)
- In activity code use `Context.allocator()` for memory that lives until the
  attempt's result is reported. [src/activity.zig](../src/activity.zig)
- Keep the allocator on a long-lived object for allocations the object owns.
  `Worker.init` stores its `gpa` for worker state such as registrations and
  the copied task queue. [src/worker.zig](../src/worker.zig)
- Bridge wrappers can take an allocator per call for temporary work and owned
  return data. `Connection.call` builds its request metadata in a scratch arena
  and copies the reply into memory from the supplied `gpa`.
  [src/bridge/Connection.zig](../src/bridge/Connection.zig)

## Test layout

- Put focused tests beside the code, as with `newlineMap`, or put tests that
  exercise an API across modules in a `src/*_test.zig` file.
  [src/bridge/bytes.zig](../src/bridge/bytes.zig)
- Put a standalone suite for one subsystem's internals in that subsystem's
  directory, beside the modules it tests, as `src/<subsystem>/*_test.zig`.
  `src/workflow/stack_trace_test.zig` tests the `__stack_trace` query that
  `Instance` answers, and `src/worker/activity_runner_test.zig` tests the
  activity runner through its declarations alone. A suite that reaches a
  subsystem only through the public API still goes in `src/*_test.zig`.
  [src/workflow/stack_trace_test.zig](../src/workflow/stack_trace_test.zig)
- The root test block uses `refAllDecls` to reach public modules such as
  `activity` and references the private `bridge` module explicitly. Import
  every standalone suite in that block, a subdirectory suite included, as for
  `client_service_test.zig` and `workflow/stack_trace_test.zig`, so
  `zig build test` discovers them.
  [src/temporal.zig](../src/temporal.zig)
- Use `snake_case` for standalone test files. `zig build lint` checks namespace
  filenames, including the file with
  `test "every gRPC status returns its error, and the failure carries the status"`.
  [src/client_service_test.zig](../src/client_service_test.zig)
- Back test allocations and test arenas with `std.testing.allocator` so leaks
  fail the test, as in `test "newline maps join keys and values, and reject newlines in either"`.
  `zig build test-allocators` scans test bodies for other allocator names and
  supports per-test exceptions; `zig build test` runs the same scan.
  [src/bridge/bytes.zig](../src/bridge/bytes.zig)
- Use `WorkflowEnvironment.start` for tests that exercise a dev server's
  service behavior. Use `WorkflowEnvironment.startTimeSkipping` when a test
  needs to advance timers or retry delays quickly. [src/testing.zig](../src/testing.zig)
- For workflow runtime changes, replay a recorded history to verify that the
  commands still match. `WorkflowReplayer.replayHistoryJson` drives the
  continue-as-new replay test, which also checks that an incompatible workflow
  returns `Nondeterminism`. [src/testing.zig](../src/testing.zig), [src/workflow_api_test.zig](../src/workflow_api_test.zig)
- Wait for the condition the test needs and avoid fixed wall-clock sleeps for
  synchronization. `Worker.waitUntilRunning` waits for polling to start or
  reports a failed start.
  [src/worker.zig](../src/worker.zig)
