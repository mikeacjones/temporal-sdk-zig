# Concepts

This guide explains three ideas that run through the whole SDK: the deterministic `std.Io` that workflow code runs on, how Zig errors relate to Temporal failures, and who owns the memory the SDK hands out. [README.md](../README.md) documents the API area by area; this guide is the background it assumes. If you already know another Temporal SDK, [README.md's comparison table](../README.md#coming-from-another-temporal-sdk) maps its concepts to this SDK's.

The API reference is published at <https://mikeacjones.github.io/temporal-sdk-zig/>, and the links to declarations below point into it. To read it for your own checkout, run `zig build docs` and open `zig-out/docs/index.html` through a local web server (for example `python3 -m http.server -d zig-out/docs`): the reference loads its sources with `fetch`, which browsers refuse for `file://` pages.

Every Zig block in this guide is compiled and run by `zig build test`, from `examples/readme/concepts.zig`.

## The deterministic workflow Io

Temporal records what a workflow does as a history of events. When a worker restarts, when a cached run is evicted, or when another worker picks up the run, the SDK rebuilds the run's state by running the workflow code again from the start against that history: a replay. Replay works only if the code makes the same calls in the same order every time. Code that asked the operating system for the time, a random number, or a file's contents would get a different answer on replay and take a different path.

So workflow code gets its own `std.Io`, from [`workflow.Context.io`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.Context.io), in which every operation is deterministic:

- `io.async`, `io.concurrent`, `std.Io.Group` and `std.Io.Select` start coroutines on the run's own fiber scheduler. Coroutines run one at a time, in FIFO order, never on another thread. `std.Io.Mutex`, `Condition`, `Event`, `Semaphore` and `Queue` work unchanged on top of them ([Concurrency](../README.md#concurrency)).
- `io.sleep` becomes a durable timer recorded in history ([Timers and conditions](../README.md#timers-and-conditions)).
- Every clock's `now` returns workflow time: the time of the current workflow task, the same on every replay.
- `io.random` draws from a generator seeded from the run, so a replay draws the same values. [`workflow.Context.randomUuid`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.Context.randomUuid) builds on it.
- File, network, process and secure-random calls fail, with the errors of `std.Io.failing`: opening a file returns `error.FileNotFound` whether the file exists or not, and connecting returns `error.NetworkDown`.

<!-- example: concepts-io-allowed -->
```zig
fn pickWinner(ctx: *workflow.Context, entrants: []const []const u8) ![]const u8 {
    const io = ctx.io();
    // Workflow time: the time of the workflow task, the same on every replay.
    const drawn_at = std.Io.Clock.real.now(io);
    // Seeded from the run, so a replay draws the same number.
    var seed: [8]u8 = undefined;
    io.random(&seed);
    const index = std.mem.readInt(u64, &seed, .little) % entrants.len;
    return std.fmt.allocPrint(ctx.allocator(), "{s} (drawn at {d} s)", .{ entrants[index], drawn_at.toSeconds() });
}
pub const PickWinner = workflow.Def("pick_winner", pickWinner);
```

Work that needs the outside world belongs in an activity, which runs on the worker's own `Io` ([`activity.Context.io`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.activity.Context.io)) and may block, sleep and do I/O. Its result is recorded in history, so a replay reads the recorded result instead of running the activity again. A short computation whose result only needs recording, such as a value read from the environment, can use [`workflow.Context.sideEffect`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.Context.sideEffect) instead.

<!-- example: concepts-io-refused -->
```zig
fn readSettings(ctx: *activity.Context, name: []const u8) ![]const u8 {
    // An activity runs on the worker's Io, which may do I/O.
    return std.Io.Dir.cwd().readFileAlloc(ctx.io(), name, ctx.allocator(), .limited(64 * 1024)) catch |err| switch (err) {
        error.FileNotFound => "defaults",
        else => return err,
    };
}
pub const ReadSettings = activity.Def("read_settings", readSettings);

fn configure(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    // The workflow's Io refuses the file system, so that replay can't depend on the disk:
    // opening any file fails with error.FileNotFound, whether it exists or not.
    const refused = std.Io.Dir.cwd().openFile(ctx.io(), name, .{});
    if (refused) |file| file.close(ctx.io()) else |err| if (err != error.FileNotFound) return err;
    // An activity reads it instead; its result is recorded in history and replayed.
    return ctx.executeActivity(ReadSettings, .{
        .start_to_close_timeout = .fromSeconds(10),
        .retry_policy = .{ .maximum_attempts = 3 },
    }, .{name}).get();
}
pub const Configure = workflow.Def("configure", configure);
```

What workflow code must not do, because the workflow's `Io` cannot catch it:

- Use another `Io`, such as the one `main` got, or a thread. Code that blocks outside the workflow's `Io` holds the run's workflow task; after [`worker.Options`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.worker.Options)' `deadlock_detection_timeout` (2 s by default) the worker fails the task as `WorkflowDeadlockDetected` and the server retries it ([Deadlock detection](../README.md#deadlock-detection)).
- Read global state that can change between runs: a global variable, the environment, the wall clock through a C call.
- Iterate an unordered hash map: its order may differ on replay. Use [`workflow.sortedKeys`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.sortedKeys) or [`workflow.sortedEntries`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.sortedEntries), or an array hash map, which keeps insertion order.

Code that breaks these rules usually runs fine the first time and fails when it is replayed. On replay the SDK compares the commands the code issues (schedule an activity, start a timer, and so on) with the events in the history. When they differ, the run is nondeterministic: by default the worker fails the workflow task, which leaves the run open, logs an error, and the server retries the task until a worker runs code that matches the history. With `nondeterminism_fails_workflow` set on [`worker.Options`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.worker.Options) or on a definition's [`workflow.DefOptions`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.DefOptions), the workflow fails instead ([Failure policy](../README.md#failure-policy)).

Catch this before you deploy: [`testing.WorkflowEnvironment.executeWorkflow`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.testing.WorkflowEnvironment.executeWorkflow) replays each closed run's history against the registered workflows and fails the test with `error.Nondeterminism` when it does not replay, and [`testing.WorkflowReplayer`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.testing.WorkflowReplayer) replays histories recorded by an earlier version of the code against the new one ([Replaying histories](../README.md#replaying-histories)). To change a running workflow's code on purpose, use [`workflow.Context.patched`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.Context.patched) ([Versioning and patching](../README.md#versioning-and-patching)).

## Errors and failures

Zig reports failure with error values: small, typed, and without a payload. Temporal reports it with failures: records with a message, a type name, details, retry information and a cause. The SDK keeps both. A call that can fail returns a Zig error you can `switch` on, and the Temporal failure behind it, a [`Failure`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.Failure), is read afterwards from the future or handle the call came from.

Going out, from code you write:

- An activity or workflow that returns a plain Zig error fails with an application failure whose message and type are the error's name. For an activity attempt that failure is retryable: the activity's retry policy decides whether another attempt runs.
- To describe the failure instead, return what [`activity.Context.fail`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.activity.Context.fail) or [`workflow.Context.fail`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.Context.fail) gives back (`error.ApplicationFailure`). Both take a [`failure.Application`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.failure.Application): `message`, `type`, `details`, `non_retryable`, `category`, `next_retry_delay` and `cause`.
- A few errors mean something to the SDK. In a workflow, `error.Canceled` cancels it and `error.OutOfMemory` fails only the workflow task, which is retried; in an activity, `error.Canceled` after a cancel request reports the activity canceled.

<!-- example: concepts-failure-retryable -->
```zig
fn chargeCard(ctx: *activity.Context, amount: u32) !u32 {
    // A plain Zig error fails this attempt with a retryable failure whose type is the
    // error's name; the retry policy schedules the next attempt.
    if (ctx.info().attempt == 1) return error.GatewayBusy;
    return amount;
}
pub const ChargeCard = activity.Def("charge_card", chargeCard);

fn checkout(ctx: *workflow.Context, amount: u32) !u32 {
    return ctx.executeActivity(ChargeCard, .{
        .start_to_close_timeout = .fromSeconds(10),
        .retry_policy = .{ .initial_interval = .fromMilliseconds(10), .maximum_attempts = 3 },
    }, .{amount}).get();
}
pub const Checkout = workflow.Def("checkout", checkout);
```

Retryable and non-retryable: an activity attempt that fails is retried while its [`workflow.RetryPolicy`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.RetryPolicy) allows (unlimited attempts by default), unless the failure is non-retryable. A failure is non-retryable when it sets `non_retryable = true`, whatever the policy says, or when its `type` is one of the policy's `non_retryable_error_types`. A plain error's type is its name, so `non_retryable_error_types = &.{"GatewayBusy"}` stops the retries of `error.GatewayBusy` too.

<!-- example: concepts-failure-non-retryable -->
```zig
fn validateCard(ctx: *activity.Context, number: []const u8) !void {
    if (number.len != 16) return ctx.fail(.{
        .message = "validate_card: a card number has 16 digits",
        .type = "InvalidCard",
        // No further attempt, whatever the retry policy allows.
        .non_retryable = true,
    });
}
pub const ValidateCard = activity.Def("validate_card", validateCard);

fn register(ctx: *workflow.Context, number: []const u8) ![]const u8 {
    const future = ctx.executeActivity(ValidateCard, .{ .start_to_close_timeout = .fromSeconds(10) }, .{number});
    future.get() catch |err| switch (err) {
        // The Zig error says that the activity failed; the future holds the Temporal failure.
        error.ActivityFailed => {
            const cause = temporal.failure.rootCause(future.failure().?);
            return std.fmt.allocPrint(ctx.allocator(), "rejected: {s}", .{cause.message});
        },
        else => return err,
    };
    return "registered";
}
pub const Register = workflow.Def("register", register);
```

Coming back, to the code that waits:

- A future's `get` returns a narrow error set, such as [`workflow.ActivityError`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.ActivityError): `error.ActivityFailed` when the activity failed (after its last attempt), `error.Canceled` when it was canceled. The future's `failure()` then holds the failure. On the client, `error.WorkflowFailed` from a run's `get` is followed by `run.failure()`.
- A failure wraps the one that caused it. The failure an activity future holds is an activity failure (its type and ID) whose `cause` is the failure the activity raised; [`failure.rootCause`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.failure.rootCause) walks to the innermost one, and [`failure.kind`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.failure.kind) reads one as a tagged union with a case per kind.
- [`failure.chain`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.failure.chain) prints a failure and all its causes, joined by `": "`, for a log line or an error message.
- A workflow that returns the future's error fails with that failure, the cause chain included, so the caller of the workflow sees why the activity failed. To fail with another failure, call [`workflow.Context.failWith`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.Context.failWith) or set `cause` on the `failure.Application` given to `fail`.

<!-- example: concepts-failure-chain -->
```zig
fn registerOrFail(ctx: *workflow.Context, number: []const u8) !void {
    const future = ctx.executeActivity(ValidateCard, .{ .start_to_close_timeout = .fromSeconds(10) }, .{number});
    future.get() catch |err| {
        // The activity failure wraps the failure validate_card raised.
        if (future.failure()) |f| ctx.logger().warn("validation failed", .{
            .chain = try std.fmt.allocPrint(ctx.allocator(), "{f}", .{temporal.failure.chain(f.*)}),
        });
        return err; // fails the workflow with that failure
    };
}
pub const RegisterOrFail = workflow.Def("register_or_fail", registerOrFail);
```

[README.md's Failures section](../README.md#failures-1) has the full rules: which `fail` call applies to which error, update handlers, and kinds.

## Memory ownership

Zig code passes allocators explicitly, and the SDK's API follows suit: memory it hands you comes from an allocator you passed in, or from one it gives you with a stated lifetime. Which one, and so who frees it, follows a few rules.

- Long-lived objects take a general-purpose allocator (`gpa`) and keep it: a [`client.Client`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.client.Client), a [`worker.Worker`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.worker.Worker), a [`testing.WorkflowEnvironment`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.testing.WorkflowEnvironment). Each one, and each handle or iterator that owns memory (a started run's handle, a list iterator), is released by its own `deinit` (a client by `close`), which its doc comment names. Release them in reverse order of creation, usually with `defer` right after creating them.
- Results go into an arena you pass, named `arena` in the signature: a workflow's result from a run's `get` or [`testing.WorkflowEnvironment.executeWorkflow`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.testing.WorkflowEnvironment.executeWorkflow), a fetched history, a failure read after `error.WorkflowFailed`. Nothing in them is freed one by one: free the arena when you are done with all of it. A failure and its cause chain read from a handle borrow that memory, so read it while the memory is live.
- Workflow code allocates from [`workflow.Context.allocator`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.workflow.Context.allocator), the run's memory. It is an arena owned by the run: it lives across activations for as long as the run is cached on the worker, and the worker frees it all at once when the run completes or is evicted. Arguments, activity results and signal payloads decoded for the run live there too. Freeing an allocation lowers what the run is counted as holding, but the memory returns to the worker only when the run is freed. The exception is a query handler: there `allocator()` is the query's own memory, freed as soon as the answer is sent, so answering queries does not grow the run. [`worker.Options`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.worker.Options)' `workflow_memory_limit` caps what a cached run may hold ([Workflow memory limit](../README.md#workflow-memory-limit)).
- Activity code allocates from [`activity.Context.allocator`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.activity.Context.allocator), the attempt's memory: an arena freed once the attempt's result has been reported. Return a result allocated there; it does not need freeing.
- A borrowed view names its owner. A [`failure.Kind`](https://mikeacjones.github.io/temporal-sdk-zig/#temporal.failure.Kind) borrows strings and payloads from its failure, and `failure.chain`'s value holds a shallow copy of the failure, so either is usable while the failure's memory is.
- Memory you pass in stays yours to free. Where the SDK keeps a value past the call, its doc comment says whether it copies it (as `ctx.fail` copies its `failure.Application`) or needs it to stay live (as `workflow.Context.failWith` needs its failure to live as long as the run).

<!-- example: concepts-ownership-arena -->
```zig
fn shout(ctx: *activity.Context, text: []const u8) ![]const u8 {
    // The attempt's memory: freed once its result has been reported.
    return std.ascii.allocUpperString(ctx.allocator(), text);
}
pub const Shout = activity.Def("shout", shout);

fn shoutAll(ctx: *workflow.Context, words: []const []const u8) ![]const []const u8 {
    // The run's memory: kept while the run is cached, freed when it leaves the cache.
    const loud = try ctx.allocator().alloc([]const u8, words.len);
    for (words, loud) |word, *out| {
        // The activity's result is decoded into the run's memory too.
        out.* = try ctx.executeActivity(Shout, .{ .start_to_close_timeout = .fromSeconds(10) }, .{word}).get();
    }
    return loud;
}
pub const ShoutAll = workflow.Def("shout_all", shoutAll);

fn shoutWords(gpa: std.mem.Allocator, io: std.Io) !void {
    // Owned handles: each is released by its own deinit, in reverse order.
    const env = try temporal.testing.WorkflowEnvironment.start(gpa, io);
    defer env.deinit();
    try env.registerWorkflow(ShoutAll);
    try env.registerActivity(Shout);

    // Results are allocated in the arena the caller passes; one deinit frees them all.
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const words: []const []const u8 = &.{ "hello", "world" };
    const loud = try env.executeWorkflow(ShoutAll, .{words}, arena.allocator(), null);
    if (!std.mem.eql(u8, loud[1], "WORLD")) return error.UnexpectedResult;
}
```

Tests catch ownership mistakes: pass `std.testing.allocator` as the `gpa`, and a test that leaks fails.
