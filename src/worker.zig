//! Workers: poll a task queue and run the workflows, activities, and Nexus services
//! registered on it.
//!
//!     var w = try temporal.worker.Worker.init(gpa, io, &client, "hello-world", .{});
//!     defer w.deinit();
//!     try w.registerWorkflow(HelloWorld);
//!     try w.registerActivity(Greet);
//!     try w.runUntilSignal(); // stops on SIGINT or SIGTERM
//!
//! To run a worker alongside other work, use `runInBackground`. The run's error, such as
//! `error.PollFailed`, arrives at `await`:
//!
//!     var running = try w.runInBackground();
//!     defer {
//!         w.stop();
//!         running.await(io) catch |err|
//!             std.log.err("worker failed: {t} {s}", .{ err, w.fatalMessage() orelse "" });
//!     }
//!     try w.waitUntilRunning();
//!
//! Workflow activations of different runs are processed in parallel, each on a task of its
//! own and on its run's deterministic Io; `max_concurrent_workflow_task_executions` bounds how
//! many at once. A run is processed by one thread at a time, but may move to another thread
//! between activations. Activities and Nexus requests run concurrently on the worker's Io, each
//! on its own task so a cancel from the core reaches it as `std.Io` cancellation.

const std = @import("std");
const bridge = @import("bridge.zig");
const proto = @import("proto.zig");
const proto_time = @import("proto_time.zig");
const converter = @import("converter.zig");
/// The codec and external storage pass over the worker's messages.
const payload_pass = @import("converter/storage.zig");
const failure_mod = @import("failure.zig");
const debug_info = @import("debug_info.zig");
const log_mod = @import("log.zig");
const workflow = @import("workflow.zig");
const activity = @import("activity.zig");
const nexus = @import("nexus.zig");
const wire = @import("nexus/wire.zig");
const client_mod = @import("client.zig");
const propagation = @import("propagation.zig");
const interceptor = @import("interceptor.zig");
const metrics_mod = @import("metrics.zig");
const Plugin = @import("Plugin.zig");
const Instance = @import("workflow/Instance.zig");
const Scheduler = @import("workflow/Scheduler.zig");
const CancelBlockingAllocator = @import("CancelBlockingAllocator.zig");
const io_tasks = @import("io_tasks.zig");
const ActivityRunner = @import("worker/ActivityRunner.zig");
const common = @import("worker/common.zig");
const runId = common.runId;
const bytesField = common.bytesField;
const varintField = common.varintField;
const registeredNames = common.registeredNames;
const Allocator = std.mem.Allocator;
const Io = std.Io;

const act_pb = proto.coresdk.workflow_activation;
const done_pb = proto.coresdk.workflow_completion;
const task_pb = proto.coresdk.activity_task;
const builtin = @import("builtin");

/// The smallest `Options.workflow_stack_size`: 64 KiB. `Worker.run` returns
/// `error.InvalidOptions` (logged) for less.
pub const min_workflow_stack_size: usize = 64 * 1024;

pub const Options = struct {
    /// How many workflow runs the worker keeps in memory between workflow tasks. Over the
    /// limit, the least recently used run is evicted, and replayed from its history when its
    /// next task arrives. 0 disables the cache: every task replays its run from the start.
    /// The cache belongs to this worker: each `Worker` has its own, and there is no
    /// process-wide size, so code that sets one size for every worker sets this option on each.
    /// `Worker.purgeWorkflowCache` empties the cache of a running worker.
    max_cached_workflows: u32 = 1000,
    /// How many workflow activations the worker processes at once, each on its own thread,
    /// for different runs. Must be positive, and at least 2 while the cache is on
    /// (`max_cached_workflows` above 0): the worker polls its task queue and its sticky queue,
    /// and each open poll holds one of these slots, so with a single slot a task on one queue
    /// waits behind the poll on the other. `run` returns `error.InvalidOptions` otherwise.
    max_concurrent_workflow_task_executions: usize = 100,
    /// How many activities the worker runs at once, each on its own task; must be positive.
    /// `run` returns `error.InvalidOptions` for 0. Each running attempt holds two threads of
    /// the worker's `std.Io`, the activity's and its supervisor's; an attempt refused either
    /// fails with a retryable `NoThreadAvailable` failure.
    max_concurrent_activity_executions: usize = 100,
    /// How many local activities the worker runs at once, each on its own task: a fixed slot
    /// count, separate from `max_concurrent_activity_executions`. A local activity waits for a
    /// free slot up to its `schedule_to_start_timeout`. Must be positive; `run` returns
    /// `error.InvalidOptions` for 0.
    max_concurrent_local_activity_executions: usize = 100,
    /// How many Nexus requests (starts and cancels of operations) the worker handles at
    /// once, each on its own task. Only used with a registered Nexus service, but must be
    /// positive either way; `run` returns `error.InvalidOptions` for 0. Each request handled
    /// holds two threads of the worker's `std.Io`, the handler's and its supervisor's; a
    /// request refused either fails as a retryable `resource_exhausted`.
    max_concurrent_nexus_task_executions: usize = 100,
    /// The slot suppliers that decide how many tasks of each kind run at once (`Tuner`).
    /// Null: fixed suppliers of the four `max_concurrent_*_executions` options, which a tuner
    /// replaces: with a tuner, those four must keep their defaults, or `run` returns
    /// `error.InvalidOptions`, logged.
    tuner: ?Tuner = null,
    /// How many workflow task polls the worker keeps open at once, split between the task
    /// queue and the worker's sticky queue by `nonsticky_to_sticky_poll_ratio`. Must be at
    /// least 2 while the cache is on (`max_cached_workflows` above 0). Ignored when
    /// `workflow_task_poller_behavior` is set.
    max_concurrent_workflow_task_pollers: usize = 2,
    /// How many activity task polls the worker keeps open at once; must be positive. Ignored
    /// when `activity_task_poller_behavior` is set.
    max_concurrent_activity_task_pollers: usize = 2,
    /// How many Nexus task polls the worker keeps open at once. Only used with a registered
    /// Nexus service; must be positive. Ignored when `nexus_task_poller_behavior` is set.
    max_concurrent_nexus_task_pollers: usize = 2,
    /// How the worker polls for workflow tasks: a fixed maximum, or autoscaling
    /// (`PollerBehavior` says what it does and what it needs from the server). Null: a
    /// simple maximum of `max_concurrent_workflow_task_pollers`. With the cache on, a simple
    /// maximum must be at least 2, and an autoscaling behavior applies to the task queue and
    /// to the worker's sticky queue each, so up to twice `maximum` polls can be open.
    workflow_task_poller_behavior: ?PollerBehavior = null,
    /// How the worker polls for activity tasks (`PollerBehavior`). Null: a simple maximum
    /// of `max_concurrent_activity_task_pollers`. Session queues (`sessions`) poll with the
    /// same behavior, so with autoscaling each of them scales on its own between the same
    /// bounds.
    activity_task_poller_behavior: ?PollerBehavior = null,
    /// How the worker polls for Nexus tasks (`PollerBehavior`). Null: a simple maximum of
    /// `max_concurrent_nexus_task_pollers`. Only used with a registered Nexus service.
    nexus_task_poller_behavior: ?PollerBehavior = null,
    /// The share of the workflow task pollers that poll the task queue itself rather than
    /// this worker's sticky queue, which brings the tasks of runs this worker has cached.
    /// Applies only when the workflow pollers are a simple maximum: the task queue gets the
    /// maximum times this ratio, rounded down and at least 1, and with the cache on the
    /// sticky queue gets the rest, at least 1. With the defaults, 2 pollers, that is one
    /// each. The task queue's share is the same with the cache off, when there is no sticky
    /// queue. Must be from 0 to 1; `run` returns `error.InvalidOptions` otherwise.
    nonsticky_to_sticky_poll_ratio: f32 = 0.2,
    /// Empty uses the client's identity.
    identity: []const u8 = "",
    /// How long a workflow task may wait on this worker's sticky queue before the server
    /// times it out and hands it to any worker on the task queue, which replays the run from
    /// its history. Must not be negative; counted in whole milliseconds. Zero, or anything
    /// under 1 ms, is accepted: a sticky task that no sticky poller takes at once then goes
    /// straight to the task queue, at the cost of a `WorkflowTaskTimedOut` event and a
    /// replay on whichever worker takes it. A task a waiting sticky poller takes at once
    /// still runs on this worker.
    sticky_schedule_to_start_timeout: Io.Duration = .fromSeconds(10),
    /// The most activities per second this worker starts from its task queue; it polls no
    /// more while starting another would go over. Null: no limit. Must be positive and finite.
    /// A limit also turns off eager activity execution, whose starts would bypass it. Applies
    /// to the task queue's own activities, not to session activities (`sessions`).
    max_activities_per_second: ?f64 = null,
    /// The most activities per second the server hands out from this task queue, across all
    /// of its workers; set on each activity poll, so workers with different values override
    /// each other. Null: no limit. Must be positive and finite. A limit also turns off eager
    /// activity execution. Applies to the task queue's own activities, not to session
    /// activities (`sessions`).
    max_task_queue_activities_per_second: ?f64 = null,
    /// How often an activity's heartbeats reach the server when the activity has no heartbeat
    /// timeout; with one, they are sent at 80% of it, at most every
    /// `max_heartbeat_throttle_interval`. Heartbeats in between are batched, keeping only the
    /// latest details. Applies to session activities too. Must not be negative or above
    /// `max_heartbeat_throttle_interval`.
    default_heartbeat_throttle_interval: Io.Duration = .fromSeconds(30),
    /// The longest interval between an activity's heartbeats reaching the server. Applies to
    /// session activities too. Must not be negative.
    max_heartbeat_throttle_interval: Io.Duration = .fromSeconds(60),
    /// How many activities a workflow task may ask the server to start on this worker
    /// eagerly, in the answer to the task's completion, instead of through the task queue.
    /// Only activities on the worker's own task queue, and only while activity slots are
    /// free, are asked for. 0 turns eager activity execution off for the worker; so does
    /// either per-second limit.
    max_eager_activity_reservations_per_workflow_task: u32 = 3,
    /// Whether the worker fails a workflow or activity task whose completion carries payloads
    /// larger than the namespace's payload size limit (or a memo larger than its memo limit),
    /// instead of sending a completion the server would reject. sdk-core reads the limits
    /// from the namespace when the worker starts; a server that reports none means no check.
    /// A workflow task fails as a task failure the server retries, so the run stays open; an
    /// activity task fails with a retryable application failure of type `PayloadsTooLarge`.
    /// sdk-core logs the reason at error level through the client's logger
    /// (`client.Options.logger`), unless `client.Options.core_log_level` is null. Set false
    /// when a proxy between the worker and the server changes payload sizes (one that
    /// encrypts, say): the completion is then sent and the server's answer stands. Applies to
    /// session activities too. See README.md's "Payload size limits".
    fail_oversized_payloads: bool = true,
    /// Whether the worker polls its task queue for activity tasks. False runs the
    /// registered activities only as local activities of this worker's workflows
    /// (`workflow.Context.executeLocalActivity`): activities scheduled through the task queue
    /// wait for another worker, or time out. Needs a registered workflow when activities are
    /// registered, and can't be combined with `sessions`; `run` returns
    /// `error.InvalidOptions` otherwise.
    poll_activity_tasks: bool = true,
    /// Stack size for each workflow coroutine. At least `min_workflow_stack_size` (64 KiB),
    /// and small enough to round up to whole pages plus a guard page; `run` returns
    /// `error.InvalidOptions` otherwise.
    workflow_stack_size: usize = 256 * 1024,
    /// The most memory, in bytes, one cached workflow run may hold. Null (the default): no
    /// limit.
    ///
    /// Counted: the live bytes the run allocated from `ctx.allocator()` (and the runtime's
    /// own bookkeeping for the run, which uses the same allocator), plus one
    /// `workflow_stack_size` for each coroutine stack the run holds, running or kept for
    /// reuse. The figure depends on what the workflow did, so a run rebuilt by replay counts
    /// the same as one cached since its start, with one exception: a `ctx.sideEffect` value,
    /// and a `ctx.mutableSideEffect` value that changed, are encoded and recorded only when
    /// they first run, so a cached run counts those encodings and a replayed one doesn't. A
    /// run within that margin of the limit can fail its task on the worker that has it cached
    /// and pass once evicted and replayed.
    ///
    /// Checked once at the end of each activation that runs workflow code, after every
    /// coroutine has blocked. A run over the limit fails that workflow task with an
    /// application failure of type `WorkflowMemoryLimitExceeded` whose message gives the
    /// numbers; the workflow itself does not fail, and the server retries the task, which
    /// replays the history and fails at the same point until the limit is raised or the
    /// workflow keeps less state (for example, continues as new sooner). Allocations are never
    /// refused, so one activation can go over before the check. Activations that only answer
    /// queries, and one that finishes the workflow, are not checked. The workflow logger
    /// also records the failure, except while replaying unless `log_during_replay` is set.
    workflow_memory_limit: ?usize = null,
    /// Deadlock detection: the longest that workflow code may run without returning to the
    /// workflow scheduler, that is, without blocking on the workflow's `std.Io` (a future,
    /// timer, condition, or other wait), yielding, or finishing. 2 seconds by default; null
    /// turns detection off, for example while a debugger may stop workflow code at a
    /// breakpoint. Must be positive.
    ///
    /// A watchdog on the worker's own `Io` and its real clock (`.awake`), never the
    /// workflow's deterministic `std.Io`, times each stretch of an activation's workflow code
    /// between returns to the scheduler. Work outside workflow code, such as payload codecs
    /// decoding the activation and encoding its completion, isn't counted. Nor is the SDK's
    /// reading of debug info for the stack trace query or for a failure's stack trace
    /// (`failure_stack_traces`). Workflow code that runs longer (a loop that never waits, or
    /// a call that blocks outside the workflow's `std.Io`) fails that workflow task with an
    /// application failure of type `deadlock_failure_type`, whose message names the workflow
    /// type and this limit. The watchdog checks every quarter of the limit and fails the task
    /// once consecutive quiet checks (with no return to the scheduler and no SDK work) have
    /// charged a whole limit. On Linux and macOS, each quiet check inspects the workflow
    /// thread's OS scheduling state and cumulative CPU time: while the thread is runnable or
    /// stopped, it charges only the CPU time the thread actually consumed since the previous
    /// check, capped at one quarter of the limit; while the thread is voluntarily blocked in
    /// the kernel (for example on a mutex, futex, socket, or sleep outside the workflow's
    /// `std.Io`), or when OS thread inspection is unavailable, it charges a full quarter of
    /// the limit. On a host that runs the worker's threads on time, detection takes up to
    /// about 1.25 times the limit. A workflow thread starved of CPU or throttled to small
    /// timeslices under heavy load is not abandoned before consuming a full limit of CPU
    /// time, and a host stall that delays the watchdog (a paused virtual machine, a throttled
    /// container, heavy load) counts as at most one quarter of the limit however long it
    /// lasted, so neither kind of stall alone fails a task. The worker
    /// logs one error with the workflow and run IDs,
    /// and the run is evicted, so its next workflow task replays it from history. The
    /// workflow itself does not fail: the server retries the task. Only the first attempt's
    /// failure is reported to the server; code that gets stuck on later attempts sends no
    /// failure, so those attempts end in a workflow task timeout. Detection never adds or
    /// changes a command, so replay is unaffected.
    ///
    /// The SDK cannot stop stuck code. It keeps its thread until it returns; then whatever
    /// it produced (commands, its completion) is discarded, no second completion is sent, and
    /// only then is the run's memory freed. Other runs keep being processed meanwhile, and a
    /// new task of the same run replays on a fresh copy of the run. `stop` doesn't wait for
    /// stuck code, but `run` returns only after every activation has returned, so a worker
    /// whose workflow code never returns never finishes `run`. Each activation's watchdog is
    /// a concurrent task on the worker's `Io`; an activation that can't get one runs
    /// unwatched, with a warning.
    deadlock_detection_timeout: ?Io.Duration = .fromSeconds(2),
    /// Put the error's return trace, as text with source locations, in `Failure.stack_trace`
    /// when the worker builds a failure from an error a workflow function, signal or update
    /// handler, or activity function returned (from the error's name or from `ctx.fail`). Only
    /// builds with error return tracing have a trace (Debug by default; in ReleaseSafe, set
    /// `.error_tracing = true` on the executable's root module and the module with the
    /// workflows and activities), and only one whose debug info the worker can read;
    /// otherwise the stack trace is empty. A failure passed on unchanged (a future's failure,
    /// `ctx.failWith`) keeps its own. The first worker of a process reads the executable's
    /// debug info on a thread beside its poll loops (in a large Debug build, seconds), and
    /// neither `run`, `stop` nor `deinit` waits for it. A failure built from an error a
    /// workflow function, a signal handler or an update handler returned (update rejections
    /// from a validator included), or an activity (local activities included), before any
    /// read of the executable's debug info has ended in the process, is reported at once with
    /// an empty `stack_trace`; for traces from the first failure, call
    /// `failure.addressesText(arena, &.{@returnAddress()})` before running the worker.
    failure_stack_traces: bool = true,
    /// Errors that fail the workflow task instead of the workflow when a workflow function,
    /// signal handler, or update handler returns them, for every workflow of this worker. A
    /// workflow definition adds its own with `workflow.DefOptions.task_failure_errors`; an
    /// error either lists fails the task. Empty (the default) keeps the default policy:
    /// error.OutOfMemory fails the task, error.Canceled cancels the workflow, and every other
    /// error fails the workflow.
    ///
    /// The task failure is an application failure whose type is the error's name and whose
    /// message names the error and what returned it. The workflow stays running: the run is
    /// evicted, the server retries the task, and the retry replays the history, so code that
    /// still returns the error fails again, and a worker whose code no longer does completes
    /// the task. Only a task's first failed attempt is reported to the server; later ones
    /// send nothing and end in a workflow task timeout before the next retry.
    ///
    /// For a listed error, sdk-core logs the warning "Failing workflow task" with the run ID
    /// and the failure through the client's logger when it reports the task's first attempt.
    /// A later attempt gets only a debug line from sdk-core, which the default
    /// `client.Options.core_log_level` (`.warn`) hides, so at the default levels a task that
    /// keeps failing on a listed error shows that one warning. The worker also logs the
    /// eviction that follows each such failed attempt at debug level through `logger`, which
    /// the default `std.log` sink shows in Debug builds. A nondeterministic run, deadlock
    /// detection and `workflow_memory_limit` log at error level on every attempt.
    ///
    /// A listed error from an update handler doesn't reject or fail the update: the retried
    /// task runs the handler again and answers it. An update delivered in the failed task
    /// was never accepted, so the server delivers it again and its validator runs again.
    /// Errors from update validators, and an update handler's unlisted errors
    /// (error.OutOfMemory included), reject the update.
    ///
    /// Listing error.Canceled doesn't stop a cancellation: the workflow function or a signal
    /// handler that returns it cancels the workflow, listed or not. An update handler that
    /// returns a listed error.Canceled fails the task, where unlisted it rejects the update.
    /// Listing error.ContinueAsNew doesn't stop a continue-as-new the workflow function
    /// requested; only its misuse (returned without `ctx.continueAsNew`, or by a signal
    /// handler) then fails the task instead of the workflow.
    workflow_task_failure_errors: []const anyerror = &.{},
    /// Fail the workflow, instead of its workflow task, when a run's code no longer matches
    /// its history (nondeterminism), for every workflow of this worker. A workflow definition
    /// can ask for it alone with `workflow.DefOptions.nondeterminism_fails_workflow`. Off
    /// (the default): the task fails and is retried until the code matches, so a fixed
    /// worker can still finish the run.
    nondeterminism_fails_workflow: bool = false,
    /// How long running activities and Nexus handlers may keep running after `stop` before
    /// they are canceled with reason `worker_shutdown`.
    graceful_shutdown_period: Io.Duration = .zero,
    /// Where workflow and activity loggers and the worker's own lines ("Started Worker",
    /// poll and shutdown failures, ...) write. Null uses the client's
    /// (`client.Options.logger`). Borrowed: it must outlive the worker. Called concurrently
    /// from workflow and activity threads.
    logger: ?log_mod.Sink = null,
    /// Keep workflow loggers on while workflows replay history and while a run is evicted. By
    /// default they are silent during replay, so each message is logged once, and while a
    /// run is evicted, when its code unwinds with `error.Canceled` though nothing failed.
    log_during_replay: bool = false,
    /// Interceptors of this worker's workflows, activities and Nexus requests, after the
    /// client's (`client.Options.worker_interceptors`); the first is the outermost. Borrowed:
    /// they must outlive the worker. Called concurrently from workflow and activity threads
    /// and Nexus handler tasks.
    interceptors: []const interceptor.Worker = &.{},
    /// Plugins (`temporal.Plugin`) of this worker, applied after the client's
    /// (`client.Options.plugins`): `Worker.init` calls each one's `configureWorker` on these
    /// options, and `run` runs inside their `runWorker` hooks. A plugin whose name is already
    /// among the client's or an earlier one here is skipped, with a warning. Borrowed until
    /// `Worker.init` returns, which copies the list, names and versions included; the
    /// Worker's own `options.plugins` is then its whole list (`Worker.plugins`). Each
    /// plugin's `ptr` must outlive the Worker. A name or version that is not valid UTF-8
    /// makes `Worker.init` return `error.InvalidOptions`.
    plugins: []const Plugin = &.{},
    /// Makes this worker a version of a Worker Deployment (see `temporal.deployment`). Null
    /// leaves it unversioned.
    deployment: ?DeploymentOptions = null,
    /// Identifies this build of the worker's code to the server, without a deployment. Must
    /// be empty with `deployment`, which carries its own. For routing by it, see
    /// `use_build_id_versioning`, which also says how to run two builds at once.
    build_id: []const u8 = "",
    /// Legacy build-ID versioning: the server routes tasks by `build_id` with the task
    /// queue's build-ID compatibility or assignment rules, which the server must have
    /// enabled. Superseded by `deployment`; requires `build_id`.
    ///
    /// A legacy build ID is not a Worker Deployment build ID, so two workers with different
    /// `build_id`s for one task queue can't run on one `client.Client`, with or without this
    /// option: the second's `run` returns `error.WorkerInitFailed` (see `Worker.RunError`)
    /// and its `waitUntilRunning` `error.WorkerFailedToStart`. Give each build its own
    /// client.
    use_build_id_versioning: bool = false,
    /// Makes this worker a session host (see `workflow.Session`): it also takes new sessions
    /// from `<task_queue>__temporal_sessions` and runs session activities on a task queue of
    /// its own, `<task_queue>@<host name>@<UUID>`, unique to each `run`. Null takes no
    /// sessions.
    ///
    /// The shared queue is polled without a deployment, so two hosts for one task queue
    /// can't run on one `client.Client`, whatever their `deployment`: the second's `run`
    /// returns `error.WorkerInitFailed` (see `Worker.RunError`) and its `waitUntilRunning`
    /// `error.WorkerFailedToStart`. Give each host its own client.
    sessions: ?SessionWorkerOptions = null,
};

/// The application failure type of a workflow task that deadlock detection failed
/// (`Options.deadlock_detection_timeout`).
pub const deadlock_failure_type = "WorkflowDeadlockDetected";

/// How many polls of one kind (workflow, activity or Nexus tasks) a worker keeps open at
/// once. Written as `.{ .simple_maximum = 4 }` or `.{ .autoscaling = .{} }`. A poll is
/// opened only while a slot for its task is free, whichever the behavior.
pub const PollerBehavior = union(enum) {
    /// Up to this many polls at once; must be positive.
    simple_maximum: usize,
    /// The worker opens and closes polls between `minimum` and `maximum`, starting from
    /// `initial`, following the server's feedback.
    ///
    /// The server's poll responses carry a suggestion to add or remove polls. The worker
    /// always follows a suggestion to remove them, down to `minimum`, and follows one to
    /// add them, up to `maximum`, only while the worker is taking in more tasks than it
    /// did a moment before (more polls would not help a worker that can't keep up). Once
    /// the server has sent a suggestion, or when the namespace reports that it supports
    /// poller autoscaling, an empty poll also removes one poll, and a poll refused for
    /// exhausted resources halves the count. Failed polls are retried with backoff.
    ///
    /// The feedback needs a server that sends it. Against one that sends no suggestions
    /// and doesn't report the capability, the worker keeps `initial` polls open.
    autoscaling: Autoscaling,

    /// Bounds of an autoscaling poller: `minimum` must be positive, `maximum` at least
    /// `minimum`, and `initial` from `minimum` to `maximum`; `run` returns
    /// `error.InvalidOptions` otherwise.
    pub const Autoscaling = struct {
        minimum: usize = 1,
        maximum: usize = 100,
        initial: usize = 5,
    };
};

/// The slot supplier of each kind of task (`Options.tuner`). A poll for a task is opened, and
/// an eager task taken, only once its supplier has granted a slot. Kinds may differ: a
/// tuner that mixes them is a composite tuner.
pub const Tuner = struct {
    /// While `max_cached_workflows` is above 0, a `fixed` count or `resource_based.maximum_slots`
    /// of 1 is refused, as `max_concurrent_workflow_task_executions = 1` is. A `resource_based`
    /// minimum of 0 or 1 is not: sdk-core's resource-based workflow supplier always grants the
    /// first sticky slot and the first non-sticky slot, whatever the usage and the minimum, so
    /// neither queue's poll waits for a slot the other holds. With a maximum of 1 that
    /// guarantee would hand out two slots, above the maximum.
    workflow: SlotSupplier = .{ .fixed = 100 },
    /// Also sizes the slot pool of session activities (`Options.sessions`), which the host
    /// queue runs beside this one: a `fixed` count or a `resource_based.maximum_slots`, plus
    /// `max_concurrent_sessions`, as fixed slots; 100 plus it for a `custom` supplier, which
    /// is not asked for session activities.
    activity: SlotSupplier = .{ .fixed = 100 },
    local_activity: SlotSupplier = .{ .fixed = 100 },
    nexus: SlotSupplier = .{ .fixed = 100 },
    /// The memory and CPU targets every `resource_based` supplier of this tuner shares.
    /// Required when any supplier is `resource_based`; must be null otherwise.
    resource_targets: ?ResourceTargets = null,
};

/// How the slots of one kind of task are handed out.
pub const SlotSupplier = union(enum) {
    /// At most this many tasks at once; must be positive.
    fixed: usize,
    /// Slots follow the host's memory and CPU use (`Tuner.resource_targets`): a new slot is
    /// handed out while both are below their targets.
    resource_based: ResourceBasedSlots,
    /// The SDK asks this supplier for each slot. Borrowed: `ptr` and `vtable` must stay
    /// valid until `Worker.run` returns. Its functions run on sdk-core's threads, or inside
    /// the SDK's calls into sdk-core, concurrently, never as tasks of the worker's `Io`, and
    /// must not block (`CustomSlotSupplier.VTable`
    /// says what they may do). A supplier given for several kinds is called for each, and
    /// tells them apart by `SlotReserveContext.slot_type`.
    custom: CustomSlotSupplier,
};

/// The bounds of a `resource_based` slot supplier.
pub const ResourceBasedSlots = struct {
    /// Slots handed out whatever the usage. Null: 5 for workflow tasks, 1 for activities,
    /// local activities and Nexus tasks. Must not be above `maximum_slots`, and must be at
    /// least 1 for local activities, whose slots a stopping worker waits for. That minimum
    /// keeps the wait finite, not short: once it is in use, the wait can last until a running
    /// local activity frees its slot and then up to `ramp_throttle`. For workflow
    /// tasks sdk-core also grants, whatever the usage and this minimum, one slot to the sticky
    /// queue and one to the normal queue while that queue holds none, so a minimum below 2
    /// does not leave either queue waiting on the other with the workflow cache on.
    minimum_slots: ?usize = null,
    /// Slots never handed out beyond, whatever the usage; must be positive.
    maximum_slots: usize = 500,
    /// The least wait between new slots above the minimum, so the usage a slot's task
    /// causes shows before the next is handed out. Null: zero for workflow tasks, 50 ms for
    /// the others. Must not be negative; counted in whole milliseconds. For local activities
    /// it also delays stop: a stopping worker waits for the slot of every local activity it
    /// has asked for, and once `minimum_slots` are in use, it can wait for a running local
    /// activity to free its slot and then up to `ramp_throttle` before `Worker.run` returns,
    /// so a local-activity `ramp_throttle` of minutes delays that return by up to minutes.
    ramp_throttle: ?Io.Duration = null,
};

/// The host usage `resource_based` slot suppliers aim for.
pub const ResourceTargets = struct {
    /// System memory use to aim for, from 0 to 1.
    target_memory_usage: f64,
    /// System CPU use to aim for, from 0 to 1.
    target_cpu_usage: f64,
};

/// A slot supplier of the program's own: a pointer and a `CustomSlotSupplier.VTable`.
pub const CustomSlotSupplier = bridge.slot_supplier.Supplier;
/// The kind of task a slot is for.
pub const SlotType = bridge.slot_supplier.SlotType;
/// What a reservation is for (`CustomSlotSupplier.VTable.reserve`, `tryReserve`).
pub const SlotReserveContext = bridge.slot_supplier.ReserveContext;
/// What a granted slot runs (`CustomSlotSupplier.VTable.markUsed`, `release`).
pub const SlotInfo = bridge.slot_supplier.SlotInfo;
/// The supplier's ID of a granted slot; never 0.
pub const SlotPermit = bridge.slot_supplier.Permit;
/// A pending reservation, completed with `SlotReservation.complete`.
pub const SlotReservation = bridge.slot_supplier.Reservation;

/// How a worker hosts sessions (`Options.sessions`).
///
/// Session activities run on the host queue with a slot pool of their own,
/// `max_concurrent_activity_executions + max_concurrent_sessions` fixed slots (with a tuner,
/// its activity supplier's count in place of `max_concurrent_activity_executions`; see
/// `Tuner.activity`), separate from the main task queue's activity slots: one host may run
/// both pools' activities at once.
pub const SessionWorkerOptions = struct {
    /// How many sessions this worker holds open at once, recreated ones included; must be
    /// positive. A full worker stops polling the shared queue for new sessions, so another
    /// worker with room takes them, and refuses a session recreated on its own queue with a
    /// non-retryable `SessionWorkerFull` failure.
    ///
    /// The worker takes a slot before it polls. A new session delivered to a poll already
    /// waiting when recreated sessions filled the worker is still refused with
    /// `SessionWorkerFull`; after that refusal the worker polls the shared queue no more until
    /// it has room.
    ///
    /// `std.math.maxInt(usize)` means no limit; the host queue's slot count saturates.
    max_concurrent_sessions: usize = 1000,
};

/// A worker's Worker Deployment Version and how the server uses it.
pub const DeploymentOptions = struct {
    deployment_name: []const u8,
    /// This build of the worker's code; with `deployment_name`, the worker's version.
    build_id: []const u8,
    /// Whether the server routes workflow tasks by version: to the deployment's current or
    /// ramping version, and pinned runs to their own. False only reports the version, and
    /// sends no versioning behaviors.
    use_worker_versioning: bool = true,
    /// The behavior of workflows whose `Def` doesn't declare one (`workflow.DefOptions`).
    /// With `use_worker_versioning` and no default, every registered `Def` must declare
    /// one, or `run` returns `error.InvalidOptions`. Must be `.unspecified` without
    /// `use_worker_versioning`.
    default_versioning_behavior: workflow.VersioningBehavior = .unspecified,
};

/// Polls a Temporal task queue and runs registered workflows, activities, and Nexus services.
/// Create with `init`, register handlers, run with `run` or `runInBackground`, request
/// shutdown with `stop`, and release with `deinit`.
pub const Worker = struct {
    gpa: Allocator,
    io: Io,
    client: *client_mod.Client,
    task_queue: []u8,
    options: Options,
    workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty,
    activities: std.StringHashMapUnmanaged(activity.Registered) = .empty,
    /// Runs workflow types with no entry in `workflows`, if set.
    dynamic_workflow: ?workflow.Registered = null,
    /// Runs activity types with no entry in `activities`, if set.
    dynamic_activity: ?activity.Registered = null,
    /// Nexus services by name; `run` polls Nexus tasks when there is one.
    nexus_services: std.StringHashMapUnmanaged(nexus.Registered) = .empty,
    /// The core workers while `run` is active, for `stop` on other threads: the task queue's,
    /// then with sessions, the session queue's and the host queue's.
    /// Guards `core_ptrs`, `stop_requested`, `fatal`, `fatal_message`, `activity_runner`,
    /// `workflow_cache` and the start outcome (`run_generation`, `started_generation`,
    /// `start_failed`), which `stop` and `purgeWorkflowCache` (any thread), the poll loops,
    /// `waitUntilRunning` and `run` share. Taken before `WorkflowRunner.mutex`, never after.
    stop_mutex: Io.Mutex = .init,
    core_ptrs: [3]?*bridge.c.TemporalCoreWorker = @splat(null),
    /// Set by `stop` only, and never cleared: a Worker the user stopped stays stopped.
    stop_requested: bool = false,
    /// The current run's activity runner, so `stop` can tell its activities the worker is
    /// stopping (`activity.Context.isWorkerStopping`). Guarded by `stop_mutex`.
    activity_runner: ?*ActivityRunner = null,
    /// The current run's workflow runner and its core worker, while the workflow poll loop is
    /// active, for `purgeWorkflowCache`. Guarded by `stop_mutex`.
    workflow_cache: ?WorkflowCache = null,
    /// For the SDK's use: `testing.WorkflowEnvironment` sets it on its time-skipping worker.
    /// Read once when the workflow poll loop starts, so set it before `run` or
    /// `runInBackground`.
    workflow_completion_hook: ?WorkflowCompletionHook = null,
    /// Set before `activity_runner` is told, by `stop`, by a poll failure (`shutDownRun`) and
    /// by a poll loop that couldn't start (`startFailed`); an activity starting later reads it,
    /// and so does `run` while its client makes its first connection. `run` resets it to
    /// `stop_requested` when it starts, so only a user's stop carries over to the next run.
    stopping: std.atomic.Value(bool) = .init(false),
    /// Whether `run` is waiting for its client's first connection, which `stop` then wakes.
    /// Guarded by `stop_mutex`.
    waiting_for_connection: bool = false,
    /// The first poll failure of the current or last run, and its text (owned; null if it
    /// couldn't be allocated). See `fatalMessage`.
    fatal: ?PollError = null,
    fatal_message: ?[]u8 = null,
    /// The current or last run's number. A background run reserves it before scheduling.
    /// Guarded by `stop_mutex`.
    run_generation: u64 = 0,
    /// The last run to report whether it completed startup. Guarded by `stop_mutex`.
    started_generation: u64 = 0,
    /// Whether run `started_generation` failed to start. Guarded by `stop_mutex`.
    start_failed: bool = false,
    /// Broadcast, with `stop_mutex` held, whenever `run_generation` or `started_generation`
    /// changes.
    /// `waitUntilRunning` waits on it and re-checks the generations when woken.
    start_changed: Io.Condition = .init,
    /// The client's worker interceptors, then `options.interceptors`, while `run` is active.
    interceptors: []const interceptor.Worker = &.{},
    /// The sessions this worker holds, while `run` is active with `options.sessions`.
    session_host: ?*SessionHost = null,
    /// The plugins this worker applied: its client's (`client.Client.plugins`), then
    /// `options.plugins`, the first of each name. Owned, in `plugin_arena`.
    plugins: []const Plugin = &.{},
    /// Each of `plugins`' name and version, as `run` reports them to sdk-core.
    plugin_infos: []const bridge.Worker.Options.Plugin = &.{},
    /// Holds `plugins`, `plugin_infos` and what the plugins' `configureWorker` allocated for
    /// `options`.
    plugin_arena: std.heap.ArenaAllocator,
    /// Unused and always null. The read of the executable's debug info (`debug_info.zig`)
    /// belongs to the process, not to the worker that starts it; the field
    /// stays so that the Worker's public fields don't change.
    debug_info_read: ?std.Thread = null,

    /// A worker for `task_queue` on `client`, which must outlive it. Free with `deinit` after
    /// `run` returns. Applies the plugins (`Options.plugins`): `error.InvalidOptions` or
    /// `error.OutOfMemory` from one's `configureWorker` is returned, logged with the plugin's
    /// name, and so is `error.InvalidOptions` for a plugin (the client's or `Options.plugins`)
    /// whose name or version is not valid UTF-8, before any hook runs. The options themselves
    /// are checked by `run`.
    pub fn init(gpa: Allocator, io: Io, client: *client_mod.Client, task_queue: []const u8, options: Options) error{ OutOfMemory, InvalidOptions }!Worker {
        const queue = try gpa.dupe(u8, task_queue);
        errdefer gpa.free(queue);
        var w: Worker = .{ .gpa = gpa, .io = io, .client = client, .task_queue = queue, .options = options, .plugin_arena = .init(gpa) };
        if (client.plugins.len == 0 and options.plugins.len == 0) return w;
        errdefer w.plugin_arena.deinit();
        try w.applyPlugins();
        return w;
    }

    /// Sets `plugins` and `plugin_infos`, and `options` to what the plugins' `configureWorker`
    /// hooks make of it.
    fn applyPlugins(w: *Worker) Plugin.ConfigureError!void {
        const arena = w.plugin_arena.allocator();
        const given = [_][]const Plugin{ w.client.plugins, w.options.plugins };
        var plugins: std.ArrayList(Plugin) = try .initCapacity(arena, given[0].len + given[1].len);
        for (given) |list| for (list) |p| {
            // sdk-core takes the name and version as Rust strings for the worker's heartbeats.
            const not_utf8: ?[]const u8 = if (!std.unicode.utf8ValidateSlice(p.name)) "name" else if (!std.unicode.utf8ValidateSlice(p.version)) "version" else null;
            if (not_utf8) |field| {
                w.logger().print(.err, "creating the worker for task queue {f} failed: plugin \"{f}\" has a {s} that is not valid UTF-8", .{ log_mod.escaped(w.task_queue), log_mod.escaped(p.name), field });
                return error.InvalidOptions;
            }
            const repeated = for (plugins.items) |kept| {
                if (std.mem.eql(u8, kept.name, p.name)) break true;
            } else false;
            if (repeated) {
                w.logger().print(.warn, "worker for task queue {f}: plugin \"{f}\" is given more than once (on the client or the worker); only the first is applied", .{ log_mod.escaped(w.task_queue), log_mod.escaped(p.name) });
                continue;
            }
            var copy = p;
            copy.name = try arena.dupe(u8, p.name);
            copy.version = try arena.dupe(u8, p.version);
            plugins.appendAssumeCapacity(copy);
        };
        w.plugins = plugins.items;
        const infos = try arena.alloc(bridge.Worker.Options.Plugin, plugins.items.len);
        for (plugins.items, infos) |p, *info| info.* = .{ .name = p.name, .version = p.version };
        w.plugin_infos = infos;

        var options = w.options;
        for (w.plugins) |p| {
            const configure = p.configureWorker orelse continue;
            options.plugins = w.plugins;
            configure(p.ptr, arena, w.task_queue, &options) catch |err| {
                const failed_log: log_mod.Logger = .{ .sink = options.logger orelse w.client.logger };
                failed_log.print(.err, "creating the worker for task queue {f} failed: plugin \"{f}\" returned error.{t} from configureWorker", .{ log_mod.escaped(w.task_queue), log_mod.escaped(p.name), err });
                return err;
            };
        }
        options.plugins = w.plugins;
        w.options = options;
    }

    /// Frees the worker's registrations and state, and invalidates `w`. Call after `run`
    /// returns.
    pub fn deinit(w: *Worker) void {
        w.plugin_arena.deinit();
        w.workflows.deinit(w.gpa);
        w.activities.deinit(w.gpa);
        w.nexus_services.deinit(w.gpa);
        w.gpa.free(w.task_queue);
        if (w.fatal_message) |m| w.gpa.free(m);
        w.* = undefined;
    }

    /// Registers a workflow defined with `temporal.workflow.Def`.
    pub fn registerWorkflow(w: *Worker, comptime Workflow: type) error{ OutOfMemory, AlreadyRegistered }!void {
        if (!@hasDecl(Workflow, "workflow_name"))
            @compileError("registerWorkflow takes a temporal.workflow.Def; register a temporal.workflow.DynamicDef with registerDynamicWorkflow");
        const gop = try w.workflows.getOrPut(w.gpa, Workflow.workflow_name);
        if (gop.found_existing) return error.AlreadyRegistered;
        gop.value_ptr.* = Workflow.registered;
    }

    /// Registers an activity defined with `temporal.activity.Def`, under the Def's name.
    /// Every activity registration follows the naming rules on `temporal.activity.Def`: a
    /// name already registered returns `error.AlreadyRegistered`, names starting with
    /// "__temporal_" return `error.ReservedActivityName`, and Defs naming one function under
    /// different names register as separate activities.
    pub fn registerActivity(w: *Worker, comptime Activity: type) RegisterActivityError!void {
        return w.registerActivityImpl(Activity.registered);
    }

    /// Registers an activity that is a method (see `temporal.activity.Def`), bound to
    /// `receiver`. The receiver must outlive the worker and be safe to use from several
    /// activities at once. Naming rules: see `temporal.activity.Def`.
    pub fn registerActivityWith(w: *Worker, comptime Activity: type, receiver: *Activity.Receiver) RegisterActivityError!void {
        return w.registerActivityImpl(Activity.with(receiver));
    }

    /// Registers several method activities bound to one receiver: `activities` is a tuple of
    /// their `Def`s. Naming rules: see `temporal.activity.Def`.
    pub fn registerActivitiesWith(w: *Worker, receiver: anytype, comptime activities: anytype) RegisterActivityError!void {
        inline for (activities) |Activity| try w.registerActivityWith(Activity, receiver);
    }

    /// Registers every activity method of the struct `impl` points to, bound to `impl`.
    /// `acts` is the value of `temporal.activity.defs(T, options)` for `impl`'s type `T`, the
    /// same value workflows call the activities through, so the worker registers exactly the
    /// names workflows schedule: `options.prefix` plus each method name. Declare it once, for
    /// example as a pub constant next to the workflow, outside `T`: no pub declaration of `T`
    /// may depend on it (see `defs`).
    /// Naming rules: see `temporal.activity.Def`. `impl` must outlive the worker and be safe
    /// to use from several activities at once. On an error, the methods before the failing
    /// one stay registered.
    pub fn registerActivities(w: *Worker, impl: anytype, comptime acts: anytype) RegisterActivityError!void {
        const bad = "registerActivities takes a mutable pointer to a struct instance, not " ++ @typeName(@TypeOf(impl));
        const T = switch (@typeInfo(@TypeOf(impl))) {
            .pointer => |p| if (p.size == .one and !p.attrs.@"const") p.child else @compileError(bad),
            else => @compileError(bad),
        };
        const Acts = @TypeOf(acts);
        const bad_acts = "registerActivities takes temporal.activity.defs(" ++ @typeName(T) ++ ", options) for its activities, not " ++ @typeName(Acts);
        const methods = switch (@typeInfo(Acts)) {
            .@"struct" => |s| s.field_names,
            else => @compileError(bad_acts),
        };
        if (methods.len == 0) @compileError(bad_acts);
        inline for (methods) |method| {
            const Activity = @field(acts, method);
            if (@TypeOf(Activity) != type) @compileError(bad_acts);
            if (!@hasDecl(Activity, "Receiver") or Activity.Receiver != T) @compileError(bad_acts);
            try w.registerActivityImpl(Activity.with(impl));
        }
    }

    /// Registers an activity implementation under its `name`, for example a test double
    /// standing in for another activity: build it with `temporal.activity.Def(name, impl)`
    /// and pass `.registered` or `.with(receiver)`.
    pub fn registerActivityImpl(w: *Worker, registered: activity.Registered) RegisterActivityError!void {
        if (std.mem.startsWith(u8, registered.name, Instance.reserved_activity_prefix)) {
            w.logger().print(.warn, "registering activity type \"{f}\" failed: activity types starting with \"{s}\" are reserved for the SDK; rename the activity", .{ log_mod.escaped(registered.name), Instance.reserved_activity_prefix });
            return error.ReservedActivityName;
        }
        const gop = try w.activities.getOrPut(w.gpa, registered.name);
        if (gop.found_existing) {
            w.logger().print(.warn, "registering activity type \"{f}\" failed: the worker already has an activity registered under that name; register each name once (registerActivities names each method as its prefix plus the method name)", .{log_mod.escaped(registered.name)});
            return error.AlreadyRegistered;
        }
        gop.value_ptr.* = registered;
    }

    /// Registers `impl` in place of `Activity`: workflows calling `Activity` on this worker's
    /// task queue run `impl`, which takes the same parameters. It takes `Activity`'s name, so
    /// `Activity` itself must not be registered too (`error.AlreadyRegistered`).
    pub fn registerActivityAs(w: *Worker, comptime Activity: type, comptime impl: anytype) RegisterActivityError!void {
        return w.registerActivityImpl(activity.Def(Activity.activity_name, impl).registered);
    }

    pub const RegisterActivityError = error{ OutOfMemory, AlreadyRegistered, ReservedActivityName };

    /// Registers a dynamic workflow (`temporal.workflow.DynamicDef`), which runs every
    /// workflow type that has no `Def` registered: a registered `Def` always wins. A worker
    /// has at most one; a second returns `error.AlreadyRegistered`.
    pub fn registerDynamicWorkflow(w: *Worker, comptime Dynamic: type) error{AlreadyRegistered}!void {
        if (@hasDecl(Dynamic, "workflow_name"))
            @compileError("registerDynamicWorkflow takes a temporal.workflow.DynamicDef; register workflow \"" ++ Dynamic.workflow_name ++ "\" with registerWorkflow");
        if (w.dynamic_workflow != null) {
            w.logger().print(.warn, "registering a dynamic workflow failed: this worker already has one; a worker runs at most one dynamic workflow", .{});
            return error.AlreadyRegistered;
        }
        w.dynamic_workflow = Dynamic.registered;
    }

    /// Registers a dynamic activity (`temporal.activity.DynamicDef`), which runs every
    /// activity type that has no `Def` registered: a registered `Def` always wins. A worker
    /// has at most one; a second returns `error.AlreadyRegistered`.
    pub fn registerDynamicActivity(w: *Worker, comptime Dynamic: type) error{AlreadyRegistered}!void {
        return w.registerDynamicActivityImpl(Dynamic.registered);
    }

    /// Registers a dynamic activity that is a method, bound to `receiver`, as
    /// `registerActivityWith` does for a `Def`.
    pub fn registerDynamicActivityWith(w: *Worker, comptime Dynamic: type, receiver: *Dynamic.Receiver) error{AlreadyRegistered}!void {
        return w.registerDynamicActivityImpl(Dynamic.with(receiver));
    }

    fn registerDynamicActivityImpl(w: *Worker, registered: activity.Registered) error{AlreadyRegistered}!void {
        if (w.dynamic_activity != null) {
            w.logger().print(.warn, "registering a dynamic activity failed: this worker already has one; a worker runs at most one dynamic activity", .{});
            return error.AlreadyRegistered;
        }
        w.dynamic_activity = registered;
    }

    /// Registers a Nexus service handler defined with `temporal.nexus.ServiceHandler` or
    /// `temporal.nexus.DynamicServiceHandler`, under its service's name. Use
    /// `registerNexusServiceWith` when its handlers take a receiver.
    /// A service name already registered returns `error.AlreadyRegistered`. Call it before
    /// `run`, from the thread that owns the worker; `run` then polls the task queue's Nexus
    /// tasks and calls the handlers on the worker's Io, each request on a task of its own (see
    /// `temporal.nexus.Context` for what a handler's errors and cancellation come to).
    pub fn registerNexusService(w: *Worker, comptime Handler: type) RegisterNexusServiceError!void {
        checkNexusHandler(Handler);
        return w.registerNexusServiceImpl(Handler.registered);
    }

    /// Registers a Nexus service handler (`temporal.nexus.ServiceHandler` or
    /// `temporal.nexus.DynamicServiceHandler`) whose handlers take a receiver, bound to
    /// `receiver`. The receiver must outlive the worker and be safe to use from several
    /// requests at once. A service name already registered returns `error.AlreadyRegistered`.
    pub fn registerNexusServiceWith(w: *Worker, comptime Handler: type, receiver: *Handler.Receiver) RegisterNexusServiceError!void {
        checkNexusHandler(Handler);
        return w.registerNexusServiceImpl(Handler.with(receiver));
    }

    /// `AlreadyRegistered`: the worker already has a handler for the service's name.
    pub const RegisterNexusServiceError = error{ OutOfMemory, AlreadyRegistered };

    fn checkNexusHandler(comptime Handler: type) void {
        if (@typeInfo(Handler) != .@"struct" or !@hasDecl(Handler, "service_name") or !@hasDecl(Handler, "operations") or !@hasDecl(Handler, "Receiver"))
            @compileError("registerNexusService takes a temporal.nexus.ServiceHandler or temporal.nexus.DynamicServiceHandler, not " ++ @typeName(Handler));
    }

    fn registerNexusServiceImpl(w: *Worker, registered: nexus.Registered) RegisterNexusServiceError!void {
        const gop = try w.nexus_services.getOrPut(w.gpa, registered.name);
        if (gop.found_existing) {
            w.logger().print(.warn, "registering Nexus service \"{f}\" failed: the worker already has a handler for that service; register each service once", .{log_mod.escaped(registered.name)});
            return error.AlreadyRegistered;
        }
        gop.value_ptr.* = registered;
    }

    /// The operation `operation` of the registered Nexus service `service`, ready to start or
    /// cancel. Valid while the worker is. Safe to call from several threads once registration
    /// is done. Returns `error.ServiceNotFound` when no service of that name is registered,
    /// and `error.OperationNotFound` when the service has no operation of that name.
    pub fn nexusOperation(w: *const Worker, service: []const u8, operation: []const u8) nexus.LookupError!nexus.BoundOperation {
        const registered = w.nexus_services.getPtr(service) orelse return error.ServiceNotFound;
        return registered.find(operation) orelse error.OperationNotFound;
    }

    fn hasWorkflows(w: *const Worker) bool {
        return w.workflows.count() > 0 or w.dynamic_workflow != null;
    }

    fn hasActivities(w: *const Worker) bool {
        return w.activities.count() > 0 or w.dynamic_activity != null;
    }

    fn hasNexusServices(w: *const Worker) bool {
        return w.nexus_services.count() > 0;
    }

    const PollError = bridge.Worker.PollError;

    /// Errors from `run`:
    /// - `NothingRegistered`: the worker has no workflow, activity, or Nexus service; nothing
    ///   starts.
    /// - `InvalidOptions`: the worker's options, before anything starts (the reason is
    ///   logged), or a TLS file that a client from `client.Client.init` couldn't read when
    ///   connecting.
    /// - `ConnectFailed`: the worker's client hadn't connected yet (`client.Client.init`) and
    ///   couldn't, or the calling task was canceled while it connected (the cancel request
    ///   is kept); the reason is logged, and the client tries again on its next call.
    /// - `WorkerInitFailed`, `ValidationFailed`: the core rejected the worker or the server
    ///   rejected its namespace or task queue (the core's or the server's message is logged).
    ///   `run` describes the client's namespace before it creates a core worker, so a
    ///   namespace that doesn't exist fails without one and leaves the client's core log
    ///   forwarding on (`client.Options.core_log_level`). The core
    ///   refuses a second running worker on one `client.Client` for the same namespace and
    ///   task queue, with the same `Options.deployment` build ID or none, when their task
    ///   types overlap (`Options.build_id`, with or without `use_build_id_versioning`, does
    ///   not tell two workers apart): workflows and local activities (a registered workflow), activities,
    ///   or Nexus tasks. It logs "Registration of multiple workers with overlapping worker
    ///   task types", and `waitUntilRunning` returns `error.WorkerFailedToStart`. Session
    ///   hosts overlap on `<task_queue>__temporal_sessions` (`Options.sessions`). Give each
    ///   such worker its own client (`Client.connect` or `Client.init`); a view from
    ///   `Client.forNamespace` or `Client.withRpcOptions` shares its client's workers.
    /// - `ConcurrencyUnavailable`: the worker's Io couldn't start a poll loop.
    /// - `PollFailed`: the core gave up polling for tasks; `fatalMessage` has its text.
    /// - `ShutdownFailed`: finalizing a core worker failed (logged). This and `PollFailed`,
    ///   like a completion or heartbeat sdk-core fails, also end the client's sdk-core log
    ///   forwarding for good: see `client.Options.core_log_level`.
    /// - `OutOfMemory`.
    pub const RunError = error{ OutOfMemory, NothingRegistered, WorkerInitFailed, InvalidOptions, ConnectFailed, ValidationFailed, ShutdownFailed, ConcurrencyUnavailable, PollFailed };

    /// Polls and runs tasks until `stop` is called, or until polling fails for good: workflow
    /// tasks when a workflow is registered, activity tasks when an activity or a workflow is
    /// (workflows' side effects run as local activities; with `poll_activity_tasks` false,
    /// only local ones), and Nexus tasks when a Nexus service is. Returns after in-flight
    /// work finishes and every core worker is shut down:
    /// - success after `stop` (or a signal, with `runUntilSignal`), at once if the worker's
    ///   client (from `client.Client.init`) hasn't connected yet: `run` stops waiting for the
    ///   connection, and nothing has started (`waitUntilRunning` returns
    ///   `error.WorkerFailedToStart`);
    /// - `error.PollFailed` (or `error.OutOfMemory`) when the core gave up polling, after
    ///   shutting down its core workers (this is not a `stop`: `run` can be called again);
    ///   `fatalMessage` has the task queue and the core's text;
    /// - an error from starting the worker or from shutting it down. A loop that couldn't
    ///   start is returned before a poll failure, and a poll failure before a failed shutdown.
    ///
    /// A Worker can run again after `run` returned, including after `error.PollFailed` or an
    /// error from starting. Only one `run` of a Worker may be active at a time.
    ///
    /// A Worker that `stop` was called on stays stopped. Every later `run` returns without
    /// error once it has shut down the cores it created, and it polls nothing (`waitUntilRunning`
    /// reports it as failed to start). To poll again, make a new Worker.
    ///
    /// Use `runInBackground` to schedule a run and then wait for that run's startup.
    pub fn run(w: *Worker) RunError!void {
        w.reserveRun();
        return w.runWithPlugins();
    }

    /// Reserves a new run before scheduling it on the Worker's Io. After this returns,
    /// `waitUntilRunning` observes the new run even if its task has yet to enter it.
    /// If the Io refuses the task, this returns `error.ConcurrencyUnavailable` and
    /// `waitUntilRunning` reports that the attempt failed to start.
    ///
    /// Only one run may be active at a time, including one that is scheduled. Keep the
    /// Worker and its client alive until the returned future completes. Call `stop`
    /// to end the run, then await the future on the Worker's Io for its result.
    pub fn runInBackground(w: *Worker) Io.ConcurrentError!Io.Future(RunError!void) {
        w.reserveRun();
        return io_tasks.concurrent(w.io, runWithPlugins, .{w}) catch |err| {
            _ = w.settleStart(false);
            return err;
        };
    }

    fn reserveRun(w: *Worker) void {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        if (w.fatal_message) |m| w.gpa.free(m);
        w.fatal_message = null;
        w.fatal = null;
        // An explicit stop survives a new run. A previous run's failure only ends that run.
        w.stopping.store(w.stop_requested, .release);
        w.run_generation += 1;
        w.start_changed.broadcast(w.io);
    }

    /// `runReserved` inside the plugins' `runWorker` hooks, the first outermost. A run that
    /// no hook let through to `runReserved` is settled here as failed to start.
    fn runWithPlugins(w: *Worker) RunError!void {
        var chain: RunChain = .{ .w = w };
        const result = chain.from(0);
        if (!chain.reached) _ = w.settleStart(false);
        return result;
    }

    /// One run's way through the `runWorker` hooks.
    const RunChain = struct {
        w: *Worker,
        /// Set when `runReserved` is entered, which settles the start itself.
        reached: bool = false,

        /// Runs the hooks of `w.plugins[start..]`, then `runReserved`.
        fn from(chain: *RunChain, start: usize) RunError!void {
            for (chain.w.plugins[start..], start..) |p, i| {
                const hook = p.runWorker orelse continue;
                var link: Link = .{ .chain = chain, .index = i + 1, .plugin = p.name };
                return hook(p.ptr, chain.w, .{ .ctx = &link, .call = Link.call });
            }
            chain.reached = true;
            return chain.w.runReserved();
        }

        /// The `Plugin.Next` one hook is given.
        const Link = struct {
            chain: *RunChain,
            index: usize,
            plugin: []const u8,
            called: bool = false,

            fn call(ctx: *anyopaque) RunError!void {
                const link: *Link = @ptrCast(@alignCast(ctx));
                if (link.called) {
                    link.chain.w.logger().print(.err, "running the worker for task queue {f} failed: plugin \"{f}\" called next.run() a second time in its runWorker; call it at most once", .{ log_mod.escaped(link.chain.w.task_queue), log_mod.escaped(link.plugin) });
                    return error.InvalidOptions;
                }
                link.called = true;
                return link.chain.from(link.index);
            }
        };
    };

    fn runReserved(w: *Worker) RunError!void {
        var start_settled = false;
        defer if (!start_settled) {
            _ = w.settleStart(false);
        };
        if (!w.hasWorkflows() and !w.hasActivities() and !w.hasNexusServices()) return error.NothingRegistered;
        const registered: Registered = .{ .workflows = w.hasWorkflows(), .activities = w.hasActivities(), .nexus = w.hasNexusServices() };
        try checkOptions(w.logger(), w.options, w.task_queue, registered);
        const strategy = try w.versioningStrategy();
        // Read beside the worker, which polls without waiting for it: only the stack traces of
        // failures need it (`debug_info.zig`). On a thread of its own, not a task of the
        // worker's Io: the read uses std's debug Io, and as a task it would hold one of the
        // `concurrent` slots of an Io the user limited while the poll loops and the first
        // tasks need them all. Without a thread, failures don't read it: the traces of failed
        // activities, workflows, signal handlers and updates stay empty until a later `run`
        // starts the read or something else calls `failure.addressesText`.
        if (w.readsDebugInfo()) debug_info.start();
        var core_options = w.mainCoreOptions(strategy, registered);
        const nondeterminism_types = try w.nondeterminismFailTypes();
        defer w.gpa.free(nondeterminism_types);
        core_options.nondeterminism_as_workflow_fail_for_types = nondeterminism_types;
        const storage_types = try storageDriverTypes(w.gpa, w.client.external_storage);
        defer w.gpa.free(storage_types);
        core_options.storage_drivers = storage_types;
        const interceptors = try std.mem.concat(w.gpa, interceptor.Worker, &.{ w.client.worker_interceptors, w.options.interceptors });
        defer w.gpa.free(interceptors);
        w.interceptors = interceptors;
        defer w.interceptors = &.{};
        var message: ?[]u8 = null;
        defer if (message) |m| w.gpa.free(m);

        // A client from `Client.init` connects here if it hasn't yet, and logs the reason of a
        // failure. `stop` ends the wait: without a connection there is nothing to shut down.
        {
            w.stop_mutex.lockUncancelable(w.io);
            defer w.stop_mutex.unlock(w.io);
            w.waiting_for_connection = true;
        }
        const connected = w.client.acquireConnectionUnless(&w.stopping);
        {
            w.stop_mutex.lockUncancelable(w.io);
            defer w.stop_mutex.unlock(w.io);
            w.waiting_for_connection = false;
        }
        const created_on = connected catch |err| {
            if (err == error.Stopped) {
                w.logger().info("Worker stopped before its client connected", .{ .TaskQueue = w.task_queue });
                return;
            }
            w.logger().print(.warn, "starting the worker for task queue {f} failed: the client couldn't connect ({t})", .{ log_mod.escaped(w.task_queue), err });
            return switch (err) {
                error.OutOfMemory => error.OutOfMemory,
                error.InvalidOptions => error.InvalidOptions,
                error.RuntimeInitFailed, error.ConnectFailed => error.ConnectFailed,
                error.Stopped => unreachable,
                error.Canceled => {
                    // `run` can't return Canceled: keep the request for the caller's next
                    // cancelation point.
                    w.io.recancel();
                    return error.ConnectFailed;
                },
            };
        };
        // Held only until the cores are tracked: `trackWorker` moves them to a later
        // `reconnect`'s connection, and a core keeps its own clone of the client, so holding it
        // for the whole run would keep a retired connection alive.
        var holding = true;
        defer if (holding) w.client.releaseConnection(created_on);
        // The core's validation describes the namespace too, but its failure inside sdk-core
        // ends the client's core log forwarding for good (see `bridge.Runtime.kept_allocator`),
        // while a failed call from here doesn't. The core still validates afterwards.
        const refusal = w.client.describeNamespaceOn(w.gpa, created_on) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.Canceled => {
                // `run` can't return Canceled: keep the request for the caller's next
                // cancelation point.
                w.io.recancel();
                w.logger().print(.err, "worker validation for task queue {f} failed: canceled while describing namespace \"{f}\"", .{ log_mod.escaped(w.task_queue), log_mod.escaped(w.client.namespace) });
                return error.ValidationFailed;
            },
        };
        defer if (refusal) |m| w.gpa.free(m);
        if (refusal) |m| {
            // Stopped meanwhile: there is no core to shut down, so the stop wins over the
            // refusal. Once the namespace is found, a stop goes on as one before `run` does:
            // the cores are created and polled only to shut them down.
            if (w.stopping.load(.acquire)) {
                w.logger().info("Worker stopped before it was validated", .{ .TaskQueue = w.task_queue });
                return;
            }
            w.logger().print(.err, "worker validation for task queue {f} failed: {f}", .{ log_mod.escaped(w.task_queue), log_mod.escaped(m) });
            return error.ValidationFailed;
        }
        // Set once the finalizing below has run. A return before it frees cores that never
        // polled: they are shut down first, because `bridge.Runtime.release` may keep a freed
        // core worker, and one not shut down stays registered with the client.
        var finalized = false;
        const core = try w.createCore(created_on, core_options, &message);
        defer if (finalized) core.deinit() else w.freeUnpolledCore(core, w.task_queue, core_options.task_types);

        // Declared before the session cores, so it is freed after them: their task queues
        // are its strings, which `freeUnpolledCore` logs.
        var host: ?SessionHost = null;
        defer if (host) |*h| h.deinit();
        // Polled even without registered activities: a workflow's side effects run as local
        // activities.
        var activity_cores: [3]ActivityCore = undefined;
        activity_cores[0] = .{ .core = core, .task_queue = w.task_queue };
        var core_count: usize = 1;
        defer for (activity_cores[1..core_count]) |c| if (finalized) c.core.deinit() else w.freeUnpolledCore(c.core, c.task_queue, session_task_types);
        if (w.options.sessions) |o| {
            host = try SessionHost.init(w, o.max_concurrent_sessions, maxPollers(core_options.activity_task_pollers));
            // The creation queue takes a slot only while the host has room for a session,
            // recreated ones included; the host queue has a fixed pool.
            const suppliers = [_]bridge.Worker.Options.SlotSupplier{
                .{ .custom = host.?.slotSupplier() },
                .{ .fixed = sessionSlots(activitySlotBase(w.options), o.max_concurrent_sessions)[1] },
            };
            for ([_][]const u8{ host.?.creation_queue, host.?.host_queue }, suppliers) |queue, supplier| {
                activity_cores[core_count] = .{ .task_queue = queue, .core = try w.createCore(created_on, sessionCoreOptions(core_options, queue, supplier), &message) };
                core_count += 1;
            }
        }
        const cores = activity_cores[0..core_count];

        // `Client.reconnect` moves the workers to its new connection while they are tracked.
        var tracked: usize = 0;
        defer for (cores[0..tracked]) |c| w.client.untrackWorker(c.core.ptr);
        for (cores) |c| {
            try w.client.trackWorker(c.core.ptr, created_on);
            tracked += 1;
        }
        w.client.releaseConnection(created_on);
        holding = false;
        w.session_host = if (host) |*h| h else null;
        defer w.session_host = null;
        // Every activity loop feeds it; it is freed after they have all returned.
        var activities: ActivityRunner = .init(w.activityRunnerOptions());
        defer activities.deinit();
        {
            w.stop_mutex.lockUncancelable(w.io);
            defer w.stop_mutex.unlock(w.io);
            for (cores, 0..) |c, i| w.core_ptrs[i] = c.core.ptr;
            if (w.stop_requested) for (cores) |c| c.core.initiateShutdown();
            w.activity_runner = &activities;
            // A stop, or a failure, before there was a runner to tell.
            if (w.stopping.load(.acquire)) activities.notifyStop();
        }
        // On early returns, clear the pointers before the cores are freed (deferred above) so
        // `stop` never uses a freed worker, nor a freed runner.
        defer {
            w.stop_mutex.lockUncancelable(w.io);
            w.core_ptrs = @splat(null);
            w.activity_runner = null;
            w.stop_mutex.unlock(w.io);
        }
        // Even after a stop, the loops must poll to observe shutdown before Core can finalize.
        var workflows_done = if (w.hasWorkflows()) try io_tasks.concurrent(w.io, workflowLoop, .{ w, core }) else null;
        // Once a loop polls a core, returning early would free the core worker under it: shut
        // down like a normal stop, drain every poller (finalizing waits for each to return
        // null), finalize, then return the error.
        var start_failed: ?RunError = null;
        var polling = workflows_done != null;
        var nexus_done: ?Io.Future(void) = null;
        if (w.hasNexusServices()) {
            if (io_tasks.concurrent(w.io, nexusLoop, .{ w, core })) |f| {
                nexus_done = f;
                polling = true;
            } else |err| {
                if (!polling) return err;
                w.startFailed(cores, "the Nexus loop", w.task_queue, err);
                start_failed = err;
                nexusLoop(w, core);
            }
        }
        // The task queue's own core polls activities only when it runs them, local ones
        // included; the session queues' always do.
        const first_activity_core: usize = if (core_options.task_types.local_activities or core_options.task_types.remote_activities) 0 else 1;
        var activity_loops: [3]?Io.Future(void) = @splat(null);
        for (cores[first_activity_core..], activity_loops[first_activity_core..core_count]) |c, *loop| {
            if (start_failed == null) {
                if (io_tasks.concurrent(w.io, activityLoop, .{ w, &activities, c.core, c.task_queue })) |f| {
                    loop.* = f;
                    polling = true;
                    continue;
                } else |err| {
                    if (!polling) return err;
                    w.startFailed(cores, "the activity loop", c.task_queue, err);
                    start_failed = err;
                }
            }
            activityLoop(w, &activities, c.core, c.task_queue);
        }
        start_settled = true;
        if (w.settleStart(start_failed == null)) {
            w.logger().info("Started Worker", .{ .Namespace = w.client.namespace, .TaskQueue = w.task_queue });
            if (host) |*h| w.logger().info("Worker hosts sessions", .{ .TaskQueue = w.task_queue, .SessionTaskQueue = h.creation_queue, .HostTaskQueue = h.host_queue });
        } else if (start_failed == null) {
            w.logger().info("Worker stopped during startup", .{ .TaskQueue = w.task_queue });
        }

        if (workflows_done) |*f| f.await(w.io);
        if (nexus_done) |*f| f.await(w.io);
        for (activity_loops[0..core_count]) |*loop| if (loop.*) |*f| f.await(w.io);

        // Finalizing moves a core worker out of its handle, without waiting for an
        // initiate_shutdown that `stop` may be running on another thread. A worker moved while
        // that call holds one of its locks keeps the lock held forever, and finalizing then
        // hangs. Taking the mutex waits for any such call; clearing the pointers stops new ones.
        {
            w.stop_mutex.lockUncancelable(w.io);
            defer w.stop_mutex.unlock(w.io);
            w.core_ptrs = @splat(null);
        }
        var shutdown_failed: ?RunError = null;
        for (cores) |c| {
            w.client.untrackWorker(c.core.ptr);
            c.core.finalizeShutdown(w.gpa, w.io, &message) catch |err| {
                w.logger().print(.err, "worker shutdown for task queue {f} failed: {f}", .{ log_mod.escaped(c.task_queue), log_mod.escaped(message orelse @errorName(err)) });
                shutdown_failed = shutdown_failed orelse err;
                // The next core's failure would overwrite it.
                if (message) |m| w.gpa.free(m);
                message = null;
            };
        }
        finalized = true;
        const poll_failed = poll_failed: {
            w.stop_mutex.lockUncancelable(w.io);
            defer w.stop_mutex.unlock(w.io);
            break :poll_failed w.fatal;
        };
        if (shutdown_failed == null) w.logger().info("Stopped Worker", .{ .Namespace = w.client.namespace, .TaskQueue = w.task_queue });
        if (start_failed) |err| return err;
        if (poll_failed) |err| return err;
        if (shutdown_failed) |err| return err;
    }

    /// Publishes the result of startup once. The mutex orders readiness with `stop` and
    /// any terminal poll failure that the launched loops have already recorded.
    fn settleStart(w: *Worker, launched: bool) bool {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        std.debug.assert(w.started_generation < w.run_generation);
        const ready = launched and !w.stop_requested and w.fatal == null;
        w.started_generation = w.run_generation;
        w.start_failed = !ready;
        w.start_changed.broadcast(w.io);
        return ready;
    }

    /// Whether this worker puts stack traces in failures, which read the executable's debug
    /// info (`debug_info.zig`).
    fn readsDebugInfo(w: *const Worker) bool {
        return w.options.failure_stack_traces and @errorReturnTrace() != null;
    }

    /// Reports a poll loop that couldn't start while others already poll, and shuts every
    /// core down so they drain.
    fn startFailed(w: *Worker, cores: []const ActivityCore, comptime what: []const u8, task_queue: []const u8, err: RunError) void {
        w.logger().print(.warn, "starting " ++ what ++ " for task queue {f} failed, stopping the worker: {t}", .{ log_mod.escaped(task_queue), err });
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        w.notifyActivitiesOfStop();
        for (cores) |other| other.core.initiateShutdown();
    }

    /// The most polls `p` opens at once.
    fn maxPollers(p: bridge.Worker.Options.PollerBehavior) usize {
        return switch (p) {
            .simple_maximum => |m| m,
            .autoscaling => |a| a.maximum,
        };
    }

    /// The activity slots of the session queue and of the host queue, which runs session
    /// activities beside the main queue's own pool. Saturates, so "unlimited" counts can't
    /// overflow; the bridge lowers them to what the core takes. The session queue's count is
    /// the host's cap, which its custom supplier (`SessionHost.slotSupplier`) enforces.
    fn sessionSlots(max_activities: usize, max_sessions: usize) [2]usize {
        return .{ max_sessions, max_activities +| max_sessions };
    }

    /// What a worker has registered, which decides the task types its core worker polls.
    const Registered = struct { workflows: bool, activities: bool, nexus: bool };

    /// Returns `error.InvalidOptions`, logging the option and why, for options the core
    /// would reject or misread, or that contradict each other. `coreOptions` relies on it.
    fn checkOptions(sdk_log: log_mod.Logger, o: Options, task_queue: []const u8, registered: Registered) error{InvalidOptions}!void {
        // A coroutine's arguments and header go at the top of its stack; a stack too small
        // for them would be written outside its mapping.
        if (o.workflow_stack_size < min_workflow_stack_size) {
            sdk_log.print(.warn, "worker for task queue {f}: workflow_stack_size is {d}; it must be at least {d} (worker.min_workflow_stack_size)", .{ log_mod.escaped(task_queue), o.workflow_stack_size, min_workflow_stack_size });
            return error.InvalidOptions;
        }
        if (Scheduler.stackMappingLen(o.workflow_stack_size) == null) {
            sdk_log.print(.warn, "worker for task queue {f}: workflow_stack_size is {d}; it is too large to round up to whole pages plus a guard page", .{ log_mod.escaped(task_queue), o.workflow_stack_size });
            return error.InvalidOptions;
        }
        // The core's tuner would get `.fixed = 0` and never grant a slot: the worker would
        // start and never run that kind of task, logging nothing.
        inline for (.{ "max_concurrent_workflow_task_executions", "max_concurrent_activity_executions", "max_concurrent_local_activity_executions", "max_concurrent_nexus_task_executions" }) |name| {
            if (@field(o, name) == 0) {
                sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ " must be positive", .{log_mod.escaped(task_queue)});
                return error.InvalidOptions;
            }
        }
        // The core's own worker config validation refuses `max_outstanding_workflow_tasks < 2`
        // with the cache on, but only when that count is set; this worker passes its slots
        // through the tuner (`.fixed` in `coreOptions`) instead, which skips the rule. Each
        // sticky or normal-queue poll takes a slot permit before its long poll, so with one
        // slot a task on the other queue waits until the sticky or execution timeout.
        if (o.max_cached_workflows > 0 and o.max_concurrent_workflow_task_executions < 2) {
            sdk_log.print(.warn, "worker for task queue {f}: max_concurrent_workflow_task_executions is {d}; it must be at least 2 while max_cached_workflows is above 0", .{ log_mod.escaped(task_queue), o.max_concurrent_workflow_task_executions });
            return error.InvalidOptions;
        }
        if (o.sessions) |s| {
            if (s.max_concurrent_sessions == 0) {
                sdk_log.print(.warn, "worker for task queue {f}: sessions.max_concurrent_sessions must be positive", .{log_mod.escaped(task_queue)});
                return error.InvalidOptions;
            }
            if (!o.poll_activity_tasks) {
                sdk_log.print(.warn, "worker for task queue {f}: poll_activity_tasks = false can't be combined with sessions, whose activities arrive through task queues", .{log_mod.escaped(task_queue)});
                return error.InvalidOptions;
            }
        }
        if (!o.poll_activity_tasks and registered.activities and !registered.workflows) {
            sdk_log.print(.warn, "worker for task queue {f}: poll_activity_tasks = false runs activities only as local activities of this worker's workflows, and no workflow is registered", .{log_mod.escaped(task_queue)});
            return error.InvalidOptions;
        }
        inline for (.{ "max_activities_per_second", "max_task_queue_activities_per_second" }) |name| {
            if (@field(o, name)) |rate| if (!(rate > 0) or !std.math.isNormal(rate)) {
                sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ " is {d}; it must be a positive, finite number, or null for no limit", .{ log_mod.escaped(task_queue), rate });
                return error.InvalidOptions;
            };
        }
        // The core spaces this worker's polls 1/rate seconds apart, computing up to two
        // spacings past now on a monotonic instant of signed 64-bit seconds since boot; an
        // overflow panics its activity poller, and no activity ever starts. A spacing below
        // 2^61 seconds keeps now + 2/rate under 2^62 seconds plus the uptime.
        if (o.max_activities_per_second) |rate| if (1 / rate >= max_poll_spacing_seconds) {
            sdk_log.print(.warn, "worker for task queue {f}: max_activities_per_second is {e}; it must be at least one activity per 2^61 seconds (about 4.4e-19 per second), or null for no limit", .{ log_mod.escaped(task_queue), rate });
            return error.InvalidOptions;
        };
        inline for (.{ "sticky_schedule_to_start_timeout", "default_heartbeat_throttle_interval", "max_heartbeat_throttle_interval" }) |name| {
            const d: Io.Duration = @field(o, name);
            if (d.nanoseconds < 0) {
                sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ " is {f}; it must not be negative", .{ log_mod.escaped(task_queue), d });
                return error.InvalidOptions;
            }
        }
        if (o.deadlock_detection_timeout) |d| if (d.nanoseconds <= 0) {
            sdk_log.print(.warn, "worker for task queue {f}: deadlock_detection_timeout is {f}; it must be positive, or null to turn deadlock detection off", .{ log_mod.escaped(task_queue), d });
            return error.InvalidOptions;
        };
        if (o.default_heartbeat_throttle_interval.nanoseconds > o.max_heartbeat_throttle_interval.nanoseconds) {
            sdk_log.print(.warn, "worker for task queue {f}: default_heartbeat_throttle_interval ({f}) must not be above max_heartbeat_throttle_interval ({f})", .{ log_mod.escaped(task_queue), o.default_heartbeat_throttle_interval, o.max_heartbeat_throttle_interval });
            return error.InvalidOptions;
        }
        inline for (.{ "workflow_task_poller_behavior", "activity_task_poller_behavior", "nexus_task_poller_behavior" }) |name| {
            if (@field(o, name)) |behavior| try checkPollerBehavior(sdk_log, behavior, name, task_queue);
        }
        const ratio = o.nonsticky_to_sticky_poll_ratio;
        if (!(ratio >= 0 and ratio <= 1)) {
            sdk_log.print(.warn, "worker for task queue {f}: nonsticky_to_sticky_poll_ratio is {d}; it must be from 0 to 1", .{ log_mod.escaped(task_queue), ratio });
            return error.InvalidOptions;
        }
        if (o.tuner) |t| try checkTuner(sdk_log, o, t, task_queue);
    }

    fn checkTuner(sdk_log: log_mod.Logger, o: Options, t: Tuner, task_queue: []const u8) error{InvalidOptions}!void {
        const defaults: Options = .{};
        inline for (.{ "max_concurrent_workflow_task_executions", "max_concurrent_activity_executions", "max_concurrent_local_activity_executions", "max_concurrent_nexus_task_executions" }) |name| {
            if (@field(o, name) != @field(defaults, name)) {
                sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ " is {d} and tuner is set, which replaces it; leave " ++ name ++ " at its default ({d}) and set the slots in tuner, or drop tuner", .{ log_mod.escaped(task_queue), @field(o, name), @field(defaults, name) });
                return error.InvalidOptions;
            }
        }
        // The single-workflow-slot rule of `checkOptions`, for the tuner's workflow supplier:
        // with the cache on, a sticky or normal-queue poll holding the only slot leaves the
        // other queue's tasks waiting. A custom supplier's count is its own to keep. A
        // resource-based supplier's minimum is not checked: sdk-core's resource-based
        // workflow supplier always grants the first sticky and the first non-sticky slot
        // (`StickySlotAccounting` in its tuner/resource_based.rs), whatever the usage and the
        // minimum, so a loaded host still leaves each queue a slot. Its maximum still must
        // be 2 or more, since that guarantee skips the maximum and would hand out 2 slots.
        const workflow_slots: ?usize = switch (t.workflow) {
            .fixed => |n| n,
            .resource_based => |r| r.maximum_slots,
            .custom => null,
        };
        if (workflow_slots) |n| if (o.max_cached_workflows > 0 and n == 1) {
            sdk_log.print(.warn, "worker for task queue {f}: tuner.workflow allows {d} slot; it must allow at least 2 while max_cached_workflows is above 0", .{ log_mod.escaped(task_queue), n });
            return error.InvalidOptions;
        };
        var resource_based: ?[]const u8 = null;
        inline for (comptime std.enums.values(SlotType)) |slot_type| {
            const name = "tuner." ++ @tagName(slot_type);
            switch (@field(t, @tagName(slot_type))) {
                .fixed => |n| if (n == 0) {
                    sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".fixed is 0; it must be positive", .{log_mod.escaped(task_queue)});
                    return error.InvalidOptions;
                },
                .resource_based => |r| {
                    resource_based = name;
                    if (r.maximum_slots == 0) {
                        sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".resource_based.maximum_slots is 0; it must be positive", .{log_mod.escaped(task_queue)});
                        return error.InvalidOptions;
                    }
                    const minimum = resourceMinimumSlots(r, slot_type);
                    // Shutdown doesn't cancel a local activity's reservation: the core waits
                    // for its grant, which a supplier over its targets gives only below the
                    // minimum. Without one, `run` would never return after `stop`. A minimum
                    // of 1 keeps the wait finite but not prompt: once the minimum is in use,
                    // the grant can wait for a running local activity to free its slot and then
                    // up to `ramp_throttle`, which stays accepted however long it is.
                    if (slot_type == .local_activity and minimum == 0) {
                        sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".resource_based.minimum_slots is 0; it must be at least 1, or a worker stopped while the host is over its targets waits forever for a local activity's slot", .{log_mod.escaped(task_queue)});
                        return error.InvalidOptions;
                    }
                    if (minimum > r.maximum_slots) {
                        sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".resource_based.minimum_slots is {d}{s}; it must not be above maximum_slots ({d})", .{ log_mod.escaped(task_queue), minimum, if (r.minimum_slots == null) " (the default)" else "", r.maximum_slots });
                        return error.InvalidOptions;
                    }
                    if (r.ramp_throttle) |d| if (d.nanoseconds < 0) {
                        sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".resource_based.ramp_throttle is {f}; it must not be negative", .{ log_mod.escaped(task_queue), d });
                        return error.InvalidOptions;
                    };
                },
                .custom => {},
            }
        }
        const targets = t.resource_targets orelse {
            if (resource_based) |name| {
                sdk_log.print(.warn, "worker for task queue {f}: {s} is resource_based, and tuner.resource_targets is null; set the memory and CPU targets", .{ log_mod.escaped(task_queue), name });
                return error.InvalidOptions;
            }
            return;
        };
        if (resource_based == null) {
            sdk_log.print(.warn, "worker for task queue {f}: tuner.resource_targets is set, and no supplier of the tuner is resource_based; drop the targets or make a supplier resource_based", .{log_mod.escaped(task_queue)});
            return error.InvalidOptions;
        }
        inline for (.{ "target_memory_usage", "target_cpu_usage" }) |name| {
            const v: f64 = @field(targets, name);
            if (!(v >= 0 and v <= 1)) {
                sdk_log.print(.warn, "worker for task queue {f}: tuner.resource_targets." ++ name ++ " is {d}; it must be from 0 to 1", .{ log_mod.escaped(task_queue), v });
                return error.InvalidOptions;
            }
        }
    }

    fn checkPollerBehavior(sdk_log: log_mod.Logger, behavior: PollerBehavior, comptime name: []const u8, task_queue: []const u8) error{InvalidOptions}!void {
        switch (behavior) {
            .simple_maximum => |m| if (m == 0) {
                sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".simple_maximum is 0; it must be positive", .{log_mod.escaped(task_queue)});
                return error.InvalidOptions;
            },
            .autoscaling => |a| {
                if (a.minimum == 0) {
                    sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".autoscaling.minimum is 0; it must be positive", .{log_mod.escaped(task_queue)});
                    return error.InvalidOptions;
                }
                if (a.maximum < a.minimum) {
                    sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".autoscaling.maximum is {d}; it must be at least minimum ({d})", .{ log_mod.escaped(task_queue), a.maximum, a.minimum });
                    return error.InvalidOptions;
                }
                if (a.initial < a.minimum or a.initial > a.maximum) {
                    sdk_log.print(.warn, "worker for task queue {f}: " ++ name ++ ".autoscaling.initial is {d}; it must be from minimum ({d}) to maximum ({d})", .{ log_mod.escaped(task_queue), a.initial, a.minimum, a.maximum });
                    return error.InvalidOptions;
                }
            },
        }
    }

    /// The longest poll spacing, 1 / `max_activities_per_second`, that `checkOptions` accepts.
    const max_poll_spacing_seconds: f64 = 0x1p61;

    /// The core options of the worker's own task queue, from options `checkOptions` accepted.
    fn coreOptions(o: Options, namespace: []const u8, task_queue: []const u8, versioning: bridge.Worker.Options.Versioning, registered: Registered) bridge.Worker.Options {
        return .{
            .namespace = namespace,
            .task_queue = task_queue,
            .versioning = versioning,
            .identity_override = o.identity,
            .max_cached_workflows = o.max_cached_workflows,
            .tuner = if (o.tuner) |t| .{
                .workflow = coreSlotSupplier(t, .workflow),
                .activity = coreSlotSupplier(t, .activity),
                .local_activity = coreSlotSupplier(t, .local_activity),
                .nexus = coreSlotSupplier(t, .nexus),
            } else .{
                .workflow = .{ .fixed = o.max_concurrent_workflow_task_executions },
                .activity = .{ .fixed = o.max_concurrent_activity_executions },
                .local_activity = .{ .fixed = o.max_concurrent_local_activity_executions },
                .nexus = .{ .fixed = o.max_concurrent_nexus_task_executions },
            },
            .task_types = .{
                .workflows = registered.workflows,
                .remote_activities = registered.activities and o.poll_activity_tasks,
                // The core runs local activities only on a worker that also polls workflows.
                // Every workflow worker runs them: side effects are recorded by one.
                .local_activities = registered.workflows,
                .nexus = registered.nexus,
            },
            .sticky_queue_schedule_to_start_timeout_ms = millis(o.sticky_schedule_to_start_timeout),
            .default_heartbeat_throttle_interval_ms = millis(o.default_heartbeat_throttle_interval),
            .max_heartbeat_throttle_interval_ms = millis(o.max_heartbeat_throttle_interval),
            // The core reads 0 as no limit.
            .max_activities_per_second = o.max_activities_per_second orelse 0,
            .max_task_queue_activities_per_second = o.max_task_queue_activities_per_second orelse 0,
            // Eagerly started activities skip the core's poll rate limiter, so a per-worker
            // limit turns eager execution off. The core does that itself for the task queue's.
            .max_eager_activity_reservations_per_workflow_task = if (o.max_activities_per_second == null) o.max_eager_activity_reservations_per_workflow_task else 0,
            .workflow_task_pollers = corePollerBehavior(o.workflow_task_poller_behavior, o.max_concurrent_workflow_task_pollers),
            .nonsticky_to_sticky_poll_ratio = o.nonsticky_to_sticky_poll_ratio,
            .activity_task_pollers = corePollerBehavior(o.activity_task_poller_behavior, o.max_concurrent_activity_task_pollers),
            // The core checks this even on a worker that polls no Nexus tasks.
            .nexus_task_pollers = if (registered.nexus) corePollerBehavior(o.nexus_task_poller_behavior, o.max_concurrent_nexus_task_pollers) else .{ .simple_maximum = 1 },
            .graceful_shutdown_period_ms = millis(o.graceful_shutdown_period),
            .nondeterminism_as_workflow_fail = o.nondeterminism_fails_workflow,
            .disable_payload_error_limit = !o.fail_oversized_payloads,
        };
    }

    /// `coreOptions` of the worker's own options, with its plugins' names and versions.
    fn mainCoreOptions(w: *const Worker, versioning: bridge.Worker.Options.Versioning, registered: Registered) bridge.Worker.Options {
        var o = coreOptions(w.options, w.client.namespace, w.task_queue, versioning, registered);
        o.plugins = w.plugin_infos;
        return o;
    }

    /// The core supplier of `slot_type`'s member of `t`, with a resource-based one's defaults
    /// resolved and the tuner's targets copied in (the core rejects differing targets).
    fn coreSlotSupplier(t: Tuner, comptime slot_type: SlotType) bridge.Worker.Options.SlotSupplier {
        return switch (@field(t, @tagName(slot_type))) {
            .fixed => |n| .{ .fixed = n },
            .resource_based => |r| .{
                .resource_based = .{
                    .minimum_slots = resourceMinimumSlots(r, slot_type),
                    .maximum_slots = r.maximum_slots,
                    .ramp_throttle_ms = millis(r.ramp_throttle orelse resourceRampThrottle(slot_type)),
                    // checkOptions requires the targets with a resource-based supplier.
                    .target_memory_usage = t.resource_targets.?.target_memory_usage,
                    .target_cpu_usage = t.resource_targets.?.target_cpu_usage,
                },
            },
            .custom => |supplier| .{ .custom = supplier },
        };
    }

    fn resourceMinimumSlots(r: ResourceBasedSlots, slot_type: SlotType) usize {
        return r.minimum_slots orelse if (slot_type == .workflow) 5 else 1;
    }

    fn resourceRampThrottle(slot_type: SlotType) Io.Duration {
        return if (slot_type == .workflow) .zero else .fromMilliseconds(50);
    }

    /// The main queue's activity slots that the session host queue's pool starts from
    /// (`sessionSlots`): the tuner's fixed count or resource-based maximum, 100 for a custom
    /// supplier, and `max_concurrent_activity_executions` without a tuner.
    fn activitySlotBase(o: Options) usize {
        const t = o.tuner orelse return o.max_concurrent_activity_executions;
        return switch (t.activity) {
            .fixed => |n| n,
            .resource_based => |r| r.maximum_slots,
            .custom => 100,
        };
    }

    /// `behavior` when set, else a simple maximum of the legacy `max_concurrent_*` field.
    fn corePollerBehavior(behavior: ?PollerBehavior, legacy_maximum: usize) bridge.Worker.Options.PollerBehavior {
        return switch (behavior orelse return .{ .simple_maximum = legacy_maximum }) {
            .simple_maximum => |m| .{ .simple_maximum = m },
            .autoscaling => |a| .{ .autoscaling = .{ .minimum = a.minimum, .maximum = a.maximum, .initial = a.initial } },
        };
    }

    /// The registered workflow types whose definitions set `nondeterminism_fails_workflow`,
    /// sorted. Allocated in `gpa`; the names are the definitions' own.
    fn nondeterminismFailTypes(w: *const Worker) error{OutOfMemory}![]const []const u8 {
        var types: std.ArrayList([]const u8) = .empty;
        errdefer types.deinit(w.gpa);
        var it = w.workflows.iterator();
        while (it.next()) |kv| if (kv.value_ptr.nondeterminism_fails_workflow) try types.append(w.gpa, kv.value_ptr.name);
        std.mem.sort([]const u8, types.items, {}, struct {
            fn lessThan(_: void, x: []const u8, y: []const u8) bool {
                return std.mem.lessThan(u8, x, y);
            }
        }.lessThan);
        return types.toOwnedSlice(w.gpa);
    }

    /// The distinct `driver_type`s of `external_storage`'s drivers, in first-seen order, which
    /// the core reports in the worker heartbeat; it stores and retrieves nothing itself.
    /// Allocated in `gpa`; the names are the drivers' own.
    fn storageDriverTypes(gpa: Allocator, external_storage: ?converter.ExternalStorage) error{OutOfMemory}![]const []const u8 {
        var types: std.ArrayList([]const u8) = .empty;
        errdefer types.deinit(gpa);
        const storage = external_storage orelse return types.toOwnedSlice(gpa);
        for (storage.drivers) |d| {
            for (types.items) |t| {
                if (std.mem.eql(u8, t, d.driver_type)) break;
            } else try types.append(gpa, d.driver_type);
        }
        return types.toOwnedSlice(gpa);
    }

    /// The core options of a session queue: activities only, unversioned so a rollout can't
    /// strand a host's sessions, with `slots` for its activity slots. The heartbeat throttling of the
    /// worker's own queue applies; its per-second limits don't.
    /// A session queue's core polls only remote activities.
    const session_task_types: bridge.Worker.Options.TaskTypes = .{ .workflows = false, .remote_activities = true, .local_activities = false, .nexus = false };

    fn sessionCoreOptions(main: bridge.Worker.Options, task_queue: []const u8, slots: bridge.Worker.Options.SlotSupplier) bridge.Worker.Options {
        return .{
            .namespace = main.namespace,
            .task_queue = task_queue,
            .identity_override = main.identity_override,
            .max_cached_workflows = main.max_cached_workflows,
            .tuner = .{ .activity = slots },
            .task_types = session_task_types,
            .default_heartbeat_throttle_interval_ms = main.default_heartbeat_throttle_interval_ms,
            .max_heartbeat_throttle_interval_ms = main.max_heartbeat_throttle_interval_ms,
            .activity_task_pollers = main.activity_task_pollers,
            .graceful_shutdown_period_ms = main.graceful_shutdown_period_ms,
            .disable_payload_error_limit = main.disable_payload_error_limit,
            .storage_drivers = main.storage_drivers,
            .plugins = main.plugins,
        };
    }

    /// Whole milliseconds of `d`; negative is 0 and too long saturates.
    fn millis(d: Io.Duration) u64 {
        if (d.nanoseconds <= 0) return 0;
        return std.math.cast(u64, @divTrunc(d.nanoseconds, std.time.ns_per_ms)) orelse std.math.maxInt(u64);
    }

    /// Creates and validates a core worker; logs and returns the error on failure.
    fn createCore(w: *Worker, connection: bridge.Connection, options: bridge.Worker.Options, message: *?[]u8) RunError!bridge.Worker {
        const core = bridge.Worker.init(w.gpa, connection, options, message) catch |err| {
            w.logger().print(.err, "creating the worker for task queue {f} failed: {f}", .{ log_mod.escaped(options.task_queue), log_mod.escaped(message.* orelse @errorName(err)) });
            return err;
        };
        errdefer w.freeUnpolledCore(core, options.task_queue, options.task_types);
        core.validate(w.gpa, w.io, message) catch |err| {
            w.logger().print(.err, "worker validation for task queue {f} failed: {f}", .{ log_mod.escaped(options.task_queue), log_mod.escaped(message.* orelse @errorName(err)) });
            return err;
        };
        return core;
    }

    /// Shuts down and frees a core worker nothing polls, nor will. As for any core worker,
    /// each task type it polls (`task_types`) is polled until it returns null before
    /// finalizing: a core polling activities otherwise waits in `finalizeShutdown` forever
    /// for its activity poller to see the shutdown. The polls go through `pollCore`, so one
    /// whose cell `w.gpa` refuses is followed by one that reaches the core.
    fn freeUnpolledCore(w: *Worker, core: bridge.Worker, task_queue: []const u8, task_types: bridge.Worker.Options.TaskTypes) void {
        core.initiateShutdown();
        var message: ?[]u8 = null;
        defer if (message) |m| w.gpa.free(m);
        // Nothing was polled, so no task is outstanding; a poll returns null, or fails.
        const polls = [_]struct { bool, PollTask }{
            .{ task_types.workflows, bridge.Worker.pollWorkflowActivation },
            .{ task_types.local_activities or task_types.remote_activities, bridge.Worker.pollActivityTask },
            .{ task_types.nexus, bridge.Worker.pollNexusTask },
        };
        var gpa_refused = false;
        for (polls) |p| if (p[0]) while (true) {
            const refused_before = gpa_refused;
            const polled = w.pollCore(core, p[1], null, &gpa_refused) catch |err| switch (err) {
                // `w.gpa` refused the cell before the poll reached the core: the next poll
                // takes its cell elsewhere. A refusal after that one, or a failed poll, ends
                // the polls as before.
                error.OutOfMemory => if (refused_before) break else continue,
                error.PollFailed => break,
            } orelse break;
            polled.deinit();
        };
        core.finalizeShutdown(w.gpa, w.io, &message) catch |err| {
            w.logger().print(.warn, "shutting down the unstarted worker for task queue {f} failed: {f}", .{ log_mod.escaped(task_queue), log_mod.escaped(message orelse @errorName(err)) });
        };
        core.deinit();
    }

    const PollTask = *const fn (bridge.Worker, Allocator, Io, ?*?[]u8) PollError!?bridge.Worker.Polled;

    /// Polls `core` for its next task with `poll`. The poll's cell comes from `w.gpa` until
    /// `w.gpa` refuses one: that poll returns `error.OutOfMemory` and sets `gpa_refused`, and
    /// every later one takes its cell from `std.heap.page_allocator`, without `message`
    /// (which belongs to `w.gpa`). A core worker is finalized only once each of its pollers
    /// has polled it to null, so a poll loop, or `freeUnpolledCore`, must still reach the
    /// core after `w.gpa` has run out, or `run` never returns. A poll loop reports the
    /// refusal as a poll failure, which shuts the run down, so its later polls only drain
    /// the core; `freeUnpolledCore`, draining a core already shut down, polls again.
    /// `message`, which holds `w.gpa` memory or null, is freed and set to null first, so after
    /// the poll it holds that poll's failure text or null, never an earlier poll's: the polls
    /// after a refusal never pass it to the bridge, which would otherwise clear it.
    fn pollCore(w: *Worker, core: bridge.Worker, poll: PollTask, message: ?*?[]u8, gpa_refused: *bool) PollError!?bridge.Worker.Polled {
        if (message) |m| {
            if (m.*) |text| w.gpa.free(text);
            m.* = null;
        }
        if (gpa_refused.*) return poll(core, std.heap.page_allocator, w.io, null);
        return poll(core, w.gpa, w.io, message) catch |err| {
            if (err == error.OutOfMemory) gpa_refused.* = true;
            return err;
        };
    }

    /// The core's versioning strategy for `options`, or `error.InvalidOptions` (logged) for
    /// options that contradict each other or a versioned worker whose workflows lack a
    /// behavior.
    fn versioningStrategy(w: *const Worker) error{ OutOfMemory, InvalidOptions }!bridge.Worker.Options.Versioning {
        const o = w.options;
        const d = o.deployment orelse {
            if (!o.use_build_id_versioning) return .{ .none = .{ .build_id = o.build_id } };
            if (o.build_id.len == 0) {
                w.logger().print(.warn, "worker for task queue {f}: use_build_id_versioning requires a build_id", .{log_mod.escaped(w.task_queue)});
                return error.InvalidOptions;
            }
            return .{ .legacy_build_id = .{ .build_id = o.build_id } };
        };
        if (o.build_id.len > 0 or o.use_build_id_versioning) {
            w.logger().print(.warn, "worker for task queue {f}: build_id and use_build_id_versioning must be unset with deployment; set the build ID in deployment.build_id", .{log_mod.escaped(w.task_queue)});
            return error.InvalidOptions;
        }
        if (d.use_worker_versioning and d.default_versioning_behavior == .unspecified) {
            var missing: std.ArrayList(u8) = .empty;
            defer missing.deinit(w.gpa);
            var it = w.workflows.iterator();
            while (it.next()) |kv| if (kv.value_ptr.versioning_behavior == .unspecified) {
                if (missing.items.len > 0) try missing.appendSlice(w.gpa, ", ");
                try missing.appendSlice(w.gpa, kv.key_ptr.*);
            };
            if (missing.items.len > 0) {
                w.logger().print(.warn, "worker for task queue {f} in deployment {f}: workflows {f} declare no versioning behavior; declare one with temporal.workflow.DefWithOptions or set deployment.default_versioning_behavior", .{ log_mod.escaped(w.task_queue), log_mod.escaped(d.deployment_name), log_mod.escaped(missing.items) });
                return error.InvalidOptions;
            }
        }
        return .{ .deployment = .{
            .deployment_name = d.deployment_name,
            .build_id = d.build_id,
            .use_worker_versioning = d.use_worker_versioning,
            .default_versioning_behavior = @backingInt(d.default_versioning_behavior),
        } };
    }

    /// Asks `run` to stop: polling ends, in-flight work finishes, then `run` returns. Running
    /// activities are canceled (reason `worker_shutdown`) once `graceful_shutdown_period`
    /// has passed. Safe to call from any thread, before or during `run`. The stop is
    /// permanent: `run` called afterwards returns at once (see `run`). A poll failure does not
    /// count as a stop.
    pub fn stop(w: *Worker) void {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        w.stop_requested = true;
        // Sets `stopping`, which a wait for the client's first connection checks once woken.
        w.shutDownLocked();
        if (w.waiting_for_connection) w.client.wakeConnecting();
    }

    /// Shuts the current run's core workers down and tells its activities the worker is
    /// stopping. Called with `stop_mutex` held.
    fn shutDownLocked(w: *Worker) void {
        w.notifyActivitiesOfStop();
        for (w.core_ptrs) |p| if (p) |ptr| bridge.c.temporal_core_worker_initiate_shutdown(ptr);
    }

    /// Ends the current run without stopping the Worker: a later `run` polls again. Doesn't
    /// set `stop_requested`; it runs only once polling has started.
    fn shutDownRun(w: *Worker) void {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        w.shutDownLocked();
    }

    /// Tells every running activity, and those that start later, that the worker is
    /// stopping. Called with `stop_mutex` held.
    fn notifyActivitiesOfStop(w: *Worker) void {
        // Before the runner is told: `run` reads it as it publishes the runner, under the same
        // mutex, so the runner is told by one side or the other.
        w.stopping.store(true, .release);
        if (w.activity_runner) |r| r.notifyStop();
    }

    /// The activity runner's options for a run: the client's settings, read once per run, and
    /// `session_host`'s session activities.
    fn activityRunnerOptions(w: *Worker) ActivityRunner.Options {
        return .{
            .gpa = w.gpa,
            .io = w.io,
            .namespace = w.client.namespace,
            .codecs = w.client.codecs,
            .external_storage = w.client.external_storage,
            .propagators = w.client.propagators,
            .failure_converter = w.client.failure_converter,
            .encode_failure_attributes = w.client.encode_failure_attributes,
            .metrics = w.client.metrics(),
            .interceptors = w.interceptors,
            .failure_stack_traces = w.options.failure_stack_traces,
            .logger = w.logSink(),
            .activities = &w.activities,
            .dynamic_activity = w.dynamic_activity,
            .sessions = if (w.session_host) |h| .{ .ptr = h, .registered = SessionHost.lookup } else null,
            .client = w.client,
            .default_heartbeat_throttle_interval = w.options.default_heartbeat_throttle_interval,
            .max_heartbeat_throttle_interval = w.options.max_heartbeat_throttle_interval,
        };
    }

    /// The first poll failure of the last `run`, as `polling for <workflow|activity|nexus> tasks on
    /// task queue <queue> failed: <the core's message>`, or null if that run had none (or its
    /// text couldn't be allocated). Owned by the worker: valid until the next `run` starts or
    /// `deinit`. Safe to call from any thread.
    pub fn fatalMessage(w: *Worker) ?[]const u8 {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        return w.fatal_message;
    }

    /// Asks the core to evict every workflow run this worker has cached, and returns how many
    /// runs it asked for. Each run is removed from the cache, and its next workflow task replays
    /// it from its history.
    ///
    /// Eviction does not wait for all of a run's in-flight work. A local activity that has not
    /// completed when its run is evicted has no marker in the history, so it is executed again
    /// when the run replays: like any local activity, it must be idempotent.
    ///
    /// Evictions are asynchronous: the call returns before the runs are gone. A run that
    /// becomes cached after the call is not affected. Returns 0 when the worker is not
    /// running, has no registered workflows, or its cache is empty. Allocates nothing.
    /// Safe to call from any thread, before, during or after `run`; do not call it from
    /// workflow code.
    pub fn purgeWorkflowCache(w: *Worker) usize {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        // Held across the requests: `workflowLoop` clears the field under this mutex before
        // its runner and core are freed.
        const cache = w.workflow_cache orelse return 0;
        return cache.runner.requestEvictionOfAll(cache.core, w.io);
    }

    const PollKind = enum { workflow, activity, nexus };

    /// Reports a failed poll from a poll loop: the core has already retried what it considers
    /// transient, so the worker logs it, records it for `run` to return, and shuts the run down.
    fn pollFailed(w: *Worker, kind: PollKind, task_queue: []const u8, err: PollError, detail: ?[]const u8) void {
        w.logger().print(.err, "polling for {t} tasks on task queue {f} failed: {f}; stopping the worker", .{ kind, log_mod.escaped(task_queue), log_mod.escaped(detail orelse @errorName(err)) });
        w.recordPollFailure(kind, task_queue, err, detail);
    }

    /// `pollFailed` without the log line (the test runner fails any test that logs an error):
    /// keeps the run's first failure and its text, and shuts the run's core workers down
    /// (`shutDownRun`; not a `stop`, so the Worker can run again).
    fn recordPollFailure(w: *Worker, kind: PollKind, task_queue: []const u8, err: PollError, detail: ?[]const u8) void {
        const text = w.gpa.print("polling for {t} tasks on task queue {s} failed: {s}", .{ kind, task_queue, detail orelse @errorName(err) }) catch null;
        {
            w.stop_mutex.lockUncancelable(w.io);
            defer w.stop_mutex.unlock(w.io);
            if (w.fatal == null) {
                w.fatal = err;
                w.fatal_message = text;
            } else if (text) |t| w.gpa.free(t);
        }
        w.shutDownRun();
    }

    /// Waits until the Worker registers with its client and launches every configured local
    /// poll loop. The server may observe polling or deployment membership later.
    /// Returns `error.WorkerFailedToStart` if startup fails or stops before readiness.
    /// Read the run's result for its error, if any: for example `error.WorkerInitFailed`
    /// when another worker on the same `client.Client` already polls overlapping task types
    /// on this task queue (see `RunError`); give each such worker its own client.
    ///
    /// Reports the active run or the most recent one, and waits for the first if none has
    /// started. Use `runInBackground` before waiting on a reused Worker: it reserves the new
    /// run before scheduling it. A task that calls `run` reserves its run only on entry.
    /// If another run begins while a waiter is waking, the waiter observes the newer run.
    pub fn waitUntilRunning(w: *Worker) error{ Canceled, WorkerFailedToStart }!void {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        // `wait` relocks the mutex before it returns, canceled or not.
        while (w.started_generation < @max(w.run_generation, 1)) try w.start_changed.wait(w.io, &w.stop_mutex);
        if (w.start_failed) return error.WorkerFailedToStart;
    }

    /// The sink this worker's workflow and activity loggers write to.
    fn logSink(w: *const Worker) log_mod.Sink {
        return w.options.logger orelse w.client.logger;
    }

    /// A logger with no context fields on `logSink`, for the worker's own records.
    fn logger(w: *const Worker) log_mod.Logger {
        return .{ .sink = w.logSink() };
    }

    /// Runs until the process receives SIGINT or SIGTERM. One signal stops every worker in
    /// the process that is running this way; while any is, the previous handlers for those
    /// signals are replaced. Returns what `run` returns.
    pub fn runUntilSignal(w: *Worker) RunError!void {
        var node: SignalWatcher.Node = .{ .worker = w };
        try SignalWatcher.register(&node);
        defer SignalWatcher.unregister(&node);
        return w.run();
    }
};

// ---------------------------------------------------------------- workflows

/// What `Worker.workflow_cache` publishes while the workflow poll loop runs.
const WorkflowCache = struct { runner: *WorkflowRunner, core: bridge.Worker };

fn workflowLoop(w: *Worker, core: bridge.Worker) void {
    var runner: WorkflowRunner = .{
        .gpa = w.gpa,
        .workflows = &w.workflows,
        .dynamic_workflow = w.dynamic_workflow,
        .task_queue = w.task_queue,
        .namespace = w.client.namespace,
        .stack_size = w.options.workflow_stack_size,
        .memory_limit = w.options.workflow_memory_limit,
        .deadlock_timeout = w.options.deadlock_detection_timeout,
        .failure_stack_traces = w.options.failure_stack_traces,
        .task_failure_errors = w.options.workflow_task_failure_errors,
        .codecs = w.client.codecs,
        .external_storage = w.client.external_storage,
        .encode_failure_attributes = w.client.encode_failure_attributes,
        .failure_converter = w.client.failure_converter,
        .propagators = w.client.propagators,
        .interceptors = w.interceptors,
        .logger = w.logSink(),
        .log_during_replay = w.options.log_during_replay,
        .metrics = w.client.metrics(),
        .send_versioning_behavior = if (w.options.deployment) |d| d.use_worker_versioning else false,
        .workflow_completion_hook = w.workflow_completion_hook,
    };
    defer runner.deinit();
    {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        w.workflow_cache = .{ .runner = &runner, .core = core };
    }
    // Runs before `runner.deinit` and before this loop returns (`run` frees the core only
    // after that), so `purgeWorkflowCache` never reaches a freed runner or core.
    defer {
        w.stop_mutex.lockUncancelable(w.io);
        defer w.stop_mutex.unlock(w.io);
        w.workflow_cache = null;
    }
    var message: ?[]u8 = null;
    defer if (message) |m| w.gpa.free(m);

    // The core allows one poll at a time, so this loop is the only poller; each activation
    // gets its own task. The core's workflow task slots bound how many run at once.
    var group: Io.Group = .init;
    var gpa_refused = false;
    while (true) {
        const polled = w.pollCore(core, bridge.Worker.pollWorkflowActivation, &message, &gpa_refused) catch |err| {
            w.pollFailed(.workflow, w.task_queue, err, message);
            continue;
        } orelse break;
        group.concurrent(w.io, processActivation, .{ &runner, core, w.io, polled }) catch {
            w.logger().print(.warn, "no thread available for a workflow activation; processing it on the polling thread", .{});
            processActivation(&runner, core, w.io, polled);
        };
    }
    group.await(w.io) catch {
        // Group.await still joins every member on cancel
    };
}

fn processActivation(runner: *WorkflowRunner, core: bridge.Worker, io: Io, polled: bridge.Worker.Polled) void {
    defer polled.deinit();
    runner.process(core, io, polled.bytes());
}

/// For the SDK's use: `testing.WorkflowEnvironment` sets it on its time-skipping worker.
/// Called before each workflow activation completion that is the run's progress is sent to
/// the core: every one but an eviction's, the completion of an activation that only answers
/// queries, failed or not, and the successful completion of an activation that replays
/// history (`is_replaying`), such as the replay and answer of a query of a closed run. The
/// failed completion that replaces one the core rejected is progress only when the rejected
/// one was.
pub const WorkflowCompletionHook = struct {
    ctx: *anyopaque,
    /// `closing` is null for a completion that leaves the run open (commands without a
    /// closing one, a failed workflow task, the fallback failed completion, the deadlock
    /// watchdog's answer). Strings are valid only during the call. Called on the thread
    /// that sends the completion, with no runner or worker mutex held. Must not fail.
    before: *const fn (ctx: *anyopaque, run_id: []const u8, closing: ?Closing) void,

    pub const Closing = struct {
        workflow_id: []const u8,
        command: Command,
        /// The run has a cron schedule (`workflow.Info.cron_schedule` is not empty).
        cron: bool,
        /// The run has a retry policy (`workflow.Info.retry_policy != null`).
        retries: bool,
    };
    pub const Command = enum { completed, failed, canceled, continued_as_new };
};

/// Turns workflow activations into completions for one worker (or replayer): keeps the cache
/// of running workflow instances, creates them on InitializeWorkflow, and destroys them on
/// eviction. Decodes each activation's payloads with `codecs` before a workflow sees them and
/// encodes the completion's after, so codecs never run inside workflow code.
///
/// `process` and `handle` may be called from several threads at once for different runs. A
/// run is processed by one thread at a time (the core sends one activation per run at a time;
/// a second one while the first is processed fails its task), but each activation may run on
/// a different thread. `deinit` must be called once, after every activation has finished.
pub const WorkflowRunner = struct {
    gpa: Allocator,
    workflows: *const std.StringHashMapUnmanaged(workflow.Registered),
    /// Runs workflow types with no entry in `workflows`, if set.
    dynamic_workflow: ?workflow.Registered = null,
    task_queue: []const u8,
    namespace: []const u8,
    stack_size: usize,
    /// See `Options.workflow_memory_limit`.
    memory_limit: ?usize = null,
    /// See `Options.deadlock_detection_timeout`. Null: workflow code isn't watched.
    deadlock_timeout: ?Io.Duration = null,
    /// See `Options.failure_stack_traces`.
    failure_stack_traces: bool = true,
    /// Borrowed; see `Options.workflow_task_failure_errors`.
    task_failure_errors: []const anyerror = &.{},
    /// Borrowed; see `client.Options.codecs`.
    codecs: []const converter.PayloadCodec = &.{},
    /// Experimental: drivers borrowed; see `client.Options.external_storage`.
    external_storage: ?converter.ExternalStorage = null,
    /// See `client.Options.encode_failure_attributes`.
    encode_failure_attributes: bool = false,
    /// Borrowed; see `client.Options.failure_converter`.
    failure_converter: ?converter.FailureConverter = null,
    /// Borrowed; see `client.Options.propagators`.
    propagators: []const propagation.ContextPropagator = &.{},
    /// Borrowed; see `Options.interceptors`.
    interceptors: []const interceptor.Worker = &.{},
    /// Receives the runner's own records (evictions, activations it couldn't answer, failing
    /// workflow tasks) and the workflows' loggers.
    logger: log_mod.Sink = .std_log,
    log_during_replay: bool = false,
    /// Borrowed; see `Client.metrics`.
    metrics: metrics_mod.Handler = .noop,
    /// For the SDK's use; see `Instance.Options.metrics_during_replay`. Only the replayer sets it.
    metrics_during_replay: bool = false,
    /// See `Instance.Options.send_versioning_behavior`.
    send_versioning_behavior: bool = false,
    /// Guards `runs` and each entry's `busy`. Held only to look up, insert, or remove an entry:
    /// never across workflow code, codecs, or teardown.
    mutex: Io.Mutex = .init,
    /// Keys (run IDs) are owned.
    runs: std.StringHashMapUnmanaged(CachedRun) = .empty,
    /// Called for each eviction with the core's reason and message, in place of logging it
    /// (the replayer uses it to detect nondeterminism).
    on_evict: ?*const fn (ctx: *anyopaque, reason: act_pb.RemoveFromCache.EvictionReason, message: []const u8) void = null,
    on_evict_ctx: *anyopaque = undefined,
    /// For the SDK's use; see `WorkflowCompletionHook`. Copied from
    /// `Worker.workflow_completion_hook`; the replayer leaves it null.
    workflow_completion_hook: ?WorkflowCompletionHook = null,

    const CachedRun = struct {
        inst: *Instance,
        /// Set while one of the run's activations is being processed.
        busy: bool = false,
        /// Owned copies, for eviction records: `inst.info` is only set once an activation
        /// initializes the run.
        workflow_id: []const u8,
        workflow_type: []const u8,
    };

    /// What `process` sends the core for one activation.
    const Response = union(enum) {
        completion: struct {
            bytes: []const u8,
            /// Completes an eviction: a rejection gets no fallback, the run is already gone.
            eviction: bool = false,
            /// The fallback failed completion: a rejection leaves only an eviction request.
            fallback: bool = false,
            /// The command that closes the run, if the completion has one. Activation arena
            /// memory.
            closing: ?WorkflowCompletionHook.Closing = null,
            /// The completion is the run's progress, which the completion hook sees; see
            /// `WorkflowCompletionHook`.
            progress: bool = true,
        },
        /// No completion could be built for the run.
        evict: struct { run_id: []const u8, reason: []const u8 },
        /// The activation's run ID can't be read, so nothing can be sent.
        none,
        /// The deadlock watchdog already answered the activation; its code's results are
        /// dropped.
        discarded,
    };

    /// Where the deadlock watchdog sends a stuck activation's response, from the watchdog's
    /// thread while the activation's thread is still in workflow code. `response` and its
    /// bytes are valid only during the call.
    pub const Sender = struct {
        ctx: *anyopaque,
        send: *const fn (ctx: *anyopaque, run_id: []const u8, response: Response) void,
    };

    /// Sends the watchdog's response to a core worker, as `process` sends its own.
    const CoreSender = struct {
        r: *WorkflowRunner,
        core: bridge.Worker,
        io: Io,

        fn sender(c: *CoreSender) Sender {
            return .{ .ctx = c, .send = send };
        }

        fn send(ctx: *anyopaque, run_id: []const u8, response: Response) void {
            const c: *CoreSender = @ptrCast(@alignCast(ctx));
            var fallback_buf: [fallback_buffer_size]u8 = undefined;
            c.r.deliver(c.core, c.io, run_id, response, &fallback_buf);
        }
    };

    /// Room for the fallback failed completion: half for building it, half for its encoding.
    const fallback_buffer_size = 1024;

    /// A logger with no context fields on `logger`, for the runner's own diagnostics.
    fn sdkLog(r: *const WorkflowRunner) log_mod.Logger {
        return .{ .sink = r.logger };
    }

    pub fn deinit(r: *WorkflowRunner) void {
        var it = r.runs.iterator();
        while (it.next()) |kv| r.destroyRun(kv.key_ptr.*, kv.value_ptr.*);
        r.runs.deinit(r.gpa);
    }

    /// Asks `core` to evict every run in the cache, and returns how many it asked for. The
    /// core copies each run ID and only queues the request, so this allocates nothing and
    /// doesn't wait for the evictions, which arrive as activations. `core` must poll workflow
    /// tasks. Safe to call from any thread while the runner is alive.
    pub fn requestEvictionOfAll(r: *WorkflowRunner, core: bridge.Worker, io: Io) usize {
        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        var asked: usize = 0;
        var it = r.runs.keyIterator();
        // The keys are run IDs from the core's activations, which are UTF-8, so none is
        // refused; one that were could not be evicted and is not counted.
        while (it.next()) |key| {
            core.requestWorkflowEviction(key.*) catch continue;
            asked += 1;
        }
        return asked;
    }

    fn destroyRun(r: *WorkflowRunner, key: []const u8, run: CachedRun) void {
        run.inst.destroy();
        r.gpa.free(run.workflow_id);
        r.gpa.free(run.workflow_type);
        r.gpa.free(key);
    }

    /// Handles one serialized activation and sends its completion to `core`. Every activation
    /// whose run ID can be read is answered: one that can't be handled gets a failed completion
    /// (the core then fails the task and evicts the run), and if even that can't be delivered
    /// the core is asked to evict the run.
    pub fn process(r: *WorkflowRunner, core: bridge.Worker, io: Io, bytes: []const u8) void {
        var arena_state: std.heap.ArenaAllocator = .init(r.gpa);
        defer arena_state.deinit();
        var fallback_buf: [fallback_buffer_size]u8 = undefined;
        var to_core: CoreSender = .{ .r = r, .core = core, .io = io };
        const response = r.respond(bytes, arena_state.allocator(), io, &fallback_buf, to_core.sender());
        r.deliver(core, io, runId(bytes), response, &fallback_buf);
    }

    /// Sends `first` for run `run_id` to `core`, falling back to a failed completion and then
    /// to an eviction request when the core rejects it.
    fn deliver(r: *WorkflowRunner, core: bridge.Worker, io: Io, run_id: ?[]const u8, first: Response, fallback_buf: []u8) void {
        var response = first;
        while (true) switch (response) {
            .completion => |c| {
                var message: ?[]u8 = null;
                defer if (message) |m| r.gpa.free(m);
                if (!c.eviction and c.progress) r.beforeCompletion(run_id, c.closing);
                r.sendCompletion(core, io, c.bytes, &message) catch |err| {
                    r.logger.log(.err, switch (err) {
                        error.CompletionFailed => "the core rejected a workflow activation completion",
                        error.OutOfMemory => "a workflow activation completion could not be sent to the core: out of memory",
                    }, &.{
                        .{ .key = "run_id", .value = run_id orelse "" },
                        .{ .key = "error", .value = message orelse @errorName(err) },
                    });
                    // An eviction has nothing to fall back to: a failed completion or an
                    // eviction request for a run that is being evicted changes nothing.
                    if (c.eviction) return;
                    if (c.fallback) {
                        response = .{ .evict = .{ .run_id = run_id.?, .reason = "the core rejected the fallback failed completion" } };
                        continue;
                    }
                    // The fallback leaves the run open, and is progress only when the
                    // rejected completion was: not the answer of an activation that only
                    // answers queries.
                    response = fallbackCompletion(run_id, @errorName(err), fallback_buf);
                    if (response == .completion) response.completion.progress = c.progress;
                    continue;
                };
                return;
            },
            .evict => |e| {
                core.requestWorkflowEviction(e.run_id) catch |err| {
                    r.logger.log(.err, "no completion could be delivered for a workflow activation, and the core can't be asked to evict the run: its run ID is not valid UTF-8", &.{
                        .{ .key = "error", .value = @errorName(err) },
                        .{ .key = "reason", .value = e.reason },
                    });
                    return;
                };
                r.logger.log(.err, "no completion could be delivered for a workflow activation; asked the core to evict the run", &.{
                    .{ .key = "run_id", .value = e.run_id },
                    .{ .key = "reason", .value = e.reason },
                });
                return;
            },
            .none => {
                r.logger.log(.err, "a workflow activation has no readable run ID, so no completion can be sent; its run stays stuck until the worker restarts", &.{});
                return;
            },
            .discarded => return,
        };
    }

    /// Calls `workflow_completion_hook`, if set, for a completion of run `run_id` about to be
    /// sent.
    fn beforeCompletion(r: *const WorkflowRunner, run_id: ?[]const u8, closing: ?WorkflowCompletionHook.Closing) void {
        const hook = r.workflow_completion_hook orelse return;
        hook.before(hook.ctx, run_id orelse "", closing);
    }

    /// Sends `completion` to the core. The bridge allocates the cell it waits in before the
    /// core sees the completion, so `error.OutOfMemory` means the core never got it; it is sent
    /// again with the cell on the stack, which is safe because completions are always waited
    /// for and the cell freed before the bridge returns. The core's rejection text is dropped
    /// on that second try, since it would come from the stack buffer too.
    fn sendCompletion(r: *WorkflowRunner, core: bridge.Worker, io: Io, completion: []const u8, message: *?[]u8) bridge.Worker.CompleteError!void {
        core.completeWorkflowActivation(r.gpa, io, completion, message) catch |err| switch (err) {
            error.CompletionFailed => return err,
            error.OutOfMemory => {
                var cell: [256]u8 = undefined;
                var fba: std.heap.FixedBufferAllocator = .init(&cell);
                return core.completeWorkflowActivation(fba.allocator(), io, completion, null);
            },
        };
    }

    /// Decides what to send the core for `bytes`, without sending it. Falls back to a failed
    /// completion built in `fallback_buf` when the activation can't be handled.
    /// `sender` takes the watchdog's response when the activation's workflow code gets stuck.
    fn respond(r: *WorkflowRunner, bytes: []const u8, a: Allocator, io: Io, fallback_buf: []u8, sender: ?Sender) Response {
        const run_id = runId(bytes);
        var handled = r.handleWatched(bytes, a, io, sender) catch |err| {
            r.logger.log(.err, "processing a workflow activation failed", &.{
                .{ .key = "run_id", .value = run_id orelse "" },
                .{ .key = "error", .value = @errorName(err) },
            });
            return fallbackCompletion(run_id, @errorName(err), fallback_buf);
        };
        if (handled.discarded) return .discarded;
        // A task failure `handle` returned early (before the codecs, which it skips: it holds
        // no payloads) is recorded in history too. One already encoded is left as it is. The
        // heap-free fallback below isn't encoded: its message is only an error name.
        if (r.encode_failure_attributes) if (handled.completion.status) |*st| if (st.* == .failed)
            failure_mod.encodeAttributes(done_pb.WorkflowActivationCompletion, &handled.completion, a) catch
                return fallbackCompletion(run_id, "OutOfMemory", fallback_buf);
        var encoded: Io.Writer.Allocating = .init(a);
        handled.completion.encode(&encoded.writer, a) catch |err| {
            r.logger.log(.err, "encoding a workflow activation completion failed", &.{
                .{ .key = "run_id", .value = run_id orelse "" },
                .{ .key = "error", .value = @errorName(err) },
            });
            return fallbackCompletion(run_id, @errorName(err), fallback_buf);
        };
        return .{ .completion = .{ .bytes = encoded.written(), .eviction = handled.eviction, .closing = handled.closing, .progress = handled.progress } };
    }

    /// A failed completion for the activation's run, built in `buf` without the heap: the
    /// likeliest reason to need it is running out of memory.
    fn fallbackCompletion(maybe_run_id: ?[]const u8, err_name: []const u8, buf: []u8) Response {
        const run_id = maybe_run_id orelse return .none;
        const too_big: Response = .{ .evict = .{ .run_id = run_id, .reason = "the run ID is too long for the fallback failed completion" } };
        var fba: std.heap.FixedBufferAllocator = .init(buf[0 .. buf.len / 2]);
        const fa = fba.allocator();
        const message = fa.print("the worker could not process this workflow activation: {s}; see the worker's log", .{err_name}) catch return too_big;
        const failure = failure_mod.application(fa, .{ .message = message }) catch return too_big;
        const completion: done_pb.WorkflowActivationCompletion = .{ .run_id = run_id, .status = .{ .failed = .{ .failure = failure } } };
        var out: Io.Writer = .fixed(buf[buf.len / 2 ..]);
        completion.encode(&out, fa) catch return too_big;
        return .{ .completion = .{ .bytes = out.buffered(), .fallback = true } };
    }

    /// The InitializeWorkflow job of a run's first activation, with its headers decoded.
    const StartJob = struct {
        index: usize,
        headers: std.ArrayList(act_pb.InitializeWorkflow.HeadersEntry),
    };

    /// Decodes the start header of the InitializeWorkflow job at `index` with the codecs, in
    /// the context of the run's ID and type and without propagated values: those come from
    /// this header. The job itself is left as it is.
    fn decodeStartHeader(r: *WorkflowRunner, act: *const act_pb.WorkflowActivation, index: usize, a: Allocator, io: Io) converter.StoredPayloadsError!StartJob {
        const init = &act.jobs.items[index].variant.?.initialize_workflow;
        var headers = init.headers;
        if (!r.pipeline().isEmpty()) try payload_pass.decodeMessage(@TypeOf(headers), &headers, r.pipeline(), a, io, &.{ .namespace = r.namespace, .workflow_id = init.workflow_id, .workflow_type = init.workflow_type });
        return .{ .index = index, .headers = headers };
    }

    /// Decodes `act`'s payloads with the codecs, in the context of `inst`'s run. For the run's
    /// first activation, `start` is its InitializeWorkflow job with the header already decoded
    /// (`decodeStartHeader`) and `inst` was created with that header, so the rest is decoded
    /// with the values the propagators extracted from it, the same ones the workflow sees.
    fn decodeActivation(r: *WorkflowRunner, act: *act_pb.WorkflowActivation, inst: *const Instance, start: ?StartJob, a: Allocator, io: Io) converter.StoredPayloadsError!void {
        try r.decodeActivationPayloads(act, inst, start, a, io);
        try failure_mod.decodeAttributes(act_pb.WorkflowActivation, act, a);
    }

    fn decodeActivationPayloads(r: *WorkflowRunner, act: *act_pb.WorkflowActivation, inst: *const Instance, start: ?StartJob, a: Allocator, io: Io) converter.StoredPayloadsError!void {
        if (r.pipeline().isEmpty()) return;
        const s = start orelse return common.codeWithOwnContexts(act_pb.WorkflowActivation, act, &act.jobs, jobCodecContext, noHeaderCodecFields, inst, r.pipeline(), a, io, &runCodecContext(r.namespace, inst), .decode);
        const init = &act.jobs.items[s.index].variant.?.initialize_workflow;
        // The run's info is set by the activation itself, so its identity comes from the job.
        const context: converter.Context = .{ .values = &inst.propagated, .namespace = r.namespace, .workflow_id = init.workflow_id, .workflow_type = init.workflow_type };
        init.headers = .empty;
        try payload_pass.decodeMessage(act_pb.WorkflowActivation, act, r.pipeline(), a, io, &context);
        // Decoding copied the jobs; the header goes back into the copy.
        act.jobs.items[s.index].variant.?.initialize_workflow.headers = s.headers;
    }

    /// Encodes the completion's payloads: an activity's, local activity's or child's start
    /// command with that call's context (as the payload hooks got), a signal to another
    /// workflow with the target's (`Instance.signalExternalCodecContext`), the rest with the
    /// run's.
    /// Of a command's header fields only those its outbound call marked for the codecs
    /// (`Instance.commandHeaderCodecFields`) are encoded; the rest are sent as written.
    fn encodeCompletionPayloads(r: *WorkflowRunner, completion: *done_pb.WorkflowActivationCompletion, inst: *const Instance, a: Allocator, io: Io) converter.StoredPayloadsError!void {
        if (r.pipeline().isEmpty()) return;
        const run_context = runCodecContext(r.namespace, inst);
        const commands = if (completion.status) |*status| switch (status.*) {
            .successful => |*success| &success.commands,
            .failed => null,
        } else null;
        const list = commands orelse return payload_pass.encodeMessage(done_pb.WorkflowActivationCompletion, completion, r.pipeline(), a, io, &run_context, &.{});
        return common.codeWithOwnContexts(done_pb.WorkflowActivationCompletion, completion, list, commandCodecContext, Instance.commandHeaderCodecFields, inst, r.pipeline(), a, io, &run_context, .encode);
    }

    /// The runner's codecs and external storage. Points into `r`.
    fn pipeline(r: *const WorkflowRunner) payload_pass.Pipeline {
        return .{ .codecs = r.codecs, .storage = if (r.external_storage) |*s| s else null };
    }

    const Handled = struct {
        completion: done_pb.WorkflowActivationCompletion,
        /// The activation evicted its run.
        eviction: bool = false,
        /// The deadlock watchdog answered the activation; `completion` must not be sent.
        discarded: bool = false,
        /// The command in `completion` that closes the run, if any. Arena memory.
        closing: ?WorkflowCompletionHook.Closing = null,
        /// Whether the completion is the run's progress (`isProgress`); set by
        /// `handleWatched`.
        progress: bool = true,
    };

    fn handle(r: *WorkflowRunner, bytes: []const u8, a: Allocator, io: Io) !Handled {
        return r.handleWatched(bytes, a, io, null);
    }

    /// `handle`, watching the activation's workflow code for deadlocks when
    /// `deadlock_timeout` and `sender` are set.
    fn handleWatched(r: *WorkflowRunner, bytes: []const u8, a: Allocator, io: Io, sender: ?Sender) !Handled {
        var reader: Io.Reader = .fixed(bytes);
        const act = try act_pb.WorkflowActivation.decode(&reader, a);
        // Read before handling, which may change the jobs' contents but not their kinds.
        const replaying = act.is_replaying;
        const query_only = onlyQueries(&act);
        var handled = try r.handleActivation(act, a, io, sender);
        handled.progress = isProgress(replaying, query_only, handled.completion);
        return handled;
    }

    /// Whether a completion is the run's progress, for the completion hook: an activation
    /// that only answers queries never is, failed or not; a successful completion of one that
    /// replays history isn't either. A failed replay is: the run can't go on from it on this
    /// worker, and time must be free to reach its timeouts.
    fn isProgress(replaying: bool, query_only: bool, completion: done_pb.WorkflowActivationCompletion) bool {
        if (query_only) return false;
        const failed = if (completion.status) |st| st == .failed else false;
        return failed or !replaying;
    }

    /// `handleWatched` for the decoded activation `act`.
    fn handleActivation(r: *WorkflowRunner, decoded: act_pb.WorkflowActivation, a: Allocator, io: Io, sender: ?Sender) !Handled {
        var act = decoded;

        // An eviction comes alone; complete it, then drop the run.
        for (act.jobs.items) |job| if (job.variant) |v| if (v == .remove_from_cache) {
            const removed = blk: {
                r.mutex.lockUncancelable(io);
                defer r.mutex.unlock(io);
                if (r.runs.get(act.run_id)) |run| if (run.busy) break :blk error.RunBusy;
                break :blk r.runs.fetchRemove(act.run_id);
            } catch return .{ .completion = try r.busyFailure(a, act.run_id) };
            const run: ?CachedRun = if (removed) |kv| kv.value else null;
            if (r.on_evict) |cb|
                cb(r.on_evict_ctx, v.remove_from_cache.reason, v.remove_from_cache.message)
            else
                r.logEviction(act.run_id, run, v.remove_from_cache);
            if (removed) |kv| r.destroyRun(kv.key, kv.value);
            return .{ .completion = .{ .run_id = act.run_id, .status = .{ .successful = .{} } }, .eviction = true };
        };

        const cached = r.acquire(act.run_id, io) catch return .{ .completion = try r.busyFailure(a, act.run_id) };
        var start: ?StartJob = null;
        const inst = cached orelse blk: {
            const index = for (act.jobs.items, 0..) |job, i| {
                if (job.variant) |v| if (v == .initialize_workflow) break i;
            } else return .{ .completion = try taskFailure(r.sdkLog(), a, act.run_id, "activation for a workflow run that is not cached and has no InitializeWorkflow job") };
            const init = act.jobs.items[index].variant.?.initialize_workflow;
            const entry = r.workflows.get(init.workflow_type) orelse r.dynamic_workflow orelse {
                const known = try registeredNames(a, r.workflows.*);
                return .{ .completion = try taskFailure(r.sdkLog(), a, act.run_id, try a.print("workflow type \"{s}\" is not registered on this worker; registered: {s}", .{ init.workflow_type, known })) };
            };
            // Before the run exists, so a failure here leaves nothing cached.
            start = r.decodeStartHeader(&act, index, a, io) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.Canceled, error.CodecFailed, error.StorageFailed => return .{ .completion = try decodeFailure(r.sdkLog(), a, act.run_id, err) },
            };
            break :blk r.insert(act.run_id, init, try .fromEntries(a, start.?.headers.items), entry, io) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.RunBusy => return .{ .completion = try r.busyFailure(a, act.run_id) },
            };
        };
        // An abandoned run is no longer in `runs`, and its instance is already freed.
        var abandoned = false;
        defer if (!abandoned) r.release(act.run_id, io);

        r.decodeActivation(&act, inst, start, a, io) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.Canceled, error.CodecFailed, error.StorageFailed => return .{ .completion = try decodeFailure(r.sdkLog(), a, act.run_id, err) },
        };
        const activated = switch (r.activateWatched(inst, &act, a, io, sender)) {
            .returned => |result| result,
            .abandoned => {
                abandoned = true;
                return .{ .completion = .{ .run_id = act.run_id }, .discarded = true };
            },
        };
        var completion = activated catch |err| return .{ .completion = try taskFailure(r.sdkLog(), a, act.run_id, try a.print("workflow activation failed: {t}", .{err})) };
        if (r.encode_failure_attributes) try encodeCompletionAttributes(&completion, a);
        r.encodeCompletionPayloads(&completion, inst, a, io) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.Canceled, error.CodecFailed => return .{ .completion = try taskFailure(r.sdkLog(), a, act.run_id, try a.print("encoding the workflow activation completion's payloads with the client's codecs failed: {t}", .{err})) },
            error.StorageFailed => return .{ .completion = try storageTaskFailure(r.sdkLog(), a, act.run_id, "storing the workflow activation completion's payloads in external storage failed: StorageFailed") },
        };
        const closing = if (r.workflow_completion_hook != null) try closingCommand(&completion, inst, a) else null;
        return .{ .completion = completion, .closing = closing };
    }

    /// Whether every job of `act` is a query, such as a query of a closed run, whose answer
    /// isn't progress of the run.
    fn onlyQueries(act: *const act_pb.WorkflowActivation) bool {
        if (act.jobs.items.len == 0) return false;
        for (act.jobs.items) |job| {
            const v = job.variant orelse return false;
            if (v != .query_workflow) return false;
        }
        return true;
    }

    /// The command of `completion` that closes `inst`'s run, if any, with the workflow ID
    /// copied into `a`: the run is released, and may be evicted, before the completion is sent.
    fn closingCommand(completion: *const done_pb.WorkflowActivationCompletion, inst: *const Instance, a: Allocator) error{OutOfMemory}!?WorkflowCompletionHook.Closing {
        const status = completion.status orelse return null;
        const commands = switch (status) {
            .successful => |s| s.commands.items,
            .failed => return null,
        };
        for (commands) |cmd| {
            const command: WorkflowCompletionHook.Command = switch (cmd.variant orelse continue) {
                .complete_workflow_execution => .completed,
                .fail_workflow_execution => .failed,
                .cancel_workflow_execution => .canceled,
                .continue_as_new_workflow_execution => .continued_as_new,
                else => continue,
            };
            return .{
                .workflow_id = try a.dupe(u8, inst.info.workflow_id),
                .command = command,
                .cron = inst.info.cron_schedule.len > 0,
                .retries = inst.info.retry_policy != null,
            };
        }
        return null;
    }

    const Activated = union(enum) {
        returned: @typeInfo(@TypeOf(Instance.activate)).@"fn".return_type.?,
        /// The watchdog gave up on the code and answered the activation; the code has since
        /// returned, and the run's instance is freed.
        abandoned,
    };

    /// Runs `inst.activate`, watched for deadlocks when `deadlock_timeout` and `sender` are
    /// set. Codecs run before and after this, so they aren't counted.
    fn activateWatched(r: *WorkflowRunner, inst: *Instance, act: *const act_pb.WorkflowActivation, a: Allocator, io: Io, sender: ?Sender) Activated {
        const limit = r.deadlock_timeout orelse return .{ .returned = inst.activate(act, a) };
        var watch: Watch = .{
            .r = r,
            .io = io,
            .limit = limit,
            .run_id = act.run_id,
            .switches = &inst.sched.switches,
            .sdk_work = &inst.sched.sdk_work,
            .sender = sender orelse return .{ .returned = inst.activate(act, a) },
            .query_only = onlyQueries(act),
            .thread = .current(),
        };
        var watchdog = io_tasks.concurrent(io, Watch.run, .{&watch}) catch {
            r.logger.log(.warn, "no concurrent task available for the deadlock watchdog; this workflow activation runs unwatched", &.{.{ .key = "run_id", .value = act.run_id }});
            return .{ .returned = inst.activate(act, a) };
        };
        const result = inst.activate(act, a);
        watch.returned.set(io);
        watchdog.await(io);
        if (!watch.abandoned) return .{ .returned = result };
        // The watchdog took the run out of `runs` and answered for it; nothing else holds the
        // instance now that its code has returned.
        if (watch.orphan) |o| r.destroyRun(o.key, o.value);
        return .abandoned;
    }

    /// One activation's workflow code, as its deadlock watchdog sees it. Lives on the
    /// activation thread's stack; the watchdog uses it until the activation thread has
    /// awaited the watchdog.
    const Watch = struct {
        r: *WorkflowRunner,
        io: Io,
        limit: Io.Duration,
        run_id: []const u8,
        /// The run's `Scheduler.switches`, which advances each time workflow code returns to
        /// the scheduler.
        switches: *const std.atomic.Value(u64),
        /// The run's `Scheduler.sdk_work`, set while the scheduler's thread does SDK work
        /// that isn't workflow code (reading debug info for the stack trace query or a
        /// failure's stack trace).
        sdk_work: *const std.atomic.Value(bool),
        sender: Sender,
        /// The activation only answers queries, so the watchdog's failed answer isn't the
        /// run's progress (`isProgress`).
        query_only: bool = false,
        /// The activation's OS thread, captured on the thread that runs `inst.activate`.
        /// Default `.{}` has no handle, so direct `Watch` tests fall back to charging a quarter
        /// of `limit` per quiet sample.
        thread: ThreadProbe = .{},
        /// Test-only override for probing `thread`.
        probe_hook: ?ProbeHook = null,
        /// Set by the activation thread once workflow code has returned.
        returned: Io.Event = .unset,
        /// Written by the watchdog, read by the activation thread after awaiting it: the
        /// watchdog gave up on the code, and `orphan` is the cache entry it removed from
        /// `runs`, for the activation thread to free once the code has returned.
        abandoned: bool = false,
        orphan: ?std.StringHashMapUnmanaged(CachedRun).KV = null,

        const ProbeHook = struct {
            ctx: *anyopaque,
            probe: *const fn (*anyopaque) ?ThreadProbe.Sample,
        };

        /// Probes the workflow thread's OS scheduling state and cumulative CPU time so the
        /// watchdog can tell a thread the OS has not scheduled (or stopped) from code that
        /// actually burned CPU or voluntarily blocked in the kernel outside `ctx.io()`.
        const ThreadProbe = struct {
            const State = enum { runnable, blocked, stopped };
            const Sample = struct {
                state: State,
                cpu_ns: u64,
            };

            const Handle = if (builtin.os.tag == .linux) struct {
                pthread: std.c.pthread_t,
                tid: std.os.linux.pid_t,
            } else if (builtin.os.tag.isDarwin()) struct {
                port: std.c.mach_port_t,
            } else void;

            handle: ?Handle = null,

            fn current() ThreadProbe {
                if (comptime builtin.os.tag == .linux) {
                    return .{ .handle = .{
                        .pthread = std.c.pthread_self(),
                        .tid = std.os.linux.gettid(),
                    } };
                } else if (comptime builtin.os.tag.isDarwin()) {
                    // pthread_mach_thread_np returns a borrowed port right; never call
                    // mach_port_deallocate on it. The activation thread stays alive until
                    // watchdog.await returns, keeping the port valid for every probe.
                    const port = Darwin.pthread_mach_thread_np(std.c.pthread_self());
                    return if (port == std.c.THREAD.NULL) .{} else .{ .handle = .{ .port = port } };
                } else {
                    return .{};
                }
            }

            fn probe(p: ThreadProbe) ?Sample {
                const h = p.handle orelse return null;
                if (comptime builtin.os.tag == .linux) {
                    return Linux.probe(h.pthread, h.tid);
                } else if (comptime builtin.os.tag.isDarwin()) {
                    return Darwin.probe(h.port);
                } else {
                    return null;
                }
            }

            /// Parses the state byte from a Linux `/proc/self/task/<tid>/stat` record.
            /// `(comm)` may contain spaces and parentheses, so locate the last `')'`.
            fn parseLinuxStat(text: []const u8) ?State {
                const close_paren = std.mem.findScalarLast(u8, text, ')') orelse return null;
                if (close_paren + 2 >= text.len or text[close_paren + 1] != ' ') return null;
                return switch (text[close_paren + 2]) {
                    'R' => .runnable,
                    'S', 'D' => .blocked,
                    'T', 't' => .stopped,
                    else => null,
                };
            }

            /// Classifies a macOS `thread_basic_info` snapshot. `suspend_count > 0` must be
            /// checked before `run_state`, because a suspended thread can keep its prior
            /// `run_state` (such as `TH_STATE_WAITING`).
            fn classifyDarwinState(suspend_count: c_int, run_state: c_int) ?State {
                const th_state_running = 1;
                const th_state_stopped = 2;
                const th_state_waiting = 3;
                const th_state_uninterruptible = 4;
                const th_state_halted = 5;
                if (suspend_count > 0) return .stopped;
                return switch (run_state) {
                    th_state_running => .runnable,
                    th_state_waiting, th_state_uninterruptible => .blocked,
                    th_state_stopped, th_state_halted => .stopped,
                    else => null,
                };
            }

            const Linux = struct {
                extern "c" fn pthread_getcpuclockid(thread: std.c.pthread_t, clock_id: *std.c.clockid_t) c_int;

                fn probe(pthread: std.c.pthread_t, tid: std.os.linux.pid_t) ?Sample {
                    const state = readState(tid) orelse return null;
                    const cpu_ns = readCpuNs(pthread) orelse return null;
                    return .{ .state = state, .cpu_ns = cpu_ns };
                }

                fn readState(tid: std.os.linux.pid_t) ?State {
                    var path_buf: [64]u8 = undefined;
                    const path = std.mem.printSentinel(&path_buf, "/proc/self/task/{d}/stat", .{tid}, 0) catch return null;
                    const fd = open: while (true) {
                        const rc = std.c.open(path.ptr, .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
                        if (rc >= 0) break :open rc;
                        if (std.c.errno(rc) != .INTR) return null;
                    };
                    defer _ = std.c.close(fd);
                    var buf: [512]u8 = undefined;
                    var len: usize = 0;
                    while (len < buf.len) {
                        const n = std.c.read(fd, buf[len..].ptr, buf.len - len);
                        if (n < 0) {
                            if (std.c.errno(n) == .INTR) continue;
                            return null;
                        }
                        if (n == 0) break;
                        len += @intCast(n);
                    }
                    return parseLinuxStat(buf[0..len]);
                }

                fn readCpuNs(pthread: std.c.pthread_t) ?u64 {
                    var clock_id: std.c.clockid_t = undefined;
                    if (pthread_getcpuclockid(pthread, &clock_id) != 0) return null;
                    var ts: std.c.timespec = undefined;
                    if (std.c.clock_gettime(clock_id, &ts) != 0) return null;
                    if (ts.sec < 0 or ts.nsec < 0) return null;
                    return (@as(u64, @intCast(ts.sec)) *| std.time.ns_per_s) +| @as(u64, @intCast(ts.nsec));
                }
            };

            const Darwin = struct {
                extern "c" fn pthread_mach_thread_np(std.c.pthread_t) std.c.mach_port_t;

                fn probe(port: std.c.mach_port_t) ?Sample {
                    var info: std.c.thread_basic_info = undefined;
                    var count: std.c.mach_msg_type_number_t = std.c.THREAD.BASIC.INFO_COUNT;
                    if (std.c.thread_info(port, std.c.THREAD.BASIC.INFO, @ptrCast(&info), &count) != 0) return null;
                    if (count < std.c.THREAD.BASIC.INFO_COUNT) return null;
                    const state = classifyDarwinState(info.suspend_count, info.run_state) orelse return null;
                    if (info.user_time.seconds < 0 or info.user_time.microseconds < 0 or
                        info.system_time.seconds < 0 or info.system_time.microseconds < 0) return null;
                    const user_ns: u64 = (@as(u64, @intCast(info.user_time.seconds)) *| std.time.ns_per_s) +|
                        (@as(u64, @intCast(info.user_time.microseconds)) *| std.time.ns_per_us);
                    const sys_ns: u64 = (@as(u64, @intCast(info.system_time.seconds)) *| std.time.ns_per_s) +|
                        (@as(u64, @intCast(info.system_time.microseconds)) *| std.time.ns_per_us);
                    return .{ .state = state, .cpu_ns = user_ns +| sys_ns };
                }
            };
        };

        fn probeThread(w: *const Watch) ?ThreadProbe.Sample {
            if (w.probe_hook) |h| return h.probe(h.ctx);
            return w.thread.probe();
        }

        /// Samples `switches` every quarter of the limit. On a quiet sample (`switches`
        /// unchanged and `sdk_work` clear), probes the workflow thread's scheduling state and
        /// cumulative CPU time: while the thread is runnable or stopped, charges
        /// `min(delta_cpu_ns, tick_ns)`, so a thread starved of CPU (or throttled to small
        /// slices while the watchdog runs on time) is not abandoned before consuming `limit` of
        /// CPU time; while the thread is voluntarily blocked in the kernel (mutex, futex,
        /// socket, sleep) or OS probing is unavailable, charges `tick_ns` (`limit / 4`). Every
        /// quiet sample charges at most `tick_ns` with saturating arithmetic, so a host stall
        /// delaying the watchdog counts as at most one quarter of the limit however long it
        /// lasted. A sample that finds `switches` changed or `sdk_work` set resets `charged_ns`
        /// and refreshes the CPU baseline so prior-stretch or SDK-work CPU time is not charged
        /// to the next stretch.
        fn run(w: *Watch) void {
            if (w.returned.isSet()) return;
            const io = w.io;
            const tick_ns: i96 = @max(@divTrunc(w.limit.nanoseconds, 4), 1);
            const tick: Io.Clock.Duration = .{ .raw = .fromNanoseconds(tick_ns), .clock = .awake };
            var seen = w.switches.load(.acquire);
            var charged_ns: i96 = 0;
            var cpu_seen: ?u64 = if (w.probeThread()) |s| s.cpu_ns else null;
            while (true) {
                if (w.returned.waitTimeout(io, .{ .duration = tick })) |_| {
                    return;
                } else |err| switch (err) {
                    error.Timeout => {},
                    error.Canceled => return,
                }
                const switches = w.switches.load(.acquire);
                if (switches != seen or w.sdk_work.load(.acquire)) {
                    seen = switches;
                    charged_ns = 0;
                    cpu_seen = if (w.probeThread()) |s| s.cpu_ns else null;
                    continue;
                }
                const charge: i96 = if (w.probeThread()) |sample| blk: {
                    const prev = cpu_seen;
                    cpu_seen = sample.cpu_ns;
                    break :blk switch (sample.state) {
                        .blocked => tick_ns,
                        .runnable, .stopped => if (prev) |p|
                            @min(@as(i96, sample.cpu_ns -| p), tick_ns)
                        else
                            0,
                    };
                } else blk: {
                    cpu_seen = null;
                    break :blk tick_ns;
                };
                charged_ns = charged_ns +| charge;
                if (charged_ns < w.limit.nanoseconds) continue;
                // Returned between the timeout and now: it ran under the limit, or so close
                // to it that answering normally is as right.
                if (w.returned.isSet()) return;
                w.r.abandon(w);
                return;
            }
        }
    };

    /// Gives up on a stuck activation: takes its run out of `runs` (so the core's eviction and
    /// a later replay of the run don't wait for it), logs, and sends the deadlock failure.
    fn abandon(r: *WorkflowRunner, w: *Watch) void {
        const io = w.io;
        w.abandoned = true;
        {
            r.mutex.lockUncancelable(io);
            defer r.mutex.unlock(io);
            w.orphan = r.runs.fetchRemove(w.run_id);
        }
        const workflow_id = if (w.orphan) |o| o.value.workflow_id else "";
        const workflow_type = if (w.orphan) |o| o.value.workflow_type else "";
        var arena_state: std.heap.ArenaAllocator = .init(r.gpa);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        var fallback_buf: [fallback_buffer_size]u8 = undefined;
        var limit_buf: [64]u8 = undefined;
        const limit = std.mem.print(&limit_buf, "{f}", .{w.limit}) catch unreachable;
        const message = deadlockMessage(a, workflow_type, limit) catch deadlock_fallback_message;
        // A dynamic workflow runs whatever type a client names, so the logged text escapes it,
        // and falls back to the constant text, not `message`, which holds the type as it is.
        const logged = deadlockText(a, "{f}", log_mod.escaped(workflow_type), limit) catch deadlock_fallback_message;
        r.logger.log(.err, logged, &.{
            .{ .key = "workflow_id", .value = workflow_id },
            .{ .key = "run_id", .value = w.run_id },
            .{ .key = "workflow_type", .value = workflow_type },
            .{ .key = "deadlock_detection_timeout", .value = limit },
        });
        var response = r.deadlockResponse(a, w.run_id, message) catch fallbackCompletion(w.run_id, "OutOfMemory", &fallback_buf);
        // A failed answer: progress unless the activation only answers queries.
        switch (response) {
            .completion => |*c| c.progress = !w.query_only,
            else => {},
        }
        w.sender.send(w.sender.ctx, w.run_id, response);
    }

    /// The deadlock message when the one naming the workflow type cannot be allocated.
    const deadlock_fallback_message = "workflow code ran longer than worker.Options.deadlock_detection_timeout without returning to the workflow scheduler";

    /// The failure message of a deadlocked task, naming `workflow_type` as it is.
    fn deadlockMessage(a: Allocator, workflow_type: []const u8, limit: []const u8) error{OutOfMemory}![]const u8 {
        return deadlockText(a, "{s}", workflow_type, limit);
    }

    /// The deadlock message with `workflow_type` written with `spec`: `{s}` for the failure,
    /// `{f}` with `log_mod.escaped` for the log record.
    fn deadlockText(a: Allocator, comptime spec: []const u8, workflow_type: anytype, limit: []const u8) error{OutOfMemory}![]const u8 {
        return a.print("potential deadlock: workflow code of type \"" ++ spec ++ "\" ran longer than worker.Options.deadlock_detection_timeout ({s}) without returning to the workflow scheduler; look for a loop that never waits, or a call that blocks outside the workflow's std.Io. The workflow task fails and the run replays from history on its next attempt", .{ workflow_type, limit });
    }

    fn deadlockResponse(r: *WorkflowRunner, a: Allocator, run_id: []const u8, message: []const u8) error{OutOfMemory}!Response {
        var completion: done_pb.WorkflowActivationCompletion = .{ .run_id = run_id, .status = .{ .failed = .{
            .failure = try failure_mod.application(a, .{ .message = message, .type = deadlock_failure_type }),
        } } };
        if (r.encode_failure_attributes) try failure_mod.encodeAttributes(done_pb.WorkflowActivationCompletion, &completion, a);
        var encoded: Io.Writer.Allocating = .init(a);
        completion.encode(&encoded.writer, a) catch return error.OutOfMemory;
        return .{ .completion = .{ .bytes = encoded.written() } };
    }

    /// `failure.encodeAttributes` for the completion, except query answers: they never reach
    /// history, and the server reports a failed query's message to the caller as its gRPC
    /// status message (`QueryOptions.failure_message`), which no codec decodes.
    fn encodeCompletionAttributes(completion: *done_pb.WorkflowActivationCompletion, a: Allocator) error{OutOfMemory}!void {
        const status = if (completion.status) |*s| s else return;
        switch (status.*) {
            .successful => |*success| {
                const commands = try a.dupe(proto.coresdk.workflow_commands.WorkflowCommand, success.commands.items);
                for (commands) |*cmd| {
                    if (cmd.variant) |v| if (v == .respond_to_query) continue;
                    try failure_mod.encodeAttributes(@TypeOf(cmd.*), cmd, a);
                }
                success.commands = .fromOwnedSlice(commands);
            },
            else => try failure_mod.encodeAttributes(done_pb.WorkflowActivationCompletion, completion, a),
        }
    }

    /// Marks a cached run busy and returns its instance; null if it isn't cached.
    fn acquire(r: *WorkflowRunner, run_id: []const u8, io: Io) error{RunBusy}!?*Instance {
        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        const run = r.runs.getPtr(run_id) orelse return null;
        if (run.busy) return error.RunBusy;
        run.busy = true;
        return run.inst;
    }

    fn release(r: *WorkflowRunner, run_id: []const u8, io: Io) void {
        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        if (r.runs.getPtr(run_id)) |run| run.busy = false;
    }

    /// Creates an instance for a new run and caches it, busy. The instance is created outside
    /// the lock.
    /// `start_header` is the run's start header, decoded by the codecs; the instance extracts
    /// the propagated values from it.
    fn insert(r: *WorkflowRunner, run_id: []const u8, init: act_pb.InitializeWorkflow, start_header: converter.Header, entry: workflow.Registered, io: Io) error{ OutOfMemory, RunBusy }!*Instance {
        const inst = try Instance.create(r.gpa, entry, .{
            .task_queue = r.task_queue,
            .namespace = r.namespace,
            .stack_size = r.stack_size,
            .memory_limit = r.memory_limit,
            .failure_stack_traces = r.failure_stack_traces,
            .task_failure_errors = r.task_failure_errors,
            .failure_converter = r.failure_converter,
            .logger = r.logger,
            .log_during_replay = r.log_during_replay,
            .propagators = r.propagators,
            .interceptors = r.interceptors,
            .metrics = r.metrics,
            .metrics_during_replay = r.metrics_during_replay,
            .send_versioning_behavior = r.send_versioning_behavior,
            .start_header = start_header,
        });
        errdefer inst.destroy();
        const key = try r.gpa.dupe(u8, run_id);
        errdefer r.gpa.free(key);
        const workflow_id = try r.gpa.dupe(u8, init.workflow_id);
        errdefer r.gpa.free(workflow_id);
        const workflow_type = try r.gpa.dupe(u8, init.workflow_type);
        errdefer r.gpa.free(workflow_type);

        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        const gop = try r.runs.getOrPut(r.gpa, key);
        // Another activation of the same run got here first.
        if (gop.found_existing) return error.RunBusy;
        gop.value_ptr.* = .{ .inst = inst, .busy = true, .workflow_id = workflow_id, .workflow_type = workflow_type };
        return inst;
    }

    fn busyFailure(r: *const WorkflowRunner, a: Allocator, run_id: []const u8) !done_pb.WorkflowActivationCompletion {
        return taskFailure(r.sdkLog(), a, run_id, try a.print("workflow run {s} received an activation while another was still being processed; the core must send one at a time", .{run_id}));
    }

    /// Logs an eviction at a level that fits its reason: error for what needs a code or
    /// operator fix, debug for routine cache traffic.
    fn logEviction(r: *WorkflowRunner, run_id: []const u8, run: ?CachedRun, job: act_pb.RemoveFromCache) void {
        const level: log_mod.Level, const message: []const u8 = switch (job.reason) {
            .NONDETERMINISM => .{ .err, "workflow run evicted: its code produced commands that don't match its history (nondeterminism); the workflow task fails and is retried until the code matches" },
            .FATAL => .{ .err, "workflow run evicted after a fatal error in the core" },
            .PAGINATION_OR_HISTORY_FETCH => .{ .warn, "workflow run evicted: fetching its history failed" },
            else => .{ .debug, "workflow run evicted from the cache" },
        };
        var reason_buf: [16]u8 = undefined;
        const reason = std.enums.tagName(act_pb.RemoveFromCache.EvictionReason, job.reason) orelse
            std.mem.print(&reason_buf, "{d}", .{@backingInt(job.reason)}) catch unreachable;
        var fields: [5]log_mod.Field = .{
            .{ .key = "run_id", .value = run_id },
            .{ .key = "reason", .value = reason },
            .{ .key = "message", .value = job.message },
            undefined,
            undefined,
        };
        var n: usize = 3;
        if (run) |c| {
            fields[3] = .{ .key = "workflow_id", .value = c.workflow_id };
            fields[4] = .{ .key = "workflow_type", .value = c.workflow_type };
            n = 5;
        }
        r.logger.log(level, message, fields[0..n]);
    }
};

/// Activation jobs have no header fields to encode.
fn noHeaderCodecFields(_: *const Instance, _: *const act_pb.WorkflowActivationJob) []const []const u8 {
    return &.{};
}

/// The codec context of an activation job that resolves an activity, a child workflow or a
/// Nexus operation: that call's, as the payload hooks get it. Null for every other job.
fn jobCodecContext(inst: *const Instance, job: *const act_pb.WorkflowActivationJob) ?*const converter.Context {
    const variant = job.variant orelse return null;
    return switch (variant) {
        .resolve_activity => |j| inst.activityCodecContext(j.seq),
        .resolve_child_workflow_execution_start => |j| inst.childCodecContext(j.seq),
        .resolve_child_workflow_execution => |j| inst.childCodecContext(j.seq),
        .resolve_nexus_operation_start => |j| inst.nexusCodecContext(j.seq),
        .resolve_nexus_operation => |j| inst.nexusCodecContext(j.seq),
        else => null,
    };
}

/// The codec context of a command that schedules an activity, local activity or Nexus
/// operation or starts a child workflow: that call's, as its payload hooks got it. For a
/// signal to another workflow, the target's: its workflow ID, and the type when the sender
/// knows it (a child's, or the run's own for a signal to its own workflow ID), as the
/// receiving worker decodes the signal. For the run's closing command and an update's response, the
/// propagated Nexus context they are converted with, when there is one. Null for every
/// other command.
fn commandCodecContext(inst: *const Instance, cmd: *const proto.coresdk.workflow_commands.WorkflowCommand) ?*const converter.Context {
    const variant = cmd.variant orelse return null;
    return switch (variant) {
        .schedule_activity => |c| inst.activityCodecContext(c.seq),
        .schedule_local_activity => |c| inst.activityCodecContext(c.seq),
        .start_child_workflow_execution => |c| inst.childCodecContext(c.seq),
        .schedule_nexus_operation => |c| inst.nexusCodecContext(c.seq),
        .signal_external_workflow_execution => |c| inst.signalExternalCodecContext(c.seq),
        .complete_workflow_execution, .fail_workflow_execution => inst.resultCodecContext(),
        .update_response => |c| inst.updateResponseCodecContext(c.protocol_instance_id),
        else => null,
    };
}

/// The codec context of a cached run: its identity and the values `ctx.propagated()` returns.
fn runCodecContext(namespace: []const u8, inst: *const Instance) converter.Context {
    return .{ .values = &inst.propagated, .namespace = namespace, .workflow_id = inst.info.workflow_id, .workflow_type = inst.info.workflow_type };
}

/// The task failure for an activation whose payloads the codecs could not decode or external
/// storage could not retrieve. The task fails and is retried; the workflow never sees
/// undecoded or unresolved payloads.
fn decodeFailure(sdk_log: log_mod.Logger, a: Allocator, run_id: []const u8, err: converter.StoredPayloadsError) !done_pb.WorkflowActivationCompletion {
    if (err == error.StorageFailed) return storageTaskFailure(sdk_log, a, run_id, "retrieving the workflow activation's payloads from external storage failed: StorageFailed");
    return taskFailure(sdk_log, a, run_id, try a.print("decoding the workflow activation's payloads with the client's codecs failed: {t}", .{err}));
}

fn storageTaskFailure(sdk_log: log_mod.Logger, a: Allocator, run_id: []const u8, message: []const u8) !done_pb.WorkflowActivationCompletion {
    sdk_log.print(.warn, "failing workflow task: {f}", .{log_mod.escaped(message)});
    return .{ .run_id = run_id, .status = .{ .failed = .{
        .failure = try failure_mod.application(a, .{ .message = message, .type = payload_pass.failure_type }),
        .force_cause = .WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE,
    } } };
}

fn taskFailure(sdk_log: log_mod.Logger, a: Allocator, run_id: []const u8, message: []const u8) !done_pb.WorkflowActivationCompletion {
    sdk_log.print(.warn, "failing workflow task: {f}", .{log_mod.escaped(message)});
    return .{ .run_id = run_id, .status = .{ .failed = .{ .failure = try failure_mod.application(a, .{ .message = message }) } } };
}

// ---------------------------------------------------------------- activities

/// A core worker that `run` polls for activities, and its task queue.
const ActivityCore = struct { core: bridge.Worker, task_queue: []const u8 };

/// Polls `core` for activity tasks and feeds them to `runner` through a queue of its own,
/// whose attempts reach `core` and the client through a `CoreLink`. Returns once the core is
/// shut down and every task it polled has been completed.
fn activityLoop(w: *Worker, runner: *ActivityRunner, core: bridge.Worker, task_queue: []const u8) void {
    var to_core: CoreLink = .{ .core = core, .client = w.client, .io = w.io };
    var queue = runner.queue(task_queue, to_core.link());
    defer queue.drain();
    var message: ?[]u8 = null;
    defer if (message) |m| w.gpa.free(m);
    var gpa_refused = false;
    while (true) {
        const polled = w.pollCore(core, bridge.Worker.pollActivityTask, &message, &gpa_refused) catch |err| {
            w.pollFailed(.activity, task_queue, err, message);
            continue;
        } orelse break;
        queue.receive(polledTask(polled));
    }
}

/// The activity runner's link to a core worker and the client: completions and heartbeats go
/// to the core, and the question whether a paused or reset attempt was canceled to the server.
const CoreLink = struct {
    core: bridge.Worker,
    client: *client_mod.Client,
    io: Io,

    fn link(l: *CoreLink) ActivityRunner.Link {
        return .{ .ptr = l, .vtable = &.{ .complete = complete, .heartbeat = heartbeat, .cancelRequested = cancelRequested } };
    }

    fn complete(ptr: *anyopaque, gpa: Allocator, completion: []const u8, rejection: ?*?[]u8) ActivityRunner.Link.CompleteError!void {
        const l: *CoreLink = @ptrCast(@alignCast(ptr));
        return l.core.completeActivityTask(gpa, l.io, completion, rejection);
    }

    fn heartbeat(ptr: *anyopaque, gpa: Allocator, encoded: []const u8, failure: ?*?[]u8) error{HeartbeatFailed}!void {
        const l: *CoreLink = @ptrCast(@alignCast(ptr));
        return l.core.recordActivityHeartbeat(gpa, encoded, failure);
    }

    fn cancelRequested(ptr: *anyopaque, arena: Allocator, task_token: []const u8, details: []const converter.Payload, context: *const converter.Context) interceptor.ClientError!bool {
        const l: *CoreLink = @ptrCast(@alignCast(ptr));
        return (try l.client.recordWorkerHeartbeat(arena, task_token, details, context)).cancel_requested;
    }
};

/// A polled activity task as the runner takes it: the core's byte array, freed once.
fn polledTask(polled: bridge.Worker.Polled) ActivityRunner.Task {
    return .{ .bytes = polled.bytes(), .owner = .{ @intFromPtr(polled.array), @intFromPtr(polled.runtime) }, .release = releasePolled };
}

fn releasePolled(owner: [2]usize) void {
    const polled: bridge.Worker.Polled = .{ .array = @ptrFromInt(owner[0]), .runtime = @ptrFromInt(owner[1]) };
    polled.deinit();
}

// ---------------------------------------------------------------- Nexus

const nexus_pb = proto.coresdk.nexus;

/// Polls the core's Nexus tasks: each request runs on a task of its own, and a cancel from
/// the core reaches its request's handler as `std.Io` cancellation. The core's Nexus slots
/// bound how many run at once.
fn nexusLoop(w: *Worker, core: bridge.Worker) void {
    var group: Io.Group = .init;
    var running: RunningNexusRequests = .{};
    defer running.map.deinit(w.gpa);
    var message: ?[]u8 = null;
    defer if (message) |m| w.gpa.free(m);
    var gpa_refused = false;
    while (true) {
        const polled = w.pollCore(core, bridge.Worker.pollNexusTask, &message, &gpa_refused) catch |err| {
            w.pollFailed(.nexus, w.task_queue, err, message);
            continue;
        } orelse break;
        const req = receiveNexusTask(w, core, &running, polled) orelse continue;
        // Never handled on this thread: the core's cancel for a request arrives in a later
        // poll, so a handler waiting for it here would wait forever.
        group.concurrent(w.io, superviseNexusRequest, .{ w, core, &running, req }) catch {
            req.outcome = .{ .failed = no_thread_for_nexus_request };
            finishNexusRequest(w, core, &running, req);
        };
    }
    group.await(w.io) catch {
        // Group.await still joins every member on cancel
    };
}

const no_thread_for_nexus_request: nexus.HandlerError = .{
    .type = .resource_exhausted,
    .message = "the worker's Io has no thread free to handle the Nexus request",
    .retry = .retryable,
};

/// The Nexus requests a worker is handling, by task token, so the poll loop can deliver the
/// core's cancels to them. The poll loop adds requests; each request's supervisor removes and
/// frees its own. A request is only touched by the poll loop while holding `mutex` and finding
/// it in `map`.
const RunningNexusRequests = struct {
    mutex: Io.Mutex = .init,
    /// Keys are the requests' task tokens, owned by the requests.
    map: std.StringHashMapUnmanaged(*NexusRequest) = .empty,
};

/// One Nexus request, from its task until its completion has been sent. Everything it holds
/// lives in `arena` or `polled`, which the handler's context borrows.
const NexusRequest = struct {
    /// w.gpa with cancels blocked around each call; backs arena.
    task_gpa: CancelBlockingAllocator,
    arena: std.heap.ArenaAllocator,
    polled: bridge.Worker.Polled,
    task_token: []const u8 = &.{},
    request: proto.temporal.api.nexus.v1.Request = .{},
    endpoint: []const u8 = "",
    deadline: ?Io.Timestamp = null,
    ctx: nexus.Context,
    outcome: NexusOutcome = .{ .failed = .{ .type = .internal, .message = "the Nexus request was never handled" } },
    /// Set when the handler returns or a cancel arrives; wakes the supervisor.
    wake: Io.Event = .unset,

    fn destroy(req: *NexusRequest, gpa: Allocator) void {
        req.arena.deinit();
        req.polled.deinit();
        gpa.destroy(req);
    }
};

/// What handling a request came to: a handler's result, or a handler error from before any
/// handler ran (no such service or operation, a request of neither kind).
const NexusOutcome = union(enum) {
    start: nexus.StartResult,
    cancel: nexus.CancelResult,
    failed: nexus.HandlerError,
};

/// A Nexus task's token and kind, read from its bytes without decoding or allocating.
/// Borrows `bytes`.
const NexusTaskHead = struct {
    token: []const u8,
    kind: union(enum) { task, cancel: nexus_pb.NexusTaskCancelReason },

    /// Null without a token or a variant, or for malformed bytes.
    fn read(bytes: []const u8) ?NexusTaskHead {
        if (bytesField(bytes, 1)) |task| {
            const token = bytesField(task, 1) orelse return null;
            return if (token.len > 0) .{ .token = token, .kind = .task } else null;
        }
        // A cancel with reason TIMED_OUT (0) has only its token on the wire.
        const cancel = bytesField(bytes, 2) orelse return null;
        const token = bytesField(cancel, 1) orelse return null;
        if (token.len == 0) return null;
        const reason = varintField(cancel, 2) orelse 0;
        return .{ .token = token, .kind = .{ .cancel = @fromBackingInt(@as(i32, @bitCast(@as(u32, @truncate(reason))))) } };
    }
};

/// Delivers a cancel from the core to the request it names, if it is still running.
/// Allocates nothing, so a cancel reaches its handler however short of memory the worker is.
fn deliverNexusCancel(w: *Worker, running: *RunningNexusRequests, token: []const u8, reason: nexus_pb.NexusTaskCancelReason) void {
    running.mutex.lockUncancelable(w.io);
    defer running.mutex.unlock(w.io);
    // A request that already finished has nothing to cancel.
    const target = running.map.get(token) orelse return;
    const r: nexus.CancelReason = switch (reason) {
        .WORKER_SHUTDOWN => .worker_shutdown,
        else => .timed_out,
    };
    if (target.ctx.setCancelReason(r)) target.wake.set(w.io);
}

/// Completes the Nexus task `token` as failed with `e`, without the heap: the likeliest reason
/// to need this is running out of memory. A token too long for the stack buffer falls back to
/// `dropNexusTask`. `token` must stay valid during the call.
fn failNexusTask(w: *Worker, core: bridge.Worker, token: []const u8, e: nexus.HandlerError, logger: log_mod.Logger) void {
    var buffer: [wire.failed_completion_buffer_len]u8 = undefined;
    const completion = wire.encodeFailedCompletion(&buffer, token, e) orelse return dropNexusTask(w, core, token, logger);
    completeNexusTask(w, core, completion, logger);
}

/// Takes a polled Nexus task. Returns a new request for a server request, tracked in `running`
/// so the core's cancels reach it; delivers a cancel from the core to its request and returns
/// null. A request that can't be decoded or tracked is failed and never runs.
fn receiveNexusTask(w: *Worker, core: bridge.Worker, running: *RunningNexusRequests, polled: bridge.Worker.Polled) ?*NexusRequest {
    const sink_logger: log_mod.Logger = .{ .sink = w.logSink() };
    // `head.token` borrows `polled`: every failure below that uses it comes before the free.
    const head = NexusTaskHead.read(polled.bytes()) orelse {
        w.logger().print(.err, "a Nexus task on task queue {f} with no task token; it can't be completed", .{log_mod.escaped(w.task_queue)});
        polled.deinit();
        return null;
    };
    switch (head.kind) {
        .cancel => |reason| {
            deliverNexusCancel(w, running, head.token, reason);
            polled.deinit();
            return null;
        },
        .task => {},
    }
    const req = w.gpa.create(NexusRequest) catch {
        w.logger().print(.err, "out of memory receiving a Nexus task on task queue {f}; failing the request as retryable", .{log_mod.escaped(w.task_queue)});
        failNexusTask(w, core, head.token, .{ .type = .internal, .retry = .retryable, .message = "the worker ran out of memory receiving the Nexus request" }, sink_logger);
        polled.deinit();
        return null;
    };
    req.* = .{
        .task_gpa = .{ .io = w.io, .backing = w.gpa },
        .arena = undefined,
        .polled = polled,
        .ctx = .{
            .arena = undefined,
            .io_ = w.io,
            .info_ = .{ .service = "", .operation = "", .namespace = w.client.namespace },
            .logger_ = sink_logger,
            .client_ = w.client,
            .codecs = w.client.codecs,
            .external_storage = w.client.external_storage,
            .failure_converter = w.client.failure_converter,
        },
    };
    req.arena = .init(req.task_gpa.allocator());
    var keep = false;
    defer if (!keep) req.destroy(w.gpa);

    var reader: Io.Reader = .fixed(polled.bytes());
    const task = nexus_pb.NexusTask.decode(&reader, req.arena.allocator()) catch |err| {
        failUndecodableNexusTask(w, core, polled.bytes(), err);
        return null;
    };
    const request_task = if (task.variant) |v| switch (v) {
        .task => |t| t,
        .cancel_task => null,
    } else null;
    const polled_task = request_task orelse {
        w.logger().print(.err, "a Nexus task on task queue {f} read as a request decoded as something else; failing it as a bad request", .{log_mod.escaped(w.task_queue)});
        failNexusTask(w, core, head.token, .{ .type = .bad_request, .retry = .non_retryable, .message = "the worker couldn't decode the Nexus request: it holds no request" }, sink_logger);
        return null;
    };
    req.task_token = polled_task.task_token;
    req.request = polled_task.request orelse .{};
    req.endpoint = if (task.endpoint.len > 0) task.endpoint else req.request.endpoint;
    req.deadline = proto_time.timestampFromProto(task.request_deadline);
    // Named here, before anything can fail the request, so every failure's log names
    // them; without memory for the fields it logs to the worker's sink without them.
    const info = &req.ctx.info_;
    if (req.request.variant) |v| switch (v) {
        .start_operation => |s| info.* = .{ .service = s.service, .operation = s.operation, .namespace = w.client.namespace },
        .cancel_operation => |c| info.* = .{ .service = c.service, .operation = c.operation, .namespace = w.client.namespace },
    };
    req.ctx.logger_ = sink_logger.with(req.arena.allocator(), .{
        .NexusService = info.service,
        .NexusOperation = info.operation,
        .NexusEndpoint = req.endpoint,
        .TaskQueue = w.task_queue,
    }) catch sink_logger;
    const tracked = tracked: {
        running.mutex.lockUncancelable(w.io);
        defer running.mutex.unlock(w.io);
        running.map.put(w.gpa, req.task_token, req) catch break :tracked false;
        break :tracked true;
    };
    if (tracked) {
        keep = true;
        return req;
    }
    // Untracked, the request couldn't be reached by a cancel from the core or the worker's
    // shutdown, so it doesn't run at all.
    w.logger().print(.err, "out of memory tracking a Nexus request on task queue {f} for cancellation; failing it as retryable", .{log_mod.escaped(w.task_queue)});
    failNexusTask(w, core, head.token, .{ .type = .internal, .retry = .retryable, .message = "the worker ran out of memory tracking the Nexus request for cancellation" }, req.ctx.logger_);
    return null;
}

/// Fails a request whose task doesn't decode, so the core doesn't wait for it forever: its
/// task token is read from the raw bytes (the token is field 1 of the poll response, itself
/// field 1 of the task). A malformed task (for example a header that isn't UTF-8) fails as a
/// non-retryable bad request; one that ran out of memory decoding fails as a retryable
/// internal error, so the caller retries it. Uses no heap, since it may run out of memory.
fn failUndecodableNexusTask(w: *Worker, core: bridge.Worker, bytes: []const u8, err: anyerror) void {
    const token = if (runId(bytes)) |response| runId(response) else null;
    const t = token orelse return w.logger().print(.err, "decoding a Nexus task on task queue {f} failed: {t}; it has no task token to complete it with", .{ log_mod.escaped(w.task_queue), err });
    if (err == error.OutOfMemory)
        w.logger().print(.err, "out of memory decoding a Nexus task on task queue {f}; failing the request as retryable", .{log_mod.escaped(w.task_queue)})
    else
        w.logger().print(.warn, "decoding a Nexus task on task queue {f} failed: {t}; failing the request as a bad request", .{ log_mod.escaped(w.task_queue), err });
    var message_buf: [512]u8 = undefined;
    const e = undecodableNexusError(err, w.task_queue, &message_buf);
    failNexusTask(w, core, t, e, .{ .sink = w.logSink() });
}

/// The handler error a Nexus task that failed to decode with `err` is failed with: retryable
/// for running out of memory, a non-retryable bad request otherwise. Its message is formatted
/// into `message_buf`, or left without the task queue when that doesn't fit.
fn undecodableNexusError(err: anyerror, task_queue: []const u8, message_buf: []u8) nexus.HandlerError {
    if (err == error.OutOfMemory) return .{
        .type = .internal,
        .retry = .retryable,
        .message = std.mem.print(message_buf, "the worker on task queue {s} ran out of memory decoding the Nexus request", .{task_queue}) catch
            "the worker ran out of memory decoding the Nexus request",
    };
    return .{
        .type = .bad_request,
        .retry = .non_retryable,
        .message = std.mem.print(message_buf, "the worker on task queue {s} couldn't decode the Nexus request: {t}", .{ task_queue, err }) catch
            "the worker couldn't decode the Nexus request",
    };
}

/// Runs a request's handler on a task of its own, waits for it to return or for a cancel,
/// cancels the task through its `std.Io` on a cancel, and sends the completion. Sending
/// happens here, not on the handler's task, so a late cancel can't interrupt it. Without a
/// thread for the handler the request fails as `resource_exhausted`, which the server
/// retries: run here, the handler couldn't be canceled.
fn superviseNexusRequest(w: *Worker, core: bridge.Worker, running: *RunningNexusRequests, req: *NexusRequest) void {
    if (io_tasks.concurrent(w.io, runNexusRequest, .{ w, req })) |started| {
        var task = started;
        req.wake.waitUncancelable(w.io);
        if (req.ctx.cancelReason() != null) task.cancel(w.io) else task.await(w.io);
    } else |_| req.outcome = .{ .failed = no_thread_for_nexus_request };
    finishNexusRequest(w, core, running, req);
}

/// Sends the completion of `req.outcome`, then forgets and frees the request.
fn finishNexusRequest(w: *Worker, core: bridge.Worker, running: *RunningNexusRequests, req: *NexusRequest) void {
    completeNexusRequest(w, core, req, req.outcome);
    running.mutex.lockUncancelable(w.io);
    _ = running.map.remove(req.task_token);
    running.mutex.unlock(w.io);
    req.destroy(w.gpa);
}

/// Runs the request into `req.outcome`. The outcome is stored rather than returned: its
/// alignment (16, from `Io.Duration`) is more than `std.Io.Threaded` futures place results at,
/// which overruns their allocation.
fn runNexusRequest(w: *Worker, req: *NexusRequest) void {
    defer req.wake.set(w.io);
    req.outcome = handleNexusRequest(w, req);
}

/// Builds the request's context, asks the worker's interceptors for the request's own, and
/// calls the operation's handler through them.
fn handleNexusRequest(w: *Worker, req: *NexusRequest) NexusOutcome {
    const a = req.arena.allocator();
    const ctx = &req.ctx;
    // The context already exists: a cancel may have set its reason.
    ctx.arena = a;
    const r = &req.request;
    const variant = r.variant orelse return .{ .failed = .{
        .type = .bad_request,
        .message = "the Nexus request is neither a start nor a cancel of an operation",
        .retry = .non_retryable,
    } };
    const service, const operation = switch (variant) {
        .start_operation => |s| .{ s.service, s.operation },
        .cancel_operation => |c| .{ c.service, c.operation },
    };
    const oom: NexusOutcome = .{ .failed = .{ .type = .internal, .message = "the worker ran out of memory handling the Nexus request" } };
    ctx.info_ = .{
        .service = service,
        .operation = operation,
        .headers = nexusHeaders(a, r.header.items) catch return oom,
        .endpoint = req.endpoint,
        .namespace = w.client.namespace,
        .task_queue = w.task_queue,
        .request_deadline = req.deadline,
    };
    ctx.metrics_ = w.client.metrics().with(.{
        .namespace = w.client.namespace,
        .task_queue = w.task_queue,
        .nexus_endpoint = req.endpoint,
        .nexus_service = service,
        .nexus_operation = operation,
    }) catch |err| switch (err) {
        error.OutOfMemory => return oom,
        // The client's handler refuses strings that are not UTF-8, which the server doesn't
        // send.
        error.InvalidArgument => return .{ .failed = .{ .type = .bad_request, .message = "the Nexus request's endpoint, service or operation name is not valid UTF-8", .retry = .non_retryable } },
    };
    defer {
        ctx.metrics_.deinit();
        ctx.metrics_ = .noop;
    }
    if (variant == .start_operation) {
        const s = &variant.start_operation;
        ctx.info_.request_id = s.request_id;
        ctx.info_.callback_url = s.callback;
        ctx.info_.callback_headers = nexusHeaders(a, s.callback_header.items) catch return oom;
        var links: std.ArrayList(nexus.Link) = .empty;
        for (s.links.items) |link| {
            var why: []const u8 = "";
            const converted = wire.fromNexusLink(a, link, &why) catch |err| switch (err) {
                error.OutOfMemory => return oom,
                error.InvalidLink => {
                    ctx.logger_.warn("Dropping a link of the Nexus request that doesn't parse", .{ .Url = link.url, .Type = link.type, .Reason = why });
                    continue;
                },
            };
            links.append(a, converted) catch return oom;
        }
        ctx.info_.links = links.items;
    }
    // Read from the request as it arrived, before an inbound interceptor can change its headers.
    ctx.propagated_ = .init(a);
    if (w.client.propagators.len > 0) if (ctx.info_.header(propagation.nexus_header_name)) |value|
        propagation.extractNexusHeader(w.client.propagators, a, value, &ctx.propagated_) catch return oom;
    var inbound: std.ArrayList(interceptor.NexusOperationInbound) = .empty;
    var outbound: std.ArrayList(interceptor.NexusOperationOutbound) = .empty;
    for (w.interceptors) |wi| {
        const request = wi.interceptNexusOperation(ctx) catch return oom;
        if (request.inbound) |i| inbound.append(a, i) catch return oom;
        if (request.outbound) |o| outbound.append(a, o) catch return oom;
    }
    ctx.outbound = outbound.items;
    var call: NexusCall = .{ .w = w, .ctx = ctx };
    const next: interceptor.NexusOperationInbound.Next = .{ .chain = inbound.items, .root = .{ .ptr = &call, .vtable = &NexusCall.vtable } };
    switch (variant) {
        .start_operation => |s| return .{ .start = next.startOperation(.{
            .service = service,
            .operation = operation,
            .payload = s.payload,
            .headers = ctx.info_.headers,
        }) },
        .cancel_operation => |c| return .{ .cancel = next.cancelOperation(.{
            .service = service,
            .operation = operation,
            .token = if (c.operation_token.len > 0) c.operation_token else c.operation_id,
        }) },
    }
}

/// The end of a Nexus request's inbound interceptor chain: looks up the registered operation
/// by the names the interceptors pass on and runs its handler, with `ctx.info()` reporting
/// them.
const NexusCall = struct {
    w: *Worker,
    ctx: *nexus.Context,

    const vtable: interceptor.NexusOperationInbound.VTable = .{ .startOperation = start, .cancelOperation = cancel };

    fn start(ptr: *anyopaque, input: interceptor.StartNexusOperationInput, _: interceptor.NexusOperationInbound.Next) nexus.StartResult {
        const call: *NexusCall = @ptrCast(@alignCast(ptr));
        var missing: nexus.HandlerError = undefined;
        const bound = call.lookup(input.service, input.operation, &missing) orelse return .{ .handler_error = missing };
        call.ctx.info_.headers = input.headers;
        return bound.start(call.ctx, input.payload);
    }

    fn cancel(ptr: *anyopaque, input: interceptor.CancelNexusOperationInput, _: interceptor.NexusOperationInbound.Next) nexus.CancelResult {
        const call: *NexusCall = @ptrCast(@alignCast(ptr));
        var missing: nexus.HandlerError = undefined;
        const bound = call.lookup(input.service, input.operation, &missing) orelse return .{ .handler_error = missing };
        return bound.cancel(call.ctx, input.token);
    }

    /// The operation, with the context's service and operation set to its names; null with
    /// a `not_found` handler error in `missing` when it isn't registered.
    fn lookup(call: *NexusCall, service: []const u8, operation: []const u8, missing: *nexus.HandlerError) ?nexus.BoundOperation {
        const w = call.w;
        const a = call.ctx.arena;
        const bound = w.nexusOperation(service, operation) catch |err| {
            missing.* = .{
                .type = .not_found,
                .message = switch (err) {
                    error.ServiceNotFound => a.print("Nexus service \"{s}\" is not registered on the worker for task queue {s} (looking for its operation \"{s}\")", .{ service, w.task_queue, operation }),
                    error.OperationNotFound => a.print("Nexus service \"{s}\" has no operation \"{s}\" on the worker for task queue {s}", .{ service, operation, w.task_queue }),
                } catch "the Nexus service or operation is not registered on this worker",
                .retry = .non_retryable,
            };
            return null;
        };
        call.ctx.info_.service = service;
        call.ctx.info_.operation = operation;
        return bound;
    }
};

fn nexusHeaders(a: Allocator, entries: anytype) error{OutOfMemory}![]const nexus.Header {
    const out = try a.alloc(nexus.Header, entries.len);
    for (entries, out) |e, *h| h.* = .{ .name = e.key, .value = e.value };
    return out;
}

/// Turns a request's outcome into its completion and sends it.
fn completeNexusRequest(w: *Worker, core: bridge.Worker, req: *NexusRequest, outcome: NexusOutcome) void {
    const logger = req.ctx.logger_;
    const a = req.arena.allocator();
    const completion = nexusCompletion(w, a, req.task_token, &req.ctx, outcome) catch
        return dropNexusTask(w, core, req.task_token, logger);
    sendNexusCompletion(w, core, a, completion, logger);
}

/// The completion of a request that came to `outcome`. A request past its deadline, and a
/// handler the worker canceled that gave up with `error.Canceled`, acknowledge the cancel
/// instead (see `nexus.Context`).
fn nexusCompletion(w: *Worker, a: Allocator, token: []const u8, ctx: *nexus.Context, outcome: NexusOutcome) error{OutOfMemory}!wire.Completion {
    const logger = ctx.logger_;
    // The server's matching service can still take a response that arrives just after the
    // deadline (it picks at random between the response and its own timeout when both are
    // ready), and that would decide the operation by an attempt it has already timed out and
    // is retrying.
    if (ctx.cancelReason() == .timed_out) {
        logger.debug("Nexus request's deadline passed; sending no response", .{ .Outcome = @tagName(outcome) });
        return wire.ackCancel(token);
    }
    const handler_error: ?nexus.HandlerError = switch (outcome) {
        .start => |r| if (r == .handler_error) r.handler_error else null,
        .cancel => |r| if (r == .handler_error) r.handler_error else null,
        .failed => |e| e,
    };
    if (handler_error) |e| {
        if (wire.canceledByWorker(ctx, e)) {
            logger.debug("Nexus handler canceled; acknowledging the cancel", .{ .Reason = @tagName(ctx.cancelReason().?) });
            return wire.ackCancel(token);
        }
        logger.warn("Nexus request failed", .{ .Error = e.message, .Type = e.type.wireName(), .Retryable = e.retryable() });
    }
    if (outcome == .start and outcome.start == .operation_error)
        logger.debug("Nexus operation ended unsuccessfully", .{ .Error = outcome.start.operation_error.failure.message, .State = @tagName(outcome.start.operation_error.state) });
    var completion = try switch (outcome) {
        .start => |r| wire.startCompletion(a, token, r, logger),
        .cancel => |r| wire.cancelCompletion(a, token, r),
        .failed => |e| wire.failedCompletion(a, token, e),
    };
    encodeNexusFailure(w, a, &completion, ctx) catch |err| {
        logger.warn("Preparing the Nexus request's failure (the client's failure converter, encoded attributes and codecs) failed; sending it without its details", .{ .Error = @errorName(err) });
        completion = try wire.failedCompletion(a, token, .{
            .type = .internal,
            .message = a.print("preparing the failure of Nexus operation \"{s}\" of service \"{s}\" with the client's failure converter, encoded attributes and codecs failed: {t}", .{ ctx.info_.operation, ctx.info_.service, err }) catch "preparing the Nexus request's failure with the client's failure converter, encoded attributes and codecs failed",
        });
    };
    return completion;
}

/// Passes the completion's failure, if it has one, through the client's failure converter
/// (when the handler's own error built it), then encodes its attributes and payloads with the
/// client's codecs. A synchronous result is already encoded (by `nexus.Operation.start`).
fn encodeNexusFailure(w: *Worker, a: Allocator, completion: *wire.Completion, ctx: *const nexus.Context) converter.StoredPayloadsError!void {
    const context = ctx.converterContext();
    const status = if (completion.status) |*st| st else return;
    const f: *failure_mod.Failure = switch (status.*) {
        .failure => |*f| f,
        .completed => |*response| f: {
            const variant = if (response.variant) |*v| v else return;
            const start = switch (variant.*) {
                .start_operation => |*so| so,
                else => return,
            };
            const outcome = if (start.variant) |*v| v else return;
            break :f switch (outcome.*) {
                .failure => |*f| f,
                else => return,
            };
        },
        else => return,
    };
    // Only a handler's own error is user code's; the SDK's reports go as they are.
    if (ctx.returned_error_) |err| if (w.client.failure_converter) |c| {
        f.* = try c.toFailure(a, &context, err, f.*);
    };
    if (w.client.encode_failure_attributes) try failure_mod.encodeAttributes(failure_mod.Failure, f, a);
    const storage = if (w.client.external_storage) |*es| es else null;
    try payload_pass.encodeMessage(failure_mod.Failure, f, .{ .codecs = w.client.codecs, .storage = storage }, a, w.io, &context, &.{});
}

fn sendNexusCompletion(w: *Worker, core: bridge.Worker, a: Allocator, completion: wire.Completion, logger: log_mod.Logger) void {
    var encoded: Io.Writer.Allocating = .init(a);
    completion.encode(&encoded.writer, a) catch return dropNexusTask(w, core, completion.task_token, logger);
    completeNexusTask(w, core, encoded.written(), logger);
}

/// Completes a task whose response couldn't be built for lack of memory, with a completion
/// that needs none: an acknowledged cancel, which the core takes for any task it is waiting
/// on and doesn't send to the server, so the caller's attempt times out and is retried.
fn dropNexusTask(w: *Worker, core: bridge.Worker, token: []const u8, logger: log_mod.Logger) void {
    var buffer: [wire.max_ack_cancel_len]u8 = undefined;
    const completion = wire.encodeAckCancel(&buffer, token) orelse
        return logger.err("Out of memory completing a Nexus request, and its task token is too long to acknowledge without memory; the core keeps the task, so the worker can't finish stopping", .{ .TaskTokenLength = token.len });
    logger.err("Out of memory completing a Nexus request; sending no response, so the caller's attempt times out and is retried", .{});
    completeNexusTask(w, core, completion, logger);
}

/// Hands an encoded completion to the core, which forgets a task whose completion it
/// receives, even one it then fails to deliver. The bridge allocates the cell it waits in
/// before the core sees the completion, so on `error.OutOfMemory` it is sent again with the
/// cell on the stack (safe for the reason `WorkflowRunner.sendCompletion` gives).
fn completeNexusTask(w: *Worker, core: bridge.Worker, completion: []const u8, logger: log_mod.Logger) void {
    var message: ?[]u8 = null;
    defer if (message) |m| w.gpa.free(m);
    core.completeNexusTask(w.gpa, w.io, completion, &message) catch |err| switch (err) {
        error.OutOfMemory => {
            var cell: [256]u8 = undefined;
            var fba: std.heap.FixedBufferAllocator = .init(&cell);
            core.completeNexusTask(fba.allocator(), w.io, completion, null) catch |e|
                logger.err("Completing a Nexus task failed", .{ .Error = @errorName(e) });
        },
        error.CompletionFailed => logger.err("Completing a Nexus task failed", .{ .Error = message orelse @errorName(err) }),
    };
}

// ---------------------------------------------------------------- sessions

/// The sessions a worker holds open (`Options.sessions`), for one `run`. Its two activities
/// run on the worker's activity threads; `mutex` guards `open`.
///
/// It is also the creation queue's slot supplier (`slotSupplier`): a slot is granted only
/// while `creation_permits + recreated < max_sessions`, so a host filled by recreated
/// sessions stops polling the shared queue. The supplier's functions run on the core's
/// threads, so its state has a lock of its own, `slots_mutex`, which needs no `Io`. Lock
/// order: `mutex`, then `slots_mutex`.
const SessionHost = struct {
    gpa: Allocator,
    io: Io,
    max_sessions: usize,
    /// `<task_queue>__temporal_sessions`, shared by the task queue's session workers.
    creation_queue: []u8,
    /// `<task_queue>@<host name>@<UUID>`, this worker's own.
    host_queue: []u8,
    host_name: []u8,
    mutex: Io.Mutex = .init,
    /// The open sessions by ID (keys owned).
    open: std.StringHashMapUnmanaged(Open) = .empty,

    /// Guards the fields below it.
    slots_mutex: std.atomic.Mutex = .unlocked,
    /// Creation-queue slots granted and not released: polls in flight and sessions created
    /// from the shared queue.
    creation_permits: usize = 0,
    /// Open sessions whose creation activity came on `host_queue`.
    recreated: usize = 0,
    /// The creation queue's reservations waiting for room, oldest first. Preallocated to
    /// the queue's poller count, so `reserve` normally doesn't allocate.
    pending: std.ArrayList(SlotReservation) = .empty,
    /// The next permit's ID; never 0.
    next_permit: usize = 1,

    const Open = struct {
        /// Set when the session completes; its creation activity waits on it.
        done: *Io.Event,
        /// Whether its creation activity came on `host_queue` (counted in `recreated`).
        recreated: bool,
    };

    /// The most reservations `pending` holds without allocating.
    const max_preallocated_pending = 1024;

    const Create = activity.Def(Instance.session_create_activity_type, create);
    const Complete = activity.Def(Instance.session_complete_activity_type, complete);
    const Opened = workflow.SignalDef(Instance.session_opened_signal, fn (Instance.SessionOpened) void);

    /// `max_pollers`: the creation queue's most polls at once, each of which holds a
    /// reservation while it waits for a slot.
    fn init(w: *Worker, max_sessions: usize, max_pollers: usize) error{OutOfMemory}!SessionHost {
        var name_buf: [std.posix.HOST_NAME_MAX]u8 = undefined;
        const host_name = try w.gpa.dupe(u8, std.posix.gethostname(&name_buf) catch "unknown-host");
        errdefer w.gpa.free(host_name);
        const creation_queue = try w.gpa.print("{s}" ++ Instance.session_queue_suffix, .{w.task_queue});
        errdefer w.gpa.free(creation_queue);
        var scratch: std.heap.ArenaAllocator = .init(w.gpa);
        defer scratch.deinit();
        const host_queue = try w.gpa.print("{s}@{s}@{s}", .{ w.task_queue, host_name, try client_mod.uuid(scratch.allocator(), w.io) });
        errdefer w.gpa.free(host_queue);
        const pending: std.ArrayList(SlotReservation) = try .initCapacity(w.gpa, @min(max_pollers, max_preallocated_pending));
        return .{ .gpa = w.gpa, .io = w.io, .max_sessions = max_sessions, .creation_queue = creation_queue, .host_queue = host_queue, .host_name = host_name, .pending = pending };
    }

    /// Only after both session cores are freed: reservations still pending are dead then.
    fn deinit(h: *SessionHost) void {
        var it = h.open.keyIterator();
        while (it.next()) |k| h.gpa.free(k.*);
        h.open.deinit(h.gpa);
        h.pending.deinit(h.gpa);
        h.gpa.free(h.creation_queue);
        h.gpa.free(h.host_queue);
        h.gpa.free(h.host_name);
    }

    /// The session activity named `activity_type`, bound to this host, if it is one.
    fn registered(h: *SessionHost, activity_type: []const u8) ?activity.Registered {
        if (std.mem.eql(u8, activity_type, Create.activity_name)) return Create.with(h);
        if (std.mem.eql(u8, activity_type, Complete.activity_name)) return Complete.with(h);
        return null;
    }

    /// `registered`, as the activity runner looks session activities up.
    fn lookup(ptr: *anyopaque, activity_type: []const u8) ?activity.Registered {
        const h: *SessionHost = @ptrCast(@alignCast(ptr));
        return h.registered(activity_type);
    }

    /// Holds a slot for the session until it completes or is canceled: tells the workflow the
    /// host's queue, then heartbeats until then.
    fn create(h: *SessionHost, ctx: *activity.Context, input: Instance.SessionCreateInput) !void {
        var done: Io.Event = .unset;
        try h.take(ctx, input.session_id, &done);
        defer h.release(input.session_id);
        const info = ctx.info();
        const client = try ctx.client();
        client.signalWorkflow(Opened, info.workflow_id, info.workflow_run_id, .{.{
            .session_id = input.session_id,
            .task_queue = h.host_queue,
            .host_name = h.host_name,
        }}) catch |err| {
            if (err == error.Canceled) return h.canceled(ctx);
            return ctx.fail(.{
                .message = try ctx.allocator().print("session {s}: telling workflow {s} that the session opened on task queue {s} failed: {t}", .{ input.session_id, info.workflow_id, h.host_queue, err }),
                .type = "SessionSignalFailed",
                .non_retryable = true,
            });
        };
        const interval: Io.Duration = .fromMilliseconds(@max(1, input.heartbeat_interval_ms));
        while (true) {
            ctx.heartbeat({});
            done.waitTimeout(ctx.io(), .{ .duration = .{ .raw = interval, .clock = .awake } }) catch |err| switch (err) {
                error.Timeout => continue,
                error.Canceled => return h.canceled(ctx),
            };
            return;
        }
    }

    /// The creation activity's outcome on a cancel: the worker stopping fails the session for
    /// good; any other cancel (the workflow completing it, a timeout) is reported as one.
    fn canceled(h: *SessionHost, ctx: *activity.Context) anyerror {
        if (ctx.cancelReason() != .worker_shutdown) return error.Canceled;
        // The return type is an error set, not an error union, so `try` doesn't apply.
        const message = ctx.allocator().print("the session's worker stopped (host task queue {s})", .{h.host_queue}) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
        };
        return ctx.fail(.{
            .message = message,
            .type = "SessionWorkerStopped",
            .non_retryable = true,
        });
    }

    /// Frees the session's slot and wakes its creation activity.
    fn complete(h: *SessionHost, ctx: *activity.Context, session_id: []const u8) !void {
        _ = ctx;
        h.mutex.lockUncancelable(h.io);
        defer h.mutex.unlock(h.io);
        const kv = h.open.fetchRemove(session_id) orelse return;
        kv.value.done.set(h.io);
        h.closed(kv);
    }

    /// Forgets a session removed from `open`; a recreated one's room goes to the creation
    /// queue. Called under `mutex`.
    fn closed(h: *SessionHost, kv: std.StringHashMapUnmanaged(Open).KV) void {
        h.gpa.free(kv.key);
        if (!kv.value.recreated) return;
        h.lockSlots();
        defer h.slots_mutex.unlock();
        h.recreated -= 1;
        h.grantPending();
    }

    fn take(h: *SessionHost, ctx: *activity.Context, session_id: []const u8, done: *Io.Event) !void {
        h.mutex.lockUncancelable(h.io);
        defer h.mutex.unlock(h.io);
        if (h.open.count() >= h.max_sessions) return ctx.fail(.{
            .message = try ctx.allocator().print("session {s}: the worker on host task queue {s} already holds its maximum of {d} sessions (worker.SessionWorkerOptions.max_concurrent_sessions)", .{ session_id, h.host_queue, h.max_sessions }),
            .type = "SessionWorkerFull",
            .non_retryable = true,
        });
        const gop = try h.open.getOrPut(h.gpa, session_id);
        if (gop.found_existing) return ctx.fail(.{
            .message = try ctx.allocator().print("session {s} is already open on host task queue {s}", .{ session_id, h.host_queue }),
            .type = "SessionAlreadyOpen",
            .non_retryable = true,
        });
        gop.key_ptr.* = h.gpa.dupe(u8, session_id) catch |err| {
            h.open.removeByPtr(gop.key_ptr);
            return err;
        };
        const recreated = std.mem.eql(u8, ctx.info().task_queue, h.host_queue);
        gop.value_ptr.* = .{ .done = done, .recreated = recreated };
        if (recreated) {
            h.lockSlots();
            defer h.slots_mutex.unlock();
            h.recreated += 1;
        }
    }

    fn release(h: *SessionHost, session_id: []const u8) void {
        h.mutex.lockUncancelable(h.io);
        defer h.mutex.unlock(h.io);
        if (h.open.fetchRemove(session_id)) |kv| h.closed(kv);
    }

    // The creation queue's slot supplier. These run on the core's threads (and on a worker
    // thread calling into the core) and take only `slots_mutex`.

    fn slotSupplier(h: *SessionHost) CustomSlotSupplier {
        return .{ .ptr = h, .vtable = &slot_vtable };
    }

    const slot_vtable: CustomSlotSupplier.VTable = .{
        .reserve = reserveSlot,
        .cancelReserve = cancelReserveSlot,
        .tryReserve = tryReserveSlot,
        .markUsed = markSlotUsed,
        .release = releaseSlot,
        .availableSlots = availableSlots,
    };

    fn fromPtr(ptr: ?*anyopaque) *SessionHost {
        return @ptrCast(@alignCast(ptr.?));
    }

    fn lockSlots(h: *SessionHost) void {
        while (!h.slots_mutex.tryLock()) std.atomic.spinLoopHint();
    }

    /// Whether the grant rule lets another creation slot out. Under `slots_mutex`.
    fn hasRoom(h: *const SessionHost) bool {
        return h.creation_permits +| h.recreated < h.max_sessions;
    }

    /// A fresh permit, counted. Under `slots_mutex`, with `hasRoom`.
    fn grant(h: *SessionHost) SlotPermit {
        h.creation_permits += 1;
        const id = h.next_permit;
        h.next_permit +%= 1;
        if (h.next_permit == 0) h.next_permit = 1;
        return @fromBackingInt(id);
    }

    /// Completes waiting reservations, oldest first, while the rule allows. Under
    /// `slots_mutex`, which serializes `complete` with `cancelReserveSlot`.
    fn grantPending(h: *SessionHost) void {
        while (h.pending.items.len > 0 and h.hasRoom()) {
            const r = h.pending.orderedRemove(0);
            const permit = h.grant();
            // false: the core gave the reservation up first, so the slot wasn't taken.
            if (!r.complete(permit)) h.creation_permits -= 1;
        }
    }

    fn reserveSlot(ptr: ?*anyopaque, _: SlotReserveContext, reservation: SlotReservation) void {
        const h = fromPtr(ptr);
        h.lockSlots();
        defer h.slots_mutex.unlock();
        if (h.pending.items.len == 0 and h.hasRoom()) {
            const permit = h.grant();
            if (!reservation.complete(permit)) h.creation_permits -= 1;
            return;
        }
        h.pending.append(h.gpa, reservation) catch {
            // Beyond the preallocated room: a failed allocation drops the reservation, so that
            // poller waits until the core cancels it; `cancelReserveSlot` then finds nothing.
        };
    }

    fn cancelReserveSlot(ptr: ?*anyopaque, reservation: SlotReservation) void {
        const h = fromPtr(ptr);
        h.lockSlots();
        defer h.slots_mutex.unlock();
        for (h.pending.items, 0..) |r, i| if (r.eql(reservation)) {
            _ = h.pending.orderedRemove(i);
            return;
        };
    }

    fn tryReserveSlot(ptr: ?*anyopaque, _: SlotReserveContext) ?SlotPermit {
        const h = fromPtr(ptr);
        h.lockSlots();
        defer h.slots_mutex.unlock();
        if (h.pending.items.len > 0 or !h.hasRoom()) return null;
        return h.grant();
    }

    fn markSlotUsed(_: ?*anyopaque, _: SlotPermit, _: SlotInfo) void {}

    fn releaseSlot(ptr: ?*anyopaque, _: SlotPermit, _: ?SlotInfo) void {
        const h = fromPtr(ptr);
        h.lockSlots();
        defer h.slots_mutex.unlock();
        h.creation_permits -= 1;
        h.grantPending();
    }

    fn availableSlots(ptr: ?*anyopaque) ?usize {
        const h = fromPtr(ptr);
        // An unlimited host has no free-slot count; sdk-core adds the count to its own
        // unchecked, so reporting about `maxInt(usize)` would wrap its metric.
        if (h.max_sessions == std.math.maxInt(usize)) return null;
        h.lockSlots();
        defer h.slots_mutex.unlock();
        return h.max_sessions -| (h.creation_permits +| h.recreated);
    }
};

// ---------------------------------------------------------------- signals

/// Turns SIGINT and SIGTERM into `Worker.stop`. A signal handler may only do
/// async-signal-safe work, so it writes a byte to a pipe; a thread reading the pipe calls
/// `stop`.
/// Stops every worker running in `runUntilSignal` when the process gets SIGINT or SIGTERM.
/// Process-wide: the first worker to register installs the signal handlers and starts a
/// thread that waits on a pipe the handler writes to; the last one to leave restores the
/// previous handlers and ends the thread. Workers register through a node on their
/// `runUntilSignal` stack frame.
const SignalWatcher = struct {
    const signals = [_]std.posix.SIG{ .INT, .TERM };

    const Node = struct {
        worker: *Worker,
        node: std.DoublyLinkedList.Node = .{},
    };

    /// Guards everything below except `signal_fd`, which the signal handler reads.
    var mutex: Io.Mutex = .init;
    var io: Io = undefined;
    var workers: std.DoublyLinkedList = .{};
    var thread: ?std.Thread = null;
    var pipe_fds: [2]std.c.fd_t = .{ -1, -1 };
    var previous: [2]std.posix.Sigaction = undefined;
    var signal_fd: std.atomic.Value(std.c.fd_t) = .init(-1);

    fn register(n: *Node) error{OutOfMemory}!void {
        const w = n.worker;
        mutex.lockUncancelable(w.io);
        defer mutex.unlock(w.io);
        if (thread == null) {
            var fds: [2]std.c.fd_t = undefined;
            if (std.c.pipe(&fds) != 0) return error.OutOfMemory;
            const t = std.Thread.spawn(.{}, watch, .{fds[0]}) catch {
                _ = std.c.close(fds[0]);
                _ = std.c.close(fds[1]);
                return error.OutOfMemory;
            };
            io = w.io;
            pipe_fds = fds;
            thread = t;
            signal_fd.store(fds[1], .release);
            const action: std.posix.Sigaction = .{
                .handler = .{ .handler = onSignal },
                .mask = std.posix.sigemptyset(),
                .flags = 0,
            };
            for (signals, &previous) |sig, *prev| std.posix.sigaction(sig, &action, prev);
        }
        workers.append(&n.node);
    }

    fn unregister(n: *Node) void {
        const w = n.worker;
        mutex.lockUncancelable(w.io);
        workers.remove(&n.node);
        if (workers.first != null) {
            mutex.unlock(w.io);
            return;
        }
        // The last worker out: hand the thread and pipe to this call, so a worker that
        // registers meanwhile starts fresh ones.
        for (signals, &previous) |sig, *prev| std.posix.sigaction(sig, prev, null);
        signal_fd.store(-1, .release);
        const t = thread.?;
        const fds = pipe_fds;
        thread = null;
        pipe_fds = .{ -1, -1 };
        mutex.unlock(w.io);

        _ = std.c.write(fds[1], "q", 1);
        t.join();
        _ = std.c.close(fds[0]);
        _ = std.c.close(fds[1]);
    }

    fn onSignal(_: std.posix.SIG) callconv(.c) void {
        const fd = signal_fd.load(.acquire);
        if (fd >= 0) _ = std.c.write(fd, "s", 1);
    }

    /// Ends on 'q' from `unregister`, on end of file, or on a failed read. The handler may
    /// run on this thread and interrupt its read (EINTR), which is then retried.
    fn watch(read_fd: std.c.fd_t) void {
        var byte: [1]u8 = undefined;
        while (true) {
            const n = std.c.read(read_fd, &byte, 1);
            if (n < 0) {
                // The handler runs on whichever thread the kernel picks. On this one it
                // interrupts the read (EINTR) after writing its byte: read again to get it.
                if (std.c.errno(n) == .INTR) continue;
                return;
            }
            if (n == 0 or byte[0] == 'q') return;
            mutex.lockUncancelable(io);
            defer mutex.unlock(io);
            logStopSignal();
            var it = workers.first;
            while (it) |node| : (it = node.next) @as(*Node, @fieldParentPtr("node", node)).worker.stop();
        }
    }

    /// Writes the stop-signal record once to each distinct sink (same `ptr` and `log`) of
    /// the registered workers, so workers sharing a sink give one line. Called with `mutex`
    /// held.
    fn logStopSignal() void {
        var it = workers.first;
        while (it) |node| : (it = node.next) {
            const sink = @as(*Node, @fieldParentPtr("node", node)).worker.logSink();
            const repeated = repeated: {
                var earlier = workers.first;
                while (earlier) |e| : (earlier = e.next) {
                    if (e == node) break :repeated false;
                    const s = @as(*Node, @fieldParentPtr("node", e)).worker.logSink();
                    if (s.ptr == sink.ptr and s.vtable.log == sink.vtable.log) break :repeated true;
                }
                break :repeated false;
            };
            if (!repeated) (log_mod.Logger{ .sink = sink }).info("Worker received a stop signal, shutting down", .{});
        }
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;
const test_support = @import("worker/test_support.zig");
const debug_info_lock = @import("debug_info_lock.zig");
const RecordingSink = test_support.RecordingSink;
const RefusingConcurrency = test_support.RefusingConcurrency;
const ActivityTaskHead = ActivityRunner.ActivityTaskHead;
const failed_activity_completion_len = ActivityRunner.failed_activity_completion_len;
const encodeFailedActivityCompletion = ActivityRunner.encodeFailedActivityCompletion;
const activityInfo = ActivityRunner.activityInfo;
const callActivity = ActivityRunner.callActivity;
const no_thread_failure_type = ActivityRunner.no_thread_failure_type;

/// A client left undefined but for `logger`, which a worker's diagnostics read, for tests
/// whose worker never uses its client otherwise.
fn undefinedClient() client_mod.Client {
    var c: client_mod.Client = undefined;
    c.logger = .std_log;
    c.plugins = &.{};
    return c;
}

const HelloTest = struct {
    fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
        ctx.logger().info("Activity", .{ .name = name });
        return ctx.allocator().print("Hello {s}!", .{name});
    }
    const Greet = activity.Def("Activity", greet);

    fn hello(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        ctx.logger().info("HelloWorld workflow started", .{ .name = name });
        const greeting = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name});
        const result = try greeting.get();
        ctx.logger().info("HelloWorld workflow completed.", .{ .result = result });
        return result;
    }
    const Hello = workflow.Def("Workflow", hello);

    fn failing(ctx: *workflow.Context) ![]const u8 {
        _ = ctx;
        return error.NotToday;
    }
    const Failing = workflow.Def("Failing", failing);

    fn runWorker(w: *Worker) Worker.RunError!void {
        return w.run();
    }

    fn runWorkerUntilSignal(w: *Worker) Worker.RunError!void {
        return w.runUntilSignal();
    }
};

test "a worker runs a workflow and its activity started by a client" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};

    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "hello-world", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerWorkflow(HelloTest.Failing);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "hello_world_workflowID", .task_queue = "hello-world" }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));

    var failed = try client.executeWorkflow(HelloTest.Failing, .{ .id = "failing", .task_queue = "hello-world" }, .{});
    defer failed.deinit();
    try testing.expectError(error.WorkflowFailed, failed.get(arena.allocator()));
    try testing.expectEqualStrings("NotToday", failure_mod.applicationType(failed.failure().?.*).?);
}

test "a worker with autoscaling workflow and activity pollers runs a workflow and its activity" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};

    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "autoscaling-pollers", .{
        .workflow_task_poller_behavior = .{ .autoscaling = .{ .minimum = 1, .maximum = 10, .initial = 2 } },
        .activity_task_poller_behavior = .{ .autoscaling = .{} },
    });
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "autoscaling_pollers", .task_queue = "autoscaling-pollers" }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));
}

test "a worker on a client from init connects it and runs a workflow" {
    var server = try @import("testing.zig").DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);
    var client = try client_mod.Client.init(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "lazy-hello-world", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    try w.waitUntilRunning();
    try testing.expect(client.shared.connection != null);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "lazy_hello_world", .task_queue = "lazy-hello-world" }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));
}

test "a worker on a client from init that can't connect returns ConnectFailed, and can run again" {
    // The failed connections are logged as warnings.
    testing.log_level = .err;
    var client = try client_mod.Client.init(testing.allocator, testing.io, .{ .host_port = "127.0.0.1:1", .core_log_level = null });
    defer client.close();
    var w = try Worker.init(testing.allocator, testing.io, &client, "lazy-unreachable", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try testing.expectError(error.ConnectFailed, w.run());
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    try testing.expectError(error.ConnectFailed, w.run());
    try testing.expect(client.shared.connection == null);
}

test "stopping a worker while its client from init makes its first connection returns from run at once" {
    // The abandoned connection is logged as a warning.
    testing.log_level = .err;
    // A listener that never accepts: connecting waits until the client gives up.
    const any: Io.net.IpAddress = try .parseIp4("127.0.0.1", 0);
    var silent = try any.listen(testing.io, .{});
    defer silent.deinit(testing.io);
    var buf: [32]u8 = undefined;
    const host_port = try std.mem.print(&buf, "127.0.0.1:{d}", .{silent.socket.address.getPort()});
    var client = try client_mod.Client.init(testing.allocator, testing.io, .{ .host_port = host_port, .core_log_level = null, .rpc_timeout = .fromSeconds(20) });
    defer client.close();
    var w = try Worker.init(testing.allocator, testing.io, &client, "lazy-stopped-while-connecting", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);

    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    // Wait until `run` is making the client's first connection.
    while (client.shared.connect_mutex.tryLock()) client.shared.connect_mutex.unlock(testing.io);
    const start = Io.Clock.awake.now(testing.io);
    w.stop();
    const result = running.await(testing.io);
    const waited = start.durationTo(Io.Clock.awake.now(testing.io));
    // `stop` asks `run` to return, and `runUntilSignal` calls it on SIGTERM: it doesn't wait
    // out the first connection's deadline (20 s here, 30 s without `rpc_timeout`).
    try testing.expect(waited.nanoseconds < 5 * std.time.ns_per_s);
    // `run` returns success after `stop`.
    try result;
}

test "a worker stopped before run on a client from init returns from run at once" {
    // The abandoned connection is logged as a warning.
    testing.log_level = .err;
    // A listener that never accepts: connecting waits until the client gives up.
    const any: Io.net.IpAddress = try .parseIp4("127.0.0.1", 0);
    var silent = try any.listen(testing.io, .{});
    defer silent.deinit(testing.io);
    var buf: [32]u8 = undefined;
    const host_port = try std.mem.print(&buf, "127.0.0.1:{d}", .{silent.socket.address.getPort()});
    var client = try client_mod.Client.init(testing.allocator, testing.io, .{ .host_port = host_port, .core_log_level = null, .rpc_timeout = .fromSeconds(20) });
    defer client.close();
    var w = try Worker.init(testing.allocator, testing.io, &client, "lazy-stopped-before-run", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);

    // `stop` is documented as safe before `run`, and a worker on a connected client then
    // returns success from `run` at once.
    w.stop();
    const start = Io.Clock.awake.now(testing.io);
    const result = w.run();
    const waited = start.durationTo(Io.Clock.awake.now(testing.io));
    try testing.expect(waited.nanoseconds < 5 * std.time.ns_per_s);
    try result;
}

test "registering an activity type with the SDK's reserved prefix is rejected" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "reserved", .{});
    defer w.deinit();
    const Impostor = activity.Def(Instance.side_effect_activity_type, HelloTest.greet);
    try testing.expectError(error.ReservedActivityName, w.registerActivity(Impostor));
    try testing.expectError(error.ReservedActivityName, w.registerActivityImpl(activity.Def("__temporal_mine", HelloTest.greet).registered));
    try testing.expectEqual(0, w.activities.count());
    try w.registerActivity(HelloTest.Greet);
}

const NexusTest = struct {
    const Echo = nexus.OperationDef("echo", []const u8, []const u8);
    const Count = nexus.OperationDef("count", void, u32);
    const Service = nexus.ServiceDef("nexus-test", .{ Echo, Count });

    fn echo(ctx: *nexus.Context, input: []const u8) ![]const u8 {
        return ctx.allocator().print("{s}: {s}", .{ ctx.info().service, input });
    }
    const Handler = nexus.ServiceHandler(Service, .{
        nexus.OperationHandler(Echo, echo),
        nexus.OperationHandler(Count, Counter.count),
    });

    const Other = nexus.ServiceDef("nexus-other", .{Echo});
    const OtherHandler = nexus.ServiceHandler(Other, .{nexus.OperationHandler(Echo, echo)});
    const SameName = nexus.ServiceHandler(nexus.ServiceDef("nexus-test", .{Echo}), .{nexus.OperationHandler(Echo, echo)});
};

test "registered Nexus services are found by service and operation name, once each" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "nexus", .{});
    defer w.deinit();
    var counter: Counter = .{ .step = 7 };
    try w.registerNexusServiceWith(NexusTest.Handler, &counter);
    try w.registerNexusService(NexusTest.OtherHandler);
    try testing.expectError(error.AlreadyRegistered, w.registerNexusService(NexusTest.SameName));
    try testing.expectError(error.AlreadyRegistered, w.registerNexusServiceWith(NexusTest.Handler, &counter));
    try testing.expectError(error.ServiceNotFound, w.nexusOperation("no-such-service", "echo"));
    try testing.expectError(error.OperationNotFound, w.nexusOperation("nexus-test", "no-such-operation"));
    try testing.expectError(error.OperationNotFound, w.nexusOperation("nexus-other", "count"));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "nexus-test", .operation = "echo" } };
    const echoed = (try w.nexusOperation("nexus-test", "echo")).start(&ctx, try converter.toPayload(a, @as([]const u8, "hi")));
    try testing.expectEqualStrings("\"nexus-test: hi\"", echoed.succeeded.result.data);
    const counted = (try w.nexusOperation("nexus-test", "count")).start(&ctx, null);
    try testing.expectEqualStrings("7", counted.succeeded.result.data);
    try testing.expect(!w.hasWorkflows() and !w.hasActivities() and w.hasNexusServices());
}

const Counter = struct {
    step: u32,

    fn count(c: *Counter, ctx: *nexus.Context) !u32 {
        _ = ctx;
        return c.step;
    }

    pub const unit = "count";

    // zlinter-disable no_inferred_error_unions - test activity struct exercising inferred user signatures
    pub fn next(c: *Counter, ctx: *activity.Context, n: u32) !u32 {
        _ = ctx;
        return n + c.step;
    }

    pub fn reset(c: *Counter, ctx: *activity.Context) !u32 {
        _ = ctx;
        return c.step;
    }
    // zlinter-enable no_inferred_error_unions

    pub fn describe(c: *const Counter) u32 {
        return c.step;
    }

    pub fn peek(c: *Counter, ctx: *activity.Context) u32 {
        _ = ctx;
        return c.step;
    }

    pub const advance = next;
};

fn invokeRegistered(w: *Worker, arena: Allocator, name: []const u8, args: anytype) ![]const u8 {
    const reg = w.activities.get(name) orelse return error.NotRegistered;
    var ctx: activity.Context = .{ .arena = arena, .io_ = testing.io, .info_ = undefined, .logger_ = .{} };
    const payloads = try converter.toPayloads(arena, args);
    return (try reg.invoke(reg.receiver, &ctx, payloads.items)).data;
}

test "registerActivities registers each activity method under the prefix, bound to the instance" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "struct", .{});
    defer w.deinit();
    var counter: Counter = .{ .step = 3 };
    try w.registerActivities(&counter, activity.defs(Counter, .{}));
    try w.registerActivities(&counter, activity.defs(Counter, .{ .prefix = "Counter." }));
    try testing.expectEqual(6, w.activities.count());
    for ([_][]const u8{ "next", "reset", "advance", "Counter.next", "Counter.reset", "Counter.advance" }) |name|
        try testing.expect(w.activities.contains(name));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualStrings("10", try invokeRegistered(&w, arena.allocator(), "Counter.next", .{@as(u32, 7)}));
    counter.step = 4;
    try testing.expectEqualStrings("4", try invokeRegistered(&w, arena.allocator(), "reset", .{}));
    try testing.expectEqualStrings("9", try invokeRegistered(&w, arena.allocator(), "advance", .{@as(u32, 5)}));
}

test "registerActivities leaves a struct's dynamic method to registerDynamicActivityWith" {
    const Router = struct {
        // zlinter-disable no_inferred_error_unions - test activity struct exercising inferred user signatures
        pub fn ping(r: *@This(), ctx: *activity.Context) ![]const u8 {
            _ = r;
            _ = ctx;
            return "pong";
        }

        pub fn fallback(r: *@This(), ctx: *activity.Context, args: converter.EncodedValues) ![]const u8 {
            _ = r;
            return ctx.allocator().print("{d} arguments", .{args.len()});
        }
        // zlinter-enable no_inferred_error_unions
    };
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "struct", .{});
    defer w.deinit();
    var router: Router = .{};
    try w.registerActivities(&router, activity.defs(Router, .{ .prefix = "Router." }));
    try w.registerDynamicActivityWith(activity.DynamicDef(Router.fallback), &router);
    try testing.expectEqual(1, w.activities.count());
    try testing.expect(!w.activities.contains("Router.fallback"));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualStrings("\"pong\"", try invokeRegistered(&w, arena.allocator(), "Router.ping", .{}));
    var ctx: activity.Context = .{ .arena = arena.allocator(), .io_ = testing.io, .info_ = undefined, .logger_ = .{} };
    const dynamic = w.dynamic_activity.?;
    const payloads = try converter.toPayloads(arena.allocator(), .{ @as(u32, 1), @as(u32, 2) });
    try testing.expectEqualStrings("\"2 arguments\"", (try dynamic.invoke(dynamic.receiver, &ctx, payloads.items)).data);
}

test "registerActivities rejects a prefix already registered or reserved for the SDK" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "struct", .{});
    defer w.deinit();
    var counter: Counter = .{ .step = 1 };
    const acts = activity.defs(Counter, .{ .prefix = "Counter." });
    try w.registerActivities(&counter, acts);
    try testing.expectError(error.AlreadyRegistered, w.registerActivities(&counter, acts));
    try testing.expectError(error.ReservedActivityName, w.registerActivities(&counter, activity.defs(Counter, .{ .prefix = "__temporal_" })));
    try testing.expectEqual(3, w.activities.count());
}

test "registerActivities keeps the methods registered before a failing one" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "struct", .{});
    defer w.deinit();
    var counter: Counter = .{ .step = 1 };
    const acts = activity.defs(Counter, .{ .prefix = "Counter." });
    try w.registerActivity(activity.Def("Counter.reset", HelloTest.greet));
    // Methods register in declaration order: next, reset, advance.
    try testing.expectError(error.AlreadyRegistered, w.registerActivities(&counter, acts));
    try testing.expectEqual(2, w.activities.count());
    try testing.expect(w.activities.contains("Counter.next"));
    try testing.expect(!w.activities.contains("Counter.advance"));
}

test "one function registered under two names runs under each" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "aliases", .{});
    defer w.deinit();
    const Current = activity.Def("Greet", HelloTest.greet);
    const Legacy = activity.Def("LegacyGreet", HelloTest.greet);
    try w.registerActivity(Current);
    try w.registerActivity(Legacy);
    try testing.expectError(error.AlreadyRegistered, w.registerActivity(activity.Def("Greet", HelloTest.greet)));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const name: []const u8 = "Temporal";
    try testing.expectEqualStrings("\"Hello Temporal!\"", try invokeRegistered(&w, arena.allocator(), "Greet", .{name}));
    try testing.expectEqualStrings("\"Hello Temporal!\"", try invokeRegistered(&w, arena.allocator(), "LegacyGreet", .{name}));
}

fn greetDouble(_: *activity.Context, name: []const u8) ![]const u8 {
    return name;
}

test "registerActivityAs runs the stand-in under the activity's name" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "doubles", .{});
    defer w.deinit();
    try w.registerActivityAs(HelloTest.Greet, greetDouble);
    try testing.expectEqual(1, w.activities.count());

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const name: []const u8 = "Temporal";
    try testing.expectEqualStrings("\"Temporal\"", try invokeRegistered(&w, arena.allocator(), HelloTest.Greet.activity_name, .{name}));
}

test "registerActivityAs and the real activity under one name return error.AlreadyRegistered" {
    var client = undefinedClient(); // registration reads only the client's logger
    {
        var w = try Worker.init(testing.allocator, testing.io, &client, "doubles", .{});
        defer w.deinit();
        try w.registerActivityAs(HelloTest.Greet, greetDouble);
        try testing.expectError(error.AlreadyRegistered, w.registerActivity(HelloTest.Greet));
        try testing.expectError(error.AlreadyRegistered, w.registerActivityAs(HelloTest.Greet, greetDouble));
        try testing.expectEqual(1, w.activities.count());
    }
    {
        var w = try Worker.init(testing.allocator, testing.io, &client, "doubles", .{});
        defer w.deinit();
        try w.registerActivity(HelloTest.Greet);
        try testing.expectError(error.AlreadyRegistered, w.registerActivityAs(HelloTest.Greet, greetDouble));
        try testing.expectEqual(1, w.activities.count());

        // The real activity stays registered.
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const name: []const u8 = "Temporal";
        try testing.expectEqualStrings("\"Hello Temporal!\"", try invokeRegistered(&w, arena.allocator(), HelloTest.Greet.activity_name, .{name}));
    }
}

test "registerActivityAs rejects an activity name reserved for the SDK" {
    var client = undefinedClient(); // registration reads only the client's logger
    var w = try Worker.init(testing.allocator, testing.io, &client, "doubles", .{});
    defer w.deinit();
    try testing.expectError(error.ReservedActivityName, w.registerActivityAs(activity.Def("__temporal_greet", HelloTest.greet), greetDouble));
    try testing.expectEqual(0, w.activities.count());
}

test "a session worker with no session slots is rejected before it starts" {
    var client = undefinedClient(); // rejected before the client is used; only its logger is read
    var w = try Worker.init(testing.allocator, testing.io, &client, "sessions", .{ .sessions = .{ .max_concurrent_sessions = 0 } });
    defer w.deinit();
    try w.registerActivity(HelloTest.Greet);
    try testing.expectError(error.InvalidOptions, w.run());
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
}

test "a session host grants creation slots only while recreated sessions leave room" {
    var host: SessionHost = .{ .gpa = testing.allocator, .io = testing.io, .max_sessions = 2, .creation_queue = &.{}, .host_queue = &.{}, .host_name = &.{} };
    defer host.open.deinit(testing.allocator);
    const supplier = host.slotSupplier();
    const ctx: SlotReserveContext = .{ .slot_type = .activity, .task_queue = "q__temporal_sessions", .worker_identity = "w", .worker_build_id = "", .is_sticky = false };
    const available = supplier.vtable.availableSlots.?;

    const first = supplier.vtable.tryReserve(supplier.ptr, ctx).?;
    try testing.expectEqual(1, available(supplier.ptr));
    // A recreated session takes the other slot: no more creation slots.
    try host.open.put(testing.allocator, try testing.allocator.dupe(u8, "recreated"), .{ .done = undefined, .recreated = true });
    host.recreated = 1;
    try testing.expectEqual(null, supplier.vtable.tryReserve(supplier.ptr, ctx));
    try testing.expectEqual(0, available(supplier.ptr));
    // Releasing the creation slot makes room for one, not two.
    supplier.vtable.release(supplier.ptr, first, null);
    const second = supplier.vtable.tryReserve(supplier.ptr, ctx).?;
    try testing.expect(second != first);
    try testing.expectEqual(null, supplier.vtable.tryReserve(supplier.ptr, ctx));
    // The recreated session ending makes room again.
    host.release("recreated");
    try testing.expectEqual(0, host.recreated);
    try testing.expectEqual(1, available(supplier.ptr));
    _ = supplier.vtable.tryReserve(supplier.ptr, ctx).?;
    try testing.expectEqual(0, available(supplier.ptr));
}

test "a session host with no session limit reports no free-slot count" {
    var host: SessionHost = .{ .gpa = testing.allocator, .io = testing.io, .max_sessions = std.math.maxInt(usize), .creation_queue = &.{}, .host_queue = &.{}, .host_name = &.{} };
    defer host.open.deinit(testing.allocator);
    const supplier = host.slotSupplier();
    const ctx: SlotReserveContext = .{ .slot_type = .activity, .task_queue = "q__temporal_sessions", .worker_identity = "w", .worker_build_id = "", .is_sticky = false };
    const available = supplier.vtable.availableSlots.?;

    try testing.expectEqual(null, available(supplier.ptr));
    const permit = supplier.vtable.tryReserve(supplier.ptr, ctx).?;
    try testing.expectEqual(null, available(supplier.ptr));
    supplier.vtable.release(supplier.ptr, permit, null);
}

test "session slot counts saturate instead of overflowing" {
    const max = std.math.maxInt(usize);
    try testing.expectEqual([2]usize{ 3, 103 }, Worker.sessionSlots(100, 3));
    try testing.expectEqual([2]usize{ max, max }, Worker.sessionSlots(100, max));
    try testing.expectEqual([2]usize{ 1, max }, Worker.sessionSlots(max, 1));
}

test "worker options map to the core options of the task queue" {
    const options: Options = .{
        .identity = "id-1",
        .max_cached_workflows = 7,
        .max_concurrent_workflow_task_executions = 11,
        .max_concurrent_activity_executions = 12,
        .max_concurrent_local_activity_executions = 13,
        .max_concurrent_nexus_task_executions = 14,
        .max_concurrent_workflow_task_pollers = 3,
        .max_concurrent_activity_task_pollers = 4,
        .max_concurrent_nexus_task_pollers = 5,
        .sticky_schedule_to_start_timeout = .fromMilliseconds(2500),
        .max_activities_per_second = 1.5,
        .max_task_queue_activities_per_second = 2.5,
        .default_heartbeat_throttle_interval = .fromSeconds(4),
        .max_heartbeat_throttle_interval = .fromSeconds(9),
        .max_eager_activity_reservations_per_workflow_task = 0,
        .poll_activity_tasks = false,
        .graceful_shutdown_period = .fromSeconds(6),
        .fail_oversized_payloads = false,
    };
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = true };
    try Worker.checkOptions(.{}, options, "mapped", all);
    const core = Worker.coreOptions(options, "ns", "mapped", .{ .none = .{ .build_id = "b" } }, all);
    try testing.expectEqualStrings("ns", core.namespace);
    try testing.expectEqualStrings("mapped", core.task_queue);
    try testing.expectEqualStrings("b", core.versioning.none.build_id);
    try testing.expectEqualStrings("id-1", core.identity_override);
    try testing.expectEqual(7, core.max_cached_workflows);
    try testing.expectEqual(11, core.tuner.workflow.fixed);
    try testing.expectEqual(12, core.tuner.activity.fixed);
    try testing.expectEqual(13, core.tuner.local_activity.fixed);
    try testing.expectEqual(14, core.tuner.nexus.fixed);
    try testing.expectEqual(3, core.workflow_task_pollers.simple_maximum);
    try testing.expectEqual(4, core.activity_task_pollers.simple_maximum);
    try testing.expectEqual(5, core.nexus_task_pollers.simple_maximum);
    try testing.expectEqual(2500, core.sticky_queue_schedule_to_start_timeout_ms);
    try testing.expectEqual(1.5, core.max_activities_per_second);
    try testing.expectEqual(2.5, core.max_task_queue_activities_per_second);
    try testing.expectEqual(4000, core.default_heartbeat_throttle_interval_ms);
    try testing.expectEqual(9000, core.max_heartbeat_throttle_interval_ms);
    try testing.expectEqual(0, core.max_eager_activity_reservations_per_workflow_task);
    try testing.expectEqual(6000, core.graceful_shutdown_period_ms);
    try testing.expect(core.disable_payload_error_limit);
    // Activities still run, as local activities of the worker's workflows.
    try testing.expectEqual(bridge.Worker.Options.TaskTypes{ .workflows = true, .local_activities = true, .remote_activities = false, .nexus = true }, core.task_types);
}

test "default worker options give the core its own defaults" {
    const defaults: bridge.Worker.Options = .{ .namespace = "ns", .task_queue = "q" };
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = false };
    try Worker.checkOptions(.{}, .{}, "q", all);
    const core = Worker.coreOptions(.{}, "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(defaults.sticky_queue_schedule_to_start_timeout_ms, core.sticky_queue_schedule_to_start_timeout_ms);
    try testing.expectEqual(defaults.default_heartbeat_throttle_interval_ms, core.default_heartbeat_throttle_interval_ms);
    try testing.expectEqual(defaults.max_heartbeat_throttle_interval_ms, core.max_heartbeat_throttle_interval_ms);
    try testing.expectEqual(defaults.max_activities_per_second, core.max_activities_per_second);
    try testing.expectEqual(defaults.max_task_queue_activities_per_second, core.max_task_queue_activities_per_second);
    try testing.expectEqual(defaults.max_eager_activity_reservations_per_workflow_task, core.max_eager_activity_reservations_per_workflow_task);
    try testing.expectEqual(defaults.tuner.local_activity.fixed, core.tuner.local_activity.fixed);
    try testing.expectEqual(defaults.graceful_shutdown_period_ms, core.graceful_shutdown_period_ms);
    // The oversized-payload check is on.
    try testing.expect(!core.disable_payload_error_limit);
    try testing.expectEqual(defaults.disable_payload_error_limit, core.disable_payload_error_limit);
    try testing.expectEqual(1000, core.max_cached_workflows);
    try testing.expectEqual(100, core.tuner.workflow.fixed);
    try testing.expectEqual(100, core.tuner.activity.fixed);
    try testing.expectEqual(100, core.tuner.nexus.fixed);
    try testing.expectEqual(2, core.workflow_task_pollers.simple_maximum);
    try testing.expectEqual(2, core.activity_task_pollers.simple_maximum);
    try testing.expectEqual(1, core.nexus_task_pollers.simple_maximum);
    try testing.expectEqual(bridge.Worker.Options.TaskTypes{ .workflows = true, .local_activities = true, .remote_activities = true, .nexus = false }, core.task_types);
}

test "a tuner's fixed, resource-based and custom suppliers reach the core options" {
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = true };
    const custom: CustomSlotSupplier = OneSlotSupplier.unused;

    const fixed: Options = .{ .tuner = .{ .workflow = .{ .fixed = 7 }, .activity = .{ .fixed = 8 } } };
    try Worker.checkOptions(.{}, fixed, "q", all);
    const fixed_core = Worker.coreOptions(fixed, "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(7, fixed_core.tuner.workflow.fixed);
    try testing.expectEqual(8, fixed_core.tuner.activity.fixed);
    try testing.expectEqual(100, fixed_core.tuner.local_activity.fixed);
    try testing.expectEqual(100, fixed_core.tuner.nexus.fixed);

    // Unset bounds take each slot type's defaults; every supplier gets the tuner's targets.
    const targets: ResourceTargets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.9 };
    const resource: Options = .{ .tuner = .{
        .resource_targets = targets,
        .workflow = .{ .resource_based = .{} },
        .activity = .{ .resource_based = .{} },
        .local_activity = .{ .resource_based = .{ .minimum_slots = 3, .maximum_slots = 30, .ramp_throttle = .fromMilliseconds(1500) } },
        .nexus = .{ .resource_based = .{ .ramp_throttle = .zero } },
    } };
    try Worker.checkOptions(.{}, resource, "q", all);
    const resource_core = Worker.coreOptions(resource, "ns", "q", .{ .none = .{} }, all);
    const R = @FieldType(bridge.Worker.Options.SlotSupplier, "resource_based");
    try testing.expectEqual(R{ .minimum_slots = 5, .maximum_slots = 500, .ramp_throttle_ms = 0, .target_memory_usage = 0.8, .target_cpu_usage = 0.9 }, resource_core.tuner.workflow.resource_based);
    try testing.expectEqual(R{ .minimum_slots = 1, .maximum_slots = 500, .ramp_throttle_ms = 50, .target_memory_usage = 0.8, .target_cpu_usage = 0.9 }, resource_core.tuner.activity.resource_based);
    try testing.expectEqual(R{ .minimum_slots = 3, .maximum_slots = 30, .ramp_throttle_ms = 1500, .target_memory_usage = 0.8, .target_cpu_usage = 0.9 }, resource_core.tuner.local_activity.resource_based);
    try testing.expectEqual(R{ .minimum_slots = 1, .maximum_slots = 500, .ramp_throttle_ms = 0, .target_memory_usage = 0.8, .target_cpu_usage = 0.9 }, resource_core.tuner.nexus.resource_based);

    // Composite: a different kind per slot type.
    const composite: Options = .{ .tuner = .{
        .resource_targets = .{ .target_memory_usage = 0.5, .target_cpu_usage = 0.6 },
        .workflow = .{ .fixed = 10 },
        .activity = .{ .resource_based = .{ .maximum_slots = 40 } },
        .local_activity = .{ .custom = custom },
    } };
    try Worker.checkOptions(.{}, composite, "q", all);
    const composite_core = Worker.coreOptions(composite, "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(10, composite_core.tuner.workflow.fixed);
    try testing.expectEqual(R{ .minimum_slots = 1, .maximum_slots = 40, .ramp_throttle_ms = 50, .target_memory_usage = 0.5, .target_cpu_usage = 0.6 }, composite_core.tuner.activity.resource_based);
    try testing.expectEqual(custom.vtable, composite_core.tuner.local_activity.custom.vtable);
    try testing.expectEqual(custom.ptr, composite_core.tuner.local_activity.custom.ptr);
    try testing.expectEqual(100, composite_core.tuner.nexus.fixed);
}

test "the session host queue's activity slots start from the tuner's activity supplier" {
    try testing.expectEqual(100, Worker.activitySlotBase(.{}));
    try testing.expectEqual(12, Worker.activitySlotBase(.{ .max_concurrent_activity_executions = 12 }));
    try testing.expectEqual(7, Worker.activitySlotBase(.{ .tuner = .{ .activity = .{ .fixed = 7 } } }));
    try testing.expectEqual(40, Worker.activitySlotBase(.{ .tuner = .{ .activity = .{ .resource_based = .{ .maximum_slots = 40 } } } }));
    try testing.expectEqual(100, Worker.activitySlotBase(.{ .tuner = .{ .activity = .{ .custom = OneSlotSupplier.unused } } }));
}

test "worker options reject invalid tuners and a tuner with a max_concurrent_*_executions option" {
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = true };
    const targets: ResourceTargets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.9 };
    const invalid = [_]Options{
        .{ .tuner = .{}, .max_concurrent_workflow_task_executions = 5 },
        .{ .tuner = .{}, .max_concurrent_activity_executions = 5 },
        .{ .tuner = .{}, .max_concurrent_local_activity_executions = 5 },
        .{ .tuner = .{}, .max_concurrent_nexus_task_executions = 5 },
        .{ .tuner = .{ .workflow = .{ .fixed = 0 } } },
        .{ .tuner = .{ .nexus = .{ .fixed = 0 } } },
        .{ .tuner = .{ .resource_targets = targets, .activity = .{ .resource_based = .{ .maximum_slots = 0 } } } },
        .{ .tuner = .{ .resource_targets = targets, .activity = .{ .resource_based = .{ .minimum_slots = 6, .maximum_slots = 5 } } } },
        // The workflow default minimum, 5, is above the maximum.
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .maximum_slots = 4 } } } },
        .{ .tuner = .{ .resource_targets = targets, .local_activity = .{ .resource_based = .{ .ramp_throttle = .fromMilliseconds(-1) } } } },
        .{ .tuner = .{ .activity = .{ .resource_based = .{} } } },
        .{ .tuner = .{ .resource_targets = targets } },
        .{ .tuner = .{ .resource_targets = targets, .activity = .{ .fixed = 3 }, .workflow = .{ .custom = OneSlotSupplier.unused } } },
        .{ .tuner = .{ .resource_targets = .{ .target_memory_usage = 1.5, .target_cpu_usage = 0.5 }, .activity = .{ .resource_based = .{} } } },
        .{ .tuner = .{ .resource_targets = .{ .target_memory_usage = 0.5, .target_cpu_usage = -0.1 }, .activity = .{ .resource_based = .{} } } },
        .{ .tuner = .{ .resource_targets = .{ .target_memory_usage = std.math.nan(f64), .target_cpu_usage = 0.5 }, .activity = .{ .resource_based = .{} } } },
        .{ .tuner = .{ .resource_targets = .{ .target_memory_usage = 0.5, .target_cpu_usage = std.math.inf(f64) }, .activity = .{ .resource_based = .{} } } },
        .{ .tuner = .{ .resource_targets = targets, .local_activity = .{ .resource_based = .{ .minimum_slots = 0 } } } },
        // One workflow slot while the cache is on, as for max_concurrent_workflow_task_executions.
        .{ .tuner = .{ .workflow = .{ .fixed = 1 } } },
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 1, .maximum_slots = 1 } } } },
    };
    for (invalid) |options| try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, options, "q", all));

    const valid = [_]Options{
        // Without a tuner the executions options are free; the poller counts are free either way.
        .{ .max_concurrent_activity_executions = 5 },
        .{ .tuner = .{}, .max_concurrent_activity_task_pollers = 5 },
        .{ .tuner = .{ .activity = .{ .fixed = 1 } } },
        .{ .tuner = .{ .workflow = .{ .fixed = 1 } }, .max_cached_workflows = 0 },
        .{ .tuner = .{ .workflow = .{ .fixed = 2 } } },
        .{ .tuner = .{ .resource_targets = .{ .target_memory_usage = 0, .target_cpu_usage = 1 }, .workflow = .{ .resource_based = .{ .minimum_slots = 5, .maximum_slots = 5, .ramp_throttle = .zero } } } },
        .{ .tuner = .{ .resource_targets = targets, .activity = .{ .resource_based = .{ .minimum_slots = 0, .maximum_slots = 1 } } } },
    };
    for (valid) |options| try Worker.checkOptions(.{}, options, "q", all);
}

// sdk-core's resource-based workflow supplier grants the first sticky and the first
// non-sticky slot whatever the usage and the minimum, so a low minimum cannot leave one queue
// waiting on the other; only a maximum of 1 is refused, as that guarantee would exceed it.
test "a resource-based workflow minimum below 2 is accepted with the cache on and reaches the core unchanged" {
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = true };
    const targets: ResourceTargets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.9 };
    const valid = [_]Options{
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 1, .maximum_slots = 2 } } } },
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 1 } } } },
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 0, .maximum_slots = 2 } } } },
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 2, .maximum_slots = 2 } } } },
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 1, .maximum_slots = 1 } } }, .max_cached_workflows = 0 },
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 1, .maximum_slots = 2 } } }, .max_cached_workflows = 0 },
    };
    for (valid) |options| try Worker.checkOptions(.{}, options, "q", all);

    const one_slot = [_]Options{
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 1, .maximum_slots = 1 } } } },
        .{ .tuner = .{ .resource_targets = targets, .workflow = .{ .resource_based = .{ .minimum_slots = 0, .maximum_slots = 1 } } }, .max_cached_workflows = 1 },
        .{ .tuner = .{ .workflow = .{ .fixed = 1 } } },
    };
    for (one_slot) |options| try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, options, "q", all));

    const R = @FieldType(bridge.Worker.Options.SlotSupplier, "resource_based");
    const core = Worker.coreOptions(valid[0], "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(R{ .minimum_slots = 1, .maximum_slots = 2, .ramp_throttle_ms = 0, .target_memory_usage = 0.8, .target_cpu_usage = 0.9 }, core.tuner.workflow.resource_based);
    try testing.expectEqual(1000, core.max_cached_workflows);
}

test "a worker with a tuner and a max_concurrent_*_executions option refuses to run" {
    var client = undefinedClient(); // rejected before the client is used; only its logger is read
    var w = try Worker.init(testing.allocator, testing.io, &client, "tuned", .{ .tuner = .{}, .max_concurrent_activity_executions = 10 });
    defer w.deinit();
    try w.registerActivity(HelloTest.Greet);
    try testing.expectError(error.InvalidOptions, w.run());
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
}

test "poller behaviors and the poll ratio reach the core options of all three poller kinds" {
    const autoscaling: PollerBehavior = .{ .autoscaling = .{ .minimum = 2, .maximum = 20, .initial = 4 } };
    const options: Options = .{
        .max_concurrent_workflow_task_pollers = 3,
        .max_concurrent_activity_task_pollers = 4,
        .max_concurrent_nexus_task_pollers = 5,
        .workflow_task_poller_behavior = autoscaling,
        .activity_task_poller_behavior = .{ .autoscaling = .{} },
        .nexus_task_poller_behavior = .{ .autoscaling = .{ .minimum = 1, .maximum = 1, .initial = 1 } },
        .nonsticky_to_sticky_poll_ratio = 0.5,
    };
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = true };
    try Worker.checkOptions(.{}, options, "q", all);
    const core = Worker.coreOptions(options, "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(bridge.Worker.Options.PollerBehavior{ .autoscaling = .{ .minimum = 2, .maximum = 20, .initial = 4 } }, core.workflow_task_pollers);
    try testing.expectEqual(bridge.Worker.Options.PollerBehavior{ .autoscaling = .{ .minimum = 1, .maximum = 100, .initial = 5 } }, core.activity_task_pollers);
    try testing.expectEqual(bridge.Worker.Options.PollerBehavior{ .autoscaling = .{ .minimum = 1, .maximum = 1, .initial = 1 } }, core.nexus_task_pollers);
    try testing.expectEqual(0.5, core.nonsticky_to_sticky_poll_ratio);

    // Session queues poll the way the main queue polls activities.
    const session = Worker.sessionCoreOptions(core, "q@host", .{ .fixed = 42 });
    try testing.expectEqual(core.activity_task_pollers, session.activity_task_pollers);

    // A simple maximum overrides the legacy field too.
    const simple: Options = .{
        .max_concurrent_workflow_task_pollers = 3,
        .max_concurrent_activity_task_pollers = 4,
        .max_concurrent_nexus_task_pollers = 5,
        .workflow_task_poller_behavior = .{ .simple_maximum = 7 },
        .activity_task_poller_behavior = .{ .simple_maximum = 8 },
        .nexus_task_poller_behavior = .{ .simple_maximum = 9 },
    };
    try Worker.checkOptions(.{}, simple, "q", all);
    const simple_core = Worker.coreOptions(simple, "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(bridge.Worker.Options.PollerBehavior{ .simple_maximum = 7 }, simple_core.workflow_task_pollers);
    try testing.expectEqual(bridge.Worker.Options.PollerBehavior{ .simple_maximum = 8 }, simple_core.activity_task_pollers);
    try testing.expectEqual(bridge.Worker.Options.PollerBehavior{ .simple_maximum = 9 }, simple_core.nexus_task_pollers);
    try testing.expectEqual(0.2, simple_core.nonsticky_to_sticky_poll_ratio);

    // Without a Nexus service the core still gets its one Nexus poller, whatever is set.
    const no_nexus: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = false };
    try Worker.checkOptions(.{}, options, "q", no_nexus);
    const without = Worker.coreOptions(options, "ns", "q", .{ .none = .{} }, no_nexus);
    try testing.expectEqual(bridge.Worker.Options.PollerBehavior{ .simple_maximum = 1 }, without.nexus_task_pollers);
    try testing.expectEqual(core.workflow_task_pollers, without.workflow_task_pollers);
    try testing.expectEqual(core.activity_task_pollers, without.activity_task_pollers);
}

test "invalid poller behaviors and poll ratios are rejected, whatever is registered" {
    const registrations = [_]Worker.Registered{
        .{ .workflows = true, .activities = true, .nexus = true },
        .{ .workflows = false, .activities = false, .nexus = false },
    };
    const bad = [_]PollerBehavior{
        .{ .simple_maximum = 0 },
        .{ .autoscaling = .{ .minimum = 0, .maximum = 10, .initial = 1 } },
        .{ .autoscaling = .{ .minimum = 0, .maximum = 0, .initial = 0 } },
        .{ .autoscaling = .{ .minimum = 5, .maximum = 4, .initial = 4 } },
        .{ .autoscaling = .{ .minimum = 2, .maximum = 10, .initial = 1 } },
        .{ .autoscaling = .{ .minimum = 2, .maximum = 10, .initial = 11 } },
    };
    for (registrations) |registered| {
        for (bad) |b| {
            try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, .{ .workflow_task_poller_behavior = b }, "q", registered));
            try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, .{ .activity_task_poller_behavior = b }, "q", registered));
            try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, .{ .nexus_task_poller_behavior = b }, "q", registered));
        }
        for ([_]f32{ -0.01, 1.01, std.math.nan(f32), std.math.inf(f32), -std.math.inf(f32) }) |ratio| {
            try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, .{ .nonsticky_to_sticky_poll_ratio = ratio }, "q", registered));
        }

        const good = [_]PollerBehavior{
            .{ .simple_maximum = 1 },
            .{ .autoscaling = .{} },
            .{ .autoscaling = .{ .minimum = 1, .maximum = 1, .initial = 1 } },
            .{ .autoscaling = .{ .minimum = 2, .maximum = 10, .initial = 2 } },
            .{ .autoscaling = .{ .minimum = 2, .maximum = 10, .initial = 10 } },
        };
        for (good) |g| try Worker.checkOptions(.{}, .{ .workflow_task_poller_behavior = g, .activity_task_poller_behavior = g, .nexus_task_poller_behavior = g }, "q", registered);
        for ([_]f32{ 0, 1, 0.5 }) |ratio| try Worker.checkOptions(.{}, .{ .nonsticky_to_sticky_poll_ratio = ratio }, "q", registered);
    }
}

test "session queues get the heartbeat throttling but not the per-second limits" {
    const options: Options = .{
        .identity = "id-1",
        .max_concurrent_activity_task_pollers = 4,
        .max_activities_per_second = 1.5,
        .max_task_queue_activities_per_second = 2.5,
        .default_heartbeat_throttle_interval = .fromSeconds(4),
        .max_heartbeat_throttle_interval = .fromSeconds(9),
        .graceful_shutdown_period = .fromSeconds(6),
        .sessions = .{},
    };
    const registered: Worker.Registered = .{ .workflows = false, .activities = true, .nexus = false };
    try Worker.checkOptions(.{}, options, "q", registered);
    const session = Worker.sessionCoreOptions(Worker.coreOptions(options, "ns", "q", .{ .none = .{} }, registered), "q@host", .{ .fixed = 42 });
    try testing.expectEqualStrings("ns", session.namespace);
    try testing.expectEqualStrings("q@host", session.task_queue);
    try testing.expectEqualStrings("id-1", session.identity_override);
    try testing.expectEqual(42, session.tuner.activity.fixed);
    try testing.expectEqual(4, session.activity_task_pollers.simple_maximum);
    try testing.expectEqual(4000, session.default_heartbeat_throttle_interval_ms);
    try testing.expectEqual(9000, session.max_heartbeat_throttle_interval_ms);
    try testing.expectEqual(6000, session.graceful_shutdown_period_ms);
    try testing.expectEqual(0, session.max_activities_per_second);
    try testing.expectEqual(0, session.max_task_queue_activities_per_second);
    try testing.expectEqual(bridge.Worker.Options.TaskTypes{ .workflows = false, .local_activities = false, .remote_activities = true, .nexus = false }, session.task_types);
    try testing.expect(!session.disable_payload_error_limit);
}

test "session queues fail oversized payloads as the worker's own queue does" {
    const registered: Worker.Registered = .{ .workflows = false, .activities = true, .nexus = false };
    for ([_]bool{ true, false }) |fail| {
        const options: Options = .{ .fail_oversized_payloads = fail, .sessions = .{} };
        try Worker.checkOptions(.{}, options, "q", registered);
        const core = Worker.coreOptions(options, "ns", "q", .{ .none = .{} }, registered);
        try testing.expectEqual(!fail, core.disable_payload_error_limit);
        try testing.expectEqual(!fail, Worker.sessionCoreOptions(core, "q@host", .{ .fixed = 1 }).disable_payload_error_limit);
    }
}

test "a per-worker activity rate turns eager activities off; without one the reservations pass through" {
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = false };
    const limited = Worker.coreOptions(.{ .max_activities_per_second = 1, .max_eager_activity_reservations_per_workflow_task = 5 }, "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(0, limited.max_eager_activity_reservations_per_workflow_task);
    const unlimited = Worker.coreOptions(.{ .max_eager_activity_reservations_per_workflow_task = 5, .max_task_queue_activities_per_second = 1 }, "ns", "q", .{ .none = .{} }, all);
    try testing.expectEqual(5, unlimited.max_eager_activity_reservations_per_workflow_task);
}

test "durations the core takes in milliseconds are truncated, and saturate when too long" {
    try testing.expectEqual(1, Worker.millis(.fromMicroseconds(1999)));
    try testing.expectEqual(0, Worker.millis(.zero));
    try testing.expectEqual(std.math.maxInt(u64), Worker.millis(.max));
}

test "invalid worker options are rejected before the worker starts" {
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = false };
    const invalid = [_]Options{
        .{ .max_activities_per_second = 0 },
        .{ .max_activities_per_second = -1 },
        .{ .max_activities_per_second = std.math.nan(f64) },
        .{ .max_activities_per_second = std.math.inf(f64) },
        // The core's poll spacing, 1/rate seconds, would overflow.
        .{ .max_activities_per_second = 1e-25 },
        .{ .max_activities_per_second = 0x1p-64 },
        // Two spacings past now would overflow the core's monotonic instant.
        .{ .max_activities_per_second = 1e-19 },
        .{ .max_activities_per_second = 1 / Worker.max_poll_spacing_seconds },
        .{ .max_task_queue_activities_per_second = 0 },
        .{ .max_task_queue_activities_per_second = -0.5 },
        .{ .max_task_queue_activities_per_second = std.math.nan(f64) },
        .{ .sticky_schedule_to_start_timeout = .fromMilliseconds(-1) },
        .{ .default_heartbeat_throttle_interval = .fromMilliseconds(-1) },
        .{ .max_heartbeat_throttle_interval = .fromSeconds(-1) },
        .{ .default_heartbeat_throttle_interval = .fromSeconds(61) },
        .{ .default_heartbeat_throttle_interval = .fromSeconds(5), .max_heartbeat_throttle_interval = .fromSeconds(4) },
        .{ .poll_activity_tasks = false, .sessions = .{} },
        .{ .workflow_stack_size = 0 },
        .{ .workflow_stack_size = min_workflow_stack_size - 1 },
        .{ .workflow_stack_size = std.math.maxInt(usize) },
    };
    for (invalid) |options| try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, options, "q", all));
    // Activities that could run only as local activities need a workflow to call them.
    try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, .{ .poll_activity_tasks = false }, "q", .{ .workflows = false, .activities = true, .nexus = false }));

    const valid = [_]Options{
        .{ .max_activities_per_second = 0.001, .max_task_queue_activities_per_second = 1e6 },
        .{ .max_activities_per_second = 1e-18, .max_task_queue_activities_per_second = 1e-25 },
        .{ .max_activities_per_second = 0x1.0000000000001p-61 },
        .{ .sticky_schedule_to_start_timeout = .zero, .default_heartbeat_throttle_interval = .zero, .max_heartbeat_throttle_interval = .zero },
        .{ .default_heartbeat_throttle_interval = .fromSeconds(60) },
        .{ .poll_activity_tasks = false },
        .{ .workflow_stack_size = min_workflow_stack_size },
    };
    for (valid) |options| try Worker.checkOptions(.{}, options, "q", all);
    try Worker.checkOptions(.{}, .{ .poll_activity_tasks = false }, "q", .{ .workflows = false, .activities = false, .nexus = true });
}

const PluginTest = struct {
    /// What the hooks did, in order: "<tag> configure", "<tag> in", "<tag> out".
    trace: std.ArrayList(u8) = .empty,
    trace_buf: [64]u8 = undefined,

    fn init(t: *PluginTest) void {
        t.trace = .initBuffer(&t.trace_buf);
    }

    const Hooked = struct {
        test_state: *PluginTest,
        tag: u8,
        call_next: u8 = 1,
        refuse: ?Plugin.ConfigureError = null,

        fn configure(ptr: ?*anyopaque, arena: Allocator, _: []const u8, options: *Options) Plugin.ConfigureError!void {
            const h: *Hooked = @ptrCast(@alignCast(ptr.?));
            h.test_state.trace.appendAssumeCapacity(h.tag);
            if (h.refuse) |err| return err;
            // Each hook sees what the one before it left.
            options.identity = try arena.print("{s}{c}", .{ options.identity, h.tag });
        }

        fn runWorker(ptr: ?*anyopaque, _: *Worker, next: Plugin.Next) Worker.RunError!void {
            const h: *Hooked = @ptrCast(@alignCast(ptr.?));
            h.test_state.trace.appendAssumeCapacity(h.tag);
            defer h.test_state.trace.appendAssumeCapacity(std.ascii.toUpper(h.tag));
            if (h.call_next == 0) return error.ConnectFailed;
            var result = next.run();
            for (1..h.call_next) |_| result = next.run();
            return result;
        }

        fn plugin(h: *Hooked, name: []const u8) Plugin {
            return .{ .name = name, .version = "v", .ptr = h, .configureWorker = configure, .runWorker = runWorker };
        }
    };
};

test "Worker.init applies the client's plugins, then its own, once per name, and the core options carry every name and version" {
    var t: PluginTest = .{};
    t.init();
    var a: PluginTest.Hooked = .{ .test_state = &t, .tag = 'a' };
    var b: PluginTest.Hooked = .{ .test_state = &t, .tag = 'b' };
    var c: PluginTest.Hooked = .{ .test_state = &t, .tag = 'c' };
    var client = undefinedClient();
    client.namespace = @constCast("ns");
    const client_plugins = [_]Plugin{ a.plugin("a"), .{ .name = "info-only", .version = "9.9" } };
    client.plugins = &client_plugins;
    var b_name = "b".*;
    const own = [_]Plugin{ b.plugin(&b_name), c.plugin("a"), b.plugin("b") };
    var w = try Worker.init(testing.allocator, testing.io, &client, "q", .{ .identity = "id-", .plugins = &own });
    defer w.deinit();
    b_name = "x".*; // copied

    try testing.expectEqualStrings("ab", t.trace.items);
    try testing.expectEqualStrings("id-ab", w.options.identity);
    try testing.expectEqual(@as(usize, 3), w.plugins.len);
    try testing.expectEqual(w.plugins.ptr, w.options.plugins.ptr);

    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = false };
    const core = w.mainCoreOptions(.{ .none = .{} }, all);
    const want = [_]bridge.Worker.Options.Plugin{ .{ .name = "a", .version = "v" }, .{ .name = "info-only", .version = "9.9" }, .{ .name = "b", .version = "v" } };
    try testing.expectEqual(want.len, core.plugins.len);
    for (want, core.plugins) |expected, got| {
        try testing.expectEqualStrings(expected.name, got.name);
        try testing.expectEqualStrings(expected.version, got.version);
    }
    try testing.expectEqualStrings("id-ab", core.identity_override);
    const session = Worker.sessionCoreOptions(core, "q@host", .{ .fixed = 1 });
    try testing.expectEqual(core.plugins.ptr, session.plugins.ptr);
    try testing.expectEqual(core.plugins.len, session.plugins.len);

    // Without plugins the core options report none.
    var bare = undefinedClient();
    bare.namespace = @constCast("ns");
    var plain = try Worker.init(testing.allocator, testing.io, &bare, "q", .{});
    defer plain.deinit();
    try testing.expectEqual(@as(usize, 0), plain.mainCoreOptions(.{ .none = .{} }, all).plugins.len);
}

test "Worker.init returns a plugin's configureWorker error and frees what the plugins allocated" {
    var t: PluginTest = .{};
    t.init();
    var a: PluginTest.Hooked = .{ .test_state = &t, .tag = 'a' };
    var b: PluginTest.Hooked = .{ .test_state = &t, .tag = 'b', .refuse = error.InvalidOptions };
    var c: PluginTest.Hooked = .{ .test_state = &t, .tag = 'c' };
    var recorder: @import("testing.zig").LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var client = undefinedClient();
    client.logger = recorder.sink();
    const plugins = [_]Plugin{ a.plugin("a"), b.plugin("b"), c.plugin("c") };
    try testing.expectError(error.InvalidOptions, Worker.init(testing.allocator, testing.io, &client, "q", .{ .plugins = &plugins }));
    try testing.expectEqualStrings("ab", t.trace.items);
    b.refuse = error.OutOfMemory;
    try testing.expectError(error.OutOfMemory, Worker.init(testing.allocator, testing.io, &client, "q", .{ .plugins = &plugins }));

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try recorder.records(arena.allocator());
    try testing.expectEqual(@as(usize, 2), records.len);
    try testing.expectEqualStrings("creating the worker for task queue q failed: plugin \"b\" returned error.InvalidOptions from configureWorker", records[0].message);
    try testing.expectEqualStrings("creating the worker for task queue q failed: plugin \"b\" returned error.OutOfMemory from configureWorker", records[1].message);
}

test "run runs inside the plugins' runWorker hooks, the first outermost, and a hook that skips next fails the start" {
    var t: PluginTest = .{};
    t.init();
    var a: PluginTest.Hooked = .{ .test_state = &t, .tag = 'a' };
    var b: PluginTest.Hooked = .{ .test_state = &t, .tag = 'b' };
    var recorder: @import("testing.zig").LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var client = undefinedClient(); // the run is refused before the client is used
    client.logger = recorder.sink();
    const plugins = [_]Plugin{ a.plugin("a"), .{ .name = "no hooks" }, b.plugin("b") };
    // An invalid option: `run` itself returns InvalidOptions before it uses the client.
    var w = try Worker.init(testing.allocator, testing.io, &client, "q", .{ .plugins = &plugins, .workflow_stack_size = 0 });
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    t.trace.clearRetainingCapacity();

    try testing.expectError(error.InvalidOptions, w.run());
    try testing.expectEqualStrings("abBA", t.trace.items);
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());

    // In the background too.
    t.trace.clearRetainingCapacity();
    var running = try w.runInBackground();
    try testing.expectError(error.InvalidOptions, running.await(testing.io));
    try testing.expectEqualStrings("abBA", t.trace.items);

    // A hook that returns without calling next: nothing runs, the start is settled as failed.
    t.trace.clearRetainingCapacity();
    b.call_next = 0;
    try testing.expectError(error.ConnectFailed, w.run());
    try testing.expectEqualStrings("abBA", t.trace.items);
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());

    // A second call of next runs nothing more.
    t.trace.clearRetainingCapacity();
    b.call_next = 1;
    a.call_next = 2;
    try testing.expectError(error.InvalidOptions, w.run());
    try testing.expectEqualStrings("abBA", t.trace.items);
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try recorder.records(arena.allocator());
    try testing.expectEqualStrings("running the worker for task queue q failed: plugin \"a\" called next.run() a second time in its runWorker; call it at most once", records[records.len - 1].message);
}

test "a zero slot count is rejected, and a count of one is accepted" {
    inline for (.{ "max_concurrent_workflow_task_executions", "max_concurrent_activity_executions", "max_concurrent_local_activity_executions", "max_concurrent_nexus_task_executions" }) |name| {
        // Registration does not matter: a 0 is refused even for a kind of task the worker
        // will not poll.
        for ([_]bool{ false, true }) |with_nexus| {
            const registered: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = with_nexus };
            var options: Options = .{};
            @field(options, name) = 0;
            var sink: RecordingSink = .{};
            defer sink.deinit();
            try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{ .sink = sink.sink() }, options, "q", registered));
            try testing.expectEqual(1, sink.records.items.len);
            try testing.expectEqual(1, sink.countAt(.warn, "worker for task queue q: " ++ name ++ " must be positive", &.{}));
            @field(options, name) = 1;
            // A single workflow slot needs the cache off; see "a single workflow slot is
            // refused while the cache is on".
            if (comptime std.mem.eql(u8, name, "max_concurrent_workflow_task_executions")) options.max_cached_workflows = 0;
            try Worker.checkOptions(.{}, options, "q", registered);
        }
    }
    // A zero cache size turns the cache off; it is not a slot count.
    try Worker.checkOptions(.{}, .{ .max_cached_workflows = 0 }, "q", .{ .workflows = true, .activities = true, .nexus = false });
}

test "a single workflow slot is refused while the cache is on" {
    const msg = "worker for task queue q: max_concurrent_workflow_task_executions is 1; it must be at least 2 while max_cached_workflows is above 0";
    // Registration does not matter, as for the core's own rule.
    for ([_]bool{ false, true }) |with_workflows| {
        const registered: Worker.Registered = .{ .workflows = with_workflows, .activities = true, .nexus = false };
        const refused = [_]Options{
            .{ .max_concurrent_workflow_task_executions = 1 },
            .{ .max_concurrent_workflow_task_executions = 1, .max_cached_workflows = 1 },
        };
        for (refused) |options| {
            var sink: RecordingSink = .{};
            defer sink.deinit();
            try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{ .sink = sink.sink() }, options, "q", registered));
            try testing.expectEqual(1, sink.records.items.len);
            try testing.expectEqual(1, sink.countAt(.warn, msg, &.{}));
        }
        const accepted = [_]Options{
            .{ .max_concurrent_workflow_task_executions = 1, .max_cached_workflows = 0 },
            .{ .max_concurrent_workflow_task_executions = 2 },
            .{ .max_concurrent_workflow_task_executions = 2, .max_cached_workflows = 1 },
        };
        for (accepted) |options| {
            var sink: RecordingSink = .{};
            defer sink.deinit();
            try Worker.checkOptions(.{ .sink = sink.sink() }, options, "q", registered);
            try testing.expectEqual(0, sink.records.items.len);
        }
    }
}

test "run returns InvalidOptions for an invalid option, before it uses the client" {
    var client = undefinedClient(); // rejected before the client is used; only its logger is read
    const invalid = [_]Options{
        .{ .max_activities_per_second = std.math.nan(f64) },
        .{ .max_heartbeat_throttle_interval = .fromSeconds(-1) },
        .{ .poll_activity_tasks = false, .sessions = .{} },
        .{ .workflow_task_poller_behavior = .{ .simple_maximum = 0 } },
        .{ .activity_task_poller_behavior = .{ .autoscaling = .{ .minimum = 3, .maximum = 2, .initial = 2 } } },
        .{ .nexus_task_poller_behavior = .{ .autoscaling = .{ .initial = 101 } } },
        .{ .nonsticky_to_sticky_poll_ratio = std.math.nan(f32) },
        .{ .workflow_stack_size = 0 },
        .{ .max_concurrent_local_activity_executions = 0 },
        .{ .max_concurrent_workflow_task_executions = 0 },
        .{ .max_concurrent_workflow_task_executions = 1 },
    };
    for (invalid) |options| {
        var w = try Worker.init(testing.allocator, testing.io, &client, "invalid", options);
        defer w.deinit();
        try w.registerWorkflow(HelloTest.Hello);
        try w.registerActivity(HelloTest.Greet);
        try testing.expectError(error.InvalidOptions, w.run());
        try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    }
}

const LocalOnlyTest = struct {
    var active: std.atomic.Value(u32) = .init(0);
    var most_active: std.atomic.Value(u32) = .init(0);

    fn track(ctx: *activity.Context, name: []const u8) ![]const u8 {
        const now = active.fetchAdd(1, .acq_rel) + 1;
        _ = most_active.fetchMax(now, .acq_rel);
        defer _ = active.fetchSub(1, .acq_rel);
        try ctx.io().sleep(.fromMilliseconds(300), .awake);
        return ctx.allocator().print("Hello {s}!", .{name});
    }
    const Track = activity.Def("Track", track);

    fn twoLocal(ctx: *workflow.Context) ![]const u8 {
        const options: workflow.LocalActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
        const a = ctx.executeLocalActivity(Track, options, .{"a"});
        const b = ctx.executeLocalActivity(Track, options, .{"b"});
        return ctx.allocator().print("{s} {s}", .{ try a.get(), try b.get() });
    }
    const TwoLocal = workflow.Def("TwoLocal", twoLocal);

    fn twoRemote(ctx: *workflow.Context) ![]const u8 {
        const options: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
        const a = ctx.executeActivity(Track, options, .{"a"});
        const b = ctx.executeActivity(Track, options, .{"b"});
        return ctx.allocator().print("{s} {s}", .{ try a.get(), try b.get() });
    }
    const TwoRemote = workflow.Def("TwoRemote", twoRemote);

    /// Runs `Track` as a local activity, then as a regular one, and reports how each ended.
    fn localThenRemote(ctx: *workflow.Context) ![]const u8 {
        const local = try ctx.executeLocalActivity(Track, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"local"}).get();
        const remote = ctx.executeActivity(Track, .{
            .schedule_to_start_timeout = .fromSeconds(1),
            .start_to_close_timeout = .fromSeconds(10),
        }, .{"remote"});
        const outcome: []const u8 = if (remote.get()) |_| "completed" else |err| switch (err) {
            error.ActivityFailed => outcome: {
                const cause = failure_mod.rootCause(remote.failure().?);
                const info = cause.failure_info orelse break :outcome "failed";
                break :outcome switch (info) {
                    .timeout_failure_info => |t| @tagName(t.timeout_type),
                    else => "failed",
                };
            },
            else => |e| return e,
        };
        return ctx.allocator().print("{s}; remote: {s}", .{ local, outcome });
    }
    const LocalThenRemote = workflow.Def("LocalThenRemote", localThenRemote);

    fn start(task_queue: []const u8, options: Options, comptime Workflow: type) ![]const u8 {
        active.store(0, .release);
        most_active.store(0, .release);
        const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
        defer rt.deinit();
        var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
        defer server.shutdown(testing.io, null) catch {
            // best-effort shutdown
        };
        var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
        defer client.close();

        var w = try Worker.init(testing.allocator, testing.io, &client, task_queue, options);
        defer w.deinit();
        try w.registerWorkflow(Workflow);
        try w.registerActivity(Track);
        var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
        defer {
            w.stop();
            running.await(testing.io) catch {
                // best-effort worker shutdown
            };
        }
        try w.waitUntilRunning();

        var run = try client.executeWorkflow(Workflow, .{ .task_queue = task_queue }, .{});
        defer run.deinit();
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        return testing.allocator.dupe(u8, try run.get(arena.allocator()));
    }
};

test "one local activity slot runs local activities one at a time" {
    const result = try LocalOnlyTest.start("one-local-slot", .{ .max_concurrent_local_activity_executions = 1 }, LocalOnlyTest.TwoLocal);
    defer testing.allocator.free(result);
    try testing.expectEqualStrings("Hello a! Hello b!", result);
    try testing.expectEqual(1, LocalOnlyTest.most_active.load(.acquire));
}

/// An activity slot supplier with one slot. A freed slot goes to the oldest waiting
/// reservation, unless `hold` is set, which leaves waiting reservations for the core to cancel.
const OneSlotSupplier = struct {
    mutex: std.atomic.Mutex = .unlocked,
    free: bool = true,
    hold: bool = false,
    next_permit: usize = 1,
    pending: [16]SlotReservation = undefined,
    pending_len: usize = 0,
    granted: usize = 0,
    reserved: usize = 0,
    canceled: usize = 0,
    used: usize = 0,
    released: usize = 0,
    /// Set by a callback that saw something the test must fail on.
    wrong: ?[]const u8 = null,

    /// A supplier never called, for tests that only translate options.
    const unused: CustomSlotSupplier = .{ .ptr = null, .vtable = &vtable };

    const vtable: CustomSlotSupplier.VTable = .{
        .reserve = reserve,
        .cancelReserve = cancelReserve,
        .tryReserve = tryReserve,
        .markUsed = markUsed,
        .release = release,
        .availableSlots = availableSlots,
    };

    fn supplier(s: *OneSlotSupplier) CustomSlotSupplier {
        return .{ .ptr = s, .vtable = &vtable };
    }

    fn of(ptr: ?*anyopaque) *OneSlotSupplier {
        return @ptrCast(@alignCast(ptr.?));
    }

    fn lock(s: *OneSlotSupplier) void {
        while (!s.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn check(s: *OneSlotSupplier, ctx: SlotReserveContext) void {
        if (ctx.slot_type != .activity) s.wrong = "a reservation for another slot type";
        if (!std.mem.eql(u8, ctx.task_queue, "custom-slots")) s.wrong = "a reservation for another task queue";
    }

    /// Takes the free slot; the caller holds the lock.
    fn take(s: *OneSlotSupplier) SlotPermit {
        s.free = false;
        s.granted += 1;
        defer s.next_permit += 1;
        return @fromBackingInt(@intCast(s.next_permit));
    }

    fn reserve(ptr: ?*anyopaque, ctx: SlotReserveContext, reservation: SlotReservation) void {
        const s = of(ptr);
        s.lock();
        defer s.mutex.unlock();
        s.check(ctx);
        s.reserved += 1;
        if (s.free and !s.hold) {
            const permit: SlotPermit = @fromBackingInt(@intCast(s.next_permit));
            if (reservation.complete(permit)) _ = s.take();
            return;
        }
        if (s.pending_len == s.pending.len) {
            s.wrong = "more waiting reservations than the test expects";
            return;
        }
        s.pending[s.pending_len] = reservation;
        s.pending_len += 1;
    }

    fn cancelReserve(ptr: ?*anyopaque, reservation: SlotReservation) void {
        const s = of(ptr);
        s.lock();
        defer s.mutex.unlock();
        s.canceled += 1;
        for (s.pending[0..s.pending_len], 0..) |p, i| if (p.eql(reservation)) {
            @memmove(s.pending[i .. s.pending_len - 1], s.pending[i + 1 .. s.pending_len]);
            s.pending_len -= 1;
            return;
        };
    }

    fn tryReserve(ptr: ?*anyopaque, ctx: SlotReserveContext) ?SlotPermit {
        const s = of(ptr);
        s.lock();
        defer s.mutex.unlock();
        s.check(ctx);
        return if (s.free and !s.hold) s.take() else null;
    }

    fn markUsed(ptr: ?*anyopaque, _: SlotPermit, info: SlotInfo) void {
        const s = of(ptr);
        s.lock();
        defer s.mutex.unlock();
        s.used += 1;
        if (info != .activity or !std.mem.eql(u8, info.activity.activity_type, "Track")) s.wrong = "markUsed for another activity";
    }

    fn release(ptr: ?*anyopaque, _: SlotPermit, _: ?SlotInfo) void {
        const s = of(ptr);
        s.lock();
        defer s.mutex.unlock();
        s.released += 1;
        s.free = true;
        while (s.free and !s.hold and s.pending_len > 0) {
            const next = s.pending[0];
            @memmove(s.pending[0 .. s.pending_len - 1], s.pending[1..s.pending_len]);
            s.pending_len -= 1;
            // false: the core canceled it first; its cancelReserve finds it gone.
            if (next.complete(@fromBackingInt(@intCast(s.next_permit)))) _ = s.take();
        }
    }

    fn availableSlots(ptr: ?*anyopaque) ?usize {
        const s = of(ptr);
        s.lock();
        defer s.mutex.unlock();
        return @intFromBool(s.free);
    }

    fn waiting(s: *OneSlotSupplier) usize {
        s.lock();
        defer s.mutex.unlock();
        return s.pending_len;
    }
};

test "a worker whose custom activity supplier grants one slot runs two activities one after the other" {
    LocalOnlyTest.active.store(0, .release);
    LocalOnlyTest.most_active.store(0, .release);
    const free_calls_before = bridge.slot_supplier.free_calls.load(.seq_cst);
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var slots: OneSlotSupplier = .{};
    {
        var w = try Worker.init(testing.allocator, testing.io, &client, "custom-slots", .{ .tuner = .{ .activity = .{ .custom = slots.supplier() } } });
        defer w.deinit();
        try w.registerWorkflow(LocalOnlyTest.TwoRemote);
        try w.registerActivity(LocalOnlyTest.Track);
        var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
        var stopped = false;
        defer if (!stopped) {
            w.stop();
            running.await(testing.io) catch {};
        };
        try w.waitUntilRunning();

        var run = try client.executeWorkflow(LocalOnlyTest.TwoRemote, .{ .task_queue = "custom-slots" }, .{});
        defer run.deinit();
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        try testing.expectEqualStrings("Hello a! Hello b!", try run.get(arena.allocator()));

        // The poller that holds the slot polls on; the other waits for a slot. Shutdown must
        // cancel that reservation, so freed slots go to no one from here on.
        const deadline = Io.Clock.awake.now(testing.io).addDuration(.fromSeconds(30));
        while (slots.waiting() == 0) {
            if (deadline.durationTo(Io.Clock.awake.now(testing.io)).nanoseconds <= 0) return error.TestNoWaitingReservation;
            try testing.io.sleep(.fromMilliseconds(20), .awake);
        }
        {
            slots.lock();
            defer slots.mutex.unlock();
            slots.hold = true;
        }
        w.stop();
        stopped = true;
        try running.await(testing.io);
    }

    // The worker has stopped: no callback runs any more, so the counts are final.
    try testing.expectEqual(null, slots.wrong);
    try testing.expectEqual(1, LocalOnlyTest.most_active.load(.acquire));
    try testing.expectEqual(2, slots.used);
    try testing.expect(slots.granted >= 2);
    try testing.expectEqual(slots.granted, slots.released);
    try testing.expect(slots.canceled >= 1);
    try testing.expectEqual(0, slots.pending_len);
    try testing.expectEqual(free_calls_before, bridge.slot_supplier.free_calls.load(.seq_cst));
}

// A client forwards sdk-core's logs by default (`core_log_level`), and its runtime then
// keeps a freed core worker until the client closes. The worker's slot supplier adapters
// were allocated from the Worker's allocator and kept with it, so a Worker's allocator still
// held memory after `deinit`, freed only at `Client.close`: an allocator that ends with the
// Worker (an arena, one checked for leaks) is then freed through after it is gone.
/// A `FailingAllocator` behind a lock, for a Worker's allocator, which several threads use
/// at once. The lock is a spin lock: the counters are all it guards.
const LockedFailing = struct {
    failing: std.testing.FailingAllocator,
    mutex: std.atomic.Mutex = .unlocked,

    fn allocator(l: *LockedFailing) Allocator {
        return .{ .ptr = l, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn lock(ctx: *anyopaque) *LockedFailing {
        const l: *LockedFailing = @ptrCast(@alignCast(ctx));
        while (!l.mutex.tryLock()) std.atomic.spinLoopHint();
        return l;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const l = lock(ctx);
        defer l.mutex.unlock();
        return l.failing.allocator().rawAlloc(len, alignment, ra);
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const l = lock(ctx);
        defer l.mutex.unlock();
        return l.failing.allocator().rawResize(memory, alignment, new_len, ra);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const l = lock(ctx);
        defer l.mutex.unlock();
        return l.failing.allocator().rawRemap(memory, alignment, new_len, ra);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const l = lock(ctx);
        defer l.mutex.unlock();
        l.failing.allocator().rawFree(memory, alignment, ra);
    }
};

test "a worker with a resource-based activity supplier runs a workflow and its activity" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    // Whatever the host's load, the minimum slot is handed out, so the activity runs.
    var w = try Worker.init(testing.allocator, testing.io, &client, "resource-slots", .{ .tuner = .{
        .resource_targets = .{ .target_memory_usage = 0.9, .target_cpu_usage = 0.9 },
        .workflow = .{ .fixed = 10 },
        .activity = .{ .resource_based = .{ .minimum_slots = 1, .maximum_slots = 20 } },
    } });
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    var stopped = false;
    defer if (!stopped) {
        w.stop();
        running.await(testing.io) catch {};
    };
    try w.waitUntilRunning();

    var run = try client.executeWorkflow(HelloTest.Hello, .{ .task_queue = "resource-slots" }, .{"Temporal"});
    defer run.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));
    w.stop();
    stopped = true;
    try running.await(testing.io);
}

const ResourceLocalActivityTest = struct {
    fn greetLocally(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        return ctx.executeLocalActivity(HelloTest.Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
    }
    const GreetLocally = workflow.Def("GreetLocally", greetLocally);

    const Run = struct {
        result: Worker.RunError!void = {},
        done: Io.Event = .unset,
        fn run(r: *@This(), worker: *Worker) void {
            r.result = worker.run();
            r.done.set(testing.io);
        }
    };
};

// sdk-core does not cancel a local activity's slot reservation at shutdown: it waits for the
// supplier to grant it. A resource-based supplier with no minimum slots grants nothing while
// the host is above its targets, so a worker stopped with a local activity waiting for a slot
// never returns from `run`. Targets of 0 keep this host above them for the whole test. Fixed
// either by rejecting such a supplier in `checkOptions` or by `run` returning after `stop`.
test "a worker stopped while a resource-based supplier without minimum slots holds back a local activity returns from run" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "resource-local-min0", .{ .tuner = .{
        .resource_targets = .{ .target_memory_usage = 0, .target_cpu_usage = 0 },
        .local_activity = .{ .resource_based = .{ .minimum_slots = 0, .maximum_slots = 1 } },
    } });
    defer w.deinit();
    try w.registerWorkflow(ResourceLocalActivityTest.GreetLocally);
    try w.registerActivity(HelloTest.Greet);
    var r: ResourceLocalActivityTest.Run = .{};
    var future = try testing.io.concurrent(ResourceLocalActivityTest.Run.run, .{ &r, &w });
    defer future.await(testing.io);
    w.waitUntilRunning() catch {
        // Rejected before polling: what a fix in checkOptions does.
        r.done.waitUncancelable(testing.io);
        return testing.expectError(error.InvalidOptions, r.result);
    };

    var run = try client.executeWorkflow(ResourceLocalActivityTest.GreetLocally, .{ .task_queue = "resource-local-min0" }, .{"Temporal"});
    defer run.deinit();
    // The workflow task heartbeats while its local activity waits for a slot: once a task has
    // completed, the reservation is pending in the core.
    try PurgeTest.waitForFirstTask(&client, run.id, run.run_id);
    w.stop();
    r.done.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } }) catch |err| switch (err) {
        // The core waits for the slot forever, and nothing can free what the run holds.
        error.Timeout => std.debug.panic("Worker.run did not return within 30 s of stop while a resource-based local activity supplier held back a slot", .{}),
        error.Canceled => |e| return e,
    };
    try r.result;
}

test "a worker with a custom slot supplier holds none of its allocator's memory after deinit" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var slots: OneSlotSupplier = .{};
    // Behind a lock: the poll loops free their cells on different threads, and an unlocked
    // FailingAllocator's counters lose updates then (a poll cell's 96 bytes under load).
    var locked: LockedFailing = .{ .failing = .init(testing.allocator, .{}) };
    const failing = &locked.failing;
    {
        var w = try Worker.init(locked.allocator(), testing.io, &client, "custom-slots", .{ .tuner = .{ .activity = .{ .custom = slots.supplier() } } });
        defer w.deinit();
        try w.registerWorkflow(LocalOnlyTest.TwoRemote);
        try w.registerActivity(LocalOnlyTest.Track);
        var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
        var stopped = false;
        defer if (!stopped) {
            w.stop();
            running.await(testing.io) catch {};
        };
        try w.waitUntilRunning();
        w.stop();
        stopped = true;
        try running.await(testing.io);
    }
    try testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
}

test "a worker that doesn't poll activity tasks runs its activities only as local activities" {
    const result = try LocalOnlyTest.start("local-activities-only", .{ .poll_activity_tasks = false }, LocalOnlyTest.LocalThenRemote);
    defer testing.allocator.free(result);
    try testing.expectEqualStrings("Hello local!; remote: TIMEOUT_TYPE_SCHEDULE_TO_START", result);
}

const RateLimitTest = struct {
    /// When each `Stamp` started, on the awake clock, in start order.
    var started_at: [5]i96 = @splat(0);
    var started: std.atomic.Value(usize) = .init(0);

    fn stamp(ctx: *activity.Context, n: u32) !u32 {
        const i = started.fetchAdd(1, .acq_rel);
        if (i < started_at.len) started_at[i] = Io.Timestamp.now(ctx.io(), .awake).nanoseconds;
        return n;
    }
    const Stamp = activity.Def("Stamp", stamp);

    /// Schedules five activities on the worker's own task queue at once (eager execution
    /// requested, the default) and waits for all of them.
    fn fiveAtOnce(ctx: *workflow.Context) !u32 {
        const options: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
        var pending: [5]@TypeOf(ctx.executeActivity(Stamp, options, .{@as(u32, 0)})) = undefined;
        for (&pending, 0..) |*p, i| p.* = ctx.executeActivity(Stamp, options, .{@as(u32, @intCast(i))});
        var sum: u32 = 0;
        for (&pending) |*p| sum += try p.get();
        return sum;
    }
    const FiveAtOnce = workflow.Def("FiveAtOnce", fiveAtOnce);
};

test "max_activities_per_second also limits activities a workflow task asks to start eagerly" {
    RateLimitTest.started.store(0, .release);
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    // One activity per second, through one poller, with the default eager reservations.
    var w = try Worker.init(testing.allocator, testing.io, &client, "one-activity-per-second", .{
        .max_activities_per_second = 1,
        .max_concurrent_activity_task_pollers = 1,
    });
    defer w.deinit();
    try w.registerWorkflow(RateLimitTest.FiveAtOnce);
    try w.registerActivity(RateLimitTest.Stamp);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    try w.waitUntilRunning();

    var run = try client.executeWorkflow(RateLimitTest.FiveAtOnce, .{ .task_queue = "one-activity-per-second", .execution_timeout = .fromSeconds(30) }, .{});
    defer run.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqual(0 + 1 + 2 + 3 + 4, try run.get(arena.allocator()));
    try testing.expectEqual(5, RateLimitTest.started.load(.acquire));

    // At one per second, five activities can't all start within two seconds, even counting
    // the poll already in flight when they are scheduled. Eagerly started ones bypass the
    // poll limiter, so without this they all start within milliseconds.
    const spread: Io.Duration = .{ .nanoseconds = RateLimitTest.started_at[4] - RateLimitTest.started_at[0] };
    try testing.expect(spread.nanoseconds >= Io.Duration.fromSeconds(2).nanoseconds);
}

test "a max_activities_per_second too small for the core's poll spacing is rejected" {
    // One activity per 1e19 seconds is a poll spacing above the 2^61-second bound
    // (`Worker.max_poll_spacing_seconds`). Accepted, the core would add two spacings to a
    // monotonic instant of signed 64-bit seconds and its activity poller would panic, so
    // `checkOptions` refuses it.
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "one-activity-per-1e19-seconds", .{ .max_activities_per_second = 1e-19 });
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    var awaited = false;
    defer if (!awaited) {
        w.stop();
        running.await(testing.io) catch {};
    };
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    awaited = true;
    try testing.expectError(error.InvalidOptions, running.await(testing.io));
}

// sdk-core reads the storage driver types it is told as Rust &str without checking them, so
// a driver_type that is not UTF-8 was undefined behaviour in the core instead of an error.
test "a storage driver type that is not UTF-8 makes run return InvalidOptions, with the field logged" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var memory: @import("testing.zig").MemoryStorageDriver = .init(testing.allocator, .{});
    defer memory.deinit();
    var driver = memory.driver();
    driver.driver_type = "s3-\xff";
    var recorder: @import("testing.zig").LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{
        .host_port = server.target,
        .logger = recorder.sink(),
        .external_storage = .{ .drivers = &.{driver} },
    });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "storage-driver-type", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try testing.expectError(error.InvalidOptions, w.run());
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const records = try recorder.records(arena.allocator());
    var found = false;
    for (records) |r| {
        if (!std.mem.eql(u8, r.message, "creating the worker for task queue storage-driver-type failed: worker option storage_drivers[0] is not valid UTF-8")) continue;
        try testing.expectEqual(log_mod.Level.err, r.level);
        found = true;
    }
    try testing.expect(found);
}

test "the smallest max_activities_per_second accepted still runs the first activity" {
    // Just inside the bound: the core computes two poll spacings, almost 2^62 seconds, past
    // now without overflowing, and the first poll goes at once.
    const rate: f64 = 0x1.0000000000001p-61;
    try testing.expect(1 / rate < Worker.max_poll_spacing_seconds);
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "slowest-accepted-rate", .{ .max_activities_per_second = rate });
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    try w.waitUntilRunning();

    var run = try client.executeWorkflow(HelloTest.Hello, .{ .task_queue = "slowest-accepted-rate", .execution_timeout = .fromSeconds(10) }, .{"rate"});
    defer run.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualStrings("Hello rate!", try run.get(arena.allocator()));
}

test "versioning options map to the core's strategy, and contradictions are rejected" {
    var client = undefinedClient(); // the strategy reads only the client's logger
    const Pinned = workflow.DefWithOptions("Pinned", HelloTest.hello, .{ .versioning_behavior = .pinned });
    const cases = .{
        .{ Options{}, "none", "" },
        .{ Options{ .build_id = "b1" }, "none", "b1" },
        .{ Options{ .build_id = "b1", .use_build_id_versioning = true }, "legacy_build_id", "b1" },
        .{ Options{ .deployment = .{ .deployment_name = "shop", .build_id = "b2" } }, "deployment", "b2" },
        .{ Options{ .deployment = .{ .deployment_name = "shop", .build_id = "b2", .use_worker_versioning = false } }, "deployment", "b2" },
    };
    inline for (cases) |case| {
        var w = try Worker.init(testing.allocator, testing.io, &client, "versioned", case[0]);
        defer w.deinit();
        try w.registerWorkflow(Pinned);
        const strategy = try w.versioningStrategy();
        try testing.expectEqualStrings(case[1], @tagName(strategy));
        switch (strategy) {
            inline else => |v| try testing.expectEqualStrings(case[2], v.build_id),
        }
    }

    const invalid = [_]Options{
        .{ .use_build_id_versioning = true },
        .{ .build_id = "b1", .deployment = .{ .deployment_name = "shop", .build_id = "b2" } },
        // HelloTest.Hello declares no behavior and the deployment has no default.
        .{ .deployment = .{ .deployment_name = "shop", .build_id = "b2" } },
    };
    for (invalid) |options| {
        var w = try Worker.init(testing.allocator, testing.io, &client, "versioned", options);
        defer w.deinit();
        try w.registerWorkflow(HelloTest.Hello);
        try testing.expectError(error.InvalidOptions, w.versioningStrategy());
    }

    // A default behavior covers workflows that declare none.
    var w = try Worker.init(testing.allocator, testing.io, &client, "versioned", .{ .deployment = .{ .deployment_name = "shop", .build_id = "b2", .default_versioning_behavior = .auto_upgrade } });
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try testing.expectEqual(@as(i32, 2), (try w.versioningStrategy()).deployment.default_versioning_behavior);
}

// Small machines: std.Io.Threaded runs `async` work inline once it has as many busy threads
// as CPUs. Activities must still run concurrently, and the worker must still stop.
const SlowActivities = struct {
    fn nap(ctx: *activity.Context, ms: i64) !void {
        try ctx.io().sleep(.fromMilliseconds(ms), .awake);
    }
    const Nap = activity.Def("Nap", nap);

    fn napsInParallel(ctx: *workflow.Context, n: usize) !void {
        var futures: std.ArrayList(workflow.ActivityFuture(void)) = .empty;
        for (0..n) |_| try futures.append(ctx.allocator(), ctx.executeActivity(Nap, .{ .start_to_close_timeout = .fromSeconds(30) }, .{@as(i64, 1000)}));
        for (futures.items) |f| try f.get();
    }
    const Naps = workflow.Def("Naps", napsInParallel);
};

test "activities run concurrently and the worker stops when async work can't get a thread" {
    var threaded: std.Io.Threaded = .init(testing.allocator, .{ .async_limit = .nothing });
    defer threaded.deinit();
    const io = threaded.io();

    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, io, rt, .{}, null);
    defer server.shutdown(io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, io, &client, "naps", .{});
    defer w.deinit();
    try w.registerWorkflow(SlowActivities.Naps);
    try w.registerActivity(SlowActivities.Nap);
    var running = try io.concurrent(HelloTest.runWorker, .{&w});

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const start = std.Io.Timestamp.now(io, .awake);
    var run = try client.executeWorkflow(SlowActivities.Naps, .{ .task_queue = "naps" }, .{5});
    defer run.deinit();
    try run.get(arena.allocator());
    const elapsed = start.durationTo(std.Io.Timestamp.now(io, .awake));
    w.stop();
    try running.await(io);
    // Five one-second activities in parallel, not in sequence.
    try testing.expect(elapsed.nanoseconds < 4 * std.time.ns_per_s);
}

// An activity task that ran out of memory must still be completed: the core holds its slot
// until it is, and doesn't time it out.
const OutOfMemoryTest = struct {
    /// A result large enough that encoding it needs memory of its own.
    fn fill(ctx: *activity.Context, len: u32) ![]const u8 {
        const result = try ctx.allocator().alloc(u8, len);
        @memset(result, 'x');
        return result;
    }
    const Fill = activity.Def("OutOfMemoryFill", fill);
    const result_len = 64 * 1024;

    const task_queue = "out-of-memory-activities";

    fn start(client: *client_mod.Client, id: []const u8) !client_mod.ActivityHandle([]const u8) {
        return client.executeActivity(Fill, .{
            .id = id,
            .task_queue = task_queue,
            .start_to_close_timeout = .fromSeconds(30),
            .retry_policy = .{ .maximum_attempts = 1 },
        }, .{result_len});
    }

    /// A poll of `core` that the test gives up on after 10 s, shutting the core down, so a
    /// slot that is never released fails the test instead of hanging it.
    const BoundedPoll = struct {
        core: bridge.Worker,
        polled: ?bridge.Worker.Polled = null,
        done: Io.Event = .unset,

        fn run(p: *BoundedPoll) void {
            defer p.done.set(testing.io);
            p.polled = p.core.pollActivityTask(testing.allocator, testing.io, null) catch null;
        }
    };

    fn poll(core: bridge.Worker, shut_down: *bool) !bridge.Worker.Polled {
        var p: BoundedPoll = .{ .core = core };
        var future = try testing.io.concurrent(BoundedPoll.run, .{&p});
        p.done.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } }) catch {
            std.debug.print("no activity task within 10 s: a slot was never released\n", .{});
            core.initiateShutdown();
            shut_down.* = true;
            future.await(testing.io);
            if (p.polled) |polled| complete(core, polled);
            return error.TestUnexpectedResult;
        };
        future.await(testing.io);
        return p.polled orelse error.TestUnexpectedResult;
    }

    const CountingFailures = test_support.CountingFailures;

    /// Completes a task the test holds, as a failure, and frees it.
    fn complete(core: bridge.Worker, polled: bridge.Worker.Polled) void {
        defer polled.deinit();
        const head = ActivityTaskHead.read(polled.bytes()) orelse return;
        var buffer: [failed_activity_completion_len]u8 = undefined;
        const completion = encodeFailedActivityCompletion(&buffer, head.token, .{ .message = "released by the test" }) orelse return;
        core.completeActivityTask(testing.allocator, testing.io, completion, null) catch {
            // best-effort completion on test teardown
        };
    }
};

test "an activity task that runs out of memory anywhere before its completion is failed retryably and its slot released" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{ .extra_args = &@import("testing.zig").DevServer.standalone_activity_args }, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();
    var message: ?[]u8 = null;
    defer if (message) |m| testing.allocator.free(m);
    const core = try bridge.Worker.init(testing.allocator, try client.currentConnection(), .{
        .namespace = "default",
        .task_queue = OutOfMemoryTest.task_queue,
        .task_types = .{ .workflows = false, .remote_activities = true, .local_activities = false, .nexus = false },
        .tuner = .{ .activity = .{ .fixed = 2 } },
    }, &message);
    defer core.deinit();
    var shut_down = false;
    defer {
        if (!shut_down) core.initiateShutdown();
        // The core cancels each task still outstanding; completing them lets it finish.
        while (core.pollActivityTask(testing.allocator, testing.io, null) catch null) |polled| OutOfMemoryTest.complete(core, polled);
        core.finalizeShutdown(testing.allocator, testing.io, null) catch {};
    }
    // The out-of-memory paths log errors; they go to this sink, not to std.log.
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var w = try Worker.init(testing.allocator, testing.io, &client, OutOfMemoryTest.task_queue, .{ .logger = sink.sink() });
    defer w.deinit();
    try w.registerActivity(OutOfMemoryTest.Fill);
    var runner: ActivityRunner = .init(w.activityRunnerOptions());
    defer runner.deinit();
    var to_core: CoreLink = .{ .core = core, .client = &client, .io = testing.io };
    var queue = runner.queue(OutOfMemoryTest.task_queue, to_core.link());

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Each allocation from the poll to the completion fails in turn (with every one after it).
    var sent_from_stack: usize = 0;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        const id = try a.print("out-of-memory-{d}", .{fail_index});
        var handle = try OutOfMemoryTest.start(&client, id);
        defer handle.deinit();
        const polled = try OutOfMemoryTest.poll(core, &shut_down);
        var counting: OutOfMemoryTest.CountingFailures = .{ .failing = .init(testing.allocator, .{ .fail_index = fail_index }) };
        runner.options.gpa = counting.allocator();
        defer runner.options.gpa = testing.allocator;
        queue.receive(polledTask(polled));
        queue.drain();
        runner.options.gpa = testing.allocator;
        try testing.expectEqual(0, runner.running.map.count());
        const result = handle.get(a);
        if (!counting.failing.has_induced_failure) {
            try testing.expectEqual(OutOfMemoryTest.result_len, (try result).len);
            break;
        }
        if (result) |r| {
            // Only the bridge's cell for the completion failed, the last allocation: the
            // completion was sent again with the cell on the stack. An allocation failure
            // swallowed before it would show as a second refusal, the cell's.
            try testing.expectEqual(OutOfMemoryTest.result_len, r.len);
            try testing.expectEqual(1, counting.refused.load(.monotonic));
            sent_from_stack += 1;
            continue;
        } else |err| try testing.expectEqual(error.ActivityFailed, err);
        // Failed retryably, as an activity returning error.OutOfMemory is, wherever the
        // failure hit; never run untracked to a result. The retry policy allows no second
        // attempt, so the server reports the failure.
        const f = handle.failure().?;
        if (fail_index == 0) try testing.expectEqualStrings("the worker ran out of memory receiving the activity task", f.message);
        const info = f.failure_info.?.application_failure_info;
        try testing.expectEqualStrings("OutOfMemory", info.type);
        try testing.expect(!info.non_retryable);
    }
    // The sweep reached the last allocation, the bridge's cell, at least once.
    try testing.expect(sent_from_stack > 0);
    // Each path that runs out of memory was reached.
    inline for (.{ "receiving an activity task", "decoding an activity task", "tracking an activity for cancellation", "reporting an activity" }) |what|
        try testing.expect(sink.countAt(.err, "Out of memory " ++ what ++ "; failing it as retryable so the server retries it", &.{}) > 0);

    // Both slots are free: two activities run at once.
    var first = try OutOfMemoryTest.start(&client, "out-of-memory-held-1");
    defer first.deinit();
    var second = try OutOfMemoryTest.start(&client, "out-of-memory-held-2");
    defer second.deinit();
    const held = try OutOfMemoryTest.poll(core, &shut_down);
    defer OutOfMemoryTest.complete(core, held);
    const also_held = try OutOfMemoryTest.poll(core, &shut_down);
    OutOfMemoryTest.complete(core, also_held);
}

const StopHammer = struct {
    w: *Worker,
    done: std.atomic.Value(bool) = .init(false),

    fn run(h: *StopHammer) void {
        while (!h.done.load(.acquire)) h.w.stop();
    }
};

// finalizeShutdown moves the core worker out of its handle, so a `stop` racing with the end of
// `run` must never reach the core worker once finalizing has begun (it used to abort the process
// or hang finalizing).
test "stop called repeatedly from another thread while the worker finishes shutting down" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    for (0..5) |_| {
        var w = try Worker.init(testing.allocator, testing.io, &client, "stop-race", .{});
        defer w.deinit();
        try w.registerWorkflow(HelloTest.Hello);
        try w.registerActivity(HelloTest.Greet);
        var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
        var hammer: StopHammer = .{ .w = &w };
        const thread = try std.Thread.spawn(.{}, StopHammer.run, .{&hammer});
        const result = running.await(testing.io);
        hammer.done.store(true, .release);
        thread.join();
        try result;
    }
}

/// An Io whose `concurrent` succeeds `allowed` times and then fails, standing in for a
/// machine that runs out of threads between the worker's two poll loops.
const ScarceConcurrency = struct {
    var inner: Io = undefined;
    var allowed: std.atomic.Value(usize) = .init(0);
    var vtable: Io.VTable = undefined;

    fn io(base: Io, n: usize) Io {
        inner = base;
        allowed.store(n, .release);
        vtable = base.vtable.*;
        vtable.concurrent = concurrent;
        return .{ .userdata = base.userdata, .vtable = &vtable };
    }

    fn concurrent(
        userdata: ?*anyopaque,
        result_len: usize,
        result_alignment: std.mem.Alignment,
        context: []const u8,
        context_alignment: std.mem.Alignment,
        start: *const fn (context: *const anyopaque, result: *anyopaque) void,
    ) Io.ConcurrentError!*Io.AnyFuture {
        var n = allowed.load(.acquire);
        while (true) {
            if (n == 0) return error.ConcurrencyUnavailable;
            n = allowed.cmpxchgWeak(n, n - 1, .acq_rel, .acquire) orelse break;
        }
        return inner.vtable.concurrent(userdata, result_len, result_alignment, context, context_alignment, start);
    }
};

const NoThreadTest = struct {
    /// How many times `record` ran.
    var calls: std.atomic.Value(u32) = .init(0);
    var last_attempt: std.atomic.Value(u32) = .init(0);

    fn record(ctx: *activity.Context) !u32 {
        _ = calls.fetchAdd(1, .acq_rel);
        const attempt = ctx.info().attempt;
        last_attempt.store(attempt, .release);
        return attempt;
    }
    const Record = activity.Def("RecordAttempt", record);

    fn once(ctx: *workflow.Context) !u32 {
        return ctx.executeActivity(Record, .{
            .start_to_close_timeout = .fromSeconds(30),
            .retry_policy = .{ .initial_interval = .fromMilliseconds(100), .backoff_coefficient = 1, .maximum_attempts = 0 },
        }, .{}).get();
    }
    const Once = workflow.Def("NoThreadOnce", once);

    /// Whether the run's activity has failed an attempt for want of a thread, retryably.
    fn refusedAttemptSeen(client: *client_mod.Client, arena: Allocator, id: []const u8, run_id: []const u8) !bool {
        const d = try client.describeWorkflow(arena, id, run_id);
        for (d.raw.pending_activities.items) |p| {
            const f = p.last_failure orelse continue;
            if (std.mem.find(u8, f.message, "no thread") == null) continue;
            const info = f.failure_info orelse continue;
            switch (info) {
                .application_failure_info => |app| if (std.mem.eql(u8, app.type, no_thread_failure_type) and !app.non_retryable) return true,
                else => {},
            }
        }
        return false;
    }
};

// Both places an activity can be refused a thread: the poll loop's group (no supervisor) and the
// supervisor's `concurrent` (no task for the activity). Neither may run the activity where a
// cancel can't reach it, nor stop the poll loop; the attempt fails retryably instead.
test "an activity the worker has no thread for fails its attempt as retryable, from the poll loop and from its supervisor, and a later attempt runs" {
    // Each refusal is logged as a warning.
    testing.log_level = .err;
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, RefusingConcurrency.io(testing.io), &client, "no-thread", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    try w.registerWorkflow(NoThreadTest.Once);
    try w.registerActivity(NoThreadTest.Record);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    var stopped = false;
    defer if (!stopped) {
        RefusingConcurrency.refuse_group.store(false, .release);
        RefusingConcurrency.refuse_concurrent.store(false, .release);
        w.stop();
        running.await(testing.io) catch {};
    };

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // A completed workflow and activity show both poll loops are polling.
    var warm = try client.executeWorkflow(HelloTest.Hello, .{ .id = "no-thread-warm-up", .task_queue = "no-thread" }, .{"Temporal"});
    defer warm.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try warm.get(a));

    const flags = [_]*std.atomic.Value(bool){ &RefusingConcurrency.refuse_group, &RefusingConcurrency.refuse_concurrent };
    for (flags, 0..) |flag, i| {
        NoThreadTest.calls.store(0, .release);
        RefusingConcurrency.refused.store(0, .release);
        flag.store(true, .release);
        const id = try a.print("no-thread-{d}", .{i});
        var run = try client.executeWorkflow(NoThreadTest.Once, .{ .id = id, .task_queue = "no-thread", .execution_timeout = .fromSeconds(60) }, .{});
        defer run.deinit();

        const deadline = Io.Clock.awake.now(testing.io).addDuration(.fromSeconds(30));
        while (!try NoThreadTest.refusedAttemptSeen(&client, a, run.id, run.run_id)) {
            if (deadline.durationTo(Io.Clock.awake.now(testing.io)).nanoseconds > 0) return error.TestNoRefusedAttempt;
            try testing.io.sleep(.fromMilliseconds(100), .awake);
        }
        try testing.expectEqual(0, NoThreadTest.calls.load(.acquire));
        try testing.expect(RefusingConcurrency.refused.load(.acquire) > 0);

        flag.store(false, .release);
        const attempt = try run.get(a);
        try testing.expect(attempt >= 2);
        try testing.expectEqual(attempt, NoThreadTest.last_attempt.load(.acquire));
        try testing.expectEqual(1, NoThreadTest.calls.load(.acquire));
    }

    // Nothing left behind holds up shutdown.
    stopped = true;
    w.stop();
    try running.await(testing.io);
}

// The workflow loop is already polling the core worker when the activity loop can't start, so
// `run` must drain it before freeing the core worker.
test "run shuts down the started workflow loop when the activity loop can't start" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, ScarceConcurrency.io(testing.io, 1), &client, "scarce-concurrency", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    try testing.expectError(error.ConcurrencyUnavailable, w.run());
    try testing.expectEqual(0, ScarceConcurrency.allowed.load(.acquire));
}

// No loop polls the core worker when the first loop can't start, so `run` frees a core worker
// that was created and validated but never polled. One that polls activities must not wait,
// while it is freed, for pollers that never ran: `run` returns the error. Freeing it must not
// end the client's core log forwarding: the runtime keeps the freed core worker, and its
// runtime clone, until the runtime itself is freed.
test "run returns when the Io of a worker with activities can't start its first poll loop" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client_sink: RecordingSink = .{};
    defer client_sink.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{
        .host_port = server.target,
        .logger = client_sink.sink(),
        .core_log_level = .debug,
    });
    defer client.close();

    {
        var w = try Worker.init(testing.allocator, ScarceConcurrency.io(testing.io, 0), &client, "no-concurrency", .{});
        defer w.deinit();
        try w.registerWorkflow(HelloTest.Hello);
        try w.registerActivity(HelloTest.Greet);
        try testing.expectError(error.ConcurrencyUnavailable, w.run());
    }

    // The unpolled core worker is freed: a core record while another worker runs shows
    // forwarding went on.
    const seen = client_sink.coreRecords();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var w = try Worker.init(testing.allocator, testing.io, &client, "after-no-concurrency", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "after-no-concurrency", .task_queue = "after-no-concurrency" }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));
    try client_sink.waitForCoreRecordsPast(seen, .fromSeconds(30));
}

// sdk-core's validation of a core worker ends the runtime's log forwarding when it fails (its
// failure message is allocated through a runtime clone it drops), so `run` describes the
// namespace from Zig first and never creates a core worker for one that doesn't exist.
test "core log records still reach the client's logger after a worker on a missing namespace fails validation" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client_sink: RecordingSink = .{};
    defer client_sink.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{
        .host_port = server.target,
        .logger = client_sink.sink(),
        .core_log_level = .debug,
    });
    defer client.close();

    {
        var missing = try client.forNamespace("zig-sdk-no-such-namespace-422");
        defer missing.close();
        var worker_sink: RecordingSink = .{};
        defer worker_sink.deinit();
        var w = try Worker.init(testing.allocator, testing.io, &missing, "missing-namespace", .{ .logger = worker_sink.sink() });
        defer w.deinit();
        try w.registerWorkflow(HelloTest.Hello);
        try w.registerActivity(HelloTest.Greet);
        try testing.expectError(error.ValidationFailed, w.run());
        const logged = for (worker_sink.records.items) |r| {
            if (r.level == .err and std.mem.startsWith(u8, r.message, "worker validation for task queue missing-namespace failed: describing namespace zig-sdk-no-such-namespace-422 failed: ")) break true;
        } else false;
        try testing.expect(logged);
    }

    // A core record while another worker runs on the same client shows forwarding went on.
    const seen = client_sink.coreRecords();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var w = try Worker.init(testing.allocator, testing.io, &client, "after-missing-namespace", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "after-missing-namespace", .task_queue = "after-missing-namespace" }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));
    try client_sink.waitForCoreRecordsPast(seen, .fromSeconds(30));
}

/// An Io whose `concurrent` refuses every call, first making `failing` refuse every later
/// allocation: a worker that runs out of threads and memory once its core workers exist.
const NoThreadsNorMemory = struct {
    var failing: ?*std.testing.FailingAllocator = null;
    var vtable: Io.VTable = undefined;

    fn io(base: Io, f: *std.testing.FailingAllocator) Io {
        failing = f;
        vtable = base.vtable.*;
        vtable.concurrent = concurrent;
        return .{ .userdata = base.userdata, .vtable = &vtable };
    }

    fn concurrent(
        userdata: ?*anyopaque,
        result_len: usize,
        result_alignment: std.mem.Alignment,
        context: []const u8,
        context_alignment: std.mem.Alignment,
        start: *const fn (context: *const anyopaque, result: *anyopaque) void,
    ) Io.ConcurrentError!*Io.AnyFuture {
        _ = .{ userdata, result_len, result_alignment, context, context_alignment, start };
        const f = failing.?;
        f.fail_index = f.alloc_index;
        return error.ConcurrencyUnavailable;
    }
};

// A sessions worker whose first poll loop can't start frees its session core workers unpolled,
// and finalizing one that can't allocate logs its task queue: one of the session host's
// strings. `run` freed the host first, so the log read freed memory (found by
// tools/checks/worker_exits.zig's allocation sweep, as a segfault).
test "a sessions worker that can't start logs its session queues while they're still allocated" {
    // Finalizing without memory is logged as a warning, which must be formatted (the test
    // runner formats only records at `testing.log_level`) for the queue's name to be read.
    testing.log_level = .warn;
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    // page_allocator unmaps each allocation when it is freed, so reading one afterwards faults.
    var failing: std.testing.FailingAllocator = .init(std.heap.page_allocator, .{});
    // No debug-info read, whose start would be the first `concurrent` call.
    var w = try Worker.init(failing.allocator(), NoThreadsNorMemory.io(testing.io, &failing), &client, "sessions-no-threads-nor-memory", .{ .sessions = .{}, .failure_stack_traces = false });
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    try testing.expectError(error.ConcurrencyUnavailable, w.run());
    try testing.expect(failing.has_induced_failure);
    w.deinit();
    try testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
}

// The poll loops ran forever once the worker's allocator refused a poll's cell: each poll
// failed before reaching the core, so none saw the shutdown the failure began, and `run`
// never returned (found by tools/checks/worker_exits.zig's allocation sweep). After the
// refusal, which a loop reports, the polls get their cells elsewhere and drain the core.
test "a poll the worker's allocator refuses is reported, and the polls after it still reach the core" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var failing: std.testing.FailingAllocator = .init(testing.allocator, .{});
    var w = try Worker.init(failing.allocator(), testing.io, &client, "poll-out-of-memory", .{});
    defer w.deinit();
    const core = try bridge.Worker.init(testing.allocator, try client.currentConnection(), .{
        .namespace = "default",
        .task_queue = "poll-out-of-memory",
        .task_types = .{ .workflows = false, .remote_activities = true, .local_activities = false, .nexus = false },
    }, null);
    defer core.deinit();
    core.initiateShutdown();
    failing.fail_index = failing.alloc_index;

    var gpa_refused = false;
    try testing.expectError(error.OutOfMemory, w.pollCore(core, bridge.Worker.pollActivityTask, null, &gpa_refused));
    try testing.expect(gpa_refused);
    // Shut down and never polled, the core has nothing more to give: the poll returns null.
    try testing.expectEqual(null, try w.pollCore(core, bridge.Worker.pollActivityTask, null, &gpa_refused));
    try core.finalizeShutdown(testing.allocator, testing.io, null);
}

// The poll loops reuse one message slot, and a failed poll's text was written over it
// without freeing the last one, so each failure after the first leaked the one before; a poll
// that failed without a text of its own (its copy refused, or `w.gpa` refusing its cell) was
// then logged with the earlier poll's text. A real core can't be made to fail a poll twice on
// demand, so this drives `pollCore`, which owns the slot, with fake polls.
test "pollCore leaves each failed poll's own message in the slot, or none, and leaks none" {
    const Fake = struct {
        // Writes over the slot without freeing it, as the bridge's writers did.
        fn failWithText(_: bridge.Worker, gpa: Allocator, _: Io, failure: ?*?[]u8) bridge.Worker.PollError!?bridge.Worker.Polled {
            if (failure) |f| f.* = gpa.dupe(u8, "first") catch null;
            return error.PollFailed;
        }
        fn failWithSecondText(_: bridge.Worker, gpa: Allocator, _: Io, failure: ?*?[]u8) bridge.Worker.PollError!?bridge.Worker.Polled {
            if (failure) |f| f.* = gpa.dupe(u8, "second") catch null;
            return error.PollFailed;
        }
        // The core's message couldn't be copied.
        fn failWithoutText(_: bridge.Worker, _: Allocator, _: Io, _: ?*?[]u8) bridge.Worker.PollError!?bridge.Worker.Polled {
            return error.PollFailed;
        }
        fn refuse(_: bridge.Worker, _: Allocator, _: Io, _: ?*?[]u8) bridge.Worker.PollError!?bridge.Worker.Polled {
            return error.OutOfMemory;
        }
    };
    var w: Worker = undefined;
    w.gpa = testing.allocator;
    w.io = testing.io;
    // zlinter-disable-next-line no_unsafe_undefined - Fake poll callbacks ignore the bridge handle.
    const core: bridge.Worker = undefined;
    var message: ?[]u8 = null;
    defer if (message) |m| testing.allocator.free(m);
    var gpa_refused = false;

    try testing.expectError(error.PollFailed, w.pollCore(core, Fake.failWithText, &message, &gpa_refused));
    try testing.expectEqualStrings("first", message.?);
    try testing.expectError(error.PollFailed, w.pollCore(core, Fake.failWithSecondText, &message, &gpa_refused));
    try testing.expectEqualStrings("second", message.?);
    try testing.expectError(error.PollFailed, w.pollCore(core, Fake.failWithoutText, &message, &gpa_refused));
    try testing.expectEqual(null, message);

    try testing.expectError(error.PollFailed, w.pollCore(core, Fake.failWithText, &message, &gpa_refused));
    try testing.expectError(error.OutOfMemory, w.pollCore(core, Fake.refuse, &message, &gpa_refused));
    try testing.expect(gpa_refused);
    try testing.expectEqual(null, message);
    // After the refusal the polls pass no slot, so it stays empty.
    try testing.expectError(error.PollFailed, w.pollCore(core, Fake.failWithText, &message, &gpa_refused));
    try testing.expectEqual(null, message);
}

/// An allocator that refuses one allocation, the first once `armed` is set, and gives every other
/// from `parent`: a transient out-of-memory, which `std.testing.FailingAllocator` (refusing
/// every allocation from its fail index on) can't express.
const RefuseOnce = struct {
    parent: Allocator,
    armed: std.atomic.Value(bool) = .init(false),
    refused: std.atomic.Value(usize) = .init(0),

    fn allocator(r: *RefuseOnce) Allocator {
        return .{ .ptr = r, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const r: *RefuseOnce = @ptrCast(@alignCast(ctx));
        if (r.armed.cmpxchgStrong(true, false, .acq_rel, .acquire) == null) {
            _ = r.refused.fetchAdd(1, .acq_rel);
            return null;
        }
        return r.parent.rawAlloc(len, alignment, ra);
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const r: *RefuseOnce = @ptrCast(@alignCast(ctx));
        return r.parent.rawResize(memory, alignment, new_len, ra);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const r: *RefuseOnce = @ptrCast(@alignCast(ctx));
        return r.parent.rawRemap(memory, alignment, new_len, ra);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const r: *RefuseOnce = @ptrCast(@alignCast(ctx));
        r.parent.rawFree(memory, alignment, ra);
    }

    /// An Io whose `concurrent` refuses every call, first arming `r`: a worker that can't
    /// start its poll loops, and whose next allocation after that is refused.
    const NoThreads = struct {
        var refuse: ?*RefuseOnce = null;
        var vtable: Io.VTable = undefined;

        fn io(base: Io, r: *RefuseOnce) Io {
            refuse = r;
            vtable = base.vtable.*;
            vtable.concurrent = concurrent;
            return .{ .userdata = base.userdata, .vtable = &vtable };
        }

        fn concurrent(
            userdata: ?*anyopaque,
            result_len: usize,
            result_alignment: std.mem.Alignment,
            context: []const u8,
            context_alignment: std.mem.Alignment,
            start: *const fn (context: *const anyopaque, result: *anyopaque) void,
        ) Io.ConcurrentError!*Io.AnyFuture {
            _ = .{ userdata, result_len, result_alignment, context, context_alignment, start };
            refuse.?.armed.store(true, .release);
            return error.ConcurrencyUnavailable;
        }
    };
};

// `run` frees a core worker that no loop polls by polling it to null before finalizing it.
// Those polls ended at the first failure, so one whose cell the worker's allocator refused
// never reached the core: its activity poller never saw the shutdown, and finalizing, which
// could allocate again, waited for it forever. A refused poll now drains on like a poll loop's.
test "run returns when the worker's allocator refuses one poll of a core worker it frees unpolled" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var refuse: RefuseOnce = .{ .parent = testing.allocator };
    // No debug-info read, whose start would be the first `concurrent` call, and no workflow:
    // the first `concurrent` is the activity loop's, and the next allocation the poll's cell.
    var w = try Worker.init(refuse.allocator(), RefuseOnce.NoThreads.io(testing.io, &refuse), &client, "refuse-one-poll", .{ .failure_stack_traces = false });
    defer w.deinit();
    try w.registerActivity(HelloTest.Greet);

    const Run = struct {
        result: Worker.RunError!void = {},
        done: Io.Event = .unset,
        fn run(r: *@This(), worker: *Worker) void {
            r.result = worker.run();
            r.done.set(testing.io);
        }
    };
    var r: Run = .{};
    // On the real Io: the worker's refuses `concurrent`.
    var future = try testing.io.concurrent(Run.run, .{ &r, &w });
    r.done.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } }) catch |err| switch (err) {
        // Run is stuck in `finalizeShutdown` for good, and nothing can free what it holds.
        error.Timeout => std.debug.panic("Worker.run did not return within 30 s after one refused allocation", .{}),
        error.Canceled => |e| return e,
    };
    future.await(testing.io);
    try testing.expectError(error.ConcurrencyUnavailable, r.result);
    try testing.expectEqual(1, refuse.refused.load(.acquire));
}

const CancelTest = struct {
    const Env = @import("testing.zig").WorkflowEnvironment;
    const EventType = proto.temporal.api.enums.v1.EventType;

    /// Bounds one named wait of a test.
    const wait_limit: Io.Duration = .fromSeconds(30);
    /// Set by `stop`: the looping fixtures return, whatever happened to their cancel.
    var abandon: std.atomic.Value(bool) = .init(false);
    /// The server ends a run whose activity never ends, so `getResult` can't wait for good.
    const run_options: client_mod.StartWorkflowOptions = .{ .task_queue = "", .execution_timeout = .fromSeconds(45) };

    var started: Io.Event = .unset;
    /// Set once `beat` has seen a cancel; `seen_reason` is written before.
    var observed: Io.Event = .unset;
    var seen_reason: ?activity.CancelReason = null;

    /// Heartbeats until canceled. With `ignore`, swallows the cancel and returns a value.
    fn beat(ctx: *activity.Context, ignore: bool) ![]const u8 {
        started.set(ctx.io());
        while (!abandon.load(.acquire)) {
            ctx.heartbeat({});
            ctx.io().sleep(.fromMilliseconds(50), .awake) catch |err| {
                seen_reason = ctx.cancelReason();
                observed.set(ctx.io());
                if (ignore) return "finished anyway";
                return err;
            };
        }
        return error.TestAbandoned;
    }
    const Beat = activity.Def("Beat", beat);

    fn waitStarted(ctx: *activity.Context) !void {
        try started.wait(ctx.io());
    }
    const WaitStarted = activity.Def("WaitStarted", waitStarted);

    /// No heartbeat timeout: with one, the worker sends heartbeats 0.8 times that timeout
    /// apart, and a heartbeat late by the remaining fifth on a loaded host times the attempt
    /// out before its cancel reaches it. `start` sets the flush cadence instead.
    const beat_options: workflow.ActivityOptions = .{
        .start_to_close_timeout = .fromSeconds(60),
        .cancellation_type = .wait_cancellation_completed,
    };
    /// How often the group's worker sends heartbeats, so a cancel reaches a beating activity quickly.
    const heartbeat_flush: Io.Duration = .fromMilliseconds(100);

    /// Cancels `Beat` once it is running and returns its result, or "canceled".
    fn cancelBeat(ctx: *workflow.Context, ignore: bool) ![]const u8 {
        const beating = ctx.executeActivity(Beat, beat_options, .{ignore});
        try ctx.executeActivity(WaitStarted, .{ .start_to_close_timeout = .fromSeconds(60) }, .{}).get();
        beating.cancel();
        return beating.get() catch |err| switch (err) {
            error.ActivityFailed => if (failure_mod.rootCause(beating.failure().?).failure_info.? == .canceled_failure_info) "canceled" else err,
            else => err,
        };
    }
    const CancelBeat = workflow.Def("CancelBeat", cancelBeat);

    /// Runs `Beat`. When the workflow is canceled, `get` waits for the activity's
    /// cancellation to complete (`wait_cancellation_completed`), so the run closes canceled
    /// after the activity does.
    fn runBeat(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeActivity(Beat, beat_options, .{false}).get();
    }
    const RunBeat = workflow.Def("RunBeat", runBeat);

    /// Set by the test, or by `stop`, to let `HeldBeat` heartbeat again.
    var held: Io.Event = .unset;

    /// Heartbeats once, holds until `held` is set, then runs as `beat` does: a heartbeat
    /// after a long gap, as a loaded host can send one.
    fn heldBeat(ctx: *activity.Context) ![]const u8 {
        started.set(ctx.io());
        ctx.heartbeat({});
        held.waitUncancelable(ctx.io());
        return beat(ctx, false);
    }
    const HeldBeat = activity.Def("HeldBeat", heldBeat);

    /// Runs `HeldBeat` with `beat_options`, as `runBeat` runs `Beat`.
    fn runHeldBeat(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeActivity(HeldBeat, beat_options, .{}).get();
    }
    const RunHeldBeat = workflow.Def("RunHeldBeat", runHeldBeat);

    var release: Io.Event = .unset;

    /// Runs until `release` is set, then returns a value; records a cancel in `seen_reason`.
    fn finish(ctx: *activity.Context) ![]const u8 {
        started.set(ctx.io());
        release.wait(ctx.io()) catch |err| {
            seen_reason = ctx.cancelReason();
            return err;
        };
        return "finished";
    }
    const Finish = activity.Def("Finish", finish);

    fn runFinish(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeActivity(Finish, .{ .start_to_close_timeout = .fromSeconds(60) }, .{}).get();
    }
    const RunFinish = workflow.Def("RunFinish", runFinish);

    fn reset() void {
        started = .unset;
        observed = .unset;
        release = .unset;
        held = .unset;
        seen_reason = null;
        abandon.store(false, .release);
    }

    fn countEvents(env: *Env, run: anytype, event_type: EventType) !usize {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const history = try env.client.fetchHistory(arena.allocator(), run.id, run.run_id);
        var n: usize = 0;
        for (history.events.items) |e| n += @intFromBool(e.event_type == event_type);
        return n;
    }

    fn start() !*Env {
        reset();
        testing.log_level = .debug;
        errdefer testing.log_level = .warn;
        const env = try Env.start(testing.allocator, testing.io);
        errdefer env.deinit();
        try env.registerWorkflow(CancelBeat);
        try env.registerWorkflow(RunBeat);
        try env.registerActivity(Beat);
        try env.registerActivity(WaitStarted);
        try env.registerWorkflow(RunFinish);
        try env.registerActivity(Finish);
        try env.registerWorkflow(RunHeldBeat);
        try env.registerActivity(HeldBeat);
        env.worker.options.default_heartbeat_throttle_interval = heartbeat_flush;
        return env;
    }

    /// Waits up to `wait_limit` for `event`, logging `what` when it doesn't come.
    fn waitFor(event: *Io.Event, comptime what: []const u8) error{ Timeout, Canceled }!void {
        event.waitTimeout(testing.io, .{ .duration = .{ .raw = wait_limit, .clock = .awake } }) catch |err| switch (err) {
            error.Timeout => {
                std.log.err("CancelTest: timed out after {d} s waiting for " ++ what, .{wait_limit.toSeconds()});
                return error.Timeout;
            },
            error.Canceled => |e| return e,
        };
    }

    /// Awaits the worker's run and returns its error.
    fn awaitWorker(env: *Env) !void {
        defer env.running = null;
        return env.running.?.await(testing.io);
    }

    /// What every test of the group defers: tells the fixtures to end, so the worker can
    /// stop whatever happened to their cancel, then tears the environment down.
    fn stop(env: *Env) void {
        // Every event a fixture waits on, so they all return whatever the test did.
        abandon.store(true, .release);
        release.set(testing.io);
        started.set(testing.io);
        held.set(testing.io);
        env.deinit();
        testing.log_level = .warn;
    }
};

test "a heartbeating activity canceled by its workflow sees the cancel and reports canceled" {
    const env = try CancelTest.start();
    defer CancelTest.stop(env);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var run = try env.startWorkflow(CancelTest.CancelBeat, CancelTest.run_options, .{false});
    defer run.deinit();
    errdefer env.client.terminateWorkflow(run.id, run.run_id, "test failed") catch {};
    try CancelTest.waitFor(&CancelTest.observed, "Beat to see the cancel its workflow requested");
    try testing.expectEqualStrings("canceled", try env.getResult(CancelTest.CancelBeat, &run, arena.allocator(), null));
    try testing.expectEqual(@as(?activity.CancelReason, .canceled), CancelTest.seen_reason);
    try testing.expectEqual(1, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_CANCELED));
}

test "an activity that ignores a cancel and returns a value completes normally" {
    const env = try CancelTest.start();
    defer CancelTest.stop(env);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var run = try env.startWorkflow(CancelTest.CancelBeat, CancelTest.run_options, .{true});
    defer run.deinit();
    errdefer env.client.terminateWorkflow(run.id, run.run_id, "test failed") catch {};
    try CancelTest.waitFor(&CancelTest.observed, "Beat to see the cancel its workflow requested");
    try testing.expectEqualStrings("finished anyway", try env.getResult(CancelTest.CancelBeat, &run, arena.allocator(), null));
    try testing.expectEqual(@as(?activity.CancelReason, .canceled), CancelTest.seen_reason);
    try testing.expectEqual(0, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_CANCELED));
    try testing.expectEqual(2, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_COMPLETED));
}

test "canceling a workflow cancels its heartbeating activity" {
    const env = try CancelTest.start();
    defer CancelTest.stop(env);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var run = try env.startWorkflow(CancelTest.RunBeat, CancelTest.run_options, .{});
    defer run.deinit();
    errdefer env.client.terminateWorkflow(run.id, run.run_id, "test failed") catch {};
    try CancelTest.waitFor(&CancelTest.started, "Beat to start");
    try env.client.cancelWorkflow(run.id, run.run_id, "testing activity cancellation");
    try CancelTest.waitFor(&CancelTest.observed, "Beat to see the cancel of its canceled workflow");
    try testing.expectError(error.WorkflowCanceled, env.getResult(CancelTest.RunBeat, &run, arena.allocator(), null));
    try testing.expectEqual(@as(?activity.CancelReason, .canceled), CancelTest.seen_reason);
    try testing.expectEqual(1, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_CANCELED));
}

test "canceling a workflow cancels its heartbeating activity however late the activity's next heartbeat reaches the server" {
    const env = try CancelTest.start();
    defer CancelTest.stop(env);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var run = try env.startWorkflow(CancelTest.RunHeldBeat, CancelTest.run_options, .{});
    defer run.deinit();
    errdefer env.client.terminateWorkflow(run.id, run.run_id, "test failed") catch {};
    try CancelTest.waitFor(&CancelTest.started, "HeldBeat to start");
    try env.client.cancelWorkflow(run.id, run.run_id, "testing activity cancellation");
    // The attempt sends no heartbeat until `held` is set. Let the server's clock pass the
    // 2 s heartbeat timeout `beat_options` once had: a workflow nobody polls for, with a 3 s
    // execution timeout started after the first heartbeat, times out after any such timer.
    const nobody_polls = try arena.allocator().print("{s}-unpolled", .{env.task_queue});
    var outlast = try env.startWorkflow(CancelTest.RunFinish, .{ .task_queue = nobody_polls, .execution_timeout = .fromSeconds(3) }, .{});
    defer outlast.deinit();
    try testing.expectError(error.WorkflowTimedOut, env.getResult(CancelTest.RunFinish, &outlast, arena.allocator(), null));
    // A failure from here on releases the attempt in `CancelTest.stop`.
    CancelTest.held.set(testing.io);
    try CancelTest.waitFor(&CancelTest.observed, "HeldBeat to see the cancel of its canceled workflow");
    try testing.expectError(error.WorkflowCanceled, env.getResult(CancelTest.RunHeldBeat, &run, arena.allocator(), null));
    try testing.expectEqual(@as(?activity.CancelReason, .canceled), CancelTest.seen_reason);
    try testing.expectEqual(1, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_CANCELED));
    try testing.expectEqual(0, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT));
}

test "stopping the worker cancels running activities with reason worker_shutdown" {
    const env = try CancelTest.start();
    defer CancelTest.stop(env);

    var run = try env.startWorkflow(CancelTest.RunBeat, CancelTest.run_options, .{});
    defer run.deinit();
    errdefer env.client.terminateWorkflow(run.id, run.run_id, "test failed") catch {};
    try CancelTest.waitFor(&CancelTest.started, "Beat to start");
    env.worker.stop();
    try CancelTest.waitFor(&CancelTest.observed, "Beat to see the worker-stop cancel");
    try CancelTest.awaitWorker(env);
    try testing.expectEqual(@as(?activity.CancelReason, .worker_shutdown), CancelTest.seen_reason);
}

test "a graceful shutdown period lets a running activity finish" {
    const env = try CancelTest.start();
    defer CancelTest.stop(env);
    const period: Io.Duration = .fromSeconds(30);
    env.worker.options.graceful_shutdown_period = period;

    var run = try env.startWorkflow(CancelTest.RunFinish, CancelTest.run_options, .{});
    defer run.deinit();
    errdefer env.client.terminateWorkflow(run.id, run.run_id, "test failed") catch {};
    try CancelTest.waitFor(&CancelTest.started, "Finish to start");
    const stopped_at = Io.Timestamp.now(testing.io, .awake);
    env.worker.stop();
    CancelTest.release.set(testing.io);
    try CancelTest.awaitWorker(env);
    const elapsed = stopped_at.durationTo(Io.Timestamp.now(testing.io, .awake));

    try testing.expectEqual(@as(?activity.CancelReason, null), CancelTest.seen_reason);
    try testing.expectEqual(1, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_COMPLETED));
    try testing.expect(elapsed.nanoseconds < period.nanoseconds);
}

// Bead temporal-sdk-zig-d51.1.34: an activity's failure resolves its stack trace before the
// worker completes it, and that read used std's debug info, whose one lock every Debug
// allocation's stack capture takes and whose first read holds it for seconds. A failed
// activity then waited on whatever held the lock, past its StartToClose timeout on a slow
// runner.
test "a failed activity's completion doesn't wait for std's debug info lock, and its stack trace still resolves" {
    if (comptime !debug_info_lock.holdable) return error.SkipZigTest;
    // An activity that fails while the test holds std's debug info lock, on a worker whose
    // allocations and threads never take that lock: `testing.allocator` captures a stack trace
    // on each allocation, and on macOS that takes the lock, so neither it nor `testing.io`
    // (which spawns threads with it) is used here.
    const TraceLockTest = struct {
        /// How long the test holds the lock at most; the activity's failure must arrive well
        /// within it.
        const hold_limit: Io.Duration = .fromSeconds(20);
        const arrival_limit: Io.Duration = .fromSeconds(5);

        var io: Io = undefined;
        var go: Io.Event = .unset;
        var seen: Io.Event = .unset;
        var trace_resolved: bool = false;

        fn charge(ctx: *activity.Context) !void {
            go.waitUncancelable(ctx.io());
            return ctx.fail(.{ .message = "card declined", .type = "Declined", .non_retryable = true });
        }
        const Charge = activity.Def("TraceLockCharge", charge);

        fn order(ctx: *workflow.Context) ![]const u8 {
            const charged = ctx.executeActivity(Charge, .{ .start_to_close_timeout = .fromSeconds(60), .retry_policy = .{ .maximum_attempts = 1 } }, .{});
            charged.get() catch |err| switch (err) {
                error.ActivityFailed => {
                    trace_resolved = std.mem.find(u8, failure_mod.rootCause(charged.failure().?).stack_trace, "worker.zig:") != null;
                    seen.set(io);
                    return "failed";
                },
                else => return err,
            };
            return "completed";
        }
        const Order = workflow.Def("TraceLockOrder", order);

        /// Runs `Order` and holds std's debug info lock from `Charge`'s start until its failure
        /// reaches the workflow, or `hold_limit`. Returns how long that took.
        fn run(trace_was_resolved: *bool) !Io.Duration {
            go = .unset;
            seen = .unset;
            trace_resolved = false;
            // No stack traces: capturing one takes the lock this test holds.
            var gpa_state: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
            defer if (gpa_state.deinit() != 0) @panic("TraceLockTest leaked");
            const gpa = gpa_state.allocator();
            var threaded: Io.Threaded = .init(gpa, .{ .environ = testing.environ });
            defer threaded.deinit();
            io = threaded.io();

            const env = try CancelTest.Env.start(gpa, io);
            defer env.deinit();
            // Before the environment's teardown, whatever the test did.
            defer go.set(io);
            try env.registerWorkflow(Order);
            try env.registerActivity(Charge);
            var arena: std.heap.ArenaAllocator = .init(gpa);
            defer arena.deinit();
            var started = try env.startWorkflow(Order, .{ .task_queue = "", .execution_timeout = .fromSeconds(60) }, .{});
            defer started.deinit();
            // Reads the executable's debug info the way stack traces do, before the hold, so the
            // time measured is the activity's and not the first read's.
            _ = try failure_mod.addressesText(arena.allocator(), &.{@returnAddress()});

            const std_lock = debug_info_lock.stdMutex();
            const elapsed = hold: {
                // Nothing here may allocate or log.
                std_lock.lockUncancelable(io);
                defer std_lock.unlock(io);
                const begin = Io.Clock.awake.now(io);
                go.set(io);
                seen.waitTimeout(io, .{ .duration = .{ .raw = hold_limit, .clock = .awake } }) catch {};
                break :hold begin.durationTo(Io.Clock.awake.now(io));
            };
            try testing.expectEqualStrings("failed", try env.getResult(Order, &started, arena.allocator(), null));
            trace_was_resolved.* = trace_resolved;
            return elapsed;
        }
    };

    var trace_resolved = false;
    const elapsed = try TraceLockTest.run(&trace_resolved);
    if (elapsed.nanoseconds >= TraceLockTest.arrival_limit.nanoseconds) {
        std.log.err("the activity's failure took {d} ms to reach its workflow while std's debug info lock was held", .{elapsed.toMilliseconds()});
        return error.TestUnexpectedResult;
    }
    try testing.expect(trace_resolved);
}

/// A worker that starts the process's first read of the executable's debug info, held by
/// `debug_info.test_start_hold` the way a loaded machine stretches it (bead
/// temporal-sdk-zig-ww7 measured up to 9 s in Debug under `zig build samples-test`), while a
/// workflow calls a Nexus operation whose handler starts an activity on the same worker.
const FirstReadTest = struct {
    /// The most the read is held: a ceiling for a worker that waits for it before it polls,
    /// well past the request deadline the dev server gives a Nexus operation's first attempt.
    const hold_limit: Io.Duration = .fromSeconds(60);

    var held: Io.Event = .unset;
    var release: Io.Event = .unset;
    /// Set when `hold` returns, whether released or at `hold_limit`.
    var ended: std.atomic.Value(bool) = .init(false);

    fn reset() void {
        held = .unset;
        release = .unset;
        ended.store(false, .release);
    }

    fn hold() void {
        held.set(testing.io);
        release.waitTimeout(testing.io, .{ .duration = .{ .raw = hold_limit, .clock = .awake } }) catch {
            // bound the hold if the test ends early
        };
        ended.store(true, .release);
    }

    fn compose(ctx: *activity.Context, name: []const u8) ![]const u8 {
        return ctx.allocator().print("Hello, {s}!", .{name});
    }
    const Compose = activity.Def("FirstReadCompose", compose);

    const GreetOp = nexus.OperationDef("greet", []const u8, []const u8);
    const Service = nexus.ServiceDef("first-read-service", .{GreetOp});

    fn greet(ctx: *nexus.Context, name: []const u8) !nexus.ActivityStart(Compose) {
        return .{ .options = .{ .id = try ctx.allocator().print("first-read-{s}", .{name}), .task_queue = "", .start_to_close_timeout = .fromSeconds(60) }, .args = .{name} };
    }
    const Handler = nexus.ServiceHandler(Service, .{nexus.OperationHandler(GreetOp, greet)});

    fn call(ctx: *workflow.Context, endpoint: []const u8, name: []const u8) ![]const u8 {
        return ctx.executeNexusOperation(Service, GreetOp, .{ .endpoint = endpoint, .schedule_to_close_timeout = .fromSeconds(60) }, name).get();
    }
    const Call = workflow.Def("FirstReadCall", call);
};

// Bead temporal-sdk-zig-ww7: `Worker.run` didn't poll until the process's first read of the
// debug info ended, which only a failed activity's stack trace needs. Under load that read
// took up to 9 s in Debug, and a Nexus operation started as its worker started timed out
// before the worker took its first request.
test "a worker polls for Nexus requests, workflows and activities while the process's first read of its debug info is still running" {
    const Env = @import("testing.zig").WorkflowEnvironment;
    const DevServer = @import("testing.zig").DevServer;
    // A reader an earlier test started ends before the hold is installed, so it neither
    // blocks on this test's release nor is counted as this test's read.
    debug_info.wait();
    FirstReadTest.reset();
    debug_info.test_start_hold = FirstReadTest.hold;
    defer debug_info.test_start_hold = null;
    // As if no worker of this process had read it yet, so this one starts the read.
    debug_info.warm_done.store(false, .release);
    defer debug_info.wait();
    defer FirstReadTest.release.set(testing.io);
    const env = try Env.startWithOptions(testing.allocator, testing.io, .{ .dev_server = .{ .extra_args = &(DevServer.standalone_activity_args ++ DevServer.activity_callback_args) } });
    defer env.deinit();
    // A worker that reads no debug info has nothing to hold.
    if (!env.worker.readsDebugInfo()) return error.SkipZigTest;
    try env.registerWorkflow(FirstReadTest.Call);
    try env.registerActivity(FirstReadTest.Compose);
    try env.registerNexusService(FirstReadTest.Handler);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var suffix: [4]u8 = undefined;
    testing.io.random(&suffix);
    const endpoint = try a.print("first-read-endpoint-{x}", .{suffix});
    try env.createNexusEndpoint(endpoint, .{});

    const greeting = try env.executeWorkflow(FirstReadTest.Call, .{ endpoint, "Zig" }, a, null);
    try testing.expectEqualStrings("Hello, Zig!", greeting);
    // The worker started the read, and its work finished before the read could end.
    try FirstReadTest.held.wait(testing.io);
    try testing.expect(!FirstReadTest.ended.load(.acquire));
}

/// An Io that runs at most `limit` of its `concurrent` tasks at once, each holding its slot
/// until its function returns: a user's Io with a fixed number of threads. It records the
/// most slots in use at once and how many calls it refused.
const LimitedConcurrency = struct {
    const Start = *const fn (context: *const anyopaque, result: *anyopaque) void;
    /// Ahead of the task's own context in the context the inner Io copies.
    const Header = struct { start: Start, context_offset: usize };

    var inner: Io = undefined;
    var vtable: Io.VTable = undefined;
    var limit: usize = 0;
    var in_use: std.atomic.Value(usize) = .init(0);
    var peak: std.atomic.Value(usize) = .init(0);
    var refused: std.atomic.Value(usize) = .init(0);

    fn io(base: Io, n: usize) Io {
        inner = base;
        limit = n;
        in_use.store(0, .release);
        peak.store(0, .release);
        refused.store(0, .release);
        vtable = base.vtable.*;
        vtable.concurrent = concurrent;
        return .{ .userdata = base.userdata, .vtable = &vtable };
    }

    fn concurrent(
        userdata: ?*anyopaque,
        result_len: usize,
        result_alignment: std.mem.Alignment,
        context: []const u8,
        context_alignment: std.mem.Alignment,
        start: Start,
    ) Io.ConcurrentError!*Io.AnyFuture {
        var n = in_use.load(.acquire);
        while (true) {
            if (n == limit) {
                _ = refused.fetchAdd(1, .acq_rel);
                return error.ConcurrencyUnavailable;
            }
            n = in_use.cmpxchgWeak(n, n + 1, .acq_rel, .acquire) orelse break;
        }
        _ = peak.fetchMax(n + 1, .acq_rel);
        errdefer _ = in_use.fetchSub(1, .acq_rel);
        const alignment = context_alignment.max(.fromByteUnits(@alignOf(Header)));
        const offset = alignment.forward(@sizeOf(Header));
        var buffer: [1024]u8 align(64) = undefined;
        std.debug.assert(alignment.toByteUnits() <= 64 and offset + context.len <= buffer.len);
        const header: Header = .{ .start = start, .context_offset = offset };
        @memcpy(buffer[0..@sizeOf(Header)], std.mem.asBytes(&header));
        @memcpy(buffer[offset..][0..context.len], context);
        return inner.vtable.concurrent(userdata, result_len, result_alignment, buffer[0 .. offset + context.len], alignment, run);
    }

    fn run(context: *const anyopaque, result: *anyopaque) void {
        const header: *const Header = @ptrCast(@alignCast(context));
        defer _ = in_use.fetchSub(1, .acq_rel);
        header.start(@as([*]const u8, @ptrCast(context)) + header.context_offset, result);
    }
};

// Bead temporal-sdk-zig-388: after ww7, `Worker.run` started the process's first read of the
// debug info as a `concurrent` task of the worker's Io and polled without waiting for it, so
// the read held one of the slots of an Io the user limited while the poll loops and the first
// tasks needed every one: a worker that ran before with exactly enough concurrency then failed
// to start or left a task unstarted, depending on how long the read took.
test "a worker whose Io has no concurrency to spare polls and runs its tasks while the process's first read of its debug info is still running" {
    // A reader an earlier test started ends before the hold is installed, so it neither
    // blocks on this test's release nor is counted as this test's read.
    debug_info.wait();
    FirstReadTest.reset();
    debug_info.test_start_hold = FirstReadTest.hold;
    defer debug_info.test_start_hold = null;
    // As if no worker of this process had read it yet, so this one starts the read.
    debug_info.warm_done.store(false, .release);
    defer debug_info.wait();
    defer FirstReadTest.release.set(testing.io);
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    // The workflow and activity loops, and one task at a time: the deadlock watchdog of a
    // workflow activation, then the activity's own task. This worker ran with it before the
    // read moved beside the poll loops, when `run` waited for the read before polling.
    const slots = 3;
    const io = LimitedConcurrency.io(testing.io, slots);
    var w = try Worker.init(testing.allocator, io, &client, "first-read-limited", .{});
    defer w.deinit();
    // A worker that reads no debug info has nothing to hold.
    if (!w.readsDebugInfo()) return error.SkipZigTest;
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    var running_done = false;
    defer if (!running_done) {
        w.stop();
        running.await(testing.io) catch {};
    };
    try w.waitUntilRunning();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "first_read_limited", .task_queue = "first-read-limited" }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));

    // The worker started the read, its work finished before the read could end, and the Io
    // refused it nothing.
    try FirstReadTest.held.wait(testing.io);
    try testing.expect(!FirstReadTest.ended.load(.acquire));
    try testing.expectEqual(0, LimitedConcurrency.refused.load(.acquire));
    try testing.expectEqual(slots, LimitedConcurrency.peak.load(.acquire));
    w.stop();
    running_done = true;
    try running.await(testing.io);
}

const DeinitDuringReadTest = struct {
    fn deinit(w: *Worker, done: *std.atomic.Value(u32)) void {
        w.deinit();
        done.store(1, .release);
        testing.io.futexWake(u32, &done.raw, 1);
    }
};

// Bead temporal-sdk-zig-97h: `Worker.deinit` joined the process's first read of the debug
// info, which parses the executable's whole line table. Under `zig build samples-test` a
// helloworldmtls worker that had logged "Stopped Worker" waited there past the runner's 20 s
// grace, its main thread in `Worker.deinit`'s `Thread.join`.
test "Worker.deinit returns while the process's first read of its debug info is still running" {
    // A reader an earlier test started ends before the hold is installed, so it neither
    // blocks on this test's release nor is counted as this test's read.
    debug_info.wait();
    FirstReadTest.reset();
    debug_info.test_start_hold = FirstReadTest.hold;
    defer debug_info.test_start_hold = null;
    // As if no worker of this process had read it yet, so this one starts the read.
    debug_info.warm_done.store(false, .release);
    defer debug_info.wait();
    // Never connects: the worker is stopped before it runs, so `run` returns before connecting.
    var client = try client_mod.Client.init(testing.allocator, testing.io, .{ .host_port = "127.0.0.1:1", .core_log_level = null });
    defer client.close();
    var w = try Worker.init(testing.allocator, testing.io, &client, "deinit-during-read", .{});
    var deinited = false;
    defer if (!deinited) w.deinit();
    defer FirstReadTest.release.set(testing.io);
    // A worker that reads no debug info has nothing to hold.
    if (!w.readsDebugInfo()) return error.SkipZigTest;
    try w.registerWorkflow(HelloTest.Hello);
    w.stop();
    try w.run();
    try FirstReadTest.held.wait(testing.io);

    var done: std.atomic.Value(u32) = .init(0);
    const thread = try std.Thread.spawn(.{}, DeinitDuringReadTest.deinit, .{ &w, &done });
    deinited = true;
    const deadline: Io.Clock.Timestamp = .fromNow(testing.io, .{ .raw = .fromSeconds(10), .clock = .awake });
    while (done.load(.acquire) == 0 and deadline.durationFromNow(testing.io).raw.nanoseconds > 0) {
        testing.io.futexWaitTimeout(u32, &done.raw, 0, .{ .deadline = deadline }) catch {};
    }
    const returned = done.load(.acquire) != 0;
    const read_running = !FirstReadTest.ended.load(.acquire);
    // Ends the read, so a `deinit` still waiting for it returns and the thread can be joined.
    FirstReadTest.release.set(testing.io);
    thread.join();
    try testing.expect(returned);
    // `deinit` returned while the read went on.
    try testing.expect(read_running);
}

/// An activity that reports the timeouts, retry policy, priority and deadline in its info.
const InfoTest = struct {
    const Env = @import("testing.zig").WorkflowEnvironment;

    fn report(ctx: *activity.Context) ![]const u8 {
        const i = ctx.info();
        var out: Io.Writer.Allocating = .init(ctx.allocator());
        const w = &out.writer;
        try w.print("s2c={?f} st2c={?f} hb={?f}", .{ i.schedule_to_close_timeout, i.start_to_close_timeout, i.heartbeat_timeout });
        if (i.retry_policy) |p| {
            try w.print(" retry={?f},{d},{?f},{d},", .{ p.initial_interval, p.backoff_coefficient, p.maximum_interval, p.maximum_attempts });
            for (p.non_retryable_error_types, 0..) |t, n| try w.print("{s}{s}", .{ if (n > 0) "+" else "", t });
        } else try w.writeAll(" retry=null");
        try w.print(" priority={d},{s},{d}", .{ i.priority.priority_key, i.priority.fairness_key, i.priority.fairness_weight });
        const deadline = i.deadline() orelse return error.NoDeadline;
        const expected = i.started_time.?.addDuration(i.start_to_close_timeout.?);
        try w.print(" deadline_is_start_plus_start_to_close={}", .{deadline.nanoseconds == expected.nanoseconds});
        return out.written();
    }
    const Report = activity.Def("ReportInfo", report);

    const retry: workflow.RetryPolicy = .{
        .initial_interval = .fromSeconds(1),
        .backoff_coefficient = 3,
        .maximum_interval = .fromSeconds(20),
        .maximum_attempts = 4,
        .non_retryable_error_types = &.{ "Fatal", "Bad" },
    };

    fn regular(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeActivity(Report, .{
            .schedule_to_close_timeout = .fromSeconds(300),
            .start_to_close_timeout = .fromSeconds(30),
            .heartbeat_timeout = .fromSeconds(10),
            .retry_policy = retry,
            .priority = .{ .priority_key = 2, .fairness_key = "tenant-a", .fairness_weight = 1.5 },
        }, .{}).get();
    }
    const Regular = workflow.Def("ReportInfoRegular", regular);

    fn local(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeLocalActivity(Report, .{
            .schedule_to_close_timeout = .fromSeconds(300),
            .start_to_close_timeout = .fromSeconds(30),
            .retry_policy = retry,
        }, .{}).get();
    }
    const Local = workflow.Def("ReportInfoLocal", local);
};

test "an activity's info reports the timeouts, retry policy and priority it was scheduled with" {
    const env = try InfoTest.Env.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(InfoTest.Regular);
    try env.registerWorkflow(InfoTest.Local);
    try env.registerActivity(InfoTest.Report);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    try testing.expectEqualStrings(
        "s2c=5m st2c=30s hb=10s retry=1s,3,20s,4,Fatal+Bad priority=2,tenant-a,1.5 deadline_is_start_plus_start_to_close=true",
        try env.executeWorkflow(InfoTest.Regular, .{}, a, null),
    );
    try testing.expectEqualStrings(
        "s2c=5m st2c=30s hb=null retry=1s,3,20s,4,Fatal+Bad priority=0,,0 deadline_is_start_plus_start_to_close=true",
        try env.executeWorkflow(InfoTest.Local, .{}, a, null),
    );
}

/// An activity that waits for the worker to stop, end to end. The runner's tests cover it as
/// a local activity and in a session.
const WorkerStopTest = struct {
    const Env = @import("testing.zig").WorkflowEnvironment;

    var started: Io.Event = .unset;
    var returned: Io.Event = .unset;
    var returned_at: Io.Timestamp = .zero;
    var stopping_before: bool = true;

    /// Waits for the worker to stop on a coroutine of its own and returns.
    fn waitStop(ctx: *activity.Context) ![]const u8 {
        stopping_before = ctx.isWorkerStopping();
        var waiting = try ctx.io().concurrent(activity.Context.waitForWorkerStop, .{ctx});
        started.set(ctx.io());
        try waiting.await(ctx.io());
        if (!ctx.isWorkerStopping()) return error.NotStopping;
        returned_at = .now(ctx.io(), .awake);
        returned.set(ctx.io());
        return "drained";
    }
    const WaitStop = activity.Def("WaitForWorkerStop", waitStop);

    fn regular(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeActivity(WaitStop, .{ .start_to_close_timeout = .fromSeconds(60) }, .{}).get();
    }
    const Regular = workflow.Def("WaitStopRegular", regular);

    /// Starts `Workflow` on a worker with `period` to shut down gracefully, stops the worker
    /// once the activity waits, and expects the activity to have returned before the period
    /// passed, without a cancel. Returns the environment and the run for more checks.
    fn stopWhileWaiting(comptime Workflow: type, period: Io.Duration) !struct { *Env, client_mod.WorkflowRun([]const u8) } {
        started = .unset;
        returned = .unset;
        stopping_before = true;
        const env = try Env.start(testing.allocator, testing.io);
        errdefer env.deinit();
        env.worker.options.graceful_shutdown_period = period;
        try env.registerWorkflow(Workflow);
        try env.registerActivity(WaitStop);

        var run = try env.startWorkflow(Workflow, .{ .task_queue = "" }, .{});
        errdefer run.deinit();
        try started.wait(testing.io);
        const stopped_at = Io.Timestamp.now(testing.io, .awake);
        env.worker.stop();
        try env.running.?.await(testing.io);
        env.running = null;

        try testing.expect(!stopping_before);
        try testing.expect(returned.isSet());
        try testing.expect(stopped_at.durationTo(returned_at).nanoseconds < period.nanoseconds);
        return .{ env, run };
    }
};

test "an activity waiting in waitForWorkerStop returns when the worker stops and completes" {
    const period: Io.Duration = .fromSeconds(30);
    const env, var run = try WorkerStopTest.stopWhileWaiting(WorkerStopTest.Regular, period);
    defer env.deinit();
    defer run.deinit();
    try testing.expectEqual(1, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_COMPLETED));
    try testing.expectEqual(0, try CancelTest.countEvents(env, &run, .EVENT_TYPE_ACTIVITY_TASK_CANCELED));
}

test "waitUntilRunning returns once run polls, or fails if run returned first" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var empty = try Worker.init(testing.allocator, testing.io, &client, "wait-empty", .{});
    defer empty.deinit();
    try testing.expectError(error.NothingRegistered, empty.run());
    try testing.expectError(error.WorkerFailedToStart, empty.waitUntilRunning());

    var w = try Worker.init(testing.allocator, testing.io, &client, "wait-running", .{});
    defer w.deinit();
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    try w.waitUntilRunning();
    {
        w.stop_mutex.lockUncancelable(testing.io);
        defer w.stop_mutex.unlock(testing.io);
        try testing.expect(w.core_ptrs[0] != null);
    }
    w.stop();
    try running.await(testing.io);
    try testing.expectEqual(@as(?[]const u8, null), w.fatalMessage());
}

test "the first poll failure is recorded with its kind, task queue and detail" {
    var client = undefinedClient(); // only its logger is read: nothing is registered
    var w = try Worker.init(testing.allocator, testing.io, &client, "fatal", .{});
    defer w.deinit();
    w.recordPollFailure(.activity, "q1", error.PollFailed, "permission denied");
    w.recordPollFailure(.workflow, "q2", error.PollFailed, "later");
    try testing.expectEqualStrings("polling for activity tasks on task queue q1 failed: permission denied", w.fatalMessage().?);
    try testing.expectEqual(@as(?Worker.PollError, error.PollFailed), w.fatal);

    // Without a message from the core, the error's name is the detail.
    var bare = try Worker.init(testing.allocator, testing.io, &client, "bare", .{});
    defer bare.deinit();
    bare.recordPollFailure(.workflow, "q3", error.OutOfMemory, null);
    try testing.expectEqualStrings("polling for workflow tasks on task queue q3 failed: OutOfMemory", bare.fatalMessage().?);

    // A run clears the last run's failure first, even one that returns early.
    try testing.expectError(error.NothingRegistered, w.run());
    try testing.expectEqual(@as(?[]const u8, null), w.fatalMessage());
}

/// Runs a worker on a dev server, reports a poll failure to it as a poll loop does, and
/// expects `run` (through `runFn`) to shut down and return it.
fn expectPollFailureReturned(comptime runFn: fn (*Worker) Worker.RunError!void, task_queue: []const u8) !void {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {
        // best-effort shutdown
    };
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, task_queue, .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(runFn, .{&w});
    try w.waitUntilRunning();
    w.recordPollFailure(.activity, w.task_queue, error.PollFailed, "boom");
    try testing.expectError(error.PollFailed, running.await(testing.io));
    const expected = try testing.allocator.print("polling for activity tasks on task queue {s} failed: boom", .{task_queue});
    defer testing.allocator.free(expected);
    try testing.expectEqualStrings(expected, w.fatalMessage().?);
    w.stop_mutex.lockUncancelable(testing.io);
    defer w.stop_mutex.unlock(testing.io);
    try testing.expectEqual(@as(?*bridge.c.TemporalCoreWorker, null), w.core_ptrs[0]);
}

test "run returns a poll failure after shutting down" {
    try expectPollFailureReturned(HelloTest.runWorker, "poll-failure");
}

test "a worker runs again after a poll failure, and stays stopped after stop" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "run-after-poll-failure", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);

    // Run 1 ends with a poll failure.
    var first = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    try w.waitUntilRunning();
    w.recordPollFailure(.activity, w.task_queue, error.PollFailed, "boom");
    try testing.expectError(error.PollFailed, first.await(testing.io));

    // Run 2 polls again and runs a workflow and its activity; the workflow's result is what
    // shows run 2 polls.
    var second = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    var second_done = false;
    defer if (!second_done) {
        w.stop();
        second.await(testing.io) catch {};
    };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "run_after_poll_failure", .task_queue = "run-after-poll-failure", .execution_timeout = .fromSeconds(20) }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));
    w.stop();
    second_done = true;
    try second.await(testing.io);
    try testing.expectEqual(@as(?[]const u8, null), w.fatalMessage());

    // A user's stop is permanent: run 3 shuts down what it created and returns at once.
    try w.run();
    // It polled nothing, so `waitUntilRunning` reports it as failed to start, not run 2.
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    try testing.expectEqual(@as(?[]const u8, null), w.fatalMessage());
    w.stop_mutex.lockUncancelable(testing.io);
    defer w.stop_mutex.unlock(testing.io);
    try testing.expect(w.stop_requested);
    try testing.expectEqual(@as(?*bridge.c.TemporalCoreWorker, null), w.core_ptrs[0]);
}

test "waitUntilRunning reports the current run, not a first run that failed to start" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "wait-until-running-current", .{});
    defer w.deinit();

    // Before any run, a waiter blocks for the first, until it is canceled.
    var canceled = try testing.io.concurrent(Worker.waitUntilRunning, .{&w});
    try testing.expectError(error.Canceled, canceled.cancel(testing.io));

    // Run 1 fails to start.
    try testing.expectError(error.NothingRegistered, w.run());
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());

    // Run 2 polls: the workflow's result shows it, and `waitUntilRunning` then reports run 2.
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var second = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    var second_done = false;
    defer if (!second_done) {
        w.stop();
        second.await(testing.io) catch {};
    };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "wait_until_running_current", .task_queue = "wait-until-running-current", .execution_timeout = .fromSeconds(20) }, .{"Temporal"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));
    try w.waitUntilRunning();

    // After it returns, it is still the most recent run.
    w.stop();
    second_done = true;
    try second.await(testing.io);
    try w.waitUntilRunning();

    // A run after `stop` polls nothing, so it failed to start.
    try w.run();
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
}

/// Holds the background task before it enters the Worker and observes whether the readiness
/// waiter parks while that task is held. Only the first launch is held.
const HeldWorkerTask = struct {
    const Start = *const fn (context: *const anyopaque, result: *anyopaque) void;

    var inner: Io = undefined;
    var vtable: Io.VTable = undefined;
    var start_task: ?Start = null;
    var release: Io.Event = .unset;
    var observed: Io.Event = .unset;
    var waiting: std.atomic.Value(bool) = .init(false);

    fn io(base: Io) Io {
        inner = base;
        start_task = null;
        release.reset();
        observed.reset();
        waiting.store(false, .release);
        vtable = base.vtable.*;
        vtable.concurrent = concurrent;
        vtable.futexWait = futexWait;
        return .{ .userdata = base.userdata, .vtable = &vtable };
    }

    fn concurrent(
        userdata: ?*anyopaque,
        result_len: usize,
        result_alignment: std.mem.Alignment,
        context: []const u8,
        context_alignment: std.mem.Alignment,
        start: Start,
    ) Io.ConcurrentError!*Io.AnyFuture {
        if (start_task == null) {
            start_task = start;
            return inner.vtable.concurrent(userdata, result_len, result_alignment, context, context_alignment, runHeld);
        }
        return inner.vtable.concurrent(userdata, result_len, result_alignment, context, context_alignment, start);
    }

    fn runHeld(context: *const anyopaque, result: *anyopaque) void {
        release.waitUncancelable(inner);
        start_task.?(context, result);
    }

    fn futexWait(userdata: ?*anyopaque, ptr: *const u32, expected: u32, timeout: Io.Timeout) Io.Cancelable!void {
        waiting.store(true, .release);
        observed.set(inner);
        return inner.vtable.futexWait(userdata, ptr, expected, timeout);
    }

    fn waitForStart(w: *Worker) error{ Canceled, WorkerFailedToStart }!void {
        defer observed.set(inner);
        return w.waitUntilRunning();
    }
};

test "background Worker readiness waits for a delayed second run after NothingRegistered" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    const io = HeldWorkerTask.io(testing.io);
    var w = try Worker.init(testing.allocator, io, &client, "delayed-worker-retry", .{ .failure_stack_traces = false });
    defer w.deinit();
    try testing.expectError(error.NothingRegistered, w.run());
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    try w.registerActivity(HelloTest.Greet);

    var running = try w.runInBackground();
    defer {
        w.stop();
        HeldWorkerTask.release.set(testing.io);
        running.await(io) catch {};
    }
    var waiter = try testing.io.concurrent(HeldWorkerTask.waitForStart, .{&w});
    defer waiter.cancel(testing.io) catch {};
    HeldWorkerTask.observed.waitUncancelable(testing.io);
    try testing.expect(HeldWorkerTask.waiting.load(.acquire));
    HeldWorkerTask.release.set(testing.io);
    try waiter.await(testing.io);

    w.stop();
    try running.await(io);
    try w.waitUntilRunning();
}

test "background Worker readiness settles a refused task launch and permits another run" {
    var client = try client_mod.Client.init(testing.allocator, testing.io, .{ .host_port = "127.0.0.1:1" });
    defer client.close();
    const io = ScarceConcurrency.io(testing.io, 0);
    var w = try Worker.init(testing.allocator, io, &client, "refused-worker-launch", .{});
    defer w.deinit();

    try testing.expectError(error.ConcurrencyUnavailable, w.runInBackground());
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());

    ScarceConcurrency.allowed.store(1, .release);
    var running = try w.runInBackground();
    try testing.expectError(error.NothingRegistered, running.await(io));
    try testing.expectError(error.WorkerFailedToStart, w.waitUntilRunning());
    try testing.expectEqual(@as(u64, 2), w.started_generation);
}

test "runUntilSignal returns a poll failure after shutting down" {
    try expectPollFailureReturned(HelloTest.runWorkerUntilSignal, "poll-failure-signal");
    SignalWatcher.mutex.lockUncancelable(testing.io);
    defer SignalWatcher.mutex.unlock(testing.io);
    try testing.expectEqual(0, SignalWatcher.workers.len());
}

test "one SIGTERM stops every worker running until a signal, then the previous handler is back" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var a = try Worker.init(testing.allocator, testing.io, &client, "signal-a", .{});
    defer a.deinit();
    try a.registerActivity(HelloTest.Greet);
    var b = try Worker.init(testing.allocator, testing.io, &client, "signal-b", .{});
    defer b.deinit();
    try b.registerActivity(HelloTest.Greet);

    var running_a = try testing.io.concurrent(HelloTest.runWorkerUntilSignal, .{&a});
    var running_b = try testing.io.concurrent(HelloTest.runWorkerUntilSignal, .{&b});
    // Both must be registered before the signal, or the second would start after it.
    while (true) {
        SignalWatcher.mutex.lockUncancelable(testing.io);
        const both = SignalWatcher.workers.len() == 2;
        SignalWatcher.mutex.unlock(testing.io);
        if (both) break;
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    }
    try std.posix.kill(std.c.getpid(), .TERM);
    try running_a.await(testing.io);
    try running_b.await(testing.io);

    var current: std.posix.Sigaction = undefined;
    std.posix.sigaction(.TERM, null, &current);
    try testing.expect(current.handler.handler != SignalWatcher.onSignal);
    try testing.expectEqual(@as(?std.Thread, null), SignalWatcher.thread);
}

test "a SIGTERM delivered to the signal watcher's own thread while it reads still stops the worker" {
    var client = undefinedClient();
    var w = try Worker.init(testing.allocator, testing.io, &client, "signal-watcher-thread", .{});
    defer w.deinit();
    var node: SignalWatcher.Node = .{ .worker = &w };
    try SignalWatcher.register(&node);
    defer SignalWatcher.unregister(&node);

    const handle: std.c.pthread_t = handle: {
        SignalWatcher.mutex.lockUncancelable(testing.io);
        defer SignalWatcher.mutex.unlock(testing.io);
        break :handle SignalWatcher.thread.?.getHandle();
    };
    // Lets the just-spawned watcher thread block in `read`. A signal that lands before the
    // read reaches it through the pipe without interrupting it, and wouldn't exercise the
    // retry.
    try testing.io.sleep(.fromMilliseconds(100), .awake);
    try testing.expectEqual(@as(c_int, 0), std.c.pthread_kill(handle, .TERM));

    const deadline = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(10), .clock = .awake });
    const stopped = while (true) {
        w.stop_mutex.lockUncancelable(testing.io);
        const requested = w.stop_requested;
        w.stop_mutex.unlock(testing.io);
        if (requested) break true;
        if (deadline.durationFromNow(testing.io).raw.nanoseconds <= 0) break false;
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    };
    try testing.expect(stopped);
}

/// The one record of `recorder` with `message` at info level; fails when there is none or
/// more than one. Its strings stay valid until `recorder.deinit()`.
fn onlyInfoRecord(recorder: *@import("testing.zig").LogRecorder, message: []const u8) !@import("testing.zig").LogRecorder.Record {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var found: ?@import("testing.zig").LogRecorder.Record = null;
    for (try recorder.records(arena.allocator())) |rec| {
        if (rec.level != .info or !std.mem.eql(u8, rec.message, message)) continue;
        if (found != null) return error.TestUnexpectedResult;
        found = rec;
    }
    return found orelse error.TestUnexpectedResult;
}

test "a worker's Started Worker and Stopped Worker records reach its sink" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client_recorder: @import("testing.zig").LogRecorder = .init(testing.allocator, testing.io);
    defer client_recorder.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target, .logger = client_recorder.sink() });
    defer client.close();

    // One worker inherits the client's sink, the other has its own.
    var own_recorder: @import("testing.zig").LogRecorder = .init(testing.allocator, testing.io);
    defer own_recorder.deinit();
    for ([_]?*@import("testing.zig").LogRecorder{ null, &own_recorder }, [_][]const u8{ "lifecycle-inherited", "lifecycle-own" }) |own, task_queue| {
        const recorder = own orelse &client_recorder;
        var w = try Worker.init(testing.allocator, testing.io, &client, task_queue, .{ .logger = if (own) |r| r.sink() else null });
        defer w.deinit();
        try w.registerActivity(HelloTest.Greet);
        var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
        w.waitUntilRunning() catch |err| {
            w.stop();
            running.await(testing.io) catch {};
            return err;
        };
        w.stop();
        try running.await(testing.io);
        const started = try onlyInfoRecord(recorder, "Started Worker");
        try testing.expectEqualStrings(client.namespace, started.get("Namespace").?);
        try testing.expectEqualStrings(task_queue, started.get("TaskQueue").?);
        const stopped = try onlyInfoRecord(recorder, "Stopped Worker");
        try testing.expectEqualStrings(client.namespace, stopped.get("Namespace").?);
        try testing.expectEqualStrings(task_queue, stopped.get("TaskQueue").?);
    }
    // The worker with its own sink wrote nothing to the client's.
    try testing.expectEqual(1, client_recorder.count(.info, "Started Worker"));
    try testing.expectEqual(1, client_recorder.count(.info, "Stopped Worker"));
}

test "a stop signal is logged once to each distinct sink of the workers it stops" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var shared: @import("testing.zig").LogRecorder = .init(testing.allocator, testing.io);
    defer shared.deinit();
    var own: @import("testing.zig").LogRecorder = .init(testing.allocator, testing.io);
    defer own.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target, .logger = shared.sink() });
    defer client.close();

    // Two workers on the client's sink, one on its own.
    var a = try Worker.init(testing.allocator, testing.io, &client, "signal-log-a", .{});
    defer a.deinit();
    try a.registerActivity(HelloTest.Greet);
    var b = try Worker.init(testing.allocator, testing.io, &client, "signal-log-b", .{ .logger = shared.sink() });
    defer b.deinit();
    try b.registerActivity(HelloTest.Greet);
    var c = try Worker.init(testing.allocator, testing.io, &client, "signal-log-c", .{ .logger = own.sink() });
    defer c.deinit();
    try c.registerActivity(HelloTest.Greet);

    var running_a = try testing.io.concurrent(HelloTest.runWorkerUntilSignal, .{&a});
    var running_b = try testing.io.concurrent(HelloTest.runWorkerUntilSignal, .{&b});
    var running_c = try testing.io.concurrent(HelloTest.runWorkerUntilSignal, .{&c});
    // All must be registered before the signal, or a later one would start after it. If
    // they aren't within 10 s the test stops them itself and fails.
    const deadline = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(10), .clock = .awake });
    const registered = while (true) {
        SignalWatcher.mutex.lockUncancelable(testing.io);
        const all = SignalWatcher.workers.len() == 3;
        SignalWatcher.mutex.unlock(testing.io);
        if (all) break true;
        if (deadline.durationFromNow(testing.io).raw.nanoseconds <= 0) break false;
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    };
    if (registered) try std.posix.kill(std.c.getpid(), .TERM) else for ([_]*Worker{ &a, &b, &c }) |w| w.stop();
    try running_a.await(testing.io);
    try running_b.await(testing.io);
    try running_c.await(testing.io);
    try testing.expect(registered);

    const message = "Worker received a stop signal, shutting down";
    try testing.expectEqual(1, shared.count(.info, message));
    try testing.expectEqual(1, own.count(.info, message));
}

// With no workflow cache, every activation replays the run from the start, so the workflow's
// first log call runs again (replaying) once the activity's result arrives.
test "workflow and activity logs reach the worker's sink with their context fields, and replays log only when asked" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};

    var client_sink: RecordingSink = .{};
    defer client_sink.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{
        .host_port = server.target,
        .logger = client_sink.sink(),
        .core_log_level = .debug,
    });
    defer client.close();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    for ([_]bool{ false, true }) |log_during_replay| {
        var sink: RecordingSink = .{};
        defer sink.deinit();
        const task_queue = if (log_during_replay) "logs-replaying" else "logs";
        var w = try Worker.init(testing.allocator, testing.io, &client, task_queue, .{
            .max_cached_workflows = 0,
            .logger = sink.sink(),
            .log_during_replay = log_during_replay,
        });
        defer w.deinit();
        try w.registerWorkflow(HelloTest.Hello);
        try w.registerActivity(HelloTest.Greet);
        var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
        defer {
            w.stop();
            running.await(testing.io) catch {};
        }

        const id = if (log_during_replay) "logs-replaying-wf" else "logs-wf";
        var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = id, .task_queue = task_queue }, .{"Temporal"});
        defer run.deinit();
        try testing.expectEqualStrings("Hello Temporal!", try run.get(arena.allocator()));

        const workflow_fields = [_]log_mod.Field{
            .{ .key = "name", .value = "Temporal" },
            .{ .key = "WorkflowType", .value = "Workflow" },
            .{ .key = "WorkflowID", .value = id },
            .{ .key = "RunID", .value = run.run_id },
        };
        const started = sink.count("HelloWorld workflow started", &workflow_fields);
        if (log_during_replay) try testing.expect(started >= 2) else try testing.expectEqual(1, started);
        try testing.expectEqual(1, sink.count("HelloWorld workflow completed.", &.{.{ .key = "result", .value = "Hello Temporal!" }}));
        try testing.expectEqual(1, sink.count("Activity", &.{
            .{ .key = "name", .value = "Temporal" },
            .{ .key = "ActivityType", .value = "Activity" },
            .{ .key = "Attempt", .value = "1" },
            .{ .key = "WorkflowType", .value = "Workflow" },
            .{ .key = "WorkflowID", .value = id },
            .{ .key = "RunID", .value = run.run_id },
        }));
        // Nothing went to the client's sink: the worker's overrides it.
        try testing.expectEqual(0, client_sink.count("Activity", &.{}));
    }
    // The core logs at debug level while it polls and completes tasks.
    try testing.expect(client_sink.coreRecords() > 0);
}

test "a worker without its own sink uses its client's" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};

    var sink: RecordingSink = .{};
    defer sink.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target, .logger = sink.sink() });
    defer client.close();
    var w = try Worker.init(testing.allocator, testing.io, &client, "client-logs", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(HelloTest.Hello, .{ .id = "client-logs-wf", .task_queue = "client-logs" }, .{"Temporal"});
    defer run.deinit();
    _ = try run.get(arena.allocator());
    try testing.expectEqual(1, sink.count("HelloWorld workflow started", &.{.{ .key = "WorkflowID", .value = "client-logs-wf" }}));
    try testing.expectEqual(1, sink.count("Activity", &.{.{ .key = "WorkflowID", .value = "client-logs-wf" }}));
}

/// Passes payloads through and records, for each call, the propagated tenant and the
/// workflow its context names. Used from one thread.
const ContextRecordingCodec = struct {
    const tenant = propagation.key([]const u8, "tenant");
    arena: Allocator,
    calls: std.ArrayList([]const u8) = .empty,

    fn codec(r: *ContextRecordingCodec) converter.PayloadCodec {
        return .{ .ptr = r, .vtable = &.{ .encode = plain, .decode = plain, .encodeWithContext = encode, .decodeWithContext = decode } };
    }

    fn plain(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return arena.dupe(converter.Payload, payloads);
    }

    fn encode(ptr: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        try record(ptr, "encode", context);
        return arena.dupe(converter.Payload, payloads);
    }

    fn decode(ptr: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        try record(ptr, "decode", context);
        return arena.dupe(converter.Payload, payloads);
    }

    fn record(ptr: *anyopaque, what: []const u8, context: *const converter.Context) !void {
        const r: *ContextRecordingCodec = @ptrCast(@alignCast(ptr));
        var call = try r.arena.print("{s} tenant={s} {s}/{s}/{s}", .{ what, context.values.get(tenant) orelse "-", context.namespace, context.workflow_type, context.workflow_id });
        if (context.nexus) |n| call = try r.arena.print("{s} nexus={s}/{s}/{s}", .{ call, n.endpoint, n.service, n.operation });
        try r.calls.append(r.arena, call);
    }
};

test "an activity's info carries its Start task's times, timeouts, retry policy and priority" {
    var start: task_pb.Start = .{ .activity_id = "1", .activity_type = "Charge", .attempt = 2 };
    {
        const bare = activityInfo(&start, "tq", "token");
        try testing.expect(bare.started_time == null);
        try testing.expectEqual(null, bare.schedule_to_close_timeout);
        try testing.expectEqual(null, bare.start_to_close_timeout);
        try testing.expectEqual(null, bare.heartbeat_timeout);
        try testing.expect(bare.retry_policy == null);
        try testing.expectEqual(@as(i32, 0), bare.priority.priority_key);
        try testing.expectEqualStrings("", bare.priority.fairness_key);
        try testing.expectEqual(@as(f32, 0), bare.priority.fairness_weight);
        try testing.expectEqual(null, bare.deadline());
    }
    // Zero durations mean unset.
    start.schedule_to_close_timeout = .{};
    start.heartbeat_timeout = .{ .seconds = 0 };
    {
        const zero = activityInfo(&start, "tq", "token");
        try testing.expectEqual(null, zero.schedule_to_close_timeout);
        try testing.expectEqual(null, zero.heartbeat_timeout);
    }

    var non_retryable = [_][]const u8{"Fatal"};
    start.schedule_to_close_timeout = .{ .seconds = 300 };
    start.start_to_close_timeout = .{ .seconds = 30, .nanos = 5 };
    start.heartbeat_timeout = .{ .seconds = 10 };
    start.retry_policy = .{
        .initial_interval = .{ .seconds = 1 },
        .backoff_coefficient = 2,
        .maximum_attempts = 5,
        .non_retryable_error_types = .fromOwnedSlice(&non_retryable),
    };
    start.priority = .{ .priority_key = 2, .fairness_key = "tenant-a", .fairness_weight = 1.5 };
    start.scheduled_time = .{ .seconds = 100 };
    start.current_attempt_scheduled_time = .{ .seconds = 105, .nanos = 7 };
    start.started_time = .{ .seconds = 106 };
    const info = activityInfo(&start, "tq", "token");
    try testing.expectEqual(@as(i96, 100 * std.time.ns_per_s), info.scheduled_time.?.nanoseconds);
    try testing.expectEqual(@as(i96, 105 * std.time.ns_per_s + 7), info.current_attempt_scheduled_time.?.nanoseconds);
    try testing.expectEqual(@as(i96, 106 * std.time.ns_per_s), info.started_time.?.nanoseconds);
    try testing.expectEqualStrings("Charge", info.activity_type);
    try testing.expectEqual(@as(u32, 2), info.attempt);
    try testing.expectEqual(@as(i96, 300 * std.time.ns_per_s), info.schedule_to_close_timeout.?.nanoseconds);
    try testing.expectEqual(@as(i96, 30 * std.time.ns_per_s + 5), info.start_to_close_timeout.?.nanoseconds);
    try testing.expectEqual(@as(i96, 10 * std.time.ns_per_s), info.heartbeat_timeout.?.nanoseconds);
    const rp = info.retry_policy.?;
    try testing.expectEqual(@as(i96, std.time.ns_per_s), rp.initial_interval.?.nanoseconds);
    try testing.expectEqual(@as(f64, 2), rp.backoff_coefficient);
    try testing.expectEqual(null, rp.maximum_interval);
    try testing.expectEqual(@as(i32, 5), rp.maximum_attempts);
    try testing.expectEqual(1, rp.non_retryable_error_types.len);
    try testing.expectEqualStrings("Fatal", rp.non_retryable_error_types[0]);
    try testing.expectEqual(@as(i32, 2), info.priority.priority_key);
    try testing.expectEqualStrings("tenant-a", info.priority.fairness_key);
    try testing.expectEqual(@as(f32, 1.5), info.priority.fairness_weight);
    // Started at 106 s with 30 s to run, before the schedule-to-close end at 400 s.
    try testing.expectEqual(@as(i96, 136 * std.time.ns_per_s + 5), info.deadline().?.nanoseconds);
}

const CodecContextTest = struct {
    fn echo(ctx: *workflow.Context, text: []const u8) ![]const u8 {
        _ = ctx;
        return text;
    }
    const Echo = workflow.Def("Echo", echo);
};

const MemoryLimitTest = struct {
    fn nap(ctx: *workflow.Context) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(30), .awake);
        return "rested";
    }
    const Nap = workflow.Def("Nap", nap);
};

test "the workflow runner passes the memory limit to its runs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, MemoryLimitTest.Nap.workflow_name, MemoryLimitTest.Nap.registered);

    for ([_]?usize{ null, 1 }) |limit| {
        var runner: WorkflowRunner = .{
            .gpa = testing.allocator,
            .workflows = &workflows,
            .task_queue = "tq",
            .namespace = "ns",
            .stack_size = 64 * 1024,
            .memory_limit = limit,
            .logger = .{ .ptr = null, .vtable = &.{ .log = struct {
                fn f(_: ?*anyopaque, _: log_mod.Level, _: []const u8, _: []const log_mod.Field) void {}
            }.f } },
        };
        defer runner.deinit();
        const init: act_pb.InitializeWorkflow = .{ .workflow_type = "Nap", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
        var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
        try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
        var bytes: Io.Writer.Allocating = .init(a);
        try act.encode(&bytes.writer, a);
        const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
        if (limit == null) {
            try testing.expect(completion.status.?.successful.commands.items[0].variant.? == .start_timer);
        } else {
            const f = completion.status.?.failed.failure.?;
            try testing.expectEqualStrings("WorkflowMemoryLimitExceeded", failure_mod.applicationType(f).?);
        }
    }
}

/// A `WorkflowCompletionHook` that records each call. Used from one thread.
const RecordingCompletionHook = struct {
    arena: Allocator,
    calls: std.ArrayList(Call) = .empty,

    const Call = struct { run_id: []const u8, closing: ?WorkflowCompletionHook.Closing };

    fn hook(h: *RecordingCompletionHook) WorkflowCompletionHook {
        return .{ .ctx = h, .before = before };
    }

    fn before(ctx: *anyopaque, run_id: []const u8, closing: ?WorkflowCompletionHook.Closing) void {
        const h: *RecordingCompletionHook = @ptrCast(@alignCast(ctx));
        var copy = closing;
        // zlinter-disable no_panic - non-error test hook
        if (copy) |*c| c.workflow_id = h.arena.dupe(u8, c.workflow_id) catch @panic("OOM");
        h.calls.append(h.arena, .{ .run_id = h.arena.dupe(u8, run_id) catch @panic("OOM"), .closing = copy }) catch @panic("OOM");
        // zlinter-enable no_panic
    }
};

test "the workflow runner names the closing command of a completion to its completion hook" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, CodecContextTest.Echo.workflow_name, CodecContextTest.Echo.registered);
    try workflows.put(testing.allocator, MemoryLimitTest.Nap.workflow_name, MemoryLimitTest.Nap.registered);
    var recorder: RecordingCompletionHook = .{ .arena = a };
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .workflow_completion_hook = recorder.hook(),
        .logger = .{ .ptr = null, .vtable = &.{ .log = struct {
            fn f(_: ?*anyopaque, _: log_mod.Level, _: []const u8, _: []const log_mod.Field) void {}
        }.f } },
    };
    defer runner.deinit();

    const Status = enum { successful, failed };
    const cases = [_]struct { run_id: []const u8, workflow_type: []const u8, status: Status }{
        // Returns at once: complete_workflow_execution.
        .{ .run_id = "run-1", .workflow_type = "Echo", .status = .successful },
        // Starts a timer: the run stays open.
        .{ .run_id = "run-2", .workflow_type = "Nap", .status = .successful },
        // Not registered: a failed workflow task.
        .{ .run_id = "run-3", .workflow_type = "Unknown", .status = .failed },
    };
    for (cases) |c| {
        var init: act_pb.InitializeWorkflow = .{ .workflow_type = c.workflow_type, .workflow_id = try a.print("wf-{s}", .{c.run_id}), .randomness_seed = 7, .attempt = 1 };
        if (std.mem.eql(u8, c.workflow_type, "Echo")) init.arguments = try converter.toPayloads(a, .{@as([]const u8, "hi")});
        var act: act_pb.WorkflowActivation = .{ .run_id = c.run_id, .timestamp = .{ .seconds = 1_700_000_000 } };
        try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
        var bytes: Io.Writer.Allocating = .init(a);
        try act.encode(&bytes.writer, a);
        var fallback_buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;
        const response = runner.respond(bytes.written(), a, testing.io, &fallback_buf, null);
        var reader: Io.Reader = .fixed(response.completion.bytes);
        const sent = try done_pb.WorkflowActivationCompletion.decode(&reader, a);
        const got: Status = switch (sent.status.?) {
            .successful => .successful,
            .failed => .failed,
        };
        try testing.expectEqual(c.status, got);
        runner.beforeCompletion(c.run_id, response.completion.closing);
    }

    const calls = recorder.calls.items;
    try testing.expectEqual(3, calls.len);
    try testing.expectEqualStrings("run-1", calls[0].run_id);
    const closing = calls[0].closing.?;
    try testing.expectEqual(WorkflowCompletionHook.Command.completed, closing.command);
    try testing.expectEqualStrings("wf-run-1", closing.workflow_id);
    try testing.expect(!closing.cron);
    try testing.expect(!closing.retries);
    try testing.expectEqualStrings("run-2", calls[1].run_id);
    try testing.expectEqual(null, calls[1].closing);
    try testing.expectEqualStrings("run-3", calls[2].run_id);
    try testing.expectEqual(null, calls[2].closing);

    // Progress of a run: not a replay's successful completion, closing or not, nor the answer
    // to a query of the run, the replay and answer of a query of a closed run.
    {
        var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-run-5", .randomness_seed = 7, .attempt = 1 };
        init.arguments = try converter.toPayloads(a, .{@as([]const u8, "hi")});
        var replay: act_pb.WorkflowActivation = .{ .run_id = "run-5", .timestamp = .{ .seconds = 1_700_000_000 }, .is_replaying = true };
        try replay.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
        var bytes: Io.Writer.Allocating = .init(a);
        try replay.encode(&bytes.writer, a);
        var fallback_buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;
        const replayed = runner.respond(bytes.written(), a, testing.io, &fallback_buf, null).completion;
        try testing.expect(!replayed.progress);
        try testing.expectEqual(WorkflowCompletionHook.Command.completed, replayed.closing.?.command);

        var query: act_pb.WorkflowActivation = .{ .run_id = "run-5", .timestamp = .{ .seconds = 1_700_000_000 } };
        try query.jobs.append(a, .{ .variant = .{ .query_workflow = .{ .query_id = "q-1", .query_type = "__stack_trace" } } });
        var query_bytes: Io.Writer.Allocating = .init(a);
        try query.encode(&query_bytes.writer, a);
        const answered = runner.respond(query_bytes.written(), a, testing.io, &fallback_buf, null).completion;
        try testing.expect(!answered.progress);
        try testing.expectEqual(null, answered.closing);
    }
    // Failed completions: one of an activation that only answers queries isn't progress
    // (a query of a run that isn't cached here); one of a replay is, as the run can't go on
    // from it on this worker; and so is one of the run's own activation.
    {
        var fallback_buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;
        var query: act_pb.WorkflowActivation = .{ .run_id = "run-6", .timestamp = .{ .seconds = 1_700_000_000 } };
        try query.jobs.append(a, .{ .variant = .{ .query_workflow = .{ .query_id = "q-2", .query_type = "__stack_trace" } } });
        var query_bytes: Io.Writer.Allocating = .init(a);
        try query.encode(&query_bytes.writer, a);
        const failed_query = runner.respond(query_bytes.written(), a, testing.io, &fallback_buf, null).completion;
        var reader: Io.Reader = .fixed(failed_query.bytes);
        try testing.expect((try done_pb.WorkflowActivationCompletion.decode(&reader, a)).status.? == .failed);
        try testing.expect(!failed_query.progress);

        for ([_]bool{ true, false }, [_][]const u8{ "run-7", "run-8" }) |replaying, run_id| {
            const init: act_pb.InitializeWorkflow = .{ .workflow_type = "Unknown", .workflow_id = "wf-unknown", .randomness_seed = 7, .attempt = 1 };
            var act: act_pb.WorkflowActivation = .{ .run_id = run_id, .timestamp = .{ .seconds = 1_700_000_000 }, .is_replaying = replaying };
            try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
            var bytes: Io.Writer.Allocating = .init(a);
            try act.encode(&bytes.writer, a);
            const failed = runner.respond(bytes.written(), a, testing.io, &fallback_buf, null).completion;
            var failed_reader: Io.Reader = .fixed(failed.bytes);
            try testing.expect((try done_pb.WorkflowActivationCompletion.decode(&failed_reader, a)).status.? == .failed);
            try testing.expect(failed.progress);
        }
    }

    // A runner without a hook names no closing command.
    runner.workflow_completion_hook = null;
    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-run-4", .randomness_seed = 7, .attempt = 1 };
    init.arguments = try converter.toPayloads(a, .{@as([]const u8, "hi")});
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-4", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes: Io.Writer.Allocating = .init(a);
    try act.encode(&bytes.writer, a);
    var fallback_buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;
    try testing.expectEqual(null, runner.respond(bytes.written(), a, testing.io, &fallback_buf, null).completion.closing);
}

test "the workflow runner hands codecs the run's propagated values and identity" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var recorder: ContextRecordingCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{recorder.codec()};
    const propagators = [_]propagation.ContextPropagator{propagation.HeaderPropagator(ContextRecordingCodec.tenant).propagator};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, CodecContextTest.Echo.workflow_name, CodecContextTest.Echo.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
        .propagators = &propagators,
    };
    defer runner.deinit();

    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    init.arguments = try converter.toPayloads(a, .{@as([]const u8, "hi")});
    try init.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes: Io.Writer.Allocating = .init(a);
    try act.encode(&bytes.writer, a);

    const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
    const commands = completion.status.?.successful.commands.items;
    try testing.expectEqualStrings("\"hi\"", commands[0].variant.?.complete_workflow_execution.result.?.data);
    // The start header is decoded before its values are known; the arguments and the
    // completion see them.
    const want = [_][]const u8{
        "decode tenant=- ns/Echo/wf-1",
        "decode tenant=acme ns/Echo/wf-1",
        "encode tenant=acme ns/Echo/wf-1",
    };
    try testing.expectEqual(want.len, recorder.calls.items.len);
    for (want, recorder.calls.items) |w, got| try testing.expectEqualStrings(w, got);
    // The workflow saw the header decoded once, not dropped by the two-step decode.
    try testing.expectEqualStrings("acme", runner.runs.get("run-1").?.inst.propagated.get(ContextRecordingCodec.tenant).?);
}

/// `HeaderPropagator(ContextRecordingCodec.tenant)`, counting its extractions. Used from one
/// thread.
const CountingPropagator = struct {
    extracts: usize = 0,

    fn propagator(c: *CountingPropagator) propagation.ContextPropagator {
        return .{ .ptr = c, .vtable = &.{ .inject = inject, .extract = extract } };
    }

    fn inject(_: ?*anyopaque, arena: Allocator, values: *const propagation.Values, header: *converter.HeaderWriter) error{OutOfMemory}!void {
        return propagation.HeaderPropagator(ContextRecordingCodec.tenant).propagator.inject(arena, values, header);
    }

    fn extract(ptr: ?*anyopaque, arena: Allocator, header: converter.Header, values: *propagation.Values) converter.DecodeError!void {
        const c: *CountingPropagator = @ptrCast(@alignCast(ptr.?));
        c.extracts += 1;
        return propagation.HeaderPropagator(ContextRecordingCodec.tenant).propagator.extract(arena, header, values);
    }
};

test "the workflow runner extracts a run's start header once on its first activation, with or without codecs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, CodecContextTest.Echo.workflow_name, CodecContextTest.Echo.registered);

    for ([_]bool{ false, true }) |with_codecs| {
        var recorder: ContextRecordingCodec = .{ .arena = a };
        const codecs = [_]converter.PayloadCodec{recorder.codec()};
        var counter: CountingPropagator = .{};
        const propagators = [_]propagation.ContextPropagator{counter.propagator()};
        var runner: WorkflowRunner = .{
            .gpa = testing.allocator,
            .workflows = &workflows,
            .task_queue = "tq",
            .namespace = "ns",
            .stack_size = 256 * 1024,
            .codecs = if (with_codecs) &codecs else &.{},
            .propagators = &propagators,
        };
        defer runner.deinit();

        var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
        init.arguments = try converter.toPayloads(a, .{@as([]const u8, "hi")});
        try init.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
        var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
        try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
        var bytes: Io.Writer.Allocating = .init(a);
        try act.encode(&bytes.writer, a);

        const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
        try testing.expect(completion.status.?.successful.commands.items[0].variant.? == .complete_workflow_execution);
        try testing.expectEqual(@as(usize, 1), counter.extracts);
        const inst = runner.runs.get("run-1").?.inst;
        try testing.expectEqualStrings("acme", inst.propagated.get(ContextRecordingCodec.tenant).?);
        try testing.expectEqualStrings("acme", (try inst.header.value([]const u8, a, "tenant")).?);
        if (with_codecs) {
            // The arguments were decoded with the values the run extracted.
            try testing.expectEqualStrings("decode tenant=acme ns/Echo/wf-1", recorder.calls.items[1]);
        } else {
            try testing.expectEqual(@as(usize, 0), recorder.calls.items.len);
        }
    }
}

test "the workflow runner fails the task and caches nothing when the codecs cannot decode a new run's start header" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, CodecContextTest.Echo.workflow_name, CodecContextTest.Echo.registered);
    const Failing = struct {
        fn decode(_: *anyopaque, _: Allocator, _: Io, _: []const converter.Payload) converter.CodecError![]converter.Payload {
            return error.CodecFailed;
        }
        fn encode(_: *anyopaque, arena_: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
            return arena_.dupe(converter.Payload, payloads);
        }
    };
    const codecs = [_]converter.PayloadCodec{.{ .ptr = undefined, .vtable = &.{ .encode = Failing.encode, .decode = Failing.decode } }};
    var counter: CountingPropagator = .{};
    const propagators = [_]propagation.ContextPropagator{counter.propagator()};
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
        .propagators = &propagators,
    };
    defer runner.deinit();

    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    try init.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes: Io.Writer.Allocating = .init(a);
    try act.encode(&bytes.writer, a);

    const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
    const failure = completion.status.?.failed.failure.?;
    try testing.expectEqualStrings("decoding the workflow activation's payloads with the client's codecs failed: CodecFailed", failure.message);
    try testing.expectEqual(@as(usize, 0), counter.extracts);
    try testing.expect(runner.runs.get("run-1") == null);
}

test "the workflow runner resolves stored payloads before the workflow and stores its result, and fails the task when storage fails" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, CodecContextTest.Echo.workflow_name, CodecContextTest.Echo.registered);
    var memory: @import("testing.zig").MemoryStorageDriver = .init(testing.allocator, .{});
    defer memory.deinit();
    const drivers = [_]converter.StorageDriver{memory.driver()};
    const storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 0 };
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
        .external_storage = storage,
    };
    defer runner.deinit();

    // The input arrives stored, as the client sent it: codec-encoded, then stored.
    const input = try converter.encodeStoredPayloads(&codecs, &storage, a, testing.io, &.{}, &.{try converter.toPayload(a, @as([]const u8, "stored input"))});
    try testing.expect(converter.isStorageReference(input[0]));
    const Activation = struct {
        fn start(arena_: Allocator, run_id: []const u8, arg: converter.Payload, header: ?converter.Payload) ![]const u8 {
            var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
            try init.arguments.append(arena_, arg);
            if (header) |h| try init.headers.append(arena_, .{ .key = "trace", .value = h });
            var act: act_pb.WorkflowActivation = .{ .run_id = run_id, .timestamp = .{ .seconds = 1_700_000_000 } };
            try act.jobs.append(arena_, .{ .variant = .{ .initialize_workflow = init } });
            var bytes: Io.Writer.Allocating = .init(arena_);
            try act.encode(&bytes.writer, arena_);
            return bytes.written();
        }
    };

    const completion = (try runner.handle(try Activation.start(a, "run-1", input[0], null), a, testing.io)).completion;
    const commands = completion.status.?.successful.commands.items;
    const result = commands[0].variant.?.complete_workflow_execution.result.?;
    try testing.expect(converter.isStorageReference(result));
    const decoded = try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, &.{result});
    try testing.expectEqualStrings("stored input", try converter.fromPayload([]const u8, a, decoded[0]));

    memory.setFailing(testing.io, .{ .retrieve = true });
    const not_retrieved = (try runner.handle(try Activation.start(a, "run-2", input[0], null), a, testing.io)).completion;
    try testing.expectEqual(.WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, not_retrieved.status.?.failed.force_cause);
    try testing.expectEqualStrings("ExternalStorageError", not_retrieved.status.?.failed.failure.?.failure_info.?.application_failure_info.type);
    try testing.expectEqualStrings("retrieving the workflow activation's payloads from external storage failed: StorageFailed", not_retrieved.status.?.failed.failure.?.message);

    memory.setFailing(testing.io, .{ .store = true });
    const not_stored = (try runner.handle(try Activation.start(a, "run-3", input[0], null), a, testing.io)).completion;
    try testing.expectEqual(.WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, not_stored.status.?.failed.force_cause);
    try testing.expectEqualStrings("ExternalStorageError", not_stored.status.?.failed.failure.?.failure_info.?.application_failure_info.type);
    try testing.expectEqualStrings("storing the workflow activation completion's payloads in external storage failed: StorageFailed", not_stored.status.?.failed.failure.?.message);

    // Codec-encoded reference in both workflow argument and start header decodes cleanly, and
    // a header retrieval failure also reports WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE.
    memory.setFailing(testing.io, .{});
    const encoded_ref = try payload_pass.testCodecEncodedRef(&codecs, a, testing.io, &.{}, input[0], true);
    const plain_hdr = (try converter.encodeStoredPayloads(&codecs, &storage, a, testing.io, &.{}, &.{try converter.toPayload(a, @as([]const u8, "hdr-value"))}))[0];
    const header_ref = try payload_pass.testCodecEncodedRef(&codecs, a, testing.io, &.{}, plain_hdr, true);
    const from_encoded = (try runner.handle(try Activation.start(a, "run-4", encoded_ref, header_ref), a, testing.io)).completion;
    const from_encoded_result = from_encoded.status.?.successful.commands.items[0].variant.?.complete_workflow_execution.result.?;
    const decoded_from_encoded = try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, &.{from_encoded_result});
    try testing.expectEqualStrings("stored input", try converter.fromPayload([]const u8, a, decoded_from_encoded[0]));

    memory.setFailing(testing.io, .{ .retrieve = true });
    const hdr_failed = (try runner.handle(try Activation.start(a, "run-5", try converter.toPayload(a, @as([]const u8, "inline")), header_ref), a, testing.io)).completion;
    try testing.expectEqual(.WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE, hdr_failed.status.?.failed.force_cause);
    try testing.expectEqualStrings("ExternalStorageError", hdr_failed.status.?.failed.failure.?.failure_info.?.application_failure_info.type);

    // Non-storage codec failure must NOT set EXTERNAL_STORAGE_FAILURE or ExternalStorageError.
    memory.setFailing(testing.io, .{});
    const corrupt_zlib = try converter.payloadWithEncoding(a, converter.ZlibCodec.encoding, "not-zlib");
    const codec_failed = (try runner.handle(try Activation.start(a, "run-6", corrupt_zlib, null), a, testing.io)).completion;
    try testing.expectEqual(.WORKFLOW_TASK_FAILED_CAUSE_UNSPECIFIED, codec_failed.status.?.failed.force_cause);
    try testing.expect(!std.mem.eql(u8, "ExternalStorageError", codec_failed.status.?.failed.failure.?.failure_info.?.application_failure_info.type));
}

test "the workflow runner decodes codec-encoded storage references in signal, update, and query headers" {
    const HeaderEcho = struct {
        const key = propagation.key([]const u8, "hdr");
        const props = [_]propagation.ContextPropagator{propagation.HeaderPropagator(key).propagator};
        seen: std.ArrayList([]const u8) = .empty,
        start_hdr: []const u8 = "none",
        alloc: Allocator = undefined,
        done: bool = false,

        pub fn init(self: *@This(), ctx: *workflow.Context) void {
            self.alloc = ctx.allocator();
            self.start_hdr = ctx.propagated().get(key) orelse "none";
        }

        fn ready(self: *@This()) bool {
            return self.done;
        }

        pub fn run(self: *@This(), ctx: *workflow.Context) error{ Canceled, OutOfMemory }![]const u8 {
            try ctx.await(self, ready);
            return std.mem.join(ctx.allocator(), ",", self.seen.items);
        }

        pub fn onSignal(self: *@This(), arg: []const u8) error{OutOfMemory}!void {
            try self.seen.append(self.alloc, try self.alloc.print("sig:{s}:{s}", .{ arg, self.start_hdr }));
        }

        pub fn onUpdate(self: *@This(), arg: []const u8) error{OutOfMemory}![]const u8 {
            const entry = try self.alloc.print("upd:{s}:{s}", .{ arg, self.start_hdr });
            try self.seen.append(self.alloc, entry);
            self.done = true;
            return entry;
        }

        pub fn onQuery(self: *@This(), arg: []const u8) error{OutOfMemory}![]const u8 {
            return self.alloc.print("qry:{s}:{s}", .{ arg, self.start_hdr });
        }

        const Sig = workflow.SignalDef("sig", fn ([]const u8) void);
        const Upd = workflow.UpdateDef("upd", fn ([]const u8) []const u8);
        const Qry = workflow.QueryDef("qry", fn ([]const u8) []const u8);
        pub const signals = .{ .onSignal = Sig };
        pub const updates = .{ .onUpdate = Upd };
        pub const queries = .{ .onQuery = Qry };
        const Def = workflow.Def("HeaderEcho", @This());
    };

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, HeaderEcho.Def.workflow_name, HeaderEcho.Def.registered);

    var memory: @import("testing.zig").MemoryStorageDriver = .init(testing.allocator, .{});
    defer memory.deinit();
    const drivers = [_]converter.StorageDriver{memory.driver()};
    const storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 0 };
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    const HeaderRecorder = struct {
        arena_: Allocator,
        sig_hdr: []const u8 = "",
        qry_hdr: []const u8 = "",
        upd_hdr: []const u8 = "",

        pub fn interceptWorkflow(self: *@This(), _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
            return .{ .inbound = .{ .ptr = self, .vtable = &.{
                .handleSignal = onSignal,
                .handleQuery = onQuery,
                .executeUpdate = onUpdate,
            } } };
        }
        fn onSignal(ptr: *anyopaque, input: interceptor.HandleSignalInput, next: interceptor.WorkflowInbound.Next) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.sig_hdr = (try input.header.value([]const u8, self.arena_, "hdr")) orelse "missing";
            return next.handleSignal(input);
        }
        fn onQuery(ptr: *anyopaque, input: interceptor.HandleQueryInput, next: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.qry_hdr = (try input.header.value([]const u8, self.arena_, "hdr")) orelse "missing";
            return next.handleQuery(input);
        }
        fn onUpdate(ptr: *anyopaque, input: interceptor.UpdateInput, next: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.upd_hdr = (try input.header.value([]const u8, self.arena_, "hdr")) orelse "missing";
            return next.executeUpdate(input);
        }
    };
    var recorder: HeaderRecorder = .{ .arena_ = a };
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(HeaderRecorder, &recorder)};

    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
        .external_storage = storage,
        .propagators = &HeaderEcho.props,
        .interceptors = &interceptors,
    };
    defer runner.deinit();

    const makeRef = struct {
        fn build(cs: []const converter.PayloadCodec, s: *const converter.ExternalStorage, arena_: Allocator, text: []const u8) !converter.Payload {
            const plain = (try converter.encodeStoredPayloads(cs, s, arena_, testing.io, &.{}, &.{try converter.toPayload(arena_, text)}))[0];
            return payload_pass.testCodecEncodedRef(cs, arena_, testing.io, &.{}, plain, true);
        }
    }.build;

    // Activation 1: initialize with codec-encoded start header.
    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "HeaderEcho", .workflow_id = "wf-h", .randomness_seed = 7, .attempt = 1 };
    try init.headers.append(a, .{ .key = "hdr", .value = try makeRef(&codecs, &storage, a, "from-start") });
    var act1: act_pb.WorkflowActivation = .{ .run_id = "run-hdr", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act1.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes1: Io.Writer.Allocating = .init(a);
    try act1.encode(&bytes1.writer, a);
    const completion1 = (try runner.handle(bytes1.written(), a, testing.io)).completion;
    try testing.expect(completion1.status.? == .successful);

    // Activation 2: signal, query, and update each carrying codec-encoded references in both
    // headers and arguments.
    var sig: act_pb.SignalWorkflow = .{ .signal_name = "sig" };
    try sig.input.append(a, try makeRef(&codecs, &storage, a, "s1"));
    try sig.headers.append(a, .{ .key = "hdr", .value = try makeRef(&codecs, &storage, a, "from-sig") });
    var qry: act_pb.QueryWorkflow = .{ .query_id = "q-1", .query_type = "qry" };
    try qry.arguments.append(a, try makeRef(&codecs, &storage, a, "q1"));
    try qry.headers.append(a, .{ .key = "hdr", .value = try makeRef(&codecs, &storage, a, "from-qry") });
    var upd: act_pb.DoUpdate = .{ .id = "u-1", .protocol_instance_id = "p-1", .name = "upd" };
    try upd.input.append(a, try makeRef(&codecs, &storage, a, "u1"));
    try upd.headers.append(a, .{ .key = "hdr", .value = try makeRef(&codecs, &storage, a, "from-upd") });

    var act2: act_pb.WorkflowActivation = .{ .run_id = "run-hdr", .timestamp = .{ .seconds = 1_700_000_001 } };
    try act2.jobs.append(a, .{ .variant = .{ .signal_workflow = sig } });
    try act2.jobs.append(a, .{ .variant = .{ .query_workflow = qry } });
    try act2.jobs.append(a, .{ .variant = .{ .do_update = upd } });
    var bytes2: Io.Writer.Allocating = .init(a);
    try act2.encode(&bytes2.writer, a);

    const completion = (try runner.handle(bytes2.written(), a, testing.io)).completion;
    const cmds = completion.status.?.successful.commands.items;
    var query_out: ?[]const u8 = null;
    var update_out: ?[]const u8 = null;
    var workflow_out: ?[]const u8 = null;
    for (cmds) |cmd| switch (cmd.variant.?) {
        .respond_to_query => |q| {
            const p = (try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, &.{q.variant.?.succeeded.response.?}))[0];
            query_out = try converter.fromPayload([]const u8, a, p);
        },
        .update_response => |u| if (u.response.? == .completed) {
            const p = (try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, &.{u.response.?.completed}))[0];
            update_out = try converter.fromPayload([]const u8, a, p);
        },
        .complete_workflow_execution => |c| {
            const p = (try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, &.{c.result.?}))[0];
            workflow_out = try converter.fromPayload([]const u8, a, p);
        },
        else => {},
    };
    try testing.expectEqualStrings("qry:q1:from-start", query_out.?);
    try testing.expectEqualStrings("upd:u1:from-start", update_out.?);
    try testing.expectEqualStrings("sig:s1:from-start,upd:u1:from-start", workflow_out.?);
    try testing.expectEqualStrings("from-sig", recorder.sig_hdr);
    try testing.expectEqualStrings("from-qry", recorder.qry_hdr);
    try testing.expectEqualStrings("from-upd", recorder.upd_hdr);
}

test "the core is told the distinct driver types of the client's external storage, on session queues too" {
    var one: @import("testing.zig").MemoryStorageDriver = .init(testing.allocator, .{ .name = "one" });
    var two: @import("testing.zig").MemoryStorageDriver = .init(testing.allocator, .{ .name = "two" });
    var other = two.driver();
    other.name = "three";
    other.driver_type = "other";
    const none = try Worker.storageDriverTypes(testing.allocator, null);
    defer testing.allocator.free(none);
    try testing.expectEqual(@as(usize, 0), none.len);
    const types = try Worker.storageDriverTypes(testing.allocator, .{ .drivers = &.{ one.driver(), other, two.driver() } });
    defer testing.allocator.free(types);
    try testing.expectEqual(@as(usize, 2), types.len);
    try testing.expectEqualStrings("memory", types[0]);
    try testing.expectEqualStrings("other", types[1]);
    var core = Worker.coreOptions(.{}, "ns", "q", .{ .none = .{} }, .{ .workflows = true, .activities = true, .nexus = false });
    core.storage_drivers = types;
    try testing.expectEqual(types.ptr, Worker.sessionCoreOptions(core, "q@host", .{ .fixed = 1 }).storage_drivers.ptr);
}

const HeaderCodecTest = struct {
    const tenant = propagation.key([]const u8, "tenant");
    const user = propagation.key([]const u8, "user");
    const propagators = [_]propagation.ContextPropagator{
        propagation.HeaderPropagator(tenant).encoded_propagator,
        propagation.HeaderPropagator(user).propagator,
    };

    fn call(ctx: *workflow.Context) !void {
        _ = ctx.executeActivityByName(void, "Act", .{ .start_to_close_timeout = .fromSeconds(10) }, .{});
        _ = ctx.executeChildWorkflowByName(void, "Kid", .{ .id = "kid" }, .{});
        _ = ctx.signalWithStartWorkflowByName("Target", .{ .id = "target", .id_conflict_policy = .use_existing }, .{}, "go", .{});
        try ctx.sleep(.fromSeconds(60), .{});
    }
    const Call = workflow.Def("CallMarked", call);

    fn encodingOf(entries: anytype, name: []const u8) []const u8 {
        for (entries) |e| if (std.mem.eql(u8, e.key, name)) return converter.encodingOf(e.value.?) orelse "unset";
        return "missing";
    }
};

test "the workflow runner encodes only the header fields of a command that its propagators marked" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, HeaderCodecTest.Call.workflow_name, HeaderCodecTest.Call.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
        .propagators = &HeaderCodecTest.propagators,
    };
    defer runner.deinit();

    // The start header arrives plain, as another SDK's client sends it, and decodes as it is.
    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "CallMarked", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    try init.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
    try init.headers.append(a, .{ .key = "user", .value = try converter.toPayload(a, @as([]const u8, "ann")) });
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes: Io.Writer.Allocating = .init(a);
    try act.encode(&bytes.writer, a);

    const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
    const commands = completion.status.?.successful.commands.items;
    const schedule = commands[0].variant.?.schedule_activity;
    try testing.expectEqualStrings("binary/zlib", HeaderCodecTest.encodingOf(schedule.headers.items, "tenant"));
    try testing.expectEqualStrings("json/plain", HeaderCodecTest.encodingOf(schedule.headers.items, "user"));
    const child = commands[1].variant.?.start_child_workflow_execution;
    try testing.expectEqualStrings("binary/zlib", HeaderCodecTest.encodingOf(child.headers.items, "tenant"));
    try testing.expectEqualStrings("json/plain", HeaderCodecTest.encodingOf(child.headers.items, "user"));
    // A signal-with-start's header, inside its envelope, follows the same marks.
    const envelope = commands[2].variant.?.schedule_nexus_operation.input.?;
    const request = (try @import("nexus/system.zig").decode(a, envelope)).signal_with_start_request;
    try testing.expectEqualStrings("binary/zlib", HeaderCodecTest.encodingOf(request.header.?.fields.items, "tenant"));
    try testing.expectEqualStrings("json/plain", HeaderCodecTest.encodingOf(request.header.?.fields.items, "user"));
    // The timer has no payloads.
    try testing.expect(commands[3].variant.? == .start_timer);
}

const NexusCodecTest = struct {
    const Echo = nexus.OperationDef("echo", []const u8, []const u8);
    const Service = nexus.ServiceDef("hello-service", .{Echo});

    fn call(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeNexusOperation(Service, Echo, .{ .endpoint = "ep", .summary = "echo it" }, "hi").get();
    }
    const Call = workflow.Def("CallNexus", call);
};

test "the workflow runner encodes a Nexus operation's input and decodes its result with the codecs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, NexusCodecTest.Call.workflow_name, NexusCodecTest.Call.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
    };
    defer runner.deinit();

    const init: act_pb.InitializeWorkflow = .{ .workflow_type = "CallNexus", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes: Io.Writer.Allocating = .init(a);
    try act.encode(&bytes.writer, a);
    const first = (try runner.handle(bytes.written(), a, testing.io)).completion;
    const command = first.status.?.successful.commands.items[0];
    const input = command.variant.?.schedule_nexus_operation.input.?;
    try testing.expectEqualStrings(converter.ZlibCodec.encoding, converter.encodingOf(input).?);
    try testing.expectEqualStrings(converter.ZlibCodec.encoding, converter.encodingOf(command.user_metadata.?.summary.?).?);
    const decoded_input = try converter.decodePayloads(&codecs, a, testing.io, &.{input});
    try testing.expectEqualStrings("\"hi\"", decoded_input[0].data);

    const output = try converter.encodePayloads(&codecs, a, testing.io, &.{try converter.toPayload(a, @as([]const u8, "hi back"))});
    var resolve: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_001 } };
    try resolve.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation_start = .{ .seq = 1, .status = .{ .started_sync = true } } } });
    try resolve.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 1, .result = .{ .status = .{ .completed = output[0] } } } } });
    bytes.clearRetainingCapacity();
    try resolve.encode(&bytes.writer, a);
    const second = (try runner.handle(bytes.written(), a, testing.io)).completion;
    const result = second.status.?.successful.commands.items[0].variant.?.complete_workflow_execution.result.?;
    // The workflow saw the decoded result; its own result is encoded again.
    try testing.expectEqualStrings("\"hi back\"", (try converter.decodePayloads(&codecs, a, testing.io, &.{result}))[0].data);
}

fn expectCall(recorder: *const ContextRecordingCodec, want: []const u8) !void {
    for (recorder.calls.items) |c| if (std.mem.eql(u8, c, want)) return;
    std.debug.print("no codec call \"{s}\" among:\n", .{want});
    for (recorder.calls.items) |c| std.debug.print("  {s}\n", .{c});
    return error.TestExpectedCodecCall;
}

fn expectNoCall(recorder: *const ContextRecordingCodec, unwanted: []const u8) !void {
    for (recorder.calls.items) |c| if (std.mem.eql(u8, c, unwanted)) {
        std.debug.print("unexpected codec call \"{s}\"\n", .{unwanted});
        return error.TestUnexpectedCodecCall;
    };
}

test "the workflow runner codes a Nexus operation's schedule command and resolutions with the operation's context" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var recorder: ContextRecordingCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{recorder.codec()};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, NexusCodecTest.Call.workflow_name, NexusCodecTest.Call.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
    };
    defer runner.deinit();

    const init: act_pb.InitializeWorkflow = .{ .workflow_type = "CallNexus", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes: Io.Writer.Allocating = .init(a);
    try act.encode(&bytes.writer, a);
    _ = try runner.handle(bytes.written(), a, testing.io);
    const operation = "encode tenant=- ns// nexus=ep/hello-service/echo";
    try expectCall(&recorder, operation);
    try expectNoCall(&recorder, "encode tenant=- ns/CallNexus/wf-1");

    recorder.calls.clearRetainingCapacity();
    var resolve: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_001 } };
    try resolve.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation_start = .{ .seq = 1, .status = .{ .started_sync = true } } } });
    try resolve.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 1, .result = .{ .status = .{ .completed = try converter.toPayload(a, @as([]const u8, "hi back")) } } } } });
    bytes.clearRetainingCapacity();
    try resolve.encode(&bytes.writer, a);
    const second = (try runner.handle(bytes.written(), a, testing.io)).completion;
    try testing.expectEqualStrings("\"hi back\"", second.status.?.successful.commands.items[0].variant.?.complete_workflow_execution.result.?.data);
    try expectCall(&recorder, "decode tenant=- ns// nexus=ep/hello-service/echo");
    // The run's own result keeps the run's context.
    try expectCall(&recorder, "encode tenant=- ns/CallNexus/wf-1");
    try expectNoCall(&recorder, operation);
}

const SignalCodecTest = struct {
    const Approve = workflow.SignalDef("approve", fn (approver: []const u8) void);

    fn byId(ctx: *workflow.Context) !void {
        try ctx.signalExternalWorkflow(Approve, "target", "", .{"ann"}).get();
    }
    const ById = workflow.Def("SignalById", byId);

    fn kid(ctx: *workflow.Context) !void {
        _ = ctx;
    }
    const Kid = workflow.Def("Kid", kid);

    /// Signals its child once the child has started, in a later activation than its start.
    fn toChild(ctx: *workflow.Context) !void {
        const child = ctx.executeChildWorkflow(Kid, .{ .id = "kid-1" }, .{});
        _ = try child.started();
        try (try child.signal(Approve, .{"ann"})).get();
        try child.get();
    }
    const ToChild = workflow.Def("SignalKid", toChild);

    /// Signals its own workflow ID twice: once for its latest run, once naming its run.
    fn toSelf(ctx: *workflow.Context) !void {
        const latest = ctx.signalExternalWorkflow(Approve, "wf-3", "", .{"ann"});
        const this_run = ctx.signalExternalWorkflow(Approve, "wf-3", "run-3", .{"bob"});
        try latest.get();
        try this_run.get();
    }
    const ToSelf = workflow.Def("SignalSelf", toSelf);
};

test "the workflow runner encodes a workflow's signal to its own workflow ID with its own type" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var recorder: ContextRecordingCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{recorder.codec()};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, SignalCodecTest.ToSelf.workflow_name, SignalCodecTest.ToSelf.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
    };
    defer runner.deinit();
    var bytes: Io.Writer.Allocating = .init(a);

    const init: act_pb.InitializeWorkflow = .{ .workflow_type = "SignalSelf", .workflow_id = "wf-3", .randomness_seed = 7, .attempt = 1 };
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-3", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    try act.encode(&bytes.writer, a);
    const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
    const commands = completion.status.?.successful.commands.items;
    try testing.expectEqual(2, commands.len);
    for (commands) |c| try testing.expectEqualStrings("wf-3", c.variant.?.signal_external_workflow_execution.target.?.workflow_execution.workflow_id);
    try testing.expectEqualStrings("run-3", commands[1].variant.?.signal_external_workflow_execution.target.?.workflow_execution.run_id);
    // The same run decodes the signal with its own context, type included, so both commands
    // are encoded with it, whether or not they name the run.
    var with_type: usize = 0;
    for (recorder.calls.items) |c| {
        if (std.mem.eql(u8, c, "encode tenant=- ns/SignalSelf/wf-3")) with_type += 1;
    }
    try testing.expectEqual(2, with_type);
    try expectNoCall(&recorder, "encode tenant=- ns//wf-3");
}

test "the workflow runner encodes a signal to another workflow with the target's context" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var recorder: ContextRecordingCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{recorder.codec()};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, SignalCodecTest.ById.workflow_name, SignalCodecTest.ById.registered);
    try workflows.put(testing.allocator, SignalCodecTest.ToChild.workflow_name, SignalCodecTest.ToChild.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
    };
    defer runner.deinit();
    var bytes: Io.Writer.Allocating = .init(a);

    // By workflow ID: the target's ID, and no type, which the sender can't know.
    {
        const init: act_pb.InitializeWorkflow = .{ .workflow_type = "SignalById", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
        var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
        try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
        try act.encode(&bytes.writer, a);
        const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
        const cmd = completion.status.?.successful.commands.items[0].variant.?.signal_external_workflow_execution;
        try testing.expectEqualStrings("target", cmd.target.?.workflow_execution.workflow_id);
        try expectCall(&recorder, "encode tenant=- ns//target");
        try expectNoCall(&recorder, "encode tenant=- ns/SignalById/wf-1");
    }

    // Through a child's handle: the child's ID and type, as its worker decodes the signal.
    {
        recorder.calls.clearRetainingCapacity();
        bytes.clearRetainingCapacity();
        const init: act_pb.InitializeWorkflow = .{ .workflow_type = "SignalKid", .workflow_id = "wf-2", .randomness_seed = 7, .attempt = 1 };
        var act: act_pb.WorkflowActivation = .{ .run_id = "run-2", .timestamp = .{ .seconds = 1_700_000_000 } };
        try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
        try act.encode(&bytes.writer, a);
        const first = (try runner.handle(bytes.written(), a, testing.io)).completion;
        try testing.expect(first.status.?.successful.commands.items[0].variant.? == .start_child_workflow_execution);

        recorder.calls.clearRetainingCapacity();
        bytes.clearRetainingCapacity();
        var started: act_pb.WorkflowActivation = .{ .run_id = "run-2", .timestamp = .{ .seconds = 1_700_000_001 } };
        try started.jobs.append(a, .{ .variant = .{ .resolve_child_workflow_execution_start = .{ .seq = 1, .status = .{ .succeeded = .{ .run_id = "kid-run" } } } } });
        try started.encode(&bytes.writer, a);
        const second = (try runner.handle(bytes.written(), a, testing.io)).completion;
        const cmd = second.status.?.successful.commands.items[0].variant.?.signal_external_workflow_execution;
        try testing.expectEqualStrings("kid-1", cmd.target.?.child_workflow_id);
        try expectCall(&recorder, "encode tenant=- ns/Kid/kid-1");
        try expectNoCall(&recorder, "encode tenant=- ns/SignalKid/wf-2");
    }
}

test "the workflow runner codes the result of a run started with a propagated Nexus context with it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var recorder: ContextRecordingCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{recorder.codec()};
    const propagators = [_]propagation.ContextPropagator{propagation.HeaderPropagator(ContextRecordingCodec.tenant).propagator};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, CodecContextTest.Echo.workflow_name, CodecContextTest.Echo.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
        .propagators = &propagators,
    };
    defer runner.deinit();

    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    init.arguments = try converter.toPayloads(a, .{@as([]const u8, "hi")});
    try init.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
    init.propagated_nexus_serialization_context = .{ .endpoint = "caller-ep", .service = "caller-svc", .operation = "caller-op" };
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var bytes: Io.Writer.Allocating = .init(a);
    try act.encode(&bytes.writer, a);
    const completion = (try runner.handle(bytes.written(), a, testing.io)).completion;
    try testing.expectEqualStrings("\"hi\"", completion.status.?.successful.commands.items[0].variant.?.complete_workflow_execution.result.?.data);
    try expectCall(&recorder, "decode tenant=acme ns/Echo/wf-1");
    try expectCall(&recorder, "encode tenant=acme ns// nexus=caller-ep/caller-svc/caller-op");
    try expectNoCall(&recorder, "encode tenant=acme ns/Echo/wf-1");
}

const AbandonedNexusTest = struct {
    /// Starts an operation that it abandons after a timer, then keeps running.
    fn call(ctx: *workflow.Context) ![]const u8 {
        const f = ctx.executeNexusOperation(NexusCodecTest.Service, NexusCodecTest.Echo, .{ .endpoint = "ep", .cancellation_type = .abandon }, "hi");
        try ctx.sleep(.fromSeconds(1), .{});
        f.cancel();
        _ = f.get() catch {
            // expected cancellation error
        };
        try ctx.sleep(.fromSeconds(60), .{});
        return "done";
    }
    const Call = workflow.Def("AbandonNexus", call);
};

test "the workflow runner decodes the late resolutions of an abandoned Nexus operation with the operation's context" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var recorder: ContextRecordingCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{recorder.codec()};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, AbandonedNexusTest.Call.workflow_name, AbandonedNexusTest.Call.registered);
    var runner: WorkflowRunner = .{
        .gpa = testing.allocator,
        .workflows = &workflows,
        .task_queue = "tq",
        .namespace = "ns",
        .stack_size = 256 * 1024,
        .codecs = &codecs,
    };
    defer runner.deinit();

    var bytes: Io.Writer.Allocating = .init(a);
    const Step = struct {
        fn run(r: *WorkflowRunner, b: *Io.Writer.Allocating, arena_: Allocator, second: i64, jobs: []const act_pb.WorkflowActivationJob) !done_pb.WorkflowActivationCompletion {
            var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 + second } };
            try act.jobs.appendSlice(arena_, jobs);
            b.clearRetainingCapacity();
            try act.encode(&b.writer, arena_);
            return (try r.handle(b.written(), arena_, testing.io)).completion;
        }
    };
    // Scheduled, and a timer.
    const init: act_pb.InitializeWorkflow = .{ .workflow_type = "AbandonNexus", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    const first = try Step.run(&runner, &bytes, a, 0, &.{.{ .variant = .{ .initialize_workflow = init } }});
    const first_cmds = first.status.?.successful.commands.items;
    try testing.expect(first_cmds[0].variant.? == .schedule_nexus_operation);
    const timer = first_cmds[1].variant.?.start_timer.seq;
    // The timer fires: the workflow abandons the operation, and the core resolves it as
    // canceled at once, before the server recorded any start.
    const second = try Step.run(&runner, &bytes, a, 1, &.{.{ .variant = .{ .fire_timer = .{ .seq = timer } } }});
    try testing.expect(second.status.?.successful.commands.items[0].variant.? == .request_cancel_nexus_operation);
    _ = try Step.run(&runner, &bytes, a, 2, &.{.{ .variant = .{ .resolve_nexus_operation = .{ .seq = 1, .result = .{ .status = .{ .cancelled = .{ .message = "Nexus operation cancelled after starting" } } } } } }});

    // The abandoned operation goes on and completes; the core still hands its result over,
    // which the handler encoded with the operation's context.
    recorder.calls.clearRetainingCapacity();
    const late = try Step.run(&runner, &bytes, a, 3, &.{
        .{ .variant = .{ .resolve_nexus_operation_start = .{ .seq = 1, .status = .{ .started_sync = true } } } },
        .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 1, .result = .{ .status = .{ .completed = try converter.toPayload(a, @as([]const u8, "hi back")) } } } } },
    });
    try testing.expect(late.status.? == .successful);
    try expectCall(&recorder, "decode tenant=- ns// nexus=ep/hello-service/echo");
    try expectNoCall(&recorder, "decode tenant=- ns/AbandonNexus/wf-1");
}

/// Workflows that call `hook` from their code, so a test can hold an activation in workflow
/// code or see two runs' code at the same time. The hook is test code that blocks on the
/// test's Io, outside the workflow's: real workflow code must never do this.
const ParallelTest = struct {
    var hook: *const fn (name: []const u8) bool = noHook;

    fn noHook(_: []const u8) bool {
        return true;
    }

    /// Calls the hook, then waits on two timers, so each run has three activations.
    fn hold(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        _ = hook(name);
        try ctx.io().sleep(.fromSeconds(1), .awake);
        try ctx.io().sleep(.fromSeconds(1), .awake);
        return name;
    }
    const Hold = workflow.Def("ParallelHold", hold);

    fn meet(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        _ = ctx;
        return if (hook(name)) "met" else "alone";
    }
    const Meet = workflow.Def("ParallelMeet", meet);

    /// Holds run "A" in its hook until `release` is set; `entered` says it got there.
    const Gate = struct {
        var entered: Io.Event = .unset;
        var release: Io.Event = .unset;

        fn reset() void {
            entered = .unset;
            release = .unset;
        }

        fn hook(name: []const u8) bool {
            if (!std.mem.eql(u8, name, "A")) return true;
            entered.set(testing.io);
            release.waitUncancelable(testing.io);
            return true;
        }
    };

    /// Two arrivals: each waits, with a timeout below the workflow task timeout, for the other.
    const Latch = struct {
        var arrived: std.atomic.Value(u32) = .init(0);
        var both: Io.Event = .unset;

        fn hook(_: []const u8) bool {
            if (arrived.fetchAdd(1, .acq_rel) + 1 == 2) both.set(testing.io);
            both.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } }) catch return false;
            return true;
        }
    };

    fn runner(workflows: *const std.StringHashMapUnmanaged(workflow.Registered), sink: log_mod.Sink) WorkflowRunner {
        return .{ .gpa = testing.allocator, .workflows = workflows, .task_queue = "tq", .namespace = "ns", .stack_size = 64 * 1024, .logger = sink };
    }

    fn registry(gpa: Allocator) !std.StringHashMapUnmanaged(workflow.Registered) {
        var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
        errdefer workflows.deinit(gpa);
        try workflows.put(gpa, Hold.workflow_name, Hold.registered);
        try workflows.put(gpa, MemoryLimitTest.Nap.workflow_name, MemoryLimitTest.Nap.registered);
        return workflows;
    }

    fn encode(a: Allocator, act: act_pb.WorkflowActivation) ![]const u8 {
        var bytes: Io.Writer.Allocating = .init(a);
        try act.encode(&bytes.writer, a);
        return bytes.written();
    }

    /// An activation starting run `run_id` of `workflow_type` with argument `name`.
    fn start(a: Allocator, run_id: []const u8, workflow_type: []const u8, name: []const u8) ![]const u8 {
        var init: act_pb.InitializeWorkflow = .{ .workflow_type = workflow_type, .workflow_id = try a.print("wf-{s}", .{run_id}), .randomness_seed = 7, .attempt = 1 };
        init.arguments = try converter.toPayloads(a, .{name});
        var act: act_pb.WorkflowActivation = .{ .run_id = run_id, .timestamp = .{ .seconds = 1_700_000_000 } };
        try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
        return encode(a, act);
    }

    fn fireTimer(a: Allocator, run_id: []const u8, seq: u32) ![]const u8 {
        var act: act_pb.WorkflowActivation = .{ .run_id = run_id, .timestamp = .{ .seconds = 1_700_000_001 } };
        try act.jobs.append(a, .{ .variant = .{ .fire_timer = .{ .seq = seq } } });
        return encode(a, act);
    }

    fn evict(a: Allocator, run_id: []const u8, reason: act_pb.RemoveFromCache.EvictionReason) ![]const u8 {
        var act: act_pb.WorkflowActivation = .{ .run_id = run_id };
        try act.jobs.append(a, .{ .variant = .{ .remove_from_cache = .{ .message = "core says why", .reason = reason } } });
        return encode(a, act);
    }

    /// Handles `bytes` on a thread of its own and stores the encoded completion in `out`.
    const OnThread = struct {
        r: *WorkflowRunner,
        bytes: []const u8,
        arena: std.heap.ArenaAllocator = .init(testing.allocator),
        out: anyerror![]const u8 = error.NotRun,

        fn run(t: *OnThread) void {
            t.out = handleEncoded(t.r, t.bytes, t.arena.allocator());
        }

        fn deinit(t: *OnThread) void {
            t.arena.deinit();
        }
    };

    fn handleEncoded(r: *WorkflowRunner, bytes: []const u8, a: Allocator) ![]const u8 {
        const handled = try r.handle(bytes, a, testing.io);
        var out: Io.Writer.Allocating = .init(a);
        try handled.completion.encode(&out.writer, a);
        return out.written();
    }

    fn decodeCompletion(a: Allocator, bytes: []const u8) !done_pb.WorkflowActivationCompletion {
        var reader: Io.Reader = .fixed(bytes);
        return done_pb.WorkflowActivationCompletion.decode(&reader, a);
    }

    fn timerSeq(completion: done_pb.WorkflowActivationCompletion) !u32 {
        const commands = completion.status.?.successful.commands.items;
        try testing.expectEqual(1, commands.len);
        return commands[0].variant.?.start_timer.seq;
    }
};

test "activations of different runs are processed in parallel" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    ParallelTest.Gate.reset();
    ParallelTest.hook = ParallelTest.Gate.hook;
    defer ParallelTest.hook = ParallelTest.noHook;

    var run_a: ParallelTest.OnThread = .{ .r = &runner, .bytes = try ParallelTest.start(a, "A", "ParallelHold", "A") };
    defer run_a.deinit();
    const thread = try std.Thread.spawn(.{}, ParallelTest.OnThread.run, .{&run_a});
    try ParallelTest.Gate.entered.wait(testing.io);

    // A is held in its workflow code; B runs to the end of its activation meanwhile.
    const b = try ParallelTest.decodeCompletion(a, try ParallelTest.handleEncoded(&runner, try ParallelTest.start(a, "B", "ParallelHold", "B"), a));
    try testing.expectEqualStrings("B", b.run_id);
    _ = try ParallelTest.timerSeq(b);
    try testing.expect(!ParallelTest.Gate.release.isSet());

    ParallelTest.Gate.release.set(testing.io);
    thread.join();
    _ = try ParallelTest.timerSeq(try ParallelTest.decodeCompletion(a, try run_a.out));
}

test "a run's activations may each run on a different thread" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var same_thread = ParallelTest.runner(&workflows, sink.sink());
    defer same_thread.deinit();
    var migrating = ParallelTest.runner(&workflows, sink.sink());
    defer migrating.deinit();

    var bytes = try ParallelTest.start(a, "run-1", "ParallelHold", "x");
    for (0..3) |i| {
        const want = try ParallelTest.handleEncoded(&same_thread, bytes, a);
        // A new thread for each activation, so the run's coroutine resumes on another stack.
        var on: ParallelTest.OnThread = .{ .r = &migrating, .bytes = bytes };
        defer on.deinit();
        const thread = try std.Thread.spawn(.{}, ParallelTest.OnThread.run, .{&on});
        thread.join();
        try testing.expectEqualSlices(u8, want, try on.out);

        const completion = try ParallelTest.decodeCompletion(a, want);
        if (i < 2) {
            bytes = try ParallelTest.fireTimer(a, "run-1", try ParallelTest.timerSeq(completion));
        } else {
            const result = completion.status.?.successful.commands.items[0].variant.?.complete_workflow_execution.result.?;
            try testing.expectEqualStrings("\"x\"", result.data);
        }
    }
}

test "a second activation for a busy run fails its task" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    ParallelTest.Gate.reset();
    ParallelTest.hook = ParallelTest.Gate.hook;
    defer ParallelTest.hook = ParallelTest.noHook;

    var run_a: ParallelTest.OnThread = .{ .r = &runner, .bytes = try ParallelTest.start(a, "A", "ParallelHold", "A") };
    defer run_a.deinit();
    const thread = try std.Thread.spawn(.{}, ParallelTest.OnThread.run, .{&run_a});
    try ParallelTest.Gate.entered.wait(testing.io);

    const want = "workflow run A received an activation while another was still being processed; the core must send one at a time";
    for ([_][]const u8{ try ParallelTest.fireTimer(a, "A", 1), try ParallelTest.evict(a, "A", .CACHE_FULL) }) |bytes| {
        const handled = try runner.handle(bytes, a, testing.io);
        try testing.expect(!handled.eviction);
        try testing.expectEqualStrings(want, handled.completion.status.?.failed.failure.?.message);
    }

    ParallelTest.Gate.release.set(testing.io);
    thread.join();
    _ = try ParallelTest.timerSeq(try ParallelTest.decodeCompletion(a, try run_a.out));
    // The guard left the run cached and no longer busy.
    _ = try ParallelTest.timerSeq((try runner.handle(try ParallelTest.fireTimer(a, "A", 1), a, testing.io)).completion);
}

test "an activation that can't be handled gets a fallback failed completion" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var failing: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = 0 });
    var runner = ParallelTest.runner(&workflows, sink.sink());
    runner.gpa = failing.allocator();
    defer runner.deinit();
    var buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;

    const response = runner.respond(try ParallelTest.start(a, "run-1", "ParallelHold", "x"), failing.allocator(), testing.io, &buf, null);
    try testing.expect(response.completion.fallback);
    const completion = try ParallelTest.decodeCompletion(a, response.completion.bytes);
    try testing.expectEqualStrings("run-1", completion.run_id);
    try testing.expectEqualStrings("the worker could not process this workflow activation: OutOfMemory; see the worker's log", completion.status.?.failed.failure.?.message);
    try testing.expectEqual(1, sink.countAt(.err, "processing a workflow activation failed", &.{ .{ .key = "run_id", .value = "run-1" }, .{ .key = "error", .value = "OutOfMemory" } }));

    // No run ID: nothing can be sent.
    var no_run_id: act_pb.WorkflowActivation = .{ .timestamp = .{ .seconds = 1 } };
    try no_run_id.jobs.append(a, .{ .variant = .{ .fire_timer = .{ .seq = 1 } } });
    try testing.expect(runner.respond(try ParallelTest.encode(a, no_run_id), failing.allocator(), testing.io, &buf, null) == .none);

    // A run ID too long for the buffer: the core is asked to evict the run.
    const long_id = try a.alloc(u8, 2 * WorkflowRunner.fallback_buffer_size);
    @memset(long_id, 'r');
    const evict = runner.respond(try ParallelTest.fireTimer(a, long_id, 1), failing.allocator(), testing.io, &buf, null).evict;
    try testing.expectEqualStrings(long_id, evict.run_id);
}

// With `encode_failure_attributes`, a task failure `handle` returns early has its attributes
// encoded in `respond`; running out of memory there still answers the activation's own run.
test "a fallback failed completion after encoding an early task failure's attributes runs out of memory names the activation's run" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    runner.encode_failure_attributes = true;
    defer runner.deinit();
    var buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;
    // Not registered: `handle` returns a task failure without running workflow code. That
    // failure's std.log warning is expected.
    testing.log_level = .err;
    const bytes = try ParallelTest.start(a, "run-1", "NotRegistered", "x");

    var fallbacks: usize = 0;
    var fail_index: usize = 0;
    while (fail_index < 1000) : (fail_index += 1) {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        var failing: std.testing.FailingAllocator = .init(scratch.allocator(), .{ .fail_index = fail_index });
        const response = runner.respond(bytes, failing.allocator(), testing.io, &buf, null);
        if (!failing.has_induced_failure) break;
        switch (response) {
            .completion => |c| if (c.fallback) {
                fallbacks += 1;
                const completion = try ParallelTest.decodeCompletion(a, c.bytes);
                try testing.expectEqualStrings("run-1", completion.run_id);
            },
            .evict => |e| try testing.expectEqualStrings("run-1", e.run_id),
            else => {},
        }
    }
    try testing.expect(fallbacks > 0);
}

/// A core worker with workflows disabled, on a dev server of its own: it rejects every
/// workflow activation completion, which drives `WorkflowRunner.process` through each of its
/// send paths with a real core. Started in place, as the client's logger points into it.
const RejectingCore = struct {
    rt: bridge.Runtime,
    server: bridge.EphemeralServer,
    /// The core logs the eviction requests it can't act on; they go here, not to std.log.
    client_sink: RecordingSink,
    client: client_mod.Client,
    core: bridge.Worker,

    fn start(rc: *RejectingCore) !void {
        rc.rt = try bridge.Runtime.init(testing.allocator, .{}, null);
        errdefer rc.rt.deinit();
        rc.server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rc.rt, .{}, null);
        errdefer rc.server.shutdown(testing.io, null) catch {
            // best-effort shutdown
        };
        rc.client_sink = .{};
        errdefer rc.client_sink.deinit();
        rc.client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = rc.server.target, .logger = rc.client_sink.sink() });
        errdefer rc.client.close();
        var message: ?[]u8 = null;
        defer if (message) |m| testing.allocator.free(m);
        rc.core = try bridge.Worker.init(testing.allocator, try rc.client.currentConnection(), .{
            .namespace = "default",
            .task_queue = "rejecting",
            .task_types = .{ .workflows = false, .remote_activities = true, .local_activities = false, .nexus = false },
        }, &message);
    }

    fn stop(rc: *RejectingCore) void {
        rc.core.initiateShutdown();
        while (rc.core.pollActivityTask(testing.allocator, testing.io, null) catch null) |polled| polled.deinit();
        rc.core.finalizeShutdown(testing.allocator, testing.io, null) catch {
            // best-effort shutdown
        };
        rc.core.deinit();
        rc.client.close();
        rc.client_sink.deinit();
        rc.server.shutdown(testing.io, null) catch {
            // best-effort shutdown
        };
        rc.rt.deinit();
    }
};

test "a completion the core rejects falls back to a failed completion, then to an eviction request" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var rejecting: RejectingCore = undefined;
    try rejecting.start();
    defer rejecting.stop();
    const core = rejecting.core;

    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    var hook_calls: RecordingCompletionHook = .{ .arena = a };
    runner.workflow_completion_hook = hook_calls.hook();

    // Handled normally, rejected; the fallback, rejected; then the eviction request.
    runner.process(core, testing.io, try ParallelTest.start(a, "run-1", "ParallelHold", "x"));
    // The hook saw both completions, neither of them closing the run.
    try testing.expectEqual(2, hook_calls.calls.items.len);
    for (hook_calls.calls.items) |call| {
        try testing.expectEqualStrings("run-1", call.run_id);
        try testing.expectEqual(null, call.closing);
    }
    const run_1 = [_]log_mod.Field{.{ .key = "run_id", .value = "run-1" }};
    try testing.expectEqual(2, sink.countAt(.err, "the core rejected a workflow activation completion", &run_1));
    try testing.expectEqual(1, sink.countAt(.err, "no completion could be delivered for a workflow activation; asked the core to evict the run", &.{
        .{ .key = "run_id", .value = "run-1" },
        .{ .key = "reason", .value = "the core rejected the fallback failed completion" },
    }));

    // An eviction's completion that is rejected is only logged. The hook isn't called for it.
    runner.process(core, testing.io, try ParallelTest.evict(a, "run-1", .CACHE_FULL));
    try testing.expectEqual(2, hook_calls.calls.items.len);
    try testing.expectEqual(3, sink.countAt(.err, "the core rejected a workflow activation completion", &run_1));
    try testing.expectEqual(1, sink.count("no completion could be delivered for a workflow activation; asked the core to evict the run", &.{}));

    // Out of memory before the core saw the completion: it is sent again with the bridge's
    // cell on the stack, and reaches the core, which rejects it here.
    var failing: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = 0 });
    runner.gpa = failing.allocator();
    defer runner.gpa = testing.allocator;
    var completion: Io.Writer.Allocating = .init(a);
    try (done_pb.WorkflowActivationCompletion{ .run_id = "run-2", .status = .{ .successful = .{} } }).encode(&completion.writer, a);
    var no_message: ?[]u8 = null;
    try testing.expectError(error.CompletionFailed, runner.sendCompletion(core, testing.io, completion.written(), &no_message));
    try testing.expect(no_message == null);
}

// The fallback that replaces a rejected completion is the run's progress only when that
// completion was: the time-skipping environment's hook must not see the failed answer of an
// activation that only answers queries as progress.
test "the fallback for a rejected query-only completion calls no completion hook" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var rejecting: RejectingCore = undefined;
    try rejecting.start();
    defer rejecting.stop();

    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    var hook_calls: RecordingCompletionHook = .{ .arena = a };
    runner.workflow_completion_hook = hook_calls.hook();

    // A query of a run that isn't cached here: a failed answer, not progress. The core
    // rejects it, then the fallback, then the eviction request follows.
    var query: act_pb.WorkflowActivation = .{ .run_id = "run-q", .timestamp = .{ .seconds = 1_700_000_000 } };
    try query.jobs.append(a, .{ .variant = .{ .query_workflow = .{ .query_id = "q-1", .query_type = "__stack_trace" } } });
    runner.process(rejecting.core, testing.io, try ParallelTest.encode(a, query));
    try testing.expectEqual(0, hook_calls.calls.items.len);
    const run_q = [_]log_mod.Field{.{ .key = "run_id", .value = "run-q" }};
    try testing.expectEqual(2, sink.countAt(.err, "the core rejected a workflow activation completion", &run_q));
    try testing.expectEqual(1, sink.countAt(.err, "no completion could be delivered for a workflow activation; asked the core to evict the run", &.{
        .{ .key = "run_id", .value = "run-q" },
        .{ .key = "reason", .value = "the core rejected the fallback failed completion" },
    }));
}

test "a run ID is read from an activation's bytes without decoding it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try testing.expectEqualStrings("run-1", runId(try ParallelTest.fireTimer(a, "run-1", 3)).?);
    // Fields before the run ID are skipped.
    try testing.expectEqualStrings("run-2", runId(&.{ 0x10, 0x96, 0x01, 0x0a, 5, 'r', 'u', 'n', '-', '2' }).?);
    try testing.expect(runId(&.{}) == null);
    try testing.expect(runId(&.{ 0x0a, 0 }) == null);
    try testing.expect(runId(&.{ 0x0a, 9, 'r' }) == null);
    try testing.expect(runId(&.{ 0x10, 0xff }) == null);
}

test "an activity task's token and kind are read from its bytes without decoding it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var encoded: Io.Writer.Allocating = .init(a);
    try (task_pb.ActivityTask{ .task_token = "token-1", .variant = .{ .start = .{ .activity_id = "act-1", .activity_type = "Echo" } } }).encode(&encoded.writer, a);
    const start = encoded.written();
    const head = ActivityTaskHead.read(start).?;
    try testing.expectEqualStrings("token-1", head.token);
    try testing.expect(head.kind == .start);
    // Truncated anywhere, the bytes don't read.
    for (0..start.len) |n| try testing.expect(ActivityTaskHead.read(start[0..n]) == null);

    for ([_]task_pb.ActivityCancelReason{ .CANCELLED, .TIMED_OUT, .WORKER_SHUTDOWN, .PAUSED, .RESET, @fromBackingInt(42), @fromBackingInt(-1) }) |reason| {
        var out: Io.Writer.Allocating = .init(a);
        try (task_pb.ActivityTask{ .task_token = "token-2", .variant = .{ .cancel = .{ .reason = reason } } }).encode(&out.writer, a);
        const cancel = ActivityTaskHead.read(out.written()).?;
        try testing.expectEqualStrings("token-2", cancel.token);
        try testing.expectEqual(reason, cancel.kind.cancel.reason);
        try testing.expectEqual(@as(?activity.CancellationDetails, null), cancel.kind.cancel.details);
    }
    {
        var out: Io.Writer.Allocating = .init(a);
        try (task_pb.ActivityTask{ .task_token = "token-3", .variant = .{ .cancel = .{
            .reason = .RESET,
            .details = .{ .is_paused = true, .is_reset = true, .is_cancelled = true },
        } } }).encode(&out.writer, a);
        const cancel = ActivityTaskHead.read(out.written()).?;
        try testing.expectEqualStrings("token-3", cancel.token);
        try testing.expectEqual(task_pb.ActivityCancelReason.RESET, cancel.kind.cancel.reason);
        try testing.expectEqual(activity.CancellationDetails{ .cancel_requested = true, .paused = true, .reset = true }, cancel.kind.cancel.details.?);
    }
    // A Cancel with reason NOT_FOUND and no details is an empty submessage.
    const not_found = ActivityTaskHead.read(&.{ 0x0a, 3, 't', 'o', 'k', 0x22, 0 }).?;
    try testing.expectEqualStrings("tok", not_found.token);
    try testing.expectEqual(task_pb.ActivityCancelReason.NOT_FOUND, not_found.kind.cancel.reason);
    try testing.expectEqual(@as(?activity.CancellationDetails, null), not_found.kind.cancel.details);
    // No token, an empty one, or no variant.
    try testing.expect(ActivityTaskHead.read(&.{ 0x22, 0 }) == null);
    try testing.expect(ActivityTaskHead.read(&.{ 0x0a, 0, 0x22, 0 }) == null);
    try testing.expect(ActivityTaskHead.read(&.{ 0x0a, 3, 't', 'o', 'k' }) == null);
}

test "a Nexus task's token and kind are read from its bytes without decoding it" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var encoded: Io.Writer.Allocating = .init(a);
    try (nexus_pb.NexusTask{ .endpoint = "endpoint", .variant = .{ .task = .{
        .task_token = "token-1",
        .request = .{ .variant = .{ .start_operation = .{ .service = "svc", .operation = "op" } } },
    } } }).encode(&encoded.writer, a);
    const task = encoded.written();
    const head = NexusTaskHead.read(task).?;
    try testing.expectEqualStrings("token-1", head.token);
    try testing.expect(head.kind == .task);
    for (0..task.len) |n| try testing.expect(NexusTaskHead.read(task[0..n]) == null);

    for ([_]nexus_pb.NexusTaskCancelReason{ .TIMED_OUT, .WORKER_SHUTDOWN, @fromBackingInt(7) }) |reason| {
        var out: Io.Writer.Allocating = .init(a);
        try (nexus_pb.NexusTask{ .variant = .{ .cancel_task = .{ .task_token = "token-2", .reason = reason } } }).encode(&out.writer, a);
        const cancel = NexusTaskHead.read(out.written()).?;
        try testing.expectEqualStrings("token-2", cancel.token);
        try testing.expectEqual(reason, cancel.kind.cancel);
    }
    // A cancel without a token, or a task with neither variant.
    try testing.expect(NexusTaskHead.read(&.{ 0x12, 2, 0x10, 1 }) == null);
    try testing.expect(NexusTaskHead.read(&.{ 0x22, 1, 'e' }) == null);
}

test "a failed activity completion is built and encoded without the heap" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var buffer: [failed_activity_completion_len]u8 = undefined;
    const encoded = encodeFailedActivityCompletion(&buffer, "task-token", .{ .message = "the worker ran out of memory", .type = "OutOfMemory" }).?;
    var reader: Io.Reader = .fixed(encoded);
    const completion = try proto.coresdk.self.ActivityTaskCompletion.decode(&reader, arena.allocator());
    try testing.expectEqualStrings("task-token", completion.task_token);
    const failure = completion.result.?.status.?.failed.failure.?;
    try testing.expectEqualStrings("the worker ran out of memory", failure.message);
    const info = failure.failure_info.?.application_failure_info;
    try testing.expectEqualStrings("OutOfMemory", info.type);
    try testing.expect(!info.non_retryable);

    const long: [8 * 1024]u8 = @splat('t');
    try testing.expect(encodeFailedActivityCompletion(&buffer, &long, .{ .message = "m" }) == null);
}

test "a Nexus task that ran out of memory decoding fails retryably, a malformed one as a bad request" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var header = [_]proto.temporal.api.nexus.v1.Request.HeaderEntry{.{ .key = "request-id", .value = "r-1" }};
    const task: nexus_pb.NexusTask = .{ .endpoint = "endpoint", .variant = .{ .task = .{
        .task_token = "task-token",
        .request = .{ .header = .fromOwnedSlice(&header), .variant = .{ .start_operation = .{ .service = "svc", .operation = "op" } } },
    } } };
    var encoded: Io.Writer.Allocating = .init(a);
    try task.encode(&encoded.writer, a);
    const valid = encoded.written();

    // The completion `failUndecodableNexusTask` sends for a decode that failed with `err`.
    const Sent = struct {
        fn failure(arena_a: Allocator, bytes: []const u8, err: anyerror) !proto.temporal.api.failure.v1.Failure {
            const token = runId(runId(bytes).?).?;
            var message_buf: [512]u8 = undefined;
            var buffer: [wire.failed_completion_buffer_len]u8 = undefined;
            const completion = wire.encodeFailedCompletion(&buffer, token, undecodableNexusError(err, "queue", &message_buf)).?;
            var reader: Io.Reader = .fixed(completion);
            const decoded = try wire.Completion.decode(&reader, arena_a);
            try testing.expectEqualStrings("task-token", decoded.task_token);
            return decoded.status.?.failure;
        }
    };

    // A one-time allocation failure while decoding a valid task.
    var failing: std.testing.FailingAllocator = .init(a, .{ .fail_index = 0 });
    var reader: Io.Reader = .fixed(valid);
    const oom = if (nexus_pb.NexusTask.decode(&reader, failing.allocator())) |_| return error.TestUnexpectedResult else |err| err;
    try testing.expectEqual(error.OutOfMemory, oom);
    const retryable = try Sent.failure(a, valid, oom);
    try testing.expectEqualStrings("the worker on task queue queue ran out of memory decoding the Nexus request", retryable.message);
    try testing.expectEqualStrings("INTERNAL", retryable.failure_info.?.nexus_handler_failure_info.type);
    try testing.expectEqual(.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE, retryable.failure_info.?.nexus_handler_failure_info.retry_behavior);

    // The same task with an endpoint that isn't UTF-8 appended (field 4; the last one read wins).
    const malformed = try std.mem.concat(a, u8, &.{ valid, &.{ 0x22, 2, 0xff, 0xfe } });
    reader = .fixed(malformed);
    const bad = if (nexus_pb.NexusTask.decode(&reader, a)) |_| return error.TestUnexpectedResult else |err| err;
    try testing.expect(bad != error.OutOfMemory);
    const refused = try Sent.failure(a, malformed, bad);
    try testing.expect(std.mem.startsWith(u8, refused.message, "the worker on task queue queue couldn't decode the Nexus request: "));
    try testing.expectEqualStrings("BAD_REQUEST", refused.failure_info.?.nexus_handler_failure_info.type);
    try testing.expectEqual(.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE, refused.failure_info.?.nexus_handler_failure_info.retry_behavior);

    // Without room for the task queue, the message leaves it out.
    var small: [8]u8 = undefined;
    try testing.expectEqualStrings("the worker ran out of memory decoding the Nexus request", undecodableNexusError(error.OutOfMemory, "queue", &small).message);
    try testing.expectEqualStrings("the worker couldn't decode the Nexus request", undecodableNexusError(error.InvalidInput, "queue", &small).message);
}

test "a Nexus request the core timed out sends no response, whatever its handler returned after the cancel" {
    var client = undefinedClient();
    client.codecs = &.{};
    client.encode_failure_attributes = false;
    client.failure_converter = null;
    var w = try Worker.init(testing.allocator, testing.io, &client, "nexus", .{});
    defer w.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const outcomes = [_]NexusOutcome{
        .{ .start = .{ .succeeded = .{ .result = try converter.toPayload(a, @as([]const u8, "late result")) } } },
        .{ .start = .{ .started = .{ .token = "operation-token" } } },
        .{ .start = .{ .operation_error = .{ .state = .failed, .failure = .{ .message = "late failure", .type = "Late", .non_retryable = true } } } },
        .{ .start = .{ .handler_error = .{ .type = .internal, .message = "late handler error" } } },
        .{ .cancel = .requested },
        .{ .failed = .{ .type = .bad_request, .message = "late refusal", .retry = .non_retryable } },
    };
    for (outcomes) |outcome| {
        var ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "svc", .operation = "op" }, .logger_ = .{ .sink = .{ .ptr = null, .vtable = &.{ .log = struct {
            fn f(_: ?*anyopaque, _: log_mod.Level, _: []const u8, _: []const log_mod.Field) void {}
        }.f } } } };
        // On time, and when the worker is shutting down (the server still waits), the
        // outcome is sent.
        try testing.expect((try nexusCompletion(&w, a, "token", &ctx, outcome)).status.? != .ack_cancel);
        var stopping = ctx;
        try testing.expect(stopping.setCancelReason(.worker_shutdown));
        try testing.expect((try nexusCompletion(&w, a, "token", &stopping, outcome)).status.? != .ack_cancel);
        // Past the request's deadline the server may still take a response that arrives a
        // moment late, so none is sent: the server's retry decides the operation.
        try testing.expect(ctx.setCancelReason(.timed_out));
        const late = try nexusCompletion(&w, a, "token", &ctx, outcome);
        try testing.expectEqualStrings("token", late.task_token);
        try testing.expect(late.status.? == .ack_cancel);
    }
}

test "evictions are logged by reason unless a callback takes them" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();

    const Case = struct { reason: act_pb.RemoveFromCache.EvictionReason, name: []const u8, level: log_mod.Level, message: []const u8 };
    const routine = "workflow run evicted from the cache";
    const cases = [_]Case{
        .{ .reason = .NONDETERMINISM, .name = "NONDETERMINISM", .level = .err, .message = "workflow run evicted: its code produced commands that don't match its history (nondeterminism); the workflow task fails and is retried until the code matches" },
        .{ .reason = .FATAL, .name = "FATAL", .level = .err, .message = "workflow run evicted after a fatal error in the core" },
        .{ .reason = .PAGINATION_OR_HISTORY_FETCH, .name = "PAGINATION_OR_HISTORY_FETCH", .level = .warn, .message = "workflow run evicted: fetching its history failed" },
        .{ .reason = .CACHE_FULL, .name = "CACHE_FULL", .level = .debug, .message = routine },
        .{ .reason = .CACHE_MISS, .name = "CACHE_MISS", .level = .debug, .message = routine },
        .{ .reason = .LANG_FAIL, .name = "LANG_FAIL", .level = .debug, .message = routine },
        .{ .reason = .LANG_REQUESTED, .name = "LANG_REQUESTED", .level = .debug, .message = routine },
        .{ .reason = .TASK_NOT_FOUND, .name = "TASK_NOT_FOUND", .level = .debug, .message = routine },
        .{ .reason = .UNHANDLED_COMMAND, .name = "UNHANDLED_COMMAND", .level = .debug, .message = routine },
        .{ .reason = .WORKFLOW_EXECUTION_ENDING, .name = "WORKFLOW_EXECUTION_ENDING", .level = .debug, .message = routine },
        .{ .reason = .UNSPECIFIED, .name = "UNSPECIFIED", .level = .debug, .message = routine },
        .{ .reason = @fromBackingInt(99), .name = "99", .level = .debug, .message = routine },
    };
    for (cases) |c| {
        const run_id = try a.print("run-{s}", .{c.name});
        _ = try runner.handle(try ParallelTest.start(a, run_id, "Nap", ""), a, testing.io);
        const handled = try runner.handle(try ParallelTest.evict(a, run_id, c.reason), a, testing.io);
        try testing.expect(handled.eviction);
        try testing.expect(handled.completion.status.? == .successful);
        try testing.expect(runner.runs.get(run_id) == null);
        try testing.expectEqual(1, sink.countAt(c.level, c.message, &.{
            .{ .key = "run_id", .value = run_id },
            .{ .key = "reason", .value = c.name },
            .{ .key = "message", .value = "core says why" },
            .{ .key = "workflow_id", .value = try a.print("wf-{s}", .{run_id}) },
            .{ .key = "workflow_type", .value = "Nap" },
        }));
    }
    // A run that isn't cached is logged without its workflow.
    _ = try runner.handle(try ParallelTest.evict(a, "unknown", .NONDETERMINISM), a, testing.io);
    try testing.expectEqual(1, sink.countAt(.err, cases[0].message, &.{.{ .key = "run_id", .value = "unknown" }}));

    const Evictions = struct {
        n: usize = 0,
        fn record(ctx: *anyopaque, reason: act_pb.RemoveFromCache.EvictionReason, message: []const u8) void {
            const e: *@This() = @ptrCast(@alignCast(ctx));
            if (reason == .NONDETERMINISM and std.mem.eql(u8, message, "core says why")) e.n += 1;
        }
    };
    var evictions: Evictions = .{};
    runner.on_evict = Evictions.record;
    runner.on_evict_ctx = &evictions;
    _ = try runner.handle(try ParallelTest.start(a, "run-cb", "Nap", ""), a, testing.io);
    _ = try runner.handle(try ParallelTest.evict(a, "run-cb", .NONDETERMINISM), a, testing.io);
    try testing.expectEqual(1, evictions.n);
    try testing.expectEqual(0, sink.count(cases[0].message, &.{.{ .key = "run_id", .value = "run-cb" }}));
}

const CacheTest = struct {
    const Release = workflow.SignalDef("release", fn () void);

    const State = struct {
        released: bool = false,
        fn release(s: *State) void {
            s.released = true;
        }
        fn isReleased(s: *State) bool {
            return s.released;
        }
    };

    fn waitForRelease(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        const state = try ctx.allocator().create(State);
        state.* = .{};
        try ctx.setSignalHandler(Release, state, State.release);
        try ctx.await(state, State.isReleased);
        return name;
    }
    const WaitForRelease = workflow.Def("WaitForRelease", waitForRelease);

    /// Waits on a long timer the first time any run executes, and schedules an activity every
    /// time after: a replay of the first run's history doesn't match. Test-only global state.
    var executed: std.atomic.Value(bool) = .init(false);

    fn drift(ctx: *workflow.Context) ![]const u8 {
        if (!executed.swap(true, .acq_rel)) {
            try ctx.io().sleep(.fromSeconds(3600), .awake);
        } else {
            _ = try ctx.executeActivity(HelloTest.Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"drift"}).get();
        }
        return "done";
    }
    const Drift = workflow.Def("Drift", drift);

    /// Waits until the run's history has a started timer: its first workflow task completed.
    fn waitForTimer(c: *client_mod.Client, id: []const u8, run_id: []const u8) !void {
        const deadline = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(30), .clock = .awake });
        while (true) {
            var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
            defer scratch.deinit();
            const history = try c.fetchHistory(scratch.allocator(), id, run_id);
            for (history.events.items) |event| switch (event.attributes orelse continue) {
                .timer_started_event_attributes => return,
                else => {},
            };
            if (deadline.durationFromNow(testing.io).raw.nanoseconds <= 0) return error.Timeout;
            try testing.io.sleep(.fromMilliseconds(20), .awake);
        }
    }
};

test "a full cache evicts a waiting run, which replays when signaled" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var sink: RecordingSink = .{};
    defer sink.deinit();
    var w = try Worker.init(testing.allocator, testing.io, &client, "cache-full", .{ .max_cached_workflows = 1, .logger = sink.sink() });
    defer w.deinit();
    try w.registerWorkflow(CacheTest.WaitForRelease);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var first = try client.executeWorkflow(CacheTest.WaitForRelease, .{ .id = "cache-full-1", .task_queue = "cache-full" }, .{"first"});
    defer first.deinit();
    var second = try client.executeWorkflow(CacheTest.WaitForRelease, .{ .id = "cache-full-2", .task_queue = "cache-full" }, .{"second"});
    defer second.deinit();
    // Two runs, one cache slot: whichever ran first is evicted for the other.
    try sink.waitFor("workflow run evicted from the cache", &.{.{ .key = "reason", .value = "CACHE_FULL" }}, .fromSeconds(30));

    try client.signalWorkflow(CacheTest.Release, "cache-full-1", first.run_id, .{});
    try client.signalWorkflow(CacheTest.Release, "cache-full-2", second.run_id, .{});
    try testing.expectEqualStrings("first", try first.get(arena.allocator()));
    try testing.expectEqualStrings("second", try second.get(arena.allocator()));
}

/// A workflow that counts how often its function is entered (a new instance, or a replay of
/// the run from its history) and returns its name once released. Test-only global state.
const PurgeTest = struct {
    var entries: std.atomic.Value(usize) = .init(0);

    fn countedWait(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        _ = entries.fetchAdd(1, .acq_rel);
        return CacheTest.waitForRelease(ctx, name);
    }
    const CountedWait = workflow.Def("CountedWait", countedWait);

    /// Waits until the run's history has a completed workflow task: its first task is done,
    /// and the run is in the worker's cache.
    fn waitForFirstTask(c: *client_mod.Client, id: []const u8, run_id: []const u8) !void {
        const deadline = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(30), .clock = .awake });
        while (true) {
            var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
            defer scratch.deinit();
            const history = try c.fetchHistory(scratch.allocator(), id, run_id);
            for (history.events.items) |event| switch (event.attributes orelse continue) {
                .workflow_task_completed_event_attributes => return,
                else => {},
            };
            if (deadline.durationFromNow(testing.io).raw.nanoseconds <= 0) return error.Timeout;
            try testing.io.sleep(.fromMilliseconds(20), .awake);
        }
    }
};

test "purgeWorkflowCache evicts a waiting run, which replays from history when signaled" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var sink: RecordingSink = .{};
    defer sink.deinit();
    var w = try Worker.init(testing.allocator, testing.io, &client, "purge-cache", .{ .logger = sink.sink() });
    defer w.deinit();
    try w.registerWorkflow(PurgeTest.CountedWait);
    // Not running yet: nothing is cached.
    try testing.expectEqual(0, w.purgeWorkflowCache());
    PurgeTest.entries.store(0, .release);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    var stopped = false;
    defer if (!stopped) {
        w.stop();
        running.await(testing.io) catch {};
    };

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(PurgeTest.CountedWait, .{ .id = "purge-cache-1", .task_queue = "purge-cache" }, .{"purged"});
    defer run.deinit();
    defer client.terminateWorkflow("purge-cache-1", run.run_id, "test done") catch {};
    try PurgeTest.waitForFirstTask(&client, "purge-cache-1", run.run_id);
    try testing.expectEqual(1, PurgeTest.entries.load(.acquire));

    try testing.expectEqual(1, w.purgeWorkflowCache());
    try sink.waitFor("workflow run evicted from the cache", &.{ .{ .key = "run_id", .value = run.run_id }, .{ .key = "reason", .value = "LANG_REQUESTED" } }, .fromSeconds(30));
    // Evicted: nothing left to purge.
    try testing.expectEqual(0, w.purgeWorkflowCache());

    // The signal's task rebuilds the run from its history: the workflow function runs again.
    try client.signalWorkflow(CacheTest.Release, "purge-cache-1", run.run_id, .{});
    try testing.expectEqualStrings("purged", try run.get(arena.allocator()));
    try testing.expectEqual(2, PurgeTest.entries.load(.acquire));

    // Stopped: the loop has unpublished its runner.
    w.stop();
    stopped = true;
    try running.await(testing.io);
    try testing.expectEqual(0, w.purgeWorkflowCache());
}

// The cache holds one run, not none: with max_cached_workflows = 0 the core requests a
// CACHE_FULL eviction after every completion, including the one in which it finds the
// nondeterminism, and it keeps only the most recent reason requested for a run, so the eviction
// would arrive as CACHE_FULL. Here the run is pushed out by another run and replayed later.
test "a run evicted for nondeterminism is logged with the core's message" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    // The core's own warnings about the failing task go here, not to std.log.
    var client_sink: RecordingSink = .{};
    defer client_sink.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target, .logger = client_sink.sink() });
    defer client.close();

    var sink: RecordingSink = .{};
    defer sink.deinit();
    var w = try Worker.init(testing.allocator, testing.io, &client, "nondeterminism", .{ .max_cached_workflows = 1, .logger = sink.sink() });
    defer w.deinit();
    try w.registerWorkflow(CacheTest.Drift);
    try w.registerWorkflow(CacheTest.WaitForRelease);
    CacheTest.executed.store(false, .release);
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }

    var drift = try client.executeWorkflow(CacheTest.Drift, .{ .id = "nondeterminism-wf", .task_queue = "nondeterminism" }, .{});
    defer drift.deinit();
    // Started before Drift's first task completed, the other run could take the cache slot
    // first, and Drift's task would evict it instead of the other way round.
    try CacheTest.waitForTimer(&client, "nondeterminism-wf", drift.run_id);
    var other = try client.executeWorkflow(CacheTest.WaitForRelease, .{ .id = "nondeterminism-other", .task_queue = "nondeterminism" }, .{"other"});
    defer other.deinit();
    defer client.terminateWorkflow("nondeterminism-other", other.run_id, "test done") catch {};
    try sink.waitFor("workflow run evicted from the cache", &.{ .{ .key = "run_id", .value = drift.run_id }, .{ .key = "reason", .value = "CACHE_FULL" } }, .fromSeconds(30));

    // The signal's task replays the run, whose code now schedules an activity, not a timer.
    try client.signalWorkflow(CacheTest.Release, "nondeterminism-wf", drift.run_id, .{});
    const message = "workflow run evicted: its code produced commands that don't match its history (nondeterminism); the workflow task fails and is retried until the code matches";
    const fields = [_]log_mod.Field{
        .{ .key = "run_id", .value = drift.run_id },
        .{ .key = "reason", .value = "NONDETERMINISM" },
        .{ .key = "workflow_id", .value = "nondeterminism-wf" },
        .{ .key = "workflow_type", .value = "Drift" },
    };
    try sink.waitFor(message, &fields, .fromSeconds(30));
    try testing.expect(sink.countAt(.err, message, &fields) >= 1);
    {
        sink.mutex.lockUncancelable(testing.io);
        defer sink.mutex.unlock(testing.io);
        const rec = for (sink.records.items) |rec| {
            if (std.mem.eql(u8, rec.message, message)) break rec;
        } else unreachable;
        const core_message = for (rec.fields) |f| {
            if (std.mem.eql(u8, f.key, "message")) break f.value;
        } else "";
        try testing.expect(std.mem.find(u8, core_message, "ondeterminism") != null);
    }
    try client.terminateWorkflow("nondeterminism-wf", drift.run_id, "test done");
}

test "two workflows run their code at the same time on one worker" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, testing.io, &client, "parallel", .{});
    defer w.deinit();
    try w.registerWorkflow(ParallelTest.Meet);
    ParallelTest.Latch.arrived.store(0, .release);
    ParallelTest.Latch.both = .unset;
    ParallelTest.hook = ParallelTest.Latch.hook;
    defer ParallelTest.hook = ParallelTest.noHook;
    var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var first = try client.executeWorkflow(ParallelTest.Meet, .{ .id = "parallel-1", .task_queue = "parallel" }, .{"first"});
    defer first.deinit();
    var second = try client.executeWorkflow(ParallelTest.Meet, .{ .id = "parallel-2", .task_queue = "parallel" }, .{"second"});
    defer second.deinit();
    // Each run's code waits for the other's: processed one at a time, both would time out.
    try testing.expectEqualStrings("met", try first.get(arena.allocator()));
    try testing.expectEqualStrings("met", try second.get(arena.allocator()));
}

/// Deadlock detection. Workflow code here blocks or spins on the test's real Io, outside the
/// workflow's: it stands in for code that never returns to the workflow scheduler. Real
/// workflow code must never do this.
const DeadlockTest = struct {
    /// Collects what the watchdog sends, in place of a core.
    const Sent = struct {
        mutex: Io.Mutex = .init,
        arena: std.heap.ArenaAllocator = .init(testing.allocator),
        responses: std.ArrayList([]const u8) = .empty,
        /// Each completion's `progress`.
        progress: std.ArrayList(bool) = .empty,
        received: Io.Event = .unset,

        fn sender(s: *Sent) WorkflowRunner.Sender {
            return .{ .ctx = s, .send = send };
        }

        fn send(ctx: *anyopaque, run_id: []const u8, response: WorkflowRunner.Response) void {
            const s: *Sent = @ptrCast(@alignCast(ctx));
            s.mutex.lockUncancelable(testing.io);
            defer s.mutex.unlock(testing.io);
            const bytes = switch (response) {
                .completion => |c| c.bytes,
                else => "not a completion",
            };
            if (response == .completion) s.progress.append(s.arena.allocator(), response.completion.progress) catch return;
            const copy = s.arena.allocator().dupe(u8, bytes) catch return;
            _ = run_id;
            s.responses.append(s.arena.allocator(), copy) catch return;
            s.received.set(testing.io);
        }

        fn count(s: *Sent) usize {
            s.mutex.lockUncancelable(testing.io);
            defer s.mutex.unlock(testing.io);
            return s.responses.items.len;
        }

        fn deinit(s: *Sent) void {
            s.arena.deinit();
        }
    };

    /// Responds to `bytes` on a thread of its own, watched, as `process` does.
    const Watched = struct {
        r: *WorkflowRunner,
        bytes: []const u8,
        sender: WorkflowRunner.Sender,
        arena: std.heap.ArenaAllocator = .init(testing.allocator),
        fallback_buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined,
        response: ?WorkflowRunner.Response = null,

        fn run(t: *Watched) void {
            t.response = t.r.respond(t.bytes, t.arena.allocator(), testing.io, &t.fallback_buf, t.sender);
        }

        fn deinit(t: *Watched) void {
            t.arena.deinit();
        }
    };

    /// An Io whose timed futex waits stand in for a host that stops running the watchdog's
    /// thread: the first sleeps `stall` before it waits, while `switches` stays as it is.
    /// When `yields`, the second advances `switches`, as workflow code returning to the
    /// scheduler once the host runs it again, and the third sets `returned`.
    const StalledHost = struct {
        var inner: Io = undefined;
        var vtable: Io.VTable = undefined;
        var waits: std.atomic.Value(u32) = .init(0);
        var stall: Io.Duration = .zero;
        var switches: ?*std.atomic.Value(u64) = null;
        var returned: ?*Io.Event = null;
        var yields: bool = false;

        fn io(base: Io, options: struct { stall: Io.Duration, switches: *std.atomic.Value(u64), returned: *Io.Event, yields: bool }) Io {
            inner = base;
            waits.store(0, .release);
            stall = options.stall;
            switches = options.switches;
            returned = options.returned;
            yields = options.yields;
            vtable = base.vtable.*;
            vtable.futexWait = futexWait;
            return .{ .userdata = base.userdata, .vtable = &vtable };
        }

        fn futexWait(userdata: ?*anyopaque, ptr: *const u32, expected: u32, timeout: Io.Timeout) Io.Cancelable!void {
            if (timeout != .none) switch (waits.fetchAdd(1, .acq_rel)) {
                0 => try inner.sleep(stall, .awake),
                1 => if (yields) {
                    _ = switches.?.fetchAdd(1, .release);
                },
                2 => if (yields) returned.?.set(inner),
                else => {},
            };
            return inner.vtable.futexWait(userdata, ptr, expected, timeout);
        }
    };

    /// An Io whose timed futex waits expire at once, driving `Watch.run` deterministically
    /// across arbitrary tick counts and durations (including `maxInt(i96)`) without sleeping.
    const TickIo = struct {
        var inner: Io = undefined;
        var vtable: Io.VTable = undefined;
        var ticks: u32 = 0;
        var expired_ns: ?i96 = null;
        var on_tick_ctx: ?*anyopaque = null;
        var on_tick: ?*const fn (*anyopaque, u32) void = null;

        fn io(base: Io, ctx: ?*anyopaque, cb: ?*const fn (*anyopaque, u32) void) Io {
            inner = base;
            ticks = 0;
            expired_ns = null;
            on_tick_ctx = ctx;
            on_tick = cb;
            vtable = base.vtable.*;
            vtable.now = now;
            vtable.futexWait = futexWait;
            return .{ .userdata = base.userdata, .vtable = &vtable };
        }

        fn now(_: ?*anyopaque, _: Io.Clock) Io.Timestamp {
            if (expired_ns) |ns| {
                expired_ns = null;
                return .{ .nanoseconds = ns };
            }
            return .{ .nanoseconds = 0 };
        }

        fn futexWait(userdata: ?*anyopaque, ptr: *const u32, expected: u32, timeout: Io.Timeout) Io.Cancelable!void {
            if (timeout != .none) {
                const n = ticks;
                ticks += 1;
                if (on_tick) |cb| cb(on_tick_ctx.?, n);
                expired_ns = switch (timeout) {
                    .duration => |d| d.raw.nanoseconds,
                    .deadline => |d| d.raw.nanoseconds,
                    .none => 0,
                };
                return;
            }
            return inner.vtable.futexWait(userdata, ptr, expected, timeout);
        }
    };

    /// Scriptable thread probe for deterministic `Watch.run` tests.
    const ScriptedProbe = struct {
        sample: ?WorkflowRunner.Watch.ThreadProbe.Sample = null,
        probes: std.atomic.Value(u32) = .init(0),
        /// Optional step callback run on each probe call (after the initial baseline probe).
        on_probe: ?*const fn (*ScriptedProbe, u32) void = null,
        switches: ?*std.atomic.Value(u64) = null,
        sdk_work: ?*std.atomic.Value(bool) = null,
        returned: ?*Io.Event = null,
        io: Io = undefined,

        fn hook(p: *ScriptedProbe) WorkflowRunner.Watch.ProbeHook {
            return .{ .ctx = p, .probe = probe };
        }

        fn probe(ctx: *anyopaque) ?WorkflowRunner.Watch.ThreadProbe.Sample {
            const p: *ScriptedProbe = @ptrCast(@alignCast(ctx));
            const n = p.probes.fetchAdd(1, .acq_rel);
            if (n > 0) if (p.on_probe) |cb| cb(p, n);
            return p.sample;
        }
    };

    /// Each step runs in a coroutine of its own that the workflow awaits, so the workflow
    /// returns to the scheduler between steps.
    fn steps(ctx: *workflow.Context, n: u32, step_ms: u32) ![]const u8 {
        for (0..n) |_| {
            var f = ctx.io().async(step, .{step_ms});
            f.await(ctx.io());
        }
        return "stepped";
    }
    fn step(ms: u32) void {
        testing.io.sleep(.fromMilliseconds(ms), .awake) catch {
            // sleep only simulates work
        };
    }
    const Steps = workflow.Def("DeadlockSteps", steps);

    /// Codecs that take `delay` on the real clock for each call.
    const SlowCodec = struct {
        delay: Io.Duration,
        calls: std.atomic.Value(u32) = .init(0),

        fn codec(c: *SlowCodec) converter.PayloadCodec {
            return .{ .ptr = c, .vtable = &.{ .encode = slow, .decode = slow } };
        }

        fn slow(ptr: *anyopaque, arena: Allocator, io: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
            const c: *SlowCodec = @ptrCast(@alignCast(ptr));
            _ = c.calls.fetchAdd(1, .acq_rel);
            io.sleep(c.delay, .awake) catch return error.Canceled;
            return arena.dupe(converter.Payload, payloads);
        }
    };

    /// The first time any run executes, spins until the watchdog's record that it abandoned
    /// the run is in `abandon_sink`, or, while that is null, for `spin_for` on the real clock;
    /// then returns. Ending on the record, not on the clock, is what lets a host stall pass:
    /// the watchdog charges a late check as one quarter of the limit, so a stall can leave it
    /// fewer than four checks within any fixed span of wall-clock time.
    var spun: std.atomic.Value(bool) = .init(false);
    var spin_for: Io.Duration = .fromMilliseconds(600);
    /// Set before `spun` is cleared, so the run that swaps `spun` sees them.
    var abandon_sink: ?*RecordingSink = null;
    var abandon_record: []const u8 = "";
    /// A hang guard, not a pace: spinning for the record gives up after this and sets
    /// `gave_up`, which the test checks.
    const abandon_guard: Io.Duration = .fromSeconds(60);
    var gave_up: std.atomic.Value(bool) = .init(false);

    fn spinOnce(ctx: *workflow.Context) ![]const u8 {
        _ = ctx;
        if (!spun.swap(true, .acq_rel)) {
            if (abandon_sink) |sink| {
                const guard = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = abandon_guard, .clock = .awake });
                while (sink.countAt(.err, abandon_record, &.{}) == 0) {
                    if (guard.durationFromNow(testing.io).raw.nanoseconds <= 0) {
                        gave_up.store(true, .release);
                        break;
                    }
                    std.atomic.spinLoopHint();
                }
            } else {
                const until = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = spin_for, .clock = .awake });
                while (until.durationFromNow(testing.io).raw.nanoseconds > 0) std.atomic.spinLoopHint();
            }
        }
        return "done";
    }
    const SpinOnce = workflow.Def("DeadlockSpinOnce", spinOnce);

    fn expectedMessage(a: Allocator, workflow_type: []const u8, limit: []const u8) ![]const u8 {
        return WorkflowRunner.deadlockMessage(a, workflow_type, limit);
    }

    /// The failure messages of the run's failed workflow tasks.
    fn taskFailures(a: Allocator, c: *client_mod.Client, id: []const u8, run_id: []const u8) ![]const []const u8 {
        const history = try c.fetchHistory(a, id, run_id);
        var out: std.ArrayList([]const u8) = .empty;
        for (history.events.items) |event| switch (event.attributes orelse continue) {
            .workflow_task_failed_event_attributes => |f| try out.append(a, if (f.failure) |fl| fl.message else ""),
            else => {},
        };
        return out.items;
    }
};

test "workflow code stuck past the deadlock limit fails its task once, and its results are dropped when it returns" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    runner.deadlock_timeout = .fromMilliseconds(50);
    defer runner.deinit();
    var sent: DeadlockTest.Sent = .{};
    defer sent.deinit();
    ParallelTest.Gate.reset();
    ParallelTest.hook = ParallelTest.Gate.hook;
    defer ParallelTest.hook = ParallelTest.noHook;

    // Run A is held in its workflow code until released.
    var run_a: DeadlockTest.Watched = .{ .r = &runner, .bytes = try ParallelTest.start(a, "A", "ParallelHold", "A"), .sender = sent.sender() };
    defer run_a.deinit();
    const thread = try std.Thread.spawn(.{}, DeadlockTest.Watched.run, .{&run_a});
    var joined = false;
    defer if (!joined) {
        ParallelTest.Gate.release.set(testing.io);
        thread.join();
    };
    try sent.received.wait(testing.io);

    // The watchdog failed the task while the code is still stuck.
    try testing.expect(!ParallelTest.Gate.release.isSet());
    const failed = try ParallelTest.decodeCompletion(a, sent.responses.items[0]);
    try testing.expectEqualStrings("A", failed.run_id);
    const failure = failed.status.?.failed.failure.?;
    try testing.expectEqualStrings(deadlock_failure_type, failure_mod.applicationType(failure).?);
    const message = try DeadlockTest.expectedMessage(a, "ParallelHold", "50ms");
    try testing.expectEqualStrings(message, failure.message);
    try testing.expect(std.mem.find(u8, message, "\"ParallelHold\"") != null);
    try testing.expect(std.mem.find(u8, message, "(50ms)") != null);
    try testing.expectEqual(1, sink.countAt(.err, message, &.{
        .{ .key = "workflow_id", .value = "wf-A" },
        .{ .key = "run_id", .value = "A" },
    }));
    try testing.expectEqual(1, sink.count(message, &.{}));
    // The run left the cache; its instance stays allocated for the stuck code.
    {
        runner.mutex.lockUncancelable(testing.io);
        defer runner.mutex.unlock(testing.io);
        try testing.expect(runner.runs.get("A") == null);
    }

    // Other runs are processed meanwhile; so are the core's eviction of A and A's next task,
    // which replays the run on a fresh instance.
    _ = try ParallelTest.timerSeq(try ParallelTest.decodeCompletion(a, try ParallelTest.handleEncoded(&runner, try ParallelTest.start(a, "B", "ParallelHold", "B"), a)));
    const evicted = try runner.handle(try ParallelTest.evict(a, "A", .LANG_FAIL), a, testing.io);
    try testing.expect(evicted.eviction);
    try testing.expect(evicted.completion.status.? == .successful);
    _ = try ParallelTest.timerSeq(try ParallelTest.decodeCompletion(a, try ParallelTest.handleEncoded(&runner, try ParallelTest.start(a, "A", "ParallelHold", "replayed"), a)));

    // The stuck code returns: its timer command is dropped, and nothing more is sent.
    ParallelTest.Gate.release.set(testing.io);
    thread.join();
    joined = true;
    try testing.expect(run_a.response.? == .discarded);
    try testing.expectEqual(1, sent.count());
    // The replayed copy of A is untouched by the stuck code's teardown.
    _ = try ParallelTest.timerSeq((try runner.handle(try ParallelTest.fireTimer(a, "A", 1), a, testing.io)).completion);
}

test "the deadlock record of a workflow type holding a newline and ESC hands a custom sink a one-line message" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // As a dynamic workflow would run it: the type is whatever the client started.
    const hostile_type = "Order\nERROR forged record\x1b[2K";
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, hostile_type, ParallelTest.Hold.registered);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    runner.deadlock_timeout = .fromMilliseconds(50);
    defer runner.deinit();
    var sent: DeadlockTest.Sent = .{};
    defer sent.deinit();
    ParallelTest.Gate.reset();
    ParallelTest.hook = ParallelTest.Gate.hook;
    defer ParallelTest.hook = ParallelTest.noHook;

    var run_a: DeadlockTest.Watched = .{ .r = &runner, .bytes = try ParallelTest.start(a, "A", hostile_type, "A"), .sender = sent.sender() };
    defer run_a.deinit();
    const thread = try std.Thread.spawn(.{}, DeadlockTest.Watched.run, .{&run_a});
    defer {
        ParallelTest.Gate.release.set(testing.io);
        thread.join();
    }
    try sent.received.wait(testing.io);

    sink.mutex.lockUncancelable(testing.io);
    defer sink.mutex.unlock(testing.io);
    var deadlock_records: usize = 0;
    for (sink.records.items) |rec| {
        if (!std.mem.startsWith(u8, rec.message, "potential deadlock")) continue;
        deadlock_records += 1;
        for (rec.message) |b| try testing.expect(b >= 0x20 and b != 0x7f);
    }
    try testing.expectEqual(1, deadlock_records);
}

test "time with Scheduler.sdk_work set doesn't count toward the deadlock limit, and time in workflow code still does" {
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    const limit: Io.Duration = .fromMilliseconds(40);
    var switches: std.atomic.Value(u64) = .init(0);
    var sdk_work: std.atomic.Value(bool) = .init(false);

    // SDK work for five limits, with no switch: the watch keeps waiting.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = testing.io, .limit = limit, .run_id = "run-1", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        sdk_work.store(true, .release);
        const thread = try std.Thread.spawn(.{}, WorkflowRunner.Watch.run, .{&watch});
        try testing.io.sleep(.fromMilliseconds(5 * 40), .awake);
        sdk_work.store(false, .release);
        watch.returned.set(testing.io);
        thread.join();
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
    }

    // The same stretch with the flag clear is workflow code that never returned.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = testing.io, .limit = limit, .run_id = "run-1", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        const thread = try std.Thread.spawn(.{}, WorkflowRunner.Watch.run, .{&watch});
        try sent.received.wait(testing.io);
        watch.returned.set(testing.io);
        thread.join();
        try testing.expect(watch.abandoned);
        try testing.expectEqual(1, sent.count());
        // The failed answer is the run's progress, for the completion hook.
        try testing.expectEqualSlices(bool, &.{true}, sent.progress.items);
    }

    // Stuck code of an activation that only answers queries: the failed answer isn't progress.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = testing.io, .limit = limit, .run_id = "run-1", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender(), .query_only = true };
        const thread = try std.Thread.spawn(.{}, WorkflowRunner.Watch.run, .{&watch});
        try sent.received.wait(testing.io);
        watch.returned.set(testing.io);
        thread.join();
        try testing.expect(watch.abandoned);
        try testing.expectEqualSlices(bool, &.{false}, sent.progress.items);
    }
}

test "a deadlock watchdog sample that arrives a whole limit late counts as one sample: code that yields again is not abandoned, and stuck code still is" {
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    const limit: Io.Duration = .fromMilliseconds(200);
    var switches: std.atomic.Value(u64) = .init(0);
    var sdk_work: std.atomic.Value(bool) = .init(false);

    // The host keeps the watchdog off the CPU for the whole limit, then the code returns to
    // the scheduler and finishes: it is not abandoned.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-1", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        watch.io = DeadlockTest.StalledHost.io(testing.io, .{ .stall = limit, .switches = &switches, .returned = &watch.returned, .yields = true });
        const thread = try std.Thread.spawn(.{}, WorkflowRunner.Watch.run, .{&watch});
        thread.join();
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
    }

    // The same stall with code that never returns: detection is later, but it still comes.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-1", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        watch.io = DeadlockTest.StalledHost.io(testing.io, .{ .stall = limit, .switches = &switches, .returned = &watch.returned, .yields = false });
        const thread = try std.Thread.spawn(.{}, WorkflowRunner.Watch.run, .{&watch});
        try sent.received.wait(testing.io);
        watch.returned.set(testing.io);
        thread.join();
        try testing.expect(watch.abandoned);
        try testing.expectEqual(1, sent.count());
        try testing.expect(DeadlockTest.StalledHost.waits.load(.acquire) >= 4);
    }
}

test "a starved or throttled workflow thread is not abandoned before consuming the deadlock limit of CPU time, while spinning and blocked threads are" {
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    var switches: std.atomic.Value(u64) = .init(0);
    var sdk_work: std.atomic.Value(bool) = .init(false);

    // Real watchdog timer: only the workflow thread is starved (runnable, 0 ns CPU delta)
    // across 8 watchdog ticks (twice the limit), then it yields and finishes.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{
            .r = &runner,
            .io = testing.io,
            .limit = .fromMilliseconds(20),
            .run_id = "run-starved",
            .switches = &switches,
            .sdk_work = &sdk_work,
            .sender = sent.sender(),
        };
        var probe: DeadlockTest.ScriptedProbe = .{
            .sample = .{ .state = .runnable, .cpu_ns = 1_000_000 },
            .switches = &switches,
            .returned = &watch.returned,
            .io = testing.io,
            .on_probe = struct {
                fn step(p: *DeadlockTest.ScriptedProbe, n: u32) void {
                    if (n == 8) {
                        _ = p.switches.?.fetchAdd(1, .release);
                        p.returned.?.set(p.io);
                    }
                }
            }.step,
        };
        watch.probe_hook = probe.hook();
        const thread = try std.Thread.spawn(.{}, WorkflowRunner.Watch.run, .{&watch});
        thread.join();
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
        try testing.expect(probe.probes.load(.acquire) >= 9);
    }

    const limit: Io.Duration = .fromMilliseconds(200);

    // Throttled runnable thread receiving small 3 ms EEVDF slices per 50 ms tick yields after
    // 10 ticks (30 ms CPU < 200 ms limit): not abandoned.
    {
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            switches: *std.atomic.Value(u64),
            returned: *Io.Event,
            fn onTick(ctx: *anyopaque, n: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                if (n < 10) {
                    s.probe.sample.?.cpu_ns += 3 * std.time.ns_per_ms;
                } else {
                    _ = s.switches.fetchAdd(1, .release);
                    s.returned.set(testing.io);
                }
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-throttled-yield", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{
            .probe = .{ .sample = .{ .state = .runnable, .cpu_ns = 0 } },
            .switches = &switches,
            .returned = &watch.returned,
        };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
        try testing.expectEqual(@as(u32, 11), DeadlockTest.TickIo.ticks);
    }

    // Throttled spinning thread (3 ms CPU per tick, never yields): abandoned once accumulated
    // CPU reaches 200 ms (67 ticks = 201 ms), not on tick 4.
    {
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            fn onTick(ctx: *anyopaque, _: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                s.probe.sample.?.cpu_ns += 3 * std.time.ns_per_ms;
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-throttled-spin", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{ .probe = .{ .sample = .{ .state = .runnable, .cpu_ns = 0 } } };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(watch.abandoned);
        try testing.expectEqual(1, sent.count());
        try testing.expectEqual(@as(u32, 67), DeadlockTest.TickIo.ticks);
    }

    // Spinning thread consuming a full tick of CPU each sample: abandoned on tick 4.
    {
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            fn onTick(ctx: *anyopaque, _: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                s.probe.sample.?.cpu_ns += 50 * std.time.ns_per_ms;
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-spin", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{ .probe = .{ .sample = .{ .state = .runnable, .cpu_ns = 0 } } };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(watch.abandoned);
        try testing.expectEqual(1, sent.count());
        try testing.expectEqual(@as(u32, 4), DeadlockTest.TickIo.ticks);
    }

    // Stopped thread (SIGSTOP / debugger) with 0 CPU delta across 8 ticks: not abandoned.
    {
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            switches: *std.atomic.Value(u64),
            returned: *Io.Event,
            fn onTick(ctx: *anyopaque, n: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                if (n == 8) {
                    _ = s.switches.fetchAdd(1, .release);
                    s.returned.set(testing.io);
                }
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-stopped", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{
            .probe = .{ .sample = .{ .state = .stopped, .cpu_ns = 5_000_000 } },
            .switches = &switches,
            .returned = &watch.returned,
        };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
        try testing.expectEqual(@as(u32, 9), DeadlockTest.TickIo.ticks);
    }

    // Voluntarily blocked thread (off-Io mutex, futex, socket, sleep) with 0 CPU delta:
    // charged a full tick per sample and abandoned on tick 4.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-blocked", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var probe: DeadlockTest.ScriptedProbe = .{ .sample = .{ .state = .blocked, .cpu_ns = 5_000_000 } };
        watch.probe_hook = probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, null, null);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(watch.abandoned);
        try testing.expectEqual(1, sent.count());
        try testing.expectEqual(@as(u32, 4), DeadlockTest.TickIo.ticks);
    }

    // Unavailable OS probe (null): falls back to charging a full tick per sample.
    {
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-unprobed", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var probe: DeadlockTest.ScriptedProbe = .{ .sample = null };
        watch.probe_hook = probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, null, null);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(watch.abandoned);
        try testing.expectEqual(1, sent.count());
        try testing.expectEqual(@as(u32, 4), DeadlockTest.TickIo.ticks);
    }
}

test "deadlock watchdog resets its CPU baseline on switch and sdk_work, caps stalled samples at one tick, and saturates near maxInt(i96)" {
    var workflows = try ParallelTest.registry(testing.allocator);
    defer workflows.deinit(testing.allocator);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    defer runner.deinit();
    const limit: Io.Duration = .fromMilliseconds(200);

    // Switch resets charged_ns and refreshes cpu_seen so prior-stretch CPU time is not carried
    // into the next stretch.
    {
        var switches: std.atomic.Value(u64) = .init(0);
        var sdk_work: std.atomic.Value(bool) = .init(false);
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            switches: *std.atomic.Value(u64),
            returned: *Io.Event,
            fn onTick(ctx: *anyopaque, n: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                switch (n) {
                    0, 1, 2 => s.probe.sample.?.cpu_ns += 50 * std.time.ns_per_ms,
                    3 => {
                        _ = s.switches.fetchAdd(1, .release);
                        s.probe.sample.?.cpu_ns += 1000 * std.time.ns_per_ms;
                    },
                    4, 5, 6 => s.probe.sample.?.cpu_ns += 40 * std.time.ns_per_ms,
                    else => s.returned.set(testing.io),
                }
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-switch-reset", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{ .probe = .{ .sample = .{ .state = .runnable, .cpu_ns = 0 } }, .switches = &switches, .returned = &watch.returned };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
    }

    // sdk_work set resets charged_ns and refreshes cpu_seen so SDK-work CPU time is not
    // charged to the next workflow stretch.
    {
        var switches: std.atomic.Value(u64) = .init(0);
        var sdk_work: std.atomic.Value(bool) = .init(false);
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            sdk_work: *std.atomic.Value(bool),
            returned: *Io.Event,
            fn onTick(ctx: *anyopaque, n: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                switch (n) {
                    0, 1, 2 => s.probe.sample.?.cpu_ns += 50 * std.time.ns_per_ms,
                    3 => {
                        s.sdk_work.store(true, .release);
                        s.probe.sample.?.cpu_ns += 1000 * std.time.ns_per_ms;
                    },
                    4 => s.sdk_work.store(false, .release),
                    5, 6, 7 => s.probe.sample.?.cpu_ns += 40 * std.time.ns_per_ms,
                    else => s.returned.set(testing.io),
                }
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-sdk-work-reset", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{ .probe = .{ .sample = .{ .state = .runnable, .cpu_ns = 0 } }, .sdk_work = &sdk_work, .returned = &watch.returned };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
    }

    // Watchdog stall during which SDK work began and ended (consuming 5x the limit of CPU):
    // the stalled sample is capped at tick_ns (limit / 4), so code that yields before 3 more
    // ticks is not abandoned, while code that stays stuck is abandoned on tick 4.
    for ([_]bool{ true, false }) |yields| {
        var switches: std.atomic.Value(u64) = .init(0);
        var sdk_work: std.atomic.Value(bool) = .init(false);
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            switches: *std.atomic.Value(u64),
            returned: *Io.Event,
            yields: bool,
            fn onTick(ctx: *anyopaque, n: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                switch (n) {
                    0 => s.probe.sample.?.cpu_ns += 1000 * std.time.ns_per_ms,
                    1, 2 => s.probe.sample.?.cpu_ns += 50 * std.time.ns_per_ms,
                    3 => if (s.yields) {
                        _ = s.switches.fetchAdd(1, .release);
                        s.returned.set(testing.io);
                    } else {
                        s.probe.sample.?.cpu_ns += 50 * std.time.ns_per_ms;
                    },
                    else => {},
                }
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = limit, .run_id = "run-stall-cap", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{ .probe = .{ .sample = .{ .state = .runnable, .cpu_ns = 0 } }, .switches = &switches, .returned = &watch.returned, .yields = yields };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expectEqual(!yields, watch.abandoned);
        try testing.expectEqual(@as(usize, if (yields) 0 else 1), sent.count());
        try testing.expectEqual(@as(u32, 4), DeadlockTest.TickIo.ticks);
    }

    // Large Io.Duration at maxInt(i96): saturating arithmetic never overflows; a blocked
    // thread saturates to maxInt(i96) on tick 5, while a runnable thread with small CPU
    // deltas does not overflow or abandon.
    const max_limit: Io.Duration = .fromNanoseconds(std.math.maxInt(i96));
    {
        var switches: std.atomic.Value(u64) = .init(0);
        var sdk_work: std.atomic.Value(bool) = .init(false);
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = max_limit, .run_id = "run-max-blocked", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var probe: DeadlockTest.ScriptedProbe = .{ .sample = .{ .state = .blocked, .cpu_ns = 0 } };
        watch.probe_hook = probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, null, null);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(watch.abandoned);
        try testing.expectEqual(1, sent.count());
        try testing.expectEqual(@as(u32, 5), DeadlockTest.TickIo.ticks);
    }
    {
        var switches: std.atomic.Value(u64) = .init(0);
        var sdk_work: std.atomic.Value(bool) = .init(false);
        const State = struct {
            probe: DeadlockTest.ScriptedProbe,
            returned: *Io.Event,
            fn onTick(ctx: *anyopaque, n: u32) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                if (n < 8) {
                    s.probe.sample.?.cpu_ns += 1000;
                } else {
                    s.returned.set(testing.io);
                }
            }
        };
        var sent: DeadlockTest.Sent = .{};
        defer sent.deinit();
        var watch: WorkflowRunner.Watch = .{ .r = &runner, .io = undefined, .limit = max_limit, .run_id = "run-max-runnable", .switches = &switches, .sdk_work = &sdk_work, .sender = sent.sender() };
        var state: State = .{ .probe = .{ .sample = .{ .state = .runnable, .cpu_ns = 0 } }, .returned = &watch.returned };
        watch.probe_hook = state.probe.hook();
        watch.io = DeadlockTest.TickIo.io(testing.io, &state, State.onTick);
        WorkflowRunner.Watch.run(&watch);
        try testing.expect(!watch.abandoned);
        try testing.expectEqual(0, sent.count());
    }
}

test "deadlock watchdog parses Linux proc stat records and Darwin thread basic info states" {
    const TP = WorkflowRunner.Watch.ThreadProbe;
    try testing.expectEqual(TP.State.runnable, TP.parseLinuxStat("1234 (worker) R 1 2 3\n").?);
    try testing.expectEqual(TP.State.blocked, TP.parseLinuxStat("1234 (worker) S 1 2 3\n").?);
    try testing.expectEqual(TP.State.blocked, TP.parseLinuxStat("1234 (worker) D 1 2 3\n").?);
    try testing.expectEqual(TP.State.stopped, TP.parseLinuxStat("1234 (worker) T 1 2 3\n").?);
    try testing.expectEqual(TP.State.stopped, TP.parseLinuxStat("1234 (worker) t 1 2 3\n").?);
    // Thread comm containing spaces, parentheses, and a newline.
    try testing.expectEqual(TP.State.runnable, TP.parseLinuxStat("42 (a (b) ) c\n) R 1 2 3\n").?);
    try testing.expectEqual(@as(?TP.State, null), TP.parseLinuxStat("1234 (worker) Z 1 2 3\n"));
    try testing.expectEqual(@as(?TP.State, null), TP.parseLinuxStat("1234 (worker) I 1 2 3\n"));
    try testing.expectEqual(@as(?TP.State, null), TP.parseLinuxStat("1234 (worker)"));
    try testing.expectEqual(@as(?TP.State, null), TP.parseLinuxStat("1234 (worker) "));
    try testing.expectEqual(@as(?TP.State, null), TP.parseLinuxStat("1234 (worker)R 1"));
    try testing.expectEqual(@as(?TP.State, null), TP.parseLinuxStat(""));

    // suspend_count > 0 must take precedence over run_state.
    try testing.expectEqual(TP.State.stopped, TP.classifyDarwinState(1, 3).?);
    try testing.expectEqual(TP.State.stopped, TP.classifyDarwinState(2, 1).?);
    try testing.expectEqual(TP.State.stopped, TP.classifyDarwinState(1, 4).?);
    try testing.expectEqual(TP.State.runnable, TP.classifyDarwinState(0, 1).?);
    try testing.expectEqual(TP.State.stopped, TP.classifyDarwinState(0, 2).?);
    try testing.expectEqual(TP.State.blocked, TP.classifyDarwinState(0, 3).?);
    try testing.expectEqual(TP.State.blocked, TP.classifyDarwinState(0, 4).?);
    try testing.expectEqual(TP.State.stopped, TP.classifyDarwinState(0, 5).?);
    try testing.expectEqual(@as(?TP.State, null), TP.classifyDarwinState(0, 0));
    try testing.expectEqual(@as(?TP.State, null), TP.classifyDarwinState(0, 6));
}

test "deadlock watchdog OS thread probe observes live spinning and blocked threads" {
    if (comptime builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const TP = WorkflowRunner.Watch.ThreadProbe;

    // Live spinning OS thread: probe observes runnable state and advancing cumulative CPU time.
    {
        const Spinner = struct {
            probe: TP = .{},
            ready: Io.Event = .unset,
            stop: std.atomic.Value(bool) = .init(false),
            fn run(s: *@This()) void {
                s.probe = TP.current();
                s.ready.set(testing.io);
                var acc: u64 = 0;
                while (!s.stop.load(.acquire)) {
                    acc +%= 1;
                    std.mem.doNotOptimizeAway(&acc);
                }
            }
        };
        var spinner: Spinner = .{};
        const thread = try std.Thread.spawn(.{}, Spinner.run, .{&spinner});
        defer {
            spinner.stop.store(true, .release);
            thread.join();
        }
        try spinner.ready.wait(testing.io);

        const first = spinner.probe.probe() orelse return error.TestUnexpectedResult;
        var saw_runnable = first.state == .runnable;
        var saw_cpu_advance = false;
        const guard = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(10), .clock = .awake });
        while (!saw_runnable or !saw_cpu_advance) {
            if (guard.durationFromNow(testing.io).raw.nanoseconds <= 0) return error.TestUnexpectedResult;
            const s = spinner.probe.probe() orelse return error.TestUnexpectedResult;
            if (s.state == .runnable) saw_runnable = true;
            if (s.cpu_ns > first.cpu_ns) saw_cpu_advance = true;
            std.Thread.yield() catch {};
        }
        try testing.expect(saw_runnable);
        try testing.expect(saw_cpu_advance);
    }

    // Live blocked OS thread waiting on Io.Event: probe observes blocked state.
    {
        const Blocker = struct {
            probe: TP = .{},
            ready: Io.Event = .unset,
            release: Io.Event = .unset,
            fn run(b: *@This()) void {
                b.probe = TP.current();
                b.ready.set(testing.io);
                b.release.waitUncancelable(testing.io);
            }
        };
        var blocker: Blocker = .{};
        const thread = try std.Thread.spawn(.{}, Blocker.run, .{&blocker});
        defer {
            blocker.release.set(testing.io);
            thread.join();
        }
        try blocker.ready.wait(testing.io);

        var saw_blocked = false;
        const guard = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(10), .clock = .awake });
        while (!saw_blocked) {
            if (guard.durationFromNow(testing.io).raw.nanoseconds <= 0) return error.TestUnexpectedResult;
            const s = blocker.probe.probe() orelse return error.TestUnexpectedResult;
            if (s.state == .blocked) {
                saw_blocked = true;
                break;
            }
            std.Thread.yield() catch {};
        }
        try testing.expect(saw_blocked);
    }
}

test "workflow code that returns to the scheduler between steps runs past the deadlock limit in total" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, DeadlockTest.Steps.workflow_name, DeadlockTest.Steps.registered);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    runner.deadlock_timeout = .fromMilliseconds(200);
    defer runner.deinit();
    var sent: DeadlockTest.Sent = .{};
    defer sent.deinit();

    // Ten 30 ms steps: 300 ms in all, none near the limit.
    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "DeadlockSteps", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    init.arguments = try converter.toPayloads(a, .{ @as(u32, 10), @as(u32, 30) });
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;
    const response = runner.respond(try ParallelTest.encode(a, act), a, testing.io, &buf, sent.sender());
    try testing.expect(response == .completion);
    const completion = try ParallelTest.decodeCompletion(a, response.completion.bytes);
    const result = completion.status.?.successful.commands.items[0].variant.?.complete_workflow_execution.result.?;
    try testing.expectEqualStrings("\"stepped\"", result.data);
    try testing.expectEqual(0, sent.count());
}

test "time payload codecs spend decoding an activation and encoding its completion doesn't count toward the deadlock limit" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var slow: DeadlockTest.SlowCodec = .{ .delay = .fromMilliseconds(150) };
    const codecs = [_]converter.PayloadCodec{slow.codec()};
    var workflows: std.StringHashMapUnmanaged(workflow.Registered) = .empty;
    defer workflows.deinit(testing.allocator);
    try workflows.put(testing.allocator, CodecContextTest.Echo.workflow_name, CodecContextTest.Echo.registered);
    var sink: RecordingSink = .{};
    defer sink.deinit();
    var runner = ParallelTest.runner(&workflows, sink.sink());
    runner.codecs = &codecs;
    runner.deadlock_timeout = .fromMilliseconds(50);
    defer runner.deinit();
    var sent: DeadlockTest.Sent = .{};
    defer sent.deinit();

    var init: act_pb.InitializeWorkflow = .{ .workflow_type = "Echo", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    init.arguments = try converter.toPayloads(a, .{@as([]const u8, "hi")});
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    var buf: [WorkflowRunner.fallback_buffer_size]u8 = undefined;
    const response = runner.respond(try ParallelTest.encode(a, act), a, testing.io, &buf, sent.sender());
    try testing.expect(response == .completion);
    const completion = try ParallelTest.decodeCompletion(a, response.completion.bytes);
    const result = completion.status.?.successful.commands.items[0].variant.?.complete_workflow_execution.result.?;
    try testing.expectEqualStrings("\"hi\"", result.data);
    // Decoded and encoded, each call three times the limit.
    try testing.expect(slow.calls.load(.acquire) >= 2);
    try testing.expectEqual(0, sent.count());
}

test "a non-positive deadlock_detection_timeout is rejected; null turns detection off" {
    const all: Worker.Registered = .{ .workflows = true, .activities = true, .nexus = false };
    try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, .{ .deadlock_detection_timeout = .zero }, "q", all));
    try testing.expectError(error.InvalidOptions, Worker.checkOptions(.{}, .{ .deadlock_detection_timeout = .fromMilliseconds(-1) }, "q", all));
    try Worker.checkOptions(.{}, .{ .deadlock_detection_timeout = null }, "q", all);
    try Worker.checkOptions(.{}, .{ .deadlock_detection_timeout = .fromNanoseconds(1) }, "q", all);
    const defaults: Options = .{};
    try testing.expectEqual(Io.Duration.fromSeconds(2), defaults.deadlock_detection_timeout.?);
}

test "a worker fails the workflow task of code that spins past the deadlock limit, and the workflow completes on a later attempt" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    // The core's warnings about the failed task go here, not to std.log.
    var client_sink: RecordingSink = .{};
    defer client_sink.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target, .logger = client_sink.sink() });
    defer client.close();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]?Io.Duration{ .fromMilliseconds(200), null }, [_][]const u8{ "deadlock-on", "deadlock-off" }) |limit, queue| {
        var sink: RecordingSink = .{};
        defer sink.deinit();
        var w = try Worker.init(testing.allocator, testing.io, &client, queue, .{ .deadlock_detection_timeout = limit, .logger = sink.sink() });
        defer w.deinit();
        try w.registerWorkflow(DeadlockTest.SpinOnce);
        // With detection on, the stuck code ends once the watchdog has abandoned its run;
        // without, no watchdog runs and it spins for a fixed time.
        DeadlockTest.abandon_sink = if (limit == null) null else &sink;
        DeadlockTest.abandon_record = try DeadlockTest.expectedMessage(a, "DeadlockSpinOnce", "200ms");
        DeadlockTest.gave_up.store(false, .release);
        defer DeadlockTest.abandon_sink = null;
        DeadlockTest.spun.store(false, .release);
        var running = try testing.io.concurrent(HelloTest.runWorker, .{&w});
        defer {
            w.stop();
            running.await(testing.io) catch {};
        }

        var run = try client.executeWorkflow(DeadlockTest.SpinOnce, .{ .id = queue, .task_queue = queue }, .{});
        defer run.deinit();
        try testing.expectEqualStrings("done", try run.get(a));
        try testing.expect(DeadlockTest.spun.load(.acquire));
        try testing.expect(!DeadlockTest.gave_up.load(.acquire));
        const failures = try DeadlockTest.taskFailures(a, &client, queue, run.run_id);
        if (limit == null) {
            try testing.expectEqual(0, failures.len);
            try testing.expectEqual(0, sink.count(try DeadlockTest.expectedMessage(a, "DeadlockSpinOnce", "200ms"), &.{}));
        } else {
            const message = try DeadlockTest.expectedMessage(a, "DeadlockSpinOnce", "200ms");
            try testing.expectEqual(1, failures.len);
            try testing.expectEqualStrings(message, failures[0]);
            try testing.expectEqual(1, sink.countAt(.err, message, &.{
                .{ .key = "workflow_id", .value = queue },
                .{ .key = "run_id", .value = run.run_id },
            }));
        }
    }
}

// Nondeterminism as a workflow failure: a run whose code changed after its first task fails
// as a workflow with the worker's or the definition's option set, and fails only its task
// without either.
const NondeterminismPolicy = struct {
    /// False: the code waits on a timer; true: it schedules an activity instead, which the
    /// timer in the history doesn't match. Test-only global state.
    var drifted: std.atomic.Value(bool) = .init(false);

    fn drift(ctx: *workflow.Context) ![]const u8 {
        if (!drifted.load(.acquire)) {
            try ctx.io().sleep(.fromSeconds(3600), .awake);
        } else {
            _ = try ctx.executeActivity(HelloTest.Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"drift"}).get();
        }
        return "done";
    }
    const Plain = workflow.Def("NondeterminismPlain", drift);
    const Listed = workflow.DefWithOptions("NondeterminismListed", drift, .{ .nondeterminism_fails_workflow = true });

    /// Waits for the run's history to record a workflow task that failed for nondeterminism.
    fn waitForTaskFailure(c: *client_mod.Client, id: []const u8, run_id: []const u8) !void {
        const deadline = Io.Clock.Timestamp.fromNow(testing.io, .{ .raw = .fromSeconds(30), .clock = .awake });
        while (true) {
            var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
            defer scratch.deinit();
            const history = try c.fetchHistory(scratch.allocator(), id, run_id);
            for (history.events.items) |event| switch (event.attributes orelse continue) {
                .workflow_task_failed_event_attributes => |f| if (f.cause == .WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR) return,
                .workflow_execution_failed_event_attributes => return error.TestUnexpectedResult,
                else => {},
            };
            if (deadline.durationFromNow(testing.io).raw.nanoseconds <= 0) return error.Timeout;
            try testing.io.sleep(.fromMilliseconds(20), .awake);
        }
    }

    fn expectWorkflowFailed(run: anytype) !void {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        try testing.expectError(error.WorkflowFailed, run.get(arena.allocator()));
        const f = run.failure() orelse return error.TestExpectedFailure;
        try testing.expect(std.mem.find(u8, f.message, "ondeterminism") != null);
    }
};

test "nondeterminism fails the workflow with the worker's or the definition's option, and only the task without" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    // The core's warnings about the failing task go here, not to std.log.
    var client_sink: RecordingSink = .{};
    defer client_sink.deinit();
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target, .logger = client_sink.sink() });
    defer client.close();
    var sink: RecordingSink = .{};
    defer sink.deinit();
    NondeterminismPolicy.drifted.store(false, .release);

    // No cache: the signal's task replays each run from its history with the changed code.
    var plain_worker = try Worker.init(testing.allocator, testing.io, &client, "nd-definition", .{ .max_cached_workflows = 0, .logger = sink.sink() });
    defer plain_worker.deinit();
    try plain_worker.registerWorkflow(NondeterminismPolicy.Plain);
    try plain_worker.registerWorkflow(NondeterminismPolicy.Listed);
    {
        const types = try plain_worker.nondeterminismFailTypes();
        defer testing.allocator.free(types);
        try testing.expectEqual(@as(usize, 1), types.len);
        try testing.expectEqualStrings("NondeterminismListed", types[0]);
    }
    var all_worker = try Worker.init(testing.allocator, testing.io, &client, "nd-worker", .{ .max_cached_workflows = 0, .nondeterminism_fails_workflow = true, .logger = sink.sink() });
    defer all_worker.deinit();
    try all_worker.registerWorkflow(NondeterminismPolicy.Plain);
    var running_plain = try testing.io.concurrent(HelloTest.runWorker, .{&plain_worker});
    defer {
        plain_worker.stop();
        running_plain.await(testing.io) catch {};
    }
    var running_all = try testing.io.concurrent(HelloTest.runWorker, .{&all_worker});
    defer {
        all_worker.stop();
        running_all.await(testing.io) catch {};
    }

    var plain = try client.executeWorkflow(NondeterminismPolicy.Plain, .{ .id = "nd-plain", .task_queue = "nd-definition" }, .{});
    defer plain.deinit();
    defer client.terminateWorkflow("nd-plain", plain.run_id, "test done") catch {};
    // A run whose task kept failing would time out instead of failing, ending the test.
    var listed = try client.executeWorkflow(NondeterminismPolicy.Listed, .{ .id = "nd-listed", .task_queue = "nd-definition", .execution_timeout = .fromSeconds(60) }, .{});
    defer listed.deinit();
    var by_worker = try client.executeWorkflow(NondeterminismPolicy.Plain, .{ .id = "nd-by-worker", .task_queue = "nd-worker", .execution_timeout = .fromSeconds(60) }, .{});
    defer by_worker.deinit();
    for ([_]*const client_mod.WorkflowRun([]const u8){ &plain, &listed, &by_worker }) |run| try CacheTest.waitForTimer(&client, run.id, run.run_id);

    NondeterminismPolicy.drifted.store(true, .release);
    for ([_]*const client_mod.WorkflowRun([]const u8){ &plain, &listed, &by_worker }) |run| try client.signalWorkflow(CacheTest.Release, run.id, run.run_id, .{});
    try NondeterminismPolicy.expectWorkflowFailed(&listed);
    try NondeterminismPolicy.expectWorkflowFailed(&by_worker);
    try NondeterminismPolicy.waitForTaskFailure(&client, "nd-plain", plain.run_id);
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    try testing.expect((try client.describeWorkflow(scratch.allocator(), "nd-plain", plain.run_id)).status == .running);
}

test {
    _ = io_tasks;
}

test "io_tasks.resultFits refuses results aligned above 8 and accepts the worker's own" {
    try testing.expect(!io_tasks.resultFits(Io.Duration));
    try testing.expect(!io_tasks.resultFits(failure_mod.Application));
    try testing.expect(!io_tasks.resultFits(@Vector(4, u32)));
    try testing.expect(!io_tasks.resultFits(NexusOutcome));
    // An activity's outcome, as `callActivity` returns it, and a worker run's.
    try testing.expect(io_tasks.resultFits(@typeInfo(@TypeOf(callActivity)).@"fn".return_type.?));
    try testing.expect(io_tasks.resultFits(Worker.RunError!void));
}

/// Hands out every allocation aligned to 8 or less at an address that is 8 mod 16, as a
/// general-purpose allocator may, with canary bytes after the requested length that `free`
/// checks. Thread-safe as its child is.
const OffsetCanaryAllocator = struct {
    child: Allocator,
    overruns: std.atomic.Value(u32) = .init(0),

    const canary_len = 16;
    const canary_byte = 0xa5;

    fn allocator(self: *OffsetCanaryAllocator) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = Allocator.noResize, .remap = Allocator.noRemap, .free = free } };
    }

    fn lead(alignment: std.mem.Alignment) usize {
        return if (alignment.toByteUnits() <= 8) 8 else 0;
    }

    fn outer(alignment: std.mem.Alignment) std.mem.Alignment {
        return alignment.max(.@"16");
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *OffsetCanaryAllocator = @ptrCast(@alignCast(ctx));
        const pad = lead(alignment);
        const base = self.child.rawAlloc(pad + len + canary_len, outer(alignment), ret_addr) orelse return null;
        @memset(base[pad + len ..][0..canary_len], canary_byte);
        return base + pad;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *OffsetCanaryAllocator = @ptrCast(@alignCast(ctx));
        const pad = lead(alignment);
        const base = memory.ptr - pad;
        for (base[pad + memory.len ..][0..canary_len]) |b| {
            if (b != canary_byte) {
                _ = self.overruns.fetchAdd(1, .monotonic);
                break;
            }
        }
        self.child.rawFree(base[0 .. pad + memory.len + canary_len], outer(alignment), ret_addr);
    }
};

test "ActivityEnvironment returns 16-aligned activity results without overrunning a Threaded future" {
    const Fixtures = struct {
        fn none(_: *activity.Context) Io.Duration {
            return .fromNanoseconds(-1);
        }
        fn one(_: *activity.Context, x: u64) Io.Duration {
            return .fromNanoseconds(-@as(i96, x));
        }
        const None = activity.Def("AlignedNone", none);
        const One = activity.Def("AlignedOne", one);
    };
    comptime std.debug.assert(@alignOf(Io.Duration) > 8);
    var checking: OffsetCanaryAllocator = .{ .child = testing.allocator };
    var threaded: Io.Threaded = .init(checking.allocator(), .{ .environ = testing.environ });
    defer threaded.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var env: @import("testing.zig").ActivityEnvironment = .init(threaded.io());
    // The two argument tuples differ by 8 bytes, so one of the two futures starts 8 mod 16
    // from where its result would need to be, whatever `@sizeOf` the future has.
    try testing.expectEqual(@as(i96, -1), (try env.executeActivity(Fixtures.None, .{}, arena.allocator())).toNanoseconds());
    try testing.expectEqual(@as(i96, -2), (try env.executeActivity(Fixtures.One, .{2}, arena.allocator())).toNanoseconds());
    try testing.expectEqual(@as(u32, 0), checking.overruns.load(.monotonic));
}

/// An Io that, at the first `concurrent` call made once the run's activity runner is
/// published, records whether the runner already counts the worker as stopping.
const PublishedRunnerTest = struct {
    var inner: Io = undefined;
    var vtable: Io.VTable = undefined;
    var worker: ?*Worker = null;
    /// 0 until recorded, then 1 (not stopping) or 2 (stopping).
    var seen: std.atomic.Value(u8) = .init(0);

    fn io(base: Io) Io {
        inner = base;
        seen.store(0, .release);
        vtable = base.vtable.*;
        vtable.concurrent = concurrent;
        return .{ .userdata = base.userdata, .vtable = &vtable };
    }

    fn concurrent(
        userdata: ?*anyopaque,
        result_len: usize,
        result_alignment: std.mem.Alignment,
        context: []const u8,
        context_alignment: std.mem.Alignment,
        start: *const fn (context: *const anyopaque, result: *anyopaque) void,
    ) Io.ConcurrentError!*Io.AnyFuture {
        if (worker) |w| if (seen.load(.acquire) == 0) {
            w.stop_mutex.lockUncancelable(inner);
            defer w.stop_mutex.unlock(inner);
            if (w.activity_runner) |r| {
                r.running.mutex.lockUncancelable(inner);
                defer r.running.mutex.unlock(inner);
                seen.store(if (r.running.stopping) 2 else 1, .release);
            }
        };
        return inner.vtable.concurrent(userdata, result_len, result_alignment, context, context_alignment, start);
    }
};

test "a stop that came before the run's activity runner existed reaches the runner when it is published" {
    const rt = try bridge.Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try bridge.EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    var client = try client_mod.Client.connect(testing.allocator, testing.io, .{ .host_port = server.target });
    defer client.close();

    var w = try Worker.init(testing.allocator, PublishedRunnerTest.io(testing.io), &client, "stop-before-runner", .{});
    defer w.deinit();
    try w.registerWorkflow(HelloTest.Hello);
    try w.registerActivity(HelloTest.Greet);
    PublishedRunnerTest.worker = &w;
    defer PublishedRunnerTest.worker = null;
    // Stopped before `run`: the run builds its runner already stopping, and polls only to
    // shut its cores down.
    w.stop();
    try w.run();
    try testing.expectEqual(2, PublishedRunnerTest.seen.load(.acquire));
}

test "receiveNexusTask wires client failure_converter into context for on-complete handler" {
    const Converter = struct {
        from_calls: usize = 0,

        fn converterInterface(self: *@This()) converter.FailureConverter {
            return .{ .ptr = self, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
        }
        fn toFailure(_: *anyopaque, _: Allocator, _: *const converter.Context, _: ?anyerror, f: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            return f;
        }
        fn fromFailure(ptr: *anyopaque, arena: Allocator, _: *const converter.Context, f: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.from_calls += 1;
            var out = f;
            out.message = try arena.print("converted:{s}", .{f.message});
            return out;
        }
    };

    const OnDone = nexus.OperationDef("on-done", nexus.OnCompleteRequest([]const u8, void), nexus.OnCompleteResponse);
    const CallbackSvc = nexus.ServiceDef("cb-worker-svc", .{OnDone});
    const State = struct {
        seen_message: []const u8 = "",
        fn handle(s: *@This(), _: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, void)) !void {
            s.seen_message = req.result.failure.message;
        }
    };
    const CallbackHandler = nexus.ServiceHandler(CallbackSvc, .{nexus.OperationHandler(OnDone, State.handle)});

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const system_mod = @import("nexus/system.zig");
    const task: nexus_pb.NexusTask = .{
        .endpoint = "cb-ep",
        .variant = .{ .task = .{
            .task_token = "cb-token",
            .request = .{
                .variant = .{ .start_operation = .{
                    .service = "cb-worker-svc",
                    .operation = "on-done",
                    .payload = try system_mod.envelope(a, system_mod.OnCompleteRequest{
                        .result = .{ .failure = .{ .message = "downstream failed" } },
                    }),
                } },
            },
        } },
    };
    var encoded: Io.Writer.Allocating = .init(a);
    try task.encode(&encoded.writer, a);
    const raw_bytes = encoded.written();
    const ByteArray = @typeInfo(@FieldType(bridge.Worker.Polled, "array")).pointer.child;
    const raw_array: ByteArray = .{
        .data = raw_bytes.ptr,
        .size = raw_bytes.len,
        .cap = raw_bytes.len,
        .disable_free = true,
    };

    var fc: Converter = .{};
    var client = undefinedClient();
    var ns = "cb-ns".*;
    client.namespace = &ns;
    client.codecs = &.{};
    client.external_storage = null;
    client.failure_converter = fc.converterInterface();

    var w = try Worker.init(testing.allocator, testing.io, &client, "cb-tq", .{});
    defer w.deinit();
    var state: State = .{};
    try w.registerNexusServiceWith(CallbackHandler, &state);

    var running: RunningNexusRequests = .{};
    defer running.map.deinit(testing.allocator);

    const req = receiveNexusTask(&w, undefined, &running, .{ .array = &raw_array, .runtime = null }) orelse return error.TestUnexpectedResult;
    defer {
        req.arena.deinit();
        testing.allocator.destroy(req);
    }
    try testing.expect(req.ctx.failure_converter != null);
    try testing.expectEqual(@as(?*anyopaque, @ptrCast(&fc)), req.ctx.failure_converter.?.ptr);

    // Verify dispatching the OnComplete operation with the received context invokes the wired converter.
    req.ctx.arena = req.arena.allocator();
    const bound = try w.nexusOperation("cb-worker-svc", "on-done");
    const result = bound.start(&req.ctx, req.request.variant.?.start_operation.payload);
    try testing.expect(result == .succeeded);
    try testing.expectEqual(@as(usize, 1), fc.from_calls);
    try testing.expectEqualStrings("converted:downstream failed", state.seen_message);

    // Without a client failure_converter, req.ctx.failure_converter stays null.
    client.failure_converter = null;
    var running_null: RunningNexusRequests = .{};
    defer running_null.map.deinit(testing.allocator);
    const req_null = receiveNexusTask(&w, undefined, &running_null, .{ .array = &raw_array, .runtime = null }) orelse return error.TestUnexpectedResult;
    defer {
        req_null.arena.deinit();
        testing.allocator.destroy(req_null);
    }
    try testing.expectEqual(@as(?converter.FailureConverter, null), req_null.ctx.failure_converter);
}
