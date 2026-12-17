//! One cached workflow run: turns sdk-core activations into commands.
//!
//! The worker feeds each `WorkflowActivation` for the run to `activate`. Jobs are applied in
//! the order the core sends them (it orders them for determinism), then every coroutine runs
//! until it blocks, and the commands they produced become the activation's completion.
//!
//! The run's memory (workflow state, decoded arguments, results kept by futures, and the
//! coroutines' Task blocks) lives in an arena owned by the instance, reached through
//! `arena()`, which counts the bytes requested from it. `memoryUsed` adds the coroutine
//! stacks the run holds (in use or pooled) at the configured stack size. Both depend on what
//! the run did, so the same activations give the same figure on any worker and on replay,
//! except for allocations made only when not replaying: a side effect's encoded value (and
//! the argument list carrying it), from `sideEffect` or from a `mutableSideEffect` call whose
//! value changed, is counted where it first ran, and not when replayed. With
//! `Options.memory_limit` set, `activate` compares the figure with the limit once all
//! coroutines have blocked in an activation that ran them, and fails the workflow task (not
//! the workflow) when the run is over it.
//!
//! When the core evicts the run, `destroy` tears it down in order: `teardown` marks the run
//! evicting (from then on `emit` drops every command, so nothing reaches the core), cancels
//! the root and handler coroutines, wakes waits that ignore cancellation, and runs the
//! scheduler so their defers run. Then the scheduler, the metrics handler, and the arena are
//! freed. A coroutine that still hasn't exited (it blocked with cancel protection on) keeps
//! its stack mapped and is reported; everything else is freed.

const Instance = @This();

const std = @import("std");
const proto = @import("../proto.zig");
const proto_time = @import("../proto_time.zig");
const converter = @import("../converter.zig");
const failure_mod = @import("../failure.zig");
const failure_internal = @import("../failure/internal.zig");
const log = @import("../log.zig");
const workflow = @import("../workflow.zig");
const client = @import("../client.zig");
const sa = @import("../search_attributes.zig");
const propagation = @import("../propagation.zig");
const interceptor = @import("../interceptor.zig");
const metrics_mod = @import("../metrics.zig");
const deployment = @import("../deployment.zig");
const Scheduler = @import("Scheduler.zig");
const WorkflowIo = @import("WorkflowIo.zig");
const call_sites = @import("call_sites.zig");
const system = @import("../nexus/system.zig");
const Allocator = std.mem.Allocator;

const act_pb = proto.coresdk.workflow_activation;
const cmd_pb = proto.coresdk.workflow_commands;
const done_pb = proto.coresdk.workflow_completion;
const result_pb = proto.coresdk.activity_result;
const common = proto.temporal.api.common.v1;
const sdk_pb = proto.temporal.api.sdk.v1;
const Failure = failure_mod.Failure;

/// Activity types starting with this belong to the SDK; workers refuse to register them.
pub const reserved_activity_prefix = "__temporal_";
/// The local activity that records a side effect's value by returning its input. Histories
/// name it in their markers, so it must never change.
pub const side_effect_activity_type = reserved_activity_prefix ++ "side_effect";
/// Starts the patch ID that marks a change of a mutable side effect's value
/// (`workflow.Context.mutableSideEffect`): the prefix, the caller's ID, ":", and the call's
/// number for that ID. Histories name it, so it must never change. The number stays last so
/// that `recordedVersion` never reads one of these as a version.
pub const mutable_side_effect_patch_prefix = reserved_activity_prefix ++ "mse:";

// Sessions (`workflow.Context.createSession`). Histories name these, so they must never change.
/// The activity that holds a session's slot on its host, from creation until the session
/// completes; it signals the workflow once the host has taken the session.
pub const session_create_activity_type = reserved_activity_prefix ++ "session_create";
/// The activity that frees a session's slot on its host when the workflow completes it.
pub const session_complete_activity_type = reserved_activity_prefix ++ "session_complete";
/// The signal the creation activity sends with `SessionOpened`.
pub const session_opened_signal = reserved_activity_prefix ++ "session_opened";
/// The header carrying the session ID of an activity run in a session.
pub const session_id_header = reserved_activity_prefix ++ "session_id";
/// Appended to a task queue to name the queue that session workers take new sessions from.
pub const session_queue_suffix = reserved_activity_prefix ++ "sessions";
/// The creation activity's argument.
pub const SessionCreateInput = struct { session_id: []const u8, heartbeat_interval_ms: i64 };
/// The opened signal's argument: the host's own task queue and its name.
pub const SessionOpened = struct { session_id: []const u8, task_queue: []const u8, host_name: []const u8 };

gpa: Allocator,
arena_state: std.heap.ArenaAllocator,
/// Live bytes requested through `arena()`: allocations add, frees subtract.
allocated: usize = 0,
/// See `Options.memory_limit`.
memory_limit: ?usize = null,
sched: Scheduler,
wio: WorkflowIo,
ctx: workflow.Context,
entry: workflow.Registered,
info: workflow.Info = undefined,
logger: log.Logger = .{},
/// The worker's handler until initialization, then one with the run's attributes that is
/// silent while replaying (unless `metrics_during_replay`), freed by `destroy`.
metrics: metrics_mod.Handler = .noop,
metrics_during_replay: bool = false,
now_ns: i96 = 0,
/// How many activations `activate` has begun, for telling whether memory a call borrowed for
/// the activation it was made in is still valid (see `ActivityState.activity_type`).
activations: u64 = 0,
replaying: bool = false,
/// The flags history recorded up to the current task, plus those this run used.
sdk_flags: std.EnumSet(SdkFlag) = .empty,
/// True while the run replays history or is being evicted (`teardown`): the logger workflow
/// code gets (`workflowLogger`) is silent then. `replaying` alone gates the SDK's own records
/// (`logger`), the metrics, and `Context.isReplaying`.
log_silenced: bool = false,
/// Commands produced during the current activation.
commands: std.ArrayList(cmd_pb.WorkflowCommand) = .empty,
/// For each command of `commands` whose header has fields the worker's codecs encode, the
/// names of those fields (`commandHeaderCodecFields`). Cleared with `commands`, so it never
/// holds more than one activation's. Arena memory.
command_codec_fields: std.ArrayList(CommandCodecFields) = .empty,
next_activity_seq: u32 = 1,
next_timer_seq: u32 = 1,
next_child_seq: u32 = 1,
/// Signals and cancellation requests to other workflows share one sequence space; the core
/// keys each kind separately, so their seqs never meet.
next_external_seq: u32 = 1,
next_nexus_seq: u32 = 1,
/// True while `executeNexusOperation` runs the outbound interceptors for
/// `Context.executeNexusOperationByName`, so `scheduleNexusOperation`'s warnings name the
/// function the workflow called.
nexus_by_name: bool = false,
activities: std.AutoHashMapUnmanaged(u32, *ActivityState) = .empty,
timers: std.AutoHashMapUnmanaged(u32, *WorkflowIo.Timer) = .empty,
/// The summary of the timer `sleep` is about to start; `hostStartTimer` sends it.
timer_summary: []const u8 = "",
/// The direct event groups of the timer `sleep` is about to start; `hostStartTimer` merges them.
timer_event_groups: []const workflow.EventGroup = &.{},
/// Child workflows that have not closed, by seq.
children: std.AutoHashMapUnmanaged(u32, *ChildState) = .empty,
/// The activities and children whose payloads the worker's codecs code with the call's own
/// context (`activityCodecContext`, `childCodecContext`), by seq: each from its command until
/// the core's last resolution for that seq. Kept apart from `activities` and `children`, which
/// the SDK may leave earlier (a child whose cancellation the server recorded resolves as
/// canceled, but the core still delivers its result).
activity_codecs: std.AutoHashMapUnmanaged(u32, *const ActivityState) = .empty,
child_codecs: std.AutoHashMapUnmanaged(u32, *const ChildState) = .empty,
/// Signals and cancellation requests to other workflows that the core has not resolved, by seq.
externals: std.AutoHashMapUnmanaged(u32, *ExternalState) = .empty,
/// Nexus operations the core has not resolved, by seq.
nexus_operations: std.AutoHashMapUnmanaged(u32, *NexusOperationState) = .empty,
/// The Nexus operations whose payloads the worker's codecs code with the operation's own
/// context (`nexusCodecContext`), by seq: each from its schedule command for the rest of the
/// run. Unlike `child_codecs`, no resolution ends an entry: the core resolves an operation
/// canceled before it started (`abandon`, `try_cancel`) at once, and still delivers its
/// start and its result, with the handler's payloads, if it ends later. Seqs are never
/// reused, and the states are arena memory. Operations on the system endpoint are not listed.
nexus_codecs: std.AutoHashMapUnmanaged(u32, *const NexusOperationState) = .empty,
/// For a run a Nexus handler started, whose start carries the caller's propagated context:
/// the context its result and failure are converted and coded with (`resultCodecContext`).
/// Null otherwise. Arena memory.
result_context: ?*const converter.Context = null,
/// For each `update_response` among `commands` that is coded with an update's own context,
/// that context (`updateResponseCodecContext`). Cleared with `commands`. Arena memory.
update_response_contexts: std.ArrayList(UpdateResponseContext) = .empty,
/// Local activities waiting on a workflow timer before their next attempt, by timer seq.
backoffs: std.AutoHashMapUnmanaged(u32, *ActivityState) = .empty,
/// Coroutines blocked in `awaitCondition`, in the order they started waiting.
conditions: std.ArrayList(*Condition) = .empty,
/// Every session the run created, in creation order, for the opened signal to find. Arena
/// memory.
sessions: std.ArrayList(*workflow.Session) = .empty,
args: []const converter.Payload = &.{},
/// The start header (InitializeWorkflow's headers), sorted by name. Arena memory.
header: converter.Header = .{},
/// `header` and `propagated` came from `Options.start_header` in `create`, so `initialize`
/// neither replaces nor extracts them again.
header_from_options: bool = false,
propagators: []const propagation.ContextPropagator = &.{},
/// What the propagators extracted from `header`, injected again into outgoing commands.
/// Arena memory.
propagated: propagation.Values = .empty,
/// The run's converter context (`workflow.Context.converterContext`): the namespace, and from
/// `initialize` the workflow ID and type, with `values` pointing at `propagated`.
converter_context: converter.Context = .{},
/// Activity and workflow type names the run's converter contexts name, each copied into the
/// arena once (see `intern`). Arena memory.
type_names: std.StringHashMapUnmanaged(void) = .empty,
interceptors: []const interceptor.Worker = &.{},
/// The run's interceptors, from `interceptors` at initialization. Arena memory.
inbound: []const interceptor.WorkflowInbound = &.{},
outbound: []const interceptor.WorkflowOutbound = &.{},
last_completion_result: ?converter.Payload = null,
/// The failure the previous run of a retried or cron workflow ended with. Arena memory.
previous_run_failure: ?*const Failure = null,
/// The memo as the workflow sees it: the start memo with this run's upserts applied, sorted
/// by name so its order doesn't depend on the wire order of the start memo's map. Each upsert
/// replaces the slice, so a slice handed out earlier keeps its contents. Arena memory.
memo: []const converter.Field = &.{},
/// The run's current details, as last set with `setCurrentDetails`. Owned by `gpa`, not the
/// arena: each set replaces the allocation, so updating it in a loop doesn't grow the run.
current_details: []u8 = &.{},
/// The search attributes as the workflow sees them: the start values with this run's upserts
/// applied, sorted by name. Each upsert replaces the view's slice, so a view handed out
/// earlier keeps its contents. Arena memory.
search_attributes: sa.View = .{},
task_queue: []const u8 = "",
namespace: []const u8 = "",
root: ?*WorkflowIo.Task = null,
root_outcome: ?RootOutcome = null,
/// The signal handler whose error failed the workflow, if one did; its failure details
/// describe the workflow's failure. Arena memory.
failed_handler: ?*HandlerRun = null,
/// The return addresses of the error the workflow function returned, for the stack trace of
/// the failure built from it. Arena memory; empty without error return tracing.
root_trace: []const usize = &.{},
/// See `Options.failure_stack_traces`.
failure_stack_traces: bool = true,
/// The most bytes of text the `__stack_trace` answer holds. Tests lower it.
stack_trace_limit: usize = max_stack_trace_bytes,
/// See `Options.task_failure_errors`. Borrowed.
task_failure_errors: []const anyerror = &.{},
/// See `Options.failure_converter`. Borrowed.
failure_converter: ?converter.FailureConverter = null,
/// Update rejections built in a handler coroutine from a returned error, finished once the
/// coroutines have run: their stack trace is filled in then, because reading debug info to
/// symbolize a trace can take more stack than a coroutine has, and the failure converter
/// runs after it. Listed only when there is a trace to fill in or a converter to run. Arena
/// memory.
update_traces: std.ArrayList(UpdateTrace) = .empty,
finished: bool = false,
/// Set by `destroy`: waits that ignore workflow cancellation (an activity's cancellation
/// completing) end with error.Canceled instead, so every coroutine can exit.
evicting: bool = false,
/// Set when an activation must fail the workflow task (it is retried) instead of producing
/// commands, for example on an unsupported job.
task_failure: ?[]const u8 = null,
/// The application failure type of `task_failure`.
task_failure_type: []const u8 = "UnsupportedJob",
/// The failure the most recent failed future `get` recorded in any coroutine outside a
/// read-only section: what a returned error carries when the coroutine returning it didn't
/// await the future itself (`failureFor`). A successful `get` leaves it; a side effect that
/// fails without a failure of its own (`setLastFailure(null)`) clears it. Arena memory.
recent_failure: ?*const Failure = null,
/// Whether `failCoroutineStart` has logged `wio.start_failure`, which it does once per run.
logged_start_failure: bool = false,
/// Query handlers by query type, in registration order (the order an unknown query's failure
/// lists them in). Arena memory; they outlive the workflow function.
queries: std.array_hash_map.String(QueryHandler) = .empty,
/// Answers queries with no handler registered for their type, if set. Arena memory.
dynamic_query_handler: ?DynamicQueryHandler = null,
/// Signal handlers by signal name, in registration order. Arena memory.
signal_handlers: std.array_hash_map.String(SignalHandler) = .empty,
/// Handles signals with no handler registered for their name, if set. Arena memory.
dynamic_signal_handler: ?SignalHandler = null,
/// Signals that arrived before a handler for their name (or a dynamic handler), in arrival
/// order. Arena memory.
buffered_signals: std.ArrayList(*const Signal) = .empty,
/// Every signal channel the run created, in creation order, for `unhandledSignalNames`.
/// Arena memory.
signal_channels: std.ArrayList(*SignalChannel) = .empty,
/// How many signals have been delivered: the next one's `Signal.arrival`.
signals_delivered: u64 = 0,
/// Update handlers by update name, in registration order (the order an unregistered update's
/// rejection lists them in). Arena memory.
update_handlers: std.array_hash_map.String(UpdateHandler) = .empty,
/// Handles updates with no handler registered for their name, if set. Arena memory.
dynamic_update_handler: ?UpdateHandler = null,
/// Updates delivered before a handler for their name (or a dynamic handler), in arrival order. Whatever is still here
/// once the activation's coroutines have all blocked is rejected. Arena memory.
buffered_updates: std.ArrayList(*const Update) = .empty,
/// Set when the current activation accepted an update.
accepted_update: bool = false,
/// Signal and update handler coroutines that have not returned, in start order. Each removes
/// itself when its handler returns; `destroy` cancels the rest.
handlers: std.ArrayList(*HandlerRun) = .empty,
/// A struct workflow's state (`W`), from `workflow.Registered.init_run`. Arena memory.
run_state: ?*anyopaque = null,
/// Set from a struct workflow's initialization until its `run` is called: handler runs go to
/// `held_handlers` instead of starting, so none runs before `run` or for a run whose
/// arguments didn't decode.
holding_handlers: bool = false,
/// Signal and update handler runs waiting for `releaseHandlers`, in arrival order. Arena memory.
held_handlers: std.ArrayList(*HandlerRun) = .empty,
/// The latest `requestContinueAsNew`, sent if the workflow function returns
/// error.ContinueAsNew. Arena memory.
continue_as_new: ?cmd_pb.ContinueAsNewWorkflowExecution = null,
/// The header fields of `continue_as_new` the worker's codecs encode, sorted. Arena memory.
continue_as_new_codec_fields: []const []const u8 = &.{},
/// The event-group markers active when `recordContinueAsNew` ran (captured before `defer`
/// blocks unwind). Arena memory.
continue_as_new_event_groups: []const sdk_pb.EventGroupMarker = &.{},
/// Next scope ID assigned by `enterEventGroups`; 0 is reserved for implicit handler roots.
next_event_group_scope_id: u64 = 1,
/// From the latest activation that wasn't query-only.
history_length: u32 = 0,
history_size_bytes: u64 = 0,
continue_as_new_suggested: bool = false,
/// Whether the server reported that the Worker Deployment Version this run's tasks are routed
/// to has changed since the run's version was set, from the latest activation that wasn't
/// query-only.
target_worker_deployment_version_changed: bool = false,
/// Whether a workflow task of this run has completed before the current one, from the latest
/// activation that wasn't query-only: the core reports the SDK version recorded in the run's
/// earliest WorkflowTaskCompleted event (`last_sdk_version`), which the first completion writes
/// when the server stores SDK metadata. A run rebuilt from history after a first task that
/// sent no commands runs its workflow function with `replaying` false, so tracing reads this
/// to tell that run from a new one. False on a server without SDK metadata.
task_completed_before: bool = false,
/// Patch IDs the core reported in history (NotifyHasPatch), in arrival order so that
/// `getVersion` scans them deterministically. Arena memory.
notified_patches: std.array_hash_map.String(void) = .empty,
/// What the run's first `patch` call returned for each patch ID; later calls return the same.
/// Arena memory.
patches: std.StringHashMapUnmanaged(bool) = .empty,
/// What the run's first `getVersion` call returned for each change ID. Arena memory.
versions: std.StringHashMapUnmanaged(i32) = .empty,
/// The state of each mutable side effect (`workflow.Context.mutableSideEffect`) by its ID.
/// Arena memory, keys included.
mutable_side_effects: std.StringHashMapUnmanaged(MutableSideEffect) = .empty,
/// The workflow-local variables the run has set (`workflow.LocalVar`), in the order first
/// set, scanned linearly. Arena memory, names and values included.
local_values: std.ArrayList(LocalValue) = .empty,
/// The coroutine running a side-effect function now (`func` of `workflow.Context.sideEffect`,
/// `func` or `eql` of `mutableSideEffect`), if one is; see `beginSideEffect`.
side_effect: ?SideEffectMarker = null,
/// Sent with each successful completion when `send_versioning_behavior`; starts as the
/// registered workflow's.
versioning_behavior: workflow.VersioningBehavior = .unspecified,
send_versioning_behavior: bool = false,
/// The deployment version of the latest activation that wasn't query-only. Arena memory,
/// copied again only when it changes.
deployment_version: ?deployment.Version = null,

/// A type-erased query handler: decodes `args` into `out`, calls the handler with `context`,
/// and encodes its result into `out`, converting with `conv` (the run's converter context).
/// Runs on the worker thread, outside any coroutine.
pub const QueryHandler = struct {
    context: *const anyopaque,
    call: *const fn (context: *const anyopaque, out: Allocator, conv: *const converter.Context, args: []const converter.Payload) anyerror!converter.Payload,
    /// Shown in the answer to `workflow_metadata_query`. Arena memory, or a literal.
    description: []const u8 = "",
};

/// A type-erased dynamic query handler: like `QueryHandler`, but `call` also gets the query
/// type, and `args` stay encoded for the handler to decode.
pub const DynamicQueryHandler = struct {
    context: *const anyopaque,
    call: *const fn (context: *const anyopaque, out: Allocator, conv: *const converter.Context, name: []const u8, args: []const converter.Payload) anyerror!converter.Payload,
};

/// A type-erased signal handler. `decode` turns a signal's name and payloads (both arena
/// memory of the run) into the handler's arguments, allocated in `out`, converting with
/// `conv` (the run's converter context, valid for the run); `call` runs the handler with
/// `context` and those arguments, inside the signal's coroutine.
pub const SignalHandler = struct {
    context: *const anyopaque,
    decode: SignalDecode,
    call: *const fn (context: *const anyopaque, args: *const anyopaque) anyerror!void,
    unfinished_policy: workflow.HandlerUnfinishedPolicy = .warn_and_abandon,
    /// Shown in the answer to `workflow_metadata_query`. Arena memory, or a literal.
    description: []const u8 = "",
};

/// A type-erased update handler. `decode` turns an update's name and payloads into the
/// handler's argument tuple, allocated in `out`; `validate` (if set) runs the validator with
/// `context` and those arguments, outside any coroutine; `call` runs the handler inside the
/// update's coroutine and encodes its result into `out`. Both convert with `conv`, the run's
/// converter context.
pub const UpdateHandler = struct {
    context: *const anyopaque,
    decode: SignalDecode,
    validate: ?*const fn (context: *const anyopaque, args: *const anyopaque) anyerror!void,
    call: *const fn (context: *const anyopaque, out: Allocator, conv: *const converter.Context, args: *const anyopaque) anyerror!converter.Payload,
    unfinished_policy: workflow.HandlerUnfinishedPolicy = .warn_and_abandon,
    /// Shown in the answer to `workflow_metadata_query`. Arena memory, or a literal.
    description: []const u8 = "",
};

/// Decodes a signal's or update's payloads into the handler's arguments (see `SignalHandler`).
pub const SignalDecode = *const fn (out: Allocator, conv: *const converter.Context, name: []const u8, args: []const converter.Payload) anyerror!*const anyopaque;

/// A delivered signal, copied into the arena so it outlives its activation. `arrival` orders
/// signals by delivery.
const Signal = struct {
    name: []const u8,
    args: []const converter.Payload,
    header: converter.Header,
    arrival: u64,
    originating_event_id: i64 = 0,
};

/// The untyped part of `workflow.SignalChannel`: the signals its handler took, with their
/// decoded arguments, until a receive reads them. Arena memory, created by
/// `createSignalChannel`.
pub const SignalChannel = struct {
    inst: *Instance,
    /// The signal name, which outlives the run (see `setSignalHandler`).
    name: []const u8 = "",
    /// Unread signals are `items[head..]`, oldest first.
    items: std.ArrayList(Item) = .empty,
    head: usize = 0,
    /// Coroutines blocked in `receive`, each on its own stack.
    waiters: ?*Waiter = null,

    const Item = struct { signal: *const Signal, args: *const anyopaque };
    const Waiter = struct { wait: WorkflowIo.Wait, next: ?*Waiter = null };

    pub fn len(ch: *const SignalChannel) usize {
        return ch.items.items.len - ch.head;
    }

    /// The oldest unread signal's decoded arguments, removed from the channel, or null.
    pub fn take(ch: *SignalChannel) ?*const anyopaque {
        if (ch.head == ch.items.items.len) return null;
        const item = ch.items.items[ch.head];
        ch.head += 1;
        if (ch.head == ch.items.items.len) {
            ch.items.clearRetainingCapacity();
            ch.head = 0;
        }
        return item.args;
    }

    /// Like `take`, but blocks the calling coroutine until a signal arrives. Returns
    /// error.Canceled when the coroutine is canceled while it waits (by an enclosing future,
    /// `Select`, or `Group`, or with the workflow), leaving the channel's signals unread.
    pub fn receive(ch: *SignalChannel) error{Canceled}!*const anyopaque {
        while (true) {
            if (ch.inst.wio.refuse("SignalChannel.receive")) return error.Canceled;
            if (ch.take()) |args| return args;
            var waiter: Waiter = .{ .wait = ch.inst.wio.newWaitPoint(.{ .what = "signal channel", .name = ch.name }), .next = ch.waiters };
            ch.waiters = &waiter;
            defer ch.removeWaiter(&waiter);
            try ch.inst.wio.waitFor(&waiter.wait, true);
        }
    }

    fn removeWaiter(ch: *SignalChannel, waiter: *Waiter) void {
        var link = &ch.waiters;
        while (link.*) |w| : (link = &w.next) if (w == waiter) {
            link.* = w.next;
            return;
        };
    }

    /// Appends a signal its handler coroutine decoded and wakes every waiting receive; each
    /// takes one signal or waits again.
    ///
    /// The receives run before the coroutines that are already ready, such as a timer's
    /// sleep that the same activation fired (core delivers signals before timers). A receive
    /// raced against that timer in a `std.Io.Select` then completes first, so the Select
    /// returns the signal; otherwise the receive would take the signal after the timer won,
    /// and canceling the Select would discard it.
    fn push(ch: *SignalChannel, signal: *const Signal, args: *const anyopaque) error{OutOfMemory}!void {
        try ch.items.append(ch.inst.arena(), .{ .signal = signal, .args = args });
        // Each is woken to the front, so the last woken runs first. `waiters` is newest
        // first, which leaves the oldest receive running first.
        var next = ch.waiters;
        ch.waiters = null;
        while (next) |w| {
            next = w.next;
            ch.inst.wio.wakeFirst(&w.wait);
        }
    }

    fn handlerCall(context: *const anyopaque, args: *const anyopaque) anyerror!void {
        const ch: *SignalChannel = @ptrCast(@alignCast(@constCast(context)));
        const run = ch.inst.currentHandler() orelse return error.NotHandlerCoroutine;
        run.taken = true;
        return ch.push(run.kind.signal.signal, args);
    }

    fn isHandler(handler: SignalHandler) bool {
        return handler.call == handlerCall;
    }
};

/// A delivered update, copied into the arena so it outlives its activation.
const Update = struct {
    id: []const u8,
    protocol_instance_id: []const u8,
    name: []const u8,
    args: []const converter.Payload,
    header: converter.Header,
    run_validator: bool,
    /// The context of the update's responses (its result and rejections) when the update's
    /// task carries a propagated Nexus context; null converts them with the run's.
    result_context: ?*const converter.Context = null,

    /// The context of the update's result and rejections.
    fn responseContext(u: *const Update, inst: *const Instance) *const converter.Context {
        return u.result_context orelse &inst.converter_context;
    }

    fn input(u: *const Update, context: *const converter.Context) interceptor.UpdateInput {
        return .{ .update_name = u.name, .update_id = u.id, .args = .{ .payloads = u.args, .context = context }, .header = u.header };
    }
};

/// An update rejection `fillUpdateTraces` finishes: `addresses` is its stack trace (empty for
/// none), and `err` the handler's error, for the failure converter.
const UpdateTrace = struct { protocol_instance_id: []const u8, addresses: []const usize, err: anyerror, context: *const converter.Context };

/// The context an emitted `update_response` is coded with, when not the run's.
const UpdateResponseContext = struct { protocol_instance_id: []const u8, context: *const converter.Context };

/// A behaviour of the workflow runtime that changes the commands a run emits, recorded in
/// history (WorkflowTaskCompleted sdk_metadata.lang_used_flags) by the task that first
/// used it. IDs are never reused or renumbered; add new ones at the end.
pub const SdkFlag = enum(u32) {
    /// Handlers of signals buffered when `setSignalHandler`, `setDynamicSignalHandler` or
    /// `createSignalChannel` registers their handler run until they first block before the
    /// registering coroutine goes on. A struct workflow's held handler runs are covered by
    /// `struct_handlers_run_first` instead.
    buffered_handlers_run_first = 1,
    /// An accepted update's handler coroutine, and the handler coroutines started before it
    /// that have not run yet, run until each first blocks before the next update is validated
    /// and before the task's later jobs are applied. A struct workflow's held handler runs are
    /// covered by `struct_handlers_run_first` instead.
    update_handlers_run_first = 2,
    /// The signal and update handler runs a struct workflow held since initialization run, in
    /// arrival order, until each returns or first blocks before `run` is called, for a struct
    /// that declares `init`.
    struct_handlers_run_first = 3,
    /// A coroutine canceled after a futex wake (a std.Io.Condition signal, a Mutex unlock)
    /// chose it, before it ran, doesn't pass the wake on to the next waiter when another
    /// waiter on the same primitive resumed after the wake and re-examined it: a timed
    /// Condition waiter then isn't woken spuriously, which would cancel and restart its timer.
    /// See `WorkflowIo.Wait.futex_covered`.
    covered_futex_wakes_dropped = 4,
};

/// Whether `flag`'s behaviour applies now: recorded for this task, or the task is not a
/// replay (then the flag is taken into use and reported with the completion).
fn hasSdkFlag(inst: *Instance, flag: SdkFlag) bool {
    if (inst.sdk_flags.contains(flag)) return true;
    if (inst.replaying) return false;
    inst.sdk_flags.insert(flag);
    return true;
}

/// Runs the handler coroutines started since `inst.handlers.items.len` was `first`
/// before the caller, when `flag` applies.
fn runStartedHandlersFirst(inst: *Instance, first: usize, flag: SdkFlag) void {
    if (inst.handlers.items.len <= first or inst.evicting or inst.sched.currentFiber() == null) return;
    // Consulted only here, so a task that never runs handlers first doesn't record the flag.
    if (!inst.hasSdkFlag(flag)) return;
    // Read before any handler runs: a finished handler removes itself from `handlers`.
    inst.wio.runFirst(inst.handlers.items[first].task);
}

/// A running signal or update handler coroutine. Arena memory.
const HandlerRun = struct {
    inst: *Instance,
    name: []const u8,
    kind: union(enum) {
        signal: struct { handler: SignalHandler, signal: *const Signal },
        update: struct { handler: UpdateHandler, update: *const Update },
    },
    /// Set after spawning, before the coroutine first runs; freed when it returns.
    task: *WorkflowIo.Task = undefined,
    /// This handler's `Context.fail` or `Context.failWith` and the failure of the last activity
    /// or child future it awaited; the workflow function's are in `Context`.
    pending_failure: ?PendingFailure = null,
    last_failure: ?*const Failure = null,
    /// The return addresses of the error the handler returned; see `Instance.root_trace`.
    trace: []const usize = &.{},
    /// Set when a signal channel's handler appended the signal to its channel.
    taken: bool = false,
    /// `Context.propagated` in this handler (`handlerPropagated`); null for the run's.
    propagated: ?*const propagation.Values = null,

    /// The run's inbound interceptors, ending in this handler (`handler_root`).
    fn inboundNext(run: *HandlerRun) interceptor.WorkflowInbound.Next {
        return .{ .chain = run.inst.inbound, .root = .{ .ptr = run, .vtable = &handler_root } };
    }
};

/// The failure a coroutine chose with `Context.fail` or `Context.failWith`; the later call
/// replaces the earlier. `failure` is copied when recorded, so a failure on the caller's
/// stack survives the return; what it points to (message, details, cause) is borrowed.
pub const PendingFailure = union(enum) {
    application: failure_mod.Application,
    failure: Failure,

    /// The failure to send. A failure described with `fail` gets the stack trace `trace`
    /// (text); one given to `failWith` keeps its own.
    fn resolve(p: PendingFailure, a: Allocator, trace: []const u8) error{OutOfMemory}!Failure {
        return switch (p) {
            .application => |app| blk: {
                var f = try failure_mod.application(a, app);
                f.stack_trace = trace;
                break :blk f;
            },
            .failure => |f| f,
        };
    }
};

/// `continued_as_new`: the workflow function returned error.ContinueAsNew after
/// `requestContinueAsNew`; the request is in `continue_as_new`.
const RootOutcome = union(enum) { completed: converter.Payload, failed: anyerror, continued_as_new };

/// The coroutines blocked on one operation's future, in the order they began waiting. Each
/// entry lives on its waiting coroutine's stack: the coroutine adds it before it first blocks
/// and removes it with a `defer`, on every path out of the wait.
const FutureWaiters = struct {
    list: std.DoublyLinkedList = .{},

    const Entry = struct {
        wait: WorkflowIo.Wait,
        node: std.DoublyLinkedList.Node = .{},
    };

    fn add(ws: *FutureWaiters, e: *Entry) void {
        ws.list.append(&e.node);
    }

    fn remove(ws: *FutureWaiters, e: *Entry) void {
        ws.list.remove(&e.node);
    }

    /// Wakes every waiter, oldest first (`WorkflowIo.wake`, which queues each behind the
    /// coroutines already ready), so they resume in the order they began waiting. Unlinks
    /// nothing: each woken coroutine removes its own entry when it resumes.
    fn wakeAll(ws: *const FutureWaiters, wio: *WorkflowIo) void {
        var it = ws.list.first;
        while (it) |node| : (it = node.next) {
            const e: *Entry = @alignCast(@fieldParentPtr("node", node));
            wio.wake(&e.wait);
        }
    }
};

pub const ActivityState = struct {
    seq: u32,
    /// The coroutines blocked in `awaitActivity`.
    waiters: FutureWaiters = .{},
    outcome: ?Outcome = null,
    cancel_requested: bool = false,
    cancellation_type: CancellationType = .try_cancel,
    /// Borrowed from the caller of `executeActivity`, and valid only during activation
    /// `scheduled_in`: the ScheduleActivity command borrows it as long, and nothing more is
    /// promised. Read only then (by `awaitActivity`), and never copied into the run's memory,
    /// so recording waits allocates nothing. Empty for an activity an interceptor refused.
    activity_type: []const u8 = "",
    /// The `Instance.activations` count when the activity was scheduled.
    scheduled_in: u64 = 0,
    /// Set for a local activity; null for a remote one.
    local: ?*Local = null,
    /// The converter context of the activity's result and failure: the run's, with the
    /// activity type and the scheduled activity ID (arena memory, updated when a local
    /// activity is retried under a new ID). The run's own for a side effect and for an
    /// activity an interceptor refused.
    context: converter.Context = .{},
    /// For a side effect, the context the worker's codecs code its schedule command and
    /// resolution with: the run's `context` without propagated values, since the command
    /// carries no header. That is what the worker running the internal local activity codes
    /// the value with. Null for every other activity, whose codecs use `context`.
    side_effect_codec_context: ?converter.Context = null,

    pub const CancellationType = workflow.ActivityCancellationType;

    /// A local activity's last ScheduleLocalActivity command (arena memory), sent again with
    /// a new seq for each attempt that follows a backoff timer.
    pub const Local = struct {
        cmd: cmd_pb.ScheduleLocalActivity,
        /// The activity ID is the attempt's seq, not one the workflow chose.
        id_from_seq: bool,
        /// The backoff timer's seq while the activity waits for its next attempt.
        backoff_timer: ?u32 = null,
        /// The summary, sent with every attempt: the core records the last attempt's on the
        /// marker.
        user_metadata: ?sdk_pb.UserMetadata = null,
        /// The header fields the worker's codecs encode in every attempt's command, sorted.
        codec_fields: []const []const u8 = &.{},
        /// The event-group markers active when the local activity was scheduled, re-attached to
        /// the initial attempt, any backoff timer, and every retried attempt.
        event_group_markers: []const sdk_pb.EventGroupMarker = &.{},
    };

    pub const Outcome = union(enum) {
        completed: ?converter.Payload,
        failed: *const Failure,
        cancelled: *const Failure,
    };
};

/// A child workflow, from its StartChildWorkflowExecution command until it closes. Arena
/// memory; the future keeps pointing at it after it closes.
pub const ChildState = struct {
    seq: u32,
    workflow_id: []const u8,
    workflow_type: []const u8,
    cancellation_type: workflow.ChildWorkflowCancellationType,
    /// The coroutines blocked in `started` and in `get`.
    start_waiters: FutureWaiters = .{},
    result_waiters: FutureWaiters = .{},
    /// Set once the server started the child.
    run_id: ?[]const u8 = null,
    /// Set once the child closed, or failed to start (or was canceled before it started).
    outcome: ?Outcome = null,
    /// Why the server refused the start, when the refusal has an error of its own: the
    /// workflow ID is taken, or the versioning override is invalid.
    start_refusal: enum { none, already_started, invalid_versioning_override } = .none,
    cancel_requested: bool = false,
    /// With `wait_cancellation_requested`: the RequestCancelExternalWorkflowExecution this
    /// workflow sent itself once the child started, whose resolution reports the cancellation.
    cancel_request: ?*ExternalState = null,
    /// The converter context of the child's result, failure and signals: the namespace, the
    /// child's workflow ID and type, and the run's propagated values. The run's own for a
    /// child an interceptor refused.
    context: converter.Context = .{},
    /// The event-group markers active when StartChildWorkflowExecution was emitted, re-attached
    /// to RequestCancelExternalWorkflowExecution under `wait_cancellation_requested`.
    start_event_groups: []const sdk_pb.EventGroupMarker = &.{},
    /// Cancellation reason from `ChildWorkflowFuture.cancelWithOptions`, or empty for the
    /// default. Arena memory.
    cancel_reason: []const u8 = "",
    /// Merged `start_event_groups` + `CancelChildOptions.event_groups` when `cancelWithOptions`
    /// received non-empty direct groups; null when inheriting `start_event_groups`.
    cancel_event_groups: ?[]const sdk_pb.EventGroupMarker = null,

    pub const Outcome = ActivityState.Outcome;

    pub const Phase = enum { started, result };

    fn reached(state: *const ChildState, phase: Phase) bool {
        return state.outcome != null or (phase == .started and state.run_id != null);
    }

    fn wake(state: *ChildState, wio: *WorkflowIo) void {
        state.start_waiters.wakeAll(wio);
        state.result_waiters.wakeAll(wio);
    }
};

/// A Nexus operation, from its ScheduleNexusOperation command until the core resolves it.
/// Arena memory; the future keeps pointing at it after it ends.
pub const NexusOperationState = struct {
    seq: u32,
    endpoint: []const u8,
    service: []const u8,
    operation: []const u8,
    cancellation_type: workflow.NexusOperationCancellationType,
    /// The context of the operation's input, result and failures: `Instance.nexusContext` of
    /// its names. Arena memory.
    context: converter.Context = .{},
    /// The coroutines blocked in `started` and in `get`.
    start_waiters: FutureWaiters = .{},
    result_waiters: FutureWaiters = .{},
    /// Set once the handler started the operation, or completed it synchronously.
    started: bool = false,
    /// The operation token of an asynchronous start; null for a synchronous one.
    token: ?[]const u8 = null,
    /// Set once the operation ended, or its start failed.
    outcome: ?Outcome = null,
    cancel_requested: bool = false,

    /// `completed` holds the result as the core sent it. A failed start is `canceled` or
    /// `timed_out` when its failure says so, else `failed`.
    pub const Outcome = union(enum) {
        completed: converter.Payload,
        failed: *const Failure,
        canceled: *const Failure,
        timed_out: *const Failure,
    };

    pub const Phase = enum { started, result };

    fn reached(state: *const NexusOperationState, phase: Phase) bool {
        return state.outcome != null or (phase == .started and state.started);
    }

    fn wake(state: *NexusOperationState, wio: *WorkflowIo) void {
        state.start_waiters.wakeAll(wio);
        state.result_waiters.wakeAll(wio);
    }
};

/// A signal or cancellation request sent to another workflow, from its command until the
/// core resolves it. Arena memory; the future keeps pointing at it after it resolves.
pub const ExternalState = struct {
    seq: u32,
    kind: Kind,
    /// The target's workflow ID, named in the failure's message.
    workflow_id: []const u8,
    /// The coroutines blocked in `awaitExternal`.
    waiters: FutureWaiters = .{},
    outcome: ?Outcome = null,
    cancel_requested: bool = false,
    /// Set for a request canceling this child under `wait_cancellation_requested`.
    child: ?*ChildState = null,
    /// For a signal: the converter context the worker's codecs encode its command with, naming
    /// the target: the namespace, the target's workflow ID, the workflow type when the signal's
    /// arguments were converted for that same workflow with one (a child's signal), and the
    /// run's propagated values. Unset for a cancellation request. Strings are arena memory.
    context: converter.Context = .{},

    pub const Kind = enum { signal, cancel };

    /// `not_found`: the workflow (or its namespace) doesn't exist or has closed. `failed`: the
    /// server refused for another reason. `canceled`: a signal canceled before it was sent.
    pub const Outcome = union(enum) {
        delivered,
        not_found: *const Failure,
        failed: *const Failure,
        canceled: *const Failure,
    };
};

pub const Options = struct {
    /// The worker's task queue and namespace, reported in `Info` and used as the default task
    /// queue for activities.
    task_queue: []const u8 = "",
    namespace: []const u8 = "default",
    stack_size: usize = 256 * 1024,
    /// The most memory the run may hold (`memoryUsed`), checked at the end of each
    /// activation that runs workflow code; over it, the activation fails the workflow task.
    /// Null: no limit. See `worker.Options.workflow_memory_limit`.
    memory_limit: ?usize = null,
    /// Put the error's return trace in the stack trace of a failure built from an error the
    /// workflow function or a handler returned. See `worker.Options.failure_stack_traces`.
    failure_stack_traces: bool = true,
    /// Errors that fail the workflow task instead of the workflow, besides the registered
    /// workflow's `task_failure_errors`. Borrowed: must outlive the instance. See
    /// `worker.Options.workflow_task_failure_errors`.
    task_failure_errors: []const anyerror = &.{},
    /// Transforms the failures the run sends and receives. Borrowed: must outlive the
    /// instance. See `client.Options.failure_converter`.
    failure_converter: ?converter.FailureConverter = null,
    /// Where the workflow's logger writes.
    logger: log.Sink = .std_log,
    /// Keep the workflow's logger on while it replays history and while a run is evicted.
    log_during_replay: bool = false,
    /// Extract `Context.propagated` from the start header and inject it into outgoing
    /// commands. Borrowed: must outlive the instance.
    propagators: []const propagation.ContextPropagator = &.{},
    /// Supply the run's interceptors at initialization. Borrowed: must outlive the instance.
    interceptors: []const interceptor.Worker = &.{},
    /// The run's start header, already decoded by the payload codecs. Set, `create` copies it
    /// into the run and extracts `propagated` from it there, and `initialize` uses those
    /// instead of InitializeWorkflow's headers, so the propagators run once for the start.
    /// Null: `initialize` takes the header from InitializeWorkflow. Borrowed for `create` only.
    start_header: ?converter.Header = null,
    /// What the workflow's metrics handler records through. Borrowed: must outlive the
    /// instance.
    metrics: metrics_mod.Handler = .noop,
    /// For the SDK's use: record through `metrics` while the run replays history too. Only
    /// the replayer sets it, since every task it runs is a replay.
    metrics_during_replay: bool = false,
    /// Send the run's versioning behavior with its completions: only a worker whose
    /// deployment uses worker versioning may (the server rejects it from any other).
    send_versioning_behavior: bool = false,
};

/// Creates the instance for a run. `entry` is the registered workflow named by the run's
/// InitializeWorkflow job.
pub fn create(gpa: Allocator, entry: workflow.Registered, options: Options) error{OutOfMemory}!*Instance {
    const inst = try gpa.create(Instance);
    errdefer gpa.destroy(inst);
    inst.* = .{
        .gpa = gpa,
        .arena_state = .init(gpa),
        .sched = .init(gpa, .{ .stack_size = options.stack_size }),
        .wio = undefined,
        .ctx = undefined,
        .entry = entry,
        .versioning_behavior = entry.versioning_behavior,
        .send_versioning_behavior = options.send_versioning_behavior,
        .memory_limit = options.memory_limit,
        .failure_stack_traces = options.failure_stack_traces,
        .task_failure_errors = options.task_failure_errors,
        .failure_converter = options.failure_converter,
    };
    // `destroy` can't run on a half-built instance; free what's been taken so far instead.
    // `Scheduler.init` and `WorkflowIo.init` allocate nothing.
    errdefer inst.arena_state.deinit();
    inst.wio = .init(inst.arena(), &inst.sched, .{ .ctx = inst, .vtable = &host_vtable }, 0);
    inst.ctx = .{ .instance = inst };
    inst.task_queue = try inst.arena().dupe(u8, options.task_queue);
    inst.namespace = try inst.arena().dupe(u8, options.namespace);
    inst.logger = .{ .sink = options.logger, .replaying = if (options.log_during_replay) null else &inst.replaying };
    inst.propagators = options.propagators;
    inst.interceptors = options.interceptors;
    inst.metrics = options.metrics;
    inst.metrics_during_replay = options.metrics_during_replay;
    inst.propagated = .init(inst.arena());
    inst.converter_context = .{ .values = &inst.propagated, .namespace = inst.namespace };
    if (options.start_header) |h| {
        // Copied before extracting: a propagator's values may point into the header.
        var w: converter.HeaderWriter = .init(inst.arena());
        for (h.fields) |f| try w.put(try inst.arena().dupe(u8, f.name), try f.value.dupe(inst.arena()));
        inst.header = w.header();
        try propagation.extractAll(inst.propagators, inst.arena(), inst.header, &inst.propagated, "the workflow start");
        inst.header_from_options = true;
    }
    return inst;
}

/// Tears the run down: cancels every coroutine, lets them exit, and frees everything. A
/// coroutine that refuses to exit keeps its stack mapped (it is never resumed), and so does
/// every coroutine held behind it, one that started it directly or through coroutines that
/// have since finished (see `teardown`), unless a coroutine start of the run failed; the rest
/// of the run, including those coroutines' Task blocks, is freed.
pub fn destroy(inst: *Instance) void {
    const stuck = inst.teardown();
    const gpa = inst.gpa;
    if (stuck == 0) {
        inst.sched.deinit();
    } else {
        // Freeing a stack under a coroutine that may still reference it isn't safe, so its
        // stack is leaked; the arena below frees its Task block and anything else it held.
        inst.logger.warn("workflow coroutines did not exit on eviction (blocked with cancel protection on?); leaking their stacks", .{
            .count = stuck,
            .stack_bytes = stuck * inst.sched.options.stack_size,
        });
        inst.sched.deinitLeakingLive();
    }
    inst.metrics.deinit();
    // After `teardown`: an unwinding coroutine may still set it in a `defer`.
    gpa.free(inst.current_details);
    inst.arena_state.deinit();
    gpa.destroy(inst);
}

/// `teardown` stops when a round changes nothing, or after this many rounds in a row with no
/// new low of `sched.live`.
pub const max_eviction_rounds = 16;

/// The first half of `destroy`: marks the run evicting, so `emit` drops every command from
/// here on, cancels every unfinished coroutine (the root, handlers, and the futures, group
/// members and Select cases nobody awaited), wakes waits that ignore cancellation, and runs
/// the scheduler so they exit and their defers run. Children go first: no coroutine goes on
/// from a wait while coroutines it started are unfinished (`WorkflowIo.evicting`), so none
/// returns from under them, and one held behind a child that never exits is never resumed;
/// both are counted. A group member whose Group was in a frame that is gone (a Select on the
/// stack of a function that returned without canceling it), and a coroutine blocked on a
/// std.Io Mutex, Condition, Event, Semaphore or Queue in a frame that is gone (a handler
/// waiting on a local of a workflow function that returned on the cancel), are freed without
/// running their defers, each kind with its own warning: resuming them would let std.Io's
/// cancel cleanup read and write a frame that later code overwrote. Such a coroutine never
/// finishes or unlocks, so after one of those, every coroutine still unfinished when the rounds
/// end (it may await it, cancel its Select, or lock a Mutex it held) is freed the same way,
/// with a third warning (`WorkflowIo.parkStuck`). No coroutine's stack is freed or reused until the rounds are over
/// (`Scheduler.keep_finished`), so a coroutine that writes into the frame of one that returned
/// on the cancel writes into memory nothing else uses. This takes rounds: it stops when a round changes nothing (no
/// coroutine exited, none was started and no wait took a cancel), or after
/// `max_eviction_rounds` rounds in a row with no new low of `sched.live`. Returns how many
/// coroutines are still alive, which is always 0 for a run whose coroutine start failed (see
/// the end). Calling it again returns that count without doing anything else.
pub fn teardown(inst: *Instance) usize {
    if (inst.evicting) return inst.sched.live;
    inst.evicting = true;
    inst.log_silenced = true;
    inst.commands.clearRetainingCapacity();
    inst.command_codec_fields.clearRetainingCapacity();
    inst.update_response_contexts.clearRetainingCapacity();
    // Any coroutine may still be blocked, even after the workflow finished: the root and
    // handlers (a handler's error finishes it, and handlers outlive the root), and futures,
    // group members and Select cases their starter never awaited or canceled. A round cancels
    // them all and lets them act on it; the next reaches the ones that took the cancel and
    // wait again, or were started meanwhile. A coroutine may also swallow the cancel and
    // start its work again forever, hence the stale-round limit.
    inst.wio.evicting = true;
    // No stack is freed or reused until the rounds are over: a coroutine may still write
    // through a pointer into the frame of one that returned on the cancel (a Select case's
    // result into a buffer on its owner's stack, when the Select itself is in the arena).
    // If the workflow function already returned, `rootMain` set this then.
    inst.sched.keep_finished = true;
    var fewest = inst.sched.live;
    var stale_rounds: usize = 0;
    while (inst.sched.live > inst.sched.parked and stale_rounds < max_eviction_rounds) {
        const live_before = inst.sched.live;
        const id_before = inst.sched.next_id;
        const delivered_before = inst.wio.cancels_delivered;
        const parked_before = inst.sched.parked;
        inst.wio.cancelAll();
        // Coroutines already waiting for an operation's cancellation to complete don't see
        // the cancel, and neither do coroutines it doesn't reach (one waiter of several on a
        // shared future); wake every waiter. The order doesn't matter: nothing they do is sent
        // to the core.
        var pending = inst.activities.valueIterator();
        while (pending.next()) |state| state.*.waiters.wakeAll(&inst.wio);
        var backing_off = inst.backoffs.valueIterator();
        while (backing_off.next()) |state| state.*.waiters.wakeAll(&inst.wio);
        var children = inst.children.valueIterator();
        while (children.next()) |state| state.*.wake(&inst.wio);
        var operations = inst.nexus_operations.valueIterator();
        while (operations.next()) |state| state.*.wake(&inst.wio);
        var externals = inst.externals.valueIterator();
        while (externals.next()) |state| state.*.waiters.wakeAll(&inst.wio);
        inst.wio.run();
        const spawned: usize = inst.sched.next_id - id_before;
        // Parked coroutines still count in `live`, so a park is not an exit, but it is a change:
        // it can let the coroutine that started the parked one go on.
        const exited = live_before + spawned - inst.sched.live;
        // A coroutine started in this round hasn't been sent a cancel yet; the next round's
        // `cancelAll` does that.
        if (exited == 0 and spawned == 0 and inst.wio.cancels_delivered == delivered_before and
            inst.sched.parked == parked_before) break;
        if (inst.sched.live < fewest) {
            fewest = inst.sched.live;
            stale_rounds = 0;
        } else stale_rounds += 1;
    }
    // A coroutine parked for a gone futex frame never finishes or unlocks: whatever is still
    // waiting now may be waiting for it, so it is freed the same way rather than leaked.
    if (inst.wio.futex_parks > 0 and inst.sched.live > inst.sched.parked) inst.wio.parkStuck();
    std.debug.assert(inst.commands.items.len == 0);
    // Nothing runs any more, so the stacks of coroutines that finished during the rounds can go.
    inst.sched.releaseKept();
    // Nothing runs any more, so nothing follows a pointer into a parked coroutine's stack
    // (its futex wait, timer or waiter entry): `destroy` frees the run without following them.
    const freed = inst.sched.abandonParked();
    // `futex_parks` counts only coroutines parked for that reason, never a gone Group's member.
    const group_parks = freed - inst.wio.futex_parks - inst.wio.stuck_parks;
    if (group_parks > 0) inst.logger.warn("workflow coroutines of a std.Io.Select or Group that was on the stack of a coroutine that had already returned were freed on eviction without running their defers; cancel or await the Select or Group (Select.cancelDiscard, Group.cancel) before the function that holds it returns", .{ .count = group_parks });
    if (inst.wio.futex_parks > 0) inst.logger.warn("workflow coroutines blocked on a std.Io Mutex, Condition, Event, Semaphore or Queue that was on the stack of a coroutine that had already returned were freed on eviction without running their defers; keep a primitive that other coroutines wait on in the run's memory (workflow.Context.allocator), or have its waiters finish before the function that holds it returns", .{ .count = inst.wio.futex_parks });
    if (inst.wio.stuck_parks > 0) inst.logger.warn("workflow coroutines still unfinished on eviction after a coroutine blocked on a primitive whose frame was gone had been freed (they may have been waiting for it: awaiting its future, canceling its Select or Group, or locking a Mutex it held) were freed on eviction without running their defers", .{ .count = inst.wio.stuck_parks });
    if (inst.wio.start_failure != null and inst.sched.live > 0) {
        // A failed coroutine start ran its function inline in the coroutine that started it,
        // which can leave that coroutine waiting, uncancelably, on itself: a Select case's
        // result put into a full queue that only the caller drains. No cancel reaches such a
        // wait, and leaking its stack would hold the mappings whose lack failed the start.
        // The run is never resumed, and everything that points into these stacks is the
        // run's own state, which `destroy` frees without following, so the stacks go now.
        const abandoned = inst.sched.abandonLive();
        inst.logger.warn("workflow coroutines of a run whose coroutine start failed did not exit on eviction; freeing their stacks without running their defers", .{ .count = abandoned });
    }
    return inst.sched.live;
}

/// The run's allocator: the arena, counting live requested bytes into `allocated`. Freed
/// as a whole by `destroy`.
pub fn arena(inst: *Instance) Allocator {
    return .{ .ptr = inst, .vtable = &run_vtable };
}

/// Bytes the run holds: live bytes requested from `arena()` plus its coroutine stacks, in
/// use or pooled, at the configured stack size. Independent of how the arena or the heap
/// placed the allocations.
pub fn memoryUsed(inst: *const Instance) usize {
    return inst.allocated + inst.sched.stackBytes();
}

const run_vtable: Allocator.VTable = .{
    .alloc = runAlloc,
    .resize = runResize,
    .remap = runRemap,
    .free = runFree,
};

fn runAlloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    const p = inst.arena_state.allocator().rawAlloc(len, alignment, ret_addr) orelse return null;
    inst.allocated += len;
    return p;
}

fn runResize(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    if (!inst.arena_state.allocator().rawResize(memory, alignment, new_len, ret_addr)) return false;
    inst.allocated = inst.allocated - memory.len + new_len;
    return true;
}

fn runRemap(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    const p = inst.arena_state.allocator().rawRemap(memory, alignment, new_len, ret_addr) orelse return null;
    inst.allocated = inst.allocated - memory.len + new_len;
    return p;
}

fn runFree(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    inst.arena_state.allocator().rawFree(memory, alignment, ret_addr);
    inst.allocated -= memory.len;
}

/// Adds a command to the activation's completion. Every command goes through here, and none
/// is added once eviction has started (`teardown`): coroutines unwinding at eviction may
/// still cancel timers or activities, but the core has dropped the run, so nothing is sent.
fn emit(inst: *Instance, command: cmd_pb.WorkflowCommand) error{OutOfMemory}!void {
    if (inst.evicting) return;
    // Every caller refuses read-only code itself, naming the call; this keeps the invariant if
    // one is missed.
    if (inst.wio.refuse("a call that emits a command")) return;
    try inst.commands.append(inst.arena(), command);
}

const CommandTag = std.meta.Tag(@typeInfo(@FieldType(cmd_pb.WorkflowCommand, "variant")).optional.child);

/// The names of the header fields the worker's codecs encode in one emitted command.
const CommandCodecFields = struct { tag: CommandTag, seq: u32, names: []const []const u8 };

/// The names, sorted, of the header fields of `cmd`, one of the activation's commands, that
/// the worker's codecs encode: those the header writer of its outbound call marked
/// (`converter.HeaderWriter.codec_fields`). Empty for a command with none or without a
/// header. For a signal-with-start, the names are those of the header inside its envelope.
/// Points into the run's arena, valid until the next activation.
pub fn commandHeaderCodecFields(inst: *const Instance, cmd: *const cmd_pb.WorkflowCommand) []const []const u8 {
    const variant = cmd.variant orelse return &.{};
    const seq = switch (variant) {
        .continue_as_new_workflow_execution => return inst.continue_as_new_codec_fields,
        .schedule_activity => |c| c.seq,
        .schedule_local_activity => |c| c.seq,
        .start_child_workflow_execution => |c| c.seq,
        .signal_external_workflow_execution => |c| c.seq,
        .schedule_nexus_operation => |c| c.seq,
        else => return &.{},
    };
    for (inst.command_codec_fields.items) |m| if (m.tag == std.meta.activeTag(variant) and m.seq == seq) return m.names;
    return &.{};
}

/// A copy of `names` in the run's arena, or an empty list.
fn copyCodecFields(inst: *Instance, names: []const []const u8) error{OutOfMemory}![]const []const u8 {
    if (names.len == 0) return &.{};
    return inst.arena().dupe([]const u8, names);
}

/// Makes room for one entry of `command_codec_fields`, before a command is emitted, so the
/// entry can be added after it without failing.
fn reserveCodecFields(inst: *Instance, names: []const []const u8) error{OutOfMemory}!void {
    if (names.len > 0) try inst.command_codec_fields.ensureUnusedCapacity(inst.arena(), 1);
}

/// Records `names` (arena memory) for the command just emitted, after `reserveCodecFields`.
fn markEmitted(inst: *Instance, tag: CommandTag, seq: u32, names: []const []const u8) void {
    if (names.len == 0 or inst.evicting) return;
    inst.command_codec_fields.appendAssumeCapacity(.{ .tag = tag, .seq = seq, .names = names });
}

/// Applies an activation and returns its completion. `out` holds the completion's memory
/// until the caller has sent it. RemoveFromCache jobs are the caller's to handle (complete
/// the activation, then `destroy`); they are ignored here.
///
/// The core sends queries in an activation of their own, after any jobs that change state. A
/// query-only activation just answers: coroutines don't run, so it emits no other command and
/// leaves workflow time and state as they were.
pub fn activate(inst: *Instance, act: *const act_pb.WorkflowActivation, out: Allocator) anyerror!done_pb.WorkflowActivationCompletion {
    inst.activations += 1;
    const query_only = act.jobs.items.len > 0 and for (act.jobs.items) |job| {
        const v = job.variant orelse break false;
        if (v != .query_workflow) break false;
    } else true;
    const update_only = act.jobs.items.len > 0 and for (act.jobs.items) |job| {
        const v = job.variant orelse break false;
        if (v != .do_update) break false;
    } else true;
    if (!query_only) {
        if (act.timestamp) |ts| inst.now_ns = @as(i96, ts.seconds) * std.time.ns_per_s + ts.nanos;
        inst.history_length = act.history_length;
        inst.history_size_bytes = act.history_size_bytes;
        inst.continue_as_new_suggested = act.continue_as_new_suggested;
        inst.target_worker_deployment_version_changed = act.target_worker_deployment_version_changed;
        inst.task_completed_before = act.last_sdk_version.len > 0;
        try inst.setDeploymentVersion(act.deployment_version_for_current_task);
    }
    inst.replaying = act.is_replaying;
    inst.log_silenced = act.is_replaying or inst.evicting;
    inst.commands.clearRetainingCapacity();
    inst.command_codec_fields.clearRetainingCapacity();
    inst.update_response_contexts.clearRetainingCapacity();
    inst.task_failure = null;
    inst.task_failure_type = "UnsupportedJob";
    inst.accepted_update = false;
    // Core gives the flags recorded up to this task, also after an eviction, so the set is
    // rebuilt from history and only grows.
    for (act.available_internal_flags.items) |id| {
        const flag = std.enums.fromInt(SdkFlag, id) orelse {
            inst.task_failure = try out.print("workflow activation uses SDK flag {d}, which this SDK version doesn't know: the run's history was written by a newer SDK version; upgrade the SDK", .{id});
            inst.task_failure_type = "UnknownSdkFlag";
            continue;
        };
        inst.sdk_flags.insert(flag);
    }
    // Query answers go to `out`, not the run's arena, so answering doesn't grow the run.
    var answers: std.ArrayList(cmd_pb.WorkflowCommand) = .empty;

    // A run whose coroutine start failed in an earlier activation, and that wasn't evicted,
    // has state no replay would produce: it never runs or answers again.
    const jobs = if (inst.wio.start_failure != null) act.jobs.items[0..0] else act.jobs.items;
    for (jobs) |job| {
        const variant = job.variant orelse {
            // A job of a kind this SDK's protos don't know, from a newer core.
            if (job._unknown_fields.len > 0) inst.task_failure = "workflow activation has a job of a kind this SDK version doesn't know; upgrade the SDK";
            continue;
        };
        switch (variant) {
            .query_workflow => |q| try answers.append(out, .{ .variant = .{ .respond_to_query = try inst.answerQuery(&q, out) } }),
            .initialize_workflow => |init| try inst.initialize(&init, act.run_id),
            .fire_timer => |t| if (inst.timers.fetchRemove(t.seq)) |kv| {
                inst.wio.fireTimer(kv.value);
            } else if (inst.backoffs.fetchRemove(t.seq)) |kv| {
                try inst.retryLocalActivity(kv.value);
            },
            .update_random_seed => |s| inst.wio.setRandomSeed(s.randomness_seed),
            .signal_workflow => |s| try inst.deliverSignal(&s),
            .do_update => |u| try inst.deliverUpdate(&u),
            .resolve_activity => |r| {
                // The core resolves a seq once; a local activity retried after a backoff
                // gets a new seq.
                _ = inst.activity_codecs.remove(r.seq);
                try inst.resolveActivity(&r);
            },
            .notify_has_patch => |p| try inst.notified_patches.put(inst.arena(), try inst.arena().dupe(u8, p.patch_id), {}),
            .resolve_child_workflow_execution_start => |r| {
                // A child that didn't start gets no other resolution.
                if (r.status) |status| if (status != .succeeded) {
                    _ = inst.child_codecs.remove(r.seq);
                };
                try inst.resolveChildStart(&r);
            },
            .resolve_child_workflow_execution => |r| {
                _ = inst.child_codecs.remove(r.seq);
                try inst.resolveChild(&r);
            },
            .resolve_nexus_operation_start => |r| try inst.resolveNexusOperationStart(&r),
            .resolve_nexus_operation => |r| try inst.resolveNexusOperation(&r),
            .resolve_signal_external_workflow => |r| try inst.resolveExternal(r.seq, r.failure, switch (r.cause) {
                .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
                .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND,
                => true,
                else => false,
            }),
            .resolve_request_cancel_external_workflow => |r| try inst.resolveExternal(r.seq, r.failure, switch (r.cause) {
                .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND,
                .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND,
                => true,
                else => false,
            }),
            .cancel_workflow => if (!inst.finished) if (inst.root) |root| inst.wio.cancelTask(root),
            .remove_from_cache => {},
        }
    }

    // Once the workflow has finished, coroutines that are still blocked (handlers, or the root
    // after a handler failed it) never run again: their commands would follow the completion.
    // An update-only activation whose updates were all rejected is not in history, so on
    // replay its coroutines could not run: they run only once an update is accepted (and core
    // rejects anything but rejections from it).
    // The memory check, too, runs only when coroutines ran: an activation that only rejected
    // updates is not in history either, so failing it would fail the task on this worker only.
    if (inst.task_failure == null and inst.wio.start_failure == null and !query_only and !inst.finished) {
        const ran = !update_only or inst.accepted_update;
        if (ran) inst.runUntilQuiet();
        if (inst.wio.start_failure == null) {
            try inst.fillUpdateTraces(out);
            try inst.rejectUnhandledUpdates();
            try inst.finishIfDone(out);
            if (ran and !inst.finished and inst.task_failure == null) try inst.checkMemoryLimit(out);
        }
    }
    // The root cause: another failure (such as "out of memory starting a timer") is usually
    // its consequence.
    if (inst.wio.start_failure) |f| inst.failCoroutineStart(out, f);

    var completion: done_pb.WorkflowActivationCompletion = .{ .run_id = act.run_id };
    if (inst.task_failure) |message| {
        completion.status = .{ .failed = .{ .failure = try failure_mod.application(out, .{ .message = message, .type = inst.task_failure_type }) } };
    } else {
        var success: done_pb.Success = .{};
        if (inst.send_versioning_behavior) success.versioning_behavior = @fromBackingInt(@backingInt(inst.versioning_behavior));
        try success.commands.appendSlice(out, inst.commands.items);
        try success.commands.appendSlice(out, answers.items);
        // The whole set, not what this task added: core drops the ones already recorded.
        // Members are declared in ID order, so this is ascending.
        var flags = inst.sdk_flags.iterator();
        while (flags.next()) |flag| try success.used_internal_flags.append(out, @backingInt(flag));
        completion.status = .{ .successful = success };
    }
    return completion;
}

/// Fails the activation for a coroutine `io.async` or `Group.async` couldn't start. The run
/// went on with the function run inline, which no replay would do, so the activation's
/// commands are dropped; the core evicts the run and a later task replays it from history.
fn failCoroutineStart(inst: *Instance, out: Allocator, f: WorkflowIo.StartFailure) void {
    inst.task_failure = out.print("{f}; the workflow task fails, and the run is evicted and replayed from history on a later task", .{f}) catch
        "a workflow coroutine could not be started; the workflow task fails";
    inst.task_failure_type = "WorkflowCoroutineStartFailed";
    if (inst.logged_start_failure) return;
    inst.logged_start_failure = true;
    // An error, as for WorkflowMemoryLimitExceeded: the worker ran out of memory or stack
    // space, which an operator needs to see. Once per run, since every later activation of
    // the run fails the same way until it is evicted.
    inst.logger.log(.err, inst.task_failure.?, .{ .operation = f.operation, .cause = @tagName(f.cause) });
}

/// Fails the workflow task when the run holds more than `memory_limit`. Called once per
/// activation that ran workflow code, after every coroutine blocked, so the figure is the
/// same on every execution of the activation, replay included, apart from the side-effect
/// values a cached run encoded when they first ran (see the namespace docs).
fn checkMemoryLimit(inst: *Instance, out: Allocator) error{OutOfMemory}!void {
    const limit = inst.memory_limit orelse return;
    const used = inst.memoryUsed();
    if (used <= limit) return;
    const stack_bytes = inst.sched.stackBytes();
    const stacks = inst.sched.stackCount();
    const message = try out.print("workflow run holds {d} bytes ({d} allocated from ctx.allocator() and the runtime, {d} in {d} coroutine stacks), over worker.Options.workflow_memory_limit = {d}; raise the limit, or keep less state in the run (continue-as-new sooner)", .{ used, inst.allocated, stack_bytes, stacks, limit });
    inst.task_failure = message;
    inst.task_failure_type = "WorkflowMemoryLimitExceeded";
    inst.logger.log(.err, message, .{
        .used = used,
        .allocated = inst.allocated,
        .stack_bytes = stack_bytes,
        .stacks = stacks,
        .limit = limit,
    });
}

fn setDeploymentVersion(inst: *Instance, v: ?proto.coresdk.common.WorkerDeploymentVersion) error{OutOfMemory}!void {
    const next = v orelse {
        inst.deployment_version = null;
        return;
    };
    if (inst.deployment_version) |cur| if (std.mem.eql(u8, cur.deployment_name, next.deployment_name) and std.mem.eql(u8, cur.build_id, next.build_id)) return;
    const a = inst.arena();
    inst.deployment_version = .{ .deployment_name = try a.dupe(u8, next.deployment_name), .build_id = try a.dupe(u8, next.build_id) };
}

// ---------------------------------------------------------------- queries

/// Registers `handler` for queries of type `name`, replacing any handler registered under it.
/// `name` and the handler's context must outlive the run. `context_addr` is the address the
/// context points to, if it is a pointer: one into a live workflow coroutine's stack (the
/// caller's or another's) is rejected, since that stack is reused once its coroutine returns
/// and queries can arrive after that.
pub fn setQueryHandler(inst: *Instance, name: []const u8, handler: QueryHandler, context_addr: ?usize) error{ OutOfMemory, QueryContextOnStack }!void {
    if (inst.wio.refuse("setQueryHandler")) return;
    if (context_addr) |addr| if (inst.sched.onLiveStack(addr)) {
        inst.logger.warn("setQueryHandler: the handler context points into a workflow coroutine's stack, which is gone once that coroutine returns; allocate it with ctx.allocator()", .{ .QueryType = name });
        return error.QueryContextOnStack;
    };
    try inst.queries.put(inst.arena(), name, handler);
}

/// Registers `handler` for queries with no handler registered for their type, replacing any
/// earlier one. The handler's context must outlive the run; `context_addr` is checked as in
/// `setQueryHandler`.
pub fn setDynamicQueryHandler(inst: *Instance, handler: DynamicQueryHandler, context_addr: ?usize) error{QueryContextOnStack}!void {
    if (inst.wio.refuse("setDynamicQueryHandler")) return;
    if (context_addr) |addr| if (inst.sched.onLiveStack(addr)) {
        inst.logger.warn("setDynamicQueryHandler: the handler context points into a workflow coroutine's stack, which is gone once that coroutine returns; allocate it with ctx.allocator()", .{});
        return error.QueryContextOnStack;
    };
    inst.dynamic_query_handler = handler;
}

/// The answer to one query: the handler's encoded result, or a failure for an unknown query
/// type, a handler error, or a call the handler may not make (see `ReadOnlySection`). Memory
/// comes from `out`.
fn answerQuery(inst: *Instance, q: *const act_pb.QueryWorkflow, out: Allocator) !cmd_pb.QueryResult {
    const header: converter.Header = try .fromEntries(out, q.headers.items);
    var section: ReadOnlySection = .{ .memory = out, .propagated = try inst.handlerPropagated(out, header, "a query") };
    inst.wio.beginReadOnly(&section.io);
    const result = inst.inboundNext().handleQuery(.{
        .query_type = q.query_type,
        .args = .{ .payloads = q.arguments.items, .context = &inst.converter_context },
        .header = header,
        .arena = out,
    });
    inst.wio.endReadOnly(&section.io);
    if (section.io.refused) |call| return .{ .query_id = q.query_id, .variant = .{ .failed = try readOnlyFailure(out, "query handler", q.query_type, call) } };
    const response = result catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        if (err != error.QueryNotRegistered) return .{ .query_id = q.query_id, .variant = .{ .failed = try inst.sendFailure(out, &inst.converter_context, err, try section.failureOf(inst, out, err)) } };
        const names = try std.mem.join(out, ", ", inst.queries.keys());
        return .{ .query_id = q.query_id, .variant = .{ .failed = try failure_mod.application(out, .{
            .message = try out.print("query type \"{s}\" is not registered on workflow \"{s}\"; registered query types: [{s}]", .{ q.query_type, inst.info.workflow_type, names }),
            .type = "QueryNotRegistered",
        }) } };
    };
    return .{ .query_id = q.query_id, .variant = .{ .succeeded = .{ .response = response } } };
}

/// A query handler or an update validator running now, under the read-only invariant: the
/// SDK changes none of the run state it owns on its behalf (commands, sequence numbers,
/// handler tables, buffered signals and updates, signal channels, the random generator,
/// pending failures, patches and versions, memo, search attributes, sessions, versioning
/// behavior, task failure, and the cancel request and protection of the coroutine a
/// validator runs in), and nothing the run keeps points into the query's memory, because
/// none of it is in history and replay runs no query. Its only effect is the answer, or the
/// update's acceptance or rejection. What the code itself writes to workflow data or to a
/// std.Io primitive (an Event, Condition, Queue, Mutex) can't be intercepted or undone: a
/// write that wakes a coroutine is reported (the wake still happens, as std.Io already
/// changed the primitive), and other writes are the handler's error.
///
/// The section belongs to the code it began in: outside any coroutine (queries, and updates
/// validated on delivery) or in one handler's coroutine (an update validated when a handler
/// registers its update handler). Everything here applies to that code alone, so a validator
/// blocked in a wait that can't be refused leaves the rest of the run as it was, and two
/// sections in different coroutines don't share anything. Every SDK call that would change
/// run state checks `WorkflowIo.refuse` first and does nothing; `emit` refuses as a backstop.
/// What the section's own code may use for itself is kept here, not in the run: the random
/// generator (in `io`), the query's memory (`Context.allocator`), the update being validated,
/// and the failures `ctx.fail` and futures record. Lives on the stack of `answerQuery` or
/// `startUpdate`.
const ReadOnlySection = struct {
    io: WorkflowIo.ReadOnly = .{},
    /// The query's memory, freed once its answer is sent; null in a validator.
    memory: ?Allocator = null,
    /// The update being validated and its handler; null in a query handler.
    update: ?*const Update = null,
    update_handler: ?UpdateHandler = null,
    pending_failure: ?PendingFailure = null,
    last_failure: ?*const Failure = null,
    /// `Context.propagated` in the query handler or validator (`handlerPropagated`); null
    /// for the run's.
    propagated: ?*const propagation.Values = null,

    /// The failure that describes the handler's or validator's error `err`: the one it chose
    /// with `ctx.fail` or `ctx.failWith`, or that of the future whose error it returned, as
    /// for an update handler's error (`Instance.failureFor`). Memory from `a`.
    fn failureOf(r: *const ReadOnlySection, inst: *const Instance, a: Allocator, err: anyerror) error{OutOfMemory}!Failure {
        switch (err) {
            error.ApplicationFailure => if (r.pending_failure) |p| return p.resolve(a, ""),
            error.ActivityFailed, error.SideEffectFailed, error.ChildWorkflowFailed, error.ChildWorkflowAlreadyStarted, error.ChildWorkflowInvalidVersioningOverride, error.ExternalWorkflowNotFound, error.ExternalWorkflowRequestFailed, error.SessionCreationFailed, error.NexusOperationFailed => if (inst.failureFor(r.last_failure)) |f| return f.*,
            else => {},
        }
        return failure_mod.fromError(a, err);
    }
};

/// The read-only section of the code running now, or null.
pub fn readOnly(inst: *const Instance) ?*ReadOnlySection {
    const io_section = inst.wio.currentReadOnly() orelse return null;
    return @alignCast(@fieldParentPtr("io", io_section));
}

/// The memory `Context.allocator` returns: the query's while its handler runs, otherwise the
/// run's.
pub fn allocator(inst: *Instance) Allocator {
    if (inst.readOnly()) |r| if (r.memory) |m| return m;
    return inst.arena();
}

/// The failure of a query, or the rejection of an update, whose handler or validator made a
/// call its `ReadOnlySection` refuses. `what` is "query handler" or "update validator".
fn readOnlyFailure(a: Allocator, what: []const u8, name: []const u8, call: []const u8) error{OutOfMemory}!Failure {
    return failure_mod.application(a, .{
        .message = try a.print("{s} for \"{s}\" called {s}, which query handlers and update validators may not call: they only read workflow state, so they must not start activities, timers, child workflows or other commands, or block", .{ what, name, call }),
        .type = "ReadOnlyViolation",
    });
}

// ---------------------------------------------------------------- workflow-local variables

/// One variable of `local_values`: its name, its type's identity (`workflow.LocalVar(T)`'s
/// `type_id`), and its box, which `workflow.LocalVar(T).set` overwrites in place.
pub const LocalValue = struct {
    name: []const u8,
    /// The address of a global that exists once per `T`. Not `@typeName(T)`: two types can
    /// share a name (a struct declared in a type-returning function, for each argument), and
    /// a box of one read as the other would be read or written past its end.
    type_id: *const anyopaque,
    value: *anyopaque,
};

/// The box of the variable named `name` with type identity `type_id`, or null if the run has
/// not set it.
pub fn localValue(inst: *const Instance, name: []const u8, type_id: *const anyopaque) ?*anyopaque {
    for (inst.local_values.items) |v| {
        if (v.type_id == type_id and std.mem.eql(u8, v.name, name)) return v.value;
    }
    return null;
}

/// Adds the variable `name` with type identity `type_id` (static) and its box `value` (arena
/// memory). `name` is copied; on error nothing is added and the copy is freed.
pub fn addLocalValue(inst: *Instance, name: []const u8, type_id: *const anyopaque, value: *anyopaque) error{OutOfMemory}!void {
    const a = inst.arena();
    const copy = try a.dupe(u8, name);
    errdefer a.free(copy);
    try inst.local_values.append(a, .{ .name = copy, .type_id = type_id, .value = value });
}

/// Whether the code running now may not set a workflow-local variable: a query handler or an
/// update validator (not in history), or a side-effect function (not run on replay). A set
/// there would leave the run with a value a replay of its history doesn't give it.
pub fn refuseLocalSet(inst: *Instance) bool {
    if (inst.side_effect) |m| if (m.fiber == inst.sched.currentFiber()) return true;
    return inst.wio.currentReadOnly() != null;
}

/// Which coroutine is inside a side-effect function; null `fiber` is code outside any
/// coroutine.
pub const SideEffectMarker = struct { fiber: ?*Scheduler.Fiber };

/// Marks the code running now as inside a side-effect function until `endSideEffect`, which
/// gets the returned previous marker and must be called (with `defer`) on every way out.
pub fn beginSideEffect(inst: *Instance) ?SideEffectMarker {
    const previous = inst.side_effect;
    inst.side_effect = .{ .fiber = inst.sched.currentFiber() };
    return previous;
}

pub fn endSideEffect(inst: *Instance, previous: ?SideEffectMarker) void {
    inst.side_effect = previous;
}

// ---------------------------------------------------------------- event-group scopes

/// One immutable frame on a coroutine's event-group scope stack. Arena memory.
pub const EventGroupNode = struct {
    scope_id: u64,
    parent: ?*const EventGroupNode,
    added: []const sdk_pb.EventGroupMarker,
    effective: []const sdk_pb.EventGroupMarker,
};

fn currentEventGroupNode(inst: *const Instance) ?*const EventGroupNode {
    const ptr = inst.wio.currentEventGroups() orelse return null;
    return @ptrCast(@alignCast(ptr));
}

fn currentEventGroupMarkers(inst: *const Instance) []const sdk_pb.EventGroupMarker {
    const node = inst.currentEventGroupNode() orelse return &.{};
    return node.effective;
}

fn eventGroupMarkerList(a: Allocator, markers: []const sdk_pb.EventGroupMarker) error{OutOfMemory}!std.ArrayList(sdk_pb.EventGroupMarker) {
    var list: std.ArrayList(sdk_pb.EventGroupMarker) = .empty;
    try list.appendSlice(a, markers);
    return list;
}

fn checkEventGroup(inst: *const Instance, comptime op: []const u8, comptime suffix: []const u8, g: workflow.EventGroup, index: usize) bool {
    if (g.id.len == 0) {
        inst.logger.warn(op ++ ": EventGroup.id is empty" ++ suffix, .{ .index = index });
        return false;
    }
    if (!std.unicode.utf8ValidateSlice(g.id)) {
        inst.logger.warn(op ++ ": EventGroup.id is not valid UTF-8" ++ suffix, .{ .index = index });
        return false;
    }
    if (!std.unicode.utf8ValidateSlice(g.label)) {
        inst.logger.warn(op ++ ": EventGroup.label is not valid UTF-8" ++ suffix, .{ .index = index, .EventGroupID = g.id });
        return false;
    }
    return true;
}

pub fn validateEventGroups(inst: *const Instance, comptime op: []const u8, groups: []const workflow.EventGroup) error{InvalidOptions}!void {
    for (groups, 0..) |g, i| {
        if (!inst.checkEventGroup(op, "", g, i)) return error.InvalidOptions;
    }
}

fn upsertLabelEventGroupMarker(a: Allocator, list: *std.ArrayList(sdk_pb.EventGroupMarker), g: workflow.EventGroup) error{OutOfMemory}!void {
    const id_copy = try a.dupe(u8, g.id);
    const label_payload: ?common.Payload = if (g.label.len == 0) null else try converter.toPayload(a, g.label);
    upsertEventGroupMarker(list, .{ .variant = .{ .label = .{
        .id = id_copy,
        .label = label_payload,
    } } });
}

fn mergeEventGroupMarkers(inst: *Instance, base: []const sdk_pb.EventGroupMarker, direct: []const workflow.EventGroup) error{OutOfMemory}!std.ArrayList(sdk_pb.EventGroupMarker) {
    const a = inst.arena();
    if (direct.len == 0) return eventGroupMarkerList(a, base);
    var list: std.ArrayList(sdk_pb.EventGroupMarker) = try .initCapacity(a, base.len + direct.len);
    list.appendSliceAssumeCapacity(base);
    for (direct) |g| try upsertLabelEventGroupMarker(a, &list, g);
    return list;
}

fn mergeEventGroupMarkersSlice(inst: *Instance, base: []const sdk_pb.EventGroupMarker, direct: []const workflow.EventGroup) error{OutOfMemory}![]const sdk_pb.EventGroupMarker {
    if (direct.len == 0) return base;
    return (try inst.mergeEventGroupMarkers(base, direct)).items;
}

fn warnInvalidEventGroups(inst: *const Instance, comptime op: []const u8, direct: []const workflow.EventGroup) void {
    for (direct, 0..) |g, i| {
        _ = inst.checkEventGroup(op, "; skipping invalid event group", g, i);
    }
}

fn mergeEventGroupMarkersLenient(inst: *Instance, comptime op: []const u8, base: []const sdk_pb.EventGroupMarker, direct: []const workflow.EventGroup) error{OutOfMemory}!std.ArrayList(sdk_pb.EventGroupMarker) {
    const a = inst.arena();
    if (direct.len == 0) return eventGroupMarkerList(a, base);
    var list: std.ArrayList(sdk_pb.EventGroupMarker) = try .initCapacity(a, base.len + direct.len);
    list.appendSliceAssumeCapacity(base);
    for (direct, 0..) |g, i| {
        if (!inst.checkEventGroup(op, "; skipping invalid event group", g, i)) continue;
        try upsertLabelEventGroupMarker(a, &list, g);
    }
    return list;
}

fn upsertEventGroupMarker(list: *std.ArrayList(sdk_pb.EventGroupMarker), marker: sdk_pb.EventGroupMarker) void {
    const vb = marker.variant.?;
    for (list.items) |*existing| {
        const va = existing.variant.?;
        if (std.meta.activeTag(va) != std.meta.activeTag(vb)) continue;
        const same = switch (va) {
            .label => |la| std.mem.eql(u8, la.id, vb.label.id),
            .inbound_event => |ea| ea.inbound_event_id == vb.inbound_event.inbound_event_id,
            .inbound_update => |ua| std.mem.eql(u8, ua.inbound_update_id, vb.inbound_update.inbound_update_id),
        };
        if (same) {
            existing.* = marker;
            return;
        }
    }
    list.appendAssumeCapacity(marker);
}

fn newEventGroupNode(
    a: Allocator,
    parent: ?*const EventGroupNode,
    scope_id: u64,
    added: []const sdk_pb.EventGroupMarker,
) error{OutOfMemory}!*const EventGroupNode {
    const effective = if (parent) |p| blk: {
        var out: std.ArrayList(sdk_pb.EventGroupMarker) = try .initCapacity(a, p.effective.len + added.len);
        out.appendSliceAssumeCapacity(p.effective);
        for (added) |m| upsertEventGroupMarker(&out, m);
        break :blk out.items;
    } else added;
    const node = try a.create(EventGroupNode);
    node.* = .{
        .scope_id = scope_id,
        .parent = parent,
        .added = added,
        .effective = effective,
    };
    return node;
}

/// Pushes an immutable event-group scope onto the calling coroutine's scope stack.
pub fn enterEventGroups(inst: *Instance, comptime op: []const u8, groups: []const workflow.EventGroup) workflow.EnterEventGroupError!workflow.EventGroupScope {
    if (inst.wio.refuse(op)) return error.ReadOnly;
    const fiber = inst.wio.scheduler.currentFiber() orelse {
        inst.logger.warn(op ++ ": called outside a workflow coroutine", .{});
        return error.ReadOnly;
    };
    if (inst.side_effect) |m| if (m.fiber == fiber) {
        inst.logger.warn(op ++ ": called inside a sideEffect or mutableSideEffect callback", .{});
        return error.ReadOnly;
    };
    if (groups.len == 0) return .{};

    try inst.validateEventGroups(op, groups);

    const a = inst.arena();
    var added: std.ArrayList(sdk_pb.EventGroupMarker) = try .initCapacity(a, groups.len);
    for (groups) |g| try upsertLabelEventGroupMarker(a, &added, g);

    const scope_id = inst.next_event_group_scope_id;
    const node = try newEventGroupNode(a, inst.currentEventGroupNode(), scope_id, added.items);
    inst.next_event_group_scope_id += 1;
    inst.wio.setCurrentEventGroups(node);
    return .{
        .instance = inst,
        .fiber_id = fiber.id,
        .scope_id = scope_id,
    };
}

/// Removes `scope_id` from `fiber_id`'s event-group scope stack. Returns true when exited (or
/// already absent), and false when called from another coroutine, from a read-only or
/// side-effect callback, or on out-of-memory.
pub fn exitEventGroupScope(inst: *Instance, fiber_id: u32, scope_id: u64) bool {
    if (scope_id == 0) return true;
    if (inst.wio.refuse("EventGroupScope.exit")) return false;
    const cur = inst.wio.scheduler.currentFiber();
    if (cur == null or cur.?.id != fiber_id) {
        inst.logger.warn("EventGroupScope.exit: called from another coroutine; scope left active", .{});
        return false;
    }
    if (inst.side_effect) |m| if (m.fiber == cur) {
        inst.logger.warn("EventGroupScope.exit: called inside a sideEffect or mutableSideEffect callback; scope left active", .{});
        return false;
    };
    const head = inst.currentEventGroupNode() orelse return true;
    if (head.scope_id == scope_id) {
        inst.wio.setCurrentEventGroups(head.parent);
        return true;
    }
    var depth: usize = 0;
    var it: ?*const EventGroupNode = head;
    const target = while (it) |n| : (it = n.parent) {
        if (n.scope_id == scope_id) break n;
        depth += 1;
    } else return true;

    const a = inst.arena();
    const above = a.alloc(*const EventGroupNode, depth) catch {
        inst.task_failure = "out of memory exiting event group scope";
        return false;
    };
    defer a.free(above);
    it = head;
    for (above) |*slot| {
        const n = it.?;
        slot.* = n;
        it = n.parent;
    }

    var rebuilt: ?*const EventGroupNode = target.parent;
    var i = above.len;
    while (i > 0) {
        i -= 1;
        rebuilt = newEventGroupNode(a, rebuilt, above[i].scope_id, above[i].added) catch {
            inst.task_failure = "out of memory exiting event group scope";
            return false;
        };
    }
    inst.wio.setCurrentEventGroups(rebuilt);
    return true;
}

// ---------------------------------------------------------------- stack trace query

/// The query type Temporal's UI and CLI send to show where a running workflow waits. The
/// worker answers it for every workflow with `stackTrace`, unless the workflow registered a
/// handler of its own for it.
pub const stack_trace_query = "__stack_trace";

/// The query type Temporal's UI sends to show where a running workflow waits, with the source
/// around each place. The worker answers it for every workflow with `enhancedStackTrace`; no
/// handler can be registered for it (`workflow.reservedQueryError`).
pub const enhanced_stack_trace_query = "__enhanced_stack_trace";

/// The query type Temporal's UI sends to list a workflow's handlers. The worker answers it
/// for every workflow with `workflowMetadata`; no handler can be registered for it.
pub const workflow_metadata_query = "__temporal_workflow_metadata";

/// The answer to the `__stack_trace` query: a line naming the workflow and how many
/// coroutines it has, then an entry per live coroutine in the order they started, each a
/// line saying which coroutine it is and what it waits on, followed by its call sites in
/// workflow code (see `call_sites`). Once the workflow has closed, the answer says so in one
/// line instead. Memory comes from `out`.
///
/// The text is at most `max_stack_trace_bytes` long (`stack_trace_limit`), so that a run
/// with thousands of coroutines still gets an answer under the server's gRPC message limit
/// (the JSON payload is at most about twice the text). The header still counts every
/// coroutine; entries are written in start order until the next one would pass the limit,
/// and the coroutines after it aren't unwound. The answer's last line then says how many
/// were left out: "N more coroutines not shown: the answer is limited to L bytes".
///
/// Read-only: it reads the coroutines' recorded waits and unwinds their stacks, and changes
/// nothing, so a replayed run answers as the run that first got there did. Recording costs
/// each wait a few stores (`WorkflowIo.Wait.Reason` and `Task.waiting_on`), and an activity's
/// wait a copy of up to `max_wait_name` bytes of its type to the waiting coroutine's stack; it
/// allocates nothing, so a long run grows no more for it. Stacks are unwound and looked up in
/// debug info only when the query arrives, and only once a read of the debug info has ended
/// in the process (`call_sites.Lookup`): the process's first read takes seconds under load,
/// and a query answered inside a workflow task that waited for it could outlast the workflow
/// task timeout. Before then each coroutine's entry says the debug info is still being read
/// (`call_sites.debug_info_loading`), and the read is started if nothing has started it. From
/// the lookups to the end of the answer, `Scheduler.sdk_work` marks the time as SDK work,
/// which the worker's deadlock detection doesn't count: it isn't workflow code. The stack
/// trace text of a failed workflow, signal handler or update is built under the same mark
/// (`failureTraceText`), also only once a read has ended. When workflow code asks for the
/// answer from its own coroutine (an interceptor calling `WorkflowInbound.Next.handleQuery`),
/// the flag stays clear and the time counts as its own.
fn stackTrace(inst: *Instance, out: Allocator) error{OutOfMemory}![]const u8 {
    var text: std.Io.Writer.Allocating = .init(out);
    errdefer text.deinit();
    inst.writeStackTrace(out, &text) catch |err| switch (err) {
        error.OutOfMemory, error.WriteFailed => return error.OutOfMemory,
    };
    return text.toOwnedSlice() catch return error.OutOfMemory;
}

/// The text of the `__stack_trace` answer holds at most this many bytes (see `stackTrace`).
pub const max_stack_trace_bytes: usize = 256 * 1024;

/// Bytes of `stack_trace_limit` kept for the line saying how many coroutines were left out.
const stack_trace_closing_reserve = 128;

fn writeStackTrace(inst: *Instance, out: Allocator, text: *std.Io.Writer.Allocating) (error{OutOfMemory} || std.Io.Writer.Error)!void {
    const w = &text.writer;
    if (inst.finished) {
        const how = switch (inst.root_outcome orelse return w.print("workflow \"{f}\" has closed: no coroutine is waiting\n", .{call_sites.text(inst.info.workflow_type)})) {
            .completed => "completed",
            .continued_as_new => "continued as new",
            .failed => |err| if (err == error.Canceled) "been canceled" else "failed",
        };
        return w.print("workflow \"{f}\" has {s} and closed: no coroutine is waiting\n", .{ call_sites.text(inst.info.workflow_type), how });
    }
    var count: usize = 0;
    var it = inst.sched.firstLive();
    while (it) |f| : (it = f.live_next) count += 1;
    try w.print("workflow \"{f}\": {d} coroutine{s}\n", .{ call_sites.text(inst.info.workflow_type), count, if (count == 1) "" else "s" });

    // Looking up call sites in debug info isn't workflow code, so the deadlock detector
    // doesn't count it. Workflow code can ask for the answer itself (an interceptor calling
    // `WorkflowInbound.Next.handleQuery`); then the time is the workflow code's, and the flag
    // stays clear, as it must while a fiber runs.
    const sdk_work = inst.sched.currentFiber() == null;
    if (sdk_work) inst.sched.sdk_work.store(true, .release);
    defer if (sdk_work) inst.sched.sdk_work.store(false, .release);
    var lookup = try call_sites.Lookup.init(out);
    defer lookup.deinit();
    const entries_end = inst.stack_trace_limit -| stack_trace_closing_reserve;
    var shown: usize = 0;
    it = inst.sched.firstLive();
    while (it) |f| : (it = f.live_next) {
        const start = text.written().len;
        try w.print("\ncoroutine {d} \"{f}\", ", .{ f.id, call_sites.text(f.name) });
        try inst.writeCoroutineRole(w, f);
        const task: ?*const WorkflowIo.Task = @ptrCast(@alignCast(f.user));
        const wait = if (task) |t| t.waiting_on else null;
        if (f.state != .blocked) {
            try w.writeAll(", is ready to run\n");
        } else if (wait) |wt| {
            try w.print(", waits on {f}\n", .{wt.reason});
        } else {
            try w.writeAll(", waits\n");
        }
        try call_sites.write(&lookup, w, f, "  ");
        if (text.written().len > entries_end) {
            text.shrinkRetainingCapacity(start);
            break;
        }
        shown += 1;
    }
    if (shown < count) {
        const left = count - shown;
        try w.print("\n{d} more coroutine{s} not shown: the answer is limited to {d} bytes\n", .{ left, if (left == 1) "" else "s", inst.stack_trace_limit });
    }
}

/// The answer to the `__enhanced_stack_trace` query (`workflow.EnhancedStackTrace`): a stack
/// per live coroutine, in the order and set `__stack_trace` lists them, each holding the
/// call sites `call_sites.write` writes for it; and the excerpts of the source files those
/// are in that the worker can read (`call_sites.excerpts`). A closed workflow has no stacks.
/// Memory comes from `out`.
///
/// Read-only, marked as SDK work, and never waiting for a read of the debug info, as
/// `stackTrace`: before a read has ended, each stack has no locations and there are no
/// sources. The source files are read inside the same mark.
fn enhancedStackTrace(inst: *Instance, out: Allocator) error{OutOfMemory}!workflow.EnhancedStackTrace {
    const T = workflow.EnhancedStackTrace;
    var trace: T = .{ .sdk = .{ .name = sdk_name, .version = sdk_version } };
    if (inst.finished) return trace;

    const sdk_work = inst.sched.currentFiber() == null;
    if (sdk_work) inst.sched.sdk_work.store(true, .release);
    defer if (sdk_work) inst.sched.sdk_work.store(false, .release);
    var lookup = try call_sites.Lookup.init(out);
    defer lookup.deinit();

    var count: usize = 0;
    var it = inst.sched.firstLive();
    while (it) |f| : (it = f.live_next) count += 1;
    const stacks = try out.alloc(T.Stack, count);
    // The lines of the call sites in each file, by file, in the order the files first appear.
    var lines: std.array_hash_map.String(std.ArrayList(u32)) = .empty;
    it = inst.sched.firstLive();
    var i: usize = 0;
    while (it) |f| : ({
        it = f.live_next;
        i += 1;
    }) {
        const found = try call_sites.locations(&lookup, out, f);
        const locations = try out.alloc(T.Location, found.len);
        for (found, locations) |loc, *l| {
            l.* = .{
                .file_path = loc.file_path,
                .line = std.math.cast(i32, loc.line) orelse std.math.maxInt(i32),
                .column = std.math.cast(i32, loc.column) orelse std.math.maxInt(i32),
                .function_name = loc.function_name,
            };
            if (loc.line == 0) continue;
            const entry = try lines.getOrPut(out, loc.file_path);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.append(out, loc.line);
        }
        stacks[i] = .{ .locations = locations };
    }
    trace.stacks = stacks;

    var scratch: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer scratch.deinit();
    var budget: usize = call_sites.max_excerpt_bytes;
    for (lines.keys(), lines.values()) |path, file_lines| {
        const excerpts = try call_sites.excerpts(out, &scratch, path, file_lines.items, &budget) orelse continue;
        const slices = try out.alloc(T.FileSlice, excerpts.len);
        for (excerpts, slices) |e, *slice| slice.* = .{ .line_offset = e.line_offset, .content = e.content };
        try trace.sources.map.put(out, path, slices);
    }
    return trace;
}

const sdk_name = @import("../bridge/Connection.zig").default_client_name;
const sdk_version: []const u8 = @import("build_options").version;

/// Description of the built-in queries in `workflowMetadata`'s answer.
const stack_trace_description = "Where each coroutine of the workflow waits, as text.";
const enhanced_stack_trace_description = "Where each coroutine of the workflow waits, as locations with the source around them.";
const workflow_metadata_description = "The workflow's type and its query, signal and update handlers with their descriptions.";

/// The answer to the `__temporal_workflow_metadata` query: the workflow type, and the name
/// and description of every query handler in `queries` with the three queries the worker
/// answers itself (a handler registered for `__stack_trace` given with its own description),
/// every signal handler in `signal_handlers` (signal channels included), and every update
/// handler in `update_handlers`, each list sorted by name in byte order. Dynamic handlers
/// aren't listed. `current_details` is the value last set with `setCurrentDetails`.
/// Read-only; memory comes from `out`. Names, descriptions and the current details that
/// aren't valid UTF-8 have U+FFFD for each bad byte, as protobuf strings must be valid UTF-8.
fn workflowMetadata(inst: *const Instance, out: Allocator) error{OutOfMemory}!proto.temporal.api.sdk.v1.WorkflowMetadata {
    const Definition = proto.temporal.api.sdk.v1.WorkflowInteractionDefinition;
    var queries: std.ArrayList(Definition) = try .initCapacity(out, inst.queries.count() + 3);
    if (!inst.queries.contains(stack_trace_query)) queries.appendAssumeCapacity(.{ .name = stack_trace_query, .description = stack_trace_description });
    queries.appendAssumeCapacity(.{ .name = enhanced_stack_trace_query, .description = enhanced_stack_trace_description });
    queries.appendAssumeCapacity(.{ .name = workflow_metadata_query, .description = workflow_metadata_description });
    for (inst.queries.keys(), inst.queries.values()) |name, h| {
        // `rootHandleQuery` answers these two first; no registration reaches the table.
        if (std.mem.eql(u8, name, enhanced_stack_trace_query) or std.mem.eql(u8, name, workflow_metadata_query)) continue;
        queries.appendAssumeCapacity(try definition(out, name, h.description));
    }
    var signals: std.ArrayList(Definition) = try .initCapacity(out, inst.signal_handlers.count());
    for (inst.signal_handlers.keys(), inst.signal_handlers.values()) |name, h| signals.appendAssumeCapacity(try definition(out, name, h.description));
    var updates: std.ArrayList(Definition) = try .initCapacity(out, inst.update_handlers.count());
    for (inst.update_handlers.keys(), inst.update_handlers.values()) |name, h| updates.appendAssumeCapacity(try definition(out, name, h.description));
    for ([_][]Definition{ queries.items, signals.items, updates.items }) |list| std.mem.sortUnstable(Definition, list, {}, definitionLessThan);
    return .{
        .definition = .{
            .type = try call_sites.validUtf8(out, inst.info.workflow_type),
            .query_definitions = queries,
            .signal_definitions = signals,
            .update_definitions = updates,
        },
        .current_details = try call_sites.validUtf8(out, inst.current_details),
    };
}

/// Replaces the run's current details with a copy of `details` (which may alias the current
/// value); empty clears them. Run state, not a command: nothing is emitted. Refused in a
/// read-only section, since a value set there would be missing on a run rebuilt from history.
/// On `error.OutOfMemory` the previous value stays.
pub fn setCurrentDetails(inst: *Instance, details: []const u8) error{OutOfMemory}!void {
    if (inst.wio.refuse("setCurrentDetails")) return;
    // Copy before freeing: a failed copy leaves the old value, and `details` may alias it.
    const copy: []u8 = if (details.len == 0) &.{} else try inst.gpa.dupe(u8, details);
    inst.gpa.free(inst.current_details);
    inst.current_details = copy;
}

fn definition(out: Allocator, name: []const u8, description: []const u8) error{OutOfMemory}!proto.temporal.api.sdk.v1.WorkflowInteractionDefinition {
    return .{ .name = try call_sites.validUtf8(out, name), .description = try call_sites.validUtf8(out, description) };
}

fn definitionLessThan(_: void, a: proto.temporal.api.sdk.v1.WorkflowInteractionDefinition, b: proto.temporal.api.sdk.v1.WorkflowInteractionDefinition) bool {
    return std.mem.order(u8, a.name, b.name) == .lt;
}

/// Which part of the workflow coroutine `f` runs.
fn writeCoroutineRole(inst: *const Instance, w: *std.Io.Writer, f: *const Scheduler.Fiber) std.Io.Writer.Error!void {
    if (inst.root) |root| if (root.fiber == f) return w.writeAll("the workflow function");
    for (inst.handlers.items) |run| if (run.task.fiber == f) return switch (run.kind) {
        .signal => w.print("signal handler \"{f}\"", .{call_sites.text(run.name)}),
        .update => |u| w.print("update handler \"{f}\" (update ID {f})", .{ call_sites.text(run.name), call_sites.text(u.update.id) }),
    };
    const task: *const WorkflowIo.Task = @ptrCast(@alignCast(f.user orelse return w.writeAll("a coroutine")));
    return w.writeAll(switch (task.kind) {
        .future => "started with io.async or io.concurrent",
        .group => "started in a std.Io.Group",
        .detached => "a coroutine",
    });
}

// ---------------------------------------------------------------- signals

/// Registers `handler` for signals called `name`, replacing any handler registered under it,
/// then starts a handler coroutine for each buffered signal of that name, in arrival order.
/// Called from a coroutine, those handlers run until each returns or first blocks before
/// this returns (`runStartedHandlersFirst`; on replay of a task recorded without
/// `SdkFlag.buffered_handlers_run_first`, they run once the caller blocks).
/// `name` and the handler's context must outlive the run. `context_addr` is checked as in
/// `setQueryHandler`: a handler coroutine can run after the registering coroutine returned.
pub fn setSignalHandler(inst: *Instance, name: []const u8, handler: SignalHandler, context_addr: ?usize) error{ OutOfMemory, SignalContextOnStack }!void {
    // Registering can start buffered signals' handler coroutines.
    if (inst.wio.refuse("setSignalHandler")) return;
    if (context_addr) |addr| if (inst.sched.onLiveStack(addr)) {
        inst.logger.warn("setSignalHandler: the handler context points into a workflow coroutine's stack, which is gone once that coroutine returns; allocate it with ctx.allocator()", .{ .SignalName = name });
        return error.SignalContextOnStack;
    };
    try inst.signal_handlers.put(inst.arena(), name, handler);
    // Nothing between the first start and `runStartedHandlersFirst` may switch coroutines:
    // the handlers must be the tail of the ready queue.
    const first = inst.handlers.items.len;
    var i: usize = 0;
    while (i < inst.buffered_signals.items.len) {
        const signal = inst.buffered_signals.items[i];
        if (!std.mem.eql(u8, signal.name, name)) {
            i += 1;
            continue;
        }
        _ = inst.buffered_signals.orderedRemove(i);
        try inst.startSignalHandler(handler, signal);
    }
    inst.runStartedHandlersFirst(first, .buffered_handlers_run_first);
}

/// Registers `handler` for signals with no handler registered for their name, replacing any
/// earlier one, then starts a handler coroutine for each buffered signal, in arrival order,
/// which run first as in `setSignalHandler`. The handler's context must outlive the run;
/// `context_addr` is checked as in `setSignalHandler`.
pub fn setDynamicSignalHandler(inst: *Instance, handler: SignalHandler, context_addr: ?usize) error{ OutOfMemory, SignalContextOnStack }!void {
    if (inst.wio.refuse("setDynamicSignalHandler")) return;
    if (context_addr) |addr| if (inst.sched.onLiveStack(addr)) {
        inst.logger.warn("setDynamicSignalHandler: the handler context points into a workflow coroutine's stack, which is gone once that coroutine returns; allocate it with ctx.allocator()", .{});
        return error.SignalContextOnStack;
    };
    inst.dynamic_signal_handler = handler;
    // Starting a handler only spawns its coroutine, so nothing is buffered meanwhile.
    const buffered = inst.buffered_signals.items;
    inst.buffered_signals = .empty;
    const first = inst.handlers.items.len;
    for (buffered) |signal| try inst.startSignalHandler(handler, signal);
    inst.runStartedHandlersFirst(first, .buffered_handlers_run_first);
}

/// Creates a signal channel and registers it as the handler for signals called `name` (which
/// must outlive the run), as `setSignalHandler` would. Each signal of that name runs the
/// inbound interceptors and `decode` in a handler coroutine of its own, which appends the
/// decoded arguments to the channel; buffered signals of that name start theirs here and,
/// as in `setSignalHandler`, have appended theirs when this returns.
/// `ch` is arena memory the caller allocated.
pub fn createSignalChannel(inst: *Instance, name: []const u8, ch: *SignalChannel, decode: SignalDecode) error{OutOfMemory}!void {
    ch.* = .{ .inst = inst, .name = name };
    if (inst.wio.refuse("signalChannel")) return;
    try inst.signal_channels.append(inst.arena(), ch);
    inst.setSignalHandler(name, .{ .context = ch, .decode = decode, .call = SignalChannel.handlerCall }, null) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.SignalContextOnStack => unreachable, // no context address is checked
    };
}

/// The channel registered for signals called `name` whose arguments `decode` decodes, or null
/// if another handler (or a channel of other argument types) handles them, or none does.
pub fn signalChannelFor(inst: *Instance, name: []const u8, decode: SignalDecode) ?*SignalChannel {
    const handler = inst.signal_handlers.get(name) orelse return null;
    if (handler.call != SignalChannel.handlerCall or handler.decode != decode) return null;
    return @ptrCast(@alignCast(@constCast(handler.context)));
}

/// Sets the versioning behavior sent with each completion from now on.
pub fn setVersioningBehavior(inst: *Instance, behavior: workflow.VersioningBehavior) void {
    if (inst.wio.refuse("setVersioningBehavior")) return;
    inst.versioning_behavior = behavior;
}

/// Unregisters the handler (or channel) for signals called `name`, if any. Later signals of
/// that name go to the dynamic handler, or are buffered. Handler coroutines already started
/// run to completion, and a channel keeps the signals it already took.
pub fn removeSignalHandler(inst: *Instance, name: []const u8) void {
    if (inst.wio.refuse("removeSignalHandler")) return;
    _ = inst.signal_handlers.orderedRemove(name);
}

/// Unregisters the dynamic signal handler, if any: later signals with no handler of their own
/// are buffered. Handler coroutines already started run to completion.
pub fn removeDynamicSignalHandler(inst: *Instance) void {
    if (inst.wio.refuse("removeDynamicSignalHandler")) return;
    inst.dynamic_signal_handler = null;
}

/// The signals nothing has taken: buffered ones and those still unread in a channel, oldest
/// first. Allocated in `a`.
fn unhandledSignals(inst: *Instance, a: Allocator) error{OutOfMemory}![]*const Signal {
    var all: std.ArrayList(*const Signal) = .empty;
    try all.appendSlice(a, inst.buffered_signals.items);
    for (inst.signal_channels.items) |ch| for (ch.items.items[ch.head..]) |item| try all.append(a, item.signal);
    // A signal on its way to a channel, whose handler coroutine hasn't appended it yet.
    for ([_][]const *HandlerRun{ inst.handlers.items, inst.held_handlers.items }) |runs| for (runs) |run| switch (run.kind) {
        .signal => |s| if (!run.taken and SignalChannel.isHandler(s.handler)) try all.append(a, s.signal),
        .update => {},
    };
    std.mem.sort(*const Signal, all.items, {}, struct {
        fn lessThan(_: void, l: *const Signal, r: *const Signal) bool {
            return l.arrival < r.arrival;
        }
    }.lessThan);
    return all.items;
}

/// The distinct names of the signals nothing has taken (buffered, or unread in a channel), in
/// the order each name first arrived. Allocated in `a`; the names are arena memory of the run.
pub fn unhandledSignalNames(inst: *Instance, a: Allocator) error{OutOfMemory}![]const []const u8 {
    var names: std.ArrayList([]const u8) = .empty;
    outer: for (try inst.unhandledSignals(a)) |signal| {
        for (names.items) |n| if (std.mem.eql(u8, n, signal.name)) continue :outer;
        try names.append(a, signal.name);
    }
    return names.items;
}

/// Copies a SignalWorkflow job into the arena and starts its handler, or buffers it until a
/// handler for its name is registered.
fn deliverSignal(inst: *Instance, job: *const act_pb.SignalWorkflow) !void {
    if (inst.finished) return;
    if (std.mem.eql(u8, job.signal_name, session_opened_signal)) return inst.openSession(job.input.items);
    const a = inst.arena();
    const args = try a.alloc(converter.Payload, job.input.items.len);
    for (job.input.items, args) |p, *d| d.* = try p.dupe(a);
    const signal = try a.create(Signal);
    signal.* = .{
        .name = try a.dupe(u8, job.signal_name),
        .args = args,
        .header = try .fromEntries(a, job.headers.items),
        .arrival = inst.signals_delivered,
        .originating_event_id = job.originating_event_id,
    };
    inst.signals_delivered += 1;
    if (inst.signal_handlers.get(signal.name)) |handler| return inst.startSignalHandler(handler, signal);
    if (inst.dynamic_signal_handler) |handler| return inst.startSignalHandler(handler, signal);
    try inst.buffered_signals.append(a, signal);
}

/// Handles the opened signal of a session's creation activity: the session that is still
/// waiting with that ID gets its host. Other signals (a stale or duplicate one) are dropped.
fn openSession(inst: *Instance, payloads: []const converter.Payload) error{OutOfMemory}!void {
    const a = inst.arena();
    const opened = (converter.fromPayloads(struct { SessionOpened }, a, payloads) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        inst.logger.warn("dropping a session opened signal whose argument doesn't decode", .{ .error_name = err });
        return;
    })[0];
    for (inst.sessions.items) |s| if (!s.opened and !s.closed and std.mem.eql(u8, s.id, opened.session_id)) {
        s.task_queue = try a.dupe(u8, opened.task_queue);
        s.host_name = try a.dupe(u8, opened.host_name);
        s.opened = true;
        return;
    };
}

/// Spawns the signal's handler coroutine, which runs the inbound interceptors and then the
/// handler. A signal whose arguments don't decode is dropped there, the same way on replay.
fn startSignalHandler(inst: *Instance, handler: SignalHandler, signal: *const Signal) error{OutOfMemory}!void {
    const run = try inst.arena().create(HandlerRun);
    run.* = .{
        .inst = inst,
        .name = signal.name,
        .kind = .{ .signal = .{ .handler = handler, .signal = signal } },
        .propagated = try inst.handlerPropagated(inst.arena(), signal.header, "a signal"),
    };
    try inst.startHandler(run);
}

// ---------------------------------------------------------------- updates

/// Registers `handler` for updates called `name`, replacing any handler registered under it,
/// then delivers each buffered update of that name to it, in arrival order. `name` and the
/// handler's context must outlive the run; `context_addr` is checked as in `setQueryHandler`.
pub fn setUpdateHandler(inst: *Instance, name: []const u8, handler: UpdateHandler, context_addr: ?usize) error{ OutOfMemory, UpdateContextOnStack }!void {
    // Registering can validate and accept buffered updates and start their coroutines.
    if (inst.wio.refuse("setUpdateHandler")) return;
    if (context_addr) |addr| if (inst.sched.onLiveStack(addr)) {
        inst.logger.warn("setUpdateHandler: the handler context points into a workflow coroutine's stack, which is gone once that coroutine returns; allocate it with ctx.allocator()", .{ .UpdateName = name });
        return error.UpdateContextOnStack;
    };
    try inst.update_handlers.put(inst.arena(), name, handler);
    // Searched from the start each time: a handler that runs in `startUpdate` can register
    // handlers itself, which takes their updates out of the list.
    while (for (inst.buffered_updates.items, 0..) |update, i| {
        if (std.mem.eql(u8, update.name, name)) break i;
    } else null) |i| {
        const update = inst.buffered_updates.orderedRemove(i);
        try inst.startUpdate(handler, update);
    }
}

/// Copies a DoUpdate job into the arena and starts it, or buffers it until a handler for its
/// name is registered. Once the workflow has finished nothing would run its handler, so the
/// update is rejected.
fn deliverUpdate(inst: *Instance, job: *const act_pb.DoUpdate) !void {
    const a = inst.arena();
    const protocol_instance_id = try a.dupe(u8, job.protocol_instance_id);
    const result_context = if (job.propagated_nexus_serialization_context) |n| try inst.propagatedContext(n) else null;
    if (inst.finished) return inst.respondToUpdate(protocol_instance_id, result_context, .{ .rejected = try failure_mod.application(a, .{
        .message = try a.print("update \"{s}\" arrived after workflow \"{s}\" finished", .{ job.name, inst.info.workflow_type }),
        .type = "WorkflowFinished",
    }) });
    const args = try a.alloc(converter.Payload, job.input.items.len);
    for (job.input.items, args) |p, *d| d.* = try p.dupe(a);
    const update = try a.create(Update);
    update.* = .{
        .id = try a.dupe(u8, job.id),
        .protocol_instance_id = protocol_instance_id,
        .name = try a.dupe(u8, job.name),
        .args = args,
        .header = try .fromEntries(a, job.headers.items),
        .run_validator = job.run_validator,
        .result_context = result_context,
    };
    if (inst.update_handlers.get(update.name)) |handler| return inst.startUpdate(handler, update);
    if (inst.dynamic_update_handler) |handler| return inst.startUpdate(handler, update);
    try inst.buffered_updates.append(a, update);
}

/// Registers `handler` for updates with no handler registered for their name, replacing any
/// earlier one, then delivers each buffered update to it, in arrival order. The handler's
/// context must outlive the run; `context_addr` is checked as in `setUpdateHandler`.
pub fn setDynamicUpdateHandler(inst: *Instance, handler: UpdateHandler, context_addr: ?usize) error{ OutOfMemory, UpdateContextOnStack }!void {
    if (inst.wio.refuse("setDynamicUpdateHandler")) return;
    if (context_addr) |addr| if (inst.sched.onLiveStack(addr)) {
        inst.logger.warn("setDynamicUpdateHandler: the handler context points into a workflow coroutine's stack, which is gone once that coroutine returns; allocate it with ctx.allocator()", .{});
        return error.UpdateContextOnStack;
    };
    inst.dynamic_update_handler = handler;
    // Taken one at a time, with the handler looked up again: a handler that runs in
    // `startUpdate` can register handlers itself, which take their updates out of the list.
    while (inst.buffered_updates.items.len > 0) {
        const update = inst.buffered_updates.orderedRemove(0);
        try inst.startUpdate(inst.update_handlers.get(update.name) orelse inst.dynamic_update_handler.?, update);
    }
}

/// Validates the update through the inbound interceptors, which end in decoding its
/// arguments and running its validator: an error rejects it. Skipped on replay, where every
/// update in history was accepted. Otherwise accepts it, spawns its handler coroutine and
/// runs it until it first blocks (`runAcceptedHandler`), so the next update's validator sees
/// what that first segment changed.
fn startUpdate(inst: *Instance, handler: UpdateHandler, update: *const Update) error{OutOfMemory}!void {
    const a = inst.arena();
    const propagated = try inst.handlerPropagated(a, update.header, "an update");
    if (update.run_validator) {
        var section: ReadOnlySection = .{ .update = update, .update_handler = handler, .propagated = propagated };
        inst.wio.beginReadOnly(&section.io);
        const result = inst.inboundNext().validateUpdate(update.input(&inst.converter_context));
        inst.wio.endReadOnly(&section.io);
        if (section.io.refused) |call| return inst.respondToUpdate(update.protocol_instance_id, update.result_context, .{ .rejected = try readOnlyFailure(a, "update validator", update.name, call) });
        result catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return inst.respondToUpdate(update.protocol_instance_id, update.result_context, .{ .rejected = try inst.sendFailure(a, update.responseContext(inst), err, try section.failureOf(inst, a, err)) }),
        };
    }
    try inst.respondToUpdate(update.protocol_instance_id, update.result_context, .{ .accepted = .{} });
    inst.accepted_update = true;
    const run = try a.create(HandlerRun);
    run.* = .{ .inst = inst, .name = update.name, .kind = .{ .update = .{ .handler = handler, .update = update } }, .propagated = propagated };
    const held = inst.holding_handlers;
    try inst.startHandler(run);
    if (!held) inst.runAcceptedHandler(run);
}

/// Runs the just-spawned handler coroutine of an accepted update until it first blocks or
/// returns, when `SdkFlag.update_handlers_run_first` applies. Outside any coroutine (a
/// DoUpdate job), the ready coroutines ahead of it run first, in order: the signal handlers
/// started earlier in the activation. Coroutines those handlers and earlier updates' handlers
/// wake or start wait for `runUntilQuiet` (`WorkflowIo.runThrough`). Inside one (`setUpdateHandler` or
/// `setDynamicUpdateHandler` delivering buffered updates), it runs before the registering
/// coroutine goes on. Not by `run_validator`: on replay core sends it false, and the
/// handler must run at the same point as it did live.
fn runAcceptedHandler(inst: *Instance, run: *HandlerRun) void {
    if (inst.evicting) return;
    if (inst.sched.currentFiber() == null) {
        // The conditions under which `activate` runs no coroutines.
        if (inst.task_failure != null or inst.wio.start_failure != null or inst.finished) return;
        if (!inst.hasSdkFlag(.update_handlers_run_first)) return;
        inst.wio.runThrough(run.task);
    } else {
        if (!inst.hasSdkFlag(.update_handlers_run_first)) return;
        inst.wio.runFirst(run.task);
    }
}

/// Rejects the updates no handler was registered for while the activation's coroutines ran,
/// in arrival order. Core needs every update accepted or rejected in the completion of the
/// activation that delivered it.
fn rejectUnhandledUpdates(inst: *Instance) error{OutOfMemory}!void {
    if (inst.buffered_updates.items.len == 0) return;
    const a = inst.arena();
    const names = try std.mem.join(a, ", ", inst.update_handlers.keys());
    for (inst.buffered_updates.items) |update| try inst.respondToUpdate(update.protocol_instance_id, update.result_context, .{ .rejected = try failure_mod.application(a, .{
        .message = try a.print("update \"{s}\" is not registered on workflow \"{s}\"; registered updates: [{s}]", .{ update.name, inst.info.workflow_type, names }),
        .type = "UpdateNotRegistered",
    }) });
    inst.buffered_updates.clearRetainingCapacity();
}

/// Emits an update response; `context`, when set, is what the worker's codecs code it with
/// (`updateResponseCodecContext`).
fn respondToUpdate(inst: *Instance, protocol_instance_id: []const u8, context: ?*const converter.Context, response: cmd_pb.UpdateResponse.response_union) error{OutOfMemory}!void {
    if (context != null) try inst.update_response_contexts.ensureUnusedCapacity(inst.arena(), 1);
    const emitted = inst.commands.items.len;
    try inst.emit(.{ .variant = .{ .update_response = .{
        .protocol_instance_id = protocol_instance_id,
        .response = response,
    } } });
    if (context) |c| if (inst.commands.items.len > emitted)
        inst.update_response_contexts.appendAssumeCapacity(.{ .protocol_instance_id = protocol_instance_id, .context = c });
}

/// The context the worker's codecs code the activation's `update_response` for
/// `protocol_instance_id` with, when it is not the run's: that of an update whose task
/// carried a propagated Nexus context. Null otherwise. Valid until the next activation.
pub fn updateResponseCodecContext(inst: *const Instance, protocol_instance_id: []const u8) ?*const converter.Context {
    for (inst.update_response_contexts.items) |r| if (std.mem.eql(u8, r.protocol_instance_id, protocol_instance_id)) return r.context;
    return null;
}

/// A context with the run's namespace and propagated values and the Nexus operation `n`
/// names, with `n`'s strings copied, in the run's arena.
fn propagatedContext(inst: *Instance, n: proto.temporal.api.nexus.v1.PropagatedSerializationContext) error{OutOfMemory}!*const converter.Context {
    const a = inst.arena();
    const context = try a.create(converter.Context);
    context.* = .{ .values = &inst.propagated, .namespace = inst.namespace, .nexus = .{
        .endpoint = try a.dupe(u8, n.endpoint),
        .service = try a.dupe(u8, n.service),
        .operation = try a.dupe(u8, n.operation),
    } };
    return context;
}

/// Spawns a handler coroutine for `run` and tracks it in `handlers`, or holds it until
/// `releaseHandlers`.
fn startHandler(inst: *Instance, run: *HandlerRun) error{OutOfMemory}!void {
    const a = inst.arena();
    if (inst.holding_handlers) return inst.held_handlers.append(a, run);
    const implicit_marker: ?sdk_pb.EventGroupMarker = switch (run.kind) {
        .signal => |s| if (s.signal.originating_event_id > 0) .{ .variant = .{ .inbound_event = .{
            .inbound_event_id = s.signal.originating_event_id,
        } } } else null,
        .update => |u| if (u.update.id.len > 0) .{ .variant = .{ .inbound_update = .{
            .inbound_update_id = u.update.id,
        } } } else null,
    };
    const implicit_event_groups = if (implicit_marker) |m|
        try newEventGroupNode(a, null, 0, try a.dupe(sdk_pb.EventGroupMarker, &.{m}))
    else
        null;
    try inst.handlers.ensureUnusedCapacity(a, 1);
    run.task = inst.wio.spawn(@tagName(run.kind), handlerMain, .{ inst, run }) catch |err| {
        inst.logger.warn("starting a handler coroutine failed", .{ .HandlerName = run.name, .error_name = err });
        return error.OutOfMemory;
    };
    run.task.inherited = run.propagated;
    run.task.event_groups = implicit_event_groups;
    inst.handlers.appendAssumeCapacity(run);
}

/// Starts the handler runs held since a struct workflow's initialization, in arrival order;
/// later ones start on delivery. Called by the struct workflow's `invoke` before `run`. With
/// `run_first` (the struct declares `init`), they run until each returns or first blocks
/// before this returns, when `SdkFlag.struct_handlers_run_first` applies; otherwise, and on
/// replay of a task recorded without it, they run once the caller blocks.
pub fn releaseHandlers(inst: *Instance, run_first: bool) error{OutOfMemory}!void {
    if (!inst.holding_handlers) return;
    inst.holding_handlers = false;
    const held = inst.held_handlers.items;
    inst.held_handlers = .empty;
    // Nothing between the first start and `runStartedHandlersFirst` may switch coroutines:
    // the handlers must be the tail of the ready queue.
    const first = inst.handlers.items.len;
    for (held) |run| try inst.startHandler(run);
    if (run_first) inst.runStartedHandlersFirst(first, .struct_handlers_run_first);
}

fn handlerMain(inst: *Instance, run: *HandlerRun) void {
    switch (run.kind) {
        .signal => |s| {
            const result = run.inboundNext().handleSignal(.{ .signal_name = s.signal.name, .args = .{ .payloads = s.signal.args, .context = &inst.converter_context }, .header = s.signal.header });
            inst.removeHandler(run);
            result catch |err| {
                if (inst.evicting) return;
                if (inst.failure_stack_traces) run.trace = failure_internal.captureTrace(inst.arena(), @errorReturnTrace()) catch &.{};
                if (inst.root_outcome == null) {
                    inst.root_outcome = .{ .failed = err };
                    inst.failed_handler = run;
                } else {
                    inst.logger.warn("a signal handler failed after the workflow finished; its error is ignored", .{ .SignalName = run.name, .error_name = err });
                }
            };
        },
        .update => |u| {
            const a = inst.arena();
            const result = run.inboundNext().executeUpdate(u.update.input(&inst.converter_context));
            inst.removeHandler(run);
            if (inst.evicting) return;
            const response: cmd_pb.UpdateResponse.response_union = if (result) |payload|
                .{ .completed = payload }
            else |err| rejected: {
                // The update stays accepted and unanswered; the retried task runs it again.
                if (inst.failsTask(err)) {
                    inst.failTaskWith("update handler \"{s}\" (update ID {s})", .{ u.update.name, u.update.id }, err);
                    return;
                }
                if (inst.failure_stack_traces) run.trace = failure_internal.captureTrace(a, @errorReturnTrace()) catch &.{};
                const rejected = inst.updateFailure(a, run, err) catch {
                    inst.task_failure = "out of memory rejecting an update whose handler failed";
                    return;
                };
                const addresses: []const usize = if (inst.builtFromError(run, err)) run.trace else &.{};
                if (addresses.len > 0 or inst.failure_converter != null) inst.update_traces.append(a, .{ .protocol_instance_id = u.update.protocol_instance_id, .addresses = addresses, .err = err, .context = u.update.responseContext(inst) }) catch {
                    inst.task_failure = "out of memory rejecting an update whose handler failed";
                    return;
                };
                break :rejected .{ .rejected = rejected };
            };
            inst.respondToUpdate(u.update.protocol_instance_id, u.update.result_context, response) catch {
                inst.task_failure = "out of memory completing an update";
            };
        },
    }
}

/// An update handler's error as its rejection: the failure it chose with `ctx.fail` or
/// `ctx.failWith`, or the failure of the activity or child workflow whose error it returned
/// (`failureFor`).
fn updateFailure(inst: *const Instance, a: Allocator, run: *const HandlerRun, err: anyerror) error{OutOfMemory}!Failure {
    switch (err) {
        error.ApplicationFailure => if (run.pending_failure) |p| return p.resolve(a, ""),
        error.ActivityFailed, error.SideEffectFailed, error.ChildWorkflowFailed, error.ChildWorkflowAlreadyStarted, error.ChildWorkflowInvalidVersioningOverride, error.ExternalWorkflowNotFound, error.ExternalWorkflowRequestFailed, error.SessionCreationFailed, error.NexusOperationFailed => if (inst.failureFor(run.last_failure)) |f| return f.*,
        else => {},
    }
    return failure_mod.fromError(a, err);
}

/// Whether `updateFailure` builds the rejection from `err` (its name, or `ctx.fail`), as
/// opposed to passing on a failure unchanged.
fn builtFromError(inst: *const Instance, run: *const HandlerRun, err: anyerror) bool {
    switch (err) {
        error.ApplicationFailure => if (run.pending_failure) |p| return p == .application,
        error.ActivityFailed, error.SideEffectFailed, error.ChildWorkflowFailed, error.ChildWorkflowAlreadyStarted, error.ChildWorkflowInvalidVersioningOverride, error.ExternalWorkflowNotFound, error.ExternalWorkflowRequestFailed, error.SessionCreationFailed, error.NexusOperationFailed => if (inst.failureFor(run.last_failure) != null) return false,
        else => {},
    }
    return true;
}

/// Finishes the update rejections `update_traces` lists, among the commands so far: fills in
/// their stack traces, then passes each through the failure converter. Runs outside the
/// coroutines. The text and the converter's memory go to `out`, the activation's memory,
/// like query answers: they would otherwise count toward the memory limit in a cached run
/// but not a replayed one, where the rejection isn't rebuilt.
fn fillUpdateTraces(inst: *Instance, out: Allocator) error{OutOfMemory}!void {
    if (inst.update_traces.items.len == 0) return;
    defer inst.update_traces.clearRetainingCapacity();
    for (inst.commands.items) |*cmd| {
        const variant = if (cmd.variant) |*v| v else continue;
        const response = switch (variant.*) {
            .update_response => |*r| r,
            else => continue,
        };
        const rejected = if (response.response) |*r| switch (r.*) {
            .rejected => |*f| f,
            else => continue,
        } else continue;
        for (inst.update_traces.items) |t| if (std.mem.eql(u8, t.protocol_instance_id, response.protocol_instance_id)) {
            if (t.addresses.len > 0) rejected.stack_trace = try inst.failureTraceText(out, t.addresses);
            rejected.* = try inst.sendFailure(out, t.context, t.err, rejected.*);
        };
    }
}

/// The text of a failure's stack trace (`failure.addressesTextIfLoaded`): "" until a read of
/// the executable's debug info has ended in the process, without waiting for the first read.
/// That read takes seconds under load; a workflow task completion that waited for it could
/// outlast the workflow task timeout, and the task's next attempt would run the workflow code
/// again, not as replay. Once a read has ended, a lookup can still parse a compile unit's line
/// table for the first time, so the text is built as SDK work, as for the stack trace query
/// (`writeStackTrace`): `Scheduler.sdk_work` marks the time and the worker's deadlock
/// detection doesn't count it. Called from inside a coroutine, the time stays the workflow
/// code's and the flag clear, as it must while a fiber runs. Memory comes from `out`.
fn failureTraceText(inst: *Instance, out: Allocator, addresses: []const usize) error{OutOfMemory}![]const u8 {
    const sdk_work = inst.sched.currentFiber() == null;
    if (sdk_work) inst.sched.sdk_work.store(true, .release);
    defer if (sdk_work) inst.sched.sdk_work.store(false, .release);
    return failure_mod.addressesTextIfLoaded(out, addresses);
}

/// The values a handler of a message with `header` sees in `Context.propagated`: the run's,
/// with the keys the propagators extract from `header` replaced, in `a`. Null, for the run's
/// own, when there are no propagators or `header` has no fields. The values the entries point
/// to stay in the run's arena, which outlives `a`.
fn handlerPropagated(inst: *Instance, a: Allocator, header: converter.Header, comptime what: []const u8) error{OutOfMemory}!?*const propagation.Values {
    if (inst.propagators.len == 0 or header.fields.len == 0) return null;
    const values = try a.create(propagation.Values);
    values.* = .init(a);
    try values.entries.appendSlice(a, inst.propagated.entries.items);
    try propagation.extractAll(inst.propagators, a, header, values, what);
    return values;
}

/// `Context.propagated`: the values of the query handler or update validator running now,
/// else those the calling coroutine inherited: a signal or update handler's message's, also
/// in a coroutine started with `io.async`, `io.concurrent` or a `Group` by that handler or by
/// a coroutine it started, fixed when that coroutine started; else the run's (the workflow
/// function, the coroutines it started, and a handler whose message carried none).
pub fn currentPropagated(inst: *Instance) *const propagation.Values {
    if (inst.readOnly()) |r| return r.propagated orelse &inst.propagated;
    if (inst.wio.currentInherited()) |p| return @ptrCast(@alignCast(p));
    return &inst.propagated;
}

/// The handler run executing now, or null in the workflow function, the coroutines it
/// started, and outside any coroutine. A coroutine that a handler starts with `io.async` or a
/// `Group` isn't matched: its failure details go to the workflow function's and its
/// `currentUpdate` is null. It does inherit the handler's propagated values (see
/// `currentPropagated`).
fn currentHandler(inst: *Instance) ?*HandlerRun {
    const fiber = inst.sched.currentFiber() orelse return null;
    for (inst.handlers.items) |run| if (run.task.fiber == fiber) return run;
    return null;
}

/// The update being validated, or else the update whose handler is running now. The
/// validator comes first: a handler that registers an update handler validates buffered
/// updates inline in its own coroutine, and its read-only section names the update only for
/// that coroutine.
pub fn currentUpdate(inst: *Instance) ?workflow.UpdateInfo {
    if (inst.readOnly()) |r| if (r.update) |u| return .{ .id = u.id, .name = u.name };
    const run = inst.currentHandler() orelse return null;
    return switch (run.kind) {
        .update => |u| .{ .id = u.update.id, .name = u.update.name },
        .signal => null,
    };
}

/// Records `Context.fail`'s or `Context.failWith`'s failure for the running coroutine: its
/// handler run's, or the workflow function's.
pub fn setPendingFailure(inst: *Instance, a: PendingFailure) void {
    if (inst.readOnly()) |r| {
        r.pending_failure = a;
    } else if (inst.currentHandler()) |run| run.pending_failure = a else inst.ctx.pending_failure = a;
}

/// Records the failure a future's `get` returned for the running coroutine, as
/// `setPendingFailure` does, and outside a read-only section also as the run's
/// `recent_failure`. Null, which a side effect that fails without a failure of its own
/// passes, clears both; a successful `get` doesn't call this. `f` must live as long as the
/// run (arena memory).
pub fn setLastFailure(inst: *Instance, f: ?*const Failure) void {
    if (inst.readOnly()) |r| {
        r.last_failure = f;
        return;
    }
    inst.recent_failure = f;
    if (inst.currentHandler()) |run| run.last_failure = f else inst.ctx.last_failure = f;
}

/// The failure a returned future error carries: the returning coroutine's own record `own`,
/// else the one the run's most recent failed `get` recorded in any coroutine. Zig errors
/// carry no payload, so an error the coroutine got from another one (the workflow function
/// awaited the future and stored its result) is matched with the latest failure.
fn failureFor(inst: *const Instance, own: ?*const Failure) ?*const Failure {
    return own orelse inst.recent_failure;
}

fn removeHandler(inst: *Instance, run: *HandlerRun) void {
    for (inst.handlers.items, 0..) |r, i| if (r == run) {
        _ = inst.handlers.orderedRemove(i);
        return;
    };
}

/// Runs coroutines until all are blocked and no awaited condition holds. Conditions are
/// checked in the order they were awaited, one wake-up at a time, so a coroutine woken by
/// its condition can change the state another condition reads before that one is checked.
/// Only when none holds is the first one whose timer fired woken, to return false: anything
/// the activation's jobs and coroutines do before quiescence counts before the timeout.
fn runUntilQuiet(inst: *Instance) void {
    while (true) {
        inst.wio.run();
        const met = for (inst.conditions.items, 0..) |c, i| {
            if (c.check(c.context)) break i;
        } else null;
        if (met) |i| {
            const c = inst.conditions.orderedRemove(i);
            c.met = true;
            inst.wio.wake(c.wait);
            continue;
        }
        const timed_out = for (inst.conditions.items, 0..) |c, i| {
            if (c.timer) |t| if (t.fired) break i;
        } else return;
        inst.wio.wake(inst.conditions.orderedRemove(timed_out).wait);
    }
}

/// A coroutine blocked until a predicate over workflow state holds (`Context.await`).
pub const Condition = struct {
    check: *const fn (context: *const anyopaque) bool,
    context: *const anyopaque,
    wait: *WorkflowIo.Wait,
    /// `Context.awaitTimeout`'s timer. Its firing only marks it `fired`; `runUntilQuiet` wakes
    /// the waiter once no condition holds.
    timer: ?*const WorkflowIo.Timer = null,
    met: bool = false,
};

/// Blocks the calling coroutine until `check(context)` returns true. With a timeout, also
/// returns when a durable timer fires; returns whether the condition was met.
pub fn awaitCondition(inst: *Instance, check: *const fn (context: *const anyopaque) bool, context: *const anyopaque, timeout: ?std.Io.Duration) error{ Canceled, OutOfMemory }!bool {
    if (check(context)) return true;
    const timed = if (timeout) |d| d.nanoseconds > 0 else false;
    if (timeout != null and !timed) return false;
    if (inst.wio.refuse(if (timeout == null) "await" else "awaitTimeout")) return error.Canceled;
    var wait = inst.wio.newWaitPoint(if (timed)
        .{ .what = "a condition, with a timeout (Context.awaitTimeout)", .duration = timeout.? }
    else
        .{ .what = "a condition (Context.await)" });
    // The timer wakes a wait no one blocks on, already woken so its firing wakes nothing:
    // the result is settled at quiescence, after the rest of the activation has run.
    var timer_wait = wait;
    timer_wait.woken = true;
    var timer: WorkflowIo.Timer = .{ .wait = &timer_wait };
    var cond: Condition = .{ .check = check, .context = context, .wait = &wait, .timer = if (timed) &timer else null };
    try inst.conditions.append(inst.arena(), &cond);
    defer if (!cond.met) inst.removeCondition(&cond);

    if (timed) hostStartTimer(inst, &timer, timeout.?);
    defer if (timed and !timer.fired) hostCancelTimer(inst, &timer);

    try inst.wio.waitFor(&wait, true);
    return cond.met or check(context);
}

fn removeCondition(inst: *Instance, cond: *Condition) void {
    for (inst.conditions.items, 0..) |c, i| if (c == cond) {
        _ = inst.conditions.orderedRemove(i);
        return;
    };
}

fn initialize(inst: *Instance, init: *const act_pb.InitializeWorkflow, run_id: []const u8) !void {
    const a = inst.arena();
    inst.info = .{
        .workflow_id = try a.dupe(u8, init.workflow_id),
        .run_id = try a.dupe(u8, run_id),
        .workflow_type = try a.dupe(u8, init.workflow_type),
        .task_queue = inst.task_queue,
        .namespace = inst.namespace,
        .attempt = @intCast(@max(init.attempt, 0)),
        .cron_schedule = try a.dupe(u8, init.cron_schedule),
        .first_run_id = try a.dupe(u8, init.first_execution_run_id),
        .continued_run_id = try a.dupe(u8, init.continued_from_execution_run_id),
        .execution_timeout = proto_time.positiveDurationFromProto(init.workflow_execution_timeout),
        .run_timeout = proto_time.positiveDurationFromProto(init.workflow_run_timeout),
        .task_timeout = proto_time.positiveDurationFromProto(init.workflow_task_timeout),
        .start_time = proto_time.timestampFromProto(init.start_time),
    };
    if (init.parent_workflow_info) |p| inst.info.parent = .{
        .namespace = try a.dupe(u8, p.namespace),
        .workflow_id = try a.dupe(u8, p.workflow_id),
        .run_id = try a.dupe(u8, p.run_id),
    };
    if (init.root_workflow) |r| inst.info.root = .{
        .namespace = if (inst.info.parent) |p| p.namespace else inst.namespace,
        .workflow_id = try a.dupe(u8, r.workflow_id),
        .run_id = try a.dupe(u8, r.run_id),
    };
    if (init.retry_policy) |p| inst.info.retry_policy = try zigRetryPolicy(a, p);
    if (init.priority) |p| inst.info.priority = .{
        .priority_key = p.priority_key,
        .fairness_key = try a.dupe(u8, p.fairness_key),
        .fairness_weight = p.fairness_weight,
    };
    inst.info.original_run_id = try a.dupe(u8, init.original_execution_run_id);
    if (init.last_completion_result) |r| if (r.payloads.items.len > 0) {
        inst.last_completion_result = try r.payloads.items[0].dupe(a);
    };
    if (init.continued_failure) |f| {
        const copy = try a.create(Failure);
        copy.* = try f.dupe(a);
        inst.previous_run_failure = copy;
    }
    inst.logger = try inst.logger.with(a, .{
        .WorkflowType = inst.info.workflow_type,
        .WorkflowID = inst.info.workflow_id,
        .RunID = inst.info.run_id,
    });
    if (inst.metrics.with(.{
        .namespace = inst.namespace,
        .task_queue = inst.task_queue,
        .workflow_type = inst.info.workflow_type,
    })) |scoped| inst.metrics = scoped else |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        // The worker's handler refuses strings that are not UTF-8, which the core doesn't
        // send. The task fails rather than record the run's metrics without them.
        error.InvalidArgument => {
            inst.task_failure = "the metrics handler refused the workflow's metric attributes (namespace, task_queue, workflow_type) with error.InvalidArgument";
            inst.task_failure_type = "InvalidMetricAttributes";
        },
    }
    inst.metrics.replaying = if (inst.metrics_during_replay) null else &inst.replaying;
    if (init.memo) |m| {
        const fields = try a.alloc(converter.Field, m.fields.items.len);
        for (m.fields.items, fields) |entry, *f| f.* = .{
            .name = try a.dupe(u8, entry.key),
            .value = if (entry.value) |v| try v.dupe(a) else .{},
        };
        std.mem.sort(converter.Field, fields, {}, fieldLessThan);
        inst.memo = fields;
    }
    inst.search_attributes = try (try sa.View.fromProto(a, init.search_attributes)).dupe(a);
    const args = try a.alloc(converter.Payload, init.arguments.items.len);
    for (init.arguments.items, args) |p, *d| d.* = try p.dupe(a);
    inst.args = args;
    if (!inst.header_from_options) {
        inst.header = try .fromEntries(a, init.headers.items);
        try propagation.extractAll(inst.propagators, a, inst.header, &inst.propagated, "the workflow start");
    }
    inst.converter_context.workflow_id = inst.info.workflow_id;
    inst.converter_context.workflow_type = inst.info.workflow_type;
    if (init.propagated_nexus_serialization_context) |n| inst.result_context = try inst.propagatedContext(n);
    if (inst.previous_run_failure) |f| if (inst.failure_converter) |c| {
        const converted = try a.create(Failure);
        converted.* = try c.fromFailure(a, &inst.converter_context, f.*);
        inst.previous_run_failure = converted;
    };
    var inbound: std.ArrayList(interceptor.WorkflowInbound) = .empty;
    var outbound: std.ArrayList(interceptor.WorkflowOutbound) = .empty;
    for (inst.interceptors) |w| {
        const run = try w.interceptWorkflow(&inst.ctx);
        if (run.inbound) |i| try inbound.append(a, i);
        if (run.outbound) |o| try outbound.append(a, o);
    }
    inst.inbound = inbound.items;
    inst.outbound = outbound.items;
    inst.wio.setRandomSeed(init.randomness_seed);
    // Registered before the activation's signals and updates, which core delivers after
    // InitializeWorkflow, so they reach the declared handlers.
    if (inst.entry.init_run) |init_run| {
        inst.holding_handlers = true;
        inst.run_state = try init_run(&inst.ctx);
    }
    inst.root = try inst.wio.spawn("workflow", rootMain, .{inst});
}

fn rootMain(inst: *Instance) void {
    const started = inst.inboundNext().executeWorkflow(.{
        .workflow_type = inst.info.workflow_type,
        .args = .{ .payloads = inst.args, .context = &inst.converter_context },
        .header = inst.header,
    });
    const outcome: RootOutcome = if (started) |result|
        .{ .completed = result }
    else |err| if (err == error.ContinueAsNew and inst.continue_as_new != null)
        .continued_as_new
    else blk: {
        if (inst.failure_stack_traces) inst.root_trace = failure_internal.captureTrace(inst.arena(), @errorReturnTrace()) catch &.{};
        break :blk .{ .failed = err };
    };
    // A signal handler's error may have finished the workflow first.
    if (inst.root_outcome == null) inst.root_outcome = outcome;
    inst.root = null; // the task frees itself when this returns
    // From here only eviction resumes most coroutines, and one that does not descend from the
    // workflow may still point into this stack (a case a handler added to an arena Select
    // whose buffer is a local here). Set before returning, so `run` keeps this stack too; it
    // and every stack that finishes after it stay mapped until `teardown` (`releaseKept`).
    inst.sched.keep_finished = true;
}

/// The context the worker's codecs code the run's `complete_workflow_execution` and
/// `fail_workflow_execution` with, when it is not the run's: the caller's propagated Nexus
/// context of a run a Nexus handler started. Null otherwise. Points into the run's arena.
pub fn resultCodecContext(inst: *const Instance) ?*const converter.Context {
    return inst.result_context;
}

/// The context the run's result and failure are converted with: `resultCodecContext`, or
/// the run's own.
pub fn resultConverterContext(inst: *const Instance) *const converter.Context {
    return inst.result_context orelse &inst.converter_context;
}

/// Whether the worker's or the workflow definition's `task_failure_errors` list `err`, so
/// that the workflow function or a signal or update handler returning it fails the workflow
/// task. The workflow function's and signal handlers' error.OutOfMemory fails it too (see
/// `finishIfDone`); an unlisted one from an update handler rejects the update.
fn failsTask(inst: *const Instance, err: anyerror) bool {
    return std.mem.findScalar(anyerror, inst.task_failure_errors, err) != null or
        std.mem.findScalar(anyerror, inst.entry.task_failure_errors, err) != null;
}

/// Fails the workflow task because `what` returned `err`, which `failsTask` picks. The
/// failure's type is the error's name.
fn failTaskWith(inst: *Instance, comptime what: []const u8, args: anytype, err: anyerror) void {
    inst.task_failure_type = @errorName(err);
    if (err == error.OutOfMemory) {
        inst.task_failure = "out of memory running the workflow";
        return;
    }
    inst.task_failure = inst.arena().print(what ++ " of workflow \"{s}\" returned error.{t}, which task_failure_errors lists (worker.Options.workflow_task_failure_errors or the workflow's DefOptions), so the workflow task fails and is retried; the workflow keeps running", args ++ .{ inst.info.workflow_type, err }) catch "workflow code returned an error that task_failure_errors lists; the workflow task fails and is retried";
}

fn finishIfDone(inst: *Instance, out: Allocator) !void {
    if (inst.finished) return;
    const outcome = inst.root_outcome orelse return;
    inst.finished = true;
    // Canceled always cancels: the workflow accepted its cancellation.
    if (outcome == .failed and outcome.failed != error.Canceled and (outcome.failed == error.OutOfMemory or inst.failsTask(outcome.failed))) {
        if (inst.failed_handler) |run|
            inst.failTaskWith("signal handler \"{s}\"", .{run.name}, outcome.failed)
        else
            inst.failTaskWith("the workflow function", .{}, outcome.failed);
        return;
    }
    const a = inst.arena();
    const unhandled = try inst.unhandledSignals(a);
    if (unhandled.len > 0) {
        const names = try std.mem.join(a, ", ", try inst.unhandledSignalNames(a));
        inst.logger.warn("the workflow finished with signals that no handler took or that are unread in a signal channel; they are dropped", .{ .count = unhandled.len, .SignalNames = names });
    }
    if (inst.held_handlers.items.len > 0) {
        var names: std.ArrayList(u8) = .empty;
        for (inst.held_handlers.items, 0..) |run, i| {
            if (i > 0) try names.appendSlice(a, ", ");
            try names.appendSlice(a, run.name);
        }
        inst.logger.warn("the workflow finished before its run method was called (its arguments didn't decode, its init returned an error, or an interceptor didn't call next); its signals and updates are dropped", .{ .count = inst.held_handlers.items.len, .HandlerNames = names.items });
    }
    switch (outcome) {
        .completed, .continued_as_new => try inst.warnUnfinishedHandlers(),
        .failed => |err| if (err == error.Canceled) try inst.warnUnfinishedHandlers(),
    }
    switch (outcome) {
        .completed => |result| try inst.emit(.{ .variant = .{
            .complete_workflow_execution = .{ .result = result },
        } }),
        .continued_as_new => try inst.emit(.{
            .event_group_markers = try eventGroupMarkerList(a, inst.continue_as_new_event_groups),
            .variant = .{ .continue_as_new_workflow_execution = inst.continue_as_new.? },
        }),
        .failed => |err| switch (err) {
            error.Canceled => try inst.emit(.{ .variant = .{ .cancel_workflow_execution = .{} } }),
            else => try inst.emit(.{ .variant = .{
                .fail_workflow_execution = .{ .failure = try inst.workflowFailure(out, err) },
            } }),
        },
    }
}

/// Logs one warning naming the signal and update handlers still running as the workflow
/// completes, is canceled, or continues as new, except those registered with the
/// `abandon` unfinished policy. Their coroutines never resume, so their work is cut short.
fn warnUnfinishedHandlers(inst: *Instance) error{OutOfMemory}!void {
    const a = inst.arena();
    var updates: std.ArrayList(u8) = .empty;
    var signals: std.ArrayList([]const u8) = .empty;
    for (inst.handlers.items) |run| switch (run.kind) {
        .update => |u| if (u.handler.unfinished_policy == .warn_and_abandon) {
            if (updates.items.len > 0) try updates.appendSlice(a, ", ");
            try updates.print(a, "{s} (ID {s})", .{ u.update.name, u.update.id });
        },
        .signal => |s| if (s.handler.unfinished_policy == .warn_and_abandon) {
            for (signals.items) |n| {
                if (std.mem.eql(u8, n, s.signal.name)) break;
            } else try signals.append(a, s.signal.name);
        },
    };
    if (updates.items.len == 0 and signals.items.len == 0) return;
    inst.logger.warn("the workflow finished while signal or update handlers were still running; they are abandoned. Wait for them before returning with ctx.await(ctx, Context.allHandlersFinished), or register a handler whose work may be cut short with unfinished_policy .abandon", .{
        .UpdateHandlers = updates.items,
        .SignalNames = try std.mem.join(a, ", ", signals.items),
    });
}

/// The failure that fails the workflow with `err`. Its stack trace text goes to `out`, the
/// activation's memory, like an update rejection's (`fillUpdateTraces`); the rest to the
/// run's arena.
fn workflowFailure(inst: *Instance, out: Allocator, err: anyerror) !Failure {
    if (err == error.ContinueAsNew) return inst.builtWorkflowFailure(out, err);
    return inst.sendFailure(out, inst.resultConverterContext(), err, try inst.builtWorkflowFailure(out, err));
}

/// `workflowFailure` as the SDK builds it, before the failure converter. The failure of an
/// error.ContinueAsNew misuse is the SDK's own report.
fn builtWorkflowFailure(inst: *Instance, out: Allocator, err: anyerror) !Failure {
    const a = inst.arena();
    const pending, const last, const addresses = if (inst.failed_handler) |run|
        .{ run.pending_failure, run.last_failure, run.trace }
    else
        .{ inst.ctx.pending_failure, inst.ctx.last_failure, inst.root_trace };
    if (pending) |p| return p.resolve(a, try inst.failureTraceText(out, addresses));
    switch (err) {
        error.ActivityFailed, error.SideEffectFailed, error.ChildWorkflowFailed, error.ChildWorkflowAlreadyStarted, error.ChildWorkflowInvalidVersioningOverride, error.ExternalWorkflowNotFound, error.ExternalWorkflowRequestFailed, error.SessionCreationFailed, error.NexusOperationFailed => if (inst.failureFor(last)) |f| return f.*,
        // Only the workflow function's return of ctx.continueAsNew's error continues as new.
        error.ContinueAsNew => return failure_mod.application(a, .{
            .message = if (inst.continue_as_new == null)
                try a.print("workflow \"{s}\" returned error.ContinueAsNew without calling ctx.continueAsNew; return ctx.continueAsNew(Workflow, options, args) to continue as new", .{inst.info.workflow_type})
            else
                try a.print("a signal handler of workflow \"{s}\" returned error.ContinueAsNew; only the workflow function can continue as new, by returning ctx.continueAsNew(...)", .{inst.info.workflow_type}),
            .type = "ContinueAsNew",
        }),
        else => {},
    }
    var f = try failure_mod.fromError(a, err);
    f.stack_trace = try inst.failureTraceText(out, addresses);
    return f;
}

// ---------------------------------------------------------------- continue-as-new

/// Encodes `args` into the arena and passes the request through the outbound interceptors to
/// `recordContinueAsNew`. An error, an interceptor's own included, leaves the request that was
/// recorded before the call, if any, even when the interceptor called `next` first.
pub fn requestContinueAsNew(inst: *Instance, workflow_type: []const u8, options: workflow.ContinueAsNewOptions, args: anytype) anyerror!void {
    if (inst.wio.refuse("continueAsNew")) return;
    const context = try inst.contextWith(.{ .workflow_type = workflow_type });
    const out = try inst.outgoing(context, args);
    const before = inst.continue_as_new;
    const before_codec_fields = inst.continue_as_new_codec_fields;
    const before_event_groups = inst.continue_as_new_event_groups;
    errdefer {
        inst.continue_as_new = before;
        inst.continue_as_new_codec_fields = before_codec_fields;
        inst.continue_as_new_event_groups = before_event_groups;
    }
    return inst.outboundNext().continueAsNew(.{ .workflow_type = workflow_type, .options = options, .args = out.args, .header = out.header });
}

/// Records the ContinueAsNewWorkflowExecution command to send if the workflow function returns
/// error.ContinueAsNew, replacing any earlier request. `args` and `header` are arena memory;
/// `workflow_type` is copied.
fn recordContinueAsNew(inst: *Instance, workflow_type: []const u8, options: workflow.ContinueAsNewOptions, args: []const converter.Payload, header: converter.Header, codec_fields: []const []const u8) (sa.EncodeError || error{InvalidOptions})!void {
    // Core refuses every completion carrying a command with a string that isn't UTF-8, so the
    // run would make no progress until its timeout. Checked here, after the interceptors ran.
    const fields = .{ .WorkflowType = workflow_type, .TaskQueue = options.task_queue };
    if (!std.unicode.utf8ValidateSlice(workflow_type)) {
        inst.logger.warn("continueAsNewByName: the workflow type is not valid UTF-8", fields);
        return error.InvalidOptions;
    }
    if (!std.unicode.utf8ValidateSlice(options.task_queue)) {
        inst.logger.warn("continueAsNew: ContinueAsNewOptions.task_queue is not valid UTF-8", fields);
        return error.InvalidOptions;
    }
    try inst.validateEventGroups("continueAsNew", options.event_groups);
    const a = inst.arena();
    var cmd: cmd_pb.ContinueAsNewWorkflowExecution = .{
        // Copied: a name given at run time (or by an interceptor) may not outlive the call.
        .workflow_type = try a.dupe(u8, workflow_type),
        // Empty: core and the server keep this run's task queue.
        .task_queue = try a.dupe(u8, options.task_queue),
        .arguments = try payloadList(a, args),
        .headers = try header.toEntries(cmd_pb.ContinueAsNewWorkflowExecution.HeadersEntry, a),
        .workflow_run_timeout = proto_time.durationToProto(options.run_timeout),
        .workflow_task_timeout = proto_time.durationToProto(options.task_timeout),
    };
    if (options.retry_policy) |rp| cmd.retry_policy = try protoRetryPolicy(a, rp);
    cmd.versioning_intent = protoVersioningIntent(options.versioning_intent);
    if (options.initial_versioning_behavior) |b| cmd.initial_versioning_behavior = switch (b) {
        .auto_upgrade => .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_AUTO_UPGRADE,
        .ramping_version => .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_USE_RAMPING_VERSION,
    };
    // Core fills an empty memo with the memo this run started with, which would drop
    // `upsertMemo` changes; sending the current view keeps them. Core can't tell an empty
    // command memo from an unset one, so an empty option means "keep" too. A current memo
    // emptied by upserts still gets the start memo back: no command can ask for an empty one.
    const memo = if (options.memo) |m| (if (m.len > 0) m else inst.memo) else inst.memo;
    try cmd.memo.ensureTotalCapacity(a, memo.len);
    for (memo) |f| cmd.memo.appendAssumeCapacity(.{ .key = try a.dupe(u8, f.name), .value = try f.value.dupe(a) });
    // Core fills missing search attributes with the start values plus upserts, removals
    // included; the current view (an empty one too) carries only the values that are set.
    cmd.search_attributes = if (options.search_attributes) |updates|
        try sa.toProto(a, updates, .start)
    else
        try inst.search_attributes.toProto(a);
    inst.continue_as_new_codec_fields = try inst.copyCodecFields(codec_fields);
    inst.continue_as_new_event_groups = try inst.mergeEventGroupMarkersSlice(inst.currentEventGroupMarkers(), options.event_groups);
    inst.continue_as_new = cmd;
}

// ---------------------------------------------------------------- memo

/// Emits one ModifyWorkflowProperties command upserting `fields` (in their order) and applies
/// them to `inst.memo`. `fields` must stay valid for the run (arena memory). Upserting no
/// fields does nothing.
pub fn upsertMemo(inst: *Instance, fields: []const converter.Field) error{OutOfMemory}!void {
    if (fields.len == 0) return;
    return inst.upsertMemoWithOptions(fields, .{}) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.InvalidOptions => unreachable,
    };
}

/// Like `upsertMemo`, with `options.event_groups` validated before returning on empty `fields`
/// or mutating `inst.memo`, and merged onto active coroutine event groups.
pub fn upsertMemoWithOptions(inst: *Instance, fields: []const converter.Field, options: workflow.UpsertMemoOptions) error{ OutOfMemory, InvalidOptions }!void {
    if (inst.wio.refuse("upsertMemo")) return;
    try inst.validateEventGroups("upsertMemoWithOptions", options.event_groups);
    if (fields.len == 0) return;
    const a = inst.arena();
    var upserted: common.Memo = .{};
    try upserted.fields.ensureTotalCapacity(a, fields.len);
    for (fields) |f| upserted.fields.appendAssumeCapacity(.{ .key = f.name, .value = f.value });

    var merged: std.ArrayList(converter.Field) = try .initCapacity(a, inst.memo.len + fields.len);
    merged.appendSliceAssumeCapacity(inst.memo);
    for (fields) |f| {
        const i = std.sort.lowerBound(converter.Field, merged.items, f.name, fieldOrder);
        const found = i < merged.items.len and std.mem.eql(u8, merged.items[i].name, f.name);
        if (removesMemoKey(f.value)) {
            if (found) _ = merged.orderedRemove(i);
        } else if (found) {
            merged.items[i] = f;
        } else {
            merged.insertAssumeCapacity(i, f);
        }
    }
    const markers = try inst.mergeEventGroupMarkers(inst.currentEventGroupMarkers(), options.event_groups);
    try inst.emit(.{
        .event_group_markers = markers,
        .variant = .{ .modify_workflow_properties = .{ .upserted_memo = upserted } },
    });
    inst.memo = merged.items;
}

/// Whether the server deletes a memo key upserted with this value: it does for a null and for
/// an empty JSON array, compared with the whole payload.
fn removesMemoKey(p: converter.Payload) bool {
    if (p.metadata.items.len != 1 or p.external_payloads.items.len != 0) return false;
    const enc = converter.encodingOf(p) orelse return false;
    if (std.mem.eql(u8, enc, converter.Encoding.null.text())) return p.data.len == 0;
    if (std.mem.eql(u8, enc, converter.Encoding.json.text())) return std.mem.eql(u8, p.data, "[]");
    return false;
}

fn fieldLessThan(_: void, x: converter.Field, y: converter.Field) bool {
    return std.mem.lessThan(u8, x.name, y.name);
}

fn fieldOrder(name: []const u8, f: converter.Field) std.math.Order {
    return std.mem.order(u8, name, f.name);
}

// ---------------------------------------------------------------- search attributes

/// Emits one UpsertWorkflowSearchAttributes command with `updates` (in their order) and
/// applies them to `inst.search_attributes`. Upserting nothing does nothing.
pub fn upsertSearchAttributes(inst: *Instance, updates: []const sa.Update) sa.EncodeError!void {
    if (updates.len == 0) return;
    return inst.upsertSearchAttributesWithOptions(updates, .{}) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.InvalidSearchAttribute => error.InvalidSearchAttribute,
        error.InvalidOptions => unreachable,
    };
}

/// Like `upsertSearchAttributes`, with `options.event_groups` validated before returning on
/// empty `updates` or mutating `inst.search_attributes`, and merged onto active coroutine
/// event groups.
pub fn upsertSearchAttributesWithOptions(inst: *Instance, updates: []const sa.Update, options: workflow.UpsertSearchAttributesOptions) (sa.EncodeError || error{InvalidOptions})!void {
    if (inst.wio.refuse("upsertSearchAttributes")) return;
    try inst.validateEventGroups("upsertSearchAttributesWithOptions", options.event_groups);
    if (updates.len == 0) return;
    const a = inst.arena();
    const encoded = try sa.toProto(a, updates, .upsert);
    const view = try inst.search_attributes.withEntries(a, encoded.indexed_fields.items);
    const markers = try inst.mergeEventGroupMarkers(inst.currentEventGroupMarkers(), options.event_groups);
    try inst.emit(.{
        .event_group_markers = markers,
        .variant = .{ .upsert_workflow_search_attributes = .{ .search_attributes = encoded } },
    });
    inst.search_attributes = view;
}

// ---------------------------------------------------------------- patches

/// Whether the run takes the patched code path for `patch_id`, as the core's patch rules say:
/// always when not replaying, and on replay only when the history has the patch's marker.
/// The first call decides for the run; when it says yes, it emits a SetPatchMarker command
/// (which the core sends at most once per patch). `deprecated` marks the marker as one that
/// code without the patch may replay. Out of memory fails the workflow task, which retries.
pub fn patch(inst: *Instance, patch_id: []const u8, deprecated: bool, direct_event_groups: []const workflow.EventGroup) bool {
    if (inst.patches.get(patch_id)) |used| {
        if (direct_event_groups.len > 0 and inst.wio.currentReadOnly() == null) {
            inst.warnInvalidEventGroups("patched", direct_event_groups);
        }
        return used;
    }
    const used = !inst.replaying or inst.notified_patches.contains(patch_id);
    // Read-only code gets the answer without deciding it for the run.
    if (inst.wio.refuse("patched")) return used;
    inst.recordPatch(patch_id, used, deprecated, direct_event_groups) catch {
        inst.task_failure = "out of memory recording a patch";
    };
    return used;
}

fn recordPatch(inst: *Instance, patch_id: []const u8, used: bool, deprecated: bool, direct_event_groups: []const workflow.EventGroup) error{OutOfMemory}!void {
    const a = inst.arena();
    const id = try a.dupe(u8, patch_id);
    const markers = if (used)
        try inst.mergeEventGroupMarkersLenient("patched", inst.currentEventGroupMarkers(), direct_event_groups)
    else blk: {
        inst.warnInvalidEventGroups("patched", direct_event_groups);
        break :blk std.ArrayList(sdk_pb.EventGroupMarker).empty;
    };
    try inst.patches.put(a, id, used);
    if (used) try inst.emit(.{
        .event_group_markers = markers,
        .variant = .{ .set_patch_marker = .{ .patch_id = id, .deprecated = deprecated } },
    });
}

/// The patch ID that records version `version` of change `change_id`. A version is an
/// integer, which never contains "@v", so the ID names one change and version only.
fn versionPatchId(a: Allocator, change_id: []const u8, version: i32) error{OutOfMemory}![]const u8 {
    return a.print("{s}@v{d}", .{ change_id, version });
}

/// The version of `change_id` that history recorded, from the patches the core reported.
fn recordedVersion(inst: *const Instance, change_id: []const u8) ?i32 {
    for (inst.notified_patches.keys()) |id| {
        if (id.len <= change_id.len + 2 or !std.mem.startsWith(u8, id, change_id)) continue;
        const rest = id[change_id.len..];
        if (!std.mem.startsWith(u8, rest, "@v")) continue;
        return std.fmt.parseInt(i32, rest[2..], 10) catch continue;
    }
    return null;
}

/// See `workflow.Context.getVersion`. The version is a patch named `versionPatchId`; the
/// default version has none.
pub fn getVersion(inst: *Instance, change_id: []const u8, min_supported: i32, max_supported: i32) error{UnsupportedVersion}!i32 {
    const a = inst.arena();
    const version = inst.versions.get(change_id) orelse blk: {
        const v = inst.recordedVersion(change_id) orelse if (inst.replaying) workflow.default_version else max_supported;
        if (inst.wio.refuse("getVersion")) return v;
        inst.versions.put(a, a.dupe(u8, change_id) catch return inst.versionOutOfMemory(v), v) catch return inst.versionOutOfMemory(v);
        break :blk v;
    };
    if (version < min_supported or version > max_supported) {
        if (inst.readOnly() != null) return error.UnsupportedVersion; // the workflow task is not the query's to fail
        // Failing the task, not the workflow, lets a worker whose code supports the
        // version run it. The message reaches the server's WorkflowTaskFailed event; the
        // workflow's logger is silent during the replay that usually finds this.
        inst.task_failure = a.print("getVersion(\"{s}\", {d}, {d}): the run uses version {d} of this change, which this code doesn't support", .{ change_id, min_supported, max_supported, version }) catch "getVersion: the run uses a version of a change this code doesn't support";
        return error.UnsupportedVersion;
    }
    // Read-only code only reads the version: there is no marker to record.
    if (version == workflow.default_version or inst.readOnly() != null) return version;
    _ = inst.patch(versionPatchId(a, change_id, version) catch return inst.versionOutOfMemory(version), false, &.{});
    return version;
}

fn versionOutOfMemory(inst: *Instance, version: i32) i32 {
    inst.task_failure = "out of memory recording a version";
    return version;
}

/// An outgoing call's encoded arguments and its header, holding what the propagators write
/// for `propagated`, for the outbound interceptors. Arena memory.
const Outgoing = struct { args: converter.EncodedValues, header: *converter.HeaderWriter };

/// `context` is what the arguments are encoded with and what `args` decodes with; it must
/// live as long as the run (arena memory, or the run's own).
fn outgoing(inst: *Instance, context: *const converter.Context, args: anytype) error{OutOfMemory}!Outgoing {
    const a = inst.arena();
    const payloads = try converter.toPayloadsWithContext(a, context, args);
    const header = try a.create(converter.HeaderWriter);
    header.* = .init(a);
    try propagation.injectAll(inst.propagators, a, inst.currentPropagated(), header);
    return .{ .args = .{ .payloads = payloads.items, .context = context }, .header = header };
}

/// A copy of the run's converter context in the arena, with `workflow_type`, `workflow_id`,
/// `activity_type` and `activity_id` replaced where given (copied into the arena too).
fn contextWith(inst: *Instance, fields: struct {
    workflow_id: ?[]const u8 = null,
    workflow_type: ?[]const u8 = null,
    activity_type: ?[]const u8 = null,
    activity_id: ?[]const u8 = null,
}) error{OutOfMemory}!*converter.Context {
    const a = inst.arena();
    const context = try a.create(converter.Context);
    context.* = inst.converter_context;
    if (fields.workflow_id) |id| context.workflow_id = try a.dupe(u8, id);
    if (fields.workflow_type) |t| context.workflow_type = try inst.intern(t);
    if (fields.activity_type) |t| context.activity_type = try inst.intern(t);
    if (fields.activity_id) |id| context.activity_id = try a.dupe(u8, id);
    return context;
}

/// `name` copied into the arena once per run: a run that schedules many activities of a few
/// types holds each type name once, so its memory doesn't grow with the names' length.
fn intern(inst: *Instance, name: []const u8) error{OutOfMemory}![]const u8 {
    const a = inst.arena();
    const entry = try inst.type_names.getOrPut(a, name);
    if (!entry.found_existing) entry.key_ptr.* = a.dupe(u8, name) catch |err| {
        inst.type_names.removeByPtr(entry.key_ptr);
        return err;
    };
    return entry.key_ptr.*;
}

/// The converter context of the activity or local activity with sequence number `seq`, which
/// the worker's codecs get for its schedule command and its resolution; null when no activity
/// has that seq or the core has already resolved it. Points into the run's arena.
pub fn activityCodecContext(inst: *const Instance, seq: u32) ?*const converter.Context {
    const state = inst.activity_codecs.get(seq) orelse return null;
    if (state.side_effect_codec_context) |*context| return context;
    return &state.context;
}

/// The converter context of the child workflow with sequence number `seq`, which the
/// worker's codecs get for its start command and its resolutions; null when no child has
/// that seq or the core has already given its last resolution. Points into the run's arena.
pub fn childCodecContext(inst: *const Instance, seq: u32) ?*const converter.Context {
    const state = inst.child_codecs.get(seq) orelse return null;
    return &state.context;
}

/// The converter context of the signal to another workflow with sequence number `seq`, which
/// the worker's codecs get for its command; null when no signal has that seq (the seq is a
/// cancellation request's) or the core has already resolved it. Points into the run's arena.
pub fn signalExternalCodecContext(inst: *const Instance, seq: u32) ?*const converter.Context {
    const state = inst.externals.get(seq) orelse return null;
    if (state.kind != .signal) return null;
    return &state.context;
}

/// The converter context of an activity's arguments, which are encoded before the activity
/// is scheduled: the run's, with the activity type and `activity_id`, or the ID the next
/// activity gets when that is empty (an interceptor that schedules another activity first,
/// or changes the ID, makes it differ from the scheduled one).
fn activityArgsContext(inst: *Instance, activity_type: []const u8, activity_id: []const u8) error{OutOfMemory}!*converter.Context {
    const context = try inst.contextWith(.{ .activity_type = activity_type, .activity_id = activity_id });
    if (activity_id.len == 0) context.activity_id = try inst.arena().print("{d}", .{inst.next_activity_seq});
    return context;
}

fn payloadList(a: Allocator, payloads: []const converter.Payload) error{OutOfMemory}!std.ArrayList(converter.Payload) {
    var list: std.ArrayList(converter.Payload) = .empty;
    try list.appendSlice(a, payloads);
    return list;
}

fn inboundNext(inst: *Instance) interceptor.WorkflowInbound.Next {
    return .{ .chain = inst.inbound, .root = .{ .ptr = inst, .vtable = &inbound_root } };
}

fn outboundNext(inst: *Instance) interceptor.WorkflowOutbound.Next {
    return .{ .chain = inst.outbound, .root = .{ .ptr = inst, .vtable = &outbound_root } };
}

/// The logger workflow code gets: the run's, through the outbound interceptors.
pub fn currentLogger(inst: *Instance) log.Logger {
    if (inst.outbound.len == 0) return inst.workflowLogger();
    return inst.outboundNext().logger(.{});
}

/// The metrics handler workflow code gets: the run's, through the outbound interceptors.
pub fn currentMetrics(inst: *Instance) metrics_mod.Handler {
    if (inst.outbound.len == 0) return inst.metrics;
    return inst.outboundNext().metrics(.{});
}

/// `ctx.patched` (`deprecated` false) and `ctx.deprecatePatch` (true): `patch`, through the
/// outbound interceptors.
pub fn patched(inst: *Instance, patch_id: []const u8, deprecated: bool) bool {
    if (inst.outbound.len == 0) return inst.patch(patch_id, deprecated, &.{});
    return inst.outboundNext().patched(.{ .patch_id = patch_id, .deprecated = deprecated });
}

/// `ctx.patchedWithOptions` (`deprecated` false) and `ctx.deprecatePatchWithOptions` (true):
/// refuses read-only code and validates `options.event_groups` before invoking outbound
/// interceptors or recording the patch.
pub fn patchedWithOptions(inst: *Instance, patch_id: []const u8, deprecated: bool, options: workflow.PatchedOptions) error{InvalidOptions}!bool {
    if (inst.wio.refuse(if (deprecated) "deprecatePatch" else "patched")) {
        return inst.patches.get(patch_id) orelse (!inst.replaying or inst.notified_patches.contains(patch_id));
    }
    if (deprecated)
        try inst.validateEventGroups("deprecatePatchWithOptions", options.event_groups)
    else
        try inst.validateEventGroups("patchedWithOptions", options.event_groups);
    if (inst.outbound.len == 0) return inst.patch(patch_id, deprecated, options.event_groups);
    return inst.outboundNext().patched(.{ .patch_id = patch_id, .deprecated = deprecated, .event_groups = options.event_groups });
}

/// Encodes `args` and schedules an activity through the outbound interceptors.
pub fn executeActivity(inst: *Instance, activity_type: []const u8, options: workflow.ActivityOptions, args: anytype) workflow.ActivityFuture(converter.Payload) {
    if (inst.wio.refuse("executeActivity")) return .{ .ctx = &inst.ctx, .state = error.InvalidOptions };
    const context = inst.activityArgsContext(activity_type, options.activity_id) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    const out = inst.outgoing(context, args) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    return inst.outboundNext().executeActivity(.{ .activity_type = activity_type, .options = options, .args = out.args, .header = out.header });
}

/// Encodes `args` and schedules a local activity through the outbound interceptors.
pub fn executeLocalActivity(inst: *Instance, activity_type: []const u8, options: workflow.LocalActivityOptions, args: anytype) workflow.ActivityFuture(converter.Payload) {
    if (inst.wio.refuse("executeLocalActivity")) return .{ .ctx = &inst.ctx, .state = error.InvalidOptions };
    const context = inst.activityArgsContext(activity_type, options.activity_id) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    const out = inst.outgoing(context, args) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    return inst.outboundNext().executeLocalActivity(.{ .activity_type = activity_type, .options = options, .args = out.args, .header = out.header });
}

/// Records a side effect's value (null on replay) through the outbound interceptors.
pub fn sideEffect(inst: *Instance, value: ?converter.Payload) workflow.ActivityFuture(converter.Payload) {
    if (inst.wio.refuse("sideEffect")) return .{ .ctx = &inst.ctx, .state = error.InvalidOptions };
    return inst.outboundNext().sideEffect(.{ .value = value });
}

// ---------------------------------------------------------------- mutable side effects

/// One ID's state for `workflow.Context.mutableSideEffect`.
pub const MutableSideEffect = struct {
    /// The calls for the ID that were not refused, including one in progress.
    calls: u32 = 0,
    /// The value last recorded for the ID (arena memory), null until one is.
    value: ?converter.Payload = null,
    /// The recording in flight, until a caller for the ID sees it resolved and settles it.
    recording: ?*ActivityState = null,

    /// Takes a resolved recording's value, if it recorded one. A failed or canceled
    /// recording leaves the previous value.
    fn settle(e: *MutableSideEffect, state: *ActivityState) void {
        if (e.recording != state) return;
        e.recording = null;
        switch (state.outcome.?) {
            .completed => |p| if (p) |v| {
                e.value = v;
            },
            .failed, .cancelled => {},
        }
    }
};

/// Steps 1 to 3 of `workflow.Context.mutableSideEffect`: refuses read-only code, counts the
/// call for `id`, then waits until no recording for `id` is in flight. Returns the call's
/// number for `id`.
pub fn mutableSideEffectBegin(inst: *Instance, id: []const u8) workflow.Context.SideEffectError!u32 {
    if (inst.wio.refuse("mutableSideEffect")) {
        inst.setLastFailure(null);
        return error.SideEffectFailed;
    }
    const a = inst.arena();
    if (!inst.mutable_side_effects.contains(id)) try inst.mutable_side_effects.put(a, try a.dupe(u8, id), .{});
    const entry = inst.mutable_side_effects.getPtr(id).?;
    entry.calls += 1;
    const call = entry.calls;
    // Other coroutines may add IDs while this one waits, so the entry is looked up again
    // after every wait.
    while (inst.mutable_side_effects.getPtr(id).?.recording) |state| {
        if (state.outcome == null) try inst.awaitRecording(state);
        inst.mutable_side_effects.getPtr(id).?.settle(state);
    }
    return call;
}

/// The value last recorded for `id`, which `mutableSideEffectBegin` has seen.
pub fn mutableSideEffectValue(inst: *Instance, id: []const u8) ?converter.Payload {
    return inst.mutable_side_effects.getPtr(id).?.value;
}

/// The patch ID that marks call `call` for `id` as a change. Arena memory; the caller frees it.
fn mutableSideEffectPatchId(inst: *Instance, id: []const u8, call: u32) error{OutOfMemory}![]u8 {
    return inst.arena().print(mutable_side_effect_patch_prefix ++ "{s}:{d}", .{ id, call });
}

/// On replay, whether call `call` for `id` recorded a new value: history has its patch.
pub fn mutableSideEffectNotified(inst: *Instance, id: []const u8, call: u32) error{OutOfMemory}!bool {
    const patch_id = try inst.mutableSideEffectPatchId(id, call);
    defer inst.arena().free(patch_id);
    return inst.notified_patches.contains(patch_id);
}

/// Step 5 of `workflow.Context.mutableSideEffect`: marks call `call` for `id` as a change,
/// records `value` (null on replay) as a side effect, and waits for the recording.
pub fn mutableSideEffectRecord(inst: *Instance, id: []const u8, call: u32, value: ?converter.Payload) workflow.Context.SideEffectError!void {
    {
        const patch_id = try inst.mutableSideEffectPatchId(id, call);
        defer inst.arena().free(patch_id);
        try inst.recordPatch(patch_id, true, false, &.{});
    }
    const state = inst.sideEffect(value).state catch |err| switch (err) {
        error.OutOfMemory => |e| return e,
        error.InvalidOptions, error.SessionFailed => {
            inst.setLastFailure(null);
            return error.SideEffectFailed;
        },
    };
    inst.mutable_side_effects.getPtr(id).?.recording = state;
    try inst.awaitActivity(state);
    inst.mutable_side_effects.getPtr(id).?.settle(state);
    switch (state.outcome.?) {
        .completed => |p| if (p == null) {
            inst.setLastFailure(null);
            return error.SideEffectFailed;
        },
        .failed, .cancelled => |f| {
            inst.setLastFailure(f);
            return error.SideEffectFailed;
        },
    }
}

/// A replayed call for `id` that recorded nothing, with nothing recorded before it: the code
/// no longer matches the history, so the workflow task fails.
pub fn mutableSideEffectNotRecorded(inst: *Instance, id: []const u8) void {
    inst.setLastFailure(null);
    inst.task_failure_type = "MutableSideEffectNotRecorded";
    inst.task_failure = inst.arena().print("mutableSideEffect(\"{s}\"): history has no recorded value for this call; the workflow code changed since the run recorded it", .{id}) catch
        "mutableSideEffect: history has no recorded value for this call; the workflow code changed since the run recorded it";
}

/// Encodes `args` and starts a child workflow through the outbound interceptors.
pub fn executeChildWorkflow(inst: *Instance, workflow_type: []const u8, options: workflow.ChildWorkflowOptions, args: anytype) workflow.ChildWorkflowFuture(converter.Payload) {
    if (inst.wio.refuse("executeChildWorkflow")) return .{ .ctx = &inst.ctx, .state = error.InvalidOptions };
    // The ID is empty when the SDK will generate it: it is drawn when the child is started,
    // not earlier, so the run's random values stay as they were.
    const context = inst.contextWith(.{ .workflow_id = options.id, .workflow_type = workflow_type }) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    const out = inst.outgoing(context, args) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    return inst.outboundNext().executeChildWorkflow(.{ .workflow_type = workflow_type, .options = options, .args = out.args, .header = out.header });
}

/// Encodes `args` and sends a signal through the outbound interceptors.
pub fn signalExternal(inst: *Instance, target: SignalTarget, signal_name: []const u8, options: workflow.SignalExternalOptions, args: anytype) workflow.SignalExternalFuture {
    return inst.signalWithContext(target, null, signal_name, options, args);
}

/// `signalExternal` to the child `state`, encoding `args` with the child's converter context.
pub fn signalChildWorkflow(inst: *Instance, state: *const ChildState, signal_name: []const u8, options: workflow.SignalExternalOptions, args: anytype) workflow.SignalExternalFuture {
    return inst.signalWithContext(.{ .child = state.workflow_id }, &state.context, signal_name, options, args);
}

/// `context` null encodes `args` with the run's context naming the target workflow ID.
fn signalWithContext(inst: *Instance, target: SignalTarget, context: ?*const converter.Context, signal_name: []const u8, options: workflow.SignalExternalOptions, args: anytype) workflow.SignalExternalFuture {
    if (inst.wio.refuse("signalExternalWorkflow")) return .{ .ctx = &inst.ctx, .state = error.InvalidOptions };
    const workflow_id, const run_id, const child = switch (target) {
        .execution => |e| .{ e.workflow_id, e.run_id, false },
        .child => |id| .{ id, "", true },
    };
    // As in `sendSignalExternal`: a signal to the run's own workflow ID is decoded by this run.
    const own = !child and std.mem.eql(u8, workflow_id, inst.info.workflow_id);
    const conv = context orelse inst.contextWith(.{ .workflow_id = workflow_id, .workflow_type = if (own) inst.info.workflow_type else "" }) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    const out = inst.outgoing(conv, args) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    return inst.outboundNext().signalExternalWorkflow(.{
        .signal_name = signal_name,
        .workflow_id = workflow_id,
        .run_id = run_id,
        .child = child,
        .args = out.args,
        .header = out.header,
        .event_groups = options.event_groups,
    });
}

/// Encodes `args` and `signal_args` with the target's converter context and sends a
/// signal-with-start through the outbound interceptors. The propagators write into the
/// request's header, as for a child workflow's start, not into Nexus headers.
pub fn signalWithStart(inst: *Instance, workflow_type: []const u8, options: workflow.SignalWithStartOptions, args: anytype, signal_name: []const u8, signal_args: anytype) workflow.SignalWithStartFuture {
    if (inst.wio.refuse("signalWithStartWorkflow")) return .{ .ctx = &inst.ctx, .workflow_id = "", .state = error.InvalidOptions };
    const fail: workflow.SignalWithStartFuture = .{ .ctx = &inst.ctx, .workflow_id = "", .state = error.OutOfMemory };
    const context = inst.contextWith(.{ .workflow_id = options.id, .workflow_type = workflow_type }) catch return fail;
    const out = inst.outgoing(context, args) catch return fail;
    const signal_payloads = converter.toPayloadsWithContext(inst.arena(), context, signal_args) catch return fail;
    return inst.outboundNext().signalWithStartWorkflow(.{
        .workflow_type = workflow_type,
        .signal_name = signal_name,
        .options = options,
        .args = out.args,
        .signal_args = .{ .payloads = signal_payloads.items, .context = context },
        .header = out.header,
    });
}

/// Encodes `input`, adds the propagated values to the Nexus headers (see
/// `nexusHeadersWithPropagated`), and schedules a Nexus operation through the outbound
/// interceptors.
pub fn executeNexusOperation(inst: *Instance, comptime by_name: bool, service: []const u8, operation: []const u8, options: workflow.NexusOperationOptions, input: anytype) workflow.NexusOperationFuture(converter.Payload) {
    if (inst.wio.refuse(if (by_name) "executeNexusOperationByName" else "executeNexusOperation")) return .{ .ctx = &inst.ctx, .state = error.InvalidOptions };
    const context = inst.nexusContext(options.endpoint, service, operation);
    const payload = converter.toPayloadWithContext(inst.arena(), &context, input) catch return .{ .ctx = &inst.ctx, .state = error.OutOfMemory };
    var with_propagated = options;
    with_propagated.headers = inst.nexusHeadersWithPropagated(options.headers) catch return .{ .ctx = &inst.ctx, .state = error.OutOfMemory };
    const outer = inst.nexus_by_name;
    inst.nexus_by_name = by_name;
    defer inst.nexus_by_name = outer;
    return inst.outboundNext().executeNexusOperation(.{ .service = service, .operation = operation, .options = with_propagated, .payload = payload });
}

/// The converter context of the input, result and failures of the Nexus operation the names
/// give: the namespace, the propagated values and the operation's names in `nexus`, without
/// the run's workflow fields, since the handler is no workflow or activity of this run. An
/// operation on the system endpoint (`nexus/system.zig`) gets no `nexus`. Borrows the names.
pub fn nexusContext(inst: *const Instance, endpoint: []const u8, service: []const u8, operation: []const u8) converter.Context {
    var context: converter.Context = .{ .values = &inst.propagated, .namespace = inst.namespace };
    if (!std.mem.eql(u8, endpoint, system.endpoint)) context.nexus = .{ .endpoint = endpoint, .service = service, .operation = operation };
    return context;
}

/// The converter context of the Nexus operation with sequence number `seq`, which the
/// worker's codecs get for its schedule command and its resolutions, late ones included;
/// null when no operation has that seq or it is on the system endpoint. Points into the
/// run's arena.
pub fn nexusCodecContext(inst: *const Instance, seq: u32) ?*const converter.Context {
    const state = inst.nexus_codecs.get(seq) orelse return null;
    return &state.context;
}

/// The caller's Nexus headers with the propagated values added: `headers` as given when the
/// propagators write nothing, otherwise `headers` in order without any named
/// `propagation.nexus_header_name` (ignoring case), followed by that header. `headers` is not
/// modified; a new list is arena memory.
fn nexusHeadersWithPropagated(inst: *Instance, headers: []const client.NexusHeader) error{OutOfMemory}![]const client.NexusHeader {
    const a = inst.arena();
    const value = (try propagation.injectNexusHeader(inst.propagators, a, inst.currentPropagated())) orelse return headers;
    var out: std.ArrayList(client.NexusHeader) = try .initCapacity(a, headers.len + 1);
    for (headers) |h| if (!std.ascii.eqlIgnoreCase(h.name, propagation.nexus_header_name)) out.appendAssumeCapacity(h);
    out.appendAssumeCapacity(.{ .name = propagation.nexus_header_name, .value = value });
    return out.items;
}

/// Requests another workflow's cancellation through the outbound interceptors.
pub fn cancelExternalWorkflow(inst: *Instance, workflow_id: []const u8, run_id: []const u8, options: workflow.CancelExternalOptions) workflow.CancelExternalFuture {
    if (inst.wio.refuse("cancelExternalWorkflow")) return .{ .ctx = &inst.ctx, .state = error.InvalidOptions };
    return inst.outboundNext().cancelExternalWorkflow(.{
        .workflow_id = workflow_id,
        .run_id = run_id,
        .reason = options.reason,
        .event_groups = options.event_groups,
    });
}

/// The state of an activity an interceptor refused: already failed with `f` (wrapped as
/// an activity failure), never scheduled. Arena memory.
pub fn rejectedActivity(inst: *Instance, activity_type: []const u8, f: failure_mod.Application) ScheduleError!*ActivityState {
    const a = inst.arena();
    const cause = try a.create(Failure);
    cause.* = try failure_mod.application(a, f);
    const out = try a.create(Failure);
    out.* = .{
        .message = try a.print("activity \"{s}\" was refused by a workflow interceptor", .{activity_type}),
        .source = failure_mod.source,
        .cause = cause,
        .failure_info = .{ .activity_failure_info = .{ .activity_type = .{ .name = try a.dupe(u8, activity_type) } } },
    };
    const state = try a.create(ActivityState);
    state.* = .{ .seq = 0, .outcome = .{ .failed = out }, .context = inst.converter_context };
    return state;
}

/// The state of a child workflow an interceptor refused, as `rejectedActivity`.
pub fn rejectedChild(inst: *Instance, workflow_type: []const u8, f: failure_mod.Application) ScheduleError!*ChildState {
    const a = inst.arena();
    const cause = try a.create(Failure);
    cause.* = try failure_mod.application(a, f);
    const out = try a.create(Failure);
    out.* = .{
        .message = try a.print("child workflow \"{s}\" was refused by a workflow interceptor", .{workflow_type}),
        .source = failure_mod.source,
        .cause = cause,
        .failure_info = .{ .child_workflow_execution_failure_info = .{
            .namespace = inst.namespace,
            .workflow_type = .{ .name = try a.dupe(u8, workflow_type) },
        } },
    };
    const state = try a.create(ChildState);
    state.* = .{ .seq = 0, .workflow_id = "", .workflow_type = out.failure_info.?.child_workflow_execution_failure_info.workflow_type.?.name, .cancellation_type = .try_cancel, .outcome = .{ .failed = out }, .context = inst.converter_context };
    return state;
}

/// The state of a Nexus operation an interceptor refused, as `rejectedActivity`: a Nexus
/// operation failure naming the endpoint, service and operation, caused by `f`.
pub fn rejectedNexusOperation(inst: *Instance, endpoint: []const u8, service: []const u8, operation: []const u8, f: failure_mod.Application) ScheduleError!*NexusOperationState {
    const a = inst.arena();
    const cause = try a.create(Failure);
    cause.* = try failure_mod.application(a, f);
    const endpoint_copy = try a.dupe(u8, endpoint);
    const service_copy = try a.dupe(u8, service);
    const operation_copy = try a.dupe(u8, operation);
    const out = try a.create(Failure);
    out.* = .{
        .message = try a.print("nexus operation \"{s}\" of service \"{s}\" was refused by a workflow interceptor", .{ operation, service }),
        .source = failure_mod.source,
        .cause = cause,
        .failure_info = .{ .nexus_operation_execution_failure_info = .{
            .endpoint = endpoint_copy,
            .service = service_copy,
            .operation = operation_copy,
        } },
    };
    const state = try a.create(NexusOperationState);
    state.* = .{
        .seq = 0,
        .endpoint = endpoint_copy,
        .service = service_copy,
        .operation = operation_copy,
        .cancellation_type = .abandon,
        .outcome = .{ .failed = out },
    };
    state.context = inst.nexusContext(state.endpoint, state.service, state.operation);
    return state;
}

// ---------------------------------------------------------------- activities

pub const ScheduleError = error{ OutOfMemory, InvalidOptions };
/// `SessionFailed`: the activity's session had failed, so it wasn't scheduled.
pub const ActivityScheduleError = ScheduleError || error{SessionFailed};

/// Creates the state of a new activity, local or remote: both share one sequence space.
fn newActivity(inst: *Instance, activity_type: []const u8, cancellation_type: ActivityState.CancellationType) !*ActivityState {
    const a = inst.arena();
    const state = try a.create(ActivityState);
    state.* = .{ .seq = inst.next_activity_seq, .cancellation_type = cancellation_type, .activity_type = activity_type, .scheduled_in = inst.activations };
    try inst.activities.put(a, state.seq, state);
    try inst.activity_codecs.put(a, state.seq, state);
    inst.next_activity_seq += 1;
    return state;
}

fn scheduleActivity(inst: *Instance, activity_type: []const u8, options: workflow.ActivityOptions, args: []const converter.Payload, header: converter.Header, codec_fields: []const []const u8) ScheduleError!*ActivityState {
    // Checked before `newActivity`, so a refused call takes no sequence number.
    if (options.start_to_close_timeout == null and options.schedule_to_close_timeout == null) {
        inst.logger.warn("activity options need start_to_close_timeout or schedule_to_close_timeout", .{ .ActivityType = activity_type });
        return error.InvalidOptions;
    }
    try inst.validateEventGroups("executeActivity", options.event_groups);
    const a = inst.arena();
    const markers = try inst.mergeEventGroupMarkers(inst.currentEventGroupMarkers(), options.event_groups);
    const state = try inst.newActivity(activity_type, options.cancellation_type);
    const seq = state.seq;

    const activity_id = if (options.activity_id.len > 0) try a.dupe(u8, options.activity_id) else try a.print("{d}", .{seq});
    state.context = inst.converter_context;
    state.context.activity_type = try inst.intern(activity_type);
    state.context.activity_id = activity_id;
    var cmd: cmd_pb.ScheduleActivity = .{
        .seq = seq,
        .activity_id = activity_id,
        .activity_type = activity_type,
        .task_queue = if (options.task_queue.len > 0) options.task_queue else inst.info.task_queue,
        .arguments = try payloadList(a, args),
        .headers = try header.toEntries(cmd_pb.ScheduleActivity.HeadersEntry, a),
        .schedule_to_close_timeout = proto_time.durationToProto(options.schedule_to_close_timeout),
        .schedule_to_start_timeout = proto_time.durationToProto(options.schedule_to_start_timeout),
        .start_to_close_timeout = proto_time.durationToProto(options.start_to_close_timeout),
        .heartbeat_timeout = proto_time.durationToProto(options.heartbeat_timeout),
        .cancellation_type = protoCancellationType(options.cancellation_type),
        .do_not_eagerly_execute = options.disable_eager_execution,
    };
    if (options.retry_policy) |rp| cmd.retry_policy = try protoRetryPolicy(a, rp);
    if (options.priority) |p| cmd.priority = .{
        .priority_key = p.priority_key,
        .fairness_key = p.fairness_key,
        .fairness_weight = p.fairness_weight,
    };
    cmd.versioning_intent = protoVersioningIntent(options.versioning_intent);
    const names = try inst.copyCodecFields(codec_fields);
    try inst.reserveCodecFields(names);
    try inst.emit(.{
        .user_metadata = try summaryMetadata(a, options.summary),
        .event_group_markers = markers,
        .variant = .{ .schedule_activity = cmd },
    });
    inst.markEmitted(.schedule_activity, seq, names);
    return state;
}

/// A command's `user_metadata` for a summary, or null for none.
fn summaryMetadata(a: Allocator, summary: []const u8) error{OutOfMemory}!?sdk_pb.UserMetadata {
    if (summary.len == 0) return null;
    return .{ .summary = try converter.toPayload(a, summary) };
}

fn scheduleLocalActivity(inst: *Instance, activity_type: []const u8, options: workflow.LocalActivityOptions, args: []const converter.Payload, header: converter.Header, codec_fields: []const []const u8) ScheduleError!*ActivityState {
    if (options.start_to_close_timeout == null and options.schedule_to_close_timeout == null) {
        inst.logger.warn("local activity options need start_to_close_timeout or schedule_to_close_timeout", .{ .ActivityType = activity_type });
        return error.InvalidOptions;
    }
    try inst.validateEventGroups("executeLocalActivity", options.event_groups);
    const a = inst.arena();
    const event_group_markers = try inst.mergeEventGroupMarkersSlice(inst.currentEventGroupMarkers(), options.event_groups);
    const state = try inst.newActivity(activity_type, options.cancellation_type);
    const activity_id = if (options.activity_id.len > 0) try a.dupe(u8, options.activity_id) else try a.print("{d}", .{state.seq});
    state.context = inst.converter_context;
    state.context.activity_type = try inst.intern(activity_type);
    state.context.activity_id = activity_id;
    const local = try a.create(ActivityState.Local);
    local.* = .{
        .cmd = .{
            .seq = state.seq,
            .activity_id = activity_id,
            .activity_type = activity_type,
            .arguments = try payloadList(a, args),
            .headers = try header.toEntries(cmd_pb.ScheduleLocalActivity.HeadersEntry, a),
            .schedule_to_close_timeout = proto_time.durationToProto(options.schedule_to_close_timeout),
            .schedule_to_start_timeout = proto_time.durationToProto(options.schedule_to_start_timeout),
            .start_to_close_timeout = proto_time.durationToProto(options.start_to_close_timeout),
            .local_retry_threshold = proto_time.durationToProto(options.local_retry_threshold),
            .cancellation_type = protoCancellationType(options.cancellation_type),
            .include_arguments_in_marker = options.arguments_in_marker,
        },
        .id_from_seq = options.activity_id.len == 0,
        .user_metadata = try summaryMetadata(a, options.summary),
        .codec_fields = try inst.copyCodecFields(codec_fields),
        .event_group_markers = event_group_markers,
    };
    if (options.retry_policy) |rp| local.cmd.retry_policy = try protoRetryPolicy(a, rp);
    state.local = local;
    try inst.reserveCodecFields(local.codec_fields);
    try inst.emit(.{
        .user_metadata = local.user_metadata,
        .event_group_markers = try eventGroupMarkerList(a, local.event_group_markers),
        .variant = .{ .schedule_local_activity = local.cmd },
    });
    inst.markEmitted(.schedule_local_activity, local.cmd.seq, local.codec_fields);
    return state;
}

/// Handles a local activity's DoBackoff: the core gave up retrying it on the worker, so the
/// workflow waits on a timer, then schedules the attempt the core named (`retryLocalActivity`).
fn startLocalBackoff(inst: *Instance, state: *ActivityState, b: result_pb.DoBackoff) !void {
    const a = inst.arena();
    const local = state.local orelse {
        inst.task_failure = "the core asked to back off a remote activity";
        return;
    };
    local.cmd.attempt = b.attempt;
    local.cmd.original_schedule_time = b.original_schedule_time;
    const seq = inst.next_timer_seq;
    inst.next_timer_seq += 1;
    try inst.backoffs.put(a, seq, state);
    local.backoff_timer = seq;
    try inst.emit(.{
        .event_group_markers = try eventGroupMarkerList(a, local.event_group_markers),
        .variant = .{ .start_timer = .{
            .seq = seq,
            .start_to_fire_timeout = b.backoff_duration orelse .{},
        } },
    });
}

/// Schedules a local activity's next attempt after its backoff timer fired. The attempt gets
/// a new seq, as the core requires.
fn retryLocalActivity(inst: *Instance, state: *ActivityState) !void {
    const a = inst.arena();
    const local = state.local.?;
    local.backoff_timer = null;
    state.seq = inst.next_activity_seq;
    try inst.activities.put(a, state.seq, state);
    try inst.activity_codecs.put(a, state.seq, state);
    inst.next_activity_seq += 1;
    local.cmd.seq = state.seq;
    if (local.id_from_seq) {
        local.cmd.activity_id = try a.print("{d}", .{state.seq});
        state.context.activity_id = local.cmd.activity_id;
    }
    try inst.reserveCodecFields(local.codec_fields);
    try inst.emit(.{
        .user_metadata = local.user_metadata,
        .event_group_markers = try eventGroupMarkerList(a, local.event_group_markers),
        .variant = .{ .schedule_local_activity = local.cmd },
    });
    inst.markEmitted(.schedule_local_activity, local.cmd.seq, local.codec_fields);
}

fn protoCancellationType(t: ActivityState.CancellationType) cmd_pb.ActivityCancellationType {
    return switch (t) {
        .try_cancel => .TRY_CANCEL,
        .wait_cancellation_completed => .WAIT_CANCELLATION_COMPLETED,
        .abandon => .ABANDON,
    };
}

/// For the activity, start-child and continue-as-new commands; `.unspecified` is the proto's
/// zero value, so a command that doesn't set it is unchanged.
fn protoVersioningIntent(intent: workflow.VersioningIntent) proto.coresdk.common.VersioningIntent {
    return switch (intent) {
        .unspecified => .UNSPECIFIED,
        .compatible => .COMPATIBLE,
        .default => .DEFAULT,
    };
}

/// A start's retry policy as the workflow sees it: absent and zero intervals are null, which
/// is what `workflow.RetryPolicy` means by unset. Type names are copied into `a`.
fn zigRetryPolicy(a: Allocator, p: common.RetryPolicy) error{OutOfMemory}!workflow.RetryPolicy {
    const types = try a.alloc([]const u8, p.non_retryable_error_types.items.len);
    for (p.non_retryable_error_types.items, types) |t, *d| d.* = try a.dupe(u8, t);
    return .{
        .initial_interval = proto_time.positiveDurationFromProto(p.initial_interval),
        .backoff_coefficient = p.backoff_coefficient,
        .maximum_interval = proto_time.positiveDurationFromProto(p.maximum_interval),
        .maximum_attempts = p.maximum_attempts,
        .non_retryable_error_types = types,
    };
}

fn protoRetryPolicy(a: Allocator, rp: workflow.RetryPolicy) !common.RetryPolicy {
    var p: common.RetryPolicy = .{
        .initial_interval = proto_time.durationToProto(rp.initial_interval),
        .backoff_coefficient = rp.backoff_coefficient,
        .maximum_interval = proto_time.durationToProto(rp.maximum_interval),
        .maximum_attempts = rp.maximum_attempts,
    };
    try p.non_retryable_error_types.appendSlice(a, rp.non_retryable_error_types);
    return p;
}

/// The longest activity type name a wait records; longer ones end in "...".
const max_wait_name = 64;

/// `name`, or as much of it as fits in `buf` with "..." after it, cut before a UTF-8 lead
/// byte so no character is split. The answer escapes what's left anyway
/// (`call_sites.text`); the cut keeps a valid name readable.
fn truncatedName(buf: *[max_wait_name]u8, name: []const u8) []const u8 {
    if (name.len <= buf.len) {
        @memcpy(buf[0..name.len], name);
        return buf[0..name.len];
    }
    var cut: usize = buf.len - 3;
    while (cut > 0 and name[cut] & 0xc0 == 0x80) cut -= 1;
    @memcpy(buf[0..cut], name[0..cut]);
    @memcpy(buf[cut..][0..3], "...");
    return buf[0 .. cut + 3];
}

/// Blocks the calling coroutine until the activity resolves. When the coroutine is canceled
/// while waiting, requests the activity's cancellation and returns error.Canceled: at once
/// for `try_cancel` and `abandon`, and for `wait_cancellation_completed` once the core
/// resolves the activity (the server recorded its end). If the activity completed or failed
/// instead of acknowledging the cancel, that outcome is kept for the caller and the cancel
/// request is re-armed, so the coroutine's next cancelable wait returns error.Canceled.
/// Eviction ends any of these waits with error.Canceled.
pub fn awaitActivity(inst: *Instance, state: *ActivityState) error{Canceled}!void {
    if (state.outcome != null) return;
    if (inst.wio.refuse("ActivityFuture.get")) return error.Canceled;
    // The type name is copied to this coroutine's stack while it is still valid (the wait
    // began in the activation that scheduled the activity); later, only the seq is known.
    var name_buf: [max_wait_name]u8 = undefined;
    const known = state.scheduled_in == inst.activations;
    const name = if (known) truncatedName(&name_buf, state.activity_type) else "";
    const seq: ?u32 = if (known) null else state.seq;
    const reason: WorkflowIo.Wait.Reason = if (state.local == null)
        .{ .what = "activity", .name = name, .seq = seq }
    else if (state.activity_type.ptr == side_effect_activity_type.ptr)
        .{ .what = "a side effect (Context.sideEffect)" }
    else
        .{ .what = "local activity", .name = name, .seq = seq };
    var entry: FutureWaiters.Entry = .{ .wait = inst.wio.newWaitPoint(reason) };
    state.waiters.add(&entry);
    defer state.waiters.remove(&entry);
    var canceled = false;
    while (state.outcome == null) {
        if (inst.evicting) return error.Canceled;
        // A cancel also wakes the wait point, so each block starts from a fresh one.
        entry.wait = inst.wio.newWaitPoint(reason);
        inst.wio.waitFor(&entry.wait, !canceled) catch |err| {
            inst.cancelActivity(state);
            if (state.cancellation_type != .wait_cancellation_completed) return err;
            canceled = true;
        };
    }
    if (!canceled) return;
    if (state.outcome.? == .cancelled) return error.Canceled;
    inst.wio.io().recancel();
}

/// Blocks the calling coroutine until another coroutine's mutable side effect recording
/// resolves. Unlike `awaitActivity`, a cancel of this coroutine returns error.Canceled
/// without canceling the recording, which belongs to the coroutine that started it.
fn awaitRecording(inst: *Instance, state: *ActivityState) error{Canceled}!void {
    const reason: WorkflowIo.Wait.Reason = .{ .what = "a mutable side effect (Context.mutableSideEffect)" };
    var entry: FutureWaiters.Entry = .{ .wait = inst.wio.newWaitPoint(reason) };
    state.waiters.add(&entry);
    defer state.waiters.remove(&entry);
    while (state.outcome == null) {
        if (inst.evicting) return error.Canceled;
        entry.wait = inst.wio.newWaitPoint(reason);
        try inst.wio.waitFor(&entry.wait, true);
    }
}

pub fn cancelActivity(inst: *Instance, state: *ActivityState) void {
    if (state.outcome != null or state.cancel_requested) return;
    if (inst.wio.refuse("ActivityFuture.cancel")) return;
    state.cancel_requested = true;
    inst.requestCancel(state) catch {
        inst.task_failure = "out of memory requesting activity cancellation";
    };
}

fn requestCancel(inst: *Instance, state: *ActivityState) !void {
    const a = inst.arena();
    const local = state.local orelse
        return inst.emit(.{ .variant = .{ .request_cancel_activity = .{ .seq = state.seq } } });
    const timer = local.backoff_timer orelse
        return inst.emit(.{ .variant = .{ .request_cancel_local_activity = .{ .seq = state.seq } } });
    // Between attempts nothing runs: cancel the backoff timer and resolve here, whatever the
    // cancellation type.
    _ = inst.backoffs.remove(timer);
    local.backoff_timer = null;
    try inst.emit(.{ .variant = .{ .cancel_timer = .{ .seq = timer } } });
    state.outcome = .{ .cancelled = try localCancelFailure(a, local) };
    state.waiters.wakeAll(&inst.wio);
}

fn localCancelFailure(a: Allocator, local: *const ActivityState.Local) !*const Failure {
    const cause = try a.create(Failure);
    cause.* = .{ .message = "local activity canceled while waiting to retry", .source = failure_mod.source, .failure_info = .{ .canceled_failure_info = .{} } };
    const out = try a.create(Failure);
    out.* = .{
        .message = "Local Activity cancelled",
        .source = failure_mod.source,
        .cause = cause,
        .failure_info = .{ .activity_failure_info = .{
            .activity_type = .{ .name = local.cmd.activity_type },
            .activity_id = local.cmd.activity_id,
            .retry_state = .RETRY_STATE_CANCEL_REQUESTED,
        } },
    };
    return out;
}

fn resolveActivity(inst: *Instance, r: *const act_pb.ResolveActivity) !void {
    const kv = inst.activities.fetchRemove(r.seq) orelse return;
    const state = kv.value;
    const a = inst.arena();
    const status = (r.result orelse return).status orelse return;
    state.outcome = switch (status) {
        .completed => |s| .{ .completed = if (s.result) |p| try p.dupe(a) else null },
        .failed => |f| .{ .failed = try inst.receivedFailure(&state.context, f.failure) },
        .cancelled => |c| .{ .cancelled = try inst.receivedFailure(&state.context, c.failure) },
        .backoff => |b| {
            if (state.cancel_requested) if (state.local) |local| {
                // Canceled while the attempt ran: don't start another.
                state.outcome = .{ .cancelled = try localCancelFailure(a, local) };
                state.waiters.wakeAll(&inst.wio);
                return;
            };
            return inst.startLocalBackoff(state, b);
        },
    };
    state.waiters.wakeAll(&inst.wio);
}

// ---------------------------------------------------------------- child workflows

/// Emits StartChildWorkflowExecution for `workflow_type`. A child without an ID gets a UUID
/// drawn from the workflow's seeded randomness, so replay generates the same one.
fn startChildWorkflow(inst: *Instance, workflow_type: []const u8, options: workflow.ChildWorkflowOptions, args: []const converter.Payload, header: converter.Header, codec_fields: []const []const u8) ScheduleError!*ChildState {
    if (workflow_type.len == 0) {
        inst.logger.warn("executeChildWorkflowByName: the child workflow type is empty", .{ .ChildWorkflowID = options.id });
        return error.InvalidOptions;
    }
    // Core refuses every completion carrying a command with a string that isn't UTF-8, so the
    // run would make no progress until its timeout. Checked before anything is drawn or
    // allocated, so a refused start leaves later commands and IDs as they would have been.
    const fields = .{ .ChildWorkflowID = options.id, .WorkflowType = workflow_type };
    if (!std.unicode.utf8ValidateSlice(workflow_type)) {
        inst.logger.warn("executeChildWorkflowByName: the child workflow type is not valid UTF-8", fields);
        return error.InvalidOptions;
    }
    inline for (.{ "id", "task_queue" }) |name| {
        if (!std.unicode.utf8ValidateSlice(@field(options, name))) {
            inst.logger.warn("executeChildWorkflow: ChildWorkflowOptions." ++ name ++ " is not valid UTF-8", fields);
            return error.InvalidOptions;
        }
    }
    try inst.validateEventGroups("executeChildWorkflow", options.event_groups);
    const a = inst.arena();
    const start_event_groups = try inst.mergeEventGroupMarkersSlice(inst.currentEventGroupMarkers(), options.event_groups);
    const state = try a.create(ChildState);
    state.* = .{
        .seq = inst.next_child_seq,
        .workflow_id = if (options.id.len > 0) try a.dupe(u8, options.id) else try client.uuid(a, inst.wio.io()),
        .workflow_type = try a.dupe(u8, workflow_type),
        .cancellation_type = options.cancellation_type,
        .start_event_groups = start_event_groups,
    };
    state.context = inst.converter_context;
    state.context.workflow_id = state.workflow_id;
    state.context.workflow_type = state.workflow_type;
    var cmd: cmd_pb.StartChildWorkflowExecution = .{
        .seq = state.seq,
        .namespace = inst.namespace,
        .workflow_id = state.workflow_id,
        .workflow_type = workflow_type,
        .task_queue = if (options.task_queue.len > 0) options.task_queue else inst.info.task_queue,
        .input = try payloadList(a, args),
        .headers = try header.toEntries(cmd_pb.StartChildWorkflowExecution.HeadersEntry, a),
        .workflow_execution_timeout = proto_time.durationToProto(options.execution_timeout),
        .workflow_run_timeout = proto_time.durationToProto(options.run_timeout),
        .workflow_task_timeout = proto_time.durationToProto(options.task_timeout),
        .parent_close_policy = switch (options.parent_close_policy) {
            .terminate => .PARENT_CLOSE_POLICY_TERMINATE,
            .abandon => .PARENT_CLOSE_POLICY_ABANDON,
            .request_cancel => .PARENT_CLOSE_POLICY_REQUEST_CANCEL,
        },
        .workflow_id_reuse_policy = switch (options.id_reuse_policy) {
            .unspecified => .WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
            .allow_duplicate => .WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
            .allow_duplicate_failed_only => .WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
            .reject_duplicate => .WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
        },
        .cron_schedule = options.cron_schedule,
        .cancellation_type = switch (options.cancellation_type) {
            .try_cancel => .TRY_CANCEL,
            .wait_cancellation_requested => .WAIT_CANCELLATION_REQUESTED,
            .wait_cancellation_completed => .WAIT_CANCELLATION_COMPLETED,
            .abandon => .ABANDON,
        },
    };
    if (options.retry_policy) |rp| cmd.retry_policy = try protoRetryPolicy(a, rp);
    if (options.priority) |p| cmd.priority = .{
        .priority_key = p.priority_key,
        .fairness_key = p.fairness_key,
        .fairness_weight = p.fairness_weight,
    };
    cmd.versioning_intent = protoVersioningIntent(options.versioning_intent);
    try cmd.memo.ensureTotalCapacity(a, options.memo.len);
    for (options.memo) |f| cmd.memo.appendAssumeCapacity(.{ .key = f.name, .value = f.value });
    if (options.search_attributes.len > 0) cmd.search_attributes = sa.toProto(a, options.search_attributes, .start) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidSearchAttribute => return error.InvalidOptions,
    };
    // The command outlives the options: copy the version's strings into the run's arena.
    if (options.versioning_override) |o| {
        const copy: deployment.VersioningOverride = switch (o) {
            .auto_upgrade => .auto_upgrade,
            .pinned => |v| .{ .pinned = .{ .deployment_name = try a.dupe(u8, v.deployment_name), .build_id = try a.dupe(u8, v.build_id) } },
            .one_time => |v| .{ .one_time = .{ .deployment_name = try a.dupe(u8, v.deployment_name), .build_id = try a.dupe(u8, v.build_id) } },
        };
        cmd.versioning_override = copy.toProto();
    }
    const names = try inst.copyCodecFields(codec_fields);
    try inst.reserveCodecFields(names);
    try inst.children.put(a, state.seq, state);
    try inst.child_codecs.put(a, state.seq, state);
    inst.next_child_seq += 1;
    try inst.emit(.{
        .user_metadata = if (options.static_summary.len > 0 or options.static_details.len > 0) .{
            .summary = if (options.static_summary.len > 0) try converter.toPayload(a, options.static_summary) else null,
            .details = if (options.static_details.len > 0) try converter.toPayload(a, options.static_details) else null,
        } else null,
        .event_group_markers = try eventGroupMarkerList(a, state.start_event_groups),
        .variant = .{ .start_child_workflow_execution = cmd },
    });
    inst.markEmitted(.start_child_workflow_execution, state.seq, names);
    return state;
}

/// Blocks the calling coroutine until the child reaches `phase` (started, or closed), or
/// can't: a child that fails to start or closes before it started reaches both. Cancellation
/// works as in `awaitActivity`: it cancels the child, and with `wait_cancellation_completed`
/// waits for the core to resolve it (the child closed, or never started), and with
/// `wait_cancellation_requested` until the server recorded the request too. Eviction ends
/// the wait with error.Canceled.
pub fn awaitChild(inst: *Instance, state: *ChildState, phase: ChildState.Phase) error{Canceled}!void {
    if (state.reached(phase)) return;
    if (inst.wio.refuse(switch (phase) {
        .started => "ChildWorkflowFuture.started",
        .result => "ChildWorkflowFuture.get",
    })) return error.Canceled;
    const reason: WorkflowIo.Wait.Reason = .{ .what = switch (phase) {
        .started => "the start of child workflow",
        .result => "child workflow",
    }, .name = state.workflow_type };
    const waiters = switch (phase) {
        .started => &state.start_waiters,
        .result => &state.result_waiters,
    };
    var entry: FutureWaiters.Entry = .{ .wait = inst.wio.newWaitPoint(reason) };
    waiters.add(&entry);
    defer waiters.remove(&entry);
    var canceled = false;
    while (!state.reached(phase)) {
        if (inst.evicting) return error.Canceled;
        entry.wait = inst.wio.newWaitPoint(reason);
        inst.wio.waitFor(&entry.wait, !canceled) catch |err| {
            inst.cancelChild(state);
            switch (state.cancellation_type) {
                .try_cancel, .abandon => return err,
                .wait_cancellation_requested, .wait_cancellation_completed => canceled = true,
            }
        };
    }
    if (!canceled) return;
    if (state.outcome) |o| if (o == .cancelled) return error.Canceled;
    inst.wio.io().recancel();
}

/// Sends CancelChildWorkflowExecution; the core resolves the child as its cancellation type
/// says (and resolves a child whose start it hasn't sent yet as canceled before starting).
/// The core never reports when the server recorded the request it sends, so for a started
/// child under `wait_cancellation_requested` this sends RequestCancelExternalWorkflowExecution
/// itself instead, naming the child's workflow ID alone so it reaches the child's current run,
/// and `resolveExternal` resolves the child as canceled once it succeeds. A child not started yet goes to the core, which cancels it before it is sent or requests its
/// cancellation; `resolveChildStart` then sends that request once the child starts.
pub fn cancelChild(inst: *Instance, state: *ChildState) void {
    if (state.outcome != null or state.cancel_requested) return;
    inst.cancelChildWithOptions(state, .{}) catch |err| switch (err) {
        error.OutOfMemory => {
            inst.task_failure = "out of memory requesting child workflow cancellation";
        },
        error.InvalidOptions => unreachable,
    };
}

/// Like `cancelChild`, with a custom `reason` and optional `event_groups` merged onto the
/// child's `start_event_groups` (not the canceling coroutine's ambient scopes). Validates
/// `options` up front before checking or mutating `maybe_state`.
pub fn cancelChildWithOptions(inst: *Instance, maybe_state: ?*ChildState, options: workflow.CancelChildOptions) error{ OutOfMemory, InvalidOptions }!void {
    if (inst.wio.refuse("ChildWorkflowFuture.cancel")) return;
    if (!std.unicode.utf8ValidateSlice(options.reason)) {
        inst.logger.warn("ChildWorkflowFuture.cancelWithOptions: CancelChildOptions.reason is not valid UTF-8", .{});
        return error.InvalidOptions;
    }
    try inst.validateEventGroups("ChildWorkflowFuture.cancelWithOptions", options.event_groups);
    const state = maybe_state orelse return;
    if (state.outcome != null or state.cancel_requested) return;
    const a = inst.arena();
    const cancel_reason = if (options.reason.len > 0) try a.dupe(u8, options.reason) else "";
    const cancel_event_groups: ?[]const sdk_pb.EventGroupMarker = if (options.event_groups.len > 0)
        (try inst.mergeEventGroupMarkers(state.start_event_groups, options.event_groups)).items
    else
        null;
    if (state.cancellation_type == .wait_cancellation_requested and state.run_id != null) {
        const markers = cancel_event_groups orelse state.start_event_groups;
        const ext = inst.requestCancelExternal(state.workflow_id, "", cancel_reason, markers) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidOptions => unreachable,
        };
        state.cancel_reason = cancel_reason;
        state.cancel_event_groups = cancel_event_groups;
        state.cancel_requested = true;
        ext.child = state;
        state.cancel_request = ext;
        return;
    }
    const cmd_markers: std.ArrayList(sdk_pb.EventGroupMarker) = if (cancel_event_groups) |m|
        try eventGroupMarkerList(a, m)
    else
        .empty;
    try inst.emit(.{
        .event_group_markers = cmd_markers,
        .variant = .{ .cancel_child_workflow_execution = .{
            .child_workflow_seq = state.seq,
            .reason = if (cancel_reason.len > 0) cancel_reason else "the parent canceled the child workflow",
        } },
    });
    state.cancel_reason = cancel_reason;
    state.cancel_event_groups = cancel_event_groups;
    state.cancel_requested = true;
}

/// Sends RequestCancelExternalWorkflowExecution for a started child canceled under
/// `wait_cancellation_requested`. The request names the child's workflow ID alone, with an
/// empty run ID, so the server routes it to the child's current run: after a continue-as-new,
/// retry or cron run, the run the child started with (`state.run_id`) is closed. Go sends its
/// request the same way, but marks it child-only so that it never reaches another workflow
/// that took the ID after the child closed; the core's lang command cannot set
/// child_workflow_only, so this request can (see `workflow.ChildWorkflowCancellationType`).
fn requestChildCancel(inst: *Instance, state: *ChildState) void {
    const markers = state.cancel_event_groups orelse state.start_event_groups;
    const ext = inst.requestCancelExternal(state.workflow_id, "", state.cancel_reason, markers) catch {
        inst.task_failure = "out of memory requesting child workflow cancellation";
        return;
    };
    ext.child = state;
    state.cancel_request = ext;
}

/// The server recorded the cancellation request `requestChildCancel` sent: the child resolves
/// as canceled unless it already closed. A refused request (the child already closed) leaves
/// it to the core's resolution.
fn childCancelRecorded(inst: *Instance, state: *ChildState) !void {
    if (state.outcome != null) return;
    if (!inst.children.remove(state.seq)) return;
    const a = inst.arena();
    const cause = try a.create(Failure);
    cause.* = .{ .message = "the server recorded the child workflow's cancellation request", .source = failure_mod.source, .failure_info = .{ .canceled_failure_info = .{} } };
    const out = try a.create(Failure);
    out.* = .{
        .message = "Child Workflow execution cancelled",
        .source = failure_mod.source,
        .cause = cause,
        .failure_info = .{ .child_workflow_execution_failure_info = .{
            .namespace = inst.namespace,
            .workflow_execution = .{ .workflow_id = state.workflow_id, .run_id = state.run_id orelse "" },
            .workflow_type = .{ .name = state.workflow_type },
        } },
    };
    state.outcome = .{ .cancelled = out };
    state.wake(&inst.wio);
}

/// Fails the workflow task for a start resolution without a status, which the core always
/// sets: ignoring it would leave the coroutines waiting on the start blocked. Checked before
/// the seq lookup, since such a job is malformed whatever its seq.
fn failStartWithoutStatus(inst: *Instance, comptime job: []const u8, comptime what: []const u8, seq: u32) void {
    const tail = " without a status; the workflow task fails and is retried";
    inst.task_failure = inst.arena().print("the core sent " ++ job ++ " for " ++ what ++ " seq {d}" ++ tail, .{seq}) catch "the core sent " ++ job ++ " for a " ++ what ++ tail;
    inst.task_failure_type = "MalformedActivationJob";
}

fn resolveChildStart(inst: *Instance, r: *const act_pb.ResolveChildWorkflowExecutionStart) !void {
    const status = r.status orelse return inst.failStartWithoutStatus("ResolveChildWorkflowExecutionStart", "child workflow", r.seq);
    const state = inst.children.get(r.seq) orelse return;
    const a = inst.arena();
    switch (status) {
        .succeeded => |s| {
            state.run_id = try a.dupe(u8, s.run_id);
            if (state.cancel_requested and state.cancellation_type == .wait_cancellation_requested and state.cancel_request == null) inst.requestChildCancel(state);
        },
        .failed => |f| {
            _ = inst.children.remove(r.seq);
            state.start_refusal = switch (f.cause) {
                .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS => .already_started,
                .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE => .invalid_versioning_override,
                else => .none,
            };
            state.outcome = .{ .failed = try startFailure(inst, state, f.cause) };
        },
        .cancelled => |c| {
            _ = inst.children.remove(r.seq);
            state.outcome = .{ .cancelled = try inst.receivedFailure(&state.context, c.failure) };
        },
    }
    state.wake(&inst.wio);
}

/// A failure for a child the server refused to start; the core reports only the cause.
fn startFailure(inst: *Instance, state: *const ChildState, cause: proto.coresdk.child_workflow.StartChildWorkflowExecutionFailedCause) !*const Failure {
    const a = inst.arena();
    const reason = switch (cause) {
        .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS => "a workflow with this ID already exists",
        .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND => "the namespace was not found",
        .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE => "the versioning override is invalid",
        else => "the server gave no cause",
    };
    const out = try a.create(Failure);
    out.* = .{
        .message = try a.print("starting child workflow \"{s}\" with ID \"{s}\" failed: {s}", .{ state.workflow_type, state.workflow_id, reason }),
        .source = failure_mod.source,
        .failure_info = .{ .child_workflow_execution_failure_info = .{
            .namespace = inst.namespace,
            .workflow_execution = .{ .workflow_id = state.workflow_id },
            .workflow_type = .{ .name = state.workflow_type },
        } },
    };
    return out;
}

fn resolveChild(inst: *Instance, r: *const act_pb.ResolveChildWorkflowExecution) !void {
    const kv = inst.children.fetchRemove(r.seq) orelse return;
    const state = kv.value;
    const a = inst.arena();
    const status = (r.result orelse return).status orelse return;
    state.outcome = switch (status) {
        .completed => |s| .{ .completed = if (s.result) |p| try p.dupe(a) else null },
        .failed => |f| .{ .failed = try inst.receivedFailure(&state.context, f.failure) },
        .cancelled => |c| .{ .cancelled = try inst.receivedFailure(&state.context, c.failure) },
    };
    state.wake(&inst.wio);
}

// ---------------------------------------------------------------- Nexus operations

/// Validates the options and emits ScheduleNexusOperation with the encoded `payload`: the
/// root of the outbound interceptors' `executeNexusOperation`, so validation sees what they
/// pass on. The names, endpoint and headers are copied into the arena; `payload` must be
/// arena memory or outlive the activation.
pub fn scheduleNexusOperation(inst: *Instance, service: []const u8, operation: []const u8, options: workflow.NexusOperationOptions, payload: converter.Payload) ScheduleError!*NexusOperationState {
    const fields = .{ .NexusEndpoint = options.endpoint, .NexusService = service, .NexusOperation = operation };
    if (options.endpoint.len == 0) {
        inst.warnNexusOptions("NexusOperationOptions.endpoint is empty; name the Nexus endpoint to call through", fields);
        return error.InvalidOptions;
    }
    if (service.len == 0 or operation.len == 0) {
        inst.logger.warn("executeNexusOperationByName: the service or operation name is empty; name both", fields);
        return error.InvalidOptions;
    }
    inline for (.{ "schedule_to_close_timeout", "schedule_to_start_timeout", "start_to_close_timeout" }) |name| {
        if (@field(options, name)) |d| if (d.nanoseconds < 0) {
            inst.warnNexusOptions("NexusOperationOptions." ++ name ++ " is negative; leave it null for no limit", fields);
            return error.InvalidOptions;
        };
    }
    if (inst.nexus_by_name)
        try inst.validateEventGroups("executeNexusOperationByName", options.event_groups)
    else
        try inst.validateEventGroups("executeNexusOperation", options.event_groups);
    const a = inst.arena();
    const markers = try inst.mergeEventGroupMarkers(inst.currentEventGroupMarkers(), options.event_groups);
    const state = try a.create(NexusOperationState);
    state.* = .{
        .seq = inst.next_nexus_seq,
        .endpoint = try a.dupe(u8, options.endpoint),
        .service = try a.dupe(u8, service),
        .operation = try a.dupe(u8, operation),
        .cancellation_type = options.cancellation_type,
    };
    state.context = inst.nexusContext(state.endpoint, state.service, state.operation);
    var cmd: cmd_pb.ScheduleNexusOperation = .{
        .seq = state.seq,
        .endpoint = state.endpoint,
        .service = state.service,
        .operation = state.operation,
        .input = payload,
        .schedule_to_close_timeout = proto_time.durationToProto(options.schedule_to_close_timeout),
        .schedule_to_start_timeout = proto_time.durationToProto(options.schedule_to_start_timeout),
        .start_to_close_timeout = proto_time.durationToProto(options.start_to_close_timeout),
        .cancellation_type = switch (options.cancellation_type) {
            .wait_cancellation_completed => .WAIT_CANCELLATION_COMPLETED,
            .wait_cancellation_requested => .WAIT_CANCELLATION_REQUESTED,
            .try_cancel => .TRY_CANCEL,
            .abandon => .ABANDON,
        },
    };
    try cmd.nexus_header.ensureTotalCapacity(a, options.headers.len);
    for (options.headers) |h| cmd.nexus_header.appendAssumeCapacity(.{ .key = try a.dupe(u8, h.name), .value = try a.dupe(u8, h.value) });
    try inst.nexus_operations.put(a, state.seq, state);
    if (state.context.nexus != null) try inst.nexus_codecs.put(a, state.seq, state);
    inst.next_nexus_seq += 1;
    try inst.emit(.{
        .user_metadata = try summaryMetadata(a, options.summary),
        .event_group_markers = markers,
        .variant = .{ .schedule_nexus_operation = cmd },
    });
    return state;
}

/// Logs `problem` with the options, prefixed by the function the workflow called.
fn warnNexusOptions(inst: *Instance, comptime problem: []const u8, fields: anytype) void {
    if (inst.nexus_by_name)
        inst.logger.warn("executeNexusOperationByName: " ++ problem, fields)
    else
        inst.logger.warn("executeNexusOperation: " ++ problem, fields);
}

/// Blocks the calling coroutine until the operation reaches `phase` (started, or ended), or
/// can't: an operation whose start failed, or that ended before it started, reaches both.
/// When the coroutine is canceled while waiting, requests the operation's cancellation and
/// keeps waiting, uncanceled, for the core to resolve it: the core decides when, by the
/// cancellation type. Returns error.Canceled if it resolved as canceled; otherwise its
/// outcome is kept for the caller and the cancel request is re-armed, so the coroutine's next
/// cancelable wait returns error.Canceled. Eviction ends the wait with error.Canceled.
pub fn awaitNexusOperation(inst: *Instance, state: *NexusOperationState, phase: NexusOperationState.Phase) error{Canceled}!void {
    if (state.reached(phase)) return;
    if (inst.wio.refuse(switch (phase) {
        .started => "NexusOperationFuture.started",
        .result => "NexusOperationFuture.get",
    })) return error.Canceled;
    const reason: WorkflowIo.Wait.Reason = .{ .what = switch (phase) {
        .started => "the start of Nexus operation",
        .result => "Nexus operation",
    }, .name = state.operation };
    const waiters = switch (phase) {
        .started => &state.start_waiters,
        .result => &state.result_waiters,
    };
    var entry: FutureWaiters.Entry = .{ .wait = inst.wio.newWaitPoint(reason) };
    waiters.add(&entry);
    defer waiters.remove(&entry);
    var canceled = false;
    while (!state.reached(phase)) {
        if (inst.evicting) return error.Canceled;
        entry.wait = inst.wio.newWaitPoint(reason);
        inst.wio.waitFor(&entry.wait, !canceled) catch {
            inst.cancelNexusOperation(state);
            canceled = true;
        };
    }
    if (!canceled) return;
    if (state.outcome) |o| if (o == .canceled) return error.Canceled;
    inst.wio.io().recancel();
}

/// Sends RequestCancelNexusOperation; the core resolves the operation as its cancellation
/// type says (see `workflow.NexusOperationCancellationType`).
pub fn cancelNexusOperation(inst: *Instance, state: *NexusOperationState) void {
    if (state.outcome != null or state.cancel_requested) return;
    if (inst.wio.refuse("NexusOperationFuture.cancel")) return;
    state.cancel_requested = true;
    inst.emit(.{ .variant = .{ .request_cancel_nexus_operation = .{ .seq = state.seq } } }) catch {
        inst.task_failure = "out of memory requesting Nexus operation cancellation";
    };
}

/// Applies ResolveNexusOperationStart. A failed start ends the operation: the core sends no
/// ResolveNexusOperation after it. A job for an operation already resolved (the core may
/// resolve a canceled operation before its start) is ignored.
fn resolveNexusOperationStart(inst: *Instance, r: *const act_pb.ResolveNexusOperationStart) !void {
    const status = r.status orelse return inst.failStartWithoutStatus("ResolveNexusOperationStart", "Nexus operation", r.seq);
    const state = inst.nexus_operations.get(r.seq) orelse return;
    const a = inst.arena();
    switch (status) {
        .operation_token => |token| {
            state.token = try a.dupe(u8, token);
            state.started = true;
        },
        .started_sync => state.started = true,
        .failed => |f| {
            _ = inst.nexus_operations.remove(r.seq);
            const copy = try inst.receivedFailure(&state.context, f);
            state.outcome = if (hasFailureInfo(copy, .canceled_failure_info))
                .{ .canceled = copy }
            else if (hasFailureInfo(copy, .timeout_failure_info))
                .{ .timed_out = copy }
            else
                .{ .failed = copy };
        },
    }
    state.wake(&inst.wio);
}

/// Whether `f` or its direct cause carries `info`: the core wraps a cancellation or timeout in
/// a Nexus operation failure.
fn hasFailureInfo(f: *const Failure, info: std.meta.Tag(Failure.failure_info_union)) bool {
    if (f.failure_info) |i| if (i == info) return true;
    const cause = f.cause orelse return false;
    const i = cause.failure_info orelse return false;
    return i == info;
}

fn resolveNexusOperation(inst: *Instance, r: *const act_pb.ResolveNexusOperation) !void {
    const kv = inst.nexus_operations.fetchRemove(r.seq) orelse return;
    const state = kv.value;
    const a = inst.arena();
    const status = (r.result orelse NexusResult{}).status orelse {
        state.outcome = .{ .failed = try dupeFailure(a, .{ .message = "the core resolved the Nexus operation without a result" }) };
        state.wake(&inst.wio);
        return;
    };
    state.outcome = switch (status) {
        .completed => |p| .{ .completed = try p.dupe(a) },
        .failed => |f| .{ .failed = try inst.receivedFailure(&state.context, f) },
        .cancelled => |f| .{ .canceled = try inst.receivedFailure(&state.context, f) },
        .timed_out => |f| .{ .timed_out = try inst.receivedFailure(&state.context, f) },
    };
    state.wake(&inst.wio);
}

const NexusResult = proto.coresdk.nexus.NexusOperationResult;

// ---------------------------------------------------------------- signal-with-start

/// Validates `options` and schedules the signal-with-start: a ScheduleNexusOperation on the
/// system endpoint whose input is the request's envelope. The request names no request ID,
/// clock, or random value, so it is the same bytes on replay. `args`, `signal_args` and
/// `header` must be arena memory; the request's strings are serialized into the envelope.
fn sendSignalWithStart(
    inst: *Instance,
    workflow_type: []const u8,
    signal_name: []const u8,
    options: workflow.SignalWithStartOptions,
    args: []const converter.Payload,
    signal_args: []const converter.Payload,
    header: converter.Header,
    codec_fields: []const []const u8,
) ScheduleError!*NexusOperationState {
    const fields = .{ .WorkflowID = options.id, .WorkflowType = workflow_type, .SignalName = signal_name };
    if (options.id.len == 0) {
        inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions.id is empty; name the workflow to start and signal", fields);
        return error.InvalidOptions;
    }
    if (workflow_type.len == 0 or signal_name.len == 0) {
        inst.logger.warn("signalWithStartWorkflowByName: the workflow type or signal name is empty; name both", fields);
        return error.InvalidOptions;
    }
    if (options.id_conflict_policy == .fail) {
        inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions.id_conflict_policy .fail is refused by the server for signal-with-start; use .use_existing", fields);
        return error.InvalidOptions;
    }
    if (options.id_reuse_policy == .reject_duplicate and options.id_conflict_policy == .terminate_existing) {
        inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions.id_reuse_policy .reject_duplicate can't be used with id_conflict_policy .terminate_existing; the server refuses the pair", fields);
        return error.InvalidOptions;
    }
    inline for (.{ "execution_timeout", "run_timeout", "task_timeout", "start_delay" }) |name| {
        if (@field(options, name)) |d| if (d.nanoseconds < 0) {
            inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions." ++ name ++ " is negative; leave it null for none", fields);
            return error.InvalidOptions;
        };
    }
    // The server checks these while validating the command, and a command it refuses fails
    // the workflow task on every attempt, so `get` would never return.
    if (options.start_delay != null and options.cron_schedule.len > 0) {
        inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions.start_delay and cron_schedule can't be used together; the server refuses the pair", fields);
        return error.InvalidOptions;
    }
    inline for (.{ "id", "task_queue", "cron_schedule" }) |name| {
        if (!std.unicode.utf8ValidateSlice(@field(options, name))) {
            inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions." ++ name ++ " is not valid UTF-8", fields);
            return error.InvalidOptions;
        }
    }
    if (!std.unicode.utf8ValidateSlice(workflow_type) or !std.unicode.utf8ValidateSlice(signal_name)) {
        inst.logger.warn("signalWithStartWorkflowByName: the workflow type or signal name is not valid UTF-8", fields);
        return error.InvalidOptions;
    }
    for (options.memo) |f| if (!std.unicode.utf8ValidateSlice(f.name)) {
        inst.logger.warn("signalWithStartWorkflow: a SignalWithStartOptions.memo field name is not valid UTF-8", fields);
        return error.InvalidOptions;
    };
    if (options.retry_policy) |rp| for (rp.non_retryable_error_types) |t| if (!std.unicode.utf8ValidateSlice(t)) {
        inst.logger.warn("signalWithStartWorkflow: a SignalWithStartOptions.retry_policy.non_retryable_error_types entry is not valid UTF-8", fields);
        return error.InvalidOptions;
    };
    if (options.retry_policy) |rp| if (retryPolicyError(rp)) |problem| {
        inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions.retry_policy is one the server refuses", .{ .WorkflowID = options.id, .WorkflowType = workflow_type, .Problem = problem });
        return error.InvalidOptions;
    };
    try inst.validateEventGroups("signalWithStartWorkflow", options.event_groups);
    const a = inst.arena();
    var request: system.SignalWithStartRequest = .{
        .namespace = inst.namespace,
        .workflow_id = options.id,
        .workflow_type = .{ .name = workflow_type },
        .task_queue = .{ .name = if (options.task_queue.len > 0) options.task_queue else inst.info.task_queue, .kind = .TASK_QUEUE_KIND_NORMAL },
        .input = .{ .payloads = try payloadList(a, args) },
        .workflow_execution_timeout = proto_time.durationToProto(options.execution_timeout),
        .workflow_run_timeout = proto_time.durationToProto(options.run_timeout),
        .workflow_task_timeout = proto_time.durationToProto(options.task_timeout),
        .workflow_start_delay = proto_time.durationToProto(options.start_delay),
        .workflow_id_reuse_policy = switch (options.id_reuse_policy) {
            .unspecified => .WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED,
            .allow_duplicate => .WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
            .allow_duplicate_failed_only => .WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
            .reject_duplicate => .WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
        },
        .workflow_id_conflict_policy = switch (options.id_conflict_policy) {
            .unspecified => .WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED,
            .fail => unreachable,
            .use_existing => .WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
            .terminate_existing => .WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
        },
        .signal_name = signal_name,
        .signal_input = .{ .payloads = try payloadList(a, signal_args) },
        .cron_schedule = options.cron_schedule,
    };
    if (options.retry_policy) |rp| request.retry_policy = try protoRetryPolicy(a, rp);
    if (options.memo.len > 0) {
        var memo: common.Memo = .{};
        try memo.fields.ensureTotalCapacity(a, options.memo.len);
        for (options.memo) |f| memo.fields.appendAssumeCapacity(.{ .key = f.name, .value = f.value });
        request.memo = memo;
    }
    if (options.search_attributes.len > 0) request.search_attributes = sa.toProto(a, options.search_attributes, .start) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidSearchAttribute => {
            inst.logger.warn("signalWithStartWorkflow: SignalWithStartOptions.search_attributes holds a value the server can't index", fields);
            return error.InvalidOptions;
        },
    };
    if (header.fields.len > 0) request.header = .{ .fields = try header.toEntries(common.Header.FieldsEntry, a) };
    const payload = try system.envelope(a, request);
    const names = try inst.copyCodecFields(codec_fields);
    try inst.reserveCodecFields(names);
    const state = try inst.scheduleNexusOperation(
        system.workflow_service,
        system.signal_with_start_operation,
        .{ .endpoint = system.endpoint, .event_groups = options.event_groups },
        payload,
    );
    inst.markEmitted(.schedule_nexus_operation, state.seq, names);
    return state;
}

/// Why the server would refuse `rp` (temporalio/temporal common/retrypolicy
/// `ValidateRetryPolicy`), or null if it accepts it. Zero values mean the server's defaults.
fn retryPolicyError(rp: workflow.RetryPolicy) ?[]const u8 {
    if (rp.maximum_attempts < 0) return "maximum_attempts is negative; use 0 for unlimited";
    if (rp.backoff_coefficient != 0 and !(rp.backoff_coefficient >= 1)) return "backoff_coefficient is below 1; use 0 for the default";
    const initial: i96 = if (rp.initial_interval) |d| d.nanoseconds else 0;
    const maximum: i96 = if (rp.maximum_interval) |d| d.nanoseconds else 0;
    if (initial < 0) return "initial_interval is negative";
    if (maximum < 0) return "maximum_interval is negative";
    if (maximum > 0 and maximum < initial) return "maximum_interval is less than initial_interval";
    // The server fills in its default initial interval before it compares the two.
    if (maximum > 0 and initial == 0 and maximum < default_initial_interval_ns) return "maximum_interval is less than the server's default initial_interval of 1s; set initial_interval too";
    return null;
}

/// The initial interval the server gives a workflow retry policy that sets none (its
/// default workflow retry settings).
const default_initial_interval_ns: i96 = std.time.ns_per_s;

// ---------------------------------------------------------------- external workflows

/// Whom a signal goes to: a workflow by ID (and run ID, empty for its latest run), or a
/// child of this workflow by its workflow ID.
pub const SignalTarget = union(enum) {
    execution: struct { workflow_id: []const u8, run_id: []const u8 },
    child: []const u8,
};

/// Emits SignalExternalWorkflowExecution sending `signal_name` with `args` and `header` (arena
/// memory) to `target`. The name and IDs are copied into the arena. `converted_with` is the
/// context the arguments were converted with, borrowed for the call: the command's codec
/// context keeps its workflow type when it names the same target.
fn sendSignalExternal(inst: *Instance, target: SignalTarget, signal_name: []const u8, args: []const converter.Payload, header: converter.Header, codec_fields: []const []const u8, converted_with: *const converter.Context, direct_event_groups: []const workflow.EventGroup) ScheduleError!*ExternalState {
    const workflow_id = switch (target) {
        .execution => |e| e.workflow_id,
        .child => |id| id,
    };
    if (workflow_id.len == 0) {
        inst.logger.warn("signalExternalWorkflow: the target workflow ID is empty", .{ .SignalName = signal_name });
        return error.InvalidOptions;
    }
    try inst.validateEventGroups("signalExternalWorkflow", direct_event_groups);
    const a = inst.arena();
    const markers = try inst.mergeEventGroupMarkers(inst.currentEventGroupMarkers(), direct_event_groups);
    const names = try inst.copyCodecFields(codec_fields);
    try inst.reserveCodecFields(names);
    const state = try inst.newExternal(.signal, workflow_id);
    // The receiving worker decodes the signal with its run's identity: the target's. A signal
    // to the run's own workflow ID, with or without a run ID, is decoded by this same run, so
    // it gets the run's own type; any other signal by workflow ID gets none.
    state.context = inst.converter_context;
    state.context.workflow_id = state.workflow_id;
    state.context.workflow_type = if (std.mem.eql(u8, inst.converter_context.workflow_id, state.workflow_id))
        try inst.intern(inst.converter_context.workflow_type)
    else if (converted_with.workflow_type.len > 0 and std.mem.eql(u8, converted_with.workflow_id, state.workflow_id))
        try inst.intern(converted_with.workflow_type)
    else
        "";
    try inst.emit(.{
        .event_group_markers = markers,
        .variant = .{ .signal_external_workflow_execution = .{
            .seq = state.seq,
            .signal_name = try a.dupe(u8, signal_name),
            .args = try payloadList(a, args),
            .headers = try header.toEntries(cmd_pb.SignalExternalWorkflowExecution.HeadersEntry, a),
            .target = switch (target) {
                .execution => |e| .{ .workflow_execution = .{
                    .namespace = inst.namespace,
                    .workflow_id = state.workflow_id,
                    .run_id = try a.dupe(u8, e.run_id),
                } },
                .child => .{ .child_workflow_id = state.workflow_id },
            },
        } },
    });
    inst.markEmitted(.signal_external_workflow_execution, state.seq, names);
    return state;
}

fn cancelExternalWithDirectGroups(inst: *Instance, workflow_id: []const u8, run_id: []const u8, reason: []const u8, direct_event_groups: []const workflow.EventGroup) ScheduleError!*ExternalState {
    if (workflow_id.len == 0) {
        inst.logger.warn("cancelExternalWorkflow: the target workflow ID is empty", .{});
        return error.InvalidOptions;
    }
    if (!std.unicode.utf8ValidateSlice(reason)) {
        inst.logger.warn("cancelExternalWorkflow: CancelExternalOptions.reason is not valid UTF-8", .{ .WorkflowID = workflow_id });
        return error.InvalidOptions;
    }
    try inst.validateEventGroups("cancelExternalWorkflow", direct_event_groups);
    const markers = try inst.mergeEventGroupMarkersSlice(inst.currentEventGroupMarkers(), direct_event_groups);
    return inst.requestCancelExternal(workflow_id, run_id, reason, markers);
}

/// Emits RequestCancelExternalWorkflowExecution for the workflow `workflow_id` (`run_id` empty
/// for its latest run), with `reason` (empty for none). The strings are copied into the arena.
fn requestCancelExternal(inst: *Instance, workflow_id: []const u8, run_id: []const u8, reason: []const u8, event_groups: []const sdk_pb.EventGroupMarker) ScheduleError!*ExternalState {
    if (workflow_id.len == 0) {
        inst.logger.warn("cancelExternalWorkflow: the target workflow ID is empty", .{});
        return error.InvalidOptions;
    }
    // The command's reason is a protobuf string: invalid UTF-8 would fail encoding the whole
    // activation's completion on every attempt.
    if (!std.unicode.utf8ValidateSlice(reason)) {
        inst.logger.warn("cancelExternalWorkflow: CancelExternalOptions.reason is not valid UTF-8", .{ .WorkflowID = workflow_id });
        return error.InvalidOptions;
    }
    const a = inst.arena();
    const state = try inst.newExternal(.cancel, workflow_id);
    try inst.emit(.{
        .event_group_markers = try eventGroupMarkerList(a, event_groups),
        .variant = .{ .request_cancel_external_workflow_execution = .{
            .seq = state.seq,
            .workflow_execution = .{
                .namespace = inst.namespace,
                .workflow_id = state.workflow_id,
                .run_id = try a.dupe(u8, run_id),
            },
            .reason = try a.dupe(u8, reason),
        } },
    });
    return state;
}

fn newExternal(inst: *Instance, kind: ExternalState.Kind, workflow_id: []const u8) !*ExternalState {
    const a = inst.arena();
    const state = try a.create(ExternalState);
    state.* = .{ .seq = inst.next_external_seq, .kind = kind, .workflow_id = try a.dupe(u8, workflow_id) };
    try inst.externals.put(a, state.seq, state);
    inst.next_external_seq += 1;
    return state;
}

/// Blocks the calling coroutine until the core resolves the signal or cancellation request.
/// When the coroutine is canceled while waiting, returns error.Canceled at once; for a signal
/// it also sends CancelSignalWorkflow, which withdraws the signal if the server hasn't
/// recorded it yet (a recorded signal is delivered anyway). A cancellation request can't be
/// withdrawn. Eviction ends the wait with error.Canceled.
pub fn awaitExternal(inst: *Instance, state: *ExternalState) error{Canceled}!void {
    if (state.outcome != null) return;
    if (inst.wio.refuse(switch (state.kind) {
        .signal => "SignalExternalFuture.get",
        .cancel => "CancelExternalFuture.get",
    })) return error.Canceled;
    const reason: WorkflowIo.Wait.Reason = .{ .what = switch (state.kind) {
        .signal => "a signal to external workflow",
        .cancel => "a cancellation request to external workflow",
    }, .name = state.workflow_id };
    var entry: FutureWaiters.Entry = .{ .wait = inst.wio.newWaitPoint(reason) };
    state.waiters.add(&entry);
    defer state.waiters.remove(&entry);
    while (state.outcome == null) {
        if (inst.evicting) return error.Canceled;
        entry.wait = inst.wio.newWaitPoint(reason);
        inst.wio.waitFor(&entry.wait, true) catch |err| {
            inst.cancelExternal(state);
            return err;
        };
    }
}

/// `SignalExternalFuture.cancel`: `cancelExternal`, refused in read-only code. A cancellation
/// request has no command that withdraws it, so canceling its future does nothing.
pub fn cancelSignalExternal(inst: *Instance, state: *ExternalState) void {
    if (state.kind != .signal or state.outcome != null or state.cancel_requested) return;
    if (inst.wio.refuse("SignalExternalFuture.cancel")) return;
    inst.cancelExternal(state);
}

fn cancelExternal(inst: *Instance, state: *ExternalState) void {
    if (state.kind != .signal or state.outcome != null or state.cancel_requested) return;
    state.cancel_requested = true;
    inst.emit(.{ .variant = .{ .cancel_signal_workflow = .{ .seq = state.seq } } }) catch {
        inst.task_failure = "out of memory canceling a signal to an external workflow";
    };
}

/// Applies a ResolveSignalExternalWorkflow or ResolveRequestCancelExternalWorkflow job: no
/// failure means the server delivered it. A canceled failure is a signal withdrawn before it
/// was sent; `not_found` is from the job's cause.
fn resolveExternal(inst: *Instance, seq: u32, failure: ?Failure, not_found: bool) !void {
    const kv = inst.externals.fetchRemove(seq) orelse return;
    const state = kv.value;
    const f = failure orelse {
        state.outcome = .delivered;
        state.waiters.wakeAll(&inst.wio);
        if (state.child) |child| try inst.childCancelRecorded(child);
        return;
    };
    const a = inst.arena();
    const copy = try a.create(Failure);
    copy.* = try f.dupe(a);
    if (inst.failure_converter) |c| copy.* = try c.fromFailure(a, &inst.converter_context, copy.*);
    if (copy.failure_info != null and copy.failure_info.? == .canceled_failure_info) {
        state.outcome = .{ .canceled = copy };
    } else {
        copy.message = try a.print("{s} (workflow ID \"{s}\")", .{ copy.message, state.workflow_id });
        state.outcome = if (not_found) .{ .not_found = copy } else .{ .failed = copy };
    }
    state.waiters.wakeAll(&inst.wio);
}

/// A failure user code will read, from the core: a copy in the run's arena of `f`, passed
/// through the failure converter with `context`. A missing failure is the SDK's own report
/// and isn't converted. Called from the job loop outside the coroutines, where
/// `Scheduler.sdk_work` is clear, so a converter that blocks counts as workflow code.
fn receivedFailure(inst: *Instance, context: *const converter.Context, f: ?Failure) !*const Failure {
    const a = inst.arena();
    const v = f orelse return dupeFailure(a, null);
    const out = try a.create(Failure);
    out.* = try v.dupe(a);
    if (inst.failure_converter) |c| out.* = try c.fromFailure(a, context, out.*);
    return out;
}

/// The failure `f` that user code's error `err` came to, as the failure converter sends it
/// with `context`, or `f` without a converter. Memory from `a`. Never called under
/// `Scheduler.sdk_work`, so a converter that blocks counts as workflow code.
fn sendFailure(inst: *const Instance, a: Allocator, context: *const converter.Context, err: anyerror, f: Failure) error{OutOfMemory}!Failure {
    const c = inst.failure_converter orelse return f;
    return c.toFailure(a, context, err, f);
}

fn dupeFailure(a: Allocator, f: ?Failure) !*const Failure {
    const out = try a.create(Failure);
    out.* = if (f) |v| try v.dupe(a) else .{ .message = "failed without a failure from the core" };
    return out;
}

// ---------------------------------------------------------------- interceptor chain ends

const inbound_root: interceptor.WorkflowInbound.VTable = .{
    .executeWorkflow = rootExecuteWorkflow,
    .handleSignal = rootHandleSignal,
    .handleQuery = rootHandleQuery,
    .validateUpdate = rootValidateUpdate,
    .executeUpdate = rootExecuteUpdate,
};

fn rootExecuteWorkflow(ptr: *anyopaque, input: interceptor.ExecuteWorkflowInput, _: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return inst.entry.invoke(&inst.ctx, input.args.payloads);
}

/// The root of a handler run's inbound chain: its pointer is the run, so a `next` kept and
/// called later names the handler it was handed out for.
const handler_root: interceptor.WorkflowInbound.VTable = .{
    .executeWorkflow = handlerRootExecuteWorkflow,
    .handleSignal = handlerRootHandleSignal,
    .handleQuery = handlerRootHandleQuery,
    .validateUpdate = handlerRootValidateUpdate,
    .executeUpdate = handlerRootExecuteUpdate,
};

fn handlerRootHandleSignal(ptr: *anyopaque, input: interceptor.HandleSignalInput, _: interceptor.WorkflowInbound.Next) anyerror!void {
    const run: *HandlerRun = @ptrCast(@alignCast(ptr));
    return handleSignalOf(run.inst, run, input);
}

fn handlerRootExecuteUpdate(ptr: *anyopaque, input: interceptor.UpdateInput, _: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
    const run: *HandlerRun = @ptrCast(@alignCast(ptr));
    return executeUpdateOf(run.inst, run, input);
}

fn handlerRootExecuteWorkflow(ptr: *anyopaque, input: interceptor.ExecuteWorkflowInput, next: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
    const run: *HandlerRun = @ptrCast(@alignCast(ptr));
    return rootExecuteWorkflow(run.inst, input, next);
}

fn handlerRootHandleQuery(ptr: *anyopaque, input: interceptor.HandleQueryInput, next: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
    const run: *HandlerRun = @ptrCast(@alignCast(ptr));
    return rootHandleQuery(run.inst, input, next);
}

fn handlerRootValidateUpdate(ptr: *anyopaque, input: interceptor.UpdateInput, next: interceptor.WorkflowInbound.Next) anyerror!void {
    const run: *HandlerRun = @ptrCast(@alignCast(ptr));
    return rootValidateUpdate(run.inst, input, next);
}

/// `named`, the handler run whose chain's `next` was called (null for a chain that ends in no
/// handler, such as the workflow function's), when it is a run of `kind` and the calling
/// coroutine is its own. An interceptor that calls `next` from another coroutine (one that
/// isn't a handler's, or is another handler's of either kind, say after keeping `next` from
/// an earlier call) gets `error.NotHandlerCoroutine`, and no handler runs.
fn handlerOfNext(inst: *Instance, named: ?*HandlerRun, comptime kind: std.meta.Tag(@FieldType(HandlerRun, "kind"))) error{NotHandlerCoroutine}!*HandlerRun {
    if (named) |run| if (run.kind == kind and inst.currentHandler() == run) return run;
    inst.logger.warn("a workflow interceptor called next for a " ++ @tagName(kind) ++ " from another coroutine than the handler's; call it from the coroutine the interceptor was called on", .{});
    return error.NotHandlerCoroutine;
}

fn rootHandleSignal(ptr: *anyopaque, input: interceptor.HandleSignalInput, _: interceptor.WorkflowInbound.Next) anyerror!void {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return handleSignalOf(inst, null, input);
}

fn handleSignalOf(inst: *Instance, named: ?*HandlerRun, input: interceptor.HandleSignalInput) anyerror!void {
    const run = try handlerOfNext(inst, named, .signal);
    const handler = run.kind.signal.handler;
    const args = handler.decode(inst.arena(), &inst.converter_context, input.signal_name, input.args.payloads) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => {
            inst.logger.warn("dropping a signal whose arguments don't decode as its handler's parameters", .{ .SignalName = input.signal_name, .error_name = err });
            return;
        },
    };
    return handler.call(handler.context, args);
}

fn rootHandleQuery(ptr: *anyopaque, input: interceptor.HandleQueryInput, _: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    // The worker's own answers to these come first, so no handler can shadow them.
    if (std.mem.eql(u8, input.query_type, enhanced_stack_trace_query)) return converter.toPayloadWithContext(input.arena, &inst.converter_context, try inst.enhancedStackTrace(input.arena));
    if (std.mem.eql(u8, input.query_type, workflow_metadata_query)) return converter.toPayloadWithContext(input.arena, &inst.converter_context, try inst.workflowMetadata(input.arena));
    if (inst.queries.get(input.query_type)) |handler| return handler.call(handler.context, input.arena, &inst.converter_context, input.args.payloads);
    if (std.mem.eql(u8, input.query_type, stack_trace_query)) return converter.toPayloadWithContext(input.arena, &inst.converter_context, try inst.stackTrace(input.arena));
    if (reservedQuery(input.query_type)) return error.QueryNotRegistered;
    const dynamic = inst.dynamic_query_handler orelse return error.QueryNotRegistered;
    return dynamic.call(dynamic.context, input.arena, &inst.converter_context, input.query_type, input.args.payloads);
}

/// Whether `query_type` names one of the queries Temporal's tools send for themselves (stack
/// traces, workflow metadata), which a dynamic query handler doesn't answer.
fn reservedQuery(query_type: []const u8) bool {
    return std.mem.eql(u8, query_type, "__stack_trace") or
        std.mem.eql(u8, query_type, "__enhanced_stack_trace") or
        std.mem.startsWith(u8, query_type, "__temporal");
}

fn rootValidateUpdate(ptr: *anyopaque, input: interceptor.UpdateInput, _: interceptor.WorkflowInbound.Next) anyerror!void {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    const section = inst.readOnly() orelse return error.HandlerNotFound;
    const handler = section.update_handler orelse return error.HandlerNotFound;
    const args = try handler.decode(inst.arena(), &inst.converter_context, input.update_name, input.args.payloads);
    if (handler.validate) |validate| try validate(handler.context, args);
}

fn rootExecuteUpdate(ptr: *anyopaque, input: interceptor.UpdateInput, _: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return executeUpdateOf(inst, null, input);
}

fn executeUpdateOf(inst: *Instance, named: ?*HandlerRun, input: interceptor.UpdateInput) anyerror!converter.Payload {
    const handler_run = try handlerOfNext(inst, named, .update);
    const run = handler_run.kind.update;
    const a = inst.arena();
    return run.handler.call(run.handler.context, a, run.update.responseContext(inst), try run.handler.decode(a, &inst.converter_context, input.update_name, input.args.payloads));
}

const outbound_root: interceptor.WorkflowOutbound.VTable = .{
    .executeActivity = rootExecuteActivity,
    .executeLocalActivity = rootExecuteLocalActivity,
    .executeChildWorkflow = rootExecuteChildWorkflow,
    .signalExternalWorkflow = rootSignalExternalWorkflow,
    .cancelExternalWorkflow = rootCancelExternalWorkflow,
    .continueAsNew = rootContinueAsNew,
    .sideEffect = rootSideEffect,
    .executeNexusOperation = rootExecuteNexusOperation,
    .signalWithStartWorkflow = rootSignalWithStartWorkflow,
    .logger = rootLogger,
    .metrics = rootMetrics,
    .patched = rootPatched,
};

fn rootExecuteActivity(ptr: *anyopaque, input: interceptor.ActivityInput, _: interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(converter.Payload) {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    const options = if (input.options.session) |s| inst.sessionActivityOptions(input, s) catch |err| return .{ .ctx = &inst.ctx, .state = err } else input.options;
    return .{ .ctx = &inst.ctx, .state = inst.scheduleActivity(input.activity_type, options, input.args.payloads, input.header.header(), input.header.codec_fields.items) };
}

/// The options that run an activity in `session`, on its host's task queue, after writing the
/// session's ID into the activity's header. Nothing is scheduled for a session that isn't
/// open.
fn sessionActivityOptions(inst: *Instance, input: interceptor.ActivityInput, session: *const workflow.Session) ActivityScheduleError!workflow.ActivityOptions {
    if (input.options.task_queue.len > 0) {
        inst.logger.warn("executeActivity: ActivityOptions.session and task_queue are both set; an activity in a session runs on its host's task queue, so leave task_queue empty", .{ .ActivityType = input.activity_type, .SessionID = session.id });
        return error.InvalidOptions;
    }
    switch (session.state()) {
        .open => {},
        .failed => return error.SessionFailed,
        .closed => {
            inst.logger.warn("executeActivity: the activity's session is closed: completeSession was called on it; create or recreate a session", .{ .ActivityType = input.activity_type, .SessionID = session.id });
            return error.InvalidOptions;
        },
    }
    try input.header.set(session_id_header, session.id);
    var options = input.options;
    options.task_queue = session.task_queue;
    options.session = null;
    return options;
}

fn rootExecuteLocalActivity(ptr: *anyopaque, input: interceptor.LocalActivityInput, _: interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(converter.Payload) {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return .{ .ctx = &inst.ctx, .state = inst.scheduleLocalActivity(input.activity_type, input.options, input.args.payloads, input.header.header(), input.header.codec_fields.items) };
}

fn rootSideEffect(ptr: *anyopaque, input: interceptor.SideEffectInput, _: interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(converter.Payload) {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    const options: workflow.LocalActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
    const value: [1]converter.Payload = .{input.value orelse .{}};
    const args: []const converter.Payload = if (input.value != null) &value else &.{};
    const state = inst.scheduleLocalActivity(side_effect_activity_type, options, args, .{}, &.{}) catch |err| return .{ .ctx = &inst.ctx, .state = err };
    // A side effect's value is the run's own, encoded in the workflow with its context. The
    // worker that runs the local activity has no header to read the run's values from.
    state.context = inst.converter_context;
    state.side_effect_codec_context = state.context;
    state.side_effect_codec_context.?.values = &.empty;
    return .{ .ctx = &inst.ctx, .state = state };
}

fn rootExecuteChildWorkflow(ptr: *anyopaque, input: interceptor.ChildWorkflowInput, _: interceptor.WorkflowOutbound.Next) workflow.ChildWorkflowFuture(converter.Payload) {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return .{ .ctx = &inst.ctx, .state = inst.startChildWorkflow(input.workflow_type, input.options, input.args.payloads, input.header.header(), input.header.codec_fields.items) };
}

fn rootExecuteNexusOperation(ptr: *anyopaque, input: interceptor.NexusOperationInput, _: interceptor.WorkflowOutbound.Next) workflow.NexusOperationFuture(converter.Payload) {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return .{ .ctx = &inst.ctx, .state = inst.scheduleNexusOperation(input.service, input.operation, input.options, input.payload) };
}

fn rootSignalWithStartWorkflow(ptr: *anyopaque, input: interceptor.SignalWithStartInput, _: interceptor.WorkflowOutbound.Next) workflow.SignalWithStartFuture {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    const workflow_id = inst.arena().dupe(u8, input.options.id) catch return .{ .ctx = &inst.ctx, .workflow_id = "", .state = error.OutOfMemory };
    return .{
        .ctx = &inst.ctx,
        .workflow_id = workflow_id,
        .state = inst.sendSignalWithStart(input.workflow_type, input.signal_name, input.options, input.args.payloads, input.signal_args.payloads, input.header.header(), input.header.codec_fields.items),
    };
}

fn rootSignalExternalWorkflow(ptr: *anyopaque, input: interceptor.SignalExternalInput, _: interceptor.WorkflowOutbound.Next) workflow.SignalExternalFuture {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    const target: SignalTarget = if (input.child) .{ .child = input.workflow_id } else .{ .execution = .{ .workflow_id = input.workflow_id, .run_id = input.run_id } };
    return .{ .ctx = &inst.ctx, .state = inst.sendSignalExternal(target, input.signal_name, input.args.payloads, input.header.header(), input.header.codec_fields.items, input.args.context, input.event_groups) };
}

fn rootCancelExternalWorkflow(ptr: *anyopaque, input: interceptor.CancelExternalInput, _: interceptor.WorkflowOutbound.Next) workflow.CancelExternalFuture {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return .{ .ctx = &inst.ctx, .state = inst.cancelExternalWithDirectGroups(input.workflow_id, input.run_id, input.reason, input.event_groups) };
}

fn rootContinueAsNew(ptr: *anyopaque, input: interceptor.ContinueAsNewInput, _: interceptor.WorkflowOutbound.Next) interceptor.WorkflowOutbound.ContinueAsNewError!void {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return inst.recordContinueAsNew(input.workflow_type, input.options, input.args.payloads, input.header.header(), input.header.codec_fields.items);
}

fn rootLogger(ptr: *anyopaque, _: interceptor.LoggerInput, _: interceptor.WorkflowOutbound.Next) log.Logger {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return inst.workflowLogger();
}

fn rootMetrics(ptr: *anyopaque, _: interceptor.MetricsInput, _: interceptor.WorkflowOutbound.Next) metrics_mod.Handler {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return inst.metrics;
}

fn rootPatched(ptr: *anyopaque, input: interceptor.PatchInput, _: interceptor.WorkflowOutbound.Next) bool {
    const inst: *Instance = @ptrCast(@alignCast(ptr));
    return inst.patch(input.patch_id, input.deprecated, input.event_groups);
}

/// The logger workflow code gets before the outbound interceptors: the run's `logger`, gated
/// by `log_silenced` instead of `replaying`. Left on when `Options.log_during_replay` is set
/// (`logger.replaying == null`).
fn workflowLogger(inst: *Instance) log.Logger {
    var l = inst.logger;
    if (l.replaying != null) l.replaying = &inst.log_silenced;
    return l;
}

// ---------------------------------------------------------------- timers (WorkflowIo host)

const host_vtable: WorkflowIo.Host.VTable = .{
    .now = hostNow,
    .startTimer = hostStartTimer,
    .cancelTimer = hostCancelTimer,
    .dropCoveredWake = hostDropCoveredWake,
};

fn hostNow(ctx: *anyopaque) std.Io.Timestamp {
    const inst: *Instance = @ptrCast(@alignCast(ctx));
    return .{ .nanoseconds = inst.now_ns };
}

/// `io.sleep` with options (`summary`, `event_groups`) on its StartTimer command. Like
/// `io.sleep`, it checks for cancellation first and emits CancelTimer when canceled while the
/// timer runs.
pub fn sleep(inst: *Instance, duration: std.Io.Duration, options: workflow.SleepOptions) std.Io.Cancelable!void {
    // `io.sleep` starts its timer before it first yields, so no other coroutine can start a
    // timer while the summary and event groups are set.
    inst.timer_summary = options.summary;
    inst.timer_event_groups = options.event_groups;
    defer {
        const unconsumed = inst.timer_event_groups;
        inst.timer_summary = "";
        inst.timer_event_groups = &.{};
        if (unconsumed.len > 0 and (duration.nanoseconds <= 0 or inst.wio.currentReadOnly() == null)) {
            inst.warnInvalidEventGroups("sleep", unconsumed);
        }
    }
    return inst.wio.io().sleep(duration, .awake);
}

fn hostStartTimer(ctx: *anyopaque, timer: *WorkflowIo.Timer, duration: std.Io.Duration) void {
    const inst: *Instance = @ptrCast(@alignCast(ctx));
    const summary = inst.timer_summary;
    const direct_groups = inst.timer_event_groups;
    inst.timer_summary = "";
    inst.timer_event_groups = &.{};
    const seq = inst.next_timer_seq;
    inst.next_timer_seq += 1;
    timer.host_data = seq;
    inst.timers.put(inst.arena(), seq, timer) catch {
        inst.task_failure = "out of memory starting a timer";
        return;
    };
    const metadata = summaryMetadata(inst.arena(), summary) catch {
        inst.task_failure = "out of memory starting a timer";
        return;
    };
    const markers = inst.mergeEventGroupMarkersLenient("sleep", inst.currentEventGroupMarkers(), direct_groups) catch {
        inst.task_failure = "out of memory starting a timer";
        return;
    };
    inst.emit(.{
        .user_metadata = metadata,
        .event_group_markers = markers,
        .variant = .{ .start_timer = .{
            .seq = seq,
            .start_to_fire_timeout = proto_time.durationToProto(duration),
        } },
    }) catch {
        inst.task_failure = "out of memory starting a timer";
    };
}

/// Consulted only when a covered wake is about to be dropped, so a task that drops none
/// doesn't record the flag.
fn hostDropCoveredWake(ctx: *anyopaque) bool {
    const inst: *Instance = @ptrCast(@alignCast(ctx));
    return inst.hasSdkFlag(.covered_futex_wakes_dropped);
}

fn hostCancelTimer(ctx: *anyopaque, timer: *WorkflowIo.Timer) void {
    const inst: *Instance = @ptrCast(@alignCast(ctx));
    const seq: u32 = @intCast(timer.host_data);
    _ = inst.timers.remove(seq);
    inst.emit(.{ .variant = .{ .cancel_timer = .{ .seq = seq } } }) catch {
        inst.task_failure = "out of memory canceling a timer";
    };
}
