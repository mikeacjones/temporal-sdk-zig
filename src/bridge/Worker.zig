//! An sdk-core worker: it polls a task queue and hands out workflow activations, activity
//! tasks, and Nexus tasks as serialized protobuf, and takes back serialized completions.
//!
//! Lifecycle:
//!
//! 1. `init`, then optionally `validate` (checks the namespace and task queue with the server).
//! 2. Poll and complete. Every activation and task that a poll returns must be completed,
//!    including cache-eviction activations, or shutdown will not finish.
//! 3. `initiateShutdown`. Keep polling each enabled task type until its poll returns null
//!    (shut down), completing whatever arrives meanwhile.
//! 4. `finalizeShutdown` once no poll, completion, or `initiateShutdown` call is in flight (on
//!    any thread), then `deinit`. Finalizing moves the core worker out of its handle; a
//!    concurrent `initiateShutdown` would use the moved-from worker and can leave the moved one
//!    holding a lock forever, so finalizing never finishes. After it, call only `deinit`.
//!
//! Polls wait without cancellation: abandoning one could drop an activation the core then
//! waits on forever. Stop polling with `initiateShutdown` instead.
//!
//! The `failure: ?*?[]u8` slot that many functions take belongs to the caller, who sets it to
//! null before the first call and frees it when done. It must be null or hold memory from the
//! same `gpa` passed to the call. Each such function frees what the slot holds and sets it to
//! null before doing anything else, so after the call the slot holds this call's message or
//! null: never an earlier call's text, also when the call succeeded, returned
//! `error.OutOfMemory` before reaching the core, or could not copy the core's message.

const Worker = @This();

const std = @import("std");
const c = @import("core_c");
const bytes = @import("bytes.zig");
const clearFailure = bytes.clearFailure;
const Runtime = @import("Runtime.zig");
const Connection = @import("Connection.zig");
const Completion = @import("completion.zig").Completion;
const slot_supplier = @import("slot_supplier.zig");
const handToCore = @import("tsan.zig").handToCore;
const takeFromCore = @import("tsan.zig").takeFromCore;
const Allocator = std.mem.Allocator;
const Io = std.Io;

ptr: *c.TemporalCoreWorker,
runtime: Runtime,
/// The adapters of the tuner's custom suppliers, by `slot_supplier.SlotType` (workflow,
/// activity, local activity, Nexus). Owned: `deinit` frees them after the core worker.
slot_suppliers: [4]?*slot_supplier.Adapter = @splat(null),

/// Core-level worker options. The public worker API maps its options onto these.
pub const Options = struct {
    namespace: []const u8,
    task_queue: []const u8,
    versioning: Versioning = .{ .none = .{} },
    /// Empty uses the connection's identity.
    identity_override: []const u8 = "",
    max_cached_workflows: u32 = 1000,
    tuner: Tuner = .{},
    task_types: TaskTypes = .{},
    sticky_queue_schedule_to_start_timeout_ms: u64 = 10_000,
    max_heartbeat_throttle_interval_ms: u64 = 60_000,
    default_heartbeat_throttle_interval_ms: u64 = 30_000,
    /// 0 means unlimited.
    max_activities_per_second: f64 = 0,
    /// 0 means unlimited.
    max_task_queue_activities_per_second: f64 = 0,
    /// How long running activities get after shutdown starts before they are canceled.
    graceful_shutdown_period_ms: u64 = 0,
    workflow_task_pollers: PollerBehavior = .{ .simple_maximum = 5 },
    nonsticky_to_sticky_poll_ratio: f32 = 0.2,
    activity_task_pollers: PollerBehavior = .{ .simple_maximum = 5 },
    nexus_task_pollers: PollerBehavior = .{ .simple_maximum = 5 },
    /// Fail the workflow, not just the task, on nondeterminism.
    nondeterminism_as_workflow_fail: bool = false,
    nondeterminism_as_workflow_fail_for_types: []const []const u8 = &.{},
    plugins: []const Plugin = &.{},
    storage_drivers: []const []const u8 = &.{},
    disable_payload_error_limit: bool = false,
    /// 0 disables eager activity execution.
    max_eager_activity_reservations_per_workflow_task: u32 = 3,

    pub const Versioning = union(enum) {
        none: struct { build_id: []const u8 = "" },
        deployment: struct {
            deployment_name: []const u8,
            build_id: []const u8,
            use_worker_versioning: bool = true,
            /// temporal.api.enums.v1.VersioningBehavior; 0 is unspecified.
            default_versioning_behavior: i32 = 0,
        },
        legacy_build_id: struct { build_id: []const u8 },
    };

    pub const Tuner = struct {
        workflow: SlotSupplier = .{ .fixed = 100 },
        activity: SlotSupplier = .{ .fixed = 100 },
        local_activity: SlotSupplier = .{ .fixed = 100 },
        nexus: SlotSupplier = .{ .fixed = 100 },
    };

    pub const SlotSupplier = union(enum) {
        /// Counts above `max_fixed_slots` are lowered to it.
        fixed: usize,
        resource_based: struct {
            minimum_slots: usize,
            maximum_slots: usize,
            ramp_throttle_ms: u64,
            target_memory_usage: f64,
            target_cpu_usage: f64,
        },
        /// Called on the core's threads until `deinit` (see `slot_supplier.Supplier`).
        custom: slot_supplier.Supplier,
    };

    pub const TaskTypes = struct {
        workflows: bool = true,
        local_activities: bool = true,
        remote_activities: bool = true,
        nexus: bool = true,
    };

    pub const PollerBehavior = union(enum) {
        simple_maximum: usize,
        autoscaling: struct { minimum: usize, maximum: usize, initial: usize },
    };

    pub const Plugin = struct { name: []const u8, version: []const u8 = "" };
};

pub const InitError = error{ OutOfMemory, InvalidOptions, WorkerInitFailed };

/// Creates a worker on `connection`. The core copies the options. Returns
/// `error.InvalidOptions` before reaching the core when a string in `options` is not valid
/// UTF-8 (`bytes.checkUtf8`); `failure` (if given) then receives a message naming the field,
/// such as "worker option plugins[1].name is not valid UTF-8". On `error.WorkerInitFailed`,
/// `failure` receives the core's message. The slot is cleared on entry (see the module doc
/// comment).
pub fn init(gpa: Allocator, connection: Connection, options: Options, failure: ?*?[]u8) InitError!Worker {
    clearFailure(gpa, failure);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const adapters = try createAdapters(options.tuner);
    // Until the core has a worker that may call them.
    var adapters_owned = true;
    defer if (adapters_owned) destroyAdapters(adapters);
    const core = try coreOptions(gpa, arena_state.allocator(), options, adapters, failure);

    const result = c.temporal_core_worker_new(connection.ptr, &core);
    if (bytes.Owned.take(connection.runtime.ptr, result.fail)) |fail| {
        defer fail.deinit();
        if (result.worker) |w| {
            adapters_owned = false;
            (Worker{ .ptr = w, .runtime = connection.runtime, .slot_suppliers = adapters }).deinit();
        }
        if (failure) |f| f.* = fail.dupe(gpa) catch null;
        return error.WorkerInitFailed;
    }
    adapters_owned = false;
    return .{ .ptr = result.worker orelse {
        destroyAdapters(adapters);
        return error.WorkerInitFailed;
    }, .runtime = connection.runtime, .slot_suppliers = adapters };
}

/// A worker that replays histories instead of polling a server, plus the handle histories
/// are pushed through. It shuts itself down once the pusher is freed and every pushed history
/// has been replayed.
pub const Replayer = struct {
    worker: Worker,
    pusher: ?*c.TemporalCoreWorkerReplayPusher,

    /// Pushes a serialized temporal.api.history.v1.History to replay as `workflow_id`.
    /// Returns `error.InvalidArgument` when `workflow_id` is not valid UTF-8, before reaching
    /// the core, which reads it as a Rust string without checking; `failure` (if given) then
    /// receives a message naming `workflow_id`, without its bytes. On `error.ReplayPushFailed`
    /// it receives the core's message.
    pub fn push(r: Replayer, gpa: Allocator, workflow_id: []const u8, history: []const u8, failure: ?*?[]u8) error{ InvalidArgument, ReplayPushFailed }!void {
        clearFailure(gpa, failure);
        if (!std.unicode.utf8ValidateSlice(workflow_id)) {
            if (failure) |f| f.* = gpa.dupe(u8, "workflow_id is not valid UTF-8") catch null;
            return error.InvalidArgument;
        }
        const result = c.temporal_core_worker_replay_push(r.worker.ptr, r.pusher, bytes.ref(workflow_id), bytes.ref(history));
        const fail = bytes.Owned.take(r.worker.runtime.ptr, result.fail) orelse return;
        defer fail.deinit();
        if (failure) |f| f.* = fail.dupe(gpa) catch null;
        return error.ReplayPushFailed;
    }

    /// Signals that no more histories will be pushed.
    pub fn finishPushing(r: *Replayer) void {
        if (r.pusher) |p| c.temporal_core_worker_replay_pusher_free(p);
        r.pusher = null;
    }
};

/// Creates a replay worker. Only workflow task options matter for replay. Every string in
/// `options` must still be valid UTF-8; `error.InvalidOptions` and `failure` are as for `init`.
pub fn initReplayer(gpa: Allocator, runtime: Runtime, options: Options, failure: ?*?[]u8) InitError!Replayer {
    clearFailure(gpa, failure);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const adapters = try createAdapters(options.tuner);
    var adapters_owned = true;
    defer if (adapters_owned) destroyAdapters(adapters);
    const core = try coreOptions(gpa, arena_state.allocator(), options, adapters, failure);
    const result = c.temporal_core_worker_replayer_new(runtime.ptr, &core);
    if (bytes.Owned.take(runtime.ptr, result.fail)) |fail| {
        defer fail.deinit();
        if (result.worker) |w| {
            adapters_owned = false;
            (Worker{ .ptr = w, .runtime = runtime, .slot_suppliers = adapters }).deinit();
        }
        if (result.worker_replay_pusher) |p| c.temporal_core_worker_replay_pusher_free(p);
        if (failure) |f| f.* = fail.dupe(gpa) catch null;
        return error.WorkerInitFailed;
    }
    adapters_owned = false;
    return .{
        .worker = .{ .ptr = result.worker orelse {
            destroyAdapters(adapters);
            return error.WorkerInitFailed;
        }, .runtime = runtime, .slot_suppliers = adapters },
        .pusher = result.worker_replay_pusher,
    };
}

/// An adapter for each custom supplier of `tuner`, by slot type. On failure none is left.
/// They come from `Runtime.kept_allocator`, not the caller's allocator: a forwarding runtime
/// keeps them after `deinit`, until the runtime is freed, which may be after the caller's
/// allocator has ended.
fn createAdapters(tuner: Options.Tuner) error{OutOfMemory}![4]?*slot_supplier.Adapter {
    var adapters: [4]?*slot_supplier.Adapter = @splat(null);
    errdefer destroyAdapters(adapters);
    for ([_]Options.SlotSupplier{ tuner.workflow, tuner.activity, tuner.local_activity, tuner.nexus }, &adapters) |s, *out| switch (s) {
        .custom => |supplier| out.* = try slot_supplier.Adapter.create(Runtime.kept_allocator, supplier),
        .fixed, .resource_based => {},
    };
    return adapters;
}

/// Frees adapters no core worker was given, or whose worker never existed.
fn destroyAdapters(adapters: [4]?*slot_supplier.Adapter) void {
    for (adapters) |a| if (a) |p| p.destroy();
}

/// The core's options for `options`, borrowing its strings. Returns `error.InvalidOptions`,
/// with a message in `failure`, when one of them is not valid UTF-8: the core reads them as
/// Rust strings without checking.
fn coreOptions(gpa: Allocator, arena: Allocator, options: Options, adapters: [4]?*slot_supplier.Adapter, failure: ?*?[]u8) error{ OutOfMemory, InvalidOptions }!c.TemporalCoreWorkerOptions {
    try bytes.checkUtf8(gpa, "worker option", options, &.{}, failure);
    var core: c.TemporalCoreWorkerOptions = std.mem.zeroes(c.TemporalCoreWorkerOptions);
    core.namespace_ = bytes.ref(options.namespace);
    core.task_queue = bytes.ref(options.task_queue);
    switch (options.versioning) {
        .none => |v| {
            core.versioning_strategy.tag = c.TemporalCoreWorkerVersioningStrategy_None;
            core.versioning_strategy.unnamed_0.unnamed_0.none = .{ .build_id = bytes.ref(v.build_id) };
        },
        .deployment => |v| {
            core.versioning_strategy.tag = c.TemporalCoreWorkerVersioningStrategy_DeploymentBased;
            core.versioning_strategy.unnamed_0.unnamed_1.deployment_based = .{
                .version = .{ .deployment_name = bytes.ref(v.deployment_name), .build_id = bytes.ref(v.build_id) },
                .use_worker_versioning = v.use_worker_versioning,
                .default_versioning_behavior = v.default_versioning_behavior,
            };
        },
        .legacy_build_id => |v| {
            core.versioning_strategy.tag = c.TemporalCoreWorkerVersioningStrategy_LegacyBuildIdBased;
            core.versioning_strategy.unnamed_0.unnamed_2.legacy_build_id_based = .{ .build_id = bytes.ref(v.build_id) };
        },
    }
    core.identity_override = bytes.ref(options.identity_override);
    core.max_cached_workflows = options.max_cached_workflows;
    core.tuner = .{
        .workflow_slot_supplier = slotSupplier(options.tuner.workflow, adapters[0]),
        .activity_slot_supplier = slotSupplier(options.tuner.activity, adapters[1]),
        .local_activity_slot_supplier = slotSupplier(options.tuner.local_activity, adapters[2]),
        .nexus_task_slot_supplier = slotSupplier(options.tuner.nexus, adapters[3]),
    };
    core.task_types = .{
        .enable_workflows = options.task_types.workflows,
        .enable_local_activities = options.task_types.local_activities,
        .enable_remote_activities = options.task_types.remote_activities,
        .enable_nexus = options.task_types.nexus,
    };
    core.sticky_queue_schedule_to_start_timeout_millis = options.sticky_queue_schedule_to_start_timeout_ms;
    core.max_heartbeat_throttle_interval_millis = options.max_heartbeat_throttle_interval_ms;
    core.default_heartbeat_throttle_interval_millis = options.default_heartbeat_throttle_interval_ms;
    core.max_activities_per_second = options.max_activities_per_second;
    core.max_task_queue_activities_per_second = options.max_task_queue_activities_per_second;
    core.graceful_shutdown_period_millis = options.graceful_shutdown_period_ms;
    core.workflow_task_poller_behavior = try pollerBehavior(arena, options.workflow_task_pollers);
    core.nonsticky_to_sticky_poll_ratio = options.nonsticky_to_sticky_poll_ratio;
    core.activity_task_poller_behavior = try pollerBehavior(arena, options.activity_task_pollers);
    core.nexus_task_poller_behavior = try pollerBehavior(arena, options.nexus_task_pollers);
    core.nondeterminism_as_workflow_fail = options.nondeterminism_as_workflow_fail;
    core.nondeterminism_as_workflow_fail_for_types = try refArray(arena, options.nondeterminism_as_workflow_fail_for_types);
    const plugins = try arena.alloc(c.TemporalCorePluginInfo, options.plugins.len);
    for (options.plugins, plugins) |p, *out| out.* = .{ .name = bytes.ref(p.name), .version = bytes.ref(p.version) };
    core.plugins = .{ .data = if (plugins.len == 0) null else plugins.ptr, .size = plugins.len };
    core.storage_drivers = try refArray(arena, options.storage_drivers);
    core.disable_payload_error_limit = options.disable_payload_error_limit;
    core.max_eager_activity_reservations_per_workflow_task = options.max_eager_activity_reservations_per_workflow_task;
    return core;
}

/// Frees the worker through `Runtime.release`, which keeps it until the runtime is freed if
/// the runtime forwards logs. Call `finalizeShutdown` first if it was used: a kept worker
/// that wasn't shut down stays registered with its client. Custom slot suppliers are
/// detached first, so none is called once this returns, and their adapters are released
/// after the worker, so they outlive it.
pub fn deinit(w: Worker) void {
    for (w.slot_suppliers) |a| if (a) |p| p.detach();
    w.runtime.release(.{ .worker = w.ptr });
    for (w.slot_suppliers) |a| if (a) |p| w.runtime.release(.{ .slot_supplier = p });
}

/// Checks the namespace and task queue with the server. On `error.ValidationFailed`,
/// `failure` (if given) receives the reason.
pub fn validate(w: Worker, gpa: Allocator, io: Io, failure: ?*?[]u8) error{ OutOfMemory, ValidationFailed }!void {
    clearFailure(gpa, failure);
    const done = try Completion(?bytes.Owned).create(gpa, io, freeOwned);
    handToCore(done);
    c.temporal_core_worker_validate(w.ptr, done, onDone);
    return finishDone(gpa, done.waitUncancelable(), failure, error.ValidationFailed);
}

/// Serialized poll result, owned by the caller (free with `deinit`).
pub const Polled = bytes.Owned;

pub const PollError = error{ OutOfMemory, PollFailed };

/// Waits for the next coresdk.workflow_activation.WorkflowActivation. Returns null once the
/// worker has shut down.
pub fn pollWorkflowActivation(w: Worker, gpa: Allocator, io: Io, failure: ?*?[]u8) PollError!?Polled {
    return w.poll(gpa, io, c.temporal_core_worker_poll_workflow_activation, failure);
}

/// Waits for the next coresdk.activity_task.ActivityTask. Returns null once shut down.
pub fn pollActivityTask(w: Worker, gpa: Allocator, io: Io, failure: ?*?[]u8) PollError!?Polled {
    return w.poll(gpa, io, c.temporal_core_worker_poll_activity_task, failure);
}

/// Waits for the next coresdk.nexus.NexusTask. Returns null once shut down.
pub fn pollNexusTask(w: Worker, gpa: Allocator, io: Io, failure: ?*?[]u8) PollError!?Polled {
    return w.poll(gpa, io, c.temporal_core_worker_poll_nexus_task, failure);
}

const PollFn = *const fn (?*c.TemporalCoreWorker, ?*anyopaque, c.TemporalCoreWorkerPollCallback) callconv(.c) void;

fn poll(w: Worker, gpa: Allocator, io: Io, poll_fn: PollFn, failure: ?*?[]u8) PollError!?Polled {
    clearFailure(gpa, failure);
    const done = try Completion(PollResult).create(gpa, io, PollResult.free);
    handToCore(done);
    poll_fn(w.ptr, done, onPoll);
    const result = done.waitUncancelable();
    if (result.fail) |fail| {
        defer fail.deinit();
        if (result.success) |s| s.deinit();
        if (failure) |f| f.* = fail.dupe(gpa) catch null;
        return error.PollFailed;
    }
    return result.success;
}

pub const CompleteError = error{ OutOfMemory, CompletionFailed };

/// Sends a serialized coresdk.workflow_completion.WorkflowActivationCompletion. The bytes are
/// only read during the call.
pub fn completeWorkflowActivation(w: Worker, gpa: Allocator, io: Io, completion: []const u8, failure: ?*?[]u8) CompleteError!void {
    return w.complete(gpa, io, c.temporal_core_worker_complete_workflow_activation, completion, failure);
}

/// Sends a serialized coresdk.ActivityTaskCompletion.
pub fn completeActivityTask(w: Worker, gpa: Allocator, io: Io, completion: []const u8, failure: ?*?[]u8) CompleteError!void {
    return w.complete(gpa, io, c.temporal_core_worker_complete_activity_task, completion, failure);
}

/// Sends a serialized coresdk.nexus.NexusTaskCompletion.
pub fn completeNexusTask(w: Worker, gpa: Allocator, io: Io, completion: []const u8, failure: ?*?[]u8) CompleteError!void {
    return w.complete(gpa, io, c.temporal_core_worker_complete_nexus_task, completion, failure);
}

const CompleteFn = *const fn (?*c.TemporalCoreWorker, c.TemporalCoreByteArrayRef, ?*anyopaque, c.TemporalCoreWorkerCallback) callconv(.c) void;

fn complete(w: Worker, gpa: Allocator, io: Io, complete_fn: CompleteFn, completion: []const u8, failure: ?*?[]u8) CompleteError!void {
    clearFailure(gpa, failure);
    const done = try Completion(?bytes.Owned).create(gpa, io, freeOwned);
    handToCore(done);
    complete_fn(w.ptr, bytes.ref(completion), done, onDone);
    // Completions are always awaited: the core must learn the outcome of every task.
    return finishDone(gpa, done.waitUncancelable(), failure, error.CompletionFailed);
}

/// Records a serialized coresdk.ActivityHeartbeat. The core batches and throttles heartbeats.
pub fn recordActivityHeartbeat(w: Worker, gpa: Allocator, heartbeat: []const u8, failure: ?*?[]u8) error{HeartbeatFailed}!void {
    clearFailure(gpa, failure);
    const fail = bytes.Owned.take(w.runtime.ptr, c.temporal_core_worker_record_activity_heartbeat(w.ptr, bytes.ref(heartbeat))) orelse return;
    defer fail.deinit();
    if (failure) |f| f.* = fail.dupe(gpa) catch null;
    return error.HeartbeatFailed;
}

/// Asks the core to evict a workflow run from its cache; an eviction activation follows.
/// Returns `error.InvalidArgument`, and asks nothing, when `run_id` is not valid UTF-8: the
/// core reads it as a Rust string without checking. Run IDs from the core's own activations
/// always are.
pub fn requestWorkflowEviction(w: Worker, run_id: []const u8) error{InvalidArgument}!void {
    if (!std.unicode.utf8ValidateSlice(run_id)) return error.InvalidArgument;
    c.temporal_core_worker_request_workflow_eviction(w.ptr, bytes.ref(run_id));
}

/// Points the worker at a different connection (for example after rotating credentials).
pub fn replaceClient(w: Worker, gpa: Allocator, connection: Connection, failure: ?*?[]u8) error{ReplaceFailed}!void {
    clearFailure(gpa, failure);
    const fail = bytes.Owned.take(w.runtime.ptr, c.temporal_core_worker_replace_client(w.ptr, connection.ptr)) orelse return;
    defer fail.deinit();
    if (failure) |f| f.* = fail.dupe(gpa) catch null;
    return error.ReplaceFailed;
}

/// Starts shutdown: polls drain and then return null.
pub fn initiateShutdown(w: Worker) void {
    c.temporal_core_worker_initiate_shutdown(w.ptr);
}

/// Waits for shutdown to finish. Every poll must have returned null and every completion must
/// have finished first; otherwise this fails. No `initiateShutdown` may be running or start on
/// another thread (see the lifecycle above): the core does not guard against that, and it hangs.
pub fn finalizeShutdown(w: Worker, gpa: Allocator, io: Io, failure: ?*?[]u8) error{ OutOfMemory, ShutdownFailed }!void {
    clearFailure(gpa, failure);
    const done = try Completion(?bytes.Owned).create(gpa, io, freeOwned);
    handToCore(done);
    c.temporal_core_worker_finalize_shutdown(w.ptr, done, onDone);
    return finishDone(gpa, done.waitUncancelable(), failure, error.ShutdownFailed);
}

const PollResult = struct {
    success: ?bytes.Owned,
    fail: ?bytes.Owned,

    fn free(r: PollResult) void {
        if (r.success) |s| s.deinit();
        if (r.fail) |f| f.deinit();
    }
};

fn onPoll(user_data: ?*anyopaque, success: ?*const c.TemporalCoreByteArray, fail: ?*const c.TemporalCoreByteArray) callconv(.c) void {
    takeFromCore(user_data.?);
    const done: *Completion(PollResult) = @ptrCast(@alignCast(user_data.?));
    done.complete(.{ .success = bytes.Owned.take(null, success), .fail = bytes.Owned.take(null, fail) });
}

fn onDone(user_data: ?*anyopaque, fail: ?*const c.TemporalCoreByteArray) callconv(.c) void {
    takeFromCore(user_data.?);
    const done: *Completion(?bytes.Owned) = @ptrCast(@alignCast(user_data.?));
    done.complete(bytes.Owned.take(null, fail));
}

fn freeOwned(o: ?bytes.Owned) void {
    if (o) |v| v.deinit();
}

fn finishDone(gpa: Allocator, fail: ?bytes.Owned, failure: ?*?[]u8, comptime err: anytype) @TypeOf(err)!void {
    const f = fail orelse return;
    defer f.deinit();
    if (failure) |out| out.* = f.dupe(gpa) catch null;
    return err;
}

/// The most slots a fixed slot supplier takes: the core's semaphore panics above it (tokio's
/// `Semaphore::MAX_PERMITS`), and a panic across the C boundary aborts the process. Larger
/// counts mean "unlimited" just the same.
pub const max_fixed_slots: usize = std.math.maxInt(usize) >> 3;

/// `adapter` is the custom supplier's (`createAdapters`); null for the other kinds.
fn slotSupplier(s: Options.SlotSupplier, adapter: ?*slot_supplier.Adapter) c.TemporalCoreSlotSupplier {
    var out = std.mem.zeroes(c.TemporalCoreSlotSupplier);
    switch (s) {
        .fixed => |n| {
            out.tag = c.TemporalCoreSlotSupplier_FixedSize;
            out.unnamed_0.unnamed_0.fixed_size = .{ .num_slots = @min(n, max_fixed_slots) };
        },
        .resource_based => |r| {
            out.tag = c.TemporalCoreSlotSupplier_ResourceBased;
            out.unnamed_0.unnamed_1.resource_based = .{
                .minimum_slots = r.minimum_slots,
                .maximum_slots = r.maximum_slots,
                .ramp_throttle_ms = r.ramp_throttle_ms,
                .tuner_options = .{ .target_memory_usage = r.target_memory_usage, .target_cpu_usage = r.target_cpu_usage },
            };
        },
        .custom => {
            out.tag = c.TemporalCoreSlotSupplier_Custom;
            out.unnamed_0.unnamed_2.custom = .{ ._0 = adapter.?.callbacks() };
        },
    }
    return out;
}

fn pollerBehavior(arena: Allocator, p: Options.PollerBehavior) error{OutOfMemory}!c.TemporalCorePollerBehavior {
    switch (p) {
        .simple_maximum => |n| {
            const v = try arena.create(c.TemporalCorePollerBehaviorSimpleMaximum);
            v.* = .{ .simple_maximum = n };
            return .{ .simple_maximum = v, .autoscaling = null };
        },
        .autoscaling => |a| {
            const v = try arena.create(c.TemporalCorePollerBehaviorAutoscaling);
            v.* = .{ .minimum = a.minimum, .maximum = a.maximum, .initial = a.initial };
            return .{ .simple_maximum = null, .autoscaling = v };
        },
    }
}

fn refArray(arena: Allocator, items: []const []const u8) error{OutOfMemory}!bytes.RefArray {
    const refs = try arena.alloc(bytes.Ref, items.len);
    for (items, refs) |s, *r| r.* = bytes.ref(s);
    return bytes.refArray(refs);
}

// ---------------------------------------------------------------- tests

const testing = std.testing;
const EphemeralServer = @import("EphemeralServer.zig");
const proto = @import("../proto.zig");
const wfs = proto.temporal.api.workflowservice.v1;
const activation = proto.coresdk.workflow_activation;
const completion_pb = proto.coresdk.workflow_completion;

fn encode(msg: anytype, a: Allocator) ![]const u8 {
    var aw: std.Io.Writer.Allocating = .init(a);
    try msg.encode(&aw.writer, a);
    return aw.written();
}

fn decode(comptime T: type, data: []const u8, a: Allocator) !T {
    var r: std.Io.Reader = .fixed(data);
    return T.decode(&r, a);
}

test "a fixed slot count above the core's limit is lowered to it" {
    const huge = slotSupplier(.{ .fixed = std.math.maxInt(usize) }, null);
    try std.testing.expect(huge.tag == c.TemporalCoreSlotSupplier_FixedSize);
    try std.testing.expectEqual(max_fixed_slots, huge.unnamed_0.unnamed_0.fixed_size.num_slots);
    try std.testing.expectEqual(5, slotSupplier(.{ .fixed = 5 }, null).unnamed_0.unnamed_0.fixed_size.num_slots);
}

test "non-default options land in the core's worker options" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const core = try coreOptions(testing.allocator, arena_state.allocator(), .{
        .namespace = "ns",
        .task_queue = "q",
        .tuner = .{ .local_activity = .{ .fixed = 7 } },
        .task_types = .{ .remote_activities = false },
        .sticky_queue_schedule_to_start_timeout_ms = 2500,
        .max_heartbeat_throttle_interval_ms = 9000,
        .default_heartbeat_throttle_interval_ms = 4000,
        .max_activities_per_second = 1.5,
        .max_task_queue_activities_per_second = 2.5,
        .graceful_shutdown_period_ms = 6000,
        .max_eager_activity_reservations_per_workflow_task = 0,
    }, @splat(null), null);
    try testing.expectEqual(2500, core.sticky_queue_schedule_to_start_timeout_millis);
    try testing.expectEqual(9000, core.max_heartbeat_throttle_interval_millis);
    try testing.expectEqual(4000, core.default_heartbeat_throttle_interval_millis);
    try testing.expectEqual(1.5, core.max_activities_per_second);
    try testing.expectEqual(2.5, core.max_task_queue_activities_per_second);
    try testing.expectEqual(6000, core.graceful_shutdown_period_millis);
    try testing.expectEqual(0, core.max_eager_activity_reservations_per_workflow_task);
    try testing.expect(core.tuner.local_activity_slot_supplier.tag == c.TemporalCoreSlotSupplier_FixedSize);
    try testing.expectEqual(7, core.tuner.local_activity_slot_supplier.unnamed_0.unnamed_0.fixed_size.num_slots);
    try testing.expectEqual(100, core.tuner.activity_slot_supplier.unnamed_0.unnamed_0.fixed_size.num_slots);
    try testing.expect(!core.task_types.enable_remote_activities);
    try testing.expect(core.task_types.enable_local_activities and core.task_types.enable_workflows and core.task_types.enable_nexus);
}

/// Replay worker options that need no server.
const replay_options: Options = .{
    .namespace = "default",
    .task_queue = "utf8-check",
    .task_types = .{ .local_activities = false, .remote_activities = false, .nexus = false },
    .max_cached_workflows = 1,
};

/// Creates a replay worker with `options` and shuts it down again.
fn expectReplayerStarts(options: Options) !void {
    const rt = try testRuntime();
    defer rt.deinit();
    var replayer = try Worker.initReplayer(testing.allocator, rt, options, null);
    try shutDownReplayer(&replayer);
}

/// Stops pushing to `replayer`, shuts its worker down and frees it.
fn shutDownReplayer(replayer: *Replayer) !void {
    replayer.finishPushing();
    replayer.worker.initiateShutdown();
    while (try replayer.worker.pollWorkflowActivation(testing.allocator, testing.io, null)) |polled| polled.deinit();
    try replayer.worker.finalizeShutdown(testing.allocator, testing.io, null);
    replayer.worker.deinit();
}

fn testRuntime() !Runtime {
    return Runtime.init(testing.allocator, .{ .worker_heartbeat_interval_ms = 0 }, null);
}

/// Expects `initReplayer` to refuse `options` before reaching the core, with `message`.
fn expectReplayerRefuses(message: []const u8, options: Options) !void {
    const rt = try testRuntime();
    defer rt.deinit();
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.InvalidOptions, Worker.initReplayer(testing.allocator, rt, options, &failure));
    try testing.expectEqualStrings(message, failure orelse return error.TestExpectedMessage);
}

// sdk-core turns every string of its worker options into a Rust &str without checking it, so
// bytes that are not UTF-8 were undefined behaviour in the core instead of an error here.
test "worker options with a string that is not UTF-8 are refused with the field's path" {
    var with_plugins = replay_options;
    with_plugins.plugins = &.{ .{ .name = "ok" }, .{ .name = "\xff" } };
    try expectReplayerRefuses("worker option plugins[1].name is not valid UTF-8", with_plugins);

    var with_version = replay_options;
    with_version.plugins = &.{.{ .name = "ok", .version = "1.\xc0" }};
    try expectReplayerRefuses("worker option plugins[0].version is not valid UTF-8", with_version);

    var with_drivers = replay_options;
    with_drivers.storage_drivers = &.{ "s3", "\xff" };
    try expectReplayerRefuses("worker option storage_drivers[1] is not valid UTF-8", with_drivers);

    var with_build_id = replay_options;
    with_build_id.versioning = .{ .deployment = .{ .deployment_name = "d", .build_id = "\xfe" } };
    try expectReplayerRefuses("worker option versioning.deployment.build_id is not valid UTF-8", with_build_id);

    var with_queue = replay_options;
    with_queue.task_queue = "q\x80";
    try expectReplayerRefuses("worker option task_queue is not valid UTF-8", with_queue);
}

// The adapters made for custom suppliers before the check are freed; testing.allocator
// reports a leak otherwise.
test "a worker refused for a string that is not UTF-8 frees its custom slot suppliers' adapters" {
    var options = replay_options;
    options.tuner.workflow = .{ .custom = .{ .ptr = null, .vtable = &NeverSupplier.vtable } };
    options.identity_override = "\xff";
    try expectReplayerRefuses("worker option identity_override is not valid UTF-8", options);
}

test "worker options with non-ASCII UTF-8 strings still create a worker" {
    var options = replay_options;
    options.task_queue = "очередь-é";
    options.plugins = &.{.{ .name = "插件", .version = "1.0-β" }};
    options.storage_drivers = &.{"größe"};
    try expectReplayerStarts(options);
}

// The core reads the workflow ID as a Rust string without checking it. Bytes that are not a
// History make the core fail the push, so `error.InvalidArgument` shows it never got there.
test "Replayer.push refuses a workflow ID that is not UTF-8" {
    const rt = try testRuntime();
    defer rt.deinit();
    var replayer = try Worker.initReplayer(testing.allocator, rt, replay_options, null);
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.InvalidArgument, replayer.push(testing.allocator, "wf-\xff", "\xff\xff", &failure));
    try testing.expectEqualStrings("workflow_id is not valid UTF-8", failure orelse return error.TestExpectedMessage);
    try testing.expectError(error.InvalidArgument, replayer.push(testing.allocator, "\xc0", "", null));
    // A valid non-ASCII ID reaches the core as before, which refuses the bytes as a history.
    try testing.expectError(error.ReplayPushFailed, replayer.push(testing.allocator, "ключ-é", "\xff\xff", &failure));
    try testing.expect(std.mem.startsWith(u8, failure orelse return error.TestExpectedMessage, "Worker replay init failed"));
    try shutDownReplayer(&replayer);
}

test "requestWorkflowEviction refuses a run ID that is not UTF-8" {
    const rt = try testRuntime();
    defer rt.deinit();
    var replayer = try Worker.initReplayer(testing.allocator, rt, replay_options, null);
    try testing.expectError(error.InvalidArgument, replayer.worker.requestWorkflowEviction("run-\xff"));
    // The core ignores a request for a run it doesn't have.
    try replayer.worker.requestWorkflowEviction("запуск-é");
    try shutDownReplayer(&replayer);
}

/// A custom slot supplier that never grants a slot.
const NeverSupplier = struct {
    fn reserve(_: ?*anyopaque, _: slot_supplier.ReserveContext, _: slot_supplier.Reservation) void {}
    fn cancelReserve(_: ?*anyopaque, _: slot_supplier.Reservation) void {}
    fn tryReserve(_: ?*anyopaque, _: slot_supplier.ReserveContext) ?slot_supplier.Permit {
        return null;
    }
    fn markUsed(_: ?*anyopaque, _: slot_supplier.Permit, _: slot_supplier.SlotInfo) void {}
    fn release(_: ?*anyopaque, _: slot_supplier.Permit, _: ?slot_supplier.SlotInfo) void {}
    const vtable: slot_supplier.Supplier.VTable = .{ .reserve = reserve, .cancelReserve = cancelReserve, .tryReserve = tryReserve, .markUsed = markUsed, .release = release };
};

test "a workflow started by RPC is polled, completed, and shut down through the core" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    const url = try std.fmt.allocPrint(a, "http://{s}", .{server.target});
    const conn = try Connection.connect(testing.allocator, testing.io, rt, .{ .target_url = url, .identity = "worker-test@zig" }, null);
    defer conn.deinit();

    const task_queue = "bridge-worker-test";
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    const worker = Worker.init(testing.allocator, conn, .{
        .namespace = "default",
        .task_queue = task_queue,
        .task_types = .{ .local_activities = false, .remote_activities = false, .nexus = false },
        .workflow_task_pollers = .{ .simple_maximum = 2 },
    }, &failure) catch |err| {
        std.debug.print("worker init failed: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    defer worker.deinit();
    try worker.validate(testing.allocator, testing.io, &failure);

    // Start a workflow directly through the WorkflowService.
    const start = try conn.call(testing.allocator, testing.io, .workflow, "StartWorkflowExecution", try encode(wfs.StartWorkflowExecutionRequest{
        .namespace = "default",
        .workflow_id = "bridge-worker-wf",
        .workflow_type = .{ .name = "BridgeTest" },
        .task_queue = .{ .name = task_queue, .kind = .TASK_QUEUE_KIND_NORMAL },
        .identity = "worker-test@zig",
        .request_id = "6f1c2a0e-4b5d-4c3e-9f1a-0d2b3c4e5f60",
    }, a), .{}, null);
    testing.allocator.free(start);

    // The first activation initializes the workflow; complete it right away.
    const first = (try worker.pollWorkflowActivation(testing.allocator, testing.io, &failure)).?;
    defer first.deinit();
    const act = try decode(activation.WorkflowActivation, first.bytes(), a);
    try testing.expectEqualStrings("BridgeTest", act.jobs.items[0].variant.?.initialize_workflow.workflow_type);

    var result: proto.temporal.api.common.v1.Payload = .{ .data = "\"done\"" };
    try result.metadata.append(a, .{ .key = "encoding", .value = "json/plain" });
    var success: completion_pb.Success = .{};
    try success.commands.append(a, .{ .variant = .{ .complete_workflow_execution = .{ .result = result } } });
    try worker.completeWorkflowActivation(testing.allocator, testing.io, try encode(completion_pb.WorkflowActivationCompletion{
        .run_id = act.run_id,
        .status = .{ .successful = success },
    }, a), &failure);

    // The server now reports the workflow as completed.
    const described = try conn.call(testing.allocator, testing.io, .workflow, "DescribeWorkflowExecution", try encode(wfs.DescribeWorkflowExecutionRequest{
        .namespace = "default",
        .execution = .{ .workflow_id = "bridge-worker-wf" },
    }, a), .{}, null);
    defer testing.allocator.free(described);
    const info = (try decode(wfs.DescribeWorkflowExecutionResponse, described, a)).workflow_execution_info.?;
    try testing.expectEqual(proto.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.status);

    // Shut down: keep polling, completing evictions, until the poll reports shutdown.
    worker.initiateShutdown();
    while (try worker.pollWorkflowActivation(testing.allocator, testing.io, &failure)) |polled| {
        defer polled.deinit();
        const next = try decode(activation.WorkflowActivation, polled.bytes(), a);
        try worker.completeWorkflowActivation(testing.allocator, testing.io, try encode(completion_pb.WorkflowActivationCompletion{
            .run_id = next.run_id,
            .status = .{ .successful = .{} },
        }, a), &failure);
    }
    try worker.finalizeShutdown(testing.allocator, testing.io, &failure);
}

// Under `zig build tsan -Doptimize=ReleaseSafe` the sanitizer reports each completion that
// `validate`, `pollWorkflowActivation` and `finalizeShutdown` hand to a core thread (`onDone`,
// `onPoll`), as for `Connecting` in Connection.zig: the core is not instrumented, so only an
// annotation orders the handoff. A report makes the sanitized run exit 66. Without the
// sanitizer the annotations compile to nothing and there is no report to check, so the test
// runs only under it.
test "a worker's validate, poll and shutdown completions are handed to core threads in order" {
    if (!@import("builtin").sanitize_thread) return error.SkipZigTest;
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    const url = try std.fmt.allocPrint(testing.allocator, "http://{s}", .{server.target});
    defer testing.allocator.free(url);
    const conn = try Connection.connect(testing.allocator, testing.io, rt, .{ .target_url = url, .identity = "worker-handoff-test@zig" }, null);
    defer conn.deinit();

    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    const worker = try Worker.init(testing.allocator, conn, .{
        .namespace = "default",
        .task_queue = "bridge-worker-handoff-test",
        .task_types = .{ .local_activities = false, .remote_activities = false, .nexus = false },
        .workflow_task_pollers = .{ .simple_maximum = 2 },
    }, &failure);
    defer worker.deinit();
    try worker.validate(testing.allocator, testing.io, &failure);

    worker.initiateShutdown();
    while (try worker.pollWorkflowActivation(testing.allocator, testing.io, &failure)) |polled| polled.deinit();
    try worker.finalizeShutdown(testing.allocator, testing.io, &failure);
}

test "invalid worker options fail with the core's message" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    const url = try std.fmt.allocPrint(testing.allocator, "http://{s}", .{server.target});
    defer testing.allocator.free(url);
    const conn = try Connection.connect(testing.allocator, testing.io, rt, .{ .target_url = url, .identity = "test" }, null);
    defer conn.deinit();

    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.WorkerInitFailed, Worker.init(testing.allocator, conn, .{
        .namespace = "default",
        .task_queue = "q",
        .versioning = .{ .deployment = .{ .deployment_name = "d", .build_id = "1", .default_versioning_behavior = 99 } },
    }, &failure));
    try testing.expect(failure != null and failure.?.len > 0);
}

// The adapters `init` made for custom suppliers are freed when the core refuses the options;
// testing.allocator reports a leak otherwise.
test "a worker the core refuses frees its custom slot suppliers' adapters" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    const url = try std.fmt.allocPrint(testing.allocator, "http://{s}", .{server.target});
    defer testing.allocator.free(url);
    const conn = try Connection.connect(testing.allocator, testing.io, rt, .{ .target_url = url, .identity = "test" }, null);
    defer conn.deinit();

    const custom: Options.SlotSupplier = .{ .custom = .{ .ptr = null, .vtable = &NeverSupplier.vtable } };
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.WorkerInitFailed, Worker.init(testing.allocator, conn, .{
        .namespace = "default",
        .task_queue = "q",
        .versioning = .{ .deployment = .{ .deployment_name = "d", .build_id = "1", .default_versioning_behavior = 99 } },
        .tuner = .{ .workflow = custom, .activity = custom },
    }, &failure));
}

test "a failure slot holding an earlier message gets the core's new one without a leak" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var server = try EphemeralServer.startDevServer(testing.allocator, testing.io, rt, .{}, null);
    defer server.shutdown(testing.io, null) catch {};
    const url = try std.fmt.allocPrint(testing.allocator, "http://{s}", .{server.target});
    defer testing.allocator.free(url);
    const conn = try Connection.connect(testing.allocator, testing.io, rt, .{ .target_url = url, .identity = "test" }, null);
    defer conn.deinit();

    const invalid: Options = .{
        .namespace = "default",
        .task_queue = "q",
        .versioning = .{ .deployment = .{ .deployment_name = "d", .build_id = "1", .default_versioning_behavior = 99 } },
    };
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.WorkerInitFailed, Worker.init(testing.allocator, conn, invalid, &failure));
    try testing.expect(failure != null and !std.mem.eql(u8, failure.?, "an earlier failure"));

    // The core's message can't be copied: the slot is left empty, not with the earlier text.
    var refusing: RefuseLen = .{ .len = failure.?.len };
    const a = refusing.allocator();
    var stale: ?[]u8 = try a.dupe(u8, "an earlier failure, of another length than the core's");
    defer if (stale) |f| a.free(f);
    try testing.expect(stale.?.len != refusing.len);
    try testing.expectError(error.WorkerInitFailed, Worker.init(a, conn, invalid, &stale));
    try testing.expect(refusing.refused);
    try testing.expectEqual(null, stale);
}

/// Refuses every allocation of exactly `len` bytes (a copy of a message of that length) and
/// gives every other from `testing.allocator`.
const RefuseLen = struct {
    len: usize,
    refused: bool = false,

    fn allocator(r: *RefuseLen) Allocator {
        return .{ .ptr = r, .vtable = &.{ .alloc = alloc, .resize = Allocator.noResize, .remap = Allocator.noRemap, .free = free } };
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const r: *RefuseLen = @ptrCast(@alignCast(ptr));
        if (len == r.len) {
            r.refused = true;
            return null;
        }
        return testing.allocator.rawAlloc(len, alignment, ret_addr);
    }

    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        testing.allocator.rawFree(memory, alignment, ret_addr);
    }
};
