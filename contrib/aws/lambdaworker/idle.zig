//! Idle-timeout and in-flight task tracking via `temporal.worker.CustomSlotSupplier`.
//!
//! Wraps fixed and custom slot suppliers across all four task slot types (workflow, activity,
//! local activity, Nexus) so `markUsed` / `release` accurately track in-flight tasks without
//! falsely treating idle cached workflows or open long-polls as busy.

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const CustomSlotSupplier = temporal.worker.CustomSlotSupplier;
const SlotType = temporal.worker.SlotType;
const SlotReserveContext = temporal.worker.SlotReserveContext;
const SlotInfo = temporal.worker.SlotInfo;
const SlotPermit = temporal.worker.SlotPermit;
const SlotReservation = temporal.worker.SlotReservation;

/// Experimental: may change or be removed without notice.
/// Tracks active tasks across workflow, activity, local activity, and Nexus slot suppliers and
/// monitors continuous idle periods for serverless idle shutdown.
pub const IdleTracker = struct {
    gpa: Allocator,
    io: Io,
    idle_timeout: ?Io.Duration,
    /// Guards `active_tasks`, `tasks_executed`, and `last_idle_start`. Uses `std.atomic.Mutex`
    /// because slot supplier callbacks run on sdk-core threads and must never take an `Io` lock.
    state_mutex: std.atomic.Mutex = .unlocked,
    active_tasks: usize = 0,
    tasks_executed: u64 = 0,
    last_idle_start: Io.Timestamp,
    /// Monotonically incremented on task start/finish or worker exit and woken via futex.
    generation: std.atomic.Value(u32) = .init(0),
    /// One slot wrapper per `SlotType`, indexed by `@intFromEnum(SlotType)`.
    wrappers: [4]SlotWrapper,

    /// Experimental: may change or be removed without notice.
    pub fn init(
        gpa: Allocator,
        io: Io,
        idle_timeout: ?Io.Duration,
        worker_options: temporal.worker.Options,
    ) error{OutOfMemory}!*IdleTracker {
        const tracker = try gpa.create(IdleTracker);
        errdefer gpa.destroy(tracker);

        const now = Io.Clock.awake.now(io);
        tracker.* = .{
            .gpa = gpa,
            .io = io,
            .idle_timeout = if (idle_timeout) |d| (if (d.nanoseconds > 0) d else null) else null,
            .last_idle_start = now,
            .wrappers = undefined,
        };

        const slot_types = [_]SlotType{ .workflow, .activity, .local_activity, .nexus };
        var initialized: usize = 0;
        errdefer for (tracker.wrappers[0..initialized]) |*w| w.deinit();

        inline for (slot_types, 0..) |slot_type, i| {
            comptime std.debug.assert(@backingInt(slot_type) == i);
            tracker.wrappers[i] = try initWrapper(gpa, tracker, worker_options, slot_type);
            initialized = i + 1;
        }
        return tracker;
    }

    /// Experimental: may change or be removed without notice.
    /// Frees all tracker state. Call only after `temporal.worker.Worker.run` has returned.
    pub fn deinit(t: *IdleTracker) void {
        const gpa = t.gpa;
        for (&t.wrappers) |*w| w.deinit();
        gpa.destroy(t);
    }

    /// Experimental: may change or be removed without notice.
    /// Returns a copy of `base` with wrapped custom slot suppliers installed so in-flight tasks
    /// and idle windows are tracked. Resource-based slots (allowed only when `idle_timeout` is
    /// null) pass through unchanged. When `base.sessions` is set (also allowed only when
    /// `idle_timeout` is null), a `.fixed` activity supplier also passes through unchanged so
    /// `Worker` preserves the caller's activity limit when sizing the session host queue.
    pub fn applyToWorkerOptions(t: *IdleTracker, base: temporal.worker.Options) temporal.worker.Options {
        var out = base;
        const defaults: temporal.worker.Options = .{};
        // Reset fixed max_concurrent_* fields when installing a tuner so Worker.checkTuner
        // accepts the wrapped tuner.
        if (base.tuner == null) {
            out.max_concurrent_workflow_task_executions = defaults.max_concurrent_workflow_task_executions;
            out.max_concurrent_activity_executions = defaults.max_concurrent_activity_executions;
            out.max_concurrent_local_activity_executions = defaults.max_concurrent_local_activity_executions;
            out.max_concurrent_nexus_task_executions = defaults.max_concurrent_nexus_task_executions;
        }
        const resource_targets = if (base.tuner) |tn| tn.resource_targets else null;
        out.tuner = .{
            .workflow = t.wrappedSlotSupplier(base, .workflow),
            .activity = t.wrappedSlotSupplier(base, .activity),
            .local_activity = t.wrappedSlotSupplier(base, .local_activity),
            .nexus = t.wrappedSlotSupplier(base, .nexus),
            .resource_targets = resource_targets,
        };
        return out;
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the `CustomSlotSupplier` for `slot_type` (for direct unit testing).
    pub fn supplier(t: *IdleTracker, slot_type: SlotType) CustomSlotSupplier {
        return t.wrappers[@backingInt(slot_type)].customSupplier();
    }

    /// Experimental: may change or be removed without notice.
    /// Resets the start of the idle clock to `now` if no tasks are currently active.
    pub fn resetIdleStart(t: *IdleTracker, now: Io.Timestamp) void {
        t.lockState();
        defer t.state_mutex.unlock();
        if (t.active_tasks == 0) {
            t.last_idle_start = now;
        }
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the number of currently executing tasks across all wrapped slot types.
    pub fn activeTasks(t: *IdleTracker) usize {
        t.lockState();
        defer t.state_mutex.unlock();
        return t.active_tasks;
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the total number of tasks started (`markUsed`) during this invocation.
    pub fn tasksExecuted(t: *IdleTracker) u64 {
        t.lockState();
        defer t.state_mutex.unlock();
        return t.tasks_executed;
    }

    /// Experimental: may change or be removed without notice.
    /// Returns the remaining duration before `idle_timeout` fires at `now`, `.zero` if idle
    /// shutdown is due immediately, or `null` if idle timeout is disabled or tasks are active.
    pub fn idleRemaining(t: *IdleTracker, now: Io.Timestamp) ?Io.Duration {
        const timeout = t.idle_timeout orelse return null;
        t.lockState();
        defer t.state_mutex.unlock();
        if (t.active_tasks > 0) return null;
        const elapsed_ns = now.nanoseconds -| t.last_idle_start.nanoseconds;
        if (elapsed_ns <= 0) return timeout;
        const rem = timeout.nanoseconds -| elapsed_ns;
        if (rem <= 0) return .zero;
        return .fromNanoseconds(rem);
    }

    /// Experimental: may change or be removed without notice.
    /// Reads the current change generation for use with `waitForChange`.
    pub fn currentGeneration(t: *const IdleTracker) u32 {
        return t.generation.load(.acquire);
    }

    /// Experimental: may change or be removed without notice.
    /// Wakes any task waiting in `waitForChange`.
    pub fn notifyChange(t: *IdleTracker) void {
        _ = t.generation.fetchAdd(1, .release);
        t.io.futexWake(u32, &t.generation.raw, std.math.maxInt(u32));
    }

    /// Upper bound on a single futex wait slice so arbitrarily large durations (such as
    /// `Io.Duration.max`) never overflow OS `timespec` / `ktime_t` limits and trigger `EINVAL`
    /// busy-loops. Callers loop until their deadline or idle expiry elapses.
    const max_wait_slice: Io.Duration = .fromSeconds(3600);

    /// Experimental: may change or be removed without notice.
    /// Waits until `generation` differs from `expected_gen`, `timeout` elapses, or the task is
    /// canceled.
    pub fn waitForChange(t: *IdleTracker, expected_gen: u32, timeout: ?Io.Duration) Io.Cancelable!void {
        if (timeout) |d| {
            const clamped: Io.Duration = if (d.nanoseconds > max_wait_slice.nanoseconds)
                max_wait_slice
            else if (d.nanoseconds < 0)
                .zero
            else
                d;
            try t.io.futexWaitTimeout(u32, &t.generation.raw, expected_gen, .{
                .duration = .{ .raw = clamped, .clock = .awake },
            });
        } else {
            try t.io.futexWait(u32, &t.generation.raw, expected_gen);
        }
    }

    /// Experimental: may change or be removed without notice.
    /// Records the start of a task tracked outside the four main slot suppliers (such as a
    /// session host-queue activity attempt, or an unwrapped fixed main-queue activity attempt
    /// when `sessions` is enabled and `idle_timeout` is disabled).
    pub fn recordTaskStart(t: *IdleTracker) void {
        t.onTaskStart();
    }

    /// Experimental: may change or be removed without notice.
    /// Records the completion of a task started with `recordTaskStart`.
    pub fn recordTaskFinish(t: *IdleTracker) void {
        t.onTaskFinish();
    }

    fn onTaskStart(t: *IdleTracker) void {
        {
            t.lockState();
            defer t.state_mutex.unlock();
            t.active_tasks += 1;
            t.tasks_executed += 1;
        }
        t.notifyChange();
    }

    fn onTaskFinish(t: *IdleTracker) void {
        {
            t.lockState();
            defer t.state_mutex.unlock();
            if (t.active_tasks > 0) t.active_tasks -= 1;
            if (t.active_tasks == 0) {
                t.last_idle_start = Io.Clock.awake.now(t.io);
            }
        }
        t.notifyChange();
    }

    fn lockState(t: *IdleTracker) void {
        while (!t.state_mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn shouldWrapSlotSupplier(base: temporal.worker.Options, slot_type: SlotType) bool {
        const orig = slotSupplierFor(base, slot_type);
        return switch (orig) {
            .resource_based => false,
            // Leave fixed activity slots unwrapped when sessions are enabled (idle_timeout is
            // necessarily null) so Worker.activitySlotBase preserves the caller's fixed limit
            // instead of falling back to the hard-coded 100 base for custom suppliers.
            .fixed => !(slot_type == .activity and base.sessions != null),
            .custom => true,
        };
    }

    fn wrappedSlotSupplier(t: *IdleTracker, base: temporal.worker.Options, slot_type: SlotType) temporal.worker.SlotSupplier {
        const orig = slotSupplierFor(base, slot_type);
        if (!shouldWrapSlotSupplier(base, slot_type)) return orig;
        return .{ .custom = t.wrappers[@backingInt(slot_type)].customSupplier() };
    }

    fn slotSupplierFor(base: temporal.worker.Options, slot_type: SlotType) temporal.worker.SlotSupplier {
        if (base.tuner) |tn| {
            return switch (slot_type) {
                .workflow => tn.workflow,
                .activity => tn.activity,
                .local_activity => tn.local_activity,
                .nexus => tn.nexus,
            };
        }
        return switch (slot_type) {
            .workflow => .{ .fixed = base.max_concurrent_workflow_task_executions },
            .activity => .{ .fixed = base.max_concurrent_activity_executions },
            .local_activity => .{ .fixed = base.max_concurrent_local_activity_executions },
            .nexus => .{ .fixed = base.max_concurrent_nexus_task_executions },
        };
    }

    /// Cap on preallocated pending reservation capacity per fixed slot wrapper.
    const max_preallocated_pending: usize = 1024;

    fn preallocatedPendingCapacity(max_slots: usize) usize {
        return @min(@max(max_slots, 16), max_preallocated_pending);
    }

    fn initWrapper(
        gpa: Allocator,
        tracker: *IdleTracker,
        base: temporal.worker.Options,
        slot_type: SlotType,
    ) error{OutOfMemory}!SlotWrapper {
        const orig = slotSupplierFor(base, slot_type);
        const kind: SlotWrapper.Kind = if (!shouldWrapSlotSupplier(base, slot_type))
            .passthrough
        else switch (orig) {
            .fixed => |n| .{
                .fixed = .{
                    .max_slots = n,
                    .pending = try std.ArrayListUnmanaged(SlotReservation).initCapacity(
                        gpa,
                        preallocatedPendingCapacity(n),
                    ),
                },
            },
            .custom => |inner| .{ .custom = inner },
            .resource_based => unreachable,
        };
        return .{
            .gpa = gpa,
            .tracker = tracker,
            .kind = kind,
        };
    }
};

const SlotWrapper = struct {
    gpa: Allocator,
    tracker: *IdleTracker,
    kind: Kind,
    mutex: std.atomic.Mutex = .unlocked,
    /// Permit IDs for which `markUsed` fired and `release` has not yet fired.
    used_permits: std.AutoHashMapUnmanaged(usize, void) = .empty,
    /// Fallback count if `used_permits.getOrPut` ever hits OOM inside `markUsed`.
    untracked_used: usize = 0,

    const Kind = union(enum) {
        fixed: FixedPool,
        custom: CustomSlotSupplier,
        passthrough,
    };

    const FixedPool = struct {
        max_slots: usize,
        in_use: usize = 0,
        next_permit: usize = 1,
        pending: std.ArrayListUnmanaged(SlotReservation) = .empty,

        fn peekPermit(f: *const FixedPool) SlotPermit {
            return @fromBackingInt(@intCast(f.next_permit));
        }

        fn advancePermit(f: *FixedPool) void {
            f.next_permit +%= 1;
            if (f.next_permit == 0) f.next_permit = 1;
        }
    };

    const vtable: CustomSlotSupplier.VTable = .{
        .reserve = reserve,
        .cancelReserve = cancelReserve,
        .tryReserve = tryReserve,
        .markUsed = markUsed,
        .release = release,
        .availableSlots = availableSlots,
    };

    fn deinit(w: *SlotWrapper) void {
        w.used_permits.deinit(w.gpa);
        switch (w.kind) {
            .fixed => |*f| f.pending.deinit(w.gpa),
            .custom, .passthrough => {},
        }
    }

    fn customSupplier(w: *SlotWrapper) CustomSlotSupplier {
        return .{ .ptr = w, .vtable = &vtable };
    }

    fn of(ptr: ?*anyopaque) *SlotWrapper {
        return @ptrCast(@alignCast(ptr.?));
    }

    fn lock(w: *SlotWrapper) void {
        while (!w.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn reserve(ptr: ?*anyopaque, ctx: SlotReserveContext, reservation: SlotReservation) void {
        const w = of(ptr);
        switch (w.kind) {
            .fixed => |*f| {
                w.lock();
                defer w.mutex.unlock();
                if (f.in_use < f.max_slots) {
                    const permit = f.peekPermit();
                    if (reservation.complete(permit)) {
                        f.advancePermit();
                        f.in_use += 1;
                    }
                    return;
                }
                f.pending.append(w.gpa, reservation) catch {
                    // Local-activity reservations are never canceled by sdk-core until they
                    // complete; if the preallocated pending queue overflows under OOM, grant
                    // immediately (temporarily oversubscribing by 1 slot) rather than dropping.
                    if (ctx.slot_type == .local_activity) {
                        const permit = f.peekPermit();
                        if (reservation.complete(permit)) {
                            f.advancePermit();
                            f.in_use += 1;
                        }
                    }
                };
            },
            .custom => |inner| inner.vtable.reserve(inner.ptr, ctx, reservation),
            .passthrough => unreachable,
        }
    }

    fn cancelReserve(ptr: ?*anyopaque, reservation: SlotReservation) void {
        const w = of(ptr);
        switch (w.kind) {
            .fixed => |*f| {
                w.lock();
                defer w.mutex.unlock();
                for (f.pending.items, 0..) |p, i| {
                    if (p.eql(reservation)) {
                        _ = f.pending.orderedRemove(i);
                        return;
                    }
                }
            },
            .custom => |inner| inner.vtable.cancelReserve(inner.ptr, reservation),
            .passthrough => unreachable,
        }
    }

    fn tryReserve(ptr: ?*anyopaque, ctx: SlotReserveContext) ?SlotPermit {
        const w = of(ptr);
        switch (w.kind) {
            .fixed => |*f| {
                w.lock();
                defer w.mutex.unlock();
                if (f.in_use >= f.max_slots) return null;
                const permit = f.peekPermit();
                f.advancePermit();
                f.in_use += 1;
                return permit;
            },
            .custom => |inner| return inner.vtable.tryReserve(inner.ptr, ctx),
            .passthrough => unreachable,
        }
    }

    fn markUsed(ptr: ?*anyopaque, permit: SlotPermit, info: SlotInfo) void {
        const w = of(ptr);
        const newly_used = blk: {
            w.lock();
            defer w.mutex.unlock();
            const permit_id = @backingInt(permit);
            const gop = w.used_permits.getOrPut(w.gpa, permit_id) catch {
                w.untracked_used += 1;
                break :blk true;
            };
            if (gop.found_existing) break :blk false;
            gop.value_ptr.* = {};
            break :blk true;
        };
        if (newly_used) w.tracker.onTaskStart();
        switch (w.kind) {
            .fixed => {},
            .custom => |inner| inner.vtable.markUsed(inner.ptr, permit, info),
            .passthrough => unreachable,
        }
    }

    fn release(ptr: ?*anyopaque, permit: SlotPermit, info: ?SlotInfo) void {
        const w = of(ptr);
        const was_used = blk: {
            w.lock();
            defer w.mutex.unlock();
            const permit_id = @backingInt(permit);
            var used = w.used_permits.remove(permit_id);
            if (!used and info != null and w.untracked_used > 0) {
                w.untracked_used -= 1;
                used = true;
            }
            switch (w.kind) {
                .fixed => |*f| {
                    if (f.in_use > 0) f.in_use -= 1;
                    while (f.in_use < f.max_slots and f.pending.items.len > 0) {
                        const next = f.pending.orderedRemove(0);
                        const next_permit = f.peekPermit();
                        if (next.complete(next_permit)) {
                            f.advancePermit();
                            f.in_use += 1;
                        }
                    }
                },
                .custom => {},
                .passthrough => unreachable,
            }
            break :blk used;
        };
        switch (w.kind) {
            .fixed => {},
            .custom => |inner| inner.vtable.release(inner.ptr, permit, info),
            .passthrough => unreachable,
        }
        if (was_used) w.tracker.onTaskFinish();
    }

    fn availableSlots(ptr: ?*anyopaque) ?usize {
        const w = of(ptr);
        switch (w.kind) {
            .fixed => |*f| {
                w.lock();
                defer w.mutex.unlock();
                return f.max_slots -| f.in_use;
            },
            .custom => |inner| {
                const avail = inner.vtable.availableSlots orelse return null;
                return avail(inner.ptr);
            },
            .passthrough => unreachable,
        }
    }
};
