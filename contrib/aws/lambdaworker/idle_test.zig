//! Unit tests for `idle.zig`: slot tracking across workflow, activity, local activity, and Nexus
//! slot types, idle-timer postponing/resetting/expiry, and wrapping custom slot suppliers.

const std = @import("std");
const temporal = @import("temporal");
const idle = @import("idle.zig");
const testing = std.testing;
const Io = std.Io;
const SlotReserveContext = temporal.worker.SlotReserveContext;
const SlotInfo = temporal.worker.SlotInfo;
const SlotPermit = temporal.worker.SlotPermit;
const SlotReservation = temporal.worker.SlotReservation;
const SlotType = temporal.worker.SlotType;
const CustomSlotSupplier = temporal.worker.CustomSlotSupplier;

fn reserveCtx(slot_type: SlotType) SlotReserveContext {
    return .{
        .slot_type = slot_type,
        .task_queue = "tq",
        .worker_identity = "id",
        .worker_build_id = "",
        .is_sticky = false,
    };
}

test "IdleTracker tracks active tasks across all four slot types and ignores unused released permits" {
    const tracker = try idle.IdleTracker.init(
        testing.allocator,
        testing.io,
        .fromMilliseconds(200),
        .{
            .max_concurrent_workflow_task_executions = 2,
            .max_concurrent_activity_executions = 2,
            .max_concurrent_local_activity_executions = 2,
            .max_concurrent_nexus_task_executions = 2,
        },
    );
    defer tracker.deinit();

    const wf_sup = tracker.supplier(.workflow);
    const act_sup = tracker.supplier(.activity);
    const la_sup = tracker.supplier(.local_activity);
    const nx_sup = tracker.supplier(.nexus);

    // Reserving and releasing without markUsed (e.g. an empty long-poll) keeps activeTasks at 0.
    const unused_permit = wf_sup.vtable.tryReserve(wf_sup.ptr, reserveCtx(.workflow)).?;
    try testing.expectEqual(@as(usize, 1), wf_sup.vtable.availableSlots.?(wf_sup.ptr).?);
    try testing.expectEqual(@as(usize, 0), tracker.activeTasks());
    try testing.expectEqual(@as(u64, 0), tracker.tasksExecuted());
    wf_sup.vtable.release(wf_sup.ptr, unused_permit, null);
    try testing.expectEqual(@as(usize, 2), wf_sup.vtable.availableSlots.?(wf_sup.ptr).?);
    try testing.expectEqual(@as(usize, 0), tracker.activeTasks());

    // Reserve and markUsed across all four slot types.
    const p_wf = wf_sup.vtable.tryReserve(wf_sup.ptr, reserveCtx(.workflow)).?;
    const p_act = act_sup.vtable.tryReserve(act_sup.ptr, reserveCtx(.activity)).?;
    const p_la = la_sup.vtable.tryReserve(la_sup.ptr, reserveCtx(.local_activity)).?;
    const p_nx = nx_sup.vtable.tryReserve(nx_sup.ptr, reserveCtx(.nexus)).?;

    const wf_info: SlotInfo = .{ .workflow = .{ .workflow_type = "OrderWf", .is_sticky = false } };
    const act_info: SlotInfo = .{ .activity = .{ .activity_type = "ChargeCard" } };
    const la_info: SlotInfo = .{ .local_activity = .{ .activity_type = "Validate" } };
    const nx_info: SlotInfo = .{ .nexus = .{ .service = "Payments", .operation = "Capture" } };

    wf_sup.vtable.markUsed(wf_sup.ptr, p_wf, wf_info);
    act_sup.vtable.markUsed(act_sup.ptr, p_act, act_info);
    la_sup.vtable.markUsed(la_sup.ptr, p_la, la_info);
    nx_sup.vtable.markUsed(nx_sup.ptr, p_nx, nx_info);

    try testing.expectEqual(@as(usize, 4), tracker.activeTasks());
    try testing.expectEqual(@as(u64, 4), tracker.tasksExecuted());

    // While tasks are active, idleRemaining returns null (postpones idle shutdown).
    const far_future = Io.Clock.awake.now(testing.io).addDuration(.fromSeconds(60));
    try testing.expectEqual(@as(?Io.Duration, null), tracker.idleRemaining(far_future));

    // Release 3 of the 4: still active, so idle shutdown remains postponed.
    wf_sup.vtable.release(wf_sup.ptr, p_wf, wf_info);
    act_sup.vtable.release(act_sup.ptr, p_act, act_info);
    la_sup.vtable.release(la_sup.ptr, p_la, la_info);
    try testing.expectEqual(@as(usize, 1), tracker.activeTasks());
    try testing.expectEqual(@as(?Io.Duration, null), tracker.idleRemaining(far_future));

    // Release final task: active count returns to 0 and idle timer resets to now.
    nx_sup.vtable.release(nx_sup.ptr, p_nx, nx_info);
    try testing.expectEqual(@as(usize, 0), tracker.activeTasks());
    try testing.expectEqual(@as(u64, 4), tracker.tasksExecuted());

    const after_release = Io.Clock.awake.now(testing.io);
    const rem_now = tracker.idleRemaining(after_release).?;
    try testing.expect(rem_now.nanoseconds > 0);
    try testing.expect(rem_now.nanoseconds <= Io.Duration.fromMilliseconds(200).nanoseconds);

    // After idle_timeout elapses from release time, idleRemaining reaches zero.
    const expired_at = after_release.addDuration(.fromMilliseconds(250));
    try testing.expectEqual(Io.Duration.zero, tracker.idleRemaining(expired_at).?);
}

test "IdleTracker enforces fixed slot capacity via tryReserve and release" {
    const tracker = try idle.IdleTracker.init(
        testing.allocator,
        testing.io,
        null,
        .{ .max_concurrent_activity_executions = 1 },
    );
    defer tracker.deinit();

    // Idle timeout disabled -> idleRemaining is always null.
    const far_future = Io.Clock.awake.now(testing.io).addDuration(.fromSeconds(300));
    try testing.expectEqual(@as(?Io.Duration, null), tracker.idleRemaining(far_future));

    const act_sup = tracker.supplier(.activity);
    const p1 = act_sup.vtable.tryReserve(act_sup.ptr, reserveCtx(.activity)).?;
    try testing.expectEqual(@as(?SlotPermit, null), act_sup.vtable.tryReserve(act_sup.ptr, reserveCtx(.activity)));
    try testing.expectEqual(@as(usize, 0), act_sup.vtable.availableSlots.?(act_sup.ptr).?);

    act_sup.vtable.release(act_sup.ptr, p1, null);
    try testing.expectEqual(@as(usize, 1), act_sup.vtable.availableSlots.?(act_sup.ptr).?);
    const p2 = act_sup.vtable.tryReserve(act_sup.ptr, reserveCtx(.activity)).?;
    try testing.expect(@backingInt(p2) != 0);
    act_sup.vtable.release(act_sup.ptr, p2, null);
}

test "IdleTracker wraps a caller-provided CustomSlotSupplier and delegates all callbacks" {
    const FakeInner = struct {
        next_permit: usize = 10,
        used_calls: usize = 0,
        release_calls: usize = 0,
        available: ?usize = 7,

        const vtable: CustomSlotSupplier.VTable = .{
            .reserve = onReserve,
            .cancelReserve = onCancel,
            .tryReserve = onTry,
            .markUsed = onUsed,
            .release = onRelease,
            .availableSlots = onAvail,
        };

        fn of(ptr: ?*anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr.?));
        }

        fn onReserve(_: ?*anyopaque, _: SlotReserveContext, _: SlotReservation) void {}
        fn onCancel(_: ?*anyopaque, _: SlotReservation) void {}
        fn onTry(ptr: ?*anyopaque, _: SlotReserveContext) ?SlotPermit {
            const self = of(ptr);
            const p: SlotPermit = @fromBackingInt(@intCast(self.next_permit));
            self.next_permit += 1;
            return p;
        }
        fn onUsed(ptr: ?*anyopaque, _: SlotPermit, _: SlotInfo) void {
            of(ptr).used_calls += 1;
        }
        fn onRelease(ptr: ?*anyopaque, _: SlotPermit, _: ?SlotInfo) void {
            of(ptr).release_calls += 1;
        }
        fn onAvail(ptr: ?*anyopaque) ?usize {
            return of(ptr).available;
        }
    };

    var inner: FakeInner = .{};
    const base_opts: temporal.worker.Options = .{
        .tuner = .{
            .activity = .{ .custom = .{ .ptr = &inner, .vtable = &FakeInner.vtable } },
        },
    };

    const tracker = try idle.IdleTracker.init(testing.allocator, testing.io, .fromMilliseconds(100), base_opts);
    defer tracker.deinit();

    const wrapped = tracker.supplier(.activity);
    try testing.expectEqual(@as(?usize, 7), wrapped.vtable.availableSlots.?(wrapped.ptr));

    const permit = wrapped.vtable.tryReserve(wrapped.ptr, reserveCtx(.activity)).?;
    try testing.expectEqual(@as(usize, 10), @backingInt(permit));

    const info: SlotInfo = .{ .activity = .{ .activity_type = "CustomAct" } };
    wrapped.vtable.markUsed(wrapped.ptr, permit, info);
    try testing.expectEqual(@as(usize, 1), inner.used_calls);
    try testing.expectEqual(@as(usize, 1), tracker.activeTasks());
    try testing.expectEqual(@as(u64, 1), tracker.tasksExecuted());

    wrapped.vtable.release(wrapped.ptr, permit, info);
    try testing.expectEqual(@as(usize, 1), inner.release_calls);
    try testing.expectEqual(@as(usize, 0), tracker.activeTasks());
}

test "IdleTracker.idleRemaining handles Duration.max and extreme timestamps without overflow" {
    const tracker = try idle.IdleTracker.init(
        testing.allocator,
        testing.io,
        .max,
        .{},
    );
    defer tracker.deinit();

    const now = Io.Clock.awake.now(testing.io);
    tracker.resetIdleStart(now);

    // Timestamp earlier than last_idle_start returns the full timeout without overflowing.
    try testing.expectEqual(Io.Duration.max, tracker.idleRemaining(.zero).?);
    try testing.expectEqual(Io.Duration.max, tracker.idleRemaining(now).?);

    // Far-future timestamp saturates cleanly without overflow.
    const max_ts: Io.Timestamp = .fromNanoseconds(std.math.maxInt(i96));
    const rem_at_max = tracker.idleRemaining(max_ts).?;
    try testing.expect(rem_at_max.nanoseconds >= 0);
}

test "IdleTracker.init preallocates FixedPool pending capacity and handles OOM with zero leaks" {
    const tracker = try idle.IdleTracker.init(
        testing.allocator,
        testing.io,
        null,
        .{
            .tuner = .{
                .workflow = .{ .fixed = 2 },
                .activity = .{ .fixed = 64 },
                .local_activity = .{ .fixed = 5000 },
                .nexus = .{ .resource_based = .{ .maximum_slots = 10 } },
                .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.8 },
            },
        },
    );
    defer tracker.deinit();

    // Small fixed pool floors at 16, medium matches max_slots, large caps at 1024, resource_based passes through.
    try testing.expectEqual(@as(usize, 16), tracker.wrappers[@backingInt(SlotType.workflow)].kind.fixed.pending.capacity);
    try testing.expectEqual(@as(usize, 64), tracker.wrappers[@backingInt(SlotType.activity)].kind.fixed.pending.capacity);
    try testing.expectEqual(@as(usize, 1024), tracker.wrappers[@backingInt(SlotType.local_activity)].kind.fixed.pending.capacity);
    try testing.expect(tracker.wrappers[@backingInt(SlotType.nexus)].kind == .passthrough);

    // Every partial allocation failure during IdleTracker.init returns error.OutOfMemory with zero leaks.
    const fixed_opts: temporal.worker.Options = .{
        .max_concurrent_workflow_task_executions = 4,
        .max_concurrent_activity_executions = 4,
        .max_concurrent_local_activity_executions = 4,
        .max_concurrent_nexus_task_executions = 4,
    };
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = testing.FailingAllocator.init(testing.allocator, .{
            .fail_index = fail_index,
        });
        const t = idle.IdleTracker.init(failing.allocator(), testing.io, .fromMilliseconds(100), fixed_opts) catch |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            continue;
        };
        defer t.deinit();
        // 1 IdleTracker struct + 4 preallocated FixedPool.pending buffers.
        try testing.expectEqual(@as(usize, 5), fail_index);
        break;
    }
}

test "IdleTracker.applyToWorkerOptions preserves fixed activity limit when sessions are enabled" {
    const defaults: temporal.worker.Options = .{};

    // Case 1: max_concurrent_activity_executions with sessions preserves `.fixed = n` in tuner.
    {
        const base: temporal.worker.Options = .{
            .max_concurrent_activity_executions = 1,
            .sessions = .{ .max_concurrent_sessions = 1 },
        };
        const tracker = try idle.IdleTracker.init(testing.allocator, testing.io, null, base);
        defer tracker.deinit();

        const applied = tracker.applyToWorkerOptions(base);
        const tuner = applied.tuner.?;
        try testing.expectEqual(defaults.max_concurrent_activity_executions, applied.max_concurrent_activity_executions);
        try testing.expectEqual(temporal.worker.SlotSupplier{ .fixed = 1 }, tuner.activity);
        try testing.expect(tuner.workflow == .custom);
        try testing.expect(tuner.local_activity == .custom);
        try testing.expect(tuner.nexus == .custom);
        try testing.expect(tracker.wrappers[@backingInt(SlotType.activity)].kind == .passthrough);
    }

    // Case 2: tuner.activity.fixed with sessions preserves `.fixed = n` (including > 100).
    {
        const base: temporal.worker.Options = .{
            .tuner = .{
                .activity = .{ .fixed = 500 },
            },
            .sessions = .{ .max_concurrent_sessions = 4 },
        };
        const tracker = try idle.IdleTracker.init(testing.allocator, testing.io, null, base);
        defer tracker.deinit();

        const applied = tracker.applyToWorkerOptions(base);
        const tuner = applied.tuner.?;
        try testing.expectEqual(temporal.worker.SlotSupplier{ .fixed = 500 }, tuner.activity);
        try testing.expect(tuner.workflow == .custom);
        try testing.expect(tuner.local_activity == .custom);
        try testing.expect(tuner.nexus == .custom);
        try testing.expect(tracker.wrappers[@backingInt(SlotType.activity)].kind == .passthrough);
    }

    // Case 3: caller-provided `.custom` activity supplier with sessions stays wrapped.
    {
        const DummyCustom = struct {
            used: usize = 0,
            const vtable: CustomSlotSupplier.VTable = .{
                .reserve = onReserve,
                .cancelReserve = onCancel,
                .tryReserve = onTry,
                .markUsed = onUsed,
                .release = onRelease,
                .availableSlots = null,
            };
            fn onReserve(_: ?*anyopaque, _: SlotReserveContext, _: SlotReservation) void {}
            fn onCancel(_: ?*anyopaque, _: SlotReservation) void {}
            fn onTry(_: ?*anyopaque, _: SlotReserveContext) ?SlotPermit {
                return @fromBackingInt(1);
            }
            fn onUsed(ptr: ?*anyopaque, _: SlotPermit, _: SlotInfo) void {
                const self: *@This() = @ptrCast(@alignCast(ptr.?));
                self.used += 1;
            }
            fn onRelease(_: ?*anyopaque, _: SlotPermit, _: ?SlotInfo) void {}
        };
        var inner: DummyCustom = .{};
        const base: temporal.worker.Options = .{
            .tuner = .{
                .activity = .{ .custom = .{ .ptr = &inner, .vtable = &DummyCustom.vtable } },
            },
            .sessions = .{ .max_concurrent_sessions = 2 },
        };
        const tracker = try idle.IdleTracker.init(testing.allocator, testing.io, null, base);
        defer tracker.deinit();

        const applied = tracker.applyToWorkerOptions(base);
        const act = applied.tuner.?.activity;
        try testing.expect(act == .custom);
        try testing.expect(tracker.wrappers[@backingInt(SlotType.activity)].kind == .custom);
        const permit = act.custom.vtable.tryReserve(act.custom.ptr, reserveCtx(.activity)).?;
        const info: SlotInfo = .{ .activity = .{ .activity_type = "CustomSessionAct" } };
        act.custom.vtable.markUsed(act.custom.ptr, permit, info);
        try testing.expectEqual(@as(usize, 1), inner.used);
        try testing.expectEqual(@as(u64, 1), tracker.tasksExecuted());
        act.custom.vtable.release(act.custom.ptr, permit, info);
    }

    // Case 4: `.resource_based` activity supplier with sessions passes through unchanged.
    {
        const base: temporal.worker.Options = .{
            .tuner = .{
                .activity = .{ .resource_based = .{ .maximum_slots = 12 } },
                .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.8 },
            },
            .sessions = .{ .max_concurrent_sessions = 2 },
        };
        const tracker = try idle.IdleTracker.init(testing.allocator, testing.io, null, base);
        defer tracker.deinit();

        const applied = tracker.applyToWorkerOptions(base);
        try testing.expect(applied.tuner.?.activity == .resource_based);
        try testing.expectEqual(@as(usize, 12), applied.tuner.?.activity.resource_based.maximum_slots);
        try testing.expect(tracker.wrappers[@backingInt(SlotType.activity)].kind == .passthrough);
    }

    // Case 5: without sessions, fixed activity slots are wrapped as `.custom` for idle tracking.
    {
        const base: temporal.worker.Options = .{
            .max_concurrent_activity_executions = 1,
        };
        const tracker = try idle.IdleTracker.init(testing.allocator, testing.io, .fromMilliseconds(100), base);
        defer tracker.deinit();

        const applied = tracker.applyToWorkerOptions(base);
        try testing.expect(applied.tuner.?.activity == .custom);
        try testing.expect(tracker.wrappers[@backingInt(SlotType.activity)].kind == .fixed);
    }
}
