//! Custom slot suppliers: SDK code that decides when the core may take a workflow, activity,
//! local activity or Nexus task. `Adapter` turns the core's
//! `TemporalCoreCustomSlotSupplierCallbacks` into calls on a `Supplier`, so nothing outside
//! the bridge builds the C struct.
//!
//! Threads: every `Supplier.VTable` function runs on one of the core's threads, or on the
//! SDK thread of a call into the core (such as a worker's thread completing a task), not as
//! a task of the worker's `std.Io` it could suspend, and calls run concurrently. They must not block, must not take a lock that needs an `Io` (an
//! `std.atomic.Mutex` is fine), and must not allocate from an allocator that isn't
//! thread-safe.
//!
//! Ownership: `bridge.Worker` creates one adapter per custom slot type and owns it. Its
//! `deinit` detaches the adapters, frees the core worker, then frees the adapters, through
//! `Runtime.release` both, so an adapter outlives its core worker also when a log-forwarding
//! runtime keeps the worker until `Runtime.deinit`. sdk-core (at the pinned release) never
//! calls the struct's `free` callback: `Drop` is on the callbacks struct, but the core holds
//! only a `*const` to it. `free` is therefore a function that only counts its calls
//! (`free_calls`), and nothing depends on it.

const std = @import("std");
const c = @import("core_c");
const bytes = @import("bytes.zig");
const handToCore = @import("tsan.zig").handToCore;
const takeFromCore = @import("tsan.zig").takeFromCore;
const Allocator = std.mem.Allocator;

/// The kind of task a slot is for. The order is the core's `TemporalCoreSlotKindType`.
pub const SlotType = enum { workflow, activity, local_activity, nexus };

/// What a reservation is for. Strings are borrowed from the core: valid only during the
/// callback; copy them to keep them.
pub const ReserveContext = struct {
    slot_type: SlotType,
    task_queue: []const u8,
    worker_identity: []const u8,
    /// Empty for an unversioned worker.
    worker_build_id: []const u8,
    /// Whether the slot is for a poll of the worker's sticky queue.
    is_sticky: bool,
};

/// What a slot is used for. Strings are borrowed, valid only during the callback.
pub const SlotInfo = union(SlotType) {
    workflow: struct { workflow_type: []const u8, is_sticky: bool },
    activity: struct { activity_type: []const u8 },
    local_activity: struct { activity_type: []const u8 },
    nexus: struct { service: []const u8, operation: []const u8 },
};

/// A supplier-chosen ID of one granted slot: any value but 0, unique among live permits
/// (a counter, or `@intFromPtr` of the supplier's own record of the slot). Passing 0 is
/// illegal behavior, checked in safe builds.
pub const Permit = enum(usize) { _ };

/// One pending `Supplier.VTable.reserve`. A small value (two pointers); copy it freely.
///
/// The supplier's obligations:
/// 1. `complete` returns true at most once per reservation.
/// 2. After `complete` returned true, or after `cancelReserve` for the reservation returned,
///    the reservation is dead, and using it is memory corruption.
/// 3. So `complete` and `cancelReserve` must be serialized by the supplier's own lock: call
///    `complete` while holding the lock under which `cancelReserve` removes the reservation
///    from the supplier's pending set. `complete` does not block (a compare-and-swap and a
///    wake-up).
/// 4. `complete` returning false means the slot was not taken: `cancelReserve` for the
///    reservation is running or will arrive, and must find it gone or remove it.
/// 5. Once the worker has stopped (`Worker.run` returned), reservations it has not had
///    `cancelReserve` for are dead too: drop them without calling `complete`.
pub const Reservation = struct {
    adapter: *Adapter,
    /// The core's completion context (`TemporalCoreSlotReserveCompletionCtx`).
    token: *const anyopaque,

    /// Grants the slot. Callable from any thread, also inside `reserve` itself. true: the
    /// core took `permit`, and the reservation is finished. false: the core canceled the
    /// reservation first, or the worker is stopping; the permit was NOT taken (the supplier
    /// keeps its slot), and `cancelReserve` for it is running or about to be delivered, unless
    /// the worker stopped.
    pub fn complete(r: Reservation, permit: Permit) bool {
        std.debug.assert(@backingInt(permit) != 0);
        const a = r.adapter;
        if (!a.enter()) return false;
        defer a.leave();
        return c.temporal_core_complete_async_reserve(@ptrCast(r.token), @backingInt(permit));
    }

    /// Whether two handles are the same reservation (for finding it in `cancelReserve`).
    pub fn eql(a: Reservation, b: Reservation) bool {
        return a.adapter == b.adapter and a.token == b.token;
    }
};

/// A slot supplier: pointer and vtable. `bridge.Worker` adapts it to the core's callbacks.
pub const Supplier = struct {
    ptr: ?*anyopaque,
    vtable: *const VTable,

    /// The largest free-slot count the SDK passes to the core. A larger value returned by
    /// `VTable.availableSlots` is reported as this. sdk-core adds the count to its own counts
    /// of granted slots without an overflow check, so a count near `maxInt(usize)` would wrap
    /// its free-slot metric. It is `maxInt(i32)` rather than `maxInt(u32)` so that the core's
    /// sum (this, plus its live permits, plus at most 1) cannot wrap even where `usize` is 32
    /// bits.
    pub const max_available_slots: usize = std.math.maxInt(i32);

    /// Every function runs on the core's threads, or on the SDK thread of a call into the core
    /// (which may be a thread of the worker's `std.Io`, inside the call, so the function must
    /// not suspend or wait on that `Io`). They run concurrently with each other
    /// and must not block, must not take a lock that needs an `Io` (use `std.atomic.Mutex`),
    /// and must not allocate from an allocator that isn't thread-safe. `ptr` and the vtable
    /// are used until the worker stops (`Worker.run` returns); no function is called after.
    pub const VTable = struct {
        /// The core wants a slot before it polls (or for another reason it waits on). Must
        /// not block: call `reservation.complete` here, or keep `reservation` and call it
        /// later from any thread. A reservation can't fail; it ends with `complete` or with
        /// `cancelReserve`. See `Reservation` for the rules.
        reserve: *const fn (ptr: ?*anyopaque, ctx: ReserveContext, reservation: Reservation) void,
        /// The core gave the reservation up (its poller stopped, or the worker is shutting
        /// down). Forget it under the lock `complete` is called under, and never use it after
        /// returning. The SDK tells the core the cancel is done.
        ///
        /// Shutdown cancels the reservations of polls, but not those of local activities:
        /// the core waits for a local activity's reservation to be granted. A supplier must
        /// therefore eventually `complete` every local-activity reservation, or `Worker.run`
        /// does not return after `stop`.
        cancelReserve: *const fn (ptr: ?*anyopaque, reservation: Reservation) void,
        /// An immediate grant, or null (for eager activities and some sticky workflow tasks).
        /// Must not block.
        tryReserve: *const fn (ptr: ?*anyopaque, ctx: ReserveContext) ?Permit,
        /// The slot `permit` names now runs a task.
        markUsed: *const fn (ptr: ?*anyopaque, permit: Permit, info: SlotInfo) void,
        /// The slot is free again. `info` is null for a slot that never ran a task, also one
        /// whose reservation the core gave up after `complete` returned true, and for a slot
        /// whose use is of a kind this SDK doesn't know (a later core's).
        release: *const fn (ptr: ?*anyopaque, permit: Permit, info: ?SlotInfo) void,
        /// Free slots if known, for the core's metrics. Null field or null result: unknown.
        /// A result above `max_available_slots` is passed to the core as `max_available_slots`;
        /// values at or below it pass unchanged. A supplier with no limit should return null
        /// rather than a huge number.
        availableSlots: ?*const fn (ptr: ?*anyopaque) ?usize = null,
    };
};

/// How many times the core called a `free` callback of an adapter in this process. sdk-core
/// at the pinned release never does; tests check that, and docs/core-bump.md asks to re-check
/// it on every core bump.
pub var free_calls: std.atomic.Value(usize) = .init(0);

/// Owns the `TemporalCoreCustomSlotSupplierCallbacks` handed to the core. Only
/// `bridge.Worker` creates one.
pub const Adapter = struct {
    core: c.TemporalCoreCustomSlotSupplierCallbacks,
    gpa: Allocator,
    supplier: Supplier,
    /// Set by `detach`: no call reaches `supplier` after.
    detached: std.atomic.Value(bool) = .init(false),
    /// Calls into `supplier` (and `Reservation.complete`) in progress; `detach` waits for 0.
    busy: std.atomic.Value(usize) = .init(0),

    pub fn create(gpa: Allocator, supplier: Supplier) error{OutOfMemory}!*Adapter {
        const a = try gpa.create(Adapter);
        a.* = .{
            .core = .{
                .reserve = reserve,
                .cancel_reserve = cancelReserve,
                .try_reserve = tryReserve,
                .mark_used = markUsed,
                .release = release,
                .available_slots = if (supplier.vtable.availableSlots != null) availableSlots else null,
                .free = free,
                .user_data = a,
            },
            .gpa = gpa,
            .supplier = supplier,
        };
        handToCore(a);
        return a;
    }

    pub fn callbacks(a: *Adapter) *const c.TemporalCoreCustomSlotSupplierCallbacks {
        return &a.core;
    }

    /// After this returns, no callback reaches the supplier and no `Reservation.complete`
    /// reaches the core; a call in progress on another thread has finished. The core's
    /// cancels are still completed. Callable from any thread, but not from a supplier
    /// function.
    pub fn detach(a: *Adapter) void {
        a.detached.store(true, .seq_cst);
        while (a.busy.load(.seq_cst) != 0) std.atomic.spinLoopHint();
    }

    /// Frees the adapter. Its core worker must have been freed.
    pub fn destroy(a: *Adapter) void {
        a.gpa.destroy(a);
    }

    /// Counts a call into the supplier, or returns false (counting nothing) once detached.
    fn enter(a: *Adapter) bool {
        _ = a.busy.fetchAdd(1, .seq_cst);
        if (a.detached.load(.seq_cst)) {
            a.leave();
            return false;
        }
        return true;
    }

    fn leave(a: *Adapter) void {
        _ = a.busy.fetchSub(1, .seq_cst);
    }
};

fn adapterOf(user_data: ?*anyopaque) *Adapter {
    takeFromCore(user_data.?);
    return @ptrCast(@alignCast(user_data.?));
}

/// The SDK's slot type for the core's raw value; null for one this SDK doesn't know.
fn slotType(raw: c_uint) ?SlotType {
    return switch (raw) {
        c.TemporalCoreSlotKindType_WorkflowSlotKindType => .workflow,
        c.TemporalCoreSlotKindType_ActivitySlotKindType => .activity,
        c.TemporalCoreSlotKindType_LocalActivitySlotKindType => .local_activity,
        c.TemporalCoreSlotKindType_NexusSlotKindType => .nexus,
        else => null,
    };
}

fn reserveContext(ctx: *const c.TemporalCoreSlotReserveCtx) ?ReserveContext {
    return .{
        .slot_type = slotType(@intCast(ctx.slot_type)) orelse return null,
        .task_queue = bytes.slice(ctx.task_queue),
        .worker_identity = bytes.slice(ctx.worker_identity),
        .worker_build_id = bytes.slice(ctx.worker_build_id),
        .is_sticky = ctx.is_sticky,
    };
}

fn slotInfo(info: *const c.TemporalCoreSlotInfo) ?SlotInfo {
    const u = &info.unnamed_0;
    return switch (info.tag) {
        c.TemporalCoreSlotInfo_WorkflowSlotInfo => .{ .workflow = .{
            .workflow_type = bytes.slice(u.workflow_slot_info.workflow_type),
            .is_sticky = u.workflow_slot_info.is_sticky,
        } },
        c.TemporalCoreSlotInfo_ActivitySlotInfo => .{ .activity = .{ .activity_type = bytes.slice(u.activity_slot_info.activity_type) } },
        c.TemporalCoreSlotInfo_LocalActivitySlotInfo => .{ .local_activity = .{ .activity_type = bytes.slice(u.local_activity_slot_info.activity_type) } },
        c.TemporalCoreSlotInfo_NexusSlotInfo => .{ .nexus = .{
            .service = bytes.slice(u.nexus_slot_info.service),
            .operation = bytes.slice(u.nexus_slot_info.operation),
        } },
        else => null,
    };
}

fn reserve(ctx: [*c]const c.TemporalCoreSlotReserveCtx, completion_ctx: ?*const c.TemporalCoreSlotReserveCompletionCtx, user_data: ?*anyopaque) callconv(.c) void {
    const a = adapterOf(user_data);
    // Detached: the worker is being freed, which cancels this reservation.
    if (!a.enter()) return;
    defer a.leave();
    // A slot type this SDK doesn't know is never granted; the core cancels the reservation
    // when the worker stops.
    const reserve_ctx = reserveContext(ctx) orelse return;
    a.supplier.vtable.reserve(a.supplier.ptr, reserve_ctx, .{ .adapter = a, .token = completion_ctx.? });
}

fn cancelReserve(completion_ctx: ?*const c.TemporalCoreSlotReserveCompletionCtx, user_data: ?*anyopaque) callconv(.c) void {
    const a = adapterOf(user_data);
    if (a.enter()) {
        defer a.leave();
        a.supplier.vtable.cancelReserve(a.supplier.ptr, .{ .adapter = a, .token = completion_ctx.? });
    }
    // The core's guard holds its own reference to the context during this callback, so it
    // is valid here; this drops the reference `reserve` handed over.
    _ = c.temporal_core_complete_async_cancel_reserve(completion_ctx);
}

fn tryReserve(ctx: [*c]const c.TemporalCoreSlotReserveCtx, user_data: ?*anyopaque) callconv(.c) usize {
    const a = adapterOf(user_data);
    if (!a.enter()) return 0;
    defer a.leave();
    const reserve_ctx = reserveContext(ctx) orelse return 0;
    const permit = a.supplier.vtable.tryReserve(a.supplier.ptr, reserve_ctx) orelse return 0;
    // The core panics on a zero permit across the C boundary; fail here instead.
    std.debug.assert(@backingInt(permit) != 0);
    return @backingInt(permit);
}

fn markUsed(ctx: [*c]const c.TemporalCoreSlotMarkUsedCtx, user_data: ?*anyopaque) callconv(.c) void {
    const a = adapterOf(user_data);
    if (!a.enter()) return;
    defer a.leave();
    const info = slotInfo(&ctx.*.slot_info) orelse return;
    a.supplier.vtable.markUsed(a.supplier.ptr, @fromBackingInt(@intCast(ctx.*.slot_permit)), info);
}

fn release(ctx: [*c]const c.TemporalCoreSlotReleaseCtx, user_data: ?*anyopaque) callconv(.c) void {
    const a = adapterOf(user_data);
    if (!a.enter()) return;
    defer a.leave();
    const info: ?SlotInfo = if (ctx.*.slot_info) |i| slotInfo(i) else null;
    a.supplier.vtable.release(a.supplier.ptr, @fromBackingInt(@intCast(ctx.*.slot_permit)), info);
}

fn availableSlots(out: [*c]usize, user_data: ?*anyopaque) callconv(.c) bool {
    const a = adapterOf(user_data);
    if (!a.enter()) return false;
    defer a.leave();
    const f = a.supplier.vtable.availableSlots orelse return false;
    const n = f(a.supplier.ptr) orelse return false;
    // The core adds this to its own counts unchecked; see `Supplier.max_available_slots`.
    out.* = @min(n, Supplier.max_available_slots);
    return true;
}

fn free(_: [*c]const c.TemporalCoreCustomSlotSupplierCallbacks) callconv(.c) void {
    _ = free_calls.fetchAdd(1, .seq_cst);
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

/// A supplier that records each call, grants from `tryReserve` while `grant` is set, and
/// keeps the reservations `reserve` gets for the test to complete.
const Recorder = struct {
    grant: bool = true,
    reserved: usize = 0,
    canceled: usize = 0,
    used: usize = 0,
    released: usize = 0,
    released_without_info: usize = 0,
    pending: ?Reservation = null,
    last_ctx_task_queue: [32]u8 = undefined,
    last_ctx_len: usize = 0,
    last_slot_type: ?SlotType = null,
    last_sticky: bool = false,
    last_info_type: [32]u8 = undefined,
    last_info_len: usize = 0,
    available: ?usize = null,

    const vtable: Supplier.VTable = .{
        .reserve = onReserve,
        .cancelReserve = onCancel,
        .tryReserve = onTry,
        .markUsed = onUsed,
        .release = onRelease,
        .availableSlots = onAvailable,
    };

    fn of(ptr: ?*anyopaque) *Recorder {
        return @ptrCast(@alignCast(ptr.?));
    }

    fn remember(r: *Recorder, ctx: ReserveContext) void {
        r.last_ctx_len = @min(ctx.task_queue.len, r.last_ctx_task_queue.len);
        @memcpy(r.last_ctx_task_queue[0..r.last_ctx_len], ctx.task_queue[0..r.last_ctx_len]);
        r.last_slot_type = ctx.slot_type;
        r.last_sticky = ctx.is_sticky;
    }

    fn onReserve(ptr: ?*anyopaque, ctx: ReserveContext, reservation: Reservation) void {
        const r = of(ptr);
        r.reserved += 1;
        r.remember(ctx);
        r.pending = reservation;
    }
    fn onCancel(ptr: ?*anyopaque, reservation: Reservation) void {
        const r = of(ptr);
        r.canceled += 1;
        if (r.pending) |p| if (p.eql(reservation)) {
            r.pending = null;
        };
    }
    fn onTry(ptr: ?*anyopaque, ctx: ReserveContext) ?Permit {
        const r = of(ptr);
        r.remember(ctx);
        return if (r.grant) @fromBackingInt(@intCast(7)) else null;
    }
    fn onUsed(ptr: ?*anyopaque, permit: Permit, info: SlotInfo) void {
        const r = of(ptr);
        std.debug.assert(@backingInt(permit) == 7);
        r.used += 1;
        const name = switch (info) {
            .workflow => |w| w.workflow_type,
            .activity => |x| x.activity_type,
            .local_activity => |x| x.activity_type,
            .nexus => |n| n.operation,
        };
        r.last_info_len = @min(name.len, r.last_info_type.len);
        @memcpy(r.last_info_type[0..r.last_info_len], name[0..r.last_info_len]);
    }
    fn onRelease(ptr: ?*anyopaque, permit: Permit, info: ?SlotInfo) void {
        const r = of(ptr);
        std.debug.assert(@backingInt(permit) == 7);
        r.released += 1;
        if (info == null) r.released_without_info += 1;
    }
    fn onAvailable(ptr: ?*anyopaque) ?usize {
        return of(ptr).available;
    }
};

fn testCtx(kind: c_uint, task_queue: []const u8) c.TemporalCoreSlotReserveCtx {
    return .{
        .slot_type = @intCast(kind),
        .task_queue = bytes.ref(task_queue),
        .worker_identity = bytes.ref("id"),
        .worker_build_id = bytes.ref(""),
        .is_sticky = true,
    };
}

test "an adapter forwards the core's calls to the supplier with Zig types" {
    var rec: Recorder = .{};
    const a = try Adapter.create(testing.allocator, .{ .ptr = &rec, .vtable = &Recorder.vtable });
    defer a.destroy();
    const cb = a.callbacks();

    const ctx = testCtx(c.TemporalCoreSlotKindType_ActivitySlotKindType, "tq");
    try testing.expectEqual(7, cb.try_reserve.?(&ctx, cb.user_data));
    try testing.expectEqual(SlotType.activity, rec.last_slot_type.?);
    try testing.expectEqualStrings("tq", rec.last_ctx_task_queue[0..rec.last_ctx_len]);
    try testing.expect(rec.last_sticky);
    rec.grant = false;
    try testing.expectEqual(0, cb.try_reserve.?(&ctx, cb.user_data));

    var used: c.TemporalCoreSlotMarkUsedCtx = std.mem.zeroes(c.TemporalCoreSlotMarkUsedCtx);
    used.slot_permit = 7;
    used.slot_info.tag = c.TemporalCoreSlotInfo_ActivitySlotInfo;
    used.slot_info.unnamed_0.activity_slot_info = .{ .activity_type = bytes.ref("charge") };
    cb.mark_used.?(&used, cb.user_data);
    try testing.expectEqual(1, rec.used);
    try testing.expectEqualStrings("charge", rec.last_info_type[0..rec.last_info_len]);

    used.slot_info.tag = c.TemporalCoreSlotInfo_NexusSlotInfo;
    used.slot_info.unnamed_0.nexus_slot_info = .{ .service = bytes.ref("svc"), .operation = bytes.ref("op") };
    cb.mark_used.?(&used, cb.user_data);
    try testing.expectEqualStrings("op", rec.last_info_type[0..rec.last_info_len]);

    cb.release.?(&.{ .slot_info = &used.slot_info, .slot_permit = 7 }, cb.user_data);
    cb.release.?(&.{ .slot_info = null, .slot_permit = 7 }, cb.user_data);
    try testing.expectEqual(2, rec.released);
    try testing.expectEqual(1, rec.released_without_info);

    var n: usize = 99;
    try testing.expect(!cb.available_slots.?(&n, cb.user_data));
    rec.available = 3;
    try testing.expect(cb.available_slots.?(&n, cb.user_data));
    try testing.expectEqual(3, n);
}

test "an adapter without availableSlots gives the core no callback for it" {
    var rec: Recorder = .{};
    const vtable: Supplier.VTable = .{
        .reserve = Recorder.onReserve,
        .cancelReserve = Recorder.onCancel,
        .tryReserve = Recorder.onTry,
        .markUsed = Recorder.onUsed,
        .release = Recorder.onRelease,
    };
    const a = try Adapter.create(testing.allocator, .{ .ptr = &rec, .vtable = &vtable });
    defer a.destroy();
    try testing.expect(a.callbacks().available_slots == null);
}

test "the adapter clamps a supplier's free-slot count to max_available_slots" {
    var rec: Recorder = .{};
    const a = try Adapter.create(testing.allocator, .{ .ptr = &rec, .vtable = &Recorder.vtable });
    defer a.destroy();
    const cb = a.callbacks();

    var n: usize = 0;
    rec.available = std.math.maxInt(usize);
    try testing.expect(cb.available_slots.?(&n, cb.user_data));
    try testing.expectEqual(Supplier.max_available_slots, n);

    rec.available = Supplier.max_available_slots + 1;
    try testing.expect(cb.available_slots.?(&n, cb.user_data));
    try testing.expectEqual(Supplier.max_available_slots, n);

    rec.available = Supplier.max_available_slots;
    try testing.expect(cb.available_slots.?(&n, cb.user_data));
    try testing.expectEqual(Supplier.max_available_slots, n);

    rec.available = 5;
    try testing.expect(cb.available_slots.?(&n, cb.user_data));
    try testing.expectEqual(5, n);
}

test "a detached adapter calls nothing of the supplier" {
    var rec: Recorder = .{};
    const a = try Adapter.create(testing.allocator, .{ .ptr = &rec, .vtable = &Recorder.vtable });
    defer a.destroy();
    const cb = a.callbacks();
    a.detach();

    const ctx = testCtx(c.TemporalCoreSlotKindType_WorkflowSlotKindType, "tq");
    try testing.expectEqual(0, cb.try_reserve.?(&ctx, cb.user_data));
    cb.reserve.?(&ctx, @ptrFromInt(0x1000), cb.user_data);
    cb.release.?(&.{ .slot_info = null, .slot_permit = 7 }, cb.user_data);
    var n: usize = 0;
    rec.available = 3;
    try testing.expect(!cb.available_slots.?(&n, cb.user_data));
    try testing.expectEqual(0, rec.reserved + rec.released + rec.used);
    try testing.expectEqual(null, rec.last_slot_type);
    // A reservation kept from before the detach is refused without reaching the core
    // (whose context here is not a real one).
    try testing.expect(!(Reservation{ .adapter = a, .token = @ptrFromInt(0x1000) }).complete(@fromBackingInt(@intCast(7))));
}

test "a slot type or slot info the SDK doesn't know is not passed to the supplier" {
    var rec: Recorder = .{};
    const a = try Adapter.create(testing.allocator, .{ .ptr = &rec, .vtable = &Recorder.vtable });
    defer a.destroy();
    const cb = a.callbacks();
    const ctx = testCtx(77, "tq");
    try testing.expectEqual(0, cb.try_reserve.?(&ctx, cb.user_data));
    try testing.expectEqual(null, rec.last_slot_type);
    var used: c.TemporalCoreSlotMarkUsedCtx = std.mem.zeroes(c.TemporalCoreSlotMarkUsedCtx);
    used.slot_permit = 7;
    used.slot_info.tag = 77;
    cb.mark_used.?(&used, cb.user_data);
    try testing.expectEqual(0, rec.used);
}

test "Reservation.eql compares adapter and token" {
    var rec: Recorder = .{};
    const a = try Adapter.create(testing.allocator, .{ .ptr = &rec, .vtable = &Recorder.vtable });
    defer a.destroy();
    const x: Reservation = .{ .adapter = a, .token = @ptrFromInt(0x10) };
    try testing.expect(x.eql(.{ .adapter = a, .token = @ptrFromInt(0x10) }));
    try testing.expect(!x.eql(.{ .adapter = a, .token = @ptrFromInt(0x20) }));
}
