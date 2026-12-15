//! Eviction of generated workflow coroutine programs at every activation.
//!
//! Each seed of a fixed list generates a program: a tree of coroutines (the root and helpers
//! up to `max_depth` below it), each running a short list of ops drawn from timers,
//! activities, `io.async` and `io.concurrent` futures, `std.Io.Select` and `std.Io.Group`
//! scopes, workflow mutexes, events, a condition and a `std.Io.Queue` (put blocking on full,
//! get blocking on empty), defers and errdefers that take a mutex, wait on an event with
//! cancel protection, put into the queue uncancelably or start a cleanup coroutine on
//! error.Canceled, and early returns. Every program is valid workflow code: a Future, a stack
//! Select and a Group are awaited or canceled before their frame ends on every path that is
//! not an error.Canceled return. A stack Select is left on that return only by the root, and
//! only where nothing that can block runs on the way out, as TimerRace in instance_test.zig does: a
//! helper that leaves one returns while the program goes on, and its cases would then write
//! into a freed stack without any eviction. What a program can leave behind is what such code
//! leaves when its run is evicted mid-wait.
//!
//! A program may also have one or two signal handlers, which the root registers with a context
//! in the run's arena; each signal runs its handler's op list in a coroutine of its own. Ops
//! use one of two primitive sets: `own`, which every coroutine shares, and `shared`, which only
//! the root and handler coroutines touch, kept per program in the arena or on the root's
//! stack. The root may publish a Group or Select of its own (on its stack, in the arena, or,
//! for a Select, `split`: in the arena with its result buffer on the root's stack, as
//! SplitSelect in instance_test.zig) for as long as its scope lasts, and a handler then adds
//! members or cases to it (HandlerAddsMembers' shape). The root withdraws it before the scope
//! starts to end, so no add reaches an object being canceled or awaited. Some programs lead
//! with SplitSelect's own shape: the root takes the one case of a published split Select,
//! then waits, a handler adds a case, and a cancel makes the root return with that case
//! pending, so that only the run, not the root's spawn tree, keeps the buffer's stack (10i
//! round 4). When the shared set is on the root's stack, the root waits on its way out for
//! every running handler (the handler join in `Interp.run`) in half of those programs; in the
//! other half it returns while a handler may still be blocked on a primitive in its frame,
//! which eviction must then leave parked (bead temporal-sdk-zig-r2m, fixed in #589).
//!
//! Such a `confined` program stays valid because only handlers touch the shared set, and
//! nothing but a cancel ends their touch: no op sets a shared Event or signals the shared
//! Condition, the shared Queue is only got from or only put into, and each wait on the set
//! propagates error.Canceled. Each handler leads with such a wait, alone or in one of the
//! shapes of FramePrimitive and AwaitedFramePrimitive in instance_test.zig (bead
//! temporal-sdk-zig-cfy): inside the only hold of a shared Mutex, in the child of a future it
//! awaits and never cancels, or, for a put-only Queue, as puts that fill it and block on the
//! next. A handler that leads with the future runs on while the child waits, so its own ops
//! use only `own`: a shared wait of its own could start after the root returned. When the
//! root returns it overwrites the set (`Prims.spoil`) as a returned frame may be overwritten,
//! so that a handler that runs on from that frame on eviction fails the same way on every
//! platform, and a coroutine left waiting for a parked one is seen by `strict`. The SDK code
//! that runs on the root's stack after it returns overwrites the set again, so no handler may
//! first touch it after then.
//!
//! One workflow, `EvictionProgram`, interprets the program, driven through `Instance`'s pub
//! API: the driver answers the timers and activities the run starts in an order drawn from
//! the seed, sends up to `max_signals` signals to the program's handlers (alone or beside an
//! answer), and sometimes cancels the workflow, more often once it has sent a signal. For
//! each program it runs the whole run without eviction (k=end), then evicts after k
//! activations for every k from 0 to the full run's count, and checks in each case:
//!
//! 1. every activation succeeds, and nothing crashes;
//! 2. `Instance.teardown` returns, and its result equals the scheduler's live count after it;
//! 3. with `strict` on, teardown returns 0 for a program without a cancel-protected wait
//!    (`Program.protected` false);
//! 4. `Instance.destroy` logs the "did not exit on eviction" warning exactly when that count
//!    is nonzero, with that count.
//!
//! `strict` is on: eviction cancels every unfinished coroutine (`Instance.teardown`), so only
//! a program with a cancel-protected wait may leave coroutines behind, and those are reported.
//! The stack pool is set to 0 (`max_pooled_stacks`), so every finished
//! coroutine's stack is unmapped at once and a write into it faults.
//!
//! A failing case prints `eviction_property_test: seed=<n> k=<k|end> strict=<bool>` and the
//! program. A crash (SEGV, BUS, ABRT) prints the same line before the crash's own report, and
//! a case still running after `alarm_seconds` prints it once with `still running after <alarm_seconds> s`
//! (the build's `--test-timeout` then ends a real hang). Passing runs print nothing.
//!
//! To rerun one case, set `only` to `.{ .seed = <n>, .k = <k> }` (for k=end use
//! `max_activations`, which drives the run to its end), run
//! `zig build test -Dtest-filter=eviction_property_test`, adding `-Doptimize=ReleaseSafe` for
//! the other mode, and set `only` back to null before committing.
//!
//! A default seed that crashes or fails main is not fixed here: it goes in `excluded` with the
//! bug bead that tracks it, and the bead names the seed, k and the program.

const std = @import("std");
const proto = @import("../proto.zig");
const workflow = @import("../workflow.zig");
const log = @import("../log.zig");
const Instance = @import("Instance.zig");
const Scheduler = @import("Scheduler.zig");
const WorkflowIo = @import("WorkflowIo.zig");

const testing = std.testing;
const posix = std.posix;
const Allocator = std.mem.Allocator;
const act_pb = proto.coresdk.workflow_activation;
const cmd_pb = proto.coresdk.workflow_commands;
const done_pb = proto.coresdk.workflow_completion;

// ---------------------------------------------------------------- constants

/// The stricter property: teardown returns 0 for every program whose `protected` is false.
/// Turn it off only to check a teardown that cancels just the root and handler coroutines.
const strict = true;

/// Rerun one case: set to `.{ .seed = <seed>, .k = <k> }`, run
/// `zig build test -Dtest-filter=eviction_property_test`, and set back to null before committing.
const only: ?Case = null;
const Case = struct { seed: u64, k: u32 };

/// Seeds are first_seed .. first_seed + seed_count - 1, minus `excluded`.
const first_seed: u64 = 1;
const seed_count: u64 = 256;
/// Seeds that crash main, each with the bug bead that tracks it. Empty unless the test finds one.
const Excluded = struct { seed: u64, bead: []const u8 };
const excluded = [_]Excluded{};

const max_depth = 3; // helpers below the root
const max_ops = 5; // ops per coroutine
const max_coroutines = 24; // per program; the generator stops adding helpers at this
const max_activations = 24; // the driver stops answering after this many
const max_signals = 3; // signal_workflow jobs the driver sends per run
const max_handler_coroutines = 4; // per handler body: the handler, its helpers, the members and cases it adds
const max_added = 3; // cases handlers may add to one published Select
/// Bound of the coroutines live at once: the program's, and every handler run's.
const max_live = max_coroutines + max_signals * max_handler_coroutines;
const alarm_seconds = 60; // see the signal handlers

/// The warning `Instance.destroy` logs for coroutines that did not exit (Instance.zig).
const leak_warning = "workflow coroutines did not exit on eviction (blocked with cancel protection on?); leaking their stacks";

// ---------------------------------------------------------------- program model

const OnCancel = enum { propagate, swallow };
const Start = enum { async, concurrent };
const Cleanup = enum { deferred, normal_path };
const End = enum { await, cancel };
/// Which primitive set an op uses: the one every coroutine shares (`own`), or the one only
/// the root and handler coroutines touch (`shared`).
const Target = enum { own, shared };
const SharedStorage = enum { arena, root_stack };
const Feature = enum {
    signal_handler,
    shared_arena,
    shared_root_stack,
    group_stack,
    group_heap,
    select_stack,
    select_heap,
    select_split,
    /// A confined handler holds a shared Mutex across its leading wait.
    confined_mutex,
    /// A confined handler starts a future whose child does the leading wait, and awaits it.
    confined_future,
    /// A confined handler puts into the shared Queue until it is full and blocks on the next put.
    confined_full_queue,
};

const Program = struct {
    root: *const Coroutine,
    /// Handler i handles signal "h<i>".
    handlers: []const *const Coroutine,
    /// Where the shared primitive set lives.
    shared: SharedStorage,
    /// Whether the root waits for running handlers before it returns. Always true for an
    /// arena shared set, which may outlive the root.
    join: bool,
    /// The capacity of both sets' Queue.
    queue_capacity: u2,
    protected: bool,
    seed: u64,
    /// The op and cleanup kinds and the features the program holds, for the coverage check.
    kinds: std.EnumSet(OpKind),
    cleanups: std.EnumSet(CleanupKind),
    features: std.EnumSet(Feature),
};

const Coroutine = struct { ops: []const Op };

const Sleep = struct { api: enum { ctx, io }, on_cancel: OnCancel };
const Activity = struct { on_cancel: OnCancel };
const FutureOp = struct { start: Start, child: *const Coroutine, end: End, cleanup: Cleanup };
const SelectCase = union(enum) { sleep: Sleep, activity: Activity, helper: *const Coroutine };
const SelectOp = struct {
    start: Start,
    cases: []const SelectCase,
    take: enum { one_then_cancel_discard, all },
    /// `split`: the Select in the run's arena, its result buffer on the owner's stack.
    storage: enum { stack, heap, heap_abandoned, split },
    cleanup: Cleanup,
    late_case: enum { none, by_future, by_case },
    /// The coroutine of the late case; set exactly when `late_case` isn't `none`.
    late: ?*const Coroutine,
    /// Whether handlers may add cases to it while its scope lasts (`select_add`).
    published: bool,
};
const GroupOp = struct {
    start: Start,
    members: []const *const Coroutine,
    end: End,
    cleanup: Cleanup,
    storage: enum { stack, heap },
    /// Whether handlers may add members to it while its scope lasts (`group_add`).
    published: bool,
};
const MutexOp = struct { target: Target, index: u1, body: []const Op };
const EventWait = struct { target: Target, index: u1, on_cancel: OnCancel };
const EventSet = struct { target: Target, index: u1 };
const ConditionWait = struct { target: Target, on_cancel: OnCancel };
const QueueOp = struct { target: Target, on_cancel: OnCancel };
const MutexRef = struct { target: Target, index: u1 };
const CleanupOp = union(enum) {
    lock_uncancelable: MutexRef,
    /// Names an event.
    protected_event_wait: MutexRef,
    spawn_on_cancel: *const Coroutine,
    put_uncancelable: Target,
};

const Op = union(enum) {
    sleep: Sleep,
    activity: Activity,
    future: FutureOp,
    select: SelectOp,
    group: GroupOp,
    mutex: MutexOp,
    event_wait: EventWait,
    event_set: EventSet,
    condition_wait: ConditionWait,
    condition_signal: Target,
    queue_put: QueueOp,
    queue_get: QueueOp,
    /// A handler adds this helper as a member of the published Group.
    group_add: *const Coroutine,
    /// A handler adds this helper as a case of the published Select.
    select_add: *const Coroutine,
    cleanup: CleanupOp,
    return_early,
};
const OpKind = std.meta.Tag(Op);
const CleanupKind = std.meta.Tag(CleanupOp);

fn generate(arena: Allocator, seed: u64) error{OutOfMemory}!Program {
    var prng: std.Random.DefaultPrng = .init(seed);
    var g: Gen = .{ .arena = arena, .rand = prng.random() };
    g.handlers = switch (g.rand.uintLessThan(u32, 4)) {
        0 => 0,
        3 => 2,
        else => 1,
    };
    g.shared = if (g.rand.boolean()) .arena else .root_stack;
    const join = g.shared == .arena or g.rand.boolean();
    g.confined = !join;
    const queue_capacity: u2 = if (g.rand.boolean()) 1 else 2;
    g.queue_capacity = queue_capacity;
    // Behind `g.confined`, so every other seed's program is what it was before these draws.
    g.confined_put = g.confined and g.rand.uintLessThan(u32, 3) == 0;
    g.unprotected = g.confined and g.rand.boolean();
    // SplitSelect's shape (10i rounds 3 and 4) needs a run to line up a handler's add, the
    // root's own case and a cancel; leading with it makes some default seeds get there.
    const lead = g.handlers > 0 and g.shared == .arena and g.rand.uintLessThan(u32, 4) == 0;
    g.lead_select = lead;
    // The handler join can block on the root's way out (see `Interp.run`).
    const root = try g.coroutine(.{ .depth = 0, .owner = .root, .blocking = g.shared == .root_stack and join and g.handlers > 0 });
    const handlers = try arena.alloc(*const Coroutine, g.handlers);
    for (handlers) |*h| {
        const coroutines = g.coroutines;
        const limit = g.limit;
        g.coroutines = 1;
        g.limit = max_handler_coroutines;
        const group = g.published.contains(.group_stack) or g.published.contains(.group_heap);
        const all_waits = [_]OpKind{ .event_wait, .condition_wait, .queue_get };
        // A put-only shared Queue has no get to wait in.
        const waits = if (g.confined_put) all_waits[0..2] else all_waits[0..];
        g.lead_op = if (lead)
            .select_add
        else if (g.confined)
            waits[g.rand.uintLessThan(usize, waits.len)]
        else if (group and g.rand.boolean())
            .group_add
        else
            null;
        g.lead_awaits = false;
        if (g.confined) g.lead_shape = switch (g.rand.uintLessThan(u32, 6)) {
            0, 1 => .mutex,
            2, 3 => .future,
            else => if (g.confined_put) .full_queue else .wait,
        };
        h.* = try g.coroutine(.{ .depth = max_depth - 1, .owner = .handler });
        g.coroutines = coroutines;
        g.limit = limit;
    }
    var features: std.EnumSet(Feature) = .empty;
    if (g.handlers > 0) features.insert(.signal_handler);
    if (g.shares) features.insert(switch (g.shared) {
        .arena => .shared_arena,
        .root_stack => .shared_root_stack,
    });
    for ([_]Feature{ .group_stack, .group_heap }) |f| if (g.adds_group and g.published.contains(f)) features.insert(f);
    for ([_]Feature{ .select_stack, .select_heap, .select_split }) |f| if (g.adds_select and g.published.contains(f)) features.insert(f);
    features.setUnion(g.confined_shapes);
    return .{
        .root = root,
        .handlers = handlers,
        .shared = g.shared,
        .join = join,
        .queue_capacity = queue_capacity,
        .protected = g.protected,
        .seed = seed,
        .kinds = g.kinds,
        .cleanups = g.cleanups,
        .features = features,
    };
}

const Gen = struct {
    arena: Allocator,
    rand: std.Random,
    /// Coroutines the program (or, while one is generated, the handler body) can start, its
    /// first included: each helper, each Select case, and each coroutine that adds a late case.
    coroutines: u32 = 1,
    limit: u32 = max_coroutines,
    handlers: u32 = 0,
    shared: SharedStorage = .arena,
    protected: bool = false,
    kinds: std.EnumSet(OpKind) = .empty,
    cleanups: std.EnumSet(CleanupKind) = .empty,
    /// The storage features of the Groups and Selects the root publishes.
    published: std.EnumSet(Feature) = .empty,
    adds_group: bool = false,
    adds_select: bool = false,
    /// Whether a handler's own list uses the shared set.
    shares: bool = false,
    /// The shared set is on the root's stack and the root skips the handler join.
    confined: bool = false,
    /// The root's first op is a published Select of the shape `leftWithItsCaseTaken` names.
    lead_select: bool = false,
    /// While generating a Select for `lead_select`.
    leading: bool = false,
    /// The op the handler body being generated starts with: `select_add` for `lead_select`, a
    /// wait on the shared set when `confined` (bead temporal-sdk-zig-r2m's shape once the root
    /// returns; `lead_shape` may wrap it), or sometimes `group_add` when the root publishes a
    /// Group (HandlerAddsMembers' shape).
    lead_op: ?OpKind = null,
    /// While generating a `confined` handler's leading wait.
    lead_shared: bool = false,
    /// How a `confined` handler body being generated reaches its leading wait.
    lead_shape: LeadShape = .wait,
    /// A `confined` program only puts into the shared Queue, and never gets from it.
    confined_put: bool = false,
    /// A `confined` program draws no cancel-protected cleanup, so the strict check applies.
    unprotected: bool = false,
    queue_capacity: u2 = 1,
    /// The `confined_*` features the handlers use.
    confined_shapes: std.EnumSet(Feature) = .empty,
    /// The handler body being generated led with the `future` shape: its other ops use `own`.
    lead_awaits: bool = false,

    /// The shapes of FramePrimitive and AwaitedFramePrimitive in instance_test.zig, each ended only
    /// by a cancel once the root has returned.
    const LeadShape = enum {
        /// The plain leading wait.
        wait,
        /// The wait inside a held shared Mutex.
        mutex,
        /// The wait in a future's child, which the handler awaits.
        future,
        /// `queue_capacity + 1` shared puts in a row (`opList`), in place of the wait.
        full_queue,
    };

    const Weights = []const struct { OpKind, u32 };
    const weights: Weights = &.{
        .{ .sleep, 4 },          .{ .activity, 3 },         .{ .future, 3 },     .{ .select, 5 },
        .{ .group, 2 },          .{ .mutex, 2 },            .{ .event_wait, 2 }, .{ .event_set, 2 },
        .{ .condition_wait, 1 }, .{ .condition_signal, 1 }, .{ .queue_put, 2 },  .{ .queue_get, 2 },
        .{ .cleanup, 3 },        .{ .return_early, 1 },
    };
    /// A handler's own lists: `weights` with the ops that reach the root's published objects.
    const handler_weights: Weights = &.{
        .{ .sleep, 2 },          .{ .activity, 2 },         .{ .future, 1 },     .{ .select, 2 },
        .{ .group, 1 },          .{ .mutex, 2 },            .{ .event_wait, 2 }, .{ .event_set, 2 },
        .{ .condition_wait, 1 }, .{ .condition_signal, 1 }, .{ .queue_put, 2 },  .{ .queue_get, 2 },
        .{ .cleanup, 2 },        .{ .return_early, 1 },     .{ .group_add, 6 },  .{ .select_add, 6 },
    };

    fn reserve(g: *Gen, n: u32) bool {
        if (g.coroutines + n > g.limit) return false;
        g.coroutines += n;
        return true;
    }

    fn coroutine(g: *Gen, scope: Scope) error{OutOfMemory}!*const Coroutine {
        const co = try g.arena.create(Coroutine);
        co.* = .{ .ops = try g.opList(scope, 1 + g.rand.uintLessThan(u32, max_ops)) };
        return co;
    }

    /// A helper one level below `depth`, or null when that is too deep or over budget.
    fn helper(g: *Gen, depth: u32) error{OutOfMemory}!?*const Coroutine {
        if (depth >= max_depth or !g.reserve(1)) return null;
        return try g.coroutine(.{ .depth = depth + 1, .owner = .helper });
    }

    /// Where an op list runs.
    const Scope = struct {
        /// Helpers below the root of the coroutine running the list.
        depth: u32,
        /// Who runs the list: only the root and handlers touch the shared set, and only the
        /// root publishes.
        owner: enum { root, handler, helper },
        /// The mutex the enclosing `mutex` op holds while the list runs.
        held: ?MutexRef = null,
        /// Whether an error.Canceled return from the list goes through code that can block
        /// (a deferred cancel, or a `cleanup`) before the coroutine returns.
        blocking: bool = false,
    };

    fn opList(g: *Gen, scope: Scope, n: u32) error{OutOfMemory}![]const Op {
        var list: std.ArrayList(Op) = .empty;
        var inner = scope;
        for (0..n) |_| {
            const o = try g.op(inner);
            try list.append(g.arena, o);
            // Each scoped op covers the rest of the list.
            switch (o) {
                .future => |f| inner.blocking = inner.blocking or f.cleanup == .deferred,
                .group => |gr| inner.blocking = inner.blocking or gr.cleanup == .deferred,
                .select => |sel| inner.blocking = inner.blocking or (sel.cleanup == .deferred and sel.storage != .heap_abandoned),
                .cleanup => inner.blocking = true,
                else => {},
            }
            // `confinedLead`'s full_queue shape: the first run fills the Queue and blocks on
            // the last put, later runs block on their first.
            if (g.confined and o == .queue_put and o.queue_put.target == .shared) {
                for (0..g.queue_capacity) |_| try list.append(g.arena, o);
            }
            if (leftWithItsCaseTaken(o)) {
                // The waits a cancel makes the root leave that Select from, once it has taken
                // its own case: then only a case a handler added can still write into the
                // Select's buffer on the root's stack.
                for (0..2) |_| try list.append(g.arena, .{ .sleep = .{ .api = if (g.rand.boolean()) .ctx else .io, .on_cancel = .propagate } });
                g.kinds.insert(.sleep);
            }
        }
        return list.items;
    }

    /// A Select only the root can publish, of one case of its own and no late case, whose
    /// buffer is on the root's stack and which the root leaves on error.Canceled.
    fn leftWithItsCaseTaken(o: Op) bool {
        const sel = switch (o) {
            .select => |sel| sel,
            else => return false,
        };
        return sel.published and sel.cases.len == 1 and sel.late_case == .none and sel.cleanup == .normal_path and
            (sel.storage == .split or sel.storage == .stack);
    }

    fn op(g: *Gen, scope: Scope) error{OutOfMemory}!Op {
        if (scope.owner == .root and g.lead_select) {
            g.lead_select = false;
            g.leading = true;
            defer g.leading = false;
            if (try g.select(scope)) |o| {
                g.kinds.insert(.select);
                return o;
            }
        }
        if (scope.owner == .handler) if (g.lead_op) |kind| {
            g.lead_op = null;
            if (g.confined) if (try g.confinedLead(kind, scope)) |o| return o;
            g.lead_shared = g.confined;
            defer g.lead_shared = false;
            if (try g.build(kind, scope)) |o| {
                g.kinds.insert(kind);
                return o;
            }
        };
        const table = if (scope.owner == .handler) handler_weights else weights;
        var total: u32 = 0;
        for (table) |w| total += w[1];
        var pick = g.rand.uintLessThan(u32, total);
        const kind = for (table) |w| {
            if (pick < w[1]) break w[0];
            pick -= w[1];
        } else unreachable;
        const result = try g.build(kind, scope) orelse Op{ .sleep = g.sleep() };
        g.kinds.insert(std.meta.activeTag(result));
        return result;
    }

    /// The shared wait of `kind`, which only a cancel ends.
    fn leadWait(g: *Gen, kind: OpKind, scope: Scope) error{OutOfMemory}!Op {
        g.lead_shared = true;
        defer g.lead_shared = false;
        // A wait always builds.
        const o = (try g.build(kind, scope)).?;
        g.kinds.insert(kind);
        return o;
    }

    /// A `confined` handler's first op for `lead_shape`, around the shared wait of `kind`, or
    /// null for the plain wait.
    fn confinedLead(g: *Gen, kind: OpKind, scope: Scope) error{OutOfMemory}!?Op {
        const o: Op = switch (g.lead_shape) {
            .wait => return null,
            // The only holder of a shared Mutex, so it unlocks only on a cancel.
            .mutex => .{ .mutex = .{ .target = .shared, .index = g.index(), .body = try g.arena.dupe(Op, &.{try g.leadWait(kind, scope)}) } },
            // Awaited and never canceled by its starter, so outside eviction no cancel reaches
            // the child's wait, and its parking leaves the handler blocked in the await.
            .future => future: {
                const s = g.start();
                if (!g.reserve(1)) return null;
                g.lead_awaits = true;
                const child = try g.arena.create(Coroutine);
                child.* = .{ .ops = try g.arena.dupe(Op, &.{try g.leadWait(kind, .{ .depth = scope.depth + 1, .owner = .helper })}) };
                break :future .{ .future = .{ .start = s, .child = child, .end = .await, .cleanup = .normal_path } };
            },
            .full_queue => .{ .queue_put = .{ .target = .shared, .on_cancel = .propagate } },
        };
        g.confined_shapes.insert(switch (g.lead_shape) {
            .wait => unreachable,
            .mutex => .confined_mutex,
            .future => .confined_future,
            .full_queue => .confined_full_queue,
        });
        g.kinds.insert(std.meta.activeTag(o));
        g.shares = true;
        return o;
    }

    fn onCancel(g: *Gen) OnCancel {
        return if (g.rand.uintLessThan(u32, 3) == 0) .swallow else .propagate;
    }

    fn sleep(g: *Gen) Sleep {
        return .{ .api = if (g.rand.boolean()) .ctx else .io, .on_cancel = g.onCancel() };
    }

    fn cleanupKind(g: *Gen) Cleanup {
        return if (g.rand.boolean()) .deferred else .normal_path;
    }

    fn start(g: *Gen) Start {
        return if (g.rand.boolean()) .async else .concurrent;
    }

    fn end(g: *Gen) End {
        return if (g.rand.boolean()) .await else .cancel;
    }

    fn index(g: *Gen) u1 {
        return @intCast(g.rand.uintLessThan(u32, 2));
    }

    /// The set an op of `scope` uses. Helpers always use `own`: one a handler started can
    /// outlive the handler join, as a future left unawaited on error.Canceled does.
    fn target(g: *Gen, scope: Scope) Target {
        if (scope.owner == .helper or g.rand.boolean()) return .own;
        // Without the join, the shared set is only waited on, or held and put into by a
        // handler's leading op: see `waitOn` and `confinedLead`.
        if (g.confined) return .own;
        if (scope.owner == .handler) g.shares = true;
        return .shared;
    }

    /// The set and the cancel handling of a wait. Without the join (`confined`), only a
    /// handler (or its `confinedLead` future's child) waits on the shared set, nothing ever
    /// ends that wait but a cancel, and the cancel ends the handler: so once the root has
    /// returned, a handler touches its frame only inside a wait that eviction must leave
    /// parked (bead temporal-sdk-zig-r2m), never in code that runs on.
    fn waitOn(g: *Gen, scope: Scope) struct { Target, OnCancel } {
        const on_cancel = g.onCancel();
        if (g.lead_shared) {
            g.shares = true;
            return .{ .shared, .propagate };
        }
        if (scope.owner == .helper or g.rand.boolean()) return .{ .own, on_cancel };
        // A handler past a `confinedLead` future runs on while the child waits, so a shared
        // wait of its own could start after the root returned and read the overwritten frame.
        if (g.confined and (scope.owner == .root or g.lead_awaits)) return .{ .own, on_cancel };
        if (scope.owner == .handler) g.shares = true;
        return .{ .shared, if (g.confined) .propagate else on_cancel };
    }

    fn drawPublished(g: *Gen, scope: Scope) bool {
        return scope.owner == .root and g.handlers > 0 and g.rand.uintLessThan(u32, 4) != 0;
    }

    /// The op of `kind`, or null when it can't be built here (too deep, over budget, a mutex
    /// inside a mutex body, or an add with nothing published to add to).
    fn build(g: *Gen, kind: OpKind, scope: Scope) error{OutOfMemory}!?Op {
        const depth = scope.depth;
        const held = scope.held;
        switch (kind) {
            .sleep => return .{ .sleep = g.sleep() },
            .activity => return .{ .activity = .{ .on_cancel = g.onCancel() } },
            .future => {
                const s = g.start();
                const child = try g.helper(depth) orelse return null;
                return .{ .future = .{ .start = s, .child = child, .end = g.end(), .cleanup = g.cleanupKind() } };
            },
            .select => return try g.select(scope),
            .group => {
                if (depth >= max_depth) return null;
                const s = g.start();
                const n = 1 + g.rand.uintLessThan(u32, 3);
                var members: std.ArrayList(*const Coroutine) = .empty;
                for (0..n) |_| try members.append(g.arena, try g.helper(depth) orelse break);
                if (members.items.len == 0) return null;
                const storage: @FieldType(GroupOp, "storage") = if (g.rand.boolean()) .heap else .stack;
                const publish = g.drawPublished(scope);
                var cleanup = g.cleanupKind();
                // HandlerAddsMembers.group's shape: a member a handler added does not descend
                // from this coroutine, so nothing else ties it to this stack.
                if (publish and storage == .stack) cleanup = .deferred;
                if (publish) g.published.insert(switch (storage) {
                    .stack => .group_stack,
                    .heap => .group_heap,
                });
                return .{ .group = .{ .start = s, .members = members.items, .end = g.end(), .cleanup = cleanup, .storage = storage, .published = publish } };
            },
            .mutex => {
                if (held != null) return null;
                const ref: MutexRef = .{ .target = g.target(scope), .index = g.index() };
                var body_scope = scope;
                body_scope.held = ref;
                return .{ .mutex = .{ .target = ref.target, .index = ref.index, .body = try g.opList(body_scope, 1 + g.rand.uintLessThan(u32, 2)) } };
            },
            .event_wait => {
                const t, const on_cancel = g.waitOn(scope);
                return .{ .event_wait = .{ .target = t, .index = g.index(), .on_cancel = on_cancel } };
            },
            .event_set => return .{ .event_set = .{ .target = g.target(scope), .index = g.index() } },
            .condition_wait => {
                const t, const on_cancel = g.waitOn(scope);
                return .{ .condition_wait = .{ .target = t, .on_cancel = on_cancel } };
            },
            .condition_signal => return .{ .condition_signal = g.target(scope) },
            .queue_put => return .{ .queue_put = .{ .target = g.target(scope), .on_cancel = g.onCancel() } },
            .queue_get => {
                const t, const on_cancel = g.waitOn(scope);
                // A put-only shared Queue: a get could end a blocked put.
                if (g.confined_put and t == .shared) return .{ .queue_get = .{ .target = .own, .on_cancel = on_cancel } };
                return .{ .queue_get = .{ .target = t, .on_cancel = on_cancel } };
            },
            .group_add, .select_add => {
                if (scope.owner != .handler) return null;
                const has = if (kind == .group_add)
                    g.published.contains(.group_stack) or g.published.contains(.group_heap)
                else
                    g.published.contains(.select_stack) or g.published.contains(.select_heap) or g.published.contains(.select_split);
                if (!has) return null;
                const co = try g.helper(depth) orelse return null;
                if (kind == .group_add) {
                    g.adds_group = true;
                    return .{ .group_add = co };
                }
                g.adds_select = true;
                return .{ .select_add = co };
            },
            .cleanup => {
                const c: CleanupOp = switch (if (g.unprotected) 3 else g.rand.uintLessThan(u32, 4)) {
                    // Not the mutex this coroutine holds: that would wait on itself.
                    0 => .{ .lock_uncancelable = if (held) |h| .{ .target = h.target, .index = ~h.index } else .{ .target = g.target(scope), .index = g.index() } },
                    1 => .{ .protected_event_wait = .{ .target = g.target(scope), .index = g.index() } },
                    2 => .{ .put_uncancelable = g.target(scope) },
                    else => .{ .spawn_on_cancel = try g.helper(depth) orelse return null },
                };
                switch (c) {
                    .lock_uncancelable, .protected_event_wait, .put_uncancelable => g.protected = true,
                    .spawn_on_cancel => {},
                }
                g.cleanups.insert(std.meta.activeTag(c));
                return .{ .cleanup = c };
            },
            .return_early => return .return_early,
        }
    }

    fn select(g: *Gen, scope: Scope) error{OutOfMemory}!?Op {
        const depth = scope.depth;
        if (depth >= max_depth) return null;
        const s = g.start();
        const publish = g.leading or g.drawPublished(scope);
        // SplitSelect's shape (10i rounds 3 and 4): one case of its own, which the root takes
        // before it blocks in the rest of its list, so only a case a handler adds is left when
        // a cancel makes the root return, and nothing the root started holds its stack.
        const lone = g.leading or (publish and g.rand.uintLessThan(u32, 4) != 0);
        const n = if (lone) 1 else 1 + g.rand.uintLessThan(u32, 3);
        var cases: std.ArrayList(SelectCase) = .empty;
        for (0..n) |_| {
            const case: SelectCase = switch (g.rand.uintLessThan(u32, if (lone) 2 else 3)) {
                0 => .{ .sleep = g.sleep() },
                1 => .{ .activity = .{ .on_cancel = g.onCancel() } },
                else => if (try g.helper(depth)) |h| .{ .helper = h } else .{ .sleep = g.sleep() },
            };
            if (case != .helper and !g.reserve(1)) break;
            try cases.append(g.arena, case);
        }
        if (cases.items.len == 0) return null;
        const take: @FieldType(SelectOp, "take") = if (g.rand.boolean()) .one_then_cancel_discard else .all;
        // A published Select is mostly `split`: SplitSelect's shape, which a handler's case
        // reaches only through a Select the root publishes.
        const storage: @FieldType(SelectOp, "storage") = if (g.leading) .split else switch (g.rand.uintLessThan(u32, if (publish) 8 else 5)) {
            0 => .heap,
            1 => .heap_abandoned,
            2, 5, 6, 7 => .split,
            else => .stack,
        };
        // A Select a canceled wait leaves behind must be the root's own, returned from at once
        // as TimerRace does: only the workflow's cancellation or eviction cancels the root, and
        // the run ends with it. A helper a parent cancels returns while the program goes on, and
        // a blocking cleanup on the way out runs while the stack holding the Select (or, for
        // `split`, its buffer) is reused, so either way its cases would write into freed or
        // reused stack memory.
        const on_stack = storage == .stack or storage == .split;
        const cleanup: Cleanup = if (on_stack and (depth > 0 or scope.blocking)) .deferred else if (lone) .normal_path else g.cleanupKind();
        var late_case: @FieldType(SelectOp, "late_case") = if (lone) .none else switch (g.rand.uintLessThan(u32, 4)) {
            0 => .by_future,
            1 => .by_case,
            else => .none,
        };
        var late: ?*const Coroutine = null;
        if (late_case != .none) {
            // The coroutine that adds the late case, then the case.
            if (g.reserve(1)) {
                late = try g.helper(depth);
                if (late == null) g.coroutines -= 1;
            }
            if (late == null) late_case = .none;
        }
        if (publish) g.published.insert(switch (storage) {
            .stack => .select_stack,
            .heap, .heap_abandoned => .select_heap,
            .split => .select_split,
        });
        return .{ .select = .{ .start = s, .cases = cases.items, .take = take, .storage = storage, .cleanup = cleanup, .late_case = late_case, .late = late, .published = publish } };
    }
};

/// Writes `program` as an indented tree, one op per line.
fn dump(w: *std.Io.Writer, program: *const Program) std.Io.Writer.Error!void {
    try w.print("program seed={d} protected={} shared={t} join={} queue={d}\n", .{ program.seed, program.protected, program.shared, program.join, program.queue_capacity });
    try dumpOps(w, program.root.ops, 1);
    for (program.handlers, 0..) |h, i| {
        try w.print("handler h{d}\n", .{i});
        try dumpOps(w, h.ops, 1);
    }
}

fn dumpOps(w: *std.Io.Writer, ops: []const Op, indent: usize) std.Io.Writer.Error!void {
    for (ops) |op| {
        try w.splatByteAll(' ', indent * 2);
        switch (op) {
            .sleep => |s| try w.print("sleep {t} {t}\n", .{ s.api, s.on_cancel }),
            .activity => |a| try w.print("activity {t}\n", .{a.on_cancel}),
            .future => |f| {
                try w.print("future {t} end={t} cleanup={t}\n", .{ f.start, f.end, f.cleanup });
                try dumpOps(w, f.child.ops, indent + 1);
            },
            .select => |s| {
                try w.print("select {t} take={t} storage={t} cleanup={t} late={t} published={}\n", .{ s.start, s.take, s.storage, s.cleanup, s.late_case, s.published });
                for (s.cases) |case| {
                    try w.splatByteAll(' ', indent * 2 + 2);
                    switch (case) {
                        .sleep => |p| try w.print("case sleep {t} {t}\n", .{ p.api, p.on_cancel }),
                        .activity => |p| try w.print("case activity {t}\n", .{p.on_cancel}),
                        .helper => |h| {
                            try w.writeAll("case helper\n");
                            try dumpOps(w, h.ops, indent + 2);
                        },
                    }
                }
                if (s.late) |late| {
                    try w.splatByteAll(' ', indent * 2 + 2);
                    try w.writeAll("late case\n");
                    try dumpOps(w, late.ops, indent + 2);
                }
            },
            .group => |g| {
                try w.print("group {t} end={t} cleanup={t} storage={t} published={}\n", .{ g.start, g.end, g.cleanup, g.storage, g.published });
                for (g.members) |m| {
                    try w.splatByteAll(' ', indent * 2 + 2);
                    try w.writeAll("member\n");
                    try dumpOps(w, m.ops, indent + 2);
                }
            },
            .mutex => |m| {
                try w.print("mutex {t} {d}\n", .{ m.target, m.index });
                try dumpOps(w, m.body, indent + 1);
            },
            .event_wait => |e| try w.print("event_wait {t} {d} {t}\n", .{ e.target, e.index, e.on_cancel }),
            .event_set => |e| try w.print("event_set {t} {d}\n", .{ e.target, e.index }),
            .condition_wait => |c| try w.print("condition_wait {t} {t}\n", .{ c.target, c.on_cancel }),
            .condition_signal => |t| try w.print("condition_signal {t}\n", .{t}),
            .queue_put => |q| try w.print("queue_put {t} {t}\n", .{ q.target, q.on_cancel }),
            .queue_get => |q| try w.print("queue_get {t} {t}\n", .{ q.target, q.on_cancel }),
            .group_add => |h| {
                try w.writeAll("group_add\n");
                try dumpOps(w, h.ops, indent + 1);
            },
            .select_add => |h| {
                try w.writeAll("select_add\n");
                try dumpOps(w, h.ops, indent + 1);
            },
            .cleanup => |c| switch (c) {
                .lock_uncancelable => |r| try w.print("cleanup lock_uncancelable {t} {d}\n", .{ r.target, r.index }),
                .protected_event_wait => |r| try w.print("cleanup protected_event_wait {t} {d}\n", .{ r.target, r.index }),
                .put_uncancelable => |t| try w.print("cleanup put_uncancelable {t}\n", .{t}),
                .spawn_on_cancel => |h| {
                    try w.writeAll("cleanup spawn_on_cancel\n");
                    try dumpOps(w, h.ops, indent + 1);
                },
            },
            .return_early => try w.writeAll("return_early\n"),
        }
    }
}

// ---------------------------------------------------------------- interpreter

/// The program the next run interprets, set by `runCase` before `Instance.create`.
var current: ?*const Program = null;
/// An error the interpreter could not pass on as a workflow result (from a helper or handler,
/// a start the run refused, or a handler registration); `runCase` fails the case with it.
var fault: ?anyerror = null;

const Interp = struct {
    const Error = error{ Canceled, OutOfMemory, ConcurrencyUnavailable };
    /// Whether a coroutine's op list ran to its end or returned early.
    const Flow = enum { next, returned };

    /// One set of the primitives ops wait on. Its Queue points at its own buffer, so a Prims
    /// is initialized in place and never copied afterwards.
    const Prims = struct {
        mutexes: [2]std.Io.Mutex,
        events: [2]std.Io.Event,
        cond_mutex: std.Io.Mutex,
        condition: std.Io.Condition,
        queue_buffer: [2]u8,
        queue: std.Io.Queue(u8),

        fn init(p: *Prims, capacity: usize) void {
            p.* = .{
                .mutexes = .{ .init, .init },
                .events = .{ .unset, .unset },
                .cond_mutex = .init,
                .condition = .init,
                .queue_buffer = undefined,
                .queue = undefined,
            };
            p.queue = .init(p.queue_buffer[0..capacity]);
        }

        /// What returning leaves in a frame, made deterministic: the user mutexes unlocked,
        /// the events unset, no Condition waiter, and the two mutexes std.Io relocks
        /// uncancelably locked. Wakes no one, so a waiter stays blocked and a handler that
        /// touches the set later blocks.
        fn spoil(p: *Prims, capacity: usize) void {
            p.init(capacity);
            _ = p.cond_mutex.tryLock();
            _ = p.queue.type_erased.mutex.tryLock();
        }
    };

    const PublishedSelect = struct { sel: *Sel, room: u32, storage: Feature };
    const PublishedGroup = struct { group: *std.Io.Group, storage: Feature };

    const Env = struct {
        ctx: *workflow.Context,
        io: std.Io,
        own: Prims,
        shared: *Prims,
        /// Set only by the root's own `select` and `group` frames, for the time handlers
        /// may add to them.
        published_select: ?PublishedSelect = null,
        published_group: ?PublishedGroup = null,
        /// Set by the handler join: a handler that starts afterwards returns at once.
        closed: bool = false,
        active_handlers: u32 = 0,
        handlers_idle: std.Io.Event = .unset,

        fn prims(env: *Env, t: Target) *Prims {
            return switch (t) {
                .own => &env.own,
                .shared => env.shared,
            };
        }

        /// Waits, uncancelably, until no handler runs, and keeps later ones from starting.
        fn joinHandlers(env: *Env) void {
            env.closed = true;
            while (env.active_handlers != 0) env.handlers_idle.waitUncancelable(env.io);
        }
    };

    const HandlerState = struct { env: *Env, body: *const Coroutine };
    const signals = .{ workflow.SignalDef("h0", fn () void), workflow.SignalDef("h1", fn () void) };

    const SelectResult = union(enum) {
        sleep: std.Io.Cancelable!void,
        activity: std.Io.Cancelable!void,
        helper: std.Io.Cancelable!void,
        adder: void,
        late: std.Io.Cancelable!void,
        added: std.Io.Cancelable!void,
    };
    const Sel = std.Io.Select(SelectResult);
    /// Room for every result: three cases, the case that adds the late one, the late one, and
    /// the cases handlers add (`select_add` keeps to `max_added`), so no case ever blocks on a
    /// full result queue.
    const select_capacity = 5 + max_added;

    fn run(ctx: *workflow.Context) ![]const u8 {
        const program = current.?;
        const a = ctx.allocator();
        const env = try a.create(Env);
        env.* = .{ .ctx = ctx, .io = ctx.io(), .own = undefined, .shared = undefined };
        env.own.init(program.queue_capacity);
        var stack_prims: Prims = undefined;
        switch (program.shared) {
            .arena => {
                env.shared = try a.create(Prims);
                env.shared.init(program.queue_capacity);
            },
            .root_stack => {
                stack_prims.init(program.queue_capacity);
                env.shared = &stack_prims;
            },
        }
        // Without the join, a frame's contents after it returns are not the program's to rely
        // on; overwriting them makes an SDK that runs a waiter on from this frame fail the
        // same way on every platform. Declared before any handler is registered, so it runs on
        // every return path.
        defer if (program.shared == .root_stack and !program.join) stack_prims.spoil(program.queue_capacity);
        // With the join, the root never returns while a handler can still touch the shared
        // set on its stack: on every path, error.Canceled included, it waits here for the
        // handlers to end. Declared before any handler is registered. Without it, a handler
        // may stay blocked on a primitive in this returned frame (bead temporal-sdk-zig-r2m,
        // closed as fixed by #589): eviction must park such a waiter, and the coroutines
        // waiting for it (bead temporal-sdk-zig-cfy's shapes), rather than resume them.
        defer if (program.shared == .root_stack and program.join) env.joinHandlers();
        inline for (signals, 0..) |Signal, i| {
            if (i < program.handlers.len) {
                const state = try a.create(HandlerState);
                state.* = .{ .env = env, .body = program.handlers[i] };
                ctx.setSignalHandler(Signal, state, handle) catch |err| {
                    fault = err;
                    return err;
                };
            }
        }
        _ = runOps(env, program.root.ops) catch |err| {
            if (err != error.Canceled) fault = err;
            return err;
        };
        return "done";
    }

    fn handle(st: *HandlerState) std.Io.Cancelable!void {
        const env = st.env;
        if (env.closed) return;
        seen.handler_runs += 1;
        env.active_handlers += 1;
        env.handlers_idle.reset();
        defer {
            env.active_handlers -= 1;
            if (env.active_handlers == 0) env.handlers_idle.set(env.io);
        }
        return runHelper(env, st.body);
    }

    fn runHelper(env: *Env, co: *const Coroutine) std.Io.Cancelable!void {
        _ = runOps(env, co.ops) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => fault = err,
        };
    }

    fn passOn(on_cancel: OnCancel) error{Canceled}!void {
        switch (on_cancel) {
            .propagate => return error.Canceled,
            .swallow => {},
        }
    }

    fn runOps(env: *Env, ops: []const Op) Error!Flow {
        for (ops, 0..) |*op, i| {
            const rest = ops[i + 1 ..];
            switch (op.*) {
                .sleep => |s| try sleep(env, s),
                .activity => |a| try activity(env, a),
                .future => |*f| return future(env, f, rest),
                .select => |*s| return select(env, s, rest),
                .group => |*g| return group(env, g, rest),
                .mutex => |*m| {
                    const mutex = &env.prims(m.target).mutexes[m.index];
                    try mutex.lock(env.io);
                    defer mutex.unlock(env.io);
                    if (try runOps(env, m.body) == .returned) return .returned;
                },
                .event_wait => |e| env.prims(e.target).events[e.index].wait(env.io) catch try passOn(e.on_cancel),
                .event_set => |e| env.prims(e.target).events[e.index].set(env.io),
                .condition_wait => |c| condition: {
                    const p = env.prims(c.target);
                    p.cond_mutex.lock(env.io) catch {
                        try passOn(c.on_cancel);
                        break :condition;
                    };
                    defer p.cond_mutex.unlock(env.io);
                    p.condition.wait(env.io, &p.cond_mutex) catch try passOn(c.on_cancel);
                },
                .condition_signal => |t| {
                    const p = env.prims(t);
                    try p.cond_mutex.lock(env.io);
                    defer p.cond_mutex.unlock(env.io);
                    p.condition.signal(env.io);
                },
                .queue_put => |q| try queuePut(env, q),
                .queue_get => |q| try queueGet(env, q),
                .group_add => |co| groupAdd(env, co),
                .select_add => |co| selectAdd(env, co),
                .cleanup => |*c| return cleanup(env, c, rest),
                .return_early => return .returned,
            }
        }
        return .next;
    }

    fn sleep(env: *Env, s: Sleep) error{Canceled}!void {
        const result = switch (s.api) {
            .ctx => env.ctx.sleep(.fromSeconds(30), .{}),
            .io => env.io.sleep(.fromSeconds(60), .awake),
        };
        result catch try passOn(s.on_cancel);
    }

    fn activity(env: *Env, a: Activity) error{Canceled}!void {
        env.ctx.executeActivityByName(void, "act", .{ .start_to_close_timeout = .fromSeconds(10) }, .{}).get() catch |err| switch (err) {
            error.Canceled => try passOn(a.on_cancel),
            else => {},
        };
    }

    // No queue is ever closed, so error.Closed can't happen.

    fn queuePut(env: *Env, q: QueueOp) error{Canceled}!void {
        env.prims(q.target).queue.putOne(env.io, 0) catch |err| switch (err) {
            error.Canceled => try passOn(q.on_cancel),
            error.Closed => unreachable,
        };
    }

    fn queueGet(env: *Env, q: QueueOp) error{Canceled}!void {
        _ = env.prims(q.target).queue.getOne(env.io) catch |err| switch (err) {
            error.Canceled => try passOn(q.on_cancel),
            error.Closed => unreachable,
        };
    }

    /// Reads the slot and adds in one step, so no member reaches a Group whose scope has
    /// started to end.
    fn groupAdd(env: *Env, co: *const Coroutine) void {
        const p = env.published_group orelse return;
        p.group.async(env.io, runHelper, .{ env, co });
        seen.added.insert(p.storage);
    }

    fn selectAdd(env: *Env, co: *const Coroutine) void {
        const p = if (env.published_select) |*p| p else return;
        if (p.room == 0) return;
        p.room -= 1;
        p.sel.async(.added, runHelper, .{ env, co });
        seen.added.insert(p.storage);
    }

    fn future(env: *Env, f: *const FutureOp, rest: []const Op) Error!Flow {
        var fut = switch (f.start) {
            .async => env.io.async(runHelper, .{ env, f.child }),
            .concurrent => try env.io.concurrent(runHelper, .{ env, f.child }),
        };
        defer if (f.cleanup == .deferred) fut.cancel(env.io) catch {
            // child errors are not part of the parent flow
        };
        const flow = try runOps(env, rest);
        switch (f.end) {
            .await => fut.await(env.io) catch {
                // child errors are not part of the parent flow
            },
            .cancel => fut.cancel(env.io) catch {
                // child errors are not part of the parent flow
            },
        }
        return flow;
    }

    fn group(env: *Env, g: *const GroupOp, rest: []const Op) Error!Flow {
        var stack_group: std.Io.Group = .init;
        const grp: *std.Io.Group = switch (g.storage) {
            .stack => &stack_group,
            .heap => heap: {
                const heap = try env.ctx.allocator().create(std.Io.Group);
                heap.* = .init;
                break :heap heap;
            },
        };
        defer if (g.cleanup == .deferred) grp.cancel(env.io);
        // Declared after the deferred cancel, so it runs before it.
        const previous = env.published_group;
        defer if (g.published) {
            env.published_group = previous;
        };
        if (g.published) env.published_group = .{ .group = grp, .storage = switch (g.storage) {
            .stack => .group_stack,
            .heap => .group_heap,
        } };
        for (g.members) |m| switch (g.start) {
            .async => grp.async(env.io, runHelper, .{ env, m }),
            .concurrent => try grp.concurrent(env.io, runHelper, .{ env, m }),
        };
        const flow = try runOps(env, rest);
        if (g.published) env.published_group = previous;
        switch (g.end) {
            .await => try grp.await(env.io),
            .cancel => grp.cancel(env.io),
        }
        return flow;
    }

    fn startCase(sel: *Sel, s: Start, comptime field: Sel.Field, function: anytype, args: std.meta.ArgsTuple(@TypeOf(function))) error{ConcurrencyUnavailable}!void {
        switch (s) {
            .async => sel.async(field, function, args),
            .concurrent => try sel.concurrent(field, function, args),
        }
    }

    fn sleepCase(env: *Env, s: Sleep) std.Io.Cancelable!void {
        try sleep(env, s);
    }

    fn activityCase(env: *Env, a: Activity) std.Io.Cancelable!void {
        try activity(env, a);
    }

    /// Adds the late case to `sel` and returns: round 6's shape of 4u1o.
    fn addLate(env: *Env, sel: *Sel, late: *const Coroutine) void {
        sel.async(.late, runHelper, .{ env, late });
    }

    fn select(env: *Env, s: *const SelectOp, rest: []const Op) Error!Flow {
        var stack_buffer: [select_capacity]SelectResult = undefined;
        var stack_select: Sel = undefined;
        const a = env.ctx.allocator();
        const sel: *Sel = switch (s.storage) {
            .stack => sel: {
                stack_select = .init(env.io, &stack_buffer);
                break :sel &stack_select;
            },
            .heap, .heap_abandoned => sel: {
                const heap = try a.create(Sel);
                heap.* = .init(env.io, try a.alloc(SelectResult, select_capacity));
                break :sel heap;
            },
            // SplitSelect's shape in instance_test.zig.
            .split => sel: {
                const heap = try a.create(Sel);
                heap.* = .init(env.io, &stack_buffer);
                break :sel heap;
            },
        };
        const abandoned = s.storage == .heap_abandoned;
        defer if (s.cleanup == .deferred and !abandoned) sel.cancelDiscard();
        // Declared after the deferred cancel, so it runs before it.
        const previous = env.published_select;
        defer if (s.published) {
            env.published_select = previous;
        };
        if (s.published) env.published_select = .{ .sel = sel, .room = max_added, .storage = switch (s.storage) {
            .stack => .select_stack,
            .heap, .heap_abandoned => .select_heap,
            .split => .select_split,
        } };
        var results: usize = s.cases.len;
        if (s.late_case == .by_case) {
            try startCase(sel, s.start, .adder, addLate, .{ env, sel, s.late.? });
            results += 2;
        }
        for (s.cases) |case| switch (case) {
            .sleep => |p| try startCase(sel, s.start, .sleep, sleepCase, .{ env, p }),
            .activity => |p| try startCase(sel, s.start, .activity, activityCase, .{ env, p }),
            .helper => |h| try startCase(sel, s.start, .helper, runHelper, .{ env, h }),
        };
        if (s.late_case == .by_future) {
            var adder = env.io.async(addLate, .{ env, sel, s.late.? });
            adder.await(env.io);
            results += 1;
        }
        if (abandoned) return runOps(env, rest);
        _ = try sel.await();
        const flow = try runOps(env, rest);
        if (s.published) env.published_select = previous;
        switch (s.take) {
            .one_then_cancel_discard => sel.cancelDiscard(),
            .all => for (1..results) |_| {
                _ = try sel.await();
            },
        }
        // Handler cases may have been taken in place of its own, so some of its own may
        // still run.
        if (s.published) sel.cancelDiscard();
        return flow;
    }

    fn cleanup(env: *Env, c: *const CleanupOp, rest: []const Op) Error!Flow {
        switch (c.*) {
            .lock_uncancelable => |r| {
                const mutex = &env.prims(r.target).mutexes[r.index];
                defer {
                    mutex.lockUncancelable(env.io);
                    mutex.unlock(env.io);
                }
                return runOps(env, rest);
            },
            .protected_event_wait => |r| {
                defer {
                    const old = env.io.swapCancelProtection(.blocked);
                    defer _ = env.io.swapCancelProtection(old);
                    env.prims(r.target).events[r.index].wait(env.io) catch {
                        // cancel protection is blocked; wait completes when set
                    };
                }
                return runOps(env, rest);
            },
            .put_uncancelable => |t| {
                defer env.prims(t).queue.putOneUncancelable(env.io, 0) catch unreachable;
                return runOps(env, rest);
            },
            // An errdefer acting on error.Canceled, written as a catch: Zig 0.17 has no
            // `errdefer |err|`.
            .spawn_on_cancel => |child| return runOps(env, rest) catch |err| {
                if (err == error.Canceled) {
                    var cleaner = env.io.async(runHelper, .{ env, child });
                    cleaner.await(env.io) catch {
                        // best-effort cleanup helper
                    };
                }
                return err;
            },
        }
    }
};
const InterpWf = workflow.Def("EvictionProgram", Interp.run);

// ---------------------------------------------------------------- activations

fn initActivation(a: Allocator) !act_pb.WorkflowActivation {
    const init: act_pb.InitializeWorkflow = .{ .workflow_type = "EvictionProgram", .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    return act;
}

fn oneJob(a: Allocator, job: act_pb.WorkflowActivationJob.variant_union) !act_pb.WorkflowActivation {
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_010 } };
    try act.jobs.append(a, .{ .variant = job });
    return act;
}

fn commandsOf(c: done_pb.WorkflowActivationCompletion) []const cmd_pb.WorkflowCommand {
    return c.status.?.successful.commands.items;
}

// ---------------------------------------------------------------- driver

/// What the run has started and the driver may still answer.
const Pending = union(enum) { timer: u32, activity: struct { seq: u32, cancel_requested: bool } };

const Driven = struct { activations: u32, completed: bool };

/// Runs activations until the run completes, nothing is pending and no signal is left to
/// send, `max_activations`, or (with `k`) k activations.
fn drive(inst: *Instance, program: *const Program, k: ?u32, a: Allocator) !Driven {
    var prng: std.Random.DefaultPrng = .init(program.seed ^ 0x5eed_d71e_e71c_7105);
    const rand = prng.random();
    var pending: std.ArrayList(Pending) = .empty;
    var cancel_sent = false;
    var signals_left: u32 = if (program.handlers.len > 0) max_signals else 0;
    var done: Driven = .{ .activations = 0, .completed = false };
    while (done.activations < max_activations) {
        if (k) |limit| if (done.activations == limit) break;
        var act: act_pb.WorkflowActivation = undefined;
        if (done.activations == 0) {
            act = try initActivation(a);
        } else if (signals_left > 0 and (pending.items.len == 0 or rand.uintLessThan(u32, 4) == 0)) {
            signals_left -= 1;
            const names = [_][]const u8{ "h0", "h1" };
            act = try oneJob(a, .{ .signal_workflow = .{ .signal_name = names[rand.uintLessThan(usize, program.handlers.len)] } });
            if (pending.items.len > 0 and rand.boolean())
                try act.jobs.append(a, .{ .variant = answer(rand, &pending) });
        } else if (pending.items.len == 0) {
            break;
        } else if (!cancel_sent and rand.uintLessThan(u32, if (signals_left < max_signals) 4 else 12) == 0) {
            // More often once a handler may be running: cancel_workflow while a handler's
            // case is pending in a Select the root then leaves is 10i round 4's ordering.
            cancel_sent = true;
            act = try oneJob(a, .{ .cancel_workflow = .{} });
        } else {
            act = try oneJob(a, answer(rand, &pending));
            if (pending.items.len > 0 and rand.uintLessThan(u32, 4) == 0)
                try act.jobs.append(a, .{ .variant = answer(rand, &pending) });
        }
        const completion = try inst.activate(&act, a);
        done.activations += 1;
        if (completion.status == null or completion.status.? != .successful) return error.ActivationFailed;
        for (commandsOf(completion)) |cmd| switch (cmd.variant.?) {
            .start_timer => |t| try pending.append(a, .{ .timer = t.seq }),
            .cancel_timer => |t| for (pending.items, 0..) |p, i| {
                if (p == .timer and p.timer == t.seq) {
                    _ = pending.orderedRemove(i);
                    break;
                }
            },
            .schedule_activity => |s| try pending.append(a, .{ .activity = .{ .seq = s.seq, .cancel_requested = false } }),
            .request_cancel_activity => |r| for (pending.items) |*p| {
                if (p.* == .activity and p.activity.seq == r.seq) p.activity.cancel_requested = true;
            },
            .complete_workflow_execution, .fail_workflow_execution, .cancel_workflow_execution => done.completed = true,
            else => {},
        };
        if (done.completed) break;
    }
    return done;
}

/// Takes one pending timer or activity, drawn from `rand`, and returns the job that answers it.
fn answer(rand: std.Random, pending: *std.ArrayList(Pending)) act_pb.WorkflowActivationJob.variant_union {
    const p = pending.orderedRemove(rand.uintLessThan(usize, pending.items.len));
    switch (p) {
        .timer => |seq| return .{ .fire_timer = .{ .seq = seq } },
        .activity => |act| {
            const failure: proto.temporal.api.failure.v1.Failure = .{ .message = "generated" };
            const draw = if (act.cancel_requested) 3 else rand.uintLessThan(u32, 4);
            const status: proto.coresdk.activity_result.ActivityResolution.status_union = switch (draw) {
                0, 1 => .{ .completed = .{} },
                2 => .{ .failed = .{ .failure = failure } },
                else => .{ .cancelled = .{ .failure = failure } },
            };
            return .{ .resolve_activity = .{ .seq = act.seq, .result = .{ .status = status } } };
        },
    }
}

/// Counts `Instance.destroy`'s leak warning and keeps its `count` field. Allocates nothing.
const Recorder = struct {
    warnings: u32 = 0,
    count_buffer: [24]u8 = undefined,
    count_len: usize = 0,

    fn sink(r: *Recorder) log.Sink {
        return .{ .ptr = r, .vtable = &.{ .log = record } };
    }

    fn record(ptr: ?*anyopaque, _: log.Level, message: []const u8, fields: []const log.Field) void {
        const r: *Recorder = @ptrCast(@alignCast(ptr.?));
        if (!std.mem.eql(u8, message, leak_warning)) return;
        r.warnings += 1;
        for (fields) |f| if (std.mem.eql(u8, f.key, "count")) {
            r.count_len = @min(f.value.len, r.count_buffer.len);
            @memcpy(r.count_buffer[0..r.count_len], f.value[0..r.count_len]);
        };
    }

    fn count(r: *const Recorder) []const u8 {
        return r.count_buffer[0..r.count_len];
    }
};

/// What the cases of the default seeds saw, for the coverage check.
const Seen = struct {
    completed_runs: u32 = 0,
    zero_stuck: u32 = 0,
    nonzero_stuck: u32 = 0,
    handler_runs: u32 = 0,
    /// Cases of programs without a cancel-protected wait where teardown parked a coroutine
    /// waiting for one parked on a gone frame (`WorkflowIo.parkStuck`).
    stuck_unprotected: u32 = 0,
    /// The storage of each published Group and Select a handler really added to.
    added: std.EnumSet(Feature) = .empty,
};
var seen: Seen = .{};

/// The current case, as `eviction_property_test: seed=<n> k=<k|end> strict=<bool>` and a
/// newline. Written before each case; the signal handlers print it.
var case_line: [96]u8 = undefined;
var case_len: usize = 0;

/// Runs `program` for `k` activations (null: to its end), evicts it, and checks the
/// properties. Returns the activations done.
fn runCase(program: *const Program, k: ?u32) !u32 {
    var k_text: [12]u8 = undefined;
    const k_str = if (k) |n| std.fmt.bufPrint(&k_text, "{d}", .{n}) catch unreachable else "end";
    case_len = (std.fmt.bufPrint(&case_line, "eviction_property_test: seed={d} k={s} strict={}\n", .{ program.seed, k_str, strict }) catch unreachable).len;
    current = program;
    fault = null;

    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    var recorder: Recorder = .{};
    const inst = try Instance.create(testing.allocator, InterpWf.registered, .{ .logger = recorder.sink() });
    inst.sched.options.max_pooled_stacks = 0;
    const driven = drive(inst, program, k, scratch.allocator());

    const stuck = inst.teardown();
    const live = inst.sched.live;
    if (comptime @hasField(WorkflowIo, "stuck_parks")) {
        if (inst.wio.stuck_parks > 0 and !program.protected) seen.stuck_unprotected += 1;
    }
    // destroy leaves the stacks of coroutines that did not exit mapped; unmap them after it,
    // so the mappings don't pile up across cases. Nothing points into them once destroy has
    // freed the run, and they are never resumed.
    var stacks: [max_live][]align(std.heap.page_size_min) u8 = undefined;
    var stack_count: usize = 0;
    var too_many = false;
    var it = inst.sched.firstLive();
    while (it) |f| : (it = f.live_next) {
        if (stack_count == stacks.len) {
            too_many = true;
            break;
        }
        stacks[stack_count] = f.stack.memory;
        stack_count += 1;
    }
    inst.destroy();
    for (stacks[0..stack_count]) |s| posix.munmap(s);

    const done = driven catch |err| return failCase(program, err);
    if (fault) |err| return failCase(program, err);
    if (too_many) return failCase(program, error.TooManyLiveCoroutines);
    if (stuck != live) return failCase(program, error.TeardownCountIsNotLiveCount);
    if (strict and !program.protected and stuck != 0) return failCase(program, error.StrictTeardownLeftCoroutines);
    if (stuck == 0) {
        if (recorder.warnings != 0) return failCase(program, error.LeakWarningWithoutLeak);
    } else {
        var expected: [24]u8 = undefined;
        if (recorder.warnings != 1) return failCase(program, error.LeakWarningNotLoggedOnce);
        if (!std.mem.eql(u8, recorder.count(), std.fmt.bufPrint(&expected, "{d}", .{stuck}) catch unreachable))
            return failCase(program, error.LeakWarningCountIsNotStuck);
    }
    if (k == null and done.completed) seen.completed_runs += 1;
    if (stuck == 0) seen.zero_stuck += 1 else seen.nonzero_stuck += 1;
    return done.activations;
}

/// Prints the case line and the program, and returns `err`.
fn failCase(program: *const Program, err: anyerror) anyerror {
    var buffer: [32 * 1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buffer);
    dump(&w, program) catch {
        // fixed buffer full; print the prefix captured so far
    };
    std.debug.print("{s}failed with error.{t}\n{s}", .{ case_line[0..case_len], err, w.buffered() });
    return err;
}

const handled_signals = [_]posix.SIG{ .SEGV, .BUS, .ABRT, .ALRM };
var previous_actions: [handled_signals.len]posix.Sigaction = undefined;

const alarm_message = std.fmt.comptimePrint("still running after {d} s: ", .{alarm_seconds});

fn writeStderr(bytes: []const u8) void {
    _ = std.c.write(2, bytes.ptr, bytes.len);
}

/// Names the case. For a crash, then restores the previous action and returns, so the
/// faulting instruction runs again under std.debug's handler (or libc's abort raises again).
/// For the alarm it only reports, as the test runner's hang report does.
fn onSignal(sig: posix.SIG) callconv(.c) void {
    if (sig == .ALRM) writeStderr(alarm_message);
    writeStderr(case_line[0..case_len]);
    if (sig == .ALRM) return;
    for (handled_signals, &previous_actions) |s, *previous| {
        if (s == sig) posix.sigaction(sig, previous, null);
    }
}

fn installHandlers() void {
    const action: posix.Sigaction = .{ .handler = .{ .handler = onSignal }, .mask = posix.sigemptyset(), .flags = posix.SA.ONSTACK };
    for (handled_signals, &previous_actions) |s, *previous| posix.sigaction(s, &action, previous);
    _ = std.c.alarm(alarm_seconds);
}

fn restoreHandlers() void {
    _ = std.c.alarm(0);
    for (handled_signals, &previous_actions) |s, *previous| posix.sigaction(s, previous, null);
}

// ---------------------------------------------------------------- tests

fn isExcluded(seed: u64) bool {
    for (excluded) |e| if (e.seed == seed) return true;
    return false;
}

test "generated coroutine programs survive eviction at every activation" {
    installHandlers();
    defer restoreHandlers();
    seen = .{};
    if (only) |case| {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const program = try generate(arena.allocator(), case.seed);
        var buffer: [32 * 1024]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buffer);
        dump(&w, &program) catch {};
        std.debug.print("{s}", .{w.buffered()});
        _ = try runCase(&program, case.k);
        return;
    }
    var seed = first_seed;
    while (seed < first_seed + seed_count) : (seed += 1) {
        if (isExcluded(seed)) continue;
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const program = try generate(arena.allocator(), seed);
        const n = try runCase(&program, null);
        var k: u32 = 0;
        while (k <= n) : (k += 1) _ = try runCase(&program, k);
    }
    // Not vacuous: some runs complete, and some evictions leave nothing (and, without strict, some do).
    try testing.expect(seen.completed_runs > 0);
    try testing.expect(seen.zero_stuck > 0);
    if (!strict) try testing.expect(seen.nonzero_stuck > 0);
    // Handlers ran, and added to a published Group and Select of every storage.
    try testing.expect(seen.handler_runs > 0);
    const added: std.EnumSet(Feature) = .initMany(&.{ .group_stack, .group_heap, .select_stack, .select_heap, .select_split });
    try testing.expectEqual(added, seen.added.intersectWith(added));
    // A coroutine awaiting a confined_future's parked child was parked too, where only the
    // strict check would see it left alive.
    if (comptime strict and @hasField(WorkflowIo, "stuck_parks")) try testing.expect(seen.stuck_unprotected > 0);
}

test "the generator is deterministic and its default seeds cover every op" {
    var kinds: std.EnumSet(OpKind) = .empty;
    var cleanups: std.EnumSet(CleanupKind) = .empty;
    var features: std.EnumSet(Feature) = .empty;
    var seed = first_seed;
    while (seed < first_seed + seed_count) : (seed += 1) {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const first = try generate(arena.allocator(), seed);
        const second = try generate(arena.allocator(), seed);
        var first_text: std.Io.Writer.Allocating = .init(testing.allocator);
        defer first_text.deinit();
        var second_text: std.Io.Writer.Allocating = .init(testing.allocator);
        defer second_text.deinit();
        try dump(&first_text.writer, &first);
        try dump(&second_text.writer, &second);
        try testing.expectEqualStrings(first_text.written(), second_text.written());
        try testing.expectEqual(first.protected, second.protected);
        if (!isExcluded(seed)) try testing.expectEqual(try runCase(&first, null), try runCase(&first, null));
        kinds.setUnion(first.kinds);
        cleanups.setUnion(first.cleanups);
        features.setUnion(first.features);
    }
    try testing.expectEqual(std.EnumSet(OpKind).full, kinds);
    try testing.expectEqual(std.EnumSet(CleanupKind).full, cleanups);
    try testing.expectEqual(std.EnumSet(Feature).full, features);
}

/// Whether `ops`, one of the root's own lists, holds a published `split` Select it leaves on
/// error.Canceled (`normal_path`): SplitSelect.workflowOwns' shape in instance_test.zig. A deferred
/// cancelDiscard waits for every case, so only such a Select lets its owner return while a
/// case added by a handler can still write into the buffer on the owner's stack.
fn leavesPublishedSplit(ops: []const Op) bool {
    for (ops) |op| switch (op) {
        .select => |s| if (s.published and s.storage == .split and s.cleanup == .normal_path) return true,
        .mutex => |m| if (leavesPublishedSplit(m.body)) return true,
        else => {},
    };
    return false;
}

/// Whether `ops`, one of a handler's own lists, adds a case to the published Select.
fn addsSelectCase(ops: []const Op) bool {
    for (ops) |op| switch (op) {
        .select_add => return true,
        .mutex => |m| if (addsSelectCase(m.body)) return true,
        else => {},
    };
    return false;
}

test "the default seeds include a root that leaves a published split Select a handler adds a case to" {
    var found = false;
    var seed = first_seed;
    while (seed < first_seed + seed_count and !found) : (seed += 1) {
        if (isExcluded(seed)) continue;
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const program = try generate(arena.allocator(), seed);
        if (!leavesPublishedSplit(program.root.ops)) continue;
        for (program.handlers) |h| {
            if (addsSelectCase(h.ops)) found = true;
        }
    }
    // 10i rounds 3 and 4: without such a seed, the default seeds never reach the shape.
    try testing.expect(found);
}

/// The root's fiber, once the workflow function has returned and its stack is retained.
fn returnedRoot(inst: *Instance) ?*Scheduler.Fiber {
    var it = inst.sched.retained_head;
    while (it) |f| : (it = f.live_next) {
        if (std.mem.eql(u8, f.name, "workflow")) return f;
    }
    return null;
}

/// Whether, for `program` run to its end, the workflow function returned (on cancel_workflow)
/// with no coroutine it started still unfinished, and eviction then ran a coroutine that wrote
/// into the returned function's frame: a case a handler added to a published `split` or
/// `stack` Select the root left. Only `Instance.rootMain` setting `keep_finished` keeps that
/// stack mapped (10i round 4); nothing in the spawn tree does.
fn writesReturnedRootFrame(program: *const Program) !bool {
    current = program;
    fault = null;
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    var recorder: Recorder = .{};
    const inst = try Instance.create(testing.allocator, InterpWf.registered, .{ .logger = recorder.sink() });
    // Pooled, not unmapped, so the root's stack can be compared after teardown released it.
    inst.sched.options.max_pooled_stacks = 1024;
    const driven = drive(inst, program, null, scratch.allocator());
    var wrote = false;
    var before: ?[]u8 = null;
    defer if (before) |b| testing.allocator.free(b);
    var frames: []const u8 = &.{};
    const completed = if (driven) |done| done.completed else |_| false;
    if (completed) if (returnedRoot(inst)) |root| if (root.children == 0) {
        const low = @intFromPtr(root.stack.memory.ptr) + std.heap.pageSize();
        frames = @as([*]const u8, @ptrFromInt(low))[0 .. @intFromPtr(root) - low];
        before = try testing.allocator.dupe(u8, frames);
    };
    _ = inst.teardown();
    if (before) |b| wrote = !std.mem.eql(u8, b, frames);
    var stacks: [max_live][]align(std.heap.page_size_min) u8 = undefined;
    var stack_count: usize = 0;
    var it = inst.sched.firstLive();
    while (it) |f| : (it = f.live_next) {
        if (stack_count == stacks.len) break;
        stacks[stack_count] = f.stack.memory;
        stack_count += 1;
    }
    inst.destroy();
    for (stacks[0..stack_count]) |st| posix.munmap(st);
    return wrote;
}

test "the default seeds include a run where a coroutine the workflow did not start writes into its returned frame" {
    // Needs the scheduler's parent links (bead temporal-sdk-zig-10i); absent at 2b012d5.
    if (comptime !@hasField(Scheduler.Fiber, "children") or !@hasField(Scheduler, "retained_head")) return error.SkipZigTest;
    var found = false;
    var seed = first_seed;
    while (seed < first_seed + seed_count and !found) : (seed += 1) {
        if (isExcluded(seed)) continue;
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const program = try generate(arena.allocator(), seed);
        found = try writesReturnedRootFrame(&program);
    }
    // 10i rounds 3 and 4: without such a run, removing `keep_finished` from
    // `Instance.rootMain` leaves every default seed passing.
    try testing.expect(found);
}

/// Whether, for `program` run to its end, the workflow function returned while a coroutine
/// still waits on a std.Io primitive in its frame: bead temporal-sdk-zig-r2m's shape (a
/// handler blocked on the shared set on the root's stack once the root skipped the join).
fn waitsInReturnedRootFrame(program: *const Program) !bool {
    current = program;
    fault = null;
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    var recorder: Recorder = .{};
    const inst = try Instance.create(testing.allocator, InterpWf.registered, .{ .logger = recorder.sink() });
    inst.sched.options.max_pooled_stacks = 1024;
    const driven = drive(inst, program, null, scratch.allocator());
    var waits = false;
    const completed = if (driven) |done| done.completed else |_| false;
    if (completed) if (returnedRoot(inst)) |root| {
        const low = @intFromPtr(root.stack.memory.ptr);
        const high = low + root.stack.memory.len;
        var it = inst.sched.firstLive();
        while (it) |f| : (it = f.live_next) {
            const task: *WorkflowIo.Task = @ptrCast(@alignCast(f.user orelse continue));
            const wait = task.waiting_on orelse continue;
            const ptr = @intFromPtr(wait.futex_ptr orelse continue);
            if (ptr >= low and ptr < high) waits = true;
        }
    };
    _ = inst.teardown();
    var stacks: [max_live][]align(std.heap.page_size_min) u8 = undefined;
    var stack_count: usize = 0;
    var it = inst.sched.firstLive();
    while (it) |f| : (it = f.live_next) {
        if (stack_count == stacks.len) break;
        stacks[stack_count] = f.stack.memory;
        stack_count += 1;
    }
    inst.destroy();
    for (stacks[0..stack_count]) |st| posix.munmap(st);
    return waits;
}

test "the default seeds include a run where a handler waits on a primitive in the returned workflow's frame" {
    // Needs the scheduler's retained stacks (bead temporal-sdk-zig-10i); absent at 2b012d5.
    if (comptime !@hasField(Scheduler, "retained_head") or !@hasField(WorkflowIo.Task, "waiting_on")) return error.SkipZigTest;
    var found = false;
    var seed = first_seed;
    while (seed < first_seed + seed_count and !found) : (seed += 1) {
        if (isExcluded(seed)) continue;
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const program = try generate(arena.allocator(), seed);
        if (program.shared != .root_stack or program.handlers.len == 0) continue;
        found = try waitsInReturnedRootFrame(&program);
    }
    // Bead temporal-sdk-zig-r2m closed as a fixed defect (#589), so root-stack programs may
    // skip the handler join (`Program.join`); without such a run, the default seeds never
    // reach r2m's shape and a regression of its fix passes.
    try testing.expect(found);
}

// Non-default seeds whose confined handler leads with a `future` and then, while the child
// waits, runs on (`Interp.future` runs the rest of the list before its await) into a wait of
// its own on the shared set. That wait reads the root's frame after the root returned and
// after the SDK code that ran on that stack once `Interp.run` returned had overwritten what
// `Prims.spoil` wrote: with the SDK unchanged, `Event.wait` panics with "switch on corrupt
// value" (seed 15837 in Debug and ReleaseSafe, the others in ReleaseSafe, aarch64-macos).
// A generator change that reshuffles confined programs can move such a seed into the
// default range, where it would read as an SDK bug.
test "a confined handler that waits on the shared set after its future lead survives eviction" {
    installHandlers();
    defer restoreHandlers();
    seen = .{};
    for ([_]u64{ 15837, 2921, 11708, 13737, 14122 }) |seed| {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const program = try generate(arena.allocator(), seed);
        const n = try runCase(&program, null);
        var k: u32 = 0;
        while (k <= n) : (k += 1) _ = try runCase(&program, k);
    }
}
