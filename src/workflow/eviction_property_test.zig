//! Eviction of generated workflow coroutine programs at every activation.
//!
//! Each seed of a fixed list generates a program: a tree of coroutines (the root and helpers
//! up to `max_depth` below it), each running a short list of ops drawn from timers,
//! activities, `io.async` and `io.concurrent` futures, `std.Io.Select` and `std.Io.Group`
//! scopes, workflow mutexes, events and a condition, defers and errdefers that take a mutex,
//! wait on an event with cancel protection or start a cleanup coroutine on error.Canceled,
//! and early returns. Every program is valid workflow code: a Future, a stack Select and a
//! Group are awaited or canceled before their frame ends on every path that is not an
//! error.Canceled return. A stack Select is left on that return only by the root, and only
//! where nothing that can block runs on the way out, as TimerRace in Instance.zig does: a
//! helper that leaves one returns while the program goes on, and its cases would then write
//! into a freed stack without any eviction. What a program can leave behind is what such code
//! leaves when its run is evicted mid-wait.
//!
//! One workflow, `EvictionProgram`, interprets the program, driven through `Instance`'s pub
//! API: the driver answers the timers and activities the run starts in an order drawn from
//! the seed, and sometimes cancels the workflow. For each program it runs the whole run
//! without eviction (k=end), then evicts after k activations for every k from 0 to the full
//! run's count, and checks in each case:
//!
//! 1. every activation succeeds, and nothing crashes;
//! 2. `Instance.teardown` returns, and its result equals the scheduler's live count after it;
//! 3. with `strict` on, teardown returns 0 for a program without a cancel-protected wait
//!    (`Program.protected` false);
//! 4. `Instance.destroy` logs the "did not exit on eviction" warning exactly when that count
//!    is nonzero, with that count.
//!
//! `strict` is the property bead 4u1o needs. It is off on main, which cancels only the root
//! and handler coroutines on eviction, by design, so helpers blocked in a wait stay alive and
//! are reported. The stack pool is set to 0 (`max_pooled_stacks`), so every finished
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

const testing = std.testing;
const posix = std.posix;
const Allocator = std.mem.Allocator;
const act_pb = proto.coresdk.workflow_activation;
const cmd_pb = proto.coresdk.workflow_commands;
const done_pb = proto.coresdk.workflow_completion;

// ---------------------------------------------------------------- constants

/// The stricter property bead 4u1o needs: teardown returns 0 for every program whose
/// `protected` is false. Off on main, which cancels only the root and handler coroutines.
const strict = false;

/// Rerun one case: set to `.{ .seed = <seed>, .k = <k> }`, run
/// `zig build test -Dtest-filter=eviction_property_test`, and set back to null before committing.
const only: ?Case = null;
const Case = struct { seed: u64, k: u32 };

/// Seeds are first_seed .. first_seed + seed_count - 1, minus `excluded`.
const first_seed: u64 = 1;
const seed_count: u64 = 256;
/// Seeds that crash main, each with the bug bead that tracks it. Empty unless the test finds one.
const Excluded = struct { seed: u64, bead: []const u8 };
const excluded = [_]Excluded{
    .{ .seed = 32, .bead = root_select_left },
    .{ .seed = 42, .bead = root_select_left },
    .{ .seed = 71, .bead = root_select_left },
    .{ .seed = 84, .bead = root_select_left },
    .{ .seed = 105, .bead = root_select_left },
    .{ .seed = 112, .bead = root_select_left },
    .{ .seed = 128, .bead = root_select_left },
    .{ .seed = 132, .bead = root_select_left },
    .{ .seed = 138, .bead = root_select_left },
    .{ .seed = 155, .bead = root_select_left },
};
/// Main's teardown cancels the root, which returns from a canceled `select.await()` (as
/// TimerRace does) and frees its stack, then wakes every activity waiter: an activity case of
/// that Select ends and puts its result into the freed stack (SEGV with the pool at 0). The
/// same holds for a case left by a workflow that was canceled before the eviction.
const root_select_left = "temporal-sdk-zig-10i";

const max_depth = 3; // helpers below the root
const max_ops = 5; // ops per coroutine
const max_coroutines = 24; // per program; the generator stops adding helpers at this
const max_activations = 24; // the driver stops answering after this many
const alarm_seconds = 60; // see the signal handlers

/// The warning `Instance.destroy` logs for coroutines that did not exit (Instance.zig).
const leak_warning = "workflow coroutines did not exit on eviction (blocked with cancel protection on?); leaking their stacks";

// ---------------------------------------------------------------- program model

const OnCancel = enum { propagate, swallow };
const Start = enum { async, concurrent };
const Cleanup = enum { deferred, normal_path };
const End = enum { await, cancel };

const Program = struct {
    root: *const Coroutine,
    protected: bool,
    seed: u64,
    /// The op and cleanup kinds the program holds, for the coverage check.
    kinds: std.EnumSet(OpKind),
    cleanups: std.EnumSet(CleanupKind),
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
    storage: enum { stack, heap, heap_abandoned },
    cleanup: Cleanup,
    late_case: enum { none, by_future, by_case },
    /// The coroutine of the late case; set exactly when `late_case` isn't `none`.
    late: ?*const Coroutine,
};
const GroupOp = struct { start: Start, members: []const *const Coroutine, end: End, cleanup: Cleanup };
const MutexOp = struct { index: u1, body: []const Op };
const EventWait = struct { index: u1, on_cancel: OnCancel };
const EventSet = struct { index: u1 };
const ConditionWait = struct { on_cancel: OnCancel };
const CleanupOp = union(enum) { lock_uncancelable: u1, protected_event_wait: u1, spawn_on_cancel: *const Coroutine };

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
    condition_signal,
    cleanup: CleanupOp,
    return_early,
};
const OpKind = std.meta.Tag(Op);
const CleanupKind = std.meta.Tag(CleanupOp);

fn generate(arena: Allocator, seed: u64) error{OutOfMemory}!Program {
    var prng: std.Random.DefaultPrng = .init(seed);
    var g: Gen = .{ .arena = arena, .rand = prng.random() };
    const root = try g.coroutine(0);
    return .{ .root = root, .protected = g.protected, .seed = seed, .kinds = g.kinds, .cleanups = g.cleanups };
}

const Gen = struct {
    arena: Allocator,
    rand: std.Random,
    /// Coroutines the program can start, the root included: each helper, each Select case,
    /// and each coroutine that adds a late case.
    coroutines: u32 = 1,
    protected: bool = false,
    kinds: std.EnumSet(OpKind) = .empty,
    cleanups: std.EnumSet(CleanupKind) = .empty,

    const weights = [_]struct { OpKind, u32 }{
        .{ .sleep, 4 },          .{ .activity, 3 },         .{ .future, 3 },     .{ .select, 5 },
        .{ .group, 2 },          .{ .mutex, 2 },            .{ .event_wait, 2 }, .{ .event_set, 2 },
        .{ .condition_wait, 1 }, .{ .condition_signal, 1 }, .{ .cleanup, 3 },    .{ .return_early, 1 },
    };

    fn reserve(g: *Gen, n: u32) bool {
        if (g.coroutines + n > max_coroutines) return false;
        g.coroutines += n;
        return true;
    }

    fn coroutine(g: *Gen, depth: u32) error{OutOfMemory}!*const Coroutine {
        const co = try g.arena.create(Coroutine);
        co.* = .{ .ops = try g.opList(.{ .depth = depth }, 1 + g.rand.uintLessThan(u32, max_ops)) };
        return co;
    }

    /// A helper one level below `depth`, or null when that is too deep or over budget.
    fn helper(g: *Gen, depth: u32) error{OutOfMemory}!?*const Coroutine {
        if (depth >= max_depth or !g.reserve(1)) return null;
        return try g.coroutine(depth + 1);
    }

    /// Where an op list runs.
    const Scope = struct {
        /// Helpers below the root of the coroutine running the list.
        depth: u32,
        /// The mutex the enclosing `mutex` op holds while the list runs.
        held: ?u1 = null,
        /// Whether an error.Canceled return from the list goes through code that can block
        /// (a deferred cancel, or a `cleanup`) before the coroutine returns.
        blocking: bool = false,
    };

    fn opList(g: *Gen, scope: Scope, n: u32) error{OutOfMemory}![]const Op {
        const list = try g.arena.alloc(Op, n);
        var inner = scope;
        for (list) |*o| {
            o.* = try g.op(inner);
            // Each scoped op covers the rest of the list.
            switch (o.*) {
                .future => |f| inner.blocking = inner.blocking or f.cleanup == .deferred,
                .group => |gr| inner.blocking = inner.blocking or gr.cleanup == .deferred,
                .select => |sel| inner.blocking = inner.blocking or (sel.cleanup == .deferred and sel.storage != .heap_abandoned),
                .cleanup => inner.blocking = true,
                else => {},
            }
        }
        return list;
    }

    fn op(g: *Gen, scope: Scope) error{OutOfMemory}!Op {
        var total: u32 = 0;
        for (weights) |w| total += w[1];
        var pick = g.rand.uintLessThan(u32, total);
        const kind = for (weights) |w| {
            if (pick < w[1]) break w[0];
            pick -= w[1];
        } else unreachable;
        const result = try g.build(kind, scope) orelse Op{ .sleep = g.sleep() };
        g.kinds.insert(std.meta.activeTag(result));
        return result;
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

    /// The op of `kind`, or null when it can't be built here (too deep, over budget, or a
    /// mutex inside a mutex body).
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
                return .{ .group = .{ .start = s, .members = members.items, .end = g.end(), .cleanup = g.cleanupKind() } };
            },
            .mutex => {
                if (held != null) return null;
                const i = g.index();
                var body_scope = scope;
                body_scope.held = i;
                return .{ .mutex = .{ .index = i, .body = try g.opList(body_scope, 1 + g.rand.uintLessThan(u32, 2)) } };
            },
            .event_wait => return .{ .event_wait = .{ .index = g.index(), .on_cancel = g.onCancel() } },
            .event_set => return .{ .event_set = .{ .index = g.index() } },
            .condition_wait => return .{ .condition_wait = .{ .on_cancel = g.onCancel() } },
            .condition_signal => return .condition_signal,
            .cleanup => {
                const c: CleanupOp = switch (g.rand.uintLessThan(u32, 3)) {
                    // Not the mutex this coroutine holds: that would wait on itself.
                    0 => .{ .lock_uncancelable = if (held) |h| ~h else g.index() },
                    1 => .{ .protected_event_wait = g.index() },
                    else => .{ .spawn_on_cancel = try g.helper(depth) orelse return null },
                };
                switch (c) {
                    .lock_uncancelable, .protected_event_wait => g.protected = true,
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
        const n = 1 + g.rand.uintLessThan(u32, 3);
        var cases: std.ArrayList(SelectCase) = .empty;
        for (0..n) |_| {
            const case: SelectCase = switch (g.rand.uintLessThan(u32, 3)) {
                0 => .{ .sleep = g.sleep() },
                1 => .{ .activity = .{ .on_cancel = g.onCancel() } },
                else => if (try g.helper(depth)) |h| .{ .helper = h } else .{ .sleep = g.sleep() },
            };
            if (case != .helper and !g.reserve(1)) break;
            try cases.append(g.arena, case);
        }
        if (cases.items.len == 0) return null;
        const take: @FieldType(SelectOp, "take") = if (g.rand.boolean()) .one_then_cancel_discard else .all;
        const storage: @FieldType(SelectOp, "storage") = switch (g.rand.uintLessThan(u32, 4)) {
            0 => .heap,
            1 => .heap_abandoned,
            else => .stack,
        };
        // A Select a canceled wait leaves behind must be the root's own, returned from at once
        // as TimerRace does: only the workflow's cancellation or eviction cancels the root, and
        // the run ends with it. A helper a parent cancels returns while the program goes on, and
        // a blocking cleanup on the way out runs while the stack holding the Select is reused,
        // so either way its cases would write into freed or reused stack memory.
        const cleanup: Cleanup = if (storage == .stack and (depth > 0 or scope.blocking)) .deferred else g.cleanupKind();
        var late_case: @FieldType(SelectOp, "late_case") = switch (g.rand.uintLessThan(u32, 4)) {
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
        return .{ .select = .{ .start = s, .cases = cases.items, .take = take, .storage = storage, .cleanup = cleanup, .late_case = late_case, .late = late } };
    }
};

/// Writes `program` as an indented tree, one op per line.
fn dump(w: *std.Io.Writer, program: *const Program) std.Io.Writer.Error!void {
    try w.print("program seed={d} protected={}\n", .{ program.seed, program.protected });
    try dumpOps(w, program.root.ops, 1);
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
                try w.print("select {t} take={t} storage={t} cleanup={t} late={t}\n", .{ s.start, s.take, s.storage, s.cleanup, s.late_case });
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
                try w.print("group {t} end={t} cleanup={t}\n", .{ g.start, g.end, g.cleanup });
                for (g.members) |m| {
                    try w.splatByteAll(' ', indent * 2 + 2);
                    try w.writeAll("member\n");
                    try dumpOps(w, m.ops, indent + 2);
                }
            },
            .mutex => |m| {
                try w.print("mutex {d}\n", .{m.index});
                try dumpOps(w, m.body, indent + 1);
            },
            .event_wait => |e| try w.print("event_wait {d} {t}\n", .{ e.index, e.on_cancel }),
            .event_set => |e| try w.print("event_set {d}\n", .{e.index}),
            .condition_wait => |c| try w.print("condition_wait {t}\n", .{c.on_cancel}),
            .condition_signal => try w.writeAll("condition_signal\n"),
            .cleanup => |c| switch (c) {
                .lock_uncancelable => |i| try w.print("cleanup lock_uncancelable {d}\n", .{i}),
                .protected_event_wait => |i| try w.print("cleanup protected_event_wait {d}\n", .{i}),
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
var current: *const Program = undefined;
/// An error the interpreter could not pass on as a workflow result (from a helper, or a start
/// the run refused); `runCase` fails the case with it.
var fault: ?anyerror = null;

const Interp = struct {
    const Error = error{ Canceled, OutOfMemory, ConcurrencyUnavailable };
    /// Whether a coroutine's op list ran to its end or returned early.
    const Flow = enum { next, returned };

    const Env = struct {
        ctx: *workflow.Context,
        io: std.Io,
        mutexes: [2]std.Io.Mutex = .{ .init, .init },
        events: [2]std.Io.Event = .{ .unset, .unset },
        cond_mutex: std.Io.Mutex = .init,
        condition: std.Io.Condition = .init,
    };

    const SelectResult = union(enum) {
        sleep: std.Io.Cancelable!void,
        activity: std.Io.Cancelable!void,
        helper: std.Io.Cancelable!void,
        adder: void,
        late: std.Io.Cancelable!void,
    };
    const Sel = std.Io.Select(SelectResult);
    /// Room for every result: three cases, the case that adds the late one, and the late one.
    const select_capacity = 5;

    fn run(ctx: *workflow.Context) ![]const u8 {
        const env = try ctx.allocator().create(Env);
        env.* = .{ .ctx = ctx, .io = ctx.io() };
        _ = runOps(env, current.root.ops) catch |err| {
            if (err != error.Canceled) fault = err;
            return err;
        };
        return "done";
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
                    try env.mutexes[m.index].lock(env.io);
                    defer env.mutexes[m.index].unlock(env.io);
                    if (try runOps(env, m.body) == .returned) return .returned;
                },
                .event_wait => |e| env.events[e.index].wait(env.io) catch try passOn(e.on_cancel),
                .event_set => |e| env.events[e.index].set(env.io),
                .condition_wait => |c| condition: {
                    env.cond_mutex.lock(env.io) catch {
                        try passOn(c.on_cancel);
                        break :condition;
                    };
                    defer env.cond_mutex.unlock(env.io);
                    env.condition.wait(env.io, &env.cond_mutex) catch try passOn(c.on_cancel);
                },
                .condition_signal => {
                    try env.cond_mutex.lock(env.io);
                    defer env.cond_mutex.unlock(env.io);
                    env.condition.signal(env.io);
                },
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

    fn future(env: *Env, f: *const FutureOp, rest: []const Op) Error!Flow {
        var fut = switch (f.start) {
            .async => env.io.async(runHelper, .{ env, f.child }),
            .concurrent => try env.io.concurrent(runHelper, .{ env, f.child }),
        };
        defer if (f.cleanup == .deferred) fut.cancel(env.io) catch {};
        const flow = try runOps(env, rest);
        switch (f.end) {
            .await => fut.await(env.io) catch {},
            .cancel => fut.cancel(env.io) catch {},
        }
        return flow;
    }

    fn group(env: *Env, g: *const GroupOp, rest: []const Op) Error!Flow {
        var grp: std.Io.Group = .init;
        defer if (g.cleanup == .deferred) grp.cancel(env.io);
        for (g.members) |m| switch (g.start) {
            .async => grp.async(env.io, runHelper, .{ env, m }),
            .concurrent => try grp.concurrent(env.io, runHelper, .{ env, m }),
        };
        const flow = try runOps(env, rest);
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
        const sel: *Sel = switch (s.storage) {
            .stack => sel: {
                stack_select = .init(env.io, &stack_buffer);
                break :sel &stack_select;
            },
            .heap, .heap_abandoned => sel: {
                const a = env.ctx.allocator();
                const heap = try a.create(Sel);
                heap.* = .init(env.io, try a.alloc(SelectResult, select_capacity));
                break :sel heap;
            },
        };
        const abandoned = s.storage == .heap_abandoned;
        defer if (s.cleanup == .deferred and !abandoned) sel.cancelDiscard();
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
        switch (s.take) {
            .one_then_cancel_discard => sel.cancelDiscard(),
            .all => for (1..results) |_| {
                _ = try sel.await();
            },
        }
        return flow;
    }

    fn cleanup(env: *Env, c: *const CleanupOp, rest: []const Op) Error!Flow {
        switch (c.*) {
            .lock_uncancelable => |i| {
                defer {
                    env.mutexes[i].lockUncancelable(env.io);
                    env.mutexes[i].unlock(env.io);
                }
                return runOps(env, rest);
            },
            .protected_event_wait => |i| {
                defer {
                    const old = env.io.swapCancelProtection(.blocked);
                    defer _ = env.io.swapCancelProtection(old);
                    env.events[i].wait(env.io) catch {};
                }
                return runOps(env, rest);
            },
            // An errdefer acting on error.Canceled, written as a catch: Zig 0.17 has no
            // `errdefer |err|`.
            .spawn_on_cancel => |child| return runOps(env, rest) catch |err| {
                if (err == error.Canceled) {
                    var cleaner = env.io.async(runHelper, .{ env, child });
                    cleaner.await(env.io) catch {};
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

/// Runs activations until the run completes, nothing is pending, `max_activations`, or (with
/// `k`) k activations.
fn drive(inst: *Instance, seed: u64, k: ?u32, a: Allocator) !Driven {
    var prng: std.Random.DefaultPrng = .init(seed ^ 0x5eed_d71e_e71c_7105);
    const rand = prng.random();
    var pending: std.ArrayList(Pending) = .empty;
    var cancel_sent = false;
    var done: Driven = .{ .activations = 0, .completed = false };
    while (done.activations < max_activations) {
        if (k) |limit| if (done.activations == limit) break;
        var act: act_pb.WorkflowActivation = undefined;
        if (done.activations == 0) {
            act = try initActivation(a);
        } else if (pending.items.len == 0) {
            break;
        } else if (!cancel_sent and rand.uintLessThan(u32, 12) == 0) {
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
const Seen = struct { completed_runs: u32 = 0, zero_stuck: u32 = 0, nonzero_stuck: u32 = 0 };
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
    const driven = drive(inst, program.seed, k, scratch.allocator());

    const stuck = inst.teardown();
    const live = inst.sched.live;
    // destroy leaves the stacks of coroutines that did not exit mapped; unmap them after it,
    // so the mappings don't pile up across cases. Nothing points into them once destroy has
    // freed the run, and they are never resumed.
    var stacks: [max_coroutines][]align(std.heap.page_size_min) u8 = undefined;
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
    var buffer: [16 * 1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buffer);
    dump(&w, program) catch {};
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
        var buffer: [16 * 1024]u8 = undefined;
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
    // Not vacuous: some runs complete, and some evictions leave nothing and some (on main) do.
    try testing.expect(seen.completed_runs > 0);
    try testing.expect(seen.zero_stuck > 0);
    if (!strict) try testing.expect(seen.nonzero_stuck > 0);
}

test "the generator is deterministic and its default seeds cover every op" {
    var kinds: std.EnumSet(OpKind) = .empty;
    var cleanups: std.EnumSet(CleanupKind) = .empty;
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
    }
    try testing.expectEqual(std.EnumSet(OpKind).full, kinds);
    try testing.expectEqual(std.EnumSet(CleanupKind).full, cleanups);
}
