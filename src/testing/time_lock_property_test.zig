//! The time-skipping environment's `TimeLock` driven by generated programs against a fake
//! server.
//!
//! Each seed of a fixed list generates a program: up to `max_steps` steps drawn at random,
//! over up to `max_runs` workflow runs and up to `max_awaits` awaits in progress at once. A
//! step begins an await (`beginAwait`, pinned to its run or following the run's workflow), has
//! a run's worker send a completion (`beforeCompletion`) that leaves the run open (it goes on
//! to a timer) or closes it (completed, failed, canceled or continued as new), has the server
//! accept or turn down a closing completion, fires a run's timer while time skips, queries a
//! closed run (a successful replay calls no hook; a failed one calls `beforeCompletion` with a
//! completion that leaves it open), or ends an await (`endAwait`) after reading its closed
//! target, or because it was canceled or failed. After the random steps a drain wakes,
//! completes and reads every await still in progress, so every program ends with none.
//!
//! The fake server counts locks the way the test server does: it starts at 1 (the
//! environment's share while no await is open), and it rejects an unlock at 0. It answers
//! Describe from the run's state: RUNNING until the run is closed, then the closing command's
//! status. Every TimeLock call, with its RPC, is atomic under the lock's mutex, so one
//! sequential interleaving of the calls covers awaits that overlap on several tasks.
//!
//! A model, written from `WorkflowEnvironment.getResult`'s contract and not from TimeLock's
//! code, says of each await in progress whether it is open, settled by the worker's closing
//! completion of a run (`hook`), or read with time locked because the server reported its
//! target closed when it began (`server`). After every step the test checks:
//!
//! 1. the fake never saw an unlock at 0, and the lock is not lost;
//! 2. the fake's count is 1 exactly while `TimeLock.open` is 0;
//! 3. `TimeLock.open` is the number of awaits the model has open, and with no await in
//!    progress the lock's list of awaits is empty;
//! 4. time skips (the count is 0) whenever an await in progress waits on a run that sits on
//!    a timer, so every await can return.
//!
//! At the end no await is in progress, `open` is 0 and the count is back at 1.
//!
//! A failing seed prints `time_lock_property_test: seed=<n> step=<i> failed with
//! error.<Name>` and every step so far, with the fake's count and `open` after each. Passing
//! runs print nothing.
//!
//! To rerun one seed, set `only` to it, run
//! `zig build test -Dtest-filter=time_lock_property_test`, adding `-Doptimize=ReleaseSafe`
//! for the other mode, and set `only` back to null before committing.
//!
//! A default seed that fails on main is not fixed here: it goes in `excluded` with the bug
//! bead that tracks it.

const std = @import("std");
const TimeLock = @import("TimeLock.zig");

const testing = std.testing;
const Command = @FieldType(TimeLock.Closing, "command");

// ---------------------------------------------------------------- constants

/// Rerun one seed: set to it, run `zig build test -Dtest-filter=time_lock_property_test`, and
/// set back to null before committing.
const only: ?u64 = null;

/// Seeds are first_seed .. first_seed + seed_count - 1, minus `excluded`.
const first_seed: u64 = 1;
const seed_count: u64 = 256;
/// Seeds that fail main, each with the bug bead that tracks it. Empty unless the test finds one.
const Excluded = struct { seed: u64, bead: []const u8 };
const excluded = [_]Excluded{};

const max_awaits = 3; // in progress at once
const max_runs = 3; // per program, continue-as-new successors included
const max_steps = 24; // random steps, before the drain

/// Upper bound of a program's recorded steps: the random ones, and the drain's (per await,
/// at most a timer, a completion and its accept per run, then the read).
const max_recorded = max_steps + max_awaits * (3 * max_runs + 1);

const run_ids = [max_runs][]const u8{ "run-1", "run-2", "run-3" };
const workflow_ids = [max_runs][]const u8{ "wf-1", "wf-2", "wf-3" };

// ---------------------------------------------------------------- steps and programs

const Why = enum { read, canceled, failed };

const Step = union(enum) {
    begin_await: struct { await: u8, run: u8, follow: bool },
    /// `closing` null: a completion that leaves the run open, on to a timer.
    complete: struct { run: u8, closing: ?Command },
    accept: struct { run: u8 },
    turn_down: struct { run: u8 },
    timer_fires: struct { run: u8 },
    query_closed: struct { run: u8, replay_failed: bool },
    end_await: struct { await: u8, why: Why },
};

/// A step as run, with the fake's count and `TimeLock.open` after it.
const Recorded = struct { step: Step, drain: bool, count: u32, open: usize };

const Program = struct {
    seed: u64,
    steps: [max_recorded]Recorded = undefined,
    len: usize = 0,

    fn record(p: *Program, step: Step, drain: bool) void {
        p.steps[p.len] = .{ .step = step, .drain = drain, .count = 0, .open = 0 };
        p.len += 1;
    }
};

// ---------------------------------------------------------------- fake server

const RunState = union(enum) { task, timer, close_sent: Command, closed: Command };
const LastHook = union(enum) { none, non_closing, closing: Command };

const Run = struct {
    workflow: u8,
    state: RunState = .task,
    last_hook: LastHook = .none,
    /// The server turned down this run's last closing completion, and the run has not sent
    /// another completion since.
    turned_down: bool = false,
};

const Fake = struct {
    /// The server's lock count.
    count: u32 = 1,
    unlock_at_zero: bool = false,
    runs: [max_runs]Run = undefined,
    run_count: u8 = 0,

    const vtable: TimeLock.Host.VTable = .{ .lock = lock, .unlock = unlock, .describe = describe };

    fn lock(ptr: *anyopaque) TimeLock.CallError!void {
        const f: *Fake = @ptrCast(@alignCast(ptr));
        f.count += 1;
    }

    fn unlock(ptr: *anyopaque) TimeLock.CallError!void {
        const f: *Fake = @ptrCast(@alignCast(ptr));
        if (f.count == 0) {
            f.unlock_at_zero = true;
            return error.RpcFailed;
        }
        f.count -= 1;
    }

    fn describe(ptr: *anyopaque, workflow_id: []const u8, run_id: []const u8) ?TimeLock.Status {
        const f: *Fake = @ptrCast(@alignCast(ptr));
        const r = f.runIndex(run_id) orelse return null;
        if (!std.mem.eql(u8, workflow_ids[f.runs[r].workflow], workflow_id)) return null;
        return switch (f.runs[r].state) {
            .task, .timer, .close_sent => .WORKFLOW_EXECUTION_STATUS_RUNNING,
            .closed => |c| switch (c) {
                .completed => .WORKFLOW_EXECUTION_STATUS_COMPLETED,
                .failed => .WORKFLOW_EXECUTION_STATUS_FAILED,
                .canceled => .WORKFLOW_EXECUTION_STATUS_CANCELED,
                .continued_as_new => .WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
            },
        };
    }

    fn runIndex(f: *const Fake, run_id: []const u8) ?u8 {
        for (run_ids[0..f.run_count], 0..) |id, i| if (std.mem.eql(u8, id, run_id)) return @intCast(i);
        return null;
    }

    fn addRun(f: *Fake, workflow: u8) void {
        f.runs[f.run_count] = .{ .workflow = workflow };
        f.run_count += 1;
    }

    /// The latest run of `workflow`'s chain.
    fn current(f: *const Fake, workflow: u8) u8 {
        var last: u8 = 0;
        for (f.runs[0..f.run_count], 0..) |r, i| if (r.workflow == workflow) {
            last = @intCast(i);
        };
        return last;
    }

    /// Whether a new continue-as-new may be sent: one more run fits beside the runs and the
    /// continue-as-new completions the server may still accept.
    fn canContinue(f: *const Fake) bool {
        var pending: u8 = 0;
        for (f.runs[0..f.run_count]) |r| switch (r.state) {
            .close_sent => |c| if (c == .continued_as_new) {
                pending += 1;
            },
            else => {},
        };
        return f.run_count + pending < max_runs;
    }
};

// ---------------------------------------------------------------- model

/// What an await in progress waits on, by `getResult`'s contract: `none` while it is open,
/// `hook` once the worker sent run `hook`'s closing completion that ends what it waits for,
/// `server` when the server reported its target closed as it began.
const Settled = union(enum) { none, hook: u8, server };

const Slot = struct {
    active: bool = false,
    a: TimeLock.Await = .{ .workflow_id = "", .run_id = null },
    /// The run the await began at.
    run: u8 = 0,
    follow: bool = false,
    settled: Settled = .none,
};

/// Whether a closing `command` of run `r` ends what `s` waits for: any close of its pinned
/// run, or a close of its workflow that isn't a continue-as-new (closings here never have a
/// cron schedule or a retry policy).
fn ends(f: *const Fake, s: *const Slot, r: u8, command: Command) bool {
    if (!s.follow) return r == s.run;
    return f.runs[r].workflow == f.runs[s.run].workflow and command != .continued_as_new;
}

/// The run `s` waits on now: its pinned run, or its workflow's latest run.
fn target(f: *const Fake, s: *const Slot) u8 {
    return if (s.follow) f.current(f.runs[s.run].workflow) else s.run;
}

fn targetClosed(f: *const Fake, s: *const Slot) bool {
    return f.runs[target(f, s)].state == .closed;
}

// ---------------------------------------------------------------- generator and driver

const Seen = struct {
    /// A turned-down close, then a completion that leaves the run open, with an await in progress.
    turned_down_then_open: u32 = 0,
    /// A turned-down close, then a continue-as-new, with a followed await in progress.
    turned_down_then_continued: u32 = 0,
    begin_settled: u32 = 0,
    begin_locked_read: u32 = 0,
    /// A failed-replay query of a closed run with a settled await in progress.
    failed_replay_settled: u32 = 0,
    overlapping: u32 = 0,
    /// An await canceled or failed while its target was open.
    ended_open: u32 = 0,
};
var seen: Seen = .{};

const Driver = struct {
    tl: TimeLock = .{},
    fake: Fake = .{},
    lost: bool = false,
    slots: [max_awaits]Slot = @splat(.{}),
    program: Program,

    fn host(d: *Driver) TimeLock.Host {
        return .{ .gpa = testing.allocator, .io = testing.io, .lost = &d.lost, .ptr = &d.fake, .vtable = &Fake.vtable };
    }

    fn activeCount(d: *const Driver) usize {
        var n: usize = 0;
        for (d.slots) |s| n += @intFromBool(s.active);
        return n;
    }

    /// Runs `step` on the lock, the fake and the model, records it, then checks.
    fn run(d: *Driver, step: Step, in_drain: bool) !void {
        d.program.record(step, in_drain);
        try d.apply(step);
        const last = &d.program.steps[d.program.len - 1];
        last.count = d.fake.count;
        last.open = d.tl.open;
        try d.check();
    }

    fn apply(d: *Driver, step: Step) !void {
        const f = &d.fake;
        switch (step) {
            .begin_await => |b| {
                const s = &d.slots[b.await];
                const r = &f.runs[b.run];
                s.* = .{ .active = true, .run = b.run, .follow = b.follow };
                s.a = .{ .workflow_id = workflow_ids[r.workflow], .run_id = if (b.follow) null else run_ids[b.run] };
                // The model, from the fake before the call.
                s.settled = .none;
                if (f.count == 1) {
                    const by_hook = switch (r.last_hook) {
                        .closing => |c| ends(f, s, b.run, c),
                        else => false,
                    };
                    const final = switch (r.state) {
                        .closed => |c| !b.follow or c == .canceled,
                        else => false,
                    };
                    if (by_hook) {
                        s.settled = .{ .hook = b.run };
                        seen.begin_settled += 1;
                    } else if (final) {
                        s.settled = .server;
                        seen.begin_locked_read += 1;
                    }
                }
                d.tl.beginAwait(d.host(), &s.a, run_ids[b.run]) catch |err| {
                    s.active = false;
                    return err;
                };
                if (d.activeCount() >= 2) seen.overlapping += 1;
            },
            .complete => |c| {
                const r = &f.runs[c.run];
                if (r.turned_down and d.activeCount() > 0) {
                    if (c.closing == null) seen.turned_down_then_open += 1;
                    if (c.closing == .continued_as_new) for (d.slots) |s| {
                        if (s.active and s.follow) seen.turned_down_then_continued += 1;
                    };
                }
                r.turned_down = false;
                d.tl.beforeCompletion(d.host(), run_ids[c.run], if (c.closing) |command| .{
                    .workflow_id = workflow_ids[r.workflow],
                    .command = command,
                    .cron = false,
                    .retries = false,
                } else null);
                d.hooked(c.run, c.closing);
                if (c.closing) |command| {
                    r.state = .{ .close_sent = command };
                    r.last_hook = .{ .closing = command };
                } else {
                    r.state = .timer;
                    r.last_hook = .non_closing;
                }
            },
            .accept => |a| {
                const r = &f.runs[a.run];
                const command = r.state.close_sent;
                r.state = .{ .closed = command };
                if (command == .continued_as_new) f.addRun(r.workflow);
            },
            .turn_down => |t| {
                f.runs[t.run].state = .task;
                f.runs[t.run].turned_down = true;
            },
            .timer_fires => |t| f.runs[t.run].state = .task,
            .query_closed => |q| if (q.replay_failed) {
                for (d.slots) |s| if (s.active and s.settled == .hook) {
                    seen.failed_replay_settled += 1;
                };
                d.tl.beforeCompletion(d.host(), run_ids[q.run], null);
                d.hooked(q.run, null);
                f.runs[q.run].last_hook = .non_closing;
            },
            .end_await => |e| {
                const s = &d.slots[e.await];
                if (e.why != .read and !targetClosed(f, s)) seen.ended_open += 1;
                s.active = false;
                try d.tl.endAwait(d.host(), &s.a);
            },
        }
    }

    /// The model's side of a hook call for run `r`.
    fn hooked(d: *Driver, r: u8, closing: ?Command) void {
        for (&d.slots) |*s| {
            if (!s.active) continue;
            const ending = if (closing) |c| ends(&d.fake, s, r, c) else false;
            switch (s.settled) {
                .none => if (ending) {
                    s.settled = .{ .hook = r };
                },
                .hook => |settled| if (settled == r and !ending) {
                    s.settled = .none;
                },
                .server => {},
            }
        }
    }

    fn check(d: *Driver) !void {
        if (d.fake.unlock_at_zero) return error.UnlockAtZero;
        if (d.lost) return error.TimeLockLost;
        if (d.fake.count != @as(u32, if (d.tl.open == 0) 1 else 0)) return error.CountNotBalanced;
        var open: usize = 0;
        for (d.slots) |s| open += @intFromBool(s.active and s.settled == .none);
        if (d.tl.open != open) return error.OpenNotAsModeled;
        if (d.activeCount() == 0 and d.tl.awaits.first != null) return error.AwaitLeftInProgress;
        for (d.slots) |s| {
            if (!s.active) continue;
            if (d.fake.runs[target(&d.fake, &s)].state == .timer and d.fake.count != 0) return error.TimerStuckWithTimeLocked;
        }
    }

    /// One random step, drawn from the fake and the model only.
    fn randomStep(d: *const Driver, rand: std.Random) Step {
        const f = &d.fake;
        const Kind = std.meta.Tag(Step);
        var available: [7]Kind = undefined;
        var n: usize = 0;
        var any_task = false;
        var any_close_sent = false;
        var any_timer = false;
        var any_closed = false;
        for (f.runs[0..f.run_count]) |r| switch (r.state) {
            .task => any_task = true,
            .close_sent => any_close_sent = true,
            .timer => any_timer = true,
            .closed => any_closed = true,
        };
        const active = d.activeCount();
        if (active < max_awaits) available[addKind(&n)] = .begin_await;
        if (any_task) available[addKind(&n)] = .complete;
        if (any_close_sent) {
            available[addKind(&n)] = .accept;
            available[addKind(&n)] = .turn_down;
        }
        if (any_timer and f.count == 0) available[addKind(&n)] = .timer_fires;
        if (any_closed) available[addKind(&n)] = .query_closed;
        if (active > 0) available[addKind(&n)] = .end_await;
        return switch (available[rand.uintLessThan(usize, n)]) {
            .begin_await => .{ .begin_await = .{
                .await = pickSlot(d, rand, false),
                .run = rand.uintLessThan(u8, f.run_count),
                .follow = rand.boolean(),
            } },
            .complete => blk: {
                const r = pickRun(f, rand, .task);
                const choices = [_]?Command{ null, .completed, .failed, .canceled, .continued_as_new };
                const len: usize = if (f.canContinue()) choices.len else choices.len - 1;
                break :blk .{ .complete = .{ .run = r, .closing = choices[rand.uintLessThan(usize, len)] } };
            },
            .accept => .{ .accept = .{ .run = pickRun(f, rand, .close_sent) } },
            .turn_down => .{ .turn_down = .{ .run = pickRun(f, rand, .close_sent) } },
            .timer_fires => .{ .timer_fires = .{ .run = pickRun(f, rand, .timer) } },
            .query_closed => .{ .query_closed = .{ .run = pickRun(f, rand, .closed), .replay_failed = rand.boolean() } },
            .end_await => blk: {
                const slot = pickSlot(d, rand, true);
                const why: Why = if (targetClosed(f, &d.slots[slot]))
                    rand.enumValue(Why)
                else if (rand.boolean()) .canceled else .failed;
                break :blk .{ .end_await = .{ .await = slot, .why = why } };
            },
        };
    }

    fn addKind(n: *usize) usize {
        n.* += 1;
        return n.* - 1;
    }

    fn pickRun(f: *const Fake, rand: std.Random, state: std.meta.Tag(RunState)) u8 {
        var matching: [max_runs]u8 = undefined;
        var n: usize = 0;
        for (f.runs[0..f.run_count], 0..) |r, i| if (r.state == state) {
            matching[n] = @intCast(i);
            n += 1;
        };
        return matching[rand.uintLessThan(usize, n)];
    }

    fn pickSlot(d: *const Driver, rand: std.Random, active: bool) u8 {
        var matching: [max_awaits]u8 = undefined;
        var n: usize = 0;
        for (d.slots, 0..) |s, i| if (s.active == active) {
            matching[n] = @intCast(i);
            n += 1;
        };
        return matching[rand.uintLessThan(usize, n)];
    }

    /// Wakes, completes and reads every await still in progress.
    fn drain(d: *Driver) !void {
        for (&d.slots, 0..) |*s, i| {
            if (!s.active) continue;
            while (!targetClosed(&d.fake, s)) {
                const t = target(&d.fake, s);
                try d.run(switch (d.fake.runs[t].state) {
                    .task => .{ .complete = .{ .run = t, .closing = .completed } },
                    .timer => .{ .timer_fires = .{ .run = t } },
                    .close_sent => .{ .accept = .{ .run = t } },
                    .closed => unreachable,
                }, true);
            }
            try d.run(.{ .end_await = .{ .await = @intCast(i), .why = .read } }, true);
        }
    }

    /// Frees what a failed program left in the lock, without its asserts.
    fn discard(d: *Driver) void {
        for (&d.slots) |*s| if (s.a.settled_run) |settled| testing.allocator.free(settled);
        for (d.tl.closed.items) |c| {
            testing.allocator.free(c.run_id);
            testing.allocator.free(c.closing.workflow_id);
        }
        d.tl.closed.deinit(testing.allocator);
    }
};

fn runProgram(d: *Driver, rand: std.Random) !void {
    for (0..max_steps) |_| try d.run(d.randomStep(rand), false);
    try d.drain();
    if (d.activeCount() != 0 or d.tl.open != 0 or d.fake.count != 1) return error.NotBalancedAtEnd;
}

fn runSeed(seed: u64) !void {
    var prng: std.Random.DefaultPrng = .init(seed);
    const rand = prng.random();
    var d: Driver = .{ .program = .{ .seed = seed } };
    const workflows = 1 + rand.uintLessThan(u8, max_runs);
    for (0..workflows) |w| d.fake.addRun(@intCast(w));
    runProgram(&d, rand) catch |err| {
        dump(&d.program, err);
        d.discard();
        return err;
    };
    d.tl.deinit(testing.allocator);
}

// ---------------------------------------------------------------- dump

fn dump(p: *const Program, err: anyerror) void {
    std.debug.print("time_lock_property_test: seed={d} step={d} failed with error.{t}\n", .{ p.seed, p.len -| 1, err });
    for (p.steps[0..p.len], 0..) |r, i| {
        std.debug.print("  {d:>2}{s} ", .{ i, if (r.drain) " drain" else "" });
        switch (r.step) {
            .begin_await => |b| std.debug.print("begin_await await={d} {s} {s}", .{ b.await, run_ids[b.run], if (b.follow) "follow" else "pinned" }),
            .complete => |c| if (c.closing) |command|
                std.debug.print("complete {s} closing={t}", .{ run_ids[c.run], command })
            else
                std.debug.print("complete {s} non-closing", .{run_ids[c.run]}),
            .accept => |a| std.debug.print("accept {s}", .{run_ids[a.run]}),
            .turn_down => |t| std.debug.print("turn_down {s}", .{run_ids[t.run]}),
            .timer_fires => |t| std.debug.print("timer_fires {s}", .{run_ids[t.run]}),
            .query_closed => |q| std.debug.print("query_closed {s}{s}", .{ run_ids[q.run], if (q.replay_failed) " replay_failed" else "" }),
            .end_await => |e| std.debug.print("end_await await={d} {t}", .{ e.await, e.why }),
        }
        std.debug.print(" -> count={d} open={d}\n", .{ r.count, r.open });
    }
}

fn isExcluded(seed: u64) bool {
    for (excluded) |e| if (e.seed == seed) return true;
    return false;
}

// ---------------------------------------------------------------- the test

test "time-skipping TimeLock keeps the lock count balanced over generated await sequences" {
    // A lost lock is reported by the checks, not logged as an error.
    var discard_buffer: [256]u8 = undefined;
    var discarding: std.Io.Writer.Discarding = .init(&discard_buffer);
    TimeLock.test_log = &discarding.writer;
    defer TimeLock.test_log = null;
    seen = .{};
    if (only) |seed| return runSeed(seed);
    var seed = first_seed;
    while (seed < first_seed + seed_count) : (seed += 1) {
        if (isExcluded(seed)) continue;
        try runSeed(seed);
    }
    // Not vacuous: the default seeds reach each shape that broke the lock before.
    try testing.expect(seen.turned_down_then_open > 0);
    try testing.expect(seen.turned_down_then_continued > 0);
    try testing.expect(seen.begin_settled > 0);
    try testing.expect(seen.begin_locked_read > 0);
    try testing.expect(seen.failed_replay_settled > 0);
    try testing.expect(seen.overlapping > 0);
    try testing.expect(seen.ended_open > 0);
}
