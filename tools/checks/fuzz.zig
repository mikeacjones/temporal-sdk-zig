const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Child = std.process.Child;

const Finding = struct { target: []const u8, bead: []const u8, reason: []const u8 };

const Run = struct {
    root: Io.Dir,
    zig: []const u8,
    cache_dir: []const u8,
    crash_dir: []const u8,
    seconds: u32,
    /// How long a target may go without progress before it counts as hung.
    hang_seconds: u32,
    extra_args: []const []const u8,
    /// The environment of every nested build: this process's, without color or progress.
    environ: *const std.process.Environ.Map,
};

pub fn main(init: std.process.Init) void {
    const arena = init.arena.allocator();
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const root = args.next() orelse usage();
    const known = args.next() orelse usage();
    const zig = args.next() orelse usage();
    const cache = args.next() orelse usage();
    const crashes = args.next() orelse usage();
    const seconds = std.fmt.parseInt(u32, args.next() orelse usage(), 10) catch usage();
    const hang_seconds = std.fmt.parseInt(u32, args.next() orelse usage(), 10) catch usage();
    if (seconds == 0 or hang_seconds == 0 or cache.len == 0 or crashes.len == 0) usage();

    var targets: std.ArrayList([]const u8) = .empty;
    while (args.next()) |target| {
        if (std.mem.eql(u8, target, "--")) break;
        if (target.len == 0 or std.mem.findNone(u8, target, "abcdefghijklmnopqrstuvwxyz0123456789_") != null) usage();
        targets.append(arena, target) catch fail("cannot read targets", error.OutOfMemory);
    }
    if (targets.items.len == 0) usage();
    var extra: std.ArrayList([]const u8) = .empty;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--cache-dir")) usage();
        extra.append(arena, arg) catch fail("cannot read nested build arguments", error.OutOfMemory);
    }

    var buffer: [4096]u8 = undefined;
    var stdout = Io.File.stdout().writerStreaming(init.io, &buffer);
    // The verdict must not depend on how this wrapper was started. Zig colors its crash
    // line when the build runner hands a terminal's CLICOLOR_FORCE down, and ZIG_PROGRESS
    // names a pipe of the outer build, so neither reaches a nested build.
    const environ = nestedEnviron(arena, init.environ_map) catch |err| fail("cannot set up the nested environment", err);
    const ok = runAll(init.io, arena, root, known, zig, cache, crashes, seconds, hang_seconds, targets.items, extra.items, environ, &stdout.interface) catch |err|
        fail("cannot run", err);
    if (!ok) std.process.exit(1);
}

fn runAll(
    io: Io,
    arena: Allocator,
    root_path: []const u8,
    known: []const u8,
    zig: []const u8,
    cache: []const u8,
    crashes: []const u8,
    seconds: u32,
    hang_seconds: u32,
    targets: []const []const u8,
    extra: []const []const u8,
    environ: *const std.process.Environ.Map,
    out: *Io.Writer,
) !bool {
    const cwd = Io.Dir.cwd();
    const root = cwd.openDir(io, root_path, .{}) catch |err|
        fail(try std.fmt.allocPrint(arena, "cannot open {s}", .{root_path}), err);
    defer root.close(io);
    const findings = try readFindings(io, arena, root, known);

    var stale = false;
    for (findings) |finding| {
        for (targets) |target| {
            if (std.mem.eql(u8, finding.target, target)) break;
        } else {
            try out.print("stale: {s} {s} (no such target; remove the entry)\n", .{ finding.target, finding.bead });
            stale = true;
        }
    }
    if (stale) {
        try out.flush();
        return false;
    }

    const cache_dir = if (std.fs.path.isAbsolute(cache)) cache else try std.fs.path.join(arena, &.{ try std.process.currentPathAlloc(io, arena), cache });
    const lock_path = try std.fs.path.join(arena, &.{ cache_dir, "fuzz.lock" });
    // The lock covers both warm-ups and timed runs, including the copy out of f/crash.
    const lock = takeLock(io, cache_dir, lock_path) catch |err|
        fail(try std.fmt.allocPrint(arena, "cannot lock {s}", .{lock_path}), err);
    defer lock.close(io);
    cwd.createDirPath(io, crashes) catch |err|
        fail(try std.fmt.allocPrint(arena, "cannot create {s}", .{crashes}), err);

    const run: Run = .{
        .root = root,
        .zig = zig,
        .cache_dir = cache_dir,
        .crash_dir = crashes,
        .seconds = seconds,
        .hang_seconds = hang_seconds,
        .extra_args = extra,
        .environ = environ,
    };
    var ok = true;
    for (targets) |target| {
        if (!try runTarget(io, arena, run, target, out)) ok = false;
        try out.flush();
    }
    for (findings) |finding| try out.print("known: {s} {s}: {s}\n", .{ finding.target, finding.bead, finding.reason });
    try out.flush();
    return ok;
}

fn readFindings(io: Io, arena: Allocator, root: Io.Dir, path: []const u8) ![]const Finding {
    const source = root.readFileAllocOptions(io, path, arena, .limited(std.zig.max_src_size), .@"1", 0) catch |err|
        fail(try std.fmt.allocPrint(arena, "cannot read {s}", .{path}), err);
    var diagnostics: std.zon.parse.Diagnostics = undefined;
    const findings = std.zon.parse.fromSlice([]const Finding, .{
        .gpa = arena,
        .arena = arena,
        .source = source,
        .diagnostics = &diagnostics,
    }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        error.ParseZon => {
            std.debug.print("fuzz: invalid known-findings file: {f}\n", .{diagnostics.fmt(path)});
            std.process.exit(1);
        },
    };
    for (findings, 0..) |finding, i| {
        if (std.mem.trim(u8, finding.reason, " \t\r\n").len == 0) {
            std.debug.print("fuzz: {s}: empty reason for {s} {s}\n", .{ path, finding.target, finding.bead });
            std.process.exit(1);
        }
        for (findings[0..i]) |prior| {
            if (!std.mem.eql(u8, finding.target, prior.target) or !std.mem.eql(u8, finding.bead, prior.bead)) continue;
            std.debug.print("fuzz: {s}: duplicate entry for {s} {s}\n", .{ path, finding.target, finding.bead });
            std.process.exit(1);
        }
    }
    return findings;
}

fn takeLock(io: Io, cache_dir: []const u8, lock_path: []const u8) !Io.File {
    const cwd = Io.Dir.cwd();
    try cwd.createDirPath(io, cache_dir);
    const file = try cwd.createFile(io, lock_path, .{ .truncate = false });
    errdefer file.close(io);
    if (!try file.tryLock(io, .exclusive)) {
        std.debug.print("fuzz: waiting for another fuzz run to release {s}\n", .{lock_path});
        try file.lock(io, .exclusive);
    }
    return file;
}

fn runTarget(io: Io, arena: Allocator, run: Run, target: []const u8, out: *Io.Writer) !bool {
    const fixed = 9;
    const args = try arena.alloc([]const u8, fixed + run.extra_args.len);
    const filter = try std.fmt.allocPrint(arena, "-Dfuzz-target={s}", .{target});
    // The build runner runs the target's corpus as a plain test before it starts the
    // fuzzer, and only its test timeout can stop a hang there: no input file exists yet.
    const test_timeout = try std.fmt.allocPrint(arena, "{d}s", .{run.hang_seconds});
    args[0..fixed].* = .{ run.zig, "build", "fuzz", filter, "--fuzz=1", "--cache-dir", run.cache_dir, "--test-timeout", test_timeout };
    @memcpy(args[fixed..], run.extra_args);

    for ([_]bool{ false, true }) |timed| {
        if (timed) args[4] = "--fuzz=1000000G";
        const phase = if (timed) "while fuzzing" else "in the warm-up";
        const result = runBuild(io, arena, run, target, args, timed) catch |err| {
            try out.print("{s}: cannot run ({t})\n", .{ target, err });
            return false;
        };
        const plain: [2][]const u8 = .{ try stripEscapes(arena, result.output[0]), try stripEscapes(arena, result.output[1]) };
        if (findCrash(plain[1]) orelse findCrash(plain[0])) |crash| {
            const saved = saved: {
                const input = run.root.readFileAlloc(io, crash.path, arena, .unlimited) catch |err| break :saved err;
                break :saved saveCrash(io, arena, run, target, "crash", input);
            } catch |err| failed: {
                std.debug.print("fuzz: {s}: cannot copy {s} into {s}: {t}\n", .{ target, crash.path, run.crash_dir, err });
                break :failed crash.path;
            };
            try out.print("{s}: crash ({s}); input saved to {s}\n", .{ target, crash.how, saved });
            try out.print("{s}: to keep it as a regression test, copy it into src/fuzz/{s}/ and run zig build test\n", .{ target, target });
            showOutput(io, target, result.output);
            return false;
        }
        const hang: ?Hang = result.hang orelse if (findTestTimeout(plain[1]) or findTestTimeout(plain[0]))
            // The plain test run replays the corpus files and an empty input outside the
            // fuzzer, which keeps no record of which one is running.
            .{ .input = error.ReplayedOutsideTheFuzzer }
        else
            null;
        if (hang) |h| {
            if (h.input) |input| {
                if (saveCrash(io, arena, run, target, "hang", input)) |saved| {
                    try out.print("{s}: hung {s} (no progress for {d} s); input saved to {s}\n", .{ target, phase, run.hang_seconds, saved });
                    try out.print("{s}: to reproduce the hang, copy it into src/fuzz/{s}/ and run zig build fuzz\n", .{ target, target });
                } else |err| {
                    try out.print("{s}: cannot run (hung {s}: no progress for {d} s; cannot read the input: {t})\n", .{ target, phase, run.hang_seconds, err });
                }
            } else |err| {
                try out.print("{s}: cannot run (hung {s}: no progress for {d} s; cannot read the input: {t})\n", .{ target, phase, run.hang_seconds, err });
            }
            showOutput(io, target, result.output);
            return false;
        }
        if (result.problem) |why| {
            try out.print("{s}: cannot run ({s})\n", .{ target, why });
            showOutput(io, target, result.output);
            return false;
        }
        if (result.not_started) {
            try out.print("{s}: the fuzzer did not start within {d} s\n", .{ target, run.seconds });
            showOutput(io, target, result.output);
            return false;
        }
    }
    try out.print("{s}: no crash in {d} s\n", .{ target, run.seconds });
    return true;
}

const BuildResult = struct {
    output: [2][]const u8,
    problem: ?[]const u8,
    /// Set when the fuzzer stopped making progress and the nested build was stopped for it.
    hang: ?Hang,
    /// Set when the deadline passed before the fuzzer had written an input file.
    not_started: bool,
};

const Hang = struct { input: anyerror![]const u8 };

fn runBuild(io: Io, arena: Allocator, run: Run, target: []const u8, args: []const []const u8, timed: bool) !BuildResult {
    // Called with fuzz.lock held, so no input file it removes belongs to this run.
    var progress = Progress.init(io, arena, run.cache_dir) catch |err| {
        std.debug.print("fuzz: {s}: cannot remove stale input files: {t}\n", .{ target, err });
        return err;
    };
    // The write end belongs to this wrapper alone. Closing it, including on SIGKILL,
    // lets the watchdog kill every member of the group.
    var watchdog = std.process.spawn(io, .{
        .argv = &.{ "/bin/sh", "-c", "read line; kill -s KILL 0" },
        .pgid = 0,
        .stdin = .pipe,
        .stdout = .ignore,
        .stderr = .ignore,
    }) catch |err| {
        std.debug.print("fuzz: {s}: cannot start the watchdog: {t}\n", .{ target, err });
        return err;
    };
    defer watchdog.kill(io);
    const group = watchdog.id.?;
    // SIGKILL does not wait for the group to exit, and a fuzzer that is still exiting holds
    // its corpus lock in <cache>/f, so the next run on this cache would see the corpus in
    // use and abort. Each run waits for every process to exit before it goes on.
    var exits = Exits.init() catch |err| {
        _ = stopWatchdog(io, target, &watchdog) catch {
            // best-effort cleanup on startup failure
        };
        std.debug.print("fuzz: {s}: cannot create a pipe: {t}\n", .{ target, err });
        return err;
    };
    defer exits.close(io);
    var child = std.process.spawn(io, .{
        .argv = args,
        .cwd = .{ .dir = run.root },
        .environ_map = run.environ,
        .pgid = group,
        .stdin = .ignore,
        .stdout = .pipe,
        .stderr = .pipe,
        .inherit_files = &.{exits.write.?},
    }) catch |err| {
        _ = stopWatchdog(io, target, &watchdog) catch {
            // best-effort cleanup on startup failure
        };
        std.debug.print("fuzz: {s}: cannot start {s}: {t}\n", .{ target, run.zig, err });
        return err;
    };
    defer child.kill(io);
    exits.closeWrite(io);

    const timeout: Io.Timeout = if (timed)
        (Io.Timeout{ .duration = .{ .raw = .fromSeconds(run.seconds), .clock = .awake } }).toDeadline(io)
    else
        .none;
    if (timed) {
        std.debug.print("fuzz: {s}: fuzzing for {d} s in process group {d}\n", .{ target, run.seconds, group });
    } else {
        std.debug.print("fuzz: {s}: building and replaying the corpus in process group {d}\n", .{ target, group });
    }

    var buffer: Io.File.MultiReader.Buffer(2) = undefined;
    var reader: Io.File.MultiReader = undefined;
    reader.init(arena, io, buffer.toStreams(), &.{ child.stdout.?, child.stderr.? });
    defer reader.deinit();

    const watched = watchBuild(io, &reader, &progress, timeout, .fromSeconds(run.hang_seconds));
    const hung = if (watched) |outcome| outcome == .hung else |_| false;
    if (hung) {
        const phase = if (timed) "while fuzzing" else "in the warm-up";
        std.debug.print("fuzz: {s}: no progress for {d} s {s}; stopping process group {d}\n", .{ target, run.hang_seconds, phase, group });
    }
    const watchdog_result = stopWatchdog(io, target, &watchdog);
    // Keep the nested build unreaped until after the fallback signal, so the group
    // cannot have been replaced. Darwin can return EPERM for an all-dead group.
    const stop_result = std.posix.kill(-group, .KILL);
    const stopped = if (watched) |outcome| outcome != .ended else |_| false;
    if (stopped) {
        // A crash line could already be in the pipes when the build was stopped.
        reader.fillRemaining(.none) catch {
            // best-effort drain after stopping the child
        };
    }
    const problem: ?[]const u8 = problem: {
        stop_result catch |err| switch (err) {
            error.ProcessNotFound, error.PermissionDenied => {},
            else => break :problem try std.fmt.allocPrint(arena, "cannot stop process group {d}: {t}", .{ group, err }),
        };
        const term = child.wait(io) catch |err|
            break :problem try std.fmt.allocPrint(arena, "cannot wait for nested build: {t}", .{err});
        watchdog_result catch |err| break :problem @errorName(err);
        const outcome = watched catch |err|
            break :problem try std.fmt.allocPrint(arena, "cannot read nested build output: {t}", .{err});
        // Stopped on purpose: at the deadline, or for a hang.
        if (outcome != .ended) break :problem null;
        if (timed) break :problem try std.fmt.allocPrint(arena, "nested build ended before the deadline: {f}", .{term});
        if (!term.success()) break :problem try std.fmt.allocPrint(arena, "warm-up {f}", .{term});
        break :problem null;
    };
    const exit_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(exit_seconds), .clock = .awake } };
    exits.wait(io, arena, exit_timeout.toDeadline(io)) catch |err| if (problem == null) {
        return .{
            .output = .{ try reader.toOwnedSlice(0), try reader.toOwnedSlice(1) },
            .problem = try std.fmt.allocPrint(arena, "a process of group {d} did not exit within {d} s of SIGKILL: {t}", .{ group, exit_seconds, err }),
            .hang = null,
            .not_started = false,
        };
    };
    // Only a hang whose processes have all exited is reported as one: the fuzzer is then
    // dead and its input file holds the last input it was given. A failed stop stays a
    // problem, so a hang never leaves a process running unreported.
    const hang: ?Hang = if (hung and problem == null) .{ .input = progress.input(io, arena) } else null;
    const not_started = if (watched) |outcome| outcome == .not_started else |_| false;
    return .{
        .output = .{ try reader.toOwnedSlice(0), try reader.toOwnedSlice(1) },
        .problem = problem,
        .hang = hang,
        .not_started = not_started,
    };
}

/// How often a running nested build's progress is sampled.
const poll_ms = 250;

const Outcome = enum { ended, deadline, not_started, hung };

/// Reads the nested build's output until it ends, the deadline passes, or its fuzzer goes
/// `hang` without progress. At the deadline a fuzzer that has already stalled is watched
/// on, until it either moves (the run ends clean) or stalls for `hang` (it hung), so a box
/// shorter than the hang limit still reports a hang; a fuzzer that has written no input
/// file by then never started.
fn watchBuild(io: Io, reader: *Io.File.MultiReader, progress: *Progress, deadline: Io.Timeout, hang: Io.Duration) !Outcome {
    const poll: Io.Duration = .fromMilliseconds(poll_ms);
    var next_sample: Io.Clock.Timestamp = .now(io, .awake);
    while (true) {
        const now: Io.Clock.Timestamp = .now(io, .awake);
        if (now.compare(.gte, next_sample)) {
            // A failed sample counts as no change.
            progress.sample(io) catch {
                // a failed sample counts as no change
            };
            next_sample = now.addDuration(.{ .raw = poll, .clock = .awake });
            if (progress.stalledFor(io)) |stall| if (stall.nanoseconds >= hang.nanoseconds) return .hung;
        }
        if (deadline == .deadline and deadline.deadline.durationFromNow(io).raw.nanoseconds <= 0) {
            // Samples are a poll apart, so look once more for an input file that just appeared.
            if (progress.stalledFor(io) == null) progress.sample(io) catch {
                // a failed sample counts as no change
            };
            if (atDeadline(progress.stalledFor(io), poll)) |outcome| return outcome;
        }
        // The deadline is checked after every fill, so a pipe that is always readable
        // cannot starve it or the sampling.
        reader.fill(4096, .{ .deadline = next_sample }) catch |err| switch (err) {
            error.Timeout => {},
            error.EndOfStream => {
                try reader.checkAnyError();
                return .ended;
            },
            else => |e| return e,
        };
    }
}

/// The outcome of a run whose deadline has passed, given how long its fuzzer has gone
/// without progress (null before it wrote an input file); null to watch it on.
fn atDeadline(stall: ?Io.Duration, poll: Io.Duration) ?Outcome {
    const s = stall orelse return .not_started;
    if (s.nanoseconds < 2 * poll.nanoseconds) return .deadline;
    return null;
}

/// A little-endian mirror of `std.Build.abi.fuzz.MmapInputHeader`, the header of the
/// `<cache>/f/in<hex>` file each fuzzer instance maps and writes every input into.
const InputHeader = extern struct {
    pc_digest: u64 align(4),
    instance_id: u32,
    test_i: u32,
    len: u32,
};

comptime {
    std.debug.assert(@sizeOf(InputHeader) == @sizeOf(std.Build.abi.fuzz.MmapInputHeader));
}

/// The input an input file holds: the `len` bytes after its header.
fn inputOf(file_bytes: []const u8) ?[]const u8 {
    if (file_bytes.len < @sizeOf(InputHeader)) return null;
    const len = std.mem.readInt(u32, file_bytes[@offsetOf(InputHeader, "len")..][0..4], .little);
    const rest = file_bytes[@sizeOf(InputHeader)..];
    if (rest.len < len) return null;
    return rest[0..len];
}

/// The largest input a sample reads from an input file.
const max_sampled_input = 1 << 20;

/// Watches a nested build's fuzzers through the files they share with it. Every input
/// file `<cache>/f/in<hex>` belongs to one fuzzer instance, which writes each input into
/// it as the target draws it; the files under `<cache>/v/` start with the count of runs
/// (`SeenPcsHeader.n_runs`), which a fuzzer increments after each input returns. An input
/// file whose contents stop changing belongs to an instance that is stuck on one input.
const Progress = struct {
    cache_dir: []const u8,
    /// One entry per input file seen, in the order first seen.
    inputs: std.ArrayList(InputFile),
    /// A digest of the run counters under `v/`.
    runs: u64,
    arena: Allocator,

    const InputFile = struct {
        name: [16]u8,
        name_len: u8,
        digest: u64,
        changed: Io.Clock.Timestamp,

        fn nameSlice(f: *const InputFile) []const u8 {
            return f.name[0..f.name_len];
        }
    };

    /// Removes every input file no live fuzzer holds, so that an input file existing
    /// means this nested build's fuzzer has started.
    fn init(io: Io, arena: Allocator, cache_dir: []const u8) !Progress {
        const f_path = try std.fs.path.join(arena, &.{ cache_dir, "f" });
        var dir = Io.Dir.cwd().openDir(io, f_path, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return .{ .cache_dir = cache_dir, .inputs = .empty, .runs = 0, .arena = arena },
            else => return err,
        };
        defer dir.close(io);
        var stale: std.ArrayList([]const u8) = .empty;
        var it = dir.iterate();
        while (try it.next(io)) |entry| {
            if (entry.kind != .file or !isInputName(entry.name)) continue;
            try stale.append(arena, try arena.dupe(u8, entry.name));
        }
        for (stale.items) |name| {
            const file = dir.openFile(io, name, .{ .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
                error.WouldBlock, error.FileNotFound => continue,
                else => return err,
            };
            defer file.close(io);
            dir.deleteFile(io, name) catch |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            };
        }
        return .{ .cache_dir = cache_dir, .inputs = .empty, .runs = 0, .arena = arena };
    }

    /// Rereads the files and restarts the stall clock of each input file that changed.
    fn sample(p: *Progress, io: Io) !void {
        const now: Io.Clock.Timestamp = .now(io, .awake);
        const runs = try p.sampleRuns(io);
        const runs_changed = runs != p.runs;
        p.runs = runs;

        var f_buf: [std.fs.max_path_bytes]u8 = undefined;
        const f_path = std.fmt.bufPrint(&f_buf, "{s}/f", .{p.cache_dir}) catch return error.NameTooLong;
        var dir = Io.Dir.cwd().openDir(io, f_path, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer dir.close(io);
        // Read every file before changing any state, so a failed read is no change at all.
        var names: [64][16]u8 = undefined;
        var lens: [64]u8 = undefined;
        var digests: [64]u64 = undefined;
        var n: usize = 0;
        var it = dir.iterate();
        while (try it.next(io)) |entry| {
            if (entry.kind != .file or !isInputName(entry.name)) continue;
            if (n == names.len) break;
            @memcpy(names[n][0..entry.name.len], entry.name);
            lens[n] = @intCast(entry.name.len);
            digests[n] = digestInput(io, dir, entry.name) catch |err| switch (err) {
                // Removed between the listing and the read.
                error.FileNotFound => continue,
                else => return err,
            };
            n += 1;
        }
        for (names[0..n], lens[0..n], digests[0..n]) |*name, len, digest| {
            for (p.inputs.items) |*known| {
                if (!std.mem.eql(u8, known.nameSlice(), name[0..len])) continue;
                if (known.digest != digest) {
                    known.digest = digest;
                    known.changed = now;
                }
                break;
            } else try p.inputs.append(p.arena, .{ .name = name.*, .name_len = len, .digest = digest, .changed = now });
        }
        // The run counters are shared by all instances, so they show progress for an
        // input file only when it is the only one; a target that draws the same input
        // every run then still counts as moving.
        if (runs_changed and p.inputs.items.len == 1) p.inputs.items[0].changed = now;
    }

    /// How long the input file that changed longest ago has been unchanged; null until
    /// an input file exists.
    fn stalledFor(p: *const Progress, io: Io) ?Io.Duration {
        if (p.inputs.items.len == 0) return null;
        return p.inputs.items[p.mostStalled()].changed.untilNow(io).raw;
    }

    fn mostStalled(p: *const Progress) usize {
        var oldest: usize = 0;
        for (p.inputs.items, 0..) |f, i| {
            if (f.changed.compare(.lt, p.inputs.items[oldest].changed)) oldest = i;
        }
        return oldest;
    }

    /// The input in the file that stalled longest. Read it only once every process of the
    /// nested build has exited, so the file holds what the stopped fuzzer last wrote.
    fn input(p: *Progress, io: Io, arena: Allocator) anyerror![]const u8 {
        if (p.inputs.items.len == 0) return error.NoInputFile;
        const name = p.inputs.items[p.mostStalled()].nameSlice();
        const path = try std.fmt.allocPrint(arena, "{s}/f/{s}", .{ p.cache_dir, name });
        const bytes = try Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(@sizeOf(InputHeader) + max_sampled_input));
        return inputOf(bytes) orelse error.TruncatedInputFile;
    }

    fn sampleRuns(p: *const Progress, io: Io) !u64 {
        var v_buf: [std.fs.max_path_bytes]u8 = undefined;
        const v_path = std.fmt.bufPrint(&v_buf, "{s}/v", .{p.cache_dir}) catch return error.NameTooLong;
        var dir = Io.Dir.cwd().openDir(io, v_path, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return 0,
            else => return err,
        };
        defer dir.close(io);
        // Order-independent, so the listing order does not matter.
        var total: u64 = 0;
        var it = dir.iterate();
        while (try it.next(io)) |entry| {
            if (entry.kind != .file) continue;
            const file = dir.openFile(io, entry.name, .{}) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            defer file.close(io);
            var runs: [8]u8 = undefined;
            const got = try file.readPositionalAll(io, &runs, 0);
            var h: std.hash.Wyhash = .init(0);
            h.update(entry.name);
            h.update(runs[0..got]);
            total +%= h.final();
        }
        return total;
    }

    fn digestInput(io: Io, dir: Io.Dir, name: []const u8) !u64 {
        const file = try dir.openFile(io, name, .{});
        defer file.close(io);
        var header: [@sizeOf(InputHeader)]u8 = undefined;
        const got = try file.readPositionalAll(io, &header, 0);
        var h: std.hash.Wyhash = .init(0);
        h.update(header[0..got]);
        if (got < header.len) return h.final();
        const len = @min(std.mem.readInt(u32, header[@offsetOf(InputHeader, "len")..][0..4], .little), max_sampled_input);
        var chunk: [4096]u8 = undefined;
        var offset: u64 = header.len;
        var left: usize = len;
        while (left > 0) {
            const want = @min(left, chunk.len);
            const read = try file.readPositionalAll(io, chunk[0..want], offset);
            if (read == 0) break;
            h.update(chunk[0..read]);
            offset += read;
            left -= read;
        }
        return h.final();
    }
};

/// Whether `name` is a fuzzer's input file: `in` and hexadecimal digits, as in fuzzer.zig.
fn isInputName(name: []const u8) bool {
    if (name.len < 3 or name.len > 10 or !std.mem.startsWith(u8, name, "in")) return false;
    return std.mem.findNone(u8, name[2..], "0123456789abcdef") == null;
}

/// How long the processes of a nested build may take to exit after SIGKILL.
const exit_seconds = 30;

/// A pipe whose write end every process of a nested build inherits. Its read end reaches
/// end of stream only when all of them have exited, and so released their file locks.
/// Unlike signal 0 to the group, it does not count exited processes nobody has reaped.
const Exits = struct {
    read: Io.File,
    write: ?Io.File,

    fn init() !Exits {
        const fds = try Io.Threaded.pipe2(.{ .CLOEXEC = true });
        return .{
            .read = .{ .handle = fds[0], .flags = .{ .nonblocking = false } },
            .write = .{ .handle = fds[1], .flags = .{ .nonblocking = false } },
        };
    }

    /// Once the children have their copies, so that only they keep the pipe open.
    fn closeWrite(exits: *Exits, io: Io) void {
        if (exits.write) |file| file.close(io);
        exits.write = null;
    }

    fn close(exits: *Exits, io: Io) void {
        exits.closeWrite(io);
        exits.read.close(io);
    }

    /// Returns once every holder of the write end has exited, or error.Timeout.
    fn wait(exits: *Exits, io: Io, arena: Allocator, timeout: Io.Timeout) !void {
        exits.closeWrite(io);
        var buffer: Io.File.MultiReader.Buffer(1) = undefined;
        var reader: Io.File.MultiReader = undefined;
        reader.init(arena, io, buffer.toStreams(), &.{exits.read});
        defer reader.deinit();
        try readOutput(io, &reader, timeout);
    }
};

fn readOutput(io: Io, reader: *Io.File.MultiReader, timeout: Io.Timeout) !void {
    while (reader.fill(4096, timeout)) |_| {
        // A pipe that is always readable can keep poll from returning Timeout.
        if (timeout == .deadline and timeout.deadline.durationFromNow(io).raw.nanoseconds <= 0)
            return error.Timeout;
    } else |err| switch (err) {
        error.EndOfStream => try reader.checkAnyError(),
        else => |e| return e,
    }
}

fn stopWatchdog(io: Io, target: []const u8, watchdog: *Child) !void {
    const group = watchdog.id.?;
    watchdog.stdin.?.close(io);
    watchdog.stdin = null;
    const term = watchdog.wait(io) catch |err| {
        std.debug.print("fuzz: {s}: the watchdog did not stop process group {d} ({t})\n", .{ target, group, err });
        return err;
    };
    if (term == .signal and term.signal == .KILL) return;
    std.debug.print("fuzz: {s}: the watchdog did not stop process group {d} ({f})\n", .{ target, group, term });
    return error.WatchdogFailed;
}

fn nestedEnviron(arena: Allocator, parent: *const std.process.Environ.Map) !*const std.process.Environ.Map {
    const map = try arena.create(std.process.Environ.Map);
    map.* = try parent.clone(arena);
    _ = map.swapRemove("CLICOLOR_FORCE");
    _ = map.swapRemove("ZIG_PROGRESS");
    try map.put("NO_COLOR", "1");
    return map;
}

/// Drops ANSI escape sequences (ESC '[' parameters, final byte), so a styled report still parses.
fn stripEscapes(arena: Allocator, text: []const u8) ![]const u8 {
    if (std.mem.findScalar(u8, text, 0x1b) == null) return text;
    var out: std.ArrayList(u8) = try .initCapacity(arena, text.len);
    var i: usize = 0;
    while (i < text.len) {
        if (text[i] == 0x1b and i + 1 < text.len and text[i + 1] == '[') {
            i += 2;
            while (i < text.len and (text[i] < 0x40 or text[i] > 0x7e)) i += 1;
            i += 1;
            continue;
        }
        out.appendAssumeCapacity(text[i]);
        i += 1;
    }
    return out.items;
}

const Crash = struct { how: []const u8, path: []const u8 };

fn findCrash(output: []const u8) ?Crash {
    const prefix = "error: test '";
    const marker = "; input saved to '";
    var lines = std.mem.splitScalar(u8, output, '\n');
    while (lines.next()) |raw| {
        const line = std.mem.trimEnd(u8, raw, "\r");
        if (!std.mem.startsWith(u8, line, prefix) or !std.mem.endsWith(u8, line, "'")) continue;
        const name_end = std.mem.find(u8, line[prefix.len..], "' ") orelse continue;
        const tail = line[prefix.len + name_end + 2 ..];
        const separator = std.mem.find(u8, tail, marker) orelse continue;
        const path_start = separator + marker.len;
        if (separator == 0 or path_start + 1 >= tail.len) continue;
        return .{ .how = tail[0..separator], .path = tail[path_start .. tail.len - 1] };
    }
    return null;
}

/// Saves an input under `<crash dir>/<target>/<kind>-<CRC-32>`.
fn saveCrash(io: Io, arena: Allocator, run: Run, target: []const u8, kind: []const u8, input: []const u8) ![]const u8 {
    const target_dir = try std.fs.path.join(arena, &.{ run.crash_dir, target });
    const cwd = Io.Dir.cwd();
    try cwd.createDirPath(io, target_dir);
    const dest = try std.fmt.allocPrint(arena, "{s}/{s}-{x:0>8}", .{ target_dir, kind, std.hash.Crc32.hash(input) });
    try cwd.writeFile(io, .{ .sub_path = dest, .data = input });
    return dest;
}

/// Whether the build runner reports a test that ran past its `--test-timeout`.
fn findTestTimeout(output: []const u8) bool {
    const prefix = "error: '";
    var lines = std.mem.splitScalar(u8, output, '\n');
    while (lines.next()) |line| {
        if (!std.mem.startsWith(u8, line, prefix)) continue;
        if (std.mem.find(u8, line[prefix.len..], "' timed out after ") != null) return true;
    }
    return false;
}

fn showOutput(io: Io, target: []const u8, output: [2][]const u8) void {
    std.debug.print("fuzz: {s}: output of the nested build follows\n", .{target});
    for (output) |stream| Io.File.stderr().writeStreamingAll(io, stream) catch {
        // best-effort diagnostic output
    };
}

fn fail(message: []const u8, err: anyerror) noreturn {
    std.debug.print("fuzz: {s}: {t}\n", .{ message, err });
    std.process.exit(1);
}

fn usage() noreturn {
    std.debug.print("fuzz: usage: fuzz <root dir> <known-findings file> <zig exe> <cache dir> <crash dir> <seconds> <hang seconds> <target>... [-- <zig build argument>...]\n", .{});
    std.process.exit(2);
}

test "findCrash reads Zig's signal report with a relative path" {
    const crash = findCrash(
        "thread panic: non-empty input\nerror: test 'targets.test.fuzz crashes' terminated with signal ABRT; input saved to '.zig-cache/f/crash'\n",
    ).?;
    try std.testing.expectEqualStrings("terminated with signal ABRT", crash.how);
    try std.testing.expectEqualStrings(".zig-cache/f/crash", crash.path);
}

test "findCrash reads Zig's exit report with an absolute path" {
    const crash = findCrash("error: test 'targets.test.fuzz errors' exited with code 1; input saved to '/abs/cache/f/crash'").?;
    try std.testing.expectEqualStrings("exited with code 1", crash.how);
    try std.testing.expectEqualStrings("/abs/cache/f/crash", crash.path);
}

test "findCrash ignores missing or incomplete reports" {
    try std.testing.expect(findCrash("error: expected type 'u8', found 'i8'\n") == null);
    try std.testing.expect(findCrash("error: test 'name' exited with code 1; input saved to '") == null);
}

test "a colored crash report parses once escapes are stripped" {
    const colored = "\x1b[1m\x1b[31merror:\x1b[0m test 'targets.test.fuzz crashes' terminated with signal ABRT; input saved to '/abs/cache/f/crash'\n";
    try std.testing.expect(findCrash(colored) == null);
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const crash = findCrash(try stripEscapes(arena.allocator(), colored)).?;
    try std.testing.expectEqualStrings("terminated with signal ABRT", crash.how);
    try std.testing.expectEqualStrings("/abs/cache/f/crash", crash.path);
}

test "nested builds get no color or progress pipe from the wrapper's environment" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var parent: std.process.Environ.Map = .init(arena.allocator());
    try parent.put("CLICOLOR_FORCE", "1");
    try parent.put("ZIG_PROGRESS", "3");
    try parent.put("PATH", "/bin");
    const env = try nestedEnviron(arena.allocator(), &parent);
    try std.testing.expect(env.get("CLICOLOR_FORCE") == null);
    try std.testing.expect(env.get("ZIG_PROGRESS") == null);
    try std.testing.expectEqualStrings("1", env.get("NO_COLOR").?);
    try std.testing.expectEqualStrings("/bin", env.get("PATH").?);
}

test "Exits waits for a process that outlives the one it was started for" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var exits = try Exits.init();
    defer exits.close(io);
    // The shell exits at once. The job it leaves behind, like a fuzzer still exiting
    // after its build is gone, holds the pipe and writes its file just before it exits.
    var child = try std.process.spawn(io, .{
        .argv = &.{ "/bin/sh", "-c", "(sleep 1; echo exited > left) &" },
        .cwd = .{ .dir = tmp.dir },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .inherit_files = &.{exits.write.?},
    });
    defer child.kill(io);
    exits.closeWrite(io);
    _ = try child.wait(io);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(exit_seconds), .clock = .awake } };
    try exits.wait(io, arena.allocator(), timeout.toDeadline(io));
    const left = try tmp.dir.readFileAlloc(io, "left", arena.allocator(), .limited(64));
    try std.testing.expectEqualStrings("exited\n", left);
}

test "Exits reports a process that does not exit in time" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var exits = try Exits.init();
    defer exits.close(io);
    var child = try std.process.spawn(io, .{
        .argv = &.{ "/bin/sh", "-c", "exec sleep 60" },
        .stdin = .ignore,
        .stdout = .ignore,
        .stderr = .ignore,
        .inherit_files = &.{exits.write.?},
    });
    defer child.kill(io);
    exits.closeWrite(io);
    const short: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(100), .clock = .awake } };
    try std.testing.expectError(error.Timeout, exits.wait(io, arena.allocator(), short.toDeadline(io)));
    child.kill(io);
    try exits.wait(io, arena.allocator(), .none);
}

test "inputOf reads the input after the header" {
    var file: [@sizeOf(InputHeader) + 4]u8 = @splat(0);
    std.mem.writeInt(u32, file[@offsetOf(InputHeader, "len")..][0..4], 3, .little);
    @memcpy(file[@sizeOf(InputHeader)..][0..4], "abcd");
    try std.testing.expectEqualStrings("abc", inputOf(&file).?);
    std.mem.writeInt(u32, file[@offsetOf(InputHeader, "len")..][0..4], 4, .little);
    try std.testing.expectEqualStrings("abcd", inputOf(&file).?);
    // The length runs past the end of the file.
    std.mem.writeInt(u32, file[@offsetOf(InputHeader, "len")..][0..4], 5, .little);
    try std.testing.expect(inputOf(&file) == null);
    // Shorter than the header.
    try std.testing.expect(inputOf(file[0 .. @sizeOf(InputHeader) - 1]) == null);
}

test "findTestTimeout reads the build runner's timeout report" {
    try std.testing.expect(findTestTimeout("fuzz\nerror: 'targets.test.fuzz hangs_on_corpus' timed out after 2.999s\nfailed command: x\n"));
    try std.testing.expect(!findTestTimeout("error: 'x' terminated with signal ABRT; input saved to 'f/crash'\n"));
    try std.testing.expect(!findTestTimeout("note: 'x' timed out after 3s\n"));
}

test "atDeadline tells a fuzzer that never started from a clean or stalled one" {
    const poll: Io.Duration = .fromMilliseconds(poll_ms);
    try std.testing.expectEqual(Outcome.not_started, atDeadline(null, poll).?);
    try std.testing.expectEqual(Outcome.deadline, atDeadline(.fromMilliseconds(0), poll).?);
    try std.testing.expectEqual(Outcome.deadline, atDeadline(.fromMilliseconds(2 * poll_ms - 1), poll).?);
    try std.testing.expect(atDeadline(.fromMilliseconds(2 * poll_ms), poll) == null);
}

test "isInputName matches only a fuzzer's input files" {
    try std.testing.expect(isInputName("in0"));
    try std.testing.expect(isInputName("in1f"));
    try std.testing.expect(!isInputName("in"));
    try std.testing.expect(!isInputName("crash"));
    try std.testing.expect(!isInputName("inx"));
    try std.testing.expect(!isInputName("in0.lock"));
}

/// A cache directory under a fresh temporary directory, as a path from the working directory.
fn testCache(arena: Allocator, tmp: *const std.testing.TmpDir) ![]const u8 {
    return std.fmt.allocPrint(arena, ".zig-cache/tmp/{s}", .{&tmp.sub_path});
}

fn writeInputFile(io: Io, dir: Io.Dir, name: []const u8, input: []const u8) !void {
    var bytes: [@sizeOf(InputHeader) + 64]u8 = @splat(0);
    std.mem.writeInt(u32, bytes[@offsetOf(InputHeader, "len")..][0..4], @intCast(input.len), .little);
    @memcpy(bytes[@sizeOf(InputHeader)..][0..input.len], input);
    try dir.writeFile(io, .{ .sub_path = name, .data = &bytes });
}

test "Progress has no stall before an input file exists" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "v");
    try tmp.dir.writeFile(io, .{ .sub_path = "v/0123", .data = &(@as([8]u8, @splat(1)) ++ @as([8]u8, @splat(0))) });
    var progress = try Progress.init(io, arena.allocator(), try testCache(arena.allocator(), &tmp));
    try progress.sample(io);
    try std.testing.expect(progress.stalledFor(io) == null);
    try std.testing.expectError(error.NoInputFile, progress.input(io, arena.allocator()));
}

test "Progress restarts the stall clock when the run counter changes" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "v");
    try tmp.dir.createDirPath(io, "f");
    var progress = try Progress.init(io, arena.allocator(), try testCache(arena.allocator(), &tmp));
    try tmp.dir.writeFile(io, .{ .sub_path = "v/0123", .data = &@as([16]u8, @splat(1)) });
    try writeInputFile(io, tmp.dir, "f/in0", "same");
    try progress.sample(io);
    // As if the last change were 10 s ago.
    const ten_s: Io.Clock.Duration = .{ .raw = .fromSeconds(10), .clock = .awake };
    progress.inputs.items[0].changed = progress.inputs.items[0].changed.subDuration(ten_s);
    try progress.sample(io);
    try std.testing.expect(progress.stalledFor(io).?.nanoseconds >= ten_s.raw.nanoseconds);
    // The same input again, but one more run.
    try tmp.dir.writeFile(io, .{ .sub_path = "v/0123", .data = &@as([16]u8, @splat(2)) });
    try progress.sample(io);
    try std.testing.expect(progress.stalledFor(io).?.nanoseconds < ten_s.raw.nanoseconds);
    try std.testing.expectEqualStrings("same", try progress.input(io, arena.allocator()));
}

test "Progress finds the stalled input file while another instance moves" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "f");
    var progress = try Progress.init(io, arena.allocator(), try testCache(arena.allocator(), &tmp));
    try writeInputFile(io, tmp.dir, "f/in0", "moves");
    try writeInputFile(io, tmp.dir, "f/in1", "stuck");
    try progress.sample(io);
    const ten_s: Io.Clock.Duration = .{ .raw = .fromSeconds(10), .clock = .awake };
    for (progress.inputs.items) |*f| f.changed = f.changed.subDuration(ten_s);
    try writeInputFile(io, tmp.dir, "f/in0", "moved");
    try progress.sample(io);
    try std.testing.expect(progress.stalledFor(io).?.nanoseconds >= ten_s.raw.nanoseconds);
    try std.testing.expectEqualStrings("stuck", try progress.input(io, arena.allocator()));
}

test "Progress.init removes stale input files and nothing else" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(io, "f/0123abcd");
    try tmp.dir.createDirPath(io, "v");
    try writeInputFile(io, tmp.dir, "f/in0", "stale");
    try tmp.dir.writeFile(io, .{ .sub_path = "f/crash", .data = "crash" });
    try tmp.dir.writeFile(io, .{ .sub_path = "f/0123abcd/0", .data = "corpus" });
    try tmp.dir.writeFile(io, .{ .sub_path = "v/0123", .data = &@as([16]u8, @splat(1)) });
    // A live fuzzer holds its input file locked.
    try writeInputFile(io, tmp.dir, "f/in1", "live");
    const live = try tmp.dir.openFile(io, "f/in1", .{ .lock = .exclusive });
    defer live.close(io);

    var progress = try Progress.init(io, arena.allocator(), try testCache(arena.allocator(), &tmp));
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "f/in0", .{}));
    try tmp.dir.access(io, "f/in1", .{});
    try tmp.dir.access(io, "f/crash", .{});
    try tmp.dir.access(io, "f/0123abcd/0", .{});
    try tmp.dir.access(io, "v/0123", .{});
    try progress.sample(io);
    try std.testing.expect(progress.stalledFor(io) != null);
}
