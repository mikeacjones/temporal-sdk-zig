//! The memory bounds of `zig build test`'s heavy compiles, and the arithmetic that schedules
//! them under a memory limit. build.zig imports this file (std only, no I/O, so its tests run
//! as an ordinary test root, `build-memory`).
//!
//! Why: CI's aarch64-linux unit-test jobs run on a self-hosted runner whose container has
//! `--memory 16g` (.github/runners/linux-arm64/runner.sh). The build runner budgets steps
//! against the machine's memory, which inside that container is the Docker VM's, so it ran the
//! unit-test root's compile beside the conformance-harness, -runner and -replay compiles and
//! the kernel killed the compiler (`process terminated with signal KILL`). build.zig now
//! declares each heavy compile's bound as its `max_rss`, scaled so that the bounds running at
//! once stay under the limit less `reserve_mib` (`Budget.claim`), and the build runner queues
//! a compile until its claim fits.
//!
//! Measurement record, 2026-12-04, on commit 30300691d0 (main), on the factory's Apple M4 Max
//! Mac (aarch64-macos, 128 GiB) and in an aarch64 Linux container on it
//! (zig-linux-test:zig0.17.1-rust1.95-aarch64-2, Docker VM of 47 GiB, 16 CPUs, no memory
//! limit), each run after appending a nonce comment to src/temporal.zig so every compile that
//! reaches the SDK ran. Each compile's exact peak RSS, in MiB, from the build runner's
//! "memory usage peaked at … (<n> bytes)" line under a 1-byte max_rss:
//!
//!   compile                 linux-gnu        linux-musl       macos
//!                           Debug    Safe    Debug    Safe    Debug    Safe
//!   test (unit-test root)    5217   10105     5199   10299     4270    8093
//!   readme-examples          2645    4999     2704    5072     2203    4023
//!   conformance-replay       2396    4131     2429    4224     1964    3321
//!   conformance-harness      1860    3004     1882    3188     1569    2478
//!   conformance-runner       1753    2697     1728    2738     1511    2102
//!   replay-malformed         1074    2019     1070    2071     1034    1603
//!   worker-exits              991    1620      963    1672      917    1337
//!   fuzz-targets              793    1532      844    1626      688    1302
//!   alloc-failures            758    1403      814    1481      813    1162
//!   samples-runner (largest
//!     other SDK compile)      497     835      528     893      523     697
//!   contrib-opentelemetry-
//!     tests (nested build)    761    1547      810    1624      691    1203
//!
//! The whole `zig build test` graph as CI runs it (`zig build test [-Dtarget=aarch64-linux-musl]
//! -Doptimize=<mode> --test-timeout 10m --summary all`), the container cgroup's memory.peak
//! with no memory limit and no bounds: gnu ReleaseSafe 13949 MiB, musl ReleaseSafe 12308 MiB,
//! gnu Debug 8009 MiB, musl Debug 9105 and 8366 MiB (two runs). Against the runner's 16384 MiB
//! that leaves under 2.5 GiB, and the peak depends on which compiles the runner happens to
//! overlap: CI's kills (main 562a888 musl ReleaseSafe, PR #596, PR #622 gnu ReleaseSafe) and
//! test-linux's (musl Debug at 7364 MiB, musl ReleaseSafe at 16794 MiB) are that overlap.
//!
//! `reserve_mib`: an unlimited container running the gnu ReleaseSafe command with this
//! file's bounds and `-Dmemory-limit=16384`, sampled once a second (962 samples): beside the
//! bounded compiles, what nothing claims (test binaries and their dev servers, cargo's check,
//! light compiles) held at most 896 MiB of anonymous memory, and the cgroup's memory.current
//! less the bounded compiles' RSS, page cache included, at most 3027 MiB. 3072 covers that.
//! An earlier sample of 5129 MiB "unbounded" was conformance-replay and -runner compiles,
//! which pass their arguments in an args file and so were not recognised by name, and the
//! nested build's contrib-opentelemetry-tests compile, which the nested Run step's claim
//! covers. The bounded compiles together peaked at 10093 MiB (the unit-test root alone), the
//! cgroup's memory.peak at 12171 MiB. The unit-test root's ReleaseSafe bound plus the reserve,
//! 13056 + 3072 = 16128 MiB, fits the runner's 16384: no schedule could fit a larger root.
//!
//! Before and after, a container with `--memory 16g` running CI's command with a nonce:
//!
//! - Before (commit 30300691d0, no bounds): not reproduced locally in 3 runs under
//!   --memory 16g. gnu ReleaseSafe, 1 run: completed, memory.peak 10678 MiB (no anon
//!   samples). musl ReleaseSafe, 2 runs: completed, memory.peak 16384 MiB (at the limit,
//!   reclaimed page cache, not killed; no anon samples) and 12339 MiB with the largest anon
//!   sample 11614 MiB (the unit-test root, readme-examples, fuzz-targets and conformance-replay
//!   compiling at once). CI's kills on the same runner limit are the evidence of the cause.
//! - After (this table, reserve 3072):
//!   five in a row each, all exit 0, 147/147 steps, 1592/1603 tests passed (11 skipped), no
//!   bound exceeded, none killed. memory.peak / largest anon sample in MiB: gnu ReleaseSafe
//!   11685/10049, 12679/10092, 12363/10125, 11761/10117, 12350/10083; musl ReleaseSafe
//!   12746/10152, 12362/10134, 12245/10173, 12872/10257, 12824/10235.
//!
//! Re-measuring (when a step prints "exceeding the declared upper bound", or before raising
//! the code's size a lot): in an aarch64 Linux container with no memory limit, and on a Mac,
//! temporarily make `budgetCompileMemory` in build.zig set `step.max_rss = 1` on every Compile
//! step it visits, append a comment to src/temporal.zig, and run CI's command for gnu and musl
//! in Debug and ReleaseSafe. Every compile then prints its exact peak. A row is the largest
//! peak across aarch64-linux-gnu, aarch64-linux-musl and aarch64-macos, times 1.25, rounded up
//! to the next 256 MiB; `sdk_default` is that of the largest compile that reaches the SDK and
//! is not listed; every compile at or above 1024 MiB in either mode gets a row. x86_64 cannot
//! be measured locally: CI's x86_64 rows print each step's MaxRSS in `--summary all`; raise a
//! row from there if one of them exceeds its bound.

const std = @import("std");

const mib_bytes: u64 = 1024 * 1024;

/// Upper bounds, in MiB, of one compile step's peak RSS, by optimize mode.
pub const Bound = struct { debug: u32, safe: u32 };

/// One row per heavy compile of `zig build test`, keyed by the Compile step's artifact name
/// (`Compile.name`).
pub const Listed = struct { name: []const u8, bound: Bound };

/// The bounds, from the measurement in this file's header. A compile whose peak passes its
/// bound prints "memory usage peaked at …, exceeding the declared upper bound" under its step,
/// which the summary marks `failure`; in Zig 0.17.1 the step still counts as succeeded and
/// `zig build` exits 0 (checked 2026-12-04: the 1-byte measurement runs above ended "145/145
/// steps succeeded" with exit status 0), so the line is a tripwire to read, not a failed
/// build. The fix is to re-measure as the header says and raise the row, never to delete it:
/// without its row a heavy compile runs unbounded beside the others and the kernel kills one.
pub const listed: []const Listed = &.{
    .{ .name = "test", .bound = .{ .debug = 6656, .safe = 13056 } },
    .{ .name = "readme-examples", .bound = .{ .debug = 3584, .safe = 6400 } },
    .{ .name = "conformance-replay", .bound = .{ .debug = 3072, .safe = 5376 } },
    .{ .name = "conformance-harness", .bound = .{ .debug = 2560, .safe = 4096 } },
    .{ .name = "conformance-runner", .bound = .{ .debug = 2304, .safe = 3584 } },
    .{ .name = "replay-malformed", .bound = .{ .debug = 1536, .safe = 2816 } },
    .{ .name = "worker-exits", .bound = .{ .debug = 1280, .safe = 2304 } },
    .{ .name = "fuzz-targets", .bound = .{ .debug = 1280, .safe = 2048 } },
    .{ .name = "alloc-failures", .bound = .{ .debug = 1024, .safe = 2048 } },
    // In test's graph only inside the nested `zig build test-opentelemetry -Dopentelemetry=true`
    // (and when that is run by hand), which schedules it under its own -Dmemory-limit.
    .{ .name = "contrib-opentelemetry-tests", .bound = contrib_opentelemetry_tests },
    // Measured 2026-12-08 on the factory's Mac only: peaks of 1621 MiB (Debug) and 2849 MiB
    // (ReleaseSafe). The Linux peaks are estimated from readme-examples' Linux/macOS ratio
    // (1.2 Debug, 1.26 ReleaseSafe), then given the margin; re-measure on Linux as above.
    .{ .name = "contrib-workflowstreams-tests", .bound = .{ .debug = 2560, .safe = 4608 } },
    // Measured 2026-12-26 on aarch64-linux-gnu (`zig build test-gcp-cloudrun --summary all`):
    // MaxRSS ~2 GiB (Debug) and ~4 GiB (ReleaseSafe), rounded up with margin.
    .{ .name = "contrib-gcp-cloudrun-tests", .bound = .{ .debug = 3072, .safe = 5632 } },
    // Measured 2026-12-27 on aarch64-linux-gnu (1-byte bound measurement):
    // peaks of 849 MiB (Debug) and 1675 MiB (ReleaseSafe), * 1.25 rounded up to 256 MiB.
    .{ .name = "contrib-aws-secrets-manager-tests", .bound = .{ .debug = 1280, .safe = 2304 } },
    // Measured 2026-12-27 on aarch64-linux-gnu (max_rss = 256): peaks of 3123 MiB (Debug) and
    // 5989 MiB (ReleaseSafe), times 1.25 rounded up to the next 256 MiB.
    .{ .name = "samples-dispatch", .bound = .{ .debug = 4096, .safe = 7680 } },
};

/// The bound of a compile that reaches src/temporal.zig through its module imports and is not
/// in `listed`: covers individual sample test and executable compiles (measured up to 2248 MiB
/// Debug / 4251 MiB ReleaseSafe on aarch64-linux-gnu for opentelemetry-v2-workflow_test.zig,
/// and up to 2.99 GB Debug across all samples) with the 1.25x margin rounded up to 256 MiB.
pub const sdk_default: Bound = .{ .debug = 3584, .safe = 5888 };

/// What the steps with no bound hold together at the build's peak (light compiles, running test
/// binaries and their dev servers, cargo's check, page cache counted by a cgroup), in MiB.
pub const reserve_mib: u32 = 3072;

/// What the nested `zig build test-opentelemetry -Dopentelemetry=true` is allotted, in MiB, by
/// optimize mode: its largest compile's bound plus `reserve_mib`.
pub const nested_test_opentelemetry: Bound = .{
    .debug = contrib_opentelemetry_tests.debug + reserve_mib,
    .safe = contrib_opentelemetry_tests.safe + reserve_mib,
};

/// The nested build's largest compile: peaks of 810 MiB (Debug) and 1624 MiB (ReleaseSafe).
const contrib_opentelemetry_tests: Bound = .{ .debug = 1024, .safe = 2048 };

/// The bound of the compile named `name`: its row in `listed`, else `sdk_default` when it
/// reaches the SDK, else none (a light compile, which the reserve covers).
pub fn boundFor(name: []const u8, reaches_sdk: bool) ?Bound {
    for (listed) |row| {
        if (std.mem.eql(u8, row.name, name)) return row.bound;
    }
    return if (reaches_sdk) sdk_default else null;
}

/// `bound` for a compile in `optimize` mode, in MiB. The release modes share the ReleaseSafe
/// column: only ReleaseSafe is measured, and it is the largest of them.
pub fn mib(bound: Bound, optimize: std.builtin.Optimize) u64 {
    return switch (optimize) {
        .debug => bound.debug,
        .safe, .fast, .small => bound.safe,
    };
}

/// The memory a build schedules its bounded compiles under. `limit` and `machine` are in bytes.
pub const Budget = struct {
    /// What the build runner budgets the claims against: `std.process.totalSystemMemory()`,
    /// its default `--maxrss`.
    machine: u64,
    /// What the bounded steps may hold at once: the limit less `reserve_mib` for the unbounded
    /// steps beside them, but never less than half the limit, so that a small limit still runs
    /// one large compile at a time instead of none.
    usable: u64,

    pub fn init(machine: u64, limit: u64) Budget {
        const capped = @min(limit, machine);
        const reserve = @as(u64, reserve_mib) * mib_bytes;
        return .{ .machine = machine, .usable = @max(capped -| reserve, capped / 2) };
    }

    /// The max_rss to declare for a step bounded by `bound_bytes`, so that the build runner,
    /// which starts a step only while the running claims sum to at most `machine`, keeps the
    /// running bounds under `usable`: each bound is scaled by machine / usable. Never more than
    /// `machine`, which the runner would refuse up front, and never less than the bound unless
    /// clamped to `machine`, so a correct bound never trips the runner's "exceeding the declared
    /// upper bound" check. The runner keeps a max_rss in units of `max_rss_unit` bytes in a
    /// u32 (std.Build.Configuration.MaxRss), dropping the remainder, so a claim is rounded up to
    /// a whole unit and the clamp is `machine` rounded down to one, and at most `max_rss_most`.
    pub fn claim(budget: Budget, bound_bytes: u64) u64 {
        const ceiling = @min(budget.machine, max_rss_most) / max_rss_unit * max_rss_unit;
        if (budget.usable == 0) return ceiling;
        const scaled = std.math.divCeil(u128, @as(u128, bound_bytes) * budget.machine, budget.usable) catch unreachable;
        const rounded = std.math.divCeil(u128, scaled, max_rss_unit) catch unreachable;
        return @intCast(@min(rounded * max_rss_unit, ceiling));
    }
};

/// The granularity, in bytes, of a max_rss as the build runner keeps it.
pub const max_rss_unit = 256;
/// The largest max_rss the build runner can keep: a u32 count of `max_rss_unit`s. Its
/// conversion panics on more, so on a machine with more memory no claim is above this.
pub const max_rss_most: u64 = @as(u64, std.math.maxInt(u32)) * max_rss_unit;

/// Parses a cgroup v2 memory.max ("max\n" -> null, "17179869184\n" -> bytes) or a v1
/// memory.limit_in_bytes file; null for text that is not a number.
pub fn parseCgroupLimit(text: []const u8) ?u64 {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    return std.fmt.parseInt(u64, trimmed, 10) catch null;
}

/// The path after "0::" in /proc/self/cgroup's text, or null (cgroup v1 or unreadable).
pub fn parseCgroupV2Path(proc_self_cgroup: []const u8) ?[]const u8 {
    var lines = std.mem.tokenizeScalar(u8, proc_self_cgroup, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "0::")) return std.mem.trimEnd(u8, line["0::".len..], " \r");
    }
    return null;
}

const gib = 1024 * mib_bytes;

/// What `claim` should return: ceil(bound * machine / usable), rounded up to a whole
/// `max_rss_unit`, at most `machine` rounded down to one.
fn expectedClaim(budget: Budget, bound: u64) u64 {
    const ceiling = @min(budget.machine, max_rss_most) / max_rss_unit * max_rss_unit;
    const scaled = (@as(u128, bound) * budget.machine + budget.usable - 1) / budget.usable;
    const rounded = (scaled + max_rss_unit - 1) / max_rss_unit * max_rss_unit;
    return @intCast(@min(rounded, ceiling));
}

test "claim at limit == machine scales the bound by machine / (machine - reserve)" {
    const machine = 64 * gib;
    const budget: Budget = .init(machine, machine);
    try std.testing.expectEqual(machine - @as(u64, reserve_mib) * mib_bytes, budget.usable);
    const bound = 8 * gib + 1;
    const got = budget.claim(bound);
    try std.testing.expectEqual(expectedClaim(budget, bound), got);
    try std.testing.expect(got > bound);
    try std.testing.expectEqual(@as(u64, 0), got % max_rss_unit);
}

test "claim at limit < machine keeps the running bounds under the limit less the reserve" {
    // Docker's VM on the factory's Mac, and the self-hosted runner's --memory 16g.
    const machine = 49243244 * 1024;
    const limit = 16 * gib;
    const budget: Budget = .init(machine, limit);
    try std.testing.expectEqual(limit - @as(u64, reserve_mib) * mib_bytes, budget.usable);
    const bound = 5 * gib + 3;
    try std.testing.expectEqual(expectedClaim(budget, bound), budget.claim(bound));
    // Bounds that fit in usable together claim at most machine together, so the runner may
    // run them at once; bounds that do not fit claim more, so it runs them in turn.
    const third = budget.usable / 3 / max_rss_unit * max_rss_unit;
    try std.testing.expect(budget.claim(third) * 3 <= machine);
    try std.testing.expect(budget.claim(budget.usable / 2) + budget.claim(budget.usable / 2 + mib_bytes) > machine);
}

test "claim is clamped to machine" {
    const budget: Budget = .init(16 * gib, 8 * gib);
    try std.testing.expectEqual(@as(u64, 16 * gib), budget.claim(15 * gib));
    try std.testing.expectEqual(@as(u64, 16 * gib), budget.claim(std.math.maxInt(u64)));
    // Rounded down to a whole unit, which the runner keeps exactly.
    const odd: Budget = .init(16 * gib + 100, 16 * gib + 100);
    try std.testing.expectEqual(@as(u64, 16 * gib), odd.claim(16 * gib));
    // A limit above the machine counts as the machine.
    const over: Budget = .init(16 * gib, std.math.maxInt(u64));
    try std.testing.expectEqual(Budget.init(16 * gib, 16 * gib), over);
    // No claim is above what the runner can keep, and no u64 overflows.
    const huge: Budget = .init(std.math.maxInt(u64), std.math.maxInt(u64));
    try std.testing.expectEqual(max_rss_most, huge.claim(std.math.maxInt(u64)));
    try std.testing.expectEqual(max_rss_most, huge.claim(max_rss_most + 1));
}

test "claim with reserve >= limit uses half the limit" {
    const limit = @as(u64, reserve_mib) * mib_bytes;
    const budget: Budget = .init(64 * gib, limit);
    try std.testing.expectEqual(limit / 2, budget.usable);
    try std.testing.expectEqual(@as(u64, 64 * gib), budget.claim(limit / 2));
    try std.testing.expectEqual(expectedClaim(budget, limit / 4), budget.claim(limit / 4));
    const tiny: Budget = .init(64 * gib, 1);
    try std.testing.expectEqual(@as(u64, 0), tiny.usable);
    try std.testing.expectEqual(@as(u64, 64 * gib), tiny.claim(1));
}

test "parseCgroupLimit" {
    try std.testing.expectEqual(@as(?u64, null), parseCgroupLimit("max\n"));
    try std.testing.expectEqual(@as(?u64, 17179869184), parseCgroupLimit("17179869184\n"));
    // cgroup v1's "unlimited", which the min with the machine's memory absorbs.
    try std.testing.expectEqual(@as(?u64, 9223372036854771712), parseCgroupLimit("9223372036854771712\n"));
    try std.testing.expectEqual(@as(?u64, null), parseCgroupLimit("16g\n"));
    try std.testing.expectEqual(@as(?u64, null), parseCgroupLimit(""));
    try std.testing.expectEqual(@as(?u64, null), parseCgroupLimit("-1\n"));
}

test "parseCgroupV2Path" {
    try std.testing.expectEqualStrings("/", parseCgroupV2Path("0::/\n").?);
    try std.testing.expectEqualStrings("/user.slice/user-1000.slice/session-3.scope", parseCgroupV2Path("0::/user.slice/user-1000.slice/session-3.scope\n").?);
    try std.testing.expectEqual(@as(?[]const u8, null), parseCgroupV2Path("12:memory:/docker/abc\n11:cpu,cpuacct:/docker/abc\n1:name=systemd:/docker/abc\n"));
    try std.testing.expectEqual(@as(?[]const u8, null), parseCgroupV2Path(""));
}

test "boundFor and mib" {
    for (listed) |row| try std.testing.expectEqual(row.bound, boundFor(row.name, false).?);
    try std.testing.expectEqual(sdk_default, boundFor("a-compile-not-listed", true).?);
    try std.testing.expectEqual(@as(?Bound, null), boundFor("a-compile-not-listed", false));
    const bound: Bound = .{ .debug = 3, .safe = 5 };
    try std.testing.expectEqual(@as(u64, 3), mib(bound, .debug));
    try std.testing.expectEqual(@as(u64, 5), mib(bound, .safe));
    try std.testing.expectEqual(@as(u64, 5), mib(bound, .fast));
    try std.testing.expectEqual(@as(u64, 5), mib(bound, .small));
}

test "the contrib-opentelemetry-tests compile's bound covers its measured peak with the margin" {
    // The header's measurement: this compile reaches the SDK, is not in `listed`, and peaked at
    // 810 MiB in Debug and 1624 MiB in ReleaseSafe (aarch64-linux-musl). Under
    // -Dopentelemetry=true it is in test's graph and gets this bound, so a bound below its peak
    // times 1.25, rounded up to the next 256 MiB, prints "exceeding the declared upper bound"
    // (seen in an aarch64 Linux container: peaked at 1611718656 bytes against 1433768448).
    const bound = boundFor("contrib-opentelemetry-tests", true).?;
    try std.testing.expect(bound.debug >= 1024);
    try std.testing.expect(bound.safe >= 2048);
}

test "samples-dispatch and sample compile bounds cover measured peaks and fit a 16 GiB container" {
    // Measured 2026-12-27 on aarch64-linux-gnu: samples-dispatch peaked at 3123 MiB (Debug) and
    // 5989 MiB (ReleaseSafe); opentelemetry-v2-workflow_test.zig peaked at 2248 MiB (Debug) and
    // 4251 MiB (ReleaseSafe). Bounds must clear 1.25x rounded up to 256 MiB and stay within a
    // 16 GiB container's usable memory.
    const dispatch = boundFor("samples-dispatch", true).?;
    try std.testing.expectEqual(dispatch, boundFor("samples-dispatch", false).?);
    try std.testing.expect(dispatch.debug >= 4096);
    try std.testing.expect(dispatch.safe >= 7680);

    const sample_default = boundFor("helloworld-helloworld_test.zig", true).?;
    try std.testing.expectEqual(sdk_default, sample_default);
    try std.testing.expect(sample_default.debug >= 3072);
    try std.testing.expect(sample_default.safe >= 5376);

    const budget: Budget = .init(64 * gib, 16 * gib);
    try std.testing.expect(mib(dispatch, .safe) * mib_bytes <= budget.usable);
    try std.testing.expect(mib(sample_default, .safe) * mib_bytes <= budget.usable);
}
