# Contributor guidance for `temporal-sdk-zig`

This repository is an unofficial Temporal SDK for Zig, built on Temporal's Rust Core SDK. It is a standalone, Zig-first SDK: it aims for feature parity with Temporal's other SDKs, with every feature expressed the Zig way rather than copied from another language. PARITY.md explains how parity is measured, maps every feature that more than one of Temporal's official SDKs offers to this SDK's status (supported, partial, missing, or not applicable) with its release stage, and lists the samples; it is the only file that names other SDKs, apart from `samples/README.md` and the `.cross` fields of `sample.zon`, which describe how `zig build samples-cross` pairs the samples with samples-go. Use this document as the quick reference for coding-agent work and pull requests. Task tracking with beads is described in `CLAUDE.md`.

## Requirements for coding agents

- Use the Zig version in `build.zig.zon` (`minimum_zig_version`, currently 0.17.1).
- Check standard library APIs against the installed source, not memory. Zig's `std` changes between releases (`std.Io`, the build system, and reflection all changed recently). Find it with `zig env` (`std_dir`).
- Use `zig build` steps for checks and tests:
  - `zig build test` runs the unit tests and builds the Rust core with cargo when needed.
  - `zig build test -Doptimize=ReleaseSafe` is required for changes to the workflow runtime, fibers, or the bridge. Fiber code has failed only under optimization before.
  - `zig build fmt` checks formatting.
  - `zig build samples-test` builds the samples and validates them against a dev server.
  - `zig build samples-cross` pairs each sample whose `sample.zon` declares `.cross` with its samples-go counterpart (the Go starter with the Zig worker, and the Zig starter with the Go worker) against a dev server of its own on 127.0.0.1:7233. It needs the Go toolchain, network on the first run (to fetch samples-go and its Go modules), and a free port 7233; `samples/README.md` lists the pairings that cannot run and why. No other step needs Go.
  - `zig build readme-check` checks that README.md's code blocks equal their regions in `examples/readme/` (`zig build test` runs that comparison too) and runs `scripts/parity-check-test.sh` and `scripts/parity-check.sh`, and `scripts/test-server-version-check.sh` (with its tests, `scripts/test-server-version-check-test.sh`), which fails when the release README.md names as the default test server, "(<tag> in this release)", isn't build.zig's `verified_test_server_version`; `zig build readme` rewrites the code blocks.
  - `scripts/check-core-version.sh` checks that the sdk-core pin, the cargo workspace in `deps/`, and the proto list agree.
  - `.review/reports.sh [--base <ref>] [--quick] [--all]` writes the review reports for a change into `.review/out/`: the diff, the checks above, and the scanners' output. Reviewers read `INDEX.txt` there before the code. `.review/install.sh` installs the scanners.
  - `scripts/parity-check.sh` checks PARITY.md's feature table: known statuses and stages, README.md anchors and sample directories that exist for supported rows, a bead ID or `unfiled` for partial and missing rows, and the `GA, deferred` stage (a GA feature the owner deferred past the first release) only on a partial or missing row with a bead ID. README.md anchors come from `scripts/github-anchors.awk`, which reads only plain top-level `#` headings and fails the check on any README.md construct that could create or hide a heading in a way it doesn't model (keep README.md's headings, fences, and comments plain and at column 0). It prints the GA features still partial or missing that the first release needs, and the deferred ones under their own heading. `zig build readme-check` runs it and its tests (`scripts/parity-check-test.sh`), and CI's check job runs `zig build readme-check`; run it locally after changing PARITY.md or README.md's headings (or run `sh scripts/parity-check-test.sh` and `sh scripts/parity-check.sh` directly).
  - `scripts/changelog-check.sh [<base>]` checks the changelog fragments, and the commits since `<base>` for a fragment or trailer; `scripts/changelog-test.sh` tests the changelog scripts.
  - See [Correctness commands](#correctness-commands) for the checks and reports available in a checkout.
- In a root checkout, the first `zig build test` fetches open-telemetry/opentelemetry-zig (the lazy dependency `opentelemetry`, with its own dependencies) for the `contrib/opentelemetry` tests, so it needs network once; a package that depends on the SDK fetches it only with `-Dopentelemetry`.
- For focused tests, use `-Dtest-filter` (repeatable): `zig build test -Dtest-filter="fibers interleave"`.
- A test still running after `-Dtest-hang-report=<seconds>` (default 300) prints its name and every thread's stack and goes on running; see [Hang reports](#hang-reports).
- Use `std.testing.allocator` in tests so leaks fail them. `zig build test` also runs the `zig build test-allocators` scan of the tree, so a test that allocates through another allocator fails it. Avoid fixed sleeps in tests: wait on the condition itself.
- Keep comments sparse. Comments explain non-obvious reasons, invariants, and ownership, not what the code already says.
- Error messages must be actionable: include the operation, option, input, or state that helps the caller diagnose the problem.
- Don't add abstractions for one-off helpers. Follow the style of the file you are changing.
- Behavior changes need tests. A user-facing feature also needs its README.md section and its samples (see below).
- Don't hand-edit generated files. Regenerate them:
  - `src/proto/` and `src/proto.zig`: `zig build gen-proto`
  - `deps/protos.zig`: `scripts/list-protos.sh`
  - `src/bridge_abi.txt`: `scripts/update-abi-snapshot.sh`, after reviewing the header change
- Keep `deps/Cargo.toml`'s `[workspace.*]` tables identical to `deps/sdk-core/Cargo.toml`, and `deps/rust-toolchain.toml` equal to sdk-core's. The check script enforces both.

## Building and testing

```bash
zig build test
zig build test -Doptimize=ReleaseSafe
zig build fmt
zig build samples-test
zig build readme-check
scripts/check-core-version.sh
scripts/changelog-test.sh
scripts/changelog-check.sh origin/main
```

A clean build of the Rust core takes a minute or two; later builds reuse `.zig-cache/cargo-target`. Pass `-Dcore-lib=<path>` to link a prebuilt core library instead (the header still comes from the submodule), `-Dcore-bundle=<dir>` to link an extracted core bundle from `scripts/package-core-bundle.sh` (library and header), and `-Dprotoc=<path>` to override the pinned `protoc` that cargo uses. Without the submodule and either option, build.zig links the bundle that build.zig.zon pins as `core-<CORE_VERSION>-<target>`, and fails naming the target if there is none. `.github/workflows/core-bundles.yml` builds and publishes the bundles.

Moving to a new sdk-core release follows [docs/core-bump.md](docs/core-bump.md), and releases follow [docs/releasing.md](docs/releasing.md).

### Hang reports

`zig build test` runs the unit tests, `readme-examples`, `conformance-harness`, `conformance-runner` and `conformance-replay` through the project's test runner, `tools/test_runner/main.zig`. When one test has run for `-Dtest-hang-report=<seconds>` (default 300, half of CI's `--test-timeout 10m`), the runner prints a report to stderr: the test's name, the elapsed time, and the stack of every thread in the process. It goes to the stderr the process had when the runner started (a close-on-exec copy of file descriptor 2 taken before any test runs), so a test that points fd 2 elsewhere, as `EphemeralServer`'s `.discard` output does (at an unlinked temporary file, or `/dev/null`) while a dev server downloads and starts, still gets its report seen. `-Dtest-hang-report=0` turns it off. The report only prints: the test goes on, and passes if it finishes. With `--test-timeout`, a test that never finishes is then killed, and the build runner's `'<test>' timed out after <d> with stderr:` error shows the report. Each test is reported at most once. Other test binaries (the tool tests, the fuzz binaries, `zig build tsan`, `zig build alloc-failures` and the samples' tests) use Zig's runner and have no report.

A report looks like this. Every line the runner writes starts with `test-hang-report: `, and the frames between them are as `std.debug` prints a stack trace:

```text
test-hang-report: 'worker.test.a heartbeating activity canceled by its workflow sees the cancel and reports canceled' is still running after 300s; the stacks of its 14 threads follow
test-hang-report: thread 1 of 14, id 81234, "main" (running the test):
<frames>
test-hang-report: thread 2 of 14, id 81240, "tokio-runtime-w":
<frames>
test-hang-report: thread 3 of 14, id 81241: did not stop within 1s; stack not shown
test-hang-report: thread 14 of 14, id 81299, "hang-report" (this report's watchdog; stack not shown)
test-hang-report: end of the report for 'worker.test.a heartbeating activity canceled by its workflow sees the cancel and reports canceled'
```

The id is the Linux thread id, or on macOS the one `pthread_threadid_np` gives (as `sample` and lldb show it). The name is left out when a thread has none. The thread running the test comes first, then the others in the order the OS lists them. On Linux, a `did not stop within 1s` row also gives the thread's scheduler state and whether SIGURG is pending for it or blocked by it, from `/proc/self/task/<tid>/status`. A row can also say `exited before its stack was read`, `not a POSIX thread; stack not shown` (macOS), `cannot be signaled (errno N); stack not shown` when sending SIGURG fails for another reason (on macOS most reports have such rows, errno 45, for the system's workqueue threads), or end the list with `N more threads not shown` after 512 threads; a stack shows at most 64 frames. Stacks come from SIGURG sent to each thread in turn (`tools/test_runner/hang_report.zig`), on Linux and macOS (aarch64 and x86_64); elsewhere the report says `thread stacks are not available on this OS`. While a thread is frozen, the report only walks its frame pointers (which Zig keeps in Debug and ReleaseSafe), reading each frame record through the kernel (`process_vm_readv` on Linux, `mach_vm_read_overwrite` on macOS), so it takes no lock a frozen thread could hold and cannot fault on a bad frame. A frame compiled without a frame pointer (in some C or Rust code) ends a trace early, shown as `(additional stack frames may have been skipped...)`. Symbols are looked up only after every thread runs again, and each row is formatted before stderr is locked. The report waits at most 1 s for a lock another thread may hold: if std's stderr lock stays taken, it says so and writes the rest without it; if std.debug's symbol lock does, it says so and the stacks that follow are bare addresses. Since std takes that lock inside each lookup, for every frame, the rows are formatted and written by a helper thread whose lookups use an Io that records each futex wait. The helper names itself `hang-report-sym`, so the name shows on macOS (in `sample` and lldb), where only the calling thread can name itself, as well as on Linux. When its futex waits during the report add up to 1 s, counting the one in progress, the watchdog writes the rest of the report itself, with bare addresses, and the helper writes nothing more. A thread that keeps taking and releasing the lock, for example one printing stack traces in a loop, therefore holds the report up by at most 1 s in all, whatever the number of threads and frames. Workflow coroutines run on fiber stacks of their own, which the report does not show.

`tools/test_runner/main.zig` is a copy of Zig 0.17.1's `lib/compiler/test_runner.zig` with each change marked `// temporal-sdk-zig:`. On a Zig upgrade, copy the new upstream file over it and reapply the marked changes. It is left out of `zig build lint`, `zig build dupes`, the test-allocators scan, and the review reports' ast-check and zlint (`.review/reports.sh`) so it stays close to upstream; zlint reports upstream's `try` in a function that returns a bare error set as `homeless-try`, which Zig accepts. Nine cases in `zig build test` check the report against the fixtures in `tools/checks/fixtures/hang_report/`: `check hang report names a waiting test`, `check hang report names a test while stderr is held`, `check hang report names a test whose stderr is redirected`, `check hang report thread that goes on before its unwind passes`, `check hang report finishes when the symbol lock is taken during its lookup` and `check hang report finishes while another thread keeps taking and releasing the symbol lock` (run by `tools/checks/hang_report.zig`), `check hang report slow test passes`, `check hang report allocating test passes`, and `check hang report off`. None of them depends on when the report starts: each matches the report's first line without its elapsed seconds, and each fixture that must be reported goes on only once the report's SIGURG handler has run on its threads and returned, so a stall of the whole process, which makes the report late and its elapsed time larger, does not fail them. A fixture that needs a thread to have SIGURG blocked on it uses `pthread_sigmask`: on macOS `sigprocmask` changes the mask of every thread, even one waiting in `sigsuspend`. In the build runner's mode the runner also prints `'<test name>' failed with error.<ErrorName>` to stderr before a failed test's error return trace, because a ReleaseSafe trace can name the wrong source line; `check test runner names a failed test's error` (`tools/checks/test_failure_name.zig`, fixture `tools/checks/fixtures/test_runner/fails.zig`) speaks the build runner's protocol to check it.

## Correctness commands

`addCheckSteps` in build.zig adds these commands in a checkout. Programs, fixtures, and allow-lists live under `tools/checks/`. Exit code 0 means the tool ran successfully, 1 means a check found a problem or the tool could not run, and 2 means the arguments were invalid. Run times are measurements, not limits.

`zig build test` runs `check worker exits` (tools/checks/worker_exits.zig) under time-limit with a 480 s limit. Against one dev server, it sweeps the ways `worker.Worker.run` can end before or while its poll loops start, for three worker shapes, `workflow-activity`, `workflow-activity-nexus` and `workflow-activity-sessions`, each iteration on a fresh Worker whose allocator is a `std.testing.FailingAllocator` checked for leaks after `deinit`. The `concurrency` sweep gives the Worker an Io that allows n `concurrent` calls, n = 0, 1, ..., until a run succeeds with nothing refused. The `allocation` sweep fails every allocation from the i-th on, i = 0, 1, ..., until a run sees no induced failure; `Worker.init`, registration and `run` may return only `error.OutOfMemory`, or `run` success once it had started. The `stop` sweep calls `stop` before `run` (index 0), then on `run`'s own thread at its k-th blocking Io call (`concurrent`, `await`, `futexWait`, `futexWaitUncancelable`, `sleep`), k = 1, 2, ..., until `run` parks in `await` with its loops running first; `run` must succeed. The `validation` sweep runs once on a namespace that doesn't exist and expects `error.ValidationFailed`. Every problem is one stderr line that starts `worker-exits: <shape> <sweep> <index>:`, naming the point: `<phase> did not return within 30 s` is a hang, where `<phase>` is the call the program was in (`Worker.init`, `registration`, `Worker.run`, `Worker.waitUntilRunning`, `Worker.stop` or `Worker.deinit`), after which the program stops the dev server and exits 1 at once; `<call> returned <result>, expected <allowed>` is a wrong result; `leaked <n> bytes in <m> allocations` is a leak. Wrong results and leaks don't stop the sweeps, so one run lists all of them. Exit 124 with time-limit's own `did not end within 480 s` line means the whole case ran past its limit (most likely the program's own hang report blocked while stopping the server). The case takes a few seconds; run the built `worker-exits` (no arguments) by hand to see on stdout the `worker-exits: <shape> <sweep> <index>` line before each iteration, the SDK's log records, and at the end `worker-exits: <shape> <sweep>: <count> iterations` for each sweep.

### `zig build alloc-failures`

Calls SDK functions that take an allocator with each of their allocations failing in turn: fail index 0, 1, 2, and so on, until a call ends with no induced failure. Every call that saw a failure must return `error.OutOfMemory`. A success, another error, or a leak fails the case, as does a case that sees fewer than 2 induced failures or reaches the cap of 20,000. Each problem prints one line naming the case and the fail index. A function that allocates into a caller's arena gets a `std.testing.FailingAllocator` between it and a fresh scratch arena, so every allocation fails once; a function that frees what it allocates runs through `std.testing.checkAllAllocationFailures`. The cases are in `src/alloc_failure.zig`, its top comment lists the functions covered, and the helper is `tools/checks/alloc_failures.zig`. A case is named by the function's path from `src` with dots, such as `converter.Header.fromEntries`. `-Dtest-filter=<text>` runs every case whose name contains the text: `-Dtest-filter=converter.toPayload` also runs `converter.toPayloads`, while `-Dtest-filter=converter.Header.fromEntries` runs exactly one.

`zig build test` compiles the cases, in its own optimize mode, but does not run them, so a case that stops compiling fails `zig build test`. It runs only the fixtures under `tools/checks/fixtures/alloc_failures/`, which check the helper itself.

To add a case, follow the top comment of `src/alloc_failure.zig`: a `test "<case>"` that builds its inputs with `std.testing.allocator` and calls `alloc_failures.run("<case>", .arena, <wrapper>, .{inputs...})`, where the wrapper takes the allocator first and fixes the comptime arguments. A finding that is not fixed with its case goes in `tools/checks/alloc_failures.zon` with its `case`, `bead`, and `reason`; a listed case that still fails passes quietly. An entry whose case no longer fails, or whose case no test names, fails the command.

- When to run: When changing a function a case calls, or adding a case.
- Run time: about 7.2 s for the whole command with all 32 cases (41 tests as the runner counts them) on the factory's Apple-silicon Mac, measured 2026-11-19: about 4 s compiling the test root and 2 s running the cases (first run about 64 s, most of it cargo building the Rust core).

### `zig build api`

Lists the public names reachable from `@import("temporal")` in byte order, with aliases under each path. The command takes no arguments. It lists names only, so signature changes do not show up. It includes the members of public error sets and omits the errors a function can return. It lists `temporal.proto` without expanding it. The list is for the machine running the build, regardless of `-Dtarget`. A public declaration that evaluates to `@compileError` prevents the lister from compiling.

- When to run: When reviewing a change to public declarations or re-exports.
- Run time: about 0.2 s on the factory's Apple-silicon Mac, measured 2026-11-18 (first run about 2.0 s).

### `zig build api-diff`

Compares the public names from `-Dbase=<ref>` with the working tree, including uncommitted changes. Pass `-Dhead=<ref>` to compare with a second commit. It prints `+ name` for additions and `- name` for removals, sorted by name, and exits successfully even when the lists differ. It requires a local Git repository. The same limits as `zig build api` apply, including names only and reflection for the host regardless of `-Dtarget`. Committed sources are compiled with the checkout's dependencies and core header, so a ref across an sdk-core bump may fail to compile.

- When to run: When reviewing which public names a branch adds or removes.
- Run time: about 0.3 s on the factory's Apple-silicon Mac, measured 2026-11-18 (first run about 6.7 s).

### `zig build dupes`

Reports repeated runs in hand-written Zig under `src`, `tools`, `examples`, `samples`, and `conformance` as `file:start-end` line ranges, longest first. It compares both token kind and exact text, including identifiers and literals, and ignores comments and whitespace between tokens. It leaves out `src/proto/`, `src/proto.zig`, `samples/dispatch.zig`, `tools/checks/fixtures/`, and `tools/test_runner/main.zig` (a copy of Zig's test runner). Directory walks also skip hidden directories, `zig-out`, and `zig-pkg`. The default minimum is 100 tokens. Set it with `-Ddupes-min-tokens=<n>`, or pass relative file and directory paths after `--` to limit the scan. Finding duplicates does not fail the command.

- When to run: When reviewing new code for copies of existing code.
- Run time: about 0.8 s on the factory's Apple-silicon Mac, measured 2026-11-18 (first run about 5.3 s).

### `zig build fuzz`

Runs the `failure_attributes`, `history_json`, `nexus_links`, `payload`, `protojson`, `search_attributes`, and `time_parse` targets with Zig's fuzzer. A panic or failed safety check, a leak, an error outside the declared set, or a failed round trip counts as a crash. The default box is 30 seconds per target. Set `-Dfuzz-seconds=<n>` to change it. Each target runs in two nested builds. The first builds the target and replays the corpus, and the second fuzzes until its deadline. A second run in the same checkout waits on `.zig-cache/fuzz.lock`. A run keeps the lock until every process of its nested builds has exited, the stopped fuzzer included, and fails if one is still running 30 seconds after it was stopped. Interrupting the command or killing its wrapper stops the nested build and fuzzer. Zig keeps the inputs it learns under `.zig-cache/f/`.

Crash inputs are saved under `zig-out/fuzz/<target>/crash-<8 hex digits>`. Copy the saved input into `src/fuzz/<target>/` and run `zig build test` to replay it. Every stream a target consumes, a saved crash file included, is at most `max_file_len` bytes (8256), so a corpus file may be up to that size, and all corpus files together up to 65536 bytes. A target draws at most 8192 slice bytes; the other 64 bytes are the budget for lengths, fixed-size values and eos bytes beside a full 8192-byte slice, and a target that draws less slice data may use more of the total for them. `src/fuzz/limits.zig` sets both, and the build stops at configuration when a file or the total is over. `tools/checks/fuzz.zon` lists the open bugs with their targets and the reason for each guard. `zig build test` fails for an entry without a guard.

- When to run: When changing code a target calls, or adding a target.
- Run time: about 4.1 min for the 7 targets at the default 30 s each (7 × 30 s of fuzzing plus builds and start-up) on the factory's Apple-silicon Mac, measured 2026-11-18 (first run about 5.1 min, with an empty local cache).

### `zig build lint`

Runs zlinter over hand-written Zig under `src`, `tools`, `examples`, `samples`, and `conformance`, excluding generated code, check fixtures, and `tools/test_runner/main.zig` (a copy of Zig's test runner). The rules are the `addRule` calls in the `lint` block of `addCheckSteps` in `build.zig`. Findings fail the step. Initialize `deps/sdk-core` with `git submodule update --init`, even if you pass `-Dcore-bundle` or `-Dcore-lib`. zlinter configures the build a second time with `zig build --print-configuration-path` and omits the outer command's `-D` options. Without the submodule or a default bundle pin for the host, that configuration stops with `no prebuilt core`. [docs/zlinter.md](docs/zlinter.md) records the rule evaluation.

- When to run: When changing hand-written Zig code or the lint rules.
- Run time: about 2.4 s on the factory's Apple-silicon Mac, measured 2026-11-18 (first run about 24 s with packages already fetched).

### `zig build test-allocators`

Scans test bodies in hand-written Zig under `src`, `tools`, `examples`, `samples`, and `conformance` for allocator names such as `page_allocator` and `FixedBufferAllocator`. Helpers defined outside test blocks are outside the scan's scope. It leaves out the same paths as `zig build dupes`. The ZON allow-list at `tools/checks/test_allocators.zon` has one entry per exempt test with a root-relative `file`, a `test_name` (the test's string or identifier, empty for an unnamed test), and a `reason`. Entries with no matching use fail the check. `zig build test` runs this scan too, as its `check test-allocators tree` step.

- When to run: When adding or changing tests or reviewing an allow-list entry; `zig build test` runs it every time.
- Run time: about 0.4 s on the factory's Apple-silicon Mac, measured 2026-11-18 (first run about 5.8 s).

### `zig build replay-malformed`

Replays generated malformed histories through `testing.WorkflowReplayer` with tools/checks/replay_malformed.zig, each in its own replay session on its own `std.heap.DebugAllocator`, followed in the same session by the unmodified history. `zig build test` runs the same program as the case `check replay malformed histories` under tools/checks/time_limit.zig. Besides four hand-made histories (`no-task-queue`, `unfinished-task`, `shifted`, `short`), whose `error.InvalidHistory` messages it checks, it generates mutations of src/testdata/helloworld_history.json, signal_history.json and local_activity_history.json, named `<file> <kind> <k>` with k the 1-based event position: `truncate-after`, `remove`, `shift-ids-from` (event k's ID and every later one plus 1), `take-next-id`, `clear-task-queue 1`, `clear-workflow-type 1`, `clear-workflow-execution-timeout 1`, `clear-started-attributes 1` and `task-started-past-end` (a workflow task started event's ID past the last event), 257 in all. A mutation passes when its replay returns within 10 s, nothing leaks, the result is a success or a `ReplayError` with a message, and the unmodified history after it replays cleanly.

To read a failure: the program prints `replay-malformed: <name>` before each case, so the last such line before an abort names the mutation. `<name> did not return within 10 s` is a hang; `<name>: leaked memory` and `<name>: the unmodified history did not replay after it` are the other findings. time-limit's exit 124 means the program itself stalled outside a case. Rerun one case with `zig build replay-malformed -- --only "<name>"` (a substring of the case names). Fix a finding in `replayProblem` in src/testing.zig, which rejects the history before the core sees it, as `error.InvalidHistory` with a message naming the problem, and add a changelog fragment under changelog/fixed/.

- When to run: When changing `WorkflowReplayer`, history decoding, or the core pin; `zig build test` runs it every time.
- Run time: about 2 s in Debug and under 1 s in ReleaseSafe on the factory's Apple-silicon Mac once built, measured 2026-11-23 (building it first takes up to a minute).

## Conformance

`addConformanceSteps` in build.zig adds three commands that run Temporal's cross-SDK features suite against this SDK. The suite is `temporalio/features` at the commit build.zig.zon pins as the lazy dependency `temporal_features`. Each command runs a nested `zig build <step> -Dconformance-suite=true`, and only the nested build fetches the suite. The first run needs network, for that fetch and for the dev server's download. The suite's own Go, TypeScript, and other harnesses are not used: the Zig versions of its features live in `conformance/features/`, and no Go toolchain is needed. The harness is `conformance/harness/` and the runner `conformance/runner/`. Run times are measurements, not limits: they were measured on 2026-11-24 on the factory's Mac (Apple M4 Max, 16 cores, 128 GB, macOS 27.2.1) in one fresh worktree of main at the commit that held all 79 written features (84 suite features, 5 not applicable, none unwritten; 73 passed and 6 failed on known SDK gaps), while other builds ran on the machine (load average 1.5 to 5). A repeat run is a run with the worktree's `.zig-cache` already filled by an earlier run of the same command; the figures are the range over two or three such runs. Only `zig build conformance` was also measured on a first run, with no `.zig-cache` in the worktree, which includes building the Rust core with cargo. Machine-wide caches were already warm: Zig's global package cache held the suite and the other dependencies, so nothing was downloaded; the dev server's Temporal CLI binary was already in `$TMPDIR`; and cargo's registry and the Rust toolchain were installed.

### `zig build conformance`

Starts a dev server on a free local port it picks itself (sdk-core downloads the Temporal CLI on the first run and caches it in the temporary directory), runs each written feature in a child process with a 240 s limit, and prints a table of every suite feature with the counts on stdout. A feature whose suite `config.json` lists run variants gets a dev server of its own for each variant. A feature that declares `.dev_server_args` also gets a dev server of its own (one per variant when it has variants), started with the shared server's arguments followed by its own. A feature whose suite `config.json` has `expectUnauthedProxyCount` or `expectAuthedProxyCount` gets an HTTP CONNECT proxy of its own on 127.0.0.1 (`conformance/runner/connect_proxy.zig`, which accepts no credentials or Basic `proxy-user:proxy-pass`, as `harness.Context.http_proxy_username` and `http_proxy_password` say); the feature reads its address from `ctx.http_proxy` and the dev server's from `ctx.address`, and a feature that passes still fails when the number of tunnels opened through the proxy without or with credentials differs from the config's. Logs go to standard error. `-Dfeature=<pattern>` (repeatable, `*` matches any run of characters) runs only the matching features, as in `zig build conformance -Dfeature='signal/*'`; a pattern that matches no suite feature fails the run.

The report is written to `zig-out/conformance/report.json` (under `--prefix` when one is given), and the previous one is removed first, also when the run fails. It is JSON with the fields `suite_commit`, `sdk_version`, `filter` (the `-Dfeature` patterns), `readme_only_directories` (the number of suite directories that hold only a README.md, which are not features), and `features`: one entry per suite feature (84), sorted by path in byte order, each with `path`, `status`, and, for `fail` and `not_applicable`, `message`. The statuses:

- `pass`: the Zig feature ran and passed.
- `fail`: the Zig feature failed, timed out, or could not run; `message` says why.
- `unwritten`: the suite has the feature and `conformance/features/` doesn't.
- `not_applicable`: `conformance/not_applicable.zon` lists it; `message` is the reason.
- `not_run`: written but excluded by `-Dfeature`. It appears only with `-Dfeature`.

The table on stdout ends with the count of each status and the report's path.

- When to run: After writing or changing a feature, or a change to the SDK that a written feature covers.
- Run time: about 2.5 min (139 to 151 s) on a repeat run, almost all of it running the features, the dev servers of their own included (first run about 202 s).

### `zig build conformance-check`

Runs `zig build conformance-map`'s check, then the whole suite as `zig build conformance` does (rewriting the same report), then compares the report with `conformance/parity_map.zon` and PARITY.md's feature table. The suite's table and progress go to standard error, so stdout holds only the finding lines and the counts line, and `zig build conformance-check > findings.tsv` captures them. Each line's fields are separated by one tab:

```
failing<TAB><row><TAB><feature><TAB><status>
uncovered<TAB><row>
unknown-row<TAB><row text><TAB><feature>
counts<TAB>failing=<n><TAB>uncovered=<n><TAB>unknown-row=<n>
```

- `failing`: a feature mapped to a PARITY.md row whose status is `supported` did not pass; `<status>` is its report status, such as `fail` or `unwritten`.
- `uncovered`: a `supported` row that no feature maps to. These lines are information and don't fail the command.
- `unknown-row`: a parity_map.zon entry names a row text PARITY.md's feature table lacks.
- `counts`: always the last line; `failing` counts lines, not rows.

Supported rows come first in table order, then the `unknown-row` lines by feature path. Rows that are partial, missing, or not applicable print nothing. The command exits non-zero when there is a `failing` or `unknown-row` line, and also, with nothing on stdout, when the map check fails, when the suite run fails, or when the report or PARITY.md's feature table cannot be read. A feature that fails doesn't fail the suite run: it reaches the comparison as a `fail` status. It takes no `-Dfeature`, and fails at once if given one. On main it exits non-zero while supported rows map to unwritten features, which is expected: each `failing ... unwritten` line is a feature still to write.

- When to run: When changing PARITY.md's statuses, parity_map.zon, or before claiming a row as supported.
- Run time: about 2.5 min (149 to 152 s) on a repeat run, almost all of it the suite run.

### `zig build conformance-map`

Checks `conformance/parity_map.zon` against the suite's features and `conformance/not_applicable.zon`, without starting a server or writing a report. It reports a duplicate entry, an entry for a feature the suite lacks, a not-applicable feature mapped to a row, a `.none` with an empty reason, and a suite feature with no entry, and on success prints one line to standard error: `./conformance/parity_map.zon: 84 entries, 77 mapped to 31 PARITY.md rows, 7 none`. It doesn't read PARITY.md, and `-Dfeature` has no effect.

- When to run: After editing parity_map.zon or moving to a new suite commit.
- Run time: about 15 s (14 to 16 s) on a repeat run.

### The parity map and PARITY.md

`conformance/parity_map.zon` has one entry per suite feature, sorted by path in byte order: `.{ .feature = "signal/basic", .parity = .{ .row = "<the Feature cell of a PARITY.md row>" } }`, or `.parity = .{ .none = "<one sentence on why no row covers it>" }`. The row text is the Feature cell as written, trimmed, with `\|` read as `|`, and matched byte for byte; several features may name one row. PARITY.md's Feature texts must therefore stay unique. `zig build test` checks this offline, without the suite: it fails when PARITY.md's feature table has a duplicate Feature text, and when a parity_map.zon entry names a row the table lacks (test `conformance parity map names only rows PARITY.md's feature table has`). Renaming a row means updating its entries in parity_map.zon in the same commit. `zig build fmt` checks the formatting of the `.zon` files under `conformance/`, and `zig fmt conformance/` rewrites them.

### Adding a feature

1. Read the suite feature's README.md and its other SDKs' code in the fetched suite, which a run extracts under `zig-pkg/`.
2. Write `conformance/features/<area>/<name>/feature.zig`, where `<area>/<name>` is the suite path, with `pub const feature = harness.define(.{ .workflows = ..., .activities = ..., .execute = execute });`. `.execute` is required; `.workflows`, `.activities`, `.nexus_services`, `.worker_options`, `.configureClient`, and `.dev_server_args` are optional. build.zig finds the file by its path, and the runner rejects a feature the suite doesn't have. `execute` can stop the feature's worker with `ctx.stopWorker()` and start a new one with the same definitions and options with `ctx.startWorker()`, or with the same definitions and other options (such as another build ID) with `ctx.startWorkerWith(options)`; the runner stops and frees whichever is running when `execute` returns. A second worker beside the feature's own, on the same task queue with options and definitions of its own (such as another build of a versioned worker), is `const side = try harness.SideWorker.start(ctx, options, .{ .workflows = .{...} }); defer side.stop();`, and it must stop in that `defer`, before the runner stops the feature's worker. A workflow of a side worker that has the same type name as one in `.workflows` must issue the same commands, and may differ only in values such as its result, because the stored history is replayed against `.workflows` only. `harness.deployments` has the Worker Deployment routing changes and waits of the suite's deployment_versioning features (`setCurrent`, `setRamp`, `waitForWorkflowRunning`). `harness.build_ids` has the legacy build-ID calls of the build_id_versioning features (`addNewDefault`, `addCompatible`, `addSomeVersions`, `resetStickyQueue`) and their `dev_server_args`, without which the dev server refuses them. sdk-core refuses a second worker with another legacy build ID on the same client and task queue, so a `harness.SideWorker` cannot be another legacy build of the feature's worker. A feature whose suite `config.json` says `noWorkflow` must declare no workflows, or the runner reports it as `fail` without running it; it has no history to record.
3. Check that its entry in `conformance/parity_map.zon` names the right row, or change it from `.none` to `.row` when the feature now covers one.
4. Run `zig build conformance -Dfeature=<area>/<name>`, then `zig build conformance-check`.
5. When it passes and declares workflows, record its histories with `zig build conformance -Dfeature=<area>/<name> -Drecord-histories` and commit them (see Stored histories below), or `zig build test` fails for the missing history.

When the feature fails because the SDK lacks something, keep the feature as written and file a bead for the gap. Don't add it to not_applicable.zon or work around the gap in the feature: the report keeps it as `fail` with its message, and `zig build conformance-check` lists it as `failing` while its row is supported. With no history to record, it also gets an entry in `conformance/replay/exclusions.zon` with that bead ID, as Stored histories below says.

### Stored histories

The workflow histories of the written conformance features live in `conformance/histories/<feature path>/<temporal.version>/[<variant>/]`, one `<n>-<workflow type>.json` per closed run in start order, with a `runs.json` that gives the namespace, task queue and each run's workflow ID. `zig build conformance -Drecord-histories` records them for every passing feature, and `-Dfeature=<pattern>` limits that to the matching features. A history's directory is named by `temporal.version` (`src/temporal.zig`) as it is when the history is recorded. `temporal.version` is `build.zig.zon`'s `.version`, which build.zig passes in as a build option, so the two are always the same value, and the recorder writes only into the current version's directory. The directory of every version other than the current one is frozen: nothing in it is re-recorded, edited or removed. That includes the 0.0.0 set: release 0.1.0-alpha.1 reported itself as 0.0.0, so the 0.0.0 set is what that release recorded, and it stays frozen. The current version's directory takes the history of each newly written feature, recorded with `-Dfeature=<its path>` so that no other history changes; a history already in it is re-recorded only on purpose, with the reason in the commit message. Changing `build.zig.zon`'s `.version`, as a release's preparation does, changes `temporal.version`, so that commit records the new version's set with `zig build conformance -Drecord-histories` (it runs a dev server, and needs network access on a first run, as `zig build conformance` above says) in the same commit, beside the directories of the earlier versions. `zig build test` replays every stored file, of every version, against its feature's workflows (`conformance/replay/replay.zig`), and fails for a written feature that declares workflows and has no history for the current version. A replay failure on a frozen file is an SDK bug, not a reason to re-record: file it, and list the feature in `conformance/replay/exclusions.zon` with that bead ID and the reason. A written feature that fails because of an SDK gap, and so has no history to record, is listed there the same way. An entry exempts its feature from replay and from the missing-history rule, and the test prints it on every run; the commit that fixes the defect, or makes the feature pass and records its history, removes the entry.

### `zig build tsan`

Runs the unit tests under Thread Sanitizer, which reports data races, lock-order inversions and similar threading errors in SDK code as the tests run. It takes `-Doptimize`, `-Dtarget`, `-Dtest-filter` and the core options as `zig build test` does, except that the tests run through a host program that cannot hand them to an emulator (`-fqemu` and the like), so a target must run natively. sdk-core is not instrumented, so the sanitizer does not see a race inside the core, or between SDK code and the core. For the same reason it reports a false race when SDK code hands an object to a core thread through a callback; `handToCore` and `takeFromCore` in `src/bridge/tsan.zig` give it the ordering for every such callback in `src/bridge/` (connections, calls, the gRPC override, worker polls and completions, and the ephemeral server), and any new handoff of that kind gets the same annotation. Some of these are reported only in ReleaseSafe. The scheduler tells the sanitizer about fiber switches (the `tsan` namespace in `src/workflow/Scheduler.zig`). The test "an activity's stack trace holds only its own error's frames, not those of earlier tasks on its thread" in `src/failure_test.zig` is skipped under the sanitizer, because its 64 threads spinning on a barrier took more than 10 minutes.

A report is a `WARNING: ThreadSanitizer: ...` block on stderr with the stacks of both accesses and of the threads' creation. The test process then exits 66 even when every test passed, and the command fails. Fix a real race; annotate a handoff through the core. A real race that is not fixed in the change at hand is filed as a bug and listed in `tools/checks/tsan.zon` with the `site` (a function as the report prints it, such as `worker.Poller.run`), the `bead`, the `reason` and an optional `kind` (`race` unless given), which suppresses it. The command cannot tell that an entry matched nothing, so remove an entry when its bead closes. A malformed entry fails the command, naming the entry. A crash of the sanitized test binary can leave the command hanging, as it can `zig build test`, until bug d51.11.16 is fixed. To print a report on macOS, the sanitizer starts `atos -p <pid>` and waits for its answer with no limit, so a wedged atos stalls the test that raced; pass `--test-timeout` to bound it. The sanitizer check cases that `zig build test` runs (`check tsan race`, `check tsan known finding`, `check tsan mutex`) do not depend on that: each runs under `tools/checks/time_limit.zig`, which fails the case by name after 120 s, the race case turns symbolization off, and on macOS the known-finding case symbolizes with `tools/checks/symbolizer.zig` instead of the host's atos. build.zig builds that tool under the file name `llvm-symbolizer`, which makes the runtime send it llvm-symbolizer's requests (a binary's path and an address in it, answered from the binary's debug info with `std.debug`), and `tsan-suppressions exec --symbolizer` passes its path. On macOS each case also runs again with `tools/checks/fixtures/tsan/stuck-symbolizer/atos`, a symbolizer that never answers.

- When to run: When changing worker threads, bridge callbacks, the scheduler, or state shared between threads.
- Run time: about 5 minutes in Debug (298 to 315 s over eight runs with the test binary already built, about 4 minutes of it the tests) and about 8 minutes in ReleaseSafe (484 s, including its build), on the factory's Apple-silicon Mac, measured 2026-11-19 with the core already built.
- Linux: Run on 2026-11-19 in the factory's Ubuntu 24.04 container (aarch64), where it fails: tens of thousands of reports, each with a frame of the core in one of the two stacks. On Linux the sanitizer's runtime is linked into the test binary and intercepts the core's `malloc`, `free` and `memcpy`, while the core's own synchronization stays invisible to it, so the sanitizer cannot tell a real race there from the core's own ordering. These reports are not listed in `tools/checks/tsan.zon`. Until that is settled, run the command on macOS.

## README.md is the API documentation

- README.md documents the public API area by area. A commit that changes the shape of the public API (a public function, type, option, error, or default in `src/`'s public namespaces) or adds a capability updates the matching README.md section in the same commit.
- A planned capability has a stub in README.md, marked `<!-- stub: <bead id> -->`. The commit that lands the capability replaces the stub with a full section: explanation, example, and notes. A newly planned capability gets a stub when its bead is created.
- Never edit README.md's code in place. Examples live in `examples/readme/` between `// example: <id>` and `// end-example`: change the region, then run `zig build readme`. `zig build test` compiles and runs the examples, and `zig build readme-check` fails when README.md and the regions differ.
- Sample status goes in PARITY.md, not README.md: a new sample adds a row there, and a sample with no Zig equivalent is listed there with the reason.
- A commit that lands a feature, or part of one, updates its row in PARITY.md's feature table in the same commit: a supported row links the README.md section or the sample that shows it.
- README.md names no other SDK. PARITY.md is the only file that names other SDKs, apart from `samples/README.md` and the `.cross` fields of `sample.zon`, which serve `zig build samples-cross`.

## Samples are the parity bar

Each feature is demonstrated by a sample under `samples/`, validated against a dev server by `zig build samples-test`. PARITY.md lists the parity samples; they land from the simplest to the most complex as their SDK features land.

- A sample is a directory `samples/<name>/` with `worker.zig`, `starter.zig`, and `sample.zon`, which lists the starter output to expect, the sample's test files, other samples it imports, and any extra programs to build (such as a server the sample talks to). build.zig finds samples by their `sample.zon`. A sample that needs TLS, client certificates, or JWT authorization sets `.docker_server = .{ .require_client_cert = true, .jwt = true }` in `sample.zon`: samples-test then runs it against its own `temporalio/server` container and passes the connection settings in environment variables (see `DockerServer` in `tools/samples_runner.zig`), and reports it as skipped where Docker isn't available. A sample that needs extra namespaces or a Nexus endpoint declares them in `sample.zon` with `.namespaces = .{"my-target-namespace"}` and `.nexus_endpoints = .{.{ .name = "nexus-endpoint", .namespace = "my-target-namespace", .task_queue = "nexus-handler" }}`: samples-test starts the shared dev server with those namespaces and creates the endpoints before the sample's programs run (see `Manifest` in `tools/samples_runner.zig`); a sample with `docker_server` can't declare them. A sample that needs a Temporal CLI version other than the shared server's sets `.dev_server = .{ .cli_version = "v1.9.3-nexus-serialization-context" }` (with optional `.extra_args` for `temporal server start-dev`): samples-test then runs it against a dev server of its own at that version, started with the sample's `namespaces` and given its `nexus_endpoints`, and stops that server once the sample's programs have exited (see `OwnDevServer` in `tools/samples_runner.zig`); it can't be combined with `docker_server`. A sample whose programs trace through OpenTelemetry sets `.opentelemetry = true`: build.zig gives its programs and tests the modules `temporal_opentelemetry` and `opentelemetry-sdk` (and the samples it imports, too), builds it only in a root checkout, and keeps it out of `samples/dispatch.zig`. Such a sample can also list the spans it must export, `.otlp_spans = .{ .{ .name = "StartWorkflow:Workflow" }, .{ .name = "RunWorkflow:Workflow", .parent = "StartWorkflow:Workflow" } }`: samples-test then starts an OTLP collector of the sample's own (`tools/fixtures/otlp_collector.zig`) before its worker, gives the worker and the starter its address in `OTEL_EXPORTER_OTLP_ENDPOINT`, and once both have exited requires each listed span, as a root or as a child of the span named by `parent` in the same trace (see `checkSpans` in `tools/samples_runner.zig`); the spans are in `<sample>-spans.jsonl` in the runner's work directory. No `OTEL_*` variable of the caller reaches a sample. Names on the shared dev server (task queues, endpoints, and workflow IDs in a shared namespace) must be the sample's own, because samples run concurrently. samples-test runs most samples from one program, `samples/dispatch.zig`, generated by `zig build samples-index`; rerun it after adding or removing a sample (CI checks it).
- Samples are idiomatic Zig: Zig names for workflows, activities, and payload fields (snake_case), Zig types for durations and times, and the Zig equivalent of each concept (for example `std.Io.Group` for concurrent workflow coroutines).
- Each sample has tests covering its behavior, run in `samples-test`.
- Comments and docs describe what the code does in Zig terms, without referring to other SDKs.
- A finished sample stays in the suite. A change that breaks a passing sample is a regression, even if the unit tests pass.
- A parity sample with no Zig equivalent is listed in PARITY.md with the reason.

## Zig SDK review and implementation focus

- Workflow code must stay deterministic. Anything reachable from workflow execution must not use threads, wall-clock time, randomness, unordered hash map iteration, or I/O outside the workflow `std.Io`.
- For workflow runtime, command, patch, update, local activity, or Nexus workflow changes, add replay coverage with the workflow replayer to protect existing histories.
- Behavior that crosses the core boundary follows sdk-core's rules (activation job ordering, patch semantics, local activity backoff). When in doubt, compare against the official SDKs that drive the same core, which PARITY.md names.
- Prefer idiomatic Zig over literal ports: explicit allocators and `std.Io`, struct-literal options, comptime-typed definitions, error sets with failure details read from the future or handle. See [allocator passing](docs/standards.md#allocator-passing).
- Document ownership, lifetime, and thread-safety at every interface boundary. Every `TemporalCoreByteArray` the core returns must be freed with `temporal_core_byte_array_free`. Core callbacks run on the core's threads, not the caller's. See the [ownership standards](docs/standards.md#ownership).
- When the C header changes, the ABI snapshot test fails. Update every wrapper that builds or reads a changed struct before refreshing the snapshot.
- Zig panics can't be caught. SDK code returns errors instead of panicking on bad input from users, the server, or the core.
- Workflow fibers support aarch64 and System V x86_64 only. Windows x64 is a compile error until its register set is implemented.

## Pull request expectations

- Keep changes focused and include tests for behavior changes.
- Update README.md when the public API changes.
- Run `zig build fmt`, `zig build test`, and `zig build test -Doptimize=ReleaseSafe`.
- Run `zig build samples-test` when the change touches the client, worker, workflow runtime, activities, Nexus, payload conversion, or interceptors.
- A user-visible change adds a fragment `changelog/<category>/<name>.md` (changelog/README.md has the rules); otherwise its commit message ends with a `Changelog: none (<reason>)` trailer. A breaking change (docs/releasing.md) adds a `breaking-changes/` fragment, a `Breaking-Change:` trailer, and a subject starting with 💥.
- Commit messages: a short imperative subject, and a body that explains why. CONTRIBUTING.md has the full commit and pull request description style, and `.github/PULL_REQUEST_TEMPLATE.md` carries the description's sections.

## Where things are

- `src/temporal.zig` is the root module.
- `src/client.zig`, `src/worker.zig`, `src/workflow.zig`, `src/activity.zig`, `src/nexus.zig`, `src/converter.zig`, and `src/testing.zig` are the public namespaces.
- `src/workflow/Scheduler.zig` is the deterministic fiber scheduler that workflow code runs on.
- `src/bridge.zig` wraps the sdk-core C API; `src/bridge_abi.txt` is its struct layout snapshot.
- `src/proto/` and `src/proto.zig` are the generated protobuf types (`temporal.proto`).
- `deps/sdk-core/` is the pinned sdk-core submodule. `deps/Cargo.toml` and `deps/Cargo.lock` build its C bridge.
- `samples/` holds the samples, and `tools/samples_runner.zig` validates them. PARITY.md lists them, explains how parity is measured, and has the feature table; `scripts/parity-check.sh` checks the table.
- `examples/readme/` holds the compiled examples that README.md's code blocks copy, and `tools/readme_examples.zig` checks or rewrites the copies.
- `tools/checks/` holds the correctness commands and their fixtures.
- `tools/test_runner/` holds the test runner `zig build test` uses, with the hang report (see [Hang reports](#hang-reports)).
- `conformance/` holds the features-suite conformance run: `features/<area>/<name>/feature.zig` are the Zig features, `harness/` and `runner/` run them, `parity_map.zon` maps each suite feature to a PARITY.md row, `not_applicable.zon` lists the features with no Zig equivalent, `histories/` holds the stored workflow histories, and `replay/` replays them in `zig build test`.
- `scripts/` holds maintenance scripts, each with usage in its header.
- `.review/` holds the review tooling: `reports.sh` runs the checks and the scanners (gitleaks, osv-scanner, cargo-deny, shellcheck, actionlint, typos, zlint) on a change, `install.sh` installs them, and the `.toml` files are their settings. It isn't part of the SDK and isn't in the release tarball.
- `docs/` holds maintainer documentation.
- `CONTRIBUTING.md` is the guide for issues and pull requests; `.github/PULL_REQUEST_TEMPLATE.md` and `.github/ISSUE_TEMPLATE/` hold the pull request and issue templates.
- `.github/workflows/` runs CI (`ci.yml`) and the samples suite (`samples.yml`), and, when dispatched by hand, builds and publishes the core bundles (`core-bundles.yml`) and releases the SDK (`release.yml`). Their arm64 jobs run on self-hosted runners, which `.github/runners/README.md` describes: read it before changing a job's `runs-on`, checkout or cache steps.
- `tools/release-smoke/` is a project that depends on a release tarball, built by `scripts/smoke-release.sh`.
- `CHANGELOG.md` is assembled from the `changelog/` fragments when a release is prepared, not edited by ordinary changes; `docs/upgrading.md` holds the before and after code for breaking changes. [docs/releasing.md](docs/releasing.md) has the version and support policy and the release sequence.

## Notes

- `zig fetch` doesn't fetch git submodules, so a project that depends on this SDK by git URL gets no sdk-core and can't build the core. Users fetch a release tarball instead, whose build links the core bundle `build.zig.zon` pins; building from source takes a recursive clone and a path dependency.
- The generated protobuf code uses zig-protobuf with unknown-field preservation on. Write and read ProtoJSON with `temporal.protojson` (`src/protojson.zig`), not the generated `jsonEncode` and `jsonDecode`: it writes standard ProtoJSON, accepts short enum names, and base64-decodes the values of bytes maps.
