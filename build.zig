const std = @import("std");
const builtin = @import("builtin");
const protobuf = @import("protobuf");
const protos = @import("deps/protos.zig");
/// The package manifest: its `.version` is the SDK's version, which `temporal.version` reads.
const manifest = @import("build.zig.zon");
/// The fuzz corpus size limits, which src/fuzz.zig shares.
const fuzz_limits = @import("src/fuzz/limits.zig");
/// The measured memory bounds of `zig build test`'s heavy compiles, and the budget arithmetic.
const memory = @import("build/memory.zig");

const core_header_name = "temporal-sdk-core-c-bridge.h";
const core_header = "deps/sdk-core/crates/sdk-core-c-bridge/include/" ++ core_header_name;
const core_lib_name = "libtemporalio_sdk_core_c_bridge.a";
const core_shared_lib_name = "libtemporalio_sdk_core_c_bridge.so";
/// The newest time-skipping test server release this repository's tests pass with, and the
/// one `testing.TestServer` downloads unless `-Dtest-server-version` says otherwise. Move it
/// forward when a newer release passes `zig build test` on Linux and macOS.
const verified_test_server_version = "v1.41.1";
/// The Temporal server image the Docker-backed tests (src/client_tls_test.zig) and
/// tools/samples_runner.zig run, as `build_options.server_image`.
const server_image = "temporalio/server:1.32.2";

/// The address the API reference (`zig build docs`) is published at, by the owner's GitHub
/// Pages workflow. docs/concepts.md's links to declarations start with it, and
/// `zig build docs-check` accepts a fragment only when `zig build api -- --kinds` lists it as
/// `decl`, a declaration autodoc can open.
const docs_url = "https://mikeacjones.github.io/temporal-sdk-zig/";

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const core_lib_opt = b.option(
        []const u8,
        "core-lib",
        "Path to a prebuilt sdk-core C bridge library (.a, or .so for Linux tsan; skips the cargo build; the header comes from deps/sdk-core)",
    );
    const core_bundle_opt = b.option(
        []const u8,
        "core-bundle",
        "Path to an extracted core bundle (lib/ and include/, from scripts/package-core-bundle.sh) to link instead of building the core",
    );
    const protoc_opt = b.option([]const u8, "protoc", "Path to protoc used by the cargo build (default: pinned download)");
    const test_filters = b.option([]const []const u8, "test-filter", "Run only tests whose names contain this text (repeatable)") orelse &.{};
    const hang_report = b.option(u32, "test-hang-report", "Print the name, elapsed time and every thread's stack of a test still running after this many seconds, without ending it (default: 300; 0 turns the report off)") orelse 300;
    const memory_limit_opt = b.option(u64, "memory-limit", "Memory in MiB that this build's compiles are scheduled to stay under (default: the cgroup memory limit on a Linux host that has one below the machine's memory, else the machine's memory; 0 declares no memory bounds)");
    const budget = memoryBudget(b, memory_limit_opt);
    // Tests run against the test server release this repository's tests were last verified
    // with, in a checkout and in a project that depends on the SDK alike: a new release reaches
    // every machine without a cached copy at once, and one has broken updates (sdk-java
    // 1.41.0's never delivers a workflow task that carries one). "default" restores
    // sdk-core's choice.
    const test_server_version = b.option(
        []const u8,
        "test-server-version",
        "Time-skipping test server release testing.TestServer downloads by default: \"default\" (sdk-core's choice, usually the newest) or a tag such as \"" ++ verified_test_server_version ++ "\" (default: " ++ verified_test_server_version ++ ", the newest release the SDK's tests pass with)",
    ) orelse verified_test_server_version;
    const build_options = b.addOptions();
    build_options.addOption([]const u8, "test_server_version", test_server_version);
    build_options.addOption([]const u8, "version", manifest.version);
    build_options.addOption([]const u8, "server_image", server_image);

    // A fetched package has neither the submodule nor samples/, so the steps that need them
    // exist only in a checkout.
    const have_submodule = pathExists(b, core_header);
    const have_samples = pathExists(b, "samples");
    const have_conformance = pathExists(b, "conformance");

    const protobuf_dep = b.dependency("protobuf", .{ .target = target, .optimize = optimize });

    const temporal = b.addModule("temporal", .{
        .root_source_file = b.path("src/temporal.zig"),
        .target = target,
        .optimize = optimize,
        // No `.error_tracing`: the module a program's `main` (or test runner) is in decides
        // it. A dependency that turns it on while the root module doesn't breaks the program
        // in ReleaseSafe (decoding panics), so the SDK leaves it to the user's module.
        .link_libc = true,
        .imports = &.{
            .{ .name = "protobuf", .module = protobuf_dep.module("protobuf") },
        },
    });

    // zig build gen-proto: regenerate src/proto from the sdk-core .proto files.
    //
    // The pinned protoc is a lazy dependency. When cargo builds the core in this configuration
    // it needs that package anyway, so gen-proto takes it too; when another core is linked, only
    // a nested `zig build gen-proto -Dpinned-protoc=true` requests it, so `zig build core` with
    // -Dcore-lib or -Dcore-bundle fetches no protoc. Zig 0.17.1 configures one graph for all
    // steps without telling build.zig which were requested, so the gate is an option.
    const forwarded: ForwardedOptions = .{ .core_lib = core_lib_opt, .core_bundle = core_bundle_opt, .protoc = protoc_opt };
    const pinned_protoc = b.option(bool, "pinned-protoc", "Internal option set by the gen-proto step on its nested build") orelse false;
    if (have_submodule) {
        const gen_proto = b.step("gen-proto", "Regenerate src/proto from deps/sdk-core protos");
        const cargo_builds_core = core_lib_opt == null and core_bundle_opt == null;
        if (protoc_opt != null or cargo_builds_core or pinned_protoc) {
            gen_proto.dependOn(genProto(b, protobuf_dep, protoc_opt));
        } else {
            gen_proto.dependOn(&nestedBuild(b, "gen-proto", "-Dpinned-protoc=true", optimize, forwarded).step);
        }
    }

    // Null only while the core bundle dependency is still being fetched: the build runner
    // fetches it and configures again before building anything.
    const core = selectCore(b, target, .{
        .core_lib = core_lib_opt,
        .core_bundle = core_bundle_opt,
        .protoc = protoc_opt,
        .have_submodule = have_submodule,
    }) orelse return;
    const core_c = b.addTranslateC(.{
        .root_source_file = core.header,
        .target = target,
        .optimize = optimize,
    }).createModule();
    temporal.addImport("core_c", core_c);
    temporal.addOptions("build_options", build_options);
    linkCoreLib(temporal, target, core.lib);
    const docs = addDocsSteps(b, target, protobuf_dep.module("protobuf"), core_c, build_options);

    // zig build core: build only the Rust core library
    const core_step = b.step("core", "Build the sdk-core C bridge static library");
    core_step.dependOn(&b.addInstallFile(core.lib, "lib/" ++ core_lib_name).step);
    core_step.dependOn(&b.addInstallFile(core.header, "include/" ++ core_header_name).step);

    // zig build test
    // The unit tests are their own root module, so they may turn error tracing on: in
    // ReleaseSafe too, for the failure stack trace tests. Programs using `temporal` choose
    // for themselves.
    const test_module = b.createModule(.{
        .root_source_file = b.path("src/temporal.zig"),
        .target = target,
        .optimize = optimize,
        .error_tracing = testErrorTracing(optimize),
        .link_libc = true,
        .imports = &.{
            .{ .name = "protobuf", .module = protobuf_dep.module("protobuf") },
            .{ .name = "core_c", .module = core_c },
        },
    });
    test_module.addOptions("build_options", build_options);
    linkCoreLib(test_module, target, core.lib);
    const unit_tests = b.addTest(.{ .root_module = test_module, .filters = test_filters, .test_runner = testRunner(b) });
    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&runTests(b, unit_tests, hang_report).step);
    // zig build test-compile-linux: the whole unit-test module, analysed for each Linux target CI
    // tests on. A std.c name that is void on Linux, such as std.c.Stat or std.c.fstat, then
    // fails on a macOS host instead of only in CI's Linux jobs. Nothing takes the binary, so the
    // build runner passes -fno-emit-bin: no code generation, no link, no Linux core library.
    // Never filtered, so -Dtest-filter can't hide such a test.
    const compile_linux_step = b.step("test-compile-linux", "Compile every unit test for aarch64-linux-gnu and x86_64-linux-gnu without linking or running them");
    for ([_]std.Target.Cpu.Arch{ .aarch64, .x86_64 }) |arch| {
        const linux_target = b.resolveTargetQuery(.{ .cpu_arch = arch, .os_tag = .linux, .abi = .gnu });
        const linux_core_c = b.addTranslateC(.{
            .root_source_file = core.header,
            .target = linux_target,
            .optimize = optimize,
        }).createModule();
        const linux_protobuf = b.dependency("protobuf", .{ .target = linux_target, .optimize = optimize });
        const linux_module = b.createModule(.{
            .root_source_file = b.path("src/temporal.zig"),
            .target = linux_target,
            .optimize = optimize,
            .error_tracing = testErrorTracing(optimize),
            .link_libc = true,
            .imports = &.{
                .{ .name = "protobuf", .module = linux_protobuf.module("protobuf") },
                .{ .name = "core_c", .module = linux_core_c },
            },
        });
        linux_module.addOptions("build_options", build_options);
        // Not "test": build/memory.zig bounds that name by the native root's measured peak,
        // and these analysis-only compiles fit sdk_default.
        const linux_tests = b.addTest(.{
            .name = b.fmt("unit-tests-{t}-linux-compile", .{arch}),
            .root_module = linux_module,
            .test_runner = testRunner(b),
        });
        compile_linux_step.dependOn(&linux_tests.step);
    }
    // A Linux target's own unit-test compile already covers its target.
    if (target.result.os.tag != .linux) test_step.dependOn(compile_linux_step);

    // opentelemetry-zig is fetched only with -Dopentelemetry; null too while it is being
    // fetched. In a root checkout the contrib tests, the OTLP collector's tests and the samples
    // that trace need it, so without the option their steps run a nested build that sets it:
    // Zig 0.17.1 configures one graph for all steps without telling build.zig which were
    // requested, and any request at configure time fetches, so only the option may request it.
    const opentelemetry = b.option(bool, "opentelemetry", "Add the module temporal_opentelemetry (fetches open-telemetry/opentelemetry-zig); in a checkout, build the contrib tests and the tracing samples in this build instead of a nested one") orelse false;
    const contrib_tests = b.isRoot() and pathExists(b, "contrib/opentelemetry");
    const otel: ?OpenTelemetryModules = if (opentelemetry)
        openTelemetryModules(b, target, optimize, temporal, opentelemetry)
    else
        null;
    // The module temporal_workflowstreams has no lazy dependency, so it is published in every
    // configuration, its tests run directly in test, with no nested build, and every sample
    // may import it.
    const workflowstreams = b.addModule("temporal_workflowstreams", .{
        .root_source_file = b.path("contrib/workflowstreams/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "temporal", .module = temporal }},
    });
    // The module temporal_aws_secrets_manager has no lazy dependency, so it is published in
    // every configuration and its tests run directly in test, with no nested build.
    const aws_secrets_manager = b.addModule("temporal_aws_secrets_manager", .{
        .root_source_file = b.path("contrib/aws_secrets_manager/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "temporal", .module = temporal }},
    });
    // The module temporal_aws_lambdaworker has no lazy dependency, so it is published in every
    // configuration, its tests run directly in test, with no nested build, and every sample
    // may import it.
    const aws_lambdaworker = b.addModule("temporal_aws_lambdaworker", .{
        .root_source_file = b.path("contrib/aws/lambdaworker/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "temporal", .module = temporal }},
    });
    // The module temporal_gcp_cloudrun has no lazy dependency, so it is published in every
    // configuration, its tests run directly in test, with no nested build, and every sample
    // may import it.
    const gcp_cloudrun = b.addModule("temporal_gcp_cloudrun", .{
        .root_source_file = b.path("contrib/gcp/cloudrun/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "temporal", .module = temporal }},
    });
    const collector_tests: ?*std.Build.Step.Run = if (have_samples) addSampleSteps(b, .{
        .target = target,
        .optimize = optimize,
        .temporal = temporal,
        .workflowstreams = workflowstreams,
        .aws_lambdaworker = aws_lambdaworker,
        .gcp_cloudrun = gcp_cloudrun,
        .test_step = test_step,
        .test_filters = test_filters,
        .have_conformance = have_conformance,
        .opentelemetry = opentelemetry,
        .otel = if (b.isRoot()) otel else null,
        .core_lib = core.lib,
        .forwarded = forwarded,
        .budget = budget,
        .memory_limit = memory_limit_opt,
    }) else null;
    if (pathExists(b, "examples/readme")) addReadmeSteps(b, target, optimize, temporal, workflowstreams, aws_secrets_manager, aws_lambdaworker, gcp_cloudrun, test_step, test_filters, hang_report);
    const contrib_run: ?*std.Build.Step.Run = if (otel) |modules| addOpenTelemetry(b, target, optimize, temporal, modules, .{
        .tests = contrib_tests,
        .test_filters = test_filters,
        .hang_report = hang_report,
    }) else null;
    // zig build test-opentelemetry: the tests that need opentelemetry-zig, which test runs too.
    if (contrib_tests) {
        const step = b.step("test-opentelemetry", "Run contrib/opentelemetry's tests and the OTLP collector fixture's tests (fetches open-telemetry/opentelemetry-zig)");
        if (opentelemetry) {
            for ([_]?*std.Build.Step.Run{ contrib_run, collector_tests }) |maybe_run| if (maybe_run) |run| step.dependOn(&run.step);
        } else {
            // Only the nested build, which sets -Dopentelemetry, requests the dependency.
            const nested = nestedBuild(b, "test-opentelemetry", "-Dopentelemetry=true", optimize, forwarded);
            addTargetArgs(b, nested, target);
            for (test_filters) |filter| nested.addArg(b.fmt("-Dtest-filter={s}", .{filter}));
            nested.addArg(b.fmt("-Dtest-hang-report={d}", .{hang_report}));
            nested.addArg(b.fmt("-Dtest-server-version={s}", .{test_server_version}));
            // The outer build runner cannot see the compiles inside the nested one, so it holds
            // one claim for the whole of it, and the nested build schedules its own compiles
            // inside the same allotment.
            const allotment = memory.mib(memory.nested_test_opentelemetry, optimize);
            if (budget) |outer| {
                nested.step.max_rss = outer.claim(allotment * 1024 * 1024);
                nested.addArg(b.fmt("-Dmemory-limit={d}", .{allotment}));
            } else {
                nested.addArg("-Dmemory-limit=0");
            }
            // After this build's core exists, so two cargo processes never build at once.
            core.lib.addStepDependencies(&nested.step);
            step.dependOn(&nested.step);
        }
        test_step.dependOn(step);
    }
    if (b.isRoot() and pathExists(b, "contrib/workflowstreams")) {
        const tests = b.addTest(.{
            .name = "contrib-workflowstreams-tests",
            .root_module = b.createModule(.{
                .root_source_file = b.path("contrib/workflowstreams/root.zig"),
                .target = target,
                .optimize = optimize,
                .error_tracing = testErrorTracing(optimize),
                .imports = &.{.{ .name = "temporal", .module = temporal }},
            }),
            .filters = test_filters,
            .test_runner = testRunner(b),
        });
        const run = runTests(b, tests, hang_report);
        const step = b.step("test-workflowstreams", "Run contrib/workflowstreams' tests");
        step.dependOn(&run.step);
        test_step.dependOn(&run.step);
    }
    if (b.isRoot() and pathExists(b, "contrib/aws_secrets_manager")) {
        const tests = b.addTest(.{
            .name = "contrib-aws-secrets-manager-tests",
            .root_module = b.createModule(.{
                .root_source_file = b.path("contrib/aws_secrets_manager/root.zig"),
                .target = target,
                .optimize = optimize,
                .error_tracing = testErrorTracing(optimize),
                .imports = &.{.{ .name = "temporal", .module = temporal }},
            }),
            .filters = test_filters,
            .test_runner = testRunner(b),
        });
        const run = runTests(b, tests, hang_report);
        const step = b.step("test-aws-secrets-manager", "Run contrib/aws_secrets_manager's tests");
        step.dependOn(&run.step);
        test_step.dependOn(&run.step);
    }
    if (b.isRoot() and pathExists(b, "contrib/aws/lambdaworker")) {
        const tests = b.addTest(.{
            .name = "contrib-aws-lambdaworker-tests",
            .root_module = b.createModule(.{
                .root_source_file = b.path("contrib/aws/lambdaworker/root.zig"),
                .target = target,
                .optimize = optimize,
                .error_tracing = testErrorTracing(optimize),
                .imports = &.{.{ .name = "temporal", .module = temporal }},
            }),
            .filters = test_filters,
            .test_runner = testRunner(b),
        });
        const run = runTests(b, tests, hang_report);
        const step = b.step("test-aws-lambdaworker", "Run contrib/aws/lambdaworker's tests");
        step.dependOn(&run.step);
        test_step.dependOn(&run.step);
    }
    if (b.isRoot() and pathExists(b, "contrib/gcp/cloudrun")) {
        const tests = b.addTest(.{
            .name = "contrib-gcp-cloudrun-tests",
            .root_module = b.createModule(.{
                .root_source_file = b.path("contrib/gcp/cloudrun/root.zig"),
                .target = target,
                .optimize = optimize,
                .error_tracing = testErrorTracing(optimize),
                .imports = &.{.{ .name = "temporal", .module = temporal }},
            }),
            .filters = test_filters,
            .test_runner = testRunner(b),
        });
        const run = runTests(b, tests, hang_report);
        const step = b.step("test-gcp-cloudrun", "Run contrib/gcp/cloudrun's tests");
        step.dependOn(&run.step);
        test_step.dependOn(&run.step);
    }
    if (pathExists(b, "tools/checks")) addCheckSteps(b, .{
        .target = target,
        .optimize = optimize,
        .temporal = temporal,
        .protobuf = protobuf_dep.module("protobuf"),
        .core_c = core_c,
        .build_options = build_options,
        .core = core,
        .have_submodule = have_submodule,
        .docs = docs,
        .test_step = test_step,
        .test_filters = test_filters,
        .forwarded = forwarded,
    });
    // The test of the hang-dump script CI wraps samples-test in. It needs bash and ps, so a
    // checkout runs it on hosts other than Windows; it prints a skip where ps or job control is
    // missing.
    if (b.graph.host.result.os.tag != .windows and pathExists(b, "scripts/run-with-hang-dump-test.sh")) {
        const hang_dump = b.addSystemCommand(&.{ "bash", "scripts/run-with-hang-dump-test.sh" });
        hang_dump.setCwd(b.path("."));
        hang_dump.has_side_effects = true;
        test_step.dependOn(&hang_dump.step);
    }
    // The test of the machine watch below, under the same guard: it needs bash and ps.
    if (b.graph.host.result.os.tag != .windows and pathExists(b, "scripts/machine-watch-test.sh")) {
        const machine_watch_test = b.addSystemCommand(&.{ "bash", "scripts/machine-watch-test.sh" });
        machine_watch_test.setCwd(b.path("."));
        machine_watch_test.has_side_effects = true;
        test_step.dependOn(&machine_watch_test.step);
    }
    // The wiring test runs `zig build readme-check` and `zig build test-allocators` itself, so it
    // is a step of its own rather than part of test.
    if (b.graph.host.result.os.tag != .windows and pathExists(b, "scripts/machine-watch-wiring-test.sh")) {
        const wiring_test = b.addSystemCommand(&.{ "bash", "scripts/machine-watch-wiring-test.sh" });
        wiring_test.setCwd(b.path("."));
        wiring_test.has_side_effects = true;
        b.step("machine-watch-wiring-test", "Check that only test and core start the machine watch")
            .dependOn(&wiring_test.step);
    }
    // The tests of build/memory.zig, which build.zig imports, so a fetched package has it too.
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "build-memory", .root_module = b.createModule(.{
        .root_source_file = b.path("build/memory.zig"),
        .target = b.graph.host,
        .optimize = .Debug,
    }), .filters = test_filters })).step);
    if (have_conformance) addConformanceSteps(b, target, optimize, temporal, test_step, argsFileFilters(b, test_filters), hang_report, forwarded);
    // After every call that hangs steps on test_step, so that each of its compiles is bounded.
    budgetCompileMemory(b, test_step, budget);
    // Last, so that every step the calls above hang on test_step is inside the watched window.
    addMachineWatch(b, test_step, "test", target, optimize);
    addMachineWatch(b, core_step, "core", target, optimize);
}

/// Samples the machine's memory, swap and load while the steps `top` depends on run, and prints
/// one summary line after them (scripts/machine-watch.sh has the fields). A start step runs
/// before every step of top's graph, and a report step after start and all of top's
/// dependencies, which becomes top's only dependency. Both always succeed, so the watch never
/// changes a build's outcome. The sampler watches the `zig build` process and stops by itself
/// once that is gone, so a failed or killed build leaves nothing running. Its files live in
/// .zig-cache/machine-watch/<host>-<zig build PID>-<name>, so builds running at once in one
/// cache each keep their own. On a Windows host both steps only print that the watch is
/// unavailable.
fn addMachineWatch(
    b: *std.Build,
    top: *std.Build.Step,
    name: []const u8,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
) void {
    const label = b.fmt("{s} {s}-{s} {s}", .{
        name,
        @tagName(target.result.cpu.arch),
        @tagName(target.result.os.tag),
        // The -Doptimize spelling CI's matrix uses; the enum's tags are lowercase.
        switch (optimize) {
            .debug => "Debug",
            .safe => "ReleaseSafe",
            .fast => "ReleaseFast",
            .small => "ReleaseSmall",
        },
    });
    if (b.graph.host.result.os.tag == .windows) {
        const message = b.fmt("machine-watch {s}: unavailable on Windows", .{label});
        const start = b.addSystemCommand(&.{ "cmd.exe", "/c", "echo", message });
        start.has_side_effects = true;
        const report = b.addSystemCommand(&.{ "cmd.exe", "/c", "echo", message });
        report.has_side_effects = true;
        top.dependOn(&start.step);
        top.dependOn(&report.step);
        return;
    }

    const start = b.addSystemCommand(&.{ "bash", "scripts/machine-watch.sh", "start" });
    start.addDirectoryArg2(.cache_root, .{ .suffix = "/machine-watch", .make_absolute = true });
    start.addArg(name);
    start.setEnvironmentVariable("MACHINE_WATCH_LABEL", label);
    // Start only when the `zig build` command line names this step. Steps other commands
    // share with this one (readme-check's check runs, the core library) depend on start below,
    // so those commands run it too; it must not leave them a sampler that no report stops.
    start.setEnvironmentVariable("MACHINE_WATCH_IF_REQUESTED", "1");
    start.setName(b.fmt("{s}{s}", .{ machine_watch_start_prefix, name }));
    start.setCwd(b.path("."));
    start.has_side_effects = true;
    // Captured output, so start never takes the build runner's stderr lock, which a step that
    // inherits stdio (cargo) holds for as long as it runs.
    start.expectExitCode(0);

    const report = b.addSystemCommand(&.{ "bash", "scripts/machine-watch.sh", "report" });
    report.addDirectoryArg2(.cache_root, .{ .suffix = "/machine-watch", .make_absolute = true });
    report.addArgs(&.{ name, label });
    report.setCwd(b.path("."));
    report.has_side_effects = true;

    // Every step of top's graph that has no dependencies depends on start, so start is the only
    // step of that graph ready when the build begins. Depending only on top's direct
    // dependencies is not enough: the build runner starts its ready steps in a shuffled order,
    // and once -j steps are busy it runs the next one in the scheduling thread, so start could
    // wait out a whole cargo build.
    var seen: std.AutoHashMapUnmanaged(*std.Build.Step, void) = .empty;
    var stack: std.ArrayList(*std.Build.Step) = .empty;
    stack.appendSlice(b.allocator, top.dependencies.items) catch @panic("OOM");
    // Another watch's start step does not count as a dependency: cargo, a leaf of both test and
    // core, depends on both starts.
    while (stack.pop()) |step| {
        const entry = seen.getOrPut(b.allocator, step) catch @panic("OOM");
        if (entry.found_existing or isMachineWatchStart(step)) continue;
        var leaf = true;
        for (step.dependencies.items) |dep| {
            if (isMachineWatchStart(dep)) continue;
            leaf = false;
            stack.append(b.allocator, dep) catch @panic("OOM");
        }
        if (leaf) step.dependOn(&start.step);
    }

    report.step.dependOn(&start.step);
    for (top.dependencies.items) |step| report.step.dependOn(step);
    top.dependencies.clearRetainingCapacity();
    top.dependOn(&report.step);
}

const machine_watch_start_prefix = "machine-watch start ";

fn isMachineWatchStart(step: *const std.Build.Step) bool {
    return std.mem.startsWith(u8, step.name, machine_watch_start_prefix);
}

/// The memory budget this build schedules its bounded compiles under, or null for no bounds
/// (-Dmemory-limit=0, or std.process.totalSystemMemory() failed). The build runner starts a
/// step with a max_rss only while the running claims fit in its --maxrss, which defaults to
/// the machine's memory, but inside a container or a CI runner's cgroup the kernel kills at the
/// cgroup's limit, well below that: `zig build test`'s unit-test and conformance compiles
/// running at once were killed so. So each bound is scaled up by machine / usable
/// (memory.Budget.claim), which keeps the bounds running at once under the limit without
/// passing --maxrss, which a nested build and a user's command line would each have to repeat.
fn memoryBudget(b: *std.Build, memory_limit_opt: ?u64) ?memory.Budget {
    if (memory_limit_opt) |limit| if (limit == 0) return null;
    const machine = std.process.totalSystemMemory() catch return null;
    // The machine's memory and the cgroup limit are configure-time inputs the configure cache
    // cannot track: the machine's memory is not a file, and cgroupfs files stat as size 0, so
    // dependOnFileContents would miss a change. CI's runner and test-linux keep .zig-cache in
    // volumes that outlive a container's --memory and Docker's VM size, so a Linux build never
    // reuses a cached configuration. In a checkout findCargo's and samples-cross's
    // b.findProgram poison the cache already; a fetched package that links a core bundle does
    // not. macOS's hw.memsize is fixed for the machine, so nothing is poisoned there.
    if (b.graph.host.result.os.tag == .linux) b.graph.poisonCache();
    const limit = if (memory_limit_opt) |limit_mib|
        std.math.mul(u64, limit_mib, 1024 * 1024) catch machine
    else
        cgroupMemoryLimit(b) orelse machine;
    return .init(machine, limit);
}

/// The lowest cgroup memory limit that applies to this process on a Linux host, or null. A
/// missing, unreadable or unparsable file counts as no limit.
fn cgroupMemoryLimit(b: *std.Build) ?u64 {
    if (b.graph.host.result.os.tag != .linux) return null;
    var lowest: ?u64 = null;
    // cgroup v2: the limits of this process's cgroup and of each ancestor, any of which the
    // kernel enforces.
    if (readKernelFile(b, "/proc/self/cgroup")) |text| {
        if (memory.parseCgroupV2Path(text)) |cgroup_path| {
            const root = "/sys/fs/cgroup";
            var dir: []const u8 = b.pathJoin(&.{ root, cgroup_path });
            while (std.mem.startsWith(u8, dir, root)) {
                if (readKernelFile(b, b.pathJoin(&.{ dir, "memory.max" }))) |max| {
                    if (memory.parseCgroupLimit(max)) |limit| lowest = @min(lowest orelse limit, limit);
                }
                if (dir.len <= root.len) break;
                dir = std.fs.path.dirname(dir) orelse break;
            }
        }
    }
    if (lowest != null) return lowest;
    // cgroup v1, whose "unlimited" is a huge number that the min with the machine's memory
    // absorbs.
    return memory.parseCgroupLimit(readKernelFile(b, "/sys/fs/cgroup/memory/memory.limit_in_bytes") orelse return null);
}

/// The text of a procfs or cgroupfs file, or null if it cannot be read. Those files stat as
/// size 0, and readFileAlloc's reader takes the stat size as the end and returns them empty,
/// so they are read as a stream.
fn readKernelFile(b: *std.Build, path: []const u8) ?[]const u8 {
    const io = b.graph.io;
    const file = std.Io.Dir.cwd().openFile(io, path, .{}) catch return null;
    defer file.close(io);
    var reader = file.readerStreaming(io, &.{});
    return reader.interface.allocRemaining(b.allocator, .limited(64 * 1024)) catch null;
}

/// Sets max_rss on every Compile step in `top`'s graph that memory.boundFor gives a bound, so
/// that the build runner starts them only while their bounds fit in the budget together and
/// queues the rest. No dependency is added: the runner's memory queue does the ordering, so one
/// compile's failure never turns another into "dependency failed". A bound is the step's
/// measured peak with a margin (build/memory.zig), and the runner fails a step whose peak
/// exceeds its max_rss, which is how the table is kept true as the code grows.
fn budgetCompileMemory(b: *std.Build, top: *std.Build.Step, budget: ?memory.Budget) void {
    const in_budget = budget orelse return;
    var named: std.StringHashMapUnmanaged(*std.Build.Step.Compile) = .empty;
    var seen: std.AutoHashMapUnmanaged(*std.Build.Step, void) = .empty;
    var stack: std.ArrayList(*std.Build.Step) = .empty;
    stack.appendSlice(b.allocator, top.dependencies.items) catch @panic("OOM");
    while (stack.pop()) |step| {
        const entry = seen.getOrPut(b.allocator, step) catch @panic("OOM");
        if (entry.found_existing) continue;
        stack.appendSlice(b.allocator, step.dependencies.items) catch @panic("OOM");
        const compile = step.cast(std.Build.Step.Compile) orelse continue;
        for (memory.listed) |row| {
            if (!std.mem.eql(u8, row.name, compile.name)) continue;
            const other = named.getOrPut(b.allocator, compile.name) catch @panic("OOM");
            if (other.found_existing) std.process.fatal(
                "build.zig: two compiles in the {s} step are named \"{s}\", which build/memory.zig lists, so its bound would land on either; give the one it does not measure another .name",
                .{ top.name, compile.name },
            );
            other.value_ptr.* = compile;
        }
        const bound = memory.boundFor(compile.name, reachesSdk(b, compile.root_module)) orelse continue;
        const optimize = compile.root_module.optimize orelse .debug;
        step.max_rss = in_budget.claim(memory.mib(bound, optimize) * 1024 * 1024);
    }
}

/// Whether `root` imports, directly or through other modules, this package's src/temporal.zig.
fn reachesSdk(b: *std.Build, root: *std.Build.Module) bool {
    var seen: std.AutoHashMapUnmanaged(*std.Build.Module, void) = .empty;
    var stack: std.ArrayList(*std.Build.Module) = .empty;
    stack.append(b.allocator, root) catch @panic("OOM");
    while (stack.pop()) |module| {
        const entry = seen.getOrPut(b.allocator, module) catch @panic("OOM");
        if (entry.found_existing) continue;
        if (module.root_source_file) |source| switch (source) {
            .src_path => |src| if (src.owner == b and std.mem.eql(u8, src.sub_path, "src/temporal.zig")) return true,
            else => {},
        };
        stack.appendSlice(b.allocator, module.import_table.values()) catch @panic("OOM");
    }
    return false;
}

/// The modules of contrib/opentelemetry and of opentelemetry-zig that the contrib tests and the
/// samples that trace use.
const OpenTelemetryModules = struct {
    /// contrib/opentelemetry/root.zig. One instance per build: a compilation that reached the
    /// file through two modules would be rejected.
    temporal_opentelemetry: *std.Build.Module,
    /// opentelemetry-zig's SDK, imported as `opentelemetry-sdk`.
    sdk: *std.Build.Module,
    /// opentelemetry-zig's generated OTLP protobuf types, imported as `opentelemetry-proto`.
    proto: *std.Build.Module,
};

/// Resolves the lazy dependency opentelemetry-zig, and the module `temporal_opentelemetry`,
/// which is published when `publish` (`-Dopentelemetry`) is set. Called only with
/// `-Dopentelemetry`, so no other configuration fetches it. Null while the dependency is being
/// fetched.
fn openTelemetryModules(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    temporal: *std.Build.Module,
    publish: bool,
) ?OpenTelemetryModules {
    // Upstream declares no `optimize` option (its own is `release`), so only the target is
    // passed; `grpc-provider` stays at its default, none.
    const dep = b.lazyDependency("opentelemetry", .{ .target = target }) orelse return null;
    const sdk = dep.module("sdk");
    const options: std.Build.Module.CreateOptions = .{
        .root_source_file = b.path("contrib/opentelemetry/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = b.allocator.dupe(std.Build.Module.Import, &.{
            .{ .name = "temporal", .module = temporal },
            .{ .name = "opentelemetry-sdk", .module = sdk },
        }) catch @panic("OOM"),
    };
    return .{
        .temporal_opentelemetry = if (publish) b.addModule("temporal_opentelemetry", options) else b.createModule(options),
        .sdk = sdk,
        .proto = dep.module("opentelemetry-proto"),
    };
}

/// contrib/opentelemetry's tests, in a root checkout: returns their run, which test-opentelemetry
/// (and through it test) depends on, or null when `tests` is false.
fn addOpenTelemetry(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    temporal: *std.Build.Module,
    modules: OpenTelemetryModules,
    in: struct {
        tests: bool,
        test_filters: []const []const u8,
        hang_report: u32,
    },
) ?*std.Build.Step.Run {
    const sdk = modules.sdk;
    if (!in.tests) return null;
    const tests = b.addTest(.{
        .name = "contrib-opentelemetry-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path("contrib/opentelemetry/root.zig"),
            .target = target,
            .optimize = optimize,
            .error_tracing = testErrorTracing(optimize),
            .imports = &.{
                .{ .name = "temporal", .module = temporal },
                .{ .name = "opentelemetry-sdk", .module = sdk },
                .{ .name = "opentelemetry-proto", .module = modules.proto },
            },
        }),
        .filters = in.test_filters,
        .test_runner = testRunner(b),
    });
    return runTests(b, tests, in.hang_report);
}

// zig build docs
/// Adds the `docs` step, which installs Zig's autodoc for the temporal module under
/// zig-out/docs, and returns the emitted directory, which `check docs output` reads too. The
/// docs compile has a module of its own, not `temporal`, which linkCoreLib has given the core
/// library: emitting docs needs only the sources and the header, so the step runs no cargo, in
/// a checkout and in a fetched package alike. Nothing asks for the object's binary, so the
/// compile emits none.
fn addDocsSteps(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    protobuf_module: *std.Build.Module,
    core_c: *std.Build.Module,
    build_options: *std.Build.Step.Options,
) std.Build.LazyPath {
    const docs_module = b.createModule(.{
        .root_source_file = b.path("src/temporal.zig"),
        .target = target,
        .optimize = .Debug,
        .link_libc = true,
        .imports = &.{
            .{ .name = "protobuf", .module = protobuf_module },
            .{ .name = "core_c", .module = core_c },
        },
    });
    docs_module.addOptions("build_options", build_options);
    // Autodoc shows the object's name as the module's, and uses it as the top directory of
    // sources.tar and in every declaration's URL fragment (#temporal.workflow.Context).
    const object = b.addObject(.{ .name = "temporal", .root_module = docs_module });
    const emitted = object.getEmittedDocs();
    const install = b.addInstallDirectory(.{ .source_dir = emitted, .install_dir = .prefix, .install_subdir = "docs" });
    b.step("docs", "Install the API reference (Zig autodoc) for the temporal module under zig-out/docs").dependOn(&install.step);
    return emitted;
}

/// The files under examples/readme whose regions README.md copies, in a fixed order.
const readme_example_files = [_][]const u8{
    "examples/readme/quickstart.zig",
    "examples/readme/client.zig",
    "examples/readme/workflows.zig",
    "examples/readme/activities.zig",
    "examples/readme/workers.zig",
    "examples/readme/converter.zig",
    "examples/readme/testing.zig",
    "examples/readme/observability.zig",
    "examples/readme/nexus.zig",
    "examples/readme/tracing.zig",
    "examples/readme/workflowstreams.zig",
    "examples/readme/aws_secrets_manager.zig",
};

/// The files under examples/readme whose regions docs/concepts.md copies. Not in
/// readme_example_files, or README.md's run would report their regions as unused.
const concepts_example_files = [_][]const u8{"examples/readme/concepts.zig"};

/// The code blocks of README.md and docs/concepts.md are copies of regions in examples/readme,
/// which `test` compiles and runs; `readme-check` fails when a copy differs, and `readme`
/// rewrites the copies. A fetched package has no examples/, so these steps exist only in a
/// checkout.
fn addReadmeSteps(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    temporal: *std.Build.Module,
    workflowstreams: *std.Build.Module,
    aws_secrets_manager: *std.Build.Module,
    aws_lambdaworker: *std.Build.Module,
    gcp_cloudrun: *std.Build.Module,
    test_step: *std.Build.Step,
    test_filters: []const []const u8,
    hang_report: u32,
) void {
    const examples = b.addTest(.{
        .name = "readme-examples",
        .root_module = b.createModule(.{
            .root_source_file = b.path("examples/readme/root.zig"),
            .target = target,
            .optimize = optimize,
            .error_tracing = testErrorTracing(optimize),
            .imports = &.{
                .{ .name = "temporal", .module = temporal },
                .{ .name = "temporal_workflowstreams", .module = workflowstreams },
                .{ .name = "temporal_aws_secrets_manager", .module = aws_secrets_manager },
                .{ .name = "temporal_aws_lambdaworker", .module = aws_lambdaworker },
                .{ .name = "temporal_gcp_cloudrun", .module = gcp_cloudrun },
            },
        }),
        .filters = test_filters,
        .test_runner = testRunner(b),
    });
    const examples_run = runTests(b, examples, hang_report);
    // The examples open files by paths relative to the build root (concepts.zig), and the build
    // runner otherwise passes on the directory `zig build` was started from.
    examples_run.setCwd(b.path("."));
    test_step.dependOn(&examples_run.step);

    const tool_module = b.createModule(.{
        .root_source_file = b.path("tools/readme_examples.zig"),
        .target = b.graph.host,
        .optimize = .Debug,
    });
    // Not "readme-examples": build/memory.zig bounds the compile of that name, the examples'
    // test binary above, and budgetCompileMemory refuses two compiles sharing a listed name.
    const tool = b.addExecutable(.{ .name = "readme-tool", .root_module = tool_module });
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "readme-examples-tool", .root_module = tool_module, .filters = test_filters })).step);

    inline for (.{ .{ "readme-check", "check", "Check that the code blocks of README.md and docs/concepts.md equal their regions in examples/readme, PARITY.md's feature table, and the default test server release README.md names" }, .{ "readme", "update", "Rewrite the code blocks of README.md and docs/concepts.md from their regions in examples/readme" } }) |s| {
        const step = b.step(s[0], s[2]);
        // One run per document, each given only the files its regions are in, so that each
        // reports the regions it does not use.
        for ([_]struct { []const u8, []const []const u8 }{
            .{ "README.md", &readme_example_files },
            .{ "docs/concepts.md", &concepts_example_files },
        }) |doc| {
            const run = b.addRunArtifact(tool);
            run.addArg(s[1]);
            run.addDirectoryArg(b.path("."));
            run.addArg(doc[0]);
            run.addArgs(doc[1]);
            // The tool reads the files itself, by path, so the run must not be cached.
            run.has_side_effects = true;
            step.dependOn(&run.step);
            if (std.mem.eql(u8, s[1], "check")) test_step.dependOn(&run.step);
        }
        if (std.mem.eql(u8, s[1], "check")) {
            // PARITY.md's feature table links README.md's sections, so the same check covers it,
            // as it covers the test server release README.md names as the default, which must be
            // `verified_test_server_version`. Only readme-check runs these (CI does), as they
            // need a POSIX shell.
            inline for (.{
                "scripts/parity-check-test.sh",
                "scripts/parity-check.sh",
                "scripts/test-server-version-check-test.sh",
                "scripts/test-server-version-check.sh",
            }) |script| {
                const parity = b.addSystemCommand(&.{ "sh", script });
                parity.setCwd(b.path("."));
                parity.has_side_effects = true;
                step.dependOn(&parity.step);
            }
        }
    }
}

const CheckInputs = struct {
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    /// The module users import, with the core linked.
    temporal: *std.Build.Module,
    /// The protobuf module built for target.
    protobuf: *std.Build.Module,
    /// The core header translated for target.
    core_c: *std.Build.Module,
    build_options: *std.Build.Step.Options,
    core: Core,
    have_submodule: bool,
    /// What zig build docs installs: the docs object's getEmittedDocs().
    docs: std.Build.LazyPath,
    test_step: *std.Build.Step,
    test_filters: []const []const u8,
    /// The core options of this build, which a nested build repeats to link the same core.
    forwarded: ForwardedOptions,
};

/// Correctness commands (see AGENTS.md). A fetched package has no tools/checks.
fn addCheckSteps(b: *std.Build, in: CheckInputs) void {
    // A case that runs its program through time-limit (tools/checks/time_limit.zig), which
    // fails the case, naming it, with exit 124 when the program has not ended within
    // `limit` seconds, instead of hanging `zig build test`. Pass the program next.
    const limit_tool = checkTool(b, "time-limit", "tools/checks/time_limit.zig");
    in.test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "time-limit", .root_module = limit_tool.root_module, .filters = in.test_filters })).step);
    const Limited = struct {
        /// Ample for a fixture and the symbolizer, even on a loaded machine.
        const seconds = 120;

        fn case(b2: *std.Build, test_step: *std.Build.Step, tool: *std.Build.Step.Compile, name: []const u8, limit: u32, exit_code: u8) *std.Build.Step.Run {
            const r = addCheckCase(b2, test_step, tool, name, exit_code);
            r.setCwd(b2.path("."));
            r.addArgs(&.{ b2.fmt("{d}", .{limit}), r.step.name });
            return r;
        }
    };

    // The core's replay poller panics on some malformed histories, and a panic there hung
    // the replayer, so this runs in its own process under a time limit. The program
    // generates malformed histories from the three test histories (see the header of
    // tools/checks/replay_malformed.zig) and names the one that hangs, aborts or leaks;
    // `zig build replay-malformed -- --only <name>` reruns one.
    {
        const program = b.addExecutable(.{ .name = "replay-malformed", .root_module = b.createModule(.{
            .root_source_file = b.path("tools/checks/replay_malformed.zig"),
            .target = in.target,
            .optimize = in.optimize,
            .imports = &.{.{ .name = "temporal", .module = in.temporal }},
        }) });
        const run = Limited.case(b, in.test_step, limit_tool, "replay malformed histories", Limited.seconds, 0);
        run.addArtifactArg(program);
        const histories = [_][]const u8{
            "src/testdata/helloworld_history.json",
            "src/testdata/signal_history.json",
            "src/testdata/local_activity_history.json",
        };
        for (histories) |history| run.addFileArg(b.path(history));
        // Captures the program's stderr, a line per case, so that a pass prints nothing;
        // a failure still shows all of it.
        run.expectStdErrMatch("all returned without a hang, an abort or a leak");

        const direct = b.addRunArtifact(program);
        direct.setCwd(b.path("."));
        direct.addPassthruArgs();
        for (histories) |history| direct.addFileArg(b.path(history));
        b.step("replay-malformed", "Replay generated malformed histories through WorkflowReplayer; pass -- --only <text> for some").dependOn(&direct.step);
    }

    // Sweeps `Worker.run`'s early exits (concurrency, allocation, stop, validation) in a
    // process of its own, so that a run that never returns fails this one named case; the
    // program's watchdog names the point first, after 30 s. The sweeps take a few seconds in
    // Debug alone; 480 leaves room for a ship, which runs Debug, ReleaseSafe and containers
    // at once.
    {
        const worker_exits_seconds = 480;
        const program = b.addExecutable(.{ .name = "worker-exits", .root_module = b.createModule(.{
            .root_source_file = b.path("tools/checks/worker_exits.zig"),
            .target = in.target,
            .optimize = in.optimize,
            .imports = &.{.{ .name = "temporal", .module = in.temporal }},
        }) });
        const run = Limited.case(b, in.test_step, limit_tool, "worker exits", worker_exits_seconds, 0);
        run.addArtifactArg(program);
    }

    // zig build alloc-failures
    {
        const helper = struct {
            fn module(owner: *std.Build, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode, known: []const u8) *std.Build.Module {
                const m = owner.createModule(.{
                    .root_source_file = owner.path("tools/checks/alloc_failures.zig"),
                    .target = target,
                    .optimize = optimize,
                });
                m.addAnonymousImport("alloc_failures_known", .{ .root_source_file = owner.path(known) });
                return m;
            }
        }.module;

        const module = b.createModule(.{
            .root_source_file = b.path("src/alloc_failure.zig"),
            .target = in.target,
            .optimize = in.optimize,
            .error_tracing = testErrorTracing(in.optimize),
            .link_libc = true,
            .imports = &.{
                .{ .name = "protobuf", .module = in.protobuf },
                .{ .name = "core_c", .module = in.core_c },
                .{ .name = "alloc_failures", .module = helper(b, in.target, in.optimize, "tools/checks/alloc_failures.zon") },
            },
        });
        module.addOptions("build_options", in.build_options);
        linkCoreLib(module, in.target, in.core.lib);
        // The SDK files the cases import bring their own tests, which the SDK's test binary
        // runs, so by default only the cases of src/alloc_failure.zig run here.
        const tests = b.addTest(.{
            .name = "alloc-failures",
            .root_module = module,
            .filters = if (in.test_filters.len > 0) in.test_filters else &.{"alloc_failure.test."},
        });
        b.step("alloc-failures", "Fail every allocation of the SDK's user-path functions once and expect error.OutOfMemory").dependOn(&b.addRunArtifact(tests).step);
        // Other goals' pipelines run `zig build test`, so an API change to a tested function
        // must break the compile there. The cases themselves run only under
        // `zig build alloc-failures`.
        in.test_step.dependOn(&tests.step);

        const fixtures = "tools/checks/fixtures/alloc_failures/";
        for ([_]struct { name: []const u8, root: []const u8, known: []const u8, exit_code: u8, stderr: []const u8 }{
            .{ .name = "wrong error", .root = "wrong_error.zig", .known = "empty.zon", .exit_code = 1, .stderr = "alloc-failures: fixture.wrong_error: fail index 1: returned error.InvalidInput instead of error.OutOfMemory" },
            .{ .name = "clean", .root = "correct.zig", .known = "empty.zon", .exit_code = 0, .stderr = "All 3 tests passed." },
            .{ .name = "known finding", .root = "wrong_error.zig", .known = "known.zon", .exit_code = 0, .stderr = "All 2 tests passed." },
            .{ .name = "stale entry", .root = "correct.zig", .known = "stale.zon", .exit_code = 1, .stderr = "alloc-failures: fixture.arena: listed in the known-findings file for temporal-sdk-zig-example but no longer fails; remove its entry" },
            .{ .name = "unknown case", .root = "correct.zig", .known = "gone.zon", .exit_code = 1, .stderr = "alloc-failures: fixture.gone: listed in the known-findings file for temporal-sdk-zig-example, but no case has that name" },
            .{ .name = "case only in a comment", .root = "commented.zig", .known = "commented.zon", .exit_code = 1, .stderr = "alloc-failures: fixture.commented: listed in the known-findings file for temporal-sdk-zig-example, but no case has that name" },
        }) |case| {
            const fixture = b.addTest(.{
                .name = b.fmt("alloc-failures-fixture-{s}", .{std.mem.sliceTo(case.root, '.')}),
                .root_module = b.createModule(.{
                    .root_source_file = b.path(b.fmt("{s}{s}", .{ fixtures, case.root })),
                    .target = b.graph.host,
                    .optimize = .Debug,
                    .imports = &.{.{ .name = "alloc_failures", .module = helper(b, b.graph.host, .Debug, b.fmt("{s}{s}", .{ fixtures, case.known })) }},
                }),
            });
            // addRunArtifact would turn on test-runner mode and hide the exit code.
            const run = std.Build.Step.Run.create(b, b.fmt("check alloc-failures {s}", .{case.name}));
            run.addArtifactArg(fixture);
            run.has_side_effects = true;
            run.expectExitCode(case.exit_code);
            run.expectStdErrMatch(case.stderr);
            in.test_step.dependOn(&run.step);
        }
    }

    // zig build api
    const api_lister, const api_options = api: {
        const source = "tools/checks/api_list.zig";
        const lister = checkTool(b, "api-list", source);
        lister.root_module.addImport("api_root", checkSdkModule(b, in, b.path("src/temporal.zig")));
        const options = b.addOptions();
        options.addOption([]const u8, "root_name", "temporal");
        options.addOption([]const []const u8, "skip", &.{"proto"});
        lister.root_module.addOptions("api_options", options);
        const run = b.addRunArtifact(lister);
        run.addPassthruArgs();
        b.step("api", "List the public names reachable from the package root").dependOn(&run.step);

        const fixture = checkTool(b, "api-list-fixture", source);
        fixture.root_module.addImport("api_root", b.createModule(.{
            .root_source_file = b.path("tools/checks/fixtures/api/root.zig"),
            .target = b.graph.host,
            .optimize = .Debug,
        }));
        const fixture_options = b.addOptions();
        fixture_options.addOption([]const u8, "root_name", "fixture");
        fixture_options.addOption([]const []const u8, "skip", &.{"generated"});
        fixture.root_module.addOptions("api_options", fixture_options);

        const list = addCheckCase(b, in.test_step, fixture, "api list", 0);
        list.addCheck(.{ .expect_stdout_snapshot = b.path("tools/checks/fixtures/api/list.expected.txt") });
        const bad_arg = addCheckCase(b, in.test_step, fixture, "api unexpected argument", 2);
        bad_arg.addArg("unexpected");
        bad_arg.expectStdErrMatch("api: takes no arguments");
        bad_arg.expectStdOutEqual("");
        const kinds = addCheckCase(b, in.test_step, fixture, "api list kinds", 0);
        kinds.addArg("--kinds");
        kinds.addCheck(.{ .expect_stdout_snapshot = b.path("tools/checks/fixtures/api/kinds.expected.txt") });
        const kinds_extra = addCheckCase(b, in.test_step, fixture, "api kinds extra argument", 2);
        kinds_extra.addArgs(&.{ "--kinds", "--kinds" });
        kinds_extra.expectStdErrEqual("api: takes no arguments except --kinds\n");
        kinds_extra.expectStdOutEqual("");

        // The "check api large root" case exercises four paths to a wide namespace,
        // producing a list about three times the size of the SDK's.
        const large = checkTool(b, "api-list-large-fixture", source);
        large.root_module.addImport("api_root", b.createModule(.{
            .root_source_file = b.path("tools/checks/fixtures/api/large.zig"),
            .target = b.graph.host,
            .optimize = .Debug,
        }));
        const large_options = b.addOptions();
        large_options.addOption([]const u8, "root_name", "large");
        large_options.addOption([]const []const u8, "skip", &.{});
        large.root_module.addOptions("api_options", large_options);
        const large_list = addCheckCase(b, in.test_step, large, "api large root", 0);
        large_list.expectStdOutMatch("large.c.S99.f29\n");

        // A reader that closes the pipe early ends the lister with exit 0 and no diagnostic.
        // The large list is far above a pipe buffer, so the lister's write fails every time.
        const closed = b.addSystemCommand(&.{"sh"});
        closed.setName("check api closed stdout");
        closed.has_side_effects = true;
        closed.addFileArg(b.path("tools/checks/fixtures/api/closed_stdout.sh"));
        closed.addArtifactArg(large);
        closed.expectExitCode(0);
        closed.expectStdErrEqual("exit=0\n");
        closed.expectStdOutEqual("large.a\n");
        in.test_step.dependOn(&closed.step);

        break :api .{ lister, options };
    };

    // zig build docs-check
    {
        const tool = checkTool(b, "docs-check", "tools/checks/docs_check.zig");
        in.test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "docs-check-tool", .root_module = tool.root_module, .filters = in.test_filters })).step);
        // The same emitted directory that zig build docs installs, read in the cache, so test
        // and docs-check never write to zig-out/docs.
        const output = addCheckCase(b, in.test_step, tool, "docs output", 0);
        output.addArg("output");
        output.addDirectoryArg(in.docs);
        // The guide's declaration links are checked against the public names and their kinds;
        // this run's stdout is captured, unlike the api step's passthru run.
        const api_list_run = b.addRunArtifact(api_lister);
        api_list_run.addArg("--kinds");
        const api_list = api_list_run.captureStdOut(.{});
        const guide = addCheckCase(b, in.test_step, tool, "docs guide", 0);
        guide.addArg("guide");
        guide.addDirectoryArg(b.path("."));
        guide.addArgs(&.{ "docs/concepts.md", "README.md" });
        guide.addFileArg(api_list);
        guide.addArg(docs_url);
        const step = b.step("docs-check", "Check that zig build docs emits index.html and sources.tar for the temporal module, and docs/concepts.md's links");
        step.dependOn(&output.step);
        step.dependOn(&guide.step);
    }

    // zig build api-diff
    {
        const base = b.option([]const u8, "base", "api-diff: the commit to compare from (required)");
        const head = b.option([]const u8, "head", "api-diff: the commit to compare to (default: the working tree)");
        const step = b.step("api-diff", "List the public names added and removed between -Dbase and -Dhead");
        const tool = checkTool(b, "api-diff", "tools/checks/api_diff.zig");

        if (base) |base_ref| {
            const compare = b.addRunArtifact(tool);
            compare.addArg("compare");
            for ([_][]const u8{ "base", "head" }, [_]?[]const u8{ base_ref, head }) |option, maybe_ref| {
                const lister = if (maybe_ref) |ref| lister: {
                    const export_tree = b.addRunArtifact(tool);
                    export_tree.setName(b.fmt("export -D{s}={s}", .{ option, ref }));
                    export_tree.has_side_effects = true;
                    export_tree.addArg("export");
                    export_tree.addDirectoryArg(b.path("."));
                    export_tree.addArgs(&.{ option, ref });
                    const tree = export_tree.addOutputDirectoryArg2("tree", .{});

                    const lister = checkTool(b, b.fmt("api-list-{s}", .{option}), "tools/checks/api_list.zig");
                    lister.step.name = b.fmt("compile the public names of -D{s}={s}", .{ option, ref });
                    lister.root_module.addImport("api_root", checkSdkModule(b, in, tree.path(b, "src/temporal.zig")));
                    lister.root_module.addOptions("api_options", api_options);
                    break :lister lister;
                } else api_lister;
                const list = b.addRunArtifact(lister);
                compare.addFileArg(list.captureStdOut(.{}));
            }
            step.dependOn(&compare.step);
        } else {
            step.dependOn(&b.addFail("api-diff: pass -Dbase=<ref>, the commit to compare from (-Dhead=<ref> is optional; the default is the working tree)").step);
        }

        const compare = addCheckCase(b, in.test_step, tool, "api-diff compare", 0);
        compare.addArg("compare");
        compare.addFileArg(b.path("tools/checks/fixtures/api_diff/base.txt"));
        compare.addFileArg(b.path("tools/checks/fixtures/api_diff/head.txt"));
        compare.addCheck(.{ .expect_stdout_snapshot = b.path("tools/checks/fixtures/api_diff/compare.expected.txt") });

        const unknown_ref = addCheckCase(b, in.test_step, tool, "api-diff unknown ref", 1);
        unknown_ref.addArg("export");
        unknown_ref.addDirectoryArg(b.path("."));
        unknown_ref.addArgs(&.{ "base", "refs/heads/api-diff-test-no-such-ref" });
        _ = unknown_ref.addOutputDirectoryArg2("tree", .{});
        unknown_ref.expectStdErrMatch("-Dbase=refs/heads/api-diff-test-no-such-ref");
    }

    // The b.dependency argument the docs give for the test server release names a declared
    // option (tools/checks/test_server_version_option.zig reads build.zig and the docs).
    {
        const tool = checkTool(b, "test-server-version-option", "tools/checks/test_server_version_option.zig");
        const run = b.addRunArtifact(b.addTest(.{ .name = "test-server-version-option", .root_module = tool.root_module, .filters = in.test_filters }));
        run.setCwd(b.path("."));
        run.has_side_effects = true;
        in.test_step.dependOn(&run.step);
    }

    // zig build dupes
    {
        const min_tokens = b.option(u32, "dupes-min-tokens", "dupes: smallest duplicated run in tokens (default: 100)") orelse 100;
        const tool = checkTool(b, "dupes", "tools/checks/dupes.zig");
        const run = b.addRunArtifact(tool);
        run.addDirectoryArg(b.path("."));
        run.addArgs(&.{ "--min-tokens", b.fmt("{d}", .{min_tokens}) });
        run.addPassthruArgs();
        run.has_side_effects = true;
        b.step("dupes", "Report duplicated code in hand-written Zig").dependOn(&run.step);
        const tests = b.addTest(.{ .name = "dupes-tool", .root_module = tool.root_module, .filters = in.test_filters });
        in.test_step.dependOn(&b.addRunArtifact(tests).step);

        const fixtures = b.path("tools/checks/fixtures/dupes");
        const report = addCheckCase(b, in.test_step, tool, "dupes report", 0);
        report.addDirectoryArg(fixtures);
        report.addArgs(&.{ "--min-tokens", "14", "c.zig", "b.zig", "a.zig" });
        report.addCheck(.{ .expect_stdout_snapshot = fixtures.path(b, "report.expected.txt") });
        report.expectStdErrEqual("");

        const missing = addCheckCase(b, in.test_step, tool, "dupes missing path", 1);
        missing.addDirectoryArg(fixtures);
        missing.addArg("dupes-test-no-such-path");
        missing.expectStdErrMatch("dupes: cannot read dupes-test-no-such-path: FileNotFound");
        missing.expectStdOutEqual("");

        const absent = addCheckCase(b, in.test_step, tool, "dupes default roots absent", 0);
        absent.addDirectoryArg(fixtures);
        absent.expectStdOutEqual("0 groups of 100 or more tokens in 0 files\n");
        absent.expectStdErrEqual("");

        const invalid = addCheckCase(b, in.test_step, tool, "dupes invalid minimum", 2);
        invalid.addDirectoryArg(fixtures);
        invalid.addArgs(&.{ "--min-tokens", "0" });
        invalid.expectStdErrMatch("dupes: --min-tokens must be a positive integer");
        invalid.expectStdOutEqual("");
    }

    // zig build fuzz
    {
        const seconds = b.option(u32, "fuzz-seconds", "fuzz: seconds to fuzz each target (default: 30)") orelse 30;
        const hang_seconds = b.option(u32, "fuzz-hang-seconds", "fuzz: seconds without progress after which a target counts as hung (default: 30)") orelse 30;
        const selected = b.option([]const u8, "fuzz-target", "Internal option set by the fuzz step on its nested build: fuzz only this target (with --fuzz)");
        const step = b.step("fuzz", "Fuzz each target for a time box and fail on a crash");
        const known = "tools/checks/fuzz.zon";
        const targets = findFuzzTargets(b);

        var source: std.Io.Writer.Allocating = .init(b.allocator);
        for (targets) |target| {
            source.writer.print("pub const @\"{s}\" = [_][]const u8{{\n", .{target.name}) catch @panic("OOM");
            for (target.corpus) |file| {
                source.writer.print("    @embedFile(\"{s}/{s}\"),\n", .{ target.name, file }) catch @panic("OOM");
            }
            source.writer.writeAll("};\n") catch @panic("OOM");
        }
        const corpus = b.createModule(.{ .root_source_file = b.addWriteFiles().add("fuzz_corpus.zig", source.written()) });
        for (targets) |target| for (target.corpus) |file| {
            const path = b.fmt("{s}/{s}", .{ target.name, file });
            corpus.addAnonymousImport(path, .{ .root_source_file = b.path(b.fmt("src/fuzz/{s}", .{path})) });
        };

        // The fuzz-targets module, and the same module over a fixture that lists one
        // finding, so the guard idiom `return fuzz.known(target, bead)` must compile.
        var modules: [2]*std.Build.Module = undefined;
        for (&modules, [_][]const u8{ known, "tools/checks/fixtures/fuzz/guard.zon" }) |*module, known_path| {
            module.* = b.createModule(.{
                .root_source_file = b.path("src/fuzz.zig"),
                .target = in.target,
                .optimize = in.optimize,
                .error_tracing = testErrorTracing(in.optimize),
                .link_libc = true,
                .imports = &.{
                    .{ .name = "protobuf", .module = in.protobuf },
                    .{ .name = "core_c", .module = in.core_c },
                    .{ .name = "fuzz_corpus", .module = corpus },
                },
            });
            module.*.addOptions("build_options", in.build_options);
            module.*.addAnonymousImport("fuzz_known", .{ .root_source_file = b.path(known_path) });
            linkCoreLib(module.*, in.target, in.core.lib);
        }
        const module, const guard_module = modules;
        // The SDK files a target imports bring their tests into this module; the SDK's own
        // test binary runs those (src/nexus/wire.zig alone brings over 700), so by default
        // only the tests of src/fuzz.zig run here.
        const filters: []const []const u8 = if (in.test_filters.len > 0) in.test_filters else &.{"fuzz.test."};
        const tests = b.addTest(.{ .name = "fuzz-targets", .root_module = module, .filters = filters });
        in.test_step.dependOn(&b.addRunArtifact(tests).step);
        const guard_tests = b.addTest(.{ .name = "fuzz-known-guard", .root_module = guard_module, .filters = &.{"known compiles as a guard"} });
        in.test_step.dependOn(&b.addRunArtifact(guard_tests).step);

        const tool = checkTool(b, "fuzz", "tools/checks/fuzz.zig");
        if (selected) |name| {
            for (targets) |target| {
                if (std.mem.eql(u8, target.name, name)) break;
            } else std.process.fatal("no fuzz target named {s}", .{name});
            const single = b.addTest(.{
                .name = "fuzz-targets",
                .root_module = module,
                .filters = &.{b.fmt("fuzz {s}", .{name})},
                // Only LLVM emits the coverage sections --fuzz reads. Zig 0.17.1's own x86_64
                // backend, its default for Debug on x86_64 Linux, emits none, and the fuzzer
                // then panics with "missing __start___sancov_cntrs symbol".
                .use_llvm = true,
            });
            step.dependOn(&b.addRunArtifact(single).step);
        } else {
            const run = b.addRunArtifact(tool);
            run.addDirectoryArg(b.path("."));
            run.addArg(known);
            run.addFileArg(.zig_exe);
            run.addDirectoryArg2(b.graph.path(.local_cache, ""), .{ .make_absolute = true });
            run.addDirectoryArg2(b.graph.path(.install_prefix, "fuzz"), .{ .make_absolute = true });
            run.addArg(b.fmt("{d}", .{seconds}));
            run.addArg(b.fmt("{d}", .{hang_seconds}));
            for (targets) |target| run.addArg(target.name);
            run.addArgs(&.{ "--", b.fmt("-Doptimize={t}", .{in.optimize}) });
            if (in.forwarded.core_lib) |path| {
                run.addArg(b.fmt("-Dcore-lib={s}", .{path}));
            } else if (in.forwarded.core_bundle == null and in.target.query.isNative() and pathExists(b, core_header)) {
                // Cargo built the core. A nested build would rerun cargo, get a fresh copy
                // of the library and relink the target inside its box, so it links this one.
                // Nested builds fuzz the host, so only a core built for the host is passed.
                run.addFileArg2(in.core.lib, .{ .prefix = "-Dcore-lib=", .make_absolute = true });
            }
            if (in.forwarded.core_bundle) |path| run.addArg(b.fmt("-Dcore-bundle={s}", .{path}));
            if (in.forwarded.protoc) |path| run.addArg(b.fmt("-Dprotoc={s}", .{path}));
            run.stdio = .inherit;
            run.has_side_effects = true;
            step.dependOn(&run.step);
        }

        const tool_tests = b.addTest(.{ .name = "fuzz-tool", .root_module = tool.root_module, .filters = in.test_filters });
        in.test_step.dependOn(&b.addRunArtifact(tool_tests).step);
        const fixtures = b.path("tools/checks/fixtures/fuzz");
        for ([_]struct { name: []const u8, target: []const u8, seconds: []const u8, exit_code: u8 }{
            .{ .name = "fuzz crash", .target = "crashes", .seconds = "5", .exit_code = 1 },
            .{ .name = "fuzz clean", .target = "clean", .seconds = "3", .exit_code = 0 },
        }) |case| {
            // A fresh directory per build: concurrent and successive builds share .zig-cache.
            const dir = b.tmpPath();
            const run = addCheckCase(b, in.test_step, tool, case.name, case.exit_code);
            run.addDirectoryArg(fixtures);
            run.addArg("known.zon");
            run.addFileArg(.zig_exe);
            run.addDirectoryArg2(dir.path(b, "cache"), .{ .make_absolute = true });
            run.addDirectoryArg2(dir.path(b, "crashes"), .{ .make_absolute = true });
            run.addArgs(&.{ case.seconds, "30", case.target });
            removeAfterPass(b, in.test_step, run, dir);
            if (case.exit_code == 1) {
                run.expectStdOutMatch("crashes: crash (");
                run.expectStdOutMatch("input saved to");
                run.expectStdErrMatch("fuzz: crashes: building and replaying the corpus in process group ");
            } else {
                run.expectStdOutEqual("clean: no crash in 3 s\n");
                run.expectStdErrMatch("fuzz: clean: fuzzing for 3 s in process group ");
            }
        }

        const stale = addCheckCase(b, in.test_step, tool, "fuzz stale entry", 1);
        stale.addDirectoryArg(fixtures);
        stale.addArg("stale.zon");
        stale.addFileArg(.zig_exe);
        stale.addArgs(&.{ "stale-cache-not-created", "stale-crashes-not-created", "3", "30", "clean" });
        stale.expectStdOutEqual("stale: gone temporal-sdk-zig-example (no such target; remove the entry)\n");
        stale.expectStdErrEqual("");

        const usage = addCheckCase(b, in.test_step, tool, "fuzz usage", 2);
        usage.addDirectoryArg(fixtures);
        usage.addArg("known.zon");
        usage.addFileArg(.zig_exe);
        usage.addArgs(&.{ "usage-cache-not-created", "usage-crashes-not-created", "3" });
        usage.expectStdErrMatch("fuzz: usage: ");
        usage.expectStdOutEqual("");

        // `zig build fuzz` in a terminal: the build runner gives the wrapper CLICOLOR_FORCE
        // (Run.color .auto with inherited stdio), so the nested build colors its crash line.
        // The crash must still be reported as one, with its input saved.
        // A fresh directory per build: concurrent and successive builds share .zig-cache.
        const colored_dir = b.tmpPath();
        const colored = addCheckCase(b, in.test_step, tool, "fuzz crash in color", 1);
        colored.color = .enable;
        colored.addDirectoryArg(fixtures);
        colored.addArg("known.zon");
        colored.addFileArg(.zig_exe);
        colored.addDirectoryArg2(colored_dir.path(b, "cache"), .{ .make_absolute = true });
        colored.addDirectoryArg2(colored_dir.path(b, "crashes"), .{ .make_absolute = true });
        colored.addArgs(&.{ "5", "30", "crashes" });
        removeAfterPass(b, in.test_step, colored, colored_dir);
        colored.expectStdOutMatch("crashes: crash (");
        colored.expectStdOutMatch("input saved to");
        colored.expectStdErrMatch("fuzz: crashes: building and replaying the corpus in process group ");

        // Targets that loop forever on a non-empty input. hangs_on_corpus hangs on its corpus
        // entry when the build runner replays the corpus as a plain test, which only the test
        // timeout stops; hangs_when_fuzzed hangs on the same entry only inside the fuzzer, in
        // the warm-up; hangs_late passes the warm-up and hangs early in the timed run.
        // The timed run's box (`seconds`) counts from the spawn of the nested build. At its
        // deadline a fuzzer that has not yet stalled is reported as `no crash`, and one that has
        // written no input file as `the fuzzer did not start within <n> s`, a failure:
        // never_starts's fixture build stops its timed run before the test, so its fuzzer never
        // starts however long the box. A case that expects a hang in the timed run needs a box
        // far above the nested build's start-up time, which is seconds on a loaded runner; a
        // detected hang ends the run, so a long box costs nothing when the case passes.
        for ([_]struct { name: []const u8, target: []const u8, seconds: []const u8, stdout: []const u8, stderr: []const u8 }{
            .{
                .name = "fuzz hang in warm-up",
                .target = "hangs_on_corpus",
                .seconds = "3",
                .stdout = "hangs_on_corpus: cannot run (hung in the warm-up: no progress for 3 s; cannot read the input: ReplayedOutsideTheFuzzer)\n",
                .stderr = "fuzz: hangs_on_corpus: building and replaying the corpus in process group ",
            },
            .{
                .name = "fuzz hang in the warm-up's fuzzer",
                .target = "hangs_when_fuzzed",
                .seconds = "3",
                .stdout = "hangs_when_fuzzed: hung in the warm-up (no progress for 3 s); input saved to ",
                .stderr = "fuzz: hangs_when_fuzzed: no progress for 3 s in the warm-up; stopping process group ",
            },
            .{
                .name = "fuzz hang while fuzzing",
                .target = "hangs_late",
                .seconds = "60",
                .stdout = "hangs_late: hung while fuzzing (no progress for 3 s); input saved to ",
                .stderr = "fuzz: hangs_late: fuzzing for 60 s in process group ",
            },
            .{
                .name = "fuzz fuzzer did not start",
                .target = "never_starts",
                .seconds = "3",
                .stdout = "never_starts: the fuzzer did not start within 3 s\n",
                .stderr = "fuzz: never_starts: fuzzing for 3 s in process group ",
            },
        }) |case| {
            // A fresh directory per build: concurrent and successive builds share .zig-cache.
            const dir = b.tmpPath();
            const run = addCheckCase(b, in.test_step, tool, case.name, 1);
            run.addDirectoryArg(fixtures);
            run.addArg("known.zon");
            run.addFileArg(.zig_exe);
            run.addDirectoryArg2(dir.path(b, "cache"), .{ .make_absolute = true });
            run.addDirectoryArg2(dir.path(b, "crashes"), .{ .make_absolute = true });
            run.addArgs(&.{ case.seconds, "3", case.target });
            removeAfterPass(b, in.test_step, run, dir);
            run.expectStdOutMatch(case.stdout);
            run.expectStdErrMatch(case.stderr);
        }
    }

    // The default configuration requests no lazy dependency but the host's protoc and the
    // target's core bundle (scripts/lazy-deps-check.sh): every command, `zig build core`
    // included, configures the whole graph, so any other request would make each of them
    // fetch a package it does not build. The scripts need bash. The core options are forwarded
    // as nestedBuild does, so a build given -Dprotoc, -Dcore-lib or -Dcore-bundle does not need
    // the pinned protoc for the check's own configure.
    if (b.isRoot() and b.graph.host.result.os.tag != .windows) {
        const check = b.addSystemCommand(&.{ "bash", "scripts/lazy-deps-check.sh", b.graph.zig_exe });
        if (in.forwarded.core_lib) |path| check.addArg(b.fmt("-Dcore-lib={s}", .{path}));
        if (in.forwarded.core_bundle) |path| check.addArg(b.fmt("-Dcore-bundle={s}", .{path}));
        if (in.forwarded.protoc) |path| check.addArg(b.fmt("-Dprotoc={s}", .{path}));
        check.setName("check lazy dependencies");
        check.setCwd(b.path("."));
        check.has_side_effects = true;
        in.test_step.dependOn(&check.step);
        const script_test = b.addSystemCommand(&.{ "bash", "scripts/lazy-deps-check-test.sh" });
        script_test.setName("check lazy dependencies script");
        // The real-Zig case runs this Zig, not whichever zig is first on PATH.
        script_test.setEnvironmentVariable("ZIG", b.graph.zig_exe);
        script_test.setCwd(b.path("."));
        script_test.has_side_effects = true;
        in.test_step.dependOn(&script_test.step);
        // CI's hosted jobs run scripts/fetch-packages.sh to fill the zig-pkg cache they build from.
        const fetch_test = b.addSystemCommand(&.{ "bash", "scripts/fetch-packages-test.sh" });
        fetch_test.setName("fetch packages script");
        fetch_test.setCwd(b.path("."));
        fetch_test.has_side_effects = true;
        in.test_step.dependOn(&fetch_test.step);
    }

    // zig build lint
    //
    // zlinter is a lazy dependency that only lint uses. Zig 0.17.1 configures one graph for all
    // steps without telling build.zig which were requested, and a lazyImport at configure time
    // fetches, so without -Dzlinter lint is a nested `zig build lint -Dzlinter=true` and only
    // that configuration requests zlinter: `zig build core`, test and samples-test never fetch it.
    const with_zlinter = b.option(bool, "zlinter", "Internal option set by the lint step on its nested build") orelse false;
    if (b.isRoot() and !with_zlinter) {
        const nested = nestedBuild(b, "lint", "-Dzlinter=true", in.optimize, in.forwarded);
        // Arguments after `--` reach the linter, as they do without the nested build.
        nested.addArg("--");
        nested.addPassthruArgs();
        b.step("lint", "Lint hand-written Zig with zlinter").dependOn(&nested.step);
    } else if (b.isRoot()) if (b.lazyImport(@This(), "zlinter")) |zlinter| {
        var linter = zlinter.builder(b, .{});
        linter.addRule(.{ .builtin = .file_naming }, .{});
        linter.addRule(.{ .builtin = .no_comment_out_code }, .{ .severity = .@"error" });
        linter.addRule(.{ .builtin = .no_deprecated }, .{ .severity = .@"error" });
        linter.addRule(.{ .builtin = .no_hidden_allocations }, .{ .severity = .@"error" });
        linter.addRule(.{ .builtin = .no_inferred_error_unions }, .{ .severity = .@"error" });
        linter.addRule(.{ .builtin = .no_literal_only_bool_expression }, .{});
        linter.addRule(.{ .builtin = .no_panic }, .{ .severity = .@"error" });
        linter.addRule(.{ .builtin = .no_swallow_error }, .{
            .detect_catch_unreachable = .off,
            .detect_else_unreachable = .off,
            .detect_empty_catch = .@"error",
            .detect_empty_else = .@"error",
        });
        linter.addRule(.{ .builtin = .no_todo }, .{ .severity = .@"error" });
        linter.addRule(.{ .builtin = .no_unsafe_undefined }, .{
            .return_value = .@"error",
            .break_value = .@"error",
            .const_value = .@"error",
            .optional_value = .@"error",
            .pointer_value = .@"error",
            .enum_or_union_value = .@"error",
            .primitive_scalar_value = .@"error",
        });
        linter.addRule(.{ .builtin = .no_unused }, .{ .container_declaration = .@"error" });
        linter.addRule(.{ .builtin = .switch_case_ordering }, .{ .else_is_last = .@"error" });
        const include_dirs = [_]std.Build.LazyPath{
            b.path("src"),
            b.path("tools"),
            b.path("examples"),
            b.path("samples"),
            b.path("conformance"),
        };
        linter.addPaths(.{
            .include_dirs = if (pathExists(b, "conformance")) &include_dirs else include_dirs[0 .. include_dirs.len - 1],
            .exclude_dirs = &.{ b.path("src/proto"), b.path("tools/checks/fixtures") },
            .exclude_files = &.{ b.path("src/proto.zig"), b.path("samples/dispatch.zig"), b.path("tools/test_runner/main.zig") },
        });
        const scan = linter.build().cast(std.Build.Step.Run).?;
        // zlinter resolves the build configuration relative to its working directory.
        scan.setCwd(b.path("."));
        const lint = b.step("lint", "Lint hand-written Zig with zlinter");
        lint.dependOn(&scan.step);

        for ([_]struct { name: []const u8, rule: []const u8 }{
            .{ .name = "check zlinter rejects an inferred error union", .rule = "no_inferred_error_unions" },
            .{ .name = "check zlinter rejects a literal-only condition", .rule = "no_literal_only_bool_expression" },
            .{ .name = "check zlinter rejects a panic", .rule = "no_panic" },
            .{ .name = "check zlinter rejects a swallowed error", .rule = "no_swallow_error" },
            .{ .name = "check zlinter rejects an unsafe undefined initializer", .rule = "no_unsafe_undefined" },
            .{ .name = "check zlinter rejects an unused declaration", .rule = "no_unused" },
        }) |case| {
            const fixture = b.addRunArtifact(scan.producer.?);
            fixture.setCwd(b.path("."));
            fixture.setName(case.name);
            fixture.addArg("--zig_exe");
            fixture.addFileArg(.zig_exe);
            fixture.addArg("--zig_lib_directory");
            fixture.addDirectoryArg(.zig_lib);
            fixture.addArgs(&.{ "--rule", case.rule });
            fixture.addArg("--include");
            fixture.addFileArg(b.path("tools/checks/fixtures/lint/bad.zig"));
            fixture.expectExitCode(2);
            fixture.expectStdOutMatch(case.rule);
            lint.dependOn(&fixture.step);
        }
    };

    // zig build test-allocators
    {
        const tool = checkTool(b, "test-allocators", "tools/checks/test_allocators.zig");
        const run = b.addRunArtifact(tool);
        run.addDirectoryArg(b.path("."));
        run.addArg("tools/checks/test_allocators.zon");
        run.has_side_effects = true;
        run.setName("check test-allocators tree");
        b.step("test-allocators", "Check that tests allocate through std.testing.allocator").dependOn(&run.step);
        in.test_step.dependOn(&run.step);

        const fixtures = b.path("tools/checks/fixtures/test_allocators");
        const page = addCheckCase(b, in.test_step, tool, "test-allocators page allocator", 1);
        page.addDirectoryArg(fixtures);
        page.addArgs(&.{ "empty.zon", "./page.zig", "page.zig" });
        page.addCheck(.{ .expect_stdout_snapshot = fixtures.path(b, "page.expected.txt") });
        page.expectStdErrEqual("");

        const stale = addCheckCase(b, in.test_step, tool, "test-allocators stale entry", 1);
        stale.addDirectoryArg(fixtures);
        stale.addArgs(&.{ "stale.zon", "page.zig" });
        stale.addCheck(.{ .expect_stdout_snapshot = fixtures.path(b, "stale.expected.txt") });
        stale.expectStdErrEqual("");

        const clean = addCheckCase(b, in.test_step, tool, "test-allocators clean file", 0);
        clean.addDirectoryArg(fixtures);
        clean.addArgs(&.{ "empty.zon", "clean.zig" });
        clean.expectStdOutEqual("");
        clean.expectStdErrEqual("");
    }

    // hang report (tools/test_runner)
    if (testRunner(b)) |runner| {
        const fixtures = "tools/checks/fixtures/hang_report/";
        const Fixture = struct {
            fn build(owner: *std.Build, name: []const u8, root: []const u8, test_runner: std.Build.Step.Compile.TestRunner) *std.Build.Step.Compile {
                return owner.addTest(.{
                    .name = owner.fmt("hang-report-fixture-{s}", .{name}),
                    .root_module = owner.createModule(.{
                        .root_source_file = owner.path(owner.fmt("{s}{s}", .{ fixtures, root })),
                        .target = owner.graph.host,
                        .optimize = .Debug,
                    }),
                    .test_runner = test_runner,
                });
            }
        };
        const hang = Fixture.build(b, "hang", "hang.zig", runner);
        const slow = Fixture.build(b, "slow", "slow.zig", runner);

        const tool = checkTool(b, "hang-report-check", "tools/checks/hang_report.zig");
        const names = addCheckCase(b, in.test_step, tool, "hang report names a waiting test", 0);
        // "in <function> (" is a frame's own line: the bare name also appears in its caller's source line.
        names.addArgs(&.{ "60", "still running after", "waits forever on an event nothing sets", "in waitsForever (", "in helperWaitsForever (", "--" });
        names.addArtifactArg(hang);
        names.addArg("--hang-report=2");

        // A hung test may be stuck holding std's stderr lock; the report must not wait for it.
        const stderr_held = Fixture.build(b, "stderr-held", "stderr_held.zig", runner);
        const held = addCheckCase(b, in.test_step, tool, "hang report names a test while stderr is held", 0);
        held.addArgs(&.{ "60", "still running after", "waits while another thread holds stderr", "in holdsStderrForever (", "--" });
        held.addArtifactArg(stderr_held);
        held.addArg("--hang-report=2");

        // A test may point fd 2 at /dev/null, as EphemeralServer's OutputRedirect does while a
        // dev server starts; the report must still reach the stderr the runner started with.
        const redirected = Fixture.build(b, "stderr-redirected", "stderr_redirected.zig", runner);
        const redirect = addCheckCase(b, in.test_step, tool, "hang report names a test whose stderr is redirected", 0);
        redirect.addArgs(&.{ "60", "still running after", "waits forever with stderr pointed at /dev/null", "in waitsWithStderrRedirected (", "end of the report for", "--" });
        redirect.addArtifactArg(redirected);
        redirect.addArg("--hang-report=2");

        // addRunArtifact would turn on test-runner mode and hide the output. The report's first
        // line is matched without its elapsed seconds, which a stall of the whole process makes
        // larger than the limit; each fixture passes only once the report has frozen its thread
        // and let it go, which proves the report came while the test ran. The test may pass and
        // the process end before the report has printed the stacks, so only its first line is
        // matched.
        const RunsToPass = struct {
            fn add(owner: *std.Build, test_step: *std.Build.Step, name: []const u8, fixture: *std.Build.Step.Compile, test_name: []const u8) void {
                const run = std.Build.Step.Run.create(owner, owner.fmt("check hang report {s}", .{name}));
                run.addArtifactArg(fixture);
                run.addArg("--hang-report=1");
                run.has_side_effects = true;
                run.expectExitCode(0);
                run.expectStdErrMatch(owner.fmt("test-hang-report: '{s}' is still running after ", .{test_name}));
                run.expectStdErrMatch("All 1 tests passed.");
                test_step.dependOn(&run.step);
            }
        };
        const outlasts = Fixture.build(b, "outlasts", "outlasts.zig", runner);
        RunsToPass.add(b, in.test_step, "slow test passes", outlasts, "outlasts.test.passes once the report has let it go");

        // With the report off, the output is Zig's runner's, byte for byte.
        const off = std.Build.Step.Run.create(b, "check hang report off");
        off.addArtifactArg(slow);
        off.addArg("--hang-report=0");
        off.has_side_effects = true;
        off.expectExitCode(0);
        off.expectStdErrEqual("1/1 slow.test.finishes after the limit...OK\nAll 1 tests passed.\n");
        in.test_step.dependOn(&off.step);

        in.test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "hang-report-check-tool", .root_module = tool.root_module, .filters = in.test_filters })).step);

        // In the build runner's mode, the runner names a failed test's error on stderr before
        // its trace, which in ReleaseSafe may be symbolized at the wrong line or be empty. It
        // also prints only the failing test's own log lines and error return trace, and a test
        // that crashes still gets its log lines printed.
        const TestRunnerFixture = struct {
            fn build(owner: *std.Build, name: []const u8, test_runner: std.Build.Step.Compile.TestRunner) *std.Build.Step.Compile {
                return owner.addTest(.{
                    .name = owner.fmt("test-runner-fixture-{s}", .{name}),
                    .root_module = owner.createModule(.{
                        .root_source_file = owner.path(owner.fmt("tools/checks/fixtures/test_runner/{s}.zig", .{name})),
                        .target = owner.graph.host,
                        .optimize = .Debug,
                    }),
                    .test_runner = test_runner,
                });
            }
        };
        const output_tool = checkTool(b, "test-runner-output-check", "tools/checks/test_runner_output.zig");
        const OutputCase = struct {
            fn add(owner: *std.Build, test_step: *std.Build.Step, check_tool: *std.Build.Step.Compile, name: []const u8, fixture: *std.Build.Step.Compile, args: []const []const u8) void {
                const case = addCheckCase(owner, test_step, check_tool, name, 0);
                case.addArgs(args);
                case.addArg("--");
                case.addArtifactArg(fixture);
                case.addArg("--hang-report=0");
            }
        };
        OutputCase.add(b, in.test_step, output_tool, "test runner names a failed test's error", TestRunnerFixture.build(b, "fails", runner), &.{
            "fails", "1", "--has='fails.test.returns a named error' failed with error.NamedByTheRunner",
        });
        // "in <function> (" is a frame's own line: the bare name also appears in a source line.
        OutputCase.add(b, in.test_step, output_tool, "test runner reports only the failing test's log lines and trace", TestRunnerFixture.build(b, "output", runner), &.{
            "fails", "3", "--has=b-line", "--has=in failHelperB (", "--lacks=a-line", "--lacks=c-line", "--lacks=in skipHelperA (", "--lacks=in startA (",
        });
        OutputCase.add(b, in.test_step, output_tool, "test runner shows a panicking test's log lines", TestRunnerFixture.build(b, "panics", runner), &.{
            "crashes", "1", "--has=p-line", "--has=the panics fixture panicked",
        });
        OutputCase.add(b, in.test_step, output_tool, "test runner shows the record a panicking format method had begun", TestRunnerFixture.build(b, "panics_in_format", runner), &.{
            "crashes", "1", "--has=f-line partial-", "--has=the format fixture panicked",
        });
        OutputCase.add(b, in.test_step, output_tool, "test runner shows a crashing test's log lines", TestRunnerFixture.build(b, "segfaults", runner), &.{
            "crashes", "1", "--has=s-line",
        });
        OutputCase.add(b, in.test_step, output_tool, "test runner shows an aborting test's log lines", TestRunnerFixture.build(b, "aborts", runner), &.{
            "crashes", "1", "--has=x-line",
        });
        in.test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "test-runner-output-check-tool", .root_module = output_tool.root_module, .filters = in.test_filters })).step);
        in.test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "test-runner-log-capture", .root_module = b.createModule(.{
            .root_source_file = b.path("tools/test_runner/log_capture.zig"),
            .target = b.graph.host,
            .optimize = .Debug,
        }), .filters = in.test_filters })).step);

        // A hanging test's log lines come before its report.
        const logs_then_hangs = Fixture.build(b, "logs-then-hangs", "logs_then_hangs.zig", runner);
        const hang_logs = addCheckCase(b, in.test_step, tool, "hang report shows the hanging test's log lines", 0);
        hang_logs.addArgs(&.{ "60", "h-line", "still running after", "in waitsAfterLogging (", "--" });
        hang_logs.addArtifactArg(logs_then_hangs);
        hang_logs.addArg("--hang-report=2");

        // A test frozen while it allocates through std.testing.allocator holds std.debug's
        // unwinder lock; the report must not wait on it forever. The fixture bounds itself.
        const busy = Fixture.build(b, "busy", "busy.zig", runner);
        RunsToPass.add(b, in.test_step, "allocating test passes", busy, "busy.test.allocates until the report has let it go");

        // Threads go on and reuse their stacks the moment the report lets them go, while another
        // holds std.debug's symbol lock; the report must use only what it read while each was
        // frozen, not wait on the lock without end, reach its end line and not crash.
        const moved_on = Fixture.build(b, "moved-on", "moved_on.zig", runner);
        const moved = addCheckCase(b, in.test_step, tool, "hang report thread that goes on before its unwind passes", 0);
        moved.addArgs(&.{
            "60",
            "'moved_on.test.goes on after the report lets it go while another thread holds the symbol lock' is still running after ",
            "moved_on: the test's thread went on after the report let it go",
            "moved_on: the thread holding std.debug's symbol lock went on after the report let it go",
            "another thread holds std.debug's symbol lock",
            "end of the report for 'moved_on.test.goes on after the report lets it go while another thread holds the symbol lock'",
            "--",
        });
        moved.addArtifactArg(moved_on);
        moved.addArg("--hang-report=1");

        // A thread may take std.debug's symbol lock after the report found it free and keep it,
        // as moved_on.zig's holder does when its setup is slow by about a second; the report
        // must still reach its end line.
        const symbol_lock_late = Fixture.build(b, "symbol-lock-late", "symbol_lock_late.zig", runner);
        const late = addCheckCase(b, in.test_step, tool, "hang report finishes when the symbol lock is taken during its lookup", 0);
        late.addArgs(&.{
            "60",
            "'symbol_lock_late.test.waits while another thread takes the symbol lock during the report' is still running after ",
            "end of the report for 'symbol_lock_late.test.waits while another thread takes the symbol lock during the report'",
            "--",
        });
        late.addArtifactArg(symbol_lock_late);
        late.addArg("--hang-report=1");

        // A thread may keep taking and releasing std.debug's symbol lock, so that no single wait
        // of the report's symbol helper lasts long; the report must still give up on symbols once
        // the helper's waits add up to 1 s and reach its end line. The churner also shows that
        // the waiting helper is named hang-report-sym, which on macOS only the thread itself can do.
        const symbol_lock_churn = Fixture.build(b, "symbol-lock-churn", "symbol_lock_churn.zig", runner);
        const churn = addCheckCase(b, in.test_step, tool, "hang report finishes while another thread keeps taking and releasing the symbol lock", 0);
        churn.addArgs(&.{
            "60",
            "'symbol_lock_churn.test.waits while another thread keeps taking and releasing the symbol lock' is still running after ",
            "symbol_lock_churn: a thread named hang-report-sym waits while this thread holds std.debug's symbol lock",
            "another thread holds std.debug's symbol lock; the stacks that follow are bare addresses",
            "end of the report for 'symbol_lock_churn.test.waits while another thread keeps taking and releasing the symbol lock'",
            "--",
        });
        churn.addArtifactArg(symbol_lock_churn);
        churn.addArg("--hang-report=1");
    }

    // zig build tsan
    {
        // Renders a known-findings file (plus an optional `called_from_lib` suppression for
        // Linux's shared sdk-core library) and adds to `run` the arguments that run `artifact`
        // with it through `exec`, which also makes a report end the process with exit 66
        // (see tools/checks/tsan_suppressions.zig), and symbolize with `symbolizer` when
        // given. `run` runs the suppressions tool.
        const Known = struct {
            fn addArgs(
                b2: *std.Build,
                tool: *std.Build.Step.Compile,
                zon: []const u8,
                called_from_lib: ?[]const u8,
                run: *std.Build.Step.Run,
                artifact: *std.Build.Step.Compile,
                symbolizer: ?*std.Build.Step.Compile,
            ) void {
                const render = b2.addRunArtifact(tool);
                render.setName(b2.fmt("render {s}", .{zon}));
                render.addArg("render");
                if (called_from_lib) |lib| {
                    render.addArgs(&.{ "--called-from-lib", lib });
                }
                render.addFileArg(b2.path(zon));
                run.addArg("exec");
                if (symbolizer) |s| {
                    run.addArg("--symbolizer");
                    run.addArtifactArg(s);
                }
                run.addFileArg(render.captureStdOut(.{ .basename = "tsan.supp" }));
                run.addArtifactArg(artifact);
            }
        };
        const suppressions_tool = checkTool(b, "tsan-suppressions", "tools/checks/tsan_suppressions.zig");
        const suppressions_tests = b.addTest(.{ .name = "tsan-suppressions", .root_module = suppressions_tool.root_module, .filters = in.test_filters });
        in.test_step.dependOn(&b.addRunArtifact(suppressions_tests).step);

        // On Linux, TSan's runtime is statically linked into the test binary and intercepts
        // libc allocations and copies (`malloc`, `free`, `memcpy`). Linking sdk-core statically
        // makes TSan see the core's libc calls without its Rust synchronization, producing tens
        // of thousands of false races. Linking sdk-core as a shared library (`.so`) lets TSan
        // suppress only calls originating from that library via `called_from_lib`, while
        // keeping interceptor checks (`ignore_interceptors_accesses=false`) active for all Zig
        // SDK code.
        const tsan_step = b.step("tsan", "Run the unit tests under Thread Sanitizer");
        const tsan_core = selectTsanCore(b, in.target, in.core, in.forwarded, in.have_submodule);
        switch (tsan_core) {
            .unsupported => |msg| tsan_step.dependOn(&b.addFail(msg).step),
            .static, .shared => {
                // Mirrors the unit test module of `build()`, with Thread Sanitizer. The core
                // library is not instrumented.
                const module = b.createModule(.{
                    .root_source_file = b.path("src/temporal.zig"),
                    .target = in.target,
                    .optimize = in.optimize,
                    .error_tracing = testErrorTracing(in.optimize),
                    .link_libc = true,
                    .sanitize_thread = true,
                    .imports = &.{
                        .{ .name = "protobuf", .module = in.protobuf },
                        .{ .name = "core_c", .module = in.core_c },
                    },
                });
                module.addOptions("build_options", in.build_options);
                const called_from_lib: ?[]const u8 = switch (tsan_core) {
                    .static => |lib| blk: {
                        linkCoreLib(module, in.target, lib);
                        break :blk null;
                    },
                    .shared => |shared| blk: {
                        module.addObjectFile(shared.lib);
                        module.addRPath(shared.dir);
                        break :blk shared.name;
                    },
                    .unsupported => unreachable,
                };
                const tests = b.addTest(.{ .name = "tsan-unit-tests", .root_module = module, .filters = in.test_filters });
                // When the sanitizer reported anything, the runtime exits 66 at exit (see the
                // "tsan race" case), which fails the run even when every test passed. A report
                // waits for the symbolizer, which only `--test-timeout` bounds here: the tests
                // need their reports' function names, which the suppressions match.
                const run = b.addRunArtifact(suppressions_tool);
                Known.addArgs(b, suppressions_tool, "tools/checks/tsan.zon", called_from_lib, run, tests, null);
                run.setName("run test tsan-unit-tests");
                run.enableTestRunnerMode();
                tsan_step.dependOn(&run.step);
            },
        }

        // To print a report, the runtime symbolizes its stacks, which on macOS starts
        // `atos -p <pid>` and waits for its answer with no limit, so a wedged atos (as on
        // 2026-11-19) hung `zig build test` for good, and while the host's atos stays wedged
        // a case that uses it cannot pass. So each case below runs its program through
        // time-limit, which fails the case, naming it, when the program has not ended within
        // the given seconds; the cases that need no function names turn symbolization off;
        // and on macOS the one that needs them uses the build's own symbolizer instead of
        // the host's atos: tools/checks/symbolizer.zig, built under the file name
        // llvm-symbolizer, the name that makes the runtime speak llvm-symbolizer's protocol
        // to it, which names the binary's file and an address in it, not the live process.
        // (time-limit and `Limited` are at the top of this function.)
        const symbolizer_tool = checkTool(b, "llvm-symbolizer", "tools/checks/symbolizer.zig");
        in.test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "symbolizer", .root_module = symbolizer_tool.root_module, .filters = in.test_filters })).step);
        // Linux keeps the runtime's own choice.
        const own_symbolizer: ?*std.Build.Step.Compile = if (b.graph.host.result.os.tag.isDarwin()) symbolizer_tool else null;
        // Libc, so that threads come from pthreads, which the sanitizer intercepts.
        const race_tool = checkTool(b, "tsan-race-fixture", "tools/checks/fixtures/tsan/race.zig");
        race_tool.root_module.sanitize_thread = true;
        race_tool.root_module.link_libc = true;
        const mutex_tool = checkTool(b, "tsan-mutex-fixture", "tools/checks/fixtures/tsan/mutex.zig");
        mutex_tool.root_module.sanitize_thread = true;
        mutex_tool.root_module.link_libc = true;

        // On macOS the cases run a second time with a symbolizer that never answers, to check
        // that the race and mutex cases do not wait for it and that the known finding case,
        // which does, fails within its limit.
        // The path is relative to the build root, where these cases run.
        const stuck_symbolizer: ?[]const u8 = if (b.graph.host.result.os.tag.isDarwin()) "tools/checks/fixtures/tsan/stuck-symbolizer/atos" else null;
        for ([_]?[]const u8{ null, stuck_symbolizer }, 0..) |symbolizer, i| {
            if (i > 0 and symbolizer == null) continue;
            const suffix = if (symbolizer != null) " with a stuck symbolizer" else "";
            const extra: []const u8 = if (symbolizer) |path| b.fmt(" external_symbolizer_path=\"{s}\"", .{path}) else "";

            // The check needs only the WARNING line, so the report is printed with addresses.
            // On Apple platforms `abort_on_error` defaults to true, which would end the
            // process with SIGABRT and leave a crash report.
            const race = Limited.case(b, in.test_step, limit_tool, b.fmt("tsan race{s}", .{suffix}), Limited.seconds, 66);
            race.addArtifactArg(race_tool);
            race.setEnvironmentVariable("TSAN_OPTIONS", b.fmt("abort_on_error=0 symbolize=0{s}", .{extra}));
            race.expectStdErrMatch("WARNING: ThreadSanitizer: data race");

            // The same program with its racing function listed: the suppression must take,
            // and `exec` keeps the caller's options (the runtime prints matches only when
            // asked). Suppressions match function names, so this case symbolizes, on macOS
            // with the build's symbolizer, so that it never starts the host's atos; given a
            // stuck symbolizer instead, it ends with time-limit's message.
            const known_name = b.fmt("tsan known finding{s}", .{suffix});
            const known = if (symbolizer == null)
                Limited.case(b, in.test_step, limit_tool, known_name, Limited.seconds, 0)
            else
                Limited.case(b, in.test_step, limit_tool, known_name, 5, 124);
            known.addArtifactArg(suppressions_tool);
            Known.addArgs(b, suppressions_tool, "tools/checks/fixtures/tsan/known.zon", null, known, race_tool, if (symbolizer == null) own_symbolizer else null);
            known.setEnvironmentVariable("TSAN_OPTIONS", b.fmt("print_suppressions=1{s}", .{extra}));
            if (symbolizer == null)
                known.expectStdErrMatch("ThreadSanitizer: Matched")
            else
                known.expectStdErrMatch(b.fmt("time-limit: check {s}: ", .{known_name}));

            // Reports nothing, so it never starts the symbolizer.
            const mutex = Limited.case(b, in.test_step, limit_tool, b.fmt("tsan mutex{s}", .{suffix}), Limited.seconds, 0);
            mutex.addArtifactArg(mutex_tool);
            if (symbolizer != null) mutex.setEnvironmentVariable("TSAN_OPTIONS", extra[1..]);
            mutex.expectStdErrEqual("");
        }
    }
}

/// Builds a check tool for the machine running the build.
fn checkTool(b: *std.Build, name: []const u8, source: []const u8) *std.Build.Step.Compile {
    return b.addExecutable(.{ .name = name, .root_module = b.createModule(.{
        .root_source_file = b.path(source),
        .target = b.graph.host,
        .optimize = .Debug,
    }) });
}

/// The project's test runner: Zig's, plus the hang report and the per-test log buffer that
/// prints a test's log lines only when it fails, leaks, logs an error or crashes
/// (tools/test_runner/main.zig).
/// Null in a fetched package, which has no tools/, so its tests use Zig's runner.
fn testRunner(b: *std.Build) ?std.Build.Step.Compile.TestRunner {
    if (!pathExists(b, "tools/test_runner")) return null;
    return .{ .path = b.path("tools/test_runner/main.zig"), .mode = .server };
}

/// addRunArtifact, plus the -Dtest-hang-report limit when `tests` uses the project's runner.
fn runTests(b: *std.Build, tests: *std.Build.Step.Compile, hang_report: u32) *std.Build.Step.Run {
    const run = b.addRunArtifact(tests);
    if (tests.test_runner != null) run.addArg(b.fmt("--hang-report={d}", .{hang_report}));
    return run;
}

/// Adds a tool run to test. Tools can read files by path, so their runs are never cached.
fn addCheckCase(b: *std.Build, test_step: *std.Build.Step, tool: *std.Build.Step.Compile, name: []const u8, exit_code: u8) *std.Build.Step.Run {
    const run = b.addRunArtifact(tool);
    run.setName(b.fmt("check {s}", .{name}));
    run.has_side_effects = true;
    run.expectExitCode(exit_code);
    test_step.dependOn(&run.step);
    return run;
}

/// Removes a check case's `b.tmpPath()` directory once the case passes. Zig 0.17.1 deletes
/// temporary directories after a failed build but leaves them after a successful one.
fn removeAfterPass(b: *std.Build, test_step: *std.Build.Step, case: *std.Build.Step.Run, dir: std.Build.LazyPath) void {
    const remove = b.addSystemCommand(&.{ "rm", "-rf" });
    remove.setName(b.fmt("clean up after {s}", .{case.step.name}));
    remove.addDirectoryArg(dir);
    remove.has_side_effects = true;
    remove.step.dependOn(&case.step);
    test_step.dependOn(&remove.step);
}

/// Gives the lister an SDK module and imports for the host. Reflection needs no core library.
fn checkSdkModule(b: *std.Build, in: CheckInputs, root: std.Build.LazyPath) *std.Build.Module {
    const host_protobuf = b.dependency("protobuf", .{ .target = b.graph.host, .optimize = .Debug }).module("protobuf");
    const host_core_c = b.addTranslateC(.{
        .root_source_file = in.core.header,
        .target = b.graph.host,
        .optimize = .Debug,
    }).createModule();
    const module = b.createModule(.{
        .root_source_file = root,
        .target = b.graph.host,
        .optimize = .Debug,
        .link_libc = true,
        .imports = &.{
            .{ .name = "protobuf", .module = host_protobuf },
            .{ .name = "core_c", .module = host_core_c },
        },
    });
    module.addOptions("build_options", in.build_options);
    return module;
}

/// A directory src/fuzz/<name>/ and the corpus files in it, both sorted by name.
const FuzzTarget = struct {
    name: []const u8,
    corpus: []const []const u8,

    fn lessThan(_: void, a: FuzzTarget, c: FuzzTarget) bool {
        return std.mem.lessThan(u8, a.name, c.name);
    }

    fn fileLessThan(_: void, a: []const u8, c: []const u8) bool {
        return std.mem.lessThan(u8, a, c);
    }
};

fn findFuzzTargets(b: *std.Build) []const FuzzTarget {
    const root = "src/fuzz";
    const target_chars = "abcdefghijklmnopqrstuvwxyz0123456789_";
    const file_chars = target_chars ++ "ABCDEFGHIJKLMNOPQRSTUVWXYZ.-";
    const io = b.graph.io;
    const dir = b.root.openDir(io, root, .{ .iterate = true }) catch |err|
        std.process.fatal("cannot open {s}: {t}", .{ root, err });
    defer dir.close(io);
    b.dependOnDirectoryContents(b.path(root));

    var targets: std.ArrayList(FuzzTarget) = .empty;
    var total: u64 = 0;
    var dirs = dir.iterate();
    while (dirs.next(io) catch |err| std.process.fatal("cannot scan {s}: {t}", .{ root, err })) |entry| {
        const target_path = b.fmt("{s}/{s}", .{ root, entry.name });
        const kind = if (entry.kind == .unknown)
            (dir.statFile(io, entry.name, .{ .follow_symlinks = false }) catch |err|
                std.process.fatal("cannot stat {s}: {t}", .{ target_path, err })).kind
        else
            entry.kind;
        if (kind != .directory) continue;
        if (std.mem.findNone(u8, entry.name, target_chars) != null)
            std.process.fatal("invalid fuzz target name in {s}: use [a-z0-9_]+", .{target_path});
        const name = b.dupe(entry.name);
        const target_dir = b.root.openDir(io, target_path, .{ .iterate = true }) catch |err|
            std.process.fatal("cannot open {s}: {t}", .{ target_path, err });
        defer target_dir.close(io);
        b.dependOnDirectoryContents(b.path(target_path));

        var corpus: std.ArrayList([]const u8) = .empty;
        var files = target_dir.iterate();
        while (files.next(io) catch |err| std.process.fatal("cannot scan {s}: {t}", .{ target_path, err })) |file| {
            if (file.name[0] == '.' or (file.kind != .file and file.kind != .unknown)) continue;
            const path = b.fmt("{s}/{s}", .{ target_path, file.name });
            const stat = target_dir.statFile(io, file.name, .{ .follow_symlinks = false }) catch |err|
                std.process.fatal("cannot stat {s}: {t}", .{ path, err });
            if (stat.kind != .file) continue;
            if (std.mem.findNone(u8, file.name, file_chars) != null)
                std.process.fatal("invalid fuzz corpus file name in {s}: use [A-Za-z0-9._-]+", .{path});
            if (stat.size > fuzz_limits.max_file_len)
                std.process.fatal("{s} is {d} bytes, exceeding the {d}-byte fuzz corpus file limit (src/fuzz/limits.zig)", .{ path, stat.size, fuzz_limits.max_file_len });
            b.dependOnFileMetadata(b.path(path));
            total += stat.size;
            corpus.append(b.allocator, b.dupe(file.name)) catch @panic("OOM");
        }
        std.mem.sort([]const u8, corpus.items, {}, FuzzTarget.fileLessThan);
        targets.append(b.allocator, .{ .name = name, .corpus = corpus.items }) catch @panic("OOM");
    }
    if (total > fuzz_limits.max_corpus_len)
        std.process.fatal("{s} contains {d} corpus bytes, exceeding the {d}-byte total limit", .{ root, total, fuzz_limits.max_corpus_len });
    std.mem.sort(FuzzTarget, targets.items, {}, FuzzTarget.lessThan);
    if (targets.items.len > 1) for (targets.items[0 .. targets.items.len - 1], targets.items[1..]) |a, c| {
        if (std.mem.startsWith(u8, c.name, a.name))
            std.process.fatal("fuzz target {s}/{s} is a prefix of {s}/{s}", .{ root, a.name, root, c.name });
    };
    return targets.items;
}

const SampleInputs = struct {
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    temporal: *std.Build.Module,
    /// temporal_workflowstreams, which every sample may import.
    workflowstreams: *std.Build.Module,
    /// temporal_aws_lambdaworker, which every sample may import.
    aws_lambdaworker: *std.Build.Module,
    /// temporal_gcp_cloudrun, which every sample may import.
    gcp_cloudrun: *std.Build.Module,
    test_step: *std.Build.Step,
    test_filters: []const []const u8,
    have_conformance: bool,
    /// -Dopentelemetry: the samples that trace are built in this build. Without it, in a root
    /// checkout that has such samples, samples and samples-test run a nested build with it.
    opentelemetry: bool,
    /// Null outside a root checkout, without -Dopentelemetry, and while opentelemetry-zig is
    /// being fetched; the samples that set `.opentelemetry` in sample.zon are then left out.
    otel: ?OpenTelemetryModules,
    /// This build's core library, which a nested build waits for.
    core_lib: std.Build.LazyPath,
    forwarded: ForwardedOptions,
    budget: ?memory.Budget,
    memory_limit: ?u64,
};

/// Returns the run of the OTLP collector fixture's tests, which test-opentelemetry depends on,
/// or null when this build has no OpenTelemetry modules.
fn addSampleSteps(b: *std.Build, in: SampleInputs) ?*std.Build.Step.Run {
    const target = in.target;
    const optimize = in.optimize;
    const temporal = in.temporal;
    const test_step = in.test_step;
    const test_filters = in.test_filters;
    const have_conformance = in.have_conformance;
    const otel = in.otel;
    const forwarded = in.forwarded;
    // zig build fmt
    const fmt_paths = [_]std.Build.LazyPath{
        b.path("build.zig"),
        b.path("build.zig.zon"),
        b.path("src"),
        b.path("samples"),
        b.path("tools"),
        b.path("examples"),
        b.path("contrib"),
        b.path("conformance"),
    };
    const fmt_step = b.step("fmt", "Check formatting");
    fmt_step.dependOn(&b.addFmt(.{
        .paths = if (have_conformance) &fmt_paths else fmt_paths[0 .. fmt_paths.len - 1],
        .check = true,
    }).step);

    // zig build samples / zig build samples-test
    //
    // Each sample in samples/<name> builds a worker and a starter
    // program; its tests and its run against a dev server make up samples-test. The runner
    // runs natively (it starts processes), so samples-test is for the host target.
    const samples_step = b.step("samples", "Build all samples");
    const samples_test_step = b.step("samples-test", "Build every sample, run its tests, and validate it against a dev server");
    const runner = b.addExecutable(.{
        .name = "samples-runner",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/samples_runner.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "temporal", .module = temporal }},
        }),
    });
    // Its own options, not the SDK's: the `temporal` module already has those, and a file
    // may belong to only one module.
    const runner_options = b.addOptions();
    runner_options.addOption([]const u8, "server_image", server_image);
    runner.root_module.addOptions("build_options", runner_options);
    // The runner's own logic (reading sample.zon, planning namespaces and endpoints).
    test_step.dependOn(&b.addRunArtifact(b.addTest(.{ .name = "samples-runner", .root_module = runner.root_module, .filters = test_filters })).step);
    const only = b.option([]const u8, "sample", "Only validate this sample in samples-test and samples-cross");
    const samples = findSamples(b);
    const unknown_sample: ?[]const u8 = if (only) |name| blk: {
        var names: std.ArrayList(u8) = .empty;
        for (samples, 0..) |sample, i| {
            if (std.mem.eql(u8, sample.name, name)) break :blk null;
            if (i > 0) names.appendSlice(b.allocator, ", ") catch @panic("OOM");
            names.appendSlice(b.allocator, sample.name) catch @panic("OOM");
        }
        break :blk b.fmt("-Dsample={s}: no sample has that name; the samples are: {s}", .{ name, names.items });
    } else null;
    // The samples that trace need opentelemetry-zig, which only a configuration with
    // -Dopentelemetry requests (Zig 0.17.1 configures one graph for all steps without telling
    // build.zig which were requested). Without it, in a root checkout, samples and samples-test
    // each run one nested build that sets it and builds every sample; this build adds none.
    const tracing = for (samples) |sample| {
        if (sample.opentelemetry) break true;
    } else false;
    const direct = in.opentelemetry or !tracing or !b.isRoot();
    var run_samples: ?*std.Build.Step.Run = null;
    if (unknown_sample) |msg| {
        samples_test_step.dependOn(&b.addFail(msg).step);
    } else if (direct) {
        const run = b.addRunArtifact(runner);
        run.addDirectoryArg(b.path("."));
        run.addDirectoryArg(b.addWriteFiles().getDirectory());
        run.has_side_effects = true;
        if (only) |name| run.addArgs(&.{ "--only", name });
        samples_test_step.dependOn(&run.step);
        run_samples = run;
    } else {
        const nested_test = nestedBuild(b, "samples-test", "-Dopentelemetry=true", optimize, forwarded);
        if (only) |name| nested_test.addArg(b.fmt("-Dsample={s}", .{name}));
        if (in.memory_limit) |limit| nested_test.addArg(b.fmt("-Dmemory-limit={d}", .{limit}));
        // After this build's core exists, so two cargo processes never build at once.
        in.core_lib.addStepDependencies(&nested_test.step);
        samples_test_step.dependOn(&nested_test.step);
    }
    if (!direct) {
        const nested_samples = nestedBuild(b, "samples", "-Dopentelemetry=true", optimize, forwarded);
        addTargetArgs(b, nested_samples, target);
        if (in.memory_limit) |limit| nested_samples.addArg(b.fmt("-Dmemory-limit={d}", .{limit}));
        in.core_lib.addStepDependencies(&nested_samples.step);
        samples_step.dependOn(&nested_samples.step);
    }

    // zig build samples-cross
    //
    // Pairs each sample whose sample.zon declares `.cross` with its samples-go counterpart:
    // the Go starter with the Zig worker, and the Zig starter with the Go worker. samples-go is
    // a lazy dependency, so the outer build runs a nested `zig build samples-cross
    // -Dsamples-go=true`, and only that one requests it, as the conformance steps do with the
    // features suite. The Go lookup decides only this step: no other step depends on it.
    const samples_cross_step = b.step("samples-cross", "Pair each samples-go starter and worker with the Zig sample's worker and starter against a dev server (needs Go and a free 127.0.0.1:7233)");
    const with_samples_go = b.option(bool, "samples-go", "Internal option set by the samples-cross step on its nested build") orelse false;
    const no_go = "zig build samples-cross needs the Go toolchain to build the samples-go programs, and found no `go` on PATH. Install Go (https://go.dev/dl/) and run it again; zig build test and zig build samples-test do not need Go.";
    var run_cross: ?*std.Build.Step.Run = null;
    if (unknown_sample) |msg| {
        samples_cross_step.dependOn(&b.addFail(msg).step);
    } else if (!with_samples_go) {
        if (b.findProgram(.{ .names = &.{"go"} }) == null) {
            samples_cross_step.dependOn(&b.addFail(no_go).step);
        } else {
            const nested = nestedBuild(b, "samples-cross", "-Dsamples-go=true", optimize, forwarded);
            // The samples that trace are paired too, so the nested build builds them.
            nested.addArg("-Dopentelemetry=true");
            if (only) |name| nested.addArg(b.fmt("-Dsample={s}", .{name}));
            if (in.memory_limit) |limit| nested.addArg(b.fmt("-Dmemory-limit={d}", .{limit}));
            samples_cross_step.dependOn(&nested.step);
        }
    } else if (b.findProgram(.{ .names = &.{"go"} })) |go| {
        if (b.lazyDependency("samples_go", .{})) |samples_go| {
            const run = b.addRunArtifact(runner);
            run.addDirectoryArg(b.path("."));
            run.addDirectoryArg(b.addWriteFiles().getDirectory());
            run.has_side_effects = true;
            if (only) |name| run.addArgs(&.{ "--only", name });
            run.addArg("--cross");
            run.addDirectoryArg(samples_go.path(""));
            run.addArgs(&.{ "--go", go });
            // Ninety pairings' failure logs outgrow what zig build keeps of a step's stderr.
            run.stdio = .inherit;
            samples_cross_step.dependOn(&run.step);
            run_cross = run;
        }
    } else {
        samples_cross_step.dependOn(&b.addFail(no_go).step);
    }

    // The OTLP collector that receives the spans of the samples with `otlp_spans`.
    var collector_tests: ?*std.Build.Step.Run = null;
    if (otel) |modules| {
        const collector = b.addExecutable(.{
            .name = "otlp-collector",
            .root_module = b.createModule(.{
                .root_source_file = b.path("tools/fixtures/otlp_collector.zig"),
                .target = target,
                .optimize = optimize,
                .imports = &.{.{ .name = "opentelemetry-proto", .module = modules.proto }},
            }),
        });
        const tests = b.addRunArtifact(b.addTest(.{ .name = "otlp-collector", .root_module = collector.root_module, .filters = test_filters }));
        test_step.dependOn(&tests.step);
        collector_tests = tests;
        if (run_samples) |run| {
            run.addArg("--otlp-collector");
            run.addArtifactArg(collector);
        }
    }

    // samples-test runs most samples' workers and starters from one program,
    // samples/dispatch.zig, which picks the one named in SAMPLE_PROGRAM: compiling each
    // separately took most of the suite's time. Its module is rooted at samples/, so a sample
    // that imports another sample's module (a file can't be in two modules) keeps programs of
    // its own. `zig build samples-index` rewrites dispatch.zig from the samples found; CI checks
    // that it is current.
    const dispatch_source = dispatchSource(b, samples);
    const samples_index = b.addUpdateSourceFiles();
    samples_index.addBytesToSource(dispatch_source, "samples/dispatch.zig");
    b.step("samples-index", "Rewrite samples/dispatch.zig from the samples under samples/").dependOn(&samples_index.step);
    // The samples/ listing is already a configure input, which covers dispatch.zig appearing.
    const committed: ?[]const u8 = b.root.root_dir.handle.readFileAlloc(b.graph.io, b.pathJoin(&.{ b.root.sub_path, "samples/dispatch.zig" }), b.allocator, .limited(1024 * 1024)) catch null;
    if (committed != null) b.dependOnFileContents(b.path("samples/dispatch.zig"));
    // While dispatch.zig is stale (a sample was just added) or -Dsample=<name> selects one
    // sample, run each sample's own worker and starter executables instead of samples-dispatch.
    const dispatch: ?*std.Build.Step.Compile = if (only == null and committed != null and std.mem.eql(u8, committed.?, dispatch_source)) b.addExecutable(.{
        .name = "samples-dispatch",
        .root_module = b.createModule(.{
            .root_source_file = b.path("samples/dispatch.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "temporal", .module = temporal },
                .{ .name = "temporal_workflowstreams", .module = in.workflowstreams },
                .{ .name = "temporal_aws_lambdaworker", .module = in.aws_lambdaworker },
                .{ .name = "temporal_gcp_cloudrun", .module = in.gcp_cloudrun },
            },
        }),
    }) else null;

    for (samples) |sample| {
        const selected = if (only) |name| std.mem.eql(u8, sample.name, name) else true;
        // The temporal, temporal_workflowstreams, temporal_aws_lambdaworker, and
        // temporal_gcp_cloudrun modules, the OpenTelemetry modules for a sample that traces, plus
        // other samples' modules this sample shares code with, which get the same modules.
        var base: std.ArrayList(std.Build.Module.Import) = .empty;
        base.appendSlice(b.allocator, &.{
            .{ .name = "temporal", .module = temporal },
            .{ .name = "temporal_workflowstreams", .module = in.workflowstreams },
            .{ .name = "temporal_aws_lambdaworker", .module = in.aws_lambdaworker },
            .{ .name = "temporal_gcp_cloudrun", .module = in.gcp_cloudrun },
        }) catch @panic("OOM");
        if (sample.opentelemetry) {
            const modules = otel orelse continue;
            base.appendSlice(b.allocator, &.{
                .{ .name = "temporal_opentelemetry", .module = modules.temporal_opentelemetry },
                .{ .name = "opentelemetry-sdk", .module = modules.sdk },
            }) catch @panic("OOM");
        }
        var imports: std.ArrayList(std.Build.Module.Import) = .empty;
        imports.appendSlice(b.allocator, base.items) catch @panic("OOM");
        for (sample.imports) |other| imports.append(b.allocator, .{ .name = other, .module = b.createModule(.{
            .root_source_file = b.path(b.fmt("samples/{s}/{s}.zig", .{ other, other })),
            .target = target,
            .optimize = optimize,
            .imports = base.items,
        }) }) catch @panic("OOM");

        // The runner runs the worker and the starter; other programs (`programs` in
        // sample.zon) are only built, for running by hand.
        const run_programs = [_][]const u8{ "worker", "starter" };
        var programs: std.ArrayList([]const u8) = .empty;
        programs.appendSlice(b.allocator, &run_programs) catch @panic("OOM");
        programs.appendSlice(b.allocator, sample.programs) catch @panic("OOM");
        for (programs.items, 0..) |program, i| {
            const module = b.createModule(.{
                .root_source_file = b.path(b.fmt("samples/{s}/{s}.zig", .{ sample.name, program })),
                .target = target,
                .optimize = optimize,
                .imports = imports.items,
            });
            const exe = b.addExecutable(.{ .name = b.fmt("{s}-{s}", .{ sample.name, program }), .root_module = module });
            // Without `direct`, samples' nested build installs them.
            if (direct) samples_step.dependOn(&b.addInstallArtifact(exe, .{}).step);
            if (i >= run_programs.len or !selected) continue;
            const artifact = if (dispatch != null and inDispatch(sample)) dispatch.? else exe;
            for ([_]?*std.Build.Step.Run{ run_samples, run_cross }) |maybe_run| if (maybe_run) |run| {
                run.addArg(b.fmt("{s}:{s}", .{ sample.name, program }));
                run.addArtifactArg(artifact);
            };
        }
        // Without `direct`, samples-test's nested build runs them.
        if (direct and selected) for (sample.tests) |test_file| {
            const t = b.addTest(.{
                .name = b.fmt("{s}-{s}", .{ sample.name, test_file }),
                .root_module = b.createModule(.{
                    .root_source_file = b.path(b.fmt("samples/{s}/{s}", .{ sample.name, test_file })),
                    .target = target,
                    .optimize = optimize,
                    .imports = imports.items,
                }),
            });
            samples_test_step.dependOn(&b.addRunArtifact(t).step);
        };
    }
    for ([_]*std.Build.Step{ samples_step, samples_test_step, samples_cross_step }) |step| budgetCompileMemory(b, step, in.budget);
    return collector_tests;
}

const ForwardedOptions = struct { core_lib: ?[]const u8, core_bundle: ?[]const u8, protoc: ?[]const u8 };

const conformance_histories = "conformance/histories";

/// `filters` with each one cut to its longest run without a "'": Zig 0.17.1 reads a "'"
/// inside the quoted arguments of a compile's @args response file (used when its command line
/// is long, as the conformance tests' are) as a quote, so a filter such as "a codec's retry"
/// breaks the compile. The shorter filter matches every test the full one does.
fn argsFileFilters(b: *std.Build, filters: []const []const u8) []const []const u8 {
    const out = b.allocator.alloc([]const u8, filters.len) catch @panic("OOM");
    for (filters, out) |filter, *cut| {
        cut.* = filter;
        if (std.mem.indexOfScalar(u8, filter, '\'') == null) continue;
        var longest: []const u8 = "";
        var it = std.mem.splitScalar(u8, filter, '\'');
        while (it.next()) |part| if (part.len > longest.len) {
            longest = part;
        };
        cut.* = longest;
    }
    return out;
}

fn addConformanceSteps(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    temporal: *std.Build.Module,
    test_step: *std.Build.Step,
    test_filters: []const []const u8,
    hang_report: u32,
    forwarded: ForwardedOptions,
) void {
    const patterns = b.option([]const []const u8, "feature", "Run conformance features matching this path pattern (repeatable)") orelse &.{};
    const record = b.option(bool, "record-histories", "Store the workflow histories of passing conformance features under conformance/histories") orelse false;
    const with_suite = b.option(bool, "conformance-suite", "Internal option set by the conformance step on its nested build") orelse false;
    const step = b.step("conformance", "Run the Temporal features suite and write conformance/report.json");
    const map_step = b.step("conformance-map", "Check conformance/parity_map.zon against the features suite");
    const check_step = b.step("conformance-check", "Run the features suite and fail when a supported PARITY.md row's feature is not passing");
    if (patterns.len != 0) {
        check_step.dependOn(&b.addFail("zig build conformance-check takes no -Dfeature: it compares the whole suite with PARITY.md (use zig build conformance -Dfeature=... to run part of the suite)").step);
    }
    const report_path = b.graph.path(.install_prefix, "conformance/report.json");

    const harness = b.createModule(.{
        .root_source_file = b.path("conformance/harness/harness.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "temporal", .module = temporal }},
    });
    const runner = b.createModule(.{
        .root_source_file = b.path("conformance/runner/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{ .{ .name = "temporal", .module = temporal }, .{ .name = "harness", .module = harness } },
    });
    runner.addAnonymousImport("PARITY.md", .{ .root_source_file = b.path("PARITY.md") });
    runner.addAnonymousImport("parity_map.zon", .{ .root_source_file = b.path("conformance/parity_map.zon") });
    inline for (.{ .{ "conformance-harness", harness }, .{ "conformance-runner", runner } }) |artifact| {
        test_step.dependOn(&runTests(b, b.addTest(.{
            .name = artifact[0],
            .root_module = artifact[1],
            .filters = test_filters,
            .test_runner = testRunner(b),
        }), hang_report).step);
    }

    var source: std.Io.Writer.Allocating = .init(b.allocator);
    const writer = &source.writer;
    writer.writeAll(
        \\const harness = @import("harness");
        \\pub const Entry = struct { path: []const u8, feature: *const harness.Feature };
        \\pub const all = [_]Entry{
        \\
    ) catch @panic("OOM");
    const registry = b.createModule(.{ .imports = &.{.{ .name = "harness", .module = harness }} });
    for (findConformanceFeatures(b)) |path| {
        const feature = b.createModule(.{
            .root_source_file = b.path(b.fmt("conformance/features/{s}/feature.zig", .{path})),
            .target = target,
            .optimize = optimize,
            .imports = &.{ .{ .name = "temporal", .module = temporal }, .{ .name = "harness", .module = harness } },
        });
        registry.addImport(path, feature);
        writer.print("    .{{ .path = \"{f}\", .feature = &@import(\"{f}\").feature }},\n", .{ std.zig.fmtString(path), std.zig.fmtString(path) }) catch @panic("OOM");
    }
    writer.writeAll("};\n") catch @panic("OOM");
    registry.root_source_file = b.addWriteFiles().add("features.zig", source.written());
    runner.addImport("features", registry);

    const stored_histories = b.createModule(.{ .imports = &.{.{ .name = "harness", .module = harness }} });
    var stored_source: std.Io.Writer.Allocating = .init(b.allocator);
    const stored_writer = &stored_source.writer;
    stored_writer.writeAll(
        \\const harness = @import("harness");
        \\pub const files = [_]harness.stored.File{
        \\
    ) catch @panic("OOM");
    for (findStoredHistories(b), 0..) |path, i| {
        const name = b.fmt("stored-{d}", .{i});
        stored_histories.addAnonymousImport(name, .{ .root_source_file = b.path(b.fmt("{s}/{s}", .{ conformance_histories, path })) });
        stored_writer.print("    .{{ .path = \"{f}\", .bytes = @embedFile(\"{s}\") }},\n", .{ std.zig.fmtString(path), name }) catch @panic("OOM");
    }
    stored_writer.writeAll("};\n") catch @panic("OOM");
    stored_histories.root_source_file = b.addWriteFiles().add("stored_histories.zig", stored_source.written());
    runner.addImport("stored_histories", stored_histories);

    test_step.dependOn(&runTests(b, b.addTest(.{
        .name = "conformance-replay",
        .root_module = b.createModule(.{
            .root_source_file = b.path("conformance/replay/replay.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "temporal", .module = temporal },
                .{ .name = "harness", .module = harness },
                .{ .name = "features", .module = registry },
                .{ .name = "stored_histories", .module = stored_histories },
            },
        }),
        .filters = test_filters,
        .test_runner = testRunner(b),
    }), hang_report).step);

    if (!with_suite) {
        // Only the nested build requests the lazy dependency. Clear the report even if
        // fetching the suite or compiling the runner fails before the parent can clear it.
        const clear = b.addSystemCommand(&.{ "rm", "-f", "--" });
        clear.addFileArg2(report_path, .{ .make_absolute = true });
        clear.has_side_effects = true;
        const nested = nestedBuild(b, "conformance", "-Dconformance-suite=true", optimize, forwarded);
        if (record) nested.addArg("-Drecord-histories=true");
        for (patterns) |pattern| nested.addArg(b.fmt("-Dfeature={s}", .{pattern}));
        nested.step.dependOn(&clear.step);
        step.dependOn(&nested.step);
        map_step.dependOn(&nestedBuild(b, "conformance-map", "-Dconformance-suite=true", optimize, forwarded).step);
        if (patterns.len == 0) {
            const nested_check = nestedBuild(b, "conformance-check", "-Dconformance-suite=true", optimize, forwarded);
            nested_check.step.dependOn(&clear.step);
            check_step.dependOn(&nested_check.step);
        }
        return;
    }

    const suite = b.lazyDependency("temporal_features", .{}) orelse return;
    const executable = b.addExecutable(.{ .name = "conformance-runner", .root_module = runner });
    const map = b.addRunArtifact(executable);
    map.addArgs(&.{ "map", "--suite" });
    map.addDirectoryArg(suite.path(""));
    map.addArg("--not-applicable");
    map.addFileArg(b.path("conformance/not_applicable.zon"));
    map.addArg("--parity-map");
    map.addFileArg(b.path("conformance/parity_map.zon"));
    map.stdio = .inherit;
    map.has_side_effects = true;
    map_step.dependOn(&map.step);

    const suite_url = @import("build.zig.zon").dependencies.temporal_features.url;
    const suite_commit = suite_url[std.mem.lastIndexOfScalar(u8, suite_url, '#').? + 1 ..];
    const work_dir = b.addWriteFiles().getDirectory();
    for ([_]*std.Build.Step{ step, check_step }) |suite_step| {
        const checking = suite_step == check_step;
        if (checking and patterns.len != 0) continue;

        const run = b.addRunArtifact(executable);
        run.addArgs(&.{ "run", "--suite" });
        run.addDirectoryArg(suite.path(""));
        run.addArgs(&.{ "--suite-commit", suite_commit, "--not-applicable" });
        run.addFileArg(b.path("conformance/not_applicable.zon"));
        run.addArg("--report");
        run.addFileArg2(report_path, .{ .make_absolute = true });
        run.addArg("--work-dir");
        run.addDirectoryArg(work_dir);
        run.stdio = .inherit;
        run.has_side_effects = true;
        if (!checking) {
            if (record) {
                const package_root = b.root.root_dir.handle.realPathFileAlloc(b.graph.io, b.root.subPathOrDot(), b.allocator) catch |err|
                    std.process.fatal("cannot resolve the conformance package root: {t}", .{err});
                run.addArgs(&.{ "--histories", b.pathJoin(&.{ package_root, conformance_histories }) });
            }
            for (patterns) |pattern| run.addArgs(&.{ "--feature", pattern });
            suite_step.dependOn(&run.step);
            continue;
        }

        run.addArgs(&.{ "--stdout-to", "stderr" });
        run.step.dependOn(&map.step);
        const check = b.addRunArtifact(executable);
        check.addArgs(&.{ "check", "--report" });
        check.addFileArg2(report_path, .{ .make_absolute = true });
        check.addArg("--parity-map");
        check.addFileArg(b.path("conformance/parity_map.zon"));
        check.addArg("--parity");
        check.addFileArg(b.path("PARITY.md"));
        check.stdio = .inherit;
        check.has_side_effects = true;
        check.step.dependOn(&run.step);
        suite_step.dependOn(&check.step);
    }
}

/// A nested `zig build <step_name> <internal_flag>`, such as "-Dconformance-suite=true", that
/// forwards the optimize mode and the core options. Only the nested build, which sets the
/// internal flag, requests its lazy dependency: Zig 0.17.1 configures one graph for all steps
/// and does not tell build.zig which steps were requested, so a step whose package must not be
/// fetched by every command runs in a nested build gated on an option. A nested build's
/// failure (its non-zero exit) fails the step, with its output inherited. The outer command's
/// --test-timeout, --summary and -j do not reach it. A nested build that a step CI runs must
/// have its internal flag listed in scripts/fetch-packages.sh, or every CI run fetches its package.
fn nestedBuild(b: *std.Build, step_name: []const u8, internal_flag: []const u8, optimize: std.builtin.OptimizeMode, forwarded: ForwardedOptions) *std.Build.Step.Run {
    const nested = b.addSystemCommand(&.{ b.graph.zig_exe, "build", step_name, internal_flag, "--prefix" });
    nested.addFileArg2(b.graph.path(.install_prefix, ""), .{ .make_absolute = true });
    nested.removeEnvironmentVariable("DESTDIR");
    nested.setCwd(b.path(""));
    nested.stdio = .inherit;
    nested.has_side_effects = true;
    nested.addArg(b.fmt("-Doptimize={t}", .{optimize}));
    if (forwarded.core_lib) |path| nested.addArg(b.fmt("-Dcore-lib={s}", .{path}));
    if (forwarded.core_bundle) |path| nested.addArg(b.fmt("-Dcore-bundle={s}", .{path}));
    if (forwarded.protoc) |path| nested.addArg(b.fmt("-Dprotoc={s}", .{path}));
    return nested;
}

/// Forwards `-Dtarget` and `-Dcpu` to a nested build when this build's target is not native.
fn addTargetArgs(b: *std.Build, nested: *std.Build.Step.Run, target: std.Build.ResolvedTarget) void {
    if (target.query.isNative()) return;
    nested.addArg(b.fmt("-Dtarget={s}", .{target.query.zigTriple(b.allocator) catch @panic("OOM")}));
    if (!target.query.isNativeCpu()) nested.addArg(b.fmt("-Dcpu={s}", .{target.query.serializeCpuAlloc(b.allocator) catch @panic("OOM")}));
}

fn findStoredHistories(b: *std.Build) []const []const u8 {
    const io = b.graph.io;
    const dir = b.root.openDir(io, conformance_histories, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => {
            b.dependOnDirectoryContents(b.path("conformance"));
            return &.{};
        },
        else => std.process.fatal("cannot open {s}: {t}", .{ conformance_histories, err }),
    };
    defer dir.close(io);
    b.dependOnDirectoryContents(b.path(conformance_histories));
    var walker = dir.walkSelectively(b.allocator) catch @panic("OOM");
    defer walker.deinit();
    var paths: std.ArrayList([]const u8) = .empty;
    while (walker.next(io) catch |err| std.process.fatal("cannot scan {s}: {t}", .{ conformance_histories, err })) |entry| {
        if (entry.basename[0] == '.') continue;
        switch (entry.kind) {
            .directory => {
                b.dependOnDirectoryContents(b.path(b.fmt("{s}/{s}", .{ conformance_histories, entry.path })));
                walker.enter(io, entry) catch |err| std.process.fatal("cannot open {s}/{s}: {t}", .{ conformance_histories, entry.path, err });
            },
            .file => paths.append(b.allocator, b.dupe(entry.path)) catch @panic("OOM"),
            else => {},
        }
    }
    std.mem.sort([]const u8, paths.items, {}, struct {
        fn lessThan(_: void, a: []const u8, c: []const u8) bool {
            return std.mem.lessThan(u8, a, c);
        }
    }.lessThan);
    return paths.items;
}

fn findConformanceFeatures(b: *std.Build) []const []const u8 {
    const root = "conformance/features";
    const io = b.graph.io;
    const dir = b.root.openDir(io, root, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => {
            b.dependOnDirectoryContents(b.path("conformance"));
            return &.{};
        },
        else => std.process.fatal("cannot open {s}: {t}", .{ root, err }),
    };
    defer dir.close(io);
    b.dependOnDirectoryContents(b.path(root));
    var walker = dir.walk(b.allocator) catch @panic("OOM");
    defer walker.deinit();
    var paths: std.ArrayList([]const u8) = .empty;
    while (walker.next(io) catch |err| std.process.fatal("cannot scan {s}: {t}", .{ root, err })) |entry| {
        if (entry.kind == .directory) {
            b.dependOnDirectoryContents(b.path(b.fmt("{s}/{s}", .{ root, entry.path })));
        } else if (entry.kind == .file and std.mem.eql(u8, entry.basename, "feature.zig")) {
            const path = std.fs.path.dirname(entry.path) orelse std.process.fatal("{s}/feature.zig needs a feature directory", .{root});
            paths.append(b.allocator, b.dupe(path)) catch @panic("OOM");
        }
    }
    std.mem.sort([]const u8, paths.items, {}, struct {
        fn lessThan(_: void, a: []const u8, c: []const u8) bool {
            return std.mem.lessThan(u8, a, c);
        }
    }.lessThan);
    return paths.items;
}

/// A sample in samples/<name>: worker.zig, starter.zig, and sample.zon, whose `tests` are its
/// test files, whose `imports` name other samples whose samples/<other>/<other>.zig it
/// uses, and whose `programs` name extra programs (samples/<name>/<program>.zig) to build. The samples runner reads the rest of sample.zon.
const Sample = struct {
    name: []const u8,
    tests: []const []const u8 = &.{},
    imports: []const []const u8 = &.{},
    programs: []const []const u8 = &.{},
    /// The sample's programs and tests import `temporal_opentelemetry` and
    /// `opentelemetry-sdk`, the sample keeps programs of its own (it is not in
    /// samples/dispatch.zig), and it is built only in a root checkout.
    opentelemetry: bool = false,
};

/// Whether samples/dispatch.zig runs the sample's programs: not when it imports another
/// sample's module (a file can't be in two modules) or OpenTelemetry's.
fn inDispatch(sample: Sample) bool {
    return sample.imports.len == 0 and !sample.opentelemetry;
}

/// Every directory under samples/ with a sample.zon, by name. The listing and the manifests
/// are configure inputs, so adding a sample or changing its manifest reconfigures the build.
fn findSamples(b: *std.Build) []const Sample {
    const io = b.graph.io;
    b.dependOnDirectoryContents(b.path("samples"));
    var dir = b.root.openDir(io, "samples", .{ .iterate = true }) catch |err| std.debug.panic("cannot open samples/: {t}", .{err});
    defer dir.close(io);
    var found: std.ArrayList(Sample) = .empty;
    var it = dir.iterate();
    while (it.next(io) catch |err| std.debug.panic("cannot list samples/: {t}", .{err})) |entry| {
        if (entry.kind != .directory) continue;
        const manifest_path = b.fmt("samples/{s}/sample.zon", .{entry.name});
        b.dependOnFileContents(b.path(manifest_path));
        const source = dir.readFileAllocOptions(io, manifest_path["samples/".len..], b.allocator, .limited(64 * 1024), .of(u8), 0) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => std.debug.panic("cannot read {s}: {t}", .{ manifest_path, err }),
        };
        var diag: std.zon.parse.Diagnostics = undefined;
        const sample_manifest = std.zon.parse.fromSlice(struct { tests: []const []const u8 = &.{}, imports: []const []const u8 = &.{}, programs: []const []const u8 = &.{}, opentelemetry: bool = false }, .{
            .gpa = b.allocator,
            .arena = b.allocator,
            .source = source,
            .diagnostics = &diag,
            .ignore_unknown_fields = true,
        }) catch std.debug.panic("invalid {s}: {f}", .{ manifest_path, diag.fmt(manifest_path) });
        found.append(b.allocator, .{ .name = b.dupe(entry.name), .tests = sample_manifest.tests, .imports = sample_manifest.imports, .programs = sample_manifest.programs, .opentelemetry = sample_manifest.opentelemetry }) catch @panic("OOM");
    }
    std.mem.sort(Sample, found.items, {}, struct {
        fn lessThan(_: void, a: Sample, c: Sample) bool {
            return std.mem.lessThan(u8, a.name, c.name);
        }
    }.lessThan);
    return found.items;
}

const Core = struct { lib: std.Build.LazyPath, header: std.Build.LazyPath };

const SharedCoreLib = struct {
    lib: std.Build.LazyPath,
    dir: std.Build.LazyPath,
    name: []const u8,
};

const TsanCore = union(enum) {
    static: std.Build.LazyPath,
    shared: SharedCoreLib,
    unsupported: []const u8,
};

fn isSharedLibPath(path: []const u8) bool {
    const base = std.fs.path.basename(path);
    return std.mem.endsWith(u8, base, ".so") or std.mem.indexOf(u8, base, ".so.") != null;
}

/// Picks the core library for `zig build tsan`. On Linux, sdk-core must be a shared library
/// so TSan can suppress calls originating inside it via `called_from_lib`; a static core
/// returns `.unsupported` so configuring other steps (`zig build test`, `zig build -l`)
/// succeeds and only running `zig build tsan` reports the error.
fn selectTsanCore(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    core: Core,
    forwarded: ForwardedOptions,
    have_submodule: bool,
) TsanCore {
    if (target.result.os.tag != .linux) return .{ .static = core.lib };
    if (forwarded.core_lib) |path| {
        if (isSharedLibPath(path)) {
            const dir = std.fs.path.dirname(path) orelse ".";
            return .{ .shared = .{
                .lib = .{ .cwd_relative = path },
                .dir = .{ .cwd_relative = dir },
                .name = std.fs.path.basename(path),
            } };
        }
        return .{ .unsupported = b.fmt(
            "zig build tsan on Linux needs sdk-core as a shared library ({s}) so Thread Sanitizer can suppress sdk-core's uninstrumented synchronization via called_from_lib, but -Dcore-lib={s} is not a shared library (.so). Omit -Dcore-lib to build the shared library from deps/sdk-core, or pass -Dcore-lib=<path>/{s}",
            .{ core_shared_lib_name, path, core_shared_lib_name },
        ) };
    }
    if (forwarded.core_bundle) |dir| {
        return .{ .unsupported = b.fmt(
            "zig build tsan on Linux needs sdk-core as a shared library ({s}) so Thread Sanitizer can suppress sdk-core's uninstrumented synchronization via called_from_lib, but -Dcore-bundle={s} only supplies a static library ({s}). Omit -Dcore-bundle in a checkout with deps/sdk-core, or pass -Dcore-lib=<path>/{s}",
            .{ core_shared_lib_name, dir, core_lib_name, core_shared_lib_name },
        ) };
    }
    if (have_submodule) {
        return .{ .shared = buildCoreSharedLib(b, target, forwarded.protoc) };
    }
    return .{ .unsupported = "zig build tsan on Linux needs sdk-core as a shared library (" ++ core_shared_lib_name ++ ") so Thread Sanitizer can suppress sdk-core's uninstrumented synchronization via called_from_lib, but prebuilt core bundles only supply a static library (" ++ core_lib_name ++ "). Build from a checkout with the deps/sdk-core submodule, or pass -Dcore-lib=<path>/" ++ core_shared_lib_name };
}

/// Picks the core library and the header that matches it: -Dcore-lib (header from the
/// submodule) or -Dcore-bundle, then cargo in a checkout with the submodule, then the bundle
/// that build.zig.zon pins for this target at CORE_VERSION. Returns null while that bundle
/// is still to be fetched.
fn selectCore(b: *std.Build, target: std.Build.ResolvedTarget, opts: struct {
    core_lib: ?[]const u8,
    core_bundle: ?[]const u8,
    protoc: ?[]const u8,
    have_submodule: bool,
}) ?Core {
    if (opts.core_lib != null and opts.core_bundle != null) {
        std.process.fatal("-Dcore-lib and -Dcore-bundle both name a core library; pass only one", .{});
    }
    if (opts.core_lib) |lib| {
        if (!opts.have_submodule) std.process.fatal(
            "-Dcore-lib needs the C header from the deps/sdk-core submodule, which is missing ({s}); pass -Dcore-bundle=<dir> with a bundle that has lib/ and include/ instead",
            .{core_header},
        );
        return .{ .lib = .{ .cwd_relative = lib }, .header = b.path(core_header) };
    }
    if (opts.core_bundle) |dir| {
        const lib = b.pathJoin(&.{ dir, "lib", core_lib_name });
        const header = b.pathJoin(&.{ dir, "include", core_header_name });
        for ([_][]const u8{ lib, header }) |p| {
            std.Io.Dir.cwd().access(b.graph.io, p, .{}) catch |err| std.process.fatal(
                "-Dcore-bundle={s}: cannot open {s} ({t}); a core bundle has lib/{s} and include/{s}",
                .{ dir, p, err, core_lib_name, core_header_name },
            );
        }
        return .{ .lib = .{ .cwd_relative = lib }, .header = .{ .cwd_relative = header } };
    }
    if (opts.have_submodule) {
        return .{ .lib = buildCoreLib(b, target, opts.protoc), .header = b.path(core_header) };
    }

    b.dependOnFileContents(b.path("CORE_VERSION"));
    const version_file = b.root.root_dir.handle.readFileAlloc(b.graph.io, b.pathJoin(&.{ b.root.sub_path, "CORE_VERSION" }), b.allocator, .limited(256)) catch |err|
        std.process.fatal("cannot read CORE_VERSION, which names the sdk-core release to link: {t}", .{err});
    const version = std.mem.trim(u8, version_file, " \t\r\n");
    const target_name = bundleTargetName(b, target.result);
    const dep_name = b.fmt("core-{s}-{s}", .{ version, target_name });
    // lazyDependency panics on a name build.zig.zon doesn't declare, so look first.
    for (b.available_deps) |dep| {
        if (!std.mem.eql(u8, dep[0], dep_name)) continue;
        const bundle = b.lazyDependency(dep_name, .{}) orelse return null;
        return .{
            .lib = bundle.path("lib/" ++ core_lib_name),
            .header = bundle.path("include/" ++ core_header_name),
        };
    }
    std.process.fatal(
        "no prebuilt core for {s} at sdk-core {s}: build.zig.zon has no dependency {s}. " ++
            "Build from a checkout with the deps/sdk-core submodule (cargo builds the core), " ++
            "or pass -Dcore-bundle=<dir> (an extracted bundle from scripts/package-core-bundle.sh)",
        .{ target_name, version, dep_name },
    );
}

/// The Zig target a core bundle is built for, as its name spells it: aarch64-macos,
/// x86_64-linux-gnu, x86_64-linux-musl.
fn bundleTargetName(b: *std.Build, t: std.Target) []const u8 {
    return switch (t.os.tag) {
        .linux => b.fmt("{t}-linux-{t}", .{ t.cpu.arch, t.abi }),
        else => b.fmt("{t}-{t}", .{ t.cpu.arch, t.os.tag }),
    };
}

/// Whether `sub_path` exists in this package, recorded so configuration runs again when that
/// changes. The configure cache fails on a dependency that doesn't exist, so a missing path
/// depends on its nearest existing parent directory instead.
fn pathExists(b: *std.Build, sub_path: []const u8) bool {
    var p = sub_path;
    while (true) {
        const stat = b.root.root_dir.handle.statFile(b.graph.io, b.pathJoin(&.{ b.root.sub_path, p }), .{}) catch {
            p = std.fs.path.dirname(p) orelse "";
            if (p.len == 0) {
                b.dependOnDirectoryMetadata(b.path(""));
                return false;
            }
            continue;
        };
        if (stat.kind == .directory) b.dependOnDirectoryMetadata(b.path(p)) else b.dependOnFileMetadata(b.path(p));
        return p.len == sub_path.len;
    }
}

/// Runs cargo to build the C bridge as a static library for `target` and returns its path.
///
/// Cargo runs on every build and decides itself whether anything changed (about a second
/// when nothing did). Its target directory lives in this project's .zig-cache so it never
/// writes into a fetched package directory.
fn buildCoreLib(b: *std.Build, target: std.Build.ResolvedTarget, protoc_opt: ?[]const u8) std.Build.LazyPath {
    const triple = rustTriple(target.result) orelse std.debug.panic(
        "no Rust target for {s}; build the core yourself and pass -Dcore-lib=<path>",
        .{target.result.zigTriple(b.allocator) catch "this target"},
    );

    const cargo = b.addSystemCommand(&.{ findCargo(b), "rustc" });
    // rustup picks the toolchain from deps/rust-toolchain.toml based on the working directory.
    cargo.setCwd(b.path("deps"));
    cargo.addArgs(&.{ "--package", "temporalio-sdk-core-c-bridge" });
    cargo.addArgs(&.{ "--release", "--locked", "--crate-type", "staticlib" });
    cargo.addArgs(&.{ "--target", triple });
    cargo.addDirectoryArg2(.cache_root, .{ .prefix = "--target-dir=", .suffix = "/cargo-target", .make_absolute = true });

    // Cargo's [env] table passes PROTOC to sdk-core's build scripts. A literal TOML string
    // (single quotes) keeps Windows backslashes intact.
    const protoc: ?std.Build.LazyPath = if (protoc_opt) |p| .{ .cwd_relative = p } else pinnedProtoc(b);
    if (protoc) |p| {
        cargo.addFileArg2(p, .{ .prefix = "--config=env.PROTOC='", .suffix = "'", .make_absolute = true });
    }
    // Whenever rustc compiles the bridge crate it prints the system libraries linkCoreLib must
    // link; CI records them per target. Passing it every time keeps cargo's fingerprint stable.
    cargo.addArgs(&.{ "--", "--print", "native-static-libs" });
    cargo.has_side_effects = true;

    // Copy the library into a tracked output so every artifact that links it waits for cargo.
    const out = b.addWriteFiles();
    out.step.dependOn(&cargo.step);
    const built: std.Build.LazyPath = .{ .relative = .{
        .base = .local_cache,
        .sub_path = b.fmt("cargo-target/{s}/release/{s}", .{ triple, core_lib_name }),
    } };
    return out.addCopyFile(built, core_lib_name);
}

/// Runs cargo to build the C bridge as a shared library (`.so`) for Linux `zig build tsan`
/// and returns its path, containing directory (for RPATH), and filename (for `called_from_lib`).
fn buildCoreSharedLib(b: *std.Build, target: std.Build.ResolvedTarget, protoc_opt: ?[]const u8) SharedCoreLib {
    const triple = rustTriple(target.result) orelse std.debug.panic(
        "no Rust target for {s}; build the shared core yourself and pass -Dcore-lib=<path>",
        .{target.result.zigTriple(b.allocator) catch "this target"},
    );

    const cargo = b.addSystemCommand(&.{ findCargo(b), "rustc" });
    // rustup picks the toolchain from deps/rust-toolchain.toml based on the working directory.
    cargo.setCwd(b.path("deps"));
    cargo.addArgs(&.{ "--package", "temporalio-sdk-core-c-bridge" });
    cargo.addArgs(&.{ "--release", "--locked", "--crate-type", "cdylib" });
    cargo.addArgs(&.{ "--target", triple });
    cargo.addDirectoryArg2(.cache_root, .{ .prefix = "--target-dir=", .suffix = "/cargo-target", .make_absolute = true });

    const protoc: ?std.Build.LazyPath = if (protoc_opt) |p| .{ .cwd_relative = p } else pinnedProtoc(b);
    if (protoc) |p| {
        cargo.addFileArg2(p, .{ .prefix = "--config=env.PROTOC='", .suffix = "'", .make_absolute = true });
    }
    // Pin SONAME to the plain filename so DT_NEEDED is `libtemporalio_sdk_core_c_bridge.so`,
    // resolved via RPATH and matched by TSan's `called_from_lib`.
    cargo.addArgs(&.{ "--", "-C", "link-arg=-Wl,-soname," ++ core_shared_lib_name });
    cargo.has_side_effects = true;

    const out = b.addWriteFiles();
    out.step.dependOn(&cargo.step);
    const built: std.Build.LazyPath = .{ .relative = .{
        .base = .local_cache,
        .sub_path = b.fmt("cargo-target/{s}/release/{s}", .{ triple, core_shared_lib_name }),
    } };
    return .{
        .lib = out.addCopyFile(built, core_shared_lib_name),
        .dir = out.getDirectory(),
        .name = core_shared_lib_name,
    };
}

/// Compiles the files listed in deps/protos.zig into Zig sources under src/proto.
/// The generated code is committed, so normal builds never run protoc for Zig code.
fn genProto(b: *std.Build, protobuf_dep: *std.Build.Dependency, protoc_opt: ?[]const u8) *std.Build.Step {
    var sources: [protos.files.len]std.Build.LazyPath = undefined;
    for (protos.files, &sources) |f, *src| src.* = b.path(b.pathJoin(&.{ protos.root, f }));
    var includes: [protos.include_dirs.len]std.Build.LazyPath = undefined;
    for (protos.include_dirs, &includes) |d, *inc| inc.* = b.path(b.pathJoin(&.{ protos.root, d }));

    const step = protobuf.RunProtocStep.create(protobuf_dep.builder, b.graph.host, .{
        .destination_directory = b.path("src/proto"),
        .source_files = b.allocator.dupe(std.Build.LazyPath, &sources) catch @panic("OOM"),
        .include_directories = b.allocator.dupe(std.Build.LazyPath, &includes) catch @panic("OOM"),
        .protoc = if (protoc_opt) |p| .{ .cwd_relative = p } else pinnedProtoc(b),
        // Keep fields a newer server sends that this SDK doesn't know yet.
        .preserve_unknown_fields = true,
    });

    // Rebuild the src/proto.zig index over the generated packages.
    const index = b.addSystemCommand(&.{ "bash", "scripts/gen-proto-index.sh" });
    index.setCwd(b.path("."));
    index.has_side_effects = true;
    index.step.dependOn(step.step);
    return &index.step;
}

/// The protoc release pinned in build.zig.zon for the machine running the build.
fn pinnedProtoc(b: *std.Build) ?std.Build.LazyPath {
    const name: []const u8 = switch (builtin.os.tag) {
        .macos => switch (builtin.cpu.arch) {
            .aarch64 => "protoc-osx-aarch_64",
            else => return null,
        },
        .linux => switch (builtin.cpu.arch) {
            .aarch64 => "protoc-linux-aarch_64",
            .x86_64 => "protoc-linux-x86_64",
            else => return null,
        },
        .windows => "protoc-win64",
        else => return null,
    };
    const dep = b.lazyDependency(name, .{}) orelse return null;
    return dep.path(if (builtin.os.tag == .windows) "bin/protoc.exe" else "bin/protoc");
}

fn rustTriple(t: std.Target) ?[]const u8 {
    return switch (t.os.tag) {
        .macos => switch (t.cpu.arch) {
            .aarch64 => "aarch64-apple-darwin",
            else => null,
        },
        .linux => switch (t.cpu.arch) {
            .aarch64 => if (t.abi.isMusl()) "aarch64-unknown-linux-musl" else "aarch64-unknown-linux-gnu",
            .x86_64 => if (t.abi.isMusl()) "x86_64-unknown-linux-musl" else "x86_64-unknown-linux-gnu",
            else => null,
        },
        .windows => switch (t.cpu.arch) {
            .x86_64 => if (t.abi == .msvc) "x86_64-pc-windows-msvc" else "x86_64-pc-windows-gnu",
            else => null,
        },
        else => null,
    };
}

/// Links the core library and the system libraries Rust's std and the core's dependencies
/// need. From `cargo rustc ... -- --print native-static-libs` per target.
fn linkCoreLib(m: *std.Build.Module, target: std.Build.ResolvedTarget, lib: std.Build.LazyPath) void {
    m.addObjectFile(lib);
    switch (target.result.os.tag) {
        .macos => {
            m.linkFramework("IOKit", .{});
            m.linkFramework("CoreFoundation", .{});
            m.linkFramework("Security", .{});
            m.linkSystemLibrary("iconv", .{});
        },
        .linux => {
            // `cargo rustc ... -- --print native-static-libs` (sdk-core c-bridge, Rust 1.95,
            // aarch64; CI's core step records each Linux target in its job summary):
            //   gnu:  -lgcc_s -lutil -lrt -lpthread -lm -ldl -lc
            //   musl: -lunwind -lc
            // gcc_s and unwind supply Rust's _Unwind_* functions. link_libcpp makes Zig build
            // and link LLVM's libunwind, which provides them without a system library.
            m.link_libcpp = true;
            if (target.result.abi.isGnu()) {
                for ([_][]const u8{ "util", "rt", "pthread", "m", "dl" }) |name| {
                    m.linkSystemLibrary(name, .{});
                }
            }
        },
        .windows => {
            for ([_][]const u8{ "ws2_32", "userenv", "ntdll", "bcrypt", "advapi32", "kernel32", "secur32", "crypt32", "ncrypt" }) |name| {
                m.linkSystemLibrary(name, .{});
            }
        },
        else => {},
    }
}

/// The source of samples/dispatch.zig: a program that runs the worker or starter of any sample
/// that imports no other sample and no OpenTelemetry module, chosen by SAMPLE_PROGRAM
/// ("<sample>:worker").
fn dispatchSource(b: *std.Build, samples: []const Sample) []const u8 {
    var out: std.Io.Writer.Allocating = .init(b.allocator);
    const w = &out.writer;
    w.writeAll(
        \\//! Generated by `zig build samples-index`; don't edit. Runs the sample program named in
        \\//! SAMPLE_PROGRAM ("<sample>:worker" or "<sample>:starter"), so samples-test compiles one
        \\//! program instead of two per sample.
        \\
        \\const std = @import("std");
        \\
        \\pub fn main(init: std.process.Init) !void {
        \\    const name = init.environ_map.get("SAMPLE_PROGRAM") orelse return error.SampleProgramNotSet;
        \\
    ) catch @panic("OOM");
    for (samples) |sample| {
        if (!inDispatch(sample)) continue;
        for ([_][]const u8{ "worker", "starter" }) |program| {
            w.print("    if (std.mem.eql(u8, name, \"{s}:{s}\")) return @import(\"{s}/{s}.zig\").main(init);\n", .{ sample.name, program, sample.name, program }) catch @panic("OOM");
        }
    }
    w.writeAll(
        \\    std.log.err("unknown SAMPLE_PROGRAM {s}", .{name});
        \\    return error.UnknownSampleProgram;
        \\}
        \\
    ) catch @panic("OOM");
    return out.written();
}

/// Error return tracing in ReleaseSafe too, for root modules whose tests check failure stack
/// traces; Zig's default (Debug only) otherwise. Only for root modules: see `temporal`.
fn testErrorTracing(optimize: std.builtin.OptimizeMode) ?bool {
    return if (optimize == .safe) true else null;
}

/// `cargo` from PATH, or else from rustup's install directory, $CARGO_HOME/bin (default
/// ~/.cargo/bin): rustup adds it to PATH from the shell's profile, which a non-login shell or
/// a service doesn't read. Plain "cargo" when neither has it, so the build fails naming it.
fn findCargo(b: *std.Build) []const u8 {
    if (b.findProgram(.{ .names = &.{"cargo"} })) |found| return found;
    const env = &b.graph.environ_map;
    const bin = if (env.get("CARGO_HOME")) |home| b.pathJoin(&.{ home, "bin", "cargo" }) else if (env.get("HOME")) |home| b.pathJoin(&.{ home, ".cargo", "bin", "cargo" }) else return "cargo";
    return b.findProgram(.{ .names = &.{bin} }) orelse "cargo";
}
