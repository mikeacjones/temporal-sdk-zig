const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.option([]const u8, "fuzz-target", "Select a fuzz target");
    const tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("targets.zig"),
            .target = b.graph.host,
            .optimize = .Debug,
        }),
        .filters = if (target) |name| &.{b.fmt("fuzz {s}", .{name})} else &.{},
        // Only LLVM emits the coverage sections --fuzz reads; Zig's own x86_64 backend,
        // the default for Debug on x86_64 Linux, emits none.
        .use_llvm = true,
    });
    const run = b.addRunArtifact(tests);
    if (target != null and std.mem.eql(u8, target.?, "never_starts")) {
        // The warm-up leaves a marker in the cache directory; the timed run finds it and
        // stops before the test runs, so its fuzzer never starts. The wrapper's SIGKILL to
        // the process group ends the stopped shell.
        const gate = b.addSystemCommand(&.{
            "/bin/sh",
            "-c",
            "if [ -e \"$1/never_starts\" ]; then kill -s STOP $$; fi; : > \"$1/never_starts\"",
            "never_starts",
        });
        gate.addDirectoryArg2(b.graph.path(.local_cache, ""), .{ .make_absolute = true });
        gate.has_side_effects = true;
        run.step.dependOn(&gate.step);
    }
    b.step("fuzz", "Fuzz a fixture").dependOn(&run.step);
}
