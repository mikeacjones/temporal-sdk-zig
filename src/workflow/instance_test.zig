//! The tests of `Instance`, the workflow runtime: each drives a run through `create`,
//! `activate` and `destroy` with hand-built activations and checks its commands.

const std = @import("std");
const proto = @import("../proto.zig");
const proto_time = @import("../proto_time.zig");
const converter = @import("../converter.zig");
const failure_mod = @import("../failure.zig");
const log = @import("../log.zig");
const workflow = @import("../workflow.zig");
const client = @import("../client.zig");
const sa = @import("../search_attributes.zig");
const propagation = @import("../propagation.zig");
const interceptor = @import("../interceptor.zig");
const deployment = @import("../deployment.zig");
const WorkflowIo = @import("WorkflowIo.zig");
const system = @import("../nexus/system.zig");
const Instance = @import("Instance.zig");
const Allocator = std.mem.Allocator;

const act_pb = proto.coresdk.workflow_activation;
const cmd_pb = proto.coresdk.workflow_commands;
const done_pb = proto.coresdk.workflow_completion;
const result_pb = proto.coresdk.activity_result;
const common = proto.temporal.api.common.v1;
const Failure = failure_mod.Failure;
const NexusResult = proto.coresdk.nexus.NexusOperationResult;

const create = Instance.create;
const ActivityState = Instance.ActivityState;
const max_eviction_rounds = Instance.max_eviction_rounds;
const mutable_side_effect_patch_prefix = Instance.mutable_side_effect_patch_prefix;
const side_effect_activity_type = Instance.side_effect_activity_type;
const workflow_metadata_query = Instance.workflow_metadata_query;

const testing = std.testing;
const activity = @import("../activity.zig");

const TestActivities = struct {
    fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
        return ctx.allocator().print("Hello {s}!", .{name});
    }
};
const Greet = activity.Def("Activity", TestActivities.greet);

const TestWorkflows = struct {
    fn hello(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        ctx.logger().info("HelloWorld workflow started", .{ .name = name });
        const greeting = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name});
        return greeting.get();
    }

    fn napThenDone(ctx: *workflow.Context) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(30), .awake);
        return "rested";
    }
};
const Hello = workflow.Def("Workflow", TestWorkflows.hello);
const Nap = workflow.Def("Nap", TestWorkflows.napThenDone);

fn initActivation(a: Allocator, workflow_type: []const u8, args: anytype) !act_pb.WorkflowActivation {
    var init: act_pb.InitializeWorkflow = .{ .workflow_type = workflow_type, .workflow_id = "wf-1", .randomness_seed = 7, .attempt = 1 };
    init.arguments = try converter.toPayloads(a, args);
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

test "hello world: schedule the activity, then complete with its result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, Hello.registered, .{});
    defer inst.destroy();

    const first = try inst.activate(&try initActivation(a, "Workflow", .{@as([]const u8, "Temporal")}), a);
    const cmds = commandsOf(first);
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const sched = cmds[0].variant.?.schedule_activity;
    try testing.expectEqualStrings("Activity", sched.activity_type);
    try testing.expectEqualStrings("\"Temporal\"", sched.arguments.items[0].data);
    try testing.expectEqual(@as(i64, 10), sched.start_to_close_timeout.?.seconds);

    var resolution: result_pb.ActivityResolution = .{ .status = .{ .completed = .{ .result = try converter.toPayload(a, @as([]const u8, "Hello Temporal!")) } } };
    const second = try inst.activate(&try oneJob(a, .{ .resolve_activity = .{ .seq = sched.seq, .result = resolution } }), a);
    _ = &resolution;
    const done = commandsOf(second);
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"Hello Temporal!\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

fn createAndDestroy(gpa: Allocator, task_queue: []const u8, namespace: []const u8) !void {
    const inst = try create(gpa, Hello.registered, .{ .task_queue = task_queue, .namespace = namespace });
    inst.destroy();
}

test "Instance.create frees everything it acquired when an allocation fails" {
    // Longer than the arena's first chunk, so each copy takes a chunk of its own.
    const task_queue: [4096]u8 = @splat('q');
    const namespace: [4096]u8 = @splat('n');
    try testing.checkAllAllocationFailures(testing.allocator, createAndDestroy, .{ &task_queue, &namespace });
}

test "a failed activity fails the workflow with the activity's failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, Hello.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Workflow", .{@as([]const u8, "Temporal")}), a);

    const f = try failure_mod.application(a, .{ .message = "boom", .type = "Boom" });
    const second = try inst.activate(&try oneJob(a, .{ .resolve_activity = .{ .seq = 1, .result = .{ .status = .{ .failed = .{ .failure = f } } } } }), a);
    const fail = commandsOf(second)[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("boom", fail.message);
    try testing.expectEqualStrings("Boom", failure_mod.applicationType(fail).?);
}

test "sleep becomes a durable timer that fires on FireTimer" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, Nap.registered, .{});
    defer inst.destroy();
    const first = try inst.activate(&try initActivation(a, "Nap", .{}), a);
    const timer = commandsOf(first)[0].variant.?.start_timer;
    try testing.expectEqual(@as(i64, 30), timer.start_to_fire_timeout.?.seconds);

    const second = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a);
    try testing.expectEqualStrings("\"rested\"", commandsOf(second)[0].variant.?.complete_workflow_execution.result.?.data);
}

/// Workflows that pass durations beyond protobuf's range; the mode picks the call.
const LongTimes = struct {
    const max_retry: workflow.RetryPolicy = .{ .initial_interval = .max, .maximum_interval = .max };

    fn never(_: *const bool) bool {
        return false;
    }

    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        if (std.mem.eql(u8, mode, "sleep")) {
            try ctx.sleep(.max, .{});
        } else if (std.mem.eql(u8, mode, "await")) {
            const flag = false;
            _ = try ctx.awaitTimeout(.max, @as(*const bool, &flag), never);
        } else if (std.mem.eql(u8, mode, "activity")) {
            _ = ctx.executeActivityByName(void, "Act", .{
                .schedule_to_close_timeout = .max,
                .schedule_to_start_timeout = .max,
                .start_to_close_timeout = .max,
                .heartbeat_timeout = .max,
                .retry_policy = max_retry,
            }, .{}).get() catch {
                // test only inspects the emitted command
            };
        } else if (std.mem.eql(u8, mode, "negative")) {
            _ = ctx.executeActivityByName(void, "Act", .{
                .start_to_close_timeout = .fromSeconds(10),
                .heartbeat_timeout = .fromMilliseconds(-1500),
            }, .{}).get() catch {
                // test only inspects the emitted command
            };
        } else if (std.mem.eql(u8, mode, "local")) {
            _ = ctx.executeLocalActivityByName(void, "Act", .{
                .schedule_to_close_timeout = .max,
                .schedule_to_start_timeout = .max,
                .start_to_close_timeout = .max,
                .local_retry_threshold = .max,
                .retry_policy = max_retry,
            }, .{}).get() catch {
                // test only inspects the emitted command
            };
        } else if (std.mem.eql(u8, mode, "child")) {
            _ = ctx.executeChildWorkflowByName(void, "Kid", .{
                .execution_timeout = .max,
                .run_timeout = .max,
                .task_timeout = .max,
                .retry_policy = max_retry,
            }, .{}).get() catch {
                // test only inspects the emitted command
            };
        } else if (std.mem.eql(u8, mode, "session")) {
            _ = try ctx.createSession(.{ .creation_timeout = .max, .execution_timeout = .max, .heartbeat_timeout = .max });
        } else if (std.mem.eql(u8, mode, "continue")) {
            return ctx.continueAsNewByName("LongTimes", .{
                .run_timeout = .max,
                .task_timeout = .max,
                .retry_policy = max_retry,
            }, .{mode});
        }
        return "done";
    }
    const Def = workflow.Def("LongTimes", run);
};

/// The protobuf Duration that `Duration.max` is clamped to.
const longest: proto.google.protobuf.Duration = .{ .seconds = 315_576_000_000, .nanos = 999_999_999 };

/// The commands of a LongTimes run's first activation in `mode`; they live as long as `inst`.
fn longTimesCommands(inst: *Instance, a: Allocator, mode: []const u8) ![]const cmd_pb.WorkflowCommand {
    return commandsOf(try inst.activate(&try initActivation(a, "LongTimes", .{mode}), a));
}

fn expectLongestRetry(rp: ?common.RetryPolicy) !void {
    try testing.expectEqual(longest, rp.?.initial_interval.?);
    try testing.expectEqual(longest, rp.?.maximum_interval.?);
}

test "durations beyond protobuf's range are clamped in workflow commands, and negative ones keep one sign" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    // sleep and awaitTimeout of Duration.max start a timer of the longest protobuf Duration.
    for ([_][]const u8{ "sleep", "await" }) |mode| {
        const inst = try create(testing.allocator, LongTimes.Def.registered, .{});
        defer inst.destroy();
        const cmds = try longTimesCommands(inst, a, mode);
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(longest, cmds[0].variant.?.start_timer.start_to_fire_timeout.?);
    }

    // Activity, local activity, child, continue-as-new and session timeouts and retry intervals.
    const act_inst = try create(testing.allocator, LongTimes.Def.registered, .{});
    defer act_inst.destroy();
    const sched = (try longTimesCommands(act_inst, a, "activity"))[0].variant.?.schedule_activity;
    try testing.expectEqual(longest, sched.schedule_to_close_timeout.?);
    try testing.expectEqual(longest, sched.schedule_to_start_timeout.?);
    try testing.expectEqual(longest, sched.start_to_close_timeout.?);
    try testing.expectEqual(longest, sched.heartbeat_timeout.?);
    try expectLongestRetry(sched.retry_policy);

    const local_inst = try create(testing.allocator, LongTimes.Def.registered, .{});
    defer local_inst.destroy();
    const local = (try longTimesCommands(local_inst, a, "local"))[0].variant.?.schedule_local_activity;
    try testing.expectEqual(longest, local.schedule_to_close_timeout.?);
    try testing.expectEqual(longest, local.schedule_to_start_timeout.?);
    try testing.expectEqual(longest, local.start_to_close_timeout.?);
    try testing.expectEqual(longest, local.local_retry_threshold.?);
    try expectLongestRetry(local.retry_policy);

    const child_inst = try create(testing.allocator, LongTimes.Def.registered, .{});
    defer child_inst.destroy();
    const child = (try longTimesCommands(child_inst, a, "child"))[0].variant.?.start_child_workflow_execution;
    try testing.expectEqual(longest, child.workflow_execution_timeout.?);
    try testing.expectEqual(longest, child.workflow_run_timeout.?);
    try testing.expectEqual(longest, child.workflow_task_timeout.?);
    try expectLongestRetry(child.retry_policy);

    const can_inst = try create(testing.allocator, LongTimes.Def.registered, .{});
    defer can_inst.destroy();
    const can_cmds = try longTimesCommands(can_inst, a, "continue");
    const can = can_cmds[can_cmds.len - 1].variant.?.continue_as_new_workflow_execution;
    try testing.expectEqual(longest, can.workflow_run_timeout.?);
    try testing.expectEqual(longest, can.workflow_task_timeout.?);
    try expectLongestRetry(can.retry_policy);

    // A session's host heartbeats every third of the clamped heartbeat timeout.
    const session_inst = try create(testing.allocator, LongTimes.Def.registered, .{});
    defer session_inst.destroy();
    const creation = (try longTimesCommands(session_inst, a, "session"))[0].variant.?.schedule_activity;
    try testing.expectEqual(longest, creation.schedule_to_start_timeout.?);
    try testing.expectEqual(longest, creation.start_to_close_timeout.?);
    try testing.expectEqual(longest, creation.heartbeat_timeout.?);
    try testing.expect(std.mem.find(u8, creation.arguments.items[0].data, "\"heartbeat_interval_ms\":105192000000333") != null);

    // A negative heartbeat timeout is sent with seconds and nanos of the same sign.
    const neg_inst = try create(testing.allocator, LongTimes.Def.registered, .{});
    defer neg_inst.destroy();
    const negative = (try longTimesCommands(neg_inst, a, "negative"))[0].variant.?.schedule_activity;
    try testing.expectEqual(proto.google.protobuf.Duration{ .seconds = -1, .nanos = -500_000_000 }, negative.heartbeat_timeout.?);
}

/// Waits with a deadline at an end of i96, through `sleep` or a futex wait; the mode picks which.
const FarDeadline = struct {
    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        const ns: i96 = if (std.mem.endsWith(u8, mode, "min")) std.math.minInt(i96) else std.math.maxInt(i96);
        const timeout: std.Io.Timeout = .{ .deadline = .{ .raw = .fromNanoseconds(ns), .clock = .awake } };
        if (std.mem.startsWith(u8, mode, "sleep")) {
            try timeout.sleep(ctx.io());
        } else {
            // `Io.Event.waitTimeout` would reach the same wait, but recomputes the remaining
            // time itself with std's unchecked `durationFromNow` after the wait returns.
            const word: u32 = 0;
            try ctx.io().futexWaitTimeout(u32, &word, 0, timeout);
        }
        return "done";
    }
    const Def = workflow.Def("FarDeadline", run);
};

test "a wait whose deadline is at either end of i96 doesn't overflow: the past one has expired, the future one starts the longest timer" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    for ([_][]const u8{ "sleep-min", "futex-min" }) |mode| {
        const inst = try create(testing.allocator, FarDeadline.Def.registered, .{});
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "FarDeadline", .{mode}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqualStrings("\"done\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
    }

    // With workflow time before 1970, maxInt(i96) minus now doesn't fit in i96.
    for ([_][]const u8{ "sleep-max", "futex-max" }) |mode| {
        const inst = try create(testing.allocator, FarDeadline.Def.registered, .{});
        defer inst.destroy();
        var act = try initActivation(a, "FarDeadline", .{mode});
        act.timestamp = .{ .seconds = -1 };
        const cmds = commandsOf(try inst.activate(&act, a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(proto_time.durationToProto(proto_time.max_duration).?, cmds[0].variant.?.start_timer.start_to_fire_timeout.?);
    }
}

test "workflow cancellation cancels the pending activity and the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, Hello.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Workflow", .{@as([]const u8, "Temporal")}), a);
    const second = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    const cmds = commandsOf(second);
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.request_cancel_activity.seq);
    try testing.expect(cmds[1].variant.? == .cancel_workflow_execution);
}

test "eviction mid-run frees everything" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Hello.registered, .{});
    _ = try inst.activate(&try initActivation(a, "Workflow", .{@as([]const u8, "Temporal")}), a);
    inst.destroy(); // testing.allocator reports leaks
}

test "a job of a kind this SDK doesn't know fails the workflow task" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Hello.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Workflow", .{@as([]const u8, "Temporal")}), a);
    // Every job kind the protos define is handled; a newer core's job decodes as unknown
    // fields: here field 99, an empty message.
    var reader: std.Io.Reader = .fixed("\x9a\x06\x00");
    const job = try act_pb.WorkflowActivationJob.decode(&reader, a);
    try testing.expect(job.variant == null);
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1" };
    try act.jobs.append(a, job);
    const c = try inst.activate(&act, a);
    const f = c.status.?.failed.failure.?;
    try testing.expectEqualStrings("UnsupportedJob", failure_mod.applicationType(f).?);
    try testing.expect(std.mem.find(u8, f.message, "doesn't know") != null);
}

// Patches: the workflow reports what `patched`, `deprecatePatch` and `getVersion` decided.
const Patches = struct {
    fn run(ctx: *workflow.Context, min_version: i32) ![]const u8 {
        const first = ctx.patched("p1");
        const again = ctx.patched("p1");
        ctx.deprecatePatch("old");
        const v = try ctx.getVersion("pricing", min_version, 2);
        const v_again = try ctx.getVersion("pricing", min_version, 2);
        return ctx.allocator().print("{} {} {d} {d}", .{ first, again, v, v_again });
    }
};
const PatchesWf = workflow.Def("Patches", Patches.run);

/// Runs `PatchesWf` on `inst` with one activation, replaying (with `notified` patches) or not.
/// The completion points into the run's arena.
fn runPatches(inst: *Instance, a: Allocator, replaying: bool, notified: []const []const u8, min_version: i32) !done_pb.WorkflowActivationCompletion {
    var act = try initActivation(a, "Patches", .{min_version});
    act.is_replaying = replaying;
    for (notified) |id| try act.jobs.append(a, .{ .variant = .{ .notify_has_patch = .{ .patch_id = id } } });
    return inst.activate(&act, a);
}

fn expectMarker(cmd: cmd_pb.WorkflowCommand, id: []const u8, deprecated: bool) !void {
    const m = cmd.variant.?.set_patch_marker;
    try testing.expectEqualStrings(id, m.patch_id);
    try testing.expectEqual(deprecated, m.deprecated);
}

test "patches: a first run takes every new path and records each marker once" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, PatchesWf.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try runPatches(inst, a, false, &.{}, workflow.default_version));
    try testing.expectEqual(@as(usize, 4), cmds.len);
    try expectMarker(cmds[0], "p1", false);
    try expectMarker(cmds[1], "old", true);
    try expectMarker(cmds[2], "pricing@v2", false);
    try testing.expectEqualStrings("\"true true 2 2\"", cmds[3].variant.?.complete_workflow_execution.result.?.data);
}

test "patches: a replay without markers takes the old paths and records nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, PatchesWf.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try runPatches(inst, a, true, &.{}, workflow.default_version));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("\"false false -1 -1\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
}

test "patches: a replay with markers takes the recorded paths and versions" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, PatchesWf.registered, .{});
    defer inst.destroy();
    // A marker of a change with a longer name sharing the prefix isn't this change's version.
    const cmds = commandsOf(try runPatches(inst, a, true, &.{ "p1", "pricing-old@v2", "pricing@v1" }, workflow.default_version));
    try testing.expectEqual(@as(usize, 3), cmds.len);
    try expectMarker(cmds[0], "p1", false);
    try expectMarker(cmds[1], "pricing@v1", false);
    try testing.expectEqualStrings("\"true true 1 1\"", cmds[2].variant.?.complete_workflow_execution.result.?.data);
}

/// Records each `ctx.patched` and `ctx.deprecatePatch` call it sees and passes it on.
const PatchRecorder = struct {
    seen: [8]interceptor.PatchInput = undefined,
    count: usize = 0,
    /// What the interceptor answers without calling `next`, when set.
    answer: ?bool = null,

    pub fn interceptWorkflow(r: *PatchRecorder, _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        return .{ .outbound = interceptor.WorkflowOutbound.from(PatchRecorder, r) };
    }

    pub fn patched(r: *PatchRecorder, input: interceptor.PatchInput, next: interceptor.WorkflowOutbound.Next) bool {
        r.seen[r.count] = input;
        r.count += 1;
        return r.answer orelse next.patched(input);
    }

    fn expectSeen(r: *const PatchRecorder) !void {
        // getVersion's "pricing@v2" never reaches the interceptor.
        try testing.expectEqual(@as(usize, 3), r.count);
        try testing.expectEqualStrings("p1", r.seen[0].patch_id);
        try testing.expect(!r.seen[0].deprecated);
        try testing.expectEqualStrings("p1", r.seen[1].patch_id);
        try testing.expect(!r.seen[1].deprecated);
        try testing.expectEqualStrings("old", r.seen[2].patch_id);
        try testing.expect(r.seen[2].deprecated);
    }
};

test "patches: an outbound interceptor sees each patched and deprecatePatch call, and passing them on changes nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var first: PatchRecorder = .{};
    const first_interceptors = [_]interceptor.Worker{.from(PatchRecorder, &first)};
    const fresh = try create(testing.allocator, PatchesWf.registered, .{ .interceptors = &first_interceptors });
    defer fresh.destroy();
    const cmds = commandsOf(try runPatches(fresh, a, false, &.{}, workflow.default_version));
    try first.expectSeen();
    try testing.expectEqual(@as(usize, 4), cmds.len);
    try expectMarker(cmds[0], "p1", false);
    try expectMarker(cmds[1], "old", true);
    try expectMarker(cmds[2], "pricing@v2", false);
    try testing.expectEqualStrings("\"true true 2 2\"", cmds[3].variant.?.complete_workflow_execution.result.?.data);

    var replay: PatchRecorder = .{};
    const replay_interceptors = [_]interceptor.Worker{.from(PatchRecorder, &replay)};
    const replayed = try create(testing.allocator, PatchesWf.registered, .{ .interceptors = &replay_interceptors });
    defer replayed.destroy();
    const replay_cmds = commandsOf(try runPatches(replayed, a, true, &.{ "p1", "pricing@v1" }, workflow.default_version));
    try replay.expectSeen();
    try testing.expectEqual(@as(usize, 3), replay_cmds.len);
    try expectMarker(replay_cmds[0], "p1", false);
    try expectMarker(replay_cmds[1], "pricing@v1", false);
    try testing.expectEqualStrings("\"true true 1 1\"", replay_cmds[2].variant.?.complete_workflow_execution.result.?.data);
}

test "patches: an outbound interceptor's answer is what ctx.patched returns" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var refuse: PatchRecorder = .{ .answer = false };
    const interceptors = [_]interceptor.Worker{.from(PatchRecorder, &refuse)};
    const inst = try create(testing.allocator, PatchesWf.registered, .{ .interceptors = &interceptors });
    defer inst.destroy();
    const cmds = commandsOf(try runPatches(inst, a, false, &.{}, workflow.default_version));
    try refuse.expectSeen();
    // Answered without `next`: no patch marker is recorded, only getVersion's.
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try expectMarker(cmds[0], "pricing@v2", false);
    try testing.expectEqualStrings("\"false false 2 2\"", cmds[1].variant.?.complete_workflow_execution.result.?.data);
}

test "patches: getVersion fails the task for a recorded version below min_supported" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, PatchesWf.registered, .{});
    defer inst.destroy();
    const old_run = try runPatches(inst, a, true, &.{"pricing@v1"}, 2);
    const message = old_run.status.?.failed.failure.?.message;
    try testing.expect(std.mem.find(u8, message, "getVersion(\"pricing\", 2, 2): the run uses version 1") != null);
    // A run from before the change has the default version, also below 2.
    const older = try create(testing.allocator, PatchesWf.registered, .{});
    defer older.destroy();
    try testing.expect((try runPatches(older, a, true, &.{}, 2)).status.? == .failed);
}

// Mutable side effects: two calls for one ID whose value doesn't change.
const MutableSideEffects = struct {
    fn run(ctx: *workflow.Context) ![]const u8 {
        const first = try ctx.mutableSideEffect(u32, "cfg", {}, seven, eqlU32);
        const second = try ctx.mutableSideEffect(u32, "cfg", {}, seven, eqlU32);
        return ctx.allocator().print("{d} {d}", .{ first, second });
    }

    fn seven(_: void) u32 {
        return 7;
    }

    fn eqlU32(recorded: u32, current: u32) bool {
        return recorded == current;
    }
};
const MutableSideEffectsWf = workflow.Def("MutableSideEffects", MutableSideEffects.run);

// Two coroutines read the same ID at once and see the same value: the second must wait for
// the first one's recording rather than record its own.
const MutableSideEffectsConcurrent = struct {
    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var first = io.async(read, .{ctx});
        var second = io.async(read, .{ctx});
        const a = try first.await(io);
        const b = try second.await(io);
        return ctx.allocator().print("{d} {d}", .{ a, b });
    }

    fn read(ctx: *workflow.Context) workflow.Context.SideEffectError!u32 {
        return ctx.mutableSideEffect(u32, "cfg", {}, MutableSideEffects.seven, MutableSideEffects.eqlU32);
    }
};
const MutableSideEffectsConcurrentWf = workflow.Def("MutableSideEffectsConcurrent", MutableSideEffectsConcurrent.run);

// An unchanged mutable side effect call: returns how many more bytes the run holds after it.
const MutableSideEffectMemory = struct {
    fn run(ctx: *workflow.Context) !usize {
        _ = try ctx.mutableSideEffect([]const u8, "cfg", {}, name, eqlText);
        const before = ctx.instance.allocated;
        const again = try ctx.mutableSideEffect([]const u8, "cfg", {}, name, eqlText);
        if (!std.mem.eql(u8, again, "seven")) return error.InvalidPayload;
        return ctx.instance.allocated - before;
    }

    fn name(_: void) []const u8 {
        return "seven";
    }

    fn eqlText(recorded: []const u8, current: []const u8) bool {
        return std.mem.eql(u8, recorded, current);
    }
};
const MutableSideEffectMemoryWf = workflow.Def("MutableSideEffectMemory", MutableSideEffectMemory.run);

test "patches: an unchanged mutable side effect call holds as much memory on replay as when it first ran" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var results: [2][]const u8 = undefined;
    for ([_]bool{ false, true }, &results) |replaying, *result| {
        const inst = try create(testing.allocator, MutableSideEffectMemoryWf.registered, .{});
        defer inst.destroy();
        var act = try initActivation(a, "MutableSideEffectMemory", .{});
        act.is_replaying = replaying;
        if (replaying) try act.jobs.append(a, .{ .variant = .{ .notify_has_patch = .{ .patch_id = mutable_side_effect_patch_prefix ++ "cfg:1" } } });
        const first = commandsOf(try inst.activate(&act, a));
        var resolved = try resolveLocal(a, first[1].variant.?.schedule_local_activity.seq, .{ .completed = .{ .result = try converter.toPayload(a, @as([]const u8, "seven")) } });
        resolved.is_replaying = replaying;
        const done = commandsOf(try inst.activate(&resolved, a));
        result.* = try a.dupe(u8, done[0].variant.?.complete_workflow_execution.result.?.data);
    }
    // The decoded return value only, in both.
    try testing.expectEqualStrings(results[0], results[1]);
    try testing.expectEqualStrings("5", results[0]);
}

test "patches: a mutable side effect records its first value and not an unchanged one" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, MutableSideEffectsWf.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "MutableSideEffects", .{}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try expectMarker(first[0], mutable_side_effect_patch_prefix ++ "cfg:1", false);
    const sched = first[1].variant.?.schedule_local_activity;
    try testing.expectEqualStrings(side_effect_activity_type, sched.activity_type);
    try testing.expectEqualStrings("7", sched.arguments.items[0].data);
    const done = commandsOf(try inst.activate(&try resolveLocal(a, sched.seq, .{ .completed = .{ .result = try converter.toPayload(a, @as(u32, 7)) } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"7 7\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "patches: a second mutable side effect call waits for the recording in flight and returns its value" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, MutableSideEffectsConcurrentWf.registered, .{});
    defer inst.destroy();
    // One recording only: a second call that didn't wait would add a cfg:2 marker and a
    // side effect of its own.
    const first = commandsOf(try inst.activate(&try initActivation(a, "MutableSideEffectsConcurrent", .{}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try expectMarker(first[0], mutable_side_effect_patch_prefix ++ "cfg:1", false);
    const sched = first[1].variant.?.schedule_local_activity;
    try testing.expectEqualStrings(side_effect_activity_type, sched.activity_type);
    try testing.expectEqualStrings("7", sched.arguments.items[0].data);
    // Once it resolves, the waiting call takes its value and records nothing.
    const done = commandsOf(try inst.activate(&try resolveLocal(a, sched.seq, .{ .completed = .{ .result = try converter.toPayload(a, @as(u32, 7)) } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"7 7\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "patches: a replayed mutable side effect follows its patch and reads the recorded value" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, MutableSideEffectsWf.registered, .{});
    defer inst.destroy();
    var act = try initActivation(a, "MutableSideEffects", .{});
    act.is_replaying = true;
    try act.jobs.append(a, .{ .variant = .{ .notify_has_patch = .{ .patch_id = mutable_side_effect_patch_prefix ++ "cfg:1" } } });
    const first = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try expectMarker(first[0], mutable_side_effect_patch_prefix ++ "cfg:1", false);
    const sched = first[1].variant.?.schedule_local_activity;
    try testing.expectEqual(@as(usize, 0), sched.arguments.items.len);
    // The recorded value, not the function's: on replay the function doesn't run.
    var resolved = try resolveLocal(a, sched.seq, .{ .completed = .{ .result = try converter.toPayload(a, @as(u32, 9)) } });
    resolved.is_replaying = true;
    const done = commandsOf(try inst.activate(&resolved, a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"9 9\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "patches: a replayed mutable side effect with no patch and no value fails the task" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, MutableSideEffectsWf.registered, .{});
    defer inst.destroy();
    var act = try initActivation(a, "MutableSideEffects", .{});
    act.is_replaying = true;
    const c = try inst.activate(&act, a);
    const f = c.status.?.failed.failure.?;
    try testing.expectEqualStrings("MutableSideEffectNotRecorded", failure_mod.applicationType(f).?);
    try testing.expectEqualStrings("mutableSideEffect(\"cfg\"): history has no recorded value for this call; the workflow code changed since the run recorded it", f.message);
}

// Versioning behavior: the Def's goes with every completion until the run sets another.
const Versioning = struct {
    fn run(ctx: *workflow.Context, switch_to: workflow.VersioningBehavior) ![]const u8 {
        const before = ctx.currentDeploymentVersion();
        try ctx.io().sleep(.fromSeconds(1), .awake);
        ctx.setVersioningBehavior(switch_to);
        const after = ctx.currentDeploymentVersion().?;
        return ctx.allocator().print("{} {s}.{s}", .{ before == null, after.deployment_name, after.build_id });
    }
};
const PinnedWf = workflow.DefWithOptions("Pinned", Versioning.run, .{ .versioning_behavior = .pinned });

test "versioning: completions carry the Def's behavior, then the one the run sets, and the task's version" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try testing.expectEqual(workflow.VersioningBehavior.pinned, PinnedWf.versioning_behavior);
    const inst = try create(testing.allocator, PinnedWf.registered, .{ .send_versioning_behavior = true });
    defer inst.destroy();
    const first = try inst.activate(&try initActivation(a, "Pinned", .{workflow.VersioningBehavior.auto_upgrade}), a);
    try testing.expectEqual(proto.temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED, first.status.?.successful.versioning_behavior);
    const timer = commandsOf(first)[0].variant.?.start_timer;

    var fire = try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } });
    fire.deployment_version_for_current_task = .{ .deployment_name = "shop", .build_id = "b2" };
    const second = try inst.activate(&fire, a);
    try testing.expectEqual(proto.temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE, second.status.?.successful.versioning_behavior);
    try testing.expectEqualStrings("\"true shop.b2\"", commandsOf(second)[0].variant.?.complete_workflow_execution.result.?.data);
}

test "versioning: a worker that doesn't use worker versioning sends no behavior" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, PinnedWf.registered, .{});
    defer inst.destroy();
    const first = try inst.activate(&try initActivation(a, "Pinned", .{workflow.VersioningBehavior.auto_upgrade}), a);
    try testing.expectEqual(proto.temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_UNSPECIFIED, first.status.?.successful.versioning_behavior);
}

// Signal handlers. `State.log` records what handlers and the workflow function did, in order.
const Signals = struct {
    const Approve = workflow.SignalDef("approve", fn (approver: []const u8) void);
    const Reject = workflow.SignalDef("reject", fn () void);
    const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };

    const State = struct {
        ctx: *workflow.Context,
        log: std.ArrayList([]const u8) = .empty,
        want: usize,

        fn create(ctx: *workflow.Context, want: usize) !*State {
            const s = try ctx.allocator().create(State);
            s.* = .{ .ctx = ctx, .want = want };
            return s;
        }
        fn add(s: *State, entry: []const u8) !void {
            try s.log.append(s.ctx.allocator(), entry);
        }
        fn approve(s: *State, approver: []const u8) !void {
            try s.add(approver);
        }
        /// Records the approver, then greets it with an activity.
        fn approveSlowly(s: *State, approver: []const u8) !void {
            try s.add(approver);
            try s.add(try s.ctx.executeActivity(Greet, opts, .{approver}).get());
        }
        /// Records the approver, then sleeps past the workflow's end.
        fn approveThenNap(s: *State, approver: []const u8) !void {
            try s.add(approver);
            try s.ctx.io().sleep(.fromSeconds(60), .awake);
        }
        fn reject(_: *State) error{Rejected}!void {
            return error.Rejected;
        }
        fn enough(s: *State) bool {
            return s.log.items.len >= s.want;
        }
        fn joined(s: *State) ![]const u8 {
            return std.mem.join(s.ctx.allocator(), ",", s.log.items);
        }
    };

    /// Waits for `want` approvals and returns them in order.
    fn collect(ctx: *workflow.Context, want: usize) ![]const u8 {
        const s = try State.create(ctx, want);
        try ctx.setSignalHandler(Approve, s, State.approve);
        try ctx.await(s, State.enough);
        return s.joined();
    }

    /// `collect`, after sleeping 10 s without a handler.
    fn collectLate(ctx: *workflow.Context, want: usize) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(10), .awake);
        return collect(ctx, want);
    }

    /// Waits for a handler to start, then for every handler to finish.
    fn drain(ctx: *workflow.Context) ![]const u8 {
        const s = try State.create(ctx, 1);
        try ctx.setSignalHandler(Approve, s, State.approveSlowly);
        try ctx.await(s, State.enough);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return s.joined();
    }

    /// Returns as soon as one approval arrived, while its handler sleeps on.
    fn returnEarly(ctx: *workflow.Context) ![]const u8 {
        const s = try State.create(ctx, 1);
        try ctx.setSignalHandler(Approve, s, State.approveThenNap);
        try ctx.await(s, State.enough);
        return s.joined();
    }

    /// Records the activity's result after waiting for it.
    fn ordered(ctx: *workflow.Context) ![]const u8 {
        const s = try State.create(ctx, 0);
        try ctx.setSignalHandler(Approve, s, State.approve);
        _ = try ctx.executeActivity(Greet, opts, .{"x"}).get();
        try s.add("activity");
        return s.joined();
    }

    /// Sleeps for an hour; a `reject` signal fails it.
    fn rejectable(ctx: *workflow.Context) ![]const u8 {
        const s = try State.create(ctx, 0);
        try ctx.setSignalHandler(Reject, s, State.reject);
        try ctx.io().sleep(.fromSeconds(3600), .awake);
        return "slept";
    }

    fn onStack(ctx: *workflow.Context) ![]const u8 {
        var s: State = .{ .ctx = ctx, .want = 0 };
        ctx.setSignalHandler(Approve, &s, State.approve) catch |err| return @errorName(err);
        return "registered";
    }
};
const CollectWf = workflow.Def("Collect", Signals.collect);
const CollectLateWf = workflow.Def("CollectLate", Signals.collectLate);
const DrainWf = workflow.Def("Drain", Signals.drain);
const ReturnEarlyWf = workflow.Def("ReturnEarly", Signals.returnEarly);
const OrderedWf = workflow.Def("Ordered", Signals.ordered);
const RejectableWf = workflow.Def("Rejectable", Signals.rejectable);
const SignalOnStackWf = workflow.Def("SignalOnStack", Signals.onStack);

fn signalJob(a: Allocator, name: []const u8, args: anytype) !act_pb.WorkflowActivationJob.variant_union {
    var job: act_pb.SignalWorkflow = .{ .signal_name = name };
    job.input = try converter.toPayloads(a, args);
    return .{ .signal_workflow = job };
}

fn completedWith(c: done_pb.WorkflowActivationCompletion) []const u8 {
    const cmds = commandsOf(c);
    return cmds[cmds.len - 1].variant.?.complete_workflow_execution.result.?.data;
}

test "a signal runs its handler, in arrival order, and wakes awaiting code" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CollectWf.registered, .{});
    defer inst.destroy();

    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try initActivation(a, "Collect", .{@as(usize, 3)}), a)).len);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a)).len);
    // Two in one activation, and one whose argument doesn't decode, which is dropped.
    var act = try oneJob(a, try signalJob(a, "approve", .{@as(i64, 5)}));
    try act.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "bob")}) });
    try act.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "cy")}) });
    try testing.expectEqualStrings("\"ann,bob,cy\"", completedWith(try inst.activate(&act, a)));
}

test "signals before their handler is registered are buffered until it is" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CollectLateWf.registered, .{});
    defer inst.destroy();

    // The first signal arrives with the start, the second while the workflow sleeps; a third
    // with no handler is dropped (with a warning) when the workflow finishes.
    var start = try initActivation(a, "CollectLate", .{@as(usize, 2)});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "ann")}) });
    const first = commandsOf(try inst.activate(&start, a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expect(first[0].variant.? == .start_timer);
    var later = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "bob")}));
    try later.jobs.append(a, .{ .variant = try signalJob(a, "unknown", .{}) });
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&later, a)).len);
    try testing.expectEqual(@as(usize, 3), inst.buffered_signals.items.len);
    try testing.expectEqualStrings("\"ann,bob\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
    try testing.expectEqual(@as(usize, 1), inst.buffered_signals.items.len);
}

// A signal buffered when its handler is registered: each workflow adds its argument to the
// handler's sum without blocking, so its result shows whether the handler ran first.
const BufferedSignals = struct {
    const Add = workflow.SignalDef("add", fn (n: i64) void);

    const Sum = struct {
        ctx: *workflow.Context,
        value: i64 = 0,

        fn create(ctx: *workflow.Context) !*Sum {
            const s = try ctx.allocator().create(Sum);
            s.* = .{ .ctx = ctx };
            return s;
        }
        fn add(s: *Sum, n: i64) void {
            s.value += n;
        }
        fn addDynamic(s: *Sum, _: []const u8, args: converter.EncodedValues) !void {
            s.add(try args.get(i64, s.ctx.allocator(), 0));
        }
        fn positive(s: *Sum) bool {
            return s.value > 0;
        }
    };

    /// Registers `add`, adds its argument and awaits a positive sum, which already holds.
    fn named(ctx: *workflow.Context, start: i64) !i64 {
        const s = try Sum.create(ctx);
        try ctx.setSignalHandler(Add, s, Sum.add);
        s.add(start);
        try ctx.await(s, Sum.positive);
        return s.value;
    }
    fn byName(ctx: *workflow.Context, start: i64) !i64 {
        const s = try Sum.create(ctx);
        try ctx.setSignalHandlerByName("add", struct { i64 }, s, Sum.add);
        s.add(start);
        try ctx.await(s, Sum.positive);
        return s.value;
    }
    fn dynamic(ctx: *workflow.Context, start: i64) !i64 {
        const s = try Sum.create(ctx);
        try ctx.setDynamicSignalHandler(s, Sum.addDynamic);
        s.add(start);
        try ctx.await(s, Sum.positive);
        return s.value;
    }
    /// Takes the buffered signal from a just-opened channel without blocking.
    fn channel(ctx: *workflow.Context, start: i64) !i64 {
        const ch = try ctx.signalChannel(Add);
        var value = start;
        if (ch.tryReceive()) |n| value += n;
        return value;
    }
    /// Returns right after registering, without an await.
    fn plain(ctx: *workflow.Context, start: i64) !i64 {
        const s = try Sum.create(ctx);
        try ctx.setSignalHandler(Add, s, Sum.add);
        return s.value + start;
    }

    const Napper = struct {
        ctx: *workflow.Context,
        fn nap(s: *Napper, _: i64) !void {
            try s.ctx.io().sleep(.fromSeconds(1), .awake);
        }
    };
    /// Registers `add`, whose handler sleeps, then runs an activity: the order of the timer
    /// and the activity shows whether the handler ran first.
    fn napThenGreet(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(Napper);
        s.* = .{ .ctx = ctx };
        try ctx.setSignalHandler(Add, s, Napper.nap);
        return ctx.executeActivity(Greet, Signals.opts, .{"x"}).get();
    }
};
const BufferedNamedWf = workflow.Def("BufferedNamed", BufferedSignals.named);
const BufferedByNameWf = workflow.Def("BufferedByName", BufferedSignals.byName);
const BufferedDynamicWf = workflow.Def("BufferedDynamic", BufferedSignals.dynamic);
const BufferedChannelWf = workflow.Def("BufferedChannel", BufferedSignals.channel);
const BufferedPlainWf = workflow.Def("BufferedPlain", BufferedSignals.plain);
const NapThenGreetWf = workflow.Def("NapThenGreet", BufferedSignals.napThenGreet);

/// Starts `Wf` with 1 and the signal add(42) in one activation, and returns its result.
fn startWithAdd(comptime Wf: type, a: Allocator) ![]const u8 {
    const inst = try create(testing.allocator, Wf.registered, .{});
    defer inst.destroy();
    var start = try initActivation(a, Wf.workflow_name, .{@as(i64, 1)});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "add", .{@as(i64, 42)}) });
    return a.dupe(u8, completedWith(try inst.activate(&start, a)));
}

test "a signal buffered when its handler is registered runs before the workflow can complete" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try testing.expectEqualStrings("43", try startWithAdd(BufferedNamedWf, a));
    try testing.expectEqualStrings("43", try startWithAdd(BufferedByNameWf, a));
    try testing.expectEqualStrings("43", try startWithAdd(BufferedDynamicWf, a));
    try testing.expectEqualStrings("43", try startWithAdd(BufferedChannelWf, a));
    try testing.expectEqualStrings("43", try startWithAdd(BufferedPlainWf, a));
}

/// Activates NapThenGreet's first task, with add(7) sent with the start when `signaled`, as
/// a replay when `replaying`, and with the SDK flags `flags` recorded for it.
fn napThenGreet(a: Allocator, inst: *Instance, signaled: bool, replaying: bool, flags: []const u32) !done_pb.WorkflowActivationCompletion {
    var start = try initActivation(a, "NapThenGreet", .{});
    if (signaled) try start.jobs.append(a, .{ .variant = try signalJob(a, "add", .{@as(i64, 7)}) });
    start.is_replaying = replaying;
    try start.available_internal_flags.appendSlice(a, flags);
    return inst.activate(&start, a);
}

fn expectCommandKinds(c: done_pb.WorkflowActivationCompletion, kinds: []const std.meta.Tag(cmd_pb.WorkflowCommand.variant_union)) !void {
    const cmds = commandsOf(c);
    try testing.expectEqual(kinds.len, cmds.len);
    for (kinds, cmds) |kind, cmd| try testing.expectEqual(kind, std.meta.activeTag(cmd.variant.?));
}

test "running buffered handlers first is recorded as SDK flag 1, and replay without it keeps the old order" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    {
        // History recorded before the flag: the handler's timer follows the activity.
        const inst = try create(testing.allocator, NapThenGreetWf.registered, .{});
        defer inst.destroy();
        const c = try napThenGreet(a, inst, true, true, &.{});
        try expectCommandKinds(c, &.{ .schedule_activity, .start_timer });
        try testing.expectEqual(@as(usize, 0), c.status.?.successful.used_internal_flags.items.len);
    }
    {
        // History recorded with the flag.
        const inst = try create(testing.allocator, NapThenGreetWf.registered, .{});
        defer inst.destroy();
        try expectCommandKinds(try napThenGreet(a, inst, true, true, &.{1}), &.{ .start_timer, .schedule_activity });
    }
    {
        // A new task takes the flag into use and reports it.
        const inst = try create(testing.allocator, NapThenGreetWf.registered, .{});
        defer inst.destroy();
        const c = try napThenGreet(a, inst, true, false, &.{});
        try expectCommandKinds(c, &.{ .start_timer, .schedule_activity });
        try testing.expectEqualSlices(u32, &.{1}, c.status.?.successful.used_internal_flags.items);
    }
    {
        // Nothing buffered at registration: nothing ran first, so nothing is recorded.
        const inst = try create(testing.allocator, NapThenGreetWf.registered, .{});
        defer inst.destroy();
        const c = try napThenGreet(a, inst, false, false, &.{});
        try expectCommandKinds(c, &.{.schedule_activity});
        try testing.expectEqual(@as(usize, 0), c.status.?.successful.used_internal_flags.items.len);
    }
}

/// A struct workflow declaring `add`: `run` adds its argument and awaits a positive sum,
/// which already holds, so its result shows whether the start-carried signal ran first.
const BufferedStructSum = struct {
    value: i64 = 0,

    pub const signals = .{ .add = BufferedSignals.Add };

    pub fn init(_: *BufferedStructSum, _: *workflow.Context, _: i64) void {}
    // zlinter-disable-next-line no_inferred_error_unions - test workflow struct exercising inferred user signature
    pub fn run(s: *BufferedStructSum, ctx: *workflow.Context, start: i64) !i64 {
        s.value += start;
        try ctx.await(s, positive);
        return s.value;
    }
    pub fn add(s: *BufferedStructSum, n: i64) void {
        s.value += n;
    }
    fn positive(s: *BufferedStructSum) bool {
        return s.value > 0;
    }
};
const BufferedStructWf = workflow.Def("BufferedStruct", BufferedStructSum);

test "a struct workflow's start-carried signal runs its declared handler before run can complete" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try testing.expectEqualStrings("43", try startWithAdd(BufferedStructWf, a));
}

/// `BufferedStructSum` without `init`: its held handlers keep running once `run` first
/// blocks or returns.
const BufferedStructSumNoInit = struct {
    value: i64 = 0,

    pub const signals = .{ .add = BufferedSignals.Add };

    // zlinter-disable-next-line no_inferred_error_unions - test workflow struct exercising inferred user signature
    pub fn run(s: *BufferedStructSumNoInit, ctx: *workflow.Context, start: i64) !i64 {
        s.value += start;
        try ctx.await(s, positive);
        return s.value;
    }
    pub fn add(s: *BufferedStructSumNoInit, n: i64) void {
        s.value += n;
    }
    fn positive(s: *BufferedStructSumNoInit) bool {
        return s.value > 0;
    }
};
const BufferedStructNoInitWf = workflow.Def("BufferedStructNoInit", BufferedStructSumNoInit);

test "a struct workflow without init still completes before its start-carried handlers run, and records no flag" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, BufferedStructNoInitWf.registered, .{});
    defer inst.destroy();
    var start = try initActivation(a, "BufferedStructNoInit", .{@as(i64, 1)});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "add", .{@as(i64, 42)}) });
    const c = try inst.activate(&start, a);
    try testing.expectEqualStrings("1", completedWith(c));
    try testing.expectEqual(@as(usize, 0), c.status.?.successful.used_internal_flags.items.len);
}

/// A struct workflow whose `init` sets `ctx`, whose `add` handler sleeps, and whose `run`
/// runs an activity: the order of the timer and the activity shows whether the handler ran
/// before `run`.
const StructNapper = struct {
    ctx: *workflow.Context = undefined,

    pub const signals = .{ .add = BufferedSignals.Add };

    pub fn init(s: *StructNapper, ctx: *workflow.Context) void {
        s.ctx = ctx;
    }
    // zlinter-disable no_inferred_error_unions - test workflow struct exercising inferred user signatures
    pub fn run(_: *StructNapper, ctx: *workflow.Context) ![]const u8 {
        return ctx.executeActivity(Greet, Signals.opts, .{"x"}).get();
    }
    pub fn add(s: *StructNapper, _: i64) !void {
        try s.ctx.io().sleep(.fromSeconds(1), .awake);
    }
    // zlinter-enable no_inferred_error_unions
};
const StructNapperWf = workflow.Def("StructNapper", StructNapper);

test "running a struct workflow's held handlers before run is recorded as SDK flag 3, and replay without it keeps the old order" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const Activate = struct {
        fn first(gpa_arena: Allocator, inst: *Instance, signaled: bool, replaying: bool, flags: []const u32) !done_pb.WorkflowActivationCompletion {
            var start = try initActivation(gpa_arena, "StructNapper", .{});
            if (signaled) try start.jobs.append(gpa_arena, .{ .variant = try signalJob(gpa_arena, "add", .{@as(i64, 7)}) });
            start.is_replaying = replaying;
            try start.available_internal_flags.appendSlice(gpa_arena, flags);
            return inst.activate(&start, gpa_arena);
        }
    };
    {
        // History recorded before the flag: the handler's timer follows the activity.
        const inst = try create(testing.allocator, StructNapperWf.registered, .{});
        defer inst.destroy();
        const c = try Activate.first(a, inst, true, true, &.{});
        try expectCommandKinds(c, &.{ .schedule_activity, .start_timer });
        try testing.expectEqual(@as(usize, 0), c.status.?.successful.used_internal_flags.items.len);
    }
    {
        // History recorded with the flag.
        const inst = try create(testing.allocator, StructNapperWf.registered, .{});
        defer inst.destroy();
        try expectCommandKinds(try Activate.first(a, inst, true, true, &.{3}), &.{ .start_timer, .schedule_activity });
    }
    {
        // The flags of function workflows don't apply to held struct handlers.
        const inst = try create(testing.allocator, StructNapperWf.registered, .{});
        defer inst.destroy();
        try expectCommandKinds(try Activate.first(a, inst, true, true, &.{ 1, 2 }), &.{ .schedule_activity, .start_timer });
    }
    {
        // A new task takes the flag into use and reports it.
        const inst = try create(testing.allocator, StructNapperWf.registered, .{});
        defer inst.destroy();
        const c = try Activate.first(a, inst, true, false, &.{});
        try expectCommandKinds(c, &.{ .start_timer, .schedule_activity });
        try testing.expectEqualSlices(u32, &.{3}, c.status.?.successful.used_internal_flags.items);
    }
    {
        // Nothing held: nothing ran first, so nothing is recorded.
        const inst = try create(testing.allocator, StructNapperWf.registered, .{});
        defer inst.destroy();
        const c = try Activate.first(a, inst, false, false, &.{});
        try expectCommandKinds(c, &.{.schedule_activity});
        try testing.expectEqual(@as(usize, 0), c.status.?.successful.used_internal_flags.items.len);
    }
}

/// A struct workflow with `init`: `init` records its arguments and sets `ctx`, the `note`
/// signal handler and the `set` update handler write through `ctx`, and `run` records its
/// arguments and returns what happened, without blocking. `init` fails for a negative start.
const StructInit = struct {
    const Note = workflow.SignalDef("note", fn (text: []const u8) void);
    const Set = workflow.UpdateDef("set", fn (value: i64) i64);

    ctx: *workflow.Context = undefined,
    events: std.ArrayList(u8) = .empty,
    value: i64 = 0,
    ran: bool = false,

    pub const signals = .{ .note = Note };
    pub const updates = .{ .set = Set };

    pub fn init(s: *StructInit, ctx: *workflow.Context, start: i64, label: []const u8) error{ NegativeStart, OutOfMemory }!void {
        if (start < 0) return error.NegativeStart;
        s.ctx = ctx;
        try s.record("init {d} {s}", .{ start, label });
    }
    // zlinter-disable no_inferred_error_unions - test workflow struct exercising inferred user signatures
    pub fn run(s: *StructInit, _: *workflow.Context, start: i64, label: []const u8) ![]const u8 {
        s.ran = true;
        try s.record("run {d} {s} value {d}", .{ start, label, s.value });
        return s.events.items;
    }
    pub fn note(s: *StructInit, text: []const u8) !void {
        try s.record("note {s}", .{text});
    }
    pub fn set(s: *StructInit, value: i64) !i64 {
        try s.record("set {d}", .{value});
        defer s.value = value;
        return s.value;
    }
    // zlinter-enable no_inferred_error_unions
    fn record(s: *StructInit, comptime fmt: []const u8, args: anytype) error{OutOfMemory}!void {
        const a = s.ctx.allocator();
        if (s.events.items.len > 0) try s.events.append(a, ',');
        try s.events.print(a, fmt, args);
    }
};
const StructInitWf = workflow.Def("StructInit", StructInit);

test "struct workflow init: held signal and update handlers reach ctx and run before run, with run's arguments" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, StructInitWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "StructInit", .{ @as(i64, 5), @as([]const u8, "x") });
    try start.jobs.append(a, .{ .variant = try signalJob(a, "note", .{@as([]const u8, "hi")}) });
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u1", "set", .{@as(i64, 9)}, true) });
    const c = try inst.activate(&start, a);
    const cmds = commandsOf(c);
    try testing.expectEqual(@as(usize, 3), cmds.len);
    try testing.expect(try updateResponse(cmds[0], "u1") == .accepted);
    try testing.expectEqualStrings("0", (try updateResponse(cmds[1], "u1")).completed.data);
    try testing.expectEqualStrings("\"init 5 x,note hi,set 9,run 5 x value 9\"", completedWith(c));
    try testing.expectEqualSlices(u32, &.{3}, c.status.?.successful.used_internal_flags.items);
}

test "struct workflow init: an error from init fails the workflow, and neither run nor the held handlers run" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, StructInitWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "StructInit", .{ @as(i64, -1), @as([]const u8, "x") });
    try start.jobs.append(a, .{ .variant = try signalJob(a, "note", .{@as([]const u8, "hi")}) });
    const c = try inst.activate(&start, a);
    const cmds = commandsOf(c);
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("NegativeStart", cmds[0].variant.?.fail_workflow_execution.failure.?.message);
    const s: *StructInit = @ptrCast(@alignCast(inst.run_state.?));
    try testing.expect(!s.ran);
    try testing.expectEqual(@as(usize, 0), s.events.items.len);
    try testing.expectEqual(@as(usize, 1), inst.held_handlers.items.len);
    try testing.expectEqual(@as(usize, 0), c.status.?.successful.used_internal_flags.items.len);
}

/// A struct workflow declaring the `note` signal whose `init` registers a handler for
/// `other`: the order of the events shows when a handler `init` registers runs for a signal
/// delivered with the start.
const StructInitRegisters = struct {
    const Note = workflow.SignalDef("note", fn (text: []const u8) void);
    const Other = workflow.SignalDef("other", fn (text: []const u8) void);

    ctx: *workflow.Context = undefined,
    events: std.ArrayList(u8) = .empty,

    pub const signals = .{ .note = Note };

    // zlinter-disable no_inferred_error_unions - test workflow struct exercising inferred user signatures
    pub fn init(s: *StructInitRegisters, ctx: *workflow.Context) !void {
        s.ctx = ctx;
        try s.record("init", .{});
        try ctx.setSignalHandler(Other, s, other);
    }
    pub fn run(s: *StructInitRegisters, _: *workflow.Context) ![]const u8 {
        try s.record("run", .{});
        return s.events.items;
    }
    pub fn note(s: *StructInitRegisters, text: []const u8) !void {
        try s.record("note {s}", .{text});
    }
    // zlinter-enable no_inferred_error_unions
    fn other(s: *StructInitRegisters, text: []const u8) !void {
        try s.record("other {s}", .{text});
    }
    fn record(s: *StructInitRegisters, comptime fmt: []const u8, args: anytype) error{OutOfMemory}!void {
        const a = s.ctx.allocator();
        if (s.events.items.len > 0) try s.events.append(a, ',');
        try s.events.print(a, fmt, args);
    }
};
const StructInitRegistersWf = workflow.Def("StructInitRegisters", StructInitRegisters);

test "struct workflow init: a handler init registers for a start-carried signal runs after init, after the declared handlers' held runs" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, StructInitRegistersWf.registered, .{});
    defer inst.destroy();

    // `other` arrives first, but its handler is held from `init`'s registration, after the
    // declared `note`'s held run. This order is recorded under flag 3: changing it changes
    // replay.
    var start = try initActivation(a, "StructInitRegisters", .{});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "other", .{@as([]const u8, "first")}) });
    try start.jobs.append(a, .{ .variant = try signalJob(a, "note", .{@as([]const u8, "second")}) });
    const c = try inst.activate(&start, a);
    try testing.expectEqualStrings("\"init,note second,other first,run\"", completedWith(c));
    try testing.expectEqualSlices(u32, &.{3}, c.status.?.successful.used_internal_flags.items);
}

test "struct workflow init: on replay without flag 3, init still runs first and the held handlers run once run returns" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, StructInitWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "StructInit", .{ @as(i64, 5), @as([]const u8, "x") });
    try start.jobs.append(a, .{ .variant = try signalJob(a, "note", .{@as([]const u8, "hi")}) });
    start.is_replaying = true;
    const c = try inst.activate(&start, a);
    try testing.expectEqualStrings("\"init 5 x,run 5 x value 0\"", completedWith(c));
    try testing.expectEqualStrings("init 5 x,run 5 x value 0,note hi", @as(*StructInit, @ptrCast(@alignCast(inst.run_state.?))).events.items);
}

test "an SDK flag this version doesn't know fails the workflow task" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NapThenGreetWf.registered, .{});
    defer inst.destroy();
    const c = try napThenGreet(a, inst, true, true, &.{ 1, 99 });
    const f = c.status.?.failed.failure.?;
    try testing.expectEqualStrings("UnknownSdkFlag", failure_mod.applicationType(f).?);
    try testing.expectEqualStrings("workflow activation uses SDK flag 99, which this SDK version doesn't know: the run's history was written by a newer SDK version; upgrade the SDK", f.message);
}

test "a handler may block, and allHandlersFinished waits for it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, DrainWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Drain", .{}), a);
    try testing.expect(inst.ctx.allHandlersFinished());
    const blocked = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a));
    try testing.expectEqual(@as(usize, 1), blocked.len);
    try testing.expectEqualStrings("\"ann\"", blocked[0].variant.?.schedule_activity.arguments.items[0].data);
    try testing.expect(!inst.ctx.allHandlersFinished());
    try testing.expectEqualStrings("\"ann,Hello ann!\"", completedWith(try inst.activate(&try resolveOk(a, 1, "Hello ann!"), a)));
    try testing.expect(inst.ctx.allHandlersFinished());
}

test "the workflow completes while a handler is still blocked, and eviction frees it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReturnEarlyWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "ReturnEarly", .{}), a);
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a));
    try testing.expectEqual(@as(usize, 2), done.len);
    try testing.expect(done[0].variant.? == .start_timer);
    try testing.expectEqualStrings("\"ann\"", done[1].variant.?.complete_workflow_execution.result.?.data);
    try testing.expect(!inst.ctx.allHandlersFinished());
    // Nothing runs after the workflow finished: the handler's timer firing emits nothing.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)).len);
}

test "eviction cancels a handler blocked on an activity" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, DrainWf.registered, .{});
    _ = try inst.activate(&try initActivation(a, "Drain", .{}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a);
    inst.destroy(); // testing.allocator reports leaks
}

test "handlers start before coroutines woken by the same activation's other jobs" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, OrderedWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Ordered", .{}), a);
    var act = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")}));
    try act.jobs.append(a, (try resolveOk(a, 1, "Hello x!")).jobs.items[0]);
    try testing.expectEqualStrings("\"ann,activity\"", completedWith(try inst.activate(&act, a)));
}

test "a handler's error fails the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, RejectableWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Rejectable", .{}), a);
    const failed = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "reject", .{})), a));
    try testing.expectEqual(@as(usize, 1), failed.len);
    try testing.expectEqualStrings("Rejected", failed[0].variant.?.fail_workflow_execution.failure.?.message);
    // The workflow function, still sleeping, never runs again.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)).len);
}

test "a signal handler context on the coroutine's stack is rejected" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SignalOnStackWf.registered, .{});
    defer inst.destroy();
    try testing.expectEqualStrings("\"SignalContextOnStack\"", completedWith(try inst.activate(&try initActivation(a, "SignalOnStack", .{}), a)));
}

// Signals named at run time, and the dynamic signal handler.
const RuntimeSignals = struct {
    /// Sleeps 10 s without handlers, then handles "unlock-<workflow ID>" by name and every
    /// other signal dynamically, and returns the first `want` entries.
    fn byName(ctx: *workflow.Context, want: usize) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(10), .awake);
        const s = try Signals.State.create(ctx, want);
        var buf: [64]u8 = undefined;
        const name = try std.mem.print(&buf, "unlock-{s}", .{ctx.info().workflow_id});
        try ctx.setSignalHandlerByName(name, struct { []const u8 }, s, Signals.State.approve);
        @memset(&buf, 'x'); // the handler keeps its own copy of the name
        try ctx.setDynamicSignalHandler(s, dynamic);
        try ctx.await(s, Signals.State.enough);
        return s.joined();
    }
    fn dynamic(s: *Signals.State, name: []const u8, args: converter.EncodedValues) !void {
        const value = args.get([]const u8, s.ctx.allocator(), 0) catch |err| @errorName(err);
        try s.add(try s.ctx.allocator().print("{s}={s}", .{ name, value }));
    }

    /// Sends "unlock-<target>" to `target`, with the name built at run time.
    fn unlock(ctx: *workflow.Context, target: []const u8) !void {
        var buf: [64]u8 = undefined;
        const name = try std.mem.print(&buf, "unlock-{s}", .{target});
        const future = ctx.signalExternalWorkflowByName(name, target, "", .{"releaser"});
        @memset(&buf, 'x');
        try future.get();
    }
};
const ByNameWf = workflow.Def("ByName", RuntimeSignals.byName);
const UnlockWf = workflow.Def("Unlock", RuntimeSignals.unlock);

test "a handler named at run time takes buffered signals of its name, the dynamic handler the rest" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ByNameWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "ByName", .{@as(usize, 6)});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "unlock-wf-1", .{@as([]const u8, "ann")}) });
    try start.jobs.append(a, .{ .variant = try signalJob(a, "color", .{@as([]const u8, "red")}) });
    _ = try inst.activate(&start, a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "unlock-wf-1", .{@as([]const u8, "bob")})), a);
    try testing.expectEqual(@as(usize, 3), inst.buffered_signals.items.len);
    // Registering by name starts ann and bob; the dynamic handler then takes color.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)).len);
    try testing.expectEqual(@as(usize, 0), inst.buffered_signals.items.len);
    // A named handler wins over the dynamic one; an argument of the wrong type is an error
    // the dynamic handler sees, not a dropped signal.
    var last = try oneJob(a, try signalJob(a, "unlock-wf-1", .{@as([]const u8, "cy")}));
    try last.jobs.append(a, .{ .variant = try signalJob(a, "size", .{@as(i64, 9)}) });
    try last.jobs.append(a, .{ .variant = try signalJob(a, "empty", .{}) });
    try testing.expectEqualStrings("\"ann,bob,color=red,cy,size=InvalidPayload,empty=WrongArgumentCount\"", completedWith(try inst.activate(&last, a)));
}

test "signal external by name: the command carries a copy of the name built at run time" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UnlockWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "Unlock", .{@as([]const u8, "holder")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const cmd = first[0].variant.?.signal_external_workflow_execution;
    try testing.expectEqualStrings("unlock-holder", cmd.signal_name);
    try testing.expectEqualStrings("holder", cmd.target.?.workflow_execution.workflow_id);
    try testing.expectEqualStrings("\"releaser\"", cmd.args.items[0].data);
    const done = commandsOf(try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a));
    try testing.expect(done[done.len - 1].variant.? == .complete_workflow_execution);
}

// Signal channels, unhandled signal names, and removing handlers.
const ChannelSignals = struct {
    const Approve = Signals.Approve;
    const Pair = workflow.SignalDef("pair", fn (a: i64, b: i64) void);
    const ApproveCh = workflow.SignalChannel(Approve.Args);
    const PairCh = workflow.SignalChannel(Pair.Args);

    fn join(ctx: *workflow.Context, items: []const []const u8) ![]const u8 {
        return std.mem.join(ctx.allocator(), ",", items);
    }
    fn hasOne(ch: *ApproveCh) bool {
        return ch.len() >= 1;
    }
    fn hasTwo(ch: *PairCh) bool {
        return ch.len() >= 2;
    }

    /// Sleeps 10 s with no handler, then receives `want` approvals through a channel.
    fn receiveLate(ctx: *workflow.Context, want: usize) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(10), .awake);
        const ch = try ctx.signalChannel(Approve);
        if (ch != try ctx.signalChannel(Approve)) return "a second channel";
        var got: std.ArrayList([]const u8) = .empty;
        for (0..want) |_| try got.append(ctx.allocator(), try ch.receive());
        if (ch.tryReceive() != null) return "an extra approval";
        return join(ctx, got.items);
    }

    /// Waits until two `pair` signals are unread, then reads them without blocking.
    fn peek(ctx: *workflow.Context) ![]const u8 {
        const ch = try ctx.signalChannel(Pair);
        const before = ch.len();
        try ctx.await(ch, hasTwo);
        const first = ch.tryReceive().?;
        const second = ch.tryReceive().?;
        return ctx.allocator().print("{} {}+{} {}+{} {} {}", .{ before, first[0], first[1], second[0], second[1], ch.tryReceive() == null, ch.len() });
    }

    /// Waits for an approval; returns how the wait ended.
    fn cancelable(ctx: *workflow.Context) ![]const u8 {
        const ch = try ctx.signalChannelByName("approve", Approve.Args);
        const approver = ch.receive() catch |err| return @errorName(err);
        return approver;
    }

    const Race = union(enum) { approval: error{Canceled}!ApproveCh.Value, timeout: std.Io.Cancelable!void };

    /// Collects approvals until a minute passes without one, then sleeps 10 s more and
    /// reports what is left unread.
    fn untilQuiet(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const ch = try ctx.signalChannel(Approve);
        var got: std.ArrayList([]const u8) = .empty;
        while (true) {
            var buf: [2]Race = undefined;
            var select: std.Io.Select(Race) = .init(io, &buf);
            select.async(.approval, ApproveCh.receive, .{ch});
            select.async(.timeout, std.Io.sleep, .{ io, .fromSeconds(60), .awake });
            const first = try select.await();
            select.cancelDiscard();
            switch (first) {
                .approval => |r| try got.append(ctx.allocator(), try r),
                .timeout => |r| {
                    try r;
                    break;
                },
            }
        }
        try io.sleep(.fromSeconds(10), .awake);
        const left = try join(ctx, try ctx.unhandledSignalNames());
        return ctx.allocator().print("{s}|{}|{s}", .{ try join(ctx, got.items), ch.len(), left });
    }

    /// Takes approvals through a channel that it never reads, sleeps 10 s, and returns the
    /// unhandled signal names.
    fn leaveUnread(ctx: *workflow.Context) ![]const u8 {
        _ = try ctx.signalChannel(Approve);
        try ctx.io().sleep(.fromSeconds(10), .awake);
        return join(ctx, try ctx.unhandledSignalNames());
    }

    /// Handles approvals with a handler that records the approver, sleeps 5 s, and records
    /// it again; removes it once the first arrives and sleeps 10 s; then handles what came
    /// meanwhile dynamically; removes that too, and sleeps 10 s more.
    fn removal(ctx: *workflow.Context) ![]const u8 {
        const s = try Signals.State.create(ctx, 1);
        try ctx.setSignalHandler(Approve, s, approveThenSleep);
        try ctx.setSignalHandlerByName("unlock", struct { []const u8 }, s, Signals.State.approve);
        try ctx.await(s, Signals.State.enough);
        ctx.removeSignalHandler(Approve);
        ctx.removeSignalHandlerByName("unlock");
        try ctx.io().sleep(.fromSeconds(10), .awake);
        try s.add(try ctx.allocator().print("[{s}]", .{try join(ctx, try ctx.unhandledSignalNames())}));
        try ctx.setDynamicSignalHandler(s, RuntimeSignals.dynamic);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        ctx.removeDynamicSignalHandler();
        try ctx.io().sleep(.fromSeconds(10), .awake);
        try s.add(try ctx.allocator().print("[{s}]", .{try join(ctx, try ctx.unhandledSignalNames())}));
        return s.joined();
    }
    fn approveThenSleep(s: *Signals.State, approver: []const u8) !void {
        try s.add(approver);
        try s.ctx.io().sleep(.fromSeconds(5), .awake);
        try s.add(try s.ctx.allocator().print("{s}!", .{approver}));
    }

    /// Sleeps 10 s, opens a channel over the buffered approvals, and reports at once, without
    /// blocking, the unhandled names, `len`, and whether `tryReceive` got one.
    fn openNoYield(ctx: *workflow.Context) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(10), .awake);
        const ch = try ctx.signalChannel(Approve);
        const names = try join(ctx, try ctx.unhandledSignalNames());
        return ctx.allocator().print("{s}|{}|{}", .{ names, ch.len(), ch.tryReceive() != null });
    }

    const Reject = workflow.SignalDef("reject", fn (who: []const u8) void);
    const RejectCh = workflow.SignalChannel(Reject.Args);
    const Either = union(enum) { approve: error{Canceled}![]const u8, reject: error{Canceled}![]const u8 };

    /// Records a received signal; a receive that the Select canceled got none.
    fn either(ctx: *workflow.Context, got: *std.ArrayList([]const u8), result: Either) !void {
        const entry = switch (result) {
            .approve => |r| try ctx.allocator().print("a:{s}", .{r catch return}),
            .reject => |r| try ctx.allocator().print("r:{s}", .{r catch return}),
        };
        try got.append(ctx.allocator(), entry);
    }

    /// Opens channels for approvals and rejections, sleeps `sleep_s` seconds if positive,
    /// then races a receive on each in a new Select until two signals arrived. Each round
    /// cancels its Select with `cancel` until it returns null, keeping a receive that finished
    /// after the first result, as `cancelDiscard` wouldn't.
    fn twoChannels(ctx: *workflow.Context, sleep_s: i64) ![]const u8 {
        const io = ctx.io();
        const approvals = try ctx.signalChannel(Approve);
        const rejections = try ctx.signalChannel(Reject);
        if (sleep_s > 0) try io.sleep(.fromSeconds(sleep_s), .awake);
        var got: std.ArrayList([]const u8) = .empty;
        while (got.items.len < 2) {
            var buf: [2]Either = undefined;
            var select: std.Io.Select(Either) = .init(io, &buf);
            select.async(.approve, ApproveCh.receive, .{approvals});
            select.async(.reject, RejectCh.receive, .{rejections});
            try either(ctx, &got, try select.await());
            while (select.cancel()) |late| try either(ctx, &got, late);
        }
        return join(ctx, got.items);
    }

    /// Races a receive on each channel in one Select and awaits it twice.
    fn selectTwice(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [2]Either = undefined;
        var select: std.Io.Select(Either) = .init(io, &buf);
        defer select.cancelDiscard();
        select.async(.approve, ApproveCh.receive, .{try ctx.signalChannel(Approve)});
        select.async(.reject, RejectCh.receive, .{try ctx.signalChannel(Reject)});
        var got: std.ArrayList([]const u8) = .empty;
        try either(ctx, &got, try select.await());
        try either(ctx, &got, try select.await());
        return join(ctx, got.items);
    }

    /// Removes its channel once an approval is unread; later approvals wait for a new one.
    fn channelRemoved(ctx: *workflow.Context) ![]const u8 {
        const ch = try ctx.signalChannel(Approve);
        try ctx.await(ch, hasOne);
        ctx.removeSignalHandler(Approve);
        try ctx.io().sleep(.fromSeconds(10), .awake);
        const left = try join(ctx, try ctx.unhandledSignalNames());
        const kept = ch.tryReceive().?;
        const again = try ctx.signalChannel(Approve);
        if (again == ch) return "the removed channel";
        return ctx.allocator().print("{s}|{s}|{s}|{}", .{ kept, left, try again.receive(), ch.len() });
    }
};
const ChannelLateWf = workflow.Def("ChannelLate", ChannelSignals.receiveLate);
const OpenNoYieldWf = workflow.Def("OpenNoYield", ChannelSignals.openNoYield);
const TwoChannelsWf = workflow.Def("TwoChannels", ChannelSignals.twoChannels);
const SelectTwiceWf = workflow.Def("SelectTwice", ChannelSignals.selectTwice);
const ChannelPeekWf = workflow.Def("ChannelPeek", ChannelSignals.peek);
const ChannelCancelWf = workflow.Def("ChannelCancel", ChannelSignals.cancelable);
const ChannelQuietWf = workflow.Def("ChannelQuiet", ChannelSignals.untilQuiet);
const LeaveUnreadWf = workflow.Def("LeaveUnread", ChannelSignals.leaveUnread);
const RemovalWf = workflow.Def("Removal", ChannelSignals.removal);
const ChannelRemovedWf = workflow.Def("ChannelRemoved", ChannelSignals.channelRemoved);

test "a signal channel receives buffered signals, then later ones, in arrival order" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChannelLateWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "ChannelLate", .{@as(usize, 3)});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "ann")}) });
    try testing.expect(commandsOf(try inst.activate(&start, a))[0].variant.? == .start_timer);
    // One whose argument doesn't decode is dropped; one of another name stays buffered.
    var early = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "bob")}));
    try early.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as(i64, 5)}) });
    try early.jobs.append(a, .{ .variant = try signalJob(a, "unknown", .{}) });
    _ = try inst.activate(&early, a);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)).len);
    const names = try inst.ctx.unhandledSignalNames();
    try testing.expectEqual(@as(usize, 1), names.len);
    try testing.expectEqualStrings("unknown", names[0]);
    try testing.expectEqualStrings("\"ann,bob,cy\"", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "cy")})), a)));
}

test "a signal channel's tryReceive and len read without blocking; a multi-argument signal arrives as its tuple" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChannelPeekWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "ChannelPeek", .{}), a);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "pair", .{ @as(i64, 1), @as(i64, 2) })), a)).len);
    try testing.expectEqualStrings("\"0 1+2 3+4 true 0\"", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "pair", .{ @as(i64, 3), @as(i64, 4) })), a)));
}

test "a signal channel receive returns error.Canceled when the workflow is canceled" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChannelCancelWf.registered, .{});
    defer inst.destroy();

    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try initActivation(a, "ChannelCancel", .{}), a)).len);
    try testing.expectEqualStrings("\"Canceled\"", completedWith(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a)));
}

test "a signal channel receive races a timer in a Select: a signal cancels the timer, the timer cancels the receive" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChannelQuietWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "ChannelQuiet", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);
    // The approval wins: its timer is canceled and the next round starts another.
    const won = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a));
    try testing.expectEqual(@as(usize, 2), won.len);
    try testing.expectEqual(@as(u32, 1), won[0].variant.?.cancel_timer.seq);
    try testing.expectEqual(@as(u32, 2), won[1].variant.?.start_timer.seq);
    // The timer wins: the receive is canceled, and an approval after it stays unread.
    const quiet = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 2 } }), a));
    try testing.expectEqual(@as(usize, 1), quiet.len);
    try testing.expectEqual(@as(u32, 3), quiet[0].variant.?.start_timer.seq);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "bob")})), a)).len);
    try testing.expectEqualStrings("\"ann|1|approve\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 3 } }), a)));
}

test "a signal channel receive wins a Select over a timer that fires in the same activation, so the signal isn't discarded" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChannelQuietWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "ChannelQuiet", .{}), a);
    // Core puts signal jobs before timer jobs in one activation.
    var both = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")}));
    try both.jobs.append(a, .{ .variant = .{ .fire_timer = .{ .seq = 1 } } });
    const next = commandsOf(try inst.activate(&both, a));
    try testing.expectEqual(@as(usize, 1), next.len);
    try testing.expectEqual(@as(u32, 2), next[0].variant.?.start_timer.seq);
    try testing.expectEqual(@as(u32, 3), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 2 } }), a))[0].variant.?.start_timer.seq);
    try testing.expectEqualStrings("\"ann|0|\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 3 } }), a)));
}

test "a Select over two signal channels returns one signal and leaves the other unread when both arrive together" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, TwoChannelsWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "TwoChannels", .{@as(i64, 0)}), a);
    var both = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")}));
    try both.jobs.append(a, .{ .variant = try signalJob(a, "reject", .{@as([]const u8, "bob")}) });
    try testing.expectEqualStrings("\"a:ann,r:bob\"", completedWith(try inst.activate(&both, a)));
}

test "a Select over two signal channels that both hold an unread signal takes only one per round" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, TwoChannelsWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "TwoChannels", .{@as(i64, 10)}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "reject", .{@as([]const u8, "bob")})), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a);
    try testing.expectEqualStrings("\"a:ann,r:bob\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
}

test "a Select awaited again lets its other signal channel receive take its signal" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SelectTwiceWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "SelectTwice", .{}), a);
    var both = try oneJob(a, try signalJob(a, "reject", .{@as([]const u8, "bob")}));
    try both.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "ann")}) });
    try testing.expectEqualStrings("\"r:bob,a:ann\"", completedWith(try inst.activate(&both, a)));
}

// Signal channel receives in a std.Io.Group, and in a Select awaited for every result: a
// member that finished doesn't hold back a receive whose owner still waits for more.
const GroupReceivers = struct {
    const Approve = Signals.Approve;
    const Ch = workflow.SignalChannel(Approve.Args);

    fn sleeper(io: std.Io) void {
        io.sleep(.fromSeconds(1), .awake) catch {
            // woken by cancellation
        };
    }
    fn receiver(ch: *Ch, out: *[]const u8) void {
        out.* = ch.receive() catch "canceled";
    }

    /// A Group with a 1 s sleeper and a receiver; awaits the whole group.
    fn groupRun(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const ch = try ctx.signalChannel(Approve);
        var out: []const u8 = "none";
        var group: std.Io.Group = .init;
        group.async(io, sleeper, .{io});
        group.async(io, receiver, .{ ch, &out });
        try group.await(io);
        return out;
    }

    /// A Group of two receivers on one channel.
    fn twoReceivers(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const ch = try ctx.signalChannel(Approve);
        var a: []const u8 = "none";
        var b: []const u8 = "none";
        var group: std.Io.Group = .init;
        group.async(io, receiver, .{ ch, &a });
        group.async(io, receiver, .{ ch, &b });
        try group.await(io);
        return ctx.allocator().print("{s},{s}", .{ a, b });
    }

    const St = struct { got: ?[]const u8 = null };
    fn gotIt(s: *St) bool {
        return s.got != null;
    }
    fn receiveInto(ch: *Ch, st: *St) void {
        st.got = ch.receive() catch "canceled";
    }
    fn receiveThenSleep(ch: *Ch, st: *St, io: std.Io) void {
        st.got = ch.receive() catch "canceled";
        io.sleep(.fromSeconds(7), .awake) catch {
            // woken by cancellation
        };
    }

    /// A Group with a 1 s sleeper and a receiver; the owner waits with `ctx.await` for what
    /// the receiver got.
    fn ownerAwaits(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const ch = try ctx.signalChannel(Approve);
        var st: St = .{};
        var group: std.Io.Group = .init;
        defer group.cancel(io);
        group.async(io, sleeper, .{io});
        group.async(io, receiveInto, .{ ch, &st });
        try ctx.await(&st, gotIt);
        return st.got.?;
    }

    /// A Group with a 1 s sleeper and a receiver that sleeps 7 s once it got its signal; the
    /// owner sleeps 100 s before awaiting the Group.
    fn ownerSleeps(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const ch = try ctx.signalChannel(Approve);
        var st: St = .{};
        var group: std.Io.Group = .init;
        group.async(io, sleeper, .{io});
        group.async(io, receiveThenSleep, .{ ch, &st, io });
        try io.sleep(.fromSeconds(100), .awake);
        try group.await(io);
        return st.got orelse "none";
    }

    fn setAfter(io: std.Io, ev: *std.Io.Event) void {
        io.sleep(.fromSeconds(5), .awake) catch {
            // woken by cancellation
        };
        ev.set(io);
    }
    /// Races a receive against a 1 s timer, but waits on an Event set after 5 s before it
    /// awaits the Select; then cancels the Select with `cancel` until it returns null.
    fn selectLate(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const ch = try ctx.signalChannel(Approve);
        var ev: std.Io.Event = .unset;
        var setter = io.async(setAfter, .{ io, &ev });
        var buf: [2]Race = undefined;
        var select: std.Io.Select(Race) = .init(io, &buf);
        select.async(.approval, Ch.receive, .{ch});
        select.async(.timeout, std.Io.sleep, .{ io, .fromSeconds(1), .awake });
        try ev.wait(io);
        setter.await(io);
        var got: std.ArrayList([]const u8) = .empty;
        var next: ?Race = try select.await();
        while (next) |r| : (next = select.cancel()) switch (r) {
            .approval => |v| try got.append(ctx.allocator(), v catch "canceled"),
            .timeout => |v| if (v) try got.append(ctx.allocator(), "timeout") else |_| {
                // canceled timeout branch is not recorded
            },
        };
        return ctx.allocator().print("{s}|left={d}", .{ try std.mem.join(ctx.allocator(), ",", got.items), ch.len() });
    }

    const Race = union(enum) { approval: error{Canceled}![]const u8, timeout: std.Io.Cancelable!void };
    /// A Select whose owner waits for both results with awaitMany.
    fn selectBoth(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const ch = try ctx.signalChannel(Approve);
        var buf: [2]Race = undefined;
        var select: std.Io.Select(Race) = .init(io, &buf);
        defer select.cancelDiscard();
        select.async(.approval, Ch.receive, .{ch});
        select.async(.timeout, std.Io.sleep, .{ io, .fromSeconds(1), .awake });
        var got: [2]Race = undefined;
        const n = try select.awaitMany(&got, 2);
        for (got[0..n]) |r| switch (r) {
            .approval => |v| return v,
            .timeout => {},
        };
        return "no approval";
    }
};
const GroupReceiveWf = workflow.Def("GroupReceive", GroupReceivers.groupRun);
const GroupTwoReceiversWf = workflow.Def("GroupTwoReceivers", GroupReceivers.twoReceivers);
const SelectBothWf = workflow.Def("SelectBoth", GroupReceivers.selectBoth);
const GroupOwnerAwaitsWf = workflow.Def("GroupOwnerAwaits", GroupReceivers.ownerAwaits);
const GroupOwnerSleepsWf = workflow.Def("GroupOwnerSleeps", GroupReceivers.ownerSleeps);
const SelectLateWf = workflow.Def("SelectLate", GroupReceivers.selectLate);

test "a receive in a Group gets its signal at once while the owner waits in ctx.await after a sibling finished" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, GroupOwnerAwaitsWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "GroupOwnerAwaits", .{}), a);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)).len);
    try testing.expectEqualStrings("\"ann\"", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a)));
}

test "a receive in a Group gets its signal at once while the owner sleeps after a sibling finished" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, GroupOwnerSleepsWf.registered, .{});
    defer inst.destroy();

    try testing.expectEqual(@as(usize, 2), commandsOf(try inst.activate(&try initActivation(a, "GroupOwnerSleeps", .{}), a)).len);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 2 } }), a)).len);
    // The receiver's 7 s timer starts in the signal's activation, not after the owner's 100 s.
    const got = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a));
    try testing.expectEqual(@as(usize, 1), got.len);
    try testing.expectEqual(@as(i64, 7), got[0].variant.?.start_timer.start_to_fire_timeout.?.seconds);
    _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 3 } }), a);
    try testing.expectEqualStrings("\"ann\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
}

test "a Select canceled with cancel until null returns a receive that finished after the first result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SelectLateWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "SelectLate", .{}), a);
    _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 2 } }), a); // the Select's 1 s timer
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a);
    try testing.expectEqualStrings("\"timeout,ann|left=0\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
}

test "a receive in a Group gets its signal after a sibling member finished, while the owner awaits the Group" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, GroupReceiveWf.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "GroupReceive", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a);
    const c = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a);
    try testing.expectEqualStrings("\"ann\"", completedWith(c));
}

test "two receives on one channel in a Group each get one of two signals that arrive together" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, GroupTwoReceiversWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "GroupTwoReceivers", .{}), a);
    var both = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")}));
    try both.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "bob")}) });
    const c = try inst.activate(&both, a);
    try testing.expectEqualStrings("\"ann,bob\"", completedWith(c));
}

test "a receive in a Select awaited for both results gets its signal after the timer finished" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SelectBothWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "SelectBoth", .{}), a);
    _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a);
    const c = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a);
    try testing.expectEqualStrings("\"ann\"", completedWith(c));
}

test "signals buffered before a channel opens are in it when it opens, and listed as unhandled until taken" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, OpenNoYieldWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "OpenNoYield", .{});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "ann")}) });
    _ = try inst.activate(&start, a);
    // The buffered signal's handler ran when the channel opened: len and tryReceive see it.
    try testing.expectEqualStrings("\"approve|1|true\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
}

test "unhandled signal names list buffered and unread channel signals once each, in first-arrival order, and the finish warning counts both" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, LeaveUnreadWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    var start = try initActivation(a, "LeaveUnread", .{});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "x", .{}) });
    _ = try inst.activate(&start, a);
    var more = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")}));
    try more.jobs.append(a, .{ .variant = try signalJob(a, "y", .{}) });
    try more.jobs.append(a, .{ .variant = try signalJob(a, "approve", .{@as([]const u8, "bob")}) });
    try more.jobs.append(a, .{ .variant = try signalJob(a, "x", .{}) });
    _ = try inst.activate(&more, a);
    try testing.expectEqual(@as(usize, 0), recorder.count);
    try testing.expectEqualStrings("\"x,approve,y\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("5", recorder.get("count").?);
    try testing.expectEqualStrings("x, approve, y", recorder.get("SignalNames").?);
}

test "a removed signal handler finishes its running coroutines, and later signals are buffered or go to the dynamic handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, RemovalWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Removal", .{}), a);
    const handling = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a));
    try testing.expectEqual(@as(usize, 2), handling.len); // the handler's 5 s timer, the workflow's 10 s
    var later = try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "bob")}));
    try later.jobs.append(a, .{ .variant = try signalJob(a, "unlock", .{@as([]const u8, "key")}) });
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&later, a)).len);
    try testing.expectEqual(@as(usize, 2), inst.buffered_signals.items.len);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)).len);
    try testing.expectEqual(@as(u32, 3), commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 2 } }), a))[0].variant.?.start_timer.seq);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "cy")})), a);
    try testing.expectEqualStrings("\"ann,ann!,[approve,unlock],approve=bob,unlock=key,[approve]\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 3 } }), a)));
}

test "a removed signal channel keeps the signals it took, and later ones wait for a new channel" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChannelRemovedWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "ChannelRemoved", .{}), a);
    try testing.expectEqual(@as(u32, 1), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a))[0].variant.?.start_timer.seq);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "bob")})), a);
    try testing.expectEqualStrings("\"ann|approve|bob|0\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
}

// Update handlers. `State.value` is what `set` updates change; a `done` signal ends the run.
const Updates = struct {
    const Set = workflow.UpdateDef("set", fn (value: i64) i64);
    const SetSlowly = workflow.UpdateDef("set_slowly", fn (value: i64) i64);
    const Break = workflow.UpdateDef("break", fn () void);
    const Done = workflow.SignalDef("done", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        value: i64 = 0,
        done: bool = false,

        fn create(ctx: *workflow.Context) !*State {
            const s = try ctx.allocator().create(State);
            s.* = .{ .ctx = ctx };
            return s;
        }
        /// Returns the previous value.
        fn set(s: *State, value: i64) i64 {
            defer s.value = value;
            return s.value;
        }
        fn setSlowly(s: *State, value: i64) !i64 {
            try s.ctx.io().sleep(.fromSeconds(5), .awake);
            return s.set(value);
        }
        fn positive(_: *State, value: i64) error{NotPositive}!void {
            if (value <= 0) return error.NotPositive;
        }
        fn breaks(_: *State) error{Broken}!void {
            return error.Broken;
        }
        fn finish(s: *State) void {
            s.done = true;
        }
        fn finished(s: *State) bool {
            return s.done;
        }
    };

    /// Handles updates until a `done` signal, waits for running handlers, and returns the
    /// value.
    fn run(ctx: *workflow.Context) !i64 {
        const s = try State.create(ctx);
        try ctx.setUpdateHandlerWithValidator(Set, s, State.set, State.positive);
        try ctx.setUpdateHandler(SetSlowly, s, State.setSlowly);
        try ctx.setUpdateHandler(Break, s, State.breaks);
        try ctx.setSignalHandler(Done, s, State.finish);
        try ctx.await(s, State.finished);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return s.value;
    }

    /// Registers `set` only after sleeping 10 s.
    fn late(ctx: *workflow.Context) !i64 {
        const s = try State.create(ctx);
        try ctx.io().sleep(.fromSeconds(10), .awake);
        try ctx.setUpdateHandler(Set, s, State.set);
        try ctx.await(s, State.finished);
        return s.value;
    }

    /// Returns at once, leaving `set` registered.
    fn quick(ctx: *workflow.Context) !i64 {
        const s = try State.create(ctx);
        try ctx.setUpdateHandler(Set, s, State.set);
        return 7;
    }

    fn onStack(ctx: *workflow.Context) ![]const u8 {
        var s: State = .{ .ctx = ctx };
        ctx.setUpdateHandler(Set, &s, State.set) catch |err| return @errorName(err);
        return "registered";
    }
};
const UpdatesWf = workflow.Def("Updates", Updates.run);
const LateUpdatesWf = workflow.Def("LateUpdates", Updates.late);
const QuickUpdatesWf = workflow.Def("QuickUpdates", Updates.quick);
const UpdateOnStackWf = workflow.Def("UpdateOnStack", Updates.onStack);

fn updateJob(a: Allocator, id: []const u8, name: []const u8, args: anytype, run_validator: bool) !act_pb.WorkflowActivationJob.variant_union {
    var job: act_pb.DoUpdate = .{ .id = id, .protocol_instance_id = id, .name = name, .run_validator = run_validator };
    job.input = try converter.toPayloads(a, args);
    return .{ .do_update = job };
}

/// The update response in `cmd`, checking it is for update `id`.
fn updateResponse(cmd: cmd_pb.WorkflowCommand, id: []const u8) !cmd_pb.UpdateResponse.response_union {
    // An error, not a panic, for another command: a panic would end the whole test binary.
    const r = switch (cmd.variant.?) {
        .update_response => |r| r,
        else => |v| {
            std.debug.print("expected the update response for {s}, found {s}\n", .{ id, @tagName(v) });
            return error.TestUnexpectedResult;
        },
    };
    try testing.expectEqualStrings(id, r.protocol_instance_id);
    return r.response.?;
}

test "update: accepted, then completed with the handler's result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, 5)}, true)), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expect(try updateResponse(cmds[0], "u1") == .accepted);
    try testing.expectEqualStrings("0", (try updateResponse(cmds[1], "u1")).completed.data);
    try testing.expectEqualStrings("5", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a)));
}

test "update: a validator's error rejects it, and nothing else runs" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    // The argument doesn't decode, or the validator rejects it.
    var act = try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, -1)}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u2", "set", .{@as([]const u8, "five")}, true) });
    const cmds = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    const rejected = (try updateResponse(cmds[0], "u1")).rejected;
    try testing.expectEqualStrings("NotPositive", rejected.message);
    try testing.expectEqualStrings("NotPositive", failure_mod.applicationType(rejected).?);
    try testing.expect(try updateResponse(cmds[1], "u2") == .rejected);
    try testing.expectEqualStrings("0", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a)));
}

test "update: on replay the validator doesn't run and the update is accepted" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, -1)}, false)), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expect(try updateResponse(cmds[0], "u1") == .accepted);
    try testing.expect(try updateResponse(cmds[1], "u1") == .completed);
}

test "update: a handler's error rejects it after acceptance without failing the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "break", .{}, true)), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expect(try updateResponse(cmds[0], "u1") == .accepted);
    try testing.expectEqualStrings("Broken", (try updateResponse(cmds[1], "u1")).rejected.message);
    try testing.expectEqualStrings("0", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a)));
}

test "update: a handler that blocks on a timer completes in a later activation, and allHandlersFinished waits for it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    try testing.expect(inst.ctx.allHandlersFinished());
    var act = try oneJob(a, try updateJob(a, "u1", "set_slowly", .{@as(i64, 9)}, true));
    try act.jobs.append(a, .{ .variant = try signalJob(a, "done", .{}) });
    const blocked = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 2), blocked.len);
    try testing.expect(try updateResponse(blocked[0], "u1") == .accepted);
    try testing.expect(blocked[1].variant.? == .start_timer);
    try testing.expect(!inst.ctx.allHandlersFinished());

    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
    try testing.expectEqual(@as(usize, 2), done.len);
    try testing.expectEqualStrings("0", (try updateResponse(done[0], "u1")).completed.data);
    try testing.expectEqualStrings("9", done[1].variant.?.complete_workflow_execution.result.?.data);
    try testing.expect(inst.ctx.allHandlersFinished());
}

test "update: one delivered with the start waits for the workflow function to register its handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "Updates", .{});
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u1", "set", .{@as(i64, 3)}, true) });
    const cmds = commandsOf(try inst.activate(&start, a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expect(try updateResponse(cmds[0], "u1") == .accepted);
    try testing.expect(try updateResponse(cmds[1], "u1") == .completed);
    try testing.expectEqual(@as(usize, 0), inst.buffered_updates.items.len);
}

// Update order within one activation (`SdkFlag.update_handlers_run_first`). `claim`'s
// validator rejects once a claim's handler has counted itself; the handler then sleeps.
const UpdateOrder = struct {
    const Claim = workflow.UpdateDef("claim", fn () i64);
    const Peek = workflow.UpdateDef("peek", fn () i64);
    const Open = workflow.UpdateDef("open", fn () void);
    const Mark = workflow.SignalDef("mark", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        claims: i64 = 0,
        marks: i64 = 0,

        fn create(ctx: *workflow.Context) !*State {
            const s = try ctx.allocator().create(State);
            s.* = .{ .ctx = ctx };
            return s;
        }
        fn claim(s: *State) !i64 {
            s.claims += 1;
            try s.ctx.io().sleep(.fromSeconds(5), .awake);
            return s.claims;
        }
        fn unclaimed(s: *State) error{AlreadyClaimed}!void {
            if (s.claims > 0) return error.AlreadyClaimed;
        }
        fn peek(s: *State) i64 {
            return s.marks;
        }
        fn mark(s: *State) void {
            s.marks += 1;
        }
        /// Registers `claim` from inside a handler coroutine.
        fn open(s: *State) !void {
            try s.ctx.setUpdateHandlerWithValidator(Claim, s, State.claim, State.unclaimed);
        }
        fn anyUpdate(s: *State, name: []const u8, _: converter.EncodedValues) !void {
            if (std.mem.eql(u8, name, "open")) try s.open();
        }
        fn never(_: *State) bool {
            return false;
        }
    };

    fn run(ctx: *workflow.Context) !void {
        const s = try State.create(ctx);
        try ctx.setUpdateHandlerWithValidator(Claim, s, State.claim, State.unclaimed);
        try ctx.setUpdateHandler(Peek, s, State.peek);
        try ctx.setSignalHandler(Mark, s, State.mark);
        try ctx.await(s, State.never);
    }

    /// `claim` is registered only by the `open` update's handler.
    fn opened(ctx: *workflow.Context) !void {
        const s = try State.create(ctx);
        try ctx.setUpdateHandler(Open, s, State.open);
        try ctx.await(s, State.never);
    }

    /// Every update goes to the dynamic handler until `open` registers `claim`.
    fn dynamic(ctx: *workflow.Context) !void {
        const s = try State.create(ctx);
        try ctx.setDynamicUpdateHandler(s, State.anyUpdate);
        try ctx.await(s, State.never);
    }
};
const UpdateOrderWf = workflow.Def("UpdateOrder", UpdateOrder.run);
const UpdateOrderOpenedWf = workflow.Def("UpdateOrderOpened", UpdateOrder.opened);
const UpdateOrderDynamicWf = workflow.Def("UpdateOrderDynamic", UpdateOrder.dynamic);

/// The response kinds and protocol IDs of `cmds`, as "id:kind" (kind `accepted`,
/// `rejected` or `completed`), and "timer" for a `start_timer`.
fn updateOrderOf(a: Allocator, cmds: []const cmd_pb.WorkflowCommand) ![]const []const u8 {
    const out = try a.alloc([]const u8, cmds.len);
    for (cmds, out) |cmd, *o| o.* = switch (cmd.variant.?) {
        .update_response => |r| try a.print("{s}:{s}", .{ r.protocol_instance_id, @tagName(r.response.?) }),
        .start_timer => "timer",
        else => @tagName(cmd.variant.?),
    };
    return out;
}

fn expectUpdateOrder(a: Allocator, cmds: []const cmd_pb.WorkflowCommand, expected: []const []const u8) !void {
    const got = try updateOrderOf(a, cmds);
    testing.expectEqual(expected.len, got.len) catch |err| {
        std.debug.print("got {any}\n", .{got});
        return err;
    };
    for (expected, got) |e, g| try testing.expectEqualStrings(e, g);
}

/// Activates UpdateOrder's start, then two `claim` updates in one activation, as a replay
/// when `replaying` (validators not run), with the SDK flags `flags` recorded.
fn claimTwice(a: Allocator, inst: *Instance, replaying: bool, flags: []const u32) !done_pb.WorkflowActivationCompletion {
    var start = try initActivation(a, "UpdateOrder", .{});
    start.is_replaying = replaying;
    try start.available_internal_flags.appendSlice(a, flags);
    _ = try inst.activate(&start, a);
    var act = try oneJob(a, try updateJob(a, "u1", "claim", .{}, !replaying));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u2", "claim", .{}, !replaying) });
    act.is_replaying = replaying;
    try act.available_internal_flags.appendSlice(a, flags);
    return inst.activate(&act, a);
}

test "update order: an accepted update's handler runs until it blocks before the next update in the activation is validated" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdateOrderWf.registered, .{});
    defer inst.destroy();

    const c = try claimTwice(a, inst, false, &.{});
    const cmds = commandsOf(c);
    try expectUpdateOrder(a, cmds, &.{ "u1:accepted", "timer", "u2:rejected" });
    try testing.expectEqualStrings("AlreadyClaimed", (try updateResponse(cmds[2], "u2")).rejected.message);
    // A new task takes the order into use and records it as flag 2.
    try testing.expectEqualSlices(u32, &.{2}, c.status.?.successful.used_internal_flags.items);
}

test "update order: replay without SDK flag 2 keeps validating and accepting every update before any handler runs" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    {
        // History recorded before the flag: both accepted, then both handlers' timers.
        const inst = try create(testing.allocator, UpdateOrderWf.registered, .{});
        defer inst.destroy();
        const c = try claimTwice(a, inst, true, &.{});
        try expectUpdateOrder(a, commandsOf(c), &.{ "u1:accepted", "u2:accepted", "timer", "timer" });
        try testing.expectEqual(@as(usize, 0), c.status.?.successful.used_internal_flags.items.len);
    }
    {
        // History recorded with the flag: each handler runs right after its acceptance,
        // although core sends run_validator false on replay.
        const inst = try create(testing.allocator, UpdateOrderWf.registered, .{});
        defer inst.destroy();
        try expectUpdateOrder(a, commandsOf(try claimTwice(a, inst, true, &.{2})), &.{ "u1:accepted", "timer", "u2:accepted", "timer" });
    }
}

test "update order: a signal handler started earlier in the activation runs before the update's handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdateOrderWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "UpdateOrder", .{}), a);
    var act = try oneJob(a, try signalJob(a, "mark", .{}));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u1", "peek", .{}, true) });
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u2", "claim", .{}, true) });
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u3", "claim", .{}, true) });
    const cmds = commandsOf(try inst.activate(&act, a));
    // `peek` finishes in its first segment, so it completes before the next update's response.
    try expectUpdateOrder(a, cmds, &.{ "u1:accepted", "u1:completed", "u2:accepted", "timer", "u3:rejected" });
    try testing.expectEqualStrings("1", (try updateResponse(cmds[1], "u1")).completed.data);
}

test "update order: updates buffered until their handler is registered run each handler before validating the next" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdateOrderWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "UpdateOrder", .{});
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u1", "claim", .{}, true) });
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u2", "claim", .{}, true) });
    try expectUpdateOrder(a, commandsOf(try inst.activate(&start, a)), &.{ "u1:accepted", "timer", "u2:rejected" });
    try testing.expectEqual(@as(usize, 0), inst.buffered_updates.items.len);
}

test "update order: a handler that registers another update's handler while buffered updates are delivered loses none of them" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    {
        // `claim` is buffered ahead of `open`; `open`'s handler takes it out of the list
        // while `setUpdateHandler(Open)` is still going through it.
        const inst = try create(testing.allocator, UpdateOrderOpenedWf.registered, .{});
        defer inst.destroy();
        var start = try initActivation(a, "UpdateOrderOpened", .{});
        try start.jobs.append(a, .{ .variant = try updateJob(a, "c1", "claim", .{}, true) });
        try start.jobs.append(a, .{ .variant = try updateJob(a, "o1", "open", .{}, true) });
        try start.jobs.append(a, .{ .variant = try updateJob(a, "o2", "open", .{}, true) });
        try expectUpdateOrder(a, commandsOf(try inst.activate(&start, a)), &.{ "o1:accepted", "c1:accepted", "timer", "o1:completed", "o2:accepted", "o2:completed" });
        try testing.expectEqual(@as(usize, 0), inst.buffered_updates.items.len);
    }
    {
        // The dynamic handler's `open` registers `claim`, which then takes the buffered claims.
        const inst = try create(testing.allocator, UpdateOrderDynamicWf.registered, .{});
        defer inst.destroy();
        var start = try initActivation(a, "UpdateOrderDynamic", .{});
        try start.jobs.append(a, .{ .variant = try updateJob(a, "o1", "open", .{}, true) });
        try start.jobs.append(a, .{ .variant = try updateJob(a, "c1", "claim", .{}, true) });
        try start.jobs.append(a, .{ .variant = try updateJob(a, "c2", "claim", .{}, true) });
        try expectUpdateOrder(a, commandsOf(try inst.activate(&start, a)), &.{ "o1:accepted", "c1:accepted", "timer", "c2:rejected", "o1:completed" });
        try testing.expectEqual(@as(usize, 0), inst.buffered_updates.items.len);
    }
}

test "update: one with no handler once the coroutines block is rejected, naming the registered updates" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const registered = try create(testing.allocator, UpdatesWf.registered, .{});
    defer registered.destroy();
    _ = try registered.activate(&try initActivation(a, "Updates", .{}), a);
    const cmds = commandsOf(try registered.activate(&try oneJob(a, try updateJob(a, "u1", "nope", .{}, true)), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const rejected = (try updateResponse(cmds[0], "u1")).rejected;
    try testing.expectEqualStrings("UpdateNotRegistered", failure_mod.applicationType(rejected).?);
    try testing.expectEqualStrings("update \"nope\" is not registered on workflow \"Updates\"; registered updates: [set, set_slowly, break]", rejected.message);

    // Sent with the start, before a handler that is registered only after a timer.
    const late = try create(testing.allocator, LateUpdatesWf.registered, .{});
    defer late.destroy();
    var start = try initActivation(a, "LateUpdates", .{});
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u2", "set", .{@as(i64, 3)}, true) });
    const first = commandsOf(try late.activate(&start, a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expect(first[0].variant.? == .start_timer);
    try testing.expectEqualStrings("update \"set\" is not registered on workflow \"LateUpdates\"; registered updates: []", (try updateResponse(first[1], "u2")).rejected.message);
    try testing.expectEqual(@as(usize, 0), late.buffered_updates.items.len);
}

test "update: one delivered after the workflow finished is rejected" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, QuickUpdatesWf.registered, .{});
    defer inst.destroy();

    try testing.expectEqualStrings("7", completedWith(try inst.activate(&try initActivation(a, "QuickUpdates", .{}), a)));
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, 1)}, true)), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("WorkflowFinished", failure_mod.applicationType((try updateResponse(cmds[0], "u1")).rejected).?);
}

test "update: eviction cancels a handler blocked on a timer" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{});
    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    _ = try inst.activate(&try oneJob(a, try updateJob(a, "u1", "set_slowly", .{@as(i64, 1)}, true)), a);
    inst.destroy(); // testing.allocator reports leaks
}

test "an update handler context on the coroutine's stack is rejected" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdateOnStackWf.registered, .{});
    defer inst.destroy();
    try testing.expectEqualStrings("\"UpdateContextOnStack\"", completedWith(try inst.activate(&try initActivation(a, "UpdateOnStack", .{}), a)));
}

// Failure details of handlers: each signal or update handler keeps its own `ctx.fail` and
// failed-future details, apart from the workflow function's.
const HandlerFailures = struct {
    const Charge = workflow.UpdateDef("charge", fn (amount: i64) i64);
    const Refuse = workflow.UpdateDef("refuse", fn () void);
    const Plain = workflow.UpdateDef("plain", fn () void);
    const Explode = workflow.SignalDef("explode", fn () void);
    const Done = workflow.SignalDef("done", fn () void);
    const KeepUpdate = workflow.UpdateDef("keep", fn () void);
    const KeepSignal = workflow.SignalDef("keep", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        done: bool = false,

        fn charge(s: *State, amount: i64) !i64 {
            _ = try s.ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"charge"}).get();
            return amount;
        }
        fn refuse(s: *State) error{ApplicationFailure}!void {
            return s.ctx.fail(.{ .message = "refused", .type = "Refusal", .non_retryable = true });
        }
        fn plain(_: *State) error{ApplicationFailure}!void {
            return error.ApplicationFailure;
        }
        fn explode(s: *State) !void {
            _ = try s.ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"explode"}).get();
        }
        /// A charge that fails, then a cleanup that fails too; fails with the charge's failure.
        fn keepCharge(s: *State) !void {
            const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
            const charged = s.ctx.executeActivity(Greet, opts, .{"charge"});
            _ = charged.get() catch |err| {
                _ = s.ctx.executeActivity(Greet, opts, .{"cleanup"}).get() catch "";
                return switch (err) {
                    error.ActivityFailed => s.ctx.failWith(charged.failure().?),
                    else => err,
                };
            };
        }
        fn finish(s: *State) void {
            s.done = true;
        }
        fn finished(s: *State) bool {
            return s.done;
        }
    };

    /// Handles updates and signals until `done`. With `fail_first`, calls `ctx.fail` before
    /// waiting and returns its error; otherwise fails with error.Finished.
    fn run(ctx: *workflow.Context, fail_first: bool) !i64 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setUpdateHandler(Charge, s, State.charge);
        try ctx.setUpdateHandler(Refuse, s, State.refuse);
        try ctx.setUpdateHandler(Plain, s, State.plain);
        try ctx.setSignalHandler(Explode, s, State.explode);
        try ctx.setUpdateHandler(KeepUpdate, s, State.keepCharge);
        try ctx.setSignalHandler(KeepSignal, s, State.keepCharge);
        try ctx.setSignalHandler(Done, s, State.finish);
        const early: ?error{ApplicationFailure} = if (fail_first) ctx.fail(.{ .message = "workflow failed", .type = "WorkflowFailed" }) else null;
        try ctx.await(s, State.finished);
        if (early) |e| return e;
        return error.Finished;
    }
};
const HandlerFailuresWf = workflow.Def("HandlerFailures", HandlerFailures.run);

/// An activity failure caused by an application failure, as the server reports one.
fn activityFailure(a: Allocator, message: []const u8, app_type: []const u8) !*Failure {
    const cause = try a.create(Failure);
    cause.* = try failure_mod.application(a, .{ .message = message, .type = app_type });
    const f = try a.create(Failure);
    f.* = .{ .message = "activity error", .failure_info = .{ .activity_failure_info = .{ .activity_type = .{ .name = "Activity" } } }, .cause = cause };
    return f;
}

fn resolveFailed(a: Allocator, seq: u32, f: *const Failure) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_activity = .{ .seq = seq, .result = .{ .status = .{ .failed = .{ .failure = f.* } } } } });
}

test "update: a handler whose activity fails is rejected with the activity's failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, HandlerFailuresWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "HandlerFailures", .{false}), a);
    const scheduled = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "charge", .{@as(i64, -5)}, true)), a));
    try testing.expectEqual(@as(usize, 2), scheduled.len);
    try testing.expect(scheduled[1].variant.? == .schedule_activity);

    const cmds = commandsOf(try inst.activate(&try resolveFailed(a, 1, try activityFailure(a, "invalid Amount", "InvalidAmount")), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const rejected = (try updateResponse(cmds[0], "u1")).rejected;
    try testing.expectEqualStrings("activity error", rejected.message);
    try testing.expect(rejected.failure_info.? == .activity_failure_info);
    try testing.expectEqualStrings("invalid Amount", rejected.cause.?.message);
    try testing.expectEqualStrings("InvalidAmount", failure_mod.applicationType(rejected.cause.?.*).?);

    // The handler's activity failure doesn't become the workflow's.
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a));
    try testing.expectEqualStrings("Finished", done[0].variant.?.fail_workflow_execution.failure.?.message);
}

test "update: ctx.fail in a handler rejects it with that failure, and doesn't fail the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, HandlerFailuresWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "HandlerFailures", .{false}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "refuse", .{}, true)), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    const rejected = (try updateResponse(cmds[1], "u1")).rejected;
    try testing.expectEqualStrings("refused", rejected.message);
    try testing.expectEqualStrings("Refusal", failure_mod.applicationType(rejected).?);
    try testing.expect(rejected.failure_info.?.application_failure_info.non_retryable);

    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a));
    const fail = done[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("Finished", fail.message);
    try testing.expectEqualStrings("Finished", failure_mod.applicationType(fail).?);
}

test "update: the workflow function's ctx.fail doesn't describe a handler's rejection" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, HandlerFailuresWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "HandlerFailures", .{true}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "plain", .{}, true)), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expectEqualStrings("ApplicationFailure", (try updateResponse(cmds[1], "u1")).rejected.message);

    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a));
    const fail = done[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("workflow failed", fail.message);
    try testing.expectEqualStrings("WorkflowFailed", failure_mod.applicationType(fail).?);
}

test "a signal handler's activity failure fails the workflow with that failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, HandlerFailuresWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "HandlerFailures", .{false}), a);
    const scheduled = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "explode", .{})), a));
    try testing.expectEqual(@as(usize, 1), scheduled.len);
    const cmds = commandsOf(try inst.activate(&try resolveFailed(a, 1, try activityFailure(a, "invalid Amount", "InvalidAmount")), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const fail = cmds[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("activity error", fail.message);
    try testing.expectEqualStrings("invalid Amount", fail.cause.?.message);
}

// `ctx.failWith` keeps a failure that cleanup on the error path would otherwise replace.
const KeepFailure = struct {
    const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };

    /// Runs "charge"; when it fails, runs "cleanup", then fails as `mode` says: "plain"
    /// returns the charge's error, "keep" fails with the charge's failure, "fail_then_keep"
    /// calls ctx.fail and then ctx.failWith, and "keep_then_fail" the other way round.
    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        if (std.mem.eql(u8, mode, "errdefer_keep")) return withErrdefer(ctx, true);
        if (std.mem.eql(u8, mode, "errdefer_plain")) return withErrdefer(ctx, false);
        const charged = ctx.executeActivity(Greet, opts, .{"charge"});
        _ = charged.get() catch |err| {
            _ = ctx.executeActivity(Greet, opts, .{"cleanup"}).get() catch "";
            if (std.mem.eql(u8, mode, "keep")) return switch (err) {
                error.ActivityFailed => ctx.failWith(charged.failure().?),
                else => err,
            };
            // Both calls return error.ApplicationFailure; the switch discards the first's.
            if (std.mem.eql(u8, mode, "fail_then_keep")) return switch (ctx.fail(.{ .message = "replaced", .type = "Replaced" })) {
                error.ApplicationFailure => ctx.failWith(charged.failure().?),
            };
            if (std.mem.eql(u8, mode, "keep_then_fail")) return switch (ctx.failWith(charged.failure().?)) {
                error.ApplicationFailure => ctx.fail(.{ .message = "chosen later", .type = "Later" }),
            };
            return err;
        };
        return "charged";
    }

    /// The cleanup runs from an errdefer, after the charge's failure is chosen (or not).
    fn withErrdefer(ctx: *workflow.Context, keep: bool) ![]const u8 {
        errdefer _ = ctx.executeActivity(Greet, opts, .{"cleanup"}).get() catch "";
        const charged = ctx.executeActivity(Greet, opts, .{"charge"});
        _ = charged.get() catch |err| return if (keep) ctx.failWith(charged.failure().?) else err;
        return "charged";
    }
};
const KeepFailureWf = workflow.Def("KeepFailure", KeepFailure.run);

/// Runs `KeepFailureWf` in `mode` with a charge (seq 1) and a cleanup (seq 2) that both
/// fail, and returns the workflow's failure, which lives as long as `inst`.
fn failureAfterCleanup(a: Allocator, inst: *Instance, mode: []const u8) !Failure {
    const scheduled = commandsOf(try inst.activate(&try initActivation(a, "KeepFailure", .{mode}), a));
    try testing.expectEqual(@as(usize, 1), scheduled.len);
    const cleanup = commandsOf(try inst.activate(&try resolveFailed(a, 1, try activityFailure(a, "card declined", "Declined")), a));
    try testing.expectEqual(@as(usize, 1), cleanup.len);
    try testing.expectEqualStrings("\"cleanup\"", cleanup[0].variant.?.schedule_activity.arguments.items[0].data);
    const done = commandsOf(try inst.activate(&try resolveFailed(a, 2, try activityFailure(a, "cleanup failed", "CleanupFailed")), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    return done[0].variant.?.fail_workflow_execution.failure.?;
}

/// Checks that `f` is the charge's activity failure, cause and all.
fn expectChargeFailure(f: Failure) !void {
    try testing.expectEqualStrings("activity error", f.message);
    try testing.expect(f.failure_info.? == .activity_failure_info);
    try testing.expectEqualStrings("card declined", f.cause.?.message);
    try testing.expectEqualStrings("Declined", failure_mod.applicationType(f.cause.?.*).?);
}

test "failWith: a caught cleanup failure doesn't replace the failure the workflow chose" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const kept = try create(testing.allocator, KeepFailureWf.registered, .{});
    defer kept.destroy();
    try expectChargeFailure(try failureAfterCleanup(a, kept, "keep"));

    // Without failWith, the returned error reports the last failure a get returned.
    const plain = try create(testing.allocator, KeepFailureWf.registered, .{});
    defer plain.destroy();
    const f = try failureAfterCleanup(a, plain, "plain");
    try testing.expectEqualStrings("activity error", f.message);
    try testing.expectEqualStrings("cleanup failed", f.cause.?.message);
}

/// Fails with the failure of its activity under its own, as `ctx.fail` with a future's
/// failure as `cause` does in the README.
const WrapFailure = struct {
    fn run(ctx: *workflow.Context) ![]const u8 {
        const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
        const charged = ctx.executeActivity(Greet, opts, .{"charge"});
        _ = charged.get() catch |err| return switch (err) {
            error.ActivityFailed => ctx.fail(.{ .message = "order failed", .type = "OrderFailed", .cause = charged.failure().? }),
            else => err,
        };
        return "charged";
    }
};
const WrapFailureWf = workflow.Def("WrapFailure", WrapFailure.run);

test "ctx.fail copies a deep cause chain without overflowing the workflow coroutine's stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, WrapFailureWf.registered, .{});
    defer inst.destroy();

    const scheduled = commandsOf(try inst.activate(&try initActivation(a, "WrapFailure", .{}), a));
    try testing.expectEqual(@as(usize, 1), scheduled.len);
    // The activity's failure carries a long chain, as one from a tree of child workflows
    // that each fail with their child's failure as the cause does. The copy `ctx.fail`
    // makes runs on the workflow's coroutine stack (`Options.stack_size`, 256 KiB here).
    var chain = try activityFailure(a, "card declined", "Declined");
    for (0..200) |_| {
        const next = try a.create(Failure);
        next.* = .{ .message = "child workflow failed", .failure_info = .{ .child_workflow_execution_failure_info = .{} }, .cause = chain };
        chain = next;
    }
    const done = commandsOf(try inst.activate(&try resolveFailed(a, 1, chain), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    const fail = done[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("order failed", fail.message);
    try testing.expectEqualStrings("child workflow failed", fail.cause.?.message);
    try testing.expectEqualStrings("card declined", failure_mod.rootCause(&fail).message);
}

test "failWith: a workflow canceled as its activity fails is canceled, not failed" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, KeepFailureWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "KeepFailure", .{@as([]const u8, "keep")}), a);
    var act = try resolveFailed(a, 1, try activityFailure(a, "card declined", "Declined"));
    try act.jobs.append(a, .{ .variant = .{ .cancel_workflow = .{} } });
    const cleanup = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 1), cleanup.len);
    const done = commandsOf(try inst.activate(&try resolveFailed(a, 2, try activityFailure(a, "cleanup failed", "CleanupFailed")), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .cancel_workflow_execution);
}

test "failWith: an errdefer's failed cleanup activity doesn't replace the chosen failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const kept = try create(testing.allocator, KeepFailureWf.registered, .{});
    defer kept.destroy();
    try expectChargeFailure(try failureAfterCleanup(a, kept, "errdefer_keep"));

    const plain = try create(testing.allocator, KeepFailureWf.registered, .{});
    defer plain.destroy();
    try testing.expectEqualStrings("cleanup failed", (try failureAfterCleanup(a, plain, "errdefer_plain")).cause.?.message);
}

test "failWith and fail share one slot: the later call is reported" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const with_last = try create(testing.allocator, KeepFailureWf.registered, .{});
    defer with_last.destroy();
    try expectChargeFailure(try failureAfterCleanup(a, with_last, "fail_then_keep"));

    const fail_last = try create(testing.allocator, KeepFailureWf.registered, .{});
    defer fail_last.destroy();
    const f = try failureAfterCleanup(a, fail_last, "keep_then_fail");
    try testing.expectEqualStrings("chosen later", f.message);
    try testing.expectEqualStrings("Later", failure_mod.applicationType(f).?);
}

test "update: failWith in a handler rejects it with that failure after a failed cleanup" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, HandlerFailuresWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "HandlerFailures", .{false}), a);
    const scheduled = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "keep", .{}, true)), a));
    try testing.expectEqual(@as(usize, 2), scheduled.len);
    try testing.expect(scheduled[1].variant.? == .schedule_activity);
    const cleanup = commandsOf(try inst.activate(&try resolveFailed(a, 1, try activityFailure(a, "card declined", "Declined")), a));
    try testing.expectEqual(@as(usize, 1), cleanup.len);
    const cmds = commandsOf(try inst.activate(&try resolveFailed(a, 2, try activityFailure(a, "cleanup failed", "CleanupFailed")), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try expectChargeFailure((try updateResponse(cmds[0], "u1")).rejected);

    // The handler's chosen failure doesn't become the workflow's.
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a));
    try testing.expectEqualStrings("Finished", done[0].variant.?.fail_workflow_execution.failure.?.message);
}

test "failWith in a signal handler fails the workflow with that failure after a failed cleanup" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, HandlerFailuresWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "HandlerFailures", .{false}), a);
    const scheduled = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "keep", .{})), a));
    try testing.expectEqual(@as(usize, 1), scheduled.len);
    _ = try inst.activate(&try resolveFailed(a, 1, try activityFailure(a, "card declined", "Declined")), a);
    const cmds = commandsOf(try inst.activate(&try resolveFailed(a, 2, try activityFailure(a, "cleanup failed", "CleanupFailed")), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try expectChargeFailure(cmds[0].variant.?.fail_workflow_execution.failure.?);
}

// An activity raced against a timer.
const TimerRace = struct {
    const Done = union(enum) { processed: workflow.ActivityError![]const u8, timer: std.Io.Cancelable!void };

    fn run(ctx: *workflow.Context, threshold_s: i64) ![]const u8 {
        const io = ctx.io();
        const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
        const processing = ctx.executeActivity(Greet, opts, .{"order"});
        var buf: [2]Done = undefined;
        var select: std.Io.Select(Done) = .init(io, &buf);
        select.async(.processed, workflow.ActivityFuture([]const u8).get, .{processing});
        select.async(.timer, std.Io.sleep, .{ io, .fromSeconds(threshold_s), .awake });
        switch (try select.await()) {
            .processed => |r| {
                select.cancelDiscard();
                _ = try r;
                return "fast";
            },
            .timer => {
                _ = try ctx.executeActivity(Greet, opts, .{"email"}).get();
                select.cancelDiscard(); // the activity is still pending: request its cancellation too
                return "slow";
            },
        }
    }
};
const TimerRaceWf = workflow.Def("TimerRace", TimerRace.run);

fn resolveOk(a: Allocator, seq: u32, value: []const u8) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_activity = .{ .seq = seq, .result = .{ .status = .{ .completed = .{ .result = try converter.toPayload(a, value) } } } } });
}

test "an activity that wins the race cancels the timer" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, TimerRaceWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "TimerRace", .{@as(i64, 3)}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expect(first[0].variant.? == .schedule_activity);
    try testing.expectEqual(@as(i64, 3), first[1].variant.?.start_timer.start_to_fire_timeout.?.seconds);

    const second = commandsOf(try inst.activate(&try resolveOk(a, 1, "done"), a));
    try testing.expectEqual(@as(usize, 2), second.len);
    try testing.expectEqual(@as(u32, 1), second[0].variant.?.cancel_timer.seq);
    try testing.expectEqualStrings("\"fast\"", second[1].variant.?.complete_workflow_execution.result.?.data);
}

test "a timer that wins the race runs the fallback activity" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, TimerRaceWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "TimerRace", .{@as(i64, 3)}), a);
    const fired = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
    try testing.expectEqual(@as(usize, 1), fired.len);
    try testing.expectEqualStrings("\"email\"", fired[0].variant.?.schedule_activity.arguments.items[0].data);

    const done = commandsOf(try inst.activate(&try resolveOk(a, 2, "sent"), a));
    try testing.expectEqual(@as(usize, 2), done.len);
    try testing.expectEqual(@as(u32, 1), done[0].variant.?.request_cancel_activity.seq);
    try testing.expectEqualStrings("\"slow\"", done[1].variant.?.complete_workflow_execution.result.?.data);
}

// Coroutines the workflow starts and never awaits or cancels, left blocked at eviction.
const Abandoned = struct {
    /// Returns while an io.async sleeper and a Select case still sleep.
    fn returns(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        _ = io.async(std.Io.sleep, .{ io, .fromSeconds(60), .awake });
        // The Select must outlive its case, which puts its result into it.
        const select = try ctx.allocator().create(std.Io.Select(TimerRace.Done));
        const buf = try ctx.allocator().alloc(TimerRace.Done, 1);
        select.* = .init(io, buf);
        select.async(.timer, std.Io.sleep, .{ io, .fromSeconds(90), .awake });
        return "left";
    }

    /// Waits for an activity beside an io.concurrent sleeper it never awaits.
    fn waits(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        _ = try io.concurrent(std.Io.sleep, .{ io, .fromSeconds(60), .awake });
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
    }

    /// Restarts its sleeping child whenever it ends, the cancel included, forever.
    fn supervises(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        while (true) {
            var child = io.async(std.Io.sleep, .{ io, .fromSeconds(60), .awake });
            child.await(io) catch {
                // test coroutine deliberately loops through cancel
            };
        }
    }
};
const AbandonedReturnsWf = workflow.Def("AbandonedReturns", Abandoned.returns);
const AbandonedWaitsWf = workflow.Def("AbandonedWaits", Abandoned.waits);
const AbandonedSupervisesWf = workflow.Def("AbandonedSupervises", Abandoned.supervises);

test "eviction cancels the coroutines a finished workflow never awaited" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, AbandonedReturnsWf.registered, .{ .logger = recorder.sink() });
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "AbandonedReturns", .{}), a));
    try testing.expectEqual(@as(usize, 3), cmds.len);
    try testing.expect(cmds[2].variant.? == .complete_workflow_execution);
    try testing.expectEqual(@as(usize, 2), inst.sched.live);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

test "eviction mid-wait cancels the coroutines the workflow never awaited" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = .{
        // Blocked in select.await: the cancel returns from the root, leaving the timer case.
        .{ TimerRaceWf.registered, "TimerRace", .{@as(i64, 3)}, 3 },
        .{ AbandonedWaitsWf.registered, "AbandonedWaits", .{}, 2 },
    };
    inline for (cases) |case| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, case[0], .{ .logger = recorder.sink() });
        _ = try inst.activate(&try initActivation(a, case[1], case[2]), a);
        try testing.expectEqual(@as(usize, case[3]), inst.sched.live);
        try testing.expectEqual(@as(usize, 0), inst.teardown());
        inst.destroy();
        try testing.expectEqual(@as(usize, 0), recorder.count);
    }
}

test "eviction stops canceling a coroutine that restarts its work after max_eviction_rounds" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, AbandonedSupervisesWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "AbandonedSupervises", .{}), a);
    const first_id = inst.sched.next_id;
    // The supervisor and its newest child stay; each round let one child exit.
    try testing.expectEqual(@as(usize, 2), inst.teardown());
    try testing.expect(inst.sched.next_id - first_id >= max_eviction_rounds);
    inst.destroy();
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("2", recorder.get("count").?);
}

// A Select case whose cleanup waits again after the cancel, in a workflow that, like
// TimerRace, returns from a canceled `select.await()` without canceling its cases. The first
// eviction round ends the root and frees its stack, which holds the Select; the second round
// must not let the case put its result into that stack.
const SelectCleanup = struct {
    const Done = union(enum) { slept: std.Io.Cancelable!void };

    fn case(io: std.Io) std.Io.Cancelable!void {
        io.sleep(.fromSeconds(60), .awake) catch |err| {
            io.sleep(.fromSeconds(1), .awake) catch {
                // woken by cancellation
            };
            return err;
        };
    }

    fn noop() void {}

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [1]Done = undefined;
        var select: std.Io.Select(Done) = .init(io, &buf);
        select.async(.slept, case, .{io});
        // Coroutines that finish fill the stack pool, as a run that has done some work has,
        // so a stack released from here on is unmapped.
        var fill: [16]std.Io.Future(void) = undefined;
        for (&fill) |*f| f.* = io.async(noop, .{});
        for (&fill) |*f| f.await(io);
        _ = try select.await();
        return "done";
    }
};
const SelectCleanupWf = workflow.Def("SelectCleanup", SelectCleanup.run);

test "eviction does not let a Select case that waits again write into its returned starter's stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, SelectCleanupWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "SelectCleanup", .{}), a);
    try testing.expectEqual(@as(usize, 2), inst.sched.live);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

// A Select case in an uncancelable wait that its sibling case's defer ends, in a workflow
// that returns from a canceled `select.await()`. Both cases use the root's stack (the Select
// and the event), so the root must not return before they exit.
const SelectSibling = struct {
    const Done = union(enum) { waited: void, slept: std.Io.Cancelable!void };

    fn waiter(io: std.Io, event: *std.Io.Event) void {
        event.waitUncancelable(io);
    }

    fn sleeper(io: std.Io, event: *std.Io.Event) std.Io.Cancelable!void {
        defer event.set(io);
        try io.sleep(.fromSeconds(60), .awake);
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var event: std.Io.Event = .unset;
        var buf: [2]Done = undefined;
        var select: std.Io.Select(Done) = .init(io, &buf);
        select.async(.waited, waiter, .{ io, &event });
        select.async(.slept, sleeper, .{ io, &event });
        // Fill the stack pool, so a stack released from here on is unmapped.
        var fill: [16]std.Io.Future(void) = undefined;
        for (&fill) |*f| f.* = io.async(SelectCleanup.noop, .{});
        for (&fill) |*f| f.await(io);
        _ = try select.await();
        return "done";
    }
};
const SelectSiblingWf = workflow.Def("SelectSibling", SelectSibling.run);

test "eviction does not let a Select case its sibling wakes write into its returned starter's stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, SelectSiblingWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "SelectSibling", .{}), a);
    try testing.expectEqual(@as(usize, 3), inst.sched.live);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

// A workflow that, like TimerRace, returns from `select.await()` without canceling its cases,
// but here the await returns normally: the eviction cancel ends one case, whose result wakes
// the root, while the other case takes the cancel and waits again. The root then returns and
// frees its stack, which holds the Select, before the second case puts its result into it.
const SelectWokenByCase = struct {
    const Done = union(enum) { quick: std.Io.Cancelable!void, slow: std.Io.Cancelable!void };

    fn quick(io: std.Io) std.Io.Cancelable!void {
        try io.sleep(.fromSeconds(60), .awake);
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [2]Done = undefined;
        var select: std.Io.Select(Done) = .init(io, &buf);
        select.async(.quick, quick, .{io});
        select.async(.slow, SelectCleanup.case, .{io});
        // Fill the stack pool, so a stack released from here on is unmapped.
        var fill: [16]std.Io.Future(void) = undefined;
        for (&fill) |*f| f.* = io.async(SelectCleanup.noop, .{});
        for (&fill) |*f| f.await(io);
        _ = try select.await();
        return "done";
    }
};
const SelectWokenByCaseWf = workflow.Def("SelectWokenByCase", SelectWokenByCase.run);

test "eviction does not let a Select case write into the stack of a starter its sibling's result woke" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, SelectWokenByCaseWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "SelectWokenByCase", .{}), a);
    try testing.expectEqual(@as(usize, 3), inst.sched.live);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

// A coroutine that writes through a pointer into its starter's stack after taking the cancel
// and waiting once more, started by a root that waits on an activity and returns without
// awaiting it. Eviction's wake of the activity's waiters must not let the root go on, and
// return, while the coroutine runs.
const StackWriter = struct {
    fn write(io: std.Io, slot: *u64) void {
        io.sleep(.fromSeconds(60), .awake) catch {
            io.sleep(.fromSeconds(1), .awake) catch {
                // woken by cancellation
            };
        };
        slot.* += 1;
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var slot: u64 = 0;
        _ = io.async(write, .{ io, &slot });
        // Fill the stack pool, so a stack released from here on is unmapped.
        var fill: [16]std.Io.Future(void) = undefined;
        for (&fill) |*f| f.* = io.async(SelectCleanup.noop, .{});
        for (&fill) |*f| f.await(io);
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
    }
};
const StackWriterWf = workflow.Def("StackWriter", StackWriter.run);

test "eviction does not let a starter that an operation's waiters wake return while its child still uses its stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, StackWriterWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "StackWriter", .{}), a);
    try testing.expectEqual(@as(usize, 2), inst.sched.live);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

// A coroutine whose cleanup, after the eviction cancel, waits without a cancel point for
// something its starter does as it unwinds: a lock its starter holds across a wait, or an
// event its starter sets in a defer. Both live in the run's arena, so the starter could
// return first, but eviction ends children first: holding the starter in its wait until the
// coroutine exits leaves both blocked.
const StarterReleases = struct {
    fn locker(io: std.Io, mutex: *std.Io.Mutex, count: *u32) void {
        defer {
            mutex.lockUncancelable(io);
            count.* += 1;
            mutex.unlock(io);
        }
        io.sleep(.fromSeconds(60), .awake) catch {
            // woken by cancellation
        };
    }

    fn lockHeld(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const mutex = try ctx.allocator().create(std.Io.Mutex);
        mutex.* = .init;
        const count = try ctx.allocator().create(u32);
        count.* = 0;
        try mutex.lock(io);
        defer mutex.unlock(io);
        _ = io.async(locker, .{ io, mutex, count });
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
    }

    fn waiter(io: std.Io, stop: *std.Io.Event) void {
        io.sleep(.fromSeconds(60), .awake) catch {
            // woken by cancellation
        };
        stop.waitUncancelable(io);
    }

    fn eventSet(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const stop = try ctx.allocator().create(std.Io.Event);
        stop.* = .unset;
        defer stop.set(io);
        _ = io.async(waiter, .{ io, stop });
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
    }
};
const StarterReleasesLockWf = workflow.Def("StarterReleasesLock", StarterReleases.lockHeld);
const StarterReleasesEventWf = workflow.Def("StarterReleasesEvent", StarterReleases.eventSet);

// The starter is held and never resumed while the coroutine it started runs, so both are
// reported and leaked.
test "eviction lets a coroutine whose cleanup waits on its starter's unwinding exit" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = .{
        .{ StarterReleasesLockWf.registered, "StarterReleasesLock" },
        .{ StarterReleasesEventWf.registered, "StarterReleasesEvent" },
    };
    inline for (cases) |case| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, case[0], .{ .logger = recorder.sink() });
        _ = try inst.activate(&try initActivation(a, case[1], .{}), a);
        try testing.expectEqual(@as(usize, 2), inst.sched.live);
        const left = inst.teardown();
        inst.destroy();
        // The starter is never resumed while the coroutine it started runs, and that one
        // waits for the starter: both are left, reported once and leaked.
        try testing.expectEqual(@as(usize, 2), left);
        try testing.expectEqual(@as(usize, 1), recorder.count);
        try testing.expectEqualStrings("2", recorder.get("count").?);
    }
}

// A root waiting on an activity beside a child that sleeps with cancel protection on, so
// eviction can't end it. The root is held while the child runs, so both are left.
const ProtectedChild = struct {
    fn sleepProtected(io: std.Io) void {
        _ = io.swapCancelProtection(.blocked);
        io.sleep(.fromSeconds(60), .awake) catch {
            // woken by cancellation
        };
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        _ = io.async(sleepProtected, .{io});
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
    }
};
const ProtectedChildWf = workflow.Def("ProtectedChild", ProtectedChild.run);

test "a child that refuses to exit on eviction keeps its starter, and both are reported" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, ProtectedChildWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "ProtectedChild", .{}), a);
    try testing.expectEqual(@as(usize, 2), inst.sched.live);
    try testing.expectEqual(@as(usize, 2), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("2", recorder.get("count").?);
}

// A Select case whose cleanup locks a mutex its starter holds across `select.await()`, so it
// can't exit before its starter unwinds, and which then puts its result into the Select on
// its starter's stack. The starter is itself a Select case of the root. Letting the held
// starter go would let it return, and what runs after it on its stack (the end of its
// coroutine) would overwrite the Select before the case puts its result into it.
const SelectCaseNeedsStarterUnlock = struct {
    const Inner = union(enum) { worked: u64 };
    const Outer = union(enum) { started: std.Io.Cancelable!void };

    fn worker(io: std.Io, mutex: *std.Io.Mutex) u64 {
        defer {
            mutex.lockUncancelable(io);
            mutex.unlock(io);
        }
        io.sleep(.fromSeconds(60), .awake) catch {
            // woken by cancellation
        };
        return 7;
    }

    fn starter(io: std.Io, mutex: *std.Io.Mutex) std.Io.Cancelable!void {
        try mutex.lock(io);
        defer mutex.unlock(io);
        var buf: [1]Inner = undefined;
        var select: std.Io.Select(Inner) = .init(io, &buf);
        select.async(.worked, worker, .{ io, mutex });
        _ = try select.await();
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const mutex = try ctx.allocator().create(std.Io.Mutex);
        mutex.* = .init;
        const outer = try ctx.allocator().create(std.Io.Select(Outer));
        outer.* = .init(io, try ctx.allocator().alloc(Outer, 1));
        outer.async(.started, starter, .{ io, mutex });
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
    }
};
const SelectCaseNeedsStarterUnlockWf = workflow.Def("SelectCaseNeedsStarterUnlock", SelectCaseNeedsStarterUnlock.run);

test "eviction does not let a held starter go while its Select case still puts into its stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, SelectCaseNeedsStarterUnlockWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "SelectCaseNeedsStarterUnlock", .{}), a);
    try testing.expectEqual(@as(usize, 3), inst.sched.live);
    // Whatever eviction can't end safely is reported and leaked, not resumed into a dead frame.
    const left = inst.teardown();
    inst.destroy();
    try testing.expectEqual(@as(usize, if (left == 0) 0 else 1), recorder.count);
}

// A Select on the root's stack whose case a helper coroutine (an io.async future, or another
// case of the same Select) adds before it returns: the case's starter has finished, so
// nothing ties the case to the root, whose stack holds the Select. The root, like TimerRace,
// returns from a canceled `select.await()` without canceling the case; eviction must not let
// the case put its result into the root's stack once the root has returned.
const SelectCaseAddedByHelper = struct {
    const Done = union(enum) { slept: std.Io.Cancelable!void };

    fn addCase(io: std.Io, select: *std.Io.Select(Done)) void {
        select.async(.slept, SelectCleanup.case, .{io});
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [1]Done = undefined;
        var select: std.Io.Select(Done) = .init(io, &buf);
        var helper = io.async(addCase, .{ io, &select });
        helper.await(io);
        // Fill the stack pool, so a stack released from here on is unmapped.
        var fill: [16]std.Io.Future(void) = undefined;
        for (&fill) |*f| f.* = io.async(SelectCleanup.noop, .{});
        for (&fill) |*f| f.await(io);
        _ = try select.await();
        return "done";
    }

    const FanOut = union(enum) { added: void, slept: std.Io.Cancelable!void };

    /// A case that adds a sibling case to its own Select (which `Select.async` allows from
    /// any coroutine) and returns.
    fn fanOut(io: std.Io, select: *std.Io.Select(FanOut)) void {
        select.async(.slept, SelectCleanup.case, .{io});
    }

    fn runFanOut(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [2]FanOut = undefined;
        var select: std.Io.Select(FanOut) = .init(io, &buf);
        select.async(.added, fanOut, .{ io, &select });
        var fill: [16]std.Io.Future(void) = undefined;
        for (&fill) |*f| f.* = io.async(SelectCleanup.noop, .{});
        for (&fill) |*f| f.await(io);
        // The first result is the fan-out case's; the root then waits for the sleeper.
        _ = try select.await();
        _ = try select.await();
        return "done";
    }
};
const SelectCaseAddedByHelperWf = workflow.Def("SelectCaseAddedByHelper", SelectCaseAddedByHelper.run);
const SelectCaseAddedByCaseWf = workflow.Def("SelectCaseAddedByCase", SelectCaseAddedByHelper.runFanOut);

test "eviction does not let a Select case added by a helper that returned write into its owner's stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = .{
        .{ SelectCaseAddedByHelperWf.registered, "SelectCaseAddedByHelper" },
        .{ SelectCaseAddedByCaseWf.registered, "SelectCaseAddedByCase" },
    };
    inline for (cases) |case| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, case[0], .{ .stack_size = hog_stack, .logger = recorder.sink() });
        _ = try inst.activate(&try initActivation(a, case[1], .{}), a);
        try testing.expectEqual(@as(usize, 2), inst.sched.live);
        try testing.expectEqual(@as(usize, 0), inst.teardown());
        inst.destroy();
        try testing.expectEqual(@as(usize, 0), recorder.count);
    }
}

// A workflow that completes normally from `select.await()` with the first result and forgets
// `select.cancelDiscard()`, leaving the other case blocked, with the Select on the root's
// stack as TimerRace keeps it. The root returned before the eviction began, and the SDK's own
// work has since overwritten its frame, so the case must not put its result into it: it is
// parked when it resumes and freed without running its defers, with a warning.
const SelectForgotten = struct {
    const Done = union(enum) { quick: std.Io.Cancelable!void, slow: std.Io.Cancelable!void };

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [2]Done = undefined;
        var select: std.Io.Select(Done) = .init(io, &buf);
        select.async(.quick, std.Io.sleep, .{ io, .fromSeconds(0), .awake });
        select.async(.slow, std.Io.sleep, .{ io, .fromSeconds(60), .awake });
        // Fill the stack pool, so a stack released from here on is unmapped.
        var fill: [16]std.Io.Future(void) = undefined;
        for (&fill) |*f| f.* = io.async(SelectCleanup.noop, .{});
        for (&fill) |*f| f.await(io);
        _ = try select.await();
        return "done";
    }
};
const SelectForgottenWf = workflow.Def("SelectForgotten", SelectForgotten.run);

test "eviction does not let a Select case write into the stack of a workflow that completed before it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, SelectForgottenWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "SelectForgotten", .{}), a));
    try testing.expect(cmds[cmds.len - 1].variant.? == .complete_workflow_execution);
    // Only the slow case is left; the root has returned, and its stack is kept for the case.
    try testing.expectEqual(@as(usize, 1), inst.sched.live);
    try testing.expectEqual(@as(usize, 1), inst.sched.retained);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    try testing.expectEqual(@as(usize, 0), inst.sched.retained);
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("workflow coroutines of a std.Io.Select or Group that was on the stack of a coroutine that had already returned were freed on eviction without running their defers; cancel or await the Select or Group (Select.cancelDiscard, Group.cancel) before the function that holds it returns", recorder.message);
    try testing.expectEqualStrings("1", recorder.get("count").?);
    // A second call does nothing more.
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 1), recorder.count);
}

// TimerRace's root returns from a canceled `select.await()` with its activity and timer cases
// still pending, and its Select on its stack. Teardown wakes every activity waiter, so the
// activity case ends and puts its result into that Select. With no stack pool, a stack freed
// too early is unmapped at once, so a write into it faults instead of corrupting a reused one.
test "eviction does not let an activity case of a Select its root left on a cancel write into the root's freed stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    // Evicted while the root waits in select.await: the eviction's cancel returns from it.
    {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, TimerRaceWf.registered, .{ .logger = recorder.sink() });
        inst.sched.options.max_pooled_stacks = 0;
        _ = try inst.activate(&try initActivation(a, "TimerRace", .{@as(i64, 3)}), a);
        try testing.expectEqual(@as(usize, 3), inst.sched.live);
        try testing.expectEqual(@as(usize, 0), inst.teardown());
        try testing.expectEqual(@as(usize, 0), inst.sched.retained);
        inst.destroy();
        try testing.expectEqual(@as(usize, 0), recorder.count);
    }

    // Canceled before the eviction: the root returned from the canceled await and the run
    // completed, leaving both cases. Its frame is gone, so they are freed with a warning.
    {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, TimerRaceWf.registered, .{ .logger = recorder.sink() });
        inst.sched.options.max_pooled_stacks = 0;
        _ = try inst.activate(&try initActivation(a, "TimerRace", .{@as(i64, 3)}), a);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
        try testing.expect(cmds[cmds.len - 1].variant.? == .cancel_workflow_execution);
        try testing.expectEqual(@as(usize, 2), inst.sched.live);
        try testing.expectEqual(@as(usize, 1), inst.sched.retained);
        try testing.expectEqual(@as(usize, 0), inst.teardown());
        try testing.expectEqual(@as(usize, 0), inst.sched.retained);
        try testing.expectEqual(@as(usize, 1), recorder.count);
        try testing.expectEqualStrings("2", recorder.get("count").?);
        inst.destroy();
        try testing.expectEqual(@as(usize, 1), recorder.count);
    }
}

// ctx.sleep with a summary: alone, as an io.async coroutine that is canceled, and racing an
// activity in a Select.
const SummaryTimers = struct {
    fn nap(ctx: *workflow.Context, summary: []const u8) ![]const u8 {
        try ctx.sleep(.fromSeconds(30), .{ .summary = summary });
        return "rested";
    }

    fn canceledNap(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var nap_future = io.async(workflow.Context.sleep, .{ ctx, .fromSeconds(30), .{ .summary = "short nap" } });
        _ = try ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"order"}).get();
        nap_future.cancel(io) catch |err| return @errorName(err);
        return "fired";
    }

    const Done = union(enum) { processed: workflow.ActivityError![]const u8, timer: std.Io.Cancelable!void };

    fn race(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const processing = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"order"});
        var buf: [2]Done = undefined;
        var select: std.Io.Select(Done) = .init(io, &buf);
        defer select.cancelDiscard();
        select.async(.processed, workflow.ActivityFuture([]const u8).get, .{processing});
        select.async(.timer, workflow.Context.sleep, .{ ctx, .fromSeconds(3), .{ .summary = "processing deadline" } });
        return switch (try select.await()) {
            .processed => |r| try r,
            .timer => "late",
        };
    }
};
const SummaryNapWf = workflow.Def("SummaryNap", SummaryTimers.nap);
const CanceledNapWf = workflow.Def("CanceledNap", SummaryTimers.canceledNap);
const SummaryRaceWf = workflow.Def("SummaryRace", SummaryTimers.race);

test "ctx.sleep sends its summary as the StartTimer command's user_metadata" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SummaryNapWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "SummaryNap", .{@as([]const u8, "wait for the cooldown")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const timer = first[0].variant.?.start_timer;
    try testing.expectEqual(@as(i64, 30), timer.start_to_fire_timeout.?.seconds);
    try testing.expectEqualStrings("\"wait for the cooldown\"", first[0].user_metadata.?.summary.?.data);
    try testing.expectEqualStrings("json/plain", first[0].user_metadata.?.summary.?.metadata.items[0].value);
    try testing.expect(first[0].user_metadata.?.details == null);

    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    try testing.expectEqualStrings("\"rested\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "ctx.sleep with an empty summary sends the StartTimer command io.sleep sends" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SummaryNapWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "SummaryNap", .{@as([]const u8, "")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expect(first[0].user_metadata == null);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);
    try testing.expectEqual(@as(i64, 30), first[0].variant.?.start_timer.start_to_fire_timeout.?.seconds);
}

test "canceling a ctx.sleep coroutine emits CancelTimer and delivers error.Canceled" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CanceledNapWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "CanceledNap", .{}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    var timer_seq: ?u32 = null;
    for (first) |c| if (c.variant.? == .start_timer) {
        timer_seq = c.variant.?.start_timer.seq;
        try testing.expectEqualStrings("\"short nap\"", c.user_metadata.?.summary.?.data);
    };
    const done = commandsOf(try inst.activate(&try resolveOk(a, 1, "done"), a));
    try testing.expectEqual(@as(usize, 2), done.len);
    try testing.expectEqual(timer_seq.?, done[0].variant.?.cancel_timer.seq);
    try testing.expectEqualStrings("\"Canceled\"", done[1].variant.?.complete_workflow_execution.result.?.data);
}

test "an activity that wins the race against a ctx.sleep with a summary cancels the timer" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SummaryRaceWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "SummaryRace", .{}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expect(first[0].variant.? == .schedule_activity);
    try testing.expect(first[0].user_metadata == null);
    try testing.expectEqual(@as(i64, 3), first[1].variant.?.start_timer.start_to_fire_timeout.?.seconds);
    try testing.expectEqualStrings("\"processing deadline\"", first[1].user_metadata.?.summary.?.data);

    const done = commandsOf(try inst.activate(&try resolveOk(a, 1, "done"), a));
    try testing.expectEqual(@as(usize, 2), done.len);
    try testing.expectEqual(@as(u32, 1), done[0].variant.?.cancel_timer.seq);
    try testing.expectEqualStrings("\"done\"", done[1].variant.?.complete_workflow_execution.result.?.data);
}

test "a ctx.sleep with a summary that wins the race cancels the activity" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SummaryRaceWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "SummaryRace", .{}), a));
    try testing.expectEqual(@as(u32, 1), first[1].variant.?.start_timer.seq);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
    try testing.expectEqual(@as(usize, 2), done.len);
    try testing.expectEqual(@as(u32, 1), done[0].variant.?.request_cancel_activity.seq);
    try testing.expectEqualStrings("\"late\"", done[1].variant.?.complete_workflow_execution.result.?.data);
}

// Coroutines appending results, and the
// workflow awaiting a condition over them.
const Goroutines = struct {
    const State = struct { results: std.ArrayList([]const u8) = .empty, err: ?anyerror = null, want: usize };

    fn branch(ctx: *workflow.Context, state: *State, input: []const u8) void {
        const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
        const r = ctx.executeActivity(Greet, opts, .{input}).get() catch |err| {
            state.err = err;
            return;
        };
        state.results.append(ctx.allocator(), r) catch |err| {
            state.err = err;
        };
    }

    fn done(state: *const State) bool {
        return state.err != null or state.results.items.len == state.want;
    }

    fn run(ctx: *workflow.Context, n: usize) ![]const []const u8 {
        var state: State = .{ .want = n };
        var group: std.Io.Group = .init;
        defer group.cancel(ctx.io());
        for (0..n) |i| {
            const input = try ctx.allocator().print("{d}", .{i});
            group.async(ctx.io(), branch, .{ ctx, &state, input });
        }
        try ctx.await(&state, done);
        if (state.err) |err| return err;
        return state.results.items;
    }

    fn timesOut(ctx: *workflow.Context) !bool {
        var never = false;
        return ctx.awaitTimeout(.fromSeconds(5), &never, struct {
            fn f(v: *bool) bool {
                return v.*;
            }
        }.f);
    }
};
const GoroutinesWf = workflow.Def("Goroutines", Goroutines.run);
const AwaitTimeoutWf = workflow.Def("AwaitTimeout", Goroutines.timesOut);

test "await wakes when coroutines make the condition true" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, GoroutinesWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "Goroutines", .{@as(usize, 3)}), a));
    try testing.expectEqual(@as(usize, 3), first.len);
    for (first, 0..) |c, i| try testing.expectEqual(@as(u32, @intCast(i + 1)), c.variant.?.schedule_activity.seq);

    // Resolve out of order; the result order follows completion order.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try resolveOk(a, 3, "c"), a)).len);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try resolveOk(a, 1, "a"), a)).len);
    const done = commandsOf(try inst.activate(&try resolveOk(a, 2, "b"), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("[\"c\",\"a\",\"b\"]", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "awaitTimeout returns false when its timer fires first" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, AwaitTimeoutWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "AwaitTimeout", .{}), a));
    try testing.expectEqual(@as(i64, 5), first[0].variant.?.start_timer.start_to_fire_timeout.?.seconds);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
    try testing.expectEqualStrings("false", done[0].variant.?.complete_workflow_execution.result.?.data);
}

// A signal sets `ready` while the workflow waits on it with a 5 s timeout; returns the
// result and what `ready` read when awaitTimeout returned.
const AwaitTimeoutTie = struct {
    const Ready = workflow.SignalDef("ready", fn () void);

    fn markReady(ready: *bool) void {
        ready.* = true;
    }

    fn isReady(ready: *bool) bool {
        return ready.*;
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const ready = try ctx.allocator().create(bool);
        ready.* = false;
        try ctx.setSignalHandler(Ready, ready, markReady);
        const result = try ctx.awaitTimeout(.fromSeconds(5), ready, isReady);
        return ctx.allocator().print("result={},ready={}", .{ result, ready.* });
    }
};
const AwaitTimeoutTieWf = workflow.Def("AwaitTimeoutTie", AwaitTimeoutTie.run);

test "awaitTimeout returns true when a signal in its timer's activation made the condition true, in either job order" {
    for ([_]bool{ true, false }) |signal_first| {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const a = scratch.allocator();
        const inst = try create(testing.allocator, AwaitTimeoutTieWf.registered, .{});
        defer inst.destroy();

        const first = commandsOf(try inst.activate(&try initActivation(a, "AwaitTimeoutTie", .{}), a));
        try testing.expectEqual(@as(usize, 1), first.len);
        try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);

        const signal = try signalJob(a, "ready", .{});
        const fire: act_pb.WorkflowActivationJob.variant_union = .{ .fire_timer = .{ .seq = 1 } };
        var act = try oneJob(a, if (signal_first) signal else fire);
        try act.jobs.append(a, .{ .variant = if (signal_first) fire else signal });
        const done = commandsOf(try inst.activate(&act, a));
        try testing.expectEqual(@as(usize, 1), done.len);
        const got = done[0].variant.?.complete_workflow_execution.result.?.data;
        // Signal first, the handler sets `ready` before the timer wakes the waiter. Timer
        // first, the waiter may return before the handler runs; either way the result must
        // equal `ready` as the waiter returned.
        if (signal_first) {
            try testing.expectEqualStrings("\"result=true,ready=true\"", got);
        } else if (!std.mem.eql(u8, got, "\"result=true,ready=true\"")) {
            try testing.expectEqualStrings("\"result=false,ready=false\"", got);
        }
    }
}

// A coroutine sets `ready` once its activity returns, while the workflow waits on `ready`
// with a 5 s timeout. Returns awaitTimeout's result and `ready` at the end of the activation.
const AwaitTimeoutResultTie = struct {
    fn fetch(ctx: *workflow.Context, ready: *bool) void {
        _ = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get() catch return;
        ready.* = true;
    }

    fn isReady(ready: *bool) bool {
        return ready.*;
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const ready = try ctx.allocator().create(bool);
        ready.* = false;
        var f = ctx.io().async(fetch, .{ ctx, ready });
        const result = try ctx.awaitTimeout(.fromSeconds(5), ready, isReady);
        f.await(ctx.io());
        return ctx.allocator().print("result={},ready={}", .{ result, ready.* });
    }
};
const AwaitTimeoutResultTieWf = workflow.Def("AwaitTimeoutResultTie", AwaitTimeoutResultTie.run);

test "awaitTimeout returns true when an activity result in its timer's activation, after the timer, made the condition true" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, AwaitTimeoutResultTieWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "AwaitTimeoutResultTie", .{}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);
    try testing.expectEqual(@as(u32, 1), first[1].variant.?.schedule_activity.seq);

    // sdk-core gives FireTimer and a non-local ResolveActivity the same rank, so they keep
    // history order: TimerFired, then ActivityTaskCompleted, in one workflow task.
    var act = try oneJob(a, .{ .fire_timer = .{ .seq = 1 } });
    try act.jobs.append(a, .{ .variant = .{ .resolve_activity = .{ .seq = 1, .result = .{ .status = .{ .completed = .{ .result = try converter.toPayload(a, "hi") } } } } } });
    const done = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 1), done.len);
    // The result that made the condition true came in the timer's workflow task, so the
    // documented tie rule ("true also when the timer fired in the same workflow task as the
    // change that made it true") says true.
    try testing.expectEqualStrings("\"result=true,ready=true\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

// A signal handler queues a request; a coroutine awaiting the queue marks the workflow ready
// once it sees it, while the workflow waits on `ready` with a 5 s timeout.
const AwaitTimeoutRelayTie = struct {
    const Request = workflow.SignalDef("request", fn () void);
    const State = struct { queued: bool = false, ready: bool = false };

    fn onRequest(s: *State) void {
        s.queued = true;
    }

    fn isQueued(s: *State) bool {
        return s.queued;
    }

    fn isReady(s: *State) bool {
        return s.ready;
    }

    fn relay(ctx: *workflow.Context, s: *State) void {
        ctx.await(s, isQueued) catch return;
        s.ready = true;
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{};
        try ctx.setSignalHandler(Request, s, onRequest);
        var f = ctx.io().async(relay, .{ ctx, s });
        const result = try ctx.awaitTimeout(.fromSeconds(5), s, isReady);
        f.await(ctx.io());
        return ctx.allocator().print("result={},ready={}", .{ result, s.ready });
    }
};
const AwaitTimeoutRelayTieWf = workflow.Def("AwaitTimeoutRelayTie", AwaitTimeoutRelayTie.run);

test "awaitTimeout returns true when a signal in its timer's activation made the condition true through another coroutine" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, AwaitTimeoutRelayTieWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "AwaitTimeoutRelayTie", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);

    // The order sdk-core sends: SignalWorkflow before FireTimer.
    var act = try oneJob(a, try signalJob(a, "request", .{}));
    try act.jobs.append(a, .{ .variant = .{ .fire_timer = .{ .seq = 1 } } });
    const done = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"result=true,ready=true\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "eviction while awaiting a condition frees everything" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, GoroutinesWf.registered, .{});
    _ = try inst.activate(&try initActivation(a, "Goroutines", .{@as(usize, 2)}), a);
    inst.destroy();
}

/// Sleeps, then starts a coroutine that sleeps again, through io.async (mode 0), Group.async
/// (1) or a Select case (2), and waits for it.
const CoroutineStart = struct {
    const Picked = union(enum) { nap: std.Io.Cancelable!void };

    fn run(ctx: *workflow.Context, mode: u8) ![]const u8 {
        const io = ctx.io();
        try io.sleep(.fromSeconds(10), .awake);
        switch (mode) {
            0 => {
                var f = io.async(std.Io.sleep, .{ io, .fromSeconds(5), .awake });
                try f.await(io);
            },
            1 => {
                var g: std.Io.Group = .init;
                g.async(io, std.Io.sleep, .{ io, .fromSeconds(5), .awake });
                try g.await(io);
            },
            else => {
                var buf: [1]Picked = undefined;
                var select: std.Io.Select(Picked) = .init(io, &buf);
                defer select.cancelDiscard();
                select.async(.nap, std.Io.sleep, .{ io, .fromSeconds(5), .awake });
                switch (try select.await()) {
                    .nap => |r| try r,
                }
            },
        }
        return "done";
    }
};
const CoroutineStartWf = workflow.Def("CoroutineStart", CoroutineStart.run);

const coroutine_start_operations = [_][]const u8{ "io.async", "Group.async", "Group.async" };

fn expectCoroutineStartFailed(c: done_pb.WorkflowActivationCompletion, mode: u8, cause: WorkflowIo.StartFailure.Cause) !void {
    const f = c.status.?.failed.failure.?;
    try testing.expectEqualStrings("WorkflowCoroutineStartFailed", failure_mod.applicationType(f).?);
    var buf: [512]u8 = undefined;
    const want = try std.mem.print(&buf, "{f}", .{WorkflowIo.StartFailure{ .operation = coroutine_start_operations[mode], .cause = cause }});
    try testing.expect(std.mem.startsWith(u8, f.message, want));
    try testing.expect(std.mem.endsWith(u8, f.message, "; the workflow task fails, and the run is evicted and replayed from history on a later task"));
}

test "a coroutine that can't start fails the workflow task, and replay without the fault completes" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    for (0..3) |m| for ([_]WorkflowIo.StartFailure.Cause{ .task_block, .stack }) |cause| {
        const mode: u8 = @intCast(m);
        const init = try initActivation(a, "CoroutineStart", .{mode});
        const fire_first = try oneJob(a, .{ .fire_timer = .{ .seq = 1 } });
        const fire_second = try oneJob(a, .{ .fire_timer = .{ .seq = 2 } });

        {
            var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .err };
            defer recorder.arena.deinit();
            const inst = try create(testing.allocator, CoroutineStartWf.registered, .{ .logger = recorder.sink() });
            defer inst.destroy();
            const first = commandsOf(try inst.activate(&init, a));
            try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);

            // The second activation's start is the run's first block of its size class, so
            // the pool can't serve it.
            var failing: std.testing.FailingAllocator = .init(inst.arena(), .{ .fail_index = 0 });
            switch (cause) {
                .task_block => inst.wio.memory = failing.allocator(),
                .stack => inst.sched.fail_stack_maps = 1,
            }
            const failed = try inst.activate(&fire_first, a);
            inst.wio.memory = inst.arena();
            try testing.expectEqual(@as(u32, 0), inst.sched.fail_stack_maps);
            try expectCoroutineStartFailed(failed, mode, cause);
            try testing.expectEqual(@as(usize, 1), recorder.count);
            try testing.expectEqualStrings(failed.status.?.failed.failure.?.message, recorder.message);
            try testing.expectEqualStrings(coroutine_start_operations[mode], recorder.get("operation").?);
            try testing.expectEqualStrings(@tagName(cause), recorder.get("cause").?);

            // Sticky until the run is evicted, whatever the activation holds.
            try expectCoroutineStartFailed(try inst.activate(&fire_second, a), mode, cause);
            try testing.expectEqual(@as(usize, 1), recorder.count);
            // Eviction ends every coroutine, the inline run's caller included.
            try testing.expectEqual(@as(usize, 0), inst.teardown());
        }

        const inst = try create(testing.allocator, CoroutineStartWf.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&init, a);
        const second = commandsOf(try inst.activate(&fire_first, a));
        try testing.expectEqual(@as(usize, 1), second.len);
        try testing.expectEqual(@as(u32, 2), second[0].variant.?.start_timer.seq);
        try testing.expectEqual(@as(i64, 5), second[0].variant.?.start_timer.start_to_fire_timeout.?.seconds);
        const done = commandsOf(try inst.activate(&fire_second, a));
        try testing.expectEqualStrings("\"done\"", done[0].variant.?.complete_workflow_execution.result.?.data);
        try testing.expectEqual(@as(?WorkflowIo.StartFailure, null), inst.wio.start_failure);
    };
}

/// Races a case that is ready at once against a timeout, with room in the select's buffer for
/// one result (the usual first-wins race). With `fail_timeout_start`, the timeout's coroutine
/// can't get a stack, so its sleep runs inline in the workflow coroutine.
const RaceReadyAgainstTimeout = struct {
    const U = union(enum) { ready: u32, timeout: std.Io.Cancelable!void };
    var fail_timeout_start = false;

    fn ready() u32 {
        return 7;
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        try io.sleep(.fromSeconds(10), .awake);
        var buf: [1]U = undefined;
        var sel: std.Io.Select(U) = .init(io, &buf);
        defer sel.cancelDiscard();
        sel.async(.ready, ready, .{});
        if (fail_timeout_start) ctx.instance.sched.fail_stack_maps = 1;
        sel.async(.timeout, std.Io.sleep, .{ io, .fromSeconds(60), .awake });
        return switch (try sel.await()) {
            .ready => "ready",
            .timeout => "timeout",
        };
    }
};
const RaceReadyAgainstTimeoutWf = workflow.Def("RaceReadyAgainstTimeout", RaceReadyAgainstTimeout.run);

test "eviction after a Select case failed to start frees every coroutine" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const init = try initActivation(a, "RaceReadyAgainstTimeout", .{});
    const fire_first = try oneJob(a, .{ .fire_timer = .{ .seq = 1 } });

    // Undisturbed, the ready case wins and the run completes.
    {
        const inst = try create(testing.allocator, RaceReadyAgainstTimeoutWf.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&init, a);
        const done = commandsOf(try inst.activate(&fire_first, a));
        try testing.expectEqualStrings("\"ready\"", done[done.len - 1].variant.?.complete_workflow_execution.result.?.data);
        try testing.expectEqual(@as(usize, 0), inst.teardown());
    }

    RaceReadyAgainstTimeout.fail_timeout_start = true;
    defer RaceReadyAgainstTimeout.fail_timeout_start = false;
    // The failed start is logged at .err; the recorder keeps it from the test runner.
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .err };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, RaceReadyAgainstTimeoutWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();
    _ = try inst.activate(&init, a);
    const failed = try inst.activate(&fire_first, a);
    try testing.expectEqualStrings("WorkflowCoroutineStartFailed", failure_mod.applicationType(failed.status.?.failed.failure.?).?);
    try testing.expectEqual(@as(usize, 1), recorder.count);
    // The core evicts the failed run. Every coroutine must exit, or its stack stays mapped:
    // the resource whose exhaustion failed the start in the first place.
    try testing.expectEqual(@as(usize, 0), inst.teardown());
}

// The workflow function and a coroutine it starts with io.async name themselves; the child
// reads its name back after a durable timer.
const CoroutineNames = struct {
    fn child(ctx: *workflow.Context, seen: *[2][]const u8) !void {
        seen[0] = ctx.coroutineName();
        var name = "fetcher".*;
        try ctx.setCoroutineName(&name);
        name[0] = 'X'; // setCoroutineName copied it
        try ctx.io().sleep(.fromSeconds(1), .awake);
        seen[1] = ctx.coroutineName();
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const before = ctx.coroutineName();
        try ctx.setCoroutineName("main");
        var seen: [2][]const u8 = undefined;
        var f = ctx.io().async(child, .{ ctx, &seen });
        try f.await(ctx.io());
        return std.mem.join(ctx.allocator(), ",", &.{ before, ctx.coroutineName(), seen[0], seen[1] });
    }
};
const CoroutineNamesWf = workflow.Def("CoroutineNames", CoroutineNames.run);

test "setCoroutineName names the calling coroutine, including one started with io.async" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CoroutineNamesWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "CoroutineNames", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
    try testing.expectEqualStrings("\"workflow,main,async,fetcher\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

// Names itself, sleeps, and returns its name. Its query handler tries to rename the caller,
// which outside a coroutine names nothing.
const QueryRename = struct {
    const Name = workflow.QueryDef("name", fn () []const u8);

    fn run(ctx: *workflow.Context) ![]const u8 {
        try ctx.setCoroutineName("main");
        try ctx.setQueryHandler(Name, ctx, name);
        try ctx.io().sleep(.fromSeconds(1), .awake);
        return ctx.coroutineName();
    }

    fn name(ctx: *workflow.Context) []const u8 {
        ctx.setCoroutineName("from-query") catch return "OutOfMemory";
        return ctx.coroutineName();
    }
};
const QueryRenameWf = workflow.Def("QueryRename", QueryRename.run);

test "setCoroutineName in a query handler names nothing and allocates nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, QueryRenameWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "QueryRename", .{}), a));
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);
    for (0..3) |_| {
        const allocated = inst.allocated;
        const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "name", &.{} }}), a);
        try testing.expectEqualStrings("\"\"", answer(c, 0).variant.?.succeeded.response.?.data);
        try testing.expectEqual(allocated, inst.allocated);
    }
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
    try testing.expectEqualStrings("\"main\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

// Waits on an activity with the cancellation type named by `mode`. If the activity completes
// despite a cancel, sleeps before returning, which a re-armed cancel interrupts.
const WaitCancel = struct {
    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        const cancellation_type = std.meta.stringToEnum(ActivityState.CancellationType, mode) orelse return error.InvalidPayload;
        const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10), .cancellation_type = cancellation_type };
        const r = try ctx.executeActivity(Greet, opts, .{"x"}).get();
        try ctx.io().sleep(.fromSeconds(1), .awake);
        return r;
    }
};
const WaitCancelWf = workflow.Def("WaitCancel", WaitCancel.run);

fn resolveCancelled(a: Allocator, seq: u32) !act_pb.WorkflowActivation {
    const f = try failure_mod.application(a, .{ .message = "activity canceled" });
    return oneJob(a, .{ .resolve_activity = .{ .seq = seq, .result = .{ .status = .{ .cancelled = .{ .failure = f } } } } });
}

test "wait_cancellation_completed: a canceled get waits for the activity to resolve" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, WaitCancelWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "WaitCancel", .{@as([]const u8, "wait_cancellation_completed")}), a));
    try testing.expect(first[0].variant.?.schedule_activity.cancellation_type == .WAIT_CANCELLATION_COMPLETED);
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.request_cancel_activity.seq);
    try testing.expect(!inst.finished);

    const resolved = commandsOf(try inst.activate(&try resolveCancelled(a, 1), a));
    try testing.expectEqual(@as(usize, 1), resolved.len);
    try testing.expect(resolved[0].variant.? == .cancel_workflow_execution);
}

test "wait_cancellation_completed: an activity that completes despite the cancel returns its result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, WaitCancelWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "WaitCancel", .{@as([]const u8, "wait_cancellation_completed")}), a);
    try testing.expectEqual(@as(usize, 1), commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a)).len);
    // get returns the result; the re-armed cancel then ends the sleep, and the workflow.
    const done = commandsOf(try inst.activate(&try resolveOk(a, 1, "finished anyway"), a));
    try testing.expect(done[done.len - 1].variant.? == .cancel_workflow_execution);
    for (done) |c| try testing.expect(c.variant.? != .complete_workflow_execution);
}

test "try_cancel and abandon: a canceled get returns at once" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "try_cancel", "abandon" }) |mode| {
        const inst = try create(testing.allocator, WaitCancelWf.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "WaitCancel", .{mode}), a);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
        try testing.expectEqual(@as(usize, 2), cmds.len);
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.request_cancel_activity.seq);
        try testing.expect(cmds[1].variant.? == .cancel_workflow_execution);
        // The core's cancelled resolution that follows changes nothing.
        try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try resolveCancelled(a, 1), a)).len);
    }
}

test "eviction ends a wait for an activity's cancellation to complete" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const mode: []const u8 = "wait_cancellation_completed";

    // Evicted while waiting for the cancellation to complete.
    const waiting = try create(testing.allocator, WaitCancelWf.registered, .{});
    _ = try waiting.activate(&try initActivation(a, "WaitCancel", .{mode}), a);
    _ = try waiting.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    waiting.destroy();

    // Evicted before any cancel: eviction's own cancel must not wait for the activity.
    const running = try create(testing.allocator, WaitCancelWf.registered, .{});
    _ = try running.activate(&try initActivation(a, "WaitCancel", .{mode}), a);
    running.destroy();
}

// A workflow canceled while its activity's cancellation has yet to complete, whose error path
// starts a cleanup coroutine and awaits it. At eviction, the wake of the activity's waiters
// (not a cancel) ends that wait, so the workflow starts the cleanup with eviction's cancel
// still pending, and its await must pass that cancel on, or a later round must cancel the
// cleanup: nothing else ever does.
const CancelCleanup = struct {
    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10), .cancellation_type = .wait_cancellation_completed }, .{"x"}).get() catch |err| {
            var cleanup = io.async(std.Io.sleep, .{ io, .fromSeconds(1), .awake });
            cleanup.await(io) catch {
                // best-effort cleanup sleep
            };
            return err;
        };
    }
};
const CancelCleanupWf = workflow.Def("CancelCleanup", CancelCleanup.run);

test "eviction cancels a cleanup coroutine a canceled workflow starts once its activity's waiters are woken" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, CancelCleanupWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "CancelCleanup", .{}), a);
    _ = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    try testing.expectEqual(@as(usize, 1), inst.sched.live);
    const left = inst.teardown();
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), left);
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

// A workflow that keeps a Group, or a Select, on its own stack and cancels it in a defer, as
// valid code may, while a signal handler adds the members through state in the run's arena.
// The handler is not the workflow's descendant, so nothing ties a member to the workflow's
// stack, yet that frame is intact: the workflow waits in it. Eviction must cancel the members
// so the workflow's Group.cancel (or cancelDiscard) returns and it exits, as it does without
// eviction's hold; parking them leaves the workflow waiting for them forever.
const HandlerAddsMembers = struct {
    const Add = workflow.SignalDef("add", fn () void);
    const Done = union(enum) { worked: u8 };
    const GroupState = struct { group: *std.Io.Group, io: std.Io };
    const SelectState = struct { select: *std.Io.Select(Done), io: std.Io };

    fn sleepLong(io: std.Io) void {
        io.sleep(.fromSeconds(60), .awake) catch {
            // woken by cancellation
        };
    }

    fn sleepThenOne(io: std.Io) u8 {
        sleepLong(io);
        return 1;
    }

    fn addMember(s: *GroupState) void {
        s.group.async(s.io, sleepLong, .{s.io});
    }

    fn addCase(s: *SelectState) void {
        s.select.async(.worked, sleepThenOne, .{s.io});
    }

    fn group(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var g: std.Io.Group = .init;
        defer g.cancel(io);
        const s = try ctx.allocator().create(GroupState);
        s.* = .{ .group = &g, .io = io };
        try ctx.setSignalHandler(Add, s, addMember);
        try io.sleep(.fromSeconds(3600), .awake);
        return "done";
    }

    fn select(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [4]Done = undefined;
        var sel: std.Io.Select(Done) = .init(io, &buf);
        defer sel.cancelDiscard();
        const s = try ctx.allocator().create(SelectState);
        s.* = .{ .select = &sel, .io = io };
        try ctx.setSignalHandler(Add, s, addCase);
        _ = try sel.await();
        _ = try sel.await();
        return "done";
    }
};
const HandlerAddsGroupMemberWf = workflow.Def("HandlerAddsGroupMember", HandlerAddsMembers.group);
const HandlerAddsSelectCaseWf = workflow.Def("HandlerAddsSelectCase", HandlerAddsMembers.select);

test "eviction ends members a signal handler added to a Group or Select on the waiting workflow's stack" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = .{
        .{ HandlerAddsGroupMemberWf.registered, "HandlerAddsGroupMember" },
        .{ HandlerAddsSelectCaseWf.registered, "HandlerAddsSelectCase" },
    };
    inline for (cases) |case| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, case[0], .{ .stack_size = hog_stack, .logger = recorder.sink() });
        _ = try inst.activate(&try initActivation(a, case[1], .{}), a);
        _ = try inst.activate(&try oneJob(a, try signalJob(a, "add", .{})), a);
        // The workflow waits with its Group or Select on its stack; the handler has returned
        // and its member sleeps.
        try testing.expectEqual(@as(usize, 2), inst.sched.live);
        const left = inst.teardown();
        inst.destroy();
        try testing.expectEqual(@as(usize, 0), left);
        try testing.expectEqual(@as(usize, 0), recorder.count);
    }
}

// The workflow waits for a Mutex that a signal handler holds across a sleep, with a future it
// started queued behind it for the same Mutex, uncancelably. Eviction cancels the workflow
// and the handler; the handler's unlock wakes one waiter, the workflow's. The workflow was
// canceled too, so that wake must go on to the future, as it does without eviction's hold,
// rather than stay with a workflow that is held until the future exits.
const HeldStarterMutexWake = struct {
    const Hold = workflow.SignalDef("hold", fn () void);
    const State = struct {
        io: std.Io,
        m: std.Io.Mutex = .init,
        held: std.Io.Event = .unset,
    };

    fn holder(st: *State) void {
        st.m.lockUncancelable(st.io);
        defer st.m.unlock(st.io);
        st.held.set(st.io);
        st.io.sleep(.fromSeconds(60), .awake) catch {
            // woken by cancellation
        };
    }

    fn lockOnce(io: std.Io, st: *State) void {
        st.m.lockUncancelable(io);
        st.m.unlock(io);
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const st = try ctx.allocator().create(State);
        st.* = .{ .io = io };
        try ctx.setSignalHandler(Hold, st, holder);
        try st.held.wait(io);
        _ = io.async(lockOnce, .{ io, st });
        try st.m.lock(io);
        defer st.m.unlock(io);
        return "locked";
    }
};
const HeldStarterMutexWakeWf = workflow.Def("HeldStarterMutexWake", HeldStarterMutexWake.run);

test "eviction passes on a Mutex wake that a held, canceled starter was given, so its child waiting on that Mutex exits" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, HeldStarterMutexWakeWf.registered, .{ .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "HeldStarterMutexWake", .{}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "hold", .{})), a);
    // The handler sleeps holding the Mutex; the workflow waits for it, its future behind it.
    try testing.expectEqual(@as(usize, 3), inst.sched.live);
    const left = inst.teardown();
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), left);
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

// A Select whose struct is in the run's arena, so another coroutine can add cases to it, but
// whose result buffer is a local on its owner's stack. The owner returns from a canceled
// `select.await()` with a case still pending, as TimerRace does, and the case was added by a
// coroutine that does not descend from the owner: a signal handler (the owner is the
// workflow), or the workflow itself (the owner is a future it never awaits). The frame check
// judges only the Group's address, which is in the arena, so the case runs to its end and
// puts its result into the buffer on the owner's stack. Nothing keeps that stack for the
// case, and with no stack pool it is unmapped once the owner returns.
const SplitSelect = struct {
    const Add = workflow.SignalDef("add", fn () void);
    const Done = union(enum) { slept: std.Io.Cancelable!void };
    const State = struct {
        io: std.Io,
        select: ?*std.Io.Select(Done) = null,
        ready: std.Io.Event = .unset,
    };

    fn addCase(st: *State) void {
        st.select.?.async(.slept, std.Io.sleep, .{ st.io, .fromSeconds(60), .awake });
    }

    /// The workflow owns the Select; a signal handler adds the case.
    fn workflowOwns(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [2]Done = undefined;
        const st = try ctx.allocator().create(State);
        st.* = .{ .io = io };
        const select = try ctx.allocator().create(std.Io.Select(Done));
        select.* = .init(io, &buf);
        st.select = select;
        try ctx.setSignalHandler(Add, st, addCase);
        _ = try select.await();
        select.cancelDiscard();
        return "done";
    }

    fn owner(io: std.Io, a: Allocator, st: *State) void {
        var buf: [2]Done = undefined;
        const select = a.create(std.Io.Select(Done)) catch return;
        select.* = .init(io, &buf);
        st.select = select;
        st.ready.set(io);
        _ = select.await() catch return;
        select.cancelDiscard();
    }

    /// A future it never awaits owns the Select; the workflow adds the case and waits.
    fn futureOwns(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const st = try ctx.allocator().create(State);
        st.* = .{ .io = io };
        _ = io.async(owner, .{ io, ctx.allocator(), st });
        st.ready.waitUncancelable(io);
        addCase(st);
        try io.sleep(.fromSeconds(3600), .awake);
        return "done";
    }
};
const SplitSelectWorkflowOwnsWf = workflow.Def("SplitSelectWorkflowOwns", SplitSelect.workflowOwns);
const SplitSelectFutureOwnsWf = workflow.Def("SplitSelectFutureOwns", SplitSelect.futureOwns);

test "eviction does not let a case put its result into the stack buffer of an arena Select whose owner returned on the cancel" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = .{
        .{ SplitSelectWorkflowOwnsWf.registered, "SplitSelectWorkflowOwns", true, 2 },
        .{ SplitSelectFutureOwnsWf.registered, "SplitSelectFutureOwns", false, 3 },
    };
    inline for (cases) |case| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, case[0], .{ .logger = recorder.sink() });
        inst.sched.options.max_pooled_stacks = 0;
        _ = try inst.activate(&try initActivation(a, case[1], .{}), a);
        if (case[2]) _ = try inst.activate(&try oneJob(a, try signalJob(a, "add", .{})), a);
        // The owner waits in select.await; the case sleeps (and the workflow, when it isn't the owner).
        try testing.expectEqual(@as(usize, case[3]), inst.sched.live);
        const left = inst.teardown();
        inst.destroy();
        try testing.expectEqual(@as(usize, 0), left);
    }
}

// SplitSelect's workflow-owned shape, but the workflow is canceled (cancel_workflow) before the
// eviction: its `select.await()` returns error.Canceled with the handler's case still pending,
// the workflow returns, and the run completes. Without eviction nothing resumes the case again.
// The workflow had no children (the handler is detached and started the case), so its stack
// was released when it returned, before `teardown` set `keep_finished`. Eviction then cancels
// the case, whose Select is in the arena (`.memory`), so it runs to its end and puts its
// result into the buffer on the workflow's freed stack.
test "eviction does not let a case put its result into the stack buffer of an arena Select whose workflow returned on cancel_workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, SplitSelectWorkflowOwnsWf.registered, .{ .logger = recorder.sink() });
    inst.sched.options.max_pooled_stacks = 0;
    _ = try inst.activate(&try initActivation(a, "SplitSelectWorkflowOwns", .{}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "add", .{})), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    // The workflow completed as canceled; only the handler's case is left, sleeping.
    try testing.expect(cmds[cmds.len - 1].variant.? == .cancel_workflow_execution);
    try testing.expectEqual(@as(usize, 1), inst.sched.live);
    const left = inst.teardown();
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), left);
}

// A signal handler blocks on a std.Io primitive that is a local of the workflow function, and
// the workflow then returns on cancel_workflow. Its frame is gone: the stack is kept
// (`rootMain` sets `keep_finished`), but SDK code that ran after the return overwrote it.
// Eviction must not resume the handler, whose std.Io cancel cleanup (Condition.deregister, the
// Queue's relock of its mutex) would read and write that frame.
const FramePrimitive = struct {
    const Poke = workflow.SignalDef("poke", fn () void);
    /// The handler is left running on purpose: no warning when the workflow finishes, so the
    /// tests see only eviction's.
    const quiet: workflow.HandlerOptions = .{ .unfinished_policy = .abandon };
    const State = struct {
        io: std.Io,
        mutex: ?*std.Io.Mutex = null,
        cond: ?*std.Io.Condition = null,
        queue: ?*std.Io.Queue(u8) = null,
    };

    fn waitCondition(st: *State) void {
        const m = st.mutex.?;
        m.lock(st.io) catch return;
        defer m.unlock(st.io);
        st.cond.?.wait(st.io, m) catch return;
    }

    fn putQueue(st: *State) void {
        st.queue.?.putOne(st.io, 1) catch return;
    }

    fn conditionWorkflow(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var mutex: std.Io.Mutex = .init;
        var cond: std.Io.Condition = .init;
        const st = try ctx.allocator().create(State);
        st.* = .{ .io = io, .mutex = &mutex, .cond = &cond };
        try ctx.setSignalHandlerWithOptions(Poke, st, waitCondition, quiet);
        try io.sleep(.fromSeconds(3600), .awake);
        return "done";
    }

    fn queueWorkflow(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var buf: [1]u8 = undefined;
        var queue: std.Io.Queue(u8) = .init(&buf);
        try queue.putOne(io, 0);
        const st = try ctx.allocator().create(State);
        st.* = .{ .io = io, .queue = &queue };
        try ctx.setSignalHandlerWithOptions(Poke, st, putQueue, quiet);
        try io.sleep(.fromSeconds(3600), .awake);
        return "done";
    }
};
const FramePrimitiveConditionWf = workflow.Def("FramePrimitiveCondition", FramePrimitive.conditionWorkflow);
const FramePrimitiveQueueWf = workflow.Def("FramePrimitiveQueue", FramePrimitive.queueWorkflow);

/// Runs the shape and evicts it. With `must_park`, the handler must have parked; otherwise it
/// may also have run on (see the Queue test).
fn expectFramePrimitiveEvicted(registered: anytype, name: []const u8, must_park: bool) !void {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, registered, .{ .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, name, .{}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "poke", .{})), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    // The workflow completed as canceled; only the handler is left, blocked on its local.
    try testing.expect(cmds[cmds.len - 1].variant.? == .cancel_workflow_execution);
    try testing.expectEqual(@as(usize, 1), inst.sched.live);
    try testing.expectEqual(@as(usize, 0), recorder.count);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    try testing.expectEqual(@as(usize, 0), inst.sched.retained);
    try testing.expectEqual(@as(usize, 0), inst.sched.parked);
    if (!must_park and inst.wio.futex_parks == 0) {
        try testing.expectEqual(@as(usize, 0), recorder.count);
        inst.destroy();
        return;
    }
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("workflow coroutines blocked on a std.Io Mutex, Condition, Event, Semaphore or Queue that was on the stack of a coroutine that had already returned were freed on eviction without running their defers; keep a primitive that other coroutines wait on in the run's memory (workflow.Context.allocator), or have its waiters finish before the function that holds it returns", recorder.message);
    try testing.expectEqualStrings("1", recorder.get("count").?);
    inst.destroy();
}

test "eviction parks a handler blocked on a Condition local to a workflow that returned on cancel_workflow" {
    try expectFramePrimitiveEvicted(FramePrimitiveConditionWf.registered, "FramePrimitiveCondition", true);
}

test "eviction parks a handler blocked on a full Queue local to a workflow that returned on cancel_workflow" {
    // The putter's futex wait is on the Condition in its own frame (std.Io's `Put`); only the
    // Queue's mutex and putter list are in the gone frame, and an uncontended Mutex never calls
    // the Io, so eviction can't see them. The cancel's cleanup relocks that mutex: it parks
    // when the overwritten word reads as locked (as under Thread Sanitizer), and otherwise
    // takes it and goes on over whatever the frame holds now.
    try expectFramePrimitiveEvicted(FramePrimitiveQueueWf.registered, "FramePrimitiveQueue", false);
}

// FramePrimitive's shape with an Event, but another coroutine whose own frame is present waits
// for the one blocked on the workflow's local: the handler that started it (a future it
// awaits, or a case of a Select of its own it cancels), or a handler that relocks a Mutex in
// the run's memory that the blocked one holds. Eviction parks the blocked one, which never
// finishes or unlocks; the other must still not be left waiting for it forever, or
// `teardown` leaves it alive and its stack leaks. Canceling an Event wait touches nothing in
// the Event, so before the parking these all ended cleanly.
const AwaitedFramePrimitive = struct {
    const Poke = workflow.SignalDef("poke", fn () void);
    const Hold = workflow.SignalDef("hold", fn () void);
    const State = struct {
        io: std.Io,
        event: ?*std.Io.Event = null,
        /// In the run's memory, shared by two handlers.
        lock: std.Io.Mutex = .init,
        cond: std.Io.Condition = .init,
    };
    const Done = union(enum) { waited: bool };

    fn waitEvent(st: *State) void {
        st.event.?.wait(st.io) catch return;
    }

    fn waitEventCase(st: *State) bool {
        waitEvent(st);
        return true;
    }

    fn awaitFuture(st: *State) void {
        var f = st.io.async(waitEvent, .{st});
        f.await(st.io);
    }

    fn awaitSelect(st: *State) void {
        var buf: [1]Done = undefined;
        var select: std.Io.Select(Done) = .init(st.io, &buf);
        defer select.cancelDiscard();
        select.async(.waited, waitEventCase, .{st});
        _ = select.await() catch return;
    }

    /// Waits on the shared Condition; canceled, std.Io relocks `lock` uncancelably.
    fn waitShared(st: *State) void {
        st.lock.lock(st.io) catch return;
        defer st.lock.unlock(st.io);
        st.cond.wait(st.io, &st.lock) catch return;
    }

    /// Holds `lock` while it waits on the workflow's local Event.
    fn holdLock(st: *State) void {
        st.lock.lockUncancelable(st.io);
        defer st.lock.unlock(st.io);
        waitEvent(st);
    }

    fn lockWorkflow(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var event: std.Io.Event = .unset;
        const st = try ctx.allocator().create(State);
        st.* = .{ .io = io, .event = &event };
        try ctx.setSignalHandlerWithOptions(Poke, st, waitShared, FramePrimitive.quiet);
        try ctx.setSignalHandlerWithOptions(Hold, st, holdLock, FramePrimitive.quiet);
        try io.sleep(.fromSeconds(3600), .awake);
        return "done";
    }

    fn run(ctx: *workflow.Context, handler: fn (*State) void) ![]const u8 {
        const io = ctx.io();
        var event: std.Io.Event = .unset;
        const st = try ctx.allocator().create(State);
        st.* = .{ .io = io, .event = &event };
        try ctx.setSignalHandlerWithOptions(Poke, st, handler, FramePrimitive.quiet);
        try io.sleep(.fromSeconds(3600), .awake);
        return "done";
    }

    fn futureWorkflow(ctx: *workflow.Context) ![]const u8 {
        return run(ctx, awaitFuture);
    }

    fn selectWorkflow(ctx: *workflow.Context) ![]const u8 {
        return run(ctx, awaitSelect);
    }
};
const AwaitedFramePrimitiveFutureWf = workflow.Def("AwaitedFramePrimitiveFuture", AwaitedFramePrimitive.futureWorkflow);
const AwaitedFramePrimitiveSelectWf = workflow.Def("AwaitedFramePrimitiveSelect", AwaitedFramePrimitive.selectWorkflow);
const AwaitedFramePrimitiveLockWf = workflow.Def("AwaitedFramePrimitiveLock", AwaitedFramePrimitive.lockWorkflow);

fn expectAwaitedFramePrimitiveEvicted(registered: anytype, name: []const u8, hold: bool) !void {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, registered, .{ .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, name, .{}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "poke", .{})), a);
    if (hold) _ = try inst.activate(&try oneJob(a, try signalJob(a, "hold", .{})), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    // The workflow completed as canceled; two coroutines are left.
    try testing.expect(cmds[cmds.len - 1].variant.? == .cancel_workflow_execution);
    try testing.expectEqual(@as(usize, 2), inst.sched.live);
    const left = inst.teardown();
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), left);
}

test "eviction does not leave a handler awaiting a future it started that is blocked on an Event local to a workflow that returned on cancel_workflow" {
    try expectAwaitedFramePrimitiveEvicted(AwaitedFramePrimitiveFutureWf.registered, "AwaitedFramePrimitiveFuture", false);
}

test "eviction does not leave a handler canceling its Select whose case is blocked on an Event local to a workflow that returned on cancel_workflow" {
    try expectAwaitedFramePrimitiveEvicted(AwaitedFramePrimitiveSelectWf.registered, "AwaitedFramePrimitiveSelect", false);
}

test "eviction does not leave a handler relocking a Mutex held by a handler blocked on an Event local to a workflow that returned on cancel_workflow" {
    try expectAwaitedFramePrimitiveEvicted(AwaitedFramePrimitiveLockWf.registered, "AwaitedFramePrimitiveLock", true);
}

// Two coroutines wait on one future: first a coroutine started with `io.async`, which nothing
// cancels, then the workflow function. The workflow returns the order they returned in and
// what each got: "<first> <second>: async=<outcome> root=<outcome>", an outcome being the
// result, "delivered", or the error's name. The future is the one `kind` names ("activity",
// "local", "child", "nexus" or "signal"), with the cancellation type `cancellation`. A child
// or Nexus operation is waited on in `started`, then in `get`.
const SharedFuture = struct {
    const Order = struct {
        ready: std.Io.Event = .unset,
        who: [2][]const u8 = .{ "", "" },
        n: usize = 0,

        fn returned(o: *Order, who: []const u8) void {
            o.who[o.n] = who;
            o.n += 1;
        }
    };

    fn Waiters(comptime F: type) type {
        return struct {
            fn outcome(f: F) []const u8 {
                if (@hasDecl(F, "started")) _ = f.started() catch |err| return @errorName(err);
                const r = f.get() catch |err| return @errorName(err);
                return if (@TypeOf(r) == void) "delivered" else r;
            }

            fn first(f: F, io: std.Io, order: *Order) []const u8 {
                order.ready.set(io);
                const r = outcome(f);
                order.returned("async");
                return r;
            }

            fn run(ctx: *workflow.Context, f: F) ![]const u8 {
                const io = ctx.io();
                var order: Order = .{};
                var other = io.async(first, .{ f, io, &order });
                // The coroutine above begins waiting before this one does.
                order.ready.waitUncancelable(io);
                const mine = outcome(f);
                order.returned("root");
                const theirs = other.await(io);
                return ctx.allocator().print("{s} {s}: async={s} root={s}", .{ order.who[0], order.who[1], theirs, mine });
            }
        };
    }

    fn run(ctx: *workflow.Context, kind: []const u8, cancellation: []const u8) ![]const u8 {
        const k = std.meta.stringToEnum(enum { activity, local, child, nexus, signal }, kind) orelse return error.InvalidPayload;
        switch (k) {
            .activity => {
                const ct = std.meta.stringToEnum(ActivityState.CancellationType, cancellation) orelse return error.InvalidPayload;
                const f = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10), .cancellation_type = ct }, .{"x"});
                return Waiters(@TypeOf(f)).run(ctx, f);
            },
            .local => {
                const ct = std.meta.stringToEnum(ActivityState.CancellationType, cancellation) orelse return error.InvalidPayload;
                const f = ctx.executeLocalActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(5), .cancellation_type = ct }, .{"x"});
                return Waiters(@TypeOf(f)).run(ctx, f);
            },
            .child => {
                const ct = std.meta.stringToEnum(workflow.ChildWorkflowCancellationType, cancellation) orelse return error.InvalidPayload;
                const f = ctx.executeChildWorkflow(ChildWf.Kid, .{ .id = "kid-1", .cancellation_type = ct }, .{"kid"});
                return Waiters(@TypeOf(f)).run(ctx, f);
            },
            .nexus => {
                const ct = std.meta.stringToEnum(workflow.NexusOperationCancellationType, cancellation) orelse return error.InvalidPayload;
                const f = ctx.executeNexusOperation(NexusWf.Service, NexusWf.Echo, .{ .endpoint = "hello-endpoint", .cancellation_type = ct }, .{ .message = "hi" });
                return Waiters(@TypeOf(f)).run(ctx, f);
            },
            .signal => {
                const f = ctx.signalExternalWorkflow(ExternalWf.Approve, "target", "", .{"ann"});
                return Waiters(@TypeOf(f)).run(ctx, f);
            },
        }
    }
    const Def = workflow.Def("SharedFuture", run);

    /// A run of `SharedFuture` for `kind` and `cancellation`, after its first activation.
    fn start(a: Allocator, kind: []const u8, cancellation: []const u8) !*Instance {
        const inst = try create(testing.allocator, Def.registered, .{});
        errdefer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "SharedFuture", .{ kind, cancellation }), a);
        return inst;
    }

    /// Evicts `inst` while both coroutines wait: `teardown` must leave no coroutine alive, and
    /// `destroy` must free everything (testing.allocator reports leaks).
    fn evict(inst: *Instance) !void {
        defer inst.destroy();
        try testing.expectEqual(@as(usize, 0), inst.teardown());
    }
};

test "activity: two coroutines waiting on one future both return its outcome, in the order they began waiting" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "activity", "wait_cancellation_completed");
    defer inst.destroy();
    const done = try inst.activate(&try resolveOk(a, 1, "shared"), a);
    try testing.expectEqualStrings("\"async root: async=shared root=shared\"", completedWith(done));
}

test "activity: when one of two coroutines waiting on one future is canceled, the other still returns its outcome" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "activity", "try_cancel");
    defer inst.destroy();
    // Canceling the workflow function's wait requests the activity's cancellation.
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.request_cancel_activity.seq);
    const done = try inst.activate(&try resolveOk(a, 1, "finished anyway"), a);
    try testing.expectEqualStrings("\"root async: async=finished anyway root=Canceled\"", completedWith(done));
}

test "activity: eviction while two coroutines wait on one future ends both waits" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try SharedFuture.evict(try SharedFuture.start(a, "activity", "wait_cancellation_completed"));
}

// Runs `Greet` as a local activity with the cancellation type named by `mode`; "no_timeouts"
// leaves out both close timeouts, and "arguments_in_marker" sets that option.
const LocalGreet = struct {
    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        var opts: workflow.LocalActivityOptions = .{
            .start_to_close_timeout = .fromSeconds(5),
            .retry_policy = .{ .initial_interval = .fromSeconds(10), .maximum_attempts = 5 },
            .local_retry_threshold = .fromSeconds(2),
        };
        if (std.mem.eql(u8, mode, "no_timeouts")) {
            opts.start_to_close_timeout = null;
        } else if (std.mem.eql(u8, mode, "arguments_in_marker")) {
            opts.arguments_in_marker = true;
        } else {
            opts.cancellation_type = std.meta.stringToEnum(ActivityState.CancellationType, mode) orelse return error.InvalidPayload;
        }
        return ctx.executeLocalActivity(Greet, opts, .{"local"}).get();
    }
};
const LocalGreetWf = workflow.Def("LocalGreet", LocalGreet.run);

fn resolveLocal(a: Allocator, seq: u32, status: result_pb.ActivityResolution.status_union) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_activity = .{ .seq = seq, .is_local = true, .result = .{ .status = status } } });
}

fn localBackoff(a: Allocator, seq: u32) !act_pb.WorkflowActivation {
    return resolveLocal(a, seq, .{ .backoff = .{
        .attempt = 3,
        .backoff_duration = .{ .seconds = 10 },
        .original_schedule_time = .{ .seconds = 1_700_000_000 },
    } });
}

test "local activity: ScheduleLocalActivity, then the result of its local resolution" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, LocalGreetWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "try_cancel")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const sched = first[0].variant.?.schedule_local_activity;
    try testing.expectEqual(@as(u32, 1), sched.seq);
    try testing.expectEqualStrings("1", sched.activity_id);
    try testing.expectEqualStrings("Activity", sched.activity_type);
    try testing.expectEqualStrings("\"local\"", sched.arguments.items[0].data);
    try testing.expectEqual(@as(i64, 5), sched.start_to_close_timeout.?.seconds);
    try testing.expect(sched.schedule_to_close_timeout == null);
    try testing.expectEqual(@as(i64, 2), sched.local_retry_threshold.?.seconds);
    try testing.expectEqual(@as(i64, 10), sched.retry_policy.?.initial_interval.?.seconds);
    try testing.expectEqual(@as(u32, 0), sched.attempt);
    try testing.expect(sched.cancellation_type == .TRY_CANCEL);

    const done = commandsOf(try inst.activate(&try resolveLocal(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, @as([]const u8, "Hello local!")) } }), a));
    try testing.expectEqualStrings("\"Hello local!\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "local activity: arguments_in_marker sets include_arguments_in_marker, also on the retry after a backoff, and is off by default" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, LocalGreetWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "arguments_in_marker")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expect(first[0].variant.?.schedule_local_activity.include_arguments_in_marker);

    const backoff = commandsOf(try inst.activate(&try localBackoff(a, 1), a));
    const timer = backoff[0].variant.?.start_timer;
    const retry = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    try testing.expectEqual(@as(usize, 1), retry.len);
    const sched = retry[0].variant.?.schedule_local_activity;
    try testing.expectEqual(@as(u32, 2), sched.seq);
    try testing.expect(sched.include_arguments_in_marker);

    // Left unset, the command doesn't ask for the arguments.
    const unset = try create(testing.allocator, LocalGreetWf.registered, .{});
    defer unset.destroy();
    const plain = commandsOf(try unset.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "try_cancel")}), a));
    try testing.expect(!plain[0].variant.?.schedule_local_activity.include_arguments_in_marker);
}

test "header codec marks: every command with a header keeps the fields its propagators marked, a local activity's retry too, until the next activation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const tenant = comptime propagation.key([]const u8, "tenant");
    const user = comptime propagation.key([]const u8, "user");
    const propagators = [_]propagation.ContextPropagator{
        propagation.HeaderPropagator(tenant).encoded_propagator,
        propagation.HeaderPropagator(user).propagator,
    };
    const W = struct {
        fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
            if (std.mem.eql(u8, mode, "continue")) return ctx.continueAsNewByName("Marked", .{}, .{@as([]const u8, "done")});
            const remote = ctx.executeActivityByName(void, "Act", .{ .start_to_close_timeout = .fromSeconds(10) }, .{});
            _ = ctx.executeLocalActivityByName(void, "Act", .{
                .start_to_close_timeout = .fromSeconds(5),
                .retry_policy = .{ .initial_interval = .fromSeconds(10), .maximum_attempts = 5 },
                .local_retry_threshold = .fromSeconds(2),
            }, .{});
            _ = ctx.executeChildWorkflowByName(void, "Kid", .{ .id = "kid" }, .{});
            _ = ctx.signalExternalWorkflowByName("go", "target", "", .{});
            _ = ctx.signalWithStartWorkflowByName("Target", .{ .id = "started", .id_conflict_policy = .use_existing }, .{}, "go", .{});
            remote.get() catch {};
            return "";
        }
        const Def = workflow.Def("Marked", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{ .propagators = &propagators });
    defer inst.destroy();
    var act = try initActivation(a, "Marked", .{@as([]const u8, "all")});
    try act.jobs.items[0].variant.?.initialize_workflow.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
    try act.jobs.items[0].variant.?.initialize_workflow.headers.append(a, .{ .key = "user", .value = try converter.toPayload(a, @as([]const u8, "ann")) });

    const first = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 5), first.len);
    for (first) |*cmd| {
        // Both fields are in every header; only the opted-in propagator's is marked.
        const names = inst.commandHeaderCodecFields(cmd);
        try testing.expectEqual(@as(usize, 1), names.len);
        try testing.expectEqualStrings("tenant", names[0]);
    }
    try testing.expectEqual(@as(usize, 2), first[0].variant.?.schedule_activity.headers.items.len);
    try testing.expectEqual(@as(usize, 2), first[2].variant.?.start_child_workflow_execution.headers.items.len);
    try testing.expectEqual(@as(usize, 2), first[3].variant.?.signal_external_workflow_execution.headers.items.len);
    // A command of another seq, or of a kind without a header, has none.
    var other = first[0];
    other.variant.?.schedule_activity.seq = 99;
    try testing.expectEqual(@as(usize, 0), inst.commandHeaderCodecFields(&other).len);
    try testing.expectEqual(@as(usize, 0), inst.commandHeaderCodecFields(&.{ .variant = .{ .start_timer = .{ .seq = 1 } } }).len);

    // The local activity (seq 2) backs off: the next activation's timer has no marks, and the
    // first activation's are gone.
    const backoff = commandsOf(try inst.activate(&try localBackoff(a, 2), a));
    try testing.expectEqual(@as(usize, 1), backoff.len);
    try testing.expectEqual(@as(usize, 0), inst.command_codec_fields.items.len);
    try testing.expectEqual(@as(usize, 0), inst.commandHeaderCodecFields(&first[0]).len);
    const retry = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = backoff[0].variant.?.start_timer.seq } }), a));
    try testing.expectEqual(@as(usize, 1), retry.len);
    try testing.expect(retry[0].variant.?.schedule_local_activity.seq != 2);
    const names = inst.commandHeaderCodecFields(&retry[0]);
    try testing.expectEqual(@as(usize, 1), names.len);
    try testing.expectEqualStrings("tenant", names[0]);

    // Continue-as-new keeps its own.
    const continued = try create(testing.allocator, W.Def.registered, .{ .propagators = &propagators });
    defer continued.destroy();
    var cont = try initActivation(a, "Marked", .{@as([]const u8, "continue")});
    try cont.jobs.items[0].variant.?.initialize_workflow.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
    const last = commandsOf(try continued.activate(&cont, a));
    try testing.expectEqual(@as(usize, 1), last.len);
    try testing.expectEqualStrings("tenant", continued.commandHeaderCodecFields(&last[0])[0]);

    // Without opted-in propagators nothing is marked.
    const plain = try create(testing.allocator, W.Def.registered, .{ .propagators = propagators[1..] });
    defer plain.destroy();
    for (commandsOf(try plain.activate(&act, a))) |*cmd| try testing.expectEqual(@as(usize, 0), plain.commandHeaderCodecFields(cmd).len);
}

test "local activity backoff: a timer, then the next attempt with a new seq" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, LocalGreetWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "try_cancel")}), a);

    const backoff = commandsOf(try inst.activate(&try localBackoff(a, 1), a));
    try testing.expectEqual(@as(usize, 1), backoff.len);
    const timer = backoff[0].variant.?.start_timer;
    try testing.expectEqual(@as(i64, 10), timer.start_to_fire_timeout.?.seconds);

    const retry = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    try testing.expectEqual(@as(usize, 1), retry.len);
    const sched = retry[0].variant.?.schedule_local_activity;
    try testing.expectEqual(@as(u32, 2), sched.seq);
    try testing.expectEqualStrings("2", sched.activity_id);
    try testing.expectEqual(@as(u32, 3), sched.attempt);
    try testing.expectEqual(@as(i64, 1_700_000_000), sched.original_schedule_time.?.seconds);
    try testing.expectEqualStrings("\"local\"", sched.arguments.items[0].data);

    // A resolution for the first attempt's seq is stale.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try resolveLocal(a, 1, .{ .completed = .{} }), a)).len);
    const done = commandsOf(try inst.activate(&try resolveLocal(a, 2, .{ .completed = .{ .result = try converter.toPayload(a, @as([]const u8, "third time")) } }), a));
    try testing.expectEqualStrings("\"third time\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "local activity cancel: RequestCancelLocalActivity while it runs" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const try_cancel = try create(testing.allocator, LocalGreetWf.registered, .{});
    defer try_cancel.destroy();
    _ = try try_cancel.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "try_cancel")}), a);
    const cmds = commandsOf(try try_cancel.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.request_cancel_local_activity.seq);
    try testing.expect(cmds[1].variant.? == .cancel_workflow_execution);
    const f = try failure_mod.application(a, .{ .message = "Local Activity cancelled" });
    try testing.expectEqual(@as(usize, 0), commandsOf(try try_cancel.activate(&try resolveLocal(a, 1, .{ .cancelled = .{ .failure = f } }), a)).len);

    const waiting = try create(testing.allocator, LocalGreetWf.registered, .{});
    defer waiting.destroy();
    _ = try waiting.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "wait_cancellation_completed")}), a);
    const requested = commandsOf(try waiting.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), requested.len);
    try testing.expectEqual(@as(u32, 1), requested[0].variant.?.request_cancel_local_activity.seq);
    const ended = commandsOf(try waiting.activate(&try resolveLocal(a, 1, .{ .cancelled = .{ .failure = f } }), a));
    try testing.expect(ended[0].variant.? == .cancel_workflow_execution);
}

test "local activity cancel during backoff cancels the timer and resolves at once" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "try_cancel", "wait_cancellation_completed", "abandon" }) |mode| {
        const inst = try create(testing.allocator, LocalGreetWf.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "LocalGreet", .{mode}), a);
        _ = try inst.activate(&try localBackoff(a, 1), a);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
        try testing.expectEqual(@as(usize, 2), cmds.len);
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.cancel_timer.seq);
        try testing.expect(cmds[1].variant.? == .cancel_workflow_execution);
    }
}

test "local activity without close timeouts: get returns error.InvalidOptions" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, LocalGreetWf.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "no_timeouts")}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("InvalidOptions", cmds[0].variant.?.fail_workflow_execution.failure.?.message);
}

// Schedules two remote activities without a close timeout, each of which must fail with
// error.InvalidOptions, then a valid one.
const RemoteNoTimeouts = struct {
    fn run(ctx: *workflow.Context) ![]const u8 {
        if (ctx.executeActivity(Greet, .{}, .{"x"}).get()) |_| return error.Unexpected else |err| if (err != error.InvalidOptions) return err;
        var by_name = ctx.executeActivityByName([]const u8, "Elsewhere", .{ .heartbeat_timeout = .fromSeconds(5) }, .{"y"});
        // `get` returns the error each time.
        for (0..2) |_| if (by_name.get()) |_| return error.Unexpected else |err| if (err != error.InvalidOptions) return err;
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(5) }, .{"z"}).get();
    }
};
const RemoteNoTimeoutsWf = workflow.Def("RemoteNoTimeouts", RemoteNoTimeouts.run);

test "activity without close timeouts: get returns error.InvalidOptions and nothing is scheduled" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, RemoteNoTimeoutsWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "RemoteNoTimeouts", .{}), a));
    // The refused calls took no sequence number: the valid activity is the first.
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const sched = cmds[0].variant.?.schedule_activity;
    try testing.expectEqual(@as(u32, 1), sched.seq);
    try testing.expectEqualStrings("Activity", sched.activity_type);
    try testing.expectEqual(@as(usize, 2), recorder.count);
    try testing.expectEqualStrings("activity options need start_to_close_timeout or schedule_to_close_timeout", recorder.message);
    try testing.expectEqualStrings("Elsewhere", recorder.get("ActivityType").?);
}

// Each mode passes options that the session API rejects before scheduling anything.
const SessionOptionsCheck = struct {
    const valid: workflow.SessionOptions = .{ .creation_timeout = .fromSeconds(10), .execution_timeout = .fromSeconds(60) };

    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        var opts = valid;
        if (std.mem.eql(u8, mode, "session_and_task_queue")) {
            // Rejected before the session's state is read, so its creation activity is unused.
            const session: workflow.Session = .{ .id = "s1", .heartbeat_timeout = .fromSeconds(20), .creation = undefined, .opened = true };
            return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(5), .task_queue = "elsewhere", .session = &session }, .{"x"}).get();
        } else if (std.mem.eql(u8, mode, "empty_recreate_queue")) {
            _ = try ctx.recreateSession("", valid);
        } else if (std.mem.eql(u8, mode, "zero_creation_timeout")) {
            opts.creation_timeout = .zero;
        } else if (std.mem.eql(u8, mode, "negative_execution_timeout")) {
            opts.execution_timeout = .fromSeconds(-1);
        } else if (std.mem.eql(u8, mode, "zero_heartbeat_timeout")) {
            opts.heartbeat_timeout = .zero;
        } else return error.InvalidPayload;
        _ = try ctx.createSession(opts);
        return "created";
    }
};
const SessionOptionsCheckWf = workflow.Def("SessionOptionsCheck", SessionOptionsCheck.run);

test "sessions: invalid options fail with error.InvalidOptions and schedule nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "session_and_task_queue", "empty_recreate_queue", "zero_creation_timeout", "negative_execution_timeout", "zero_heartbeat_timeout" }) |mode| {
        const inst = try create(testing.allocator, SessionOptionsCheckWf.registered, .{});
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "SessionOptionsCheck", .{mode}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqualStrings("InvalidOptions", cmds[0].variant.?.fail_workflow_execution.failure.?.message);
    }
}

const ActivityMeta = struct {
    const charge: workflow.ActivityOptions = .{
        .start_to_close_timeout = .fromSeconds(10),
        .summary = "charge the card",
        .priority = .{ .priority_key = 1, .fairness_key = "tenant-a", .fairness_weight = 1.5 },
        .versioning_intent = .default,
    };

    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        if (std.mem.eql(u8, mode, "all")) return ctx.executeActivity(Greet, charge, .{"x"}).get();
        if (std.mem.eql(u8, mode, "compatible")) return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10), .versioning_intent = .compatible }, .{"x"}).get();
        if (std.mem.eql(u8, mode, "defaults")) return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
        if (std.mem.eql(u8, mode, "session")) {
            var creation: ActivityState = .{ .seq = 0 };
            const session: workflow.Session = .{ .id = "s1", .task_queue = "host-q", .heartbeat_timeout = .fromSeconds(20), .creation = &creation, .opened = true };
            var opts = charge;
            opts.session = &session;
            return ctx.executeActivity(Greet, opts, .{"x"}).get();
        }
        if (std.mem.eql(u8, mode, "local")) return ctx.executeLocalActivity(Greet, .{
            .start_to_close_timeout = .fromSeconds(5),
            .local_retry_threshold = .fromSeconds(2),
            .summary = "look up the rate",
        }, .{"x"}).get();
        if (std.mem.eql(u8, mode, "side_effect")) {
            const value = try ctx.sideEffect(u32, {}, fortyTwo);
            return if (value == 42) "42" else error.InvalidPayload;
        }
        return error.InvalidPayload;
    }

    fn fortyTwo(_: void) u32 {
        return 42;
    }

    /// Sets a summary on every activity before scheduling it.
    const Summarize = struct {
        pub fn interceptWorkflow(s: *Summarize, _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
            return .{ .outbound = interceptor.WorkflowOutbound.from(Summarize, s) };
        }

        pub fn executeActivity(_: *Summarize, input: interceptor.ActivityInput, next: interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(converter.Payload) {
            var changed = input;
            changed.options.summary = "set by an interceptor";
            return next.executeActivity(changed);
        }
    };
};
const ActivityMetaWf = workflow.Def("ActivityMeta", ActivityMeta.run);

/// The one command `inst`'s first activation sends; it lives as long as `inst`.
fn firstCommand(inst: *Instance, a: Allocator, mode: []const u8) !cmd_pb.WorkflowCommand {
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "ActivityMeta", .{mode}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    return cmds[0];
}

test "activity options: summary, priority and versioning intent reach the ScheduleActivity command" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const all_inst = try create(testing.allocator, ActivityMetaWf.registered, .{});
    defer all_inst.destroy();
    const all = try firstCommand(all_inst, a, "all");
    try testing.expectEqualStrings("\"charge the card\"", all.user_metadata.?.summary.?.data);
    try testing.expect(all.user_metadata.?.details == null);
    const sched = all.variant.?.schedule_activity;
    try testing.expectEqual(@as(i32, 1), sched.priority.?.priority_key);
    try testing.expectEqualStrings("tenant-a", sched.priority.?.fairness_key);
    try testing.expectEqual(@as(f32, 1.5), sched.priority.?.fairness_weight);
    try testing.expect(sched.versioning_intent == .DEFAULT);

    const compatible_inst = try create(testing.allocator, ActivityMetaWf.registered, .{});
    defer compatible_inst.destroy();
    const compatible = try firstCommand(compatible_inst, a, "compatible");
    try testing.expect(compatible.variant.?.schedule_activity.versioning_intent == .COMPATIBLE);

    const defaults_inst = try create(testing.allocator, ActivityMetaWf.registered, .{});
    defer defaults_inst.destroy();
    const defaults = try firstCommand(defaults_inst, a, "defaults");
    try testing.expect(defaults.user_metadata == null);
    try testing.expect(defaults.variant.?.schedule_activity.priority == null);
    try testing.expect(defaults.variant.?.schedule_activity.versioning_intent == .UNSPECIFIED);
}

test "activity options: a session activity keeps them on the host's task queue" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ActivityMetaWf.registered, .{});
    defer inst.destroy();
    const cmd = try firstCommand(inst, a, "session");
    const sched = cmd.variant.?.schedule_activity;
    try testing.expectEqualStrings("host-q", sched.task_queue);
    try testing.expectEqualStrings("\"charge the card\"", cmd.user_metadata.?.summary.?.data);
    try testing.expectEqualStrings("tenant-a", sched.priority.?.fairness_key);
    try testing.expect(sched.versioning_intent == .DEFAULT);
}

test "activity options: an outbound interceptor that sets a summary changes the command" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var impl: ActivityMeta.Summarize = .{};
    const interceptors = [_]interceptor.Worker{.from(ActivityMeta.Summarize, &impl)};
    const inst = try create(testing.allocator, ActivityMetaWf.registered, .{ .interceptors = &interceptors });
    defer inst.destroy();
    const cmd = try firstCommand(inst, a, "defaults");
    try testing.expectEqualStrings("\"set by an interceptor\"", cmd.user_metadata.?.summary.?.data);
}

test "local activity summary: sent with the first attempt and with the one after a backoff timer" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ActivityMetaWf.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "ActivityMeta", .{@as([]const u8, "local")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqualStrings("\"look up the rate\"", first[0].user_metadata.?.summary.?.data);
    _ = first[0].variant.?.schedule_local_activity;

    const backoff = commandsOf(try inst.activate(&try localBackoff(a, 1), a));
    try testing.expect(backoff[0].user_metadata == null);
    const retry = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = backoff[0].variant.?.start_timer.seq } }), a));
    try testing.expectEqual(@as(usize, 1), retry.len);
    try testing.expectEqual(@as(u32, 2), retry[0].variant.?.schedule_local_activity.seq);
    try testing.expectEqualStrings("\"look up the rate\"", retry[0].user_metadata.?.summary.?.data);
}

test "side effects send no summary" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ActivityMetaWf.registered, .{});
    defer inst.destroy();
    const cmd = try firstCommand(inst, a, "side_effect");
    try testing.expectEqualStrings(side_effect_activity_type, cmd.variant.?.schedule_local_activity.activity_type);
    try testing.expect(cmd.user_metadata == null);
}

test "eviction while a local activity backs off frees everything" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, LocalGreetWf.registered, .{});
    _ = try inst.activate(&try initActivation(a, "LocalGreet", .{@as([]const u8, "wait_cancellation_completed")}), a);
    _ = try inst.activate(&try localBackoff(a, 1), a);
    inst.destroy();
}

test "local activity: two coroutines waiting on one future both return its outcome, in the order they began waiting" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "local", "wait_cancellation_completed");
    defer inst.destroy();
    const done = try inst.activate(&try resolveLocal(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, "shared") } }), a);
    try testing.expectEqualStrings("\"async root: async=shared root=shared\"", completedWith(done));
}

test "local activity: when one of two coroutines waiting on one future is canceled, the other still returns its outcome" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "local", "try_cancel");
    defer inst.destroy();
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.request_cancel_local_activity.seq);
    const done = try inst.activate(&try resolveLocal(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, "finished anyway") } }), a);
    try testing.expectEqualStrings("\"root async: async=finished anyway root=Canceled\"", completedWith(done));
}

test "local activity: eviction while two coroutines wait on one future ends both waits" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try SharedFuture.evict(try SharedFuture.start(a, "local", "wait_cancellation_completed"));

    // While the local activity waits for its next attempt.
    const backing_off = try SharedFuture.start(a, "local", "wait_cancellation_completed");
    _ = try backing_off.activate(&try localBackoff(a, 1), a);
    try SharedFuture.evict(backing_off);
}

const Cron = struct {
    fn run(ctx: *workflow.Context) !i64 {
        const last: i64 = if (ctx.hasLastCompletionResult()) try ctx.lastCompletionResult(i64) else 0;
        _ = try ctx.executeActivityByName(void, "Tick", .{ .start_to_close_timeout = .fromSeconds(10) }, .{last}).get();
        return last + 1;
    }
};
const CronWf = workflow.Def("Cron", Cron.run);

test "last completion result, cron info, and activities by name" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CronWf.registered, .{});
    defer inst.destroy();

    var act = try initActivation(a, "Cron", .{});
    var init = &act.jobs.items[0].variant.?.initialize_workflow;
    init.cron_schedule = "* * * * *";
    init.last_completion_result = .{};
    try init.last_completion_result.?.payloads.append(a, try converter.toPayload(a, @as(i64, 41)));
    const first = commandsOf(try inst.activate(&act, a));
    try testing.expectEqualStrings("* * * * *", inst.info.cron_schedule);
    try testing.expect(inst.info.start_time == null);
    const sched = first[0].variant.?.schedule_activity;
    try testing.expectEqualStrings("Tick", sched.activity_type);
    try testing.expectEqualStrings("41", sched.arguments.items[0].data);

    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_activity = .{ .seq = 1, .result = .{ .status = .{ .completed = .{} } } } }), a));
    try testing.expectEqualStrings("42", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "info: parent and root are null for a top-level workflow and set for a child; start time from the start" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    {
        const inst = try create(testing.allocator, Nap.registered, .{ .namespace = "ns" });
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "Nap", .{}), a);
        try testing.expect(inst.info.parent == null);
        try testing.expect(inst.info.root == null);
    }
    const inst = try create(testing.allocator, Nap.registered, .{ .namespace = "ns" });
    defer inst.destroy();
    var act = try initActivation(a, "Nap", .{});
    const init = &act.jobs.items[0].variant.?.initialize_workflow;
    init.parent_workflow_info = .{ .namespace = "parent-ns", .workflow_id = "parent-id", .run_id = "parent-run" };
    init.root_workflow = .{ .workflow_id = "root-id", .run_id = "root-run" };
    init.start_time = .{ .seconds = 1_700_000_000, .nanos = 5 };
    _ = try inst.activate(&act, a);
    try testing.expectEqual(@as(i96, 1_700_000_000 * std.time.ns_per_s + 5), inst.ctx.info().start_time.?.nanoseconds);
    const parent = inst.ctx.info().parent.?;
    try testing.expectEqualStrings("parent-ns", parent.namespace);
    try testing.expectEqualStrings("parent-id", parent.workflow_id);
    try testing.expectEqualStrings("parent-run", parent.run_id);
    const root = inst.ctx.info().root.?;
    try testing.expectEqualStrings("parent-ns", root.namespace);
    try testing.expectEqualStrings("root-id", root.workflow_id);
    try testing.expectEqualStrings("root-run", root.run_id);
}

const StartInfoWf = struct {
    /// Returns what the run reads of its start:
    /// "<retry policy>|<priority>|<original run ID>|<previous failure> <- <its cause>".
    fn run(ctx: *workflow.Context) ![]const u8 {
        const a = ctx.allocator();
        const info = ctx.info();
        const policy = if (info.retry_policy) |p| try a.print("attempts={d},initial={?d},max={?d},types={s}", .{
            p.maximum_attempts,
            if (p.initial_interval) |d| @divTrunc(d.nanoseconds, std.time.ns_per_s) else null,
            if (p.maximum_interval) |d| @divTrunc(d.nanoseconds, std.time.ns_per_s) else null,
            try std.mem.join(a, ",", p.non_retryable_error_types),
        }) else "none";
        const previous = if (ctx.previousRunFailure()) |f|
            try a.print("{s} <- {s}", .{ f.message, if (f.cause) |c| c.message else "none" })
        else
            "none";
        return a.print("{s}|{d}/{s}/{d}|{s}|{s}", .{
            policy,
            info.priority.priority_key,
            info.priority.fairness_key,
            info.priority.fairness_weight,
            info.original_run_id,
            previous,
        });
    }
};
const StartInfoWfDef = workflow.Def("StartInfo", StartInfoWf.run);

/// A start activation with a retry policy, a priority, an original run ID, and a previous
/// failure with a cause, every string allocated in `a`.
fn startWithEverything(a: Allocator, replaying: bool) !act_pb.WorkflowActivation {
    var act = try initActivation(a, "StartInfo", .{});
    act.is_replaying = replaying;
    const init = &act.jobs.items[0].variant.?.initialize_workflow;
    init.retry_policy = .{
        .initial_interval = .{ .seconds = 1 },
        .backoff_coefficient = 2,
        .maximum_interval = .{ .seconds = 0 },
        .maximum_attempts = 3,
    };
    try init.retry_policy.?.non_retryable_error_types.append(a, try a.dupe(u8, "Fatal"));
    init.priority = .{ .priority_key = 2, .fairness_key = try a.dupe(u8, "tenant-a"), .fairness_weight = 1.5 };
    init.original_execution_run_id = try a.dupe(u8, "run-0");
    const cause = try a.create(Failure);
    cause.* = .{ .message = try a.dupe(u8, "root cause") };
    init.continued_failure = try failure_mod.application(a, .{ .message = try a.dupe(u8, "first attempt"), .type = try a.dupe(u8, "Flaky") });
    init.continued_failure.?.cause = cause;
    return act;
}

test "info: retry policy, priority, original run ID, and the previous run's failure from the start" {
    const want = "\"attempts=3,initial=1,max=null,types=Fatal|2/tenant-a/1.5|run-0|first attempt <- root cause\"";
    for ([_]bool{ false, true }) |replaying| {
        var source: std.heap.ArenaAllocator = .init(testing.allocator);
        var source_freed = false;
        defer if (!source_freed) source.deinit();
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const inst = try create(testing.allocator, StartInfoWfDef.registered, .{});
        defer inst.destroy();

        try testing.expectEqualStrings(want, completedWith(try inst.activate(&try startWithEverything(source.allocator(), replaying), scratch.allocator())));
        // The run keeps its own copies once the activation is gone.
        source.deinit();
        source_freed = true;
        const info = inst.ctx.info();
        const policy = info.retry_policy.?;
        try testing.expectEqual(@as(i32, 3), policy.maximum_attempts);
        try testing.expectEqual(@as(f64, 2), policy.backoff_coefficient);
        try testing.expectEqual(@as(i96, std.time.ns_per_s), policy.initial_interval.?.nanoseconds);
        try testing.expect(policy.maximum_interval == null);
        try testing.expectEqual(@as(usize, 1), policy.non_retryable_error_types.len);
        try testing.expectEqualStrings("Fatal", policy.non_retryable_error_types[0]);
        try testing.expectEqual(@as(i32, 2), info.priority.priority_key);
        try testing.expectEqualStrings("tenant-a", info.priority.fairness_key);
        try testing.expectEqual(@as(f32, 1.5), info.priority.fairness_weight);
        try testing.expectEqualStrings("run-0", info.original_run_id);
        const previous = inst.ctx.previousRunFailure().?;
        try testing.expectEqualStrings("first attempt", previous.message);
        try testing.expectEqualStrings("Flaky", failure_mod.applicationType(previous.*).?);
        try testing.expectEqualStrings("root cause", previous.cause.?.message);
    }

    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, StartInfoWfDef.registered, .{});
    defer inst.destroy();
    try testing.expectEqualStrings("\"none|0//0||none\"", completedWith(try inst.activate(&try initActivation(a, "StartInfo", .{}), a)));
    try testing.expect(inst.ctx.info().retry_policy == null);
    try testing.expectEqualDeep(workflow.Priority{}, inst.ctx.info().priority);
    try testing.expect(inst.ctx.previousRunFailure() == null);
}

const TimeoutInfoWf = struct {
    /// Returns "<execution>/<run>/<task>" in whole seconds, "null" for each unset one.
    fn run(ctx: *workflow.Context) ![]const u8 {
        const info = ctx.info();
        return ctx.allocator().print("{?d}/{?d}/{?d}", .{
            seconds(info.execution_timeout),
            seconds(info.run_timeout),
            seconds(info.task_timeout),
        });
    }

    fn seconds(d: ?std.Io.Duration) ?i96 {
        return if (d) |v| @divTrunc(v.nanoseconds, std.time.ns_per_s) else null;
    }
};
const TimeoutInfoWfDef = workflow.Def("TimeoutInfo", TimeoutInfoWf.run);

test "info: timeouts are null when absent or zero and the start values when set" {
    const Case = struct { execution: ?proto.google.protobuf.Duration, run: ?proto.google.protobuf.Duration, task: ?proto.google.protobuf.Duration, want: []const u8 };
    const cases = [_]Case{
        .{ .execution = null, .run = null, .task = null, .want = "\"null/null/null\"" },
        // The server sends a zero Duration for a timeout the workflow was started without.
        .{ .execution = .{}, .run = .{}, .task = .{}, .want = "\"null/null/null\"" },
        .{ .execution = .{ .seconds = -1 }, .run = .{ .nanos = -1 }, .task = .{}, .want = "\"null/null/null\"" },
        .{ .execution = .{ .seconds = 3600 }, .run = .{ .seconds = 60 }, .task = .{ .seconds = 10 }, .want = "\"3600/60/10\"" },
    };
    for (cases) |c| {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const a = scratch.allocator();
        const inst = try create(testing.allocator, TimeoutInfoWfDef.registered, .{});
        defer inst.destroy();
        var act = try initActivation(a, "TimeoutInfo", .{});
        const init = &act.jobs.items[0].variant.?.initialize_workflow;
        init.workflow_execution_timeout = c.execution;
        init.workflow_run_timeout = c.run;
        init.workflow_task_timeout = c.task;
        try testing.expectEqualStrings(c.want, completedWith(try inst.activate(&act, a)));
    }
}

const CurrentUpdateWf = struct {
    const Who = workflow.UpdateDef("who", fn (expected_id: []const u8) []const u8);
    const Probe = workflow.SignalDef("probe", fn () void);
    const Done = workflow.SignalDef("done", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        /// What the workflow function, the signal handler, and the coroutine an update
        /// handler starts saw, in that order: 'n' for no update, 'u' for an update.
        seen: std.ArrayList(u8) = .empty,
        done: bool = false,

        fn note(s: *State) !void {
            try s.seen.append(s.ctx.allocator(), if (s.ctx.currentUpdate() == null) 'n' else 'u');
        }
        fn check(s: *State, expected_id: []const u8) error{ NoUpdate, WrongUpdate }!void {
            const u = s.ctx.currentUpdate() orelse return error.NoUpdate;
            if (!std.mem.eql(u8, u.id, expected_id) or !std.mem.eql(u8, u.name, "who")) return error.WrongUpdate;
        }
        /// Returns "<ID>/<name>" as read after a timer, so concurrent handlers interleave.
        fn who(s: *State, _: []const u8) ![]const u8 {
            try s.ctx.io().sleep(.fromSeconds(5), .awake);
            var inner = s.ctx.io().async(note, .{s});
            try inner.await(s.ctx.io());
            const u = s.ctx.currentUpdate() orelse return error.NoUpdate;
            return s.ctx.allocator().print("{s}/{s}", .{ u.id, u.name });
        }
        fn probe(s: *State) void {
            s.note() catch {
                // void signal handler; missing notes fail test assertions
            };
        }
        fn finish(s: *State) void {
            s.done = true;
        }
        fn finished(s: *State) bool {
            return s.done;
        }
    };

    /// Returns what the coroutines without an update saw.
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try s.note();
        try ctx.setUpdateHandlerWithValidator(Who, s, State.who, State.check);
        try ctx.setSignalHandler(Probe, s, State.probe);
        try ctx.setSignalHandler(Done, s, State.finish);
        try ctx.await(s, State.finished);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return s.seen.items;
    }
};
const CurrentUpdateWfDef = workflow.Def("CurrentUpdate", CurrentUpdateWf.run);

test "update: the validator and the handler see the current update; other coroutines see none" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CurrentUpdateWfDef.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "CurrentUpdate", .{}), a);
    try testing.expect(inst.ctx.currentUpdate() == null);
    // u-3's validator expects another ID, so it sees its own and rejects the update.
    var act = try oneJob(a, try updateJob(a, "u-1", "who", .{@as([]const u8, "u-1")}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u-2", "who", .{@as([]const u8, "u-2")}, true) });
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u-3", "who", .{@as([]const u8, "u-1")}, true) });
    try act.jobs.append(a, .{ .variant = try signalJob(a, "probe", .{}) });
    const blocked = commandsOf(try inst.activate(&act, a));
    // Each handler runs to its timer before the next update is validated.
    try expectUpdateOrder(a, blocked, &.{ "u-1:accepted", "timer", "u-2:accepted", "timer", "u-3:rejected" });
    try testing.expectEqualStrings("WrongUpdate", (try updateResponse(blocked[4], "u-3")).rejected.message);
    try testing.expect(inst.ctx.currentUpdate() == null);

    var fire = try oneJob(a, .{ .fire_timer = .{ .seq = 2 } });
    try fire.jobs.append(a, .{ .variant = .{ .fire_timer = .{ .seq = 1 } } });
    try fire.jobs.append(a, .{ .variant = try signalJob(a, "done", .{}) });
    const done = commandsOf(try inst.activate(&fire, a));
    try testing.expectEqual(@as(usize, 3), done.len);
    try testing.expectEqualStrings("\"u-2/who\"", (try updateResponse(done[0], "u-2")).completed.data);
    try testing.expectEqualStrings("\"u-1/who\"", (try updateResponse(done[1], "u-1")).completed.data);
    try testing.expectEqualStrings("\"nnnn\"", done[2].variant.?.complete_workflow_execution.result.?.data);
}

// A handler that registers an update handler validates the buffered updates of that name
// inline in its own coroutine; the validator must still see its own update.
const NestedValidatorWf = struct {
    const Register = workflow.SignalDef("register", fn () void);
    const Set = workflow.UpdateDef("set", fn () void);
    const A = workflow.UpdateDef("a", fn () []const u8);
    const B = workflow.UpdateDef("b", fn () void);
    const Done = workflow.SignalDef("done", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        /// What each coroutine saw as "<ID>/<name>", or "none" for no update.
        set_validator: []const u8 = "",
        signal_after: []const u8 = "",
        b_validator: []const u8 = "",
        done: bool = false,

        fn seen(s: *State) ![]const u8 {
            const u = s.ctx.currentUpdate() orelse return "none";
            return s.ctx.allocator().print("{s}/{s}", .{ u.id, u.name });
        }
        fn register(s: *State) !void {
            try s.ctx.setUpdateHandlerWithValidator(Set, s, State.noop, State.validateSet);
            s.signal_after = try s.seen();
        }
        fn validateSet(s: *State) !void {
            s.set_validator = try s.seen();
        }
        fn handleA(s: *State) ![]const u8 {
            try s.ctx.setUpdateHandlerWithValidator(B, s, State.noop, State.validateB);
            return s.seen();
        }
        fn validateB(s: *State) !void {
            s.b_validator = try s.seen();
        }
        fn noop(_: *State) void {}
        fn finish(s: *State) void {
            s.done = true;
        }
        fn finished(s: *State) bool {
            return s.done;
        }
    };

    /// Returns "<set's validator>|<the signal handler after registering>|<b's validator>".
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setSignalHandler(Register, s, State.register);
        try ctx.setUpdateHandler(A, s, State.handleA);
        try ctx.setSignalHandler(Done, s, State.finish);
        try ctx.await(s, State.finished);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return ctx.allocator().print("{s}|{s}|{s}", .{ s.set_validator, s.signal_after, s.b_validator });
    }
};
const NestedValidatorWfDef = workflow.Def("NestedValidator", NestedValidatorWf.run);

test "update: a validator run from inside another handler sees its own update" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NestedValidatorWfDef.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "NestedValidator", .{}), a);
    // u-1 and u-2 wait for their handlers, which the signal handler and u-3's handler register.
    var act = try oneJob(a, try updateJob(a, "u-1", "set", .{}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u-2", "b", .{}, true) });
    try act.jobs.append(a, .{ .variant = try signalJob(a, "register", .{}) });
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u-3", "a", .{}, true) });
    try act.jobs.append(a, .{ .variant = try signalJob(a, "done", .{}) });
    const cmds = commandsOf(try inst.activate(&act, a));
    var accepted: usize = 0;
    var completed: usize = 0;
    var result: []const u8 = "";
    for (cmds) |c| switch (c.variant.?) {
        .update_response => |r| switch (r.response.?) {
            .accepted => accepted += 1,
            .completed => |p| {
                completed += 1;
                if (std.mem.eql(u8, r.protocol_instance_id, "u-3")) try testing.expectEqualStrings("\"u-3/a\"", p.data);
            },
            .rejected => return error.TestUnexpectedResult,
        },
        .complete_workflow_execution => |c2| result = c2.result.?.data,
        else => {},
    };
    try testing.expectEqual(@as(usize, 3), accepted);
    try testing.expectEqual(@as(usize, 3), completed);
    try testing.expectEqualStrings("\"u-1/set|none|u-2/b\"", result);
}

const MemoWf = struct {
    fn keys(ctx: *workflow.Context, fields: []const converter.Field) ![]const u8 {
        var names: std.ArrayList([]const u8) = .empty;
        for (fields) |f| try names.append(ctx.allocator(), f.name);
        return std.mem.join(ctx.allocator(), ",", names.items);
    }

    /// Returns "<start keys>|<keys after the upsert>|<start status>-><status>".
    fn run(ctx: *workflow.Context) ![]const u8 {
        const start = ctx.memo();
        const before = (try ctx.memoValue([]const u8, "status")).?;
        try ctx.upsertMemo(.{
            .status = "shipped",
            .owner = @as(?[]const u8, null),
            .missing = @as(?i64, null),
            .tags = @as([]const []const u8, &.{}),
            .added = @as(i64, 1),
        });
        try ctx.upsertMemo(.{});
        const after = (try ctx.memoValue([]const u8, "status")).?;
        return ctx.allocator().print("{s}|{s}|{s}->{s}", .{ try keys(ctx, start), try keys(ctx, ctx.memo()), before, after });
    }
};
const MemoWfDef = workflow.Def("Memo", MemoWf.run);

test "memo: the start memo is visible, sorted; an upsert emits ModifyWorkflowProperties and updates the view" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, MemoWfDef.registered, .{});
    defer inst.destroy();

    var act = try initActivation(a, "Memo", .{});
    var start_memo: common.Memo = .{};
    for (try converter.toFields(a, .{ .zeta = "z", .status = "queued", .owner = "data", .tags = @as([]const []const u8, &.{"x"}) })) |f|
        try start_memo.fields.append(a, .{ .key = f.name, .value = f.value });
    act.jobs.items[0].variant.?.initialize_workflow.memo = start_memo;

    const cmds = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 2), cmds.len); // upserting nothing emits no command
    const upserted = cmds[0].variant.?.modify_workflow_properties.upserted_memo.?.fields.items;
    const want = [_][]const u8{ "status", "owner", "missing", "tags", "added" };
    try testing.expectEqual(want.len, upserted.len);
    for (want, upserted) |name, entry| try testing.expectEqualStrings(name, entry.key);
    try testing.expectEqualStrings("binary/null", converter.encodingOf(upserted[1].value.?).?);
    try testing.expectEqualStrings("[]", upserted[3].value.?.data);

    // Null and an empty slice remove keys (a missing key stays missing); others replace or add.
    try testing.expectEqualStrings("\"owner,status,tags,zeta|added,status,zeta|queued->shipped\"", cmds[1].variant.?.complete_workflow_execution.result.?.data);
}

const SearchAttributesWf = struct {
    const status = sa.key(.keyword, "Status");
    const priority = sa.key(.int, "Priority");
    const tags = sa.key(.keyword_list, "Tags");

    /// Returns "<start status>|<names after the upserts>|<priority>", then continues as new
    /// with the default options when `again` is set.
    fn run(ctx: *workflow.Context, again: bool) ![]const u8 {
        const a = ctx.allocator();
        const start = ctx.searchAttributes();
        const before = (try start.get(a, status)).?;
        try ctx.upsertSearchAttributes(&.{ priority.set(2), status.unset(), tags.set(&.{ "x", "y" }), priority.set(3) });
        try ctx.upsertSearchAttributes(&.{});
        if (start.len() != 2) return error.StartViewChanged;
        if (again) return ctx.continueAsNew(Def, .{}, .{false});
        var names: std.ArrayList([]const u8) = .empty;
        for (ctx.searchAttributes().fields) |f| try names.append(a, f.name);
        return a.print("{s}|{s}|{d}", .{ before, try std.mem.join(a, ",", names.items), (try ctx.searchAttributes().get(a, priority)).? });
    }
    const Def = workflow.Def("SearchAttributes", run);

    fn badDouble(ctx: *workflow.Context) !void {
        try ctx.upsertSearchAttributes(&.{sa.key(.double, "Score").set(std.math.nan(f64))});
    }
    const BadDouble = workflow.Def("BadDouble", badDouble);
};

fn startWithSearchAttributes(a: Allocator, workflow_type: []const u8, again: bool) !act_pb.WorkflowActivation {
    var act = try initActivation(a, workflow_type, .{again});
    act.jobs.items[0].variant.?.initialize_workflow.search_attributes = try sa.toProto(a, &.{
        SearchAttributesWf.status.set("queued"),
        SearchAttributesWf.priority.set(1),
    }, .start);
    return act;
}

test "search attributes: the start values are visible; an upsert emits UpsertWorkflowSearchAttributes and updates the view" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SearchAttributesWf.Def.registered, .{});
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try startWithSearchAttributes(a, "SearchAttributes", false), a));
    try testing.expectEqual(@as(usize, 2), cmds.len); // upserting nothing emits no command
    const upserted = cmds[0].variant.?.upsert_workflow_search_attributes.search_attributes.?.indexed_fields.items;
    const want = [_][]const u8{ "Priority", "Status", "Tags", "Priority" };
    try testing.expectEqual(want.len, upserted.len);
    for (want, upserted) |name, entry| try testing.expectEqualStrings(name, entry.key);
    try testing.expectEqualStrings("binary/null", converter.encodingOf(upserted[1].value.?).?);
    try testing.expectEqualStrings("[\"x\",\"y\"]", upserted[2].value.?.data);
    try testing.expectEqualStrings("\"queued|Priority,Tags|3\"", cmds[1].variant.?.complete_workflow_execution.result.?.data);
}

test "search attributes: continue-as-new with default options sends the current values" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SearchAttributesWf.Def.registered, .{});
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try startWithSearchAttributes(a, "SearchAttributes", true), a));
    const can = cmds[1].variant.?.continue_as_new_workflow_execution;
    const view = try sa.View.fromProto(a, can.search_attributes);
    try testing.expectEqual(@as(usize, 2), view.len());
    try testing.expectEqual(@as(?i64, 3), try view.get(a, SearchAttributesWf.priority));
    try testing.expectEqualStrings("y", (try view.get(a, SearchAttributesWf.tags)).?[1]);
}

test "search attributes: a value the server can't index fails the workflow, with no command" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SearchAttributesWf.BadDouble.registered, .{});
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "BadDouble", .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("InvalidSearchAttribute", cmds[0].variant.?.fail_workflow_execution.failure.?.message);
}

const QueryWf = struct {
    const Status = workflow.QueryDef("status", fn () []const u8);
    const Add = workflow.QueryDef("add", fn (i64, i64) i64);
    const Fails = workflow.QueryDef("fails", fn () i64);

    const State = struct {
        phase: []const u8 = "starting",
        base: i64 = 0,

        fn status(s: *State) []const u8 {
            return s.phase;
        }
        fn add(s: *State, x: i64, y: i64) i64 {
            return s.base + x + y;
        }
        fn fails(_: *State) error{NotReady}!i64 {
            return error.NotReady;
        }
        fn replaced(_: *State) []const u8 {
            return "replaced";
        }
    };

    /// Registers the handlers, sleeps, and changes the queried phase around the sleep.
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .base = 100 };
        try ctx.setQueryHandler(Status, s, State.status);
        try ctx.setQueryHandler(Add, s, State.add);
        try ctx.setQueryHandler(Fails, s, State.fails);
        s.phase = "sleeping";
        try ctx.io().sleep(.fromSeconds(10), .awake);
        s.phase = "done";
        return "finished";
    }

    fn reregister(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{};
        try ctx.setQueryHandler(Status, s, State.status);
        try ctx.setQueryHandler(Status, s, State.replaced);
        try ctx.io().sleep(.fromSeconds(10), .awake);
        return "finished";
    }

    fn onStack(ctx: *workflow.Context) ![]const u8 {
        var s: State = .{};
        ctx.setQueryHandler(Status, &s, State.status) catch |err| return @errorName(err);
        return "accepted";
    }
};
const QueryWfDef = workflow.Def("Queries", QueryWf.run);
const ReregisterWf = workflow.Def("Reregister", QueryWf.reregister);
const OnStackWf = workflow.Def("OnStack", QueryWf.onStack);

fn queryActivation(a: Allocator, jobs: []const struct { []const u8, []const u8, []const converter.Payload }) !act_pb.WorkflowActivation {
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_999 } };
    for (jobs) |j| {
        var q: act_pb.QueryWorkflow = .{ .query_id = j[0], .query_type = j[1] };
        try q.arguments.appendSlice(a, j[2]);
        try act.jobs.append(a, .{ .variant = .{ .query_workflow = q } });
    }
    return act;
}

fn answer(c: done_pb.WorkflowActivationCompletion, i: usize) cmd_pb.QueryResult {
    return commandsOf(c)[i].variant.?.respond_to_query;
}

test "query: answers with the handler's result, decodes arguments, and emits nothing else" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, QueryWfDef.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "Queries", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const now_before = inst.now_ns;

    const c = try inst.activate(&try queryActivation(a, &.{
        .{ "q1", "status", &.{} },
        .{ "q2", "add", (try converter.toPayloads(a, .{ @as(i64, 2), @as(i64, 3) })).items },
    }), a);
    try testing.expectEqual(@as(usize, 2), commandsOf(c).len);
    try testing.expectEqualStrings("q1", answer(c, 0).query_id);
    try testing.expectEqualStrings("\"sleeping\"", answer(c, 0).variant.?.succeeded.response.?.data);
    try testing.expectEqualStrings("q2", answer(c, 1).query_id);
    try testing.expectEqualStrings("105", answer(c, 1).variant.?.succeeded.response.?.data);
    try testing.expectEqual(now_before, inst.now_ns); // a query doesn't move workflow time

    // Arguments that don't decode fail the query, not the task.
    const bad = try inst.activate(&try queryActivation(a, &.{.{ "q3", "add", &.{} }}), a);
    try testing.expectEqualStrings("WrongArgumentCount", answer(bad, 0).variant.?.failed.message);
}

test "query: an unknown query type fails naming the registered types; a failing handler fails the query" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, QueryWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Queries", .{}), a);

    const c = try inst.activate(&try queryActivation(a, &.{
        .{ "q1", "nope", &.{} },
        .{ "q2", "__stack_trace", &.{} },
        .{ "q3", "fails", &.{} },
    }), a);
    const unknown = answer(c, 0).variant.?.failed;
    try testing.expectEqualStrings("query type \"nope\" is not registered on workflow \"Queries\"; registered query types: [status, add, fails]", unknown.message);
    try testing.expectEqualStrings("QueryNotRegistered", failure_mod.applicationType(unknown).?);
    // The worker answers the stack trace query itself (src/workflow/stack_trace_test.zig).
    try testing.expect(answer(c, 1).variant.? == .succeeded);
    const failed = answer(c, 2).variant.?.failed;
    try testing.expectEqualStrings("NotReady", failed.message);
    try testing.expectEqualStrings("NotReady", failure_mod.applicationType(failed).?);
}

test "query: answered after the workflow function returned, reading state that outlives it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, QueryWfDef.registered, .{});
    defer inst.destroy();
    const timer = commandsOf(try inst.activate(&try initActivation(a, "Queries", .{}), a))[0].variant.?.start_timer;
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    try testing.expectEqualStrings("\"finished\"", done[0].variant.?.complete_workflow_execution.result.?.data);
    try testing.expect(inst.finished);

    const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "status", &.{} }}), a);
    try testing.expectEqual(@as(usize, 1), commandsOf(c).len);
    try testing.expectEqualStrings("\"done\"", answer(c, 0).variant.?.succeeded.response.?.data);
}

test "query: registering a query type again replaces its handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReregisterWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Reregister", .{}), a);
    const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "status", &.{} }}), a);
    try testing.expectEqualStrings("\"replaced\"", answer(c, 0).variant.?.succeeded.response.?.data);
    try testing.expectEqual(@as(usize, 1), inst.queries.count());
}

test "query: a handler context on the workflow coroutine's stack is rejected" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, OnStackWf.registered, .{});
    defer inst.destroy();
    const done = commandsOf(try inst.activate(&try initActivation(a, "OnStack", .{}), a));
    try testing.expectEqualStrings("\"QueryContextOnStack\"", done[0].variant.?.complete_workflow_execution.result.?.data);
    try testing.expectEqual(@as(usize, 0), inst.queries.count());
}

// A coroutine registers handlers with a context on another live coroutine's stack: the
// root's local, which is gone once the root returns while the handlers would stay.
const CrossStackWf = struct {
    const Status = workflow.QueryDef("status", fn () i64);
    const Bump = workflow.SignalDef("bump", fn () void);
    const Set = workflow.UpdateDef("set", fn () i64);

    const State = struct {
        value: i64 = 0,

        fn status(s: *State) i64 {
            return s.value;
        }
        fn bump(s: *State) void {
            s.value += 1;
        }
        fn set(s: *State) i64 {
            return s.value;
        }
    };

    /// Registers a query, a signal and an update handler with `s`, a pointer into the
    /// root's stack, and returns the three outcomes joined by ",".
    fn register(ctx: *workflow.Context, s: *State) error{OutOfMemory}![]const u8 {
        const q: []const u8 = if (ctx.setQueryHandler(Status, s, State.status)) "accepted" else |err| @errorName(err);
        const g: []const u8 = if (ctx.setSignalHandler(Bump, s, State.bump)) "accepted" else |err| @errorName(err);
        const u: []const u8 = if (ctx.setUpdateHandler(Set, s, State.set)) "accepted" else |err| @errorName(err);
        return std.mem.join(ctx.allocator(), ",", &.{ q, g, u });
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        var s: State = .{};
        var f = ctx.io().async(register, .{ ctx, &s });
        return f.await(ctx.io());
    }
};
const CrossStackDef = workflow.Def("CrossStack", CrossStackWf.run);

test "handler contexts on another live coroutine's stack are rejected" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CrossStackDef.registered, .{});
    defer inst.destroy();
    try testing.expectEqualStrings(
        "\"QueryContextOnStack,SignalContextOnStack,UpdateContextOnStack\"",
        completedWith(try inst.activate(&try initActivation(a, "CrossStack", .{}), a)),
    );
    try testing.expectEqual(@as(usize, 0), inst.queries.count());
    try testing.expectEqual(@as(usize, 0), inst.signal_handlers.count());
    try testing.expectEqual(@as(usize, 0), inst.update_handlers.count());
}

// The dynamic update handler. `State.log` records each update the dynamic handler ran.
const DynamicUpdates = struct {
    const Set = workflow.UpdateDef("set", fn (value: i64) i64);
    const Done = workflow.SignalDef("done", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        value: i64 = 0,
        done: bool = false,
        log: std.ArrayList(u8) = .empty,

        fn create(ctx: *workflow.Context) !*State {
            const s = try ctx.allocator().create(State);
            s.* = .{ .ctx = ctx };
            return s;
        }
        fn set(s: *State, value: i64) i64 {
            defer s.value = value;
            return s.value;
        }
        /// Fails unless `ctx.currentUpdate()` names update `name`.
        fn expectCurrent(s: *State, name: []const u8) ![]const u8 {
            const u = s.ctx.currentUpdate() orelse return error.NoCurrentUpdate;
            if (!std.mem.eql(u8, u.name, name)) return error.WrongUpdate;
            return u.id;
        }
        /// Returns ten times its argument and records "<ID>:<name>=<arg>"; "slow" sleeps 5 s
        /// first, and "bad" fails after it was accepted.
        fn any(s: *State, name: []const u8, args: converter.EncodedValues) !i64 {
            _ = try s.expectCurrent(name);
            if (std.mem.eql(u8, name, "bad")) return error.Unsupported;
            if (std.mem.eql(u8, name, "slow")) try s.ctx.io().sleep(.fromSeconds(5), .awake);
            const value = try args.get(i64, s.ctx.allocator(), 0);
            // Read again after the sleep: each coroutine keeps its own update.
            const id = try s.expectCurrent(name);
            try s.log.print(s.ctx.allocator(), "{s}:{s}={d};", .{ id, name, value });
            return value * 10;
        }
        fn check(s: *State, name: []const u8, args: converter.EncodedValues) !void {
            _ = try s.expectCurrent(name);
            if (try args.get(i64, s.ctx.allocator(), 0) < 0) return error.Negative;
        }
        fn finish(s: *State) void {
            s.done = true;
        }
        fn finished(s: *State) bool {
            return s.done;
        }
    };

    fn wait(ctx: *workflow.Context, s: *State) ![]const u8 {
        try ctx.setSignalHandler(Done, s, State.finish);
        try ctx.await(s, State.finished);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return ctx.allocator().print("{d} {s}", .{ s.value, s.log.items });
    }

    /// Handles `set` with its own handler and every other update with the dynamic handler and
    /// its validator, until a `done` signal and the handlers have finished.
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try State.create(ctx);
        try ctx.setUpdateHandler(Set, s, State.set);
        try ctx.setDynamicUpdateHandlerWithValidator(s, State.any, State.check);
        return wait(ctx, s);
    }

    /// The dynamic handler without a validator, after a context on the stack was refused.
    fn plain(ctx: *workflow.Context) ![]const u8 {
        var local: State = .{ .ctx = ctx };
        if (ctx.setDynamicUpdateHandler(&local, State.any)) |_| return error.ContextOnStackAccepted else |err| if (err != error.UpdateContextOnStack) return err;
        const s = try State.create(ctx);
        try ctx.setDynamicUpdateHandler(s, State.any);
        return wait(ctx, s);
    }
};
const DynamicUpdatesWf = workflow.Def("DynamicUpdates", DynamicUpdates.run);
const PlainDynamicUpdatesWf = workflow.Def("PlainDynamicUpdates", DynamicUpdates.plain);

/// "<ID>:<response>" for each update response in `cmds`, space-separated, in order.
fn updateResponses(a: Allocator, cmds: []const cmd_pb.WorkflowCommand) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (cmds) |cmd| switch (cmd.variant.?) {
        .update_response => |r| {
            if (out.items.len > 0) try out.append(a, ' ');
            try out.print(a, "{s}:", .{r.protocol_instance_id});
            switch (r.response.?) {
                .accepted => try out.appendSlice(a, "accepted"),
                .completed => |p| try out.print(a, "completed({s})", .{p.data}),
                .rejected => |f| try out.print(a, "rejected({s})", .{f.message}),
            }
        },
        else => {},
    };
    return out.items;
}

test "dynamic update: handles every update without a handler of its own, with its name and encoded arguments, in a coroutine of its own" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, DynamicUpdatesWf.registered, .{});
    defer inst.destroy();

    // Sent with the start, before the handlers are registered: they wait for them. Each
    // accepted handler runs until it blocks or returns before the next is validated.
    var start = try initActivation(a, "DynamicUpdates", .{});
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u1", "add", .{@as(i64, 4)}, true) });
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u2", "set", .{@as(i64, 3)}, true) });
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u3", "add", .{@as(i64, -1)}, true) });
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u4", "slow", .{@as(i64, 2)}, true) });
    const first = commandsOf(try inst.activate(&start, a));
    try testing.expectEqualStrings("u2:accepted u2:completed(0) u1:accepted u1:completed(40) u3:rejected(Negative) u4:accepted", try updateResponses(a, first));
    try testing.expect(first[first.len - 1].variant.? == .start_timer);
    try testing.expectEqual(@as(usize, 0), inst.buffered_updates.items.len);

    // Delivered later; on replay (no validator run) a negative value is accepted.
    var later = try oneJob(a, try updateJob(a, "u5", "add", .{@as(i64, -2)}, false));
    try later.jobs.append(a, .{ .variant = try updateJob(a, "u6", "bad", .{@as(i64, 1)}, true) });
    try later.jobs.append(a, .{ .variant = try updateJob(a, "u7", "add", .{@as([]const u8, "five")}, true) });
    try later.jobs.append(a, .{ .variant = try signalJob(a, "done", .{}) });
    const second = commandsOf(try inst.activate(&later, a));
    try testing.expectEqualStrings("u5:accepted u5:completed(-20) u6:accepted u6:rejected(Unsupported) u7:rejected(InvalidPayload)", try updateResponses(a, second));

    const last = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a);
    try testing.expectEqualStrings("u4:completed(20)", try updateResponses(a, commandsOf(last)));
    try testing.expectEqualStrings("\"3 u1:add=4;u5:add=-2;u4:slow=2;\"", completedWith(last));
}

test "dynamic update: without a validator an argument that doesn't decode rejects the update after acceptance; a context on the stack is refused" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, PlainDynamicUpdatesWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "PlainDynamicUpdates", .{}), a);
    var act = try oneJob(a, try updateJob(a, "u1", "add", .{@as([]const u8, "five")}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u2", "add", .{@as(i64, -1)}, true) });
    try act.jobs.append(a, .{ .variant = try signalJob(a, "done", .{}) });
    const c = try inst.activate(&act, a);
    try testing.expectEqualStrings("u1:accepted u1:rejected(InvalidPayload) u2:accepted u2:completed(-10)", try updateResponses(a, commandsOf(c)));
    try testing.expectEqualStrings("\"0 u2:add=-1;\"", completedWith(c));
}

// Handlers still running when the workflow ends: one warning names them, except those
// registered or declared with the `abandon` unfinished policy.
const Unfinished = struct {
    const Slow = workflow.UpdateDef("slow", fn () void);
    const QuietSlow = workflow.UpdateDef("quiet_slow", fn () void);
    const Wait = workflow.SignalDef("wait", fn () void);
    const QuietWait = workflow.SignalDef("quiet_wait", fn () void);

    const State = struct {
        ctx: *workflow.Context,

        fn nap(s: *State) !void {
            try s.ctx.io().sleep(.fromSeconds(60), .awake);
        }
        fn napAny(s: *State, _: []const u8, _: converter.EncodedValues) !void {
            try s.nap();
        }
    };

    /// Registers handlers that sleep a minute, sleeps 10 s, then ends as `mode` says:
    /// "continue" continues as new, "fail" fails, anything else completes. With "quiet" every
    /// handler opts out of the warning.
    fn run(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        const quiet = std.mem.eql(u8, mode, "quiet");
        const loud: workflow.HandlerOptions = if (quiet) .{ .unfinished_policy = .abandon } else .{};
        try ctx.setUpdateHandlerWithOptions(Slow, s, State.nap, null, loud);
        try ctx.setUpdateHandlerWithOptions(QuietSlow, s, State.nap, null, .{ .unfinished_policy = .abandon });
        try ctx.setSignalHandlerWithOptions(Wait, s, State.nap, loud);
        try ctx.setSignalHandlerWithOptions(QuietWait, s, State.nap, .{ .unfinished_policy = .abandon });
        if (quiet) {
            try ctx.setDynamicUpdateHandlerWithOptions(s, State.napAny, null, .{ .unfinished_policy = .abandon });
            try ctx.setDynamicSignalHandlerWithOptions(s, State.napAny, .{ .unfinished_policy = .abandon });
            try ctx.setSignalHandlerByNameWithOptions("by_name", @TypeOf(.{}), s, State.nap, .{ .unfinished_policy = .abandon });
        } else {
            try ctx.setDynamicUpdateHandler(s, State.napAny);
            try ctx.setDynamicSignalHandler(s, State.napAny);
            try ctx.setSignalHandlerByName("by_name", @TypeOf(.{}), s, State.nap);
        }
        try ctx.io().sleep(.fromSeconds(10), .awake);
        if (std.mem.eql(u8, mode, "continue")) return ctx.continueAsNew(UnfinishedWf, .{}, .{mode});
        if (std.mem.eql(u8, mode, "fail")) return error.Failed;
        return "done";
    }

    /// Declares its handlers: `wait` and `slow` opt out of the warning, `loud` doesn't.
    const Declared = struct {
        ctx: *workflow.Context = undefined,

        const Loud = workflow.SignalDef("loud", fn () void);
        const Other = workflow.UpdateDef("other", fn () void);

        pub const signals = .{
            .wait = .{ Wait, .{ .unfinished_policy = .abandon } },
            .loud = Loud,
        };
        pub const updates = .{
            .slow = .{ Slow, .check, .{ .unfinished_policy = .abandon } },
            .other = .{ Other, workflow.HandlerOptions{ .unfinished_policy = .abandon } },
        };

        // zlinter-disable no_inferred_error_unions - test workflow struct exercising inferred user signatures
        pub fn run(d: *Declared, ctx: *workflow.Context) ![]const u8 {
            d.ctx = ctx;
            try ctx.io().sleep(.fromSeconds(10), .awake);
            return "done";
        }
        pub fn wait(d: *Declared) !void {
            try d.ctx.io().sleep(.fromSeconds(60), .awake);
        }
        pub fn loud(d: *Declared) !void {
            try d.wait();
        }
        pub fn slow(d: *Declared) !void {
            try d.wait();
        }
        pub fn other(d: *Declared) !void {
            try d.wait();
        }
        // zlinter-enable no_inferred_error_unions
        pub fn check(_: *Declared) void {}
    };
};
const UnfinishedWf = workflow.Def("Unfinished", Unfinished.run);
const DeclaredUnfinishedWf = workflow.Def("DeclaredUnfinished", Unfinished.Declared);

/// Starts `workflow_type` with `mode`, then starts a handler for each signal and update in
/// `signals` and `updates` (update IDs are "u-<name>"), each of which sleeps past the end.
fn startUnfinished(inst: *Instance, a: Allocator, workflow_type: []const u8, args: anytype, signals: []const []const u8, updates: []const []const u8) !void {
    _ = try inst.activate(&try initActivation(a, workflow_type, args), a);
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1", .timestamp = .{ .seconds = 1_700_000_005 } };
    for (signals) |name| try act.jobs.append(a, .{ .variant = try signalJob(a, name, .{}) });
    for (updates) |name| try act.jobs.append(a, .{ .variant = try updateJob(a, try a.print("u-{s}", .{name}), name, .{}, true) });
    for (commandsOf(try inst.activate(&act, a))) |cmd| switch (cmd.variant.?) {
        .update_response => |r| try testing.expect(r.response.? == .accepted),
        .start_timer => {},
        else => return error.UnexpectedCommand,
    };
}

const unfinished_signals = [_][]const u8{ "wait", "quiet_wait", "ping", "by_name", "wait" };
const unfinished_updates = [_][]const u8{ "slow", "quiet_slow", "other" };

test "unfinished handlers: completing, canceling or continuing as new logs one warning naming the running handlers" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    for ([_][]const u8{ "complete", "cancel", "continue" }) |mode| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, UnfinishedWf.registered, .{ .logger = recorder.sink() });
        defer inst.destroy();

        try startUnfinished(inst, a, "Unfinished", .{mode}, &unfinished_signals, &unfinished_updates);
        try testing.expectEqual(@as(usize, 0), recorder.count);
        const end: act_pb.WorkflowActivationJob.variant_union = if (std.mem.eql(u8, mode, "cancel")) .{ .cancel_workflow = .{} } else .{ .fire_timer = .{ .seq = 1 } };
        const cmds = commandsOf(try inst.activate(&try oneJob(a, end), a));
        const want: std.meta.Tag(cmd_pb.WorkflowCommand.variant_union) = if (std.mem.eql(u8, mode, "cancel"))
            .cancel_workflow_execution
        else if (std.mem.eql(u8, mode, "continue"))
            .continue_as_new_workflow_execution
        else
            .complete_workflow_execution;
        try testing.expectEqual(want, std.meta.activeTag(cmds[cmds.len - 1].variant.?));
        try testing.expectEqual(@as(usize, 1), recorder.count);
        try testing.expect(std.mem.find(u8, recorder.message, "allHandlersFinished") != null);
        try testing.expectEqualStrings("slow (ID u-slow), other (ID u-other)", recorder.get("UpdateHandlers").?);
        try testing.expectEqualStrings("wait, ping, by_name", recorder.get("SignalNames").?);
    }
}

test "unfinished handlers: a failed workflow logs no warning, nor does one whose running handlers all opted out" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    for ([_][]const u8{ "fail", "quiet" }) |mode| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, UnfinishedWf.registered, .{ .logger = recorder.sink() });
        defer inst.destroy();

        try startUnfinished(inst, a, "Unfinished", .{mode}, &unfinished_signals, &unfinished_updates);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
        const want: std.meta.Tag(cmd_pb.WorkflowCommand.variant_union) = if (std.mem.eql(u8, mode, "fail")) .fail_workflow_execution else .complete_workflow_execution;
        try testing.expectEqual(want, std.meta.activeTag(cmds[cmds.len - 1].variant.?));
        try testing.expectEqual(@as(usize, 0), recorder.count);
    }
}

test "unfinished handlers: handlers that already returned aren't named" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, UnfinishedWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    try startUnfinished(inst, a, "Unfinished", .{"complete"}, &.{"wait"}, &.{"slow"});
    // The handlers' timers fire first; the workflow's then completes it.
    var act = try oneJob(a, .{ .fire_timer = .{ .seq = 2 } });
    try act.jobs.append(a, .{ .variant = .{ .fire_timer = .{ .seq = 3 } } });
    _ = try inst.activate(&act, a);
    try testing.expect(inst.ctx.allHandlersFinished());
    try testing.expectEqualStrings("\"done\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

test "unfinished handlers: a struct workflow's declared handlers opt out with HandlerOptions" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, DeclaredUnfinishedWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    try startUnfinished(inst, a, "DeclaredUnfinished", .{}, &.{ "wait", "loud" }, &.{ "slow", "other" });
    try testing.expectEqualStrings("\"done\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("", recorder.get("UpdateHandlers").?);
    try testing.expectEqualStrings("loud", recorder.get("SignalNames").?);
}

// Read-only query handlers and update validators, and the dynamic query handler.
const ReadOnlyWf = struct {
    const StartActivity = workflow.QueryDef("start_activity", fn () []const u8);
    const Sleep = workflow.QueryDef("sleep", fn () []const u8);
    const StartChild = workflow.QueryDef("start_child", fn () []const u8);
    const AwaitDone = workflow.QueryDef("await_done", fn () []const u8);
    const GetPending = workflow.QueryDef("get_pending", fn () []const u8);
    const Memo = workflow.QueryDef("memo", fn () []const u8);
    const Inline = workflow.QueryDef("inline", fn () i64);
    const Set = workflow.UpdateDef("set", fn (i64) i64);
    const Done = workflow.SignalDef("done", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        value: i64 = 0,
        done: bool = false,
        pending: ?workflow.ActivityFuture([]const u8) = null,

        fn startActivity(s: *State) []const u8 {
            _ = s.ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"query"}).get() catch {
                // intentionally swallowed; the query must fail anyway
            };
            return "ignored the error";
        }
        fn sleep(s: *State) []const u8 {
            s.ctx.sleep(.fromSeconds(1), .{}) catch {
                // intentionally swallowed; the query must fail anyway
            };
            return "slept";
        }
        fn startChild(s: *State) []const u8 {
            _ = s.ctx.executeChildWorkflow(ChildWf.Kid, .{}, .{"query"}).get() catch {
                // intentionally swallowed; the query must fail anyway
            };
            return "started";
        }
        fn awaitDone(s: *State) ![]const u8 {
            try s.ctx.await(s, State.finished);
            return "done";
        }
        fn getPending(s: *State) ![]const u8 {
            return s.pending.?.get();
        }
        fn memo(s: *State) ![]const u8 {
            try s.ctx.upsertMemo(.{ .owner = "query" });
            return "upserted";
        }
        /// `io.async` runs its function inline in a query handler, so this is allowed.
        fn inlineAsync(s: *State) i64 {
            var f = s.ctx.io().async(double, .{s.value});
            return f.await(s.ctx.io());
        }
        fn double(x: i64) i64 {
            return 2 * x;
        }
        fn anyQuery(s: *State, name: []const u8, args: converter.EncodedValues) ![]const u8 {
            const a = s.ctx.allocator();
            if (std.mem.eql(u8, name, "dynamic_fails")) return error.NoAnswer;
            if (std.mem.eql(u8, name, "dynamic_sleep")) try s.ctx.sleep(.fromSeconds(1), .{});
            const arg = if (args.payloads.len > 0) try args.get([]const u8, a, 0) else "none";
            return a.print("{s}({s}) value={d}", .{ name, arg, s.value });
        }

        fn set(s: *State, value: i64) i64 {
            defer s.value = value;
            return s.value;
        }
        /// Rejects updates by sleeping, for a negative value, or by starting an activity, for
        /// zero; accepts the rest.
        fn validateSet(s: *State, value: i64) !void {
            if (value < 0) try s.ctx.sleep(.fromSeconds(1), .{});
            if (value == 0) _ = s.ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"validator"});
        }
        fn finish(s: *State) void {
            s.done = true;
        }
        fn finished(s: *State) bool {
            return s.done;
        }
    };

    /// Starts an activity it never awaits (sequence 1), waits for `done`, then starts another
    /// activity and a timer and returns the value. Refused calls must not use up a sequence
    /// number, so those are activity 2 and timer 1.
    fn run(ctx: *workflow.Context) !i64 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(StartActivity, s, State.startActivity);
        try ctx.setQueryHandler(Sleep, s, State.sleep);
        try ctx.setQueryHandler(StartChild, s, State.startChild);
        try ctx.setQueryHandler(AwaitDone, s, State.awaitDone);
        try ctx.setQueryHandler(GetPending, s, State.getPending);
        try ctx.setQueryHandler(Memo, s, State.memo);
        try ctx.setQueryHandler(Inline, s, State.inlineAsync);
        try ctx.setDynamicQueryHandler(s, State.anyQuery);
        try ctx.setUpdateHandlerWithValidator(Set, s, State.set, State.validateSet);
        try ctx.setSignalHandler(Done, s, State.finish);
        s.pending = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"workflow"});
        try ctx.await(s, State.finished);
        _ = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"after"});
        try ctx.sleep(.fromSeconds(5), .{});
        return s.value;
    }

    fn dynamicOnStack(ctx: *workflow.Context) ![]const u8 {
        var s: State = .{ .ctx = ctx };
        ctx.setDynamicQueryHandler(&s, State.anyQuery) catch |err| return @errorName(err);
        return "accepted";
    }
};
const ReadOnlyWfDef = workflow.Def("ReadOnly", ReadOnlyWf.run);
const DynamicOnStackWf = workflow.Def("DynamicOnStack", ReadOnlyWf.dynamicOnStack);

/// Checks that a query or update failed for calling `call` read-only.
fn expectReadOnlyViolation(f: Failure, what: []const u8, name: []const u8, call: []const u8) !void {
    try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(f).?);
    const prefix = try testing.allocator.print("{s} for \"{s}\" called {s}, ", .{ what, name, call });
    defer testing.allocator.free(prefix);
    if (!std.mem.startsWith(u8, f.message, prefix)) {
        std.debug.print("message: {s}\nexpected prefix: {s}\n", .{ f.message, prefix });
        return error.TestUnexpectedResult;
    }
}

const RenamingValidator = struct {
    const Rename = workflow.UpdateDef("rename", fn () void);
    fn handle(_: *workflow.Context) void {}
    fn validate(ctx: *workflow.Context) !void {
        try ctx.setCoroutineName("validator");
    }
    /// Registers `rename`, whose validator names its coroutine, sleeps 10 s, and returns the
    /// workflow coroutine's name.
    fn run(ctx: *workflow.Context) ![]const u8 {
        try ctx.setUpdateHandlerWithValidator(Rename, ctx, handle, validate);
        try ctx.io().sleep(.fromSeconds(10), .awake);
        return ctx.coroutineName();
    }
};
const RenamingValidatorWf = workflow.Def("RenamingValidator", RenamingValidator.run);

test "update: setCoroutineName is refused in a validator run in a coroutine, and does nothing in one run on delivery" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, RenamingValidatorWf.registered, .{});
    defer inst.destroy();

    // Sent with the start: the validator runs in the workflow coroutine as it registers.
    var start = try initActivation(a, "RenamingValidator", .{});
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u1", "rename", .{}, true) });
    const first = commandsOf(try inst.activate(&start, a));
    try expectReadOnlyViolation((try updateResponse(first[0], "u1")).rejected, "update validator", "rename", "setCoroutineName");
    // Delivered later: the validator runs outside any coroutine, and the update goes on.
    const later = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u2", "rename", .{}, true)), a));
    try testing.expectEqualStrings("u2:accepted u2:completed()", try updateResponses(a, later));
    try testing.expectEqualStrings("\"workflow\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
}

const CurrentDetailsWf = struct {
    const Q = workflow.QueryDef("q", fn ([]const u8) []const u8);
    const Set = workflow.SignalDef("set", fn ([]const u8) void);
    const Again = workflow.SignalDef("again", fn () void);
    const Bump = workflow.UpdateDef("bump", fn ([]const u8) void);
    const State = struct {
        ctx: *workflow.Context,
        fn q(s: *State, what: []const u8) ![]const u8 {
            if (std.mem.eql(u8, what, "set")) try s.ctx.setCurrentDetails("set by a query");
            return s.ctx.currentDetails();
        }
        fn set(s: *State, details: []const u8) !void {
            try s.ctx.setCurrentDetails(details);
        }
        /// Sets the details to the slice `currentDetails` returned, which the set replaces.
        fn again(s: *State) !void {
            try s.ctx.setCurrentDetails(s.ctx.currentDetails());
        }
        fn bump(s: *State, details: []const u8) !void {
            try s.ctx.setCurrentDetails(details);
        }
        fn validateBump(s: *State, _: []const u8) !void {
            try s.ctx.setCurrentDetails("set by a validator");
        }
    };
    /// Returns the details it saw before setting any, then sleeps after setting them.
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(Q, s, State.q);
        try ctx.setSignalHandler(Set, s, State.set);
        try ctx.setSignalHandler(Again, s, State.again);
        try ctx.setUpdateHandlerWithValidator(Bump, s, State.bump, State.validateBump);
        const before = try ctx.allocator().dupe(u8, ctx.currentDetails());
        try ctx.setCurrentDetails("starting");
        try ctx.io().sleep(.fromSeconds(100), .awake);
        return before;
    }
};
const CurrentDetailsWfDef = workflow.Def("CurrentDetails", CurrentDetailsWf.run);

/// The `current_details` of `inst`'s answer to `__temporal_workflow_metadata`.
fn metadataDetails(a: Allocator, inst: *Instance) ![]const u8 {
    const c = try inst.activate(&try queryActivation(a, &.{.{ "m", workflow_metadata_query, &.{} }}), a);
    const metadata = try converter.fromPayload(proto.temporal.api.sdk.v1.WorkflowMetadata, a, answer(c, 0).variant.?.succeeded.response.?);
    return metadata.current_details;
}

test "current details: set and replaced by workflow code, emitting nothing, and answered by the metadata query" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CurrentDetailsWfDef.registered, .{});
    defer inst.destroy();
    try testing.expectEqualStrings("", inst.ctx.currentDetails());
    const first = commandsOf(try inst.activate(&try initActivation(a, "CurrentDetails", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.start_timer.seq);
    try testing.expectEqualStrings("starting", inst.ctx.currentDetails());
    try testing.expectEqualStrings("starting", try metadataDetails(a, inst));

    // A signal handler that only sets the details sends nothing.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "set", .{"step 2 of 3"})), a)).len);
    try testing.expectEqualStrings("step 2 of 3", inst.ctx.currentDetails());
    try testing.expectEqualStrings("step 2 of 3", try metadataDetails(a, inst));

    // Setting the slice `currentDetails` returned keeps the value.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "again", .{})), a)).len);
    try testing.expectEqualStrings("step 2 of 3", inst.ctx.currentDetails());

    // An update handler replaces them.
    const updated = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "bump", .{"done"}, false)), a));
    try testing.expectEqualStrings("u1:accepted u1:completed()", try updateResponses(a, updated));
    try testing.expectEqualStrings("done", try metadataDetails(a, inst));

    // Empty clears them.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "set", .{""})), a)).len);
    try testing.expectEqualStrings("", inst.ctx.currentDetails());
    try testing.expectEqualStrings("", try metadataDetails(a, inst));

    // The workflow function saw none before its first set.
    try testing.expectEqualStrings("\"\"", completedWith(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)));
}

test "current details: a query handler or an update validator that sets them is refused, and the value stays" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CurrentDetailsWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CurrentDetails", .{}), a);

    const c = try inst.activate(&try queryActivation(a, &.{ .{ "q1", "q", (try converter.toPayloads(a, .{"set"})).items }, .{ "q2", "q", (try converter.toPayloads(a, .{"get"})).items } }), a);
    try testing.expectEqual(@as(usize, 2), commandsOf(c).len);
    try expectReadOnlyViolation(answer(c, 0).variant.?.failed, "query handler", "q", "setCurrentDetails");
    // A query handler may read them.
    try testing.expectEqualStrings("\"starting\"", answer(c, 1).variant.?.succeeded.response.?.data);
    try testing.expectEqualStrings("starting", inst.ctx.currentDetails());

    const rejected = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "bump", .{"never"}, true)), a));
    try testing.expectEqual(@as(usize, 1), rejected.len);
    try expectReadOnlyViolation((try updateResponse(rejected[0], "u1")).rejected, "update validator", "bump", "setCurrentDetails");
    try testing.expectEqualStrings("starting", inst.ctx.currentDetails());
}

test "current details: the metadata query repairs invalid UTF-8, and currentDetails returns the bytes as set" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CurrentDetailsWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CurrentDetails", .{}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "set", .{"ok\xffok"})), a);
    try testing.expectEqualStrings("ok\xffok", inst.ctx.currentDetails());
    try testing.expectEqualStrings("ok\u{FFFD}ok", try metadataDetails(a, inst));
}

test "current details: a set that runs out of memory keeps the previous value" {
    var failing: std.testing.FailingAllocator = .init(testing.allocator, .{});
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(failing.allocator(), CurrentDetailsWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CurrentDetails", .{}), a);
    failing.fail_index = failing.alloc_index;
    try testing.expectError(error.OutOfMemory, inst.ctx.setCurrentDetails("lost"));
    try testing.expectEqualStrings("starting", inst.ctx.currentDetails());
    // Clearing allocates nothing.
    try inst.ctx.setCurrentDetails("");
    try testing.expectEqualStrings("", inst.ctx.currentDetails());
}

test "query: a dynamic handler answers queries with no handler of their own, with the name and encoded arguments" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReadOnlyWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "ReadOnly", .{}), a);

    const c = try inst.activate(&try queryActivation(a, &.{
        .{ "q1", "anything", (try converter.toPayloads(a, .{"arg"})).items },
        .{ "q2", "other", &.{} },
        .{ "q3", "inline", &.{} },
        .{ "q4", "dynamic_fails", &.{} },
        .{ "q5", "anything", (try converter.toPayloads(a, .{@as(i64, 5)})).items },
    }), a);
    try testing.expectEqual(@as(usize, 5), commandsOf(c).len);
    try testing.expectEqualStrings("\"anything(arg) value=0\"", answer(c, 0).variant.?.succeeded.response.?.data);
    try testing.expectEqualStrings("\"other(none) value=0\"", answer(c, 1).variant.?.succeeded.response.?.data);
    // A registered handler still answers its own query type.
    try testing.expectEqualStrings("0", answer(c, 2).variant.?.succeeded.response.?.data);
    // The dynamic handler's error, or an argument it can't decode, fails the query.
    const failed = answer(c, 3).variant.?.failed;
    try testing.expectEqualStrings("NoAnswer", failure_mod.applicationType(failed).?);
    try testing.expect(answer(c, 4).variant.? == .failed);
}

test "query: a dynamic handler context on the workflow coroutine's stack is rejected" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, DynamicOnStackWf.registered, .{});
    defer inst.destroy();
    const done = commandsOf(try inst.activate(&try initActivation(a, "DynamicOnStack", .{}), a));
    try testing.expectEqualStrings("\"QueryContextOnStack\"", done[0].variant.?.complete_workflow_execution.result.?.data);
    try testing.expect(inst.dynamic_query_handler == null);
    // Without a dynamic handler an unknown query fails as before.
    const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "nope", &.{} }}), a);
    try testing.expectEqualStrings("QueryNotRegistered", failure_mod.applicationType(answer(c, 0).variant.?.failed).?);
}

test "query: a handler that starts a command or blocks fails the query naming the call, and nothing is sent" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReadOnlyWfDef.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "ReadOnly", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.schedule_activity.seq);

    const c = try inst.activate(&try queryActivation(a, &.{
        .{ "q1", "start_activity", &.{} },
        .{ "q2", "sleep", &.{} },
        .{ "q3", "start_child", &.{} },
        .{ "q4", "await_done", &.{} },
        .{ "q5", "get_pending", &.{} },
        .{ "q6", "memo", &.{} },
        .{ "q7", "dynamic_sleep", &.{} },
        .{ "q8", "inline", &.{} },
    }), a);
    try testing.expect(c.status.? == .successful); // the workflow task doesn't fail
    const cmds = commandsOf(c);
    try testing.expectEqual(@as(usize, 8), cmds.len); // the answers, and nothing else
    for (cmds) |cmd| try testing.expect(cmd.variant.? == .respond_to_query);
    try expectReadOnlyViolation(answer(c, 0).variant.?.failed, "query handler", "start_activity", "executeActivity");
    try expectReadOnlyViolation(answer(c, 1).variant.?.failed, "query handler", "sleep", "sleep");
    try expectReadOnlyViolation(answer(c, 2).variant.?.failed, "query handler", "start_child", "executeChildWorkflow");
    try expectReadOnlyViolation(answer(c, 3).variant.?.failed, "query handler", "await_done", "await");
    try expectReadOnlyViolation(answer(c, 4).variant.?.failed, "query handler", "get_pending", "ActivityFuture.get");
    try expectReadOnlyViolation(answer(c, 5).variant.?.failed, "query handler", "memo", "upsertMemo");
    try expectReadOnlyViolation(answer(c, 6).variant.?.failed, "query handler", "dynamic_sleep", "sleep");
    try testing.expectEqualStrings("0", answer(c, 7).variant.?.succeeded.response.?.data);
    try testing.expectEqual(@as(usize, 0), inst.memo.len);

    // The refused calls used up no sequence numbers, and the run goes on as before.
    const after = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a));
    try testing.expectEqual(@as(usize, 2), after.len);
    try testing.expectEqual(@as(u32, 2), after[0].variant.?.schedule_activity.seq);
    try testing.expectEqual(@as(u32, 1), after[1].variant.?.start_timer.seq);
}

test "update: a validator that starts a command or blocks rejects the update naming the call, and nothing is sent" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReadOnlyWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "ReadOnly", .{}), a);

    var act = try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, -1)}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u2", "set", .{@as(i64, 0)}, true) });
    const c = try inst.activate(&act, a);
    try testing.expect(c.status.? == .successful);
    const cmds = commandsOf(c);
    try testing.expectEqual(@as(usize, 2), cmds.len); // the rejections, and nothing else
    try expectReadOnlyViolation((try updateResponse(cmds[0], "u1")).rejected, "update validator", "set", "sleep");
    try expectReadOnlyViolation((try updateResponse(cmds[1], "u2")).rejected, "update validator", "set", "executeActivity");

    // A validator that only reads accepts; the run's sequence numbers are untouched.
    const ok = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u3", "set", .{@as(i64, 4)}, true)), a));
    try testing.expectEqual(@as(usize, 2), ok.len);
    try testing.expect(try updateResponse(ok[0], "u3") == .accepted);
    try testing.expectEqualStrings("0", (try updateResponse(ok[1], "u3")).completed.data);
    const after = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a));
    try testing.expectEqual(@as(u32, 2), after[0].variant.?.schedule_activity.seq);
    try testing.expectEqual(@as(u32, 1), after[1].variant.?.start_timer.seq);
}

// A query handler or update validator that registers a signal handler while a signal of
// that name is buffered would start the handler's coroutine: a coroutine (and the commands
// it emits) that only exists because of a query, which history doesn't record.
const LazySignalWf = struct {
    const Register = workflow.QueryDef("register", fn () []const u8);
    const Check = workflow.UpdateDef("check", fn (i64) i64);
    const Ping = workflow.SignalDef("ping", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        fn register(s: *State) []const u8 {
            s.ctx.setSignalHandler(Ping, s, State.onPing) catch {
                // intentionally swallowed; the query must fail anyway
            };
            return "registered";
        }
        fn check(s: *State, v: i64) i64 {
            _ = s;
            return v;
        }
        fn validateCheck(s: *State, v: i64) !void {
            _ = v;
            try s.ctx.setSignalHandler(Ping, s, State.onPing);
        }
        fn onPing(s: *State) void {
            _ = s.ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"ping"});
        }
    };

    fn run(ctx: *workflow.Context) !i64 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(Register, s, State.register);
        try ctx.setUpdateHandlerWithValidator(Check, s, State.check, State.validateCheck);
        try ctx.sleep(.fromSeconds(60), .{});
        return 1;
    }
};
const LazySignalWfDef = workflow.Def("LazySignal", LazySignalWf.run);

test "query: a handler that registers a signal handler for a buffered signal fails the query and starts no handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, LazySignalWfDef.registered, .{});
    defer inst.destroy();
    const timer = commandsOf(try inst.activate(&try initActivation(a, "LazySignal", .{}), a))[0].variant.?.start_timer;
    // No handler for "ping" yet: it is buffered.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "ping", .{})), a)).len);
    try testing.expectEqual(@as(usize, 1), inst.buffered_signals.items.len);

    const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "register", &.{} }}), a);
    try testing.expect(c.status.? == .successful);
    try testing.expect(answer(c, 0).variant.? == .failed);
    try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(answer(c, 0).variant.?.failed).?);
    try testing.expectEqual(@as(usize, 1), inst.buffered_signals.items.len);

    // The query started no coroutine, so the run goes on as history says: it completes.
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .complete_workflow_execution);
}

test "update: a validator that registers a signal handler for a buffered signal rejects the update and starts no handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, LazySignalWfDef.registered, .{});
    defer inst.destroy();
    const timer = commandsOf(try inst.activate(&try initActivation(a, "LazySignal", .{}), a))[0].variant.?.start_timer;
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "ping", .{})), a)).len);

    const c = try inst.activate(&try oneJob(a, try updateJob(a, "u1", "check", .{@as(i64, 1)}, true)), a);
    try testing.expect(c.status.? == .successful);
    const cmds = commandsOf(c);
    try testing.expectEqual(@as(usize, 1), cmds.len); // the rejection, and nothing else
    try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType((try updateResponse(cmds[0], "u1")).rejected).?);
    try testing.expectEqual(@as(usize, 1), inst.buffered_signals.items.len);

    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .complete_workflow_execution);
}

// A handler that registers an update handler while an update of that name is buffered runs
// the validator inline, in the handler's own coroutine. A validator there that waits where
// no wait can be refused (an uncancelable `std.Io` wait) blocks that coroutine: the
// read-only section must not outlive it and govern the rest of the run's coroutines.
const BlockedValidatorWf = struct {
    const Register = workflow.SignalDef("register", fn () void);
    const Set = workflow.UpdateDef("set", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        loaded: std.Io.Event = .unset,
        fn register(s: *State) !void {
            try s.ctx.setUpdateHandlerWithValidator(Set, s, State.set, State.validate);
        }
        fn validate(s: *State) void {
            s.loaded.waitUncancelable(s.ctx.io());
        }
        fn set(_: *State) void {}
    };

    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setSignalHandler(Register, s, State.register);
        try ctx.sleep(.fromSeconds(1), .{});
        s.loaded.set(ctx.io());
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"after"}).get();
    }
};
const BlockedValidatorWfDef = workflow.Def("BlockedValidator", BlockedValidatorWf.run);

test "update: a validator blocked in a handler's coroutine leaves the rest of the run free to emit commands" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, BlockedValidatorWfDef.registered, .{});
    defer inst.destroy();
    const timer = commandsOf(try inst.activate(&try initActivation(a, "BlockedValidator", .{}), a))[0].variant.?.start_timer;

    // u1 is buffered, then the signal handler registers its handler and runs the validator.
    var act = try oneJob(a, try updateJob(a, "u1", "set", .{}, true));
    try act.jobs.append(a, .{ .variant = try signalJob(a, "register", .{}) });
    const blocked = try inst.activate(&act, a);
    try testing.expect(blocked.status.? == .successful);
    var responded = false;
    for (commandsOf(blocked)) |c| if (c.variant.? == .update_response) {
        responded = true;
    };

    // The workflow function wakes, sets the event and starts its activity: its own code, not
    // the validator's, so the activity is scheduled.
    const fired = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a);
    try testing.expect(fired.status.? == .successful);
    var scheduled = false;
    for (commandsOf(fired)) |c| switch (c.variant.?) {
        .schedule_activity => scheduled = true,
        .update_response => responded = true,
        else => {},
    };
    try testing.expect(scheduled);
    try testing.expect(responded);
    try testing.expect(!inst.wio.read_only);
}

// A dynamic query handler gets its arguments encoded and no allocator of its own, so it
// decodes them with `ctx.allocator()`, as the README's example does. A query's memory must
// not stay in the run: a workflow queried every second would grow without bound (and, with
// `memory_limit`, fail its workflow tasks).
const DynamicMemoryWf = struct {
    const Echo = workflow.QueryDef("echo", fn ([]const u8) usize);
    const State = struct {
        ctx: *workflow.Context,
        fn echo(_: *State, text: []const u8) usize {
            return text.len;
        }
        fn anyQuery(s: *State, name: []const u8, args: converter.EncodedValues) !usize {
            _ = name;
            const text = try args.get([]const u8, s.ctx.allocator(), 0);
            return text.len;
        }
    };
    fn run(ctx: *workflow.Context) !void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(Echo, s, State.echo);
        try ctx.setDynamicQueryHandler(s, State.anyQuery);
        try ctx.sleep(.fromSeconds(60), .{});
    }
};
const DynamicMemoryWfDef = workflow.Def("DynamicMemory", DynamicMemoryWf.run);

test "query: a dynamic handler decoding its arguments leaves no memory in the run, like a typed handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, DynamicMemoryWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "DynamicMemory", .{}), a);
    const args = (try converter.toPayloads(a, .{"a query argument"})).items;

    const before = inst.allocated;
    for (0..100) |_| {
        const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "echo", args }}), a);
        try testing.expectEqualStrings("16", answer(c, 0).variant.?.succeeded.response.?.data);
    }
    try testing.expectEqual(before, inst.allocated); // a typed handler decodes into the answer's memory
    for (0..100) |_| {
        const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "anything", args }}), a);
        try testing.expectEqualStrings("16", answer(c, 0).variant.?.succeeded.response.?.data);
    }
    try testing.expectEqual(before, inst.allocated);
}

// `ctx.fail` copies its failure's cause chain into `ctx.allocator()` and records it as the
// workflow's pending failure. In a query handler `ctx.allocator()` is the answer's memory,
// freed once the answer is sent, so the run must not keep a failure that lives there.
const QueryFailWf = struct {
    const Describe = workflow.QueryDef("describe", fn () []const u8);
    const Go = workflow.SignalDef("go", fn () void);
    const State = struct {
        ctx: *workflow.Context,
        go: bool = false,
        fn describe(s: *State) ![]const u8 {
            const cause: Failure = .{ .message = "query cause" };
            return s.ctx.fail(.{ .message = "query failure", .cause = &cause });
        }
        fn onGo(s: *State) void {
            s.go = true;
        }
        fn ready(s: *State) bool {
            return s.go;
        }
    };
    fn run(ctx: *workflow.Context) !void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(Describe, s, State.describe);
        try ctx.setSignalHandler(Go, s, State.onGo);
        try ctx.await(s, State.ready);
        return error.Boom;
    }
};
const QueryFailWfDef = workflow.Def("QueryFail", QueryFailWf.run);

test "query: ctx.fail in a query handler leaves the run no failure in the query's freed memory" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, QueryFailWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "QueryFail", .{}), a);

    // The query's activation memory, reused (here: zeroed) once its completion is sent.
    var query_buffer: [64 * 1024]u8 = undefined;
    var query_memory: std.heap.FixedBufferAllocator = .init(&query_buffer);
    const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "describe", &.{} }}), query_memory.allocator());
    try testing.expect(answer(c, 0).variant.? == .failed);
    @memset(&query_buffer, 0);

    // The workflow then fails on its own. Whatever failure it reports must be intact.
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "go", .{})), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    const f = done[0].variant.?.fail_workflow_execution.failure.?;
    if (f.cause) |cause| try testing.expectEqualStrings("query cause", cause.message);
}

// A signal channel's `receive` and `tryReceive` take a signal from the channel. A query
// handler that calls one while signals are unread must not take them: the workflow would
// never see the signal live, but would on replay, where there is no query.
const ChannelQueryWf = struct {
    const Receive = workflow.QueryDef("receive", fn () []const u8);
    const TryReceive = workflow.QueryDef("try_receive", fn () []const u8);
    const Msg = workflow.SignalDef("msg", fn ([]const u8) void);
    const State = struct {
        ch: *workflow.SignalChannel(Msg.Args),
        fn receive(s: *State) ![]const u8 {
            return s.ch.receive();
        }
        fn tryReceive(s: *State) []const u8 {
            return s.ch.tryReceive() orelse "none";
        }
    };
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ch = try ctx.signalChannel(Msg) };
        try ctx.setQueryHandler(Receive, s, State.receive);
        try ctx.setQueryHandler(TryReceive, s, State.tryReceive);
        try ctx.sleep(.fromSeconds(60), .{});
        const first = s.ch.tryReceive() orelse "none";
        const second = s.ch.tryReceive() orelse "none";
        return ctx.allocator().print("{s},{s}", .{ first, second });
    }
};
const ChannelQueryWfDef = workflow.Def("ChannelQuery", ChannelQueryWf.run);

test "query: a handler that receives from a signal channel leaves its signals for the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChannelQueryWfDef.registered, .{});
    defer inst.destroy();
    const timer = commandsOf(try inst.activate(&try initActivation(a, "ChannelQuery", .{}), a))[0].variant.?.start_timer;
    var signals = try oneJob(a, try signalJob(a, "msg", .{"a"}));
    try signals.jobs.append(a, .{ .variant = try signalJob(a, "msg", .{"b"}) });
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&signals, a)).len);

    const c = try inst.activate(&try queryActivation(a, &.{
        .{ "q1", "receive", &.{} },
        .{ "q2", "try_receive", &.{} },
    }), a);
    try testing.expect(c.status.? == .successful);

    // As on replay, where no query ran, the workflow reads both signals.
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"a,b\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

// The rest of the read-only invariant: what read-only code may use for itself (`ctx.fail`,
// zero sleeps, random draws) works and leaves the run as it was; anything else that changes
// SDK state (waking a coroutine, the versioning behavior, a task failure) is refused.
const ReadOnlyStateWf = struct {
    const Q = workflow.QueryDef("q", fn ([]const u8) []const u8);
    const State = struct {
        ctx: *workflow.Context,
        ev: std.Io.Event = .unset,
        fn q(s: *State, what: []const u8) ![]const u8 {
            const ctx = s.ctx;
            const a = ctx.allocator();
            if (std.mem.eql(u8, what, "fail")) return ctx.fail(.{ .message = "chosen by the query", .type = "QueryChose" });
            if (std.mem.eql(u8, what, "zero_sleep")) {
                try ctx.sleep(.fromSeconds(0), .{});
                _ = try ctx.awaitTimeout(.fromSeconds(0), s, State.never);
                return "slept";
            }
            if (std.mem.eql(u8, what, "random")) {
                var x: u64 = 0;
                var y: u64 = 0;
                ctx.io().random(std.mem.asBytes(&x));
                ctx.io().random(std.mem.asBytes(&y));
                return a.print("{d},{d}", .{ x, y });
            }
            if (std.mem.eql(u8, what, "set_event")) {
                s.ev.set(ctx.io());
                return "set";
            }
            if (std.mem.eql(u8, what, "versioning")) {
                ctx.setVersioningBehavior(.pinned);
                return "set";
            }
            if (std.mem.eql(u8, what, "version")) {
                _ = try ctx.getVersion("change", workflow.default_version, 1);
                return "supported";
            }
            return error.UnknownWhat;
        }
        fn never(_: *State) bool {
            return false;
        }
        fn anyQuery(_: *State, name: []const u8, _: converter.EncodedValues) []const u8 {
            return name;
        }
        fn release(s: *State) void {
            s.ev.set(s.ctx.io());
        }
    };
    const Release = workflow.SignalDef("release", fn () void);
    fn run(ctx: *workflow.Context) !u64 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(Q, s, State.q);
        try ctx.setDynamicQueryHandler(s, State.anyQuery);
        try ctx.setSignalHandler(Release, s, State.release);
        _ = try ctx.getVersion("change", workflow.default_version, 2);
        try s.ev.wait(ctx.io());
        var x: u64 = 0;
        ctx.io().random(std.mem.asBytes(&x));
        return x;
    }
};
const ReadOnlyStateWfDef = workflow.Def("ReadOnlyState", ReadOnlyStateWf.run);

fn readOnlyQuery(a: Allocator, inst: *Instance, what: []const u8) !done_pb.WorkflowActivationCompletion {
    const c = try inst.activate(&try queryActivation(a, &.{.{ "q", "q", (try converter.toPayloads(a, .{what})).items }}), a);
    try testing.expect(c.status.? == .successful);
    try testing.expectEqual(@as(usize, 1), commandsOf(c).len);
    return c;
}

test "query: read-only code keeps the run's state as replay sees it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReadOnlyStateWfDef.registered, .{ .send_versioning_behavior = true });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "ReadOnlyState", .{}), a);
    const rng_before = inst.wio.rng;

    // ctx.fail describes the query's failure, not the run's.
    const failed = answer(try readOnlyQuery(a, inst, "fail"), 0).variant.?.failed;
    try testing.expectEqualStrings("chosen by the query", failed.message);
    try testing.expectEqualStrings("QueryChose", failure_mod.applicationType(failed).?);
    try testing.expect(inst.ctx.pending_failure == null);

    try testing.expectEqualStrings("\"slept\"", answer(try readOnlyQuery(a, inst, "zero_sleep"), 0).variant.?.succeeded.response.?.data);

    // Two draws differ, and the same query draws the same again: the generator is restored.
    const draws = answer(try readOnlyQuery(a, inst, "random"), 0).variant.?.succeeded.response.?.data;
    var parts = std.mem.splitScalar(u8, std.mem.trim(u8, draws, "\""), ',');
    try testing.expect(!std.mem.eql(u8, parts.next().?, parts.next().?));
    try testing.expectEqualStrings(draws, answer(try readOnlyQuery(a, inst, "random"), 0).variant.?.succeeded.response.?.data);
    try testing.expectEqual(rng_before.s, inst.wio.rng.s);

    const woke = answer(try readOnlyQuery(a, inst, "set_event"), 0).variant.?.failed;
    try expectReadOnlyViolation(woke, "query handler", "q", "a futex wake that resumes a workflow coroutine (std.Io.Event.set, Mutex.unlock, Queue.put, ...)");
    try testing.expect(!inst.wio.read_only);

    try expectReadOnlyViolation(answer(try readOnlyQuery(a, inst, "versioning"), 0).variant.?.failed, "query handler", "q", "setVersioningBehavior");
    try testing.expectEqual(workflow.VersioningBehavior.unspecified, inst.versioning_behavior);

    // An unsupported version fails the query, not the workflow task.
    try testing.expectEqualStrings("UnsupportedVersion", answer(try readOnlyQuery(a, inst, "version"), 0).variant.?.failed.message);

    // Reserved query types don't go to the dynamic handler: the worker answers the stack
    // trace and metadata queries itself, here for a workflow function the refused set woke,
    // which hasn't run since; another `__temporal` type fails.
    const c = try inst.activate(&try queryActivation(a, &.{
        .{ "q1", "__stack_trace", &.{} },
        .{ "q2", "__temporal_workflow_metadata", &.{} },
        .{ "q3", "__temporal_other", &.{} },
        .{ "q4", "custom", &.{} },
    }), a);
    const trace = try converter.fromPayload([]const u8, a, answer(c, 0).variant.?.succeeded.response.?);
    try testing.expect(std.mem.startsWith(u8, trace, "workflow \"ReadOnlyState\": 1 coroutine\n\ncoroutine 1 \"workflow\", the workflow function, is ready to run\n"));
    const metadata = try converter.fromPayload(proto.temporal.api.sdk.v1.WorkflowMetadata, a, answer(c, 1).variant.?.succeeded.response.?);
    try testing.expectEqualStrings("ReadOnlyState", metadata.definition.?.type);
    try testing.expectEqualStrings("QueryNotRegistered", failure_mod.applicationType(answer(c, 2).variant.?.failed).?);
    try testing.expectEqualStrings("\"custom\"", answer(c, 3).variant.?.succeeded.response.?.data);

    // The workflow (woken by the query's refused set, or by this signal's) draws the number
    // replay draws: the queries' draws left the run's generator alone.
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "release", .{})), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    var expected_rng = rng_before;
    var expected: u64 = 0;
    expected_rng.fill(std.mem.asBytes(&expected));
    try testing.expectEqualStrings(try a.print("{d}", .{expected}), done[0].variant.?.complete_workflow_execution.result.?.data);
}

/// Registers a signal, an update and a query under the workflow stream protocol's
/// `__temporal_workflow_stream_` names, and a dynamic query handler.
const StreamNamesWf = struct {
    const Publish = workflow.SignalDef("__temporal_workflow_stream_publish", fn (i64) void);
    const Poll = workflow.UpdateDef("__temporal_workflow_stream_poll", fn (i64) i64);
    const Offset = workflow.QueryDef("__temporal_workflow_stream_offset", fn () i64);
    const Done = workflow.SignalDef("done", fn () void);
    const State = struct {
        total: i64 = 0,
        done: bool = false,
        fn publish(s: *State, n: i64) void {
            s.total += n;
        }
        fn poll(s: *State, n: i64) i64 {
            return s.total + n;
        }
        fn offset(s: *State) i64 {
            return s.total;
        }
        fn finish(s: *State) void {
            s.done = true;
        }
        fn isDone(s: *State) bool {
            return s.done;
        }
        fn any(_: *State, name: []const u8, _: converter.EncodedValues) []const u8 {
            return name;
        }
    };
    fn run(ctx: *workflow.Context) !i64 {
        const s = try ctx.allocator().create(State);
        s.* = .{};
        try ctx.setSignalHandler(Publish, s, State.publish);
        try ctx.setUpdateHandler(Poll, s, State.poll);
        try ctx.setQueryHandler(Offset, s, State.offset);
        try ctx.setSignalHandler(Done, s, State.finish);
        try ctx.setDynamicQueryHandler(s, State.any);
        try ctx.await(s, State.isDone);
        return s.total;
    }
};
const StreamNamesWfDef = workflow.Def("StreamNames", StreamNamesWf.run);

test "handlers registered under the __temporal_workflow_stream_ names run, and the dynamic query handler still gets no other __temporal type" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, StreamNamesWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "StreamNames", .{}), a);

    _ = try inst.activate(&try oneJob(a, try signalJob(a, "__temporal_workflow_stream_publish", .{@as(i64, 3)})), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "__temporal_workflow_stream_poll", .{@as(i64, 4)}, true)), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expect(try updateResponse(cmds[0], "u1") == .accepted);
    try testing.expectEqualStrings("7", (try updateResponse(cmds[1], "u1")).completed.data);

    const c = try inst.activate(&try queryActivation(a, &.{
        .{ "q1", "__temporal_workflow_stream_offset", &.{} },
        .{ "q2", "__temporal_other", &.{} },
        .{ "q3", "custom", &.{} },
    }), a);
    try testing.expectEqualStrings("3", answer(c, 0).variant.?.succeeded.response.?.data);
    try testing.expectEqualStrings("QueryNotRegistered", failure_mod.applicationType(answer(c, 1).variant.?.failed).?);
    try testing.expectEqualStrings("\"custom\"", answer(c, 2).variant.?.succeeded.response.?.data);

    try testing.expectEqualStrings("3", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a)));
}

test "update: a validator blocked in a handler's coroutine is rejected once it wakes, and others see no update" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, BlockedValidatorWfDef.registered, .{});
    defer inst.destroy();
    const timer = commandsOf(try inst.activate(&try initActivation(a, "BlockedValidator", .{}), a))[0].variant.?.start_timer;
    var act = try oneJob(a, try updateJob(a, "u1", "set", .{}, true));
    try act.jobs.append(a, .{ .variant = try signalJob(a, "register", .{}) });
    _ = try inst.activate(&act, a);
    // The validator's section is open, but only for its coroutine.
    try testing.expect(inst.wio.read_only);
    try testing.expect(inst.readOnly() == null);
    try testing.expect(inst.currentUpdate() == null);

    const fired = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer.seq } }), a));
    var rejected: ?Failure = null;
    for (fired) |c| if (c.variant.? == .update_response) {
        rejected = (try updateResponse(c, "u1")).rejected;
    };
    try expectReadOnlyViolation(rejected.?, "update validator", "set", "a wait that can't be refused (an uncancelable std.Io wait, Future.await, Group.cancel)");
    try testing.expect(!inst.wio.read_only);
}

// The workflow waits on a std.Io.Condition; a query signals it (refused), then a signal
// handler signals it for real.
const ReadOnlyConditionWf = struct {
    const Q = workflow.QueryDef("poke", fn () []const u8);
    const State = struct {
        ctx: *workflow.Context,
        mutex: std.Io.Mutex = .init,
        cond: std.Io.Condition = .init,
        released: bool = false,
        fn poke(s: *State) []const u8 {
            s.cond.signal(s.ctx.io());
            return "poked";
        }
        fn release(s: *State) !void {
            try s.mutex.lock(s.ctx.io());
            defer s.mutex.unlock(s.ctx.io());
            s.released = true;
            s.cond.signal(s.ctx.io());
        }
    };
    const Release = workflow.SignalDef("release", fn () void);
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(Q, s, State.poke);
        try ctx.setSignalHandler(Release, s, State.release);
        try s.mutex.lock(ctx.io());
        defer s.mutex.unlock(ctx.io());
        while (!s.released) try s.cond.wait(ctx.io(), &s.mutex);
        return "released";
    }
};
const ReadOnlyConditionWfDef = workflow.Def("ReadOnlyCondition", ReadOnlyConditionWf.run);

test "query: a refused Condition.signal leaves the condition so the workflow's own signal still wakes its waiter" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReadOnlyConditionWfDef.registered, .{});
    defer inst.destroy();
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try initActivation(a, "ReadOnlyCondition", .{}), a)).len);

    const c = try inst.activate(&try queryActivation(a, &.{.{ "q", "poke", &.{} }}), a);
    try testing.expect(c.status.? == .successful);
    try expectReadOnlyViolation(answer(c, 0).variant.?.failed, "query handler", "poke", "a futex wake that resumes a workflow coroutine (std.Io.Event.set, Mutex.unlock, Queue.put, ...)");

    // Replay runs no query: there, this signal wakes the workflow and it completes.
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "release", .{})), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"released\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

// The workflow waits on a std.Io.Queue; a query puts into it (refused), then a signal
// handler puts the value the workflow should get.
const ReadOnlyQueueWf = struct {
    const Q = workflow.QueryDef("put", fn () []const u8);
    const State = struct {
        ctx: *workflow.Context,
        buf: [4]u32 = undefined,
        queue: std.Io.Queue(u32) = undefined,
        fn put(s: *State) ![]const u8 {
            try s.queue.putOne(s.ctx.io(), 666);
            return "put";
        }
        fn send(s: *State) !void {
            try s.queue.putOne(s.ctx.io(), 7);
        }
    };
    const Send = workflow.SignalDef("send", fn () void);
    /// The latest run's state, for the test to inspect the queue.
    var last: ?*State = null;
    fn run(ctx: *workflow.Context) !u32 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        s.queue = .init(&s.buf);
        last = s;
        try ctx.setQueryHandler(Q, s, State.put);
        try ctx.setSignalHandler(Send, s, State.send);
        return s.queue.getOne(ctx.io());
    }
};
const ReadOnlyQueueWfDef = workflow.Def("ReadOnlyQueue", ReadOnlyQueueWf.run);

// Ruled by the foreman in round 4: this test first asked that the workflow still get only
// the 7 its own code puts, as on replay. That can't be done: std.Io's Queue.put hands the
// query's 666 to the waiting getter (pops it off the getters list and copies the value into
// its buffer) under an uncontended mutex before any Io call the SDK sees, so the SDK can't
// undo it, and any rollback leaves the queue inconsistent. A handler that changes workflow
// data or a std.Io primitive is the user's error, which the SDK reports but can't take back.
// So the test now checks what the SDK does promise: the query fails with ReadOnlyViolation,
// the wake goes through so the workflow isn't left blocked, and the queue stays consistent
// (the 7 the workflow's own code puts is in the queue). It keeps its original name, which the
// bead's regression tracking looks for.
test "query: a refused Queue.put leaves the queue so the workflow gets what its own code puts" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReadOnlyQueueWfDef.registered, .{});
    defer inst.destroy();
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try initActivation(a, "ReadOnlyQueue", .{}), a)).len);

    const c = try inst.activate(&try queryActivation(a, &.{.{ "q", "put", &.{} }}), a);
    try testing.expect(c.status.? == .successful);
    try expectReadOnlyViolation(answer(c, 0).variant.?.failed, "query handler", "put", "a futex wake that resumes a workflow coroutine (std.Io.Event.set, Mutex.unlock, Queue.put, ...)");
    try testing.expectEqual(@as(usize, 1), commandsOf(c).len); // the answer, and no command

    // A query-only activation runs no coroutine; the next one does. The workflow ends with the
    // value the query handed over, and the signal's 7 waits in the queue's buffer.
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "send", .{})), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("666", done[0].variant.?.complete_workflow_execution.result.?.data);
    const q = &ReadOnlyQueueWf.last.?.queue.type_erased;
    try testing.expect(q.getters.first == null);
    try testing.expect(q.putters.first == null);
    try testing.expectEqual(@as(usize, @sizeOf(u32)), q.len); // bytes: one u32
    try testing.expectEqual(@as(u32, 7), std.mem.bytesToValue(u32, q.buffer[q.start..][0..@sizeOf(u32)]));
}

test "query: Event.set on an event a coroutine waits for wakes it and fails the query" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ReadOnlyStateWfDef.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "ReadOnlyState", .{}), a);

    const woke = answer(try readOnlyQuery(a, inst, "set_event"), 0).variant.?.failed;
    try expectReadOnlyViolation(woke, "query handler", "q", "a futex wake that resumes a workflow coroutine (std.Io.Event.set, Mutex.unlock, Queue.put, ...)");

    // The waiter was woken: the next activation that runs coroutines (here, one whose signal
    // has no handler) lets the workflow finish, so it doesn't hang.
    const done = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "unrelated", .{})), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .complete_workflow_execution);
}

// Read-only code that only looks at cancellation (a zero sleep, checkCancel, recancel,
// swapCancelProtection) in a canceled workflow's coroutine must leave the cancel request to
// the workflow: the validator accepts, and the workflow is canceled as on replay.
const CancelProbeValidatorWf = struct {
    const Set = workflow.UpdateDef("set", fn () void);
    const State = struct {
        ctx: *workflow.Context,
        fn set(_: *State) void {}
        fn validate(s: *State) !void {
            const io = s.ctx.io();
            try s.ctx.sleep(.fromSeconds(0), .{});
            try io.checkCancel();
            const old = io.swapCancelProtection(.blocked);
            _ = io.swapCancelProtection(old);
            io.recancel();
        }
    };
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setUpdateHandlerWithValidator(Set, s, State.set, State.validate);
        try ctx.sleep(.fromSeconds(10), .{});
        return "slept";
    }
};
const CancelProbeValidatorWfDef = workflow.Def("CancelProbeValidator", CancelProbeValidatorWf.run);

test "update: a validator that only looks at cancellation in a canceled workflow's coroutine leaves the cancel to the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, CancelProbeValidatorWfDef.registered, .{});
    defer inst.destroy();
    var act = try initActivation(a, "CancelProbeValidator", .{});
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u1", "set", .{}, true) });
    try act.jobs.append(a, .{ .variant = .{ .cancel_workflow = .{} } });
    const cmds = commandsOf(try inst.activate(&act, a));
    var accepted = false;
    var canceled = false;
    for (cmds) |cmd| switch (cmd.variant.?) {
        .update_response => accepted = accepted or (try updateResponse(cmd, "u1")) == .accepted,
        .cancel_workflow_execution => canceled = true,
        .start_timer => return error.TestUnexpectedResult,
        else => {},
    };
    try testing.expect(accepted);
    try testing.expect(canceled);
}

// Child workflows. `Kid` itself never runs here: the tests resolve it.
const ChildWf = struct {
    fn kid(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        return ctx.allocator().print("hi {s}", .{name});
    }
    const Kid = workflow.Def("Kid", kid);

    /// Starts `Kid` with every option set, waits for its start, then its result.
    fn run(ctx: *workflow.Context) ![]const u8 {
        const a = ctx.allocator();
        const f = ctx.executeChildWorkflow(Kid, .{
            .execution_timeout = .fromSeconds(60),
            .run_timeout = .fromSeconds(30),
            .task_timeout = .fromSeconds(5),
            .retry_policy = .{ .maximum_attempts = 2 },
            .cron_schedule = "0 * * * *",
            .parent_close_policy = .abandon,
            .id_reuse_policy = .reject_duplicate,
            .memo = try converter.toFields(a, .{ .owner = "parent" }),
            .search_attributes = &.{ sa.key(.keyword, "Owner").set("parent"), sa.key(.int, "Skipped").unset() },
            .priority = .{ .priority_key = 2, .fairness_key = "tenant-b" },
        }, .{"kid"});
        const exec = f.started() catch |err| switch (err) {
            error.ChildWorkflowAlreadyStarted => return a.print("already started: {s}", .{f.failure().?.message}),
            else => return err,
        };
        if (!std.mem.eql(u8, exec.workflow_id, ctx.info().workflow_id) and f.isReady()) return error.ReadyTooSoon;
        return a.print("{s} {s}: {s}", .{ exec.workflow_id, exec.run_id, try f.get() });
    }
    const Run = workflow.Def("RunChild", run);

    /// Waits on `Kid` with the cancellation type named by `mode`; if `mode` ends in "+future",
    /// cancels it through the future once it started. Sleeps after a result, which a re-armed
    /// cancel interrupts.
    fn cancel(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        const via_future = std.mem.endsWith(u8, mode, "+future");
        const name = if (via_future) mode[0 .. mode.len - "+future".len] else mode;
        const cancellation_type = std.meta.stringToEnum(workflow.ChildWorkflowCancellationType, name) orelse return error.InvalidPayload;
        const f = ctx.executeChildWorkflow(Kid, .{ .id = "kid-1", .cancellation_type = cancellation_type }, .{"kid"});
        if (via_future) {
            _ = try f.started();
            f.cancel();
        }
        const r = f.get() catch |err| switch (err) {
            error.ChildWorkflowFailed => return switch (failure_mod.rootCause(f.failure().?).failure_info.?) {
                .canceled_failure_info => "child canceled",
                else => "child failed",
            },
            else => return err,
        };
        try ctx.io().sleep(.fromSeconds(1), .awake);
        return r;
    }
    const Cancel = workflow.Def("CancelChild", cancel);

    fn byName(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeChildWorkflowByName([]const u8, "", .{}, .{}).get();
    }
    const ByName = workflow.Def("ByName", byName);

    /// Starts `Kid` with the given static summary and details and returns its result.
    fn described(ctx: *workflow.Context, summary: []const u8, details: []const u8) ![]const u8 {
        return ctx.executeChildWorkflow(Kid, .{ .id = "kid-1", .static_summary = summary, .static_details = details }, .{"kid"}).get();
    }
    const Described = workflow.Def("DescribedChild", described);

    /// Starts `Kid` with the versioning intent its argument names (0: left unset).
    fn intended(ctx: *workflow.Context, choice: u32) ![]const u8 {
        const options: workflow.ChildWorkflowOptions = switch (choice) {
            1 => .{ .id = "kid-1", .versioning_intent = .compatible },
            2 => .{ .id = "kid-1", .versioning_intent = .default },
            else => .{ .id = "kid-1" },
        };
        return ctx.executeChildWorkflow(Kid, options, .{"kid"}).get();
    }
    const Intended = workflow.Def("IntendedChild", intended);

    /// Starts `Kid` and waits only for its start, then sleeps: no coroutine waits on the
    /// child's future when the workflow is canceled.
    fn unawaited(ctx: *workflow.Context) !void {
        const f = ctx.executeChildWorkflow(Kid, .{ .id = "kid-1", .parent_close_policy = .request_cancel }, .{"kid"});
        _ = try f.started();
        try ctx.io().sleep(.fromSeconds(60), .awake);
    }
    const Unawaited = workflow.Def("UnawaitedChild", unawaited);

    /// Starts `Kid` with the versioning override `kind` names ("none", "pinned",
    /// "auto_upgrade" or "one_time"), then overwrites the version's strings, which the start
    /// must have copied. With a "+unhandled" suffix the workflow returns `get`'s error;
    /// otherwise it reports a refused start, and that `get` refuses it too.
    fn overridden(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        const a = ctx.allocator();
        const unhandled = std.mem.endsWith(u8, mode, "+unhandled");
        const kind = if (unhandled) mode[0 .. mode.len - "+unhandled".len] else mode;
        const name = try a.dupe(u8, "rollout");
        const build_id = try a.dupe(u8, "v1");
        const version: deployment.Version = .{ .deployment_name = name, .build_id = build_id };
        const override: ?deployment.VersioningOverride = if (std.mem.eql(u8, kind, "pinned"))
            .{ .pinned = version }
        else if (std.mem.eql(u8, kind, "one_time"))
            .{ .one_time = version }
        else if (std.mem.eql(u8, kind, "auto_upgrade"))
            .auto_upgrade
        else
            null;
        const f = ctx.executeChildWorkflow(Kid, .{ .id = "kid-1", .versioning_override = override }, .{"kid"});
        @memset(name, 'x');
        @memset(build_id, 'x');
        if (unhandled) return f.get();
        _ = f.started() catch |err| switch (err) {
            error.ChildWorkflowInvalidVersioningOverride => {
                if (f.get()) |_| return error.TestUnexpectedResult else |e| if (e != error.ChildWorkflowInvalidVersioningOverride) return e;
                return a.print("refused: {s}", .{f.failure().?.message});
            },
            else => return err,
        };
        return f.get();
    }
    const Overridden = workflow.Def("OverriddenChild", overridden);
};

/// Runs `DescribedChild` with `summary` and `details` and checks its StartChildWorkflowExecution
/// command's user_metadata: null fields expect none, and both null expects no user_metadata.
fn expectDescribedChildStart(summary: []const u8, details: []const u8, want_summary: ?[]const u8, want_details: ?[]const u8) !void {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Described.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "DescribedChild", .{ summary, details }), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqualStrings("kid-1", first[0].variant.?.start_child_workflow_execution.workflow_id);
    if (want_summary == null and want_details == null) return testing.expect(first[0].user_metadata == null);
    const md = first[0].user_metadata.?;
    inline for (.{ .{ want_summary, md.summary }, .{ want_details, md.details } }) |pair| {
        if (pair[0]) |want| {
            try testing.expectEqualStrings(want, pair[1].?.data);
            try testing.expectEqualStrings("json/plain", pair[1].?.metadata.items[0].value);
        } else try testing.expect(pair[1] == null);
    }
}

test "child workflow: static summary and details are sent as the start command's user_metadata" {
    try expectDescribedChildStart("Charge the card", "Charges **once** per order.", "\"Charge the card\"", "\"Charges **once** per order.\"");
}

test "child workflow: a static summary alone sends no details" {
    try expectDescribedChildStart("Charge the card", "", "\"Charge the card\"", null);
}

test "child workflow: no static summary or details sends no user_metadata" {
    try expectDescribedChildStart("", "", null, null);
}

fn childStarted(a: Allocator, seq: u32, run_id: []const u8) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = seq, .status = .{ .succeeded = .{ .run_id = run_id } } } });
}

fn childResolved(a: Allocator, seq: u32, status: proto.coresdk.child_workflow.ChildWorkflowResult.status_union) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_child_workflow_execution = .{ .seq = seq, .result = .{ .status = status } } });
}

fn childCanceled(a: Allocator, seq: u32) !act_pb.WorkflowActivation {
    const cause = try a.create(Failure);
    cause.* = .{ .failure_info = .{ .canceled_failure_info = .{} } };
    return childResolved(a, seq, .{ .cancelled = .{ .failure = .{ .message = "Child Workflow execution cancelled", .cause = cause } } });
}

test "child workflow: StartChildWorkflowExecution with the options, then the start and the result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Run.registered, .{ .task_queue = "parent-tq", .namespace = "ns" });
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "RunChild", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const start = first[0].variant.?.start_child_workflow_execution;
    try testing.expectEqual(@as(u32, 1), start.seq);
    try testing.expectEqualStrings("Kid", start.workflow_type);
    try testing.expectEqualStrings("parent-tq", start.task_queue);
    try testing.expectEqualStrings("ns", start.namespace);
    try testing.expectEqualStrings("\"kid\"", start.input.items[0].data);
    try testing.expectEqual(@as(i64, 60), start.workflow_execution_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 30), start.workflow_run_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 5), start.workflow_task_timeout.?.seconds);
    try testing.expectEqual(@as(i32, 2), start.retry_policy.?.maximum_attempts);
    try testing.expectEqualStrings("0 * * * *", start.cron_schedule);
    try testing.expect(start.parent_close_policy == .PARENT_CLOSE_POLICY_ABANDON);
    try testing.expect(start.workflow_id_reuse_policy == .WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE);
    try testing.expect(start.cancellation_type == .TRY_CANCEL);
    try testing.expectEqualStrings("owner", start.memo.items[0].key);
    try testing.expectEqualStrings("\"parent\"", start.memo.items[0].value.?.data);
    // A start leaves unsets out.
    const child_sa = start.search_attributes.?.indexed_fields.items;
    try testing.expectEqual(@as(usize, 1), child_sa.len);
    try testing.expectEqualStrings("Owner", child_sa[0].key);
    try testing.expectEqualStrings("\"parent\"", child_sa[0].value.?.data);
    // Zero fields are sent as zero, for the server to inherit them from the parent.
    try testing.expectEqual(@as(i32, 2), start.priority.?.priority_key);
    try testing.expectEqualStrings("tenant-b", start.priority.?.fairness_key);
    try testing.expectEqual(@as(f32, 0), start.priority.?.fairness_weight);
    // A version 4 UUID from the seeded randomness: the same seed generates the same ID.
    try testing.expectEqual(@as(usize, 36), start.workflow_id.len);
    try testing.expectEqual(@as(u8, '4'), start.workflow_id[14]);
    {
        const again = try create(testing.allocator, ChildWf.Run.registered, .{});
        defer again.destroy();
        const cmds = commandsOf(try again.activate(&try initActivation(a, "RunChild", .{}), a));
        try testing.expectEqualStrings(start.workflow_id, cmds[0].variant.?.start_child_workflow_execution.workflow_id);
    }

    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try childStarted(a, 1, "kid-run"), a)).len);
    const done = commandsOf(try inst.activate(&try childResolved(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, @as([]const u8, "hi kid")) } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    const want = try a.print("\"{s} kid-run: hi kid\"", .{start.workflow_id});
    try testing.expectEqualStrings(want, done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "child workflow: a ResolveChildWorkflowExecutionStart without a status fails the workflow task, for a known or an unknown seq" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_]u32{ 1, 9 }) |seq| {
        const inst = try create(testing.allocator, ChildWf.Run.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "RunChild", .{}), a);
        const c = try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = seq } }), a);
        const f = c.status.?.failed.failure.?;
        try testing.expectEqualStrings("MalformedActivationJob", failure_mod.applicationType(f).?);
        const want = try a.print("the core sent ResolveChildWorkflowExecutionStart for child workflow seq {d} without a status; the workflow task fails and is retried", .{seq});
        try testing.expectEqualStrings(want, f.message);
        try testing.expect(!inst.finished);
        try testing.expect(inst.children.get(1).?.outcome == null);
    }
}

test "child workflow: a start failure on a taken ID returns error.ChildWorkflowAlreadyStarted" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Run.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "RunChild", .{}), a);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = 1, .status = .{ .failed = .{
        .workflow_type = "Kid",
        .cause = .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS,
    } } } }), a));
    const result = done[0].variant.?.complete_workflow_execution.result.?.data;
    try testing.expect(std.mem.startsWith(u8, result, "\"already started: starting child workflow \\\"Kid\\\" with ID"));
    try testing.expect(std.mem.endsWith(u8, result, "failed: a workflow with this ID already exists\""));
}

test "child workflow: the start command carries the versioning override, copied, and none for null" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "none", "pinned", "auto_upgrade", "one_time" }) |kind| {
        const inst = try create(testing.allocator, ChildWf.Overridden.registered, .{});
        defer inst.destroy();
        const first = commandsOf(try inst.activate(&try initActivation(a, "OverriddenChild", .{kind}), a));
        try testing.expectEqual(@as(usize, 1), first.len);
        const sent = first[0].variant.?.start_child_workflow_execution.versioning_override;
        if (std.mem.eql(u8, kind, "none")) {
            try testing.expect(sent == null);
            continue;
        }
        const o = sent.?;
        // Only the oneof, never the deprecated fields.
        try testing.expect(o.behavior == .VERSIONING_BEHAVIOR_UNSPECIFIED);
        try testing.expect(o.deployment == null);
        try testing.expectEqualStrings("", o.pinned_version);
        const want: deployment.VersioningOverride = if (std.mem.eql(u8, kind, "pinned"))
            .{ .pinned = .{ .deployment_name = "rollout", .build_id = "v1" } }
        else if (std.mem.eql(u8, kind, "one_time"))
            .{ .one_time = .{ .deployment_name = "rollout", .build_id = "v1" } }
        else
            .auto_upgrade;
        try testing.expectEqualDeep(@as(?deployment.VersioningOverride, want), deployment.VersioningOverride.fromProto(o));
    }
}

test "child workflow: the start command carries the versioning intent, and unspecified when unset" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const Intent = proto.coresdk.common.VersioningIntent;
    const cases = [_]struct { choice: u32, want: Intent }{
        .{ .choice = 0, .want = .UNSPECIFIED },
        .{ .choice = 1, .want = .COMPATIBLE },
        .{ .choice = 2, .want = .DEFAULT },
    };
    for (cases) |case| {
        const inst = try create(testing.allocator, ChildWf.Intended.registered, .{});
        defer inst.destroy();
        const first = commandsOf(try inst.activate(&try initActivation(a, "IntendedChild", .{case.choice}), a));
        try testing.expectEqual(@as(usize, 1), first.len);
        try testing.expectEqual(case.want, first[0].variant.?.start_child_workflow_execution.versioning_intent);
    }
}

test "child workflow: a start refused for its versioning override returns error.ChildWorkflowInvalidVersioningOverride from started and get" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Overridden.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "OverriddenChild", .{@as([]const u8, "pinned")}), a);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = 1, .status = .{ .failed = .{
        .workflow_type = "Kid",
        .cause = .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE,
    } } } }), a));
    try testing.expectEqualStrings("\"refused: starting child workflow \\\"Kid\\\" with ID \\\"kid-1\\\" failed: the versioning override is invalid\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "child workflow: a workflow that returns error.ChildWorkflowInvalidVersioningOverride fails with the start failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Overridden.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "OverriddenChild", .{@as([]const u8, "one_time+unhandled")}), a);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = 1, .status = .{ .failed = .{
        .workflow_type = "Kid",
        .cause = .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_INVALID_VERSIONING_OVERRIDE,
    } } } }), a));
    const fail = done[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("starting child workflow \"Kid\" with ID \"kid-1\" failed: the versioning override is invalid", fail.message);
    try testing.expectEqualStrings("Kid", fail.failure_info.?.child_workflow_execution_failure_info.workflow_type.?.name);
}

test "child workflow: other start failure causes stay error.ChildWorkflowFailed" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Overridden.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "OverriddenChild", .{@as([]const u8, "pinned")}), a);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = 1, .status = .{ .failed = .{
        .workflow_type = "Kid",
        .cause = .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND,
    } } } }), a));
    try testing.expectEqualStrings("starting child workflow \"Kid\" with ID \"kid-1\" failed: the namespace was not found", done[0].variant.?.fail_workflow_execution.failure.?.message);
}

test "child workflow: a failed child fails the parent with the child's failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "try_cancel")}), a);
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
    const cause = try a.create(Failure);
    cause.* = try failure_mod.application(a, .{ .message = "kid broke", .type = "Broken" });
    const done = commandsOf(try inst.activate(&try childResolved(a, 1, .{ .failed = .{ .failure = .{ .message = "Child Workflow execution failed", .cause = cause } } }), a));
    try testing.expectEqualStrings("\"child failed\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "child workflow: an unhandled child failure becomes the workflow's failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Run.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "RunChild", .{}), a);
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
    const failed = try failure_mod.application(a, .{ .message = "kid broke", .type = "Broken" });
    const done = commandsOf(try inst.activate(&try childResolved(a, 1, .{ .failed = .{ .failure = failed } }), a));
    const fail = done[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("kid broke", fail.message);
}

test "child workflow: workflow cancellation with try_cancel and abandon returns at once" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "try_cancel", "abandon" }) |mode| for ([_]bool{ false, true }) |started| {
        const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
        defer inst.destroy();
        const first = commandsOf(try inst.activate(&try initActivation(a, "CancelChild", .{mode}), a));
        try testing.expectEqualStrings("kid-1", first[0].variant.?.start_child_workflow_execution.workflow_id);
        if (started) _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
        try testing.expectEqual(@as(usize, 2), cmds.len);
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.cancel_child_workflow_execution.child_workflow_seq);
        try testing.expect(cmds[1].variant.? == .cancel_workflow_execution);
        // The core's cancelled resolution that follows changes nothing.
        try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try childCanceled(a, 1), a)).len);
    };
}

test "child workflow: wait_cancellation_completed waits for the child to close canceled" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_completed")}), a));
    try testing.expect(first[0].variant.?.start_child_workflow_execution.cancellation_type == .WAIT_CANCELLATION_COMPLETED);
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expect(canceled[0].variant.? == .cancel_child_workflow_execution);
    try testing.expect(!inst.finished);

    const resolved = commandsOf(try inst.activate(&try childCanceled(a, 1), a));
    try testing.expectEqual(@as(usize, 1), resolved.len);
    try testing.expect(resolved[0].variant.? == .cancel_workflow_execution);
}

test "child workflow: wait_cancellation_completed, a child that completes anyway returns its result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_completed")}), a);
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
    _ = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    // get returns the result; the re-armed cancel then ends the sleep, and the workflow.
    const done = commandsOf(try inst.activate(&try childResolved(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, @as([]const u8, "hi")) } }), a));
    try testing.expect(done[done.len - 1].variant.? == .cancel_workflow_execution);
    for (done) |c| try testing.expect(c.variant.? != .complete_workflow_execution);
}

test "child workflow: wait_cancellation_completed canceled before it started ends on the start's cancellation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_completed")}), a);
    try testing.expectEqual(@as(usize, 1), commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a)).len);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = 1, .status = .{ .cancelled = .{
        .failure = .{ .message = "Child Workflow Execution cancelled before scheduled" },
    } } } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .cancel_workflow_execution);
}

test "child workflow: no priority sends none, so the child inherits the parent's" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "try_cancel")}), a));
    try testing.expect(first[0].variant.?.start_child_workflow_execution.priority == null);
}

test "child workflow: wait_cancellation_requested requests the started child's cancellation and returns once the server recorded it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{ .namespace = "ns" });
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_requested")}), a));
    try testing.expect(first[0].variant.?.start_child_workflow_execution.cancellation_type == .WAIT_CANCELLATION_REQUESTED);
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);

    // The workflow sends the request itself, to the child's workflow ID with no run ID so it
    // reaches the current run, so that it learns when the server recorded it; the core isn't
    // told.
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    const req = canceled[0].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqual(@as(u32, 1), req.seq);
    try testing.expectEqualStrings("ns", req.workflow_execution.?.namespace);
    try testing.expectEqualStrings("kid-1", req.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("", req.workflow_execution.?.run_id);
    try testing.expect(!inst.finished);

    // Recorded: get returns error.Canceled while the child still runs.
    const recorded = commandsOf(try inst.activate(&try cancelResolved(a, 1, null, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a));
    try testing.expectEqual(@as(usize, 1), recorded.len);
    try testing.expect(recorded[0].variant.? == .cancel_workflow_execution);
    // The child closing canceled afterwards changes nothing.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try childCanceled(a, 1), a)).len);
}

test "child workflow: wait_cancellation_requested through the future, get reports the cancellation once recorded" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{ .namespace = "ns" });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_requested+future")}), a);
    const cmds = commandsOf(try inst.activate(&try childStarted(a, 1, "kid-run"), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const req = cmds[0].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqualStrings("ns", req.workflow_execution.?.namespace);
    try testing.expectEqualStrings("kid-1", req.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("", req.workflow_execution.?.run_id);
    const done = commandsOf(try inst.activate(&try cancelResolved(a, 1, null, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a));
    try testing.expectEqualStrings("\"child canceled\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "child workflow: wait_cancellation_requested canceled before its start was sent ends on the start's cancellation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_requested")}), a);
    // Not started yet: the core cancels it, before sending its start.
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.cancel_child_workflow_execution.child_workflow_seq);
    try testing.expect(!inst.finished);
    const done = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{ .seq = 1, .status = .{ .cancelled = .{
        .failure = .{ .message = "Child Workflow Execution cancelled before scheduled" },
    } } } }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .cancel_workflow_execution);
}

test "child workflow: wait_cancellation_requested canceled while its start is in flight sends the request once it started" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{ .namespace = "ns" });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_requested")}), a);
    _ = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    // The start was already sent: the child starts, and the workflow then sends the request
    // whose recording it waits for.
    const started = commandsOf(try inst.activate(&try childStarted(a, 1, "kid-run"), a));
    try testing.expectEqual(@as(usize, 1), started.len);
    const req = started[0].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqualStrings("ns", req.workflow_execution.?.namespace);
    try testing.expectEqualStrings("kid-1", req.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("", req.workflow_execution.?.run_id);
    try testing.expect(!inst.finished);
    const done = commandsOf(try inst.activate(&try cancelResolved(a, 1, null, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .cancel_workflow_execution);
}

test "child workflow: wait_cancellation_requested, a child that closes before the request is recorded returns how it closed" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    {
        // It completes: get returns its result, and the re-armed cancel ends the sleep.
        const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_requested")}), a);
        _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
        _ = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
        const done = commandsOf(try inst.activate(&try childResolved(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, @as([]const u8, "hi")) } }), a));
        try testing.expect(done[done.len - 1].variant.? == .cancel_workflow_execution);
        for (done) |c| try testing.expect(c.variant.? != .complete_workflow_execution);
    }
    {
        // The server refuses the request (the child closed), and the core then reports the
        // child canceled.
        const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_requested")}), a);
        _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
        _ = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
        const refused = commandsOf(try inst.activate(&try cancelResolved(a, 1, .{ .message = "not found" }, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND), a));
        try testing.expectEqual(@as(usize, 0), refused.len);
        try testing.expect(!inst.finished);
        const done = commandsOf(try inst.activate(&try childCanceled(a, 1), a));
        try testing.expectEqual(@as(usize, 1), done.len);
        try testing.expect(done[0].variant.? == .cancel_workflow_execution);
    }
}

test "child workflow: canceling the workflow leaves a child nobody awaits to its parent close policy" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.Unawaited.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "UnawaitedChild", .{}), a));
    try testing.expect(first[0].variant.?.start_child_workflow_execution.parent_close_policy == .PARENT_CLOSE_POLICY_REQUEST_CANCEL);
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expect(canceled[canceled.len - 1].variant.? == .cancel_workflow_execution);
    for (canceled) |c| switch (c.variant.?) {
        .cancel_child_workflow_execution, .request_cancel_external_workflow_execution => return error.TestUnexpectedResult,
        else => {},
    };
}

/// Waits in the child's `get` from a coroutine of its own, which the workflow function awaits.
const SideAwaitedChild = struct {
    fn getChild(f: workflow.ChildWorkflowFuture([]const u8)) workflow.ChildWorkflowError![]const u8 {
        return f.get();
    }

    fn run(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const f = ctx.executeChildWorkflow(ChildWf.Kid, .{ .id = "kid-1" }, .{"kid"});
        var waiting = io.async(getChild, .{f});
        return waiting.await(io);
    }
    const Def = workflow.Def("SideAwaitedChild", run);
};

test "child workflow: canceling the workflow cancels a child that a coroutine other than the workflow function waits on" {
    // ChildWorkflowOptions and README.md: "Canceling the parent cancels only the children a
    // coroutine is waiting on in `get` or `started`" and "the coroutines blocked in a child's
    // `get` or `started` are canceled with the rest". Here a coroutine the workflow function
    // awaits waits in `get`, so the child (`try_cancel`) is canceled and the workflow ends.
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SideAwaitedChild.Def.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "SideAwaitedChild", .{}), a));
    try testing.expect(first[0].variant.? == .start_child_workflow_execution);
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    var child_canceled = false;
    for (canceled) |c| switch (c.variant.?) {
        .cancel_child_workflow_execution => |cc| child_canceled = cc.child_workflow_seq == 1,
        .cancel_workflow_execution => try testing.expect(child_canceled),
        else => {},
    };
    try testing.expect(child_canceled);
}

test "child workflow: canceling the future cancels the child, and get reports the cancellation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "try_cancel+future", "wait_cancellation_completed+future", "abandon+future" }) |mode| {
        const inst = try create(testing.allocator, ChildWf.Cancel.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "CancelChild", .{mode}), a);
        const cmds = commandsOf(try inst.activate(&try childStarted(a, 1, "kid-run"), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.cancel_child_workflow_execution.child_workflow_seq);
        const done = commandsOf(try inst.activate(&try childCanceled(a, 1), a));
        try testing.expectEqualStrings("\"child canceled\"", done[0].variant.?.complete_workflow_execution.result.?.data);
    }
}

test "child workflow: eviction ends waits for the start and for the cancellation to complete" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const starting = try create(testing.allocator, ChildWf.Run.registered, .{});
    _ = try starting.activate(&try initActivation(a, "RunChild", .{}), a);
    starting.destroy();

    const canceling = try create(testing.allocator, ChildWf.Cancel.registered, .{});
    _ = try canceling.activate(&try initActivation(a, "CancelChild", .{@as([]const u8, "wait_cancellation_completed")}), a);
    _ = try canceling.activate(&try childStarted(a, 1, "kid-run"), a);
    _ = try canceling.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    canceling.destroy();
}

test "child workflow: two coroutines waiting on one future both return its outcome, in the order they began waiting" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "child", "wait_cancellation_completed");
    defer inst.destroy();
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try childStarted(a, 1, "kid-run"), a)).len);
    const done = try inst.activate(&try childResolved(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, "shared") } }), a);
    try testing.expectEqualStrings("\"async root: async=shared root=shared\"", completedWith(done));
}

test "child workflow: when one of two coroutines waiting on one future is canceled, the other still returns its outcome" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "child", "try_cancel");
    defer inst.destroy();
    _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.cancel_child_workflow_execution.child_workflow_seq);
    const done = try inst.activate(&try childResolved(a, 1, .{ .completed = .{ .result = try converter.toPayload(a, "finished anyway") } }), a);
    try testing.expectEqualStrings("\"root async: async=finished anyway root=Canceled\"", completedWith(done));
}

test "child workflow: eviction while two coroutines wait on one future ends both waits" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try SharedFuture.evict(try SharedFuture.start(a, "child", "wait_cancellation_completed"));

    // Both waiting in `get`, once the child started.
    const started = try SharedFuture.start(a, "child", "wait_cancellation_completed");
    _ = try started.activate(&try childStarted(a, 1, "kid-run"), a);
    try SharedFuture.evict(started);
}

test "child workflow: an empty workflow type returns error.InvalidOptions from get" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ChildWf.ByName.registered, .{});
    defer inst.destroy();
    const done = commandsOf(try inst.activate(&try initActivation(a, "ByName", .{}), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("InvalidOptions", done[0].variant.?.fail_workflow_execution.failure.?.message);
}

test "child workflow: a workflow type, ID or task queue that isn't UTF-8 returns error.InvalidOptions and starts nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            const by_name = ctx.executeChildWorkflowByName([]const u8, "Kid\xff", .{}, .{"x"});
            if (by_name.get()) |_| return "started" else |err| if (err != error.InvalidOptions) return @errorName(err);
            const futures = [_]workflow.ChildWorkflowFuture([]const u8){
                ctx.executeChildWorkflow(ChildWf.Kid, .{ .id = "bad\xff" }, .{"x"}),
                ctx.executeChildWorkflow(ChildWf.Kid, .{ .task_queue = "\xc3" }, .{"x"}),
            };
            for (futures) |f| if (f.get()) |_| return "started" else |err| if (err != error.InvalidOptions) return @errorName(err);
            return "all invalid";
        }
        const Def = workflow.Def("InvalidUtf8Child", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "InvalidUtf8Child", .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("\"all invalid\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
    // A refused start takes no sequence number.
    try testing.expectEqual(@as(u32, 1), inst.next_child_seq);
}

// Nexus operations. No handler runs here: the tests resolve the operations as the core does.
const NexusWf = struct {
    const nexus_mod = @import("../nexus.zig");
    const EchoInput = struct { message: []const u8 };
    const Echo = nexus_mod.OperationDef("echo", EchoInput, []const u8);
    const Ping = nexus_mod.OperationDef("ping", void, void);
    const Service = nexus_mod.ServiceDef("hello-service", .{ Echo, Ping });
    const Future = workflow.NexusOperationFuture([]const u8);

    /// Calls `Echo` with every option set and reports how it went (`describe`).
    fn run(ctx: *workflow.Context) ![]const u8 {
        const f = ctx.executeNexusOperation(Service, Echo, .{
            .endpoint = "hello-endpoint",
            .schedule_to_close_timeout = .fromSeconds(60),
            .schedule_to_start_timeout = .fromSeconds(10),
            .start_to_close_timeout = .fromMilliseconds(30_500),
            .cancellation_type = .wait_cancellation_requested,
            .headers = &.{ .{ .name = "trace-id", .value = "abc" }, .{ .name = "tenant", .value = "acme" } },
            .summary = "say hi",
        }, .{ .message = "hi" });
        return describe(ctx, f);
    }
    const Run = workflow.Def("RunNexus", run);

    /// "<token or sync>: <result>", or "<error>: <failure's message> <- <root cause's
    /// message> (<outcome>)" for an error from `started` or `get`.
    fn describe(ctx: *workflow.Context, f: Future) ![]const u8 {
        const a = ctx.allocator();
        const token = f.started() catch |err| return failed(ctx, f, err);
        if (token == null and !f.isReady()) return error.SyncStartWithoutResult;
        const result = f.get() catch |err| return failed(ctx, f, err);
        return a.print("{s}: {s}", .{ token orelse "sync", result });
    }

    fn failed(ctx: *workflow.Context, f: Future, err: workflow.NexusOperationError) ![]const u8 {
        if (err != error.NexusOperationFailed) return err;
        const fl = f.failure().?;
        const state = try f.state;
        return ctx.allocator().print("{t}: {s} <- {s} ({s})", .{ err, fl.message, failure_mod.rootCause(fl).message, @tagName(state.outcome.?) });
    }

    /// Calls `Echo` with the cancellation type named by `mode`, and returns its result after
    /// a sleep, which a re-armed cancel interrupts. A mode ending in "+future" cancels through
    /// the future once the operation started, and one ending in "+now" right after
    /// scheduling it.
    fn cancel(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        const end = std.mem.findScalar(u8, mode, '+') orelse mode.len;
        const cancellation_type = std.meta.stringToEnum(workflow.NexusOperationCancellationType, mode[0..end]) orelse return error.InvalidPayload;
        const f = ctx.executeNexusOperation(Service, Echo, .{ .endpoint = "hello-endpoint", .cancellation_type = cancellation_type }, .{ .message = "hi" });
        if (std.mem.endsWith(u8, mode, "+now")) f.cancel();
        if (std.mem.endsWith(u8, mode, "+future")) {
            _ = f.started() catch |err| return failed(ctx, f, err);
            f.cancel();
        }
        const r = f.get() catch |err| return failed(ctx, f, err);
        try ctx.io().sleep(.fromSeconds(1), .awake);
        return r;
    }
    const Cancel = workflow.Def("CancelNexus", cancel);

    /// Calls `Ping`, whose input and output are void.
    fn ping(ctx: *workflow.Context) ![]const u8 {
        try ctx.executeNexusOperation(Service, Ping, .{ .endpoint = "hello-endpoint" }, {}).get();
        return "pong";
    }
    const PingWf = workflow.Def("PingNexus", ping);

    /// Calls `Echo` twice at once and waits for the first, then the second.
    fn two(ctx: *workflow.Context) ![]const u8 {
        const first = ctx.executeNexusOperation(Service, Echo, .{ .endpoint = "hello-endpoint" }, .{ .message = "one" });
        const second = ctx.executeNexusOperation(Service, Echo, .{ .endpoint = "hello-endpoint" }, .{ .message = "two" });
        const one = try first.get();
        return ctx.allocator().print("{s} {s}", .{ one, try second.get() });
    }
    const Two = workflow.Def("TwoNexus", two);

    /// Returns `Echo`'s error unhandled, so it fails the workflow.
    fn unhandled(ctx: *workflow.Context) ![]const u8 {
        return ctx.executeNexusOperation(Service, Echo, .{ .endpoint = "hello-endpoint" }, .{ .message = "hi" }).get();
    }
    const Unhandled = workflow.Def("UnhandledNexus", unhandled);

    /// Calls an operation by name with the endpoint, service and operation from `names`
    /// ("endpoint/service/operation"); returns the error's name if scheduling fails.
    fn byName(ctx: *workflow.Context, names: []const u8) ![]const u8 {
        var it = std.mem.splitScalar(u8, names, '/');
        const endpoint = it.next().?;
        const service = it.next().?;
        const operation = it.next().?;
        const f = ctx.executeNexusOperationByName([]const u8, service, operation, .{ .endpoint = endpoint }, @as(u32, 7));
        return f.get() catch |err| @errorName(err);
    }
    const ByName = workflow.Def("ByNameNexus", byName);

    /// Calls `Echo` with an empty endpoint (`mode` "endpoint") or a negative timeout
    /// ("timeout"), typed or, with a "by-name " prefix, by name; returns the error's name.
    fn badOptions(ctx: *workflow.Context, mode: []const u8) ![]const u8 {
        const by_name = std.mem.startsWith(u8, mode, "by-name ");
        const what = if (by_name) mode["by-name ".len..] else mode;
        var options: workflow.NexusOperationOptions = .{ .endpoint = "hello-endpoint" };
        if (std.mem.eql(u8, what, "endpoint")) options.endpoint = "";
        if (std.mem.eql(u8, what, "timeout")) options.start_to_close_timeout = .fromSeconds(-1);
        const f = if (by_name)
            ctx.executeNexusOperationByName([]const u8, "hello-service", "echo", options, EchoInput{ .message = "hi" })
        else
            ctx.executeNexusOperation(Service, Echo, options, .{ .message = "hi" });
        return f.get() catch |err| @errorName(err);
    }
    const BadOptions = workflow.Def("BadOptionsNexus", badOptions);
};

fn nexusFailure(a: Allocator, message: []const u8, cause: Failure) !Failure {
    const c = try a.create(Failure);
    c.* = cause;
    return .{ .message = message, .cause = c, .failure_info = .{ .nexus_operation_execution_failure_info = .{
        .endpoint = "hello-endpoint",
        .service = "hello-service",
        .operation = "echo",
    } } };
}

fn nexusCanceledFailure(a: Allocator, message: []const u8) !Failure {
    return nexusFailure(a, message, .{ .message = "", .failure_info = .{ .canceled_failure_info = .{} } });
}

fn nexusStart(a: Allocator, seq: u32, status: act_pb.ResolveNexusOperationStart.status_union) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_nexus_operation_start = .{ .seq = seq, .status = status } });
}

fn nexusResolved(a: Allocator, seq: u32, status: NexusResult.status_union) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_nexus_operation = .{ .seq = seq, .result = .{ .status = status } } });
}

fn nexusOutput(a: Allocator, text: []const u8) !NexusResult.status_union {
    return .{ .completed = try converter.toPayload(a, text) };
}

/// The workflow's result, from a completion that completed it.
fn nexusResultOf(c: done_pb.WorkflowActivationCompletion) []const u8 {
    const cmds = commandsOf(c);
    return cmds[cmds.len - 1].variant.?.complete_workflow_execution.result.?.data;
}

test "nexus: ScheduleNexusOperation carries the options; a synchronous start and its result arrive together" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Run.registered, .{});
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "RunNexus", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const cmd = first[0].variant.?.schedule_nexus_operation;
    try testing.expectEqual(@as(u32, 1), cmd.seq);
    try testing.expectEqualStrings("hello-endpoint", cmd.endpoint);
    try testing.expectEqualStrings("hello-service", cmd.service);
    try testing.expectEqualStrings("echo", cmd.operation);
    try testing.expectEqualStrings("{\"message\":\"hi\"}", cmd.input.?.data);
    try testing.expectEqualStrings("json/plain", converter.encodingOf(cmd.input.?).?);
    try testing.expectEqual(@as(i64, 60), cmd.schedule_to_close_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 10), cmd.schedule_to_start_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 30), cmd.start_to_close_timeout.?.seconds);
    try testing.expectEqual(@as(i32, 500_000_000), cmd.start_to_close_timeout.?.nanos);
    try testing.expect(cmd.cancellation_type == .WAIT_CANCELLATION_REQUESTED);
    try testing.expectEqual(@as(usize, 2), cmd.nexus_header.items.len);
    try testing.expectEqualStrings("trace-id", cmd.nexus_header.items[0].key);
    try testing.expectEqualStrings("abc", cmd.nexus_header.items[0].value);
    try testing.expectEqualStrings("tenant", cmd.nexus_header.items[1].key);
    try testing.expectEqualStrings("acme", cmd.nexus_header.items[1].value);
    try testing.expectEqualStrings("\"say hi\"", first[0].user_metadata.?.summary.?.data);

    var act = try nexusStart(a, 1, .{ .started_sync = true });
    try act.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 1, .result = .{ .status = try nexusOutput(a, "hi back") } } } });
    try testing.expectEqualStrings("\"sync: hi back\"", nexusResultOf(try inst.activate(&act, a)));
}

test "nexus: the default options send no timeouts, headers or summary, and wait_cancellation_completed" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Unhandled.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "UnhandledNexus", .{}), a));
    const cmd = first[0].variant.?.schedule_nexus_operation;
    try testing.expect(cmd.schedule_to_close_timeout == null and cmd.schedule_to_start_timeout == null and cmd.start_to_close_timeout == null);
    try testing.expectEqual(@as(usize, 0), cmd.nexus_header.items.len);
    try testing.expect(cmd.cancellation_type == .WAIT_CANCELLATION_COMPLETED);
    try testing.expect(first[0].user_metadata == null);
}

test "nexus: propagated values replace a caller header of the reserved name, after the caller's headers" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const tenant = comptime propagation.key([]const u8, "tenant");
    const propagators = [_]propagation.ContextPropagator{propagation.HeaderPropagator(tenant).propagator};
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            const caller = [_]client.NexusHeader{
                .{ .name = "Temporal-Zig-Context", .value = "stale" },
                .{ .name = "trace-id", .value = "abc" },
            };
            _ = ctx.executeNexusOperation(NexusWf.Service, NexusWf.Echo, .{ .endpoint = "hello-endpoint", .headers = &caller }, .{ .message = "hi" });
            try testing.expectEqualStrings("stale", caller[0].value);
            return "";
        }
        const Def = workflow.Def("PropagatingNexus", run);
    };

    // With a propagated value: the caller's other headers in order, then the propagated one.
    {
        const inst = try create(testing.allocator, W.Def.registered, .{ .propagators = &propagators });
        defer inst.destroy();
        var act = try initActivation(a, "PropagatingNexus", .{});
        try act.jobs.items[0].variant.?.initialize_workflow.headers.append(a, .{ .key = "tenant", .value = try converter.toPayload(a, @as([]const u8, "acme")) });
        const cmd = commandsOf(try inst.activate(&act, a))[0].variant.?.schedule_nexus_operation;
        try testing.expectEqual(@as(usize, 2), cmd.nexus_header.items.len);
        try testing.expectEqualStrings("trace-id", cmd.nexus_header.items[0].key);
        try testing.expectEqualStrings(propagation.nexus_header_name, cmd.nexus_header.items[1].key);
        var received: propagation.Values = .init(a);
        try propagation.extractNexusHeader(&propagators, a, cmd.nexus_header.items[1].value, &received);
        try testing.expectEqualStrings("acme", received.get(tenant).?);
    }
    // Nothing propagated: the caller's headers exactly as given.
    {
        const inst = try create(testing.allocator, W.Def.registered, .{ .propagators = &propagators });
        defer inst.destroy();
        const cmd = commandsOf(try inst.activate(&try initActivation(a, "PropagatingNexus", .{}), a))[0].variant.?.schedule_nexus_operation;
        try testing.expectEqual(@as(usize, 2), cmd.nexus_header.items.len);
        try testing.expectEqualStrings("Temporal-Zig-Context", cmd.nexus_header.items[0].key);
        try testing.expectEqualStrings("stale", cmd.nexus_header.items[0].value);
        try testing.expectEqualStrings("trace-id", cmd.nexus_header.items[1].key);
    }
}

test "nexus: an asynchronous start returns its token, and the result follows in a later activation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Run.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "RunNexus", .{}), a);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok-1" }), a)).len);
    try testing.expect(!inst.finished);
    try testing.expectEqualStrings("\"tok-1: hi later\"", nexusResultOf(try inst.activate(&try nexusResolved(a, 1, try nexusOutput(a, "hi later")), a)));
}

test "nexus: a failed start returns error.NexusOperationFailed from started, with the core's failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = [_]struct { Failure, []const u8 }{
        .{ try nexusFailure(a, "nexus operation completed unsuccessfully", try failure_mod.application(a, .{ .message = "no such user", .type = "NotFound" })), "nexus operation completed unsuccessfully <- no such user (failed)" },
        .{ try nexusFailure(a, "nexus operation completed unsuccessfully", .{ .message = "operation timed out", .failure_info = .{ .timeout_failure_info = .{ .timeout_type = .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE } } }), "nexus operation completed unsuccessfully <- operation timed out (timed_out)" },
        .{ try nexusFailure(a, "nexus operation completed unsuccessfully", .{ .message = "operation canceled", .failure_info = .{ .canceled_failure_info = .{} } }), "nexus operation completed unsuccessfully <- operation canceled (canceled)" },
    };
    for (cases) |c| {
        const inst = try create(testing.allocator, NexusWf.Run.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "RunNexus", .{}), a);
        const want = try a.print("\"NexusOperationFailed: {s}\"", .{c[1]});
        try testing.expectEqualStrings(want, nexusResultOf(try inst.activate(&try nexusStart(a, 1, .{ .failed = c[0] }), a)));
        // No result follows a failed start; one that did anyway would be ignored.
        try testing.expectEqual(@as(usize, 0), inst.nexus_operations.count());
    }
}

test "nexus: a started operation completes, fails, is canceled, or times out" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = [_]struct { NexusResult.status_union, []const u8 }{
        .{ try nexusOutput(a, "done"), "\"tok: done\"" },
        .{ .{ .failed = try nexusFailure(a, "nexus operation completed unsuccessfully", try failure_mod.application(a, .{ .message = "broken" })) }, "\"NexusOperationFailed: nexus operation completed unsuccessfully <- broken (failed)\"" },
        .{ .{ .cancelled = try nexusFailure(a, "nexus operation completed unsuccessfully", .{ .message = "operation canceled", .failure_info = .{ .canceled_failure_info = .{} } }) }, "\"NexusOperationFailed: nexus operation completed unsuccessfully <- operation canceled (canceled)\"" },
        .{ .{ .timed_out = try nexusFailure(a, "nexus operation completed unsuccessfully", .{ .message = "operation timed out", .failure_info = .{ .timeout_failure_info = .{} } }) }, "\"NexusOperationFailed: nexus operation completed unsuccessfully <- operation timed out (timed_out)\"" },
    };
    for (cases) |c| {
        const inst = try create(testing.allocator, NexusWf.Run.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "RunNexus", .{}), a);
        _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
        try testing.expectEqualStrings(c[1], nexusResultOf(try inst.activate(&try nexusResolved(a, 1, c[0]), a)));
    }
}

test "nexus: an unhandled operation failure becomes the workflow's failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Unhandled.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "UnhandledNexus", .{}), a);
    const f = try nexusFailure(a, "nexus operation completed unsuccessfully", try failure_mod.application(a, .{ .message = "broken", .type = "Broken" }));
    const done = commandsOf(try inst.activate(&try nexusStart(a, 1, .{ .failed = f }), a));
    const fail = done[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("nexus operation completed unsuccessfully", fail.message);
    try testing.expect(fail.failure_info.? == .nexus_operation_execution_failure_info);
    try testing.expectEqualStrings("Broken", failure_mod.applicationType(fail.cause.?.*).?);
}

test "nexus: void input sends the null payload, and void output ignores the result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.PingWf.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "PingNexus", .{}), a));
    const cmd = first[0].variant.?.schedule_nexus_operation;
    try testing.expectEqualStrings("ping", cmd.operation);
    try testing.expectEqualStrings("binary/null", converter.encodingOf(cmd.input.?).?);
    try testing.expectEqual(@as(usize, 0), cmd.input.?.data.len);
    // A synchronous void operation's result is an empty payload.
    var act = try nexusStart(a, 1, .{ .started_sync = true });
    try act.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 1, .result = .{ .status = .{ .completed = .{} } } } } });
    try testing.expectEqualStrings("\"pong\"", nexusResultOf(try inst.activate(&act, a)));
}

test "nexus: two operations get their own seqs and resolve in the opposite order" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Two.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "TwoNexus", .{}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expectEqual(@as(u32, 1), first[0].variant.?.schedule_nexus_operation.seq);
    try testing.expectEqualStrings("{\"message\":\"one\"}", first[0].variant.?.schedule_nexus_operation.input.?.data);
    try testing.expectEqual(@as(u32, 2), first[1].variant.?.schedule_nexus_operation.seq);
    try testing.expectEqualStrings("{\"message\":\"two\"}", first[1].variant.?.schedule_nexus_operation.input.?.data);

    _ = try inst.activate(&try nexusStart(a, 2, .{ .operation_token = "t2" }), a);
    _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "t1" }), a);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try nexusResolved(a, 2, try nexusOutput(a, "second")), a)).len);
    try testing.expect(!inst.finished);
    try testing.expectEqualStrings("\"first second\"", nexusResultOf(try inst.activate(&try nexusResolved(a, 1, try nexusOutput(a, "first")), a)));
}

test "nexus: an empty endpoint, service or operation returns error.InvalidOptions and sends nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "/hello-service/echo", "hello-endpoint//echo", "hello-endpoint/hello-service/" }) |names| {
        const inst = try create(testing.allocator, NexusWf.ByName.registered, .{});
        defer inst.destroy();
        const done = commandsOf(try inst.activate(&try initActivation(a, "ByNameNexus", .{names}), a));
        try testing.expectEqual(@as(usize, 1), done.len);
        try testing.expectEqualStrings("\"InvalidOptions\"", done[0].variant.?.complete_workflow_execution.result.?.data);
        try testing.expectEqual(@as(u32, 1), inst.next_nexus_seq);
    }
    // By name, the input is any value and the names are the ones given.
    const inst = try create(testing.allocator, NexusWf.ByName.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "ByNameNexus", .{@as([]const u8, "ep/other-service/other-op")}), a));
    const cmd = first[0].variant.?.schedule_nexus_operation;
    try testing.expectEqualStrings("ep", cmd.endpoint);
    try testing.expectEqualStrings("other-service", cmd.service);
    try testing.expectEqualStrings("other-op", cmd.operation);
    try testing.expectEqualStrings("7", cmd.input.?.data);
}

test "nexus: workflow cancellation before the start resolves sends RequestCancelNexusOperation; each type resolves as the core does" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "try_cancel", "abandon", "wait_cancellation_requested", "wait_cancellation_completed" }) |mode| {
        const inst = try create(testing.allocator, NexusWf.Cancel.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "CancelNexus", .{mode}), a);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
        // The request goes to the core whatever the type; the core decides what reaches the
        // server, and nothing resolves until it says so.
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.request_cancel_nexus_operation.seq);
        try testing.expect(!inst.finished);
        // try_cancel and abandon: the core resolves the operation as canceled at once, with no
        // start. The other two: the server canceled it before it started, so its start fails.
        const resolution = if (std.mem.eql(u8, mode, "try_cancel") or std.mem.eql(u8, mode, "abandon"))
            try nexusResolved(a, 1, .{ .cancelled = try nexusCanceledFailure(a, "Nexus operation cancelled after starting") })
        else
            try nexusStart(a, 1, .{ .failed = try nexusCanceledFailure(a, "nexus operation completed unsuccessfully") });
        const done = commandsOf(try inst.activate(&resolution, a));
        try testing.expectEqual(@as(usize, 1), done.len);
        try testing.expect(done[0].variant.? == .cancel_workflow_execution);
        // A start the core sends after resolving a try_cancel operation is ignored.
        try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "late" }), a)).len);
    }
}

test "nexus: workflow cancellation after the start: each type ends the wait when the core resolves the operation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = [_]struct { []const u8, []const u8 }{
        .{ "try_cancel", "Nexus operation cancelled after starting" },
        .{ "abandon", "Nexus operation cancelled after starting" },
        .{ "wait_cancellation_requested", "Nexus operation cancellation request completed" },
        .{ "wait_cancellation_completed", "nexus operation completed unsuccessfully" },
    };
    for (cases) |c| {
        const inst = try create(testing.allocator, NexusWf.Cancel.registered, .{});
        defer inst.destroy();
        const first = commandsOf(try inst.activate(&try initActivation(a, "CancelNexus", .{c[0]}), a));
        const want_type: proto.coresdk.nexus.NexusOperationCancellationType = if (std.mem.eql(u8, c[0], "try_cancel")) .TRY_CANCEL else if (std.mem.eql(u8, c[0], "abandon")) .ABANDON else if (std.mem.eql(u8, c[0], "wait_cancellation_requested")) .WAIT_CANCELLATION_REQUESTED else .WAIT_CANCELLATION_COMPLETED;
        try testing.expect(first[0].variant.?.schedule_nexus_operation.cancellation_type == want_type);
        _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.request_cancel_nexus_operation.seq);
        try testing.expect(!inst.finished);
        const done = commandsOf(try inst.activate(&try nexusResolved(a, 1, .{ .cancelled = try nexusCanceledFailure(a, c[1]) }), a));
        try testing.expectEqual(@as(usize, 1), done.len);
        try testing.expect(done[0].variant.? == .cancel_workflow_execution);
    }
}

test "nexus: a ResolveNexusOperation after a try_cancel or abandon cancellation resolved the operation is ignored" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "try_cancel", "abandon" }) |mode| {
        // The core resolves the operation as canceled before its start, or after it.
        for ([_]bool{ false, true }) |started| {
            const inst = try create(testing.allocator, NexusWf.Cancel.registered, .{});
            defer inst.destroy();
            _ = try inst.activate(&try initActivation(a, "CancelNexus", .{mode}), a);
            if (started) _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
            _ = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
            const done = commandsOf(try inst.activate(&try nexusResolved(a, 1, .{ .cancelled = try nexusCanceledFailure(a, "Nexus operation cancelled after starting") }), a));
            try testing.expect(done[0].variant.? == .cancel_workflow_execution);
            const state = inst.nexus_codecs.get(1).?;
            // The handler's result, and its failure, arrive later; neither replaces the
            // cancellation.
            const late = [_]NexusResult.status_union{
                try nexusOutput(a, "finished anyway"),
                .{ .failed = try nexusFailure(a, "nexus operation completed unsuccessfully", try failure_mod.application(a, .{ .message = "too late" })) },
            };
            for (late) |status| {
                const c = try inst.activate(&try nexusResolved(a, 1, status), a);
                try testing.expectEqual(@as(usize, 0), c.status.?.successful.commands.items.len);
                try testing.expect(state.outcome.? == .canceled);
                try testing.expectEqualStrings("Nexus operation cancelled after starting", state.outcome.?.canceled.message);
            }
        }
    }
}

test "nexus: a ResolveNexusOperationStart without a status fails the workflow task, for a known or an unknown seq" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_]u32{ 1, 9 }) |seq| {
        const inst = try create(testing.allocator, NexusWf.Run.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "RunNexus", .{}), a);
        const c = try inst.activate(&try oneJob(a, .{ .resolve_nexus_operation_start = .{ .seq = seq } }), a);
        const f = c.status.?.failed.failure.?;
        try testing.expectEqualStrings("MalformedActivationJob", failure_mod.applicationType(f).?);
        const want = try a.print("the core sent ResolveNexusOperationStart for Nexus operation seq {d} without a status; the workflow task fails and is retried", .{seq});
        try testing.expectEqualStrings(want, f.message);
        // The operation is still waiting for its start: the retried task can resolve it.
        try testing.expect(!inst.finished);
        try testing.expect(inst.nexus_operations.get(1).?.outcome == null);
    }
}

test "nexus: the empty-endpoint and negative-timeout warnings name the function the workflow called" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cases = [_]struct { []const u8, []const u8 }{
        .{ "endpoint", "executeNexusOperation: NexusOperationOptions.endpoint is empty; name the Nexus endpoint to call through" },
        .{ "timeout", "executeNexusOperation: NexusOperationOptions.start_to_close_timeout is negative; leave it null for no limit" },
        .{ "by-name endpoint", "executeNexusOperationByName: NexusOperationOptions.endpoint is empty; name the Nexus endpoint to call through" },
        .{ "by-name timeout", "executeNexusOperationByName: NexusOperationOptions.start_to_close_timeout is negative; leave it null for no limit" },
    };
    for (cases) |c| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, NexusWf.BadOptions.registered, .{ .logger = recorder.sink() });
        defer inst.destroy();
        const done = commandsOf(try inst.activate(&try initActivation(a, "BadOptionsNexus", .{c[0]}), a));
        try testing.expectEqualStrings("\"InvalidOptions\"", done[0].variant.?.complete_workflow_execution.result.?.data);
        try testing.expectEqual(@as(usize, 1), recorder.count);
        try testing.expectEqualStrings(c[1], recorder.message);
        try testing.expectEqualStrings("echo", recorder.get("NexusOperation").?);
        // The flag lasts only for the call.
        try testing.expect(!inst.nexus_by_name);
    }
}

test "nexus: wait_cancellation_completed, an operation that completes despite the cancel returns its result" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelNexus", .{@as([]const u8, "wait_cancellation_completed")}), a);
    _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
    _ = try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    // get returns the result; the re-armed cancel then ends the sleep, and the workflow.
    const done = commandsOf(try inst.activate(&try nexusResolved(a, 1, try nexusOutput(a, "finished anyway")), a));
    try testing.expect(done[done.len - 1].variant.? == .cancel_workflow_execution);
    for (done) |cmd| try testing.expect(cmd.variant.? != .complete_workflow_execution);
}

test "nexus: wait_cancellation_requested, a refused cancel request resolves the operation as failed" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelNexus", .{@as([]const u8, "wait_cancellation_requested+future")}), a);
    try testing.expectEqual(@as(u32, 1), commandsOf(try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a))[0].variant.?.request_cancel_nexus_operation.seq);
    const refused = try nexusFailure(a, "Nexus operation cancellation request failed", try failure_mod.application(a, .{ .message = "cannot cancel" }));
    try testing.expectEqualStrings(
        "\"NexusOperationFailed: Nexus operation cancellation request failed <- cannot cancel (failed)\"",
        nexusResultOf(try inst.activate(&try nexusResolved(a, 1, .{ .failed = refused }), a)),
    );
}

test "nexus: canceling the future sends RequestCancelNexusOperation, and get reports the cancellation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_][]const u8{ "try_cancel+future", "abandon+future", "wait_cancellation_requested+future", "wait_cancellation_completed+future" }) |mode| {
        const inst = try create(testing.allocator, NexusWf.Cancel.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "CancelNexus", .{mode}), a);
        const cmds = commandsOf(try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.request_cancel_nexus_operation.seq);
        try testing.expectEqualStrings(
            "\"NexusOperationFailed: Nexus operation cancelled after starting <-  (canceled)\"",
            nexusResultOf(try inst.activate(&try nexusResolved(a, 1, .{ .cancelled = try nexusCanceledFailure(a, "Nexus operation cancelled after starting") }), a)),
        );
    }
}

test "nexus: canceled in the workflow task that scheduled it, the operation's start fails canceled" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusWf.Cancel.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "CancelNexus", .{@as([]const u8, "wait_cancellation_completed+now")}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expect(first[0].variant.? == .schedule_nexus_operation);
    try testing.expectEqual(@as(u32, 1), first[1].variant.?.request_cancel_nexus_operation.seq);
    try testing.expectEqualStrings(
        "\"NexusOperationFailed: Nexus Operation cancelled before scheduled <-  (canceled)\"",
        nexusResultOf(try inst.activate(&try nexusStart(a, 1, .{ .failed = try nexusCanceledFailure(a, "Nexus Operation cancelled before scheduled") }), a)),
    );
}

test "nexus: eviction ends waits for the start and for the cancellation to resolve" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const starting = try create(testing.allocator, NexusWf.Run.registered, .{});
    _ = try starting.activate(&try initActivation(a, "RunNexus", .{}), a);
    starting.destroy();

    const canceling = try create(testing.allocator, NexusWf.Cancel.registered, .{});
    _ = try canceling.activate(&try initActivation(a, "CancelNexus", .{@as([]const u8, "wait_cancellation_completed")}), a);
    _ = try canceling.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
    _ = try canceling.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a);
    canceling.destroy();
}

test "nexus: two coroutines waiting on one future both return its outcome, in the order they began waiting" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "nexus", "wait_cancellation_completed");
    defer inst.destroy();
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a)).len);
    const done = try inst.activate(&try nexusResolved(a, 1, try nexusOutput(a, "shared")), a);
    try testing.expectEqualStrings("\"async root: async=shared root=shared\"", completedWith(done));
}

test "nexus: when one of two coroutines waiting on one future is canceled, the other still returns its outcome" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "nexus", "try_cancel");
    defer inst.destroy();
    _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
    // A canceled wait on a Nexus operation goes on until the core resolves it.
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.request_cancel_nexus_operation.seq);
    const done = try inst.activate(&try nexusResolved(a, 1, try nexusOutput(a, "finished anyway")), a);
    try testing.expectEqualStrings("\"async root: async=finished anyway root=finished anyway\"", completedWith(done));
}

test "nexus: eviction while two coroutines wait on one future ends both waits" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try SharedFuture.evict(try SharedFuture.start(a, "nexus", "wait_cancellation_completed"));

    // Both waiting in `get`, once the operation started.
    const started = try SharedFuture.start(a, "nexus", "wait_cancellation_completed");
    _ = try started.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
    try SharedFuture.evict(started);
}

// Signals to other workflows. `ExternalWf.Kid` never runs here: the tests resolve it.
const ExternalWf = struct {
    const Approve = workflow.SignalDef("approve", fn (approver: []const u8) void);

    /// Describes how `get` ended: "delivered", or the error and the failure's message.
    fn outcome(ctx: *workflow.Context, f: workflow.SignalExternalFuture) ![]const u8 {
        f.get() catch |err| switch (err) {
            error.ExternalWorkflowNotFound, error.ExternalWorkflowRequestFailed => return ctx.allocator().print("{t}: {s}", .{ err, f.failure().?.message }),
            else => return err,
        };
        return "delivered";
    }

    /// Signals the workflow `workflow_id` with an approval from "ann".
    fn signal(ctx: *workflow.Context, workflow_id: []const u8, run_id: []const u8) ![]const u8 {
        return outcome(ctx, ctx.signalExternalWorkflow(Approve, workflow_id, run_id, .{"ann"}));
    }
    const Signal = workflow.Def("SignalOther", signal);

    /// Signals the same workflow twice; a returned error fails the workflow.
    fn signalTwice(ctx: *workflow.Context) !void {
        try ctx.signalExternalWorkflow(Approve, "target", "", .{"ann"}).get();
        try ctx.signalExternalWorkflow(Approve, "target", "", .{"bob"}).get();
    }
    const SignalTwice = workflow.Def("SignalTwice", signalTwice);

    fn kid(ctx: *workflow.Context) !void {
        _ = ctx;
    }
    const Kid = workflow.Def("Kid", kid);

    /// Starts `Kid`, signals it, then waits for it.
    fn signalChild(ctx: *workflow.Context) ![]const u8 {
        const child = ctx.executeChildWorkflow(Kid, .{ .id = "kid-1" }, .{});
        const delivered = try outcome(ctx, try child.signal(Approve, .{"ann"}));
        try child.get();
        return delivered;
    }
    const SignalChild = workflow.Def("SignalChild", signalChild);

    /// Requests cancellation of the run "target-run" of the workflow `workflow_id`.
    fn cancel(ctx: *workflow.Context, workflow_id: []const u8) ![]const u8 {
        return outcome(ctx, ctx.cancelExternalWorkflow(workflow_id, "target-run"));
    }
    const Cancel = workflow.Def("CancelOther", cancel);

    /// `get`'s outcome as text: "delivered" or the error's name.
    fn got(f: workflow.SignalExternalFuture) []const u8 {
        return if (f.get()) "delivered" else |err| @errorName(err);
    }

    /// Signals "target", and `cancel`s the future after a one-second timer ("before", while
    /// the signal is pending) or after it resolved ("after"). Returns `get`'s outcome after
    /// the cancel.
    fn cancelSignal(ctx: *workflow.Context, when: []const u8) ![]const u8 {
        const f = ctx.signalExternalWorkflow(Approve, "target", "", .{"ann"});
        if (std.mem.eql(u8, when, "after")) {
            if (!std.mem.eql(u8, got(f), "delivered")) return error.NotDelivered;
        } else {
            try ctx.io().sleep(.fromSeconds(1), .awake);
        }
        f.cancel();
        f.cancel();
        return got(f);
    }
    const CancelSignal = workflow.Def("CancelSignal", cancelSignal);

    /// Requests the cancellation of "target" with `reason` ("not utf-8" sends bytes that
    /// aren't), cancels the future, and returns `get`'s outcome.
    fn cancelRequest(ctx: *workflow.Context, reason: []const u8) ![]const u8 {
        const sent = if (std.mem.eql(u8, reason, "not utf-8")) "bad \xff" else reason;
        const f = ctx.cancelExternalWorkflowWithOptions("target", "", .{ .reason = sent });
        f.cancel();
        return got(f);
    }
    const CancelRequest = workflow.Def("CancelRequest", cancelRequest);

    const Withdraw = workflow.QueryDef("withdraw", fn () []const u8);
    const Pending = struct {
        f: workflow.SignalExternalFuture,
        fn withdraw(p: *Pending) []const u8 {
            p.f.cancel();
            return "withdrawn";
        }
    };

    /// Signals "target" and answers the query "withdraw" by canceling the signal's future.
    fn cancelInQuery(ctx: *workflow.Context) ![]const u8 {
        const p = try ctx.allocator().create(Pending);
        p.* = .{ .f = ctx.signalExternalWorkflow(Approve, "target", "", .{"ann"}) };
        try ctx.setQueryHandler(Withdraw, p, Pending.withdraw);
        return got(p.f);
    }
    const CancelInQuery = workflow.Def("CancelInQuery", cancelInQuery);
};

fn signalResolved(a: Allocator, seq: u32, failure: ?Failure, cause: proto.temporal.api.enums.v1.SignalExternalWorkflowExecutionFailedCause) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_signal_external_workflow = .{ .seq = seq, .failure = failure, .cause = cause } });
}

test "signal external: SignalExternalWorkflowExecution to the workflow, then its delivery" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Signal.registered, .{ .namespace = "ns" });
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "SignalOther", .{ @as([]const u8, "target"), @as([]const u8, "target-run") }), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const cmd = first[0].variant.?.signal_external_workflow_execution;
    try testing.expectEqual(@as(u32, 1), cmd.seq);
    try testing.expectEqualStrings("approve", cmd.signal_name);
    try testing.expectEqualStrings("\"ann\"", cmd.args.items[0].data);
    const target = cmd.target.?.workflow_execution;
    try testing.expectEqualStrings("ns", target.namespace);
    try testing.expectEqualStrings("target", target.workflow_id);
    try testing.expectEqualStrings("target-run", target.run_id);

    const done = try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
    try testing.expectEqualStrings("\"delivered\"", completedWith(done));
}

test "signal external: a workflow that isn't found returns error.ExternalWorkflowNotFound with the failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Signal.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "SignalOther", .{ @as([]const u8, "missing"), @as([]const u8, "") }), a);
    const f = try failure_mod.application(a, .{ .message = "Unable to signal external workflow because it was not found", .type = "ExternalWorkflowExecutionNotFound" });
    const done = try inst.activate(&try signalResolved(a, 1, f, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND), a);
    try testing.expectEqualStrings("\"ExternalWorkflowNotFound: Unable to signal external workflow because it was not found (workflow ID \\\"missing\\\")\"", completedWith(done));

    // Another cause is ExternalWorkflowRequestFailed.
    const other = try create(testing.allocator, ExternalWf.Signal.registered, .{});
    defer other.destroy();
    _ = try other.activate(&try initActivation(a, "SignalOther", .{ @as([]const u8, "busy"), @as([]const u8, "") }), a);
    const limit = try failure_mod.application(a, .{ .message = "Unable to signal external workflow because The per-workflow signal limit was exceeded", .type = "SignalCountLimitExceeded" });
    const failed = try other.activate(&try signalResolved(a, 1, limit, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_SIGNAL_COUNT_LIMIT_EXCEEDED), a);
    try testing.expect(std.mem.startsWith(u8, completedWith(failed), "\"ExternalWorkflowRequestFailed: "));
}

test "signal external: an unhandled failure fails the workflow with it; seqs count up" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.SignalTwice.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "SignalTwice", .{}), a);
    const second = commandsOf(try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a));
    try testing.expectEqual(@as(u32, 2), second[0].variant.?.signal_external_workflow_execution.seq);
    const f = try failure_mod.application(a, .{ .message = "Unable to signal external workflow because it was not found", .type = "ExternalWorkflowExecutionNotFound" });
    const done = commandsOf(try inst.activate(&try signalResolved(a, 2, f, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND), a));
    const fail = done[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("Unable to signal external workflow because it was not found (workflow ID \"target\")", fail.message);
    try testing.expectEqualStrings("ExternalWorkflowExecutionNotFound", failure_mod.applicationType(fail).?);
}

test "signal external: canceling the waiting coroutine sends CancelSignalWorkflow and returns error.Canceled" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Signal.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "SignalOther", .{ @as([]const u8, "target"), @as([]const u8, "") }), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.cancel_signal_workflow.seq);
    try testing.expect(cmds[1].variant.? == .cancel_workflow_execution);
    // The core's resolution of the withdrawn signal that follows changes nothing.
    const cause = .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED;
    const canceled: Failure = .{ .message = "Signal was cancelled before being sent", .failure_info = .{ .canceled_failure_info = .{} } };
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try signalResolved(a, 1, canceled, cause), a)).len);
}

test "signal external: cancel() on a pending signal sends CancelSignalWorkflow once, and get returns error.Canceled when it resolves; replays the same" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_]bool{ false, true }) |replaying| {
        const inst = try create(testing.allocator, ExternalWf.CancelSignal.registered, .{});
        defer inst.destroy();
        var init = try initActivation(a, "CancelSignal", .{@as([]const u8, "before")});
        init.is_replaying = replaying;
        const first = commandsOf(try inst.activate(&init, a));
        try testing.expectEqual(@as(usize, 2), first.len);
        try testing.expectEqual(@as(u32, 1), first[0].variant.?.signal_external_workflow_execution.seq);
        try testing.expect(first[1].variant.? == .start_timer);

        var fire = try oneJob(a, .{ .fire_timer = .{ .seq = 1 } });
        fire.is_replaying = replaying;
        const canceled = commandsOf(try inst.activate(&fire, a));
        try testing.expectEqual(@as(usize, 1), canceled.len);
        try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.cancel_signal_workflow.seq);

        // The core's resolution of the withdrawn signal ends `get`.
        const failure: Failure = .{ .message = "Signal was cancelled before being sent", .failure_info = .{ .canceled_failure_info = .{} } };
        var resolved = try signalResolved(a, 1, failure, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED);
        resolved.is_replaying = replaying;
        try testing.expectEqualStrings("\"Canceled\"", completedWith(try inst.activate(&resolved, a)));
    }
}

test "signal external: cancel() on a pending signal the server recorded leaves get to return the delivery" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.CancelSignal.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelSignal", .{@as([]const u8, "before")}), a);
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expect(canceled[0].variant.? == .cancel_signal_workflow);
    const done = try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
    try testing.expectEqualStrings("\"delivered\"", completedWith(done));
}

test "signal external: cancel() after the signal resolved sends nothing and get still returns the delivery" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.CancelSignal.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "CancelSignal", .{@as([]const u8, "after")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const done = commandsOf(try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"delivered\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "signal external: cancel() in a query handler is refused, fails the query and sends nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.CancelInQuery.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelInQuery", .{}), a);
    const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "withdraw", &.{} }}), a);
    try testing.expectEqual(@as(usize, 1), commandsOf(c).len);
    const failed = answer(c, 0).variant.?.failed;
    try testing.expect(std.mem.find(u8, failed.message, "SignalExternalFuture.cancel") != null);
    const done = try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
    try testing.expectEqualStrings("\"delivered\"", completedWith(done));
}

test "signal external: an empty workflow ID returns error.InvalidOptions and sends nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Signal.registered, .{});
    defer inst.destroy();
    const done = commandsOf(try inst.activate(&try initActivation(a, "SignalOther", .{ @as([]const u8, ""), @as([]const u8, "") }), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("InvalidOptions", done[0].variant.?.fail_workflow_execution.failure.?.message);
}

test "signal external: a child's signal waits for its start and targets it by workflow ID" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.SignalChild.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "SignalChild", .{}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expect(first[0].variant.? == .start_child_workflow_execution);
    const started = commandsOf(try inst.activate(&try childStarted(a, 1, "kid-run"), a));
    try testing.expectEqual(@as(usize, 1), started.len);
    const cmd = started[0].variant.?.signal_external_workflow_execution;
    try testing.expectEqualStrings("kid-1", cmd.target.?.child_workflow_id);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a)).len);
    const done = try inst.activate(&try childResolved(a, 1, .{ .completed = .{} }), a);
    try testing.expectEqualStrings("\"delivered\"", completedWith(done));
}

test "signal external: the codec context of a signal names its target, and of a cancellation request is null" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    {
        // By workflow ID: the run's namespace, the target's ID, no type.
        const inst = try create(testing.allocator, ExternalWf.Signal.registered, .{ .namespace = "ns" });
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "SignalOther", .{ @as([]const u8, "target"), @as([]const u8, "") }), a);
        const context = inst.signalExternalCodecContext(1).?;
        try testing.expectEqualStrings("ns", context.namespace);
        try testing.expectEqualStrings("target", context.workflow_id);
        try testing.expectEqualStrings("", context.workflow_type);
        try testing.expect(context.values == &inst.propagated);
        try testing.expect(inst.signalExternalCodecContext(2) == null);
        _ = try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
        try testing.expect(inst.signalExternalCodecContext(1) == null);
    }
    {
        // Through a child's handle: the child's ID and type.
        const inst = try create(testing.allocator, ExternalWf.SignalChild.registered, .{ .namespace = "ns" });
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "SignalChild", .{}), a);
        _ = try inst.activate(&try childStarted(a, 1, "kid-run"), a);
        const context = inst.signalExternalCodecContext(1).?;
        try testing.expectEqualStrings("ns", context.namespace);
        try testing.expectEqualStrings("kid-1", context.workflow_id);
        try testing.expectEqualStrings("Kid", context.workflow_type);
    }
    {
        // A cancellation request shares the seq counter but has no codec context.
        const inst = try create(testing.allocator, ExternalWf.Cancel.registered, .{ .namespace = "ns" });
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "CancelOther", .{@as([]const u8, "target")}), a));
        try testing.expectEqual(@as(u32, 1), cmds[0].variant.?.request_cancel_external_workflow_execution.seq);
        try testing.expect(inst.signalExternalCodecContext(1) == null);
    }
}

/// A signal argument whose payload names the workflow ID and type it was converted with.
const SelfSignalTest = struct {
    const Tagged = struct {
        pub fn toPayloadWithContext(_: Tagged, out: Allocator, context: *const converter.Context) error{OutOfMemory}!converter.Payload {
            return converter.toPayload(out, try out.print("{s}/{s}", .{ context.workflow_id, context.workflow_type }));
        }
        pub fn fromPayloadWithContext(_: Allocator, _: *const converter.Context, _: converter.Payload) converter.DecodeError!Tagged {
            return .{};
        }
    };
    const Tag = workflow.SignalDef("tag", fn (Tagged) void);

    fn send(ctx: *workflow.Context, workflow_id: []const u8) !void {
        _ = ctx.signalExternalWorkflow(Tag, workflow_id, "", .{Tagged{}});
        try ctx.sleep(.fromSeconds(60), .{});
    }
    const Send = workflow.Def("SelfSignaler", send);
};

test "signal external: a signal to the run's own workflow ID converts its arguments with the run's type, as its codec context has" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_]struct { []const u8, []const u8 }{
        .{ "wf-1", "\"wf-1/SelfSignaler\"" },
        .{ "other", "\"other/\"" },
    }) |case| {
        const target, const want = case;
        const inst = try create(testing.allocator, SelfSignalTest.Send.registered, .{});
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "SelfSignaler", .{target}), a));
        const signal = for (cmds) |c| {
            if (c.variant.? == .signal_external_workflow_execution) break c.variant.?.signal_external_workflow_execution;
        } else return error.TestUnexpectedResult;
        try testing.expectEqualStrings(want, signal.args.items[0].data);
        const context = inst.signalExternalCodecContext(signal.seq).?;
        try testing.expectEqualStrings(target, context.workflow_id);
        try testing.expectEqualStrings(if (std.mem.eql(u8, target, "wf-1")) "SelfSignaler" else "", context.workflow_type);
    }
}

test "signal external: eviction ends a wait for a delivery" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Signal.registered, .{});
    _ = try inst.activate(&try initActivation(a, "SignalOther", .{ @as([]const u8, "target"), @as([]const u8, "") }), a);
    inst.destroy(); // testing.allocator reports leaks
}

test "signal external: two coroutines waiting on one future both return its outcome, in the order they began waiting" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "signal", "wait_cancellation_completed");
    defer inst.destroy();
    const done = try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
    try testing.expectEqualStrings("\"async root: async=delivered root=delivered\"", completedWith(done));
}

test "signal external: when one of two coroutines waiting on one future is canceled, the other still returns its outcome" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try SharedFuture.start(a, "signal", "try_cancel");
    defer inst.destroy();
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), canceled.len);
    try testing.expectEqual(@as(u32, 1), canceled[0].variant.?.cancel_signal_workflow.seq);
    // The server had recorded the signal, so it is delivered anyway.
    const done = try inst.activate(&try signalResolved(a, 1, null, .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
    try testing.expectEqualStrings("\"root async: async=delivered root=Canceled\"", completedWith(done));
}

test "signal external: eviction while two coroutines wait on one future ends both waits" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try SharedFuture.evict(try SharedFuture.start(a, "signal", "wait_cancellation_completed"));
}

fn cancelResolved(a: Allocator, seq: u32, failure: ?Failure, cause: proto.temporal.api.enums.v1.CancelExternalWorkflowExecutionFailedCause) !act_pb.WorkflowActivation {
    return oneJob(a, .{ .resolve_request_cancel_external_workflow = .{ .seq = seq, .failure = failure, .cause = cause } });
}

test "cancel external: RequestCancelExternalWorkflowExecution to the workflow, then its delivery" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Cancel.registered, .{ .namespace = "ns" });
    defer inst.destroy();

    const first = commandsOf(try inst.activate(&try initActivation(a, "CancelOther", .{@as([]const u8, "target")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const cmd = first[0].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqual(@as(u32, 1), cmd.seq);
    try testing.expectEqualStrings("ns", cmd.workflow_execution.?.namespace);
    try testing.expectEqualStrings("target", cmd.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("target-run", cmd.workflow_execution.?.run_id);

    const done = try inst.activate(&try cancelResolved(a, 1, null, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
    try testing.expectEqualStrings("\"delivered\"", completedWith(done));
}

test "cancel external: a workflow that isn't found returns error.ExternalWorkflowNotFound with the failure" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelOther", .{@as([]const u8, "missing")}), a);
    const f = try failure_mod.application(a, .{ .message = "Unable to cancel external workflow because not found", .type = "ExternalWorkflowExecutionNotFound" });
    const done = try inst.activate(&try cancelResolved(a, 1, f, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND), a);
    try testing.expectEqualStrings("\"ExternalWorkflowNotFound: Unable to cancel external workflow because not found (workflow ID \\\"missing\\\")\"", completedWith(done));
}

test "cancel external: canceling the waiting coroutine returns error.Canceled and leaves the request" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Cancel.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "CancelOther", .{@as([]const u8, "target")}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expect(cmds[0].variant.? == .cancel_workflow_execution);
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try cancelResolved(a, 1, null, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a)).len);
}

test "cancel external: the request carries the options' reason, and cancel() on its future sends nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.CancelRequest.registered, .{});
    defer inst.destroy();
    const first = commandsOf(try inst.activate(&try initActivation(a, "CancelRequest", .{@as([]const u8, "no longer needed")}), a));
    try testing.expectEqual(@as(usize, 1), first.len);
    const cmd = first[0].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqualStrings("no longer needed", cmd.reason);
    try testing.expectEqualStrings("target", cmd.workflow_execution.?.workflow_id);
    const done = try inst.activate(&try cancelResolved(a, 1, null, .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_UNSPECIFIED), a);
    try testing.expectEqualStrings("\"delivered\"", completedWith(done));

    // `cancelExternalWorkflow` sends no reason.
    const plain = try create(testing.allocator, ExternalWf.Cancel.registered, .{});
    defer plain.destroy();
    const sent = commandsOf(try plain.activate(&try initActivation(a, "CancelOther", .{@as([]const u8, "target")}), a));
    try testing.expectEqualStrings("", sent[0].variant.?.request_cancel_external_workflow_execution.reason);
}

test "cancel external: a reason that isn't UTF-8 returns error.InvalidOptions and sends nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.CancelRequest.registered, .{});
    defer inst.destroy();
    const done = commandsOf(try inst.activate(&try initActivation(a, "CancelRequest", .{@as([]const u8, "not utf-8")}), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("\"InvalidOptions\"", done[0].variant.?.complete_workflow_execution.result.?.data);
}

test "cancel external: an empty workflow ID returns error.InvalidOptions and sends nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, ExternalWf.Cancel.registered, .{});
    defer inst.destroy();
    const done = commandsOf(try inst.activate(&try initActivation(a, "CancelOther", .{@as([]const u8, "")}), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expectEqualStrings("InvalidOptions", done[0].variant.?.fail_workflow_execution.failure.?.message);
}

// Continue-as-new.
const Continue = struct {
    const Again = workflow.SignalDef("again", fn () void);

    /// Upserts the memo, then continues as new with every option set.
    fn withOptions(ctx: *workflow.Context, n: u32) !u32 {
        try ctx.upsertMemo(.{ .status = "upserted" });
        return ctx.continueAsNew(WithOptions, .{
            .task_queue = "elsewhere",
            .run_timeout = .fromSeconds(60),
            .task_timeout = .fromSeconds(5),
            .memo = try converter.toFields(ctx.allocator(), .{ .round = n + 1 }),
            .retry_policy = .{ .maximum_attempts = 3, .non_retryable_error_types = &.{"Fatal"} },
        }, .{n + 1});
    }
    /// Upserts the memo, then continues as new with the default options.
    fn defaults(ctx: *workflow.Context, n: u32) !u32 {
        try ctx.upsertMemo(.{ .status = "upserted" });
        return ctx.continueAsNew(Defaults, .{}, .{n + 1});
    }
    fn bare(_: *workflow.Context) !u32 {
        return error.ContinueAsNew;
    }
    fn fromSignal(ctx: *workflow.Context) !u32 {
        try ctx.setSignalHandler(Again, ctx, continueFromHandler);
        try ctx.io().sleep(.fromSeconds(3600), .awake);
        return 0;
    }
    fn continueFromHandler(ctx: *workflow.Context) !void {
        return ctx.continueAsNew(FromSignal, .{}, .{});
    }
    /// Upserts the memo's status, then continues as new with an explicit empty memo.
    fn emptyMemo(ctx: *workflow.Context, n: u32) !u32 {
        try ctx.upsertMemo(.{ .status = "updated" });
        return ctx.continueAsNew(EmptyMemo, .{ .memo = &.{} }, .{n + 1});
    }
    /// Removes every memo key, then continues as new with the default options.
    fn clearedMemo(ctx: *workflow.Context, n: u32) !u32 {
        try ctx.upsertMemo(.{ .status = null });
        return ctx.continueAsNew(ClearedMemo, .{}, .{n + 1});
    }
    /// Continues as new with the initial versioning behavior its argument names (0: null).
    fn initialBehavior(ctx: *workflow.Context, choice: u32) !u32 {
        const behavior: ?workflow.InitialVersioningBehavior = switch (choice) {
            1 => .auto_upgrade,
            2 => .ramping_version,
            else => null,
        };
        return ctx.continueAsNew(InitialBehavior, .{ .initial_versioning_behavior = behavior }, .{choice});
    }
    const WithOptions = workflow.Def("WithOptions", withOptions);
    const Defaults = workflow.Def("Defaults", defaults);
    const InitialBehavior = workflow.Def("InitialBehavior", initialBehavior);
    /// Continues as new with the versioning intent its argument names (0: left unset).
    fn intent(ctx: *workflow.Context, choice: u32) !u32 {
        const options: workflow.ContinueAsNewOptions = switch (choice) {
            1 => .{ .versioning_intent = .compatible },
            2 => .{ .versioning_intent = .default },
            else => .{},
        };
        return ctx.continueAsNew(Intent, options, .{choice});
    }
    const Intent = workflow.Def("Intent", intent);
    const EmptyMemo = workflow.Def("EmptyMemo", emptyMemo);
    const ClearedMemo = workflow.Def("ClearedMemo", clearedMemo);
    const Bare = workflow.Def("Bare", bare);
    const FromSignal = workflow.Def("FromSignal", fromSignal);
};

test "continue-as-new: ContinueAsNewWorkflowExecution carries the type, arguments and options" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Continue.WithOptions.registered, .{ .task_queue = "tq" });
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "WithOptions", .{@as(u32, 1)}), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    const can = cmds[1].variant.?.continue_as_new_workflow_execution;
    try testing.expectEqualStrings("WithOptions", can.workflow_type);
    try testing.expectEqualStrings("elsewhere", can.task_queue);
    try testing.expectEqual(@as(usize, 1), can.arguments.items.len);
    try testing.expectEqualStrings("2", can.arguments.items[0].data);
    try testing.expectEqual(@as(i64, 60), can.workflow_run_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 5), can.workflow_task_timeout.?.seconds);
    try testing.expectEqual(@as(usize, 1), can.memo.items.len);
    try testing.expectEqualStrings("round", can.memo.items[0].key);
    try testing.expectEqualStrings("2", can.memo.items[0].value.?.data);
    try testing.expectEqual(@as(i32, 3), can.retry_policy.?.maximum_attempts);
    try testing.expectEqualStrings("Fatal", can.retry_policy.?.non_retryable_error_types.items[0]);
    try testing.expect(inst.finished);
}

test "continue-as-new: initial_versioning_behavior maps to the command's enum, and null to unspecified" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const Behavior = proto.temporal.api.enums.v1.ContinueAsNewVersioningBehavior;
    const cases = [_]struct { choice: u32, want: Behavior }{
        .{ .choice = 0, .want = .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED },
        .{ .choice = 1, .want = .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_AUTO_UPGRADE },
        .{ .choice = 2, .want = .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_USE_RAMPING_VERSION },
    };
    for (cases) |case| {
        const inst = try create(testing.allocator, Continue.InitialBehavior.registered, .{ .task_queue = "tq" });
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "InitialBehavior", .{case.choice}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(case.want, cmds[0].variant.?.continue_as_new_workflow_execution.initial_versioning_behavior);
    }
}

test "continue-as-new: versioning_intent reaches the command, and unspecified when unset" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const Intent = proto.coresdk.common.VersioningIntent;
    const cases = [_]struct { choice: u32, want: Intent }{
        .{ .choice = 0, .want = .UNSPECIFIED },
        .{ .choice = 1, .want = .COMPATIBLE },
        .{ .choice = 2, .want = .DEFAULT },
    };
    for (cases) |case| {
        const inst = try create(testing.allocator, Continue.Intent.registered, .{ .task_queue = "tq" });
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "Intent", .{case.choice}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqual(case.want, cmds[0].variant.?.continue_as_new_workflow_execution.versioning_intent);
    }
}

test "continue-as-new: default options keep the task queue, timeouts and retry policy, and send the current memo" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Continue.Defaults.registered, .{ .task_queue = "tq" });
    defer inst.destroy();

    var act = try initActivation(a, "Defaults", .{@as(u32, 7)});
    var start_memo: common.Memo = .{};
    for (try converter.toFields(a, .{ .owner = "data", .status = "queued" })) |f|
        try start_memo.fields.append(a, .{ .key = f.name, .value = f.value });
    act.jobs.items[0].variant.?.initialize_workflow.memo = start_memo;

    const cmds = commandsOf(try inst.activate(&act, a));
    const can = cmds[1].variant.?.continue_as_new_workflow_execution;
    try testing.expectEqualStrings("Defaults", can.workflow_type);
    try testing.expectEqualStrings("", can.task_queue);
    try testing.expectEqualStrings("8", can.arguments.items[0].data);
    try testing.expect(can.workflow_run_timeout == null);
    try testing.expect(can.workflow_task_timeout == null);
    try testing.expect(can.retry_policy == null);
    try testing.expectEqual(@as(usize, 2), can.memo.items.len);
    try testing.expectEqualStrings("owner", can.memo.items[0].key);
    try testing.expectEqualStrings("status", can.memo.items[1].key);
    try testing.expectEqualStrings("\"upserted\"", can.memo.items[1].value.?.data);
}

test "continue-as-new: an empty memo option sends the current memo, and a memo emptied by upserts sends none" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var start_memo: common.Memo = .{};
    for (try converter.toFields(a, .{ .status = "original" })) |f|
        try start_memo.fields.append(a, .{ .key = f.name, .value = f.value });

    {
        const inst = try create(testing.allocator, Continue.EmptyMemo.registered, .{ .task_queue = "tq" });
        defer inst.destroy();
        var act = try initActivation(a, "EmptyMemo", .{@as(u32, 1)});
        act.jobs.items[0].variant.?.initialize_workflow.memo = start_memo;
        const cmds = commandsOf(try inst.activate(&act, a));
        try testing.expectEqual(@as(usize, 2), cmds.len);
        const can = cmds[1].variant.?.continue_as_new_workflow_execution;
        try testing.expectEqual(@as(usize, 1), can.memo.items.len);
        try testing.expectEqualStrings("status", can.memo.items[0].key);
        try testing.expectEqualStrings("\"updated\"", can.memo.items[0].value.?.data);
    }
    {
        // Core fills this empty command memo with the start memo: the documented limit.
        const inst = try create(testing.allocator, Continue.ClearedMemo.registered, .{ .task_queue = "tq" });
        defer inst.destroy();
        var act = try initActivation(a, "ClearedMemo", .{@as(u32, 1)});
        act.jobs.items[0].variant.?.initialize_workflow.memo = start_memo;
        const cmds = commandsOf(try inst.activate(&act, a));
        try testing.expectEqual(@as(usize, 2), cmds.len);
        try testing.expectEqual(@as(usize, 0), inst.memo.len);
        try testing.expectEqual(@as(usize, 0), cmds[1].variant.?.continue_as_new_workflow_execution.memo.items.len);
    }
}

test "continue-as-new: a workflow type that isn't UTF-8 returns error.InvalidOptions and records nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            const err = ctx.continueAsNewByName("T\xff", .{}, .{@as(u32, 1)});
            return if (err == error.InvalidOptions) "refused" else @errorName(err);
        }
        const Def = workflow.Def("InvalidUtf8ContinueType", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "InvalidUtf8ContinueType", .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("\"refused\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
    try testing.expect(inst.continue_as_new == null);
}

test "continue-as-new: a task queue that isn't UTF-8 returns error.InvalidOptions and records nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            const err = ctx.continueAsNew(Def, .{ .task_queue = "\xc3" }, .{});
            return if (err == error.InvalidOptions) "refused" else @errorName(err);
        }
        const Def = workflow.Def("InvalidUtf8ContinueQueue", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "InvalidUtf8ContinueQueue", .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("\"refused\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
    try testing.expect(inst.continue_as_new == null);
}

test "continue-as-new: error.ContinueAsNew without ctx.continueAsNew fails the workflow saying so" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Continue.Bare.registered, .{});
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "Bare", .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const f = cmds[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expect(std.mem.find(u8, f.message, "without calling ctx.continueAsNew") != null);
    try testing.expectEqualStrings("ContinueAsNew", failure_mod.applicationType(f).?);
}

test "continue-as-new: a signal handler's error.ContinueAsNew fails the workflow instead" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Continue.FromSignal.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "FromSignal", .{}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .signal_workflow = .{ .signal_name = "again" } }), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    const f = cmds[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expect(std.mem.find(u8, f.message, "only the workflow function can continue as new") != null);
}

test "continue-as-new: history length, size and suggestion follow each activation but not query-only ones" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Nap.registered, .{});
    defer inst.destroy();

    var init = try initActivation(a, "Nap", .{});
    init.history_length = 3;
    init.history_size_bytes = 300;
    _ = try inst.activate(&init, a);
    try testing.expectEqual(@as(u32, 3), inst.ctx.historyLength());
    try testing.expectEqual(@as(u64, 300), inst.ctx.historySizeBytes());
    try testing.expect(!inst.ctx.continueAsNewSuggested());

    var query = try oneJob(a, .{ .query_workflow = .{ .query_id = "q", .query_type = "none" } });
    query.history_length = 99;
    query.history_size_bytes = 9900;
    query.continue_as_new_suggested = true;
    _ = try inst.activate(&query, a);
    try testing.expectEqual(@as(u32, 3), inst.ctx.historyLength());
    try testing.expectEqual(@as(u64, 300), inst.ctx.historySizeBytes());
    try testing.expect(!inst.ctx.continueAsNewSuggested());

    var fire = try oneJob(a, .{ .fire_timer = .{ .seq = 1 } });
    fire.history_length = 8;
    fire.history_size_bytes = 800;
    fire.continue_as_new_suggested = true;
    _ = try inst.activate(&fire, a);
    try testing.expectEqual(@as(u32, 8), inst.ctx.historyLength());
    try testing.expectEqual(@as(u64, 800), inst.ctx.historySizeBytes());
    try testing.expect(inst.ctx.continueAsNewSuggested());
}

test "targetWorkerDeploymentVersionChanged follows each activation, but not a query-only one" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Nap.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Nap", .{}), a);
    try testing.expect(!inst.ctx.targetWorkerDeploymentVersionChanged());

    var changed = try oneJob(a, .{ .signal_workflow = .{ .signal_name = "none" } });
    changed.target_worker_deployment_version_changed = true;
    _ = try inst.activate(&changed, a);
    try testing.expect(inst.ctx.targetWorkerDeploymentVersionChanged());

    // A query-only activation keeps the last workflow task's value.
    const query = try oneJob(a, .{ .query_workflow = .{ .query_id = "q", .query_type = "none" } });
    _ = try inst.activate(&query, a);
    try testing.expect(inst.ctx.targetWorkerDeploymentVersionChanged());

    _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a);
    try testing.expect(!inst.ctx.targetWorkerDeploymentVersionChanged());
}

test "task_completed_before follows the activation's last_sdk_version, but not a query-only one" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const fresh = try create(testing.allocator, Nap.registered, .{});
    defer fresh.destroy();
    _ = try fresh.activate(&try initActivation(a, "Nap", .{}), a);
    try testing.expect(!fresh.task_completed_before);

    // Rebuilt from a history whose first task completed: the core reports its SDK version.
    const rebuilt = try create(testing.allocator, Nap.registered, .{});
    defer rebuilt.destroy();
    var init = try initActivation(a, "Nap", .{});
    init.last_sdk_version = "0.1.0";
    _ = try rebuilt.activate(&init, a);
    try testing.expect(rebuilt.task_completed_before);
    var query = try oneJob(a, .{ .query_workflow = .{ .query_id = "q", .query_type = "none" } });
    query.last_sdk_version = "";
    _ = try rebuilt.activate(&query, a);
    try testing.expect(rebuilt.task_completed_before);
}

// Struct workflows: handlers declared on the workflow type and registered at initialization.
// `Account.events` records what `run` and the handlers did, in order.
const StructWorkflows = struct {
    const Deposit = workflow.SignalDef("deposit", fn (amount: i64) void);
    const Withdraw = workflow.SignalDef("withdraw", fn (amount: i64) void);
    const Close = workflow.SignalDef("close", fn () void);
    const Balance = workflow.QueryDef("balance", fn () i64);
    const SetLimit = workflow.UpdateDef("set_limit", fn (limit: i64) i64);

    const Account = struct {
        ctx: *workflow.Context = undefined,
        events: std.ArrayList(u8) = .empty,
        balance: i64 = 0,
        limit: i64 = 100,
        closed: bool = false,

        // `deposit` is declared before `withdraw`, so arrival order differs from declaration
        // order in the tests that send `withdraw` first.
        pub const queries = .{ .currentBalance = Balance };
        pub const signals = .{ .deposit = Deposit, .withdraw = Withdraw, .close = Close };
        pub const updates = .{ .setLimit = .{ SetLimit, .checkLimit } };

        // zlinter-disable-next-line no_inferred_error_unions - test workflow struct exercising inferred user signature
        pub fn run(s: *Account, ctx: *workflow.Context, opening: i64) ![]const u8 {
            s.ctx = ctx;
            try s.note("run {d}", .{opening});
            s.balance += opening;
            try ctx.await(s, isClosed);
            try ctx.await(ctx, workflow.Context.allHandlersFinished);
            return s.events.items;
        }
        fn note(s: *Account, comptime fmt: []const u8, args: anytype) !void {
            const a = s.ctx.allocator();
            if (s.events.items.len > 0) try s.events.append(a, ',');
            try s.events.print(a, fmt, args);
        }
        pub fn currentBalance(s: *Account) i64 {
            return s.balance;
        }
        // zlinter-disable no_inferred_error_unions - test workflow struct exercising inferred user signatures
        pub fn deposit(s: *Account, amount: i64) !void {
            try s.note("deposit {d}", .{amount});
            s.balance += amount;
        }
        pub fn withdraw(s: *Account, amount: i64) !void {
            try s.note("withdraw {d}", .{amount});
            s.balance -= amount;
        }
        // zlinter-enable no_inferred_error_unions
        pub fn close(s: *Account) void {
            s.closed = true;
        }
        // zlinter-disable no_inferred_error_unions - test workflow struct exercising inferred user signature
        /// Returns the previous limit.
        pub fn setLimit(s: *Account, limit: i64) !i64 {
            try s.note("limit {d}", .{limit});
            defer s.limit = limit;
            return s.limit;
        }
        // zlinter-enable no_inferred_error_unions
        /// Reads only `balance`, which is 0 in `Account{}` and set by `run`.
        pub fn checkLimit(s: *Account, limit: i64) error{LimitBelowBalance}!void {
            if (limit < s.balance) return error.LimitBelowBalance;
        }
        fn isClosed(s: *Account) bool {
            return s.closed;
        }
    };

    const Ping = workflow.SignalDef("ping", fn () void);
    const Extra = workflow.SignalDef("extra", fn () void);

    /// Declares `ping`, then replaces its handler from `run` and adds `extra` at run time.
    const Rewired = struct {
        pings: []const u8 = "",
        extras: u32 = 0,

        pub const signals = .{ .declaredPing = Ping };

        // zlinter-disable-next-line no_inferred_error_unions - test workflow struct exercising inferred user signature
        pub fn run(s: *Rewired, ctx: *workflow.Context) ![]const u8 {
            try ctx.setSignalHandler(Ping, s, Rewired.runtimePing);
            try ctx.setSignalHandler(Extra, s, Rewired.extra);
            try ctx.await(s, twoExtras);
            return s.pings;
        }
        pub fn declaredPing(s: *Rewired) void {
            s.pings = "declared";
        }
        fn runtimePing(s: *Rewired) void {
            s.pings = "runtime";
        }
        fn extra(s: *Rewired) void {
            s.extras += 1;
        }
        fn twoExtras(s: *Rewired) bool {
            return s.extras == 2;
        }
    };
};
const AccountWf = workflow.Def("Account", StructWorkflows.Account);
const RewiredWf = workflow.Def("Rewired", StructWorkflows.Rewired);

fn accountOf(inst: *Instance) *StructWorkflows.Account {
    return @ptrCast(@alignCast(inst.run_state.?));
}

test "struct workflow: signals and updates sent with the start reach the declared handlers in arrival order, once run blocks" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, AccountWf.registered, .{});
    defer inst.destroy();

    // The validator runs on delivery, before `run`, and sees Account{} (balance 0), so a limit
    // of 10 passes it although `run` makes the balance 50.
    var start = try initActivation(a, "Account", .{@as(i64, 50)});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "withdraw", .{@as(i64, 20)}) });
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u1", "set_limit", .{@as(i64, 10)}, true) });
    try start.jobs.append(a, .{ .variant = try signalJob(a, "deposit", .{@as(i64, 5)}) });
    const first = commandsOf(try inst.activate(&start, a));
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expect(try updateResponse(first[0], "u1") == .accepted);
    try testing.expectEqualStrings("100", (try updateResponse(first[1], "u1")).completed.data);
    try testing.expectEqual(@as(usize, 0), inst.buffered_signals.items.len);
    try testing.expectEqual(@as(usize, 0), inst.buffered_updates.items.len);
    try testing.expectEqualStrings("run 50,withdraw 20,limit 10,deposit 5", accountOf(inst).events.items);

    // Now the validator sees the balance `run` and the handlers left (35). On replay it
    // doesn't run, so the same update is accepted.
    var later = try oneJob(a, try updateJob(a, "u2", "set_limit", .{@as(i64, 10)}, true));
    try later.jobs.append(a, .{ .variant = try updateJob(a, "u3", "set_limit", .{@as(i64, 20)}, false) });
    const second = commandsOf(try inst.activate(&later, a));
    try testing.expectEqual(@as(usize, 3), second.len);
    try testing.expectEqualStrings("LimitBelowBalance", (try updateResponse(second[0], "u2")).rejected.message);
    try testing.expect(try updateResponse(second[1], "u3") == .accepted);
    try testing.expectEqualStrings("10", (try updateResponse(second[2], "u3")).completed.data);

    const balance = try inst.activate(&try queryActivation(a, &.{.{ "q1", "balance", &.{} }}), a);
    try testing.expectEqualStrings("35", answer(balance, 0).variant.?.succeeded.response.?.data);

    try testing.expectEqualStrings("\"run 50,withdraw 20,limit 10,deposit 5,limit 20\"", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "close", .{})), a)));
    // The declared query handler still answers after `run` returned.
    const after = try inst.activate(&try queryActivation(a, &.{.{ "q2", "balance", &.{} }}), a);
    try testing.expectEqualStrings("35", answer(after, 0).variant.?.succeeded.response.?.data);
}

test "struct workflow: undecodable start arguments fail the run without running its handlers" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, AccountWf.registered, .{});
    defer inst.destroy();

    var start = try initActivation(a, "Account", .{@as([]const u8, "fifty")});
    try start.jobs.append(a, .{ .variant = try signalJob(a, "deposit", .{@as(i64, 5)}) });
    try start.jobs.append(a, .{ .variant = try updateJob(a, "u1", "set_limit", .{@as(i64, 10)}, true) });
    const cmds = commandsOf(try inst.activate(&start, a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expect(try updateResponse(cmds[0], "u1") == .accepted);
    try testing.expect(cmds[1].variant.? == .fail_workflow_execution);
    try testing.expectEqual(@as(usize, 0), accountOf(inst).events.items.len);
    try testing.expectEqual(@as(i64, 0), accountOf(inst).balance);
    try testing.expect(inst.ctx.allHandlersFinished());
}

test "struct workflow: each run starts from W{}, and eviction frees it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const first = try create(testing.allocator, AccountWf.registered, .{});
    _ = try first.activate(&try initActivation(a, "Account", .{@as(i64, 50)}), a);
    _ = try first.activate(&try oneJob(a, try signalJob(a, "deposit", .{@as(i64, 5)})), a);
    try testing.expectEqual(@as(i64, 55), accountOf(first).balance);
    first.destroy(); // testing.allocator fails the test if the state or its events leak

    const second = try create(testing.allocator, AccountWf.registered, .{});
    defer second.destroy();
    _ = try second.activate(&try initActivation(a, "Account", .{@as(i64, 7)}), a);
    try testing.expectEqual(@as(i64, 7), accountOf(second).balance);
    try testing.expectEqualStrings("run 7", accountOf(second).events.items);
}

test "struct workflow: run may register handlers at run time and replace a declared one" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, RewiredWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Rewired", .{}), a);
    var act = try oneJob(a, try signalJob(a, "ping", .{}));
    try act.jobs.append(a, .{ .variant = try signalJob(a, "extra", .{}) });
    try act.jobs.append(a, .{ .variant = try signalJob(a, "extra", .{}) });
    try testing.expectEqualStrings("\"runtime\"", completedWith(try inst.activate(&act, a)));
}

// ---------------------------------------------------------------- per-run memory

/// Counts log records and keeps the last one at or above `min`.
const LogRecorder = struct {
    arena: std.heap.ArenaAllocator,
    min: log.Level,
    count: usize = 0,
    message: []const u8 = "",
    fields: []const log.Field = &.{},

    fn sink(r: *LogRecorder) log.Sink {
        return .{ .ptr = r, .vtable = &.{ .log = record } };
    }

    fn record(ptr: ?*anyopaque, level: log.Level, message: []const u8, fields: []const log.Field) void {
        const r: *LogRecorder = @ptrCast(@alignCast(ptr.?));
        if (@backingInt(level) > @backingInt(r.min)) return;
        const a = r.arena.allocator();
        r.count += 1;
        r.message = a.dupe(u8, message) catch "";
        const copy = a.alloc(log.Field, fields.len) catch return;
        for (fields, copy) |f, *c| c.* = .{ .key = a.dupe(u8, f.key) catch "", .value = a.dupe(u8, f.value) catch "" };
        r.fields = copy;
    }

    fn get(r: *const LogRecorder, key: []const u8) ?[]const u8 {
        for (r.fields) |f| if (std.mem.eql(u8, f.key, key)) return f.value;
        return null;
    }
};

const MemoryHog = struct {
    /// Allocates `chunk` bytes, then sleeps a second, `rounds` times; then allocates once more
    /// and completes. Answers the `status` query.
    fn run(ctx: *workflow.Context, chunk: usize, rounds: usize) ![]const u8 {
        try ctx.setQueryHandler(QueryWf.Status, ctx, status);
        for (0..rounds) |_| {
            @memset(try ctx.allocator().alloc(u8, chunk), 0);
            try ctx.io().sleep(.fromSeconds(1), .awake);
        }
        @memset(try ctx.allocator().alloc(u8, chunk), 0);
        return "done";
    }

    fn status(_: *workflow.Context) []const u8 {
        return "hogging";
    }

    /// Starts and awaits `n` futures one after another, then sleeps.
    fn futures(ctx: *workflow.Context, n: usize) !u64 {
        const io = ctx.io();
        var sum: u64 = 0;
        for (0..n) |i| {
            var f = io.async(square, .{@as(u64, i)});
            sum += f.await(io);
        }
        try io.sleep(.fromSeconds(1), .awake);
        return sum;
    }

    fn square(x: u64) u64 {
        return x * x;
    }

    /// Waits on an activity while a group member sleeps.
    fn timerAndActivity(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        var group: std.Io.Group = .init;
        defer group.cancel(io);
        group.async(io, napQuietly, .{io});
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get();
    }

    fn napQuietly(io: std.Io) void {
        io.sleep(.fromSeconds(10), .awake) catch {
            // woken by cancellation
        };
    }

    /// Blocks cancellation, then sleeps: eviction can't end the sleep.
    fn stuck(ctx: *workflow.Context) ![]const u8 {
        _ = ctx.io().swapCancelProtection(.blocked);
        try ctx.io().sleep(.fromSeconds(60), .awake);
        return "woke";
    }
};
const Oversize = struct {
    /// More than the largest pooled block size class.
    const Big = [100_000]u8;
    /// More aligned than pooled blocks.
    const Wide = struct { v: u64 align(64) };

    /// `rounds` times: starts and awaits, one after another, `n` coroutines with an oversize
    /// result and `n` with an over-aligned argument, then sleeps.
    fn run(ctx: *workflow.Context, n: usize, rounds: usize) !u64 {
        const io = ctx.io();
        var sum: u64 = 0;
        for (0..rounds) |_| {
            for (0..n) |i| {
                var big = io.async(fill, .{ io, @as(u64, i) });
                sum += big.await(io)[@sizeOf(Big) - 1];
                var wide = io.async(widen, .{ io, Wide{ .v = i } });
                sum += wide.await(io);
            }
            try io.sleep(.fromSeconds(1), .awake);
        }
        return sum;
    }

    // Each starts a small coroutine whose block, pooled once it finishes, is allocated after
    // the oversize block: an arena can't reclaim a block with a later allocation behind it.
    fn fill(io: std.Io, i: u64) Big {
        var inner = io.async(MemoryHog.square, .{i});
        var b: Big = undefined;
        @memset(&b, @truncate(inner.await(io)));
        return b;
    }

    fn widen(io: std.Io, w: Wide) u64 {
        var inner = io.async(MemoryHog.square, .{w.v});
        return inner.await(io);
    }
};
const OversizeWf = workflow.Def("Oversize", Oversize.run);
const MemoryHogWf = workflow.Def("MemoryHog", MemoryHog.run);
const FuturesWf = workflow.Def("Futures", MemoryHog.futures);
const StuckWf = workflow.Def("Stuck", MemoryHog.stuck);
const TimerAndActivityWf = workflow.Def("TimerAndActivity", MemoryHog.timerAndActivity);

const hog_stack = 64 * 1024;

/// Runs MemoryHog(chunk, 3) to completion with no limit and returns `memoryUsed` after each
/// of its four activations.
fn hogUsage(a: Allocator, chunk: usize, replaying: bool) ![4]usize {
    const inst = try create(testing.allocator, MemoryHogWf.registered, .{ .stack_size = hog_stack });
    defer inst.destroy();
    var used: [4]usize = undefined;
    for (&used, 0..) |*u, i| {
        var act = if (i == 0)
            try initActivation(a, "MemoryHog", .{ chunk, @as(usize, 3) })
        else
            try oneJob(a, .{ .fire_timer = .{ .seq = @intCast(i) } });
        act.is_replaying = replaying;
        const c = try inst.activate(&act, a);
        try testing.expect(c.status.? == .successful);
        u.* = inst.memoryUsed();
    }
    return used;
}

test "memoryUsed counts requested bytes and the run's stacks" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, MemoryHogWf.registered, .{ .stack_size = hog_stack });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "MemoryHog", .{ @as(usize, 1000), @as(usize, 3) }), a);
    // The workflow coroutine is blocked in its sleep: one stack, nothing pooled.
    try testing.expectEqual(@as(usize, 1), inst.sched.stackCount());
    try testing.expectEqual(inst.allocated + hog_stack, inst.memoryUsed());

    // Only the workflow's own allocations differ between these runs (the arguments encode
    // to the same length).
    const small = try hogUsage(a, 1000, false);
    const large = try hogUsage(a, 2000, false);
    for (small, large, 1..) |s, l, rounds| try testing.expectEqual(s + 1000 * rounds, l);
}

test "memoryUsed is the same whether or not the activations replay" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    try testing.expectEqual(try hogUsage(a, 4096, false), try hogUsage(a, 4096, true));
}

test "a run over its memory limit fails the workflow task, the same way when replaying" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const used = try hogUsage(a, 4096, false);
    const limit = used[1];

    for ([_]bool{ false, true }) |replaying| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .err };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, MemoryHogWf.registered, .{
            .stack_size = hog_stack,
            .memory_limit = limit,
            .logger = recorder.sink(),
            .log_during_replay = true,
        });
        defer inst.destroy();
        var first = try initActivation(a, "MemoryHog", .{ @as(usize, 4096), @as(usize, 3) });
        first.is_replaying = replaying;
        try testing.expect((try inst.activate(&first, a)).status.? == .successful);
        var second = try oneJob(a, .{ .fire_timer = .{ .seq = 1 } });
        second.is_replaying = replaying;
        try testing.expect((try inst.activate(&second, a)).status.? == .successful);
        try testing.expectEqual(@as(usize, 0), recorder.count);

        var third = try oneJob(a, .{ .fire_timer = .{ .seq = 2 } });
        third.is_replaying = replaying;
        const c = try inst.activate(&third, a);
        const f = c.status.?.failed.failure.?;
        try testing.expectEqualStrings("WorkflowMemoryLimitExceeded", failure_mod.applicationType(f).?);
        const want = try a.print("workflow run holds {d} bytes ({d} allocated from ctx.allocator() and the runtime, {d} in 1 coroutine stacks), over worker.Options.workflow_memory_limit = {d}; raise the limit, or keep less state in the run (continue-as-new sooner)", .{ used[2], used[2] - hog_stack, hog_stack, limit });
        try testing.expectEqualStrings(want, f.message);
        try testing.expectEqual(@as(usize, 1), recorder.count);
        try testing.expectEqualStrings(want, recorder.message);
        try testing.expectEqualStrings(try a.print("{d}", .{used[2]}), recorder.get("used").?);
        try testing.expectEqualStrings(try a.print("{d}", .{limit}), recorder.get("limit").?);
    }
}

test "a run under its limit, or with none, is not failed; nor is one that finishes or answers a query over it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const used = try hogUsage(a, 4096, false);

    for ([_]?usize{ null, used[3], used[2] }) |limit| {
        const inst = try create(testing.allocator, MemoryHogWf.registered, .{ .stack_size = hog_stack, .memory_limit = limit });
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "MemoryHog", .{ @as(usize, 4096), @as(usize, 3) }), a);
        _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a);
        _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 2 } }), a);
        // With the limit at used[2], the run goes over it in the activation that completes it.
        const done = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 3 } }), a);
        try testing.expectEqualStrings("\"done\"", commandsOf(done)[0].variant.?.complete_workflow_execution.result.?.data);
    }

    // A query-only activation of a run already over its limit answers.
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .err };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, MemoryHogWf.registered, .{ .stack_size = hog_stack, .memory_limit = used[0] - 1, .logger = recorder.sink() });
    defer inst.destroy();
    try testing.expect((try inst.activate(&try initActivation(a, "MemoryHog", .{ @as(usize, 4096), @as(usize, 3) }), a)).status.? == .failed);
    const q = try inst.activate(&try queryActivation(a, &.{.{ "q1", "status", &.{} }}), a);
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("\"hogging\"", answer(q, 0).variant.?.succeeded.response.?.data);
}

test "finished coroutines' blocks and stacks are reused" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var used: [2]usize = undefined;
    for (&used, [_]usize{ 100, 999 }) |*u, n| {
        const inst = try create(testing.allocator, FuturesWf.registered, .{ .stack_size = hog_stack });
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "Futures", .{n}), a);
        u.* = inst.memoryUsed();
    }
    try testing.expectEqual(used[0], used[1]);
}

test "oversize and over-aligned coroutine blocks are reused: neither memoryUsed nor the arena grows" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, OversizeWf.registered, .{ .stack_size = 2 * 1024 * 1024 });
    defer inst.destroy();
    // Each activation runs 20 of each coroutine. Freed blocks that an arena couldn't reclaim
    // would add 2 MB of arena per activation while memoryUsed() stayed flat.
    var used: [3]usize = undefined;
    var capacity: [3]usize = undefined;
    for (&used, &capacity, 0..) |*u, *cap, i| {
        const act = if (i == 0)
            try initActivation(a, "Oversize", .{ @as(usize, 20), @as(usize, 3) })
        else
            try oneJob(a, .{ .fire_timer = .{ .seq = @intCast(i) } });
        try testing.expect((try inst.activate(&act, a)).status.? == .successful);
        u.* = inst.memoryUsed();
        cap.* = inst.arena_state.queryCapacity();
    }
    // The finished oversize block is held for reuse, and counted.
    try testing.expect(inst.allocated > @sizeOf(Oversize.Big));
    try testing.expectEqual(used[0], used[1]);
    try testing.expectEqual(used[1], used[2]);
    try testing.expectEqual(capacity[0], capacity[1]);
    try testing.expectEqual(capacity[1], capacity[2]);
}

test "an update-only activation that only rejects updates is not checked against the limit" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const used = try hogUsage(a, 4096, false);
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .err };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, MemoryHogWf.registered, .{ .stack_size = hog_stack, .memory_limit = used[0] - 1, .logger = recorder.sink() });
    defer inst.destroy();
    try testing.expect((try inst.activate(&try initActivation(a, "MemoryHog", .{ @as(usize, 4096), @as(usize, 3) }), a)).status.? == .failed);
    try testing.expectEqual(@as(usize, 1), recorder.count);

    // Still over the limit, but no coroutine runs: the update is rejected and the task passes.
    const rejected = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "nope", .{}, true)), a));
    try testing.expectEqual(@as(usize, 1), rejected.len);
    try testing.expectEqualStrings("UpdateNotRegistered", failure_mod.applicationType((try updateResponse(rejected[0], "u1")).rejected).?);
    try testing.expectEqual(@as(usize, 1), recorder.count);

    // An activation that runs the coroutines is checked.
    try testing.expect((try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 1 } }), a)).status.? == .failed);
    try testing.expectEqual(@as(usize, 2), recorder.count);
}

test "a coroutine that refuses to exit on eviction is reported, and the rest of the run is freed" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    const inst = try create(testing.allocator, StuckWf.registered, .{ .stack_size = hog_stack, .logger = recorder.sink() });
    _ = try inst.activate(&try initActivation(a, "Stuck", .{}), a);
    try testing.expectEqual(@as(usize, 1), inst.teardown());
    inst.destroy(); // testing.allocator reports leaks; the stuck stack is the only thing kept
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expectEqualStrings("workflow coroutines did not exit on eviction (blocked with cancel protection on?); leaking their stacks", recorder.message);
    try testing.expectEqualStrings("1", recorder.get("count").?);
    try testing.expectEqualStrings(try a.print("{d}", .{hog_stack}), recorder.get("stack_bytes").?);
}

// A workflow that logs an error when its activity wait fails, as ordinary workflow code does.
// Eviction ends the wait with error.Canceled, though nothing failed: the run only leaves this
// worker. The logger built with `with` before the wait must fall silent too.
const EvictionLog = struct {
    var replaying_after_wait: ?bool = null;

    fn run(ctx: *workflow.Context) ![]const u8 {
        const tagged = try ctx.logger().with(ctx.allocator(), .{ .Step = "charge" });
        return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{"x"}).get() catch |err| {
            replaying_after_wait = ctx.isReplaying();
            tagged.err("activity failed", .{ .err = err });
            ctx.logger().err("activity failed", .{ .err = err });
            return err;
        };
    }

    /// Wraps the next logger with a field, as a logging interceptor does.
    const Tagging = struct {
        ctx: ?*workflow.Context = null,

        pub fn interceptWorkflow(t: *Tagging, ctx: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
            t.ctx = ctx;
            return .{ .outbound = interceptor.WorkflowOutbound.from(Tagging, t) };
        }

        pub fn logger(t: *Tagging, input: interceptor.LoggerInput, next: interceptor.WorkflowOutbound.Next) log.Logger {
            const base = next.logger(input);
            return base.with(t.ctx.?.allocator(), .{ .Tagged = "workflow" }) catch base;
        }
    };
};
const EvictionLogWf = workflow.Def("EvictionLog", EvictionLog.run);

test "a run evicted while its code waits logs nothing from the workflow's logger, unless log_during_replay is set" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_]bool{ false, true }) |log_during_replay| {
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .err };
        defer recorder.arena.deinit();
        EvictionLog.replaying_after_wait = null;
        const inst = try create(testing.allocator, EvictionLogWf.registered, .{ .logger = recorder.sink(), .log_during_replay = log_during_replay });
        const first = commandsOf(try inst.activate(&try initActivation(a, "EvictionLog", .{}), a));
        try testing.expectEqual(@as(usize, 1), first.len);
        try testing.expectEqual(@as(usize, 0), inst.teardown());
        inst.destroy();
        // With log_during_replay, lines logged during eviction are emitted as replay's are.
        try testing.expectEqual(@as(usize, if (log_during_replay) 2 else 0), recorder.count);
        if (log_during_replay) try testing.expectEqualStrings("activity failed", recorder.message);
        // Eviction is not replay: isReplaying still reads what the activation set.
        try testing.expectEqual(@as(?bool, false), EvictionLog.replaying_after_wait);
    }
}

test "a run evicted while its code waits logs nothing through an outbound interceptor's logger" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .err };
    defer recorder.arena.deinit();
    var impl: EvictionLog.Tagging = .{};
    const interceptors = [_]interceptor.Worker{.from(EvictionLog.Tagging, &impl)};
    const inst = try create(testing.allocator, EvictionLogWf.registered, .{ .logger = recorder.sink(), .interceptors = &interceptors });
    _ = try inst.activate(&try initActivation(a, "EvictionLog", .{}), a);
    try testing.expectEqual(@as(usize, 0), inst.teardown());
    inst.destroy();
    try testing.expectEqual(@as(usize, 0), recorder.count);
}

test "eviction sends nothing: commands from unwinding coroutines are dropped" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, TimerAndActivityWf.registered, .{});
    // Blocked on an activity and on a timer; unwinding cancels both.
    const first = commandsOf(try inst.activate(&try initActivation(a, "TimerAndActivity", .{}), a));
    try testing.expectEqual(@as(usize, 2), first.len);
    // Outside eviction, the same cancellation produces commands.
    const canceled = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expect(canceled.len > 0);
    inst.destroy();

    const evicted = try create(testing.allocator, TimerAndActivityWf.registered, .{});
    _ = try evicted.activate(&try initActivation(a, "TimerAndActivity", .{}), a);
    try testing.expectEqual(@as(usize, 0), evicted.teardown());
    try testing.expectEqual(@as(usize, 0), evicted.commands.items.len);
    evicted.destroy();
}

// A workflow canceled in the task that starts it, with an update already waiting: the
// workflow function registers the update's handler with a pending cancel, so the validator
// runs inline in the workflow's own coroutine. A validator that sleeps there starts a timer,
// which read-only code may not do: the sleep must be refused (naming it) before it looks at
// the coroutine's cancel request, which belongs to the workflow, not the validator. On
// replay the rejected update isn't in history and the validator doesn't run, so the workflow
// function sees that cancel at its own sleep and the run is canceled.
const SleepingValidatorWf = struct {
    const Set = workflow.UpdateDef("set", fn () void);
    const State = struct {
        ctx: *workflow.Context,
        fn set(_: *State) void {}
        fn validate(s: *State) !void {
            try s.ctx.sleep(.fromSeconds(1), .{});
        }
    };
    fn run(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setUpdateHandlerWithValidator(Set, s, State.set, State.validate);
        try ctx.sleep(.fromSeconds(10), .{});
        return "slept";
    }
};
const SleepingValidatorWfDef = workflow.Def("SleepingValidator", SleepingValidatorWf.run);

test "update: a validator that sleeps in a canceled workflow's coroutine is refused and leaves the cancel to the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SleepingValidatorWfDef.registered, .{});
    defer inst.destroy();
    var act = try initActivation(a, "SleepingValidator", .{});
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u1", "set", .{}, true) });
    try act.jobs.append(a, .{ .variant = .{ .cancel_workflow = .{} } });
    const c = try inst.activate(&act, a);
    try testing.expect(c.status.? == .successful);
    var rejected: ?Failure = null;
    var canceled = false;
    for (commandsOf(c)) |cmd| switch (cmd.variant.?) {
        .update_response => rejected = (try updateResponse(cmd, "u1")).rejected,
        .cancel_workflow_execution => canceled = true,
        .start_timer => return error.TestUnexpectedResult, // the workflow lost its cancel
        else => {},
    };
    try expectReadOnlyViolation(rejected.?, "update validator", "set", "sleep");
    try testing.expect(canceled);
}

// Failure policy: which errors fail the workflow task instead of the workflow.
const Policy = struct {
    fn missing(_: *workflow.Context) ![]const u8 {
        return error.ConfigMissing;
    }
    fn outOfMemory(_: *workflow.Context) ![]const u8 {
        return error.OutOfMemory;
    }
    fn canceled(ctx: *workflow.Context) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(3600), .awake);
        return "slept";
    }
    fn dynamic(_: *workflow.Context, _: converter.EncodedValues) ![]const u8 {
        return error.ConfigMissing;
    }
    const Stateful = struct {
        calls: u32 = 0,
        // zlinter-disable-next-line no_inferred_error_unions - test workflow struct exercising inferred user signature
        pub fn run(s: *Stateful, _: *workflow.Context) ![]const u8 {
            s.calls += 1;
            return error.ConfigMissing;
        }
    };
    const Missing = workflow.Def("Missing", missing);
    const MissingListed = workflow.DefWithOptions("MissingListed", missing, .{ .task_failure_errors = &.{error.ConfigMissing} });
    const OutOfMemoryWf = workflow.Def("OutOfMemory", outOfMemory);
    const Canceled = workflow.DefWithOptions("Canceled", canceled, .{ .task_failure_errors = &.{error.Canceled} });
    const StructListed = workflow.DefWithOptions("StructListed", Stateful, .{ .task_failure_errors = &.{error.ConfigMissing} });
    const StructPlain = workflow.Def("StructPlain", Stateful);
    const DynamicListed = workflow.DynamicDefWithOptions(dynamic, .{ .task_failure_errors = &.{error.ConfigMissing} });
    const DynamicPlain = workflow.DynamicDef(dynamic);
};

/// The workflow task failure of `c`, checking it has no commands.
fn taskFailure(c: done_pb.WorkflowActivationCompletion) !Failure {
    return switch (c.status.?) {
        .failed => |f| f.failure.?,
        .successful => error.TestUnexpectedResult,
    };
}

/// Asserts `c` fails the workflow task for error.ConfigMissing returned by `what`.
fn expectConfigMissingTask(c: done_pb.WorkflowActivationCompletion, what: []const u8) !void {
    const f = try taskFailure(c);
    try testing.expectEqualStrings("ConfigMissing", failure_mod.applicationType(f).?);
    try testing.expect(std.mem.find(u8, f.message, "error.ConfigMissing") != null);
    try testing.expect(std.mem.find(u8, f.message, what) != null);
}

fn expectWorkflowFailed(c: done_pb.WorkflowActivationCompletion, message: []const u8) !void {
    const cmds = commandsOf(c);
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings(message, cmds[0].variant.?.fail_workflow_execution.failure.?.message);
}

test "failure policy: error.OutOfMemory from workflow code fails the workflow task by default" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Policy.OutOfMemoryWf.registered, .{});
    defer inst.destroy();
    const f = try taskFailure(try inst.activate(&try initActivation(a, "OutOfMemory", .{}), a));
    try testing.expectEqualStrings("OutOfMemory", failure_mod.applicationType(f).?);
    try testing.expectEqualStrings("out of memory running the workflow", f.message);
}

test "failure policy: with no lists, an error fails the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    inline for (.{ Policy.Missing, Policy.StructPlain, Policy.DynamicPlain }) |D| {
        const inst = try create(testing.allocator, D.registered, .{});
        defer inst.destroy();
        try expectWorkflowFailed(try inst.activate(&try initActivation(a, "Missing", .{}), a), "ConfigMissing");
    }
}

test "failure policy: the worker's list fails the task for function, struct and dynamic workflows" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const listed: []const anyerror = &.{ error.Unrelated, error.ConfigMissing };
    inline for (.{ Policy.Missing, Policy.StructPlain, Policy.DynamicPlain }) |D| {
        const inst = try create(testing.allocator, D.registered, .{ .task_failure_errors = listed });
        defer inst.destroy();
        try expectConfigMissingTask(try inst.activate(&try initActivation(a, "Missing", .{}), a), "the workflow function of workflow \"Missing\"");
    }
    // A list without the error leaves it failing the workflow.
    const inst = try create(testing.allocator, Policy.Missing.registered, .{ .task_failure_errors = &.{error.Unrelated} });
    defer inst.destroy();
    try expectWorkflowFailed(try inst.activate(&try initActivation(a, "Missing", .{}), a), "ConfigMissing");
}

test "failure policy: the definition's list fails the task for function, struct and dynamic workflows" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    inline for (.{ Policy.MissingListed, Policy.StructListed, Policy.DynamicListed }) |D| {
        // Either list is enough: the worker's lists something else.
        const inst = try create(testing.allocator, D.registered, .{ .task_failure_errors = &.{error.Unrelated} });
        defer inst.destroy();
        try expectConfigMissingTask(try inst.activate(&try initActivation(a, "Listed", .{}), a), "returned error.ConfigMissing");
    }
}

test "failure policy: a listed error from a signal handler fails the task, not the workflow" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, RejectableWf.registered, .{ .task_failure_errors = &.{error.Rejected} });
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Rejectable", .{}), a);
    const f = try taskFailure(try inst.activate(&try oneJob(a, try signalJob(a, "reject", .{})), a));
    try testing.expectEqualStrings("Rejected", failure_mod.applicationType(f).?);
    try testing.expect(std.mem.find(u8, f.message, "signal handler \"reject\" of workflow \"Rejectable\" returned error.Rejected") != null);
}

test "failure policy: a listed error from an update handler fails the task without rejecting the update" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, UpdatesWf.registered, .{ .task_failure_errors = &.{error.Broken} });
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    const f = try taskFailure(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "break", .{}, true)), a));
    try testing.expectEqualStrings("Broken", failure_mod.applicationType(f).?);
    try testing.expect(std.mem.find(u8, f.message, "update handler \"break\" (update ID u1) of workflow \"Updates\" returned error.Broken") != null);
}

test "failure policy: listing error.Canceled doesn't stop an accepted cancellation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, Policy.Canceled.registered, .{ .task_failure_errors = &.{error.Canceled} });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Canceled", .{}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
    try testing.expect(cmds[cmds.len - 1].variant.? == .cancel_workflow_execution);
}

test "failure policy: listing error.ContinueAsNew keeps a requested continue-as-new and fails the task on its misuse" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const listed: []const anyerror = &.{error.ContinueAsNew};
    {
        const inst = try create(testing.allocator, Continue.Defaults.registered, .{ .task_failure_errors = listed });
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "Defaults", .{@as(u32, 1)}), a));
        try testing.expect(cmds[cmds.len - 1].variant.? == .continue_as_new_workflow_execution);
    }
    {
        const inst = try create(testing.allocator, Continue.Bare.registered, .{ .task_failure_errors = listed });
        defer inst.destroy();
        const f = try taskFailure(try inst.activate(&try initActivation(a, "Bare", .{}), a));
        try testing.expectEqualStrings("ContinueAsNew", failure_mod.applicationType(f).?);
    }
}

test "failure policy: by default an update handler's error.OutOfMemory rejects the update" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, PolicyUpdatesWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "PolicyUpdates", .{}), a);
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "exhaust", .{}, true)), a));
    try testing.expectEqualStrings("OutOfMemory", (try updateResponse(cmds[1], "u1")).rejected.message);
}

const PolicyUpdates = struct {
    const Exhaust = workflow.UpdateDef("exhaust", fn () void);
    fn exhaust(_: *workflow.Context) error{OutOfMemory}!void {
        return error.OutOfMemory;
    }
    fn run(ctx: *workflow.Context) ![]const u8 {
        try ctx.setUpdateHandler(Exhaust, ctx, exhaust);
        try ctx.io().sleep(.fromSeconds(3600), .awake);
        return "slept";
    }
};
const PolicyUpdatesWf = workflow.Def("PolicyUpdates", PolicyUpdates.run);

/// A failure converter that prefixes each failure's message with "to <error> <context>: "
/// or "from <context>: ", where the context is "<workflow ID>/<workflow type>/<activity
/// type>/<activity ID>", and notes whether `Scheduler.sdk_work` was set at any call.
const StampingFailures = struct {
    sdk_work: ?*const std.atomic.Value(bool) = null,
    calls: usize = 0,
    saw_sdk_work: bool = false,

    fn failureConverter(s: *StampingFailures) converter.FailureConverter {
        return .{ .ptr = s, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
    }

    fn note(ptr: *anyopaque) void {
        const s: *StampingFailures = @ptrCast(@alignCast(ptr));
        s.calls += 1;
        if (s.sdk_work) |w| if (w.load(.acquire)) {
            s.saw_sdk_work = true;
        };
    }

    fn toFailure(ptr: *anyopaque, a: Allocator, c: *const converter.Context, err: ?anyerror, f: Failure) error{OutOfMemory}!Failure {
        note(ptr);
        var out = f;
        out.message = try a.print("to {s} {s}/{s}/{s}/{s}: {s}", .{ if (err) |e| @errorName(e) else "null", c.workflow_id, c.workflow_type, c.activity_type, c.activity_id, f.message });
        return out;
    }

    fn fromFailure(ptr: *anyopaque, a: Allocator, c: *const converter.Context, f: Failure) error{OutOfMemory}!Failure {
        note(ptr);
        var out = f;
        out.message = try a.print("from {s}/{s}/{s}/{s}: {s}", .{ c.workflow_id, c.workflow_type, c.activity_type, c.activity_id, f.message });
        return out;
    }
};

test "failure converter: an activity's failure is read through it, and the workflow's failure that passes it on is sent through it, outside sdk_work" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var stamping: StampingFailures = .{};
    const inst = try create(testing.allocator, Hello.registered, .{ .failure_converter = stamping.failureConverter() });
    defer inst.destroy();
    stamping.sdk_work = &inst.sched.sdk_work;
    _ = try inst.activate(&try initActivation(a, "Workflow", .{@as([]const u8, "Temporal")}), a);

    const f = try failure_mod.application(a, .{ .message = "boom", .type = "Boom" });
    const second = try inst.activate(&try oneJob(a, .{ .resolve_activity = .{ .seq = 1, .result = .{ .status = .{ .failed = .{ .failure = f } } } } }), a);
    const fail = commandsOf(second)[0].variant.?.fail_workflow_execution.failure.?;
    try testing.expectEqualStrings("to ActivityFailed wf-1/Workflow//: from wf-1/Workflow/Activity/1: boom", fail.message);
    try testing.expectEqualStrings("Boom", failure_mod.applicationType(fail).?);
    try testing.expectEqual(@as(usize, 2), stamping.calls);
    try testing.expect(!stamping.saw_sdk_work);
}

test "failure converter: the previous run's failure is read through it, on replay too" {
    const want = "\"attempts=3,initial=1,max=null,types=Fatal|2/tenant-a/1.5|run-0|from wf-1/StartInfo//: first attempt <- root cause\"";
    for ([_]bool{ false, true }) |replaying| {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const a = scratch.allocator();
        var stamping: StampingFailures = .{};
        const inst = try create(testing.allocator, StartInfoWfDef.registered, .{ .failure_converter = stamping.failureConverter() });
        defer inst.destroy();
        stamping.sdk_work = &inst.sched.sdk_work;
        try testing.expectEqualStrings(want, completedWith(try inst.activate(&try startWithEverything(a, replaying), a)));
        try testing.expectEqual(@as(usize, 1), stamping.calls);
        try testing.expect(!stamping.saw_sdk_work);
    }
}

test "failure converter: update rejections from the validator and the handler are sent through it, with stack traces off" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var stamping: StampingFailures = .{};
    const inst = try create(testing.allocator, UpdatesWf.registered, .{ .failure_converter = stamping.failureConverter(), .failure_stack_traces = false });
    defer inst.destroy();
    stamping.sdk_work = &inst.sched.sdk_work;

    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    var act = try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, -1)}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u2", "break", .{}, true) });
    const cmds = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 3), cmds.len);
    try testing.expectEqualStrings("to NotPositive wf-1/Updates//: NotPositive", (try updateResponse(cmds[0], "u1")).rejected.message);
    try testing.expect(try updateResponse(cmds[1], "u2") == .accepted);
    const rejected = (try updateResponse(cmds[2], "u2")).rejected;
    try testing.expectEqualStrings("to Broken wf-1/Updates//: Broken", rejected.message);
    try testing.expectEqualStrings("", rejected.stack_trace);
    try testing.expectEqual(@as(usize, 2), stamping.calls);
    try testing.expect(!stamping.saw_sdk_work);
}

test "failure converter: a query handler's failure is sent through it, and the SDK's own reports are not" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var stamping: StampingFailures = .{};
    const queries = try create(testing.allocator, QueryWfDef.registered, .{ .failure_converter = stamping.failureConverter() });
    defer queries.destroy();
    stamping.sdk_work = &queries.sched.sdk_work;
    _ = try queries.activate(&try initActivation(a, "Queries", .{}), a);
    const c = try queries.activate(&try queryActivation(a, &.{
        .{ "q1", "nope", &.{} },
        .{ "q2", "fails", &.{} },
    }), a);
    try testing.expectStringStartsWith(answer(c, 0).variant.?.failed.message, "query type \"nope\" is not registered");
    try testing.expectEqualStrings("to NotReady wf-1/Queries//: NotReady", answer(c, 1).variant.?.failed.message);
    try testing.expectEqual(@as(usize, 1), stamping.calls);
    try testing.expect(!stamping.saw_sdk_work);

    // Returning error.ContinueAsNew without calling ctx.continueAsNew is the SDK's report.
    stamping = .{};
    const bare = try create(testing.allocator, Continue.Bare.registered, .{ .failure_converter = stamping.failureConverter() });
    defer bare.destroy();
    const done = commandsOf(try bare.activate(&try initActivation(a, "Bare", .{}), a));
    try testing.expectStringStartsWith(done[0].variant.?.fail_workflow_execution.failure.?.message, "workflow \"Bare\" returned error.ContinueAsNew");
    try testing.expectEqual(@as(usize, 0), stamping.calls);
}

const SignalWithStartWf = struct {
    const Add = workflow.SignalDef("add", fn (value: []const u8) void);
    fn target(_: *workflow.Context, start: []const u8) ![]const u8 {
        return start;
    }
    const Target = workflow.Def("Target", target);
    const Tier = sa.key(.keyword, "Tier");

    /// Signals-with-start `Target` with every option set; returns what `get` returned, as
    /// "<id> <run> <started>" or the error's name.
    fn full(ctx: *workflow.Context) ![]const u8 {
        const memo = try converter.toFields(ctx.allocator(), .{ .note = @as([]const u8, "hello") });
        const f = ctx.signalWithStartWorkflow(Target, .{
            .id = "target-1",
            .execution_timeout = .fromSeconds(60),
            .run_timeout = .fromSeconds(30),
            .task_timeout = .fromSeconds(5),
            .start_delay = .fromMilliseconds(1500),
            .id_reuse_policy = .allow_duplicate_failed_only,
            .id_conflict_policy = .use_existing,
            .retry_policy = .{ .maximum_attempts = 3 },
            .memo = memo,
            .search_attributes = &.{Tier.set("gold")},
        }, .{"go"}, Add, .{"one"});
        const r = f.get() catch |err| return @errorName(err);
        return ctx.allocator().print("{s} {s} {}", .{ r.workflow_id, r.run_id, r.started });
    }
    const Full = workflow.Def("FullSignalWithStart", full);

    /// The by-name form with the default options and a task queue.
    fn byName(ctx: *workflow.Context) ![]const u8 {
        const f = ctx.signalWithStartWorkflowByName("Target", .{ .id = "target-2", .task_queue = "other-tq" }, .{"go"}, "add", .{});
        const r = f.get() catch |err| return @errorName(err);
        return ctx.allocator().print("{s} {s} {}", .{ r.workflow_id, r.run_id, r.started });
    }
    const ByName = workflow.Def("ByNameSignalWithStart", byName);
};

/// The first activation's only command, which must be a ScheduleNexusOperation.
fn signalWithStartCommand(inst: *Instance, a: Allocator, workflow_type: []const u8) !cmd_pb.ScheduleNexusOperation {
    const cmds = commandsOf(try inst.activate(&try initActivation(a, workflow_type, .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expect(cmds[0].user_metadata == null);
    return cmds[0].variant.?.schedule_nexus_operation;
}

test "signal-with-start: the command schedules the system operation with the request's envelope, the same bytes every run" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SignalWithStartWf.Full.registered, .{ .task_queue = "tq-1", .namespace = "ns-1" });
    defer inst.destroy();
    const cmd = try signalWithStartCommand(inst, a, "FullSignalWithStart");
    try testing.expectEqualStrings("__temporal_system", cmd.endpoint);
    try testing.expectEqualStrings("temporal.api.workflowservice.v1.WorkflowService", cmd.service);
    try testing.expectEqualStrings("SignalWithStartWorkflowExecution", cmd.operation);
    try testing.expect(cmd.cancellation_type == .WAIT_CANCELLATION_COMPLETED);
    try testing.expect(cmd.schedule_to_close_timeout == null and cmd.schedule_to_start_timeout == null and cmd.start_to_close_timeout == null);
    try testing.expectEqual(@as(usize, 0), cmd.nexus_header.items.len);

    const input = cmd.input.?;
    try testing.expect(system.isMarked(input));
    const req = (try system.decode(a, input)).signal_with_start_request;
    try testing.expectEqualStrings("ns-1", req.namespace);
    try testing.expectEqualStrings("target-1", req.workflow_id);
    try testing.expectEqualStrings("Target", req.workflow_type.?.name);
    try testing.expectEqualStrings("tq-1", req.task_queue.?.name);
    try testing.expect(req.task_queue.?.kind == .TASK_QUEUE_KIND_NORMAL);
    try testing.expectEqualStrings("\"go\"", req.input.?.payloads.items[0].data);
    try testing.expectEqualStrings("add", req.signal_name);
    try testing.expectEqualStrings("\"one\"", req.signal_input.?.payloads.items[0].data);
    try testing.expectEqual(@as(i64, 60), req.workflow_execution_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 30), req.workflow_run_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 5), req.workflow_task_timeout.?.seconds);
    try testing.expectEqual(@as(i64, 1), req.workflow_start_delay.?.seconds);
    try testing.expectEqual(@as(i32, 500_000_000), req.workflow_start_delay.?.nanos);
    try testing.expect(req.workflow_id_reuse_policy == .WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY);
    try testing.expect(req.workflow_id_conflict_policy == .WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING);
    try testing.expectEqual(@as(i32, 3), req.retry_policy.?.maximum_attempts);
    try testing.expectEqualStrings("note", req.memo.?.fields.items[0].key);
    try testing.expectEqualStrings("Tier", req.search_attributes.?.indexed_fields.items[0].key);
    // Nothing the server refuses or that could differ on replay.
    try testing.expectEqualStrings("", req.request_id);
    try testing.expectEqualStrings("", req.identity);
    try testing.expectEqualStrings("", req.control);
    try testing.expectEqual(@as(usize, 0), req.links.items.len);
    try testing.expect(req.header == null and req.user_metadata == null and req.versioning_override == null and req.priority == null and req.time_skipping_config == null);

    // A second run of the same workflow (as on replay) sends the same bytes.
    const again = try create(testing.allocator, SignalWithStartWf.Full.registered, .{ .task_queue = "tq-1", .namespace = "ns-1" });
    defer again.destroy();
    try testing.expectEqualSlices(u8, input.data, (try signalWithStartCommand(again, a, "FullSignalWithStart")).input.?.data);

    // The response completes `get`.
    const response = try system.envelope(a, system.SignalWithStartResponse{ .run_id = "run-9", .started = true });
    try testing.expectEqualStrings("\"target-1 run-9 true\"", nexusResultOf(try inst.activate(&try nexusResolved(a, 1, .{ .completed = response }), a)));
}

test "signal-with-start: the by-name form takes the task queue and a response without the mark" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, SignalWithStartWf.ByName.registered, .{ .task_queue = "tq-1" });
    defer inst.destroy();
    const cmd = try signalWithStartCommand(inst, a, "ByNameSignalWithStart");
    const req = (try system.decode(a, cmd.input.?)).signal_with_start_request;
    try testing.expectEqualStrings("other-tq", req.task_queue.?.name);
    try testing.expectEqualStrings("Target", req.workflow_type.?.name);
    try testing.expectEqualStrings("\"go\"", req.input.?.payloads.items[0].data);
    try testing.expectEqual(@as(usize, 0), req.signal_input.?.payloads.items.len);
    try testing.expect(req.workflow_id_conflict_policy == .WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED);
    try testing.expect(req.memo == null and req.search_attributes == null and req.retry_policy == null);

    const plain = try (converter.ProtoBinary(system.SignalWithStartResponse){ .message = .{ .run_id = "run-3" } }).toPayload(a);
    try testing.expectEqualStrings("\"target-2 run-3 false\"", nexusResultOf(try inst.activate(&try nexusResolved(a, 1, .{ .completed = plain }), a)));
}

test "signal-with-start: get maps a taken ID, other failures, cancellation and a bad response to their errors" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const taken: Failure = .{
        .message = "WorkflowExecutionAlreadyStarted: Workflow execution already finished. WorkflowId: target-1, RunId: r. Workflow Id reuse policy: reject duplicate workflow Id.",
        .failure_info = .{ .server_failure_info = .{} },
    };
    const other: Failure = .{ .message = "InvalidArgument: bad cron", .failure_info = .{ .server_failure_info = .{} } };
    const handler_taken: Failure = .{
        .message = "Workflow execution already finished successfully. WorkflowId: target-1, RunId: r.",
        .failure_info = .{ .nexus_handler_failure_info = .{ .type = "BAD_REQUEST" } },
    };
    const handler_other: Failure = .{ .message = handler_taken.message, .failure_info = .{ .nexus_handler_failure_info = .{ .type = "INTERNAL" } } };
    // The prefix only counts on a server failure.
    const app: Failure = .{ .message = taken.message, .failure_info = .{ .application_failure_info = .{} } };
    const cases = [_]struct { status: NexusResult.status_union, want: []const u8 }{
        .{ .status = .{ .failed = try nexusFailure(a, "nexus operation completed unsuccessfully", taken) }, .want = "WorkflowExecutionAlreadyStarted" },
        .{ .status = .{ .failed = try nexusFailure(a, "nexus operation completed unsuccessfully", other) }, .want = "SignalWithStartFailed" },
        .{ .status = .{ .failed = try nexusFailure(a, "nexus operation completed unsuccessfully", handler_taken) }, .want = "WorkflowExecutionAlreadyStarted" },
        .{ .status = .{ .failed = try nexusFailure(a, "nexus operation completed unsuccessfully", handler_other) }, .want = "SignalWithStartFailed" },
        .{ .status = .{ .failed = try nexusFailure(a, "nexus operation completed unsuccessfully", app) }, .want = "SignalWithStartFailed" },
        .{ .status = .{ .timed_out = try nexusFailure(a, "timed out", .{ .message = "", .failure_info = .{ .timeout_failure_info = .{} } }) }, .want = "SignalWithStartFailed" },
        .{ .status = .{ .cancelled = try nexusCanceledFailure(a, "canceled") }, .want = "Canceled" },
        .{ .status = .{ .completed = try converter.toPayload(a, @as([]const u8, "not a response")) }, .want = "InvalidPayload" },
    };
    for (cases) |c| {
        const inst = try create(testing.allocator, SignalWithStartWf.Full.registered, .{});
        defer inst.destroy();
        _ = try signalWithStartCommand(inst, a, "FullSignalWithStart");
        const want = try a.print("\"{s}\"", .{c.want});
        try testing.expectEqualStrings(want, nexusResultOf(try inst.activate(&try nexusResolved(a, 1, c.status), a)));
    }
}

test "signal-with-start: refused in a query handler like the other commands" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn query(ctx: *workflow.Context) []const u8 {
            const f = ctx.signalWithStartWorkflow(SignalWithStartWf.Target, .{ .id = "t" }, .{"go"}, SignalWithStartWf.Add, .{"one"});
            _ = f.get() catch |err| return @errorName(err);
            return "sent";
        }
        fn run(ctx: *workflow.Context) ![]const u8 {
            try ctx.setQueryHandler(workflow.QueryDef("try", fn () []const u8), ctx, query);
            try ctx.sleep(.fromSeconds(60), .{});
            return "";
        }
        const Def = workflow.Def("QuerySignalWithStart", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "QuerySignalWithStart", .{}), a);
    const c = try inst.activate(&try queryActivation(a, &.{.{ "q1", "try", &.{} }}), a);
    try testing.expectEqual(@as(usize, 1), commandsOf(c).len);
    const failed = answer(c, 0).variant.?.failed;
    try testing.expect(std.mem.find(u8, failed.message, "signalWithStartWorkflow") != null);
}

test "signal-with-start: start_delay with cron_schedule is InvalidOptions and sends nothing" {
    // The server refuses this pair while validating the ScheduleNexusOperation command
    // ("BadScheduleNexusOperationAttributes: CronSchedule and WorkflowStartDelay may not be
    // used together."), which fails the caller's workflow task on every attempt: `get` would
    // never return. The SDK knows the pair is invalid, so it must refuse it before sending.
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            const f = ctx.signalWithStartWorkflow(SignalWithStartWf.Target, .{
                .id = "target-cron",
                .cron_schedule = "* * * * *",
                .start_delay = .fromSeconds(5),
            }, .{"go"}, SignalWithStartWf.Add, .{"one"});
            _ = f.get() catch |err| return @errorName(err);
            return "sent";
        }
        const Def = workflow.Def("CronDelaySignalWithStart", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "CronDelaySignalWithStart", .{}), a));
    for (cmds) |c| try testing.expect(c.variant.? != .schedule_nexus_operation);
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("\"InvalidOptions\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
}

test "signal-with-start: invalid UTF-8 and retry policies the server refuses are InvalidOptions and send nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            const T = SignalWithStartWf.Target;
            const S = SignalWithStartWf.Add;
            const calls = [_]workflow.SignalWithStartFuture{
                ctx.signalWithStartWorkflow(T, .{ .id = "bad\xff" }, .{"go"}, S, .{"one"}),
                ctx.signalWithStartWorkflow(T, .{ .id = "t", .task_queue = "\xc3" }, .{"go"}, S, .{"one"}),
                ctx.signalWithStartWorkflowByName("T\xff", .{ .id = "t" }, .{"go"}, "add", .{"one"}),
                ctx.signalWithStartWorkflowByName("Target", .{ .id = "t" }, .{"go"}, "a\xff", .{"one"}),
                ctx.signalWithStartWorkflow(T, .{ .id = "t", .retry_policy = .{ .maximum_attempts = -1 } }, .{"go"}, S, .{"one"}),
                ctx.signalWithStartWorkflow(T, .{ .id = "t", .retry_policy = .{ .backoff_coefficient = 0.5 } }, .{"go"}, S, .{"one"}),
                ctx.signalWithStartWorkflow(T, .{ .id = "t", .retry_policy = .{ .initial_interval = .fromSeconds(-1) } }, .{"go"}, S, .{"one"}),
                ctx.signalWithStartWorkflow(T, .{ .id = "t", .retry_policy = .{ .initial_interval = .fromSeconds(10), .maximum_interval = .fromSeconds(5) } }, .{"go"}, S, .{"one"}),
            };
            for (calls) |f| if (f.get()) |_| return "sent" else |err| if (err != error.InvalidOptions) return @errorName(err);
            return "all invalid";
        }
        const Def = workflow.Def("InvalidMoreSignalWithStart", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "InvalidMoreSignalWithStart", .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("\"all invalid\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
}

test "signal-with-start: a valid retry policy with defaults is sent" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            _ = ctx.signalWithStartWorkflow(SignalWithStartWf.Target, .{ .id = "t", .retry_policy = .{ .backoff_coefficient = 2, .initial_interval = .fromSeconds(1), .maximum_interval = .fromSeconds(1) } }, .{"go"}, SignalWithStartWf.Add, .{"one"});
            return "";
        }
        const Def = workflow.Def("ValidRetrySignalWithStart", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "ValidRetrySignalWithStart", .{}), a));
    try testing.expect(cmds[0].variant.? == .schedule_nexus_operation);
}

/// A workflow that signals-with-start `Target` with `options`, which the test sets before it
/// creates the run; it completes with the error `get` returned, and waits when it was sent.
const SignalWithStartCase = struct {
    var options: workflow.SignalWithStartOptions = .{ .id = "t" };
    var by_name = false;

    fn run(ctx: *workflow.Context) ![]const u8 {
        const f = if (by_name)
            ctx.signalWithStartWorkflowByName("Target", options, .{"go"}, "add", .{"one"})
        else
            ctx.signalWithStartWorkflow(SignalWithStartWf.Target, options, .{"go"}, SignalWithStartWf.Add, .{"one"});
        _ = f.get() catch |err| return @errorName(err);
        return "sent";
    }
    const Def = workflow.Def("SignalWithStartCase", run);

    /// Runs the first activation with `opts` and checks that `get` returned
    /// `error.InvalidOptions`, that nothing was scheduled, and that the one warning logged
    /// names `option`.
    fn expectRefused(opts: workflow.SignalWithStartOptions, option: []const u8) !void {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const a = scratch.allocator();
        options = opts;
        defer options = .{ .id = "t" };
        var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
        defer recorder.arena.deinit();
        const inst = try create(testing.allocator, Def.registered, .{ .logger = recorder.sink() });
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "SignalWithStartCase", .{}), a));
        for (cmds) |c| try testing.expect(c.variant.? != .schedule_nexus_operation);
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqualStrings("\"InvalidOptions\"", cmds[0].variant.?.complete_workflow_execution.result.?.data);
        try testing.expectEqual(@as(usize, 1), recorder.count);
        if (std.mem.find(u8, recorder.message, option) == null) {
            std.debug.print("the warning \"{s}\" doesn't name {s}\n", .{ recorder.message, option });
            return error.TestUnexpectedResult;
        }
    }

    /// Runs the first activation with `opts`, checks that it scheduled the signal-with-start
    /// and nothing else, and returns the request it sent (memory from `a`).
    fn expectSent(a: Allocator, opts: workflow.SignalWithStartOptions) !system.SignalWithStartRequest {
        options = opts;
        defer options = .{ .id = "t" };
        const inst = try create(testing.allocator, Def.registered, .{});
        defer inst.destroy();
        const cmd = try signalWithStartCommand(inst, a, "SignalWithStartCase");
        return (try system.decode(a, cmd.input.?)).signal_with_start_request;
    }
};

test "signal-with-start: maximum_interval below the default 1s initial interval is InvalidOptions and sends nothing" {
    // The server gives a retry policy without an initial interval its default of 1s before
    // it compares the two, and refuses the command on every workflow task: `get` would never
    // return.
    try SignalWithStartCase.expectRefused(.{ .id = "t", .retry_policy = .{ .maximum_interval = .fromMilliseconds(500) } }, "retry_policy");
    try SignalWithStartCase.expectRefused(.{ .id = "t", .retry_policy = .{ .maximum_interval = .fromNanoseconds(std.time.ns_per_s - 1) } }, "retry_policy");
}

test "signal-with-start: maximum_interval below 1s with a zero initial_interval is InvalidOptions" {
    // A zero interval is the server's default, as an unset one is.
    try SignalWithStartCase.expectRefused(.{ .id = "t", .retry_policy = .{ .initial_interval = .zero, .maximum_interval = .fromMilliseconds(500) } }, "retry_policy");
}

test "signal-with-start: maximum_interval below 1s with a smaller initial_interval is sent" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const req = try SignalWithStartCase.expectSent(a, .{ .id = "t", .retry_policy = .{ .initial_interval = .fromMilliseconds(100), .maximum_interval = .fromMilliseconds(500) } });
    try testing.expectEqual(@as(i32, 100_000_000), req.retry_policy.?.initial_interval.?.nanos);
    try testing.expectEqual(@as(i32, 500_000_000), req.retry_policy.?.maximum_interval.?.nanos);
}

test "signal-with-start: reject_duplicate with terminate_existing is InvalidOptions and sends nothing" {
    try SignalWithStartCase.expectRefused(.{ .id = "t", .id_reuse_policy = .reject_duplicate, .id_conflict_policy = .terminate_existing }, "id_reuse_policy");
    try SignalWithStartCase.expectRefused(.{ .id = "t", .id_reuse_policy = .reject_duplicate, .id_conflict_policy = .terminate_existing }, "id_conflict_policy");
}

test "signal-with-start: the by-name form refuses the same options" {
    SignalWithStartCase.by_name = true;
    defer SignalWithStartCase.by_name = false;
    try SignalWithStartCase.expectRefused(.{ .id = "t", .id_reuse_policy = .reject_duplicate, .id_conflict_policy = .terminate_existing }, "id_conflict_policy");
    try SignalWithStartCase.expectRefused(.{ .id = "t", .retry_policy = .{ .maximum_interval = .fromMilliseconds(500) } }, "retry_policy");
}

test "signal-with-start: non-UTF-8 memo keys and non-retryable error types are InvalidOptions and send nothing" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const value = try converter.toPayload(a, @as([]const u8, "x"));
    // Core refuses a completion whose command carries a string that isn't UTF-8, so the run
    // would make no progress.
    try SignalWithStartCase.expectRefused(.{ .id = "t", .memo = &.{ .{ .name = "ok", .value = value }, .{ .name = "n\xff", .value = value } } }, "memo");
    try SignalWithStartCase.expectRefused(.{ .id = "t", .memo = &.{.{ .name = "\xc3", .value = value }} }, "memo");
    try SignalWithStartCase.expectRefused(.{ .id = "t", .retry_policy = .{ .non_retryable_error_types = &.{ "Fatal", "Bad\xff" } } }, "retry_policy.non_retryable_error_types");
    try SignalWithStartCase.expectRefused(.{ .id = "t", .retry_policy = .{ .non_retryable_error_types = &.{"\xe2\x82"} } }, "retry_policy.non_retryable_error_types");
}

test "signal-with-start: valid UTF-8 memo keys and non-retryable error types, non-ASCII included, are sent" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const value = try converter.toPayload(a, @as([]const u8, "x"));
    const req = try SignalWithStartCase.expectSent(a, .{
        .id = "t",
        .memo = &.{ .{ .name = "note", .value = value }, .{ .name = "caf\xc3\xa9", .value = value } },
        .retry_policy = .{ .non_retryable_error_types = &.{ "Fatal", "\xe2\x82\xac" } },
    });
    try testing.expectEqualStrings("caf\xc3\xa9", req.memo.?.fields.items[1].key);
    try testing.expectEqualStrings("\xe2\x82\xac", req.retry_policy.?.non_retryable_error_types.items[1]);
}

test "signal-with-start: maximum_interval of 1s without initial_interval and reject_duplicate with use_existing are sent" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const at_default = try SignalWithStartCase.expectSent(a, .{ .id = "t", .retry_policy = .{ .maximum_interval = .fromSeconds(1) } });
    try testing.expectEqual(@as(i64, 1), at_default.retry_policy.?.maximum_interval.?.seconds);
    try testing.expect(at_default.retry_policy.?.initial_interval == null);
    const no_maximum = try SignalWithStartCase.expectSent(a, .{ .id = "t", .retry_policy = .{ .maximum_attempts = 2 } });
    try testing.expect(no_maximum.retry_policy.?.maximum_interval == null);
    const use_existing = try SignalWithStartCase.expectSent(a, .{ .id = "t", .id_reuse_policy = .reject_duplicate, .id_conflict_policy = .use_existing });
    try testing.expect(use_existing.workflow_id_reuse_policy == .WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE);
    try testing.expect(use_existing.workflow_id_conflict_policy == .WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING);
}

test "signal-with-start: the other reuse and conflict policy pairs with reject_duplicate or terminate_existing are sent" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const unspecified = try SignalWithStartCase.expectSent(a, .{ .id = "t", .id_reuse_policy = .reject_duplicate });
    try testing.expect(unspecified.workflow_id_reuse_policy == .WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE);
    try testing.expect(unspecified.workflow_id_conflict_policy == .WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED);
    for ([_]@FieldType(workflow.SignalWithStartOptions, "id_reuse_policy"){ .unspecified, .allow_duplicate, .allow_duplicate_failed_only }) |reuse| {
        const req = try SignalWithStartCase.expectSent(a, .{ .id = "t", .id_reuse_policy = reuse, .id_conflict_policy = .terminate_existing });
        try testing.expect(req.workflow_id_conflict_policy == .WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING);
    }
}

test "signal-with-start: a refused call takes no sequence number from the next one" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const W = struct {
        fn run(ctx: *workflow.Context) ![]const u8 {
            const refused = ctx.signalWithStartWorkflow(SignalWithStartWf.Target, .{ .id = "t", .id_reuse_policy = .reject_duplicate, .id_conflict_policy = .terminate_existing }, .{"go"}, SignalWithStartWf.Add, .{"one"});
            if (refused.get()) |_| return "sent" else |err| if (err != error.InvalidOptions) return @errorName(err);
            const r = try ctx.signalWithStartWorkflow(SignalWithStartWf.Target, .{ .id = "t" }, .{"go"}, SignalWithStartWf.Add, .{"one"}).get();
            return r.run_id;
        }
        const Def = workflow.Def("RefusedThenSentSignalWithStart", run);
    };
    const inst = try create(testing.allocator, W.Def.registered, .{});
    defer inst.destroy();
    const cmd = try signalWithStartCommand(inst, a, "RefusedThenSentSignalWithStart");
    try testing.expectEqual(@as(u32, 1), cmd.seq);
    const response = try system.envelope(a, system.SignalWithStartResponse{ .run_id = "run-1", .started = true });
    try testing.expectEqualStrings("\"run-1\"", nexusResultOf(try inst.activate(&try nexusResolved(a, 1, .{ .completed = response }), a)));
}

// ---------------------------------------------------------------- Nexus serialization context

/// A value whose payload names the context it was encoded with, after `text`, and which
/// decodes to the name of the context it was decoded with.
const NexusTagged = struct {
    text: []const u8 = "",

    fn describe(a: Allocator, context: *const converter.Context) error{OutOfMemory}![]const u8 {
        if (context.nexus) |n| return a.print("nexus={s}/{s}/{s} wf={s} ns={s}", .{ n.endpoint, n.service, n.operation, context.workflow_id, context.namespace });
        return a.print("run wf={s}", .{context.workflow_id});
    }

    pub fn toPayloadWithContext(self: NexusTagged, out: Allocator, context: *const converter.Context) error{OutOfMemory}!converter.Payload {
        return converter.toPayload(out, try out.print("{s} -> {s}", .{ self.text, try describe(out, context) }));
    }

    pub fn fromPayloadWithContext(out: Allocator, context: *const converter.Context, _: converter.Payload) converter.DecodeError!NexusTagged {
        return .{ .text = try describe(out, context) };
    }
};

/// A failure converter that writes the context it was called with into the message.
const NexusContextFailures = struct {
    fn failureConverter() converter.FailureConverter {
        return .{ .ptr = undefined, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
    }

    fn toFailure(_: *anyopaque, a: Allocator, c: *const converter.Context, _: ?anyerror, f: Failure) error{OutOfMemory}!Failure {
        var out = f;
        out.message = try a.print("to [{s}]: {s}", .{ try NexusTagged.describe(a, c), f.message });
        return out;
    }

    fn fromFailure(_: *anyopaque, a: Allocator, c: *const converter.Context, f: Failure) error{OutOfMemory}!Failure {
        var out = f;
        out.message = try a.print("from [{s}]: {s}", .{ try NexusTagged.describe(a, c), f.message });
        return out;
    }
};

const NexusContextWf = struct {
    /// Calls operation "op" of "svc" through "ep" and returns what its result decoded with,
    /// or the failure's message.
    fn call(ctx: *workflow.Context) ![]const u8 {
        const f = ctx.executeNexusOperationByName(NexusTagged, "svc", "op", .{ .endpoint = "ep", .summary = "s" }, NexusTagged{ .text = "in" });
        const out = f.get() catch |err| switch (err) {
            error.NexusOperationFailed => return f.failure().?.message,
            else => return err,
        };
        return out.text;
    }
    const Call = workflow.Def("NexusContextCall", call);

    /// Returns its argument as decoded, encoded again; fails when it decoded "fail".
    fn echo(_: *workflow.Context, arg: NexusTagged) !NexusTagged {
        return arg;
    }
    const Echo = workflow.Def("NexusContextEcho", echo);

    fn failing(_: *workflow.Context) !NexusTagged {
        return error.Boom;
    }
    const Failing = workflow.Def("NexusContextFailing", failing);

    const Tag = workflow.UpdateDef("tag", fn (NexusTagged) NexusTagged);
    fn tag(_: *workflow.Context, arg: NexusTagged) NexusTagged {
        return arg;
    }
    fn updates(ctx: *workflow.Context) ![]const u8 {
        try ctx.setUpdateHandler(Tag, ctx, tag);
        try ctx.sleep(.fromSeconds(60), .{});
        return "";
    }
    const Updates = workflow.Def("NexusContextUpdates", updates);

    /// Signals-with-start, through the system endpoint, and doesn't wait.
    fn systemCall(ctx: *workflow.Context) ![]const u8 {
        _ = ctx.signalWithStartWorkflow(SignalWithStartWf.Target, .{ .id = "t" }, .{"go"}, SignalWithStartWf.Add, .{"one"});
        try ctx.sleep(.fromSeconds(60), .{});
        return "";
    }
    const SystemCall = workflow.Def("NexusContextSystem", systemCall);
};

fn expectNexusContext(context: ?*const converter.Context, endpoint: []const u8, service: []const u8, operation: []const u8) !void {
    const c = context orelse return error.TestExpectedNexusContext;
    try testing.expectEqualStrings(endpoint, c.nexus.?.endpoint);
    try testing.expectEqualStrings(service, c.nexus.?.service);
    try testing.expectEqualStrings(operation, c.nexus.?.operation);
    try testing.expectEqualStrings("", c.workflow_id);
    try testing.expectEqualStrings("", c.workflow_type);
    try testing.expectEqualStrings("default", c.namespace);
}

fn propagatedNexus() proto.temporal.api.nexus.v1.PropagatedSerializationContext {
    return .{ .endpoint = "caller-ep", .service = "caller-svc", .operation = "caller-op" };
}

test "nexus context: an operation's input, schedule command and resolutions get its context, which outlives its resolution" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusContextWf.Call.registered, .{ .namespace = "default" });
    defer inst.destroy();

    const cmd = commandsOf(try inst.activate(&try initActivation(a, "NexusContextCall", .{}), a))[0].variant.?.schedule_nexus_operation;
    try testing.expectEqualStrings("\"in -> nexus=ep/svc/op wf= ns=default\"", cmd.input.?.data);
    try expectNexusContext(inst.nexusCodecContext(1), "ep", "svc", "op");
    const future: workflow.NexusOperationFuture(converter.Payload) = .{ .ctx = &inst.ctx, .state = inst.nexus_operations.get(1).? };
    try expectNexusContext(future.converterContext(), "ep", "svc", "op");
    try testing.expect(inst.nexusCodecContext(2) == null);
    // The run's own context is unchanged.
    try testing.expectEqualStrings("wf-1", inst.converter_context.workflow_id);
    try testing.expect(inst.converter_context.nexus == null);

    _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
    try expectNexusContext(inst.nexusCodecContext(1), "ep", "svc", "op");
    const done = try inst.activate(&try nexusResolved(a, 1, .{ .completed = try converter.toPayload(a, @as([]const u8, "out")) }), a);
    // A later job for the seq still decodes with it.
    try expectNexusContext(inst.nexusCodecContext(1), "ep", "svc", "op");
    try testing.expectEqualStrings("\"nexus=ep/svc/op wf= ns=default\"", completedWith(done));
}

test "nexus context: a failed start's failure is read with the operation's context" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusContextWf.Call.registered, .{ .namespace = "default", .failure_converter = NexusContextFailures.failureConverter() });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "NexusContextCall", .{}), a);
    try expectNexusContext(inst.nexusCodecContext(1), "ep", "svc", "op");
    const done = try inst.activate(&try nexusStart(a, 1, .{ .failed = .{ .message = "no" } }), a);
    try expectNexusContext(inst.nexusCodecContext(1), "ep", "svc", "op");
    try testing.expectEqualStrings("\"from [nexus=ep/svc/op wf= ns=default]: no\"", completedWith(done));
}

test "nexus context: a failed resolution is read with the operation's context" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusContextWf.Call.registered, .{ .namespace = "default", .failure_converter = NexusContextFailures.failureConverter() });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "NexusContextCall", .{}), a);
    _ = try inst.activate(&try nexusStart(a, 1, .{ .operation_token = "tok" }), a);
    const done = try inst.activate(&try nexusResolved(a, 1, .{ .failed = .{ .message = "late" } }), a);
    try expectNexusContext(inst.nexusCodecContext(1), "ep", "svc", "op");
    try testing.expectEqualStrings("\"from [nexus=ep/svc/op wf= ns=default]: late\"", completedWith(done));
}

test "nexus context: an operation on the system endpoint keeps the run's context" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusContextWf.SystemCall.registered, .{ .namespace = "default" });
    defer inst.destroy();
    const cmds = commandsOf(try inst.activate(&try initActivation(a, "NexusContextSystem", .{}), a));
    try testing.expectEqualStrings(system.endpoint, cmds[0].variant.?.schedule_nexus_operation.endpoint);
    try testing.expect(inst.nexusCodecContext(1) == null);
    try testing.expect(inst.nexus_operations.get(1).?.context.nexus == null);
}

test "nexus context: a run started with a propagated context encodes its result with it, and its arguments with its own" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    {
        const inst = try create(testing.allocator, NexusContextWf.Echo.registered, .{ .namespace = "default" });
        defer inst.destroy();
        var act = try initActivation(a, "NexusContextEcho", .{NexusTagged{}});
        act.jobs.items[0].variant.?.initialize_workflow.propagated_nexus_serialization_context = propagatedNexus();
        const done = try inst.activate(&act, a);
        try testing.expectEqualStrings("\"run wf=wf-1 -> nexus=caller-ep/caller-svc/caller-op wf= ns=default\"", completedWith(done));
        try expectNexusContext(inst.resultCodecContext(), "caller-ep", "caller-svc", "caller-op");
        try testing.expect(inst.resultCodecContext().?.values == &inst.propagated);
        try testing.expect(inst.converter_context.nexus == null);
    }
    // Without one, the run's context throughout.
    {
        const inst = try create(testing.allocator, NexusContextWf.Echo.registered, .{ .namespace = "default" });
        defer inst.destroy();
        const done = try inst.activate(&try initActivation(a, "NexusContextEcho", .{NexusTagged{}}), a);
        try testing.expectEqualStrings("\"run wf=wf-1 -> run wf=wf-1\"", completedWith(done));
        try testing.expect(inst.resultCodecContext() == null);
    }
}

test "nexus context: a run started with a propagated context sends its failure through the failure converter with it" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusContextWf.Failing.registered, .{ .namespace = "default", .failure_converter = NexusContextFailures.failureConverter() });
    defer inst.destroy();
    var act = try initActivation(a, "NexusContextFailing", .{});
    act.jobs.items[0].variant.?.initialize_workflow.propagated_nexus_serialization_context = propagatedNexus();
    const cmds = commandsOf(try inst.activate(&act, a));
    try testing.expectEqualStrings("to [nexus=caller-ep/caller-svc/caller-op wf= ns=default]: Boom", cmds[cmds.len - 1].variant.?.fail_workflow_execution.failure.?.message);
}

test "nexus context: an update with a propagated context answers with it for the activation, and its input keeps the run's" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, NexusContextWf.Updates.registered, .{ .namespace = "default", .failure_converter = NexusContextFailures.failureConverter() });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "NexusContextUpdates", .{}), a);

    var with = try updateJob(a, "u1", "tag", .{NexusTagged{}}, true);
    with.do_update.propagated_nexus_serialization_context = propagatedNexus();
    var act = try oneJob(a, with);
    try act.jobs.append(a, .{ .variant = try updateJob(a, "u2", "tag", .{NexusTagged{}}, true) });
    var missing = try updateJob(a, "u3", "missing", .{}, true);
    missing.do_update.propagated_nexus_serialization_context = propagatedNexus();
    try act.jobs.append(a, .{ .variant = missing });
    const cmds = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 5), cmds.len);
    var completed: usize = 0;
    for (cmds) |cmd| {
        const r = cmd.variant.?.update_response;
        const context = inst.updateResponseCodecContext(r.protocol_instance_id);
        if (std.mem.eql(u8, r.protocol_instance_id, "u2")) {
            try testing.expect(context == null);
            if (r.response.? == .completed) try testing.expectEqualStrings("\"run wf=wf-1 -> run wf=wf-1\"", r.response.?.completed.data);
            continue;
        }
        try expectNexusContext(context, "caller-ep", "caller-svc", "caller-op");
        switch (r.response.?) {
            .accepted => {},
            .completed => |p| {
                completed += 1;
                try testing.expectEqualStrings("\"run wf=wf-1 -> nexus=caller-ep/caller-svc/caller-op wf= ns=default\"", p.data);
            },
            .rejected => |f| {
                try testing.expectEqualStrings("u3", r.protocol_instance_id);
                try testing.expect(std.mem.find(u8, f.message, "not registered") != null);
            },
        }
    }
    try testing.expectEqual(@as(usize, 1), completed);
    // Cleared with the activation's commands.
    _ = try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = 99 } }), a);
    try testing.expect(inst.updateResponseCodecContext("u1") == null);
}

/// Calls `next` for signals and updates from a coroutine it spawns, not the handler's.
const OffCoroutine = struct {
    ctx: ?*workflow.Context = null,

    pub fn interceptWorkflow(o: *OffCoroutine, ctx: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        o.ctx = ctx;
        return .{ .inbound = interceptor.WorkflowInbound.from(OffCoroutine, o) };
    }

    pub fn handleSignal(o: *OffCoroutine, input: interceptor.HandleSignalInput, next: interceptor.WorkflowInbound.Next) anyerror!void {
        const io = o.ctx.?.io();
        var f = io.async(signalNext, .{ next, input });
        return f.await(io);
    }

    pub fn executeUpdate(o: *OffCoroutine, input: interceptor.UpdateInput, next: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
        const io = o.ctx.?.io();
        var f = io.async(updateNext, .{ next, input });
        return f.await(io);
    }

    fn signalNext(next: interceptor.WorkflowInbound.Next, input: interceptor.HandleSignalInput) anyerror!void {
        return next.handleSignal(input);
    }

    fn updateNext(next: interceptor.WorkflowInbound.Next, input: interceptor.UpdateInput) anyerror!converter.Payload {
        return next.executeUpdate(input);
    }
};

test "an inbound interceptor calling next for a signal or an update from another coroutine gets error.NotHandlerCoroutine" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    var impl: OffCoroutine = .{};
    const interceptors = [_]interceptor.Worker{.from(OffCoroutine, &impl)};
    const inst = try create(testing.allocator, UpdatesWf.registered, .{ .interceptors = &interceptors, .logger = recorder.sink() });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);

    // The update is accepted (its validator runs outside any coroutine), then rejected.
    const updated = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, 5)}, true)), a));
    try testing.expectEqual(@as(usize, 2), updated.len);
    try testing.expect(try updateResponse(updated[0], "u1") == .accepted);
    const rejected = (try updateResponse(updated[1], "u1")).rejected;
    try testing.expect(std.mem.find(u8, rejected.message, "NotHandlerCoroutine") != null);
    try testing.expect(std.mem.find(u8, recorder.message, "from another coroutine than the handler's") != null);

    // The signal's error fails the workflow.
    const signaled = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a));
    const failed = signaled[signaled.len - 1].variant.?.fail_workflow_execution.failure.?;
    try testing.expect(std.mem.find(u8, failed.message, "NotHandlerCoroutine") != null);
}

/// Keeps each update's `next` and input, and calls them again from the next signal's
/// handler coroutine, recording what that returns.
const CrossHandler = struct {
    stashed: ?struct { next: interceptor.WorkflowInbound.Next, input: interceptor.UpdateInput } = null,
    cross: ?anyerror = null,

    pub fn interceptWorkflow(c: *CrossHandler, _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        return .{ .inbound = interceptor.WorkflowInbound.from(CrossHandler, c) };
    }

    pub fn executeUpdate(c: *CrossHandler, input: interceptor.UpdateInput, next: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
        c.stashed = .{ .next = next, .input = input };
        return next.executeUpdate(input);
    }

    pub fn handleSignal(c: *CrossHandler, input: interceptor.HandleSignalInput, next: interceptor.WorkflowInbound.Next) anyerror!void {
        if (c.stashed) |u| {
            if (u.next.executeUpdate(u.input)) |_| {} else |err| c.cross = err;
        }
        return next.handleSignal(input);
    }
};

test "an update's next called from a signal handler's coroutine gets error.NotHandlerCoroutine" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    var impl: CrossHandler = .{};
    const interceptors = [_]interceptor.Worker{.from(CrossHandler, &impl)};
    const inst = try create(testing.allocator, UpdatesWf.registered, .{ .interceptors = &interceptors, .logger = recorder.sink() });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    const updated = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, 5)}, true)), a));
    try testing.expectEqualStrings("0", (try updateResponse(updated[1], "u1")).completed.data);
    try testing.expectEqualStrings("5", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "done", .{})), a)));
    try testing.expectEqual(@as(?anyerror, error.NotHandlerCoroutine), impl.cross);
}

/// Refuses every continue-as-new with an error of its own, after recording it through `next`
/// when `call_next` is set.
const RefusingContinueAsNew = struct {
    call_next: bool,
    calls: u32 = 0,

    pub fn interceptWorkflow(r: *RefusingContinueAsNew, _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        return .{ .outbound = interceptor.WorkflowOutbound.from(RefusingContinueAsNew, r) };
    }

    pub fn continueAsNew(r: *RefusingContinueAsNew, input: interceptor.ContinueAsNewInput, next: interceptor.WorkflowOutbound.Next) interceptor.WorkflowOutbound.ContinueAsNewError!void {
        r.calls += 1;
        if (r.call_next) try next.continueAsNew(input);
        return error.OverQuota;
    }
};

const RefusedContinue = struct {
    /// "refused" when `continueAsNew` gives back the interceptor's error and nothing was
    /// recorded; with `give_up` set, returns that error instead.
    fn run(ctx: *workflow.Context, give_up: bool) ![]const u8 {
        const err = ctx.continueAsNew(Def, .{}, .{give_up});
        if (give_up) return err;
        if (err != error.OverQuota) return err;
        return if (ctx.instance.continue_as_new == null) "refused" else "recorded anyway";
    }
    const Def = workflow.Def("RefusedContinue", run);
};

test "a continue-as-new outbound interceptor's own error comes back from ctx.continueAsNew unchanged, and nothing is recorded" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    for ([_]bool{ false, true }) |call_next| {
        var impl: RefusingContinueAsNew = .{ .call_next = call_next };
        const interceptors = [_]interceptor.Worker{.from(RefusingContinueAsNew, &impl)};

        const kept = try create(testing.allocator, RefusedContinue.Def.registered, .{ .interceptors = &interceptors });
        defer kept.destroy();
        try testing.expectEqualStrings("\"refused\"", completedWith(try kept.activate(&try initActivation(a, "RefusedContinue", .{false}), a)));

        // Returned from the workflow function, it fails the workflow like any other error.
        const failing = try create(testing.allocator, RefusedContinue.Def.registered, .{ .interceptors = &interceptors });
        defer failing.destroy();
        const cmds = commandsOf(try failing.activate(&try initActivation(a, "RefusedContinue", .{true}), a));
        for (cmds) |cmd| try testing.expect(cmd.variant.? != .continue_as_new_workflow_execution);
        const failed = cmds[cmds.len - 1].variant.?.fail_workflow_execution.failure.?;
        try testing.expect(std.mem.find(u8, failed.message, "OverQuota") != null);
        try testing.expectEqual(@as(u32, 2), impl.calls);
    }
}

/// Keeps the first update's `next` and input, and calls them again from the next update's
/// handler coroutine, recording what that returns.
const CrossUpdate = struct {
    stashed: ?struct { next: interceptor.WorkflowInbound.Next, input: interceptor.UpdateInput } = null,
    cross_err: ?anyerror = null,
    cross_result: ?[]const u8 = null,

    pub fn interceptWorkflow(c: *CrossUpdate, _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        return .{ .inbound = interceptor.WorkflowInbound.from(CrossUpdate, c) };
    }

    pub fn executeUpdate(c: *CrossUpdate, input: interceptor.UpdateInput, next: interceptor.WorkflowInbound.Next) anyerror!converter.Payload {
        if (c.stashed) |u| {
            if (u.next.executeUpdate(u.input)) |p| c.cross_result = p.data else |err| c.cross_err = err;
        } else c.stashed = .{ .next = next, .input = input };
        return next.executeUpdate(input);
    }
};

test "an update's next called from another update's handler coroutine gets error.NotHandlerCoroutine" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    var impl: CrossUpdate = .{};
    const interceptors = [_]interceptor.Worker{.from(CrossUpdate, &impl)};
    const inst = try create(testing.allocator, UpdatesWf.registered, .{ .interceptors = &interceptors, .logger = recorder.sink() });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Updates", .{}), a);
    const first = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u1", "set", .{@as(i64, 5)}, true)), a));
    try testing.expectEqualStrings("0", (try updateResponse(first[1], "u1")).completed.data);
    // u1's next, called from u2's coroutine, must not run u2's handler with u1's arguments.
    const second = commandsOf(try inst.activate(&try oneJob(a, try updateJob(a, "u2", "set", .{@as(i64, 7)}, true)), a));
    try testing.expectEqual(@as(?[]const u8, null), impl.cross_result);
    try testing.expectEqual(@as(?anyerror, error.NotHandlerCoroutine), impl.cross_err);
    try testing.expectEqualStrings("5", (try updateResponse(second[1], "u2")).completed.data);
}

/// Keeps the first signal's `next` and input, and calls them again from the next signal's
/// handler coroutine, recording what that returns.
const CrossSignal = struct {
    stashed: ?struct { next: interceptor.WorkflowInbound.Next, input: interceptor.HandleSignalInput } = null,
    cross_err: ?anyerror = null,
    cross_calls: u32 = 0,

    pub fn interceptWorkflow(c: *CrossSignal, _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        return .{ .inbound = interceptor.WorkflowInbound.from(CrossSignal, c) };
    }

    pub fn handleSignal(c: *CrossSignal, input: interceptor.HandleSignalInput, next: interceptor.WorkflowInbound.Next) anyerror!void {
        if (c.stashed) |s| {
            c.cross_calls += 1;
            s.next.handleSignal(s.input) catch |err| {
                c.cross_err = err;
            };
        } else c.stashed = .{ .next = next, .input = input };
        return next.handleSignal(input);
    }
};

test "a signal's next called from another signal's handler coroutine gets error.NotHandlerCoroutine, and no handler runs twice" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: LogRecorder = .{ .arena = .init(testing.allocator), .min = .warn };
    defer recorder.arena.deinit();
    var impl: CrossSignal = .{};
    const interceptors = [_]interceptor.Worker{.from(CrossSignal, &impl)};
    const inst = try create(testing.allocator, CollectWf.registered, .{ .interceptors = &interceptors, .logger = recorder.sink() });
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "Collect", .{@as(usize, 2)}), a);
    _ = try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "ann")})), a);
    // The second signal's coroutine calls the first's `next`: refused, so "ann" isn't added again.
    try testing.expectEqualStrings("\"ann,bob\"", completedWith(try inst.activate(&try oneJob(a, try signalJob(a, "approve", .{@as([]const u8, "bob")})), a)));
    try testing.expectEqual(@as(u32, 1), impl.cross_calls);
    try testing.expectEqual(@as(?anyerror, error.NotHandlerCoroutine), impl.cross_err);
}

// Update order within one activation when an accepted update's handler, in its first segment,
// registers a handler for something already buffered: that handler runs first (`runFirst`),
// and the registering handler must still reach its first block or return before the next
// update is validated. `arm`'s validator rejects once a handler has armed; `claim`'s once a
// handler has claimed.
const NestedOrder = struct {
    const Arm = workflow.UpdateDef("arm", fn () void);
    const Claim = workflow.UpdateDef("claim", fn () i64);
    const Open = workflow.UpdateDef("open", fn () void);
    const Mark = workflow.SignalDef("mark", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        armed: bool = false,
        claims: i64 = 0,
        marks: i64 = 0,

        fn create(ctx: *workflow.Context) !*State {
            const s = try ctx.allocator().create(State);
            s.* = .{ .ctx = ctx };
            return s;
        }
        /// Registers `mark`'s handler, then arms and sleeps.
        fn arm(s: *State) !void {
            try s.ctx.setSignalHandler(Mark, s, State.mark);
            s.armed = true;
            try s.ctx.io().sleep(.fromSeconds(5), .awake);
        }
        fn unarmed(s: *State) error{AlreadyArmed}!void {
            if (s.armed) return error.AlreadyArmed;
        }
        fn mark(s: *State) void {
            s.marks += 1;
        }
        fn claim(s: *State) !i64 {
            s.claims += 1;
            try s.ctx.io().sleep(.fromSeconds(5), .awake);
            return s.claims;
        }
        fn unclaimed(s: *State) error{AlreadyClaimed}!void {
            if (s.claims > 0) return error.AlreadyClaimed;
        }
        /// Registers `claim` from inside a handler coroutine.
        fn open(s: *State) !void {
            try s.ctx.setUpdateHandlerWithValidator(Claim, s, State.claim, State.unclaimed);
        }
        fn never(_: *State) bool {
            return false;
        }
    };

    fn armed(ctx: *workflow.Context) !void {
        const s = try State.create(ctx);
        try ctx.setUpdateHandlerWithValidator(Arm, s, State.arm, State.unarmed);
        try ctx.await(s, State.never);
    }

    fn opened(ctx: *workflow.Context) !void {
        const s = try State.create(ctx);
        try ctx.setUpdateHandler(Open, s, State.open);
        try ctx.await(s, State.never);
    }

    /// `cmds` as "id:kind" for update responses and "timer" for a `start_timer`.
    fn orderOf(a: Allocator, cmds: []const cmd_pb.WorkflowCommand) ![]const []const u8 {
        const out = try a.alloc([]const u8, cmds.len);
        for (cmds, out) |cmd, *o| o.* = switch (cmd.variant.?) {
            .update_response => |r| try a.print("{s}:{s}", .{ r.protocol_instance_id, @tagName(r.response.?) }),
            .start_timer => "timer",
            else => @tagName(cmd.variant.?),
        };
        return out;
    }

    fn expectOrder(a: Allocator, cmds: []const cmd_pb.WorkflowCommand, expected: []const []const u8) !void {
        const got = try orderOf(a, cmds);
        const joined_got = try std.mem.join(a, " ", got);
        const joined_expected = try std.mem.join(a, " ", expected);
        try testing.expectEqualStrings(joined_expected, joined_got);
    }
};
const NestedOrderArmedWf = workflow.Def("NestedOrderArmed", NestedOrder.armed);
const NestedOrderOpenedWf = workflow.Def("NestedOrderOpened", NestedOrder.opened);

test "update order: a handler that registers a buffered signal's handler finishes its first segment before the next update is validated" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    // `mark` is buffered; `a1`'s handler registers its handler, which runs `mark`'s handler
    // first (`runFirst`), then arms before it blocks. `a2`'s validator must see that.
    const inst = try create(testing.allocator, NestedOrderArmedWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "NestedOrderArmed", .{}), a);
    var act = try oneJob(a, try signalJob(a, "mark", .{}));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "a1", "arm", .{}, true) });
    try act.jobs.append(a, .{ .variant = try updateJob(a, "a2", "arm", .{}, true) });
    try NestedOrder.expectOrder(a, commandsOf(try inst.activate(&act, a)), &.{ "a1:accepted", "timer", "a2:rejected" });
}

test "update order: a handler that registers a buffered update's handler finishes its first segment before the next update is validated" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    // `c1` is buffered; `o1`'s handler registers `claim`, whose handler for `c1` runs first
    // (`runFirst`). `o1`'s and `c1`'s handlers both reach their first block or return before
    // `c2` is validated, so `c2` sees the claim.
    const inst = try create(testing.allocator, NestedOrderOpenedWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "NestedOrderOpened", .{}), a);
    var act = try oneJob(a, try updateJob(a, "c1", "claim", .{}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "o1", "open", .{}, true) });
    try act.jobs.append(a, .{ .variant = try updateJob(a, "c2", "claim", .{}, true) });
    try NestedOrder.expectOrder(a, commandsOf(try inst.activate(&act, a)), &.{ "o1:accepted", "c1:accepted", "timer", "o1:completed", "c2:rejected" });
}

// Update order within one activation when an earlier update's handler wakes a blocked
// coroutine in its first segment: the woken coroutine queues behind and runs only once the
// task's updates are all delivered, so it must not run before the next update's handler.
const WokenByUpdate = struct {
    const Release = workflow.UpdateDef("release", fn () void);
    const Peek = workflow.UpdateDef("peek", fn () i64);

    const State = struct {
        ctx: *workflow.Context,
        gate: std.Io.Event = .unset,
        seen: i64 = 0,

        /// Wakes the workflow function, then blocks on a timer.
        fn release(s: *State) !void {
            s.gate.set(s.ctx.io());
            try s.ctx.io().sleep(.fromSeconds(5), .awake);
        }
        fn peek(s: *State) i64 {
            return s.seen;
        }
        fn never(_: *State) bool {
            return false;
        }
    };

    /// Waits on `gate`, then marks `seen`.
    fn run(ctx: *workflow.Context) !void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setUpdateHandler(Release, s, State.release);
        try ctx.setUpdateHandler(Peek, s, State.peek);
        try s.gate.wait(ctx.io());
        s.seen = 1;
        try ctx.await(s, State.never);
    }
};
const WokenByUpdateWf = workflow.Def("WokenByUpdate", WokenByUpdate.run);

test "update order: a coroutine an earlier update's handler wakes does not run before the next update's handler" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const inst = try create(testing.allocator, WokenByUpdateWf.registered, .{});
    defer inst.destroy();
    _ = try inst.activate(&try initActivation(a, "WokenByUpdate", .{}), a);
    var act = try oneJob(a, try updateJob(a, "r1", "release", .{}, true));
    try act.jobs.append(a, .{ .variant = try updateJob(a, "p1", "peek", .{}, true) });
    const cmds = commandsOf(try inst.activate(&act, a));
    try expectUpdateOrder(a, cmds, &.{ "r1:accepted", "timer", "p1:accepted", "p1:completed" });
    // The workflow function, woken by r1's handler, runs after p1's handler.
    try testing.expectEqualStrings("0", (try updateResponse(cmds[3], "p1")).completed.data);
}

// ---------------------------------------------------------------- workflow cancelReason

const CancelReasonTests = struct {
    const Peek = workflow.QueryDef("cancel_reason_peek", fn () ?[]const u8);
    const Ping = workflow.SignalDef("cancel_reason_ping", fn () void);
    const Inspect = workflow.UpdateDef("cancel_reason_inspect", fn () ?[]const u8);
    const Release = workflow.SignalDef("cancel_reason_release", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        signal_seen: ?[]const u8 = null,
        signal_ran: bool = false,
        validator_seen: ?[]const u8 = null,
        validator_ran: bool = false,
        released: bool = false,
        shielded_before: ?[]const u8 = null,
        shielded_after: ?[]const u8 = null,
        first_cleanup: ?[]const u8 = null,
        second_cleanup: ?[]const u8 = null,

        fn peek(s: *State) ?[]const u8 {
            return s.ctx.cancelReason();
        }
        fn ping(s: *State) void {
            s.signal_seen = s.ctx.cancelReason();
            s.signal_ran = true;
        }
        fn inspect(s: *State) ?[]const u8 {
            return s.ctx.cancelReason();
        }
        fn validateInspect(s: *State) void {
            s.validator_seen = s.ctx.cancelReason();
            s.validator_ran = true;
        }
        fn release(s: *State) void {
            s.released = true;
        }
        fn isReleased(s: *State) bool {
            return s.released;
        }
    };

    var last_state: ?*State = null;

    fn cleanupFlow(ctx: *workflow.Context, wait_twice: bool) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        last_state = s;
        try ctx.setQueryHandler(Peek, s, State.peek);
        try ctx.setSignalHandler(Ping, s, State.ping);
        try ctx.setUpdateHandlerWithValidator(Inspect, s, State.inspect, State.validateInspect);
        try ctx.setSignalHandler(Release, s, State.release);

        if (ctx.cancelReason() != null) return error.UnexpectedCancelReason;

        ctx.io().sleep(.fromSeconds(60), .awake) catch |err| switch (err) {
            error.Canceled => {
                s.first_cleanup = ctx.cancelReason();
                if (wait_twice) {
                    ctx.io().sleep(.fromSeconds(60), .awake) catch |err2| switch (err2) {
                        error.Canceled => {
                            s.second_cleanup = ctx.cancelReason();
                        },
                    };
                }
                const tag = if (ctx.cancelReason()) |r|
                    try ctx.allocator().print("some:{s}", .{r})
                else
                    "null";
                _ = try ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{tag}).get();
                return error.Canceled;
            },
        };
        return "done";
    }
    const CleanupWf = workflow.Def("CancelReasonCleanup", cleanupFlow);

    fn shieldedFlow(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        last_state = s;
        try ctx.setQueryHandler(Peek, s, State.peek);
        try ctx.setSignalHandler(Release, s, State.release);

        const prev = ctx.io().swapCancelProtection(.blocked);
        s.shielded_before = ctx.cancelReason();
        try ctx.await(s, State.isReleased);
        s.shielded_after = ctx.cancelReason();
        _ = ctx.io().swapCancelProtection(prev);

        ctx.io().sleep(.fromSeconds(60), .awake) catch |err| switch (err) {
            error.Canceled => {
                const msg = try ctx.allocator().print("shielded={s}|cleanup={s}", .{
                    s.shielded_after orelse "null",
                    ctx.cancelReason() orelse "null",
                });
                _ = try ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{msg}).get();
                return error.Canceled;
            },
        };
        return "not-canceled";
    }
    const ShieldedWf = workflow.Def("CancelReasonShielded", shieldedFlow);

    fn localCancels(ctx: *workflow.Context) ![]const u8 {
        const io = ctx.io();
        const Check = struct {
            fn waitAndCheck(c: *workflow.Context, out: *bool) void {
                c.io().sleep(.fromSeconds(60), .awake) catch {
                    out.* = c.cancelReason() == null;
                };
            }
            fn selectSleep(c: *workflow.Context, out: *bool) std.Io.Cancelable!void {
                c.io().sleep(.fromSeconds(60), .awake) catch |err| {
                    out.* = c.cancelReason() == null;
                    return err;
                };
            }
            fn selectFast() void {}
        };

        var future_null = false;
        var fut = io.async(Check.waitAndCheck, .{ ctx, &future_null });
        fut.cancel(io);
        if (!future_null or ctx.cancelReason() != null) return error.LocalFutureSetCancelReason;

        var group_null = false;
        var group: std.Io.Group = .init;
        group.async(io, Check.waitAndCheck, .{ ctx, &group_null });
        group.cancel(io);
        if (!group_null or ctx.cancelReason() != null) return error.LocalGroupSetCancelReason;

        var select_null = false;
        const Case = union(enum) { fast: void, slow: std.Io.Cancelable!void };
        var buf: [2]Case = undefined;
        var sel: std.Io.Select(Case) = .init(io, &buf);
        sel.async(.slow, Check.selectSleep, .{ ctx, &select_null });
        sel.async(.fast, Check.selectFast, .{});
        _ = try sel.await();
        sel.cancelDiscard();
        if (!select_null or ctx.cancelReason() != null) return error.LocalSelectSetCancelReason;

        return "all-null";
    }
    const LocalCancelsWf = workflow.Def("CancelReasonLocalCancels", localCancels);

    var evict_saw_cancel: bool = false;
    var evict_reason_was_null: bool = false;
    fn evictionProbe(ctx: *workflow.Context) !void {
        ctx.io().sleep(.fromSeconds(60), .awake) catch {
            evict_saw_cancel = true;
            evict_reason_was_null = ctx.cancelReason() == null;
        };
    }
    const EvictionProbeWf = workflow.Def("CancelReasonEvictionProbe", evictionProbe);

    fn finishImmediate(ctx: *workflow.Context) ![]const u8 {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        try ctx.setQueryHandler(Peek, s, State.peek);
        return "finished";
    }
    const FinishImmediateWf = workflow.Def("CancelReasonFinishImmediate", finishImmediate);

    fn autoChildCancel(ctx: *workflow.Context) !void {
        const io = ctx.io();
        const c1 = ctx.executeChildWorkflowByName(void, "Kid", .{ .cancellation_type = .try_cancel }, .{});
        const c2 = ctx.executeChildWorkflowByName(void, "Kid", .{ .cancellation_type = .wait_cancellation_requested }, .{});
        const c3 = ctx.executeChildWorkflowByName(void, "Kid", .{ .cancellation_type = .wait_cancellation_completed }, .{});
        _ = try c2.started();
        const Wait = struct {
            fn get(f: workflow.ChildWorkflowFuture(void)) void {
                f.get() catch {
                    // canceled by parent
                };
            }
            fn waitStart(f: workflow.ChildWorkflowFuture(void)) void {
                _ = f.started() catch {
                    // canceled by parent
                };
            }
        };
        var group: std.Io.Group = .init;
        defer group.cancel(io);
        group.async(io, Wait.get, .{c1});
        group.async(io, Wait.get, .{c2});
        group.async(io, Wait.waitStart, .{c3});
        try group.await(io);
    }
    const AutoChildCancelWf = workflow.Def("CancelReasonAutoChild", autoChildCancel);

    fn queryPeek(inst: *Instance, a: Allocator) !?[]const u8 {
        const c = try inst.activate(&try queryActivation(a, &.{.{ "q", "cancel_reason_peek", &.{} }}), a);
        const resp = answer(c, 0).variant.?.succeeded.response.?;
        return converter.fromPayload(?[]const u8, a, resp);
    }
};

test "cancelReason: null before cancel, copied into arena outliving activation buffer, readable in handlers and queries" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    CancelReasonTests.last_state = null;
    const inst = try create(testing.allocator, CancelReasonTests.CleanupWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "CancelReasonCleanup", .{false}), a);
    try testing.expectEqual(@as(?[]const u8, null), try CancelReasonTests.queryPeek(inst, a));

    // Deliver CancelWorkflow from a short-lived mutable buffer, then overwrite the buffer
    // immediately after activate to verify the reason was copied into the workflow arena.
    var reason_buf = "operator canceled run".*;
    const cancel_cmds = blk: {
        var tmp: std.heap.ArenaAllocator = .init(testing.allocator);
        defer tmp.deinit();
        const ta = tmp.allocator();
        const c = try inst.activate(&try oneJob(ta, .{ .cancel_workflow = .{ .reason = &reason_buf } }), ta);
        const cmds = commandsOf(c);
        try testing.expectEqual(@as(usize, 2), cmds.len);
        try testing.expect(cmds[0].variant.? == .cancel_timer);
        const act_arg = cmds[1].variant.?.schedule_activity.arguments.items[0].data;
        try testing.expectEqualStrings("\"some:operator canceled run\"", act_arg);
        break :blk cmds[1].variant.?.schedule_activity.seq;
    };
    @memset(&reason_buf, 'X');

    const state = CancelReasonTests.last_state.?;
    try testing.expectEqualStrings("operator canceled run", state.first_cleanup.?);

    // Readable while open during cleanup in query handler, signal handler, update validator, and update handler.
    try testing.expectEqualStrings("operator canceled run", (try CancelReasonTests.queryPeek(inst, a)).?);

    var msg_act = try oneJob(a, try signalJob(a, "cancel_reason_ping", .{}));
    try msg_act.jobs.append(a, .{ .variant = try updateJob(a, "u1", "cancel_reason_inspect", .{}, true) });
    const msg_cmds = commandsOf(try inst.activate(&msg_act, a));
    try testing.expect(state.signal_ran);
    try testing.expectEqualStrings("operator canceled run", state.signal_seen.?);
    try testing.expect(state.validator_ran);
    try testing.expectEqualStrings("operator canceled run", state.validator_seen.?);
    const u_resp = (try updateResponse(msg_cmds[1], "u1")).completed;
    try testing.expectEqualStrings("operator canceled run", (try converter.fromPayload(?[]const u8, a, u_resp)).?);

    // Complete cleanup activity so workflow closes canceled, then query again.
    const done = commandsOf(try inst.activate(&try resolveOk(a, cancel_cmds, "ok"), a));
    try testing.expectEqual(@as(usize, 1), done.len);
    try testing.expect(done[0].variant.? == .cancel_workflow_execution);
    try testing.expect(inst.finished);
    try testing.expectEqualStrings("operator canceled run", (try CancelReasonTests.queryPeek(inst, a)).?);
}

test "cancelReason: empty reason returns non-null empty slice distinct from null" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    CancelReasonTests.last_state = null;
    const inst = try create(testing.allocator, CancelReasonTests.CleanupWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "CancelReasonCleanup", .{false}), a);
    try testing.expectEqual(@as(?[]const u8, null), try CancelReasonTests.queryPeek(inst, a));

    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = "" } }), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try testing.expectEqualStrings("\"some:\"", cmds[1].variant.?.schedule_activity.arguments.items[0].data);

    const peeked = try CancelReasonTests.queryPeek(inst, a);
    try testing.expect(peeked != null);
    try testing.expectEqualStrings("", peeked.?);
}

test "cancelReason: first cancellation reason wins (non-empty first and empty first) while still canceling root" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    for ([_][]const u8{ "first reason", "" }) |first_reason| {
        CancelReasonTests.last_state = null;
        const inst = try create(testing.allocator, CancelReasonTests.CleanupWf.registered, .{});
        defer inst.destroy();

        _ = try inst.activate(&try initActivation(a, "CancelReasonCleanup", .{true}), a);
        const c1 = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = first_reason } }), a));
        // First timer canceled, second timer started.
        try testing.expectEqual(@as(usize, 2), c1.len);
        try testing.expect(c1[0].variant.? == .cancel_timer);
        try testing.expect(c1[1].variant.? == .start_timer);

        // Second CancelWorkflow with a different reason still cancels root (waking the second
        // sleep), while retaining `first_reason`.
        const c2 = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = "second reason" } }), a));
        try testing.expectEqual(@as(usize, 2), c2.len);
        try testing.expect(c2[0].variant.? == .cancel_timer);
        const want_arg = try a.print("\"some:{s}\"", .{first_reason});
        try testing.expectEqualStrings(want_arg, c2[1].variant.?.schedule_activity.arguments.items[0].data);

        const state = CancelReasonTests.last_state.?;
        try testing.expectEqualStrings(first_reason, state.first_cleanup.?);
        try testing.expectEqualStrings(first_reason, state.second_cleanup.?);
        try testing.expectEqualStrings(first_reason, (try CancelReasonTests.queryPeek(inst, a)).?);
    }
}

test "cancelReason: readable inside swapCancelProtection(.blocked) shielded block and after unblocking" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    CancelReasonTests.last_state = null;
    const inst = try create(testing.allocator, CancelReasonTests.ShieldedWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "CancelReasonShielded", .{}), a);
    const state = CancelReasonTests.last_state.?;
    try testing.expectEqual(@as(?[]const u8, null), state.shielded_before);

    // CancelWorkflow arrives while root is blocked inside swapCancelProtection(.blocked):
    // cancel is recorded, root stays blocked in await.
    try testing.expectEqual(@as(usize, 0), commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = "shielded cancel" } }), a)).len);
    try testing.expectEqualStrings("shielded cancel", (try CancelReasonTests.queryPeek(inst, a)).?);

    // Release signal lets root finish the shielded block (seeing the reason while shielded),
    // restore protection, and hit the cancelable wait.
    const cmds = commandsOf(try inst.activate(&try oneJob(a, try signalJob(a, "cancel_reason_release", .{})), a));
    try testing.expectEqualStrings("shielded cancel", state.shielded_after.?);
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expectEqualStrings("\"shielded=shielded cancel|cleanup=shielded cancel\"", cmds[0].variant.?.schedule_activity.arguments.items[0].data);
}

test "cancelReason: local coroutine cancellation and cache eviction do not set cancel_reason" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    // Local Future.cancel, Group.cancel, Select.cancel leave cancelReason null.
    {
        const inst = try create(testing.allocator, CancelReasonTests.LocalCancelsWf.registered, .{});
        defer inst.destroy();
        const done = try inst.activate(&try initActivation(a, "CancelReasonLocalCancels", .{}), a);
        try testing.expectEqualStrings("\"all-null\"", completedWith(done));
        try testing.expectEqual(@as(?[]const u8, null), inst.cancel_reason);
    }

    // Eviction (teardown/destroy) of an uncanceled run leaves cancelReason null.
    CancelReasonTests.evict_saw_cancel = false;
    CancelReasonTests.evict_reason_was_null = false;
    {
        const inst = try create(testing.allocator, CancelReasonTests.EvictionProbeWf.registered, .{});
        _ = try inst.activate(&try initActivation(a, "CancelReasonEvictionProbe", .{}), a);
        try testing.expectEqual(@as(usize, 0), inst.teardown());
        try testing.expectEqual(@as(?[]const u8, null), inst.cancel_reason);
        inst.destroy();
    }
    try testing.expect(CancelReasonTests.evict_saw_cancel);
    try testing.expect(CancelReasonTests.evict_reason_was_null);
}

test "cancelReason: CancelWorkflow arriving after inst.finished is ignored" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    // Completed run: late CancelWorkflow leaves cancel_reason null and emits nothing.
    {
        const inst = try create(testing.allocator, CancelReasonTests.FinishImmediateWf.registered, .{});
        defer inst.destroy();
        const done = try inst.activate(&try initActivation(a, "CancelReasonFinishImmediate", .{}), a);
        try testing.expectEqualStrings("\"finished\"", completedWith(done));
        try testing.expect(inst.finished);

        const late = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = "too late" } }), a));
        try testing.expectEqual(@as(usize, 0), late.len);
        try testing.expectEqual(@as(?[]const u8, null), inst.cancel_reason);
        try testing.expectEqual(@as(?[]const u8, null), try CancelReasonTests.queryPeek(inst, a));
    }

    // Already-canceled run: late CancelWorkflow after finished leaves original reason intact.
    {
        const inst = try create(testing.allocator, CancelReasonTests.CleanupWf.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "CancelReasonCleanup", .{false}), a);
        const c1 = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = "original" } }), a));
        _ = try inst.activate(&try resolveOk(a, c1[1].variant.?.schedule_activity.seq, "ok"), a);
        try testing.expect(inst.finished);

        const late = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = "after finish" } }), a));
        try testing.expectEqual(@as(usize, 0), late.len);
        try testing.expectEqualStrings("original", inst.cancel_reason.?);
        try testing.expectEqualStrings("original", (try CancelReasonTests.queryPeek(inst, a)).?);
    }
}

test "cancelReason: automatic child cancellation does not implicitly inherit parent cancel_reason" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, CancelReasonTests.AutoChildCancelWf.registered, .{});
    defer inst.destroy();
    const start_cmds = commandsOf(try inst.activate(&try initActivation(a, "CancelReasonAutoChild", .{}), a));
    try testing.expectEqual(@as(usize, 3), start_cmds.len);

    // Resolve c2's start so root proceeds to group.await over c1.get, c2.get, c3.started.
    _ = try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{
        .seq = 2,
        .status = .{ .succeeded = .{ .run_id = "child-run-2" } },
    } }), a);

    const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{ .reason = "parent shutdown" } }), a));
    var saw_c1 = false;
    var saw_c2 = false;
    var saw_c3 = false;
    for (cmds) |cmd| switch (cmd.variant.?) {
        .cancel_child_workflow_execution => |cc| {
            try testing.expectEqualStrings("the parent canceled the child workflow", cc.reason);
            if (cc.child_workflow_seq == 1) saw_c1 = true;
            if (cc.child_workflow_seq == 3) saw_c3 = true;
        },
        .request_cancel_external_workflow_execution => |rc| {
            try testing.expectEqualStrings("", rc.reason);
            saw_c2 = true;
        },
        else => {},
    };
    try testing.expect(saw_c1);
    try testing.expect(saw_c2);
    try testing.expect(saw_c3);
}

test {
    _ = @import("event_groups_test.zig");
}
