//! Per-command `event_groups` options, `*WithOptions` helpers, outbound interceptor
//! `event_groups` fields, dev-server E2E history persistence, context-sensitive codec &
//! external storage round-trip, and `WorkflowReplayer` determinism tests.

const std = @import("std");
const activity = @import("activity.zig");
const client_mod = @import("client.zig");
const converter = @import("converter.zig");
const failure_mod = @import("failure.zig");
const interceptor = @import("interceptor.zig");
const log = @import("log.zig");
const nexus = @import("nexus.zig");
const proto = @import("proto.zig");
const sa = @import("search_attributes.zig");
const testing_mod = @import("testing.zig");
const workflow = @import("workflow.zig");
const Instance = @import("workflow/Instance.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;
const WorkflowEnvironment = testing_mod.WorkflowEnvironment;
const WorkflowReplayer = testing_mod.WorkflowReplayer;

const act_pb = proto.coresdk.workflow_activation;
const cmd_pb = proto.coresdk.workflow_commands;
const done_pb = proto.coresdk.workflow_completion;
const sdk_pb = proto.temporal.api.sdk.v1;
const history_pb = proto.temporal.api.history.v1;

const signal_with_start_args = [_][]const u8{
    "--dynamic-config-value",
    "history.enableSignalWithStartFromWorkflow=true",
};

const ExpectedMarker = union(enum) {
    label: struct { id: []const u8, label: ?[]const u8 = null },
    inbound_event: i64,
    inbound_update: []const u8,
};

fn expectMarkers(a: Allocator, actual: []const sdk_pb.EventGroupMarker, expected: []const ExpectedMarker) anyerror!void {
    try testing.expectEqual(expected.len, actual.len);
    for (expected, actual) |exp, act_m| {
        const v = act_m.variant orelse return error.TestUnexpectedResult;
        switch (exp) {
            .label => |el| {
                try testing.expect(v == .label);
                try testing.expectEqualStrings(el.id, v.label.id);
                if (el.label) |want_label| {
                    const p = v.label.label orelse return error.TestUnexpectedResult;
                    try testing.expectEqualStrings("json/plain", converter.encodingOf(p).?);
                    const decoded = try converter.fromPayload([]const u8, a, p);
                    try testing.expectEqualStrings(want_label, decoded);
                } else {
                    try testing.expect(v.label.label == null);
                }
            },
            .inbound_event => |eid| {
                try testing.expect(v == .inbound_event);
                try testing.expectEqual(eid, v.inbound_event.inbound_event_id);
            },
            .inbound_update => |uid| {
                try testing.expect(v == .inbound_update);
                try testing.expectEqualStrings(uid, v.inbound_update.inbound_update_id);
            },
        }
    }
}

fn initActivation(a: Allocator, workflow_type: []const u8, args: anytype) error{OutOfMemory}!act_pb.WorkflowActivation {
    var init: act_pb.InitializeWorkflow = .{
        .workflow_type = workflow_type,
        .workflow_id = "wf-eg-opt-1",
        .randomness_seed = 42,
        .attempt = 1,
    };
    init.arguments = try converter.toPayloads(a, args);
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-eg-opt-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    return act;
}

fn oneJob(a: Allocator, job: act_pb.WorkflowActivationJob.variant_union) error{OutOfMemory}!act_pb.WorkflowActivation {
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-eg-opt-1", .timestamp = .{ .seconds = 1_700_000_010 } };
    try act.jobs.append(a, .{ .variant = job });
    return act;
}

fn commandsOf(c: done_pb.WorkflowActivationCompletion) []const cmd_pb.WorkflowCommand {
    return c.status.?.successful.commands.items;
}

const WarnRecorder = struct {
    arena: std.heap.ArenaAllocator,
    messages: std.ArrayList([]const u8) = .empty,

    fn sink(r: *WarnRecorder) log.Sink {
        return .{ .ptr = r, .vtable = &.{ .log = record } };
    }

    fn record(ptr: ?*anyopaque, level: log.Level, message: []const u8, _: []const log.Field) void {
        const r: *WarnRecorder = @ptrCast(@alignCast(ptr.?));
        if (@backingInt(level) > @backingInt(log.Level.warn)) return;
        const a = r.arena.allocator();
        const copy = a.dupe(u8, message) catch return;
        r.messages.append(a, copy) catch return;
    }

    fn hasContaining(r: *const WarnRecorder, needle: []const u8) bool {
        for (r.messages.items) |m| if (std.mem.find(u8, m, needle) != null) return true;
        return false;
    }
};

// ---------------------------------------------------------------- 1. Signature stability & option structs

test "event group options: all 8 existing option structs, 5 new option structs, and unchanged optionless signatures" {
    // All 8 existing command option structs expose event_groups defaulting to empty.
    const act_o: workflow.ActivityOptions = .{};
    const local_o: workflow.LocalActivityOptions = .{};
    const child_o: workflow.ChildWorkflowOptions = .{};
    const nexus_o: workflow.NexusOperationOptions = .{ .endpoint = "ep" };
    const sws_o: workflow.SignalWithStartOptions = .{ .id = "wf" };
    const can_o: workflow.ContinueAsNewOptions = .{};
    const sleep_o: workflow.SleepOptions = .{};
    const cancel_ext_o: workflow.CancelExternalOptions = .{};
    try testing.expectEqual(@as(usize, 0), act_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), local_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), child_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), nexus_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), sws_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), can_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), sleep_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), cancel_ext_o.event_groups.len);

    // All 5 new *Options structs default to empty event_groups (and empty reason on CancelChildOptions).
    const sig_ext_o: workflow.SignalExternalOptions = .{};
    const cancel_child_o: workflow.CancelChildOptions = .{};
    const memo_o: workflow.UpsertMemoOptions = .{};
    const sa_o: workflow.UpsertSearchAttributesOptions = .{};
    const patch_o: workflow.PatchedOptions = .{};
    try testing.expectEqual(@as(usize, 0), sig_ext_o.event_groups.len);
    try testing.expectEqualStrings("", cancel_child_o.reason);
    try testing.expectEqual(@as(usize, 0), cancel_child_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), memo_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), sa_o.event_groups.len);
    try testing.expectEqual(@as(usize, 0), patch_o.event_groups.len);

    // Outbound interceptor inputs expose event_groups with empty defaults.
    const sig_in: interceptor.SignalExternalInput = .{
        .signal_name = "s",
        .workflow_id = "w",
        .run_id = "",
        .child = false,
        .args = .{ .payloads = &.{}, .context = &.{} },
        .header = undefined,
    };
    const cancel_in: interceptor.CancelExternalInput = .{ .workflow_id = "w", .run_id = "" };
    const patch_in: interceptor.PatchInput = .{ .patch_id = "p", .deprecated = false };
    try testing.expectEqual(@as(usize, 0), sig_in.event_groups.len);
    try testing.expectEqual(@as(usize, 0), cancel_in.event_groups.len);
    try testing.expectEqual(@as(usize, 0), patch_in.event_groups.len);

    // Existing optionless method signatures and error sets remain unchanged.
    try testing.expect(@TypeOf(workflow.Context.patched) == fn (*workflow.Context, []const u8) bool);
    try testing.expect(@TypeOf(workflow.Context.deprecatePatch) == fn (*workflow.Context, []const u8) void);
    try testing.expect(@TypeOf(workflow.Context.upsertSearchAttributes) == fn (*workflow.Context, []const sa.Update) sa.EncodeError!void);
    try testing.expect(@TypeOf(workflow.Context.cancelExternalWorkflow) == fn (*workflow.Context, []const u8, []const u8) workflow.CancelExternalFuture);
    try testing.expect(@TypeOf(workflow.ChildWorkflowFuture(void).cancel) == fn (workflow.ChildWorkflowFuture(void)) void);
    // New *WithOptions explicit error sets.
    try testing.expect(@TypeOf(workflow.Context.patchedWithOptions) == fn (*workflow.Context, []const u8, workflow.PatchedOptions) error{InvalidOptions}!bool);
    try testing.expect(@TypeOf(workflow.Context.deprecatePatchWithOptions) == fn (*workflow.Context, []const u8, workflow.PatchedOptions) error{InvalidOptions}!void);
    try testing.expect(@TypeOf(workflow.Context.upsertSearchAttributesWithOptions) == fn (*workflow.Context, []const sa.Update, workflow.UpsertSearchAttributesOptions) (sa.EncodeError || error{InvalidOptions})!void);
    try testing.expect(@TypeOf(workflow.ChildWorkflowFuture(void).cancelWithOptions) == fn (workflow.ChildWorkflowFuture(void), workflow.CancelChildOptions) error{ OutOfMemory, InvalidOptions }!void);
}

test "event group options: direct event_groups override active entries in place and deduplicate in first-seen order" {
    const Wf = workflow.Def("DirectMergeOrder", struct {
        fn run(ctx: *workflow.Context) !void {
            var scope = try ctx.enterEventGroups(&.{
                .{ .id = "a", .label = "Active A" },
                .{ .id = "b", .label = "Active B" },
            });
            defer scope.exit();

            // Direct entries:
            // - "b" overrides active "b" in place with empty label (clearing label to null)
            // - "c" appears twice: keeps last label ("Direct C2") at first position (before "d")
            // - "a" overrides active "a" in place with "Direct A"
            _ = ctx.executeActivityByName(void, "MergeAct", .{
                .start_to_close_timeout = .fromSeconds(5),
                .event_groups = &.{
                    .{ .id = "b", .label = "" },
                    .{ .id = "c", .label = "Direct C1" },
                    .{ .id = "d", .label = "Direct D" },
                    .{ .id = "c", .label = "Direct C2" },
                    .{ .id = "a", .label = "Direct A" },
                },
            }, .{});
        }
    }.run);

    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try Instance.create(testing.allocator, Wf.registered, .{});
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "DirectMergeOrder", .{}), a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try expectMarkers(a, cmds[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "a", .label = "Direct A" } },
        .{ .label = .{ .id = "b", .label = null } },
        .{ .label = .{ .id = "c", .label = "Direct C2" } },
        .{ .label = .{ .id = "d", .label = "Direct D" } },
    });
}

// ---------------------------------------------------------------- 2. Direct + ambient merge, cancelWithOptions, validation & non-mutation (Instance level)

const ChildCancelCases = struct {
    const Sig = workflow.SignalDef("sig", fn ([]const u8) void);
    const ChildWf = workflow.Def("EgCancelChild", struct {
        fn run(_: *workflow.Context) !void {}
    }.run);

    /// Tests all ChildWorkflowFuture.cancelWithOptions modes at the Instance command level:
    /// 0: try_cancel with empty event_groups -> inherits start (empty markers on CancelChildWorkflowExecution), default reason
    /// 1: try_cancel with direct event_groups + custom reason -> merges onto start_event_groups (NOT ambient cancel scope!)
    /// 2: wait_cancellation_requested already started, empty event_groups -> RequestCancelExternal carries start_event_groups, empty reason
    /// 3: wait_cancellation_requested already started, direct event_groups + custom reason -> RequestCancelExternal carries start + direct (NOT ambient!)
    /// 4: wait_cancellation_requested NOT YET started (deferred), direct event_groups + custom reason -> CancelChild AND deferred RequestCancelExternal carry start + direct + custom reason!
    fn run(ctx: *workflow.Context) !void {
        // Start children under start scope "start-g" ("Start").
        var start_scope = try ctx.enterEventGroup(.{ .id = "start-g", .label = "Start" });
        const c0 = ctx.executeChildWorkflow(ChildWf, .{
            .id = "c0",
            .cancellation_type = .try_cancel,
            .event_groups = &.{.{ .id = "c0-direct", .label = "C0 Direct" }},
        }, .{});
        const c1 = ctx.executeChildWorkflow(ChildWf, .{
            .id = "c1",
            .cancellation_type = .try_cancel,
            .event_groups = &.{.{ .id = "override-me", .label = "Old" }},
        }, .{});
        const c2 = ctx.executeChildWorkflow(ChildWf, .{
            .id = "c2",
            .cancellation_type = .wait_cancellation_requested,
            .event_groups = &.{.{ .id = "c2-direct", .label = "C2 Direct" }},
        }, .{});
        const c3 = ctx.executeChildWorkflow(ChildWf, .{
            .id = "c3",
            .cancellation_type = .wait_cancellation_requested,
            .event_groups = &.{.{ .id = "override-me", .label = "Old" }},
        }, .{});
        const c4 = ctx.executeChildWorkflow(ChildWf, .{
            .id = "c4",
            .cancellation_type = .wait_cancellation_requested,
            .event_groups = &.{.{ .id = "override-me", .label = "Old" }},
        }, .{});
        start_scope.exit();

        // Wait for c0..c3 to start; leave c4 unstarted so its cancel is deferred!
        _ = try c0.started();
        _ = try c1.started();
        _ = try c2.started();
        _ = try c3.started();

        // Enter a completely different ambient scope before canceling; none of these cancels
        // may pick up "ambient-cancel".
        var cancel_ambient = try ctx.enterEventGroup(.{ .id = "ambient-cancel", .label = "Must Not Appear" });
        defer cancel_ambient.exit();

        // Invalid options validate up front without mutating cancel or external-seq state!
        try testing.expectError(error.InvalidOptions, c0.cancelWithOptions(.{ .reason = "bad\xff" }));
        try testing.expectError(error.InvalidOptions, c0.cancelWithOptions(.{ .event_groups = &.{.{ .id = "" }} }));
        const bad_sig_typed = try c0.signalWithOptions(Sig, .{ .event_groups = &.{.{ .id = "" }} }, .{"bad"});
        try testing.expectError(error.InvalidOptions, bad_sig_typed.get());
        const bad_sig_dyn = try c0.signalByNameWithOptions("sig", .{ .event_groups = &.{.{ .id = "bad\xff" }} }, .{"bad"});
        try testing.expectError(error.InvalidOptions, bad_sig_dyn.get());

        // Invalid start future (state == null): still validates options first, then returns {}.
        const bad_child = ctx.executeChildWorkflowByName(void, "", .{}, .{});
        try testing.expectError(error.InvalidOptions, bad_child.cancelWithOptions(.{ .event_groups = &.{.{ .id = "" }} }));
        try testing.expectError(error.InvalidOptions, bad_child.cancelWithOptions(.{ .reason = "\x80" }));
        try bad_child.cancelWithOptions(.{ .reason = "ok", .event_groups = &.{.{ .id = "g" }} });

        // c0: empty event_groups, empty reason -> default reason, empty markers (core inherits start).
        try c0.cancelWithOptions(.{});
        // c1: non-empty event_groups, custom reason -> merged onto start_event_groups (in-place override + append, no ambient).
        try c1.cancelWithOptions(.{
            .reason = "stop c1",
            .event_groups = &.{
                .{ .id = "override-me", .label = "New C1" },
                .{ .id = "cancel-tag", .label = "Cancel C1" },
            },
        });
        // c2: wait_cancellation_requested started, empty event_groups -> inherits start_event_groups, empty reason.
        try c2.cancelWithOptions(.{});
        // c3: wait_cancellation_requested started, direct event_groups + reason -> merges onto start_event_groups.
        try c3.cancelWithOptions(.{
            .reason = "stop c3",
            .event_groups = &.{
                .{ .id = "override-me", .label = "New C3" },
                .{ .id = "cancel-tag", .label = "Cancel C3" },
            },
        });
        // c4: wait_cancellation_requested NOT YET started -> emits CancelChild with start+direct,
        // and once ResolveChildWorkflowExecutionStart succeeds, emits RequestCancelExternal with start+direct + reason!
        try c4.cancelWithOptions(.{
            .reason = "stop c4 deferred",
            .event_groups = &.{
                .{ .id = "override-me", .label = "New C4" },
                .{ .id = "deferred-tag", .label = "Deferred" },
            },
        });

        // Second cancelWithOptions on already-requested child still validates, then is a no-op.
        try testing.expectError(error.InvalidOptions, c0.cancelWithOptions(.{ .event_groups = &.{.{ .id = "" }} }));
        try c0.cancelWithOptions(.{ .reason = "ignored", .event_groups = &.{.{ .id = "ignored" }} });

        // Wait on c4's start so activation stays alive until deferred start arrives.
        _ = try c4.started();
    }
    const Wf = workflow.Def("ChildCancelCases", run);
};

test "event group options: ChildWorkflowFuture.cancelWithOptions inherits or merges start_event_groups without ambient scope (immediate and deferred)" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try Instance.create(testing.allocator, ChildCancelCases.Wf.registered, .{});
    defer inst.destroy();

    // Activation 1: starts c0..c4 (seq 1..5).
    const c1 = commandsOf(try inst.activate(&try initActivation(a, "ChildCancelCases", .{}), a));
    try testing.expectEqual(@as(usize, 5), c1.len);

    // Activation 2: resolve start of c0..c3 (seqs 1..4); leave c4 (seq 5) unstarted.
    var act2: act_pb.WorkflowActivation = .{ .run_id = "run-eg-opt-1", .timestamp = .{ .seconds = 1_700_000_010 } };
    for ([_]u32{ 1, 2, 3, 4 }) |seq| {
        try act2.jobs.append(a, .{ .variant = .{ .resolve_child_workflow_execution_start = .{
            .seq = seq,
            .status = .{ .succeeded = .{ .run_id = try a.print("run-{d}", .{seq}) } },
        } } });
    }
    const c2 = commandsOf(try inst.activate(&act2, a));
    try testing.expectEqual(@as(usize, 5), c2.len);

    // c0: CancelChildWorkflowExecution, default reason, empty markers (sdk-core inherits start).
    const cc0 = c2[0].variant.?.cancel_child_workflow_execution;
    try testing.expectEqual(@as(u32, 1), cc0.child_workflow_seq);
    try testing.expectEqualStrings("the parent canceled the child workflow", cc0.reason);
    try expectMarkers(a, c2[0].event_group_markers.items, &.{});

    // c1: CancelChildWorkflowExecution, custom reason, merged start_event_groups + direct (no ambient-cancel!).
    const cc1 = c2[1].variant.?.cancel_child_workflow_execution;
    try testing.expectEqual(@as(u32, 2), cc1.child_workflow_seq);
    try testing.expectEqualStrings("stop c1", cc1.reason);
    try expectMarkers(a, c2[1].event_group_markers.items, &.{
        .{ .label = .{ .id = "start-g", .label = "Start" } },
        .{ .label = .{ .id = "override-me", .label = "New C1" } },
        .{ .label = .{ .id = "cancel-tag", .label = "Cancel C1" } },
    });

    // c2: RequestCancelExternalWorkflowExecution, empty reason, inherited start_event_groups (no ambient-cancel!).
    const rc2 = c2[2].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqual(@as(u32, 1), rc2.seq);
    try testing.expectEqualStrings("c2", rc2.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("", rc2.reason);
    try expectMarkers(a, c2[2].event_group_markers.items, &.{
        .{ .label = .{ .id = "start-g", .label = "Start" } },
        .{ .label = .{ .id = "c2-direct", .label = "C2 Direct" } },
    });

    // c3: RequestCancelExternalWorkflowExecution, custom reason, merged start_event_groups + direct.
    const rc3 = c2[3].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqual(@as(u32, 2), rc3.seq);
    try testing.expectEqualStrings("c3", rc3.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("stop c3", rc3.reason);
    try expectMarkers(a, c2[3].event_group_markers.items, &.{
        .{ .label = .{ .id = "start-g", .label = "Start" } },
        .{ .label = .{ .id = "override-me", .label = "New C3" } },
        .{ .label = .{ .id = "cancel-tag", .label = "Cancel C3" } },
    });

    // c4 (pre-start): CancelChildWorkflowExecution, custom reason, merged start_event_groups + direct.
    const cc4 = c2[4].variant.?.cancel_child_workflow_execution;
    try testing.expectEqual(@as(u32, 5), cc4.child_workflow_seq);
    try testing.expectEqualStrings("stop c4 deferred", cc4.reason);
    try expectMarkers(a, c2[4].event_group_markers.items, &.{
        .{ .label = .{ .id = "start-g", .label = "Start" } },
        .{ .label = .{ .id = "override-me", .label = "New C4" } },
        .{ .label = .{ .id = "deferred-tag", .label = "Deferred" } },
    });

    // Activation 3: c4 now succeeds starting -> resolveChildStart emits deferred RequestCancelExternal
    // with the stored cancel_reason and cancel_event_groups (start + direct, NOT ambient!).
    const c3 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{
        .seq = 5,
        .status = .{ .succeeded = .{ .run_id = "run-5" } },
    } }), a));
    // Expect RequestCancelExternalWorkflowExecution + CompleteWorkflowExecution.
    try testing.expectEqual(@as(usize, 2), c3.len);
    const rc4 = c3[0].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqual(@as(u32, 3), rc4.seq);
    try testing.expectEqualStrings("c4", rc4.workflow_execution.?.workflow_id);
    try testing.expectEqualStrings("stop c4 deferred", rc4.reason);
    try expectMarkers(a, c3[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "start-g", .label = "Start" } },
        .{ .label = .{ .id = "override-me", .label = "New C4" } },
        .{ .label = .{ .id = "deferred-tag", .label = "Deferred" } },
    });
    try testing.expect(c3[1].variant.? == .complete_workflow_execution);
}

const ValidationNoSideEffects = struct {
    const BadGroups = [_]workflow.EventGroup{.{ .id = "" }};
    const BadUtf8Id = [_]workflow.EventGroup{.{ .id = "bad\xff" }};
    const BadUtf8Label = [_]workflow.EventGroup{.{ .id = "ok", .label = "bad\x80" }};
    const kw = sa.key(.keyword, "CustomKeywordField");
    const Sig = workflow.SignalDef("sig", fn ([]const u8) void);
    const ChildWf = workflow.Def("EgValChild", struct {
        fn run(_: *workflow.Context) !void {}
    }.run);

    /// Runs invalid direct event_groups across every command and verifies zero side effects,
    /// then emits valid commands so seq/RNG/state invariance can be asserted.
    fn run(ctx: *workflow.Context, do_invalid: bool) ![]const u8 {
        var scope = try ctx.enterEventGroup(.{ .id = "outer", .label = "Outer" });
        defer scope.exit();

        if (do_invalid) {
            // Activity & local activity: invalid event_groups -> error.InvalidOptions, no seq consumed.
            try testing.expectError(error.InvalidOptions, ctx.executeActivityByName(void, "A", .{
                .start_to_close_timeout = .fromSeconds(5),
                .event_groups = &BadGroups,
            }, .{}).get());
            try testing.expectError(error.InvalidOptions, ctx.executeLocalActivityByName(void, "LA", .{
                .start_to_close_timeout = .fromSeconds(5),
                .event_groups = &BadUtf8Id,
            }, .{}).get());

            // Child workflow with empty ID: invalid event_groups must NOT draw a random UUID or consume seq!
            try testing.expectError(error.InvalidOptions, ctx.executeChildWorkflow(ChildWf, .{
                .event_groups = &BadUtf8Label,
            }, .{}).get());

            // Nexus operation & signalWithStart: invalid event_groups -> error.InvalidOptions, no seq consumed.
            try testing.expectError(error.InvalidOptions, ctx.executeNexusOperationByName(void, "svc", "op", .{
                .endpoint = "ep",
                .event_groups = &BadGroups,
            }, {}).get());
            try testing.expectError(error.InvalidOptions, ctx.signalWithStartWorkflowByName("W", .{
                .id = "sws-1",
                .event_groups = &BadUtf8Label,
            }, .{}, "sig", .{}).get());

            // External signal & cancel: invalid event_groups -> error.InvalidOptions, no seq consumed.
            try testing.expectError(error.InvalidOptions, ctx.signalExternalWorkflowWithOptions(Sig, "ext-1", "", .{
                .event_groups = &BadGroups,
            }, .{"hi"}).get());
            try testing.expectError(error.InvalidOptions, ctx.signalExternalWorkflowByNameWithOptions("sig", "ext-1", "", .{
                .event_groups = &BadUtf8Id,
            }, .{"hi"}).get());
            try testing.expectError(error.InvalidOptions, ctx.cancelExternalWorkflowWithOptions("ext-1", "", .{
                .event_groups = &BadUtf8Label,
            }).get());

            // upsertMemoWithOptions: invalid event_groups fails even on 0 fields and does not mutate memo.
            try testing.expectError(error.InvalidOptions, ctx.upsertMemoWithOptions(.{}, .{ .event_groups = &BadGroups }));
            try testing.expectError(error.InvalidOptions, ctx.upsertMemoWithOptions(.{ .k = "v" }, .{ .event_groups = &BadUtf8Id }));
            try testing.expectEqual(@as(usize, 0), ctx.memo().len);

            // upsertSearchAttributesWithOptions: invalid event_groups fails even on 0 updates and does not mutate SA.
            try testing.expectError(error.InvalidOptions, ctx.upsertSearchAttributesWithOptions(&.{}, .{ .event_groups = &BadGroups }));
            try testing.expectError(error.InvalidOptions, ctx.upsertSearchAttributesWithOptions(&.{kw.set("v")}, .{ .event_groups = &BadUtf8Label }));
            try testing.expectEqual(@as(?[]const u8, null), try ctx.searchAttributes().get(ctx.allocator(), kw));

            // patchedWithOptions / deprecatePatchWithOptions: fails without deciding/recording the patch.
            try testing.expectError(error.InvalidOptions, ctx.patchedWithOptions("p-invalid", .{ .event_groups = &BadGroups }));
            try testing.expectError(error.InvalidOptions, ctx.deprecatePatchWithOptions("p-dep-invalid", .{ .event_groups = &BadUtf8Label }));

            // continueAsNew: first record a valid one, then fail an invalid one -> prior request & event groups preserved!
            try testing.expectEqual(error.ContinueAsNew, ctx.continueAsNewByName("NextWf", .{
                .event_groups = &.{.{ .id = "can-good", .label = "Good CAN" }},
            }, .{}));
            try testing.expectEqual(error.InvalidOptions, ctx.continueAsNewByName("NextWf", .{
                .event_groups = &BadGroups,
            }, .{}));
        }

        // Valid calls after all rejected calls: must observe identical seqs and RNG UUID!
        _ = ctx.executeActivityByName(void, "ValidAct", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        const child = ctx.executeChildWorkflow(ChildWf, .{}, .{});
        const child_id = (try child.state).workflow_id;
        _ = ctx.executeNexusOperationByName(void, "svc", "op", .{ .endpoint = "ep" }, {});
        _ = ctx.signalExternalWorkflowByNameWithOptions("sig", "ext-2", "", .{}, .{"ok"});
        // Now validly decide "p-invalid" (proving the rejected call did not record or decide it).
        try testing.expect(try ctx.patchedWithOptions("p-invalid", .{ .event_groups = &.{.{ .id = "p-ok", .label = "Patch OK" }} }));
        return child_id;
    }
    const Wf = workflow.Def("ValidationNoSideEffects", run);
};

test "event group options: invalid direct event_groups fail without mutating RNG, seqs, memo, SA, patches, or continueAsNew" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();

    // Baseline run without any invalid calls.
    const base_inst = try Instance.create(testing.allocator, ValidationNoSideEffects.Wf.registered, .{});
    defer base_inst.destroy();
    const base_cmds = commandsOf(try base_inst.activate(&try initActivation(a, "ValidationNoSideEffects", .{false}), a));

    // Test run with all invalid calls before the valid ones.
    const test_inst = try Instance.create(testing.allocator, ValidationNoSideEffects.Wf.registered, .{ .logger = recorder.sink() });
    defer test_inst.destroy();
    const test_cmds = commandsOf(try test_inst.activate(&try initActivation(a, "ValidationNoSideEffects", .{true}), a));

    // Exact same emitted commands, seq numbers, and RNG-generated child workflow ID!
    try testing.expectEqual(base_cmds.len, test_cmds.len);
    try testing.expectEqual(base_cmds[0].variant.?.schedule_activity.seq, test_cmds[0].variant.?.schedule_activity.seq);
    try testing.expectEqual(base_cmds[1].variant.?.start_child_workflow_execution.seq, test_cmds[1].variant.?.start_child_workflow_execution.seq);
    try testing.expectEqualStrings(
        base_cmds[1].variant.?.start_child_workflow_execution.workflow_id,
        test_cmds[1].variant.?.start_child_workflow_execution.workflow_id,
    );
    try testing.expectEqual(base_cmds[2].variant.?.schedule_nexus_operation.seq, test_cmds[2].variant.?.schedule_nexus_operation.seq);
    try testing.expectEqual(base_cmds[3].variant.?.signal_external_workflow_execution.seq, test_cmds[3].variant.?.signal_external_workflow_execution.seq);
    try testing.expectEqualStrings("p-invalid", test_cmds[4].variant.?.set_patch_marker.patch_id);
    try expectMarkers(a, test_cmds[4].event_group_markers.items, &.{
        .{ .label = .{ .id = "outer", .label = "Outer" } },
        .{ .label = .{ .id = "p-ok", .label = "Patch OK" } },
    });
    // Preserved valid continue_as_new_event_groups after rejected continueAsNew.
    try testing.expect(test_inst.continue_as_new != null);
    try expectMarkers(a, test_inst.continue_as_new_event_groups, &.{
        .{ .label = .{ .id = "outer", .label = "Outer" } },
        .{ .label = .{ .id = "can-good", .label = "Good CAN" } },
    });
    try testing.expect(recorder.hasContaining("signalWithStartWorkflow:"));
}

const ReadOnlyLegacyVsOptions = struct {
    const BadGroups = [_]workflow.EventGroup{.{ .id = "" }};
    const kw = sa.key(.keyword, "CustomKeywordField");
    const ChildWf = workflow.Def("RoChild", struct {
        fn run(_: *workflow.Context) !void {}
    }.run);
    const CheckQuery = workflow.QueryDef("ro_check", fn ([]const u8) []const u8);
    const CheckUpdate = workflow.UpdateDef("ro_update", fn ([]const u8) []const u8);

    const State = struct {
        ctx: *workflow.Context,
        done_child: workflow.ChildWorkflowFuture(void),
        canceled_child: workflow.ChildWorkflowFuture(void),
        inflight_child: workflow.ChildWorkflowFuture(void),

        fn perform(s: *State, action: []const u8) anyerror!void {
            if (std.mem.eql(u8, action, "legacy_memo_empty")) {
                try s.ctx.upsertMemo(.{});
            } else if (std.mem.eql(u8, action, "legacy_sa_empty")) {
                try s.ctx.upsertSearchAttributes(&.{});
            } else if (std.mem.eql(u8, action, "legacy_cancel_done")) {
                s.done_child.cancel();
            } else if (std.mem.eql(u8, action, "legacy_cancel_already")) {
                s.canceled_child.cancel();
            } else if (std.mem.eql(u8, action, "legacy_memo_nonempty")) {
                try s.ctx.upsertMemo(.{ .k = "v" });
            } else if (std.mem.eql(u8, action, "legacy_sa_nonempty")) {
                try s.ctx.upsertSearchAttributes(&.{kw.set("v")});
            } else if (std.mem.eql(u8, action, "legacy_cancel_inflight")) {
                s.inflight_child.cancel();
            } else if (std.mem.eql(u8, action, "opts_memo_empty")) {
                try s.ctx.upsertMemoWithOptions(.{}, .{});
            } else if (std.mem.eql(u8, action, "opts_memo_bad")) {
                try s.ctx.upsertMemoWithOptions(.{}, .{ .event_groups = &BadGroups });
            } else if (std.mem.eql(u8, action, "opts_sa_empty")) {
                try s.ctx.upsertSearchAttributesWithOptions(&.{}, .{});
            } else if (std.mem.eql(u8, action, "opts_sa_bad")) {
                try s.ctx.upsertSearchAttributesWithOptions(&.{}, .{ .event_groups = &BadGroups });
            } else if (std.mem.eql(u8, action, "opts_cancel_done")) {
                try s.done_child.cancelWithOptions(.{});
            } else if (std.mem.eql(u8, action, "opts_cancel_done_bad")) {
                try s.done_child.cancelWithOptions(.{ .reason = "bad\xff", .event_groups = &BadGroups });
            } else if (std.mem.eql(u8, action, "opts_cancel_already")) {
                try s.canceled_child.cancelWithOptions(.{});
            } else if (std.mem.eql(u8, action, "opts_cancel_already_bad")) {
                try s.canceled_child.cancelWithOptions(.{ .event_groups = &BadGroups });
            } else if (std.mem.eql(u8, action, "opts_patch_bad")) {
                _ = try s.ctx.patchedWithOptions("ro-patch", .{ .event_groups = &BadGroups });
            } else if (std.mem.eql(u8, action, "opts_dep_patch_bad")) {
                try s.ctx.deprecatePatchWithOptions("ro-dep-patch", .{ .event_groups = &BadGroups });
            } else {
                return error.UnknownAction;
            }
        }

        fn query(s: *State, action: []const u8) anyerror![]const u8 {
            try s.perform(action);
            return "ok";
        }

        fn validate(s: *State, action: []const u8) anyerror!void {
            try s.perform(action);
        }

        fn handle(_: *State, _: []const u8) []const u8 {
            return "ok";
        }
    };

    fn run(ctx: *workflow.Context) !void {
        const done_child = ctx.executeChildWorkflow(ChildWf, .{ .id = "ro-done" }, .{});
        const canceled_child = ctx.executeChildWorkflow(ChildWf, .{ .id = "ro-canceled" }, .{});
        const inflight_child = ctx.executeChildWorkflow(ChildWf, .{ .id = "ro-inflight" }, .{});

        const st = try ctx.allocator().create(State);
        st.* = .{
            .ctx = ctx,
            .done_child = done_child,
            .canceled_child = canceled_child,
            .inflight_child = inflight_child,
        };
        try ctx.setQueryHandler(CheckQuery, st, State.query);
        try ctx.setUpdateHandlerWithValidator(CheckUpdate, st, State.handle, State.validate);

        // Wait until done_child completes, and cancel canceled_child while inflight_child stays active.
        try done_child.get();
        canceled_child.cancel();
        try inflight_child.get();
    }

    const Wf = workflow.Def("ReadOnlyLegacyVsOptions", run);
};

test "event group options: read-only legacy empty/finished no-ops succeed while WithOptions and mutating calls fail with ReadOnlyViolation" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try Instance.create(testing.allocator, ReadOnlyLegacyVsOptions.Wf.registered, .{});
    defer inst.destroy();

    // Activation 1: starts done_child (seq 1), canceled_child (seq 2), inflight_child (seq 3).
    const c1 = commandsOf(try inst.activate(&try initActivation(a, "ReadOnlyLegacyVsOptions", .{}), a));
    try testing.expectEqual(@as(usize, 3), c1.len);

    // Activation 2: complete done_child (seq 1) and mark canceled_child (seq 2) + inflight_child (seq 3) started.
    // Workflow then calls canceled_child.cancel() and waits on inflight_child.get().
    var act2: act_pb.WorkflowActivation = .{ .run_id = "run-eg-opt-1", .timestamp = .{ .seconds = 1_700_000_010 } };
    for ([_]u32{ 1, 2, 3 }) |seq| {
        try act2.jobs.append(a, .{ .variant = .{ .resolve_child_workflow_execution_start = .{
            .seq = seq,
            .status = .{ .succeeded = .{ .run_id = try a.print("ro-run-{d}", .{seq}) } },
        } } });
    }
    try act2.jobs.append(a, .{ .variant = .{ .resolve_child_workflow_execution = .{
        .seq = 1,
        .result = .{ .status = .{ .completed = .{} } },
    } } });
    const c2 = commandsOf(try inst.activate(&act2, a));
    try testing.expectEqual(@as(usize, 1), c2.len);
    try testing.expectEqual(@as(u32, 2), c2[0].variant.?.cancel_child_workflow_execution.child_workflow_seq);

    const allowed_actions = [_][]const u8{
        "legacy_memo_empty",
        "legacy_sa_empty",
        "legacy_cancel_done",
        "legacy_cancel_already",
    };
    const refused_actions = [_][]const u8{
        "legacy_memo_nonempty",
        "legacy_sa_nonempty",
        "legacy_cancel_inflight",
        "opts_memo_empty",
        "opts_memo_bad",
        "opts_sa_empty",
        "opts_sa_bad",
        "opts_cancel_done",
        "opts_cancel_done_bad",
        "opts_cancel_already",
        "opts_cancel_already_bad",
        "opts_patch_bad",
        "opts_dep_patch_bad",
    };

    // Verify allowed legacy no-op calls succeed, and mutating legacy calls plus all *WithOptions
    // calls (including empty inputs, finished children, and invalid options) fail with
    // ReadOnlyViolation, in both query handlers and update validators.
    inline for (.{ .{ allowed_actions, true }, .{ refused_actions, false } }) |group| {
        const actions, const allowed = group;
        const prefix = if (allowed) "ok" else "fail";
        for (actions, 0..) |action, i| {
            var q_job: act_pb.QueryWorkflow = .{
                .query_id = try a.print("q-{s}-{d}", .{ prefix, i }),
                .query_type = "ro_check",
            };
            q_job.arguments = try converter.toPayloads(a, .{action});
            const q_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = q_job }), a));
            try testing.expectEqual(@as(usize, 1), q_cmds.len);

            const uid = try a.print("u-{s}-{d}", .{ prefix, i });
            var u_job: act_pb.DoUpdate = .{
                .id = uid,
                .protocol_instance_id = uid,
                .name = "ro_update",
                .run_validator = true,
            };
            u_job.input = try converter.toPayloads(a, .{action});
            const u_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .do_update = u_job }), a));

            if (allowed) {
                try testing.expect(q_cmds[0].variant.?.respond_to_query.variant.? == .succeeded);
                try testing.expectEqual(@as(usize, 2), u_cmds.len);
                try testing.expect(u_cmds[0].variant.?.update_response.response.? == .accepted);
                try testing.expect(u_cmds[1].variant.?.update_response.response.? == .completed);
            } else {
                const q_failed = q_cmds[0].variant.?.respond_to_query.variant.?.failed;
                try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(q_failed).?);
                try testing.expectEqual(@as(usize, 1), u_cmds.len);
                const u_rejected = u_cmds[0].variant.?.update_response.response.?.rejected;
                try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(u_rejected).?);
            }
        }
    }
}

const UpsertMemoConversionOrder = struct {
    const BadGroups = [_]workflow.EventGroup{.{ .id = "" }};
    const CheckQuery = workflow.QueryDef("memo_conv_query", fn ([]const u8) []const u8);
    const CheckUpdate = workflow.UpdateDef("memo_conv_update", fn ([]const u8) []const u8);
    const CallsQuery = workflow.QueryDef("memo_conv_calls", fn () usize);

    const FailingMemoValue = struct {
        calls: *usize,

        pub fn toPayload(self: FailingMemoValue, _: Allocator) error{OutOfMemory}!converter.Payload {
            self.calls.* += 1;
            return error.OutOfMemory;
        }

        pub fn fromPayload(_: Allocator, _: converter.Payload) converter.DecodeError!FailingMemoValue {
            return error.InvalidPayload;
        }
    };

    const State = struct {
        ctx: *workflow.Context,
        calls: usize = 0,

        fn perform(s: *State, action: []const u8) anyerror!void {
            const failing: FailingMemoValue = .{ .calls = &s.calls };
            if (std.mem.eql(u8, action, "legacy_empty")) {
                try s.ctx.upsertMemo(.{});
            } else if (std.mem.eql(u8, action, "legacy_failing")) {
                try s.ctx.upsertMemo(.{ .k = failing });
            } else if (std.mem.eql(u8, action, "opts_failing_valid")) {
                try s.ctx.upsertMemoWithOptions(.{ .k = failing }, .{});
            } else if (std.mem.eql(u8, action, "opts_failing_bad")) {
                try s.ctx.upsertMemoWithOptions(.{ .k = failing }, .{ .event_groups = &BadGroups });
            } else {
                return error.UnknownAction;
            }
        }

        fn query(s: *State, action: []const u8) anyerror![]const u8 {
            try s.perform(action);
            return "ok";
        }

        fn validate(s: *State, action: []const u8) anyerror!void {
            try s.perform(action);
        }

        fn handle(_: *State, _: []const u8) []const u8 {
            return "ok";
        }

        fn callCount(s: *State) usize {
            return s.calls;
        }
    };

    fn run(ctx: *workflow.Context) !void {
        const st = try ctx.allocator().create(State);
        st.* = .{ .ctx = ctx };
        const failing: FailingMemoValue = .{ .calls = &st.calls };

        // Invalid event_groups must fail with error.InvalidOptions before running toPayload.
        try testing.expectError(error.InvalidOptions, ctx.upsertMemoWithOptions(.{ .k = failing }, .{ .event_groups = &BadGroups }));
        try testing.expectEqual(@as(usize, 0), st.calls);
        try testing.expectEqual(@as(usize, 0), ctx.memo().len);

        // With valid options outside read-only code, conversion runs and propagates OOM.
        try testing.expectError(error.OutOfMemory, ctx.upsertMemoWithOptions(.{ .k = failing }, .{}));
        try testing.expectEqual(@as(usize, 1), st.calls);
        try testing.expectEqual(@as(usize, 0), ctx.memo().len);
        st.calls = 0;

        try ctx.setQueryHandler(CheckQuery, st, State.query);
        try ctx.setQueryHandler(CallsQuery, st, State.callCount);
        try ctx.setUpdateHandlerWithValidator(CheckUpdate, st, State.handle, State.validate);

        try ctx.await({}, struct {
            fn never(_: void) bool {
                return false;
            }
        }.never);
    }

    const Wf = workflow.Def("UpsertMemoConversionOrder", run);
};

test "event group options: upsertMemoWithOptions checks read-only and event_groups before encoding memo values" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try Instance.create(testing.allocator, UpsertMemoConversionOrder.Wf.registered, .{});
    defer inst.destroy();

    const c1 = commandsOf(try inst.activate(&try initActivation(a, "UpsertMemoConversionOrder", .{}), a));
    try testing.expectEqual(@as(usize, 0), c1.len);

    // Legacy empty upsert remains allowed in read-only query handlers and update validators.
    {
        var q_job: act_pb.QueryWorkflow = .{ .query_id = "q-empty", .query_type = "memo_conv_query" };
        q_job.arguments = try converter.toPayloads(a, .{"legacy_empty"});
        const q_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = q_job }), a));
        try testing.expectEqual(@as(usize, 1), q_cmds.len);
        try testing.expect(q_cmds[0].variant.?.respond_to_query.variant.? == .succeeded);

        var u_job: act_pb.DoUpdate = .{
            .id = "u-empty",
            .protocol_instance_id = "u-empty",
            .name = "memo_conv_update",
            .run_validator = true,
        };
        u_job.input = try converter.toPayloads(a, .{"legacy_empty"});
        const u_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .do_update = u_job }), a));
        try testing.expectEqual(@as(usize, 2), u_cmds.len);
        try testing.expect(u_cmds[0].variant.?.update_response.response.? == .accepted);
        try testing.expect(u_cmds[1].variant.?.update_response.response.? == .completed);
    }

    // Read-only calls with a failing conversion hook must report ReadOnlyViolation without running toPayload.
    for ([_][]const u8{ "legacy_failing", "opts_failing_valid", "opts_failing_bad" }, 0..) |action, i| {
        var q_job: act_pb.QueryWorkflow = .{
            .query_id = try a.print("q-fail-{d}", .{i}),
            .query_type = "memo_conv_query",
        };
        q_job.arguments = try converter.toPayloads(a, .{action});
        const q_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = q_job }), a));
        try testing.expectEqual(@as(usize, 1), q_cmds.len);
        const q_failed = q_cmds[0].variant.?.respond_to_query.variant.?.failed;
        try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(q_failed).?);

        const uid = try a.print("u-fail-{d}", .{i});
        var u_job: act_pb.DoUpdate = .{
            .id = uid,
            .protocol_instance_id = uid,
            .name = "memo_conv_update",
            .run_validator = true,
        };
        u_job.input = try converter.toPayloads(a, .{action});
        const u_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .do_update = u_job }), a));
        try testing.expectEqual(@as(usize, 1), u_cmds.len);
        const u_rejected = u_cmds[0].variant.?.update_response.response.?.rejected;
        try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(u_rejected).?);
    }

    // Confirm toPayload never ran during any of the rejected read-only calls.
    const calls_job: act_pb.QueryWorkflow = .{ .query_id = "q-calls", .query_type = "memo_conv_calls" };
    const calls_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = calls_job }), a));
    try testing.expectEqual(@as(usize, 1), calls_cmds.len);
    const resp = calls_cmds[0].variant.?.respond_to_query.variant.?.succeeded.response.?;
    try testing.expectEqual(@as(usize, 0), try converter.fromPayload(usize, a, resp));
}

const SleepAndPatchLenient = struct {
    /// Outbound interceptor that injects an invalid EventGroup alongside a valid one into
    /// PatchInput.event_groups (cannot return an error because VTable.patched returns bool).
    const InjectBadPatchGroup = struct {
        saw_patch_calls: usize = 0,

        pub fn interceptWorkflow(self: *@This(), _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
            return .{ .outbound = interceptor.WorkflowOutbound.from(@This(), self) };
        }

        pub fn patched(self: *@This(), input: interceptor.PatchInput, next: interceptor.WorkflowOutbound.Next) bool {
            self.saw_patch_calls += 1;
            var mod = input;
            mod.event_groups = &.{
                .{ .id = "" }, // invalid: empty id -> logged & skipped
                .{ .id = "bad\xff" }, // invalid: bad UTF-8 id -> logged & skipped
                .{ .id = "ok-bad-lbl", .label = "bad\x80" }, // invalid: bad UTF-8 label -> logged & skipped
                .{ .id = "outer", .label = "Intercepted Patch" }, // valid: overrides outer in place
                .{ .id = "ic-patch", .label = "From IC" }, // valid: appended
            };
            return next.patched(mod);
        }
    };

    fn run(ctx: *workflow.Context) !void {
        var scope = try ctx.enterEventGroup(.{ .id = "outer", .label = "Outer" });
        defer scope.exit();

        // Invalid patchedWithOptions must reject BEFORE invoking the outbound interceptor!
        try testing.expectError(error.InvalidOptions, ctx.patchedWithOptions("never-called", .{
            .event_groups = &.{.{ .id = "" }},
        }));

        // Valid call: interceptor injects invalid + valid groups -> invalid logged & skipped, valid merged!
        try testing.expect(try ctx.patchedWithOptions("real-patch", .{}));

        // ctx.sleep with invalid + valid direct groups -> invalid logged & skipped, valid merged!
        try ctx.sleep(.fromSeconds(5), .{
            .summary = "lenient timer",
            .event_groups = &.{
                .{ .id = "" },
                .{ .id = "bad\xff" },
                .{ .id = "bad-lbl", .label = "\xfe" },
                .{ .id = "outer", .label = "Timer Override" },
                .{ .id = "timer-valid", .label = "Timer OK" },
            },
        });
    }
    const Wf = workflow.Def("SleepAndPatchLenient", run);
};

test "event group options: lenient skip logs and drops invalid groups on sleep and interceptor-modified PatchInput" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();
    var ic: SleepAndPatchLenient.InjectBadPatchGroup = .{};
    const workers = [_]interceptor.Worker{.from(SleepAndPatchLenient.InjectBadPatchGroup, &ic)};

    const inst = try Instance.create(testing.allocator, SleepAndPatchLenient.Wf.registered, .{
        .logger = recorder.sink(),
        .interceptors = &workers,
    });
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "SleepAndPatchLenient", .{}), a));
    // Interceptor was called ONCE (for "real-patch"), NOT for the invalid "never-called"!
    try testing.expectEqual(@as(usize, 1), ic.saw_patch_calls);
    try testing.expectEqual(@as(usize, 2), cmds.len);

    // Command 0: SetPatchMarker with valid merged markers (invalid skipped).
    try testing.expectEqualStrings("real-patch", cmds[0].variant.?.set_patch_marker.patch_id);
    try expectMarkers(a, cmds[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "outer", .label = "Intercepted Patch" } },
        .{ .label = .{ .id = "ic-patch", .label = "From IC" } },
    });

    // Command 1: StartTimer with valid merged markers (invalid skipped).
    try testing.expect(cmds[1].variant.? == .start_timer);
    try expectMarkers(a, cmds[1].event_group_markers.items, &.{
        .{ .label = .{ .id = "outer", .label = "Timer Override" } },
        .{ .label = .{ .id = "timer-valid", .label = "Timer OK" } },
    });

    try testing.expect(recorder.hasContaining("patched: EventGroup.id is empty; skipping"));
    try testing.expect(recorder.hasContaining("sleep: EventGroup.id is empty; skipping"));
    // 1 from rejected patchedWithOptions + 3 from patched interceptor + 3 from sleep (no duplicates).
    try testing.expectEqual(@as(usize, 7), recorder.messages.items.len);
}

test "event group options: zero, negative, and pre-canceled sleep warn about invalid direct groups without starting a timer" {
    const Wf = workflow.Def("ShortCircuitSleep", struct {
        fn run(ctx: *workflow.Context) !void {
            try ctx.sleep(.fromMilliseconds(0), .{ .event_groups = &.{.{ .id = "" }} });
            try ctx.sleep(.fromMilliseconds(-5), .{ .event_groups = &.{.{ .id = "bad\xff" }} });

            var task = ctx.io().async(canceledSleep, .{ctx});
            task.cancel(ctx.io()) catch {};
        }
        fn canceledSleep(ctx: *workflow.Context) !void {
            // Already canceled: sleep returns error.Canceled before hostStartTimer, yet still warns.
            try testing.expectError(error.Canceled, ctx.sleep(.fromSeconds(5), .{
                .event_groups = &.{.{ .id = "bad-lbl", .label = "\xfe" }},
            }));
        }
    }.run);
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();
    const inst = try Instance.create(testing.allocator, Wf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "ShortCircuitSleep", .{}), a));
    try testing.expectEqual(@as(usize, 1), cmds.len);
    try testing.expect(cmds[0].variant.? == .complete_workflow_execution);
    try testing.expect(recorder.hasContaining("sleep: EventGroup.id is empty; skipping"));
    try testing.expect(recorder.hasContaining("sleep: EventGroup.id is not valid UTF-8; skipping"));
    try testing.expect(recorder.hasContaining("sleep: EventGroup.label is not valid UTF-8; skipping"));
    try testing.expectEqual(@as(usize, 3), recorder.messages.items.len);
}

test "event group options: cached patch call still warns when interceptor injects invalid PatchInput.event_groups" {
    const InjectOnSecond = struct {
        calls: usize = 0,
        pub fn interceptWorkflow(self: *@This(), _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
            return .{ .outbound = interceptor.WorkflowOutbound.from(@This(), self) };
        }
        pub fn patched(self: *@This(), input: interceptor.PatchInput, next: interceptor.WorkflowOutbound.Next) bool {
            self.calls += 1;
            var mod = input;
            if (self.calls == 2) mod.event_groups = &.{.{ .id = "" }};
            return next.patched(mod);
        }
    };
    const Wf = workflow.Def("CachedPatchWarn", struct {
        fn run(ctx: *workflow.Context) !void {
            try testing.expect(ctx.patched("cached-p"));
            try testing.expect(ctx.patched("cached-p"));
        }
    }.run);
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();
    var ic: InjectOnSecond = .{};
    const workers = [_]interceptor.Worker{.from(InjectOnSecond, &ic)};
    const inst = try Instance.create(testing.allocator, Wf.registered, .{
        .logger = recorder.sink(),
        .interceptors = &workers,
    });
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "CachedPatchWarn", .{}), a);
    try testing.expectEqual(@as(usize, 2), ic.calls);
    try testing.expect(recorder.hasContaining("patched: EventGroup.id is empty; skipping"));
    try testing.expectEqual(@as(usize, 1), recorder.messages.items.len);
}

// ---------------------------------------------------------------- 3. Outbound interceptor tests across all 9 outbound methods

const OutboundInterceptorCases = struct {
    const Sig = workflow.SignalDef("ic_sig", fn ([]const u8) void);
    const ChildWf = workflow.Def("IcChild", struct {
        fn run(_: *workflow.Context) !void {}
    }.run);

    const Enricher = struct {
        ctx: *workflow.Context = undefined,
        seen: Seen = .{},

        const Seen = struct {
            activity: usize = 0,
            local_activity: usize = 0,
            child: usize = 0,
            nexus: usize = 0,
            signal_with_start: usize = 0,
            signal_external: usize = 0,
            cancel_external: usize = 0,
            continue_as_new: usize = 0,
            patched: usize = 0,
        };

        pub fn interceptWorkflow(self: *@This(), ctx: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
            self.ctx = ctx;
            return .{ .outbound = interceptor.WorkflowOutbound.from(@This(), self) };
        }

        fn appendGroup(self: *@This(), existing: []const workflow.EventGroup, added: workflow.EventGroup) []const workflow.EventGroup {
            const out = self.ctx.allocator().alloc(workflow.EventGroup, existing.len + 1) catch return existing;
            @memcpy(out[0..existing.len], existing);
            out[existing.len] = added;
            return out;
        }

        pub fn executeActivity(self: *@This(), input: interceptor.ActivityInput, next: interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(converter.Payload) {
            self.seen.activity += 1;
            var scope = self.ctx.enterEventGroup(.{ .id = "ic-scope", .label = "IC Scope" }) catch unreachable;
            defer scope.exit();
            var mod = input;
            mod.options.event_groups = self.appendGroup(input.options.event_groups, .{ .id = "ic-act", .label = "IC Act" });
            return next.executeActivity(mod);
        }

        pub fn executeLocalActivity(self: *@This(), input: interceptor.LocalActivityInput, next: interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(converter.Payload) {
            self.seen.local_activity += 1;
            var mod = input;
            mod.options.event_groups = self.appendGroup(input.options.event_groups, .{ .id = "ic-la", .label = "IC LA" });
            return next.executeLocalActivity(mod);
        }

        pub fn executeChildWorkflow(self: *@This(), input: interceptor.ChildWorkflowInput, next: interceptor.WorkflowOutbound.Next) workflow.ChildWorkflowFuture(converter.Payload) {
            self.seen.child += 1;
            var mod = input;
            mod.options.event_groups = self.appendGroup(input.options.event_groups, .{ .id = "ic-child", .label = "IC Child" });
            return next.executeChildWorkflow(mod);
        }

        pub fn executeNexusOperation(self: *@This(), input: interceptor.NexusOperationInput, next: interceptor.WorkflowOutbound.Next) workflow.NexusOperationFuture(converter.Payload) {
            self.seen.nexus += 1;
            var mod = input;
            mod.options.event_groups = self.appendGroup(input.options.event_groups, .{ .id = "ic-nexus", .label = "IC Nexus" });
            return next.executeNexusOperation(mod);
        }

        pub fn signalWithStartWorkflow(self: *@This(), input: interceptor.SignalWithStartInput, next: interceptor.WorkflowOutbound.Next) workflow.SignalWithStartFuture {
            self.seen.signal_with_start += 1;
            var mod = input;
            mod.options.event_groups = self.appendGroup(input.options.event_groups, .{ .id = "ic-sws", .label = "IC SWS" });
            return next.signalWithStartWorkflow(mod);
        }

        pub fn signalExternalWorkflow(self: *@This(), input: interceptor.SignalExternalInput, next: interceptor.WorkflowOutbound.Next) workflow.SignalExternalFuture {
            self.seen.signal_external += 1;
            var mod = input;
            mod.event_groups = self.appendGroup(input.event_groups, .{ .id = "ic-sig", .label = "IC Sig" });
            return next.signalExternalWorkflow(mod);
        }

        pub fn cancelExternalWorkflow(self: *@This(), input: interceptor.CancelExternalInput, next: interceptor.WorkflowOutbound.Next) workflow.CancelExternalFuture {
            self.seen.cancel_external += 1;
            var mod = input;
            mod.event_groups = self.appendGroup(input.event_groups, .{ .id = "ic-cancel", .label = "IC Cancel" });
            return next.cancelExternalWorkflow(mod);
        }

        pub fn continueAsNew(self: *@This(), input: interceptor.ContinueAsNewInput, next: interceptor.WorkflowOutbound.Next) interceptor.WorkflowOutbound.ContinueAsNewError!void {
            self.seen.continue_as_new += 1;
            var mod = input;
            mod.options.event_groups = self.appendGroup(input.options.event_groups, .{ .id = "ic-can", .label = "IC CAN" });
            return next.continueAsNew(mod);
        }

        pub fn patched(self: *@This(), input: interceptor.PatchInput, next: interceptor.WorkflowOutbound.Next) bool {
            self.seen.patched += 1;
            var mod = input;
            mod.event_groups = self.appendGroup(input.event_groups, .{ .id = "ic-patch", .label = "IC Patch" });
            return next.patched(mod);
        }
    };

    fn run(ctx: *workflow.Context) !void {
        var scope = try ctx.enterEventGroup(.{ .id = "wf-base", .label = "Base" });
        defer scope.exit();

        _ = ctx.executeActivityByName(void, "A", .{
            .start_to_close_timeout = .fromSeconds(5),
            .event_groups = &.{.{ .id = "dir-act", .label = "Dir Act" }},
        }, .{});
        _ = ctx.executeLocalActivityByName(void, "LA", .{
            .start_to_close_timeout = .fromSeconds(5),
            .event_groups = &.{.{ .id = "dir-la", .label = "Dir LA" }},
        }, .{});
        _ = ctx.executeChildWorkflow(ChildWf, .{
            .id = "ic-child-1",
            .event_groups = &.{.{ .id = "dir-child", .label = "Dir Child" }},
        }, .{});
        _ = ctx.executeNexusOperationByName(void, "svc", "op", .{
            .endpoint = "ep",
            .event_groups = &.{.{ .id = "dir-nexus", .label = "Dir Nexus" }},
        }, {});
        _ = ctx.signalWithStartWorkflowByName("Target", .{
            .id = "sws-target",
            .event_groups = &.{.{ .id = "dir-sws", .label = "Dir SWS" }},
        }, .{}, "sig", .{"v"});
        _ = ctx.signalExternalWorkflowWithOptions(Sig, "ext-wf", "", .{
            .event_groups = &.{.{ .id = "dir-sig", .label = "Dir Sig" }},
        }, .{"hello"});
        _ = ctx.cancelExternalWorkflowWithOptions("ext-wf", "", .{
            .reason = "bye",
            .event_groups = &.{.{ .id = "dir-cancel", .label = "Dir Cancel" }},
        });
        _ = try ctx.patchedWithOptions("ic-p1", .{
            .event_groups = &.{.{ .id = "dir-patch", .label = "Dir Patch" }},
        });
        return ctx.continueAsNew(Wf, .{
            .event_groups = &.{.{ .id = "dir-can", .label = "Dir CAN" }},
        }, .{});
    }
    const Wf = workflow.Def("OutboundInterceptorCases", run);
};

test "event group options: WorkflowOutbound interceptors read, modify, and scope-wrap event_groups on all commands" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var ic: OutboundInterceptorCases.Enricher = .{};
    const workers = [_]interceptor.Worker{.from(OutboundInterceptorCases.Enricher, &ic)};
    const inst = try Instance.create(testing.allocator, OutboundInterceptorCases.Wf.registered, .{ .interceptors = &workers });
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "OutboundInterceptorCases", .{}), a));
    try testing.expectEqual(@as(usize, 9), cmds.len);
    try testing.expectEqual(@as(usize, 1), ic.seen.activity);
    try testing.expectEqual(@as(usize, 1), ic.seen.local_activity);
    try testing.expectEqual(@as(usize, 1), ic.seen.child);
    try testing.expectEqual(@as(usize, 1), ic.seen.nexus);
    try testing.expectEqual(@as(usize, 1), ic.seen.signal_with_start);
    try testing.expectEqual(@as(usize, 1), ic.seen.signal_external);
    try testing.expectEqual(@as(usize, 1), ic.seen.cancel_external);
    try testing.expectEqual(@as(usize, 1), ic.seen.patched);
    try testing.expectEqual(@as(usize, 1), ic.seen.continue_as_new);

    // 0: Activity (also wrapped in enterEventGroup inside interceptor!)
    try expectMarkers(a, cmds[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "ic-scope", .label = "IC Scope" } },
        .{ .label = .{ .id = "dir-act", .label = "Dir Act" } },
        .{ .label = .{ .id = "ic-act", .label = "IC Act" } },
    });
    // 1: Local activity
    try expectMarkers(a, cmds[1].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-la", .label = "Dir LA" } },
        .{ .label = .{ .id = "ic-la", .label = "IC LA" } },
    });
    // 2: Child workflow
    try expectMarkers(a, cmds[2].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-child", .label = "Dir Child" } },
        .{ .label = .{ .id = "ic-child", .label = "IC Child" } },
    });
    // 3: Nexus operation
    try expectMarkers(a, cmds[3].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-nexus", .label = "Dir Nexus" } },
        .{ .label = .{ .id = "ic-nexus", .label = "IC Nexus" } },
    });
    // 4: SignalWithStart (ScheduleNexusOperation on __temporal_system)
    try expectMarkers(a, cmds[4].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-sws", .label = "Dir SWS" } },
        .{ .label = .{ .id = "ic-sws", .label = "IC SWS" } },
    });
    // 5: SignalExternal
    try expectMarkers(a, cmds[5].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-sig", .label = "Dir Sig" } },
        .{ .label = .{ .id = "ic-sig", .label = "IC Sig" } },
    });
    // 6: CancelExternal
    try expectMarkers(a, cmds[6].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-cancel", .label = "Dir Cancel" } },
        .{ .label = .{ .id = "ic-cancel", .label = "IC Cancel" } },
    });
    // 7: SetPatchMarker
    try expectMarkers(a, cmds[7].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-patch", .label = "Dir Patch" } },
        .{ .label = .{ .id = "ic-patch", .label = "IC Patch" } },
    });
    // 8: ContinueAsNew (captured before defer scope.exit())
    try expectMarkers(a, cmds[8].event_group_markers.items, &.{
        .{ .label = .{ .id = "wf-base", .label = "Base" } },
        .{ .label = .{ .id = "dir-can", .label = "Dir CAN" } },
        .{ .label = .{ .id = "ic-can", .label = "IC CAN" } },
    });
}

// ---------------------------------------------------------------- 4. Dev-server E2E history persistence

const E2E = struct {
    const kw = sa.key(.keyword, "CustomKeywordField");
    const Ping = workflow.SignalDef("eg_ping", fn ([]const u8) void);
    const TriggerUpdate = workflow.UpdateDef("eg_trigger_update", fn ([]const u8) []const u8);
    const Release = workflow.SignalDef("eg_release", fn () void);

    const EchoAct = activity.Def("eg_e2e_echo", struct {
        fn call(ctx: *activity.Context, text: []const u8) ![]const u8 {
            return ctx.allocator().dupe(u8, text);
        }
    }.call);

    /// Fails on attempt 1 so local activity triggers a durable backoff timer, succeeds on attempt 2.
    const FlakyLocal = activity.Def("eg_e2e_flaky_local", struct {
        fn call(ctx: *activity.Context, label: []const u8) ![]const u8 {
            if (ctx.info().attempt == 1) return error.TryAgain;
            return ctx.allocator().print("{s}@{d}", .{ label, ctx.info().attempt });
        }
    }.call);

    const NexusEchoOp = nexus.OperationDef("eg-echo", []const u8, []const u8);
    const NexusSvc = nexus.ServiceDef("eg-e2e-service", .{NexusEchoOp});
    const NexusHandler = nexus.ServiceHandler(NexusSvc, .{
        nexus.OperationHandler(NexusEchoOp, struct {
            fn handle(ctx: *nexus.Context, input: []const u8) ![]const u8 {
                return ctx.allocator().print("nx:{s}", .{input});
            }
        }.handle),
    });

    /// Target workflow for child/external signal/cancel & signal-with-start.
    const TargetWf = workflow.Def("eg_e2e_target", struct {
        const S = struct {
            got_signals: usize = 0,
            released: bool = false,
            fn onPing(s: *S, _: []const u8) void {
                s.got_signals += 1;
            }
            fn onRelease(s: *S) void {
                s.released = true;
            }
            fn ready(s: *S) bool {
                return s.released;
            }
        };
        fn run(ctx: *workflow.Context) !u32 {
            const s = try ctx.allocator().create(S);
            s.* = .{};
            try ctx.setSignalHandler(Ping, s, S.onPing);
            try ctx.setSignalHandlerByName("eg_ping_dyn", struct { []const u8 }, s, S.onPing);
            try ctx.setSignalHandler(Release, s, S.onRelease);
            ctx.await(s, S.ready) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => return err,
            };
            return @intCast(s.got_signals);
        }
    }.run);

    const MainState = struct {
        ctx: *workflow.Context = undefined,
        signal_done: bool = false,
        update_done: bool = false,

        pub const signals = .{ .onPing = Ping };
        pub const updates = .{ .onUpdate = TriggerUpdate };

        pub fn init(s: *MainState, ctx: *workflow.Context, _: []const u8, _: []const u8, _: []const u8, _: u32) void {
            s.ctx = ctx;
        }

        pub fn onPing(s: *MainState, tag: []const u8) anyerror!void {
            // Isolated from main workflow's explicit scope; carries InboundEvent + handler's own scope.
            var sig_scope = try s.ctx.enterEventGroup(.{ .id = "sig-handler", .label = "Signal Handler" });
            defer sig_scope.exit();
            _ = try s.ctx.executeActivity(EchoAct, .{
                .activity_id = "from-signal",
                .start_to_close_timeout = .fromSeconds(10),
                .event_groups = &.{.{ .id = "sig-direct", .label = "Sig Direct" }},
            }, .{tag}).get();
            s.signal_done = true;
        }

        pub fn onUpdate(s: *MainState, tag: []const u8) anyerror![]const u8 {
            // Isolated from main workflow's explicit scope; carries InboundUpdate + handler's own scope.
            var upd_scope = try s.ctx.enterEventGroup(.{ .id = "upd-handler", .label = "Update Handler" });
            defer upd_scope.exit();
            const res = try s.ctx.executeActivity(EchoAct, .{
                .activity_id = "from-update",
                .start_to_close_timeout = .fromSeconds(10),
                .event_groups = &.{.{ .id = "upd-direct", .label = "Upd Direct" }},
            }, .{tag}).get();
            s.update_done = true;
            return res;
        }

        fn handlersDone(s: *MainState) bool {
            return s.signal_done and s.update_done;
        }

        fn asyncAct(ctx: *workflow.Context) anyerror![]const u8 {
            return ctx.executeActivity(EchoAct, .{
                .activity_id = "async-child-act",
                .start_to_close_timeout = .fromSeconds(10),
                .event_groups = &.{
                    .{ .id = "outer", .label = "Async Override" },
                    .{ .id = "async-direct", .label = "Async Direct" },
                },
            }, .{"async"}).get();
        }

        fn groupAct(ctx: *workflow.Context, ok: *bool) void {
            const res = ctx.executeActivity(EchoAct, .{
                .activity_id = "group-child-act",
                .start_to_close_timeout = .fromSeconds(10),
                .event_groups = &.{.{ .id = "group-direct", .label = "Group Direct" }},
            }, .{"group"}).get() catch |err| {
                ctx.logger().err("groupAct failed", .{ .err = err });
                return;
            };
            ok.* = std.mem.eql(u8, res, "group");
        }

        pub fn run(
            s: *MainState,
            ctx: *workflow.Context,
            ext_target_id: []const u8,
            sws_target_id: []const u8,
            nexus_endpoint: []const u8,
            round: u32,
        ) anyerror![]const u8 {
            if (round > 0) return "continued-done";

            var outer = try ctx.enterEventGroup(.{ .id = "outer", .label = "Outer Scope" });
            defer outer.exit();

            // 1. Direct + nested override + spawned coroutines (io.async & std.Io.Group).
            {
                var nested = try ctx.enterEventGroups(&.{
                    .{ .id = "nested", .label = "Nested Scope" },
                    .{ .id = "outer", .label = "Outer Nested" },
                });
                defer nested.exit();

                var fut = ctx.io().async(asyncAct, .{ctx});
                _ = try fut.await(ctx.io());

                var group_ok = false;
                var grp: std.Io.Group = .init;
                grp.async(ctx.io(), groupAct, .{ ctx, &group_ok });
                try grp.await(ctx.io());
                try testing.expect(group_ok);
            }

            // 2. Local activity with durable retry backoff (backoff timer + local activity marker).
            const la_res = try ctx.executeLocalActivity(FlakyLocal, .{
                .activity_id = "la-backoff",
                .start_to_close_timeout = .fromSeconds(10),
                .local_retry_threshold = .fromMilliseconds(1),
                .retry_policy = .{ .initial_interval = .fromMilliseconds(15), .maximum_attempts = 2 },
                .event_groups = &.{.{ .id = "la-direct", .label = "Local Activity" }},
            }, .{"flaky"}).get();
            try testing.expectEqualStrings("flaky@2", la_res);

            // 3. Durable timer via ctx.sleep with SleepOptions.event_groups.
            try ctx.sleep(.fromMilliseconds(10), .{
                .summary = "eg-timer",
                .event_groups = &.{.{ .id = "timer-direct", .label = "Timer Direct" }},
            });

            // 4. Child workflows:
            //    4a. child_sig: start + signalWithOptions + signalByNameWithOptions + try_cancel cancelWithOptions (direct override)
            //    4b. child_wcr: start + wait_cancellation_requested cancelWithOptions (empty -> inherits start, NOT cancel-time scope)
            const child_sig_id = try ctx.allocator().print("{s}-child-sig", .{ctx.info().workflow_id});
            const child_sig = ctx.executeChildWorkflow(TargetWf, .{
                .id = child_sig_id,
                .cancellation_type = .try_cancel,
                .event_groups = &.{.{ .id = "child-start", .label = "Child Start" }},
            }, .{});
            _ = try child_sig.started();
            try (try child_sig.signalWithOptions(Ping, .{
                .event_groups = &.{.{ .id = "child-sig-typed", .label = "Child Sig Typed" }},
            }, .{"p1"})).get();
            try (try child_sig.signalByNameWithOptions("eg_ping_dyn", .{
                .event_groups = &.{.{ .id = "child-sig-dyn", .label = "Child Sig Dyn" }},
            }, .{"p2"})).get();

            const child_wcr_id = try ctx.allocator().print("{s}-child-wcr", .{ctx.info().workflow_id});
            const child_wcr = ctx.executeChildWorkflow(TargetWf, .{
                .id = child_wcr_id,
                .cancellation_type = .wait_cancellation_requested,
                .event_groups = &.{.{ .id = "wcr-start", .label = "WCR Start" }},
            }, .{});
            _ = try child_wcr.started();

            // Cancel both children inside a different scope to prove cancelWithOptions uses
            // start_event_groups (+ direct), NEVER the ambient cancel-time scope!
            {
                var cancel_time = try ctx.enterEventGroup(.{ .id = "cancel-ambient-ignored", .label = "Ignored" });
                defer cancel_time.exit();
                try child_sig.cancelWithOptions(.{
                    .reason = "done with child_sig",
                    .event_groups = &.{.{ .id = "child-cancel-direct", .label = "Child Cancel Direct" }},
                });
                try child_wcr.cancelWithOptions(.{});
                try testing.expectError(error.ChildWorkflowFailed, child_sig.get());
                try testing.expectError(error.ChildWorkflowFailed, child_wcr.get());
            }

            // 5. External workflow signals (typed + byName) & external cancellation.
            try ctx.signalExternalWorkflowWithOptions(Ping, ext_target_id, "", .{
                .event_groups = &.{.{ .id = "ext-sig-typed", .label = "Ext Sig Typed" }},
            }, .{"e1"}).get();
            try ctx.signalExternalWorkflowByNameWithOptions("eg_ping_dyn", ext_target_id, "", .{
                .event_groups = &.{.{ .id = "ext-sig-dyn", .label = "Ext Sig Dyn" }},
            }, .{"e2"}).get();
            try ctx.cancelExternalWorkflowWithOptions(ext_target_id, "", .{
                .reason = "cancel external target",
                .event_groups = &.{.{ .id = "ext-cancel", .label = "Ext Cancel" }},
            }).get();

            // 6. Upsert memo & search attributes with options.
            try ctx.upsertMemoWithOptions(.{ .stage = "middle" }, .{
                .event_groups = &.{.{ .id = "memo-direct", .label = "Memo Direct" }},
            });
            try ctx.upsertSearchAttributesWithOptions(&.{kw.set("tagged")}, .{
                .event_groups = &.{.{ .id = "sa-direct", .label = "SA Direct" }},
            });

            // 7. patchedWithOptions & deprecatePatchWithOptions (checks MarkerRecorded + TemporalChangeVersion upsert!).
            try testing.expect(try ctx.patchedWithOptions("eg-patch-1", .{
                .event_groups = &.{.{ .id = "patch-direct", .label = "Patch Direct" }},
            }));
            try ctx.deprecatePatchWithOptions("eg-patch-2", .{
                .event_groups = &.{.{ .id = "dep-patch-direct", .label = "Dep Patch Direct" }},
            });

            // 8. Nexus operation & signalWithStartWorkflow.
            const nx_out = try ctx.executeNexusOperation(NexusSvc, NexusEchoOp, .{
                .endpoint = nexus_endpoint,
                .schedule_to_close_timeout = .fromSeconds(15),
                .event_groups = &.{.{ .id = "nexus-direct", .label = "Nexus Direct" }},
            }, "hi-nexus").get();
            try testing.expectEqualStrings("nx:hi-nexus", nx_out);

            const sws_res = try ctx.signalWithStartWorkflow(TargetWf, .{
                .id = sws_target_id,
                .id_conflict_policy = .use_existing,
                .event_groups = &.{.{ .id = "sws-direct", .label = "SWS Direct" }},
            }, .{}, Release, .{}).get();
            try testing.expectEqualStrings(sws_target_id, sws_res.workflow_id);

            // 9. Wait for inbound signal and update handlers to complete.
            try ctx.await(s, handlersDone);
            try ctx.await(ctx, workflow.Context.allHandlersFinished);

            // 10. Continue-as-new inside `defer outer.exit()`!
            return ctx.continueAsNew(MainWf, .{
                .event_groups = &.{.{ .id = "can-direct", .label = "CAN Direct" }},
            }, .{ ext_target_id, sws_target_id, nexus_endpoint, round + 1 });
        }
    };
    const MainWf = workflow.Def("eg_e2e_main", MainState);
};

test "event group options: dev-server E2E persists markers on all command history events and inbound handlers" {
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &signal_with_start_args },
    });
    defer env.deinit();

    try env.registerWorkflow(E2E.MainWf);
    try env.registerWorkflow(E2E.TargetWf);
    try env.registerActivity(E2E.EchoAct);
    try env.registerActivity(E2E.FlakyLocal);
    try env.registerNexusService(E2E.NexusHandler);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const endpoint = try a.print("eg-ep-{d}", .{std.Io.Clock.awake.now(testing.io).nanoseconds});
    try env.createNexusEndpoint(endpoint, .{});

    var ext_target = try env.startWorkflow(E2E.TargetWf, .{}, .{});
    defer ext_target.deinit();

    const sws_id = try a.print("eg-sws-{s}", .{ext_target.id});
    var run = try env.startWorkflow(E2E.MainWf, .{}, .{ ext_target.id, sws_id, endpoint, 0 });
    defer run.deinit();
    const first_run_id = try a.dupe(u8, run.run_id);

    // Deliver inbound signal and inbound update so their handlers execute concurrently.
    try env.client.signalWorkflow(E2E.Ping, run.id, first_run_id, .{"from-client-sig"});
    const upd_id = "eg-update-id-42";
    var upd_handle = try env.client.updateWorkflow(E2E.TriggerUpdate, run.id, first_run_id, .{"from-client-upd"}, .{ .update_id = upd_id });
    defer upd_handle.deinit();
    const upd_res = try upd_handle.get(a);
    try testing.expectEqualStrings("from-client-upd", upd_res);

    // Follow continue-as-new to final completion.
    try testing.expectEqualStrings("continued-done", try env.getResult(E2E.MainWf, &run, a, null));
    try testing.expectError(error.WorkflowCanceled, env.getResult(E2E.TargetWf, &ext_target, a, null));

    // Fetch first run's full history via BOTH fetchHistory and historyIterator.
    const history = try env.client.fetchHistory(a, run.id, first_run_id);
    var it = try env.client.historyIterator(run.id, first_run_id, .{ .page_size = 5 });
    defer it.deinit();
    var iter_count: usize = 0;
    while (try it.next(a)) |ev| : (iter_count += 1) {
        try testing.expectEqual(history.events.items[iter_count].event_id, ev.event_id);
        try testing.expectEqual(history.events.items[iter_count].event_group_markers.items.len, ev.event_group_markers.items.len);
    }
    try testing.expectEqual(history.events.items.len, iter_count);

    // Find the WorkflowExecutionSignaled event_id so we can verify InboundEvent references it.
    var signaled_event_id: ?i64 = null;
    for (history.events.items) |ev| {
        if (ev.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) {
            signaled_event_id = ev.event_id;
            break;
        }
    }
    try testing.expect(signaled_event_id != null);

    var saw = struct {
        async_act: bool = false,
        group_act: bool = false,
        from_signal_act: bool = false,
        from_update_act: bool = false,
        la_backoff_timer: bool = false,
        la_marker: bool = false,
        sleep_timer: bool = false,
        child_sig_start: bool = false,
        child_wcr_start: bool = false,
        child_sig_typed: bool = false,
        child_sig_dyn: bool = false,
        child_sig_cancel: bool = false,
        child_wcr_cancel: bool = false,
        ext_sig_typed: bool = false,
        ext_sig_dyn: bool = false,
        ext_cancel: bool = false,
        memo: bool = false,
        sa_custom: bool = false,
        patch_1_marker: bool = false,
        patch_1_tcv: bool = false,
        patch_2_marker: bool = false,
        patch_2_tcv: bool = false,
        nexus_op: bool = false,
        sws_op: bool = false,
        continued: bool = false,
    }{};

    const child_sig_id = try a.print("{s}-child-sig", .{run.id});
    const child_wcr_id = try a.print("{s}-child-wcr", .{run.id});

    for (history.events.items) |ev| {
        const markers = ev.event_group_markers.items;
        switch (ev.event_type) {
            .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED => {
                const act_id = ev.attributes.?.activity_task_scheduled_event_attributes.activity_id;
                if (std.mem.eql(u8, act_id, "async-child-act")) {
                    saw.async_act = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Async Override" } },
                        .{ .label = .{ .id = "nested", .label = "Nested Scope" } },
                        .{ .label = .{ .id = "async-direct", .label = "Async Direct" } },
                    });
                } else if (std.mem.eql(u8, act_id, "group-child-act")) {
                    saw.group_act = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Nested" } },
                        .{ .label = .{ .id = "nested", .label = "Nested Scope" } },
                        .{ .label = .{ .id = "group-direct", .label = "Group Direct" } },
                    });
                } else if (std.mem.eql(u8, act_id, "from-signal")) {
                    saw.from_signal_act = true;
                    try expectMarkers(a, markers, &.{
                        .{ .inbound_event = signaled_event_id.? },
                        .{ .label = .{ .id = "sig-handler", .label = "Signal Handler" } },
                        .{ .label = .{ .id = "sig-direct", .label = "Sig Direct" } },
                    });
                } else if (std.mem.eql(u8, act_id, "from-update")) {
                    saw.from_update_act = true;
                    try expectMarkers(a, markers, &.{
                        .{ .inbound_update = upd_id },
                        .{ .label = .{ .id = "upd-handler", .label = "Update Handler" } },
                        .{ .label = .{ .id = "upd-direct", .label = "Upd Direct" } },
                    });
                }
            },
            .EVENT_TYPE_TIMER_STARTED => {
                const has_summary = ev.user_metadata != null and ev.user_metadata.?.summary != null;
                if (has_summary) {
                    saw.sleep_timer = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "timer-direct", .label = "Timer Direct" } },
                    });
                } else {
                    saw.la_backoff_timer = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "la-direct", .label = "Local Activity" } },
                    });
                }
            },
            .EVENT_TYPE_MARKER_RECORDED => {
                const attr = ev.attributes.?.marker_recorded_event_attributes;
                if (std.mem.eql(u8, attr.marker_name, "core_local_activity")) {
                    saw.la_marker = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "la-direct", .label = "Local Activity" } },
                    });
                } else if (std.mem.eql(u8, attr.marker_name, "core_patch")) {
                    const PatchData = struct { id: []const u8, deprecated: bool };
                    for (attr.details.items) |entry| {
                        if (!std.mem.eql(u8, entry.key, "patch-data")) continue;
                        const data = try converter.fromPayload(PatchData, a, entry.value.?.payloads.items[0]);
                        if (std.mem.eql(u8, data.id, "eg-patch-1")) {
                            saw.patch_1_marker = true;
                            try testing.expect(!data.deprecated);
                            try expectMarkers(a, markers, &.{
                                .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                                .{ .label = .{ .id = "patch-direct", .label = "Patch Direct" } },
                            });
                        } else if (std.mem.eql(u8, data.id, "eg-patch-2")) {
                            saw.patch_2_marker = true;
                            try testing.expect(data.deprecated);
                            try expectMarkers(a, markers, &.{
                                .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                                .{ .label = .{ .id = "dep-patch-direct", .label = "Dep Patch Direct" } },
                            });
                        }
                    }
                }
            },
            .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED => {
                const wid = ev.attributes.?.start_child_workflow_execution_initiated_event_attributes.workflow_id;
                if (std.mem.eql(u8, wid, child_sig_id)) {
                    saw.child_sig_start = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "child-start", .label = "Child Start" } },
                    });
                } else if (std.mem.eql(u8, wid, child_wcr_id)) {
                    saw.child_wcr_start = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "wcr-start", .label = "WCR Start" } },
                    });
                }
            },
            .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED => {
                const attr = ev.attributes.?.signal_external_workflow_execution_initiated_event_attributes;
                const wid = attr.workflow_execution.?.workflow_id;
                if (std.mem.eql(u8, wid, child_sig_id) and std.mem.eql(u8, attr.signal_name, "eg_ping")) {
                    saw.child_sig_typed = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "child-sig-typed", .label = "Child Sig Typed" } },
                    });
                } else if (std.mem.eql(u8, wid, child_sig_id) and std.mem.eql(u8, attr.signal_name, "eg_ping_dyn")) {
                    saw.child_sig_dyn = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "child-sig-dyn", .label = "Child Sig Dyn" } },
                    });
                } else if (std.mem.eql(u8, wid, ext_target.id) and std.mem.eql(u8, attr.signal_name, "eg_ping")) {
                    saw.ext_sig_typed = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "ext-sig-typed", .label = "Ext Sig Typed" } },
                    });
                } else if (std.mem.eql(u8, wid, ext_target.id) and std.mem.eql(u8, attr.signal_name, "eg_ping_dyn")) {
                    saw.ext_sig_dyn = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "ext-sig-dyn", .label = "Ext Sig Dyn" } },
                    });
                }
            },
            .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED => {
                const wid = ev.attributes.?.request_cancel_external_workflow_execution_initiated_event_attributes.workflow_execution.?.workflow_id;
                if (std.mem.eql(u8, wid, child_sig_id)) {
                    saw.child_sig_cancel = true;
                    // Merged start_event_groups + direct (NO cancel-ambient-ignored!).
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "child-start", .label = "Child Start" } },
                        .{ .label = .{ .id = "child-cancel-direct", .label = "Child Cancel Direct" } },
                    });
                } else if (std.mem.eql(u8, wid, child_wcr_id)) {
                    saw.child_wcr_cancel = true;
                    // Inherited start_event_groups (NO cancel-ambient-ignored!).
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "wcr-start", .label = "WCR Start" } },
                    });
                } else if (std.mem.eql(u8, wid, ext_target.id)) {
                    saw.ext_cancel = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "ext-cancel", .label = "Ext Cancel" } },
                    });
                }
            },
            .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED => {
                saw.memo = true;
                try expectMarkers(a, markers, &.{
                    .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                    .{ .label = .{ .id = "memo-direct", .label = "Memo Direct" } },
                });
            },
            .EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES => {
                const fields = ev.attributes.?.upsert_workflow_search_attributes_event_attributes.search_attributes.?.indexed_fields.items;
                var is_tcv = false;
                var tcv_payload: ?converter.Payload = null;
                for (fields) |f| {
                    if (std.mem.eql(u8, f.key, "TemporalChangeVersion")) {
                        is_tcv = true;
                        tcv_payload = f.value;
                    }
                }
                if (is_tcv) {
                    const raw = tcv_payload.?.data;
                    if (std.mem.find(u8, raw, "eg-patch-2") != null) {
                        saw.patch_2_tcv = true;
                        try expectMarkers(a, markers, &.{
                            .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                            .{ .label = .{ .id = "dep-patch-direct", .label = "Dep Patch Direct" } },
                        });
                    } else if (std.mem.find(u8, raw, "eg-patch-1") != null) {
                        saw.patch_1_tcv = true;
                        try expectMarkers(a, markers, &.{
                            .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                            .{ .label = .{ .id = "patch-direct", .label = "Patch Direct" } },
                        });
                    }
                } else {
                    saw.sa_custom = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "sa-direct", .label = "SA Direct" } },
                    });
                }
            },
            .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED => {
                const ep = ev.attributes.?.nexus_operation_scheduled_event_attributes.endpoint;
                if (std.mem.eql(u8, ep, endpoint)) {
                    saw.nexus_op = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "nexus-direct", .label = "Nexus Direct" } },
                    });
                } else if (std.mem.eql(u8, ep, "__temporal_system")) {
                    saw.sws_op = true;
                    try expectMarkers(a, markers, &.{
                        .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                        .{ .label = .{ .id = "sws-direct", .label = "SWS Direct" } },
                    });
                }
            },
            .EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW => {
                saw.continued = true;
                try expectMarkers(a, markers, &.{
                    .{ .label = .{ .id = "outer", .label = "Outer Scope" } },
                    .{ .label = .{ .id = "can-direct", .label = "CAN Direct" } },
                });
            },
            else => {},
        }
    }

    try testing.expect(saw.async_act);
    try testing.expect(saw.group_act);
    try testing.expect(saw.from_signal_act);
    try testing.expect(saw.from_update_act);
    try testing.expect(saw.la_backoff_timer);
    try testing.expect(saw.la_marker);
    try testing.expect(saw.sleep_timer);
    try testing.expect(saw.child_sig_start);
    try testing.expect(saw.child_wcr_start);
    try testing.expect(saw.child_sig_typed);
    try testing.expect(saw.child_sig_dyn);
    try testing.expect(saw.child_sig_cancel);
    try testing.expect(saw.child_wcr_cancel);
    try testing.expect(saw.ext_sig_typed);
    try testing.expect(saw.ext_sig_dyn);
    try testing.expect(saw.ext_cancel);
    try testing.expect(saw.memo);
    try testing.expect(saw.sa_custom);
    try testing.expect(saw.patch_1_marker);
    try testing.expect(saw.patch_1_tcv);
    try testing.expect(saw.patch_2_marker);
    try testing.expect(saw.patch_2_tcv);
    try testing.expect(saw.nexus_op);
    try testing.expect(saw.sws_op);
    try testing.expect(saw.continued);
}

// ---------------------------------------------------------------- 5. Converter, Context-Sensitive Codec & External Storage E2E

const CodecStorageE2E = struct {
    /// Custom payload type with `toPayloadWithContext` / `fromPayloadWithContext`.
    /// Proves custom conversion runs on workflow/activity/child/signal/Nexus values while
    /// EventGroup.label stays plain `json/plain`.
    const CustomVal = struct {
        text: []const u8,
        const custom_encoding = "test/custom-eg-val";

        pub fn toPayloadWithContext(v: CustomVal, arena: Allocator, ctx: *const converter.Context) error{OutOfMemory}!converter.Payload {
            const tagged = try arena.print("custom[{s}]:{s}", .{ ctx.namespace, v.text });
            return converter.payloadWithEncoding(arena, custom_encoding, tagged);
        }

        pub fn fromPayloadWithContext(arena: Allocator, _: *const converter.Context, p: converter.Payload) converter.DecodeError!CustomVal {
            const enc = converter.encodingOf(p) orelse return error.InvalidPayload;
            if (!std.mem.eql(u8, enc, custom_encoding)) return error.UnknownEncoding;
            const sep = std.mem.findScalar(u8, p.data, ':') orelse return error.InvalidPayload;
            return .{ .text = try arena.dupe(u8, p.data[sep + 1 ..]) };
        }
    };

    fn formatContext(arena: Allocator, ctx: *const converter.Context) error{OutOfMemory}![]const u8 {
        if (ctx.nexus) |n| {
            return arena.print("nexus:{s}|{s}/{s}/{s}|wf={s}|{s}", .{
                ctx.namespace,
                n.endpoint,
                n.service,
                n.operation,
                ctx.workflow_id,
                ctx.workflow_type,
            });
        }
        return arena.print("wf:{s}|{s}|{s}|{s}|{s}", .{
            ctx.namespace,
            ctx.workflow_id,
            ctx.workflow_type,
            ctx.activity_type,
            ctx.activity_id,
        });
    }

    fn payloadMeta(p: converter.Payload, key: []const u8) ?[]const u8 {
        for (p.metadata.items) |entry| if (std.mem.eql(u8, entry.key, key)) return entry.value;
        return null;
    }

    /// Context-sensitive XOR codec: stamps the full encoding `converter.Context`, enforces
    /// Nexus vs non-Nexus context isolation on decode (and exact Nexus endpoint/service/op
    /// match for Nexus contexts), and obfuscates data bytes on the wire.
    const ContextXorCodec = struct {
        const encoding = "test/eg-xor-ctx";
        const ctx_key = "x-eg-enc-ctx";
        const dec_ctx_key = "x-eg-dec-ctx";
        const nexus_key = "x-eg-nexus";
        const orig_enc_key = "x-eg-orig-enc";
        const xor_mask: u8 = 0x5a;
        var sentinel: u8 = 0;

        fn codec() converter.PayloadCodec {
            return .{
                .ptr = &sentinel,
                .vtable = &.{
                    .encodeWithContext = encodeWithContext,
                    .decodeWithContext = decodeWithContext,
                },
            };
        }

        fn encodeWithContext(_: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
            const tag = try formatContext(arena, context);
            const nexus_tag = if (context.nexus) |n| try arena.print("{s}/{s}/{s}", .{ n.endpoint, n.service, n.operation }) else "";
            const out = try arena.alloc(converter.Payload, payloads.len);
            for (payloads, out) |p, *dst| {
                const enc_data = try arena.alloc(u8, p.data.len);
                for (p.data, enc_data) |b, *d| d.* = b ^ xor_mask;
                var coded = try converter.payloadWithEncoding(arena, encoding, enc_data);
                try coded.metadata.append(arena, .{ .key = ctx_key, .value = tag });
                try coded.metadata.append(arena, .{ .key = nexus_key, .value = nexus_tag });
                if (payloadMeta(p, "encoding")) |orig| {
                    try coded.metadata.append(arena, .{ .key = orig_enc_key, .value = try arena.dupe(u8, orig) });
                }
                dst.* = coded;
            }
            return out;
        }

        fn decodeWithContext(_: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
            const dec_tag = try formatContext(arena, context);
            const want_nexus = if (context.nexus) |n| try arena.print("{s}/{s}/{s}", .{ n.endpoint, n.service, n.operation }) else "";
            const out = try arena.alloc(converter.Payload, payloads.len);
            for (payloads, out) |p, *dst| {
                const enc = payloadMeta(p, "encoding") orelse "";
                if (!std.mem.eql(u8, enc, encoding)) {
                    dst.* = p;
                    continue;
                }
                const stamped_nexus = payloadMeta(p, nexus_key) orelse return error.CodecFailed;
                if (!std.mem.eql(u8, stamped_nexus, want_nexus)) return error.CodecFailed;
                const dec_data = try arena.alloc(u8, p.data.len);
                for (p.data, dec_data) |b, *d| d.* = b ^ xor_mask;
                var restored: converter.Payload = .{ .data = dec_data };
                if (payloadMeta(p, orig_enc_key)) |orig| {
                    try restored.metadata.append(arena, .{ .key = "encoding", .value = try arena.dupe(u8, orig) });
                }
                try restored.metadata.append(arena, .{ .key = dec_ctx_key, .value = dec_tag });
                dst.* = restored;
            }
            return out;
        }
    };

    const RecordingStorage = struct {
        gpa: Allocator,
        arena: std.heap.ArenaAllocator,
        mutex: Io.Mutex = .init,
        entries: std.ArrayList(Entry) = .empty,

        const Entry = struct {
            ctx: []const u8,
            payload: converter.Payload,
        };

        fn init(gpa: Allocator) RecordingStorage {
            return .{ .gpa = gpa, .arena = .init(gpa) };
        }

        fn deinit(self: *RecordingStorage) void {
            self.entries.deinit(self.gpa);
            self.arena.deinit();
        }

        fn driver(self: *RecordingStorage) converter.StorageDriver {
            return .{
                .name = "eg-recording-storage",
                .driver_type = "memory",
                .ptr = self,
                .vtable = &.{ .store = storeFn, .retrieve = retrieveFn },
            };
        }

        fn storeFn(ptr: *anyopaque, arena: Allocator, io: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.StorageError![]converter.StorageClaim {
            const self: *RecordingStorage = @ptrCast(@alignCast(ptr));
            const tag = try formatContext(arena, context);
            const claims = try arena.alloc(converter.StorageClaim, payloads.len);
            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            const sa_alloc = self.arena.allocator();
            for (payloads, claims) |p, *claim| {
                const idx = self.entries.items.len;
                try self.entries.append(self.gpa, .{
                    .ctx = try sa_alloc.dupe(u8, tag),
                    .payload = try p.dupe(sa_alloc),
                });
                const entry = try arena.create(converter.StorageClaim.Entry);
                entry.* = .{ .key = "i", .value = try arena.print("{d}", .{idx}) };
                claim.* = .{ .data = entry[0..1] };
            }
            return claims;
        }

        fn retrieveFn(ptr: *anyopaque, arena: Allocator, io: Io, claims: []const converter.StorageClaim) converter.StorageError![]converter.Payload {
            const self: *RecordingStorage = @ptrCast(@alignCast(ptr));
            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            const out = try arena.alloc(converter.Payload, claims.len);
            for (claims, out) |claim, *dst| {
                const raw = claim.get("i") orelse return error.StorageFailed;
                const idx = std.fmt.parseInt(usize, raw, 10) catch return error.StorageFailed;
                if (idx >= self.entries.items.len) return error.StorageFailed;
                dst.* = try self.entries.items[idx].payload.dupe(arena);
            }
            return out;
        }

        fn lookup(self: *RecordingStorage, io: Io, a: Allocator, ref: converter.Payload) anyerror!Entry {
            const decoded = try converter.StorageReference.decode(a, ref);
            const raw = decoded.claim.get("i") orelse return error.InvalidPayload;
            const idx = std.fmt.parseInt(usize, raw, 10) catch return error.InvalidPayload;
            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            return self.entries.items[idx];
        }
    };

    const Act = activity.Def("eg_codec_act", struct {
        fn call(_: *activity.Context, v: CustomVal) !CustomVal {
            return v;
        }
    }.call);

    const Sig = workflow.SignalDef("eg_codec_sig", fn (CustomVal) void);

    const ChildWf = workflow.Def("eg_codec_child", struct {
        fn run(_: *workflow.Context, v: CustomVal) !CustomVal {
            return v;
        }
    }.run);

    const TargetWf = workflow.Def("eg_codec_target", struct {
        fn run(ctx: *workflow.Context) !CustomVal {
            const ch = try ctx.signalChannel(Sig);
            return ch.receive();
        }
    }.run);

    const NxOp = nexus.OperationDef("eg-codec-op", CustomVal, CustomVal);
    const NxSvc = nexus.ServiceDef("eg-codec-svc", .{NxOp});
    const NxHandler = nexus.ServiceHandler(NxSvc, .{
        nexus.OperationHandler(NxOp, struct {
            fn handle(_: *nexus.Context, v: CustomVal) !CustomVal {
                return v;
            }
        }.handle),
    });

    const ParentWf = workflow.Def("eg_codec_parent", struct {
        fn run(ctx: *workflow.Context, target_id: []const u8, endpoint: []const u8) !CustomVal {
            var scope = try ctx.enterEventGroup(.{
                .id = "run-secret-group",
                .label = "Sensitive workflow run group label above storage threshold",
            });
            defer scope.exit();

            const a_res = try ctx.executeActivity(Act, .{
                .start_to_close_timeout = .fromSeconds(10),
                .event_groups = &.{
                    .{ .id = "act-group-id", .label = "Activity event group label above storage threshold" },
                    .{ .id = "act-no-label" },
                },
            }, .{.{ .text = "activity-custom-payload-above-threshold" }}).get();

            const c_res = try ctx.executeChildWorkflow(ChildWf, .{
                .id = try ctx.allocator().print("{s}-kid", .{ctx.info().workflow_id}),
                .event_groups = &.{.{ .id = "child-group-id", .label = "Child workflow event group label above storage threshold" }},
            }, .{.{ .text = "child-custom-payload-above-threshold" }}).get();

            try ctx.signalExternalWorkflowWithOptions(Sig, target_id, "", .{
                .event_groups = &.{.{ .id = "sig-group-id", .label = "External signal event group label above storage threshold" }},
            }, .{.{ .text = "signal-custom-payload-above-threshold" }}).get();

            const n_res = try ctx.executeNexusOperation(NxSvc, NxOp, .{
                .endpoint = endpoint,
                .schedule_to_close_timeout = .fromSeconds(15),
                .event_groups = &.{.{ .id = "nexus-group-id", .label = "Nexus operation event group label above storage threshold" }},
            }, .{ .text = "nexus-custom-payload-above-threshold" }).get();

            return .{ .text = try ctx.allocator().print("{s}|{s}|{s}", .{ a_res.text, c_res.text, n_res.text }) };
        }
    }.run);
};

test "event group options: context-sensitive codec and external storage round-trip EventGroup.label under workflow run context" {
    const codecs = [_]converter.PayloadCodec{CodecStorageE2E.ContextXorCodec.codec()};
    var storage_drv = CodecStorageE2E.RecordingStorage.init(testing.allocator);
    defer storage_drv.deinit();
    const drivers = [_]converter.StorageDriver{storage_drv.driver()};
    const ext_storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 16 };

    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .codecs = &codecs,
        .external_storage = ext_storage,
    });
    defer env.deinit();

    try env.registerWorkflow(CodecStorageE2E.ParentWf);
    try env.registerWorkflow(CodecStorageE2E.ChildWf);
    try env.registerWorkflow(CodecStorageE2E.TargetWf);
    try env.registerActivity(CodecStorageE2E.Act);
    try env.registerNexusService(CodecStorageE2E.NxHandler);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const endpoint = try a.print("eg-codec-ep-{d}", .{std.Io.Clock.awake.now(testing.io).nanoseconds});
    try env.createNexusEndpoint(endpoint, .{});

    var target = try env.startWorkflow(CodecStorageE2E.TargetWf, .{}, .{});
    defer target.deinit();

    var run = try env.startWorkflow(CodecStorageE2E.ParentWf, .{}, .{ target.id, endpoint });
    defer run.deinit();

    const res = try env.getResult(CodecStorageE2E.ParentWf, &run, a, null);
    try testing.expectEqualStrings(
        "activity-custom-payload-above-threshold|child-custom-payload-above-threshold|nexus-custom-payload-above-threshold",
        res.text,
    );
    const target_res = try env.getResult(CodecStorageE2E.TargetWf, &target, a, null);
    try testing.expectEqualStrings("signal-custom-payload-above-threshold", target_res.text);

    // 1. Plain client (no codecs/storage) fetches raw wire history:
    //    - EventGroup.id stays plaintext!
    //    - EventGroup.label is stored in ExternalStorage, encrypted with ContextXorCodec,
    //      under the WORKFLOW RUN'S converter.Context (even on activity/child/signal/Nexus events!),
    //      with original encoding `json/plain` (unaffected by CustomVal's toPayloadWithContext)!
    var plain = try client_mod.Client.connect(testing.allocator, testing.io, env.server.dev.clientOptions());
    defer plain.close();
    const raw_history = try plain.fetchHistory(a, run.id, run.run_id);

    const expected_run_ctx = try a.print("wf:default|{s}|eg_codec_parent||", .{run.id});
    var verified_raw_events: usize = 0;

    for (raw_history.events.items) |ev| {
        const is_checked = switch (ev.event_type) {
            .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
            .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
            .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
            => true,
            else => false,
        };
        if (!is_checked) continue;
        verified_raw_events += 1;
        const markers = ev.event_group_markers.items;
        try testing.expect(markers.len >= 2);

        // Plaintext ID on first marker.
        try testing.expectEqualStrings("run-secret-group", markers[0].variant.?.label.id);

        // Every non-null label must be a storage reference stored & coded under `expected_run_ctx`
        // with original encoding "json/plain" and encrypted bytes (no plaintext leak).
        for (markers) |m| {
            const lbl = m.variant.?.label;
            const p = lbl.label orelse continue;
            try testing.expect(converter.isStorageReference(p));
            const entry = try storage_drv.lookup(testing.io, a, p);
            try testing.expectEqualStrings(expected_run_ctx, entry.ctx);
            try testing.expectEqualStrings(
                expected_run_ctx,
                CodecStorageE2E.payloadMeta(entry.payload, CodecStorageE2E.ContextXorCodec.ctx_key).?,
            );
            try testing.expectEqualStrings(
                "",
                CodecStorageE2E.payloadMeta(entry.payload, CodecStorageE2E.ContextXorCodec.nexus_key).?,
            );
            try testing.expectEqualStrings(
                "json/plain",
                CodecStorageE2E.payloadMeta(entry.payload, CodecStorageE2E.ContextXorCodec.orig_enc_key).?,
            );
            try testing.expect(std.mem.find(u8, entry.payload.data, "threshold") == null);
        }

        // Meanwhile, verify the command's own payload was stored under its OWN (non-run) context!
        const own_payload: converter.Payload = switch (ev.event_type) {
            .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED => ev.attributes.?.activity_task_scheduled_event_attributes.input.?.payloads.items[0],
            .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED => ev.attributes.?.start_child_workflow_execution_initiated_event_attributes.input.?.payloads.items[0],
            .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED => ev.attributes.?.signal_external_workflow_execution_initiated_event_attributes.input.?.payloads.items[0],
            .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED => ev.attributes.?.nexus_operation_scheduled_event_attributes.input.?,
            else => unreachable,
        };
        try testing.expect(converter.isStorageReference(own_payload));
        const own_entry = try storage_drv.lookup(testing.io, a, own_payload);
        try testing.expect(!std.mem.eql(u8, expected_run_ctx, own_entry.ctx));
        try testing.expectEqualStrings(
            CodecStorageE2E.CustomVal.custom_encoding,
            CodecStorageE2E.payloadMeta(own_entry.payload, CodecStorageE2E.ContextXorCodec.orig_enc_key).?,
        );
    }
    try testing.expectEqual(@as(usize, 4), verified_raw_events);

    // 2. Decoded history via env.client.fetchHistory AND historyIterator decodes every label cleanly!
    const decoded_history = try env.client.fetchHistory(a, run.id, run.run_id);
    var iter = try env.client.historyIterator(run.id, run.run_id, .{ .page_size = 4 });
    defer iter.deinit();
    var iter_events: std.ArrayList(history_pb.HistoryEvent) = .empty;
    while (try iter.next(a)) |ev| try iter_events.append(a, ev);
    try testing.expectEqual(decoded_history.events.items.len, iter_events.items.len);

    const expected_client_ctx = try a.print("wf:default|{s}|||", .{run.id});
    const expected_nexus_ctx = try a.print("nexus:default|{s}/eg-codec-svc/eg-codec-op|wf=|", .{endpoint});

    for ([_][]const history_pb.HistoryEvent{ decoded_history.events.items, iter_events.items }) |events| {
        var checked_decoded: usize = 0;
        for (events) |ev| {
            switch (ev.event_type) {
                .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED => {
                    checked_decoded += 1;
                    try expectMarkers(a, ev.event_group_markers.items, &.{
                        .{ .label = .{ .id = "run-secret-group", .label = "Sensitive workflow run group label above storage threshold" } },
                        .{ .label = .{ .id = "act-group-id", .label = "Activity event group label above storage threshold" } },
                        .{ .label = .{ .id = "act-no-label", .label = null } },
                    });
                },
                .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED => {
                    checked_decoded += 1;
                    try expectMarkers(a, ev.event_group_markers.items, &.{
                        .{ .label = .{ .id = "run-secret-group", .label = "Sensitive workflow run group label above storage threshold" } },
                        .{ .label = .{ .id = "child-group-id", .label = "Child workflow event group label above storage threshold" } },
                    });
                },
                .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED => {
                    checked_decoded += 1;
                    try expectMarkers(a, ev.event_group_markers.items, &.{
                        .{ .label = .{ .id = "run-secret-group", .label = "Sensitive workflow run group label above storage threshold" } },
                        .{ .label = .{ .id = "sig-group-id", .label = "External signal event group label above storage threshold" } },
                    });
                },
                .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED => {
                    checked_decoded += 1;
                    try expectMarkers(a, ev.event_group_markers.items, &.{
                        .{ .label = .{ .id = "run-secret-group", .label = "Sensitive workflow run group label above storage threshold" } },
                        .{ .label = .{ .id = "nexus-group-id", .label = "Nexus operation event group label above storage threshold" } },
                    });
                    // Nexus operation's own input payload decoded under Nexus context, NOT workflow context.
                    const nx_input = ev.attributes.?.nexus_operation_scheduled_event_attributes.input.?;
                    try testing.expectEqualStrings(
                        expected_nexus_ctx,
                        CodecStorageE2E.payloadMeta(nx_input, CodecStorageE2E.ContextXorCodec.dec_ctx_key).?,
                    );
                },
                else => continue,
            }
            // Client.fetchHistory / historyIterator decodes every event's event_group_markers
            // under the SDK's standard workflow context (namespace + workflow_id, empty workflow_type,
            // never Nexus context).
            for (ev.event_group_markers.items) |m| {
                const p = m.variant.?.label.label orelse continue;
                try testing.expectEqualStrings(
                    expected_client_ctx,
                    CodecStorageE2E.payloadMeta(p, CodecStorageE2E.ContextXorCodec.dec_ctx_key).?,
                );
            }
        }
        try testing.expectEqual(@as(usize, 4), checked_decoded);
    }
}

// ---------------------------------------------------------------- 6. WorkflowReplayer determinism

const ReplayEvolution = struct {
    const Act = activity.Def("eg_replay_act", struct {
        fn call(ctx: *activity.Context, v: []const u8) ![]const u8 {
            return ctx.allocator().dupe(u8, v);
        }
    }.call);

    /// V1: no event groups at all.
    const V1 = workflow.Def("eg_replay_wf", struct {
        fn run(ctx: *workflow.Context, input: []const u8) ![]const u8 {
            if (ctx.patched("eg-replay-p")) {
                try ctx.sleep(.fromMilliseconds(10), .{});
            }
            return ctx.executeActivity(Act, .{ .start_to_close_timeout = .fromSeconds(10) }, .{input}).get();
        }
    }.run);

    /// V2: adds enterEventGroup, per-command event_groups, and patchedWithOptions.
    const V2 = workflow.Def("eg_replay_wf", struct {
        fn run(ctx: *workflow.Context, input: []const u8) ![]const u8 {
            var scope = try ctx.enterEventGroup(.{ .id = "added-scope", .label = "Added Scope" });
            defer scope.exit();
            if (try ctx.patchedWithOptions("eg-replay-p", .{
                .event_groups = &.{.{ .id = "added-patch", .label = "Added Patch" }},
            })) {
                try ctx.sleep(.fromMilliseconds(10), .{
                    .event_groups = &.{.{ .id = "added-timer", .label = "Added Timer" }},
                });
            }
            return ctx.executeActivity(Act, .{
                .start_to_close_timeout = .fromSeconds(10),
                .event_groups = &.{.{ .id = "added-act", .label = "Added Act" }},
            }, .{input}).get();
        }
    }.run);

    /// V3: modifies all event group IDs and labels relative to V2.
    const V3 = workflow.Def("eg_replay_wf", struct {
        fn run(ctx: *workflow.Context, input: []const u8) ![]const u8 {
            var scope = try ctx.enterEventGroup(.{ .id = "modified-scope", .label = "Modified Scope" });
            defer scope.exit();
            if (try ctx.patchedWithOptions("eg-replay-p", .{
                .event_groups = &.{.{ .id = "modified-patch", .label = "Modified Patch" }},
            })) {
                try ctx.sleep(.fromMilliseconds(10), .{
                    .event_groups = &.{.{ .id = "modified-timer" }},
                });
            }
            return ctx.executeActivity(Act, .{
                .start_to_close_timeout = .fromSeconds(10),
                .event_groups = &.{.{ .id = "modified-act", .label = "Modified Act" }},
            }, .{input}).get();
        }
    }.run);
};

test "event group options: WorkflowReplayer replays cleanly when event groups are added, modified, or removed" {
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerActivity(ReplayEvolution.Act);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Record history WITHOUT event groups (V1), replay against V2 (adds event groups).
    const history_without_groups = blk: {
        const env1 = try WorkflowEnvironment.start(testing.allocator, testing.io);
        defer env1.deinit();
        try env1.registerWorkflow(ReplayEvolution.V1);
        try env1.registerActivity(ReplayEvolution.Act);
        var run1 = try env1.startWorkflow(ReplayEvolution.V1, .{}, .{"v1"});
        defer run1.deinit();
        try testing.expectEqualStrings("v1", try env1.getResult(ReplayEvolution.V1, &run1, a, null));
        break :blk try env1.client.fetchHistory(a, run1.id, run1.run_id);
    };

    var replayer_add: WorkflowReplayer = .init(testing.allocator, testing.io);
    defer replayer_add.deinit();
    try replayer_add.registerWorkflow(ReplayEvolution.V2);
    try replayer_add.replayHistory(history_without_groups);

    // 2. Record history WITH event groups (V2), replay against V3 (modifies) and V1 (removes).
    try env.registerWorkflow(ReplayEvolution.V2);
    var run2 = try env.startWorkflow(ReplayEvolution.V2, .{}, .{"v2"});
    defer run2.deinit();
    try testing.expectEqualStrings("v2", try env.getResult(ReplayEvolution.V2, &run2, a, null));
    const history_with_groups = try env.client.fetchHistory(a, run2.id, run2.run_id);

    var replayer_mod: WorkflowReplayer = .init(testing.allocator, testing.io);
    defer replayer_mod.deinit();
    try replayer_mod.registerWorkflow(ReplayEvolution.V3);
    try replayer_mod.replayHistory(history_with_groups);

    var replayer_remove: WorkflowReplayer = .init(testing.allocator, testing.io);
    defer replayer_remove.deinit();
    try replayer_remove.registerWorkflow(ReplayEvolution.V1);
    try replayer_remove.replayHistory(history_with_groups);
}
