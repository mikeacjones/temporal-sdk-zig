//! Unit tests for workflow coroutine event-group scopes, implicit signal/update markers,
//! and command emission invariants at the `Instance.activate` level.

const std = @import("std");
const proto = @import("../proto.zig");
const converter = @import("../converter.zig");
const failure_mod = @import("../failure.zig");
const log = @import("../log.zig");
const workflow = @import("../workflow.zig");
const sa = @import("../search_attributes.zig");
const interceptor = @import("../interceptor.zig");
const nexus = @import("../nexus.zig");
const testing_mod = @import("../testing.zig");
const Instance = @import("Instance.zig");
const Allocator = std.mem.Allocator;

const act_pb = proto.coresdk.workflow_activation;
const cmd_pb = proto.coresdk.workflow_commands;
const done_pb = proto.coresdk.workflow_completion;
const sdk_pb = proto.temporal.api.sdk.v1;

const testing = std.testing;
const create = Instance.create;

const ExpectedMarker = union(enum) {
    label: struct { id: []const u8, label: ?[]const u8 = null },
    inbound_event: i64,
    inbound_update: []const u8,
};

fn initActivation(a: Allocator, workflow_type: []const u8, args: anytype) error{OutOfMemory}!act_pb.WorkflowActivation {
    var init: act_pb.InitializeWorkflow = .{
        .workflow_type = workflow_type,
        .workflow_id = "wf-eg-1",
        .randomness_seed = 11,
        .attempt = 1,
    };
    init.arguments = try converter.toPayloads(a, args);
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-eg-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });
    return act;
}

fn oneJob(a: Allocator, job: act_pb.WorkflowActivationJob.variant_union) error{OutOfMemory}!act_pb.WorkflowActivation {
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-eg-1", .timestamp = .{ .seconds = 1_700_000_010 } };
    try act.jobs.append(a, .{ .variant = job });
    return act;
}

fn commandsOf(c: done_pb.WorkflowActivationCompletion) []const cmd_pb.WorkflowCommand {
    return c.status.?.successful.commands.items;
}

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

const WarnRecorder = struct {
    const Entry = struct {
        message: []const u8,
        fields: []const log.Field,

        fn field(e: Entry, key: []const u8) ?[]const u8 {
            for (e.fields) |f| {
                if (std.mem.eql(u8, f.key, key)) return f.value;
            }
            return null;
        }
    };

    arena: std.heap.ArenaAllocator,
    entries: std.ArrayList(Entry) = .empty,
    count: usize = 0,
    last_message: []const u8 = "",

    fn sink(r: *WarnRecorder) log.Sink {
        return .{ .ptr = r, .vtable = &.{ .log = record } };
    }

    fn record(ptr: ?*anyopaque, level: log.Level, message: []const u8, fields: []const log.Field) void {
        const r: *WarnRecorder = @ptrCast(@alignCast(ptr.?));
        if (@backingInt(level) > @backingInt(log.Level.warn)) return;
        const a = r.arena.allocator();
        const msg = a.dupe(u8, message) catch return;
        const copied = a.alloc(log.Field, fields.len) catch return;
        for (fields, copied) |f, *dst| {
            dst.* = .{
                .key = a.dupe(u8, f.key) catch return,
                .value = a.dupe(u8, f.value) catch return,
            };
        }
        r.entries.append(a, .{ .message = msg, .fields = copied }) catch return;
        r.count += 1;
        r.last_message = msg;
    }
};

// ---------------------------------------------------------------- basic scopes & dedup

const BasicScopesWf = workflow.Def("BasicScopes", struct {
    fn run(ctx: *workflow.Context) anyerror!void {
        // Default inert scope and empty slice scope do nothing.
        var inert: workflow.EventGroupScope = .{};
        inert.exit();
        var empty_scope = try ctx.enterEventGroups(&.{});
        empty_scope.exit();
        empty_scope.exit();

        // Command 0: no markers.
        _ = ctx.executeActivityByName(void, "A0", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        // Single scope with non-empty label.
        var g1 = try ctx.enterEventGroup(.{ .id = "order-1", .label = "Order 1" });
        // Command 1: [order-1: "Order 1"]
        _ = ctx.executeActivityByName(void, "A1", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        // Nested scope with empty label + overriding outer ID in place.
        var g2 = try ctx.enterEventGroups(&.{
            .{ .id = "step-a" },
            .{ .id = "order-1", .label = "Order 1 Updated" },
            .{ .id = "step-b", .label = "Step B" },
            .{ .id = "step-a", .label = "Step A Label" },
        });
        // Command 2: [order-1: "Order 1 Updated", step-a: "Step A Label", step-b: "Step B"]
        _ = ctx.executeActivityByName(void, "A2", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        // Double exit of g2 is idempotent and restores g1's original label.
        g2.exit();
        g2.exit();
        // Command 3: [order-1: "Order 1"]
        _ = ctx.executeActivityByName(void, "A3", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        // Label-less group.
        var g3 = try ctx.enterEventGroup(.{ .id = "bare" });
        // Command 4: [order-1: "Order 1", bare: null]
        _ = ctx.executeActivityByName(void, "A4", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        g3.exit();
        g1.exit();

        // Command 5: empty again.
        _ = ctx.executeActivityByName(void, "A5", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }
}.run);

test "event group scope: single scope, nested composition, deduplication, inert scope, and double exit" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, BasicScopesWf.registered, .{});
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "BasicScopes", .{}), a));
    try testing.expectEqual(@as(usize, 7), cmds.len);
    try expectMarkers(a, cmds[0].event_group_markers.items, &.{});
    try expectMarkers(a, cmds[1].event_group_markers.items, &.{
        .{ .label = .{ .id = "order-1", .label = "Order 1" } },
    });
    try expectMarkers(a, cmds[2].event_group_markers.items, &.{
        .{ .label = .{ .id = "order-1", .label = "Order 1 Updated" } },
        .{ .label = .{ .id = "step-a", .label = "Step A Label" } },
        .{ .label = .{ .id = "step-b", .label = "Step B" } },
    });
    try expectMarkers(a, cmds[3].event_group_markers.items, &.{
        .{ .label = .{ .id = "order-1", .label = "Order 1" } },
    });
    try expectMarkers(a, cmds[4].event_group_markers.items, &.{
        .{ .label = .{ .id = "order-1", .label = "Order 1" } },
        .{ .label = .{ .id = "bare", .label = null } },
    });
    try expectMarkers(a, cmds[5].event_group_markers.items, &.{});
    try testing.expect(cmds[6].variant.? == .complete_workflow_execution);
    try expectMarkers(a, cmds[6].event_group_markers.items, &.{});
}

// ---------------------------------------------------------------- out-of-order & cross-coroutine exit

const OutOfOrderAndCrossExit = struct {
    fn childExitAttempt(ctx: *workflow.Context, parent_scope: *workflow.EventGroupScope) anyerror!void {
        var child_scope = try ctx.enterEventGroup(.{ .id = "child-only", .label = "Child" });
        defer child_scope.exit();
        // Attempting to exit parent's scope from a child coroutine must warn and leave both untouched.
        parent_scope.exit();
        _ = ctx.executeActivityByName(void, "FromChild", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }

    fn run(ctx: *workflow.Context) anyerror!void {
        var sa_scope = try ctx.enterEventGroup(.{ .id = "A", .label = "A1" });
        var sb_scope = try ctx.enterEventGroups(&.{
            .{ .id = "B", .label = "B1" },
            .{ .id = "A", .label = "A2" },
        });
        var sc_scope = try ctx.enterEventGroup(.{ .id = "C", .label = "C1" });

        // Command 0: [A:A2, B:B1, C:C1]
        _ = ctx.executeActivityByName(void, "All3", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        // Out-of-order exit of B: A reverts to A1, C stays.
        sb_scope.exit();
        // Command 1: [A:A1, C:C1]
        _ = ctx.executeActivityByName(void, "AfterB", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        // Cross-coroutine exit attempt on sa_scope.
        var fut = ctx.io().async(childExitAttempt, .{ ctx, &sa_scope });
        try fut.await(ctx.io());
        // Command 2 (from child): [A:A1, C:C1, child-only:Child]
        // Command 3 (from parent after child tried to exit sa_scope): still [A:A1, C:C1]
        _ = ctx.executeActivityByName(void, "AfterCrossExit", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        // Parent can still exit sa_scope out of order!
        sa_scope.exit();
        // Command 4: [C:C1]
        _ = ctx.executeActivityByName(void, "AfterA", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        sc_scope.exit();
        // Command 5: []
        _ = ctx.executeActivityByName(void, "AfterC", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }
};
const OutOfOrderAndCrossExitWf = workflow.Def("OutOfOrderAndCrossExit", OutOfOrderAndCrossExit.run);

test "event group scope: out-of-order exit on same coroutine and cross-coroutine exit warning" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();

    const inst = try create(testing.allocator, OutOfOrderAndCrossExitWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "OutOfOrderAndCrossExit", .{}), a));
    try testing.expectEqual(@as(usize, 7), cmds.len);
    try expectMarkers(a, cmds[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "A", .label = "A2" } },
        .{ .label = .{ .id = "B", .label = "B1" } },
        .{ .label = .{ .id = "C", .label = "C1" } },
    });
    try expectMarkers(a, cmds[1].event_group_markers.items, &.{
        .{ .label = .{ .id = "A", .label = "A1" } },
        .{ .label = .{ .id = "C", .label = "C1" } },
    });
    // Child coroutine command
    try testing.expectEqualStrings("FromChild", cmds[2].variant.?.schedule_activity.activity_type);
    try expectMarkers(a, cmds[2].event_group_markers.items, &.{
        .{ .label = .{ .id = "A", .label = "A1" } },
        .{ .label = .{ .id = "C", .label = "C1" } },
        .{ .label = .{ .id = "child-only", .label = "Child" } },
    });
    // Parent command after failed cross-coroutine exit
    try testing.expectEqualStrings("AfterCrossExit", cmds[3].variant.?.schedule_activity.activity_type);
    try expectMarkers(a, cmds[3].event_group_markers.items, &.{
        .{ .label = .{ .id = "A", .label = "A1" } },
        .{ .label = .{ .id = "C", .label = "C1" } },
    });
    try expectMarkers(a, cmds[4].event_group_markers.items, &.{
        .{ .label = .{ .id = "C", .label = "C1" } },
    });
    try expectMarkers(a, cmds[5].event_group_markers.items, &.{});
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expect(std.mem.find(u8, recorder.last_message, "EventGroupScope.exit") != null);
}

// ---------------------------------------------------------------- validation & encoding

const CustomConvertedArg = struct {
    text: []const u8,

    pub fn toPayloadWithContext(self: CustomConvertedArg, a: Allocator, _: *const converter.Context) error{OutOfMemory}!converter.Payload {
        return converter.payloadWithEncoding(a, "custom/hook", self.text);
    }

    pub fn fromPayloadWithContext(a: Allocator, _: *const converter.Context, p: converter.Payload) converter.DecodeError!CustomConvertedArg {
        return .{ .text = try a.dupe(u8, p.data) };
    }
};

const ValidationWf = workflow.Def("ValidationWf", struct {
    fn run(ctx: *workflow.Context, arg: CustomConvertedArg) anyerror!void {
        var outer = try ctx.enterEventGroup(.{ .id = "注文-42", .label = arg.text });
        defer outer.exit();

        // Empty id at index 0 -> error.InvalidOptions, no scope mutation.
        try testing.expectError(error.InvalidOptions, ctx.enterEventGroup(.{ .id = "" }));
        // Invalid UTF-8 id at index 1 -> error.InvalidOptions, first entry must NOT be pushed.
        const bad_utf8 = [_]u8{ 0xff, 0xfe };
        try testing.expectError(error.InvalidOptions, ctx.enterEventGroups(&.{
            .{ .id = "ok-before-bad-id" },
            .{ .id = &bad_utf8 },
        }));
        // Invalid UTF-8 label in second entry -> error.InvalidOptions, first entry must NOT be pushed.
        try testing.expectError(error.InvalidOptions, ctx.enterEventGroups(&.{
            .{ .id = "should-not-stick", .label = "ok" },
            .{ .id = "bad-label", .label = &bad_utf8 },
        }));

        _ = ctx.executeActivityByName(void, "Check", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }
}.run);

test "event group scope: validation errors and verbatim UTF-8 id with json/plain label encoding" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();

    const inst = try create(testing.allocator, ValidationWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    const conv: converter.Context = .{};
    var init: act_pb.InitializeWorkflow = .{
        .workflow_type = "ValidationWf",
        .workflow_id = "wf-val-1",
        .randomness_seed = 7,
        .attempt = 1,
    };
    try init.arguments.append(a, try converter.toPayloadWithContext(a, &conv, CustomConvertedArg{ .text = "ラベル" }));
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-val-1", .timestamp = .{ .seconds = 1_700_000_000 } };
    try act.jobs.append(a, .{ .variant = .{ .initialize_workflow = init } });

    const cmds = commandsOf(try inst.activate(&act, a));
    try testing.expectEqual(@as(usize, 2), cmds.len);
    try expectMarkers(a, cmds[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "注文-42", .label = "ラベル" } },
    });
    try testing.expectEqual(@as(usize, 3), recorder.count);
    try testing.expectEqual(@as(usize, 3), recorder.entries.items.len);
    try testing.expectEqualStrings("enterEventGroup: EventGroup.id is empty", recorder.entries.items[0].message);
    try testing.expectEqualStrings("0", recorder.entries.items[0].field("index").?);
    try testing.expectEqualStrings("enterEventGroup: EventGroup.id is not valid UTF-8", recorder.entries.items[1].message);
    try testing.expectEqualStrings("1", recorder.entries.items[1].field("index").?);
    try testing.expectEqualStrings("enterEventGroup: EventGroup.label is not valid UTF-8", recorder.entries.items[2].message);
    try testing.expectEqualStrings("1", recorder.entries.items[2].field("index").?);
    try testing.expectEqualStrings("bad-label", recorder.entries.items[2].field("EventGroupID").?);
}

// ---------------------------------------------------------------- read-only & sideEffect refusal

const ReadOnlyChecks = struct {
    const Q = workflow.QueryDef("check_q", fn () []const u8);
    const U = workflow.UpdateDef("check_u", fn () []const u8);

    var eql_ctx: ?*workflow.Context = null;
    var eql_err: ?anyerror = null;

    const State = struct {
        ctx: *workflow.Context,
        side_effect_err: ?anyerror = null,
        mutable_se_err: ?anyerror = null,
        wait_done: bool = false,

        fn query(s: *State) anyerror![]const u8 {
            _ = s.ctx.enterEventGroup(.{ .id = "q-grp" }) catch |err| {
                try testing.expectEqual(error.ReadOnly, err);
                return "read-only-seen";
            };
            return "unexpected";
        }

        fn validate(s: *State) anyerror!void {
            _ = s.ctx.enterEventGroups(&.{}) catch |err| {
                try testing.expectEqual(error.ReadOnly, err);
                return;
            };
        }

        fn update(_: *State) []const u8 {
            return "ok";
        }

        fn seFunc(s: *State) u64 {
            _ = s.ctx.enterEventGroup(.{ .id = "se-inner" }) catch |err| {
                s.side_effect_err = err;
                return 101;
            };
            return 0;
        }

        fn mseFunc(s: *State) u64 {
            _ = s.ctx.enterEventGroup(.{ .id = "mse-inner" }) catch |err| {
                s.mutable_se_err = err;
                return 202;
            };
            return 0;
        }

        fn mseEql(a_val: u64, b_val: u64) bool {
            if (eql_ctx) |c| {
                _ = c.enterEventGroup(.{ .id = "mse-eql" }) catch |err| {
                    eql_err = err;
                    return a_val == b_val;
                };
            }
            return a_val == b_val;
        }

        fn isDone(s: *State) bool {
            return s.wait_done;
        }
    };

    fn run(ctx: *workflow.Context) anyerror!void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        eql_ctx = ctx;
        eql_err = null;
        defer eql_ctx = null;
        try ctx.setQueryHandler(Q, s, State.query);
        try ctx.setUpdateHandlerWithValidator(U, s, State.update, State.validate);

        var outer = try ctx.enterEventGroup(.{ .id = "outer-se", .label = "Outer SE" });
        defer outer.exit();

        const v1 = try ctx.sideEffect(u64, s, State.seFunc);
        try testing.expectEqual(@as(u64, 101), v1);
        try testing.expectEqual(@as(?anyerror, error.ReadOnly), s.side_effect_err);

        const v2 = try ctx.mutableSideEffect(u64, "mse-id", s, State.mseFunc, State.mseEql);
        try testing.expectEqual(@as(u64, 202), v2);
        try testing.expectEqual(@as(?anyerror, error.ReadOnly), s.mutable_se_err);

        // Second mutableSideEffect call invokes `mseEql` as well.
        _ = try ctx.mutableSideEffect(u64, "mse-id", s, State.mseFunc, State.mseEql);
        try testing.expectEqual(@as(?anyerror, error.ReadOnly), eql_err);

        // Emit an activity to confirm outer-se stayed intact and nothing leaked.
        _ = ctx.executeActivityByName(void, "AfterSE", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        try ctx.await(s, State.isDone);
    }
};
const ReadOnlyChecksWf = workflow.Def("ReadOnlyChecks", ReadOnlyChecks.run);

test "event group scope: read-only refusal in query, update validator, sideEffect, mutableSideEffect, and outside coroutine" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();

    const inst = try create(testing.allocator, ReadOnlyChecksWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    // Calling enterEventGroup outside any workflow coroutine returns error.ReadOnly without mutating.
    try testing.expectError(error.ReadOnly, inst.ctx.enterEventGroup(.{ .id = "outside" }));
    try testing.expectError(error.ReadOnly, inst.ctx.enterEventGroups(&.{}));

    // Activation 1: starts sideEffect local activity under "outer-se".
    const c1 = commandsOf(try inst.activate(&try initActivation(a, "ReadOnlyChecks", .{}), a));
    try testing.expectEqual(@as(usize, 1), c1.len);
    const se_seq = c1[0].variant.?.schedule_local_activity.seq;
    try expectMarkers(a, c1[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "outer-se", .label = "Outer SE" } },
    });

    // Activation 2: resolve sideEffect -> mutableSideEffect emits SetPatchMarker + ScheduleLocalActivity under "outer-se".
    const c2 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_activity = .{
        .seq = se_seq,
        .result = .{ .status = .{ .completed = .{ .result = try converter.toPayload(a, @as(u64, 101)) } } },
    } }), a));
    try testing.expectEqual(@as(usize, 2), c2.len);
    try testing.expect(c2[0].variant.? == .set_patch_marker);
    try expectMarkers(a, c2[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "outer-se", .label = "Outer SE" } },
    });
    const mse_seq = c2[1].variant.?.schedule_local_activity.seq;
    try expectMarkers(a, c2[1].event_group_markers.items, &.{
        .{ .label = .{ .id = "outer-se", .label = "Outer SE" } },
    });

    // Activation 3: resolve mutableSideEffect -> runs second mse call (calling mseEql), then schedules AfterSE.
    const c3 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_activity = .{
        .seq = mse_seq,
        .result = .{ .status = .{ .completed = .{ .result = try converter.toPayload(a, @as(u64, 202)) } } },
    } }), a));
    try testing.expectEqual(@as(usize, 1), c3.len);
    try testing.expectEqualStrings("AfterSE", c3[0].variant.?.schedule_activity.activity_type);
    try expectMarkers(a, c3[0].event_group_markers.items, &.{
        .{ .label = .{ .id = "outer-se", .label = "Outer SE" } },
    });

    // Activation 4: query handler calling enterEventGroup fails with ReadOnlyViolation.
    const c4 = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = .{
        .query_id = "q-1",
        .query_type = "check_q",
    } }), a));
    try testing.expectEqual(@as(usize, 1), c4.len);
    const qr = c4[0].variant.?.respond_to_query;
    try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(qr.variant.?.failed).?);
    try expectMarkers(a, c4[0].event_group_markers.items, &.{});

    // Activation 5: update validator calling enterEventGroups(&.{}) rejects with ReadOnlyViolation.
    const c5 = commandsOf(try inst.activate(&try oneJob(a, .{ .do_update = .{
        .id = "u-1",
        .protocol_instance_id = "p-1",
        .name = "check_u",
        .run_validator = true,
    } }), a));
    try testing.expectEqual(@as(usize, 1), c5.len);
    const ur = c5[0].variant.?.update_response;
    try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(ur.response.?.rejected).?);
    try expectMarkers(a, c5[0].event_group_markers.items, &.{});
}

// ---------------------------------------------------------------- coroutine propagation

const PropagationWf = workflow.Def("PropagationWf", struct {
    const Race = union(enum) { select_child: anyerror!void };

    fn emitAfterGate(ctx: *workflow.Context, gate: *std.Io.Event, name: []const u8, extra_id: ?[]const u8) anyerror!void {
        try gate.wait(ctx.io());
        var extra: workflow.EventGroupScope = .{};
        defer extra.exit();
        if (extra_id) |id| extra = try ctx.enterEventGroup(.{ .id = id, .label = id });
        _ = ctx.executeActivityByName(void, name, .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }

    fn emitGroupAfterGate(ctx: *workflow.Context, gate: *std.Io.Event, name: []const u8) std.Io.Cancelable!void {
        try gate.wait(ctx.io());
        _ = ctx.executeActivityByName(void, name, .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }

    fn run(ctx: *workflow.Context) anyerror!void {
        const io = ctx.io();
        var gate: std.Io.Event = .unset;
        var grp: std.Io.Group = .init;
        var select_buf: [1]Race = undefined;
        var select: std.Io.Select(Race) = .init(io, &select_buf);

        var parent_scope = try ctx.enterEventGroup(.{ .id = "parent-p", .label = "Parent P" });
        var f_async = io.async(emitAfterGate, .{ ctx, &gate, "AsyncChild", "async-extra" });
        var f_conc = try io.concurrent(emitAfterGate, .{ ctx, &gate, "ConcChild", null });
        grp.async(io, emitGroupAfterGate, .{ ctx, &gate, "GroupChild" });
        select.async(.select_child, emitAfterGate, .{ ctx, &gate, "SelectChild", null });

        // Exit parent-p and enter parent-q BEFORE children wake up and emit commands.
        parent_scope.exit();
        var q_scope = try ctx.enterEventGroup(.{ .id = "parent-q", .label = "Parent Q" });
        defer q_scope.exit();

        gate.set(io);
        try f_async.await(io);
        try f_conc.await(io);
        try grp.await(io);
        switch (try select.await()) {
            .select_child => |r| try r,
        }

        // Parent's own command must carry only parent-q (no async-extra leak).
        _ = ctx.executeActivityByName(void, "ParentFinal", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }
}.run);

test "event group scope: spawn-time inheritance across io.async, io.concurrent, Group.async, and Select.async" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, PropagationWf.registered, .{});
    defer inst.destroy();

    const cmds = commandsOf(try inst.activate(&try initActivation(a, "PropagationWf", .{}), a));
    var saw_async = false;
    var saw_conc = false;
    var saw_group = false;
    var saw_select = false;
    var saw_parent = false;
    for (cmds) |cmd| {
        const v = cmd.variant orelse continue;
        if (v != .schedule_activity) continue;
        const name = v.schedule_activity.activity_type;
        if (std.mem.eql(u8, name, "AsyncChild")) {
            saw_async = true;
            try expectMarkers(a, cmd.event_group_markers.items, &.{
                .{ .label = .{ .id = "parent-p", .label = "Parent P" } },
                .{ .label = .{ .id = "async-extra", .label = "async-extra" } },
            });
        } else if (std.mem.eql(u8, name, "ConcChild")) {
            saw_conc = true;
            try expectMarkers(a, cmd.event_group_markers.items, &.{
                .{ .label = .{ .id = "parent-p", .label = "Parent P" } },
            });
        } else if (std.mem.eql(u8, name, "GroupChild")) {
            saw_group = true;
            try expectMarkers(a, cmd.event_group_markers.items, &.{
                .{ .label = .{ .id = "parent-p", .label = "Parent P" } },
            });
        } else if (std.mem.eql(u8, name, "SelectChild")) {
            saw_select = true;
            try expectMarkers(a, cmd.event_group_markers.items, &.{
                .{ .label = .{ .id = "parent-p", .label = "Parent P" } },
            });
        } else if (std.mem.eql(u8, name, "ParentFinal")) {
            saw_parent = true;
            try expectMarkers(a, cmd.event_group_markers.items, &.{
                .{ .label = .{ .id = "parent-q", .label = "Parent Q" } },
            });
        }
    }
    try testing.expect(saw_async and saw_conc and saw_group and saw_select and saw_parent);
}

// ---------------------------------------------------------------- implicit signal & update markers

const ImplicitHandlers = struct {
    const Sig = workflow.SignalDef("sig", fn () void);
    const SigZero = workflow.SignalDef("sig_zero", fn () void);
    const SigChan = workflow.SignalDef("sig_chan", fn () void);
    const Upd = workflow.UpdateDef("upd", fn () []const u8);

    const State = struct {
        ctx: *workflow.Context,
        done: bool = false,

        fn childEmit(ctx: *workflow.Context, name: []const u8) void {
            _ = ctx.executeActivityByName(void, name, .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        }

        fn onSig(s: *State) anyerror!void {
            _ = s.ctx.executeActivityByName(void, "SigDirect", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
            var sub = try s.ctx.enterEventGroup(.{ .id = "sig-sub", .label = "Sig Sub" });
            defer sub.exit();
            var f = s.ctx.io().async(childEmit, .{ s.ctx, "SigChild" });
            f.await(s.ctx.io());
        }

        fn onSigZero(s: *State) void {
            _ = s.ctx.executeActivityByName(void, "SigZeroAct", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        }

        fn onUpd(s: *State) anyerror![]const u8 {
            _ = s.ctx.executeActivityByName(void, "UpdDirect", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
            var sub = try s.ctx.enterEventGroup(.{ .id = "upd-sub", .label = "Upd Sub" });
            defer sub.exit();
            var f = s.ctx.io().async(childEmit, .{ s.ctx, "UpdChild" });
            f.await(s.ctx.io());
            return "upd-ok";
        }
    };

    fn run(ctx: *workflow.Context) anyerror!void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        var main_scope = try ctx.enterEventGroup(.{ .id = "main-only", .label = "Main" });
        defer main_scope.exit();

        try ctx.setSignalHandler(Sig, s, State.onSig);
        try ctx.setSignalHandler(SigZero, s, State.onSigZero);
        const ch = try ctx.signalChannel(SigChan);
        try ctx.setUpdateHandler(Upd, s, State.onUpd);

        _ = try ch.receive();
        // Receiving on a SignalChannel runs on the main coroutine, so it carries main-only, not InboundEvent.
        _ = ctx.executeActivityByName(void, "AfterChanReceive", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }
};
const ImplicitHandlersWf = workflow.Def("ImplicitHandlers", ImplicitHandlers.run);

test "event group scope: implicit signal and update markers, main scope isolation, and SignalChannel" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, ImplicitHandlersWf.registered, .{});
    defer inst.destroy();

    _ = try inst.activate(&try initActivation(a, "ImplicitHandlers", .{}), a);

    // Deliver signal with originating_event_id=42, signal with originating_event_id=0, update "upd-7", and channel signal with event_id=99.
    var act = try oneJob(a, .{ .signal_workflow = .{ .signal_name = "sig", .originating_event_id = 42 } });
    try act.jobs.append(a, .{ .variant = .{ .signal_workflow = .{ .signal_name = "sig_zero", .originating_event_id = 0 } } });
    try act.jobs.append(a, .{ .variant = .{ .do_update = .{ .id = "upd-7", .protocol_instance_id = "proto-7", .name = "upd", .run_validator = false } } });
    try act.jobs.append(a, .{ .variant = .{ .signal_workflow = .{ .signal_name = "sig_chan", .originating_event_id = 99 } } });

    const cmds = commandsOf(try inst.activate(&act, a));
    var checked: usize = 0;
    for (cmds) |cmd| {
        const v = cmd.variant orelse continue;
        switch (v) {
            .schedule_activity => |sa_cmd| {
                if (std.mem.eql(u8, sa_cmd.activity_type, "SigDirect")) {
                    checked += 1;
                    try expectMarkers(a, cmd.event_group_markers.items, &.{.{ .inbound_event = 42 }});
                } else if (std.mem.eql(u8, sa_cmd.activity_type, "SigChild")) {
                    checked += 1;
                    try expectMarkers(a, cmd.event_group_markers.items, &.{
                        .{ .inbound_event = 42 },
                        .{ .label = .{ .id = "sig-sub", .label = "Sig Sub" } },
                    });
                } else if (std.mem.eql(u8, sa_cmd.activity_type, "SigZeroAct")) {
                    checked += 1;
                    try expectMarkers(a, cmd.event_group_markers.items, &.{});
                } else if (std.mem.eql(u8, sa_cmd.activity_type, "UpdDirect")) {
                    checked += 1;
                    try expectMarkers(a, cmd.event_group_markers.items, &.{.{ .inbound_update = "upd-7" }});
                } else if (std.mem.eql(u8, sa_cmd.activity_type, "UpdChild")) {
                    checked += 1;
                    try expectMarkers(a, cmd.event_group_markers.items, &.{
                        .{ .inbound_update = "upd-7" },
                        .{ .label = .{ .id = "upd-sub", .label = "Upd Sub" } },
                    });
                } else if (std.mem.eql(u8, sa_cmd.activity_type, "AfterChanReceive")) {
                    checked += 1;
                    try expectMarkers(a, cmd.event_group_markers.items, &.{
                        .{ .label = .{ .id = "main-only", .label = "Main" } },
                    });
                }
            },
            .update_response => {
                // Invariant 5: UpdateResponse (accepted & completed) carries no markers.
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            .complete_workflow_execution => {
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            else => {},
        }
    }
    try testing.expectEqual(@as(usize, 6), checked);
}

// ---------------------------------------------------------------- all non-cancellation commands

const AllCommandsWf = workflow.Def("AllCommandsWf", struct {
    const EchoOp = nexus.OperationDef("echo", []const u8, []const u8);
    const EchoSvc = nexus.ServiceDef("echo-svc", .{EchoOp});
    const Kw: sa.Key(.keyword) = .{ .name = "CustomKeywordField" };
    const ExtSig = workflow.SignalDef("ping", fn () void);

    fn never(_: *const bool) bool {
        return false;
    }

    fn run(ctx: *workflow.Context) anyerror!void {
        var g = try ctx.enterEventGroup(.{ .id = "all-cmds", .label = "All Commands" });
        defer g.exit();

        _ = ctx.executeActivityByName(void, "Act", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        _ = ctx.executeLocalActivityByName(void, "LocAct", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        const child = ctx.executeChildWorkflowByName(void, "Child", .{ .id = "kid-1" }, .{});
        _ = ctx.executeNexusOperation(EchoSvc, EchoOp, .{ .endpoint = "ep-1" }, "hi");
        _ = ctx.signalWithStartWorkflowByName("TargetWf", .{ .id = "sws-1" }, .{}, "ping", .{});
        _ = ctx.signalExternalWorkflow(ExtSig, "ext-1", "", .{});
        _ = ctx.cancelExternalWorkflow("ext-2", "");
        try ctx.upsertSearchAttributes(&.{Kw.set("val")});
        try ctx.upsertMemo(.{ .k = "v" });
        _ = ctx.patched("patch-1");
        ctx.deprecatePatch("patch-2");
        _ = try ctx.getVersion("change-1", 1, 2);

        // Start timers via ctx.sleep and io.sleep on async tasks, then awaitTimeout, then signal child once started.
        var f1 = ctx.io().async(workflow.Context.sleep, .{ ctx, .fromSeconds(5), workflow.SleepOptions{} });
        var f2 = ctx.io().async(std.Io.sleep, .{ ctx.io(), .fromSeconds(6), .awake });
        var f_sig = ctx.io().async(signalChild, .{child});
        const flag = false;
        _ = try ctx.awaitTimeout(.fromSeconds(7), @as(*const bool, &flag), never);
        _ = f1.cancel(ctx.io()) catch |err| switch (err) {
            error.Canceled => {},
        };
        _ = f2.cancel(ctx.io()) catch |err| switch (err) {
            error.Canceled => {},
        };
        _ = f_sig.cancel(ctx.io()) catch |err| switch (err) {
            error.Canceled => {},
            else => return err,
        };
    }

    fn signalChild(child: workflow.ChildWorkflowFuture(void)) anyerror!void {
        _ = try child.signal(ExtSig, .{});
    }
}.run);

test "event group scope: attaches active scope to every non-cancellation command kind" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, AllCommandsWf.registered, .{});
    defer inst.destroy();

    const cmds1 = commandsOf(try inst.activate(&try initActivation(a, "AllCommandsWf", .{}), a));
    const expected = [_]ExpectedMarker{.{ .label = .{ .id = "all-cmds", .label = "All Commands" } }};

    var count_activity: usize = 0;
    var count_local: usize = 0;
    var count_child: usize = 0;
    var count_nexus: usize = 0;
    var count_signal_ext: usize = 0;
    var count_cancel_ext: usize = 0;
    var count_sa: usize = 0;
    var count_memo: usize = 0;
    var count_patch: usize = 0;
    var count_timer: usize = 0;
    var child_seq: u32 = 0;

    for (cmds1) |cmd| {
        const v = cmd.variant orelse continue;
        switch (v) {
            .schedule_activity => count_activity += 1,
            .schedule_local_activity => count_local += 1,
            .start_child_workflow_execution => |c| {
                count_child += 1;
                child_seq = c.seq;
            },
            .schedule_nexus_operation => count_nexus += 1,
            .signal_external_workflow_execution => count_signal_ext += 1,
            .request_cancel_external_workflow_execution => count_cancel_ext += 1,
            .upsert_workflow_search_attributes => count_sa += 1,
            .modify_workflow_properties => count_memo += 1,
            .set_patch_marker => count_patch += 1,
            .start_timer => count_timer += 1,
            else => continue,
        }
        try expectMarkers(a, cmd.event_group_markers.items, &expected);
    }

    // Resolve child start so the child signal task emits SignalExternalWorkflowExecution targeting the child.
    const cmds2 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{
        .seq = child_seq,
        .status = .{ .succeeded = .{ .run_id = "kid-run" } },
    } }), a));
    for (cmds2) |cmd| {
        const v = cmd.variant orelse continue;
        if (v == .signal_external_workflow_execution) {
            count_signal_ext += 1;
            try expectMarkers(a, cmd.event_group_markers.items, &expected);
        }
    }

    try testing.expectEqual(@as(usize, 1), count_activity);
    try testing.expectEqual(@as(usize, 1), count_local);
    try testing.expectEqual(@as(usize, 1), count_child);
    try testing.expectEqual(@as(usize, 2), count_nexus); // Nexus op + signalWithStartWorkflow
    try testing.expectEqual(@as(usize, 2), count_signal_ext); // external signal + child signal
    try testing.expectEqual(@as(usize, 1), count_cancel_ext);
    try testing.expectEqual(@as(usize, 1), count_sa);
    try testing.expectEqual(@as(usize, 1), count_memo);
    try testing.expectEqual(@as(usize, 3), count_patch); // patched, deprecatePatch, getVersion
    try testing.expectEqual(@as(usize, 3), count_timer); // ctx.sleep, io.sleep, awaitTimeout
}

// ---------------------------------------------------------------- invariant 1: cancellations

const CancelCommandsWf = workflow.Def("CancelCommandsWf", struct {
    const EchoOp = nexus.OperationDef("echo", []const u8, []const u8);
    const EchoSvc = nexus.ServiceDef("echo-svc", .{EchoOp});
    const ExtSig = workflow.SignalDef("ping", fn () void);

    fn run(ctx: *workflow.Context) anyerror!void {
        var orig = try ctx.enterEventGroup(.{ .id = "origin", .label = "Origin" });
        const act_f = ctx.executeActivityByName(void, "Act", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        const loc_f = ctx.executeLocalActivityByName(void, "Loc", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        const loc_backoff_f = ctx.executeLocalActivityByName(void, "LocBackoff", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        const child_f = ctx.executeChildWorkflowByName(void, "Kid", .{ .id = "kid-tc", .cancellation_type = .try_cancel }, .{});
        const nexus_f = ctx.executeNexusOperation(EchoSvc, EchoOp, .{ .endpoint = "ep" }, "hi");
        const sig_f = ctx.signalExternalWorkflow(ExtSig, "ext-1", "", .{});
        var timer_f = ctx.io().async(std.Io.sleep, .{ ctx.io(), .fromSeconds(30), .awake });
        orig.exit();

        // Wait for one timer tick so loc_backoff_f can enter backoff before we cancel everything.
        try ctx.io().sleep(.fromSeconds(1), .awake);

        var canceler = try ctx.enterEventGroup(.{ .id = "canceler-scope", .label = "Canceler" });
        defer canceler.exit();

        act_f.cancel();
        loc_f.cancel();
        loc_backoff_f.cancel();
        child_f.cancel();
        nexus_f.cancel();
        sig_f.cancel();
        _ = timer_f.cancel(ctx.io()) catch |err| switch (err) {
            error.Canceled => {},
        };
    }
}.run);

test "event group scope: invariant 1 - cancellation commands emit empty markers even inside another scope" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, CancelCommandsWf.registered, .{});
    defer inst.destroy();

    const c1 = commandsOf(try inst.activate(&try initActivation(a, "CancelCommandsWf", .{}), a));
    var loc_backoff_seq: u32 = 0;
    var wake_timer_seq: u32 = 0;
    for (c1) |cmd| {
        const v = cmd.variant orelse continue;
        switch (v) {
            .schedule_local_activity => |la| if (std.mem.eql(u8, la.activity_type, "LocBackoff")) {
                loc_backoff_seq = la.seq;
            },
            .start_timer => |t| if (t.start_to_fire_timeout.?.seconds == 1) {
                wake_timer_seq = t.seq;
            },
            else => {},
        }
    }
    try testing.expect(loc_backoff_seq != 0 and wake_timer_seq != 0);

    // Put LocBackoff into backoff timer, then fire wake timer so workflow cancels everything inside "canceler-scope".
    var act2 = try oneJob(a, .{ .resolve_activity = .{
        .seq = loc_backoff_seq,
        .result = .{ .status = .{ .backoff = .{ .attempt = 2, .backoff_duration = .{ .seconds = 10 } } } },
    } });
    try act2.jobs.append(a, .{ .variant = .{ .fire_timer = .{ .seq = wake_timer_seq } } });

    const c2 = commandsOf(try inst.activate(&act2, a));
    var saw_cancel_act = false;
    var saw_cancel_loc = false;
    var saw_cancel_timer: usize = 0;
    var saw_cancel_child = false;
    var saw_cancel_nexus = false;
    var saw_cancel_sig = false;

    for (c2) |cmd| {
        const v = cmd.variant orelse continue;
        switch (v) {
            .request_cancel_activity => {
                saw_cancel_act = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            .request_cancel_local_activity => {
                saw_cancel_loc = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            .cancel_timer => {
                saw_cancel_timer += 1;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            .cancel_child_workflow_execution => {
                saw_cancel_child = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            .request_cancel_nexus_operation => {
                saw_cancel_nexus = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            .cancel_signal_workflow => {
                saw_cancel_sig = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            else => {},
        }
    }
    try testing.expect(saw_cancel_act);
    try testing.expect(saw_cancel_loc);
    try testing.expectEqual(@as(usize, 2), saw_cancel_timer); // backoff cancel timer + sleep cancel timer
    try testing.expect(saw_cancel_child);
    try testing.expect(saw_cancel_nexus);
    try testing.expect(saw_cancel_sig);
}

// ---------------------------------------------------------------- invariant 2: wait_cancellation_requested child

const WaitCancelChildWf = workflow.Def("WaitCancelChildWf", struct {
    fn run(ctx: *workflow.Context) anyerror!void {
        var start_scope = try ctx.enterEventGroup(.{ .id = "child-start", .label = "Child Start" });
        const kid_started = ctx.executeChildWorkflowByName(void, "Kid", .{
            .id = "kid-started",
            .cancellation_type = .wait_cancellation_requested,
        }, .{});
        const kid_pending = ctx.executeChildWorkflowByName(void, "Kid", .{
            .id = "kid-pending",
            .cancellation_type = .wait_cancellation_requested,
        }, .{});
        start_scope.exit();

        // Wait for kid_started to start, while kid_pending has NOT started yet.
        _ = try kid_started.started();

        // Cancel BOTH inside a completely different scope.
        var cancel_scope = try ctx.enterEventGroup(.{ .id = "canceler", .label = "Canceler" });
        defer cancel_scope.exit();
        kid_started.cancel();
        kid_pending.cancel();

        // Keep workflow alive until kid_pending's start resolves.
        try ctx.io().sleep(.fromSeconds(60), .awake);
    }
}.run);

test "event group scope: invariant 2 - wait_cancellation_requested child cancel re-attaches start markers" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, WaitCancelChildWf.registered, .{});
    defer inst.destroy();

    const c1 = commandsOf(try inst.activate(&try initActivation(a, "WaitCancelChildWf", .{}), a));
    try testing.expectEqual(@as(usize, 2), c1.len);
    const seq_started = c1[0].variant.?.start_child_workflow_execution.seq;
    const seq_pending = c1[1].variant.?.start_child_workflow_execution.seq;
    const expected = [_]ExpectedMarker{.{ .label = .{ .id = "child-start", .label = "Child Start" } }};
    try expectMarkers(a, c1[0].event_group_markers.items, &expected);
    try expectMarkers(a, c1[1].event_group_markers.items, &expected);

    // Resolve kid_started -> workflow cancels kid_started (immediate RequestCancelExternalWorkflowExecution)
    // and kid_pending (CancelChildWorkflowExecution with empty markers because run_id == null).
    const c2 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{
        .seq = seq_started,
        .status = .{ .succeeded = .{ .run_id = "kid-run-1" } },
    } }), a));
    var saw_immediate_req = false;
    var saw_pending_cancel_cmd = false;
    for (c2) |cmd| {
        const v = cmd.variant orelse continue;
        switch (v) {
            .request_cancel_external_workflow_execution => |req| {
                saw_immediate_req = true;
                try testing.expectEqualStrings("kid-started", req.workflow_execution.?.workflow_id);
                try expectMarkers(a, cmd.event_group_markers.items, &expected);
            },
            .cancel_child_workflow_execution => {
                saw_pending_cancel_cmd = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            else => {},
        }
    }
    try testing.expect(saw_immediate_req and saw_pending_cancel_cmd);

    // Now resolve kid_pending's start (runs outside any coroutine in resolveChildStart) -> deferred
    // RequestCancelExternalWorkflowExecution must ALSO carry kid_pending's start_event_groups!
    const c3 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_child_workflow_execution_start = .{
        .seq = seq_pending,
        .status = .{ .succeeded = .{ .run_id = "kid-run-2" } },
    } }), a));
    try testing.expectEqual(@as(usize, 1), c3.len);
    const req2 = c3[0].variant.?.request_cancel_external_workflow_execution;
    try testing.expectEqualStrings("kid-pending", req2.workflow_execution.?.workflow_id);
    try expectMarkers(a, c3[0].event_group_markers.items, &expected);
}

// ---------------------------------------------------------------- invariant 3: local activity backoff & retry

const LocalBackoffWf = workflow.Def("LocalBackoffWf", struct {
    fn run(ctx: *workflow.Context) anyerror!void {
        const fut = blk: {
            var la_scope = try ctx.enterEventGroup(.{ .id = "la-group", .label = "LA Group" });
            defer la_scope.exit();
            break :blk ctx.executeLocalActivityByName(void, "RetriedLA", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        };
        // Scope has already exited when the workflow awaits the local activity!
        var other = try ctx.enterEventGroup(.{ .id = "other-group", .label = "Other" });
        defer other.exit();
        try fut.get();
    }
}.run);

test "event group scope: invariant 3 - local activity backoff timer and retries re-attach captured markers" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, LocalBackoffWf.registered, .{});
    defer inst.destroy();

    const expected = [_]ExpectedMarker{.{ .label = .{ .id = "la-group", .label = "LA Group" } }};

    // Attempt 1: ScheduleLocalActivity carries la-group.
    const c1 = commandsOf(try inst.activate(&try initActivation(a, "LocalBackoffWf", .{}), a));
    try testing.expectEqual(@as(usize, 1), c1.len);
    const seq1 = c1[0].variant.?.schedule_local_activity.seq;
    try expectMarkers(a, c1[0].event_group_markers.items, &expected);

    // DoBackoff (out-of-coroutine): StartTimer carries la-group.
    const c2 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_activity = .{
        .seq = seq1,
        .result = .{ .status = .{ .backoff = .{ .attempt = 2, .backoff_duration = .{ .seconds = 3 } } } },
    } }), a));
    try testing.expectEqual(@as(usize, 1), c2.len);
    const timer_seq = c2[0].variant.?.start_timer.seq;
    try expectMarkers(a, c2[0].event_group_markers.items, &expected);

    // FireTimer (out-of-coroutine): retried ScheduleLocalActivity carries la-group.
    const c3 = commandsOf(try inst.activate(&try oneJob(a, .{ .fire_timer = .{ .seq = timer_seq } }), a));
    try testing.expectEqual(@as(usize, 1), c3.len);
    try testing.expectEqual(@as(u32, 2), c3[0].variant.?.schedule_local_activity.attempt);
    try expectMarkers(a, c3[0].event_group_markers.items, &expected);
}

// ---------------------------------------------------------------- invariant 4: continueAsNew before defer unwinds

const ContinueAsNewWf = workflow.Def("ContinueAsNewWf", struct {
    fn run(ctx: *workflow.Context) anyerror!void {
        var g = try ctx.enterEventGroup(.{ .id = "can-group", .label = "Continue" });
        defer g.exit();
        return ctx.continueAsNewByName("ContinueAsNewWf", .{}, .{});
    }
}.run);

const FailAfterNextCanInterceptor = struct {
    pub fn interceptWorkflow(_: *FailAfterNextCanInterceptor, _: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        return .{ .outbound = interceptor.WorkflowOutbound.from(Outbound, &outbound_inst) };
    }

    const Outbound = struct {
        fail_second: bool = false,
        calls: usize = 0,

        pub fn continueAsNew(o: *Outbound, input: interceptor.ContinueAsNewInput, next: interceptor.WorkflowOutbound.Next) interceptor.WorkflowOutbound.ContinueAsNewError!void {
            o.calls += 1;
            try next.continueAsNew(input);
            if (o.fail_second and o.calls == 2) return error.InvalidOptions;
        }
    };

    var outbound_inst: Outbound = .{};
};

const ContinueAsNewRestoreWf = workflow.Def("ContinueAsNewRestoreWf", struct {
    fn run(ctx: *workflow.Context) anyerror!void {
        {
            var g1 = try ctx.enterEventGroup(.{ .id = "first-can", .label = "First" });
            defer g1.exit();
            try testing.expectEqual(error.ContinueAsNew, ctx.continueAsNewByName("FirstNext", .{}, .{}));
        }
        {
            var g2 = try ctx.enterEventGroup(.{ .id = "second-can", .label = "Second" });
            defer g2.exit();
            try testing.expectEqual(error.InvalidOptions, ctx.continueAsNewByName("SecondNext", .{}, .{}));
        }
        return error.ContinueAsNew;
    }
}.run);

test "event group scope: invariant 4 - continueAsNew captures markers before defer unwinds and restores on error" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    // Basic defer-unwind capture.
    {
        const inst = try create(testing.allocator, ContinueAsNewWf.registered, .{});
        defer inst.destroy();

        const cmds = commandsOf(try inst.activate(&try initActivation(a, "ContinueAsNewWf", .{}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expect(cmds[0].variant.? == .continue_as_new_workflow_execution);
        try expectMarkers(a, cmds[0].event_group_markers.items, &.{
            .{ .label = .{ .id = "can-group", .label = "Continue" } },
        });
    }

    // Interceptor failure after calling `next` restores previous continue_as_new_event_groups.
    {
        FailAfterNextCanInterceptor.outbound_inst = .{ .fail_second = true, .calls = 0 };
        var ic: FailAfterNextCanInterceptor = .{};
        const interceptors = [_]interceptor.Worker{interceptor.Worker.from(FailAfterNextCanInterceptor, &ic)};
        const inst = try create(testing.allocator, ContinueAsNewRestoreWf.registered, .{ .interceptors = &interceptors });
        defer inst.destroy();

        const cmds = commandsOf(try inst.activate(&try initActivation(a, "ContinueAsNewRestoreWf", .{}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expectEqualStrings("FirstNext", cmds[0].variant.?.continue_as_new_workflow_execution.workflow_type);
        try expectMarkers(a, cmds[0].event_group_markers.items, &.{
            .{ .label = .{ .id = "first-can", .label = "First" } },
        });
    }
}

// ---------------------------------------------------------------- invariant 5: terminal commands

const TerminalWf = workflow.Def("TerminalWf", struct {
    fn run(ctx: *workflow.Context, mode: []const u8) anyerror![]const u8 {
        var g = try ctx.enterEventGroup(.{ .id = "term-group", .label = "Terminal" });
        defer g.exit();
        if (std.mem.eql(u8, mode, "complete")) return "ok";
        if (std.mem.eql(u8, mode, "fail")) return error.WorkflowBoom;
        try ctx.io().sleep(.fromSeconds(30), .awake);
        return "unreachable";
    }
}.run);

test "event group scope: invariant 5 - terminal commands carry empty markers" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    // CompleteWorkflowExecution
    {
        const inst = try create(testing.allocator, TerminalWf.registered, .{});
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "TerminalWf", .{@as([]const u8, "complete")}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expect(cmds[0].variant.? == .complete_workflow_execution);
        try expectMarkers(a, cmds[0].event_group_markers.items, &.{});
    }

    // FailWorkflowExecution
    {
        const inst = try create(testing.allocator, TerminalWf.registered, .{});
        defer inst.destroy();
        const cmds = commandsOf(try inst.activate(&try initActivation(a, "TerminalWf", .{@as([]const u8, "fail")}), a));
        try testing.expectEqual(@as(usize, 1), cmds.len);
        try testing.expect(cmds[0].variant.? == .fail_workflow_execution);
        try expectMarkers(a, cmds[0].event_group_markers.items, &.{});
    }

    // CancelWorkflowExecution
    {
        const inst = try create(testing.allocator, TerminalWf.registered, .{});
        defer inst.destroy();
        _ = try inst.activate(&try initActivation(a, "TerminalWf", .{@as([]const u8, "cancel")}), a);
        const cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .cancel_workflow = .{} }), a));
        var saw_cancel = false;
        for (cmds) |cmd| {
            const v = cmd.variant orelse continue;
            if (v == .cancel_workflow_execution) {
                saw_cancel = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            }
        }
        try testing.expect(saw_cancel);
    }
}

// ---------------------------------------------------------------- exit in read-only contexts

const ExitReadOnlyChecks = struct {
    const QExitActive = workflow.QueryDef("exit_active", fn () []const u8);
    const QExitInert = workflow.QueryDef("exit_inert", fn () []const u8);
    const QExitAlready = workflow.QueryDef("exit_already", fn () []const u8);
    const UBuffered = workflow.UpdateDef("buf_upd", fn () []const u8);
    const SigEmit = workflow.SignalDef("emit", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        active_scope: workflow.EventGroupScope = .{},
        inert_scope: workflow.EventGroupScope = .{},
        exited_scope: workflow.EventGroupScope = .{},
        emit_now: bool = false,

        fn queryExitActive(s: *State) []const u8 {
            s.active_scope.exit();
            return "unexpected";
        }

        fn queryExitInert(s: *State) []const u8 {
            s.inert_scope.exit();
            return "inert-ok";
        }

        fn queryExitAlready(s: *State) []const u8 {
            s.exited_scope.exit();
            return "already-ok";
        }

        fn validateBuffered(s: *State) void {
            // Runs inline on the registering workflow fiber where cur.id == active_scope.fiber_id.
            s.active_scope.exit();
        }

        fn updateBuffered(_: *State) []const u8 {
            return "unexpected";
        }

        fn onEmit(s: *State) void {
            s.emit_now = true;
        }

        fn shouldEmit(s: *State) bool {
            return s.emit_now;
        }
    };

    fn run(ctx: *workflow.Context) anyerror!void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };

        s.exited_scope = try ctx.enterEventGroup(.{ .id = "already-gone", .label = "Gone" });
        s.exited_scope.exit();

        s.active_scope = try ctx.enterEventGroup(.{ .id = "still-active", .label = "Still Active" });
        defer s.active_scope.exit();

        try ctx.setQueryHandler(QExitActive, s, State.queryExitActive);
        try ctx.setQueryHandler(QExitInert, s, State.queryExitInert);
        try ctx.setQueryHandler(QExitAlready, s, State.queryExitAlready);
        try ctx.setSignalHandler(SigEmit, s, State.onEmit);

        // `buf_upd` was delivered in the same activation before registration, so
        // `setUpdateHandlerWithValidator` validates it inline on this fiber while `active_scope` is active.
        try ctx.setUpdateHandlerWithValidator(UBuffered, s, State.updateBuffered, State.validateBuffered);
        try testing.expect(!s.active_scope.exited);
        _ = ctx.executeActivityByName(void, "AfterBufferedValidator", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});

        try ctx.await(s, State.shouldEmit);
        try testing.expect(!s.active_scope.exited);
        _ = ctx.executeActivityByName(void, "AfterQueryExits", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }
};
const ExitReadOnlyChecksWf = workflow.Def("ExitReadOnlyChecks", ExitReadOnlyChecks.run);

test "event group scope: exit on active scope in query and inline buffered-update validator triggers ReadOnlyViolation, inert and exited scopes succeed" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    const inst = try create(testing.allocator, ExitReadOnlyChecksWf.registered, .{});
    defer inst.destroy();

    const expected = [_]ExpectedMarker{.{ .label = .{ .id = "still-active", .label = "Still Active" } }};

    // Activation 1: initialize workflow and deliver buf_upd before its handler is registered so
    // `setUpdateHandlerWithValidator` validates buf_upd inline on the registering fiber;
    // active_scope.exit() must be refused with ReadOnlyViolation and leave the scope active.
    var act1 = try initActivation(a, "ExitReadOnlyChecks", .{});
    try act1.jobs.append(a, .{ .variant = .{ .do_update = .{
        .id = "u-buf",
        .protocol_instance_id = "p-buf",
        .name = "buf_upd",
        .run_validator = true,
    } } });
    const c1 = commandsOf(try inst.activate(&act1, a));
    var saw_rejected = false;
    var saw_after_validator = false;
    for (c1) |cmd| {
        const v = cmd.variant orelse continue;
        switch (v) {
            .update_response => |ur| {
                saw_rejected = true;
                try testing.expectEqualStrings("p-buf", ur.protocol_instance_id);
                try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(ur.response.?.rejected).?);
                try expectMarkers(a, cmd.event_group_markers.items, &.{});
            },
            .schedule_activity => |sa_cmd| {
                saw_after_validator = true;
                try testing.expectEqualStrings("AfterBufferedValidator", sa_cmd.activity_type);
                try expectMarkers(a, cmd.event_group_markers.items, &expected);
            },
            else => {},
        }
    }
    try testing.expect(saw_rejected and saw_after_validator);

    // Activation 2: query calling exit() on active scope fails with ReadOnlyViolation.
    const c2 = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = .{
        .query_id = "q-active",
        .query_type = "exit_active",
    } }), a));
    try testing.expectEqual(@as(usize, 1), c2.len);
    const qr_active = c2[0].variant.?.respond_to_query;
    try testing.expectEqualStrings("ReadOnlyViolation", failure_mod.applicationType(qr_active.variant.?.failed).?);

    // Activation 3: query calling exit() on default-initialized inert scope succeeds.
    const c3 = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = .{
        .query_id = "q-inert",
        .query_type = "exit_inert",
    } }), a));
    try testing.expectEqual(@as(usize, 1), c3.len);
    const qr_inert = c3[0].variant.?.respond_to_query;
    try testing.expectEqualStrings("inert-ok", try converter.fromPayload([]const u8, a, qr_inert.variant.?.succeeded.response.?));

    // Activation 4: query calling exit() on already-exited scope succeeds.
    const c4 = commandsOf(try inst.activate(&try oneJob(a, .{ .query_workflow = .{
        .query_id = "q-already",
        .query_type = "exit_already",
    } }), a));
    try testing.expectEqual(@as(usize, 1), c4.len);
    const qr_already = c4[0].variant.?.respond_to_query;
    try testing.expectEqualStrings("already-ok", try converter.fromPayload([]const u8, a, qr_already.variant.?.succeeded.response.?));

    // Activation 5: signal workflow to emit AfterQueryExits -> active_scope must still be active.
    const c5 = commandsOf(try inst.activate(&try oneJob(a, .{ .signal_workflow = .{
        .signal_name = "emit",
        .originating_event_id = 55,
    } }), a));
    var saw_after_queries = false;
    for (c5) |cmd| {
        const v = cmd.variant orelse continue;
        if (v == .schedule_activity and std.mem.eql(u8, v.schedule_activity.activity_type, "AfterQueryExits")) {
            saw_after_queries = true;
            try expectMarkers(a, cmd.event_group_markers.items, &expected);
        }
    }
    try testing.expect(saw_after_queries);
}

// ---------------------------------------------------------------- replay compatibility

const replay_signal_history = @embedFile("../testdata/signal_history.json");
const replay_update_history = @embedFile("../testdata/update_history.json");

const ReplayFixtures = struct {
    const Approve = workflow.SignalDef("approve", fn (approver: []const u8) void);

    const Approvals = struct {
        ctx: *workflow.Context,
        greetings: std.ArrayList([]const u8) = .empty,
        received: usize = 0,

        fn approve(s: *Approvals, approver: []const u8) anyerror!void {
            var step = try s.ctx.enterEventGroups(&.{
                .{ .id = "approval-handler", .label = "Approve" },
                .{ .id = approver },
            });
            defer step.exit();
            s.received += 1;
            const greeting = try s.ctx.executeActivityByName([]const u8, "Greet", .{ .start_to_close_timeout = .fromSeconds(10) }, .{approver}).get();
            try s.greetings.append(s.ctx.allocator(), greeting);
        }

        fn approveWithoutActivity(s: *Approvals, approver: []const u8) anyerror!void {
            var step = try s.ctx.enterEventGroup(.{ .id = "approval-handler", .label = "Approve" });
            defer step.exit();
            s.received += 1;
            try s.greetings.append(s.ctx.allocator(), approver);
        }

        fn enough(s: *Approvals) bool {
            return s.received >= 2;
        }
    };

    fn collect(ctx: *workflow.Context, comptime handler: anytype) anyerror![]const u8 {
        var main_group = try ctx.enterEventGroup(.{ .id = "collect-main", .label = "Collect Approvals" });
        defer main_group.exit();
        const s = try ctx.allocator().create(Approvals);
        s.* = .{ .ctx = ctx };
        try ctx.io().sleep(.fromSeconds(2), .awake);
        try ctx.setSignalHandler(Approve, s, handler);
        try ctx.await(s, Approvals.enough);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return std.mem.join(ctx.allocator(), " ", s.greetings.items);
    }

    fn collectApprovals(ctx: *workflow.Context) anyerror![]const u8 {
        return collect(ctx, Approvals.approve);
    }
    const CollectApprovals = workflow.Def("CollectApprovals", collectApprovals);

    fn collectApprovalsChanged(ctx: *workflow.Context) anyerror![]const u8 {
        return collect(ctx, Approvals.approveWithoutActivity);
    }
    const CollectApprovalsChanged = workflow.Def("CollectApprovals", collectApprovalsChanged);

    const Set = workflow.UpdateDef("set", fn (value: i64) i64);
    const Greet = workflow.UpdateDef("greet", fn (name: []const u8) []const u8);
    const Done = workflow.SignalDef("done", fn () void);

    const UpdateState = struct {
        ctx: *workflow.Context,
        value: i64 = 0,
        greetings: std.ArrayList([]const u8) = .empty,
        done: bool = false,

        fn set(s: *UpdateState, value: i64) workflow.EnterEventGroupError!i64 {
            var g = try s.ctx.enterEventGroup(.{ .id = "update-set", .label = "Set Value" });
            defer g.exit();
            defer s.value = value;
            return s.value;
        }

        fn positive(_: *UpdateState, value: i64) error{NotPositive}!void {
            if (value <= 0) return error.NotPositive;
        }

        fn greet(s: *UpdateState, name: []const u8) anyerror![]const u8 {
            var g = try s.ctx.enterEventGroups(&.{
                .{ .id = "update-greet", .label = "Greet Update" },
                .{ .id = name },
            });
            defer g.exit();
            const greeting = try s.ctx.executeActivityByName([]const u8, "Greet", .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
            try s.greetings.append(s.ctx.allocator(), greeting);
            return greeting;
        }

        fn greetWithoutActivity(s: *UpdateState, name: []const u8) anyerror![]const u8 {
            var g = try s.ctx.enterEventGroup(.{ .id = "update-greet", .label = "Greet Update" });
            defer g.exit();
            try s.greetings.append(s.ctx.allocator(), name);
            return name;
        }

        fn finish(s: *UpdateState) workflow.EnterEventGroupError!void {
            var g = try s.ctx.enterEventGroup(.{ .id = "signal-done" });
            defer g.exit();
            s.done = true;
        }

        fn finished(s: *UpdateState) bool {
            return s.done;
        }
    };

    fn handleUpdatesImpl(ctx: *workflow.Context, comptime greet_fn: anytype) anyerror![]const u8 {
        var main_group = try ctx.enterEventGroups(&.{
            .{ .id = "updates-main", .label = "Handle Updates" },
        });
        defer main_group.exit();
        const s = try ctx.allocator().create(UpdateState);
        s.* = .{ .ctx = ctx };
        try ctx.setUpdateHandlerWithValidator(Set, s, UpdateState.set, UpdateState.positive);
        try ctx.setUpdateHandler(Greet, s, greet_fn);
        try ctx.setSignalHandler(Done, s, UpdateState.finish);
        try ctx.await(s, UpdateState.finished);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return ctx.allocator().print("{d} {s}", .{ s.value, try std.mem.join(ctx.allocator(), " ", s.greetings.items) });
    }

    fn handleUpdates(ctx: *workflow.Context) anyerror![]const u8 {
        return handleUpdatesImpl(ctx, UpdateState.greet);
    }
    const HandleUpdates = workflow.Def("HandleUpdates", handleUpdates);

    fn handleUpdatesChanged(ctx: *workflow.Context) anyerror![]const u8 {
        return handleUpdatesImpl(ctx, UpdateState.greetWithoutActivity);
    }
    const HandleUpdatesChanged = workflow.Def("HandleUpdates", handleUpdatesChanged);
};

test "event group scope: WorkflowReplayer replays pre-existing signal and update histories with scopes and catches nondeterminism" {
    {
        var ok: testing_mod.WorkflowReplayer = .init(testing.allocator, testing.io);
        defer ok.deinit();
        try ok.registerWorkflow(ReplayFixtures.CollectApprovals);
        try ok.replayHistoryJson(replay_signal_history);

        var changed: testing_mod.WorkflowReplayer = .init(testing.allocator, testing.io);
        defer changed.deinit();
        try changed.registerWorkflow(ReplayFixtures.CollectApprovalsChanged);
        try testing.expectError(error.Nondeterminism, changed.replayHistoryJson(replay_signal_history));
    }
    {
        var ok: testing_mod.WorkflowReplayer = .init(testing.allocator, testing.io);
        defer ok.deinit();
        try ok.registerWorkflow(ReplayFixtures.HandleUpdates);
        try ok.replayHistoryJson(replay_update_history);

        var changed: testing_mod.WorkflowReplayer = .init(testing.allocator, testing.io);
        defer changed.deinit();
        try changed.registerWorkflow(ReplayFixtures.HandleUpdatesChanged);
        try testing.expectError(error.Nondeterminism, changed.replayHistoryJson(replay_update_history));
    }
}

// ---------------------------------------------------------------- cross-coroutine exit with stack reuse

const StaleGuardExit = struct {
    const Begin = workflow.SignalDef("begin", fn () void);
    const Hold = workflow.SignalDef("hold", fn () void);
    const End = workflow.SignalDef("end", fn () void);

    const State = struct {
        ctx: *workflow.Context,
        guard: workflow.EventGroupScope = .{},

        fn onBegin(s: *State) anyerror!void {
            s.guard = try s.ctx.enterEventGroup(.{ .id = "span", .label = "Span" });
        }

        fn onHold(s: *State) anyerror!void {
            try s.ctx.io().sleep(.fromSeconds(600), .awake);
        }

        fn onEnd(s: *State) anyerror!void {
            var own = try s.ctx.enterEventGroup(.{ .id = "end-own", .label = "End Own" });
            defer own.exit();
            s.guard.exit();
            _ = s.ctx.executeActivityByName(void, "AfterStaleExit", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
        }
    };

    var last_state: ?*State = null;

    fn run(ctx: *workflow.Context) anyerror!void {
        const s = try ctx.allocator().create(State);
        s.* = .{ .ctx = ctx };
        last_state = s;
        try ctx.setSignalHandler(Begin, s, State.onBegin);
        try ctx.setSignalHandler(Hold, s, State.onHold);
        try ctx.setSignalHandler(End, s, State.onEnd);
        try ctx.io().sleep(.fromSeconds(600), .awake);
    }
};
const StaleGuardExitWf = workflow.Def("StaleGuardExit", StaleGuardExit.run);

test "event group scope: exit from another handler coroutine warns even when the entering coroutine's stack is reused" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    // `with_hold = true`: a blocked `hold` handler takes the stack released by `begin`.
    // `with_hold = false`: `end` immediately reuses `begin`'s pooled stack at the same Fiber address.
    // In both cases `end` is a different coroutine (distinct Fiber.id) and must warn, leave
    // `guard.exited == false`, and preserve its own implicit + explicit scopes.
    inline for (.{ true, false }) |with_hold| {
        var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
        defer recorder.arena.deinit();

        const inst = try create(testing.allocator, StaleGuardExitWf.registered, .{ .logger = recorder.sink() });
        defer inst.destroy();

        _ = try inst.activate(&try initActivation(a, "StaleGuardExit", .{}), a);
        _ = try inst.activate(&try oneJob(a, .{ .signal_workflow = .{ .signal_name = "begin", .originating_event_id = 5 } }), a);
        if (with_hold) _ = try inst.activate(&try oneJob(a, .{ .signal_workflow = .{ .signal_name = "hold", .originating_event_id = 7 } }), a);
        const end_cmds = commandsOf(try inst.activate(&try oneJob(a, .{ .signal_workflow = .{ .signal_name = "end", .originating_event_id = 9 } }), a));

        const s = StaleGuardExit.last_state.?;
        try testing.expectEqual(@as(usize, 1), recorder.count);
        try testing.expect(std.mem.find(u8, recorder.last_message, "EventGroupScope.exit: called from another coroutine") != null);
        try testing.expect(!s.guard.exited);

        var saw_activity = false;
        for (end_cmds) |cmd| {
            const v = cmd.variant orelse continue;
            if (v == .schedule_activity and std.mem.eql(u8, v.schedule_activity.activity_type, "AfterStaleExit")) {
                saw_activity = true;
                try expectMarkers(a, cmd.event_group_markers.items, &.{
                    .{ .inbound_event = 9 },
                    .{ .label = .{ .id = "end-own", .label = "End Own" } },
                });
            }
        }
        try testing.expect(saw_activity);
    }
}

// ---------------------------------------------------------------- exit inside sideEffect callback

const ExitInSideEffect = struct {
    fn compute(scope: *workflow.EventGroupScope) u64 {
        scope.exit();
        return 7;
    }

    fn run(ctx: *workflow.Context) anyerror!void {
        var scope = try ctx.enterEventGroup(.{ .id = "se-scope", .label = "SE Scope" });
        defer scope.exit();
        const v = try ctx.sideEffect(u64, &scope, compute);
        try testing.expectEqual(@as(u64, 7), v);
        try testing.expect(!scope.exited);
        _ = ctx.executeActivityByName(void, "AfterSideEffectExit", .{ .start_to_close_timeout = .fromSeconds(5) }, .{});
    }
};
const ExitInSideEffectWf = workflow.Def("ExitInSideEffect", ExitInSideEffect.run);

test "event group scope: exit on active scope inside sideEffect callback warns and leaves scope active" {
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    const a = scratch.allocator();

    var recorder: WarnRecorder = .{ .arena = .init(testing.allocator) };
    defer recorder.arena.deinit();

    const inst = try create(testing.allocator, ExitInSideEffectWf.registered, .{ .logger = recorder.sink() });
    defer inst.destroy();

    const c1 = commandsOf(try inst.activate(&try initActivation(a, "ExitInSideEffect", .{}), a));
    try testing.expectEqual(@as(usize, 1), recorder.count);
    try testing.expect(std.mem.find(u8, recorder.last_message, "EventGroupScope.exit: called inside a sideEffect") != null);

    var se_seq: ?u32 = null;
    for (c1) |cmd| {
        const v = cmd.variant orelse continue;
        if (v == .schedule_local_activity) {
            se_seq = v.schedule_local_activity.seq;
            try expectMarkers(a, cmd.event_group_markers.items, &.{
                .{ .label = .{ .id = "se-scope", .label = "SE Scope" } },
            });
        }
    }
    try testing.expect(se_seq != null);

    const c2 = commandsOf(try inst.activate(&try oneJob(a, .{ .resolve_activity = .{
        .seq = se_seq.?,
        .result = .{ .status = .{ .completed = .{ .result = try converter.toPayload(a, @as(u64, 7)) } } },
    } }), a));
    var saw_after = false;
    for (c2) |cmd| {
        const v = cmd.variant orelse continue;
        if (v == .schedule_activity and std.mem.eql(u8, v.schedule_activity.activity_type, "AfterSideEffectExit")) {
            saw_after = true;
            try expectMarkers(a, cmd.event_group_markers.items, &.{
                .{ .label = .{ .id = "se-scope", .label = "SE Scope" } },
            });
        }
    }
    try testing.expect(saw_after);
}
