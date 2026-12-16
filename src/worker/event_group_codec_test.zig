//! Isolation of `event_group_markers` codec and external-storage context in worker
//! completion passes (`worker/common.zig`) and client history passes (`client.zig`).

const std = @import("std");
const common = @import("common.zig");
const client_mod = @import("../client.zig");
const bridge = @import("../bridge.zig");
const proto = @import("../proto.zig");
const converter = @import("../converter.zig");
const payload_pass = @import("../converter/storage.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;
const Client = client_mod.Client;
const GrpcRequest = bridge.Connection.GrpcRequest;

const act_pb = proto.coresdk.workflow_activation;
const cmd_pb = proto.coresdk.workflow_commands;
const done_pb = proto.coresdk.workflow_completion;
const sdk_v1 = proto.temporal.api.sdk.v1;
const history_v1 = proto.temporal.api.history.v1;
const wfs = proto.temporal.api.workflowservice.v1;
const nexus_v1 = proto.temporal.api.nexus.v1;

const closed_port = "127.0.0.1:1";

fn formatContext(arena: Allocator, ctx: *const converter.Context) error{OutOfMemory}![]const u8 {
    if (ctx.nexus) |n| {
        return arena.print("nexus:{s}|{s}/{s}/{s}|wf={s}|{s}|act={s}|{s}", .{
            ctx.namespace,
            n.endpoint,
            n.service,
            n.operation,
            ctx.workflow_id,
            ctx.workflow_type,
            ctx.activity_type,
            ctx.activity_id,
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

fn payloadMetadata(p: converter.Payload, key: []const u8) ?[]const u8 {
    for (p.metadata.items) |entry| {
        if (std.mem.eql(u8, entry.key, key)) return entry.value;
    }
    return null;
}

/// A strict context-verifying codec: on encode it stamps the formatted `converter.Context`
/// into payload metadata; on decode it requires the decoding context to match the stamped
/// context or fails with `error.CodecFailed`. Payloads it did not encode pass through.
const ContextStampCodec = struct {
    const encoding = "test/context-stamped";
    const ctx_key = "x-test-ctx";
    const orig_enc_key = "x-orig-encoding";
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
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *dst| {
            var coded = try converter.payloadWithEncoding(arena, encoding, try arena.dupe(u8, p.data));
            try coded.metadata.append(arena, .{ .key = ctx_key, .value = tag });
            if (payloadMetadata(p, "encoding")) |orig| {
                try coded.metadata.append(arena, .{ .key = orig_enc_key, .value = try arena.dupe(u8, orig) });
            }
            dst.* = coded;
        }
        return out;
    }

    fn decodeWithContext(_: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const expected = try formatContext(arena, context);
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *dst| {
            const enc = payloadMetadata(p, "encoding") orelse "";
            if (!std.mem.eql(u8, enc, encoding)) {
                dst.* = p;
                continue;
            }
            const stamped = payloadMetadata(p, ctx_key) orelse return error.CodecFailed;
            if (!std.mem.eql(u8, stamped, expected)) return error.CodecFailed;
            var restored: converter.Payload = .{ .data = try arena.dupe(u8, p.data) };
            if (payloadMetadata(p, orig_enc_key)) |orig| {
                try restored.metadata.append(arena, .{ .key = "encoding", .value = try arena.dupe(u8, orig) });
            }
            dst.* = restored;
        }
        return out;
    }
};

/// In-memory external storage driver that records the formatted `converter.Context` and
/// stored payload for every `store` call.
const RecordingStorageDriver = struct {
    arena: Allocator,
    mutex: Io.Mutex = .init,
    entries: std.ArrayList(Entry) = .empty,
    retrieve_calls: usize = 0,

    const Entry = struct {
        ctx: []const u8,
        payload: converter.Payload,
    };

    fn driver(self: *RecordingStorageDriver) converter.StorageDriver {
        return .{
            .name = "recording-test",
            .driver_type = "memory",
            .ptr = self,
            .vtable = &.{ .store = storeFn, .retrieve = retrieveFn },
        };
    }

    fn storeFn(ptr: *anyopaque, arena: Allocator, io: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.StorageError![]converter.StorageClaim {
        const self: *RecordingStorageDriver = @ptrCast(@alignCast(ptr));
        const tag = try formatContext(arena, context);
        const claims = try arena.alloc(converter.StorageClaim, payloads.len);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (payloads, claims) |p, *claim| {
            const idx = self.entries.items.len;
            try self.entries.append(self.arena, .{
                .ctx = try self.arena.dupe(u8, tag),
                .payload = try p.dupe(self.arena),
            });
            const entry = try arena.create(converter.StorageClaim.Entry);
            entry.* = .{ .key = "i", .value = try arena.print("{d}", .{idx}) };
            claim.* = .{ .data = entry[0..1] };
        }
        return claims;
    }

    fn retrieveFn(ptr: *anyopaque, arena: Allocator, io: Io, claims: []const converter.StorageClaim) converter.StorageError![]converter.Payload {
        const self: *RecordingStorageDriver = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.retrieve_calls += 1;
        const out = try arena.alloc(converter.Payload, claims.len);
        for (claims, out) |claim, *dst| {
            const raw = claim.get("i") orelse return error.StorageFailed;
            const idx = std.fmt.parseInt(usize, raw, 10) catch return error.StorageFailed;
            if (idx >= self.entries.items.len) return error.StorageFailed;
            dst.* = try self.entries.items[idx].payload.dupe(arena);
        }
        return out;
    }

    fn entryFor(self: *const RecordingStorageDriver, ref: converter.Payload, arena: Allocator) error{ OutOfMemory, InvalidPayload }!Entry {
        const decoded = try converter.StorageReference.decode(arena, ref);
        const raw = decoded.claim.get("i") orelse return error.InvalidPayload;
        const idx = std.fmt.parseInt(usize, raw, 10) catch return error.InvalidPayload;
        if (idx >= self.entries.items.len) return error.InvalidPayload;
        return self.entries.items[idx];
    }
};

const MarkerSpec = struct {
    id: []const u8,
    label: []const u8,
    null_id: []const u8,
    event_id: i64,
    update_id: []const u8,

    fn build(self: MarkerSpec, a: Allocator) error{OutOfMemory}!std.ArrayList(sdk_v1.EventGroupMarker) {
        var markers: std.ArrayList(sdk_v1.EventGroupMarker) = .empty;
        try markers.append(a, .{ .variant = .{ .label = .{ .id = self.id, .label = try converter.toPayload(a, self.label) } } });
        try markers.append(a, .{ .variant = .{ .label = .{ .id = self.null_id, .label = null } } });
        try markers.append(a, .{ .variant = .{ .inbound_event = .{ .inbound_event_id = self.event_id } } });
        try markers.append(a, .{ .variant = .{ .inbound_update = .{ .inbound_update_id = self.update_id } } });
        return markers;
    }

    fn buildEncoded(self: MarkerSpec, a: Allocator, pipeline: payload_pass.Pipeline, context: *const converter.Context) anyerror!std.ArrayList(sdk_v1.EventGroupMarker) {
        var markers = try self.build(a);
        try payload_pass.encodeMessage(std.ArrayList(sdk_v1.EventGroupMarker), &markers, pipeline, a, testing.io, context, &.{});
        return markers;
    }

    fn expectNonPayloads(self: MarkerSpec, markers: []const sdk_v1.EventGroupMarker) error{ TestExpectedEqual, TestUnexpectedResult }!void {
        try testing.expectEqual(@as(usize, 4), markers.len);
        try testing.expectEqualStrings(self.id, markers[0].variant.?.label.id);
        try testing.expectEqualStrings(self.null_id, markers[1].variant.?.label.id);
        try testing.expect(markers[1].variant.?.label.label == null);
        try testing.expectEqual(self.event_id, markers[2].variant.?.inbound_event.inbound_event_id);
        try testing.expectEqualStrings(self.update_id, markers[3].variant.?.inbound_update.inbound_update_id);
    }

    fn expectEncoded(self: MarkerSpec, storage_driver: *const RecordingStorageDriver, a: Allocator, markers: []const sdk_v1.EventGroupMarker, expected_ctx: []const u8) anyerror!void {
        try expectStoredUnderContext(storage_driver, a, markers[0].variant.?.label.label.?, expected_ctx);
        try self.expectNonPayloads(markers);
    }

    fn expectDecoded(self: MarkerSpec, a: Allocator, markers: []const sdk_v1.EventGroupMarker) anyerror!void {
        try expectPayloadText(a, markers[0].variant.?.label.label.?, self.label);
        try self.expectNonPayloads(markers);
    }
};

fn expectPayloadText(a: Allocator, payload: converter.Payload, expected: []const u8) anyerror!void {
    try testing.expectEqualStrings(expected, try converter.fromPayload([]const u8, a, payload));
}

fn expectStoredUnderContext(
    storage_driver: *const RecordingStorageDriver,
    arena: Allocator,
    payload: converter.Payload,
    expected_ctx: []const u8,
) anyerror!void {
    try testing.expect(converter.isStorageReference(payload));
    const entry = try storage_driver.entryFor(payload, arena);
    try testing.expectEqualStrings(expected_ctx, entry.ctx);
    try testing.expectEqualStrings(expected_ctx, payloadMetadata(entry.payload, ContextStampCodec.ctx_key) orelse "");
}

fn addHeaders(a: Allocator, headers: anytype, secret: []const u8, plain: []const u8) error{OutOfMemory}!void {
    try headers.append(a, .{ .key = "encoded-hdr", .value = try converter.toPayload(a, secret) });
    try headers.append(a, .{ .key = "plain-hdr", .value = try converter.toPayload(a, plain) });
}

fn expectHeadersEncoded(headers: anytype, expected_ctx: []const u8, plain_json: []const u8) error{ TestExpectedEqual, TestUnexpectedResult }!void {
    try testing.expect(!converter.isStorageReference(headers[0].value.?));
    try testing.expectEqualStrings(expected_ctx, payloadMetadata(headers[0].value.?, ContextStampCodec.ctx_key) orelse "");
    try testing.expect(payloadMetadata(headers[1].value.?, ContextStampCodec.ctx_key) == null);
    try testing.expectEqualStrings(plain_json, headers[1].value.?.data);
}

const CommandContexts = struct {
    activity: converter.Context,
    local_activity: converter.Context,
    child: converter.Context,
    signal_target: converter.Context,
    nexus: converter.Context,

    fn contextOf(self: *const CommandContexts, cmd: *const cmd_pb.WorkflowCommand) ?*const converter.Context {
        const variant = cmd.variant orelse return null;
        return switch (variant) {
            .schedule_activity => &self.activity,
            .schedule_local_activity => &self.local_activity,
            .start_child_workflow_execution => &self.child,
            .signal_external_workflow_execution => &self.signal_target,
            .schedule_nexus_operation => &self.nexus,
            else => null,
        };
    }

    fn headerFieldsOf(_: *const CommandContexts, cmd: *const cmd_pb.WorkflowCommand) []const []const u8 {
        const variant = cmd.variant orelse return &.{};
        return switch (variant) {
            .schedule_activity,
            .schedule_local_activity,
            .start_child_workflow_execution,
            .signal_external_workflow_execution,
            .continue_as_new_workflow_execution,
            => &.{"encoded-hdr"},
            else => &.{},
        };
    }
};

test "event group codec context: codeWithOwnContexts isolates event_group_markers across completion commands and activation jobs" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const codecs = [_]converter.PayloadCodec{ContextStampCodec.codec()};
    var storage_driver: RecordingStorageDriver = .{ .arena = a };
    const drivers = [_]converter.StorageDriver{storage_driver.driver()};
    const external_storage: converter.ExternalStorage = .{
        .drivers = &drivers,
        // Small non-zero threshold so stamped command/label payloads offload under their contexts.
        .payload_size_threshold = 48,
    };
    const pipeline: payload_pass.Pipeline = .{ .codecs = &codecs, .storage = &external_storage };

    const run_context: converter.Context = .{
        .namespace = "ns-main",
        .workflow_id = "wf-caller",
        .workflow_type = "CallerWorkflow",
    };
    const cmd_contexts: CommandContexts = .{
        .activity = .{ .namespace = "ns-main", .workflow_id = "wf-caller", .workflow_type = "CallerWorkflow", .activity_type = "RemoteActivity", .activity_id = "act-1" },
        .local_activity = .{ .namespace = "ns-main", .workflow_id = "wf-caller", .workflow_type = "CallerWorkflow", .activity_type = "LocalActivity", .activity_id = "local-2" },
        .child = .{ .namespace = "ns-main", .workflow_id = "wf-child", .workflow_type = "ChildWorkflow" },
        .signal_target = .{ .namespace = "ns-main", .workflow_id = "wf-target" },
        .nexus = .{ .namespace = "ns-main", .nexus = .{ .endpoint = "ep-1", .service = "svc-1", .operation = "op-1" } },
    };

    const run_tag = try formatContext(a, &run_context);
    const act_tag = try formatContext(a, &cmd_contexts.activity);
    const local_tag = try formatContext(a, &cmd_contexts.local_activity);
    const child_tag = try formatContext(a, &cmd_contexts.child);
    const sig_tag = try formatContext(a, &cmd_contexts.signal_target);
    const nexus_tag = try formatContext(a, &cmd_contexts.nexus);

    const specs = [_]MarkerSpec{
        .{ .id = "lbl-act", .label = "activity-group-label-payload", .null_id = "lbl-act-null", .event_id = 101, .update_id = "upd-act-1" },
        .{ .id = "lbl-local", .label = "local-activity-group-label-payload", .null_id = "lbl-local-null", .event_id = 102, .update_id = "upd-local-2" },
        .{ .id = "lbl-child", .label = "child-group-label-payload", .null_id = "lbl-child-null", .event_id = 103, .update_id = "upd-child-3" },
        .{ .id = "lbl-sig", .label = "signal-group-label-payload", .null_id = "lbl-sig-null", .event_id = 104, .update_id = "upd-sig-4" },
        .{ .id = "lbl-nexus", .label = "nexus-group-label-payload", .null_id = "lbl-nexus-null", .event_id = 105, .update_id = "upd-nexus-5" },
        .{ .id = "lbl-can", .label = "can-group-label-payload", .null_id = "lbl-can-null", .event_id = 106, .update_id = "upd-can-6" },
        .{ .id = "lbl-timer", .label = "timer-group-label-payload", .null_id = "lbl-timer-null", .event_id = 107, .update_id = "upd-timer-7" },
    };

    var sched_act: cmd_pb.ScheduleActivity = .{ .seq = 1, .activity_id = "act-1", .activity_type = "RemoteActivity" };
    try sched_act.arguments.append(a, try converter.toPayload(a, @as([]const u8, "activity-arg-payload-exceeding-threshold")));
    try addHeaders(a, &sched_act.headers, "act-secret-header", "act-plain-header");

    var sched_local: cmd_pb.ScheduleLocalActivity = .{ .seq = 2, .activity_id = "local-2", .activity_type = "LocalActivity" };
    try sched_local.arguments.append(a, try converter.toPayload(a, @as([]const u8, "local-activity-arg-payload-exceeding-threshold")));
    try addHeaders(a, &sched_local.headers, "local-secret-header", "local-plain-header");

    var start_child: cmd_pb.StartChildWorkflowExecution = .{ .seq = 3, .workflow_id = "wf-child", .workflow_type = "ChildWorkflow" };
    try start_child.input.append(a, try converter.toPayload(a, @as([]const u8, "child-input-payload-exceeding-threshold")));
    try addHeaders(a, &start_child.headers, "child-secret-header", "child-plain-header");

    var sig_ext: cmd_pb.SignalExternalWorkflowExecution = .{
        .seq = 4,
        .signal_name = "ping",
        .target = .{ .workflow_execution = .{ .namespace = "ns-main", .workflow_id = "wf-target" } },
    };
    try sig_ext.args.append(a, try converter.toPayload(a, @as([]const u8, "signal-arg-payload-exceeding-threshold")));
    try addHeaders(a, &sig_ext.headers, "sig-secret-header", "sig-plain-header");

    const sched_nexus: cmd_pb.ScheduleNexusOperation = .{
        .seq = 5,
        .endpoint = "ep-1",
        .service = "svc-1",
        .operation = "op-1",
        .input = try converter.toPayload(a, @as([]const u8, "nexus-input-payload-exceeding-threshold")),
    };

    // Header-only own pass: own_context == null, header_fields == &.{"encoded-hdr"}.
    var can: cmd_pb.ContinueAsNewWorkflowExecution = .{ .workflow_type = "NextWorkflow" };
    try can.arguments.append(a, try converter.toPayload(a, @as([]const u8, "can-arg-payload-exceeding-threshold")));
    try addHeaders(a, &can.headers, "can-secret-header", "can-plain-header");

    const act_markers = try specs[0].build(a);
    var commands: std.ArrayList(cmd_pb.WorkflowCommand) = .empty;
    try commands.append(a, .{ .variant = .{ .schedule_activity = sched_act }, .event_group_markers = act_markers });
    try commands.append(a, .{ .variant = .{ .schedule_local_activity = sched_local }, .event_group_markers = try specs[1].build(a) });
    try commands.append(a, .{ .variant = .{ .start_child_workflow_execution = start_child }, .event_group_markers = try specs[2].build(a) });
    try commands.append(a, .{ .variant = .{ .signal_external_workflow_execution = sig_ext }, .event_group_markers = try specs[3].build(a) });
    try commands.append(a, .{ .variant = .{ .schedule_nexus_operation = sched_nexus }, .event_group_markers = try specs[4].build(a) });
    try commands.append(a, .{ .variant = .{ .continue_as_new_workflow_execution = can }, .event_group_markers = try specs[5].build(a) });
    try commands.append(a, .{ .variant = .{ .start_timer = .{ .seq = 7 } }, .event_group_markers = try specs[6].build(a) });

    // Caller slices must not be mutated in place.
    const orig_commands_ptr = commands.items.ptr;
    const orig_act_markers = act_markers.items;
    const orig_act_label_data = orig_act_markers[0].variant.?.label.label.?.data;

    var completion: done_pb.WorkflowActivationCompletion = .{
        .run_id = "run-1",
        .status = .{ .successful = .{ .commands = commands } },
    };

    try common.codeWithOwnContexts(done_pb.WorkflowActivationCompletion, &completion, &completion.status.?.successful.commands, CommandContexts.contextOf, CommandContexts.headerFieldsOf, &cmd_contexts, pipeline, a, testing.io, &run_context, .encode);

    const enc = completion.status.?.successful.commands.items;
    try testing.expect(enc.ptr != orig_commands_ptr);
    try testing.expectEqualStrings(orig_act_label_data, orig_act_markers[0].variant.?.label.label.?.data);
    try testing.expect(!converter.isStorageReference(orig_act_markers[0].variant.?.label.label.?));

    try expectStoredUnderContext(&storage_driver, a, enc[0].variant.?.schedule_activity.arguments.items[0], act_tag);
    try expectHeadersEncoded(enc[0].variant.?.schedule_activity.headers.items, act_tag, "\"act-plain-header\"");

    try expectStoredUnderContext(&storage_driver, a, enc[1].variant.?.schedule_local_activity.arguments.items[0], local_tag);
    try expectHeadersEncoded(enc[1].variant.?.schedule_local_activity.headers.items, local_tag, "\"local-plain-header\"");

    try expectStoredUnderContext(&storage_driver, a, enc[2].variant.?.start_child_workflow_execution.input.items[0], child_tag);
    try expectHeadersEncoded(enc[2].variant.?.start_child_workflow_execution.headers.items, child_tag, "\"child-plain-header\"");

    try expectStoredUnderContext(&storage_driver, a, enc[3].variant.?.signal_external_workflow_execution.args.items[0], sig_tag);
    try expectHeadersEncoded(enc[3].variant.?.signal_external_workflow_execution.headers.items, sig_tag, "\"sig-plain-header\"");

    try expectStoredUnderContext(&storage_driver, a, enc[4].variant.?.schedule_nexus_operation.input.?, nexus_tag);

    try expectStoredUnderContext(&storage_driver, a, enc[5].variant.?.continue_as_new_workflow_execution.arguments.items[0], run_tag);
    try expectHeadersEncoded(enc[5].variant.?.continue_as_new_workflow_execution.headers.items, run_tag, "\"can-plain-header\"");

    for (enc, specs) |cmd, spec| try spec.expectEncoded(&storage_driver, a, cmd.event_group_markers.items, run_tag);

    // Round-trip `.decode` with the strict context-verifying codec and external storage.
    try common.codeWithOwnContexts(done_pb.WorkflowActivationCompletion, &completion, &completion.status.?.successful.commands, CommandContexts.contextOf, CommandContexts.headerFieldsOf, &cmd_contexts, pipeline, a, testing.io, &run_context, .decode);

    const dec = completion.status.?.successful.commands.items;
    try expectPayloadText(a, dec[0].variant.?.schedule_activity.arguments.items[0], "activity-arg-payload-exceeding-threshold");
    try expectPayloadText(a, dec[0].variant.?.schedule_activity.headers.items[0].value.?, "act-secret-header");
    try expectPayloadText(a, dec[0].variant.?.schedule_activity.headers.items[1].value.?, "act-plain-header");
    try expectPayloadText(a, dec[1].variant.?.schedule_local_activity.arguments.items[0], "local-activity-arg-payload-exceeding-threshold");
    try expectPayloadText(a, dec[1].variant.?.schedule_local_activity.headers.items[0].value.?, "local-secret-header");
    try expectPayloadText(a, dec[2].variant.?.start_child_workflow_execution.input.items[0], "child-input-payload-exceeding-threshold");
    try expectPayloadText(a, dec[2].variant.?.start_child_workflow_execution.headers.items[0].value.?, "child-secret-header");
    try expectPayloadText(a, dec[3].variant.?.signal_external_workflow_execution.args.items[0], "signal-arg-payload-exceeding-threshold");
    try expectPayloadText(a, dec[3].variant.?.signal_external_workflow_execution.headers.items[0].value.?, "sig-secret-header");
    try expectPayloadText(a, dec[4].variant.?.schedule_nexus_operation.input.?, "nexus-input-payload-exceeding-threshold");
    try expectPayloadText(a, dec[5].variant.?.continue_as_new_workflow_execution.arguments.items[0], "can-arg-payload-exceeding-threshold");
    try expectPayloadText(a, dec[5].variant.?.continue_as_new_workflow_execution.headers.items[0].value.?, "can-secret-header");
    for (dec, specs) |cmd, spec| try spec.expectDecoded(a, cmd.event_group_markers.items);

    // Also exercise `has_markers == false` with `WorkflowActivationJob`.
    const JobCtx = struct {
        act_ctx: converter.Context,

        fn contextOf(self: *const @This(), job: *const act_pb.WorkflowActivationJob) ?*const converter.Context {
            const v = job.variant orelse return null;
            return if (v == .resolve_activity) &self.act_ctx else null;
        }

        fn noHeaders(_: *const @This(), _: *const act_pb.WorkflowActivationJob) []const []const u8 {
            return &.{};
        }
    };
    const job_ctx: JobCtx = .{ .act_ctx = cmd_contexts.activity };
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1" };
    try act.jobs.append(a, .{
        .variant = .{ .resolve_activity = .{
            .seq = 1,
            .result = .{ .status = .{ .completed = .{ .result = try encodePayloadUnder(a, pipeline, &job_ctx.act_ctx, "act-result") } } },
        } },
    });
    try common.codeWithOwnContexts(act_pb.WorkflowActivation, &act, &act.jobs, JobCtx.contextOf, JobCtx.noHeaders, &job_ctx, pipeline, a, testing.io, &run_context, .decode);
    try expectPayloadText(a, act.jobs.items[0].variant.?.resolve_activity.result.?.status.?.completed.result.?, "act-result");
}

const Answer = struct {
    rpc: []const u8,
    proto: []const u8,
};

const OverrideServer = struct {
    answers: []const Answer,
    mutex: Io.Mutex = .init,
    calls: usize = 0,
    override: bridge.Connection.GrpcOverride = .{ .handle = handle },

    fn handle(ctx: ?*anyopaque, req: GrpcRequest) void {
        const s: *OverrideServer = @ptrCast(@alignCast(ctx.?));
        if (std.mem.eql(u8, req.rpc(), "GetSystemInfo")) return req.respond(testing.allocator, .{});
        s.mutex.lockUncancelable(testing.io);
        const index = s.calls;
        s.calls += 1;
        s.mutex.unlock(testing.io);
        if (index >= s.answers.len) return req.respond(testing.allocator, .{ .status_code = 9, .message = "no preset answer left" });
        const answer = s.answers[index];
        if (!std.mem.eql(u8, req.rpc(), answer.rpc)) return req.respond(testing.allocator, .{ .status_code = 9, .message = "unexpected rpc" });
        req.respond(testing.allocator, .{ .proto = answer.proto });
    }

    fn connect(self: *OverrideServer, c: *Client) anyerror!void {
        self.override.ctx = self;
        const conn = try bridge.Connection.connect(testing.allocator, testing.io, c.shared.runtime, .{
            .target_url = "http://" ++ closed_port,
            .identity = c.identity,
            .grpc_override = &self.override,
            .retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 2, .max_elapsed_time_ms = 0 },
        }, null);
        c.shared.connection_mutex.lockUncancelable(testing.io);
        c.shared.connection = conn;
        c.shared.connection_mutex.unlock(testing.io);
    }
};

fn encodeProto(arena: Allocator, msg: anytype) error{ OutOfMemory, WriteFailed }![]const u8 {
    var out: Io.Writer.Allocating = .init(arena);
    try msg.encode(&out.writer, arena);
    return out.written();
}

fn encodePayloadUnder(
    arena: Allocator,
    pipeline: payload_pass.Pipeline,
    context: *const converter.Context,
    value: []const u8,
) anyerror!converter.Payload {
    var p = try converter.toPayload(arena, value);
    try payload_pass.encodeMessage(converter.Payload, &p, pipeline, arena, testing.io, context, &.{});
    return p;
}

const history_marker_specs = [4]MarkerSpec{
    .{ .id = "lbl-start", .label = "start-group-label", .null_id = "lbl-start-null", .event_id = 1, .update_id = "upd-start" },
    .{ .id = "lbl-nexus-sched", .label = "nexus-sched-group-label", .null_id = "lbl-nexus-sched-null", .event_id = 1, .update_id = "upd-nexus-sched" },
    .{ .id = "lbl-nexus-done", .label = "nexus-done-group-label", .null_id = "lbl-nexus-done-null", .event_id = 1, .update_id = "upd-nexus-done" },
    .{ .id = "lbl-close", .label = "close-group-label", .null_id = "lbl-close-null", .event_id = 1, .update_id = "upd-close" },
};

fn expectDecodedEvent(
    a: Allocator,
    ev: history_v1.HistoryEvent,
    expected_id: i64,
    payload: converter.Payload,
    expected_payload: []const u8,
    spec: MarkerSpec,
) anyerror!void {
    try testing.expectEqual(expected_id, ev.event_id);
    try expectPayloadText(a, payload, expected_payload);
    try spec.expectDecoded(a, ev.event_group_markers.items);
}

fn expectDecodedHistory(a: Allocator, events: []const history_v1.HistoryEvent) anyerror!void {
    try testing.expectEqual(@as(usize, 4), events.len);
    try expectDecodedEvent(a, events[0], 1, events[0].attributes.?.workflow_execution_started_event_attributes.input.?.payloads.items[0], "workflow-start-arg", history_marker_specs[0]);
    try expectDecodedEvent(a, events[1], 2, events[1].attributes.?.nexus_operation_scheduled_event_attributes.input.?, "nexus-op-input", history_marker_specs[1]);
    try expectDecodedEvent(a, events[2], 3, events[2].attributes.?.nexus_operation_completed_event_attributes.result.?, "nexus-op-result", history_marker_specs[2]);
    try expectDecodedEvent(a, events[3], 4, events[3].attributes.?.workflow_execution_completed_event_attributes.result.?.payloads.items[0], "nexus-started-wf-result", history_marker_specs[3]);
}

test "event group codec context: Client.fetchHistory and historyIterator decode Nexus and close event_group_markers under run base context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const codecs = [_]converter.PayloadCodec{ContextStampCodec.codec()};
    var storage_driver: RecordingStorageDriver = .{ .arena = a };
    const drivers = [_]converter.StorageDriver{storage_driver.driver()};
    const external_storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 0 };
    const pipeline: payload_pass.Pipeline = .{ .codecs = &codecs, .storage = &external_storage };

    const workflow_id = "wf-nexus-history";
    const base_ctx: converter.Context = .{ .namespace = "default", .workflow_id = workflow_id };
    const op_nexus_ctx: converter.Context = .{
        .namespace = "default",
        .nexus = .{ .endpoint = "my-endpoint", .service = "my-service", .operation = "my-op" },
    };
    const propagated: nexus_v1.PropagatedSerializationContext = .{
        .endpoint = "caller-endpoint",
        .service = "caller-service",
        .operation = "caller-op",
    };
    const close_nexus_ctx: converter.Context = .{
        .namespace = "default",
        .nexus = .{ .endpoint = propagated.endpoint, .service = propagated.service, .operation = propagated.operation },
    };

    // Page 1: WorkflowExecutionStarted (propagating caller Nexus context) + non-system
    // NexusOperationScheduled carrying event_group_markers encoded under `base_ctx`.
    var page1_history: history_v1.History = .{};
    var started_attrs: history_v1.WorkflowExecutionStartedEventAttributes = .{
        .propagated_nexus_serialization_context = propagated,
        .input = .{},
    };
    try started_attrs.input.?.payloads.append(a, try encodePayloadUnder(a, pipeline, &base_ctx, "workflow-start-arg"));
    try page1_history.events.append(a, .{
        .event_id = 1,
        .attributes = .{ .workflow_execution_started_event_attributes = started_attrs },
        .event_group_markers = try history_marker_specs[0].buildEncoded(a, pipeline, &base_ctx),
    });
    try page1_history.events.append(a, .{
        .event_id = 2,
        .attributes = .{ .nexus_operation_scheduled_event_attributes = .{
            .endpoint = "my-endpoint",
            .service = "my-service",
            .operation = "my-op",
            .input = try encodePayloadUnder(a, pipeline, &op_nexus_ctx, "nexus-op-input"),
        } },
        .event_group_markers = try history_marker_specs[1].buildEncoded(a, pipeline, &base_ctx),
    });
    const page1_bytes = try encodeProto(a, wfs.GetWorkflowExecutionHistoryResponse{
        .history = page1_history,
        .next_page_token = "page-2",
    });

    // Page 2: NexusOperationCompleted + Nexus-started WorkflowExecutionCompleted, both
    // carrying event_group_markers encoded under `base_ctx`.
    var page2_history: history_v1.History = .{};
    try page2_history.events.append(a, .{
        .event_id = 3,
        .attributes = .{ .nexus_operation_completed_event_attributes = .{
            .scheduled_event_id = 2,
            .result = try encodePayloadUnder(a, pipeline, &op_nexus_ctx, "nexus-op-result"),
        } },
        .event_group_markers = try history_marker_specs[2].buildEncoded(a, pipeline, &base_ctx),
    });
    var completed_attrs: history_v1.WorkflowExecutionCompletedEventAttributes = .{ .result = .{} };
    try completed_attrs.result.?.payloads.append(a, try encodePayloadUnder(a, pipeline, &close_nexus_ctx, "nexus-started-wf-result"));
    try page2_history.events.append(a, .{
        .event_id = 4,
        .attributes = .{ .workflow_execution_completed_event_attributes = completed_attrs },
        .event_group_markers = try history_marker_specs[3].buildEncoded(a, pipeline, &base_ctx),
    });
    const page2_bytes = try encodeProto(a, wfs.GetWorkflowExecutionHistoryResponse{ .history = page2_history });

    // Single close-event response carrying response-level `propagated_nexus_serialization_context`.
    var close_only_history: history_v1.History = .{};
    try close_only_history.events.append(a, page2_history.events.items[1]);
    const close_only_bytes = try encodeProto(a, wfs.GetWorkflowExecutionHistoryResponse{
        .history = close_only_history,
        .propagated_nexus_serialization_context = propagated,
    });

    const answers = [_]Answer{
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page1_bytes },
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page2_bytes },
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page1_bytes },
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page2_bytes },
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = close_only_bytes },
    };
    var server: OverrideServer = .{ .answers = &answers };

    var client = try Client.init(testing.allocator, testing.io, .{
        .host_port = closed_port,
        .core_log_level = null,
        .codecs = &codecs,
        .external_storage = external_storage,
    });
    defer client.close();
    try server.connect(&client);

    // 1. Client.fetchHistory
    const fetched = try client.fetchHistory(a, workflow_id, "run-hist");
    try expectDecodedHistory(a, fetched.events.items);

    // 2. Client.historyIterator (.all across pages)
    var it = try client.historyIterator(workflow_id, "run-hist", .{});
    defer it.deinit();
    var iter_events: std.ArrayList(history_v1.HistoryEvent) = .empty;
    while (try it.next(a)) |ev| try iter_events.append(a, ev);
    try expectDecodedHistory(a, iter_events.items);

    // 3. Client.historyIterator (.close_event with response-level propagated_nexus_serialization_context)
    var close_it = try client.historyIterator(workflow_id, "run-hist", .{ .filter = .close_event });
    defer close_it.deinit();
    const close_ev = (try close_it.next(a)).?;
    try testing.expect((try close_it.next(a)) == null);
    try expectDecodedEvent(a, close_ev, 4, close_ev.attributes.?.workflow_execution_completed_event_attributes.result.?.payloads.items[0], "nexus-started-wf-result", history_marker_specs[3]);
    try testing.expect(storage_driver.retrieve_calls > 0);
}
