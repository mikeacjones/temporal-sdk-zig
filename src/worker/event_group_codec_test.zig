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
/// into payload metadata and data; on decode it requires the decoding context to match the
/// stamped context exactly or fails with `error.CodecFailed`. Payloads it did not encode
/// (such as unencoded header fields) pass through untouched.
const ContextStampCodec = struct {
    const encoding = "test/context-stamped";
    const ctx_key = "x-test-ctx";
    const orig_enc_key = "x-orig-encoding";

    arena: Allocator,
    mutex: Io.Mutex = .init,
    encode_calls: std.ArrayList(Call) = .empty,
    decode_calls: std.ArrayList(Call) = .empty,

    const Call = struct {
        ctx: []const u8,
        data: []const u8,
    };

    fn codec(self: *ContextStampCodec) converter.PayloadCodec {
        return .{
            .ptr = self,
            .vtable = &.{
                .encodeWithContext = encodeWithContext,
                .decodeWithContext = decodeWithContext,
            },
        };
    }

    fn encodeWithContext(ptr: *anyopaque, arena: Allocator, io: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const self: *ContextStampCodec = @ptrCast(@alignCast(ptr));
        const tag = try formatContext(arena, context);
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *dst| {
            const stamped_data = try std.mem.concat(arena, u8, &.{ tag, "::", p.data });
            var coded = try converter.payloadWithEncoding(arena, encoding, stamped_data);
            try coded.metadata.append(arena, .{ .key = ctx_key, .value = tag });
            if (payloadMetadata(p, "encoding")) |orig| {
                try coded.metadata.append(arena, .{ .key = orig_enc_key, .value = try arena.dupe(u8, orig) });
            }
            dst.* = coded;

            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            try self.encode_calls.append(self.arena, .{
                .ctx = try self.arena.dupe(u8, tag),
                .data = try self.arena.dupe(u8, p.data),
            });
        }
        return out;
    }

    fn decodeWithContext(ptr: *anyopaque, arena: Allocator, io: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const self: *ContextStampCodec = @ptrCast(@alignCast(ptr));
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
            const prefix = try std.mem.concat(arena, u8, &.{ expected, "::" });
            if (!std.mem.startsWith(u8, p.data, prefix)) return error.CodecFailed;
            const plain = try arena.dupe(u8, p.data[prefix.len..]);
            var restored: converter.Payload = .{ .data = plain };
            if (payloadMetadata(p, orig_enc_key)) |orig| {
                try restored.metadata.append(arena, .{ .key = "encoding", .value = try arena.dupe(u8, orig) });
            }
            dst.* = restored;

            self.mutex.lockUncancelable(io);
            defer self.mutex.unlock(io);
            try self.decode_calls.append(self.arena, .{
                .ctx = try self.arena.dupe(u8, expected),
                .data = try self.arena.dupe(u8, plain),
            });
        }
        return out;
    }
};

/// In-memory external storage driver that records the formatted `converter.Context` and
/// stored payload bytes for every `store` call.
const RecordingStorageDriver = struct {
    arena: Allocator,
    mutex: Io.Mutex = .init,
    stored: std.ArrayList(converter.Payload) = .empty,
    records: std.ArrayList(Record) = .empty,
    retrieve_calls: usize = 0,

    const Record = struct {
        ctx: []const u8,
        data: []const u8,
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
            const idx = self.stored.items.len;
            const saved = try p.dupe(self.arena);
            try self.stored.append(self.arena, saved);
            try self.records.append(self.arena, .{
                .ctx = try self.arena.dupe(u8, tag),
                .data = try self.arena.dupe(u8, p.data),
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
            if (idx >= self.stored.items.len) return error.StorageFailed;
            dst.* = try self.stored.items[idx].dupe(arena);
        }
        return out;
    }

    fn storedContextFor(self: *const RecordingStorageDriver, ref: converter.Payload, arena: Allocator) error{ OutOfMemory, InvalidPayload }![]const u8 {
        const decoded = try converter.StorageReference.decode(arena, ref);
        const raw = decoded.claim.get("i") orelse return error.InvalidPayload;
        const idx = std.fmt.parseInt(usize, raw, 10) catch return error.InvalidPayload;
        if (idx >= self.records.items.len) return error.InvalidPayload;
        return self.records.items[idx].ctx;
    }

    fn storedPayloadFor(self: *const RecordingStorageDriver, ref: converter.Payload, arena: Allocator) error{ OutOfMemory, InvalidPayload }!converter.Payload {
        const decoded = try converter.StorageReference.decode(arena, ref);
        const raw = decoded.claim.get("i") orelse return error.InvalidPayload;
        const idx = std.fmt.parseInt(usize, raw, 10) catch return error.InvalidPayload;
        if (idx >= self.stored.items.len) return error.InvalidPayload;
        return self.stored.items[idx];
    }
};

fn buildMarkers(a: Allocator, label_id: []const u8, label_value: []const u8, null_label_id: []const u8, inbound_event_id: i64, inbound_update_id: []const u8) error{OutOfMemory}!std.ArrayList(sdk_v1.EventGroupMarker) {
    var markers: std.ArrayList(sdk_v1.EventGroupMarker) = .empty;
    try markers.append(a, .{
        .variant = .{ .label = .{
            .id = label_id,
            .label = try converter.toPayload(a, label_value),
        } },
    });
    try markers.append(a, .{
        .variant = .{ .label = .{
            .id = null_label_id,
            .label = null,
        } },
    });
    try markers.append(a, .{
        .variant = .{ .inbound_event = .{ .inbound_event_id = inbound_event_id } },
    });
    try markers.append(a, .{
        .variant = .{ .inbound_update = .{ .inbound_update_id = inbound_update_id } },
    });
    return markers;
}

fn expectMarkersUnalteredNonPayloads(
    markers: []const sdk_v1.EventGroupMarker,
    label_id: []const u8,
    null_label_id: []const u8,
    inbound_event_id: i64,
    inbound_update_id: []const u8,
) error{ TestExpectedEqual, TestUnexpectedResult }!void {
    try testing.expectEqual(@as(usize, 4), markers.len);
    try testing.expectEqualStrings(label_id, markers[0].variant.?.label.id);
    try testing.expectEqualStrings(null_label_id, markers[1].variant.?.label.id);
    try testing.expect(markers[1].variant.?.label.label == null);
    try testing.expectEqual(inbound_event_id, markers[2].variant.?.inbound_event.inbound_event_id);
    try testing.expectEqualStrings(inbound_update_id, markers[3].variant.?.inbound_update.inbound_update_id);
}

fn expectStoredUnderContext(
    storage_driver: *const RecordingStorageDriver,
    arena: Allocator,
    payload: converter.Payload,
    expected_ctx: []const u8,
) anyerror!void {
    try testing.expect(converter.isStorageReference(payload));
    const stored_ctx = try storage_driver.storedContextFor(payload, arena);
    try testing.expectEqualStrings(expected_ctx, stored_ctx);
    const stored = try storage_driver.storedPayloadFor(payload, arena);
    try testing.expectEqualStrings(expected_ctx, payloadMetadata(stored, ContextStampCodec.ctx_key) orelse "");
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

test "event group codec context: codeWithOwnContexts encodes and decodes completion commands with isolated event_group_markers under codec and external storage" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var stamp_codec: ContextStampCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{stamp_codec.codec()};
    var storage_driver: RecordingStorageDriver = .{ .arena = a };
    const drivers = [_]converter.StorageDriver{storage_driver.driver()};
    const external_storage: converter.ExternalStorage = .{
        .drivers = &drivers,
        // Small non-zero threshold so stamped command/label payloads offload while proving
        // threshold offloading runs under the expected context.
        .payload_size_threshold = 48,
    };
    const pipeline: payload_pass.Pipeline = .{ .codecs = &codecs, .storage = &external_storage };

    const run_context: converter.Context = .{
        .namespace = "ns-main",
        .workflow_id = "wf-caller",
        .workflow_type = "CallerWorkflow",
    };
    const cmd_contexts: CommandContexts = .{
        .activity = .{
            .namespace = "ns-main",
            .workflow_id = "wf-caller",
            .workflow_type = "CallerWorkflow",
            .activity_type = "RemoteActivity",
            .activity_id = "act-1",
        },
        .local_activity = .{
            .namespace = "ns-main",
            .workflow_id = "wf-caller",
            .workflow_type = "CallerWorkflow",
            .activity_type = "LocalActivity",
            .activity_id = "local-2",
        },
        .child = .{
            .namespace = "ns-main",
            .workflow_id = "wf-child",
            .workflow_type = "ChildWorkflow",
        },
        .signal_target = .{
            .namespace = "ns-main",
            .workflow_id = "wf-target",
        },
        .nexus = .{
            .namespace = "ns-main",
            .nexus = .{ .endpoint = "ep-1", .service = "svc-1", .operation = "op-1" },
        },
    };

    const run_tag = try formatContext(a, &run_context);
    const act_tag = try formatContext(a, &cmd_contexts.activity);
    const local_tag = try formatContext(a, &cmd_contexts.local_activity);
    const child_tag = try formatContext(a, &cmd_contexts.child);
    const sig_tag = try formatContext(a, &cmd_contexts.signal_target);
    const nexus_tag = try formatContext(a, &cmd_contexts.nexus);

    // 1. ScheduleActivity
    var sched_act: cmd_pb.ScheduleActivity = .{
        .seq = 1,
        .activity_id = "act-1",
        .activity_type = "RemoteActivity",
    };
    try sched_act.arguments.append(a, try converter.toPayload(a, @as([]const u8, "activity-arg-payload-exceeding-threshold")));
    try sched_act.headers.append(a, .{ .key = "encoded-hdr", .value = try converter.toPayload(a, @as([]const u8, "act-secret-header")) });
    try sched_act.headers.append(a, .{ .key = "plain-hdr", .value = try converter.toPayload(a, @as([]const u8, "act-plain-header")) });
    const act_markers = try buildMarkers(a, "lbl-act", "activity-group-label-payload", "lbl-act-null", 101, "upd-act-1");

    // 2. ScheduleLocalActivity
    var sched_local: cmd_pb.ScheduleLocalActivity = .{
        .seq = 2,
        .activity_id = "local-2",
        .activity_type = "LocalActivity",
    };
    try sched_local.arguments.append(a, try converter.toPayload(a, @as([]const u8, "local-activity-arg-payload-exceeding-threshold")));
    try sched_local.headers.append(a, .{ .key = "encoded-hdr", .value = try converter.toPayload(a, @as([]const u8, "local-secret-header")) });
    try sched_local.headers.append(a, .{ .key = "plain-hdr", .value = try converter.toPayload(a, @as([]const u8, "local-plain-header")) });
    const local_markers = try buildMarkers(a, "lbl-local", "local-activity-group-label-payload", "lbl-local-null", 102, "upd-local-2");

    // 3. StartChildWorkflowExecution
    var start_child: cmd_pb.StartChildWorkflowExecution = .{
        .seq = 3,
        .workflow_id = "wf-child",
        .workflow_type = "ChildWorkflow",
    };
    try start_child.input.append(a, try converter.toPayload(a, @as([]const u8, "child-input-payload-exceeding-threshold")));
    try start_child.headers.append(a, .{ .key = "encoded-hdr", .value = try converter.toPayload(a, @as([]const u8, "child-secret-header")) });
    try start_child.headers.append(a, .{ .key = "plain-hdr", .value = try converter.toPayload(a, @as([]const u8, "child-plain-header")) });
    const child_markers = try buildMarkers(a, "lbl-child", "child-group-label-payload", "lbl-child-null", 103, "upd-child-3");

    // 4. SignalExternalWorkflowExecution
    var sig_ext: cmd_pb.SignalExternalWorkflowExecution = .{
        .seq = 4,
        .signal_name = "ping",
        .target = .{ .workflow_execution = .{ .namespace = "ns-main", .workflow_id = "wf-target" } },
    };
    try sig_ext.args.append(a, try converter.toPayload(a, @as([]const u8, "signal-arg-payload-exceeding-threshold")));
    try sig_ext.headers.append(a, .{ .key = "encoded-hdr", .value = try converter.toPayload(a, @as([]const u8, "sig-secret-header")) });
    try sig_ext.headers.append(a, .{ .key = "plain-hdr", .value = try converter.toPayload(a, @as([]const u8, "sig-plain-header")) });
    const sig_markers = try buildMarkers(a, "lbl-sig", "signal-group-label-payload", "lbl-sig-null", 104, "upd-sig-4");

    // 5. ScheduleNexusOperation
    const sched_nexus: cmd_pb.ScheduleNexusOperation = .{
        .seq = 5,
        .endpoint = "ep-1",
        .service = "svc-1",
        .operation = "op-1",
        .input = try converter.toPayload(a, @as([]const u8, "nexus-input-payload-exceeding-threshold")),
    };
    const nexus_markers = try buildMarkers(a, "lbl-nexus", "nexus-group-label-payload", "lbl-nexus-null", 105, "upd-nexus-5");

    // 6. StartTimer (no own context)
    const timer_markers = try buildMarkers(a, "lbl-timer", "timer-group-label-payload", "lbl-timer-null", 106, "upd-timer-6");

    var commands: std.ArrayList(cmd_pb.WorkflowCommand) = .empty;
    try commands.append(a, .{ .variant = .{ .schedule_activity = sched_act }, .event_group_markers = act_markers });
    try commands.append(a, .{ .variant = .{ .schedule_local_activity = sched_local }, .event_group_markers = local_markers });
    try commands.append(a, .{ .variant = .{ .start_child_workflow_execution = start_child }, .event_group_markers = child_markers });
    try commands.append(a, .{ .variant = .{ .signal_external_workflow_execution = sig_ext }, .event_group_markers = sig_markers });
    try commands.append(a, .{ .variant = .{ .schedule_nexus_operation = sched_nexus }, .event_group_markers = nexus_markers });
    try commands.append(a, .{ .variant = .{ .start_timer = .{ .seq = 6 } }, .event_group_markers = timer_markers });

    // Keep references to the caller's original slices to prove codeWithOwnContexts does not
    // mutate caller slices in place.
    const orig_commands_ptr = commands.items.ptr;
    const orig_act_markers_slice = act_markers.items;
    const orig_act_label_data = orig_act_markers_slice[0].variant.?.label.label.?.data;

    var completion: done_pb.WorkflowActivationCompletion = .{
        .run_id = "run-1",
        .status = .{ .successful = .{ .commands = commands } },
    };

    try common.codeWithOwnContexts(
        done_pb.WorkflowActivationCompletion,
        &completion,
        &completion.status.?.successful.commands,
        CommandContexts.contextOf,
        CommandContexts.headerFieldsOf,
        &cmd_contexts,
        pipeline,
        a,
        testing.io,
        &run_context,
        .encode,
    );

    const encoded_cmds = completion.status.?.successful.commands.items;
    try testing.expect(encoded_cmds.ptr != orig_commands_ptr);
    try testing.expectEqualStrings(orig_act_label_data, orig_act_markers_slice[0].variant.?.label.label.?.data);
    try testing.expect(!converter.isStorageReference(orig_act_markers_slice[0].variant.?.label.label.?));

    // Verify each command's own payloads used its own context, header filtering worked, and
    // every EventGroupMarker.Label.label was encoded and stored under `run_context`.
    // 1. ScheduleActivity
    const enc_act = encoded_cmds[0].variant.?.schedule_activity;
    try expectStoredUnderContext(&storage_driver, a, enc_act.arguments.items[0], act_tag);
    try testing.expect(!converter.isStorageReference(enc_act.headers.items[0].value.?));
    try testing.expectEqualStrings(act_tag, payloadMetadata(enc_act.headers.items[0].value.?, ContextStampCodec.ctx_key) orelse "");
    try testing.expect(payloadMetadata(enc_act.headers.items[1].value.?, ContextStampCodec.ctx_key) == null);
    try testing.expectEqualStrings("\"act-plain-header\"", enc_act.headers.items[1].value.?.data);
    try expectStoredUnderContext(&storage_driver, a, encoded_cmds[0].event_group_markers.items[0].variant.?.label.label.?, run_tag);
    try expectMarkersUnalteredNonPayloads(encoded_cmds[0].event_group_markers.items, "lbl-act", "lbl-act-null", 101, "upd-act-1");

    // 2. ScheduleLocalActivity
    const enc_local = encoded_cmds[1].variant.?.schedule_local_activity;
    try expectStoredUnderContext(&storage_driver, a, enc_local.arguments.items[0], local_tag);
    try testing.expect(!converter.isStorageReference(enc_local.headers.items[0].value.?));
    try testing.expectEqualStrings(local_tag, payloadMetadata(enc_local.headers.items[0].value.?, ContextStampCodec.ctx_key) orelse "");
    try testing.expect(payloadMetadata(enc_local.headers.items[1].value.?, ContextStampCodec.ctx_key) == null);
    try expectStoredUnderContext(&storage_driver, a, encoded_cmds[1].event_group_markers.items[0].variant.?.label.label.?, run_tag);
    try expectMarkersUnalteredNonPayloads(encoded_cmds[1].event_group_markers.items, "lbl-local", "lbl-local-null", 102, "upd-local-2");

    // 3. StartChildWorkflowExecution
    const enc_child = encoded_cmds[2].variant.?.start_child_workflow_execution;
    try expectStoredUnderContext(&storage_driver, a, enc_child.input.items[0], child_tag);
    try testing.expect(!converter.isStorageReference(enc_child.headers.items[0].value.?));
    try testing.expectEqualStrings(child_tag, payloadMetadata(enc_child.headers.items[0].value.?, ContextStampCodec.ctx_key) orelse "");
    try testing.expect(payloadMetadata(enc_child.headers.items[1].value.?, ContextStampCodec.ctx_key) == null);
    try expectStoredUnderContext(&storage_driver, a, encoded_cmds[2].event_group_markers.items[0].variant.?.label.label.?, run_tag);
    try expectMarkersUnalteredNonPayloads(encoded_cmds[2].event_group_markers.items, "lbl-child", "lbl-child-null", 103, "upd-child-3");

    // 4. SignalExternalWorkflowExecution
    const enc_sig = encoded_cmds[3].variant.?.signal_external_workflow_execution;
    try expectStoredUnderContext(&storage_driver, a, enc_sig.args.items[0], sig_tag);
    try testing.expect(!converter.isStorageReference(enc_sig.headers.items[0].value.?));
    try testing.expectEqualStrings(sig_tag, payloadMetadata(enc_sig.headers.items[0].value.?, ContextStampCodec.ctx_key) orelse "");
    try testing.expect(payloadMetadata(enc_sig.headers.items[1].value.?, ContextStampCodec.ctx_key) == null);
    try expectStoredUnderContext(&storage_driver, a, encoded_cmds[3].event_group_markers.items[0].variant.?.label.label.?, run_tag);
    try expectMarkersUnalteredNonPayloads(encoded_cmds[3].event_group_markers.items, "lbl-sig", "lbl-sig-null", 104, "upd-sig-4");

    // 5. ScheduleNexusOperation
    const enc_nexus = encoded_cmds[4].variant.?.schedule_nexus_operation;
    try expectStoredUnderContext(&storage_driver, a, enc_nexus.input.?, nexus_tag);
    try expectStoredUnderContext(&storage_driver, a, encoded_cmds[4].event_group_markers.items[0].variant.?.label.label.?, run_tag);
    try expectMarkersUnalteredNonPayloads(encoded_cmds[4].event_group_markers.items, "lbl-nexus", "lbl-nexus-null", 105, "upd-nexus-5");

    // 6. StartTimer
    try expectStoredUnderContext(&storage_driver, a, encoded_cmds[5].event_group_markers.items[0].variant.?.label.label.?, run_tag);
    try expectMarkersUnalteredNonPayloads(encoded_cmds[5].event_group_markers.items, "lbl-timer", "lbl-timer-null", 106, "upd-timer-6");

    // Round-trip `.decode` through `codeWithOwnContexts` with the strict context-verifying
    // codec and external storage: any context mismatch fails with `error.CodecFailed`.
    try common.codeWithOwnContexts(
        done_pb.WorkflowActivationCompletion,
        &completion,
        &completion.status.?.successful.commands,
        CommandContexts.contextOf,
        CommandContexts.headerFieldsOf,
        &cmd_contexts,
        pipeline,
        a,
        testing.io,
        &run_context,
        .decode,
    );

    const dec_cmds = completion.status.?.successful.commands.items;
    try testing.expectEqualStrings("activity-arg-payload-exceeding-threshold", try converter.fromPayload([]const u8, a, dec_cmds[0].variant.?.schedule_activity.arguments.items[0]));
    try testing.expectEqualStrings("act-secret-header", try converter.fromPayload([]const u8, a, dec_cmds[0].variant.?.schedule_activity.headers.items[0].value.?));
    try testing.expectEqualStrings("act-plain-header", try converter.fromPayload([]const u8, a, dec_cmds[0].variant.?.schedule_activity.headers.items[1].value.?));
    try testing.expectEqualStrings("activity-group-label-payload", try converter.fromPayload([]const u8, a, dec_cmds[0].event_group_markers.items[0].variant.?.label.label.?));
    try expectMarkersUnalteredNonPayloads(dec_cmds[0].event_group_markers.items, "lbl-act", "lbl-act-null", 101, "upd-act-1");

    try testing.expectEqualStrings("local-activity-arg-payload-exceeding-threshold", try converter.fromPayload([]const u8, a, dec_cmds[1].variant.?.schedule_local_activity.arguments.items[0]));
    try testing.expectEqualStrings("local-secret-header", try converter.fromPayload([]const u8, a, dec_cmds[1].variant.?.schedule_local_activity.headers.items[0].value.?));
    try testing.expectEqualStrings("local-activity-group-label-payload", try converter.fromPayload([]const u8, a, dec_cmds[1].event_group_markers.items[0].variant.?.label.label.?));
    try expectMarkersUnalteredNonPayloads(dec_cmds[1].event_group_markers.items, "lbl-local", "lbl-local-null", 102, "upd-local-2");

    try testing.expectEqualStrings("child-input-payload-exceeding-threshold", try converter.fromPayload([]const u8, a, dec_cmds[2].variant.?.start_child_workflow_execution.input.items[0]));
    try testing.expectEqualStrings("child-secret-header", try converter.fromPayload([]const u8, a, dec_cmds[2].variant.?.start_child_workflow_execution.headers.items[0].value.?));
    try testing.expectEqualStrings("child-group-label-payload", try converter.fromPayload([]const u8, a, dec_cmds[2].event_group_markers.items[0].variant.?.label.label.?));
    try expectMarkersUnalteredNonPayloads(dec_cmds[2].event_group_markers.items, "lbl-child", "lbl-child-null", 103, "upd-child-3");

    try testing.expectEqualStrings("signal-arg-payload-exceeding-threshold", try converter.fromPayload([]const u8, a, dec_cmds[3].variant.?.signal_external_workflow_execution.args.items[0]));
    try testing.expectEqualStrings("sig-secret-header", try converter.fromPayload([]const u8, a, dec_cmds[3].variant.?.signal_external_workflow_execution.headers.items[0].value.?));
    try testing.expectEqualStrings("signal-group-label-payload", try converter.fromPayload([]const u8, a, dec_cmds[3].event_group_markers.items[0].variant.?.label.label.?));
    try expectMarkersUnalteredNonPayloads(dec_cmds[3].event_group_markers.items, "lbl-sig", "lbl-sig-null", 104, "upd-sig-4");

    try testing.expectEqualStrings("nexus-input-payload-exceeding-threshold", try converter.fromPayload([]const u8, a, dec_cmds[4].variant.?.schedule_nexus_operation.input.?));
    try testing.expectEqualStrings("nexus-group-label-payload", try converter.fromPayload([]const u8, a, dec_cmds[4].event_group_markers.items[0].variant.?.label.label.?));
    try expectMarkersUnalteredNonPayloads(dec_cmds[4].event_group_markers.items, "lbl-nexus", "lbl-nexus-null", 105, "upd-nexus-5");

    try testing.expectEqualStrings("timer-group-label-payload", try converter.fromPayload([]const u8, a, dec_cmds[5].event_group_markers.items[0].variant.?.label.label.?));
    try expectMarkersUnalteredNonPayloads(dec_cmds[5].event_group_markers.items, "lbl-timer", "lbl-timer-null", 106, "upd-timer-6");
}

test "event group codec context: codeWithOwnContexts handles header-only own pass and items without event_group_markers" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var stamp_codec: ContextStampCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{stamp_codec.codec()};
    const pipeline: payload_pass.Pipeline = .{ .codecs = &codecs };

    const run_context: converter.Context = .{
        .namespace = "ns-main",
        .workflow_id = "wf-caller",
        .workflow_type = "CallerWorkflow",
    };
    const run_tag = try formatContext(a, &run_context);
    const cmd_contexts: CommandContexts = .{
        .activity = .{ .namespace = "ns-main", .workflow_id = "wf-caller", .workflow_type = "CallerWorkflow", .activity_type = "A", .activity_id = "1" },
        .local_activity = .{ .namespace = "ns-main", .workflow_id = "wf-caller", .workflow_type = "CallerWorkflow", .activity_type = "L", .activity_id = "2" },
        .child = .{ .namespace = "ns-main", .workflow_id = "wf-child", .workflow_type = "Child" },
        .signal_target = .{ .namespace = "ns-main", .workflow_id = "wf-target" },
        .nexus = .{ .namespace = "ns-main", .nexus = .{ .endpoint = "ep", .service = "svc", .operation = "op" } },
    };

    // ContinueAsNewWorkflowExecution returns own_context == null, header_fields == &.{"encoded-hdr"}.
    var can: cmd_pb.ContinueAsNewWorkflowExecution = .{ .workflow_type = "NextWorkflow" };
    try can.arguments.append(a, try converter.toPayload(a, @as([]const u8, "can-arg")));
    try can.headers.append(a, .{ .key = "encoded-hdr", .value = try converter.toPayload(a, @as([]const u8, "can-secret")) });
    try can.headers.append(a, .{ .key = "plain-hdr", .value = try converter.toPayload(a, @as([]const u8, "can-plain")) });

    var commands: std.ArrayList(cmd_pb.WorkflowCommand) = .empty;
    try commands.append(a, .{
        .variant = .{ .continue_as_new_workflow_execution = can },
        .event_group_markers = try buildMarkers(a, "lbl-can", "can-label", "lbl-can-null", 201, "upd-can"),
    });
    var completion: done_pb.WorkflowActivationCompletion = .{
        .run_id = "run-can",
        .status = .{ .successful = .{ .commands = commands } },
    };

    try common.codeWithOwnContexts(
        done_pb.WorkflowActivationCompletion,
        &completion,
        &completion.status.?.successful.commands,
        CommandContexts.contextOf,
        CommandContexts.headerFieldsOf,
        &cmd_contexts,
        pipeline,
        a,
        testing.io,
        &run_context,
        .encode,
    );

    const enc_can = completion.status.?.successful.commands.items[0];
    try testing.expectEqualStrings(run_tag, payloadMetadata(enc_can.variant.?.continue_as_new_workflow_execution.headers.items[0].value.?, ContextStampCodec.ctx_key) orelse "");
    try testing.expect(payloadMetadata(enc_can.variant.?.continue_as_new_workflow_execution.headers.items[1].value.?, ContextStampCodec.ctx_key) == null);
    try testing.expectEqualStrings(run_tag, payloadMetadata(enc_can.event_group_markers.items[0].variant.?.label.label.?, ContextStampCodec.ctx_key) orelse "");
    try expectMarkersUnalteredNonPayloads(enc_can.event_group_markers.items, "lbl-can", "lbl-can-null", 201, "upd-can");

    try common.codeWithOwnContexts(
        done_pb.WorkflowActivationCompletion,
        &completion,
        &completion.status.?.successful.commands,
        CommandContexts.contextOf,
        CommandContexts.headerFieldsOf,
        &cmd_contexts,
        pipeline,
        a,
        testing.io,
        &run_context,
        .decode,
    );
    try testing.expectEqualStrings("can-label", try converter.fromPayload([]const u8, a, completion.status.?.successful.commands.items[0].event_group_markers.items[0].variant.?.label.label.?));

    // Also exercise `has_markers == false` with `WorkflowActivationJob`.
    const JobCtx = struct {
        act_ctx: converter.Context,

        fn contextOf(self: *const @This(), job: *const act_pb.WorkflowActivationJob) ?*const converter.Context {
            const v = job.variant orelse return null;
            return switch (v) {
                .resolve_activity => &self.act_ctx,
                else => null,
            };
        }

        fn noHeaders(_: *const @This(), _: *const act_pb.WorkflowActivationJob) []const []const u8 {
            return &.{};
        }
    };
    const job_ctx: JobCtx = .{ .act_ctx = cmd_contexts.activity };
    var encoded_result = try converter.toPayload(a, @as([]const u8, "act-result"));
    try payload_pass.encodeMessage(converter.Payload, &encoded_result, pipeline, a, testing.io, &job_ctx.act_ctx, &.{});
    var act: act_pb.WorkflowActivation = .{ .run_id = "run-1" };
    try act.jobs.append(a, .{
        .variant = .{ .resolve_activity = .{
            .seq = 1,
            .result = .{ .status = .{ .completed = .{ .result = encoded_result } } },
        } },
    });
    try common.codeWithOwnContexts(
        act_pb.WorkflowActivation,
        &act,
        &act.jobs,
        JobCtx.contextOf,
        JobCtx.noHeaders,
        &job_ctx,
        pipeline,
        a,
        testing.io,
        &run_context,
        .decode,
    );
    try testing.expectEqualStrings("act-result", try converter.fromPayload([]const u8, a, act.jobs.items[0].variant.?.resolve_activity.result.?.status.?.completed.result.?));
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
};

fn connectToOverrideServer(c: *Client, server: *OverrideServer) anyerror!void {
    server.override.ctx = server;
    const conn = try bridge.Connection.connect(testing.allocator, testing.io, c.shared.runtime, .{
        .target_url = "http://" ++ closed_port,
        .identity = c.identity,
        .grpc_override = &server.override,
        .retry = .{ .initial_interval_ms = 1, .max_interval_ms = 2, .max_retries = 2, .max_elapsed_time_ms = 0 },
    }, null);
    c.shared.connection_mutex.lockUncancelable(testing.io);
    c.shared.connection = conn;
    c.shared.connection_mutex.unlock(testing.io);
}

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

fn buildEncodedMarkers(
    arena: Allocator,
    pipeline: payload_pass.Pipeline,
    context: *const converter.Context,
    label_id: []const u8,
    label_value: []const u8,
    null_label_id: []const u8,
    inbound_event_id: i64,
    inbound_update_id: []const u8,
) anyerror!std.ArrayList(sdk_v1.EventGroupMarker) {
    var markers = try buildMarkers(arena, label_id, label_value, null_label_id, inbound_event_id, inbound_update_id);
    try payload_pass.encodeMessage(std.ArrayList(sdk_v1.EventGroupMarker), &markers, pipeline, arena, testing.io, context, &.{});
    return markers;
}

test "event group codec context: Client.fetchHistory and historyIterator decode Nexus and close event_group_markers under run base context" {
    testing.log_level = .err;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var stamp_codec: ContextStampCodec = .{ .arena = a };
    const codecs = [_]converter.PayloadCodec{stamp_codec.codec()};
    var storage_driver: RecordingStorageDriver = .{ .arena = a };
    const drivers = [_]converter.StorageDriver{storage_driver.driver()};
    const external_storage: converter.ExternalStorage = .{
        .drivers = &drivers,
        .payload_size_threshold = 0,
    };
    const pipeline: payload_pass.Pipeline = .{ .codecs = &codecs, .storage = &external_storage };

    const workflow_id = "wf-nexus-history";
    const base_ctx: converter.Context = .{
        .namespace = "default",
        .workflow_id = workflow_id,
    };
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
        .nexus = .{
            .endpoint = propagated.endpoint,
            .service = propagated.service,
            .operation = propagated.operation,
        },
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
        .event_group_markers = try buildEncodedMarkers(a, pipeline, &base_ctx, "lbl-start", "start-group-label", "lbl-start-null", 1, "upd-start"),
    });
    try page1_history.events.append(a, .{
        .event_id = 2,
        .attributes = .{ .nexus_operation_scheduled_event_attributes = .{
            .endpoint = "my-endpoint",
            .service = "my-service",
            .operation = "my-op",
            .input = try encodePayloadUnder(a, pipeline, &op_nexus_ctx, "nexus-op-input"),
        } },
        .event_group_markers = try buildEncodedMarkers(a, pipeline, &base_ctx, "lbl-nexus-sched", "nexus-sched-group-label", "lbl-nexus-sched-null", 1, "upd-nexus-sched"),
    });
    const page1_bytes = try encodeProto(a, wfs.GetWorkflowExecutionHistoryResponse{
        .history = page1_history,
        .next_page_token = "page-2",
    });

    // Page 2: NexusOperationCompleted + Nexus-started WorkflowExecutionCompleted, both
    // carrying event_group_markers encoded under `base_ctx` while their own payloads are
    // encoded under their Nexus contexts.
    var page2_history: history_v1.History = .{};
    try page2_history.events.append(a, .{
        .event_id = 3,
        .attributes = .{ .nexus_operation_completed_event_attributes = .{
            .scheduled_event_id = 2,
            .result = try encodePayloadUnder(a, pipeline, &op_nexus_ctx, "nexus-op-result"),
        } },
        .event_group_markers = try buildEncodedMarkers(a, pipeline, &base_ctx, "lbl-nexus-done", "nexus-done-group-label", "lbl-nexus-done-null", 1, "upd-nexus-done"),
    });
    var completed_attrs: history_v1.WorkflowExecutionCompletedEventAttributes = .{ .result = .{} };
    try completed_attrs.result.?.payloads.append(a, try encodePayloadUnder(a, pipeline, &close_nexus_ctx, "nexus-started-wf-result"));
    try page2_history.events.append(a, .{
        .event_id = 4,
        .attributes = .{ .workflow_execution_completed_event_attributes = completed_attrs },
        .event_group_markers = try buildEncodedMarkers(a, pipeline, &base_ctx, "lbl-close", "close-group-label", "lbl-close-null", 1, "upd-close"),
    });
    const page2_bytes = try encodeProto(a, wfs.GetWorkflowExecutionHistoryResponse{
        .history = page2_history,
    });

    // Single close-event response carrying `propagated_nexus_serialization_context` on the
    // response itself (no WorkflowExecutionStarted in the page).
    var close_only_history: history_v1.History = .{};
    try close_only_history.events.append(a, page2_history.events.items[1]);
    const close_only_bytes = try encodeProto(a, wfs.GetWorkflowExecutionHistoryResponse{
        .history = close_only_history,
        .propagated_nexus_serialization_context = propagated,
    });

    const answers = [_]Answer{
        // For fetchHistory (2 pages)
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page1_bytes },
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page2_bytes },
        // For historyIterator(.all) (2 pages)
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page1_bytes },
        .{ .rpc = "GetWorkflowExecutionHistory", .proto = page2_bytes },
        // For historyIterator(.close_event) (1 page with response-level propagated context)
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
    try connectToOverrideServer(&client, &server);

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
    try testing.expectEqualStrings(
        "nexus-started-wf-result",
        try converter.fromPayload([]const u8, a, close_ev.attributes.?.workflow_execution_completed_event_attributes.result.?.payloads.items[0]),
    );
    try testing.expectEqualStrings(
        "close-group-label",
        try converter.fromPayload([]const u8, a, close_ev.event_group_markers.items[0].variant.?.label.label.?),
    );
    try expectMarkersUnalteredNonPayloads(close_ev.event_group_markers.items, "lbl-close", "lbl-close-null", 1, "upd-close");
    try testing.expect(storage_driver.retrieve_calls > 0);
}

fn expectDecodedHistory(a: Allocator, events: []const history_v1.HistoryEvent) anyerror!void {
    try testing.expectEqual(@as(usize, 4), events.len);

    // Event 1: WorkflowExecutionStarted
    try testing.expectEqual(@as(i64, 1), events[0].event_id);
    try testing.expectEqualStrings(
        "workflow-start-arg",
        try converter.fromPayload([]const u8, a, events[0].attributes.?.workflow_execution_started_event_attributes.input.?.payloads.items[0]),
    );
    try testing.expectEqualStrings(
        "start-group-label",
        try converter.fromPayload([]const u8, a, events[0].event_group_markers.items[0].variant.?.label.label.?),
    );
    try expectMarkersUnalteredNonPayloads(events[0].event_group_markers.items, "lbl-start", "lbl-start-null", 1, "upd-start");

    // Event 2: NexusOperationScheduled
    try testing.expectEqual(@as(i64, 2), events[1].event_id);
    try testing.expectEqualStrings(
        "nexus-op-input",
        try converter.fromPayload([]const u8, a, events[1].attributes.?.nexus_operation_scheduled_event_attributes.input.?),
    );
    try testing.expectEqualStrings(
        "nexus-sched-group-label",
        try converter.fromPayload([]const u8, a, events[1].event_group_markers.items[0].variant.?.label.label.?),
    );
    try expectMarkersUnalteredNonPayloads(events[1].event_group_markers.items, "lbl-nexus-sched", "lbl-nexus-sched-null", 1, "upd-nexus-sched");

    // Event 3: NexusOperationCompleted
    try testing.expectEqual(@as(i64, 3), events[2].event_id);
    try testing.expectEqualStrings(
        "nexus-op-result",
        try converter.fromPayload([]const u8, a, events[2].attributes.?.nexus_operation_completed_event_attributes.result.?),
    );
    try testing.expectEqualStrings(
        "nexus-done-group-label",
        try converter.fromPayload([]const u8, a, events[2].event_group_markers.items[0].variant.?.label.label.?),
    );
    try expectMarkersUnalteredNonPayloads(events[2].event_group_markers.items, "lbl-nexus-done", "lbl-nexus-done-null", 1, "upd-nexus-done");

    // Event 4: WorkflowExecutionCompleted (Nexus-started run)
    try testing.expectEqual(@as(i64, 4), events[3].event_id);
    try testing.expectEqualStrings(
        "nexus-started-wf-result",
        try converter.fromPayload([]const u8, a, events[3].attributes.?.workflow_execution_completed_event_attributes.result.?.payloads.items[0]),
    );
    try testing.expectEqualStrings(
        "close-group-label",
        try converter.fromPayload([]const u8, a, events[3].event_group_markers.items[0].variant.?.label.label.?),
    );
    try expectMarkersUnalteredNonPayloads(events[3].event_group_markers.items, "lbl-close", "lbl-close-null", 1, "upd-close");
}
