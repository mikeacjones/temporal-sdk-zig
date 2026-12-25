//! Tests for Nexus completion-notification (`OnCompleteRequest` / `OnCompleteResponse`)
//! system envelopes, payload codec & external-storage traversal, and contract types.

const std = @import("std");
const proto = @import("../proto.zig");
const converter = @import("../converter.zig");
const codec_mod = @import("../converter/codec.zig");
const storage_mod = @import("../converter/storage.zig");
const propagation = @import("../propagation.zig");
const nexus = @import("../nexus.zig");
const system = @import("system.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Payload = converter.Payload;
const PayloadCodec = codec_mod.PayloadCodec;
const CodecError = codec_mod.CodecError;
const Context = codec_mod.Context;
const ExternalStorage = storage_mod.ExternalStorage;
const StorageDriver = storage_mod.StorageDriver;
const StorageClaim = storage_mod.StorageClaim;
const StorageError = storage_mod.StorageError;
const Pipeline = storage_mod.Pipeline;
const testing = std.testing;

const tenant_key = propagation.key([]const u8, "tenant");
const max_system_payload_depth: usize = 8;

const SampleInput = struct { message: []const u8 };
const SampleOutput = struct { message: []const u8, length: usize };
const SampleEcho = nexus.OperationDef("echo", SampleInput, SampleOutput);
const SamplePing = nexus.OperationDef("ping", void, void);

const ContextCheckingCodec = struct {
    const encoding = "test/on-complete-coded";

    expected: ?Context = null,
    encode_payloads: usize = 0,
    decode_payloads: usize = 0,
    mismatch: bool = false,

    fn codec(self: *ContextCheckingCodec) PayloadCodec {
        return .{
            .ptr = self,
            .vtable = &.{
                .encodeWithContext = encodeWithContext,
                .decodeWithContext = decodeWithContext,
            },
        };
    }

    fn verifyContext(self: *ContextCheckingCodec, ctx: *const Context) void {
        const want = self.expected orelse return;
        if (ctx.values != want.values or
            !std.mem.eql(u8, ctx.namespace, want.namespace) or
            !std.mem.eql(u8, ctx.workflow_id, want.workflow_id) or
            !std.mem.eql(u8, ctx.workflow_type, want.workflow_type))
        {
            self.mismatch = true;
            return;
        }
        if ((ctx.nexus == null) != (want.nexus == null)) {
            self.mismatch = true;
            return;
        }
        if (want.nexus) |w| {
            const g = ctx.nexus.?;
            if (!std.mem.eql(u8, g.endpoint, w.endpoint) or
                !std.mem.eql(u8, g.service, w.service) or
                !std.mem.eql(u8, g.operation, w.operation))
            {
                self.mismatch = true;
            }
        }
    }

    fn encodeWithContext(ptr: *anyopaque, arena: Allocator, _: Io, context: *const Context, payloads: []const Payload) CodecError![]Payload {
        const self: *ContextCheckingCodec = @ptrCast(@alignCast(ptr));
        self.verifyContext(context);
        self.encode_payloads += payloads.len;
        const out = try arena.alloc(Payload, payloads.len);
        for (payloads, out) |p, *dst| {
            var buf: Io.Writer.Allocating = .init(arena);
            p.encode(&buf.writer, arena) catch return error.OutOfMemory;
            for (buf.written()) |*b| b.* ^= 0x5a;
            dst.* = try converter.payloadWithEncoding(arena, encoding, buf.written());
        }
        return out;
    }

    fn decodeWithContext(ptr: *anyopaque, arena: Allocator, _: Io, context: *const Context, payloads: []const Payload) CodecError![]Payload {
        const self: *ContextCheckingCodec = @ptrCast(@alignCast(ptr));
        self.verifyContext(context);
        self.decode_payloads += payloads.len;
        const out = try arena.dupe(Payload, payloads);
        for (out) |*p| {
            if (!std.mem.eql(u8, converter.encodingOf(p.*) orelse "", encoding)) continue;
            const raw = try arena.dupe(u8, p.data);
            for (raw) |*b| b.* ^= 0x5a;
            var reader: Io.Reader = .fixed(raw);
            p.* = Payload.decode(&reader, arena) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return error.CodecFailed,
            };
        }
        return out;
    }
};

const MemoryDriver = struct {
    arena: Allocator,
    stored: std.ArrayList(Payload) = .empty,
    store_calls: usize = 0,
    retrieve_calls: usize = 0,

    fn driver(self: *MemoryDriver) StorageDriver {
        return .{
            .name = "on-complete-mem",
            .driver_type = "memory",
            .ptr = self,
            .vtable = &.{ .store = storeFn, .retrieve = retrieveFn },
        };
    }

    fn storeFn(ptr: *anyopaque, arena: Allocator, _: Io, _: *const Context, payloads: []const Payload) StorageError![]StorageClaim {
        const self: *MemoryDriver = @ptrCast(@alignCast(ptr));
        self.store_calls += 1;
        const claims = try arena.alloc(StorageClaim, payloads.len);
        for (payloads, claims) |p, *claim| {
            const id = self.stored.items.len;
            try self.stored.append(self.arena, try p.dupe(self.arena));
            const kv = try arena.create(StorageClaim.Entry);
            kv.* = .{ .key = "id", .value = try arena.print("{d}", .{id}) };
            claim.* = .{ .data = kv[0..1] };
        }
        return claims;
    }

    fn retrieveFn(ptr: *anyopaque, arena: Allocator, _: Io, claims: []const StorageClaim) StorageError![]Payload {
        const self: *MemoryDriver = @ptrCast(@alignCast(ptr));
        self.retrieve_calls += 1;
        const out = try arena.alloc(Payload, claims.len);
        for (claims, out) |claim, *dst| {
            const text = claim.get("id") orelse return error.StorageFailed;
            const id = std.fmt.parseInt(usize, text, 10) catch return error.StorageFailed;
            if (id >= self.stored.items.len) return error.StorageFailed;
            dst.* = try self.stored.items[id].dupe(arena);
        }
        return out;
    }
};

fn expectSameMetadata(want: Payload, got: Payload) !void {
    try testing.expectEqual(want.metadata.items.len, got.metadata.items.len);
    for (want.metadata.items, got.metadata.items) |w, g| {
        try testing.expectEqualStrings(w.key, g.key);
        try testing.expectEqualStrings(w.value, g.value);
    }
}

fn makeFailureWithDetails(a: Allocator, message: []const u8) !proto.temporal.api.failure.v1.Failure {
    var details: proto.temporal.api.common.v1.Payloads = .{};
    try details.payloads.append(a, try converter.toPayload(a, message));
    try details.payloads.append(a, try converter.toPayload(a, @as(i64, 7)));
    return .{
        .message = message,
        .encoded_attributes = try converter.toPayload(a, @as([]const u8, "attrs")),
        .failure_info = .{ .application_failure_info = .{ .type = "AppErr", .details = details } },
    };
}

test "OnComplete request and response round-trip through envelope, decode, and reencode" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Success variant with source_context.
    const success_req: system.OnCompleteRequest = .{
        .source_context = try converter.toPayload(a, @as([]const u8, "caller-ctx")),
        .result = .{ .success = try converter.toPayload(a, @as(i64, 42)) },
    };
    const success_env = try system.envelope(a, success_req);
    try testing.expectEqualStrings("binary/protobuf", converter.encodingOf(success_env).?);
    try testing.expectEqualStrings("temporal.api.notificationservice.v1.OnCompleteRequest", system.messageTypeOf(success_env).?);
    try testing.expect(system.isMarked(success_env));

    const decoded_success = (try system.decode(a, success_env)).on_complete_request;
    try testing.expectEqualStrings("caller-ctx", try converter.fromPayload([]const u8, a, decoded_success.source_context.?));
    try testing.expectEqual(@as(i64, 42), try converter.fromPayload(i64, a, decoded_success.result.?.success));

    const reencoded_success = try system.reencode(a, success_env, .{ .on_complete_request = decoded_success });
    try testing.expectEqualSlices(u8, success_env.data, reencoded_success.data);
    try expectSameMetadata(success_env, reencoded_success);

    // Failure variant with source_context, details, and encoded_attributes.
    var details: proto.temporal.api.common.v1.Payloads = .{};
    try details.payloads.append(a, try converter.toPayload(a, @as([]const u8, "detail-1")));
    const failure_req: system.OnCompleteRequest = .{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-ctx")),
        .result = .{ .failure = .{
            .message = "boom",
            .encoded_attributes = try converter.toPayload(a, @as([]const u8, "attrs")),
            .failure_info = .{ .application_failure_info = .{ .type = "AppErr", .details = details } },
        } },
    };
    const failure_env = try system.envelope(a, failure_req);
    const decoded_failure = (try system.decode(a, failure_env)).on_complete_request;
    try testing.expectEqualStrings("fail-ctx", try converter.fromPayload([]const u8, a, decoded_failure.source_context.?));
    const f = decoded_failure.result.?.failure;
    try testing.expectEqualStrings("boom", f.message);
    try testing.expectEqualStrings("attrs", try converter.fromPayload([]const u8, a, f.encoded_attributes.?));
    try testing.expectEqualStrings("detail-1", try converter.fromPayload([]const u8, a, f.failure_info.?.application_failure_info.details.?.payloads.items[0]));

    // OnCompleteResponse round-trip.
    const resp_env = try system.envelope(a, system.OnCompleteResponse{});
    try testing.expectEqualStrings("binary/protobuf", converter.encodingOf(resp_env).?);
    try testing.expectEqualStrings("temporal.api.notificationservice.v1.OnCompleteResponse", system.messageTypeOf(resp_env).?);
    try testing.expect(system.isMarked(resp_env));
    const decoded_resp = (try system.decode(a, resp_env)).on_complete_response;
    const reencoded_resp = try system.reencode(a, resp_env, .{ .on_complete_response = decoded_resp });
    try testing.expectEqualSlices(u8, resp_env.data, reencoded_resp.data);
    try expectSameMetadata(resp_env, reencoded_resp);
}

test "decodeOnCompleteRequest accepts marked and unmarked binary/protobuf payloads and rejects invalid ones" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const req: system.OnCompleteRequest = .{
        .source_context = try converter.toPayload(a, @as([]const u8, "ctx")),
        .result = .{ .success = try converter.toPayload(a, @as([]const u8, "ok")) },
    };

    // Marked envelope with matching messageType.
    const marked = try system.envelope(a, req);
    try testing.expect(system.isMarked(marked));
    const from_marked = try system.decodeOnCompleteRequest(a, marked);
    try testing.expectEqualStrings("ctx", try converter.fromPayload([]const u8, a, from_marked.source_context.?));
    try testing.expectEqualStrings("ok", try converter.fromPayload([]const u8, a, from_marked.result.?.success));

    // Unmarked binary/protobuf with matching messageType.
    const unmarked = try (converter.ProtoBinary(system.OnCompleteRequest){ .message = req }).toPayload(a);
    try testing.expect(!system.isMarked(unmarked));
    const from_unmarked = try system.decodeOnCompleteRequest(a, unmarked);
    try testing.expectEqualStrings("ok", try converter.fromPayload([]const u8, a, from_unmarked.result.?.success));

    // Unmarked binary/protobuf with omitted messageType.
    const raw_bytes = try a.dupe(u8, unmarked.data);
    const no_type = try converter.payloadWithEncoding(a, "binary/protobuf", raw_bytes);
    try testing.expect(system.messageTypeOf(no_type) == null);
    const from_no_type = try system.decodeOnCompleteRequest(a, no_type);
    // Decoded bytes are duped into arena, so mutating the source buffer does not affect them.
    @memset(raw_bytes, 0);
    try testing.expectEqualStrings("ctx", try converter.fromPayload([]const u8, a, from_no_type.source_context.?));
    try testing.expectEqualStrings("ok", try converter.fromPayload([]const u8, a, from_no_type.result.?.success));

    // Marked binary/protobuf with omitted messageType.
    var marked_no_type = try converter.payloadWithEncoding(a, "binary/protobuf", unmarked.data);
    try marked_no_type.metadata.append(a, .{ .key = system.mark_key, .value = system.mark_value });
    const from_marked_no_type = try system.decodeOnCompleteRequest(a, marked_no_type);
    try testing.expectEqualStrings("ok", try converter.fromPayload([]const u8, a, from_marked_no_type.result.?.success));

    // Mismatched messageType.
    try testing.expectError(error.InvalidPayload, system.decodeOnCompleteRequest(a, try system.envelope(a, system.OnCompleteResponse{})));
    try testing.expectError(error.InvalidPayload, system.decodeOnCompleteRequest(a, try system.envelope(a, system.SignalWithStartRequest{})));
    var wrong_type = try converter.payloadWithEncoding(a, "binary/protobuf", unmarked.data);
    try wrong_type.metadata.append(a, .{ .key = converter.message_type_key, .value = "temporal.api.common.v1.Payload" });
    try testing.expectError(error.InvalidPayload, system.decodeOnCompleteRequest(a, wrong_type));

    // Non-binary/protobuf encodings (json/protobuf, json/plain, missing encoding).
    const proto_json = try (converter.Proto(system.OnCompleteRequest, .{}){ .message = req }).toPayload(a);
    try testing.expectError(error.InvalidPayload, system.decodeOnCompleteRequest(a, proto_json));
    try testing.expectError(error.InvalidPayload, system.decodeOnCompleteRequest(a, try converter.toPayload(a, @as([]const u8, "json"))));
    try testing.expectError(error.InvalidPayload, system.decodeOnCompleteRequest(a, .{ .data = unmarked.data }));

    // Malformed protobuf wire bytes: truncated length-delimited fields, truncated
    // field-tag varints (standalone, trailing after valid fields, or inside a
    // submessage), invalid field/wire types, overlong tags, wrong wire types,
    // malformed groups, and truncated scalar values.
    const trailing_truncated_tag = try std.mem.concat(a, u8, &.{ marked.data, "\xff" });
    for ([_][]const u8{
        "\x0a\x0aA",
        "\x0a\xff",
        "\xff",
        "\x80",
        "\x8a\x80",
        "\x88\x80\x80\x80",
        trailing_truncated_tag,
        "\x1a\x01\xff",
        "\x1a\x01\xff\x1a\x00",
        "\x00",
        "\x0e",
        "\x0f",
        "\x88\x80\x80\x80\x80\x00",
        "\x08\x01",
        "\x10\x01",
        "\x18\x01",
        "\x24",
        "\x23",
        "\x23\x2c",
        "\x20\xff",
        "\x21\x01\x02",
        "\x25\x01\x02",
    }) |bad_wire| {
        var garbage = try system.envelope(a, system.OnCompleteRequest{});
        garbage.data = bad_wire;
        try testing.expectError(error.InvalidPayload, system.decodeOnCompleteRequest(a, garbage));
        try testing.expectError(error.InvalidPayload, system.decode(a, garbage));
    }
    var bad_resp = try system.envelope(a, system.OnCompleteResponse{});
    bad_resp.data = "\xff";
    try testing.expectError(error.InvalidPayload, system.decode(a, bad_resp));
}

test "encodeMessage and decodeMessage traverse OnCompleteRequest inner payloads preserving context and envelope" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var values: propagation.Values = .init(a);
    try values.put(tenant_key, "acme");
    const nexus_ctx: Context = .{
        .values = &values,
        .namespace = "cb-ns",
        .nexus = .{ .endpoint = "ep", .service = "cb-svc", .operation = "on-complete" },
    };

    var checking: ContextCheckingCodec = .{ .expected = nexus_ctx };
    const chain = [_]PayloadCodec{checking.codec()};

    // Success variant with source_context.
    const success_env = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "ctx-val")),
        .result = .{ .success = try converter.toPayload(a, @as(i64, 99)) },
    });
    const success_env_data = try a.dupe(u8, success_env.data);
    var success_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 1, .input = success_env };
    try codec_mod.encodeMessage(@TypeOf(success_cmd), &success_cmd, &chain, a, testing.io, &nexus_ctx);

    try testing.expect(!checking.mismatch);
    try testing.expectEqual(@as(usize, 2), checking.encode_payloads);
    try testing.expectEqualSlices(u8, success_env_data, success_env.data);
    const encoded_success_env = success_cmd.input.?;
    try expectSameMetadata(success_env, encoded_success_env);
    try testing.expect(system.isMarked(encoded_success_env));
    const encoded_success = (try system.decode(a, encoded_success_env)).on_complete_request;
    try testing.expectEqualStrings(ContextCheckingCodec.encoding, converter.encodingOf(encoded_success.source_context.?).?);
    try testing.expectEqualStrings(ContextCheckingCodec.encoding, converter.encodingOf(encoded_success.result.?.success).?);

    try codec_mod.decodeMessage(@TypeOf(success_cmd), &success_cmd, &chain, a, testing.io, &nexus_ctx);
    try testing.expect(!checking.mismatch);
    try testing.expectEqual(@as(usize, 2), checking.decode_payloads);
    try expectSameMetadata(success_env, success_cmd.input.?);
    try testing.expectEqualSlices(u8, success_env_data, success_cmd.input.?.data);
    const decoded_success = (try system.decode(a, success_cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("ctx-val", try converter.fromPayload([]const u8, a, decoded_success.source_context.?));
    try testing.expectEqual(@as(i64, 99), try converter.fromPayload(i64, a, decoded_success.result.?.success));

    // Failure variant with source_context, details, encoded_attributes, and nested cause.
    checking.encode_payloads = 0;
    checking.decode_payloads = 0;
    const cause = try a.create(proto.temporal.api.failure.v1.Failure);
    cause.* = try makeFailureWithDetails(a, "inner-cause"); // 3 payloads
    var top_failure = try makeFailureWithDetails(a, "outer-fail"); // 3 payloads
    top_failure.cause = cause;
    const failure_env = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-ctx")), // 1 payload
        .result = .{ .failure = top_failure },
    });
    var failure_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 2, .input = failure_env };
    try codec_mod.encodeMessage(@TypeOf(failure_cmd), &failure_cmd, &chain, a, testing.io, &nexus_ctx);

    try testing.expect(!checking.mismatch);
    try testing.expectEqual(@as(usize, 7), checking.encode_payloads);
    try expectSameMetadata(failure_env, failure_cmd.input.?);
    const encoded_failure = (try system.decode(a, failure_cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings(ContextCheckingCodec.encoding, converter.encodingOf(encoded_failure.source_context.?).?);
    const ef = encoded_failure.result.?.failure;
    try testing.expectEqualStrings(ContextCheckingCodec.encoding, converter.encodingOf(ef.encoded_attributes.?).?);
    try testing.expectEqualStrings(ContextCheckingCodec.encoding, converter.encodingOf(ef.failure_info.?.application_failure_info.details.?.payloads.items[0]).?);
    try testing.expectEqualStrings(ContextCheckingCodec.encoding, converter.encodingOf(ef.cause.?.encoded_attributes.?).?);
    try testing.expectEqualStrings(ContextCheckingCodec.encoding, converter.encodingOf(ef.cause.?.failure_info.?.application_failure_info.details.?.payloads.items[1]).?);

    try codec_mod.decodeMessage(@TypeOf(failure_cmd), &failure_cmd, &chain, a, testing.io, &nexus_ctx);
    try testing.expect(!checking.mismatch);
    try testing.expectEqual(@as(usize, 7), checking.decode_payloads);
    const decoded_failure = (try system.decode(a, failure_cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("fail-ctx", try converter.fromPayload([]const u8, a, decoded_failure.source_context.?));
    const df = decoded_failure.result.?.failure;
    try testing.expectEqualStrings("outer-fail", try converter.fromPayload([]const u8, a, df.failure_info.?.application_failure_info.details.?.payloads.items[0]));
    try testing.expectEqual(@as(i64, 7), try converter.fromPayload(i64, a, df.cause.?.failure_info.?.application_failure_info.details.?.payloads.items[1]));
}

test "encodeMessage and decodeMessage leave OnCompleteResponse envelope untouched by codecs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var checking: ContextCheckingCodec = .{};
    const chain = [_]PayloadCodec{checking.codec()};

    const response = try system.envelope(a, system.OnCompleteResponse{});
    var activation: proto.coresdk.workflow_activation.WorkflowActivation = .{ .run_id = "run" };
    try activation.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 1, .result = .{ .status = .{ .completed = response } } } } });

    try codec_mod.encodeMessage(@TypeOf(activation), &activation, &chain, a, testing.io, &.{ .namespace = "ns" });
    try testing.expectEqual(@as(usize, 0), checking.encode_payloads);
    const after_encode = activation.jobs.items[0].variant.?.resolve_nexus_operation.result.?.status.?.completed;
    try expectSameMetadata(response, after_encode);
    try testing.expectEqualSlices(u8, response.data, after_encode.data);

    try codec_mod.decodeMessage(@TypeOf(activation), &activation, &chain, a, testing.io, &.{ .namespace = "ns" });
    try testing.expectEqual(@as(usize, 0), checking.decode_payloads);
    const after_decode = activation.jobs.items[0].variant.?.resolve_nexus_operation.result.?.status.?.completed;
    try expectSameMetadata(response, after_decode);
    try testing.expectEqualSlices(u8, response.data, after_decode.data);
    _ = (try system.decode(a, after_decode)).on_complete_response;
}

test "nested OnCompleteRequest system envelopes respect max_system_payload_depth" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var checking: ContextCheckingCodec = .{};
    const chain = [_]PayloadCodec{checking.codec()};

    // Nest through result.success and source_context alternately up to max_system_payload_depth + 1.
    var nested = try converter.toPayload(a, @as([]const u8, "leaf"));
    for (0..max_system_payload_depth + 2) |level| {
        var command: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .input = nested };
        if (level <= max_system_payload_depth) {
            try codec_mod.encodeMessage(@TypeOf(command), &command, &chain, a, testing.io, &.{});
            try codec_mod.decodeMessage(@TypeOf(command), &command, &chain, a, testing.io, &.{});
        } else {
            try testing.expectError(error.CodecFailed, codec_mod.encodeMessage(@TypeOf(command), &command, &chain, a, testing.io, &.{}));
            try testing.expectError(error.CodecFailed, codec_mod.decodeMessage(@TypeOf(command), &command, &chain, a, testing.io, &.{}));
        }
        const req: system.OnCompleteRequest = if (level % 2 == 0)
            .{ .result = .{ .success = nested } }
        else
            .{ .source_context = nested };
        nested = try system.envelope(a, req);
    }
    try testing.expectEqual(max_system_payload_depth + 1, checking.encode_payloads);
    try testing.expectEqual(max_system_payload_depth + 1, checking.decode_payloads);
}

test "storedMessage traverses OnCompleteRequest inner payloads and leaves outer envelope and OnCompleteResponse unstored" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const ctx: Context = .{
        .namespace = "cb-ns",
        .workflow_id = "cb-wf",
        .nexus = .{ .endpoint = "ep", .service = "cb-svc", .operation = "on-complete" },
    };
    var mem: MemoryDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{mem.driver()}, .payload_size_threshold = 0 };
    var checking: ContextCheckingCodec = .{ .expected = ctx };
    const codecs = [_]PayloadCodec{checking.codec()};
    const pipeline: Pipeline = .{ .codecs = &codecs, .storage = &storage };

    // Success variant with source_context.
    const success_env = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "src-ctx")),
        .result = .{ .success = try converter.toPayload(a, @as([]const u8, "op-result")) },
    });
    var cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 1, .input = success_env };
    try storage_mod.encodeMessage(@TypeOf(cmd), &cmd, pipeline, a, testing.io, &ctx, &.{});
    try testing.expect(!checking.mismatch);
    try testing.expect(system.isMarked(cmd.input.?));
    try testing.expect(!storage_mod.isStorageReference(cmd.input.?));
    const stored_req = (try system.decode(a, cmd.input.?)).on_complete_request;
    try testing.expect(storage_mod.isStorageReference(stored_req.source_context.?));
    try testing.expect(storage_mod.isStorageReference(stored_req.result.?.success));

    try storage_mod.decodeMessage(@TypeOf(cmd), &cmd, pipeline, a, testing.io, &ctx);
    try testing.expect(!checking.mismatch);
    try testing.expect(system.isMarked(cmd.input.?));
    const decoded_req = (try system.decode(a, cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("src-ctx", try converter.fromPayload([]const u8, a, decoded_req.source_context.?));
    try testing.expectEqualStrings("op-result", try converter.fromPayload([]const u8, a, decoded_req.result.?.success));

    // Failure variant with details and encoded_attributes.
    var details: proto.temporal.api.common.v1.Payloads = .{};
    try details.payloads.append(a, try converter.toPayload(a, @as([]const u8, "fail-detail")));
    const failure_env = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-ctx")),
        .result = .{ .failure = .{
            .message = "boom",
            .encoded_attributes = try converter.toPayload(a, @as([]const u8, "fail-attrs")),
            .failure_info = .{ .application_failure_info = .{ .type = "Err", .details = details } },
        } },
    });
    var fail_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 2, .input = failure_env };
    try storage_mod.encodeMessage(@TypeOf(fail_cmd), &fail_cmd, pipeline, a, testing.io, &ctx, &.{});
    try testing.expect(!checking.mismatch);
    try testing.expect(system.isMarked(fail_cmd.input.?));
    try testing.expect(!storage_mod.isStorageReference(fail_cmd.input.?));
    const stored_fail = (try system.decode(a, fail_cmd.input.?)).on_complete_request;
    try testing.expect(storage_mod.isStorageReference(stored_fail.source_context.?));
    try testing.expect(storage_mod.isStorageReference(stored_fail.result.?.failure.encoded_attributes.?));
    try testing.expect(storage_mod.isStorageReference(stored_fail.result.?.failure.failure_info.?.application_failure_info.details.?.payloads.items[0]));

    try storage_mod.decodeMessage(@TypeOf(fail_cmd), &fail_cmd, pipeline, a, testing.io, &ctx);
    try testing.expect(!checking.mismatch);
    const decoded_fail = (try system.decode(a, fail_cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("fail-ctx", try converter.fromPayload([]const u8, a, decoded_fail.source_context.?));
    try testing.expectEqualStrings("fail-attrs", try converter.fromPayload([]const u8, a, decoded_fail.result.?.failure.encoded_attributes.?));
    try testing.expectEqualStrings("fail-detail", try converter.fromPayload([]const u8, a, decoded_fail.result.?.failure.failure_info.?.application_failure_info.details.?.payloads.items[0]));

    // OnCompleteResponse is never coded or stored by storedMessage.
    const stores_before = mem.store_calls;
    const retrieves_before = mem.retrieve_calls;
    const encodes_before = checking.encode_payloads;
    const decodes_before = checking.decode_payloads;
    const resp_env = try system.envelope(a, system.OnCompleteResponse{});
    var activation: proto.coresdk.workflow_activation.WorkflowActivation = .{ .run_id = "run" };
    try activation.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 3, .result = .{ .status = .{ .completed = resp_env } } } } });
    try storage_mod.encodeMessage(@TypeOf(activation), &activation, pipeline, a, testing.io, &ctx, &.{});
    try testing.expectEqual(stores_before, mem.store_calls);
    try testing.expectEqual(encodes_before, checking.encode_payloads);
    const encoded_resp = activation.jobs.items[0].variant.?.resolve_nexus_operation.result.?.status.?.completed;
    try testing.expect(system.isMarked(encoded_resp));
    try testing.expect(!storage_mod.isStorageReference(encoded_resp));
    try testing.expectEqualSlices(u8, resp_env.data, encoded_resp.data);

    try storage_mod.decodeMessage(@TypeOf(activation), &activation, pipeline, a, testing.io, &ctx);
    try testing.expectEqual(retrieves_before, mem.retrieve_calls);
    try testing.expectEqual(decodes_before, checking.decode_payloads);
    const decoded_resp = activation.jobs.items[0].variant.?.resolve_nexus_operation.result.?.status.?.completed;
    try testing.expect(system.isMarked(decoded_resp));
    try testing.expectEqualSlices(u8, resp_env.data, decoded_resp.data);

    // Codec-encoded storage references inside OnCompleteRequest resolve through decodeMessage.
    const ctx_ref = (try storage_mod.encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "enc-ctx"))}))[0];
    const res_ref = (try storage_mod.encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "enc-res"))}))[0];
    var enc_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 4, .input = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try storage_mod.testCodecEncodedRef(&codecs, a, testing.io, &ctx, ctx_ref, true),
        .result = .{ .success = try storage_mod.testCodecEncodedRef(&codecs, a, testing.io, &ctx, res_ref, true) },
    }) };
    try storage_mod.decodeMessage(@TypeOf(enc_cmd), &enc_cmd, pipeline, a, testing.io, &ctx);
    const decoded_enc = (try system.decode(a, enc_cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("enc-ctx", try converter.fromPayload([]const u8, a, decoded_enc.source_context.?));
    try testing.expectEqualStrings("enc-res", try converter.fromPayload([]const u8, a, decoded_enc.result.?.success));

    // Deeply nested OnCompleteRequest fails with error.CodecFailed under storedMessage too.
    var nested = try converter.toPayload(a, @as([]const u8, "leaf"));
    for (0..max_system_payload_depth + 1) |_| {
        nested = try system.envelope(a, system.OnCompleteRequest{ .result = .{ .success = nested } });
    }
    var deep_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 5, .input = nested };
    try testing.expectError(error.CodecFailed, storage_mod.encodeMessage(@TypeOf(deep_cmd), &deep_cmd, pipeline, a, testing.io, &ctx, &.{}));
    try testing.expectError(error.CodecFailed, storage_mod.decodeMessage(@TypeOf(deep_cmd), &deep_cmd, pipeline, a, testing.io, &ctx));
}

test "OnCompleteRequest contract types, defaults, and isOnCompleteRequest" {
    const Both = nexus.OnCompleteRequest(SampleOutput, []const u8);
    const OutOnly = nexus.OnCompleteRequest(SampleOutput, void);
    const CtxOnly = nexus.OnCompleteRequest(void, []const u8);
    const BothVoid = nexus.OnCompleteRequest(void, void);
    const OptOut = nexus.OnCompleteRequest(?[]const u8, converter.Bytes);

    try testing.expect(Both.Output == SampleOutput);
    try testing.expect(Both.SourceContext == []const u8);
    try testing.expect(@FieldType(Both, "source_context") == ?[]const u8);
    const both_default: Both = .{ .result = .{ .success = .{ .message = "ok", .length = 2 } } };
    try testing.expectEqual(@as(?[]const u8, null), both_default.source_context);
    const both_with_ctx: Both = .{
        .result = .{ .failure = .{ .message = "failed" } },
        .source_context = "caller-id",
    };
    try testing.expectEqualStrings("caller-id", both_with_ctx.source_context.?);
    try testing.expectEqualStrings("failed", both_with_ctx.result.failure.message);

    try testing.expect(@FieldType(OutOnly, "source_context") == void);
    const out_only: OutOnly = .{ .result = .{ .success = .{ .message = "hi", .length = 2 } } };
    try testing.expectEqual({}, out_only.source_context);

    try testing.expect(@FieldType(CtxOnly, "source_context") == ?[]const u8);
    const ctx_only: CtxOnly = .{ .result = .success, .source_context = "ctx" };
    try testing.expectEqualStrings("ctx", ctx_only.source_context.?);

    try testing.expect(@FieldType(BothVoid, "source_context") == void);
    const both_void: BothVoid = .{ .result = .success };
    try testing.expectEqual({}, both_void.source_context);

    try testing.expect(comptime nexus.isOnCompleteRequest(Both));
    try testing.expect(comptime nexus.isOnCompleteRequest(OutOnly));
    try testing.expect(comptime nexus.isOnCompleteRequest(CtxOnly));
    try testing.expect(comptime nexus.isOnCompleteRequest(BothVoid));
    try testing.expect(comptime nexus.isOnCompleteRequest(OptOut));

    const LookalikeValid = struct {
        pub const Output = SampleOutput;
        pub const SourceContext = []const u8;
    };
    const LookalikeInvalid = struct {
        pub const Output = *anyopaque;
        pub const SourceContext = ?[]const u8;
    };
    const LookalikeNonType = struct {
        pub const Output = 1;
        pub const SourceContext = "x";
    };
    try testing.expect(!(comptime nexus.isOnCompleteRequest(nexus.OnCompleteResponse)));
    try testing.expect(!(comptime nexus.isOnCompleteRequest(void)));
    try testing.expect(!(comptime nexus.isOnCompleteRequest(SampleInput)));
    try testing.expect(!(comptime nexus.isOnCompleteRequest(LookalikeValid)));
    try testing.expect(!(comptime nexus.isOnCompleteRequest(LookalikeInvalid)));
    try testing.expect(!(comptime nexus.isOnCompleteRequest(LookalikeNonType)));
}

test "ServiceDef accepts OnComplete operations alongside regular operations" {
    const OnCompleteEcho = nexus.OperationDef("on-echo-complete", nexus.OnCompleteRequest(SampleOutput, []const u8), nexus.OnCompleteResponse);
    const OnCompleteVoid = nexus.OperationDef("on-void-complete", nexus.OnCompleteRequest(void, void), nexus.OnCompleteResponse);

    const MixedService = nexus.ServiceDef("mixed-service", .{ SampleEcho, OnCompleteEcho, SamplePing, OnCompleteVoid });
    try testing.expectEqualStrings("mixed-service", MixedService.service_name);
    try testing.expectEqual(@as(usize, 4), MixedService.operation_defs.len);
    try testing.expect(MixedService.hasOperation(SampleEcho));
    try testing.expect(MixedService.hasOperation(OnCompleteEcho));
    try testing.expect(MixedService.hasOperation(SamplePing));
    try testing.expect(MixedService.hasOperation(OnCompleteVoid));
    try testing.expect(MixedService.operationNamed("on-echo-complete").? == OnCompleteEcho);
    try testing.expect(MixedService.operationNamed("on-void-complete").? == OnCompleteVoid);
    // Different OnCompleteRequest type arguments do not match.
    const OtherOnComplete = nexus.OperationDef("on-echo-complete", nexus.OnCompleteRequest(SampleOutput, void), nexus.OnCompleteResponse);
    try testing.expect(!MixedService.hasOperation(OtherOnComplete));
}
