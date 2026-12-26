//! Tests for Nexus completion-notification (`OnCompleteRequest` / `OnCompleteResponse`)
//! system envelopes, payload codec & external-storage traversal, and contract types.

const std = @import("std");
const proto = @import("../proto.zig");
const converter = @import("../converter.zig");
const failure_mod = @import("../failure.zig");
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
        const same_nexus = if (want.nexus) |w|
            if (ctx.nexus) |g|
                std.mem.eql(u8, g.endpoint, w.endpoint) and
                    std.mem.eql(u8, g.service, w.service) and
                    std.mem.eql(u8, g.operation, w.operation)
            else
                false
        else
            ctx.nexus == null;
        if (ctx.values != want.values or
            !std.mem.eql(u8, ctx.namespace, want.namespace) or
            !std.mem.eql(u8, ctx.workflow_id, want.workflow_id) or
            !std.mem.eql(u8, ctx.workflow_type, want.workflow_type) or
            !same_nexus)
        {
            self.mismatch = true;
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
    const failure_req: system.OnCompleteRequest = .{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-ctx")),
        .result = .{ .failure = try makeFailureWithDetails(a, "boom") },
    };
    const failure_env = try system.envelope(a, failure_req);
    const decoded_failure = (try system.decode(a, failure_env)).on_complete_request;
    try testing.expectEqualStrings("fail-ctx", try converter.fromPayload([]const u8, a, decoded_failure.source_context.?));
    const f = decoded_failure.result.?.failure;
    try testing.expectEqualStrings("boom", f.message);
    try testing.expectEqualStrings("attrs", try converter.fromPayload([]const u8, a, f.encoded_attributes.?));
    try testing.expectEqualStrings("boom", try converter.fromPayload([]const u8, a, f.failure_info.?.application_failure_info.details.?.payloads.items[0]));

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

    // Malformed protobuf wire bytes: truncated length-delimited field, truncated
    // field-tag varints (standalone, multi-byte, trailing after valid fields, and
    // inside a submessage), invalid tag, wrong wire type, and stray group end.
    const trailing_truncated_tag = try std.mem.concat(a, u8, &.{ marked.data, "\xff" });
    for ([_][]const u8{
        "\x0a\x0aA",
        "\xff",
        "\x8a\x80",
        trailing_truncated_tag,
        "\x1a\x01\xff",
        "\x00",
        "\x08\x01",
        "\x24",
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
    const failure_env = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-ctx")),
        .result = .{ .failure = try makeFailureWithDetails(a, "boom") },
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
    try testing.expectEqualStrings("attrs", try converter.fromPayload([]const u8, a, decoded_fail.result.?.failure.encoded_attributes.?));
    try testing.expectEqualStrings("boom", try converter.fromPayload([]const u8, a, decoded_fail.result.?.failure.failure_info.?.application_failure_info.details.?.payloads.items[0]));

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

const ContextStamped = struct {
    text: []const u8 = "",

    fn describe(a: Allocator, ctx: *const Context) error{OutOfMemory}![]const u8 {
        const n = ctx.nexus orelse return "no-nexus";
        return a.print("{s}/{s}/{s} ns={s}", .{ n.endpoint, n.service, n.operation, ctx.namespace });
    }

    pub fn toPayloadWithContext(v: ContextStamped, a: Allocator, ctx: *const Context) error{OutOfMemory}!Payload {
        return converter.toPayload(a, try a.print("{s}|{s}", .{ v.text, try describe(a, ctx) }));
    }

    pub fn fromPayloadWithContext(a: Allocator, ctx: *const Context, p: Payload) converter.DecodeError!ContextStamped {
        const raw = try converter.fromPayload([]const u8, a, p);
        return .{ .text = try a.print("{s}@{s}", .{ raw, try describe(a, ctx) }) };
    }
};

fn expectHandlerError(res: nexus.StartResult, want_type: nexus.HandlerErrorType, want_retryable: bool, parts: []const []const u8) !void {
    const e = switch (res) {
        .handler_error => |h| h,
        else => return error.TestUnexpectedResult,
    };
    try testing.expectEqual(want_type, e.type);
    try testing.expectEqual(want_retryable, e.retryable());
    for (parts) |part| {
        if (std.mem.find(u8, e.message, part) == null) {
            std.debug.print("message {s}\n  lacks {s}\n", .{ e.message, part });
            return error.TestUnexpectedResult;
        }
    }
}

fn expectMarkedOnCompleteResponse(a: Allocator, p: Payload) !void {
    try testing.expectEqualStrings("binary/protobuf", converter.encodingOf(p).?);
    try testing.expectEqualStrings("temporal.api.notificationservice.v1.OnCompleteResponse", system.messageTypeOf(p).?);
    try testing.expect(system.isMarked(p));
    try testing.expect(!storage_mod.isAnyStorageReference(p));
    _ = (try system.decode(a, p)).on_complete_response;
}

test "on-complete handler ServiceHandler mixes regular and OnComplete handlers across return shapes and receiver" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const OnVoid = nexus.OperationDef("on-void", nexus.OnCompleteRequest(SampleOutput, []const u8), nexus.OnCompleteResponse);
    const OnErrVoid = nexus.OperationDef("on-err-void", nexus.OnCompleteRequest(void, void), nexus.OnCompleteResponse);
    const OnResp = nexus.OperationDef("on-resp", nexus.OnCompleteRequest(i64, []const u8), nexus.OnCompleteResponse);
    const OnErrResp = nexus.OperationDef("on-err-resp", nexus.OnCompleteRequest([]const u8, void), nexus.OnCompleteResponse);
    const Svc = nexus.ServiceDef("mixed-handler-svc", .{ SampleEcho, OnVoid, OnErrVoid, OnResp, OnErrResp });

    const Receiver = struct {
        seen_void: ?SampleOutput = null,
        seen_void_ctx: ?[]const u8 = null,
        seen_err_void_count: usize = 0,
        seen_resp: ?i64 = null,
        seen_resp_ctx: ?[]const u8 = null,
        seen_err_resp: ?[]const u8 = null,

        fn echo(_: *@This(), _: *nexus.Context, in: SampleInput) !SampleOutput {
            return .{ .message = in.message, .length = in.message.len };
        }
        fn onVoid(self: *@This(), _: *nexus.Context, req: nexus.OnCompleteRequest(SampleOutput, []const u8)) void {
            self.seen_void = req.result.success;
            self.seen_void_ctx = req.source_context;
        }
        fn onErrVoid(self: *@This(), _: *nexus.Context, req: nexus.OnCompleteRequest(void, void)) !void {
            _ = req.result.success;
            self.seen_err_void_count += 1;
        }
        fn onResp(self: *@This(), _: *nexus.Context, req: nexus.OnCompleteRequest(i64, []const u8)) nexus.OnCompleteResponse {
            self.seen_resp = req.result.success;
            self.seen_resp_ctx = req.source_context;
            return .{};
        }
        fn onErrResp(self: *@This(), _: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, void)) !nexus.OnCompleteResponse {
            self.seen_err_resp = req.result.success;
            return .{};
        }
    };

    const Handler = nexus.ServiceHandler(Svc, .{
        nexus.OperationHandler(SampleEcho, Receiver.echo),
        nexus.OperationHandler(OnVoid, Receiver.onVoid),
        nexus.OperationHandler(OnErrVoid, Receiver.onErrVoid),
        nexus.OperationHandler(OnResp, Receiver.onResp),
        nexus.OperationHandler(OnErrResp, Receiver.onErrResp),
    });

    for (Handler.operations) |op| {
        try testing.expectEqual(nexus.Operation.Kind.sync, op.kind);
    }

    var recv: Receiver = .{};
    const reg = Handler.with(&recv);

    // Regular operation still works alongside OnComplete handlers.
    var echo_ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "mixed-handler-svc", .operation = "echo", .namespace = "ns" } };
    const echo_res = reg.find("echo").?.start(&echo_ctx, try converter.toPayload(a, SampleInput{ .message = "hi" })).succeeded.result;
    const echoed = try converter.fromPayload(SampleOutput, a, echo_res);
    try testing.expectEqualStrings("hi", echoed.message);

    // Marked envelope -> void return.
    var ctx1: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "mixed-handler-svc", .operation = "on-void", .namespace = "ns" } };
    const res1 = reg.find("on-void").?.start(&ctx1, try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "ctx-1")),
        .result = .{ .success = try converter.toPayload(a, SampleOutput{ .message = "ok", .length = 2 }) },
    }));
    try expectMarkedOnCompleteResponse(a, res1.succeeded.result);
    try testing.expectEqualStrings("ok", recv.seen_void.?.message);
    try testing.expectEqualStrings("ctx-1", recv.seen_void_ctx.?);

    // Unmarked envelope (with messageType) -> !void return; void output & void source_context ignore wire payloads.
    const unmarked_req = try (converter.ProtoBinary(system.OnCompleteRequest){ .message = .{
        .source_context = try converter.toPayload(a, @as([]const u8, "ignored-ctx")),
        .result = .{ .success = try converter.toPayload(a, @as([]const u8, "ignored-out")) },
    } }).toPayload(a);
    try testing.expect(!system.isMarked(unmarked_req));
    var ctx2: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "mixed-handler-svc", .operation = "on-err-void", .namespace = "ns" } };
    const res2 = reg.find("on-err-void").?.start(&ctx2, unmarked_req);
    try expectMarkedOnCompleteResponse(a, res2.succeeded.result);
    try testing.expectEqual(@as(usize, 1), recv.seen_err_void_count);

    // Unmarked envelope without messageType -> OnCompleteResponse return, omitted source_context -> null.
    const no_type_raw = try (converter.ProtoBinary(system.OnCompleteRequest){ .message = .{
        .result = .{ .success = try converter.toPayload(a, @as(i64, 123)) },
    } }).toPayload(a);
    const no_type = try converter.payloadWithEncoding(a, "binary/protobuf", no_type_raw.data);
    var ctx3: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "mixed-handler-svc", .operation = "on-resp", .namespace = "ns" } };
    const res3 = reg.find("on-resp").?.start(&ctx3, no_type);
    try expectMarkedOnCompleteResponse(a, res3.succeeded.result);
    try testing.expectEqual(@as(?i64, 123), recv.seen_resp);
    try testing.expectEqual(@as(?[]const u8, null), recv.seen_resp_ctx);

    // binary/null source_context decodes to null.
    const res3_null = reg.find("on-resp").?.start(&ctx3, try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as(?[]const u8, null)),
        .result = .{ .success = try converter.toPayload(a, @as(i64, 456)) },
    }));
    try expectMarkedOnCompleteResponse(a, res3_null.succeeded.result);
    try testing.expectEqual(@as(?i64, 456), recv.seen_resp);
    try testing.expectEqual(@as(?[]const u8, null), recv.seen_resp_ctx);

    // !OnCompleteResponse return.
    var ctx4: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "mixed-handler-svc", .operation = "on-err-resp", .namespace = "ns" } };
    const res4 = reg.find("on-err-resp").?.start(&ctx4, try system.envelope(a, system.OnCompleteRequest{
        .result = .{ .success = try converter.toPayload(a, @as([]const u8, "done")) },
    }));
    try expectMarkedOnCompleteResponse(a, res4.succeeded.result);
    try testing.expectEqualStrings("done", recv.seen_err_resp.?);

    // Cancel returns not_implemented because OnComplete operations are synchronous.
    const cancel_res = reg.find("on-void").?.cancel(&ctx1, "any-token");
    try testing.expectEqual(nexus.HandlerErrorType.not_implemented, cancel_res.handler_error.type);
    try testing.expect(!cancel_res.handler_error.retryable());
}

test "on-complete handler passes converterContext to custom payload hooks and failure_converter" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const OnStamped = nexus.OperationDef("on-stamped", nexus.OnCompleteRequest(ContextStamped, ContextStamped), nexus.OnCompleteResponse);
    const Svc = nexus.ServiceDef("ctx-svc", .{OnStamped});
    const State = struct {
        success_text: []const u8 = "",
        ctx_text: []const u8 = "",
        failure_msg: []const u8 = "",
        failure_stack: []const u8 = "",
        cause_msg: []const u8 = "",
        cause_stack: []const u8 = "",

        fn handle(s: *@This(), _: *nexus.Context, req: nexus.OnCompleteRequest(ContextStamped, ContextStamped)) !void {
            switch (req.result) {
                .success => |v| s.success_text = v.text,
                .failure => |f| {
                    s.failure_msg = f.message;
                    s.failure_stack = f.stack_trace;
                    if (f.cause) |c| {
                        s.cause_msg = c.message;
                        s.cause_stack = c.stack_trace;
                    }
                },
            }
            if (req.source_context) |sc| s.ctx_text = sc.text;
        }
    };
    const Handler = nexus.ServiceHandler(Svc, .{nexus.OperationHandler(OnStamped, State.handle)});

    const RecordingFailureConverter = struct {
        seen_endpoint: []const u8 = "",
        seen_service: []const u8 = "",
        seen_operation: []const u8 = "",
        seen_namespace: []const u8 = "",
        seen_decoded_message: []const u8 = "",

        fn iface(self: *@This()) converter.FailureConverter {
            return .{ .ptr = self, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
        }
        fn toFailure(_: *anyopaque, _: Allocator, _: *const Context, _: ?anyerror, f: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            return f;
        }
        fn fromFailure(ptr: *anyopaque, alloc: Allocator, ctx: *const Context, f: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.seen_namespace = ctx.namespace;
            if (ctx.nexus) |n| {
                self.seen_endpoint = n.endpoint;
                self.seen_service = n.service;
                self.seen_operation = n.operation;
            }
            // Must run after failure_mod.decodeAttributes restored message/stack_trace.
            self.seen_decoded_message = f.message;
            var out = f;
            out.message = try alloc.print("[fc]{s}", .{f.message});
            return out;
        }
    };

    var state: State = .{};
    const reg = Handler.with(&state);

    var ctx: nexus.Context = .{
        .arena = a,
        .io_ = testing.io,
        .info_ = .{ .endpoint = "ep-1", .service = "ctx-svc", .operation = "on-stamped", .namespace = "cb-ns" },
    };

    // Success + source_context custom fromPayloadWithContext receives ctx.converterContext().
    const success_res = reg.find("on-stamped").?.start(&ctx, try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "src")),
        .result = .{ .success = try converter.toPayload(a, @as([]const u8, "val")) },
    }));
    try expectMarkedOnCompleteResponse(a, success_res.succeeded.result);
    try testing.expectEqualStrings("val@ep-1/ctx-svc/on-stamped ns=cb-ns", state.success_text);
    try testing.expectEqualStrings("src@ep-1/ctx-svc/on-stamped ns=cb-ns", state.ctx_text);

    // Failure with encode_failure_attributes (including cause chain) + custom failure_converter.
    var fc: RecordingFailureConverter = .{};
    ctx.failure_converter = fc.iface();

    const cause = try a.create(failure_mod.Failure);
    cause.* = .{ .message = "inner secret", .stack_trace = "inner.zig:10" };
    var wire_failure: failure_mod.Failure = .{
        .message = "outer secret",
        .stack_trace = "outer.zig:20",
        .cause = cause,
    };
    try failure_mod.encodeAttributes(failure_mod.Failure, &wire_failure, a);
    try testing.expectEqualStrings(failure_mod.encoded_message, wire_failure.message);
    try testing.expectEqualStrings(failure_mod.encoded_message, wire_failure.cause.?.message);

    const fail_res = reg.find("on-stamped").?.start(&ctx, try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-src")),
        .result = .{ .failure = wire_failure },
    }));
    try expectMarkedOnCompleteResponse(a, fail_res.succeeded.result);
    try testing.expectEqualStrings("ep-1", fc.seen_endpoint);
    try testing.expectEqualStrings("ctx-svc", fc.seen_service);
    try testing.expectEqualStrings("on-stamped", fc.seen_operation);
    try testing.expectEqualStrings("cb-ns", fc.seen_namespace);
    try testing.expectEqualStrings("outer secret", fc.seen_decoded_message);
    try testing.expectEqualStrings("[fc]outer secret", state.failure_msg);
    try testing.expectEqualStrings("outer.zig:20", state.failure_stack);
    try testing.expectEqualStrings("inner secret", state.cause_msg);
    try testing.expectEqualStrings("inner.zig:10", state.cause_stack);
    try testing.expectEqualStrings("fail-src@ep-1/ctx-svc/on-stamped ns=cb-ns", state.ctx_text);
}

test "on-complete handler applies codecs and external storage to inner payloads only and preserves response links" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const OnDone = nexus.OperationDef("on-done", nexus.OnCompleteRequest([]const u8, []const u8), nexus.OnCompleteResponse);
    const Svc = nexus.ServiceDef("coded-svc", .{OnDone});
    const State = struct {
        success_val: []const u8 = "",
        failure_msg: []const u8 = "",
        failure_detail: []const u8 = "",
        cause_msg: []const u8 = "",
        ctx_val: ?[]const u8 = null,

        fn handle(s: *@This(), ctx: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, []const u8)) !void {
            switch (req.result) {
                .success => |v| s.success_val = v,
                .failure => |f| {
                    s.failure_msg = f.message;
                    if (f.failure_info) |info| {
                        const det = info.application_failure_info.details.?.payloads.items[0];
                        s.failure_detail = try converter.fromPayload([]const u8, ctx.allocator(), det);
                    }
                    if (f.cause) |c| s.cause_msg = c.message;
                },
            }
            s.ctx_val = req.source_context;
            // Simulate a link recorded by signalWorkflow / signalWithStartWorkflow.
            try ctx.response_links_.append(ctx.arena, .{ .variant = .{ .workflow_event = .{
                .namespace = "cb-ns",
                .workflow_id = "signaled-wf",
                .run_id = "run-1",
            } } });
        }
    };
    const Handler = nexus.ServiceHandler(Svc, .{nexus.OperationHandler(OnDone, State.handle)});

    var values: propagation.Values = .init(a);
    try values.put(tenant_key, "acme");
    const expected_conv_ctx: Context = .{
        .values = &values,
        .namespace = "cb-ns",
        .nexus = .{ .endpoint = "ep", .service = "coded-svc", .operation = "on-done" },
    };

    var checking: ContextCheckingCodec = .{ .expected = expected_conv_ctx };
    const codecs = [_]PayloadCodec{checking.codec()};
    var mem: MemoryDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{mem.driver()}, .payload_size_threshold = 0 };
    const pipeline: Pipeline = .{ .codecs = &codecs, .storage = &storage };

    var state: State = .{};
    const reg = Handler.with(&state);

    // 1. Success + source_context encoded through codecs + external storage (including a codec-encoded ref).
    const plain_res_ref = (try storage_mod.encodeStoredPayloads(&codecs, &storage, a, testing.io, &expected_conv_ctx, &.{try converter.toPayload(a, @as([]const u8, "secret-result"))}))[0];
    const coded_res_ref = try storage_mod.testCodecEncodedRef(&codecs, a, testing.io, &expected_conv_ctx, plain_res_ref, true);
    const plain_ctx_ref = (try storage_mod.encodeStoredPayloads(&codecs, &storage, a, testing.io, &expected_conv_ctx, &.{try converter.toPayload(a, @as([]const u8, "secret-ctx"))}))[0];

    const wire_success = try system.envelope(a, system.OnCompleteRequest{
        .source_context = plain_ctx_ref,
        .result = .{ .success = coded_res_ref },
    });

    const encodes_before = checking.encode_payloads;
    const stores_before = mem.store_calls;
    var ctx1: nexus.Context = .{
        .arena = a,
        .io_ = testing.io,
        .info_ = .{ .endpoint = "ep", .service = "coded-svc", .operation = "on-done", .namespace = "cb-ns" },
        .propagated_ = values,
        .codecs = &codecs,
        .external_storage = storage,
    };
    checking.expected = ctx1.converterContext();
    const res1 = reg.find("on-done").?.start(&ctx1, wire_success).succeeded;
    try testing.expect(!checking.mismatch);
    try testing.expectEqualStrings("secret-result", state.success_val);
    try testing.expectEqualStrings("secret-ctx", state.ctx_val.?);
    // Output OnCompleteResponse bypassed codecs and external storage and preserved response_links_.
    try testing.expectEqual(encodes_before, checking.encode_payloads);
    try testing.expectEqual(stores_before, mem.store_calls);
    try expectMarkedOnCompleteResponse(a, res1.result);
    try testing.expectEqual(@as(usize, 1), res1.links.len);
    try testing.expectEqualStrings("signaled-wf", res1.links[0].variant.?.workflow_event.workflow_id);

    // 2. Failure with encoded attributes, details, cause chain, and source_context encoded through codecs + storage.
    checking.expected = expected_conv_ctx;
    const cause = try a.create(failure_mod.Failure);
    cause.* = .{ .message = "root cause secret" };
    var details: proto.temporal.api.common.v1.Payloads = .{};
    try details.payloads.append(a, try converter.toPayload(a, @as([]const u8, "detail-secret")));
    var raw_fail_req: system.OnCompleteRequest = .{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-ctx-secret")),
        .result = .{ .failure = .{
            .message = "top failure secret",
            .cause = cause,
            .failure_info = .{ .application_failure_info = .{ .type = "AppErr", .details = details } },
        } },
    };
    try failure_mod.encodeAttributes(system.OnCompleteRequest, &raw_fail_req, a);
    try storage_mod.encodeMessage(system.OnCompleteRequest, &raw_fail_req, pipeline, a, testing.io, &expected_conv_ctx, &.{});
    const wire_fail = try system.envelope(a, raw_fail_req);

    const encodes_before_fail = checking.encode_payloads;
    const stores_before_fail = mem.store_calls;
    var ctx2: nexus.Context = .{
        .arena = a,
        .io_ = testing.io,
        .info_ = .{ .endpoint = "ep", .service = "coded-svc", .operation = "on-done", .namespace = "cb-ns" },
        .propagated_ = values,
        .codecs = &codecs,
        .external_storage = storage,
    };
    checking.expected = ctx2.converterContext();
    const res2 = reg.find("on-done").?.start(&ctx2, wire_fail).succeeded;
    try testing.expect(!checking.mismatch);
    try testing.expectEqualStrings("top failure secret", state.failure_msg);
    try testing.expectEqualStrings("detail-secret", state.failure_detail);
    try testing.expectEqualStrings("root cause secret", state.cause_msg);
    try testing.expectEqualStrings("fail-ctx-secret", state.ctx_val.?);
    try testing.expectEqual(encodes_before_fail, checking.encode_payloads);
    try testing.expectEqual(stores_before_fail, mem.store_calls);
    try expectMarkedOnCompleteResponse(a, res2.result);
    try testing.expectEqual(@as(usize, 1), res2.links.len);

    // 3. Outer envelope itself is NOT decoded through codecs or external storage.
    checking.expected = expected_conv_ctx;
    const outer_coded = (try codec_mod.encodePayloadsWithContext(&codecs, a, testing.io, &expected_conv_ctx, &.{wire_success}))[0];
    var ctx3 = ctx1;
    ctx3.response_links_ = .empty;
    checking.expected = ctx3.converterContext();
    const decodes_before = checking.decode_payloads;
    const outer_err = reg.find("on-done").?.start(&ctx3, outer_coded);
    try expectHandlerError(outer_err, .bad_request, false, &.{
        "nexus operation \"on-done\" of service \"coded-svc\"",
        "not a valid OnCompleteRequest envelope",
        ContextCheckingCodec.encoding,
    });
    try testing.expectEqual(decodes_before, checking.decode_payloads);
}

test "on-complete handler propagates handler errors identically to regular operations" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const OnDone = nexus.OperationDef("on-done", nexus.OnCompleteRequest([]const u8, void), nexus.OnCompleteResponse);
    const Svc = nexus.ServiceDef("err-svc", .{OnDone});
    const H = struct {
        fn handle(ctx: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, void)) !void {
            const cmd = req.result.success;
            if (std.mem.eql(u8, cmd, "op-fail")) return ctx.fail(.{ .message = "rejected", .type = "Rejected" });
            if (std.mem.eql(u8, cmd, "op-cancel")) return ctx.failCanceled("aborted");
            if (std.mem.eql(u8, cmd, "handler-err")) return ctx.handlerError(.{ .type = .conflict, .message = "already processed" });
            if (std.mem.eql(u8, cmd, "plain")) return error.DownstreamDown;
        }
    };
    const Handler = nexus.ServiceHandler(Svc, .{nexus.OperationHandler(OnDone, H.handle)});
    const op = Handler.registered.find("on-done").?;

    var ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "err-svc", .operation = "on-done" } };
    const op_fail = op.start(&ctx, try system.envelope(a, system.OnCompleteRequest{ .result = .{ .success = try converter.toPayload(a, @as([]const u8, "op-fail")) } })).operation_error;
    try testing.expectEqual(nexus.OperationError.State.failed, op_fail.state);
    try testing.expectEqualStrings("rejected", op_fail.failure.message);

    ctx.pending = null;
    const op_cancel = op.start(&ctx, try system.envelope(a, system.OnCompleteRequest{ .result = .{ .success = try converter.toPayload(a, @as([]const u8, "op-cancel")) } })).operation_error;
    try testing.expectEqual(nexus.OperationError.State.canceled, op_cancel.state);
    try testing.expectEqualStrings("aborted", op_cancel.failure.message);

    ctx.pending = null;
    const h_err = op.start(&ctx, try system.envelope(a, system.OnCompleteRequest{ .result = .{ .success = try converter.toPayload(a, @as([]const u8, "handler-err")) } })).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.conflict, h_err.type);
    try testing.expectEqualStrings("already processed", h_err.message);
    try testing.expect(!h_err.retryable());

    ctx.pending = null;
    const plain = op.start(&ctx, try system.envelope(a, system.OnCompleteRequest{ .result = .{ .success = try converter.toPayload(a, @as([]const u8, "plain")) } })).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, plain.type);
    try testing.expect(plain.retryable());
    try testing.expectEqualStrings("DownstreamDown", plain.cause.?.type);
}

test "on-complete handler error paths return actionable bad_request and retryable internal errors" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const OnDone = nexus.OperationDef("on-done", nexus.OnCompleteRequest(SampleOutput, i64), nexus.OnCompleteResponse);
    const Svc = nexus.ServiceDef("bad-svc", .{OnDone});
    const H = struct {
        fn handle(_: *nexus.Context, _: nexus.OnCompleteRequest(SampleOutput, i64)) void {}
    };
    const Handler = nexus.ServiceHandler(Svc, .{nexus.OperationHandler(OnDone, H.handle)});
    const op = Handler.registered.find("on-done").?;
    const what = "nexus operation \"on-done\" of service \"bad-svc\"";

    var ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "bad-svc", .operation = "on-done", .namespace = "ns" } };

    // 1. Missing input (null).
    try expectHandlerError(op.start(&ctx, null), .bad_request, false, &.{ what, "no input" });

    // 2. Non-protobuf outer payload.
    try expectHandlerError(
        op.start(&ctx, try converter.toPayload(a, @as([]const u8, "not-proto"))),
        .bad_request,
        false,
        &.{ what, "OnCompleteRequest", "json/plain", "messageType \"none\"" },
    );

    // 3. Wrong messageType on outer envelope.
    try expectHandlerError(
        op.start(&ctx, try system.envelope(a, system.OnCompleteResponse{})),
        .bad_request,
        false,
        &.{ what, "binary/protobuf", "temporal.api.notificationservice.v1.OnCompleteResponse" },
    );

    // 4. Malformed protobuf bytes in outer envelope.
    var bad_wire = try system.envelope(a, system.OnCompleteRequest{});
    bad_wire.data = "\x0a\x0aA";
    try expectHandlerError(
        op.start(&ctx, bad_wire),
        .bad_request,
        false,
        &.{ what, "binary/protobuf", "temporal.api.notificationservice.v1.OnCompleteRequest" },
    );

    // 5. Missing result oneof.
    try expectHandlerError(
        op.start(&ctx, try system.envelope(a, system.OnCompleteRequest{ .source_context = try converter.toPayload(a, @as(i64, 1)) })),
        .bad_request,
        false,
        &.{ what, "neither a success payload nor a failure" },
    );

    // 6. Undecodable result.success.
    try expectHandlerError(
        op.start(&ctx, try system.envelope(a, system.OnCompleteRequest{
            .result = .{ .success = try converter.toPayload(a, @as(i64, 42)) },
        })),
        .bad_request,
        false,
        &.{ what, "result.success", "SampleOutput", "InvalidPayload", "json/plain" },
    );

    // 7. Undecodable source_context.
    try expectHandlerError(
        op.start(&ctx, try system.envelope(a, system.OnCompleteRequest{
            .source_context = try converter.toPayload(a, @as([]const u8, "not-an-int")),
            .result = .{ .success = try converter.toPayload(a, SampleOutput{ .message = "ok", .length = 2 }) },
        })),
        .bad_request,
        false,
        &.{ what, "source_context", "i64", "InvalidPayload", "json/plain" },
    );

    // 8. CodecFailed -> retryable internal HandlerError.
    const FailingCodec = struct {
        fn codec(self: *@This()) PayloadCodec {
            return .{ .ptr = self, .vtable = &.{ .decodeWithContext = decode } };
        }
        fn decode(_: *anyopaque, _: Allocator, _: Io, _: *const Context, _: []const Payload) CodecError![]Payload {
            return error.CodecFailed;
        }
    };
    var bad_codec: FailingCodec = .{};
    const bad_codecs = [_]PayloadCodec{bad_codec.codec()};
    var codec_ctx = ctx;
    codec_ctx.codecs = &bad_codecs;
    try expectHandlerError(
        op.start(&codec_ctx, try system.envelope(a, system.OnCompleteRequest{
            .result = .{ .success = try converter.toPayload(a, SampleOutput{ .message = "ok", .length = 2 }) },
        })),
        .internal,
        true,
        &.{ what, "CodecFailed" },
    );

    // 9. StorageFailed -> retryable internal HandlerError.
    var mem: MemoryDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{mem.driver()}, .payload_size_threshold = 0 };
    const missing_ref = try (storage_mod.StorageReference{
        .driver_name = "on-complete-mem",
        .claim = .{ .data = &.{.{ .key = "id", .value = "999" }} },
        .stored_size = 10,
    }).encode(a);
    var storage_ctx = ctx;
    storage_ctx.external_storage = storage;
    try expectHandlerError(
        op.start(&storage_ctx, try system.envelope(a, system.OnCompleteRequest{
            .result = .{ .success = missing_ref },
        })),
        .internal,
        true,
        &.{ what, "external storage failed", "StorageFailed" },
    );

    // 10. OOM in failure_converter -> retryable internal HandlerError.
    const OomFailureConverter = struct {
        fn iface(self: *@This()) converter.FailureConverter {
            return .{ .ptr = self, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
        }
        fn toFailure(_: *anyopaque, _: Allocator, _: *const Context, _: ?anyerror, f: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            return f;
        }
        fn fromFailure(_: *anyopaque, _: Allocator, _: *const Context, _: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            return error.OutOfMemory;
        }
    };
    var oom_fc: OomFailureConverter = .{};
    var oom_ctx = ctx;
    oom_ctx.failure_converter = oom_fc.iface();
    try expectHandlerError(
        op.start(&oom_ctx, try system.envelope(a, system.OnCompleteRequest{
            .result = .{ .failure = .{ .message = "boom" } },
        })),
        .internal,
        true,
        &.{ what, "out of memory converting its failure" },
    );
}
