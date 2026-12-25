//! Unit tests for dynamic Temporal Nexus operation and service handlers:
//! `nexus.DynamicOperationHandler`, `nexus.DynamicServiceHandler`, `nexus.DynamicResult`,
//! `nexus.Operation.Kind.dynamic`, and `nexus.Registered.dynamic_operation`.

const std = @import("std");
const activity = @import("activity.zig");
const converter = @import("converter.zig");
const failure_mod = @import("failure.zig");
const nexus = @import("nexus.zig");
const outcome = @import("nexus/outcome.zig");
const testing_mod = @import("testing.zig");
const workflow = @import("workflow.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Payload = converter.Payload;
const testing = std.testing;

fn makeContext(arena: Allocator, service: []const u8, operation: []const u8) nexus.Context {
    return .{
        .arena = arena,
        .io_ = testing.io,
        .info_ = .{
            .service = service,
            .operation = operation,
            .namespace = "default",
            .endpoint = "test-ep",
        },
    };
}

fn encodeBase64(a: Allocator, text: []const u8) Allocator.Error![]const u8 {
    const encoder = std.base64.url_safe_no_pad.Encoder;
    return encoder.encode(try a.alloc(u8, encoder.calcSize(text.len)), text);
}

const ContextProbe = struct {
    text: []const u8 = "",

    pub fn toPayloadWithContext(v: ContextProbe, a: Allocator, ctx: *const converter.Context) Allocator.Error!Payload {
        const desc = if (ctx.nexus) |n|
            try a.print("nexus={s}/{s}/{s} ns={s}", .{ n.endpoint, n.service, n.operation, ctx.namespace })
        else if (ctx.workflow_type.len > 0)
            try a.print("wf={s}/{s} ns={s}", .{ ctx.workflow_type, ctx.workflow_id, ctx.namespace })
        else if (ctx.activity_type.len > 0)
            try a.print("act={s}/{s} ns={s}", .{ ctx.activity_type, ctx.activity_id, ctx.namespace })
        else
            try a.print("plain ns={s}", .{ctx.namespace});
        return converter.toPayload(a, try a.print("{s}|{s}", .{ v.text, desc }));
    }

    pub fn fromPayloadWithContext(a: Allocator, ctx: *const converter.Context, p: Payload) converter.DecodeError!ContextProbe {
        const raw = try converter.fromPayload([]const u8, a, p);
        const desc = if (ctx.nexus) |n|
            try a.print("{s}/{s}/{s}", .{ n.endpoint, n.service, n.operation })
        else
            "none";
        return .{ .text = try a.print("{s}@{s}", .{ raw, desc }) };
    }
};

const TestWorkflow = struct {
    fn run(ctx: *workflow.Context, arg: []const u8) error{Canceled}![]const u8 {
        try ctx.sleep(.fromSeconds(3600));
        return arg;
    }
    const Def = workflow.Def("DynamicNexusTestWf", run);
};

const TestActivity = struct {
    fn run(ctx: *activity.Context, arg: []const u8) Allocator.Error![]const u8 {
        return std.ascii.allocUpperString(ctx.allocator(), arg);
    }
    const Def = activity.Def("DynamicNexusTestAct", run);
};

// ---------------------------------------------------------------- registration & dispatch

test "nexus_dynamic_test: ServiceHandler with DynamicOperationHandler resolves static first and falls back to dynamic" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Echo = nexus.OperationDef("echo", []const u8, []const u8);
    const Svc = nexus.ServiceDef("mixed-svc", .{Echo});
    const State = struct {
        prefix: []const u8,
        static_calls: u32 = 0,
        dynamic_calls: u32 = 0,

        fn echo(s: *@This(), ctx: *nexus.Context, in: []const u8) Allocator.Error![]const u8 {
            s.static_calls += 1;
            return ctx.allocator().print("static:{s}:{s}", .{ s.prefix, in });
        }

        fn dynamic(s: *@This(), ctx: *nexus.Context, input: converter.EncodedValue) anyerror!nexus.DynamicResult {
            s.dynamic_calls += 1;
            const text = if (input.hasValue()) try input.get([]const u8, ctx.allocator()) else "empty";
            return nexus.DynamicResult.syncValue(ctx, try ctx.allocator().print("dyn:{s}:{s}:{s}", .{ s.prefix, ctx.info().operation, text }));
        }
    };
    const Handler = nexus.ServiceHandler(Svc, .{
        nexus.OperationHandler(Echo, State.echo),
        nexus.DynamicOperationHandler(State.dynamic),
    });

    try testing.expect(Handler.Receiver == State);
    try testing.expect(Handler.dynamic_operation != null);
    try testing.expectEqual(nexus.Operation.Kind.dynamic, Handler.dynamic_operation.?.kind);
    try testing.expectEqualStrings("", Handler.dynamic_operation.?.name);

    var state: State = .{ .prefix = "p" };
    const reg = Handler.with(&state);
    try testing.expect(reg.dynamic_operation != null);

    // Static operation takes precedence over dynamic fallback.
    const static_op = reg.find("echo").?;
    try testing.expectEqual(nexus.Operation.Kind.sync, static_op.operation.kind);
    var sctx = makeContext(a, "mixed-svc", "echo");
    const sres = static_op.start(&sctx, try converter.toPayload(a, @as([]const u8, "hi")));
    try testing.expectEqualStrings("\"static:p:hi\"", sres.succeeded.result.data);
    try testing.expectEqual(@as(u32, 1), state.static_calls);
    try testing.expectEqual(@as(u32, 0), state.dynamic_calls);

    // Unknown operation falls back to dynamic handler with shared receiver.
    const dyn_op = reg.find("anything-else").?;
    try testing.expectEqual(nexus.Operation.Kind.dynamic, dyn_op.operation.kind);
    var dctx = makeContext(a, "mixed-svc", "anything-else");
    const dres = dyn_op.start(&dctx, try converter.toPayload(a, @as([]const u8, "world")));
    try testing.expectEqualStrings("\"dyn:p:anything-else:world\"", dres.succeeded.result.data);
    try testing.expectEqual(@as(u32, 1), state.dynamic_calls);

    // Null input reaches dynamic handler as EncodedValue with hasValue() == false.
    var nctx = makeContext(a, "mixed-svc", "no-input");
    const nres = reg.find("no-input").?.start(&nctx, null);
    try testing.expectEqualStrings("\"dyn:p:no-input:empty\"", nres.succeeded.result.data);
}

test "nexus_dynamic_test: ServiceHandler derives Receiver from DynamicOperationHandler alone, and supports const receivers and plain returns" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Ping = nexus.OperationDef("ping", void, void);
    const Svc = nexus.ServiceDef("dyn-recv-svc", .{Ping});
    const Config = struct {
        tag: []const u8,

        fn handle(c: *const @This(), ctx: *nexus.Context, _: converter.EncodedValue) nexus.DynamicResult {
            return .{ .sync = converter.toPayload(ctx.allocator(), c.tag) catch unreachable };
        }
    };
    const Handler = nexus.ServiceHandler(Svc, .{
        nexus.OperationHandler(Ping, struct {
            fn ping(_: *nexus.Context) void {}
        }.ping),
        nexus.DynamicOperationHandler(Config.handle),
    });

    try testing.expect(Handler.Receiver == Config);
    var cfg: Config = .{ .tag = "const-ok" };
    const reg = Handler.with(&cfg);
    var ctx = makeContext(a, "dyn-recv-svc", "fallback");
    const res = reg.find("fallback").?.start(&ctx, null);
    try testing.expectEqualStrings("\"const-ok\"", res.succeeded.result.data);
}

test "nexus_dynamic_test: DynamicServiceHandler supports stateless and receiver-bound dynamic-only services" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Stateless = nexus.DynamicServiceHandler("stateless-dyn", struct {
        fn handle(ctx: *nexus.Context, input: converter.EncodedValue) anyerror!nexus.DynamicResult {
            const v = try input.get(i64, ctx.allocator());
            return nexus.DynamicResult.syncValue(ctx, v * 2);
        }
    }.handle);

    try testing.expectEqualStrings("stateless-dyn", Stateless.service_name);
    try testing.expect(Stateless.Receiver == void);
    try testing.expectEqual(@as(usize, 0), Stateless.operations.len);
    try testing.expectEqual(nexus.Operation.Kind.dynamic, Stateless.dynamic_operation.kind);

    const reg = Stateless.registered;
    var ctx = makeContext(a, "stateless-dyn", "double");
    const res = reg.find("double").?.start(&ctx, try converter.toPayload(a, @as(i64, 21)));
    try testing.expectEqualStrings("42", res.succeeded.result.data);

    const Counter = struct {
        base: u32,
        fn handle(self: *const @This(), c: *nexus.Context, _: converter.EncodedValue) Allocator.Error!nexus.DynamicResult {
            return nexus.DynamicResult.syncValue(c, self.base);
        }
    };
    const Bound = nexus.DynamicServiceHandler("bound-dyn", Counter.handle);
    try testing.expect(Bound.Receiver == Counter);
    var counter: Counter = .{ .base = 99 };
    const breg = Bound.with(&counter);
    var bctx = makeContext(a, "bound-dyn", "any");
    const bres = breg.find("any").?.start(&bctx, null);
    try testing.expectEqualStrings("99", bres.succeeded.result.data);
}

// ---------------------------------------------------------------- DynamicResult constructors

test "nexus_dynamic_test: DynamicResult constructors encode comptime literals, void, RawValue, Payload, and target converter contexts" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ctx = makeContext(a, "res-svc", "res-op");

    // syncValue accepts comptime_int, comptime_float, void, RawValue, Payload, and context-aware types.
    const int_res = try nexus.DynamicResult.syncValue(&ctx, 7);
    try testing.expectEqualStrings("7", int_res.sync.data);

    const float_res = try nexus.DynamicResult.syncValue(&ctx, 1.5);
    try testing.expectEqualStrings("1.5", float_res.sync.data);

    const void_res = try nexus.DynamicResult.syncValue(&ctx, {});
    try testing.expectEqualStrings("binary/null", converter.encodingOf(void_res.sync).?);

    const raw_payload = try converter.toPayload(a, @as([]const u8, "raw-bytes"));
    const raw_res = try nexus.DynamicResult.syncValue(&ctx, converter.RawValue{ .payload = raw_payload });
    try testing.expectEqualStrings("\"raw-bytes\"", raw_res.sync.data);

    const passthrough = try nexus.DynamicResult.syncValue(&ctx, raw_payload);
    try testing.expectEqualStrings("\"raw-bytes\"", passthrough.sync.data);

    const probed = try nexus.DynamicResult.syncValue(&ctx, ContextProbe{ .text = "v" });
    try testing.expectEqualStrings("\"v|nexus=test-ep/res-svc/res-op ns=default\"", probed.sync.data);

    // startWorkflow defaults empty id via cached requestId and uses workflow converter context.
    const wf1 = try nexus.DynamicResult.startWorkflow(&ctx, TestWorkflow.Def, .{}, .{"hello"});
    try testing.expectEqualStrings("DynamicNexusTestWf", wf1.workflow.workflow_type);
    try testing.expect(wf1.workflow.options.id.len > 0);
    try testing.expectEqual(@as(usize, 1), wf1.workflow.args.len);
    try testing.expectEqualStrings("\"hello\"", wf1.workflow.args[0].data);

    // A second call on the same context with empty info.request_id reuses the cached generated ID.
    const wf2 = try nexus.DynamicResult.startWorkflowByName(&ctx, "CustomWf", .{}, .{ContextProbe{ .text = "arg" }});
    try testing.expectEqualStrings(wf1.workflow.options.id, wf2.workflow.options.id);
    const expected_wf_arg = try a.print("\"arg|wf=CustomWf/{s} ns=default\"", .{wf1.workflow.options.id});
    try testing.expectEqualStrings(expected_wf_arg, wf2.workflow.args[0].data);

    // startActivity and startActivityByName encode with activity converter context and preserve explicit id.
    const act1 = try nexus.DynamicResult.startActivity(&ctx, TestActivity.Def, .{
        .id = "act-explicit",
        .task_queue = "tq",
        .start_to_close_timeout = .fromSeconds(5),
    }, .{"shout"});
    try testing.expectEqualStrings("DynamicNexusTestAct", act1.activity.activity_type);
    try testing.expectEqualStrings("act-explicit", act1.activity.options.id);
    try testing.expectEqual(@as(usize, 1), act1.activity.args.len);
    try testing.expectEqualStrings("\"shout\"", act1.activity.args[0].data);

    const act2 = try nexus.DynamicResult.startActivityByName(&ctx, "CustomAct", .{
        .task_queue = "tq",
        .start_to_close_timeout = .fromSeconds(5),
    }, .{ContextProbe{ .text = "a" }});
    try testing.expectEqualStrings(wf1.workflow.options.id, act2.activity.options.id);
    const expected_act_arg = try a.print("\"a|act=CustomAct/{s} ns=default\"", .{wf1.workflow.options.id});
    try testing.expectEqualStrings(expected_act_arg, act2.activity.args[0].data);

    // Explicit info.request_id takes precedence over the cached generated UUID.
    ctx.info_.request_id = "explicit-req-id";
    const wf3 = try nexus.DynamicResult.startWorkflowByName(&ctx, "CustomWf", .{}, .{});
    try testing.expectEqualStrings("explicit-req-id", wf3.workflow.options.id);
}

// ---------------------------------------------------------------- codecs & external storage

const RecordingDriver = struct {
    arena: Allocator,
    stored: std.ArrayList(Payload) = .empty,
    store_calls: usize = 0,
    retrieve_calls: usize = 0,
    fail_store: bool = false,
    fail_retrieve: bool = false,
    last_store_operation: []const u8 = "",

    fn driver(d: *RecordingDriver) converter.StorageDriver {
        return .{ .name = "dyn-test", .driver_type = "test", .ptr = d, .vtable = &.{ .store = storeFn, .retrieve = retrieveFn } };
    }

    fn storeFn(ptr: *anyopaque, arena: Allocator, _: Io, ctx: *const converter.Context, payloads: []const Payload) converter.StorageError![]converter.StorageClaim {
        const d: *RecordingDriver = @ptrCast(@alignCast(ptr));
        d.store_calls += 1;
        if (ctx.nexus) |n| d.last_store_operation = n.operation;
        if (d.fail_store) return error.StorageFailed;
        const claims = try arena.alloc(converter.StorageClaim, payloads.len);
        for (claims, payloads) |*c, p| {
            const entry = try arena.create(converter.StorageClaim.Entry);
            entry.* = .{ .key = "i", .value = try arena.print("{d}", .{d.stored.items.len}) };
            try d.stored.append(d.arena, p);
            c.* = .{ .data = entry[0..1] };
        }
        return claims;
    }

    fn retrieveFn(ptr: *anyopaque, arena: Allocator, _: Io, claims: []const converter.StorageClaim) converter.StorageError![]Payload {
        const d: *RecordingDriver = @ptrCast(@alignCast(ptr));
        d.retrieve_calls += 1;
        if (d.fail_retrieve) return error.StorageFailed;
        const out = try arena.alloc(Payload, claims.len);
        for (out, claims) |*o, c| {
            const i = std.fmt.parseInt(usize, c.get("i") orelse return error.StorageFailed, 10) catch return error.StorageFailed;
            if (i >= d.stored.items.len) return error.StorageFailed;
            o.* = d.stored.items[i];
        }
        return out;
    }
};

test "nexus_dynamic_test: dynamic sync input and output run through wire codecs, external storage, and runtime converterContext" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var store_driver: RecordingDriver = .{ .arena = a };
    const storage: converter.ExternalStorage = .{ .drivers = &.{store_driver.driver()}, .payload_size_threshold = 0 };

    const Dyn = nexus.DynamicServiceHandler("coded-svc", struct {
        fn handle(ctx: *nexus.Context, input: converter.EncodedValue) anyerror!nexus.DynamicResult {
            const probe = try input.get(ContextProbe, ctx.allocator());
            return nexus.DynamicResult.syncValue(ctx, ContextProbe{ .text = probe.text });
        }
    }.handle);

    const wire_in_plain = try converter.toPayload(a, @as([]const u8, "secret"));
    var ctx = makeContext(a, "coded-svc", "runtime-op");
    ctx.codecs = &codecs;
    ctx.external_storage = storage;
    const conv_ctx = ctx.converterContext();
    const wire_in = (try converter.encodeStoredPayloads(&codecs, &storage, a, testing.io, &conv_ctx, &.{wire_in_plain}))[0];
    try testing.expect(converter.isStorageReference(wire_in));

    const res = Dyn.registered.find("runtime-op").?.start(&ctx, wire_in);
    const wire_out = res.succeeded.result;
    try testing.expect(converter.isStorageReference(wire_out));
    try testing.expectEqualStrings("runtime-op", store_driver.last_store_operation);
    try testing.expectEqual(@as(usize, 1), store_driver.retrieve_calls);
    try testing.expectEqual(@as(usize, 2), store_driver.store_calls);

    const decoded_out = (try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &conv_ctx, &.{wire_out}))[0];
    try testing.expectEqualStrings("\"secret@test-ep/coded-svc/runtime-op|nexus=test-ep/coded-svc/runtime-op ns=default\"", decoded_out.data);

    // Storage retrieval failure maps to internal handler error naming the runtime operation.
    store_driver.fail_retrieve = true;
    var rctx = makeContext(a, "coded-svc", "retrieve-fail-op");
    rctx.codecs = &codecs;
    rctx.external_storage = storage;
    const rerr = Dyn.registered.find("retrieve-fail-op").?.start(&rctx, wire_in).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, rerr.type);
    try testing.expect(std.mem.find(u8, rerr.message, "retrieve-fail-op") != null);
    try testing.expect(std.mem.find(u8, rerr.message, "StorageFailed") != null);

    // Storage store failure maps to internal handler error naming the runtime operation.
    store_driver.fail_retrieve = false;
    store_driver.fail_store = true;
    var sctx = makeContext(a, "coded-svc", "store-fail-op");
    sctx.codecs = &codecs;
    sctx.external_storage = storage;
    const serr = Dyn.registered.find("store-fail-op").?.start(&sctx, wire_in).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, serr.type);
    try testing.expect(std.mem.find(u8, serr.message, "store-fail-op") != null);
    try testing.expect(std.mem.find(u8, serr.message, "StorageFailed") != null);
}

// ---------------------------------------------------------------- error mapping & pre-RPC validation

test "nexus_dynamic_test: error mapping preserves fail, failCanceled, handlerError, outcome failure, and runtime operation name" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Dyn = nexus.DynamicServiceHandler("err-svc", struct {
        fn handle(ctx: *nexus.Context, input: converter.EncodedValue) anyerror!nexus.DynamicResult {
            const mode = try input.get([]const u8, ctx.allocator());
            if (std.mem.eql(u8, mode, "fail")) return ctx.fail(.{ .message = "nope", .type = "Rejected" });
            if (std.mem.eql(u8, mode, "cancel")) return ctx.failCanceled("stopped");
            if (std.mem.eql(u8, mode, "handler")) return ctx.handlerError(.{ .type = .unauthorized, .message = "denied" });
            if (std.mem.eql(u8, mode, "plain")) return error.Boom;
            if (std.mem.eql(u8, mode, "outcome")) {
                const f = try ctx.allocator().create(failure_mod.Failure);
                f.* = .{ .message = "downstream failed" };
                outcome.Slot.note(ctx.allocator(), error.UpdateFailed, f);
                return error.UpdateFailed;
            }
            return nexus.DynamicResult.syncValue(ctx, {});
        }
    }.handle);

    const reg = Dyn.registered;

    var c1 = makeContext(a, "err-svc", "op-fail");
    const op_fail = reg.find("op-fail").?.start(&c1, try converter.toPayload(a, @as([]const u8, "fail"))).operation_error;
    try testing.expectEqual(nexus.OperationError.State.failed, op_fail.state);
    try testing.expectEqualStrings("nope", op_fail.failure.message);
    try testing.expectEqualStrings("Rejected", op_fail.failure.type);

    var c2 = makeContext(a, "err-svc", "op-cancel");
    const op_cancel = reg.find("op-cancel").?.start(&c2, try converter.toPayload(a, @as([]const u8, "cancel"))).operation_error;
    try testing.expectEqual(nexus.OperationError.State.canceled, op_cancel.state);
    try testing.expectEqualStrings("stopped", op_cancel.failure.message);

    var c3 = makeContext(a, "err-svc", "op-handler");
    const herr = reg.find("op-handler").?.start(&c3, try converter.toPayload(a, @as([]const u8, "handler"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.unauthorized, herr.type);
    try testing.expectEqualStrings("denied", herr.message);
    try testing.expect(!herr.retryable());

    var c4 = makeContext(a, "err-svc", "op-runtime-name");
    const perr = reg.find("op-runtime-name").?.start(&c4, try converter.toPayload(a, @as([]const u8, "plain"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, perr.type);
    try testing.expect(perr.retryable());
    try testing.expectEqualStrings("nexus operation \"op-runtime-name\" of service \"err-svc\" failed: Boom", perr.message);

    var c5 = makeContext(a, "err-svc", "op-outcome");
    const oerr = reg.find("op-outcome").?.start(&c5, try converter.toPayload(a, @as([]const u8, "outcome"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, oerr.type);
    try testing.expect(!oerr.retryable());
    try testing.expectEqualStrings("nexus operation \"op-outcome\" of service \"err-svc\" failed: UpdateFailed: downstream failed", oerr.message);
    try testing.expectEqualStrings("downstream failed", oerr.cause.?.cause.?.message);
}

test "nexus_dynamic_test: pre-RPC validation rejects empty workflow_type, empty activity_type, missing timeout, and invalid cancel tokens" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Dyn = nexus.DynamicServiceHandler("val-svc", struct {
        fn handle(ctx: *nexus.Context, input: converter.EncodedValue) anyerror!nexus.DynamicResult {
            const mode = try input.get([]const u8, ctx.allocator());
            if (std.mem.eql(u8, mode, "empty-wf")) return .{ .workflow = .{ .workflow_type = "" } };
            if (std.mem.eql(u8, mode, "wf-noclient")) return nexus.DynamicResult.startWorkflowByName(ctx, "SomeWf", .{}, .{});
            if (std.mem.eql(u8, mode, "empty-act")) return .{ .activity = .{ .activity_type = "", .options = .{ .task_queue = "", .start_to_close_timeout = .fromSeconds(5) } } };
            if (std.mem.eql(u8, mode, "no-timeout")) return .{ .activity = .{ .activity_type = "SomeAct", .options = .{ .task_queue = "" } } };
            if (std.mem.eql(u8, mode, "act-noclient")) return nexus.DynamicResult.startActivityByName(ctx, "SomeAct", .{ .task_queue = "", .start_to_close_timeout = .fromSeconds(5) }, .{});
            return nexus.DynamicResult.syncValue(ctx, {});
        }
    }.handle);

    const reg = Dyn.registered;
    const op = reg.find("validate-op").?;

    var c1 = makeContext(a, "val-svc", "empty-wf-op");
    const e1 = op.start(&c1, try converter.toPayload(a, @as([]const u8, "empty-wf"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.bad_request, e1.type);
    try testing.expect(!e1.retryable());
    try testing.expect(std.mem.find(u8, e1.message, "empty-wf-op") != null);
    try testing.expect(std.mem.find(u8, e1.message, "workflow_type") != null);

    var c2 = makeContext(a, "val-svc", "empty-act-op");
    const e2 = op.start(&c2, try converter.toPayload(a, @as([]const u8, "empty-act"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.bad_request, e2.type);
    try testing.expect(!e2.retryable());
    try testing.expect(std.mem.find(u8, e2.message, "empty-act-op") != null);
    try testing.expect(std.mem.find(u8, e2.message, "activity_type") != null);

    var c3 = makeContext(a, "val-svc", "no-timeout-op");
    const e3 = op.start(&c3, try converter.toPayload(a, @as([]const u8, "no-timeout"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.bad_request, e3.type);
    try testing.expect(!e3.retryable());
    try testing.expect(std.mem.find(u8, e3.message, "no-timeout-op") != null);
    try testing.expect(std.mem.find(u8, e3.message, "options.start_to_close_timeout or options.schedule_to_close_timeout") != null);
    try testing.expect(std.mem.find(u8, e3.message, "ActivityStart") == null);

    var c4 = makeContext(a, "val-svc", "wf-noclient-op");
    const e4 = op.start(&c4, try converter.toPayload(a, @as([]const u8, "wf-noclient"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, e4.type);
    try testing.expect(!e4.retryable());

    var c5 = makeContext(a, "val-svc", "act-noclient-op");
    const e5 = op.start(&c5, try converter.toPayload(a, @as([]const u8, "act-noclient"))).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, e5.type);
    try testing.expect(!e5.retryable());

    // Token-typed cancel routing (t=1 -> workflow, t=2 -> activity) and invalid token rejection.
    var cancel_ctx = makeContext(a, "val-svc", "cancel-op");
    const wf_cancel_err = op.cancel(&cancel_ctx, try encodeBase64(a, "{\"t\":1,\"ns\":\"default\",\"wid\":\"wf-1\"}")).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, wf_cancel_err.type);
    try testing.expect(!wf_cancel_err.retryable());
    try testing.expect(std.mem.find(u8, wf_cancel_err.message, "canceling its workflow needs a client") != null);
    try testing.expect(std.mem.find(u8, wf_cancel_err.message, "cancel-op") != null);

    const act_cancel_err = op.cancel(&cancel_ctx, try encodeBase64(a, "{\"t\":2,\"ns\":\"default\",\"aid\":\"act-1\",\"rid\":\"run-1\"}")).handler_error;
    try testing.expectEqual(nexus.HandlerErrorType.internal, act_cancel_err.type);
    try testing.expect(!act_cancel_err.retryable());
    try testing.expect(std.mem.find(u8, act_cancel_err.message, "canceling its activity needs a client") != null);
    try testing.expect(std.mem.find(u8, act_cancel_err.message, "cancel-op") != null);

    const BadToken = struct { token: []const u8, expected: []const u8 };
    for ([_]BadToken{
        .{ .token = "", .expected = "the token is empty" },
        .{ .token = "not!base64", .expected = "it is not base64url" },
        .{ .token = try encodeBase64(a, "[1,2]"), .expected = "it is not a JSON object" },
        .{ .token = try encodeBase64(a, "{\"t\":99,\"ns\":\"default\"}"), .expected = "unknown type 99" },
        .{ .token = try encodeBase64(a, "{\"t\":1,\"ns\":\"default\",\"wid\":\"w\",\"v\":2}"), .expected = "its version is 2" },
        .{ .token = try encodeBase64(a, "{\"t\":1,\"ns\":\"default\"}"), .expected = "it names no workflow ID" },
        .{ .token = try encodeBase64(a, "{\"t\":2,\"ns\":\"default\"}"), .expected = "it names no activity ID" },
    }) |case| {
        const cerr = op.cancel(&cancel_ctx, case.token).handler_error;
        try testing.expectEqual(nexus.HandlerErrorType.bad_request, cerr.type);
        try testing.expect(!cerr.retryable());
        try testing.expect(std.mem.find(u8, cerr.message, "cancel-op") != null);
        try testing.expect(std.mem.find(u8, cerr.message, case.expected) != null);
    }
}

// ---------------------------------------------------------------- Worker, WorkflowEnvironment, workflow/activity start & cancel

test "nexus_dynamic_test: Worker registration, isolation, WorkflowEnvironment registration, and dynamic workflow/activity start and cancel" {
    var env_opts: testing_mod.WorkflowEnvironment.Options = .{};
    env_opts.dev_server.extra_args = &(testing_mod.DevServer.standalone_activity_args ++ testing_mod.DevServer.activity_callback_args);
    const env = try testing_mod.WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, env_opts);
    defer env.deinit();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const Echo = nexus.OperationDef("echo", []const u8, []const u8);
    const StaticOnlySvc = nexus.ServiceDef("static-only", .{Echo});
    const MixedSvc = nexus.ServiceDef("mixed-worker-svc", .{Echo});

    const StaticOnlyHandler = nexus.ServiceHandler(StaticOnlySvc, .{
        nexus.OperationHandler(Echo, struct {
            fn f(_: *nexus.Context, s: []const u8) []const u8 {
                return s;
            }
        }.f),
    });

    const Router = struct {
        task_queue: []const u8,
        fn echo(_: *@This(), ctx: *nexus.Context, s: []const u8) Allocator.Error![]const u8 {
            return ctx.allocator().print("static:{s}", .{s});
        }
        fn dynamic(r: *@This(), ctx: *nexus.Context, input: converter.EncodedValue) anyerror!nexus.DynamicResult {
            const op = ctx.info().operation;
            if (std.mem.eql(u8, op, "start-wf")) {
                const arg = try input.get([]const u8, ctx.allocator());
                return nexus.DynamicResult.startWorkflow(ctx, TestWorkflow.Def, .{ .task_queue = r.task_queue }, .{arg});
            }
            if (std.mem.eql(u8, op, "start-act")) {
                const arg = try input.get([]const u8, ctx.allocator());
                return nexus.DynamicResult.startActivity(ctx, TestActivity.Def, .{
                    .task_queue = r.task_queue,
                    .start_to_close_timeout = .fromSeconds(30),
                }, .{arg});
            }
            return nexus.DynamicResult.syncValue(ctx, op);
        }
    };
    const MixedHandler = nexus.ServiceHandler(MixedSvc, .{
        nexus.OperationHandler(Echo, Router.echo),
        nexus.DynamicOperationHandler(Router.dynamic),
    });
    const DynOnlyHandler = nexus.DynamicServiceHandler("dyn-only-svc", Router.dynamic);
    const DynStateless = nexus.DynamicServiceHandler("dyn-stateless-svc", struct {
        fn f(ctx: *nexus.Context, _: converter.EncodedValue) Allocator.Error!nexus.DynamicResult {
            return nexus.DynamicResult.syncValue(ctx, ctx.info().operation);
        }
    }.f);

    var router: Router = .{ .task_queue = env.task_queue };

    // Register via WorkflowEnvironment and Worker directly.
    try env.registerNexusService(StaticOnlyHandler);
    try env.registerNexusServiceWith(MixedHandler, &router);
    try env.registerNexusServiceWith(DynOnlyHandler, &router);
    try env.registerNexusService(DynStateless);
    try testing.expectError(error.AlreadyRegistered, env.registerNexusService(DynStateless));
    try testing.expectError(error.AlreadyRegistered, env.worker.registerNexusService(DynStateless));
    try testing.expectError(error.AlreadyRegistered, env.worker.registerNexusServiceWith(DynOnlyHandler, &router));

    // Dynamic fallback never leaks across services.
    try testing.expectError(error.ServiceNotFound, env.worker.nexusOperation("unknown-service", "anything"));
    try testing.expectError(error.OperationNotFound, env.worker.nexusOperation("static-only", "not-echo"));

    // Static precedence on mixed service.
    var sctx = makeContext(a, "mixed-worker-svc", "echo");
    const static_bound = try env.worker.nexusOperation("mixed-worker-svc", "echo");
    try testing.expectEqual(nexus.Operation.Kind.sync, static_bound.operation.kind);
    try testing.expectEqualStrings("\"static:ok\"", static_bound.start(&sctx, try converter.toPayload(a, @as([]const u8, "ok"))).succeeded.result.data);

    // Dynamic workflow start via DynamicServiceHandler with pre-encoded args, cached request ID, callback headers, and links.
    const caller_link: nexus.Link = .{ .variant = .{ .workflow_event = .{
        .namespace = "default",
        .workflow_id = "dyn-caller-wf",
        .run_id = "8b2f1c5e-6a3d-4f7e-9c1b-2d4e6f8a0b1c",
        .reference = .{ .event_ref = .{ .event_id = 3, .event_type = .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED } },
    } } };
    var wf_ctx: nexus.Context = .{
        .arena = a,
        .io_ = testing.io,
        .client_ = &env.client,
        .info_ = .{
            .service = "dyn-only-svc",
            .operation = "start-wf",
            .callback_url = "temporal://system",
            .callback_headers = &.{.{ .name = "caller-hdr", .value = "v1" }},
            .links = &.{caller_link},
            .namespace = "default",
            .task_queue = env.task_queue,
        },
    };
    const wf_bound = try env.worker.nexusOperation("dyn-only-svc", "start-wf");
    try testing.expectEqual(nexus.Operation.Kind.dynamic, wf_bound.operation.kind);
    const wf_started = wf_bound.start(&wf_ctx, try converter.toPayload(a, @as([]const u8, "dyn-payload"))).started;
    try testing.expectEqual(@as(usize, 1), wf_started.links.len);
    const started_wf_id = wf_started.links[0].variant.?.workflow_event.workflow_id;
    try testing.expect(started_wf_id.len > 0);

    // Verify workflow received pre-encoded arg, callback, callback headers, links, and cached request ID.
    const wf_desc = try env.client.describeWorkflow(a, started_wf_id, "");
    var saw_cached_request_id = false;
    if (wf_desc.raw.workflow_extended_info) |ext| for (ext.request_id_infos.items) |entry| {
        if (std.mem.eql(u8, entry.key, started_wf_id)) saw_cached_request_id = true;
    };
    try testing.expect(saw_cached_request_id);
    const wf_cb = wf_desc.raw.callbacks.items[0].callback.?.variant.?.nexus;
    var saw_caller_hdr = false;
    var saw_tok_hdr = false;
    for (wf_cb.header.items) |h| {
        if (std.ascii.eqlIgnoreCase(h.key, "caller-hdr") and std.mem.eql(u8, h.value, "v1")) saw_caller_hdr = true;
        if (std.ascii.eqlIgnoreCase(h.key, "nexus-operation-token") and std.mem.eql(u8, h.value, wf_started.token)) saw_tok_hdr = true;
    }
    try testing.expect(saw_caller_hdr and saw_tok_hdr);

    const wf_hist = try env.client.fetchHistory(a, started_wf_id, "");
    const wf_attrs = wf_hist.events.items[0].attributes.?.workflow_execution_started_event_attributes;
    try testing.expectEqualStrings("\"dyn-payload\"", wf_attrs.input.?.payloads.items[0].data);
    try testing.expectEqual(@as(usize, 1), wf_attrs.completion_callbacks.items.len);
    try testing.expectEqualStrings("temporal://system", wf_attrs.completion_callbacks.items[0].variant.?.nexus.url);
    try testing.expectEqual(@as(usize, 1), wf_attrs.completion_callbacks.items[0].links.items.len);
    try testing.expectEqualStrings("dyn-caller-wf", wf_attrs.completion_callbacks.items[0].links.items[0].variant.?.workflow_event.workflow_id);

    // Cancel dynamic workflow via t=1 token routing.
    var wf_cancel_ctx = makeContext(a, "dyn-only-svc", "start-wf");
    wf_cancel_ctx.client_ = &env.client;
    try testing.expectEqual(nexus.CancelResult.requested, wf_bound.cancel(&wf_cancel_ctx, wf_started.token));

    const wf_hist_after = try env.client.fetchHistory(a, started_wf_id, "");
    var wf_canceled = false;
    for (wf_hist_after.events.items) |ev| {
        if (ev.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) wf_canceled = true;
    }
    try testing.expect(wf_canceled);

    // Dynamic standalone activity start & cancel via t=2 token routing.
    var act_ctx: nexus.Context = .{
        .arena = a,
        .io_ = testing.io,
        .client_ = &env.client,
        .info_ = .{
            .service = "dyn-only-svc",
            .operation = "start-act",
            .request_id = "dyn-act-req-1",
            .callback_url = "temporal://system",
            .links = &.{caller_link},
            .namespace = "default",
            .task_queue = env.task_queue,
        },
    };
    const act_bound = try env.worker.nexusOperation("dyn-only-svc", "start-act");
    const act_started = act_bound.start(&act_ctx, try converter.toPayload(a, @as([]const u8, "loud"))).started;
    try testing.expect(act_started.token.len > 0);
    try testing.expectEqual(@as(usize, 1), act_started.links.len);

    var act_cancel_ctx = makeContext(a, "dyn-only-svc", "start-act");
    act_cancel_ctx.client_ = &env.client;
    try testing.expectEqual(nexus.CancelResult.requested, act_bound.cancel(&act_cancel_ctx, act_started.token));
}
