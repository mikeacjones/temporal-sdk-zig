//! README.md examples. The code between `// example: <id>` and `// end-example` is copied into
//! README.md by `zig build readme`; edit it here, never in README.md.

const std = @import("std");
const temporal = @import("temporal");

const testing = std.testing;
const workflow = temporal.workflow;

fn greeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hello, {s}!", .{name});
}
const Greeting = workflow.Def("greeting", greeting);

// example: nexus-service
const nexus = temporal.nexus;

// The contract: names and types only, shared by the handling worker and its callers.
pub const Echo = nexus.OperationDef("echo", []const u8, []const u8);
pub const Greet = nexus.OperationDef("greet", []const u8, []const u8);
pub const GreetingService = nexus.ServiceDef("greeting-service", .{ Echo, Greet });

// A synchronous operation returns its output.
fn echo(ctx: *nexus.Context, message: []const u8) ![]const u8 {
    if (message.len == 0) return ctx.handlerError(.{ .type = .bad_request, .message = "the message is empty" });
    return message;
}

// A workflow-run operation returns the workflow to start, and completes with its result.
fn greet(ctx: *nexus.Context, name: []const u8) !nexus.WorkflowStart(Greeting) {
    const id = try ctx.allocator().print("greet-{s}", .{ctx.info().request_id});
    return .{ .options = .{ .id = id }, .args = .{name} };
}

pub const GreetingHandler = nexus.ServiceHandler(GreetingService, .{
    nexus.OperationHandler(Echo, echo),
    nexus.OperationHandler(Greet, greet),
});

fn registerGreetingService(w: *temporal.worker.Worker) !void {
    try w.registerWorkflow(Greeting);
    try w.registerNexusService(GreetingHandler);
}
// end-example

fn order(ctx: *workflow.Context) !void {
    _ = ctx;
}
const Order = workflow.Def("order", order);

// example: nexus-activity-operation
fn composeGreeting(ctx: *temporal.activity.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hello, {s}!", .{name});
}
pub const ComposeGreeting = temporal.activity.Def("compose_greeting", composeGreeting);

pub const Compose = nexus.OperationDef("compose", []const u8, []const u8);
pub const ComposeService = nexus.ServiceDef("compose-service", .{Compose});

// An activity-run operation returns the standalone activity to start, and completes with
// its result. The empty ID and task queue use the request ID and the worker's task queue.
fn compose(_: *nexus.Context, name: []const u8) !nexus.ActivityStart(ComposeGreeting) {
    return .{ .options = .{ .task_queue = "", .start_to_close_timeout = .fromSeconds(10) }, .args = .{name} };
}

pub const ComposeHandler = nexus.ServiceHandler(ComposeService, .{nexus.OperationHandler(Compose, compose)});

fn registerComposeService(w: *temporal.worker.Worker) !void {
    try w.registerActivity(ComposeGreeting);
    try w.registerNexusService(ComposeHandler);
}
// end-example

// example: nexus-signal
pub const ApproveInput = struct { order_id: []const u8, user_id: []const u8 };
pub const NoteInput = struct { order_id: []const u8, note: []const u8 };
pub const Approve = nexus.OperationDef("approve", ApproveInput, void);
pub const AttachNote = nexus.OperationDef("attach-note", NoteInput, void);
pub const ApprovalService = nexus.ServiceDef("approval-service", .{ Approve, AttachNote });

const ApproveSignal = workflow.SignalDef("approve", fn ([]const u8) void);
const NoteSignal = workflow.SignalDef("attach_note", fn ([]const u8) void);

// Signals the order's workflow once, even when the request is retried.
fn approve(ctx: *nexus.Context, input: ApproveInput) !void {
    try ctx.signalWorkflow(ApproveSignal, input.order_id, "", .{input.user_id});
}

// Signals the order's workflow, starting it first if it isn't running. The ID is required.
fn attachNote(ctx: *nexus.Context, input: NoteInput) !void {
    _ = try ctx.signalWithStartWorkflow(Order, .{ .id = input.order_id }, .{}, NoteSignal, .{input.note});
}

pub const ApprovalHandler = nexus.ServiceHandler(ApprovalService, .{
    nexus.OperationHandler(Approve, approve),
    nexus.OperationHandler(AttachNote, attachNote),
});
// end-example

// example: nexus-caller
fn greetThroughNexus(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const future = ctx.executeNexusOperation(GreetingService, Greet, .{
        .endpoint = "greeting-endpoint",
        .schedule_to_close_timeout = .fromSeconds(60),
    }, name);
    // The token of the started workflow-run operation; null if the result came with the start.
    if (try future.started()) |token| ctx.logger().info("greeting started", .{ .token = token });
    return future.get();
}
pub const GreetThroughNexus = workflow.Def("greet_through_nexus", greetThroughNexus);
// end-example

// example: nexus-serve
/// A worker that serves `GreetingService` on task queue "greetings" until SIGINT or SIGTERM.
fn serveGreetings(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !void {
    var w = try temporal.worker.Worker.init(gpa, io, client, "greetings", .{
        .max_concurrent_nexus_task_executions = 20,
    });
    defer w.deinit();
    try registerGreetingService(&w);
    try w.runUntilSignal();
}
// end-example

// example: nexus-test
test "a workflow greets through the Nexus endpoint" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(GreetThroughNexus);
    try env.registerWorkflow(Greeting);
    try env.registerNexusService(GreetingHandler);
    // Routes to the environment's namespace and task queue, where its worker serves the service.
    try env.createNexusEndpoint("greeting-endpoint", .{});

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const result = try env.executeWorkflow(GreetThroughNexus, .{"Ziggy"}, arena.allocator(), null);
    try testing.expectEqualStrings("Hello, Ziggy!", result);
}
// end-example

test "nexus: a caller workflow is checked against the service contract" {
    try testing.expectEqualStrings("greet_through_nexus", GreetThroughNexus.workflow_name);
    try testing.expect(GreetThroughNexus.Result == Greet.Output);
}

test "nexus: a synchronous operation runs from the handler's dispatch table, and fails as the handler says" {
    _ = &serveGreetings;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    try testing.expectEqualStrings("greeting-service", GreetingHandler.service_name);
    try testing.expect(GreetingService.hasOperation(Greet));
    const op = GreetingHandler.registered.find("echo").?;
    try testing.expectEqual(nexus.Operation.Kind.workflow_run, GreetingHandler.registered.find("greet").?.operation.kind);

    var ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "greeting-service", .operation = "echo" } };
    const echoed = op.start(&ctx, try temporal.converter.toPayload(a, @as([]const u8, "hi")));
    try testing.expectEqualStrings("hi", try temporal.converter.fromPayload([]const u8, a, echoed.succeeded.result));

    var failing: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "greeting-service", .operation = "echo" } };
    const failed = op.start(&failing, try temporal.converter.toPayload(a, @as([]const u8, "")));
    try testing.expectEqual(nexus.HandlerErrorType.bad_request, failed.handler_error.type);
    try testing.expect(!failed.handler_error.retryable());
}

// example: nexus-standalone
/// Greets Ziggy through "greeting-endpoint" from a program, without a workflow.
fn greetStandalone(client: *temporal.client.Client, arena: std.mem.Allocator) ![]const u8 {
    var started = try client.executeNexusOperation(GreetingService, Greet, .{
        .id = "greet-ziggy",
        .endpoint = "greeting-endpoint",
        .schedule_to_close_timeout = .fromSeconds(60),
        .summary = "greet Ziggy",
    }, "Ziggy");
    defer started.deinit();

    // Any process can follow the operation by its ID.
    var handle = try client.getNexusOperationHandle([]const u8, "greet-ziggy", "");
    defer handle.deinit();
    const result = try handle.get(arena);
    const description = try handle.describe(arena);
    std.log.info("{s} through {s}: {s}", .{ description.operation, description.endpoint, description.status.name() });

    var it = try client.listNexusOperations("Endpoint = 'greeting-endpoint'", .{});
    defer it.deinit();
    while (try it.next(arena)) |op| std.log.info("{s}: {s}", .{ op.operation_id, op.status.name() });
    std.log.info("{d} operations", .{try client.countNexusOperations("Endpoint = 'greeting-endpoint'")});
    return result;
}
// end-example

test "nexus: a program greets through the Nexus endpoint without a workflow" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var failure: ?temporal.client.RpcFailure = null;
    _ = env.client.callService(.workflow, "CountNexusOperationExecutions", a, .{ .namespace = env.client.namespace }, &failure) catch |err| {
        std.log.warn("skipping: the dev server doesn't offer standalone Nexus operations (CountNexusOperationExecutions returned {t})", .{err});
        return error.SkipZigTest;
    };
    try env.registerWorkflow(Greeting);
    try env.registerNexusService(GreetingHandler);
    try env.createNexusEndpoint("greeting-endpoint", .{});
    // Starts the environment's worker, which serves the endpoint.
    _ = try env.executeWorkflow(Greeting, .{"worker"}, a, null);
    try testing.expectEqualStrings("Hello, Ziggy!", try greetStandalone(&env.client, a));
}

test "nexus: an activity-run operation and signaling operations are bound by their handlers' return types" {
    _ = &registerComposeService;
    try testing.expectEqual(nexus.Operation.Kind.activity_run, ComposeHandler.registered.find("compose").?.operation.kind);
    try testing.expectEqual(nexus.Operation.Kind.sync, ApprovalHandler.registered.find("approve").?.operation.kind);

    // Without a worker's client, a signal fails the request.
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "approval-service", .operation = "approve" } };
    const input = try temporal.converter.toPayload(a, ApproveInput{ .order_id = "order-1", .user_id = "ziggy" });
    testing.log_level = .err;
    defer testing.log_level = .warn;
    const refused = ApprovalHandler.registered.find("approve").?.start(&ctx, input);
    try testing.expectEqualStrings("NoClient", refused.handler_error.cause.?.type);
}

// example: nexus-dynamic-operation
// A dynamic handler decides per request whether to complete synchronously, start a workflow,
// or start a standalone activity.
fn handleDynamic(ctx: *nexus.Context, input: temporal.converter.EncodedValue) !nexus.DynamicResult {
    const op = ctx.info().operation;
    if (std.mem.eql(u8, op, "raw")) {
        const payload = input.payload orelse return nexus.DynamicResult.syncValue(ctx, {});
        return .{ .sync = payload };
    }
    const name = if (input.hasValue()) try input.get([]const u8, ctx.allocator()) else "world";
    if (std.mem.eql(u8, op, "greet-later")) {
        return nexus.DynamicResult.startWorkflow(ctx, Greeting, .{}, .{name});
    }
    if (std.mem.eql(u8, op, "greet-by-name")) {
        return nexus.DynamicResult.startWorkflowByName(ctx, "greeting", .{}, .{name});
    }
    if (std.mem.eql(u8, op, "compose-later")) {
        return nexus.DynamicResult.startActivity(ctx, ComposeGreeting, .{
            .task_queue = "",
            .start_to_close_timeout = .fromSeconds(10),
        }, .{name});
    }
    if (std.mem.eql(u8, op, "compose-by-name")) {
        return nexus.DynamicResult.startActivityByName(ctx, "compose_greeting", .{
            .task_queue = "",
            .start_to_close_timeout = .fromSeconds(10),
        }, .{name});
    }
    return nexus.DynamicResult.syncValue(ctx, try ctx.allocator().print("{s}: {s}", .{ op, name }));
}

// Static operations on GreetingService take precedence; any other operation falls back to handleDynamic.
pub const GreetingWithFallbackHandler = nexus.ServiceHandler(GreetingService, .{
    nexus.OperationHandler(Echo, echo),
    nexus.OperationHandler(Greet, greet),
    nexus.DynamicOperationHandler(handleDynamic),
});

// A dynamic-only service needs no ServiceDef and handles every operation name.
pub const DynamicRoutingHandler = nexus.DynamicServiceHandler("dynamic-routing", handleDynamic);

fn registerDynamicNexusServices(w: *temporal.worker.Worker) !void {
    try w.registerWorkflow(Greeting);
    try w.registerActivity(ComposeGreeting);
    try w.registerNexusService(GreetingWithFallbackHandler);
    try w.registerNexusService(DynamicRoutingHandler);
}
// end-example

test "nexus: dynamic fallback and dynamic-only service dispatch static and dynamic operations" {
    _ = &registerDynamicNexusServices;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Static operations take precedence over the dynamic fallback.
    try testing.expectEqual(nexus.Operation.Kind.sync, GreetingWithFallbackHandler.registered.find("echo").?.operation.kind);
    try testing.expectEqual(nexus.Operation.Kind.workflow_run, GreetingWithFallbackHandler.registered.find("greet").?.operation.kind);
    var echo_ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "greeting-service", .operation = "echo" } };
    const echoed = GreetingWithFallbackHandler.registered.find("echo").?.start(&echo_ctx, try temporal.converter.toPayload(a, @as([]const u8, "hi")));
    try testing.expectEqualStrings("hi", try temporal.converter.fromPayload([]const u8, a, echoed.succeeded.result));

    // Unknown operations on GreetingWithFallbackHandler fall back to handleDynamic.
    const fallback = GreetingWithFallbackHandler.registered.find("ping").?;
    try testing.expectEqual(nexus.Operation.Kind.dynamic, fallback.operation.kind);
    var ping_ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "greeting-service", .operation = "ping" } };
    const pinged = fallback.start(&ping_ctx, try temporal.converter.toPayload(a, @as([]const u8, "Ziggy")));
    try testing.expectEqualStrings("ping: Ziggy", try temporal.converter.fromPayload([]const u8, a, pinged.succeeded.result));

    // Absent input is distinguished via input.hasValue().
    var empty_ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "greeting-service", .operation = "ping" } };
    const defaulted = fallback.start(&empty_ctx, null);
    try testing.expectEqualStrings("ping: world", try temporal.converter.fromPayload([]const u8, a, defaulted.succeeded.result));

    // Raw payload passthrough preserves wire-decoded payload bytes and encoding.
    const raw_in = try temporal.converter.payloadWithEncoding(a, "binary/plain", "raw-bytes");
    var raw_ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "greeting-service", .operation = "raw" } };
    const raw_out = GreetingWithFallbackHandler.registered.find("raw").?.start(&raw_ctx, raw_in).succeeded.result;
    try testing.expectEqualStrings("binary/plain", temporal.converter.encodingOf(raw_out).?);
    try testing.expectEqualStrings("raw-bytes", raw_out.data);

    var raw_empty_ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "greeting-service", .operation = "raw" } };
    const raw_empty = GreetingWithFallbackHandler.registered.find("raw").?.start(&raw_empty_ctx, null).succeeded.result;
    try testing.expectEqualStrings("binary/null", temporal.converter.encodingOf(raw_empty).?);

    // DynamicRoutingHandler has no static operations and handles every operation dynamically.
    try testing.expectEqualStrings("dynamic-routing", DynamicRoutingHandler.service_name);
    try testing.expectEqual(@as(usize, 0), DynamicRoutingHandler.operations.len);
    const dyn_op = DynamicRoutingHandler.registered.find("hello").?;
    try testing.expectEqual(nexus.Operation.Kind.dynamic, dyn_op.operation.kind);
    var dyn_ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "dynamic-routing", .operation = "hello" } };
    const dyn_res = dyn_op.start(&dyn_ctx, try temporal.converter.toPayload(a, @as([]const u8, "Ziggy")));
    try testing.expectEqualStrings("hello: Ziggy", try temporal.converter.fromPayload([]const u8, a, dyn_res.succeeded.result));

    // Workflow-backed and activity-backed branches build DynamicResult and fail cleanly without a client.
    for ([_][]const u8{ "greet-later", "greet-by-name", "compose-later", "compose-by-name" }) |op_name| {
        var ctx: nexus.Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "dynamic-routing", .operation = op_name } };
        const res = DynamicRoutingHandler.registered.find(op_name).?.start(&ctx, try temporal.converter.toPayload(a, @as([]const u8, "Ziggy")));
        try testing.expectEqual(nexus.HandlerErrorType.internal, res.handler_error.type);
        try testing.expect(!res.handler_error.retryable());
    }
}

test "nexus: dynamic workflow-backed and activity-backed operations run through WorkflowEnvironment" {
    const DynamicCaller = struct {
        const Results = struct {
            static_echo: []const u8,
            fallback_sync: []const u8,
            wf_typed: []const u8,
            wf_by_name: []const u8,
            act_typed: []const u8,
            act_by_name: []const u8,
        };

        fn run(ctx: *workflow.Context, name: []const u8) !Results {
            const opts: workflow.NexusOperationOptions = .{
                .endpoint = "dynamic-endpoint",
                .schedule_to_close_timeout = .fromSeconds(60),
            };
            return .{
                .static_echo = try ctx.executeNexusOperationByName([]const u8, "greeting-service", "echo", opts, name).get(),
                .fallback_sync = try ctx.executeNexusOperationByName([]const u8, "greeting-service", "ping", opts, name).get(),
                .wf_typed = try ctx.executeNexusOperationByName([]const u8, "dynamic-routing", "greet-later", opts, name).get(),
                .wf_by_name = try ctx.executeNexusOperationByName([]const u8, "dynamic-routing", "greet-by-name", opts, name).get(),
                .act_typed = try ctx.executeNexusOperationByName([]const u8, "dynamic-routing", "compose-later", opts, name).get(),
                .act_by_name = try ctx.executeNexusOperationByName([]const u8, "dynamic-routing", "compose-by-name", opts, name).get(),
            };
        }

        const Def = workflow.Def("dynamic_nexus_caller", run);
    };

    var env_opts: temporal.testing.WorkflowEnvironment.Options = .{};
    env_opts.dev_server.extra_args = &(temporal.testing.DevServer.standalone_activity_args ++ temporal.testing.DevServer.activity_callback_args);
    const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, env_opts);
    defer env.deinit();

    try env.registerWorkflow(DynamicCaller.Def);
    try env.registerWorkflow(Greeting);
    try env.registerActivity(ComposeGreeting);
    try env.registerNexusService(GreetingWithFallbackHandler);
    try env.registerNexusService(DynamicRoutingHandler);
    try env.createNexusEndpoint("dynamic-endpoint", .{});

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const res = try env.executeWorkflow(DynamicCaller.Def, .{"Ziggy"}, arena.allocator(), null);
    try testing.expectEqualStrings("Ziggy", res.static_echo);
    try testing.expectEqualStrings("ping: Ziggy", res.fallback_sync);
    try testing.expectEqualStrings("Hello, Ziggy!", res.wf_typed);
    try testing.expectEqualStrings("Hello, Ziggy!", res.wf_by_name);
    try testing.expectEqualStrings("Hello, Ziggy!", res.act_typed);
    try testing.expectEqualStrings("Hello, Ziggy!", res.act_by_name);
}
