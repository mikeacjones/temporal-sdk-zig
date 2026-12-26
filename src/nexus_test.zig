//! Nexus end to end against a dev server: caller workflows call operations through an
//! endpoint, and a worker's Nexus task loop runs the handlers.

const std = @import("std");
const EphemeralServer = @import("bridge/EphemeralServer.zig");
const client_mod = @import("client.zig");
const converter = @import("converter.zig");
const failure_mod = @import("failure.zig");
const interceptor = @import("interceptor.zig");
const log = @import("log.zig");
const metrics_mod = @import("metrics.zig");
const nexus = @import("nexus.zig");
const proto = @import("proto.zig");
const testing_mod = @import("testing.zig");
const worker_mod = @import("worker.zig");
const workflow = @import("workflow.zig");
const Io = std.Io;
const testing = std.testing;
const EventType = proto.temporal.api.enums.v1.EventType;
const WorkflowEnvironment = testing_mod.WorkflowEnvironment;

// ---------------------------------------------------------------- handler side

const Echo = nexus.OperationDef("echo", []const u8, []const u8);
const Greet = nexus.OperationDef("greet", []const u8, []const u8);
const Hold = nexus.OperationDef("hold", []const u8, []const u8);
const Fail = nexus.OperationDef("fail", []const u8, []const u8);
const Flaky = nexus.OperationDef("flaky", []const u8, []const u8);
const Refuse = nexus.OperationDef("refuse", []const u8, []const u8);
const LongId = nexus.OperationDef("long-id", []const u8, []const u8);
const Block = nexus.OperationDef("block", []const u8, []const u8);
const Late = nexus.OperationDef("late", []const u8, []const u8);
const FailWithDetails = nexus.OperationDef("fail-with-details", []const u8, []const u8);
const Service = nexus.ServiceDef("zig-test-service", .{ Echo, Greet, Hold, Fail, Flaky, Refuse, LongId, Block, Late, FailWithDetails });

fn greetWorkflow(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hello, {s}", .{name});
}
const GreetWorkflow = workflow.Def("NexusTestGreet", greetWorkflow);

const Release = workflow.SignalDef("release", fn () void);

const Latch = struct {
    open: bool = false,
    fn set(l: *Latch) void {
        l.open = true;
    }
    fn isOpen(l: *Latch) bool {
        return l.open;
    }
};

/// Waits for `release`. Canceled first, it still waits for `release` and only then ends
/// canceled, so a test sees the operation outlive its cancellation.
fn holdWorkflow(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const latch = try ctx.allocator().create(Latch);
    latch.* = .{};
    try ctx.setSignalHandler(Release, latch, Latch.set);
    ctx.await(latch, Latch.isOpen) catch |err| switch (err) {
        error.Canceled => {
            try ctx.await(latch, Latch.isOpen);
            return error.Canceled;
        },
        else => return err,
    };
    return ctx.allocator().print("released {s}", .{name});
}
const HoldWorkflow = workflow.Def("NexusTestHold", holdWorkflow);

const no_reason = std.math.maxInt(u8);

/// The handlers' shared state: attempt counts, and what a blocking handler saw.
const Handlers = struct {
    io: Io,
    fail_calls: std.atomic.Value(u32) = .init(0),
    flaky_calls: std.atomic.Value(u32) = .init(0),
    refuse_calls: std.atomic.Value(u32) = .init(0),
    long_id_calls: std.atomic.Value(u32) = .init(0),
    /// Set when `block` starts, and when it is canceled with the reason in `reason`.
    entered: Io.Event = .unset,
    canceled: Io.Event = .unset,
    reason: std.atomic.Value(u8) = .init(no_reason),
    /// `late`'s attempts, and its first attempts that saw the worker's cancel and still
    /// returned, indexed by `lateMode`.
    late_calls: [2]std.atomic.Value(u32) = .{ .init(0), .init(0) },
    late_returned: [2]Io.Event = .{ .unset, .unset },

    /// Returns the input with what the handler knows about its request.
    fn echo(_: *Handlers, ctx: *nexus.Context, input: []const u8) ![]const u8 {
        ctx.logger().info("echo handled", .{});
        const i = ctx.info();
        const link_workflow = if (i.links.len > 0) i.links[0].variant.?.workflow_event.workflow_id else "none";
        return ctx.allocator().print("{s} op={s}/{s} ns={s} endpoint={s} queue={s} trace={s} request_id={} link={s} deadline={}", .{
            input,                i.service,     i.operation,                i.namespace, i.endpoint, i.task_queue, i.header("Trace-Id") orelse "none",
            i.request_id.len > 0, link_workflow, i.request_deadline != null,
        });
    }

    fn greet(ctx: *nexus.Context, name: []const u8) !nexus.WorkflowStart(GreetWorkflow) {
        return .{ .options = .{ .id = try ctx.allocator().print("greet-{s}", .{name}) }, .args = .{name} };
    }

    fn hold(_: *nexus.Context, id: []const u8) !nexus.WorkflowStart(HoldWorkflow) {
        return .{ .options = .{ .id = id }, .args = .{id} };
    }

    fn fail(h: *Handlers, ctx: *nexus.Context, input: []const u8) ![]const u8 {
        _ = h.fail_calls.fetchAdd(1, .monotonic);
        return ctx.fail(.{ .message = try ctx.allocator().print("out of stock: {s}", .{input}), .type = "OutOfStock" });
    }

    fn flaky(h: *Handlers, ctx: *nexus.Context, input: []const u8) ![]const u8 {
        const attempt = h.flaky_calls.fetchAdd(1, .monotonic) + 1;
        if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "not yet" });
        return ctx.allocator().print("{s} on attempt {d}", .{ input, attempt });
    }

    fn refuse(h: *Handlers, ctx: *nexus.Context, _: []const u8) ![]const u8 {
        _ = h.refuse_calls.fetchAdd(1, .monotonic);
        return ctx.handlerError(.{ .type = .internal, .message = "refused for good", .retry = .non_retryable });
    }

    /// Starts a workflow whose ID is longer than the server accepts.
    fn longId(h: *Handlers, ctx: *nexus.Context, name: []const u8) !nexus.WorkflowStart(GreetWorkflow) {
        _ = h.long_id_calls.fetchAdd(1, .monotonic);
        const id = try ctx.allocator().alloc(u8, 4000);
        @memset(id, 'x');
        return .{ .options = .{ .id = id }, .args = .{name} };
    }

    /// Blocks until canceled, and records why.
    fn block(h: *Handlers, ctx: *nexus.Context, _: []const u8) ![]const u8 {
        h.entered.set(h.io);
        ctx.io().sleep(.fromSeconds(3600), .awake) catch |err| {
            if (ctx.cancelReason()) |r| _ = h.reason.cmpxchgStrong(no_reason, @backingInt(r), .acq_rel, .acquire);
            h.canceled.set(h.io);
            return err;
        };
        return "woke";
    }

    /// Its first attempt waits for the worker's cancel (at the request's deadline) and then
    /// returns anyway: a result for "result", an operation failure for "error". Later
    /// attempts return at once.
    fn late(h: *Handlers, ctx: *nexus.Context, mode: []const u8) ![]const u8 {
        const m = lateMode(mode);
        const attempt = h.late_calls[m].fetchAdd(1, .monotonic) + 1;
        if (attempt > 1) return ctx.allocator().print("on time {s} on attempt {d}", .{ mode, attempt });
        ctx.io().sleep(.fromSeconds(3600), .awake) catch {
            // woken by cancellation
        };
        defer if (ctx.cancelReason() != null) h.late_returned[m].set(h.io);
        if (m == 1) return ctx.fail(.{ .message = "late failure", .type = "Late", .non_retryable = true });
        return "late result";
    }

    fn lateMode(mode: []const u8) usize {
        return @intFromBool(std.mem.eql(u8, mode, "error"));
    }

    /// Fails the operation with `input` as the failure's detail.
    fn failWithDetails(_: *Handlers, ctx: *nexus.Context, input: []const u8) ![]const u8 {
        const detail = try converter.toPayload(ctx.allocator(), input);
        return ctx.fail(.{ .message = "failed with details", .type = "Detailed", .details = &.{detail} });
    }

    fn cancelReason(h: *const Handlers) ?nexus.CancelReason {
        const r = h.reason.load(.acquire);
        return if (r == no_reason) null else @fromBackingInt(@intCast(r));
    }
};

const Handler = nexus.ServiceHandler(Service, .{
    nexus.OperationHandler(Echo, Handlers.echo),
    nexus.OperationHandler(Greet, Handlers.greet),
    nexus.OperationHandler(Hold, Handlers.hold),
    nexus.OperationHandler(Fail, Handlers.fail),
    nexus.OperationHandler(Flaky, Handlers.flaky),
    nexus.OperationHandler(Refuse, Handlers.refuse),
    nexus.OperationHandler(LongId, Handlers.longId),
    nexus.OperationHandler(Block, Handlers.block),
    nexus.OperationHandler(Late, Handlers.late),
    nexus.OperationHandler(FailWithDetails, Handlers.failWithDetails),
});

// ---------------------------------------------------------------- caller side

/// The failure's cause chain: each failure's message and kind, outermost first.
fn describe(ctx: *workflow.Context, f: ?*const failure_mod.Failure) ![]const u8 {
    var out: Io.Writer.Allocating = .init(ctx.allocator());
    const w = &out.writer;
    var it = f;
    while (it) |cur| : (it = cur.cause) {
        if (cur != f.?) w.writeAll(" <- ") catch return error.OutOfMemory;
        w.print("{s} [", .{cur.message}) catch return error.OutOfMemory;
        if (cur.failure_info) |info| switch (info) {
            .application_failure_info => |a| w.print("application {s}", .{a.type}) catch return error.OutOfMemory,
            .nexus_handler_failure_info => |h| w.print("handler {s}", .{h.type}) catch return error.OutOfMemory,
            else => |tag| w.print("{t}", .{tag}) catch return error.OutOfMemory,
        };
        w.writeAll("]") catch return error.OutOfMemory;
    }
    return out.written();
}

const call_options: workflow.NexusOperationOptions = .{
    .endpoint = "",
    .schedule_to_close_timeout = .fromSeconds(60),
    .headers = &.{.{ .name = "trace-id", .value = "abc" }},
};

/// Calls `operation` by name with `input`, and returns its output or "failed: " and the
/// failure's cause chain.
fn callByName(ctx: *workflow.Context, endpoint: []const u8, operation: []const u8, input: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    const f = ctx.executeNexusOperationByName([]const u8, Service.service_name, operation, options, input);
    return f.get() catch |err| switch (err) {
        error.NexusOperationFailed => ctx.allocator().print("failed: {s}", .{try describe(ctx, f.failure())}),
        else => err,
    };
}
const CallByName = workflow.Def("NexusTestCallByName", callByName);

/// Calls `operation` of `service` by name, as `callByName` does.
fn callService(ctx: *workflow.Context, endpoint: []const u8, service: []const u8, operation: []const u8, input: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    const f = ctx.executeNexusOperationByName([]const u8, service, operation, options, input);
    return f.get() catch |err| switch (err) {
        error.NexusOperationFailed => ctx.allocator().print("failed: {s}", .{try describe(ctx, f.failure())}),
        else => err,
    };
}
const CallService = workflow.Def("NexusTestCallService", callService);

/// Calls `Echo` through its contract.
fn callEcho(ctx: *workflow.Context, endpoint: []const u8, input: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    return ctx.executeNexusOperation(Service, Echo, options, input).get();
}
const CallEcho = workflow.Def("NexusTestCallEcho", callEcho);

/// Calls `Greet`, and returns its result and whether it started with a token.
fn callGreet(ctx: *workflow.Context, endpoint: []const u8, name: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    const f = ctx.executeNexusOperation(Service, Greet, options, name);
    const token = (try f.started()) orelse return error.StartedWithoutToken;
    return ctx.allocator().print("{s} (token of {d} bytes)", .{ try f.get(), token.len });
}
const CallGreet = workflow.Def("NexusTestCallGreet", callGreet);

/// Starts `Hold` as workflow `hold_id`, cancels it once started with `cancellation`, and
/// returns how the operation ended.
fn cancelHold(ctx: *workflow.Context, endpoint: []const u8, hold_id: []const u8, cancellation: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    options.cancellation_type = std.meta.stringToEnum(workflow.NexusOperationCancellationType, cancellation) orelse return error.UnknownCancellationType;
    const f = ctx.executeNexusOperation(Service, Hold, options, hold_id);
    _ = try f.started();
    f.cancel();
    const result = f.get() catch |err| switch (err) {
        error.NexusOperationFailed => return ctx.allocator().print("failed: {s}", .{try describe(ctx, f.failure())}),
        else => return err,
    };
    return ctx.allocator().print("completed: {s}", .{result});
}
const CancelHold = workflow.Def("NexusTestCancelHold", cancelHold);

/// Starts `Hold` as workflow `hold_id`, abandons it once started, and returns how the
/// operation resolved.
fn abandonHold(ctx: *workflow.Context, endpoint: []const u8, hold_id: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    options.cancellation_type = .abandon;
    const f = ctx.executeNexusOperation(Service, Hold, options, hold_id);
    _ = try f.started();
    f.cancel();
    const outcome = if (f.get()) |r| r else |err| switch (err) {
        error.NexusOperationFailed => try describe(ctx, f.failure()),
        else => return err,
    };
    return ctx.allocator().print("abandoned: {s}", .{outcome});
}
const AbandonHold = workflow.Def("NexusTestAbandonHold", abandonHold);

// ---------------------------------------------------------------- setup

/// An environment whose worker runs the callers, the handler workflows and `Handler`,
/// and an endpoint routed to it.
const Setup = struct {
    env: *WorkflowEnvironment,
    endpoint: []const u8,
    arena: std.heap.ArenaAllocator,

    fn start(handlers: *Handlers, options: WorkflowEnvironment.Options) !Setup {
        const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, options);
        errdefer env.deinit();
        inline for (.{ CallByName, CallService, CallEcho, CallGreet, CancelHold, AbandonHold, GreetWorkflow, HoldWorkflow }) |W| try env.registerWorkflow(W);
        try env.registerNexusServiceWith(Handler, handlers);
        var s: Setup = .{ .env = env, .endpoint = undefined, .arena = .init(testing.allocator) };
        errdefer s.arena.deinit();
        s.endpoint = try uniqueName(s.arena.allocator(), "zig-endpoint");
        try env.createNexusEndpoint(s.endpoint, .{});
        return s;
    }

    fn deinit(s: *Setup) void {
        s.env.deinit();
        s.arena.deinit();
    }

    /// Runs `Caller` with `args` to its result, which `getResult` replays.
    fn run(s: *Setup, comptime Caller: type, args: Caller.Args) !Caller.Result {
        var r = try s.env.startWorkflow(Caller, .{}, args);
        defer r.deinit();
        return s.env.getResult(Caller, &r, s.arena.allocator(), null);
    }
};

fn uniqueName(a: std.mem.Allocator, prefix: []const u8) ![]const u8 {
    var suffix: [4]u8 = undefined;
    testing.io.random(&suffix);
    return a.print("{s}-{x}", .{ prefix, suffix });
}

/// Follows the history of `workflow_id` until it records an event of type `event_type`.
fn waitForEvent(c: *client_mod.Client, workflow_id: []const u8, run_id: []const u8, event_type: EventType) !proto.temporal.api.history.v1.HistoryEvent {
    var it = try c.historyIterator(workflow_id, run_id, .{ .wait_new_event = true });
    defer it.deinit();
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    while (try it.next(scratch.allocator())) |event| {
        if (event.event_type == event_type) return .{ .event_id = event.event_id, .event_type = event.event_type };
    }
    std.debug.print("workflow {s} closed without a {t} event\n", .{ workflow_id, event_type });
    return error.TestEventNotRecorded;
}

fn waitFor(event: *Io.Event) !void {
    event.waitTimeout(testing.io, .{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } }) catch |err| {
        std.debug.print("waited 60s for a handler event: {t}\n", .{err});
        return err;
    };
}

fn expectContains(haystack: []const u8, needle: []const u8) !void {
    if (std.mem.find(u8, haystack, needle) == null) {
        std.debug.print("\"{s}\"\n  does not contain \"{s}\"\n", .{ haystack, needle });
        return error.TestExpectedSubstring;
    }
}

// ---------------------------------------------------------------- tests

test "nexus: a synchronous operation returns its output to the calling workflow, with the request's info" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    var r = try s.env.startWorkflow(CallEcho, .{}, .{ s.endpoint, "hi" });
    defer r.deinit();
    const result = try s.env.getResult(CallEcho, &r, s.arena.allocator(), null);
    const expected = try s.arena.allocator().print("hi op=zig-test-service/echo ns=default endpoint={s} queue={s} trace=abc request_id=true link={s} deadline=true", .{ s.endpoint, s.env.task_queue, r.id });
    try testing.expectEqualStrings(expected, result);
}

test "nexus: a workflow-run operation completes with its workflow's result, and the caller's history links to the workflow" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const a = s.arena.allocator();
    var r = try s.env.startWorkflow(CallGreet, .{}, .{ s.endpoint, "Zig" });
    defer r.deinit();
    const result = try s.env.getResult(CallGreet, &r, a, null);
    try expectContains(result, "Hello, Zig (token of ");

    var greeted = try s.env.client.getWorkflow([]const u8, "greet-Zig", "");
    defer greeted.deinit();
    try testing.expectEqualStrings("Hello, Zig", try greeted.get(a));
    const handler_run = (try s.env.client.describeWorkflow(a, "greet-Zig", "")).run_id;

    const history = try s.env.client.fetchHistory(a, r.id, r.run_id);
    var started = false;
    for (history.events.items) |event| {
        if (event.event_type != .EVENT_TYPE_NEXUS_OPERATION_STARTED) continue;
        started = true;
        try testing.expect(event.attributes.?.nexus_operation_started_event_attributes.operation_token.len > 0);
        try testing.expectEqual(1, event.links.items.len);
        const link = event.links.items[0].variant.?.workflow_event;
        try testing.expectEqualStrings("default", link.namespace);
        try testing.expectEqualStrings("greet-Zig", link.workflow_id);
        try testing.expectEqualStrings(handler_run, link.run_id);
        // The server names the start event by its ID; a link built from the request ID names
        // it by that.
        const event_type = switch (link.reference orelse return error.TestLinkWithoutReference) {
            .event_ref => |e| e.event_type,
            .request_id_ref => |e| e.event_type,
        };
        try testing.expectEqual(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, event_type);
    }
    try testing.expect(started);
}

test "nexus: a worker with only a Nexus service, in another namespace than the caller, serves its operations" {
    var handlers: Handlers = .{ .io = testing.io };
    const handler_namespace = "zig-nexus-handlers";
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{ .dev_server = .{ .extra_args = &.{ "--namespace", handler_namespace } } });
    defer env.deinit();
    try env.registerWorkflow(CallEcho);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var options = env.server.dev.clientOptions();
    options.namespace = handler_namespace;
    var handler_client = try client_mod.Client.connect(testing.allocator, testing.io, options);
    defer handler_client.close();
    const queue = try uniqueName(a, "zig-handlers");
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &handler_client, queue, .{});
    defer w.deinit();
    try w.registerNexusServiceWith(Handler, &handlers);
    var running = try testing.io.concurrent(worker_mod.Worker.run, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    try w.waitUntilRunning();

    const endpoint = try uniqueName(a, "zig-endpoint");
    try env.createNexusEndpoint(endpoint, .{ .namespace = handler_namespace, .task_queue = queue });
    var r = try env.startWorkflow(CallEcho, .{}, .{ endpoint, "across" });
    defer r.deinit();
    const result = try env.getResult(CallEcho, &r, a, null);
    try expectContains(result, try a.print("across op=zig-test-service/echo ns={s} endpoint={s} queue={s} trace=abc", .{ handler_namespace, endpoint, queue }));
    // The caller's link names its own namespace's workflow.
    try expectContains(result, try a.print("link={s}", .{r.id}));
}

test "nexus: ctx.fail fails the operation once, with the handler's message and type in the cause chain" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const result = try s.run(CallByName, .{ s.endpoint, "fail", "socks" });
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "out of stock: socks [application OutOfStock]");
    try testing.expectEqual(1, handlers.fail_calls.load(.monotonic));
}

test "nexus: a non-retryable handler error fails the operation once; a retryable one is retried until the handler succeeds" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const refused = try s.run(CallByName, .{ s.endpoint, "refuse", "x" });
    try testing.expect(std.mem.startsWith(u8, refused, "failed: "));
    try expectContains(refused, "refused for good [handler INTERNAL]");
    try testing.expectEqual(1, handlers.refuse_calls.load(.monotonic));

    try testing.expectEqualStrings("x on attempt 2", try s.run(CallByName, .{ s.endpoint, "flaky", "x" }));
    try testing.expectEqual(2, handlers.flaky_calls.load(.monotonic));
}

test "nexus: an operation the service doesn't have fails as not found, naming the service and operation" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const result = try s.run(CallByName, .{ s.endpoint, "no-such-operation", "x" });
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "Nexus service \"zig-test-service\" has no operation \"no-such-operation\"");
    try expectContains(result, "[handler NOT_FOUND]");
}

test "nexus: a service the worker hasn't registered fails as not found, naming the service and operation" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const result = try s.run(CallService, .{ s.endpoint, "no-such-service", "echo", "x" });
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "Nexus service \"no-such-service\" is not registered on the worker");
    try expectContains(result, "its operation \"echo\"");
    try expectContains(result, "[handler NOT_FOUND]");
}

test "nexus: a handler that returns a result or a failure after the worker canceled it neither crashes the worker nor completes the operation" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const a = s.arena.allocator();
    // The first attempt of each outlives its deadline; the server retries it.
    var runs: [2]client_mod.WorkflowRun([]const u8) = undefined;
    const modes = [2][]const u8{ "result", "error" };
    for (&runs, modes, 0..) |*r, mode, i| {
        errdefer for (runs[0..i]) |*done| done.deinit();
        r.* = try s.env.startWorkflow(CallByName, .{}, .{ s.endpoint, "late", mode });
    }
    defer for (&runs) |*r| r.deinit();
    for (&runs, modes) |*r, mode| {
        const result = try s.env.getResult(CallByName, r, a, null);
        try testing.expectEqualStrings(try a.print("on time {s} on attempt 2", .{mode}), result);
        try waitFor(&handlers.late_returned[Handlers.lateMode(mode)]);
        try testing.expectEqual(2, handlers.late_calls[Handlers.lateMode(mode)].load(.monotonic));
        // The operation completed once, with the second attempt's result.
        var completed: u32 = 0;
        for ((try s.env.client.fetchHistory(a, r.id, r.run_id)).events.items) |event| switch (event.event_type) {
            .EVENT_TYPE_NEXUS_OPERATION_COMPLETED => completed += 1,
            .EVENT_TYPE_NEXUS_OPERATION_FAILED, .EVENT_TYPE_NEXUS_OPERATION_CANCELED, .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT => return error.TestUnexpectedResult,
            else => {},
        };
        try testing.expectEqual(1, completed);
    }
    // The worker still serves requests after sending the late responses.
    try expectContains(try s.run(CallEcho, .{ s.endpoint, "still here" }), "still here op=zig-test-service/echo");
}

test "nexus: a canceled workflow-run operation cancels its workflow, and the caller resolves as each cancellation type says" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const a = s.arena.allocator();
    const c = &s.env.client;

    // wait_cancellation_completed: the caller resolves only once the workflow has ended.
    {
        const hold_id = try uniqueName(a, "hold-wait");
        var r = try s.env.startWorkflow(CancelHold, .{}, .{ s.endpoint, hold_id, "wait_cancellation_completed" });
        defer r.deinit();
        _ = try waitForEvent(c, r.id, r.run_id, .EVENT_TYPE_NEXUS_OPERATION_STARTED);
        _ = try waitForEvent(c, hold_id, "", .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED);
        // The handler workflow got the cancellation but holds on: the caller still waits.
        try testing.expectEqual(client_mod.WorkflowExecutionStatus.running, (try c.describeWorkflow(a, r.id, r.run_id)).status);
        try c.signalWorkflow(Release, hold_id, "", .{});
        const result = try s.env.getResult(CancelHold, &r, a, null);
        try testing.expect(std.mem.startsWith(u8, result, "failed: "));
        try expectContains(result, "[canceled_failure_info]");
        var held = try c.getWorkflow([]const u8, hold_id, "");
        defer held.deinit();
        try testing.expectError(error.WorkflowCanceled, held.get(a));
    }

    // wait_cancellation_requested: the caller resolves once the handler has requested the
    // workflow's cancellation, while the workflow still holds on.
    {
        const hold_id = try uniqueName(a, "hold-requested");
        var r = try s.env.startWorkflow(CancelHold, .{}, .{ s.endpoint, hold_id, "wait_cancellation_requested" });
        defer r.deinit();
        const result = try s.env.getResult(CancelHold, &r, a, null);
        try testing.expect(std.mem.startsWith(u8, result, "failed: "));
        try expectContains(result, "[canceled_failure_info]");
        var requested = false;
        for ((try c.fetchHistory(a, hold_id, "")).events.items) |event| {
            if (event.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) requested = true;
        }
        try testing.expect(requested);
        try testing.expectEqual(client_mod.WorkflowExecutionStatus.running, (try c.describeWorkflow(a, hold_id, "")).status);
        try c.signalWorkflow(Release, hold_id, "", .{});
        var held = try c.getWorkflow([]const u8, hold_id, "");
        defer held.deinit();
        try testing.expectError(error.WorkflowCanceled, held.get(a));
    }

    // try_cancel: the caller resolves at once, without waiting for the handler. Its closing
    // may keep the cancel from reaching the handler, so the workflow ends either way.
    {
        const hold_id = try uniqueName(a, "hold-try");
        var r = try s.env.startWorkflow(CancelHold, .{}, .{ s.endpoint, hold_id, "try_cancel" });
        defer r.deinit();
        const result = try s.env.getResult(CancelHold, &r, a, null);
        try testing.expect(std.mem.startsWith(u8, result, "failed: "));
        try expectContains(result, "[canceled_failure_info]");
        try testing.expectEqual(client_mod.WorkflowExecutionStatus.running, (try c.describeWorkflow(a, hold_id, "")).status);
        try c.signalWorkflow(Release, hold_id, "", .{});
        var held = try c.getWorkflow([]const u8, hold_id, "");
        defer held.deinit();
        if (held.get(a)) |released| {
            try testing.expectEqualStrings(try a.print("released {s}", .{hold_id}), released);
        } else |err| try testing.expectEqual(error.WorkflowCanceled, err);
    }
}

test "nexus: the client's codecs encode an operation's input and result on the wire" {
    var handlers: Handlers = .{ .io = testing.io };
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var s = try Setup.start(&handlers, .{ .codecs = &codecs });
    defer s.deinit();
    const a = s.arena.allocator();
    var r = try s.env.startWorkflow(CallEcho, .{}, .{ s.endpoint, "squeezed" });
    defer r.deinit();
    try expectContains(try s.env.getResult(CallEcho, &r, a, null), "squeezed op=zig-test-service/echo");

    // The environment's client decodes what it fetches; one without codecs sees the wire.
    var raw = try client_mod.Client.connect(testing.allocator, testing.io, s.env.server.dev.clientOptions());
    defer raw.close();
    const history = try raw.fetchHistory(a, r.id, r.run_id);
    var checked: u32 = 0;
    for (history.events.items) |event| switch (event.attributes.?) {
        .nexus_operation_scheduled_event_attributes => |attrs| {
            try testing.expectEqualStrings(converter.ZlibCodec.encoding, converter.encodingOf(attrs.input.?).?);
            checked += 1;
        },
        .nexus_operation_completed_event_attributes => |attrs| {
            try testing.expectEqualStrings(converter.ZlibCodec.encoding, converter.encodingOf(attrs.result.?).?);
            checked += 1;
        },
        else => {},
    };
    try testing.expectEqual(2, checked);
}

/// The first detail of the first application failure in `f`'s cause chain.
fn applicationDetail(f: ?*const failure_mod.Failure) ?converter.Payload {
    var it = f;
    while (it) |cur| : (it = cur.cause) if (cur.failure_info) |info| switch (info) {
        .application_failure_info => |app| {
            const details = app.details orelse return null;
            return if (details.payloads.items.len > 0) details.payloads.items[0] else null;
        },
        else => {},
    };
    return null;
}

test "nexus: the client's codecs encode a handler failure's details on the wire" {
    var handlers: Handlers = .{ .io = testing.io };
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var s = try Setup.start(&handlers, .{ .codecs = &codecs });
    defer s.deinit();
    const a = s.arena.allocator();
    var r = try s.env.startWorkflow(CallByName, .{}, .{ s.endpoint, "fail-with-details", "the detail" });
    defer r.deinit();
    const result = try s.env.getResult(CallByName, &r, a, null);
    try expectContains(result, "failed with details [application Detailed]");

    // Only the handling worker wrote the failure the caller's history holds: a client
    // without codecs sees its detail as the codec encoded it, and the environment's client
    // decodes it back.
    var raw = try client_mod.Client.connect(testing.allocator, testing.io, s.env.server.dev.clientOptions());
    defer raw.close();
    for ([_]*client_mod.Client{ &raw, &s.env.client }, [_]bool{ true, false }) |c, on_wire| {
        const history = try c.fetchHistory(a, r.id, r.run_id);
        const failed = for (history.events.items) |event| switch (event.attributes.?) {
            .nexus_operation_failed_event_attributes => |attrs| break attrs,
            else => {},
        } else return error.TestExpectedFailedEvent;
        const detail = applicationDetail(if (failed.failure) |*f| f else null) orelse return error.TestExpectedDetails;
        if (on_wire) {
            try testing.expectEqualStrings(converter.ZlibCodec.encoding, converter.encodingOf(detail).?);
        } else {
            try testing.expectEqualStrings("the detail", try converter.fromPayload([]const u8, a, detail));
        }
    }
}

test "nexus: a workflow start the server rejects as an invalid argument fails the operation as a bad request, without retries" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const result = try s.run(CallByName, .{ s.endpoint, "long-id", "x" });
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    // The server's own words for what it rejected reach the caller.
    try expectContains(result, "gRPC status invalid_argument: ");
    try expectContains(result, "[handler BAD_REQUEST]");
    try testing.expectEqual(1, handlers.long_id_calls.load(.monotonic));
}

test "nexus: stopping the worker cancels a running handler with reason worker_shutdown, and run returns" {
    var handlers: Handlers = .{ .io = testing.io };
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(CallByName);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const queue = try uniqueName(a, "zig-handlers");
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &env.client, queue, .{});
    defer w.deinit();
    try w.registerNexusServiceWith(Handler, &handlers);
    var running = try testing.io.concurrent(worker_mod.Worker.run, .{&w});
    var stopped = false;
    defer if (!stopped) {
        w.stop();
        running.await(testing.io) catch {};
    };
    try w.waitUntilRunning();
    const endpoint = try uniqueName(a, "zig-endpoint");
    try env.createNexusEndpoint(endpoint, .{ .task_queue = queue });

    var r = try env.startWorkflow(CallByName, .{}, .{ endpoint, "block", "x" });
    defer r.deinit();
    try waitFor(&handlers.entered);
    w.stop();
    stopped = true;
    try running.await(testing.io);
    try testing.expect(handlers.canceled.isSet());
    try testing.expectEqual(nexus.CancelReason.worker_shutdown, handlers.cancelReason().?);
}

test "nexus: a worker with autoscaling Nexus pollers handles an operation" {
    var handlers: Handlers = .{ .io = testing.io };
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(CallEcho);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const queue = try uniqueName(a, "zig-autoscaling-handlers");
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &env.client, queue, .{
        .nexus_task_poller_behavior = .{ .autoscaling = .{} },
    });
    defer w.deinit();
    try w.registerNexusServiceWith(Handler, &handlers);
    var running = try testing.io.concurrent(worker_mod.Worker.run, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    try w.waitUntilRunning();
    const endpoint = try uniqueName(a, "zig-autoscaling-endpoint");
    try env.createNexusEndpoint(endpoint, .{ .task_queue = queue });

    var r = try env.startWorkflow(CallEcho, .{}, .{ endpoint, "scaled" });
    defer r.deinit();
    const result = try env.getResult(CallEcho, &r, a, null);
    try expectContains(result, try a.print("scaled op=zig-test-service/echo ns=default endpoint={s} queue={s}", .{ endpoint, queue }));
}

test "nexus: a handler still running at its request's deadline is canceled with reason timed_out" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    // The server gives each attempt a deadline (its request timeout) the core cancels at.
    var r = try s.env.startWorkflow(CallByName, .{}, .{ s.endpoint, "block", "x" });
    defer r.deinit();
    try waitFor(&handlers.canceled);
    try testing.expectEqual(nexus.CancelReason.timed_out, handlers.cancelReason().?);
}

// sdk-core 1.2.0 fails the caller's workflow task as nondeterministic when an abandoned
// operation ends while the caller still runs (`Cancelled::on_completed` in
// nexus_operation_state_machine.rs tests `== Abandon` where its message says the opposite), so
// this tests only the case that works: the caller closes before the operation ends.
test "nexus: a workflow that abandons a started operation resolves it as canceled and closes, while the operation runs on" {
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{});
    defer s.deinit();
    const a = s.arena.allocator();
    const c = &s.env.client;
    const hold_id = try uniqueName(a, "hold-abandoned");
    var r = try s.env.startWorkflow(AbandonHold, .{}, .{ s.endpoint, hold_id });
    defer r.deinit();
    const result = try s.env.getResult(AbandonHold, &r, a, null);
    try expectContains(result, "abandoned: ");
    try expectContains(result, "[canceled_failure_info]");

    // No cancel was sent: the workflow runs on, and completes when released.
    try testing.expectEqual(client_mod.WorkflowExecutionStatus.running, (try c.describeWorkflow(a, hold_id, "")).status);
    for ((try c.fetchHistory(a, hold_id, "")).events.items) |event|
        try testing.expect(event.event_type != .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED);
    try c.signalWorkflow(Release, hold_id, "", .{});
    var held = try c.getWorkflow([]const u8, hold_id, "");
    defer held.deinit();
    try testing.expectEqualStrings(try a.print("released {s}", .{hold_id}), try held.get(a));
    try testing.expectEqual(client_mod.WorkflowExecutionStatus.completed, (try c.describeWorkflow(a, r.id, r.run_id)).status);
}

// ---------------------------------------------------------------- interceptors

/// What the Nexus interceptors saw, in order, from the handlers' tasks.
const Seen = struct {
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator = .init(testing.allocator),
    events: std.ArrayList([]const u8) = .empty,

    fn add(s: *Seen, comptime fmt: []const u8, args: anytype) void {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        const event = s.arena.allocator().print(fmt, args) catch return;
        s.events.append(s.arena.allocator(), event) catch {
            // void recorder; missing entries fail test assertions
        };
    }

    fn expect(s: *Seen, event: []const u8) !void {
        s.mutex.lockUncancelable(testing.io);
        defer s.mutex.unlock(testing.io);
        for (s.events.items) |e| if (std.mem.eql(u8, e, event)) return;
        std.debug.print("the Nexus interceptors never saw \"{s}\"; they saw {any}\n", .{ event, s.events.items });
        return error.TestExpectedEvent;
    }
};

/// Keeps the message and the `NexusTagged` field of each log record that has one.
const TaggedRecords = struct {
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator = .init(testing.allocator),
    lines: std.ArrayList([]const u8) = .empty,

    fn sink(r: *TaggedRecords) log.Sink {
        return .{ .ptr = r, .vtable = &.{ .log = record } };
    }

    fn record(ptr: ?*anyopaque, _: log.Level, message: []const u8, fields: []const log.Field) void {
        const r: *TaggedRecords = @ptrCast(@alignCast(ptr.?));
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        for (fields) |f| if (std.mem.eql(u8, f.key, "NexusTagged")) {
            const line = r.arena.allocator().print("{s} {s}", .{ message, f.value }) catch return;
            r.lines.append(r.arena.allocator(), line) catch {
                // void recorder; missing entries fail test assertions
            };
        };
    }

    fn has(r: *TaggedRecords, line: []const u8) bool {
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        for (r.lines.items) |l| if (std.mem.eql(u8, l, line)) return true;
        return false;
    }
};

fn headerValue(headers: []const nexus.Header, name: []const u8) ?[]const u8 {
    for (headers) |h| if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
    return null;
}

/// On the calling side, adds the header `x-tag: <tag>` to every Nexus call. On the handling
/// side, records each start and cancel with the `x-tag` header it carries, appends "+<tag>"
/// to the `trace-id` header the handler sees, refuses every start of `fail`, and adds the
/// field `NexusTagged=<tag>` to the handler's logger.
const NexusTagging = struct {
    tag: []const u8,
    seen: *Seen,

    pub fn interceptWorkflow(t: *NexusTagging, ctx: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        const run = try ctx.allocator().create(Caller);
        run.* = .{ .t = t, .ctx = ctx };
        return .{ .outbound = interceptor.WorkflowOutbound.from(Caller, run) };
    }

    pub fn interceptNexusOperation(t: *NexusTagging, ctx: *nexus.Context) error{OutOfMemory}!interceptor.NexusOperation {
        const request = try ctx.allocator().create(Request);
        request.* = .{ .t = t, .ctx = ctx };
        return .{ .inbound = interceptor.NexusOperationInbound.from(Request, request), .outbound = interceptor.NexusOperationOutbound.from(Request, request) };
    }

    const Caller = struct {
        t: *NexusTagging,
        ctx: *workflow.Context,

        pub fn executeNexusOperation(c: *Caller, input: interceptor.NexusOperationInput, next: interceptor.WorkflowOutbound.Next) workflow.NexusOperationFuture(converter.Payload) {
            var changed = input;
            changed.options.headers = std.mem.concat(c.ctx.allocator(), nexus.Header, &.{ input.options.headers, &.{.{ .name = "x-tag", .value = c.t.tag }} }) catch
                return interceptor.rejectNexusOperation(c.ctx, input, .{ .message = "out of memory adding the tag" });
            return next.executeNexusOperation(changed);
        }
    };

    const Request = struct {
        t: *NexusTagging,
        ctx: *nexus.Context,

        pub fn startOperation(r: *Request, input: interceptor.StartNexusOperationInput, next: interceptor.NexusOperationInbound.Next) nexus.StartResult {
            const tag = headerValue(input.headers, "x-tag") orelse "none";
            r.t.seen.add("{s} saw start {s} x-tag={s}", .{ r.t.tag, input.operation, tag });
            if (std.mem.eql(u8, input.operation, "fail"))
                return .{ .handler_error = .{ .type = .unauthorized, .message = "refused by the tagging interceptor", .retry = .non_retryable } };
            const a = r.ctx.allocator();
            const headers = a.dupe(nexus.Header, input.headers) catch return .{ .handler_error = .{ .type = .internal, .message = "out of memory" } };
            for (headers) |*h| if (std.ascii.eqlIgnoreCase(h.name, "trace-id")) {
                h.value = a.print("{s}+{s}", .{ h.value, r.t.tag }) catch return .{ .handler_error = .{ .type = .internal, .message = "out of memory" } };
            };
            var changed = input;
            changed.headers = headers;
            return next.startOperation(changed);
        }

        pub fn cancelOperation(r: *Request, input: interceptor.CancelNexusOperationInput, next: interceptor.NexusOperationInbound.Next) nexus.CancelResult {
            r.t.seen.add("{s} saw cancel {s} token={}", .{ r.t.tag, input.operation, input.token.len > 0 });
            return next.cancelOperation(input);
        }

        pub fn logger(r: *Request, input: interceptor.LoggerInput, next: interceptor.NexusOperationOutbound.Next) log.Logger {
            const base = next.logger(input);
            return base.with(r.ctx.allocator(), .{ .NexusTagged = r.t.tag }) catch base;
        }
    };
};

test "nexus: a workflow interceptor's header reaches the handling worker's interceptor, for a synchronous and a workflow-run operation" {
    var handlers: Handlers = .{ .io = testing.io };
    var seen: Seen = .{};
    defer seen.arena.deinit();
    var records: TaggedRecords = .{};
    defer records.arena.deinit();
    var tagging: NexusTagging = .{ .tag = "env", .seen = &seen };
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(NexusTagging, &tagging)};
    var s = try Setup.start(&handlers, .{ .worker_interceptors = &interceptors, .logger = records.sink() });
    defer s.deinit();

    // The handler sees the header as the interceptor changed it, and logs through its logger.
    try expectContains(try s.run(CallEcho, .{ s.endpoint, "hi" }), "hi op=zig-test-service/echo ns=default");
    try expectContains(try s.run(CallEcho, .{ s.endpoint, "hi" }), "trace=abc+env ");
    try seen.expect("env saw start echo x-tag=env");
    try testing.expect(records.has("echo handled env"));

    try expectContains(try s.run(CallGreet, .{ s.endpoint, "Tagged" }), "Hello, Tagged (token of ");
    try seen.expect("env saw start greet x-tag=env");
}

test "nexus: a start an interceptor refuses fails the caller's operation with its handler error, and the handler never runs" {
    var handlers: Handlers = .{ .io = testing.io };
    var seen: Seen = .{};
    defer seen.arena.deinit();
    var tagging: NexusTagging = .{ .tag = "env", .seen = &seen };
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(NexusTagging, &tagging)};
    var s = try Setup.start(&handlers, .{ .worker_interceptors = &interceptors });
    defer s.deinit();
    const result = try s.run(CallByName, .{ s.endpoint, "fail", "socks" });
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "refused by the tagging interceptor [handler UNAUTHORIZED]");
    try testing.expectEqual(0, handlers.fail_calls.load(.monotonic));
    try seen.expect("env saw start fail x-tag=env");
}

test "nexus: the handling worker's interceptor sees the cancel of a workflow-run operation" {
    var handlers: Handlers = .{ .io = testing.io };
    var seen: Seen = .{};
    defer seen.arena.deinit();
    var tagging: NexusTagging = .{ .tag = "env", .seen = &seen };
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(NexusTagging, &tagging)};
    var s = try Setup.start(&handlers, .{ .worker_interceptors = &interceptors });
    defer s.deinit();
    const a = s.arena.allocator();
    const hold_id = try uniqueName(a, "hold-intercepted");
    // wait_cancellation_requested resolves only after the handler's cancel returned.
    const result = try s.run(CancelHold, .{ s.endpoint, hold_id, "wait_cancellation_requested" });
    try expectContains(result, "[canceled_failure_info]");
    try seen.expect("env saw start hold x-tag=env");
    try seen.expect("env saw cancel hold token=true");
    try s.env.client.signalWorkflow(Release, hold_id, "", .{});
    var held = try s.env.client.getWorkflow([]const u8, hold_id, "");
    defer held.deinit();
    try testing.expectError(error.WorkflowCanceled, held.get(a));
}

test "nexus: the client's worker interceptors run outside the worker's own on a Nexus request" {
    var handlers: Handlers = .{ .io = testing.io };
    var seen: Seen = .{};
    defer seen.arena.deinit();
    var records: TaggedRecords = .{};
    defer records.arena.deinit();
    var client_tagging: NexusTagging = .{ .tag = "client", .seen = &seen };
    const client_interceptors = [_]interceptor.Worker{interceptor.Worker.from(NexusTagging, &client_tagging)};
    var worker_tagging: NexusTagging = .{ .tag = "worker", .seen = &seen };
    const worker_interceptors = [_]interceptor.Worker{interceptor.Worker.from(NexusTagging, &worker_tagging)};
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{ .worker_interceptors = &client_interceptors, .logger = records.sink() });
    defer env.deinit();
    try env.registerWorkflow(CallEcho);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const queue = try uniqueName(a, "zig-intercepted");
    var w = try worker_mod.Worker.init(testing.allocator, testing.io, &env.client, queue, .{ .interceptors = &worker_interceptors });
    defer w.deinit();
    try w.registerNexusServiceWith(Handler, &handlers);
    var running = try testing.io.concurrent(worker_mod.Worker.run, .{&w});
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    try w.waitUntilRunning();
    const endpoint = try uniqueName(a, "zig-endpoint");
    try env.createNexusEndpoint(endpoint, .{ .task_queue = queue });

    var r = try env.startWorkflow(CallEcho, .{}, .{ endpoint, "ordered" });
    defer r.deinit();
    // The client's interceptor changed the header first, then the worker's.
    try expectContains(try env.getResult(CallEcho, &r, a, null), "trace=abc+client+worker ");
    try seen.expect("client saw start echo x-tag=client");
    try seen.expect("worker saw start echo x-tag=client");
    // The innermost logger interceptor adds its field first, and each record lists both.
    try testing.expect(records.has("echo handled worker"));
    try testing.expect(records.has("echo handled client"));
}

/// Keeps the reason of each "Dropping a link of the Nexus request that doesn't parse" record.
const DroppedLinks = struct {
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator = .init(testing.allocator),
    reasons: std.ArrayList([]const u8) = .empty,

    fn sink(d: *DroppedLinks) log.Sink {
        return .{ .ptr = d, .vtable = &.{ .log = record } };
    }

    fn record(ptr: ?*anyopaque, _: log.Level, message: []const u8, fields: []const log.Field) void {
        if (!std.mem.eql(u8, message, "Dropping a link of the Nexus request that doesn't parse")) return;
        const d: *DroppedLinks = @ptrCast(@alignCast(ptr.?));
        d.mutex.lockUncancelable(testing.io);
        defer d.mutex.unlock(testing.io);
        for (fields) |f| if (std.mem.eql(u8, f.key, "Reason")) {
            const reason = d.arena.allocator().dupe(u8, f.value) catch return;
            d.reasons.append(d.arena.allocator(), reason) catch {
                // void recorder; missing entries fail test assertions
            };
        };
    }

    fn expectReasonContaining(d: *DroppedLinks, needle: []const u8) !void {
        d.mutex.lockUncancelable(testing.io);
        defer d.mutex.unlock(testing.io);
        for (d.reasons.items) |r| if (std.mem.find(u8, r, needle) != null) return;
        std.debug.print("no dropped link's reason contains \"{s}\"; the reasons were {any}\n", .{ needle, d.reasons.items });
        return error.TestExpectedDroppedLink;
    }
};

test "nexus: a request whose link isn't UTF-8 once percent-decoded starts its workflow, and the link is logged and dropped" {
    // Reserved, not only bound and closed: under the parallel tests another socket took such a
    // port before the dev server bound it, and the server exited. Held until the server has
    // bound it (see reserveLoopbackPort).
    const reserved = try EphemeralServer.reserveLoopbackPort();
    defer reserved.release();
    const port = reserved.port;
    var port_text: [8]u8 = undefined;
    const extra_args = [_][]const u8{ "--http-port", try std.mem.print(&port_text, "{d}", .{port}) };
    var dropped: DroppedLinks = .{};
    defer dropped.arena.deinit();
    var handlers: Handlers = .{ .io = testing.io };
    var s = try Setup.start(&handlers, .{ .dev_server = .{ .extra_args = &extra_args }, .logger = dropped.sink() });
    defer s.deinit();
    const a = s.arena.allocator();
    // A call through the endpoint starts the environment's worker and shows it polling for
    // Nexus tasks, so the request below reaches it.
    try expectContains(try s.run(CallEcho, .{ s.endpoint, "hi" }), "hi op=zig-test-service/echo");

    // The server passes the request's links on to the worker as the caller sent them.
    const url = try a.print("http://127.0.0.1:{d}/namespaces/default/task-queues/{s}/nexus-services/zig-test-service/greet", .{ port, s.env.task_queue });
    var http: std.http.Client = .{ .allocator = testing.allocator, .io = testing.io };
    defer http.deinit();
    var body: Io.Writer.Allocating = .init(a);
    const result = try http.fetch(.{
        .location = .{ .url = url },
        .method = .POST,
        .payload = "\"Link\"",
        .headers = .{ .content_type = .{ .override = "application/json" } },
        .extra_headers = &.{
            .{ .name = "Nexus-Request-Id", .value = try uniqueName(a, "request") },
            .{ .name = "Nexus-Link", .value = "<temporal:///namespaces/ns%FF/workflows/w/r/history?referenceType=EventReference&eventType=WorkflowExecutionStarted>; type=\"temporal.api.common.v1.Link.WorkflowEvent\"" },
        },
        .response_writer = &body.writer,
    });
    if (result.status.class() != .success) {
        std.debug.print("the start answered {d}: {s}\n", .{ @backingInt(result.status), body.written() });
        return error.TestStartFailed;
    }

    var greeted = try s.env.client.getWorkflow([]const u8, "greet-Link", "");
    defer greeted.deinit();
    try testing.expectEqualStrings("Hello, Link", try greeted.get(a));
    try dropped.expectReasonContaining("its namespace is not valid UTF-8");
}

// ---------------------------------------------------------------- activity-run operations and signals

const ActivityFixtures = struct {
    var beat_entered: Io.Event = .unset;
    var beat_canceled: Io.Event = .unset;
    /// When true, `beat` holds after its first heartbeat until `held` is set.
    var hold: std.atomic.Value(bool) = .init(false);
    /// Set by the test to let a holding `beat` heartbeat again.
    var held: Io.Event = .unset;
    /// How many times `beat` was entered: how many attempts ran.
    var beat_entries: std.atomic.Value(u32) = .init(0);
    /// What `ctx.cancelReason()` returned when `beat`'s sleep was canceled. Written before
    /// `beat_canceled` is set.
    var beat_cancel_reason: ?activity.CancelReason = null;

    fn reset() void {
        beat_entered = .unset;
        beat_canceled = .unset;
        hold.store(false, .release);
        held = .unset;
        beat_entries.store(0, .monotonic);
        beat_cancel_reason = null;
    }

    fn compose(ctx: *activity.Context, name: []const u8) ![]const u8 {
        return ctx.allocator().print("Hello, {s}!", .{name});
    }
    const Compose = activity.Def("NexusTestCompose", compose);

    fn refuse(ctx: *activity.Context, name: []const u8) ![]const u8 {
        return ctx.fail(.{ .message = try ctx.allocator().print("no greeting for {s}", .{name}), .type = "NoGreeting", .non_retryable = true });
    }
    const Refuse = activity.Def("NexusTestRefuse", refuse);

    /// Heartbeats until canceled, for at most 60 s. When `hold` is set, it first heartbeats
    /// once and holds until `held` is set: a heartbeat after a long gap, as a loaded host can
    /// send one.
    fn beat(ctx: *activity.Context, _: []const u8) ![]const u8 {
        _ = beat_entries.fetchAdd(1, .monotonic);
        beat_entered.set(testing.io);
        if (hold.load(.acquire)) {
            ctx.heartbeat({});
            held.waitUncancelable(ctx.io());
        }
        for (0..1200) |_| {
            ctx.heartbeat({});
            ctx.io().sleep(.fromMilliseconds(50), .awake) catch |err| {
                beat_cancel_reason = ctx.cancelReason();
                beat_canceled.set(testing.io);
                return err;
            };
        }
        return error.TestNeverCanceled;
    }
    const Beat = activity.Def("NexusTestBeat", beat);

    /// Heartbeats "beat <name>", then returns the Nexus context it was started with.
    fn contextual(ctx: *activity.Context, name: []const u8) ![]const u8 {
        const beat_details = try ctx.allocator().print("beat {s}", .{name});
        ctx.heartbeat(beat_details);
        const n = ctx.info().nexus_context orelse return "no context";
        return ctx.allocator().print("{s} {s} {s}/{s}", .{ name, n.endpoint, n.service, n.operation });
    }
    const Contextual = activity.Def("NexusTestContextual", contextual);
};
const activity = @import("activity.zig");

const ComposeOp = nexus.OperationDef("compose", []const u8, []const u8);
const RefuseOp = nexus.OperationDef("refuse", []const u8, []const u8);
const BeatOp = nexus.OperationDef("beat", []const u8, []const u8);
const SignalTwiceOp = nexus.OperationDef("signal-twice", []const u8, []const u8);
const SignalFlakyOp = nexus.OperationDef("signal-flaky", []const u8, []const u8);
const SignalWithStartOp = nexus.OperationDef("signal-with-start", []const u8, []const u8);
const ContextualOp = nexus.OperationDef("contextual", []const u8, []const u8);
const ActivityService = nexus.ServiceDef("zig-activity-service", .{ ComposeOp, RefuseOp, BeatOp, SignalTwiceOp, SignalFlakyOp, SignalWithStartOp, ContextualOp });

const Ping = workflow.SignalDef("ping", fn ([]const u8) void);

const Pings = struct {
    count: u32 = 0,
    released: bool = false,
    fn ping(p: *Pings, _: []const u8) void {
        p.count += 1;
    }
    fn release(p: *Pings) void {
        p.released = true;
    }
    fn isReleased(p: *Pings) bool {
        return p.released;
    }
};

/// Counts `ping` signals until `release`, and returns the count.
fn pingTarget(ctx: *workflow.Context) ![]const u8 {
    const pings = try ctx.allocator().create(Pings);
    pings.* = .{};
    try ctx.setSignalHandler(Ping, pings, Pings.ping);
    try ctx.setSignalHandler(Release, pings, Pings.release);
    try ctx.await(pings, Pings.isReleased);
    return ctx.allocator().print("pings={d}", .{pings.count});
}
const PingTarget = workflow.Def("NexusTestPingTarget", pingTarget);

const ActivityHandlers = struct {
    twice_calls: std.atomic.Value(u32) = .init(0),
    flaky_calls: std.atomic.Value(u32) = .init(0),
    sws_calls: std.atomic.Value(u32) = .init(0),

    fn compose(_: *ActivityHandlers, ctx: *nexus.Context, name: []const u8) !nexus.ActivityStart(ActivityFixtures.Compose) {
        return .{ .options = .{ .id = try ctx.allocator().print("compose-{s}", .{name}), .task_queue = "", .start_to_close_timeout = .fromSeconds(30) }, .args = .{name} };
    }

    fn refuse(_: *ActivityHandlers, _: *nexus.Context, name: []const u8) !nexus.ActivityStart(ActivityFixtures.Refuse) {
        return .{ .options = .{ .task_queue = "", .schedule_to_close_timeout = .fromSeconds(30) }, .args = .{name} };
    }

    fn contextual(_: *ActivityHandlers, ctx: *nexus.Context, name: []const u8) !nexus.ActivityStart(ActivityFixtures.Contextual) {
        return .{ .options = .{ .id = try ctx.allocator().print("contextual-{s}", .{name}), .task_queue = "", .start_to_close_timeout = .fromSeconds(30) }, .args = .{name} };
    }

    /// Starts `Beat` with no heartbeat timeout: with one, the worker sends its heartbeats 0.8
    /// times that timeout apart, and a heartbeat late by the remaining fifth on a loaded host
    /// times the attempt out before the cancel ends it. `startActivitySetupWith` has the worker
    /// send heartbeats 100 ms apart instead, so a cancel reaches the attempt quickly.
    fn beat(_: *ActivityHandlers, _: *nexus.Context, name: []const u8) !nexus.ActivityStart(ActivityFixtures.Beat) {
        return .{ .options = .{ .task_queue = "", .start_to_close_timeout = .fromSeconds(120) }, .args = .{name} };
    }

    /// Signals `target` twice; the second is refused.
    fn signalTwice(h: *ActivityHandlers, ctx: *nexus.Context, target: []const u8) ![]const u8 {
        _ = h.twice_calls.fetchAdd(1, .monotonic);
        try ctx.signalWorkflow(Ping, target, "", .{"once"});
        try ctx.signalWorkflow(Ping, target, "", .{"twice"});
        return "signaled twice";
    }

    /// Signals `target`, and fails its first attempt with a retryable handler error.
    fn signalFlaky(h: *ActivityHandlers, ctx: *nexus.Context, target: []const u8) ![]const u8 {
        const attempt = h.flaky_calls.fetchAdd(1, .monotonic) + 1;
        try ctx.signalWorkflow(Ping, target, "", .{"flaky"});
        if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "not yet" });
        return ctx.allocator().print("signaled on attempt {d}", .{attempt});
    }

    /// Signal-with-starts `PingTarget` as workflow `id`, fails its first attempt with a
    /// retryable handler error, and returns whether the call started the run and its run ID.
    fn signalWithStart(h: *ActivityHandlers, ctx: *nexus.Context, id: []const u8) ![]const u8 {
        const r = try ctx.signalWithStartWorkflow(PingTarget, .{ .id = id }, .{}, Ping, .{"started"});
        const attempt = h.sws_calls.fetchAdd(1, .monotonic) + 1;
        if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "not yet" });
        return ctx.allocator().print("started={} run={s} on attempt {d}", .{ r.started, r.run_id, attempt });
    }
};

const ActivityHandler = nexus.ServiceHandler(ActivityService, .{
    nexus.OperationHandler(ComposeOp, ActivityHandlers.compose),
    nexus.OperationHandler(RefuseOp, ActivityHandlers.refuse),
    nexus.OperationHandler(BeatOp, ActivityHandlers.beat),
    nexus.OperationHandler(SignalTwiceOp, ActivityHandlers.signalTwice),
    nexus.OperationHandler(SignalFlakyOp, ActivityHandlers.signalFlaky),
    nexus.OperationHandler(SignalWithStartOp, ActivityHandlers.signalWithStart),
    nexus.OperationHandler(ContextualOp, ActivityHandlers.contextual),
});

/// Calls `operation` of `ActivityService` with `input`, and returns its output or "failed: "
/// and the failure's cause chain.
fn callActivityService(ctx: *workflow.Context, endpoint: []const u8, operation: []const u8, input: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    const f = ctx.executeNexusOperationByName([]const u8, ActivityService.service_name, operation, options, input);
    return f.get() catch |err| switch (err) {
        error.NexusOperationFailed => ctx.allocator().print("failed: {s}", .{try describe(ctx, f.failure())}),
        else => err,
    };
}
const CallActivityService = workflow.Def("NexusTestCallActivityService", callActivityService);

const CancelNow = workflow.SignalDef("cancel-now", fn () void);

/// Starts `beat`, cancels it once signaled `cancel-now`, and returns how it ended.
fn cancelBeat(ctx: *workflow.Context, endpoint: []const u8) ![]const u8 {
    var options = call_options;
    options.endpoint = endpoint;
    const latch = try ctx.allocator().create(Latch);
    latch.* = .{};
    try ctx.setSignalHandler(CancelNow, latch, Latch.set);
    const f = ctx.executeNexusOperation(ActivityService, BeatOp, options, "beat");
    _ = try f.started();
    try ctx.await(latch, Latch.isOpen);
    f.cancel();
    const result = f.get() catch |err| switch (err) {
        error.NexusOperationFailed => return ctx.allocator().print("failed: {s}", .{try describe(ctx, f.failure())}),
        else => return err,
    };
    return ctx.allocator().print("completed: {s}", .{result});
}
const CancelBeat = workflow.Def("NexusTestCancelBeat", cancelBeat);

/// `Setup` for the activity-run and signal tests: a dev server that lets standalone
/// activities complete Nexus operations and returns links for signals.
fn startActivitySetup(handlers: *ActivityHandlers) !Setup {
    return startActivitySetupWith(handlers, .{});
}

/// `startActivitySetup` with `options`, whose `dev_server.extra_args` it sets.
fn startActivitySetupWith(handlers: *ActivityHandlers, options: WorkflowEnvironment.Options) !Setup {
    ActivityFixtures.reset();
    var with_args = options;
    with_args.dev_server.extra_args = &(testing_mod.DevServer.standalone_activity_args ++ testing_mod.DevServer.activity_callback_args ++ testing_mod.DevServer.signal_link_args);
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, with_args);
    errdefer env.deinit();
    inline for (.{ CallActivityService, CancelBeat, PingTarget }) |W| try env.registerWorkflow(W);
    inline for (.{ ActivityFixtures.Compose, ActivityFixtures.Refuse, ActivityFixtures.Beat, ActivityFixtures.Contextual }) |A| try env.registerActivity(A);
    try env.registerNexusServiceWith(ActivityHandler, handlers);
    // Heartbeats 100 ms apart instead of a heartbeat timeout, as `ActivityHandlers.beat` explains.
    env.worker.options.default_heartbeat_throttle_interval = .fromMilliseconds(100);
    var s: Setup = .{ .env = env, .endpoint = undefined, .arena = .init(testing.allocator) };
    errdefer s.arena.deinit();
    s.endpoint = try uniqueName(s.arena.allocator(), "zig-activity-endpoint");
    try env.createNexusEndpoint(s.endpoint, .{});
    return s;
}

/// Releases the `PingTarget` workflow `id` and returns its result.
fn releasePings(s: *Setup, id: []const u8) ![]const u8 {
    try s.env.client.signalWorkflow(Release, id, "", .{});
    var run = try s.env.client.getWorkflow([]const u8, id, "");
    defer run.deinit();
    return run.get(s.arena.allocator());
}

test "nexus: an activity-run operation completes with its activity's result, and the caller's history links to the activity" {
    var handlers: ActivityHandlers = .{};
    var s = try startActivitySetup(&handlers);
    defer s.deinit();
    const a = s.arena.allocator();
    const name = try uniqueName(a, "Zig");
    var r = try s.env.startWorkflow(CallActivityService, .{}, .{ s.endpoint, "compose", name });
    defer r.deinit();
    try testing.expectEqualStrings(try a.print("Hello, {s}!", .{name}), try s.env.getResult(CallActivityService, &r, a, null));

    const activity_id = try a.print("compose-{s}", .{name});
    var handle = try s.env.client.getActivityHandle([]const u8, activity_id, "");
    defer handle.deinit();
    const described = try handle.describe(a);
    try testing.expectEqualStrings(s.env.task_queue, described.task_queue);

    // The caller's started event links to the activity.
    const history = try s.env.client.fetchHistory(a, r.id, r.run_id);
    var started = false;
    for (history.events.items) |event| {
        if (event.event_type != .EVENT_TYPE_NEXUS_OPERATION_STARTED) continue;
        started = true;
        try testing.expectEqual(1, event.links.items.len);
        const link = event.links.items[0].variant.?.activity;
        try testing.expectEqualStrings("default", link.namespace);
        try testing.expectEqualStrings(activity_id, link.activity_id);
        try testing.expectEqualStrings(described.run_id, link.run_id);
    }
    try testing.expect(started);

    // The activity's completion callback carries the link back to the caller's scheduling event.
    const raw = try s.env.client.callService(.workflow, "DescribeActivityExecution", a, .{ .namespace = "default", .activity_id = activity_id }, null);
    try testing.expectEqual(1, raw.callbacks.items.len);
    const callback = raw.callbacks.items[0].info.?.callback.?;
    try testing.expectEqual(1, callback.links.items.len);
    const back = callback.links.items[0].variant.?.workflow_event;
    try testing.expectEqualStrings(r.id, back.workflow_id);
    try testing.expectEqual(EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, back.reference.?.event_ref.event_type);
}

test "nexus: an activity-run operation whose activity fails fails with the activity's failure" {
    var handlers: ActivityHandlers = .{};
    var s = try startActivitySetup(&handlers);
    defer s.deinit();
    const result = try s.run(CallActivityService, .{ s.endpoint, "refuse", "Zig" });
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "no greeting for Zig [application NoGreeting]");
}

test "nexus: canceling an activity-run operation cancels its heartbeating activity, and the caller sees the cancellation" {
    var handlers: ActivityHandlers = .{};
    var s = try startActivitySetup(&handlers);
    defer s.deinit();
    var r = try s.env.startWorkflow(CancelBeat, .{}, .{s.endpoint});
    defer r.deinit();
    try waitFor(&ActivityFixtures.beat_entered);
    try s.env.client.signalWorkflow(CancelNow, r.id, r.run_id, .{});
    const result = try s.env.getResult(CancelBeat, &r, s.arena.allocator(), null);
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "[canceled_failure_info]");
    try testing.expect(ActivityFixtures.beat_canceled.isSet());
}

test "nexus: canceling an activity-run operation cancels its heartbeating activity however late the activity's next heartbeat reaches the server" {
    var handlers: ActivityHandlers = .{};
    var s = try startActivitySetup(&handlers);
    defer s.deinit();
    // Runs before `s.deinit()`, so a failing test never leaves the worker waiting on a holding attempt.
    defer ActivityFixtures.held.set(testing.io);
    // After the setup, whose `reset` clears it.
    ActivityFixtures.hold.store(true, .release);
    const a = s.arena.allocator();
    var r = try s.env.startWorkflow(CancelBeat, .{}, .{s.endpoint});
    defer r.deinit();
    try waitFor(&ActivityFixtures.beat_entered);
    try s.env.client.signalWorkflow(CancelNow, r.id, r.run_id, .{});
    // The attempt sends no heartbeat until `held` is set. Let the server's clock pass the
    // 10 s heartbeat timeout `ActivityHandlers.beat` once had: a workflow nobody polls for,
    // with a 12 s execution timeout started after the first heartbeat, times out after any
    // such timer.
    const nobody_polls = try a.print("{s}-unpolled", .{s.env.task_queue});
    var outlast = try s.env.startWorkflow(PingTarget, .{ .task_queue = nobody_polls, .execution_timeout = .fromSeconds(12) }, .{});
    defer outlast.deinit();
    try testing.expectError(error.WorkflowTimedOut, s.env.getResult(PingTarget, &outlast, a, null));
    ActivityFixtures.held.set(testing.io);
    const result = try s.env.getResult(CancelBeat, &r, a, null);
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "[canceled_failure_info]");
    try testing.expect(ActivityFixtures.beat_canceled.isSet());
    try testing.expectEqual(@as(?activity.CancelReason, .canceled), ActivityFixtures.beat_cancel_reason);
    try testing.expectEqual(1, ActivityFixtures.beat_entries.load(.monotonic));
}

test "nexus: a handler's second signal in one request is refused as a bad request, without retries, and the target gets one signal" {
    var handlers: ActivityHandlers = .{};
    var s = try startActivitySetup(&handlers);
    defer s.deinit();
    const a = s.arena.allocator();
    const target = try uniqueName(a, "ping-twice");
    var t = try s.env.startWorkflow(PingTarget, .{ .id = target }, .{});
    defer t.deinit();
    const result = try s.run(CallActivityService, .{ s.endpoint, "signal-twice", target });
    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "SignalAlreadySent");
    try expectContains(result, "[handler BAD_REQUEST]");
    try testing.expectEqual(1, handlers.twice_calls.load(.monotonic));
    try testing.expectEqualStrings("pings=1", try releasePings(&s, target));
}

test "nexus: a handler that signals and is retried delivers its signal once, and the signal links back to the caller" {
    var handlers: ActivityHandlers = .{};
    var s = try startActivitySetup(&handlers);
    defer s.deinit();
    const a = s.arena.allocator();
    const target = try uniqueName(a, "ping-flaky");
    var t = try s.env.startWorkflow(PingTarget, .{ .id = target }, .{});
    defer t.deinit();
    var r = try s.env.startWorkflow(CallActivityService, .{}, .{ s.endpoint, "signal-flaky", target });
    defer r.deinit();
    try testing.expectEqualStrings("signaled on attempt 2", try s.env.getResult(CallActivityService, &r, a, null));
    try testing.expectEqual(2, handlers.flaky_calls.load(.monotonic));

    // The signal's event links to the caller's scheduling event.
    var signaled: ?proto.temporal.api.history.v1.HistoryEvent = null;
    for ((try s.env.client.fetchHistory(a, target, "")).events.items) |event| {
        if (event.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) signaled = event;
    }
    const event = signaled orelse return error.TestSignalNotRecorded;
    try testing.expectEqual(1, event.links.items.len);
    const back = event.links.items[0].variant.?.workflow_event;
    try testing.expectEqualStrings(r.id, back.workflow_id);
    try testing.expectEqual(EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, back.reference.?.event_ref.event_type);
    try testing.expectEqualStrings("pings=1", try releasePings(&s, target));

    // The handler's response carried the server's link to the signal, which the caller's
    // completed event records.
    var completed_links: usize = 0;
    for ((try s.env.client.fetchHistory(a, r.id, r.run_id)).events.items) |e| {
        if (e.event_type != .EVENT_TYPE_NEXUS_OPERATION_COMPLETED) continue;
        for (e.links.items) |link| {
            const l = link.variant orelse continue;
            if (l == .workflow_event and std.mem.eql(u8, l.workflow_event.workflow_id, target)) completed_links += 1;
        }
    }
    try testing.expectEqual(1, completed_links);
}

test "nexus: a handler's signal-with-start needs a workflow ID, and with one starts and signals once across a retry" {
    var handlers: ActivityHandlers = .{};
    var s = try startActivitySetup(&handlers);
    defer s.deinit();
    const a = s.arena.allocator();
    const refused = try s.run(CallActivityService, .{ s.endpoint, "signal-with-start", "" });
    try testing.expect(std.mem.startsWith(u8, refused, "failed: "));
    try expectContains(refused, "InvalidOptions");
    try testing.expectEqual(0, handlers.sws_calls.load(.monotonic));

    const id = try uniqueName(a, "ping-started");
    // The retry shares the first attempt's request ID: Temporal Server 1.33+ returns the
    // existing run with started=true, while older servers return started=false; both drop
    // the duplicate signal.
    const server_version = try std.SemanticVersion.parse((try s.env.client.callService(.workflow, "GetSystemInfo", a, .{}, null)).server_version);
    const retry_reports_started = server_version.major > 1 or (server_version.major == 1 and server_version.minor >= 33);
    const retried = try s.run(CallActivityService, .{ s.endpoint, "signal-with-start", id });
    const started_run = try s.env.client.describeWorkflow(a, id, "");
    try testing.expectEqualStrings(try a.print("started={} run={s} on attempt 2", .{ retry_reports_started, started_run.run_id }), retried);
    try testing.expectEqualStrings("pings=1", try releasePings(&s, id));

    // A new Nexus request (distinct request ID) targeting an already-running workflow returns
    // started=false and delivers its signal.
    const running_id = try uniqueName(a, "ping-running");
    var running = try s.env.startWorkflow(PingTarget, .{ .id = running_id }, .{});
    defer running.deinit();
    const signaled = try s.run(CallActivityService, .{ s.endpoint, "signal-with-start", running_id });
    try testing.expectEqualStrings(try a.print("started=false run={s} on attempt 3", .{running.run_id}), signaled);
    try testing.expectEqualStrings("pings=1", try releasePings(&s, running_id));
}

// ---------------------------------------------------------------- serialization context

/// Records the context and the plain data of every payload it encodes, and passes payloads
/// through unchanged. Safe from the worker's and the client's threads.
const NexusRecordingCodec = struct {
    mutex: Io.Mutex = .init,
    arena: std.heap.ArenaAllocator = .init(testing.allocator),
    records: std.ArrayList(Record) = .empty,

    const Record = struct { encode: bool, nexus: ?converter.NexusContext, workflow_id: []const u8, data: []const u8 };

    fn codec(r: *NexusRecordingCodec) converter.PayloadCodec {
        return .{ .ptr = r, .vtable = &.{ .encode = encode, .decode = decode, .encodeWithContext = encodeWithContext, .decodeWithContext = decodeWithContext } };
    }

    fn deinit(r: *NexusRecordingCodec) void {
        r.arena.deinit();
    }

    fn encode(ptr: *anyopaque, arena: std.mem.Allocator, io: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return encodeWithContext(ptr, arena, io, &.{}, payloads);
    }

    fn decode(ptr: *anyopaque, arena: std.mem.Allocator, io: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return decodeWithContext(ptr, arena, io, &.{}, payloads);
    }

    fn encodeWithContext(ptr: *anyopaque, arena: std.mem.Allocator, io: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        try record(ptr, io, true, context, payloads);
        return arena.dupe(converter.Payload, payloads);
    }

    fn decodeWithContext(ptr: *anyopaque, arena: std.mem.Allocator, io: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        try record(ptr, io, false, context, payloads);
        return arena.dupe(converter.Payload, payloads);
    }

    fn record(ptr: *anyopaque, io: Io, encoding: bool, context: *const converter.Context, payloads: []const converter.Payload) error{OutOfMemory}!void {
        const r: *NexusRecordingCodec = @ptrCast(@alignCast(ptr));
        r.mutex.lockUncancelable(io);
        defer r.mutex.unlock(io);
        const a = r.arena.allocator();
        const nexus_copy: ?converter.NexusContext = if (context.nexus) |n| .{
            .endpoint = try a.dupe(u8, n.endpoint),
            .service = try a.dupe(u8, n.service),
            .operation = try a.dupe(u8, n.operation),
        } else null;
        for (payloads) |p| try r.records.append(a, .{ .encode = encoding, .nexus = nexus_copy, .workflow_id = try a.dupe(u8, context.workflow_id), .data = try a.dupe(u8, p.data) });
    }

    /// How many payloads holding `value`'s data were coded in the direction `encoding` with
    /// the Nexus context of `operation` through `endpoint`, and how many without a Nexus
    /// context, each of which must name one of `other_workflow_ids`.
    fn count(r: *NexusRecordingCodec, encoding: bool, value: []const u8, endpoint: []const u8, service: []const u8, operation: []const u8, other_workflow_ids: []const []const u8) !struct { nexus: usize, other: usize } {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const want = (try converter.toPayload(scratch.allocator(), value)).data;
        r.mutex.lockUncancelable(testing.io);
        defer r.mutex.unlock(testing.io);
        var nexus_count: usize = 0;
        var other: usize = 0;
        for (r.records.items) |rec| {
            if (rec.encode != encoding or !std.mem.eql(u8, rec.data, want)) continue;
            const n = rec.nexus orelse {
                for (other_workflow_ids) |id| {
                    if (std.mem.eql(u8, id, rec.workflow_id)) break;
                } else {
                    std.debug.print("\"{s}\" was coded without a Nexus context for workflow \"{s}\"\n", .{ value, rec.workflow_id });
                    return error.TestUnexpectedContext;
                }
                other += 1;
                continue;
            };
            try testing.expectEqualStrings(endpoint, n.endpoint);
            try testing.expectEqualStrings(service, n.service);
            try testing.expectEqualStrings(operation, n.operation);
            try testing.expectEqualStrings("", rec.workflow_id);
            nexus_count += 1;
        }
        return .{ .nexus = nexus_count, .other = other };
    }
};

test "nexus: the caller's input and the backing workflow's result are coded with the endpoint's name, and both histories replay" {
    var handlers: Handlers = .{ .io = testing.io };
    var recording: NexusRecordingCodec = .{};
    defer recording.deinit();
    const codecs = [_]converter.PayloadCodec{recording.codec()};
    var s = try Setup.start(&handlers, .{ .codecs = &codecs, .dev_server = .{ .cli_version = testing_mod.DevServer.nexus_context_cli_version } });
    defer s.deinit();
    const a = s.arena.allocator();
    const name = try uniqueName(a, "Zig");
    var r = try s.env.startWorkflow(CallGreet, .{}, .{ s.endpoint, name });
    defer r.deinit();
    try expectContains(try s.env.getResult(CallGreet, &r, a, null), try a.print("Hello, {s} (token of ", .{name}));

    const greet_id = try a.print("greet-{s}", .{name});
    // The caller's schedule command encodes the input, and the handler's worker decodes it,
    // with the operation's context. The handler's start encodes it again as the started
    // workflow's argument, with that workflow's own context; the client encoded it as the
    // caller's argument with the caller's.
    const own = [_][]const u8{ r.id, greet_id };
    const input_encoded = try recording.count(true, name, s.endpoint, Service.service_name, "greet", &own);
    // (`getResult` replays the caller, coding its commands again.)
    try testing.expect(input_encoded.nexus >= 1);
    try testing.expectEqual(2, input_encoded.other);
    try testing.expect((try recording.count(false, name, s.endpoint, Service.service_name, "greet", &own)).nexus >= 1);

    // The workflow the handler started encodes its result with the caller's context, which
    // the server propagated to it, and the caller decodes it with the same.
    const result = try a.print("Hello, {s}", .{name});
    const result_encoded = try recording.count(true, result, s.endpoint, Service.service_name, "greet", &.{});
    try testing.expect(result_encoded.nexus >= 1);
    try testing.expectEqual(0, result_encoded.other);
    try testing.expect((try recording.count(false, result, s.endpoint, Service.service_name, "greet", &own)).nexus >= 1);

    try s.env.replayRun(greet_id, "");
    try s.env.replayRun(r.id, r.run_id);
}

test "nexus: an activity a handler started sees the caller's context, and codes its result and heartbeats with it" {
    var handlers: ActivityHandlers = .{};
    var recording: NexusRecordingCodec = .{};
    defer recording.deinit();
    const codecs = [_]converter.PayloadCodec{recording.codec()};
    var s = try startActivitySetupWith(&handlers, .{ .codecs = &codecs, .dev_server = .{ .cli_version = testing_mod.DevServer.nexus_context_cli_version } });
    defer s.deinit();
    const a = s.arena.allocator();
    const name = try uniqueName(a, "Zig");
    var r = try s.env.startWorkflow(CallActivityService, .{}, .{ s.endpoint, "contextual", name });
    defer r.deinit();
    const result = try s.env.getResult(CallActivityService, &r, a, null);
    try testing.expectEqualStrings(try a.print("{s} {s} {s}/contextual", .{ name, s.endpoint, ActivityService.service_name }), result);

    // The caller encodes the same value as its own result, with its own context.
    const result_encoded = try recording.count(true, result, s.endpoint, ActivityService.service_name, "contextual", &.{r.id});
    try testing.expect(result_encoded.nexus >= 1);
    try testing.expect(result_encoded.other >= 1);
    const beat = try recording.count(true, try a.print("beat {s}", .{name}), s.endpoint, ActivityService.service_name, "contextual", &.{});
    try testing.expect(beat.nexus >= 1);
    try testing.expectEqual(0, beat.other);
}

/// Like a codec that encrypts with one key per Nexus endpoint: marks each payload with the
/// key of its context (the endpoint for a Nexus payload, "default" otherwise), and refuses
/// to decode a payload marked with another key, as decryption with the wrong key would.
const EndpointKeyCodec = struct {
    const key_metadata = "key-id";

    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = encode, .decode = decode, .encodeWithContext = encodeWithContext, .decodeWithContext = decodeWithContext } };
    }

    fn keyFor(context: *const converter.Context) []const u8 {
        return if (context.nexus) |n| n.endpoint else "default";
    }

    fn encode(ptr: *anyopaque, arena: std.mem.Allocator, io: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return encodeWithContext(ptr, arena, io, &.{}, payloads);
    }

    fn decode(ptr: *anyopaque, arena: std.mem.Allocator, io: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        return decodeWithContext(ptr, arena, io, &.{}, payloads);
    }

    fn encodeWithContext(_: *anyopaque, arena: std.mem.Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *o| {
            o.* = try p.dupe(arena);
            try o.metadata.append(arena, .{ .key = key_metadata, .value = try arena.dupe(u8, keyFor(context)) });
        }
        return out;
    }

    fn decodeWithContext(_: *anyopaque, arena: std.mem.Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *o| {
            o.* = try p.dupe(arena);
            const index = for (o.metadata.items, 0..) |entry, i| {
                if (std.mem.eql(u8, entry.key, key_metadata)) break i;
            } else continue;
            if (!std.mem.eql(u8, o.metadata.items[index].value, keyFor(context))) {
                std.debug.print("EndpointKeyCodec: a payload encoded with key \"{s}\" was decoded with key \"{s}\" (workflow \"{s}\")\n", .{ o.metadata.items[index].value, keyFor(context), context.workflow_id });
                return error.CodecFailed;
            }
            _ = o.metadata.orderedRemove(index);
        }
        return out;
    }
};

test "nexus: with a codec keyed by Nexus endpoint, a caller's history still fetches and replays" {
    var handlers: Handlers = .{ .io = testing.io };
    const codecs = [_]converter.PayloadCodec{EndpointKeyCodec.codec()};
    var s = try Setup.start(&handlers, .{ .codecs = &codecs });
    defer s.deinit();
    const a = s.arena.allocator();
    var r = try s.env.startWorkflow(CallEcho, .{}, .{ s.endpoint, "hi" });
    defer r.deinit();
    // The run itself completes: its operation's input and result are coded with the
    // endpoint's key on both workers. `getResult` then fetches its history, whose Nexus
    // events hold those payloads, and replays it.
    try expectContains(try s.env.getResult(CallEcho, &r, a, null), "hi op=zig-test-service/echo");
    _ = try s.env.client.fetchHistory(a, r.id, r.run_id);
}

/// Reads every event of a run's history a page of one event at a time, so an operation's
/// scheduled event and its completion arrive on different pages.
fn readHistoryByEvent(c: *client_mod.Client, workflow_id: []const u8, run_id: []const u8) !usize {
    var it = try c.historyIterator(workflow_id, run_id, .{ .page_size = 1 });
    defer it.deinit();
    var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
    defer scratch.deinit();
    var n: usize = 0;
    while (try it.next(scratch.allocator())) |_| n += 1;
    return n;
}

test "nexus: with a codec keyed by Nexus endpoint, the caller's and the backing workflow's histories read page by page, results read through handles, and both replay" {
    var handlers: Handlers = .{ .io = testing.io };
    const codecs = [_]converter.PayloadCodec{EndpointKeyCodec.codec()};
    var s = try Setup.start(&handlers, .{ .codecs = &codecs, .dev_server = .{ .cli_version = testing_mod.DevServer.nexus_context_cli_version } });
    defer s.deinit();
    const a = s.arena.allocator();
    const name = try uniqueName(a, "Zig");
    var r = try s.env.startWorkflow(CallGreet, .{}, .{ s.endpoint, name });
    defer r.deinit();
    try expectContains(try s.env.getResult(CallGreet, &r, a, null), try a.print("Hello, {s} (token of ", .{name}));
    try testing.expect(try readHistoryByEvent(&s.env.client, r.id, r.run_id) > 0);

    // The backing workflow encoded its result with the endpoint's key, as the server
    // propagated the caller's context to it.
    const greet_id = try a.print("greet-{s}", .{name});
    try testing.expect(try readHistoryByEvent(&s.env.client, greet_id, "") > 0);
    var greeted = try s.env.client.getWorkflow([]const u8, greet_id, "");
    defer greeted.deinit();
    try testing.expectEqualStrings(try a.print("Hello, {s}", .{name}), try greeted.get(a));
    try s.env.replayRun(greet_id, "");
    try s.env.replayRun(r.id, r.run_id);
}

// ---------------------------------------------------------------- outcome errors

/// A handler that waits on a client call whose outcome is a failure, such as an update whose
/// handler's activity failed for good.
const OutcomeFixtures = struct {
    const ChargeOp = nexus.OperationDef("charge", []const u8, []const u8);
    const OutcomeService = nexus.ServiceDef("zig-outcome-service", .{ChargeOp});
    const Charge = workflow.UpdateDef("charge", fn ([]const u8) []const u8);

    const State = struct {
        /// The Nexus handler's attempts, and the update activity's.
        handler_calls: std.atomic.Value(u32) = .init(0),
        activity_calls: std.atomic.Value(u32) = .init(0),

        fn declineCard(s: *State, ctx: *activity.Context, item: []const u8) ![]const u8 {
            _ = s.activity_calls.fetchAdd(1, .monotonic);
            return ctx.fail(.{ .message = try ctx.allocator().print("card declined for {s}", .{item}), .type = "CardDeclined", .non_retryable = true });
        }

        /// Sends `Charge` to the workflow `workflow_id` and returns the update's outcome as it is.
        fn charge(s: *State, ctx: *nexus.Context, workflow_id: []const u8) ![]const u8 {
            _ = s.handler_calls.fetchAdd(1, .monotonic);
            const c = try ctx.client();
            var handle = try c.updateWorkflow(Charge, workflow_id, "", .{"socks"}, .{ .wait_for_stage = .completed });
            defer handle.deinit();
            return handle.get(ctx.allocator());
        }
    };
    const DeclineCard = activity.Def("NexusTestDeclineCard", State.declineCard);

    fn chargeUpdate(ctx: *workflow.Context, item: []const u8) ![]const u8 {
        return ctx.executeActivity(DeclineCard, .{ .start_to_close_timeout = .fromSeconds(10), .retry_policy = .{ .maximum_attempts = 1 } }, .{item}).get();
    }

    /// Runs `Charge` updates until `release`.
    fn target(ctx: *workflow.Context) !void {
        const latch = try ctx.allocator().create(Latch);
        latch.* = .{};
        try ctx.setSignalHandler(Release, latch, Latch.set);
        try ctx.setUpdateHandler(Charge, ctx, chargeUpdate);
        try ctx.await(latch, Latch.isOpen);
    }
    const Target = workflow.Def("NexusTestChargeTarget", target);

    const Handler = nexus.ServiceHandler(OutcomeService, .{nexus.OperationHandler(ChargeOp, State.charge)});
};

test "nexus: a handler returning a failed update's error fails the operation once, promptly, with the update's failure in the cause chain" {
    var state: OutcomeFixtures.State = .{};
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{});
    defer env.deinit();
    inline for (.{ CallService, OutcomeFixtures.Target }) |W| try env.registerWorkflow(W);
    try env.registerActivityWith(OutcomeFixtures.DeclineCard, &state);
    try env.registerNexusServiceWith(OutcomeFixtures.Handler, &state);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-outcome-endpoint");
    try env.createNexusEndpoint(endpoint, .{});

    var t = try env.startWorkflow(OutcomeFixtures.Target, .{}, .{});
    defer t.deinit();
    const started = Io.Timestamp.now(testing.io, .awake);
    // `CallService` gives the operation 60 s; a retried handler error would take all of it.
    var r = try env.startWorkflow(CallService, .{}, .{ endpoint, OutcomeFixtures.OutcomeService.service_name, "charge", t.id });
    defer r.deinit();
    const result = try env.getResult(CallService, &r, a, null);
    const elapsed = started.durationTo(Io.Timestamp.now(testing.io, .awake));

    try testing.expect(std.mem.startsWith(u8, result, "failed: "));
    try expectContains(result, "failed: UpdateFailed: Activity task failed [handler INTERNAL]");
    try expectContains(result, "card declined for socks [application CardDeclined]");
    try testing.expectEqual(1, state.handler_calls.load(.monotonic));
    try testing.expectEqual(1, state.activity_calls.load(.monotonic));
    try testing.expect(elapsed.toSeconds() < 30);

    try env.client.signalWorkflow(Release, t.id, "", .{});
    try env.getResult(OutcomeFixtures.Target, &t, a, null);
}

// ---------------------------------------------------------------- dynamic operation handlers

const DynamicFixtures = struct {
    const StaticEcho = nexus.OperationDef("static-echo", []const u8, []const u8);
    const MixedService = nexus.ServiceDef("zig-dynamic-mixed-service", .{StaticEcho});
    const StaticOnlyService = nexus.ServiceDef("zig-dynamic-static-only-service", .{StaticEcho});

    const TypedInput = struct {
        label: []const u8,
        count: u32,
    };

    const TypedOutput = struct {
        summary: []const u8,
        doubled: u32,
    };

    const MixedState = struct {
        prefix: []const u8 = "mixed",
        static_calls: std.atomic.Value(u32) = .init(0),
        dynamic_calls: std.atomic.Value(u32) = .init(0),

        fn staticEcho(s: *MixedState, ctx: *nexus.Context, input: []const u8) ![]const u8 {
            const n = s.static_calls.fetchAdd(1, .monotonic) + 1;
            ctx.logger().info("static handled", .{});
            const i = ctx.info();
            return ctx.allocator().print("{s}/static#{d}:{s} op={s}/{s}", .{ s.prefix, n, input, i.service, i.operation });
        }

        fn dynamicOp(s: *MixedState, ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult {
            const n = s.dynamic_calls.fetchAdd(1, .monotonic) + 1;
            ctx.logger().info("dynamic handled", .{});
            const counter = try ctx.metrics().counter("zig_dynamic_nexus_calls", .{});
            defer counter.deinit();
            counter.add(1, .{});
            const text = try input.get([]const u8, ctx.allocator());
            const i = ctx.info();
            const link_workflow = if (i.links.len > 0) i.links[0].variant.?.workflow_event.workflow_id else "none";
            const out = try ctx.allocator().print("{s}/dynamic#{d}(static={d}):{s} op={s}/{s} ns={s} endpoint={s} queue={s} trace={s} request_id={} link={s} deadline={}", .{
                s.prefix,                   n,          s.static_calls.load(.monotonic), text,                               i.service,            i.operation,
                i.namespace,                i.endpoint, i.task_queue,                    i.header("Trace-Id") orelse "none", i.request_id.len > 0, link_workflow,
                i.request_deadline != null,
            });
            return nexus.DynamicResult.syncValue(ctx, out);
        }
    };

    const MixedHandler = nexus.ServiceHandler(MixedService, .{
        nexus.OperationHandler(StaticEcho, MixedState.staticEcho),
        nexus.DynamicOperationHandler(MixedState.dynamicOp),
    });

    fn staticOnlyEcho(ctx: *nexus.Context, input: []const u8) ![]const u8 {
        return ctx.allocator().print("static-only:{s}", .{input});
    }

    const StaticOnlyHandler = nexus.ServiceHandler(StaticOnlyService, .{
        nexus.OperationHandler(StaticEcho, staticOnlyEcho),
    });

    fn unboundDynamic(ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult {
        const text = try input.get([]const u8, ctx.allocator());
        return nexus.DynamicResult.syncValue(ctx, try ctx.allocator().print("unbound:{s}:{s}", .{ ctx.info().operation, text }));
    }
    const UnboundHandler = nexus.DynamicServiceHandler("zig-dynamic-unbound-service", unboundDynamic);

    const BoundState = struct {
        tag: []const u8,
        calls: std.atomic.Value(u32) = .init(0),

        fn handle(s: *BoundState, ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult {
            const n = s.calls.fetchAdd(1, .monotonic) + 1;
            const text = try input.get([]const u8, ctx.allocator());
            return nexus.DynamicResult.syncValue(ctx, try ctx.allocator().print("bound({s}#{d}):{s}:{s}", .{ s.tag, n, ctx.info().operation, text }));
        }
    };
    const BoundHandler = nexus.DynamicServiceHandler("zig-dynamic-bound-service", BoundState.handle);

    const SyncState = struct {
        fail_calls: std.atomic.Value(u32) = .init(0),
        cancel_calls: std.atomic.Value(u32) = .init(0),
        non_retryable_calls: std.atomic.Value(u32) = .init(0),
        retryable_calls: std.atomic.Value(u32) = .init(0),
        plain_error_calls: std.atomic.Value(u32) = .init(0),

        fn handle(s: *SyncState, ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult {
            const op = ctx.info().operation;
            const a = ctx.allocator();
            if (std.mem.eql(u8, op, "typed-struct")) {
                const in = try input.get(TypedInput, a);
                return nexus.DynamicResult.syncValue(ctx, TypedOutput{
                    .summary = try a.print("{s}:{d}", .{ in.label, in.count }),
                    .doubled = in.count * 2,
                });
            }
            if (std.mem.eql(u8, op, "raw-passthrough")) {
                const payload = input.payload orelse return ctx.handlerError(.{
                    .type = .bad_request,
                    .message = "raw-passthrough requires a payload",
                });
                return .{ .sync = try payload.dupe(a) };
            }
            if (std.mem.eql(u8, op, "void-input")) {
                try input.get(void, a);
                try testing.expectEqual(@as(?[]const u8, null), try input.get(?[]const u8, a));
                return nexus.DynamicResult.syncValue(ctx, @as([]const u8, "void-ok"));
            }
            if (std.mem.eql(u8, op, "absent-input")) {
                try testing.expect(!input.hasValue());
                try testing.expectEqual(@as(?[]const u8, null), try input.get(?[]const u8, a));
                try testing.expectError(error.WrongArgumentCount, input.get([]const u8, a));
                return nexus.DynamicResult.syncValue(ctx, @as([]const u8, "absent-ok"));
            }
            if (std.mem.eql(u8, op, "dyn-fail")) {
                _ = s.fail_calls.fetchAdd(1, .monotonic);
                const text = try input.get([]const u8, a);
                return ctx.fail(.{ .message = try a.print("dynamic failure ({s}): {s}", .{ op, text }), .type = "DynamicFailure" });
            }
            if (std.mem.eql(u8, op, "dyn-cancel")) {
                _ = s.cancel_calls.fetchAdd(1, .monotonic);
                return ctx.failCanceled(try a.print("canceled in {s}", .{op}));
            }
            if (std.mem.eql(u8, op, "dyn-non-retryable")) {
                _ = s.non_retryable_calls.fetchAdd(1, .monotonic);
                return ctx.handlerError(.{ .type = .internal, .message = try a.print("refused in {s}", .{op}), .retry = .non_retryable });
            }
            if (std.mem.eql(u8, op, "dyn-retryable")) {
                const attempt = s.retryable_calls.fetchAdd(1, .monotonic) + 1;
                if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "try again later" });
                const text = try input.get([]const u8, a);
                return nexus.DynamicResult.syncValue(ctx, try a.print("{s} on attempt {d}", .{ text, attempt }));
            }
            if (std.mem.eql(u8, op, "dyn-plain-invalid")) {
                _ = s.plain_error_calls.fetchAdd(1, .monotonic);
                return error.InvalidOptions;
            }
            if (std.mem.eql(u8, op, "dyn-plain-not-found")) {
                return error.NotFound;
            }
            return ctx.handlerError(.{ .type = .not_found, .message = try a.print("unknown dynamic op {s}", .{op}) });
        }
    };
    const SyncHandler = nexus.DynamicServiceHandler("zig-dynamic-sync-service", SyncState.handle);

    fn asyncDynamic(ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult {
        const op = ctx.info().operation;
        const a = ctx.allocator();
        const text = try input.get([]const u8, a);
        if (std.mem.eql(u8, op, "sync-echo")) {
            return nexus.DynamicResult.syncValue(ctx, try a.print("dyn-sync:{s}", .{text}));
        }
        if (std.mem.eql(u8, op, "wf-typed")) {
            return nexus.DynamicResult.startWorkflow(ctx, GreetWorkflow, .{ .id = try a.print("dyn-greet-{s}", .{text}) }, .{text});
        }
        if (std.mem.eql(u8, op, "wf-default")) {
            return nexus.DynamicResult.startWorkflow(ctx, GreetWorkflow, .{}, .{text});
        }
        if (std.mem.eql(u8, op, "wf-by-name")) {
            return nexus.DynamicResult.startWorkflowByName(ctx, GreetWorkflow.workflow_name, .{}, .{text});
        }
        if (std.mem.eql(u8, op, "wf-raw-args")) {
            const args = try a.dupe(converter.Payload, &.{try input.payload.?.dupe(a)});
            return .{ .workflow = .{ .workflow_type = GreetWorkflow.workflow_name, .options = .{}, .args = args } };
        }
        if (std.mem.eql(u8, op, "wf-hold")) {
            return nexus.DynamicResult.startWorkflow(ctx, HoldWorkflow, .{ .id = text }, .{text});
        }
        if (std.mem.eql(u8, op, "act-typed")) {
            return nexus.DynamicResult.startActivity(ctx, ActivityFixtures.Compose, .{
                .id = try a.print("dyn-compose-{s}", .{text}),
                .task_queue = "",
                .start_to_close_timeout = .fromSeconds(30),
            }, .{text});
        }
        if (std.mem.eql(u8, op, "act-by-name")) {
            return nexus.DynamicResult.startActivityByName(ctx, ActivityFixtures.Compose.activity_name, .{
                .task_queue = "",
                .start_to_close_timeout = .fromSeconds(30),
            }, .{text});
        }
        if (std.mem.eql(u8, op, "act-refuse")) {
            return nexus.DynamicResult.startActivity(ctx, ActivityFixtures.Refuse, .{
                .task_queue = "",
                .schedule_to_close_timeout = .fromSeconds(30),
            }, .{text});
        }
        if (std.mem.eql(u8, op, "act-beat")) {
            return nexus.DynamicResult.startActivity(ctx, ActivityFixtures.Beat, .{
                .task_queue = "",
                .start_to_close_timeout = .fromSeconds(120),
            }, .{text});
        }
        if (std.mem.eql(u8, op, "act-contextual")) {
            return nexus.DynamicResult.startActivity(ctx, ActivityFixtures.Contextual, .{
                .id = try a.print("dyn-contextual-{s}", .{text}),
                .task_queue = "",
                .start_to_close_timeout = .fromSeconds(30),
            }, .{text});
        }
        return ctx.handlerError(.{ .type = .not_found, .message = try a.print("unknown async op {s}", .{op}) });
    }
    const AsyncHandler = nexus.DynamicServiceHandler("zig-dynamic-async-service", asyncDynamic);

    const SignalState = struct {
        sig_sync_calls: std.atomic.Value(u32) = .init(0),
        sig_sws_calls: std.atomic.Value(u32) = .init(0),
        sig_wf_calls: std.atomic.Value(u32) = .init(0),
        sig_act_calls: std.atomic.Value(u32) = .init(0),
        act_release: Io.Event = .unset,

        /// Waits for `act_release` before returning so the standalone activity's completion
        /// callback cannot record `NEXUS_OPERATION_STARTED` ahead of the handler's start
        /// response (which carries the signal link).
        fn gatedCompose(s: *SignalState, ctx: *activity.Context, name: []const u8) ![]const u8 {
            try s.act_release.waitTimeout(ctx.io(), .{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } });
            return ctx.allocator().print("Hello, {s}!", .{name});
        }

        fn handle(s: *SignalState, ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult {
            const op = ctx.info().operation;
            const a = ctx.allocator();
            const target = try input.get([]const u8, a);
            if (std.mem.eql(u8, op, "sig-sync")) {
                const attempt = s.sig_sync_calls.fetchAdd(1, .monotonic) + 1;
                try ctx.signalWorkflow(Ping, target, "", .{"dyn-sync"});
                if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "retry once" });
                return nexus.DynamicResult.syncValue(ctx, try a.print("signaled sync on attempt {d}", .{attempt}));
            }
            if (std.mem.eql(u8, op, "sig-with-start")) {
                const r = try ctx.signalWithStartWorkflow(PingTarget, .{ .id = target }, .{}, Ping, .{"dyn-sws"});
                const attempt = s.sig_sws_calls.fetchAdd(1, .monotonic) + 1;
                if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "retry once" });
                return nexus.DynamicResult.syncValue(ctx, try a.print("started={} run={s} on attempt {d}", .{ r.started, r.run_id, attempt }));
            }
            if (std.mem.eql(u8, op, "sig-and-wf")) {
                const attempt = s.sig_wf_calls.fetchAdd(1, .monotonic) + 1;
                try ctx.signalWorkflow(Ping, target, "", .{"dyn-wf"});
                if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "retry once" });
                // HoldWorkflow stays open until released so its completion callback cannot race
                // ahead of the start response and omit the signal link on NEXUS_OPERATION_STARTED.
                return nexus.DynamicResult.startWorkflow(ctx, HoldWorkflow, .{ .id = try a.print("dyn-sig-wf-{s}", .{target}) }, .{target});
            }
            if (std.mem.eql(u8, op, "sig-and-act")) {
                const attempt = s.sig_act_calls.fetchAdd(1, .monotonic) + 1;
                try ctx.signalWorkflow(Ping, target, "", .{"dyn-act"});
                if (attempt == 1) return ctx.handlerError(.{ .type = .unavailable, .message = "retry once" });
                return nexus.DynamicResult.startActivity(ctx, GatedCompose, .{
                    .id = try a.print("dyn-sig-act-{s}", .{target}),
                    .task_queue = "",
                    .start_to_close_timeout = .fromSeconds(60),
                }, .{target});
            }
            return ctx.handlerError(.{ .type = .not_found, .message = try a.print("unknown signal op {s}", .{op}) });
        }
    };
    const GatedCompose = activity.Def("NexusTestDynGatedCompose", SignalState.gatedCompose);
    const SignalHandler = nexus.DynamicServiceHandler("zig-dynamic-signal-service", SignalState.handle);

    fn callTypedStruct(ctx: *workflow.Context, endpoint: []const u8, label: []const u8, count: u32) !TypedOutput {
        var options = call_options;
        options.endpoint = endpoint;
        return ctx.executeNexusOperationByName(TypedOutput, SyncHandler.service_name, "typed-struct", options, TypedInput{ .label = label, .count = count }).get();
    }
    const CallTypedStruct = workflow.Def("NexusTestDynCallTypedStruct", callTypedStruct);

    fn callRawPassthrough(ctx: *workflow.Context, endpoint: []const u8, raw_bytes: []const u8) ![]const u8 {
        var options = call_options;
        options.endpoint = endpoint;
        var payload: converter.Payload = .{ .data = raw_bytes };
        try payload.metadata.append(ctx.allocator(), .{ .key = converter.encoding_key, .value = "binary/custom" });
        try payload.metadata.append(ctx.allocator(), .{ .key = "x-raw", .value = "preserved" });
        const raw_out = try ctx.executeNexusOperationByName(converter.RawValue, SyncHandler.service_name, "raw-passthrough", options, converter.RawValue{ .payload = payload }).get();
        const enc = converter.encodingOf(raw_out.payload) orelse "none";
        var x_raw: []const u8 = "missing";
        for (raw_out.payload.metadata.items) |m| if (std.mem.eql(u8, m.key, "x-raw")) {
            x_raw = m.value;
        };
        return ctx.allocator().print("enc={s} x-raw={s} data={s}", .{ enc, x_raw, raw_out.payload.data });
    }
    const CallRawPassthrough = workflow.Def("NexusTestDynCallRawPassthrough", callRawPassthrough);

    fn callVoidInput(ctx: *workflow.Context, endpoint: []const u8, operation: []const u8) ![]const u8 {
        var options = call_options;
        options.endpoint = endpoint;
        return ctx.executeNexusOperationByName([]const u8, SyncHandler.service_name, operation, options, {}).get();
    }
    const CallVoidInput = workflow.Def("NexusTestDynCallVoidInput", callVoidInput);

    /// Strips the wire payload for `"absent-input"` so the dynamic handler receives an absent
    /// `EncodedValue` (`!input.hasValue()`) over a real dev-server Nexus task.
    const StripPayloadInterceptor = struct {
        pub fn interceptNexusOperation(s: *StripPayloadInterceptor, _: *nexus.Context) error{OutOfMemory}!interceptor.NexusOperation {
            return .{ .inbound = interceptor.NexusOperationInbound.from(StripPayloadInterceptor, s) };
        }

        pub fn startOperation(_: *StripPayloadInterceptor, input: interceptor.StartNexusOperationInput, next: interceptor.NexusOperationInbound.Next) nexus.StartResult {
            var changed = input;
            if (std.mem.eql(u8, input.operation, "absent-input")) changed.payload = null;
            return next.startOperation(changed);
        }
    };

    const AsyncTokenResult = struct { result: []const u8, token: []const u8 };

    /// Calls `operation` on `service` by name, returning its result and its operation token.
    fn callAsyncWithToken(ctx: *workflow.Context, endpoint: []const u8, service: []const u8, operation: []const u8, input: []const u8) !AsyncTokenResult {
        var options = call_options;
        options.endpoint = endpoint;
        const f = ctx.executeNexusOperationByName([]const u8, service, operation, options, input);
        const token = (try f.started()) orelse return error.StartedWithoutToken;
        return .{ .result = try f.get(), .token = token };
    }
    const CallAsyncWithToken = workflow.Def("NexusTestDynCallAsyncWithToken", callAsyncWithToken);

    /// Starts `operation` on `AsyncHandler`, cancels once started (waiting for `CancelNow` when
    /// `wait_signal` is true), and returns how it ended.
    fn cancelDynamic(ctx: *workflow.Context, endpoint: []const u8, operation: []const u8, input: []const u8, wait_signal: bool) ![]const u8 {
        var options = call_options;
        options.endpoint = endpoint;
        options.cancellation_type = .wait_cancellation_completed;
        const latch = try ctx.allocator().create(Latch);
        latch.* = .{};
        if (wait_signal) try ctx.setSignalHandler(CancelNow, latch, Latch.set);
        const f = ctx.executeNexusOperationByName([]const u8, AsyncHandler.service_name, operation, options, input);
        _ = try f.started();
        if (wait_signal) try ctx.await(latch, Latch.isOpen);
        f.cancel();
        const result = f.get() catch |err| switch (err) {
            error.NexusOperationFailed => return ctx.allocator().print("failed: {s}", .{try describe(ctx, f.failure())}),
            else => return err,
        };
        return ctx.allocator().print("completed: {s}", .{result});
    }
    const CancelDynamic = workflow.Def("NexusTestDynCancel", cancelDynamic);

    /// Decodes a base64url Nexus operation token's `t` field (1 = workflow, 2 = activity).
    fn tokenType(a: std.mem.Allocator, token: []const u8) !i64 {
        const trimmed = std.mem.trimEnd(u8, token, "=");
        const json = try a.alloc(u8, try std.base64.url_safe_no_pad.Decoder.calcSizeForSlice(trimmed));
        try std.base64.url_safe_no_pad.Decoder.decode(json, trimmed);
        return (try std.json.parseFromSliceLeaky(struct { t: i64 }, a, json, .{ .ignore_unknown_fields = true })).t;
    }

    fn countWorkflowLinks(history: proto.temporal.api.history.v1.History, event_type: EventType, workflow_id: []const u8) usize {
        var n: usize = 0;
        for (history.events.items) |event| {
            if (event.event_type != event_type) continue;
            for (event.links.items) |link| {
                const l = link.variant orelse continue;
                if (l == .workflow_event and std.mem.eql(u8, l.workflow_event.workflow_id, workflow_id)) n += 1;
            }
        }
        return n;
    }

    /// Captures log records carrying `DynOut`, along with their `NexusService` and `NexusOperation`, into `seen`.
    fn outboundLogSink(seen: *Seen) log.Sink {
        return .{ .ptr = seen, .vtable = &.{ .log = struct {
            fn record(ptr: ?*anyopaque, _: log.Level, message: []const u8, fields: []const log.Field) void {
                var dyn_out: ?[]const u8 = null;
                var svc: []const u8 = "";
                var op: []const u8 = "";
                for (fields) |f| {
                    if (std.mem.eql(u8, f.key, "DynOut")) dyn_out = f.value;
                    if (std.mem.eql(u8, f.key, "NexusService")) svc = f.value;
                    if (std.mem.eql(u8, f.key, "NexusOperation")) op = f.value;
                }
                if (dyn_out) |tag| {
                    const s: *Seen = @ptrCast(@alignCast(ptr.?));
                    s.add("log {s} svc={s} op={s} dyn_out={s}", .{ message, svc, op, tag });
                }
            }
        }.record } };
    }

    /// Inbound + outbound interceptor for dynamic Nexus tests: records wire service/operation/payload,
    /// rewrites operation names into or out of the dynamic fallback, tags outbound logs, and wraps
    /// outbound metrics (freeing created handlers in `deinit`).
    const DynamicInterceptor = struct {
        seen: *Seen,
        mutex: Io.Mutex = .init,
        metric_handlers: std.ArrayList(metrics_mod.Handler) = .empty,

        fn deinit(d: *DynamicInterceptor) void {
            for (d.metric_handlers.items) |*h| h.deinit();
            d.metric_handlers.deinit(testing.allocator);
        }

        pub fn interceptNexusOperation(d: *DynamicInterceptor, ctx: *nexus.Context) error{OutOfMemory}!interceptor.NexusOperation {
            const req = try ctx.allocator().create(Request);
            req.* = .{ .d = d, .ctx = ctx };
            return .{
                .inbound = interceptor.NexusOperationInbound.from(Request, req),
                .outbound = interceptor.NexusOperationOutbound.from(Request, req),
            };
        }

        const Request = struct {
            d: *DynamicInterceptor,
            ctx: *nexus.Context,

            pub fn startOperation(r: *Request, input: interceptor.StartNexusOperationInput, next: interceptor.NexusOperationInbound.Next) nexus.StartResult {
                const payload_data = if (input.payload) |p| p.data else "<none>";
                r.d.seen.add("start {s}/{s} payload={s}", .{ input.service, input.operation, payload_data });
                var changed = input;
                const a = r.ctx.allocator();
                if (std.mem.eql(u8, input.operation, "static-echo")) {
                    changed.operation = "rerouted-dynamic";
                } else if (std.mem.eql(u8, input.operation, "alias-static")) {
                    changed.operation = "static-echo";
                }
                const headers = a.dupe(nexus.Header, input.headers) catch return .{ .handler_error = .{ .type = .internal, .message = "out of memory" } };
                for (headers) |*h| if (std.ascii.eqlIgnoreCase(h.name, "trace-id")) {
                    h.value = a.print("{s}+dyn", .{h.value}) catch return .{ .handler_error = .{ .type = .internal, .message = "out of memory" } };
                };
                changed.headers = headers;
                return next.startOperation(changed);
            }

            pub fn cancelOperation(r: *Request, input: interceptor.CancelNexusOperationInput, next: interceptor.NexusOperationInbound.Next) nexus.CancelResult {
                r.d.seen.add("cancel {s}/{s} token={}", .{ input.service, input.operation, input.token.len > 0 });
                return next.cancelOperation(input);
            }

            pub fn logger(r: *Request, input: interceptor.LoggerInput, next: interceptor.NexusOperationOutbound.Next) log.Logger {
                const base = next.logger(input);
                return base.with(r.ctx.allocator(), .{ .DynOut = "yes" }) catch base;
            }

            pub fn metrics(r: *Request, input: interceptor.MetricsInput, next: interceptor.NexusOperationOutbound.Next) metrics_mod.Handler {
                const base = next.metrics(input);
                const attrs = [_]metrics_mod.Attribute{.{ .key = "dyn_interceptor", .value = .{ .string = "yes" } }};
                const wrapped = base.with(&attrs) catch return base;
                r.d.mutex.lockUncancelable(testing.io);
                defer r.d.mutex.unlock(testing.io);
                r.d.metric_handlers.append(testing.allocator, wrapped) catch {
                    var drop = wrapped;
                    drop.deinit();
                    return base;
                };
                return wrapped;
            }
        };
    };
};

test "nexus: dynamic mixed service prefers static handlers and shares its receiver with the dynamic fallback" {
    var state: DynamicFixtures.MixedState = .{ .prefix = "shared" };
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(CallService);
    try env.registerNexusServiceWith(DynamicFixtures.MixedHandler, &state);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-dyn-mixed");
    try env.createNexusEndpoint(endpoint, .{});

    // Static operation hits the static handler, never the dynamic fallback.
    var r_static = try env.startWorkflow(CallService, .{}, .{ endpoint, DynamicFixtures.MixedService.service_name, "static-echo", "hello" });
    defer r_static.deinit();
    const static_out = try env.getResult(CallService, &r_static, a, null);
    try testing.expectEqualStrings("shared/static#1:hello op=zig-dynamic-mixed-service/static-echo", static_out);
    try testing.expectEqual(1, state.static_calls.load(.monotonic));
    try testing.expectEqual(0, state.dynamic_calls.load(.monotonic));

    // Unmatched operation falls back to DynamicOperationHandler with full runtime info and shared receiver state.
    var r_dyn = try env.startWorkflow(CallService, .{}, .{ endpoint, DynamicFixtures.MixedService.service_name, "unmatched-op", "world" });
    defer r_dyn.deinit();
    const dyn_out = try env.getResult(CallService, &r_dyn, a, null);
    const expected = try a.print("shared/dynamic#1(static=1):world op={s}/unmatched-op ns=default endpoint={s} queue={s} trace=abc request_id=true link={s} deadline=true", .{
        DynamicFixtures.MixedService.service_name, endpoint, env.task_queue, r_dyn.id,
    });
    try testing.expectEqualStrings(expected, dyn_out);
    try testing.expectEqual(1, state.static_calls.load(.monotonic));
    try testing.expectEqual(1, state.dynamic_calls.load(.monotonic));
}

test "nexus: dynamic service handlers route arbitrary operations while preserving strict service and static-only scoping" {
    var bound_state: DynamicFixtures.BoundState = .{ .tag = "alpha" };
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(CallService);
    try env.registerNexusService(DynamicFixtures.UnboundHandler);
    try env.registerNexusServiceWith(DynamicFixtures.BoundHandler, &bound_state);
    try env.registerNexusService(DynamicFixtures.StaticOnlyHandler);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-dyn-scope");
    try env.createNexusEndpoint(endpoint, .{});

    // Unbound DynamicServiceHandler handles arbitrary operation names.
    try testing.expectEqualStrings("unbound:op-one:hi", try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.UnboundHandler.service_name, "op-one", "hi" }, a, null));
    try testing.expectEqualStrings("unbound:op-two:bye", try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.UnboundHandler.service_name, "op-two", "bye" }, a, null));

    // Receiver-bound DynamicServiceHandler handles arbitrary operation names and shares state.
    try testing.expectEqualStrings("bound(alpha#1):dyn-a:one", try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.BoundHandler.service_name, "dyn-a", "one" }, a, null));
    try testing.expectEqualStrings("bound(alpha#2):dyn-b:two", try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.BoundHandler.service_name, "dyn-b", "two" }, a, null));
    try testing.expectEqual(2, bound_state.calls.load(.monotonic));

    // Unregistered service still fails with NOT_FOUND.
    const missing_svc = try env.executeWorkflow(CallService, .{ endpoint, "no-such-dynamic-service", "any-op", "x" }, a, null);
    try testing.expect(std.mem.startsWith(u8, missing_svc, "failed: "));
    try expectContains(missing_svc, "Nexus service \"no-such-dynamic-service\" is not registered on the worker");
    try expectContains(missing_svc, "[handler NOT_FOUND]");

    // Static-only service succeeds on its static operation and still fails with NOT_FOUND on unknown operations.
    try testing.expectEqualStrings("static-only:ok", try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.StaticOnlyService.service_name, "static-echo", "ok" }, a, null));
    const missing_op = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.StaticOnlyService.service_name, "unknown-op", "x" }, a, null);
    try testing.expect(std.mem.startsWith(u8, missing_op, "failed: "));
    try expectContains(missing_op, "Nexus service \"zig-dynamic-static-only-service\" has no operation \"unknown-op\"");
    try expectContains(missing_op, "[handler NOT_FOUND]");
}

test "nexus: dynamic synchronous operations support typed decode, raw passthrough, absent input, and error paths" {
    var state: DynamicFixtures.SyncState = .{};
    var strip: DynamicFixtures.StripPayloadInterceptor = .{};
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(DynamicFixtures.StripPayloadInterceptor, &strip)};
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{ .worker_interceptors = &interceptors });
    defer env.deinit();
    inline for (.{ CallService, DynamicFixtures.CallTypedStruct, DynamicFixtures.CallRawPassthrough, DynamicFixtures.CallVoidInput }) |W| try env.registerWorkflow(W);
    try env.registerNexusServiceWith(DynamicFixtures.SyncHandler, &state);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-dyn-sync");
    try env.createNexusEndpoint(endpoint, .{});

    // Typed struct decode via input.get(T, ctx.allocator()).
    const typed = try env.executeWorkflow(DynamicFixtures.CallTypedStruct, .{ endpoint, "widgets", 7 }, a, null);
    try testing.expectEqualStrings("widgets:7", typed.summary);
    try testing.expectEqual(@as(u32, 14), typed.doubled);

    // Raw payload passthrough via input.payload / converter.RawValue.
    const raw = try env.executeWorkflow(DynamicFixtures.CallRawPassthrough, .{ endpoint, "raw-bytes-123" }, a, null);
    try testing.expectEqualStrings("enc=binary/custom x-raw=preserved data=raw-bytes-123", raw);

    // Void input (`{}`) and absent payload (`!input.hasValue()`).
    try testing.expectEqualStrings("void-ok", try env.executeWorkflow(DynamicFixtures.CallVoidInput, .{ endpoint, "void-input" }, a, null));
    try testing.expectEqualStrings("absent-ok", try env.executeWorkflow(DynamicFixtures.CallVoidInput, .{ endpoint, "absent-input" }, a, null));

    // ctx.fail: operation failure, not retried.
    const failed = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.SyncHandler.service_name, "dyn-fail", "item" }, a, null);
    try testing.expect(std.mem.startsWith(u8, failed, "failed: "));
    try expectContains(failed, "dynamic failure (dyn-fail): item [application DynamicFailure]");
    try testing.expectEqual(1, state.fail_calls.load(.monotonic));

    // ctx.failCanceled: operation canceled, not retried.
    const canceled = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.SyncHandler.service_name, "dyn-cancel", "x" }, a, null);
    try testing.expect(std.mem.startsWith(u8, canceled, "failed: "));
    try expectContains(canceled, "canceled in dyn-cancel [canceled_failure_info]");
    try testing.expectEqual(1, state.cancel_calls.load(.monotonic));

    // ctx.handlerError non-retryable: fails once.
    const refused = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.SyncHandler.service_name, "dyn-non-retryable", "x" }, a, null);
    try testing.expect(std.mem.startsWith(u8, refused, "failed: "));
    try expectContains(refused, "refused in dyn-non-retryable [handler INTERNAL]");
    try testing.expectEqual(1, state.non_retryable_calls.load(.monotonic));

    // ctx.handlerError retryable: retried until attempt 2 succeeds.
    const retried = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.SyncHandler.service_name, "dyn-retryable", "ok" }, a, null);
    try testing.expectEqualStrings("ok on attempt 2", retried);
    try testing.expectEqual(2, state.retryable_calls.load(.monotonic));

    // Plain Zig errors surface the runtime operation name in the failure message.
    const plain_invalid = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.SyncHandler.service_name, "dyn-plain-invalid", "x" }, a, null);
    try testing.expect(std.mem.startsWith(u8, plain_invalid, "failed: "));
    try expectContains(plain_invalid, "nexus operation \"dyn-plain-invalid\" of service \"zig-dynamic-sync-service\" failed: InvalidOptions [handler INTERNAL]");
    try testing.expectEqual(1, state.plain_error_calls.load(.monotonic));

    const plain_nf = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.SyncHandler.service_name, "dyn-plain-not-found", "x" }, a, null);
    try testing.expect(std.mem.startsWith(u8, plain_nf, "failed: "));
    try expectContains(plain_nf, "nexus operation \"dyn-plain-not-found\" of service \"zig-dynamic-sync-service\" failed: NotFound [handler NOT_FOUND]");
}

test "nexus: dynamic workflow-run operations complete with links and cancel via t=1 tokens" {
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    inline for (.{ DynamicFixtures.CallAsyncWithToken, DynamicFixtures.CancelDynamic, GreetWorkflow, HoldWorkflow }) |W| try env.registerWorkflow(W);
    try env.registerNexusService(DynamicFixtures.AsyncHandler);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-dyn-wf");
    try env.createNexusEndpoint(endpoint, .{});

    // DynamicResult.startWorkflow with explicit ID: verify t=1 token and bidirectional links.
    {
        var r = try env.startWorkflow(DynamicFixtures.CallAsyncWithToken, .{}, .{ endpoint, DynamicFixtures.AsyncHandler.service_name, "wf-typed", "Zig" });
        defer r.deinit();
        const parts = try env.getResult(DynamicFixtures.CallAsyncWithToken, &r, a, null);
        try testing.expectEqualStrings("Hello, Zig", parts.result);
        try testing.expectEqual(@as(i64, 1), try DynamicFixtures.tokenType(a, parts.token));

        const handler_desc = try env.client.describeWorkflow(a, "dyn-greet-Zig", "");
        const caller_history = try env.client.fetchHistory(a, r.id, r.run_id);
        var forward_linked = false;
        for (caller_history.events.items) |event| {
            if (event.event_type != .EVENT_TYPE_NEXUS_OPERATION_STARTED) continue;
            try testing.expectEqual(1, event.links.items.len);
            const link = event.links.items[0].variant.?.workflow_event;
            try testing.expectEqualStrings("default", link.namespace);
            try testing.expectEqualStrings("dyn-greet-Zig", link.workflow_id);
            try testing.expectEqualStrings(handler_desc.run_id, link.run_id);
            forward_linked = true;
        }
        try testing.expect(forward_linked);

        // The backing workflow's completion callback carries the link back to the caller's scheduling event.
        const raw_desc = try env.client.callService(.workflow, "DescribeWorkflowExecution", a, .{
            .namespace = "default",
            .execution = .{ .workflow_id = "dyn-greet-Zig", .run_id = handler_desc.run_id },
        }, null);
        try testing.expectEqual(1, raw_desc.callbacks.items.len);
        const callback = raw_desc.callbacks.items[0].callback.?;
        try testing.expectEqual(1, callback.links.items.len);
        const back = callback.links.items[0].variant.?.workflow_event;
        try testing.expectEqualStrings(r.id, back.workflow_id);
        try testing.expectEqual(EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, back.reference.?.event_ref.event_type);
    }

    // Default ID / task queue via startWorkflow, startWorkflowByName, and raw payload args.
    for ([_][]const u8{ "wf-default", "wf-by-name", "wf-raw-args" }, [_][]const u8{ "Default", "ByName", "Raw" }) |op, name| {
        var r = try env.startWorkflow(DynamicFixtures.CallAsyncWithToken, .{}, .{ endpoint, DynamicFixtures.AsyncHandler.service_name, op, name });
        defer r.deinit();
        const parts = try env.getResult(DynamicFixtures.CallAsyncWithToken, &r, a, null);
        try testing.expectEqualStrings(try a.print("Hello, {s}", .{name}), parts.result);
        try testing.expectEqual(@as(i64, 1), try DynamicFixtures.tokenType(a, parts.token));

        const history = try env.client.fetchHistory(a, r.id, r.run_id);
        for (history.events.items) |event| {
            if (event.event_type != .EVENT_TYPE_NEXUS_OPERATION_STARTED) continue;
            const link = event.links.items[0].variant.?.workflow_event;
            const desc = try env.client.describeWorkflow(a, link.workflow_id, link.run_id);
            try testing.expectEqualStrings(env.task_queue, desc.task_queue);
        }
    }

    // Canceling a running workflow-backed dynamic operation cancels the backing workflow and completes caller as canceled.
    {
        const hold_id = try uniqueName(a, "dyn-hold");
        var r = try env.startWorkflow(DynamicFixtures.CancelDynamic, .{}, .{ endpoint, "wf-hold", hold_id, false });
        defer r.deinit();
        _ = try waitForEvent(&env.client, r.id, r.run_id, .EVENT_TYPE_NEXUS_OPERATION_STARTED);
        _ = try waitForEvent(&env.client, hold_id, "", .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED);
        try testing.expectEqual(client_mod.WorkflowExecutionStatus.running, (try env.client.describeWorkflow(a, r.id, r.run_id)).status);
        try env.client.signalWorkflow(Release, hold_id, "", .{});
        const result = try env.getResult(DynamicFixtures.CancelDynamic, &r, a, null);
        try testing.expect(std.mem.startsWith(u8, result, "failed: "));
        try expectContains(result, "[canceled_failure_info]");
        var held = try env.client.getWorkflow([]const u8, hold_id, "");
        defer held.deinit();
        try testing.expectError(error.WorkflowCanceled, held.get(a));
    }
}

test "nexus: dynamic activity-run operations complete with links, propagate failures, and cancel via t=2 tokens" {
    ActivityFixtures.reset();
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &(testing_mod.DevServer.standalone_activity_args ++ testing_mod.DevServer.activity_callback_args) },
    });
    defer env.deinit();
    inline for (.{ CallService, DynamicFixtures.CallAsyncWithToken, DynamicFixtures.CancelDynamic }) |W| try env.registerWorkflow(W);
    inline for (.{ ActivityFixtures.Compose, ActivityFixtures.Refuse, ActivityFixtures.Beat }) |A| try env.registerActivity(A);
    try env.registerNexusService(DynamicFixtures.AsyncHandler);
    env.worker.options.default_heartbeat_throttle_interval = .fromMilliseconds(100);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-dyn-act");
    try env.createNexusEndpoint(endpoint, .{});

    // DynamicResult.startActivity: completion, t=2 token, and bidirectional links to the standalone activity.
    {
        const name = try uniqueName(a, "Zig");
        var r = try env.startWorkflow(DynamicFixtures.CallAsyncWithToken, .{}, .{ endpoint, DynamicFixtures.AsyncHandler.service_name, "act-typed", name });
        defer r.deinit();
        const parts = try env.getResult(DynamicFixtures.CallAsyncWithToken, &r, a, null);
        try testing.expectEqualStrings(try a.print("Hello, {s}!", .{name}), parts.result);
        try testing.expectEqual(@as(i64, 2), try DynamicFixtures.tokenType(a, parts.token));

        const activity_id = try a.print("dyn-compose-{s}", .{name});
        var handle = try env.client.getActivityHandle([]const u8, activity_id, "");
        defer handle.deinit();
        const described = try handle.describe(a);
        try testing.expectEqualStrings(env.task_queue, described.task_queue);

        const history = try env.client.fetchHistory(a, r.id, r.run_id);
        var linked = false;
        for (history.events.items) |event| {
            if (event.event_type != .EVENT_TYPE_NEXUS_OPERATION_STARTED) continue;
            try testing.expectEqual(1, event.links.items.len);
            const link = event.links.items[0].variant.?.activity;
            try testing.expectEqualStrings("default", link.namespace);
            try testing.expectEqualStrings(activity_id, link.activity_id);
            try testing.expectEqualStrings(described.run_id, link.run_id);
            linked = true;
        }
        try testing.expect(linked);

        const raw = try env.client.callService(.workflow, "DescribeActivityExecution", a, .{ .namespace = "default", .activity_id = activity_id }, null);
        try testing.expectEqual(1, raw.callbacks.items.len);
        const callback = raw.callbacks.items[0].info.?.callback.?;
        try testing.expectEqual(1, callback.links.items.len);
        const back = callback.links.items[0].variant.?.workflow_event;
        try testing.expectEqualStrings(r.id, back.workflow_id);
        try testing.expectEqual(EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, back.reference.?.event_ref.event_type);
    }

    // DynamicResult.startActivityByName with default ID and task queue.
    {
        const name = try uniqueName(a, "ByName");
        var r = try env.startWorkflow(DynamicFixtures.CallAsyncWithToken, .{}, .{ endpoint, DynamicFixtures.AsyncHandler.service_name, "act-by-name", name });
        defer r.deinit();
        const parts = try env.getResult(DynamicFixtures.CallAsyncWithToken, &r, a, null);
        try testing.expectEqualStrings(try a.print("Hello, {s}!", .{name}), parts.result);
        try testing.expectEqual(@as(i64, 2), try DynamicFixtures.tokenType(a, parts.token));

        const history = try env.client.fetchHistory(a, r.id, r.run_id);
        for (history.events.items) |event| {
            if (event.event_type != .EVENT_TYPE_NEXUS_OPERATION_STARTED) continue;
            const link = event.links.items[0].variant.?.activity;
            var handle = try env.client.getActivityHandle([]const u8, link.activity_id, link.run_id);
            defer handle.deinit();
            try testing.expectEqualStrings(env.task_queue, (try handle.describe(a)).task_queue);
        }
    }

    // Activity failure propagation.
    {
        const refused = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.AsyncHandler.service_name, "act-refuse", "Zig" }, a, null);
        try testing.expect(std.mem.startsWith(u8, refused, "failed: "));
        try expectContains(refused, "no greeting for Zig [application NoGreeting]");
    }

    // Canceling a heartbeating activity-backed dynamic operation cancels the activity via its t=2 token.
    {
        var r = try env.startWorkflow(DynamicFixtures.CancelDynamic, .{}, .{ endpoint, "act-beat", "beat", true });
        defer r.deinit();
        try waitFor(&ActivityFixtures.beat_entered);
        try env.client.signalWorkflow(CancelNow, r.id, r.run_id, .{});
        const result = try env.getResult(DynamicFixtures.CancelDynamic, &r, a, null);
        try testing.expect(std.mem.startsWith(u8, result, "failed: "));
        try expectContains(result, "[canceled_failure_info]");
        try testing.expect(ActivityFixtures.beat_canceled.isSet());
    }
}

test "nexus: dynamic handlers deliver deduplicated signals with links across retries for sync, workflow, and activity results" {
    var state: DynamicFixtures.SignalState = .{};
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &(testing_mod.DevServer.standalone_activity_args ++ testing_mod.DevServer.activity_callback_args ++ testing_mod.DevServer.signal_link_args) },
    });
    defer env.deinit();
    // Runs before `env.deinit()` so an early failure never leaves `GatedCompose` blocked during shutdown.
    defer state.act_release.set(testing.io);
    inline for (.{ CallService, PingTarget, HoldWorkflow }) |W| try env.registerWorkflow(W);
    try env.registerActivityWith(DynamicFixtures.GatedCompose, &state);
    try env.registerNexusServiceWith(DynamicFixtures.SignalHandler, &state);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-dyn-signal");
    try env.createNexusEndpoint(endpoint, .{});

    // 1. signalWorkflow + .sync across a retry.
    {
        const target = try uniqueName(a, "dyn-ping-sync");
        var t = try env.startWorkflow(PingTarget, .{ .id = target }, .{});
        defer t.deinit();
        var r = try env.startWorkflow(CallService, .{}, .{ endpoint, DynamicFixtures.SignalHandler.service_name, "sig-sync", target });
        defer r.deinit();
        try testing.expectEqualStrings("signaled sync on attempt 2", try env.getResult(CallService, &r, a, null));
        try testing.expectEqual(2, state.sig_sync_calls.load(.monotonic));

        var sig_back_linked = false;
        for ((try env.client.fetchHistory(a, target, "")).events.items) |event| {
            if (event.event_type != .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) continue;
            try testing.expectEqual(1, event.links.items.len);
            const back = event.links.items[0].variant.?.workflow_event;
            try testing.expectEqualStrings(r.id, back.workflow_id);
            try testing.expectEqual(EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, back.reference.?.event_ref.event_type);
            sig_back_linked = true;
        }
        try testing.expect(sig_back_linked);
        try testing.expectEqual(1, DynamicFixtures.countWorkflowLinks(try env.client.fetchHistory(a, r.id, r.run_id), .EVENT_TYPE_NEXUS_OPERATION_COMPLETED, target));

        try env.client.signalWorkflow(Release, target, "", .{});
        try testing.expectEqualStrings("pings=1", try env.getResult(PingTarget, &t, a, null));
    }

    // 2. signalWithStartWorkflow + .sync across a retry.
    {
        const id = try uniqueName(a, "dyn-ping-sws");
        const server_version = try std.SemanticVersion.parse((try env.client.callService(.workflow, "GetSystemInfo", a, .{}, null)).server_version);
        const retry_reports_started = server_version.major > 1 or (server_version.major == 1 and server_version.minor >= 33);
        var r = try env.startWorkflow(CallService, .{}, .{ endpoint, DynamicFixtures.SignalHandler.service_name, "sig-with-start", id });
        defer r.deinit();
        const result = try env.getResult(CallService, &r, a, null);
        const started_run = try env.client.describeWorkflow(a, id, "");
        try testing.expectEqualStrings(try a.print("started={} run={s} on attempt 2", .{ retry_reports_started, started_run.run_id }), result);
        try testing.expectEqual(2, state.sig_sws_calls.load(.monotonic));
        try testing.expectEqual(1, DynamicFixtures.countWorkflowLinks(try env.client.fetchHistory(a, r.id, r.run_id), .EVENT_TYPE_NEXUS_OPERATION_COMPLETED, id));

        try env.client.signalWorkflow(Release, id, "", .{});
        var started_wf = try env.client.getWorkflow([]const u8, id, "");
        defer started_wf.deinit();
        try testing.expectEqualStrings("pings=1", try started_wf.get(a));
    }

    // 3. signalWorkflow + .workflow async result across a retry: started event links to both workflow and signal.
    {
        const target = try uniqueName(a, "dyn-ping-wf");
        const started_wf_id = try a.print("dyn-sig-wf-{s}", .{target});
        var t = try env.startWorkflow(PingTarget, .{ .id = target }, .{});
        defer t.deinit();
        var r = try env.startWorkflow(CallService, .{}, .{ endpoint, DynamicFixtures.SignalHandler.service_name, "sig-and-wf", target });
        defer r.deinit();
        // Release the backing HoldWorkflow only after NEXUS_OPERATION_STARTED is recorded from
        // the start response, so its completion callback cannot race ahead and omit the signal link.
        _ = try waitForEvent(&env.client, r.id, r.run_id, .EVENT_TYPE_NEXUS_OPERATION_STARTED);
        try env.client.signalWorkflow(Release, started_wf_id, "", .{});
        try testing.expectEqualStrings(try a.print("released {s}", .{target}), try env.getResult(CallService, &r, a, null));
        try testing.expectEqual(2, state.sig_wf_calls.load(.monotonic));

        const history = try env.client.fetchHistory(a, r.id, r.run_id);
        try testing.expectEqual(1, DynamicFixtures.countWorkflowLinks(history, .EVENT_TYPE_NEXUS_OPERATION_STARTED, started_wf_id));
        try testing.expectEqual(1, DynamicFixtures.countWorkflowLinks(history, .EVENT_TYPE_NEXUS_OPERATION_STARTED, target));

        try env.client.signalWorkflow(Release, target, "", .{});
        try testing.expectEqualStrings("pings=1", try env.getResult(PingTarget, &t, a, null));
    }

    // 4. signalWorkflow + .activity async result across a retry: started event links to both activity and signal.
    {
        const target = try uniqueName(a, "dyn-ping-act");
        const started_act_id = try a.print("dyn-sig-act-{s}", .{target});
        var t = try env.startWorkflow(PingTarget, .{ .id = target }, .{});
        defer t.deinit();
        var r = try env.startWorkflow(CallService, .{}, .{ endpoint, DynamicFixtures.SignalHandler.service_name, "sig-and-act", target });
        defer r.deinit();
        // Release GatedCompose only after NEXUS_OPERATION_STARTED is recorded from the start
        // response, so its completion callback cannot race ahead and omit the signal link.
        _ = try waitForEvent(&env.client, r.id, r.run_id, .EVENT_TYPE_NEXUS_OPERATION_STARTED);
        state.act_release.set(testing.io);
        try testing.expectEqualStrings(try a.print("Hello, {s}!", .{target}), try env.getResult(CallService, &r, a, null));
        try testing.expectEqual(2, state.sig_act_calls.load(.monotonic));

        const history = try env.client.fetchHistory(a, r.id, r.run_id);
        var saw_act_link = false;
        for (history.events.items) |event| {
            if (event.event_type != .EVENT_TYPE_NEXUS_OPERATION_STARTED) continue;
            for (event.links.items) |link| {
                const l = link.variant orelse continue;
                if (l == .activity and std.mem.eql(u8, l.activity.activity_id, started_act_id)) saw_act_link = true;
            }
        }
        try testing.expect(saw_act_link);
        try testing.expectEqual(1, DynamicFixtures.countWorkflowLinks(history, .EVENT_TYPE_NEXUS_OPERATION_STARTED, target));

        try env.client.signalWorkflow(Release, target, "", .{});
        try testing.expectEqualStrings("pings=1", try env.getResult(PingTarget, &t, a, null));
    }
}

test "nexus: dynamic sync, workflow, and activity operations carry runtime Nexus serialization context, decode under EndpointKeyCodec, and replay cleanly" {
    var recording: NexusRecordingCodec = .{};
    defer recording.deinit();
    const codecs = [_]converter.PayloadCodec{ recording.codec(), EndpointKeyCodec.codec() };
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .codecs = &codecs,
        .dev_server = .{
            .cli_version = testing_mod.DevServer.nexus_context_cli_version,
            .extra_args = &(testing_mod.DevServer.standalone_activity_args ++ testing_mod.DevServer.activity_callback_args),
        },
    });
    defer env.deinit();
    inline for (.{ CallService, GreetWorkflow }) |W| try env.registerWorkflow(W);
    try env.registerActivity(ActivityFixtures.Contextual);
    try env.registerNexusService(DynamicFixtures.AsyncHandler);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-dyn-ctx");
    try env.createNexusEndpoint(endpoint, .{});
    const svc = DynamicFixtures.AsyncHandler.service_name;

    // 1. Dynamic sync operation.
    {
        const val = try uniqueName(a, "Sync");
        var r = try env.startWorkflow(CallService, .{}, .{ endpoint, svc, "sync-echo", val });
        defer r.deinit();
        const out = try a.print("dyn-sync:{s}", .{val});
        try testing.expectEqualStrings(out, try env.getResult(CallService, &r, a, null));
        try testing.expect((try recording.count(true, val, endpoint, svc, "sync-echo", &.{r.id})).nexus >= 1);
        try testing.expect((try recording.count(false, val, endpoint, svc, "sync-echo", &.{r.id})).nexus >= 1);
        try testing.expect((try recording.count(true, out, endpoint, svc, "sync-echo", &.{r.id})).nexus >= 1);
        try testing.expect((try recording.count(false, out, endpoint, svc, "sync-echo", &.{r.id})).nexus >= 1);
        try testing.expect(try readHistoryByEvent(&env.client, r.id, r.run_id) > 0);
        try env.replayRun(r.id, r.run_id);
    }

    // 2. Dynamic workflow-run operation.
    {
        const name = try uniqueName(a, "Wf");
        var r = try env.startWorkflow(CallService, .{}, .{ endpoint, svc, "wf-typed", name });
        defer r.deinit();
        const out = try a.print("Hello, {s}", .{name});
        try testing.expectEqualStrings(out, try env.getResult(CallService, &r, a, null));
        const greet_id = try a.print("dyn-greet-{s}", .{name});
        const own = [_][]const u8{ r.id, greet_id };
        try testing.expect((try recording.count(true, name, endpoint, svc, "wf-typed", &own)).nexus >= 1);
        try testing.expect((try recording.count(false, name, endpoint, svc, "wf-typed", &own)).nexus >= 1);
        try testing.expect((try recording.count(true, out, endpoint, svc, "wf-typed", &.{r.id})).nexus >= 1);
        try testing.expect((try recording.count(false, out, endpoint, svc, "wf-typed", &own)).nexus >= 1);
        try testing.expect(try readHistoryByEvent(&env.client, r.id, r.run_id) > 0);
        try testing.expect(try readHistoryByEvent(&env.client, greet_id, "") > 0);
        var greeted = try env.client.getWorkflow([]const u8, greet_id, "");
        defer greeted.deinit();
        try testing.expectEqualStrings(out, try greeted.get(a));
        try env.replayRun(greet_id, "");
        try env.replayRun(r.id, r.run_id);
    }

    // 3. Dynamic activity-run operation.
    {
        const name = try uniqueName(a, "Act");
        var r = try env.startWorkflow(CallService, .{}, .{ endpoint, svc, "act-contextual", name });
        defer r.deinit();
        const out = try a.print("{s} {s} {s}/act-contextual", .{ name, endpoint, svc });
        try testing.expectEqualStrings(out, try env.getResult(CallService, &r, a, null));
        // The standalone activity's own StartActivityExecution input encode/decode has an empty
        // workflow_id, whereas the caller workflow carries r.id.
        const own = [_][]const u8{ r.id, "" };
        try testing.expect((try recording.count(true, name, endpoint, svc, "act-contextual", &own)).nexus >= 1);
        try testing.expect((try recording.count(false, name, endpoint, svc, "act-contextual", &own)).nexus >= 1);
        try testing.expect((try recording.count(true, out, endpoint, svc, "act-contextual", &.{r.id})).nexus >= 1);
        try testing.expect((try recording.count(false, out, endpoint, svc, "act-contextual", &.{r.id})).nexus >= 1);
        const beat = try recording.count(true, try a.print("beat {s}", .{name}), endpoint, svc, "act-contextual", &.{});
        try testing.expect(beat.nexus >= 1);
        try testing.expectEqual(0, beat.other);
        try testing.expect(try readHistoryByEvent(&env.client, r.id, r.run_id) > 0);
        try env.replayRun(r.id, r.run_id);
    }
}

test "nexus: dynamic inbound interceptors rewrite routing and outbound logger and metrics carry the runtime operation name" {
    var mixed_state: DynamicFixtures.MixedState = .{ .prefix = "ix" };
    var seen: Seen = .{};
    defer seen.arena.deinit();
    var recorder: testing_mod.MetricsRecorder = .init(testing.allocator);
    defer recorder.deinit();
    var dyn_ix: DynamicFixtures.DynamicInterceptor = .{ .seen = &seen };
    defer dyn_ix.deinit();
    const interceptors = [_]interceptor.Worker{interceptor.Worker.from(DynamicFixtures.DynamicInterceptor, &dyn_ix)};

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var endpoint: []const u8 = "";
    {
        const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
            .worker_interceptors = &interceptors,
            .logger = DynamicFixtures.outboundLogSink(&seen),
            .metrics = .{ .exporter = .{ .custom = recorder.handler() } },
        });
        defer env.deinit();
        inline for (.{ CallService, DynamicFixtures.CancelDynamic, HoldWorkflow }) |W| try env.registerWorkflow(W);
        try env.registerNexusServiceWith(DynamicFixtures.MixedHandler, &mixed_state);
        try env.registerNexusService(DynamicFixtures.AsyncHandler);
        endpoint = try uniqueName(a, "zig-dyn-ix");
        try env.createNexusEndpoint(endpoint, .{});

        // 1. Direct dynamic call: inbound sees wire op/payload & rewrites trace-id; outbound wraps logger & metrics.
        const direct = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.MixedService.service_name, "dyn-direct", "hello" }, a, null);
        try expectContains(direct, "ix/dynamic#1(static=0):hello op=zig-dynamic-mixed-service/dyn-direct");
        try expectContains(direct, "trace=abc+dyn ");
        try seen.expect("start zig-dynamic-mixed-service/dyn-direct payload=\"hello\"");
        try seen.expect("log dynamic handled svc=zig-dynamic-mixed-service op=dyn-direct dyn_out=yes");

        // 2. Inbound rewrites a static operation INTO the dynamic fallback.
        const into_dyn = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.MixedService.service_name, "static-echo", "reroute" }, a, null);
        try expectContains(into_dyn, "ix/dynamic#2(static=0):reroute op=zig-dynamic-mixed-service/rerouted-dynamic");
        try seen.expect("start zig-dynamic-mixed-service/static-echo payload=\"reroute\"");
        try testing.expectEqual(0, mixed_state.static_calls.load(.monotonic));
        try testing.expectEqual(2, mixed_state.dynamic_calls.load(.monotonic));

        // 3. Inbound rewrites an unmatched operation OUT OF the dynamic fallback into a static handler.
        const out_of_dyn = try env.executeWorkflow(CallService, .{ endpoint, DynamicFixtures.MixedService.service_name, "alias-static", "back" }, a, null);
        try testing.expectEqualStrings("ix/static#1:back op=zig-dynamic-mixed-service/static-echo", out_of_dyn);
        try seen.expect("start zig-dynamic-mixed-service/alias-static payload=\"back\"");
        try testing.expectEqual(1, mixed_state.static_calls.load(.monotonic));
        try testing.expectEqual(2, mixed_state.dynamic_calls.load(.monotonic));

        // 4. Inbound cancelOperation sees wire service/operation/token for a dynamic async operation.
        const hold_id = try uniqueName(a, "dyn-ix-hold");
        var r_cancel = try env.startWorkflow(DynamicFixtures.CancelDynamic, .{}, .{ endpoint, "wf-hold", hold_id, false });
        defer r_cancel.deinit();
        _ = try waitForEvent(&env.client, r_cancel.id, r_cancel.run_id, .EVENT_TYPE_NEXUS_OPERATION_STARTED);
        _ = try waitForEvent(&env.client, hold_id, "", .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED);
        try env.client.signalWorkflow(Release, hold_id, "", .{});
        const cancel_out = try env.getResult(DynamicFixtures.CancelDynamic, &r_cancel, a, null);
        try expectContains(cancel_out, "[canceled_failure_info]");
        try seen.expect(try a.print("start zig-dynamic-async-service/wf-hold payload=\"{s}\"", .{hold_id}));
        try seen.expect("cancel zig-dynamic-async-service/wf-hold token=true");
    }

    const calls = try recorder.recordsOf(a, "zig_dynamic_nexus_calls");
    try testing.expectEqual(2, calls.len);
    var saw_direct_metric = false;
    for (calls) |rec| {
        const op_attr = rec.get("nexus_operation") orelse continue;
        if (std.mem.eql(u8, op_attr.string, "dyn-direct")) {
            try testing.expectEqualStrings(DynamicFixtures.MixedService.service_name, rec.get("nexus_service").?.string);
            try testing.expectEqualStrings(endpoint, rec.get("nexus_endpoint").?.string);
            try testing.expectEqualStrings("yes", rec.get("dyn_interceptor").?.string);
            saw_direct_metric = true;
        }
    }
    try testing.expect(saw_direct_metric);
}

test "nexus: dynamic operations work via standalone client.executeNexusOperationByName" {
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try env.registerWorkflow(GreetWorkflow);
    try env.registerNexusService(DynamicFixtures.AsyncHandler);
    const endpoint = try uniqueName(a, "zig-dyn-standalone");
    try env.createNexusEndpoint(endpoint, .{});
    try env.startWorker();

    for (
        [_][]const u8{ "sync-echo", "wf-typed" },
        [_][]const u8{ "direct", "Standalone" },
        [_][]const u8{ "dyn-sync:direct", "Hello, Standalone" },
    ) |op, input, expected| {
        const op_id = try uniqueName(a, "standalone-dyn");
        var handle = try env.client.executeNexusOperationByName([]const u8, DynamicFixtures.AsyncHandler.service_name, op, .{
            .id = op_id,
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
        }, input);
        defer handle.deinit();
        try testing.expectEqualStrings(expected, try handle.get(a));
        const desc = try handle.describe(a);
        try testing.expectEqualStrings(op, desc.operation);
        try testing.expectEqualStrings(endpoint, desc.endpoint);
    }
}

// ---------------------------------------------------------------- standalone Nexus completion callbacks

const StandaloneCallbackFixtures = struct {
    const SourceCtx = struct {
        correlation_id: []const u8,
        tag: u32,
    };

    const FailWorkflow = workflow.Def("NexusTestStandaloneCbFail", failWorkflow);
    fn failWorkflow(ctx: *workflow.Context, reason: []const u8) ![]const u8 {
        const detail = try converter.toPayload(ctx.allocator(), reason);
        return ctx.fail(.{
            .message = try ctx.allocator().print("workflow failed: {s}", .{reason}),
            .type = "WorkflowBoom",
            .details = &.{detail},
            .non_retryable = true,
        });
    }

    const SyncEcho = nexus.OperationDef("cb-sync-echo", []const u8, []const u8);
    const SyncFail = nexus.OperationDef("cb-sync-fail", []const u8, []const u8);
    const WfGreet = nexus.OperationDef("cb-wf-greet", []const u8, []const u8);
    const WfFail = nexus.OperationDef("cb-wf-fail", []const u8, []const u8);
    const WfHold = nexus.OperationDef("cb-wf-hold", []const u8, []const u8);
    const SourceService = nexus.ServiceDef("zig-standalone-cb-source", .{ SyncEcho, SyncFail, WfGreet, WfFail, WfHold });

    const SourceState = struct {
        mutex: Io.Mutex = .init,
        arena: std.heap.ArenaAllocator = .init(testing.allocator),
        op_links: std.ArrayList(proto.temporal.api.common.v1.Link.NexusOperation) = .empty,

        fn deinit(s: *SourceState) void {
            s.arena.deinit();
        }

        fn recordLinks(s: *SourceState, links: []const nexus.Link) !void {
            s.mutex.lockUncancelable(testing.io);
            defer s.mutex.unlock(testing.io);
            const a = s.arena.allocator();
            for (links) |link| {
                const variant = link.variant orelse continue;
                switch (variant) {
                    .nexus_operation => |op| try s.op_links.append(a, .{
                        .namespace = try a.dupe(u8, op.namespace),
                        .operation_id = try a.dupe(u8, op.operation_id),
                        .run_id = try a.dupe(u8, op.run_id),
                    }),
                    else => {},
                }
            }
        }

        fn expectLink(s: *SourceState, namespace: []const u8, op_id: []const u8, run_id: []const u8) !void {
            s.mutex.lockUncancelable(testing.io);
            defer s.mutex.unlock(testing.io);
            try expectNexusOpLink(s.op_links.items, namespace, op_id, run_id);
        }

        fn syncEcho(s: *SourceState, ctx: *nexus.Context, input: []const u8) ![]const u8 {
            try s.recordLinks(ctx.info().links);
            return ctx.allocator().print("sync:{s}", .{input});
        }

        fn syncFail(s: *SourceState, ctx: *nexus.Context, input: []const u8) ![]const u8 {
            try s.recordLinks(ctx.info().links);
            const detail = try converter.toPayload(ctx.allocator(), input);
            return ctx.fail(.{
                .message = try ctx.allocator().print("sync failed: {s}", .{input}),
                .type = "SyncBoom",
                .details = &.{detail},
            });
        }

        fn wfGreet(s: *SourceState, ctx: *nexus.Context, name: []const u8) !nexus.WorkflowStart(GreetWorkflow) {
            try s.recordLinks(ctx.info().links);
            return .{ .options = .{ .id = try uniqueName(ctx.allocator(), "cb-greet") }, .args = .{name} };
        }

        fn wfFail(s: *SourceState, ctx: *nexus.Context, reason: []const u8) !nexus.WorkflowStart(FailWorkflow) {
            try s.recordLinks(ctx.info().links);
            return .{ .options = .{ .id = try uniqueName(ctx.allocator(), "cb-fail") }, .args = .{reason} };
        }

        fn wfHold(s: *SourceState, ctx: *nexus.Context, id: []const u8) !nexus.WorkflowStart(HoldWorkflow) {
            try s.recordLinks(ctx.info().links);
            return .{ .options = .{ .id = id }, .args = .{id} };
        }
    };

    const SourceHandler = nexus.ServiceHandler(SourceService, .{
        nexus.OperationHandler(SyncEcho, SourceState.syncEcho),
        nexus.OperationHandler(SyncFail, SourceState.syncFail),
        nexus.OperationHandler(WfGreet, SourceState.wfGreet),
        nexus.OperationHandler(WfFail, SourceState.wfFail),
        nexus.OperationHandler(WfHold, SourceState.wfHold),
    });

    /// Captures `Link.Callback` URLs logged when the server attaches a callback link to an
    /// `OnComplete` Nexus request (Temporal Server 1.33+ sends `Link.Callback` referencing
    /// `namespaces/<ns>/nexus-operations/<op-id>/<run-id>/callbacks/<cb-id>`, which
    /// `src/nexus/wire.zig` currently drops).
    const ObservedCallbackLinks = struct {
        mutex: Io.Mutex = .init,
        arena: std.heap.ArenaAllocator = .init(testing.allocator),
        urls: std.ArrayList([]const u8) = .empty,

        fn deinit(o: *ObservedCallbackLinks) void {
            o.arena.deinit();
        }

        fn sink(o: *ObservedCallbackLinks) log.Sink {
            return .{ .ptr = o, .vtable = &.{ .log = record } };
        }

        fn record(ptr: ?*anyopaque, _: log.Level, message: []const u8, fields: []const log.Field) void {
            if (!std.mem.eql(u8, message, "Dropping a link of the Nexus request that doesn't parse")) return;
            const o: *ObservedCallbackLinks = @ptrCast(@alignCast(ptr.?));
            var link_type: []const u8 = "";
            var url: []const u8 = "";
            for (fields) |f| {
                if (std.mem.eql(u8, f.key, "Type")) link_type = f.value;
                if (std.mem.eql(u8, f.key, "Url")) url = f.value;
            }
            if (!std.mem.eql(u8, link_type, "temporal.api.common.v1.Link.Callback") or url.len == 0) return;
            o.mutex.lockUncancelable(testing.io);
            defer o.mutex.unlock(testing.io);
            const duped = o.arena.allocator().dupe(u8, url) catch return;
            o.urls.append(o.arena.allocator(), duped) catch {
                // void recorder; missing entries fail test assertions
            };
        }

        fn hasForOperation(o: *ObservedCallbackLinks, a: std.mem.Allocator, namespace: []const u8, op_id: []const u8, run_id: []const u8) !bool {
            const prefix = try a.print("temporal:///namespaces/{s}/nexus-operations/{s}/{s}/callbacks/", .{ namespace, op_id, run_id });
            o.mutex.lockUncancelable(testing.io);
            defer o.mutex.unlock(testing.io);
            for (o.urls.items) |url| {
                if (std.mem.startsWith(u8, url, prefix)) return true;
            }
            return false;
        }
    };

    const OnCompleteTyped = nexus.OperationDef("on-complete-typed", nexus.OnCompleteRequest([]const u8, SourceCtx), nexus.OnCompleteResponse);
    const OnCompleteVoid = nexus.OperationDef("on-complete-void", nexus.OnCompleteRequest(void, void), nexus.OnCompleteResponse);
    const OnCompleteSignal = nexus.OperationDef("on-complete-signal", nexus.OnCompleteRequest([]const u8, []const u8), nexus.OnCompleteResponse);
    const OnCompleteSignalWithStart = nexus.OperationDef("on-complete-sws", nexus.OnCompleteRequest([]const u8, []const u8), nexus.OnCompleteResponse);
    const OnCompleteFlaky = nexus.OperationDef("on-complete-flaky", nexus.OnCompleteRequest([]const u8, []const u8), nexus.OnCompleteResponse);
    const OnCompletePermFail = nexus.OperationDef("on-complete-perm-fail", nexus.OnCompleteRequest([]const u8, void), nexus.OnCompleteResponse);
    const CallbackService = nexus.ServiceDef("zig-standalone-cb-handler", .{
        OnCompleteTyped,
        OnCompleteVoid,
        OnCompleteSignal,
        OnCompleteSignalWithStart,
        OnCompleteFlaky,
        OnCompletePermFail,
    });

    const RecordedDelivery = struct {
        is_success: bool,
        success_value: []const u8 = "",
        failure_message: []const u8 = "",
        failure_stack: []const u8 = "",
        failure_type: []const u8 = "",
        failure_detail: []const u8 = "",
        source_context: ?SourceCtx = null,
        nexus_links: []const proto.temporal.api.common.v1.Link.NexusOperation = &.{},
    };

    const CallbackState = struct {
        mutex: Io.Mutex = .init,
        arena: std.heap.ArenaAllocator = .init(testing.allocator),
        deliveries: std.ArrayList(RecordedDelivery) = .empty,
        delivery_events: [8]Io.Event = @splat(.unset),
        void_event: Io.Event = .unset,
        void_was_success: std.atomic.Value(bool) = .init(false),
        signal_event: Io.Event = .unset,
        sws_event: Io.Event = .unset,
        sws_started: std.atomic.Value(bool) = .init(false),
        flaky_calls: std.atomic.Value(u32) = .init(0),
        flaky_attempt1_done: Io.Event = .unset,
        flaky_attempt2_entered: Io.Event = .unset,
        flaky_allow_attempt2: Io.Event = .unset,
        flaky_succeeded: Io.Event = .unset,
        perm_fail_calls: std.atomic.Value(u32) = .init(0),
        perm_fail_done: Io.Event = .unset,

        fn deinit(s: *CallbackState) void {
            s.arena.deinit();
        }

        fn waitForDelivery(s: *CallbackState, index: usize) !RecordedDelivery {
            try waitFor(&s.delivery_events[index]);
            s.mutex.lockUncancelable(testing.io);
            defer s.mutex.unlock(testing.io);
            return s.deliveries.items[index];
        }

        fn copyNexusLinks(a: std.mem.Allocator, links: []const nexus.Link) ![]const proto.temporal.api.common.v1.Link.NexusOperation {
            var out: std.ArrayList(proto.temporal.api.common.v1.Link.NexusOperation) = .empty;
            for (links) |link| {
                const variant = link.variant orelse continue;
                switch (variant) {
                    .nexus_operation => |op| try out.append(a, .{
                        .namespace = try a.dupe(u8, op.namespace),
                        .operation_id = try a.dupe(u8, op.operation_id),
                        .run_id = try a.dupe(u8, op.run_id),
                    }),
                    else => {},
                }
            }
            return out.items;
        }

        fn onTyped(s: *CallbackState, ctx: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, SourceCtx)) !void {
            s.mutex.lockUncancelable(testing.io);
            defer s.mutex.unlock(testing.io);
            const a = s.arena.allocator();
            var rec: RecordedDelivery = .{
                .is_success = req.result == .success,
                .nexus_links = try copyNexusLinks(a, ctx.info().links),
            };
            if (req.source_context) |sc| {
                rec.source_context = .{
                    .correlation_id = try a.dupe(u8, sc.correlation_id),
                    .tag = sc.tag,
                };
            }
            switch (req.result) {
                .success => |v| rec.success_value = try a.dupe(u8, v),
                .failure => |f| {
                    rec.failure_message = try a.dupe(u8, f.message);
                    rec.failure_stack = try a.dupe(u8, f.stack_trace);
                    var it: ?*const failure_mod.Failure = &f;
                    while (it) |cur| : (it = cur.cause) {
                        if (cur.failure_info) |info| switch (info) {
                            .application_failure_info => |app| {
                                if (rec.failure_type.len == 0) rec.failure_type = try a.dupe(u8, app.type);
                                if (rec.failure_detail.len == 0) if (app.details) |details| if (details.payloads.items.len > 0) {
                                    rec.failure_detail = try converter.fromPayload([]const u8, a, details.payloads.items[0]);
                                };
                            },
                            else => {},
                        };
                    }
                },
            }
            const idx = s.deliveries.items.len;
            try s.deliveries.append(a, rec);
            if (idx < s.delivery_events.len) s.delivery_events[idx].set(testing.io);
        }

        fn onVoid(s: *CallbackState, _: *nexus.Context, req: nexus.OnCompleteRequest(void, void)) void {
            const sc: void = req.source_context;
            _ = sc;
            switch (req.result) {
                .success => |v| {
                    const out: void = v;
                    _ = out;
                    s.void_was_success.store(true, .release);
                },
                .failure => s.void_was_success.store(false, .release),
            }
            s.void_event.set(testing.io);
        }

        fn onSignal(s: *CallbackState, ctx: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, []const u8)) !nexus.OnCompleteResponse {
            const target_id = req.source_context orelse return ctx.handlerError(.{
                .type = .bad_request,
                .message = "missing target workflow ID in source_context",
                .retry = .non_retryable,
            });
            const value = switch (req.result) {
                .success => |v| v,
                .failure => |f| f.message,
            };
            try ctx.signalWorkflow(Ping, target_id, "", .{value});
            s.signal_event.set(testing.io);
            return .{};
        }

        fn onSignalWithStart(s: *CallbackState, ctx: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, []const u8)) !nexus.OnCompleteResponse {
            const target_id = req.source_context orelse return ctx.handlerError(.{
                .type = .bad_request,
                .message = "missing target workflow ID in source_context",
                .retry = .non_retryable,
            });
            const value = switch (req.result) {
                .success => |v| v,
                .failure => |f| f.message,
            };
            const r = try ctx.signalWithStartWorkflow(PingTarget, .{ .id = target_id }, .{}, Ping, .{value});
            s.sws_started.store(r.started, .release);
            s.sws_event.set(testing.io);
            return .{};
        }

        fn onFlaky(s: *CallbackState, ctx: *nexus.Context, _: nexus.OnCompleteRequest([]const u8, []const u8)) !void {
            const attempt = s.flaky_calls.fetchAdd(1, .acq_rel) + 1;
            if (attempt == 1) {
                defer s.flaky_attempt1_done.set(testing.io);
                return ctx.handlerError(.{
                    .type = .unavailable,
                    .message = "callback temporarily unavailable",
                });
            }
            s.flaky_attempt2_entered.set(testing.io);
            try s.flaky_allow_attempt2.waitTimeout(ctx.io(), .{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } });
            s.flaky_succeeded.set(testing.io);
        }

        fn onPermFail(s: *CallbackState, ctx: *nexus.Context, _: nexus.OnCompleteRequest([]const u8, void)) !void {
            _ = s.perm_fail_calls.fetchAdd(1, .acq_rel);
            defer s.perm_fail_done.set(testing.io);
            return ctx.handlerError(.{
                .type = .internal,
                .message = "permanent callback rejection",
                .retry = .non_retryable,
            });
        }
    };

    const CallbackHandler = nexus.ServiceHandler(CallbackService, .{
        nexus.OperationHandler(OnCompleteTyped, CallbackState.onTyped),
        nexus.OperationHandler(OnCompleteVoid, CallbackState.onVoid),
        nexus.OperationHandler(OnCompleteSignal, CallbackState.onSignal),
        nexus.OperationHandler(OnCompleteSignalWithStart, CallbackState.onSignalWithStart),
        nexus.OperationHandler(OnCompleteFlaky, CallbackState.onFlaky),
        nexus.OperationHandler(OnCompletePermFail, CallbackState.onPermFail),
    });

    const TaggingFailureConverter = struct {
        to_calls: std.atomic.Value(usize) = .init(0),
        from_calls: std.atomic.Value(usize) = .init(0),

        fn iface(self: *TaggingFailureConverter) converter.FailureConverter {
            return .{ .ptr = self, .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
        }

        fn toFailure(ptr: *anyopaque, a: std.mem.Allocator, _: *const converter.Context, _: ?anyerror, f: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            const self: *TaggingFailureConverter = @ptrCast(@alignCast(ptr));
            _ = self.to_calls.fetchAdd(1, .monotonic);
            var out = f;
            out.message = try a.print("[to]{s}", .{f.message});
            if (out.stack_trace.len == 0) out.stack_trace = "custom_converter.zig:42";
            return out;
        }

        fn fromFailure(ptr: *anyopaque, a: std.mem.Allocator, _: *const converter.Context, f: failure_mod.Failure) error{OutOfMemory}!failure_mod.Failure {
            const self: *TaggingFailureConverter = @ptrCast(@alignCast(ptr));
            _ = self.from_calls.fetchAdd(1, .monotonic);
            var out = f;
            out.message = try a.print("[from]{s}", .{f.message});
            return out;
        }
    };

    fn skipIfUnsupported(c: *client_mod.Client) !void {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var failure: ?client_mod.RpcFailure = null;
        _ = c.callService(.workflow, "CountNexusOperationExecutions", arena.allocator(), .{ .namespace = c.namespace }, &failure) catch |err| {
            const message = if (failure) |f| f.message else "";
            std.log.warn("skipping: the dev server doesn't offer standalone Nexus operations (CountNexusOperationExecutions returned {t}: {s})", .{ err, message });
            return error.SkipZigTest;
        };
    }

    fn awaitCallbackState(handle: anytype, a: std.mem.Allocator, expected_count: usize, want_state: client_mod.CallbackState) !client_mod.NexusOperationDescription {
        const deadline = Io.Timestamp.now(testing.io, .awake).addDuration(.fromSeconds(30));
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        while (Io.Timestamp.now(testing.io, .awake).nanoseconds < deadline.nanoseconds) {
            _ = scratch.reset(.retain_capacity);
            const desc = try handle.describe(scratch.allocator());
            if (desc.completion_callbacks.len >= expected_count) {
                var all_match = true;
                for (desc.completion_callbacks) |cb| {
                    if (cb.state != want_state) {
                        all_match = false;
                        break;
                    }
                }
                if (all_match) return handle.describe(a);
            }
            try testing.io.sleep(.fromMilliseconds(50), .awake);
        }
        const final_desc = try handle.describe(a);
        std.debug.print("timed out waiting for {d} completion callback(s) to reach state {s} on operation {s} (got {d} callback(s))\n", .{
            expected_count, want_state.name(), handle.id, final_desc.completion_callbacks.len,
        });
        return error.TestCallbackStateTimeout;
    }

    fn awaitLastAttemptFailure(handle: anytype, a: std.mem.Allocator) !client_mod.NexusCallbackInfo {
        const deadline = Io.Timestamp.now(testing.io, .awake).addDuration(.fromSeconds(30));
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        while (Io.Timestamp.now(testing.io, .awake).nanoseconds < deadline.nanoseconds) {
            _ = scratch.reset(.retain_capacity);
            const desc = try handle.describe(scratch.allocator());
            if (desc.completion_callbacks.len > 0 and desc.completion_callbacks[0].last_attempt_failure != null) {
                const full = try handle.describe(a);
                if (full.completion_callbacks.len > 0 and full.completion_callbacks[0].last_attempt_failure != null) {
                    return full.completion_callbacks[0];
                }
            }
            try testing.io.sleep(.fromMilliseconds(50), .awake);
        }
        std.debug.print("timed out waiting for last_attempt_failure on operation {s}\n", .{handle.id});
        return error.TestCallbackFailureTimeout;
    }

    fn awaitOperationStarted(handle: anytype) !void {
        const deadline = Io.Timestamp.now(testing.io, .awake).addDuration(.fromSeconds(30));
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        while (Io.Timestamp.now(testing.io, .awake).nanoseconds < deadline.nanoseconds) {
            _ = scratch.reset(.retain_capacity);
            const desc = try handle.describe(scratch.allocator());
            if (desc.operation_token.len > 0) return;
            try testing.io.sleep(.fromMilliseconds(50), .awake);
        }
        std.debug.print("timed out waiting for operation {s} to start\n", .{handle.id});
        return error.TestOperationNotStarted;
    }

    fn expectNexusOpLink(links: []const proto.temporal.api.common.v1.Link.NexusOperation, namespace: []const u8, op_id: []const u8, run_id: []const u8) !void {
        for (links) |l| {
            if (std.mem.eql(u8, l.namespace, namespace) and
                std.mem.eql(u8, l.operation_id, op_id) and
                (run_id.len == 0 or std.mem.eql(u8, l.run_id, run_id)))
            {
                return;
            }
        }
        std.debug.print("expected Link.NexusOperation({s}/{s}/{s}), got {d} link(s)\n", .{ namespace, op_id, run_id, links.len });
        return error.TestExpectedNexusOperationLink;
    }
    fn expectCallbackSourceLink(rec: RecordedDelivery, observed: *ObservedCallbackLinks, a: std.mem.Allocator, namespace: []const u8, op_id: []const u8, run_id: []const u8) !void {
        for (rec.nexus_links) |l| {
            if (std.mem.eql(u8, l.namespace, namespace) and
                std.mem.eql(u8, l.operation_id, op_id) and
                (run_id.len == 0 or std.mem.eql(u8, l.run_id, run_id)))
            {
                return;
            }
        }
        if (try observed.hasForOperation(a, namespace, op_id, run_id)) return;
        std.debug.print("expected OnComplete request link for {s}/{s}/{s}\n", .{ namespace, op_id, run_id });
        return error.TestExpectedCallbackLink;
    }

    fn expectCallbackResponseWorkflowLink(desc: client_mod.NexusOperationDescription, workflow_id: []const u8) !void {
        if (desc.completion_callbacks.len == 0) return error.TestExpectedCallbackLink;
        const info = desc.completion_callbacks[0].raw.info orelse return error.TestExpectedCallbackLink;
        const cb = info.callback orelse return error.TestExpectedCallbackLink;
        for (cb.links.items) |link| {
            const v = link.variant orelse continue;
            if (v == .workflow_event and std.mem.eql(u8, v.workflow_event.workflow_id, workflow_id)) return;
        }
        std.debug.print("expected workflow_event link to {s} in callback response links (got {d})\n", .{ workflow_id, cb.links.items.len });
        return error.TestExpectedCallbackLink;
    }
};

test "nexus: standalone Nexus completion callback delivers sync and workflow-run success and failure with source_context, links, and describe state" {
    var src_state: StandaloneCallbackFixtures.SourceState = .{};
    defer src_state.deinit();
    var cb_state: StandaloneCallbackFixtures.CallbackState = .{};
    defer cb_state.deinit();
    var cb_links: StandaloneCallbackFixtures.ObservedCallbackLinks = .{};
    defer cb_links.deinit();
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &testing_mod.DevServer.nexus_handler_callback_args },
        .logger = cb_links.sink(),
    });
    defer env.deinit();
    try StandaloneCallbackFixtures.skipIfUnsupported(&env.client);

    inline for (.{ GreetWorkflow, StandaloneCallbackFixtures.FailWorkflow }) |W| try env.registerWorkflow(W);
    try env.registerNexusServiceWith(StandaloneCallbackFixtures.SourceHandler, &src_state);
    try env.registerNexusServiceWith(StandaloneCallbackFixtures.CallbackHandler, &cb_state);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-cb-ep");
    try env.createNexusEndpoint(endpoint, .{});
    try env.startWorker();

    // 1. Synchronous success.
    {
        const src_ctx: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "corr-sync-ok", .tag = 1 };
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
            .task_queue = env.task_queue,
            .source_context = &src_ctx,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncEcho, .{
            .id = try uniqueName(a, "cb-sync-ok"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "hello");
        defer handle.deinit();
        try testing.expectEqualStrings("sync:hello", try handle.get(a));
        try src_state.expectLink("default", handle.id, handle.run_id);

        const rec = try cb_state.waitForDelivery(0);
        try testing.expect(rec.is_success);
        try testing.expectEqualStrings("sync:hello", rec.success_value);
        try testing.expectEqualStrings("corr-sync-ok", rec.source_context.?.correlation_id);
        try testing.expectEqual(@as(u32, 1), rec.source_context.?.tag);
        try StandaloneCallbackFixtures.expectCallbackSourceLink(rec, &cb_links, a, "default", handle.id, handle.run_id);

        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try testing.expectEqual(@as(usize, 1), desc.completion_callbacks.len);
        const info = desc.completion_callbacks[0];
        try testing.expectEqual(client_mod.CallbackState.succeeded, info.state);
        try testing.expect(info.attempt >= 1);
        try testing.expect(info.registration_time != null);
        try testing.expect(info.last_attempt_complete_time != null);
        try testing.expect(info.last_attempt_failure == null);
    }

    // 2. Synchronous failure.
    {
        const src_ctx: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "corr-sync-fail", .tag = 2 };
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
            .task_queue = env.task_queue,
            .source_context = &src_ctx,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncFail, .{
            .id = try uniqueName(a, "cb-sync-fail"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "bad-item");
        defer handle.deinit();
        try testing.expectError(error.NexusOperationFailed, handle.get(a));
        try src_state.expectLink("default", handle.id, handle.run_id);

        const rec = try cb_state.waitForDelivery(1);
        try testing.expect(!rec.is_success);
        try expectContains(rec.failure_message, "sync failed: bad-item");
        try testing.expectEqualStrings("SyncBoom", rec.failure_type);
        try testing.expectEqualStrings("bad-item", rec.failure_detail);
        try testing.expectEqualStrings("corr-sync-fail", rec.source_context.?.correlation_id);
        try testing.expectEqual(@as(u32, 2), rec.source_context.?.tag);
        try StandaloneCallbackFixtures.expectCallbackSourceLink(rec, &cb_links, a, "default", handle.id, handle.run_id);

        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try testing.expectEqual(client_mod.CallbackState.succeeded, desc.completion_callbacks[0].state);
        try testing.expect(desc.completion_callbacks[0].attempt >= 1);
        try testing.expect(desc.completion_callbacks[0].registration_time != null);
        try testing.expect(desc.completion_callbacks[0].last_attempt_complete_time != null);
    }

    // 3. Workflow-run success.
    {
        const src_ctx: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "corr-wf-ok", .tag = 3 };
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
            .task_queue = env.task_queue,
            .source_context = &src_ctx,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.WfGreet, .{
            .id = try uniqueName(a, "cb-wf-ok"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "Zig");
        defer handle.deinit();
        try testing.expectEqualStrings("Hello, Zig", try handle.get(a));
        try src_state.expectLink("default", handle.id, handle.run_id);

        const rec = try cb_state.waitForDelivery(2);
        try testing.expect(rec.is_success);
        try testing.expectEqualStrings("Hello, Zig", rec.success_value);
        try testing.expectEqualStrings("corr-wf-ok", rec.source_context.?.correlation_id);
        try testing.expectEqual(@as(u32, 3), rec.source_context.?.tag);
        try StandaloneCallbackFixtures.expectCallbackSourceLink(rec, &cb_links, a, "default", handle.id, handle.run_id);

        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try testing.expectEqual(client_mod.CallbackState.succeeded, desc.completion_callbacks[0].state);
        try testing.expect(desc.completion_callbacks[0].attempt >= 1);
        try testing.expect(desc.completion_callbacks[0].registration_time != null);
        try testing.expect(desc.completion_callbacks[0].last_attempt_complete_time != null);
    }

    // 4. Workflow-run failure.
    {
        const src_ctx: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "corr-wf-fail", .tag = 4 };
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
            .task_queue = env.task_queue,
            .source_context = &src_ctx,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.WfFail, .{
            .id = try uniqueName(a, "cb-wf-fail"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "wf-bad");
        defer handle.deinit();
        try testing.expectError(error.NexusOperationFailed, handle.get(a));
        try src_state.expectLink("default", handle.id, handle.run_id);

        const rec = try cb_state.waitForDelivery(3);
        try testing.expect(!rec.is_success);
        try expectContains(rec.failure_message, "workflow failed: wf-bad");
        try testing.expectEqualStrings("WorkflowBoom", rec.failure_type);
        try testing.expectEqualStrings("wf-bad", rec.failure_detail);
        try testing.expectEqualStrings("corr-wf-fail", rec.source_context.?.correlation_id);
        try testing.expectEqual(@as(u32, 4), rec.source_context.?.tag);
        try StandaloneCallbackFixtures.expectCallbackSourceLink(rec, &cb_links, a, "default", handle.id, handle.run_id);

        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try testing.expectEqual(client_mod.CallbackState.succeeded, desc.completion_callbacks[0].state);
        try testing.expect(desc.completion_callbacks[0].attempt >= 1);
        try testing.expect(desc.completion_callbacks[0].registration_time != null);
        try testing.expect(desc.completion_callbacks[0].last_attempt_complete_time != null);
    }
}

test "nexus: standalone Nexus completion callback supports workflow signals, retries with last_attempt_failure, and void handlers" {
    var src_state: StandaloneCallbackFixtures.SourceState = .{};
    defer src_state.deinit();
    var cb_state: StandaloneCallbackFixtures.CallbackState = .{};
    defer cb_state.deinit();
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &(testing_mod.DevServer.nexus_handler_callback_args ++ testing_mod.DevServer.signal_link_args) },
    });
    defer env.deinit();
    defer cb_state.flaky_allow_attempt2.set(testing.io);
    try StandaloneCallbackFixtures.skipIfUnsupported(&env.client);

    try env.registerWorkflow(PingTarget);
    try env.registerNexusServiceWith(StandaloneCallbackFixtures.SourceHandler, &src_state);
    try env.registerNexusServiceWith(StandaloneCallbackFixtures.CallbackHandler, &cb_state);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-cb-actions");
    try env.createNexusEndpoint(endpoint, .{});
    try env.startWorker();

    // 1. OnComplete handler signals an existing workflow via ctx.signalWorkflow and preserves response links.
    {
        const target_id = try uniqueName(a, "cb-sig-target");
        var wf = try env.startWorkflow(PingTarget, .{ .id = target_id }, .{});
        defer wf.deinit();

        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteSignal, .{
            .task_queue = env.task_queue,
            .source_context = &target_id,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncEcho, .{
            .id = try uniqueName(a, "cb-sig-op"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "ping-me");
        defer handle.deinit();
        try testing.expectEqualStrings("sync:ping-me", try handle.get(a));
        try waitFor(&cb_state.signal_event);
        const sig_desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try StandaloneCallbackFixtures.expectCallbackResponseWorkflowLink(sig_desc, target_id);

        try env.client.signalWorkflow(Release, target_id, "", .{});
        try testing.expectEqualStrings("pings=1", try env.getResult(PingTarget, &wf, a, null));
    }

    // 2. OnComplete handler signal-with-starts a workflow via ctx.signalWithStartWorkflow and preserves response links.
    {
        const sws_id = try uniqueName(a, "cb-sws-target");
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteSignalWithStart, .{
            .task_queue = env.task_queue,
            .source_context = &sws_id,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncEcho, .{
            .id = try uniqueName(a, "cb-sws-op"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "sws-me");
        defer handle.deinit();
        try testing.expectEqualStrings("sync:sws-me", try handle.get(a));
        try waitFor(&cb_state.sws_event);
        try testing.expect(cb_state.sws_started.load(.acquire));
        const sws_desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try StandaloneCallbackFixtures.expectCallbackResponseWorkflowLink(sws_desc, sws_id);

        try env.client.signalWorkflow(Release, sws_id, "", .{});
        var wf = try env.client.getWorkflow([]const u8, sws_id, "");
        defer wf.deinit();
        try testing.expectEqualStrings("pings=1", try wf.get(a));
    }

    // 3. Retryable error in OnComplete handler records last_attempt_failure and retries until success.
    {
        const ctx_label: []const u8 = "retry-me";
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteFlaky, .{
            .task_queue = env.task_queue,
            .source_context = &ctx_label,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncEcho, .{
            .id = try uniqueName(a, "cb-flaky-op"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "flaky");
        defer handle.deinit();
        try testing.expectEqualStrings("sync:flaky", try handle.get(a));

        try waitFor(&cb_state.flaky_attempt1_done);
        const failing_cb = try StandaloneCallbackFixtures.awaitLastAttemptFailure(&handle, a);
        try testing.expect(failing_cb.state != .succeeded);
        try testing.expect(failing_cb.attempt >= 1);
        try expectContains(failing_cb.last_attempt_failure.?.message, "callback temporarily unavailable");

        try waitFor(&cb_state.flaky_attempt2_entered);
        cb_state.flaky_allow_attempt2.set(testing.io);
        try waitFor(&cb_state.flaky_succeeded);

        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try testing.expectEqual(@as(u32, 2), cb_state.flaky_calls.load(.acquire));
        try testing.expect(desc.completion_callbacks[0].attempt >= 2);
    }

    // 4. Non-retryable error in OnComplete handler fails without succeeding and records last_attempt_failure.
    {
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompletePermFail, .{
            .task_queue = env.task_queue,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncEcho, .{
            .id = try uniqueName(a, "cb-permfail-op"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "perm");
        defer handle.deinit();
        try testing.expectEqualStrings("sync:perm", try handle.get(a));

        try waitFor(&cb_state.perm_fail_done);
        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .failed);
        try testing.expectEqual(@as(u32, 1), cb_state.perm_fail_calls.load(.acquire));
        try testing.expectEqual(client_mod.CallbackState.failed, desc.completion_callbacks[0].state);
        try testing.expect(desc.completion_callbacks[0].last_attempt_failure != null);
        try expectContains(desc.completion_callbacks[0].last_attempt_failure.?.message, "permanent callback rejection");
    }

    // 5. Void-context / void-output OnComplete handler receives {} cleanly.
    {
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteVoid, .{
            .task_queue = env.task_queue,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncEcho, .{
            .id = try uniqueName(a, "cb-void-op"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "ignored");
        defer handle.deinit();
        try testing.expectEqualStrings("sync:ignored", try handle.get(a));
        try waitFor(&cb_state.void_event);
        try testing.expect(cb_state.void_was_success.load(.acquire));
        _ = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
    }
}

test "nexus: standalone Nexus completion callback round-trips codecs, external storage, encode_failure_attributes, and failure_converter" {
    var src_state: StandaloneCallbackFixtures.SourceState = .{};
    defer src_state.deinit();
    var cb_state: StandaloneCallbackFixtures.CallbackState = .{};
    defer cb_state.deinit();
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var mem = testing_mod.MemoryStorageDriver.init(testing.allocator, .{});
    defer mem.deinit();
    const drivers = [_]converter.StorageDriver{mem.driver()};
    var fc: StandaloneCallbackFixtures.TaggingFailureConverter = .{};

    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &testing_mod.DevServer.nexus_handler_callback_args },
        .codecs = &codecs,
        .external_storage = .{ .drivers = &drivers, .payload_size_threshold = 0 },
        .encode_failure_attributes = true,
        .failure_converter = fc.iface(),
    });
    defer env.deinit();
    try StandaloneCallbackFixtures.skipIfUnsupported(&env.client);

    try env.registerNexusServiceWith(StandaloneCallbackFixtures.SourceHandler, &src_state);
    try env.registerNexusServiceWith(StandaloneCallbackFixtures.CallbackHandler, &cb_state);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-cb-coded");
    try env.createNexusEndpoint(endpoint, .{});
    try env.startWorker();

    // 1. Success round-trip through codecs + external storage while envelopes remain readable by server.
    {
        const src_ctx: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "secret-ctx-ok", .tag = 77 };
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
            .task_queue = env.task_queue,
            .source_context = &src_ctx,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncEcho, .{
            .id = try uniqueName(a, "cb-coded-ok"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "secret-payload");
        defer handle.deinit();
        try testing.expectEqualStrings("sync:secret-payload", try handle.get(a));

        const rec = try cb_state.waitForDelivery(0);
        try testing.expect(rec.is_success);
        try testing.expectEqualStrings("sync:secret-payload", rec.success_value);
        try testing.expectEqualStrings("secret-ctx-ok", rec.source_context.?.correlation_id);
        try testing.expectEqual(@as(u32, 77), rec.source_context.?.tag);

        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try testing.expectEqual(client_mod.CallbackState.succeeded, desc.completion_callbacks[0].state);

        // Verify payloads were stored in and retrieved from external storage.
        const calls = mem.calls(testing.io);
        try testing.expect(calls.store > 0);
        try testing.expect(calls.retrieve > 0);

        // Verify a raw client without codecs/storage does not see plaintext source_context on the wire.
        var raw_client = try client_mod.Client.connect(testing.allocator, testing.io, env.server.dev.clientOptions());
        defer raw_client.close();
        var raw_handle = try raw_client.getNexusOperationHandle([]const u8, handle.id, handle.run_id);
        defer raw_handle.deinit();
        const raw_desc = try raw_handle.describe(a);
        const wire_src_ctx = raw_desc.completion_callbacks[0].raw.info.?.callback.?.variant.?.nexus_handler.source_context.?;
        try testing.expect(std.mem.find(u8, wire_src_ctx.data, "secret-ctx-ok") == null);
    }

    // 2. Failure round-trip through encode_failure_attributes, failure_converter, codecs, and external storage.
    {
        const to_before = fc.to_calls.load(.monotonic);
        const from_before = fc.from_calls.load(.monotonic);
        const src_ctx: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "secret-ctx-fail", .tag = 88 };
        const cb = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
            .task_queue = env.task_queue,
            .source_context = &src_ctx,
        });
        var handle = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.SyncFail, .{
            .id = try uniqueName(a, "cb-coded-fail"),
            .endpoint = endpoint,
            .schedule_to_close_timeout = .fromSeconds(60),
            .completion_callbacks = &.{cb},
        }, "secret-detail");
        defer handle.deinit();
        try testing.expectError(error.NexusOperationFailed, handle.get(a));

        const rec = try cb_state.waitForDelivery(1);
        try testing.expect(!rec.is_success);
        // The source handler's failure went through toFailure ("[to]..."), encode_failure_attributes,
        // codecs, external storage, and then decodeAttributes + fromFailure ("[from]...") in OnComplete.
        try testing.expect(fc.to_calls.load(.monotonic) > to_before);
        try testing.expect(fc.from_calls.load(.monotonic) > from_before);
        try expectContains(rec.failure_message, "[from]");
        try expectContains(rec.failure_message, "[to]sync failed: secret-detail");
        try testing.expectEqualStrings("custom_converter.zig:42", rec.failure_stack);
        try testing.expectEqualStrings("SyncBoom", rec.failure_type);
        try testing.expectEqualStrings("secret-detail", rec.failure_detail);
        try testing.expectEqualStrings("secret-ctx-fail", rec.source_context.?.correlation_id);
        try testing.expectEqual(@as(u32, 88), rec.source_context.?.tag);

        const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle, a, 1, .succeeded);
        try testing.expectEqual(client_mod.CallbackState.succeeded, desc.completion_callbacks[0].state);

        // Verify a raw client sees the redacted wire message rather than the plaintext failure message.
        var raw_client = try client_mod.Client.connect(testing.allocator, testing.io, env.server.dev.clientOptions());
        defer raw_client.close();
        var raw_handle = try raw_client.getNexusOperationHandle([]const u8, handle.id, handle.run_id);
        defer raw_handle.deinit();
        try testing.expectError(error.NexusOperationFailed, raw_handle.get(a));
        const wire_fail = raw_handle.failure().?;
        try testing.expect(std.mem.find(u8, wire_fail.message, "secret-detail") == null);
    }
}

test "nexus: standalone Nexus completion callback attaches additional callbacks on conflict with use_existing" {
    var src_state: StandaloneCallbackFixtures.SourceState = .{};
    defer src_state.deinit();
    var cb_state: StandaloneCallbackFixtures.CallbackState = .{};
    defer cb_state.deinit();
    var cb_links: StandaloneCallbackFixtures.ObservedCallbackLinks = .{};
    defer cb_links.deinit();
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &testing_mod.DevServer.nexus_handler_callback_args },
        .logger = cb_links.sink(),
    });
    defer env.deinit();
    try StandaloneCallbackFixtures.skipIfUnsupported(&env.client);

    try env.registerWorkflow(HoldWorkflow);
    try env.registerNexusServiceWith(StandaloneCallbackFixtures.SourceHandler, &src_state);
    try env.registerNexusServiceWith(StandaloneCallbackFixtures.CallbackHandler, &cb_state);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const endpoint = try uniqueName(a, "zig-cb-conflict");
    try env.createNexusEndpoint(endpoint, .{});
    try env.startWorker();

    const op_id = try uniqueName(a, "cb-conflict-op");
    const hold_id = try uniqueName(a, "cb-conflict-hold");
    const ctx1: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "first-caller", .tag = 10 };
    const ctx2: StandaloneCallbackFixtures.SourceCtx = .{ .correlation_id = "second-caller", .tag = 20 };

    const cb1 = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
        .task_queue = env.task_queue,
        .source_context = &ctx1,
    });
    var handle1 = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.WfHold, .{
        .id = op_id,
        .endpoint = endpoint,
        .schedule_to_close_timeout = .fromSeconds(60),
        .completion_callbacks = &.{cb1},
    }, hold_id);
    defer handle1.deinit();
    try testing.expect(handle1.started);
    try StandaloneCallbackFixtures.awaitOperationStarted(&handle1);
    try src_state.expectLink("default", op_id, handle1.run_id);

    const cb2 = client_mod.NexusCompletionCallback.init(StandaloneCallbackFixtures.CallbackService, StandaloneCallbackFixtures.OnCompleteTyped, .{
        .task_queue = env.task_queue,
        .source_context = &ctx2,
    });
    const hold_desc = try env.client.describeWorkflow(a, hold_id, "");
    const extra_link: nexus.Link = .{ .variant = .{ .workflow_event = .{
        .namespace = "default",
        .workflow_id = hold_id,
        .run_id = hold_desc.run_id,
        .reference = .{ .event_ref = .{ .event_id = 1, .event_type = .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED } },
    } } };
    var handle2 = try env.client.executeNexusOperation(StandaloneCallbackFixtures.SourceService, StandaloneCallbackFixtures.WfHold, .{
        .id = op_id,
        .endpoint = endpoint,
        .schedule_to_close_timeout = .fromSeconds(60),
        .id_conflict_policy = .use_existing,
        .on_conflict_options = .{
            .attach_request_id = true,
            .attach_completion_callbacks = true,
            .attach_links = true,
        },
        .completion_callbacks = &.{cb2},
        .links = &.{extra_link},
    }, hold_id);
    defer handle2.deinit();
    try testing.expect(!handle2.started);
    try testing.expectEqualStrings(handle1.run_id, handle2.run_id);

    // Release the backing workflow so the operation completes and triggers both callbacks.
    try env.client.signalWorkflow(Release, hold_id, "", .{});
    const expected_result = try a.print("released {s}", .{hold_id});
    try testing.expectEqualStrings(expected_result, try handle1.get(a));
    try testing.expectEqualStrings(expected_result, try handle2.get(a));

    const r0 = try cb_state.waitForDelivery(0);
    const r1 = try cb_state.waitForDelivery(1);
    var saw_first = false;
    var saw_second = false;
    for ([_]StandaloneCallbackFixtures.RecordedDelivery{ r0, r1 }) |rec| {
        try testing.expect(rec.is_success);
        try testing.expectEqualStrings(expected_result, rec.success_value);
        try StandaloneCallbackFixtures.expectCallbackSourceLink(rec, &cb_links, a, "default", op_id, handle1.run_id);
        const sc = rec.source_context orelse return error.TestExpectedSourceContext;
        if (std.mem.eql(u8, sc.correlation_id, "first-caller") and sc.tag == 10) saw_first = true;
        if (std.mem.eql(u8, sc.correlation_id, "second-caller") and sc.tag == 20) saw_second = true;
    }
    try testing.expect(saw_first);
    try testing.expect(saw_second);

    const desc = try StandaloneCallbackFixtures.awaitCallbackState(&handle1, a, 2, .succeeded);
    try testing.expectEqual(@as(usize, 2), desc.completion_callbacks.len);
    for (desc.completion_callbacks) |info| {
        try testing.expectEqual(client_mod.CallbackState.succeeded, info.state);
        try testing.expect(info.attempt >= 1);
        try testing.expect(info.registration_time != null);
        try testing.expect(info.last_attempt_complete_time != null);
    }
    var saw_attached_link = false;
    for (desc.raw.links.items) |link| {
        const v = link.variant orelse continue;
        if (v == .workflow_event and std.mem.eql(u8, v.workflow_event.workflow_id, hold_id)) saw_attached_link = true;
    }
    try testing.expect(saw_attached_link);
}
