//! Nexus: services of operations that a worker handles and workflows call through a Nexus
//! endpoint, often from another namespace.
//!
//! A service's contract holds only names and types, so the calling program imports it
//! without the handlers:
//!
//!     pub const Echo = temporal.nexus.OperationDef("echo", EchoInput, EchoOutput);
//!     pub const SayHello = temporal.nexus.OperationDef("say-hello", HelloInput, HelloOutput);
//!     pub const HelloService = temporal.nexus.ServiceDef("my-hello-service", .{ Echo, SayHello });
//!
//! The handling worker binds every operation to a handler. A synchronous handler returns the
//! operation's output; a workflow-run handler returns the workflow to start (`WorkflowStart`),
//! and an activity-run handler the standalone activity to start (`ActivityStart`); the
//! operation completes when that workflow or activity closes, with its result:
//!
//!     fn echo(ctx: *temporal.nexus.Context, input: EchoInput) !EchoOutput {
//!         _ = ctx;
//!         return .{ .message = input.message };
//!     }
//!     fn sayHello(ctx: *temporal.nexus.Context, input: HelloInput) !temporal.nexus.WorkflowStart(HelloWorkflow) {
//!         return .{ .options = .{ .id = ctx.info().request_id }, .args = .{input} };
//!     }
//!     pub const HelloHandler = temporal.nexus.ServiceHandler(HelloService, .{
//!         temporal.nexus.OperationHandler(Echo, echo),
//!         temporal.nexus.OperationHandler(SayHello, sayHello),
//!     });
//!     // worker: try w.registerNexusService(HelloHandler);
//!
//! Handlers run on the worker's real `std.Io`, like activities, and may do any I/O; memory
//! from `ctx.allocator()` lives until the operation's response has been sent. A handler fails
//! the operation with `ctx.fail` or `ctx.failCanceled`, or fails the request with
//! `ctx.handlerError`; any other error it returns becomes a handler error as `Context`
//! describes. A handler may send one signal or signal-with-start per request through
//! `ctx.signalWorkflow` or `ctx.signalWithStartWorkflow`, deduplicated by the request's ID.

const std = @import("std");
const converter = @import("converter.zig");
const payload_pass = @import("converter/storage.zig");
const client_mod = @import("client.zig");
const outcome = @import("nexus/outcome.zig");
const system = @import("nexus/system.zig");
const failure_mod = @import("failure.zig");
const failure_internal = @import("failure/internal.zig");
const interceptor = @import("interceptor.zig");
const log = @import("log.zig");
const metrics_mod = @import("metrics.zig");
const propagation = @import("propagation.zig");
const proto = @import("proto.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Payload = converter.Payload;

/// A link between Temporal executions and events, such as from the workflow that scheduled
/// an operation to the workflow the operation started.
pub const Link = proto.temporal.api.common.v1.Link;

/// A Nexus request or callback header. Names are case-insensitive.
pub const Header = client_mod.NexusHeader;

// ---------------------------------------------------------------- contract

/// Experimental: the input of a Nexus completion notification handler
/// (`temporal.api.notificationservice.v1.OnCompleteRequest`). Use with
/// `nexus.OperationDef(name, nexus.OnCompleteRequest(Out, Ctx), nexus.OnCompleteResponse)`.
/// `Out` is the source operation's output type (`void` to ignore it); `SrcCtx` is the
/// caller-supplied `source_context` type (`void` when none is expected). `SrcCtx` must not
/// itself be an optional type (the `source_context` field is already optional).
pub fn OnCompleteRequest(comptime Out: type, comptime SrcCtx: type) type {
    if (comptime onCompleteRequestError(Out, SrcCtx)) |message| @compileError(message);
    return struct {
        pub const Output = Out;
        pub const SourceContext = SrcCtx;
        pub const Result = union(enum) {
            success: Out,
            failure: failure_mod.Failure,
        };

        /// The completed source operation's outcome: its decoded output or its failure
        /// (after payload codecs, external storage, encoded failure attributes, and
        /// `client.Options.failure_converter`).
        result: Result,
        /// The caller-supplied `source_context` from `Callback.NexusHandler`, or null when
        /// omitted or `binary/null`. `void` when `SourceContext == void`.
        source_context: if (SrcCtx == void) void else ?SrcCtx = if (SrcCtx == void) {} else null,
    };
}

/// Experimental: the output of a Nexus completion notification handler
/// (`temporal.api.notificationservice.v1.OnCompleteResponse`). Encoded as a system Nexus
/// envelope without user codecs or external storage.
pub const OnCompleteResponse = struct {};

/// Whether `T` is a type produced by `OnCompleteRequest(Out, SrcCtx)`.
pub fn isOnCompleteRequest(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct" or !@hasDecl(T, "Output") or !@hasDecl(T, "SourceContext")) return false;
    if (@TypeOf(T.Output) != type or @TypeOf(T.SourceContext) != type) return false;
    if (comptime onCompleteRequestError(T.Output, T.SourceContext) != null) return false;
    return T == OnCompleteRequest(T.Output, T.SourceContext);
}

fn onCompleteRequestError(comptime Out: type, comptime SrcCtx: type) ?[]const u8 {
    const what = "nexus.OnCompleteRequest(" ++ @typeName(Out) ++ ", " ++ @typeName(SrcCtx) ++ ")";
    if (@typeInfo(SrcCtx) == .optional) {
        const Child = @typeInfo(SrcCtx).optional.child;
        return what ++ ": source context type " ++ @typeName(SrcCtx) ++ " must not be optional because the source_context field is already optional; pass " ++ @typeName(Child) ++ " instead";
    }
    for ([_]type{ Out, SrcCtx }, [_][]const u8{ "output", "source context" }) |T, role| {
        for ([_]converter.Direction{ .encode, .decode }) |direction| {
            if (converter.unconvertibleType(T, direction)) |bad|
                return what ++ ": the " ++ role ++ " type " ++ @typeName(T) ++ " can't be " ++ @tagName(direction) ++ "d by the payload converter (because of " ++ @typeName(bad) ++ ")";
        }
    }
    return null;
}

/// Names an operation and its input and output types; either may be `void`. Both the
/// handling worker (`OperationHandler`) and calling workflows use the result, so both sides
/// are checked against one definition. An empty name, or an input or output type the payload
/// converter can't encode and decode, is a compile error naming the operation.
pub fn OperationDef(comptime name: []const u8, comptime In: type, comptime Out: type) type {
    if (comptime operationDefError(name, In, Out)) |message| @compileError(message);
    return struct {
        pub const operation_name = name;
        pub const Input = In;
        pub const Output = Out;
    };
}

fn operationDefError(comptime name: []const u8, comptime In: type, comptime Out: type) ?[]const u8 {
    const what = "nexus.OperationDef(\"" ++ name ++ "\", " ++ @typeName(In) ++ ", " ++ @typeName(Out) ++ ")";
    if (name.len == 0) return what ++ ": the operation name is empty; name the operation";
    if (isOnCompleteRequest(In)) {
        if (Out != OnCompleteResponse)
            return what ++ ": an operation taking nexus.OnCompleteRequest must have output type nexus.OnCompleteResponse, not " ++ @typeName(Out);
        return null;
    }
    if (Out == OnCompleteResponse)
        return what ++ ": an operation returning nexus.OnCompleteResponse must have input type nexus.OnCompleteRequest(Out, SourceContext), not " ++ @typeName(In);
    for ([_]type{ In, Out }, [_][]const u8{ "input", "output" }) |T, role| {
        for ([_]converter.Direction{ .encode, .decode }) |direction| {
            if (converter.unconvertibleType(T, direction)) |bad|
                return what ++ ": the " ++ role ++ " type " ++ @typeName(T) ++ " can't be " ++ @tagName(direction) ++ "d by the payload converter (because of " ++ @typeName(bad) ++ ")";
        }
    }
    return null;
}

/// Names a service and its operations: `operations` is a tuple of `OperationDef` types,
/// such as `.{ Echo, SayHello }`. An empty name, no operations, something other than an
/// `OperationDef` in the tuple, or two operations with the same name is a compile error
/// naming the service and the operation.
pub fn ServiceDef(comptime name: []const u8, comptime operations: anytype) type {
    if (comptime serviceDefError(name, operations)) |message| @compileError(message);
    const list = comptime list: {
        var types: [operations.len]type = undefined;
        for (&types, 0..) |*t, i| t.* = operations[i];
        break :list types;
    };
    return struct {
        /// The service's name on the wire.
        pub const service_name = name;
        /// The service's `OperationDef` types, in the order given.
        pub const operation_defs: []const type = &list;

        /// Whether `Op` is one of the service's operations: an `OperationDef` with one of its
        /// names and the same input and output types.
        pub fn hasOperation(comptime Op: type) bool {
            const D = operationNamed(Op.operation_name) orelse return false;
            return D.Input == Op.Input and D.Output == Op.Output;
        }

        /// The service's operation called `op_name`, or null.
        pub fn operationNamed(comptime op_name: []const u8) ?type {
            inline for (list) |D| if (comptime std.mem.eql(u8, D.operation_name, op_name)) return D;
            return null;
        }
    };
}

fn serviceDefError(comptime name: []const u8, comptime operations: anytype) ?[]const u8 {
    const what = "nexus service \"" ++ name ++ "\"";
    if (name.len == 0) return "nexus.ServiceDef: the service name is empty; name the service";
    const Ops = @TypeOf(operations);
    const info = switch (@typeInfo(Ops)) {
        .@"struct" => |s| s,
        else => return what ++ ": ServiceDef takes a tuple of nexus.OperationDef types, such as .{ Echo, SayHello }, not " ++ @typeName(Ops),
    };
    if (!info.is_tuple) return what ++ ": ServiceDef takes a tuple of nexus.OperationDef types, such as .{ Echo, SayHello }, not " ++ @typeName(Ops);
    if (info.field_types.len == 0) return what ++ " has no operations; list its nexus.OperationDef types, such as .{ Echo, SayHello }";
    for (info.field_types, 0..) |F, i| {
        if (F != type or !isOperationDef(operations[i]))
            return std.fmt.comptimePrint("{s}: element {d} of the operations tuple is not a nexus.OperationDef type", .{ what, i });
        const op = operations[i].operation_name;
        for (0..i) |j| if (std.mem.eql(u8, operations[j].operation_name, op))
            return what ++ " has two operations named \"" ++ op ++ "\"; operation names are unique within a service";
    }
    return null;
}

fn isOperationDef(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct") return false;
    return @hasDecl(T, "operation_name") and @hasDecl(T, "Input") and @hasDecl(T, "Output");
}

fn isServiceDef(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct") return false;
    return @hasDecl(T, "service_name") and @hasDecl(T, "operation_defs");
}

// ---------------------------------------------------------------- handlers

/// The workflow a workflow-run operation starts: a handler of operation `Op` returns
/// `WorkflowStart(W)` (or an error union of it), where `W` is a `workflow.Def` whose result
/// type is `Op.Output`. The operation completes when the workflow closes, with its result.
///
/// The workflow is started through the worker's client with `options` and `args`, carrying
/// the Nexus request ID as the start's request ID, the caller's completion callback, and the
/// caller's links; a retried start with the same request ID finds the workflow the first one
/// started. The callback carries the operation token in two headers, `nexus-operation-token`
/// and `nexus-operation-id`, the second for servers older than 1.27, in place of any the
/// caller's callback headers held. An empty `options.id` uses the request ID, and an empty
/// `options.task_queue` the worker's task queue. With `options.id_conflict_policy =
/// .use_existing`, a start that finds the workflow running attaches the operation to it
/// instead of failing.
/// `options.enable_eager_start` and `options.error_when_already_started` are ignored.
/// A null `options.context` starts the workflow with the request's propagated values
/// (`Context.propagated`), so it carries them on; a handler that sets `options.context` keeps
/// its own.
/// Strings in `options` and `args` must live until the handler's response has been sent, as
/// `ctx.allocator()` memory does.
pub fn WorkflowStart(comptime W: type) type {
    if (!isWorkflowDef(W))
        @compileError("nexus.WorkflowStart takes a temporal.workflow.Def, not " ++ @typeName(W));
    return struct {
        pub const Workflow = W;
        options: client_mod.StartWorkflowOptions = .{},
        args: W.Args,
    };
}

/// Experimental: the standalone activity an activity-run operation starts. A handler of
/// operation `Op` returns `ActivityStart(A)` (or an error union of it), where `A` is an
/// `activity.Def` whose `Result` is `Op.Output`. The operation completes when the activity
/// closes: with its result, failed when it fails or times out, and canceled when it ends
/// canceled. The server must let standalone activities complete Nexus operations (see
/// `testing.DevServer.activity_callback_args`).
///
/// The activity is started through the worker's client with `options` and `args`, carrying
/// the Nexus request ID as the start's request ID, the caller's completion callback, and the
/// caller's links; a retried start with the same request ID finds the activity the first one
/// started. An empty `options.id` uses the request ID, and an empty `options.task_queue` the
/// worker's task queue. At least one of `options.start_to_close_timeout` and
/// `options.schedule_to_close_timeout` must be set; otherwise the request fails as a
/// non-retryable `bad_request`. A null `options.context` starts the activity with the
/// request's propagated values. Canceling the operation requests the activity's
/// cancellation, which a running attempt sees at its next heartbeat.
/// Strings in `options` and `args` must live until the handler's response has been sent, as
/// `ctx.allocator()` memory does.
pub fn ActivityStart(comptime A: type) type {
    if (!isActivityDef(A))
        @compileError("nexus.ActivityStart takes a temporal.activity.Def, not " ++ @typeName(A));
    return struct {
        pub const Activity = A;
        options: client_mod.StartActivityOptions,
        args: A.Args,
    };
}

fn isWorkflowDef(comptime W: type) bool {
    return @typeInfo(W) == .@"struct" and @hasDecl(W, "workflow_name") and @hasDecl(W, "Args") and @hasDecl(W, "Result");
}

fn isActivityDef(comptime A: type) bool {
    return @typeInfo(A) == .@"struct" and @hasDecl(A, "activity_name") and @hasDecl(A, "Args") and @hasDecl(A, "Result");
}

fn isActivityStart(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct" or !@hasDecl(T, "Activity")) return false;
    if (@TypeOf(T.Activity) != type) return false;
    const A = T.Activity;
    if (!isActivityDef(A)) return false;
    return T == ActivityStart(A);
}

fn isWorkflowStart(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct" or !@hasDecl(T, "Workflow")) return false;
    if (@TypeOf(T.Workflow) != type) return false;
    const W = T.Workflow;
    if (!isWorkflowDef(W)) return false;
    return T == WorkflowStart(W);
}

fn checkTupleArgs(comptime caller: []const u8, comptime Args: type) void {
    const info = @typeInfo(Args);
    if (info != .@"struct" or !info.@"struct".is_tuple)
        @compileError(caller ++ " takes a tuple of arguments, such as .{} or .{arg}, not " ++ @typeName(Args));
}

/// Experimental: may change or be removed without notice.
/// What a dynamic Nexus operation handler returns: a synchronous payload (`.sync`), a
/// workflow to start (`.workflow`), or a standalone activity to start (`.activity`).
///
/// Borrowed data in a raw `DynamicResult` — the `.sync` payload, `workflow_type` or
/// `activity_type`, strings in `options`, and the `args` slice and its payloads — must live
/// until the handler's response has been sent, as `ctx.allocator()` memory does, and must
/// not point into the handler's stack. The constructor helpers (`syncValue`,
/// `startWorkflow*`, `startActivity*`) allocate encoded payloads in `ctx.allocator()`.
pub const DynamicResult = union(enum) {
    sync: Payload,
    workflow: Workflow,
    activity: Activity,

    /// Experimental: may change or be removed without notice.
    /// A workflow for a dynamic operation to start; the operation completes when the workflow
    /// closes, with its result.
    ///
    /// Start behavior and `options` defaults follow `WorkflowStart`: an empty `options.id`
    /// uses the Nexus request ID, an empty `options.task_queue` uses the worker's task queue,
    /// and a null `options.context` starts the workflow with the request's propagated values
    /// (`Context.propagated`). An empty `workflow_type` fails the request as a non-retryable
    /// `bad_request`. `workflow_type`, strings in `options`, and `args` (including its
    /// payloads) must live until the handler's response has been sent, as `ctx.allocator()`
    /// memory does.
    pub const Workflow = struct {
        workflow_type: []const u8,
        options: client_mod.StartWorkflowOptions = .{},
        args: []const Payload = &.{},
    };

    /// Experimental: may change or be removed without notice.
    /// A standalone activity for a dynamic operation to start; the operation completes when
    /// the activity closes, with its result.
    ///
    /// Start behavior and `options` defaults follow `ActivityStart`: an empty `options.id`
    /// uses the Nexus request ID, an empty `options.task_queue` uses the worker's task queue,
    /// and a null `options.context` starts the activity with the request's propagated values
    /// (`Context.propagated`). An empty `activity_type` fails the request as a non-retryable
    /// `bad_request`. At least one of `options.start_to_close_timeout` and
    /// `options.schedule_to_close_timeout` must be set; otherwise the request fails as a
    /// non-retryable `bad_request`. `activity_type`, strings in `options`, and `args`
    /// (including its payloads) must live until the handler's response has been sent, as
    /// `ctx.allocator()` memory does.
    pub const Activity = struct {
        activity_type: []const u8,
        options: client_mod.StartActivityOptions,
        args: []const Payload = &.{},
    };

    /// Experimental: may change or be removed without notice.
    /// Encodes `value` with `ctx.converterContext()` into `ctx.allocator()` memory as a
    /// synchronous dynamic result.
    pub fn syncValue(ctx: *Context, value: anytype) error{OutOfMemory}!DynamicResult {
        return .{ .sync = try converter.toPayloadWithContext(ctx.arena, &ctx.converterContext(), value) };
    }

    /// Experimental: may change or be removed without notice.
    /// Builds a workflow-backed dynamic result for `W` (a `temporal.workflow.Def`) with
    /// `options` and `args`, encoding `args` with the target workflow's converter context.
    pub fn startWorkflow(ctx: *Context, comptime W: type, options: client_mod.StartWorkflowOptions, args: W.Args) error{OutOfMemory}!DynamicResult {
        if (comptime !isWorkflowDef(W))
            @compileError("nexus.DynamicResult.startWorkflow takes a temporal.workflow.Def, not " ++ @typeName(W));
        return startWorkflowByName(ctx, W.workflow_name, options, args);
    }

    /// Experimental: may change or be removed without notice.
    /// Builds a workflow-backed dynamic result for `workflow_type` with `options` and tuple
    /// `args`, encoding `args` with the target workflow's converter context.
    pub fn startWorkflowByName(ctx: *Context, workflow_type: []const u8, options: client_mod.StartWorkflowOptions, args: anytype) error{OutOfMemory}!DynamicResult {
        checkTupleArgs("nexus.DynamicResult.startWorkflowByName", @TypeOf(args));
        var opts = options;
        if (opts.id.len == 0) opts.id = try requestId(ctx);
        const conv_ctx: converter.Context = .{
            .namespace = if (ctx.client_) |c| c.namespace else ctx.info_.namespace,
            .values = opts.context orelse &ctx.propagated_,
            .workflow_id = opts.id,
            .workflow_type = workflow_type,
        };
        const payloads = try converter.toPayloadsWithContext(ctx.arena, &conv_ctx, args);
        return .{ .workflow = .{ .workflow_type = workflow_type, .options = opts, .args = payloads.items } };
    }

    /// Experimental: may change or be removed without notice.
    /// Builds an activity-backed dynamic result for `A` (a `temporal.activity.Def`) with
    /// `options` and `args`, encoding `args` with the target activity's converter context.
    pub fn startActivity(ctx: *Context, comptime A: type, options: client_mod.StartActivityOptions, args: A.Args) error{OutOfMemory}!DynamicResult {
        if (comptime !isActivityDef(A))
            @compileError("nexus.DynamicResult.startActivity takes a temporal.activity.Def, not " ++ @typeName(A));
        return startActivityByName(ctx, A.activity_name, options, args);
    }

    /// Experimental: may change or be removed without notice.
    /// Builds an activity-backed dynamic result for `activity_type` with `options` and tuple
    /// `args`, encoding `args` with the target activity's converter context.
    pub fn startActivityByName(ctx: *Context, activity_type: []const u8, options: client_mod.StartActivityOptions, args: anytype) error{OutOfMemory}!DynamicResult {
        checkTupleArgs("nexus.DynamicResult.startActivityByName", @TypeOf(args));
        var opts = options;
        if (opts.id.len == 0) opts.id = try requestId(ctx);
        const conv_ctx: converter.Context = .{
            .namespace = if (ctx.client_) |c| c.namespace else ctx.info_.namespace,
            .values = opts.context orelse &ctx.propagated_,
            .activity_id = opts.id,
            .activity_type = activity_type,
        };
        const payloads = try converter.toPayloadsWithContext(ctx.arena, &conv_ctx, args);
        return .{ .activity = .{ .activity_type = activity_type, .options = opts, .args = payloads.items } };
    }
};

/// Whether a synchronous handler's value of type `From` may stand for an output of type `To`.
/// Zig has no comptime test of coercion, so this lists the coercions accepted: equal types,
/// `From` coercing to `C` for `To` of `?C`, integers and floats that widen without losing
/// values, pointers that only add `const`, drop a sentinel or lower the alignment, and a
/// pointer to an array as a slice of its elements. Of the optionals, `?F` coerces to `?C`
/// only when `F` and `C` are such pointers of the same size class, as Zig allows. Nothing
/// else.
fn coercesTo(comptime From: type, comptime To: type) bool {
    if (From == To) return true;
    const to = @typeInfo(To);
    const from = @typeInfo(From);
    if (to == .optional) {
        if (from == .optional) {
            const f = @typeInfo(from.optional.child);
            const t = @typeInfo(to.optional.child);
            return f == .pointer and t == .pointer and samePointerCoerces(f.pointer, t.pointer);
        }
        return coercesTo(From, to.optional.child);
    }
    switch (to) {
        .int => |t| if (from == .int) {
            const f = from.int;
            if (f.signedness == t.signedness) return t.bits >= f.bits;
            return f.signedness == .unsigned and t.bits > f.bits;
        },
        .float => |t| if (from == .float) return t.bits >= from.float.bits,
        .pointer => |t| if (from == .pointer) {
            const f = from.pointer;
            if (f.size == t.size and f.child == t.child) return samePointerCoerces(f, t);
            if (f.size == .one and t.size == .slice and @typeInfo(f.child) == .array) {
                const arr = @typeInfo(f.child).array;
                if (arr.child != t.child or !pointerAttrsCoerce(f, t)) return false;
                return t.sentinel_ptr == null or (arr.sentinel_ptr != null and std.meta.eql(arr.sentinel().?, t.sentinel().?));
            }
        },
        else => {},
    }
    return false;
}

/// Whether a pointer `from` coerces to `to` of the same size class: the same child, and only
/// `const` added, a sentinel dropped or the alignment lowered.
fn samePointerCoerces(comptime from: std.lang.Type.Pointer, comptime to: std.lang.Type.Pointer) bool {
    if (from.size != to.size or from.child != to.child or !pointerAttrsCoerce(from, to)) return false;
    return to.sentinel_ptr == null or (from.sentinel_ptr != null and std.meta.eql(from.sentinel().?, to.sentinel().?));
}

/// Whether a pointer with `from`'s attributes coerces to one with `to`'s: it may only gain
/// `const` or lose alignment.
fn pointerAttrsCoerce(comptime from: std.lang.Type.Pointer, comptime to: std.lang.Type.Pointer) bool {
    const f = from.attrs;
    const t = to.attrs;
    if (f.@"const" and !t.@"const") return false;
    if (f.@"volatile" != t.@"volatile" or f.@"allowzero" != t.@"allowzero" or f.@"addrspace" != t.@"addrspace") return false;
    if (f.@"align" == null and t.@"align" == null) return true;
    return (f.@"align" orelse @alignOf(from.child)) >= (t.@"align" orelse @alignOf(to.child));
}

/// Binds operation `Op` (an `OperationDef`) to `func`, for `ServiceHandler`. `func` is one of
///
///     fn (ctx: *nexus.Context, input: Op.Input) !Op.Output             // synchronous
///     fn (ctx: *nexus.Context, input: Op.Input) !nexus.WorkflowStart(W) // workflow-run
///     fn (ctx: *nexus.Context, input: Op.Input) !nexus.ActivityStart(A) // activity-run
///
/// or the same with a receiver first, `fn (self: *T, ctx: *nexus.Context, input: Op.Input)`,
/// for handlers that share state; `ServiceHandler` binds them to one instance. For an
/// operation whose input is `void`, the input parameter may be left out. The return type may
/// be an error union or not. A synchronous handler may return any type that coerces to
/// `Op.Output` (equal types; `T` for `?T`, and `?P` for `?Q` when pointer `P` coerces to a
/// pointer `Q` of the same size class, such as `?[]u8` for `?[]const u8`; an
/// integer or float for a wider one that holds all its values; a pointer that only adds
/// `const`, drops a sentinel or lowers the alignment, such as `[]u8` for `[]const u8`; a
/// pointer to an array for a slice of its elements); the value is coerced to `Op.Output` and
/// encoded as that type. A workflow-run or activity-run handler's workflow or activity result
/// type must equal `Op.Output`. For a completion notification operation
/// (`nexus.OnCompleteRequest`), `func` is synchronous and returns `void`, `!void`,
/// `nexus.OnCompleteResponse`, or `!nexus.OnCompleteResponse`. `ServiceHandler` checks the
/// shape and reports a mismatch as a compile error naming the service and the operation.
pub fn OperationHandler(comptime Op: type, comptime func: anytype) type {
    return struct {
        pub const Operation = Op;
        pub const function = func;
    };
}

fn isOperationHandler(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct") return false;
    return @hasDecl(T, "Operation") and @hasDecl(T, "function") and @TypeOf(T.Operation) == type and T == OperationHandler(T.Operation, T.function);
}

/// Experimental: may change or be removed without notice.
/// Binds a fallback handler for any operation name not statically defined on a service, for
/// `ServiceHandler`. `func` is
///
///     fn (ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult
///
/// or with a receiver pointer first, `fn (self: *T, ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult`
/// (mutable or const single-item pointer to a struct); the return type may be an error union
/// or plain `DynamicResult`. `ServiceHandler` accepts at most one `DynamicOperationHandler`
/// alongside all static `OperationHandler`s.
pub fn DynamicOperationHandler(comptime func: anytype) type {
    return struct {
        pub const function = func;
    };
}

fn isDynamicOperationHandler(comptime T: type) bool {
    if (@typeInfo(T) != .@"struct") return false;
    return !@hasDecl(T, "Operation") and @hasDecl(T, "function") and T == DynamicOperationHandler(T.function);
}

/// What a handler function looks like, worked out from its type.
const Shape = struct {
    bound: bool,
    takes_input: bool,
    Receiver: type,
    /// The handler's return type, and the type of its value without the error union.
    Return: type,
    Value: type,
    kind: Operation.Kind,
};

/// The shape of `func` as a handler of `Op` (or a dynamic operation when `Op` is null) in
/// `service`, or a message saying why it isn't one.
fn handlerShape(comptime service: []const u8, comptime Op: ?type, comptime func: anytype) union(enum) { ok: Shape, bad: []const u8 } {
    @setEvalBranchQuota(100_000);
    const what = if (Op) |O|
        "nexus service \"" ++ service ++ "\" operation \"" ++ O.operation_name ++ "\""
    else
        "nexus service \"" ++ service ++ "\" dynamic operation";
    const is_on_complete = if (Op) |O| isOnCompleteRequest(O.Input) else false;
    const expected = if (Op) |O|
        if (is_on_complete)
            "fn (ctx: *nexus.Context, input: " ++ @typeName(O.Input) ++ ") !void or !" ++ @typeName(O.Output) ++
                ", optionally with a receiver pointer first"
        else
            "fn (ctx: *nexus.Context, input: " ++ @typeName(O.Input) ++ ") !" ++ @typeName(O.Output) ++
                " (or a type that coerces to it), !nexus.WorkflowStart(W) or !nexus.ActivityStart(A), optionally with a receiver pointer first"
    else
        "fn (ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult, optionally with a receiver pointer first";
    const F = @TypeOf(func);
    const f = switch (@typeInfo(F)) {
        .@"fn" => |f| f,
        else => return .{ .bad = what ++ ": the handler must be a function " ++ expected ++ ", not a " ++ @typeName(F) },
    };
    if (f.is_generic or f.return_type == null) return .{ .bad = what ++ ": the handler must have concrete parameter and return types: " ++ expected };
    const params = f.param_types;
    const bound = params.len >= 2 and params[0] != *Context and params[1] == *Context;
    if (!bound and (params.len == 0 or params[0] != *Context))
        return .{ .bad = what ++ ": the handler must take *nexus.Context first, or a receiver pointer and then *nexus.Context: " ++ expected };
    var Receiver: type = void;
    if (bound) switch (@typeInfo(params[0].?)) {
        .pointer => |p| if (p.size == .one and @typeInfo(p.child) == .@"struct") {
            Receiver = p.child;
        } else return .{ .bad = what ++ ": the handler's receiver must be a pointer to a struct, not " ++ @typeName(params[0].?) },
        else => return .{ .bad = what ++ ": the handler's receiver must be a pointer to a struct, not " ++ @typeName(params[0].?) },
    };
    const rest = params[if (bound) 2 else 1..];
    const Return = f.return_type.?;
    const Value = switch (@typeInfo(Return)) {
        .error_union => |eu| eu.payload,
        else => Return,
    };
    const O = Op orelse {
        if (rest.len != 1)
            return .{ .bad = what ++ ": the handler takes one input parameter of type converter.EncodedValue; " ++ expected };
        if (rest[0].? != converter.EncodedValue)
            return .{ .bad = what ++ ": the handler's input type " ++ @typeName(rest[0].?) ++ " is not converter.EncodedValue; " ++ expected };
        if (Value != DynamicResult)
            return .{ .bad = what ++ ": the handler returns " ++ @typeName(Value) ++ ", not nexus.DynamicResult; " ++ expected };
        return .{ .ok = .{ .bound = bound, .takes_input = true, .Receiver = Receiver, .Return = Return, .Value = Value, .kind = .dynamic } };
    };
    if (rest.len > 1) return .{ .bad = what ++ ": the handler takes one input parameter, of type " ++ @typeName(O.Input) ++ "; " ++ expected };
    if (rest.len == 0 and O.Input != void)
        return .{ .bad = what ++ ": the handler takes no input, but the operation's input type is " ++ @typeName(O.Input) ++ "; " ++ expected };
    if (rest.len == 1 and rest[0].? != O.Input)
        return .{ .bad = what ++ ": the handler's input type " ++ @typeName(rest[0].?) ++ " is not the operation's input type " ++ @typeName(O.Input) };
    if (is_on_complete) {
        if (isWorkflowStart(Value) or isActivityStart(Value)) {
            return .{ .bad = what ++ ": completion notification handlers are synchronous and cannot return " ++ @typeName(Value) ++ "; return void, !void, nexus.OnCompleteResponse, or !nexus.OnCompleteResponse (and use ctx.signalWorkflow, ctx.signalWithStartWorkflow, or ctx.client() if you need to notify or start a workflow)" };
        }
        if (Value != void and Value != OnCompleteResponse) {
            return .{ .bad = what ++ ": the handler returns " ++ @typeName(Value) ++ ", not void or nexus.OnCompleteResponse; completion notification handlers return void, !void, nexus.OnCompleteResponse, or !nexus.OnCompleteResponse" };
        }
        return .{ .ok = .{ .bound = bound, .takes_input = rest.len == 1, .Receiver = Receiver, .Return = Return, .Value = Value, .kind = .sync } };
    }
    const kind: Operation.Kind = if (isWorkflowStart(Value)) .workflow_run else if (isActivityStart(Value)) .activity_run else .sync;
    switch (kind) {
        .workflow_run => {
            const W = Value.Workflow;
            if (W.Result != O.Output)
                return .{ .bad = what ++ ": the handler starts workflow \"" ++ W.workflow_name ++ "\", whose result type " ++ @typeName(W.Result) ++ " is not the operation's output type " ++ @typeName(O.Output) };
        },
        .activity_run => {
            const A = Value.Activity;
            if (A.Result != O.Output)
                return .{ .bad = what ++ ": the handler starts activity \"" ++ A.activity_name ++ "\", whose result type " ++ @typeName(A.Result) ++ " is not the operation's output type " ++ @typeName(O.Output) };
        },
        .sync => if (!coercesTo(Value, O.Output)) {
            return .{ .bad = what ++ ": the handler returns " ++ @typeName(Value) ++ ", which does not coerce to the operation's output type " ++ @typeName(O.Output) ++ "; return that type or one that coerces to it, a nexus.WorkflowStart of a workflow with that result, or a nexus.ActivityStart of an activity with that result" };
        },
        .dynamic => unreachable,
    }
    return .{ .ok = .{ .bound = bound, .takes_input = rest.len == 1, .Receiver = Receiver, .Return = Return, .Value = Value, .kind = kind } };
}

/// Binds every operation of `Service` (a `ServiceDef`) to a handler: `handlers` is a tuple
/// of `OperationHandler` types, one per operation, in any order, plus at most one
/// `DynamicOperationHandler` for operation names not in `Service`. The result is a type that
/// workers register with `Worker.registerNexusService`, or with
/// `Worker.registerNexusServiceWith` when handlers take a receiver.
///
/// Compile errors, each naming the service and the operation: an operation with no handler,
/// two handlers for one operation, more than one `DynamicOperationHandler`, a handler for an
/// operation the service doesn't have (or with other input or output types than the service's
/// operation of that name), a handler whose function doesn't fit its operation (see
/// `OperationHandler` and `DynamicOperationHandler`; a synchronous handler's return type must
/// coerce to the operation's output type), and handlers taking receivers of different types.
pub fn ServiceHandler(comptime Service: type, comptime handlers: anytype) type {
    if (comptime serviceHandlerError(Service, handlers)) |message| @compileError(message);
    const service = Service.service_name;
    const ops = comptime ops: {
        var list: [Service.operation_defs.len]Operation = undefined;
        for (&list, Service.operation_defs) |*entry, Op| {
            const H = handlerFor(handlers, Op.operation_name);
            const Impl = Implementation(service, Op, H.function);
            entry.* = .{ .name = Op.operation_name, .kind = Impl.kind, .start = &Impl.start, .cancel = &Impl.cancel };
        }
        break :ops list;
    };
    const dyn_op: ?*const Operation = comptime blk: {
        for (0..handlers.len) |i| if (isDynamicOperationHandler(handlers[i])) {
            const Impl = DynamicImplementation(service, handlers[i].function);
            break :blk &Operation{ .name = "", .kind = .dynamic, .start = &Impl.start, .cancel = &Impl.cancel };
        };
        break :blk null;
    };
    const R = comptime receiverOf(Service, handlers);
    return struct {
        pub const ServiceDefinition = Service;
        pub const service_name = service;
        /// The type that handlers taking a receiver are bound to; `void` when none does.
        pub const Receiver = R;
        /// The service's operations, in the order of `Service`.
        pub const operations: []const Operation = &ops;
        /// Experimental: may change or be removed without notice.
        /// Fallback dynamic operation handler for operation names not in `operations`, or null.
        pub const dynamic_operation: ?*const Operation = dyn_op;

        /// The registration when no handler takes a receiver. Otherwise use `with`.
        pub const registered: Registered = if (R != void)
            @compileError("nexus service \"" ++ service ++ "\" has handlers taking *" ++ @typeName(R) ++ "; register it with registerNexusServiceWith and an instance")
        else
            .{ .name = service, .operations = operations, .dynamic_operation = dynamic_operation };

        /// The registration binding the handlers that take a receiver to `receiver`, which
        /// must outlive the worker and be safe to use from several handlers at once.
        pub fn with(receiver: *Receiver) Registered {
            return .{ .name = service, .operations = operations, .dynamic_operation = dynamic_operation, .receiver = receiver };
        }
    };
}

/// Experimental: may change or be removed without notice.
/// Defines a Nexus service whose operations are all handled dynamically by `func` (see
/// `DynamicOperationHandler` for the accepted function shapes). Register the result with
/// `Worker.registerNexusService`, or with `Worker.registerNexusServiceWith` when `func` takes
/// a receiver.
pub fn DynamicServiceHandler(comptime name: []const u8, comptime func: anytype) type {
    if (comptime dynamicServiceHandlerError(name, func)) |message| @compileError(message);
    const shape = comptime handlerShape(name, null, func).ok;
    const Impl = DynamicImplementation(name, func);
    const op: Operation = .{ .name = "", .kind = .dynamic, .start = &Impl.start, .cancel = &Impl.cancel };
    return struct {
        /// Experimental: may change or be removed without notice.
        /// The service's name on the wire.
        pub const service_name = name;
        /// Experimental: may change or be removed without notice.
        /// The type that the dynamic handler's receiver is bound to; `void` when it takes none.
        pub const Receiver = shape.Receiver;
        /// Experimental: may change or be removed without notice.
        /// No static operations; every operation falls back to `dynamic_operation`.
        pub const operations: []const Operation = &.{};
        /// Experimental: may change or be removed without notice.
        /// The service's dynamic operation handler.
        pub const dynamic_operation: *const Operation = &op;

        /// Experimental: may change or be removed without notice.
        /// The registration when the handler takes no receiver. Otherwise use `with`.
        pub const registered: Registered = if (Receiver != void)
            @compileError("nexus service \"" ++ name ++ "\" has handlers taking *" ++ @typeName(Receiver) ++ "; register it with registerNexusServiceWith and an instance")
        else
            .{ .name = name, .operations = operations, .dynamic_operation = dynamic_operation };

        /// Experimental: may change or be removed without notice.
        /// The registration binding the dynamic handler's receiver to `receiver`, which must
        /// outlive the worker and be safe to use from several handlers at once.
        pub fn with(receiver: *Receiver) Registered {
            return .{ .name = name, .operations = operations, .dynamic_operation = dynamic_operation, .receiver = receiver };
        }
    };
}

fn dynamicServiceHandlerError(comptime name: []const u8, comptime func: anytype) ?[]const u8 {
    if (name.len == 0) return "nexus.DynamicServiceHandler: the service name is empty; name the service";
    return switch (handlerShape(name, null, func)) {
        .ok => null,
        .bad => |message| message,
    };
}

fn handlerFor(comptime handlers: anytype, comptime op_name: []const u8) type {
    for (0..handlers.len) |i| if (isOperationHandler(handlers[i]) and std.mem.eql(u8, handlers[i].Operation.operation_name, op_name)) return handlers[i];
    unreachable;
}

fn receiverOf(comptime Service: type, comptime handlers: anytype) type {
    @setEvalBranchQuota(100_000);
    var R: type = void;
    for (0..handlers.len) |i| {
        const Op = if (isDynamicOperationHandler(handlers[i])) null else handlers[i].Operation;
        const s = handlerShape(Service.service_name, Op, handlers[i].function).ok;
        if (s.bound) R = s.Receiver;
    }
    return R;
}

fn serviceHandlerError(comptime Service: type, comptime handlers: anytype) ?[]const u8 {
    @setEvalBranchQuota(100_000);
    if (!isServiceDef(Service)) return "nexus.ServiceHandler takes a nexus.ServiceDef, not " ++ @typeName(Service);
    const service = Service.service_name;
    const what = "nexus service \"" ++ service ++ "\"";
    const H = @TypeOf(handlers);
    const tuple = switch (@typeInfo(H)) {
        .@"struct" => |s| s.is_tuple,
        else => false,
    };
    if (!tuple) return what ++ ": ServiceHandler takes a tuple of nexus.OperationHandler types, not " ++ @typeName(H);
    var receiver: ?struct { type, []const u8 } = null;
    var dynamic_seen = false;
    for (@typeInfo(H).@"struct".field_types, 0..) |F, i| {
        if (F != type or (!isOperationHandler(handlers[i]) and !isDynamicOperationHandler(handlers[i])))
            return std.fmt.comptimePrint("{s}: element {d} of the handlers tuple is not a nexus.OperationHandler(Op, function) or nexus.DynamicOperationHandler(function) type", .{ what, i });
        const shape_res, const label = if (isDynamicOperationHandler(handlers[i])) blk: {
            if (dynamic_seen)
                return what ++ " has more than one dynamic operation handler; bind at most one nexus.DynamicOperationHandler per service";
            dynamic_seen = true;
            break :blk .{ handlerShape(service, null, handlers[i].function), "the dynamic operation" };
        } else blk: {
            const Op = handlers[i].Operation;
            if (!isOperationDef(Op))
                return std.fmt.comptimePrint("{s}: handler {d} names {s}, not a nexus.OperationDef", .{ what, i, @typeName(Op) });
            const op = Op.operation_name;
            const op_what = what ++ " operation \"" ++ op ++ "\"";
            const D = Service.operationNamed(op) orelse {
                var names: []const u8 = "";
                for (Service.operation_defs, 0..) |S, k| names = names ++ (if (k > 0) ", " else "") ++ "\"" ++ S.operation_name ++ "\"";
                return what ++ " has no operation \"" ++ op ++ "\", but a handler is bound to it; its operations are " ++ names;
            };
            if (D.Input != Op.Input or D.Output != Op.Output)
                return op_what ++ " takes " ++ @typeName(D.Input) ++ " and returns " ++ @typeName(D.Output) ++ ", but the handler is bound to an OperationDef of that name taking " ++ @typeName(Op.Input) ++ " and returning " ++ @typeName(Op.Output);
            for (0..i) |j| if (isOperationHandler(handlers[j]) and std.mem.eql(u8, handlers[j].Operation.operation_name, op))
                return op_what ++ " has two handlers; bind each operation once";
            break :blk .{ handlerShape(service, Op, handlers[i].function), "operation \"" ++ op ++ "\"" };
        };
        switch (shape_res) {
            .bad => |message| return message,
            .ok => |s| if (s.bound) {
                if (receiver) |r| if (r[0] != s.Receiver)
                    return what ++ ": " ++ r[1] ++ "'s handler takes *" ++ @typeName(r[0]) ++ " and " ++ label ++ "'s takes *" ++ @typeName(s.Receiver) ++ "; one service handler binds one receiver";
                receiver = .{ s.Receiver, label };
            },
        }
    }
    for (Service.operation_defs) |D| {
        const bound = for (0..handlers.len) |i| {
            if (isOperationHandler(handlers[i]) and std.mem.eql(u8, handlers[i].Operation.operation_name, D.operation_name)) break true;
        } else false;
        if (!bound)
            return what ++ " operation \"" ++ D.operation_name ++ "\" has no handler; add nexus.OperationHandler(" ++ @typeName(D) ++ ", function) to the handlers";
    }
    return null;
}

// ---------------------------------------------------------------- failures

/// The kinds of handler error, with their names on the wire.
pub const HandlerErrorType = enum {
    /// The request is malformed: its input doesn't decode, or its token doesn't parse.
    bad_request,
    unauthenticated,
    unauthorized,
    /// The service, operation, or the operation's target doesn't exist.
    not_found,
    request_timeout,
    conflict,
    resource_exhausted,
    /// The handler failed; the default for errors a handler returns.
    internal,
    not_implemented,
    unavailable,
    upstream_timeout,

    /// The name on the wire, such as "BAD_REQUEST".
    pub fn wireName(t: HandlerErrorType) []const u8 {
        return switch (t) {
            inline else => |tag| comptime upper: {
                const name = @tagName(tag);
                var buf: [name.len]u8 = undefined;
                _ = std.ascii.upperString(&buf, name);
                const final = buf;
                break :upper &final;
            },
        };
    }

    /// The type named `name` on the wire, or null for a name this SDK doesn't know.
    pub fn fromWireName(name: []const u8) ?HandlerErrorType {
        inline for (@typeInfo(HandlerErrorType).@"enum".field_names) |field| {
            const t = @field(HandlerErrorType, field);
            if (std.mem.eql(u8, t.wireName(), name)) return t;
        }
        return null;
    }

    /// Whether the caller retries a handler error of this type that doesn't say otherwise:
    /// true for request_timeout, resource_exhausted, internal, unavailable, and
    /// upstream_timeout.
    pub fn retryableByDefault(t: HandlerErrorType) bool {
        return switch (t) {
            .request_timeout, .resource_exhausted, .internal, .unavailable, .upstream_timeout => true,
            .bad_request, .unauthenticated, .unauthorized, .not_found, .conflict, .not_implemented => false,
        };
    }
};

/// A failed request: the handler couldn't run the operation, as opposed to an operation that
/// ran and failed (`OperationError`). The caller retries it unless it is non-retryable.
pub const HandlerError = struct {
    /// What kind of error it is, which also decides whether it is retried by default.
    type: HandlerErrorType,
    /// What went wrong, for the caller's failure.
    message: []const u8,
    /// Overrides the type's default retry behavior.
    retry: Retry = .default,
    /// The failure behind the error, if any, which the caller sees as its cause.
    cause: ?failure_mod.Application = null,

    /// Whether the caller retries the request.
    pub const Retry = enum {
        /// As `HandlerErrorType.retryableByDefault` says for the type.
        default,
        retryable,
        non_retryable,
    };

    /// Whether the caller retries the request.
    pub fn retryable(e: HandlerError) bool {
        return switch (e.retry) {
            .default => e.type.retryableByDefault(),
            .retryable => true,
            .non_retryable => false,
        };
    }
};

/// An operation that ran and ended unsuccessfully. The caller sees the operation failed or
/// canceled and doesn't retry it.
pub const OperationError = struct {
    state: State,
    /// The message, and for a failed operation the type and details the caller sees on the
    /// failure's cause.
    failure: failure_mod.Application,

    /// How the operation ended, as the caller sees it.
    pub const State = enum { failed, canceled };
};

// ---------------------------------------------------------------- context

/// Experimental: errors of `Context.signalWorkflow` and `signalWorkflowByName`.
pub const SignalError = client_mod.SignalError || error{ NoClient, SignalAlreadySent };

/// Experimental: errors of `Context.signalWithStartWorkflow` and its ByName form.
pub const SignalWithStartError = client_mod.StartError || error{ NoClient, SignalAlreadySent };

/// Experimental: what a handler's signal-with-start did. Memory is `ctx.allocator()`'s.
pub const SignalWithStartResult = struct {
    workflow_id: []const u8,
    run_id: []const u8,
    /// True when the call started the run (including a retried request with the same ID that
    /// deduplicates against the start on Temporal Server 1.33 and later); false when it only
    /// signaled an already-running workflow.
    started: bool,
};

/// What a handler knows about the request it handles. Borrowed from the task: valid as long
/// as `ctx.allocator()` memory.
pub const Info = struct {
    service: []const u8,
    operation: []const u8,
    /// Identifies the start request; the caller sends the same ID when it retries a start.
    /// Empty for a cancel.
    request_id: []const u8 = "",
    /// The request's Nexus headers.
    headers: []const Header = &.{},
    /// Links to what scheduled the operation, such as the caller workflow's scheduling event.
    /// Empty for a cancel.
    links: []const Link = &.{},
    /// Where the server delivers an asynchronous operation's completion, and the headers it
    /// sends; empty for a cancel or a caller that takes no completion.
    callback_url: []const u8 = "",
    callback_headers: []const Header = &.{},
    /// The endpoint the caller called the operation through.
    endpoint: []const u8 = "",
    namespace: []const u8 = "",
    task_queue: []const u8 = "",
    /// When the caller stops waiting for this request, if it said.
    request_deadline: ?Io.Timestamp = null,

    /// The value of the request header `name` (compared case-insensitively), or null.
    pub fn header(i: *const Info, name: []const u8) ?[]const u8 {
        for (i.headers) |h| if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
        return null;
    }
};

/// Why a handler was canceled.
pub const CancelReason = enum(u8) {
    /// The request's deadline passed.
    timed_out,
    /// The worker is shutting down.
    worker_shutdown,
};

/// A handler's context. The worker builds one per request: `arena`, `io_`, and `info_` are
/// required, the rest default to "absent". `arena` must live until the request's response
/// has been sent: the operation's results and failures are allocated from it, and `info_`
/// borrows memory that lives as long. The handler uses the context from its own task;
/// `cancelReason` and `setCancelReason` are safe from any thread.
///
/// A handler fails in one of three ways:
/// - `ctx.fail(...)`: the operation failed. Not retried.
/// - `ctx.failCanceled(...)`: the operation was canceled. Not retried.
/// - `ctx.handlerError(...)`: the request failed with a handler error type, retried or not as
///   the type and `retry` say.
///
/// Any other error the handler returns is a handler error of type `internal` (retried) whose
/// cause is an application failure named after the error, except: `error.NotFound` (as the
/// client returns it for a workflow that doesn't exist) is `not_found`;
/// `error.SignalAlreadySent` (a second signal, see `signalWorkflowByName`) is `bad_request`,
/// not retried; and `error.WorkflowExecutionAlreadyStarted`,
/// `error.ActivityExecutionAlreadyStarted`, `error.InvalidOptions` and
/// `error.InvalidSearchAttribute` are a non-retryable `internal`. So is a definitive outcome
/// of waiting on a workflow, update, activity, or Nexus operation, which asking again cannot
/// change: `error.UpdateFailed`, `WorkflowFailed`, `WorkflowCanceled`, `WorkflowTerminated`,
/// `WorkflowTimedOut`, `WorkflowContinuedAsNew`, `ActivityFailed`, `ActivityCanceled`,
/// `ActivityTerminated`, `ActivityTimedOut`, `NexusOperationFailed`,
/// `NexusOperationCanceled`, `NexusOperationTerminated` and `NexusOperationTimedOut`. When the
/// wait that returned it (such as `WorkflowUpdateHandle.get`) was given `ctx.allocator()`, the
/// outcome's failure is the cause of the error's cause, and its message ends the handler
/// error's message. Errors from starting or
/// canceling an asynchronous operation's workflow or activity map the same way, and a start
/// or cancel the server rejects maps by its gRPC status: INVALID_ARGUMENT is `bad_request`; ALREADY_EXISTS,
/// FAILED_PRECONDITION and OUT_OF_RANGE a non-retryable `internal`; ABORTED and UNAVAILABLE
/// `unavailable`; RESOURCE_EXHAUSTED `resource_exhausted`; UNIMPLEMENTED `not_implemented`;
/// DEADLINE_EXCEEDED `upstream_timeout`; NOT_FOUND `not_found`; any other a retried
/// `internal`.
///
/// A request whose deadline passed (`cancelReason` is `timed_out`) sends no response, whatever
/// its handler returns after the cancel: the worker acknowledges the cancel to the core, the
/// caller's attempt times out, and the server retries the request until the caller's timeout.
/// A request canceled because the worker is shutting down (`worker_shutdown`) sends none
/// either when it comes to a handler error caused by `error.Canceled` (the handler returned
/// it, or a workflow start or cancel failed with it); anything else its handler returns is
/// reported as usual, since the server is still waiting for it.
pub const Context = struct {
    arena: Allocator,
    io_: Io,
    info_: Info,
    logger_: log.Logger = .{},
    /// The worker's client; null outside a worker unless a test sets one.
    client_: ?*client_mod.Client = null,
    /// Records with the operation's attributes; the worker frees it after the request.
    metrics_: metrics_mod.Handler = .noop,
    /// The request's outbound interceptors (`interceptor.NexusOperationOutbound`).
    outbound: []const interceptor.NexusOperationOutbound = &.{},
    /// What the client's propagators extracted from the request; written by the worker
    /// before the handler's task runs, and only read afterwards.
    propagated_: propagation.Values = .empty,
    /// Applied to the input before decoding and to a synchronous result after encoding:
    /// the client's (`client.Options.codecs`). Borrowed.
    codecs: []const converter.PayloadCodec = &.{},
    /// Experimental: the client's external storage (`client.Options.external_storage`),
    /// which stores the output after the codecs and resolves the input before them. Its
    /// drivers are borrowed.
    external_storage: ?converter.ExternalStorage = null,
    /// Applied to the failure of an `OnCompleteRequest` after codecs, external storage, and
    /// encoded failure attributes: the client's (`client.Options.failure_converter`).
    /// Borrowed.
    failure_converter: ?converter.FailureConverter = null,
    /// Set by `fail`, `failCanceled`, and `handlerError`, and reported when the handler
    /// returns the error they gave back.
    pending: ?union(enum) { operation: OperationError, handler: HandlerError } = null,
    /// The error the handler returned, set by the SDK when the request's failure is built
    /// from it; the worker then passes that failure through the client's failure converter
    /// (`client.Options.failure_converter`) with it.
    returned_error_: ?anyerror = null,
    /// Written once by the worker when a cancel arrives, possibly from another thread.
    cancel_reason_: std.atomic.Value(u8) = .init(not_canceled),
    /// Taken by the request's one signal (`signalWorkflow` and its kin) before it is sent,
    /// and given back when sending fails, so two tasks of a handler can't both send.
    signaled_: std.atomic.Value(bool) = .init(false),
    /// The links of what the handler signaled, allocated from `arena` by the task that holds
    /// `signaled_`; read once the handler has returned.
    response_links_: std.ArrayList(Link) = .empty,
    /// The failure behind the last outcome error (such as `error.UpdateFailed`) of a client
    /// wait given `allocator()`; `allocator()` is this slot's allocator over `arena`.
    outcome_: outcome.Slot = .{},
    /// Cached UUID generated by `requestId` when `info_.request_id` is empty so
    /// `DynamicResult.startWorkflow*`/`startActivity*`, `signalWorkflow*`, and dispatch
    /// internals all observe the same request ID within one request.
    generated_request_id_: ?[]const u8 = null,

    const not_canceled = std.math.maxInt(u8);

    /// Memory that lives until the request's response has been sent.
    pub fn allocator(ctx: *Context) Allocator {
        return ctx.outcome_.allocator(ctx.arena);
    }

    /// The worker's Io. Handlers may block, sleep, and do I/O on it. A cancel of the request
    /// (its deadline passing, or the worker shutting down) arrives as `std.Io` cancellation:
    /// the handler's next wait returns `error.Canceled`, and `cancelReason` says why.
    pub fn io(ctx: *Context) Io {
        return ctx.io_;
    }

    /// The request being handled. Valid as long as `allocator()` memory.
    pub fn info(ctx: *const Context) *const Info {
        return &ctx.info_;
    }

    /// The values the client's propagators (`client.Options.propagators`) extracted from the
    /// request's `propagation.nexus_header_name` header, as it arrived; empty when it carries
    /// none. Valid as long as `allocator()` memory.
    pub fn propagated(ctx: *const Context) *const propagation.Values {
        return &ctx.propagated_;
    }

    /// Experimental: the converter context of the request's payloads (input, synchronous
    /// result, failure): the namespace, `propagated()`, and `nexus` from `info()`. The
    /// workflow and activity fields are empty, since the caller is no workflow or activity
    /// of this worker. Borrows `ctx`.
    pub fn converterContext(ctx: *const Context) converter.Context {
        return .{
            .namespace = ctx.info_.namespace,
            .values = &ctx.propagated_,
            .nexus = .{ .endpoint = ctx.info_.endpoint, .service = ctx.info_.service, .operation = ctx.info_.operation },
        };
    }

    /// Why the request was canceled, or null if it hasn't been. Set before the cancel reaches
    /// the handler's `std.Io`.
    pub fn cancelReason(ctx: *const Context) ?CancelReason {
        const r = ctx.cancel_reason_.load(.acquire);
        return if (r == not_canceled) null else @fromBackingInt(@intCast(r));
    }

    /// Records why the request is being canceled, before its task is canceled. The first
    /// reason wins; returns whether this call set it. Called by the worker (any thread).
    pub fn setCancelReason(ctx: *Context, reason: CancelReason) bool {
        return ctx.cancel_reason_.cmpxchgStrong(not_canceled, @backingInt(reason), .acq_rel, .acquire) == null;
    }

    /// The client of the worker handling the request, for starting, signaling, and querying
    /// workflows (see `activity.Context.client` for why it is safe to share). Don't `close`
    /// it. Returns `error.NoClient` (logged) for a context built without one. Signals sent
    /// through it carry their own request IDs, are not limited to one per request, and are
    /// delivered again when the Nexus task is retried; `signalWorkflow` is deduplicated.
    pub fn client(ctx: *const Context) error{NoClient}!*client_mod.Client {
        return ctx.client_ orelse {
            ctx.logger_.warn("nexus.Context.client: this handler runs without a client", .{});
            return error.NoClient;
        };
    }

    /// Experimental: sends `Signal` (a `workflow.SignalDef`) with `args` through the worker's
    /// client, with the request's ID as the signal's request ID and the caller's links. An
    /// empty `run_id` is the latest run. See `signalWorkflowByName`.
    pub fn signalWorkflow(ctx: *Context, comptime Signal: type, workflow_id: []const u8, run_id: []const u8, args: Signal.Args) SignalError!void {
        return ctx.signalWorkflowByName(Signal.signal_name, workflow_id, run_id, args);
    }

    /// Experimental: `signalWorkflow` with the signal named at run time and `args` a tuple of
    /// its arguments.
    ///
    /// A request sends one signal, through this or `signalWithStartWorkflow`, because the
    /// signal carries the request's ID: a retried Nexus task sends it again with the same ID,
    /// and the server drops the copy. A second call while the first is in flight or after it
    /// succeeded returns `error.SignalAlreadySent` (logged), which a handler that returns it
    /// reports as a `bad_request` handler error; a call that failed may be repeated. Signals
    /// that need no deduplication go through `ctx.client()`. A signal does not use up the
    /// start: the handler may still return a `WorkflowStart` or `ActivityStart`. The
    /// response carries a link to the signal's event when the server returns one. The
    /// signal carries the request's propagated values. Returns `error.NoClient` (logged) for
    /// a context built without a client, and otherwise `Client.signalWorkflow`'s errors.
    pub fn signalWorkflowByName(ctx: *Context, signal_name: []const u8, workflow_id: []const u8, run_id: []const u8, args: anytype) SignalError!void {
        const c = try ctx.client();
        try ctx.claimSignal("signalWorkflow");
        errdefer ctx.signaled_.store(false, .release);
        try ctx.response_links_.ensureUnusedCapacity(ctx.arena, 1);
        const link = try c.signalNexusWorkflow(ctx.arena, signal_name, workflow_id, run_id, args, .{ .context = &ctx.propagated_ }, .{
            .request_id = try requestId(ctx),
            .links = ctx.info_.links,
        });
        if (link) |l| ctx.response_links_.appendAssumeCapacity(l);
    }

    /// Experimental: signal-with-start through the worker's client, with the request's ID as
    /// the request ID, which deduplicates both the start and the signal, and the caller's
    /// links. `options.id` must be set: an empty one returns `error.InvalidOptions` (logged),
    /// since a generated ID would start a new workflow on every retried task. An empty
    /// `options.task_queue` uses the worker's task queue and a null `options.context` the
    /// request's propagated values. It counts as the request's one signal, as
    /// `signalWorkflowByName` describes. The result's strings come from `allocator()`.
    pub fn signalWithStartWorkflow(ctx: *Context, comptime Workflow: type, options: client_mod.StartWorkflowOptions, args: Workflow.Args, comptime Signal: type, signal_args: Signal.Args) SignalWithStartError!SignalWithStartResult {
        return ctx.signalWithStartWorkflowByName(Workflow.workflow_name, options, args, Signal.signal_name, signal_args);
    }

    /// Experimental: `signalWithStartWorkflow` with the workflow type and the signal named at
    /// run time; `args` and `signal_args` are tuples of their arguments.
    pub fn signalWithStartWorkflowByName(ctx: *Context, workflow_type: []const u8, options: client_mod.StartWorkflowOptions, args: anytype, signal_name: []const u8, signal_args: anytype) SignalWithStartError!SignalWithStartResult {
        const c = try ctx.client();
        if (options.id.len == 0) {
            ctx.logger_.warn("nexus.Context.signalWithStartWorkflow: options.id is empty; set it, since a generated ID would start a new workflow on every retried task", .{ .WorkflowType = workflow_type });
            return error.InvalidOptions;
        }
        try ctx.claimSignal("signalWithStartWorkflow");
        errdefer ctx.signaled_.store(false, .release);
        try ctx.response_links_.ensureUnusedCapacity(ctx.arena, 1);
        var o = options;
        if (o.task_queue.len == 0) o.task_queue = ctx.info_.task_queue;
        if (o.context == null) o.context = &ctx.propagated_;
        const workflow_id = try ctx.arena.dupe(u8, o.id);
        const r = try c.signalWithStartNexusWorkflow(ctx.arena, workflow_type, o, args, signal_name, signal_args, .{
            .request_id = try requestId(ctx),
            .links = ctx.info_.links,
        });
        if (r.link) |l| ctx.response_links_.appendAssumeCapacity(l);
        return .{ .workflow_id = workflow_id, .run_id = r.run_id, .started = r.started };
    }

    /// Takes the request's one signal, or returns `error.SignalAlreadySent` (logged).
    fn claimSignal(ctx: *Context, comptime method: []const u8) error{SignalAlreadySent}!void {
        if (ctx.signaled_.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) return;
        ctx.logger_.warn("nexus.Context." ++ method ++ ": this request has already sent its signal; a request sends one, because its signals share the request's ID and the server would drop the second; send signals that need no deduplication through ctx.client()", .{});
        return error.SignalAlreadySent;
    }

    /// The logger the worker set up for the request, carrying its service and operation as
    /// fields and writing to the worker's sink (`worker.Options.logger`), as the request's
    /// outbound interceptors (`interceptor.NexusOperationOutbound.logger`) return it; the std
    /// log for a context built without one.
    pub fn logger(ctx: *const Context) log.Logger {
        if (ctx.outbound.len == 0) return ctx.logger_;
        return ctx.outboundNext().logger(.{});
    }

    fn outboundNext(ctx: *const Context) interceptor.NexusOperationOutbound.Next {
        return .{ .chain = ctx.outbound, .root = .{ .ptr = @constCast(ctx), .vtable = &outbound_root } };
    }

    const outbound_root: interceptor.NexusOperationOutbound.VTable = .{ .logger = rootLogger, .metrics = rootMetrics };

    fn rootMetrics(ptr: *anyopaque, _: interceptor.MetricsInput, _: interceptor.NexusOperationOutbound.Next) metrics_mod.Handler {
        const ctx: *const Context = @ptrCast(@alignCast(ptr));
        return ctx.metrics_;
    }

    fn rootLogger(ptr: *anyopaque, _: interceptor.LoggerInput, _: interceptor.NexusOperationOutbound.Next) log.Logger {
        const ctx: *const Context = @ptrCast(@alignCast(ptr));
        return ctx.logger_;
    }

    /// Records metrics through the client's exporter (`client.Options.metrics`); records
    /// nothing without one. Valid until the handler returns. Returned as the request's outbound
    /// interceptors (`interceptor.NexusOperationOutbound.metrics`) return it.
    pub fn metrics(ctx: *const Context) metrics_mod.Handler {
        var h = if (ctx.outbound.len == 0) ctx.metrics_ else ctx.outboundNext().metrics(.{});
        h.owned = false;
        return h;
    }

    /// Fails the operation: it ran, and its outcome is a failure with `a`'s message, type,
    /// and details. The caller doesn't retry it. Return the error this gives back. `a` is
    /// stored as given, not copied: its strings and details must live until the response has
    /// been sent, as `ctx.allocator()` memory does, so never point them at the handler's stack.
    /// The exceptions are the `a.details` list and the `a.cause` chain, which are copied into
    /// `ctx.allocator()` memory here.
    pub fn fail(ctx: *Context, a: failure_mod.Application) error{OperationFailed} {
        const app = failure_internal.keep(ctx.arena, a) catch blk: {
            ctx.logger_.warn("out of memory copying the details and cause of a Nexus operation failure; the failure is sent without them", .{ .message = a.message });
            var bare = a;
            bare.details = &.{};
            bare.cause = null;
            break :blk bare;
        };
        ctx.pending = .{ .operation = .{ .state = .failed, .failure = app } };
        return error.OperationFailed;
    }

    /// Ends the operation as canceled, with `message`. The caller doesn't retry it. Return the
    /// error this gives back. `message` is stored as given and must live until the response
    /// has been sent, as `ctx.allocator()` memory does.
    pub fn failCanceled(ctx: *Context, message: []const u8) error{OperationCanceled} {
        ctx.pending = .{ .operation = .{ .state = .canceled, .failure = .{ .message = message } } };
        return error.OperationCanceled;
    }

    /// Fails the request with a handler error, such as `.{ .type = .bad_request, .message =
    /// "the order ID is empty" }`. Return the error this gives back. `e` is stored as given:
    /// its message and the cause's strings and payload data must live until the response has
    /// been sent, as `ctx.allocator()` memory does. The cause's details list and cause chain
    /// are copied here.
    pub fn handlerError(ctx: *Context, e: HandlerError) error{HandlerError} {
        var kept = e;
        if (e.cause) |c| kept.cause = failure_internal.keep(ctx.arena, c) catch blk: {
            ctx.logger_.warn("out of memory copying the cause of a Nexus handler error; the error is sent without it", .{ .message = e.message });
            break :blk null;
        };
        ctx.pending = .{ .handler = kept };
        return error.HandlerError;
    }

    /// The result for `err`, returned by the handler of `operation` in `service`.
    fn errorResult(ctx: *Context, service: []const u8, operation: []const u8, err: anyerror) HandlerOutcome {
        ctx.returned_error_ = err;
        if (ctx.pending) |p| switch (p) {
            .operation => |o| if (err == error.OperationFailed or err == error.OperationCanceled) return .{ .operation_error = o },
            .handler => |h| if (err == error.HandlerError) return .{ .handler_error = h },
        };
        const what = ctx.arena.print("nexus operation \"{s}\" of service \"{s}\" failed", .{ operation, service }) catch "nexus operation failed";
        var e = plainError(ctx.arena, what, err);
        if (isOutcomeError(err)) if (ctx.outcome_.failureFor(err)) |f| {
            e.cause.?.cause = f;
            e.message = ctx.arena.print("{s}: {t}: {s}", .{ what, err, f.message }) catch e.message;
        };
        return .{ .handler_error = e };
    }
};

const HandlerOutcome = union(enum) { operation_error: OperationError, handler_error: HandlerError };

/// The handler error for a plain Zig error (see `Context`). `what` says what failed.
fn plainError(arena: Allocator, what: []const u8, err: anyerror) HandlerError {
    return rpcError(arena, what, err, null);
}

/// Whether `err` is a definitive outcome of waiting on a workflow, update, activity, or Nexus
/// operation: it ended this way, and asking again cannot change that.
fn isOutcomeError(err: anyerror) bool {
    const outcome_errors = [_]anyerror{
        error.UpdateFailed,             error.WorkflowFailed,         error.WorkflowCanceled,
        error.WorkflowTerminated,       error.WorkflowTimedOut,       error.WorkflowContinuedAsNew,
        error.ActivityFailed,           error.ActivityCanceled,       error.ActivityTerminated,
        error.ActivityTimedOut,         error.NexusOperationFailed,   error.NexusOperationCanceled,
        error.NexusOperationTerminated, error.NexusOperationTimedOut,
    };
    return std.mem.findScalar(anyerror, &outcome_errors, err) != null;
}

/// The handler error for `err` from a client call, which the server rejected with gRPC
/// status `rejected` when `err` is `error.RpcFailed` and the status is known (see `Context`).
/// Its message carries the server's.
fn rpcError(arena: Allocator, what: []const u8, err: anyerror, rejected: ?client_mod.RpcRejection) HandlerError {
    const plain = err == error.WorkflowExecutionAlreadyStarted or err == error.ActivityExecutionAlreadyStarted or err == error.InvalidOptions or err == error.InvalidSearchAttribute or isOutcomeError(err);
    var e: HandlerError = .{
        .type = if (err == error.NotFound) .not_found else if (err == error.SignalAlreadySent) .bad_request else .internal,
        .message = arena.print("{s}: {t}", .{ what, err }) catch @errorName(err),
        .retry = if (plain) .non_retryable else .default,
        .cause = .{ .message = @errorName(err), .type = @errorName(err) },
    };
    if (err != error.RpcFailed) return e;
    const r = rejected orelse return e;
    e.message = arena.print("{s}: the server rejected the call with gRPC status {t}: {s}", .{ what, r.code, r.message }) catch e.message;
    switch (r.code) {
        .invalid_argument => e.type = .bad_request,
        .already_exists, .failed_precondition, .out_of_range => e.retry = .non_retryable,
        .aborted, .unavailable => e.type = .unavailable,
        .resource_exhausted => e.type = .resource_exhausted,
        .unimplemented => e.type = .not_implemented,
        .deadline_exceeded => e.type = .upstream_timeout,
        .not_found => e.type = .not_found,
        else => {},
    }
    return e;
}

// ---------------------------------------------------------------- dispatch

/// What starting an operation came to. Slices the SDK produced (the result payload, the
/// token, the links, and the messages of errors it mapped) are allocated from the context's
/// `allocator()` or are static. An `operation_error` or `handler_error` the handler set with
/// `Context.fail`, `failCanceled`, or `handlerError` is returned as the handler gave it, so
/// its slices live as long as the handler made them live; those calls require that to be
/// until the response has been sent.
pub const StartResult = union(enum) {
    /// A synchronous operation finished with this output, encoded by the payload converter
    /// and the context's codecs.
    succeeded: Succeeded,
    /// An asynchronous operation started: the caller follows it by `token` and learns its
    /// outcome from the completion callback.
    started: Started,
    /// The operation ran and failed or was canceled.
    operation_error: OperationError,
    /// The request failed: the input didn't decode, the handler returned a handler error or
    /// a plain error, or starting the workflow failed.
    handler_error: HandlerError,

    /// A finished synchronous operation.
    pub const Succeeded = struct {
        /// The output as an encoded payload.
        result: Payload,
        /// Experimental: links to what the handler signaled, sent with the result.
        links: []const Link = &.{},
    };

    /// A started asynchronous operation.
    pub const Started = struct {
        /// Identifies the operation to `Operation.cancel`.
        token: []const u8,
        /// A link to the started workflow's start event or to the started activity, then
        /// the links to what the handler signaled.
        links: []const Link = &.{},
    };
};

/// What canceling an operation came to. The error's slices are allocated from the context's
/// `allocator()` or are static.
pub const CancelResult = union(enum) {
    /// The cancel was delivered: for a workflow-run operation, the workflow's cancellation
    /// was requested; for an activity-run operation, the activity's, which a running attempt
    /// sees at its next heartbeat.
    requested,
    /// A token that doesn't parse (`bad_request`), a workflow that doesn't exist
    /// (`not_found`), a synchronous operation (`not_implemented`), or a failed request.
    handler_error: HandlerError,
};

/// An operation as a worker stores it: type-erased calls that decode the input, run the
/// handler (on the receiver for handlers that take one), and encode the result. Both are
/// called on the task that handles the request, never fail outright (every failure is a
/// result), and borrow `ctx` and their other arguments for the call.
pub const Operation = struct {
    name: []const u8,
    kind: Kind,
    /// `input` is the request's payload, still encoded by the caller's codecs; null when the
    /// request carries none. `input` is borrowed for the call.
    start: *const fn (receiver: ?*anyopaque, ctx: *Context, input: ?Payload) StartResult,
    /// `token` is the one `start` returned in `StartResult.started`, borrowed for the call.
    cancel: *const fn (receiver: ?*anyopaque, ctx: *Context, token: []const u8) CancelResult,

    /// `sync` finishes in its start; `workflow_run` starts a workflow and finishes when the
    /// workflow closes; `activity_run` starts a standalone activity and finishes when the
    /// activity closes; `dynamic` (experimental) decides per request at run time.
    pub const Kind = enum { sync, workflow_run, activity_run, dynamic };
};

/// A service as a worker registers it; `operations` is static. Take it from
/// `ServiceHandler(...).registered`, `DynamicServiceHandler(...).registered`, or `.with(receiver)`
/// rather than building one by hand: those set `receiver` whenever a handler takes one, and an
/// operation whose handler takes a receiver must not be called with a null `receiver`.
pub const Registered = struct {
    name: []const u8,
    operations: []const Operation,
    /// Experimental: may change or be removed without notice.
    /// Fallback operation handler invoked for any operation name not in `operations`.
    dynamic_operation: ?*const Operation = null,
    receiver: ?*anyopaque = null,

    /// The operation called `name`, bound to the receiver, or null. Static `operations` take
    /// precedence over `dynamic_operation`.
    pub fn find(r: *const Registered, name: []const u8) ?BoundOperation {
        for (r.operations) |*op| if (std.mem.eql(u8, op.name, name)) return .{ .operation = op, .receiver = r.receiver };
        if (r.dynamic_operation) |op| return .{ .operation = op, .receiver = r.receiver };
        return null;
    }
};

/// An operation of a registered service, ready to call. Valid while the worker it came from.
pub const BoundOperation = struct {
    operation: *const Operation,
    receiver: ?*anyopaque,

    /// Starts the operation; see `Operation.start`.
    pub fn start(b: BoundOperation, ctx: *Context, input: ?Payload) StartResult {
        return b.operation.start(b.receiver, ctx, input);
    }

    /// Cancels the operation started with `token`; see `Operation.cancel`.
    pub fn cancel(b: BoundOperation, ctx: *Context, token: []const u8) CancelResult {
        return b.operation.cancel(b.receiver, ctx, token);
    }
};

/// Why `Worker.nexusOperation` found nothing. Both are reported to the caller as a
/// `not_found` handler error.
pub const LookupError = error{ ServiceNotFound, OperationNotFound };

fn operationWhat(a: Allocator, service: []const u8, operation: []const u8) []const u8 {
    return a.print("nexus operation \"{s}\" of service \"{s}\"", .{ operation, service }) catch "nexus operation";
}

fn Implementation(comptime service: []const u8, comptime Op: type, comptime func: anytype) type {
    const shape = handlerShape(service, Op, func).ok;
    const op = Op.operation_name;
    const what = "nexus operation \"" ++ op ++ "\" of service \"" ++ service ++ "\"";
    return struct {
        const kind: Operation.Kind = shape.kind;

        fn call(receiver: ?*anyopaque, ctx: *Context, input: Op.Input) shape.Return {
            const args = if (shape.takes_input) .{input} else .{};
            if (shape.bound) {
                const r: @typeInfo(@TypeOf(func)).@"fn".param_types[0].? = @ptrCast(@alignCast(receiver.?));
                return @call(.auto, func, .{ r, ctx } ++ args);
            }
            return @call(.auto, func, .{ctx} ++ args);
        }

        fn start(receiver: ?*anyopaque, ctx: *Context, input: ?Payload) StartResult {
            var failed: HandlerError = undefined;
            const in = if (comptime isOnCompleteRequest(Op.Input))
                decodeOnCompleteInput(Op.Input, what, ctx, input, &failed) catch return .{ .handler_error = failed }
            else
                decodeInput(Op.Input, what, ctx, input, &failed) catch return .{ .handler_error = failed };
            const value: shape.Value = if (@typeInfo(shape.Return) == .error_union)
                call(receiver, ctx, in) catch |err| return switch (ctx.errorResult(service, op, err)) {
                    .operation_error => |e| .{ .operation_error = e },
                    .handler_error => |e| .{ .handler_error = e },
                }
            else
                call(receiver, ctx, in);
            if (comptime isOnCompleteRequest(Op.Input)) return encodeOnCompleteOutput(what, ctx);
            if (comptime kind == .workflow_run) return startWorkflowInternal(what, ctx, shape.Value.Workflow.workflow_name, value.options, value.args);
            if (comptime kind == .activity_run) return startActivityInternal(what, ctx, shape.Value.Activity.activity_name, value.options, value.args);
            return encodeOutput(ctx, value);
        }

        fn cancel(_: ?*anyopaque, ctx: *Context, token: []const u8) CancelResult {
            if (comptime kind == .workflow_run) return cancelWorkflow(what, ctx, token);
            if (comptime kind == .activity_run) return cancelActivity(what, ctx, token);
            return .{ .handler_error = .{ .type = .not_implemented, .message = what ++ " is synchronous: it finishes in its start, so there is nothing to cancel" } };
        }

        fn encodeOutput(ctx: *Context, value: Op.Output) StartResult {
            const payload = converter.toPayloadWithContext(ctx.arena, &ctx.converterContext(), value) catch return outOfMemory(ctx.arena, what);
            return encodeStoredOutput(what, ctx, payload);
        }
    };
}

fn DynamicImplementation(comptime service: []const u8, comptime func: anytype) type {
    const shape = handlerShape(service, null, func).ok;
    return struct {
        fn call(receiver: ?*anyopaque, ctx: *Context, input: converter.EncodedValue) shape.Return {
            if (shape.bound) {
                const r: @typeInfo(@TypeOf(func)).@"fn".param_types[0].? = @ptrCast(@alignCast(receiver.?));
                return @call(.auto, func, .{ r, ctx, input });
            }
            return @call(.auto, func, .{ ctx, input });
        }

        fn start(receiver: ?*anyopaque, ctx: *Context, input: ?Payload) StartResult {
            const what = operationWhat(ctx.arena, service, ctx.info_.operation);
            var decoded: ?Payload = null;
            if (input) |p| {
                var failed: HandlerError = undefined;
                decoded = decodeStoredInput(what, ctx, p, &failed) catch return .{ .handler_error = failed };
            }
            const conv_ctx = ctx.converterContext();
            const encoded_input: converter.EncodedValue = .{ .payload = decoded, .context = &conv_ctx };
            const result: DynamicResult = if (@typeInfo(shape.Return) == .error_union)
                call(receiver, ctx, encoded_input) catch |err| return switch (ctx.errorResult(service, ctx.info_.operation, err)) {
                    .operation_error => |e| .{ .operation_error = e },
                    .handler_error => |e| .{ .handler_error = e },
                }
            else
                call(receiver, ctx, encoded_input);
            return switch (result) {
                .sync => |payload| encodeStoredOutput(what, ctx, payload),
                .workflow => |w| startWorkflowInternal(what, ctx, w.workflow_type, w.options, w.args),
                .activity => |act| startActivityInternal(what, ctx, act.activity_type, act.options, act.args),
            };
        }

        fn cancel(_: ?*anyopaque, ctx: *Context, token: []const u8) CancelResult {
            return cancelDynamic(operationWhat(ctx.arena, service, ctx.info_.operation), ctx, token);
        }
    };
}

/// Resolves external storage and decodes wire codecs on `payload` using `ctx.converterContext()`.
fn decodeStoredInput(what: []const u8, ctx: *Context, payload: Payload, failed: *HandlerError) error{Failed}!Payload {
    if (ctx.codecs.len == 0 and ctx.external_storage == null) return payload;
    const a = ctx.arena;
    const storage = if (ctx.external_storage) |*s| s else null;
    const decoded = converter.decodeStoredPayloads(ctx.codecs, storage, .resolve, a, ctx.io_, &ctx.converterContext(), &.{payload}) catch |err| {
        failed.* = .{
            .type = .internal,
            .message = if (err == error.StorageFailed)
                a.print("{s}: retrieving its input from external storage failed: StorageFailed", .{what}) catch "retrieving Nexus operation input from external storage failed: StorageFailed"
            else
                a.print("{s}: decoding its input with the client's codecs failed: {t}", .{ what, err }) catch "decoding Nexus operation input with the client's codecs failed",
        };
        return error.Failed;
    };
    return decoded[0];
}

/// Encodes a synchronous `payload` through `ctx.codecs` and `ctx.external_storage` using
/// `ctx.converterContext()`.
fn encodeStoredOutput(what: []const u8, ctx: *Context, payload: Payload) StartResult {
    if (ctx.codecs.len == 0 and ctx.external_storage == null) return .{ .succeeded = .{ .result = payload, .links = ctx.response_links_.items } };
    const a = ctx.arena;
    const storage = if (ctx.external_storage) |*s| s else null;
    const encoded = converter.encodeStoredPayloads(ctx.codecs, storage, a, ctx.io_, &ctx.converterContext(), &.{payload}) catch |err| return .{ .handler_error = .{
        .type = .internal,
        .message = if (err == error.StorageFailed)
            a.print("{s}: storing its output in external storage failed: StorageFailed", .{what}) catch "storing Nexus operation output in external storage failed: StorageFailed"
        else
            a.print("{s}: encoding its output with the client's codecs failed: {t}", .{ what, err }) catch "encoding Nexus operation output with the client's codecs failed",
    } };
    return .{ .succeeded = .{ .result = encoded[0], .links = ctx.response_links_.items } };
}

/// Decodes `input` as `T`: through the context's codecs, then the payload converter. On
/// failure, `failed` says why.
fn decodeInput(comptime T: type, comptime what: []const u8, ctx: *Context, input: ?Payload, failed: *HandlerError) error{Failed}!T {
    if (T == void) return {};
    const a = ctx.arena;
    var payload = input orelse {
        if (@typeInfo(T) == .optional) return null;
        failed.* = .{ .type = .bad_request, .message = what ++ " takes an input of type " ++ @typeName(T) ++ ", but the request carries none", .retry = .non_retryable };
        return error.Failed;
    };
    payload = try decodeStoredInput(what, ctx, payload, failed);
    return converter.fromPayloadWithContext(T, a, &ctx.converterContext(), payload) catch |err| {
        if (err == error.OutOfMemory) {
            failed.* = .{ .type = .internal, .message = what ++ ": out of memory decoding its input" };
            return error.Failed;
        }
        failed.* = .{
            .type = .bad_request,
            .message = a.print("{s}: its input doesn't decode as {s}: {t} (encoding \"{s}\")", .{ what, @typeName(T), err, converter.encodingOf(payload) orelse "none" }) catch what ++ ": its input doesn't decode as " ++ @typeName(T),
            .retry = .non_retryable,
        };
        return error.Failed;
    };
}

/// Decodes an `OnCompleteRequest` envelope into `Req`: unwraps the outer protobuf envelope
/// without user codecs or external storage, applies codecs/external storage and failure
/// attribute decoding to inner payloads, runs `ctx.failure_converter` on failures, and
/// converts `result.success` / `source_context` with `ctx.converterContext()`.
fn decodeOnCompleteInput(comptime Req: type, comptime what: []const u8, ctx: *Context, input: ?Payload, failed: *HandlerError) error{Failed}!Req {
    const a = ctx.arena;
    const payload = input orelse {
        failed.* = .{
            .type = .bad_request,
            .message = what ++ " takes a completion notification (OnCompleteRequest), but the request carries no input",
            .retry = .non_retryable,
        };
        return error.Failed;
    };
    var raw_req = system.decodeOnCompleteRequest(a, payload) catch |err| switch (err) {
        error.OutOfMemory => {
            failed.* = .{ .type = .internal, .message = what ++ ": out of memory decoding its OnCompleteRequest envelope" };
            return error.Failed;
        },
        error.InvalidPayload => {
            failed.* = .{
                .type = .bad_request,
                .message = a.print("{s}: its input is not a valid OnCompleteRequest envelope (encoding \"{s}\", messageType \"{s}\")", .{
                    what,
                    converter.encodingOf(payload) orelse "none",
                    system.messageTypeOf(payload) orelse "none",
                }) catch what ++ ": its input is not a valid OnCompleteRequest envelope",
                .retry = .non_retryable,
            };
            return error.Failed;
        },
    };
    const conv_ctx = ctx.converterContext();
    const pipeline: payload_pass.Pipeline = .{
        .codecs = ctx.codecs,
        .storage = if (ctx.external_storage) |*s| s else null,
    };
    if (!pipeline.isEmpty()) {
        payload_pass.decodeMessage(system.OnCompleteRequest, &raw_req, pipeline, a, ctx.io_, &conv_ctx) catch |err| {
            failed.* = .{
                .type = .internal,
                .message = if (err == error.StorageFailed)
                    a.print("{s}: retrieving its input from external storage failed: StorageFailed", .{what}) catch "retrieving Nexus operation input from external storage failed: StorageFailed"
                else
                    a.print("{s}: decoding its input with the client's codecs failed: {t}", .{ what, err }) catch "decoding Nexus operation input with the client's codecs failed",
            };
            return error.Failed;
        };
    }
    failure_mod.decodeAttributes(system.OnCompleteRequest, &raw_req, a) catch {
        failed.* = .{ .type = .internal, .message = what ++ ": out of memory decoding its failure attributes" };
        return error.Failed;
    };
    const raw_result = raw_req.result orelse {
        failed.* = .{
            .type = .bad_request,
            .message = what ++ ": received an OnCompleteRequest with neither a success payload nor a failure",
            .retry = .non_retryable,
        };
        return error.Failed;
    };
    const result: Req.Result = switch (raw_result) {
        .success => |p| if (Req.Output == void)
            .{ .success = {} }
        else
            .{ .success = converter.fromPayloadWithContext(Req.Output, a, &conv_ctx, p) catch |err| {
                if (err == error.OutOfMemory) {
                    failed.* = .{ .type = .internal, .message = what ++ ": out of memory decoding its result.success payload" };
                    return error.Failed;
                }
                failed.* = .{
                    .type = .bad_request,
                    .message = a.print("{s}: its result.success payload doesn't decode as {s}: {t} (encoding \"{s}\")", .{
                        what,
                        @typeName(Req.Output),
                        err,
                        converter.encodingOf(p) orelse "none",
                    }) catch what ++ ": its result.success payload doesn't decode as " ++ @typeName(Req.Output),
                    .retry = .non_retryable,
                };
                return error.Failed;
            } },
        .failure => |f| blk: {
            var converted = f;
            if (ctx.failure_converter) |fc| {
                converted = fc.fromFailure(a, &conv_ctx, converted) catch {
                    failed.* = .{ .type = .internal, .message = what ++ ": out of memory converting its failure" };
                    return error.Failed;
                };
            }
            break :blk .{ .failure = converted };
        },
    };
    const source_context: @FieldType(Req, "source_context") = if (Req.SourceContext == void) {} else if (raw_req.source_context) |p|
        converter.fromPayloadWithContext(?Req.SourceContext, a, &conv_ctx, p) catch |err| {
            if (err == error.OutOfMemory) {
                failed.* = .{ .type = .internal, .message = what ++ ": out of memory decoding its source_context payload" };
                return error.Failed;
            }
            failed.* = .{
                .type = .bad_request,
                .message = a.print("{s}: its source_context payload doesn't decode as {s}: {t} (encoding \"{s}\")", .{
                    what,
                    @typeName(Req.SourceContext),
                    err,
                    converter.encodingOf(p) orelse "none",
                }) catch what ++ ": its source_context payload doesn't decode as " ++ @typeName(Req.SourceContext),
                .retry = .non_retryable,
            };
            return error.Failed;
        }
    else
        null;
    return .{ .result = result, .source_context = source_context };
}

/// Emits a marked `OnCompleteResponse` system envelope bypassing user codecs and external
/// storage while preserving `ctx.response_links_`.
fn encodeOnCompleteOutput(comptime what: []const u8, ctx: *Context) StartResult {
    const payload = system.envelope(ctx.arena, system.OnCompleteResponse{}) catch return outOfMemory(ctx.arena, what);
    return .{ .succeeded = .{ .result = payload, .links = ctx.response_links_.items } };
}

// ---------------------------------------------------------------- workflow-run operations

const token_header = "nexus-operation-token";
/// The operation token's header name before server 1.27, which workflow-run callbacks carry too.
const legacy_operation_id_header = "nexus-operation-id";

/// Starts `workflow_type` with `start_options` and `args` (either a comptime tuple or
/// pre-encoded `[]const Payload`), returning its operation token and links.
fn startWorkflowInternal(what: []const u8, ctx: *Context, workflow_type: []const u8, start_options: client_mod.StartWorkflowOptions, args: anytype) StartResult {
    const a = ctx.arena;
    if (workflow_type.len == 0) return .{ .handler_error = .{
        .type = .bad_request,
        .message = a.print("{s} starts a workflow with an empty workflow_type; name the workflow", .{what}) catch "nexus operation starts a workflow with an empty workflow_type",
        .retry = .non_retryable,
    } };
    const c = ctx.client_ orelse return .{ .handler_error = .{
        .type = .internal,
        .message = a.print("{s} starts workflow \"{s}\", but its context has no client to start it with", .{ what, workflow_type }) catch "nexus operation has no client to start its workflow with",
        .retry = .non_retryable,
    } };
    const i = &ctx.info_;
    var options = start_options;
    if (options.context == null) options.context = &ctx.propagated_;
    const request_id = requestId(ctx) catch return outOfMemory(a, what);
    if (options.id.len == 0) options.id = request_id;
    if (options.task_queue.len == 0) options.task_queue = i.task_queue;
    const token = encodeWorkflowToken(a, c.namespace, options.id) catch return outOfMemory(a, what);
    const headers = callbackHeaders(ctx, token, true) catch return outOfMemory(a, what);

    var rejected: ?client_mod.RpcRejection = null;
    const started = c.startNexusWorkflow(a, workflow_type, options, args, .{
        .request_id = request_id,
        .callback_url = i.callback_url,
        .callback_headers = headers,
        .links = i.links,
        .nexus_context = ctx.converterContext().nexus,
        .rejection = &rejected,
    }) catch |err| return .{ .handler_error = rpcError(a, a.print("{s}: starting workflow \"{s}\" failed", .{ what, workflow_type }) catch "starting Nexus operation workflow failed", err, rejected) };
    const links = startedLinks(ctx, started.link) catch return outOfMemory(a, what);
    return .{ .started = .{ .token = token, .links = links } };
}

/// The links of a started operation: `own`, then those of the handler's signal.
fn startedLinks(ctx: *Context, own: Link) error{OutOfMemory}![]const Link {
    return std.mem.concat(ctx.arena, Link, &.{ &.{own}, ctx.response_links_.items });
}

/// The callback headers of an asynchronous start: the caller's, with `token` in place of
/// any operation token they carry. With `legacy_operation_id`, `token` also replaces any
/// `nexus-operation-id` header, which servers older than 1.27 read instead.
fn callbackHeaders(ctx: *Context, token: []const u8, legacy_operation_id: bool) error{OutOfMemory}![]const Header {
    const i = &ctx.info_;
    if (i.callback_url.len == 0) return &.{};
    var headers: std.ArrayList(Header) = .empty;
    try headers.ensureTotalCapacity(ctx.arena, i.callback_headers.len + 2);
    for (i.callback_headers) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, token_header)) continue;
        if (legacy_operation_id and std.ascii.eqlIgnoreCase(h.name, legacy_operation_id_header)) continue;
        headers.appendAssumeCapacity(h);
    }
    if (legacy_operation_id) headers.appendAssumeCapacity(.{ .name = legacy_operation_id_header, .value = token });
    headers.appendAssumeCapacity(.{ .name = token_header, .value = token });
    return headers.items;
}

/// The request's ID, or a fresh UUID cached on `ctx` for a context built without one.
fn requestId(ctx: *Context) error{OutOfMemory}![]const u8 {
    if (ctx.info_.request_id.len > 0) return ctx.info_.request_id;
    if (ctx.generated_request_id_) |id| return id;
    const id = try client_mod.uuid(ctx.arena, ctx.io_);
    ctx.generated_request_id_ = id;
    return id;
}

fn outOfMemory(a: Allocator, what: []const u8) StartResult {
    return .{ .handler_error = .{
        .type = .internal,
        .message = a.print("{s}: out of memory", .{what}) catch "nexus operation: out of memory",
    } };
}

/// Requests cancellation of the workflow a workflow-run operation's `token` names.
fn cancelWorkflow(what: []const u8, ctx: *Context, token: []const u8) CancelResult {
    const a = ctx.arena;
    var why: []const u8 = "";
    const t = decodeWorkflowToken(a, token, &why) catch |err| return .{ .handler_error = switch (err) {
        error.OutOfMemory => .{ .type = .internal, .message = a.print("{s}: out of memory decoding its operation token", .{what}) catch "out of memory decoding Nexus operation token" },
        error.InvalidToken => .{
            .type = .bad_request,
            .message = a.print("{s}: the operation token to cancel is not a workflow-run token: {s}", .{ what, why }) catch "the operation token to cancel is not a workflow-run token",
            .retry = .non_retryable,
        },
    } };
    const c = ctx.client_ orelse return .{ .handler_error = .{
        .type = .internal,
        .message = a.print("{s}: canceling its workflow needs a client, and its context has none", .{what}) catch "canceling Nexus operation workflow needs a client",
        .retry = .non_retryable,
    } };
    if (!std.mem.eql(u8, t.namespace, c.namespace)) return .{ .handler_error = .{
        .type = .bad_request,
        .message = a.print("{s}: the operation token names workflow \"{s}\" in namespace \"{s}\", but this worker's client is in namespace \"{s}\"", .{ what, t.workflow_id, t.namespace, c.namespace }) catch "the operation token names another namespace",
        .retry = .non_retryable,
    } };
    var rejected: ?client_mod.RpcRejection = null;
    c.cancelNexusWorkflow(a, t.workflow_id, &rejected) catch |err|
        return .{ .handler_error = rpcError(a, a.print("{s}: canceling workflow \"{s}\" failed", .{ what, t.workflow_id }) catch "canceling Nexus operation workflow failed", err, rejected) };
    return .requested;
}

/// A workflow-run operation token: `{"t":1,"ns":<namespace>,"wid":<workflow ID>}` as JSON,
/// base64url-encoded without padding, as other Temporal workers write it, so workers of a
/// mixed task queue cancel each other's operations.
const WorkflowToken = struct {
    namespace: []const u8,
    workflow_id: []const u8,
};

const workflow_token_type = 1;

fn encodeWorkflowToken(a: Allocator, namespace: []const u8, workflow_id: []const u8) error{OutOfMemory}![]const u8 {
    return encodeToken(a, .{ .t = @as(u8, workflow_token_type), .ns = namespace, .wid = workflow_id });
}

/// Parses a workflow-run token. On `error.InvalidToken`, `why` says what is wrong with it.
fn decodeWorkflowToken(a: Allocator, token: []const u8, why: *[]const u8) error{ OutOfMemory, InvalidToken }!WorkflowToken {
    const Fields = struct { t: i64, ns: []const u8, wid: ?[]const u8 = null, v: ?i64 = null };
    const fields = try parseToken(Fields, a, token, .{ workflow_token_type, "workflow run" }, why);
    const wid = fields.wid orelse "";
    if (wid.len == 0) {
        why.* = "it names no workflow ID";
        return error.InvalidToken;
    }
    return .{ .namespace = fields.ns, .workflow_id = wid };
}

/// The JSON fields of an operation token, checked to be version 0 and (when `expected` is
/// set) of the given token type. `Fields` has `t`, `ns` and an optional `v`.
fn parseToken(comptime Fields: type, a: Allocator, token: []const u8, comptime expected: ?struct { i64, []const u8 }, why: *[]const u8) error{ OutOfMemory, InvalidToken }!Fields {
    if (token.len == 0) {
        why.* = "the token is empty";
        return error.InvalidToken;
    }
    const decoder = std.base64.url_safe_no_pad.Decoder;
    const text = std.mem.trimEnd(u8, token, "=");
    const json = try a.alloc(u8, decoder.calcSizeForSlice(text) catch {
        why.* = "it is not base64url";
        return error.InvalidToken;
    });
    decoder.decode(json, text) catch {
        why.* = "it is not base64url";
        return error.InvalidToken;
    };
    const fields = std.json.parseFromSliceLeaky(Fields, a, json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        why.* = "it is not a JSON object with an integer \"t\" and a string \"ns\"";
        return error.InvalidToken;
    };
    if (expected) |e| if (fields.t != e[0]) {
        why.* = a.print("its type is {d}, not {d} (" ++ e[1] ++ ")", .{ fields.t, e[0] }) catch "its type is not " ++ e[1];
        return error.InvalidToken;
    };
    if (fields.v) |v| if (v != 0) {
        why.* = a.print("its version is {d}; this worker reads version 0", .{v}) catch "its version is not 0";
        return error.InvalidToken;
    };
    return fields;
}

/// Dispatches cancellation of a dynamic operation by inspecting the token's type (`t`).
fn cancelDynamic(what: []const u8, ctx: *Context, token: []const u8) CancelResult {
    const a = ctx.arena;
    const HeaderFields = struct { t: i64, ns: []const u8, v: ?i64 = null };
    var why: []const u8 = "";
    const fields = parseToken(HeaderFields, a, token, null, &why) catch |err| return .{ .handler_error = switch (err) {
        error.OutOfMemory => .{
            .type = .internal,
            .message = a.print("{s}: out of memory decoding its operation token", .{what}) catch "out of memory decoding Nexus operation token",
        },
        error.InvalidToken => .{
            .type = .bad_request,
            .message = a.print("{s}: the operation token to cancel is invalid: {s}", .{ what, why }) catch "the operation token to cancel is invalid",
            .retry = .non_retryable,
        },
    } };
    return switch (fields.t) {
        workflow_token_type => cancelWorkflow(what, ctx, token),
        activity_token_type => cancelActivity(what, ctx, token),
        else => .{ .handler_error = .{
            .type = .bad_request,
            .message = a.print("{s}: the operation token to cancel has unknown type {d}; expected {d} (workflow run) or {d} (activity run)", .{ what, fields.t, workflow_token_type, activity_token_type }) catch "the operation token to cancel has an unknown type",
            .retry = .non_retryable,
        } },
    };
}

fn encodeToken(a: Allocator, fields: anytype) error{OutOfMemory}![]const u8 {
    const json = try std.json.Stringify.valueAlloc(a, fields, .{ .escape_unicode = true });
    const encoder = std.base64.url_safe_no_pad.Encoder;
    const out = try a.alloc(u8, encoder.calcSize(json.len));
    return encoder.encode(out, json);
}

// ---------------------------------------------------------------- activity-run operations

/// Starts standalone activity `activity_type` with `start_options` and `args` (either a
/// comptime tuple or pre-encoded `[]const Payload`), returning its operation token and links.
fn startActivityInternal(what: []const u8, ctx: *Context, activity_type: []const u8, start_options: client_mod.StartActivityOptions, args: anytype) StartResult {
    const a = ctx.arena;
    if (activity_type.len == 0) return .{ .handler_error = .{
        .type = .bad_request,
        .message = a.print("{s} starts an activity with an empty activity_type; name the activity", .{what}) catch "nexus operation starts an activity with an empty activity_type",
        .retry = .non_retryable,
    } };
    var options = start_options;
    if (options.start_to_close_timeout == null and options.schedule_to_close_timeout == null) return .{ .handler_error = .{
        .type = .bad_request,
        .message = a.print("{s} starts activity \"{s}\" without a timeout; set options.start_to_close_timeout or options.schedule_to_close_timeout", .{ what, activity_type }) catch "nexus operation starts an activity without a timeout",
        .retry = .non_retryable,
    } };
    const c = ctx.client_ orelse return .{ .handler_error = .{
        .type = .internal,
        .message = a.print("{s} starts activity \"{s}\", but its context has no client to start it with", .{ what, activity_type }) catch "nexus operation has no client to start its activity with",
        .retry = .non_retryable,
    } };
    const i = &ctx.info_;
    if (options.context == null) options.context = &ctx.propagated_;
    const request_id = requestId(ctx) catch return outOfMemory(a, what);
    if (options.id.len == 0) options.id = request_id;
    if (options.task_queue.len == 0) options.task_queue = i.task_queue;
    // The run ID is not known before the start, so the callback's token names none.
    const callback_token = encodeActivityToken(a, c.namespace, options.id, "") catch return outOfMemory(a, what);
    const headers = callbackHeaders(ctx, callback_token, false) catch return outOfMemory(a, what);

    var rejected: ?client_mod.RpcRejection = null;
    const started = c.startNexusActivity(a, activity_type, options, args, .{
        .request_id = request_id,
        .callback_url = i.callback_url,
        .callback_headers = headers,
        .links = i.links,
        .nexus_context = ctx.converterContext().nexus,
        .rejection = &rejected,
    }) catch |err| return .{ .handler_error = rpcError(a, a.print("{s}: starting activity \"{s}\" failed", .{ what, activity_type }) catch "starting Nexus operation activity failed", err, rejected) };
    const token = encodeActivityToken(a, c.namespace, options.id, started.run_id) catch return outOfMemory(a, what);
    const links = startedLinks(ctx, started.link) catch return outOfMemory(a, what);
    return .{ .started = .{ .token = token, .links = links } };
}

/// Requests cancellation of the activity an activity-run operation's `token` names.
fn cancelActivity(what: []const u8, ctx: *Context, token: []const u8) CancelResult {
    const a = ctx.arena;
    var why: []const u8 = "";
    const t = decodeActivityToken(a, token, &why) catch |err| return .{ .handler_error = switch (err) {
        error.OutOfMemory => .{ .type = .internal, .message = a.print("{s}: out of memory decoding its operation token", .{what}) catch "out of memory decoding Nexus operation token" },
        error.InvalidToken => .{
            .type = .bad_request,
            .message = a.print("{s}: the operation token to cancel is not an activity-run token: {s}", .{ what, why }) catch "the operation token to cancel is not an activity-run token",
            .retry = .non_retryable,
        },
    } };
    const c = ctx.client_ orelse return .{ .handler_error = .{
        .type = .internal,
        .message = a.print("{s}: canceling its activity needs a client, and its context has none", .{what}) catch "canceling Nexus operation activity needs a client",
        .retry = .non_retryable,
    } };
    if (!std.mem.eql(u8, t.namespace, c.namespace)) return .{ .handler_error = .{
        .type = .bad_request,
        .message = a.print("{s}: the operation token names activity \"{s}\" in namespace \"{s}\", but this worker's client is in namespace \"{s}\"", .{ what, t.activity_id, t.namespace, c.namespace }) catch "the operation token names another namespace",
        .retry = .non_retryable,
    } };
    var rejected: ?client_mod.RpcRejection = null;
    c.cancelNexusActivity(a, t.activity_id, t.run_id, &rejected) catch |err|
        return .{ .handler_error = rpcError(a, a.print("{s}: canceling activity \"{s}\" failed", .{ what, t.activity_id }) catch "canceling Nexus operation activity failed", err, rejected) };
    return .requested;
}

/// An activity-run operation token: `{"t":2,"ns":<namespace>,"aid":<activity ID>,"rid":<run
/// ID>}` as JSON, base64url-encoded without padding. `rid` is left out when empty.
const ActivityToken = struct {
    namespace: []const u8,
    activity_id: []const u8,
    /// Empty for a token written before the activity started: its latest run.
    run_id: []const u8,
};

const activity_token_type = 2;

fn encodeActivityToken(a: Allocator, namespace: []const u8, activity_id: []const u8, run_id: []const u8) error{OutOfMemory}![]const u8 {
    if (run_id.len == 0) return encodeToken(a, .{ .t = @as(u8, activity_token_type), .ns = namespace, .aid = activity_id });
    return encodeToken(a, .{ .t = @as(u8, activity_token_type), .ns = namespace, .aid = activity_id, .rid = run_id });
}

/// Parses an activity-run token. On `error.InvalidToken`, `why` says what is wrong with it.
fn decodeActivityToken(a: Allocator, token: []const u8, why: *[]const u8) error{ OutOfMemory, InvalidToken }!ActivityToken {
    const Fields = struct { t: i64, ns: []const u8, aid: ?[]const u8 = null, rid: ?[]const u8 = null, v: ?i64 = null };
    const fields = try parseToken(Fields, a, token, .{ activity_token_type, "activity run" }, why);
    const aid = fields.aid orelse "";
    if (aid.len == 0) {
        why.* = "it names no activity ID";
        return error.InvalidToken;
    }
    return .{ .namespace = fields.ns, .activity_id = aid, .run_id = fields.rid orelse "" };
}

// ---------------------------------------------------------------- tests

const testing = std.testing;
const workflow = @import("workflow.zig");

const EchoInput = struct { message: []const u8 };
const EchoOutput = struct { message: []const u8, length: usize };
const Echo = OperationDef("echo", EchoInput, EchoOutput);
const Ping = OperationDef("ping", void, void);
const Shout = OperationDef("shout", []const u8, []const u8);
const Greet = OperationDef("greet", []const u8, []const u8);
const TestService = ServiceDef("test-service", .{ Echo, Ping, Shout, Greet });

const TestHandlers = struct {
    var pings: u32 = 0;

    fn echo(ctx: *Context, input: EchoInput) !EchoOutput {
        return .{ .message = try ctx.allocator().print("{s}/{s}", .{ ctx.info().operation, input.message }), .length = input.message.len };
    }

    fn ping(ctx: *Context) !void {
        _ = ctx;
        pings += 1;
    }

    fn shout(ctx: *Context, input: []const u8) ![]const u8 {
        if (std.mem.eql(u8, input, "fail")) return ctx.fail(.{ .message = "too quiet", .type = "Quiet", .details = &.{} });
        if (std.mem.eql(u8, input, "cancel")) return ctx.failCanceled("shouting stopped");
        if (std.mem.eql(u8, input, "bad")) return ctx.handlerError(.{ .type = .bad_request, .message = "nothing to shout" });
        if (std.mem.eql(u8, input, "retry")) return ctx.handlerError(.{ .type = .bad_request, .message = "try again", .retry = .retryable });
        if (std.mem.eql(u8, input, "plain")) return error.Hoarse;
        if (std.mem.eql(u8, input, "missing")) return error.NotFound;
        if (std.mem.eql(u8, input, "taken")) return error.WorkflowExecutionAlreadyStarted;
        return std.ascii.allocUpperString(ctx.allocator(), input);
    }

    const Greeter = struct {
        greeting: []const u8,
        calls: u32 = 0,
        fn greet(g: *Greeter, ctx: *Context, name: []const u8) ![]const u8 {
            g.calls += 1;
            return ctx.allocator().print("{s} {s}", .{ g.greeting, name });
        }
    };
};

const TestServiceHandler = ServiceHandler(TestService, .{
    OperationHandler(Echo, TestHandlers.echo),
    OperationHandler(Ping, TestHandlers.ping),
    OperationHandler(Shout, TestHandlers.shout),
    OperationHandler(Greet, TestHandlers.Greeter.greet),
});

fn testContext(arena: Allocator, operation: []const u8) Context {
    return .{ .arena = arena, .io_ = testing.io, .info_ = .{ .service = "test-service", .operation = operation, .namespace = "default" } };
}

fn startOp(arena: Allocator, reg: *const Registered, operation: []const u8, input: anytype) !StartResult {
    var ctx = testContext(arena, operation);
    const bound = reg.find(operation) orelse return error.TestUnexpectedResult;
    const payload: ?Payload = if (@TypeOf(input) == @TypeOf(null)) null else try converter.toPayload(arena, input);
    return bound.start(&ctx, payload);
}

test "a contract carries names and types, and a service knows its operations" {
    try testing.expectEqualStrings("echo", Echo.operation_name);
    try testing.expect(Echo.Input == EchoInput and Echo.Output == EchoOutput);
    try testing.expectEqualStrings("test-service", TestService.service_name);
    try testing.expectEqual(4, TestService.operation_defs.len);
    try testing.expect(TestService.hasOperation(Echo));
    try testing.expect(!TestService.hasOperation(OperationDef("echo", EchoInput, []const u8)));
    try testing.expect(!TestService.hasOperation(OperationDef("other", EchoInput, EchoOutput)));
    try testing.expect(TestService.operationNamed("ping").? == Ping);
    try testing.expect(TestServiceHandler.Receiver == TestHandlers.Greeter);
    try testing.expectEqual(Operation.Kind.sync, TestServiceHandler.operations[0].kind);
}

test "a synchronous operation decodes its input, runs, and encodes its output, as a function or a method" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);

    const echoed = try startOp(a, &reg, "echo", EchoInput{ .message = "hi" });
    const out = try converter.fromPayload(EchoOutput, a, echoed.succeeded.result);
    try testing.expectEqualStrings("echo/hi", out.message);
    try testing.expectEqual(2, out.length);

    const greeted = try startOp(a, &reg, "greet", @as([]const u8, "Temporal"));
    try testing.expectEqualStrings("\"Hello Temporal\"", greeted.succeeded.result.data);
    try testing.expectEqual(1, greeter.calls);
    try testing.expect(reg.find("nope") == null);
}

test "a synchronous handler may return a type that coerces to its operation's output type" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Upper = OperationDef("upper", []const u8, []const u8);
    const Fixed = OperationDef("fixed", void, []const u8);
    const Wide = OperationDef("wide", void, ?i64);
    const Maybe = OperationDef("maybe", []const u8, ?[]const u8);
    const H = struct {
        fn upper(ctx: *Context, input: []const u8) ![]u8 {
            return std.ascii.allocUpperString(ctx.allocator(), input);
        }
        fn fixed(_: *Context) *const [5:0]u8 {
            return "fixed";
        }
        fn wide(_: *Context) !u32 {
            return 4_000_000_000;
        }
        fn maybe(ctx: *Context, input: []const u8) !?[]u8 {
            if (input.len == 0) return null;
            return try ctx.allocator().dupe(u8, input);
        }
    };
    const Svc = ServiceDef("coercing", .{ Upper, Fixed, Wide, Maybe });
    const Handler = ServiceHandler(Svc, .{
        OperationHandler(Upper, H.upper),
        OperationHandler(Fixed, H.fixed),
        OperationHandler(Wide, H.wide),
        OperationHandler(Maybe, H.maybe),
    });
    const reg = Handler.registered;

    // The result encodes as the output type: a JSON string, not an array of bytes.
    const upper = try startOp(a, &reg, "upper", @as([]const u8, "quiet"));
    try testing.expectEqualStrings("\"QUIET\"", upper.succeeded.result.data);
    try testing.expectEqualStrings("QUIET", try converter.fromPayload([]const u8, a, upper.succeeded.result));
    const fixed = try startOp(a, &reg, "fixed", null);
    try testing.expectEqualStrings("\"fixed\"", fixed.succeeded.result.data);
    const wide = try startOp(a, &reg, "wide", null);
    try testing.expectEqual(@as(?i64, 4_000_000_000), try converter.fromPayload(?i64, a, wide.succeeded.result));
    const some = try startOp(a, &reg, "maybe", @as([]const u8, "x"));
    try testing.expectEqualStrings("\"x\"", some.succeeded.result.data);
    const none = try startOp(a, &reg, "maybe", @as([]const u8, ""));
    try testing.expect((try converter.fromPayload(?[]const u8, a, none.succeeded.result)) == null);
}

test "coercesTo accepts the coercions it lists and nothing else" {
    const yes = .{
        .{ []u8, []const u8 },   .{ [:0]u8, []const u8 },         .{ [:0]u8, [:0]const u8 },
        .{ *u32, *const u32 },   .{ *align(8) u32, *const u32 },  .{ [*]u8, [*]const u8 },
        .{ *[3]u8, []const u8 }, .{ *const [3:0]u8, []const u8 }, .{ *const [3:0]u8, [:0]const u8 },
        .{ *[3]u8, []u8 },       .{ u8, u16 },                    .{ u8, i9 },
        .{ i8, i64 },            .{ u32, u32 },                   .{ f32, f64 },
        .{ []u8, ?[]const u8 },  .{ ?[]u8, ?[]const u8 },         .{ u8, ?u64 },
        .{ ?*u32, ?*const u32 }, .{ ?[:0]u8, ?[]const u8 },       .{ EchoOutput, ?EchoOutput },
    };
    inline for (yes) |pair| {
        // Each listed pair really coerces: this line fails to compile otherwise.
        const coerced: pair[1] = @as(pair[0], undefined);
        _ = coerced;
    }
    inline for (yes) |pair| if (!comptime coercesTo(pair[0], pair[1])) {
        std.debug.print("{s} should coerce to {s}\n", .{ @typeName(pair[0]), @typeName(pair[1]) });
        return error.TestUnexpectedResult;
    };
    const no = .{
        .{ []const u8, []u8 },     .{ []const u8, [:0]const u8 },     .{ [:1]u8, [:0]const u8 },
        .{ *const u32, *u32 },     .{ *u32, *align(8) const u32 },    .{ []u8, [*]const u8 },
        .{ *u8, []const u8 },      .{ *[3]u8, []const u16 },          .{ *const [3]u8, []u8 },
        .{ *[3]u8, [:0]const u8 }, .{ *const [3:1]u8, [:0]const u8 }, .{ u16, u8 },
        .{ i8, u64 },              .{ u8, i8 },                       .{ f64, f32 },
        .{ u8, f32 },              .{ ?u8, u8 },                      .{ ?[]const u8, ?[]u8 },
        .{ ?u32, ?u64 },           .{ ?f32, ?f64 },                   .{ ?*const [3]u8, ?[]const u8 },
        .{ []u16, []const u8 },    .{ *volatile u8, *const u8 },      .{ EchoInput, EchoOutput },
        .{ [3]u8, []const u8 },
    };
    inline for (no) |pair| if (comptime coercesTo(pair[0], pair[1])) {
        std.debug.print("{s} should not coerce to {s}\n", .{ @typeName(pair[0]), @typeName(pair[1]) });
        return error.TestUnexpectedResult;
    };
}

test "a handler returning an optional that Zig won't coerce to the output's optional is a compile error naming the operation" {
    // Zig coerces ?F to ?C only for pointers that differ in const, sentinel or alignment, so
    // ?u32 for ?u64, ?f32 for ?f64 and ?*const [3]u8 for ?[]const u8 must be refused by
    // handlerShape, not left to fail inside the SDK with no service or operation named.
    const H = struct {
        fn int(_: *Context) !?u32 {
            return 3;
        }
        fn float(_: *Context) !?f32 {
            return 1.5;
        }
        fn array(_: *Context) !?*const [3]u8 {
            return "abc";
        }
    };
    inline for (.{
        .{ OperationDef("int", void, ?u64), H.int, "returns ?u32" },
        .{ OperationDef("float", void, ?f64), H.float, "returns ?f32" },
        .{ OperationDef("array", void, ?[]const u8), H.array, "returns ?*const [3]u8" },
    }) |case| switch (comptime handlerShape("svc", case[0], case[1])) {
        .ok => {
            std.debug.print("handlerShape accepted {s} for {s}\n", .{ case[2], @typeName(case[0].Output) });
            return error.TestExpectedCompileError;
        },
        .bad => |m| inline for (.{ "nexus service \"svc\" operation \"" ++ case[0].operation_name ++ "\"", case[2], "which does not coerce" }) |part| {
            if (std.mem.find(u8, m, part) == null) {
                std.debug.print("message {s}\n  lacks {s}\n", .{ m, part });
                return error.TestUnexpectedMessage;
            }
        },
    };
}

test "a callback's operation token headers replace the caller's, with the legacy operation ID only when asked" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var ctx = testContext(arena.allocator(), "run");
    ctx.info_.callback_url = "http://caller/callback";
    ctx.info_.callback_headers = &.{
        .{ .name = "Nexus-Operation-Id", .value = "stale-id" },
        .{ .name = "caller-header", .value = "caller-value" },
        .{ .name = "NEXUS-OPERATION-TOKEN", .value = "stale-token" },
    };
    const legacy = try callbackHeaders(&ctx, "the-token", true);
    try testing.expectEqual(3, legacy.len);
    try testing.expectEqualStrings("caller-header", legacy[0].name);
    try testing.expectEqualStrings("caller-value", legacy[0].value);
    try testing.expectEqualStrings(legacy_operation_id_header, legacy[1].name);
    try testing.expectEqualStrings("the-token", legacy[1].value);
    try testing.expectEqualStrings(token_header, legacy[2].name);
    try testing.expectEqualStrings("the-token", legacy[2].value);

    // Without it, a caller's own nexus-operation-id passes through untouched.
    const plain = try callbackHeaders(&ctx, "the-token", false);
    try testing.expectEqual(3, plain.len);
    try testing.expectEqualStrings("Nexus-Operation-Id", plain[0].name);
    try testing.expectEqualStrings("stale-id", plain[0].value);
    try testing.expectEqualStrings("caller-header", plain[1].name);
    try testing.expectEqualStrings(token_header, plain[2].name);
    try testing.expectEqualStrings("the-token", plain[2].value);

    // With no callback URL there is no callback, so no headers.
    ctx.info_.callback_url = "";
    try testing.expectEqual(0, (try callbackHeaders(&ctx, "the-token", true)).len);
}

test "an operation with void input and output takes no payload and returns a null payload" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);
    const before = TestHandlers.pings;
    const none = try startOp(a, &reg, "ping", null);
    try testing.expectEqualStrings("binary/null", converter.encodingOf(none.succeeded.result).?);
    _ = try startOp(a, &reg, "ping", {});
    try testing.expectEqual(before + 2, TestHandlers.pings);
}

test "operation failures and handler errors come out as the values the handler set" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);

    const failed = (try startOp(a, &reg, "shout", @as([]const u8, "fail"))).operation_error;
    try testing.expectEqual(OperationError.State.failed, failed.state);
    try testing.expectEqualStrings("too quiet", failed.failure.message);
    try testing.expectEqualStrings("Quiet", failed.failure.type);

    const canceled = (try startOp(a, &reg, "shout", @as([]const u8, "cancel"))).operation_error;
    try testing.expectEqual(OperationError.State.canceled, canceled.state);
    try testing.expectEqualStrings("shouting stopped", canceled.failure.message);

    const bad = (try startOp(a, &reg, "shout", @as([]const u8, "bad"))).handler_error;
    try testing.expectEqual(HandlerErrorType.bad_request, bad.type);
    try testing.expectEqualStrings("nothing to shout", bad.message);
    try testing.expect(!bad.retryable());
    try testing.expect((try startOp(a, &reg, "shout", @as([]const u8, "retry"))).handler_error.retryable());
}

test "a plain Zig error from a handler maps to a handler error as documented" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);

    const plain = (try startOp(a, &reg, "shout", @as([]const u8, "plain"))).handler_error;
    try testing.expectEqual(HandlerErrorType.internal, plain.type);
    try testing.expect(plain.retryable());
    try testing.expectEqualStrings("nexus operation \"shout\" of service \"test-service\" failed: Hoarse", plain.message);
    try testing.expectEqualStrings("Hoarse", plain.cause.?.type);

    const missing = (try startOp(a, &reg, "shout", @as([]const u8, "missing"))).handler_error;
    try testing.expectEqual(HandlerErrorType.not_found, missing.type);
    try testing.expect(!missing.retryable());

    const taken = (try startOp(a, &reg, "shout", @as([]const u8, "taken"))).handler_error;
    try testing.expectEqual(HandlerErrorType.internal, taken.type);
    try testing.expect(!taken.retryable());

    // Returning the error `fail` gives back without calling it is a plain error too.
    const S = struct {
        fn sneaky(_: *Context, _: []const u8) ![]const u8 {
            return error.OperationFailed;
        }
    };
    const H = ServiceHandler(ServiceDef("s", .{Shout}), .{OperationHandler(Shout, S.sneaky)});
    const sneaky = (try startOp(a, &H.registered, "shout", @as([]const u8, "x"))).handler_error;
    try testing.expectEqual(HandlerErrorType.internal, sneaky.type);
    try testing.expectEqualStrings("OperationFailed", sneaky.cause.?.type);
}

test "an input that doesn't decode, or is missing, is a non-retryable bad request" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);

    const wrong = (try startOp(a, &reg, "echo", @as(u32, 5))).handler_error;
    try testing.expectEqual(HandlerErrorType.bad_request, wrong.type);
    try testing.expect(!wrong.retryable());
    try testing.expect(std.mem.find(u8, wrong.message, "nexus operation \"echo\" of service \"test-service\": its input doesn't decode as") != null);

    var ctx = testContext(a, "echo");
    const unknown = reg.find("echo").?.start(&ctx, .{ .data = "??" });
    try testing.expectEqual(HandlerErrorType.bad_request, unknown.handler_error.type);

    const none = (try startOp(a, &reg, "echo", null)).handler_error;
    try testing.expectEqual(HandlerErrorType.bad_request, none.type);
    try testing.expect(std.mem.find(u8, none.message, "the request carries none") != null);
}

test "the input and a synchronous result go through the context's codecs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);

    const input = (try converter.encodePayloads(&codecs, a, testing.io, &.{try converter.toPayload(a, @as([]const u8, "Zig"))}))[0];
    var ctx = testContext(a, "greet");
    ctx.codecs = &codecs;
    const result = reg.find("greet").?.start(&ctx, input).succeeded.result;
    try testing.expectEqualStrings(converter.ZlibCodec.encoding, converter.encodingOf(result).?);
    const decoded = (try converter.decodePayloads(&codecs, a, testing.io, &.{result}))[0];
    try testing.expectEqualStrings("\"Hello Zig\"", decoded.data);
}

test "a Nexus handler decodes a codec-encoded storage reference input and passes namespace to StorageDriver.store" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const RecordingDriver = struct {
        inner: @import("testing.zig").MemoryStorageDriver,
        seen_namespace: []const u8 = "",
        seen_workflow_id: []const u8 = "unset",
        seen_activity_id: []const u8 = "unset",

        fn driver(d: *@This()) converter.StorageDriver {
            return .{ .name = "memory", .driver_type = "memory", .ptr = d, .vtable = &.{ .store = store, .retrieve = retrieve } };
        }
        fn store(ptr: *anyopaque, out_arena: Allocator, io_: Io, context: *const converter.Context, payloads: []const Payload) converter.StorageError![]converter.StorageClaim {
            const d: *@This() = @ptrCast(@alignCast(ptr));
            d.seen_namespace = context.namespace;
            d.seen_workflow_id = context.workflow_id;
            d.seen_activity_id = context.activity_id;
            return d.inner.driver().store(out_arena, io_, context, payloads);
        }
        fn retrieve(ptr: *anyopaque, out_arena: Allocator, io_: Io, claims: []const converter.StorageClaim) converter.StorageError![]Payload {
            const d: *@This() = @ptrCast(@alignCast(ptr));
            return d.inner.driver().retrieve(out_arena, io_, claims);
        }
    };

    var rec: RecordingDriver = .{ .inner = .init(testing.allocator, .{}) };
    defer rec.inner.deinit();
    const drivers = [_]converter.StorageDriver{rec.driver()};
    const storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 0 };
    const zlib: converter.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);

    var ctx = testContext(a, "greet");
    ctx.info_.namespace = "nexus-ns";
    ctx.codecs = &codecs;
    ctx.external_storage = storage;

    // Codec-encoded reference input.
    const plain_ref = (try converter.encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx.converterContext(), &.{try converter.toPayload(a, @as([]const u8, "Zig"))}))[0];
    const encoded_ref = try @import("converter/storage.zig").testCodecEncodedRef(&codecs, a, testing.io, &ctx.converterContext(), plain_ref, true);

    const result = reg.find("greet").?.start(&ctx, encoded_ref).succeeded.result;
    try testing.expect(converter.isStorageReference(result));
    try testing.expectEqualStrings("nexus-ns", rec.seen_namespace);
    try testing.expectEqualStrings("", rec.seen_workflow_id);
    try testing.expectEqualStrings("", rec.seen_activity_id);
    const decoded = (try converter.decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &ctx.converterContext(), &.{result}))[0];
    try testing.expectEqualStrings("Hello Zig", try converter.fromPayload([]const u8, a, decoded));
}

/// A value whose payload, and whose decoded text, name the Nexus context it was converted
/// with.
const ContextNamed = struct {
    text: []const u8 = "",

    fn describe(a: Allocator, context: *const converter.Context) error{OutOfMemory}![]const u8 {
        const n = context.nexus orelse return "no nexus";
        return a.print("{s}/{s}/{s} ns={s} wf={s}", .{ n.endpoint, n.service, n.operation, context.namespace, context.workflow_id });
    }

    pub fn toPayloadWithContext(v: ContextNamed, a: Allocator, context: *const converter.Context) error{OutOfMemory}!Payload {
        return converter.toPayload(a, try a.print("{s} -> {s}", .{ v.text, try describe(a, context) }));
    }

    pub fn fromPayloadWithContext(a: Allocator, context: *const converter.Context, _: Payload) converter.DecodeError!ContextNamed {
        return .{ .text = try describe(a, context) };
    }
};

test "a request's input and synchronous result are converted with its endpoint, service and operation" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Named = OperationDef("named", ContextNamed, ContextNamed);
    const S = ServiceDef("named-service", .{Named});
    const H = ServiceHandler(S, .{OperationHandler(Named, struct {
        fn f(_: *Context, in: ContextNamed) ContextNamed {
            return in;
        }
    }.f)});

    var ctx: Context = .{ .arena = a, .io_ = testing.io, .info_ = .{ .service = "named-service", .operation = "named", .namespace = "handler-ns", .endpoint = "ep" } };
    const context = ctx.converterContext();
    try testing.expectEqualStrings("ep", context.nexus.?.endpoint);
    try testing.expectEqualStrings("named-service", context.nexus.?.service);
    try testing.expectEqualStrings("named", context.nexus.?.operation);
    try testing.expect(context.values == ctx.propagated());
    const result = H.registered.find("named").?.start(&ctx, try converter.toPayload(a, @as([]const u8, "in"))).succeeded.result;
    try testing.expectEqualStrings("\"ep/named-service/named ns=handler-ns wf= -> ep/named-service/named ns=handler-ns wf=\"", result.data);

    // A request with no endpoint still carries the Nexus context, with an empty endpoint.
    ctx.info_.endpoint = "";
    try testing.expectEqualStrings("", ctx.converterContext().nexus.?.endpoint);
}

test "canceling a synchronous operation is not implemented" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var greeter: TestHandlers.Greeter = .{ .greeting = "Hello" };
    const reg = TestServiceHandler.with(&greeter);
    var ctx = testContext(arena.allocator(), "echo");
    const result = reg.find("echo").?.cancel(&ctx, "token");
    try testing.expectEqual(HandlerErrorType.not_implemented, result.handler_error.type);
}

test "handler error types have wire names and default retry behaviors" {
    try testing.expectEqualStrings("BAD_REQUEST", HandlerErrorType.bad_request.wireName());
    try testing.expectEqualStrings("UPSTREAM_TIMEOUT", HandlerErrorType.upstream_timeout.wireName());
    try testing.expectEqual(HandlerErrorType.resource_exhausted, HandlerErrorType.fromWireName("RESOURCE_EXHAUSTED").?);
    try testing.expectEqual(null, HandlerErrorType.fromWireName("bad_request"));
    try testing.expect(HandlerErrorType.internal.retryableByDefault());
    try testing.expect(!HandlerErrorType.not_found.retryableByDefault());
    try testing.expect(!(HandlerError{ .type = .internal, .message = "", .retry = .non_retryable }).retryable());
}

test "a context records the first cancel reason and reads headers case-insensitively" {
    var ctx: Context = .{ .arena = testing.allocator, .io_ = testing.io, .info_ = .{
        .service = "s",
        .operation = "o",
        .headers = &.{.{ .name = "Request-Timeout", .value = "10s" }},
    } };
    try testing.expectEqualStrings("10s", ctx.info().header("request-timeout").?);
    try testing.expectEqual(null, ctx.info().header("other"));
    try testing.expectEqual(null, ctx.cancelReason());
    try testing.expect(ctx.setCancelReason(.timed_out));
    try testing.expect(!ctx.setCancelReason(.worker_shutdown));
    try testing.expectEqual(CancelReason.timed_out, ctx.cancelReason().?);
    try testing.expectError(error.NoClient, ctx.client());
}

test "a workflow-run token has the shared JSON layout, and malformed tokens are rejected" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const token = try encodeWorkflowToken(a, "default", "order-1");
    // base64url of {"t":1,"ns":"default","wid":"order-1"}, no padding.
    try testing.expectEqualStrings("eyJ0IjoxLCJucyI6ImRlZmF1bHQiLCJ3aWQiOiJvcmRlci0xIn0", token);
    var why: []const u8 = "";
    const t = try decodeWorkflowToken(a, token, &why);
    try testing.expectEqualStrings("default", t.namespace);
    try testing.expectEqualStrings("order-1", t.workflow_id);
    // Padded, and with a version 0 and unknown fields, as other writers may send.
    _ = try decodeWorkflowToken(a, "eyJ0IjoxLCJucyI6ImRlZmF1bHQiLCJ3aWQiOiJvcmRlci0xIn0=", &why);
    const extra = try encodeBase64(a, "{\"v\":0,\"t\":1,\"ns\":\"\",\"wid\":\"w\",\"x\":true}");
    try testing.expectEqualStrings("w", (try decodeWorkflowToken(a, extra, &why)).workflow_id);
    // Non-ASCII survives the round trip.
    const unicode = try encodeWorkflowToken(a, "default", "bestellung-\u{fc}");
    try testing.expectEqualStrings("bestellung-\u{fc}", (try decodeWorkflowToken(a, unicode, &why)).workflow_id);

    for ([_][]const u8{
        "",
        "not base64!",
        try encodeBase64(a, "[1,2]"),
        try encodeBase64(a, "{\"t\":2,\"ns\":\"default\",\"wid\":\"w\"}"),
        try encodeBase64(a, "{\"t\":1,\"ns\":\"default\"}"),
        try encodeBase64(a, "{\"t\":1,\"ns\":\"default\",\"wid\":\"\"}"),
        try encodeBase64(a, "{\"t\":1,\"wid\":\"w\"}"),
        try encodeBase64(a, "{\"t\":1,\"ns\":\"default\",\"wid\":\"w\",\"v\":1}"),
    }) |bad| {
        why = "";
        try testing.expectError(error.InvalidToken, decodeWorkflowToken(a, bad, &why));
        try testing.expect(why.len > 0);
    }
}

fn encodeBase64(a: Allocator, text: []const u8) ![]const u8 {
    const encoder = std.base64.url_safe_no_pad.Encoder;
    return encoder.encode(try a.alloc(u8, encoder.calcSize(text.len)), text);
}

const WaitingWorkflow = struct {
    fn wait(ctx: *workflow.Context, name: []const u8) ![]const u8 {
        try ctx.sleep(.fromSeconds(3600));
        return name;
    }
    const Def = workflow.Def("NexusWaiting", wait);

    const Run = OperationDef("run", []const u8, []const u8);
    const Attach = OperationDef("attach", []const u8, []const u8);
    const Service = ServiceDef("run-service", .{ Run, Attach });

    fn run(ctx: *Context, input: []const u8) !WorkflowStart(Def) {
        return .{ .options = .{ .id = ctx.info().request_id }, .args = .{input} };
    }
    fn attach(_: *Context, input: []const u8) !WorkflowStart(Def) {
        return .{ .options = .{ .id = input, .id_conflict_policy = .use_existing }, .args = .{input} };
    }
    const Handler = ServiceHandler(Service, .{ OperationHandler(Run, run), OperationHandler(Attach, attach) });
};

test "a workflow-run operation's garbage token is a bad request, before any client call" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var ctx = testContext(arena.allocator(), "run");
    const op = WaitingWorkflow.Handler.registered.find("run").?;
    try testing.expectEqual(Operation.Kind.workflow_run, op.operation.kind);
    const result = op.cancel(&ctx, "garbage");
    try testing.expectEqual(HandlerErrorType.bad_request, result.handler_error.type);
    try testing.expect(std.mem.find(u8, result.handler_error.message, "not a workflow-run token") != null);
    // Starting needs a client.
    const started = op.start(&ctx, try converter.toPayload(arena.allocator(), @as([]const u8, "x")));
    try testing.expectEqual(HandlerErrorType.internal, started.handler_error.type);
}

test "a workflow-run operation starts its workflow with the request ID, callback and links, idempotently, and cancels it" {
    const testing_mod = @import("testing.zig");
    const env = try testing_mod.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const caller_link: Link = .{ .variant = .{ .workflow_event = .{
        .namespace = "default",
        .workflow_id = "caller-workflow",
        .run_id = "8b2f1c5e-6a3d-4f7e-9c1b-2d4e6f8a0b1c",
        .reference = .{ .event_ref = .{ .event_id = 5, .event_type = .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED } },
    } } };
    var ctx: Context = .{ .arena = a, .io_ = testing.io, .client_ = &env.client, .info_ = .{
        .service = "run-service",
        .operation = "run",
        .request_id = "nexus-request-1",
        .callback_url = "temporal://system",
        .callback_headers = &.{
            .{ .name = "caller-header", .value = "caller-value" },
            .{ .name = "Nexus-Operation-Token", .value = "stale-token" },
            .{ .name = "Nexus-Operation-Id", .value = "stale-id" },
        },
        .links = &.{caller_link},
        .namespace = "default",
        .task_queue = env.task_queue,
    } };
    const op = WaitingWorkflow.Handler.registered.find("run").?;
    const input = try converter.toPayload(a, @as([]const u8, "Temporal"));

    const first = switch (op.start(&ctx, input)) {
        .started => |s| s,
        .handler_error => |e| {
            std.debug.print("unexpected handler error: {t}: {s}\n", .{ e.type, e.message });
            return error.TestUnexpectedResult;
        },
        else => return error.TestUnexpectedResult,
    };
    var why: []const u8 = "";
    const token = try decodeWorkflowToken(a, first.token, &why);
    try testing.expectEqualStrings("default", token.namespace);
    try testing.expectEqualStrings("nexus-request-1", token.workflow_id);
    try testing.expectEqual(1, first.links.len);
    const started_link = first.links[0].variant.?.workflow_event;
    try testing.expectEqualStrings("nexus-request-1", started_link.workflow_id);
    try testing.expect(started_link.run_id.len > 0);

    // The server recorded the callback (with the token), the links, and the request ID.
    const described = try env.client.describeWorkflow(a, token.workflow_id, "");
    try testing.expectEqualStrings(started_link.run_id, described.run_id);
    try testing.expectEqualStrings(env.task_queue, described.task_queue);
    const callbacks = described.raw.callbacks.items;
    try testing.expectEqual(1, callbacks.len);
    const nexus_callback = callbacks[0].callback.?.variant.?.nexus;
    try testing.expectEqualStrings("temporal://system", nexus_callback.url);
    // Exactly one of each token header, both the token, whatever the caller's headers held.
    var tokens: u32 = 0;
    var operation_ids: u32 = 0;
    var saw_caller_header = false;
    for (nexus_callback.header.items) |h| {
        if (std.ascii.eqlIgnoreCase(h.key, token_header)) {
            tokens += 1;
            try testing.expectEqualStrings(first.token, h.value);
        }
        if (std.ascii.eqlIgnoreCase(h.key, legacy_operation_id_header)) {
            operation_ids += 1;
            try testing.expectEqualStrings(first.token, h.value);
        }
        if (std.ascii.eqlIgnoreCase(h.key, "caller-header")) saw_caller_header = std.mem.eql(u8, h.value, "caller-value");
    }
    try testing.expectEqual(1, tokens);
    try testing.expectEqual(1, operation_ids);
    try testing.expect(saw_caller_header);
    var saw_request_id = false;
    if (described.raw.workflow_extended_info) |ext| for (ext.request_id_infos.items) |entry| {
        if (std.mem.eql(u8, entry.key, "nexus-request-1")) saw_request_id = true;
    };
    try testing.expect(saw_request_id);
    // The caller's links ride on the callback, which the server records with the start
    // event; the start request carries them too, for servers that read them there.
    const history = try env.client.fetchHistory(a, token.workflow_id, "");
    const recorded = history.events.items[0].attributes.?.workflow_execution_started_event_attributes.completion_callbacks.items;
    try testing.expectEqual(1, recorded.len);
    try testing.expectEqualStrings("temporal://system", recorded[0].variant.?.nexus.url);
    for ([_][]const Link{ recorded[0].links.items, callbacks[0].callback.?.links.items }) |links| {
        try testing.expectEqual(1, links.len);
        try testing.expectEqualStrings("caller-workflow", links[0].variant.?.workflow_event.workflow_id);
        try testing.expectEqual(5, links[0].variant.?.workflow_event.reference.?.event_ref.event_id);
    }

    // A retried start with the same request ID finds the same workflow.
    var retry_ctx = ctx;
    retry_ctx.pending = null;
    const second = op.start(&retry_ctx, input).started;
    try testing.expectEqualStrings(first.token, second.token);
    try testing.expectEqualStrings(started_link.run_id, second.links[0].variant.?.workflow_event.run_id);

    // Cancel requests cancellation of that workflow.
    var cancel_ctx: Context = .{ .arena = a, .io_ = testing.io, .client_ = &env.client, .info_ = .{ .service = "run-service", .operation = "run", .namespace = "default" } };
    try testing.expectEqual(CancelResult.requested, op.cancel(&cancel_ctx, first.token));
    const after = try env.client.fetchHistory(a, token.workflow_id, "");
    var cancel_requested = false;
    for (after.events.items) |e| {
        if (e.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) cancel_requested = true;
    }
    try testing.expect(cancel_requested);

    // A token for a workflow that doesn't exist is not found; a garbage one a bad request.
    const missing = op.cancel(&cancel_ctx, try encodeWorkflowToken(a, "default", "no-such-workflow"));
    try testing.expectEqual(HandlerErrorType.not_found, missing.handler_error.type);
    const foreign = op.cancel(&cancel_ctx, try encodeWorkflowToken(a, "elsewhere", "w"));
    try testing.expectEqual(HandlerErrorType.bad_request, foreign.handler_error.type);
    try testing.expectEqual(HandlerErrorType.bad_request, op.cancel(&cancel_ctx, "garbage").handler_error.type);

    // Under `.use_existing`, a start that finds the workflow running attaches the operation's
    // callback to it.
    var existing = try env.client.executeWorkflow(WaitingWorkflow.Def, .{ .id = "already-running", .task_queue = env.task_queue }, .{"x"});
    defer existing.deinit();
    var attach_ctx = ctx;
    attach_ctx.info_.request_id = "nexus-request-2";
    attach_ctx.info_.operation = "attach";
    const attached = WaitingWorkflow.Handler.registered.find("attach").?.start(&attach_ctx, try converter.toPayload(a, @as([]const u8, "already-running"))).started;
    try testing.expectEqualStrings(existing.run_id, attached.links[0].variant.?.workflow_event.run_id);
    try testing.expectEqualStrings("already-running", (try decodeWorkflowToken(a, attached.token, &why)).workflow_id);
    const with_callback = try env.client.describeWorkflow(a, "already-running", "");
    try testing.expectEqual(1, with_callback.raw.callbacks.items.len);
    try testing.expectEqualStrings("temporal://system", with_callback.raw.callbacks.items[0].callback.?.variant.?.nexus.url);
}

test "a rejected workflow start or cancel maps to a handler error by its gRPC status" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { code: ?client_mod.RpcCode, type: HandlerErrorType, retryable: bool };
    const cases = [_]Case{
        .{ .code = .invalid_argument, .type = .bad_request, .retryable = false },
        .{ .code = .already_exists, .type = .internal, .retryable = false },
        .{ .code = .failed_precondition, .type = .internal, .retryable = false },
        .{ .code = .out_of_range, .type = .internal, .retryable = false },
        .{ .code = .aborted, .type = .unavailable, .retryable = true },
        .{ .code = .unavailable, .type = .unavailable, .retryable = true },
        .{ .code = .resource_exhausted, .type = .resource_exhausted, .retryable = true },
        .{ .code = .unimplemented, .type = .not_implemented, .retryable = false },
        .{ .code = .deadline_exceeded, .type = .upstream_timeout, .retryable = true },
        .{ .code = .not_found, .type = .not_found, .retryable = false },
        .{ .code = .internal, .type = .internal, .retryable = true },
        .{ .code = .permission_denied, .type = .internal, .retryable = true },
        .{ .code = null, .type = .internal, .retryable = true },
    };
    for (cases) |case| {
        const rejected: ?client_mod.RpcRejection = if (case.code) |code| .{ .code = code, .message = "workflow ID exceeds the length limit" } else null;
        const e = rpcError(a, "starting workflow \"W\" failed", error.RpcFailed, rejected);
        try testing.expectEqual(case.type, e.type);
        try testing.expectEqual(case.retryable, e.retryable());
        if (case.code) |code| {
            try testing.expect(std.mem.find(u8, e.message, @tagName(code)) != null);
            try testing.expect(std.mem.find(u8, e.message, "workflow ID exceeds the length limit") != null);
        }
    }
    // Errors from before the call aren't retried; the status only matters for RpcFailed.
    for ([_]anyerror{ error.InvalidOptions, error.InvalidSearchAttribute, error.WorkflowExecutionAlreadyStarted }) |err| {
        const e = rpcError(a, "w", err, .{ .code = .invalid_argument, .message = "" });
        try testing.expectEqual(HandlerErrorType.internal, e.type);
        try testing.expect(!e.retryable());
    }
    try testing.expectEqual(HandlerErrorType.not_found, rpcError(a, "w", error.NotFound, null).type);
    try testing.expect(rpcError(a, "w", error.Canceled, null).retryable());
}

const activity_mod = @import("activity.zig");

const ShoutActivity = struct {
    fn shout(ctx: *activity_mod.Context, text: []const u8) ![]const u8 {
        return std.ascii.allocUpperString(ctx.allocator(), text);
    }
    const Def = activity_mod.Def("NexusShout", shout);

    const Run = OperationDef("shout-run", []const u8, []const u8);
    const Untimed = OperationDef("untimed", []const u8, []const u8);
    const Service = ServiceDef("activity-service", .{ Run, Untimed });

    fn run(_: *Context, input: []const u8) !ActivityStart(Def) {
        return .{ .options = .{ .task_queue = "", .start_to_close_timeout = .fromSeconds(10) }, .args = .{input} };
    }
    fn untimed(_: *Context, input: []const u8) ActivityStart(Def) {
        return .{ .options = .{ .task_queue = "" }, .args = .{input} };
    }
    const Handler = ServiceHandler(Service, .{ OperationHandler(Run, run), OperationHandler(Untimed, untimed) });
};

test "an outcome error a handler returns is a non-retryable internal error, with the failure its wait recorded as cause" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const outcome_errors = [_]anyerror{
        error.UpdateFailed,             error.WorkflowFailed,         error.WorkflowCanceled,
        error.WorkflowTerminated,       error.WorkflowTimedOut,       error.WorkflowContinuedAsNew,
        error.ActivityFailed,           error.ActivityCanceled,       error.ActivityTerminated,
        error.ActivityTimedOut,         error.NexusOperationFailed,   error.NexusOperationCanceled,
        error.NexusOperationTerminated, error.NexusOperationTimedOut,
    };
    for (outcome_errors) |err| {
        const e = rpcError(a, "w", err, null);
        try testing.expectEqual(HandlerErrorType.internal, e.type);
        try testing.expect(!e.retryable());
        try testing.expectEqualStrings(@errorName(err), e.cause.?.type);
    }

    // Without a recorded failure: the bare mapping.
    var ctx = testContext(a, "o");
    const bare = ctx.errorResult("s", "o", error.UpdateFailed).handler_error;
    try testing.expect(!bare.retryable());
    try testing.expectEqualStrings("nexus operation \"o\" of service \"s\" failed: UpdateFailed", bare.message);
    try testing.expectEqual(null, bare.cause.?.cause);

    // A wait given ctx.allocator() records its failure; a wait given another allocator doesn't.
    const f: failure_mod.Failure = .{ .message = "card declined" };
    outcome.Slot.note(a, error.UpdateFailed, &f);
    try testing.expectEqual(null, ctx.errorResult("s", "o", error.UpdateFailed).handler_error.cause.?.cause);
    outcome.Slot.note(ctx.allocator(), error.UpdateFailed, &f);
    const caused = ctx.errorResult("s", "o", error.UpdateFailed).handler_error;
    try testing.expect(!caused.retryable());
    try testing.expectEqualStrings("nexus operation \"o\" of service \"s\" failed: UpdateFailed: card declined", caused.message);
    try testing.expectEqualStrings("UpdateFailed", caused.cause.?.message);
    try testing.expectEqualStrings("card declined", caused.cause.?.cause.?.message);
    // The failure belongs to the error it was recorded for.
    const other = ctx.errorResult("s", "o", error.WorkflowFailed).handler_error;
    try testing.expectEqual(null, other.cause.?.cause);
    try testing.expect(!other.retryable());
    // Other errors keep their mappings.
    try testing.expect(ctx.errorResult("s", "o", error.Canceled).handler_error.retryable());
    try testing.expectEqual(HandlerErrorType.not_found, ctx.errorResult("s", "o", error.NotFound).handler_error.type);
}

test "an activity-run token has the shared JSON layout, with or without its run ID, and malformed tokens are rejected" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const token = try encodeActivityToken(a, "default", "greeting-1", "run-1");
    // base64url of {"t":2,"ns":"default","aid":"greeting-1","rid":"run-1"}, no padding.
    try testing.expectEqualStrings("eyJ0IjoyLCJucyI6ImRlZmF1bHQiLCJhaWQiOiJncmVldGluZy0xIiwicmlkIjoicnVuLTEifQ", token);
    var why: []const u8 = "";
    const t = try decodeActivityToken(a, token, &why);
    try testing.expectEqualStrings("default", t.namespace);
    try testing.expectEqualStrings("greeting-1", t.activity_id);
    try testing.expectEqualStrings("run-1", t.run_id);
    // The callback's token names no run.
    const no_run = try encodeActivityToken(a, "default", "greeting-\u{fc}", "");
    try testing.expectEqualStrings("{\"t\":2,\"ns\":\"default\",\"aid\":\"greeting-\\u00fc\"}", try decodeBase64(a, no_run));
    const parsed = try decodeActivityToken(a, no_run, &why);
    try testing.expectEqualStrings("greeting-\u{fc}", parsed.activity_id);
    try testing.expectEqualStrings("", parsed.run_id);
    // Padded, with a version 0 and unknown fields.
    const extra = try encodeBase64(a, "{\"v\":0,\"t\":2,\"ns\":\"\",\"aid\":\"x\",\"y\":[1]}");
    try testing.expectEqualStrings("x", (try decodeActivityToken(a, try std.mem.concat(a, u8, &.{ extra, "=" }), &why)).activity_id);

    const Bad = struct { token: []const u8, why: []const u8 };
    for ([_]Bad{
        .{ .token = "", .why = "the token is empty" },
        .{ .token = "not base64!", .why = "it is not base64url" },
        .{ .token = try encodeBase64(a, "[1,2]"), .why = "it is not a JSON object" },
        .{ .token = try encodeWorkflowToken(a, "default", "w"), .why = "its type is 1, not 2 (activity run)" },
        .{ .token = try encodeBase64(a, "{\"t\":2,\"ns\":\"default\"}"), .why = "it names no activity ID" },
        .{ .token = try encodeBase64(a, "{\"t\":2,\"ns\":\"default\",\"aid\":\"\"}"), .why = "it names no activity ID" },
        .{ .token = try encodeBase64(a, "{\"t\":2,\"aid\":\"a\"}"), .why = "it is not a JSON object" },
        .{ .token = try encodeBase64(a, "{\"t\":2,\"ns\":\"default\",\"aid\":\"a\",\"v\":1}"), .why = "its version is 1" },
    }) |bad| {
        why = "";
        try testing.expectError(error.InvalidToken, decodeActivityToken(a, bad.token, &why));
        try testing.expect(std.mem.find(u8, why, bad.why) != null);
    }
    // And a workflow-run token reader refuses an activity-run token.
    try testing.expectError(error.InvalidToken, decodeWorkflowToken(a, token, &why));
    try testing.expectEqualStrings("its type is 2, not 1 (workflow run)", why);
}

fn decodeBase64(a: Allocator, text: []const u8) ![]const u8 {
    const decoder = std.base64.url_safe_no_pad.Decoder;
    const out = try a.alloc(u8, try decoder.calcSizeForSlice(text));
    try decoder.decode(out, text);
    return out;
}

test "an activity-run operation is refused before any call without a client or a timeout, and each kind cancels only its own tokens" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const run = ActivityShoutOp("shout-run");
    try testing.expectEqual(Operation.Kind.activity_run, run.operation.kind);
    const input = try converter.toPayload(a, @as([]const u8, "x"));

    var ctx = testContext(a, "shout-run");
    const no_client = run.start(&ctx, input).handler_error;
    try testing.expectEqual(HandlerErrorType.internal, no_client.type);
    try testing.expect(!no_client.retryable());
    try testing.expect(std.mem.find(u8, no_client.message, "starts activity \"NexusShout\", but its context has no client") != null);

    // The timeout is checked first.
    var timed_ctx = testContext(a, "untimed");
    const untimed = ActivityShoutOp("untimed").start(&timed_ctx, input).handler_error;
    try testing.expectEqual(HandlerErrorType.bad_request, untimed.type);
    try testing.expect(!untimed.retryable());
    try testing.expect(std.mem.find(u8, untimed.message, "options.start_to_close_timeout or options.schedule_to_close_timeout") != null);

    // An activity-run operation takes only activity-run tokens, and a workflow-run one only
    // workflow-run tokens.
    for ([_][]const u8{ "garbage", try encodeWorkflowToken(a, "default", "w") }) |token| {
        const refused = run.cancel(&ctx, token).handler_error;
        try testing.expectEqual(HandlerErrorType.bad_request, refused.type);
        try testing.expect(!refused.retryable());
        try testing.expect(std.mem.find(u8, refused.message, "not an activity-run token") != null);
    }
    const workflow_run = WaitingWorkflow.Handler.registered.find("run").?;
    const crossed = workflow_run.cancel(&ctx, try encodeActivityToken(a, "default", "a", "r")).handler_error;
    try testing.expectEqual(HandlerErrorType.bad_request, crossed.type);
    try testing.expect(std.mem.find(u8, crossed.message, "its type is 2, not 1 (workflow run)") != null);
    // A well-formed token still needs a client to cancel with.
    const no_client_cancel = run.cancel(&ctx, try encodeActivityToken(a, "default", "a", "r")).handler_error;
    try testing.expectEqual(HandlerErrorType.internal, no_client_cancel.type);
    try testing.expect(!no_client_cancel.retryable());
}

fn ActivityShoutOp(comptime name: []const u8) BoundOperation {
    return ShoutActivity.Handler.registered.find(name).?;
}

test "a handler's signals need a client, and a second signal maps to a bad request" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Ping2 = workflow.SignalDef("ping", fn () void);
    var ctx = testContext(a, "o");
    try testing.expectError(error.NoClient, ctx.signalWorkflow(Ping2, "w", "", .{}));
    try testing.expectError(error.NoClient, ctx.signalWithStartWorkflow(WaitingWorkflow.Def, .{ .id = "w" }, .{"x"}, Ping2, .{}));
    // Nothing was claimed.
    try testing.expect(!ctx.signaled_.load(.acquire));

    const second = rpcError(a, "nexus operation \"o\" of service \"s\" failed", error.SignalAlreadySent, null);
    try testing.expectEqual(HandlerErrorType.bad_request, second.type);
    try testing.expect(!second.retryable());
    try testing.expectEqualStrings("SignalAlreadySent", second.cause.?.type);
    const taken = rpcError(a, "w", error.ActivityExecutionAlreadyStarted, null);
    try testing.expectEqual(HandlerErrorType.internal, taken.type);
    try testing.expect(!taken.retryable());
}

test "a handler sends one signal per request with the request's ID and links, and may retry one that failed" {
    const testing_mod = @import("testing.zig");
    const env = try testing_mod.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Ping2 = workflow.SignalDef("ping", fn ([]const u8) void);
    var target = try env.client.executeWorkflow(WaitingWorkflow.Def, .{ .id = "signal-target", .task_queue = env.task_queue }, .{"x"});
    defer target.deinit();

    const caller_link: Link = .{ .variant = .{ .workflow_event = .{
        .namespace = "default",
        .workflow_id = "caller-workflow",
        .run_id = "8b2f1c5e-6a3d-4f7e-9c1b-2d4e6f8a0b1c",
        .reference = .{ .event_ref = .{ .event_id = 5, .event_type = .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED } },
    } } };
    var ctx: Context = .{ .arena = a, .io_ = testing.io, .client_ = &env.client, .info_ = .{
        .service = "s",
        .operation = "o",
        .request_id = "nexus-signal-request-1",
        .links = &.{caller_link},
        .namespace = "default",
        .task_queue = env.task_queue,
    } };
    // A signal that fails gives the claim back.
    try testing.expectError(error.NotFound, ctx.signalWorkflow(Ping2, "no-such-workflow", "", .{"lost"}));
    try ctx.signalWorkflow(Ping2, "signal-target", "", .{"first"});
    try testing.expectError(error.SignalAlreadySent, ctx.signalWorkflow(Ping2, "signal-target", "", .{"second"}));
    try testing.expectError(error.SignalAlreadySent, ctx.signalWithStartWorkflow(WaitingWorkflow.Def, .{ .id = "signal-target" }, .{"x"}, Ping2, .{"third"}));

    // A retried task has a new context and sends again with the same request ID: the server
    // drops the copy.
    var retry: Context = .{ .arena = a, .io_ = testing.io, .client_ = &env.client, .info_ = ctx.info_ };
    try retry.signalWorkflow(Ping2, "signal-target", "", .{"first"});

    const history = try env.client.fetchHistory(a, "signal-target", "");
    var signals: u32 = 0;
    for (history.events.items) |event| {
        if (event.event_type != .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) continue;
        signals += 1;
        const attrs = event.attributes.?.workflow_execution_signaled_event_attributes;
        try testing.expectEqualStrings("ping", attrs.signal_name);
        try testing.expectEqualStrings("\"first\"", attrs.input.?.payloads.items[0].data);
        try testing.expectEqual(1, event.links.items.len);
        try testing.expectEqualStrings("caller-workflow", event.links.items[0].variant.?.workflow_event.workflow_id);
    }
    try testing.expectEqual(1, signals);

    // Signal-with-start needs an explicit workflow ID, refused before the claim.
    var sws: Context = .{ .arena = a, .io_ = testing.io, .client_ = &env.client, .info_ = ctx.info_ };
    sws.info_.request_id = "nexus-signal-request-2";
    try testing.expectError(error.InvalidOptions, sws.signalWithStartWorkflow(WaitingWorkflow.Def, .{}, .{"x"}, Ping2, .{"y"}));
    try testing.expect(!sws.signaled_.load(.acquire));
    const started = try sws.signalWithStartWorkflow(WaitingWorkflow.Def, .{ .id = "signal-with-start-target" }, .{"x"}, Ping2, .{"y"});
    try testing.expect(started.started);
    try testing.expectEqualStrings("signal-with-start-target", started.workflow_id);
    const described = try env.client.describeWorkflow(a, "signal-with-start-target", "");
    try testing.expectEqualStrings(started.run_id, described.run_id);
    // The worker's task queue stood in for the empty one.
    try testing.expectEqualStrings(env.task_queue, described.task_queue);
    // The same request again finds the run it started, and doesn't signal twice.
    var sws_retry: Context = .{ .arena = a, .io_ = testing.io, .client_ = &env.client, .info_ = sws.info_ };
    const again = try sws_retry.signalWithStartWorkflow(WaitingWorkflow.Def, .{ .id = "signal-with-start-target" }, .{"x"}, Ping2, .{"y"});
    try testing.expectEqualStrings(started.run_id, again.run_id);
    var sws_signals: u32 = 0;
    for ((try env.client.fetchHistory(a, "signal-with-start-target", "")).events.items) |event| {
        if (event.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) sws_signals += 1;
    }
    try testing.expectEqual(1, sws_signals);
}

fn expectCompileMessage(comptime message: ?[]const u8, comptime parts: []const []const u8) !void {
    const m = message orelse return error.TestExpectedCompileError;
    inline for (parts) |part| if (std.mem.find(u8, m, part) == null) {
        std.debug.print("message {s}\n  lacks {s}\n", .{ m, part });
        return error.TestUnexpectedMessage;
    };
}

test "compile errors name the operation, the service, and what to fix" {
    // Contracts.
    try expectCompileMessage(comptime operationDefError("", void, void), &.{ "OperationDef(\"\"", "operation name is empty" });
    try expectCompileMessage(comptime operationDefError("op", *anyopaque, void), &.{ "OperationDef(\"op\"", "input type", "payload converter" });
    try expectCompileMessage(comptime operationDefError("op", void, error{A}), &.{ "OperationDef(\"op\"", "output type", "decoded" });
    try testing.expect(comptime operationDefError("op", EchoInput, EchoOutput) == null);
    try expectCompileMessage(comptime serviceDefError("", .{Echo}), &.{"service name is empty"});
    try expectCompileMessage(comptime serviceDefError("svc", .{}), &.{ "nexus service \"svc\" has no operations", "OperationDef" });
    try expectCompileMessage(comptime serviceDefError("svc", .{ Echo, OperationDef("echo", void, void) }), &.{ "nexus service \"svc\"", "two operations named \"echo\"" });
    try expectCompileMessage(comptime serviceDefError("svc", .{ Echo, u32 }), &.{ "nexus service \"svc\"", "element 1", "not a nexus.OperationDef" });
    try expectCompileMessage(comptime serviceDefError("svc", Echo), &.{ "nexus service \"svc\"", "tuple" });
    try testing.expect(comptime serviceDefError("svc", .{ Echo, Ping }) == null);

    // Handlers.
    const Svc = ServiceDef("svc", .{ Echo, Ping });
    const H = struct {
        fn echo(_: *Context, i: EchoInput) !EchoOutput {
            return .{ .message = i.message, .length = 0 };
        }
        fn ping(_: *Context) !void {}
        fn wrongInput(_: *Context, _: []const u8) !EchoOutput {
            return error.Unused;
        }
        fn wrongOutput(_: *Context, _: EchoInput) ![]const u8 {
            return "";
        }
        fn noInput(_: *Context) !EchoOutput {
            return error.Unused;
        }
        fn noContext(_: EchoInput) !EchoOutput {
            return error.Unused;
        }
        fn wrongWorkflow(_: *Context, _: EchoInput) !WorkflowStart(WaitingWorkflow.Def) {
            return error.Unused;
        }
        fn wrongActivity(_: *Context, _: EchoInput) !ActivityStart(ShoutActivity.Def) {
            return error.Unused;
        }
        const A = struct {
            fn echo(_: *@This(), _: *Context, i: EchoInput) !EchoOutput {
                return .{ .message = i.message, .length = 0 };
            }
        };
        const B = struct {
            fn ping(_: *@This(), _: *Context) !void {}
        };
    };
    try testing.expect(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping) }) == null);
    try testing.expect(comptime serviceHandlerError(Svc, .{ OperationHandler(Ping, H.ping), OperationHandler(Echo, H.A.echo) }) == null);
    try expectCompileMessage(comptime serviceHandlerError(Echo, .{}), &.{ "ServiceHandler takes a nexus.ServiceDef", "nexus.OperationDef" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{OperationHandler(Echo, H.echo)}), &.{ "nexus service \"svc\" operation \"ping\" has no handler", "OperationHandler(" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping), OperationHandler(Shout, TestHandlers.shout) }), &.{ "nexus service \"svc\" has no operation \"shout\"", "\"echo\", \"ping\"" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping), OperationHandler(Ping, H.ping) }), &.{"nexus service \"svc\" operation \"ping\" has two handlers"});
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(OperationDef("echo", []const u8, EchoOutput), H.wrongInput), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\" operation \"echo\" takes", "bound to an OperationDef of that name" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.wrongInput), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\" operation \"echo\"", "input type []const u8 is not the operation's input type" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.wrongOutput), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\" operation \"echo\"", "returns []const u8, which does not coerce to the operation's output type nexus.EchoOutput" });
    const Narrow = OperationDef("narrow", void, []u8);
    const narrowing = struct {
        fn f(_: *Context) ![]const u8 {
            return "";
        }
    }.f;
    switch (comptime handlerShape("svc", Narrow, narrowing)) {
        .ok => return error.TestExpectedCompileError,
        .bad => |m| try expectCompileMessage(m, &.{ "nexus service \"svc\" operation \"narrow\"", "returns []const u8, which does not coerce to the operation's output type []u8" }),
    }
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.noInput), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\" operation \"echo\"", "takes no input" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.noContext), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\" operation \"echo\"", "*nexus.Context first" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.wrongWorkflow), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\" operation \"echo\"", "starts workflow \"NexusWaiting\"", "result type []const u8", "output type" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.wrongActivity), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\" operation \"echo\"", "starts activity \"NexusShout\"", "result type []const u8", "output type" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.wrongOutput), OperationHandler(Ping, H.ping) }), &.{ "nexus.WorkflowStart", "nexus.ActivityStart" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.noContext), OperationHandler(Ping, H.ping) }), &.{"!nexus.ActivityStart(A)"});
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.A.echo), OperationHandler(Ping, H.B.ping) }), &.{ "nexus service \"svc\"", "one service handler binds one receiver" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), u8 }), &.{ "nexus service \"svc\"", "element 1", "not a nexus.OperationHandler" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, OperationHandler(Echo, H.echo)), &.{ "nexus service \"svc\"", "tuple" });

    // Dynamic operation and service handlers.
    const Dyn = struct {
        fn ok(ctx: *Context, _: converter.EncodedValue) !DynamicResult {
            return DynamicResult.syncValue(ctx, {});
        }
        fn plain(ctx: *Context, _: converter.EncodedValue) DynamicResult {
            return .{ .sync = converter.toPayload(ctx.arena, {}) catch unreachable };
        }
        fn generic(_: *Context, _: anytype) !DynamicResult {
            return error.Unused;
        }
        fn noInput(_: *Context) !DynamicResult {
            return error.Unused;
        }
        fn extraInput(_: *Context, _: converter.EncodedValue, _: u32) !DynamicResult {
            return error.Unused;
        }
        fn wrongInput(_: *Context, _: []const u8) !DynamicResult {
            return error.Unused;
        }
        fn wrongReturn(_: *Context, _: converter.EncodedValue) ![]const u8 {
            return "";
        }
        fn noContext(_: converter.EncodedValue) !DynamicResult {
            return error.Unused;
        }
        fn badReceiver(_: *u32, _: *Context, _: converter.EncodedValue) !DynamicResult {
            return error.Unused;
        }
        const RecvA = struct {
            fn handle(_: *@This(), ctx: *Context, _: converter.EncodedValue) !DynamicResult {
                return DynamicResult.syncValue(ctx, {});
            }
            fn handleConst(_: *const @This(), ctx: *Context, _: converter.EncodedValue) !DynamicResult {
                return DynamicResult.syncValue(ctx, {});
            }
        };
        const RecvB = struct {
            fn handle(_: *@This(), ctx: *Context, _: converter.EncodedValue) !DynamicResult {
                return DynamicResult.syncValue(ctx, {});
            }
        };
    };

    try testing.expect(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping), DynamicOperationHandler(Dyn.ok) }) == null);
    try testing.expect(comptime serviceHandlerError(Svc, .{ DynamicOperationHandler(Dyn.plain), OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping) }) == null);
    try testing.expect(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.A.echo), OperationHandler(Ping, H.ping), DynamicOperationHandler(struct {
        fn f(_: *H.A, ctx: *Context, _: converter.EncodedValue) !DynamicResult {
            return DynamicResult.syncValue(ctx, {});
        }
    }.f) }) == null);
    try testing.expect(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping), DynamicOperationHandler(Dyn.RecvA.handle) }) == null);
    try testing.expect(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping), DynamicOperationHandler(Dyn.RecvA.handleConst) }) == null);

    // Reject >1 dynamic handler, missing static handlers even with dynamic, receiver mismatches.
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(Ping, H.ping), DynamicOperationHandler(Dyn.ok), DynamicOperationHandler(Dyn.plain) }), &.{ "nexus service \"svc\"", "has more than one dynamic operation handler", "nexus.DynamicOperationHandler" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), DynamicOperationHandler(Dyn.ok) }), &.{"nexus service \"svc\" operation \"ping\" has no handler"});
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.A.echo), OperationHandler(Ping, H.ping), DynamicOperationHandler(Dyn.RecvB.handle) }), &.{ "nexus service \"svc\"", "one service handler binds one receiver" });
    try expectCompileMessage(comptime serviceHandlerError(Svc, .{ DynamicOperationHandler(Dyn.RecvB.handle), OperationHandler(Echo, H.A.echo), OperationHandler(Ping, H.ping) }), &.{ "nexus service \"svc\"", "one service handler binds one receiver" });

    // DynamicServiceHandler and dynamicHandlerShape validation.
    try testing.expect(comptime dynamicServiceHandlerError("dyn-svc", Dyn.ok) == null);
    try testing.expect(comptime dynamicServiceHandlerError("dyn-svc", Dyn.plain) == null);
    try testing.expect(comptime dynamicServiceHandlerError("dyn-svc", Dyn.RecvA.handle) == null);
    try testing.expect(comptime dynamicServiceHandlerError("dyn-svc", Dyn.RecvA.handleConst) == null);
    try expectCompileMessage(comptime dynamicServiceHandlerError("", Dyn.ok), &.{ "nexus.DynamicServiceHandler", "service name is empty" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", @as(u32, 1)), &.{ "nexus service \"dyn-svc\"", "must be a function" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", Dyn.generic), &.{ "nexus service \"dyn-svc\"", "concrete parameter and return types" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", Dyn.noInput), &.{ "nexus service \"dyn-svc\"", "converter.EncodedValue" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", Dyn.extraInput), &.{ "nexus service \"dyn-svc\"", "converter.EncodedValue" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", Dyn.wrongInput), &.{ "nexus service \"dyn-svc\"", "is not converter.EncodedValue" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", Dyn.wrongReturn), &.{ "nexus service \"dyn-svc\"", "not nexus.DynamicResult" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", Dyn.noContext), &.{ "nexus service \"dyn-svc\"", "*nexus.Context first" });
    try expectCompileMessage(comptime dynamicServiceHandlerError("dyn-svc", Dyn.badReceiver), &.{ "nexus service \"dyn-svc\"", "pointer to a struct" });
}

test "OnCompleteRequest and OperationDef compile-time error checks" {
    try expectCompileMessage(comptime onCompleteRequestError([]const u8, ?[]const u8), &.{ "OnCompleteRequest", "must not be optional", "already optional", "[]const u8" });
    try expectCompileMessage(comptime onCompleteRequestError(*anyopaque, void), &.{ "OnCompleteRequest", "output type", "payload converter" });
    try expectCompileMessage(comptime onCompleteRequestError(error{A}, void), &.{ "OnCompleteRequest", "output type", "decoded" });
    try expectCompileMessage(comptime onCompleteRequestError(void, *anyopaque), &.{ "OnCompleteRequest", "source context type", "payload converter" });
    try expectCompileMessage(comptime onCompleteRequestError(void, error{A}), &.{ "OnCompleteRequest", "source context type", "decoded" });
    try expectCompileMessage(comptime operationDefError("", OnCompleteRequest(void, void), OnCompleteResponse), &.{ "OperationDef(\"\"", "operation name is empty" });
    try expectCompileMessage(comptime operationDefError("bad-out", OnCompleteRequest([]const u8, void), void), &.{ "OperationDef(\"bad-out\"", "nexus.OnCompleteResponse", "void" });
    try expectCompileMessage(comptime operationDefError("bad-in", []const u8, OnCompleteResponse), &.{ "OperationDef(\"bad-in\"", "nexus.OnCompleteRequest(Out, SourceContext)", "[]const u8" });
}

test "on-complete handler compile-time shape validation" {
    const Req = OnCompleteRequest([]const u8, []const u8);
    const OnDone = OperationDef("on-done", Req, OnCompleteResponse);
    const OnDoneVoid = OperationDef("on-done-void", OnCompleteRequest(void, void), OnCompleteResponse);
    const Svc = ServiceDef("cb-svc", .{ Echo, OnDone, OnDoneVoid });

    const H = struct {
        fn echo(_: *Context, i: EchoInput) !EchoOutput {
            return .{ .message = i.message, .length = i.message.len };
        }
        fn retVoid(_: *Context, _: Req) void {}
        fn retErrVoid(_: *Context, _: Req) !void {}
        fn retResp(_: *Context, _: Req) OnCompleteResponse {
            return .{};
        }
        fn retErrResp(_: *Context, _: Req) !OnCompleteResponse {
            return .{};
        }
        fn retVoidForVoid(_: *Context, _: OnCompleteRequest(void, void)) void {}
        fn retWorkflow(_: *Context, _: Req) !WorkflowStart(WaitingWorkflow.Def) {
            return error.Unused;
        }
        fn retWorkflowPlain(_: *Context, _: Req) WorkflowStart(WaitingWorkflow.Def) {
            return .{ .args = .{"x"} };
        }
        fn retActivity(_: *Context, _: Req) !ActivityStart(ShoutActivity.Def) {
            return error.Unused;
        }
        fn retActivityPlain(_: *Context, _: Req) ActivityStart(ShoutActivity.Def) {
            return .{ .options = .{ .task_queue = "", .start_to_close_timeout = .fromSeconds(1) }, .args = .{"x"} };
        }
        fn retWrong(_: *Context, _: Req) ![]const u8 {
            return "";
        }
        fn retOptResp(_: *Context, _: Req) !?OnCompleteResponse {
            return null;
        }
        fn missingInput(_: *Context) !void {}
        fn wrongInput(_: *Context, _: OnCompleteRequest(void, void)) !void {}

        const Recv = struct {
            fn handleVoid(_: *@This(), _: *Context, _: Req) void {}
            fn handleErrVoid(_: *@This(), _: *Context, _: Req) !void {}
            fn handleResp(_: *@This(), _: *Context, _: Req) OnCompleteResponse {
                return .{};
            }
            fn handleErrResp(_: *const @This(), _: *Context, _: Req) !OnCompleteResponse {
                return .{};
            }
        };
    };

    // Accepts void, !void, OnCompleteResponse, and !OnCompleteResponse, with or without receiver,
    // and keeps Operation.Kind == .sync.
    inline for (.{
        .{ H.retVoid, false },
        .{ H.retErrVoid, false },
        .{ H.retResp, false },
        .{ H.retErrResp, false },
        .{ H.Recv.handleVoid, true },
        .{ H.Recv.handleErrVoid, true },
        .{ H.Recv.handleResp, true },
        .{ H.Recv.handleErrResp, true },
    }) |case| {
        const shape = comptime handlerShape("cb-svc", OnDone, case[0]).ok;
        try testing.expectEqual(Operation.Kind.sync, shape.kind);
        try testing.expectEqual(case[1], shape.bound);
        try testing.expect(shape.takes_input);
        try testing.expect(comptime serviceHandlerError(Svc, .{
            OperationHandler(Echo, H.echo),
            OperationHandler(OnDone, case[0]),
            OperationHandler(OnDoneVoid, H.retVoidForVoid),
        }) == null);
    }

    // Rejects WorkflowStart and ActivityStart with actionable messages noting synchronous semantics.
    inline for (.{ H.retWorkflow, H.retWorkflowPlain, H.retActivity, H.retActivityPlain }) |bad_fn| {
        switch (comptime handlerShape("cb-svc", OnDone, bad_fn)) {
            .ok => return error.TestExpectedCompileError,
            .bad => |m| try expectCompileMessage(m, &.{
                "nexus service \"cb-svc\" operation \"on-done\"",
                "completion notification handlers are synchronous",
                "ctx.signalWorkflow",
                "ctx.signalWithStartWorkflow",
                "ctx.client()",
            }),
        }
    }

    // Rejects wrong return types and wrong/missing inputs.
    inline for (.{
        .{ H.retWrong, "returns []const u8" },
        .{ H.retOptResp, "returns ?nexus.OnCompleteResponse" },
    }) |case| {
        switch (comptime handlerShape("cb-svc", OnDone, case[0])) {
            .ok => return error.TestExpectedCompileError,
            .bad => |m| try expectCompileMessage(m, &.{
                "nexus service \"cb-svc\" operation \"on-done\"",
                case[1],
                "OnCompleteResponse",
            }),
        }
    }
    try expectCompileMessage(
        comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(OnDone, H.missingInput), OperationHandler(OnDoneVoid, H.retVoidForVoid) }),
        &.{ "nexus service \"cb-svc\" operation \"on-done\"", "takes no input" },
    );
    try expectCompileMessage(
        comptime serviceHandlerError(Svc, .{ OperationHandler(Echo, H.echo), OperationHandler(OnDone, H.wrongInput), OperationHandler(OnDoneVoid, H.retVoidForVoid) }),
        &.{ "nexus service \"cb-svc\" operation \"on-done\"", "is not the operation's input type" },
    );
}

test {
    _ = @import("nexus/wire.zig");
    _ = @import("nexus/outcome.zig");
}
