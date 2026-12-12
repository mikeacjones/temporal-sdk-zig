//! The legacy build-ID versioning calls of the suite's features/build_id_versioning/common.go:
//! version sets on the feature's task queue, and resetting a run's sticky queue. They are raw
//! WorkflowService calls, as the SDK has no typed ones (PARITY.md, "Build-ID-based
//! versioning (deprecated)"). The server serves them only with `dev_server_args`.
const std = @import("std");
const temporal = @import("temporal");
const Context = @import("Context.zig");

pub const Error = error{ FeatureFailed, Canceled, OutOfMemory };

/// `.dev_server_args` of every build_id_versioning feature: the dev server refuses the
/// version-set calls without it.
pub const dev_server_args = [_][]const u8{ "--dynamic-config-value", "frontend.workerVersioningDataAPIs=true" };

const Request = temporal.proto.temporal.api.workflowservice.v1.UpdateWorkerBuildIdCompatibilityRequest;

/// UpdateWorkerBuildIdCompatibility: `build_id` in a new default set.
pub fn addNewDefault(ctx: *Context, build_id: []const u8) Error!void {
    return updateSets(ctx, ctx.client, .{ .add_new_build_id_in_new_default_set = build_id });
}

/// UpdateWorkerBuildIdCompatibility: `build_id` compatible with `existing`, the set's new
/// default; `make_set_default` also makes that set the queue's default.
pub fn addCompatible(ctx: *Context, build_id: []const u8, existing: []const u8, make_set_default: bool) Error!void {
    return updateSets(ctx, ctx.client, .{ .add_new_compatible_build_id = .{
        .new_build_id = build_id,
        .existing_compatible_build_id = existing,
        .make_set_default = make_set_default,
    } });
}

/// Sets {1.0} and {2.0, 2.1}, with 2.1 the queue's default (the suite's AddSomeVersions).
pub fn addSomeVersions(ctx: *Context) Error!void {
    try addNewDefault(ctx, "1.0");
    try addNewDefault(ctx, "2.0");
    try addCompatible(ctx, "2.1", "2.0", true);
}

/// ResetStickyTaskQueue for the run, so the next worker gets its next task.
pub fn resetStickyQueue(ctx: *Context, workflow_id: []const u8, run_id: []const u8) Error!void {
    return resetSticky(ctx, ctx.client, workflow_id, run_id);
}

/// Checks that every workflow task of the run was completed by build `expected` (empty for
/// an unversioned worker), as the `worker_version` of each WorkflowTaskCompleted event says:
/// a query that goes unanswered does not show which worker ran a task.
pub fn expectAllCompletedBy(ctx: *Context, workflow_id: []const u8, run_id: []const u8, expected: []const u8) (temporal.client.HistoryError || error{FeatureFailed})!void {
    return expectCompletedBy(ctx, try ctx.fetchHistory(workflow_id, run_id), expected);
}

fn expectCompletedBy(ctx: *Context, recorded: temporal.history.History, expected: []const u8) error{FeatureFailed}!void {
    var completed: usize = 0;
    for (recorded.events.items) |event| {
        if (event.event_type != .EVENT_TYPE_WORKFLOW_TASK_COMPLETED) continue;
        completed += 1;
        const attributes = switch (event.attributes orelse return ctx.fail("event {d}, a workflow task completion, has no attributes", .{event.event_id})) {
            .workflow_task_completed_event_attributes => |a| a,
            else => return ctx.fail("event {d} is a workflow task completion without its attributes", .{event.event_id}),
        };
        const actual = if (attributes.worker_version) |v| v.build_id else "";
        if (!std.mem.eql(u8, actual, expected))
            return ctx.fail("workflow task completed at event {d} by build \"{s}\"; expected build \"{s}\"", .{ event.event_id, actual, expected });
    }
    if (completed == 0) return ctx.fail("history has no completed workflow task", .{});
}

/// `client` is a `*temporal.client.Client`, or a test's stand-in with its `callService`.
fn updateSets(ctx: *Context, client: anytype, operation: Request.operation_union) Error!void {
    var failure: ?temporal.client.RpcFailure = null;
    _ = client.callService(.workflow, "UpdateWorkerBuildIdCompatibility", ctx.arena, .{
        .namespace = ctx.namespace,
        .task_queue = ctx.task_queue,
        .operation = operation,
    }, &failure) catch |err| return refused(ctx, "UpdateWorkerBuildIdCompatibility", ctx.task_queue, err, failure);
}

fn resetSticky(ctx: *Context, client: anytype, workflow_id: []const u8, run_id: []const u8) Error!void {
    var failure: ?temporal.client.RpcFailure = null;
    _ = client.callService(.workflow, "ResetStickyTaskQueue", ctx.arena, .{
        .namespace = ctx.namespace,
        .execution = .{ .workflow_id = workflow_id, .run_id = run_id },
    }, &failure) catch |err| return refused(ctx, "ResetStickyTaskQueue", ctx.task_queue, err, failure);
}

fn refused(ctx: *Context, comptime method: []const u8, task_queue: []const u8, err: temporal.client.CallServiceError, failure: ?temporal.client.RpcFailure) Error {
    switch (err) {
        error.Canceled => return error.Canceled,
        error.OutOfMemory => return error.OutOfMemory,
        else => {},
    }
    if (failure) |detail| return ctx.fail(method ++ " on {s} returned error.{t}: {s}", .{ task_queue, err, detail.message });
    return ctx.fail(method ++ " on {s} returned error.{t}", .{ task_queue, err });
}

/// Records the requests it is sent and refuses each as the server does without
/// `dev_server_args`, or with `result` when set.
const TestServer = struct {
    result: ?temporal.client.CallServiceError = error.PermissionDenied,
    sets: [4]?Request.operation_union = @splat(null),
    set_count: usize = 0,
    reset: ?temporal.proto.temporal.api.common.v1.WorkflowExecution = null,

    pub fn callService(
        server: *TestServer,
        comptime service: temporal.client.Service,
        comptime method: []const u8,
        arena: std.mem.Allocator,
        request: temporal.client.ServiceRequest(service, method),
        failure: ?*?temporal.client.RpcFailure,
    ) temporal.client.CallServiceError!temporal.client.ServiceResponse(service, method) {
        if (comptime std.mem.eql(u8, method, "UpdateWorkerBuildIdCompatibility")) {
            if (!std.mem.eql(u8, request.namespace, "default") or !std.mem.eql(u8, request.task_queue, "conformance-test/build-ids"))
                return error.InvalidArgument;
            server.sets[server.set_count] = request.operation;
            server.set_count += 1;
        } else {
            server.reset = request.execution;
        }
        const err = server.result orelse return .{};
        if (failure) |out| out.* = .{
            .code = .permission_denied,
            .message = try arena.dupe(u8, "Worker versioning v0.2 (Version Set-based API) is disabled on this namespace."),
            .details = "",
        };
        return err;
    }
};

fn testContext(arena: std.mem.Allocator) Context {
    return .{
        .gpa = std.testing.allocator,
        .io = std.testing.io,
        .arena = arena,
        .client = undefined,
        .feature = "test/build-ids",
        .namespace = "default",
        .task_queue = "conformance-test/build-ids",
    };
}

test "conformance build_ids sends the version-set operations on the feature's queue" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var ctx = testContext(arena.allocator());
    var server: TestServer = .{ .result = null };
    try updateSets(&ctx, &server, .{ .add_new_build_id_in_new_default_set = "1.0" });
    try updateSets(&ctx, &server, .{ .add_new_compatible_build_id = .{ .new_build_id = "1.1", .existing_compatible_build_id = "1.0", .make_set_default = true } });
    try std.testing.expectEqual(2, server.set_count);
    try std.testing.expectEqualStrings("1.0", server.sets[0].?.add_new_build_id_in_new_default_set);
    const compatible = server.sets[1].?.add_new_compatible_build_id;
    try std.testing.expectEqualStrings("1.1", compatible.new_build_id);
    try std.testing.expectEqualStrings("1.0", compatible.existing_compatible_build_id);
    try std.testing.expect(compatible.make_set_default);

    try resetSticky(&ctx, &server, "workflow", "run");
    try std.testing.expectEqualStrings("workflow", server.reset.?.workflow_id);
    try std.testing.expectEqualStrings("run", server.reset.?.run_id);
    try std.testing.expectEqual(null, ctx.failure_message_);
}

test "conformance build_ids reports a refused call with the server's message" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var ctx = testContext(arena.allocator());
    var server: TestServer = .{};
    try std.testing.expectError(error.FeatureFailed, updateSets(&ctx, &server, .{ .add_new_build_id_in_new_default_set = "1.0" }));
    try std.testing.expectEqualStrings(
        "UpdateWorkerBuildIdCompatibility on conformance-test/build-ids returned error.PermissionDenied: Worker versioning v0.2 (Version Set-based API) is disabled on this namespace.",
        ctx.failure_message_.?,
    );
    try std.testing.expectError(error.FeatureFailed, resetSticky(&ctx, &server, "workflow", "run"));
    try std.testing.expectEqualStrings(
        "ResetStickyTaskQueue on conformance-test/build-ids returned error.PermissionDenied: Worker versioning v0.2 (Version Set-based API) is disabled on this namespace.",
        ctx.failure_message_.?,
    );
    server.result = error.Canceled;
    try std.testing.expectError(error.Canceled, updateSets(&ctx, &server, .{ .add_new_build_id_in_new_default_set = "1.0" }));
    server.result = error.OutOfMemory;
    try std.testing.expectError(error.OutOfMemory, resetSticky(&ctx, &server, "workflow", "run"));
}

test "conformance build_ids expectCompletedBy checks the build of every completed workflow task" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var ctx = testContext(arena.allocator());
    const completed_by = struct {
        fn event(id: i64, build_id: ?[]const u8) temporal.history.HistoryEvent {
            return .{
                .event_id = id,
                .event_type = .EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
                .attributes = .{ .workflow_task_completed_event_attributes = .{
                    .worker_version = if (build_id) |b| .{ .build_id = b, .use_versioning = true } else null,
                } },
            };
        }
    }.event;
    const started: temporal.history.HistoryEvent = .{
        .event_id = 1,
        .event_type = .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        .attributes = .{ .workflow_execution_started_event_attributes = .{ .workflow_type = .{ .name = "Workflow" } } },
    };

    var versioned = [_]temporal.history.HistoryEvent{ started, completed_by(4, "2.1"), completed_by(8, "2.1") };
    try expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&versioned) }, "2.1");
    var unversioned = [_]temporal.history.HistoryEvent{ started, completed_by(4, null) };
    try expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&unversioned) }, "");
    try std.testing.expectEqual(null, ctx.failure_message_);

    var other_build = [_]temporal.history.HistoryEvent{ started, completed_by(4, "2.1"), completed_by(8, "2.0") };
    try std.testing.expectError(error.FeatureFailed, expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&other_build) }, "2.1"));
    try std.testing.expectEqualStrings("workflow task completed at event 8 by build \"2.0\"; expected build \"2.1\"", ctx.failure_message_.?);
    try std.testing.expectError(error.FeatureFailed, expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&unversioned) }, "2.1"));
    try std.testing.expectEqualStrings("workflow task completed at event 4 by build \"\"; expected build \"2.1\"", ctx.failure_message_.?);
    try std.testing.expectError(error.FeatureFailed, expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&versioned) }, ""));
    try std.testing.expectEqualStrings("workflow task completed at event 4 by build \"2.1\"; expected build \"\"", ctx.failure_message_.?);

    var no_attributes = [_]temporal.history.HistoryEvent{ started, .{ .event_id = 4, .event_type = .EVENT_TYPE_WORKFLOW_TASK_COMPLETED } };
    try std.testing.expectError(error.FeatureFailed, expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&no_attributes) }, "2.1"));
    try std.testing.expectEqualStrings("event 4, a workflow task completion, has no attributes", ctx.failure_message_.?);
    var wrong_attributes = [_]temporal.history.HistoryEvent{ started, .{
        .event_id = 4,
        .event_type = .EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
        .attributes = .{ .workflow_task_started_event_attributes = .{} },
    } };
    try std.testing.expectError(error.FeatureFailed, expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&wrong_attributes) }, "2.1"));
    try std.testing.expectEqualStrings("event 4 is a workflow task completion without its attributes", ctx.failure_message_.?);

    var none_completed = [_]temporal.history.HistoryEvent{started};
    try std.testing.expectError(error.FeatureFailed, expectCompletedBy(&ctx, .{ .events = .fromOwnedSlice(&none_completed) }, "2.1"));
    try std.testing.expectEqualStrings("history has no completed workflow task", ctx.failure_message_.?);
    try std.testing.expectError(error.FeatureFailed, expectCompletedBy(&ctx, .{}, ""));
    try std.testing.expectEqualStrings("history has no completed workflow task", ctx.failure_message_.?);
}
