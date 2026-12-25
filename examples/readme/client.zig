//! README.md examples. The code between `// example: <id>` and `// end-example` is copied into
//! README.md by `zig build readme`; edit it here, never in README.md.

const std = @import("std");
const temporal = @import("temporal");
const quickstart = @import("quickstart.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const activity = temporal.activity;
const workflow = temporal.workflow;
const Greet = quickstart.Greet;
const Greeting = quickstart.Greeting;

fn connectExamples(gpa: Allocator, io: Io, arena: Allocator, api_key: []const u8) !void {
    // example: client-connect
    var cloud = try temporal.client.Client.connect(gpa, io, .{
        .host_port = "my-namespace.a1b2c.tmprl.cloud:7233",
        .namespace = "my-namespace.a1b2c",
        .api_key = api_key,
        .tls = .{}, // mutual TLS: .{ .client_cert_path = "client.pem", .client_private_key_path = "client.key" }
    });
    defer cloud.close();
    // A profile of the Temporal config file, overridden by TEMPORAL_* environment variables.
    var staging = try temporal.client.Client.connect(gpa, io, try temporal.client.loadOptions(arena, .{ .profile = "staging" }));
    defer staging.close();
    // end-example
}

// example: client-config-extension
/// Sets the API key from the variable its table names:
///   [profile.prod.ext.secrets]
///   api_key_env = "MY_TEMPORAL_API_KEY"
/// A real one might fetch the key from a secrets manager instead.
fn applySecrets(_: ?*anyopaque, input: temporal.client.ConfigExtensionInput, options: *temporal.client.Options) anyerror!void {
    const table = input.table orelse return; // this profile has no [ext.secrets] table
    const name = table.get("api_key_env") orelse return error.MissingApiKeyEnv;
    if (name != .string) return error.MissingApiKeyEnv;
    const env = input.env orelse return error.EnvironmentDisabled;
    const key = env.get(name.string) orelse return error.ApiKeyNotSet;
    options.api_key = try input.arena.dupe(u8, key); // the env's bytes are borrowed
    if (options.tls == null) options.tls = .{};
}

fn loadWithSecrets(arena: std.mem.Allocator) !temporal.client.Options {
    return temporal.client.loadOptions(arena, .{
        .profile = "prod",
        .extensions = &.{.{ .name = "secrets", .apply = applySecrets }},
    });
}
// end-example

fn lazyConnectExample(gpa: Allocator, io: Io, options: temporal.client.Options, rotated_key: []const u8) !void {
    // example: client-lazy
    // Nothing goes over the network yet: the first call that needs the server connects.
    var client = try temporal.client.Client.init(gpa, io, options);
    defer client.close();
    // Optional: connect now, to see a failure here rather than on the first call.
    try client.ensureConnected();
    // Rotate the API key and headers: every later call, the workers' included, sends these.
    try client.updateApiKey(rotated_key);
    try client.updateHeaders(&.{.{ .key = "x-tenant", .value = "blue" }});
    // end-example
}

fn namespacesExample(gpa: Allocator, io: Io, options: temporal.client.Options) !u64 {
    // example: client-namespaces
    var client = try temporal.client.Client.connect(gpa, io, options);
    defer client.close();
    // Another namespace of the same server, over the same connection and runtime.
    var billing = try client.forNamespace("billing");
    defer billing.close();
    // Its calls, and workers on it, work in "billing".
    const open_invoices = try billing.countWorkflows("ExecutionStatus = 'Running'");
    // end-example
    return open_invoices;
}

fn rpcOptionsExample(client: *temporal.client.Client, request_id: []const u8) !u64 {
    // example: client-rpc-options
    // A view of the client whose calls get their own deadline and extra gRPC metadata.
    var quick = try client.withRpcOptions(.{
        .timeout = .fromSeconds(2),
        .metadata = &.{.{ .key = "x-request-id", .value = request_id }},
        .binary_metadata = &.{.{ .key = "x-trace-bin", .value = &.{ 0x01, 0x02 } }},
    });
    // Calls through it, and the handles they return, send those; `client`'s own calls don't.
    const running = try quick.countWorkflows("ExecutionStatus = 'Running'");
    // end-example
    return running;
}

fn serviceCallsExample(client: *temporal.client.Client, arena: Allocator) ![]const u8 {
    // example: client-service-calls
    const errordetails = temporal.proto.temporal.api.errordetails.v1;
    // Any method of the workflow, operator, cloud, test or health service, with its
    // generated request and response types.
    _ = try client.callService(.workflow, "RegisterNamespace", arena, .{
        .namespace = "orders",
        .description = "Order processing",
        .workflow_execution_retention_period = .{ .seconds = 7 * 24 * 60 * 60 },
    }, null);
    const described = try client.callService(.workflow, "DescribeNamespace", arena, .{ .namespace = "orders" }, null);
    const description = described.namespace_info.?.description; // "Order processing"

    // A refused call returns the error of its gRPC status; `failure` holds the status.
    var failure: ?temporal.client.RpcFailure = null;
    _ = client.callService(.workflow, "DescribeNamespace", arena, .{ .namespace = "returns" }, &failure) catch |err| switch (err) {
        error.NotFound => if (try failure.?.detail(errordetails.NamespaceNotFoundFailure, arena)) |missing|
            std.log.info("no namespace {s}", .{missing.namespace}),
        else => return err,
    };
    // Per-call deadline, retries and metadata come from a view.
    var patient = try client.withRpcOptions(.{ .timeout = .fromSeconds(10), .retry = true });
    _ = try patient.callService(.operator, "ListSearchAttributes", arena, .{ .namespace = "orders" }, null);
    // end-example
    return description;
}

fn cloudOperationsExample(gpa: Allocator, io: Io, arena: Allocator, api_key: []const u8, rotated_key: []const u8) !void {
    // example: client-cloud-operations
    // Connects to saas-api.tmprl.cloud:443 with TLS enabled and sends the
    // temporal-cloud-api-version header (default "v0.17.0") on every call.
    var cloud = try temporal.client.CloudOperationsClient.connect(gpa, io, .{
        .api_key = api_key,
    });
    defer cloud.close();

    // Typed calls to temporal.api.cloud.cloudservice.v1.CloudService.
    const list = try cloud.call("GetNamespaces", arena, .{ .page_size = 50 }, null);
    for (list.namespaces.items) |ns| {
        std.log.info("cloud namespace: {s}", .{ns.namespace});
    }

    // Per-call deadline, retries, and metadata come from a borrowed view.
    var quick = try cloud.withRpcOptions(.{ .timeout = .fromSeconds(5), .retry = true });
    var failure: ?temporal.client.RpcFailure = null;
    _ = quick.call("GetNamespace", arena, .{ .namespace = "orders.a1b2c" }, &failure) catch |err| switch (err) {
        error.NotFound => std.log.info("missing namespace: {s}", .{failure.?.message}),
        else => return err,
    };

    // Rotate the API key or extra headers without dropping temporal-cloud-api-version.
    try cloud.updateApiKey(rotated_key);
    try cloud.updateHeaders(&.{.{ .key = "x-caller", .value = "ops-tool" }});
    // end-example
}

fn transportExample(gpa: Allocator, io: Io, proxy_password: []const u8) !void {
    // example: client-transport
    var client = try temporal.client.Client.connect(gpa, io, .{
        .host_port = "temporal.internal:7233",
        // Tunnel the connection through an HTTP CONNECT proxy, with basic auth (both or neither).
        .http_connect_proxy = .{ .host_port = "proxy.corp:3128", .username = "svc", .password = proxy_password },
        // Ping every 10 s and drop the connection when a ping goes unanswered for 5 s.
        .keep_alive = .{ .interval = .fromSeconds(10), .timeout = .fromSeconds(5) },
        // Workers on this client heartbeat to the server every 30 s; `.zero` turns that off.
        .worker_heartbeat_interval = .fromSeconds(30),
    });
    defer client.close();
    // end-example
}

pub fn startWorkflows(client: *temporal.client.Client, arena: Allocator) ![]const u8 {
    // example: client-start
    var run = try client.executeWorkflow(Greeting, .{ .id = "greeting-ada", .task_queue = "greetings", .execution_timeout = .fromSeconds(60) }, .{"Ada"});
    defer run.deinit();
    const greeting = try run.get(arena);
    // By type name, giving the result type. No ID: the client generates a UUID.
    var by_name = try client.executeWorkflowByName([]const u8, "greeting", .{ .task_queue = "greetings" }, .{"Grace"});
    defer by_name.deinit();
    _ = try by_name.get(arena);
    // end-example
    return greeting;
}

pub fn controlStandaloneActivity(client: *temporal.client.Client, arena: Allocator) ![]const u8 {
    // example: client-standalone-activity-control
    var handle = try client.executeActivity(Greet, .{
        .id = "greet-later",
        .task_queue = "greetings",
        .start_to_close_timeout = .fromSeconds(10),
        .start_delay = .fromSeconds(1), // no worker gets it before then
        .priority = .{ .priority_key = 1 },
        .summary = "greet Grace once the delay passes",
        .id_conflict_policy = .use_existing,
    }, .{"Grace"});
    defer handle.deinit();
    std.log.info("started a new activity: {}", .{handle.started}); // false if it was running
    try handle.pause("hold on");
    try handle.unpause(.{ .reason = "go ahead" });
    const greeting = try handle.get(arena);
    const description = try handle.describe(arena);
    std.log.info("{s}: {s}", .{ description.summary, description.status.name() });
    if (description.heartbeat_details.len() > 0) {
        const progress = try description.heartbeat_details.get(u32, arena, 0);
        std.log.info("last progress: {d}", .{progress});
    }
    try handle.delete(); // forget it: describe now returns error.NotFound
    // end-example
    return greeting;
}

/// Holds a greeting that updates change, until the `finish` signal ends it with
/// "<greeting>, <name>!".
const Greeter = struct {
    greeting: []const u8 = "Hello",
    done: bool = false,

    pub const queries = .{ .current = CurrentGreeting };
    pub const signals = .{ .finish = Finish };
    pub const updates = .{ .setGreeting = .{ SetGreeting, .checkGreeting } };

    pub fn run(g: *Greeter, ctx: *workflow.Context, name: []const u8) ![]const u8 {
        try ctx.await(g, isDone);
        return ctx.allocator().print("{s}, {s}!", .{ g.greeting, name });
    }

    pub fn current(g: *Greeter) []const u8 {
        return g.greeting;
    }

    pub fn finish(g: *Greeter) void {
        g.done = true;
    }

    pub fn setGreeting(g: *Greeter, greeting: []const u8) []const u8 {
        const previous = g.greeting;
        g.greeting = greeting;
        return previous;
    }

    pub fn checkGreeting(_: *Greeter, greeting: []const u8) error{EmptyGreeting}!void {
        if (greeting.len == 0) return error.EmptyGreeting;
    }

    fn isDone(g: *Greeter) bool {
        return g.done;
    }
};

// example: client-messages
pub const GreeterWorkflow = workflow.Def("greeter", Greeter);
pub const Finish = workflow.SignalDef("finish", fn () void);
pub const CurrentGreeting = workflow.QueryDef("current_greeting", fn () []const u8);
pub const SetGreeting = workflow.UpdateDef("set_greeting", fn (greeting: []const u8) []const u8);

pub const Replies = struct { previous: []const u8, current: []const u8, result: []const u8 };

pub fn sendMessages(client: *temporal.client.Client, arena: Allocator) !Replies {
    var run = try client.executeWorkflow(GreeterWorkflow, .{ .id = "greeter-1", .task_queue = "greetings" }, .{"World"});
    defer run.deinit();
    var update = try client.updateWorkflow(SetGreeting, run.id, "", .{"Hi"}, .{});
    defer update.deinit();
    const previous = try update.get(arena); // the previous greeting, "Hello"
    const current = try client.queryWorkflow(CurrentGreeting, arena, run.id, "", .{}); // "Hi"
    try client.signalWorkflow(Finish, run.id, "", .{});
    var signaled = try client.signalWithStartWorkflow(GreeterWorkflow, .{ .id = "greeter-2", .task_queue = "greetings" }, .{"Zig"}, Finish, .{});
    defer signaled.deinit();
    var updated = try client.updateWithStartWorkflow(GreeterWorkflow, .{ .id = "greeter-3", .task_queue = "greetings", .id_conflict_policy = .use_existing }, .{"Ziggy"}, SetGreeting, .{"Howdy"}, .{});
    defer updated.deinit();
    return .{ .previous = previous, .current = current, .result = try run.get(arena) }; // result: "Hi, World!"
}
// end-example

// example: client-messages-by-name
/// Message names known only at run time, for example read from configuration.
pub const MessageNames = struct { workflow_type: []const u8, signal: []const u8, query: []const u8, update: []const u8 };

pub fn sendMessagesByName(client: *temporal.client.Client, arena: Allocator, names: MessageNames) !Replies {
    const start: temporal.client.StartWorkflowOptions = .{ .id = "greeter-6", .task_queue = "greetings", .id_conflict_policy = .use_existing };
    var started = try client.updateWithStartWorkflowByName([]const u8, names.workflow_type, start, .{"Kai"}, names.update, .{"Hiya"}, .{});
    defer started.deinit();
    _ = try started.get(arena); // "Hello"
    var update = try client.updateWorkflowByName([]const u8, names.update, start.id, "", .{"Yo"}, .{});
    defer update.deinit();
    const previous = try update.get(arena); // "Hiya"
    const reply = try client.queryWorkflowByName(names.query, arena, start.id, "", .{});
    const current = try reply.get([]const u8, arena); // "Yo"
    try client.signalWorkflowByName(names.signal, start.id, "", .{});
    var signaled = try client.signalWithStartWorkflowByName([]const u8, names.workflow_type, .{ .id = "greeter-7", .task_queue = "greetings" }, .{"Ivy"}, names.signal, .{});
    defer signaled.deinit();
    var run = try client.getWorkflow([]const u8, start.id, started.run_id);
    defer run.deinit();
    return .{ .previous = previous, .current = current, .result = try run.get(arena) }; // result: "Yo, Kai!"
}
// end-example

// example: client-update-wait
const UpdateWaitError = temporal.client.UpdateError || temporal.client.UpdateResultError;
const Reply = union(enum) {
    greeting: UpdateWaitError![]const u8,
    timeout: Io.Cancelable!void,
};

fn setGreeting(client: *temporal.client.Client, arena: Allocator, workflow_id: []const u8, greeting: []const u8) UpdateWaitError![]const u8 {
    var update = try client.updateWorkflow(SetGreeting, workflow_id, "", .{greeting}, .{ .update_id = "set-greeting-1" });
    defer update.deinit();
    return update.get(arena);
}

/// The previous greeting, or null when no reply came within `timeout`. A null leaves
/// delivery unknown: the timeout can end the call before the server has the update. Calling
/// again is safe: it sends the same update ID, which the server runs once per workflow run,
/// so the call returns the result of the update already delivered, or delivers it now.
pub fn setGreetingWithin(client: *temporal.client.Client, io: Io, arena: Allocator, workflow_id: []const u8, timeout: Io.Duration) !?[]const u8 {
    var buffer: [2]Reply = undefined;
    var select: Io.Select(Reply) = .init(io, &buffer);
    defer select.cancelDiscard(); // cancels the task still waiting
    try select.concurrent(.greeting, setGreeting, .{ client, arena, workflow_id, "Hey" });
    try select.concurrent(.timeout, Io.sleep, .{ io, timeout, .awake });
    return switch (try select.await()) {
        .greeting => |previous| try previous,
        .timeout => null,
    };
}

/// Updates the workflow `greeter-4`, starting it first if it isn't running, then waits for
/// that workflow's result.
pub fn updateThenWait(client: *temporal.client.Client, arena: Allocator) ![]const u8 {
    var update = try client.updateWithStartWorkflow(GreeterWorkflow, .{ .id = "greeter-4", .task_queue = "greetings", .id_conflict_policy = .use_existing }, .{"Lin"}, SetGreeting, .{"Hey"}, .{});
    defer update.deinit();
    // The handle names the run that the call started or found.
    var run = try client.getWorkflow([]const u8, update.workflow_id, update.run_id);
    defer run.deinit();
    try client.signalWorkflow(Finish, run.id, run.run_id, .{});
    return run.get(arena); // "Hey, Lin!"
}
// end-example

pub fn manageWorkflows(client: *temporal.client.Client, arena: Allocator) !void {
    // example: client-manage
    var run = try client.executeWorkflow(GreeterWorkflow, .{ .task_queue = "greetings" }, .{"Ada"});
    defer run.deinit();
    const description = try client.describeWorkflow(arena, run.id, run.run_id);
    const history = try client.fetchHistory(arena, run.id, run.run_id);
    std.log.info("{s}, {d} events", .{ description.status.name(), history.events.items.len });
    for (description.pending_activities) |pending| {
        std.log.info("activity {s} ({s}): {s}, attempt {d}", .{ pending.activity_id, pending.activity_type, pending.state.name(), pending.attempt });
    }
    // A memo value of any type, as JSON text.
    for (description.memo) |field| std.log.info("memo {s} = {s}", .{ field.name, try field.jsonAlloc(arena) });
    // A search attribute of any type, printed as text.
    for (description.search_attributes.fields) |field| {
        const value = try description.search_attributes.value(arena, field.name);
        std.log.info("search attribute {s} = {f}", .{ field.name, value.? });
    }

    // Visibility lags a moment behind the start: wait until a query sees the run.
    const this_run = try arena.print("WorkflowId = '{s}'", .{run.id});
    try client.waitForWorkflowCount(this_run, 1, .fromSeconds(10));
    var it = try client.listWorkflows("WorkflowType = 'greeter' AND ExecutionStatus = 'Running'", .{});
    defer it.deinit();
    while (try it.next(arena)) |info| std.log.info("running: {s}", .{info.workflow_id});
    std.log.info("{d} in all", .{try client.countWorkflows("WorkflowType = 'greeter'")});
    const by_status = try client.countWorkflowsGrouped(arena, "WorkflowType = 'greeter' GROUP BY ExecutionStatus");
    for (by_status.groups) |group| {
        const status = try temporal.converter.fromPayload([]const u8, arena, group.values[0]);
        std.log.info("{s}: {d}", .{ status, group.count });
    }

    try client.cancelWorkflow(run.id, run.run_id, "no longer needed");
    // end-example
    try std.testing.expectError(error.WorkflowCanceled, run.get(arena));
    var stuck = try client.executeWorkflow(GreeterWorkflow, .{ .task_queue = "greetings" }, .{"Bob"});
    defer stuck.deinit();
    try client.terminateWorkflow(stuck.id, stuck.run_id, "stuck");
    try std.testing.expectError(error.WorkflowTerminated, stuck.get(arena));

    var chain = try client.executeWorkflow(GreeterWorkflow, .{ .id = "greeter-chain", .task_queue = "greetings" }, .{"Cy"});
    defer chain.deinit();
    // Another chain's first run changes nothing.
    try std.testing.expectError(error.NotFound, stopChain(client, chain.id, run.run_id, run.id, run.run_id, false));
    try stopChain(client, chain.id, chain.run_id, run.id, run.run_id, false);
    try std.testing.expectError(error.WorkflowCanceled, chain.get(arena));
    var forced = try client.executeWorkflow(GreeterWorkflow, .{ .id = "greeter-forced", .task_queue = "greetings" }, .{"Di"});
    defer forced.deinit();
    try stopChain(client, forced.id, forced.run_id, run.id, run.run_id, true);
    try std.testing.expectError(error.WorkflowTerminated, forced.get(arena));
}

/// Cancels, or with `force` terminates, the workflow `workflow_id` if its chain of runs
/// began with the run `first_run_id`, linking the request to the run that asked for it.
pub fn stopChain(client: *temporal.client.Client, workflow_id: []const u8, first_run_id: []const u8, requester_id: []const u8, requester_run_id: []const u8, force: bool) !void {
    // example: client-cancel-options
    // Links record in the workflow's history what asked for the stop.
    const links = [_]temporal.proto.temporal.api.common.v1.Link{.{ .variant = .{ .workflow_event = .{
        .namespace = client.namespace,
        .workflow_id = requester_id,
        .run_id = requester_run_id,
    } } }};
    // Only the chain of runs that began with `first_run_id`: if the workflow ID has since
    // started a new chain, the call changes nothing: terminate is error.NotFound, and cancel
    // is error.NotFound while the new chain's latest run is open and succeeds once it has closed.
    if (force) {
        try client.terminateWorkflowWithOptions(workflow_id, "", "forced stop", {}, .{
            .first_execution_run_id = first_run_id,
            .links = &links,
        });
    } else {
        try client.cancelWorkflowWithOptions(workflow_id, "", "no longer needed", .{
            .first_execution_run_id = first_run_id,
            .links = &links,
        });
    }
    // end-example
}

pub fn resetGreeter(client: *temporal.client.Client, arena: Allocator, workflow_id: []const u8) ![]const u8 {
    // example: client-reset
    // Reset the latest run to the end of its first workflow task: the new run keeps the
    // history up to there. The client finds the point in the run's history and resets
    // that same run, even if another run starts in between.
    const new_run_id = try client.resetWorkflow(arena, workflow_id, "", .{
        .target = .first_workflow_task,
        .reason = "greet again",
        .reapply_exclude = .{ .signals = true }, // the new run doesn't get the earlier `finish`
        // Applied to the new run as part of the reset: its tasks go ahead of others.
        .post_reset_operations = &.{.{ .update_execution_options = .{ .priority = .{ .priority_key = 1 } } }},
    });
    var new_run = try client.getWorkflow([]const u8, workflow_id, new_run_id);
    defer new_run.deinit();
    // end-example
    return new_run_id;
}

pub fn overrideVersioning(client: *temporal.client.Client, arena: Allocator, workflow_id: []const u8) !void {
    // example: client-execution-options
    // Auto-upgrade from the next workflow task on, whatever the workflow's definition says,
    // and dispatch its tasks after other work on the task queue.
    const options = try client.updateWorkflowExecutionOptions(arena, workflow_id, "", .{
        .versioning_override = .{ .set = .auto_upgrade },
        .priority = .{ .priority_key = 5 },
    });
    std.log.info("versioning override: {s}, priority key: {d}", .{
        if (options.versioning_override) |o| @tagName(o) else "none",
        if (options.priority) |p| p.priority_key else 0,
    });
    // Back to the definition's behavior and the default priority.
    _ = try client.updateWorkflowExecutionOptions(arena, workflow_id, "", .{ .versioning_override = .remove, .priority = .{} });
    // end-example
}

pub fn describeGreetingsQueue(client: *temporal.client.Client, arena: Allocator) !temporal.client.TaskQueueDescription {
    // example: client-describe-task-queue
    // Who polls the task queue, how far behind it is, and where its deployment routes it.
    // One call per type, workflow and activity by default.
    const d = try client.describeTaskQueue(arena, "greetings", .{ .report_stats = true });
    for (d.types) |t| {
        for (t.pollers) |p| std.log.info("{t} poller {s}, build {s}", .{
            t.type, p.identity, if (p.deployment_version) |v| v.build_id else "unversioned",
        });
        if (t.stats) |s| std.log.info("{t} backlog: {d} tasks, oldest {d} ms", .{ t.type, s.approximate_backlog_count, s.approximate_backlog_age.toMilliseconds() });
    }
    if (d.versioning_info) |v| std.log.info("current version: {s}", .{if (v.current) |c| c.build_id else "unversioned"});
    // end-example
    return d;
}

pub fn resetBefore(client: *temporal.client.Client, arena: Allocator, workflow_id: []const u8, run_id: []const u8, before: Io.Timestamp) ![]const u8 {
    // example: client-reset-point
    // Reset to the last workflow task that completed at or before `before`, such as the
    // moment a bad deployment started. Reading the history of a named run makes both calls
    // name the same run.
    const history = try client.fetchHistory(arena, workflow_id, run_id);
    const point = temporal.client.resetPointEventId(history.events.items, .{
        .last_workflow_task_at_or_before = before,
    }) orelse return error.NoWorkflowTaskBefore;
    const new_run_id = try client.resetWorkflow(arena, workflow_id, run_id, .{
        .workflow_task_finish_event_id = point,
        .reason = "undo the bad deployment",
    });
    // end-example
    return new_run_id;
}

pub fn scheduleGreetings(client: *temporal.client.Client, arena: Allocator) !void {
    // example: client-schedule
    var handle = try client.createSchedule("daily-greeting", .{ .schedule = .{
        .action = try temporal.schedule.startWorkflow(arena, Greeting, .{"World"}, .{ .id = "daily-greeting", .task_queue = "greetings" }),
        .spec = .{ .calendars = &.{.{ .hour = &.{.{ .start = 9 }} }}, .time_zone_name = "Europe/Paris" },
    } });
    defer handle.deinit();
    try handle.trigger(.unspecified); // once now, as well as daily at 9:00
    try handle.pause("maintenance");
    const description = try handle.describe(arena);
    std.log.info("paused: {}", .{description.schedule.state.paused});
    try handle.delete();
    // end-example
}

pub fn runStandaloneActivity(client: *temporal.client.Client, arena: Allocator) ![]const u8 {
    // example: client-standalone-activity
    var handle = try client.executeActivity(Greet, .{
        .task_queue = "greetings",
        .start_to_close_timeout = .fromSeconds(10),
    }, .{"Ada"});
    defer handle.deinit();
    const greeting = try handle.get(arena);
    const description = try handle.describe(arena);
    std.log.info("{s} took {d} attempt(s)", .{ description.activity_type, description.attempt });
    // end-example
    return greeting;
}

// example: client-async-completion
const Outbox = struct {
    gpa: Allocator,
    task_token: []u8 = &.{},
    ready: Io.Event = .unset,

    fn greetLater(o: *Outbox, ctx: *activity.Context, _: []const u8) ![]const u8 {
        o.task_token = try o.gpa.dupe(u8, ctx.info().task_token); // hand off a copy
        o.ready.set(ctx.io());
        return ctx.completeAsync(); // the activity stays open on the server
    }
};
pub const GreetLater = activity.Def("greet_later", Outbox.greetLater);
// Later, in any process that can reach the server:
pub fn finishGreeting(client: *temporal.client.Client, task_token: []const u8) !void {
    try client.completeActivity(task_token, "Hello, Lin!");
}
// end-example

pub fn controlWorkflowActivities(client: *temporal.client.Client, io: Io, arena: Allocator, workflow_id: []const u8) !void {
    // example: client-activity-operations
    // Pause a workflow's pending activity by ID (or by `.{ .type = "send_greetings" }`).
    try client.pauseActivity(workflow_id, "", .{ .id = "greet-1" }, .{
        .reason = "maintenance window",
    });
    // Wait until any running attempt stops and the activity is paused before resetting.
    while (true) {
        const desc = try client.describeWorkflow(arena, workflow_id, "");
        const pending = for (desc.pending_activities) |a| {
            if (std.mem.eql(u8, a.activity_id, "greet-1")) break a;
        } else return error.NotFound;
        if (pending.state == .paused) break;
        try io.sleep(.fromMilliseconds(100), .awake);
    }
    // Reset its attempt counter to 1 and clear heartbeat details while keeping it paused.
    try client.resetActivity(workflow_id, "", .{ .id = "greet-1" }, .{
        .reset_heartbeat = true,
        .keep_paused = true,
    });
    // Unpause by ID, by type, or `.all`, with optional jitter and attempt/heartbeat reset.
    try client.unpauseActivity(workflow_id, "", .{ .id = "greet-1" }, .{
        .jitter = .fromSeconds(1),
    });
    // end-example
}

const RetryGreet = struct {
    mutex: Io.Mutex = .init,
    attempt2_running: Io.Event = .unset,
    saw_pause: std.atomic.Value(bool) = .init(false),
    cancel_reason: ?activity.CancelReason = null,
    completed_attempt: u32 = 0,
    had_heartbeat_after_reset: bool = true,

    fn greet(r: *RetryGreet, ctx: *activity.Context, name: []const u8) ![]const u8 {
        if (r.saw_pause.load(.acquire)) {
            r.mutex.lockUncancelable(ctx.io());
            r.completed_attempt = ctx.info().attempt;
            r.had_heartbeat_after_reset = ctx.hasHeartbeatDetails();
            r.mutex.unlock(ctx.io());
            return ctx.allocator().print("Hello, {s}!", .{name});
        }
        if (ctx.info().attempt < 2) return error.TransientFailure;
        ctx.heartbeat("in-progress");
        r.attempt2_running.set(ctx.io());
        while (true) {
            ctx.heartbeat("in-progress");
            ctx.io().sleep(.fromMilliseconds(50), .awake) catch |err| {
                if (err == error.Canceled) {
                    r.mutex.lockUncancelable(ctx.io());
                    r.cancel_reason = ctx.cancelReason();
                    r.mutex.unlock(ctx.io());
                    r.saw_pause.store(true, .release);
                }
                return err;
            };
        }
    }
};
const RetryGreetActivity = activity.Def("retry_greet", RetryGreet.greet);

fn retryGreetWorkflow(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    return ctx.executeActivity(RetryGreetActivity, .{
        .activity_id = "greet-1",
        .start_to_close_timeout = .fromSeconds(60),
        .heartbeat_timeout = .fromSeconds(5),
        .retry_policy = .{ .initial_interval = .fromMilliseconds(100), .backoff_coefficient = 1.0 },
    }, .{name}).get();
}
const RetryGreetWorkflow = workflow.Def("retry_greet_workflow", retryGreetWorkflow);

fn greetLaterWorkflow(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    return ctx.executeActivity(GreetLater, .{ .start_to_close_timeout = .fromSeconds(60) }, .{name}).get();
}
const GreetLaterWorkflow = workflow.Def("greet_later_workflow", greetLaterWorkflow);

fn runWorker(w: *temporal.worker.Worker) temporal.worker.Worker.RunError!void {
    return w.run();
}

test "client: connecting compiles" {
    _ = &connectExamples;
    _ = &transportExample;
    _ = &cloudOperationsExample;
}

test "client: a config extension sets the API key" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var env: std.process.Environ.Map = .init(std.testing.allocator);
    defer env.deinit();
    try env.put("MY_TEMPORAL_API_KEY", "secret");
    const options = try temporal.client.loadOptions(arena.allocator(), .{
        .profile = "prod",
        .env = &env,
        .config_data =
        \\[profile.prod]
        \\address = "prod.example.com:7233"
        \\[profile.prod.ext.secrets]
        \\api_key_env = "MY_TEMPORAL_API_KEY"
        ,
        .extensions = &.{.{ .name = "secrets", .apply = applySecrets }},
    });
    try std.testing.expectEqualStrings("secret", options.api_key);
    try std.testing.expect(options.tls != null);
    _ = &loadWithSecrets;
}

/// A client interceptor that holds every UpdateWorkflowExecution request until the call is
/// canceled, so no update is ever sent.
const UpdateBlocker = struct {
    io: Io,
    never: Io.Event = .unset,
    /// How many requests it held.
    held: std.atomic.Value(u32) = .init(0),

    pub fn call(b: *UpdateBlocker, input: *temporal.interceptor.ClientCall, next: temporal.interceptor.Client.Next) temporal.interceptor.ClientError!void {
        if (std.mem.eql(u8, input.method, "UpdateWorkflowExecution")) {
            _ = b.held.fetchAdd(1, .monotonic);
            try b.never.wait(b.io);
        }
        return next.call(input);
    }
};

pub const Proceed = workflow.SignalDef("proceed", fn () void);
pub const UpdateCount = workflow.QueryDef("update_count", fn () u32);
/// Like `GreeterWorkflow`, but its `SetGreeting` handler sets the greeting, counts the
/// update, and then waits for `Proceed` before it returns.
pub const SlowGreeterWorkflow = workflow.Def("slow_greeter", slowGreeter);

const SlowGreeter = struct {
    ctx: *workflow.Context,
    greeting: []const u8 = "Hello",
    updates: u32 = 0,
    proceeded: bool = false,
    done: bool = false,

    fn current(s: *SlowGreeter) []const u8 {
        return s.greeting;
    }

    fn updateCount(s: *SlowGreeter) u32 {
        return s.updates;
    }

    fn proceed(s: *SlowGreeter) void {
        s.proceeded = true;
    }

    fn finish(s: *SlowGreeter) void {
        s.done = true;
    }

    fn setGreeting(s: *SlowGreeter, greeting: []const u8) ![]const u8 {
        const previous = s.greeting;
        s.greeting = greeting;
        s.updates += 1;
        try s.ctx.await(s, hasProceeded);
        return previous;
    }

    fn hasProceeded(s: *SlowGreeter) bool {
        return s.proceeded;
    }

    fn isDone(s: *SlowGreeter) bool {
        return s.done;
    }
};

fn slowGreeter(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const s = try ctx.allocator().create(SlowGreeter);
    s.* = .{ .ctx = ctx };
    try ctx.setQueryHandler(CurrentGreeting, s, SlowGreeter.current);
    try ctx.setQueryHandler(UpdateCount, s, SlowGreeter.updateCount);
    try ctx.setSignalHandler(Proceed, s, SlowGreeter.proceed);
    try ctx.setSignalHandler(Finish, s, SlowGreeter.finish);
    try ctx.setUpdateHandler(SetGreeting, s, SlowGreeter.setGreeting);
    try ctx.await(s, SlowGreeter.isDone);
    try ctx.await(ctx, workflow.Context.allHandlersFinished);
    return ctx.allocator().print("{s}, {s}!", .{ s.greeting, name });
}

/// Test support, not an example: what the reset run's history must hold before the
/// test may take the time it resets back to.
const ResetBeforeReady = struct {
    changes: std.ArrayList(temporal.proto.temporal.api.history.v1.WorkflowExecutionOptionsUpdatedEventAttributes) = .empty,
    /// Whether a workflow task of the run has completed.
    task_completed: bool = false,
    /// The latest event_time of the events seen so far: the server's clock, not the
    /// test's. The latest, not the newest event's: the server writes an options change
    /// that came during a workflow task after the task's completion, with the earlier
    /// time it came at.
    latest: ?Io.Timestamp = null,

    /// Takes the next event, oldest first; true once three option changes and a
    /// completed workflow task have been seen.
    fn add(ready: *ResetBeforeReady, arena: Allocator, event: temporal.proto.temporal.api.history.v1.HistoryEvent) Allocator.Error!bool {
        if (event.event_type == .EVENT_TYPE_WORKFLOW_TASK_COMPLETED) ready.task_completed = true;
        if (event.attributes) |attrs| {
            if (attrs == .workflow_execution_options_updated_event_attributes) try ready.changes.append(arena, attrs.workflow_execution_options_updated_event_attributes);
            if (event.event_time) |t| {
                const time: Io.Timestamp = .{ .nanoseconds = @as(i96, t.seconds) * std.time.ns_per_s + t.nanos };
                if (ready.latest == null or time.nanoseconds > ready.latest.?.nanoseconds) ready.latest = time;
            }
        }
        return ready.changes.items.len >= 3 and ready.task_completed;
    }
};

test "client: the reset-before time is taken only after a workflow task completed" {
    const history_v1 = temporal.proto.temporal.api.history.v1;
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const changed: @FieldType(history_v1.HistoryEvent, "attributes") = .{ .workflow_execution_options_updated_event_attributes = .{} };
    const Step = struct { @FieldType(history_v1.HistoryEvent, "event_type"), i64, @FieldType(history_v1.HistoryEvent, "attributes") };
    // After the reset of the run's first workflow task, the run's history has no completed
    // workflow task. Under load the worker is late to poll, and the options changes come
    // while the new task is only scheduled, so the server writes them before the task
    // starts: the order of the failing CI runs. The times are in microseconds.
    const late_worker = [_]Step{
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 100, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 101, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_STARTED, 102, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_FAILED, 110, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 111, null },
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 112, changed },
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 113, changed },
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 114, changed },
        .{ .EVENT_TYPE_WORKFLOW_TASK_STARTED, 120, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 121, null },
    };
    // A change that comes while a task runs is written after the task's completion with
    // the earlier time it came at, as a passing run's history showed.
    const buffered = [_]Step{
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 100, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 101, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_STARTED, 102, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_FAILED, 110, null },
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 111, changed },
        .{ .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 112, null },
        .{ .EVENT_TYPE_WORKFLOW_TASK_STARTED, 113, null },
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 114, changed },
        .{ .EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 116, null },
        .{ .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 115, changed },
    };
    for ([_][]const Step{ &late_worker, &buffered }) |steps| {
        var ready: ResetBeforeReady = .{};
        var events: std.ArrayList(history_v1.HistoryEvent) = .empty;
        var was_ready = false;
        for (steps, 1..) |step, id| {
            const event: history_v1.HistoryEvent = .{
                .event_id = @intCast(id),
                .event_type = step[0],
                .event_time = .{ .seconds = 1000, .nanos = @intCast(step[1] * std.time.ns_per_us) },
                .attributes = step[2] orelse .{ .workflow_execution_started_event_attributes = .{} },
            };
            try events.append(arena, event);
            const is_ready = try ready.add(arena, event);
            // Ready stays ready; the third change alone is not enough.
            try std.testing.expect(is_ready or !was_ready);
            if (ready.changes.items.len == 3 and !ready.task_completed) try std.testing.expect(!is_ready);
            if (is_ready) try std.testing.expect(temporal.client.resetPointEventId(events.items, .{ .last_workflow_task_at_or_before = ready.latest.? }) != null);
            was_ready = is_ready;
        }
        try std.testing.expect(was_ready);
    }
}

test "client: examples against a dev server" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var server = try temporal.testing.DevServer.start(gpa, io, .{
        .extra_args = &(temporal.testing.DevServer.standalone_activity_args ++ [_][]const u8{ "--namespace", "billing" }),
    });
    defer server.stop(io);

    try lazyConnectExample(gpa, io, server.clientOptions(), "rotated-key");
    try std.testing.expectEqual(0, try namespacesExample(gpa, io, server.clientOptions()));

    var client = try temporal.client.Client.connect(gpa, io, server.clientOptions());
    defer client.close();
    try std.testing.expectEqual(0, try rpcOptionsExample(&client, "req-1"));
    {
        var arena_state: std.heap.ArenaAllocator = .init(gpa);
        defer arena_state.deinit();
        try std.testing.expectEqualStrings("Order processing", try serviceCallsExample(&client, arena_state.allocator()));
    }

    var outbox: Outbox = .{ .gpa = gpa };
    defer gpa.free(outbox.task_token);
    var retry_greet: RetryGreet = .{};
    var w = try temporal.worker.Worker.init(gpa, io, &client, "greetings", .{
        .default_heartbeat_throttle_interval = .fromMilliseconds(200),
        .max_heartbeat_throttle_interval = .fromMilliseconds(200),
    });
    defer w.deinit();
    try w.registerWorkflow(Greeting);
    try w.registerWorkflow(GreeterWorkflow);
    try w.registerWorkflow(SlowGreeterWorkflow);
    try w.registerWorkflow(GreetLaterWorkflow);
    try w.registerWorkflow(RetryGreetWorkflow);
    try w.registerActivity(Greet);
    try w.registerActivityWith(GreetLater, &outbox);
    try w.registerActivityWith(RetryGreetActivity, &retry_greet);
    var running = try io.concurrent(runWorker, .{&w});
    defer {
        w.stop();
        running.await(io) catch {};
    }

    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    try std.testing.expectEqualStrings("Hello, Ada!", try startWorkflows(&client, arena));

    const replies = try sendMessages(&client, arena);
    try std.testing.expectEqualStrings("Hello", replies.previous);
    try std.testing.expectEqualStrings("Hi", replies.current);
    try std.testing.expectEqualStrings("Hi, World!", replies.result);
    var signaled = try client.getWorkflow([]const u8, "greeter-2", "");
    defer signaled.deinit();
    try std.testing.expectEqualStrings("Hello, Zig!", try signaled.get(arena));
    try client.signalWorkflow(Finish, "greeter-3", "", .{});
    var updated = try client.getWorkflow([]const u8, "greeter-3", "");
    defer updated.deinit();
    try std.testing.expectEqualStrings("Howdy, Ziggy!", try updated.get(arena));
    try std.testing.expectEqualStrings("Hey, Lin!", try updateThenWait(&client, arena));
    const by_name = try sendMessagesByName(&client, arena, .{ .workflow_type = "greeter", .signal = "finish", .query = "current_greeting", .update = "set_greeting" });
    try std.testing.expectEqualStrings("Hiya", by_name.previous);
    try std.testing.expectEqualStrings("Yo", by_name.current);
    try std.testing.expectEqualStrings("Yo, Kai!", by_name.result);
    var signaled_by_name = try client.getWorkflow([]const u8, "greeter-7", "");
    defer signaled_by_name.deinit();
    try std.testing.expectEqualStrings("Hello, Ivy!", try signaled_by_name.get(arena));
    var bounded = try client.executeWorkflow(GreeterWorkflow, .{ .id = "greeter-5", .task_queue = "greetings" }, .{"Mo"});
    defer bounded.deinit();
    {
        // The timeout fires before the update is sent: the interceptor holds the request
        // until the call is canceled, so the workflow never sees it.
        var blocker: UpdateBlocker = .{ .io = io };
        const interceptors = [_]temporal.interceptor.Client{.from(UpdateBlocker, &blocker)};
        var options = server.clientOptions();
        options.interceptors = &interceptors;
        var blocking_client = try temporal.client.Client.connect(gpa, io, options);
        defer blocking_client.close();
        try std.testing.expectEqual(null, try setGreetingWithin(&blocking_client, io, arena, bounded.id, .fromSeconds(1)));
        try std.testing.expectEqual(1, blocker.held.load(.monotonic));
    }
    try std.testing.expectEqualStrings("Hello", try client.queryWorkflow(CurrentGreeting, arena, bounded.id, "", .{}));
    // Calling again delivers it.
    try std.testing.expectEqualStrings("Hello", (try setGreetingWithin(&client, io, arena, bounded.id, .fromSeconds(30))).?);
    try std.testing.expectEqualStrings("Hey", try client.queryWorkflow(CurrentGreeting, arena, bounded.id, "", .{}));
    try client.signalWorkflow(Finish, bounded.id, "", .{});
    try std.testing.expectEqualStrings("Hey, Mo!", try bounded.get(arena));

    // The timeout fires after the server accepted the update: its handler waits for
    // `Proceed`. The workflow saw the update, and calling again with the same update ID
    // returns its result without running it twice.
    var slow = try client.executeWorkflow(SlowGreeterWorkflow, .{ .id = "greeter-slow", .task_queue = "greetings" }, .{"Mo"});
    defer slow.deinit();
    try std.testing.expectEqual(null, try setGreetingWithin(&client, io, arena, slow.id, .fromSeconds(5)));
    try std.testing.expectEqualStrings("Hey", try client.queryWorkflow(CurrentGreeting, arena, slow.id, "", .{}));
    try client.signalWorkflow(Proceed, slow.id, "", .{});
    try std.testing.expectEqualStrings("Hello", (try setGreetingWithin(&client, io, arena, slow.id, .fromSeconds(30))).?);
    try std.testing.expectEqual(1, try client.queryWorkflow(UpdateCount, arena, slow.id, "", .{}));
    try client.signalWorkflow(Finish, slow.id, "", .{});
    try std.testing.expectEqualStrings("Hey, Mo!", try slow.get(arena));

    try manageWorkflows(&client, arena);
    const described = try describeGreetingsQueue(&client, arena);
    try std.testing.expectEqual(2, described.types.len);
    // The workflows above ran on this worker, so it has polled for workflow tasks.
    try std.testing.expect(described.typeInfo(.workflow).?.pollers.len > 0);

    var greeter = try client.executeWorkflow(GreeterWorkflow, .{ .id = "greeter-reset", .task_queue = "greetings" }, .{"Ada"});
    defer greeter.deinit();
    try std.testing.expectEqualStrings("Hello", try client.queryWorkflow(CurrentGreeting, arena, greeter.id, "", .{}));
    try client.signalWorkflow(Finish, greeter.id, "", .{});
    try std.testing.expectEqualStrings("Hello, Ada!", try greeter.get(arena));
    var reset = try client.getWorkflow([]const u8, greeter.id, try resetGreeter(&client, arena, "greeter-reset"));
    defer reset.deinit();
    try std.testing.expectEqual(temporal.client.WorkflowExecutionStatus.completed, (try client.describeWorkflow(arena, greeter.id, greeter.run_id)).status);
    // Without the `finish` signal, the new run waits for one.
    try std.testing.expectEqual(temporal.client.WorkflowExecutionStatus.running, (try client.describeWorkflow(arena, reset.id, reset.run_id)).status);
    // The greetings worker is unversioned: an auto-upgrade override needs no versioned worker.
    try overrideVersioning(&client, arena, "greeter-reset");
    // The server records a change once any workflow task in progress has ended, so follow
    // the history until both are there, and until a workflow task of this run has
    // completed: the reset left it none, and resetting to a time needs one at or before it.
    var ready: ResetBeforeReady = .{};
    var events = try client.historyIterator(reset.id, reset.run_id, .{ .wait_new_event = true });
    defer events.deinit();
    while (!try ready.add(arena, (try events.next(arena)) orelse return error.TestUnexpectedResult)) {}
    // The first is the reset's post-reset operation.
    const changes = ready.changes;
    try std.testing.expectEqual(1, (changes.items[0].priority orelse return error.TestUnexpectedResult).priority_key);
    const set = changes.items[1].versioning_override orelse return error.TestUnexpectedResult;
    try std.testing.expect((set.override orelse return error.TestUnexpectedResult) == .auto_upgrade);
    try std.testing.expectEqual(5, (changes.items[1].priority orelse return error.TestUnexpectedResult).priority_key);
    try std.testing.expect(changes.items[2].unset_versioning_override);
    // Before the update and the signal, which a reset to this time reapplies. The server's
    // own time of an event already in the history, so no second clock is compared.
    const before_update = ready.latest.?;
    var update = try client.updateWorkflow(SetGreeting, reset.id, reset.run_id, .{"Hi"}, .{});
    defer update.deinit();
    try std.testing.expectEqualStrings("Hello", try update.get(arena));
    try client.signalWorkflow(Finish, reset.id, reset.run_id, .{});
    try std.testing.expectEqualStrings("Hi, Ada!", try reset.get(arena));
    var undone = try client.getWorkflow([]const u8, reset.id, try resetBefore(&client, arena, reset.id, reset.run_id, before_update));
    defer undone.deinit();
    try std.testing.expectEqualStrings("Hi, Ada!", try undone.get(arena));
    try scheduleGreetings(&client, arena);
    try std.testing.expectEqualStrings("Hello, Ada!", try runStandaloneActivity(&client, arena));
    try std.testing.expectEqualStrings("Hello, Grace!", try controlStandaloneActivity(&client, arena));

    var later = try client.executeWorkflow(GreetLaterWorkflow, .{ .task_queue = "greetings" }, .{"Lin"});
    defer later.deinit();
    try outbox.ready.wait(io);
    try finishGreeting(&client, outbox.task_token);
    try std.testing.expectEqualStrings("Hello, Lin!", try later.get(arena));

    var retried = try client.executeWorkflow(RetryGreetWorkflow, .{ .id = "retry-greet-1", .task_queue = "greetings" }, .{"Ada"});
    defer retried.deinit();
    try retry_greet.attempt2_running.wait(io);
    // Wait until the server has recorded attempt 2's first heartbeat before running the example.
    while (true) {
        const desc = try client.describeWorkflow(arena, retried.id, retried.run_id);
        if (desc.pending_activities.len == 1 and desc.pending_activities[0].attempt >= 2 and desc.pending_activities[0].last_heartbeat_time != null) break;
        try io.sleep(.fromMilliseconds(50), .awake);
    }
    try controlWorkflowActivities(&client, io, arena, retried.id);
    try std.testing.expectEqualStrings("Hello, Ada!", try retried.get(arena));
    retry_greet.mutex.lockUncancelable(io);
    const pause_reason = retry_greet.cancel_reason;
    const completed_attempt = retry_greet.completed_attempt;
    const had_heartbeat = retry_greet.had_heartbeat_after_reset;
    retry_greet.mutex.unlock(io);
    try std.testing.expectEqual(activity.CancelReason.paused, pause_reason.?);
    try std.testing.expectEqual(@as(u32, 1), completed_attempt);
    try std.testing.expect(!had_heartbeat);
}
