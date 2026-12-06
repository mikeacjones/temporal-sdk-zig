//! README.md examples. The code between `// example: <id>` and `// end-example` is copied into
//! README.md by `zig build readme`; edit it here, never in README.md.

const std = @import("std");
const temporal = @import("temporal");

const testing = std.testing;
const activity = temporal.activity;
const workflow = temporal.workflow;
const Worker = temporal.worker.Worker;

fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(ctx.allocator(), "Hello, {s}!", .{name});
}
const Greet = activity.Def("greet", greet);

fn greeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
}
const Greeting = workflow.Def("greeting", greeting);

test "workers: a worker runs a workflow until it is stopped" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);
    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();
    const gpa = testing.allocator;
    const io = testing.io;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // example: worker-run
    var w = try Worker.init(gpa, io, &client, "greetings", .{});
    defer w.deinit();
    try w.registerWorkflow(Greeting);
    try w.registerActivity(Greet);

    // Await the run after stopping it so in-flight work finishes before deinit.
    var running = try w.runInBackground();
    defer {
        w.stop();
        running.await(io) catch |err|
            std.log.err("greetings worker failed: {t} {s}", .{ err, w.fatalMessage() orelse "" });
    }
    try w.waitUntilRunning();

    var run = try client.executeWorkflow(Greeting, .{ .id = "greeting-ana", .task_queue = "greetings" }, .{"Ana"});
    defer run.deinit();
    const result = try run.get(arena); // "Hello, Ana!"
    // end-example
    try testing.expectEqualStrings("Hello, Ana!", result);
}

test "workers: a worker with its options set runs a workflow" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);
    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();

    var configured = try initGreetingWorker(testing.allocator, testing.io, &client);
    defer configured.deinit();
    try testing.expectEqual(@as(usize, 20), configured.options.max_concurrent_activity_executions);
    // The core accepts every option: the worker starts polling and runs a workflow.
    var running = try configured.runInBackground();
    defer {
        configured.stop();
        running.await(testing.io) catch {};
    }
    try configured.waitUntilRunning();
    var run = try client.executeWorkflow(Greeting, .{ .id = "greeting-bo", .task_queue = "greetings" }, .{"Bo"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello, Bo!", try run.get(arena.allocator()));
}

fn initGreetingWorker(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !Worker {
    // example: worker-options
    var w = try Worker.init(gpa, io, client, "greetings", .{
        .identity = "greetings-worker-1", // default: the client's identity
        .max_concurrent_activity_executions = 20,
        .max_concurrent_local_activity_executions = 50,
        .max_concurrent_activity_task_pollers = 4,
        .max_cached_workflows = 500,
        .sticky_schedule_to_start_timeout = .fromSeconds(5),
        .max_activities_per_second = 50, // this worker
        .max_task_queue_activities_per_second = 200, // all workers on "greetings"
        .default_heartbeat_throttle_interval = .fromSeconds(10),
        .max_heartbeat_throttle_interval = .fromSeconds(30),
        .max_eager_activity_reservations_per_workflow_task = 0, // no eager activities
        .graceful_shutdown_period = .fromSeconds(10),
        .workflow_memory_limit = 16 * 1024 * 1024,
    });
    // end-example
    errdefer w.deinit();
    try w.registerWorkflow(Greeting);
    try w.registerActivity(Greet);
    return w;
}

// example: worker-versioning
/// Runs stay on the build they started on; other workflows follow the worker's default.
const PinnedGreeting = workflow.DefWithOptions("pinned_greeting", greeting, .{ .versioning_behavior = .pinned });

fn runVersionedWorker(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !void {
    var w = try Worker.init(gpa, io, client, "greetings", .{
        .deployment = .{ .deployment_name = "greetings", .build_id = "2.0", .default_versioning_behavior = .auto_upgrade },
    });
    defer w.deinit();
    try w.registerWorkflow(Greeting);
    try w.registerWorkflow(PinnedGreeting);
    try w.registerActivity(Greet);
    try w.runUntilSignal();
}
// end-example

// example: worker-several
fn runGreetingAndReportWorkers(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !void {
    var greetings = try Worker.init(gpa, io, client, "greetings", .{});
    defer greetings.deinit();
    try greetings.registerWorkflow(Greeting);
    try greetings.registerActivity(Greet);

    var reports = try Worker.init(gpa, io, client, "reports", .{});
    defer reports.deinit();
    try reports.registerActivity(Greet);

    var group: std.Io.Group = .init;
    // Declared after the workers' `defer deinit`, so it runs before them: if a later start
    // fails, the workers already running are stopped and joined before they are freed.
    errdefer {
        greetings.stop();
        reports.stop();
        group.await(io) catch group.cancel(io);
    }
    try group.concurrent(io, runWorker, .{&greetings});
    try group.concurrent(io, runWorker, .{&reports});
    // One SIGINT or SIGTERM stops both.
    try group.await(io);
}

fn runWorker(w: *Worker) void {
    w.runUntilSignal() catch |err|
        std.log.err("worker for {s} failed: {t} {s}", .{ w.task_queue, err, w.fatalMessage() orelse "" });
}
// end-example

test "workers: deadlock detection takes a limit, or null to turn it off" {
    var client: temporal.client.Client = undefined; // the workers don't run: only its plugins are read
    client.plugins = &.{};
    const gpa = testing.allocator;
    const io = testing.io;

    // example: worker-deadlock-detection
    // Workflow code may run up to 5 s without waiting before its task fails (default: 2 s).
    var patient = try Worker.init(gpa, io, &client, "reports", .{ .deadlock_detection_timeout = .fromSeconds(5) });
    defer patient.deinit();
    // No detection, for workflow code stopped at a debugger's breakpoints.
    var debugging = try Worker.init(gpa, io, &client, "reports-debug", .{ .deadlock_detection_timeout = null });
    defer debugging.deinit();
    // end-example
    try testing.expectEqual(std.Io.Duration.fromSeconds(5), patient.options.deadlock_detection_timeout.?);
    try testing.expect(debugging.options.deadlock_detection_timeout == null);
}

test "workers: poller behavior is a simple maximum or autoscaling, per kind of task" {
    var client: temporal.client.Client = undefined; // the worker doesn't run: only its plugins are read
    client.plugins = &.{};
    const gpa = testing.allocator;
    const io = testing.io;

    // example: worker-poller-behavior
    var w = try Worker.init(gpa, io, &client, "orders", .{
        // Between 2 and 20 workflow task polls, starting from 4, as the server suggests.
        .workflow_task_poller_behavior = .{ .autoscaling = .{ .minimum = 2, .maximum = 20, .initial = 4 } },
        // The defaults: between 1 and 100, starting from 5.
        .activity_task_poller_behavior = .{ .autoscaling = .{} },
        // Up to 4 Nexus task polls at once.
        .nexus_task_poller_behavior = .{ .simple_maximum = 4 },
    });
    defer w.deinit();
    // end-example
    try testing.expectEqual(20, w.options.workflow_task_poller_behavior.?.autoscaling.maximum);
    try testing.expectEqual(4, w.options.nexus_task_poller_behavior.?.simple_maximum);
}

test "workers: a tuner picks fixed, resource-based or mixed slot suppliers" {
    var client: temporal.client.Client = undefined; // the workers don't run: only its plugins are read
    client.plugins = &.{};
    const gpa = testing.allocator;
    const io = testing.io;

    // example: worker-tuner
    // Fixed: 20 activities at once; the other kinds keep 100 each.
    var fixed = try Worker.init(gpa, io, &client, "fixed", .{ .tuner = .{ .activity = .{ .fixed = 20 } } });
    defer fixed.deinit();

    // Resource-based: activity slots are handed out while the host stays under 80% memory
    // and 90% CPU, between the defaults of 1 and 500.
    var resource_based = try Worker.init(gpa, io, &client, "resource-based", .{ .tuner = .{
        .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.9 },
        .activity = .{ .resource_based = .{} },
    } });
    defer resource_based.deinit();

    // Composite: a different kind for each kind of task.
    var composite = try Worker.init(gpa, io, &client, "composite", .{ .tuner = .{
        .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.9 },
        .workflow = .{ .fixed = 50 },
        .activity = .{ .resource_based = .{ .minimum_slots = 2, .maximum_slots = 200, .ramp_throttle = .fromMilliseconds(100) } },
        .local_activity = .{ .resource_based = .{} },
        .nexus = .{ .fixed = 10 },
    } });
    defer composite.deinit();
    // end-example
    try testing.expectEqual(20, fixed.options.tuner.?.activity.fixed);
    try testing.expectEqual(500, resource_based.options.tuner.?.activity.resource_based.maximum_slots);
    try testing.expectEqual(10, composite.options.tuner.?.nexus.fixed);
}

// example: worker-custom-slot-supplier
const worker_api = temporal.worker;

/// Hands out at most `limit` slots; reservations beyond them wait, first come first served.
const Limited = struct {
    limit: usize,
    // A lock that needs no `Io`: the callbacks run on sdk-core's threads.
    mutex: std.atomic.Mutex = .unlocked,
    in_use: usize = 0,
    next_permit: usize = 1,
    // An activity reservation waits per open poll: room for up to 64 activity pollers
    // (`reserve` drops a reservation beyond them, which stops its poll).
    waiting: [64]worker_api.SlotReservation = undefined,
    waiting_len: usize = 0,

    const vtable: worker_api.CustomSlotSupplier.VTable = .{
        .reserve = reserve,
        .cancelReserve = cancelReserve,
        .tryReserve = tryReserve,
        .markUsed = markUsed,
        .release = release,
    };

    fn supplier(self: *Limited) worker_api.CustomSlotSupplier {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn lock(ptr: ?*anyopaque) *Limited {
        const self: *Limited = @ptrCast(@alignCast(ptr.?));
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        return self;
    }

    fn permit(self: *Limited) worker_api.SlotPermit {
        defer self.next_permit += 1;
        return @fromBackingInt(self.next_permit);
    }

    fn reserve(ptr: ?*anyopaque, _: worker_api.SlotReserveContext, reservation: worker_api.SlotReservation) void {
        const self = lock(ptr);
        defer self.mutex.unlock();
        if (self.in_use < self.limit) {
            // false: the core gave the reservation up first; cancelReserve follows.
            if (reservation.complete(self.permit())) self.in_use += 1;
        } else if (self.waiting_len < self.waiting.len) {
            self.waiting[self.waiting_len] = reservation;
            self.waiting_len += 1;
        }
    }

    fn cancelReserve(ptr: ?*anyopaque, reservation: worker_api.SlotReservation) void {
        const self = lock(ptr);
        defer self.mutex.unlock();
        for (self.waiting[0..self.waiting_len], 0..) |r, i| if (r.eql(reservation)) {
            std.mem.copyForwards(worker_api.SlotReservation, self.waiting[i .. self.waiting_len - 1], self.waiting[i + 1 .. self.waiting_len]);
            self.waiting_len -= 1;
            return;
        };
    }

    fn tryReserve(ptr: ?*anyopaque, _: worker_api.SlotReserveContext) ?worker_api.SlotPermit {
        const self = lock(ptr);
        defer self.mutex.unlock();
        if (self.in_use == self.limit) return null;
        self.in_use += 1;
        return self.permit();
    }

    fn markUsed(_: ?*anyopaque, _: worker_api.SlotPermit, _: worker_api.SlotInfo) void {}

    fn release(ptr: ?*anyopaque, _: worker_api.SlotPermit, _: ?worker_api.SlotInfo) void {
        const self = lock(ptr);
        defer self.mutex.unlock();
        self.in_use -= 1;
        // Complete under the lock cancelReserve takes, so a reservation is never used after
        // its cancel.
        while (self.in_use < self.limit and self.waiting_len > 0) {
            const next = self.waiting[0];
            std.mem.copyForwards(worker_api.SlotReservation, self.waiting[0 .. self.waiting_len - 1], self.waiting[1..self.waiting_len]);
            self.waiting_len -= 1;
            if (next.complete(self.permit())) self.in_use += 1;
        }
    }
};
// end-example

test "workers: a custom slot supplier grants a worker's activity slots" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);
    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const gpa = testing.allocator;
    const io = testing.io;

    // example: worker-custom-slot-supplier-use
    // Must outlive the worker's run.
    var limited: Limited = .{ .limit = 2 };
    var w = try Worker.init(gpa, io, &client, "limited", .{ .tuner = .{ .activity = .{ .custom = limited.supplier() } } });
    defer w.deinit();
    // end-example
    try w.registerWorkflow(Greeting);
    try w.registerActivity(Greet);
    var running = try w.runInBackground();
    defer {
        w.stop();
        running.await(io) catch {};
    }
    try w.waitUntilRunning();
    var run = try client.executeWorkflow(Greeting, .{ .task_queue = "limited" }, .{"Ana"});
    defer run.deinit();
    try testing.expectEqualStrings("Hello, Ana!", try run.get(arena.allocator()));
}

// example: worker-plugins
/// Gives every client and worker it is on an identity, an activity interceptor, and a log
/// line when a run ends.
const Auditing = struct {
    activities: std.atomic.Value(u64) = .init(0),

    fn configureClient(_: ?*anyopaque, _: std.mem.Allocator, options: *temporal.client.Options) temporal.Plugin.ConfigureError!void {
        if (options.identity.len == 0) options.identity = "audited";
    }

    fn configureWorker(ptr: ?*anyopaque, arena: std.mem.Allocator, _: []const u8, options: *temporal.worker.Options) temporal.Plugin.ConfigureError!void {
        const self: *Auditing = @ptrCast(@alignCast(ptr.?));
        const added = [_]temporal.interceptor.Worker{.from(Auditing, self)};
        // Allocated from `arena`, which lives as long as the worker.
        options.interceptors = try std.mem.concat(arena, temporal.interceptor.Worker, &.{ options.interceptors, &added });
    }

    fn wrapRun(_: ?*anyopaque, w: *Worker, next: temporal.Plugin.Next) Worker.RunError!void {
        defer std.log.info("worker for {s} stopped", .{w.task_queue});
        return next.run();
    }

    pub fn interceptActivity(self: *Auditing, ctx: *activity.Context) error{OutOfMemory}!temporal.interceptor.Activity {
        _ = self.activities.fetchAdd(1, .monotonic); // from several activity threads at once
        ctx.logger().info("audited activity", .{ .type = ctx.info().activity_type });
        return .{};
    }

    fn plugin(self: *Auditing) temporal.Plugin {
        return .{
            .name = "acme.auditing",
            .version = "1.0.0",
            .ptr = self,
            .configureClient = configureClient,
            .configureWorker = configureWorker,
            .runWorker = wrapRun,
        };
    }
};
// end-example

test "workers: a plugin configures the client and every worker on it" {
    const gpa = testing.allocator;
    const io = testing.io;

    // example: worker-plugins-use
    var auditing: Auditing = .{};
    const plugins = [_]temporal.Plugin{auditing.plugin()};
    var client = try temporal.client.Client.init(gpa, io, .{ .plugins = &plugins });
    defer client.close();
    // Workers apply the client's plugins, then their own `worker.Options.plugins`.
    var w = try Worker.init(gpa, io, &client, "orders", .{});
    defer w.deinit();
    // end-example
    try testing.expectEqualStrings("audited", client.identity);
    try testing.expectEqual(1, w.options.interceptors.len);
    try testing.expectEqualStrings("acme.auditing", w.plugins[0].name);
}

test "workers: a versioned worker compiles" {
    _ = &runVersionedWorker;
}

test "workers: several workers in one process compile" {
    _ = &runGreetingAndReportWorkers;
}

fn payloadLimitsExample(gpa: std.mem.Allocator, io: std.Io) !void {
    // example: payload-size-limits
    var client = try temporal.client.Client.connect(gpa, io, .{
        .host_port = "temporal.internal:7233",
        // Warn above 1 MiB per payload field and 4 KiB per memo; 0 turns a warning off.
        .payloads_warning_size = 1024 * 1024,
        .memo_warning_size = 4 * 1024,
    });
    defer client.close();
    var w = try Worker.init(gpa, io, &client, "greetings", .{
        // A proxy between this worker and the server encrypts payloads, which changes their
        // size: send every completion and let the server judge it.
        .fail_oversized_payloads = false,
    });
    defer w.deinit();
    // end-example
    try w.registerWorkflow(Greeting);
}

test "workers: payload size limit options compile" {
    _ = &payloadLimitsExample;
}

fn writeCard(ctx: *activity.Context, name: []const u8) ![]const u8 {
    return std.fmt.allocPrint(ctx.allocator(), "card-{s}.txt", .{name});
}
const WriteCard = activity.Def("write_card", writeCard);

fn printCard(ctx: *activity.Context, path: []const u8) ![]const u8 {
    return std.fmt.allocPrint(ctx.allocator(), "printed {s}", .{path});
}
const PrintCard = activity.Def("print_card", printCard);

// example: worker-sessions
/// Writes a card to the host's disk and prints it there: both activities run on one host.
fn greetingCard(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const session = try ctx.createSession(.{
        .creation_timeout = .fromSeconds(60),
        .execution_timeout = .fromSeconds(600),
    });
    defer ctx.completeSession(session) catch {};
    const options: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(30), .session = session };
    const path = try ctx.executeActivity(WriteCard, options, .{name}).get();
    return ctx.executeActivity(PrintCard, options, .{path}).get();
}
const GreetingCard = workflow.Def("greeting_card", greetingCard);

// end-example

fn initCardWorker(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !Worker {
    var w = try Worker.init(gpa, io, client, "greeting-cards", .{
        .sessions = .{ .max_concurrent_sessions = 4 },
    });
    errdefer w.deinit();
    try w.registerWorkflow(GreetingCard);
    try w.registerActivity(WriteCard);
    try w.registerActivity(PrintCard);
    return w;
}

test "workers: a session runs its activities on one host" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);
    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    var w = try initCardWorker(testing.allocator, testing.io, &client);
    defer w.deinit();
    var running = try w.runInBackground();
    defer {
        w.stop();
        running.await(testing.io) catch {};
    }
    try w.waitUntilRunning();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try client.executeWorkflow(GreetingCard, .{ .id = "card-ana", .task_queue = "greeting-cards" }, .{"Ana"});
    defer run.deinit();
    try testing.expectEqualStrings("printed card-Ana.txt", try run.get(arena.allocator()));
}
