//! The client side of a stream: publishing to a workflow's stream from outside it (a
//! starter, an activity, another service) and subscribing to it.

const std = @import("std");
const temporal = @import("temporal");
const types = @import("types.zig");
const codec = @import("codec.zig");
const publisher = @import("publisher.zig");
const client_mod = temporal.client;
const converter = temporal.converter;
const activity = temporal.activity;
const failure_mod = temporal.failure;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Duration = Io.Duration;

const log = std.log.scoped(.temporal_workflowstreams);

pub const Transport = publisher.Transport;

pub const Options = struct {
    /// How long a published item waits in the buffer at most before the background flusher
    /// sends it; `Duration.max` for never (only a full batch, `force_flush`, `flush` and
    /// `close` send). Zero or negative means the default.
    batch_interval: Duration = .fromSeconds(2),
    /// Wakes the flusher once this many items are buffered; 0 for no size-triggered flush.
    max_batch_size: usize = 0,
    /// How long a batch that fails to send is tried again before `flush` or `close` drops it
    /// with `error.FlushTimeout`. Keep it under the workflow's publisher TTL (15 minutes by
    /// default) so a batch sent again is still recognized as a duplicate. Zero or negative
    /// means the default.
    max_retry_duration: Duration = .fromSeconds(10 * 60),
};

pub const SubscribeOptions = struct {
    /// The topics to receive; empty for all. Copied by `subscribe`.
    topics: []const []const u8 = &.{},
    /// The global offset to start at; 0 is the oldest item still in the log.
    from_offset: i64 = 0,
    /// The pause before polling again when the last poll had no more items ready. Zero or
    /// negative means the default.
    poll_cooldown: Duration = .fromMilliseconds(100),
};

/// An item a subscription received. `data` is the payload as published: decode it with
/// `converter.fromPayload`.
pub const WorkflowStreamItem = struct {
    topic: []const u8,
    data: converter.Payload,
    offset: i64,
};

/// Publishes to and subscribes from the stream of one workflow. `topic`, `TopicHandle.publish`,
/// `flush`, `close`, `getOffset` and `subscribe` may be called from several threads at
/// once; `deinit` must not race any other call.
pub const Client = struct {
    gpa: Allocator,
    io: Io,
    /// Borrowed; null for a client on a test transport.
    temporal_client: ?*client_mod.Client,
    /// Owned.
    workflow_id: []u8,
    transport: Transport,
    publisher: publisher.Publisher,

    /// A client for the stream of `workflow_id` (copied), through `temporal_client`, which
    /// must outlive it. Allocated with `temporal_client.gpa`; release with `deinit`.
    pub fn init(temporal_client: *client_mod.Client, workflow_id: []const u8, options: Options) error{OutOfMemory}!*Client {
        // undefined: the real transport points at `c` itself, so it is set just below.
        const c = try create(temporal_client.gpa, temporal_client.io, workflow_id, options, undefined);
        c.temporal_client = temporal_client;
        c.transport = .{ .ptr = c, .vtable = &real_vtable };
        c.publisher.transport = c.transport;
        return c;
    }

    /// A client for the stream of the workflow that scheduled the running activity, through
    /// the activity's client. `error.NoParentWorkflow` (logged) for a standalone activity,
    /// which has no workflow: use `init` with a workflow ID instead.
    pub fn initFromActivity(ctx: *activity.Context, options: Options) error{ OutOfMemory, NoClient, NoParentWorkflow }!*Client {
        const info = ctx.info();
        if (info.workflow_id.len == 0) {
            log.warn("Client.initFromActivity: activity {s} (type {s}) was not scheduled by a workflow; from a standalone activity use Client.init with the workflow ID", .{ info.activity_id, info.activity_type });
            return error.NoParentWorkflow;
        }
        return init(try ctx.client(), info.workflow_id, options);
    }

    fn create(gpa: Allocator, io: Io, workflow_id: []const u8, options: Options, transport: Transport) error{OutOfMemory}!*Client {
        const c = try gpa.create(Client);
        errdefer gpa.destroy(c);
        c.* = .{
            .gpa = gpa,
            .io = io,
            .temporal_client = null,
            .workflow_id = try gpa.dupe(u8, workflow_id),
            .transport = transport,
            .publisher = .init(gpa, io, transport, .{
                .batch_interval = options.batch_interval,
                .max_batch_size = options.max_batch_size,
                .max_retry_duration = options.max_retry_duration,
            }),
        };
        return c;
    }

    /// Stops the background flusher without sending, and frees the client and anything still
    /// buffered. Call it after `close`, and after every `Subscription` is deinitialized.
    pub fn deinit(c: *Client) void {
        const gpa = c.gpa;
        c.publisher.deinit();
        gpa.free(c.workflow_id);
        gpa.destroy(c);
    }

    /// A handle for the topic `name`, which it borrows.
    pub fn topic(c: *Client, name: []const u8) TopicHandle {
        return .{ .client = c, .name_ = name };
    }

    pub const FlushError = publisher.FlushError;

    /// Sends the items buffered or pending now and returns once the workflow has received
    /// them. `error.FlushTimeout` when a pending batch had been tried for longer than
    /// `max_retry_duration` (it is dropped), also one the background flusher hit; a failed
    /// signal's error otherwise, and the batch is sent again by the next flush.
    pub fn flush(c: *Client) FlushError!void {
        return c.publisher.flush();
    }

    /// Stops the background flusher and sends what is left, with `flush`'s errors. A second
    /// call returns at once. Items published after it are sent only by `flush`.
    pub fn close(c: *Client) FlushError!void {
        return c.publisher.close();
    }

    /// The stream's offset: the offset its next item will have.
    pub fn getOffset(c: *Client) client_mod.QueryError!i64 {
        var arena_state: std.heap.ArenaAllocator = .init(c.gpa);
        defer arena_state.deinit();
        return c.transport.queryOffset(arena_state.allocator());
    }

    /// A subscription to the stream from `options.from_offset`. Nothing is sent until its
    /// first `next`. Release with `Subscription.deinit`; the client must outlive it.
    pub fn subscribe(c: *Client, options: SubscribeOptions) error{OutOfMemory}!Subscription {
        var topics_arena: std.heap.ArenaAllocator = .init(c.gpa);
        errdefer topics_arena.deinit();
        const ta = topics_arena.allocator();
        const topics = try ta.alloc([]const u8, options.topics.len);
        for (topics, options.topics) |*out, name| out.* = try ta.dupe(u8, name);
        return .{
            .client = c,
            .topics_arena = topics_arena,
            .batch_arena = .init(c.gpa),
            .topics = topics,
            .offset = options.from_offset,
            .poll_cooldown = if (options.poll_cooldown.nanoseconds <= 0) (SubscribeOptions{}).poll_cooldown else options.poll_cooldown,
        };
    }

    const real_vtable: Transport.VTable = .{
        .signal = realSignal,
        .poll = realPoll,
        .describe = realDescribe,
        .queryOffset = realQueryOffset,
    };

    fn realSignal(ptr: *anyopaque, input: types.PublishInput) client_mod.SignalError!void {
        const c: *Client = @ptrCast(@alignCast(ptr));
        return c.temporal_client.?.signalWorkflow(types.PublishSignal, c.workflow_id, "", .{input});
    }

    fn realPoll(ptr: *anyopaque, arena: Allocator, input: types.PollInput, outcome: *Transport.PollOutcome) Transport.PollError!types.PollResult {
        const c: *Client = @ptrCast(@alignCast(ptr));
        var handle = try c.temporal_client.?.updateWorkflowByName(types.PollResult, types.poll_update_name, c.workflow_id, "", .{input}, .{ .wait_for_stage = .accepted });
        defer handle.deinit();
        outcome.run_id = try arena.dupe(u8, handle.run_id);
        return handle.get(arena) catch |err| {
            if (handle.failure()) |f| {
                // The handle's failure borrows `arena` but lives in the handle itself.
                const copy = try arena.create(temporal.Failure);
                copy.* = f.*;
                outcome.failure = copy;
            }
            return err;
        };
    }

    fn realDescribe(ptr: *anyopaque, arena: Allocator, run_id: []const u8) Transport.DescribeError!client_mod.WorkflowExecutionStatus {
        const c: *Client = @ptrCast(@alignCast(ptr));
        const description = try c.temporal_client.?.describeWorkflow(arena, c.workflow_id, run_id);
        return description.status;
    }

    fn realQueryOffset(ptr: *anyopaque, arena: Allocator) client_mod.QueryError!i64 {
        const c: *Client = @ptrCast(@alignCast(ptr));
        return c.temporal_client.?.queryWorkflow(types.OffsetQuery, arena, c.workflow_id, "", .{});
    }
};

/// A client on `transport` instead of a Temporal client, for tests. Release with `deinit`.
pub fn initWithTransport(gpa: Allocator, io: Io, workflow_id: []const u8, options: Options, transport: Transport) error{OutOfMemory}!*Client {
    return Client.create(gpa, io, workflow_id, options, transport);
}

/// One topic of a `Client`. A value that borrows the name and the client.
pub const TopicHandle = struct {
    client: *Client,
    name_: []const u8,

    pub fn name(h: TopicHandle) []const u8 {
        return h.name_;
    }

    /// Encodes `value` now (a `converter.Payload` as it is, anything else with
    /// `converter.toPayload`) and buffers it; the background flusher, `flush` or `close`
    /// sends it. Never makes a network call. `force_flush` wakes the flusher at once.
    pub fn publish(h: TopicHandle, value: anytype, force_flush: bool) error{OutOfMemory}!void {
        var arena_state: std.heap.ArenaAllocator = .init(h.client.gpa);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const data = try codec.encodePayloadWire(a, try converter.toPayload(a, value));
        try h.client.publisher.publish(h.name_, data, force_flush);
    }

    /// `Client.subscribe` with this one topic.
    pub fn subscribe(h: TopicHandle, from_offset: i64) error{OutOfMemory}!Subscription {
        return h.client.subscribe(.{ .topics = &.{h.name_}, .from_offset = from_offset });
    }
};

/// A pull iterator over a stream's items: each `next` returns the next item, long-polling the
/// workflow when the current batch is used up. It follows the workflow across
/// continue-as-new and ends when the workflow closes. For one thread at a time; several
/// subscriptions on one client may run at once.
pub const Subscription = struct {
    client: *Client,
    /// The copied topics.
    topics_arena: std.heap.ArenaAllocator,
    /// The current batch, its decoded items and the last failure; reset for each poll.
    batch_arena: std.heap.ArenaAllocator,
    topics: []const []const u8,
    offset: i64,
    poll_cooldown: Duration,
    batch: []const types.WireItem = &.{},
    index: usize = 0,
    polled: bool = false,
    more_ready: bool = false,
    /// The run the last poll was admitted to, in `topics_arena`; empty for the latest run.
    /// Cleared once that run is found to have continued as new, so the next failed poll
    /// describes the latest run rather than the closed one again.
    polled_run_id: []const u8 = "",
    /// The last run followed across a continue-as-new, in `topics_arena`. Following it again
    /// waits the cooldown first, so the poll loop never retries at once without progress.
    followed_run_id: []const u8 = "",
    done: bool = false,
    failure_: ?*const temporal.Failure = null,

    pub const NextError = client_mod.UpdateError || client_mod.UpdateResultError || codec.DecodeWireError;

    /// The next item, or null once the workflow has closed. The item is valid until the next
    /// call to `next` or `deinit`. After `error.UpdateFailed`, `failure` says why. After null
    /// or any error but `error.OutOfMemory`, later calls return null. A canceled task returns
    /// `error.Canceled`.
    pub fn next(s: *Subscription) NextError!?WorkflowStreamItem {
        if (s.done) return null;
        while (true) {
            if (s.index < s.batch.len) {
                const item = s.batch[s.index];
                const data = codec.decodePayloadWire(s.batch_arena.allocator(), item.data) catch |err| {
                    if (err != error.OutOfMemory) s.done = true;
                    return err;
                };
                s.index += 1;
                return .{ .topic = item.topic, .data = data, .offset = item.offset };
            }
            // A result with more ready but no items (not one this module's workflow sends)
            // is no progress: cool down rather than poll again at once.
            if (s.polled and !(s.more_ready and s.batch.len > 0)) try s.cooldown();
            if (!try s.poll()) return null;
        }
    }

    /// Why the last `next` returned `error.UpdateFailed`; valid until `deinit`.
    pub fn failure(s: *const Subscription) ?*const temporal.Failure {
        return s.failure_;
    }

    pub fn deinit(s: *Subscription) void {
        s.batch_arena.deinit();
        s.topics_arena.deinit();
        s.* = undefined;
    }

    fn cooldown(s: *Subscription) error{Canceled}!void {
        publisher.sleep(s.client.io, s.poll_cooldown) catch |err| {
            s.done = true;
            return err;
        };
    }

    /// Polls until a batch arrives (true) or the workflow has closed (false).
    ///
    /// Every pass that ends in neither either waits the cooldown or makes progress that
    /// cannot repeat: offset 0 after a TruncatedOffset from a later offset, or following a
    /// run the subscription has not followed before across its continue-as-new. A run chain
    /// is finite, so the loop cannot spin.
    fn poll(s: *Subscription) NextError!bool {
        while (true) {
            _ = s.batch_arena.reset(.retain_capacity);
            s.batch = &.{};
            s.index = 0;
            s.failure_ = null;
            const a = s.batch_arena.allocator();
            var outcome: Transport.PollOutcome = .{};
            const result = s.client.transport.poll(a, .{ .topics = s.topics, .from_offset = s.offset }, &outcome) catch |err| {
                if (outcome.run_id.len > 0) try s.notePolledRun(outcome.run_id);
                // std.Io delivers a cancel once: describing the run now would run uncanceled
                // and could start another poll nothing cancels.
                if (err == error.Canceled) {
                    s.done = true;
                    return err;
                }
                if (err == error.UpdateFailed) if (outcome.failure) |f| if (applicationType(f)) |t| {
                    if (std.mem.eql(u8, t, types.error_type_truncated_offset)) {
                        // From 0 the workflow sends what it still has; one that calls 0
                        // truncated too is retried after the cooldown.
                        if (s.offset == 0) try s.cooldown();
                        s.offset = 0;
                        continue;
                    }
                    if (std.mem.eql(u8, t, types.error_type_stream_draining)) {
                        try s.cooldown();
                        continue;
                    }
                };
                const status: ?client_mod.WorkflowExecutionStatus = s.client.transport.describe(a, s.polled_run_id) catch |describe_err| switch (describe_err) {
                    error.Canceled => {
                        s.done = true;
                        return error.Canceled;
                    },
                    else => null,
                };
                if (status) |st| switch (st) {
                    .continued_as_new => {
                        // Poll the latest run, and describe it if that poll fails too:
                        // describing the closed run again would say continued_as_new for
                        // ever, even once the latest run has completed. Retry at once only
                        // for a run not followed before (the latest run never describes as
                        // continued_as_new on a real server).
                        if (s.polled_run_id.len > 0 and !std.mem.eql(u8, s.polled_run_id, s.followed_run_id)) {
                            s.followed_run_id = s.polled_run_id;
                        } else {
                            try s.cooldown();
                        }
                        s.polled_run_id = "";
                        continue;
                    },
                    .completed, .failed, .canceled, .terminated, .timed_out => {
                        s.done = true;
                        return false;
                    },
                    else => {},
                };
                if (err != error.OutOfMemory) s.done = true;
                s.failure_ = outcome.failure;
                return err;
            };
            if (outcome.run_id.len > 0) try s.notePolledRun(outcome.run_id);
            s.polled = true;
            s.batch = result.items;
            s.offset = result.next_offset;
            s.more_ready = result.more_ready;
            return true;
        }
    }

    fn notePolledRun(s: *Subscription, run_id: []const u8) error{OutOfMemory}!void {
        if (std.mem.eql(u8, run_id, s.polled_run_id)) return;
        if (std.mem.eql(u8, run_id, s.followed_run_id)) {
            s.polled_run_id = s.followed_run_id;
            return;
        }
        // Run IDs are few (one per continue-as-new), so the old copies stay in the arena.
        s.polled_run_id = try s.topics_arena.allocator().dupe(u8, run_id);
    }
};

/// The type of the first application failure in `f`'s cause chain.
fn applicationType(f: *const temporal.Failure) ?[]const u8 {
    var it: ?*const temporal.Failure = f;
    while (it) |x| : (it = x.cause) {
        if (failure_mod.applicationType(x.*)) |t| return t;
    }
    return null;
}
