//! The workflow side of a stream: an append-only log in workflow memory that external
//! publishers append to by signal, subscribers long-poll by update, and callers read the
//! end offset of by query.

const std = @import("std");
const temporal = @import("temporal");
const types = @import("types.zig");
const codec = @import("codec.zig");
const workflow = temporal.workflow;
const converter = temporal.converter;
const Duration = std.Io.Duration;

const WorkflowStreamState = types.WorkflowStreamState;
const PublishInput = types.PublishInput;
const PollInput = types.PollInput;
const PollResult = types.PollResult;
const WireItem = types.WireItem;

/// A log entry: the topic and the wire text (base64) as received or as encoded once.
const Entry = struct { topic: []const u8, data: []const u8 };

/// A stream in a workflow. Create it with `init` once, before the workflow function first
/// blocks; it lives in `ctx.allocator()` for the run and has no `deinit`. Workflow code,
/// single-threaded like the rest of the run.
pub const WorkflowStream = struct {
    ctx: *workflow.Context,
    log: std.ArrayList(Entry) = .empty,
    base_offset: i64 = 0,
    publisher_sequences: std.StringArrayHashMapUnmanaged(i64) = .empty,
    publisher_last_seen: std.StringArrayHashMapUnmanaged(f64) = .empty,
    draining: bool = false,
    /// Interned topic names, so a handle's name lives as long as the run.
    topic_names: std.StringArrayHashMapUnmanaged(void) = .empty,

    pub const InitError = error{ OutOfMemory, InvalidState } || workflow.Context.SetSignalHandlerError || workflow.Context.SetUpdateHandlerError || workflow.Context.SetQueryHandlerError;

    /// Creates the stream, restores `prior_state` (the state a previous run passed on through
    /// continue-as-new, or null), and registers the publish signal handler, the poll update
    /// handler with its validator, and the offset query handler. Signals and updates that
    /// arrived before this call are handled here, against the restored state.
    /// `error.InvalidState` (logged with the item's index) when an item of
    /// `prior_state.log` does not decode. `prior_state` is copied.
    pub fn init(ctx: *workflow.Context, prior_state: ?WorkflowStreamState) InitError!*WorkflowStream {
        const a = ctx.allocator();
        const s = try a.create(WorkflowStream);
        s.* = .{ .ctx = ctx };
        if (prior_state) |state| {
            s.base_offset = state.base_offset;
            try s.log.ensureTotalCapacity(a, state.log.len);
            for (state.log, 0..) |item, index| {
                if (!s.validWire(item.data)) {
                    ctx.logger().warn("workflow stream: the prior state's log item does not decode as a payload; restore failed", .{ .index = index, .topic = item.topic });
                    return error.InvalidState;
                }
                s.log.appendAssumeCapacity(.{ .topic = try a.dupe(u8, item.topic), .data = try a.dupe(u8, item.data) });
            }
            var seqs = state.publisher_sequences.map.iterator();
            while (seqs.next()) |e| try s.publisher_sequences.put(a, try a.dupe(u8, e.key_ptr.*), e.value_ptr.*);
            var seen = state.publisher_last_seen.map.iterator();
            while (seen.next()) |e| try s.publisher_last_seen.put(a, try a.dupe(u8, e.key_ptr.*), e.value_ptr.*);
        }
        try ctx.setSignalHandler(types.PublishSignal, s, onPublish);
        try ctx.setUpdateHandlerWithValidator(types.PollUpdate, s, onPoll, validatePoll);
        try ctx.setQueryHandler(types.OffsetQuery, s, queryOffset);
        return s;
    }

    /// A handle for publishing to the topic `name` from workflow code. `name` is copied once
    /// per distinct name.
    pub fn topic(s: *WorkflowStream, name: []const u8) error{OutOfMemory}!WorkflowTopicHandle {
        const gop = try s.topic_names.getOrPut(s.ctx.allocator(), name);
        if (!gop.found_existing) gop.key_ptr.* = s.ctx.allocator().dupe(u8, name) catch |err| {
            s.topic_names.swapRemoveAt(gop.index);
            return err;
        };
        return .{ .stream = s, .name_ = gop.key_ptr.* };
    }

    /// Wakes every waiting poll, which returns what is available, and makes the poll
    /// validator reject new polls with a `StreamDraining` failure. For continue-as-new.
    pub fn detachPollers(s: *WorkflowStream) void {
        s.draining = true;
    }

    /// The stream's state, to pass to the next run. Publishers not seen within
    /// `publisher_ttl` are left out; the rest are in ascending order of publisher ID. The
    /// result lives in `ctx.allocator()`.
    pub fn getState(s: *WorkflowStream, publisher_ttl: Duration) error{OutOfMemory}!WorkflowStreamState {
        const a = s.ctx.allocator();
        const now = s.nowSeconds();
        const ttl_seconds: f64 = @as(f64, @floatFromInt(publisher_ttl.nanoseconds)) / std.time.ns_per_s;
        var state: WorkflowStreamState = .{ .base_offset = s.base_offset };
        const ids = try workflow.sortedKeys(a, &s.publisher_sequences);
        for (ids) |id| {
            const last_seen = s.publisher_last_seen.get(id) orelse 0;
            if (now - last_seen < ttl_seconds) {
                try state.publisher_sequences.map.put(a, id, s.publisher_sequences.get(id).?);
                try state.publisher_last_seen.map.put(a, id, last_seen);
            }
        }
        const log = try a.alloc(WireItem, s.log.items.len);
        for (log, s.log.items) |*out, entry| out.* = .{ .topic = entry.topic, .data = entry.data, .offset = 0 };
        state.log = log;
        return state;
    }

    /// Detaches pollers, waits until every signal and update handler has finished, takes the
    /// state with `default_publisher_ttl`, and returns `ctx.continueAsNew(Workflow, options,
    /// buildArgs(context, state))`. Return its result from the workflow function:
    ///
    ///     return stream.continueAsNew(Ticker, .{}, input, Ticker.argsWithState);
    ///
    /// `error.ContinueAsNew` on success; otherwise `error.Canceled` or `error.OutOfMemory`
    /// from the wait or the state, or what `ctx.continueAsNew` returns.
    pub fn continueAsNew(s: *WorkflowStream, comptime Workflow: type, options: workflow.ContinueAsNewOptions, context: anytype, comptime buildArgs: fn (@TypeOf(context), WorkflowStreamState) Workflow.Args) anyerror {
        if (s.drainedState()) |state| return s.ctx.continueAsNew(Workflow, options, buildArgs(context, state)) else |err| return err;
    }

    /// Detaches pollers, waits until every handler has finished, and takes the state with
    /// `default_publisher_ttl`.
    fn drainedState(s: *WorkflowStream) error{ Canceled, OutOfMemory }!WorkflowStreamState {
        s.detachPollers();
        try s.ctx.await(s.ctx, workflow.Context.allHandlersFinished);
        return s.getState(types.default_publisher_ttl);
    }

    /// Drops the items before `up_to_offset` and makes it the base offset; a later poll from
    /// an offset before it gets a `TruncatedOffset` failure. Does nothing at or before the
    /// base offset. Past the end of the log it returns `ctx.fail`'s error with a
    /// non-retryable `TruncateOutOfRange` failure. Never blocks.
    pub fn truncate(s: *WorkflowStream, up_to_offset: i64) error{ OutOfMemory, ApplicationFailure }!void {
        const index = up_to_offset -| s.base_offset;
        if (index <= 0) return;
        if (index > s.log.items.len) {
            const message = try std.fmt.allocPrint(s.ctx.allocator(), "cannot truncate to offset {d}: only {d} items exist", .{ up_to_offset, s.offset() });
            return s.ctx.fail(.{ .message = message, .type = types.error_type_truncate_out_of_range, .non_retryable = true });
        }
        s.log.replaceRangeAssumeCapacity(0, @intCast(index), &.{});
        s.base_offset = up_to_offset;
    }

    /// The offset the next item will have: `base_offset` plus the log's length. What the
    /// offset query answers.
    pub fn offset(s: *const WorkflowStream) i64 {
        return s.base_offset +| @as(i64, @intCast(s.log.items.len));
    }

    fn nowSeconds(s: *const WorkflowStream) f64 {
        return @floatFromInt(@divFloor(s.ctx.now().nanoseconds, std.time.ns_per_s));
    }

    /// Whether `wire` decodes as a payload; the scratch memory is released.
    fn validWire(s: *WorkflowStream, wire: []const u8) bool {
        var scratch: std.heap.ArenaAllocator = .init(s.ctx.allocator());
        defer scratch.deinit();
        _ = codec.decodePayloadWire(scratch.allocator(), wire) catch return false;
        return true;
    }

    fn queryOffset(s: *WorkflowStream) i64 {
        return s.offset();
    }

    fn onPublish(s: *WorkflowStream, input: PublishInput) void {
        const a = s.ctx.allocator();
        if (input.publisher_id.len > 0) {
            const last = s.publisher_sequences.get(input.publisher_id) orelse 0;
            if (input.sequence <= last) return;
            // Decoded arguments live in ctx.allocator() for the run, so the ID may be kept.
            s.publisher_sequences.put(a, input.publisher_id, input.sequence) catch return s.outOfMemory();
            s.publisher_last_seen.put(a, input.publisher_id, s.nowSeconds()) catch return s.outOfMemory();
        }
        s.log.ensureUnusedCapacity(a, input.items.len) catch return s.outOfMemory();
        for (input.items, 0..) |item, index| {
            if (!s.validWire(item.data)) {
                s.ctx.logger().warn("workflow stream: skipped a published item whose data does not decode as a payload", .{ .index = index, .topic = item.topic, .publisher_id = input.publisher_id });
                continue;
            }
            s.log.appendAssumeCapacity(.{ .topic = item.topic, .data = item.data });
        }
    }

    fn outOfMemory(s: *WorkflowStream) void {
        s.ctx.logger().err("workflow stream: out of memory handling a publish signal; the batch is dropped", .{});
    }

    fn validatePoll(s: *WorkflowStream, _: PollInput) !void {
        if (s.draining) return s.ctx.fail(.{ .message = "workflow is draining for continue-as-new", .type = types.error_type_stream_draining });
    }

    const PollWait = struct {
        s: *const WorkflowStream,
        from_offset: i64,

        fn truncated(w: PollWait) bool {
            return w.from_offset != 0 and w.from_offset < w.s.base_offset;
        }

        fn ready(w: PollWait) bool {
            if (w.s.draining or w.truncated()) return true;
            return w.s.log.items.len > logIndex(w.s, w.from_offset);
        }
    };

    /// The log index of `from_offset`, clamped to the log: any offset, however far out of
    /// range, maps to 0 to len without overflow.
    fn logIndex(s: *const WorkflowStream, from_offset: i64) usize {
        const index = @max(from_offset -| s.base_offset, 0);
        return if (index >= s.log.items.len) s.log.items.len else @intCast(index);
    }

    fn onPoll(s: *WorkflowStream, input: PollInput) !PollResult {
        const wait: PollWait = .{ .s = s, .from_offset = input.from_offset };
        try s.ctx.await(wait, PollWait.ready);
        if (!s.draining and wait.truncated()) {
            const message = try std.fmt.allocPrint(s.ctx.allocator(), "requested offset {d} has been truncated; current base offset is {d}", .{ input.from_offset, s.base_offset });
            return s.ctx.fail(.{ .message = message, .type = types.error_type_truncated_offset, .non_retryable = true });
        }
        const start = logIndex(s, input.from_offset);
        var items: std.ArrayList(WireItem) = .empty;
        var size: usize = 0;
        var more_ready = false;
        var next_offset = s.offset();
        var i = start;
        while (i < s.log.items.len) : (i += 1) {
            const entry = s.log.items[i];
            if (input.topics.len > 0 and !contains(input.topics, entry.topic)) continue;
            const global = s.base_offset +| @as(i64, @intCast(i));
            const item_size = entry.data.len + entry.topic.len;
            if (size + item_size > types.max_poll_response_bytes and items.items.len > 0) {
                next_offset = global;
                more_ready = true;
                break;
            }
            size += item_size;
            try items.append(s.ctx.allocator(), .{ .topic = entry.topic, .data = entry.data, .offset = global });
        }
        return .{ .items = items.items, .next_offset = next_offset, .more_ready = more_ready };
    }

    fn contains(names: []const []const u8, name: []const u8) bool {
        for (names) |n| if (std.mem.eql(u8, n, name)) return true;
        return false;
    }
};

/// Publishes to one topic of a `WorkflowStream` from workflow code. A small value: copy it
/// freely while the run lasts.
pub const WorkflowTopicHandle = struct {
    stream: *WorkflowStream,
    name_: []const u8,

    pub fn name(h: WorkflowTopicHandle) []const u8 {
        return h.name_;
    }

    /// Appends `value` to the log: a `converter.Payload` as it is, anything else encoded
    /// with `converter.toPayload`. Subscribers waiting on the topic wake.
    pub fn publish(h: WorkflowTopicHandle, value: anytype) error{OutOfMemory}!void {
        const a = h.stream.ctx.allocator();
        const payload = try converter.toPayload(a, value);
        const data = try codec.encodePayloadWire(a, payload);
        try h.stream.log.append(a, .{ .topic = h.name_, .data = data });
    }
};
