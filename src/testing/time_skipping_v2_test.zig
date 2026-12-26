//! Live DevServer E2E and option-validation tests for `WorkflowEnvironment` Time Skipping v2.

const std = @import("std");
const client_mod = @import("../client.zig");
const converter = @import("../converter.zig");
const interceptor = @import("../interceptor.zig");
const proto = @import("../proto.zig");
const schedule = @import("../schedule.zig");
const testing_mod = @import("../testing.zig");
const workflow = @import("../workflow.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const DevServer = testing_mod.DevServer;
const TimeSkipper = testing_mod.TimeSkipper;
const WorkflowEnvironment = testing_mod.WorkflowEnvironment;
const wfs = proto.temporal.api.workflowservice.v1;
const testing = std.testing;

const Wait = struct {
    deadline_ns: i96,
    interval: Io.Duration,

    fn begin(interval: Io.Duration) Wait {
        return .{
            .deadline_ns = Io.Clock.awake.now(testing.io).nanoseconds + 30 * std.time.ns_per_s,
            .interval = interval,
        };
    }

    fn again(w: Wait) !void {
        if (Io.Clock.awake.now(testing.io).nanoseconds >= w.deadline_ns) {
            return error.Timeout;
        }
        try testing.io.sleep(w.interval, .awake);
    }
};

const ReversingCodec = struct {
    const encoding = "test/v2-reversed";
    encoded: std.atomic.Value(u32) = .init(0),

    fn codec(r: *ReversingCodec) converter.PayloadCodec {
        return .{ .ptr = r, .vtable = &.{ .encode = encode, .decode = decode } };
    }

    fn encode(ptr: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const r: *ReversingCodec = @ptrCast(@alignCast(ptr));
        _ = r.encoded.fetchAdd(@intCast(payloads.len), .monotonic);
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *o| {
            var serialized: Io.Writer.Allocating = .init(arena);
            p.encode(&serialized.writer, arena) catch return error.OutOfMemory;
            std.mem.reverse(u8, serialized.written());
            o.* = try converter.payloadWithEncoding(arena, encoding, serialized.written());
        }
        return out;
    }

    fn decode(_: *anyopaque, arena: Allocator, _: Io, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.dupe(converter.Payload, payloads);
        for (out) |*p| {
            if (!std.mem.eql(u8, converter.encodingOf(p.*) orelse "", encoding)) continue;
            const data = try arena.dupe(u8, p.data);
            std.mem.reverse(u8, data);
            var reader: Io.Reader = .fixed(data);
            p.* = converter.Payload.decode(&reader, arena) catch return error.CodecFailed;
        }
        return out;
    }
};

const StartObserverInterceptor = struct {
    starts_seen: std.atomic.Value(u32) = .init(0),
    stamped_enabled_seen: std.atomic.Value(u32) = .init(0),

    pub fn call(self: *StartObserverInterceptor, input: *interceptor.ClientCall, next: interceptor.Client.Next) interceptor.ClientError!void {
        if (input.request(wfs.StartWorkflowExecutionRequest)) |req| {
            _ = self.starts_seen.fetchAdd(1, .monotonic);
            if (req.time_skipping_config) |cfg| {
                if (cfg.enabled) _ = self.stamped_enabled_seen.fetchAdd(1, .monotonic);
            }
        }
        return next.call(input);
    }
};

const Fixtures = struct {
    const TimeSpan = struct {
        start_ns: i64,
        end_ns: i64,
    };

    fn sleepDay(ctx: *workflow.Context, tag: []const u8) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(std.time.s_per_day), .awake);
        return ctx.allocator().print("slept 24h: {s}", .{tag});
    }
    const SleepDay = workflow.Def("V2SleepDay", sleepDay);

    fn sleepDaySpan(ctx: *workflow.Context) !TimeSpan {
        const start_ns: i64 = @intCast(ctx.now().nanoseconds);
        try ctx.io().sleep(.fromSeconds(std.time.s_per_day), .awake);
        const end_ns: i64 = @intCast(ctx.now().nanoseconds);
        return .{ .start_ns = start_ns, .end_ns = end_ns };
    }
    const SleepDaySpan = workflow.Def("V2SleepDaySpan", sleepDaySpan);

    const GetPhase = workflow.QueryDef("v2_phase", fn () []const u8);
    const Finish = workflow.SignalDef("v2_finish", fn () void);

    fn twoPhaseSleep(ctx: *workflow.Context) ![]const u8 {
        const State = struct {
            phase: []const u8 = "before-first",
            fn query(s: *@This()) []const u8 {
                return s.phase;
            }
        };
        const state = try ctx.allocator().create(State);
        state.* = .{};
        try ctx.setQueryHandler(GetPhase, state, State.query);
        const finish_ch = try ctx.signalChannel(Finish);

        state.phase = "sleeping-first";
        try ctx.io().sleep(.fromSeconds(10 * std.time.s_per_hour), .awake);
        state.phase = "sleeping-second";
        try ctx.io().sleep(.fromSeconds(10 * std.time.s_per_hour), .awake);
        state.phase = "waiting-signal";
        _ = try finish_ch.receive();
        state.phase = "done";
        return "done";
    }
    const TwoPhaseSleep = workflow.Def("V2TwoPhaseSleep", twoPhaseSleep);

    fn sleepChild(ctx: *workflow.Context, wait_for_signal: bool) !TimeSpan {
        const State = struct {
            phase: []const u8 = "sleeping",
            fn query(s: *@This()) []const u8 {
                return s.phase;
            }
        };
        const state = try ctx.allocator().create(State);
        state.* = .{};
        try ctx.setQueryHandler(GetPhase, state, State.query);
        const finish_ch = try ctx.signalChannel(Finish);

        const start_ns: i64 = @intCast(ctx.now().nanoseconds);
        try ctx.io().sleep(.fromSeconds(std.time.s_per_day), .awake);
        const end_ns: i64 = @intCast(ctx.now().nanoseconds);
        if (wait_for_signal) {
            state.phase = "waiting-signal";
            _ = try finish_ch.receive();
        }
        state.phase = "done";
        return .{ .start_ns = start_ns, .end_ns = end_ns };
    }
    const SleepChild = workflow.Def("V2SleepChild", sleepChild);

    const ParentResult = struct {
        parent_start_ns: i64,
        child_start_ns: i64,
        child_end_ns: i64,
        parent_end_ns: i64,
    };

    fn sleepParent(ctx: *workflow.Context, child_id: []const u8, child_waits_for_signal: bool) !ParentResult {
        const parent_start_ns: i64 = @intCast(ctx.now().nanoseconds);
        try ctx.io().sleep(.fromSeconds(std.time.s_per_hour), .awake);
        const child = ctx.executeChildWorkflow(SleepChild, .{ .id = child_id }, .{child_waits_for_signal});
        const child_span = try child.get();
        const parent_end_ns: i64 = @intCast(ctx.now().nanoseconds);
        return .{
            .parent_start_ns = parent_start_ns,
            .child_start_ns = child_span.start_ns,
            .child_end_ns = child_span.end_ns,
            .parent_end_ns = parent_end_ns,
        };
    }
    const SleepParent = workflow.Def("V2SleepParent", sleepParent);

    fn continueAsNewChain(ctx: *workflow.Context, remaining: u32, first_start_ns: i64) !TimeSpan {
        const State = struct {
            step: u32,
            fn query(s: *@This()) u32 {
                return s.step;
            }
        };
        const state = try ctx.allocator().create(State);
        state.* = .{ .step = remaining };
        try ctx.setQueryHandler(GetStep, state, State.query);
        const finish_ch = try ctx.signalChannel(Finish);

        const start_ns = if (first_start_ns != 0) first_start_ns else @as(i64, @intCast(ctx.now().nanoseconds));
        try ctx.io().sleep(.fromSeconds(6 * std.time.s_per_hour), .awake);
        if (remaining > 1) {
            return ctx.continueAsNew(ContinueAsNewChain, .{}, .{ remaining - 1, start_ns });
        }
        const end_ns: i64 = @intCast(ctx.now().nanoseconds);
        state.step = 0;
        _ = try finish_ch.receive();
        return .{
            .start_ns = start_ns,
            .end_ns = end_ns,
        };
    }
    const ContinueAsNewChain = workflow.Def("V2ContinueAsNewChain", continueAsNewChain);

    const GetStep = workflow.QueryDef("v2_step", fn () u32);

    fn repeatedTimers(ctx: *workflow.Context, count: u32) !u32 {
        const State = struct {
            completed: u32 = 0,
            fn query(s: *@This()) u32 {
                return s.completed;
            }
        };
        const state = try ctx.allocator().create(State);
        state.* = .{};
        try ctx.setQueryHandler(GetStep, state, State.query);

        while (state.completed < count) {
            try ctx.io().sleep(.fromSeconds(std.time.s_per_hour), .awake);
            state.completed += 1;
        }
        return state.completed;
    }
    const RepeatedTimers = workflow.Def("V2RepeatedTimers", repeatedTimers);

    fn scheduledTick(ctx: *workflow.Context) !i64 {
        return @intCast(ctx.now().nanoseconds);
    }
    const ScheduledTick = workflow.Def("V2ScheduledTick", scheduledTick);
};

test "WorkflowEnvironment time skipping v2 refuses non-default test_server options before starting a server" {
    const prev_level = testing.log_level;
    testing.log_level = .err;
    defer testing.log_level = prev_level;

    const start_v2 = WorkflowEnvironment.startTimeSkippingV2WithOptions;
    try testing.expectError(error.InvalidOptions, start_v2(testing.allocator, testing.io, .{ .test_server = .{ .version = "v1.40.0" } }));
    try testing.expectError(error.InvalidOptions, start_v2(testing.allocator, testing.io, .{ .test_server = .{ .port = 7233 } }));
    try testing.expectError(error.InvalidOptions, start_v2(testing.allocator, testing.io, .{ .test_server = .{ .extra_args = &.{"--log-level"} } }));
    try testing.expectError(error.InvalidOptions, start_v2(testing.allocator, testing.io, .{ .test_server = .{ .startup_timeout = .fromSeconds(2) } }));
    try testing.expectError(error.InvalidOptions, start_v2(testing.allocator, testing.io, .{ .test_server = .{ .existing_path = "/bin/false" } }));
}

test "WorkflowEnvironment time skipping v2 auto-skips long timers while env.now stays wall-clock time" {
    const env = try WorkflowEnvironment.startTimeSkippingV2(testing.allocator, testing.io);
    defer env.deinit();
    try testing.expect(env.server == .dev);
    try env.registerWorkflow(Fixtures.SleepDaySpan);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const wall_before = Io.Clock.real.now(testing.io);
    const mono_before = Io.Clock.awake.now(testing.io);

    // Direct executeWorkflow auto-skips the 24h timer and replays cleanly.
    const direct_span = try env.executeWorkflow(Fixtures.SleepDaySpan, .{}, a, null);
    try testing.expect(direct_span.end_ns - direct_span.start_ns >= std.time.ns_per_day);

    // Inspect workflowInfo on an explicitly tracked run to verify virtual clock advancement.
    var run = try env.startWorkflow(Fixtures.SleepDaySpan, .{}, .{});
    defer run.deinit();
    const span = try env.getResult(Fixtures.SleepDaySpan, &run, a, null);
    try testing.expect(span.end_ns - span.start_ns >= std.time.ns_per_day);

    const mono_elapsed = mono_before.durationTo(Io.Clock.awake.now(testing.io));
    try testing.expect(mono_elapsed.nanoseconds < 60 * std.time.ns_per_s);

    const ts_info = (try env.timeSkipper().workflowInfo(a, run.id, run.run_id)).?;
    const virtual_now = ts_info.current_time.?;
    try testing.expect(wall_before.durationTo(virtual_now).nanoseconds >= std.time.ns_per_day - 5 * std.time.ns_per_s);

    // Unlike v1, v2 has no global server clock: env.now() remains wall-clock time.
    const env_now = try env.now();
    const wall_after = Io.Clock.real.now(testing.io);
    const skew_ns = @abs(wall_after.nanoseconds - env_now.nanoseconds);
    try testing.expect(skew_ns < 10 * std.time.ns_per_s);
}

test "WorkflowEnvironment time skipping v2 opt-out pauses virtual time until explicit fastForwardWorkflow" {
    const env = try WorkflowEnvironment.startTimeSkippingV2(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Fixtures.TwoPhaseSleep);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var run = try env.startWorkflow(Fixtures.TwoPhaseSleep, .{
        .time_skipping_config = .{ .enabled = false },
    }, .{});
    defer run.deinit();

    // Querying confirms the workflow reached its first 10h timer and stayed paused there.
    const phase_before = try env.queryWorkflow(Fixtures.GetPhase, a, run.id, .{});
    try testing.expectEqualStrings("sleeping-first", phase_before);

    const info_before = (try env.timeSkipper().workflowInfo(a, run.id, run.run_id)).?;
    try testing.expect(info_before.effective_config != null);
    try testing.expect(!info_before.effective_config.?.enabled);

    // Bounded fast-forward of 12h crosses only the first 10h timer, pausing at the second.
    var ff_failure: ?TimeSkipper.FastForwardFailure = null;
    const ff1 = try env.timeSkipper().fastForwardWorkflow(a, run.id, run.run_id, .fromSeconds(12 * std.time.s_per_hour), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(ff1.has_completed);
    try testing.expect(ff1.target_time != null);

    const phase_mid = try env.queryWorkflow(Fixtures.GetPhase, a, run.id, .{});
    try testing.expectEqualStrings("sleeping-second", phase_mid);

    const info_mid = (try env.timeSkipper().workflowInfo(a, run.id, run.run_id)).?;
    try testing.expect(info_mid.effective_config != null);
    try testing.expect(!info_mid.effective_config.?.enabled);

    // Second bounded fast-forward of 12h crosses the second 10h timer while the workflow
    // remains open waiting for Finish, so fastForwardWorkflow completes cleanly.
    const ff2 = try env.timeSkipper().fastForwardWorkflow(a, run.id, run.run_id, .fromSeconds(12 * std.time.s_per_hour), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(ff2.has_completed);
    try testing.expect(ff2.target_time != null);

    try testing.expectEqualStrings("waiting-signal", try env.queryWorkflow(Fixtures.GetPhase, a, run.id, .{}));
    try env.signalWorkflow(Fixtures.Finish, run.id, .{});

    const result = try env.getResult(Fixtures.TwoPhaseSleep, &run, a, null);
    try testing.expectEqualStrings("done", result);
}

test "WorkflowEnvironment time skipping v2 setAutoTimeSkipping and startTimeSkippingV2WithOptions compose interceptors and codecs" {
    var reversing: ReversingCodec = .{};
    const codecs = [_]converter.PayloadCodec{reversing.codec()};
    var observer: StartObserverInterceptor = .{};
    const caller_interceptors = [_]interceptor.Client{interceptor.Client.from(StartObserverInterceptor, &observer)};

    // Also verify passing --enable-time-skipping in extra_args does not break startup.
    const env = try WorkflowEnvironment.startTimeSkippingV2WithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &DevServer.time_skipping_args },
        .codecs = &codecs,
        .interceptors = &caller_interceptors,
    });
    defer env.deinit();
    try env.registerWorkflow(Fixtures.SleepDay);
    try env.registerWorkflow(Fixtures.TwoPhaseSleep);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Auto time skipping is enabled by default: both the codec and caller interceptor run.
    var auto_run = try env.startWorkflow(Fixtures.SleepDay, .{}, .{"composed"});
    defer auto_run.deinit();
    const auto_result = try env.getResult(Fixtures.SleepDay, &auto_run, a, null);
    try testing.expectEqualStrings("slept 24h: composed", auto_result);
    try testing.expectEqual(@as(u32, 1), observer.starts_seen.load(.monotonic));
    try testing.expectEqual(@as(u32, 1), observer.stamped_enabled_seen.load(.monotonic));
    try testing.expect(reversing.encoded.load(.monotonic) >= 2);

    // Verify payloads stored on the server were encoded by the caller's codec.
    var plain = try client_mod.Client.connect(testing.allocator, testing.io, env.server.dev.clientOptions());
    defer plain.close();
    const raw = try plain.fetchHistory(a, auto_run.id, auto_run.run_id);
    const input_payload = raw.events.items[0].attributes.?.workflow_execution_started_event_attributes.input.?.payloads.items[0];
    try testing.expectEqualStrings(ReversingCodec.encoding, converter.encodingOf(input_payload).?);

    // Disable auto time skipping globally: subsequent start stays paused until fast-forwarded.
    env.setAutoTimeSkipping(false);
    var paused_run = try env.startWorkflow(Fixtures.TwoPhaseSleep, .{}, .{});
    defer paused_run.deinit();
    try testing.expectEqual(@as(u32, 2), observer.starts_seen.load(.monotonic));
    try testing.expectEqual(@as(u32, 1), observer.stamped_enabled_seen.load(.monotonic));

    try testing.expectEqualStrings("sleeping-first", try env.queryWorkflow(Fixtures.GetPhase, a, paused_run.id, .{}));
    var ff_failure: ?TimeSkipper.FastForwardFailure = null;
    const ff = try env.timeSkipper().fastForwardWorkflow(a, paused_run.id, paused_run.run_id, .fromSeconds(24 * std.time.s_per_hour), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(ff.has_completed);
    try testing.expectEqualStrings("waiting-signal", try env.queryWorkflow(Fixtures.GetPhase, a, paused_run.id, .{}));
    try env.signalWorkflow(Fixtures.Finish, paused_run.id, .{});
    try testing.expectEqualStrings("done", try env.getResult(Fixtures.TwoPhaseSleep, &paused_run, a, null));

    // Re-enable auto time skipping: subsequent execution auto-skips again.
    env.setAutoTimeSkipping(true);
    const restored_result = try env.executeWorkflow(Fixtures.SleepDay, .{"restored"}, a, null);
    try testing.expectEqualStrings("slept 24h: restored", restored_result);
    try testing.expectEqual(@as(u32, 3), observer.starts_seen.load(.monotonic));
    try testing.expectEqual(@as(u32, 2), observer.stamped_enabled_seen.load(.monotonic));

    // fromClient environments have no owned interceptor; setAutoTimeSkipping is a safe no-op
    // and timeSkipper() still works against the same server.
    const borrowed = try WorkflowEnvironment.fromClient(testing.allocator, testing.io, &plain);
    defer borrowed.deinit();
    borrowed.setAutoTimeSkipping(false);
    borrowed.setAutoTimeSkipping(true);
    const borrowed_info = (try borrowed.timeSkipper().workflowInfo(a, auto_run.id, auto_run.run_id)).?;
    try testing.expect(borrowed_info.current_time != null);
}

test "WorkflowEnvironment time skipping v2 supports child propagation, disable_propagation, and continue-as-new" {
    const env = try WorkflowEnvironment.startTimeSkippingV2(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Fixtures.SleepChild);
    try env.registerWorkflow(Fixtures.SleepParent);
    try env.registerWorkflow(Fixtures.ContinueAsNewChain);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Default propagation: child inherits enabled=true and parent's virtual start time.
    // Each execution has its own virtual clock: child starts at parent's post-sleep time
    // (+1h) and skips its own 24h timer without advancing parent's clock backwards/forwards.
    const prop_child_id = try a.print("v2-child-prop-{s}", .{env.task_queue});
    const prop_res = try env.executeWorkflow(Fixtures.SleepParent, .{ prop_child_id, false }, a, null);
    try testing.expect(prop_res.child_start_ns - prop_res.parent_start_ns >= std.time.ns_per_hour);
    try testing.expect(prop_res.child_end_ns - prop_res.child_start_ns >= std.time.ns_per_day);
    try testing.expect(prop_res.parent_end_ns - prop_res.parent_start_ns >= std.time.ns_per_hour);

    // 2. disable_propagation: child inherits parent's virtual start time without auto-skipping.
    const noprop_child_id = try a.print("v2-child-noprop-{s}", .{env.task_queue});
    var parent_run = try env.startWorkflow(Fixtures.SleepParent, .{
        .time_skipping_config = .{ .enabled = true, .disable_propagation = true },
    }, .{ noprop_child_id, true });
    defer parent_run.deinit();

    // Wait for the child workflow to complete its first workflow task (setting up its query
    // handler and starting its 24h timer) before querying; querying before the first workflow
    // task is scheduled can fail with FAILED_PRECONDITION ("Workflow task is not scheduled yet").
    const wait_child = Wait.begin(.fromMilliseconds(50));
    while (true) {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        const desc = env.client.describeWorkflow(scratch.allocator(), noprop_child_id, "") catch |err| switch (err) {
            error.NotFound => {
                try wait_child.again();
                continue;
            },
            else => return err,
        };
        if (desc.history_length >= 5) break;
        try wait_child.again();
    }
    try testing.expectEqualStrings("sleeping", try env.queryWorkflow(Fixtures.GetPhase, a, noprop_child_id, .{}));

    const child_info = (try env.timeSkipper().workflowInfo(a, noprop_child_id, "")).?;
    try testing.expect(child_info.current_time != null);
    if (child_info.effective_config) |cfg| {
        try testing.expect(!cfg.enabled);
    }

    // Explicitly fast-forwarding the child crosses its 24h timer, then signaling finishes it.
    var ff_failure: ?TimeSkipper.FastForwardFailure = null;
    const child_ff = try env.timeSkipper().fastForwardWorkflow(a, noprop_child_id, "", .fromSeconds(25 * std.time.s_per_hour), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(child_ff.has_completed);
    try testing.expectEqualStrings("waiting-signal", try env.queryWorkflow(Fixtures.GetPhase, a, noprop_child_id, .{}));
    try env.signalWorkflow(Fixtures.Finish, noprop_child_id, .{});

    const noprop_res = try env.getResult(Fixtures.SleepParent, &parent_run, a, null);
    try testing.expect(noprop_res.child_start_ns - noprop_res.parent_start_ns >= std.time.ns_per_hour);
    try testing.expect(noprop_res.child_end_ns - noprop_res.child_start_ns >= std.time.ns_per_day);

    // 3. Continue-as-new chain: fastForwardWorkflow polls with empty run_id across runs.
    var can_run = try env.startWorkflow(Fixtures.ContinueAsNewChain, .{
        .time_skipping_config = .{ .enabled = false },
    }, .{ 3, 0 });
    defer can_run.deinit();

    try testing.expectEqual(@as(u32, 3), try env.queryWorkflow(Fixtures.GetStep, a, can_run.id, .{}));

    const can_ff = try env.timeSkipper().fastForwardWorkflow(a, can_run.id, can_run.run_id, .fromSeconds(20 * std.time.s_per_hour), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(can_ff.has_completed);
    try testing.expect(can_ff.target_time != null);

    try testing.expectEqual(@as(u32, 0), try env.queryWorkflow(Fixtures.GetStep, a, can_run.id, .{}));
    try env.signalWorkflow(Fixtures.Finish, can_run.id, .{});

    const can_span = try env.getResult(Fixtures.ContinueAsNewChain, &can_run, a, null);
    try testing.expect(can_span.end_ns - can_span.start_ns >= 18 * std.time.ns_per_hour);
}

test "WorkflowEnvironment time skipping v2 max_session_skip_count stops auto skipping and resets on config update" {
    // Pass an extra_arg without --enable-time-skipping so startTimeSkippingV2WithOptions
    // exercises concatenating DevServer.time_skipping_args onto caller extra_args.
    const extra_args = [_][]const u8{ "--dynamic-config-value", "frontend.enableServerVersionCheck=false" };
    const env = try WorkflowEnvironment.startTimeSkippingV2WithOptions(testing.allocator, testing.io, .{
        .dev_server = .{ .extra_args = &extra_args },
    });
    defer env.deinit();
    try env.registerWorkflow(Fixtures.RepeatedTimers);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var run = try env.startWorkflow(Fixtures.RepeatedTimers, .{
        .time_skipping_config = .{ .enabled = true, .max_session_skip_count = 2 },
    }, .{5});
    defer run.deinit();

    // Wait until the server exhausts max_session_skip_count and auto-disables time skipping.
    const wait = Wait.begin(.fromMilliseconds(50));
    var capped_info: testing_mod.TimeSkippingInfo = undefined;
    while (true) {
        var scratch: std.heap.ArenaAllocator = .init(testing.allocator);
        defer scratch.deinit();
        if (try env.timeSkipper().workflowInfo(scratch.allocator(), run.id, run.run_id)) |info| {
            if (info.effective_config) |cfg| {
                if (!cfg.enabled and info.current_session_skip_count >= 2) {
                    capped_info = info;
                    break;
                }
            }
        }
        try wait.again();
    }

    try testing.expectEqual(@as(i32, 2), capped_info.current_session_skip_count);
    try testing.expect(!capped_info.effective_config.?.enabled);
    const completed_so_far = try env.queryWorkflow(Fixtures.GetStep, a, run.id, .{});
    try testing.expect(completed_so_far >= 1 and completed_so_far <= 2);

    // Updating time_skipping_config resets the session and lets the remaining timers skip.
    _ = try env.client.updateWorkflowExecutionOptions(a, run.id, run.run_id, .{
        .time_skipping_config = .{ .enabled = true, .max_session_skip_count = 10 },
    });
    const final_completed = try env.getResult(Fixtures.RepeatedTimers, &run, a, null);
    try testing.expectEqual(@as(u32, 5), final_completed);
}

test "WorkflowEnvironment time skipping v2 schedule fastForwardSchedule and setTimeSkippingConfig" {
    const env = try WorkflowEnvironment.startTimeSkippingV2(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Fixtures.ScheduledTick);
    try env.startWorker();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const schedule_id = try a.print("v2-sched-{s}", .{env.task_queue});
    var handle = try env.client.createSchedule(schedule_id, .{
        .schedule = .{
            .action = try schedule.startWorkflow(a, Fixtures.ScheduledTick, .{}, .{
                .id = try a.print("v2-sched-wf-{s}", .{env.task_queue}),
                .task_queue = env.task_queue,
            }),
            .spec = .{ .intervals = &.{.{ .every = .fromSeconds(std.time.s_per_hour) }} },
            .policies = .{ .overlap = .allow_all },
        },
        .time_skipping_config = .{ .enabled = false },
    });
    defer handle.deinit();
    defer handle.delete() catch {};

    const initial_desc = try handle.describe(a);
    const initial_ts = initial_desc.info.time_skipping_info.?;
    try testing.expect(initial_ts.effective_config != null);
    try testing.expect(!initial_ts.effective_config.?.enabled);

    const initial_info = (try env.timeSkipper().scheduleInfo(a, schedule_id)).?;
    try testing.expect(initial_info.current_time != null);
    try testing.expect(initial_info.effective_config != null);
    try testing.expect(!initial_info.effective_config.?.enabled);
    if (initial_ts.current_time) |t0| {
        const drift_ns = t0.durationTo(initial_info.current_time.?).nanoseconds;
        try testing.expect(drift_ns >= 0);
        try testing.expect(drift_ns < 10 * std.time.ns_per_s);
    }

    // Fast-forward 3h 1m: triggers at least 3 hourly scheduled executions.
    var ff_failure: ?TimeSkipper.FastForwardFailure = null;
    const ff = try env.timeSkipper().fastForwardSchedule(
        a,
        schedule_id,
        .fromSeconds(3 * std.time.s_per_hour + 60),
        .{},
        &ff_failure,
    );
    try testing.expect(ff_failure == null);
    try testing.expect(ff.has_completed);
    try testing.expect(ff.target_time != null);

    const after_desc = try handle.describe(a);
    try testing.expect(after_desc.info.action_count >= 3);
    const after_ts = after_desc.info.time_skipping_info.?;
    try testing.expect(after_ts.current_time != null);
    if (initial_ts.current_time) |t0| {
        try testing.expect(t0.durationTo(after_ts.current_time.?).nanoseconds >= 3 * std.time.ns_per_hour);
    }

    const after_info = (try env.timeSkipper().scheduleInfo(a, schedule_id)).?;
    try testing.expect(after_info.fast_forward_info != null);
    try testing.expect(after_info.fast_forward_info.?.has_completed);

    // ScheduleHandle.setTimeSkippingConfig updates the schedule's config.
    try handle.setTimeSkippingConfig(.{
        .enabled = false,
        .disable_propagation = true,
        .max_session_skip_count = 7,
    });
    const updated_info = (try env.timeSkipper().scheduleInfo(a, schedule_id)).?;
    try testing.expect(updated_info.effective_config != null);
    try testing.expect(!updated_info.effective_config.?.enabled);
    try testing.expect(updated_info.effective_config.?.disable_propagation);
    try testing.expectEqual(@as(i32, 7), updated_info.effective_config.?.max_session_skip_count);
}

test "WorkflowEnvironment time skipping v2 default environment creates and fast-forwards plain schedules" {
    const env = try WorkflowEnvironment.startTimeSkippingV2(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Fixtures.ScheduledTick);
    try env.startWorker();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Plain schedule created in the default state (auto time skipping on, no explicit config).
    const default_sched_id = try a.print("v2-plain-default-{s}", .{env.task_queue});
    var default_handle = try env.client.createSchedule(default_sched_id, .{
        .schedule = .{
            .action = try schedule.startWorkflow(a, Fixtures.ScheduledTick, .{}, .{
                .id = try a.print("v2-plain-default-wf-{s}", .{env.task_queue}),
                .task_queue = env.task_queue,
            }),
            .spec = .{ .intervals = &.{.{ .every = .fromSeconds(std.time.s_per_hour) }} },
            .policies = .{ .overlap = .allow_all },
        },
    });
    defer default_handle.deinit();
    defer default_handle.delete() catch {};

    var ff_failure: ?TimeSkipper.FastForwardFailure = null;
    const def_ff = try env.timeSkipper().fastForwardSchedule(a, default_sched_id, .fromSeconds(2 * std.time.s_per_hour + 60), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(def_ff.has_completed);
    try testing.expect(def_ff.target_time != null);
    const def_after = try default_handle.describe(a);
    try testing.expect(def_after.info.action_count >= 2);
    try testing.expect(def_after.info.time_skipping_info != null);
    const def_info = (try env.timeSkipper().scheduleInfo(a, default_sched_id)).?;
    try testing.expect(def_info.fast_forward_info != null);
    try testing.expect(def_info.fast_forward_info.?.has_completed);

    // 2. Schedule with existing initial_patch (trigger_immediately) and no time_skipping_config.
    const patch_sched_id = try a.print("v2-plain-patch-{s}", .{env.task_queue});
    var patch_handle = try env.client.createSchedule(patch_sched_id, .{
        .schedule = .{
            .action = try schedule.startWorkflow(a, Fixtures.ScheduledTick, .{}, .{
                .id = try a.print("v2-plain-patch-wf-{s}", .{env.task_queue}),
                .task_queue = env.task_queue,
            }),
            .spec = .{ .intervals = &.{.{ .every = .fromSeconds(std.time.s_per_hour) }} },
            .policies = .{ .overlap = .allow_all },
        },
        .trigger_immediately = true,
    });
    defer patch_handle.deinit();
    defer patch_handle.delete() catch {};

    const patch_ff = try env.timeSkipper().fastForwardSchedule(a, patch_sched_id, .fromSeconds(std.time.s_per_hour + 60), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(patch_ff.has_completed);
    const patch_after = try patch_handle.describe(a);
    try testing.expect(patch_after.info.action_count >= 2);

    // 3. Plain schedule created with global auto time skipping off can also be fast-forwarded.
    env.setAutoTimeSkipping(false);
    const off_sched_id = try a.print("v2-plain-off-{s}", .{env.task_queue});
    var off_handle = try env.client.createSchedule(off_sched_id, .{
        .schedule = .{
            .action = try schedule.startWorkflow(a, Fixtures.ScheduledTick, .{}, .{
                .id = try a.print("v2-plain-off-wf-{s}", .{env.task_queue}),
                .task_queue = env.task_queue,
            }),
            .spec = .{ .intervals = &.{.{ .every = .fromSeconds(std.time.s_per_hour) }} },
            .policies = .{ .overlap = .allow_all },
        },
    });
    defer off_handle.deinit();
    defer off_handle.delete() catch {};

    const off_ff = try env.timeSkipper().fastForwardSchedule(a, off_sched_id, .fromSeconds(2 * std.time.s_per_hour + 60), .{}, &ff_failure);
    try testing.expect(ff_failure == null);
    try testing.expect(off_ff.has_completed);
    try testing.expect(off_ff.target_time != null);
    const off_after = try off_handle.describe(a);
    try testing.expect(off_after.info.action_count >= 2);
    try testing.expect(off_after.info.time_skipping_info != null);
}
