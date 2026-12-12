//! The OpenTelemetry tracer against a local OTLP HTTP receiver: spans started and finished
//! through `temporal.tracing.Tracer` arrive over HTTP/protobuf with their names, kinds,
//! attributes, parent and status. The tracer's copies of a span's strings are released once
//! its exporter has exported the span, and not before.

const std = @import("std");
const temporal = @import("temporal");
const otel = @import("opentelemetry-sdk");
const proto = @import("opentelemetry-proto");
const root = @import("root.zig");
const tracing = temporal.tracing;
const testing = std.testing;
const Io = std.Io;

/// Accepts `POST /v1/traces` on 127.0.0.1 at a port of its own, decodes each body as an
/// `ExportTraceServiceRequest`, keeps its spans and answers 200.
const Receiver = struct {
    io: Io,
    server: Io.net.Server,
    arena: std.heap.ArenaAllocator,
    mutex: Io.Mutex = .init,
    spans: std.ArrayList(proto.trace_v1.Span) = .empty,
    /// Requests that were not a decodable `POST /v1/traces`.
    rejected: u32 = 0,
    stopping: std.atomic.Value(bool) = .init(false),
    task: ?Io.Future(void) = null,

    fn start(r: *Receiver, io: Io) !void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        r.* = .{ .io = io, .server = try address.listen(io, .{}), .arena = .init(testing.allocator) };
        r.task = try io.concurrent(serve, .{r});
    }

    fn port(r: *const Receiver) u16 {
        return r.server.socket.address.getPort();
    }

    /// Stops the accept loop by connecting once after setting `stopping`, then frees all.
    fn stop(r: *Receiver) void {
        r.stopping.store(true, .release);
        if (r.task) |*task| {
            if (r.server.socket.address.connect(r.io, .{ .mode = .stream })) |s| {
                s.close(r.io);
            } else |_| {}
            task.await(r.io);
        }
        r.server.deinit(r.io);
        r.arena.deinit();
    }

    fn serve(r: *Receiver) void {
        while (!r.stopping.load(.acquire)) {
            const stream = r.server.accept(r.io) catch return;
            defer stream.close(r.io);
            if (r.stopping.load(.acquire)) return;
            r.handle(stream) catch {};
        }
    }

    fn handle(r: *Receiver, stream: Io.net.Stream) !void {
        var read_buffer: [8192]u8 = undefined;
        var write_buffer: [1024]u8 = undefined;
        var reader = stream.reader(r.io, &read_buffer);
        var writer = stream.writer(r.io, &write_buffer);
        var server = std.http.Server.init(&reader.interface, &writer.interface);
        // One request per connection, closed after the answer, so the accept loop never
        // waits on an idle connection and `stop` always reaches it.
        var request = server.receiveHead() catch return;
        const ok = request.head.method == .POST and std.mem.eql(u8, request.head.target, "/v1/traces");
        var body_buffer: [8192]u8 = undefined;
        const body = try (try request.readerExpectContinue(&body_buffer)).allocRemaining(testing.allocator, .unlimited);
        defer testing.allocator.free(body);
        if (!ok or !r.keep(body)) {
            r.mutex.lockUncancelable(r.io);
            r.rejected += 1;
            r.mutex.unlock(r.io);
            return request.respond("", .{ .status = .bad_request, .keep_alive = false });
        }
        try request.respond("", .{ .status = .ok, .keep_alive = false });
    }

    fn keep(r: *Receiver, body: []const u8) bool {
        r.mutex.lockUncancelable(r.io);
        defer r.mutex.unlock(r.io);
        const a = r.arena.allocator();
        var body_reader: Io.Reader = .fixed(body);
        const message = proto.collector_trace_v1.ExportTraceServiceRequest.decode(&body_reader, a) catch return false;
        for (message.resource_spans.items) |rs| for (rs.scope_spans.items) |ss| {
            r.spans.appendSlice(a, ss.spans.items) catch return false;
        };
        return true;
    }

    fn find(r: *Receiver, name: []const u8) ?proto.trace_v1.Span {
        r.mutex.lockUncancelable(r.io);
        defer r.mutex.unlock(r.io);
        for (r.spans.items) |s| if (std.mem.eql(u8, s.name, name)) return s;
        return null;
    }
};

fn attribute(span: proto.trace_v1.Span, key: []const u8) ?[]const u8 {
    for (span.attributes.items) |kv| if (std.mem.eql(u8, kv.key, key)) {
        const v = (kv.value orelse return null).value orelse return null;
        return switch (v) {
            .string_value => |s| s,
            else => null,
        };
    };
    return null;
}

/// A provider exporting over OTLP HTTP/protobuf to a `Receiver`, and the tracer on it.
/// Initialized in place, since the provider borrows `prng` and the processor `t`.
const Export = struct {
    env_map: std.process.Environ.Map,
    config: *otel.otlp.ConfigOptions,
    endpoint_buffer: [32]u8,
    exporter: *otel.trace.OTLPExporter,
    processor: *otel.trace.BatchingProcessor,
    prng: std.Random.DefaultPrng,
    provider: *otel.trace.TracerProvider,
    t: root.Tracer,

    const Options = struct {
        /// The tracer's allocator.
        tracer_gpa: std.mem.Allocator = testing.allocator,
    };

    fn start(e: *Export, receiver: *const Receiver, options: Options) !void {
        const io = testing.io;
        const gpa = testing.allocator;
        e.env_map = .init(gpa);
        errdefer e.env_map.deinit();
        e.config = try otel.otlp.ConfigOptions.init(gpa, &e.env_map);
        errdefer e.config.deinit();
        e.config.endpoint = try std.fmt.bufPrint(&e.endpoint_buffer, "127.0.0.1:{d}", .{receiver.port()});
        try testing.expectEqual(otel.otlp.Protocol.http_protobuf, e.config.protocol);
        e.exporter = try otel.trace.OTLPExporter.init(gpa, io, e.config);
        errdefer e.exporter.deinit();
        e.prng = .init(0x7e57);
        e.provider = try otel.trace.TracerProvider.init(gpa, io, .{ .Random = .init(e.prng.random()) });
        errdefer e.provider.deinit();
        e.t = .init(options.tracer_gpa, io, try e.provider.getTracer(.{ .name = "temporal-test" }));
        e.processor = try otel.trace.BatchingProcessor.init(gpa, io, e.t.spanExporter(e.exporter.asSpanExporter()), .{});
        errdefer {
            e.processor.asSpanProcessor().shutdown() catch {};
            e.processor.deinit();
        }
        try e.provider.addSpanProcessor(e.processor.asSpanProcessor());
    }

    /// Shuts the provider down, exporting what is left, and frees everything.
    fn stop(e: *Export) void {
        e.provider.shutdown();
        e.t.deinit();
        e.provider.deinit();
        e.processor.deinit();
        e.exporter.deinit();
        e.config.deinit();
        e.env_map.deinit();
    }
};

test "spans started through temporal.tracing.Tracer arrive at an OTLP HTTP receiver with their parent, kind, attributes and status" {
    const io = testing.io;
    const gpa = testing.allocator;
    var receiver: Receiver = undefined;
    try receiver.start(io);
    defer receiver.stop();
    var e: Export = undefined;
    try e.start(&receiver, .{});
    defer e.stop();
    const provider = e.provider;
    const tracer = e.t.tracer();

    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    {
        // The name and tag values are copies the caller frees right away.
        const workflow_id = try gpa.dupe(u8, "order-1");
        defer gpa.free(workflow_id);
        const client = try tracer.startSpan(a, .{
            .operation = .start_workflow,
            .name = "Order",
            .tags = &.{.{ .name = "temporalWorkflowID", .value = workflow_id }},
        });
        const traceparent = client.context.get("traceparent").?;
        try testing.expectEqual(@as(usize, 55), traceparent.len);
        try testing.expectEqual(@as(?[]const u8, null), client.context.get("tracestate"));

        const server = try tracer.startSpan(a, .{
            .operation = .run_workflow,
            .name = "Order",
            .parent = client.context,
            .start_time = .fromNanoseconds(1_700_000_000 * std.time.ns_per_s),
            .tags = &.{ .{ .name = "temporalWorkflowID", .value = workflow_id }, .{ .name = "temporalRunID", .value = "run-1" } },
        });
        // The child shares the trace ID.
        try testing.expectEqualStrings(traceparent[3..35], server.context.get("traceparent").?[3..35]);
        const failure = try gpa.dupe(u8, "PaymentDeclined");
        defer gpa.free(failure);
        tracer.finishSpan(server, .{ .failure = failure });
        tracer.finishSpan(client, .{});
        // A span the tracer could not start, finished, does nothing.
        tracer.finishSpan(.{}, .{ .failure = "ignored" });

        try provider.forceFlush();

        const sent = receiver.find("StartWorkflow:Order") orelse return error.TestSpanNotReceived;
        const ran = receiver.find("RunWorkflow:Order") orelse return error.TestSpanNotReceived;
        try testing.expectEqual(proto.trace_v1.Span.SpanKind.SPAN_KIND_CLIENT, sent.kind);
        try testing.expectEqual(proto.trace_v1.Span.SpanKind.SPAN_KIND_SERVER, ran.kind);
        try testing.expectEqualStrings("order-1", attribute(sent, "temporalWorkflowID").?);
        try testing.expectEqualStrings("run-1", attribute(ran, "temporalRunID").?);
        try testing.expectEqual(@as(usize, 0), sent.parent_span_id.len);
        try testing.expectEqualSlices(u8, sent.span_id, ran.parent_span_id);
        try testing.expectEqualSlices(u8, sent.trace_id, ran.trace_id);
        var hex: [16]u8 = undefined;
        try testing.expectEqualStrings(traceparent[36..52], std.fmt.bufPrint(&hex, "{x}", .{sent.span_id}) catch unreachable);
        try testing.expectEqual(@as(u64, 1_700_000_000 * std.time.ns_per_s), ran.start_time_unix_nano);
        try testing.expectEqual(proto.trace_v1.Status.StatusCode.STATUS_CODE_ERROR, ran.status.?.code);
        try testing.expectEqualStrings("PaymentDeclined", ran.status.?.message);
        try testing.expect(sent.status == null or sent.status.?.code != .STATUS_CODE_ERROR);
        try testing.expectEqual(@as(u32, 0), receiver.rejected);
    }
}

test "a span workflow code started arrives with its bare name, its attributes, kind internal and its parent" {
    const io = testing.io;
    var receiver: Receiver = undefined;
    try receiver.start(io);
    defer receiver.stop();
    var e: Export = undefined;
    try e.start(&receiver, .{});
    defer e.stop();
    const tracer = e.t.tracer();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const run = try tracer.startSpan(a, .{ .operation = .run_workflow, .name = "Order" });
    const app = try tracer.startSpan(a, .{
        .operation = .application,
        .name = "workflow-operation",
        .parent = run.context,
        .tags = &.{ .{ .name = "step", .value = "charge" }, .{ .name = "temporalWorkflowID", .value = "order-1" }, .{ .name = "temporalRunID", .value = "run-1" } },
    });
    const activity = try tracer.startSpan(a, .{ .operation = .start_activity, .name = "Charge", .parent = app.context });
    tracer.finishSpan(activity, .{});
    tracer.finishSpan(app, .{});
    tracer.finishSpan(run, .{});
    try e.provider.forceFlush();

    const ran = receiver.find("RunWorkflow:Order") orelse return error.TestSpanNotReceived;
    const got = receiver.find("workflow-operation") orelse return error.TestSpanNotReceived;
    const started = receiver.find("StartActivity:Charge") orelse return error.TestSpanNotReceived;
    try testing.expectEqual(proto.trace_v1.Span.SpanKind.SPAN_KIND_INTERNAL, got.kind);
    try testing.expectEqualStrings("charge", attribute(got, "step").?);
    try testing.expectEqualStrings("order-1", attribute(got, "temporalWorkflowID").?);
    try testing.expectEqualStrings("run-1", attribute(got, "temporalRunID").?);
    try testing.expectEqualSlices(u8, ran.span_id, got.parent_span_id);
    try testing.expectEqualSlices(u8, ran.trace_id, got.trace_id);
    try testing.expectEqualSlices(u8, got.span_id, started.parent_span_id);
    try testing.expectEqual(@as(u32, 0), receiver.rejected);
}

test "a traceparent round-trips through spanContext and fromSpanContext" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields = [_]tracing.Field{
        .{ .name = "TraceParent", .value = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" },
        .{ .name = "tracestate", .value = "vendor=v1,other=v2" },
    };
    const sc = (try root.spanContext(a, .{ .fields = &fields })).?;
    try testing.expect(sc.isRemote());
    try testing.expect(sc.trace_flags.isSampled());
    const back = try root.fromSpanContext(a, sc);
    try testing.expectEqualStrings(fields[0].value, back.get("traceparent").?);
    try testing.expectEqualStrings(fields[1].value, back.get("tracestate").?);

    // No traceparent, or one that is not valid: no span context, and nothing to send.
    try testing.expectEqual(@as(?otel.api.trace.SpanContext, null), try root.spanContext(a, .{}));
    const bad = [_]tracing.Field{.{ .name = "traceparent", .value = "00-00000000000000000000000000000000-b7ad6b7169203331-01" }};
    try testing.expectEqual(@as(?otel.api.trace.SpanContext, null), try root.spanContext(a, .{ .fields = &bad }));
    const invalid = otel.api.trace.SpanContext.init(.zero(), .zero(), .default(), .init(a), false);
    try testing.expect((try root.fromSpanContext(a, invalid)).isEmpty());
}

/// An allocator counting what is live in it, for the tracer: the copies of span strings it
/// keeps, and the spans it starts. Thread-safe, as `testing.allocator` is.
const Counting = struct {
    allocations: std.atomic.Value(usize) = .init(0),
    bytes: std.atomic.Value(usize) = .init(0),

    const Live = struct { allocations: usize, bytes: usize };

    fn allocator(c: *Counting) std.mem.Allocator {
        return .{ .ptr = c, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn live(c: *const Counting) Live {
        return .{ .allocations = c.allocations.load(.acquire), .bytes = c.bytes.load(.acquire) };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const c: *Counting = @ptrCast(@alignCast(ctx));
        const p = testing.allocator.rawAlloc(len, alignment, ret_addr) orelse return null;
        _ = c.allocations.fetchAdd(1, .acq_rel);
        _ = c.bytes.fetchAdd(len, .acq_rel);
        return p;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const c: *Counting = @ptrCast(@alignCast(ctx));
        if (!testing.allocator.rawResize(memory, alignment, new_len, ret_addr)) return false;
        c.moved(memory.len, new_len);
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const c: *Counting = @ptrCast(@alignCast(ctx));
        const p = testing.allocator.rawRemap(memory, alignment, new_len, ret_addr) orelse return null;
        c.moved(memory.len, new_len);
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const c: *Counting = @ptrCast(@alignCast(ctx));
        testing.allocator.rawFree(memory, alignment, ret_addr);
        _ = c.allocations.fetchSub(1, .acq_rel);
        _ = c.bytes.fetchSub(memory.len, .acq_rel);
    }

    fn moved(c: *Counting, old_len: usize, new_len: usize) void {
        if (new_len > old_len) {
            _ = c.bytes.fetchAdd(new_len - old_len, .acq_rel);
        } else {
            _ = c.bytes.fetchSub(old_len - new_len, .acq_rel);
        }
    }
};

/// A span exporter that keeps the name and status text of every span it is given, read at
/// export time, and fails each export when `fail` is set.
const Recorder = struct {
    io: Io,
    arena: std.heap.ArenaAllocator,
    fail: bool = false,
    mutex: Io.Mutex = .init,
    names: std.ArrayList([]const u8) = .empty,
    statuses: std.ArrayList([]const u8) = .empty,

    fn init(io: Io, fail: bool) Recorder {
        return .{ .io = io, .arena = .init(testing.allocator), .fail = fail };
    }

    fn deinit(r: *Recorder) void {
        r.arena.deinit();
    }

    fn spanExporter(r: *Recorder) otel.trace.SpanExporter {
        return .{ .ptr = r, .vtable = &.{ .exportSpansFn = exportSpans, .shutdownFn = shutdown } };
    }

    fn exportSpans(ctx: *anyopaque, spans: []otel.api.trace.Span) anyerror!void {
        const r: *Recorder = @ptrCast(@alignCast(ctx));
        r.mutex.lockUncancelable(r.io);
        defer r.mutex.unlock(r.io);
        const a = r.arena.allocator();
        for (spans) |span| {
            try r.names.append(a, try a.dupe(u8, span.name));
            const status = if (span.status) |st| st.description else "";
            try r.statuses.append(a, try a.dupe(u8, status));
        }
        if (r.fail) return error.TestExportFailed;
    }

    fn shutdown(_: *anyopaque) anyerror!void {}

    fn count(r: *Recorder, name: []const u8, status: []const u8) usize {
        r.mutex.lockUncancelable(r.io);
        defer r.mutex.unlock(r.io);
        var n: usize = 0;
        for (r.names.items, r.statuses.items) |got, st| {
            if (std.mem.eql(u8, got, name) and std.mem.eql(u8, st, status)) n += 1;
        }
        return n;
    }
};

/// A provider whose one processor exports to a `Recorder`, through the tracer's exporter
/// unless `wrap` is false, and the tracer on it, which allocates from `counting`.
/// Initialized in place, since the provider borrows `prng` and the processor `t`.
const Local = struct {
    counting: Counting,
    recorder: Recorder,
    prng: std.Random.DefaultPrng,
    provider: *otel.trace.TracerProvider,
    processor: union(enum) {
        batching: *otel.trace.BatchingProcessor,
        simple: otel.trace.SimpleProcessor,
        quiet: Quiet,
    },
    t: root.Tracer,

    /// Exports each span as it ends, as upstream's simple processor does, but drops a
    /// failed export without logging it, which would fail the test.
    const Quiet = struct {
        exporter: otel.trace.SpanExporter,

        fn asSpanProcessor(q: *Quiet) otel.trace.SpanProcessor {
            return .{ .ptr = q, .vtable = &.{ .onStartFn = onStart, .onEndFn = onEnd, .shutdownFn = noop, .forceFlushFn = noop } };
        }

        fn onStart(_: *anyopaque, _: *otel.api.trace.Span, _: otel.api.context.Context) void {}

        fn onEnd(ctx: *anyopaque, span: otel.api.trace.Span) void {
            const q: *Quiet = @ptrCast(@alignCast(ctx));
            var spans = [_]otel.api.trace.Span{span};
            q.exporter.exportSpans(&spans) catch {};
        }

        fn noop(_: *anyopaque) anyerror!void {}
    };

    const Options = struct {
        processor: enum { batching, simple, quiet } = .batching,
        batching: otel.trace.BatchingProcessor.Config = .{},
        wrap: bool = true,
        fail: bool = false,
    };

    fn start(l: *Local, options: Options) !void {
        const io = testing.io;
        const gpa = testing.allocator;
        l.counting = .{};
        l.recorder = .init(io, options.fail);
        errdefer l.recorder.deinit();
        l.prng = .init(0x10ca1);
        l.provider = try otel.trace.TracerProvider.init(gpa, io, .{ .Random = .init(l.prng.random()) });
        errdefer l.provider.deinit();
        l.t = .init(l.counting.allocator(), io, try l.provider.getTracer(.{ .name = "temporal-test" }));
        const exporter = if (options.wrap) l.t.spanExporter(l.recorder.spanExporter()) else l.recorder.spanExporter();
        switch (options.processor) {
            .batching => {
                const p = try otel.trace.BatchingProcessor.init(gpa, io, exporter, options.batching);
                l.processor = .{ .batching = p };
            },
            .simple => l.processor = .{ .simple = .init(gpa, io, exporter) },
            .quiet => l.processor = .{ .quiet = .{ .exporter = exporter } },
        }
        errdefer l.deinitProcessor();
        try l.provider.addSpanProcessor(switch (l.processor) {
            .batching => |p| p.asSpanProcessor(),
            .simple => |*p| p.asSpanProcessor(),
            .quiet => |*p| p.asSpanProcessor(),
        });
    }

    fn deinitProcessor(l: *Local) void {
        switch (l.processor) {
            .batching => |p| {
                p.asSpanProcessor().shutdown() catch {};
                p.deinit();
            },
            .simple, .quiet => {},
        }
    }

    fn startSpan(l: *Local, arena: std.mem.Allocator, name: []const u8, tags: []const tracing.Field) !tracing.Span {
        return l.t.tracer().startSpan(arena, .{ .operation = .application, .name = name, .tags = tags });
    }

    /// Shuts the provider down, exporting what is left, and frees everything. What the
    /// tracer still holds after its `deinit` fails the test as a leak of `testing.allocator`.
    fn stop(l: *Local) void {
        l.provider.shutdown();
        l.t.deinit();
        l.provider.deinit();
        l.deinitProcessor();
        l.recorder.deinit();
    }
};

test "the tracer releases a span's string copies once the batching processor has exported it" {
    const io = testing.io;
    var receiver: Receiver = undefined;
    try receiver.start(io);
    defer receiver.stop();
    var counting: Counting = .{};
    var e: Export = undefined;
    try e.start(&receiver, .{ .tracer_gpa = counting.allocator() });
    defer e.stop();
    const tracer = e.t.tracer();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const nothing: Counting.Live = .{ .allocations = 0, .bytes = 0 };
    try testing.expectEqual(nothing, counting.live());

    // Every second span has tags, every third fails.
    const n = 6;
    var spans: [n]tracing.Span = undefined;
    for (&spans, 0..) |*span, i| {
        const name = try std.fmt.allocPrint(a, "Order{d}", .{i});
        const id = try std.fmt.allocPrint(a, "order-{d}", .{i});
        const tags: []const tracing.Field = if (i % 2 == 0) &.{.{ .name = "temporalWorkflowID", .value = id }} else &.{};
        span.* = try tracer.startSpan(a, .{ .operation = .run_workflow, .name = name, .tags = tags });
    }
    // The copies are live while the spans are open.
    try testing.expect(counting.live().allocations >= n);
    for (spans, 0..) |span, i| {
        const failure = try std.fmt.allocPrint(a, "Declined{d}", .{i});
        tracer.finishSpan(span, .{ .failure = if (i % 3 == 0) failure else null });
    }

    try e.provider.forceFlush();
    // Exported: every copy has been released, before `Tracer.deinit`.
    try testing.expectEqual(nothing, counting.live());

    // And the receiver got the strings intact.
    for (0..n) |i| {
        const name = try std.fmt.allocPrint(a, "RunWorkflow:Order{d}", .{i});
        const got = receiver.find(name) orelse return error.TestSpanNotReceived;
        if (i % 2 == 0) {
            try testing.expectEqualStrings(try std.fmt.allocPrint(a, "order-{d}", .{i}), attribute(got, "temporalWorkflowID").?);
        } else {
            try testing.expectEqual(@as(?[]const u8, null), attribute(got, "temporalWorkflowID"));
        }
        if (i % 3 == 0) {
            try testing.expectEqual(proto.trace_v1.Status.StatusCode.STATUS_CODE_ERROR, got.status.?.code);
            try testing.expectEqualStrings(try std.fmt.allocPrint(a, "Declined{d}", .{i}), got.status.?.message);
        } else {
            try testing.expect(got.status == null or got.status.?.code != .STATUS_CODE_ERROR);
        }
    }
    try testing.expectEqual(@as(u32, 0), receiver.rejected);
}

test "the tracer releases a span's string copies once an export through the simple processor returns, and once a failed export returns" {
    // The quiet processor exports as the simple one does, without logging the failure.
    for ([_]Local.Options{ .{ .processor = .simple }, .{ .processor = .quiet, .fail = true } }) |options| {
        var l: Local = undefined;
        try l.start(options);
        defer l.stop();
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();

        const charge = try l.startSpan(a, "charge", &.{.{ .name = "step", .value = "1" }});
        const refund = try l.startSpan(a, "", &.{});
        try testing.expect(l.counting.live().allocations > 0);
        l.t.tracer().finishSpan(charge, .{ .failure = "Declined" });
        l.t.tracer().finishSpan(refund, .{});
        // Each span was exported as it ended, its strings intact.
        try testing.expectEqual(@as(usize, 1), l.recorder.count("charge", "Declined"));
        try testing.expectEqual(@as(usize, 1), l.recorder.count("", ""));
        try testing.expectEqual(Counting.Live{ .allocations = 0, .bytes = 0 }, l.counting.live());
    }
}

test "the tracer releases the string copies of a span that is not recording, or that upstream refused to start, at once" {
    var l: Local = undefined;
    try l.start(.{});
    defer l.stop();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    l.provider.sampler = .always_off;
    const dropped = try l.startSpan(a, "dropped", &.{.{ .name = "step", .value = "1" }});
    try testing.expect(dropped.handle != null);
    try testing.expect(l.counting.live().allocations > 0);
    l.t.tracer().finishSpan(dropped, .{ .failure = "Declined" });
    try testing.expectEqual(Counting.Live{ .allocations = 0, .bytes = 0 }, l.counting.live());

    l.provider.shutdown();
    const refused = try l.startSpan(a, "refused", &.{.{ .name = "step", .value = "1" }});
    try testing.expectEqual(@as(?*anyopaque, null), refused.handle);
    try testing.expectEqual(Counting.Live{ .allocations = 0, .bytes = 0 }, l.counting.live());
    try testing.expectEqual(@as(usize, 0), l.recorder.count("dropped", "Declined") + l.recorder.count("refused", ""));
}

test "without the tracer's exporter, the string copies stay until Tracer.deinit" {
    var l: Local = undefined;
    try l.start(.{ .wrap = false });
    defer l.stop();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const span = try l.startSpan(arena.allocator(), "charge", &.{.{ .name = "step", .value = "1" }});
    l.t.tracer().finishSpan(span, .{ .failure = "Declined" });
    try l.provider.forceFlush();
    try testing.expectEqual(@as(usize, 1), l.recorder.count("charge", "Declined"));
    // Exported, but the tracer cannot tell, so it keeps the copies.
    try testing.expect(l.counting.live().allocations > 0);
    // `Tracer.deinit` in `l.stop`, after the provider's shutdown, frees them, or the test
    // fails with a leak.
}

test "the tracer releases the string copies of spans finished on many threads while batches export" {
    var l: Local = undefined;
    // Small batches, exported soon, so threads finish spans while a batch is exporting.
    try l.start(.{ .batching = .{ .max_export_batch_size = 4, .scheduled_delay_millis = 1 } });
    defer l.stop();

    const threads = 4;
    const per_thread = 50;
    const Worker = struct {
        fn run(local: *Local, index: usize) !void {
            var arena: std.heap.ArenaAllocator = .init(testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            for (0..per_thread) |i| {
                const name = try std.fmt.allocPrint(a, "span-{d}-{d}", .{ index, i });
                const span = try local.startSpan(a, name, &.{.{ .name = "index", .value = name }});
                local.t.tracer().finishSpan(span, .{ .failure = if (i % 2 == 0) name else null });
            }
        }
    };
    var handles: [threads]std.Thread = undefined;
    var results: [threads]anyerror!void = @splat({});
    const Run = struct {
        fn run(local: *Local, index: usize, result: *anyerror!void) void {
            result.* = Worker.run(local, index);
        }
    };
    for (&handles, 0..) |*h, i| h.* = try std.Thread.spawn(.{}, Run.run, .{ &l, i, &results[i] });
    for (handles) |h| h.join();
    for (results) |r| try r;

    try l.provider.forceFlush();
    try testing.expectEqual(Counting.Live{ .allocations = 0, .bytes = 0 }, l.counting.live());
    // Each span arrived with its own name and status text, not freed memory.
    var buffer: [32]u8 = undefined;
    for (0..threads) |index| for (0..per_thread) |i| {
        const name = try std.fmt.bufPrint(&buffer, "span-{d}-{d}", .{ index, i });
        try testing.expectEqual(@as(usize, 1), l.recorder.count(name, if (i % 2 == 0) name else ""));
    };
}
