//! OpenTelemetry tracing for the Temporal SDK: a `temporal.tracing.Tracer` on an
//! OpenTelemetry tracer from open-telemetry/opentelemetry-zig, whose spans the caller's
//! provider exports (over OTLP HTTP/protobuf with upstream's `trace.OTLPExporter`).
//!
//!     var otel_tracer: temporal_opentelemetry.Tracer = .init(gpa, io, try provider.getTracer(.{ .name = "orders" }));
//!     defer otel_tracer.deinit(); // after provider.shutdown()
//!     const processor = try otel.trace.BatchingProcessor.init(gpa, io, otel_tracer.spanExporter(exporter.asSpanExporter()), .{});
//!     try provider.addSpanProcessor(processor.asSpanProcessor());
//!     var tracing: temporal.tracing.Interceptor = .init(otel_tracer.tracer());
//!
//! Span contexts travel as W3C trace context: the fields `traceparent` and, when not empty,
//! `tracestate`.
//!
//! Upstream borrows a span's name, attribute keys and values and status description until
//! the span has been exported, which happens after it ends, so this tracer keeps copies of
//! them. The exporter from `Tracer.spanExporter` releases a span's copies once the exporter
//! it wraps has returned from exporting the span, whether or not that succeeded. The copies
//! of a span that is not recording go when it finishes. Those of a span upstream drops
//! without exporting it (its batching processor's queue is full, or the provider is shut
//! down), and all of them when no processor exports through `Tracer.spanExporter`, stay
//! until `Tracer.deinit`.

const std = @import("std");
const temporal = @import("temporal");
const otel = @import("opentelemetry-sdk");
const Allocator = std.mem.Allocator;
const tracing = temporal.tracing;
const trace = otel.api.trace;

const log = std.log.scoped(.temporal_opentelemetry);

/// A `temporal.tracing.Tracer` on an OpenTelemetry tracer. Thread-safe.
pub const Tracer = struct {
    gpa: Allocator,
    io: std.Io,
    otel_tracer: *trace.Tracer,
    /// Held around upstream's `startSpan`, which draws span IDs outside any lock of its own.
    start_mutex: std.Io.Mutex = .init,
    /// Guards `pending`.
    pending_mutex: std.Io.Mutex = .init,
    /// The copies of the spans upstream may still read, by the address of their name
    /// (`Copies.bytes`), which is the `name` of every copy of the span upstream makes.
    pending: std.AutoHashMapUnmanaged(usize, *Copies) = .empty,
    /// The exporter `spanExporter` wraps; null until it is called.
    inner_exporter: ?otel.trace.SpanExporter = null,

    /// `gpa` holds each span, and the copies of its strings, and must be thread-safe.
    /// `tracer` comes from the caller's `otel.trace.TracerProvider.getTracer` and is
    /// borrowed, as is `io`. Release with `deinit` after the provider has been shut down.
    pub fn init(gpa: Allocator, io: std.Io, tracer_: *trace.Tracer) Tracer {
        return .{ .gpa = gpa, .io = io, .otel_tracer = tracer_ };
    }

    /// Frees the strings of the spans not yet released. Call it after the provider's
    /// `shutdown` (so every span has been exported) and after the Temporal client and
    /// workers are closed.
    pub fn deinit(t: *Tracer) void {
        var it = t.pending.valueIterator();
        while (it.next()) |copies| copies.*.destroy(t.gpa);
        t.pending.deinit(t.gpa);
        t.* = undefined;
    }

    /// The interface to give `temporal.tracing.Interceptor.init`. `t` must not move.
    pub fn tracer(t: *Tracer) tracing.Tracer {
        return tracing.Tracer.from(Tracer, t);
    }

    /// An exporter that passes each batch to `inner` and then releases the copies of the
    /// batch's spans, which upstream no longer reads once `inner` has returned. Give it to
    /// the processor of the provider `init`'s tracer comes from, in place of `inner`: the
    /// batching processor, or the simple one. Spans of other tracers pass through untouched.
    /// Call it once, before that processor is created; `inner` is borrowed, and its
    /// `shutdown` is the returned exporter's. Every processor that exports this tracer's
    /// spans must export them through this exporter: a span exported elsewhere as well
    /// could have its copies released while another exporter still reads them.
    pub fn spanExporter(t: *Tracer, inner: otel.trace.SpanExporter) otel.trace.SpanExporter {
        t.inner_exporter = inner;
        return .{ .ptr = t, .vtable = &.{ .exportSpansFn = exportSpans, .shutdownFn = shutdownExporter } };
    }

    fn exportSpans(ctx: *anyopaque, spans: []trace.Span) anyerror!void {
        const t: *Tracer = @ptrCast(@alignCast(ctx));
        // Once the inner exporter returns, its error included, upstream frees its copy of
        // each span in the batch and reads none of the strings again.
        defer {
            t.pending_mutex.lockUncancelable(t.io);
            defer t.pending_mutex.unlock(t.io);
            for (spans) |span| t.releaseLocked(@intFromPtr(span.name.ptr));
        }
        return t.inner_exporter.?.exportSpans(spans);
    }

    fn shutdownExporter(ctx: *anyopaque) anyerror!void {
        const t: *Tracer = @ptrCast(@alignCast(ctx));
        return t.inner_exporter.?.shutdown();
    }

    /// Frees the copies whose name is at `key`, if they are pending. Spans that are not
    /// this tracer's have no entry. Holds `pending_mutex`.
    fn releaseLocked(t: *Tracer, key: usize) void {
        const entry = t.pending.fetchRemove(key) orelse return;
        entry.value.destroy(t.gpa);
        // An idle tracer holds no memory.
        if (t.pending.count() == 0) t.pending.clearAndFree(t.gpa);
    }

    fn release(t: *Tracer, copies: *Copies) void {
        t.pending_mutex.lockUncancelable(t.io);
        defer t.pending_mutex.unlock(t.io);
        t.releaseLocked(copies.key());
    }

    pub fn startSpan(t: *Tracer, arena: Allocator, options: tracing.StartSpanOptions) error{OutOfMemory}!tracing.Span {
        // One block holds the span's name and its tags' names and values.
        const name = try options.spanName(arena);
        var size = name.len;
        for (options.tags) |tag| size += tag.name.len + tag.value.len;
        const copies = try Copies.create(t.gpa, size);
        {
            t.pending_mutex.lockUncancelable(t.io);
            defer t.pending_mutex.unlock(t.io);
            t.pending.putNoClobber(t.gpa, copies.key(), copies) catch |err| {
                copies.destroy(t.gpa);
                return err;
            };
        }
        // Until upstream has the span, nothing borrows the copies.
        var started = false;
        defer if (!started) t.release(copies);

        var rest = copies.bytes();
        const owned_name = take(&rest, name);
        const attributes = try arena.alloc(otel.Attribute, options.tags.len);
        for (attributes, options.tags) |*attribute, tag| {
            const key = take(&rest, tag.name);
            attribute.* = .{ .key = key, .value = .{ .string = take(&rest, tag.value) } };
        }

        var start: trace.Tracer.StartOptions = .{
            .kind = switch (options.operation.kind()) {
                .client => .Client,
                .server => .Server,
                .internal => .Internal,
            },
            .attributes = attributes,
            .start_timestamp = if (options.start_time) |ts| std.math.cast(u64, ts.nanoseconds) else null,
        };
        const remote = if (options.parent) |p| try spanContext(arena, p) else null;
        var parent_context: ?otel.api.context.Context = null;
        if (remote) |r| {
            parent_context = try trace.insertSpanContext(t.gpa, r);
            start.parent_context = parent_context;
        } else {
            start.root = true;
        }
        defer if (parent_context) |*c| {
            trace.freeSerializedSpanContext(t.gpa, c.*);
            c.deinit();
        };

        const handle = try t.gpa.create(Handle);
        handle.copies = copies;
        handle.span = blk: {
            t.start_mutex.lockUncancelable(t.io);
            defer t.start_mutex.unlock(t.io);
            break :blk t.otel_tracer.startSpan(t.gpa, owned_name, start) catch |err| {
                t.gpa.destroy(handle);
                switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    else => {
                        log.warn("starting the OpenTelemetry span {s} failed: {t}; the call goes on untraced", .{ owned_name, err });
                        return .{};
                    },
                }
            };
        };
        // From here on, `finishSpan` releases the copies or leaves them to the exporter.
        started = true;
        const context = fromSpanContext(arena, handle.span.span_context) catch |err| {
            t.finishSpan(.{ .handle = handle }, .{});
            return err;
        };
        return .{ .handle = handle, .context = context };
    }

    pub fn finishSpan(t: *Tracer, s: tracing.Span, options: tracing.FinishSpanOptions) void {
        const handle: *Handle = @ptrCast(@alignCast(s.handle orelse return));
        defer t.gpa.destroy(handle);
        const span = &handle.span;
        const copies = handle.copies;
        // Upstream hands only a recording span to its processors, so a span that is not
        // recording is never exported and nothing borrows its copies once it has ended.
        const exported = span.isRecording();
        if (exported) if (options.failure) |failure| {
            // `end` may export the span and release `copies` before it returns.
            const description: []const u8 = if (t.gpa.dupe(u8, failure)) |copy| blk: {
                copies.failure = copy;
                break :blk copy;
            } else |_| "out of memory recording the failure";
            span.setStatus(trace.Status.error_with_description(description));
        };
        span.end(null);
        span.deinit();
        if (!exported) t.release(copies);
    }

    /// The span behind a `tracing.Span`'s handle.
    const Handle = struct {
        span: trace.Span,
        copies: *Copies,
    };
};

/// The strings upstream borrows from one span: its name and its tags' names and values,
/// stored after this header in the same allocation, and its failure text. The header makes
/// the address of the name unique among pending spans even when the name is empty.
const Copies = struct {
    len: usize,
    failure: []u8 = &.{},

    fn create(gpa: Allocator, len: usize) error{OutOfMemory}!*Copies {
        const all = try gpa.alignedAlloc(u8, .of(Copies), @sizeOf(Copies) + len);
        const c: *Copies = @ptrCast(all.ptr);
        c.* = .{ .len = len };
        return c;
    }

    fn block(c: *Copies) []align(@alignOf(Copies)) u8 {
        const start: [*]align(@alignOf(Copies)) u8 = @ptrCast(c);
        return start[0 .. @sizeOf(Copies) + c.len];
    }

    /// The name, then the tags' names and values.
    fn bytes(c: *Copies) []u8 {
        return c.block()[@sizeOf(Copies)..];
    }

    /// The address of the name.
    fn key(c: *Copies) usize {
        return @intFromPtr(c.bytes().ptr);
    }

    fn destroy(c: *Copies, gpa: Allocator) void {
        gpa.free(c.failure);
        gpa.free(c.block());
    }
};

/// The first `text.len` bytes of `rest`, filled with `text`; `rest` moves past them.
fn take(rest: *[]u8, text: []const u8) []const u8 {
    const out = rest.*[0..text.len];
    @memcpy(out, text);
    rest.* = rest.*[text.len..];
    return out;
}

const fields_getter: otel.api.propagation.TextMapGetter(tracing.SpanContext) = .{
    .getFn = struct {
        fn get(c: *const tracing.SpanContext, name: []const u8) ?[]const u8 {
            return c.get(name);
        }
    }.get,
    .keysFn = struct {
        fn keys(_: *const tracing.SpanContext) []const []const u8 {
            return &.{};
        }
    }.keys,
};

/// The OpenTelemetry span context in `context`, marked remote, or null when it has no
/// valid `traceparent`. For code that parents its own OpenTelemetry spans under the
/// current Temporal span. Trace state memory comes from `arena`.
pub fn spanContext(arena: Allocator, context: tracing.SpanContext) error{OutOfMemory}!?trace.SpanContext {
    return trace.propagator.extract(arena, &context, fields_getter) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
    };
}

const Fields = struct {
    arena: Allocator,
    list: std.ArrayList(tracing.Field) = .empty,
};

const fields_setter: otel.api.propagation.TextMapSetter(Fields) = .{
    .setFn = struct {
        fn set(f: *Fields, name: []const u8, value: []const u8) anyerror!void {
            try f.list.append(f.arena, .{ .name = name, .value = value });
        }
    }.set,
};

/// The fields for `span_context`, allocated from `arena`; empty when it is not valid. For
/// code that puts its own span into a `propagation.Values` under `temporal.tracing.span_key`.
pub fn fromSpanContext(arena: Allocator, span_context: trace.SpanContext) error{OutOfMemory}!tracing.SpanContext {
    var fields: Fields = .{ .arena = arena };
    trace.propagator.inject(arena, span_context, &fields, fields_setter) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => unreachable, // The setter fails only for lack of memory.
    };
    return .{ .fields = fields.list.items };
}

test {
    _ = @import("root_test.zig");
}
