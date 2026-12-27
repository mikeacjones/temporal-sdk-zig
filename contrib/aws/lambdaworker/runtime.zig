//! Pure-Zig AWS Lambda Custom Runtime API client (`2018-06-01`) over `std.http.Client`.
//!
//! Polls `GET /2018-06-01/runtime/invocation/next`, extracts Lambda headers, invokes `Handler`,
//! and posts JSON outcomes to `/response` or `/error` (and initialization failures to `/init/error`).

const std = @import("std");
const options_mod = @import("options.zig");
const runner_mod = @import("runner.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;

const Invocation = options_mod.Invocation;
const InvocationResult = options_mod.InvocationResult;
const RuntimeError = options_mod.RuntimeError;
const Handler = runner_mod.Handler;

const log = std.log.scoped(.temporal_aws_lambdaworker);

/// Maximum invocation payload size accepted from the Lambda Runtime API (6 MiB, matching AWS
/// Lambda's synchronous invocation payload limit).
const max_invocation_payload_bytes: usize = 6 * 1024 * 1024;

/// Experimental: may change or be removed without notice.
/// Configuration for the AWS Lambda Custom Runtime API polling loop (`Handler.runRuntime` /
/// `runRuntime`).
pub const RuntimeOptions = struct {
    runtime_api: ?[]const u8 = null,
    max_invocations: ?usize = null,
    env: ?*const std.process.Environ.Map = null,
};

/// Experimental: may change or be removed without notice.
/// Resolves and validates the Lambda Runtime API base URL (`http://<host[:port]>`).
pub fn resolveBaseUrl(arena: Allocator, runtime_options: RuntimeOptions) error{ OutOfMemory, MissingRuntimeApi, InvalidRuntimeApi }![]const u8 {
    const raw = runtime_options.runtime_api orelse
        options_mod.lookupEnv(runtime_options.env, null, false, options_mod.runtime_api_env_var) orelse {
        log.warn("aws.lambdaworker: {s} is not set and RuntimeOptions.runtime_api is null", .{options_mod.runtime_api_env_var});
        return error.MissingRuntimeApi;
    };
    if (raw.len == 0) {
        log.warn("aws.lambdaworker: {s} is empty", .{options_mod.runtime_api_env_var});
        return error.MissingRuntimeApi;
    }
    if (std.mem.findAny(u8, raw, " \t\r\n?#") != null) {
        log.warn("aws.lambdaworker: invalid Lambda Runtime API endpoint \"{f}\"", .{std.zig.fmtString(raw)});
        return error.InvalidRuntimeApi;
    }

    const candidate: []const u8 = if (std.mem.find(u8, raw, "://") != null) blk: {
        if (!std.mem.startsWith(u8, raw, "http://")) {
            log.warn("aws.lambdaworker: Lambda Runtime API endpoint \"{f}\" must use http:// or host:port", .{std.zig.fmtString(raw)});
            return error.InvalidRuntimeApi;
        }
        break :blk try arena.dupe(u8, raw);
    } else blk: {
        if (std.mem.findScalar(u8, raw, '/') != null) {
            log.warn("aws.lambdaworker: Lambda Runtime API host:port \"{f}\" must not contain a path", .{std.zig.fmtString(raw)});
            return error.InvalidRuntimeApi;
        }
        break :blk try std.fmt.allocPrint(arena, "http://{s}", .{raw});
    };

    const trimmed = if (std.mem.endsWith(u8, candidate, "/")) candidate[0 .. candidate.len - 1] else candidate;
    const uri = std.Uri.parse(trimmed) catch {
        log.warn("aws.lambdaworker: Lambda Runtime API endpoint \"{f}\" is not a valid URL", .{std.zig.fmtString(raw)});
        return error.InvalidRuntimeApi;
    };
    if (!std.mem.eql(u8, uri.scheme, "http")) return error.InvalidRuntimeApi;
    if (uri.user != null or uri.password != null or uri.query != null or uri.fragment != null) {
        log.warn("aws.lambdaworker: Lambda Runtime API endpoint \"{f}\" must not contain credentials, query, or fragment", .{std.zig.fmtString(raw)});
        return error.InvalidRuntimeApi;
    }
    const path = switch (uri.path) {
        .raw, .percent_encoded => |p| p,
    };
    if (path.len != 0 and !std.mem.eql(u8, path, "/")) {
        log.warn("aws.lambdaworker: Lambda Runtime API endpoint \"{f}\" must not contain a path", .{std.zig.fmtString(raw)});
        return error.InvalidRuntimeApi;
    }
    var host_buf: [Io.net.HostName.max_len]u8 = undefined;
    _ = Io.net.HostName.fromUri(uri, &host_buf) catch {
        log.warn("aws.lambdaworker: Lambda Runtime API endpoint \"{f}\" has an invalid host", .{std.zig.fmtString(raw)});
        return error.InvalidRuntimeApi;
    };
    return trimmed;
}

/// Experimental: may change or be removed without notice.
/// Runs the Lambda Runtime API loop using `runtime_options`.
pub fn runLoop(h: *Handler, runtime_options: RuntimeOptions) RuntimeError!void {
    var api_arena: std.heap.ArenaAllocator = .init(h.gpa);
    defer api_arena.deinit();
    const base_url = try resolveBaseUrl(api_arena.allocator(), runtime_options);
    return runLoopWithBaseUrl(h, base_url, runtime_options.max_invocations);
}

/// Experimental: may change or be removed without notice.
/// Runs the Lambda Runtime API loop against a pre-validated `base_url`.
pub fn runLoopWithBaseUrl(h: *Handler, base_url: []const u8, max_invocations: ?usize) RuntimeError!void {
    if (max_invocations) |max_n| {
        if (max_n == 0) return;
    }

    var client: http.Client = .{ .allocator = h.gpa, .io = h.io };
    defer client.deinit();

    var url_arena: std.heap.ArenaAllocator = .init(h.gpa);
    defer url_arena.deinit();
    const next_url = try std.fmt.allocPrint(url_arena.allocator(), "{s}/2018-06-01/runtime/invocation/next", .{base_url});
    const next_uri = std.Uri.parse(next_url) catch return error.InvalidRuntimeApi;

    var completed: usize = 0;
    while (max_invocations == null or completed < max_invocations.?) : (completed += 1) {
        var inv_arena: std.heap.ArenaAllocator = .init(h.gpa);
        defer inv_arena.deinit();
        const a = inv_arena.allocator();

        const invocation = try fetchNextInvocation(&client, a, next_uri);
        if (h.invoke(invocation)) |result| {
            try postInvocationResponse(&client, a, base_url, invocation.request_id, result);
        } else |invoke_err| {
            try postInvocationError(&client, a, base_url, invocation.request_id, invoke_err);
        }
    }
}

/// Experimental: may change or be removed without notice.
/// Best-effort report of a handler initialization failure to `/2018-06-01/runtime/init/error`.
pub fn postInitErrorBestEffort(gpa: Allocator, io: Io, base_url: []const u8, init_err: anyerror) void {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var client: http.Client = .{ .allocator = gpa, .io = io };
    defer client.deinit();

    const url = std.fmt.allocPrint(a, "{s}/2018-06-01/runtime/init/error", .{base_url}) catch return;
    const uri = std.Uri.parse(url) catch return;
    const err_type = std.fmt.allocPrint(a, "TemporalWorker.{s}", .{@errorName(init_err)}) catch return;
    const body = formatErrorJson(a, err_type, @errorName(init_err)) catch return;
    postJson(&client, uri, body, &.{.{ .name = "Lambda-Runtime-Function-Error-Type", .value = err_type }}) catch |post_err| {
        log.warn("aws.lambdaworker: failed to post /init/error ({t})", .{post_err});
    };
}

fn fetchNextInvocation(client: *http.Client, arena: Allocator, next_uri: std.Uri) RuntimeError!Invocation {
    // Do not pool the `/next` connection across the invocation: a Lambda invocation can run
    // longer than the Runtime API server's keep-alive idle timeout, leaving a half-closed
    // socket in the pool that would fail the subsequent `/response` or `/error` POST.
    var request = client.request(.GET, next_uri, .{
        .keep_alive = false,
        .redirect_behavior = .unhandled,
        .headers = .{
            .accept_encoding = .omit,
        },
    }) catch |err| {
        log.warn("aws.lambdaworker: GET /runtime/invocation/next failed: {t}", .{err});
        return if (err == error.OutOfMemory) error.OutOfMemory else error.RuntimeRequestFailed;
    };
    defer request.deinit();

    request.sendBodiless() catch |err| {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: sending GET /runtime/invocation/next failed: {t}", .{err});
        return error.RuntimeRequestFailed;
    };

    var response = request.receiveHead(&.{}) catch |err| {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: receiving /runtime/invocation/next response head failed: {t}", .{err});
        return error.RuntimeRequestFailed;
    };

    if (response.head.status != .ok) {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: /runtime/invocation/next returned HTTP {d}", .{@backingInt(response.head.status)});
        return error.RuntimeRequestFailed;
    }

    var request_id: []const u8 = "";
    var invoked_function_arn: []const u8 = "";
    var deadline_ms: ?i64 = null;

    // Extract and copy headers BEFORE calling `response.reader(...)`, which invalidates head strings.
    var header_it = response.head.iterateHeaders();
    while (header_it.next()) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, "Lambda-Runtime-Aws-Request-Id")) {
            request_id = try arena.dupe(u8, std.mem.trim(u8, h.value, " \t"));
        } else if (std.ascii.eqlIgnoreCase(h.name, "Lambda-Runtime-Deadline-Ms")) {
            const trimmed = std.mem.trim(u8, h.value, " \t");
            deadline_ms = std.fmt.parseInt(i64, trimmed, 10) catch {
                if (request.connection) |c| c.closing = true;
                log.warn("aws.lambdaworker: invalid Lambda-Runtime-Deadline-Ms header \"{f}\"", .{std.zig.fmtString(h.value)});
                return error.RuntimeResponseFailed;
            };
        } else if (std.ascii.eqlIgnoreCase(h.name, "Lambda-Runtime-Invoked-Function-Arn")) {
            invoked_function_arn = try arena.dupe(u8, std.mem.trim(u8, h.value, " \t"));
        }
    }

    if (request_id.len == 0 or !isValidRequestId(request_id)) {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: missing or invalid Lambda-Runtime-Aws-Request-Id header", .{});
        return error.RuntimeResponseFailed;
    }

    var transfer_buf: [4096]u8 = undefined;
    const reader = response.reader(&transfer_buf);
    const payload = reader.allocRemaining(arena, .limited(max_invocation_payload_bytes)) catch |err| {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: reading /runtime/invocation/next payload failed: {t}", .{err});
        return if (err == error.OutOfMemory) error.OutOfMemory else error.RuntimeRequestFailed;
    };

    return .{
        .request_id = request_id,
        .invoked_function_arn = invoked_function_arn,
        .deadline_ms = deadline_ms,
        .remaining = null,
        .payload = payload,
    };
}

fn postInvocationResponse(
    client: *http.Client,
    arena: Allocator,
    base_url: []const u8,
    request_id: []const u8,
    result: InvocationResult,
) RuntimeError!void {
    const url = try std.fmt.allocPrint(arena, "{s}/2018-06-01/runtime/invocation/{s}/response", .{ base_url, request_id });
    const uri = std.Uri.parse(url) catch return error.RuntimeResponseFailed;

    var out: Io.Writer.Allocating = .init(arena);
    var json: std.json.Stringify = .{ .writer = &out.writer };
    json.write(.{
        .stop_reason = @tagName(result.stop_reason),
        .tasks_executed = result.tasks_executed,
    }) catch return error.OutOfMemory;

    try postJson(client, uri, out.written(), &.{});
}

fn postInvocationError(
    client: *http.Client,
    arena: Allocator,
    base_url: []const u8,
    request_id: []const u8,
    invoke_err: anyerror,
) RuntimeError!void {
    const url = try std.fmt.allocPrint(arena, "{s}/2018-06-01/runtime/invocation/{s}/error", .{ base_url, request_id });
    const uri = std.Uri.parse(url) catch return error.RuntimeResponseFailed;

    const err_type = try std.fmt.allocPrint(arena, "TemporalWorker.{s}", .{@errorName(invoke_err)});
    const body = try formatErrorJson(arena, err_type, @errorName(invoke_err));

    try postJson(client, uri, body, &.{.{ .name = "Lambda-Runtime-Function-Error-Type", .value = err_type }});
}

fn formatErrorJson(arena: Allocator, err_type: []const u8, message: []const u8) error{OutOfMemory}![]const u8 {
    var out: Io.Writer.Allocating = .init(arena);
    var json: std.json.Stringify = .{ .writer = &out.writer };
    json.write(.{
        .errorMessage = message,
        .errorType = err_type,
    }) catch return error.OutOfMemory;
    return out.written();
}

fn postJson(
    client: *http.Client,
    uri: std.Uri,
    body: []const u8,
    extra_headers: []const http.Header,
) error{ OutOfMemory, RuntimeResponseFailed }!void {
    // Use a fresh non-pooled connection so neither this POST nor the next `/next` poll can hit
    // a stale keep-alive socket closed by the server while idle.
    var request = client.request(.POST, uri, .{
        .keep_alive = false,
        .redirect_behavior = .unhandled,
        .headers = .{
            .content_type = .{ .override = "application/json" },
            .accept_encoding = .omit,
        },
        .extra_headers = extra_headers,
    }) catch |err| {
        log.warn("aws.lambdaworker: POST {f} failed: {t}", .{ uri.fmt(.{ .path = true }), err });
        return if (err == error.OutOfMemory) error.OutOfMemory else error.RuntimeResponseFailed;
    };
    defer request.deinit();

    request.transfer_encoding = .{ .content_length = body.len };
    var body_writer = request.sendBodyUnflushed(&.{}) catch |err| {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: sending POST head failed: {t}", .{err});
        return error.RuntimeResponseFailed;
    };
    body_writer.writer.writeAll(body) catch |err| {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: writing POST body failed: {t}", .{err});
        return error.RuntimeResponseFailed;
    };
    body_writer.end() catch |err| {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: finishing POST body failed: {t}", .{err});
        return error.RuntimeResponseFailed;
    };
    if (request.connection) |c| {
        c.flush() catch |err| {
            c.closing = true;
            log.warn("aws.lambdaworker: flushing POST body failed: {t}", .{err});
            return error.RuntimeResponseFailed;
        };
    }

    var response = request.receiveHead(&.{}) catch |err| {
        if (request.connection) |c| c.closing = true;
        log.warn("aws.lambdaworker: receiving POST response head failed: {t}", .{err});
        return error.RuntimeResponseFailed;
    };

    const status_code = @backingInt(response.head.status);
    var transfer_buf: [1024]u8 = undefined;
    const reader = response.reader(&transfer_buf);
    _ = reader.discardRemaining() catch {
        if (request.connection) |c| c.closing = true;
    };

    if (status_code < 200 or status_code >= 300) {
        log.warn("aws.lambdaworker: Lambda Runtime API POST returned HTTP {d}", .{status_code});
        return error.RuntimeResponseFailed;
    }
}

fn isValidRequestId(id: []const u8) bool {
    if (id.len == 0) return false;
    for (id) |c| {
        if (c <= 0x20 or c >= 0x7f or c == '/' or c == '?' or c == '#' or c == '\\') return false;
    }
    return true;
}
