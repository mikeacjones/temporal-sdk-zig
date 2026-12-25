//! An HTTP handler that runs payload codecs for others: the Temporal Web UI and CLI call a
//! codec server to show payloads that only the application's codecs can decode. Re-exported
//! by `converter`.

const std = @import("std");
const proto = @import("../proto.zig");
const codec = @import("codec.zig");
const storage = @import("storage.zig");
const protojson = @import("../protojson.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const http = std.http;
const Payloads = proto.temporal.api.common.v1.Payloads;

const log = std.log.scoped(.temporal);

pub const CodecHandlerOptions = struct {
    /// The origin allowed to call the handler from a browser, such as the Web UI's
    /// "http://localhost:8233", sent as Access-Control-Allow-Origin with credentials allowed;
    /// "*" allows any origin. Empty sends no CORS headers, for callers that aren't browsers.
    allowed_origin: []const u8 = "",
    /// Larger request bodies are refused with 413.
    max_body_len: usize = 64 * 1024 * 1024,
    /// Experimental: the application's external payload storage
    /// (`client.Options.external_storage`). With it, `/encode` stores what the client would
    /// store after the codecs, and `/decode` retrieves references before the codecs, unless
    /// the query string holds `preserveStorageRefs=true`. Its drivers are borrowed.
    external_storage: ?storage.ExternalStorage = null,
};

pub const HandleError = error{ OutOfMemory, Canceled, ReadFailed, WriteFailed, HttpExpectationFailed };

/// Serves `POST <prefix>/encode` and `POST <prefix>/decode`: the body is ProtoJSON of a
/// `temporal.api.common.v1.Payloads` (`{"payloads":[...]}`), and the response is the same
/// list encoded or decoded with `codecs`, as `client.Options.codecs` would. Preflight
/// `OPTIONS` requests get the CORS headers. The `X-Namespace` header the Web UI sends is
/// ignored: the same codecs serve every namespace.
///
/// With `CodecHandlerOptions.external_storage`, encoding stores the payloads at or above its
/// threshold after the codecs and decoding retrieves references before them. A decode whose
/// query string holds `preserveStorageRefs=true` (the value in any case) leaves every
/// reference payload as it is and decodes only the others, with or without storage, and
/// calls no driver: for tooling that shows where a payload is stored.
///
/// Answers 400 for a body that isn't a payload list or that the codecs or storage reject,
/// 404 for other paths, and 405 for other methods. Borrows `codecs`; safe to use from several threads at
/// once, as the codecs are.
pub const CodecHandler = struct {
    codecs: []const converter.PayloadCodec,
    options: CodecHandlerOptions,

    /// Answers one request received from a `std.http.Server`. Request and response memory
    /// comes from `arena`. Errors are failures to read the request or write the response;
    /// bad requests get an error response instead.
    pub fn handle(h: CodecHandler, arena: Allocator, io: Io, request: *http.Server.Request) HandleError!void {
        var headers_buf: [5]http.Header = undefined;
        var headers: std.ArrayList(http.Header) = .initBuffer(&headers_buf);
        if (h.options.allowed_origin.len > 0) headers.appendSliceAssumeCapacity(&.{
            .{ .name = "access-control-allow-origin", .value = h.options.allowed_origin },
            .{ .name = "access-control-allow-credentials", .value = "true" },
            .{ .name = "access-control-allow-methods", .value = "POST, OPTIONS" },
            .{ .name = "access-control-allow-headers", .value = "content-type, x-namespace, authorization" },
        });

        if (request.head.method == .OPTIONS) return request.respond("", .{ .status = .ok, .extra_headers = headers.items });
        const target = request.head.target;
        const path = target[0 .. std.mem.findScalar(u8, target, '?') orelse target.len];
        const encode = std.mem.endsWith(u8, path, "/encode");
        if (!encode and !std.mem.endsWith(u8, path, "/decode"))
            return respondText(request, .not_found, "not found: the codec server serves POST .../encode and POST .../decode", headers.items);
        if (request.head.method != .POST)
            return respondText(request, .method_not_allowed, "method not allowed: send payloads with POST", headers.items);

        var transfer: [4096]u8 = undefined;
        const body_reader = try request.readerExpectContinue(&transfer);
        const body = body_reader.allocRemaining(arena, .limited(h.options.max_body_len)) catch |err| switch (err) {
            error.StreamTooLong => return respondText(request, .payload_too_large, "the request body is larger than the codec server's max_body_len", headers.items),
            error.OutOfMemory => return error.OutOfMemory,
            error.ReadFailed => return error.ReadFailed,
        };
        const payloads = (protojson.decode(Payloads, arena, body) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidProtoJson => return respondText(request, .bad_request, "the body is not ProtoJSON of a payload list ({\"payloads\":[...]})", headers.items),
        }).payloads.items;

        const references: storage.StorageReferences = if (preservesReferences(target)) .preserve else .resolve;
        const external = if (h.options.external_storage) |*es| es else null;
        // Without storage, a list with no reference is coded exactly as by the codecs alone;
        // a reference then is reported, as no driver can resolve it.
        const codecs_only = external == null and (encode or (references == .resolve and !anyReference(payloads)));
        const result = (if (codecs_only)
            (if (encode) codec.encodePayloads(h.codecs, arena, io, payloads) else codec.decodePayloads(h.codecs, arena, io, payloads))
        else if (encode)
            storage.encodeStoredPayloads(h.codecs, external, arena, io, &.{}, payloads)
        else
            storage.decodeStoredPayloads(h.codecs, external, references, arena, io, &.{}, payloads)) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled => |e| return e,
            error.CodecFailed => return respondText(request, .bad_request, if (encode) "encoding the payloads failed" else "decoding the payloads failed", headers.items),
            error.StorageFailed => return respondText(request, .bad_request, if (encode) "storing the payloads failed" else "retrieving the payloads failed", headers.items),
        };
        const json = if (result.len == 0)
            "{\"payloads\":[]}"
        else
            try protojson.encode(arena, Payloads{ .payloads = .fromOwnedSlice(result) });
        headers.appendAssumeCapacity(.{ .name = "content-type", .value = "application/json" });
        return request.respond(json, .{ .status = .ok, .extra_headers = headers.items });
    }

    fn anyReference(payloads: []const converter.Payload) bool {
        for (payloads) |p| if (storage.isAnyStorageReference(p)) return true;
        return false;
    }

    /// Whether the query string of `target` holds `preserveStorageRefs=true`.
    fn preservesReferences(target: []const u8) bool {
        const start = std.mem.findScalar(u8, target, '?') orelse return false;
        var params = std.mem.splitScalar(u8, target[start + 1 ..], '&');
        while (params.next()) |param| {
            const eq = std.mem.findScalar(u8, param, '=') orelse continue;
            if (std.mem.eql(u8, param[0..eq], "preserveStorageRefs") and std.ascii.eqlIgnoreCase(param[eq + 1 ..], "true")) return true;
        }
        return false;
    }

    fn respondText(request: *http.Server.Request, status: http.Status, text: []const u8, cors: []const http.Header) HandleError!void {
        if (status != .not_found) log.warn("codec server: {d} {s}", .{ @backingInt(status), text });
        var headers_buf: [5]http.Header = undefined;
        var headers: std.ArrayList(http.Header) = .initBuffer(&headers_buf);
        headers.appendSliceAssumeCapacity(cors);
        headers.appendAssumeCapacity(.{ .name = "content-type", .value = "text/plain" });
        return request.respond(text, .{ .status = status, .extra_headers = headers.items });
    }
};

/// A handler that serves `codecs` (borrowed) over HTTP; see `CodecHandler`.
pub fn codecHandler(codecs: []const converter.PayloadCodec, options: CodecHandlerOptions) CodecHandler {
    return .{ .codecs = codecs, .options = options };
}

// ---------------------------------------------------------------- tests

const testing = std.testing;
const converter = @import("../converter.zig");

/// Sends the raw HTTP `request` through `h` and returns the raw response.
fn exchange(h: CodecHandler, arena: Allocator, request: []const u8) ![]const u8 {
    var in: Io.Reader = .fixed(try arena.dupe(u8, request));
    var out: Io.Writer.Allocating = .init(arena);
    var server: http.Server = .init(&in, &out.writer);
    var req = try server.receiveHead();
    try h.handle(arena, testing.io, &req);
    return out.written();
}

fn post(arena: Allocator, path: []const u8, body: []const u8) ![]const u8 {
    return arena.print("POST {s} HTTP/1.1\r\nhost: localhost\r\ncontent-type: application/json\r\nx-namespace: default\r\ncontent-length: {d}\r\n\r\n{s}", .{ path, body.len, body });
}

fn bodyOf(response: []const u8) []const u8 {
    const end = std.mem.find(u8, response, "\r\n\r\n") orelse return "";
    return response[end + 4 ..];
}

test "the codec handler encodes and decodes payload lists over HTTP" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const zlib: codec.ZlibCodec = .{ .always_encode = true };
    const h = codecHandler(&.{zlib.codec()}, .{ .allowed_origin = "http://localhost:8233" });

    var original: Payloads = .{};
    try original.payloads.appendSlice(a, (try converter.toPayloads(a, .{ @as([]const u8, "hello"), @as(i64, 42) })).items);
    const request_json = try protojson.encode(a, original);

    const encoded = try exchange(h, a, try post(a, "/codec/encode", request_json));
    try testing.expect(std.mem.startsWith(u8, encoded, "HTTP/1.1 200 OK\r\n"));
    try testing.expect(std.mem.find(u8, encoded, "access-control-allow-origin: http://localhost:8233\r\n") != null);
    try testing.expect(std.mem.find(u8, encoded, "content-type: application/json\r\n") != null);
    const encoded_list = (try protojson.decode(Payloads, a, bodyOf(encoded))).payloads.items;
    try testing.expectEqual(@as(usize, 2), encoded_list.len);
    try testing.expectEqualStrings("binary/zlib", converter.encodingOf(encoded_list[0]).?);

    const decoded = try exchange(h, a, try post(a, "/codec/decode?ignored=1", bodyOf(encoded)));
    try testing.expect(std.mem.startsWith(u8, decoded, "HTTP/1.1 200 OK\r\n"));
    const decoded_list = (try protojson.decode(Payloads, a, bodyOf(decoded))).payloads.items;
    const values = try converter.fromPayloads(struct { []const u8, i64 }, a, decoded_list);
    try testing.expectEqualStrings("hello", values[0]);
    try testing.expectEqual(@as(i64, 42), values[1]);

    try testing.expectEqualStrings("{\"payloads\":[]}", bodyOf(try exchange(h, a, try post(a, "/decode", "{}"))));
}

test "the codec handler answers preflight, unknown paths, and bad bodies" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const zlib: codec.ZlibCodec = .{};
    const h = codecHandler(&.{zlib.codec()}, .{ .allowed_origin = "*" });

    const preflight = try exchange(h, a, "OPTIONS /encode HTTP/1.1\r\nhost: localhost\r\norigin: http://ui\r\n\r\n");
    try testing.expect(std.mem.startsWith(u8, preflight, "HTTP/1.1 200 OK\r\n"));
    try testing.expect(std.mem.find(u8, preflight, "access-control-allow-headers: content-type, x-namespace, authorization\r\n") != null);

    try testing.expect(std.mem.startsWith(u8, try exchange(h, a, try post(a, "/other", "{}")), "HTTP/1.1 404 "));
    try testing.expect(std.mem.startsWith(u8, try exchange(h, a, "GET /encode HTTP/1.1\r\nhost: localhost\r\n\r\n"), "HTTP/1.1 405 "));
    try testing.expect(std.mem.startsWith(u8, try exchange(h, a, try post(a, "/encode", "[1, 2")), "HTTP/1.1 400 "));
    const bad_zlib = "{\"payloads\":[{\"metadata\":{\"encoding\":\"YmluYXJ5L3psaWI=\"},\"data\":\"bm90IHpsaWI=\"}]}";
    try testing.expect(std.mem.startsWith(u8, try exchange(h, a, try post(a, "/decode", bad_zlib)), "HTTP/1.1 400 "));

    const no_cors = codecHandler(&.{}, .{});
    const plain = try exchange(no_cors, a, try post(a, "/encode", "{\"payloads\":[]}"));
    try testing.expect(std.mem.find(u8, plain, "access-control") == null);
}

/// Encodes by tagging each payload with the context's workflow ID; sets only the context
/// entries, so the handler reaches it through `PayloadCodec.encode` with an empty context.
const ContextOnlyCodec = struct {
    fn codec() converter.PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encodeWithContext = encode, .decodeWithContext = decode } };
    }

    fn encode(_: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.dupe(converter.Payload, payloads);
        for (out) |*p| {
            var metadata = try p.metadata.clone(arena);
            try metadata.append(arena, .{ .key = "test-workflow-id", .value = try arena.print("<{s}>", .{context.workflow_id}) });
            p.metadata = metadata;
        }
        return out;
    }

    fn decode(_: *anyopaque, arena: Allocator, _: Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.dupe(converter.Payload, payloads);
        for (out) |*p| {
            var metadata: std.ArrayList(converter.Payload.MetadataEntry) = .empty;
            for (p.metadata.items) |m| {
                if (!std.mem.eql(u8, m.key, "test-workflow-id")) {
                    try metadata.append(arena, m);
                } else if (!std.mem.eql(u8, m.value, try arena.print("<{s}>", .{context.workflow_id}))) return error.CodecFailed;
            }
            p.metadata = metadata;
        }
        return out;
    }
};

test "the codec handler serves a codec that sets only the context entries" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const h = codecHandler(&.{ContextOnlyCodec.codec()}, .{});

    var original: Payloads = .{};
    try original.payloads.append(a, try converter.toPayload(a, @as([]const u8, "hello")));
    const encoded = try exchange(h, a, try post(a, "/encode", try protojson.encode(a, original)));
    try testing.expect(std.mem.startsWith(u8, encoded, "HTTP/1.1 200 OK\r\n"));
    const encoded_list = (try protojson.decode(Payloads, a, bodyOf(encoded))).payloads.items;
    var tag: ?[]const u8 = null;
    for (encoded_list[0].metadata.items) |m| if (std.mem.eql(u8, m.key, "test-workflow-id")) {
        tag = m.value;
    };
    try testing.expectEqualStrings("<>", tag.?);

    const decoded = try exchange(h, a, try post(a, "/decode", bodyOf(encoded)));
    try testing.expect(std.mem.startsWith(u8, decoded, "HTTP/1.1 200 OK\r\n"));
    const decoded_list = (try protojson.decode(Payloads, a, bodyOf(decoded))).payloads.items;
    try testing.expectEqual(@as(usize, 1), decoded_list[0].metadata.items.len);
    try testing.expectEqualStrings("hello", try converter.fromPayload([]const u8, a, decoded_list[0]));
}

/// Keeps payloads in a list from the test's arena; a claim's `i` is the index.
const ListDriver = struct {
    arena: Allocator,
    stored: std.ArrayList(converter.Payload) = .empty,
    retrieves: usize = 0,

    fn driver(l: *ListDriver) storage.StorageDriver {
        return .{ .name = "list", .driver_type = "list", .ptr = l, .vtable = &.{ .store = store, .retrieve = retrieve } };
    }

    fn store(ptr: *anyopaque, arena: Allocator, _: Io, _: *const converter.Context, payloads: []const converter.Payload) storage.StorageError![]storage.StorageClaim {
        const l: *ListDriver = @ptrCast(@alignCast(ptr));
        const claims = try arena.alloc(storage.StorageClaim, payloads.len);
        for (payloads, claims) |p, *c| {
            const entry = try arena.create(storage.StorageClaim.Entry);
            entry.* = .{ .key = "i", .value = try arena.print("{d}", .{l.stored.items.len}) };
            try l.stored.append(l.arena, p);
            c.* = .{ .data = entry[0..1] };
        }
        return claims;
    }

    fn retrieve(ptr: *anyopaque, arena: Allocator, _: Io, claims: []const storage.StorageClaim) storage.StorageError![]converter.Payload {
        const l: *ListDriver = @ptrCast(@alignCast(ptr));
        l.retrieves += 1;
        const out = try arena.alloc(converter.Payload, claims.len);
        for (claims, out) |c, *o| {
            const i = std.fmt.parseInt(usize, c.get("i") orelse "", 10) catch return error.StorageFailed;
            if (i >= l.stored.items.len) return error.StorageFailed;
            o.* = l.stored.items[i];
        }
        return out;
    }
};

test "the codec handler stores and retrieves with external storage, and preserves references when asked" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var list: ListDriver = .{ .arena = a };
    const zlib: codec.ZlibCodec = .{ .always_encode = true };
    const h = codecHandler(&.{zlib.codec()}, .{ .external_storage = .{ .drivers = &.{list.driver()}, .payload_size_threshold = 0 } });

    var original: Payloads = .{};
    try original.payloads.append(a, try converter.toPayload(a, @as([]const u8, "hello")));
    const encoded = try exchange(h, a, try post(a, "/encode", try protojson.encode(a, original)));
    try testing.expect(std.mem.startsWith(u8, encoded, "HTTP/1.1 200 OK\r\n"));
    const encoded_list = (try protojson.decode(Payloads, a, bodyOf(encoded))).payloads.items;
    try testing.expect(storage.isStorageReference(encoded_list[0]));
    // What was stored is the codec-encoded payload.
    try testing.expectEqualStrings("binary/zlib", converter.encodingOf(list.stored.items[0]).?);

    // Preserved: the reference comes back byte for byte and no driver is called, with the
    // query value in any case.
    const preserved = try exchange(h, a, try post(a, "/decode?x=1&preserveStorageRefs=TRUE", bodyOf(encoded)));
    try testing.expect(std.mem.startsWith(u8, preserved, "HTTP/1.1 200 OK\r\n"));
    const preserved_list = (try protojson.decode(Payloads, a, bodyOf(preserved))).payloads.items;
    try testing.expectEqualSlices(u8, encoded_list[0].data, preserved_list[0].data);
    try testing.expect(storage.isStorageReference(preserved_list[0]));
    try testing.expectEqual(@as(usize, 0), list.retrieves);
    // Without storage too.
    const no_storage = codecHandler(&.{zlib.codec()}, .{});
    const kept = try exchange(no_storage, a, try post(a, "/decode?preserveStorageRefs=true", bodyOf(encoded)));
    try testing.expect(std.mem.startsWith(u8, kept, "HTTP/1.1 200 OK\r\n"));
    try testing.expect(storage.isStorageReference((try protojson.decode(Payloads, a, bodyOf(kept))).payloads.items[0]));
    // Without the query, a reference it cannot resolve is a 400.
    try testing.expect(std.mem.startsWith(u8, try exchange(no_storage, a, try post(a, "/decode?preserveStorageRefs=false", bodyOf(encoded))), "HTTP/1.1 400 "));

    const resolved = try exchange(h, a, try post(a, "/decode", bodyOf(encoded)));
    try testing.expect(std.mem.startsWith(u8, resolved, "HTTP/1.1 200 OK\r\n"));
    const resolved_list = (try protojson.decode(Payloads, a, bodyOf(resolved))).payloads.items;
    try testing.expectEqualStrings("hello", try converter.fromPayload([]const u8, a, resolved_list[0]));
    try testing.expectEqual(@as(usize, 1), list.retrieves);

    // A reference the driver doesn't know is a 400.
    var unknown = encoded_list[0];
    unknown.data = "{\"driverName\":\"list\",\"claimData\":{\"i\":\"99\"}}";
    var bad: Payloads = .{};
    try bad.payloads.append(a, unknown);
    try testing.expect(std.mem.startsWith(u8, try exchange(h, a, try post(a, "/decode", try protojson.encode(a, bad))), "HTTP/1.1 400 "));
}

test "the codec handler resolves, preserves, and rejects codec-encoded external storage references" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var list: ListDriver = .{ .arena = a };
    const zlib: codec.ZlibCodec = .{ .always_encode = true };
    const codecs = [_]converter.PayloadCodec{zlib.codec()};
    const ext: storage.ExternalStorage = .{ .drivers = &.{list.driver()}, .payload_size_threshold = 0 };
    const h = codecHandler(&codecs, .{ .external_storage = ext });

    // Produce a plain reference and a codec-encoded reference, plus an inline coded payload.
    const plain_ref = (try storage.encodeStoredPayloads(&codecs, &ext, a, testing.io, &.{}, &.{try converter.toPayload(a, @as([]const u8, "from-plain"))}))[0];
    const inner_ref = (try storage.encodeStoredPayloads(&codecs, &ext, a, testing.io, &.{}, &.{try converter.toPayload(a, @as([]const u8, "from-encoded"))}))[0];
    var inner_no_ext = inner_ref;
    inner_no_ext.external_payloads = .empty;
    var encoded_ref = (try codec.encodePayloads(&codecs, a, testing.io, &.{inner_no_ext}))[0];
    var md = try encoded_ref.metadata.clone(a);
    try md.append(a, .{ .key = storage.StorageReference.metadata_key, .value = "true" });
    encoded_ref.metadata = md;
    encoded_ref.external_payloads = inner_ref.external_payloads;
    const inline_coded = (try codec.encodePayloads(&codecs, a, testing.io, &.{try converter.toPayload(a, @as([]const u8, "inline"))}))[0];

    var mixed: Payloads = .{};
    try mixed.payloads.appendSlice(a, &.{ inline_coded, plain_ref, encoded_ref });
    const mixed_json = try protojson.encode(a, mixed);

    // /decode?preserveStorageRefs=true keeps both plain and codec-encoded refs untouched and
    // calls no driver, both with and without external_storage.
    const preserved = try exchange(h, a, try post(a, "/decode?preserveStorageRefs=true", mixed_json));
    try testing.expect(std.mem.startsWith(u8, preserved, "HTTP/1.1 200 OK\r\n"));
    const preserved_list = (try protojson.decode(Payloads, a, bodyOf(preserved))).payloads.items;
    try testing.expectEqualStrings("inline", try converter.fromPayload([]const u8, a, preserved_list[0]));
    try testing.expectEqualSlices(u8, plain_ref.data, preserved_list[1].data);
    try testing.expectEqualSlices(u8, encoded_ref.data, preserved_list[2].data);
    try testing.expectEqual(@as(usize, 0), list.retrieves);

    const no_storage = codecHandler(&codecs, .{});
    const preserved_no_storage = try exchange(no_storage, a, try post(a, "/decode?preserveStorageRefs=true", mixed_json));
    try testing.expect(std.mem.startsWith(u8, preserved_no_storage, "HTTP/1.1 200 OK\r\n"));
    const preserved_no_storage_list = (try protojson.decode(Payloads, a, bodyOf(preserved_no_storage))).payloads.items;
    try testing.expectEqualSlices(u8, encoded_ref.data, preserved_no_storage_list[2].data);

    // /decode without external_storage (and without preserveStorageRefs=true) fails with 400
    // for a codec-encoded reference alone (not just plain references).
    var only_encoded_ref: Payloads = .{};
    try only_encoded_ref.payloads.append(a, encoded_ref);
    const only_encoded_json = try protojson.encode(a, only_encoded_ref);
    try testing.expect(std.mem.startsWith(u8, try exchange(no_storage, a, try post(a, "/decode", only_encoded_json)), "HTTP/1.1 400 "));

    // /decode with external_storage resolves mixed inline, plain ref, and codec-encoded ref.
    const resolved = try exchange(h, a, try post(a, "/decode", mixed_json));
    try testing.expect(std.mem.startsWith(u8, resolved, "HTTP/1.1 200 OK\r\n"));
    const resolved_list = (try protojson.decode(Payloads, a, bodyOf(resolved))).payloads.items;
    try testing.expectEqualStrings("inline", try converter.fromPayload([]const u8, a, resolved_list[0]));
    try testing.expectEqualStrings("from-plain", try converter.fromPayload([]const u8, a, resolved_list[1]));
    try testing.expectEqualStrings("from-encoded", try converter.fromPayload([]const u8, a, resolved_list[2]));
    try testing.expectEqual(@as(usize, 1), list.retrieves);

    // /decode with a marked payload whose decoded output is not a valid ExternalStorageReference -> 400.
    var bad_marked = (try codec.encodePayloads(&codecs, a, testing.io, &.{try converter.toPayload(a, @as([]const u8, "not-a-ref"))}))[0];
    var bad_md = try bad_marked.metadata.clone(a);
    try bad_md.append(a, .{ .key = storage.StorageReference.metadata_key, .value = "true" });
    bad_marked.metadata = bad_md;
    var bad_body: Payloads = .{};
    try bad_body.payloads.append(a, bad_marked);
    try testing.expect(std.mem.startsWith(u8, try exchange(h, a, try post(a, "/decode", try protojson.encode(a, bad_body))), "HTTP/1.1 400 "));

    // /encode with external_storage does not re-encode or re-store a marked reference.
    const stored_before = list.stored.items.len;
    const reencoded = try exchange(h, a, try post(a, "/encode", only_encoded_json));
    try testing.expect(std.mem.startsWith(u8, reencoded, "HTTP/1.1 200 OK\r\n"));
    try testing.expectEqual(stored_before, list.stored.items.len);
    const reencoded_list = (try protojson.decode(Payloads, a, bodyOf(reencoded))).payloads.items;
    try testing.expectEqualSlices(u8, encoded_ref.data, reencoded_list[0].data);
}
