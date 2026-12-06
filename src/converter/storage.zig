//! Experimental: external payload storage. A payload at or above a size threshold is handed
//! to a storage driver (`StorageDriver`) on its way out, after the codecs, and replaced by a
//! small reference payload naming the driver and where the driver put it; on the way in a
//! reference is resolved through the driver that wrote it, before the codecs. Set it with
//! `client.Options.external_storage`; the client and every worker on it use it. Re-exported
//! by `converter`.
//!
//! The design follows the external storage of Temporal's other SDKs: a driver interface
//! that stores a batch of payloads and returns one claim (driver-defined string pairs) per
//! payload, retrieves by claim, and a reference payload in the cross-SDK wire format
//! (`json/protobuf` of `temporal.api.sdk.v1.ExternalStorageReference`, with the stored size in
//! `external_payloads`), so a payload stored by one SDK is read by another with a driver of the
//! same name. Where this SDK differs, and why:
//!
//! 1. The option is the client's only (`client.Options.external_storage`): workers take it
//!    from their client, as they take its codecs, since a worker and its client must agree.
//! 2. There is no driver selector: `drivers[0]` stores, and every driver retrieves the
//!    references that carry its name, which is what moving between backends needs. A
//!    selector can be added later as an optional field.
//! 3. No limiter and no fan-out: driver calls run one after another on the calling thread,
//!    one per payload list. A driver that wants parallelism does it inside a call with the
//!    `io` it is given.
//! 4. `store` gets the `converter.Context` codecs get (namespace, workflow and activity
//!    identity, Nexus operation), which has no run ID. `retrieve` gets no context, so only
//!    the claim decides what is fetched.
//! 5. A driver's `name` and `driver_type` are fields, not functions: they must not change.
//! 6. `payload_size_threshold = 0` stores every payload; the default lives in the field.
//! 7. The legacy `json/external-storage-reference` reference encoding is not read.
//! 8. Header fields are never stored on the way out: they are read by tooling and by other
//!    propagators, and a header near the threshold is a bug to fix, not to hide. A header
//!    field that is a reference is still resolved on the way in.
//! 9. With no storage configured, an incoming reference is not looked for, so a client or
//!    worker without storage and codecs does no extra pass over each message; the reference
//!    then fails in the payload converter as an ordinary decode error.
//!    `retrievePayloads(null, ...)` and the codec server do report it.
//!
//! What holds everywhere: a reference is only written where something that can resolve it
//! reads it. Search attributes, header fields, system Nexus envelopes, and the payloads the
//! server keeps in workflows of its own (a schedule's own memo, a Worker Deployment version's
//! metadata, chosen by the client) are never stored; a reference is never coded or stored
//! again; and a store whose claim a reference can't carry fails instead of writing it.
//!
//! Storing is repeated on replay: a replayed activation's commands are encoded again, so a
//! driver sees the same payload stored again and must tolerate it.

const std = @import("std");
const converter = @import("../converter.zig");
const codec = @import("codec.zig");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Payload = converter.Payload;
const Context = codec.Context;
const PayloadCodec = codec.PayloadCodec;
const CodecError = codec.CodecError;

const log = std.log.scoped(.temporal);

/// Experimental: `StorageFailed`: a driver could not store or retrieve, returned the wrong
/// number of items, a reference names a driver that is not configured, or a reference payload
/// is malformed. The driver (or the SDK) logs why under the `temporal` scope.
pub const StorageError = error{ OutOfMemory, Canceled, StorageFailed };

/// Experimental: `CodecError || StorageError`.
pub const StoredPayloadsError = CodecError || StorageError;

/// Experimental: the default `ExternalStorage.payload_size_threshold`, 256 KiB.
pub const default_payload_size_threshold: usize = 256 * 1024;

/// Experimental: where a driver put one payload, as driver-defined string pairs (a bucket and
/// a key, for example). Written into the reference payload, so it must not hold secrets.
pub const StorageClaim = struct {
    data: []const Entry = &.{},

    pub const Entry = struct { key: []const u8, value: []const u8 };

    /// Experimental: the value of `key`, or null.
    pub fn get(claim: StorageClaim, key: []const u8) ?[]const u8 {
        for (claim.data) |e| if (std.mem.eql(u8, e.key, key)) return e.value;
        return null;
    }
};

/// Experimental: a storage backend, plugged in at run time like `PayloadCodec`: `ptr` is its
/// state and `vtable` its functions.
///
/// `store` and `retrieve` may be called from several threads at once (client callers, the
/// workflow task thread, activity and Nexus handler threads), never from workflow code. No
/// SDK timeout bounds a call: a driver bounds its own I/O and returns `error.Canceled` when
/// `io` is canceled. A failing driver logs why under the `temporal` scope and returns
/// `error.StorageFailed`. Storing is repeated on replay, so `store` must tolerate being given
/// a payload it stored before.
pub const StorageDriver = struct {
    /// Stable and unique among a client's drivers; written into every reference, so renaming
    /// a deployed driver makes its stored payloads unretrievable. Not empty.
    name: []const u8,
    /// The implementation's kind (the same for every instance), reported to the server in
    /// the worker heartbeat. Not empty.
    driver_type: []const u8,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Stores `payloads` and returns one claim per payload, in order, allocated from
        /// `arena`. Must not modify `payloads`. `context` says whose payloads they are and
        /// is borrowed for the call.
        store: *const fn (ptr: *anyopaque, arena: Allocator, io: Io, context: *const Context, payloads: []const Payload) StorageError![]StorageClaim,
        /// Returns one payload per claim, in order, allocated from `arena`. Gets no context
        /// on purpose: only the claim decides what is fetched.
        retrieve: *const fn (ptr: *anyopaque, arena: Allocator, io: Io, claims: []const StorageClaim) StorageError![]Payload,
    };

    /// Experimental: the vtable's `store`.
    pub fn store(d: StorageDriver, arena: Allocator, io: Io, context: *const Context, payloads: []const Payload) StorageError![]StorageClaim {
        return d.vtable.store(d.ptr, arena, io, context, payloads);
    }

    /// Experimental: the vtable's `retrieve`.
    pub fn retrieve(d: StorageDriver, arena: Allocator, io: Io, claims: []const StorageClaim) StorageError![]Payload {
        return d.vtable.retrieve(d.ptr, arena, io, claims);
    }
};

/// Experimental: the value of `client.Options.external_storage`.
pub const ExternalStorage = struct {
    /// Borrowed; must outlive the client and every client and worker derived from it. At
    /// least one. `drivers[0]` stores; every driver retrieves the references that carry its
    /// name. Names must be unique.
    drivers: []const StorageDriver,
    /// A payload whose protobuf-encoded size (after the codecs) is at or above this is
    /// stored. 0 stores every payload.
    payload_size_threshold: usize = default_payload_size_threshold,
};

/// Experimental: the decoded form of a reference payload.
pub const StorageReference = struct {
    driver_name: []const u8,
    claim: StorageClaim = .{},
    /// The protobuf-encoded size of the payload that was stored
    /// (`Payload.external_payloads[0].size_bytes`); 0 when the payload carries none.
    stored_size: u64 = 0,

    pub const message_type = "temporal.api.sdk.v1.ExternalStorageReference";
    const encoding = "json/protobuf";

    /// Experimental: the reference payload: metadata `encoding: json/protobuf` and
    /// `messageType: message_type`, data the ProtoJSON of `ExternalStorageReference`
    /// (`{"driverName":...,"claimData":{...}}`), and `external_payloads` holding
    /// `stored_size`. Memory comes from `arena`; the result borrows nothing of `ref`'s.
    pub fn encode(ref: StorageReference, arena: Allocator) error{OutOfMemory}!Payload {
        var out: Io.Writer.Allocating = .init(arena);
        var json: std.json.Stringify = .{ .writer = &out.writer };
        writeJson(&json, ref) catch return error.OutOfMemory;
        var p = try converter.payloadWithEncoding(arena, encoding, out.written());
        try p.metadata.append(arena, .{ .key = "messageType", .value = message_type });
        try p.external_payloads.append(arena, .{ .size_bytes = std.math.cast(i64, ref.stored_size) orelse std.math.maxInt(i64) });
        return p;
    }

    fn writeJson(json: *std.json.Stringify, ref: StorageReference) std.json.Stringify.Error!void {
        try json.beginObject();
        try json.objectField("driverName");
        try json.write(ref.driver_name);
        try json.objectField("claimData");
        try json.beginObject();
        for (ref.claim.data) |e| {
            try json.objectField(e.key);
            try json.write(e.value);
        }
        try json.endObject();
        try json.endObject();
    }

    /// Experimental: `error.InvalidPayload` when `p` is not a reference (`isStorageReference`)
    /// or its data is not the ProtoJSON of `ExternalStorageReference`. Unknown JSON fields are
    /// ignored. Memory comes from `arena`; the result may borrow `p`.
    pub fn decode(arena: Allocator, p: Payload) error{ OutOfMemory, InvalidPayload }!StorageReference {
        if (!isStorageReference(p)) return error.InvalidPayload;
        const root = std.json.parseFromSliceLeaky(std.json.Value, arena, p.data, .{}) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.InvalidPayload,
        };
        const object = switch (root) {
            .object => |o| o,
            else => return error.InvalidPayload,
        };
        var ref: StorageReference = .{ .driver_name = "" };
        if (field(object, "driverName", "driver_name")) |v| switch (v) {
            .string => |s| ref.driver_name = s,
            .null => {},
            else => return error.InvalidPayload,
        };
        if (field(object, "claimData", "claim_data")) |v| switch (v) {
            .object => |claims| {
                const entries = try arena.alloc(StorageClaim.Entry, claims.count());
                for (claims.keys(), claims.values(), entries) |k, value, *e| e.* = .{
                    .key = k,
                    .value = switch (value) {
                        .string => |s| s,
                        else => return error.InvalidPayload,
                    },
                };
                ref.claim = .{ .data = entries };
            },
            .null => {},
            else => return error.InvalidPayload,
        };
        if (p.external_payloads.items.len > 0) ref.stored_size = std.math.cast(u64, p.external_payloads.items[0].size_bytes) orelse 0;
        return ref;
    }

    fn field(object: std.json.ObjectMap, json_name: []const u8, proto_name: []const u8) ?std.json.Value {
        return object.get(json_name) orelse object.get(proto_name);
    }
};

/// Experimental: true when `p`'s metadata has `encoding: json/protobuf` and `messageType:
/// StorageReference.message_type`. Reads metadata only.
pub fn isStorageReference(p: Payload) bool {
    var encoding_ok = false;
    var type_ok = false;
    for (p.metadata.items) |e| {
        if (std.mem.eql(u8, e.key, "encoding")) encoding_ok = std.mem.eql(u8, e.value, StorageReference.encoding);
        if (std.mem.eql(u8, e.key, "messageType")) type_ok = std.mem.eql(u8, e.value, StorageReference.message_type);
    }
    return encoding_ok and type_ok;
}

/// The protobuf-encoded length of `p`.
fn encodedSize(arena: Allocator, p: Payload) error{OutOfMemory}!u64 {
    var counter: Io.Writer.Discarding = .init(&.{});
    p.encode(&counter.writer, arena) catch return error.OutOfMemory;
    return counter.fullCount();
}

/// Experimental: the storage step alone. Returns a list as long as `payloads` in which each
/// payload whose protobuf-encoded size is at or above `storage.payload_size_threshold` is
/// replaced by a reference to where `storage.drivers[0]` stored it. A payload that is already
/// a reference is never stored again. One `store` call for the whole list, none when nothing
/// qualifies. Memory comes from `arena`; the list may borrow `payloads`.
pub fn storePayloads(storage: *const ExternalStorage, arena: Allocator, io: Io, context: *const Context, payloads: []const Payload) StorageError![]Payload {
    const out = try arena.dupe(Payload, payloads);
    if (storage.drivers.len == 0) {
        log.warn("external storage: storing payloads failed: no storage driver is configured", .{});
        return error.StorageFailed;
    }
    var indexes: std.ArrayList(usize) = .empty;
    var sizes: std.ArrayList(u64) = .empty;
    var selected: std.ArrayList(Payload) = .empty;
    for (payloads, 0..) |p, i| {
        if (isStorageReference(p)) continue;
        const size = try encodedSize(arena, p);
        if (size < storage.payload_size_threshold) continue;
        try indexes.append(arena, i);
        try sizes.append(arena, size);
        try selected.append(arena, p);
    }
    if (selected.items.len == 0) return out;
    const driver = storage.drivers[0];
    if (!std.unicode.utf8ValidateSlice(driver.name)) {
        log.warn("external storage: the name of storage driver {d} is not valid UTF-8, so no reference can carry it", .{0});
        return error.StorageFailed;
    }
    const claims = try driver.store(arena, io, context, selected.items);
    if (claims.len != selected.items.len) {
        log.warn("external storage: driver \"{s}\" returned {d} claims for {d} payloads; a driver must return one claim per payload", .{ driver.name, claims.len, selected.items.len });
        return error.StorageFailed;
    }
    // A reference must read back: a claim its JSON can't carry fails the store, before
    // anything refers to the stored payload.
    for (claims, 0..) |claim, n| try checkClaim(driver.name, claim, n);
    for (indexes.items, sizes.items, claims) |i, size, claim| {
        out[i] = try (StorageReference{ .driver_name = driver.name, .claim = claim, .stored_size = size }).encode(arena);
    }
    return out;
}

/// `error.StorageFailed`, logged, for a claim whose keys or values are not valid UTF-8 or
/// that repeats a key: ProtoJSON can't carry it, so its reference would never decode.
fn checkClaim(driver_name: []const u8, claim: StorageClaim, n: usize) StorageError!void {
    for (claim.data, 0..) |e, i| {
        if (!std.unicode.utf8ValidateSlice(e.key) or !std.unicode.utf8ValidateSlice(e.value)) {
            log.warn("external storage: driver \"{s}\" returned claim {d} with a key or value that is not valid UTF-8; claims must be UTF-8 text (encode binary data, such as a digest, as hex or base64)", .{ driver_name, n });
            return error.StorageFailed;
        }
        for (claim.data[0..i]) |earlier| if (std.mem.eql(u8, earlier.key, e.key)) {
            log.warn("external storage: driver \"{s}\" returned claim {d} with the key \"{s}\" twice; claim keys must be unique", .{ driver_name, n, e.key });
            return error.StorageFailed;
        };
    }
}

/// Experimental: the reverse of `storePayloads`: each reference is replaced by the payload
/// its driver retrieves, and other payloads are returned as they are. One `retrieve` call per
/// driver named, in the order the drivers are first named. A reference with `storage` null,
/// one naming no configured driver, and one that does not decode are `error.StorageFailed`,
/// logged. Memory comes from `arena`; the list may borrow `payloads`.
pub fn retrievePayloads(storage: ?*const ExternalStorage, arena: Allocator, io: Io, payloads: []const Payload) StorageError![]Payload {
    const out = try arena.dupe(Payload, payloads);
    const first = for (payloads, 0..) |p, i| {
        if (isStorageReference(p)) break i;
    } else return out;
    const s = storage orelse {
        log.warn("external storage: a payload is stored externally but no storage driver is configured", .{});
        return error.StorageFailed;
    };
    const refs = try arena.alloc(?StorageReference, payloads.len);
    for (payloads, refs, 0..) |p, *r, i| {
        r.* = null;
        if (i < first or !isStorageReference(p)) continue;
        r.* = StorageReference.decode(arena, p) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidPayload => {
                log.warn("external storage: payload {d} is marked as a {s} but its data is not one", .{ i, StorageReference.message_type });
                return error.StorageFailed;
            },
        };
    }
    var done = try arena.alloc(bool, payloads.len);
    @memset(done, false);
    var claims: std.ArrayList(StorageClaim) = .empty;
    var indexes: std.ArrayList(usize) = .empty;
    for (refs, 0..) |maybe_ref, i| {
        const ref = maybe_ref orelse continue;
        if (done[i]) continue;
        const driver = for (s.drivers) |d| {
            if (std.mem.eql(u8, d.name, ref.driver_name)) break d;
        } else {
            log.warn("external storage: no driver named \"{s}\" is configured; a payload stored by it cannot be retrieved", .{ref.driver_name});
            return error.StorageFailed;
        };
        claims.clearRetainingCapacity();
        indexes.clearRetainingCapacity();
        for (refs[i..], i..) |other, j| {
            const o = other orelse continue;
            if (done[j] or !std.mem.eql(u8, o.driver_name, ref.driver_name)) continue;
            try claims.append(arena, o.claim);
            try indexes.append(arena, j);
            done[j] = true;
        }
        const retrieved = try driver.retrieve(arena, io, claims.items);
        if (retrieved.len != claims.items.len) {
            log.warn("external storage: driver \"{s}\" returned {d} payloads for {d} claims; a driver must return one payload per claim", .{ driver.name, retrieved.len, claims.items.len });
            return error.StorageFailed;
        }
        for (indexes.items, retrieved) |j, p| out[j] = p;
    }
    return out;
}

/// Experimental: what a decode does with references.
pub const StorageReferences = enum {
    /// Retrieve them, then decode everything with the codecs. What clients and workers do.
    resolve,
    /// Leave reference payloads exactly as they are and decode only the others with the
    /// codecs. No driver is called. For codec-server tooling.
    preserve,
};

/// Experimental: codecs, then storage: `encodePayloadsWithContext(codecs, ...)` then
/// `storePayloads` (skipped when `storage` is null). Memory comes from `arena`.
pub fn encodeStoredPayloads(codecs: []const PayloadCodec, storage: ?*const ExternalStorage, arena: Allocator, io: Io, context: *const Context, payloads: []const Payload) StoredPayloadsError![]Payload {
    const coded = try codeNonReferences(codecs, arena, io, context, payloads, true);
    const s = storage orelse return coded;
    return storePayloads(s, arena, io, context, coded);
}

/// Experimental: storage, then codecs, by `references` (see `StorageReferences`). Memory
/// comes from `arena`.
pub fn decodeStoredPayloads(codecs: []const PayloadCodec, storage: ?*const ExternalStorage, references: StorageReferences, arena: Allocator, io: Io, context: *const Context, payloads: []const Payload) StoredPayloadsError![]Payload {
    switch (references) {
        .resolve => {
            const resolved = try retrievePayloads(storage, arena, io, payloads);
            return codec.decodePayloadsWithContext(codecs, arena, io, context, resolved);
        },
        .preserve => return codeNonReferences(codecs, arena, io, context, payloads, false),
    }
}

/// `payloads` with the ones that are not references coded by `codecs` (in one call), and
/// the references left as they are, in their places. A reference never reaches a codec: on
/// the way out it is already stored, and on the way in it is kept for tooling.
pub fn codeNonReferences(codecs: []const PayloadCodec, arena: Allocator, io: Io, context: *const Context, payloads: []const Payload, encode: bool) CodecError![]Payload {
    const any_reference = for (payloads) |p| {
        if (isStorageReference(p)) break true;
    } else false;
    if (!any_reference) return if (encode)
        codec.encodePayloadsWithContext(codecs, arena, io, context, payloads)
    else
        codec.decodePayloadsWithContext(codecs, arena, io, context, payloads);
    const out = try arena.dupe(Payload, payloads);
    var plain: std.ArrayList(Payload) = .empty;
    for (payloads) |p| if (!isStorageReference(p)) try plain.append(arena, p);
    if (plain.items.len == 0) return out;
    const coded = if (encode)
        try codec.encodePayloadsWithContext(codecs, arena, io, context, plain.items)
    else
        try codec.decodePayloadsWithContext(codecs, arena, io, context, plain.items);
    var next: usize = 0;
    for (out) |*o| if (!isStorageReference(o.*)) {
        o.* = coded[next];
        next += 1;
    };
    return out;
}

/// What the SDK's call sites code a message with: the client's codecs and external storage.
pub const Pipeline = struct {
    codecs: []const PayloadCodec = &.{},
    storage: ?*const ExternalStorage = null,

    /// Whether a pass does anything.
    pub fn isEmpty(p: Pipeline) bool {
        return p.codecs.len == 0 and p.storage == null;
    }
};

/// Codes every payload of `msg` on its way out: the codecs, as
/// `codec.encodeMessageWithHeaderFields`, then, per payload list, the storage step. Header
/// fields are never stored. With `pipeline.storage` null it is exactly the codec pass.
pub fn encodeMessage(comptime T: type, msg: *T, pipeline: Pipeline, arena: Allocator, io: Io, context: *const Context, header_fields: []const []const u8) StoredPayloadsError!void {
    const s = pipeline.storage orelse return codec.encodeMessageWithHeaderFields(T, msg, pipeline.codecs, arena, io, context, header_fields);
    return codec.storedMessage(T, msg, pipeline.codecs, s, arena, io, context, true, header_fields);
}

/// Codes every payload of `msg` on its way in: per payload list (and header field), the
/// references are retrieved, then the codecs decode. With `pipeline.storage` null it is
/// exactly `codec.decodeMessage`.
pub fn decodeMessage(comptime T: type, msg: *T, pipeline: Pipeline, arena: Allocator, io: Io, context: *const Context) StoredPayloadsError!void {
    const s = pipeline.storage orelse return codec.decodeMessage(T, msg, pipeline.codecs, arena, io, context);
    return codec.storedMessage(T, msg, pipeline.codecs, s, arena, io, context, false, &.{});
}

// ---------------------------------------------------------------- tests

const testing = std.testing;
const proto = @import("../proto.zig");
const system = @import("../nexus/system.zig");

/// Keeps stored payloads in a list from `arena`; a claim is `{ "i": <index> }`.
const TestDriver = struct {
    arena: Allocator,
    name: []const u8 = "test",
    stored: std.ArrayList(Payload) = .empty,
    store_calls: usize = 0,
    retrieve_calls: usize = 0,
    /// Return one claim or payload too few.
    short: bool = false,

    fn driver(t: *TestDriver) StorageDriver {
        return .{ .name = t.name, .driver_type = "test", .ptr = t, .vtable = &.{ .store = storeFn, .retrieve = retrieveFn } };
    }

    fn storeFn(ptr: *anyopaque, arena: Allocator, _: Io, _: *const Context, payloads: []const Payload) StorageError![]StorageClaim {
        const t: *TestDriver = @ptrCast(@alignCast(ptr));
        t.store_calls += 1;
        const claims = try arena.alloc(StorageClaim, payloads.len - @intFromBool(t.short));
        for (claims, payloads[0..claims.len]) |*c, p| {
            const entry = try arena.create(StorageClaim.Entry);
            entry.* = .{ .key = "i", .value = try std.fmt.allocPrint(arena, "{d}", .{t.stored.items.len}) };
            try t.stored.append(t.arena, p);
            c.* = .{ .data = entry[0..1] };
        }
        return claims;
    }

    fn retrieveFn(ptr: *anyopaque, arena: Allocator, _: Io, claims: []const StorageClaim) StorageError![]Payload {
        const t: *TestDriver = @ptrCast(@alignCast(ptr));
        t.retrieve_calls += 1;
        const out = try arena.alloc(Payload, claims.len - @intFromBool(t.short));
        for (out, claims[0..out.len]) |*o, c| {
            const i = std.fmt.parseInt(usize, c.get("i") orelse return error.StorageFailed, 10) catch return error.StorageFailed;
            if (i >= t.stored.items.len) return error.StorageFailed;
            o.* = t.stored.items[i];
        }
        return out;
    }
};

fn textOf(a: Allocator, p: Payload) ![]const u8 {
    return converter.fromPayload([]const u8, a, p);
}

test "a reference payload has the cross-SDK wire shape and round-trips" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const entries = [_]StorageClaim.Entry{ .{ .key = "bucket", .value = "b" }, .{ .key = "key", .value = "k\"1" } };
    const p = try (StorageReference{ .driver_name = "aws.s3driver", .claim = .{ .data = &entries }, .stored_size = 385 }).encode(a);
    try testing.expect(isStorageReference(p));
    try testing.expectEqualStrings("json/protobuf", converter.encodingOf(p).?);
    try testing.expectEqualStrings("messageType", p.metadata.items[1].key);
    try testing.expectEqualStrings("temporal.api.sdk.v1.ExternalStorageReference", p.metadata.items[1].value);
    try testing.expectEqualStrings("{\"driverName\":\"aws.s3driver\",\"claimData\":{\"bucket\":\"b\",\"key\":\"k\\\"1\"}}", p.data);
    try testing.expectEqual(@as(usize, 1), p.external_payloads.items.len);
    try testing.expectEqual(@as(i64, 385), p.external_payloads.items[0].size_bytes);

    const ref = try StorageReference.decode(a, p);
    try testing.expectEqualStrings("aws.s3driver", ref.driver_name);
    try testing.expectEqualStrings("b", ref.claim.get("bucket").?);
    try testing.expectEqualStrings("k\"1", ref.claim.get("key").?);
    try testing.expectEqual(@as(?[]const u8, null), ref.claim.get("other"));
    try testing.expectEqual(@as(u64, 385), ref.stored_size);

    // Another SDK's compact form, fields in another order and one unknown field.
    var other = p;
    other.data = "{\"claimData\":{\"bucket\":\"test-bucket\"},\"extra\":[1],\"driverName\":\"aws.s3driver\"}";
    other.external_payloads = .empty;
    const parsed = try StorageReference.decode(a, other);
    try testing.expectEqualStrings("aws.s3driver", parsed.driver_name);
    try testing.expectEqualStrings("test-bucket", parsed.claim.get("bucket").?);
    try testing.expectEqual(@as(u64, 0), parsed.stored_size);

    // Not a reference, or not its JSON.
    try testing.expectError(error.InvalidPayload, StorageReference.decode(a, try converter.toPayload(a, @as([]const u8, "x"))));
    for ([_][]const u8{ "not json", "[]", "{\"driverName\":3}", "{\"claimData\":{\"k\":1}}" }) |data| {
        var bad = p;
        bad.data = data;
        try testing.expectError(error.InvalidPayload, StorageReference.decode(a, bad));
    }
    // The right encoding with another message type is no reference.
    var wrong_type = try converter.payloadWithEncoding(a, "json/protobuf", "{}");
    try wrong_type.metadata.append(a, .{ .key = "messageType", .value = "temporal.api.common.v1.Payload" });
    try testing.expect(!isStorageReference(wrong_type));
}

test "storePayloads stores a payload at the threshold and keeps one a byte below inline" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const x100: []const u8 = &@as([100]u8, @splat('x'));
    const big = try converter.toPayload(a, x100);
    const size = try encodedSize(a, big);
    const small = try converter.toPayload(a, x100[0..99]);
    try testing.expectEqual(size - 1, try encodedSize(a, small));

    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = size };
    const out = try storePayloads(&storage, a, testing.io, &.{}, &.{ small, big, small });
    try testing.expectEqual(@as(usize, 3), out.len);
    try testing.expect(!isStorageReference(out[0]));
    try testing.expect(isStorageReference(out[1]));
    try testing.expect(!isStorageReference(out[2]));
    try testing.expectEqual(@as(usize, 1), t.store_calls);
    try testing.expectEqual(@as(usize, 1), t.stored.items.len);
    const ref = try StorageReference.decode(a, out[1]);
    try testing.expectEqualStrings("test", ref.driver_name);
    try testing.expectEqual(size, ref.stored_size);
    try testing.expect(std.mem.indexOf(u8, out[1].data, "xxxx") == null);

    // A reference is never stored again, and nothing to store calls no driver.
    const again = try storePayloads(&storage, a, testing.io, &.{}, out);
    try testing.expectEqual(@as(usize, 1), t.store_calls);
    try testing.expectEqualSlices(u8, out[1].data, again[1].data);

    const back = try retrievePayloads(&storage, a, testing.io, out);
    try testing.expectEqualStrings(x100, try textOf(a, back[1]));
    try testing.expectEqualStrings(x100[0..99], try textOf(a, back[0]));
    try testing.expectEqual(@as(usize, 1), t.retrieve_calls);

    // Threshold 0 stores everything.
    const all: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    for (try storePayloads(&all, a, testing.io, &.{}, &.{ small, big })) |p| try testing.expect(isStorageReference(p));
}

test "retrievePayloads calls each named driver once, in the order first named" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var one: TestDriver = .{ .arena = a, .name = "one" };
    var two: TestDriver = .{ .arena = a, .name = "two" };
    const by_one: ExternalStorage = .{ .drivers = &.{one.driver()}, .payload_size_threshold = 0 };
    const by_two: ExternalStorage = .{ .drivers = &.{two.driver()}, .payload_size_threshold = 0 };
    const p = try converter.toPayloads(a, .{ @as([]const u8, "a"), @as([]const u8, "b"), @as([]const u8, "c") });
    const r1 = try storePayloads(&by_one, a, testing.io, &.{}, p.items[0..2]);
    const r2 = try storePayloads(&by_two, a, testing.io, &.{}, p.items[2..3]);
    const plain = try converter.toPayload(a, @as([]const u8, "d"));
    const both: ExternalStorage = .{ .drivers = &.{ two.driver(), one.driver() } };
    const out = try retrievePayloads(&both, a, testing.io, &.{ r2[0], r1[0], plain, r1[1] });
    for (out, [_][]const u8{ "c", "a", "d", "b" }) |o, want| try testing.expectEqualStrings(want, try textOf(a, o));
    try testing.expectEqual(@as(usize, 1), one.retrieve_calls);
    try testing.expectEqual(@as(usize, 1), two.retrieve_calls);
}

test "a wrong count, an unknown driver, a malformed reference and missing storage are StorageFailed" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    const p = try converter.toPayload(a, @as([]const u8, "x"));
    const refs = try storePayloads(&storage, a, testing.io, &.{}, &.{p});

    t.short = true;
    try testing.expectError(error.StorageFailed, storePayloads(&storage, a, testing.io, &.{}, &.{p}));
    try testing.expectError(error.StorageFailed, retrievePayloads(&storage, a, testing.io, refs));
    t.short = false;

    var other: TestDriver = .{ .arena = a, .name = "other" };
    const elsewhere: ExternalStorage = .{ .drivers = &.{other.driver()} };
    try testing.expectError(error.StorageFailed, retrievePayloads(&elsewhere, a, testing.io, refs));
    try testing.expectEqual(@as(usize, 0), other.retrieve_calls);

    var malformed = refs[0];
    malformed.data = "{";
    try testing.expectError(error.StorageFailed, retrievePayloads(&storage, a, testing.io, &.{malformed}));

    try testing.expectError(error.StorageFailed, retrievePayloads(null, a, testing.io, refs));
    // With no reference, missing storage is fine.
    try testing.expectEqualStrings("x", try textOf(a, (try retrievePayloads(null, a, testing.io, &.{p}))[0]));
    try testing.expectError(error.StorageFailed, decodeStoredPayloads(&.{}, null, .resolve, a, testing.io, &.{}, refs));
}

/// Reverses each payload's data and marks it `test/reversed`; decoding undoes that only.
const ReversingCodec = struct {
    var calls: std.atomic.Value(u32) = .init(0);
    const name = "test/reversed";

    fn codec() PayloadCodec {
        return .{ .ptr = undefined, .vtable = &.{ .encode = encode, .decode = decode } };
    }

    fn encode(_: *anyopaque, arena: Allocator, _: Io, payloads: []const Payload) CodecError![]Payload {
        _ = calls.fetchAdd(1, .monotonic);
        const out = try arena.alloc(Payload, payloads.len);
        for (payloads, out) |p, *o| {
            const data = try arena.dupe(u8, p.data);
            std.mem.reverse(u8, data);
            o.* = try converter.payloadWithEncoding(arena, name, data);
        }
        return out;
    }

    fn decode(_: *anyopaque, arena: Allocator, _: Io, payloads: []const Payload) CodecError![]Payload {
        _ = calls.fetchAdd(1, .monotonic);
        const out = try arena.dupe(Payload, payloads);
        for (out) |*p| {
            if (isStorageReference(p.*)) return error.CodecFailed;
            if (!std.mem.eql(u8, converter.encodingOf(p.*) orelse "", name)) continue;
            const data = try arena.dupe(u8, p.data);
            std.mem.reverse(u8, data);
            p.* = try converter.payloadWithEncoding(arena, "json/plain", data);
        }
        return out;
    }
};

test "the stored payload is the codec-encoded one; preserve keeps references and calls no driver" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 40 };
    const codecs = [_]PayloadCodec{ReversingCodec.codec()};
    const long = "\"abcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefghabcdefgh\"";
    const in = [_]Payload{ try converter.payloadWithEncoding(a, "json/plain", long), try converter.payloadWithEncoding(a, "json/plain", "\"short\"") };
    const out = try encodeStoredPayloads(&codecs, &storage, a, testing.io, &.{}, &in);
    try testing.expect(isStorageReference(out[0]));
    try testing.expectEqualStrings(ReversingCodec.name, converter.encodingOf(t.stored.items[0]).?);
    try testing.expectEqualStrings(ReversingCodec.name, converter.encodingOf(out[1]).?);

    const preserved = try decodeStoredPayloads(&codecs, &storage, .preserve, a, testing.io, &.{}, out);
    try testing.expectEqual(@as(usize, 0), t.retrieve_calls);
    try testing.expectEqualSlices(u8, out[0].data, preserved[0].data);
    try testing.expectEqual(out[0].metadata.items.len, preserved[0].metadata.items.len);
    try testing.expectEqualStrings("\"short\"", preserved[1].data);
    // Without storage, preserve still keeps the reference from the codecs.
    const no_storage = try decodeStoredPayloads(&codecs, null, .preserve, a, testing.io, &.{}, out);
    try testing.expect(isStorageReference(no_storage[0]));
    try testing.expectEqualStrings("\"short\"", no_storage[1].data);

    const resolved = try decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, out);
    try testing.expectEqual(@as(usize, 1), t.retrieve_calls);
    try testing.expectEqualStrings(long, resolved[0].data);
    try testing.expectEqualStrings("\"short\"", resolved[1].data);
}

test "a message pass stores payload lists, leaves header fields inline, and resolves stored header fields" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    const pipeline: Pipeline = .{ .storage = &storage };
    const context: Context = .{ .namespace = "ns" };

    var request: proto.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest = .{ .workflow_id = "wf", .header = .{}, .input = .{} };
    try request.input.?.payloads.appendSlice(a, (try converter.toPayloads(a, .{ @as([]const u8, "a"), @as([]const u8, "b") })).items);
    try request.header.?.fields.append(a, .{ .key = "trace", .value = try converter.toPayload(a, @as([]const u8, "h")) });
    // Header fields marked for the codecs are not stored either.
    try encodeMessage(@TypeOf(request), &request, pipeline, a, testing.io, &context, &.{"trace"});
    try testing.expectEqual(@as(usize, 1), t.store_calls);
    for (request.input.?.payloads.items) |p| try testing.expect(isStorageReference(p));
    try testing.expect(!isStorageReference(request.header.?.fields.items[0].value.?));

    // A header field stored by someone else is resolved on the way in.
    request.header.?.fields.items[0].value = (try storePayloads(&storage, a, testing.io, &context, &.{try converter.toPayload(a, @as([]const u8, "stored header"))}))[0];
    try decodeMessage(@TypeOf(request), &request, pipeline, a, testing.io, &context);
    try testing.expectEqualStrings("a", try textOf(a, request.input.?.payloads.items[0]));
    try testing.expectEqualStrings("b", try textOf(a, request.input.?.payloads.items[1]));
    try testing.expectEqualStrings("stored header", try textOf(a, request.header.?.fields.items[0].value.?));
    try testing.expectEqual(@as(usize, 2), t.retrieve_calls);

    // Without storage a reference passes untouched: there is no extra pass.
    var untouched = request;
    untouched.input.?.payloads = .empty;
    try untouched.input.?.payloads.append(a, (try storePayloads(&storage, a, testing.io, &context, &.{try converter.toPayload(a, @as([]const u8, "z"))}))[0]);
    try decodeMessage(@TypeOf(untouched), &untouched, .{}, a, testing.io, &context);
    try testing.expect(isStorageReference(untouched.input.?.payloads.items[0]));
}

test "a system envelope is never stored itself; its inner payloads are" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    var request: system.SignalWithStartRequest = .{ .namespace = "target-ns", .workflow_id = "target", .workflow_type = .{ .name = "Target" }, .signal_name = "add", .input = .{} };
    try request.input.?.payloads.append(a, try converter.toPayload(a, @as([]const u8, "inner")));
    const envelope = try system.envelope(a, request);
    var command: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 1, .input = envelope };
    try encodeMessage(@TypeOf(command), &command, .{ .storage = &storage }, a, testing.io, &.{}, &.{});
    const sent = command.input.?;
    try testing.expect(system.isMarked(sent));
    try testing.expect(!isStorageReference(sent));
    const inner = (try system.decode(a, sent)).signal_with_start_request;
    try testing.expect(isStorageReference(inner.input.?.payloads.items[0]));

    try decodeMessage(@TypeOf(command), &command, .{ .storage = &storage }, a, testing.io, &.{});
    const back = (try system.decode(a, command.input.?)).signal_with_start_request;
    try testing.expectEqualStrings("inner", try textOf(a, back.input.?.payloads.items[0]));
}

test "a claim the reference cannot carry fails the store instead of writing a reference no driver can read" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Returns `claim` for every payload and gives back the last payload it stored.
    const FixedClaimDriver = struct {
        claim: []const StorageClaim.Entry,
        stored: ?Payload = null,

        fn driver(d: *@This()) StorageDriver {
            return .{ .name = "fixed", .driver_type = "fixed", .ptr = d, .vtable = &.{ .store = storeFn, .retrieve = retrieveFn } };
        }
        fn storeFn(ptr: *anyopaque, arena_: Allocator, _: Io, _: *const Context, payloads: []const Payload) StorageError![]StorageClaim {
            const d: *@This() = @ptrCast(@alignCast(ptr));
            d.stored = payloads[payloads.len - 1];
            const claims = try arena_.alloc(StorageClaim, payloads.len);
            for (claims) |*c| c.* = .{ .data = d.claim };
            return claims;
        }
        fn retrieveFn(ptr: *anyopaque, arena_: Allocator, _: Io, claims: []const StorageClaim) StorageError![]Payload {
            const d: *@This() = @ptrCast(@alignCast(ptr));
            const out = try arena_.alloc(Payload, claims.len);
            for (out) |*o| o.* = d.stored orelse return error.StorageFailed;
            return out;
        }
    };
    // A raw digest as the value (not UTF-8), the same as a key, and a repeated key: each is
    // a claim a driver can return, and the reference must either carry it or the store fail.
    const claims = [_][]const StorageClaim.Entry{
        &.{.{ .key = "digest", .value = "\xff\xfe\x00\x81" }},
        &.{.{ .key = "\xc3\x28", .value = "v" }},
        &.{ .{ .key = "key", .value = "1" }, .{ .key = "key", .value = "2" } },
    };
    for (claims) |claim| {
        var d: FixedClaimDriver = .{ .claim = claim };
        const storage: ExternalStorage = .{ .drivers = &.{d.driver()}, .payload_size_threshold = 0 };
        const p = try converter.toPayload(a, @as([]const u8, "kept"));
        const refs = storePayloads(&storage, a, testing.io, &.{}, &.{p}) catch |err| {
            try testing.expectEqual(error.StorageFailed, err);
            continue;
        };
        try testing.expect(isStorageReference(refs[0]));
        // The store succeeded, so what it wrote must read back.
        const back = try retrievePayloads(&storage, a, testing.io, refs);
        try testing.expectEqualStrings("kept", try textOf(a, back[0]));
    }
}

test "a reference sent out again is neither coded nor stored a second time" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    const codecs = [_]PayloadCodec{ReversingCodec.codec()};
    const first = try encodeStoredPayloads(&codecs, &storage, a, testing.io, &.{}, &.{try converter.payloadWithEncoding(a, "json/plain", "\"v\"")});
    const again = try encodeStoredPayloads(&codecs, &storage, a, testing.io, &.{}, first);
    try testing.expectEqual(@as(usize, 1), t.store_calls);
    try testing.expectEqualSlices(u8, first[0].data, again[0].data);
    try testing.expectEqualStrings("\"v\"", (try decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &.{}, again))[0].data);

    // The same in a message pass.
    var request: proto.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest = .{ .workflow_id = "wf", .input = .{} };
    try request.input.?.payloads.appendSlice(a, first);
    try encodeMessage(@TypeOf(request), &request, .{ .codecs = &codecs, .storage = &storage }, a, testing.io, &.{}, &.{});
    try testing.expectEqual(@as(usize, 1), t.store_calls);
    try testing.expectEqualSlices(u8, first[0].data, request.input.?.payloads.items[0].data);
}
