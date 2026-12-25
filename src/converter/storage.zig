//! Experimental: external payload storage. A payload at or above a size threshold is handed
//! to a storage driver (`StorageDriver`) on its way out, after the codecs, and replaced by a
//! small reference payload naming the driver and where the driver put it; on the way in a
//! reference is resolved through the driver that wrote it, before the codecs. Codec-encoded
//! references (marked with metadata `__temporal_external_storage_reference: "true"`) are
//! decoded through the configured codecs first, validated as `ExternalStorageReference`,
//! retrieved from the named driver, and then the retrieved payload is decoded through the
//! codecs; outbound writes continue to emit plain references. Set it with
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

/// Application failure type reported when a workflow or activity task fails due to external
/// payload storage (`error.StorageFailed`).
pub const failure_type = "ExternalStorageError";

/// Metadata key marking a codec-encoded external storage reference.
pub const reference_metadata_key = "__temporal_external_storage_reference";
const reference_metadata_value = "true";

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

/// True when `p`'s metadata carries `__temporal_external_storage_reference: "true"`.
fn hasStorageReferenceMetadata(p: Payload) bool {
    var marked = false;
    for (p.metadata.items) |e| {
        if (std.mem.eql(u8, e.key, reference_metadata_key))
            marked = std.mem.eql(u8, e.value, reference_metadata_value);
    }
    return marked;
}

/// True when `p` is either a plain or codec-encoded external storage reference.
pub fn isAnyStorageReference(p: Payload) bool {
    return isStorageReference(p) or hasStorageReferenceMetadata(p);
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
        if (isAnyStorageReference(p)) continue;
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

/// Returns a copy of `p` with `__temporal_external_storage_reference` metadata entries
/// removed, so payload codecs see the outer metadata they produced (and a `RemoteCodec`
/// talking to a `CodecHandler` decodes the outer payload instead of treating it as an
/// unresolved storage reference).
fn stripStorageReferenceMetadata(arena: Allocator, p: Payload) error{OutOfMemory}!Payload {
    var out = p;
    var md: std.ArrayList(Payload.MetadataEntry) = .empty;
    for (p.metadata.items) |e| {
        if (!std.mem.eql(u8, e.key, reference_metadata_key)) try md.append(arena, e);
    }
    out.metadata = md;
    return out;
}

/// Decodes a codec-decoded reference payload, preserving the outer payload's
/// `external_payloads` when the decoded reference carries none.
fn decodeEncodedReference(arena: Allocator, outer: Payload, decoded: Payload) error{ OutOfMemory, InvalidPayload }!StorageReference {
    var candidate = decoded;
    if (candidate.external_payloads.items.len == 0) candidate.external_payloads = outer.external_payloads;
    return StorageReference.decode(arena, candidate);
}

/// Resolves plain and codec-encoded external storage references in `payloads`. Plain
/// references (`isStorageReference`) are never passed to `codecs`; codec-encoded references
/// (marked with `__temporal_external_storage_reference="true"` and not already plain) have
/// the marker stripped before decoding through `codecs` in reverse order with `context`, are
/// validated as `StorageReference` (preserving outer `external_payloads` when the decoded
/// payload has none), and are retrieved from their named drivers in first-seen driver order.
/// Non-reference payloads are unchanged.
pub fn retrievePayloadsWithCodecs(
    codecs: []const PayloadCodec,
    storage: ?*const ExternalStorage,
    arena: Allocator,
    io: Io,
    context: *const Context,
    payloads: []const Payload,
) StoredPayloadsError![]Payload {
    const out = try arena.dupe(Payload, payloads);
    const first = for (payloads, 0..) |p, i| {
        if (isAnyStorageReference(p)) break i;
    } else return out;
    const s = storage orelse {
        log.warn("external storage: a payload is stored externally but no storage driver is configured", .{});
        return error.StorageFailed;
    };

    const refs = try arena.alloc(?StorageReference, payloads.len);
    @memset(refs, null);
    var encoded_indexes: std.ArrayList(usize) = .empty;
    var encoded_payloads: std.ArrayList(Payload) = .empty;
    for (payloads[first..], first..) |p, i| {
        if (isStorageReference(p)) {
            refs[i] = StorageReference.decode(arena, p) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidPayload => {
                    log.warn("external storage: payload {d} is marked as a {s} but its data is not one", .{ i, StorageReference.message_type });
                    return error.StorageFailed;
                },
            };
        } else if (hasStorageReferenceMetadata(p)) {
            try encoded_indexes.append(arena, i);
            try encoded_payloads.append(arena, try stripStorageReferenceMetadata(arena, p));
        }
    }
    if (encoded_payloads.items.len > 0) {
        const decoded_refs = try codec.decodePayloadsWithContext(codecs, arena, io, context, encoded_payloads.items);
        for (encoded_indexes.items, decoded_refs) |i, decoded_payload| {
            refs[i] = decodeEncodedReference(arena, payloads[i], decoded_payload) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidPayload => {
                    if (codecs.len == 0) {
                        log.warn("external storage: payload {d} carries {s}=\"{s}\" as a codec-encoded external storage reference, but no payload codecs are configured to decode it", .{ i, reference_metadata_key, reference_metadata_value });
                    } else {
                        log.warn("external storage: payload {d} carries {s}=\"{s}\" as a codec-encoded external storage reference, but decoding it with the configured codecs did not produce a valid {s} (encoding \"{s}\")", .{ i, reference_metadata_key, reference_metadata_value, StorageReference.message_type, converter.encodingOf(decoded_payload) orelse "none" });
                    }
                    return error.StorageFailed;
                },
            };
        }
    }

    var done = try arena.alloc(bool, refs.len);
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

/// Experimental: the reverse of `storePayloads`: each reference is replaced by the payload
/// its driver retrieves, and other payloads are returned as they are. One `retrieve` call per
/// driver named, in the order the drivers are first named. A reference with `storage` null,
/// one naming no configured driver, one that is codec-encoded (since no codecs are passed
/// here), and one that does not decode are `error.StorageFailed`, logged. Memory comes from
/// `arena`; the list may borrow `payloads`.
pub fn retrievePayloads(storage: ?*const ExternalStorage, arena: Allocator, io: Io, payloads: []const Payload) StorageError![]Payload {
    return retrievePayloadsWithCodecs(&.{}, storage, arena, io, &.{}, payloads) catch |err| switch (err) {
        error.CodecFailed => return error.StorageFailed,
        else => |e| return e,
    };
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
            const resolved = try retrievePayloadsWithCodecs(codecs, storage, arena, io, context, payloads);
            return codec.decodePayloadsWithContext(codecs, arena, io, context, resolved);
        },
        .preserve => return codeNonReferences(codecs, arena, io, context, payloads, false),
    }
}

/// `payloads` with the ones that are not references (plain or codec-encoded) coded by
/// `codecs` (in one call), and the references left as they are, in their places. A reference
/// never reaches a codec here: on the way out it is already stored, and on the way in
/// (`.preserve`) it is kept for tooling.
pub fn codeNonReferences(codecs: []const PayloadCodec, arena: Allocator, io: Io, context: *const Context, payloads: []const Payload, encode: bool) CodecError![]Payload {
    const any_reference = for (payloads) |p| {
        if (isAnyStorageReference(p)) break true;
    } else false;
    if (!any_reference) return if (encode)
        codec.encodePayloadsWithContext(codecs, arena, io, context, payloads)
    else
        codec.decodePayloadsWithContext(codecs, arena, io, context, payloads);
    const out = try arena.dupe(Payload, payloads);
    var plain: std.ArrayList(Payload) = .empty;
    for (payloads) |p| if (!isAnyStorageReference(p)) try plain.append(arena, p);
    if (plain.items.len == 0) return out;
    const coded = if (encode)
        try codec.encodePayloadsWithContext(codecs, arena, io, context, plain.items)
    else
        try codec.decodePayloadsWithContext(codecs, arena, io, context, plain.items);
    var next: usize = 0;
    for (out) |*o| if (!isAnyStorageReference(o.*)) {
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
            entry.* = .{ .key = "i", .value = try arena.print("{d}", .{t.stored.items.len}) };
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
    try testing.expect(std.mem.find(u8, out[1].data, "xxxx") == null);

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

/// Test helper: encodes `plain_ref` with `codecs`, attaches
/// `__temporal_external_storage_reference="true"`, and optionally moves `external_payloads`
/// to the outer payload (matching other SDKs' codec-encoded reference shape).
pub fn testCodecEncodedRef(
    codecs: []const PayloadCodec,
    arena: Allocator,
    io: Io,
    context: *const Context,
    plain_ref: Payload,
    move_external_payloads_to_outer: bool,
) CodecError!Payload {
    var inner = plain_ref;
    if (move_external_payloads_to_outer) inner.external_payloads = .empty;
    var encoded = (try codec.encodePayloadsWithContext(codecs, arena, io, context, &.{inner}))[0];
    var md = try encoded.metadata.clone(arena);
    try md.append(arena, .{ .key = reference_metadata_key, .value = reference_metadata_value });
    encoded.metadata = md;
    if (move_external_payloads_to_outer) encoded.external_payloads = plain_ref.external_payloads;
    return encoded;
}

/// Context-sensitive wrapping codec: serializes each payload whole, reverses its bytes, tags
/// it with `name` and checks `context.namespace` and `context.workflow_id` on decode. Fails
/// with `error.CodecFailed` if handed a plain `StorageReference` on decode.
const ContextWrappingCodec = struct {
    name: []const u8,
    decode_calls: usize = 0,
    last_namespace: []const u8 = "",
    last_workflow_id: []const u8 = "",

    fn codecValue(c: *ContextWrappingCodec) PayloadCodec {
        return .{ .ptr = c, .vtable = &.{ .encodeWithContext = encode, .decodeWithContext = decode } };
    }

    fn encode(ptr: *anyopaque, arena: Allocator, _: Io, context: *const Context, payloads: []const Payload) CodecError![]Payload {
        const c: *ContextWrappingCodec = @ptrCast(@alignCast(ptr));
        const out = try arena.alloc(Payload, payloads.len);
        for (payloads, out) |p, *o| {
            var serialized: Io.Writer.Allocating = .init(arena);
            p.encode(&serialized.writer, arena) catch return error.OutOfMemory;
            std.mem.reverse(u8, serialized.written());
            var wrapped = try converter.payloadWithEncoding(arena, c.name, serialized.written());
            try wrapped.metadata.append(arena, .{ .key = "ctx-ns", .value = try arena.dupe(u8, context.namespace) });
            try wrapped.metadata.append(arena, .{ .key = "ctx-wf", .value = try arena.dupe(u8, context.workflow_id) });
            o.* = wrapped;
        }
        return out;
    }

    fn decode(ptr: *anyopaque, arena: Allocator, _: Io, context: *const Context, payloads: []const Payload) CodecError![]Payload {
        const c: *ContextWrappingCodec = @ptrCast(@alignCast(ptr));
        c.decode_calls += 1;
        c.last_namespace = context.namespace;
        c.last_workflow_id = context.workflow_id;
        const out = try arena.dupe(Payload, payloads);
        for (out) |*p| {
            if (isStorageReference(p.*)) return error.CodecFailed;
            if (!std.mem.eql(u8, converter.encodingOf(p.*) orelse "", c.name)) continue;
            for (p.metadata.items) |m| {
                if (std.mem.eql(u8, m.key, "ctx-ns") and !std.mem.eql(u8, m.value, context.namespace)) return error.CodecFailed;
                if (std.mem.eql(u8, m.key, "ctx-wf") and !std.mem.eql(u8, m.value, context.workflow_id)) return error.CodecFailed;
            }
            const data = try arena.dupe(u8, p.data);
            std.mem.reverse(u8, data);
            var reader: Io.Reader = .fixed(data);
            p.* = Payload.decode(&reader, arena) catch return error.CodecFailed;
        }
        return out;
    }
};

test "codec-encoded storage references decode through multi-codec chain in reverse order with context and preserve outer external_payloads" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    var first: ContextWrappingCodec = .{ .name = "test/first" };
    var second: ContextWrappingCodec = .{ .name = "test/second" };
    const codecs = [_]PayloadCodec{ first.codecValue(), second.codecValue() };
    const ctx: Context = .{ .namespace = "prod", .workflow_id = "wf-codec-ref" };

    // Outbound encodeStoredPayloads writes a plain reference without the metadata marker.
    const plain_refs = try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "secret payload"))});
    try testing.expect(isStorageReference(plain_refs[0]));
    try testing.expect(!hasStorageReferenceMetadata(plain_refs[0]));

    // Build a codec-encoded reference with outer external_payloads and empty inner external_payloads.
    const encoded_ref = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, plain_refs[0], true);
    try testing.expect(!isStorageReference(encoded_ref));
    try testing.expect(hasStorageReferenceMetadata(encoded_ref));
    try testing.expectEqualStrings("test/second", converter.encodingOf(encoded_ref).?);
    try testing.expectEqual(@as(usize, 1), encoded_ref.external_payloads.items.len);

    // Direct decodeEncodedReference preserves outer external_payloads when decoded has none,
    // and keeps decoded external_payloads when decoded already has them.
    const decoded_inner = (try codec.decodePayloadsWithContext(&codecs, a, testing.io, &ctx, &.{encoded_ref}))[0];
    try testing.expectEqual(@as(usize, 0), decoded_inner.external_payloads.items.len);
    const ref_from_outer = try decodeEncodedReference(a, encoded_ref, decoded_inner);
    try testing.expectEqual(plain_refs[0].external_payloads.items[0].size_bytes, @as(i64, @intCast(ref_from_outer.stored_size)));
    var with_own_ext = decoded_inner;
    try with_own_ext.external_payloads.append(a, .{ .size_bytes = 999 });
    const ref_from_inner = try decodeEncodedReference(a, encoded_ref, with_own_ext);
    try testing.expectEqual(@as(u64, 999), ref_from_inner.stored_size);

    // Full resolve through decodeStoredPayloads decodes outer ref in reverse chain order with
    // context, retrieves from driver, and decodes retrieved payload in reverse chain order.
    const resolved = try decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &ctx, &.{encoded_ref});
    try testing.expectEqualStrings("secret payload", try textOf(a, resolved[0]));
    try testing.expectEqualStrings("prod", first.last_namespace);
    try testing.expectEqualStrings("wf-codec-ref", first.last_workflow_id);
    try testing.expectEqualStrings("prod", second.last_namespace);
    try testing.expectEqualStrings("wf-codec-ref", second.last_workflow_id);
    try testing.expectEqual(@as(usize, 1), t.retrieve_calls);

    // Context mismatch fails outer codec decode with error.CodecFailed.
    const wrong_ctx: Context = .{ .namespace = "other", .workflow_id = "wf-codec-ref" };
    try testing.expectError(error.CodecFailed, decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &wrong_ctx, &.{encoded_ref}));
}

test "mixed payload list decodes inline, plain ref, marked plain ref, and codec-encoded ref without double-decoding" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    // Non-idempotent wrapping codec (ContextWrappingCodec fails on plain StorageReference and
    // records call counts; double-decoding an inline payload isn't possible either).
    var wrap: ContextWrappingCodec = .{ .name = "test/wrap" };
    const codecs = [_]PayloadCodec{wrap.codecValue()};
    const ctx: Context = .{ .namespace = "ns", .workflow_id = "wf-mix" };

    // Inline coded payload (NOT stored).
    const inline_coded = (try codec.encodePayloadsWithContext(&codecs, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "inline"))}))[0];
    // Plain reference.
    const plain_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "from-plain"))}))[0];
    // Plain reference that ALSO carries __temporal_external_storage_reference="true": must NOT
    // be passed to codecs before retrieval (wrap.decode would return CodecFailed if it were).
    var marked_plain_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "from-marked-plain"))}))[0];
    var md = try marked_plain_ref.metadata.clone(a);
    try md.append(a, .{ .key = reference_metadata_key, .value = reference_metadata_value });
    marked_plain_ref.metadata = md;
    try testing.expect(isStorageReference(marked_plain_ref));
    // Codec-encoded reference.
    const ref_for_encode = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "from-encoded"))}))[0];
    const encoded_ref = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, ref_for_encode, true);

    const mixed = [_]Payload{ inline_coded, plain_ref, encoded_ref, marked_plain_ref };
    const decoded = try decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &ctx, &mixed);
    try testing.expectEqual(@as(usize, 4), decoded.len);
    try testing.expectEqualStrings("inline", try textOf(a, decoded[0]));
    try testing.expectEqualStrings("from-plain", try textOf(a, decoded[1]));
    try testing.expectEqualStrings("from-encoded", try textOf(a, decoded[2]));
    try testing.expectEqualStrings("from-marked-plain", try textOf(a, decoded[3]));
    try testing.expectEqual(@as(usize, 1), t.retrieve_calls);

    // Preserve leaves plain, marked-plain, and codec-encoded refs untouched and decodes inline.
    const preserved = try decodeStoredPayloads(&codecs, &storage, .preserve, a, testing.io, &ctx, &mixed);
    try testing.expectEqual(@as(usize, 1), t.retrieve_calls);
    try testing.expectEqualStrings("inline", try textOf(a, preserved[0]));
    try testing.expectEqualSlices(u8, plain_ref.data, preserved[1].data);
    try testing.expectEqualSlices(u8, encoded_ref.data, preserved[2].data);
    try testing.expectEqualSlices(u8, marked_plain_ref.data, preserved[3].data);

    // Outbound encodeStoredPayloads and storePayloads do NOT re-encode or re-store plain or
    // codec-encoded references.
    const stores_before = t.store_calls;
    const reencoded = try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{ plain_ref, encoded_ref, marked_plain_ref });
    try testing.expectEqual(stores_before, t.store_calls);
    try testing.expectEqualSlices(u8, plain_ref.data, reencoded[0].data);
    try testing.expectEqualSlices(u8, encoded_ref.data, reencoded[1].data);
    try testing.expectEqualSlices(u8, marked_plain_ref.data, reencoded[2].data);
    const restored = try storePayloads(&storage, a, testing.io, &ctx, &.{ plain_ref, encoded_ref, marked_plain_ref });
    try testing.expectEqual(stores_before, t.store_calls);
    try testing.expectEqualSlices(u8, encoded_ref.data, restored[1].data);
}

test "invalid or unconfigured codec-encoded references fail with error.StorageFailed and never recurse" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    var wrap: ContextWrappingCodec = .{ .name = "test/wrap" };
    const codecs = [_]PayloadCodec{wrap.codecValue()};
    const ctx: Context = .{ .namespace = "ns", .workflow_id = "wf" };

    const plain_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "v"))}))[0];
    const encoded_ref = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, plain_ref, true);

    // No storage configured: both plain and codec-encoded refs fail with StorageFailed.
    try testing.expectError(error.StorageFailed, decodeStoredPayloads(&codecs, null, .resolve, a, testing.io, &ctx, &.{plain_ref}));
    try testing.expectError(error.StorageFailed, decodeStoredPayloads(&codecs, null, .resolve, a, testing.io, &ctx, &.{encoded_ref}));
    // With preserve and no storage, codec-encoded ref is kept untouched.
    const kept = try decodeStoredPayloads(&codecs, null, .preserve, a, testing.io, &ctx, &.{encoded_ref});
    try testing.expectEqualSlices(u8, encoded_ref.data, kept[0].data);

    // No codecs configured: marked non-plain payload fails with StorageFailed (both APIs).
    try testing.expectError(error.StorageFailed, decodeStoredPayloads(&.{}, &storage, .resolve, a, testing.io, &ctx, &.{encoded_ref}));
    try testing.expectError(error.StorageFailed, retrievePayloads(&storage, a, testing.io, &.{encoded_ref}));

    // Codec passes it through unchanged (unrecognized encoding) -> StorageFailed.
    var other: ContextWrappingCodec = .{ .name = "test/other" };
    try testing.expectError(error.StorageFailed, decodeStoredPayloads(&.{other.codecValue()}, &storage, .resolve, a, testing.io, &ctx, &.{encoded_ref}));

    // Codec decodes marked payload to a plain json/plain string (not an ExternalStorageReference) -> StorageFailed.
    const not_a_ref = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, try converter.toPayload(a, @as([]const u8, "not a ref")), false);
    try testing.expectError(error.StorageFailed, decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &ctx, &.{not_a_ref}));

    // Double-wrapped codec-encoded reference: decoding outer yields another marked non-plain
    // payload -> must fail with StorageFailed, never recurse.
    const double_wrapped = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, encoded_ref, false);
    try testing.expectError(error.StorageFailed, decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &ctx, &.{double_wrapped}));
    try testing.expectEqual(@as(usize, 0), t.retrieve_calls);
}

test "decodeMessage resolves codec-encoded references in payload lists, header fields, and system Nexus envelopes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    var wrap: ContextWrappingCodec = .{ .name = "test/wrap" };
    const codecs = [_]PayloadCodec{wrap.codecValue()};
    const pipeline: Pipeline = .{ .codecs = &codecs, .storage = &storage };
    const ctx: Context = .{ .namespace = "ns", .workflow_id = "wf", .workflow_type = "Wf" };

    // StartWorkflowExecutionRequest with codec-encoded ref in input and header.
    const stored_arg = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "arg-val"))}))[0];
    const stored_hdr = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "hdr-val"))}))[0];
    const enc_arg = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, stored_arg, true);
    const enc_hdr = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, stored_hdr, true);

    var request: proto.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest = .{ .workflow_id = "wf", .header = .{}, .input = .{} };
    try request.input.?.payloads.append(a, enc_arg);
    try request.header.?.fields.append(a, .{ .key = "trace", .value = enc_hdr });
    // Outbound encodeMessage with header_fields skips already-marked references.
    const stores_before = t.store_calls;
    try encodeMessage(@TypeOf(request), &request, pipeline, a, testing.io, &ctx, &.{"trace"});
    try testing.expectEqual(stores_before, t.store_calls);
    try testing.expectEqualSlices(u8, enc_arg.data, request.input.?.payloads.items[0].data);
    try testing.expectEqualSlices(u8, enc_hdr.data, request.header.?.fields.items[0].value.?.data);

    try decodeMessage(@TypeOf(request), &request, pipeline, a, testing.io, &ctx);
    try testing.expectEqualStrings("arg-val", try textOf(a, request.input.?.payloads.items[0]));
    try testing.expectEqualStrings("hdr-val", try textOf(a, request.header.?.fields.items[0].value.?));

    // System Nexus envelope carrying codec-encoded refs in its inner input and header.
    const target_ctx: Context = .{ .namespace = "target-ns", .workflow_id = "target", .workflow_type = "Target" };
    const sys_arg_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &target_ctx, &.{try converter.toPayload(a, @as([]const u8, "sys-arg"))}))[0];
    const sys_hdr_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &target_ctx, &.{try converter.toPayload(a, @as([]const u8, "sys-hdr"))}))[0];
    var sws: system.SignalWithStartRequest = .{
        .namespace = "target-ns",
        .workflow_id = "target",
        .workflow_type = .{ .name = "Target" },
        .signal_name = "sig",
        .input = .{},
        .header = .{},
    };
    try sws.input.?.payloads.append(a, try testCodecEncodedRef(&codecs, a, testing.io, &target_ctx, sys_arg_ref, true));
    try sws.header.?.fields.append(a, .{ .key = "trace", .value = try testCodecEncodedRef(&codecs, a, testing.io, &target_ctx, sys_hdr_ref, true) });
    var command: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 1, .input = try system.envelope(a, sws) };
    try decodeMessage(@TypeOf(command), &command, pipeline, a, testing.io, &ctx);
    const decoded_sws = (try system.decode(a, command.input.?)).signal_with_start_request;
    try testing.expectEqualStrings("sys-arg", try textOf(a, decoded_sws.input.?.payloads.items[0]));
    try testing.expectEqualStrings("sys-hdr", try textOf(a, decoded_sws.header.?.fields.items[0].value.?));
}

test "retrievePayloadsWithCodecs strips the storage-reference marker before handing a payload to codecs" {
    // Codec that refuses any payload carrying __temporal_external_storage_reference metadata
    // on decode, matching how CodecHandler without external_storage rejects marked payloads
    // and how an authenticated codec checks exact outer metadata.
    const MarkerRejectingCodec = struct {
        inner: ContextWrappingCodec = .{ .name = "test/strict" },

        fn codecValue(c: *@This()) PayloadCodec {
            return .{ .ptr = c, .vtable = &.{ .encodeWithContext = encode, .decodeWithContext = decode } };
        }

        fn encode(ptr: *anyopaque, arena_: Allocator, io_: Io, context: *const Context, payloads: []const Payload) CodecError![]Payload {
            const c: *@This() = @ptrCast(@alignCast(ptr));
            return c.inner.codecValue().encodeWithContext(arena_, io_, context, payloads);
        }

        fn decode(ptr: *anyopaque, arena_: Allocator, io_: Io, context: *const Context, payloads: []const Payload) CodecError![]Payload {
            const c: *@This() = @ptrCast(@alignCast(ptr));
            for (payloads) |p| {
                for (p.metadata.items) |m| {
                    if (std.mem.eql(u8, m.key, reference_metadata_key)) return error.CodecFailed;
                }
            }
            return c.inner.codecValue().decodeWithContext(arena_, io_, context, payloads);
        }
    };

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    var strict: MarkerRejectingCodec = .{};
    const codecs = [_]PayloadCodec{strict.codecValue()};
    const ctx: Context = .{ .namespace = "ns", .workflow_id = "wf-strip" };

    const plain_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "secret"))}))[0];
    var encoded_ref = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, plain_ref, true);
    // Add an earlier overridden marker entry to verify all entries with the marker key are stripped.
    var md: std.ArrayList(Payload.MetadataEntry) = .empty;
    try md.append(a, .{ .key = reference_metadata_key, .value = "false" });
    try md.appendSlice(a, encoded_ref.metadata.items);
    encoded_ref.metadata = md;
    const orig_md_len = encoded_ref.metadata.items.len;

    const resolved = try decodeStoredPayloads(&codecs, &storage, .resolve, a, testing.io, &ctx, &.{encoded_ref});
    try testing.expectEqualStrings("secret", try textOf(a, resolved[0]));
    // Caller's input payload metadata was not mutated.
    try testing.expectEqual(orig_md_len, encoded_ref.metadata.items.len);
    try testing.expect(hasStorageReferenceMetadata(encoded_ref));
}

test "storedMessage traverses OnCompleteRequest inner payloads and leaves outer envelope and OnCompleteResponse unstored" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: TestDriver = .{ .arena = a };
    const storage: ExternalStorage = .{ .drivers = &.{t.driver()}, .payload_size_threshold = 0 };
    var wrap: ContextWrappingCodec = .{ .name = "test/wrap" };
    const codecs = [_]PayloadCodec{wrap.codecValue()};
    const pipeline: Pipeline = .{ .codecs = &codecs, .storage = &storage };
    const ctx: Context = .{
        .namespace = "cb-ns",
        .workflow_id = "cb-wf",
        .nexus = .{ .endpoint = "ep", .service = "cb-svc", .operation = "on-complete" },
    };

    // Success variant with source_context.
    const success_env = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "src-ctx")),
        .result = .{ .success = try converter.toPayload(a, @as([]const u8, "op-result")) },
    });
    var cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 1, .input = success_env };
    try encodeMessage(@TypeOf(cmd), &cmd, pipeline, a, testing.io, &ctx, &.{});
    try testing.expect(system.isMarked(cmd.input.?));
    try testing.expect(!isStorageReference(cmd.input.?));
    const stored_req = (try system.decode(a, cmd.input.?)).on_complete_request;
    try testing.expect(isStorageReference(stored_req.source_context.?));
    try testing.expect(isStorageReference(stored_req.result.?.success));

    try decodeMessage(@TypeOf(cmd), &cmd, pipeline, a, testing.io, &ctx);
    try testing.expect(system.isMarked(cmd.input.?));
    const decoded_req = (try system.decode(a, cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("src-ctx", try textOf(a, decoded_req.source_context.?));
    try testing.expectEqualStrings("op-result", try textOf(a, decoded_req.result.?.success));
    try testing.expectEqualStrings("cb-ns", wrap.last_namespace);
    try testing.expectEqualStrings("cb-wf", wrap.last_workflow_id);

    // Failure variant with details and encoded_attributes.
    var details: proto.temporal.api.common.v1.Payloads = .{};
    try details.payloads.append(a, try converter.toPayload(a, @as([]const u8, "fail-detail")));
    const failure_env = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try converter.toPayload(a, @as([]const u8, "fail-ctx")),
        .result = .{ .failure = .{
            .message = "boom",
            .encoded_attributes = try converter.toPayload(a, @as([]const u8, "fail-attrs")),
            .failure_info = .{ .application_failure_info = .{ .type = "Err", .details = details } },
        } },
    });
    var fail_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 2, .input = failure_env };
    try encodeMessage(@TypeOf(fail_cmd), &fail_cmd, pipeline, a, testing.io, &ctx, &.{});
    try testing.expect(system.isMarked(fail_cmd.input.?));
    try testing.expect(!isStorageReference(fail_cmd.input.?));
    const stored_fail = (try system.decode(a, fail_cmd.input.?)).on_complete_request;
    try testing.expect(isStorageReference(stored_fail.source_context.?));
    try testing.expect(isStorageReference(stored_fail.result.?.failure.encoded_attributes.?));
    try testing.expect(isStorageReference(stored_fail.result.?.failure.failure_info.?.application_failure_info.details.?.payloads.items[0]));

    try decodeMessage(@TypeOf(fail_cmd), &fail_cmd, pipeline, a, testing.io, &ctx);
    const decoded_fail = (try system.decode(a, fail_cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("fail-ctx", try textOf(a, decoded_fail.source_context.?));
    try testing.expectEqualStrings("fail-attrs", try textOf(a, decoded_fail.result.?.failure.encoded_attributes.?));
    try testing.expectEqualStrings("fail-detail", try textOf(a, decoded_fail.result.?.failure.failure_info.?.application_failure_info.details.?.payloads.items[0]));

    // OnCompleteResponse is never coded or stored by storedMessage.
    const stores_before = t.store_calls;
    const retrieves_before = t.retrieve_calls;
    const decodes_before = wrap.decode_calls;
    const resp_env = try system.envelope(a, system.OnCompleteResponse{});
    var activation: proto.coresdk.workflow_activation.WorkflowActivation = .{ .run_id = "run" };
    try activation.jobs.append(a, .{ .variant = .{ .resolve_nexus_operation = .{ .seq = 3, .result = .{ .status = .{ .completed = resp_env } } } } });
    try encodeMessage(@TypeOf(activation), &activation, pipeline, a, testing.io, &ctx, &.{});
    try testing.expectEqual(stores_before, t.store_calls);
    const encoded_resp = activation.jobs.items[0].variant.?.resolve_nexus_operation.result.?.status.?.completed;
    try testing.expect(system.isMarked(encoded_resp));
    try testing.expect(!isStorageReference(encoded_resp));
    try testing.expectEqualSlices(u8, resp_env.data, encoded_resp.data);

    try decodeMessage(@TypeOf(activation), &activation, pipeline, a, testing.io, &ctx);
    try testing.expectEqual(retrieves_before, t.retrieve_calls);
    try testing.expectEqual(decodes_before, wrap.decode_calls);
    const decoded_resp = activation.jobs.items[0].variant.?.resolve_nexus_operation.result.?.status.?.completed;
    try testing.expect(system.isMarked(decoded_resp));
    try testing.expectEqualSlices(u8, resp_env.data, decoded_resp.data);

    // Codec-encoded storage references inside OnCompleteRequest resolve through decodeMessage.
    const ctx_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "enc-ctx"))}))[0];
    const res_ref = (try encodeStoredPayloads(&codecs, &storage, a, testing.io, &ctx, &.{try converter.toPayload(a, @as([]const u8, "enc-res"))}))[0];
    var enc_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 4, .input = try system.envelope(a, system.OnCompleteRequest{
        .source_context = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, ctx_ref, true),
        .result = .{ .success = try testCodecEncodedRef(&codecs, a, testing.io, &ctx, res_ref, true) },
    }) };
    try decodeMessage(@TypeOf(enc_cmd), &enc_cmd, pipeline, a, testing.io, &ctx);
    const decoded_enc = (try system.decode(a, enc_cmd.input.?)).on_complete_request;
    try testing.expectEqualStrings("enc-ctx", try textOf(a, decoded_enc.source_context.?));
    try testing.expectEqualStrings("enc-res", try textOf(a, decoded_enc.result.?.success));

    // Deeply nested OnCompleteRequest fails with error.CodecFailed under storedMessage too.
    var nested = try converter.toPayload(a, @as([]const u8, "leaf"));
    for (0..9) |_| {
        nested = try system.envelope(a, system.OnCompleteRequest{ .result = .{ .success = nested } });
    }
    var deep_cmd: proto.coresdk.workflow_commands.ScheduleNexusOperation = .{ .seq = 5, .input = nested };
    try testing.expectError(error.CodecFailed, encodeMessage(@TypeOf(deep_cmd), &deep_cmd, pipeline, a, testing.io, &ctx, &.{}));
    try testing.expectError(error.CodecFailed, decodeMessage(@TypeOf(deep_cmd), &deep_cmd, pipeline, a, testing.io, &ctx));
}
