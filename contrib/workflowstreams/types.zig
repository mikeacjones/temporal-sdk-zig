//! The wire protocol of a workflow stream: handler names, failure types, and the JSON
//! types the publish signal, the poll update and continue-as-new carry. Field names and
//! order are the protocol's, so the default converter writes the same JSON as the other
//! implementations of the protocol.

const std = @import("std");
const temporal = @import("temporal");
const workflow = temporal.workflow;
const Allocator = std.mem.Allocator;
const Duration = std.Io.Duration;

pub const publish_signal_name = "__temporal_workflow_stream_publish";
pub const poll_update_name = "__temporal_workflow_stream_poll";
pub const offset_query_name = "__temporal_workflow_stream_offset";

/// The poll update's failure when the requested offset was truncated away (non-retryable).
pub const error_type_truncated_offset = "TruncatedOffset";
/// `WorkflowStream.truncate`'s failure for an offset past the end of the log (non-retryable).
pub const error_type_truncate_out_of_range = "TruncateOutOfRange";
/// The poll update validator's failure while the stream detaches for continue-as-new.
pub const error_type_stream_draining = "StreamDraining";

/// How long `WorkflowStream.continueAsNew` keeps a publisher's dedup state after its last
/// batch.
pub const default_publisher_ttl: Duration = .fromSeconds(15 * 60);

/// The Defs the stream registers; also what a caller without this module's Client sends.
pub const PublishSignal = workflow.SignalDef(publish_signal_name, fn (PublishInput) void);
pub const PollUpdate = workflow.UpdateDef(poll_update_name, fn (PollInput) PollResult);
pub const OffsetQuery = workflow.QueryDef(offset_query_name, fn () i64);

/// The largest estimated poll response, in bytes of `data` and `topic`, before a response
/// stops early with `more_ready`.
pub const max_poll_response_bytes = 1_000_000;

/// One entry of a publish batch. `data` is standard base64 of a protobuf-encoded
/// `temporal.api.common.v1.Payload` (`encodePayloadWire`).
pub const PublishEntry = struct {
    topic: []const u8 = "",
    data: []const u8 = "",

    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!PublishEntry {
        return parseLenient(PublishEntry, a, source, options);
    }
    pub fn jsonParseFromValue(a: Allocator, source: std.json.Value, options: std.json.ParseOptions) std.json.ParseFromValueError!PublishEntry {
        return parseLenientFromValue(PublishEntry, a, source, options);
    }
};

/// The publish signal's argument: a batch, and the dedup key of the publisher that sent it.
/// A batch with a non-empty `publisher_id` whose `sequence` is not above the last one the
/// stream saw from that publisher is dropped.
pub const PublishInput = struct {
    items: []const PublishEntry = &.{},
    publisher_id: []const u8 = "",
    sequence: i64 = 0,

    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!PublishInput {
        return parseLenient(PublishInput, a, source, options);
    }
    pub fn jsonParseFromValue(a: Allocator, source: std.json.Value, options: std.json.ParseOptions) std.json.ParseFromValueError!PublishInput {
        return parseLenientFromValue(PublishInput, a, source, options);
    }
};

/// The poll update's argument. Empty `topics` means every topic; `from_offset` 0 means the
/// oldest item still in the log.
pub const PollInput = struct {
    topics: []const []const u8 = &.{},
    from_offset: i64 = 0,

    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!PollInput {
        return parseLenient(PollInput, a, source, options);
    }
    pub fn jsonParseFromValue(a: Allocator, source: std.json.Value, options: std.json.ParseOptions) std.json.ParseFromValueError!PollInput {
        return parseLenientFromValue(PollInput, a, source, options);
    }
};

/// One item of the log on the wire: `data` as in `PublishEntry`, and its global offset.
pub const WireItem = struct {
    topic: []const u8 = "",
    data: []const u8 = "",
    offset: i64 = 0,

    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!WireItem {
        return parseLenient(WireItem, a, source, options);
    }
    pub fn jsonParseFromValue(a: Allocator, source: std.json.Value, options: std.json.ParseOptions) std.json.ParseFromValueError!WireItem {
        return parseLenientFromValue(WireItem, a, source, options);
    }
};

/// The poll update's result. `more_ready` means the response stopped early to stay under
/// the size limit and `next_offset` is the first item it left out.
pub const PollResult = struct {
    items: []const WireItem = &.{},
    next_offset: i64 = 0,
    more_ready: bool = false,

    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!PollResult {
        return parseLenient(PollResult, a, source, options);
    }
    pub fn jsonParseFromValue(a: Allocator, source: std.json.Value, options: std.json.ParseOptions) std.json.ParseFromValueError!PollResult {
        return parseLenientFromValue(PollResult, a, source, options);
    }
};

/// A stream's state, carried across continue-as-new as a workflow argument or input field
/// of type `?WorkflowStreamState`. Log items carry offset 0: an item's offset is
/// `base_offset` plus its index. `publisher_last_seen` holds workflow time in whole
/// seconds since the Unix epoch.
pub const WorkflowStreamState = struct {
    log: []const WireItem = &.{},
    base_offset: i64 = 0,
    publisher_sequences: std.json.ArrayHashMap(i64) = .{},
    publisher_last_seen: std.json.ArrayHashMap(f64) = .{},

    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!WorkflowStreamState {
        return parseLenient(WorkflowStreamState, a, source, options);
    }
    pub fn jsonParseFromValue(a: Allocator, source: std.json.Value, options: std.json.ParseOptions) std.json.ParseFromValueError!WorkflowStreamState {
        return parseLenientFromValue(WorkflowStreamState, a, source, options);
    }
};

/// Parses `T` from an object in which a missing or `null` field keeps its default (the Go
/// zero value) and an unknown field is ignored, as Go's encoding/json reads it: Go sends
/// nil slices and maps as `null`.
fn parseLenient(comptime T: type, a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!T {
    const value = try std.json.innerParse(std.json.Value, a, source, options);
    return parseLenientFromValue(T, a, value, options);
}

fn parseLenientFromValue(comptime T: type, a: Allocator, source: std.json.Value, options: std.json.ParseOptions) std.json.ParseFromValueError!T {
    if (source != .object) return error.UnexpectedToken;
    var inner = options;
    inner.ignore_unknown_fields = true;
    var result: T = .{};
    const info = @typeInfo(T).@"struct";
    inline for (info.field_names, info.field_types) |name, F| {
        if (source.object.get(name)) |v| {
            if (v != .null) @field(result, name) = try std.json.innerParseFromValue(F, a, v, inner);
        }
    }
    return result;
}
