//! Workflow streams: a durable, append-only pub/sub log inside a workflow. Publishers
//! outside the workflow append batches by signal, workflow code appends directly,
//! subscribers long-poll by update from an offset, and a query reads the end offset. The
//! log can be truncated and carried across continue-as-new. The handler names, failure
//! types and JSON are the cross-language workflow streams protocol, so publishers and
//! subscribers written with other Temporal SDKs' workflow streams packages interoperate.
//!
//! In the workflow, create the stream before the workflow function first blocks:
//!
//!     fn order(ctx: *temporal.workflow.Context, input: OrderInput) !void {
//!         const stream = try workflowstreams.WorkflowStream.init(ctx, input.stream_state);
//!         const status = try stream.topic("status");
//!         try status.publish("charged");
//!         ...
//!     }
//!
//! Outside it, publish and subscribe through a `Client`:
//!
//!     const streams = try workflowstreams.Client.init(&client, "order-1", .{});
//!     defer streams.deinit();
//!     try streams.topic("progress").publish(@as(u32, 40), false);
//!     try streams.close();
//!     var sub = try streams.subscribe(.{ .topics = &.{"status"} });
//!     defer sub.deinit();
//!     while (try sub.next()) |item| {
//!         const text = try temporal.converter.fromPayload([]const u8, arena, item.data);
//!         ...
//!     }
//!
//! Each item's data is a `converter.Payload`, carried on the wire as base64 of the encoded
//! protobuf message. Payload codecs run once on the signal or update that carries a batch,
//! not on each item.

const types = @import("types.zig");
const codec = @import("codec.zig");
const workflow_side = @import("workflow.zig");
const client_side = @import("client.zig");

pub const publish_signal_name = types.publish_signal_name;
pub const poll_update_name = types.poll_update_name;
pub const offset_query_name = types.offset_query_name;
pub const error_type_truncated_offset = types.error_type_truncated_offset;
pub const error_type_truncate_out_of_range = types.error_type_truncate_out_of_range;
pub const error_type_stream_draining = types.error_type_stream_draining;
pub const default_publisher_ttl = types.default_publisher_ttl;
pub const PublishSignal = types.PublishSignal;
pub const PollUpdate = types.PollUpdate;
pub const OffsetQuery = types.OffsetQuery;

pub const PublishEntry = types.PublishEntry;
pub const PublishInput = types.PublishInput;
pub const PollInput = types.PollInput;
pub const WireItem = types.WireItem;
pub const PollResult = types.PollResult;
pub const WorkflowStreamState = types.WorkflowStreamState;

pub const encodePayloadWire = codec.encodePayloadWire;
pub const DecodeWireError = codec.DecodeWireError;
pub const decodePayloadWire = codec.decodePayloadWire;

pub const WorkflowStream = workflow_side.WorkflowStream;
pub const WorkflowTopicHandle = workflow_side.WorkflowTopicHandle;

pub const Options = client_side.Options;
pub const SubscribeOptions = client_side.SubscribeOptions;
pub const WorkflowStreamItem = client_side.WorkflowStreamItem;
pub const Client = client_side.Client;
pub const TopicHandle = client_side.TopicHandle;
pub const Subscription = client_side.Subscription;

test {
    _ = @import("codec_test.zig");
    _ = @import("golden_test.zig");
    _ = @import("client_test.zig");
    _ = @import("subscribe_test.zig");
    _ = @import("workflow_test.zig");
}
