//! External payload storage sample demonstrating `temporal_s3driver`.
//!
//! Shares the workflow (`LargePayloadWorkflow`), activity (`ProcessLargePayload`), task
//! queue (`"external-storage"`), S3 driver configuration helpers, and workflow history
//! verification across `worker.zig`, `starter.zig`, and `workflow_test.zig`.
//!
//! Payloads at or above `payload_size_threshold` (4096 bytes) are offloaded to S3 and
//! replaced in Temporal history with an `ExternalStorageReference` (`aws.s3driver`), while
//! smaller payloads stay inline.

const std = @import("std");
const temporal = @import("temporal");
const s3 = @import("temporal_s3driver");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const workflow = temporal.workflow;
const activity = temporal.activity;
const converter = temporal.converter;

pub const task_queue = "external-storage";
pub const workflow_id = "external-storage-workflow";
pub const default_bind_address = "127.0.0.1:19467";
pub const default_bucket = "temporal-payloads";
pub const default_region = "us-east-1";
pub const default_access_key_id = "SAMPLEACCESSKEY00001";
pub const default_secret_access_key = "sample-secret-access-key-local-dev-only";

/// Modest threshold so the sample clearly demonstrates offloading large payloads (> 4 KiB)
/// while keeping small metadata payloads inline.
pub const payload_size_threshold: usize = 4096;
pub const sample_large_payload_size: usize = 16 * 1024;
pub const sample_small_tag = "inline-metadata";

pub const StorageConfig = struct {
    endpoint: []const u8,
    bucket: []const u8 = default_bucket,
    region: []const u8 = default_region,
    access_key_id: []const u8 = default_access_key_id,
    secret_access_key: []const u8 = default_secret_access_key,
    session_token: ?[]const u8 = null,

    pub fn fromEnv(env: *const std.process.Environ.Map, endpoint: []const u8) StorageConfig {
        return .{
            .endpoint = endpoint,
            .bucket = nonEmpty(env, "S3_BUCKET") orelse default_bucket,
            .region = nonEmpty(env, "S3_REGION") orelse nonEmpty(env, "AWS_REGION") orelse default_region,
            .access_key_id = nonEmpty(env, "AWS_ACCESS_KEY_ID") orelse default_access_key_id,
            .secret_access_key = nonEmpty(env, "AWS_SECRET_ACCESS_KEY") orelse default_secret_access_key,
            .session_token = nonEmpty(env, "AWS_SESSION_TOKEN"),
        };
    }
};

pub fn nonEmpty(env: *const std.process.Environ.Map, key: []const u8) ?[]const u8 {
    const value = env.get(key) orelse return null;
    return if (value.len > 0) value else null;
}

pub fn initDriver(gpa: Allocator, io: Io, config: StorageConfig) s3.InitError!s3.Driver {
    return s3.Driver.init(gpa, io, .{
        .bucket = .{ .name = config.bucket },
        .region = config.region,
        .endpoint = config.endpoint,
        .force_path_style = true,
        .credentials = .{ .static = .{
            .access_key_id = config.access_key_id,
            .secret_access_key = config.secret_access_key,
            .session_token = config.session_token,
        } },
    });
}

pub fn externalStorage(drivers: []const converter.StorageDriver) converter.ExternalStorage {
    return .{
        .drivers = drivers,
        .payload_size_threshold = payload_size_threshold,
    };
}

/// Parses a `host:port` bind address (supporting `localhost` as `127.0.0.1`).
pub fn parseBindAddress(address: []const u8) error{InvalidAddress}!Io.net.IpAddress {
    const colon = std.mem.findScalarLast(u8, address, ':') orelse return error.InvalidAddress;
    const raw_host = address[0..colon];
    const raw_port = address[colon + 1 ..];
    if (raw_host.len == 0 or raw_port.len == 0) return error.InvalidAddress;
    const port = std.fmt.parseInt(u16, raw_port, 10) catch return error.InvalidAddress;
    const host = if (std.mem.eql(u8, raw_host, "localhost")) "127.0.0.1" else raw_host;
    return Io.net.IpAddress.parse(host, port) catch return error.InvalidAddress;
}

/// Builds a deterministic large ASCII payload of `size` bytes.
pub fn makeLargePayload(allocator: Allocator, size: usize) error{OutOfMemory}![]u8 {
    const pattern = "temporal-external-storage-payload-chunk-0123456789abcdef:";
    const out = try allocator.alloc(u8, size);
    var offset: usize = 0;
    while (offset < out.len) {
        const take = @min(pattern.len, out.len - offset);
        @memcpy(out[offset .. offset + take], pattern[0..take]);
        offset += take;
    }
    return out;
}

/// Deterministic payload transformation run by `ProcessLargePayload` and verified by the
/// starter and tests. Produces a large result (`> large_payload.len`) with an ASCII-uppercased
/// copy of `large_payload` prefixed by `tag`.
pub fn transformPayload(allocator: Allocator, large_payload: []const u8, tag: []const u8) error{OutOfMemory}![]u8 {
    const prefix = try allocator.print("processed[{s};bytes={d}]:", .{ tag, large_payload.len });
    defer allocator.free(prefix);
    const out = try allocator.alloc(u8, prefix.len + large_payload.len);
    @memcpy(out[0..prefix.len], prefix);
    for (large_payload, out[prefix.len..]) |b, *dst| {
        dst.* = std.ascii.toUpper(b);
    }
    return out;
}

fn processLargePayload(ctx: *activity.Context, large_payload: []const u8, tag: []const u8) error{OutOfMemory}![]const u8 {
    ctx.logger().info("ProcessLargePayload", .{ .tag = tag, .bytes = large_payload.len });
    return transformPayload(ctx.allocator(), large_payload, tag);
}

pub const ProcessLargePayload = activity.Def("ProcessLargePayload", processLargePayload);

/// Accepts a large payload (offloaded to S3) and a small tag (kept inline), delegates
/// processing to `ProcessLargePayload`, and returns the large transformed result.
fn largePayloadWorkflow(ctx: *workflow.Context, large_payload: []const u8, tag: []const u8) workflow.ActivityError![]const u8 {
    const logger = ctx.logger();
    logger.info("LargePayloadWorkflow started", .{ .tag = tag, .bytes = large_payload.len });

    const future = ctx.executeActivity(ProcessLargePayload, .{
        .start_to_close_timeout = .fromSeconds(30),
    }, .{ large_payload, tag });
    const result = future.get() catch |err| {
        logger.err("ProcessLargePayload activity failed", .{ .err = err });
        return err;
    };

    logger.info("LargePayloadWorkflow completed", .{ .tag = tag, .result_bytes = result.len });
    return result;
}

pub const LargePayloadWorkflow = workflow.Def("LargePayloadWorkflow", largePayloadWorkflow);

pub const VerifiedReference = struct {
    driver_name: []const u8,
    bucket: []const u8,
    key: []const u8,
    hash_algorithm: []const u8,
    hash_value: []const u8,
    stored_size: u64,
};

pub const HistoryInspection = struct {
    large_input: VerifiedReference,
    small_input_encoding: []const u8,
    small_input_value: []const u8,
    large_result: VerifiedReference,
};

pub const InspectError = error{
    OutOfMemory,
    MissingStartedEvent,
    UnexpectedInputCount,
    LargeInputNotOffloaded,
    InvalidLargeInputReference,
    SmallInputUnexpectedlyOffloaded,
    InvalidSmallInput,
    SmallInputMismatch,
    MissingCompletedEvent,
    UnexpectedResultCount,
    LargeResultNotOffloaded,
    InvalidLargeResultReference,
    UnexpectedDriverName,
    UnexpectedBucket,
    MissingObjectKey,
    UnexpectedHashAlgorithm,
    InvalidHashValue,
};

/// Inspects a workflow history fetched without external storage configured, verifying that:
/// 1. `WorkflowExecutionStarted.input[0]` is a valid `aws.s3driver` `ExternalStorageReference`
///    pointing to `expected_bucket` with a SHA-256 hash.
/// 2. `WorkflowExecutionStarted.input[1]` remained inline (not an `ExternalStorageReference`)
///    and decodes to `expected_small_tag`.
/// 3. `WorkflowExecutionCompleted.result[0]` is also a valid `aws.s3driver` reference.
pub fn inspectHistory(
    arena: Allocator,
    history: temporal.history.History,
    expected_bucket: []const u8,
    expected_small_tag: []const u8,
) InspectError!HistoryInspection {
    var started_inputs: ?[]const converter.Payload = null;
    var completed_results: ?[]const converter.Payload = null;

    for (history.events.items) |event| {
        const attrs = event.attributes orelse continue;
        switch (attrs) {
            .workflow_execution_started_event_attributes => |a| {
                started_inputs = if (a.input) |in| in.payloads.items else &.{};
            },
            .workflow_execution_completed_event_attributes => |a| {
                completed_results = if (a.result) |res| res.payloads.items else &.{};
            },
            else => {},
        }
    }

    const inputs = started_inputs orelse return error.MissingStartedEvent;
    if (inputs.len != 2) return error.UnexpectedInputCount;

    if (!converter.isStorageReference(inputs[0])) return error.LargeInputNotOffloaded;
    const input_ref = converter.StorageReference.decode(arena, inputs[0]) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidPayload => return error.InvalidLargeInputReference,
    };
    const verified_input = try verifyReference(input_ref, expected_bucket);

    if (converter.isStorageReference(inputs[1])) return error.SmallInputUnexpectedlyOffloaded;
    const small_value = converter.fromPayload([]const u8, arena, inputs[1]) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidSmallInput,
    };
    if (!std.mem.eql(u8, small_value, expected_small_tag)) return error.SmallInputMismatch;

    const results = completed_results orelse return error.MissingCompletedEvent;
    if (results.len != 1) return error.UnexpectedResultCount;

    if (!converter.isStorageReference(results[0])) return error.LargeResultNotOffloaded;
    const result_ref = converter.StorageReference.decode(arena, results[0]) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidPayload => return error.InvalidLargeResultReference,
    };
    const verified_result = try verifyReference(result_ref, expected_bucket);

    return .{
        .large_input = verified_input,
        .small_input_encoding = converter.encodingOf(inputs[1]) orelse "(none)",
        .small_input_value = small_value,
        .large_result = verified_result,
    };
}

fn verifyReference(ref: converter.StorageReference, expected_bucket: []const u8) InspectError!VerifiedReference {
    if (!std.mem.eql(u8, ref.driver_name, s3.driver_type)) return error.UnexpectedDriverName;
    const bucket = ref.claim.get("bucket") orelse return error.UnexpectedBucket;
    if (!std.mem.eql(u8, bucket, expected_bucket)) return error.UnexpectedBucket;
    const key = ref.claim.get("key") orelse return error.MissingObjectKey;
    if (key.len == 0) return error.MissingObjectKey;
    const hash_alg = ref.claim.get("hash_algorithm") orelse return error.UnexpectedHashAlgorithm;
    if (!std.mem.eql(u8, hash_alg, "sha256")) return error.UnexpectedHashAlgorithm;
    const hash_val = ref.claim.get("hash_value") orelse return error.InvalidHashValue;
    if (hash_val.len != 64) return error.InvalidHashValue;
    return .{
        .driver_name = ref.driver_name,
        .bucket = bucket,
        .key = key,
        .hash_algorithm = hash_alg,
        .hash_value = hash_val,
        .stored_size = ref.stored_size,
    };
}
