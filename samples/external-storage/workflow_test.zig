//! Tests for the external payload storage sample: `ProcessLargePayload`, `LargePayloadWorkflow`
//! with `temporal_s3driver` against the embedded `MockS3Server` on an ephemeral port, SigV4
//! signature enforcement, and history reference inspection (both positive and negative cases).

const std = @import("std");
const temporal = @import("temporal");
const s3 = @import("temporal_s3driver");
const sample = @import("external_storage.zig");
const mock_s3 = @import("mock_s3.zig");

const testing = std.testing;
const converter = temporal.converter;
const History = temporal.history.History;
const HistoryEvent = temporal.proto.temporal.api.history.v1.HistoryEvent;

test "ProcessLargePayload activity transforms large payload with tag" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const large_payload = try sample.makeLargePayload(arena, sample.sample_large_payload_size);
    const expected = try sample.transformPayload(arena, large_payload, sample.sample_small_tag);

    var env: temporal.testing.ActivityEnvironment = .init(testing.io);
    const result = try env.executeActivity(sample.ProcessLargePayload, .{ large_payload, sample.sample_small_tag }, arena);
    try testing.expectEqualStrings(expected, result);
}

test "LargePayloadWorkflow offloads large payloads to mock S3 and keeps small payload inline" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const bind_addr = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    const mock = try mock_s3.MockS3Server.start(testing.allocator, testing.io, bind_addr, .{
        .access_key_id = sample.default_access_key_id,
        .secret_access_key = sample.default_secret_access_key,
        .region = sample.default_region,
    });
    defer mock.stop();

    const endpoint = try mock.endpointUrl(arena);
    var s3_driver = try sample.initDriver(testing.allocator, testing.io, .{
        .endpoint = endpoint,
    });
    defer s3_driver.deinit();

    const drivers = [_]converter.StorageDriver{s3_driver.driver()};
    const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .external_storage = sample.externalStorage(&drivers),
    });
    defer env.deinit();
    try env.registerWorkflow(sample.LargePayloadWorkflow);
    try env.registerActivity(sample.ProcessLargePayload);

    const large_payload = try sample.makeLargePayload(arena, sample.sample_large_payload_size);
    const expected_result = try sample.transformPayload(arena, large_payload, sample.sample_small_tag);

    var run = try env.startWorkflow(
        sample.LargePayloadWorkflow,
        .{ .task_queue = "" },
        .{ large_payload, sample.sample_small_tag },
    );
    defer run.deinit();

    // Also replays the workflow history using the S3 driver.
    const result = try env.getResult(sample.LargePayloadWorkflow, &run, arena, null);
    try testing.expectEqualStrings(expected_result, result);

    const s = mock.stats();
    try testing.expect(s.objects > 0);
    try testing.expect(s.put_count > 0);
    try testing.expect(s.get_count > 0);
    try testing.expect(s.sig_verified_count > 0);
    try testing.expectEqual(@as(usize, 0), s.sig_failed_count);

    // Fetch raw workflow history with a plain client (no external storage) and inspect it.
    var plain = try temporal.client.Client.connect(testing.allocator, testing.io, env.server.dev.clientOptions());
    defer plain.close();
    const history = try plain.fetchHistory(arena, run.id, run.run_id);

    const inspection = try sample.inspectHistory(arena, history, sample.default_bucket, sample.sample_small_tag);
    try testing.expectEqualStrings(s3.driver_type, inspection.large_input.driver_name);
    try testing.expectEqualStrings(sample.default_bucket, inspection.large_input.bucket);
    try testing.expectEqualStrings("sha256", inspection.large_input.hash_algorithm);
    try testing.expect(inspection.large_input.stored_size >= sample.payload_size_threshold);
    try testing.expect(try mock.hasObject(testing.allocator, inspection.large_input.bucket, inspection.large_input.key));

    try testing.expectEqualStrings("json/plain", inspection.small_input_encoding);
    try testing.expectEqualStrings(sample.sample_small_tag, inspection.small_input_value);

    try testing.expectEqualStrings(s3.driver_type, inspection.large_result.driver_name);
    try testing.expectEqualStrings(sample.default_bucket, inspection.large_result.bucket);
    try testing.expectEqualStrings("sha256", inspection.large_result.hash_algorithm);
    try testing.expect(inspection.large_result.stored_size >= sample.payload_size_threshold);
    try testing.expect(try mock.hasObject(testing.allocator, inspection.large_result.bucket, inspection.large_result.key));
}

test "MockS3Server rejects unsigned HTTP requests with 403 Forbidden" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const bind_addr = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    const mock = try mock_s3.MockS3Server.start(testing.allocator, testing.io, bind_addr, .{
        .access_key_id = sample.default_access_key_id,
        .secret_access_key = sample.default_secret_access_key,
        .region = sample.default_region,
    });
    defer mock.stop();

    const url = try arena.print("http://127.0.0.1:{d}/{s}/unsigned-key", .{ mock.port(), sample.default_bucket });
    var http_client: std.http.Client = .{ .allocator = testing.allocator, .io = testing.io };
    defer http_client.deinit();

    var body: std.Io.Writer.Allocating = .init(arena);
    const resp = try http_client.fetch(.{
        .location = .{ .url = url },
        .method = .GET,
        .response_writer = &body.writer,
    });
    try testing.expectEqual(std.http.Status.forbidden, resp.status);
    try testing.expectEqual(@as(usize, 1), mock.stats().sig_failed_count);
    try testing.expectEqual(@as(usize, 0), mock.stats().sig_verified_count);
}

fn makeSyntheticHistory(
    arena: std.mem.Allocator,
    first_input: converter.Payload,
    second_input: converter.Payload,
    result_payload: converter.Payload,
) error{OutOfMemory}!History {
    var history: History = .{};

    var in_payloads: converter.Payloads = .{};
    try in_payloads.payloads.append(arena, first_input);
    try in_payloads.payloads.append(arena, second_input);
    try history.events.append(arena, HistoryEvent{
        .attributes = .{ .workflow_execution_started_event_attributes = .{
            .input = in_payloads,
        } },
    });

    var res_payloads: converter.Payloads = .{};
    try res_payloads.payloads.append(arena, result_payload);
    try history.events.append(arena, HistoryEvent{
        .attributes = .{ .workflow_execution_completed_event_attributes = .{
            .result = res_payloads,
        } },
    });

    return history;
}

fn makeValidReference(arena: std.mem.Allocator, key: []const u8) error{OutOfMemory}!converter.Payload {
    const entries = [_]converter.StorageClaim.Entry{
        .{ .key = "bucket", .value = sample.default_bucket },
        .{ .key = "key", .value = key },
        .{ .key = "hash_algorithm", .value = "sha256" },
        .{ .key = "hash_value", .value = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" },
    };
    const ref: converter.StorageReference = .{
        .driver_name = s3.driver_type,
        .claim = .{ .data = &entries },
        .stored_size = sample.sample_large_payload_size,
    };
    return ref.encode(arena);
}

test "inspectHistory rejects non-offloaded large payload and offloaded small payload" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const ref_input = try makeValidReference(arena, "v0/ns/default/input");
    const ref_result = try makeValidReference(arena, "v0/ns/default/result");
    const inline_large = try converter.toPayload(arena, "not-offloaded");
    const inline_small = try converter.toPayload(arena, sample.sample_small_tag);

    // Large input stayed inline -> LargeInputNotOffloaded.
    const h_inline_large = try makeSyntheticHistory(arena, inline_large, inline_small, ref_result);
    try testing.expectError(
        error.LargeInputNotOffloaded,
        sample.inspectHistory(arena, h_inline_large, sample.default_bucket, sample.sample_small_tag),
    );

    // Small input unexpectedly offloaded -> SmallInputUnexpectedlyOffloaded.
    const h_offloaded_small = try makeSyntheticHistory(arena, ref_input, ref_input, ref_result);
    try testing.expectError(
        error.SmallInputUnexpectedlyOffloaded,
        sample.inspectHistory(arena, h_offloaded_small, sample.default_bucket, sample.sample_small_tag),
    );

    // Large result stayed inline -> LargeResultNotOffloaded.
    const h_inline_result = try makeSyntheticHistory(arena, ref_input, inline_small, inline_large);
    try testing.expectError(
        error.LargeResultNotOffloaded,
        sample.inspectHistory(arena, h_inline_result, sample.default_bucket, sample.sample_small_tag),
    );
}
