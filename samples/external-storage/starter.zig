//! Starts `LargePayloadWorkflow` with a large payload (above threshold, offloaded to S3)
//! and a small tag (below threshold, kept inline), verifies the transformed large result,
//! and inspects the closed workflow history with a plain client (without external storage)
//! to verify that only the large payloads were stored as `aws.s3driver` references.
//!
//! Usage: starter [s3-address]
//!
//! Uses `S3_ENDPOINT` when set; otherwise waits briefly for the worker's embedded mock S3
//! server on `s3-address` (default `127.0.0.1:19467`) before starting the workflow.

const std = @import("std");
const temporal = @import("temporal");
const sample = @import("external_storage.zig");

const Io = std.Io;
const readiness_timeout: Io.Duration = .fromSeconds(15);

const WaitError = Io.net.IpAddress.ConnectError || Io.Cancelable || error{EndpointNotReady};

fn waitForEndpoint(io: Io, address: Io.net.IpAddress, timeout: Io.Duration) WaitError!void {
    const deadline = Io.Timestamp.now(io, .awake).addDuration(timeout);
    var retry_ms: i64 = 10;
    while (true) {
        const stream = address.connect(io, .{ .mode = .stream }) catch |err| switch (err) {
            error.ConnectionRefused => {
                if (Io.Timestamp.now(io, .awake).durationTo(deadline).nanoseconds <= 0) {
                    return error.EndpointNotReady;
                }
                try io.sleep(.fromMilliseconds(retry_ms), .awake);
                retry_ms = @min(retry_ms * 2, 100);
                continue;
            },
            else => return err,
        };
        stream.close(io);
        return;
    }
}

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();

    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const endpoint_arg = args.next() orelse sample.default_bind_address;

    const endpoint = if (sample.nonEmpty(init.environ_map, "S3_ENDPOINT")) |ep|
        ep
    else if (std.mem.startsWith(u8, endpoint_arg, "http://") or std.mem.startsWith(u8, endpoint_arg, "https://"))
        endpoint_arg
    else blk: {
        const addr = sample.parseBindAddress(endpoint_arg) catch |err| {
            std.log.err("Invalid S3 endpoint address \"{s}\": {t} (expected host:port such as {s} or http(s):// URL)", .{
                endpoint_arg,
                err,
                sample.default_bind_address,
            });
            std.process.exit(1);
        };
        waitForEndpoint(io, addr, readiness_timeout) catch |err| {
            std.log.err("Worker embedded S3 mock at {s} did not become ready within 15s: {t}", .{ endpoint_arg, err });
            std.process.exit(1);
        };
        break :blk try arena.print("http://{s}", .{endpoint_arg});
    };

    const config = sample.StorageConfig.fromEnv(init.environ_map, endpoint);
    var s3_driver = sample.initDriver(gpa, io, config) catch |err| {
        std.log.err("Unable to initialize temporal_s3driver for endpoint {s}: {t}", .{ endpoint, err });
        std.process.exit(1);
    };
    defer s3_driver.deinit();

    const drivers = [_]temporal.converter.StorageDriver{s3_driver.driver()};

    var options = try temporal.client.loadDefaultOptions(arena);
    options.external_storage = sample.externalStorage(&drivers);
    var client = temporal.client.Client.connect(gpa, io, options) catch |err| {
        std.log.err("Unable to create Temporal client with external storage: {t}", .{err});
        std.process.exit(1);
    };
    defer client.close();

    const large_payload = try sample.makeLargePayload(arena, sample.sample_large_payload_size);
    const expected_result = try sample.transformPayload(arena, large_payload, sample.sample_small_tag);

    var run = client.executeWorkflow(sample.LargePayloadWorkflow, .{
        .id = sample.workflow_id,
        .task_queue = sample.task_queue,
    }, .{ large_payload, sample.sample_small_tag }) catch |err| {
        std.log.err("Unable to execute workflow {s}: {t}", .{ sample.workflow_id, err });
        std.process.exit(1);
    };
    defer run.deinit();
    std.log.info("Started workflow WorkflowID={s} RunID={s}", .{ run.id, run.run_id });

    const result = run.get(arena) catch |err| {
        std.log.err("Unable to get workflow result for {s}: {t}", .{ run.id, err });
        std.process.exit(1);
    };
    if (!std.mem.eql(u8, result, expected_result)) {
        std.log.err(
            "Workflow result mismatch for {s}: expected {d} bytes, got {d} bytes",
            .{ run.id, expected_result.len, result.len },
        );
        std.process.exit(1);
    }
    std.log.info("Workflow completed with verified large payload ({d} bytes)", .{result.len});

    // Fetch raw workflow history with a plain client (no external_storage) to verify what
    // Temporal stored on the server.
    var plain_client = temporal.client.Client.connect(gpa, io, try temporal.client.loadDefaultOptions(arena)) catch |err| {
        std.log.err("Unable to create plain Temporal client for history inspection: {t}", .{err});
        std.process.exit(1);
    };
    defer plain_client.close();

    const history = plain_client.fetchHistory(arena, run.id, run.run_id) catch |err| {
        std.log.err("Unable to fetch workflow history for {s}: {t}", .{ run.id, err });
        std.process.exit(1);
    };

    const inspection = sample.inspectHistory(arena, history, config.bucket, sample.sample_small_tag) catch |err| {
        switch (err) {
            error.LargeInputNotOffloaded => std.log.err(
                "Workflow {s}: large input payload was not offloaded to an ExternalStorageReference in history (threshold={d} bytes)",
                .{ run.id, sample.payload_size_threshold },
            ),
            error.SmallInputUnexpectedlyOffloaded => std.log.err(
                "Workflow {s}: small input payload was unexpectedly offloaded to an ExternalStorageReference in history (threshold={d} bytes)",
                .{ run.id, sample.payload_size_threshold },
            ),
            error.LargeResultNotOffloaded => std.log.err(
                "Workflow {s}: large workflow result was not offloaded to an ExternalStorageReference in history (threshold={d} bytes)",
                .{ run.id, sample.payload_size_threshold },
            ),
            else => std.log.err(
                "Workflow history external-storage verification failed for {s} (bucket={s}): {t}",
                .{ run.id, config.bucket, err },
            ),
        }
        std.process.exit(1);
    };

    std.log.info(
        "History large input offloaded: driver={s} bucket={s} hash_algorithm={s} stored_size={d} key={s}",
        .{
            inspection.large_input.driver_name,
            inspection.large_input.bucket,
            inspection.large_input.hash_algorithm,
            inspection.large_input.stored_size,
            inspection.large_input.key,
        },
    );
    std.log.info(
        "History small input remained inline: encoding={s} value={s}",
        .{ inspection.small_input_encoding, inspection.small_input_value },
    );
    std.log.info(
        "History large result offloaded: driver={s} bucket={s} hash_algorithm={s} stored_size={d}",
        .{
            inspection.large_result.driver_name,
            inspection.large_result.bucket,
            inspection.large_result.hash_algorithm,
            inspection.large_result.stored_size,
        },
    );
}
