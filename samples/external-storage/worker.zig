//! Runs the external-storage worker with `temporal_s3driver` configured in
//! `client.Options.external_storage`.
//!
//! Usage: worker [bind-address]
//!
//! Unless `S3_ENDPOINT` is set in the environment, starts the embedded in-memory SigV4 S3
//! mock on `bind-address` (default `127.0.0.1:19467`) and shuts down both the worker and the
//! mock server cleanly on `SIGTERM`/`SIGINT`.

const std = @import("std");
const temporal = @import("temporal");
const sample = @import("external_storage.zig");
const mock_s3 = @import("mock_s3.zig");

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();

    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const bind_arg = args.next() orelse sample.default_bind_address;

    const env_endpoint = sample.nonEmpty(init.environ_map, "S3_ENDPOINT");
    const base_config = sample.StorageConfig.fromEnv(init.environ_map, env_endpoint orelse "");

    var mock: ?*mock_s3.MockS3Server = null;
    defer if (mock) |m| m.stop();

    const endpoint = if (env_endpoint) |ep| blk: {
        std.log.info("Using external S3 endpoint {s} (bucket={s})", .{ ep, base_config.bucket });
        break :blk ep;
    } else blk: {
        const bind_addr = sample.parseBindAddress(bind_arg) catch |err| {
            std.log.err("Invalid mock S3 bind address \"{s}\": {t} (expected host:port such as {s})", .{
                bind_arg,
                err,
                sample.default_bind_address,
            });
            std.process.exit(1);
        };
        const server = mock_s3.MockS3Server.start(gpa, io, bind_addr, .{
            .access_key_id = base_config.access_key_id,
            .secret_access_key = base_config.secret_access_key,
            .region = base_config.region,
            .session_token = base_config.session_token,
        }) catch |err| {
            std.log.err("Unable to start embedded mock S3 server on {s}: {t}", .{ bind_arg, err });
            std.process.exit(1);
        };
        mock = server;
        const colon = std.mem.findScalarLast(u8, bind_arg, ':') orelse bind_arg.len;
        const raw_host = bind_arg[0..colon];
        const client_host = if (std.mem.eql(u8, raw_host, "0.0.0.0")) "127.0.0.1" else raw_host;
        const url = try arena.print("http://{s}:{d}", .{ client_host, server.port() });
        std.log.info("Serving embedded mock S3 on {s} (bucket={s})", .{ url, base_config.bucket });
        break :blk url;
    };

    var config = base_config;
    config.endpoint = endpoint;

    var s3_driver = sample.initDriver(gpa, io, config) catch |err| {
        std.log.err("Unable to initialize temporal_s3driver for endpoint {s}: {t}", .{ endpoint, err });
        std.process.exit(1);
    };
    defer s3_driver.deinit();

    const drivers = [_]temporal.converter.StorageDriver{s3_driver.driver()};

    var options = try temporal.client.loadDefaultOptions(arena);
    options.external_storage = sample.externalStorage(&drivers);
    var client = temporal.client.Client.connect(gpa, io, options) catch |err| {
        std.log.err("Unable to create Temporal client: {t}", .{err});
        std.process.exit(1);
    };
    defer client.close();

    var w = temporal.worker.Worker.init(gpa, io, &client, sample.task_queue, .{}) catch |err| {
        std.log.err("Unable to initialize worker on task queue {s}: {t}", .{ sample.task_queue, err });
        std.process.exit(1);
    };
    defer w.deinit();

    try w.registerWorkflow(sample.LargePayloadWorkflow);
    try w.registerActivity(sample.ProcessLargePayload);

    w.runUntilSignal() catch |err| {
        std.log.err("Worker stopped with error on task queue {s}: {t}", .{ sample.task_queue, err });
        std.process.exit(1);
    };
}
