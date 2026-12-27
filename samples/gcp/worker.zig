//! Runs the GCP Cloud Run worker pool sample via `temporal_gcp_cloudrun.run`.
//!
//! Loads client connection settings from Temporal envconfig (`TEMPORAL_*` /
//! `TEMPORAL_CONFIG_FILE`), attaches Cloud Run identity resolution (`IdPlugin`), applies
//! Cloud Run's 8s/10s graceful shutdown defaults, and drains cleanly on `SIGTERM`/`SIGINT`.

const std = @import("std");
const cloudrun = @import("temporal_gcp_cloudrun");
const gcp = @import("gcp.zig");

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;

    cloudrun.run(gpa, io, gcp.runnerOptions(init.environ_map)) catch |err| {
        std.log.err("Cloud Run worker failed on task queue {s}: {t}", .{ gcp.task_queue, err });
        std.process.exit(1);
    };
}
