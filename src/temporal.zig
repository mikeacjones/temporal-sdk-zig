//! Temporal SDK for Zig, built on the Temporal Rust core (sdk-core).

/// Connecting to a Temporal server, starting and driving workflows, schedules, and deployments.
pub const client = @import("client.zig");
/// Polling a task queue and running registered workflows, activities, and Nexus services.
pub const worker = @import("worker.zig");
/// Defining workflows, deterministic I/O, activities, timers, signals, queries, and updates.
pub const workflow = @import("workflow.zig");
/// Defining activities, heartbeating, cancellation, and asynchronous completion.
pub const activity = @import("activity.zig");
/// Nexus service contracts, operation handlers, and workflow callers.
pub const nexus = @import("nexus.zig");
/// Payload conversion, codecs, external payload storage, failure converters, and headers.
pub const converter = @import("converter.zig");
/// Context propagation of typed values across workflow, activity, and Nexus headers.
pub const propagation = @import("propagation.zig");
/// Runtime hooks around client, workflow, activity, and Nexus calls.
pub const interceptor = @import("interceptor.zig");
/// Spans around client calls and worker runs, for a tracing backend the caller supplies.
pub const tracing = @import("tracing.zig");
/// Typed search attributes for workflow visibility queries.
pub const search_attributes = @import("search_attributes.zig");
/// Temporal failures, application failures, and inspecting failure cause chains.
pub const failure = @import("failure.zig");
/// Structured loggers handed to workflow and activity code, and log sinks.
pub const log = @import("log.zig");
/// Workflow history types and ProtoJSON decoding.
pub const history = @import("history.zig");
/// ProtoJSON of generated protobuf messages, as Temporal's CLI, Web UI and codec servers
/// write and read it.
pub const protojson = @import("protojson.zig");
/// Metrics exporters (Prometheus, OpenTelemetry, or custom handlers) and instruments.
pub const metrics = @import("metrics.zig");
/// Defining and configuring Temporal schedules.
pub const schedule = @import("schedule.zig");
/// Worker Deployments, versioning, and routing configuration.
pub const deployment = @import("deployment.zig");
/// A plugin of clients and workers: hooks that configure them and wrap worker runs.
pub const Plugin = @import("Plugin.zig");
/// Re-export of `failure.Failure`, the wire protobuf failure message.
pub const Failure = failure.Failure;
/// Re-export of `converter.Header`, the map of named payloads carried on calls.
pub const Header = converter.Header;
/// Local dev and time-skipping test servers, workflow and activity environments, recorders, and replay.
pub const testing = @import("testing.zig");

/// Generated protobuf types for the Temporal API and the sdk-core interface.
pub const proto = @import("proto.zig");

const bridge = @import("bridge.zig");

/// SDK version reported to the server and recorded as `sdkVersion` in workflow histories:
/// build.zig.zon's `.version`, which build.zig passes in as a build option.
pub const version: []const u8 = @import("build_options").version;

test "version is build.zig.zon's .version" {
    const std = @import("std");
    try std.testing.expectEqualStrings(@import("build_options").version, version);
    _ = try std.SemanticVersion.parse(version);
    try std.testing.expect(!std.mem.eql(u8, "0.0.0", version));
}

test {
    @import("std").testing.refAllDecls(@This());
    _ = bridge;
    _ = @import("proto_test.zig");
    _ = @import("propagation_test.zig");
    _ = @import("interceptor_test.zig");
    _ = @import("tracing_test.zig");
    _ = @import("metrics_test.zig");
    _ = @import("client_tls_test.zig");
    _ = @import("client_namespace_test.zig");
    _ = @import("client_rpc_options_test.zig");
    _ = @import("client_service_test.zig");
    _ = @import("client_cloud_operations_test.zig");
    _ = @import("client_activity_operations_test.zig");
    _ = @import("client_time_skipping_test.zig");
    _ = @import("client_test.zig");
    _ = @import("plugin_test.zig");
    _ = @import("nexus_test.zig");
    _ = @import("nexus_dynamic_test.zig");
    _ = @import("failure_test.zig");
    _ = @import("debug_info_lock.zig");
    _ = @import("converter_context_test.zig");
    _ = @import("failure_converter_test.zig");
    _ = @import("workflow_api_test.zig");
    _ = @import("payload_limits_test.zig");
    _ = @import("workflow/stack_trace_test.zig");
    _ = @import("workflow/instance_test.zig");
    _ = @import("workflow/eviction_property_test.zig");
    _ = @import("testing/time_lock_property_test.zig");
    _ = @import("testing/time_skipper_test.zig");
    _ = @import("testing/time_skipping_v2_test.zig");
    _ = @import("worker/activity_runner_test.zig");
    _ = @import("workflow/call_sites.zig");
    _ = @import("workflow/sorted_map.zig");
}
