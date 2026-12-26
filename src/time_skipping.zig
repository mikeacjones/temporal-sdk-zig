//! Experimental: shared pure Time Skipping v2 value types and protobuf conversions for
//! workflows and schedules.

const std = @import("std");
const proto = @import("proto.zig");
const proto_time = @import("proto_time.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const common = proto.temporal.api.common.v1;

/// Experimental: bounded fast-forward target for Time Skipping v2.
pub const FastForwardConfig = struct {
    /// Experimental: client-supplied identifier used to poll for completion via
    /// `PollWorkflowExecutionTimeSkipping` or `DescribeSchedule`. Required alongside `duration`.
    /// Borrowed; the client copies what it sends.
    id: []const u8 = "",
    /// Experimental: positive duration ahead of the execution's current virtual time.
    duration: Io.Duration,

    /// Experimental: encodes this fast-forward configuration to its protobuf message.
    pub fn toProto(c: FastForwardConfig) common.FastForwardConfig {
        return .{
            .id = c.id,
            .duration = proto_time.durationToProto(c.duration),
        };
    }

    /// Experimental: lifts a protobuf `FastForwardConfig`, returning null when
    /// `c.duration == null`. The returned `id` borrows `c.id`.
    pub fn fromProto(c: common.FastForwardConfig) ?FastForwardConfig {
        const duration = proto_time.durationFromProto(c.duration) orelse return null;
        return .{
            .id = c.id,
            .duration = duration,
        };
    }
};

/// Experimental: virtual clock configuration for Time Skipping v2 on a workflow execution or
/// schedule.
pub const TimeSkippingConfig = struct {
    /// Experimental: enables or disables automatic time skipping when no in-flight work is pending.
    enabled: bool = false,
    /// Experimental: optional bounded fast-forward target; once reached, time skipping disables
    /// automatically.
    fast_forward_config: ?FastForwardConfig = null,
    /// Experimental: prevents child workflows (or workflows started by a schedule) from
    /// inheriting `enabled`. Child workflows still inherit the parent's virtual start time.
    disable_propagation: bool = false,
    /// Experimental: maximum skips allowed in one session; 0 uses the server default
    /// (typically 100). Updating this field resets `current_session_skip_count`.
    max_session_skip_count: i32 = 0,

    /// Experimental: encodes this configuration to its protobuf message.
    pub fn toProto(c: TimeSkippingConfig) common.TimeSkippingConfig {
        return .{
            .enabled = c.enabled,
            .fast_forward_config = if (c.fast_forward_config) |ff| ff.toProto() else null,
            .disable_propagation = c.disable_propagation,
            .max_session_skip_count = c.max_session_skip_count,
        };
    }

    /// Experimental: lifts a protobuf `TimeSkippingConfig`. Any `fast_forward_config.id`
    /// borrows `c`.
    pub fn fromProto(c: common.TimeSkippingConfig) TimeSkippingConfig {
        return .{
            .enabled = c.enabled,
            .fast_forward_config = if (c.fast_forward_config) |ff| FastForwardConfig.fromProto(ff) else null,
            .disable_propagation = c.disable_propagation,
            .max_session_skip_count = c.max_session_skip_count,
        };
    }
};

/// Experimental: active or most recent fast-forward state on a Time Skipping v2 execution or
/// schedule.
pub const TimeSkippingFastForwardInfo = struct {
    /// Experimental: requested fast-forward duration, if reported by the server.
    fast_forward_duration: ?Io.Duration = null,
    /// Experimental: identifier of the fast-forward. Borrows the response arena unless copied
    /// with `dupe`.
    fast_forward_id: []const u8 = "",
    /// Experimental: target virtual time of the fast-forward, if reported by the server.
    target_time: ?Io.Timestamp = null,
    /// Experimental: whether the fast-forward has reached its target virtual time.
    has_completed: bool = false,

    /// Experimental: lifts a protobuf `TimeSkippingFastForwardInfo`. `fast_forward_id` borrows
    /// `info.fast_forward_id`.
    pub fn fromProto(info: common.TimeSkippingFastForwardInfo) TimeSkippingFastForwardInfo {
        return .{
            .fast_forward_duration = proto_time.durationFromProto(info.fast_forward_duration),
            .fast_forward_id = info.fast_forward_id,
            .target_time = proto_time.timestampFromProto(info.target_time),
            .has_completed = info.has_completed,
        };
    }

    /// Experimental: returns a copy whose `fast_forward_id` is allocated from `arena`.
    pub fn dupe(info: TimeSkippingFastForwardInfo, arena: Allocator) error{OutOfMemory}!TimeSkippingFastForwardInfo {
        return .{
            .fast_forward_duration = info.fast_forward_duration,
            .fast_forward_id = try arena.dupe(u8, info.fast_forward_id),
            .target_time = info.target_time,
            .has_completed = info.has_completed,
        };
    }
};

/// Experimental: current Time Skipping v2 state of a workflow execution or schedule.
pub const TimeSkippingInfo = struct {
    /// Experimental: current virtual time of the execution or schedule.
    current_time: ?Io.Timestamp = null,
    /// Experimental: effective configuration as enforced by the server (reflects auto-disable
    /// after fast-forward completion or `max_session_skip_count`).
    effective_config: ?TimeSkippingConfig = null,
    /// Experimental: active or most recent fast-forward state, if any.
    fast_forward_info: ?TimeSkippingFastForwardInfo = null,
    /// Experimental: number of skips accumulated in the current session.
    current_session_skip_count: i32 = 0,

    /// Experimental: lifts a protobuf `TimeSkippingInfo`. String fields borrow `info`.
    pub fn fromProto(info: common.TimeSkippingInfo) TimeSkippingInfo {
        return .{
            .current_time = proto_time.timestampFromProto(info.current_time),
            .effective_config = if (info.effective_config) |cfg| TimeSkippingConfig.fromProto(cfg) else null,
            .fast_forward_info = if (info.fast_forward_info) |ff| TimeSkippingFastForwardInfo.fromProto(ff) else null,
            .current_session_skip_count = info.current_session_skip_count,
        };
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "time skipping v2 FastForwardConfig round-trips and returns null without duration" {
    const cfg: FastForwardConfig = .{
        .id = "ff-123",
        .duration = .fromNanoseconds(5 * std.time.ns_per_s + 250_000_000),
    };
    const pb = cfg.toProto();
    try testing.expectEqualDeep(common.FastForwardConfig{
        .id = "ff-123",
        .duration = .{ .seconds = 5, .nanos = 250_000_000 },
    }, pb);
    try testing.expectEqualDeep(@as(?FastForwardConfig, cfg), FastForwardConfig.fromProto(pb));
    try testing.expectEqual(@as(?FastForwardConfig, null), FastForwardConfig.fromProto(.{ .id = "missing-duration", .duration = null }));
}

test "time skipping v2 TimeSkippingConfig round-trips populated and default fields" {
    const populated: TimeSkippingConfig = .{
        .enabled = true,
        .fast_forward_config = .{
            .id = "ff-advance",
            .duration = .fromSeconds(3600),
        },
        .disable_propagation = true,
        .max_session_skip_count = 42,
    };
    const pb = populated.toProto();
    try testing.expectEqualDeep(common.TimeSkippingConfig{
        .enabled = true,
        .fast_forward_config = .{ .id = "ff-advance", .duration = .{ .seconds = 3600, .nanos = 0 } },
        .disable_propagation = true,
        .max_session_skip_count = 42,
    }, pb);
    try testing.expectEqualDeep(populated, TimeSkippingConfig.fromProto(pb));
    try testing.expectEqualDeep(TimeSkippingConfig{}, TimeSkippingConfig.fromProto((TimeSkippingConfig{}).toProto()));

    // A proto FastForwardConfig without a duration lifts as null inside TimeSkippingConfig.
    try testing.expectEqualDeep(TimeSkippingConfig{ .enabled = true }, TimeSkippingConfig.fromProto(.{
        .enabled = true,
        .fast_forward_config = .{ .id = "incomplete", .duration = null },
    }));
}

test "time skipping v2 TimeSkippingFastForwardInfo lifts proto fields and dupes id into caller arena" {
    const lifted = TimeSkippingFastForwardInfo.fromProto(.{
        .fast_forward_duration = .{ .seconds = 90, .nanos = 500_000_000 },
        .fast_forward_id = "ff-456",
        .target_time = .{ .seconds = 1_750_000_000, .nanos = 123 },
        .has_completed = true,
    });
    try testing.expectEqualDeep(TimeSkippingFastForwardInfo{
        .fast_forward_duration = .fromNanoseconds(90 * std.time.ns_per_s + 500_000_000),
        .fast_forward_id = "ff-456",
        .target_time = .fromNanoseconds(1_750_000_000 * std.time.ns_per_s + 123),
        .has_completed = true,
    }, lifted);

    // Dupe into a separate arena backed by std.testing.allocator and release the source buffer first.
    const source_buf = try testing.allocator.dupe(u8, "ff-owned-source");
    var source_info = lifted;
    source_info.fast_forward_id = source_buf;

    var dest_arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer dest_arena.deinit();
    const copied = try source_info.dupe(dest_arena.allocator());
    try testing.expect(copied.fast_forward_id.ptr != source_buf.ptr);
    @memset(source_buf, 'x');
    testing.allocator.free(source_buf);

    try testing.expectEqualDeep(TimeSkippingFastForwardInfo{
        .fast_forward_duration = lifted.fast_forward_duration,
        .fast_forward_id = "ff-owned-source",
        .target_time = lifted.target_time,
        .has_completed = true,
    }, copied);
    try testing.expectEqualDeep(TimeSkippingFastForwardInfo{}, TimeSkippingFastForwardInfo.fromProto(.{}));
}

test "time skipping v2 TimeSkippingInfo lifts populated and default proto fields" {
    const info = TimeSkippingInfo.fromProto(.{
        .current_time = .{ .seconds = 1_760_000_000, .nanos = 42 },
        .effective_config = .{
            .enabled = true,
            .fast_forward_config = .{
                .id = "ff-info",
                .duration = .{ .seconds = 120, .nanos = 0 },
            },
            .disable_propagation = true,
            .max_session_skip_count = 25,
        },
        .fast_forward_info = .{
            .fast_forward_duration = .{ .seconds = 120, .nanos = 0 },
            .fast_forward_id = "ff-info",
            .target_time = .{ .seconds = 1_760_000_120, .nanos = 42 },
            .has_completed = false,
        },
        .current_session_skip_count = 7,
    });
    try testing.expectEqualDeep(TimeSkippingInfo{
        .current_time = .fromNanoseconds(1_760_000_000 * std.time.ns_per_s + 42),
        .effective_config = .{
            .enabled = true,
            .fast_forward_config = .{ .id = "ff-info", .duration = .fromSeconds(120) },
            .disable_propagation = true,
            .max_session_skip_count = 25,
        },
        .fast_forward_info = .{
            .fast_forward_duration = .fromSeconds(120),
            .fast_forward_id = "ff-info",
            .target_time = .fromNanoseconds(1_760_000_120 * std.time.ns_per_s + 42),
            .has_completed = false,
        },
        .current_session_skip_count = 7,
    }, info);
    try testing.expectEqualDeep(TimeSkippingInfo{}, TimeSkippingInfo.fromProto(.{}));
}
