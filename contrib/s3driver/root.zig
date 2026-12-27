//! Experimental: pure-Zig S3-compatible external payload storage driver (`temporal_s3driver`).
//!
//! Stores Temporal payloads in Amazon S3 or any S3-compatible object store using AWS
//! Signature Version 4 (`AWS4-HMAC-SHA256`), content-addressed cross-SDK object keys,
//! skip-if-exists `HEAD` checks, and SHA-256 integrity verification on retrieval.

const std = @import("std");
const temporal = @import("temporal");
const driver_mod = @import("driver.zig");

/// Experimental: may change or be removed without notice.
pub const driver_type = "aws.s3driver";

/// Experimental: may change or be removed without notice.
pub const default_driver_name = "aws.s3driver";

/// Experimental: may change or be removed without notice.
pub const default_max_payload_size: usize = 50 * 1024 * 1024;

/// Experimental: may change or be removed without notice.
pub const default_timeout: std.Io.Duration = .fromSeconds(30);

/// Experimental: may change or be removed without notice.
pub const InitError = error{ OutOfMemory, InvalidOptions };

/// Experimental: may change or be removed without notice.
pub const CredentialsError = error{ OutOfMemory, Canceled, CredentialsFailed };

/// Experimental: may change or be removed without notice.
pub const BucketSelectError = error{ OutOfMemory, InvalidBucket };

/// Experimental: may change or be removed without notice.
pub const Credentials = struct {
    access_key_id: []const u8,
    secret_access_key: []const u8,
    session_token: ?[]const u8 = null,
};

/// Experimental: may change or be removed without notice.
pub const CredentialsProvider = union(enum) {
    static: Credentials,
    custom: Custom,

    /// Experimental: may change or be removed without notice.
    pub const Custom = struct {
        ptr: *anyopaque,
        get: *const fn (ptr: *anyopaque, arena: std.mem.Allocator, io: std.Io) CredentialsError!Credentials,
    };
};

/// Experimental: may change or be removed without notice.
pub const Bucket = union(enum) {
    name: []const u8,
    selector: Selector,

    /// Experimental: may change or be removed without notice.
    pub const Selector = struct {
        ptr: *anyopaque,
        select: *const fn (
            ptr: *anyopaque,
            arena: std.mem.Allocator,
            context: *const temporal.converter.Context,
            payload: temporal.converter.Payload,
        ) BucketSelectError![]const u8,
    };
};

/// Experimental: may change or be removed without notice.
pub const Options = struct {
    bucket: Bucket,
    region: []const u8,
    credentials: CredentialsProvider,
    /// Custom S3-compatible endpoint base URL ("http://..." or "https://..."), or null for
    /// standard AWS S3 ("https://s3.<region>.amazonaws.com").
    endpoint: ?[]const u8 = null,
    /// When null, defaults to true if `endpoint` is set and false otherwise.
    force_path_style: ?bool = null,
    driver_name: []const u8 = default_driver_name,
    max_payload_size: usize = default_max_payload_size,
    timeout: ?std.Io.Duration = default_timeout,
};

/// Experimental: may change or be removed without notice.
pub const Driver = driver_mod.Driver;

test {
    _ = @import("sigv4_test.zig");
    _ = @import("key_test.zig");
    _ = @import("driver_test.zig");
}
