//! Pure-Zig Google Cloud Storage external payload storage driver (`temporal_gcsdriver`).
//!
//! Implements `temporal.converter.StorageDriver` over the GCS JSON API v1 using only the
//! Zig standard library (`std.http.Client` and `std.crypto.hash.sha2.Sha256`) and the
//! `temporal` module, with cross-SDK object key layout, `ifGenerationMatch=0` skip-if-exists
//! uploads, in-batch deduplication, SHA-256 integrity verification on retrieval, and
//! pluggable OAuth2 Bearer authentication (`.none`, `.static`, `.metadata_server`, `.custom`).

const std = @import("std");
const temporal = @import("temporal");
const driver_mod = @import("driver.zig");

/// Experimental: may change or be removed without notice.
/// Driver kind reported in worker heartbeats (`StorageDriver.driver_type`).
pub const driver_type = "gcp.gcsdriver";

/// Experimental: may change or be removed without notice.
/// Default logical driver name (`StorageDriver.name`) written into storage references.
pub const default_driver_name = "gcp.gcsdriver";

/// Experimental: may change or be removed without notice.
/// Default Google Cloud Storage JSON API endpoint.
pub const default_endpoint = "https://storage.googleapis.com";

/// Experimental: may change or be removed without notice.
/// Default GCE/Cloud Run metadata server OAuth2 access token endpoint.
pub const default_metadata_url = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";

/// Experimental: may change or be removed without notice.
/// Default maximum protobuf-encoded payload size accepted by `store` (50 MiB).
pub const default_max_payload_size: usize = 50 * 1024 * 1024;

/// Experimental: may change or be removed without notice.
/// Default per-request HTTP timeout (30 seconds).
pub const default_timeout: std.Io.Duration = .fromSeconds(30);

/// Experimental: may change or be removed without notice.
/// Errors returned by `Driver.init`.
pub const InitError = error{ OutOfMemory, InvalidOptions };

/// Experimental: may change or be removed without notice.
/// Errors returned by `TokenProvider.Custom.token`.
pub const TokenError = error{ OutOfMemory, Canceled, TokenFailed };

/// Experimental: may change or be removed without notice.
/// Errors returned by `Bucket.Selector.select`.
pub const BucketSelectError = error{ OutOfMemory, InvalidBucket };

/// Experimental: may change or be removed without notice.
/// Options for fetching OAuth2 Bearer tokens from a GCE/Cloud Run metadata server.
pub const MetadataServerOptions = struct {
    /// Metadata server token endpoint queried with `Metadata-Flavor: Google`.
    url: []const u8 = default_metadata_url,
    /// Per-request timeout for metadata server token fetches. Must be positive when non-null;
    /// `null` disables the timeout.
    timeout: ?std.Io.Duration = .fromSeconds(5),
};

/// Experimental: may change or be removed without notice.
/// Source of OAuth2 Bearer tokens sent in the `Authorization` header to GCS.
pub const TokenProvider = union(enum) {
    /// Send no Authorization header (for unauthenticated local mocks or emulators).
    none,
    /// Send a fixed `Authorization: Bearer <token>` header.
    static: []const u8,
    /// Fetch and cache an OAuth2 access token from a GCE/Cloud Run metadata server
    /// (`Metadata-Flavor: Google`).
    metadata_server: MetadataServerOptions,
    /// User-supplied Bearer token provider (e.g. ADC, service-account JWT, test mock).
    custom: Custom,

    /// Experimental: may change or be removed without notice.
    /// Callback interface for user-supplied OAuth2 Bearer tokens.
    ///
    /// `token` is invoked before each HTTP request (tokens returned by a custom provider are
    /// not cached by `Driver`). Multiple tasks or threads may invoke `token` concurrently with
    /// no external locking by `Driver`, so state referenced through `ptr` must be thread-safe.
    ///
    /// The returned token slice is copied immediately into the `Authorization` header value
    /// after `token` returns, so it only needs to remain valid until the callback returns and
    /// does not need to be allocated from `arena`.
    pub const Custom = struct {
        ptr: *anyopaque,
        token: *const fn (ptr: *anyopaque, arena: std.mem.Allocator, io: std.Io) TokenError![]const u8,
    };
};

/// Experimental: may change or be removed without notice.
/// Target GCS bucket configuration: either a fixed bucket name or a per-payload selector.
pub const Bucket = union(enum) {
    name: []const u8,
    selector: Selector,

    /// Experimental: may change or be removed without notice.
    /// Callback interface for selecting a GCS bucket per payload during `store`.
    ///
    /// `select` is invoked once per payload during `store`. Multiple tasks or threads may
    /// invoke `select` concurrently with no external locking by `Driver`, so state referenced
    /// through `ptr` must be thread-safe.
    ///
    /// The returned bucket name slice is copied immediately into the claim after `select`
    /// returns, so it only needs to remain valid until the callback returns and does not need
    /// to be allocated from `arena`.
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
/// Configuration options for `Driver.init`. All string slices are deep-copied during `init`;
/// callback pointers (`TokenProvider.Custom.ptr`, `Bucket.Selector.ptr`) are borrowed until `deinit`.
pub const Options = struct {
    bucket: Bucket,
    endpoint: []const u8 = default_endpoint,
    token_provider: TokenProvider = .{ .metadata_server = .{} },
    driver_name: []const u8 = default_driver_name,
    max_payload_size: usize = default_max_payload_size,
    timeout: ?std.Io.Duration = default_timeout,
};

/// Experimental: may change or be removed without notice.
/// Thread-safe Google Cloud Storage external payload storage driver.
pub const Driver = driver_mod.Driver;

test {
    _ = @import("key_test.zig");
    _ = @import("token_test.zig");
    _ = @import("driver_test.zig");
}
