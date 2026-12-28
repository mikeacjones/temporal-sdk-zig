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
///
/// AWS credentials used to sign S3 requests with Signature Version 4.
///
/// When passed via `CredentialsProvider.static`, `Driver.init` copies all fields and zeroes
/// the copies on `Driver.deinit()`. When returned by `CredentialsProvider.Custom.get`, all
/// slices must remain valid and unchanged until the enclosing `store` or `retrieve` call
/// returns (allocate dynamic or refreshable values from `arena`).
pub const Credentials = struct {
    access_key_id: []const u8,
    secret_access_key: []const u8,
    session_token: ?[]const u8 = null,
};

/// Experimental: may change or be removed without notice.
///
/// Supplies AWS credentials to `Driver`.
///
/// - `.static`: copied by `Driver.init` (so caller slices need only outlive `init`) and
///   zeroed on `Driver.deinit()`.
/// - `.custom`: invoked per non-empty `store` or `retrieve` call; see `Custom` for
///   thread-safety, lifetime, and timeout rules.
pub const CredentialsProvider = union(enum) {
    static: Credentials,
    custom: Custom,

    /// Experimental: may change or be removed without notice.
    ///
    /// Dynamic credentials callback invoked once per non-empty `StorageDriver.store` or
    /// `retrieve` call.
    ///
    /// - **Thread-safety:** `get` may be called concurrently from several threads on the same
    ///   `ptr` (client, workflow-task, activity, and Nexus handler threads) and must be
    ///   thread-safe.
    /// - **Lifetime of `ptr`:** `ptr` is borrowed and must outlive the `Driver` (remain valid
    ///   until `Driver.deinit()` completes).
    /// - **Lifetime of returned slices:** returned `Credentials` slices must remain valid and
    ///   unchanged until the `store` or `retrieve` call returns. Allocate dynamic or
    ///   refreshable values from `arena` (freed when the call ends) rather than returning
    ///   slices into mutable shared state.
    /// - **Timeout and cancellation:** `get` is not bounded by `Options.timeout`. It receives
    ///   the `io` of the `store` or `retrieve` call, should bound its own I/O, and should
    ///   return `error.Canceled` when `io` is canceled.
    pub const Custom = struct {
        /// Borrowed user state; must outlive the `Driver` and be safe for concurrent `get` calls.
        ptr: *anyopaque,
        /// Returns credentials for one `store` or `retrieve` batch. Allocate dynamic slices
        /// from `arena` (freed when the call completes) and honor cancellation on `io`.
        get: *const fn (ptr: *anyopaque, arena: std.mem.Allocator, io: std.Io) CredentialsError!Credentials,
    };
};

/// Experimental: may change or be removed without notice.
///
/// Selects the destination S3 bucket for stored payloads.
///
/// - `.name`: copied by `Driver.init` (caller slice need only outlive `init`).
/// - `.selector`: invoked per payload during `store`; see `Selector` for thread-safety and
///   lifetime rules.
pub const Bucket = union(enum) {
    name: []const u8,
    selector: Selector,

    /// Experimental: may change or be removed without notice.
    ///
    /// Dynamic bucket selection callback invoked once per payload during
    /// `StorageDriver.store` (never during `retrieve`, which reads the bucket from the claim).
    ///
    /// - **Thread-safety:** `select` may be called concurrently from several threads on the
    ///   same `ptr` (client, workflow-task, activity, and Nexus handler threads) and must be
    ///   thread-safe.
    /// - **Lifetime of `ptr`:** `ptr` is borrowed and must outlive the `Driver` (remain valid
    ///   until `Driver.deinit()` completes).
    /// - **Ownership and lifetime:** `context` and `payload` are borrowed for the call and
    ///   must not be mutated or retained after `select` returns. The driver copies the
    ///   returned bucket name into the claim before calling `select` for the next payload, so
    ///   the returned slice must stay valid and unchanged until `select` returns and must not
    ///   alias mutable state shared across threads; allocate dynamic names from `arena`
    ///   (freed when the `store` call ends) or return an immutable slice.
    pub const Selector = struct {
        /// Borrowed user state; must outlive the `Driver` and be safe for concurrent `select` calls.
        ptr: *anyopaque,
        /// Returns the bucket name for `payload`. `context` and `payload` are borrowed for
        /// the call; allocate dynamic names from `arena`.
        select: *const fn (
            ptr: *anyopaque,
            arena: std.mem.Allocator,
            context: *const temporal.converter.Context,
            payload: temporal.converter.Payload,
        ) BucketSelectError![]const u8,
    };
};

/// Experimental: may change or be removed without notice.
///
/// Configuration for `Driver.init`. All string options (including `Bucket.name` and
/// `CredentialsProvider.static`) are deep-copied by `Driver.init` and need not outlive it.
/// Callback pointers in `Bucket.selector` and `CredentialsProvider.custom` are borrowed and
/// must outlive the `Driver` (remain valid until `Driver.deinit()` completes).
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
    /// Per-HTTP-request timeout applied to each S3 `HEAD`, `PUT`, and `GET` exchange (does
    /// not bound `CredentialsProvider.Custom.get`). Set to `null` for no per-request limit.
    timeout: ?std.Io.Duration = default_timeout,
};

/// Experimental: may change or be removed without notice.
pub const Driver = driver_mod.Driver;

test {
    _ = driver_mod;
    _ = @import("sigv4_test.zig");
    _ = @import("key_test.zig");
    _ = @import("driver_test.zig");
}
