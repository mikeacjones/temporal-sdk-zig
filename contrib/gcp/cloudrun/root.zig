//! Google Cloud Run worker pool helper module (`temporal_gcp_cloudrun`).
//!
//! Provides Cloud Run metadata and identity resolution (`Metadata`, `IdentityOptions`,
//! `IdPlugin`, `resolveMetadata`) and a `SIGTERM`/`SIGINT`-aware worker pool runner
//! (`Options`, `Runner`, `StopHandle`, `Registrar`, `ShutdownHook`, `ShutdownContext`,
//! `resolveWorkerOptions`, `run`) configured for Cloud Run's 10-second shutdown grace period.

const metadata_mod = @import("metadata.zig");
const runner_mod = @import("runner.zig");

/// Experimental: may change or be removed without notice.
pub const default_shutdown_grace_period = runner_mod.default_shutdown_grace_period;
/// Experimental: may change or be removed without notice.
pub const default_graceful_shutdown_period = runner_mod.default_graceful_shutdown_period;
/// Experimental: may change or be removed without notice.
pub const default_metadata_url = metadata_mod.default_metadata_url;

/// Experimental: may change or be removed without notice.
pub const RegisterError = runner_mod.RegisterError;
/// Experimental: may change or be removed without notice.
pub const ShutdownHookError = runner_mod.ShutdownHookError;
/// Experimental: may change or be removed without notice.
pub const InitError = runner_mod.InitError;
/// Experimental: may change or be removed without notice.
pub const RunError = runner_mod.RunError;

/// Experimental: may change or be removed without notice.
pub const Metadata = metadata_mod.Metadata;
/// Experimental: may change or be removed without notice.
pub const IdentityOptions = metadata_mod.IdentityOptions;
/// Experimental: may change or be removed without notice.
pub const IdPlugin = metadata_mod.IdPlugin;

/// Experimental: may change or be removed without notice.
pub const Registrar = runner_mod.Registrar;
/// Experimental: may change or be removed without notice.
pub const ShutdownContext = runner_mod.ShutdownContext;
/// Experimental: may change or be removed without notice.
pub const ShutdownHook = runner_mod.ShutdownHook;
/// Experimental: may change or be removed without notice.
pub const StopHandle = runner_mod.StopHandle;
/// Experimental: may change or be removed without notice.
pub const Options = runner_mod.Options;
/// Experimental: may change or be removed without notice.
pub const Runner = runner_mod.Runner;

/// Experimental: may change or be removed without notice.
pub const resolveMetadata = metadata_mod.resolveMetadata;
/// Experimental: may change or be removed without notice.
pub const resolveWorkerOptions = runner_mod.resolveWorkerOptions;
/// Experimental: may change or be removed without notice.
pub const run = runner_mod.run;

test {
    _ = @import("metadata_test.zig");
    _ = @import("runner_test.zig");
}
