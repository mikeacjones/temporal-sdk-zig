//! Experimental AWS Lambda serverless worker helper (`temporal_aws_lambdaworker`).
//!
//! Runs a Temporal worker inside an AWS Lambda invocation:
//! - Reuses a single `temporal.client.Client` across warm invocations (connected once via
//!   `temporal.client.loadOptions` or borrowed from `Options.client`), creating a fresh
//!   `temporal.worker.Worker` per invocation because `Worker.stop()` is permanent.
//! - Applies serverless worker defaults (`max_cached_workflows = 0`, pinned worker deployment
//!   versioning when `deployment_version` is set, graceful shutdown period and deadline buffer).
//! - Stops and drains the worker before the invocation deadline expires or after an optional
//!   idle timeout (`Options.idle_timeout` or `TEMPORAL_SERVERLESS_WORKER_IDLE_TIMEOUT`), while
//!   in-flight workflow activations, activity attempts, local activities, and Nexus operations
//!   postpone idle shutdown via `CustomSlotSupplier` tracking.
//! - Runs user `ShutdownHook`s in registration order with the remaining invocation budget.
//! - Provides a pure-Zig AWS Lambda Custom Runtime API loop (`runRuntime`).

const options_mod = @import("options.zig");
const runner_mod = @import("runner.zig");
const runtime_mod = @import("runtime.zig");

/// Experimental: may change or be removed without notice.
pub const idle_timeout_env_var = options_mod.idle_timeout_env_var;
/// Experimental: may change or be removed without notice.
pub const runtime_api_env_var = options_mod.runtime_api_env_var;
/// Experimental: may change or be removed without notice.
pub const default_graceful_shutdown_period = options_mod.default_graceful_shutdown_period;
/// Experimental: may change or be removed without notice.
pub const default_shutdown_deadline_buffer = options_mod.default_shutdown_deadline_buffer;

/// Experimental: may change or be removed without notice.
pub const DurationParseError = options_mod.DurationParseError;
/// Experimental: may change or be removed without notice.
pub const RegisterError = options_mod.RegisterError;
/// Experimental: may change or be removed without notice.
pub const ShutdownHookError = options_mod.ShutdownHookError;
/// Experimental: may change or be removed without notice.
pub const InitError = options_mod.InitError;
/// Experimental: may change or be removed without notice.
pub const InvokeError = options_mod.InvokeError;
/// Experimental: may change or be removed without notice.
pub const RuntimeError = options_mod.RuntimeError;

/// Experimental: may change or be removed without notice.
pub const StopReason = options_mod.StopReason;
/// Experimental: may change or be removed without notice.
pub const Registrar = options_mod.Registrar;
/// Experimental: may change or be removed without notice.
pub const ShutdownContext = options_mod.ShutdownContext;
/// Experimental: may change or be removed without notice.
pub const ShutdownHook = options_mod.ShutdownHook;
/// Experimental: may change or be removed without notice.
pub const Invocation = options_mod.Invocation;
/// Experimental: may change or be removed without notice.
pub const InvocationResult = options_mod.InvocationResult;
/// Experimental: may change or be removed without notice.
pub const Options = options_mod.Options;
/// Experimental: may change or be removed without notice.
pub const RuntimeOptions = runtime_mod.RuntimeOptions;
/// Experimental: may change or be removed without notice.
pub const Handler = runner_mod.Handler;

/// Experimental: may change or be removed without notice.
pub const parseDuration = options_mod.parseDuration;
/// Experimental: may change or be removed without notice.
pub const resolveWorkerOptions = options_mod.resolveWorkerOptions;
/// Experimental: may change or be removed without notice.
pub const runInvocation = runner_mod.runInvocation;
/// Experimental: may change or be removed without notice.
pub const runRuntime = runner_mod.runRuntime;

test {
    _ = @import("options_test.zig");
    _ = @import("idle_test.zig");
    _ = @import("runner_test.zig");
    _ = @import("runtime_test.zig");
}
