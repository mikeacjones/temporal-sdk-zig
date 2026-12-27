//! AWS Secrets Manager integration for Temporal SDK for Zig.
//!
//! Fetches Temporal client API keys and TLS certificates/keys from AWS Secrets Manager
//! via the AWS Parameters and Secrets Lambda Extension or direct SigV4 `GetSecretValue`,
//! exposed as both a `temporal.client.ConfigExtension` (`Extension.configExtension()`) and
//! a `temporal.Plugin` (`Extension.plugin()`).

const std = @import("std");
const extension_mod = @import("extension.zig");

pub const extension_name = "aws_secrets_manager";
pub const plugin_name = "temporal-sdk-zig.aws-secrets-manager";

pub const TransportMode = enum {
    /// Use the Lambda Parameters and Secrets Extension when detected (or when
    /// `lambda_extension_endpoint` is configured), otherwise direct SigV4 `GetSecretValue`.
    auto,
    /// Always use the AWS Parameters and Secrets Lambda Extension local HTTP endpoint.
    lambda_extension,
    /// Always call AWS Secrets Manager `GetSecretValue` directly with AWS SigV4.
    direct,
};

pub const Credentials = struct {
    access_key_id: []const u8,
    secret_access_key: []const u8,
    session_token: []const u8 = "",
};

/// Configuration options for `Extension.init`.
///
/// Non-empty fields override `TEMPORAL_EXT_AWS_SECRETS_MANAGER_*` environment variables
/// and `[profile.<name>.ext.aws_secrets_manager]` TOML configuration
/// (`Options` > env > TOML). All string slices and `credentials` are deep-copied during
/// `Extension.init`; only `env` is borrowed.
pub const Options = struct {
    /// Transport selection mode (`.auto`, `.lambda_extension`, or `.direct`).
    transport: TransportMode = .auto,
    /// AWS region for direct SigV4 requests; must not contain CR or LF.
    region: []const u8 = "",
    /// Custom Secrets Manager `http`/`https` endpoint URL for direct SigV4 requests.
    endpoint_url: []const u8 = "",
    /// Custom `http`/`https` endpoint URL for the AWS Parameters and Secrets Lambda Extension.
    lambda_extension_endpoint: []const u8 = "",
    /// Explicit AWS credentials for direct SigV4 requests. When `null`, credentials are
    /// resolved from the environment (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
    /// optional `AWS_SESSION_TOKEN`). Deep-copied during `Extension.init`.
    credentials: ?Credentials = null,
    /// Session token sent in `X-Aws-Parameters-Secrets-Token` to the Lambda Extension;
    /// falls back to `AWS_SESSION_TOKEN` when empty. Must not contain CR or LF.
    lambda_session_token: []const u8 = "",
    /// Secrets Manager secret name or ARN for `client.Options.api_key`.
    api_key_id: []const u8 = "",
    /// Optional JSON object key to extract from the `api_key_id` secret; empty uses the raw value.
    api_key_json_key: []const u8 = "",
    /// Secrets Manager secret name or ARN for `client.Options.tls.client_cert`.
    tls_client_cert_id: []const u8 = "",
    /// Optional JSON object key to extract from the `tls_client_cert_id` secret.
    tls_client_cert_json_key: []const u8 = "",
    /// Secrets Manager secret name or ARN for `client.Options.tls.client_private_key`.
    tls_client_key_id: []const u8 = "",
    /// Optional JSON object key to extract from the `tls_client_key_id` secret.
    tls_client_key_json_key: []const u8 = "",
    /// Secrets Manager secret name or ARN for `client.Options.tls.server_root_ca_cert`.
    tls_server_ca_cert_id: []const u8 = "",
    /// Optional JSON object key to extract from the `tls_server_ca_cert_id` secret.
    tls_server_ca_cert_json_key: []const u8 = "",
    /// Per-request HTTP timeout. Must be positive when non-null; `null` disables the timeout.
    timeout: ?std.Io.Duration = .fromSeconds(10),
    /// Environment map borrowed for the lifetime of the `Extension`. Applies only to
    /// `Extension.plugin()` (`null` reads process environment); ignored by
    /// `Extension.configExtension()`, which uses `temporal.client.LoadOptions.env`.
    env: ?*const std.process.Environ.Map = null,
    /// Disables reading environment variables when used via `Extension.plugin()`. Ignored by
    /// `Extension.configExtension()`, which uses `temporal.client.LoadOptions.disable_env`.
    disable_env: bool = false,
};

pub const InitError = error{ OutOfMemory, InvalidOptions };

pub const Extension = extension_mod.Extension;

test {
    _ = @import("sigv4_test.zig");
    _ = @import("aws_config_test.zig");
    _ = @import("payload_test.zig");
    _ = @import("transport_test.zig");
    _ = @import("extension_test.zig");
}
