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

pub const Options = struct {
    transport: TransportMode = .auto,
    region: []const u8 = "",
    endpoint_url: []const u8 = "",
    lambda_extension_endpoint: []const u8 = "",
    credentials: ?Credentials = null,
    lambda_session_token: []const u8 = "",
    api_key_id: []const u8 = "",
    api_key_json_key: []const u8 = "",
    tls_client_cert_id: []const u8 = "",
    tls_client_cert_json_key: []const u8 = "",
    tls_client_key_id: []const u8 = "",
    tls_client_key_json_key: []const u8 = "",
    tls_server_ca_cert_id: []const u8 = "",
    tls_server_ca_cert_json_key: []const u8 = "",
    timeout: ?std.Io.Duration = .fromSeconds(10),
    env: ?*const std.process.Environ.Map = null,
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
