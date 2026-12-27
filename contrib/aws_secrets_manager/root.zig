//! AWS Secrets Manager integration for Temporal SDK for Zig.
//!
//! Provides AWS Signature Version 4 request signing, AWS credential/region/endpoint
//! resolution and validation, and Secrets Manager payload decoding.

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

pub const InitError = error{ OutOfMemory, InvalidOptions };

test {
    _ = @import("sigv4_test.zig");
    _ = @import("aws_config_test.zig");
    _ = @import("payload_test.zig");
    _ = @import("transport_test.zig");
}
