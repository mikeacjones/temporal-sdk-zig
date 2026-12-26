//! AWS credential, region, and endpoint resolution and validation for AWS Secrets Manager.
//!
//! Resolves credentials from explicit values, environment variables, or shared AWS INI files
//! (`~/.aws/credentials` / `AWS_SHARED_CREDENTIALS_FILE`), and regions from explicit values,
//! extension config, secret ARNs, environment variables, or `~/.aws/config` (`AWS_CONFIG_FILE`).
//! Makes no network calls (no IMDSv2, ECS metadata, or STS calls).

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Credentials = @import("root.zig").Credentials;

/// Upper bound on shared AWS INI file size read from disk.
const max_aws_ini_bytes: usize = 1 << 20;

/// Environment lookup source for AWS configuration resolution.
pub const EnvLookup = union(enum) {
    config_env: temporal.client.ConfigEnv,
    map: *const std.process.Environ.Map,
    process,
    disabled,

    pub fn get(self: EnvLookup, name: []const u8) ?[]const u8 {
        return switch (self) {
            .config_env => |env| env.get(name),
            .map => |m| m.get(name),
            .process => (temporal.client.ConfigEnv{ .map = null }).get(name),
            .disabled => null,
        };
    }
};

/// Parses and validates an HTTP/HTTPS endpoint URL:
/// - scheme must be lowercase `"http"` or `"https"`
/// - non-empty host accepted by `std.Io.net.HostName.fromUri`
/// - no userinfo, query string, or fragment
/// - path bytes must be visible ASCII (`0x21..=0x7e`)
pub fn validateEndpointUrl(url: []const u8) error{InvalidEndpoint}!std.Uri {
    const uri = std.Uri.parse(url) catch return error.InvalidEndpoint;
    if (!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) {
        return error.InvalidEndpoint;
    }

    var host_buffer: [std.Io.net.HostName.max_len]u8 = undefined;
    _ = std.Io.net.HostName.fromUri(uri, &host_buffer) catch return error.InvalidEndpoint;

    if (uri.user != null or uri.password != null or uri.query != null or uri.fragment != null) {
        return error.InvalidEndpoint;
    }

    const path = switch (uri.path) {
        .raw, .percent_encoded => |p| p,
    };
    for (path) |c| {
        if (c < 0x21 or c > 0x7e) return error.InvalidEndpoint;
    }
    return uri;
}

/// Rejects values containing CR (`\r`) or LF (`\n`).
pub fn validateNoCrLf(value: []const u8) error{InvalidValue}!void {
    if (std.mem.findAny(u8, value, "\r\n") != null) return error.InvalidValue;
}

/// Validates AWS credentials: non-empty `access_key_id` and `secret_access_key`, and no CR/LF
/// in `access_key_id`, `secret_access_key`, or `session_token`.
pub fn validateCredentials(creds: Credentials) error{InvalidCredentials}!void {
    if (creds.access_key_id.len == 0 or creds.secret_access_key.len == 0) {
        return error.InvalidCredentials;
    }
    validateNoCrLf(creds.access_key_id) catch return error.InvalidCredentials;
    validateNoCrLf(creds.secret_access_key) catch return error.InvalidCredentials;
    validateNoCrLf(creds.session_token) catch return error.InvalidCredentials;
}

/// Parses a Lambda extension port number as strict ASCII decimal in `1..=65535`.
pub fn parseLambdaPort(text: []const u8) error{InvalidPort}!u16 {
    for (text) |c| {
        if (c < '0' or c > '9') return error.InvalidPort;
    }
    const port = std.fmt.parseInt(u16, text, 10) catch return error.InvalidPort;
    if (port == 0) return error.InvalidPort;
    return port;
}

/// Validates that `region` is a valid single DNS label suitable for
/// `secretsmanager.<region>.amazonaws.com`.
pub fn validateRegion(region: []const u8) error{InvalidRegion}!void {
    if (region.len == 0 or region.len > 63) return error.InvalidRegion;
    if (!std.ascii.isAlphanumeric(region[0]) or !std.ascii.isAlphanumeric(region[region.len - 1])) {
        return error.InvalidRegion;
    }
    for (region) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '-') return error.InvalidRegion;
    }
}

/// Extracts `<region>` from a Secrets Manager ARN of the form
/// `arn:<partition>:secretsmanager:<region>:<account>:secret:<name>`.
/// Returns `null` for non-ARN secret names, other services, empty/invalid regions, or
/// malformed ARNs.
pub fn regionFromArn(secret_id: []const u8) ?[]const u8 {
    var iter = std.mem.splitScalar(u8, secret_id, ':');
    if (!std.mem.eql(u8, iter.next() orelse return null, "arn")) return null;
    if ((iter.next() orelse return null).len == 0) return null; // partition
    if (!std.mem.eql(u8, iter.next() orelse return null, "secretsmanager")) return null;
    const region = iter.next() orelse return null;
    validateRegion(region) catch return null;
    if ((iter.next() orelse return null).len == 0) return null; // account
    if (!std.mem.eql(u8, iter.next() orelse return null, "secret")) return null;
    if (iter.rest().len == 0) return null;
    return region;
}

pub const IniFileKind = enum {
    /// AWS shared credentials file (`[<name>]`, `[default]`).
    credentials,
    /// AWS shared config file (`[profile <name>]`, and `[default]` for profile `"default"`).
    config,
};

/// Reads `key` from `profile` in an AWS shared INI file (`credentials` or `config`).
/// Supports `#` and `;` comments, trims leading/trailing spaces and tabs, and rejects values
/// containing CR or LF.
pub fn parseIniProfileKey(
    content: []const u8,
    profile: []const u8,
    key: []const u8,
    kind: IniFileKind,
) error{InvalidIniValue}!?[]const u8 {
    var in_matching_section = false;
    var found: ?[]const u8 = null;

    var lines = std.mem.splitScalar(u8, content, '\n');
    while (lines.next()) |raw_line| {
        const line = std.mem.cutSuffix(u8, raw_line, "\r") orelse raw_line;
        const trimmed = std.mem.trim(u8, line, " \t");
        if (trimmed.len == 0 or trimmed[0] == '#' or trimmed[0] == ';') continue;

        if (trimmed[0] == '[') {
            in_matching_section = matchIniSectionHeader(trimmed, profile, kind);
            continue;
        }
        if (!in_matching_section) continue;

        const k_raw, const v_raw = std.mem.cutScalar(u8, trimmed, '=') orelse continue;
        if (!std.mem.eql(u8, std.mem.trim(u8, k_raw, " \t"), key)) continue;

        const v = std.mem.trim(u8, v_raw, " \t");
        validateNoCrLf(v) catch return error.InvalidIniValue;
        found = v;
    }

    return found;
}

fn matchIniSectionHeader(trimmed_line: []const u8, profile: []const u8, kind: IniFileKind) bool {
    const header_raw, const trailing_raw = std.mem.cutScalar(u8, trimmed_line[1..], ']') orelse return false;
    const trailing = std.mem.trim(u8, trailing_raw, " \t");
    if (trailing.len > 0 and trailing[0] != '#' and trailing[0] != ';') return false;

    const header = std.mem.trim(u8, header_raw, " \t");
    return switch (kind) {
        .credentials => std.mem.eql(u8, header, profile),
        .config => blk: {
            if (std.mem.eql(u8, profile, "default") and std.mem.eql(u8, header, "default")) {
                break :blk true;
            }
            const after_prefix = std.mem.cutPrefix(u8, header, "profile") orelse break :blk false;
            if (after_prefix.len == 0 or (after_prefix[0] != ' ' and after_prefix[0] != '\t')) {
                break :blk false;
            }
            break :blk std.mem.eql(u8, std.mem.trim(u8, after_prefix, " \t"), profile);
        },
    };
}

pub const ResolveCredentialsError = error{
    OutOfMemory,
    InvalidCredentials,
    IncompleteEnvCredentials,
    CredentialsFileReadFailed,
    IncompleteFileCredentials,
};

/// Resolves AWS credentials in strict precedence order:
/// 1. `explicit` (if non-null)
/// 2. `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY` (+ optional `AWS_SESSION_TOKEN`) from `env`
/// 3. Shared credentials file (`AWS_SHARED_CREDENTIALS_FILE`, else `$HOME/.aws/credentials` /
///    `$USERPROFILE/.aws/credentials`) for `AWS_PROFILE` > `AWS_DEFAULT_PROFILE` > `"default"`.
///
/// Missing credentials file returns `null`. Partial credential pairs in env or file return an
/// error instead of mixing sources.
pub fn resolveCredentials(
    arena: Allocator,
    io: std.Io,
    explicit: ?Credentials,
    env: EnvLookup,
) ResolveCredentialsError!?Credentials {
    if (explicit) |creds| return try validateAndDupeCredentials(arena, creds);

    const env_key_id = env.get("AWS_ACCESS_KEY_ID") orelse "";
    const env_secret = env.get("AWS_SECRET_ACCESS_KEY") orelse "";
    if (env_key_id.len > 0 or env_secret.len > 0) {
        if (env_key_id.len == 0 or env_secret.len == 0) return error.IncompleteEnvCredentials;
        return try validateAndDupeCredentials(arena, .{
            .access_key_id = env_key_id,
            .secret_access_key = env_secret,
            .session_token = env.get("AWS_SESSION_TOKEN") orelse "",
        });
    }

    const content = (readAwsIniFile(arena, io, env, "AWS_SHARED_CREDENTIALS_FILE", "credentials") catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.ReadFailed => return error.CredentialsFileReadFailed,
    }) orelse return null;
    defer arena.free(content);

    const profile = resolveProfile(env);
    const file_key_id = (parseIniProfileKey(content, profile, "aws_access_key_id", .credentials) catch
        return error.InvalidCredentials) orelse "";
    const file_secret = (parseIniProfileKey(content, profile, "aws_secret_access_key", .credentials) catch
        return error.InvalidCredentials) orelse "";
    const file_token = (parseIniProfileKey(content, profile, "aws_session_token", .credentials) catch
        return error.InvalidCredentials) orelse "";

    if (file_key_id.len == 0 and file_secret.len == 0) return null;
    if (file_key_id.len == 0 or file_secret.len == 0) return error.IncompleteFileCredentials;

    return try validateAndDupeCredentials(arena, .{
        .access_key_id = file_key_id,
        .secret_access_key = file_secret,
        .session_token = file_token,
    });
}

pub const ResolveRegionError = error{
    OutOfMemory,
    InvalidRegion,
    ConfigFileReadFailed,
};

/// Resolves the AWS region in strict precedence order:
/// 1. `explicit_region`
/// 2. `env_ext_region`
/// 3. `toml_region`
/// 4. `regionFromArn(secret_id)`
/// 5. `AWS_REGION`, then `AWS_DEFAULT_REGION` from `env`
/// 6. Shared AWS config file (`AWS_CONFIG_FILE`, else `$HOME/.aws/config` /
///    `$USERPROFILE/.aws/config`) for `AWS_PROFILE` > `AWS_DEFAULT_PROFILE` > `"default"`.
pub fn resolveRegion(
    arena: Allocator,
    io: std.Io,
    explicit_region: []const u8,
    env_ext_region: []const u8,
    toml_region: []const u8,
    secret_id: []const u8,
    env: EnvLookup,
) ResolveRegionError!?[]const u8 {
    if (nonEmpty(explicit_region) orelse
        nonEmpty(env_ext_region) orelse
        nonEmpty(toml_region) orelse
        regionFromArn(secret_id) orelse
        nonEmpty(env.get("AWS_REGION")) orelse
        nonEmpty(env.get("AWS_DEFAULT_REGION"))) |region|
    {
        try validateRegion(region);
        return try arena.dupe(u8, region);
    }

    const content = (readAwsIniFile(arena, io, env, "AWS_CONFIG_FILE", "config") catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.ReadFailed => return error.ConfigFileReadFailed,
    }) orelse return null;
    defer arena.free(content);

    const file_region = nonEmpty(parseIniProfileKey(content, resolveProfile(env), "region", .config) catch
        return error.InvalidRegion) orelse return null;

    try validateRegion(file_region);
    return try arena.dupe(u8, file_region);
}

/// Builds `"https://secretsmanager.<region>.amazonaws.com"`, rejecting regions that cannot
/// form a valid single hostname label.
pub fn defaultSecretsManagerEndpoint(arena: Allocator, region: []const u8) error{ OutOfMemory, InvalidRegion }![]u8 {
    try validateRegion(region);
    return arena.print("https://secretsmanager.{s}.amazonaws.com", .{region});
}

fn nonEmpty(value: ?[]const u8) ?[]const u8 {
    const v = value orelse return null;
    return if (v.len > 0) v else null;
}

fn resolveProfile(env: EnvLookup) []const u8 {
    return nonEmpty(env.get("AWS_PROFILE")) orelse
        nonEmpty(env.get("AWS_DEFAULT_PROFILE")) orelse
        "default";
}

fn readAwsIniFile(
    arena: Allocator,
    io: std.Io,
    env: EnvLookup,
    override_var: []const u8,
    default_filename: []const u8,
) error{ OutOfMemory, ReadFailed }!?[]u8 {
    const path = if (nonEmpty(env.get(override_var))) |override_path|
        try arena.dupe(u8, override_path)
    else blk: {
        const home = nonEmpty(env.get("HOME")) orelse nonEmpty(env.get("USERPROFILE")) orelse return null;
        break :blk try std.Io.Dir.path.join(arena, &.{ home, ".aws", default_filename });
    };
    defer arena.free(path);

    return std.Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(max_aws_ini_bytes)) catch |err| switch (err) {
        error.FileNotFound => null,
        error.OutOfMemory => error.OutOfMemory,
        else => error.ReadFailed,
    };
}

fn validateAndDupeCredentials(arena: Allocator, creds: Credentials) error{ OutOfMemory, InvalidCredentials }!Credentials {
    try validateCredentials(creds);
    const key_id = try arena.dupe(u8, creds.access_key_id);
    errdefer arena.free(key_id);
    const secret = try arena.dupe(u8, creds.secret_access_key);
    errdefer arena.free(secret);
    const token = if (creds.session_token.len > 0) try arena.dupe(u8, creds.session_token) else "";
    return .{
        .access_key_id = key_id,
        .secret_access_key = secret,
        .session_token = token,
    };
}
