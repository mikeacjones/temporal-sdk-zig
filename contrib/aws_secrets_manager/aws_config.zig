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
    const has_host = if (uri.host) |h| !h.isEmpty() else false;
    if (!has_host) return error.InvalidEndpoint;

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
    if (text.len == 0) return error.InvalidPort;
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
    const arn_prefix = iter.next() orelse return null;
    if (!std.mem.eql(u8, arn_prefix, "arn")) return null;

    const partition = iter.next() orelse return null;
    if (partition.len == 0) return null;

    const service = iter.next() orelse return null;
    if (!std.mem.eql(u8, service, "secretsmanager")) return null;

    const region = iter.next() orelse return null;
    validateRegion(region) catch return null;

    const account = iter.next() orelse return null;
    if (account.len == 0) return null;

    const resource_type = iter.next() orelse return null;
    if (!std.mem.eql(u8, resource_type, "secret")) return null;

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
        const line_no_crlf = if (std.mem.endsWith(u8, raw_line, "\r"))
            raw_line[0 .. raw_line.len - 1]
        else
            raw_line;
        const trimmed = std.mem.trim(u8, line_no_crlf, " \t");
        if (trimmed.len == 0 or trimmed[0] == '#' or trimmed[0] == ';') continue;

        if (trimmed[0] == '[') {
            in_matching_section = matchIniSectionHeader(trimmed, profile, kind);
            continue;
        }
        if (!in_matching_section) continue;

        const eq_idx = std.mem.findScalar(u8, trimmed, '=') orelse continue;
        const k = std.mem.trim(u8, trimmed[0..eq_idx], " \t");
        if (!std.mem.eql(u8, k, key)) continue;

        const v = std.mem.trim(u8, trimmed[eq_idx + 1 ..], " \t");
        validateNoCrLf(v) catch return error.InvalidIniValue;
        found = v;
    }

    return found;
}

fn matchIniSectionHeader(trimmed_line: []const u8, profile: []const u8, kind: IniFileKind) bool {
    const close_idx = std.mem.findScalar(u8, trimmed_line, ']') orelse return false;
    const trailing = std.mem.trim(u8, trimmed_line[close_idx + 1 ..], " \t");
    if (trailing.len > 0 and trailing[0] != '#' and trailing[0] != ';') return false;

    const header = std.mem.trim(u8, trimmed_line[1..close_idx], " \t");
    return switch (kind) {
        .credentials => std.mem.eql(u8, header, profile),
        .config => blk: {
            if (std.mem.eql(u8, profile, "default") and std.mem.eql(u8, header, "default")) {
                break :blk true;
            }
            if (!std.mem.startsWith(u8, header, "profile")) break :blk false;
            const after_prefix = header["profile".len..];
            if (after_prefix.len == 0 or (after_prefix[0] != ' ' and after_prefix[0] != '\t')) {
                break :blk false;
            }
            const name = std.mem.trim(u8, after_prefix, " \t");
            break :blk std.mem.eql(u8, name, profile);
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
    if (explicit) |creds| {
        try validateCredentials(creds);
        return try dupeCredentials(arena, creds);
    }

    const env_key_id = env.get("AWS_ACCESS_KEY_ID") orelse "";
    const env_secret = env.get("AWS_SECRET_ACCESS_KEY") orelse "";
    if (env_key_id.len > 0 or env_secret.len > 0) {
        if (env_key_id.len == 0 or env_secret.len == 0) {
            return error.IncompleteEnvCredentials;
        }
        const env_token = env.get("AWS_SESSION_TOKEN") orelse "";
        const creds: Credentials = .{
            .access_key_id = env_key_id,
            .secret_access_key = env_secret,
            .session_token = env_token,
        };
        try validateCredentials(creds);
        return try dupeCredentials(arena, creds);
    }

    const path = (try resolveAwsFilePath(arena, env, "AWS_SHARED_CREDENTIALS_FILE", "credentials")) orelse return null;
    defer arena.free(path);

    const content = std.Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(max_aws_ini_bytes)) catch |err| switch (err) {
        error.FileNotFound => return null,
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.CredentialsFileReadFailed,
    };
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

    const creds: Credentials = .{
        .access_key_id = file_key_id,
        .secret_access_key = file_secret,
        .session_token = file_token,
    };
    try validateCredentials(creds);
    return try dupeCredentials(arena, creds);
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
    for ([_][]const u8{ explicit_region, env_ext_region, toml_region }) |candidate| {
        if (candidate.len > 0) {
            try validateRegion(candidate);
            return try arena.dupe(u8, candidate);
        }
    }

    if (regionFromArn(secret_id)) |arn_region| {
        try validateRegion(arn_region);
        return try arena.dupe(u8, arn_region);
    }

    if (nonEmpty(env.get("AWS_REGION"))) |env_region| {
        try validateRegion(env_region);
        return try arena.dupe(u8, env_region);
    }
    if (nonEmpty(env.get("AWS_DEFAULT_REGION"))) |env_default_region| {
        try validateRegion(env_default_region);
        return try arena.dupe(u8, env_default_region);
    }

    const path = (try resolveAwsFilePath(arena, env, "AWS_CONFIG_FILE", "config")) orelse return null;
    defer arena.free(path);

    const content = std.Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(max_aws_ini_bytes)) catch |err| switch (err) {
        error.FileNotFound => return null,
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.ConfigFileReadFailed,
    };
    defer arena.free(content);

    const profile = resolveProfile(env);
    const file_region = (parseIniProfileKey(content, profile, "region", .config) catch
        return error.InvalidRegion) orelse return null;
    if (file_region.len == 0) return null;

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

fn resolveAwsFilePath(
    arena: Allocator,
    env: EnvLookup,
    override_var: []const u8,
    default_filename: []const u8,
) error{OutOfMemory}!?[]u8 {
    if (nonEmpty(env.get(override_var))) |override_path| {
        return try arena.dupe(u8, override_path);
    }
    const home = nonEmpty(env.get("HOME")) orelse nonEmpty(env.get("USERPROFILE")) orelse return null;
    return try std.Io.Dir.path.join(arena, &.{ home, ".aws", default_filename });
}

fn dupeCredentials(arena: Allocator, creds: Credentials) error{OutOfMemory}!Credentials {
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
