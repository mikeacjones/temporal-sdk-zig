//! Public `Extension` facade wiring AWS Secrets Manager into `temporal.client.loadOptions`
//! (`ConfigExtension`) and `temporal.client.Client.init` / `connect` (`Plugin`).

const std = @import("std");
const temporal = @import("temporal");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const root = @import("root.zig");
const aws_config = @import("aws_config.zig");
const payload = @import("payload.zig");
const transport_mod = @import("transport.zig");

const Options = root.Options;
const InitError = root.InitError;
const HttpTransport = transport_mod.HttpTransport;

const log = std.log.scoped(.temporal_aws_secrets_manager);

/// AWS Secrets Manager extension providing both a `temporal.client.ConfigExtension`
/// for `temporal.client.loadOptions` and a `temporal.Plugin` for `temporal.client.Client`.
///
/// Safe to share across concurrent `loadOptions` and `Client.init` / `connect` calls.
/// Strings populated by `configExtension()` are allocated into `loadOptions`'s arena and
/// remain valid after `deinit()`. When used via `plugin()`, `Extension` must outlive every
/// client and worker the plugin is attached to.
pub const Extension = struct {
    state: *State,

    /// Validates `options` and allocates an `Extension` without making any network calls.
    /// `gpa` must be thread-safe, and both `gpa` and `io` must outlive the `Extension`.
    /// All option strings (including `options.credentials`) are deep-copied into the
    /// extension's internal arena; `options.env`, if provided, is borrowed for the lifetime
    /// of the extension. Release the returned `Extension` with `deinit()`.
    pub fn init(gpa: Allocator, io: Io, options: Options) InitError!Extension {
        try validateOptions(options);

        var arena: std.heap.ArenaAllocator = .init(gpa);
        errdefer arena.deinit();
        const a = arena.allocator();

        var owned = options;
        const opts_info = @typeInfo(Options).@"struct";
        inline for (opts_info.field_names, opts_info.field_types) |name, FieldType| {
            if (FieldType == []const u8) {
                const s = @field(owned, name);
                if (s.len > 0) @field(owned, name) = try a.dupe(u8, s);
            }
        }
        if (options.credentials) |c| {
            owned.credentials = .{
                .access_key_id = try a.dupe(u8, c.access_key_id),
                .secret_access_key = try a.dupe(u8, c.secret_access_key),
                .session_token = if (c.session_token.len > 0) try a.dupe(u8, c.session_token) else "",
            };
        }

        const http_transport = try HttpTransport.init(gpa, io, options.timeout);
        errdefer http_transport.deinit();

        const state = try gpa.create(State);
        state.* = .{
            .gpa = gpa,
            .arena = arena,
            .transport = http_transport,
            .options = owned,
        };
        return .{ .state = state };
    }

    /// Releases the HTTP transport and owned option strings. No `loadOptions` or
    /// `Client.init` / `connect` call using this extension may be in flight.
    pub fn deinit(e: *Extension) void {
        const state = e.state;
        const gpa = state.gpa;
        state.transport.deinit();
        state.arena.deinit();
        gpa.destroy(state);
        e.* = undefined;
    }

    /// Returns a `temporal.client.ConfigExtension` for `temporal.client.LoadOptions.extensions`.
    /// Does not append `plugin()` to `options.plugins`.
    pub fn configExtension(e: *const Extension) temporal.client.ConfigExtension {
        return .{
            .name = root.extension_name,
            .ptr = e.state,
            .apply = applyConfigExtension,
        };
    }

    /// Returns a `temporal.Plugin` for `temporal.client.Options.plugins`.
    pub fn plugin(e: *const Extension) temporal.Plugin {
        return .{
            .name = root.plugin_name,
            .version = temporal.version,
            .ptr = e.state,
            .configureClient = configureClient,
        };
    }
};

const State = struct {
    gpa: Allocator,
    arena: std.heap.ArenaAllocator,
    transport: *HttpTransport,
    options: Options,
};

const TomlConfig = struct {
    api_key_id: []const u8 = "",
    api_key_json_key: []const u8 = "",
    region: []const u8 = "",
    endpoint_url: []const u8 = "",
    lambda_extension_endpoint: []const u8 = "",
    tls: struct {
        client_cert_id: []const u8 = "",
        client_cert_json_key: []const u8 = "",
        client_key_id: []const u8 = "",
        client_key_json_key: []const u8 = "",
        server_ca_cert_id: []const u8 = "",
        server_ca_cert_json_key: []const u8 = "",
    } = .{},
};

const ApplyError = HttpTransport.FetchError || payload.PayloadError;

fn validateOptions(options: Options) error{InvalidOptions}!void {
    if (options.timeout) |d| {
        if (d.nanoseconds <= 0) {
            log.warn("aws_secrets_manager: Options.timeout must be positive, got {f}", .{d});
            return error.InvalidOptions;
        }
    }
    if (options.endpoint_url.len > 0) {
        _ = aws_config.validateEndpointUrl(options.endpoint_url) catch {
            log.warn("aws_secrets_manager: Options.endpoint_url is not a valid http/https endpoint URL", .{});
            return error.InvalidOptions;
        };
    }
    if (options.lambda_extension_endpoint.len > 0) {
        _ = aws_config.validateEndpointUrl(options.lambda_extension_endpoint) catch {
            log.warn("aws_secrets_manager: Options.lambda_extension_endpoint is not a valid http/https endpoint URL", .{});
            return error.InvalidOptions;
        };
    }
    if (options.credentials) |creds| {
        aws_config.validateCredentials(creds) catch {
            log.warn("aws_secrets_manager: Options.credentials must have non-empty access_key_id and secret_access_key without CR/LF", .{});
            return error.InvalidOptions;
        };
    }
    aws_config.validateNoCrLf(options.lambda_session_token) catch {
        log.warn("aws_secrets_manager: Options.lambda_session_token must not contain CR or LF", .{});
        return error.InvalidOptions;
    };
    aws_config.validateNoCrLf(options.region) catch {
        log.warn("aws_secrets_manager: Options.region must not contain CR or LF", .{});
        return error.InvalidOptions;
    };
}

fn applyConfigExtension(
    ptr: ?*anyopaque,
    input: temporal.client.ConfigExtensionInput,
    options: *temporal.client.Options,
) anyerror!void {
    const state: *const State = @ptrCast(@alignCast(ptr.?));
    var toml: TomlConfig = .{};
    if (input.table) |table| {
        try parseTomlSection(&toml, "ext.aws_secrets_manager", table, input.strict);
    }
    const env: aws_config.EnvLookup = if (input.env) |cfg_env| .{ .config_env = cfg_env } else .disabled;
    try applySecrets(state, input.arena, env, toml, input.tls_disabled, options);
}

fn configureClient(
    ptr: ?*anyopaque,
    arena: Allocator,
    options: *temporal.client.Options,
) temporal.Plugin.ConfigureError!void {
    const state: *const State = @ptrCast(@alignCast(ptr.?));
    const env: aws_config.EnvLookup = if (state.options.disable_env)
        .disabled
    else if (state.options.env) |env_map|
        .{ .map = env_map }
    else
        .process;

    applySecrets(state, arena, env, .{}, false, options) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidOptions,
    };
}

fn parseTomlSection(
    dest: anytype,
    comptime section: []const u8,
    table: std.json.ObjectMap,
    strict: bool,
) error{InvalidConfig}!void {
    const info = @typeInfo(@TypeOf(dest.*)).@"struct";
    var it = table.iterator();
    outer: while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const val = entry.value_ptr.*;
        inline for (info.field_names, info.field_types) |name, FieldType| {
            if (std.mem.eql(u8, key, name)) {
                if (FieldType == []const u8) {
                    @field(dest, name) = switch (val) {
                        .string => |s| s,
                        else => {
                            log.warn("aws_secrets_manager: {s}.{s} must be a string", .{ section, name });
                            return error.InvalidConfig;
                        },
                    };
                } else {
                    const sub = switch (val) {
                        .object => |o| o,
                        else => {
                            log.warn("aws_secrets_manager: {s}.{s} must be a table", .{ section, name });
                            return error.InvalidConfig;
                        },
                    };
                    try parseTomlSection(&@field(dest, name), section ++ "." ++ name, sub, strict);
                }
                continue :outer;
            }
        }
        if (strict) {
            log.warn("aws_secrets_manager: unknown key \"{f}\" in {s}", .{ std.zig.fmtString(key), section });
            return error.InvalidConfig;
        }
    }
}

fn mergeField(explicit: []const u8, env_val: ?[]const u8, toml_val: []const u8) []const u8 {
    if (explicit.len > 0) return explicit;
    if (env_val) |v| return v;
    return toml_val;
}

fn applySecrets(
    state: *const State,
    out_arena: Allocator,
    env: aws_config.EnvLookup,
    toml: TomlConfig,
    tls_disabled: bool,
    options: *temporal.client.Options,
) ApplyError!void {
    const o = state.options;
    const api_key_id = mergeField(o.api_key_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID"), toml.api_key_id);
    const client_cert_id = if (tls_disabled) "" else mergeField(o.tls_client_cert_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_ID"), toml.tls.client_cert_id);
    const client_key_id = if (tls_disabled) "" else mergeField(o.tls_client_key_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_KEY_ID"), toml.tls.client_key_id);
    const server_ca_id = if (tls_disabled) "" else mergeField(o.tls_server_ca_cert_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_SERVER_CA_CERT_ID"), toml.tls.server_ca_cert_id);

    if (api_key_id.len == 0 and client_cert_id.len == 0 and client_key_id.len == 0 and server_ca_id.len == 0) {
        return;
    }

    var scratch_arena: std.heap.ArenaAllocator = .init(state.gpa);
    defer scratch_arena.deinit();

    const env_region = env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION");
    var fetcher: SecretFetcher = .{
        .transport = state.transport,
        .scratch = scratch_arena.allocator(),
        .req_template = .{
            .secret_id = "",
            .mode = o.transport,
            .explicit_lambda_endpoint = mergeField(o.lambda_extension_endpoint, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_LAMBDA_EXTENSION_ENDPOINT"), toml.lambda_extension_endpoint),
            .lambda_session_token = o.lambda_session_token,
            .explicit_direct_endpoint = mergeField(o.endpoint_url, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL"), toml.endpoint_url),
            .explicit_region = o.region,
            .env_ext_region = env_region orelse "",
            // Explicit empty TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION clears any TOML-configured region.
            .toml_region = if (env_region != null) "" else toml.region,
            .explicit_credentials = o.credentials,
            .env = env,
        },
    };

    const resolved_api_key = try fetcher.get(
        "api_key",
        api_key_id,
        mergeField(o.api_key_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_JSON_KEY"), toml.api_key_json_key),
    );
    if (resolved_api_key) |v| {
        _ = payload.validateApiKeyUtf8(v) catch {
            log.warn("aws_secrets_manager: secret \"{f}\" for api_key is not valid UTF-8", .{std.zig.fmtString(api_key_id)});
            return error.InvalidApiKeyUtf8;
        };
    }

    const resolved_client_cert = try fetcher.get(
        "tls.client_cert",
        client_cert_id,
        mergeField(o.tls_client_cert_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_JSON_KEY"), toml.tls.client_cert_json_key),
    );
    const resolved_client_key = try fetcher.get(
        "tls.client_private_key",
        client_key_id,
        mergeField(o.tls_client_key_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_KEY_JSON_KEY"), toml.tls.client_key_json_key),
    );
    const resolved_server_ca = try fetcher.get(
        "tls.server_root_ca_cert",
        server_ca_id,
        mergeField(o.tls_server_ca_cert_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_SERVER_CA_CERT_JSON_KEY"), toml.tls.server_ca_cert_json_key),
    );

    // Allocate all output strings before mutating `options` so OOM leaves `options` unchanged.
    const out_api_key = if (resolved_api_key) |v| try out_arena.dupe(u8, v) else null;
    const out_client_cert = if (resolved_client_cert) |v| try out_arena.dupe(u8, v) else null;
    const out_client_key = if (resolved_client_key) |v| try out_arena.dupe(u8, v) else null;
    const out_server_ca = if (resolved_server_ca) |v| try out_arena.dupe(u8, v) else null;

    if (out_api_key) |v| options.api_key = v;
    if (!tls_disabled and options.tls == null) options.tls = .{};
    if (options.tls) |*tls| {
        if (out_client_cert) |v| {
            tls.client_cert = v;
            tls.client_cert_path = "";
        }
        if (out_client_key) |v| {
            tls.client_private_key = v;
            tls.client_private_key_path = "";
        }
        if (out_server_ca) |v| {
            tls.server_root_ca_cert = v;
            tls.server_root_ca_cert_path = "";
        }
    }
}

const SecretFetcher = struct {
    transport: *HttpTransport,
    scratch: Allocator,
    req_template: HttpTransport.FetchRequest,
    cache: [4]struct { secret_id: []const u8, raw_bytes: []const u8 } = undefined,
    cache_len: usize = 0,

    fn get(f: *SecretFetcher, field_name: []const u8, secret_id: []const u8, json_key: []const u8) ApplyError!?[]const u8 {
        if (secret_id.len == 0) return null;
        const raw = for (f.cache[0..f.cache_len]) |entry| {
            if (std.mem.eql(u8, entry.secret_id, secret_id)) break entry.raw_bytes;
        } else blk: {
            var req = f.req_template;
            req.secret_id = secret_id;
            const bytes = try f.transport.fetchSecret(f.scratch, req);
            f.cache[f.cache_len] = .{ .secret_id = secret_id, .raw_bytes = bytes };
            f.cache_len += 1;
            break :blk bytes;
        };
        const value = payload.extractSecretField(f.scratch, raw, json_key) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => {
                log.warn(
                    "aws_secrets_manager: failed to extract {s} from secret \"{f}\" (json_key \"{f}\"): {t}",
                    .{ field_name, std.zig.fmtString(secret_id), std.zig.fmtString(json_key), err },
                );
                return err;
            },
        };
        if (value.len == 0) {
            log.warn(
                "aws_secrets_manager: resolved empty value for {s} from secret \"{f}\" (json_key \"{f}\")",
                .{ field_name, std.zig.fmtString(secret_id), std.zig.fmtString(json_key) },
            );
            return error.MissingSecretValue;
        }
        return value;
    }
};
