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
const Credentials = root.Credentials;
const TransportMode = root.TransportMode;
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

        const region = try dupeIfNonEmpty(a, options.region);
        const endpoint_url = try dupeIfNonEmpty(a, options.endpoint_url);
        const lambda_extension_endpoint = try dupeIfNonEmpty(a, options.lambda_extension_endpoint);
        const lambda_session_token = try dupeIfNonEmpty(a, options.lambda_session_token);
        const api_key_id = try dupeIfNonEmpty(a, options.api_key_id);
        const api_key_json_key = try dupeIfNonEmpty(a, options.api_key_json_key);
        const tls_client_cert_id = try dupeIfNonEmpty(a, options.tls_client_cert_id);
        const tls_client_cert_json_key = try dupeIfNonEmpty(a, options.tls_client_cert_json_key);
        const tls_client_key_id = try dupeIfNonEmpty(a, options.tls_client_key_id);
        const tls_client_key_json_key = try dupeIfNonEmpty(a, options.tls_client_key_json_key);
        const tls_server_ca_cert_id = try dupeIfNonEmpty(a, options.tls_server_ca_cert_id);
        const tls_server_ca_cert_json_key = try dupeIfNonEmpty(a, options.tls_server_ca_cert_json_key);

        const credentials: ?Credentials = if (options.credentials) |c| .{
            .access_key_id = try a.dupe(u8, c.access_key_id),
            .secret_access_key = try a.dupe(u8, c.secret_access_key),
            .session_token = try dupeIfNonEmpty(a, c.session_token),
        } else null;

        const http_transport = try HttpTransport.init(gpa, io, options.timeout);
        errdefer http_transport.deinit();

        const state = try gpa.create(State);
        state.* = .{
            .gpa = gpa,
            .arena = arena,
            .transport = http_transport,
            .mode = options.transport,
            .region = region,
            .endpoint_url = endpoint_url,
            .lambda_extension_endpoint = lambda_extension_endpoint,
            .credentials = credentials,
            .lambda_session_token = lambda_session_token,
            .api_key_id = api_key_id,
            .api_key_json_key = api_key_json_key,
            .tls_client_cert_id = tls_client_cert_id,
            .tls_client_cert_json_key = tls_client_cert_json_key,
            .tls_client_key_id = tls_client_key_id,
            .tls_client_key_json_key = tls_client_key_json_key,
            .tls_server_ca_cert_id = tls_server_ca_cert_id,
            .tls_server_ca_cert_json_key = tls_server_ca_cert_json_key,
            .env = options.env,
            .disable_env = options.disable_env,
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
    mode: TransportMode,
    region: []const u8,
    endpoint_url: []const u8,
    lambda_extension_endpoint: []const u8,
    credentials: ?Credentials,
    lambda_session_token: []const u8,
    api_key_id: []const u8,
    api_key_json_key: []const u8,
    tls_client_cert_id: []const u8,
    tls_client_cert_json_key: []const u8,
    tls_client_key_id: []const u8,
    tls_client_key_json_key: []const u8,
    tls_server_ca_cert_id: []const u8,
    tls_server_ca_cert_json_key: []const u8,
    env: ?*const std.process.Environ.Map,
    disable_env: bool,
};

const TomlConfig = struct {
    api_key_id: ?[]const u8 = null,
    api_key_json_key: ?[]const u8 = null,
    region: ?[]const u8 = null,
    endpoint_url: ?[]const u8 = null,
    lambda_extension_endpoint: ?[]const u8 = null,
    tls_client_cert_id: ?[]const u8 = null,
    tls_client_cert_json_key: ?[]const u8 = null,
    tls_client_key_id: ?[]const u8 = null,
    tls_client_key_json_key: ?[]const u8 = null,
    tls_server_ca_cert_id: ?[]const u8 = null,
    tls_server_ca_cert_json_key: ?[]const u8 = null,
};

const MergedConfig = struct {
    api_key_id: []const u8,
    api_key_json_key: []const u8,
    tls_client_cert_id: []const u8,
    tls_client_cert_json_key: []const u8,
    tls_client_key_id: []const u8,
    tls_client_key_json_key: []const u8,
    tls_server_ca_cert_id: []const u8,
    tls_server_ca_cert_json_key: []const u8,
    endpoint_url: []const u8,
    lambda_extension_endpoint: []const u8,
    env_ext_region: []const u8,
    toml_region: []const u8,
};

const CachedSecret = struct {
    secret_id: []const u8,
    raw_bytes: []const u8,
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
    if (options.lambda_session_token.len > 0) {
        aws_config.validateNoCrLf(options.lambda_session_token) catch {
            log.warn("aws_secrets_manager: Options.lambda_session_token must not contain CR or LF", .{});
            return error.InvalidOptions;
        };
    }
    if (options.region.len > 0) {
        aws_config.validateNoCrLf(options.region) catch {
            log.warn("aws_secrets_manager: Options.region must not contain CR or LF", .{});
            return error.InvalidOptions;
        };
    }
}

fn dupeIfNonEmpty(arena: Allocator, s: []const u8) error{OutOfMemory}![]const u8 {
    return if (s.len > 0) try arena.dupe(u8, s) else "";
}

fn applyConfigExtension(
    ptr: ?*anyopaque,
    input: temporal.client.ConfigExtensionInput,
    options: *temporal.client.Options,
) anyerror!void {
    const state: *const State = @ptrCast(@alignCast(ptr.?));
    const toml = try parseTomlTable(input.table, input.strict);
    const env: aws_config.EnvLookup = if (input.env) |cfg_env| .{ .config_env = cfg_env } else .disabled;
    try applySecrets(state, input.arena, env, toml, input.tls_disabled, options);
}

fn configureClient(
    ptr: ?*anyopaque,
    arena: Allocator,
    options: *temporal.client.Options,
) temporal.Plugin.ConfigureError!void {
    const state: *const State = @ptrCast(@alignCast(ptr.?));
    const env: aws_config.EnvLookup = if (state.disable_env)
        .disabled
    else if (state.env) |env_map|
        .{ .map = env_map }
    else
        .process;

    applySecrets(state, arena, env, .{}, false, options) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidOptions,
    };
}

fn parseTomlTable(maybe_table: ?std.json.ObjectMap, strict: bool) error{InvalidConfig}!TomlConfig {
    var cfg: TomlConfig = .{};
    const table = maybe_table orelse return cfg;

    var it = table.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const val = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "api_key_id")) {
            cfg.api_key_id = try expectTomlString("ext.aws_secrets_manager.api_key_id", val);
        } else if (std.mem.eql(u8, key, "api_key_json_key")) {
            cfg.api_key_json_key = try expectTomlString("ext.aws_secrets_manager.api_key_json_key", val);
        } else if (std.mem.eql(u8, key, "region")) {
            cfg.region = try expectTomlString("ext.aws_secrets_manager.region", val);
        } else if (std.mem.eql(u8, key, "endpoint_url")) {
            cfg.endpoint_url = try expectTomlString("ext.aws_secrets_manager.endpoint_url", val);
        } else if (std.mem.eql(u8, key, "lambda_extension_endpoint")) {
            cfg.lambda_extension_endpoint = try expectTomlString("ext.aws_secrets_manager.lambda_extension_endpoint", val);
        } else if (std.mem.eql(u8, key, "tls")) {
            const tls_table = switch (val) {
                .object => |o| o,
                else => {
                    log.warn("aws_secrets_manager: ext.aws_secrets_manager.tls must be a table", .{});
                    return error.InvalidConfig;
                },
            };
            try parseTomlTlsTable(&cfg, tls_table, strict);
        } else if (strict) {
            log.warn("aws_secrets_manager: unknown key \"{f}\" in ext.aws_secrets_manager", .{std.zig.fmtString(key)});
            return error.InvalidConfig;
        }
    }
    return cfg;
}

fn parseTomlTlsTable(cfg: *TomlConfig, tls_table: std.json.ObjectMap, strict: bool) error{InvalidConfig}!void {
    var it = tls_table.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const val = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "client_cert_id")) {
            cfg.tls_client_cert_id = try expectTomlString("ext.aws_secrets_manager.tls.client_cert_id", val);
        } else if (std.mem.eql(u8, key, "client_cert_json_key")) {
            cfg.tls_client_cert_json_key = try expectTomlString("ext.aws_secrets_manager.tls.client_cert_json_key", val);
        } else if (std.mem.eql(u8, key, "client_key_id")) {
            cfg.tls_client_key_id = try expectTomlString("ext.aws_secrets_manager.tls.client_key_id", val);
        } else if (std.mem.eql(u8, key, "client_key_json_key")) {
            cfg.tls_client_key_json_key = try expectTomlString("ext.aws_secrets_manager.tls.client_key_json_key", val);
        } else if (std.mem.eql(u8, key, "server_ca_cert_id")) {
            cfg.tls_server_ca_cert_id = try expectTomlString("ext.aws_secrets_manager.tls.server_ca_cert_id", val);
        } else if (std.mem.eql(u8, key, "server_ca_cert_json_key")) {
            cfg.tls_server_ca_cert_json_key = try expectTomlString("ext.aws_secrets_manager.tls.server_ca_cert_json_key", val);
        } else if (strict) {
            log.warn("aws_secrets_manager: unknown key \"{f}\" in ext.aws_secrets_manager.tls", .{std.zig.fmtString(key)});
            return error.InvalidConfig;
        }
    }
}

fn expectTomlString(field_path: []const u8, val: std.json.Value) error{InvalidConfig}![]const u8 {
    return switch (val) {
        .string => |s| s,
        else => {
            log.warn("aws_secrets_manager: {s} must be a string", .{field_path});
            return error.InvalidConfig;
        },
    };
}

fn mergeField(explicit: []const u8, env_val: ?[]const u8, toml_val: ?[]const u8) []const u8 {
    if (explicit.len > 0) return explicit;
    if (env_val) |v| return v;
    return toml_val orelse "";
}

fn mergeConfig(state: *const State, env: aws_config.EnvLookup, toml: TomlConfig) MergedConfig {
    const env_region = env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION");
    return .{
        .api_key_id = mergeField(state.api_key_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID"), toml.api_key_id),
        .api_key_json_key = mergeField(state.api_key_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_JSON_KEY"), toml.api_key_json_key),
        .tls_client_cert_id = mergeField(state.tls_client_cert_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_ID"), toml.tls_client_cert_id),
        .tls_client_cert_json_key = mergeField(state.tls_client_cert_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_JSON_KEY"), toml.tls_client_cert_json_key),
        .tls_client_key_id = mergeField(state.tls_client_key_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_KEY_ID"), toml.tls_client_key_id),
        .tls_client_key_json_key = mergeField(state.tls_client_key_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_KEY_JSON_KEY"), toml.tls_client_key_json_key),
        .tls_server_ca_cert_id = mergeField(state.tls_server_ca_cert_id, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_SERVER_CA_CERT_ID"), toml.tls_server_ca_cert_id),
        .tls_server_ca_cert_json_key = mergeField(state.tls_server_ca_cert_json_key, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_SERVER_CA_CERT_JSON_KEY"), toml.tls_server_ca_cert_json_key),
        .endpoint_url = mergeField(state.endpoint_url, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL"), toml.endpoint_url),
        .lambda_extension_endpoint = mergeField(state.lambda_extension_endpoint, env.get("TEMPORAL_EXT_AWS_SECRETS_MANAGER_LAMBDA_EXTENSION_ENDPOINT"), toml.lambda_extension_endpoint),
        .env_ext_region = env_region orelse "",
        // Explicit empty TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION clears any TOML-configured region.
        .toml_region = if (env_region != null) "" else (toml.region orelse ""),
    };
}

fn applySecrets(
    state: *const State,
    out_arena: Allocator,
    env: aws_config.EnvLookup,
    toml: TomlConfig,
    tls_disabled: bool,
    options: *temporal.client.Options,
) ApplyError!void {
    const cfg = mergeConfig(state, env, toml);

    const want_api_key = cfg.api_key_id.len > 0;
    const want_client_cert = !tls_disabled and cfg.tls_client_cert_id.len > 0;
    const want_client_key = !tls_disabled and cfg.tls_client_key_id.len > 0;
    const want_server_ca = !tls_disabled and cfg.tls_server_ca_cert_id.len > 0;

    if (!want_api_key and !want_client_cert and !want_client_key and !want_server_ca) {
        return;
    }

    var scratch_arena: std.heap.ArenaAllocator = .init(state.gpa);
    defer scratch_arena.deinit();
    const scratch = scratch_arena.allocator();

    var cache: [4]CachedSecret = undefined;
    var cache_len: usize = 0;

    const req_template: HttpTransport.FetchRequest = .{
        .secret_id = "",
        .mode = state.mode,
        .explicit_lambda_endpoint = cfg.lambda_extension_endpoint,
        .lambda_session_token = state.lambda_session_token,
        .explicit_direct_endpoint = cfg.endpoint_url,
        .explicit_region = state.region,
        .env_ext_region = cfg.env_ext_region,
        .toml_region = cfg.toml_region,
        .explicit_credentials = state.credentials,
        .env = env,
    };

    var resolved_api_key: ?[]const u8 = null;
    if (want_api_key) {
        const value = try fetchAndExtract(state, scratch, &cache, &cache_len, req_template, "api_key", cfg.api_key_id, cfg.api_key_json_key);
        _ = payload.validateApiKeyUtf8(value) catch {
            log.warn("aws_secrets_manager: secret \"{f}\" for api_key is not valid UTF-8", .{std.zig.fmtString(cfg.api_key_id)});
            return error.InvalidApiKeyUtf8;
        };
        resolved_api_key = value;
    }

    const resolved_client_cert: ?[]const u8 = if (want_client_cert)
        try fetchAndExtract(state, scratch, &cache, &cache_len, req_template, "tls.client_cert", cfg.tls_client_cert_id, cfg.tls_client_cert_json_key)
    else
        null;

    const resolved_client_key: ?[]const u8 = if (want_client_key)
        try fetchAndExtract(state, scratch, &cache, &cache_len, req_template, "tls.client_private_key", cfg.tls_client_key_id, cfg.tls_client_key_json_key)
    else
        null;

    const resolved_server_ca: ?[]const u8 = if (want_server_ca)
        try fetchAndExtract(state, scratch, &cache, &cache_len, req_template, "tls.server_root_ca_cert", cfg.tls_server_ca_cert_id, cfg.tls_server_ca_cert_json_key)
    else
        null;

    // Allocate all output strings before mutating `options` so OOM leaves `options` unchanged.
    const out_api_key = if (resolved_api_key) |v| try out_arena.dupe(u8, v) else null;
    const out_client_cert = if (resolved_client_cert) |v| try out_arena.dupe(u8, v) else null;
    const out_client_key = if (resolved_client_key) |v| try out_arena.dupe(u8, v) else null;
    const out_server_ca = if (resolved_server_ca) |v| try out_arena.dupe(u8, v) else null;

    if (out_api_key) |v| {
        options.api_key = v;
        if (!tls_disabled and options.tls == null) options.tls = .{};
    }

    if (out_client_cert != null or out_client_key != null or out_server_ca != null) {
        if (options.tls == null) options.tls = .{};
        const tls = &options.tls.?;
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

fn fetchAndExtract(
    state: *const State,
    scratch: Allocator,
    cache: *[4]CachedSecret,
    cache_len: *usize,
    req_template: HttpTransport.FetchRequest,
    field_name: []const u8,
    secret_id: []const u8,
    json_key: []const u8,
) ApplyError![]const u8 {
    const raw = try fetchCached(state, scratch, cache, cache_len, req_template, secret_id);
    const value = payload.extractSecretField(scratch, raw, json_key) catch |err| switch (err) {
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

fn fetchCached(
    state: *const State,
    scratch: Allocator,
    cache: *[4]CachedSecret,
    cache_len: *usize,
    req_template: HttpTransport.FetchRequest,
    secret_id: []const u8,
) HttpTransport.FetchError![]const u8 {
    for (cache[0..cache_len.*]) |entry| {
        if (std.mem.eql(u8, entry.secret_id, secret_id)) return entry.raw_bytes;
    }
    var req = req_template;
    req.secret_id = secret_id;
    const raw = try state.transport.fetchSecret(scratch, req);
    cache[cache_len.*] = .{ .secret_id = secret_id, .raw_bytes = raw };
    cache_len.* += 1;
    return raw;
}
