const std = @import("std");
const testing = std.testing;
const root = @import("root.zig");
const aws_config = @import("aws_config.zig");

test "EnvLookup supports map, config_env, process, and disabled" {
    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    try env_map.put("AWS_REGION", "us-west-2");

    const from_map: aws_config.EnvLookup = .{ .map = &env_map };
    try testing.expectEqualStrings("us-west-2", from_map.get("AWS_REGION").?);
    try testing.expectEqual(@as(?[]const u8, null), from_map.get("MISSING_VAR"));

    const from_cfg: aws_config.EnvLookup = .{ .config_env = .{ .map = &env_map } };
    try testing.expectEqualStrings("us-west-2", from_cfg.get("AWS_REGION").?);

    const disabled: aws_config.EnvLookup = .disabled;
    try testing.expectEqual(@as(?[]const u8, null), disabled.get("AWS_REGION"));
    try testing.expectEqual(@as(?[]const u8, null), disabled.get("PATH"));

    const proc: aws_config.EnvLookup = .process;
    try testing.expectEqual(@as(?[]const u8, null), proc.get("TEMPORAL_AWS_SECRETS_MANAGER_UNSET_VAR_9999"));
}

test "validateEndpointUrl accepts valid http and https endpoints" {
    const valid = [_][]const u8{
        "https://secretsmanager.us-east-1.amazonaws.com",
        "https://secretsmanager.us-east-1.amazonaws.com:443/",
        "http://127.0.0.1:2773",
        "http://localhost:8080/v1/secrets",
        "https://internal-proxy.example.com:8443/aws/sm",
    };

    for (valid) |url| {
        const uri = try aws_config.validateEndpointUrl(url);
        try testing.expect(std.mem.eql(u8, uri.scheme, "http") or std.mem.eql(u8, uri.scheme, "https"));
    }
}

test "validateEndpointUrl rejects invalid schemes, hosts, userinfo, queries, fragments, and paths" {
    const invalid = [_][]const u8{
        "",
        "not-a-url",
        "ftp://example.com",
        "file:///etc/passwd",
        "HTTP://example.com",
        "HTTPS://example.com",
        "Http://example.com",
        "http://",
        "http:///path",
        "http://:8080",
        "http://[::1]:2773",
        "http://bad_host.example.com",
        "http://-leading-dash.example.com",
        "http://double..dot.example.com",
        "https://user:pass@example.com",
        "https://user@example.com",
        "https://:pass@example.com",
        "https://@example.com",
        "https://example.com?secretId=foo",
        "https://example.com/path?x=1",
        "https://example.com#section",
        "https://example.com/path#frag",
        "https://example.com/has space",
        "https://example.com/has\ttab",
        "https://example.com/has\rcr",
        "https://example.com/has\nlf",
        "https://example.com/del\x7fchar",
        "https://example.com/caf\xc3\xa9",
    };

    for (invalid) |url| {
        try testing.expectError(error.InvalidEndpoint, aws_config.validateEndpointUrl(url));
    }
}

test "validateNoCrLf and validateCredentials reject empty keys and CR/LF injection" {
    try aws_config.validateNoCrLf("clean value\twith spaces");
    try testing.expectError(error.InvalidValue, aws_config.validateNoCrLf("bad\rvalue"));
    try testing.expectError(error.InvalidValue, aws_config.validateNoCrLf("bad\nvalue"));
    try testing.expectError(error.InvalidValue, aws_config.validateNoCrLf("bad\r\nvalue"));

    try aws_config.validateCredentials(.{
        .access_key_id = "TESTACCESSKEYID00001",
        .secret_access_key = "test-secret",
        .session_token = "test-token",
    });
    try aws_config.validateCredentials(.{
        .access_key_id = "TESTACCESSKEYID00001",
        .secret_access_key = "test-secret",
    });

    const bad_creds = [_]root.Credentials{
        .{ .access_key_id = "", .secret_access_key = "secret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "" },
        .{ .access_key_id = "TEST\rKEY", .secret_access_key = "secret" },
        .{ .access_key_id = "TEST\nKEY", .secret_access_key = "secret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "sec\rret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "sec\nret" },
        .{ .access_key_id = "TESTKEY", .secret_access_key = "secret", .session_token = "tok\r\nen" },
    };
    for (bad_creds) |creds| {
        try testing.expectError(error.InvalidCredentials, aws_config.validateCredentials(creds));
    }
}

test "parseLambdaPort accepts 1..=65535 and rejects 0, overflow, whitespace, and non-digits" {
    try testing.expectEqual(@as(u16, 1), try aws_config.parseLambdaPort("1"));
    try testing.expectEqual(@as(u16, 2773), try aws_config.parseLambdaPort("2773"));
    try testing.expectEqual(@as(u16, 65535), try aws_config.parseLambdaPort("65535"));

    const invalid = [_][]const u8{ "", "0", "0000", "65536", "999999", "-1", "+2773", "2_773", " 2773", "2773 ", "2773\n", "abc", "27a3" };
    for (invalid) |text| {
        try testing.expectError(error.InvalidPort, aws_config.parseLambdaPort(text));
    }
}

test "regionFromArn extracts region from valid Secrets Manager ARNs only" {
    try testing.expectEqualStrings(
        "us-east-1",
        aws_config.regionFromArn("arn:aws:secretsmanager:us-east-1:123456789012:secret:my-secret-AbCdEf").?,
    );
    try testing.expectEqualStrings(
        "cn-north-1",
        aws_config.regionFromArn("arn:aws-cn:secretsmanager:cn-north-1:123456789012:secret:prod/temporal/key-123456").?,
    );
    try testing.expectEqualStrings(
        "us-gov-west-1",
        aws_config.regionFromArn("arn:aws-us-gov:secretsmanager:us-gov-west-1:123456789012:secret:team:key-123456").?,
    );

    const non_matching = [_][]const u8{
        "",
        "my-secret-name",
        "prod/temporal/api-key",
        "arn:aws:ssm:us-east-1:123456789012:parameter/foo",
        "arn::secretsmanager:us-east-1:123456789012:secret:foo",
        "arn:aws:secretsmanager::123456789012:secret:foo",
        "arn:aws:secretsmanager:us-east-1.evil:123456789012:secret:foo",
        "arn:aws:secretsmanager:us-east-1::secret:foo",
        "arn:aws:secretsmanager:us-east-1:123456789012:other:foo",
        "arn:aws:secretsmanager:us-east-1:123456789012:secret",
        "arn:aws:secretsmanager:us-east-1:123456789012:secret:",
    };
    for (non_matching) |id| {
        try testing.expectEqual(@as(?[]const u8, null), aws_config.regionFromArn(id));
    }
}

test "parseIniProfileKey handles credentials and config sections, comments, whitespace, and CR/LF" {
    const creds_ini =
        \\# Full line comment
        \\; Semicolon comment
        \\[default]
        \\aws_access_key_id = TESTKEYDEFAULT00001
        \\  aws_secret_access_key =   default-secret-val  
        \\
        \\[dev] # inline section comment
        \\aws_access_key_id=TESTKEYDEV000000002
        \\aws_secret_access_key=dev-secret-val
        \\aws_session_token = dev-session-tok
    ;

    try testing.expectEqualStrings(
        "TESTKEYDEFAULT00001",
        (try aws_config.parseIniProfileKey(creds_ini, "default", "aws_access_key_id", .credentials)).?,
    );
    try testing.expectEqualStrings(
        "default-secret-val",
        (try aws_config.parseIniProfileKey(creds_ini, "default", "aws_secret_access_key", .credentials)).?,
    );
    try testing.expectEqual(
        @as(?[]const u8, null),
        try aws_config.parseIniProfileKey(creds_ini, "default", "aws_session_token", .credentials),
    );
    try testing.expectEqualStrings(
        "TESTKEYDEV000000002",
        (try aws_config.parseIniProfileKey(creds_ini, "dev", "aws_access_key_id", .credentials)).?,
    );
    try testing.expectEqualStrings(
        "dev-session-tok",
        (try aws_config.parseIniProfileKey(creds_ini, "dev", "aws_session_token", .credentials)).?,
    );
    try testing.expectEqual(
        @as(?[]const u8, null),
        try aws_config.parseIniProfileKey(creds_ini, "missing", "aws_access_key_id", .credentials),
    );

    const config_ini =
        \\[default]
        \\region = us-east-1
        \\
        \\[dev]
        \\region = should-not-match-without-profile-prefix
        \\
        \\[profile dev]
        \\region = eu-west-1
        \\
        \\[profile   staging]
        \\region = ap-southeast-1
    ;
    try testing.expectEqualStrings(
        "us-east-1",
        (try aws_config.parseIniProfileKey(config_ini, "default", "region", .config)).?,
    );
    try testing.expectEqualStrings(
        "eu-west-1",
        (try aws_config.parseIniProfileKey(config_ini, "dev", "region", .config)).?,
    );
    try testing.expectEqualStrings(
        "ap-southeast-1",
        (try aws_config.parseIniProfileKey(config_ini, "staging", "region", .config)).?,
    );

    const crlf_ini = "[default]\r\nregion = us-west-2\r\n";
    try testing.expectEqualStrings(
        "us-west-2",
        (try aws_config.parseIniProfileKey(crlf_ini, "default", "region", .config)).?,
    );

    const bare_cr_ini = "[default]\nregion = us-east-1\rinjected\n";
    try testing.expectError(
        error.InvalidIniValue,
        aws_config.parseIniProfileKey(bare_cr_ini, "default", "region", .config),
    );
}

test "resolveCredentials follows explicit > env > shared file precedence and custom paths/profiles" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(testing.io, "home/.aws");
    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "home/.aws/credentials",
        .data =
        \\[default]
        \\aws_access_key_id = TESTKEYHOME00000001
        \\aws_secret_access_key = home-default-secret
        \\
        \\[work]
        \\aws_access_key_id = TESTKEYWORK00000002
        \\aws_secret_access_key = work-secret
        \\aws_session_token = work-token
        \\
        \\[incomplete]
        \\aws_access_key_id = TESTKEYONLY00000003
        ,
    });
    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "custom_creds",
        .data =
        \\[custom-prof]
        \\aws_access_key_id = TESTKEYCUST00000004
        \\aws_secret_access_key = custom-secret
        ,
    });

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const home_dir = try std.Io.Dir.path.join(arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "home" });
    const custom_file = try std.Io.Dir.path.join(arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "custom_creds" });

    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    try env_map.put("HOME", home_dir);

    // 1. Default profile from $HOME/.aws/credentials.
    const from_home = (try aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map })).?;
    try testing.expectEqualStrings("TESTKEYHOME00000001", from_home.access_key_id);
    try testing.expectEqualStrings("home-default-secret", from_home.secret_access_key);
    try testing.expectEqualStrings("", from_home.session_token);

    // 2. AWS_DEFAULT_PROFILE and AWS_PROFILE precedence.
    try env_map.put("AWS_DEFAULT_PROFILE", "work");
    const from_default_prof = (try aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map })).?;
    try testing.expectEqualStrings("TESTKEYWORK00000002", from_default_prof.access_key_id);
    try testing.expectEqualStrings("work-token", from_default_prof.session_token);

    try env_map.put("AWS_SHARED_CREDENTIALS_FILE", custom_file);
    try env_map.put("AWS_PROFILE", "custom-prof");
    const from_custom = (try aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map })).?;
    try testing.expectEqualStrings("TESTKEYCUST00000004", from_custom.access_key_id);
    try testing.expectEqualStrings("custom-secret", from_custom.secret_access_key);

    // 3. Env credentials override shared file.
    try env_map.put("AWS_ACCESS_KEY_ID", "TESTKEYENV000000005");
    try env_map.put("AWS_SECRET_ACCESS_KEY", "env-secret");
    try env_map.put("AWS_SESSION_TOKEN", "env-token");
    const from_env = (try aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map })).?;
    try testing.expectEqualStrings("TESTKEYENV000000005", from_env.access_key_id);
    try testing.expectEqualStrings("env-secret", from_env.secret_access_key);
    try testing.expectEqualStrings("env-token", from_env.session_token);

    // 4. Explicit credentials override env and shared file.
    const explicit = (try aws_config.resolveCredentials(arena, testing.io, .{
        .access_key_id = "TESTKEYEXPLICIT0006",
        .secret_access_key = "explicit-secret",
    }, .{ .map = &env_map })).?;
    try testing.expectEqualStrings("TESTKEYEXPLICIT0006", explicit.access_key_id);
    try testing.expectEqualStrings("explicit-secret", explicit.secret_access_key);
    try testing.expectEqualStrings("", explicit.session_token);

    // 5. Partial env credentials fail instead of falling through to file.
    _ = env_map.swapRemove("AWS_SECRET_ACCESS_KEY");
    try testing.expectError(
        error.IncompleteEnvCredentials,
        aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map }),
    );
    _ = env_map.swapRemove("AWS_ACCESS_KEY_ID");
    try env_map.put("AWS_SECRET_ACCESS_KEY", "only-secret");
    try testing.expectError(
        error.IncompleteEnvCredentials,
        aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map }),
    );
    _ = env_map.swapRemove("AWS_SECRET_ACCESS_KEY");
    _ = env_map.swapRemove("AWS_SESSION_TOKEN");

    // 6. Incomplete credentials in file return error.
    _ = env_map.swapRemove("AWS_SHARED_CREDENTIALS_FILE");
    try env_map.put("AWS_PROFILE", "incomplete");
    try testing.expectError(
        error.IncompleteFileCredentials,
        aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map }),
    );

    // 7. Missing file returns null; unreadable path (directory) returns CredentialsFileReadFailed.
    try env_map.put("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/temporal/aws/credentials");
    try testing.expectEqual(
        @as(?root.Credentials, null),
        try aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map }),
    );
    try env_map.put("AWS_SHARED_CREDENTIALS_FILE", home_dir);
    try testing.expectError(
        error.CredentialsFileReadFailed,
        aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &env_map }),
    );

    // 8. USERPROFILE fallback works when HOME is absent; disabled returns null.
    var win_env: std.process.Environ.Map = .init(testing.allocator);
    defer win_env.deinit();
    try win_env.put("USERPROFILE", home_dir);
    const from_userprofile = (try aws_config.resolveCredentials(arena, testing.io, null, .{ .map = &win_env })).?;
    try testing.expectEqualStrings("TESTKEYHOME00000001", from_userprofile.access_key_id);

    try testing.expectEqual(
        @as(?root.Credentials, null),
        try aws_config.resolveCredentials(arena, testing.io, null, .disabled),
    );
}

test "resolveRegion follows full precedence chain and supports custom config files/profiles" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.createDirPath(testing.io, "home/.aws");
    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "home/.aws/config",
        .data =
        \\[default]
        \\region = us-east-2
        \\
        \\[profile prod]
        \\region = eu-central-1
        ,
    });
    try tmp.dir.writeFile(testing.io, .{
        .sub_path = "custom_config",
        .data =
        \\[profile custom]
        \\region = ap-northeast-1
        ,
    });

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const home_dir = try std.Io.Dir.path.join(arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "home" });
    const custom_cfg = try std.Io.Dir.path.join(arena, &.{ ".zig-cache", "tmp", &tmp.sub_path, "custom_config" });
    const arn = "arn:aws:secretsmanager:ca-central-1:123456789012:secret:key-AbCdEf";

    var env_map: std.process.Environ.Map = .init(testing.allocator);
    defer env_map.deinit();
    try env_map.put("HOME", home_dir);

    // 6. Config file default profile.
    try testing.expectEqualStrings(
        "us-east-2",
        (try aws_config.resolveRegion(arena, testing.io, "", "", "", "plain-name", .{ .map = &env_map })).?,
    );
    // Custom AWS_PROFILE in default config file.
    try env_map.put("AWS_PROFILE", "prod");
    try testing.expectEqualStrings(
        "eu-central-1",
        (try aws_config.resolveRegion(arena, testing.io, "", "", "", "plain-name", .{ .map = &env_map })).?,
    );
    // Custom AWS_CONFIG_FILE.
    try env_map.put("AWS_CONFIG_FILE", custom_cfg);
    try env_map.put("AWS_PROFILE", "custom");
    try testing.expectEqualStrings(
        "ap-northeast-1",
        (try aws_config.resolveRegion(arena, testing.io, "", "", "", "plain-name", .{ .map = &env_map })).?,
    );
    // 5b. AWS_DEFAULT_REGION overrides config file.
    try env_map.put("AWS_DEFAULT_REGION", "sa-east-1");
    try testing.expectEqualStrings(
        "sa-east-1",
        (try aws_config.resolveRegion(arena, testing.io, "", "", "", "plain-name", .{ .map = &env_map })).?,
    );
    // 5a. AWS_REGION overrides AWS_DEFAULT_REGION.
    try env_map.put("AWS_REGION", "us-west-1");
    try testing.expectEqualStrings(
        "us-west-1",
        (try aws_config.resolveRegion(arena, testing.io, "", "", "", "plain-name", .{ .map = &env_map })).?,
    );
    // 4. ARN region overrides AWS_REGION.
    try testing.expectEqualStrings(
        "ca-central-1",
        (try aws_config.resolveRegion(arena, testing.io, "", "", "", arn, .{ .map = &env_map })).?,
    );
    // 3. toml_region overrides ARN.
    try testing.expectEqualStrings(
        "eu-north-1",
        (try aws_config.resolveRegion(arena, testing.io, "", "", "eu-north-1", arn, .{ .map = &env_map })).?,
    );
    // 2. env_ext_region overrides toml_region.
    try testing.expectEqualStrings(
        "me-south-1",
        (try aws_config.resolveRegion(arena, testing.io, "", "me-south-1", "eu-north-1", arn, .{ .map = &env_map })).?,
    );
    // 1. explicit_region overrides everything.
    try testing.expectEqualStrings(
        "us-east-1",
        (try aws_config.resolveRegion(arena, testing.io, "us-east-1", "me-south-1", "eu-north-1", arn, .{ .map = &env_map })).?,
    );

    // Missing config file returns null; invalid region returns InvalidRegion.
    try testing.expectEqual(
        @as(?[]const u8, null),
        try aws_config.resolveRegion(arena, testing.io, "", "", "", "plain-name", .disabled),
    );
    try testing.expectError(
        error.InvalidRegion,
        aws_config.resolveRegion(arena, testing.io, "us-east-1.evil", "", "", "", .disabled),
    );
}

test "defaultSecretsManagerEndpoint builds endpoint and rejects invalid regions" {
    const alloc = testing.allocator;
    const ep = try aws_config.defaultSecretsManagerEndpoint(alloc, "us-east-1");
    defer alloc.free(ep);
    try testing.expectEqualStrings("https://secretsmanager.us-east-1.amazonaws.com", ep);

    const too_long: [64]u8 = @splat('a');
    const invalid = [_][]const u8{
        "",
        "us-east-1.evil.com",
        "us_east_1",
        "-us-east-1",
        "us-east-1-",
        "us east 1",
        "us-east-1/path",
        &too_long,
    };
    for (invalid) |r| {
        try testing.expectError(error.InvalidRegion, aws_config.defaultSecretsManagerEndpoint(alloc, r));
    }
}
