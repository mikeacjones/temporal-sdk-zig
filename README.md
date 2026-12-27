# Temporal Zig SDK (unofficial) [![CI](https://github.com/mikeacjones/temporal-sdk-zig/actions/workflows/ci.yml/badge.svg?event=push)](https://github.com/mikeacjones/temporal-sdk-zig/actions/workflows/ci.yml) [![Samples](https://github.com/mikeacjones/temporal-sdk-zig/actions/workflows/samples.yml/badge.svg?event=push)](https://github.com/mikeacjones/temporal-sdk-zig/actions/workflows/samples.yml)

> [!WARNING]
> This is an unofficial, community-built SDK. Temporal Technologies does not maintain, support, or endorse it. It is in early development, its APIs will change without notice, and it is not ready for production use. For supported SDKs, see [Temporal's SDK documentation](https://docs.temporal.io/develop).

[Temporal](https://github.com/temporalio/temporal) is a distributed, scalable, durable, and highly available orchestration engine used to execute asynchronous long-running business logic in a scalable and resilient way.

The Temporal Zig SDK is a framework for authoring workflows and activities in Zig. It is built on Temporal's [Rust Core SDK](https://github.com/temporalio/sdk-core), the same core several of Temporal's official SDKs use. It is a standalone, Zig-first SDK: it aims for feature parity with Temporal's other SDKs, with every feature designed the Zig way. If you know another Temporal SDK, [Coming from another Temporal SDK](#coming-from-another-temporal-sdk) maps its concepts to this SDK's; [docs/concepts.md](docs/concepts.md) explains the deterministic workflow `Io`, errors and failures, and memory ownership; and the API reference is at <https://mikeacjones.github.io/temporal-sdk-zig/> (`zig build docs` builds it locally).

## Contents

- [Quick start](#quick-start)
  - [Installation](#installation)
  - [Implementing a workflow](#implementing-a-workflow)
  - [Running a worker](#running-a-worker)
  - [Starting a workflow](#starting-a-workflow)
  - [Next steps](#next-steps)
- [Usage](#usage)
  - [Client](#client)
    - [Connecting](#connecting)
    - [Proxy, keep-alive, and worker heartbeats](#proxy-keep-alive-and-worker-heartbeats)
    - [Starting workflows](#starting-workflows)
    - [Signals, queries, and updates](#signals-queries-and-updates)
    - [Describing, listing, cancelling, and terminating](#describing-listing-cancelling-and-terminating)
    - [Schedules](#schedules)
    - [Standalone activities](#standalone-activities)
    - [Completing activities asynchronously](#completing-activities-asynchronously)
    - [Pausing, unpausing, and resetting workflow activities](#pausing-unpausing-and-resetting-workflow-activities)
    - [Worker deployments](#worker-deployments)
    - [Workflow reset and execution options](#workflow-reset-and-execution-options)
    - [Namespaces and raw service access](#namespaces-and-raw-service-access)
    - [Cloud Operations API](#cloud-operations-api)
  - [Workflows](#workflows)
    - [Definition](#definition)
    - [Determinism](#determinism)
    - [Activities and local activities](#activities-and-local-activities)
    - [Timers and conditions](#timers-and-conditions)
    - [Concurrency](#concurrency)
    - [Signals, queries, and updates](#signals-queries-and-updates-1)
    - [Child workflows](#child-workflows)
    - [External workflows](#external-workflows)
      - [Signal-with-start from a workflow](#signal-with-start-from-a-workflow)
    - [Continue-as-new](#continue-as-new)
    - [Cancellation](#cancellation)
    - [Versioning and patching](#versioning-and-patching)
    - [Side effects, memo, and search attributes](#side-effects-memo-and-search-attributes)
    - [Sessions](#sessions)
    - [Dynamic workflows](#dynamic-workflows)
    - [Workflow info](#workflow-info)
    - [Failure policy](#failure-policy)
    - [Stack trace query](#stack-trace-query)
    - [Stack trace and metadata queries](#stack-trace-and-metadata-queries)
    - [Event groups](#event-groups)
  - [Activities](#activities)
    - [Definition](#definition-1)
    - [Context](#context)
    - [Heartbeating and cancellation](#heartbeating-and-cancellation)
    - [Asynchronous completion](#asynchronous-completion)
    - [Failures](#failures)
    - [Dynamic activities](#dynamic-activities)
  - [Workers](#workers)
    - [Running and stopping](#running-and-stopping)
    - [Options](#options)
    - [Shutdown](#shutdown)
    - [Versioning](#versioning)
    - [Sessions](#sessions-1)
    - [Workflow memory limit](#workflow-memory-limit)
    - [Deadlock detection](#deadlock-detection)
    - [Poller behavior](#poller-behavior)
    - [Tuning](#tuning)
    - [Plugins](#plugins)
  - [Data conversion](#data-conversion)
    - [Payloads](#payloads)
    - [Payload codecs](#payload-codecs)
    - [Failures](#failures-1)
    - [Payload size limits](#payload-size-limits)
    - [External payload storage](#external-payload-storage)
    - [Remote codec client](#remote-codec-client)
  - [Testing](#testing)
    - [Workflow environment](#workflow-environment)
    - [Time skipping](#time-skipping)
    - [Time skipping v2 (experimental)](#time-skipping-v2-experimental)
    - [Activity environment](#activity-environment)
    - [Replaying histories](#replaying-histories)
    - [Metrics recorder](#metrics-recorder)
  - [Observability](#observability)
    - [Logging](#logging)
    - [Metrics](#metrics)
    - [Interceptors](#interceptors)
    - [Context propagation](#context-propagation)
    - [Tracing](#tracing)
  - [Nexus](#nexus)
    - [Services and handlers](#services-and-handlers)
    - [Dynamic operation handlers](#dynamic-operation-handlers)
    - [Calling operations from workflows](#calling-operations-from-workflows)
    - [Serving operations](#serving-operations)
    - [Standalone operations](#standalone-operations)
    - [Completion callbacks](#completion-callbacks)
  - [Contrib](#contrib)
    - [Workflow streams](#workflow-streams)
    - [AWS Secrets Manager](#aws-secrets-manager)
- [Coming from another Temporal SDK](#coming-from-another-temporal-sdk)
- [Parity](#parity)
- [Versioning](#versioning-1)
- [Development](#development)
  - [Prerequisites](#prerequisites)
  - [Building and testing](#building-and-testing)
  - [Generated code and the Rust core](#generated-code-and-the-rust-core)
  - [Repository layout](#repository-layout)
- [Contributing](#contributing)
- [License](#license)

## Quick start

This section builds a workflow that calls one activity, a worker that runs both, and a program that starts the workflow and prints its result.

### Installation

You need Zig 0.17.1. Add the latest release, `v0.1.0-alpha.1`, to your project's `build.zig.zon`:

```bash
zig fetch --save=temporal https://github.com/mikeacjones/temporal-sdk-zig/releases/download/v0.1.0-alpha.1/temporal-sdk-zig-0.1.0-alpha.1.tar.gz
```

and import the module in `build.zig`:

<!-- example: unchecked -->
```zig
const temporal = b.dependency("temporal", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("temporal", temporal.module("temporal"));
```

A release needs no Rust toolchain: its build links a prebuilt core library for your target, which Zig fetches on first use. Prebuilt libraries exist for `aarch64-macos`, `aarch64-linux-gnu`, `x86_64-linux-gnu`, `aarch64-linux-musl`, and `x86_64-linux-musl`; for any other target, the build stops and says so. [docs/releasing.md](docs/releasing.md) has the support policy, including the glibc the gnu libraries need. `v0.1.0-alpha.1` is an alpha: until the SDK reaches parity, a minor release may break the API. Fetch the release tarball, not the repository: `zig fetch` of a git URL leaves out the sdk-core submodule, so its build can't link the core. The [releases page](https://github.com/mikeacjones/temporal-sdk-zig/releases) lists every release with its notes and the `zig fetch` command for it.

To build from source instead, for another target or for unreleased changes, clone the SDK with its submodule next to your project and depend on it by path. The build then compiles the Rust core with cargo, so it needs a Rust toolchain installed through [rustup](https://rustup.rs), which installs the pinned Rust version on first use. You don't need `protoc`.

```bash
git clone --recursive https://github.com/mikeacjones/temporal-sdk-zig
```

<!-- example: unchecked -->
```zig
.dependencies = .{
    .temporal = .{ .path = "../temporal-sdk-zig" },
},
```

### Implementing a workflow

A workflow is deterministic code that orchestrates activities, and an activity is ordinary code that may do I/O and fail. `temporal.activity.Def` and `temporal.workflow.Def` name each one; workers register the resulting types and clients start them, so argument and result types are checked at compile time.

<!-- example: quickstart-workflow -->
```zig
const activity = temporal.activity;
const workflow = temporal.workflow;

fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hello, {s}!", .{name});
}

pub const Greet = activity.Def("greet", greet);

fn greeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const future = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name});
    return future.get();
}

pub const Greeting = workflow.Def("greeting", greeting);
```
Notes:
- Allocate an activity's result from `ctx.allocator()`, which lives until the result has been reported.
- `ctx.executeActivity` returns a future; `get` waits for the activity's result or error. `start_to_close_timeout` or `schedule_to_close_timeout` is required.
- Workflow code must stay deterministic: no threads, wall-clock time, randomness, or I/O outside the workflow's `std.Io`.
- The name given to `Def` ("greeting", "greet") is the type name the server records, not the Zig identifier.

### Running a worker

A worker polls one task queue and runs the workflows and activities registered with it. `temporal.client.Client.connect` opens a connection, and `temporal.worker.Worker.init` creates a worker on it.

<!-- example: quickstart-worker -->
```zig
pub fn runWorker(gpa: std.mem.Allocator, io: std.Io, options: temporal.client.Options) !void {
    var client = try temporal.client.Client.connect(gpa, io, options);
    defer client.close();

    var worker = try temporal.worker.Worker.init(gpa, io, &client, "greetings", .{});
    defer worker.deinit();
    try worker.registerWorkflow(Greeting);
    try worker.registerActivity(Greet);

    // Polls the task queue until the process gets SIGINT or SIGTERM.
    try worker.runUntilSignal();
}
```
Notes:
- In a program, `options` usually comes from `temporal.client.loadDefaultOptions(arena)`: the Temporal config file and `TEMPORAL_*` environment variables, defaulting to `localhost:7233` and the `default` namespace, where `temporal server start-dev` runs a local server.
- `Worker.runUntilSignal` returns after SIGINT or SIGTERM once in-flight work has finished. `Worker.run` runs until another thread calls `Worker.stop`. Both return an error instead when the worker can't start or polling fails for good; see [Running and stopping](#running-and-stopping).
- Registering a name twice returns `error.AlreadyRegistered`.
- The client must outlive its workers. Both are heavyweight: create them once per process.

### Starting a workflow

A client starts a workflow by its definition and gets back a handle to the run, which waits for the result.

<!-- example: quickstart-starter -->
```zig
pub fn startGreeting(gpa: std.mem.Allocator, io: std.Io, arena: std.mem.Allocator, options: temporal.client.Options) ![]const u8 {
    var client = try temporal.client.Client.connect(gpa, io, options);
    defer client.close();

    var run = try client.executeWorkflow(Greeting, .{
        .id = "greeting-world",
        .task_queue = "greetings",
    }, .{"World"});
    defer run.deinit();

    // Waits for the workflow to complete; the result is allocated from `arena`.
    const result = try run.get(arena);
    std.log.info("workflow result: {s}", .{result});
    return result;
}
```
Notes:
- `get` waits for the workflow to close, following continue-as-new, and allocates the result from the allocator passed to it. Free the handle with `deinit`.
- A failed workflow is `error.WorkflowFailed` from `get`; read the failure with `run.failure()`.
- By default, starting a workflow ID that a running run holds, or a closed run that `id_reuse_policy` keeps from reuse, returns `error.WorkflowExecutionAlreadyStarted`. An empty `task_queue` returns `error.InvalidOptions` before any call.

### Next steps

- [samples](samples) has a complete program for each feature, each with tests that run against a dev server.
- [PARITY.md](PARITY.md) has the feature table, which says for each feature of Temporal's SDKs whether this SDK supports it, and the list of samples with the features they demonstrate.
- [Temporal's documentation](https://docs.temporal.io) explains the concepts: workflows, activities, task queues, and workers.
- The rest of this README documents the API area by area.

## Usage

The SDK's public API is the `temporal` module: `temporal.client`, `temporal.worker`, `temporal.workflow`, `temporal.activity`, `temporal.converter`, `temporal.testing`, and the smaller namespaces the sections below introduce. The API follows a few conventions throughout:

- Functions that allocate or do I/O take an explicit `std.mem.Allocator` and `std.Io`.
- Options are struct literals with defaults, not functional options or context derivation.
- Workflows, signals, queries, updates, and activities have comptime-typed definitions shared by the client and the worker, so calls check argument and result types at compile time.
- Workflow code runs on a deterministic `std.Io`: `io.sleep` is a durable timer, `io.now` is workflow time, and `std.Io` futures, `Select`, `Mutex`, and `Queue` work inside workflows unchanged.

### Client

`temporal.client.Client` connects to one server and namespace. It starts and manages workflows, schedules, and standalone activities, and completes activities from outside a worker. Every handle it returns owns its IDs: free it with `deinit`.

One client may be used from several threads at once: by the workers built on it, by their activities and Nexus handlers (`ctx.client()`), and by application threads. Every call that talks to the server (start, signal, query, update, describe, list and count, cancel, terminate and reset, history, schedules, worker deployments, standalone activities and Nexus operations, asynchronous activity completion and heartbeats, `checkHealth`, `callService`), and `reconnect`, `updateApiKey`, `updateHeaders`, `metrics`, `forNamespace` and `withRpcOptions`, is safe to make concurrently: each call allocates its own scratch memory and the connection is thread-safe. `close` is the exception: no call may be running on the client when it is closed, and it must not race `reconnect`. The handles and iterators a call returns are used by one thread at a time unless their own documentation says otherwise, and the arena passed to a call is the caller's and is not locked.

#### Connecting

`Client.connect` takes `client.Options`: address, namespace, TLS, API key, headers, retry policy, codecs, interceptors, and more. `client.loadOptions` reads them from a config file profile and the environment; `client.loadDefaultOptions` uses the default profile.

<!-- example: client-connect -->
```zig
var cloud = try temporal.client.Client.connect(gpa, io, .{
    .host_port = "my-namespace.a1b2c.tmprl.cloud:7233",
    .namespace = "my-namespace.a1b2c",
    .api_key = api_key,
    .tls = .{}, // mutual TLS: .{ .client_cert_path = "client.pem", .client_private_key_path = "client.key" }
});
defer cloud.close();
// A profile of the Temporal config file, overridden by TEMPORAL_* environment variables.
var staging = try temporal.client.Client.connect(gpa, io, try temporal.client.loadOptions(arena, .{ .profile = "staging" }));
defer staging.close();
```
Notes:
- `connect` checks the connection. It returns `error.ConnectFailed`, `error.InvalidOptions`, or `error.RuntimeInitFailed` (sdk-core's runtime couldn't be created), logged with the reason, or `error.OutOfMemory`. Free the client with `close`.
- `api_key` alone doesn't turn TLS on; `loadOptions` does for a profile with an API key or TLS settings, and returns `error.InvalidConfig`, logged, for a named profile that doesn't exist (in a config file or a missing one), a config file that exists but can't be read or parsed, a key `strict` rejects, a certificate given as both a path and data, a `TEMPORAL_TLS` other than `true`, `false`, `1` or `0` (in any case; an empty value too), a `LoadOptions.profile` or `LoadOptions.config_file` that isn't valid UTF-8, or both `disable_file` and `disable_env` set. A missing config file without a named profile isn't an error: its defaults are used. TLS file paths are read on each connect, so `Client.reconnect` picks up rotated certificates.
- The SDK doesn't apply a profile's `codec` (set `Options.codecs`, for example with `converter.RemoteCodec`) or `disable_host_verification` (the server's certificate is always verified). A profile that sets either still loads, and `loadOptions` logs a warning for each. `codec` is noticed wherever it is set, `TEMPORAL_CODEC_ENDPOINT` and `TEMPORAL_CODEC_AUTH` included; `disable_host_verification` from `TEMPORAL_TLS_DISABLE_HOST_VERIFICATION` and from a config given as `LoadOptions.config_data` or named by `LoadOptions.config_file` or `TEMPORAL_CONFIG_FILE`, but not from the config file at the default path, which loads without the warning.
- `Options.rpc_timeout` (default 30 s) bounds each call, but not waits for a result. It also bounds `connect`: a server that hasn't answered by then, such as one that accepts the connection but never completes the TLS handshake, fails it with `error.ConnectFailed`, logged with the reason. `connect` copies `namespace` and `identity`; `codecs`, `logger`, `propagators`, `worker_interceptors`, and `interceptors` are borrowed and must outlive the client and its workers.
- `Options.headers` are sent with every call. A name ending in `-bin` (any case) is a gRPC binary header, whose value may be any bytes (gRPC sends it base64-encoded); any other header's value must be visible ASCII, space, or tab. `connect`, `init`, and `reconnect` return `error.InvalidOptions`, logged with the header's name, for a value or name gRPC can't send or two names that differ only in case (a name repeated exactly sends its last value), whether the header was set in code or loaded from `TEMPORAL_GRPC_META_<NAME>` or a profile's `grpc_meta`.

Experimental: separately packaged code can keep its settings in a profile, in a table `[profile.<name>.ext.<extension>]`, and adjust the loaded options with them, for example to fetch the API key from a secrets manager. Give `loadOptions` each such `client.ConfigExtension` in `LoadOptions.extensions`.

<!-- example: client-config-extension -->
```zig
/// Sets the API key from the variable its table names:
///   [profile.prod.ext.secrets]
///   api_key_env = "MY_TEMPORAL_API_KEY"
/// A real one might fetch the key from a secrets manager instead.
fn applySecrets(_: ?*anyopaque, input: temporal.client.ConfigExtensionInput, options: *temporal.client.Options) anyerror!void {
    const table = input.table orelse return; // this profile has no [ext.secrets] table
    const name = table.get("api_key_env") orelse return error.MissingApiKeyEnv;
    if (name != .string) return error.MissingApiKeyEnv;
    const env = input.env orelse return error.EnvironmentDisabled;
    const key = env.get(name.string) orelse return error.ApiKeyNotSet;
    options.api_key = try input.arena.dupe(u8, key); // the env's bytes are borrowed
    if (options.tls == null) options.tls = .{};
}

fn loadWithSecrets(arena: std.mem.Allocator) !temporal.client.Options {
    return temporal.client.loadOptions(arena, .{
        .profile = "prod",
        .extensions = &.{.{ .name = "secrets", .apply = applySecrets }},
    });
}
```
Notes:
- Extensions run in list order, after the profile and the environment were applied, each on the options the one before left. `apply` gets a `client.ConfigExtensionInput`: `loadOptions`'s arena, the profile's name, its own table as `std.json` values (TOML datetimes as strings; null when the profile has no such table or no config file was read), and a `client.ConfigEnv` that reads `LoadOptions.env` or the process's environment (null with `disable_env`). Values from `ConfigEnv.get` are borrowed: copy what you keep into the arena.
- An extension that returns an error fails `loadOptions` with `error.InvalidConfig`, logged with its name and the error (`error.OutOfMemory` is returned as itself), and later extensions don't run. An empty name, or a name given twice, fails it the same way before anything is read, and a profile that fails to load fails before any extension runs.
- `strict` accepts every key under `ext`, whether or not an extension reads it, and still rejects other unknown keys. `loadDefaultOptions` runs no extensions.

`Client.init` takes the same options but connects on first use, so a process can build its client before the server is reachable. `Client.updateApiKey` and `Client.updateHeaders` rotate the API key and the gRPC headers of a client, connected or not.

<!-- example: client-lazy -->
```zig
// Nothing goes over the network yet: the first call that needs the server connects.
var client = try temporal.client.Client.init(gpa, io, options);
defer client.close();
// Optional: connect now, to see a failure here rather than on the first call.
try client.ensureConnected();
// Rotate the API key and headers: every later call, the workers' included, sends these.
try client.updateApiKey(rotated_key);
try client.updateHeaders(&.{.{ .key = "x-tenant", .value = "blue" }});
```
Notes:
- `init` makes no network call, and an address nobody listens on doesn't fail it. It rejects the options `connect` rejects (header names and values, durations, a TLS certificate given as both PEM and path) with `error.InvalidOptions`, logged; TLS files are read when the client connects. It returns `error.RuntimeInitFailed` or `error.OutOfMemory` as `connect` does.
- The first call that needs the server connects and checks it: a workflow, schedule, or activity call, `checkHealth`, `currentConnection`, `ensureConnected`, or `worker.Worker.run` on the client. Calls made together from several threads share one attempt, and each waits for it only until its own deadline, `Options.rpc_timeout` (30 s without one) from when the call began, so a server that accepts connections but never answers fails every call within its deadline. Canceling a call's task returns `error.Canceled` from it (`Worker.run` returns `error.ConnectFailed` and keeps the cancel request), and `Worker.stop` ends `run`'s wait at once, after which `run` returns success. A later call joins the attempt if it is still running, and starts another once no call waits for it. A client keeps at most 4 attempts in flight, the one in progress and those every call gave up on while sdk-core still makes them; once 4 are, a call that would start another instead waits, until its own deadline, for the one abandoned longest ago. `updateApiKey` and `updateHeaders` don't wait, and what they change is sent on the new connection. `ensureConnected` connects explicitly and returns `client.ConnectError`.
- A first connection that fails is logged as a warning with the reason and leaves the client unconnected, so the next call tries again. `ensureConnected` and `currentConnection` return `error.ConnectFailed` (or `error.InvalidOptions` for a TLS file that can't be read), the client's other calls `error.RpcFailed`, and `Worker.run` `error.ConnectFailed`.
- `updateApiKey` replaces the API key every later call sends, this client's and its workers'; empty sends none. It returns `error.InvalidOptions`, logged, for a key that is not valid UTF-8, leaving the key unchanged. `updateHeaders` replaces `Options.headers` the same way, the ASCII and the binary ones, and returns `error.InvalidOptions`, logged, for a name that isn't a gRPC header name or an ASCII header's value with bytes other than visible ASCII, space, and tab, leaving the headers unchanged. Calls already sent keep what they had. On a client that hasn't connected yet, they change what it connects with.
- `Client.reconnect` connects again with its own `client.ConnectionOptions`, so after it the client sends that `api_key` and those `headers`, not those of earlier updates. On a client that hasn't connected yet, `reconnect` makes the first connection with its options, and calls waiting for a first connection get it; if that fails the client stays unconnected and keeps its own. `checkHealth` on such a client connects first. `close` frees a client whether it connected or not, without waiting on the network. If every call gave up on a first connection that sdk-core is still making (sdk-core gives it no deadline, and a server that never answers a TLS handshake keeps it going for good), sdk-core still uses the client's runtime, so `close` leaves the runtime and that attempt allocated for the rest of the process instead of freeing them. The same applies after a `connect` that gave up on its deadline, and after a `reconnect` that gave up on its: `reconnect` waits until `Options.rpc_timeout` (30 s without one) and then fails with `error.ConnectFailed`, logged, keeping the client's current connection (or leaving it unconnected). A client keeps at most 4 connection attempts in flight, counting the ones `reconnect` and first connections gave up on, and a `reconnect` beyond that fails at once with `error.ConnectFailed`, logged. A first connection never takes over an attempt a `reconnect` gave up on, since that one was made with the reconnect's options; when such attempts fill every slot, it fails at once with `error.ConnectFailed`, logged. sdk-core's logs stop reaching `Options.logger`, but with `Options.core_log_level` set the runtime keeps its log-forwarding slot, one of 32 in the process, so after enough such closes `Client.init` and `Client.connect` with `core_log_level` set fail with `error.RuntimeInitFailed`, logged. With a custom metrics exporter (`Options.metrics`), the runtime goes on calling the custom metrics handler and allocating from the `gpa` the client was created with, so both must then outlive the process, and `gpa` must stay thread-safe.
- `reconnect` frees the connection it replaces once nothing holds it: at once on an idle client, otherwise when the calls still using it return. A connection from `currentConnection` must not be used after a later `reconnect`; code that uses a connection itself across one holds it with `Client.acquireConnection` and ends the hold with `Client.releaseConnection` (`acquireConnectionUnless` also stops waiting for a first connection once its stop flag is set, as `worker.Worker.run` uses it; `currentConnectionUnless` is deprecated). With sdk-core's log forwarding on (`Options.core_log_level` set, the default), the runtime keeps a freed connection's socket open until the last client sharing it closes; with `core_log_level = null` it closes when the connection is freed. On Temporal Server 1.33+ (`worker_poll_complete_on_shutdown`), reconnecting running workers to a different server leaves pre-reconnect long polls open on the old server because `ShutdownWorker` reaches only the new server, so stopping those workers waits up to sdk-core's 5 s permit timeout and logs an sdk-core error; reconnecting to the same server (for example to rotate certificates or credentials) completes polls on shutdown normally.

A program that works in several namespaces of one server connects once: `Client.forNamespace` returns a client for another namespace that uses the existing client's connection and sdk-core runtime.

<!-- example: client-namespaces -->
```zig
var client = try temporal.client.Client.connect(gpa, io, options);
defer client.close();
// Another namespace of the same server, over the same connection and runtime.
var billing = try client.forNamespace("billing");
defer billing.close();
// Its calls, and workers on it, work in "billing".
const open_invoices = try billing.countWorkflows("ExecutionStatus = 'Running'");
```
Notes:
- `forNamespace` makes no network call and creates no connection or runtime; it returns only `error.OutOfMemory`. The new client copies the namespace, and has the first client's identity, codecs, logger, propagators, interceptors, metrics, and `rpc_timeout`, borrowed from the same `Options`. Workers on it poll its namespace. A client made from it shares the same connection too.
- The clients own the connection and the runtime together: `close` on one leaves them to the others, and the last to close frees them, so they may be closed in any order, each once, after the calls and workers on it have finished. sdk-core's logs go to the first client's `Options.logger` until then.
- `reconnect`, `updateApiKey`, and `updateHeaders` on any of them change the connection of all of them, and `reconnect` moves the workers running on any of them. A client from `init` shares its first connection the same way: whichever client needs the server first connects for all.
- Each `Client.connect` and `Client.init` still creates its own runtime: clients of different servers don't share one.

`Client.withRpcOptions` gives a single call, or a group of calls, its own deadline, retries, and gRPC metadata without changing `client.Options`: it returns a view of the client whose calls send `client.RpcOptions`.

<!-- example: client-rpc-options -->
```zig
// A view of the client whose calls get their own deadline and extra gRPC metadata.
var quick = try client.withRpcOptions(.{
    .timeout = .fromSeconds(2),
    .metadata = &.{.{ .key = "x-request-id", .value = request_id }},
    .binary_metadata = &.{.{ .key = "x-trace-bin", .value = &.{ 0x01, 0x02 } }},
});
// Calls through it, and the handles they return, send those; `client`'s own calls don't.
const running = try quick.countWorkflows("ExecutionStatus = 'Running'");
```
Notes:
- Every call made through the view sends its options: workflow start, signal, query, update, describe, list and count, cancel, terminate and reset, history, schedules, worker deployments, standalone activities, asynchronous activity completion and heartbeats, `checkHealth`, `callService`, and the calls of the handles and iterators the view returns.
- A view is for single calls: build workers on the client, not on a view. A worker built on a view keeps the view, so `ctx.client()` in its activities and Nexus handlers returns the view and their calls send its timeout and metadata; on a client from `Client.init` that hasn't connected yet, the worker's first connection waits only as long as the view's timeout.
- `RpcOptions.timeout` replaces `Options.rpc_timeout` for each call (null keeps it). A query (`queryWorkflow` and its variants) that runs out returns `error.DeadlineExceeded`, unlogged, so a query that no worker answered in time can be told apart from other failures; a `callService` call that runs out returns `error.DeadlineExceeded` too, logged as a warning unless its `failure` is given; any other call that runs out fails with `error.RpcFailed`, logged with gRPC status 1 ("Timeout expired") or 4 (DEADLINE_EXCEEDED). As with `rpc_timeout`, calls that long-poll aren't limited by it: waiting for a workflow's or an activity's result with `get`, for an update to reach its stage or its outcome, and following history with `wait_new_event`. Cancel the calling task to stop those.
- `RpcOptions.retry`, when set, decides for every call through the view whether it is retried with the connection's retry policy (`Options.retry`). Null keeps each call's own choice: the client's operations retry and `callService` doesn't. A workflow reset is retried only after RESOURCE_EXHAUSTED, even with `retry = true`, and `retry = false` sends it once.
- `metadata` (ASCII) and `binary_metadata` (names ending in `-bin`, any bytes) are sent along with `Options.headers` and the API key, the long-polls included; for a name in both, the view's value is sent, and an `authorization` entry replaces the API key's. `withRpcOptions` returns `error.InvalidOptions`, logged, for a timeout that isn't positive or a name or value gRPC can't send.
- The view borrows the client and the options' slices, which must outlive it and the handles it returns. It owns nothing: `close` on it does nothing. `forNamespace` on a view returns a full client without the view's options; a view of a client from `forNamespace` works in that client's namespace.

#### Proxy, keep-alive, and worker heartbeats

Three more `client.Options` fields shape the connection and what workers send over it: `http_connect_proxy` routes the connection through an HTTP CONNECT proxy, `keep_alive` sets the gRPC keep-alive pings, and `worker_heartbeat_interval` sets how often workers report themselves to the server.

<!-- example: client-transport -->
```zig
var client = try temporal.client.Client.connect(gpa, io, .{
    .host_port = "temporal.internal:7233",
    // Tunnel the connection through an HTTP CONNECT proxy, with basic auth (both or neither).
    .http_connect_proxy = .{ .host_port = "proxy.corp:3128", .username = "svc", .password = proxy_password },
    // Ping every 10 s and drop the connection when a ping goes unanswered for 5 s.
    .keep_alive = .{ .interval = .fromSeconds(10), .timeout = .fromSeconds(5) },
    // Workers on this client heartbeat to the server every 30 s; `.zero` turns that off.
    .worker_heartbeat_interval = .fromSeconds(30),
});
defer client.close();
```
Notes:
- `http_connect_proxy` (default null: connect directly) sends the connection to `host_port` through an HTTP CONNECT tunnel; TLS, when set, still runs end to end with the server inside the tunnel. `username` and `password` send basic auth to the proxy and go together: set both or neither. An empty `host_port`, or only one of the credentials, makes `connect` and `init` return `error.InvalidOptions`, logged. Set it to null to connect directly.
- `keep_alive` defaults to a ping every 30 s, sent even while the connection is idle; a ping not answered within 15 s drops the connection, and later calls connect again. Both durations must be positive, or `connect` and `init` return `error.InvalidOptions`, logged. Set `keep_alive` to null to send no pings.
- `worker_heartbeat_interval` (default null: every 60 s) applies to every worker on the client's sdk-core runtime, so clients from `forNamespace` share it. It must be from 1 s to 60 s, or `.zero` to turn worker heartbeats off; any other value makes `connect` and `init` return `error.InvalidOptions`, logged. Workers send heartbeats only to a server whose namespace reports support for them, and skip them silently otherwise.
- `Client.reconnect` takes a new `http_connect_proxy` and `keep_alive` in `client.ConnectionOptions`; `worker_heartbeat_interval` stays as `connect` or `init` set it.
- `payloads_warning_size` and `memo_warning_size` log a warning for a request that carries a large payload or memo: see [Payload size limits](#payload-size-limits).

#### Starting workflows

`Client.executeWorkflow` starts a workflow defined with `workflow.Def` and returns a `client.WorkflowRun`. `client.StartWorkflowOptions` sets the ID, task queue, timeouts, ID policies, retry policy, memo, search attributes, priority, and start delay.

<!-- example: client-start -->
```zig
var run = try client.executeWorkflow(Greeting, .{ .id = "greeting-ada", .task_queue = "greetings", .execution_timeout = .fromSeconds(60) }, .{"Ada"});
defer run.deinit();
const greeting = try run.get(arena);
// By type name, giving the result type. No ID: the client generates a UUID.
var by_name = try client.executeWorkflowByName([]const u8, "greeting", .{ .task_queue = "greetings" }, .{"Grace"});
defer by_name.deinit();
_ = try by_name.get(arena);
```
Notes:
- `id_conflict_policy` applies while a run with the ID is open: `.unspecified` and `.fail` return `error.WorkflowExecutionAlreadyStarted` (with `error_when_already_started = false`, a handle to the run holding the ID instead), `.use_existing` returns the running run, `.terminate_existing` replaces it.
- `get` returns `error.WorkflowFailed`, `WorkflowCanceled`, `WorkflowTerminated`, or `WorkflowTimedOut`. Only after `WorkflowFailed` does `run.failure()` hold a failure; after the other three it is null.
- `Client.getWorkflow` makes a handle to an existing workflow without a call; an empty run ID follows the latest run.

#### Signals, queries, and updates

`workflow.SignalDef`, `QueryDef`, and `UpdateDef` name a message and its signature; the workflow (here `Greeter`, whose handlers are declared as in the workflow section) handles it and the client sends it by the same type. Signal-with-start and update-with-start start the workflow first if it isn't running.

<!-- example: client-messages -->
```zig
pub const GreeterWorkflow = workflow.Def("greeter", Greeter);
pub const Finish = workflow.SignalDef("finish", fn () void);
pub const CurrentGreeting = workflow.QueryDef("current_greeting", fn () []const u8);
pub const SetGreeting = workflow.UpdateDef("set_greeting", fn (greeting: []const u8) []const u8);

pub const Replies = struct { previous: []const u8, current: []const u8, result: []const u8 };

pub fn sendMessages(client: *temporal.client.Client, arena: Allocator) !Replies {
    var run = try client.executeWorkflow(GreeterWorkflow, .{ .id = "greeter-1", .task_queue = "greetings" }, .{"World"});
    defer run.deinit();
    var update = try client.updateWorkflow(SetGreeting, run.id, "", .{"Hi"}, .{});
    defer update.deinit();
    const previous = try update.get(arena); // the previous greeting, "Hello"
    const current = try client.queryWorkflow(CurrentGreeting, arena, run.id, "", .{}); // "Hi"
    try client.signalWorkflow(Finish, run.id, "", .{});
    var signaled = try client.signalWithStartWorkflow(GreeterWorkflow, .{ .id = "greeter-2", .task_queue = "greetings" }, .{"Zig"}, Finish, .{});
    defer signaled.deinit();
    var updated = try client.updateWithStartWorkflow(GreeterWorkflow, .{ .id = "greeter-3", .task_queue = "greetings", .id_conflict_policy = .use_existing }, .{"Ziggy"}, SetGreeting, .{"Howdy"}, .{});
    defer updated.deinit();
    return .{ .previous = previous, .current = current, .result = try run.get(arena) }; // result: "Hi, World!"
}
```
Notes:
- An empty run ID targets the latest run; a missing workflow is `error.NotFound`. `signalWorkflow` returns once the server has recorded the signal.
- A failed query, or one with no handler, is `error.QueryFailed`. `updateWorkflow` waits for `UpdateOptions.wait_for_stage` (`.completed` by default). A rejected update is `error.UpdateFailed` from the handle's `get`, with the reason in `failure()`.
- `updateWithStartWorkflow` requires `id_conflict_policy`. `signalWithStartWorkflow` ignores the start arguments when the workflow is running.

A client that has no definition of a message, such as one talking to a dynamic workflow or to a workflow whose message names come from configuration, sends it by name. `signalWorkflowByName`, `queryWorkflowByName`, and `updateWorkflowByName` take the name as a string and the arguments as a tuple; `signalWithStartWorkflowByName` and `updateWithStartWorkflowByName` take the workflow type and the message name as strings. A workflow's handler for that name receives the message, or its dynamic handler when it has none.

<!-- example: client-messages-by-name -->
```zig
/// Message names known only at run time, for example read from configuration.
pub const MessageNames = struct { workflow_type: []const u8, signal: []const u8, query: []const u8, update: []const u8 };

pub fn sendMessagesByName(client: *temporal.client.Client, arena: Allocator, names: MessageNames) !Replies {
    const start: temporal.client.StartWorkflowOptions = .{ .id = "greeter-6", .task_queue = "greetings", .id_conflict_policy = .use_existing };
    var started = try client.updateWithStartWorkflowByName([]const u8, names.workflow_type, start, .{"Kai"}, names.update, .{"Hiya"}, .{});
    defer started.deinit();
    _ = try started.get(arena); // "Hello"
    var update = try client.updateWorkflowByName([]const u8, names.update, start.id, "", .{"Yo"}, .{});
    defer update.deinit();
    const previous = try update.get(arena); // "Hiya"
    const reply = try client.queryWorkflowByName(names.query, arena, start.id, "", .{});
    const current = try reply.get([]const u8, arena); // "Yo"
    try client.signalWorkflowByName(names.signal, start.id, "", .{});
    var signaled = try client.signalWithStartWorkflowByName([]const u8, names.workflow_type, .{ .id = "greeter-7", .task_queue = "greetings" }, .{"Ivy"}, names.signal, .{});
    defer signaled.deinit();
    var run = try client.getWorkflow([]const u8, start.id, started.run_id);
    defer run.deinit();
    return .{ .previous = previous, .current = current, .result = try run.get(arena) }; // result: "Yo, Kai!"
}
```
Notes:
- The update calls and `signalWithStartWorkflowByName` take the type the result decodes to first (`void` to ignore it); `queryWorkflowByName` returns a `converter.EncodedValue` to decode with `get(T, arena)`.
- Options, wait stages, and errors are the typed calls'. A rejected update is `error.UpdateFailed` from the handle's `get`; client interceptors, propagators, and codecs see the calls as they see the typed ones.
- `signalWorkflowByNameWithOptions` and `queryWorkflowByNameWithOptions` take `SignalOptions` and `QueryOptions` last.

`updateWorkflow`, `updateWithStartWorkflow`, and the handle's `get` wait on the server for as long as the update takes: `Options.rpc_timeout` doesn't limit them. To bound the wait, cancel the task that waits, here by racing it against a timeout. The wait ends with `error.Canceled`, and what that leaves depends on how far the call had come. The cancel can land before the server has the update: while a client interceptor or a codec runs, while the client makes its first connection, or while the RPC is still connecting or retrying (with an unreachable server, the timeout is the only bound). Then nothing was delivered. Only once the server had the update does it go on in the workflow, and `getWorkflowUpdateHandle` with the same update ID reads its result later. So a timeout leaves delivery unknown; calling again with the same update ID is safe, because the server runs an update ID once per workflow run: the call returns the result of the update already delivered, or delivers it now. The handle from `updateWithStartWorkflow` carries the workflow ID and the run it started or found, so `getWorkflow` waits for that workflow's result without another call.

<!-- example: client-update-wait -->
```zig
const UpdateWaitError = temporal.client.UpdateError || temporal.client.UpdateResultError;
const Reply = union(enum) {
    greeting: UpdateWaitError![]const u8,
    timeout: Io.Cancelable!void,
};

fn setGreeting(client: *temporal.client.Client, arena: Allocator, workflow_id: []const u8, greeting: []const u8) UpdateWaitError![]const u8 {
    var update = try client.updateWorkflow(SetGreeting, workflow_id, "", .{greeting}, .{ .update_id = "set-greeting-1" });
    defer update.deinit();
    return update.get(arena);
}

/// The previous greeting, or null when no reply came within `timeout`. A null leaves
/// delivery unknown: the timeout can end the call before the server has the update. Calling
/// again is safe: it sends the same update ID, which the server runs once per workflow run,
/// so the call returns the result of the update already delivered, or delivers it now.
pub fn setGreetingWithin(client: *temporal.client.Client, io: Io, arena: Allocator, workflow_id: []const u8, timeout: Io.Duration) !?[]const u8 {
    var buffer: [2]Reply = undefined;
    var select: Io.Select(Reply) = .init(io, &buffer);
    defer select.cancelDiscard(); // cancels the task still waiting
    try select.concurrent(.greeting, setGreeting, .{ client, arena, workflow_id, "Hey" });
    try select.concurrent(.timeout, Io.sleep, .{ io, timeout, .awake });
    return switch (try select.await()) {
        .greeting => |previous| try previous,
        .timeout => null,
    };
}

/// Updates the workflow `greeter-4`, starting it first if it isn't running, then waits for
/// that workflow's result.
pub fn updateThenWait(client: *temporal.client.Client, arena: Allocator) ![]const u8 {
    var update = try client.updateWithStartWorkflow(GreeterWorkflow, .{ .id = "greeter-4", .task_queue = "greetings", .id_conflict_policy = .use_existing }, .{"Lin"}, SetGreeting, .{"Hey"}, .{});
    defer update.deinit();
    // The handle names the run that the call started or found.
    var run = try client.getWorkflow([]const u8, update.workflow_id, update.run_id);
    defer run.deinit();
    try client.signalWorkflow(Finish, run.id, run.run_id, .{});
    return run.get(arena); // "Hey, Lin!"
}
```

#### Describing, listing, cancelling, and terminating

`Client.describeWorkflow` reports a run's status, times, memo, search attributes and pending activities, and `Client.fetchHistory` reads its events. `Client.listWorkflows` and `Client.countWorkflows` take a visibility query, and `Client.countWorkflowsGrouped` also counts each group of a GROUP BY query. `Client.cancelWorkflow` asks a workflow to stop, and `Client.terminateWorkflow` stops it with no cleanup.

<!-- example: client-manage -->
```zig
var run = try client.executeWorkflow(GreeterWorkflow, .{ .task_queue = "greetings" }, .{"Ada"});
defer run.deinit();
const description = try client.describeWorkflow(arena, run.id, run.run_id);
const history = try client.fetchHistory(arena, run.id, run.run_id);
std.log.info("{s}, {d} events", .{ description.status.name(), history.events.items.len });
for (description.pending_activities) |pending| {
    std.log.info("activity {s} ({s}): {s}, attempt {d}", .{ pending.activity_id, pending.activity_type, pending.state.name(), pending.attempt });
}
// A memo value of any type, as JSON text.
for (description.memo) |field| std.log.info("memo {s} = {s}", .{ field.name, try field.jsonAlloc(arena) });
// A search attribute of any type, printed as text.
for (description.search_attributes.fields) |field| {
    const value = try description.search_attributes.value(arena, field.name);
    std.log.info("search attribute {s} = {f}", .{ field.name, value.? });
}

// Visibility lags a moment behind the start: wait until a query sees the run.
const this_run = try arena.print("WorkflowId = '{s}'", .{run.id});
try client.waitForWorkflowCount(this_run, 1, .fromSeconds(10));
var it = try client.listWorkflows("WorkflowType = 'greeter' AND ExecutionStatus = 'Running'", .{});
defer it.deinit();
while (try it.next(arena)) |info| std.log.info("running: {s}", .{info.workflow_id});
std.log.info("{d} in all", .{try client.countWorkflows("WorkflowType = 'greeter'")});
const by_status = try client.countWorkflowsGrouped(arena, "WorkflowType = 'greeter' GROUP BY ExecutionStatus");
for (by_status.groups) |group| {
    const status = try temporal.converter.fromPayload([]const u8, arena, group.values[0]);
    std.log.info("{s}: {d}", .{ status, group.count });
}

try client.cancelWorkflow(run.id, run.run_id, "no longer needed");
```
Notes:
- Results are allocated from the arena passed in. The status enums are open, so a newer server's status may have no tag: print one with `status.name()`, which gives `"unknown"` for such a value, not with `{t}` or `@tagName`. A description's `raw` is the full server response. A listed workflow's `raw` is the server's record of that execution, copied only when `ListWorkflowsOptions.keep_raw` is set; otherwise it is null and `next` copies just the lifted fields.
- `pending_activities` lists the run's activities that haven't closed, in the server's order, as `client.PendingActivity`: the activity ID and type, its `state` (`client.PendingActivityState`, open like the statuses: `scheduled`, `started`, `cancel_requested`, `paused`, `pause_requested`), the current `attempt` (from 1), `last_heartbeat_time` (null before the first heartbeat), `last_failure_message` (null while no attempt has failed), and `raw`, the server's full record with the heartbeat details, timeouts and pause info.
- Decode a memo value of a known type with `memoValue`. `converter.Field.jsonAlloc` (or `converter.payloadJsonAlloc` for a bare payload) shows a value whose type isn't known as JSON text: a JSON payload as stored, `null` for a null one, and anything else, such as binary data or a payload a codec left encoded, as `{"encoding":"...","data":"<base64>"}`. It fails only with `error.OutOfMemory`.
- Visibility is eventually consistent. An invalid query is `error.RpcFailed`, logged with the server's reason. `Client.waitForWorkflowCount(query, want, timeout)` waits until the query counts exactly `want` workflows: it counts at least once, then every 100 ms, and returns `error.Timeout` once a count differed after `timeout` has passed. A count's error, such as an invalid query, is returned at once. `Client.waitForActivityCount` does the same for standalone activities.
- `search_attributes.View.value(arena, name)` reads a search attribute whatever its type, as a `search_attributes.Value` chosen by the payload's `type` metadata, or null if it isn't set; print it with `{f}`. `search_attributes.decodeValue` does the same for a bare payload. See [Side effects, memo, and search attributes](#side-effects-memo-and-search-attributes) for the output format.
- `countWorkflowsGrouped` returns a `client.WorkflowCount`: the total and, for a query ending in `GROUP BY`, one `Group` per distinct value with its `count` and one payload per GROUP BY column in `values`. Without GROUP BY, `groups` is empty.
- A cancelled workflow sees `error.Canceled` from its next cancelable wait and may clean up first. Cancelling a run that has already closed succeeds and changes nothing; an unknown workflow or run ID is `error.NotFound`. `Client.historyIterator` reads history a page at a time, optionally waiting for new events.
- `Client.terminateWorkflowWithOptions` records details (any value the converter encodes, or `{}` for none) in the terminated event. With `TerminateOptions.first_execution_run_id`, it terminates only the chain of runs that started with that run; another chain is `error.NotFound`, and the workflow keeps running.

`Client.cancelWorkflowWithOptions` is `cancelWorkflow` with `client.CancelOptions`. Both it and `terminateWorkflowWithOptions` take a `first_execution_run_id`, which limits the call to the chain of runs that started with that run (when it is set, the server ignores the `run_id` argument and the call reaches the chain's current run), and `links`, which the server records on the cancel-requested or terminated event:

<!-- example: client-cancel-options -->
```zig
// Links record in the workflow's history what asked for the stop.
const links = [_]temporal.proto.temporal.api.common.v1.Link{.{ .variant = .{ .workflow_event = .{
    .namespace = client.namespace,
    .workflow_id = requester_id,
    .run_id = requester_run_id,
} } }};
// Only the chain of runs that began with `first_run_id`: if the workflow ID has since
// started a new chain, the call changes nothing: terminate is error.NotFound, and cancel
// is error.NotFound while the new chain's latest run is open and succeeds once it has closed.
if (force) {
    try client.terminateWorkflowWithOptions(workflow_id, "", "forced stop", {}, .{
        .first_execution_run_id = first_run_id,
        .links = &links,
    });
} else {
    try client.cancelWorkflowWithOptions(workflow_id, "", "no longer needed", .{
        .first_execution_run_id = first_run_id,
        .links = &links,
    });
}
```
Notes:
- The chain's first run stays the same across continue-as-new and resets, so naming it reaches the chain's current run whatever `run_id` is passed: the server ignores `run_id` when `first_execution_run_id` is set, so a closed or unknown run ID there still cancels or terminates the current run. A later run's ID, or another chain's, cancels or terminates nothing. While the latest run is open it is `error.NotFound` from both calls. Once the latest run has closed, `cancelWorkflowWithOptions` succeeds and changes nothing, as `cancelWorkflow` does for a closed run, and `terminateWorkflowWithOptions` is `error.NotFound`.
- `links` are `temporal.proto.temporal.api.common.v1.Link` values, read only during the call. The server accepts `workflow_event` links, which need a namespace, workflow ID, and run ID, and `batch_job` links; it refuses other kinds, or a link missing a field, with `error.RpcFailed`, logged with its reason.

#### Schedules

A schedule starts a workflow on a calendar, at intervals, or by cron expression. `Client.createSchedule` takes a `temporal.schedule.Schedule` and returns a `client.ScheduleHandle`.

<!-- example: client-schedule -->
```zig
var handle = try client.createSchedule("daily-greeting", .{ .schedule = .{
    .action = try temporal.schedule.startWorkflow(arena, Greeting, .{"World"}, .{ .id = "daily-greeting", .task_queue = "greetings" }),
    .spec = .{ .calendars = &.{.{ .hour = &.{.{ .start = 9 }} }}, .time_zone_name = "Europe/Paris" },
} });
defer handle.deinit();
try handle.trigger(.unspecified); // once now, as well as daily at 9:00
try handle.pause("maintenance");
const description = try handle.describe(arena);
std.log.info("paused: {}", .{description.schedule.state.paused});
try handle.delete();
```
Notes:
- An ID in use returns `error.ScheduleAlreadyExists`; an invalid spec is `error.RpcFailed`, logged.
- `ScheduleHandle.update` is read-modify-write: its callback edits the description and returns a `schedule.Update`. If the schedule changed since that describe, it returns `error.ScheduleConflict`; call `update` again. The client may resend the request after a transient failure, so the conflict can be this update's own first attempt, already applied: have the callback check the re-described schedule for its change and return null when it is there, rather than making it twice. `Update.memo` replaces the memo, on a server whose schedules run on its CHASM scheduler. `backfill` takes past periods' actions.
- The start action's `retry_policy`, `priority` and `header` (`schedule.StartWorkflowOptions`) apply to each workflow the schedule starts. Header fields skip the payload codecs.
- `Client.getScheduleHandle` and `Client.listSchedules` find existing schedules. Deleting a schedule leaves its workflows running.

#### Standalone activities

`Client.executeActivity` runs an activity with no workflow: a worker polling the task queue runs it, and the server applies its timeouts and retries. It returns a `client.ActivityHandle`.

<!-- example: client-standalone-activity -->
```zig
var handle = try client.executeActivity(Greet, .{
    .task_queue = "greetings",
    .start_to_close_timeout = .fromSeconds(10),
}, .{"Ada"});
defer handle.deinit();
const greeting = try handle.get(arena);
const description = try handle.describe(arena);
std.log.info("{s} took {d} attempt(s)", .{ description.activity_type, description.attempt });
```
Notes:
- The server must enable standalone activities (`testing.DevServer.standalone_activity_args` on a dev server); otherwise the start is `error.RpcFailed`.
- `start_to_close_timeout` or `schedule_to_close_timeout` is required: the client doesn't check and sends the request as given; the server validates it, and a start it refuses is `error.RpcFailed`, logged. `get` returns `error.ActivityFailed`, `ActivityCanceled`, `ActivityTerminated`, or `ActivityTimedOut`, with `failure()`.
- `cancel` and `terminate` return `error.ActivityClosed` for a closed activity. `listActivities` and `countActivities` cover only standalone activities.

`StartActivityOptions` also takes a `start_delay`, a `priority` (`workflow.Priority`) and a `summary`, and `describe` reads them back. `ActivityHandle` pauses, unpauses and deletes the activity.

<!-- example: client-standalone-activity-control -->
```zig
var handle = try client.executeActivity(Greet, .{
    .id = "greet-later",
    .task_queue = "greetings",
    .start_to_close_timeout = .fromSeconds(10),
    .start_delay = .fromSeconds(1), // no worker gets it before then
    .priority = .{ .priority_key = 1 },
    .summary = "greet Grace once the delay passes",
    .id_conflict_policy = .use_existing,
}, .{"Grace"});
defer handle.deinit();
std.log.info("started a new activity: {}", .{handle.started}); // false if it was running
try handle.pause("hold on");
try handle.unpause(.{ .reason = "go ahead" });
const greeting = try handle.get(arena);
const description = try handle.describe(arena);
std.log.info("{s}: {s}", .{ description.summary, description.status.name() });
if (description.heartbeat_details.len() > 0) {
    const progress = try description.heartbeat_details.get(u32, arena, 0);
    std.log.info("last progress: {d}", .{progress});
}
try handle.delete(); // forget it: describe now returns error.NotFound
```
Notes:
- `handle.started` is false when `id_conflict_policy = .use_existing` returned the activity already running with the ID.
- A running attempt learns of `pause` from its next heartbeat as `std.Io` cancellation with `ctx.cancelReason()` `.paused`; once it returns `error.Canceled`, the worker sends one extra heartbeat to check whether cancellation was also requested, and otherwise ends the attempt as a retryable `ActivityPause` failure (`describe` reports `.paused`). That failure counts against the retry policy, so pausing a running attempt that is the last `maximum_attempts` allows fails the activity. A cancel requested before that extra heartbeat ends the activity canceled; a cancel arriving after that heartbeat returns `cancel_requested = false` (or if that heartbeat fails) and before the `ActivityPause` failure reaches the server can still end the activity failed (`get` returns `error.ActivityFailed` instead of `error.ActivityCanceled`). `unpause` schedules the next attempt, within `.jitter` if set.
- `pause`, `unpause` and `delete` return `error.NotFound` for no such activity, and `pause` and `unpause` return `error.ActivityClosed` for a closed one. The server's other refusals, such as pausing a paused activity or unpausing a running one, are `error.RpcFailed`, logged.
- `ActivityDescription.heartbeat_details` holds the latest heartbeat's details, decoded through the client's codecs; read each with `get(T, arena, index)`. `delete` terminates a running activity first, and returns once the server has removed the record.

#### Completing activities asynchronously

An activity that finishes elsewhere returns `ctx.completeAsync()` after handing off its task token. Any process that can reach the server then completes it through the client.

<!-- example: client-async-completion -->
```zig
const Outbox = struct {
    gpa: Allocator,
    task_token: []u8 = &.{},
    ready: Io.Event = .unset,

    fn greetLater(o: *Outbox, ctx: *activity.Context, _: []const u8) ![]const u8 {
        o.task_token = try o.gpa.dupe(u8, ctx.info().task_token); // hand off a copy
        o.ready.set(ctx.io());
        return ctx.completeAsync(); // the activity stays open on the server
    }
};
pub const GreetLater = activity.Def("greet_later", Outbox.greetLater);
// Later, in any process that can reach the server:
pub fn finishGreeting(client: *temporal.client.Client, task_token: []const u8) !void {
    try client.completeActivity(task_token, "Hello, Lin!");
}
```
Notes:
- Copy `ctx.info().task_token`: it is freed with the activity's other memory.
- `failActivity`, `recordActivityHeartbeat` (its `ActivityHeartbeatResult` says whether cancellation was requested or the activity was paused or reset), and `reportActivityCancellation` cover the other outcomes; each has a `ById` variant taking `client.ActivityId`. Copy the workflow type and activity type into its `workflow_type` and `activity_type` from `ctx.info()` along with the IDs: a codec or converter that depends on the context needs them to match the worker's.
- Each call returns `error.NotFound` once the activity is no longer waiting. Local activities can't complete asynchronously.

#### Pausing, unpausing, and resetting workflow activities

`Client.pauseActivity`, `Client.unpauseActivity`, and `Client.resetActivity` pause, resume, and reset pending activities of a workflow execution (by activity ID, activity type, or `.all` for unpause and reset).

<!-- example: client-activity-operations -->
```zig
// Pause a workflow's pending activity by ID (or by `.{ .type = "send_greetings" }`).
try client.pauseActivity(workflow_id, "", .{ .id = "greet-1" }, .{
    .reason = "maintenance window",
});
// Wait until any running attempt stops and the activity is paused before resetting.
while (true) {
    const desc = try client.describeWorkflow(arena, workflow_id, "");
    const pending = for (desc.pending_activities) |a| {
        if (std.mem.eql(u8, a.activity_id, "greet-1")) break a;
    } else return error.NotFound;
    if (pending.state == .paused) break;
    try io.sleep(.fromMilliseconds(100), .awake);
}
// Reset its attempt counter to 1 and clear heartbeat details while keeping it paused.
try client.resetActivity(workflow_id, "", .{ .id = "greet-1" }, .{
    .reset_heartbeat = true,
    .keep_paused = true,
});
// Unpause by ID, by type, or `.all`, with optional jitter and attempt/heartbeat reset.
try client.unpauseActivity(workflow_id, "", .{ .id = "greet-1" }, .{
    .jitter = .fromSeconds(1),
});
```
Notes:
- `pauseActivity` targets `.id` or `.type` (`client.PauseActivityTarget`) and accepts `client.PauseWorkflowActivityOptions` (`identity`, defaulting to the client's identity when empty, `reason`, and `request_id`, defaulting to a UUID). While paused, `Client.describeWorkflow` reports the pending activity with `state == .paused` and no new attempt is scheduled until `unpauseActivity` or `resetActivity` runs.
- `unpauseActivity` targets `.id`, `.type`, or `.all` (`client.UnpauseActivityTarget`) and accepts `client.UnpauseWorkflowActivityOptions` (`identity`, `reset_attempts`, `reset_heartbeat`, and `jitter`).
- `resetActivity` targets `.id`, `.type`, or `.all` (`client.ResetActivityTarget`) and accepts `client.ResetWorkflowActivityOptions` (`identity`, `reset_heartbeat`, `keep_paused`, `jitter`, and `restore_original_options`). Resetting while paused with `keep_paused = true` keeps attempt 1 visible in `describeWorkflow` until unpaused.
- A running heartbeating activity learns of a pause on any attempt, or of a reset on attempt 1, on its next heartbeat as `std.Io` cancellation, with `ctx.cancelReason()` returning `.paused` or `.reset` and `ctx.cancellationDetails()` exposing all reported flags (`paused`, `reset`, `cancel_requested`, `timed_out`, `worker_shutdown`, `not_found`). When the activity returns `error.Canceled`, the worker checks whether cancellation was also requested (ending canceled if so), flushes any throttled heartbeat details, and otherwise reports a retryable `ActivityPause` or `ActivityReset` failure: with `reset_heartbeat = false` the next attempt receives the latest flushed details, and with `reset_heartbeat = true` the server clears heartbeat details for the next attempt. That failure counts against the retry policy: resetting a *running* attempt advances the counter that was just reset so the next attempt runs as attempt 2, and pausing or resetting a running attempt with no attempts left (such as `retry_policy.maximum_attempts = 1`) fails the activity instead. To get attempt 1, pause first with `pauseActivity`, wait until `describeWorkflow` reports `state == .paused`, and then call `resetActivity` (or call `unpauseActivity` with `reset_attempts = true`).
- On Temporal Server 1.33.0, calling `resetActivity` while a retry attempt (`attempt >= 2`) is currently running immediately sets the pending attempt counter to 1 while the attempt is still started, so the worker's task-token heartbeat no longer matches and receives `NotFound` (`ctx.cancelReason() == .not_found`, `ctx.cancellationDetails().?.not_found == true`, and the core skips completion until a timeout fires). Pausing first, waiting for `state == .paused`, and then resetting (or unpausing with `reset_attempts = true`) avoids that mismatch too.
- An empty `workflow_id` or an empty target `id`/`type` returns `error.InvalidOptions` (logged as a warning) before any RPC. An unknown workflow or no matching pending activity returns `error.NotFound`. Server refusals are logged as warnings and return `error.RpcFailed`.

#### Worker deployments

A Worker Deployment is a named set of workers that roll out workflow code a version at a time; a worker joins one with `worker.Options.deployment`.

`Client.describeTaskQueue` shows a task queue as the server sees it: for each kind of task, the workers that polled it lately with their Worker Deployment Version, the backlog when `report_stats` is set, and the routing the queue's deployment applies.

<!-- example: client-describe-task-queue -->
```zig
// Who polls the task queue, how far behind it is, and where its deployment routes it.
// One call per type, workflow and activity by default.
const d = try client.describeTaskQueue(arena, "greetings", .{ .report_stats = true });
for (d.types) |t| {
    for (t.pollers) |p| std.log.info("{t} poller {s}, build {s}", .{
        t.type, p.identity, if (p.deployment_version) |v| v.build_id else "unversioned",
    });
    if (t.stats) |s| std.log.info("{t} backlog: {d} tasks, oldest {d} ms", .{ t.type, s.approximate_backlog_count, s.approximate_backlog_age.toMilliseconds() });
}
if (d.versioning_info) |v| std.log.info("current version: {s}", .{if (v.current) |c| c.build_id else "unversioned"});
```

Notes:
- `Client.workerDeployment(name)` returns a `client.WorkerDeploymentHandle` without a call. `describe`, `setCurrentVersion`, `setRampingVersion`, and the version methods manage routing. A routing change describes the deployment first, so its `RoutingChange.previous` is the routing from before the call even when the call was sent twice and the server answered the second with the version the first had set.
- `Client.describeTaskQueue(arena, name, options)` makes one DescribeTaskQueue call per entry of `DescribeTaskQueueOptions.task_queue_types` (workflow and activity by default) and returns a `client.TaskQueueDescription` with one `TypeInfo` per type, in that order: its `pollers` (identity, last access time, rate, and `deployment_version`, null for an unversioned worker), its `stats` (approximate backlog count and age, add and dispatch rates; null unless `report_stats`), its `versioning_info` (`current` and `ramping` version, `ramping_percentage`, `update_time`) and the server's `raw` response. `TaskQueueDescription.versioning_info` is the first type's routing; the types can differ for a moment after a routing change. A task queue no worker has polled is described with no pollers. An empty name or type list, or an `.unspecified` type, is `error.InvalidOptions`, logged; the first refused call fails the whole call with `error.RpcFailed`, logged. The backlog's growth rate is `tasks_add_rate - tasks_dispatch_rate`.
- `Client.listWorkerDeployments` lists them, and `StartWorkflowOptions.versioning_override` pins one workflow to a version. The server's refusals are `error.RpcFailed`, logged.
- `WorkerDeploymentHandle.waitForVersionReady(build_id, .{ .task_queue = ..., .timeout = ... })` waits until the deployment lists the version and its workers poll the task queue for each kind of task in `VersionReadyOptions.types` (workflow and activity by default), which `setCurrentVersion` requires of a new current version. It polls every 100 ms, at least once, and returns `error.Timeout` once `timeout` has passed; a deployment or version the server doesn't know yet counts as not ready. An empty `task_queue` waits only for the deployment to list the version.
- Experimental: `WorkerDeploymentHandle.routingReached(arena, expected)` reads once whether the routing change that set `expected`, the latest made to the deployment, has reached its task queues; poll it at your own interval. It is a workaround for a server that can leave `Description.routing_update` in progress for good after losing a version's propagation-complete signal: besides `routing_update`, it accepts the change once the deployment's routing is `expected` and the server's version workflows of the versions the change touched have nothing of the propagation pending. Fill `deployment.ExpectedRouting` with the build IDs now current and ramping and the ramp percentage, and set `.replaced` to the build ID of the `RoutingChange.previous` that `setCurrentVersion` or `setRampingVersion` returned.
- `WorkflowDescription.deployment_version` and `versioning_behavior` (from `Client.describeWorkflow`) report the version that ran the run's latest workflow task and the behavior that task reported: null and `.unspecified` before a versioned worker ran one.
- A `deployment.VersioningOverride` is `.pinned` (stays on a version until the override is removed), `.auto_upgrade`, or, experimental, `.one_time`: it routes the workflow to a version, current or not, until one workflow task completes there; the server then clears the override and the workflow follows the versioning behavior that worker reported. Set a one-time override at start with `StartWorkflowOptions.versioning_override` (signal-with-start and update-with-start send it too) or on a running workflow with `updateWorkflowExecutionOptions` (`.set = .{ .one_time = version }`), whose `WorkflowExecutionOptions.versioning_override` reports it while it is pending. It needs Temporal Server 1.32.0 or later; an older server, or a version it refuses, is `error.RpcFailed`, logged.
- A workflow sets an override on a child it starts with `ChildWorkflowOptions.versioning_override` (experimental, any of the three kinds), which routes the child independently of the parent's version; see [Child workflows](#child-workflows).

#### Workflow reset and execution options

`Client.resetWorkflow` starts a new run of a workflow from an earlier point in a run's history, the end of a workflow task, and returns the new run's ID. The reset point is an event ID, or a `ResetOptions.target` the client finds in the run: its first or last workflow task, or the first one a given build ID completed. `ResetOptions.post_reset_operations` changes the new run's execution options as part of the reset. `Client.updateWorkflowExecutionOptions` changes a running workflow's execution options, such as its versioning override and its priority.

<!-- example: client-reset -->
```zig
// Reset the latest run to the end of its first workflow task: the new run keeps the
// history up to there. The client finds the point in the run's history and resets
// that same run, even if another run starts in between.
const new_run_id = try client.resetWorkflow(arena, workflow_id, "", .{
    .target = .first_workflow_task,
    .reason = "greet again",
    .reapply_exclude = .{ .signals = true }, // the new run doesn't get the earlier `finish`
    // Applied to the new run as part of the reset: its tasks go ahead of others.
    .post_reset_operations = &.{.{ .update_execution_options = .{ .priority = .{ .priority_key = 1 } } }},
});
var new_run = try client.getWorkflow([]const u8, workflow_id, new_run_id);
defer new_run.deinit();
```

<!-- example: client-execution-options -->
```zig
// Auto-upgrade from the next workflow task on, whatever the workflow's definition says,
// and dispatch its tasks after other work on the task queue.
const options = try client.updateWorkflowExecutionOptions(arena, workflow_id, "", .{
    .versioning_override = .{ .set = .auto_upgrade },
    .priority = .{ .priority_key = 5 },
});
std.log.info("versioning override: {s}, priority key: {d}", .{
    if (options.versioning_override) |o| @tagName(o) else "none",
    if (options.priority) |p| p.priority_key else 0,
});
// Back to the definition's behavior and the default priority.
_ = try client.updateWorkflowExecutionOptions(arena, workflow_id, "", .{ .versioning_override = .remove, .priority = .{} });
```

<!-- example: client-reset-point -->
```zig
// Reset to the last workflow task that completed at or before `before`, such as the
// moment a bad deployment started. Reading the history of a named run makes both calls
// name the same run.
const history = try client.fetchHistory(arena, workflow_id, run_id);
const point = temporal.client.resetPointEventId(history.events.items, .{
    .last_workflow_task_at_or_before = before,
}) orelse return error.NoWorkflowTaskBefore;
const new_run_id = try client.resetWorkflow(arena, workflow_id, run_id, .{
    .workflow_task_finish_event_id = point,
    .reason = "undo the bad deployment",
});
```
Notes:
- The reset point is the event ID of a workflow task's completed, failed, or timed-out event, or its started event, in `ResetOptions.workflow_task_finish_event_id`, or a `ResetOptions.target`; set one of them. Naming neither or both, or an empty `.build_id`, is `error.InvalidOptions` before any call. An event ID the server refuses is `error.RpcFailed`. An unknown workflow or run is `error.NotFound`.
- `.first_workflow_task` and `.last_workflow_task` read the base run's history: the event ID of its first or last workflow task completed event, or, when no workflow task has completed, the started event of the first scheduled one (which the server refuses as `error.RpcFailed` if that task hasn't started). With an empty run ID, the client first describes the workflow to pin its latest run, and the reset names that run. A target is found without running the client's codecs over the description or history it reads, so a run holding payloads they can't decode, such as one encrypted with a retired key, can still be reset by target.
- `.build_id` resets to the end of the first workflow task a worker with that build ID (`worker.Options.build_id`) completed, as the server recorded it in the run's reset points. That point can be in an earlier run of the chain, which is then the run reset.
- A target that finds no point is `error.NoResetPoint`, and nothing is reset: a history with no workflow task, or no reset point for the build ID, or one that isn't resettable or has expired.
- `client.resetPointEventId(events, point)` gives the event ID for a history you read yourself, with the same rule for the first and last workflow task, and `.last_workflow_task_at_or_before` finds the last workflow task that completed at or before a time. It returns null when there is no such point.
- A running base run ends terminated, as does the workflow's current run; a closed base run stays as it was. `WorkflowRun.get` on a handle that names the base run's ID, such as one `executeWorkflow` returned, doesn't follow the reset: it returns `error.WorkflowTerminated` (or the run's own result if it had closed). A handle made with an empty run ID reads the latest run when `get` runs, so it gets the new run's result.
- Signals, updates, and Nexus events recorded after the reset point are reapplied to the new run unless `ResetOptions.reapply_exclude` excludes them. On Temporal Server 1.33 and later, repeating `resetWorkflow` with the same `request_id` returns the existing reset run's ID, but only while that run is still the workflow's current run: after another reset or a continue-as-new, the repeated request resets again and terminates the current run. Older servers may reset again every time, and a distinct `request_id` always resets again.
- `ResetOptions.post_reset_operations` are applied by the server to the new run, in order, as part of the reset. Each is a `WorkflowExecutionOptionsChanges` that must change something, or the reset is `error.InvalidOptions`. A change the server refuses, such as a pin to a version no worker has polled with, fails the reset with `error.RpcFailed`. There is no post-reset signal: no server release applies one, so signal the new run after `resetWorkflow` returns.
- A reset is retried with the connection's retry policy only after RESOURCE_EXHAUSTED, the server's refusal under load, which says it was not applied; after any other failure, UNAVAILABLE included, it is sent once, since the server may have applied it and repeating it can still reset again (always on older servers, and on 1.33+ once another run becomes current). A view whose `RpcOptions.retry` is `false` sends it once in every case. The calls a target makes before it are ordinary calls and retry. A transport failure of the reset is `error.RpcFailed` too, and after it the reset may or may not have happened: before resetting again, describe the base run, whose `raw.workflow_extended_info.reset_run_id` names the new run once it has been reset.
- In `WorkflowExecutionOptionsChanges`, `null` leaves an option as it is, `.remove` clears the override, and `.set` replaces it; changing nothing is `error.InvalidOptions`. A pin (`.set = .{ .pinned = version }`) needs a worker of that version to have polled the workflow's task queue, or it is `error.RpcFailed`; auto-upgrade needs none. A closed workflow is `error.NotFound`.
- `priority` replaces the workflow's priority and fairness as a whole, and `.{}` puts them back to the server's defaults. It needs server 1.30 or later. `WorkflowExecutionOptions.priority` reads it back, null when every field is at its default.
- The server's refusals are logged as warnings with its reason.

#### Namespaces and raw service access

`Client.callService` calls any method of the workflow, operator, cloud, test, and health services, with the method's generated protobuf request and response types from `temporal.proto`. Namespaces are managed this way, through the workflow service's `RegisterNamespace`, `DescribeNamespace`, `UpdateNamespace`, `ListNamespaces`, and the operator service's `DeleteNamespace`.

<!-- example: client-service-calls -->
```zig
const errordetails = temporal.proto.temporal.api.errordetails.v1;
// Any method of the workflow, operator, cloud, test or health service, with its
// generated request and response types.
_ = try client.callService(.workflow, "RegisterNamespace", arena, .{
    .namespace = "orders",
    .description = "Order processing",
    .workflow_execution_retention_period = .{ .seconds = 7 * 24 * 60 * 60 },
}, null);
const described = try client.callService(.workflow, "DescribeNamespace", arena, .{ .namespace = "orders" }, null);
const description = described.namespace_info.?.description; // "Order processing"

// A refused call returns the error of its gRPC status; `failure` holds the status.
var failure: ?temporal.client.RpcFailure = null;
_ = client.callService(.workflow, "DescribeNamespace", arena, .{ .namespace = "returns" }, &failure) catch |err| switch (err) {
    error.NotFound => if (try failure.?.detail(errordetails.NamespaceNotFoundFailure, arena)) |missing|
        std.log.info("no namespace {s}", .{missing.namespace}),
    else => return err,
};
// Per-call deadline, retries and metadata come from a view.
var patient = try client.withRpcOptions(.{ .timeout = .fromSeconds(10), .retry = true });
_ = try patient.callService(.operator, "ListSearchAttributes", arena, .{ .namespace = "orders" }, null);
```
Notes:
- The service is a `client.Service` (`.workflow`, `.operator`, `.cloud`, `.test_service` for the time-skipping test server, `.health`) and the method is its name in the service's .proto file. `client.ServiceRequest(service, method)` and `client.ServiceResponse(service, method)` are its types, read at compile time from the generated service declarations, so regenerating the protobuf code adds new methods. A method the service doesn't have, or a streaming one (`Health.Watch`), is a compile error. The response is allocated from the arena passed to the call.
- The request is sent exactly as given: the payload codecs (`Options.codecs`) and `encode_failure_attributes` aren't applied to the request or the response, the client's namespace and identity aren't filled in, and the call doesn't pass through `Options.interceptors`.
- A refused call returns the `client.CallServiceError` of its gRPC status: CANCELLED is `error.RpcCanceled`, UNKNOWN (and any code outside 1 to 16) `error.Unknown`, INVALID_ARGUMENT `error.InvalidArgument`, DEADLINE_EXCEEDED `error.DeadlineExceeded`, NOT_FOUND `error.NotFound`, ALREADY_EXISTS `error.AlreadyExists`, PERMISSION_DENIED `error.PermissionDenied`, RESOURCE_EXHAUSTED `error.ResourceExhausted`, FAILED_PRECONDITION `error.FailedPrecondition`, ABORTED `error.Aborted`, OUT_OF_RANGE `error.OutOfRange`, UNIMPLEMENTED `error.Unimplemented`, INTERNAL `error.Internal`, UNAVAILABLE `error.Unavailable`, DATA_LOSS `error.DataLoss`, and UNAUTHENTICATED `error.Unauthenticated`. A call that runs out of its deadline is `error.DeadlineExceeded`, though sdk-core reports it as CANCELLED. `error.RpcFailed` is a failure without a gRPC status, such as a transport error or a first connection that failed; `error.Canceled` means the calling task was canceled, which cancels the call; `error.InvalidResponse` means the answer didn't decode as the response type.
- A request with a protobuf `string` field, at any depth, that isn't valid UTF-8 isn't sent: the call returns `error.InvalidArgument`, and the failure or warning names the field by its proto path (such as `execution.workflow_id`) and says no call was made. The client's typed calls check their requests the same way and fail as for a server's INVALID_ARGUMENT.
- The last argument, a `?*?client.RpcFailure`, receives the status of a failed call: `code` (a `client.RpcCode`, null for `error.RpcFailed`), `message`, and the serialized `details`, allocated from the call's arena. `detail(T, arena)` returns the first detail that is a `T`, a generated message type such as those in `temporal.proto.temporal.api.errordetails.v1`, or null. It stays null after a success. With a failure to fill, nothing is logged; without one, a failure other than `error.NotFound` and `error.AlreadyExists` is logged as a warning.
- A call makes one attempt, within `Options.rpc_timeout` (sdk-core's default without one), long-polls included. A view from `withRpcOptions` gives it its own `timeout`, `retry = true` for retries with the connection's retry policy, and `metadata` and `binary_metadata`.
- The cloud service is Temporal Cloud's operations API; use `client.CloudOperationsClient` ([Cloud Operations API](#cloud-operations-api)) for its default address, TLS, and `temporal-cloud-api-version` header, or connect a `Client` to `saas-api.tmprl.cloud:443` with TLS and an API key. A server without it, such as the dev server, answers a cloud call with `error.Unimplemented`.

#### Cloud Operations API

Experimental: `client.CloudOperationsClient` is a dedicated client for Temporal Cloud's Operations API (`temporal.api.cloud.cloudservice.v1.CloudService`). It defaults to `saas-api.tmprl.cloud:443` with TLS enabled and sends the `temporal-cloud-api-version` header (`v0.17.0` by default) on every call.

<!-- example: client-cloud-operations -->
```zig
// Connects to saas-api.tmprl.cloud:443 with TLS enabled and sends the
// temporal-cloud-api-version header (default "v0.17.0") on every call.
var cloud = try temporal.client.CloudOperationsClient.connect(gpa, io, .{
    .api_key = api_key,
});
defer cloud.close();

// Typed calls to temporal.api.cloud.cloudservice.v1.CloudService.
const list = try cloud.call("GetNamespaces", arena, .{ .page_size = 50 }, null);
for (list.namespaces.items) |ns| {
    std.log.info("cloud namespace: {s}", .{ns.namespace});
}

// Per-call deadline, retries, and metadata come from a borrowed view.
var quick = try cloud.withRpcOptions(.{ .timeout = .fromSeconds(5), .retry = true });
var failure: ?temporal.client.RpcFailure = null;
_ = quick.call("GetNamespace", arena, .{ .namespace = "orders.a1b2c" }, &failure) catch |err| switch (err) {
    error.NotFound => std.log.info("missing namespace: {s}", .{failure.?.message}),
    else => return err,
};

// Rotate the API key or extra headers without dropping temporal-cloud-api-version.
try cloud.updateApiKey(rotated_key);
try cloud.updateHeaders(&.{.{ .key = "x-caller", .value = "ops-tool" }});
```
Notes:
- `CloudOperationsClient.Options` defaults `host_port` to `"saas-api.tmprl.cloud:443"`, `tls` to `.{}` (system root certificates), and `version` to `"v0.17.0"`. Set `tls = null` for plaintext endpoints such as a local test server, and set `version = ""` to omit the `temporal-cloud-api-version` header. An explicit `temporal-cloud-api-version` entry in `Options.headers` (in any case) overrides `Options.version`.
- `CloudOperationsClient.init` creates a lazy client that connects on first use (`ensureConnected` connects explicitly). Both `connect` and `init` validate `version`, `api_key`, `headers`, and transport options and return `error.InvalidOptions`, logged, on bad values.
- `CloudOperationsClient.call` accepts only methods of `temporal.api.cloud.cloudservice.v1.CloudService` with their generated request and response types (`client.ServiceRequest(.cloud, method)` and `client.ServiceResponse(.cloud, method)`). It shares `Client.callService(.cloud, ...)` semantics: UTF-8 validation on request string fields before connecting or sending (`error.InvalidArgument` with the proto field path in `RpcFailure`), gRPC status mapping to `client.CallServiceError`, and `client.RpcFailure` reporting.
- `CloudOperationsClient.withRpcOptions` returns a borrowed view (`close` is a no-op) that overrides per-call `timeout`, `retry`, `metadata`, and `binary_metadata` while preserving `temporal-cloud-api-version` unless `RpcOptions.metadata` overrides it.
- `CloudOperationsClient.updateApiKey` and `CloudOperationsClient.updateHeaders` update credentials and gRPC headers on connected and unconnected clients alike. `updateHeaders` preserves the client's initial `temporal-cloud-api-version` (from `Options.headers` if set there, otherwise `Options.version`) unless `headers` specifies it explicitly or that effective initial version is empty; invalid arguments return `error.InvalidOptions` without changing existing state.

### Workflows
#### Definition
A workflow is a function taking `*workflow.Context` first, or a struct whose fields are the run's state and whose `pub fn run` is the workflow; `workflow.Def` (or `workflow.DefWithOptions`) names it.

<!-- example: workflow-definition -->
```zig
const workflow = temporal.workflow;
const activity = temporal.activity;
fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hello, {s}!", .{name});
}
pub const Greet = activity.Def("greet", greet);
const greet_options: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
fn greeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    return ctx.executeActivity(Greet, greet_options, .{name}).get();
}
pub const Greeting = workflow.Def("greeting", greeting);

pub const Greeter = struct {
    greeted: usize = 0,
    pub fn run(g: *Greeter, ctx: *workflow.Context, name: []const u8) ![]const u8 {
        g.greeted += 1;
        return ctx.executeActivity(Greet, greet_options, .{name}).get();
    }
};
pub const GreeterWorkflow = workflow.DefWithOptions("greeter", Greeter, .{ .versioning_behavior = .auto_upgrade });
```

Notes:
- `Args` and `Result` come from the signature; a bad signature or a struct field without a default is a compile error.
- A struct workflow may declare `pub fn init(self: *W, ctx: *workflow.Context, args...) void` (or `!void`) with exactly `run`'s argument types. It is called once per run with the same arguments as `run`, before any signal or update handler runs and before `run`, to set up the state handlers read, such as a `ctx` field; see [Signals, queries, and updates](#signals-queries-and-updates). It runs in the workflow's coroutine after the inbound interceptors, may call what `run` may, and should return without blocking, since the held handlers wait for it. Its error fails the workflow (or the task) as `run`'s would, and then neither `run` nor the held handlers run. Any other `pub` declaration named `init` is a compile error. Without `init`, `W` starts as `W{}` and `run` sets it up.
- Arguments, results, and `ctx.allocator()` memory live in the run's arena while the run stays cached.
- A returned error fails the workflow, `error.Canceled` cancels it, and `error.OutOfMemory` fails only the workflow task, which is retried.

#### Determinism
Workflow code runs again on replay and must make the same calls in the same order. `ctx.io()` is a `std.Io` that makes this hold:
- Coroutines run one at a time in FIFO order; `io.sleep` is a durable timer, `io.now` is workflow time, and `io.random` is seeded from the run.
- File, network, and process calls and secure randomness fail on it.
- Don't use threads, the wall clock, other randomness, unordered hash map iteration, or other I/O; use an activity or `ctx.sideEffect`.
- To loop over a hash map, use `workflow.sortedKeys(ctx.allocator(), &map)` or `workflow.sortedEntries`, which return its keys or entries sorted by key (integer, enum, or `[]const u8`). The array hash maps keep insertion order and can be iterated directly.

`workflow.Context.randomUuid` returns a random (version 4) UUID as text, drawn from the run's seeded randomness: a replay gets the same values in the same order, so it can name a child workflow or go in an activity's arguments.

<!-- example: workflow-uuid -->
```zig
fn greetChildById(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const id = try ctx.randomUuid(); // the same on replay
    const child = ctx.executeChildWorkflow(Greeting, .{ .id = id, .execution_timeout = .fromSeconds(60) }, .{name});
    return ctx.allocator().print("{s} ({s})", .{ try child.get(), id });
}
pub const GreetChildById = workflow.Def("greet_child_by_id", greetChildById);
```

#### Activities and local activities
`workflow.Context.executeActivity` schedules an activity and returns a `workflow.ActivityFuture`; `executeLocalActivity` runs a short one on the workflow's own worker.

<!-- example: workflow-activities -->
```zig
fn greetTwice(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    // Both start now; `get` waits for each result.
    const remote = ctx.executeActivity(Greet, .{
        .start_to_close_timeout = .fromSeconds(10),
        .retry_policy = .{ .maximum_attempts = 3 },
        .summary = "greet the caller", // shown on the scheduled event in the UI
        .priority = .{ .priority_key = 2, .fairness_key = "tenant-a" },
        .versioning_intent = .compatible, // with build-ID versioning: this workflow's build
    }, .{name});
    const local = ctx.executeLocalActivityByName([]const u8, "greet", .{
        .start_to_close_timeout = .fromSeconds(5),
        .summary = "greet a friend",
    }, .{"local friend"});
    return ctx.allocator().print("{s} {s}", .{ try remote.get(), try local.get() });
}
pub const GreetTwice = workflow.Def("greet_twice", greetTwice);
```

Notes:
- `start_to_close_timeout` or `schedule_to_close_timeout` is required. Without either, the activity isn't scheduled and its future's `get` returns `error.InvalidOptions` (logged), for `executeActivity`, `executeActivityByName` and `executeLocalActivity` alike. The workflow task doesn't fail, so the workflow can handle the error and go on.
- On `error.ActivityFailed`, `future.failure()` has the failure; returning the error fails the workflow with that failure.
- `future.cancel()`, or canceling the waiting coroutine, cancels the activity as `cancellation_type` says.
- Any number of coroutines may wait on the same future, of any kind: an activity's or local activity's, a child workflow's or Nexus operation's (`get` and `started`), or a signal or cancellation request to another workflow. All of them return once it resolves, in the order they began waiting. Canceling one of them still requests the operation's cancellation, which the others then see in its outcome.
- `summary` (on `workflow.ActivityOptions` and `workflow.LocalActivityOptions`) is a single line the UI and CLI show on the activity's scheduled or marker event. It is sent as a JSON string payload through the worker's codecs; empty sends none.
- `priority` is a `workflow.Priority`; null uses the workflow's, and each zero field inherits the workflow's value. A value the server rejects fails the workflow task.
- `versioning_intent` (`workflow.VersioningIntent`: `unspecified`, `compatible`, `default`) picks the build an activity runs on, only on task queues with build-ID-based versioning rules. `unspecified` means `compatible` on the workflow's own task queue and `default` elsewhere.
- Adding any of the three to existing workflow code doesn't break replay of histories recorded without them.
- `arguments_in_marker` (on `workflow.LocalActivityOptions`, default false) records the local activity's arguments in its marker event beside the result, so they show in the workflow's history. The marker holds the argument payloads as the worker's payload codecs encoded them. Turning it on or off doesn't break replay of histories recorded either way.

#### Timers and conditions
`ctx.sleep` blocks on a durable timer, as `ctx.io().sleep` does, and takes `workflow.SleepOptions`: a `summary` the UI and CLI show on the timer's started event. `workflow.Context.await` blocks until a condition holds, and `awaitTimeout` gives up after a timeout.

<!-- example: workflow-timers -->
```zig
pub const Answer = workflow.SignalDef("answer", fn () void);
fn setTrue(b: *bool) void {
    b.* = true;
}
fn isTrue(b: *bool) bool {
    return b.*;
}
fn patientGreeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    try ctx.sleep(.fromSeconds(60 * 60), .{ .summary = "give them an hour" }); // a durable timer
    const answered = try ctx.allocator().create(bool); // handler state outlives this call
    answered.* = false;
    try ctx.setSignalHandler(Answer, answered, setTrue);
    if (try ctx.awaitTimeout(.fromSeconds(24 * 60 * 60), answered, isTrue)) return name;
    return "no answer";
}
pub const PatientGreeting = workflow.Def("patient_greeting", patientGreeting);
```

Notes:
- The condition reruns whenever all coroutines have blocked, so it must be cheap and change nothing.
- `awaitTimeout` returns whether the condition holds when it returns: false only if the timeout passed and the condition still doesn't hold. When the timer fires in the same workflow task as the signal, update, or result that makes the condition true, directly or through another coroutine, it returns true: the timeout takes effect only after the rest of that workflow task has run. Both return `error.Canceled` if the coroutine is canceled.
- To race or cancel a timer, run `std.Io.sleep` or `workflow.Context.sleep` as a coroutine (`io.async`, or a `std.Io.Select` case, as the next example does): canceling the coroutine cancels the timer, and the sleep returns `error.Canceled`.
- The summary is sent as a JSON string payload through the worker's payload codecs; an empty one sends none, so the timer is the one `ctx.io().sleep` starts. A summary doesn't affect replay. `awaitTimeout`'s timer has no summary.

#### Concurrency
`ctx.io()` gives workflows `std.Io` concurrency: `io.async` futures, `std.Io.Select`, `std.Io.Group`, `std.Io.Mutex`, `std.Io.Semaphore`, `std.Io.Event`, `std.Io.Condition`, and `std.Io.Queue`. Blocked coroutines are woken in the order they started waiting, but a woken coroutine is not guaranteed to get what it waited for: a coroutine that releases a `std.Io.Mutex` or a `std.Io.Semaphore` permit and takes it again before it blocks gets it first, so code must not depend on the order in which coroutines acquire them. A coroutine canceled while blocked on any of them gets `error.Canceled`.

<!-- example: workflow-select -->
```zig
const Outcome = union(enum) { greeting: workflow.ActivityError![]const u8, timeout: std.Io.Cancelable!void };

fn greetWithin(ctx: *workflow.Context, name: []const u8, patience: std.Io.Duration) ![]const u8 {
    var buffer: [2]Outcome = undefined;
    var select: std.Io.Select(Outcome) = .init(ctx.io(), &buffer);
    defer select.cancelDiscard(); // cancels the loser: the activity or the timer
    select.async(.greeting, workflow.ActivityFuture([]const u8).get, .{ctx.executeActivity(Greet, greet_options, .{name})});
    select.async(.timeout, std.Io.sleep, .{ ctx.io(), patience, .awake });
    return switch (try select.await()) {
        .greeting => |result| try result,
        .timeout => "Nobody answered.",
    };
}
pub const GreetWithin = workflow.Def("greet_within", greetWithin);
```

<!-- example: workflow-group -->
```zig
fn greetInto(ctx: *workflow.Context, name: []const u8, out: *std.Io.Queue([]const u8)) void {
    const hello = ctx.executeActivity(Greet, greet_options, .{name}).get() catch "(no greeting)";
    out.putOne(ctx.io(), hello) catch {};
}
fn greetAll(ctx: *workflow.Context, names: []const []const u8) ![]const []const u8 {
    const io = ctx.io();
    const greetings = try ctx.allocator().alloc([]const u8, names.len);
    var buffer: [4][]const u8 = undefined;
    var queue: std.Io.Queue([]const u8) = .init(&buffer);
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (names) |name| group.async(io, greetInto, .{ ctx, name, &queue });
    for (greetings) |*g| g.* = try queue.getOne(io); // in completion order
    return greetings;
}
pub const GreetAll = workflow.Def("greet_all", greetAll);
```

A value one coroutine sets and another waits for is a field plus a `std.Io.Event`: the setter writes the field, then calls `set`; the waiter calls `wait`, then reads the field. This is the idiom; the SDK has no separate type for this.

<!-- example: workflow-event-value -->
```zig
const Reply = struct { value: []const u8 = "", ready: std.Io.Event = .unset };
fn fetchReply(ctx: *workflow.Context, name: []const u8, out: *Reply) void {
    ctx.setCoroutineName("fetch-reply") catch {}; // shown by stack-trace queries
    out.value = ctx.executeActivity(Greet, greet_options, .{name}).get() catch "(no greeting)";
    out.ready.set(ctx.io()); // after the value is written
}
fn greetWhenReady(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const io = ctx.io();
    var reply: Reply = .{};
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    group.async(io, fetchReply, .{ ctx, name, &reply });
    try reply.ready.wait(io);
    return reply.value;
}
pub const GreetWhenReady = workflow.Def("greet_when_ready", greetWhenReady);
```

Notes:
- Canceling a coroutine cancels what it waits on: its timer, activity, child workflow, or unrecorded external signal.
- Call `cancelDiscard`, `cancel`, or `await` before a `Select` or `Group` leaves scope.
- A `Select` case can receive from a channel: `select.async(.received, std.Io.Queue(T).getOne, .{ &queue, io })`. Canceling a receive that is still waiting takes nothing from the queue, but `cancelDiscard` drops the value of a receive that has already completed and not been awaited; use `cancel` in a loop to get those values back.
- To poll without blocking (a select's "default" case), use `queue.get(io, buffer, 0)`, which returns 0 when the queue is empty, or a future's `isReady()` (`ActivityFuture` and the other SDK futures), `Event.isSet()`, or `ctx.await` on workflow state.
- `ctx.setCoroutineName(name)` names the calling coroutine for stack-trace queries and copies `name` into `ctx.allocator()`; `ctx.coroutineName()` reads it. Unnamed coroutines are `workflow`, `signal`, `update`, `async`, or `group`.
- The workflow ends when its function returns, whatever coroutines are still running.

#### Signals, queries, and updates
`workflow.SignalDef`, `QueryDef`, and `UpdateDef` name messages that change, read, or change and answer a workflow's state; a struct workflow maps them to methods.

<!-- example: workflow-handlers -->
```zig
pub const AddGuest = workflow.SignalDef("add_guest", fn (name: []const u8) void);
pub const GuestCount = workflow.QueryDef("guest_count", fn () usize);
pub const Close = workflow.UpdateDef("close", fn (farewell: []const u8) usize);
pub const Party = struct {
    guests: usize = 0,
    closed: bool = false,
    pub const signals = .{ .addGuest = AddGuest };
    pub const queries = .{ .guestCount = GuestCount };
    pub const updates = .{ .close = .{ Close, .checkClose } };
    pub fn run(p: *Party, ctx: *workflow.Context) !usize {
        try ctx.await(p, isClosed);
        try ctx.await(ctx, workflow.Context.allHandlersFinished);
        return p.guests;
    }
    pub fn addGuest(p: *Party, _: []const u8) void {
        p.guests += 1;
    }
    pub fn guestCount(p: *Party) usize {
        return p.guests;
    }
    pub fn close(p: *Party, _: []const u8) usize {
        defer p.closed = true;
        return p.guests;
    }
    pub fn checkClose(_: *Party, farewell: []const u8) error{EmptyFarewell}!void {
        if (farewell.len == 0) return error.EmptyFarewell;
    }
    fn isClosed(p: *Party) bool {
        return p.closed;
    }
};
pub const PartyWorkflow = workflow.Def("party", Party);
```

Handler methods take no `Context`. A struct workflow whose handlers need one (to log, allocate, or run an activity) declares `init`, which receives the context and `run`'s arguments before any signal or update handler runs:

<!-- example: workflow-init -->
```zig
pub const Join = workflow.SignalDef("join", fn (name: []const u8) void);
pub const Roster = struct {
    ctx: *workflow.Context = undefined, // init sets it before any handler runs
    names: std.ArrayList([]const u8) = .empty,
    pub const signals = .{ .join = Join };
    pub fn init(r: *Roster, ctx: *workflow.Context, host: []const u8) !void {
        r.ctx = ctx;
        try r.names.append(ctx.allocator(), host);
    }
    pub fn run(r: *Roster, ctx: *workflow.Context, _: []const u8) ![]const u8 {
        // A signal sent with the start has already been added.
        return std.mem.join(ctx.allocator(), ", ", r.names.items);
    }
    pub fn join(r: *Roster, name: []const u8) !void {
        try r.names.append(r.ctx.allocator(), name);
    }
};
pub const RosterWorkflow = workflow.Def("roster", Roster);
```

Notes:
- Function workflows use `ctx.setSignalHandler`, `setQueryHandler`, and `setUpdateHandler(WithValidator)`, with a context from `ctx.allocator()`. `ctx.currentUpdate()` gives an update handler or validator its update's ID and name.
- Signal and update handlers run in their own coroutines and may block; query handlers and validators must only read state (see below).
- `ctx.setSignalHandlerByName` handles a signal named at run time, and `ctx.setDynamicSignalHandler` every signal without a handler.
- Signals that arrived before their handler was registered, such as one sent with the start, are buffered. Registering the handler (`setSignalHandler`, its by-name and dynamic forms, or `signalChannel`) runs their handlers in arrival order, each until it returns or first blocks, before the call returns, so the workflow cannot complete without having seen them. A struct workflow's declared handlers take the first task's signals and updates once its arguments decoded: with `init`, each runs until it returns or first blocks after `init` returns and before `run` is called, so `run` sees them; without `init`, they run once `run` first blocks or returns, so a `run` that returns without blocking can finish before them (declare `init` to change that). A handler that `init` registers for a signal delivered with the start is the exception to running before the call returns: it is held with the declared handlers, and runs after `init` returns, after the declared handlers' held runs, in the order `init` registered it, whatever order the signals arrived in. A run whose history was recorded before handlers ran at registration, or before a struct workflow's `init` ran them first, keeps that history's timing when it is replayed.
- Updates are validated and accepted in arrival order, and each accepted update's handler runs until it returns or first blocks before the next update's validator runs, so a validator sees what earlier updates' handlers changed. Updates buffered before their handler was registered are taken at registration the same way, before the call returns, so set up the state a handler reads before registering it. A struct workflow's updates delivered in its first workflow task whose handlers the struct declares are validated when they arrive, before `init` and `run`, so a validator may see `W{}`; their handlers start after `init` (or with `run`, without `init`) as the signals' do. An update delivered with the start whose handler `init` registers is buffered until then and validated and accepted at that registration, so its validator sees `init`'s state up to that call; its handler likewise doesn't run before the call returns: it runs after `init` returns, after the declared handlers' held runs, in registration order. A run whose history was recorded before this order replays in the old one.
- A handler can carry a description, which Temporal's UI shows from the answer to the `__temporal_workflow_metadata` query: `.description` in `QueryHandlerOptions` (`ctx.setQueryHandlerWithOptions`) or `HandlerOptions` (`setSignalHandlerWithOptions`, `setUpdateHandlerWithOptions`), or in a struct workflow's entry, such as `.{ GuestCount, .{ .description = "Guests so far" } }`. See [Stack trace and metadata queries](#stack-trace-and-metadata-queries).

`ctx.setDynamicQueryHandler(context, handler)` answers every query that has no handler of its own. The handler gets the query type and the arguments still encoded (`converter.EncodedValues`), like a dynamic signal handler, and returns the answer:

<!-- example: workflow-dynamic-query -->
```zig
const Lobby = struct {
    ctx: *workflow.Context,
    guests: usize = 0,
    fn addGuest(l: *Lobby, _: []const u8) void {
        l.guests += 1;
    }
    fn full(l: *Lobby) bool {
        return l.guests >= 2;
    }
    // Answers every query without a handler of its own; it may only read the lobby.
    fn anyQuery(l: *Lobby, name: []const u8, args: temporal.converter.EncodedValues) ![]const u8 {
        if (!std.mem.eql(u8, name, "welcome")) return error.UnknownQuery;
        const a = l.ctx.allocator();
        const guest = try args.get([]const u8, a, 0);
        return a.print("Welcome, {s}! {d} here so far.", .{ guest, l.guests });
    }
};
fn lobby(ctx: *workflow.Context) !usize {
    const l = try ctx.allocator().create(Lobby); // outlives the workflow function
    l.* = .{ .ctx = ctx };
    try ctx.setSignalHandler(AddGuest, l, Lobby.addGuest);
    try ctx.setDynamicQueryHandler(l, Lobby.anyQuery);
    try ctx.await(l, Lobby.full);
    return l.guests;
}
pub const LobbyWorkflow = workflow.Def("lobby", lobby);
```

Notes:
- A handler registered for a query type with `setQueryHandler` (or a struct workflow's `queries`) still answers that type. Without a dynamic handler, a query of an unregistered type fails with `QueryNotRegistered`, naming the registered types.
- An error from the handler, or an argument that doesn't decode, fails the query with the error's name. Registering again replaces the dynamic handler; its context must outlive the run, and one on a live workflow coroutine's stack returns `error.QueryContextOnStack`.
- Query handlers and update validators must not change workflow state: history doesn't record queries or rejected updates, so a change would make the run differ from its replay. A call from one that would start an activity, timer, child workflow or any other command (`executeActivity`, `sleep`, `executeChildWorkflow`, `signalExternalWorkflow`, `upsertMemo`, `completeSession`, ...), register or remove a handler (`setSignalHandler`, `signalChannel`, `setUpdateHandler`, ...), take a signal from a channel (`receive`, `tryReceive`), change the run's settings (`setVersioningBehavior`), start a coroutine (`io.concurrent`), or block (`ctx.await`, a pending future's `get`) is refused: it returns `error.InvalidOptions` or `error.Canceled` (or does nothing, where it can't fail), the query fails or the update is rejected with a `ReadOnlyViolation` failure whose message names the call, whatever the handler returns, no command is sent, and the workflow task doesn't fail. A zero `sleep` returns at once, `io.async` runs its function inline, and `io.random` draws without moving the workflow's random sequence. `ctx.fail` and `ctx.failWith` describe the query's failure or the update's rejection, not the workflow's.
- `setCoroutineName` does nothing in a query handler or a validator run on delivery, which run outside any coroutine, so the query or update goes on. It is refused like the calls above in a validator that runs in a coroutine, which happens when the workflow function or a handler registers the handler of an update that is waiting for one: it would otherwise rename that coroutine.
- Query types Temporal's tools send (`__stack_trace`, `__enhanced_stack_trace`, and those starting with `__temporal`) don't go to the dynamic handler. The worker answers `__stack_trace`, `__enhanced_stack_trace` and `__temporal_workflow_metadata` itself (see [Stack trace query](#stack-trace-query) and [Stack trace and metadata queries](#stack-trace-and-metadata-queries)); other `__temporal` types fail with `QueryNotRegistered`.
- In a query handler, `ctx.allocator()` is the query's memory, freed once the answer is sent, so decoding arguments there doesn't grow the run.
- Waits that can't fail can't be refused: an uncancelable wait that would block (such as `std.Io.Mutex.lockUncancelable` on a mutex the workflow holds), or awaiting or canceling a pending `std.Io.Future`, panics the worker in a query handler or a validator run on delivery. A validator run in a handler's coroutine (when the handler registers the update's handler) blocks only that coroutine, and its update is rejected with `ReadOnlyViolation` once the wait ends. Don't wait in them.
- A handler or validator that wakes a workflow coroutine through `std.Io` (`Event.set`, `Condition.signal`, `Queue.put`, `Mutex.unlock` on something a coroutine waits for) also fails the query or has the update rejected with `ReadOnlyViolation`. The wake itself still happens, since `std.Io` has already changed the primitive: the woken coroutine runs in the next workflow task that runs workflow code.
- The SDK can't undo a change a handler makes to workflow data or to a `std.Io` primitive, and doesn't detect one that wakes nothing; keeping to reads is the handler's job.
- The rules apply only to the handler's or validator's own code: other coroutines, including ones that run while a validator is blocked, are unaffected. A validator run in a coroutine neither sees nor uses up that coroutine's cancellation: `io.checkCancel` and a zero `sleep` return normally, and the cancel stays for the coroutine's own code.

A validator that returns an error rejects the update with the error's name as its message. To say why, return `ctx.fail(...)` from the validator: the update is rejected with that application failure, its message and type, and the caller's `failure` gets them. The message must outlive the run, so format it in `ctx.allocator()`:

<!-- example: workflow-update-validator -->
```zig
pub const SetLimit = workflow.UpdateDef("set_limit", fn (limit: i64) i64);
const Limits = struct {
    ctx: *workflow.Context,
    limit: i64 = 10,
    set: bool = false,
    fn setLimit(l: *Limits, limit: i64) i64 {
        defer l.set = true;
        const old = l.limit;
        l.limit = limit;
        return old;
    }
    // Rejects with a message and a failure type, not only an error name. The message must
    // outlive the run, so it lives in `ctx.allocator()`.
    fn checkLimit(l: *Limits, limit: i64) error{ ApplicationFailure, OutOfMemory }!void {
        if (limit > 0) return;
        return l.ctx.fail(.{
            .message = try l.ctx.allocator().print("limit must be positive, got {d}", .{limit}),
            .type = "InvalidLimit",
        });
    }
    fn isSet(l: *Limits) bool {
        return l.set;
    }
};
fn limits(ctx: *workflow.Context) !i64 {
    const l = try ctx.allocator().create(Limits); // outlives the workflow function
    l.* = .{ .ctx = ctx };
    try ctx.setUpdateHandlerWithValidator(SetLimit, l, Limits.setLimit, Limits.checkLimit);
    try ctx.await(l, Limits.isSet);
    try ctx.await(ctx, workflow.Context.allHandlersFinished);
    return l.limit;
}
pub const LimitsWorkflow = workflow.Def("limits", limits);
```

`ctx.setDynamicUpdateHandler(context, handler)` takes every update that has no handler of its own, and `ctx.setDynamicUpdateHandlerWithValidator(context, handler, validator)` checks it first. Both get the update name and the arguments still encoded (`converter.EncodedValues`), and the handler returns the update's result:

<!-- example: workflow-dynamic-update -->
```zig
pub const CloseTally = workflow.SignalDef("close_tally", fn () void);
pub const Ping = workflow.SignalDef("ping", fn () void);
const Tally = struct {
    ctx: *workflow.Context,
    total: i64 = 0,
    closed: bool = false,
    // Takes every update without a handler of its own, in a coroutine of its own.
    fn anyUpdate(t: *Tally, name: []const u8, args: temporal.converter.EncodedValues) !i64 {
        const amount = try args.get(i64, t.ctx.allocator(), 0);
        t.total += if (std.mem.eql(u8, name, "subtract")) -amount else amount;
        return t.total;
    }
    // Runs before the update is accepted; its error rejects the update.
    fn checkUpdate(_: *Tally, name: []const u8, _: temporal.converter.EncodedValues) !void {
        if (!std.mem.eql(u8, name, "add") and !std.mem.eql(u8, name, "subtract")) return error.UnknownUpdate;
    }
    fn ping(t: *Tally) !void {
        try t.ctx.io().sleep(.fromSeconds(60), .awake);
    }
    fn close(t: *Tally) void {
        t.closed = true;
    }
    fn isClosed(t: *Tally) bool {
        return t.closed;
    }
};
fn tally(ctx: *workflow.Context) !i64 {
    const t = try ctx.allocator().create(Tally);
    t.* = .{ .ctx = ctx };
    try ctx.setDynamicUpdateHandlerWithValidator(t, Tally.anyUpdate, Tally.checkUpdate);
    try ctx.setSignalHandler(CloseTally, t, Tally.close);
    // A ping may still be sleeping when the tally closes; that is fine, so no warning.
    try ctx.setSignalHandlerWithOptions(Ping, t, Tally.ping, .{ .unfinished_policy = .abandon });
    try ctx.await(t, Tally.isClosed);
    return t.total;
}
pub const TallyWorkflow = workflow.Def("tally", tally);
```

Notes:
- The handler runs in a coroutine of its own, like a typed update handler: it may block, and `ctx.currentUpdate()` names the update there and in the validator. Its error rejects the update after acceptance, with the failure described as for a typed handler; the validator's error rejects it before acceptance, leaving no trace in history.
- A handler registered for an update name with `setUpdateHandler` (or a struct workflow's `updates`) still takes that name. Updates delivered before the dynamic handler is registered, in the same workflow task, reach it in arrival order. Without one, an update of an unregistered name is rejected with `UpdateNotRegistered`.
- An argument that doesn't decode is the handler's error (or the validator's) to return. Registering again replaces the dynamic handler; its context must outlive the run, and one on a live workflow coroutine's stack returns `error.UpdateContextOnStack`.

A workflow that completes, is canceled, or continues as new while signal or update handlers are still running cuts them short: their coroutines never resume, and an unfinished update gets no result. The SDK then logs one warning naming them, with the update names and IDs and the signal names. Wait for them with `try ctx.await(ctx, workflow.Context.allHandlersFinished)` before returning, or register a handler whose work may be cut short with `.unfinished_policy = .abandon` to leave it out of the warning:
- `ctx.setSignalHandlerWithOptions`, `setSignalHandlerByNameWithOptions`, `setDynamicSignalHandlerWithOptions`, `setUpdateHandlerWithOptions`, and `setDynamicUpdateHandlerWithOptions` take a `workflow.HandlerOptions` last; the update ones take the validator, or `null`, before it.
- A struct workflow declares it at the end of an entry: `.{ Ping, .{ .unfinished_policy = .abandon } }` for a signal, `.{ Close, .checkClose, .{ .unfinished_policy = .abandon } }` for an update.
- A workflow that fails logs no such warning, and handlers that have already returned aren't named.

A signal channel lets workflow code receive a signal where it needs it instead of in a handler. `ctx.signalChannel(Signal)` (or `ctx.signalChannelByName(name, Args)`) returns a `workflow.SignalChannel` that takes the place of the signal's handler:

<!-- example: workflow-signal-channel -->
```zig
const Arrival = union(enum) { guest: error{Canceled}![]const u8, quiet: std.Io.Cancelable!void };
fn greetArrivals(ctx: *workflow.Context) ![]const u8 {
    const io = ctx.io();
    const guests = try ctx.signalChannel(AddGuest); // takes the place of a handler
    var names: std.ArrayList([]const u8) = .empty;
    while (true) { // until a minute passes with no guest
        var buffer: [2]Arrival = undefined;
        var select: std.Io.Select(Arrival) = .init(io, &buffer);
        select.async(.guest, workflow.SignalChannel(AddGuest.Args).receive, .{guests});
        select.async(.quiet, std.Io.sleep, .{ io, .fromSeconds(60), .awake });
        const first = try select.await();
        select.cancelDiscard(); // one receive, awaited at once: no guest is dropped
        switch (first) {
            .guest => |name| try names.append(ctx.allocator(), try name),
            .quiet => break,
        }
    }
    ctx.removeSignalHandler(AddGuest); // later guests are buffered, unread
    const unread = try ctx.unhandledSignalNames(); // logged, and dropped, when the run ends
    if (unread.len > 0) ctx.logger().warn("signals left unread", .{ .first = unread[0] });
    return std.mem.join(ctx.allocator(), ", ", names.items);
}
pub const GreetArrivals = workflow.Def("greet_arrivals", greetArrivals);
```

Notes:
- `receive` blocks until a signal arrives and returns `error.Canceled` if its coroutine is canceled, so it works as a `std.Io.Select` case; a signal that arrives in the same workflow task as a raced timer wins the race. A receive that returned has taken its signal, and `cancelDiscard` drops every finished case but the one `await` returned: with receives on several channels, or a Select awaited only after its cases had time to finish, cancel with `select.cancel()` until it returns null and handle each result instead. `tryReceive` returns null instead of blocking, and `len` counts unread signals.
- A signal with one argument is received as that value, one with several as its argument tuple. Signals buffered before the channel was opened are in it, in arrival order, when `ctx.signalChannel` returns, so `len` and `tryReceive` see them. The exception is a struct workflow's `init`: there the channel is empty (`len` is 0) when the call returns, and the signals delivered with the start reach it after `init` returns, after the declared handlers' held runs, in registration order.
- `ctx.removeSignalHandler(Signal)`, `removeSignalHandlerByName`, and `removeDynamicSignalHandler` unregister a handler or channel: later signals go to the dynamic handler or are buffered, handler coroutines already running finish, and a channel keeps what it took.
- `ctx.unhandledSignalNames()` lists the names of the signals nothing has taken, buffered or unread in a channel, in first-arrival order; a workflow that finishes with any logs a warning counting them.

#### Child workflows
`workflow.Context.executeChildWorkflow` starts a child and returns a `workflow.ChildWorkflowFuture` for its start and result.

<!-- example: workflow-child -->
```zig
fn greetFamily(ctx: *workflow.Context, names: []const []const u8) ![]const []const u8 {
    const a = ctx.allocator();
    const children = try a.alloc(workflow.ChildWorkflowFuture([]const u8), names.len);
    for (names, children) |name, *child| {
        const id = try a.print("{s}-{s}", .{ ctx.info().workflow_id, name });
        child.* = ctx.executeChildWorkflow(Greeting, .{
            .id = id,
            .execution_timeout = .fromSeconds(60),
            // Shares dispatch fairly among family members; the priority key is the parent's.
            .priority = .{ .fairness_key = name },
            .cancellation_type = .wait_cancellation_requested,
        }, .{name});
    }
    const greetings = try a.alloc([]const u8, names.len);
    for (children, greetings) |child, *out| out.* = try child.get();
    return greetings;
}
pub const GreetFamily = workflow.Def("greet_family", greetFamily);
```

Notes:
- `started` returns the child's execution; `error.ChildWorkflowAlreadyStarted` means its ID is taken, and `error.ChildWorkflowInvalidVersioningOverride` that the server refused the child's `versioning_override`.
- `get` returns `error.ChildWorkflowFailed` for a failed, timed-out, canceled, or terminated child, `future.failure()` saying which, `error.ChildWorkflowAlreadyStarted` when the child's ID is taken, and `error.ChildWorkflowInvalidVersioningOverride` when the server refused its versioning override. After either start refusal `future.failure()` describes it.
- `versioning_override` (experimental) runs the child with a versioning behavior other than its definition's, independent of the parent's version: `.{ .pinned = version }`, `.auto_upgrade`, or `.{ .one_time = version }` (see [Worker deployments](#worker-deployments)). Null sends none, and the child follows its definition. It needs Temporal Server 1.32.0 or later. The SDK sends the override as it is, without checking it.
- `parent_close_policy` defaults to `.terminate`; `future.signal` signals the child and `future.cancel()` cancels it.
- `priority` sets the child's priority key and fairness key and weight. Null uses the parent's priority; inside a set priority, each zero field inherits the parent's value. The child reads the result in `ctx.info().priority`.
- `versioning_intent` (`workflow.VersioningIntent`: `unspecified`, `compatible`, `default`) is the legacy build-ID versioning control, which worker deployments replace: it picks the build the child runs on, only on task queues with build-ID-based versioning rules. `unspecified` means `compatible` on the parent's own task queue and `default` elsewhere.
- `cancellation_type` says what canceling the child does, through `future.cancel()` or by canceling the coroutine waiting in its `get` (which then returns `error.Canceled`):
  - `.try_cancel` (the default) requests the child's cancellation and reports it at once.
  - `.wait_cancellation_requested` requests it and reports it once the server has recorded the request, while the child may still be cleaning up. The request goes to the child's current run, also after it continued as new. It names the workflow ID alone and is not marked child-only, because the core's command cannot carry the flag: if the child has closed and another workflow has taken its ID before the parent learned of the close, the request reaches that workflow.
  - `.wait_cancellation_completed` requests it and waits for the child to close; a child that completes or fails instead reports that.
  - `.abandon` reports it at once and sends no request, leaving the child running.
  - With any type, a child canceled before its start was sent is never started.
  - Under `.try_cancel` and `.wait_cancellation_completed` the core sends the request, to the run the child started with. After a continue-as-new, retry or cron run it lands on a closed run, the current run keeps running, and `.wait_cancellation_completed` then waits until the child's chain closes on its own, possibly forever. Use `.wait_cancellation_requested` for a child that may continue as new.
- Canceling the parent cancels only the children a canceled coroutine is waiting on in `get` or `started`. The cancellation reaches the workflow function, and from it every coroutine it waits on in `Future.await`, `Group.await` or a `Select`. A child nobody waits on that way keeps running, and its `parent_close_policy` applies when the parent closes: by default the server terminates it. Call `future.cancel()` to cancel it with the parent. Automatic child cancellation uses the default cancellation reason and does not implicitly inherit `ctx.cancelReason()`; call `future.cancelWithOptions` to send an explicit reason.
- `static_summary` (a short single line) and `static_details` (longer text) describe the child; the UI and CLI show them on its started event. Each is sent as a JSON string payload through the worker's payload codecs, and empty sends none. They don't take part in replay.

#### External workflows
- `ctx.signalExternalWorkflow` and `ctx.cancelExternalWorkflow` signal or cancel a workflow by ID; an empty run ID targets the latest run.
- `ctx.cancelExternalWorkflowWithOptions` also takes `workflow.CancelExternalOptions`: the server records its `reason` in the cause on the target's WorkflowExecutionCancelRequested event, after a prefix naming the requesting run.
- `get` returns `error.ExternalWorkflowNotFound` for a missing or closed target, `error.ExternalWorkflowRequestFailed` when the server refuses for another reason, `error.InvalidOptions` (logged) for an empty workflow ID or a reason that isn't UTF-8, and `error.Canceled` if the waiting coroutine is canceled.
- `SignalExternalFuture.cancel()` withdraws a signal the server hasn't recorded yet (in practice, one sent in the same workflow task), and `get` then returns `error.Canceled`; a recorded signal is delivered anyway. A cancellation request can't be withdrawn: `CancelExternalFuture.cancel()` does nothing.
- The target runs in the same namespace; a child finds its parent in `ctx.info().parent`.

##### Signal-with-start from a workflow
Experimental. `workflow.Context.signalWithStartWorkflow` starts a workflow if no run of its ID is running and signals it either way, in one server call, and returns a `workflow.SignalWithStartFuture`. The typed form takes the workflow's `Def` with its arguments and a `SignalDef` with the signal's arguments, so wrong argument types are compile errors; `signalWithStartWorkflowByName` names the workflow type and the signal at run time and takes both argument lists as tuples.

<!-- example: workflow-signal-with-start -->
```zig
/// Keeps a guest book open until `capacity` guests have signed it.
fn guestBook(ctx: *workflow.Context, capacity: u32) ![]const u8 {
    const guests = try ctx.signalChannel(AddGuest);
    var names: std.ArrayList([]const u8) = .empty;
    while (names.items.len < capacity) try names.append(ctx.allocator(), try guests.receive());
    return std.mem.join(ctx.allocator(), ", ", names.items);
}
pub const GuestBook = workflow.Def("guest_book", guestBook);

/// Signs `guest` into the book `book_id`, opening it first if it isn't open.
fn signIn(ctx: *workflow.Context, book_id: []const u8, guest: []const u8) !workflow.SignalWithStartResult {
    const sent = ctx.signalWithStartWorkflow(GuestBook, .{
        .id = book_id,
        .execution_timeout = .fromSeconds(3600),
        .id_conflict_policy = .use_existing, // only signal a book that is already open
    }, .{2}, AddGuest, .{guest});
    return sent.get() catch |err| {
        if (sent.failure()) |f| ctx.logger().warn("sign-in refused", .{ .reason = temporal.failure.rootCause(f).message });
        return err;
    };
}
pub const SignIn = workflow.Def("sign_in", signIn);
```

Notes:
- `workflow.SignalWithStartOptions` has the start options of `client.StartWorkflowOptions` and `ChildWorkflowOptions`: `id` (required), `task_queue` (empty: this run's), the timeouts, `start_delay`, `cron_schedule`, `id_reuse_policy`, `retry_policy`, `memo` and `search_attributes`. `id_conflict_policy` says what happens when the target is running: `.unspecified` and `.use_existing` only signal it, `.terminate_existing` replaces it with a new run, and `.fail` is `error.InvalidOptions`, because the server refuses it for signal-with-start.
- `get` returns a `workflow.SignalWithStartResult`: the target's `workflow_id`, the `run_id` of the run that got the signal, and `started`, true when this call started that run and false when it only signaled a running one.
- `get`'s errors (`workflow.SignalWithStartError`): `error.WorkflowExecutionAlreadyStarted` when the ID is taken in a way `id_reuse_policy` forbids, such as a closed run under `.reject_duplicate`; `error.SignalWithStartFailed` for any other refusal or failure; `error.Canceled` when the waiting coroutine is canceled (the call is canceled and `get` waits until it is) or the run is evicted; `error.InvalidOptions` (logged, naming the option, nothing sent) for an empty ID or name, `.fail`, `id_reuse_policy = .reject_duplicate` with `id_conflict_policy = .terminate_existing`, a negative timeout or start delay, `start_delay` with `cron_schedule`, a string that isn't UTF-8 (the ID, task queue, cron schedule, workflow type, signal name, a memo field name, or a retry policy's non-retryable error type), a retry policy the server refuses (such as a `maximum_interval` below `initial_interval`, or below the server's default of 1s when `initial_interval` is unset), or a search attribute value that can't be indexed; and `error.InvalidPayload` when the server's answer doesn't decode. After the first three, `sent.failure()` holds the server's failure.
- The target is in this workflow's namespace.
- The workflow's arguments and the signal's arguments are converted with the target's converter context (namespace, `id` and workflow type). The worker's payload codecs encode them, the memo and the header fields marked for the codecs (see [Context propagation](#context-propagation)) inside the request, with that same context, so the target decodes its start as usual.
- The server must enable `history.enableSignalWithStartFromWorkflow`. On a dev server, pass `--dynamic-config-value history.enableSignalWithStartFromWorkflow=true` in `testing.DevServer.Options.extra_args`, or in `WorkflowEnvironment.Options.dev_server.extra_args`, as the example's test does. Without it, the server refuses to complete the workflow task that sends the call ("SignalWithStart operation is disabled", logged by the worker as a warning): the task is retried until the setting is on, and `get` waits meanwhile.
- The time-skipping test server doesn't support it: test with a dev server (`WorkflowEnvironment.startWithOptions`) or a real server.
- The call is a Nexus operation on the server's system endpoint, recorded in history as one, but interceptors see it on `WorkflowOutbound.signalWithStartWorkflow`, not `executeNexusOperation`. Replay checks that the call is still made, not its arguments, as for every Nexus operation.

#### Continue-as-new
Returning `workflow.Context.continueAsNew` ends the run and starts a fresh one with the same workflow ID and new arguments.

<!-- example: workflow-continue-as-new -->
```zig
fn greetInBatches(ctx: *workflow.Context, names: []const []const u8, greeted: u32) !u32 {
    const batch = names[0..@min(names.len, 2)];
    for (batch) |name| _ = try ctx.executeActivity(Greet, greet_options, .{name}).get();
    const total = greeted + @as(u32, @intCast(batch.len));
    if (batch.len < names.len) return ctx.continueAsNew(GreetInBatches, .{}, .{ names[batch.len..], total });
    return total;
}
pub const GreetInBatches = workflow.Def("greet_in_batches", greetInBatches);
```

Notes:
- Only the workflow function's return continues as new; from a handler the error fails the workflow or rejects the update.
- The result is `anyerror`: `error.ContinueAsNew` on success, `error.OutOfMemory`, `error.InvalidSearchAttribute`, or the error a workflow outbound interceptor's `continueAsNew` returned, unchanged. In that last case no continue-as-new is recorded, so returning the error fails the workflow (or the task, per `workflow_task_failure_errors`) like any other.
- `ctx.continueAsNewSuggested()` says when the server suggests it; `historyLength` and `historySizeBytes` give the size.
- `ContinueAsNewOptions` fields left null keep this run's values; a client waiting on the result follows the chain.
- `ContinueAsNewOptions.versioning_intent` (`workflow.VersioningIntent`) is the legacy build-ID versioning control, which worker deployments replace: it picks the build the new run goes to, only on task queues with build-ID-based versioning rules. `unspecified` means `compatible` when the new run stays on this run's task queue and `default` elsewhere.
- Experimental: `ContinueAsNewOptions.initial_versioning_behavior` routes the new run's first workflow task on a task queue with worker deployments. `.auto_upgrade` sends it to the current version (or, for its share, the ramping one), and `.ramping_version` to the ramping version, or the current one when nothing ramps; after that task the run follows its definition's versioning behavior. Null lets the server decide: a pinned run continues on its own version, and an auto-upgrade run moves only after the new run's first workflow task. A pinned versioning override on the run is inherited by the new run regardless.
- Experimental: `ctx.targetWorkerDeploymentVersionChanged()` is true when the current workflow task says the Worker Deployment Version this run's tasks are routed to has changed since the run's version was set, for example so a pinned run can continue as new onto the new version with `initial_versioning_behavior = .auto_upgrade`. It is updated with each workflow task, the same way on replay.
- `ContinueAsNewOptions.memo` null or empty keeps this run's memo, `upsertMemo` changes included. If `upsertMemo` removed every key, the new run gets the memo this run started with instead: an empty memo on the command tells the core to keep the start memo, and no command can ask for an empty one.

`workflow.Context.continueAsNewByName` continues as a workflow type named at run time, with the arguments as a tuple. A dynamic workflow uses it to continue under the type it runs as:

<!-- example: workflow-continue-as-new-by-name -->
```zig
fn anyCountdown(ctx: *workflow.Context, args: temporal.converter.EncodedValues) ![]const u8 {
    const left = try args.get(u32, ctx.allocator(), 0);
    // Continues under whichever type this run was started as.
    if (left > 0) return ctx.continueAsNewByName(ctx.info().workflow_type, .{}, .{left - 1});
    return ctx.allocator().print("{s} done", .{ctx.info().workflow_type});
}
pub const AnyCountdown = workflow.DynamicDef(anyCountdown);
```

Notes:
- It takes the same `ContinueAsNewOptions` and behaves as `continueAsNew` otherwise, workflow outbound interceptors included.
- The name is copied; an empty name continues as this run's own type.
- The new run's type needs a `Def` or a dynamic workflow on the worker that polls its task queue.

#### Cancellation
A cancellation request reaches the workflow function as `error.Canceled` at its next cancelable wait.

<!-- example: workflow-cancellation -->
```zig
fn greetUntilCanceled(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    ctx.io().sleep(.fromSeconds(24 * 60 * 60), .awake) catch |err| switch (err) {
        error.Canceled => {
            const reason = ctx.cancelReason() orelse "";
            _ = try ctx.executeActivity(Greet, greet_options, .{if (reason.len > 0) reason else "cleanup"}).get();
            return error.Canceled; // the workflow ends canceled
        },
    };
    return ctx.executeActivity(Greet, greet_options, .{name}).get();
}
pub const GreetUntilCanceled = workflow.Def("greet_until_canceled", greetUntilCanceled);
```

Notes:
- Delivering the cancellation consumes it, so cleanup can still run activities and timers.
- Returning `error.Canceled` ends the workflow canceled; a result or another error completes or fails it.
- `ctx.cancelReason()` returns `?[]const u8`: `null` before any workflow cancellation arrives, `""` if canceled with an empty cause, or the incoming cause string otherwise (first reason wins if another arrives later). It returns the full cause from the `WorkflowExecutionCancelRequested` event: for cancellations sent by another workflow (`cancelExternalWorkflow`, `cancelExternalWorkflowWithOptions`, or a child canceled under `.wait_cancellation_requested`), the cause includes a server prefix naming the requesting run and is non-empty even when no reason was given, and default child cancellation on `.try_cancel` or `.wait_cancellation_completed` carries the default child cancellation reason (`"the parent canceled the child workflow"`). Local coroutine cancellation (`Future.cancel`, `std.Io.Group.cancel`, `std.Io.Select.cancel`) and cache eviction do not set it. It is read-only and safe everywhere in the run — during post-cancel cleanup, inside `ctx.io().swapCancelProtection(.blocked)`, in signal and update handlers, in update validators, and in query handlers (while open and after the workflow closes canceled).
- `ctx.io().swapCancelProtection(.blocked)` protects a section; `std.Io.recancel` re-arms a consumed cancellation.
- A coroutine waiting in `Future.await` or `Group.await` passes the cancellation on to the coroutines it awaits, as `std.Io` specifies; if an awaited future finishes without consuming it, the awaiting coroutine's next cancelable wait gets it.
- Automatic child cancellation when a coroutine waiting in `ChildWorkflowFuture.get` or `started` is canceled does not implicitly inherit `ctx.cancelReason()` (it keeps the default child cancellation reason); pass an explicit reason with `ChildWorkflowFuture.cancelWithOptions` or `ctx.cancelExternalWorkflowWithOptions`.

#### Versioning and patching
`workflow.Context.patched` keeps old and new code paths until runs on the old one are gone; `getVersion` does the same with version numbers.

<!-- example: workflow-versioning -->
```zig
fn greetingV2(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const hello = if (ctx.patched("greet-with-activity"))
        try ctx.executeActivity(Greet, greet_options, .{name}).get()
    else
        try ctx.allocator().print("Hi, {s}.", .{name});
    const sign_off = switch (try ctx.getVersion("sign-off", workflow.default_version, 1)) {
        workflow.default_version => "",
        else => " Have a nice day.",
    };
    return ctx.allocator().print("{s}{s}", .{ hello, sign_off });
}
pub const GreetingV2 = workflow.Def("greeting_v2", greetingV2);
```

Notes:
- `patched` records a marker the first time; on replay it is true only if history has the marker.
- Retire a patch by replacing it with `ctx.deprecatePatch` and dropping the old path, then remove that call later.
- `getVersion` returns `workflow.default_version` for runs that passed before the change; `error.UnsupportedVersion` fails the task for retry.
- Each new patch ID is added to the `TemporalChangeVersion` search attribute until its list of patch IDs would reach 2048 bytes; after that the core skips the update, so later patch IDs don't show in visibility, while their markers, `patched` and replay work as before. `mutableSideEffect` changes add entries to the same list.

#### Side effects, memo, and search attributes
`workflow.Context.sideEffect` records a nondeterministic value once; the memo and search attributes hold values about the workflow, the latter indexed.

<!-- example: workflow-side-effects -->
```zig
const greeted_name = temporal.search_attributes.key(.keyword, "CustomKeywordField");
var tickets: std.atomic.Value(u64) = .init(0);
fn nextTicket(_: void) u64 {
    return tickets.fetchAdd(1, .monotonic) + 1;
}
fn trackedGreeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const ticket = try ctx.sideEffect(u64, {}, nextTicket); // replay reads it from history
    const hello = try ctx.executeActivity(Greet, greet_options, .{name}).get();
    try ctx.upsertMemo(.{ .last_greeting = hello });
    try ctx.upsertSearchAttributes(&.{greeted_name.set(name)});
    const language = try ctx.memoValue([]const u8, "language") orelse "en";
    return ctx.allocator().print("#{d} {s} ({s})", .{ ticket, hello, language });
}
pub const TrackedGreeting = workflow.Def("tracked_greeting", trackedGreeting);
```

Notes:
- The `sideEffect` function doesn't run on replay; it must not block or use the context, and returns a value, not an error.
- A null or empty value in `ctx.upsertMemo` removes the key; `memoValue` returns null for a missing key.
- An unregistered search attribute fails the workflow task until it exists; `error.InvalidSearchAttribute` means an unindexable value.
- Read a value of a known type with `searchAttributes().get(arena, key)`, and one of any type with `value(arena, name)`, which gives a `search_attributes.Value` tagged by the payload's `type` metadata. A payload without that metadata is `error.InvalidPayload`. `{f}` prints a `Value` for a log: strings unquoted, numbers in decimal, `true` or `false`, a datetime in RFC 3339 UTC, and a keyword list as `[a, b]` with unquoted elements.

`workflow.Context.mutableSideEffect` reads a value that is read often and changes rarely, keyed by an ID, and records it only when your comparison says it differs from the last value recorded for that ID.

<!-- example: workflow-mutable-side-effect -->
```zig
var discount_percent: std.atomic.Value(u32) = .init(10); // changed by an operator
fn readDiscount(_: void) u32 {
    return discount_percent.load(.monotonic);
}
fn sameDiscount(recorded: u32, current: u32) bool {
    return recorded == current;
}
fn quotePrices(ctx: *workflow.Context, prices: []const u32) ![]const u8 {
    var quotes: std.ArrayList(u8) = .empty;
    for (prices) |price| {
        // Recorded on the first call and whenever the setting changes; other calls add nothing.
        const discount = try ctx.mutableSideEffect(u32, "discount", {}, readDiscount, sameDiscount);
        const off = @min(discount, 100); // a bad setting must not panic the workflow
        try quotes.print(ctx.allocator(), "{d} ", .{@as(u64, price) * (100 - off) / 100});
    }
    return quotes.items;
}
pub const QuotePrices = workflow.Def("quote_prices", quotePrices);
```

Notes:
- The function and the comparison don't run on replay; every call returns the recorded value, decoded again.
- An unchanged call adds no history events and reaches no interceptor.
- Each change records two markers and an update of the `TemporalChangeVersion` search attribute, which lists a `__temporal_mse:<id>:<n>` entry per change beside the workflow's own patch IDs. Once that list would reach 2048 bytes the core stops updating the attribute, for the workflow's later patch IDs from `patched`, `deprecatePatch` and `getVersion` as well as for these entries, so many changes can keep those patch IDs out of visibility. The markers are still recorded, so `patched` and replay work as before.
- Patch IDs starting with `__temporal_mse:` belong to the SDK: don't pass one to `patched`, `deprecatePatch` or `getVersion`.
- Query handlers and update validators get `error.SideEffectFailed`.

#### Sessions
`workflow.Context.createSession` opens a session that runs activities on one worker host, `ActivityOptions.session` runs one in it, and `completeSession` ends it.

<!-- example: workflow-session -->
```zig
fn greetOnOneHost(ctx: *workflow.Context, names: []const []const u8) ![]const u8 {
    const session = try ctx.createSession(.{
        .creation_timeout = .fromSeconds(60),
        .execution_timeout = .fromSeconds(10 * 60),
    });
    defer ctx.completeSession(session) catch {};
    const in_session: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10), .session = session };
    for (names) |name| _ = try ctx.executeActivity(Greet, in_session, .{name}).get();
    return session.info().host_name;
}
pub const GreetOnOneHost = workflow.Def("greet_on_one_host", greetOnOneHost);
```

Notes:
- The host is a worker with `worker.Options.sessions` set. `createSession` returns `error.SessionCreationFailed` when no host took the session within `creation_timeout` or the host refused it; [Sessions](#sessions-1) under Workers lists the cases and the other errors.
- A session fails when its host stops, misses heartbeats, or runs past `execution_timeout`; activities scheduled in it then return `error.SessionFailed`, and running ones aren't canceled.
- `ctx.recreateSession` opens a new session on an earlier session's host, from its `info().task_queue`.

#### Dynamic workflows
`workflow.DynamicDef` defines a workflow that runs every type the worker has no `Def` for; register it with `registerDynamicWorkflow`.

<!-- example: workflow-dynamic -->
```zig
fn anyGreeting(ctx: *workflow.Context, args: temporal.converter.EncodedValues) ![]const u8 {
    // Each workflow type may choose its own versioning behavior.
    const long_lived = std.mem.startsWith(u8, ctx.info().workflow_type, "long_");
    ctx.setVersioningBehavior(if (long_lived) .pinned else .auto_upgrade);
    const name = try args.get([]const u8, ctx.allocator(), 0);
    const hello = try ctx.executeActivity(Greet, greet_options, .{name}).get();
    return ctx.allocator().print("{s} ({s})", .{ hello, ctx.info().workflow_type });
}
pub const AnyGreeting = workflow.DynamicDef(anyGreeting);
```

Notes:
- `workflow.DynamicDefWithOptions` takes `task_failure_errors` for it; see [Failure policy](#failure-policy).
- A worker has at most one dynamic workflow, and a registered `Def` wins for its own type.
- Clients start it by type name with `executeWorkflowByName`; it reads that name from `ctx.info().workflow_type`.
- It continues as new under its own type with `ctx.continueAsNewByName(ctx.info().workflow_type, ...)`; see [Continue-as-new](#continue-as-new).
- It registers handlers with the `Context` setters, as a function workflow does.

#### Workflow info
- `ctx.info()` returns the run's IDs, type, task queue, namespace, attempt, timeouts, parent, start time, retry policy, and priority.
- `ctx.isReplaying()` says whether the task replays history. `ctx.metrics()` records nothing during replay, and `ctx.logger()` drops its records then, and while the run is evicted from the worker's cache (its code unwinding with `error.Canceled` after the worker stops or drops the run), unless `worker.Options.log_during_replay` is set. Eviction doesn't change `ctx.isReplaying()`: it keeps the value the last activation set.
- `ctx.lastCompletionResult(T)` and `ctx.previousRunFailure()` read a cron or retried workflow's previous run.

#### Workflow-local variables
`workflow.LocalVar(T)` is a typed value scoped to one workflow run, for a library or an interceptor that keeps state per run without the workflow passing it around. Declare it once with a name and a default; any code of the run holding its `*workflow.Context` reads it with `get` and sets it with `set`: the workflow function, the coroutines it starts, its handlers, and the run's workflow interceptors.

<!-- example: workflow-local-var -->
```zig
/// How many activities the run has scheduled, kept by `ActivityCounter` for any code of the run.
pub const activities_scheduled: workflow.LocalVar(u32) = .{ .name = "readme.activities_scheduled", .default = 0 };

pub const ActivityCounter = struct {
    pub fn interceptWorkflow(_: *ActivityCounter, ctx: *workflow.Context) error{OutOfMemory}!temporal.interceptor.Workflow {
        // The first set allocates the run's value, so the sets below can't fail.
        activities_scheduled.set(ctx, 0) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.ReadOnly => unreachable, // interceptWorkflow is not read-only code
        };
        const run = try ctx.allocator().create(Run);
        run.* = .{ .ctx = ctx };
        return .{ .outbound = temporal.interceptor.WorkflowOutbound.from(Run, run) };
    }

    const Run = struct {
        ctx: *workflow.Context,

        pub fn executeActivity(r: *Run, input: temporal.interceptor.ActivityInput, next: temporal.interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(temporal.converter.Payload) {
            activities_scheduled.set(r.ctx, activities_scheduled.get(r.ctx) + 1) catch {};
            return next.executeActivity(input);
        }
    };
};

fn greetAndCount(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    _ = try ctx.executeActivity(Greet, greet_options, .{name}).get();
    const second = try ctx.executeActivity(Greet, greet_options, .{name}).get();
    return ctx.allocator().print("{s} after {d} activities", .{ second, activities_scheduled.get(ctx) });
}
pub const GreetAndCount = workflow.Def("greet_and_count", greetAndCount);
```

Notes:
- Each run has its own values. They start at the default, are freed with the run when it completes or is evicted from the worker's cache, and a run rebuilt from history gets them back by replaying the code that set them.
- A variable is its name and its type: copies of a declaration, and two declarations with the same name and type, are the same variable, so prefix names with your library's (`"mylib.depth"`). The same name with another type is another variable.
- `set` copies the value shallowly into the run's memory. Memory it points to, such as a string's bytes, is borrowed: it must outlive the run or come from `ctx.allocator()`. The first set of a variable in a run allocates it (`error.OutOfMemory`, which leaves it unset); later sets overwrite it in place.
- `get` works everywhere. `set` returns `error.ReadOnly`, leaving the value unchanged, in code that doesn't run again on replay: a query handler or an update validator, where the query then fails or the update is rejected with a `ReadOnlyViolation` failure naming `LocalVar.set`, and the function of `sideEffect` or the function or comparison of `mutableSideEffect`, where a warning naming the variable is logged.
- A declaration may be shared by every run and thread; `get` and `set` are workflow code.

#### Failure policy

An error that workflow code returns either fails the workflow, which closes the run, or fails the workflow task, which leaves the run open: the server retries the task, and the retry replays the history with whatever code the worker that takes it runs. By default `error.OutOfMemory` fails the task, `error.Canceled` cancels the workflow, and every other error fails the workflow, because a Zig workflow that returns an error means to fail. `worker.Options.workflow_task_failure_errors` lists errors that fail the task instead, for every workflow of a worker, and `workflow.DefOptions.task_failure_errors` lists them for one definition; an error either list names fails the task. `nondeterminism_fails_workflow`, on either, fails the workflow instead of the task when a run's code no longer matches its history.

<!-- example: workflow-failure-policy -->
```zig
fn carrierRate(carrier: []const u8) ?u32 {
    if (std.mem.eql(u8, carrier, "post")) return 5;
    if (std.mem.eql(u8, carrier, "courier")) return 12;
    return null;
}
fn shipOrder(ctx: *workflow.Context, carrier: []const u8) ![]const u8 {
    // A carrier missing from the table is a bug to fix and deploy, not a reason to fail the
    // order: listed, the error fails the workflow task, which is retried until fixed code runs.
    const rate = carrierRate(carrier) orelse return error.UnknownCarrier;
    return ctx.allocator().print("shipped by {s} for {d}", .{ carrier, rate });
}
pub const ShipOrder = workflow.DefWithOptions("ship_order", shipOrder, .{
    .task_failure_errors = &.{error.UnknownCarrier},
    // Fail this workflow, not just its task, if its code stops matching its history.
    .nondeterminism_fails_workflow = true,
});

// For every workflow of a worker.
const strict_worker: temporal.worker.Options = .{
    .workflow_task_failure_errors = &.{error.InvariantBroken},
    .nondeterminism_fails_workflow = true,
};
```

Notes:
- The lists apply to errors the workflow function, a signal handler, or an update handler returns, in function, struct, and dynamic workflows (`workflow.DynamicDefWithOptions`). They are slices of `anyerror`, compared by error value.
- The task failure is an application failure whose type is the error's name and whose message names the error and the function or handler that returned it. The run is evicted and the workflow stays running; a worker whose code no longer returns the error completes the retried task, and history keeps one failed task.
- An update handler's listed error doesn't reject or fail the update: the retried task runs the handler again and answers it. An update delivered in the failed task was never accepted, so the server delivers it again and its validator runs again. An update handler's unlisted errors, `error.OutOfMemory` included, and errors from update validators reject the update as before.
- Listing `error.Canceled` doesn't stop a cancellation: the workflow function or a signal handler that returns it cancels the workflow, listed or not. An update handler that returns a listed `error.Canceled` fails the task, where unlisted it rejects the update. Listing `error.ContinueAsNew` doesn't stop a continue-as-new the workflow function requested with `ctx.continueAsNew`; only returning it otherwise (without the request, or from a signal handler) then fails the task instead of the workflow.
- Without `nondeterminism_fails_workflow`, a nondeterministic run fails its task and waits for code that matches. With it, the run fails with the nondeterminism failure. The definition's option needs a workflow type name, so a dynamic workflow takes only the worker's (`DynamicDefWithOptions` rejects it at compile time).
- What happens to a failed workflow task: it is reported to the server only on its first attempt, which records it in history and retries it at once. A retry that fails again is not reported; the server retries it once the workflow task timeout (`StartWorkflowOptions.task_timeout`, 10 s by default) passes, so code that keeps failing retries about once per task timeout until it is fixed or the run is terminated. What is logged depends on why the task failed. For a listed error, sdk-core logs the warning "Failing workflow task" with the run ID and the failure through the client's logger when it reports the task's first attempt; a later attempt gets only a debug line from sdk-core, which the default `client.Options.core_log_level` (`.warn`) hides, so at the default levels a task that keeps failing on a listed error shows that one warning. Besides that, the worker logs the eviction that follows each such failed attempt at debug level through its logger (`worker.Options.logger`), with the run ID and the failure message; the default sink, `std.log`, shows it in Debug builds. A nondeterministic run, [deadlock detection](#deadlock-detection) and the [workflow memory limit](#workflow-memory-limit), under Workers, log at error level on every attempt; the last two fail tasks the same way as a listed error.
- `@panic` in workflow code, and in Debug and ReleaseSafe builds safety-checked illegal behavior such as integer overflow or an out-of-bounds index, ends the worker process: Zig has no way to recover from a panic. The workflow task that was running gets no completion, so the server retries it once its workflow task timeout passes, on whichever worker polls the task queue then (the restarted one, or another). Every run cached on the process is replayed from history by its next task. Code that panics on every attempt ends every worker that takes its task, so return an error instead, and list it if it should fail the task.
- `testing.WorkflowReplayer.Options.workflow_task_failure_errors` replays with the worker's list. Replay doesn't re-run a task that failed: a history in which a listed error failed a task replays with code that no longer returns it, and code that still does fails replay with `error.ReplayFailed`.

#### Stack trace query

Temporal's UI and CLI send a running workflow the `__stack_trace` query to show where it waits. A worker answers it for every workflow it runs, function, struct, and dynamic, with no handler to register. The answer is text: a line naming the workflow and how many coroutines it has, then one entry per live coroutine of the run, in the order they started: the workflow function, each running signal and update handler, and each coroutine the workflow started with `io.async`, `io.concurrent`, or a `std.Io.Group`. Each entry says what the coroutine waits on (an activity, a timer, a child workflow, a condition, a signal channel, a `std.Io` primitive, ...) and where, as the call sites in workflow code, innermost first. `workflow.StackTraceQuery` sends it from a client:

<!-- example: workflow-stack-trace -->
```zig
fn reminder(ctx: *workflow.Context, minutes: i64) ![]const u8 {
    try ctx.io().sleep(.fromSeconds(minutes * 60), .awake);
    return "reminded";
}
pub const Reminder = workflow.Def("reminder", reminder);

// From any client: the worker answers for every workflow, with no handler to register.
fn whereIsIt(client: *temporal.client.Client, arena: std.mem.Allocator, workflow_id: []const u8) ![]const u8 {
    return client.queryWorkflow(workflow.StackTraceQuery, arena, workflow_id, "", .{});
}
```

A workflow waiting on an activity, with a coroutine it started on a timer and an update handler waiting on a condition, answers like this in a Debug build:

```text
workflow "order": 3 coroutines

coroutine 1 "workflow", the workflow function, waits on activity "charge"
  at /src/order.zig:41:83 in run

coroutine 2 "async", started with io.async or io.concurrent, waits on a timer (1m)
  at /src/order.zig:27:18 in remind

coroutine 3 "update", update handler "approve" (update ID 7f3e), waits on a condition (Context.await)
  at /src/order.zig:19:24 in approve
```

Notes:
- A call site is a frame in workflow code: frames in the SDK's own source files and in the standard library are left out. Locations come from the executable's debug info. Where there is none (a stripped build, or a target the worker can't unwind a stack on), or where optimization inlined every workflow frame into SDK or standard library code, the entry says `at an unknown location: ...` instead; what the coroutine waits on is always given. In ReleaseSafe and ReleaseFast builds on Linux, debug info records inlined calls and the entry lists them; on macOS it doesn't, so an inlined workflow call site is left out and the entry starts at the nearest caller that wasn't inlined, or says `unknown location` when none is left.
- The answer never waits for the process's first read of the executable's debug info, which the worker starts on a thread of its own as it starts and which takes seconds in a large Debug build, more under load: the query is answered inside a workflow task, and that wait could outlast the workflow task timeout. Until a read has ended, each entry still says what the coroutine waits on, with the line `call sites not shown yet: the worker is still reading the executable's debug info; ask again once it has` in place of its call sites; a query that finds no read running starts one. To have call sites from the first query, call `failure.addressesText(arena, &.{@returnAddress()})` once before running the worker, as for failures' stack traces.
- Answering is read-only: it emits no command and changes no workflow state, so it works at any point of a run, and a run restored from history (after eviction, or on another worker) answers as the run that first got there did.
- Once the workflow has closed by returning (completed, failed, canceled, or continued as new), the answer is one line saying how: `workflow "order" has completed and closed: no coroutine is waiting`. A workflow closed from outside its code (terminated, or timed out) answers with the coroutines that were waiting when it closed.
- An activity's type is named when the wait began in the workflow task that scheduled it, and cut to 64 bytes; a future awaited in a later task names the activity by its sequence number instead (`waits on activity (seq 2)`), since the type name the workflow passed is only borrowed for the task that scheduled it. An entry lists at most 16 call sites, innermost first, and says so when it leaves deeper ones out.
- The answer's text is limited to 256 KiB, so a run with thousands of coroutines still gets an answer under the server's message size limit. The first line still counts every coroutine; entries that don't fit are left out, from the last started, and the answer's last line says how many: `1200 more coroutines not shown: the answer is limited to 262144 bytes`.
- A handler the workflow registers for `__stack_trace` with `ctx.setQueryHandler` (or in a struct workflow's `queries`) answers instead of the worker. A dynamic query handler never gets `__stack_trace`.
- When no query comes, the cost is a few stores at each wait, recording what it waits on, plus copying up to 64 bytes of an activity's type name to the waiting coroutine's stack; nothing is allocated, so a long run grows no more than it would without the query. Stacks are unwound and looked up in debug info only to answer, on the worker's thread.
- Paths are those of the build machine, as in failure stack traces.
- The answer is always valid UTF-8, so clients receive it as a JSON string. Names in it (workflow and activity types, coroutine names, update IDs, paths) are written as they are when they are valid UTF-8, with bytes that aren't replaced by U+FFFD and control characters, `"` and `\` escaped as in Zig string literals (`\n`, `\"`), so a name can't add lines or entries of its own. A cut activity type is cut between characters.

#### Stack trace and metadata queries
Temporal's UI sends two more queries of its own, which a worker answers for every workflow with no handler to register, as it does `__stack_trace`:

- `__enhanced_stack_trace` (`workflow.EnhancedStackTraceQuery`) gives where each coroutine waits as data, with the source around each place: `workflow.EnhancedStackTrace`, sent as JSON. `sdk` names the SDK (`temporal-zig`) and its version. `stacks` has one entry per live coroutine, in the order and set of `__stack_trace`'s entries, each a list of `locations` (`file_path`, `line`, `column`, `function_name`, and `internal_code`, always false), innermost first. `sources` maps each file those locations are in to excerpts of it, each a `line_offset` (the number of lines before it) and its `content`.
- `__temporal_workflow_metadata` (`workflow.WorkflowMetadataQuery`) gives the workflow's type and its handlers: a `temporal.proto.temporal.api.sdk.v1.WorkflowMetadata` whose `definition` lists every query, signal and update the run has registered, each with its description, sorted by name. The queries include the three the worker answers itself. Its `current_details` is the run's current details (see below).

The current details are free text, Markdown included, that the UI and CLI show for a running workflow, such as its progress. Workflow code sets them with `ctx.setCurrentDetails(text)`, each call replacing the value before (empty clears it), and reads them back with `ctx.currentDetails()`, empty until the first set. They are run state, not a command: setting them writes nothing to history and doesn't affect replay, and a run rebuilt from history has them again because its code runs again. Set them from the workflow function, a signal or update handler, or a coroutine they start; a query handler or an update validator may read them but not set them (the query fails, or the update is rejected, naming `setCurrentDetails`). The value is copied; the slice `currentDetails` returns is valid until the next set or until the run leaves the worker's cache.

A handler's description is an option of its registration: `.description` in `QueryHandlerOptions` (`ctx.setQueryHandlerWithOptions`) and in `HandlerOptions` (`setSignalHandlerWithOptions`, `setUpdateHandlerWithOptions`, and the by-name variants), or in a struct workflow's entry:

<!-- example: workflow-metadata-queries -->
```zig
pub const TicketStatus = workflow.QueryDef("ticket_status", fn () []const u8);
pub const Escalate = workflow.SignalDef("escalate", fn () void);
pub const Assign = workflow.UpdateDef("assign", fn (agent: []const u8) []const u8);
pub const Ticket = struct {
    status: []const u8 = "open",
    // The descriptions are shown with each handler in the answer to __temporal_workflow_metadata.
    pub const queries = .{ .ticketStatus = .{ TicketStatus, .{ .description = "open, escalated or assigned" } } };
    pub const signals = .{ .escalate = .{ Escalate, .{ .description = "Hands the ticket to the next tier" } } };
    pub const updates = .{ .assign = .{ Assign, .{ .description = "Assigns an agent; returns the status before" } } };
    pub fn run(t: *Ticket, ctx: *workflow.Context) ![]const u8 {
        try ctx.await(t, isAssigned);
        return t.status;
    }
    pub fn ticketStatus(t: *Ticket) []const u8 {
        return t.status;
    }
    pub fn escalate(t: *Ticket) void {
        t.status = "escalated";
    }
    pub fn assign(t: *Ticket, _: []const u8) []const u8 {
        defer t.status = "assigned";
        return t.status;
    }
    fn isAssigned(t: *Ticket) bool {
        return std.mem.eql(u8, t.status, "assigned");
    }
};
pub const TicketWorkflow = workflow.Def("ticket", Ticket);

// From any client: the worker answers both queries for every workflow, with no handler to register.
fn ticketQueries(client: *temporal.client.Client, arena: std.mem.Allocator, workflow_id: []const u8) ![]const temporal.proto.temporal.api.sdk.v1.WorkflowInteractionDefinition {
    const metadata = try client.queryWorkflow(workflow.WorkflowMetadataQuery, arena, workflow_id, "", .{});
    return metadata.definition.?.query_definitions.items;
}
fn ticketStacks(client: *temporal.client.Client, arena: std.mem.Allocator, workflow_id: []const u8) !workflow.EnhancedStackTrace {
    return client.queryWorkflow(workflow.EnhancedStackTraceQuery, arena, workflow_id, "", .{});
}
```

Notes:
- The two names are reserved: `setQueryHandler`, `setQueryHandlerWithOptions`, or a struct workflow's `queries` entry for `__enhanced_stack_trace` or `__temporal_workflow_metadata` is a compile error saying the worker answers that query itself. `__stack_trace` stays the workflow's to answer, and a handler it registers for it is listed with its own description. A dynamic query handler gets none of the three.
- A stack lists at most 16 call sites. Which frames are listed, and when a build gives none, follows `__stack_trace` (see [Stack trace query](#stack-trace-query)): a coroutine whose call sites can't be read has an entry with no locations, and so does every coroutine while the worker is still reading the executable's debug info for the first time. A closed workflow has no stacks.
- Sources are read from the files at the paths the worker's debug info names, so a worker running where it was built sends them, and one deployed elsewhere usually sends none: a file that is missing, unreadable, or larger than 4 MiB is left out. Each excerpt holds the 5 lines before and after a location, with windows that overlap or touch merged, in file order. Once an answer's excerpts total 256 KiB, later ones are left out.
- Paths, function names and source text are valid UTF-8 in both answers, with each byte that isn't replaced by U+FFFD; the JSON encoder escapes the rest. Handler names and descriptions in the metadata are treated the same way.
- Signal channels are listed with the signals, with an empty description. Dynamic handlers aren't listed. `current_details` is the value last set with `ctx.setCurrentDetails`, with each byte that isn't valid UTF-8 replaced by U+FFFD; `ctx.currentDetails()` returns it as set.
- A description is copied into the run's memory when the handler is registered. Both answers are read-only and allocate only in the query's memory, which is freed once the answer is sent, so a run restored from history answers as the run that first got there did.

#### Event groups
Experimental: may change or be removed without notice. Event groups tie workflow commands and the history events they produce to a named group (`workflow.EventGroup`), shown by the UI and CLI.

Call `ctx.enterEventGroup` (or `ctx.enterEventGroups` for several at once) to attach groups to operations and state changes initiated by the calling coroutine (and any child coroutines it starts while the scope is active) until `exit` is called on the returned `workflow.EventGroupScope`:

<!-- example: workflow-event-groups -->
```zig
fn greetInGroup(ctx: *workflow.Context, order_id: []const u8, name: []const u8) ![]const u8 {
    var order_group = try ctx.enterEventGroup(.{ .id = order_id, .label = "Order fulfillment" });
    defer order_group.exit();

    // Nested scopes compose; child coroutines inherit the scopes active when they start.
    var sub_groups = try ctx.enterEventGroups(&.{
        .{ .id = "notify", .label = "Customer notification" },
    });
    defer sub_groups.exit();

    // Conditional scopes can default-initialize an inert EventGroupScope.
    var extra: workflow.EventGroupScope = .{};
    defer extra.exit();
    if (name.len > 0) extra = try ctx.enterEventGroup(.{ .id = "vip" });

    // Per-command options attach groups directly to one command, overriding active scopes
    // with the same id in place.
    try ctx.upsertMemoWithOptions(.{ .customer = name }, .{
        .event_groups = &.{.{ .id = "audit", .label = "Customer audit" }},
    });
    _ = try ctx.patchedWithOptions("greet-in-group-v2", .{
        .event_groups = &.{.{ .id = "rollout", .label = "V2 rollout" }},
    });

    var greeting_task = ctx.io().async(greetInChild, .{ ctx, name });
    return greeting_task.await(ctx.io());
}
fn greetInChild(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    var opts = greet_options;
    opts.event_groups = &.{.{ .id = "notify", .label = "Greeting activity" }};
    return ctx.executeActivity(Greet, opts, .{name}).get();
}
pub const GreetInGroup = workflow.Def("greet_in_group", greetInGroup);
```

Notes:
- `EventGroup.id` identifies the group within the run and is recorded verbatim in history without payload conversion or codec encoding (don't put secrets in `id`). It must be non-empty and valid UTF-8. `EventGroup.label` is optional human-readable UTF-8 text: when non-empty, it is encoded as a `json/plain` string payload (passed through payload codecs and external storage under the workflow run's converter context); empty sends no label payload. Invalid options return `error.InvalidOptions` (logged) without changing active scopes or mutating command/workflow state.
- Per-command `event_groups` fields are available on `ActivityOptions`, `LocalActivityOptions`, `ChildWorkflowOptions`, `NexusOperationOptions`, `SignalWithStartOptions`, `ContinueAsNewOptions`, `SleepOptions`, and `CancelExternalOptions`. Commands without an options struct have `*WithOptions` helpers: `ctx.signalExternalWorkflowWithOptions` / `ctx.signalExternalWorkflowByNameWithOptions` (`SignalExternalOptions`), `ChildWorkflowFuture.signalWithOptions` / `ChildWorkflowFuture.signalByNameWithOptions`, `ChildWorkflowFuture.cancelWithOptions` (`CancelChildOptions`), `ctx.upsertMemoWithOptions` (`UpsertMemoOptions`), `ctx.upsertSearchAttributesWithOptions` (`UpsertSearchAttributesOptions`), and `ctx.patchedWithOptions` / `ctx.deprecatePatchWithOptions` (`PatchedOptions`). Direct entries merge onto the calling coroutine's active scopes (direct entries override active entries with the same `id` in place; duplicate direct IDs keep the last entry at the first entry's position). Because `ctx.sleep` returns `std.Io.Cancelable!void`, invalid entries in `SleepOptions.event_groups` are logged and skipped while valid entries are kept.
- Operations and state changes initiated while a scope is active carry the coroutine's active event groups: activities, local activities, timers, child workflows, Nexus operations, external and child signals, `cancelExternalWorkflow` (and `cancelExternalWorkflowWithOptions`), search-attribute and memo updates, patch/version/side-effect markers, and `continueAsNew` / `continueAsNewByName` (which capture active groups at the call before `defer` blocks unwind). Canceling an already-started operation of the run (timer, activity, local activity, child workflow including `.wait_cancellation_requested`, Nexus operation, or pending external signal) and local-activity backoff timers and retries preserve the groups active when that operation was started rather than any scope active when it is canceled or retried. `ChildWorkflowFuture.cancelWithOptions` inherits the child's start event groups when `CancelChildOptions.event_groups` is empty, and merges non-empty `CancelChildOptions.event_groups` onto the child's start event groups (never the canceling coroutine's ambient scopes) for both `CancelChildWorkflowExecution` and `.wait_cancellation_requested` cancellation requests. Workflow completion, failure, and workflow cancellation, query responses, and update responses carry no event-group markers.
- `interceptor.WorkflowOutbound` interceptors see and may replace per-command `event_groups` through `input.options.event_groups` (on `ActivityInput`, `LocalActivityInput`, `ChildWorkflowInput`, `NexusOperationInput`, `SignalWithStartInput`, and `ContinueAsNewInput`) and `input.event_groups` (on `SignalExternalInput`, `CancelExternalInput`, and `PatchInput`), and may also wrap `next.*` in `ctx.enterEventGroup`. Invalid groups injected into `PatchInput.event_groups` by an interceptor are logged and skipped.
- Nested scopes compose in first-seen order; re-entering an existing `id` replaces its entry in place until the inner scope exits. Calling `exit` on a default-initialized `EventGroupScope{}` does nothing, double `exit` is safe, and nested scopes on the same coroutine may be exited out of LIFO order. Calling `exit` from another coroutine logs a warning and leaves both coroutines' scopes unchanged.
- Child coroutines started with `ctx.io().async`, `ctx.io().concurrent`, `std.Io.Group.async`, and `std.Io.Select.async` inherit a snapshot of the parent coroutine's active event groups at spawn time; later scope changes in the parent or child do not affect each other.
- Signal and update handlers start isolated from the main workflow coroutine's explicit scopes and automatically carry an implicit inbound marker for their triggering signal event or update ID (composed with any explicit scopes entered inside the handler and inherited by coroutines it starts). Signals received through a `SignalChannel` run on the receiving coroutine and carry that coroutine's scopes instead.
- Calling `enterEventGroup` or `enterEventGroups` in a query handler, update validator, `sideEffect` / `mutableSideEffect` callback, or outside a workflow coroutine returns `error.ReadOnly` without changing active scopes. Calling `exit` on an active `EventGroupScope` in a query handler or update validator leaves the scope active and fails the query or rejects the update (`ReadOnlyViolation`), calling `exit` on an active scope inside a `sideEffect` or `mutableSideEffect` callback logs a warning and leaves the scope active, and calling `exit` on a default-initialized or already-exited scope does nothing.

### Activities

#### Definition

An activity is a function `fn (ctx: *activity.Context, args...) !Result` that a worker runs on its real `std.Io`, where it may do any I/O; `temporal.activity.Def` names it for workflows and workers. Activities that share state are methods taking the state first and the context second, and `activity.defs` gives one `Def` per method.

<!-- example: activity-definition -->
```zig
const activity = temporal.activity;

fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hello, {s}!", .{name});
}
pub const Greet = activity.Def("greet", greet);

pub const Greeter = struct {
    punctuation: []const u8,
    pub fn greetLoudly(g: *Greeter, ctx: *activity.Context, name: []const u8) ![]const u8 {
        return ctx.allocator().print("HELLO, {s}{s}", .{ name, g.punctuation });
    }
};
pub const greeter = activity.defs(Greeter, .{ .prefix = "Greeter." }); // "Greeter.greetLoudly"

fn registerGreetings(w: *temporal.worker.Worker, shared: *Greeter) !void {
    try w.registerActivity(Greet);
    try w.registerActivities(shared, greeter);
}
```

Notes:
- Arguments and result go through the payload converter; allocate the result from `ctx.allocator()`, which lives until the result has been reported.
- Workflows call method activities as fields of the `defs` value (`greeter.greetLoudly`). `registerActivities` and `registerActivityWith` take an instance that must outlive the worker and be safe to use from several activities at once.
- No pub declaration of the struct may depend on its own `defs(...)`: declare the result outside the struct, or it fails to compile with a dependency loop.
- Registering a name twice returns `error.AlreadyRegistered`; names starting with `__temporal_` return `error.ReservedActivityName`.
- `registerActivityAs(Activity, impl)` registers `impl`, which takes `Activity`'s parameters, under `Activity`'s name: a test double on a worker of its own, such as a second worker on another task queue in a test. Registering `Activity` itself as well, in either order, returns `error.AlreadyRegistered`.

#### Context

`activity.Context` is the activity's view of its attempt. The activity uses it from its own task; `cancelReason`, `isWorkerStopping` and `waitForWorkerStop` are also safe from other threads.

<!-- example: activity-info -->
```zig
/// How much of the attempt's time is left, from the timeouts the workflow set.
fn timeLeft(ctx: *activity.Context) !std.Io.Duration {
    const info = ctx.info();
    ctx.logger().info("attempt", .{ .attempt = info.attempt, .max = if (info.retry_policy) |p| p.maximum_attempts else 0 });
    const deadline = info.deadline() orelse return error.NoTimeout; // none in this attempt's info
    return std.Io.Timestamp.now(ctx.io(), .real).durationTo(deadline);
}
pub const TimeLeft = activity.Def("time_left", timeLeft);
```

Notes:
- `allocator()`: memory that lives until the result has been reported. `io()`: the worker's `std.Io`.
- `info()`: IDs, types, task queue, `attempt`, `is_local`, `task_token`, `session_id`, and scheduled and started times; freed with the result.
- `info()` also has the timeouts the activity was scheduled with (`schedule_to_close_timeout`, `start_to_close_timeout`, `heartbeat_timeout`, each null when unset), its `retry_policy` (null when the task carries none) and `priority` (all zero when it carries none), as `workflow.RetryPolicy` and `workflow.Priority`. A local activity has no heartbeat timeout or priority.
- `info().deadline()`: when this attempt times out, the earlier of `scheduled_time` plus `schedule_to_close_timeout` and `started_time` plus `start_to_close_timeout`; null when neither is known.
- `isWorkerStopping()` and `waitForWorkerStop()`: see [Worker shutdown](#worker-shutdown).
- `logger()`: a logger carrying the activity's and its workflow's IDs and types, writing to `worker.Options.logger`.
- `cancelReason()`: `not_found`, `canceled`, `timed_out`, `worker_shutdown`, `paused`, or `reset`, or null before a cancel.
- `cancellationDetails()`: all flags the worker or server reported on cancellation (`not_found`, `cancel_requested`, `paused`, `timed_out`, `worker_shutdown`, `reset`), or null before a cancel. More than one flag may be set at once (for example `paused` and `reset`, or `cancel_requested` and `paused`).
- `client()`: the worker's client (don't `close` it); `error.NoClient` in an `ActivityEnvironment` without one.
- `headers()`, `propagated()`, `metrics()`: the header, its propagated values, and a metrics handler valid until the activity returns.

#### Heartbeating and cancellation

`activity.Context.heartbeat` reports that the activity is alive, with details a retry reads back with `heartbeatDetails`. A cancel (from the workflow, a timeout, or worker shutdown) makes the activity's next wait on `ctx.io()` return `error.Canceled`.

<!-- example: activity-heartbeat -->
```zig
fn sendGreetings(ctx: *activity.Context, names: []const []const u8) !u32 {
    var sent: u32 = if (ctx.hasHeartbeatDetails()) try ctx.heartbeatDetails(u32) else 0;
    while (sent < names.len) : (sent += 1) {
        ctx.io().checkCancel() catch |err| {
            // cancelReason() gives the primary reason; cancellationDetails() exposes all flags.
            if (ctx.cancellationDetails()) |d| {
                ctx.logger().info("activity interrupted", .{ .paused = d.paused, .reset = d.reset, .canceled = d.cancel_requested });
            }
            return err;
        };
        ctx.logger().info("Hello!", .{ .name = names[sent] });
        ctx.heartbeat(sent + 1);
    }
    return sent;
}
pub const SendGreetings = activity.Def("send_greetings", sendGreetings);
```

Notes:
- A cancel, pause, or reset from the server arrives in the answer to a heartbeat, so a running activity that should notice it must heartbeat. Heartbeats are throttled to 80% of the heartbeat timeout, at most the worker's `max_heartbeat_throttle_interval` (60 seconds), and to its `default_heartbeat_throttle_interval` (30 seconds) without a heartbeat timeout, so calling `heartbeat` often is cheap. The worker throttles before the codecs and external storage: the first heartbeat of a window is sent at once, later ones in it only keep their details, and the latest are sent when the window ends, or before the completion of an attempt that fails or is canceled, so the server records them as its last heartbeat details. An attempt that completes successfully drops details still held back.
- `ctx.cancelReason()` gives the primary reason (`canceled`, `paused`, `reset`, `timed_out`, `worker_shutdown`, or `not_found`); `ctx.cancellationDetails()` returns `activity.CancellationDetails` with every flag reported on the cancellation (`cancel_requested`, `paused`, `reset`, `timed_out`, `worker_shutdown`, `not_found`).
- `heartbeat({})` sends no details; pass a struct for several values. `heartbeatDetails(T)` decodes the first detail, and returns `error.NoHeartbeatDetails` when the previous attempt left none (a first attempt, or one that never heartbeated or heartbeated with `{}`); `encodedHeartbeatDetails()` returns every payload undecoded.
- Returning `error.Canceled` after a cancel reports the activity canceled (or a retryable `ActivityPause` / `ActivityReset` failure when paused or reset without cancellation requested, which counts against the retry policy); any other outcome is reported as usual. Without a cancel, `error.Canceled` is reported as a failure.
- A local activity (`info().is_local`) gets cancels straight from the worker, and its heartbeats are dropped.

#### Worker shutdown

When its worker begins stopping (`Worker.stop`, or `run` ending on a poll failure), an activity sees `ctx.isWorkerStopping()` turn true and `ctx.waitForWorkerStop()` return. The worker's `graceful_shutdown_period` is the time it then has to finish or save its progress; an activity still running when it has passed is canceled with reason `worker_shutdown`.

<!-- example: activity-worker-stop -->
```zig
/// Waits for new mail, standing in for real I/O with a sleep, or for the worker to stop.
fn waitForMail(ctx: *activity.Context) ![]const u8 {
    const Woken = union(enum) { stopping: error{Canceled}!void, mail: error{Canceled}!void };
    var buffer: [2]Woken = undefined;
    var select: std.Io.Select(Woken) = .init(ctx.io(), &buffer);
    defer select.cancelDiscard();
    // `concurrent`, not `async`: an `async` the Io can't give a thread runs at once, here.
    try select.concurrent(.stopping, activity.Context.waitForWorkerStop, .{ctx});
    try select.concurrent(.mail, std.Io.sleep, .{ ctx.io(), .fromSeconds(30), .awake });
    switch (try select.await()) {
        // Within the worker's graceful_shutdown_period: return, and let a retry carry on.
        .stopping => |stopped| {
            try stopped; // error.Canceled when the activity was canceled first
            return "worker stopping";
        },
        .mail => |slept| {
            try slept;
            return "mail";
        },
    }
}
pub const WaitForMail = activity.Def("wait_for_mail", waitForMail);

/// A loop can check the same signal between steps instead.
fn copyFiles(ctx: *activity.Context, count: u32) !u32 {
    var copied: u32 = if (ctx.hasHeartbeatDetails()) try ctx.heartbeatDetails(u32) else 0;
    while (copied < count and !ctx.isWorkerStopping()) : (copied += 1) {
        ctx.heartbeat(copied + 1);
    }
    return copied;
}
pub const CopyFiles = activity.Def("copy_files", copyFiles);
```

Notes:
- Run `waitForWorkerStop` as a coroutine beside the work, with `io.concurrent` or as a `std.Io.Select` case started with `select.concurrent`. Not with `async`: when the Io has no thread to spare (always on a one-CPU host, and on any host once enough activities run), `async` runs the wait at once on the activity's own task, which then blocks until the worker stops. It returns `error.Canceled` when the activity is canceled first, or when its own task is canceled.
- On Zig 0.17.1, a function started with `io.concurrent` or `io.async` that returns `failure.Application`, `std.Io.Duration`, or any other type aligned above 8 bytes (an `i96` or `u128` field, a vector) can corrupt memory under `std.Io.Threaded`: its future places such a result up to 8 bytes past the memory it allocated. Have the function write its result through a pointer to memory the caller owns, read it after `await` or `cancel`, and return `void`. `std.Io.Group` and `std.Io.Select` tasks are not affected, and neither are coroutines in workflow code.
- With the default `graceful_shutdown_period` of zero, the cancel follows the stop at once, so set a period to give activities time to react.
- Regular activities, local activities and activities in sessions all see the signal. There is no "am I in an activity" check: code that holds an `*activity.Context` is in one.

#### Asynchronous completion

An activity that finishes elsewhere (a person approves it, another system calls back) hands off `info().task_token` and returns `activity.Context.completeAsync`. It stays running on the server until a client completes it or it times out.

<!-- example: activity-async -->
```zig
pub const Approvals = struct {
    gpa: std.mem.Allocator, // thread-safe: activities run concurrently
    mutex: std.Io.Mutex = .init,
    tokens: std.ArrayList([]u8) = .empty,
    pub fn requestGreeting(a: *Approvals, ctx: *activity.Context, name: []const u8) ![]const u8 {
        ctx.logger().info("awaiting approval", .{ .name = name });
        {
            const token = try a.gpa.dupe(u8, ctx.info().task_token); // freed after return
            errdefer a.gpa.free(token);
            try a.mutex.lock(ctx.io());
            defer a.mutex.unlock(ctx.io());
            try a.tokens.append(a.gpa, token);
        }
        return ctx.completeAsync(); // an error: errdefers in scope here would run
    }
};
pub const RequestGreeting = activity.Def("request_greeting", Approvals.requestGreeting);

fn approve(client: *temporal.client.Client, token: []const u8) !void {
    try client.completeActivity(token, "Hello, Ana!");
}
```

Notes:
- `completeAsync` returns `error.CompleteAsync`, so `errdefer`s still in scope run; do the hand-off in an inner block.
- Finish with `Client.completeActivity`, `failActivity`, or `reportActivityCancellation` (by token, or `*ById`), and heartbeat with `recordActivityHeartbeat`, whose `ActivityHeartbeatResult` sets `cancel_requested` once cancellation is requested, and `paused` or `reset` once the activity was paused or reset: neither ends the attempt, and the server still accepts its result, so to give it up, fail it (`failActivity` with a retryable failure, which counts against the retry policy as the worker's `ActivityPause` failure does) rather than abandoning it, which leaves it open until its start-to-close timeout. All return `error.NotFound` once the activity is no longer waiting.
- Experimental: `failActivityWithOptions` and `failActivityByIdWithOptions` take `ActivityCompletionOptions.last_heartbeat_details`, already-converted payloads (`(try converter.toPayloads(arena, .{progress})).items`) that the next attempt reads with `ctx.heartbeatDetails` in place of the last recorded heartbeat's.
- The `*ById` calls take the workflow type and activity type in `client.ActivityId` (`workflow_type`, `activity_type`), for the converter context only. A context-sensitive codec or converter needs them: copy them from `ctx.info()` with the IDs. Left empty, the context's types are empty and won't match the worker's.
- Experimental: an activity a Nexus handler started has `info().nexus_context` set (see [Payload codecs](#payload-codecs)). Hand a copy of it with the token, and pass it to `completeActivityWithOptions`, `failActivityWithOptions`, `reportActivityCancellationWithOptions` or `recordActivityHeartbeatWithOptions` as `ActivityCompletionOptions.nexus_context`, or as `ActivityId.nexus_context` to the `*ById` calls, so those payloads are converted with the caller's context as the worker would.
- A local activity that returns `completeAsync` fails with the non-retryable type `LocalActivityCompleteAsync`.

#### Failures

An activity that returns an error fails its attempt, and the retry policy decides whether another runs. `activity.Context.fail` describes the failure: message, type, details, retryability, category, and the delay before the next attempt.

<!-- example: activity-failures -->
```zig
fn greetMember(ctx: *activity.Context, name: []const u8) ![]const u8 {
    if (name.len == 0) return ctx.fail(.{
        .message = "greet_member: the name is empty",
        .type = "InvalidName",
        .non_retryable = true,
    });
    if (!directoryReady(ctx.io())) return ctx.fail(.{
        .message = "greet_member: the member directory is still loading",
        .category = .benign, // expected: logged at debug level, not counted as an error
        .next_retry_delay = .fromSeconds(30), // instead of the retry policy's backoff
    });
    return ctx.allocator().print("Hello, {s}!", .{name});
}
pub const GreetMember = activity.Def("greet_member", greetMember);
```

Notes:
- Return the error `fail` gives back (`error.ApplicationFailure`); the described failure is reported in its place.
- Any other error is reported as a retryable failure whose type and message are the error's name.
- `non_retryable = true` stops retries whatever the policy says, and `type` is what a policy's non-retryable types match; `next_retry_delay` is ignored when the failure isn't retried.

#### Dynamic activities

A dynamic activity, `fn (*Context, converter.EncodedValues) !Result` wrapped in `activity.DynamicDef`, runs every activity type the worker has no `Def` for, such as types a workflow calls with `executeActivityByName`. Register it with `Worker.registerDynamicActivity`; it reads its type from `ctx.info().activity_type`.

Notes:
- A registered `Def` always wins; a second dynamic activity returns `error.AlreadyRegistered`.
- Decode arguments with `args.get(T, allocator, index)` or `args.decode(Tuple, allocator)`. Past the last argument, `get` returns null for an optional `T` and `error.WrongArgumentCount` for any other type, and `decode` does the same for each missing field. A payload that doesn't decode as its type returns `fromPayload`'s errors: `error.InvalidPayload` or `error.UnknownEncoding` (see [Payloads](#payloads)).
- A method form is registered with `registerDynamicActivityWith`; `activity.defs` skips methods of that shape.
- `testing.ActivityEnvironment.executeDynamicActivity` runs one in a test as the type it names (see [Activity environment](#activity-environment)).

### Workers

#### Running and stopping

A `worker.Worker` polls one task queue and runs the workflows, activities, and [Nexus services](#serving-operations) registered on it. `Worker.run` polls until `Worker.stop` is called; a program's `main` usually calls `Worker.runUntilSignal`, which stops on SIGINT or SIGTERM.

<!-- example: worker-run -->
```zig
var w = try Worker.init(gpa, io, &client, "greetings", .{});
defer w.deinit();
try w.registerWorkflow(Greeting);
try w.registerActivity(Greet);

// Await the run after stopping it so in-flight work finishes before deinit.
var running = try w.runInBackground();
defer {
    w.stop();
    running.await(io) catch |err|
        std.log.err("greetings worker failed: {t} {s}", .{ err, w.fatalMessage() orelse "" });
}
try w.waitUntilRunning();

var run = try client.executeWorkflow(Greeting, .{ .id = "greeting-ana", .task_queue = "greetings" }, .{"Ana"});
defer run.deinit();
const result = try run.get(arena); // "Hello, Ana!"
```

Notes:
- The client must outlive the worker; call `deinit` after `run` has returned.
- Use `runInBackground` to schedule the Worker and keep working on the calling task. It reserves the new run before scheduling it. Await the returned future on the Worker's `std.Io` to get the run's result. A Worker can run again after a run returns or its background task cannot be scheduled, unless `stop` was called.
- `run` returns `error.NothingRegistered`, `error.InvalidOptions`, `error.WorkerInitFailed`, or `error.ValidationFailed` before polling starts (the last three logged with the reason); `Worker.RunError` lists every error.
- When sdk-core gives up polling for tasks, the worker logs it, shuts down its core workers, and `run` (or `runUntilSignal`) returns `error.PollFailed`, or `error.OutOfMemory` when the poll itself ran out of memory. `Worker.fatalMessage` then has `polling for <workflow|activity|nexus> tasks on task queue <queue> failed: <reason>`, owned by the worker until the next `run` or `deinit`; it is null if that text couldn't be allocated.
- `stop` is safe from any thread, before or during a run. It is permanent. A later run shuts down without serving tasks.
- `waitUntilRunning` succeeds once the Worker has registered with its Client and launched every configured local poll loop. It returns `error.WorkerFailedToStart` if startup fails or stops first. Await the run's future to read the startup error, if any. Server-observed polling and Worker Deployment membership can follow later.
- `waitUntilRunning` reports the active run or the most recent one, and waits for the first if none has started. Use `runInBackground` to schedule another run on the same Worker. A task that calls `run` directly reserves its run only on entry, so an immediate wait can still see the previous result.
- Several workers can share a process and a client, one per task queue; one signal stops every worker in `runUntilSignal`. Run each on an `std.Io.Group` as below, with an `errdefer` that stops and joins the workers already started, so a failed start doesn't free a worker that is still running.
- One `client.Client` can't hold two running workers that poll the same kinds of tasks on one namespace and task queue: sdk-core refuses the second when both have the same `deployment` build ID, or neither has a `deployment`, and their task types overlap. The task types are workflows and local activities (a worker with a registered workflow polls both), activities (a registered activity, unless `poll_activity_tasks` is false), and Nexus tasks (a registered Nexus service). The refused worker's `run` returns `error.WorkerInitFailed`, with the core's message "Registration of multiple workers with overlapping worker task types ..." logged, and its `waitUntilRunning` returns `error.WorkerFailedToStart`. Session hosts share a queue too; see [Sessions](#sessions-1). To run two such workers in one process, give each its own client from `Client.connect` or `Client.init`. A view from `forNamespace` or `withRpcOptions` shares its client's connection, and so its workers, and doesn't count as another client.

<!-- example: worker-several -->
```zig
fn runGreetingAndReportWorkers(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !void {
    var greetings = try Worker.init(gpa, io, client, "greetings", .{});
    defer greetings.deinit();
    try greetings.registerWorkflow(Greeting);
    try greetings.registerActivity(Greet);

    var reports = try Worker.init(gpa, io, client, "reports", .{});
    defer reports.deinit();
    try reports.registerActivity(Greet);

    var group: std.Io.Group = .init;
    // Declared after the workers' `defer deinit`, so it runs before them: if a later start
    // fails, the workers already running are stopped and joined before they are freed.
    errdefer {
        greetings.stop();
        reports.stop();
        group.await(io) catch group.cancel(io);
    }
    try group.concurrent(io, runWorker, .{&greetings});
    try group.concurrent(io, runWorker, .{&reports});
    // One SIGINT or SIGTERM stops both.
    try group.await(io);
}

fn runWorker(w: *Worker) void {
    w.runUntilSignal() catch |err|
        std.log.err("worker for {s} failed: {t} {s}", .{ w.task_queue, err, w.fatalMessage() orelse "" });
}
```

#### Options

`worker.Options` is the struct literal passed to `Worker.init`; every field has a default, so `.{}` works.

<!-- example: worker-options -->
```zig
var w = try Worker.init(gpa, io, client, "greetings", .{
    .identity = "greetings-worker-1", // default: the client's identity
    .max_concurrent_activity_executions = 20,
    .max_concurrent_local_activity_executions = 50,
    .max_concurrent_activity_task_pollers = 4,
    .max_cached_workflows = 500,
    .sticky_schedule_to_start_timeout = .fromSeconds(5),
    .max_activities_per_second = 50, // this worker
    .max_task_queue_activities_per_second = 200, // all workers on "greetings"
    .default_heartbeat_throttle_interval = .fromSeconds(10),
    .max_heartbeat_throttle_interval = .fromSeconds(30),
    .max_eager_activity_reservations_per_workflow_task = 0, // no eager activities
    .graceful_shutdown_period = .fromSeconds(10),
    .workflow_memory_limit = 16 * 1024 * 1024,
});
```

Notes:
- `max_concurrent_workflow_task_executions` (100, must be at least 1, and at least 2 while `max_cached_workflows` isn't 0): workflow activations processed at once. Activations of different runs run in parallel, each on its own thread; one run's activations run one at a time, possibly on different threads. Payload codecs, interceptors, and log sinks are therefore called concurrently. With the cache on the worker polls its task queue and its sticky queue, and each open poll holds a slot, so a single slot would leave one queue's tasks waiting until the sticky or execution timeout; `run` returns `error.InvalidOptions` for it, logged.
- `max_concurrent_activity_executions` (100, must be at least 1): activities run at once, each on its own task. Each running attempt holds two threads of the worker's `std.Io`: one runs the activity, and one supervises it, delivering a cancel to the activity's task through the `std.Io` and reporting the result. When sizing `std.Io.Threaded`'s `concurrent_limit`, allow two threads per activity attempt and per Nexus request that may run at once, on top of the threads of the worker's own poll loops and workflow activations. An attempt the worker's `std.Io` refuses either thread fails with a retryable failure of type `NoThreadAvailable`, which the activity's retry policy retries; the activity never runs on the supervisor's or the poll loop's thread, where a cancel couldn't reach it. `max_concurrent_local_activity_executions` (100, must be at least 1): local activities run at once, a separate pool; a local activity waits for a slot up to its `schedule_to_start_timeout`. A `tuner` replaces the four `max_concurrent_*_executions` options with slot suppliers of other kinds; see [Tuning](#tuning).
- `max_concurrent_nexus_task_executions` (100, must be at least 1): Nexus requests (starts and cancels of operations) handled at once, each on its own task. Each request handled holds two threads of the worker's `std.Io`, the handler's and its supervisor's, as an activity attempt does; a request refused either thread fails as `resource_exhausted`, which the server retries. Used only with a registered Nexus service, but checked either way.
- `max_concurrent_workflow_task_pollers`, `max_concurrent_activity_task_pollers`, `max_concurrent_nexus_task_pollers` (2 each): polls in flight at once. Each must be at least 1, and the workflow pollers at least 2 while `max_cached_workflows` isn't 0; sdk-core rejects other values and `run` returns `error.WorkerInitFailed`, logged. The Nexus pollers are checked only with a registered Nexus service. The `*_task_poller_behavior` options replace them with a fixed maximum or autoscaling, and `nonsticky_to_sticky_poll_ratio` splits the workflow pollers; see [Poller behavior](#poller-behavior).
- `max_cached_workflows` (1000): runs kept in memory between tasks. Over the limit the least recently used run is evicted and replayed from its history at its next task; 0 replays every task from the start. The cache belongs to the worker: each `Worker` has its own, and there is no process-wide size. `Worker.purgeWorkflowCache()` asks a running worker to evict every run it has cached and returns how many it asked for; the evictions are asynchronous and don't wait for a run's in-flight work, and each run's next task replays it from its history, so a local activity that hadn't completed when its run was evicted runs again (local activities must be idempotent). It returns 0 when the worker isn't running, and is safe from any thread except workflow code. `workflow_stack_size` (256 KiB): each coroutine's stack; at least `worker.min_workflow_stack_size` (64 KiB), or `run` returns `error.InvalidOptions`.
- `identity`: the worker's name to the server; empty uses the client's.
- `sticky_schedule_to_start_timeout` (10 s): how long a workflow task waits on this worker's sticky queue, where the next task of a cached run goes, before the server hands it to any worker on the task queue, which replays the run. Zero (or anything under 1 ms) is accepted: a sticky task that no sticky poller takes at once then goes straight to the task queue, at the cost of a `WorkflowTaskTimedOut` event and a replay on whichever worker takes it. A task a waiting sticky poller takes at once still runs on this worker.
- `max_activities_per_second` (null, no limit): the most activities per second this worker starts; it stops polling while one more would go over, and eager activities, which would bypass it, are turned off. `max_task_queue_activities_per_second` (null): the most the server hands out from the task queue across all its workers, sent with each poll, so workers with different values override each other; a limit also turns off eager activities. Both must be positive and finite, and apply to the task queue's own activities only, not to session activities.
- `default_heartbeat_throttle_interval` (30 s) and `max_heartbeat_throttle_interval` (60 s): an activity's heartbeats reach the server at 80% of its heartbeat timeout, at most every `max_heartbeat_throttle_interval`, or every `default_heartbeat_throttle_interval` without a heartbeat timeout; heartbeats in between keep only the latest details, which are encoded by the codecs and stored externally only when sent. With a zero interval (a zero maximum, or a zero default and no heartbeat timeout) every heartbeat is sent. Session activities are throttled the same way. Neither may be negative, and the default may not be above the maximum.
- `max_eager_activity_reservations_per_workflow_task` (3): how many activities on the worker's own task queue one workflow task may ask the server to start on this worker eagerly, with free activity slots, in the answer to the task's completion; 0 turns eager activities off for the worker, as either per-second limit does. `ActivityOptions.disable_eager_execution` turns it off for one activity.
- `poll_activity_tasks` (true): false stops the worker polling its task queue for activity tasks, so its registered activities run only as local activities of its own workflows (`workflow.Context.executeLocalActivity`); activities scheduled through the task queue wait for another worker or time out. It needs a registered workflow when activities are registered, and can't be combined with `sessions`.
- `fail_oversized_payloads` (true): the worker fails a task whose completion carries payloads larger than the namespace's limit instead of sending it; false sends it anyway, for a proxy that changes payload sizes. See [Payload size limits](#payload-size-limits).
- `run` returns `error.InvalidOptions`, and logs the option and why, for a per-second limit that is zero, negative, infinite or NaN (or a `max_activities_per_second` below one per 2^61 seconds, about 4.4e-19 per second), a zero `max_concurrent_*_executions` count, a negative duration among the ones above, a default heartbeat throttle interval above the maximum, or `poll_activity_tasks = false` with `sessions` or with activities but no workflow.
- `graceful_shutdown_period` (zero) and `workflow_memory_limit` (null): see below.
- `workflow_task_failure_errors` (empty) and `nondeterminism_fails_workflow` (false): which errors and whether nondeterminism fail the workflow task or the workflow; see [Failure policy](#failure-policy).
- `logger` (null uses the client's sink) and `log_during_replay` (false): where workflow and activity logs go, and whether replay logs.
- `interceptors`: run after the client's `worker_interceptors`; borrowed, called from several threads.
- `deployment`, `build_id`, `use_build_id_versioning`, and `sessions`: see below.
- There is no option to stop polling workflow tasks: a worker polls them only when a workflow is registered, activity tasks when an activity or a workflow is, and Nexus tasks when a Nexus service is.
- There is no option for state shared by activities: register them as methods bound to a receiver with `registerActivityWith`, `registerActivitiesWith`, or `registerActivities`.

#### Shutdown

`Worker.stop` begins a graceful shutdown: polling ends, in-flight workflow tasks finish, and running activities and Nexus handlers get `graceful_shutdown_period` before they are canceled. `run` returns once all of that is done.

Notes:
- With the default period of zero, running activities and Nexus handlers are canceled at once, with `cancelReason()` `worker_shutdown`.
- `runUntilSignal` replaces the SIGINT and SIGTERM handlers while any worker runs that way, and restores them afterwards.
- A failed core shutdown is logged, and `run` returns `error.ShutdownFailed`.

#### Versioning

`worker.Options.deployment` makes the worker a version of a Worker Deployment: the deployment name plus this build's ID. The server routes workflows to the deployment's current (or ramping) version, and each workflow's `workflow.VersioningBehavior` keeps a run on its version (`pinned`) or moves it to the current one (`auto_upgrade`).

<!-- example: worker-versioning -->
```zig
/// Runs stay on the build they started on; other workflows follow the worker's default.
const PinnedGreeting = workflow.DefWithOptions("pinned_greeting", greeting, .{ .versioning_behavior = .pinned });

fn runVersionedWorker(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !void {
    var w = try Worker.init(gpa, io, client, "greetings", .{
        .deployment = .{ .deployment_name = "greetings", .build_id = "2.0", .default_versioning_behavior = .auto_upgrade },
    });
    defer w.deinit();
    try w.registerWorkflow(Greeting);
    try w.registerWorkflow(PinnedGreeting);
    try w.registerActivity(Greet);
    try w.runUntilSignal();
}
```

Notes:
- With `use_worker_versioning` (the default) and no `default_versioning_behavior`, every workflow must declare a behavior, or `run` returns `error.InvalidOptions`.
- A dynamic workflow chooses its behavior with `workflow.Context.setVersioningBehavior` before it first blocks.
- Manage deployments (current and ramping versions) with `Client.workerDeployment`; see `temporal.deployment`.
- `build_id` alone identifies the build without versioning; `use_build_id_versioning` is the older build-ID routing. Neither may be set with `deployment`. Two workers with different `build_id`s for one task queue can't share a `Client`: the core doesn't tell them apart by a legacy build ID, so the second's `run` returns `error.WorkerInitFailed`. Give each build its own client.
- Deprecated in favor of Worker Deployments (`Client.workerDeployment` and `Client.describeTaskQueue`): `Client.updateWorkerBuildIdCompatibility`, `Client.getWorkerBuildIdCompatibility`, and `Client.getWorkerTaskReachability` manage and read a task queue's legacy build-ID compatibility sets and task reachability. `updateWorkerBuildIdCompatibility` applies any `client.BuildIdCompatibilityOperation` (adding a new default set, adding a compatible build ID with optional `make_set_default`, promoting a set or build ID, or merging sets); `getWorkerBuildIdCompatibility` returns the sets oldest to newest (`client.WorkerBuildIdVersionSets`, with `max_sets`, `defaultSet`, and `defaultBuildId`); and `getWorkerTaskReachability` reports per-build-ID and per-task-queue `client.TaskReachability` (accepting `""` in `build_ids` for unversioned workers when `task_queues` is non-empty, and preserving an empty reachability slice for unreachable workers and a single `.unspecified` entry when the server hits its scan limit). The server must have legacy build-ID versioning enabled (`frontend.workerVersioningDataAPIs=true` and `frontend.workerVersioningWorkflowAPIs=true`), or it refuses calls with `error.RpcFailed`, logged; invalid arguments return `error.InvalidOptions`, logged, without sending a call, and a missing namespace or unknown target build ID returns `error.NotFound`.

#### Sessions

A session runs a group of activities on one worker host, for work that needs host-local state such as files. `worker.Options.sessions` (for example `.{ .max_concurrent_sessions = 4 }`) makes a worker a host; a workflow opens a session with `workflow.Context.createSession` and passes it in `ActivityOptions.session`.

<!-- example: worker-sessions -->
```zig
/// Writes a card to the host's disk and prints it there: both activities run on one host.
fn greetingCard(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const session = try ctx.createSession(.{
        .creation_timeout = .fromSeconds(60),
        .execution_timeout = .fromSeconds(600),
    });
    defer ctx.completeSession(session) catch {};
    const options: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(30), .session = session };
    const path = try ctx.executeActivity(WriteCard, options, .{name}).get();
    return ctx.executeActivity(PrintCard, options, .{path}).get();
}
const GreetingCard = workflow.Def("greeting_card", greetingCard);
```

Notes:
- `createSession` returns `error.SessionCreationFailed` when the session didn't open: no host took it within `creation_timeout`, or the host stopped or refused it as full (failure type `SessionWorkerFull`: a full host stops taking new sessions, so this comes mostly from `recreateSession`). Returning the error fails the workflow with the session's creation failure. A timeout that isn't positive returns `error.InvalidOptions` (logged), and canceling the waiting coroutine `error.Canceled`.
- `max_concurrent_sessions` (1000, must be positive) bounds a host's open sessions, recreated ones included; session activities get their own slot pool. A host with no room polls the shared queue no more, so new sessions open on hosts with room. The one exception: a poll already waiting when recreated sessions filled the host may still take a new session and refuse it with `SessionWorkerFull`.
- A session fails when its host stops, goes silent past `heartbeat_timeout`, or exceeds `execution_timeout`; activities scheduled in it then return `error.SessionFailed`.
- `recreateSession` opens a new session on an earlier session's host, by its `info().task_queue`.
- Every host for a task queue also polls `<task_queue>__temporal_sessions` for new sessions, without a deployment. So two session hosts for one task queue can't share a `client.Client`, whatever their `deployment`: the second's `run` returns `error.WorkerInitFailed` (logged, "Registration of multiple workers with overlapping worker task types ...") and its `waitUntilRunning` returns `error.WorkerFailedToStart`. Give each host its own client, as separate processes have.

#### Workflow memory limit

`worker.Options.workflow_memory_limit` caps the bytes one cached run may hold: its live `ctx.allocator()` memory plus one `workflow_stack_size` per coroutine stack. Null (the default) means no limit.

Notes:
- It is checked at the end of each activation that runs workflow code; allocations are never refused, and query-only and final activations aren't checked.
- A run over the limit fails its workflow task with type `WorkflowMemoryLimitExceeded`, not the workflow; the retried task fails the same way until the limit is raised or the workflow keeps less state.
- `testing.WorkflowReplayer.Options.workflow_memory_limit` checks that recorded histories fit a limit.

#### Deadlock detection

Workflow code that never yields, such as a loop that never waits or a call that blocks outside the workflow's `std.Io`, would hold its workflow task until the server times it out. `worker.Options.deadlock_detection_timeout` limits how long workflow code may run without returning to the workflow scheduler: without blocking on a future, timer, or other wait on `ctx.io()`, or finishing. It is 2 seconds by default; null turns detection off.

<!-- example: worker-deadlock-detection -->
```zig
// Workflow code may run up to 5 s without waiting before its task fails (default: 2 s).
var patient = try Worker.init(gpa, io, &client, "reports", .{ .deadlock_detection_timeout = .fromSeconds(5) });
defer patient.deinit();
// No detection, for workflow code stopped at a debugger's breakpoints.
var debugging = try Worker.init(gpa, io, &client, "reports-debug", .{ .deadlock_detection_timeout = null });
defer debugging.deinit();
```

Notes:
- A watchdog on the worker's own `Io` and real clock, never the workflow's deterministic `std.Io`, times each stretch of an activation's workflow code between returns to the scheduler. Payload codecs decoding the activation and encoding its completion run outside workflow code and aren't counted. Nor is the SDK's reading of debug info for the stack trace query or for the stack trace of a workflow or update that fails. A workflow that waits often may run much longer than the limit in total.
- Over the limit, the worker fails the workflow task with an application failure of type `worker.deadlock_failure_type` (`"WorkflowDeadlockDetected"`) whose message names the workflow type and the limit, logs one error with the workflow and run IDs, and evicts the run, so its next task replays it from history. The workflow does not fail; the server retries the task. As with any failed workflow task (see [Failure policy](#failure-policy)), only the first attempt's failure is reported: code that gets stuck on every later attempt sends no failure, so those attempts end in a workflow task timeout. The watchdog checks every quarter of the limit and fails the task once consecutive quiet checks (with no return to the scheduler and no SDK work) have charged a whole limit. On Linux and macOS, each quiet check inspects the workflow thread's OS scheduling state and cumulative CPU time: while the thread is runnable or stopped, it charges only the CPU time the thread actually used since the previous check, capped at one quarter of the limit; while the thread is voluntarily blocked in the kernel (on a mutex, futex, socket, sleep, or other call outside `ctx.io()`), or when OS thread inspection is unavailable, it charges a full quarter of the limit. On a host that runs the worker's threads on time, detection takes up to about 1.25 times the limit. A workflow thread starved of CPU or throttled to small timeslices under heavy load is not abandoned before using a full limit of CPU time, and a host stall that delays the watchdog (a paused virtual machine, a throttled container, heavy load) counts as at most one quarter of the limit however long it lasted, so neither kind of stall alone fails a task.
- The SDK cannot stop stuck code: it keeps its thread until it returns. Whatever it produces then is discarded, no second completion is sent, and only then is the run's memory freed. Other runs, and a replay of the same run, keep being processed meanwhile. `Worker.stop` doesn't wait for stuck code, but `Worker.run` returns only after it has returned.
- Turn detection off (`null`) while a debugger may stop workflow code at a breakpoint; on Linux and macOS a stopped thread is not charged while stopped, but turning detection off avoids tripping the limit while stepping or on platforms without thread inspection.
- Detection emits no command and changes none, so replay is unaffected. `testing.WorkflowReplayer.Options.deadlock_detection_timeout` (null by default) applies the same limit to replayed code.

#### Poller behavior

A worker long-polls the server for each kind of task it runs: workflow tasks, activity tasks, and Nexus tasks. `worker.Options.workflow_task_poller_behavior`, `activity_task_poller_behavior` and `nexus_task_poller_behavior` each take a `worker.PollerBehavior`: `.simple_maximum`, up to that many polls open at once, or `.autoscaling`, where the worker opens and closes polls between `minimum` and `maximum`, starting from `initial`, following the server's feedback.

<!-- example: worker-poller-behavior -->
```zig
var w = try Worker.init(gpa, io, &client, "orders", .{
    // Between 2 and 20 workflow task polls, starting from 4, as the server suggests.
    .workflow_task_poller_behavior = .{ .autoscaling = .{ .minimum = 2, .maximum = 20, .initial = 4 } },
    // The defaults: between 1 and 100, starting from 5.
    .activity_task_poller_behavior = .{ .autoscaling = .{} },
    // Up to 4 Nexus task polls at once.
    .nexus_task_poller_behavior = .{ .simple_maximum = 4 },
});
defer w.deinit();
```

Notes:
- Null (the default) for a behavior is a simple maximum of the matching `max_concurrent_*_task_pollers` (2 each); a set behavior wins over that field. The Nexus pollers are used only with a registered Nexus service.
- With autoscaling, the server's poll responses carry suggestions to add or remove polls. The worker always follows a suggestion to remove polls, down to `minimum`, and follows one to add polls, up to `maximum`, only while it is taking in more tasks than a moment before. Once the server has sent a suggestion, or when the namespace reports that it supports poller autoscaling, an empty poll also closes one poll, and a poll refused for exhausted resources halves the count. Failed polls are retried with backoff.
- Autoscaling needs a server that sends this feedback. Against one that sends no suggestions and doesn't report the capability, the worker keeps `initial` polls open.
- A poll is opened only while a slot for its task is free, whatever the behavior.
- With the cache on (`max_cached_workflows` above 0), a worker polls its task queue and its own sticky queue for workflow tasks. An autoscaling workflow behavior applies to each of the two, so up to twice `maximum` polls can be open. With a simple maximum, `nonsticky_to_sticky_poll_ratio` (0.2) is the task queue's share: the maximum times the ratio, rounded down and at least 1, and the sticky queue gets the rest, at least 1. A workflow simple maximum must be at least 2 while the cache is on; sdk-core rejects less with `error.WorkerInitFailed`.
- Session queues (`sessions`) poll with the activity behavior, so with autoscaling each scales on its own between the same bounds.
- `run` returns `error.InvalidOptions`, and logs the option and why, before it polls, for a set behavior with a `simple_maximum` of 0, or an `autoscaling` with `minimum` 0, `maximum` below `minimum`, or `initial` outside `minimum` to `maximum`, whatever the worker registers; and for a `nonsticky_to_sticky_poll_ratio` outside 0 to 1, NaN included.

#### Tuning

A worker runs a task only in a slot its slot supplier has granted, and opens a poll for a task only once it has one. `worker.Options.tuner` (`worker.Tuner`) chooses the supplier of each kind of task, `workflow`, `activity`, `local_activity` and `nexus`, as a `worker.SlotSupplier`: `.fixed`, a set number of slots; `.resource_based`, slots handed out while the host's memory and CPU use stay below targets; or `.custom`, a supplier of the program's own. A tuner whose kinds differ is a composite tuner. There are no constructor functions: a tuner is a struct literal.

<!-- example: worker-tuner -->
```zig
// Fixed: 20 activities at once; the other kinds keep 100 each.
var fixed = try Worker.init(gpa, io, &client, "fixed", .{ .tuner = .{ .activity = .{ .fixed = 20 } } });
defer fixed.deinit();

// Resource-based: activity slots are handed out while the host stays under 80% memory
// and 90% CPU, between the defaults of 1 and 500.
var resource_based = try Worker.init(gpa, io, &client, "resource-based", .{ .tuner = .{
    .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.9 },
    .activity = .{ .resource_based = .{} },
} });
defer resource_based.deinit();

// Composite: a different kind for each kind of task.
var composite = try Worker.init(gpa, io, &client, "composite", .{ .tuner = .{
    .resource_targets = .{ .target_memory_usage = 0.8, .target_cpu_usage = 0.9 },
    .workflow = .{ .fixed = 50 },
    .activity = .{ .resource_based = .{ .minimum_slots = 2, .maximum_slots = 200, .ramp_throttle = .fromMilliseconds(100) } },
    .local_activity = .{ .resource_based = .{} },
    .nexus = .{ .fixed = 10 },
} });
defer composite.deinit();
```

Notes:
- Null (the default) keeps fixed suppliers of the four `max_concurrent_*_executions` options. With a tuner set, those four must keep their defaults (100): `run` returns `error.InvalidOptions`, logged with the option's name, otherwise. A member left out of the tuner is `.fixed = 100`. The `max_concurrent_*_task_pollers` and `*_task_poller_behavior` options still choose the polls (see [Poller behavior](#poller-behavior)).
- Every `resource_based` supplier of a tuner aims for the same `resource_targets`: `target_memory_usage` and `target_cpu_usage`, each the share of the host's memory and CPU from 0 to 1. They are required when any supplier is resource-based, and must be null otherwise.
- A `worker.ResourceBasedSlots` hands out `minimum_slots` whatever the usage (null: 5 for workflow tasks, 1 for the others), never more than `maximum_slots` (500), and above the minimum waits at least `ramp_throttle` between new slots (null: zero for workflow tasks, 50 ms for the others), so the load a new task brings shows before the next slot is handed out. For workflow tasks sdk-core also always grants the first sticky slot and the first non-sticky slot, whatever the usage and the minimum, even when that takes it one slot past `maximum_slots`, so with the workflow cache on a `minimum_slots` of 0 or 1 never leaves the sticky queue or the normal queue waiting on a slot the other holds.
- A stopping worker waits for the slot of every local activity its workflows asked for: shutdown does not cancel a local activity's reservation. A `resource_based` `local_activity` supplier grants such a slot at once only below `minimum_slots`. Once the minimum is in use, the reservation can wait for a running local activity to free its slot and then up to the supplier's `ramp_throttle` (50 ms by default) before `run` returns after `stop`. A minimum of 1 keeps that wait finite, not short: a local-activity `ramp_throttle` of minutes delays `run`'s return after `stop` by up to minutes. `run` accepts such a `ramp_throttle`; keep it short on a worker that must stop promptly.
- `run` returns `error.InvalidOptions`, logged, before it polls, for a `.fixed` of 0; a `workflow` supplier of a single slot (`.fixed = 1` or `resource_based.maximum_slots = 1`) while `max_cached_workflows` isn't 0, as for `max_concurrent_workflow_task_executions` (for `resource_based` because the first sticky and first non-sticky slots it always grants would be 2, above the maximum); a `resource_based` with `maximum_slots` 0, a minimum (given or default) above `maximum_slots`, a negative `ramp_throttle`, or a `local_activity` minimum of 0 (a stopping worker waits for every local activity's slot, which a supplier over its targets grants only below the minimum, so `run` would never return after `stop`; with a minimum of 1 it can still wait for a running local activity and then up to `ramp_throttle`, as the note above says); `resource_targets` missing with a resource-based supplier or set without one; and a target outside 0 to 1, NaN included.
- Session activities (see [Sessions](#sessions-1)) run on the host queue in a fixed pool of the activity supplier's count plus `max_concurrent_sessions`: the `.fixed` count, the `resource_based.maximum_slots`, or 100 for a `.custom` supplier, which is not asked for session slots.

A custom supplier is a `worker.CustomSlotSupplier`: a `ptr` and a `CustomSlotSupplier.VTable` of `reserve`, `cancelReserve`, `tryReserve`, `markUsed`, `release` and an optional `availableSlots`. This one hands out at most `limit` slots and keeps the reservations beyond them waiting:

<!-- example: worker-custom-slot-supplier -->
```zig
const worker_api = temporal.worker;

/// Hands out at most `limit` slots; reservations beyond them wait, first come first served.
const Limited = struct {
    limit: usize,
    // A lock that needs no `Io`: the callbacks run on sdk-core's threads.
    mutex: std.atomic.Mutex = .unlocked,
    in_use: usize = 0,
    next_permit: usize = 1,
    // An activity reservation waits per open poll: room for up to 64 activity pollers
    // (`reserve` drops a reservation beyond them, which stops its poll).
    waiting: [64]worker_api.SlotReservation = undefined,
    waiting_len: usize = 0,

    const vtable: worker_api.CustomSlotSupplier.VTable = .{
        .reserve = reserve,
        .cancelReserve = cancelReserve,
        .tryReserve = tryReserve,
        .markUsed = markUsed,
        .release = release,
    };

    fn supplier(self: *Limited) worker_api.CustomSlotSupplier {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn lock(ptr: ?*anyopaque) *Limited {
        const self: *Limited = @ptrCast(@alignCast(ptr.?));
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        return self;
    }

    fn permit(self: *Limited) worker_api.SlotPermit {
        defer self.next_permit += 1;
        return @fromBackingInt(self.next_permit);
    }

    fn reserve(ptr: ?*anyopaque, _: worker_api.SlotReserveContext, reservation: worker_api.SlotReservation) void {
        const self = lock(ptr);
        defer self.mutex.unlock();
        if (self.in_use < self.limit) {
            // false: the core gave the reservation up first; cancelReserve follows.
            if (reservation.complete(self.permit())) self.in_use += 1;
        } else if (self.waiting_len < self.waiting.len) {
            self.waiting[self.waiting_len] = reservation;
            self.waiting_len += 1;
        }
    }

    fn cancelReserve(ptr: ?*anyopaque, reservation: worker_api.SlotReservation) void {
        const self = lock(ptr);
        defer self.mutex.unlock();
        for (self.waiting[0..self.waiting_len], 0..) |r, i| if (r.eql(reservation)) {
            @memmove(self.waiting[i .. self.waiting_len - 1], self.waiting[i + 1 .. self.waiting_len]);
            self.waiting_len -= 1;
            return;
        };
    }

    fn tryReserve(ptr: ?*anyopaque, _: worker_api.SlotReserveContext) ?worker_api.SlotPermit {
        const self = lock(ptr);
        defer self.mutex.unlock();
        if (self.in_use == self.limit) return null;
        self.in_use += 1;
        return self.permit();
    }

    fn markUsed(_: ?*anyopaque, _: worker_api.SlotPermit, _: worker_api.SlotInfo) void {}

    fn release(ptr: ?*anyopaque, _: worker_api.SlotPermit, _: ?worker_api.SlotInfo) void {
        const self = lock(ptr);
        defer self.mutex.unlock();
        self.in_use -= 1;
        // Complete under the lock cancelReserve takes, so a reservation is never used after
        // its cancel.
        while (self.in_use < self.limit and self.waiting_len > 0) {
            const next = self.waiting[0];
            @memmove(self.waiting[0 .. self.waiting_len - 1], self.waiting[1..self.waiting_len]);
            self.waiting_len -= 1;
            if (next.complete(self.permit())) self.in_use += 1;
        }
    }
};
```

<!-- example: worker-custom-slot-supplier-use -->
```zig
// Must outlive the worker's run.
var limited: Limited = .{ .limit = 2 };
var w = try Worker.init(gpa, io, &client, "limited", .{ .tuner = .{ .activity = .{ .custom = limited.supplier() } } });
defer w.deinit();
```

Notes:
- The callbacks run on sdk-core's threads, or on an SDK thread inside one of its calls into sdk-core, concurrently with each other and never as tasks of the worker's `std.Io`. They must not block, must not take a lock that needs an `Io` (a `std.atomic.Mutex` is fine), and must not allocate from an allocator that isn't thread-safe.
- `reserve` gets a `worker.SlotReservation`: grant the slot with `reservation.complete(permit)`, inside `reserve` or later from any thread. A `worker.SlotPermit` is any nonzero number the supplier picks, unique among its granted slots. `complete` returns false when sdk-core gave the reservation up first: the slot was not taken, and `cancelReserve` for it is running or on its way.
- `cancelReserve` tells the supplier sdk-core gave a waiting reservation up (its poll stopped, or the worker is shutting down). A reservation is dead after `complete` returned true or `cancelReserve` for it returned, so call `complete` under the lock `cancelReserve` removes the reservation under, as `release` does above.
- Shutdown cancels the reservations of polls but not those of local activities: sdk-core waits for a local activity's reservation to be granted. A supplier given for `local_activity` must eventually `complete` every reservation, or `Worker.run` does not return after `stop`.
- `tryReserve` grants a slot at once or returns null, for eager activities and some sticky workflow tasks. `markUsed` says a granted slot now runs a task, described by a `worker.SlotInfo`; `release` frees it, with a null `SlotInfo` for a slot that never ran one. `availableSlots`, when given, reports free slots for sdk-core's metrics. A count above `worker.CustomSlotSupplier.max_available_slots` is reported as that bound, and a supplier with no limit should return null.
- A `worker.SlotReserveContext` gives the `slot_type`, task queue, worker identity, build ID and whether the poll is sticky; a supplier given for several kinds tells them apart by `slot_type`. Its strings, and those of `SlotInfo`, are valid only during the callback.
- The supplier's `ptr` and vtable must stay valid until `Worker.run` returns; no callback runs after that.

#### Plugins

A `temporal.Plugin` packages configuration that several clients or workers share, such as interceptors, codecs or options a library needs. It has a `name`, a `version`, a `ptr` passed to its hooks, and three optional hooks: `configureClient` changes a `client.Options` before the client checks it, `configureWorker` changes a `worker.Options` in `Worker.init`, and `runWorker` wraps each run of a worker.

<!-- example: worker-plugins -->
```zig
/// Gives every client and worker it is on an identity, an activity interceptor, and a log
/// line when a run ends.
const Auditing = struct {
    activities: std.atomic.Value(u64) = .init(0),

    fn configureClient(_: ?*anyopaque, _: std.mem.Allocator, options: *temporal.client.Options) temporal.Plugin.ConfigureError!void {
        if (options.identity.len == 0) options.identity = "audited";
    }

    fn configureWorker(ptr: ?*anyopaque, arena: std.mem.Allocator, _: []const u8, options: *temporal.worker.Options) temporal.Plugin.ConfigureError!void {
        const self: *Auditing = @ptrCast(@alignCast(ptr.?));
        const added = [_]temporal.interceptor.Worker{.from(Auditing, self)};
        // Allocated from `arena`, which lives as long as the worker.
        options.interceptors = try std.mem.concat(arena, temporal.interceptor.Worker, &.{ options.interceptors, &added });
    }

    fn wrapRun(_: ?*anyopaque, w: *Worker, next: temporal.Plugin.Next) Worker.RunError!void {
        defer std.log.info("worker for {s} stopped", .{w.task_queue});
        return next.run();
    }

    pub fn interceptActivity(self: *Auditing, ctx: *activity.Context) error{OutOfMemory}!temporal.interceptor.Activity {
        _ = self.activities.fetchAdd(1, .monotonic); // from several activity threads at once
        ctx.logger().info("audited activity", .{ .type = ctx.info().activity_type });
        return .{};
    }

    fn plugin(self: *Auditing) temporal.Plugin {
        return .{
            .name = "acme.auditing",
            .version = "1.0.0",
            .ptr = self,
            .configureClient = configureClient,
            .configureWorker = configureWorker,
            .runWorker = wrapRun,
        };
    }
};
```

Give plugins to `client.Options.plugins`, which every worker on the client applies too, or to `worker.Options.plugins` for one worker:

<!-- example: worker-plugins-use -->
```zig
var auditing: Auditing = .{};
const plugins = [_]temporal.Plugin{auditing.plugin()};
var client = try temporal.client.Client.init(gpa, io, .{ .plugins = &plugins });
defer client.close();
// Workers apply the client's plugins, then their own `worker.Options.plugins`.
var w = try Worker.init(gpa, io, &client, "orders", .{});
defer w.deinit();
```

Notes:
- `Client.connect` and `Client.init` call the `configureClient` hooks in order, each on the options the one before it left, before checking them. `Worker.init` builds the worker's list, the client's plugins then `worker.Options.plugins`, skipping with a warning a plugin whose name is already in it, and calls the `configureWorker` hooks in that order. The options are still checked by `run`.
- A hook allocates what the changed options point to from its `arena`, whose allocations live as long as the client (and the clients `forNamespace` makes from it) or the worker. Changing `options.plugins` in a hook has no effect.
- A hook that returns `error.InvalidOptions` or `error.OutOfMemory` fails `connect`, `init` or `Worker.init` with that error, logged with the plugin's name. `Worker.init` returns `error.InvalidOptions` only for this.
- `runWorker` hooks wrap `run` and the run `runInBackground` starts, the first plugin's outermost. A hook calls `next.run()` at most once and returns its result or an error of its own; a hook that returns without calling it runs nothing, and `waitUntilRunning` then reports the run as failed to start. A second call of `next.run()` returns `error.InvalidOptions`, logged.
- `client.Options.plugins` and `worker.Options.plugins` are borrowed until `connect`, `init` or `Worker.init` returns: the list, names and versions are copied (`Client.plugins`, `Worker.plugins`). Each plugin's `ptr` must outlive its clients and workers. Hooks run on the calling thread, and a plugin on several clients or workers can be called concurrently.
- Every plugin's name and version, hooks or not, is reported to the server with the worker, once per name.

### Data conversion

#### Payloads

Arguments, results, signals, queries, updates, memos, headers, and failure details cross the wire as `converter.Payload` values: bytes plus an `encoding` metadata entry. `converter.toPayload` encodes a value and `converter.fromPayload` decodes one as a given type.

<!-- example: converter-payloads -->
```zig
const Request = struct { name: []const u8, language: ?[]const u8 = null };
const json = try converter.toPayload(arena, Request{ .name = "Ziggy" }); // "json/plain"
try testing.expectEqualStrings("Ziggy", (try converter.fromPayload(Request, arena, json)).name);

// Cents declares toPayload and fromPayload, so it encodes itself.
const tip = try converter.toPayload(arena, Cents{ .value = 250 });
try testing.expectEqual(250, (try converter.fromPayload(Cents, arena, tip)).value);

const Execution = temporal.proto.temporal.api.common.v1.WorkflowExecution;
const execution: Execution = .{ .workflow_id = "greeting-1" };
const proto_json = try converter.toPayload(arena, execution); // "json/protobuf"
const proto_binary = try converter.toPayload(arena, converter.ProtoBinary(Execution){ .message = execution });
try testing.expectEqualStrings("binary/protobuf", converter.encodingOf(proto_binary).?);

// A value whose type the caller learns later stays encoded until read.
const later: converter.EncodedValue = .{ .payload = proto_json };
try testing.expectEqualStrings("greeting-1", (try later.get(Execution, arena)).workflow_id);
```

Notes:

- A `converter.Payload` passes through as is. `void` and null encode as `binary/null`, `converter.Bytes` as `binary/plain`, protobuf messages as ProtoJSON (`converter.ProtoBinary` as `binary/protobuf`), and everything else, strings included, as JSON through `std.json`.
- A type that declares `pub fn toPayload(self, arena)` and `pub fn fromPayload(arena, payload)` encodes itself, also as an optional. It may declare the context hooks below instead.
- Decoded strings and slices come from the arena passed in; an encoded payload may borrow the value's bytes.
- `fromPayload` returns `error.UnknownEncoding` for a payload with no `encoding` or with one the converter doesn't handle, which for a protobuf message type is anything but `binary/null` and the two protobuf encodings.
- It returns `error.InvalidPayload` for `binary/null` into a type that isn't `void` or optional, `binary/plain` into anything but `converter.Bytes` or a byte slice, and JSON or protobuf data that doesn't parse as the type.

`converter.RawValue` holds a payload that should travel unconverted, such as one in an encoding only the other end understands. As a workflow, activity, signal, query or update argument or result, encoding sends its `payload` as it is, with no JSON step, and decoding keeps the payload as it arrived, whatever its encoding, or none; payload codecs still apply on the wire.

<!-- example: converter-raw-value -->
```zig
// A payload in an encoding this converter doesn't know, from another SDK or a tool.
var payload = try converter.payloadWithEncoding(arena, "binary/custom", &.{ 0x00, 0xff });
try payload.metadata.append(arena, .{ .key = "trace", .value = "t-1" });

const sent = try converter.toPayload(arena, converter.RawValue{ .payload = payload }); // as it is
const received = try converter.fromPayload(converter.RawValue, arena, sent); // a copy, as received
try testing.expectEqualStrings("binary/custom", converter.encodingOf(received.payload).?);
try testing.expectEqualSlices(u8, &.{ 0x00, 0xff }, received.payload.data);
```

- Encoding borrows: the payload sent is `payload` itself, its metadata and data included, not a copy. On a client it must stay valid until the call returns. In workflow code the commands are sent after the workflow yields, so it must live as long as the run: allocate it with `ctx.allocator()`, or pass on a `RawValue` the run received. Decoding copies the metadata and data into the arena passed in, as for other decoded values.
- `?converter.RawValue` decodes a `binary/null` payload as null and any other as a value.
- Only an argument or a result is passed through. A `RawValue` inside a struct or another value is not supported: it is written as JSON of the payload's internals and does not decode back.

A type that needs to know what its value is for, such as one that picks its encoding by namespace or by workflow, declares `toPayloadWithContext` and `fromPayloadWithContext` instead. They receive a `converter.Context`: the namespace, the workflow ID and type, for an activity's values the activity type and ID, and the propagated values, which is also what payload codecs receive.

<!-- example: converter-context-hooks -->
```zig
/// Records the workflow it was sent for, and refuses to decode for another.
const Ticket = struct {
    seat: []const u8,

    pub fn toPayloadWithContext(t: Ticket, arena: Allocator, context: *const converter.Context) error{OutOfMemory}!converter.Payload {
        var p = try converter.payloadWithEncoding(arena, "text/ticket", t.seat);
        try p.metadata.append(arena, .{ .key = "workflow-id", .value = context.workflow_id });
        return p;
    }

    pub fn fromPayloadWithContext(arena: Allocator, context: *const converter.Context, p: converter.Payload) converter.DecodeError!Ticket {
        const enc = converter.encodingOf(p) orelse return error.UnknownEncoding;
        if (!std.mem.eql(u8, enc, "text/ticket")) return error.UnknownEncoding;
        for (p.metadata.items) |m| {
            if (std.mem.eql(u8, m.key, "workflow-id") and !std.mem.eql(u8, m.value, context.workflow_id)) return error.InvalidPayload;
        }
        return .{ .seat = try arena.dupe(u8, p.data) };
    }
};

fn checkIn(ctx: *activity.Context, ticket: Ticket) ![]const u8 {
    // The activity's context names its workflow, its type and its ID.
    return ctx.allocator().print("{s} for {s}", .{ ticket.seat, ctx.converterContext().workflow_id });
}

fn board(ctx: *workflow.Context, ticket: Ticket) ![]const u8 {
    // The client encoded `ticket` for this workflow's ID; the activity's argument is
    // encoded and decoded with the activity's context, which names the same workflow.
    return ctx.executeActivity(CheckIn, .{ .start_to_close_timeout = .fromSeconds(10) }, .{ticket}).get();
}
```

Notes:

- The hooks are `pub fn toPayloadWithContext(self, arena, context)` and `pub fn fromPayloadWithContext(arena, context, payload)`. They take precedence over `toPayload` and `fromPayload`, for the type and for optionals of it, at the top level of a payload. Declaring only one of the two is a compile error. Types with only `toPayload` and `fromPayload`, and the built-in encodings, convert as before.
- `converter.toPayloadWithContext`, `fromPayloadWithContext`, `toPayloadsWithContext` and `fromPayloadsWithContext` convert with a context. The functions without it pass the empty context: every string empty and no propagated values.
- The SDK passes the context of the call a value belongs to:
  - On a client: the namespace, workflow ID and workflow type for a workflow's start arguments (with signal-with-start and update-with-start), the namespace and workflow ID for signals, queries, updates and their results, terminate details and `WorkflowRun.get`, the namespace, activity ID and activity type for a standalone activity's arguments and result (the type is empty for a handle from `getActivityHandle`, which doesn't know it) and for `ActivityDescription.heartbeat_details` (an activity a Nexus handler started carries the Nexus context instead: see [Payload codecs](#payload-codecs)), and the namespace, workflow ID, workflow type, activity type and activity ID for the `...ById` activity completion and heartbeat calls (the types are those `client.ActivityId` names, empty when it names none). The calls by task token carry the namespace only. The client call's `.context` values are the propagated values.
  - In a workflow: the run's context (`ctx.converterContext()`) for its arguments, result, signals, queries, updates, side effects and `lastCompletionResult`, with the new type for continue-as-new arguments. An activity's or local activity's arguments and result carry its type and ID (`future.converterContext()`); a child's arguments, result and signals carry its ID and type; an external signal carries its target's workflow ID. A Nexus operation's input and result carry the namespace and propagated values only.
  - On the activity worker: the activity's context (`ctx.converterContext()`) for its arguments, result and heartbeat details, with an empty workflow ID and type for a standalone activity. A Nexus handler's input and output carry the namespace and propagated values.
- Failure details are encoded and decoded by your code, so pass the context yourself: `converter.toPayloadWithContext(arena, ctx.converterContext(), value)` to encode, and `details.withContext(future.converterContext()).get(T, arena, 0)` to decode. `EncodedValues.withContext` and `EncodedValue.withContext` return a copy that decodes with the context; the ones the SDK hands you already carry theirs.
- These conversions have no context, and a context hook receives the empty one: your own calls to `toPayload`, `fromPayload`, `toPayloads`, `fromPayloads`, `toFields` and `fieldValue`; an `EncodedValues` or `EncodedValue` built without one, including those from `failure.kind`; memos; search attributes; headers and propagators; summaries and details in user metadata; schedule action arguments; and the codec server.
- The context names what the caller knows, and the two sides of a value don't always agree. The workflow type and activity type are set only where the caller knows them. An activity's arguments are encoded before the outbound interceptors and before the activity is scheduled, so their activity ID is `ActivityOptions.activity_id` or the ID the SDK will assign; an interceptor that changes the ID or schedules another activity first makes it differ. A local activity retried after a backoff timer gets a new ID while its arguments stay as first encoded. A child's arguments carry an empty workflow ID when the SDK generates the ID. Set `activity_id` and `ChildWorkflowOptions.id` when a hook depends on them.
- The hooks run inside workflow code when a workflow converts, so they must be deterministic and must not block or do I/O. They also run concurrently on workflow, activity and client threads, so they must not rely on unsynchronized shared state. The context is borrowed for the call: copy anything a hook keeps.

`temporal.protojson.encode` and `temporal.protojson.decode` write and read any generated protobuf message as ProtoJSON, the form the Temporal CLI, the Web UI and codec servers use: history exports, codec server requests and answers, and `json/protobuf` payloads, which `converter` converts with them.

<!-- example: converter-protojson -->
```zig
const common = temporal.proto.temporal.api.common.v1;
var payload: common.Payload = .{ .data = &.{ 0x00, 0xff } };
try payload.metadata.append(arena, .{ .key = "encoding", .value = "binary/plain" });
const json = try temporal.protojson.encode(arena, common.Payloads{ .payloads = .fromOwnedSlice(try arena.dupe(common.Payload, &.{payload})) });
// {"payloads":[{"metadata":{"encoding":"YmluYXJ5L3BsYWlu"},"data":"AP8="}]}
const list = try temporal.protojson.decode(common.Payloads, arena, json);
try testing.expectEqualSlices(u8, &.{ 0x00, 0xff }, list.payloads.items[0].data);

// Older CLI and Web UI exports write enums by short name.
const TaskQueue = temporal.proto.temporal.api.taskqueue.v1.TaskQueue;
const queue = try temporal.protojson.decode(TaskQueue, arena,
    \\{"name":"orders","kind":"Normal"}
);
try testing.expectEqual(.TASK_QUEUE_KIND_NORMAL, queue.kind);
```

Notes:

- `encode` writes a oneof's fields flat, bytes fields and the values of `map<string, bytes>` fields such as `Payload.metadata` as base64, and enums by full name (`TASK_QUEUE_KIND_NORMAL`), which every Temporal tool reads.
- `decode` accepts an enum by full name, by number, or by the short name older exports write (`Normal`, `WorkflowExecutionStarted`). Fields the type doesn't know are skipped, and an enum name that matches no value decodes as zero. Anything else that doesn't parse is `error.InvalidProtoJson`.
- The result lives in the arena passed in and borrows nothing from the text. Messages inside a `google.protobuf.Any` keep their bytes-map values as base64 text and their short enum names unresolved.

Durations and times in protobuf messages, such as a history event's `workflow_task_timeout` or `event_time`, are `google.protobuf.Duration` and `google.protobuf.Timestamp`. `converter.durationFromProto` and `converter.timestampFromProto` return them as `std.Io.Duration` and `std.Io.Timestamp`, exactly and without failing; `converter.durationToProto` and `converter.timestampToProto` go the other way and return `error.OutOfRange` for a value beyond protobuf's range (about ±10,000 years, and 0001-01-01 to 9999-12-31). Each passes null through.

#### Payload codecs

A `converter.PayloadCodec` transforms payloads after encoding and before decoding, to compress or encrypt them. Set codecs with `client.Options.codecs`; the client and every worker on it apply them. `converter.ZlibCodec` compresses each payload that compression makes smaller and leaves the others as they were, unless `always_encode` is set.

<!-- example: converter-codecs -->
```zig
const zlib: converter.ZlibCodec = .{};
const codecs = [_]converter.PayloadCodec{zlib.codec()};

// What a client with `.codecs = &codecs` does to every payload it sends and receives.
const plain = try converter.toPayload(arena, name);
const encoded = try converter.encodePayloads(&codecs, arena, io, &.{plain});
try testing.expectEqualStrings("binary/zlib", converter.encodingOf(encoded[0]).?);
const decoded = try converter.decodePayloads(&codecs, arena, io, encoded);
try testing.expectEqualStrings(name, try converter.fromPayload([]const u8, arena, decoded[0]));

const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, io, .{ .codecs = &codecs });
defer env.deinit();
```

Notes:

- Codecs run in order on the way out and in reverse on the way in. Search attributes are never encoded. The codecs are borrowed and must outlive the client.
- A codec returns as many payloads as it was given and passes through payloads it didn't encode. It runs on many threads at once, never in workflow code.
- Header fields skip the codecs on the way out unless the propagator that writes them sets `encode_fields` (see [Context propagation](#context-propagation)); fields an interceptor or other code writes into a header are sent as written. On the way in every header field goes through the codecs' decode, so a codec's `decode` must return a payload it didn't encode unchanged: a codec that fails on one fails the workflow task, activity task, or client call that carries it.
- `encodeWithContext` and `decodeWithContext` give a codec the call's `converter.Context`: namespace, workflow, activity, Nexus operation, and propagated values. On the workflow's worker a codec gets the run's context, except for an activity's, local activity's or child's arguments and results, which carry the activity's type and ID or the child's workflow ID and type, as on the worker that runs it, and a Nexus operation's payloads (see the next paragraph). A signal to another workflow carries the target's workflow ID, and for a signal through a child's handle the child's type, as the receiving worker decodes it; a workflow's signal to its own workflow ID carries its own type too. Any other signal sent by workflow ID has an empty type, which the sender can't know.
- A codec sets `encode` and `decode`, `encodeWithContext` and `decodeWithContext`, or both pairs. Without the plain entries, calls that have no context (the codec server's, `converter.encodePayloads`) reach the context ones with an empty `converter.Context`. `Client.connect` and `Client.init` reject a codec that sets neither form for a direction (`error.InvalidOptions`).
- `converter.codecHandler(codecs, options)` serves `POST /encode` and `/decode` for the Temporal Web UI and CLI. It doesn't authenticate callers. A client or worker can call such a server with a [Remote codec client](#remote-codec-client).

Experimental: a Nexus operation's payloads carry `converter.Context.nexus`, a `converter.NexusContext` with the endpoint the caller called through and the service and operation, so a codec can pick a key per endpoint. Both sides see the same context: the caller's operation input, summary, result and failure, and the handler's input, synchronous result and failure, carry `nexus` and the local namespace and propagated values, with the workflow and activity fields empty. The payload converter's context hooks and the failure converter get the same context.

<!-- example: converter-nexus-context -->
```zig
/// Marks each payload with the key it would be encrypted with: one per Nexus endpoint for a
/// Nexus operation's payloads, the default key for every other payload.
const EndpointKeyCodec = struct {
    const key_metadata = "key-id";

    fn codec(c: *const EndpointKeyCodec) converter.PayloadCodec {
        return .{ .ptr = @constCast(c), .vtable = &.{
            .encodeWithContext = encodeWithContext,
            .decodeWithContext = decodeWithContext,
        } };
    }

    fn keyOf(p: converter.Payload) ?[]const u8 {
        for (p.metadata.items) |entry| if (std.mem.eql(u8, entry.key, key_metadata)) return entry.value;
        return null;
    }

    fn keyFor(context: *const converter.Context) []const u8 {
        const n = context.nexus orelse return "default";
        // The endpoint the caller called through, on the caller's worker and the handler's.
        return if (std.mem.eql(u8, n.endpoint, "payments-endpoint")) "payments" else "default";
    }

    fn encodeWithContext(_: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.alloc(converter.Payload, payloads.len);
        for (payloads, out) |p, *o| {
            o.* = try p.dupe(arena);
            // A real codec encrypts `o.data` with the key here.
            try o.metadata.append(arena, .{ .key = key_metadata, .value = keyFor(context) });
        }
        return out;
    }

    fn decodeWithContext(_: *anyopaque, arena: Allocator, _: std.Io, context: *const converter.Context, payloads: []const converter.Payload) converter.CodecError![]converter.Payload {
        const out = try arena.dupe(converter.Payload, payloads);
        for (out) |*p| {
            const key = keyOf(p.*) orelse continue;
            if (!std.mem.eql(u8, key, keyFor(context))) return error.CodecFailed;
        }
        return out;
    }
};
```

Notes:

- The result and failure of a workflow-run or activity-run operation come from the workflow or activity the handler started, which encodes them, and an activity its heartbeat details, with the caller's `nexus` when the server propagated it with the start. Their arguments, signals, queries and other payloads keep their own context. An update whose task carries a propagated context, from a handler of another SDK, answers with it too.
- Only a server that propagates the context does this; the stable dev server doesn't yet. `testing.DevServer.nexus_context_cli_version` names a Temporal CLI build whose dev server does; pass it as `WorkflowEnvironment.Options.dev_server.cli_version` or `DevServer.Options.cli_version`. Against another server the started workflow or activity encodes with its own context while the caller decodes with the Nexus one, so a codec that chooses its key by endpoint needs such a server, or payloads that say which key decodes them.
- A client reading a history (`Client.fetchHistory`, `historyIterator`, and so the test environment's replays) decodes each Nexus operation's events with the operation's context, and the close event of a run, or the completion of an update, that carried a propagated context with that context, across pages. `WorkflowRun.get` decodes a Nexus-started run's result and failure with the context the server sends with it, and so do an update's handle (`WorkflowUpdateHandle.get`) and a standalone activity's handle (`ActivityHandle.get`) when the server sends a propagated context with the outcome; without one they decode with the workflow's or the activity's context. `ActivityHandle.describe` decodes the heartbeat details and the last failure (`raw.last_failure`, passed through the failure converter) of an activity a Nexus handler started with the propagated context, and `heartbeat_details.context` is that context; its summary keeps the activity's. A standalone Nexus operation's handle (`NexusOperationHandle.get`) decodes the result and failure with the propagated context the server sends with them, or without one with `handle.nexus_context`: the endpoint, service and operation `Client.executeNexusOperation` started it with (null for the system endpoint). A handle from `Client.getNexusOperationHandle` has no `nexus_context` and, without a propagated context, decodes with the namespace alone. `Client.describeWorkflow` decodes each pending Nexus operation's last attempt failures (`raw.pending_nexus_operations`) with that operation's context. A workflow's `signalWithStartWorkflow`, which the SDK sends as a Nexus operation of its own, keeps the run's context.
- `nexus` is null for every other payload, including those of a workflow that `workflow.Context.converterContext` returns in a Nexus-started run.

#### Failures

A failed operation returns a Zig error (`error.ActivityFailed`, `error.WorkflowFailed`); the `temporal.Failure` itself, with message, type, details, and cause chain, is read afterwards from the future or handle. Code raises a failure by returning an error, by describing one with `ctx.fail`, or, in a workflow, by choosing an existing one with `ctx.failWith`.

<!-- example: converter-failures -->
```zig
fn greet(ctx: *activity.Context, name: []const u8) ![]const u8 {
    if (name.len == 0) return ctx.fail(.{ .message = "name is empty", .type = "InvalidName", .non_retryable = true });
    return ctx.allocator().print("Hello, {s}!", .{name});
}

fn greeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const future = ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name});
    return future.get() catch |err| {
        if (future.failure()) |f| {
            // For an empty name: "name is empty", type "InvalidName".
            ctx.logger().warn("greet failed", .{ .reason = temporal.failure.rootCause(f).message });
        }
        return err;
    };
}
```

Cleanup that runs on the error path (an `errdefer`, a `defer`, a `catch` block) can call activities that fail too. `ctx.failWith(f)` records the failure the workflow fails with, here the charge's from `future.failure()`, and returns `error.ApplicationFailure` to return; failures that later `get` calls record don't replace it:

<!-- example: converter-fail-with -->
```zig
fn checkout(ctx: *workflow.Context, order: []const u8) !void {
    const opts: workflow.ActivityOptions = .{ .start_to_close_timeout = .fromSeconds(10) };
    try ctx.executeActivity(Hold, opts, .{order}).get();
    // Releases the hold if anything below fails; the release can fail too.
    errdefer ctx.executeActivity(Release, opts, .{order}).get() catch {};

    const charge = ctx.executeActivity(Charge, opts, .{order});
    // Keeps the charge's failure: without failWith, a failed release would replace it.
    // Other errors, such as error.Canceled, are returned as they are.
    charge.get() catch |err| return switch (err) {
        error.ActivityFailed => ctx.failWith(charge.failure().?),
        else => err,
    };
}
```

Notes:

- A plain error becomes an application failure whose message and type are the error's name. An earlier `ctx.fail` replaces that failure, whatever the error, only for the code it was called in: one in the workflow function, or in a coroutine that it or a handler starts, applies to the error the workflow function returns; one in a signal handler applies to that handler's error when the error fails the workflow; one in an activity attempt applies to the error that attempt returns. An update handler uses its `ctx.fail` failure only when it returns `error.ApplicationFailure`; any other error rejects the update with the error's name. In a workflow, `error.Canceled` cancels it and `error.OutOfMemory` fails the workflow task for a retry; in an activity, `error.Canceled` after a cancel reports it canceled.
- `ctx.fail` takes a `failure.Application` (`type`, `non_retryable`, `details`, `category`, `next_retry_delay`, `cause`) and returns `error.ApplicationFailure`.
- On the client, `run.failure()` reads the failure after `error.WorkflowFailed`; it borrows the arena passed to `get`.
- A workflow that returns `error.ActivityFailed` (or a child, external, or session error) fails with the last failure a `get` returned; `failure.rootCause` then reaches the original one. The last failure is kept per signal or update handler run, and once for the workflow function and every coroutine it or a handler starts, so a failed `get` in a sibling coroutine, or a cleanup activity that fails after it, can replace it. A handler or the workflow function that returns such an error without a failed `get` of its own, for example an update handler returning a result the workflow function awaited and stored, carries the failure of the run's most recent failed `get` in any coroutine, as an update rejection, query failure or workflow failure. Return the error as soon as `get` gives it, or choose the failure with `ctx.failWith`.
- `failWith` reports `f` as given: its kind (here an activity failure), message, details, and cause chain. `f` is copied, but what it points to is read after the function returns, so it must live as long as the run; a failure read from a future does, as does one built in `ctx.allocator()`.
- Call `failWith` only for the future's failure error. A `get` can return `error.Canceled` while `failure()` already holds the activity's failure (it failed as the workflow was canceled); returning `failWith`'s error there would fail a workflow that should be canceled.
- `ctx.fail` and `ctx.failWith` share one slot and follow the same rules: the later call wins, and once recorded it is reported for the error the code returns, so call it on the path that returns. In an update handler, returning its `error.ApplicationFailure` rejects the update with `f`; in a signal handler it fails the workflow with `f`.

A failure can carry the failure that caused it: set `cause` on the `failure.Application` given to `ctx.fail` (in a workflow, an activity, or a Nexus operation) or to `Client.failActivity`. `failure.kind(f)` reads a failure as a `failure.Kind`, a tagged union with one case per kind the server defines (`application`, `timeout`, `canceled`, `terminated`, `server`, `reset_workflow`, `activity`, `child_workflow`, `nexus_operation`, `nexus_handler`) and `unknown`:

<!-- example: converter-failure-kinds -->
```zig
fn reserve(ctx: *activity.Context, sku: []const u8) !void {
    const why = try temporal.failure.application(ctx.allocator(), .{ .message = "warehouse offline", .type = "WarehouseOffline" });
    return ctx.fail(.{
        .message = "reservation failed",
        .type = "ReserveFailed",
        .non_retryable = true,
        .details = &.{try converter.toPayload(ctx.allocator(), sku)},
        // Copied by ctx.fail, so it may live on the stack.
        .cause = &why,
    });
}

fn fulfill(ctx: *workflow.Context, sku: []const u8) ![]const u8 {
    const future = ctx.executeActivity(Reserve, .{ .start_to_close_timeout = .fromSeconds(5) }, .{sku});
    future.get() catch |err| {
        const f = future.failure() orelse return err;
        // f is the activity failure; its cause is the one the activity raised.
        const reason = switch (temporal.failure.kind(f.cause orelse f)) {
            .timeout => |t| try ctx.allocator().print("timed out ({t})", .{t.timeout_type}),
            .application => |app| try ctx.allocator().print("{s} for {s}: {s}", .{
                app.type,
                try app.details.get([]const u8, ctx.allocator(), 0),
                temporal.failure.rootCause(f).message,
            }),
            else => return err,
        };
        // The workflow's failure, with the activity's chain under it.
        return ctx.fail(.{ .message = reason, .type = "FulfillFailed", .cause = f });
    };
    return "reserved";
}
```

When the SDK builds a failure from an error a workflow function, a signal or update handler, or an activity function returned (from the error's name or from `ctx.fail`), the failure's `stack_trace` holds the error's return trace, one line per frame: `src/shop.zig:42:13: in reserve`. With `client.Options.encode_failure_attributes`, the client and its workers move the message and stack trace of every failure they send into its `encoded_attributes`, so the codecs encode them too:

<!-- example: converter-encoded-attributes -->
```zig
const zlib: converter.ZlibCodec = .{};
const codecs = [_]converter.PayloadCodec{zlib.codec()};
const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, io, .{
    .codecs = &codecs,
    // client.Options.encode_failure_attributes, for the client and its workers.
    .encode_failure_attributes = true,
});
defer env.deinit();

// What the client and its workers do to each failure they send, before the codecs run,
// and to each failure they receive, after them.
var f = try temporal.failure.application(arena, .{ .message = "card 4242 declined" });
try temporal.failure.encodeAttributes(temporal.Failure, &f, arena);
try testing.expectEqualStrings("Encoded failure", f.message);
try temporal.failure.decodeAttributes(temporal.Failure, &f, arena);
try testing.expectEqualStrings("card 4242 declined", f.message);
```

A failure converter (`converter.FailureConverter`) decides how failures look on the wire. The SDK still turns an error into a failure itself (from its name, or from `ctx.fail`); the converter's `toFailure` then gets that failure, the error, and the `converter.Context` it is for, and returns the failure to send, and its `fromFailure` gets each failure that arrives and returns the one user code reads. Set it with `client.Options.failure_converter`, beside `codecs` (or `testing.WorkflowEnvironment.Options.failure_converter`, here as `.failure_converter = masking.failureConverter()`); the client, every worker on it, and replays use it:

<!-- example: converter-failure-converter -->
```zig
/// Masks the digits in the messages of every failure user code sends, causes included, so
/// card numbers never reach history. It keeps no state that changes, so it is deterministic
/// and safe to call from any thread, as a failure converter must be.
const Masking = struct {
    mask: u8 = '*',

    pub fn failureConverter(m: *const Masking) converter.FailureConverter {
        return .{ .ptr = @constCast(m), .vtable = &.{ .toFailure = toFailure, .fromFailure = fromFailure } };
    }

    fn toFailure(ptr: *anyopaque, arena: Allocator, _: *const converter.Context, _: ?anyerror, f: converter.Failure) error{OutOfMemory}!converter.Failure {
        const m: *const Masking = @ptrCast(@alignCast(ptr));
        return m.masked(arena, f);
    }

    /// Failures are read as they arrive: they were masked when sent.
    fn fromFailure(_: *anyopaque, _: Allocator, _: *const converter.Context, f: converter.Failure) error{OutOfMemory}!converter.Failure {
        return f;
    }

    fn masked(m: *const Masking, arena: Allocator, f: converter.Failure) error{OutOfMemory}!converter.Failure {
        var out = f;
        const message = try arena.dupe(u8, f.message);
        for (message) |*c| if (std.ascii.isDigit(c.*)) {
            c.* = m.mask;
        };
        out.message = message;
        if (f.cause) |cause| {
            out.cause = try arena.create(converter.Failure);
            out.cause.?.* = try m.masked(arena, cause.*);
        }
        return out;
    }
};

fn chargeCardNumber(ctx: *activity.Context, card: []const u8) !void {
    return ctx.fail(.{ .message = try ctx.allocator().print("card {s} declined", .{card}), .type = "Declined", .non_retryable = true });
}

fn payByCard(ctx: *workflow.Context, card: []const u8) !void {
    return ctx.executeActivity(ChargeCardNumber, .{ .start_to_close_timeout = .fromSeconds(10) }, .{card}).get();
}
```

Notes:

- `cause` is borrowed only until the call it is given to returns: `ctx.fail`, `Client.failActivity` and `failActivityById`, `interceptor.rejectActivity`, `rejectChildWorkflow` and `rejectNexusOperation`, and the cause of a Nexus `ctx.handlerError` copy the chain (and the `details` list), so it may point at the stack. A future's failure (`future.failure()`) works as is.
- `failure.kind` borrows the failure it reads. Details and last heartbeat details are `converter.EncodedValues` (decode one with `get(T, arena, index)`), `next_retry_delay` is a `std.Io.Duration`, and timeout types, retry states and Nexus retry behaviors are Zig enums with an `unknown` case for values this SDK doesn't know. A failure with no info, or of a kind newer than the SDK, is `unknown`.
- Stack traces exist only in builds with error return tracing whose debug info the worker can read; otherwise, and with `worker.Options.failure_stack_traces = false`, `stack_trace` is empty. Zig traces errors in Debug by default. For traces in ReleaseSafe, set `.error_tracing = true` on your executable's root module (the one with `main`) and on the module with your workflows and activities; the SDK's module leaves the setting to you, because a dependency that turns tracing on while the root module doesn't breaks the program. It never holds bare addresses. A failure passed on unchanged (a future's failure returned through `error.ActivityFailed`, or `ctx.failWith`) keeps its own stack trace. Each workflow coroutine and each activity attempt starts with an empty trace, so frames of other failures never mix in. Traces name source paths of the build machine. The trace holds a bounded number of frames, keeping those nearest where the error started, and an error that comes from another coroutine or thread (awaited from `io.async` or a `Group`) has only the frames after it reached this one.
- The first worker of a process reads the executable's debug info on a thread beside its poll loops, which in a large Debug build takes seconds. An activity (a local one too) that fails before a read of the debug info has ended doesn't wait for it: its failure is reported at once with an empty `stack_trace`, so that the wait can't outlast a short heartbeat or StartToClose timeout. Failures of workflow functions, signal handlers and update handlers are reported the same way: at once, with an empty `stack_trace`, so that the wait can't outlast the workflow task timeout. To have traces from the first failure, call `failure.addressesText(arena, &.{@returnAddress()})` once before running the worker; it returns when the read has ended. `failure.addressesTextIfLoaded(arena, addresses)` is the non-waiting form the worker uses: it returns `failure.addressesText`'s text once a read has ended in the process, and "" before.
- Encoded attributes are a `json/plain` payload of `{"message": ..., "stack_trace": ...}` (`failure.EncodedAttributes`), the format other Temporal SDKs read and write; the failure travels with the message "Encoded failure" and an empty stack trace. Each cause in the chain is encoded the same way. Type, details and the rest stay where they are. A failure that already has encoded attributes (one passed on that this side couldn't decode) is sent as received, and a failed query's answer isn't encoded: it never reaches history, and the server returns its message in the clear.
- Received failures are decoded back after the codecs whatever the option says, so a client or worker reads failures from senders that encode them. One whose `encoded_attributes` doesn't decode (a codec this side lacks, another format) is left as received: a client without the codec reads "Encoded failure".
- `failure.encodeAttributes` and `failure.decodeAttributes` do the same to any protobuf message, for code that handles raw requests.
- `toFailure` runs for the workflow's own failure (its function's or a signal handler's error, `ctx.fail`, `ctx.failWith`, or a future's failure it returns), update rejections from validators and handlers, query failures, the failures of activities and local activities, a Nexus handler's error, and `Client.failActivity` and `failActivityById` (where `err` is null). `fromFailure` runs for the failures a workflow reads of activities, local activities, children, Nexus operations, external signals and cancels, and `ctx.previousRunFailure()`, and for those `WorkflowRun.failure()`, `WorkflowUpdateHandle.failure()` and `ActivityHandle.failure()` return on a client. Each failure passes each way once per hop, so a failure a workflow passes on was read through `fromFailure` and is sent through `toFailure`.
- The converter gets the head of the cause chain; visiting the causes is its own choice. The failure it returns may borrow from the one it was given; anything else it allocates comes from the `arena` it is passed.
- It runs inside workflow code for the failures a workflow sends and receives, and replay runs it again, so it must be deterministic and must not block or do I/O: one that blocks there is reported as a deadlock. It is called concurrently from workflow, activity, Nexus and client threads. A `testing.WorkflowReplayer` must be given the converter the recording worker used (`Options.failure_converter`).
- The context is the one the call's payloads get (see [Payloads](#payloads)): the run's for the workflow's own failures, the activity's or child's for theirs, the namespace and propagated values for Nexus.
- Failures the SDK makes for its own reports (workflow task failures, unregistered activities, queries and updates, codec failures, cancel acknowledgements) and those it builds for user code without the server (an interceptor's refusal, a child that couldn't start, a canceled local activity) aren't converted, nor is a failed query's message on the client.
- `encode_failure_attributes` applies after `toFailure` and is undone before `fromFailure`, so the converter always sees plain messages.

#### Payload size limits

The server refuses payloads larger than the namespace's payload size limit (2 MiB on a default server) and memos larger than its memo limit. A worker checks its own completions against those limits before sending them, and a client logs a warning when a request it sends carries a large payload or memo, well before the server would refuse it.

<!-- example: payload-size-limits -->
```zig
var client = try temporal.client.Client.connect(gpa, io, .{
    .host_port = "temporal.internal:7233",
    // Warn above 1 MiB per payload field and 4 KiB per memo; 0 turns a warning off.
    .payloads_warning_size = 1024 * 1024,
    .memo_warning_size = 4 * 1024,
});
defer client.close();
var w = try Worker.init(gpa, io, &client, "greetings", .{
    // A proxy between this worker and the server encrypts payloads, which changes their
    // size: send every completion and let the server judge it.
    .fail_oversized_payloads = false,
});
defer w.deinit();
```

Notes:
- `worker.Options.fail_oversized_payloads` (true): the worker reads the namespace's limits from the server when it starts, and fails a workflow or activity task whose completion carries a payload field larger than the payload limit, or a memo larger than the memo limit, instead of sending it. A workflow task fails as a workflow task failure with cause `WORKFLOW_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE`, which the server retries: the run stays open, so a fixed worker can finish it. An activity task fails with a retryable application failure of type `PayloadsTooLarge`, which the activity's retry policy retries. A server that reports no limits for the namespace means no check.
- The worker logs why at error level, with the field's `size` and the `limit` as fields, through the client's logger (`client.Options.logger`). The record is sdk-core's, so it is logged only while `client.Options.core_log_level` forwards errors; null logs nothing.
- Set `fail_oversized_payloads` to false when something between the worker and the server changes payload sizes, such as a proxy that encrypts or compresses them. The worker then sends every completion, and what the server does with an oversized one is what the run sees: a server may fail the workflow task and terminate the run, for one. It applies to the worker's session activities too.
- `client.Options.payloads_warning_size` (512 KiB) and `memo_warning_size` (2 KiB), in bytes: a request with a payload field larger than the first, or a memo larger than the second, logs one warning per such field through the client's logger, with the field's `size` and the `limit`. The request is still sent. 0 turns a warning off. The warnings, like the worker's errors, are sdk-core's records and need `core_log_level` at `.warn` or below (the default), and may be logged from one of sdk-core's threads.
- The warning sizes belong to the connection: they apply to every client sharing it (`Client.forNamespace`, `Client.withRpcOptions`) and to the completions of every worker on it, whatever `fail_oversized_payloads` is. `Client.reconnect` takes them in `client.ConnectionOptions`; a `ConnectionOptions` that leaves them out gets the defaults.

#### External payload storage

Experimental. External payload storage keeps large payloads out of workflow history: a payload whose encoded size is at or above a threshold is handed to a storage driver (`converter.StorageDriver`), such as one backed by an object store, and replaced in the request by a small reference payload naming the driver and where it put the payload. The reference is resolved through that driver whenever the payload is read. The client and every worker on it do this for every payload they send and receive: workflow and activity inputs and results, signals, queries, updates, memos, failures' details and Nexus operations. Workflow code only ever sees the original values. The reference uses the wire format Temporal's other SDKs share, so their workers and clients can read it with a driver of the same name.

Set it with `client.Options.external_storage` (or `testing.WorkflowEnvironment.Options.external_storage`), as a list of drivers and a threshold:

<!-- example: converter-external-storage -->
```zig
var list: ListDriver = .{ .gpa = testing.allocator };
defer list.deinit();
const drivers = [_]converter.StorageDriver{list.driver()};
const storage: converter.ExternalStorage = .{ .drivers = &drivers, .payload_size_threshold = 1024 };

// What a client with `.external_storage = storage` does to every payload list it sends
// and receives, after its codecs and before them.
const stored = try converter.encodeStoredPayloads(&.{}, &storage, arena, io, &.{}, &.{try converter.toPayload(arena, name)});
try testing.expect(converter.isStorageReference(stored[0]));
const back = try converter.decodeStoredPayloads(&.{}, &storage, .resolve, arena, io, &.{}, stored);
try testing.expectEqualStrings(name, try converter.fromPayload([]const u8, arena, back[0]));

const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, io, .{ .external_storage = storage });
defer env.deinit();
// A codec server that shows references as they are with `?preserveStorageRefs=true`.
const handler = converter.codecHandler(&.{}, .{ .external_storage = storage });
```

A driver is a `ptr` and a vtable of two functions: `store` gets a list of payloads and returns one `converter.StorageClaim` per payload, in order, which says where it put each one (driver-defined string pairs, such as a bucket and a key); `retrieve` gets a list of claims and returns the payloads. Both allocate what they return from the `arena` they are given and must copy anything they keep past the call. A driver logs why it failed under the `temporal` log scope and returns `error.StorageFailed`:

<!-- example: converter-storage-driver -->
```zig
/// A storage driver that keeps payloads in memory, one per index.
const ListDriver = struct {
    gpa: Allocator,
    mutex: std.Io.Mutex = .init,
    /// The protobuf encoding of each stored payload, owned: what `store` is given lives
    /// only as long as the call's arena.
    stored: std.ArrayList([]u8) = .empty,

    fn deinit(d: *ListDriver) void {
        for (d.stored.items) |bytes| d.gpa.free(bytes);
        d.stored.deinit(d.gpa);
    }

    fn driver(d: *ListDriver) converter.StorageDriver {
        return .{ .name = "list", .driver_type = "example.list", .ptr = d, .vtable = &.{ .store = store, .retrieve = retrieve } };
    }

    fn store(ptr: *anyopaque, arena: Allocator, io: std.Io, _: *const converter.Context, payloads: []const converter.Payload) converter.StorageError![]converter.StorageClaim {
        const d: *ListDriver = @ptrCast(@alignCast(ptr));
        const claims = try arena.alloc(converter.StorageClaim, payloads.len);
        try d.mutex.lock(io);
        defer d.mutex.unlock(io);
        for (payloads, claims) |p, *claim| {
            var bytes: std.Io.Writer.Allocating = .init(arena);
            p.encode(&bytes.writer, arena) catch return error.OutOfMemory;
            try d.stored.ensureUnusedCapacity(d.gpa, 1);
            d.stored.appendAssumeCapacity(try d.gpa.dupe(u8, bytes.written()));
            const entry = try arena.create(converter.StorageClaim.Entry);
            entry.* = .{ .key = "index", .value = try arena.print("{d}", .{d.stored.items.len - 1}) };
            claim.* = .{ .data = entry[0..1] };
        }
        return claims;
    }

    fn retrieve(ptr: *anyopaque, arena: Allocator, io: std.Io, claims: []const converter.StorageClaim) converter.StorageError![]converter.Payload {
        const d: *ListDriver = @ptrCast(@alignCast(ptr));
        const out = try arena.alloc(converter.Payload, claims.len);
        try d.mutex.lock(io);
        defer d.mutex.unlock(io);
        for (claims, out) |claim, *p| {
            const index = std.fmt.parseInt(usize, claim.get("index") orelse "", 10) catch d.stored.items.len;
            if (index >= d.stored.items.len) {
                std.log.scoped(.temporal).warn("list driver: no payload under index \"{s}\"", .{claim.get("index") orelse ""});
                return error.StorageFailed;
            }
            var reader: std.Io.Reader = .fixed(try arena.dupe(u8, d.stored.items[index]));
            p.* = converter.Payload.decode(&reader, arena) catch return error.StorageFailed;
        }
        return out;
    }
};
```

`testing.MemoryStorageDriver` is a driver for tests: it keeps payloads in memory, counts what it stores and retrieves, and can be made to fail:

<!-- example: converter-memory-storage-driver -->
```zig
var memory: temporal.testing.MemoryStorageDriver = .init(testing.allocator, .{});
defer memory.deinit();
const drivers = [_]converter.StorageDriver{memory.driver()};
const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, io, .{
    .external_storage = .{ .drivers = &drivers, .payload_size_threshold = 0 },
});
defer env.deinit();
try env.registerWorkflow(Greeting);
try env.registerActivity(Greet);
var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
defer arena_state.deinit();
_ = try env.executeWorkflow(Greeting, .{"stored"}, arena_state.allocator(), null);
try testing.expect(memory.count(io) > 0);
// Make the next stores fail, as an unreachable backend would.
memory.setFailing(io, .{ .store = true });
```

Notes:
- `ExternalStorage.payload_size_threshold` (`converter.default_payload_size_threshold`, 256 KiB): a payload whose protobuf-encoded size, after the codecs, is at or above it is stored. 0 stores every payload. The reference records that size, so the Web UI can show it.
- The codecs run first on the way out and last on the way in: the driver stores what the codecs encoded (encrypted payloads stay encrypted in the store). Outbound storing continues to write plain references (never codec-encoded references), and plain references are never passed to the codecs before retrieval. On the way in, codec-encoded references (marked with metadata `__temporal_external_storage_reference="true"`) are decoded through the configured codecs first, validated as `temporal.api.sdk.v1.ExternalStorageReference`, retrieved from their driver, and the retrieved payload is then decoded through the codecs.
- `drivers[0]` stores every payload. Every driver in the list resolves the references that carry its name, so moving to a new backend means putting its driver first and keeping the old one after it until nothing references it. Driver names must be unique and must not change once payloads are stored under them. `client.Client.init` and `connect` return `error.InvalidOptions`, logged, for an empty list, an empty `name` or `driver_type`, or a repeated name.
- Each payload list a message carries is one `store` call (only when one of its payloads qualifies), and each driver named in a received list is one `retrieve` call. Calls run one after another on the thread that sends or receives the message, never in workflow code; no SDK timeout bounds them, so a driver bounds its own I/O and returns `error.Canceled` when its `io` is canceled. `store` gets the call's `converter.Context` (always carrying the client or worker `namespace`, even when no workflow or activity target is set); `retrieve` gets none, so only the claim decides what is fetched.
- A replayed workflow task encodes its commands again, so a driver is given payloads it already stored and must accept them again.
- An activity's heartbeat details are stored only for the heartbeats the worker sends, at most one per throttle window (see [Heartbeating and cancellation](#heartbeating-and-cancellation)), plus the latest before a failed or canceled attempt's completion; heartbeats in between are never stored. A paused or reset attempt may store its last details twice: once when the worker asks the server whether it was also canceled, and once before its completion. A heartbeat whose details can't be stored is logged as a warning and not sent; the activity is not failed.
- Header fields are never stored: they stay in history as written. A received header field that is a reference, written by another SDK, is resolved.
- Payloads the server keeps in a workflow of its own are never stored, as that workflow's worker has no driver: a schedule's own memo (`schedule.CreateOptions.memo`, and the memo of a schedule update) and a Worker Deployment version's metadata. They are sent inline, after the codecs. The payloads of a schedule's action are stored as any others.
- A failing driver is `error.StorageFailed` from a client call, logged; a store failure happens before the request is sent. A workflow task whose payloads can't be retrieved or stored fails with cause `WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE` and an application failure of type `ExternalStorageError` and is retried, and the workflow never sees a reference. An activity attempt fails with cause `ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE` and a retryable application failure of type `ExternalStorageError`. A Nexus handler answers with an internal handler error.
- Without `external_storage`, references are not looked for: a received reference reaches the payload converter, which fails to decode it.
- The worker reports its drivers' `driver_type`s to the server in its heartbeat.
- `testing.WorkflowReplayer.Options.external_storage` resolves the references in a history fetched by a client without storage.
- The codec server (`converter.codecHandler`) takes `CodecHandlerOptions.external_storage`: `/encode` stores after the codecs and `/decode` resolves both plain and codec-encoded references before them. A decode whose query string holds `preserveStorageRefs=true` leaves both plain and codec-encoded references as they are and decodes only the other payloads, without calling a driver, so tools can show where a payload is stored. Without `external_storage`, `/decode` without `preserveStorageRefs=true` answers 400 for both plain and codec-encoded references.

#### Remote codec client

`converter.RemoteCodec` is a payload codec that has a codec server do the work: it sends each payload list to the server's `/encode` or `/decode` over HTTP and uses the list the server answers with. It is the client side of `converter.codecHandler`, so an application can keep its codecs (and their keys) in one service that its clients, workers, the Web UI and the CLI all call.

<!-- example: converter-remote-codec -->
```zig
var remote = try converter.RemoteCodec.init(gpa, io, .{
    .endpoint = endpoint,
    .headers = &.{.{ .name = "authorization", .value = "Bearer codec-token" }},
    .namespace = "default",
    .timeout = .fromSeconds(5),
});
defer remote.deinit();
const codecs = [_]converter.PayloadCodec{remote.codec()};
const env = try temporal.testing.WorkflowEnvironment.startWithOptions(testing.allocator, io, .{ .codecs = &codecs });
defer env.deinit();
```

Notes:

- Each call is `POST <endpoint>/encode` or `POST <endpoint>/decode` with `content-type: application/json` and a body of ProtoJSON of a `temporal.api.common.v1.Payloads`, `{"payloads":[...]}`; the server answers with the same shape. One trailing `/` of the endpoint is ignored. An empty list makes no request.
- `RemoteCodecOptions`: `endpoint` (an `http://` or `https://` URL, scheme in lower case, with a host name of letters, digits, `-` and `.` or an IPv4 address, not an IPv6 literal, and a path of visible ASCII (percent-encode anything else), and no query or fragment; a user and password in it, of any length, are sent as basic authorization and left out of logs), `headers` sent with every request (such as `authorization`, which replaces the endpoint's basic authorization, or `user-agent`; never logged), `namespace` sent as the `x-namespace` header when not empty, and `timeout` (10 s by default). `init` checks and copies them all and makes no network call; it returns `error.InvalidOptions`, logged naming the option, for a bad endpoint, a timeout that isn't positive, a header name or value that would break the request, a header given twice that may appear once (`authorization`, `user-agent`), or a header the codec sets itself (`content-type`, `content-length`, `transfer-encoding`, `host`, `connection`, `accept-encoding`, `x-namespace`: use `namespace` for the last).
- Every failure is `error.CodecFailed`, logged under the `temporal` scope with the URL and the cause, and the input payloads are never passed through. Only an answer with status 200 succeeds: any other status (redirects are not followed), a body that can't be decoded (a `content-encoding` other than `identity`, `gzip`, `deflate` and `zstd`, or a compressed body that doesn't decompress), a body that isn't a payload list, or a list of another length than was sent fails. A cancel of the calling task returns `error.Canceled`.
- Connections are kept open and reused. A transport failure (connecting, writing, or reading) is retried once at once, on a new connection, since a server may close idle connections without notice: before the retry the codec closes every idle connection it holds. A connection that fails or closes partway through an answer's body, before its `content-length` or last chunk, is a transport failure too. An answer, once its head has arrived, is not retried, even when its body can't be decoded, and neither is a timeout.
- `timeout` bounds a whole call, from connecting to the end of the answer, the retry included, except for looking up the endpoint's host name, which the Io may not be able to cut short (on macOS a lookup runs to its own end); `null` sets no limit. With a timeout, each call runs its request as a concurrent task on the `io` given to `init`, so that Io must be able to start one; when it refuses, the call fails with `error.CodecFailed`. The `io` a codec call is given is not used.
- An `https` endpoint's certificate is checked against the system's trusted certificates, read on the first call, and as of the current time on every call. They are read before that call's request starts, outside its `timeout`, and a cancel of the calling task waits until they are read; when they can't be read the call fails with `error.CodecFailed` and the next call reads them again. A change to the system's trusted certificates is seen after a restart.
- The codec may be used from many threads at once; `gpa` must be thread-safe. Call `deinit` after the clients and workers that use the codec are closed.
- No `converter.Context` is sent: a codec server that needs the namespace gets it from `namespace` or from the endpoint's path.

### Testing

#### Workflow environment

`testing.WorkflowEnvironment` starts a local dev server (downloaded and cached on first use), a client, and a worker on a fresh task queue, so a test can register workflows and activities, swap activities for test doubles, and run workflows to their result.

<!-- example: testing-workflow-environment -->
```zig
fn greetDouble(ctx: *activity.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hi, {s}!", .{name});
}

test "testing: a workflow with a test double for its activity" {
    const env = try WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Greeting);
    try env.registerActivityAs(Greet, greetDouble);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const result = try env.executeWorkflow(Greeting, .{"Ziggy"}, arena.allocator(), null);
    try testing.expectEqualStrings("Hi, Ziggy!", result);
}
```

Notes:

- Every workflow `executeWorkflow` or `getResult` waits for that completes, fails, is canceled, or times out is then replayed from its history, so a test also fails with `error.Nondeterminism`. A terminated run, or any other error, returns before the replay.
- `registerActivityAs` runs a double under the activity's name on the environment's worker; registering the activity as well returns `error.AlreadyRegistered`. For an activity a workflow schedules on another task queue, start a `Worker` on `&env.client` for that queue and call its `registerActivityAs` (see [Activities](#activities)).
- `startWorkflow` returns the run without waiting, for tests that signal, query, or update it before `getResult`.
- `startWorker` starts the environment's worker and waits until it polls, for runs a test starts another way: from `env.client` or from a schedule whose action names `env.task_queue`. It does nothing once the worker runs, and returns `error.NothingRegistered` before anything is registered. Wait for such a run with `getResultByName` (or `getResult`) on `env.client.getWorkflow(...)`, which replays it like any other.
- `createNexusEndpoint` creates a Nexus endpoint on the dev server that routes to a namespace and task queue (the environment's by default), for workflows that call [Nexus operations](#calling-operations-from-workflows); a name that exists returns `error.AlreadyExists`. `testing.createNexusEndpoint(client, name, target)` does the same through any client, for a server without an environment such as a `testing.DevServer`; its target names both the namespace, which must exist on the server, and the task queue.
- `startWithOptions` takes the dev server's options as `dev_server`, a `testing.DevServer.Options`: `extra_args` such as `&.{ "--dynamic-config-value", "limit.historyCount.suggestContinueAsNew=20" }` for a test that needs a server setting, `cli_version`, `search_attributes`, `startup_timeout`, and the rest. The environment registers `custom_search_attributes` as well as `dev_server.search_attributes`, whose names must differ from them. It also takes codecs, a logger, propagators, worker and client interceptors, and metrics. All are borrowed for the environment's life. `startTimeSkippingWithOptions` takes the same options for the [time-skipping test server](#time-skipping), with `test_server` in place of `dev_server`.
- Each start refuses the other server's options: `startWithOptions` with a `test_server`, or `startTimeSkippingWithOptions` with a `dev_server`, that has any field set to something other than its default returns `error.InvalidOptions` before any server starts, with a warning naming the field.
- A server gets 60 s to accept a connection by default, counted from when its process is spawned (a download before that isn't counted). `startup_timeout` in `testing.DevServer.Options` or `testing.TestServer.Options` (and so in `dev_server` or `test_server`) shortens or lengthens that; it must be positive, or the start returns `error.InvalidOptions`. The start can't be canceled while it waits. A start that runs out of time fails with `error.StartFailed`, and the logged message gives the timeout it had and the option that raises it.
- The start functions return `WorkflowEnvironment.StartError`: the server's `testing.DevServer.StartError` (`testing.TestServer.StartError` is the same set), or the client's `client.ConnectError`. `fromClient` returns `error.OutOfMemory` or `error.InvalidOptions`, as `Worker.init` does. The `register*` functions return the error sets of the `Worker` functions they forward to. The remaining operations declare named sets on `WorkflowEnvironment`: `ExecuteWorkflowError` (`executeWorkflow`, `executeWorkflowWithOptions`, `executeWorkflowByName`), `StartWorkflowError` (`startWorkflow`, `startWorkflowByName`, `signalWithStartWorkflow`), `SignalWorkflowError`, `QueryWorkflowError`, `UpdateWorkflowError`, `UpdateWithStartWorkflowError`, `StartWorkerError`, `GetResultError` (`getResult` and its variants), `TimeError` (`sleep`, `now`), and `ReplayRunError` (`replayRun`).

`getResult` and `getResultByName` follow a run's continue-as-new, cron, and retry runs to the last one and replay that run. `getResultWithOptions` and `getResultByNameWithOptions` take `client.WorkflowRun.GetOptions`: with `.follow_runs = false` they wait for the run the handle names alone (for a handle without a run ID, the run that is latest when the call starts) and replay that run, so a run that continued as new is replayed and then returns `error.WorkflowContinuedAsNew`, while a run that failed and was retried, or a cron run that finished, returns its own failure or result: what the workflow code did in that run decides, whatever its retry policy or cron schedule. On the time-skipping test server they unlock time skipping for the wait and have it locked again, as `getResult` does; with `.follow_runs = false` the worker locks it before it sends any command that closes the run, continue-as-new included.

<!-- example: testing-get-result-options -->
```zig
fn chainStep(ctx: *workflow.Context, step: u32) !u32 {
    if (step < 2) return ctx.continueAsNew(ChainStep, .{}, .{step + 1});
    return step;
}

test "testing: stop at the first run of a continue-as-new chain" {
    const env = try WorkflowEnvironment.startTimeSkipping(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(ChainStep);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var run = try env.startWorkflow(ChainStep, .{}, .{0});
    defer run.deinit();
    // Waits for the first run alone, and replays it.
    try testing.expectError(error.WorkflowContinuedAsNew, env.getResultWithOptions(ChainStep, &run, .{ .follow_runs = false }, arena.allocator(), null));
    // Follows the chain to the last run's result, and replays the last run.
    try testing.expectEqual(2, try env.getResult(ChainStep, &run, arena.allocator(), null));
}
```

`WorkflowEnvironment.fromClient` makes an environment on a server the test already runs, such as a shared dev server, one started with special settings, or a staging namespace, through a `client.Client` the test has:

<!-- example: testing-existing-client -->
```zig
test "testing: a workflow environment on the test's own server" {
    var server = try temporal.testing.DevServer.start(testing.allocator, testing.io, .{});
    defer server.stop(testing.io);
    var client = try temporal.client.Client.connect(testing.allocator, testing.io, server.clientOptions());
    defer client.close();

    const env = try WorkflowEnvironment.fromClient(testing.allocator, testing.io, &client);
    defer env.deinit(); // stops the environment's worker; the client and the server stay up
    try env.registerWorkflow(Greeting);
    try env.registerActivityAs(Greet, greetDouble);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const result = try env.executeWorkflow(Greeting, .{"Ziggy"}, arena.allocator(), null);
    try testing.expectEqualStrings("Hi, Ziggy!", result);
}
```

Notes:

- It starts no server and `deinit` stops none: it stops the environment's worker and leaves the server and the client as they were. The environment works through its own client for the same namespace on the client's connection (`Client.forNamespace`), so the two may be closed in either order, and it uses the client's codecs, logger, propagators, interceptors, and metrics.
- Workers, activity test doubles, and workflows behave as on the environment's own dev server, in the client's namespace and on a fresh task queue.
- The environment never skips time, even on a time-skipping test server: `env.sleep` is a real sleep and `env.now()` the wall clock, as on the dev server. Use `startTimeSkipping` for time skipping.
- `env.server` is `.existing`. Whatever the test relies on that `start` sets up on its own dev server, such as `testing.custom_search_attributes` or extra dev server arguments, the test's server must have.

#### Time skipping

`WorkflowEnvironment.startTimeSkipping` uses the time-skipping test server: while a test waits for a result, time jumps ahead whenever every workflow is waiting on a timer.

<!-- example: testing-time-skipping -->
```zig
fn reminder(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    try ctx.io().sleep(.fromSeconds(std.time.s_per_day), .awake);
    return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
}

test "testing: a day-long timer fires at once" {
    const env = try WorkflowEnvironment.startTimeSkipping(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Reminder);
    try env.registerActivity(Greet);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const start = try env.now();
    _ = try env.executeWorkflow(Reminder, .{"Ziggy"}, arena.allocator(), null);
    try testing.expect(start.durationTo(try env.now()).nanoseconds >= std.time.ns_per_day);
}
```

Notes:

- Time moves at wall-clock speed except during `executeWorkflow`, `getResult`, and `env.sleep`.
- Signals, queries, and updates leave time locked, so a workflow waiting for one doesn't skip to its timeout.
- `env.now()` is the server's time, skipped time included.
- The environment's worker locks time before it sends the completion that closes the awaited run, so no timer fires between a run closing and `getResult` (or `executeWorkflow`) returning: a parent's hourly cron child has no run after its parent's close, and `env.now()` is the close time plus the real time the read took. That covers a run awaited with `.follow_runs = false`, whatever its closing command, and the last run of a followed chain when the worker's completion surely ends it: it completes or fails without a cron schedule (and fails without a retry policy), or is canceled. When the run the handle names has already closed as `getResult` begins, it is read without unlocking time at all if the environment's worker closed it as above, or, whoever closed it, if any close ends the wait (`.follow_runs = false`) or it was terminated or canceled. Time may also skip in rarer cases: when the server turned down a closing completion of the run, when a query of the closed run failed or its replay did, and when more than 32 other runs closed between the run's close and `getResult`. Time is never kept locked while the awaited run, or a run of the chain it follows, is still open.
- Otherwise time is locked again only after the close has been read, and the server may skip on to its next pending timers in between, which may be years later: for a run the worker doesn't close (terminated, timed out, completed by another worker), a followed chain whose workflow has a cron schedule or fails with a retry policy, and any run that closes while another `getResult` of the environment is still waiting. Those timers include ones the run itself left behind, such as an `awaitTimeout` timeout canceled when its condition came true, and the timers and default run timeouts of other open runs. Then `env.now()` is only no earlier than the close; for the close time, read `close_time` from `env.client.describeWorkflow(arena, run.id, run.run_id)`, or `ctx.now()` inside the workflow.
- `getResult` can wait on several runs from several tasks at once: time skips until every wait has finished or its run has closed, so a run that closes before the others returns with time still skipping.
- The time-skipping server doesn't apply a parent-close policy, so a child of a closed run, cron or not, keeps running and runs again on every later time skip (`env.sleep`, a later `getResult` or `executeWorkflow`); the dev server does apply the policy. A test that counts a child's runs counts those up to its parent's close, which the child's history shows, or ends the child itself through `env.client`.
- The test server is downloaded once and cached. By default it's the newest release the SDK's own tests pass with (v1.41.1 in this release), not sdk-core's choice, because a new release reaches every machine without a cached copy at once: v1.41.0 never delivers a workflow task that carries an update, so a test that sends one, or uses update-with-start, waits forever. Choose another with `.@"test-server-version" = "v1.40.0"` in the SDK's `b.dependency` arguments (spelled as the build option is: Zig only logs an argument the SDK doesn't declare, such as `.test_server_version`, and builds on without it) (`"default"` for the release sdk-core picks, usually the newest), or for a single server with `testing.TestServer.Options.version`.

`WorkflowEnvironment.startTimeSkippingWithOptions` takes the test server's options as `test_server`, a `testing.TestServer.Options` (`version`, `existing_path`, `port`, `extra_args`, `startup_timeout`), and the client options `startWithOptions` takes: codecs, the failure attribute encoding, a logger, propagators, worker and client interceptors, and metrics, which the worker and the replay of each finished run use too:

<!-- example: testing-time-skipping-options -->
```zig
/// Counts the workflow runs it sees start, on the worker and in replays.
const CountRuns = struct {
    runs: std.atomic.Value(u32) = .init(0),

    pub fn interceptWorkflow(c: *CountRuns, _: *workflow.Context) error{OutOfMemory}!temporal.interceptor.Workflow {
        _ = c.runs.fetchAdd(1, .monotonic);
        return .{};
    }
};

test "testing: time skipping with a codec and a worker interceptor" {
    const zlib: temporal.converter.ZlibCodec = .{};
    const codecs = [_]temporal.converter.PayloadCodec{zlib.codec()};
    var counter: CountRuns = .{};
    const interceptors = [_]temporal.interceptor.Worker{.from(CountRuns, &counter)};
    const env = try WorkflowEnvironment.startTimeSkippingWithOptions(testing.allocator, testing.io, .{
        .codecs = &codecs,
        .worker_interceptors = &interceptors,
    });
    defer env.deinit();
    try env.registerWorkflow(Reminder);
    try env.registerActivity(Greet);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const result = try env.executeWorkflow(Reminder, .{"Ziggy"}, arena.allocator(), null);
    try testing.expectEqualStrings("Hello, Ziggy!", result);
    // Once on the worker, once in the replay that checks the run's history.
    try testing.expectEqual(2, counter.runs.load(.monotonic));
}
```

Notes:

- `dev_server` applies only to the dev server: one with any field other than its default returns `error.InvalidOptions` before any server starts.
- `test_server.extra_args` are appended to the test server's command line after its port. The environment relies on the server starting with time locked, so don't pass `--enable-time-skipping`: with it, time skips whenever every workflow waits on a timer, not only while the test waits on a result.
- The options are borrowed for the environment's life.

#### Time skipping v2 (experimental)

Time Skipping v2 gives each workflow execution and schedule its own virtual clock on a local dev server started with `--enable-time-skipping` (`testing.DevServer.time_skipping_cli_version`, `testing.DevServer.time_skipping_args`). Unlike [Time skipping](#time-skipping) (v1), there is no global server clock: `env.now()` and `env.sleep()` stay wall-clock time, while each execution's virtual clock advances independently when no in-flight work is pending.

`WorkflowEnvironment.startTimeSkippingV2` starts a dev server with Time Skipping v2 enabled and installs a `testing.TimeSkippingInterceptor` that defaults new workflows to auto-skipping (`.{ .enabled = true }`). Use `env.timeSkipper()` to inspect or advance an execution's virtual clock, and pass `.time_skipping_config = .{ .enabled = false }` on a workflow start to opt out and step it explicitly:

<!-- example: testing-time-skipping-v2 -->
```zig
const StageQuery = workflow.QueryDef("stage", fn () []const u8);
const ConfirmSignal = workflow.SignalDef("confirm", fn () void);

const StagedReminder = struct {
    stage: []const u8 = "waiting-timer",
    confirmed: bool = false,

    pub const queries = .{ .currentStage = StageQuery };
    pub const signals = .{ .confirm = ConfirmSignal };

    pub fn currentStage(self: *StagedReminder) []const u8 {
        return self.stage;
    }

    pub fn confirm(self: *StagedReminder) void {
        self.confirmed = true;
    }

    fn isConfirmed(self: *StagedReminder) bool {
        return self.confirmed;
    }

    pub fn run(self: *StagedReminder, ctx: *workflow.Context) ![]const u8 {
        try ctx.io().sleep(.fromSeconds(std.time.s_per_day), .awake);
        self.stage = "awaiting-confirm";
        try ctx.await(self, isConfirmed);
        return "confirmed";
    }
};
const StagedReminderDef = workflow.Def("staged_reminder", StagedReminder);

test "testing: time skipping v2 auto-skips and fast-forwards workflows" {
    const env = try WorkflowEnvironment.startTimeSkippingV2(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Reminder);
    try env.registerActivity(Greet);
    try env.registerWorkflow(StagedReminderDef);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Auto-skipping is enabled by default on v2 environments.
    const wall_before = std.Io.Clock.real.now(testing.io);
    var auto_run = try env.startWorkflow(Reminder, .{}, .{"Ziggy"});
    defer auto_run.deinit();
    const greeting_result = try env.getResult(Reminder, &auto_run, a, null);
    try testing.expectEqualStrings("Hello, Ziggy!", greeting_result);

    const auto_info = (try env.timeSkipper().workflowInfo(a, auto_run.id, auto_run.run_id)).?;
    try testing.expect(wall_before.durationTo(auto_info.current_time.?).nanoseconds >= 23 * std.time.ns_per_hour);

    // Opt out per execution, inspect state, then step virtual time explicitly.
    var paused = try env.startWorkflow(StagedReminderDef, .{
        .time_skipping_config = .{ .enabled = false },
    }, .{});
    defer paused.deinit();
    try testing.expectEqualStrings("waiting-timer", try env.queryWorkflow(StageQuery, a, paused.id, .{}));

    const ff = try env.timeSkipper().fastForwardWorkflow(a, paused.id, paused.run_id, .fromSeconds(std.time.s_per_day + 60), .{}, null);
    try testing.expect(ff.has_completed);
    try testing.expectEqualStrings("awaiting-confirm", try env.queryWorkflow(StageQuery, a, paused.id, .{}));

    try env.signalWorkflow(ConfirmSignal, paused.id, .{});
    try testing.expectEqualStrings("confirmed", try env.getResult(StagedReminderDef, &paused, a, null));
}
```

Schedules on a v2 environment also have per-schedule virtual clocks and are stepped with `env.timeSkipper().fastForwardSchedule` and inspected with `env.timeSkipper().scheduleInfo`:

<!-- example: testing-time-skipping-v2-schedule -->
```zig
fn scheduledTick(ctx: *workflow.Context) !i64 {
    return @intCast(ctx.now().nanoseconds);
}
const ScheduledTick = workflow.Def("scheduled_tick", scheduledTick);

test "testing: time skipping v2 fast-forwards a schedule" {
    const env = try WorkflowEnvironment.startTimeSkippingV2(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(ScheduledTick);
    try env.startWorker();

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const intervals = [_]temporal.schedule.Interval{.{ .every = .fromSeconds(std.time.s_per_hour) }};
    var handle = try env.client.createSchedule("hourly-tick", .{
        .schedule = .{
            .action = try temporal.schedule.startWorkflow(a, ScheduledTick, .{}, .{
                .id = "tick",
                .task_queue = env.task_queue,
            }),
            .spec = .{ .intervals = &intervals },
            .policies = .{ .overlap = .allow_all },
        },
        .time_skipping_config = .{ .enabled = false },
    });
    defer handle.deinit();
    defer handle.delete() catch {};

    const before = (try env.timeSkipper().scheduleInfo(a, "hourly-tick")).?.current_time.?;
    const ff = try env.timeSkipper().fastForwardSchedule(a, "hourly-tick", .fromSeconds(3 * std.time.s_per_hour + 60), .{}, null);
    try testing.expect(ff.has_completed);

    const after = (try env.timeSkipper().scheduleInfo(a, "hourly-tick")).?;
    try testing.expect(before.durationTo(after.current_time.?).nanoseconds >= 3 * std.time.ns_per_hour);
    const desc = try handle.describe(a);
    try testing.expect(desc.info.action_count >= 3);
}
```

Notes:

- `WorkflowEnvironment.startTimeSkippingV2WithOptions` takes `dev_server` (`testing.DevServer.Options`) and the client options `startWithOptions` takes (codecs, external storage, failure attribute encoding, failure converter, logger, propagators, worker and client interceptors, and metrics). When `dev_server.existing_path` is empty and `dev_server.cli_version` is `"default"`, it defaults `cli_version` to `testing.DevServer.time_skipping_cli_version`; it appends `testing.DevServer.time_skipping_args` (`--enable-time-skipping`) unless already present in `dev_server.extra_args`. Caller `interceptors` run after the environment's `TimeSkippingInterceptor`. Passing any non-default field in `test_server` returns `error.InvalidOptions` before any server starts.
- `env.setAutoTimeSkipping(bool)` toggles default `.{ .enabled = true }` stamping for subsequent workflow starts on a v2 environment (it is a no-op on environments not started with `startTimeSkippingV2` or `startTimeSkippingV2WithOptions`). `env.timeSkipper()` returns a non-owning `testing.TimeSkipper` bound to `&env.client` and works on any `WorkflowEnvironment`, including `start` and `fromClient`.
- Configure Time Skipping v2 per execution or schedule with `TimeSkippingConfig` (re-exported on both `client` and `testing`: `enabled`, `fast_forward_config`, `disable_propagation`, `max_session_skip_count`):
  - At creation: `StartWorkflowOptions.time_skipping_config` (including `signalWithStartWorkflow` and `updateWithStartWorkflow`) and `schedule.CreateOptions.time_skipping_config`. Temporal rejects an enabled schedule config without a bounded `fast_forward_config`, so the default auto-skip interceptor leaves `CreateSchedule` unstamped when `enabled` is true with `fast_forward_config == null`; drive schedules with `fastForwardSchedule` or pass an explicit bounded `fast_forward_config`.
  - Dynamically: `Client.updateWorkflowExecutionOptions` (`WorkflowExecutionOptionsChanges.time_skipping_config`, also supported in `ResetOptions.post_reset_operations`) for workflows, and `ScheduleHandle.setTimeSkippingConfig` for schedules. Updating `max_session_skip_count` resets `current_session_skip_count`.
  - Inspection: `WorkflowDescription.time_skipping_info` (from `Client.describeWorkflow`), `schedule.Info.time_skipping_info` (from `ScheduleHandle.describe`), or the helpers `TimeSkipper.workflowInfo(arena, workflow_id, run_id)` and `TimeSkipper.scheduleInfo(arena, schedule_id)`. `TimeSkippingInfo` reports `current_time`, `effective_config`, `fast_forward_info` (`TimeSkippingFastForwardInfo`: `fast_forward_duration`, `fast_forward_id`, `target_time`, `has_completed`), and `current_session_skip_count`.
- `testing.TimeSkipper` and `testing.TimeSkippingInterceptor` work directly with any `Client` or `DevServer`, without a `WorkflowEnvironment`: start a `testing.DevServer` with `.cli_version = testing.DevServer.time_skipping_cli_version` and `.extra_args = &testing.DevServer.time_skipping_args`, wrap a client with `testing.TimeSkipper.init(&client)` (non-owning; no `deinit`), and optionally install `var ic = testing.TimeSkippingInterceptor.init(.{ .enabled = true });` via `client.Options.interceptors` (`ic.interceptor()`, toggled thread-safely with `ic.setEnabled(bool)` and `ic.isEnabled()`). The interceptor stamps unset `time_skipping_config` fields on outgoing workflow start, signal-with-start, update-with-start, and (when disabled or bounded) create-schedule requests without overwriting caller-supplied configs.
- `TimeSkipper.fastForwardWorkflow` updates the execution with a bounded `FastForwardConfig` (generating a UUID v4 when `fast_forward_id` is empty) and long-polls `PollWorkflowExecutionTimeSkipping` across poll timeouts (following continue-as-new, retry, and cron chains via an empty `run_id`) until completion; `pollWorkflowFastForward` polls an existing fast-forward ID. `fastForwardSchedule` patches the schedule and polls `DescribeSchedule` at `poll_interval` (default 50 ms); `pollScheduleFastForward` polls an existing schedule fast-forward ID.
- Pass `var failure: ?testing.TimeSkipper.FastForwardFailure = null;` as `&failure` to `fastForwardWorkflow`, `pollWorkflowFastForward`, `fastForwardSchedule`, or `pollScheduleFastForward` to inspect why a fast-forward did not complete on `error.FastForwardFailed`: `failure` carries `kind` (`.failed`, `.interrupted`, `.superseded`, `.stopped_early`), an actionable `reason`, and the latest `info` (`?TimeSkippingFastForwardInfo`), all allocated in the caller's `arena`. When `options.timeout` expires before the fast-forward finishes, the call returns `error.TimedOut` with `failure` left `null`. When you pass `null` instead of `&failure`, `error.FastForwardFailed` logs the kind and reason at warn level.

#### Activity environment

`testing.ActivityEnvironment` calls an activity function directly with a test context, without a server.

<!-- example: testing-activity-environment -->
```zig
test "testing: an activity on its own" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var env: ActivityEnvironment = .init(testing.io);

    const result = try env.executeActivity(Greet, .{"Ziggy"}, arena.allocator());
    try testing.expectEqualStrings("Hello, Ziggy!", result);
    // A failure the activity describes with `ctx.fail` returns its error.
    try testing.expectError(error.ApplicationFailure, env.executeActivity(Greet, .{""}, arena.allocator()));
}
```

Notes:

- The result comes from the arena passed in; the failure a `ctx.fail` call describes isn't exposed.
- Set `info`, `heartbeat_details`, `on_heartbeat`, `client`, `metrics`, and `logger` (such as a [`LogRecorder`](#log-recorder)'s sink) to control what the activity sees; `info.activity_type` is always the activity's name, or the type a dynamic call names. Its timeouts and `retry_policy` start out null and its `priority` zero.
- Set `header` (built with `converter.HeaderWriter`) to give the activity the header it was "scheduled with", which `ctx.headers()` returns, and `propagators` to extract values from it before each call, as a worker runs its client's propagators: what they extract is `ctx.propagated()`. A field that doesn't decode is logged at warn and skipped, as on a worker; a propagator that runs out of memory makes the call return `error.OutOfMemory` before the activity runs. Both are borrowed.
- `executeDynamicActivity(AnyActivity, "charge", .{ order_id, amount }, arena)` runs a dynamic activity (`activity.DynamicDef`) as the activity type `"charge"`, which `ctx.info().activity_type` returns. It encodes the argument tuple as a worker's caller would, with the converter context `ctx.converterContext()` returns, and hands the payloads over as `converter.EncodedValues`; the typed result comes from the arena. `executeDynamicActivityWith` takes the receiver of a method form. Heartbeats, `cancel` and `stopWorker` work as for `executeActivity`.
- `executeActivity` takes the environment by pointer (`var env`) and runs the activity on a task of its own while it waits; canceling the calling task cancels the activity, without a `cancelReason`. `executeActivity` and `executeActivityWith` return `ActivityEnvironment.ExecuteActivityError(Activity)`, and `executeDynamicActivity` and `executeDynamicActivityWith` return `ActivityEnvironment.ExecuteDynamicActivityError(Dynamic)`: `error.OutOfMemory` from environment setup merged with the activity function's own error set.

`cancel(reason)` cancels the running activity as a worker does, and `stopWorker()` fires the worker-stop signal:

<!-- example: testing-activity-cancel -->
```zig
var waiting: std.Io.Event = .unset;

fn waitForever(ctx: *activity.Context) ![]const u8 {
    waiting.set(ctx.io());
    ctx.io().sleep(.fromSeconds(3600), .awake) catch |err| {
        const reason = ctx.cancelReason() orelse return err;
        return @tagName(reason); // a cancel the activity reports as a result, for the test
    };
    return "slept";
}
const WaitForever = activity.Def("wait_forever", waitForever);

fn runWaitForever(env: *ActivityEnvironment, arena: std.mem.Allocator) ![]const u8 {
    return env.executeActivity(WaitForever, .{}, arena);
}

test "testing: an activity sees a cancel and the worker stopping" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var env: ActivityEnvironment = .init(testing.io);
    env.info.heartbeat_timeout = .fromSeconds(5); // the new Info fields start out null or zero

    var running = try testing.io.concurrent(runWaitForever, .{ &env, arena.allocator() });
    try waiting.wait(testing.io);
    env.cancel(.timed_out); // as the worker cancels it: the next wait returns error.Canceled
    try testing.expectEqualStrings("timed_out", try running.await(testing.io));

    env.stopWorker(); // this and later activities see ctx.isWorkerStopping()
    try testing.expect(try env.executeActivity(activity.Def("stopping", isStopping), .{}, arena.allocator()));
}

fn isStopping(ctx: *activity.Context) !bool {
    try ctx.waitForWorkerStop(); // returns at once: the worker is already stopping
    return ctx.isWorkerStopping();
}
```

Notes:

- `cancel` reaches the activities running at the time, from any thread; with none running it does nothing. It sets `ctx.cancellationDetails()` to `activity.CancellationDetails.fromReason(reason)`. An activity already canceled keeps its first reason and details.
- `cancelWithDetails(reason, details)` is the same with explicit `activity.CancellationDetails`, for testing combined flags such as `paused` and `reset` reported together.
- After `stopWorker`, every activity the environment runs, now or later, sees `isWorkerStopping()` true.

Set `logger` to a `log.Sink`, such as a [`testing.LogRecorder`](#log-recorder)'s, to read or silence what the activity logs through `ctx.logger()`:

<!-- example: testing-activity-logger -->
```zig
fn charge(ctx: *activity.Context, amount: u32) !void {
    ctx.logger().info("charging", .{ .amount = amount });
    ctx.logger().err("card declined", .{ .amount = amount }); // through std.log, this fails the test
}

test "testing: read what an activity logs" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    var env: ActivityEnvironment = .init(testing.io);
    env.logger = recorder.sink();
    env.info.activity_id = "charge-1";

    try env.executeActivity(activity.Def("charge", charge), .{@as(u32, 10)}, arena.allocator());
    const records = try recorder.records(arena.allocator());
    try testing.expectEqual(2, records.len);
    try testing.expectEqual(.info, records[0].level);
    try testing.expectEqual(1, recorder.count(.err, "card declined"));
    try testing.expectEqualStrings("charge-1", records[1].get("ActivityID").?);
}
```

Notes:

- Each record carries the context fields a worker adds: `ActivityID`, `ActivityType`, and `Attempt`, then `WorkflowType`, `WorkflowID`, and `RunID` when `info.workflow_id` isn't empty, all taken from `info`.
- Without `logger`, the activity logs to `std.log` with no context fields, where an error-level message fails the Zig test that runs it.
- The sink is borrowed and must outlive the activities it receives records from. It is called from the activity's task, so it must be thread-safe, and the message and fields are only valid during the call. `LogRecorder` is thread-safe and copies them.

#### Replaying histories

`testing.WorkflowReplayer` replays recorded histories against current workflow code to catch changes that would break running workflows.

<!-- example: testing-replay -->
```zig
const history = try env.client.fetchHistory(arena.allocator(), run.id, run.run_id);
var replayer: WorkflowReplayer = .init(testing.allocator, testing.io);
defer replayer.deinit();
try replayer.registerWorkflow(Greeting);
try replayer.replayHistory(history);

// ChangedGreeting is registered as "greeting" but no longer calls its activity.
var changed: WorkflowReplayer = .init(testing.allocator, testing.io);
defer changed.deinit();
try changed.registerWorkflow(ChangedGreeting);
try testing.expectError(error.Nondeterminism, changed.replayHistory(history));
```

Notes:

- `replayHistoryJson` and `replayHistoryFromJsonFile` read histories exported by the Temporal CLI or Web UI; `replayHistoryFromJsonFile` returns `WorkflowReplayer.ReplayFileError` (`std.Io.Dir.ReadFileAllocError || WorkflowReplayer.ReplayError`).
- `replayHistories` replays many histories and returns a result for each instead of stopping at the first failure; its error set is `WorkflowReplayer.ReplayHistoriesError(@TypeOf(histories))` (`error{ OutOfMemory, ReplayFailed }` for a slice, merged with `next`'s error set for an iterator).
- `replayListedWorkflows(arena, client, query)` replays every run a visibility query lists, such as `WorkflowType='greeting' AND ExecutionStatus='Completed'`, through one replay worker. It pages through the listing and fetches each run's history itself, and returns a result per run with its workflow ID, run ID, and any error and message; a listing or fetch failure ends the batch with an error. Only the results are allocated from `arena`; the histories are fetched one at a time into memory the call reuses and frees, so a batch holds the results, one listing page, and about twice the largest single history. A run with no workflow task yet, such as a cron run waiting for its next fire, gets a clean result.
- Set `workflow_id` and `initWithOptions` to the original values when the workflow's commands depend on them.
- `Options.logger` takes a `log.Sink` for the replayer's own lines (such as "replay failed: ...") and the replayed workflows' loggers; the default is `std.log`. Every task of a replay replays, so `ctx.logger()` writes nothing unless `Options.log_during_replay` is also set.
- `Options.metrics` takes `metrics.Options`, as `client.Options.metrics` does: sdk-core's metrics of the replay worker and what replayed workflows record through `ctx.metrics()` go to its exporter. `ctx.metrics()` records during replay here, although a worker's doesn't. With a custom handler, the replayer's allocator must be thread-safe. A runtime that can't be created with it (a bad option, a Prometheus address in use) fails the replay with `error.ReplayFailed`, logged through `Options.logger`.

#### Log recorder

Workflow and activity loggers write to `std.log` by default, and Zig's test runner fails a test that logs at error level through `std.log`, even when the test's own checks pass. A test of a workflow or activity that logs an error on purpose gives the environment a `testing.LogRecorder`'s sink instead; the recorder keeps a copy of every record for the test to check:

<!-- example: testing-log-recorder -->
```zig
fn checkout(ctx: *workflow.Context, order: u32) ![]const u8 {
    ctx.logger().err("payment declined", .{ .order = order }); // through std.log, this fails the test
    return "declined";
}
const Checkout = workflow.Def("checkout", checkout);

test "testing: a workflow that logs an error" {
    // Declared before the environment, so it outlives it.
    var recorder: LogRecorder = .init(testing.allocator, testing.io);
    defer recorder.deinit();
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{ .logger = recorder.sink() });
    defer env.deinit();
    try env.registerWorkflow(Checkout);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualStrings("declined", try env.executeWorkflow(Checkout, .{7}, arena.allocator(), null));
    // Once, though getResult replayed the run: a workflow's logger is silent during replay.
    try testing.expectEqual(1, recorder.count(.err, "payment declined"));
    for (try recorder.records(arena.allocator())) |rec| {
        if (rec.level == .err) try testing.expectEqualStrings("checkout", rec.get("WorkflowType").?);
    }
}
```

Notes:

- `WorkflowEnvironment.startWithOptions` and `startTimeSkippingWithOptions` take the sink as `.logger`; it receives the worker's workflow and activity logs and sdk-core's logs. `ActivityEnvironment` takes it as `env.logger`.
- `records(arena)` returns the records so far, oldest first, each with its `level`, `message`, and `fields`: the call's fields, then the logger's context fields such as `WorkflowType`, `WorkflowID`, and `RunID`. `rec.get(key)` returns a field's value. The slice comes from `arena`; the strings are the recorder's and stay valid until `deinit`.
- `count(level, message)` counts the records with that level and exactly that message.
- A workflow's logger is silent while the workflow replays, so a message logged once is recorded once, although `getResult` replays the run.
- The recorder is thread-safe: workflows, activities, and sdk-core log from threads of their own. It is borrowed, so declare it before the environment and `deinit` it after; it must not move once `sink()` was called. A record it can't copy for lack of memory is dropped whole and counted in `dropped`.
- The SDK's own lines from the client and worker, such as a worker's poll or shutdown failures, also go to the environment's sink. Lines from the test servers and the environment itself, such as a lost time-skipping lock, go to `std.log`, so an error among them still fails the test that causes it.

#### Metrics recorder

A test that checks what a workflow or activity records gives the environment a `testing.MetricsRecorder`'s handler; the recorder keeps every metric created through it and every value recorded, for the test to read back:

<!-- example: testing-metrics-recorder -->
```zig
fn ship(ctx: *workflow.Context, items: u32) !u32 {
    const shipped = try ctx.metrics().counter("orders_shipped", .{ .description = "Orders shipped" });
    defer shipped.deinit();
    shipped.add(1, .{ .carrier = "zigpost" });
    return items;
}
const Ship = workflow.Def("ship", ship);

test "testing: check what a workflow records" {
    // Declared before the environment, so it outlives it.
    var recorder: MetricsRecorder = .init(testing.allocator);
    defer recorder.deinit();
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .metrics = .{ .exporter = .{ .custom = recorder.handler() } },
    });
    defer env.deinit();
    try env.registerWorkflow(Ship);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqual(3, try env.executeWorkflow(Ship, .{3}, arena.allocator(), null));
    // Once, though getResult replayed the run: a replaying workflow records nothing.
    const shipped = try recorder.recordsOf(arena.allocator(), "orders_shipped");
    try testing.expectEqual(1, shipped.len);
    try testing.expectEqual(temporal.metrics.Value{ .unsigned = 1 }, shipped[0].value);
    try testing.expectEqualStrings("zigpost", shipped[0].get("carrier").?.string);
    try testing.expectEqualStrings("ship", shipped[0].get("workflow_type").?.string);
    // sdk-core's own metrics arrive too, with the default `temporal_` prefix.
    try testing.expect(recorder.hasMetric("temporal_workflow_completed"));
}
```

Notes:

- `WorkflowEnvironment.startWithOptions` and `startTimeSkippingWithOptions` take the handler as `.metrics = .{ .exporter = .{ .custom = recorder.handler() } }`, and so does `client.Options.metrics`; it receives the workflow's, the activity's, and sdk-core's metrics. `ActivityEnvironment` takes it as `env.metrics = recorder.handler()`.
- `recordsOf(arena, name)` returns the values recorded to the metric named `name`, oldest first. Each record has `metric.definition` (name, description, unit, kind), `value`, and `attributes`, flattened with later keys replacing earlier ones; `rec.get(key)` returns an attribute's `metrics.AttributeValue` or null. The slice comes from `arena`; what it points to is the recorder's and stays valid until `deinit`.
- `hasMetric(name)` says whether a metric with that name was created, whether or not anything was recorded to it.
- A replaying workflow records nothing, so a value recorded once is kept once, although `getResult` replays the run.
- The recorder is thread-safe: sdk-core records from threads of its own. It is borrowed, so declare it before the environment or client and `deinit` it after closing them, since closing frees the core's metric handles into it. It must not move once `handler()` was called, and every copy of the handler shares the one recorder.

### Observability

#### Logging

`ctx.logger()` returns a `log.Logger` that takes a message and a struct of fields and adds the workflow's or activity's context fields. Records go to a `log.Sink`, by default `std.log` under the `temporal` scope; set another with `client.Options.logger` or `worker.Options.logger`.

<!-- example: observability-logging -->
```zig
/// A `LineSink`'s log function: records arrive from many threads at once.
fn recordLine(ptr: ?*anyopaque, level: log.Level, message: []const u8, fields: []const log.Field) void {
    const s: *LineSink = @ptrCast(@alignCast(ptr.?));
    s.mutex.lockUncancelable(s.io);
    defer s.mutex.unlock(s.io);
    var line: std.Io.Writer.Allocating = .init(s.arena);
    line.writer.print("{t} {s}", .{ level, message }) catch return;
    for (fields) |f| line.writer.print(" {s}={s}", .{ f.key, f.value }) catch return;
    s.lines.append(s.arena, line.written()) catch return;
}

fn greeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const logger = try ctx.logger().with(ctx.allocator(), .{ .customer = name });
    logger.info("greeting started", .{});
    const result = try ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
    logger.info("greeting done", .{ .result = result });
    return result;
}
```

Notes:

- A sink is called concurrently from workflow, activity, and sdk-core threads and must outlive its clients and workers.
- A workflow's logger drops records while it replays history, and while its run is evicted from the worker's cache (its code unwinding with `error.Canceled` after the worker stops or drops the run, though nothing failed), unless `worker.Options.log_during_replay` is set. The SDK's own warning about coroutines that did not exit at eviction is not silenced by eviction: it follows the replay rule only, so it is dropped when the run's last activation replayed, unless `worker.Options.log_during_replay` is set.
- `Logger.with` allocates from the arena it is given: in a workflow, build the logger once.
- The SDK's own lines go to the same sink: everything the client and worker log (connection, option and RPC failures, poll and shutdown failures, a failing workflow task, the "Started Worker", "Stopped Worker" and "Worker received a stop signal, shutting down" records) goes to the client's sink, or to the worker's for a worker's lines, and `testing.WorkflowReplayer`'s go to its `Options.logger`. The lifecycle records carry their values as fields (`Namespace`, `TaskQueue`); the other lines arrive as a finished message, cut at `log.max_print_len` bytes for a sink other than the default (on a whole UTF-8 sequence and a whole escape). With the default sink each line reads as before. Lines logged before any client or option exists (`client.loadOptions`), and those of propagators, schedules, search attributes, payload converters and codecs, and the test servers, still go to `std.log`.
- A worker logs each workflow run it evicts from its cache, with `run_id`, `reason`, `message`, and, for a run it had cached, `workflow_id` and `workflow_type`: at error for nondeterminism or a fatal core error, at warn when fetching history failed, and at debug for routine cache evictions.

#### Metrics

Set `client.Options.metrics` to export metrics to Prometheus, an OpenTelemetry collector, or a custom `metrics.Handler`. Workers on the client export sdk-core's metrics through it, and code records its own through `ctx.metrics()` or `client.metrics()`.

<!-- example: observability-metrics -->
```zig
fn countedGreeting(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const greetings = try ctx.metrics().counter("greetings", .{ .description = "Greetings requested" });
    defer greetings.deinit();
    greetings.add(1, .{ .language = "en" });
    return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
}

// Serve metrics at http://<address>/metrics for Prometheus, or push them to a collector.
fn prometheusMetrics(address: []const u8) temporal.metrics.Options {
    return .{ .exporter = .{ .prometheus = .{ .bind_address = address } }, .global_tags = &.{.{ .key = "app", .value = "greetings" }} };
}
const otel_metrics: temporal.metrics.Options = .{ .exporter = .{ .opentelemetry = .{ .url = "http://localhost:4317" } } };
```

Notes:

- Free each instrument with `deinit` before its handler. Recording returns no error: a value whose attributes can't be allocated, or whose attributes the handler refuses, is dropped.
- A client's handler (`client.metrics()`, and `ctx.metrics()` on its workers) refuses a metric name, description or unit, an attribute key, or a string attribute value that isn't valid UTF-8, before it reaches sdk-core: the `Handler` functions that create an instrument, and `Handler.with`, return `error.InvalidArgument` (in `metrics.Error`), and a record with such an attribute is dropped. A custom `metrics.VTable`'s `newMetric` and `newAttributes` may return `error.InvalidArgument` for strings they refuse; one that returns only `error.OutOfMemory` needs no change.
- A workflow's handler adds `namespace`, `task_queue`, and `workflow_type` and records nothing during replay; an activity's also adds `activity_type`. A standalone activity (`Client.executeActivity`) has no workflow, so its handler has no `workflow_type`.
- `global_tags` are added to every metric, sdk-core's included. With a custom handler the SDK adds them as string attributes first in each attribute set the handler receives without a base, and a metric's own attribute of the same key replaces the tag.
- An outbound interceptor's `metrics` entry (`interceptor.WorkflowOutbound.metrics`, and the `ActivityOutbound` and `NexusOperationOutbound` ones) is called on every `ctx.metrics()` and returns the handler the call gets, for example one from `next.metrics(input).with(...)`. The interceptor owns a handler it makes that way: make it once and free it with `deinit` when the run, attempt or request ends, for example with a `defer` in its inbound `executeWorkflow` or `execute`.
- Without an exporter, every handler is `Handler.noop`.

#### Interceptors

An `interceptor.Worker` hands out each workflow run's `WorkflowInbound` and `WorkflowOutbound` interceptors, each activity attempt's `ActivityInbound` and `ActivityOutbound`, and each Nexus request's `NexusOperationInbound` and `NexusOperationOutbound`. An `interceptor.Client` wraps every request a client sends, except `Client.checkHealth`. Install them with `worker.Options.interceptors`, `client.Options.worker_interceptors`, and `client.Options.interceptors`.

<!-- example: observability-interceptors -->
```zig
/// Logs each activity a workflow schedules.
const ActivityAudit = struct {
    pub fn interceptWorkflow(_: *ActivityAudit, ctx: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        const run = try ctx.allocator().create(Scheduling);
        run.* = .{ .ctx = ctx };
        return .{ .outbound = interceptor.WorkflowOutbound.from(Scheduling, run) };
    }
};
const Scheduling = struct {
    ctx: *workflow.Context,
    pub fn executeActivity(s: *Scheduling, input: interceptor.ActivityInput, next: interceptor.WorkflowOutbound.Next) workflow.ActivityFuture(Payload) {
        s.ctx.logger().info("scheduling activity", .{ .activity = input.activity_type });
        return next.executeActivity(input);
    }
};
```

Notes:

- `from(T, impl)` builds any of them from the methods `T` declares; the others pass the call through to `next`. Activity interceptors come from `interceptActivity` the same way.
- Workflow interceptors run as part of the workflow, again on replay, and follow the workflow rules. Query and update-validation interceptors run outside any coroutine, like their handlers, and must not block or change state.
- `WorkflowOutbound.patched` sees every `ctx.patched` and `ctx.deprecatePatch` call as an `interceptor.PatchInput` (the patch ID, and `deprecated` for `deprecatePatch`) and returns what `ctx.patched` returns; `ctx.getVersion` doesn't call it. Changing the ID, or answering without calling `next`, is a nondeterministic change for histories recorded without it.
- `handleSignal` and `executeUpdate` run in the handler's coroutine and must call `next` from it: `next` called from a coroutine the interceptor started returns `error.NotHandlerCoroutine`, logged, and the handler doesn't run.
- A client interceptor refuses a call by returning an `interceptor.ClientError`, or with an error of its own through `return input.refuse(error.OverQuota);`. The operation then returns `error.RpcFailed`, and the interceptor's error reaches the caller unchanged in `client.RpcOptions.refusal` on a `Client.withRpcOptions` view (`var refusal: ?anyerror = null; const view = try client.withRpcOptions(.{ .refusal = &refusal });`). Without that slot the refusal is logged as a warning through the client's `Options.logger`. The client never clears the slot, and a view with one is for one task at a time.
- Workflow and activity interceptor inputs are type-erased (`converter.EncodedValues`, a header, options), and results are encoded payloads. A client interceptor reads each request and response as its generated protobuf type.
- Client interceptors run on any calling thread and must be thread-safe.
- A worker's polls, task completions and activity heartbeats go through sdk-core, not the client's request path, so they never reach client interceptors, even on a worker built on that client. To see what a worker runs, use an `interceptor.Worker`.

Nexus operations are intercepted on both sides. In the calling workflow, `WorkflowOutbound.executeNexusOperation` sees each `ctx.executeNexusOperation` and `executeNexusOperationByName` call as an `interceptor.NexusOperationInput`: the service, the operation, the input encoded by the payload converter, and the options, whose `endpoint` and `headers` it may change. On the handling worker, an `interceptor.Worker` that declares `interceptNexusOperation` hands out each request's `NexusOperationInbound`, around the start and the cancel of an operation, and `NexusOperationOutbound`, around the logger and the metrics handler the handler's `ctx.logger()` and `ctx.metrics()` return. A signal-with-start from a workflow (`ctx.signalWithStartWorkflow`) goes to the server's system Nexus endpoint, but `executeNexusOperation` doesn't see it: `WorkflowOutbound.signalWithStartWorkflow` does, as an `interceptor.SignalWithStartInput` with the workflow type, the signal name, the options, the workflow and signal arguments, and the header the propagators wrote, which becomes the target's header.

<!-- example: observability-nexus-interceptors -->
```zig
const nexus = temporal.nexus;

/// Sends a tenant header with every Nexus call a workflow makes, and refuses every Nexus
/// request this worker handles that doesn't carry one.
const TenantGate = struct {
    tenant: []const u8,

    pub fn interceptWorkflow(g: *TenantGate, ctx: *workflow.Context) error{OutOfMemory}!interceptor.Workflow {
        const run = try ctx.allocator().create(Calls);
        run.* = .{ .gate = g, .ctx = ctx };
        return .{ .outbound = interceptor.WorkflowOutbound.from(Calls, run) };
    }

    pub fn interceptNexusOperation(_: *TenantGate, _: *nexus.Context) error{OutOfMemory}!interceptor.NexusOperation {
        return .{ .inbound = interceptor.NexusOperationInbound.from(Requests, &requests) };
    }

    const Calls = struct {
        gate: *TenantGate,
        ctx: *workflow.Context,
        pub fn executeNexusOperation(c: *Calls, input: interceptor.NexusOperationInput, next: interceptor.WorkflowOutbound.Next) workflow.NexusOperationFuture(Payload) {
            var with_tenant = input;
            with_tenant.options.headers = std.mem.concat(c.ctx.allocator(), nexus.Header, &.{
                input.options.headers, &.{.{ .name = "tenant", .value = c.gate.tenant }},
            }) catch return interceptor.rejectNexusOperation(c.ctx, input, .{ .message = "out of memory adding the tenant" });
            return next.executeNexusOperation(with_tenant);
        }
    };

    // Stateless, so one is shared by every request.
    const Requests = struct {
        pub fn startOperation(_: *Requests, input: interceptor.StartNexusOperationInput, next: interceptor.NexusOperationInbound.Next) nexus.StartResult {
            for (input.headers) |h| {
                if (std.ascii.eqlIgnoreCase(h.name, "tenant")) return next.startOperation(input);
            }
            return .{ .handler_error = .{ .type = .unauthorized, .message = "the request names no tenant", .retry = .non_retryable } };
        }
    };
    var requests: Requests = .{};
};
```

Notes:

- `startOperation` sees the service, the operation, the input still encoded by the caller's codecs, and the request's Nexus headers; `cancelOperation` sees the service, the operation and the operation token. Both cover every kind of operation handler, synchronous and workflow-run.
- An inbound interceptor may change its input before calling `next`, change what `next` returns, or refuse the request by returning `.{ .handler_error = ... }`; a refused start fails the caller's operation with that handler error. The handler is looked up after the interceptors, by the service and operation they pass on, and `ctx.info()` reports what they passed.
- Slices an inbound interceptor puts in an input or a result must live until the response is sent: allocate them with `ctx.allocator()`. A payload it substitutes must be in wire form, encoded by the client's codecs.
- Nexus interceptors on the handling worker run on the request's task on the worker's `std.Io`, concurrently for different requests, and may do I/O; a cancel of the request reaches them as `std.Io` cancellation. Requests the worker fails before it starts a task for them don't reach them.
- To refuse a Nexus call in the workflow, return `interceptor.rejectNexusOperation`: nothing is scheduled, and the future's `get` returns `error.NexusOperationFailed` with a Nexus operation failure caused by the failure given. Canceling the operation's future doesn't pass through an interceptor.
- Outbound Nexus calls are intercepted again on replay. Adding or changing headers keeps histories replayable; changing the endpoint, service or operation does not.

#### Context propagation

A `propagation.ContextPropagator` carries values such as a tenant or trace ID in the headers of a workflow's calls. Values live in a `propagation.Values` store under typed keys from `propagation.key`.

<!-- example: observability-propagation -->
```zig
const tenant = temporal.propagation.key([]const u8, "tenant");
const propagators = [_]temporal.propagation.ContextPropagator{temporal.propagation.HeaderPropagator(tenant).propagator};
// TenantGreeting calls this activity, and the tenant goes along in its header.
fn tenantGreet(ctx: *activity.Context, name: []const u8) ![]const u8 {
    const who = ctx.propagated().get(tenant) orelse "nobody";
    return ctx.allocator().print("Hello, {s} of {s}!", .{ name, who });
}
test "observability: a tenant travels from the client to the activity" {
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{ .propagators = &propagators });
    defer env.deinit();
    try env.registerWorkflow(TenantGreeting);
    try env.registerActivity(TenantGreet);
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var values: temporal.propagation.Values = .init(arena.allocator());
    try values.put(tenant, "acme");
    const result = try env.executeWorkflowWithOptions(TenantGreeting, .{ .context = &values }, .{"Ziggy"}, arena.allocator(), null);
    try testing.expectEqualStrings("Hello, Ziggy of acme!", result);
}
```

Notes:

- Workers on the client use `client.Options.propagators` too.
- A workflow's `ctx.propagated()` holds its start header's values and passes them on to every activity, child, signal, continue-as-new, and Nexus operation it sends.
- Inside a signal handler, query handler, update validator or update handler, `ctx.propagated()` holds that message's values: the start header's, with those the propagators extract from the signal's, query's or update's header in place of the start header's for the same keys. What the handler's coroutine sends carries them, and so does every coroutine a signal or update handler starts with `io.async`, `io.concurrent` or a `std.Io.Group` (directly, or through coroutines so started): it takes the values of the coroutine that started it when it starts and keeps them after the handler returns. Such a coroutine's failure details still go to the workflow function's, and `ctx.currentUpdate()` in it is null. The workflow function and the coroutines it starts keep the start header's. They are read from history, the same way on replay.
- `Values.put` copies the value but borrows what it points to, such as a string's bytes.
- Header fields are sent as written, without the [payload codecs](#payload-codecs), unless the propagator that writes them sets `ContextPropagator.encode_fields`: `HeaderPropagator(tenant).encoded_propagator` is `HeaderPropagator(tenant).propagator` with its field encoded. An opted-in field is encoded alone, with the same `converter.Context` as the other payloads of its call; in a workflow, by its worker when it sends the workflow's commands. Fields an interceptor or other code writes into a header (`converter.HeaderWriter.put` and `set`) are sent as written.
- On receipt every header field is decoded by the codecs before any propagator's `extract`, interceptor or `ctx.headers()` sees it, whether its sender encoded it or not: a field the codecs encoded arrives decoded, and one they didn't arrives unchanged, as long as each codec passes through payloads it didn't encode. So `ctx.headers()` holds decoded values, and code that copies one into an outgoing header sends it as written, not encoded.
- Nexus operations a workflow calls carry its values too. The propagators write their fields into one Nexus header, `propagation.nexus_header_name` (`temporal-zig-context`), whose value is the fields as a protobuf `temporal.api.common.v1.Header`, base64url-encoded, in name order so a replay sends the same bytes. On the handling worker the client's propagators read it back: the handler's `ctx.propagated()` holds the values, and a workflow a workflow-run operation starts carries them on unless the handler sets `options.context` in its `nexus.WorkflowStart` itself.
- How the header combines with `NexusOperationOptions.headers`: when the propagators write nothing, the caller's headers are sent exactly as given. Otherwise the caller's headers are sent in their order, without any named `temporal-zig-context` (ignoring case), followed by the propagated one. Outbound workflow interceptors see the combined list and may change it; the handler's `ctx.propagated()` reads the header as the request arrived, before inbound interceptors run.
- Like every Nexus header, the propagated values skip the payload codecs, are recorded in the caller's history, and count toward the server's limit on a call's Nexus headers, so don't propagate secrets or large values over Nexus. A header value that doesn't decode is logged and skipped, and the request is still handled.

#### Tracing

`tracing.Interceptor` opens a span around each call a client sends and each piece of work a worker runs, and carries the span's context along with the call, so one trace runs from a client through its workflows to their activities, children and Nexus operations. The SDK depends on no tracing library: a backend implements `tracing.Tracer`, two functions that start and finish a span, and the module `temporal_opentelemetry` (below) implements it for OpenTelemetry.

<!-- example: observability-tracing -->
```zig
const tracing = temporal.tracing;

/// A tracer that numbers its spans and remembers each one's name and parent. Called from
/// many threads at once.
const CountingTracer = struct {
    io: std.Io,
    arena: std.mem.Allocator,
    mutex: std.Io.Mutex = .init,
    spans: std.ArrayList(Started) = .empty,

    const Started = struct { name: []const u8, parent: ?usize };

    pub fn startSpan(t: *CountingTracer, arena: std.mem.Allocator, options: tracing.StartSpanOptions) error{OutOfMemory}!tracing.Span {
        t.mutex.lockUncancelable(t.io);
        defer t.mutex.unlock(t.io);
        // The parent is a span context this tracer wrote, here or in another process.
        const parent_id = if (options.parent) |p| p.get("span-id") else null;
        const parent = if (parent_id) |id| std.fmt.parseInt(usize, id, 10) catch null else null;
        try t.spans.append(t.arena, .{ .name = try options.spanName(t.arena), .parent = parent });
        // What travels to the span's children: allocated from the arena the call gives.
        const fields = try arena.alloc(tracing.Field, 1);
        fields[0] = .{ .name = "span-id", .value = try arena.print("{d}", .{t.spans.items.len - 1}) };
        return .{ .context = .{ .fields = fields } };
    }

    pub fn finishSpan(_: *CountingTracer, _: tracing.Span, _: tracing.FinishSpanOptions) void {}
};
```

The interceptor needs three options on the client, all from one `tracing.Interceptor`: its client interceptor, its worker interceptor and its propagator. Workers on the client use the last two too.

<!-- example: observability-tracing-setup -->
```zig
test "observability: the activity's span descends from the client's" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var counting: CountingTracer = .{ .io = testing.io, .arena = arena.allocator() };
    // The interceptor and the slices must stay where they are while the client runs.
    var traced: tracing.Interceptor = .init(tracing.Tracer.from(CountingTracer, &counting));
    const client_interceptors = [_]temporal.interceptor.Client{traced.client()};
    const worker_interceptors = [_]temporal.interceptor.Worker{traced.worker()};
    const propagators = [_]temporal.propagation.ContextPropagator{traced.propagator()};

    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .interceptors = &client_interceptors,
        .worker_interceptors = &worker_interceptors,
        .propagators = &propagators,
    });
    defer env.deinit();
    try env.registerWorkflow(Greeting);
    try env.registerActivity(Greet);
    _ = try env.executeWorkflow(Greeting, .{"Ziggy"}, arena.allocator(), null);

    const chain = try ancestry(&counting, arena.allocator(), "RunActivity:traced_greet");
    try testing.expectEqual(4, chain.len);
    try testing.expectEqualStrings("StartActivity:traced_greet", chain[1]);
    try testing.expectEqualStrings("RunWorkflow:traced_greeting", chain[2]);
    try testing.expectEqualStrings("StartWorkflow:traced_greeting", chain[3]);
}
```

Spans are named `<operation>:<name>`, such as `StartWorkflow:greeting` or `RunActivity:greet`, and tagged with `temporalWorkflowID`, `temporalRunID`, `temporalActivityID` and `temporalUpdateID` where they apply:

- On the client: `StartWorkflow`, `SignalWorkflow`, `SignalWithStartWorkflow`, `QueryWorkflow` and `UpdateWorkflow`, one span per request sent. A client waiting for an update's outcome sends the request again, so a long update shows several `UpdateWorkflow` spans, each a child of the caller's context. A context put under `tracing.span_key` in the call's `.context` is the parent.
- In a workflow: `RunWorkflow`, `HandleSignal`, `HandleQuery`, `ValidateUpdate` and `HandleUpdate`, each the child of the client span whose header reached it; and `StartActivity` (local activities too), `StartChildWorkflow`, `StartNexusOperation`, `SignalExternalWorkflow` (`ctx.signalExternalWorkflow`) and `SignalChildWorkflow` (`ChildWorkflowFuture.signal`), children of the run's `RunWorkflow` span, or of the workflow code's own span open around the call (below).
- In an activity and a Nexus handler: `RunActivity`, `RunStartNexusOperationHandler` and `RunCancelNexusOperationHandler`. While one runs, `ctx.propagated().get(tracing.span_key)` is its span's context, and a client call given `.context = ctx.propagated()` continues the trace.

Notes:

- The span context travels in the header field `tracing.header_key` (`_tracer-data`), a JSON object of the tracer's fields, which the other Temporal SDKs read and write too. Over Nexus each field becomes a Nexus header of its own, such as `traceparent`, replacing a caller's header of the same name.
- Replay starts no span: a workflow's spans are started only for work that is not replayed from history, except `HandleQuery` and `ValidateUpdate`, which never come from history. Nothing a tracer returns is read by workflow code, so a tracer cannot make a workflow nondeterministic, and a history recorded with tracing replays without it.
- A run rebuilt from history after its worker dropped it from the cache emits no second `RunWorkflow` span: its later spans have the client's start span as their parent. That holds even when the run's first workflow task sent no commands, which sdk-core then runs again as live work, as long as the server records SDK metadata on completed workflow tasks (current Temporal servers and Temporal Cloud do). A `RunWorkflow` span still open when its run is dropped is finished then, without a failure.
- A rebuilt run can emit a second `HandleSignal` span for a signal handled in a workflow task that sent no commands, and repeat the spans its handler opened with `tracing.startSpan`: sdk-core runs that task again live together with the next one and delivers the signal again as new work. The activation gives no way to tell the redelivered signal apart from one that arrived since: it reports the signal's event ID but not that of the last completed workflow task. A run kept in the worker's cache, or whose task with the signal sent a command, emits one span per signal.
- Spans of a signal or update handler's own calls have the `RunWorkflow` span as their parent, not the handler's span, unless the handler opened a span of its own around them. Signal-with-start sent by a workflow, external cancellation, continue-as-new, update-with-start and schedules carry the context but open no span.
- A span ends with a failure when its call returns an error, named by the error (a Nexus handler error by its type and message); continue-as-new and an activity's asynchronous completion are not failures.
- A tracer is called from client, activity, Nexus and workflow threads at once, and may be asked to finish a span on another thread than started it, so it must be thread-safe. It runs on workflow threads too, so it should not block: export spans in the background. Out of memory starting a span fails the call, except a workflow's own activity, child or Nexus call, which goes on untraced with a warning.

Workflow code opens spans of its own with `tracing.startSpan(ctx, name, .{ .attributes = ... })`, from the workflow function, a signal or update handler, an update validator or a query handler, and ends them with `end` or `endWithFailure` (experimental). While one is open, the activities, child workflows, signals and Nexus operations the same coroutine starts are its children:

<!-- example: observability-tracing-workflow-spans -->
```zig
fn checkout(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    // A span of the workflow's own; the activity started inside it is its child.
    const span = tracing.startSpan(ctx, "workflow-operation", .{
        .attributes = &.{.{ .name = "customer", .value = name }},
    });
    defer span.end();
    return ctx.executeActivity(Greet, .{ .start_to_close_timeout = .fromSeconds(10) }, .{name}).get();
}
const Checkout = workflow.Def("traced_checkout", checkout);

test "observability: the activity's span descends from the workflow's own span" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var counting: CountingTracer = .{ .io = testing.io, .arena = arena.allocator() };
    var traced: tracing.Interceptor = .init(tracing.Tracer.from(CountingTracer, &counting));
    const client_interceptors = [_]temporal.interceptor.Client{traced.client()};
    const worker_interceptors = [_]temporal.interceptor.Worker{traced.worker()};
    const propagators = [_]temporal.propagation.ContextPropagator{traced.propagator()};
    const env = try WorkflowEnvironment.startWithOptions(testing.allocator, testing.io, .{
        .interceptors = &client_interceptors,
        .worker_interceptors = &worker_interceptors,
        .propagators = &propagators,
    });
    defer env.deinit();
    try env.registerWorkflow(Checkout);
    try env.registerActivity(Greet);
    _ = try env.executeWorkflow(Checkout, .{"Ziggy"}, arena.allocator(), null);

    const chain = try ancestry(&counting, arena.allocator(), "RunActivity:traced_greet");
    try testing.expectEqualStrings("StartActivity:traced_greet", chain[1]);
    try testing.expectEqualStrings("workflow-operation", chain[2]);
    try testing.expectEqualStrings("RunWorkflow:traced_checkout", chain[3]);
}
```

- The span's name is the name given, with no `<operation>:` prefix, and its parent is the coroutine's newest open span: one it started, or the span of the handler it runs in (`ValidateUpdate:<name>`, `HandleUpdate:<name>`), else `RunWorkflow`. Attributes are strings, given to the tracer as tags ahead of `temporalWorkflowID` and `temporalRunID`; `temporal_opentelemetry` exports such a span with kind internal.
- `startSpan` never fails and never changes what the workflow does: without the tracing interceptor on the worker, while the workflow replays history (except in update validators and query handlers, which never come from history), while the run is evicted, after the workflow function has returned, or without memory for it (logged), it returns an inert span whose `end` does nothing. It sends no command, so `startSpan` calls may be added to or removed from a workflow without breaking the replay of its histories. A span started while replaying and ended in live code is not emitted, and a run whose first workflow task sent no commands and that is rebuilt from history may emit a span from its opening code a second time.
- The open span belongs to the coroutine that started it: a coroutine started with `io.async`, `io.concurrent`, a `Group` or a `Select` does not see it, and its calls are children of `RunWorkflow`. `end` and `endWithFailure` may be called in any order across spans; a second `end` does nothing. A span still open when the workflow function returns is ended then without a failure, as is one ended while its run is evicted.
- A span started in a query handler or an update validator takes its memory from that call, not from the run, so a run that answers many queries or rejects many updates does not grow with them. One the handler or validator leaves open is ended without a failure when it returns, before its `HandleQuery` or `ValidateUpdate` span; `end` or `endWithFailure` on a copy of it kept past that point does nothing.

The module `temporal_opentelemetry` exports spans to OpenTelemetry through the OpenTelemetry Zig SDK (open-telemetry/opentelemetry-zig, alpha, pinned to a commit). Add it with the option `-Dopentelemetry`: `b.dependency("temporal", .{ .opentelemetry = true }).module("temporal_opentelemetry")`. Without the option the OpenTelemetry SDK is never fetched. Build the OpenTelemetry side with its own types: a `trace.TracerProvider` from `TracerProvider.init(gpa, io, id_generator)`, with a thread-safe `std.Random` behind its `IDGenerator`, since spans start on many threads; an `otlp.ConfigOptions` (OTLP over HTTP/protobuf to `localhost:4318` unless the `OTEL_EXPORTER_OTLP_*` variables of the environment map it is given say otherwise); and a `trace.OTLPExporter`. Then `temporal_opentelemetry.Tracer.init(gpa, io, try provider.getTracer(.{ .name = "my-app" }))` gives the tracer, and its `tracer()` the interface for `tracing.Interceptor.init`. Last, create a `trace.BatchingProcessor` on the tracer's `spanExporter(exporter.asSpanExporter())`, which exports through the OTLP exporter and then frees the tracer's copies of the exported spans' strings, and add it with `addSpanProcessor`. Use the batching processor: the simple one exports on the thread that ends the span, which may be a workflow's. Span contexts are W3C trace context, `traceparent` and `tracestate`; `temporal_opentelemetry.spanContext` and `fromSpanContext` convert them for code with spans of its own.

- Shut down in this order: close the workers and the client, call the provider's `shutdown` (which exports what is left), then `temporal_opentelemetry.Tracer.deinit`.
- The OpenTelemetry SDK borrows a span's name, attribute values and status text until it has exported the span, so `temporal_opentelemetry.Tracer` copies them. The exporter from `spanExporter` frees a span's copies once the exporter it wraps has returned from exporting the span, whether or not the export succeeded, and the copies of a span that is not sampled go when it finishes. The copies of a span the OpenTelemetry SDK drops without exporting it (the batching processor's queue is full, or the provider has been shut down) stay until `Tracer.deinit`, and so do all of them when no processor exports through `spanExporter`.
- Give `spanExporter`'s exporter to the provider's only processor. A span that another processor exports too could have its copies freed while that processor's exporter still reads them.
- An error from the OpenTelemetry SDK other than running out of memory is logged under the `temporal_opentelemetry` scope, and the call goes on untraced.

### Nexus

A Nexus service is a named set of operations that one worker handles and that workflows call through a Nexus endpoint, often from another namespace.

#### Services and handlers

`nexus.OperationDef` names an operation with its input and output types, and `nexus.ServiceDef` names a service and lists its operations. This contract holds only names and types, so a calling program imports it without the handlers. `nexus.ServiceHandler` binds each operation to a handler function, and `Worker.registerNexusService` registers the result.

<!-- example: nexus-service -->
```zig
const nexus = temporal.nexus;

// The contract: names and types only, shared by the handling worker and its callers.
pub const Echo = nexus.OperationDef("echo", []const u8, []const u8);
pub const Greet = nexus.OperationDef("greet", []const u8, []const u8);
pub const GreetingService = nexus.ServiceDef("greeting-service", .{ Echo, Greet });

// A synchronous operation returns its output.
fn echo(ctx: *nexus.Context, message: []const u8) ![]const u8 {
    if (message.len == 0) return ctx.handlerError(.{ .type = .bad_request, .message = "the message is empty" });
    return message;
}

// A workflow-run operation returns the workflow to start, and completes with its result.
fn greet(ctx: *nexus.Context, name: []const u8) !nexus.WorkflowStart(Greeting) {
    const id = try ctx.allocator().print("greet-{s}", .{ctx.info().request_id});
    return .{ .options = .{ .id = id }, .args = .{name} };
}

pub const GreetingHandler = nexus.ServiceHandler(GreetingService, .{
    nexus.OperationHandler(Echo, echo),
    nexus.OperationHandler(Greet, greet),
});

fn registerGreetingService(w: *temporal.worker.Worker) !void {
    try w.registerWorkflow(Greeting);
    try w.registerNexusService(GreetingHandler);
}
```

Notes:

- A handler is `fn (ctx: *nexus.Context, input: Input) !Output`, or takes a receiver pointer first to share state; register those with `Worker.registerNexusServiceWith` and an instance that outlives the worker. An operation whose input is `void` may leave the input parameter out. A synchronous handler may return any type that coerces to the output type: `[]u8` or a pointer to an array for `[]const u8`, `T` for `?T`, a narrower integer or float for a wider one. The value is encoded as the output type. Handlers run on the worker's `std.Io`, like activities, and may do any I/O.
- A handler that returns `nexus.WorkflowStart(W)` makes a workflow-run operation: the worker's client starts workflow `W` with the returned options and arguments, and the operation completes with the workflow's result when it closes. The start carries the Nexus request ID, so a retried start finds the workflow the first one started. The workflow's completion callback carries the operation token in the `nexus-operation-token` header, and again in `nexus-operation-id` for servers older than 1.27. An empty `options.id` uses the request ID and an empty `options.task_queue` the worker's task queue. Canceling the operation requests cancellation of the workflow.
- A handler that returns `nexus.ActivityStart(A)` makes an activity-run operation, backed by a standalone activity: see [Activity-backed operations and signals](#activity-backed-operations-and-signals).
- A missing handler, a handler for an operation the service doesn't have, two operations with one name, a handler whose input type differs from the operation's or whose output type doesn't coerce to it, or a workflow or activity whose result type isn't the operation's output is a compile error that names the service and the operation.
- `ctx.fail` and `ctx.failCanceled` end the operation as failed or canceled, which the caller doesn't retry. `ctx.handlerError` fails the request with a `nexus.HandlerErrorType`; `bad_request`, `unauthenticated`, `unauthorized`, `not_found`, `conflict`, and `not_implemented` aren't retried by default, the others are, and `retry` overrides the default. Any other error a handler returns is a retried `internal` handler error named after it, except `error.NotFound`, which is `not_found`; `error.SignalAlreadySent`, which is `bad_request`; and `error.WorkflowExecutionAlreadyStarted`, `error.ActivityExecutionAlreadyStarted`, `error.InvalidOptions`, and `error.InvalidSearchAttribute`, which are `internal` and not retried. The outcome errors of waiting on a workflow, update, activity, or Nexus operation are `internal` and not retried too, since asking again can't change a run that has ended: `error.UpdateFailed`, `error.WorkflowFailed`, `error.WorkflowCanceled`, `error.WorkflowTerminated`, `error.WorkflowTimedOut`, `error.WorkflowContinuedAsNew`, `error.ActivityFailed`, `error.ActivityCanceled`, `error.ActivityTerminated`, `error.ActivityTimedOut`, `error.NexusOperationFailed`, `error.NexusOperationCanceled`, `error.NexusOperationTerminated`, and `error.NexusOperationTimedOut`. When the wait that returned the error, such as `WorkflowUpdateHandle.get`, was given `ctx.allocator()`, the outcome's failure (the update's failure, for example) is in the caller's cause chain and its message ends the handler error's message.
- When the server rejects a workflow-run or activity-run operation's start or cancel, the handler error follows the gRPC status and carries the server's message: INVALID_ARGUMENT is `bad_request`; NOT_FOUND `not_found`; ALREADY_EXISTS, FAILED_PRECONDITION, and OUT_OF_RANGE an `internal` that isn't retried; ABORTED and UNAVAILABLE `unavailable`; RESOURCE_EXHAUSTED `resource_exhausted`; UNIMPLEMENTED `not_implemented`; DEADLINE_EXCEEDED `upstream_timeout`; any other a retried `internal`.
- What a handler passes to `ctx.fail`, `ctx.failCanceled`, and `ctx.handlerError`, and the strings in a `WorkflowStart` or `ActivityStart`, are stored as given: they must live until the response has been sent, as memory from `ctx.allocator()` does.
- `ctx.info()` gives the service, operation, endpoint, namespace, task queue, request ID, request deadline, headers (`Info.header` looks one up by name, ignoring case), and the caller's links; `ctx.client()` gives the worker's client, and `ctx.logger()` a logger that adds the service, operation, endpoint, and task queue to each message.
- Registering a service name twice returns `error.AlreadyRegistered`.
- A worker with a registered service polls its task queue for Nexus tasks: see [Serving operations](#serving-operations).

#### Activity-backed operations and signals

Experimental: the names and behavior below may change. A handler can back an asynchronous operation with a standalone activity, and can send a workflow one signal or signal-with-start per request that a retried request doesn't deliver twice.

A handler that returns `nexus.ActivityStart(A)` makes an activity-run operation: the worker's client starts activity `A` on its own, without a workflow, and the server completes the operation when the activity closes, with its result, or failed when it fails or times out.

<!-- example: nexus-activity-operation -->
```zig
fn composeGreeting(ctx: *temporal.activity.Context, name: []const u8) ![]const u8 {
    return ctx.allocator().print("Hello, {s}!", .{name});
}
pub const ComposeGreeting = temporal.activity.Def("compose_greeting", composeGreeting);

pub const Compose = nexus.OperationDef("compose", []const u8, []const u8);
pub const ComposeService = nexus.ServiceDef("compose-service", .{Compose});

// An activity-run operation returns the standalone activity to start, and completes with
// its result. The empty ID and task queue use the request ID and the worker's task queue.
fn compose(_: *nexus.Context, name: []const u8) !nexus.ActivityStart(ComposeGreeting) {
    return .{ .options = .{ .task_queue = "", .start_to_close_timeout = .fromSeconds(10) }, .args = .{name} };
}

pub const ComposeHandler = nexus.ServiceHandler(ComposeService, .{nexus.OperationHandler(Compose, compose)});

fn registerComposeService(w: *temporal.worker.Worker) !void {
    try w.registerActivity(ComposeGreeting);
    try w.registerNexusService(ComposeHandler);
}
```

`ctx.signalWorkflow` and `ctx.signalWithStartWorkflow` (and their `ByName` forms) send through the worker's client with the Nexus request's ID as the signal's request ID:

<!-- example: nexus-signal -->
```zig
pub const ApproveInput = struct { order_id: []const u8, user_id: []const u8 };
pub const NoteInput = struct { order_id: []const u8, note: []const u8 };
pub const Approve = nexus.OperationDef("approve", ApproveInput, void);
pub const AttachNote = nexus.OperationDef("attach-note", NoteInput, void);
pub const ApprovalService = nexus.ServiceDef("approval-service", .{ Approve, AttachNote });

const ApproveSignal = workflow.SignalDef("approve", fn ([]const u8) void);
const NoteSignal = workflow.SignalDef("attach_note", fn ([]const u8) void);

// Signals the order's workflow once, even when the request is retried.
fn approve(ctx: *nexus.Context, input: ApproveInput) !void {
    try ctx.signalWorkflow(ApproveSignal, input.order_id, "", .{input.user_id});
}

// Signals the order's workflow, starting it first if it isn't running. The ID is required.
fn attachNote(ctx: *nexus.Context, input: NoteInput) !void {
    _ = try ctx.signalWithStartWorkflow(Order, .{ .id = input.order_id }, .{}, NoteSignal, .{input.note});
}

pub const ApprovalHandler = nexus.ServiceHandler(ApprovalService, .{
    nexus.OperationHandler(Approve, approve),
    nexus.OperationHandler(AttachNote, attachNote),
});
```

Notes:

- An empty `options.id` of an `ActivityStart` uses the request ID, an empty `options.task_queue` the worker's task queue, and a null `options.context` the request's propagated values. At least one of `options.start_to_close_timeout` and `options.schedule_to_close_timeout` is required; without either, the request fails as a `bad_request` that isn't retried, before any call. A retried start with the same request ID finds the activity the first one started.
- Canceling an activity-run operation requests the activity's cancellation, which a running attempt sees at its next heartbeat (see `StartActivityOptions.heartbeat_timeout`); the operation ends canceled once the activity does. The activity's result payload reaches the caller as the activity returned it, so the caller decodes it with its own codecs.
- A request sends one signal, through any of the four calls, because the signal carries the request's ID: when the Nexus task is retried, the new attempt sends it again with the same ID and the server drops the copy. A second call in the same request, while the first is in flight or after it succeeded, returns `error.SignalAlreadySent`; a handler that returns it fails the request as a `bad_request` that isn't retried. A call that failed may be repeated. A signal doesn't use up the start: the handler may still return a `WorkflowStart` or an `ActivityStart`.
- `signalWithStartWorkflow` needs an explicit `options.id`: an empty one returns `error.InvalidOptions` (a non-retryable `internal` when returned), since a generated ID would start a new workflow on every retried request. An empty `options.task_queue` uses the worker's task queue. Its result's `started` is true when the call started the run (on Temporal Server 1.33 and later, a retried request with the same request ID returns `started = true` for the run the first attempt started while delivering the signal once), and false when a new request only signals an already-running workflow.
- Signals sent through `ctx.client()` carry their own request IDs: they aren't limited to one per request, and a retried request delivers them again.
- The activity a handler starts, and the workflow it signals, carry links to the caller's scheduling event; the operation's response carries links to the started activity and to the signal, which the caller's history records. The server returns a link for a signal only when its signal backlinks are enabled (see the next note).
- The dev server needs `testing.DevServer.standalone_activity_args` and `testing.DevServer.activity_callback_args` for activity-run operations, and `testing.DevServer.signal_link_args` for links to signals, all passed as `extra_args` (or `WorkflowEnvironment.Options.dev_server.extra_args`).

#### Dynamic operation handlers

Experimental: the names and behavior below may change. `nexus.DynamicOperationHandler` adds a per-service fallback inside `nexus.ServiceHandler` for operation names not listed in its `ServiceDef`, and `nexus.DynamicServiceHandler` defines a dynamic-only service with no `ServiceDef` at all.

<!-- example: nexus-dynamic-operation -->
```zig
// A dynamic handler decides per request whether to complete synchronously, start a workflow,
// or start a standalone activity.
fn handleDynamic(ctx: *nexus.Context, input: temporal.converter.EncodedValue) !nexus.DynamicResult {
    const op = ctx.info().operation;
    if (std.mem.eql(u8, op, "raw")) {
        const payload = input.payload orelse return nexus.DynamicResult.syncValue(ctx, {});
        return .{ .sync = payload };
    }
    const name = if (input.hasValue()) try input.get([]const u8, ctx.allocator()) else "world";
    if (std.mem.eql(u8, op, "greet-later")) {
        return nexus.DynamicResult.startWorkflow(ctx, Greeting, .{}, .{name});
    }
    if (std.mem.eql(u8, op, "greet-by-name")) {
        return nexus.DynamicResult.startWorkflowByName(ctx, "greeting", .{}, .{name});
    }
    if (std.mem.eql(u8, op, "compose-later")) {
        return nexus.DynamicResult.startActivity(ctx, ComposeGreeting, .{
            .task_queue = "",
            .start_to_close_timeout = .fromSeconds(10),
        }, .{name});
    }
    if (std.mem.eql(u8, op, "compose-by-name")) {
        return nexus.DynamicResult.startActivityByName(ctx, "compose_greeting", .{
            .task_queue = "",
            .start_to_close_timeout = .fromSeconds(10),
        }, .{name});
    }
    return nexus.DynamicResult.syncValue(ctx, try ctx.allocator().print("{s}: {s}", .{ op, name }));
}

// Static operations on GreetingService take precedence; any other operation falls back to handleDynamic.
pub const GreetingWithFallbackHandler = nexus.ServiceHandler(GreetingService, .{
    nexus.OperationHandler(Echo, echo),
    nexus.OperationHandler(Greet, greet),
    nexus.DynamicOperationHandler(handleDynamic),
});

// A dynamic-only service needs no ServiceDef and handles every operation name.
pub const DynamicRoutingHandler = nexus.DynamicServiceHandler("dynamic-routing", handleDynamic);

fn registerDynamicNexusServices(w: *temporal.worker.Worker) !void {
    try w.registerWorkflow(Greeting);
    try w.registerActivity(ComposeGreeting);
    try w.registerNexusService(GreetingWithFallbackHandler);
    try w.registerNexusService(DynamicRoutingHandler);
}
```

Notes:

- A dynamic handler is `fn (ctx: *nexus.Context, input: converter.EncodedValue) !nexus.DynamicResult` (or returns plain `nexus.DynamicResult`), optionally taking a receiver pointer (`*T` or `*const T`, pointer to a struct) first.
- `nexus.ServiceHandler` accepts at most one `nexus.DynamicOperationHandler` alongside static `OperationHandler`s. Static `OperationHandler`s always take precedence for their operation names, and every operation in the `ServiceDef` still requires a static `OperationHandler`. Static and dynamic handlers in one service share a single receiver type (derived even if only the dynamic handler takes a receiver); register receiver-bound services with `Worker.registerNexusServiceWith` or `testing.WorkflowEnvironment.registerNexusServiceWith`.
- `nexus.DynamicServiceHandler(name, func)` defines a dynamic-only service without a `ServiceDef`, handling every operation name sent to `name`. Register it with `Worker.registerNexusService` / `registerNexusServiceWith` or `testing.WorkflowEnvironment.registerNexusService` / `registerNexusServiceWith`. A dynamic handler is scoped to its own service and does not catch operations for other services.
- Before the handler runs, wire codecs (`client.Options.codecs`) and external storage (`client.Options.external_storage`) decode the incoming payload using `ctx.converterContext()` (carrying the runtime endpoint, service, and operation name). Inside the handler, `input.get(T, ctx.allocator())` decodes the value with that runtime Nexus serialization context, `input.hasValue()` distinguishes absent input from a present payload (`get` returns `null` for an optional `T` and `error.WrongArgumentCount` otherwise when absent), and `input.payload` exposes the raw wire-decoded `converter.Payload` (or `null` when absent).
- A dynamic handler returns `nexus.DynamicResult`, a union of `.sync` (`converter.Payload`), `.workflow` (`DynamicResult.Workflow`), and `.activity` (`DynamicResult.Activity`). Use the arena-backed constructors `DynamicResult.syncValue`, `DynamicResult.startWorkflow`, `DynamicResult.startWorkflowByName`, `DynamicResult.startActivity`, and `DynamicResult.startActivityByName` to encode values into `ctx.allocator()` memory (`syncValue` encodes with `ctx.converterContext()`, while `startWorkflow*` and `startActivity*` encode arguments with the target workflow or activity converter context and default an empty `options.id` to the Nexus request ID).
- For raw payload passthrough on `.sync`, pass a `converter.RawValue` or `converter.Payload` to `DynamicResult.syncValue`, or return `.{ .sync = payload }` directly; wire codecs and external storage still apply to the `.sync` result using `ctx.converterContext()`.
- When constructing a raw `DynamicResult` directly, all borrowed data — the `.sync` payload, `workflow_type` or `activity_type`, strings in `options`, and the `args` slice and its payloads — must live until the response has been sent, as `ctx.allocator()` memory does; never point `args` at a stack array literal.
- An empty `workflow_type` or `activity_type`, or an `.activity` missing both `options.start_to_close_timeout` and `options.schedule_to_close_timeout`, fails the request before any RPC as a non-retryable `bad_request`.
- Cancellation of a dynamic operation inspects the operation token's type (`t=1` cancels the started workflow, `t=2` cancels the started standalone activity); malformed or unknown tokens fail as a non-retryable `bad_request`.
- `ctx.signalWorkflow` and `ctx.signalWithStartWorkflow` (and their `ByName` forms) work in dynamic handlers just as in static handlers, deduplicated by the request ID, and can be combined with `.sync`, `.workflow`, or `.activity` results. Callers without a shared `ServiceDef` call dynamic operations through `workflow.Context.executeNexusOperationByName` or `client.Client.executeNexusOperationByName`.

#### Calling operations from workflows

`workflow.Context.executeNexusOperation` schedules an operation of a service contract through a Nexus endpoint and returns a `workflow.NexusOperationFuture` for its start and its result. The operation runs wherever the endpoint routes, often a worker in another namespace.

<!-- example: nexus-caller -->
```zig
fn greetThroughNexus(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    const future = ctx.executeNexusOperation(GreetingService, Greet, .{
        .endpoint = "greeting-endpoint",
        .schedule_to_close_timeout = .fromSeconds(60),
    }, name);
    // The token of the started workflow-run operation; null if the result came with the start.
    if (try future.started()) |token| ctx.logger().info("greeting started", .{ .token = token });
    return future.get();
}
pub const GreetThroughNexus = workflow.Def("greet_through_nexus", greetThroughNexus);
```

Notes:

- `options.endpoint` names an endpoint that an operator created on the server, routing to a namespace and task queue. An endpoint the server doesn't know fails the workflow task, which is retried, rather than the operation; an empty one makes the future return `error.InvalidOptions`. In tests, `testing.WorkflowEnvironment.createNexusEndpoint` creates one on the environment's dev server.
- `get` returns `error.NexusOperationFailed` when the operation failed, timed out, was canceled, or didn't start; `future.failure()` is then a Nexus operation failure whose cause is the handler's failure, a timeout, or a cancellation. `started` waits for the start and returns the operation token, or null when the result arrived with the start.
- `schedule_to_close_timeout` bounds the whole operation, `schedule_to_start_timeout` the time until the handler starts it, and `start_to_close_timeout` an asynchronous operation's run; each is optional. `headers` are sent to the handler as Nexus headers and recorded in history without the payload codecs, and `summary` describes the operation in the UI.
- `future.cancel()`, or canceling the coroutine that waits in `get` or `started`, requests cancellation as `options.cancellation_type` says, and the future resolves when the core reports it. `wait_cancellation_completed` (the default) resolves once the operation has ended, `wait_cancellation_requested` once the handler has accepted the request, and `try_cancel` and `abandon` in the next activation, `abandon` without telling the handler. After `future.cancel()`, `get` returns `error.NexusOperationFailed` with the cancellation as the failure; a canceled coroutine gets `error.Canceled`.
- With `try_cancel`, a workflow that closes right after canceling may close before the server has sent the cancel to the handler, which then never receives it; use `wait_cancellation_requested` when the handler must see the cancel.
- With sdk-core v1.2.0, a workflow that is still running when an operation it abandoned ends fails its workflow tasks from then on: use `abandon` only when the workflow closes first, or use `try_cancel`.
- A service that lacks the operation, or an operation whose types differ from the service's, is a compile error naming the service and the operation. `executeNexusOperationByName` calls a service this program has no contract for, by service and operation name.

#### Serving operations

A worker with a registered Nexus service polls its task queue for Nexus tasks, beside any workflows and activities it has, and runs each request (a start or a cancel of an operation) on a task of its own on the worker's `std.Io`. A worker with only Nexus services runs too. Callers reach it through a Nexus endpoint that routes to the worker's namespace and task queue.

<!-- example: nexus-serve -->
```zig
/// A worker that serves `GreetingService` on task queue "greetings" until SIGINT or SIGTERM.
fn serveGreetings(gpa: std.mem.Allocator, io: std.Io, client: *temporal.client.Client) !void {
    var w = try temporal.worker.Worker.init(gpa, io, client, "greetings", .{
        .max_concurrent_nexus_task_executions = 20,
    });
    defer w.deinit();
    try registerGreetingService(&w);
    try w.runUntilSignal();
}
```

`testing.WorkflowEnvironment.registerNexusService` (and `registerNexusServiceWith`) registers a service on the environment's worker, and `createNexusEndpoint` creates the endpoint, so a test runs a caller workflow against real handlers:

<!-- example: nexus-test -->
```zig
test "a workflow greets through the Nexus endpoint" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(GreetThroughNexus);
    try env.registerWorkflow(Greeting);
    try env.registerNexusService(GreetingHandler);
    // Routes to the environment's namespace and task queue, where its worker serves the service.
    try env.createNexusEndpoint("greeting-endpoint", .{});

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const result = try env.executeWorkflow(GreetThroughNexus, .{"Ziggy"}, arena.allocator(), null);
    try testing.expectEqualStrings("Hello, Ziggy!", result);
}
```

Notes:

- The endpoint is created on the server by an operator (`temporal operator nexus endpoint create`, or the operator service's `CreateNexusEndpoint`), not by the worker. The caller's namespace may differ from the handler's; the dev server takes `--namespace` for a second one.
- The worker cancels a handler through its `std.Io` when the request's deadline passes or the worker shuts down after `graceful_shutdown_period`; `ctx.cancelReason()` is then `timed_out` or `worker_shutdown`. A request whose deadline passed sends no response, whatever its handler returns after the cancel: the caller's attempt times out and the server retries the request until the operation's timeout. After a `worker_shutdown` cancel, a handler that returns `error.Canceled` sends no response either; anything else it returns is reported as usual.
- A request for a service or an operation the worker doesn't have fails as `not_found`, naming both; one the worker can't decode fails as `bad_request`. Neither is retried.
- Each request handled holds two threads of the worker's `std.Io`: one runs the handler, and one supervises it, canceling the handler's task and sending the completion. Allow for them when sizing `std.Io.Threaded`'s `concurrent_limit` (see [Options](#options)). A request the worker's Io refuses either thread fails as `resource_exhausted`, which the server retries; the handler never runs on the supervisor's or the poll loop's thread, where a cancel couldn't reach it.
- The client's payload codecs apply to an operation's input, its result, and the details of its failure, with the operation's Nexus context (`ctx.converterContext()`, and `converter.Context.nexus`: see [Payload codecs](#payload-codecs)). A workflow-run or activity-run start sends that context to the server, which hands it to the started workflow or activity for its result and failure.
- The caller's links arrive in `ctx.info().links`, and a workflow-run or activity-run operation's start returns a link to its workflow or activity, which the caller's history records. Workflow-event, activity, and Nexus-operation links are converted; a link of another kind, or one that doesn't parse, is logged and dropped.
- `max_concurrent_nexus_task_executions` and `max_concurrent_nexus_task_pollers` bound the requests handled and the polls open at once (see [Options](#options)).

#### Standalone operations

Experimental: a program can start a Nexus operation through an endpoint without a workflow. `client.Client.executeNexusOperation` starts an operation of a service contract and returns a `client.NexusOperationHandle`. `getNexusOperationHandle` gives another handle to it by its operation ID, in this process or another. With a handle, `get` waits for the result, `describe` reports the operation's status, and `cancel` and `terminate` end it. `listNexusOperations` and `countNexusOperations` find operations with a visibility query.

<!-- example: nexus-standalone -->
```zig
/// Greets Ziggy through "greeting-endpoint" from a program, without a workflow.
fn greetStandalone(client: *temporal.client.Client, arena: std.mem.Allocator) ![]const u8 {
    var started = try client.executeNexusOperation(GreetingService, Greet, .{
        .id = "greet-ziggy",
        .endpoint = "greeting-endpoint",
        .schedule_to_close_timeout = .fromSeconds(60),
        .summary = "greet Ziggy",
    }, "Ziggy");
    defer started.deinit();

    // Any process can follow the operation by its ID.
    var handle = try client.getNexusOperationHandle([]const u8, "greet-ziggy", "");
    defer handle.deinit();
    const result = try handle.get(arena);
    const description = try handle.describe(arena);
    std.log.info("{s} through {s}: {s}", .{ description.operation, description.endpoint, description.status.name() });

    var it = try client.listNexusOperations("Endpoint = 'greeting-endpoint'", .{});
    defer it.deinit();
    while (try it.next(arena)) |op| std.log.info("{s}: {s}", .{ op.operation_id, op.status.name() });
    std.log.info("{d} operations", .{try client.countNexusOperations("Endpoint = 'greeting-endpoint'")});
    return result;
}
```

Notes:

- The server must offer standalone Nexus operations, as the dev server does. On a server without them, `executeNexusOperation` returns `error.RpcFailed` and logs the server's reason, as it does for any other option the server refuses (an empty `endpoint`, for one). An endpoint the server doesn't know returns `error.NotFound`.
- `StartNexusOperationOptions.id` must be unique among the namespace's running standalone operations. An empty ID generates a UUID: read it from `handle.id`. `id_conflict_policy` `.fail` returns `error.NexusOperationExecutionAlreadyStarted` for an ID that is running, and `.use_existing` returns a handle to the running operation, with `handle.started` false. `id_reuse_policy` says whether the ID of a closed operation may be used again.
- `schedule_to_close_timeout` bounds the whole operation, its start included. `schedule_to_start_timeout` bounds the time until the handler starts it, and `start_to_close_timeout` bounds an asynchronous operation's run. Each is optional. `headers`, `summary`, `search_attributes` and `context` work as they do for a workflow's Nexus calls and for `executeActivity`.
- `executeNexusOperationByName` calls a service this program has no contract for, by service and operation name. A service that lacks the operation, or an operation whose types differ from the service's, is a compile error naming both.
- `get` long-polls until the operation closes, however long that takes: `Options.rpc_timeout` and `RpcOptions.timeout` don't cut it short, and canceling the calling task stops it with `error.Canceled`. It returns the result, or `error.NexusOperationFailed`, `NexusOperationCanceled`, `NexusOperationTerminated` or `NexusOperationTimedOut`, with `handle.failure()` saying why. A workflow-run operation whose workflow was terminated or timed out returns the last two, though `describe` reports it `failed`. Each call asks the server again.
- `cancel` sends the handler a cancel request. A workflow-run operation's workflow is canceled, and the operation ends canceled. An operation that no handler has started yet stays running, with `describe`'s `cancel_requested` true, until the request is delivered. Canceling a running operation again succeeds. `terminate` closes the operation at once, without telling the handler. Both return `error.NexusOperationClosed` when the server refuses because the operation has closed; the dev server still accepts terminating an operation that ended canceled. Every handle method returns `error.NotFound` for an operation that doesn't exist.
- The input and the summary go through the payload converter and the client's codecs in a converter context with the namespace, the call's propagated values and the operation's Nexus context (`converter.Context.nexus`: the endpoint, service and operation; none on the SDK's system endpoint), the context the handler decodes the input with and `describe` reads the summary with. Experimental: the result and failure are decoded with the operation's Nexus context (`converter.Context.nexus`), as [Payload codecs](#payload-codecs) describes.
- List and count queries are eventually consistent. Operations that workflows call aren't listed. The handle and the iterator own their memory with the client's allocator, so free them with `deinit`. They aren't thread-safe.

#### Completion callbacks

Experimental: the names and behavior below may change. A standalone Nexus operation can attach one or more completion callbacks (`StartNexusOperationOptions.completion_callbacks`) that the server dispatches to a Nexus handler on a worker in the same namespace when the operation closes, carrying the operation's result or failure and optional caller context.

Define a completion notification operation with `nexus.OperationDef(name, nexus.OnCompleteRequest(Out, SrcCtx), nexus.OnCompleteResponse)` and bind it to a synchronous handler in `nexus.ServiceHandler`, then attach it with `client.NexusCompletionCallback.init` when starting the standalone operation:

<!-- example: nexus-completion-callbacks -->
```zig
pub const GreetContext = struct { order_id: []const u8 };

pub const OnGreetComplete = nexus.OperationDef(
    "on-greet-complete",
    nexus.OnCompleteRequest([]const u8, GreetContext),
    nexus.OnCompleteResponse,
);
pub const NotifyService = nexus.ServiceDef("notify-service", .{OnGreetComplete});

const GreetingDoneSignal = workflow.SignalDef("greeting_done", fn ([]const u8) void);

fn onGreetComplete(ctx: *nexus.Context, req: nexus.OnCompleteRequest([]const u8, GreetContext)) !void {
    const order_id = (req.source_context orelse return).order_id;
    switch (req.result) {
        .success => |text| try ctx.signalWorkflow(GreetingDoneSignal, order_id, "", .{text}),
        .failure => |f| ctx.logger().warn("greeting failed", .{ .order_id = order_id, .message = f.message }),
    }
}

pub const NotifyHandler = nexus.ServiceHandler(NotifyService, .{
    nexus.OperationHandler(OnGreetComplete, onGreetComplete),
});

/// Starts a standalone `Greet` operation and asks the server to invoke `OnGreetComplete` on
/// `callback_task_queue` when it closes.
fn greetWithCallback(
    client: *temporal.client.Client,
    arena: std.mem.Allocator,
    callback_task_queue: []const u8,
    order_id: []const u8,
) ![]const u8 {
    const src_ctx: GreetContext = .{ .order_id = order_id };
    var handle = try client.executeNexusOperation(GreetingService, Greet, .{
        .id = "greet-with-callback",
        .endpoint = "greeting-endpoint",
        .schedule_to_close_timeout = .fromSeconds(60),
        .id_conflict_policy = .use_existing,
        .on_conflict_options = .{
            .attach_request_id = true,
            .attach_completion_callbacks = true,
        },
        .completion_callbacks = &.{
            temporal.client.NexusCompletionCallback.init(NotifyService, OnGreetComplete, .{
                .task_queue = callback_task_queue,
                .source_context = &src_ctx,
            }),
        },
    }, "Ziggy");
    defer handle.deinit();

    const result = try handle.get(arena);
    const desc = try handle.describe(arena);
    for (desc.completion_callbacks) |cb| {
        std.log.info("callback state={s} attempts={d}", .{ cb.state.name(), cb.attempt });
    }
    return result;
}
```

Notes:

- In `nexus.OnCompleteRequest(Out, SrcCtx)`, `Out` is the source operation's output type (`void` to ignore it) and `SrcCtx` is the caller-supplied `source_context` type (`void` when none is expected). `SrcCtx` must not itself be optional: `req.source_context` is already `?SrcCtx` (null when omitted or `binary/null`), or `void` when `SrcCtx == void`. `req.result` is a union of `.success` (`Out`) and `.failure` (`failure.Failure`).
- A completion notification `OperationDef` must pair `nexus.OnCompleteRequest` with `nexus.OnCompleteResponse` (a compile error otherwise). Its handler in `nexus.ServiceHandler` is synchronous and returns `void`, `!void`, `nexus.OnCompleteResponse`, or `!nexus.OnCompleteResponse` (and may take a receiver pointer first); it cannot return `WorkflowStart` or `ActivityStart`.
- Inside the completion handler, `ctx.signalWorkflow` and `ctx.signalWithStartWorkflow` (and their `ByName` forms) work as in other Nexus handlers, deduplicated by the request ID, and preserve signal backlinks on the `OnCompleteResponse`. As [Serving operations](#serving-operations) notes, `ctx.info().links` currently converts only workflow-event, activity, and Nexus-operation links (the source operation's handler receives its Nexus-operation link there, while a callback link sent by the server on the completion request is logged and dropped); `NexusCompletionCallback.links` are attached to the callback registration rather than forwarded into `ctx.info().links`.
- Returning an error or `ctx.handlerError` retries or permanently fails the callback according to the handler error's retryability; the server records `last_attempt_failure` and `attempt`.
- Callbacks dispatch directly to a worker polling `task_queue` in the same namespace for `service` and `operation` (no Nexus endpoint or custom callback headers). `client.NexusCompletionCallback.init` checks the service contract and `source_context` type at compile time (and omits `source_context` from its options when `SrcCtx == void`). Without a shared contract, build a `client.NexusCompletionCallback` struct literal with `task_queue`, `service`, `operation`, optional `source_context = client.NexusCompletionCallback.SourceContext.of(&value)`, and optional `links`. Any `source_context` pointer is borrowed until `executeNexusOperation` returns. An empty `task_queue`, `service`, or `operation` returns `error.InvalidOptions` before any RPC.
- `StartNexusOperationOptions.on_conflict_options` (`client.NexusOnConflictOptions`: `attach_request_id`, `attach_completion_callbacks`, `attach_links`) controls what happens when `id_conflict_policy = .use_existing` matches a running operation (`attach_completion_callbacks` requires `attach_request_id = true`). `StartNexusOperationOptions.links` attaches links to the operation execution.
- `NexusOperationHandle.describe` reports attached callbacks in `NexusOperationDescription.completion_callbacks` (`[]const client.NexusCallbackInfo`), with `state` (`client.CallbackState`: `unspecified`, `standby`, `scheduled`, `backing_off`, `failed`, `succeeded`, `blocked`, with `.name()`), `attempt`, `registration_time`, `last_attempt_complete_time`, `last_attempt_failure`, `next_attempt_schedule_time`, `blocked_reason`, `request_id`, and `raw`.
- The outer `OnCompleteRequest` and `OnCompleteResponse` system envelopes bypass user codecs and external storage; inner payloads (`source_context`, `result.success`, failure details and encoded attributes, and `last_attempt_failure`) go through `client.Options.codecs`, `client.Options.external_storage`, and `client.Options.failure_converter` with the callback's `converter.Context.nexus` (`endpoint = ""`, callback `service` and `operation`).
- The dev server leaves Nexus handler callbacks off by default: pass `testing.DevServer.nexus_handler_callback_args` in `extra_args` (or `WorkflowEnvironment.Options.dev_server.extra_args`), combined with `testing.DevServer.signal_link_args` when testing signal backlinks.

### Contrib
<!-- stub: temporal-sdk-zig-d51.13.4, temporal-sdk-zig-d51.13.5, temporal-sdk-zig-d51.13.6 -->
Planned: cloud storage drivers, serverless worker helpers, and a static determinism check.

#### Workflow streams

The module `temporal_workflowstreams` (contrib/workflowstreams) keeps a durable, append-only pub/sub log inside a workflow. Workflow code publishes to it directly; code outside the workflow (a starter, an activity, another service) publishes batches through a signal, subscribes from an offset through a long-polling update, and reads the log's end offset through a query. Items are grouped by topic, and each item's data is a `converter.Payload`. The handler names (`__temporal_workflow_stream_publish`, `__temporal_workflow_stream_poll`, `__temporal_workflow_stream_offset`), the failure types and the JSON are the cross-language workflow streams protocol, so publishers and subscribers built with other Temporal SDKs' workflow streams libraries work with a Zig workflow and the other way round. A package that depends on the SDK imports it as `b.dependency("temporal", ...).module("temporal_workflowstreams")`.

In the workflow, `WorkflowStream.init` restores the state a previous run passed on (or none) and registers the three handlers, so call it before the workflow first blocks:

<!-- example: workflowstreams-workflow -->
```zig
const workflow = temporal.workflow;
const WorkflowStream = workflowstreams.WorkflowStream;

pub const OrderInput = struct {
    order_id: []const u8,
    /// Set by the previous run when the workflow continues as new.
    stream_state: ?workflowstreams.WorkflowStreamState = null,
};

pub const Close = workflow.SignalDef("close", fn () void);

const Order = struct {
    closed: bool = false,

    fn close(o: *Order) void {
        o.closed = true;
    }
    fn isClosed(o: *Order) bool {
        return o.closed;
    }
};

fn order(ctx: *workflow.Context, input: OrderInput) ![]const u8 {
    // Before the workflow first blocks: it registers the stream's signal, update and query.
    const stream = try WorkflowStream.init(ctx, input.stream_state);
    const status = try stream.topic("status");
    try status.publish("received");
    try status.publish("shipped");

    const o = try ctx.allocator().create(Order);
    o.* = .{};
    try ctx.setSignalHandler(Close, o, Order.close);
    try ctx.await(o, Order.isClosed);
    // Let waiting polls return before the run ends.
    stream.detachPollers();
    try ctx.await(ctx, workflow.Context.allHandlersFinished);
    return "done";
}
pub const OrderWorkflow = workflow.Def("OrderWorkflow", order);
```

Outside the workflow, `Client` publishes and subscribes:

<!-- example: workflowstreams-client -->
```zig
/// Publishes progress to the order's stream from outside the workflow, reads the stream's
/// `status` topic until the order has shipped, then closes the workflow.
fn followOrder(client: *temporal.client.Client, arena: std.mem.Allocator, order_id: []const u8, statuses: *std.ArrayList([]const u8)) !void {
    const streams = try workflowstreams.Client.init(client, order_id, .{});
    defer streams.deinit();
    try streams.topic("progress").publish(@as(u32, 40), false);
    try streams.close(); // sends what is buffered

    var sub = try streams.topic("status").subscribe(0);
    defer sub.deinit();
    while (try sub.next()) |item| {
        const text = try temporal.converter.fromPayload([]const u8, arena, item.data);
        try statuses.append(arena, text);
        if (std.mem.eql(u8, text, "shipped")) break;
    }
    try client.signalWorkflow(Close, order_id, "", .{});
}
```

Notes:

- `WorkflowTopicHandle.publish` and `TopicHandle.publish` take a `converter.Payload` as it is and encode any other value with `converter.toPayload`. Decode a received item with `converter.fromPayload`. Payload codecs run once on the signal or update that carries a batch, not on each item.
- `TopicHandle.publish` only buffers: a background task sends the buffer every `Options.batch_interval` (2 s; `Duration.max` for never), sooner once `max_batch_size` items are buffered or on `force_flush`. `flush` sends what is buffered and waits until the workflow has it; `close` stops the background task and sends the rest. Each batch carries the client's publisher ID and a sequence that advances only once a send succeeds, so a batch sent again after a failure the workflow did see is dropped there. A batch that keeps failing for `max_retry_duration` (10 minutes) is dropped, and `flush` or `close` returns `error.FlushTimeout`. `Client.deinit` sends nothing: call `close` first.
- `Client.initFromActivity` targets the workflow that scheduled the activity, through the activity's client; a standalone activity has none and gets `error.NoParentWorkflow`.
- `Subscription.next` returns the next item, polling again after `SubscribeOptions.poll_cooldown` (100 ms) when the last poll had nothing more ready, and returns null once the workflow has closed. It follows the workflow across continue-as-new, and starts again from the oldest item still in the log when its offset was truncated away. After `error.UpdateFailed`, `failure()` says why. A subscription is for one thread; cancel its task to stop it.
- `WorkflowStream.truncate` drops the items before an offset; past the end of the log it fails with a non-retryable `TruncateOutOfRange` application failure. `getOffset` and the offset query give the offset the next item will get.
- To continue as new, return `stream.continueAsNew(Workflow, options, context, buildArgs)`: it rejects new polls with a `StreamDraining` failure (subscribers retry), lets waiting polls return, waits until every handler has finished, and passes `buildArgs` the stream's state to put in the next run's input, as `stream_state` above. Publishers not seen for 15 minutes are left out of the state; `getState` takes another time to live.
- A subscriber sees only what it polled before the workflow closed: items published just before the run ends can be missed by a subscriber between polls. Before returning, call `detachPollers` and wait for `Context.allHandlersFinished`, as the example does, so waiting polls return; end the workflow once subscribers are done, or give them time to poll.
- Everything a `WorkflowStream` holds lives in the run's memory (`ctx.allocator()`) until the run ends, and each publish and poll adds to it. `truncate` keeps the log, the polls and the continue-as-new state small, but frees no run memory: a long-running workflow should continue as new.

#### AWS Secrets Manager

Experimental: the names and behavior below may change. The module `temporal_aws_secrets_manager` (`contrib/aws_secrets_manager`) fetches Temporal client API keys and TLS certificates or keys from AWS Secrets Manager and populates `temporal.client.Options`. It has no external dependencies, so a package that depends on the SDK imports it directly as `b.dependency("temporal", ...).module("temporal_aws_secrets_manager")`.

Configure secret IDs in a Temporal config profile under `[profile.<name>.ext.aws_secrets_manager]` (and `[profile.<name>.ext.aws_secrets_manager.tls]`):

```toml
[profile.prod]
address = "my-namespace.a1b2c.tmprl.cloud:7233"
namespace = "my-namespace.a1b2c"

[profile.prod.ext.aws_secrets_manager]
api_key_id = "temporal/prod/api-key"
region = "us-east-1"

[profile.prod.ext.aws_secrets_manager.tls]
client_cert_id = "temporal/prod/mtls"
client_cert_json_key = "client_cert"
client_key_id = "temporal/prod/mtls"
client_key_json_key = "client_key"
server_ca_cert_id = "temporal/prod/mtls"
server_ca_cert_json_key = "server_ca"
```

Create an `Extension` and pass `ext.configExtension()` to `temporal.client.loadOptions`:

<!-- example: aws-secrets-manager-load -->
```zig
var ext = try aws_secrets_manager.Extension.init(gpa, io, .{});
defer ext.deinit();

// Strings populated by `configExtension()` live in `arena`, so `ext` can be released
// once `loadOptions` returns.
const options = try temporal.client.loadOptions(arena, .{
    .profile = "prod",
    .config_data = config_data,
    .env = env,
    .extensions = &.{ext.configExtension()},
});
var client = try temporal.client.Client.init(gpa, io, options);
defer client.close();
```

To populate a client's options without a TOML profile, pass `ext.plugin()` in `temporal.client.Options.plugins` (using explicit `Extension.init` options, environment variables, or both):

<!-- example: aws-secrets-manager-plugin -->
```zig
// Keep `ext` alive for the lifetime of every client and worker using `ext.plugin()`.
var ext = try aws_secrets_manager.Extension.init(gpa, io, .{
    .region = "us-east-1",
    .api_key_id = "temporal/prod/api-key",
    .tls_client_cert_id = "temporal/prod/mtls",
    .tls_client_cert_json_key = "client_cert",
    .tls_client_key_id = "temporal/prod/mtls",
    .tls_client_key_json_key = "client_key",
    .env = env,
});
defer ext.deinit();

var client = try temporal.client.Client.init(gpa, io, .{
    .host_port = "my-namespace.a1b2c.tmprl.cloud:7233",
    .namespace = "my-namespace.a1b2c",
    .plugins = &.{ext.plugin()},
});
defer client.close();
```

Notes:

- TOML schema: `[profile.<name>.ext.aws_secrets_manager]` accepts string keys `api_key_id`, `api_key_json_key`, `region`, `endpoint_url`, and `lambda_extension_endpoint`, and a nested `[profile.<name>.ext.aws_secrets_manager.tls]` table accepting string keys `client_cert_id`, `client_cert_json_key`, `client_key_id`, `client_key_json_key`, `server_ca_cert_id`, and `server_ca_cert_json_key`. Non-string values (or a non-table `tls` entry) fail with `error.InvalidConfig`; unknown keys fail with `error.InvalidConfig` when `LoadOptions.strict` is true and are ignored when `strict` is false (the default).
- Environment variables mirror every TOML key: `TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_ID`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_API_KEY_JSON_KEY`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_ID`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_CERT_JSON_KEY`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_KEY_ID`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_CLIENT_KEY_JSON_KEY`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_SERVER_CA_CERT_ID`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_TLS_SERVER_CA_CERT_JSON_KEY`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION`, `TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL`, and `TEMPORAL_EXT_AWS_SECRETS_MANAGER_LAMBDA_EXTENSION_ENDPOINT`.
- Precedence is explicit non-empty `Options` field > environment variable > TOML profile. Setting an environment variable to the empty string overrides and clears the corresponding TOML value (so an empty `*_ID` disables fetching that secret, and an empty `TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION` clears a TOML `region` so region resolution falls through to the secret ARN or AWS defaults).
- Transport modes (`Options.transport`):
  - `.auto` (default): if `lambda_extension_endpoint` is set in `Options`, env, or TOML, always uses the AWS Parameters and Secrets Lambda Extension and fails closed without falling back. Otherwise, auto-detects the Lambda Extension when a session token (`Options.lambda_session_token` or `AWS_SESSION_TOKEN`) is present and either `PARAMETERS_SECRETS_EXTENSION_HTTP_PORT` or `AWS_LAMBDA_FUNCTION_NAME` is non-empty, querying `http://localhost:<port>/secretsmanager/get?secretId=...` (default port `2773`, header `X-Aws-Parameters-Secrets-Token`), or uses direct SigV4 `GetSecretValue` when not auto-detected. If an auto-detected Lambda Extension request encounters a connection-level failure before any response head arrives (such as a refused or closed connection) and direct AWS credentials and region can be resolved, the extension logs a warning and falls back to direct SigV4 `GetSecretValue`; a request timeout (`Options.timeout`), cancellation, invalid Lambda configuration, HTTP error response, or post-head failure fails closed.
  - `.lambda_extension`: always calls the Lambda Extension HTTP endpoint and fails closed.
  - `.direct`: always calls AWS Secrets Manager `GetSecretValue` directly using AWS Signature Version 4.
- Direct SigV4 resolution (makes no IMDSv2, ECS task metadata, or STS network calls):
  - Credentials: explicit `Options.credentials` > `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (plus optional `AWS_SESSION_TOKEN`) > shared credentials file (`AWS_SHARED_CREDENTIALS_FILE`, else `$HOME/.aws/credentials` or `$USERPROFILE/.aws/credentials`) for `AWS_PROFILE` > `AWS_DEFAULT_PROFILE` > `"default"`. Partial credential pairs fail rather than mixing sources. Callers relying on IMDS, ECS task roles, or STS can obtain temporary credentials externally and pass them via `Options.credentials` (or use the Lambda Extension on Lambda).
  - Region: `Options.region` > `TEMPORAL_EXT_AWS_SECRETS_MANAGER_REGION` > TOML `region` > secret ARN (`arn:<partition>:secretsmanager:<region>:<account>:secret:<name>`) > `AWS_REGION` > `AWS_DEFAULT_REGION` > shared AWS config file (`AWS_CONFIG_FILE`, else `$HOME/.aws/config` or `$USERPROFILE/.aws/config`) for the resolved profile.
  - Direct endpoint URL: `Options.endpoint_url` > `TEMPORAL_EXT_AWS_SECRETS_MANAGER_ENDPOINT_URL` > TOML `endpoint_url` > `AWS_ENDPOINT_URL_SECRETSMANAGER` > `AWS_ENDPOINT_URL` > `https://secretsmanager.<region>.amazonaws.com`.
  - `Options.timeout` defaults to 10 seconds (must be positive when non-null; `null` disables per-request timeouts), and response bodies are bounded at 1 MiB.
- Secret decoding and deduplication: responses prefer non-null `SecretString` and otherwise standard base64-decode `SecretBinary`. When a `*_json_key` is set, the decoded secret is parsed as a JSON object and that string field is extracted. Empty resolved values are rejected, and `api_key` must be valid UTF-8. Within one `loadOptions` or `Client.init` / `connect` call, multiple fields naming the same secret ID (such as a combined mTLS bundle secret) fetch that secret only once.
- TLS interaction: during `loadOptions`, if the profile disables TLS (`tls.disabled = true` or `TEMPORAL_TLS=false`), TLS secret IDs are skipped (not fetched) and `options.tls` remains `null`, while `api_key_id` is still fetched. Otherwise, fetching any secret enables `options.tls` if it was `null`. Populating `tls.client_cert`, `tls.client_private_key`, or `tls.server_root_ca_cert` clears the corresponding `*_path` field (`client_cert_path`, `client_private_key_path`, or `server_root_ca_cert_path`) so `Client.connect` does not reject a path-and-data conflict. If no secret IDs are configured, no HTTP request is made and `options` is left unchanged.
- Lifetimes and `env` handling: `Extension.init` deep-copies all string fields and `Options.credentials` (only `Options.env` is borrowed), and one `Extension` is safe to share across concurrent calls. `configExtension()` allocates populated strings into `loadOptions`'s arena, so `Extension.deinit()` can run as soon as `loadOptions` returns; it uses `LoadOptions.env` and `LoadOptions.disable_env` (ignoring `Options.env` and `Options.disable_env`) and does not append `plugin()` to `options.plugins`. `plugin()` runs during `Client.init` / `connect` (reading `Options.env` or the process environment unless `Options.disable_env` is true, with no TOML table), allocates into the client's plugin arena, maps non-OOM fetch/config errors to `error.InvalidOptions`, and requires `Extension` to outlive every client and worker it is attached to.
- Live rotation: secrets are fetched when loading options or initializing a client rather than polled in the background. To pick up rotated secrets on a running client, reload options with `loadOptions` and pass the updated API key to `Client.updateApiKey` or updated TLS credentials to `Client.reconnect`.

## Coming from another Temporal SDK

The concepts of Temporal's Go, TypeScript and Python SDKs map to this SDK as below. The Zig column links the section of this README that documents each one; [docs/concepts.md](docs/concepts.md) explains the ideas behind the Zig side: the deterministic workflow `Io`, Zig errors against Temporal failures, and memory ownership.

| Concept | Go | TypeScript | Python | Zig |
| --- | --- | --- | --- | --- |
| Workflow context | `workflow.Context`, the first argument of every workflow function and workflow API call | none: the functions of `@temporalio/workflow`, such as `workflowInfo()`, read the current workflow | none: the functions of `temporalio.workflow`, such as `workflow.info()`, read the current workflow | `*workflow.Context`, the first argument of a workflow function or of a struct workflow's `run`; `ctx.io()` is the workflow's deterministic `std.Io` ([Definition](#definition), [Determinism](#determinism)) |
| Registration and definitions | a plain function, registered with `w.RegisterWorkflow` and `w.RegisterActivity` | exported functions, given to `Worker.create` as `workflowsPath` and `activities` | classes and functions marked `@workflow.defn` and `@activity.defn`, given to `Worker(...)` as `workflows` and `activities` | `workflow.Def` and `activity.Def` name a function or struct at compile time; `worker.Worker.registerWorkflow` and `registerActivity`, and the test environment's `registerWorkflow` and `registerActivity`, register it ([Definition](#definition), [Activities: Definition](#definition-1), [Running and stopping](#running-and-stopping)) |
| Errors | `temporal.ApplicationError`, made with `temporal.NewApplicationError` or `temporal.NewNonRetryableApplicationError`; the cause through `Unwrap` | `ApplicationFailure`, made with `ApplicationFailure.create` or `ApplicationFailure.nonRetryable`; the cause in `cause` | `ApplicationError`, raised with `non_retryable=True` to stop retries; the cause in `cause` | Zig error sets: a returned error fails the attempt or workflow, and the call that waited gets a narrow error (`error.ActivityFailed`) with the `temporal.failure` record read from the future; `activity.Context.fail` takes a `failure.Application` whose `non_retryable` stops retries; `failure.chain` prints the cause chain ([Activities: Failures](#failures), [Data conversion: Failures](#failures-1)) |
| Futures and selectors | `workflow.Future`, `workflow.Go`, `workflow.NewSelector` | `Promise`, `Promise.all`, `Promise.race`, `condition` | `asyncio` tasks, `asyncio.gather`, `workflow.wait_condition` | SDK futures (`workflow.ActivityFuture` and the others, with `get`), and `ctx.io()`'s `io.async`, `std.Io.Group` and `std.Io.Select`; `ctx.await` waits on workflow state ([Concurrency](#concurrency), [Timers and conditions](#timers-and-conditions)) |
| Signals, queries and updates | `workflow.GetSignalChannel`, `workflow.SetQueryHandler`, `workflow.SetUpdateHandler` | `defineSignal`, `defineQuery`, `defineUpdate`, with `setHandler` | methods marked `@workflow.signal`, `@workflow.query`, `@workflow.update` | `workflow.SignalDef`, `workflow.QueryDef` and `workflow.UpdateDef`, mapped to a struct workflow's methods or given handlers ([Signals, queries, and updates](#signals-queries-and-updates-1), and on the client [Signals, queries, and updates](#signals-queries-and-updates)) |
| Testing | `testsuite.WorkflowTestSuite` and `testsuite.TestWorkflowEnvironment` | `TestWorkflowEnvironment.createTimeSkipping` and `createLocal` from `@temporalio/testing` | `WorkflowEnvironment.start_time_skipping` and `start_local` from `temporalio.testing` | `temporal.testing.WorkflowEnvironment`, which starts a local dev server, a client and a worker, and replays each closed run's history; `testing.ActivityEnvironment` and `testing.WorkflowReplayer` ([Testing](#testing)) |

## Parity

The SDK measures its feature coverage with a set of samples, each demonstrating one feature in idiomatic Zig. `zig build samples-test` validates every sample, with its tests, against a dev server. Fifty-four samples pass today. [PARITY.md](PARITY.md) describes how parity is measured, holds the feature table that gives each feature's status in this SDK and the README.md section or sample that shows it, and lists the samples; the code is in [samples](samples).

## Versioning

Releases follow [SemVer 2.0](https://semver.org/spec/v2.0.0.html) and are tagged `v<version>`. Until the SDK reaches parity, releases are 0.x pre-releases starting at `0.1.0-alpha.1`, and a minor version may break the API. Each release supports one Zig version and one sdk-core release (`CORE_VERSION`). [CHANGELOG.md](CHANGELOG.md) lists the changes in each release, breaking changes first, and [docs/upgrading.md](docs/upgrading.md) shows how to move code across a release with breaking changes. [docs/releasing.md](docs/releasing.md) describes the policy, what counts as a breaking change, how deprecated and experimental declarations are marked, and how releases are made.

## Development

[CONTRIBUTING.md](CONTRIBUTING.md) describes how to report bugs, propose features, and open pull requests.

### Prerequisites

- [Zig](https://ziglang.org/download/) 0.17.1
- [rustup](https://rustup.rs). The Rust version is pinned in [deps/rust-toolchain.toml](deps/rust-toolchain.toml) and installed automatically.
- git, with submodules: `git submodule update --init --depth 1`

### Building and testing

```bash
zig build test           # unit tests; builds the Rust core with cargo on first run
zig build fmt            # check formatting
zig build samples-test   # build the samples and validate them against a dev server
zig build samples-cross  # pair the samples with their counterparts in another language (needs Go)
zig build readme-check   # check that the code blocks of README.md and docs/concepts.md equal their examples
zig build readme         # rewrite the code blocks of README.md and docs/concepts.md from examples/readme
zig build docs           # install the API reference (Zig autodoc) under zig-out/docs
zig build docs-check     # check the emitted reference and docs/concepts.md's links into it
```

The code blocks of README.md and [docs/concepts.md](docs/concepts.md) are copies of regions in `examples/readme/`, which `zig build test` compiles and runs, and `zig build test` fails when a copy differs from its region. `zig build docs` writes the API reference to `zig-out/docs`; serve that directory over HTTP (for example `python3 -m http.server -d zig-out/docs`) to read it, as the page loads its sources with `fetch`.

A clean build of the Rust core takes a minute or two. Later builds reuse it from `.zig-cache/cargo-target`. To skip cargo, pass a prebuilt core library with `-Dcore-lib=<path>`, or an extracted core bundle (library and header, from `scripts/package-core-bundle.sh`) with `-Dcore-bundle=<dir>`.

Fiber and workflow runtime code must pass in optimized builds too:

```bash
zig build test -Doptimize=ReleaseSafe
```

### Generated code and the Rust core

- `zig build gen-proto` regenerates `src/proto` from the sdk-core protos. The generated code is committed.
- `scripts/check-core-version.sh` checks that the sdk-core submodule, the cargo workspace in `deps/`, and the proto list agree.
- [docs/core-bump.md](docs/core-bump.md) describes moving to a new sdk-core release.

### Repository layout

- `src/` contains the SDK. `temporal.zig` is the root module, and `client`, `worker`, `workflow`, `activity`, `nexus`, `converter`, and `testing` are its public namespaces. `bridge.zig` wraps the sdk-core C API, and `proto/` holds the generated protobuf types.
- `deps/` holds the sdk-core submodule and the cargo workspace that builds its C bridge.
- `samples/` contains the samples, one per feature; [PARITY.md](PARITY.md) lists them and holds the feature table.
- `examples/readme/` contains the compiled examples that this README's code blocks copy.
- `contrib/` contains optional modules built on other libraries: `contrib/opentelemetry` is `temporal_opentelemetry`, added with `-Dopentelemetry`.
- `tools/` contains build tools: the samples runner and the README example checker.
- `scripts/` contains maintenance scripts.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for issues and pull requests, and [AGENTS.md](AGENTS.md) for how the project is built, tested, and reviewed. Work is tracked with [beads](https://github.com/gastownhall/beads) (`bd ready` lists open work).

## License

MIT. See [LICENSE](LICENSE). The vendored [sdk-core](https://github.com/temporalio/sdk-core) is also MIT licensed.
