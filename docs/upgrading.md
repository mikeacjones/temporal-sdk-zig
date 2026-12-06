# Upgrading

This guide shows how to move code to a release that has breaking changes. Each such release gets a section here, `## Upgrading to <version>`, newest first, with before and after code for each change that a one-line entry in [CHANGELOG.md](../CHANGELOG.md) can't describe; the release's breaking entries link to it. A release without breaking changes has no section: upgrading to it needs no code change.

When upgrading across several releases, apply the sections from the oldest to the newest. Each release supports one Zig version and one sdk-core release; the first line of each release's section in CHANGELOG.md names them. [docs/releasing.md](releasing.md#breaking-changes) defines what counts as a breaking change, and how deprecated declarations are kept for at least one minor release before they are removed.

## Upgrading to the next release

This section collects the breaking changes not yet released; preparing the release renames it to the release's version.

### Heartbeats of asynchronously completed activities return `ActivityHeartbeatResult`

`Client.recordActivityHeartbeat`, `recordActivityHeartbeatWithOptions` and `recordActivityHeartbeatById` return a `client.ActivityHeartbeatResult` instead of a `bool`. Its `cancel_requested` is the old `bool`; `paused` and `reset` say that the activity was paused or reset. Neither ends the attempt: the server still accepts its result, and until something completes, fails or cancels it, the attempt stays open (until its start-to-close timeout) and the server schedules no new one. To give the attempt up, as an activity on a worker does when it is paused, fail it with a retryable failure; like the worker's `ActivityPause` failure, that counts against the retry policy.

Before:

```zig
while (working) {
    if (try client.recordActivityHeartbeat(token, progress)) {
        try client.reportActivityCancellation(token, {});
        return;
    }
    // ... do the next piece of work
}
```

After:

```zig
while (working) {
    const beat = try client.recordActivityHeartbeat(token, progress);
    if (beat.cancel_requested) {
        try client.reportActivityCancellation(token, {});
        return;
    }
    // Paused or reset: give the attempt up by failing it, so the server can run the next
    // one (once the activity is unpaused) without waiting for its timeout.
    if (beat.paused or beat.reset) {
        try client.failActivity(token, .{ .message = "paused or reset" });
        return;
    }
    // ... do the next piece of work
}
```

### `Client.reconnect` frees the replaced connection once nothing holds it

A connection from `Client.currentConnection` (or `Client.currentConnectionUnless`, now deprecated) used to stay valid until the last client sharing it closed, even after a `reconnect` replaced it. `reconnect` now frees the replaced connection as soon as no call and no `Client.acquireConnection` holds it, so using such a connection after a later `reconnect` is a use-after-free. Code that keeps a connection across a possible `reconnect` acquires it, and releases it when done; comparing the `ptr` of an unheld connection afterwards is still fine.

Before:

```zig
const conn = try client.currentConnection();
// ... another thread, or later code, calls client.reconnect(...)
const bytes = try conn.call(gpa, io, .workflow, "GetSystemInfo", "", .{}, null);
```

After:

```zig
const conn = try client.acquireConnection();
defer client.releaseConnection(conn);
// ... another thread, or later code, calls client.reconnect(...)
const bytes = try conn.call(gpa, io, .workflow, "GetSystemInfo", "", .{}, null);
```

### `PayloadCodec.VTable.encode` and `decode` are optional

`converter.PayloadCodec.VTable.encode` and `decode` are optional function pointers, so a codec can set only `encodeWithContext` and `decodeWithContext`. Vtable initializers such as `.{ .encode = encode, .decode = decode }` compile unchanged. Code that called the vtable's fields directly no longer compiles: call the codec's methods, which also fall back to the other form when one is not set.

Before:

```zig
const encoded = try codec.vtable.encode(codec.ptr, arena, io, payloads);
```

After:

```zig
const encoded = try codec.encode(arena, io, payloads);
```

A codec that only delegated its plain functions to the context ones can drop them: without `encode`, `PayloadCodec.encode` calls `encodeWithContext` with an empty `converter.Context`, and the same for `decode`. `Client.connect` and `Client.init` return `error.InvalidOptions` for a codec in `Options.codecs` that sets neither `encode` nor `encodeWithContext`, or neither `decode` nor `decodeWithContext`.
