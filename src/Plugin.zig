//! A plugin: a name, a version, and optional hooks that change a client's options before it
//! connects, change a worker's options before it starts, and wrap each run of a worker. Give
//! plugins to `client.Options.plugins`, which every worker on the client applies too, or to
//! `worker.Options.plugins` for one worker. Every plugin's name and version is reported to
//! the server with the worker, whether it has hooks or not.
//!
//! A plugin is a value: `ptr` is passed to every hook and must outlive every client and
//! worker the plugin is given to. The hooks run on the thread that calls `client.Client.connect`
//! or `init`, `worker.Worker.init`, and `worker.Worker.run` (or the task behind
//! `runInBackground`); a plugin given to several clients or workers can see its hooks called
//! concurrently.

const std = @import("std");
const client = @import("client.zig");
const worker = @import("worker.zig");
const Allocator = std.mem.Allocator;

const Plugin = @This();

/// Identifies the plugin to the server and in log records. A worker keeps one plugin per
/// name: a later plugin with a name already in its list is skipped, hooks included.
name: []const u8,
version: []const u8 = "",
/// Passed to every hook. Borrowed: it must outlive every client and worker the plugin is on.
ptr: ?*anyopaque = null,
/// Changes a client's options, in `client.Client.connect` and `client.Client.init`, before
/// they are checked or used. Plugins run in the order of `client.Options.plugins`, each on
/// the options the one before it left. Allocate what the changed options point to from
/// `arena`, whose allocations live as long as the client (and the clients
/// `client.Client.forNamespace` makes from it); the `Allocator` itself is valid only during
/// the call. Changing `options.plugins` has no effect. `error.InvalidOptions` (or
/// `error.OutOfMemory`) fails `connect` or `init` with that error, logged with the plugin's name.
configureClient: ?*const fn (ptr: ?*anyopaque, arena: Allocator, options: *client.Options) ConfigureError!void = null,
/// Changes a worker's options in `worker.Worker.init`, before the worker keeps them, as
/// `configureClient` does for a client; `arena`'s allocations live as long as the worker.
/// `task_queue` is the worker's. The worker's own checks of the options run in `run`, on the
/// options the plugins left.
configureWorker: ?*const fn (ptr: ?*anyopaque, arena: Allocator, task_queue: []const u8, options: *worker.Options) ConfigureError!void = null,
/// Wraps each `worker.Worker.run` and each run `worker.Worker.runInBackground` starts: call
/// `next.run()` at most once, and return its result or an error of your own. The first
/// plugin's hook is the outermost. Returning without calling `next` runs nothing, and the
/// run counts as failed to start (`worker.Worker.waitUntilRunning`). `w` is the worker
/// being run, valid during the call.
runWorker: ?*const fn (ptr: ?*anyopaque, w: *worker.Worker, next: Next) worker.Worker.RunError!void = null,

/// What `configureClient` and `configureWorker` return to fail the client or worker.
pub const ConfigureError = error{ OutOfMemory, InvalidOptions };

/// The rest of a worker's run, for `runWorker`: the next plugin's hook, or the run itself.
/// Valid only during the `runWorker` call it is given to.
pub const Next = struct {
    ctx: *anyopaque,
    call: *const fn (ctx: *anyopaque) worker.Worker.RunError!void,

    /// Runs the rest of the run and returns its result. Call it at most once: a second call
    /// returns `error.InvalidOptions`, logged, and runs nothing.
    pub fn run(n: Next) worker.Worker.RunError!void {
        return n.call(n.ctx);
    }
};
