//! Local Temporal servers started by sdk-core for tests and samples: the dev server (the
//! Temporal CLI's `server start-dev`) and the time-skipping test server.
//!
//! The core either runs an existing executable or downloads one into a cache directory and
//! reuses it on later starts.
//!
//! The `failure: ?*?[]u8` slot that `startDevServer`, `startTestServer` and `shutdown` take
//! belongs to the caller, who sets it to null before the first call and frees it when done. It
//! must be null or hold memory from the same allocator the call uses: `gpa` for the starts, the
//! server's `gpa` for `shutdown`. Each frees what the slot holds and sets it to null before
//! doing anything else, so after the call the slot holds this call's message or null: never an
//! earlier call's text, also when the call succeeded, returned `error.OutOfMemory` or
//! `error.InvalidOptions` before reaching the core, or could not copy the core's message. This
//! is the same contract as `Worker.zig`'s.

const EphemeralServer = @This();

const std = @import("std");
const builtin = @import("builtin");
const c = @import("core_c");
const bytes = @import("bytes.zig");
const Runtime = @import("Runtime.zig");
const Completion = @import("completion.zig").Completion;
const handToCore = @import("tsan.zig").handToCore;
const takeFromCore = @import("tsan.zig").takeFromCore;
const Allocator = std.mem.Allocator;
const Io = std.Io;

ptr: *c.TemporalCoreEphemeralServer,
runtime: Runtime,
/// The server's gRPC address, such as "127.0.0.1:61234". Owned.
target: []u8,
gpa: Allocator,

pub const Executable = union(enum) {
    /// Run this binary (the Temporal CLI for the dev server, temporal-test-server otherwise).
    existing_path: []const u8,
    download: Download,

    pub const Download = struct {
        /// "default" picks the version sdk-core recommends; otherwise an exact version.
        version: []const u8 = "default",
        /// Where downloads are cached. Empty uses the system temp directory.
        dest_dir: []const u8 = "",
        /// Re-download after this many seconds. 0 keeps the cached binary forever.
        ttl_seconds: u64 = 0,
    };
};

pub const SearchAttribute = struct {
    name: []const u8,
    type: enum { Text, Keyword, Int, Double, Bool, Datetime, KeywordList },
};

pub const DevServerOptions = struct {
    executable: Executable = .{ .download = .{} },
    namespace: []const u8 = "default",
    ip: []const u8 = "127.0.0.1",
    /// 0 picks a free port.
    port: u16 = 0,
    /// Empty keeps the database in memory.
    database_filename: []const u8 = "",
    ui: bool = false,
    ui_port: u16 = 0,
    log_format: []const u8 = "pretty",
    log_level: []const u8 = "warn",
    /// Custom search attributes to register at startup.
    search_attributes: []const SearchAttribute = &.{},
    /// Extra command-line arguments for the server.
    extra_args: []const []const u8 = &.{},
    /// Milliseconds the server gets to accept a connection once spawned. 0 uses
    /// `default_startup_timeout_ms` (60 s); sdk-core's own 5 s default is never used.
    startup_timeout_ms: u64 = 0,
    /// Where the server's stdout and stderr go. See `ServerOutput`.
    output: ServerOutput = .discard,
};

pub const TestServerOptions = struct {
    executable: Executable = .{ .download = .{} },
    /// 0 picks a free port.
    port: u16 = 0,
    extra_args: []const []const u8 = &.{},
    /// Milliseconds the server gets to accept a connection once spawned. 0 uses
    /// `default_startup_timeout_ms` (60 s); sdk-core's own 5 s default is never used.
    startup_timeout_ms: u64 = 0,
    /// Where the server's stdout and stderr go. See `ServerOutput`.
    output: ServerOutput = .discard,
};

/// How long a server gets to accept a connection when the caller sets no startup timeout:
/// 60 s, the length of 600 connection attempts 100 ms apart. sdk-core's own default is 5 s,
/// which a cold `temporal server start-dev` on a loaded host exceeds without writing anything.
pub const default_startup_timeout_ms: u64 = 60_000;

pub const StartError = error{ OutOfMemory, InvalidOptions, StartFailed };

const sdk_name = "temporal-zig";
const sdk_version = @import("../temporal.zig").version;

/// Starts a dev server and waits for it to accept connections. The runtime must outlive the
/// server. A start that fails while downloading or unpacking the server executable is retried,
/// up to 3 attempts in all, 1 s and then 2 s apart, slept on `io`; any other failure returns
/// after one attempt. A cancel during that sleep stops the retries. Each attempt waits,
/// uncancelably, up to the startup timeout (`DevServerOptions.startup_timeout_ms`, 60 s by
/// default) for the server to accept a connection. On `error.StartFailed`, `failure` (if
/// given) receives the last attempt's message, allocated with `gpa`. With `options.port` 0 on
/// Linux and a literal `options.ip`, the port is picked here rather than by sdk-core and held
/// until the start returns (see `pickDevServerPort`); when it cannot be picked,
/// `error.StartFailed` comes back with the reason in `failure`. A string in `options` that is
/// not valid UTF-8 (the core reads them as Rust strings without checking) returns
/// `error.InvalidOptions` before a port is picked, and `failure` receives "dev server option
/// <path> is not valid UTF-8" (see `bytes.checkUtf8`). `failure` is cleared on entry (see the
/// module doc comment).
pub fn startDevServer(gpa: Allocator, io: Io, runtime: Runtime, options: DevServerOptions, failure: ?*?[]u8) StartError!EphemeralServer {
    bytes.clearFailure(gpa, failure);
    try bytes.checkUtf8(gpa, "dev server option", options, &.{}, failure);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var args: std.ArrayList([]const u8) = .empty;
    for (options.search_attributes) |sa| {
        try args.append(arena, "--search-attribute");
        try args.append(arena, try std.fmt.allocPrint(arena, "{s}={t}", .{ sa.name, sa.type }));
    }
    try args.appendSlice(arena, options.extra_args);

    const picked: PickedPort = if (options.port != 0) .{ .port = options.port } else try pickDevServerPort(gpa, options.ip, failure);
    defer picked.release();
    const test_server = try testServerOptions(arena, options.executable, picked.port, args.items, options.startup_timeout_ms);
    const dev: c.TemporalCoreDevServerOptions = .{
        .test_server = test_server,
        .namespace_ = bytes.ref(options.namespace),
        .ip = bytes.ref(options.ip),
        .database_filename = bytes.ref(options.database_filename),
        .ui = options.ui,
        .ui_port = options.ui_port,
        .log_format = bytes.ref(options.log_format),
        .log_level = bytes.ref(options.log_level),
    };
    return startRetrying(gpa, io, runtime, options.output, .{ .dev = &dev }, failure);
}

/// Starts the time-skipping test server. See `startDevServer`. With `options.port` 0 on macOS
/// and Linux, the port is picked here rather than by sdk-core (see `pickTestServerPort`); on
/// Linux the port stays held until the start returns. When none can be picked,
/// `error.StartFailed` comes back with the reason in `failure`. Each attempt waits,
/// uncancelably, up to the startup timeout (`TestServerOptions.startup_timeout_ms`, 60 s by
/// default) for the server to accept a connection. A string in `options` that is not valid
/// UTF-8 returns `error.InvalidOptions` before a port is picked, and `failure` receives "test
/// server option <path> is not valid UTF-8". `failure` is cleared on entry (see the module doc
/// comment).
pub fn startTestServer(gpa: Allocator, io: Io, runtime: Runtime, options: TestServerOptions, failure: ?*?[]u8) StartError!EphemeralServer {
    bytes.clearFailure(gpa, failure);
    try bytes.checkUtf8(gpa, "test server option", options, &.{}, failure);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const picked: PickedPort = if (options.port != 0) .{ .port = options.port } else try pickTestServerPort(gpa, failure);
    defer picked.release();
    const test_server = try testServerOptions(arena, options.executable, picked.port, options.extra_args, options.startup_timeout_ms);
    return startRetrying(gpa, io, runtime, options.output, .{ .test_server = test_server }, failure);
}

/// Stops the server and frees it. On `error.ShutdownFailed`, `failure` (if given) receives the
/// core's message, allocated with the server's `gpa`; the server is freed either way.
/// `failure` is cleared on entry (see the module doc comment).
pub fn shutdown(s: *EphemeralServer, io: Io, failure: ?*?[]u8) error{ OutOfMemory, ShutdownFailed }!void {
    bytes.clearFailure(s.gpa, failure);
    defer s.deinit();
    const done = try Completion(?bytes.Owned).create(s.gpa, io, freeOwned);
    handToCore(done);
    c.temporal_core_ephemeral_server_shutdown(s.ptr, done, onShutdown);
    const fail = done.waitUncancelable() orelse return;
    defer fail.deinit();
    if (failure) |f| f.* = fail.dupe(s.gpa) catch null;
    return error.ShutdownFailed;
}

/// Frees the server without stopping it first. Prefer `shutdown`.
/// The server is freed through `Runtime.release`, which keeps it until the runtime is freed if
/// the runtime forwards logs.
pub fn deinit(s: *EphemeralServer) void {
    s.runtime.release(.{ .ephemeral_server = s.ptr });
    s.gpa.free(s.target);
    s.* = undefined;
}

/// Where a server's stdout and stderr go. The core starts server processes with this
/// process's stdout and stderr, and the C API has no option to change that, so the server's
/// output is chosen by pointing this process's fds 1 and 2 elsewhere while it starts (the
/// server inherits them) and restoring them once startup finishes. Other threads writing to
/// stdout or stderr during that window are redirected too.
///
/// Starts that overlap in one process share one redirect. The first start's mode applies until
/// the last overlapping start finishes, and then fds 1 and 2 are restored to what they were
/// before the first start (an fd that was closed then is closed again). An `.inherit` start
/// that overlaps a redirected one inherits the redirected fds. Other threads' output is
/// redirected for as long as any start is running.
pub const ServerOutput = enum {
    /// Keep it out of this process's output. While the server starts, fds 1 and 2 point at an
    /// unnamed (already unlinked) temporary file, and on a failed start the last part of what
    /// it holds (at most 4 KiB, from a line start unless the last line alone is longer) is
    /// appended to the failure message. The file is shared by every start that overlaps in this
    /// process, so the reported text can hold another server's lines and is not guaranteed to
    /// be this server's output alone. The server keeps the file as its stdout and stderr for
    /// its whole life: output it writes after startup stays in the unlinked file (emptied of
    /// the startup output once the start ends) until the server exits. If the file cannot be
    /// created, output goes to /dev/null instead, and the failure message says the output was
    /// not captured. A `.discard` start that overlaps one begun with `.stderr`, whose mode then
    /// applies, sends its output to this process's stderr and has no file, so its failure
    /// message, like a `.stderr` start's, gives the core's message and the attempt line and no
    /// server output; so does a `.discard` start that could not point fds 1 and 2 elsewhere and
    /// fell back to `.stderr`. A server that outlives this process (if the process crashes)
    /// holds no pipe of its parent's open either way; `zig build` waits for a test's output
    /// pipes to close, so an inherited pipe turns a crashed test into a hung build.
    discard,
    /// Send the server's stdout (its startup banner and logs) to this process's stderr. Never
    /// leave it on stdout when stdout carries data: the Zig test runner uses it for its
    /// protocol with `zig build`.
    stderr,
    /// Leave both as they are.
    inherit,
};

/// Process-wide state of the fd 1/2 redirect shared by overlapping starts.
/// Guarded by `redirect_mutex`.
const RedirectState = struct {
    /// Starts between `begin` and `end` that take part (every mode but `.inherit`).
    active: u32 = 0,
    /// A copy of fd 1/2 (3 or above, close-on-exec), -1 when that fd was not redirected, or
    /// `fd_was_closed` when it was closed before the first start. The copies and the
    /// /dev/null fd are close-on-exec, so a server child inherits only fds 1 and 2.
    saved_out: c_int = -1,
    saved_err: c_int = -1,
    /// The `.discard` capture file of this overlap window (3 or above, close-on-exec,
    /// O_RDWR | O_APPEND, already unlinked), or -1.
    capture_fd: c_int = -1,
    /// True when fds 1 and 2 point at the capture file or /dev/null in this window, so the
    /// output of a `.discard` start that joins it is hidden; false when it reaches this
    /// process's own fds (a `.stderr` first start, or a `.discard` one that fell back to it).
    hidden: bool = false,
};
/// The most bytes of server output a failure message reports.
const capture_tail_max = 4096;
/// Makes capture file names unique within the process. Guarded by `redirect_mutex`.
var capture_seq: u32 = 0;
// Test hook, read only when builtin.is_test. Tests that set it reset it.
/// The directory the capture file is created in, instead of TMPDIR or /tmp.
var test_capture_dir: ?[*:0]const u8 = null;

/// What `OutputRedirect.readTail` found.
const CaptureTail = union(enum) {
    /// No output is reported: the start was not a `.discard` start, or it joined a window
    /// whose output reaches this process's stdout or stderr.
    no_capture_file,
    /// A `.discard` start whose output was hidden but whose capture file could not be made or
    /// read.
    not_captured,
    /// The last part of the capture file, as `OutputRedirect.readTailOf` cuts it, and the
    /// file's size.
    text: struct { bytes: []const u8, total: u64 },
};
/// A `RedirectState.saved_out` / `saved_err` value: that fd was closed before the start
/// redirected it, so `restore` closes it again instead of putting a copy back.
const fd_was_closed: c_int = -2;
/// Held only inside `OutputRedirect.begin` and `end`, never across the core call or the wait
/// for its callback, so it is safe with any `Io` and with several in one process.
var redirect_mutex: std.c.pthread_mutex_t = std.c.PTHREAD_MUTEX_INITIALIZER;
var redirect_state: RedirectState = .{};

const OutputRedirect = struct {
    /// True when this start holds a count in `redirect_state`. `end` then releases it.
    counted: bool = false,
    /// True for a `.discard` start, whose failure reports the capture file's tail.
    discard: bool = false,

    /// `.inherit` takes no part. Any other mode joins the redirect: the first start of an
    /// overlap points fds 1 and 2 by its mode, and later ones only count themselves in.
    fn begin(mode: ServerOutput) OutputRedirect {
        if (mode == .inherit) return .{};
        lock();
        defer unlock();
        if (redirect_state.active == 0) {
            const saved = redirectLocked(mode);
            redirect_state = .{ .active = 1, .saved_out = saved.out, .saved_err = saved.err, .capture_fd = saved.capture, .hidden = saved.hidden };
        } else {
            redirect_state.active += 1;
        }
        return .{ .counted = true, .discard = mode == .discard };
    }

    /// The last start of an overlap to end restores fds 1 and 2 to what they were before the
    /// first one began, and lets go of the capture file. Its truncate drops the startup output;
    /// a server still running keeps the file, and O_APPEND puts its later writes at offset 0.
    fn end(r: OutputRedirect) void {
        if (!r.counted) return;
        lock();
        defer unlock();
        std.debug.assert(redirect_state.active > 0);
        redirect_state.active -= 1;
        if (redirect_state.active > 0) return;
        const capture = redirect_state.capture_fd;
        if (capture >= 0) _ = std.c.ftruncate(capture, 0);
        restore(redirect_state.saved_out, redirect_state.saved_err);
        if (capture >= 0) _ = std.c.close(capture);
        redirect_state = .{};
    }

    /// The tail of the capture file, read into `buf`. Writes are O_APPEND, so the pread moves
    /// no offset another start relies on.
    fn readTail(r: *const OutputRedirect, buf: *[capture_tail_max]u8) CaptureTail {
        if (!r.counted or !r.discard) return .no_capture_file;
        lock();
        defer unlock();
        if (!redirect_state.hidden) return .no_capture_file;
        return readTailOf(redirect_state.capture_fd, buf);
    }

    /// The last `capture_tail_max` bytes of `fd`'s file at most, with trailing whitespace
    /// removed. When the file is longer, the window is cut forward to the next line start
    /// unless the byte before it ends a line, and kept whole when that cut would leave nothing
    /// but whitespace: part of a long last line beats none of it.
    fn readTailOf(fd: c_int, buf: *[capture_tail_max]u8) CaptureTail {
        if (fd < 0) return .not_captured;
        const end_offset = std.c.lseek(fd, 0, std.c.SEEK.END);
        if (end_offset < 0) return .not_captured;
        const total: u64 = @intCast(end_offset);
        const want: usize = @intCast(@min(total, capture_tail_max));
        const got = preadFull(fd, buf[0..want], total - want) orelse return .not_captured;
        var text: []const u8 = buf[0..got];
        if (total > capture_tail_max) {
            var before: [1]u8 = undefined;
            const at_line_start = (preadFull(fd, &before, total - want - 1) orelse return .not_captured) == 1 and before[0] == '\n';
            if (!at_line_start) if (std.mem.indexOfScalar(u8, text, '\n')) |nl| {
                const rest = text[nl + 1 ..];
                if (std.mem.trimEnd(u8, rest, &std.ascii.whitespace).len > 0) text = rest;
            };
        }
        text = std.mem.trimEnd(u8, text, &std.ascii.whitespace);
        return .{ .text = .{ .bytes = text, .total = total } };
    }

    /// Reads into `dest` from `offset` until it is full or the file ends, retrying EINTR.
    /// The byte count, or null on a read error.
    fn preadFull(fd: c_int, dest: []u8, offset: u64) ?usize {
        var got: usize = 0;
        while (got < dest.len) {
            const n = std.c.pread(fd, dest[got..].ptr, dest.len - got, @intCast(offset + got));
            if (n > 0) {
                got += @intCast(n);
            } else if (n == 0) {
                break;
            } else if (std.c.errno(n) != .INTR) {
                return null;
            }
        }
        return got;
    }

    fn lock() void {
        std.debug.assert(std.c.pthread_mutex_lock(&redirect_mutex) == .SUCCESS);
    }

    fn unlock() void {
        std.debug.assert(std.c.pthread_mutex_unlock(&redirect_mutex) == .SUCCESS);
    }

    /// Points fds 1 and 2 by `mode` and returns copies of the fds it replaced (-1 for one it
    /// left alone), the capture file it opened (-1 for none), and whether fds 1 and 2 now hide
    /// the output (the capture file or /dev/null). On failure it falls back from the capture
    /// file to /dev/null, from `.discard` to `.stderr`, and then to nothing, closing what it
    /// opened. Writes to no global but `capture_seq`; the caller holds `redirect_mutex`.
    fn redirectLocked(mode: ServerOutput) struct { out: c_int, err: c_int, capture: c_int = -1, hidden: bool = false } {
        switch (mode) {
            .inherit => return .{ .out = -1, .err = -1 },
            .stderr => {
                const saved = dupCloexec(1);
                if (saved < 0) return .{ .out = -1, .err = -1 };
                if (std.c.dup2(2, 1) < 0) {
                    _ = std.c.close(saved);
                    return .{ .out = -1, .err = -1 };
                }
                return .{ .out = saved, .err = -1 };
            },
            .discard => {
                // Record fds 1 and 2 before opening anything: with one of them closed, open
                // would take that number and the check would see it open.
                const out = saveFd(1);
                const err = saveFd(2);
                if (out == -1 or err == -1) {
                    dropSaved(out);
                    dropSaved(err);
                    return redirectLocked(.stderr);
                }
                const capture = openCaptureFile();
                const target = if (capture >= 0) capture else keepAbove2(std.c.open("/dev/null", .{ .ACCMODE = .WRONLY, .CLOEXEC = true }));
                if (target < 0) {
                    dropSaved(out);
                    dropSaved(err);
                    return redirectLocked(.stderr);
                }
                // The capture file stays open until `end`; /dev/null is not needed after.
                defer if (capture < 0) {
                    _ = std.c.close(target);
                };
                if (std.c.dup2(target, 1) < 0) {
                    if (capture >= 0) _ = std.c.close(capture);
                    dropSaved(out);
                    dropSaved(err);
                    return redirectLocked(.stderr);
                }
                if (std.c.dup2(target, 2) < 0) {
                    restore(out, -1);
                    if (capture >= 0) _ = std.c.close(capture);
                    dropSaved(err);
                    return redirectLocked(.stderr);
                }
                return .{ .out = out, .err = err, .capture = capture, .hidden = true };
            },
        }
    }

    /// `fd` moved to a close-on-exec number of 3 or above, so that closing it can never close
    /// fd 1 or 2. Negative stays negative.
    fn keepAbove2(fd: c_int) c_int {
        if (fd < 0 or fd >= 3) return fd;
        const high = dupCloexec(fd);
        _ = std.c.close(fd);
        return high;
    }

    /// Creates and unlinks the `.discard` capture file, `<TMPDIR or /tmp>/temporal-zig-server-
    /// output-<pid>-<seq>`: O_EXCL and O_NOFOLLOW so that no file or link someone else put
    /// there is used, mode 0600, up to 8 names tried. -1 when none could be made. Allocates
    /// nothing: the caller holds `redirect_mutex`.
    fn openCaptureFile() c_int {
        const dir: []const u8 = dir: {
            if (builtin.is_test) if (test_capture_dir) |d| break :dir std.mem.span(d);
            if (std.c.getenv("TMPDIR")) |d| {
                const trimmed = std.mem.trimEnd(u8, std.mem.span(d), "/");
                if (trimmed.len > 0) break :dir trimmed;
            }
            break :dir "/tmp";
        };
        var path_buf: [1024]u8 = undefined;
        for (0..8) |_| {
            capture_seq +%= 1;
            const path = std.fmt.bufPrintSentinel(&path_buf, "{s}/temporal-zig-server-output-{d}-{d}", .{ dir, std.c.getpid(), capture_seq }, 0) catch return -1;
            const flags: std.c.O = .{ .ACCMODE = .RDWR, .APPEND = true, .CREAT = true, .EXCL = true, .NOFOLLOW = true, .CLOEXEC = true };
            const fd = keepAbove2(std.c.open(path.ptr, flags, @as(c_uint, 0o600)));
            if (fd < 0) {
                if (std.c.errno(fd) == .EXIST) continue;
                return -1;
            }
            if (std.c.unlink(path.ptr) != 0) {
                // A named file would outlive the start; do without it.
                _ = std.c.close(fd);
                return -1;
            }
            return fd;
        }
        return -1;
    }

    /// A close-on-exec copy of `fd`, made in one call. A plain dup survives exec, so a server
    /// child would keep the test runner's stdout and stderr pipes open after the test process
    /// dies; a dup followed by a separate fcntl leaves a window for another thread's spawn.
    /// The copy is 3 or above: with fd 1 or 2 closed, a copy on that number would be taken
    /// for the caller's fd and closed under it.
    fn dupCloexec(fd: c_int) c_int {
        return std.c.fcntl(fd, std.c.F.DUPFD_CLOEXEC, @as(c_int, 3));
    }

    /// F_GETFD fails only with EBADF.
    fn isOpen(fd: c_int) bool {
        return std.c.fcntl(fd, std.c.F.GETFD) >= 0;
    }

    /// What `restore` needs to put `fd` back: a close-on-exec copy, `fd_was_closed` when it
    /// is closed, or -1 when the copy failed.
    fn saveFd(fd: c_int) c_int {
        if (!isOpen(fd)) return fd_was_closed;
        return dupCloexec(fd);
    }

    /// Discards a value `saveFd` returned without touching fd 1 or 2.
    fn dropSaved(saved: c_int) void {
        if (saved >= 0) _ = std.c.close(saved);
    }

    /// Puts saved copies back on fds 1 and 2 and closes them. `fd_was_closed` closes that fd
    /// again; -1 skips it.
    fn restore(saved_out: c_int, saved_err: c_int) void {
        restoreOne(1, saved_out);
        restoreOne(2, saved_err);
    }

    fn restoreOne(fd: c_int, saved: c_int) void {
        if (saved >= 0) {
            _ = std.c.dup2(saved, fd);
            _ = std.c.close(saved);
        } else if (saved == fd_was_closed) {
            _ = std.c.close(fd);
        }
    }
};

const StartResult = struct {
    server: ?*c.TemporalCoreEphemeralServer,
    target: ?bytes.Owned,
    fail: ?bytes.Owned,
    runtime: Runtime,

    fn free(r: StartResult) void {
        if (r.target) |t| t.deinit();
        if (r.fail) |f| f.deinit();
        if (r.server) |s| r.runtime.release(.{ .ephemeral_server = s });
    }
};

fn onStart(
    user_data: ?*anyopaque,
    server: ?*c.TemporalCoreEphemeralServer,
    target: ?*const c.TemporalCoreByteArray,
    fail: ?*const c.TemporalCoreByteArray,
) callconv(.c) void {
    takeFromCore(user_data.?);
    const done: *Completion(StartResult) = @ptrCast(@alignCast(user_data.?));
    // The arrays come from the runtime's pool; freeing without the runtime pointer is allowed
    // and only skips recycling the buffer.
    done.complete(.{ .server = server, .target = bytes.Owned.take(null, target), .fail = bytes.Owned.take(null, fail), .runtime = done.result.runtime });
}

fn onShutdown(user_data: ?*anyopaque, fail: ?*const c.TemporalCoreByteArray) callconv(.c) void {
    takeFromCore(user_data.?);
    const done: *Completion(?bytes.Owned) = @ptrCast(@alignCast(user_data.?));
    done.complete(bytes.Owned.take(null, fail));
}

fn freeOwned(o: ?bytes.Owned) void {
    if (o) |v| v.deinit();
}

fn finishStart(gpa: Allocator, runtime: Runtime, start: Start, result: StartResult, attempt: u32, elapsed: Io.Duration, tail: CaptureTail, failure: ?*?[]u8) StartError!EphemeralServer {
    defer if (result.fail) |f| f.deinit();
    defer if (result.target) |t| t.deinit();
    const server = result.server orelse {
        if (failure) |f| f.* = if (result.fail) |msg|
            failureMessage(gpa, msg.bytes(), attempt, elapsed, tail, startupTimeout(start, msg.bytes())) catch msg.dupe(gpa) catch null
        else
            null;
        return error.StartFailed;
    };
    const target = gpa.dupe(u8, if (result.target) |t| t.bytes() else "") catch {
        runtime.release(.{ .ephemeral_server = server });
        return error.OutOfMemory;
    };
    return .{ .ptr = server, .runtime = runtime, .target = target, .gpa = gpa };
}

const max_start_attempts = 3;
/// Sleep before attempt 2 and before attempt 3.
const start_backoff = [_]Io.Duration{ .fromSeconds(1), .fromSeconds(2) };
comptime {
    std.debug.assert(start_backoff.len == max_start_attempts - 1);
}
const bridge_failure_prefix = "Connection failed: ";
const download_failure_prefixes = [_][]const u8{
    "failed to download ephemeral server executable",
    "invalid ephemeral server download",
};

/// True when the core's start failure came from downloading or unpacking the executable,
/// which a fresh start redoes (the core removes its `.downloading` temp file on failure).
/// The C bridge puts `bridge_failure_prefix` in front of every start error (sdk-core-c-bridge's
/// testing.rs), so the core's own message follows it.
fn isDownloadFailure(message: []const u8) bool {
    const core_message = if (std.mem.startsWith(u8, message, bridge_failure_prefix)) message[bridge_failure_prefix.len..] else message;
    for (download_failure_prefixes) |prefix| if (std.mem.startsWith(u8, core_message, prefix)) return true;
    return false;
}

/// True when the core's start failure is its startup timeout: the server was spawned but
/// accepted no connection in time. Read behind `bridge_failure_prefix` as `isDownloadFailure`
/// reads it.
fn isStartupTimeout(message: []const u8) bool {
    const core_message = if (std.mem.startsWith(u8, message, bridge_failure_prefix)) message[bridge_failure_prefix.len..] else message;
    return std.mem.startsWith(u8, core_message, "ephemeral server at ") and
        std.mem.indexOf(u8, core_message, " did not start within ") != null;
}

/// What one attempt starts.
const Start = union(enum) {
    dev: *const c.TemporalCoreDevServerOptions,
    test_server: *const c.TemporalCoreTestServerOptions,
};

/// The startup timeout a start was given, and the public option that sets it.
const StartupTimeout = struct { ms: u64, option: []const u8 };

/// The timeout `start` handed the core, when `message` says the start ran out of it; else null.
fn startupTimeout(start: Start, message: []const u8) ?StartupTimeout {
    if (!isStartupTimeout(message)) return null;
    return switch (start) {
        .dev => |o| .{ .ms = o.test_server.*.startup_timeout_millis, .option = "testing.DevServer.Options.startup_timeout" },
        .test_server => |o| .{ .ms = o.startup_timeout_millis, .option = "testing.TestServer.Options.startup_timeout" },
    };
}

/// The core's start failure, then a line giving the attempt and how long its core call took
/// (a negative `elapsed` reads 0.000 s), then, when `timeout` is given (the start ran out of
/// it), a line giving the timeout and the option that raises it, then what `tail` holds, in
/// one of the forms `ServerOutput.discard` documents; nothing more for `.no_capture_file`.
fn failureMessage(gpa: Allocator, core_message: []const u8, attempt: u32, elapsed: Io.Duration, tail: CaptureTail, timeout: ?StartupTimeout) error{OutOfMemory}![]u8 {
    const ms: u64 = @intCast(@max(0, elapsed.toMilliseconds()));
    // Fits the longest lines: a u32 and a u64 in decimal, then a u64 and the option's name.
    var timing_buf: ["\nstart attempt  failed after .000 s".len + 10 + 20 + "\nthe server was given .000 s to start; raise  for a slower host".len + 20 + 64]u8 = undefined;
    var timing = std.fmt.bufPrint(&timing_buf, "\nstart attempt {d} failed after {d}.{d:0>3} s", .{ attempt, ms / 1000, ms % 1000 }) catch unreachable;
    if (timeout) |t| {
        const line = std.fmt.bufPrint(timing_buf[timing.len..], "\nthe server was given {d}.{d:0>3} s to start; raise {s} for a slower host", .{ t.ms / 1000, t.ms % 1000, t.option }) catch unreachable;
        timing = timing_buf[0 .. timing.len + line.len];
    }
    const heading = "\nserver output (stdout and stderr";
    return switch (tail) {
        .no_capture_file => std.mem.concat(gpa, u8, &.{ core_message, timing }),
        .not_captured => std.mem.concat(gpa, u8, &.{ core_message, timing, heading ++ "): not captured" }),
        .text => |t| if (t.total == 0)
            std.mem.concat(gpa, u8, &.{ core_message, timing, heading ++ "): none; nothing was written before the start failed" })
        else if (t.total <= capture_tail_max)
            std.fmt.allocPrint(gpa, "{s}{s}" ++ heading ++ ", {d} bytes):\n{s}", .{ core_message, timing, t.total, t.bytes })
        else
            std.fmt.allocPrint(gpa, "{s}{s}" ++ heading ++ ", the last {d} of {d} bytes):\n{s}", .{ core_message, timing, t.bytes.len, t.total, t.bytes }),
    };
}

/// One attempt's result, how long its core call took until the callback, and, for a failed
/// `.discard` start that was not a download failure, the tail of the server's output, which
/// points into the caller's buffer.
const Attempt = struct { result: StartResult, elapsed: Io.Duration, tail: CaptureTail };

/// Makes one start through the core and waits for its callback.
fn startOnce(gpa: Allocator, io: Io, runtime: Runtime, output: ServerOutput, start: Start, tail_buf: *[capture_tail_max]u8) error{OutOfMemory}!Attempt {
    const done = try Completion(StartResult).create(gpa, io, StartResult.free);
    // `onStart` carries the runtime over into its result, for `StartResult.free`.
    done.result = .{ .server = null, .target = null, .fail = null, .runtime = runtime };
    const redirect: OutputRedirect = .begin(output);
    defer redirect.end();
    handToCore(done);
    const started = Io.Timestamp.now(io, .awake);
    switch (start) {
        .dev => |o| c.temporal_core_ephemeral_server_start_dev_server(runtime.ptr, o, done, onStart),
        .test_server => |o| c.temporal_core_ephemeral_server_start_test_server(runtime.ptr, o, done, onStart),
    }
    // Uncancelable: the core reads the options from `arena` until it calls back, and startup
    // is bounded by its timeout (`default_startup_timeout_ms` unless the caller set one).
    const result = done.waitUncancelable();
    const elapsed = started.durationTo(Io.Timestamp.now(io, .awake));
    // The core kills the server and waits for it before it reports a failed start, so its
    // output is complete here. The capture file goes in `redirect.end()`, after this.
    const failed = result.server == null and if (result.fail) |f| !isDownloadFailure(f.bytes()) else false;
    return .{ .result = result, .elapsed = elapsed, .tail = if (failed) redirect.readTail(tail_buf) else .no_capture_file };
}

// Test hook, read only when builtin.is_test. Tests that set it reset it.
/// The next N attempts fail with a fake download error and do not call the core.
var test_injected_download_failures: std.atomic.Value(u32) = .init(0);
/// Counts every attempt, fake ones included.
var test_start_attempts: std.atomic.Value(u32) = .init(0);

/// Its own function, not inline in startRetrying: Zig 0.17.1's self-hosted x86_64 backend
/// (Debug on x86_64 Linux) keeps a comparison's result in the CPU flags and does not save it
/// before the `lock xadd` of a `fetchAdd`, which overwrites the flags. Inline, `last` read
/// false on attempt 3 and the backoff table was indexed past its end. A call saves the flags.
fn countTestAttempt() void {
    _ = test_start_attempts.fetchAdd(1, .monotonic);
}

fn takeInjectedFailure() bool {
    var n = test_injected_download_failures.load(.monotonic);
    while (n > 0) {
        n = test_injected_download_failures.cmpxchgWeak(n, n - 1, .monotonic, .monotonic) orelse return true;
    }
    return false;
}

/// The retry loop that startDevServer and startTestServer both end in.
fn startRetrying(gpa: Allocator, io: Io, runtime: Runtime, output: ServerOutput, start: Start, failure: ?*?[]u8) StartError!EphemeralServer {
    var tail_buf: [capture_tail_max]u8 = undefined;
    var attempt: u32 = 1;
    while (true) : (attempt += 1) {
        const last = attempt == max_start_attempts;
        if (builtin.is_test) {
            countTestAttempt();
            if (takeInjectedFailure()) {
                const message = try std.fmt.allocPrint(gpa, "invalid ephemeral server download: injected by a test on attempt {d}", .{attempt});
                if (last or !isDownloadFailure(message) or !backoff(io, attempt)) {
                    if (failure) |f| f.* = message else gpa.free(message);
                    return error.StartFailed;
                }
                gpa.free(message);
                continue;
            }
        }
        const once = try startOnce(gpa, io, runtime, output, start, &tail_buf);
        const result = once.result;
        // Decided on the core's own message: the server's output never makes a start retry.
        const retry = !last and result.server == null and
            if (result.fail) |f| isDownloadFailure(f.bytes()) else false;
        // A result with a server never retries, so freeing it below never drops a server.
        if (!retry or !backoff(io, attempt)) return finishStart(gpa, runtime, start, result, attempt, once.elapsed, once.tail, failure);
        result.free();
    }
}

/// Sleeps before the attempt after `attempt`. False when canceled: the cancel is re-armed so
/// the caller's next cancelation point still sees it, and no further attempt is made.
fn backoff(io: Io, attempt: u32) bool {
    io.sleep(start_backoff[attempt - 1], .awake) catch |err| switch (err) {
        error.Canceled => {
            io.recancel();
            return false;
        },
    };
    return true;
}

/// Ports `pickTestServerPort` tries before it gives up. It moves on only while a socket holds
/// the port it was handed, so running out takes that many held ports in a row.
const max_port_picks = 64;

/// How long a probe waits on its own loopback connection: for it to reach the listener's queue,
/// and for the probe side's FIN to reach the listener's side before that side closes. Both
/// arrive at once unless something is wrong; the second waits out the limit only when a server
/// spawned meanwhile kept a copy of the probe socket, which then sends no FIN.
const probe_wait_ms = 1000;

// Test hook, read only when builtin.is_test. Tests that set it reset it.
/// When not 0, the first try of `pickTestServerPort` takes this port instead of one from the
/// IPv4 allocator, and the hook goes back to 0.
var test_first_probe_port: std.atomic.Value(u16) = .init(0);

/// The port for a time-skipping server asked for a free one: picked here on macOS, picked and
/// held here on Linux (see `holdWildcardPort`), 0 (sdk-core picks) elsewhere.
///
/// sdk-core picks by binding 0.0.0.0:0, and temporal-test-server then binds [::]:<port>
/// dual-stack. macOS's IPv4 allocator does not look at IPv6 sockets, so it can hand out a port
/// an IPv6 socket holds, such as a system daemon's connection on a link-local address
/// (corespeechd's and remoted's on anri0 held 55561 and 55560). The server's bind then fails
/// with EADDRINUSE, it logs a BindException and goes on running without listening, and sdk-core,
/// which does not watch the process, waits out its startup timeout on "connection refused".
/// Each try takes a port from the IPv4 allocator, as sdk-core did, and then binds [::]:<port>
/// the way the server will; a port that bind refuses is skipped.
///
/// Every probe socket is connected before it is closed. macOS has no SOCK_CLOEXEC and Rust's
/// spawn passes every fd without close-on-exec to the new process, so a server another thread
/// spawns between a probe's socket() and its fcntl() keeps a copy of it for as long as it runs.
/// A copy left bound to the port took the IPv4 connections meant for the server given that port
/// and never answered them (16 servers started at once failed that way 4 times in 300 runs;
/// sdk-core's own probe has the same window). A connected copy has its own peer, so it neither
/// blocks the server's [::] bind nor takes its connections. The probes connect to two loopback
/// listeners of this function's own and are accepted at once. Forking a child to probe in would
/// avoid the copies too, but fork() deadlocks under the thread sanitizer on macOS when another
/// thread is inside the system's random number generator, as sdk-core's threads often are.
///
/// Linux: sdk-core's `get_free_port("0.0.0.0")` reserves the port with a listener on
/// 0.0.0.0:<port>, which it closes after leaving a TIME_WAIT on the port. Its fds are
/// close-on-exec, but a server another thread spawns while the listener is open gets a copy of
/// it in its vfork child, and the copy is only closed when that child's execve completes. Until
/// then the port stays listening after sdk-core's close, and the server given the port, spawned
/// meanwhile and starting faster, fails its [::]:<port> bind with EADDRINUSE: SO_REUSEADDR does
/// not pass a listener. In an strace of 16 starts at once that failed (Linux 7.2.12, aarch64),
/// a child cloned 0.1 ms after the listener's socket() finished its execve 65 ms later, 8 ms
/// after the server's bind had failed. Looped alone, that test failed so at its 3rd and its
/// 429th run. The TIME_WAIT also reserves the port only on 127.0.0.1, where its connection ran,
/// so a port-0 bind on 127.0.0.2, [::1], an IPv6-only [::] or the host's own address could
/// still be handed the port (each was handed every reserved port of a 64-port range); a port-0
/// bind on 0.0.0.0 or 127.0.0.1, a dual-stack one on [::] and connect()'s autobind were not.
///
/// So on Linux the port is picked and held here by a socket that is bound but never listens
/// (see `holdWildcardPort`), and sdk-core is given the port and makes no listener of its own. A
/// copy of the hold in a child does not stop the server's SO_REUSEADDR bind, and while the hold
/// is open the allocator hands the port to no other port-0 bind or connect on any address. It
/// is not done on macOS, where a bound copy inherited by a server took another server's
/// connections (above).
fn pickTestServerPort(gpa: Allocator, failure: ?*?[]u8) error{StartFailed}!PickedPort {
    const probe: PortProbe = switch (comptime builtin.os.tag) {
        .linux => switch (holdWildcardPort()) {
            .held => |picked| return picked,
            .failed => |probe| probe,
        },
        else => if (comptime builtin.os.tag.isDarwin()) probe: {
            const probe = probePorts();
            if (probe == .free) return .{ .port = probe.free };
            break :probe probe;
        } else return .{ .port = 0 },
    };
    if (failure) |f| f.* = switch (probe) {
        .free => unreachable,
        .taken => |port| std.fmt.allocPrint(gpa, "no free port for the time-skipping test server: binding [::]:<port> failed with EADDRINUSE on each of the {d} ports tried, the last {d}", .{ max_port_picks, port }),
        .failed => |call| std.fmt.allocPrint(gpa, "picking a port for the time-skipping test server failed: {s}: {t}", .{ call.name, call.err }),
    } catch null;
    return error.StartFailed;
}

/// The port for a dev server asked for a free one: picked and held here on Linux, 0 (sdk-core
/// picks) elsewhere and for an `ip` that is not a plain IP literal, such as a host name, which
/// sdk-core resolves.
///
/// sdk-core picks with `get_free_port(ip)`, the same listener-and-TIME_WAIT reservation it
/// makes for the time-skipping server, here on the dev server's own address, and has the
/// same window on Linux (see `pickTestServerPort`): a child another thread spawns while that
/// listener is open keeps a listening copy of it until its execve completes, and the CLI's
/// SO_REUSEADDR bind of the port then fails with EADDRINUSE; the CLI exits and sdk-core waits
/// out its startup timeout on "connection refused". The CLI reaches its bind about 75 ms after
/// its execve, so a copy must outlive the listener by that much, which makes this rarer than
/// for the time-skipping server: 8 dev servers started at once with sdk-core picking (Linux
/// 7.2.12, aarch64, Debug) failed so once in 3000 runs, and once in 460 under strace. There
/// another start's vfork child, cloned while the listener on 127.0.0.1 was open, completed its
/// execve 137 ms after sdk-core closed the listener, 51 ms after the CLI's bind of that port
/// had failed with EADDRINUSE.
///
/// So the port is held by a socket bound to the address the CLI binds (`holdPort`, or
/// `holdWildcardPort` for 0.0.0.0 and [::], since the CLI binds 0.0.0.0 as [::] dual-stack),
/// which never listens, and sdk-core is given it.
fn pickDevServerPort(gpa: Allocator, ip: []const u8, failure: ?*?[]u8) error{StartFailed}!PickedPort {
    if (comptime builtin.os.tag != .linux) return .{ .port = 0 };
    const address = LocalAddress.parse(ip) orelse return .{ .port = 0 };
    const held = if (address.isUnspecified()) holdWildcardPort() else holdPort(address);
    const call = switch (held) {
        .held => |picked| return picked,
        .failed => |probe| switch (probe) {
            .free => unreachable,
            .taken => unreachable,
            .failed => |call| call,
        },
    };
    if (failure) |f| f.* = std.fmt.allocPrint(gpa, "picking a port for the dev server on {s} failed: {s}: {t}", .{ ip, call.name, call.err }) catch null;
    return error.StartFailed;
}

/// The port for a server started next and, on Linux, the socket that keeps the port allocator
/// from handing it out until the server listens. Its owner calls `release` once, after the
/// server has bound the port.
pub const PickedPort = struct {
    port: u16,
    /// Linux: the fd bound on `port`, never listening; -1 when nothing is held (macOS, other
    /// OSes, or a port the caller gave).
    hold_fd: c_int = -1,

    /// Closes `hold_fd` when it is >= 0. Safe to call once on every PickedPort.
    pub fn release(p: PickedPort) void {
        if (p.hold_fd >= 0) _ = std.c.close(p.hold_fd);
    }
};

/// A local address a server binds and a hold is made on: IPv4 in host order, or IPv6 (bound
/// dual-stack).
const LocalAddress = union(enum) {
    ip4: u32,
    ip6: [16]u8,

    const ip6_any: LocalAddress = .{ .ip6 = @splat(0) };
    const ip6_loopback: LocalAddress = .{ .ip6 = .{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 } };

    /// The address `text` names when it is a plain IP literal; null for anything else, such as
    /// a host name or an IPv6 address with a scope ("fe80::1%eth0").
    fn parse(text: []const u8) ?LocalAddress {
        const address = Io.net.IpAddress.parse(text, 0) catch return null;
        return switch (address) {
            .ip4 => |a| .{ .ip4 = std.mem.readInt(u32, &a.bytes, .big) },
            .ip6 => |a| if (a.interface.index == Io.net.Interface.none.index) .{ .ip6 = a.bytes } else null,
        };
    }

    /// Whether this is 0.0.0.0 or [::].
    fn isUnspecified(a: LocalAddress) bool {
        return switch (a) {
            .ip4 => |ip| ip == 0,
            .ip6 => |ip| std.mem.allEqual(u8, &ip, 0),
        };
    }
};

/// Whether `err`, from socket(AF_INET6) or `bindLocal` on an IPv6 address, means AF_INET6
/// sockets are refused here, as `holdWildcardPort` takes it: no IPv6 in the kernel
/// (EAFNOSUPPORT) or a sandbox that denies them (EPERM, EACCES). The tests then skip their IPv6
/// addresses, as they do [::1] when it is not configured (EADDRNOTAVAIL).
fn ip6Refused(err: std.c.E) bool {
    return switch (err) {
        .AFNOSUPPORT, .PERM, .ACCES => true,
        else => false,
    };
}

/// A port held by `holdWildcardPort`, `holdPort` or `holdOn`, or the call that failed.
const Hold = union(enum) { held: PickedPort, failed: PortProbe };

/// Linux only. A socket bound to the wildcard address on a port the allocator picks, with
/// SO_REUSEADDR, never listening and never connected: the bind the server makes, as
/// [::]:<port> dual-stack, conflicts with nothing it does, and a port-0 bind on any local
/// address or a connect is not handed its port while it is open. Not listening, it takes no
/// connections, so sdk-core's readiness poll is refused until the server listens. Close-on-exec
/// from the socket() call, so a server spawned meanwhile keeps no copy once it runs; the copy
/// its child has until then, being a hold too, does not stop any server's bind.
///
/// When socket(AF_INET6) is refused, the hold is on 0.0.0.0:0 instead: refused for want of
/// IPv6 (EAFNOSUPPORT), or by a sandbox that denies AF_INET6 sockets (EPERM from a seccomp
/// profile, EACCES from an AppArmor or SELinux denial). The JVM test server then cannot make
/// an IPv6 socket either and binds 0.0.0.0, which the IPv4 hold matches; sdk-core's own pick
/// used IPv4 only, so such a sandbox started servers before the hold and still does. Any other
/// errno (EMFILE, ENFILE, ENOBUFS, ENOMEM) is a failure: IPv4 would run out the same way.
fn holdWildcardPort() Hold {
    const fd6 = std.c.socket(std.c.AF.INET6, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    if (fd6 >= 0) return holdOn(fd6, .ip6_any);
    if (!ip6Refused(std.c.errno(fd6))) return .{ .failed = failedCall("socket(AF_INET6)") };
    const fd4 = std.c.socket(std.c.AF.INET, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    if (fd4 < 0) return .{ .failed = failedCall("socket(AF_INET)") };
    return holdOn(fd4, .{ .ip4 = 0 });
}

/// Linux only. A hold, as `holdWildcardPort` makes, on `address` itself: for a server that
/// binds that one address. A port-0 bind or connect on `address` is not handed the port while
/// it is open. No fallback to IPv4 for an IPv6 address: the server cannot bind it either.
fn holdPort(address: LocalAddress) Hold {
    const domain: c_uint, const name = switch (address) {
        .ip4 => .{ std.c.AF.INET, "socket(AF_INET)" },
        .ip6 => .{ std.c.AF.INET6, "socket(AF_INET6)" },
    };
    const fd = std.c.socket(domain, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    if (fd < 0) return .{ .failed = failedCall(name) };
    return holdOn(fd, address);
}

/// Binds `fd`, a close-on-exec TCP socket of `address`'s family, to `address`:0 with
/// SO_REUSEADDR (and dual-stack for IPv6), and never listens or connects. Owns `fd`: closed on
/// failure, held by the PickedPort on success.
fn holdOn(fd: c_int, address: LocalAddress) Hold {
    const on: c_int = 1;
    const off: c_int = 0;
    if (address == .ip6 and std.c.setsockopt(fd, std.c.IPPROTO.IPV6, std.c.IPV6.V6ONLY, &off, @sizeOf(c_int)) != 0) return .{ .failed = closeAfter(fd, failedCall("setsockopt(IPV6_V6ONLY)")) };
    if (std.c.setsockopt(fd, std.c.SOL.SOCKET, std.c.SO.REUSEADDR, &on, @sizeOf(c_int)) != 0) return .{ .failed = closeAfter(fd, failedCall("setsockopt(SO_REUSEADDR)")) };
    const port: u16 = switch (address) {
        .ip4 => |ip| port: {
            var addr: std.c.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, ip) };
            if (std.c.bind(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in)) != 0) return .{ .failed = closeAfter(fd, failedCall("bind(<address>:0)")) };
            var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in);
            if (std.c.getsockname(fd, @ptrCast(&addr), &len) != 0) return .{ .failed = closeAfter(fd, failedCall("getsockname")) };
            break :port std.mem.bigToNative(u16, addr.port);
        },
        .ip6 => |ip| port: {
            var addr: std.c.sockaddr.in6 = .{ .port = 0, .flowinfo = 0, .addr = ip, .scope_id = 0 };
            if (std.c.bind(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in6)) != 0) return .{ .failed = closeAfter(fd, failedCall("bind(<address>:0)")) };
            var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in6);
            if (std.c.getsockname(fd, @ptrCast(&addr), &len) != 0) return .{ .failed = closeAfter(fd, failedCall("getsockname")) };
            break :port std.mem.bigToNative(u16, addr.port);
        },
    };
    return .{ .held = .{ .port = port, .hold_fd = fd } };
}

const PortProbe = union(enum) {
    free: u16,
    /// The server's bind would fail on this port.
    taken: u16,
    failed: struct { name: []const u8, err: std.c.E },
};

/// A loopback listener the probe sockets connect to.
const ProbePeer = struct {
    fd: c_int,
    addr: std.c.sockaddr.in6,
    len: std.c.socklen_t,

    /// Listens on 127.0.0.1:0 (`std.c.AF.INET`) or [::1]:0 (`std.c.AF.INET6`).
    fn listen(domain: c_uint) union(enum) { peer: ProbePeer, failed: PortProbe } {
        const fd = socketCloexec(domain) orelse return .{ .failed = failedCall("socket") };
        var peer: ProbePeer = .{ .fd = fd, .addr = undefined, .len = @sizeOf(std.c.sockaddr.in6) };
        const ok = ok: {
            if (domain == std.c.AF.INET) {
                const addr: std.c.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, 0x7f00_0001) };
                if (std.c.bind(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in)) != 0) break :ok false;
            } else {
                var loopback: [16]u8 = @splat(0);
                loopback[15] = 1;
                const addr: std.c.sockaddr.in6 = .{ .port = 0, .flowinfo = 0, .addr = loopback, .scope_id = 0 };
                if (std.c.bind(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in6)) != 0) break :ok false;
            }
            // Non-blocking, so an accept after poll cannot wait on a connection that went away.
            break :ok std.c.fcntl(fd, std.c.F.SETFL, @as(c_int, @bitCast(std.c.O{ .NONBLOCK = true }))) >= 0 and
                std.c.listen(fd, 8) == 0 and std.c.getsockname(fd, @ptrCast(&peer.addr), &peer.len) == 0;
        };
        if (!ok) {
            const probe = failedCall("listen on loopback");
            _ = std.c.close(fd);
            return .{ .failed = probe };
        }
        return .{ .peer = peer };
    }

    /// Connects `fd` to this listener and accepts the connection, which is closed when the
    /// returned fd is. A signal does not fail it (see `waitFor`).
    fn connect(peer: *const ProbePeer, fd: c_int) union(enum) { accepted: c_int, failed: PortProbe } {
        const connect_err: std.c.E = if (std.c.connect(fd, @ptrCast(&peer.addr), peer.len) == 0) .SUCCESS else std.c.errno(@as(c_int, -1));
        // Taken once the handshake has started: the thread can be kept from running at any
        // point, and a stall before connect() would otherwise use up the handshake's time
        // before it began (waitFor's look after the deadline then comes before the
        // handshake, which macOS completes on another thread, is done).
        const deadline = probeDeadline();
        if (connect_err != .SUCCESS) {
            switch (connect_err) {
                // macOS's connect returns EINTR on a signal even with SA_RESTART, and the
                // connection goes on; a repeated call says EALREADY or EISCONN. Wait for it and
                // read its outcome instead.
                .INTR, .ALREADY, .INPROGRESS => {
                    const err = waitFor(fd, std.c.POLL.OUT, deadline);
                    if (err != .SUCCESS) return .{ .failed = .{ .failed = .{ .name = "connect to the probe listener", .err = err } } };
                    var so_error: c_int = 0;
                    var len: std.c.socklen_t = @sizeOf(c_int);
                    if (std.c.getsockopt(fd, std.c.SOL.SOCKET, std.c.SO.ERROR, &so_error, &len) != 0) return .{ .failed = failedCall("getsockopt(SO_ERROR)") };
                    if (so_error != 0) return .{ .failed = .{ .failed = .{ .name = "connect to the probe listener", .err = @fromBackingInt(@intCast(@as(u16, @intCast(so_error)))) } } };
                },
                .ISCONN => {},
                else => |err| return .{ .failed = .{ .failed = .{ .name = "connect to the probe listener", .err = err } } },
            }
        }
        while (true) {
            const err = waitFor(peer.fd, std.c.POLL.IN, deadline);
            if (err != .SUCCESS) return .{ .failed = .{ .failed = .{ .name = "waiting for the probe connection", .err = err } } };
            const accepted = std.c.accept(peer.fd, null, null);
            if (accepted >= 0) {
                // A copy a spawned server keeps would hold the connection open for nothing.
                _ = std.c.fcntl(accepted, std.c.F.SETFD, @as(c_int, std.c.FD_CLOEXEC));
                return .{ .accepted = accepted };
            }
            switch (std.c.errno(@as(c_int, -1))) {
                .INTR, .AGAIN, .CONNABORTED => continue,
                else => |e| return .{ .failed = .{ .failed = .{ .name = "accept on the probe listener", .err = e } } },
            }
        }
    }
};

/// The end of a probe's waits on one of its connections: `probe_wait_ms` from now. Taken after
/// the call that starts what is waited for (the connect, the close or the shutdown), so that
/// a stall of the thread before that call does not count against the wait.
fn probeDeadline() i64 {
    return monotonicMs() + probe_wait_ms;
}

fn monotonicMs() i64 {
    var ts: std.c.timespec = undefined;
    // Fails only for an unknown clock.
    std.debug.assert(std.c.clock_gettime(.MONOTONIC, &ts) == 0);
    return @as(i64, ts.sec) * std.time.ms_per_s + @divTrunc(@as(i64, ts.nsec), std.time.ns_per_ms);
}

/// Waits until `fd` is ready for `events` or `deadline` passes (`.TIMEDOUT`). A signal resumes
/// the wait with the time left: poll is never restarted after a handler, and SIGCHLD, which
/// sdk-core's runtime handles, comes whenever any child of the process exits.
///
/// `.TIMEDOUT` means the fd was looked at once the deadline had passed and was not ready. The
/// calling thread can be kept from running past the deadline, by load or by signal handlers
/// (a thread sent signals faster than it handles them gets back to its own code only now and
/// then), while what it waits for arrives; the clock alone then says nothing about the fd. A
/// look at or after the deadline is a poll with no timeout, which reports a ready fd even with
/// a signal pending, so an interrupted one saw a fd that was not ready.
fn waitFor(fd: c_int, events: i16, deadline: i64) std.c.E {
    while (true) {
        const left = @max(deadline - monotonicMs(), 0);
        var pfd = [_]std.c.pollfd{.{ .fd = fd, .events = events, .revents = 0 }};
        const n = std.c.poll(&pfd, 1, @intCast(left));
        if (n > 0) return .SUCCESS;
        if (n == 0) return .TIMEDOUT;
        const err = std.c.errno(n);
        if (err != .INTR) return err;
        if (left == 0) return .TIMEDOUT;
    }
}

fn probePorts() PortProbe {
    const v4 = switch (ProbePeer.listen(std.c.AF.INET)) {
        .peer => |p| p,
        .failed => |probe| return probe,
    };
    defer _ = std.c.close(v4.fd);
    const v6 = switch (ProbePeer.listen(std.c.AF.INET6)) {
        .peer => |p| p,
        .failed => |probe| return probe,
    };
    defer _ = std.c.close(v6.fd);
    var probe: PortProbe = .{ .taken = 0 };
    for (0..max_port_picks) |i| {
        const first: u16 = if (builtin.is_test and i == 0) test_first_probe_port.swap(0, .monotonic) else 0;
        probe = probePort(&v4, &v6, first);
        if (probe != .taken) break;
    }
    return probe;
}

/// One try of `probePorts`: a port from the IPv4 allocator (or `port` when not 0), then the
/// server's bind on it. Its sockets are connected to `v4` and `v6` and closed before it returns.
fn probePort(v4: *const ProbePeer, v6: *const ProbePeer, port_in: u16) PortProbe {
    // The IPv4 allocator never hands out a port an IPv4 socket holds. The IPv6 one does (it
    // does not look at IPv4 sockets), and under load it walked through runs of ports held by
    // loopback connections, so the port comes from the IPv4 side, as sdk-core's did: the
    // connect binds the socket to a free port.
    const s4 = socketCloexec(std.c.AF.INET) orelse return failedCall("socket(AF_INET)");
    const a4 = accepted: {
        if (port_in != 0) {
            const addr: std.c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port_in), .addr = 0 };
            if (std.c.bind(s4, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in)) != 0) return closeAfter(s4, failedCall("bind(0.0.0.0:<port>)"));
        }
        switch (v4.connect(s4)) {
            .accepted => |fd| break :accepted fd,
            .failed => |probe| return closeAfter(s4, probe),
        }
    };
    defer closePair(s4, a4);
    const port = port: {
        var addr: std.c.sockaddr.in = undefined;
        var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in);
        if (std.c.getsockname(s4, @ptrCast(&addr), &len) != 0) return failedCall("getsockname");
        break :port std.mem.bigToNative(u16, addr.port);
    };
    // Then the bind temporal-test-server makes: [::]:<port>, dual-stack, SO_REUSEADDR.
    const s6 = socketCloexec(std.c.AF.INET6) orelse return failedCall("socket(AF_INET6)");
    const off: c_int = 0;
    const on: c_int = 1;
    if (std.c.setsockopt(s6, std.c.IPPROTO.IPV6, std.c.IPV6.V6ONLY, &off, @sizeOf(c_int)) != 0) return closeAfter(s6, failedCall("setsockopt(IPV6_V6ONLY)"));
    if (std.c.setsockopt(s6, std.c.SOL.SOCKET, std.c.SO.REUSEADDR, &on, @sizeOf(c_int)) != 0) return closeAfter(s6, failedCall("setsockopt(SO_REUSEADDR)"));
    const addr: std.c.sockaddr.in6 = .{ .port = std.mem.nativeToBig(u16, port), .flowinfo = 0, .addr = @splat(0), .scope_id = 0 };
    if (std.c.bind(s6, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in6)) != 0) {
        const err = std.c.errno(@as(c_int, -1));
        return closeAfter(s6, if (err == .ADDRINUSE) .{ .taken = port } else .{ .failed = .{ .name = "bind([::]:<port>)", .err = err } });
    }
    const a6 = switch (v6.connect(s6)) {
        .accepted => |fd| fd,
        .failed => |probe| return closeAfter(s6, probe),
    };
    closePair(s6, a6);
    return .{ .free = port };
}

/// Closes a probe socket and then, once its FIN has arrived, the listener's side of its
/// connection. Only the probe's side then goes through TIME_WAIT, on the picked port, which the
/// server's SO_REUSEADDR bind passes and which keeps the IPv4 allocator from handing the port
/// out again meanwhile, as sdk-core's reservation did. Closing both at once made both sides
/// close actively, and each try then also held a listener's port for 30 s; with many servers
/// starting, that ran the ephemeral range out (EADDRNOTAVAIL).
fn closePair(probe_fd: c_int, accepted_fd: c_int) void {
    _ = std.c.close(probe_fd);
    _ = waitFor(accepted_fd, std.c.POLL.IN, probeDeadline());
    _ = std.c.close(accepted_fd);
}

/// Closes `fd` and returns `probe`, whose errno was read before the close.
fn closeAfter(fd: c_int, probe: PortProbe) PortProbe {
    _ = std.c.close(fd);
    return probe;
}

/// A TCP socket with close-on-exec set right after it is made (macOS has no SOCK_CLOEXEC).
/// Null with errno set on failure.
fn socketCloexec(domain: c_uint) ?c_int {
    const fd = std.c.socket(domain, std.c.SOCK.STREAM, 0);
    if (fd < 0) return null;
    if (std.c.fcntl(fd, std.c.F.SETFD, @as(c_int, std.c.FD_CLOEXEC)) < 0) {
        const saved = std.c._errno().*;
        _ = std.c.close(fd);
        std.c._errno().* = saved;
        return null;
    }
    return fd;
}

fn failedCall(name: []const u8) PortProbe {
    return .{ .failed = .{ .name = name, .err = std.c.errno(@as(c_int, -1)) } };
}

pub const ReservePortError = error{ReservePortFailed};

/// A port on 127.0.0.1 for a server started next, such as the dev server's `--http-port` or the
/// core's Prometheus exporter, which bind it with SO_REUSEADDR (Go's and Rust's listeners
/// do). A port only bound and closed is free again at once, and under the parallel tests' load
/// another socket took it before the dev server bound it; the server then exited on EADDRINUSE
/// and sdk-core waited out its startup timeout on "connection refused".
///
/// Linux: the port is held by a socket bound to 127.0.0.1 that never listens (`holdPort`) until
/// the caller calls `release`, which it does once the server has bound the port; the server's
/// SO_REUSEADDR bind passes the hold, and the allocator hands the port to no other bind(port 0)
/// or connect meanwhile. Elsewhere nothing is held and the port is left in TIME_WAIT, as
/// sdk-core's `get_free_port` leaves the gRPC port it hands the dev server, with the same
/// effect for the TIME_WAIT's length (30 s on macOS). On failure, logs the call that failed
/// with its errno.
pub fn reserveLoopbackPort() ReservePortError!PickedPort {
    const loopback: u32 = 0x7f00_0001;
    const probe: PortProbe = switch (comptime builtin.os.tag) {
        .linux => switch (holdPort(.{ .ip4 = loopback })) {
            .held => |picked| return picked,
            .failed => |probe| probe,
        },
        else => if (comptime builtin.os.tag.isDarwin()) reserveByConnect() else reserveByAccept(loopback),
    };
    switch (probe) {
        .free => |port| return .{ .port = port },
        .taken => unreachable,
        .failed => |call| {
            std.log.scoped(.temporal).warn("reserving a port on 127.0.0.1 failed: {s}: {t}", .{ call.name, call.err });
            return error.ReservePortFailed;
        },
    }
}

/// sdk-core's reservation, and `reserveLoopbackPort`'s on OSes other than Linux and macOS. A
/// listener on 127.0.0.1:0 with SO_REUSEADDR, a connection to it, and the accepted side closes
/// first, so the TIME_WAIT is on the listener's port with SO_REUSEADDR, inherited. Linux's
/// connect skips a port a bind created; a TIME_WAIT left by a connect would not stop another
/// connect to a different peer from sharing its port. Every fd is close-on-exec from the
/// start, but a child another thread spawns while the listener is open keeps a copy of it until
/// its execve completes, and the server's bind is refused meanwhile (see `pickTestServerPort`),
/// so Linux holds the port with `holdPort` instead. `ip4` is the
/// listener's address in host order: 127.0.0.1, or 0.0.0.0 as sdk-core's reservation for the
/// time-skipping server binds (its connection then runs over 127.0.0.1 all the same).
fn reserveByAccept(ip4: u32) PortProbe {
    std.debug.assert(ip4 == 0 or ip4 == 0x7f00_0001);
    const listener = std.c.socket(std.c.AF.INET, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    if (listener < 0) return failedCall("socket(AF_INET)");
    defer _ = std.c.close(listener);
    const on: c_int = 1;
    if (std.c.setsockopt(listener, std.c.SOL.SOCKET, std.c.SO.REUSEADDR, &on, @sizeOf(c_int)) != 0) return failedCall("setsockopt(SO_REUSEADDR)");
    var addr: std.c.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, ip4) };
    if (std.c.bind(listener, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in)) != 0) return failedCall(if (ip4 == 0) "bind(0.0.0.0:0)" else "bind(127.0.0.1:0)");
    if (std.c.listen(listener, 1) != 0) return failedCall("listen");
    var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in);
    if (std.c.getsockname(listener, @ptrCast(&addr), &len) != 0) return failedCall("getsockname");

    const client = std.c.socket(std.c.AF.INET, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    if (client < 0) return failedCall("socket(AF_INET)");
    defer _ = std.c.close(client);
    // Blocking: a loopback connect to a listener with room in its queue completes at once.
    while (std.c.connect(client, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in)) != 0) switch (std.c.errno(@as(c_int, -1))) {
        .INTR => continue,
        // An interrupted connect goes on; a repeated call reports it done.
        .ISCONN => break,
        else => return failedCall("connect to the reserving listener"),
    };
    const accepted = while (true) {
        const fd = std.c.accept4(listener, null, null, std.c.SOCK.CLOEXEC);
        if (fd >= 0) break fd;
        if (std.c.errno(fd) != .INTR) return failedCall("accept on the reserving listener");
    };
    defer _ = std.c.close(accepted);
    // The accepted side's FIN goes first; once the client's answering FIN is in, that side is
    // in TIME_WAIT before the port is returned.
    if (std.c.shutdown(accepted, std.c.SHUT.WR) != 0) return failedCall("shutdown(accepted)");
    if (waitFor(client, std.c.POLL.IN, probeDeadline()) != .SUCCESS) return failedCall("waiting for the accepted side's FIN");
    if (std.c.shutdown(client, std.c.SHUT.WR) != 0) return failedCall("shutdown(client)");
    if (waitFor(accepted, std.c.POLL.IN, probeDeadline()) != .SUCCESS) return failedCall("waiting for the client's FIN");
    return .{ .free = std.mem.bigToNative(u16, addr.port) };
}

/// macOS: the IPv4 probe of `pickTestServerPort`, whose socket closes first and so leaves its
/// TIME_WAIT on the port its connect was given. macOS has no SOCK_CLOEXEC, and a listener a
/// spawned server kept a copy of would take the connections meant for that server (see
/// `pickTestServerPort`); a connected copy does not.
fn reserveByConnect() PortProbe {
    const v4 = switch (ProbePeer.listen(std.c.AF.INET)) {
        .peer => |p| p,
        .failed => |probe| return probe,
    };
    defer _ = std.c.close(v4.fd);
    const s4 = socketCloexec(std.c.AF.INET) orelse return failedCall("socket(AF_INET)");
    const a4 = switch (v4.connect(s4)) {
        .accepted => |fd| fd,
        .failed => |probe| return closeAfter(s4, probe),
    };
    defer closePair(s4, a4);
    var addr: std.c.sockaddr.in = undefined;
    var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in);
    if (std.c.getsockname(s4, @ptrCast(&addr), &len) != 0) return failedCall("getsockname");
    return .{ .free = std.mem.bigToNative(u16, addr.port) };
}

fn testServerOptions(
    arena: Allocator,
    executable: Executable,
    port: u16,
    extra_args: []const []const u8,
    startup_timeout_ms: u64,
) StartError!*c.TemporalCoreTestServerOptions {
    for (extra_args) |a| if (std.mem.indexOfScalar(u8, a, '\n') != null) return error.InvalidOptions;
    const joined = try std.mem.join(arena, "\n", extra_args);
    const opts = try arena.create(c.TemporalCoreTestServerOptions);
    opts.* = .{
        .existing_path = bytes.ref(""),
        .sdk_name = bytes.ref(sdk_name),
        .sdk_version = bytes.ref(sdk_version),
        .download_version = bytes.ref(""),
        .download_dest_dir = bytes.ref(""),
        .port = port,
        .extra_args = bytes.ref(joined),
        .download_ttl_seconds = 0,
        .startup_timeout_millis = if (startup_timeout_ms == 0) default_startup_timeout_ms else startup_timeout_ms,
    };
    switch (executable) {
        .existing_path => |p| {
            if (p.len == 0) return error.InvalidOptions;
            opts.existing_path = bytes.ref(p);
        },
        .download => |d| {
            opts.download_version = bytes.ref(d.version);
            opts.download_dest_dir = bytes.ref(d.dest_dir);
            opts.download_ttl_seconds = d.ttl_seconds;
        },
    }
    return opts;
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "a dev server starts, reports its address, and shuts down" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();

    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startDevServer(testing.allocator, testing.io, rt, .{
        .search_attributes = &.{.{ .name = "CustomerId", .type = .Keyword }},
    }, &failure) catch |err| {
        std.debug.print("dev server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    try testing.expect(std.mem.startsWith(u8, server.target, "127.0.0.1:"));
    try server.shutdown(testing.io, null);
}

/// Binds a fresh TCP socket to 127.0.0.1:`port` and listens, with SO_REUSEADDR when `reuse`;
/// the errno.
fn bindLoopback(port: u16, reuse: bool) std.c.E {
    const fd = switch (bindLocal(.{ .ip4 = 0x7f00_0001 }, port, reuse)) {
        .bound => |fd| fd,
        .failed => |err| return err,
    };
    defer _ = std.c.close(fd);
    if (std.c.listen(fd, 1) != 0) return std.c.errno(@as(c_int, -1));
    return .SUCCESS;
}

/// Binds a fresh TCP socket to `address`:`port`, with SO_REUSEADDR when `reuse`, without
/// listening: the open socket, or the errno of socket() or bind(). Where AF_INET6 sockets are
/// refused (see `ip6Refused`), an IPv6 address fails with socket()'s errno.
fn bindLocal(address: LocalAddress, port: u16, reuse: bool) union(enum) { bound: c_int, failed: std.c.E } {
    const domain: c_uint = if (address == .ip4) std.c.AF.INET else std.c.AF.INET6;
    const fd = std.c.socket(domain, std.c.SOCK.STREAM, 0);
    if (fd < 0) return .{ .failed = std.c.errno(fd) };
    const on: c_int = 1;
    const off: c_int = 0;
    if (reuse) std.debug.assert(std.c.setsockopt(fd, std.c.SOL.SOCKET, std.c.SO.REUSEADDR, &on, @sizeOf(c_int)) == 0);
    const rc = switch (address) {
        .ip4 => |ip| rc: {
            const addr: std.c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, ip) };
            break :rc std.c.bind(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in));
        },
        .ip6 => |ip| rc: {
            std.debug.assert(std.c.setsockopt(fd, std.c.IPPROTO.IPV6, std.c.IPV6.V6ONLY, &off, @sizeOf(c_int)) == 0);
            const addr: std.c.sockaddr.in6 = .{ .port = std.mem.nativeToBig(u16, port), .flowinfo = 0, .addr = ip, .scope_id = 0 };
            break :rc std.c.bind(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in6));
        },
    };
    if (rc != 0) {
        const err = std.c.errno(rc);
        _ = std.c.close(fd);
        return .{ .failed = err };
    }
    return .{ .bound = fd };
}

/// Binds a fresh TCP socket as temporal-test-server does on `port`: [::] dual-stack with
/// SO_REUSEADDR, or 0.0.0.0 where AF_INET6 sockets are refused. Not listening.
fn bindServer(port: u16) union(enum) { bound: c_int, failed: std.c.E } {
    return switch (bindLocal(.ip6_any, port, true)) {
        .bound => |fd| .{ .bound = fd },
        .failed => |err| if (ip6Refused(err)) switch (bindLocal(.{ .ip4 = 0 }, port, true)) {
            .bound => |fd| .{ .bound = fd },
            .failed => |err4| .{ .failed = err4 },
        } else .{ .failed = err },
    };
}

/// The errno of temporal-test-server's bind on `port` (see `bindServer`) and listen; the
/// socket is closed again.
fn serverBindError(port: u16) std.c.E {
    const fd = switch (bindServer(port)) {
        .bound => |fd| fd,
        .failed => |err| return err,
    };
    defer _ = std.c.close(fd);
    if (std.c.listen(fd, 1) != 0) return std.c.errno(@as(c_int, -1));
    return .SUCCESS;
}

/// The errno of binding `address`:`port` without SO_REUSEADDR; the socket is closed again.
fn bindError(address: LocalAddress, port: u16) std.c.E {
    switch (bindLocal(address, port, false)) {
        .bound => |fd| {
            _ = std.c.close(fd);
            return .SUCCESS;
        },
        .failed => |err| return err,
    }
}

test "a reserved loopback port refuses other binds and takes the SO_REUSEADDR bind of the server it is for" {
    // The race the reservation closes: a port that was only bound and closed is free at once,
    // and a bind (or connect) elsewhere took the dev server's --http-port before the server
    // bound it. While reserved, a bind without SO_REUSEADDR is refused, as the allocator's own
    // choice of a port is; the server's bind, which sets it, succeeds.
    const reserved = try reserveLoopbackPort();
    defer reserved.release();
    const port = reserved.port;
    if (builtin.os.tag == .linux) {
        // Held, not listening: a copy of the hold, as a child another thread spawns meanwhile
        // has until its execve completes, does not refuse the server's bind and listen, where
        // a copy of sdk-core's reservation listener would.
        try testing.expect(reserved.hold_fd >= 0);
        const copy = std.c.dup(reserved.hold_fd);
        try testing.expect(copy >= 0);
        defer _ = std.c.close(copy);
        try testing.expectEqual(std.c.E.ADDRINUSE, bindLoopback(port, false));
        try testing.expectEqual(std.c.E.SUCCESS, bindLoopback(port, true));
        return;
    }
    try testing.expectEqual(std.c.E.ADDRINUSE, bindLoopback(port, false));
    try testing.expectEqual(std.c.E.SUCCESS, bindLoopback(port, true));
}

test "a dev server serves its HTTP API on a reserved port" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    const reserved = try reserveLoopbackPort();
    defer reserved.release();
    const port = reserved.port;
    var port_text: [8]u8 = undefined;
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startDevServer(testing.allocator, testing.io, rt, .{
        .extra_args = &.{ "--http-port", try std.fmt.bufPrint(&port_text, "{d}", .{port}) },
    }, &failure) catch |err| {
        std.debug.print("dev server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    defer server.shutdown(testing.io, null) catch {};
    // The server holds the port now.
    try testing.expectEqual(std.c.E.ADDRINUSE, bindLoopback(port, true));
}

test "a missing executable fails with the core's message" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .existing_path = "/nonexistent/temporal" },
    }, &failure));
    try testing.expect(failure != null);
    // The core's message, then the capture file's report: nothing was ever spawned.
    const none = "\nserver output (stdout and stderr): none; nothing was written before the start failed";
    try testing.expect(std.mem.endsWith(u8, failure.?, none));
    try testing.expect(failure.?.len > none.len);
}

/// Whether `output` holds the Temporal CLI's own words for a frontend port it cannot bind.
fn holdsBindError(output: []const u8) bool {
    return std.mem.indexOf(u8, output, "address already in use") != null or
        std.mem.indexOf(u8, output, "can't set frontend port") != null;
}

test "a dev server start on a port another socket holds reports the server's own error" {
    // The CLI exits at once on the taken port and sdk-core, which does not watch it, reports
    // only its startup limit; the server's own words come from the capture file.
    const listener = socketCloexec(std.c.AF.INET) orelse return error.TestUnexpectedResult;
    defer _ = std.c.close(listener);
    var addr: std.c.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, 0x7f00_0001) };
    var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in);
    try testing.expectEqual(0, std.c.bind(listener, @ptrCast(&addr), len));
    try testing.expectEqual(0, std.c.listen(listener, 1));
    try testing.expectEqual(0, std.c.getsockname(listener, @ptrCast(&addr), &len));
    const port = std.mem.bigToNative(u16, addr.port);

    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();

    // First the cached CLI itself, run directly on the held port with the arguments sdk-core
    // gives it, waited for until it exits: its bind error is proven with no startup window,
    // and its cold start (disk cache, first-run scan) is paid before anything is timed. The
    // timeout only bounds a CLI that wrongly starts serving.
    var real_buf: [SlowStartCli.path_max]u8 = undefined;
    const real = try SlowStartCli.realCli(rt, &real_buf);
    var port_text: [8]u8 = undefined;
    const port_arg = try std.fmt.bufPrint(&port_text, "{d}", .{port});
    const direct = try std.process.run(testing.allocator, testing.io, .{
        .argv = &.{
            real,
            "server",
            "start-dev",
            "--port",
            port_arg,
            "--namespace",
            "default",
            "--ip",
            "127.0.0.1",
            "--log-format",
            "pretty",
            "--log-level",
            "warn",
            "--headless",
        },
        .timeout = .{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } },
    });
    defer testing.allocator.free(direct.stdout);
    defer testing.allocator.free(direct.stderr);
    if (!holdsBindError(direct.stdout) and !holdsBindError(direct.stderr)) {
        std.debug.print("{s} on held port {d}: {any}\nstdout: {s}\nstderr: {s}\n", .{ real, port, direct.term, direct.stdout, direct.stderr });
        return error.TestUnexpectedResult;
    }

    // Then the start through sdk-core, which reports those words from the capture file once its
    // startup limit ends. The warm CLI reaches its bind in well under the 2 s it is given.
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    const started = Io.Timestamp.now(testing.io, .awake);
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, .{
        .port = port,
        .startup_timeout_ms = 2_000,
    }, &failure));
    const measured_ms = started.durationTo(Io.Timestamp.now(testing.io, .awake)).toMilliseconds();
    const message = failure orelse return error.TestUnexpectedResult;
    errdefer std.debug.print("failure: {s}\n", .{message});
    try testing.expect(std.mem.indexOf(u8, message, "\nserver output (stdout and stderr") != null);
    try testing.expect(holdsBindError(message));
    // The core polled for its whole startup limit before it gave up.
    const reported_ms = reportedElapsedMs(message) orelse return error.TestUnexpectedResult;
    try testing.expect(reported_ms >= 2000);
    try testing.expect(reported_ms <= measured_ms);
}

/// The milliseconds in a failure message's "start attempt N failed after S.mmm s" line, or null
/// when it has no such line.
fn reportedElapsedMs(message: []const u8) ?i64 {
    const marker = "\nstart attempt ";
    const at = std.mem.indexOf(u8, message, marker) orelse return null;
    const rest = message[at + marker.len ..];
    const after = " failed after ";
    const after_at = std.mem.indexOf(u8, rest, after) orelse return null;
    _ = std.fmt.parseInt(u32, rest[0..after_at], 10) catch return null;
    const value = rest[after_at + after.len ..];
    const dot = std.mem.indexOfScalar(u8, value, '.') orelse return null;
    if (value.len < dot + 1 + 3 + 2 or !std.mem.eql(u8, value[dot + 4 ..][0..2], " s")) return null;
    if (value.len > dot + 6 and value[dot + 6] != '\n') return null;
    const seconds = std.fmt.parseInt(i64, value[0..dot], 10) catch return null;
    const millis = std.fmt.parseInt(i64, value[dot + 1 ..][0..3], 10) catch return null;
    return seconds * 1000 + millis;
}

test "a start that fails at once reports how long the attempt took" {
    // A missing executable fails before anything is spawned. A bad CLI argument would not fail
    // at once: sdk-core polls for its startup limit without watching the process.
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    const started = Io.Timestamp.now(testing.io, .awake);
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .existing_path = "/nonexistent/temporal" },
    }, &failure));
    const measured_ms = started.durationTo(Io.Timestamp.now(testing.io, .awake)).toMilliseconds();
    const message = failure orelse return error.TestUnexpectedResult;
    errdefer std.debug.print("failure: {s}\n", .{message});
    const line = std.mem.indexOf(u8, message, "\nstart attempt 1 failed after ") orelse return error.TestUnexpectedResult;
    const heading = std.mem.indexOf(u8, message, "\nserver output (stdout and stderr") orelse return error.TestUnexpectedResult;
    // After the core's message, before the server-output heading.
    try testing.expect(line > 0);
    try testing.expect(line < heading);
    try testing.expect(std.mem.startsWith(u8, message, bridge_failure_prefix));
    const reported_ms = reportedElapsedMs(message) orelse return error.TestUnexpectedResult;
    try testing.expect(reported_ms >= 0);
    try testing.expect(reported_ms <= measured_ms);
}

test "arguments with newlines are rejected" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    try testing.expectError(error.InvalidOptions, startDevServer(testing.allocator, testing.io, rt, .{
        .extra_args = &.{"--bad\narg"},
    }, null));
}

/// Expects `startDevServer` to refuse `options` before picking a port or reaching the core,
/// with `message`.
fn expectDevServerRefuses(rt: Runtime, message: []const u8, options: DevServerOptions) !void {
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.InvalidOptions, startDevServer(testing.allocator, testing.io, rt, options, &failure));
    try testing.expectEqualStrings(message, failure orelse return error.TestExpectedMessage);
}

// sdk-core turns the servers' option strings into Rust &str without checking them, so bytes
// that are not UTF-8 were undefined behaviour in the core instead of an error here. Past the
// check, each start here fails with `error.StartFailed` (the address is not this host's and
// the executable doesn't exist), so `error.InvalidOptions` shows the check came first.
test "server options with a string that is not UTF-8 are refused" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    const base: DevServerOptions = .{ .executable = .{ .existing_path = "/nonexistent/temporal" }, .ip = "192.0.2.1" };
    var o = base;
    o.namespace = "default\xff";
    try expectDevServerRefuses(rt, "dev server option namespace is not valid UTF-8", o);
    o = base;
    o.ip = "127.0.0.\xc1";
    try expectDevServerRefuses(rt, "dev server option ip is not valid UTF-8", o);
    o = base;
    o.database_filename = "db-\xfe.sqlite";
    try expectDevServerRefuses(rt, "dev server option database_filename is not valid UTF-8", o);
    o = base;
    o.log_format = "\x80";
    try expectDevServerRefuses(rt, "dev server option log_format is not valid UTF-8", o);
    o = base;
    o.log_level = "warn\xff";
    try expectDevServerRefuses(rt, "dev server option log_level is not valid UTF-8", o);
    o = base;
    o.executable = .{ .existing_path = "/usr/bin/\xfftemporal" };
    try expectDevServerRefuses(rt, "dev server option executable.existing_path is not valid UTF-8", o);
    o = base;
    o.executable = .{ .download = .{ .version = "1.\xff" } };
    try expectDevServerRefuses(rt, "dev server option executable.download.version is not valid UTF-8", o);
    o = base;
    o.executable = .{ .download = .{ .dest_dir = "/tmp/\xfe" } };
    try expectDevServerRefuses(rt, "dev server option executable.download.dest_dir is not valid UTF-8", o);
    o = base;
    o.search_attributes = &.{ .{ .name = "Fine", .type = .Keyword }, .{ .name = "Bad\xff", .type = .Text } };
    try expectDevServerRefuses(rt, "dev server option search_attributes[1].name is not valid UTF-8", o);
    o = base;
    o.extra_args = &.{ "--headless", "--x=\xc0" };
    try expectDevServerRefuses(rt, "dev server option extra_args[1] is not valid UTF-8", o);

    // Port 0 would pick a port here first; the check runs before that.
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.InvalidOptions, startTestServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .existing_path = "/nonexistent/temporal-test-server" },
        .extra_args = &.{"\xff"},
    }, &failure));
    try testing.expectEqualStrings("test server option extra_args[0] is not valid UTF-8", failure orelse return error.TestExpectedMessage);
    try testing.expectError(error.InvalidOptions, startTestServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .download = .{ .dest_dir = "\xfe" } },
    }, &failure));
    try testing.expectEqualStrings("test server option executable.download.dest_dir is not valid UTF-8", failure orelse return error.TestExpectedMessage);

    // Valid non-ASCII strings pass the check and fail later, as before.
    o = base;
    o.namespace = "пространство-é";
    o.search_attributes = &.{.{ .name = "插件", .type = .Keyword }};
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, o, &failure));
}

// The starts and `shutdown` wrote the slot only on a core failure, so a reused slot kept an
// earlier call's text after an early return or a success.
test "a start rejected before reaching the core clears a reused failure slot" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = try testing.allocator.dupe(u8, "an earlier failure");
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.InvalidOptions, startDevServer(testing.allocator, testing.io, rt, .{
        .extra_args = &.{"--bad\narg"},
    }, &failure));
    try testing.expectEqual(null, failure);

    failure = try testing.allocator.dupe(u8, "an earlier failure");
    // A fixed port, so no port is picked here before the arguments are checked.
    try testing.expectError(error.InvalidOptions, startTestServer(testing.allocator, testing.io, rt, .{
        .port = 1,
        .extra_args = &.{"--bad\narg"},
    }, &failure));
    try testing.expectEqual(null, failure);
}

test "a shutdown that succeeds clears a reused failure slot" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startDevServer(testing.allocator, testing.io, rt, .{}, &failure) catch |err| {
        std.debug.print("dev server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    failure = try testing.allocator.dupe(u8, "an earlier failure");
    try server.shutdown(testing.io, &failure);
    try testing.expectEqual(null, failure);
}

test "a time-skipping test server starts and shuts down" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startTestServer(testing.allocator, testing.io, rt, .{}, &failure) catch |err| {
        std.debug.print("test server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    try testing.expect(server.target.len > 0);
    try server.shutdown(testing.io, null);
}

/// One of the concurrent starts of "time-skipping servers started at once all accept
/// connections" and "dev servers started at once all accept connections".
const ConcurrentStart = struct {
    rt: Runtime,
    dev: bool = false,
    server: ?EphemeralServer = null,
    failure: ?[]u8 = null,
    err: ?StartError = null,

    fn run(s: *ConcurrentStart) void {
        const started = if (s.dev)
            startDevServer(testing.allocator, testing.io, s.rt, .{}, &s.failure)
        else
            startTestServer(testing.allocator, testing.io, s.rt, .{}, &s.failure);
        s.server = started catch |err| {
            s.err = err;
            return;
        };
    }

    /// Starts `starts` at once, one thread each, and checks that every server started, accepts
    /// a connection, and has a target of its own.
    fn all(starts: []ConcurrentStart) !void {
        var threads: [16]?std.Thread = @splat(null);
        std.debug.assert(starts.len <= threads.len);
        defer for (starts) |*s| {
            if (s.server) |*server| server.shutdown(testing.io, null) catch {
                // best-effort shutdown
            };
            if (s.failure) |f| testing.allocator.free(f);
        };
        for (threads[0..starts.len], starts) |*t, *s| t.* = std.Thread.spawn(.{}, run, .{s}) catch null;
        for (threads[0..starts.len], starts) |t, *s| {
            if (t) |thread| thread.join() else s.run();
        }
        for (starts, 0..) |*s, i| {
            const server = s.server orelse {
                std.debug.print("{s} {d} failed to start: {s}\n", .{ if (s.dev) "dev server" else "test server", i, s.failure orelse @errorName(s.err.?) });
                return error.TestUnexpectedResult;
            };
            const address = try Io.net.IpAddress.parseLiteral(server.target);
            const stream = try address.connect(testing.io, .{ .mode = .stream });
            stream.close(testing.io);
            // Two starts handed the same port would share one server.
            for (starts[0..i]) |other| try testing.expect(!std.mem.eql(u8, other.server.?.target, server.target));
        }
    }
};

test "time-skipping servers started at once all accept connections" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var starts: [16]ConcurrentStart = @splat(.{ .rt = rt });
    try ConcurrentStart.all(&starts);
}

test "dev servers started at once all accept connections" {
    // Each start's port is held while the others spawn their servers (see pickDevServerPort).
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var starts: [8]ConcurrentStart = @splat(.{ .rt = rt, .dev = true });
    try ConcurrentStart.all(&starts);
}

test "LocalAddress.parse takes plain IP literals only" {
    try testing.expectEqual(LocalAddress{ .ip4 = 0x7f00_0001 }, LocalAddress.parse("127.0.0.1").?);
    try testing.expectEqual(LocalAddress{ .ip4 = 0 }, LocalAddress.parse("0.0.0.0").?);
    try testing.expectEqual(LocalAddress.ip6_any, LocalAddress.parse("::").?);
    try testing.expectEqual(LocalAddress.ip6_loopback, LocalAddress.parse("::1").?);
    try testing.expect(LocalAddress.parse("0.0.0.0").?.isUnspecified());
    try testing.expect(LocalAddress.parse("::").?.isUnspecified());
    try testing.expect(!LocalAddress.parse("127.0.0.1").?.isUnspecified());
    try testing.expect(!LocalAddress.parse("::1").?.isUnspecified());
    try testing.expectEqual(null, LocalAddress.parse("localhost"));
    try testing.expectEqual(null, LocalAddress.parse(""));
    try testing.expectEqual(null, LocalAddress.parse("fe80::1%lo"));
}

/// The dev server's bind on `address`:`port` and listen: [::] dual-stack for the unspecified
/// addresses (see `bindServer`), the address itself otherwise, with SO_REUSEADDR. The listening
/// socket, or the errno.
fn devServerListen(address: LocalAddress, port: u16) union(enum) { listening: c_int, failed: std.c.E } {
    const fd = if (address.isUnspecified()) switch (bindServer(port)) {
        .bound => |fd| fd,
        .failed => |err| return .{ .failed = err },
    } else switch (bindLocal(address, port, true)) {
        .bound => |fd| fd,
        .failed => |err| return .{ .failed = err },
    };
    if (std.c.listen(fd, 128) != 0) {
        const err = std.c.errno(@as(c_int, -1));
        _ = std.c.close(fd);
        return .{ .failed = err };
    }
    return .{ .listening = fd };
}

/// The errno of `devServerListen`; the socket is closed again.
fn devServerListenError(address: LocalAddress, port: u16) std.c.E {
    return switch (devServerListen(address, port)) {
        .listening => |fd| {
            _ = std.c.close(fd);
            return .SUCCESS;
        },
        .failed => |err| err,
    };
}

/// The local port of the bound socket `fd`.
fn localPort(fd: c_int) !u16 {
    // The port is at the same offset in sockaddr.in and sockaddr.in6.
    var addr: std.c.sockaddr.in6 = undefined;
    var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in6);
    try testing.expectEqual(0, std.c.getsockname(fd, @ptrCast(&addr), &len));
    return std.mem.bigToNative(u16, addr.port);
}

/// A loopback address a client reaches a server on `address` by: 127.0.0.1 for the IPv4 and
/// the unspecified addresses, [::1] for [::1].
fn clientAddress(address: LocalAddress) LocalAddress {
    return if (address == .ip6 and !address.isUnspecified()) address else .{ .ip4 = 0x7f00_0001 };
}

/// Connects a fresh blocking socket to `address`:`port`: the socket, or the errno.
fn connectLocal(address: LocalAddress, port: u16) union(enum) { connected: c_int, failed: std.c.E } {
    const domain: c_uint = if (address == .ip4) std.c.AF.INET else std.c.AF.INET6;
    const fd = std.c.socket(domain, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    if (fd < 0) return .{ .failed = std.c.errno(fd) };
    const rc = switch (address) {
        .ip4 => |ip| rc: {
            const addr: std.c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, ip) };
            break :rc std.c.connect(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in));
        },
        .ip6 => |ip| rc: {
            const addr: std.c.sockaddr.in6 = .{ .port = std.mem.nativeToBig(u16, port), .flowinfo = 0, .addr = ip, .scope_id = 0 };
            break :rc std.c.connect(fd, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in6));
        },
    };
    if (rc != 0) {
        const err = std.c.errno(rc);
        _ = std.c.close(fd);
        return .{ .failed = err };
    }
    return .{ .connected = fd };
}

test "a port held for the dev server passes the server's bind while a copy of the hold is open, where a copy of sdk-core's listener refuses it" {
    // The cause of dev server starts on Linux that could fail with "connection refused" after
    // the startup timeout (see pickDevServerPort): sdk-core's get_free_port(ip) listens on
    // ip:<port>, and a child another thread spawned meanwhile keeps a copy of the listener
    // until its execve completes. The dups stand for that copy.
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_][]const u8{ "127.0.0.1", "0.0.0.0", "::1", "::" }) |text| {
        errdefer std.debug.print("dev server address {s}\n", .{text});
        const address = LocalAddress.parse(text).?;
        // [::1] may not be configured in a container, and a sandbox may refuse AF_INET6.
        const usable = bindError(address, 0);
        if (address == .ip6 and (usable == .ADDRNOTAVAIL or ip6Refused(usable))) continue;
        try testing.expectEqual(std.c.E.SUCCESS, usable);

        // (a) sdk-core's reservation: a SO_REUSEADDR listener on the address, closed, with a
        // copy still open.
        {
            const listener = switch (bindLocal(address, 0, true)) {
                .bound => |fd| fd,
                .failed => |err| {
                    std.debug.print("binding the reservation listener failed: {t}\n", .{err});
                    return error.TestUnexpectedResult;
                },
            };
            try testing.expectEqual(0, std.c.listen(listener, 128));
            const port = try localPort(listener);
            const copy = std.c.dup(listener);
            try testing.expect(copy >= 0);
            var copy_open = true;
            defer if (copy_open) {
                _ = std.c.close(copy);
            };
            _ = std.c.close(listener);
            try testing.expectEqual(std.c.E.ADDRINUSE, devServerListenError(address, port));
            _ = std.c.close(copy);
            copy_open = false;
            try testing.expectEqual(std.c.E.SUCCESS, devServerListenError(address, port));
        }

        // (b) the dev server's pick: a hold, with a copy open, passes the server's bind and
        // listen, and the server, not the hold, takes the connection.
        const picked = try pickDevServerPort(testing.allocator, text, null);
        defer picked.release();
        try testing.expect(picked.hold_fd >= 0);
        try testing.expect(picked.port != 0);
        {
            const copy = std.c.dup(picked.hold_fd);
            try testing.expect(copy >= 0);
            defer _ = std.c.close(copy);
            const server = switch (devServerListen(address, picked.port)) {
                .listening => |fd| fd,
                .failed => |err| {
                    std.debug.print("the server's bind of port {d} failed: {t}\n", .{ picked.port, err });
                    return error.TestUnexpectedResult;
                },
            };
            defer _ = std.c.close(server);
            const client = switch (connectLocal(clientAddress(address), picked.port)) {
                .connected => |fd| fd,
                .failed => |err| {
                    std.debug.print("connecting to the server failed: {t}\n", .{err});
                    return error.TestUnexpectedResult;
                },
            };
            defer _ = std.c.close(client);
            const accepted = std.c.accept4(server, null, null, std.c.SOCK.CLOEXEC);
            try testing.expect(accepted >= 0);
            _ = std.c.close(accepted);
        }

        // (c) while the hold is open, the port goes to no port-0 bind or connect on the address.
        try testing.expectEqual(std.c.E.ADDRINUSE, bindError(address, picked.port));
        const tries = 200;
        {
            var fds: [tries]c_int = @splat(-1);
            defer for (fds) |fd| if (fd >= 0) {
                _ = std.c.close(fd);
            };
            for (&fds) |*fd| {
                fd.* = switch (bindLocal(address, 0, false)) {
                    .bound => |bound| bound,
                    .failed => |err| {
                        std.debug.print("a port-0 bind failed: {t}\n", .{err});
                        return error.TestUnexpectedResult;
                    },
                };
                try testing.expect(try localPort(fd.*) != picked.port);
            }
        }
        const target_port = try connectAutobinds(clientAddress(address), tries, picked.port);
        // With the clients and the listener closed, the connections leave nothing on
        // target_port that refuses a server's SO_REUSEADDR bind of it on [::]. Were they left
        // closing, a later port-0 pick that does not see them (an AF_INET 0.0.0.0 pick and a
        // ::1 connection) could land on the port and fail the server's bind.
        try testing.expectEqual(std.c.E.SUCCESS, devServerListenError(.ip6_any, target_port));
    }
}

/// Makes `tries` connections to a listener on `target`, port 0 and without SO_REUSEADDR,
/// expecting the local port each connect autobinds not to be `avoid` and each to be a port of
/// its own, then resets the connections and closes the clients and the listener. The
/// listener's port.
fn connectAutobinds(target: LocalAddress, comptime tries: usize, avoid: u16) !u16 {
    const listener = switch (bindLocal(target, 0, false)) {
        .bound => |fd| fd,
        .failed => |err| {
            std.debug.print("binding the connect target failed: {t}\n", .{err});
            return error.TestUnexpectedResult;
        },
    };
    defer _ = std.c.close(listener);
    try testing.expectEqual(0, std.c.listen(listener, tries));
    const target_port = try localPort(listener);
    var fds: [tries]c_int = @splat(-1);
    defer for (fds) |fd| if (fd >= 0) {
        _ = std.c.close(fd);
    };
    // The accepted ends, closed before the clients (defers run in reverse). Each has SO_LINGER
    // 0, so its close is a reset, not an orderly close: an orderly close would leave it in
    // FIN_WAIT2 or TIME_WAIT on the listener's port for a minute, and a few hundred of those
    // refuse a server's SO_REUSEADDR bind of that port, since the listener they came from has
    // no SO_REUSEADDR. A reset leaves nothing, as closing the listener with the connections
    // still queued did.
    var accepted: [tries]c_int = @splat(-1);
    defer for (accepted) |fd| if (fd >= 0) {
        _ = std.c.close(fd);
    };
    const abort: std.c.linger = .{ .onoff = 1, .linger = 0 };
    for (&fds, &accepted) |*fd, *server_end| {
        fd.* = switch (connectLocal(target, target_port)) {
            .connected => |connected| connected,
            .failed => |err| {
                std.debug.print("a connect failed: {t}\n", .{err});
                return error.TestUnexpectedResult;
            },
        };
        try testing.expect(try localPort(fd.*) != avoid);
        // Each connection is taken off the accept queue, whose length the kernel caps at
        // net.core.somaxconn (128 on some hosts): left there, the connects after that many
        // wait out their SYN retries and fail. Both ends stay open until after the loop: a
        // client whose connection is reset gives up its autobound port, even with its fd
        // open, and the next connect could then be given the same one.
        server_end.* = std.c.accept4(listener, null, null, std.c.SOCK.CLOEXEC);
        try testing.expect(server_end.* >= 0);
        try testing.expectEqual(0, std.c.setsockopt(server_end.*, std.c.SOL.SOCKET, std.c.SO.LINGER, &abort, @sizeOf(std.c.linger)));
    }
    // Every connect was given a port of its own, and still holds it: getsockname still names
    // a port the kernel has given up, so the hold is checked with a bind.
    var ports: [tries]u16 = undefined;
    for (fds, &ports) |fd, *port| {
        port.* = try localPort(fd);
        try testing.expectEqual(std.c.E.ADDRINUSE, bindError(target, port.*));
    }
    std.mem.sortUnstable(u16, &ports, {}, std.sort.asc(u16));
    for (ports[0 .. tries - 1], ports[1..]) |lower, higher| try testing.expect(lower < higher);
    return target_port;
}

test "the dev-server port-hold test leaves no port that a server's SO_REUSEADDR bind on [::] is refused" {
    // Part (c) of the test above connects a few hundred times to one loopback port. Were those
    // connections left closing (FIN_WAIT2 or TIME_WAIT) on that port, they would refuse a
    // server's SO_REUSEADDR bind of it on [::] for a minute, and a later port-0 pick that does
    // not see them (an AF_INET 0.0.0.0 pick and a ::1 connection) could land on the port and
    // fail the server's bind, as part (a) did now and then when the test was run again. This
    // makes the same connections and checks their port, so it needs no other test to run first.
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]LocalAddress{ .{ .ip4 = 0x7f00_0001 }, .ip6_loopback }) |target| {
        errdefer std.debug.print("connect target {any}\n", .{target});
        const usable = bindError(target, 0);
        if (target == .ip6 and (usable == .ADDRNOTAVAIL or ip6Refused(usable))) continue;
        try testing.expectEqual(std.c.E.SUCCESS, usable);
        const port = try connectAutobinds(target, 200, 0);
        try testing.expectEqual(std.c.E.SUCCESS, devServerListenError(.ip6_any, port));
    }
}

test "a dev server start on an address this host does not have fails at the port pick" {
    // The pick binds the address itself, so the start fails at once, as sdk-core's own pick
    // did, instead of waiting out the startup timeout.
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    nonlocal: {
        const fd = std.c.open("/proc/sys/net/ipv4/ip_nonlocal_bind", .{}, @as(std.c.mode_t, 0));
        if (fd < 0) break :nonlocal;
        defer _ = std.c.close(fd);
        var buf: [4]u8 = undefined;
        const n = std.c.read(fd, &buf, buf.len);
        if (n > 0 and buf[0] == '1') return error.SkipZigTest;
    }
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .existing_path = "/nonexistent/temporal" },
        .ip = "192.0.2.1",
    }, &failure));
    const message = failure orelse return error.TestUnexpectedResult;
    errdefer std.debug.print("failure: {s}\n", .{message});
    try testing.expect(std.mem.startsWith(u8, message, "picking a port for the dev server on 192.0.2.1 failed: bind"));
}

test "a port held for the time-skipping server is refused to binds on every local address and takes the server's bind" {
    // The server binds [::]:<port> dual-stack. Linux checks a port-0 bind only against sockets
    // on an overlapping address, and refuses an explicit bind without SO_REUSEADDR by the same
    // rule, so these binds fail exactly when the allocator would also not hand the port to a
    // port-0 bind on that address. sdk-core's TIME_WAIT reservation fails them on 127.0.0.2
    // and [::1] (see the next test).
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const picked = try pickTestServerPort(testing.allocator, null);
    defer picked.release();
    try testing.expect(picked.hold_fd >= 0);
    // A copy of the hold, as a server spawned meanwhile by another thread has in its child
    // until its execve completes.
    const copy = std.c.dup(picked.hold_fd);
    try testing.expect(copy >= 0);
    defer _ = std.c.close(copy);
    try testing.expect(picked.port != 0);
    try testing.expectEqual(std.c.E.ADDRINUSE, bindError(.{ .ip4 = 0x7f00_0001 }, picked.port));
    try testing.expectEqual(std.c.E.ADDRINUSE, bindError(.{ .ip4 = 0x7f00_0002 }, picked.port));
    // [::1] may not be configured in a container; the kernel then refuses the address itself.
    // A sandbox may refuse AF_INET6 sockets altogether; the hold and the server are then IPv4.
    const v6 = bindError(.ip6_loopback, picked.port);
    if (v6 != .ADDRNOTAVAIL and !ip6Refused(v6)) try testing.expectEqual(std.c.E.ADDRINUSE, v6);

    // The server's own bind and listen succeed beside the hold and its copy, and its listener,
    // not the hold, takes the connection sdk-core's readiness poll makes.
    const server = switch (bindServer(picked.port)) {
        .bound => |fd| fd,
        .failed => |err| {
            std.debug.print("the server's bind of port {d} failed: {t}\n", .{ picked.port, err });
            return error.TestUnexpectedResult;
        },
    };
    defer _ = std.c.close(server);
    try testing.expectEqual(0, std.c.listen(server, 1));
    const client = std.c.socket(std.c.AF.INET, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    try testing.expect(client >= 0);
    defer _ = std.c.close(client);
    const addr: std.c.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, picked.port), .addr = std.mem.nativeToBig(u32, 0x7f00_0001) };
    try testing.expectEqual(0, std.c.connect(client, @ptrCast(&addr), @sizeOf(std.c.sockaddr.in)));
    const accepted = std.c.accept4(server, null, null, std.c.SOCK.CLOEXEC);
    try testing.expect(accepted >= 0);
    _ = std.c.close(accepted);
}

test "sdk-core's reservation listener, still open in a child spawned meanwhile, refuses the server's bind" {
    // The cause of time-skipping starts that failed on Linux with "Connection refused" after
    // the startup timeout (see pickTestServerPort). sdk-core's get_free_port listens on
    // 0.0.0.0:<port> and closes the listener before the server is spawned, but a child another
    // thread spawned meanwhile keeps a copy of it until its execve completes, and the server's
    // SO_REUSEADDR bind does not pass a listener. The dup stands for that copy.
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const listener = std.c.socket(std.c.AF.INET, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
    try testing.expect(listener >= 0);
    const on: c_int = 1;
    try testing.expectEqual(0, std.c.setsockopt(listener, std.c.SOL.SOCKET, std.c.SO.REUSEADDR, &on, @sizeOf(c_int)));
    var addr: std.c.sockaddr.in = .{ .port = 0, .addr = 0 };
    var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in);
    try testing.expectEqual(0, std.c.bind(listener, @ptrCast(&addr), len));
    try testing.expectEqual(0, std.c.listen(listener, 128));
    try testing.expectEqual(0, std.c.getsockname(listener, @ptrCast(&addr), &len));
    const port = std.mem.bigToNative(u16, addr.port);
    const copy = std.c.dup(listener);
    try testing.expect(copy >= 0);
    var copy_open = true;
    defer if (copy_open) {
        _ = std.c.close(copy);
    };
    _ = std.c.close(listener);
    try testing.expectEqual(std.c.E.ADDRINUSE, serverBindError(port));
    _ = std.c.close(copy);
    copy_open = false;
    try testing.expectEqual(std.c.E.SUCCESS, serverBindError(port));
}

test "sdk-core's TIME_WAIT reservation leaves the port free on other local addresses" {
    // A second gap in sdk-core's reservation, beside the listener copy of the test before:
    // it leaves a TIME_WAIT on the port it gives the server, but the connection runs over
    // loopback, so the TIME_WAIT is on 127.0.0.1:<port> only. A socket on another local address can take the port, and
    // the server's [::]:<port> bind then fails with EADDRINUSE. This pins kernel behaviour
    // (Linux checks binds per address): if a kernel ever reserves the port on every address,
    // this test fails and can be deleted.
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const port = switch (reserveByAccept(0)) {
        .free => |port| port,
        .taken => unreachable,
        .failed => |call| {
            std.debug.print("reserving failed: {s}: {t}\n", .{ call.name, call.err });
            return error.TestUnexpectedResult;
        },
    };
    try testing.expectEqual(std.c.E.ADDRINUSE, bindError(.{ .ip4 = 0x7f00_0001 }, port));
    const v6 = bindError(.ip6_loopback, port);
    if (v6 != .ADDRNOTAVAIL and !ip6Refused(v6)) try testing.expectEqual(std.c.E.SUCCESS, v6);
    const other = switch (bindLocal(.{ .ip4 = 0x7f00_0002 }, port, false)) {
        .bound => |fd| fd,
        .failed => |err| {
            std.debug.print("bind(127.0.0.2:{d}) failed: {t}\n", .{ port, err });
            return error.TestUnexpectedResult;
        },
    };
    defer _ = std.c.close(other);
    try testing.expectEqual(std.c.E.ADDRINUSE, serverBindError(port));
}

test "the time-skipping server's port is held on IPv4 where a sandbox refuses AF_INET6 sockets" {
    // A seccomp profile refuses socket(AF_INET6) with EPERM, an AppArmor or SELinux denial with
    // EACCES. sdk-core's own pick used IPv4 only and started the server there, so the hold
    // must fall back to IPv4 too (see holdWildcardPort). A seccomp filter installed without
    // SECCOMP_FILTER_FLAG_TSYNC binds only the thread that installs it, so the pick runs on a
    // thread of its own that refuses AF_INET6 sockets and the rest of the process is untouched.
    if (builtin.os.tag != .linux or Ip6RefusedPick.audit_arch == null) return error.SkipZigTest;
    for ([_]std.c.E{ .PERM, .ACCES }) |refusal| {
        var pick: Ip6RefusedPick = .{ .refusal = refusal };
        const thread = try std.Thread.spawn(.{}, Ip6RefusedPick.run, .{&pick});
        thread.join();
        defer if (pick.failure) |f| testing.allocator.free(f);
        if (pick.install_err != .SUCCESS) {
            std.debug.print("installing the seccomp filter failed: {t}\n", .{pick.install_err});
            return error.SkipZigTest;
        }
        // The filter works: the thread's own AF_INET6 socket was refused as asked.
        try testing.expectEqual(refusal, pick.ip6_err);
        const picked = pick.picked orelse {
            std.debug.print("with socket(AF_INET6) refused by {t}, picking failed: {s}\n", .{ refusal, pick.failure orelse "(no message)" });
            return error.TestUnexpectedResult;
        };
        defer picked.release();
        try testing.expect(picked.port != 0);
        try testing.expect(picked.hold_fd >= 0);
        var addr: std.c.sockaddr.in6 = undefined;
        var len: std.c.socklen_t = @sizeOf(std.c.sockaddr.in6);
        try testing.expectEqual(0, std.c.getsockname(picked.hold_fd, @ptrCast(&addr), &len));
        try testing.expectEqual(std.c.AF.INET, addr.family);
        // Held on 0.0.0.0: the allocator gives the port to no IPv4 bind, and the server's own
        // 0.0.0.0:<port> SO_REUSEADDR bind and listen succeed beside it.
        try testing.expectEqual(std.c.E.ADDRINUSE, bindError(.{ .ip4 = 0x7f00_0001 }, picked.port));
        try testing.expectEqual(std.c.E.ADDRINUSE, bindError(.{ .ip4 = 0x7f00_0002 }, picked.port));
        const server = switch (bindLocal(.{ .ip4 = 0 }, picked.port, true)) {
            .bound => |fd| fd,
            .failed => |err| {
                std.debug.print("the server's bind of 0.0.0.0:{d} failed: {t}\n", .{ picked.port, err });
                return error.TestUnexpectedResult;
            },
        };
        defer _ = std.c.close(server);
        try testing.expectEqual(0, std.c.listen(server, 1));
    }
}

/// A `pickTestServerPort` made on a thread whose socket(AF_INET6) calls a seccomp filter
/// refuses with `refusal`; Linux only.
const Ip6RefusedPick = struct {
    refusal: std.c.E,
    /// The errno of installing the filter; SUCCESS when it is in place.
    install_err: std.c.E = .SUCCESS,
    /// The errno of the thread's own socket(AF_INET6) once the filter is in place.
    ip6_err: std.c.E = .SUCCESS,
    picked: ?PickedPort = null,
    failure: ?[]u8 = null,

    /// AUDIT_ARCH of this target, which the filter checks before it reads a syscall number:
    /// the 64-bit little-endian ABIs CI and the test containers run, null elsewhere (Zig
    /// 0.17.1's `std.os.linux.AUDIT.ARCH.current` does not compile).
    const audit_arch: ?u32 = switch (builtin.cpu.arch) {
        .aarch64 => @as(u32, @backingInt(std.elf.EM.AARCH64)) | 0xc000_0000,
        .x86_64 => @as(u32, @backingInt(std.elf.EM.X86_64)) | 0xc000_0000,
        else => null,
    };

    fn run(pick: *Ip6RefusedPick) void {
        const linux = std.os.linux;
        const Filter = extern struct { code: u16, jt: u8, jf: u8, k: u32 };
        const Program = extern struct { len: c_ushort, filter: [*]const Filter };
        const ld_abs = linux.BPF.LD | linux.BPF.W | linux.BPF.ABS;
        const jeq = linux.BPF.JMP | linux.BPF.JEQ | linux.BPF.K;
        const ret = linux.BPF.RET | linux.BPF.K;
        // The low 32 bits of the first argument, the address family.
        const arg0_low: u32 = @offsetOf(linux.SECCOMP.data, "arg0") + @as(u32, if (comptime builtin.cpu.arch.endian() == .big) 4 else 0);
        const filter = [_]Filter{
            .{ .code = ld_abs, .jt = 0, .jf = 0, .k = @offsetOf(linux.SECCOMP.data, "arch") },
            .{ .code = jeq, .jt = 0, .jf = 5, .k = audit_arch.? },
            .{ .code = ld_abs, .jt = 0, .jf = 0, .k = @offsetOf(linux.SECCOMP.data, "nr") },
            .{ .code = jeq, .jt = 0, .jf = 3, .k = @backingInt(linux.SYS.socket) },
            .{ .code = ld_abs, .jt = 0, .jf = 0, .k = arg0_low },
            .{ .code = jeq, .jt = 0, .jf = 1, .k = linux.AF.INET6 },
            .{ .code = ret, .jt = 0, .jf = 0, .k = linux.SECCOMP.RET.ERRNO | @as(u32, @backingInt(pick.refusal)) },
            .{ .code = ret, .jt = 0, .jf = 0, .k = linux.SECCOMP.RET.ALLOW },
        };
        const program: Program = .{ .len = filter.len, .filter = &filter };
        // Needed to install a filter without CAP_SYS_ADMIN; it too binds this thread only.
        pick.install_err = linux.errno(linux.prctl(@backingInt(linux.PR.SET_NO_NEW_PRIVS), 1, 0, 0, 0));
        if (pick.install_err != .SUCCESS) return;
        pick.install_err = linux.errno(linux.seccomp(linux.SECCOMP.SET_MODE_FILTER, 0, &program));
        if (pick.install_err != .SUCCESS) return;
        const fd6 = std.c.socket(std.c.AF.INET6, std.c.SOCK.STREAM | std.c.SOCK.CLOEXEC, 0);
        if (fd6 >= 0) _ = std.c.close(fd6) else pick.ip6_err = std.c.errno(fd6);
        pick.picked = pickTestServerPort(testing.allocator, &pick.failure) catch null;
    }
};

test "a time-skipping server starts while an IPv6-only socket holds the port the IPv4 probe picks" {
    // macOS's IPv4 allocator does not look at IPv6 sockets, so sdk-core's 0.0.0.0:0 probe could
    // hand out a port an IPv6 socket held, as a system daemon's did, and the server's [::] bind
    // then failed (see pickTestServerPort). The hook hands the probe such a port first, so the
    // test needs no guess at what the allocator gives next and takes no port another process
    // may have just been given. Linux keeps one port space for both families.
    if (!builtin.os.tag.isDarwin()) return error.SkipZigTest;
    // A port the IPv4 allocator gives, then held by an IPv6-only socket, as the daemon's was.
    var holder: c_int = -1;
    defer if (holder >= 0) {
        _ = std.c.close(holder);
    };
    var held: u16 = 0;
    for (0..16) |_| {
        const v4 = std.c.socket(std.c.AF.INET, std.c.SOCK.STREAM, 0);
        try testing.expect(v4 >= 0);
        var addr4: std.c.sockaddr.in = .{ .port = 0, .addr = 0 };
        var len4: std.c.socklen_t = @sizeOf(std.c.sockaddr.in);
        const got = std.c.bind(v4, @ptrCast(&addr4), len4) == 0 and std.c.getsockname(v4, @ptrCast(&addr4), &len4) == 0;
        _ = std.c.close(v4);
        try testing.expect(got);
        const port = std.mem.bigToNative(u16, addr4.port);
        const fd = std.c.socket(std.c.AF.INET6, std.c.SOCK.STREAM, 0);
        try testing.expect(fd >= 0);
        const on: c_int = 1;
        const addr6: std.c.sockaddr.in6 = .{ .port = std.mem.nativeToBig(u16, port), .flowinfo = 0, .addr = @splat(0), .scope_id = 0 };
        if (std.c.setsockopt(fd, std.c.IPPROTO.IPV6, std.c.IPV6.V6ONLY, &on, @sizeOf(c_int)) == 0 and
            std.c.bind(fd, @ptrCast(&addr6), @sizeOf(std.c.sockaddr.in6)) == 0)
        {
            holder = fd;
            held = port;
            break;
        }
        _ = std.c.close(fd);
    }
    try testing.expect(holder >= 0);
    test_first_probe_port.store(held, .monotonic);
    defer test_first_probe_port.store(0, .monotonic);

    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startTestServer(testing.allocator, testing.io, rt, .{}, &failure) catch |err| {
        std.debug.print("test server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    defer server.shutdown(testing.io, null) catch {};
    try testing.expectEqual(0, test_first_probe_port.load(.monotonic));
    const address = try Io.net.IpAddress.parseLiteral(server.target);
    try testing.expect(address.getPort() != held);
    const stream = try address.connect(testing.io, .{ .mode = .stream });
    stream.close(testing.io);
}

/// Draws random bytes until `stop` is set, as sdk-core's tokio workers do while servers start.
fn drawRandomUntil(stop: *std.atomic.Value(bool)) void {
    var buf: [16]u8 = undefined;
    while (!stop.load(.monotonic)) std.c.arc4random_buf(&buf, buf.len);
}

test "a time-skipping server starts while another thread draws random bytes" {
    // sdk-core's threads draw random bytes (through the system's locked RNG) while a server
    // starts. Starting must not depend on that RNG lock being free: under `zig build tsan` on
    // macOS, a fork() in the start path deadlocked with such a thread (fork's atfork handler
    // waits for the RNG lock, which the drawing thread holds while it waits for the sanitizer
    // lock fork took), and the start never returned.
    if (!builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var stop: std.atomic.Value(bool) = .init(false);
    const drawer = try std.Thread.spawn(.{}, drawRandomUntil, .{&stop});
    defer {
        stop.store(true, .monotonic);
        drawer.join();
    }
    for (0..3) |_| {
        var failure: ?[]u8 = null;
        defer if (failure) |f| testing.allocator.free(f);
        var server = startTestServer(testing.allocator, testing.io, rt, .{}, &failure) catch |err| {
            std.debug.print("test server failed to start: {s}\n", .{failure orelse "(no message)"});
            return err;
        };
        try server.shutdown(testing.io, null);
    }
}

fn ignoreSignal(_: std.posix.SIG) callconv(.c) void {}

/// Sends SIGWINCH to `target` until `stop` is set.
fn signalUntil(target: std.c.pthread_t, stop: *std.atomic.Value(bool)) void {
    while (!stop.load(.monotonic)) _ = std.c.pthread_kill(target, .WINCH);
}

test "a time-skipping server starts while signals interrupt the starting thread" {
    // A signal with a handler can arrive while a server starts: sdk-core's tokio installs one
    // for SIGCHLD (with SA_RESTART) once it has spawned a server, so any child of the process
    // that exits sends one, and programs handle SIGWINCH, SIGALRM and others. SA_RESTART does
    // not restart an interrupted connect() or poll(), which then fail with EINTR; a start
    // must not fail because of that. The signals are sent in a loop so that one lands inside
    // the start's blocking calls every time.
    const act: std.posix.Sigaction = .{ .handler = .{ .handler = ignoreSignal }, .mask = std.posix.sigemptyset(), .flags = std.posix.SA.RESTART };
    var old: std.posix.Sigaction = undefined;
    std.posix.sigaction(.WINCH, &act, &old);
    defer std.posix.sigaction(.WINCH, &old, null);

    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var stop: std.atomic.Value(bool) = .init(false);
    const sender = try std.Thread.spawn(.{}, signalUntil, .{ std.c.pthread_self(), &stop });
    var joined = false;
    defer if (!joined) {
        stop.store(true, .monotonic);
        sender.join();
    };
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startTestServer(testing.allocator, testing.io, rt, .{}, &failure) catch |err| {
        std.debug.print("test server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    defer server.shutdown(testing.io, null) catch {};
    stop.store(true, .monotonic);
    sender.join();
    joined = true;
    const address = try Io.net.IpAddress.parseLiteral(server.target);
    const stream = try address.connect(testing.io, .{ .mode = .stream });
    stream.close(testing.io);
}

/// A SIGWINCH handler that keeps its thread out of its own code until the probe's deadline has
/// passed and a connection is in the listener's queue, as a thread starved of CPU time, or sent
/// signals faster than it handles them, is kept out of it.
const Stall = struct {
    var deadline: std.atomic.Value(i64) = .init(0);
    var entered: std.atomic.Value(bool) = .init(false);
    var queued: std.atomic.Value(bool) = .init(false);

    /// How long past the deadline the handler waits for the connection before it gives up, so
    /// a test whose helper failed ends instead of hanging.
    const give_up_ms = 10_000;

    fn reset(at: i64) void {
        deadline.store(at, .release);
        entered.store(false, .release);
        queued.store(false, .release);
    }

    fn handler(_: std.posix.SIG) callconv(.c) void {
        entered.store(true, .release);
        const end = deadline.load(.acquire);
        while (true) {
            const now = monotonicMs();
            if (now > end + give_up_ms) return;
            if (now > end and queued.load(.acquire)) return;
            const pause: std.c.timespec = .{ .sec = 0, .nsec = 2 * std.time.ns_per_ms };
            _ = std.c.nanosleep(&pause, null);
        }
    }

    /// Once `armed` is set, sends one SIGWINCH to `target` and, while its handler runs,
    /// connects `client` to `peer` and waits until the listener has the connection queued.
    fn connectDuring(target: std.c.pthread_t, peer: *const ProbePeer, armed: *std.atomic.Value(bool), client: *c_int) void {
        // Every wait here is bounded by `give_up_ms`; `queued` is set on every path, so the
        // handler returns.
        defer queued.store(true, .release);
        const end = monotonicMs() + give_up_ms;
        while (!armed.load(.acquire)) {
            if (monotonicMs() > end) return;
            std.Thread.yield() catch {
                // yield is only a scheduling hint
            };
        }
        if (std.c.pthread_kill(target, .WINCH) != 0) return;
        while (!entered.load(.acquire)) {
            if (monotonicMs() > end) return;
            std.Thread.yield() catch {
                // yield is only a scheduling hint
            };
        }
        const fd = socketCloexec(std.c.AF.INET) orelse return;
        client.* = fd;
        // This thread gets no signals, and a loopback connect to a listener with room completes.
        if (std.c.connect(fd, @ptrCast(&peer.addr), peer.len) != 0) return;
        var pfd = [_]std.c.pollfd{.{ .fd = peer.fd, .events = std.c.POLL.IN, .revents = 0 }};
        _ = std.c.poll(&pfd, 1, give_up_ms);
    }
};

test "a probe wait that its thread was kept from until past the deadline sees the connection that came meanwhile" {
    // The time-skipping server's start failed on macOS CI with "waiting for the probe
    // connection: TIMEDOUT" while signals were sent to the starting thread in a loop. A thread
    // sent signals faster than it handles them gets back to its own code only now and then;
    // on the CI's x86_64 runner that kept the probe's thread away past the deadline while its
    // loopback connection reached the listener, and waitFor then reported a timeout from the
    // clock alone, without looking at the listener. Here one signal's handler keeps the thread
    // away until past the deadline, and a connection is queued meanwhile.
    const act: std.posix.Sigaction = .{ .handler = .{ .handler = Stall.handler }, .mask = std.posix.sigemptyset(), .flags = std.posix.SA.RESTART };
    var old: std.posix.Sigaction = undefined;
    std.posix.sigaction(.WINCH, &act, &old);
    defer std.posix.sigaction(.WINCH, &old, null);

    const peer = switch (ProbePeer.listen(std.c.AF.INET)) {
        .peer => |p| p,
        .failed => |probe| {
            std.debug.print("probe listener failed: {s}: {t}\n", .{ probe.failed.name, probe.failed.err });
            return error.TestUnexpectedResult;
        },
    };
    defer _ = std.c.close(peer.fd);
    var armed: std.atomic.Value(bool) = .init(false);
    var client: c_int = -1;
    defer if (client >= 0) {
        _ = std.c.close(client);
    };
    // The deadline is fixed before the signal can come, so the handler always runs inside the
    // wait on it.
    const deadline = probeDeadline();
    Stall.reset(deadline);
    const helper = try std.Thread.spawn(.{}, Stall.connectDuring, .{ std.c.pthread_self(), &peer, &armed, &client });
    armed.store(true, .release);
    const result = waitFor(peer.fd, std.c.POLL.IN, deadline);
    helper.join();
    try testing.expect(Stall.entered.load(.acquire));
    try testing.expect(monotonicMs() > deadline);
    try testing.expectEqual(std.c.E.SUCCESS, result);
    const accepted = std.c.accept(peer.fd, null, null);
    try testing.expect(accepted >= 0);
    _ = std.c.close(accepted);
}

test "a probe wait on a fd that is not ready ends at its deadline while signals interrupt it" {
    // waitFor looks at the fd once more after the deadline; under a stream of signals that
    // look can itself be interrupted, and must then end the wait rather than repeat it.
    const act: std.posix.Sigaction = .{ .handler = .{ .handler = ignoreSignal }, .mask = std.posix.sigemptyset(), .flags = std.posix.SA.RESTART };
    var old: std.posix.Sigaction = undefined;
    std.posix.sigaction(.WINCH, &act, &old);
    defer std.posix.sigaction(.WINCH, &old, null);
    const peer = switch (ProbePeer.listen(std.c.AF.INET)) {
        .peer => |p| p,
        .failed => return error.TestUnexpectedResult,
    };
    defer _ = std.c.close(peer.fd);

    var stop: std.atomic.Value(bool) = .init(false);
    const sender = try std.Thread.spawn(.{}, signalUntil, .{ std.c.pthread_self(), &stop });
    defer {
        stop.store(true, .monotonic);
        sender.join();
    }
    for (0..1000) |_| try testing.expectEqual(std.c.E.TIMEDOUT, waitFor(peer.fd, std.c.POLL.IN, monotonicMs() - 1));
    const start = monotonicMs();
    try testing.expectEqual(std.c.E.TIMEDOUT, waitFor(peer.fd, std.c.POLL.IN, start + 50));
    try testing.expect(monotonicMs() >= start + 50);
}

/// A fault handler that keeps its thread away for longer than `probe_wait_ms` and then makes
/// `page` readable again, so the faulting load runs on after the stall.
const StallOnFault = struct {
    var page: ?[*]align(std.heap.page_size_min) u8 = null;
    var faults: std.atomic.Value(u32) = .init(0);
    const page_len = 16384;

    fn handler(_: std.posix.SIG) callconv(.c) void {
        _ = faults.fetchAdd(1, .monotonic);
        const until = monotonicMs() + probe_wait_ms + 5;
        while (monotonicMs() < until) {
            const pause: std.c.timespec = .{ .sec = 0, .nsec = 2 * std.time.ns_per_ms };
            _ = std.c.nanosleep(&pause, null);
        }
        _ = std.c.mprotect(page.?, page_len, .{ .READ = true, .WRITE = true });
    }
};

test "a probe whose thread is kept away between its deadline and its connect still connects while signals interrupt it" {
    // The starting thread can be kept away past a probe's deadline at any point, not only
    // inside its waits: here between ProbePeer.connect's probeDeadline() and its connect().
    // The ProbePeer sits on a page that is not readable, so the first load of its address
    // after the deadline is taken faults, and the fault's handler stalls past the deadline.
    // The connect then starts after the deadline; under the signals it returns EINTR with
    // the loopback handshake still under way (macOS completes it on another thread), and the
    // one look waitFor takes after the deadline comes before the handshake is done.
    if (comptime !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const fault: std.posix.Sigaction = .{ .handler = .{ .handler = StallOnFault.handler }, .mask = std.posix.sigemptyset(), .flags = 0 };
    var old_bus: std.posix.Sigaction = undefined;
    var old_segv: std.posix.Sigaction = undefined;
    std.posix.sigaction(.BUS, &fault, &old_bus);
    defer std.posix.sigaction(.BUS, &old_bus, null);
    std.posix.sigaction(.SEGV, &fault, &old_segv);
    defer std.posix.sigaction(.SEGV, &old_segv, null);
    const winch: std.posix.Sigaction = .{ .handler = .{ .handler = ignoreSignal }, .mask = std.posix.sigemptyset(), .flags = std.posix.SA.RESTART };
    var old_winch: std.posix.Sigaction = undefined;
    std.posix.sigaction(.WINCH, &winch, &old_winch);
    defer std.posix.sigaction(.WINCH, &old_winch, null);

    const listener = switch (ProbePeer.listen(std.c.AF.INET)) {
        .peer => |p| p,
        .failed => return error.TestUnexpectedResult,
    };
    defer _ = std.c.close(listener.fd);
    const mem = std.c.mmap(null, StallOnFault.page_len, .{ .READ = true, .WRITE = true }, .{ .TYPE = .PRIVATE, .ANONYMOUS = true }, -1, 0);
    try testing.expect(mem != std.c.MAP_FAILED);
    const page: [*]align(std.heap.page_size_min) u8 = @ptrCast(@alignCast(mem));
    defer _ = std.c.munmap(page, StallOnFault.page_len);
    StallOnFault.page = page;
    const peer: *ProbePeer = @ptrCast(page);

    var stop: std.atomic.Value(bool) = .init(false);
    const sender = try std.Thread.spawn(.{}, signalUntil, .{ std.c.pthread_self(), &stop });
    defer {
        stop.store(true, .monotonic);
        sender.join();
    }
    for (0..5) |_| {
        peer.* = listener;
        const fd = socketCloexec(std.c.AF.INET) orelse return error.TestUnexpectedResult;
        defer _ = std.c.close(fd);
        try testing.expectEqual(@as(c_int, 0), std.c.mprotect(page, StallOnFault.page_len, .{}));
        const faults = StallOnFault.faults.load(.monotonic);
        const result = peer.connect(fd);
        try testing.expectEqual(faults + 1, StallOnFault.faults.load(.monotonic));
        switch (result) {
            .accepted => |accepted| _ = std.c.close(accepted),
            .failed => |probe| {
                std.debug.print("probe failed: {s}: {t}\n", .{ probe.failed.name, probe.failed.err });
                return error.TestUnexpectedResult;
            },
        }
    }
}

test "a download failure is retried and the dev server then starts" {
    test_start_attempts.store(0, .monotonic);
    test_injected_download_failures.store(1, .monotonic);
    defer test_injected_download_failures.store(0, .monotonic);
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startDevServer(testing.allocator, testing.io, rt, .{}, &failure) catch |err| {
        std.debug.print("dev server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    defer server.shutdown(testing.io, null) catch {};
    try testing.expectEqual(2, test_start_attempts.load(.monotonic));
    try testing.expectEqual(null, failure);
}

test "a download failure is retried and the test server then starts" {
    test_start_attempts.store(0, .monotonic);
    test_injected_download_failures.store(1, .monotonic);
    defer test_injected_download_failures.store(0, .monotonic);
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startTestServer(testing.allocator, testing.io, rt, .{}, &failure) catch |err| {
        std.debug.print("test server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    defer server.shutdown(testing.io, null) catch {};
    try testing.expectEqual(2, test_start_attempts.load(.monotonic));
    try testing.expectEqual(null, failure);
}

test "a failure that is not a download error makes one attempt" {
    test_start_attempts.store(0, .monotonic);
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .existing_path = "/nonexistent/temporal" },
    }, &failure));
    try testing.expectEqual(1, test_start_attempts.load(.monotonic));
    try testing.expect(failure != null);
    try testing.expect(!isDownloadFailure(failure.?));
}

test "three download failures return the last attempt's message" {
    test_start_attempts.store(0, .monotonic);
    test_injected_download_failures.store(3, .monotonic);
    defer test_injected_download_failures.store(0, .monotonic);
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.StartFailed, startTestServer(testing.allocator, testing.io, rt, .{}, &failure));
    try testing.expectEqual(3, test_start_attempts.load(.monotonic));
    try testing.expectEqualStrings("invalid ephemeral server download: injected by a test on attempt 3", failure orelse "(no message)");
}

test "a real download failure from the core is retried" {
    // A download into a directory that does not exist fails in the core's lazy_download_exe
    // with EphemeralServerError::Download, the kind of failure the retry is for. The C bridge
    // hands it back as "Connection failed: failed to download ephemeral server executable: ...".
    test_start_attempts.store(0, .monotonic);
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .download = .{ .dest_dir = "/nonexistent/temporal-sdk-zig-download-dir" } },
    }, &failure));
    try testing.expect(failure != null);
    try testing.expect(std.mem.indexOf(u8, failure.?, "failed to download ephemeral server executable") != null);
    try testing.expectEqual(max_start_attempts, test_start_attempts.load(.monotonic));
}

test "download failures are recognized behind the bridge's prefix" {
    try testing.expect(isDownloadFailure("Connection failed: invalid ephemeral server download: could not extract tar archive entry"));
    try testing.expect(isDownloadFailure("Connection failed: failed to download ephemeral server executable: timed out"));
    try testing.expect(isDownloadFailure("invalid ephemeral server download: bad"));
    try testing.expect(!isDownloadFailure("Connection failed: failed to start server: No such file or directory"));
    try testing.expect(!isDownloadFailure("server says: invalid ephemeral server download"));
    try testing.expect(!isDownloadFailure(""));
}

test "startup timeout failures are recognized behind the bridge's prefix" {
    try testing.expect(isStartupTimeout("Connection failed: ephemeral server at 127.0.0.1:35209 did not start within 5s; last connection error: tcp connect error"));
    try testing.expect(isStartupTimeout("ephemeral server at 127.0.0.1:1 did not start within 60s; last connection error: x"));
    try testing.expect(!isStartupTimeout("Connection failed: failed to download ephemeral server executable: timed out"));
    try testing.expect(!isStartupTimeout("Connection failed: failed to start server: No such file or directory"));
    try testing.expect(!isStartupTimeout("Connection failed: ephemeral server at 127.0.0.1:1 exited"));
    try testing.expect(!isStartupTimeout(""));
}

test "no startup timeout set gives the core 60 s, and an explicit one reaches the C options unchanged" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    try testing.expectEqual(60_000, default_startup_timeout_ms);
    const cases = [_]struct { set: u64, want: u64 }{
        .{ .set = 0, .want = default_startup_timeout_ms },
        .{ .set = 1, .want = 1 },
        .{ .set = 2_000, .want = 2_000 },
        .{ .set = std.math.maxInt(u64), .want = std.math.maxInt(u64) },
    };
    for (cases) |case| {
        const opts = try testServerOptions(arena, .{ .download = .{} }, 0, &.{}, case.set);
        try testing.expectEqual(case.want, opts.startup_timeout_millis);
    }
}

/// A directory holding `temporal`, the wrapper script `src/testdata/slow_start_server.sh` (which
/// waits 8 s and then runs the real CLI), and `real`, a link to the Temporal CLI sdk-core
/// downloaded. It makes a dev server start that needs more than 8 s.
const SlowStartCli = struct {
    dir: [path_max:0]u8 = undefined,
    dir_len: usize = 0,

    const path_max = 1024;
    const script = @embedFile("../testdata/slow_start_server.sh");
    var seq: u32 = 0;

    /// The directory sdk-core downloads the CLI into here: `TMPDIR` with trailing slashes
    /// trimmed, else "/tmp" (the rule `openCaptureFile` uses).
    fn tmpDir() []const u8 {
        if (std.c.getenv("TMPDIR")) |d| {
            const trimmed = std.mem.trimEnd(u8, std.mem.span(d), "/");
            if (trimmed.len > 0) return trimmed;
        }
        return "/tmp";
    }

    /// The path of the Temporal CLI sdk-core downloaded, written into `buf`. Starts and stops
    /// one ordinary dev server first, to have sdk-core download (or reuse) the CLI into a known
    /// directory, where its file name is `temporal-<sdk_name>-<sdk_version>`.
    fn realCli(rt: Runtime, buf: *[path_max]u8) ![:0]const u8 {
        const tmp = tmpDir();
        var failure: ?[]u8 = null;
        defer if (failure) |f| testing.allocator.free(f);
        var primer = startDevServer(testing.allocator, testing.io, rt, .{
            .executable = .{ .download = .{ .dest_dir = tmp } },
        }, &failure) catch |err| {
            std.debug.print("dev server failed to start: {s}\n", .{failure orelse "(no message)"});
            return err;
        };
        try primer.shutdown(testing.io, null);

        const real = try std.fmt.bufPrintSentinel(buf, "{s}/temporal-{s}-{s}", .{ tmp, sdk_name, sdk_version }, 0);
        if (std.c.access(real.ptr, std.c.X_OK) != 0) {
            std.debug.print("the Temporal CLI sdk-core downloaded is not at {s}\n", .{real});
            return error.TestUnexpectedResult;
        }
        return real;
    }

    /// Makes the directory, after `realCli` has located the CLI to link to.
    fn init(cli: *SlowStartCli, rt: Runtime) !void {
        const tmp = tmpDir();
        var real_buf: [path_max]u8 = undefined;
        const real = try realCli(rt, &real_buf);

        const dir = for (0..8) |_| {
            seq +%= 1;
            const d = try std.fmt.bufPrintSentinel(&cli.dir, "{s}/temporal-zig-slow-start-{d}-{d}", .{ tmp, std.c.getpid(), seq }, 0);
            if (std.c.mkdir(d.ptr, 0o700) == 0) break d;
            if (std.c.errno(@as(c_int, -1)) != .EXIST) return error.TestUnexpectedResult;
        } else return error.TestUnexpectedResult;
        cli.dir_len = dir.len;
        errdefer cli.deinit();

        var path_buf: [path_max]u8 = undefined;
        const wrapper = try cli.file(&path_buf, "temporal");
        const flags: std.c.O = .{ .ACCMODE = .WRONLY, .CREAT = true, .EXCL = true, .NOFOLLOW = true, .CLOEXEC = true };
        const fd = std.c.open(wrapper.ptr, flags, @as(c_uint, 0o700));
        if (fd < 0) return error.TestUnexpectedResult;
        // Closed before any start, so no spawned server holds it open for writing.
        defer _ = std.c.close(fd);
        try writeAll(fd, script);
        if (std.c.symlink(real.ptr, (try cli.file(&path_buf, "real")).ptr) != 0) return error.TestUnexpectedResult;
    }

    fn file(cli: *const SlowStartCli, buf: *[path_max]u8, name: []const u8) ![:0]const u8 {
        return std.fmt.bufPrintSentinel(buf, "{s}/{s}", .{ cli.dir[0..cli.dir_len], name }, 0);
    }

    /// The wrapper's path, for `Executable.existing_path`.
    fn wrapperPath(cli: *const SlowStartCli, buf: *[path_max]u8) ![]const u8 {
        return cli.file(buf, "temporal");
    }

    fn deinit(cli: *SlowStartCli) void {
        var buf: [path_max]u8 = undefined;
        for ([_][]const u8{ "temporal", "real" }) |name| {
            if (cli.file(&buf, name)) |path| {
                _ = std.c.unlink(path.ptr);
            } else |_| {
                // path lookup failed; nothing to unlink
            }
        }
        _ = std.c.rmdir(cli.dir[0..cli.dir_len :0].ptr);
    }
};

test "a dev server that takes 8 s to start listening starts with no startup timeout set" {
    // On a loaded host a cold `temporal server start-dev` took more than sdk-core's own 5 s to
    // listen, and the start failed with "did not start within 5s". The wrapper stands in for
    // that host; with no timeout set the start must wait for it.
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var cli: SlowStartCli = .{};
    try cli.init(rt);
    defer cli.deinit();
    var path_buf: [SlowStartCli.path_max]u8 = undefined;
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    var server = startDevServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .existing_path = try cli.wrapperPath(&path_buf) },
    }, &failure) catch |err| {
        std.debug.print("dev server failed to start: {s}\n", .{failure orelse "(no message)"});
        return err;
    };
    try server.shutdown(testing.io, null);
}

test "a 2 s startup timeout ends a start that needs 8 s and names the option" {
    const rt = try Runtime.init(testing.allocator, .{}, null);
    defer rt.deinit();
    var cli: SlowStartCli = .{};
    try cli.init(rt);
    defer cli.deinit();
    var path_buf: [SlowStartCli.path_max]u8 = undefined;
    var failure: ?[]u8 = null;
    defer if (failure) |f| testing.allocator.free(f);
    test_start_attempts.store(0, .monotonic);
    try testing.expectError(error.StartFailed, startDevServer(testing.allocator, testing.io, rt, .{
        .executable = .{ .existing_path = try cli.wrapperPath(&path_buf) },
        .startup_timeout_ms = 2_000,
    }, &failure));
    const message = failure orelse return error.TestUnexpectedResult;
    errdefer std.debug.print("failure: {s}\n", .{message});
    try testing.expectEqual(1, test_start_attempts.load(.monotonic));
    try testing.expect(std.mem.indexOf(u8, message, "did not start within 2s") != null);
    const line = "\nthe server was given 2.000 s to start; raise testing.DevServer.Options.startup_timeout for a slower host";
    const line_at = std.mem.indexOf(u8, message, line) orelse return error.TestUnexpectedResult;
    const attempt_at = std.mem.indexOf(u8, message, "\nstart attempt 1 failed after ") orelse return error.TestUnexpectedResult;
    const heading_at = std.mem.indexOf(u8, message, "\nserver output (stdout and stderr") orelse return error.TestUnexpectedResult;
    try testing.expect(attempt_at < line_at and line_at < heading_at);
    const reported_ms = reportedElapsedMs(message) orelse return error.TestUnexpectedResult;
    try testing.expect(reported_ms >= 2000);
    try testing.expect(reported_ms < 8000);
}

/// What an fd points at, by its device and inode. Zig 0.17.1's std.c has no `fstat` or `Stat`
/// on Linux (std goes through statx there), so Linux asks statx for the same two fields.
const FdId = struct { dev: u64, ino: u64 };

/// A device number as FdId's u64 field: its bits read as an unsigned integer of the same
/// width, then widened. macOS's dev_t is i32, and devfs device numbers (/dev/null's) often
/// have the high bit set, so a range-checked cast would panic on them; reading the bits
/// gives every device number one distinct value.
fn devBits(dev: anytype) u64 {
    const T = @TypeOf(dev);
    const U = @Int(.unsigned, @bitSizeOf(T));
    return @as(U, @bitCast(dev));
}

fn fdId(fd: c_int) ?FdId {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var stx: linux.Statx = undefined;
        if (linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, .{ .INO = true }, &stx)) != .SUCCESS) return null;
        if (!stx.mask.INO) return null;
        return .{ .dev = (@as(u64, stx.dev_major) << 32) | stx.dev_minor, .ino = stx.ino };
    }
    var st: std.c.Stat = undefined;
    if (std.c.fstat(fd, &st) != 0) return null;
    return .{ .dev = devBits(st.dev), .ino = @intCast(st.ino) };
}

fn fdIs(fd: c_int, want: FdId) bool {
    const got = fdId(fd) orelse return false;
    return std.meta.eql(got, want);
}

test "a device number with the high bit set maps to one distinct id without a range check" {
    // macOS's dev_t is i32 and devfs numbers can be negative (CI run 44890622640 panicked here).
    const min = devBits(@as(i32, std.math.minInt(i32)));
    const neg_one = devBits(@as(i32, -1));
    const max = devBits(@as(i32, std.math.maxInt(i32)));
    const zero = devBits(@as(i32, 0));
    try testing.expectEqual(@as(u64, 0x8000_0000), min);
    try testing.expectEqual(@as(u64, 0xFFFF_FFFF), neg_one);
    try testing.expectEqual(@as(u64, 0x7FFF_FFFF), max);
    try testing.expectEqual(@as(u64, 0), zero);
    try testing.expectEqual(@as(u64, 5), devBits(@as(i32, 5)));
    try testing.expectEqual(@as(u64, std.math.maxInt(u64)), devBits(@as(u64, std.math.maxInt(u64))));
    const ids = [_]u64{ min, neg_one, max, zero };
    for (ids, 0..) |a, i| for (ids[i + 1 ..]) |b| try testing.expect(a != b);
    if (builtin.os.tag == .macos) {
        // The values fdId actually sees: std.c.dev_t itself, with the high bit set.
        try testing.expectEqual(@as(u64, 0x8000_0000), devBits(@as(std.c.dev_t, std.math.minInt(std.c.dev_t))));
        try testing.expectEqual(@as(u64, 0xFFFF_FFFF), devBits(@as(std.c.dev_t, -1)));
    }
}

test "overlapping output redirects restore fds 1 and 2 in either order" {
    // Repair copies, so the runner's stdout protocol and stderr survive a failed check.
    const repair_out = std.c.dup(1);
    try testing.expect(repair_out >= 0);
    defer _ = std.c.close(repair_out);
    const repair_err = std.c.dup(2);
    try testing.expect(repair_err >= 0);
    defer _ = std.c.close(repair_err);
    const before_out = fdId(1) orelse return error.TestUnexpectedResult;
    const before_err = fdId(2) orelse return error.TestUnexpectedResult;

    const orders = [_]struct { first: ServerOutput, second: ServerOutput, first_ends_first: bool }{
        .{ .first = .discard, .second = .discard, .first_ends_first = true },
        .{ .first = .discard, .second = .discard, .first_ends_first = false },
        // The first start's mode wins: `.stderr` leaves fd 2 alone while `.discard` overlaps.
        .{ .first = .stderr, .second = .discard, .first_ends_first = true },
    };
    for (orders) |o| {
        const a: OutputRedirect = .begin(o.first);
        const b: OutputRedirect = .begin(o.second);
        const first_mode_held = o.first != .stderr or (fdIs(1, before_err) and fdIs(2, before_err));
        if (o.first_ends_first) {
            a.end();
            b.end();
        } else {
            b.end();
            a.end();
        }
        const ok = first_mode_held and fdIs(1, before_out) and fdIs(2, before_err) and redirect_state.active == 0 and
            redirect_state.saved_out == -1 and redirect_state.saved_err == -1 and redirect_state.capture_fd == -1;
        if (!ok) {
            _ = std.c.dup2(repair_out, 1);
            _ = std.c.dup2(repair_err, 2);
            return error.TestUnexpectedResult;
        }
    }
}

test "every fd an output redirect saves is close-on-exec" {
    // Repair copies, so the runner's stdout protocol and stderr survive a failed check.
    const repair_out = std.c.dup(1);
    try testing.expect(repair_out >= 0);
    defer _ = std.c.close(repair_out);
    const repair_err = std.c.dup(2);
    try testing.expect(repair_err >= 0);
    defer _ = std.c.close(repair_err);
    const before_out = fdId(1) orelse return error.TestUnexpectedResult;
    const before_err = fdId(2) orelse return error.TestUnexpectedResult;

    for ([_]ServerOutput{ .discard, .stderr }) |mode| {
        const r: OutputRedirect = .begin(mode);
        const saved_out = redirect_state.saved_out;
        const saved_err = redirect_state.saved_err;
        const capture = redirect_state.capture_fd;
        // A `.discard` start that fell back to `.stderr` saves no copy of fd 2 and fails here,
        // and one that fell back to /dev/null has no capture file.
        var ok = saved_out >= 0 and (if (mode == .discard) saved_err >= 0 and capture >= 3 else saved_err == -1 and capture == -1);
        for ([_]c_int{ saved_out, saved_err, capture }) |fd| {
            if (fd < 0) continue;
            const flags = std.c.fcntl(fd, std.c.F.GETFD);
            ok = ok and flags >= 0 and flags & std.c.FD_CLOEXEC != 0;
        }
        r.end();
        ok = ok and fdIs(1, before_out) and fdIs(2, before_err) and redirect_state.capture_fd == -1 and
            (capture < 0 or std.c.fcntl(capture, std.c.F.GETFD) < 0);
        if (!ok) {
            _ = std.c.dup2(repair_out, 1);
            _ = std.c.dup2(repair_err, 2);
            return error.TestUnexpectedResult;
        }
    }
}

/// Closes `fd` (1 or 2), runs a `.discard` redirect and checks that the capture file is on fds 1
/// and 2 meanwhile (not close-on-exec there, so a server inherits it) and that afterwards `fd`
/// is closed again and the other fd is what it was.
fn checkDiscardWithClosed(fd: c_int) !void {
    // Repair copies: the runner's stdout protocol and stderr must come back on every path,
    // success included, since this closes one of them on purpose.
    const repair_out = std.c.dup(1);
    try testing.expect(repair_out >= 0);
    defer _ = std.c.close(repair_out);
    const repair_err = std.c.dup(2);
    try testing.expect(repair_err >= 0);
    defer _ = std.c.close(repair_err);
    const other: c_int = if (fd == 1) 2 else 1;
    const other_id = fdId(other) orelse return error.TestUnexpectedResult;

    // No `try` from here until the repair.
    _ = std.c.close(fd);
    const r: OutputRedirect = .begin(.discard);
    const capture = redirect_state.capture_fd;
    const capture_id = if (capture >= 3) fdId(capture) else null;
    var ok = capture_id != null and fdIs(1, capture_id.?) and fdIs(2, capture_id.?);
    for ([_]c_int{ 1, 2 }) |f| {
        const flags = std.c.fcntl(f, std.c.F.GETFD);
        ok = ok and flags >= 0 and flags & std.c.FD_CLOEXEC == 0;
    }
    r.end();
    ok = ok and std.c.fcntl(fd, std.c.F.GETFD) < 0 and fdIs(other, other_id) and redirect_state.active == 0;
    _ = std.c.dup2(repair_out, 1);
    _ = std.c.dup2(repair_err, 2);
    if (!ok) return error.TestUnexpectedResult;
}

test "a discard redirect keeps a closed fd 1 closed and puts the capture file on it meanwhile" {
    try checkDiscardWithClosed(1);
}

test "a discard redirect keeps a closed fd 2 closed and puts the capture file on it meanwhile" {
    try checkDiscardWithClosed(2);
}

/// How many names `fd`'s file has: 0 for an unlinked one. Null when it cannot be read.
fn linkCount(fd: c_int) ?u64 {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var stx: linux.Statx = undefined;
        if (linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, .{ .NLINK = true }, &stx)) != .SUCCESS) return null;
        if (!stx.mask.NLINK) return null;
        return stx.nlink;
    }
    var st: std.c.Stat = undefined;
    if (std.c.fstat(fd, &st) != 0) return null;
    return @intCast(st.nlink);
}

/// Runs `body` inside a `.discard` redirect with repair copies of fds 1 and 2, which are put
/// back whatever `body` returns, so the runner's stdout protocol and stderr survive a failure.
/// `body` gets the redirect and must not `end` it.
fn withDiscardRedirect(body: anytype, args: anytype) !void {
    const repair_out = std.c.dup(1);
    try testing.expect(repair_out >= 0);
    defer _ = std.c.close(repair_out);
    const repair_err = std.c.dup(2);
    try testing.expect(repair_err >= 0);
    defer _ = std.c.close(repair_err);
    const r: OutputRedirect = .begin(.discard);
    const result = @call(.auto, body, .{&r} ++ args);
    r.end();
    _ = std.c.dup2(repair_out, 1);
    _ = std.c.dup2(repair_err, 2);
    return result;
}

fn writeAll(fd: c_int, data: []const u8) !void {
    var rest = data;
    while (rest.len > 0) {
        const n = std.c.write(fd, rest.ptr, rest.len);
        if (n <= 0) return error.TestUnexpectedResult;
        rest = rest[@intCast(n)..];
    }
}

fn checkCapturesInOrder(r: *const OutputRedirect) !void {
    const capture = redirect_state.capture_fd;
    if (capture < 3) return error.TestUnexpectedResult;
    // Unlinked from the start, so a crashed process leaves no file behind.
    if (linkCount(capture) != 0) return error.TestUnexpectedResult;
    try writeAll(1, "to stdout\n");
    try writeAll(2, "to stderr\n");
    try writeAll(1, "stdout again\n\n");
    var buf: [capture_tail_max]u8 = undefined;
    const tail = r.readTail(&buf);
    if (tail != .text) return error.TestUnexpectedResult;
    // Threads left over from earlier tests may log meanwhile, and their lines land in the
    // file too; this test's writes must be there in order, and the trailing blank line gone.
    if (tail.text.total < 34) return error.TestUnexpectedResult;
    var at: usize = 0;
    for ([_][]const u8{ "to stdout\n", "to stderr\n", "stdout again" }) |piece| {
        at = (std.mem.indexOfPos(u8, tail.text.bytes, at, piece) orelse return error.TestUnexpectedResult) + piece.len;
    }
    if (std.ascii.isWhitespace(tail.text.bytes[tail.text.bytes.len - 1])) return error.TestUnexpectedResult;
}

test "a discard redirect captures writes to fds 1 and 2 in order in an unlinked file" {
    try withDiscardRedirect(checkCapturesInOrder, .{});
    try testing.expectEqual(-1, redirect_state.capture_fd);
}

fn checkLongTail(r: *const OutputRedirect) !void {
    // 300 lines of 20 bytes: 6000 bytes, more than the tail holds.
    var line_buf: [32]u8 = undefined;
    for (0..300) |i| try writeAll(if (i % 2 == 0) 1 else 2, std.fmt.bufPrint(&line_buf, "line {d:0>4} of output\n", .{i}) catch unreachable);
    var buf: [capture_tail_max]u8 = undefined;
    const tail = r.readTail(&buf);
    if (tail != .text) return error.TestUnexpectedResult;
    const text = tail.text.bytes;
    if (tail.text.total < 6000 or text.len > capture_tail_max) return error.TestUnexpectedResult;
    if (std.mem.indexOf(u8, text, "line 0299 of output") == null) return error.TestUnexpectedResult;
    // Threads left over from earlier tests may log into the file too, so the expected cut is
    // worked out from the whole file: a suffix of it without trailing whitespace, starting
    // right after a newline.
    const file = try testing.allocator.alloc(u8, @intCast(tail.text.total));
    defer testing.allocator.free(file);
    if (std.c.pread(redirect_state.capture_fd, file.ptr, file.len, 0) != file.len) return error.TestUnexpectedResult;
    const whole = std.mem.trimEnd(u8, file, &std.ascii.whitespace);
    if (!std.mem.endsWith(u8, whole, text) or whole.len == text.len) return error.TestUnexpectedResult;
    if (whole[whole.len - text.len - 1] != '\n') return error.TestUnexpectedResult;
    // The cut drops at most one line's start: these lines are 20 bytes.
    if (file.len - (whole.len - text.len) > capture_tail_max + 20) return error.TestUnexpectedResult;
}

test "a capture tail over 4096 bytes starts at a line start" {
    try withDiscardRedirect(checkLongTail, .{});
}

/// A fresh unlinked capture file holding exactly `data`, written to it directly, so no other
/// thread's output lands in it. The caller closes it.
fn captureFileWith(data: []const u8) !c_int {
    OutputRedirect.lock();
    const fd = OutputRedirect.openCaptureFile();
    OutputRedirect.unlock();
    if (fd < 0) return error.TestUnexpectedResult;
    errdefer _ = std.c.close(fd);
    try writeAll(fd, data);
    return fd;
}

fn expectTailOf(data: []const u8, want: []const u8) !void {
    const fd = try captureFileWith(data);
    defer _ = std.c.close(fd);
    var buf: [capture_tail_max]u8 = undefined;
    const tail = OutputRedirect.readTailOf(fd, &buf);
    try testing.expect(tail == .text);
    try testing.expectEqual(@as(u64, data.len), tail.text.total);
    try testing.expectEqualStrings(want, tail.text.bytes);
}

/// `count` lines of 32 bytes each, the last ending in a newline.
fn numberedLines(out: []u8, count: usize) []const u8 {
    for (0..count) |i| {
        const line = std.fmt.bufPrint(out[i * 32 ..][0..32], "line {d:0>4} of the server output.\n", .{i}) catch unreachable;
        std.debug.assert(line.len == 32);
    }
    return out[0 .. count * 32];
}

test "a capture tail over 4096 bytes whose window begins at a line start keeps its first line" {
    // 128 lines of 32 bytes fill the window exactly; the byte before it is a newline.
    var lines_buf: [capture_tail_max]u8 = undefined;
    const lines = numberedLines(&lines_buf, 128);
    var data_buf: [capture_tail_max + 16]u8 = undefined;
    for ([_][]const u8{ "\n", "an earlier line\n" }) |before| {
        const data = std.fmt.bufPrint(&data_buf, "{s}{s}", .{ before, lines }) catch unreachable;
        try expectTailOf(data, std.mem.trimEnd(u8, lines, "\n"));
    }
    // Exactly 4096 bytes: nothing is cut. One byte more that is not a newline: the window
    // begins mid-line, so the rest of that line goes.
    try expectTailOf(lines, std.mem.trimEnd(u8, lines, "\n"));
    const mid = std.fmt.bufPrint(&data_buf, "x{s}", .{lines}) catch unreachable;
    try expectTailOf(mid, std.mem.trimEnd(u8, lines[32..], "\n"));
}

test "a capture tail whose last line alone is over 4096 bytes keeps the end of that line" {
    const gpa = testing.allocator;
    const first = "first line\n";
    for ([_]usize{ capture_tail_max, capture_tail_max + 1, 6000 }) |line_len| for ([_][]const u8{ "\n", "\n \n" }) |after| {
        const data = try gpa.alloc(u8, first.len + line_len + after.len);
        defer gpa.free(data);
        @memcpy(data[0..first.len], first);
        const line = data[first.len..][0..line_len];
        for (line, 0..) |*b, i| b.* = 'a' + @as(u8, @intCast(i % 26));
        @memcpy(data[data.len - after.len ..], after);
        // The window is the line's last bytes and what follows it, trimmed.
        const kept = capture_tail_max - after.len;
        try expectTailOf(data, line[line.len - kept ..]);

        const fd = try captureFileWith(data);
        defer _ = std.c.close(fd);
        var buf: [capture_tail_max]u8 = undefined;
        const message = try failureMessage(gpa, "core", 1, .fromMilliseconds(0), OutputRedirect.readTailOf(fd, &buf), null);
        defer gpa.free(message);
        const want = try std.fmt.allocPrint(gpa, "core\nstart attempt 1 failed after 0.000 s\nserver output (stdout and stderr, the last {d} of {d} bytes):\n{s}", .{ kept, data.len, line[line.len - kept ..] });
        defer gpa.free(want);
        try testing.expectEqualStrings(want, message);
    };
}

test "a capture tail of exactly 4096 bytes is whole, and one of 4097 after a newline loses no line" {
    var data: [capture_tail_max + 1]u8 = undefined;
    @memset(&data, 'y');
    data[0] = '\n';
    data[capture_tail_max] = '\n';
    // 4096 bytes: the whole file, its leading newline kept.
    try expectTailOf(data[0..capture_tail_max], data[0..capture_tail_max]);
    // 4097 bytes whose first byte is a newline: the window starts at offset 1, at a line start.
    try expectTailOf(&data, data[1..capture_tail_max]);
}

test "a discard start that joins a stderr window reports the core's message alone" {
    // Repair copies, so the runner's stdout protocol and stderr survive a failed check.
    const repair_out = std.c.dup(1);
    try testing.expect(repair_out >= 0);
    defer _ = std.c.close(repair_out);
    const repair_err = std.c.dup(2);
    try testing.expect(repair_err >= 0);
    defer _ = std.c.close(repair_err);

    const first: OutputRedirect = .begin(.stderr);
    const joined: OutputRedirect = .begin(.discard);
    var buf: [capture_tail_max]u8 = undefined;
    const tail = joined.readTail(&buf);
    const capture = redirect_state.capture_fd;
    joined.end();
    first.end();
    _ = std.c.dup2(repair_out, 1);
    _ = std.c.dup2(repair_err, 2);

    try testing.expectEqual(-1, capture);
    try testing.expect(tail == .no_capture_file);
    const message = try failureMessage(testing.allocator, "core", 1, .fromMilliseconds(0), tail, null);
    defer testing.allocator.free(message);
    try testing.expectEqualStrings("core\nstart attempt 1 failed after 0.000 s", message);
}

test "failure messages give the server output in each form" {
    const gpa = testing.allocator;
    const core = "Connection failed: ephemeral server did not start";
    const timing = "\nstart attempt 2 failed after 5.012 s";
    const timeout_line = "\nthe server was given 2.000 s to start; raise testing.DevServer.Options.startup_timeout for a slower host";
    const dev_timeout: StartupTimeout = .{ .ms = 2000, .option = "testing.DevServer.Options.startup_timeout" };
    const cases = [_]struct { attempt: u32 = 2, elapsed: Io.Duration = .fromMilliseconds(5012), tail: CaptureTail, timeout: ?StartupTimeout = null, want: []const u8 }{
        .{ .tail = .no_capture_file, .want = core ++ timing },
        .{ .tail = .not_captured, .want = core ++ timing ++ "\nserver output (stdout and stderr): not captured" },
        .{ .tail = .{ .text = .{ .bytes = "", .total = 0 } }, .want = core ++ timing ++ "\nserver output (stdout and stderr): none; nothing was written before the start failed" },
        .{ .tail = .{ .text = .{ .bytes = "Error: bind", .total = 12 } }, .want = core ++ timing ++ "\nserver output (stdout and stderr, 12 bytes):\nError: bind" },
        .{ .tail = .{ .text = .{ .bytes = "last line", .total = 9000 } }, .want = core ++ timing ++ "\nserver output (stdout and stderr, the last 9 of 9000 bytes):\nlast line" },
        .{ .attempt = 1, .elapsed = .fromMilliseconds(0), .tail = .no_capture_file, .want = core ++ "\nstart attempt 1 failed after 0.000 s" },
        .{ .attempt = 1, .elapsed = .fromMilliseconds(40), .tail = .no_capture_file, .want = core ++ "\nstart attempt 1 failed after 0.040 s" },
        .{ .attempt = 3, .elapsed = .fromMilliseconds(-7), .tail = .no_capture_file, .want = core ++ "\nstart attempt 3 failed after 0.000 s" },
        .{ .attempt = std.math.maxInt(u32), .elapsed = .fromMilliseconds(std.math.maxInt(i64)), .tail = .no_capture_file, .want = core ++ "\nstart attempt 4294967295 failed after 9223372036854775.807 s" },
        // A startup timeout: its line comes between the attempt line and the output heading.
        .{ .tail = .no_capture_file, .timeout = dev_timeout, .want = core ++ timing ++ timeout_line },
        .{ .tail = .{ .text = .{ .bytes = "Error: bind", .total = 12 } }, .timeout = dev_timeout, .want = core ++ timing ++ timeout_line ++ "\nserver output (stdout and stderr, 12 bytes):\nError: bind" },
        .{ .tail = .{ .text = .{ .bytes = "", .total = 0 } }, .timeout = .{ .ms = 60_500, .option = "testing.TestServer.Options.startup_timeout" }, .want = core ++ timing ++ "\nthe server was given 60.500 s to start; raise testing.TestServer.Options.startup_timeout for a slower host" ++ "\nserver output (stdout and stderr): none; nothing was written before the start failed" },
        .{ .attempt = std.math.maxInt(u32), .elapsed = .fromMilliseconds(std.math.maxInt(i64)), .tail = .no_capture_file, .timeout = .{ .ms = std.math.maxInt(u64), .option = "testing.TestServer.Options.startup_timeout" }, .want = core ++ "\nstart attempt 4294967295 failed after 9223372036854775.807 s\nthe server was given 18446744073709551.615 s to start; raise testing.TestServer.Options.startup_timeout for a slower host" },
    };
    for (cases) |case| {
        const got = try failureMessage(gpa, core, case.attempt, case.elapsed, case.tail, case.timeout);
        defer gpa.free(got);
        try testing.expectEqualStrings(case.want, got);
    }
}

fn checkFallbackToNull(r: *const OutputRedirect, null_id: FdId) !void {
    if (redirect_state.capture_fd != -1) return error.TestUnexpectedResult;
    if (!fdIs(1, null_id) or !fdIs(2, null_id)) return error.TestUnexpectedResult;
    var buf: [capture_tail_max]u8 = undefined;
    const tail = r.readTail(&buf);
    if (tail != .not_captured) return error.TestUnexpectedResult;
    const message = try failureMessage(testing.allocator, "core", 1, .fromMilliseconds(0), tail, null);
    defer testing.allocator.free(message);
    if (!std.mem.eql(u8, message, "core\nstart attempt 1 failed after 0.000 s\nserver output (stdout and stderr): not captured")) return error.TestUnexpectedResult;
}

test "a discard redirect whose capture file cannot be made falls back to /dev/null" {
    const null_id = null_id: {
        const n = std.c.open("/dev/null", .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
        try testing.expect(n >= 0);
        defer _ = std.c.close(n);
        break :null_id fdId(n) orelse return error.TestUnexpectedResult;
    };
    test_capture_dir = "/nonexistent/temporal-sdk-zig-capture-dir";
    defer test_capture_dir = null;
    try withDiscardRedirect(checkFallbackToNull, .{null_id});
}

test "a stderr or inherit redirect reports no server output" {
    for ([_]ServerOutput{ .stderr, .inherit }) |mode| {
        const r: OutputRedirect = .begin(mode);
        var buf: [capture_tail_max]u8 = undefined;
        const tail = r.readTail(&buf);
        const capture = redirect_state.capture_fd;
        r.end();
        try testing.expect(tail == .no_capture_file);
        try testing.expectEqual(-1, capture);
    }
}
