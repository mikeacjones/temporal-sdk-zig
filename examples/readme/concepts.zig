//! docs/concepts.md examples. The code between `// example: <id>` and `// end-example` is
//! copied into docs/concepts.md by `zig build readme`; edit it here, never in docs/concepts.md.

const std = @import("std");
const temporal = @import("temporal");

const testing = std.testing;
const workflow = temporal.workflow;
const activity = temporal.activity;

// example: concepts-io-allowed
fn pickWinner(ctx: *workflow.Context, entrants: []const []const u8) ![]const u8 {
    const io = ctx.io();
    // Workflow time: the time of the workflow task, the same on every replay.
    const drawn_at = std.Io.Clock.real.now(io);
    // Seeded from the run, so a replay draws the same number.
    var seed: [8]u8 = undefined;
    io.random(&seed);
    const index = std.mem.readInt(u64, &seed, .little) % entrants.len;
    return std.fmt.allocPrint(ctx.allocator(), "{s} (drawn at {d} s)", .{ entrants[index], drawn_at.toSeconds() });
}
pub const PickWinner = workflow.Def("pick_winner", pickWinner);
// end-example

test "concepts: workflow time and randomness replay the same" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(PickWinner);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const entrants: []const []const u8 = &.{ "Ann", "Bo", "Cy" };
    // executeWorkflow replays the closed run's history, and fails if it doesn't match.
    const winner = try env.executeWorkflow(PickWinner, .{entrants}, arena.allocator(), null);
    try testing.expect(std.mem.startsWith(u8, winner, "Ann (") or
        std.mem.startsWith(u8, winner, "Bo (") or
        std.mem.startsWith(u8, winner, "Cy ("));
}

// example: concepts-io-refused
fn readSettings(ctx: *activity.Context, name: []const u8) ![]const u8 {
    // An activity runs on the worker's Io, which may do I/O.
    return std.Io.Dir.cwd().readFileAlloc(ctx.io(), name, ctx.allocator(), .limited(64 * 1024)) catch |err| switch (err) {
        error.FileNotFound => "defaults",
        else => return err,
    };
}
pub const ReadSettings = activity.Def("read_settings", readSettings);

fn configure(ctx: *workflow.Context, name: []const u8) ![]const u8 {
    // The workflow's Io refuses the file system, so that replay can't depend on the disk:
    // opening any file fails with error.FileNotFound, whether it exists or not.
    const refused = std.Io.Dir.cwd().openFile(ctx.io(), name, .{});
    if (refused) |file| file.close(ctx.io()) else |err| if (err != error.FileNotFound) return err;
    // An activity reads it instead; its result is recorded in history and replayed.
    return ctx.executeActivity(ReadSettings, .{
        .start_to_close_timeout = .fromSeconds(10),
        .retry_policy = .{ .maximum_attempts = 3 },
    }, .{name}).get();
}
pub const Configure = workflow.Def("configure", configure);
// end-example

fn canOpen(ctx: *workflow.Context, name: []const u8) !bool {
    const file = std.Io.Dir.cwd().openFile(ctx.io(), name, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    file.close(ctx.io());
    return true;
}
const CanOpen = workflow.Def("can_open", canOpen);

test "concepts: the workflow's Io refuses files, an activity reads them" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Configure);
    try env.registerWorkflow(CanOpen);
    try env.registerActivity(ReadSettings);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    // build.zig.zon is in the directory the tests run in, and the worker's Io opens it.
    const file = try std.Io.Dir.cwd().openFile(testing.io, "build.zig.zon", .{});
    file.close(testing.io);
    try testing.expect(!try env.executeWorkflow(CanOpen, .{"build.zig.zon"}, arena.allocator(), null));
    const settings = try env.executeWorkflow(Configure, .{"build.zig.zon"}, arena.allocator(), null);
    try testing.expect(std.mem.indexOf(u8, settings, ".minimum_zig_version") != null);
}

test "concepts: the examples run in the build root, wherever zig build is started" {
    // The test above opens build.zig.zon by a relative path. `zig build test` started from a
    // subdirectory (docs/, while editing the guide) must run the examples in the build root
    // too, as every other test in the suite works from any directory.
    const file = try std.Io.Dir.cwd().openFile(testing.io, "examples/readme/concepts.zig", .{});
    file.close(testing.io);
}

// example: concepts-failure-retryable
fn chargeCard(ctx: *activity.Context, amount: u32) !u32 {
    // A plain Zig error fails this attempt with a retryable failure whose type is the
    // error's name; the retry policy schedules the next attempt.
    if (ctx.info().attempt == 1) return error.GatewayBusy;
    return amount;
}
pub const ChargeCard = activity.Def("charge_card", chargeCard);

fn checkout(ctx: *workflow.Context, amount: u32) !u32 {
    return ctx.executeActivity(ChargeCard, .{
        .start_to_close_timeout = .fromSeconds(10),
        .retry_policy = .{ .initial_interval = .fromMilliseconds(10), .maximum_attempts = 3 },
    }, .{amount}).get();
}
pub const Checkout = workflow.Def("checkout", checkout);
// end-example

test "concepts: a plain error is retried" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Checkout);
    try env.registerActivity(ChargeCard);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqual(@as(u32, 42), try env.executeWorkflow(Checkout, .{42}, arena.allocator(), null));
}

// example: concepts-failure-non-retryable
fn validateCard(ctx: *activity.Context, number: []const u8) !void {
    if (number.len != 16) return ctx.fail(.{
        .message = "validate_card: a card number has 16 digits",
        .type = "InvalidCard",
        // No further attempt, whatever the retry policy allows.
        .non_retryable = true,
    });
}
pub const ValidateCard = activity.Def("validate_card", validateCard);

fn register(ctx: *workflow.Context, number: []const u8) ![]const u8 {
    const future = ctx.executeActivity(ValidateCard, .{ .start_to_close_timeout = .fromSeconds(10) }, .{number});
    future.get() catch |err| switch (err) {
        // The Zig error says that the activity failed; the future holds the Temporal failure.
        error.ActivityFailed => {
            const cause = temporal.failure.rootCause(future.failure().?);
            return std.fmt.allocPrint(ctx.allocator(), "rejected: {s}", .{cause.message});
        },
        else => return err,
    };
    return "registered";
}
pub const Register = workflow.Def("register", register);
// end-example

test "concepts: a non-retryable failure reaches the workflow after one attempt" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(Register);
    try env.registerActivity(ValidateCard);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqualStrings(
        "rejected: validate_card: a card number has 16 digits",
        try env.executeWorkflow(Register, .{"1234"}, arena.allocator(), null),
    );
    try testing.expectEqualStrings("registered", try env.executeWorkflow(Register, .{"1234567812345678"}, arena.allocator(), null));
}

// example: concepts-failure-chain
fn registerOrFail(ctx: *workflow.Context, number: []const u8) !void {
    const future = ctx.executeActivity(ValidateCard, .{ .start_to_close_timeout = .fromSeconds(10) }, .{number});
    future.get() catch |err| {
        // The activity failure wraps the failure validate_card raised.
        if (future.failure()) |f| ctx.logger().warn("validation failed", .{
            .chain = try std.fmt.allocPrint(ctx.allocator(), "{f}", .{temporal.failure.chain(f.*)}),
        });
        return err; // fails the workflow with that failure
    };
}
pub const RegisterOrFail = workflow.Def("register_or_fail", registerOrFail);
// end-example

test "concepts: a failure's chain prints every cause" {
    const env = try temporal.testing.WorkflowEnvironment.start(testing.allocator, testing.io);
    defer env.deinit();
    try env.registerWorkflow(RegisterOrFail);
    try env.registerActivity(ValidateCard);

    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var failure: ?temporal.Failure = null;
    try testing.expectError(error.WorkflowFailed, env.executeWorkflow(RegisterOrFail, .{"1234"}, arena.allocator(), &failure));
    const text = try std.fmt.allocPrint(arena.allocator(), "{f}", .{temporal.failure.chain(failure.?)});
    try testing.expect(std.mem.endsWith(u8, text, "validate_card: a card number has 16 digits (InvalidCard)"));
}

// example: concepts-ownership-arena
fn shout(ctx: *activity.Context, text: []const u8) ![]const u8 {
    // The attempt's memory: freed once its result has been reported.
    return std.ascii.allocUpperString(ctx.allocator(), text);
}
pub const Shout = activity.Def("shout", shout);

fn shoutAll(ctx: *workflow.Context, words: []const []const u8) ![]const []const u8 {
    // The run's memory: kept while the run is cached, freed when it leaves the cache.
    const loud = try ctx.allocator().alloc([]const u8, words.len);
    for (words, loud) |word, *out| {
        // The activity's result is decoded into the run's memory too.
        out.* = try ctx.executeActivity(Shout, .{ .start_to_close_timeout = .fromSeconds(10) }, .{word}).get();
    }
    return loud;
}
pub const ShoutAll = workflow.Def("shout_all", shoutAll);

fn shoutWords(gpa: std.mem.Allocator, io: std.Io) !void {
    // Owned handles: each is released by its own deinit, in reverse order.
    const env = try temporal.testing.WorkflowEnvironment.start(gpa, io);
    defer env.deinit();
    try env.registerWorkflow(ShoutAll);
    try env.registerActivity(Shout);

    // Results are allocated in the arena the caller passes; one deinit frees them all.
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const words: []const []const u8 = &.{ "hello", "world" };
    const loud = try env.executeWorkflow(ShoutAll, .{words}, arena.allocator(), null);
    if (!std.mem.eql(u8, loud[1], "WORLD")) return error.UnexpectedResult;
}
// end-example

test "concepts: results live in the caller's arena, handles end with deinit" {
    // testing.allocator fails the test if anything is left unfreed.
    try shoutWords(testing.allocator, testing.io);
}
