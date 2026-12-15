//! Checks the API reference `zig build docs` installs and the concepts guide that links into it.
//!
//!     docs-check output <docs dir>
//!     docs-check guide <root dir> <guide path> <README path> <api list file> <docs url>
//!
//! `output` passes when `<docs dir>/index.html` and `<docs dir>/sources.tar` are non-empty
//! regular files and sources.tar has the member `temporal/temporal.zig`, the root of the
//! module autodoc documents.
//!
//! `guide` reads its paths relative to the root. It checks that the guide has the sections
//! `## The deterministic workflow Io`, `## Errors and failures` and `## Memory ownership`, each
//! with at least one declaration link (a Markdown link whose target starts with `<docs url>#`);
//! that every declaration link's fragment is a name the api list (the stdout of
//! `zig build api -- --kinds`, `<name>\t<kind>` per line) marks `decl`; that the guide has no `<!-- example: unchecked -->`
//! marker, so readme-check compiles every Zig block in it; that the guide links README.md's
//! section `#coming-from-another-temporal-sdk`; and that README.md has that section, links it
//! before its `## Contents` line, and links docs/concepts.md. Lines inside fenced code blocks
//! are not read for headings or links.
//!
//! Only `decl` names have a page in the API reference: Zig 0.17.1 autodoc opens neither
//! struct or union fields, enum values, error-set members, nor declarations inside a type
//! that a generic function returns, so a link to one of those lands on a page that says the
//! name is not found. Each of those kinds is reported with what to link instead.
//!
//! Every problem is one stderr line, `docs-check: <path>:<line>: ...`, and all of them are
//! listed before the tool exits 1. Exit 0: nothing found; 1: a problem found or an input
//! could not be read; 2: bad arguments.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The sections the guide must have, as lines at column 0.
pub const sections = [_][]const u8{
    "## The deterministic workflow Io",
    "## Errors and failures",
    "## Memory ownership",
};
const unchecked_marker = "<!-- example: unchecked -->";
const readme_section = "## Coming from another Temporal SDK";
const readme_anchor = "#coming-from-another-temporal-sdk";
const guide_to_readme = "../README.md" ++ readme_anchor;
const readme_to_guide = "docs/concepts.md";
const contents_line = "## Contents";
const sources_root = "temporal/temporal.zig";
const read_limit: Io.Limit = .limited(16 * 1024 * 1024);

const Problems = std.ArrayList([]const u8);

/// What a name in `api-list --kinds` is. Only `decl` has a page in the API reference.
pub const Kind = enum { decl, field, enum_value, error_member, generic };

/// Checks the docs directory `dir`, named `dir_name` in the problems.
pub fn checkOutput(arena: Allocator, io: Io, dir: Io.Dir, dir_name: []const u8, problems: *Problems) Allocator.Error!void {
    inline for (.{ "index.html", "sources.tar" }) |name| {
        if (dir.statFile(io, name, .{})) |stat| {
            if (stat.kind != .file) {
                try problems.append(arena, try std.fmt.allocPrint(arena, "{s}/{s}: is a {t}, not a regular file; run zig build docs and check that the compiler emits docs", .{ dir_name, name, stat.kind }));
            } else if (stat.size == 0) {
                try problems.append(arena, try std.fmt.allocPrint(arena, "{s}/{s}: is empty; the docs compile emitted no content", .{ dir_name, name }));
            } else if (std.mem.eql(u8, name, "sources.tar")) {
                try checkSources(arena, io, dir, dir_name, problems);
            }
        } else |err| {
            try problems.append(arena, try std.fmt.allocPrint(arena, "{s}/{s}: cannot read it: {t}; the docs compile did not emit it", .{ dir_name, name, err }));
        }
    }
}

/// Looks for `sources_root` among sources.tar's members, reading the headers from the file
/// (the archive holds every source file autodoc shows, std included, some tens of MiB).
fn checkSources(arena: Allocator, io: Io, dir: Io.Dir, dir_name: []const u8, problems: *Problems) Allocator.Error!void {
    const found = findMember(io, dir, "sources.tar", sources_root) catch |err| {
        try problems.append(arena, try std.fmt.allocPrint(arena, "{s}/sources.tar: cannot read it as a tar archive: {t}", .{ dir_name, err }));
        return;
    };
    if (!found) try problems.append(arena, try std.fmt.allocPrint(arena, "{s}/sources.tar: has no member {s}; the docs object must be named \"temporal\" and rooted at src/temporal.zig", .{ dir_name, sources_root }));
}

fn findMember(io: Io, dir: Io.Dir, tar_name: []const u8, member: []const u8) !bool {
    const file = try dir.openFile(io, tar_name, .{});
    defer file.close(io);
    var buffer: [64 * 1024]u8 = undefined;
    var reader = file.reader(io, &buffer);
    var file_name_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var link_name_buffer: [std.fs.max_path_bytes]u8 = undefined;
    var it: std.tar.Iterator = .init(&reader.interface, .{
        .file_name_buffer = &file_name_buffer,
        .link_name_buffer = &link_name_buffer,
    });
    while (try it.next()) |entry| {
        if (entry.kind == .file and std.mem.eql(u8, entry.name, member)) return true;
    }
    return false;
}

pub const GuideInputs = struct {
    guide_path: []const u8,
    guide: []const u8,
    readme_path: []const u8,
    readme: []const u8,
    /// `api-list --kinds`' output: `<name>\t<kind>` per line.
    api_list: []const u8,
    docs_url: []const u8,
};

/// Checks the guide and README.md's links to and from it; appends one line per problem.
pub fn checkGuide(arena: Allocator, in: GuideInputs, problems: *Problems) Allocator.Error!void {
    var names: std.StringHashMapUnmanaged(Kind) = .empty;
    var api_lines = std.mem.splitScalar(u8, in.api_list, '\n');
    var api_line_number: usize = 0;
    while (api_lines.next()) |raw| {
        api_line_number += 1;
        const text = std.mem.trimEnd(u8, raw, "\r");
        if (text.len == 0) continue;
        const name, const kind_word = std.mem.cutScalar(u8, text, '\t') orelse .{ "", "" };
        const kind = std.meta.stringToEnum(Kind, kind_word);
        if (name.len == 0 or kind == null) {
            try problems.append(arena, try std.fmt.allocPrint(arena, "api list: line {d}: expected <name>\\t<kind> as api-list --kinds prints it", .{api_line_number}));
            continue;
        }
        try names.put(arena, name, kind.?);
    }

    const prefix = try std.fmt.allocPrint(arena, "{s}#", .{in.docs_url});
    var seen: [sections.len]?usize = @splat(null);
    var linked: [sections.len]bool = @splat(false);
    var current: ?usize = null;
    var links_readme = false;

    var lines: Lines = .init(in.guide);
    while (lines.next()) |line| {
        if (marksUnchecked(line.text))
            try problems.append(arena, try std.fmt.allocPrint(arena, "{s}:{d}: has the marker {s}; every Zig block in the guide must be compiled, so give it a region in examples/readme/concepts.zig", .{ in.guide_path, line.number, unchecked_marker }));
        if (line.in_code) continue;
        if (std.mem.startsWith(u8, line.text, "## ")) {
            current = null;
            for (sections, 0..) |heading, i| {
                if (std.mem.eql(u8, std.mem.trimEnd(u8, line.text, " \t\r"), heading)) {
                    current = i;
                    if (seen[i] == null) seen[i] = line.number;
                }
            }
        }
        var targets: LinkTargets = .{ .text = line.text };
        while (targets.next()) |target| {
            if (std.mem.eql(u8, target, guide_to_readme)) links_readme = true;
            if (!std.mem.startsWith(u8, target, prefix)) continue;
            if (current) |i| linked[i] = true;
            const fragment = target[prefix.len..];
            const what: []const u8 = switch (names.get(fragment) orelse {
                try problems.append(arena, try std.fmt.allocPrint(arena, "{s}:{d}: links {s}, which is not a public name in zig build api's list; link a declaration it lists (nothing below temporal.proto)", .{ in.guide_path, line.number, fragment }));
                continue;
            }) {
                .decl => continue,
                .field => "a struct or union field; the API reference has no page for a field, so link the type that declares it",
                .enum_value => "an enum value; the API reference has no page for an enum value, so link the enum",
                .error_member => "a member of an error set; the API reference has no page for an error, so link the error set",
                .generic => "a declaration inside a type that a generic function returns; the API reference cannot open it, so link the declaration that names the type",
            };
            try problems.append(arena, try std.fmt.allocPrint(arena, "{s}:{d}: links {s}, {s}", .{ in.guide_path, line.number, fragment, what }));
        }
    }
    for (sections, seen, linked) |heading, maybe_line, has_link| {
        if (maybe_line) |n| {
            if (!has_link) try problems.append(arena, try std.fmt.allocPrint(arena, "{s}:{d}: section \"{s}\" links no declaration; link at least one as [`name`]({s}#temporal.<path>)", .{ in.guide_path, n, heading, in.docs_url }));
        } else {
            try problems.append(arena, try std.fmt.allocPrint(arena, "{s}: has no line \"{s}\"; add that section, at column 0", .{ in.guide_path, heading }));
        }
    }
    if (!links_readme)
        try problems.append(arena, try std.fmt.allocPrint(arena, "{s}: has no link to {s}; link README.md's section for readers who know another Temporal SDK", .{ in.guide_path, guide_to_readme }));

    try checkReadme(arena, in.readme_path, in.readme, problems);
}

fn checkReadme(arena: Allocator, path: []const u8, readme: []const u8, problems: *Problems) Allocator.Error!void {
    var has_section = false;
    var anchor_before_contents = false;
    var contents_seen = false;
    var links_guide = false;
    var lines: Lines = .init(readme);
    while (lines.next()) |line| {
        if (line.in_code) continue;
        const trimmed = std.mem.trimEnd(u8, line.text, " \t\r");
        if (std.mem.eql(u8, trimmed, readme_section)) has_section = true;
        if (std.mem.eql(u8, trimmed, contents_line)) contents_seen = true;
        var targets: LinkTargets = .{ .text = line.text };
        while (targets.next()) |target| {
            if (!contents_seen and std.mem.eql(u8, target, readme_anchor)) anchor_before_contents = true;
            if (std.mem.eql(u8, target, readme_to_guide) or
                (std.mem.startsWith(u8, target, readme_to_guide) and target[readme_to_guide.len] == '#')) links_guide = true;
        }
    }
    if (!has_section)
        try problems.append(arena, try std.fmt.allocPrint(arena, "{s}: has no line \"{s}\"; add the section for users of other Temporal SDKs, at column 0", .{ path, readme_section }));
    if (!anchor_before_contents)
        try problems.append(arena, try std.fmt.allocPrint(arena, "{s}: has no link to {s} before its \"{s}\" line; link the section from the introduction", .{ path, readme_anchor, contents_line }));
    if (!links_guide)
        try problems.append(arena, try std.fmt.allocPrint(arena, "{s}: has no link to {s}; link the concepts guide", .{ path, readme_to_guide }));
}

/// Whether `line` has a marker that tools/readme_examples.zig reads as `unchecked`, which
/// trims the spaces around the id, so `<!-- example:  unchecked -->` counts too.
fn marksUnchecked(line: []const u8) bool {
    const open = "<!-- example:";
    const start = std.mem.find(u8, line, open) orelse return false;
    const rest = line[start + open.len ..];
    const end = std.mem.find(u8, rest, "-->") orelse return false;
    return std.mem.eql(u8, std.mem.trim(u8, rest[0..end], " \t"), "unchecked");
}

/// The lines of a Markdown text, numbered from 1, each marked when it is inside a fenced code
/// block or is one of its fences.
const Lines = struct {
    it: std.mem.SplitIterator(u8, .scalar),
    number: usize = 0,
    fence: ?[]const u8 = null,

    const Line = struct { text: []const u8, number: usize, in_code: bool };

    fn init(text: []const u8) Lines {
        return .{ .it = std.mem.splitScalar(u8, text, '\n') };
    }

    fn next(l: *Lines) ?Line {
        const text = std.mem.trimEnd(u8, l.it.next() orelse return null, "\r");
        l.number += 1;
        const start = std.mem.trimStart(u8, text, " \t");
        if (l.fence) |open| {
            if (std.mem.startsWith(u8, start, open) and std.mem.trim(u8, start, " \t").len == fenceLen(start)) l.fence = null;
            return .{ .text = text, .number = l.number, .in_code = true };
        }
        const n = fenceLen(start);
        if (n >= 3) {
            l.fence = start[0..n];
            return .{ .text = text, .number = l.number, .in_code = true };
        }
        return .{ .text = text, .number = l.number, .in_code = false };
    }

    /// The length of the run of backticks or tildes `s` starts with.
    fn fenceLen(s: []const u8) usize {
        if (s.len == 0 or (s[0] != '`' and s[0] != '~')) return 0;
        return std.mem.findNone(u8, s, s[0..1]) orelse s.len;
    }
};

/// The targets of the inline links `[text](target)` on one line.
const LinkTargets = struct {
    text: []const u8,
    pos: usize = 0,

    fn next(t: *LinkTargets) ?[]const u8 {
        while (std.mem.findPos(u8, t.text, t.pos, "](")) |open| {
            const start = open + 2;
            const end = std.mem.findScalarPos(u8, t.text, start, ')') orelse return null;
            t.pos = end + 1;
            // A title (`[x](url "title")`) follows the destination after whitespace.
            const inner = std.mem.trimStart(u8, t.text[start..end], " \t");
            const destination = inner[0 .. std.mem.findAny(u8, inner, " \t") orelse inner.len];
            const target = std.mem.trim(u8, destination, "<>");
            if (target.len > 0) return target;
        }
        return null;
    }
};

pub fn main(init: std.process.Init) anyerror!void {
    const io = init.io;
    const arena = init.arena.allocator();
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.skip();
    const mode = args.next() orelse usage();
    var problems: Problems = .empty;
    if (std.mem.eql(u8, mode, "output")) {
        const dir_name = args.next() orelse usage();
        if (args.next() != null) usage();
        var dir = Io.Dir.cwd().openDir(io, dir_name, .{}) catch |err| fail("{s}: cannot open the docs directory: {t}", .{ dir_name, err });
        defer dir.close(io);
        try checkOutput(arena, io, dir, dir_name, &problems);
    } else if (std.mem.eql(u8, mode, "guide")) {
        var operands: [5][]const u8 = undefined;
        for (&operands) |*operand| operand.* = args.next() orelse usage();
        if (args.next() != null) usage();
        const root_name, const guide_path, const readme_path, const list_path, const docs_url = operands;
        var root = Io.Dir.cwd().openDir(io, root_name, .{}) catch |err| fail("{s}: cannot open the root directory: {t}", .{ root_name, err });
        defer root.close(io);
        const read = struct {
            fn file(a: Allocator, i: Io, dir: Io.Dir, path: []const u8) []const u8 {
                return dir.readFileAlloc(i, path, a, read_limit) catch |err| fail("{s}: cannot read it: {t}", .{ path, err });
            }
        }.file;
        // The api list is a build output named by an absolute path.
        const api_list = Io.Dir.cwd().readFileAlloc(io, list_path, arena, read_limit) catch |err| fail("{s}: cannot read the api list: {t}", .{ list_path, err });
        try checkGuide(arena, .{
            .guide_path = guide_path,
            .guide = read(arena, io, root, guide_path),
            .readme_path = readme_path,
            .readme = read(arena, io, root, readme_path),
            .api_list = api_list,
            .docs_url = docs_url,
        }, &problems);
    } else usage();
    for (problems.items) |p| std.debug.print("docs-check: {s}\n", .{p});
    if (problems.items.len > 0) std.process.exit(1);
}

fn fail(comptime format: []const u8, args: anytype) noreturn {
    std.debug.print("docs-check: " ++ format ++ "\n", args);
    std.process.exit(1);
}

fn usage() noreturn {
    std.debug.print("usage: docs-check output <docs dir>\n       docs-check guide <root dir> <guide path> <README path> <api list file> <docs url>\n", .{});
    std.process.exit(2);
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

const test_url = "https://example.test/docs/";
const good_guide =
    \\# Concepts
    \\
    \\See [the comparison](../README.md#coming-from-another-temporal-sdk).
    \\
    \\## The deterministic workflow Io
    \\
    \\Use [`workflow.Context`](https://example.test/docs/#temporal.workflow.Context).
    \\
    \\## Errors and failures
    \\
    \\Use [`failure.chain`](https://example.test/docs/#temporal.failure.chain).
    \\
    \\## Memory ownership
    \\
    \\Free with [`deinit`](https://example.test/docs/#temporal.client.Client.deinit).
    \\
;
const good_readme =
    \\# SDK
    \\
    \\See [another SDK](#coming-from-another-temporal-sdk) and [concepts](docs/concepts.md).
    \\
    \\## Contents
    \\
    \\## Coming from another Temporal SDK
    \\
;
const good_list = "temporal.client.Client\tdecl\n" ++
    "temporal.client.Client.deinit\tdecl\n" ++
    "temporal.client.Options\tdecl\n" ++
    "temporal.client.Options.namespace\tfield\n" ++
    "temporal.common.Priority\tdecl\n" ++
    "temporal.common.Priority.high\tenum_value\n" ++
    "temporal.failure.chain\tdecl\n" ++
    "temporal.failure.Error\tdecl\n" ++
    "temporal.failure.Error.Canceled\terror_member\n" ++
    "temporal.metrics.Counter\tdecl\n" ++
    "temporal.metrics.Counter.deinit\tgeneric\n" ++
    "temporal.workflow.Context\tdecl\n";

fn guideProblems(arena: *std.heap.ArenaAllocator, guide: []const u8, readme: []const u8) ![]const []const u8 {
    return guideProblemsWithList(arena, guide, readme, good_list);
}

fn guideProblemsWithList(arena: *std.heap.ArenaAllocator, guide: []const u8, readme: []const u8, api_list: []const u8) ![]const []const u8 {
    var problems: Problems = .empty;
    try checkGuide(arena.allocator(), .{
        .guide_path = "docs/concepts.md",
        .guide = guide,
        .readme_path = "README.md",
        .readme = readme,
        .api_list = api_list,
        .docs_url = test_url,
    }, &problems);
    return problems.items;
}

fn replace(arena: *std.heap.ArenaAllocator, text: []const u8, needle: []const u8, replacement: []const u8) ![]const u8 {
    try testing.expect(std.mem.find(u8, text, needle) != null);
    return std.mem.replaceOwned(u8, arena.allocator(), text, needle, replacement);
}

fn expectOne(problems: []const []const u8, expected: []const u8) !void {
    if (problems.len != 1 or std.mem.find(u8, problems[0], expected) == null) {
        for (problems) |p| std.debug.print("problem: {s}\n", .{p});
        return error.TestExpectedProblem;
    }
}

test "guide: a guide and README that meet every rule pass" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqual(0, (try guideProblems(&arena, good_guide, good_readme)).len);
}

test "guide: a missing section is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "## Memory ownership", "## Memory");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md: has no line \"## Memory ownership\"");
}

test "guide: a heading inside a code block is not a section" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "## Memory ownership\n", "```\n## Memory ownership\n```\n");
    const problems = try guideProblems(&arena, guide, good_readme);
    try testing.expect(problems.len >= 1);
    try testing.expect(std.mem.find(u8, problems[0], "has no line \"## Memory ownership\"") != null);
}

test "guide: a section without a declaration link is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "(https://example.test/docs/#temporal.failure.chain)", "(https://example.test/other/#temporal.failure.chain)");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:9: section \"## Errors and failures\" links no declaration");
}

test "guide: a link to a name the api list lacks is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "#temporal.workflow.Context", "#temporal.workflow.Contexts");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:7: links temporal.workflow.Contexts, which is not a public name");
}

test "guide: a link to a struct field is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "#temporal.workflow.Context", "#temporal.client.Options.namespace");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:7: links temporal.client.Options.namespace, a struct or union field; the API reference has no page for a field, so link the type that declares it");
}

test "guide: a link to an enum value is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "#temporal.workflow.Context", "#temporal.common.Priority.high");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:7: links temporal.common.Priority.high, an enum value; the API reference has no page for an enum value, so link the enum");
}

test "guide: a link to an error-set member is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "#temporal.failure.chain", "#temporal.failure.Error.Canceled");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:11: links temporal.failure.Error.Canceled, a member of an error set; the API reference has no page for an error, so link the error set");
}

test "guide: a link to a declaration inside a generic-function type is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "#temporal.client.Client.deinit", "#temporal.metrics.Counter.deinit");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:15: links temporal.metrics.Counter.deinit, a declaration inside a type that a generic function returns; the API reference cannot open it, so link the declaration that names the type");
}

test "guide: a link to the declaration that names a generic-function type passes" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "#temporal.client.Client.deinit", "#temporal.metrics.Counter");
    try testing.expectEqual(0, (try guideProblems(&arena, guide, good_readme)).len);
}

test "guide: a malformed api list line is reported and ignored" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    // The old list format, a name without its kind, and an unknown kind word.
    const list = try std.fmt.allocPrint(arena.allocator(), "{s}temporal.other\ntemporal.thing\tmethod\n", .{good_list});
    const problems = try guideProblemsWithList(&arena, good_guide, good_readme, list);
    if (problems.len != 2) {
        for (problems) |p| std.debug.print("problem: {s}\n", .{p});
        return error.TestExpectedProblem;
    }
    try testing.expectEqualStrings("api list: line 13: expected <name>\\t<kind> as api-list --kinds prints it", problems[0]);
    try testing.expectEqualStrings("api list: line 14: expected <name>\\t<kind> as api-list --kinds prints it", problems[1]);
}

test "guide: a link to a name on a malformed api list line is reported as unknown" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const list = "temporal.client.Client\tdecl\ntemporal.client.Client.deinit\tdecl\ntemporal.failure.chain\tdecl\ntemporal.workflow.Context\n";
    const problems = try guideProblemsWithList(&arena, good_guide, good_readme, list);
    try testing.expectEqual(2, problems.len);
    try testing.expectEqualStrings("api list: line 4: expected <name>\\t<kind> as api-list --kinds prints it", problems[0]);
    try testing.expect(std.mem.find(u8, problems[1], "docs/concepts.md:7: links temporal.workflow.Context, which is not a public name") != null);
}

test "guide: the unchecked marker is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try std.fmt.allocPrint(arena.allocator(), "{s}<!-- example: unchecked -->\n```zig\nconst x = 1;\n```\n", .{good_guide});
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:16: has the marker <!-- example: unchecked -->");
}

test "guide: a guide without the link to README.md's section is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "(../README.md#coming-from-another-temporal-sdk)", "(../README.md)");
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md: has no link to ../README.md#coming-from-another-temporal-sdk");
}

test "guide: README.md without the section is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const readme = try replace(&arena, good_readme, "## Coming from another Temporal SDK", "## Coming from elsewhere");
    try expectOne(try guideProblems(&arena, good_guide, readme), "README.md: has no line \"## Coming from another Temporal SDK\"");
}

test "guide: README.md linking the section only after its contents is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const readme = try replace(&arena, good_readme, "[another SDK](#coming-from-another-temporal-sdk) and ", "");
    const moved = try std.fmt.allocPrint(arena.allocator(), "{s}[another SDK](#coming-from-another-temporal-sdk)\n", .{readme});
    try expectOne(try guideProblems(&arena, good_guide, moved), "README.md: has no link to #coming-from-another-temporal-sdk before its \"## Contents\" line");
}

test "guide: README.md without a link to the guide is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const readme = try replace(&arena, good_readme, "(docs/concepts.md)", "(docs/other.md)");
    try expectOne(try guideProblems(&arena, good_guide, readme), "README.md: has no link to docs/concepts.md");
}

test "guide: every problem is listed, not only the first" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqual(3 + 1 + 3, (try guideProblems(&arena, "# Concepts\n", "# SDK\n")).len);
}

fn writeTar(dir: Io.Dir, members: []const []const u8) !void {
    var file = try dir.createFile(testing.io, "sources.tar", .{});
    defer file.close(testing.io);
    var buffer: [4096]u8 = undefined;
    var file_writer = file.writer(testing.io, &buffer);
    var tar: std.tar.Writer = .{ .underlying_writer = &file_writer.interface };
    for (members) |member| try tar.writeFileBytes(member, "const x = 1;\n", .{});
    try tar.finishPedantically();
    try file_writer.interface.flush();
}

fn outputProblems(arena: *std.heap.ArenaAllocator, dir: Io.Dir) ![]const []const u8 {
    var problems: Problems = .empty;
    try checkOutput(arena.allocator(), testing.io, dir, "docs", &problems);
    return problems.items;
}

test "output: a docs directory with index.html and the module's sources passes" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "index.html", .data = "<html></html>\n" });
    try writeTar(tmp.dir, &.{ "std/std.zig", "temporal/temporal.zig" });
    try testing.expectEqual(0, (try outputProblems(&arena, tmp.dir)).len);
}

test "output: a missing index.html is reported" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try writeTar(tmp.dir, &.{"temporal/temporal.zig"});
    try expectOne(try outputProblems(&arena, tmp.dir), "docs/index.html: cannot read it: FileNotFound");
}

test "output: an empty index.html is reported" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "index.html", .data = "" });
    try writeTar(tmp.dir, &.{"temporal/temporal.zig"});
    try expectOne(try outputProblems(&arena, tmp.dir), "docs/index.html: is empty");
}

test "output: a missing sources.tar is reported" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "index.html", .data = "<html></html>\n" });
    try expectOne(try outputProblems(&arena, tmp.dir), "docs/sources.tar: cannot read it: FileNotFound");
}

test "output: an empty sources.tar is reported" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "index.html", .data = "<html></html>\n" });
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "sources.tar", .data = "" });
    try expectOne(try outputProblems(&arena, tmp.dir), "docs/sources.tar: is empty");
}

test "output: sources.tar without the module's root file is reported" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "index.html", .data = "<html></html>\n" });
    try writeTar(tmp.dir, &.{ "std/std.zig", "root/temporal.zig" });
    try expectOne(try outputProblems(&arena, tmp.dir), "docs/sources.tar: has no member temporal/temporal.zig");
}

test "output: a sources.tar that is not an archive is reported" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "index.html", .data = "<html></html>\n" });
    try tmp.dir.writeFile(testing.io, .{ .sub_path = "sources.tar", .data = "not a tar archive\n" });
    try expectOne(try outputProblems(&arena, tmp.dir), "docs/sources.tar: cannot read it as a tar archive");
}

test "guide: the unchecked marker with extra spaces is reported" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try std.fmt.allocPrint(arena.allocator(), "{s}<!-- example:  unchecked  -->\n```zig\nconst x = 1;\n```\n", .{good_guide});
    try expectOne(try guideProblems(&arena, guide, good_readme), "docs/concepts.md:16: has the marker");
}

test "guide: a link with a title is read by its destination" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const guide = try replace(&arena, good_guide, "#temporal.workflow.Context)", "#temporal.workflow.Context \"the context\")");
    try testing.expectEqual(0, (try guideProblems(&arena, guide, good_readme)).len);
}
