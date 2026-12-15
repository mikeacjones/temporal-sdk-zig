//! Lists the public names reachable through the build's api_root module.
//!
//!     api-list            one public name per line, in byte order, duplicates removed
//!     api-list --kinds    the same names in the same order, each `<name>\t<kind>`
//!
//! `<kind>` says whether Zig 0.17.1 autodoc (`zig build docs`) can open the name:
//!
//! - `decl`: a declaration autodoc can open.
//! - `field`: a struct, union or tuple field.
//! - `enum_value`: an enum's value.
//! - `error_member`: a member of an error set.
//! - `generic`: a declaration listed below a type returned by a generic function.
//!
//! The rule: a name from a container's `field_names` is `field` (`enum_value` for an enum),
//! and a name from an error set's `error_names` is `error_member`, wherever it is. A
//! declaration is `generic` when some type on its path, its parent included, has a `(` in
//! its `@typeName` (an instantiation such as `metrics.Counter`); otherwise it is `decl`. The
//! declaration that names an instantiation is itself `decl`; only what is below it is
//! `generic`. Declarations of a std type reached outside a generic type are `decl`, because
//! sources.tar holds std.
//!
//! Autodoc resolves names by syntax and this tool sees types, so the rule is an
//! approximation. It matched autodoc's `find_decl` exactly for every name of the SDK when it
//! was written (1,360 of 4,325 names are `decl`). A public declaration whose type autodoc
//! cannot follow for another reason, such as a type chosen by `if` or `switch` or built with
//! a builtin, would be marked `decl` wrongly; the SDK has none.
//!
//! The same holds for a declaration made by calling a generic function that returns an
//! existing named type (`pub fn Pick(comptime T: type) type { return Bar; }`,
//! `pub const X = Pick(u8);`). `X` and `Bar` are the same type, so `@typeName(X)` is
//! `Bar`'s name, without a `(`, and reflection cannot tell `X` from the alias
//! `pub const X = Bar;`, which autodoc can open. So `X`'s members are marked `decl` although
//! autodoc cannot evaluate the call to open them. The SDK has no public name of this shape.

const std = @import("std");
const Root = @import("api_root");
const options = @import("api_options");

pub fn main(init: std.process.Init) anyerror!void {
    var args = std.process.Args.Iterator.initAllocator(init.minimal.args, init.arena.allocator()) catch |err| {
        std.debug.print("api: cannot read arguments: {t}\n", .{err});
        std.process.exit(1);
    };
    _ = args.skip();
    var with_kinds = false;
    if (args.next()) |arg| {
        if (!std.mem.eql(u8, arg, "--kinds") or args.next() != null) {
            std.debug.print("api: takes no arguments except --kinds\n", .{});
            std.process.exit(2);
        }
        with_kinds = true;
    }

    var buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(init.io, &buffer);
    writeList(init.arena.allocator(), &stdout, with_kinds) catch |err| {
        // A reader that stops early, such as `head`, closes the pipe: the list was cut off on
        // purpose. std.process.Init's Io.Threaded ignores SIGPIPE, so this arrives as an error.
        if (err == error.WriteFailed and stdout.err != null and stdout.err.? == error.BrokenPipe) return;
        std.debug.print("api: cannot write public names: {t}\n", .{err});
        std.process.exit(1);
    };
}

const Path = struct { path: []const u8, kind: Kind };

fn writeList(arena: std.mem.Allocator, stdout: *std.Io.File.Writer, with_kinds: bool) !void {
    const paths = try arena.alloc(Path, names.len);
    // The walk records each parent before its children.
    for (names, paths) |name, *path| {
        const parent = if (name.parent) |index| paths[index].path else options.root_name;
        path.* = .{
            .path = try arena.print("{s}.{f}", .{ parent, std.zig.fmtId(name.identifier) }),
            .kind = name.kind,
        };
    }
    std.mem.sortUnstable(Path, paths, {}, struct {
        fn lessThan(_: void, a: Path, b: Path) bool {
            return std.mem.lessThan(u8, a.path, b.path);
        }
    }.lessThan);

    const writer = &stdout.interface;
    for (paths, 0..) |name, i| {
        // A path names one thing, so its duplicates carry the same kind.
        if (i != 0 and std.mem.eql(u8, paths[i - 1].path, name.path)) continue;
        if (with_kinds) {
            try writer.print("{s}\t{t}\n", .{ name.path, name.kind });
        } else {
            try writer.print("{s}\n", .{name.path});
        }
    }
    try writer.flush();
}

const initial_branch_quota = 1_000_000;
const names = names: {
    @setEvalBranchQuota(initial_branch_quota);
    var skipped: [options.skip.len]?type = undefined;
    for (options.skip, &skipped) |path, *ty| ty.* = skipType(Root, path);

    var listing: Listing = .{};
    walkDecls(&listing, Root, null, &.{Root}, &skipped, @typeInfo(Root).@"struct".decl_names, false);
    var result: [listing.len]Name = undefined;
    var entry = listing.head;
    var index = result.len;
    while (entry) |node| {
        index -= 1;
        result[index] = node.name;
        entry = node.next;
    }
    break :names result;
};

/// What a name is, which decides whether autodoc can open it; see the header.
const Kind = enum { decl, field, enum_value, error_member, generic };
const Name = struct { parent: ?usize, identifier: []const u8, kind: Kind };

fn declKind(generic: bool) Kind {
    return if (generic) .generic else .decl;
}

fn fieldKind(comptime T: type) Kind {
    return if (@typeInfo(T) == .@"enum") .enum_value else .field;
}

// Build the list at comptime, where reflection can access declaration values that are types.
const Listing = struct {
    const Entry = struct { name: Name, next: ?*const Entry };

    head: ?*const Entry = null,
    len: usize = 0,

    fn add(listing: *Listing, parent: ?usize, identifier: []const u8, kind: Kind) usize {
        const index = listing.len;
        // Grant more reflection work as the walk discovers names, including aliases.
        @setEvalBranchQuota(initial_branch_quota +| @as(u32, @intCast(index)) *| 64);
        const entry: Entry = .{ .name = .{ .parent = parent, .identifier = identifier, .kind = kind }, .next = listing.head };
        listing.head = &entry;
        listing.len += 1;
        return index;
    }
};

fn skipType(comptime T: type, path: []const u8) ?type {
    switch (@typeInfo(T)) {
        .@"struct", .@"union", .@"enum", .@"opaque" => {},
        else => return null,
    }
    const name, const rest = std.mem.cutScalar(u8, path, '.') orelse .{ path, "" };
    if (!@hasDecl(T, name) or @TypeOf(@field(T, name)) != type) return null;
    const child = @field(T, name);
    return if (rest.len == 0) child else skipType(child, rest);
}

/// Lists `decl_names` of `T` below `parent`; `generic` says whether `T` is, or lies below, a
/// type that a generic function returns.
fn walkDecls(listing: *Listing, comptime T: type, parent: ?usize, ancestors: []const type, skipped: []const ?type, decl_names: []const [:0]const u8, generic: bool) void {
    for (decl_names) |name| {
        const child = listing.add(parent, name, declKind(generic));
        if (@TypeOf(@field(T, name)) == type) {
            walkType(listing, @field(T, name), child, ancestors, skipped, generic);
        }
    }
}

fn walkType(listing: *Listing, comptime T: type, parent: usize, ancestors: []const type, skipped: []const ?type, inherited_generic: bool) void {
    // Autodoc cannot open a declaration inside a type a generic function returns, whose type
    // name has the call's arguments in parentheses, nor anything below one.
    const generic = inherited_generic or std.mem.findScalar(u8, @typeName(T), '(') != null;
    for (skipped) |ty| if (ty == T) return;
    // Stop cycles along this path. Aliases on other paths still expand the same type.
    for (ancestors) |ty| if (ty == T) return;

    if (isStd(T)) {
        // List a std type one level deep without evaluating its declarations: some are
        // deprecation stubs that evaluate to @compileError (std.Uri.getHost, for example).
        switch (@typeInfo(T)) {
            inline .@"struct", .@"union", .@"enum" => |info| {
                for (info.field_names) |name| _ = listing.add(parent, name, fieldKind(T));
                for (info.decl_names) |name| _ = listing.add(parent, name, declKind(generic));
            },
            .@"opaque" => |info| for (info.decl_names) |name| {
                _ = listing.add(parent, name, declKind(generic));
            },
            else => unreachable,
        }
        return;
    }

    switch (@typeInfo(T)) {
        inline .@"struct", .@"union", .@"enum" => |info| {
            for (info.field_names) |name| _ = listing.add(parent, name, fieldKind(T));
            walkDecls(listing, T, parent, ancestors ++ &[_]type{T}, skipped, info.decl_names, generic);
        },
        .@"opaque" => |info| walkDecls(listing, T, parent, ancestors ++ &[_]type{T}, skipped, info.decl_names, generic),
        .error_set => |info| for (info.error_names orelse &.{}) |name| {
            _ = listing.add(parent, name, .error_member);
        },
        else => {},
    }
}

/// Reports whether `T` is a container declared in std and reachable from `@import("std")`
/// along the path its type name spells. Only declarations on that path are evaluated, and the
/// final identity test keeps an SDK type whose name looks like a std path from matching.
/// Generic instantiations and types std does not name publicly are not recognised.
fn isStd(comptime T: type) bool {
    var current: type = std;
    var segments = std.mem.splitScalar(u8, @typeName(T), '.');
    while (segments.next()) |segment| {
        switch (@typeInfo(current)) {
            .@"struct", .@"union", .@"enum", .@"opaque" => {},
            else => return false,
        }
        if (!@hasDecl(current, segment) or @TypeOf(@field(current, segment)) != type) return false;
        current = @field(current, segment);
    }
    return current == T;
}
