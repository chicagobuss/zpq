//! What each part of the query path in src/spine may import, checked on every build.
//!
//! A query goes one way: its meaning, a plan, then reading, work and output under one driver. The parts meet in
//! contract.zig and nowhere else, so each can change without the others. A new line here is a new dependency between
//! two parts, and worth a question first.

const std = @import("std");

/// Files or folders under src/: who may import what.
const Rule = struct { []const []const u8, []const []const u8 };

const contract = "spine/contract.zig";
/// Tiles for tests, and the check of them that only Debug makes.
const shapes = "spine/shapes.zig";
const rules = [_]Rule{
    .{ &.{contract}, &.{"core/types.zig"} },
    .{ &.{ "spine/stage.zig", "spine/stored.zig" }, &.{contract} },
    .{ &.{shapes}, &.{ contract, "spine/work/rows.zig" } },
    // Expressions bind through `core/resolver.zig` and `core/types.zig` rather than a synthetic Parquet footer.
    .{
        &.{"spine/meaning/"},
        &.{ contract, shapes, "spine/meaning/", "core/types.zig", "core/resolver.zig", "core/rules.zig", "core/expr/", "core/filter/", "core/diag.zig" },
    },
    .{ &.{ "spine/choose.zig", "spine/explain.zig" }, &.{ contract, "spine/meaning/programs.zig" } },
    // Globs and the types of a CSV file are still worked out inside the older path: hence the last two.
    .{
        &.{ "spine/read.zig", "spine/read/" },
        &.{ contract, "spine/read/", "core/", "io/", "local_fs.zig", "frontend.zig", "engine/csv_write.zig" },
    },
    // Steps see tiles. What a Parquet page or a file is, they can't even name.
    .{
        &.{ "spine/work.zig", "spine/work/" },
        &.{ contract, shapes, "spine/stage.zig", "spine/work/", "core/bytes.zig", "core/dec_sum.zig", "core/scratch.zig" },
    },
    .{
        &.{"spine/output/"},
        &.{ contract, "spine/stage.zig", "spine/work/rows.zig", "spine/output/", "core/", "engine/json_string.zig" },
    },
    .{
        &.{"spine/drive.zig"},
        &.{ contract, shapes, "spine/stored.zig", "core/blocking.zig", "core/ledger.zig", "core/spawn.zig" },
    },
    .{ &.{"spine/query.zig"}, &.{ "spine/", "core/diag.zig" } },
};

/// The first import in `text`, the file `path` under src/, that breaks a rule.
pub fn broken(arena: std.mem.Allocator, path: []const u8, text: []const u8) !?[]const u8 {
    // Tests may put any two parts together.
    if (std.mem.endsWith(u8, path, "_tests.zig")) return null;
    const inside = std.mem.startsWith(u8, path, "spine/");
    const may: []const []const u8 = for (rules) |rule| {
        if (covers(rule[0], path)) break rule[1];
    } else &.{};
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, std.mem.trimStart(u8, line, " "), "//")) continue;
        var rest = line;
        while (std.mem.indexOf(u8, rest, "@import(\"")) |start| {
            rest = rest[start + "@import(\"".len ..];
            const name = rest[0 .. std.mem.indexOfScalar(u8, rest, '"') orelse break];
            if (!std.mem.endsWith(u8, name, ".zig") or std.mem.endsWith(u8, name, "_tests.zig")) continue;
            const target = try std.fs.path.resolvePosix(arena, &.{ std.fs.path.dirnamePosix(path) orelse "", name });
            if (inside) {
                if (!covers(may, target)) return target;
            } else if (std.mem.startsWith(u8, target, "spine/") and !std.mem.eql(u8, target, "spine/query.zig") and
                !std.mem.eql(u8, path, "spine.zig")) return target;
        }
    }
    return null;
}

fn covers(list: []const []const u8, path: []const u8) bool {
    for (list) |one| {
        if (std.mem.eql(u8, one, path)) return true;
        if (std.mem.endsWith(u8, one, "/") and std.mem.startsWith(u8, path, one)) return true;
    }
    return false;
}

test "imports go one way" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    const arena = state.allocator();
    const t = std.testing;
    try t.expectEqual(null, try broken(arena, "spine/work/sort.zig", "const c = @import(\"../contract.zig\");\nconst std = @import(\"std\");"));
    try t.expectEqualStrings("core/schema.zig", (try broken(arena, "spine/work/sort.zig", "const s = @import(\"../../core/schema.zig\");")).?);
    try t.expectEqual(null, try broken(arena, "spine/work/sort.zig", "// @import(\"../../core/schema.zig\")"));
    try t.expectEqualStrings("spine/drive.zig", (try broken(arena, "spine/choose.zig", "const a = @import(\"contract.zig\").b(@import(\"drive.zig\"));")).?);
    // A new file says here what it needs before it may import anything.
    try t.expectEqualStrings("spine/contract.zig", (try broken(arena, "spine/new.zig", "const c = @import(\"contract.zig\");")).?);
    // From outside there is one door.
    try t.expectEqual(null, try broken(arena, "zpq.zig", "pub const q = @import(\"spine/query.zig\");"));
    try t.expectEqualStrings("spine/choose.zig", (try broken(arena, "core/scan/plan.zig", "const c = @import(\"../../spine/choose.zig\");")).?);
    try t.expectEqual(null, try broken(arena, "cli/main.zig", "const s = @import(\"spine.zig\");"));
}
