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
/// Which rows a condition lets through: a reader asks it of its filter, and the rows step of any other.
const passing = "spine/passing.zig";
/// What is remembered of each entry of a dictionary: by a reader for its filter, and by steps for expressions.
const per_entry = "spine/per_entry.zig";
const rules = [_]Rule{
    .{ &.{contract}, &.{"core/types.zig"} },
    .{ &.{ "spine/stage.zig", passing, per_entry }, &.{contract} },
    .{ &.{"spine/stored.zig"}, &.{ contract, "core/scratch.zig" } },
    .{ &.{shapes}, &.{ contract, "spine/work/rows.zig" } },
    // CLI flag fragment parsing still uses `core/expr/parser.zig` prefix parsers directly.
    .{
        &.{"spine/meaning/flags.zig"},
        &.{
            contract,
            shapes,
            "spine/meaning/",
            "core/types.zig",
            "core/limits.zig",
            "core/resolver.zig",
            "core/rules.zig",
            "core/cmp.zig",
            "core/expr/ast.zig",
            "core/expr/parser.zig",
            "core/expr/syntax.zig",
            "core/filter/ast.zig",
            "core/filter/parser.zig",
            "core/diag.zig",
        },
    },
    // Expressions bind directly into `BoundExpr` / `BoundFilter` and evaluate natively on tiles (never `core/expr/eval`,
    // `core/filter/eval`, `core/filter/selection`, or `core/expr/parser`).
    .{
        &.{"spine/meaning/"},
        &.{
            contract,
            shapes,
            "spine/meaning/",
            "core/types.zig",
            "core/limits.zig",
            "core/resolver.zig",
            "core/rules.zig",
            "core/cmp.zig",
            "core/expr/ast.zig",
            "core/expr/calendar.zig",
            "core/expr/join_order.zig",
            "core/expr/parse_admit.zig",
            "core/expr/regex.zig",
            "core/expr/sql_lower.zig",
            "core/expr/sql_names.zig",
            "core/expr/syntax.zig",
            "core/expr/text_cast.zig",
            "core/expr/text_format.zig",
            "core/expr/text_ops.zig",
            "core/filter/ast.zig",
            "core/filter/constants.zig",
            "core/filter/in_set.zig",
            "core/filter/parser.zig",
            "core/diag.zig",
        },
    },
    .{
        &.{"spine/choose.zig"},
        &.{ contract, "spine/meaning/programs.zig", "spine/meaning/enough.zig", "spine/plan_check.zig", "spine/trust.zig" },
    },
    .{ &.{"spine/trust.zig"}, &.{ contract, "spine/meaning/programs.zig" } },
    .{ &.{ "spine/explain.zig", "spine/plan_check.zig" }, &.{ contract, "spine/meaning/programs.zig" } },
    // Globs and the types of a CSV file are still worked out inside the older path: hence the last two.
    .{
        &.{ "spine/read.zig", "spine/read/" },
        &.{ contract, passing, per_entry, "spine/read/", "core/", "io/", "local_fs.zig", "frontend.zig", "engine/csv_write.zig", "profile.zig" },
    },
    // Steps see tiles. What a Parquet page or a file is, they can't even name.
    .{
        &.{ "spine/work.zig", "spine/work/" },
        &.{ contract, shapes, passing, per_entry, "spine/stage.zig", "spine/work/", "core/bytes.zig", "core/cmp.zig", "core/dec_sum.zig", "core/expr/aggregate/quantile.zig", "core/hw.zig", "core/huge_pages.zig", "core/scratch.zig" },
    },
    // The one place that writes to a file here. How row groups are laid out it takes from the Parquet writer.
    .{
        &.{"spine/output/file.zig"},
        &.{ "spine/output/parquet.zig", "core/writer/fastpath.zig", "core/remote_url.zig", "core/system.zig", "local_fs.zig" },
    },
    // The one place that writes Parquet to S3 or Azure; gated by `host.zig` so wasm32 never sees `io/`.
    .{
        &.{"spine/output/remote.zig"},
        &.{ "spine/output/parquet.zig", "spine/read/host.zig", "core/diag.zig", "core/remote_url.zig", "core/system.zig", "profile.zig", "io/" },
    },
    .{
        &.{"spine/output/"},
        &.{ contract, "spine/stage.zig", "spine/work/rows.zig", "spine/output/", "core/", "engine/json_string.zig", "profile.zig", "clock.zig" },
    },
    .{
        &.{"spine/drive.zig"},
        &.{ contract, shapes, "spine/stored.zig", "core/blocking.zig", "core/ledger.zig", "core/memory.zig", "core/spawn.zig", "profile.zig", "clock.zig" },
    },
    .{
        &.{"spine/update.zig"},
        &.{
            contract,            "spine/meaning/",      "spine/choose.zig",      "spine/read.zig",           "spine/read/snapshot.zig",
            "spine/work.zig",    "spine/drive.zig",     "spine/output/file.zig", "spine/output/parquet.zig", "core/ledger.zig",
            "core/resolver.zig", "core/schema.zig",     "core/thrift.zig",       "core/parquet/",            "core/consumer/",
            "core/writer/",      "core/remote_url.zig", "local_fs.zig",          "output_publication.zig",   "test_scratch.zig",
            "test_skip.zig",
        },
    },
    .{ &.{"spine/query.zig"}, &.{ "spine/", "core/diag.zig", "core/ledger.zig", "profile.zig", "clock.zig" } },
    .{ &.{"spine/partial.zig"}, &.{ "spine/", "core/diag.zig", "core/parquet/compression.zig", "core/remote_url.zig" } },
};

/// Legacy text-rewriting passes that `spine/` may never depend on directly or indirectly.
const forbidden_in_spine = [_][]const u8{
    "core/expr/sql_literals.zig",
    "core/expr/sql_cte.zig",
    "core/expr/sql_setops.zig",
    "core/expr/sql_parser.zig",
};

/// The first import in `text`, the file `path` under src/, that breaks a rule.
pub fn broken(arena: std.mem.Allocator, path: []const u8, text: []const u8) !?[]const u8 {
    // Tests may put any two parts together.
    if (std.mem.endsWith(u8, path, "_tests.zig")) return null;
    const inside = std.mem.startsWith(u8, path, "spine/");
    const check_lower = std.mem.eql(u8, path, "core/expr/sql_lower.zig");
    const may: []const []const u8 = for (rules) |rule| {
        if (covers(rule[0], path)) break rule[1];
    } else &.{};
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, std.mem.trimStart(u8, line, " "), "//")) continue;
        if (check_lower and (std.mem.indexOf(u8, line, "rewrite(") != null or std.mem.indexOf(u8, line, "frameIntervals(") != null)) {
            return "core/expr/sql_literals.zig#text-pass";
        }
        var rest = line;
        while (std.mem.indexOf(u8, rest, "@import(\"")) |start| {
            rest = rest[start + "@import(\"".len ..];
            const name = rest[0 .. std.mem.indexOfScalar(u8, rest, '"') orelse break];
            if (!std.mem.endsWith(u8, name, ".zig") or std.mem.endsWith(u8, name, "_tests.zig")) continue;
            const target = try std.fs.path.resolvePosix(arena, &.{ std.fs.path.dirnamePosix(path) orelse "", name });
            if (inside) {
                if (covers(&forbidden_in_spine, target)) return target;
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

const debug_print_guarded = [_][]const u8{
    "cli/",
    "frontend.zig",
    "engine/",
    "io/",
    "spine/",
    "service/",
    "lambda/",
};

fn isTestOnlyFile(path: []const u8) bool {
    const base = std.fs.path.basenamePosix(path);
    return std.mem.endsWith(u8, base, "_tests.zig") or
        std.mem.startsWith(u8, base, "tests_") or
        std.mem.eql(u8, path, "spine/shapes.zig");
}

fn isIdentChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

/// The 1-based line number of the first `std.debug.print` outside `test` blocks in a guarded file under `src/`,
/// or null if none. Diagnostics and traces must go through the single redacting outlet in `src/core/remote_url.zig`.
pub fn forbiddenDebugPrint(path: []const u8, text: []const u8) ?usize {
    if (!covers(&debug_print_guarded, path) or isTestOnlyFile(path)) return null;
    var i: usize = 0;
    var line: usize = 1;
    var depth: usize = 0;
    var in_test = false;
    var pending_test = false;

    while (i < text.len) {
        const c = text[i];
        if (c == '\n') {
            line += 1;
            i += 1;
            continue;
        }
        // Line comment `//...`
        if (c == '/' and i + 1 < text.len and text[i + 1] == '/') {
            i += 2;
            while (i < text.len and text[i] != '\n') : (i += 1) {}
            continue;
        }
        // Multiline string literal `\\...`
        if (c == '\\' and i + 1 < text.len and text[i + 1] == '\\') {
            i += 2;
            while (i < text.len and text[i] != '\n') : (i += 1) {}
            continue;
        }
        // Quoted string or char literal
        if (c == '"' or c == '\'') {
            const q = c;
            i += 1;
            while (i < text.len) {
                if (text[i] == '\\' and i + 1 < text.len) {
                    if (text[i + 1] == '\n') line += 1;
                    i += 2;
                    continue;
                }
                if (text[i] == '\n') line += 1;
                const ch = text[i];
                i += 1;
                if (ch == q) break;
            }
            continue;
        }
        if (c == '{') {
            if (depth == 0 and pending_test) {
                in_test = true;
                pending_test = false;
            }
            depth += 1;
            i += 1;
            continue;
        }
        if (c == '}') {
            depth -|= 1;
            if (depth == 0) in_test = false;
            i += 1;
            continue;
        }
        if (c == ';') {
            if (depth == 0) pending_test = false;
            i += 1;
            continue;
        }
        if (isIdentChar(c)) {
            const start = i;
            while (i < text.len and isIdentChar(text[i])) : (i += 1) {}
            const word = text[start..i];
            if (depth == 0 and std.mem.eql(u8, word, "test")) {
                pending_test = true;
                continue;
            }
            if (!in_test and std.mem.eql(u8, word, "std")) {
                if (matchDotChain(text, i, &.{ "debug", "print" })) return line;
            }
            continue;
        }
        i += 1;
    }
    return null;
}

fn matchDotChain(text: []const u8, from: usize, parts: []const []const u8) bool {
    var i = from;
    for (parts) |want| {
        while (i < text.len and std.ascii.isWhitespace(text[i])) : (i += 1) {}
        if (i >= text.len or text[i] != '.') return false;
        i += 1;
        while (i < text.len and std.ascii.isWhitespace(text[i])) : (i += 1) {}
        if (i + want.len > text.len or !std.mem.eql(u8, text[i..][0..want.len], want)) return false;
        i += want.len;
        if (i < text.len and isIdentChar(text[i])) return false;
    }
    return true;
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
    // Legacy text-rewriting passes are barred from every spine file and from sql_lower.zig.
    try t.expectEqualStrings("core/expr/sql_literals.zig", (try broken(arena, "spine/meaning/admit.zig", "const l = @import(\"../../core/expr/sql_literals.zig\");")).?);
    try t.expectEqualStrings("core/expr/sql_cte.zig", (try broken(arena, "spine/meaning/bind.zig", "const c = @import(\"../../core/expr/sql_cte.zig\");")).?);
    try t.expectEqualStrings("core/expr/sql_setops.zig", (try broken(arena, "spine/read/describe.zig", "const s = @import(\"../../core/expr/sql_setops.zig\");")).?);
    try t.expectEqualStrings("core/expr/sql_parser.zig", (try broken(arena, "spine/output/json.zig", "const p = @import(\"../../core/expr/sql_parser.zig\");")).?);
    try t.expectEqualStrings("core/expr/sql_literals.zig#text-pass", (try broken(arena, "core/expr/sql_lower.zig", "const x = try lits.rewrite(a, sql, &r);")).?);
    try t.expectEqualStrings("core/expr/sql_literals.zig#text-pass", (try broken(arena, "core/expr/sql_lower.zig", "const x = try lits.frameIntervals(a, sql, &r);")).?);
    try t.expectEqual(null, try broken(arena, "core/expr/sql_lower.zig", "// lits.rewrite(a, sql, &r)"));
}

test "std.debug.print is forbidden outside tests in guarded directories" {
    const t = std.testing;
    try t.expectEqual(@as(?usize, 2), forbiddenDebugPrint("cli/main.zig", "pub fn f() void {\n    std.debug.print(\"hi\", .{});\n}\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("frontend.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("engine/windows.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("io/s3.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("spine/drive.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("service/handler.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("lambda/main.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    // Allowed inside `test` blocks, comments, string literals, `*_tests.zig`, `tests_*.zig`, and the outlet in `core/`.
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("cli/main.zig", "test \"ok\" {\n    std.debug.print(\"hi\", .{});\n}\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("cli/main.zig", "fn f() void {\n    // std.debug.print(\"hi\", .{});\n    _ = \"std.debug.print\";\n}\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("engine/tests_azure.zig", "fn helper() void { std.debug.print(\"hi\", .{}); }\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("spine/read/azure_tests.zig", "fn helper() void { std.debug.print(\"hi\", .{}); }\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("core/remote_url.zig", "fn f() void { std.debug.print(\"hi\", .{}); }\n"));
    // Code AFTER a test block is still checked!
    try t.expectEqual(@as(?usize, 4), forbiddenDebugPrint("engine/x.zig", "test \"ok\" {\n    std.debug.print(\"ok\", .{});\n}\nfn bad() void { std.debug.print(\"no\", .{}); }\n"));
}
