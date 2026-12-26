//! Import layer rules across all of src/, checked on every build.
//!
//! Layers go one way (down only):
//! - programs (`cli/`, `lambda/`, `libzpq/`, `wasm.zig`, `wasm_spine.zig`)
//! - session & fan-out (`service/`, `coordinator.zig`, `fanout.zig`)
//! - engine (`spine/`, single entry door `spine/query.zig` / `spine.zig`)
//! - places (`io/`) and formats (`core/csv/`, `core/parquet/`, `core/writer/`)
//! - base (`core/`, `clock.zig`, `local_fs.zig`, `profile.zig`, `cpu_level.zig`, `output_publication.zig`, `fanout_split.zig`)
//!
//! Inside `spine/`, a query still goes one way: meaning, plan, then reading, work, and output under one driver.
//! Parts meet in `spine/contract.zig` and nowhere else. Exceptions are exact `(from, to)` pairs with a reason, and
//! any exception that no file triggers anymore fails the build so the list can only shrink.

const std = @import("std");

/// Files or folders under src/: who may import what.
const Rule = struct { []const []const u8, []const []const u8 };

pub const Exception = struct {
    from: []const u8,
    to: []const u8,
    reason: []const u8,
};

const contract = "spine/contract.zig";
/// Tiles for tests, and the check of them that only Debug makes.
const shapes = "spine/shapes.zig";
/// Which rows a condition lets through: a reader asks it of its filter, and the rows step of any other.
const passing = "spine/passing.zig";
/// What is remembered of each entry of a dictionary: by a reader for its filter, and by steps for expressions.
const per_entry = "spine/per_entry.zig";

const root_base_files = [_][]const u8{
    "clock.zig",
    "local_fs.zig",
    "profile.zig",
    "cpu_level.zig",
    "output_publication.zig",
    "wasm_heap.zig",
    "wasm_lock.zig",
    "fanout_split.zig",
};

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
    .{
        &.{ "spine/read.zig", "spine/read/" },
        &.{ contract, passing, per_entry, "spine/read/", "core/", "io/", "local_fs.zig", "profile.zig", "clock.zig" },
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
        &.{ contract, "spine/stage.zig", "spine/work/rows.zig", "spine/output/", "core/", "profile.zig", "clock.zig" },
    },
    .{
        &.{"spine/drive.zig"},
        &.{ contract, shapes, "spine/stored.zig", "core/blocking.zig", "core/ledger.zig", "core/memory.zig", "core/spawn.zig", "profile.zig", "clock.zig" },
    },
    .{ &.{"spine/query.zig"}, &.{ "spine/", "core/diag.zig", "core/ledger.zig", "profile.zig", "clock.zig" } },
    .{ &.{"spine/partial.zig"}, &.{ "spine/", "core/diag.zig", "core/parquet/compression.zig", "core/remote_url.zig" } },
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
};

/// Exact remaining cross-layer exceptions (file -> import). Unused entries fail the build.
pub const exceptions = [_]Exception{
    // Base / root files.
    .{ .from = "frontend.zig", .to = "zpq.zig", .reason = "expandGlob stays in frontend.zig until moved to spine/read/" },
    .{ .from = "spine/read/describe.zig", .to = "frontend.zig", .reason = "calls expandGlob until moved to spine/read/" },
    // core/ reaching out of base.
    .{ .from = "core/filter/membership.zig", .to = "io/coalescer.zig", .reason = "shares range coalescing with remote membership probing" },
    // Formats (core/parquet/, core/writer/) temporarily importing expression/filter layers.
    .{ .from = "core/writer/encoder.zig", .to = "core/expr/agg.zig", .reason = "Parquet encoder handles avg_state aggregate columns" },
};

pub const Seen = struct {
    hit: [exceptions.len]bool = @splat(false),
};

/// First exception that was never exercised while checking all files in `src/`.
pub fn unusedException(seen: *const Seen) ?Exception {
    for (exceptions, seen.hit) |ex, hit| {
        if (!hit) return ex;
    }
    return null;
}

/// Base top-level `core/*.zig` modules that formats may import directly.
const base_core_files = [_][]const u8{
    "core/bytes.zig",
    "core/cmp.zig",
    "core/diag.zig",
    "core/hw.zig",
    "core/json_string.zig",
    "core/limits.zig",
    "core/memory.zig",
    "core/remote_url.zig",
    "core/schema.zig",
    "core/system.zig",
    "core/thrift.zig",
    "core/types.zig",
};

const program_dirs = [_][]const u8{
    "cli/",
    "lambda/",
    "libzpq/",
};

fn isProgramFile(path: []const u8) bool {
    return covers(&program_dirs, path) or
        std.mem.eql(u8, path, "wasm.zig") or
        std.mem.eql(u8, path, "wasm_spine.zig");
}

fn isTestImportOrFile(path: []const u8) bool {
    const base = std.fs.path.basenamePosix(path);
    return std.mem.endsWith(u8, base, "_tests.zig") or
        std.mem.endsWith(u8, base, "_test.zig") or
        std.mem.startsWith(u8, base, "tests_") or
        std.mem.startsWith(u8, base, "test_");
}

fn isRootBaseFile(path: []const u8) bool {
    return covers(&root_base_files, path);
}

fn isBaseCoreFile(path: []const u8) bool {
    return covers(&base_core_files, path);
}

fn matchException(from: []const u8, to: []const u8, seen: ?*Seen) bool {
    for (exceptions, 0..) |ex, i| {
        if (std.mem.eql(u8, ex.from, from) and std.mem.eql(u8, ex.to, to)) {
            if (seen) |s| s.hit[i] = true;
            return true;
        }
    }
    return false;
}

fn checkModuleImport(path: []const u8, name: []const u8) bool {
    if (std.mem.eql(u8, name, "zpq") or std.mem.eql(u8, name, "service")) {
        // Only programs and `service/` may import the `"zpq"` / `"service"` named modules.
        if (std.mem.startsWith(u8, path, "core/") or
            std.mem.startsWith(u8, path, "io/") or
            std.mem.startsWith(u8, path, "spine/") or
            std.mem.eql(u8, path, "spine.zig") or
            std.mem.eql(u8, path, "coordinator.zig") or
            std.mem.eql(u8, path, "fanout.zig") or
            isRootBaseFile(path) or
            std.mem.eql(u8, path, "profile_summary.zig"))
        {
            return false;
        }
    }
    return true;
}

fn allowedByLayer(path: []const u8, target: []const u8) bool {
    // Test helpers are available everywhere.
    if (std.mem.eql(u8, target, "test_skip.zig") or std.mem.eql(u8, target, "test_scratch.zig")) return true;

    // `zpq.zig` is the root export hub; only it may re-export everything (never programs).
    if (std.mem.eql(u8, path, "zpq.zig")) {
        return !isProgramFile(target);
    }

    // Nobody below programs may import `zpq.zig`.
    if (std.mem.eql(u8, target, "zpq.zig")) return false;

    // Programs: own folder + `service/quoting.zig` (for wasm_spine.zig); never other program folders.
    if (isProgramFile(path)) {
        if (isProgramFile(target)) {
            if (std.mem.startsWith(u8, path, "cli/")) return std.mem.startsWith(u8, target, "cli/");
            if (std.mem.startsWith(u8, path, "lambda/")) return std.mem.startsWith(u8, target, "lambda/");
            if (std.mem.startsWith(u8, path, "libzpq/")) return std.mem.startsWith(u8, target, "libzpq/");
            if (std.mem.eql(u8, path, "wasm.zig")) return std.mem.eql(u8, target, "wasm_spine.zig");
            return false;
        }
        return !std.mem.startsWith(u8, target, "spine/") or std.mem.eql(u8, target, "spine/query.zig");
    }

    // Session and fan-out (`service/`, `coordinator.zig`, `fanout.zig`).
    if (std.mem.startsWith(u8, path, "service/") or
        std.mem.eql(u8, path, "coordinator.zig") or
        std.mem.eql(u8, path, "fanout.zig"))
    {
        if (isProgramFile(target)) return false;
        if (std.mem.startsWith(u8, target, "spine/") and !std.mem.eql(u8, target, "spine/query.zig")) return false;
        return std.mem.startsWith(u8, target, "core/") or
            std.mem.startsWith(u8, target, "io/") or
            std.mem.startsWith(u8, target, "service/") or
            std.mem.eql(u8, target, "spine/query.zig") or
            std.mem.eql(u8, target, "coordinator.zig") or
            std.mem.eql(u8, target, "fanout.zig") or
            isRootBaseFile(target);
    }

    // `spine.zig` exports engine modules only.
    if (std.mem.eql(u8, path, "spine.zig")) {
        return std.mem.startsWith(u8, target, "spine/");
    }

    // `spine/` has its own internal DAG and may never see programs or session layers.
    if (std.mem.startsWith(u8, path, "spine/")) {
        const may: []const []const u8 = for (rules) |rule| {
            if (covers(rule[0], path)) break rule[1];
        } else &.{};
        return covers(may, target);
    }

    // Places (`io/`): only `io/`, `core/`, and base root files (`local_fs`, `clock`, `profile`).
    if (std.mem.startsWith(u8, path, "io/")) {
        return std.mem.startsWith(u8, target, "io/") or
            std.mem.startsWith(u8, target, "core/") or
            std.mem.eql(u8, target, "local_fs.zig") or
            std.mem.eql(u8, target, "clock.zig") or
            std.mem.eql(u8, target, "profile.zig");
    }

    // Formats (`core/csv/`, `core/parquet/`, `core/writer/`): pure bytes <-> columns.
    if (std.mem.startsWith(u8, path, "core/csv/")) {
        return std.mem.startsWith(u8, target, "core/csv/") or
            isBaseCoreFile(target) or
            std.mem.eql(u8, target, "clock.zig") or
            std.mem.eql(u8, target, "profile.zig");
    }
    if (std.mem.startsWith(u8, path, "core/parquet/")) {
        return std.mem.startsWith(u8, target, "core/parquet/") or
            isBaseCoreFile(target) or
            std.mem.eql(u8, target, "clock.zig") or
            std.mem.eql(u8, target, "profile.zig");
    }
    if (std.mem.startsWith(u8, path, "core/writer/")) {
        return std.mem.startsWith(u8, target, "core/writer/") or
            std.mem.startsWith(u8, target, "core/parquet/") or
            isBaseCoreFile(target) or
            std.mem.eql(u8, target, "clock.zig") or
            std.mem.eql(u8, target, "profile.zig");
    }

    // Rest of `core/`: only `core/`, `clock.zig`, `profile.zig`.
    if (std.mem.startsWith(u8, path, "core/")) {
        return std.mem.startsWith(u8, target, "core/") or
            std.mem.eql(u8, target, "clock.zig") or
            std.mem.eql(u8, target, "profile.zig");
    }

    // Root base files: only `core/` and each other.
    if (isRootBaseFile(path) or std.mem.eql(u8, path, "profile_summary.zig") or std.mem.eql(u8, path, "frontend.zig")) {
        return std.mem.startsWith(u8, target, "core/") or isRootBaseFile(target);
    }

    return false;
}

/// The first import in `text`, the file `path` under src/, that breaks a rule, recording exercised exceptions in `seen`.
/// `test` blocks are skipped so unit tests may wire layers together without requiring production exceptions.
pub fn brokenTracked(arena: std.mem.Allocator, path: []const u8, text: []const u8, seen: ?*Seen) !?[]const u8 {
    // Test files may put any two parts together.
    if (isTestImportOrFile(path)) return null;
    var i: usize = 0;
    var depth: usize = 0;
    var pending_test = false;
    var test_depth: ?usize = null;

    while (i < text.len) {
        const c = text[i];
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
                    i += 2;
                    continue;
                }
                const ch = text[i];
                i += 1;
                if (ch == q) break;
            }
            continue;
        }
        if (c == '{') {
            if (test_depth == null and pending_test) {
                test_depth = depth;
                pending_test = false;
            }
            depth += 1;
            i += 1;
            continue;
        }
        if (c == '}') {
            depth -|= 1;
            if (test_depth) |td| {
                if (depth == td) test_depth = null;
            }
            i += 1;
            continue;
        }
        if (c == ';') {
            pending_test = false;
            i += 1;
            continue;
        }
        if (test_depth == null and c == '@' and std.mem.startsWith(u8, text[i..], "@import(\"")) {
            i += "@import(\"".len;
            const end = std.mem.indexOfScalarPos(u8, text, i, '"') orelse break;
            const name = text[i..end];
            i = end + 1;
            if (!std.mem.endsWith(u8, name, ".zig")) {
                if (!checkModuleImport(path, name)) return name;
                continue;
            }
            if (isTestImportOrFile(name)) continue;
            const target = try std.fs.path.resolvePosix(arena, &.{ std.fs.path.dirnamePosix(path) orelse "", name });
            if (isTestImportOrFile(target)) continue;
            if (matchException(path, target, seen)) continue;
            if (!allowedByLayer(path, target)) return target;
            continue;
        }
        if (isIdentChar(c)) {
            const start = i;
            while (i < text.len and isIdentChar(text[i])) : (i += 1) {}
            const word = text[start..i];
            if (test_depth == null) {
                if (std.mem.eql(u8, word, "test") and (start == 0 or text[start - 1] != '.')) {
                    pending_test = true;
                    continue;
                }
            }
            continue;
        }
        i += 1;
    }
    return null;
}

/// The first import in `text`, the file `path` under src/, that breaks a rule.
pub fn broken(arena: std.mem.Allocator, path: []const u8, text: []const u8) !?[]const u8 {
    return brokenTracked(arena, path, text, null);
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
    "spine/",
    "io/",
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

test "imports go one way across every layer" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    const arena = state.allocator();
    const t = std.testing;

    // Engine internal DAG and single entry door.
    try t.expectEqual(null, try broken(arena, "spine/work/sort.zig", "const c = @import(\"../contract.zig\");\nconst std = @import(\"std\");"));
    try t.expectEqualStrings("core/schema.zig", (try broken(arena, "spine/work/sort.zig", "const s = @import(\"../../core/schema.zig\");")).?);
    try t.expectEqual(null, try broken(arena, "spine/work/sort.zig", "// @import(\"../../core/schema.zig\")"));
    try t.expectEqualStrings("spine/drive.zig", (try broken(arena, "spine/choose.zig", "const a = @import(\"contract.zig\").b(@import(\"drive.zig\"));")).?);
    try t.expectEqualStrings("spine/contract.zig", (try broken(arena, "spine/" ++ "new.zig", "const c = @import(\"contract.zig\");")).?);
    try t.expectEqual(null, try broken(arena, "zpq.zig", "pub const q = @import(\"spine/query.zig\");"));
    try t.expectEqualStrings("spine/choose.zig", (try broken(arena, "core/types.zig", "const c = @import(\"../spine/choose.zig\");")).?);
    try t.expectEqual(null, try broken(arena, "cli/main.zig", "const s = @import(\"spine.zig\");"));

    // One forbidden import per layer.
    try t.expectEqualStrings("io/s3.zig", (try broken(arena, "clock.zig", "const s = @import(\"io/s3.zig\");")).?);
    try t.expectEqualStrings("io/s3.zig", (try broken(arena, "core/types.zig", "const s = @import(\"../io/s3.zig\");")).?);
    try t.expectEqualStrings("core/expr/ast.zig", (try broken(arena, "core/csv/plan.zig", "const a = @import(\"../expr/ast.zig\");")).?);
    try t.expectEqualStrings("core/expr/ast.zig", (try broken(arena, "core/parquet/page.zig", "const a = @import(\"../expr/ast.zig\");")).?);
    try t.expectEqualStrings("core/filter/ast.zig", (try broken(arena, "core/writer/fastpath.zig", "const a = @import(\"../filter/ast.zig\");")).?);
    try t.expectEqualStrings("spine/query.zig", (try broken(arena, "io/s3.zig", "const q = @import(\"../spine/query.zig\");")).?);
    try t.expectEqualStrings("zpq", (try broken(arena, "spine/work/sort.zig", "const z = @import(\"zpq\");")).?);
    try t.expectEqualStrings("service", (try broken(arena, "spine/work/sort.zig", "const s = @import(\"service\");")).?);
    try t.expectEqualStrings("zpq.zig", (try broken(arena, "coordinator.zig", "const z = @import(\"zpq.zig\");")).?);
    try t.expectEqualStrings("cli/main.zig", (try broken(arena, "service/handler.zig", "const c = @import(\"../cli/main.zig\");")).?);
    try t.expectEqualStrings("lambda/main.zig", (try broken(arena, "cli/main.zig", "const l = @import(\"../lambda/main.zig\");")).?);
    try t.expectEqualStrings("core/types.zig", (try broken(arena, "stray.zig", "@import(\"core/types.zig\")")).?);
    // Test helpers and program -> service/quoting.zig are allowed.
    try t.expectEqual(null, try broken(arena, "io/s3.zig", "const s = @import(\"../test_skip.zig\");"));
    try t.expectEqual(null, try broken(arena, "wasm_spine.zig", "const q = @import(\"service/quoting.zig\");"));
    // Imports inside `test` blocks are skipped; code after a `test` block is still checked.
    try t.expectEqual(null, try broken(arena, "core/writer/fastpath.zig", "test \"ok\" {\n    const a = @import(\"../filter/ast.zig\");\n    _ = a;\n}\n"));
    try t.expectEqualStrings("core/filter/ast.zig", (try broken(arena, "core/writer/fastpath.zig", "test \"ok\" {\n    const a = @import(\"../filter/ast.zig\");\n    _ = a;\n}\nconst b = @import(\"../filter/ast.zig\");\n")).?);
}

test "unused exception is detected" {
    var seen: Seen = .{};
    try std.testing.expect(unusedException(&seen) != null);
    for (&seen.hit) |*h| h.* = true;
    try std.testing.expectEqual(@as(?Exception, null), unusedException(&seen));
}

test "std.debug.print is forbidden outside tests in guarded directories" {
    const t = std.testing;
    try t.expectEqual(@as(?usize, 2), forbiddenDebugPrint("cli/main.zig", "pub fn f() void {\n    std.debug.print(\"hi\", .{});\n}\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("frontend.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("spine/choose.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("io/s3.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("spine/drive.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("service/handler.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    try t.expectEqual(@as(?usize, 1), forbiddenDebugPrint("lambda/main.zig", "fn f() void { std.debug.print(\"x\", .{}); }\n"));
    // Allowed inside `test` blocks, comments, string literals, `*_tests.zig`, `tests_*.zig`, and the outlet in `core/`.
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("cli/main.zig", "test \"ok\" {\n    std.debug.print(\"hi\", .{});\n}\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("cli/main.zig", "fn f() void {\n    // std.debug.print(\"hi\", .{});\n    _ = \"std.debug.print\";\n}\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("spine/" ++ "tests_fake.zig", "fn helper() void { std.debug.print(\"hi\", .{}); }\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("spine/read/azure_tests.zig", "fn helper() void { std.debug.print(\"hi\", .{}); }\n"));
    try t.expectEqual(@as(?usize, null), forbiddenDebugPrint("core/remote_url.zig", "fn f() void { std.debug.print(\"hi\", .{}); }\n"));
    // Code AFTER a test block is still checked!
    try t.expectEqual(@as(?usize, 4), forbiddenDebugPrint("spine/" ++ "x.zig", "test \"ok\" {\n    std.debug.print(\"ok\", .{});\n}\nfn bad() void { std.debug.print(\"no\", .{}); }\n"));
}
