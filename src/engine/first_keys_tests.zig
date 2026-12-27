//! Groups with a LIMIT, in the order of their key or in none: a first read finds which keys can be among them, and the
//! groups of all others are never made. Nobody may notice, neither by the answer nor by an error.
const std = @import("std");
const c = @import("contract.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const Settings = @import("choose.zig").Settings;
const claim = @import("read/best_tests.zig").claim;
const t = std.testing;

const fields: c.Schema = &.{
    .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "d", .meaning = c.Meaning.float64, .nullable = true },
    .{ .name = "s", .meaning = .text, .nullable = true },
    .{ .name = "v", .meaning = .{ .int = .{} } },
};
const groups = 6;
const rows = 2000;

/// The keys of each row group overlap with those of the next, and the row groups aren't in order. One key in fifty is
/// NULL, and among the doubles are some that need care.
fn writeFile(a: std.mem.Allocator, dir: std.Io.Dir) !void {
    var prng: std.Random.DefaultPrng = .init(6);
    const r = prng.random();
    const out = try parquet.ParquetSink.init(a, fields, null);
    defer out.deinit();
    out.options.cuts.rows = rows;
    const sink = out.sink();
    for (0..groups) |group| {
        const from: i64 = @intCast(group * 5 % groups * 200);
        const ks = try a.alloc(i64, rows);
        const ds = try a.alloc(f64, rows);
        const texts = try a.alloc(c.Text, rows);
        const vs = try a.alloc(i64, rows);
        const valid = try a.alloc([(rows + 63) / 64]u64, 3);
        @memset(std.mem.asBytes(valid[0..3]), 0);
        for (ks, ds, texts, vs, 0..) |*k, *d, *text, *v, i| {
            k.* = from + r.intRangeLessThan(i64, 0, 500);
            d.* = switch (r.uintLessThan(u8, 40)) {
                0 => std.math.nan(f64),
                1 => -0.0,
                2 => 0.0,
                3 => -std.math.inf(f64),
                else => @as(f64, @floatFromInt(from + r.intRangeLessThan(i64, 0, 500))) / 4 - 50,
            };
            text.* = try std.fmt.allocPrint(a, "{d:0>5} with some more behind it", .{from + r.intRangeLessThan(i64, 0, 500)});
            v.* = r.intRangeLessThan(i64, 0, 1000);
            for (valid) |*words| if (r.uintLessThan(u8, 50) != 0) {
                words[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            };
        }
        try sink.write(sink.ctx, .{ .tile = .{ .len = rows, .columns = &.{
            .{ .valid = &valid[0], .data = .{ .int = ks } },
            .{ .valid = &valid[1], .data = .{ .double = ds } },
            .{ .valid = &valid[2], .data = .{ .bytes = texts } },
            .{ .data = .{ .int = vs } },
        } } });
    }
    try sink.commit(sink.ctx);
    try dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = out.committed });
}

/// What the query says, or its error, and whether it looks for the first keys first. With `claims` the footer says that
/// of `k`, whatever the file holds.
const Ran = struct { said: []const u8, failed: bool, first: bool };

fn run(a: std.mem.Allocator, sql: []const u8, settings: Settings, claims: ?[]const [2]i64) !Ran {
    return into(.resumable, a, sql, settings, claims);
}

fn into(mode: c.Sink.Mode, a: std.mem.Allocator, sql: []const u8, settings: Settings, claims: ?[]const [2]i64) !Ran {
    var q: query.Query = undefined;
    q.init(t.allocator, sql, settings, null, null) catch |err|
        return .{ .said = @errorName(err), .failed = true, .first = false };
    defer q.deinit();
    if (claims) |all| for (q.plan.bound.sources) |source| try claim(null, a, source, 0, all);
    const first = for (q.plan.attempts[0].steps) |step| {
        if (step.op == .group and step.op.group.loop == .first) break true;
    } else false;
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    var sink = lines.sink();
    sink.mode = mode;
    _ = q.run(t.allocator, sink) catch |err| return .{ .said = @errorName(err), .failed = true, .first = first };
    return .{ .said = out.written(), .failed = false, .first = first };
}

const File = struct {
    arena: std.heap.ArenaAllocator,
    tmp: @TypeOf(@import("../test_scratch.zig").tmpDir(.{})),
    path: []const u8,

    fn init(f: *File) !void {
        f.arena = .init(t.allocator);
        errdefer f.arena.deinit();
        f.tmp = @import("../test_scratch.zig").tmpDir(.{});
        errdefer f.tmp.cleanup();
        try writeFile(f.arena.allocator(), f.tmp.dir);
        f.path = try std.fs.path.join(f.arena.allocator(), &.{ f.tmp.path, "x.parquet" });
    }
    fn deinit(f: *File) void {
        f.tmp.cleanup();
        f.arena.deinit();
    }
    fn of(f: *File, sql: []const u8) ![]const u8 {
        return std.mem.replaceOwned(u8, f.arena.allocator(), sql, "{s}", f.path);
    }
};

test "first groups: the same as when all groups are made" {
    var file: File = undefined;
    try file.init();
    defer file.deinit();
    for ([_][]const u8{
        "SELECT k, sum(v) AS s FROM '{s}' GROUP BY k ORDER BY k LIMIT 3",
        "SELECT k, sum(v) AS s FROM '{s}' GROUP BY k ORDER BY k NULLS FIRST LIMIT 3",
        "SELECT k, sum(v) AS s FROM '{s}' GROUP BY k ORDER BY k DESC NULLS LAST LIMIT 3 OFFSET 4",
        "SELECT k, sum(v) AS s FROM '{s}' GROUP BY k ORDER BY k DESC NULLS FIRST LIMIT 1",
        "SELECT d, count(*) AS n FROM '{s}' GROUP BY d ORDER BY d LIMIT 2500", // more than there are
        "SELECT k FROM '{s}' GROUP BY k ORDER BY k LIMIT 7",
        "SELECT DISTINCT k FROM '{s}' ORDER BY k LIMIT 7",
        "SELECT d, count(*) AS n FROM '{s}' GROUP BY d ORDER BY d LIMIT 5",
        "SELECT d, count(*) AS n FROM '{s}' GROUP BY d ORDER BY d DESC LIMIT 5",
        "SELECT s, count(*) AS n, min(v) AS m FROM '{s}' GROUP BY s ORDER BY s LIMIT 5",
        "SELECT s, count(DISTINCT v) AS n FROM '{s}' GROUP BY s ORDER BY s DESC NULLS LAST LIMIT 5",
        "SELECT k, s, count(*) AS n FROM '{s}' GROUP BY k, s ORDER BY k, s LIMIT 9",
        "SELECT s, k, max(d) AS m FROM '{s}' GROUP BY s, k ORDER BY k DESC NULLS LAST, s LIMIT 9",
        "SELECT k, sum(v) AS s FROM '{s}' WHERE v < 100 GROUP BY k ORDER BY k LIMIT 3",
        "SELECT k, sum(v) FILTER (WHERE v < 100) AS s FROM '{s}' GROUP BY k ORDER BY k LIMIT 3",
        "SELECT sum(v) AS s FROM '{s}' WHERE k > 700 GROUP BY k ORDER BY k LIMIT 3",
        "SELECT k FROM '{s}' WHERE v > 5000 GROUP BY k ORDER BY k LIMIT 3",
        // Those that appear first.
        "SELECT k, sum(v) AS s FROM '{s}' GROUP BY k LIMIT 3",
        "SELECT k, sum(v) AS s FROM '{s}' GROUP BY k LIMIT 30 OFFSET 70", // a NULL is among them
        "SELECT d, sum(v) AS s FROM '{s}' GROUP BY d LIMIT 900", // in more than one row group
        "SELECT d, sum(v) AS s FROM '{s}' GROUP BY d LIMIT 2500", // more than there are
        "SELECT d, count(*) AS n FROM '{s}' GROUP BY d LIMIT 60",
        "SELECT s, count(DISTINCT v) AS n FROM '{s}' GROUP BY s LIMIT 5",
        "SELECT s, k, max(d) AS m FROM '{s}' GROUP BY s, k LIMIT 9",
        "SELECT k, sum(v) AS s FROM '{s}' WHERE v < 100 GROUP BY k LIMIT 40",
        "SELECT k, sum(v) FILTER (WHERE v < 100) AS s FROM '{s}' GROUP BY k LIMIT 3",
        "SELECT k, sum(v) AS s FROM '{s}' WHERE v > 5000 GROUP BY k LIMIT 3",
        "SELECT s FROM (SELECT k, sum(v) AS s FROM '{s}' GROUP BY k LIMIT 5) ORDER BY s",
        // Groups that are nothing but keys.
        "SELECT k FROM '{s}' GROUP BY k LIMIT 7",
        "SELECT DISTINCT d FROM '{s}' LIMIT 60 OFFSET 5",
        "SELECT DISTINCT k FROM '{s}' LIMIT 900",
        "SELECT DISTINCT d FROM '{s}' LIMIT 2500",
        "SELECT DISTINCT s, d, k FROM '{s}' LIMIT 20",
        "SELECT DISTINCT k FROM '{s}' WHERE v < 100 LIMIT 40",
    }) |form| {
        errdefer std.debug.print("in {s}\n", .{form});
        const a = file.arena.allocator();
        const sql = try file.of(form);
        const want = try run(a, sql, .{ .workers = 1, .scan_all = true }, null);
        try t.expect(!want.failed and !want.first);
        for ([_]usize{ 1, 4 }) |workers| for ([_]?usize{ null, 32 << 20 }) |memory| {
            const got = try run(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true }, null);
            try t.expectEqualStrings(want.said, got.said);
            try t.expect(got.first);
        };
    }
}

test "first groups: if the first rows don't have enough of them, the others are looked at too" {
    var file: File = undefined;
    try file.init();
    defer file.deinit();
    const a = file.arena.allocator();
    // Longer than the first look: the second key comes after it, in the last of four row groups.
    const len = 50_000;
    const same = 3 * len + 100;
    try t.expect(same > c.GroupPlan.First.look);
    const out = try parquet.ParquetSink.init(a, &.{ .{ .name = "k", .meaning = .{ .int = .{} } }, .{
        .name = "v",
        .meaning = .{ .int = .{} },
    } }, null);
    defer out.deinit();
    out.options.cuts.rows = len;
    const sink = out.sink();
    const ks = try a.alloc(i64, len);
    const vs = try a.alloc(i64, len);
    for (0..4) |group| {
        for (ks, vs, group * len..) |*k, *v, i| {
            k.* = if (i < same) 7 else @intCast(i);
            v.* = if (i < same) 1 else @intCast(i % 5);
        }
        try sink.write(sink.ctx, .{ .tile = .{ .len = len, .columns = &.{
            .{ .data = .{ .int = ks } },
            .{ .data = .{ .int = vs } },
        } } });
    }
    try sink.commit(sink.ctx);
    try file.tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = out.committed });
    for ([_][]const u8{
        "SELECT DISTINCT k, v FROM '{s}' LIMIT 1",
        "SELECT DISTINCT k, v FROM '{s}' LIMIT 2",
        "SELECT DISTINCT k FROM '{s}' LIMIT 5 OFFSET 1",
        "SELECT k, count(*) AS n FROM '{s}' GROUP BY k LIMIT 1",
        "SELECT k, count(*) AS n FROM '{s}' GROUP BY k LIMIT 2",
        "SELECT v, k, count(*) AS n FROM '{s}' GROUP BY v, k LIMIT 3",
    }) |form| {
        errdefer std.debug.print("in {s}\n", .{form});
        const sql = try file.of(form);
        const want = try run(a, sql, .{ .workers = 1, .scan_all = true }, null);
        try t.expect(!want.failed and !want.first);
        for ([_]usize{ 1, 8 }) |workers| for ([_]?usize{ null, 40 << 20 }) |memory| {
            const got = try run(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true }, null);
            try t.expectEqualStrings(want.said, got.said);
            try t.expect(got.first);
        };
    }
}

test "first groups: what fails for a group that nobody asked for still fails" {
    var file: File = undefined;
    try file.init();
    defer file.deinit();
    // Some keys are 0, but none of those that come out.
    for ([_]struct { []const u8, bool }{
        .{ "SELECT k, 1 // k AS x FROM '{s}' GROUP BY k ORDER BY k DESC NULLS LAST LIMIT 1", true },
        .{ "SELECT k FROM '{s}' GROUP BY k ORDER BY k DESC NULLS LAST, 1 // k LIMIT 1", true },
        .{ "SELECT x FROM (SELECT k, 1 // k AS x FROM '{s}' GROUP BY k) ORDER BY k DESC NULLS LAST LIMIT 1", true },
        .{ "SELECT k, sum(1 // k) AS x FROM '{s}' GROUP BY k ORDER BY k DESC NULLS LAST LIMIT 1", true },
        .{ "SELECT k, sum(v) AS x FROM '{s}' WHERE 1 // k = 0 GROUP BY k ORDER BY k DESC NULLS LAST LIMIT 1", true },
        // A key after those that are wanted fails: in the WHERE, in the SELECT below, in a call or by itself.
        .{ "SELECT k, count(*) AS n FROM '{s}' WHERE 1 // (k - 1400) < 5 GROUP BY k LIMIT 1", true },
        .{ "SELECT DISTINCT k FROM '{s}' WHERE 1 // (k - 1400) < 5 LIMIT 1", true },
        .{ "SELECT k, sum(y) AS n FROM (SELECT k, 1 // (k - 1400) AS y FROM '{s}') GROUP BY k LIMIT 1", true },
        .{ "SELECT k, sum(1 // (k - 1400)) AS n FROM '{s}' GROUP BY k LIMIT 1", true },
        .{ "SELECT DISTINCT k, 1 // (k - 1400) AS y FROM '{s}' LIMIT 1", true },
        // This can't fail, but the plan only knows it of plain columns.
        .{ "SELECT v % 3 AS r, k, count(*) AS n FROM '{s}' GROUP BY v % 3, k ORDER BY k, r LIMIT 9", false },
        // Counts of texts are looked for in much the same way. One text comes only once.
        .{ "SELECT s, count(*) AS n, 1 // (count(*) - 1) AS x FROM '{s}' GROUP BY s ORDER BY n DESC LIMIT 1", true },
        .{ "SELECT s, count(*) AS n FROM '{s}' GROUP BY s ORDER BY n DESC LIMIT 1", false },
    }) |case| {
        const form, const fails = case;
        errdefer std.debug.print("in {s}\n", .{form});
        const a = file.arena.allocator();
        const sql = try file.of(form);
        const want = try run(a, sql, .{ .workers = 1, .scan_all = true }, null);
        try t.expectEqual(fails, want.failed);
        for ([_]usize{ 1, 4 }) |workers| {
            const got = try run(a, sql, .{ .workers = workers, .all_workers = true }, null);
            try t.expectEqualStrings(want.said, got.said);
        }
    }
}

test "first groups: with a wrong footer the answer is the same at every memory limit" {
    var file: File = undefined;
    try file.init();
    defer file.deinit();
    const a = file.arena.allocator();
    // The least keys are in the first row group, and its footer says that it holds only large ones.
    var claims: [groups][2]i64 = undefined;
    for (&claims, 0..) |*one, group| {
        const from: i64 = @intCast(group * 5 % groups * 200);
        one.* = if (group == 0) .{ 5000, 6000 } else .{ from, from + 499 };
    }
    for ([_]struct { []const u8, bool }{
        .{ "SELECT k, count(*) AS n FROM '{s}' GROUP BY k ORDER BY k LIMIT 2", true },
        // Here the last phase, whose rows go out, reads a file too.
        .{ "SELECT v FROM '{s}' WHERE k = (SELECT k FROM '{s}' GROUP BY k ORDER BY k LIMIT 1)", true },
        .{ "SELECT v FROM '{s}' WHERE k = (SELECT k FROM '{s}' ORDER BY k LIMIT 1)", true },
        // Which keys come first is up to the rows. The footer isn't asked, nor whether it has those that were found.
        .{ "SELECT k, count(*) AS n FROM '{s}' GROUP BY k LIMIT 2", false },
    }) |case| {
        const form, const misled = case;
        errdefer std.debug.print("in {s}\n", .{form});
        const sql = try file.of(form);
        const right = try run(a, sql, .{ .workers = 1, .scan_all = true }, &claims);
        const want = try run(a, sql, .{ .workers = 1 }, &claims);
        try t.expect(!right.failed and !want.failed);
        try t.expectEqual(misled, !std.mem.eql(u8, right.said, want.said)); // else this shows nothing
        var refused: usize = 0;
        var answered: usize = 0;
        // What can't be taken back begins with another attempt if there is a limit.
        for ([_]c.Sink.Mode{ .resumable, .irreversible }) |mode| for ([_]usize{ 1, 4 }) |workers| {
            const free = try into(mode, a, sql, .{ .workers = workers, .all_workers = true }, &claims);
            try t.expectEqualStrings(want.said, free.said);
            var limit: usize = 64 << 10;
            while (limit < 64 << 20) : (limit += limit / 3) {
                errdefer std.debug.print("{t}, {d} workers, {d} bytes\n", .{ mode, workers, limit });
                const got = try into(mode, a, sql, .{ .workers = workers, .memory = limit, .all_workers = true }, &claims);
                if (got.failed) {
                    try t.expectEqualStrings("ExceededMemoryBudget", got.said);
                    refused += 1;
                } else {
                    try t.expectEqualStrings(want.said, got.said);
                    answered += 1;
                }
            }
        };
        try t.expect(refused > 0 and answered > 20);
    }
}

test "largest groups: the same if the rows that are counted are kept for others too" {
    var file: File = undefined;
    try file.init();
    defer file.deinit();
    const a = file.arena.allocator();
    const top = "(SELECT s, count(*) AS n FROM x GROUP BY s ORDER BY n DESC LIMIT 5)";
    for ([_][]const u8{
        "WITH x AS (SELECT s, v FROM '{s}' WHERE v > 500) SELECT * FROM " ++ top ++ " q UNION ALL SELECT s, v FROM x",
        "WITH x AS (SELECT s, v FROM '{s}' WHERE v > 500) SELECT x.s, x.v, q.n FROM x JOIN " ++ top ++ " q ON x.s = q.s",
        "WITH x AS (SELECT s, v FROM '{s}' WHERE v > 500) SELECT * FROM (SELECT s, count(*) AS n FROM '{s}' GROUP BY s " ++
            "ORDER BY n DESC LIMIT 5) q UNION ALL SELECT s, v FROM x UNION ALL SELECT s, v FROM x",
    }) |form| {
        errdefer std.debug.print("in {s}\n", .{form});
        const sql = try file.of(form);
        const want = try run(a, sql, .{ .workers = 1, .scan_all = true }, null);
        try t.expect(!want.failed);
        var refused: usize = 0;
        for ([_]usize{ 1, 4 }) |workers| {
            const free = try run(a, sql, .{ .workers = workers, .all_workers = true }, null);
            try t.expectEqualStrings(want.said, free.said);
            var limit: usize = 64 << 10;
            while (limit < 64 << 20) : (limit += limit / 3) {
                errdefer std.debug.print("{d} workers, {d} bytes\n", .{ workers, limit });
                const got = try run(a, sql, .{ .workers = workers, .memory = limit, .all_workers = true }, null);
                try t.expectEqualStrings(if (got.failed) "ExceededMemoryBudget" else want.said, got.said);
                refused += @intFromBool(got.failed);
            }
        }
        try t.expect(refused > 0);
    }
}
