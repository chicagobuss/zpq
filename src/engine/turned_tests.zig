//! A join can hold its left rows and let the right ones come by, if there are far more of those. The answer is the one
//! that `--scan-all` gives, which always holds the right side.

const std = @import("std");
const c = @import("contract.zig");
const claim = @import("read/best_tests.zig").claim;
const files = @import("join_order_tests.zig");
const metadata = @import("../core/parquet/metadata.zig");
const query = @import("query.zig");
const thrift = @import("../core/thrift.zig");
const t = std.testing;

const How = struct {
    workers: usize = 1,
    memory: ?usize = null,
    scan_all: bool = false,
    /// What the footer of `m` says of its keys.
    claims: ?[]const [2]i64 = null,
    /// Only this one of the ways to answer, as if all others had failed. They are counted from the one that turns joins.
    only: ?isize = null,
    times: usize = 1,
};

const Ran = struct { rows: []const u8, turned: usize, ways: usize, aside: usize };

/// The rows, how many joins are turned round, and how many attempts come before the usual way.
fn run(a: std.mem.Allocator, sql: []const u8, how: How) !Ran {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = how.workers, .all_workers = true, .memory = how.memory, .scan_all = how.scan_all }, null, null);
    defer q.deinit();
    if (how.claims) |claims| for (q.bound.sources) |source| if (std.fs.path.basename(source.paths[0])[0] == 'm') {
        try claim(null, q.arena.allocator(), source, 0, claims);
    };
    const ways = q.plan.attempts.len;
    var turned: usize = 0;
    for (q.plan.attempts, 0..) |one, n| for (one.steps) |step| if (step.op == .marks) {
        try t.expectEqual(q.plan.aside - 1, n);
        turned += 1;
    };
    if (how.only) |n| {
        const one = try q.arena.allocator().dupe(c.Attempt, q.plan.attempts[@intCast(@as(isize, @intCast(q.plan.aside)) - 1 + n)..][0..1]);
        one[0].edges = &.{};
        q.plan.attempts = one;
    }
    var rows: []const u8 = &.{};
    for (0..how.times) |i| {
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        if (i > 0) try t.expectEqualStrings(rows, out.written());
        rows = out.written();
    }
    return .{ .rows = rows, .turned = turned, .ways = ways, .aside = q.plan.aside };
}

/// `h` has 1100 rows, more than a tile, and `m` ten times as many, in 11 row groups. A key of 0 is NULL. Those of `h`
/// are there several times, and most of those of `m` aren't among them. The values of `h` are there once.
fn tables(a: std.mem.Allocator, held: usize) ![2]files.Table {
    const hk = try a.alloc(i64, held);
    const hv = try a.alloc(i64, held);
    for (hk, hv, 0..) |*key, *value, i| {
        key.* = @intCast(i * 31 % 600);
        value.* = @intCast(i * 7919 % 65537 + 1);
    }
    const mk = try a.alloc(i64, 11000);
    const mv = try a.alloc(i64, 11000);
    for (mk, mv, 0..) |*key, *value, i| {
        key.* = if (i % 41 == 0) 0 else if (i % 3 == 0) hv[i * 13 % 700] else @intCast(i * 17 % 5000 + 1);
        value.* = @intCast(i * 5 % 9);
    }
    return .{ .{ .name = "h", .k = hk, .v = hv }, .{ .name = "m", .k = mk, .v = mv } };
}

const Case = struct { sql: []const u8, turned: usize = 1, proven: bool = true, aside: ?usize = null };

fn check(a: std.mem.Allocator, all: []const files.Table, case: Case) !void {
    errdefer std.debug.print("{s}\n", .{case.sql});
    var dir: files.Files = try .init(all, case.sql);
    defer dir.deinit();
    const want = try run(a, dir.sql, .{ .scan_all = true });
    try t.expectEqual(0, want.turned);
    for ([_]usize{ 1, 3, 16 }) |workers| {
        for ([_]?usize{ null, 8 << 20 }) |memory| {
            // Once the attempts in front have failed they are gone, and the query can still be run.
            const got = try run(a, dir.sql, .{ .workers = workers, .memory = memory, .times = 2 });
            try t.expectEqualStrings(want.rows, got.rows);
            try t.expectEqual(case.turned, got.turned);
            if (case.aside) |aside| try t.expectEqual(aside, got.aside);
        }
        if (case.turned == 0) continue;
        const alone = run(a, dir.sql, .{ .workers = workers, .only = 0 });
        if (case.proven) try t.expectEqualStrings(want.rows, (try alone).rows) else try t.expectError(error.NotProven, alone);
    }
}

test "turned joins: whether a row has a partner, and how many, whichever side is held" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try tables(a, 1100);
    const with = "SELECT h.k, h.v FROM $h WHERE ";
    const other = "EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.k AND m.v <> h.v)";
    const more = "EXISTS (SELECT 1 FROM (SELECT * FROM $m) b WHERE b.k = h.k AND b.v < h.k AND b.v <> 2)";
    const pairs = " FROM $h LEFT JOIN $m ON m.k = h.v ";
    for ([_]Case{
        .{ .sql = with ++ other },
        .{ .sql = with ++ "NOT " ++ other },
        .{ .sql = with ++ other ++ " AND NOT " ++ more, .turned = 2 },
        .{ .sql = with ++ "h.v = h.k AND h.v <> h.k AND " ++ other }, // no row is held
        .{ .sql = "SELECT h.k, count(*) AS n FROM $h WHERE NOT " ++ other ++ " GROUP BY h.k ORDER BY h.k" },
        // The two keys differ, so what the first one leaves is held once more.
        .{ .sql = with ++ other ++ " AND EXISTS (SELECT 1 FROM (SELECT * FROM $m) b WHERE b.k = h.v AND b.v <> h.k)", .turned = 2 },
        // To ask for no more than a key takes a table of keys, which is small.
        .{ .sql = with ++ "EXISTS (SELECT 1 FROM $m WHERE m.k = h.k)", .turned = 0 },
        .{ .sql = "SELECT h.v, count(m.k) AS n" ++ pairs ++ "GROUP BY h.v" },
        .{ .sql = "SELECT h.v, count(m.k) AS n, count(*) AS r" ++ pairs ++ "AND m.v < h.k GROUP BY h.v" },
        .{ .sql = "SELECT n, count(*) AS r FROM (SELECT h.v, h.k, count(m.v) AS n" ++ pairs ++ "GROUP BY h.v, h.k) x GROUP BY n ORDER BY n" },
        .{ .sql = "SELECT h.v, sum(m.v) AS n" ++ pairs ++ "GROUP BY h.v", .turned = 0 },
        .{ .sql = "SELECT h.k, count(*) AS n" ++ pairs ++ "GROUP BY h.k", .turned = 0 },
        // One group has several held rows. Only the rows say so.
        .{ .sql = "SELECT h.k, count(m.v) AS n FROM $h LEFT JOIN $m ON m.k = h.k GROUP BY h.k", .proven = false },
        .{ .sql = "SELECT h.k, count(m.v) AS n FROM $h LEFT JOIN $m ON m.k = h.k WHERE h.v = 1 GROUP BY h.k" },
    }) |case| try check(a, &all, case);
}

test "turned joins: what is held can itself be joined, and its reads can ask for keys" {
    // TPC-H Q21 and Q13. Whatever else is planned for the joins below, these have to be turned round.
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const two = try tables(a, 1100);
    const few = [_]i64{ 1, 2, 3, 4, 5 };
    var keys: [2][300]i64 = undefined;
    for (&keys[0], &keys[1], 0..) |*key, *value, i| {
        key.* = @intCast(i + 1);
        value.* = @intCast(i % 5 + 1);
    }
    const odd = try a.alloc(i64, 1100);
    for (odd, 0..) |*one, i| one.* = @intCast(i % 2);
    const all = two ++ [_]files.Table{
        .{ .name = "o", .k = two[0].v, .v = odd },
        .{ .name = "s", .k = &keys[0], .v = &keys[1] },
        .{ .name = "n", .k = &few, .v = &few },
    };
    for ([_]Case{
        .{
            .sql = "SELECT s.k, count(*) AS r FROM $s, $h, $o, $n WHERE s.k = h.k AND o.k = h.v AND o.v = 1 AND h.v > 9 " ++
                "AND EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.k) " ++
                "AND NOT EXISTS (SELECT 1 FROM (SELECT * FROM $m) b WHERE b.k = h.k AND b.v <> h.k AND b.v > 6) " ++
                "AND s.v = n.k AND n.v = 2 GROUP BY s.k ORDER BY r DESC, s.k LIMIT 30",
            .turned = 2,
        },
        .{ .sql = "SELECT n, count(*) AS r FROM (SELECT h.v, count(m.k) AS n FROM $h LEFT JOIN $m ON m.k = h.v AND m.v <> 3 " ++
            "GROUP BY h.v) x GROUP BY n ORDER BY r DESC, n DESC" },
        // Groups that HAVING leaves out go early, but not in the attempts that turn joins (`plan_check`).
        .{ .sql = "SELECT h.v FROM $h WHERE h.k IN (SELECT k FROM $s GROUP BY k HAVING sum(v) > 2) " ++
            "AND EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.k)" },
    }) |case| try check(a, &all, case);
}

test "turned joins: a right side that is a join itself is held, since nobody knows how many rows it has" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try tables(a, 1100);
    const b = "(SELECT * FROM $m) b ";
    for ([_][]const u8{
        "SELECT h.k, h.v FROM $h WHERE EXISTS (SELECT 1 FROM $m JOIN (SELECT v, max(k) AS k FROM $m GROUP BY v) b " ++
            "ON b.v = m.v WHERE m.k = h.k AND b.k <> h.v)",
        "SELECT h.k, h.v FROM $h WHERE NOT EXISTS (SELECT 1 FROM $m JOIN (SELECT v, max(k) AS k FROM $m GROUP BY v) b " ++
            "ON b.v = m.v WHERE m.k = h.k AND m.v <> h.v)",
        "SELECT h.k, count(*) AS n FROM $h WHERE EXISTS (SELECT 1 FROM " ++ b ++ "LEFT JOIN (SELECT v AS w FROM $h) x " ++
            "ON x.w = b.k WHERE b.k = h.k AND b.v <> h.v) GROUP BY h.k ORDER BY h.k",
    }) |sql| try check(a, &all, .{ .sql = sql, .turned = 0 });
}

test "turned joins: what can fail isn't held, since the usual way may never read it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try tables(a, 1100);
    const there = "EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.k AND m.v <> h.v";
    const one_more = " AND NOT EXISTS (SELECT 1 FROM (SELECT * FROM $m) b WHERE b.k = h.k AND b.v <> 3 AND b.v < h.k";
    for ([_]Case{
        // It fails on the last row, and an earlier one is the answer.
        .{ .sql = "SELECT h.v FROM $h WHERE 9 // (h.v - @last@) < 10 AND NOT " ++ there ++ ") LIMIT 1", .turned = 0 },
        .{ .sql = "SELECT h.v, count(m.v) AS n FROM $h LEFT JOIN $m ON m.k = h.v WHERE 9 // (h.v - 70000) < 10 GROUP BY h.v", .turned = 0 },
        .{ .sql = "SELECT h.v FROM $h WHERE NOT " ++ there ++ " AND 9 // (m.v - 10) < 10)" },
        .{ .sql = "SELECT h.v FROM $h WHERE NOT " ++ there ++ " AND 9 // (m.v - 10) < 10)" ++ one_more ++ ")", .turned = 2 },
        .{ .sql = "SELECT h.v FROM $h WHERE NOT " ++ there ++ " AND 9 // (m.v - 10) < 10)" ++ one_more ++ " AND 9 // (b.v - 11) < 10)", .turned = 2 },
    }) |case| {
        const last = try std.fmt.allocPrint(a, "{d}", .{all[0].v[all[0].v.len - 1]});
        try check(a, &all, .{ .sql = try std.mem.replaceOwned(u8, a, case.sql, "@last@", last), .turned = case.turned });
    }
}

test "turned joins: there is a plan where memory is too short to keep a table that is read twice" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try tables(a, 1100);
    const large = try a.alloc(i64, 150_000);
    for (large, 0..) |*one, i| one.* = @intCast(i * 7919 % 65537 + 1);
    const of = [_]files.Table{ all[0], .{ .name = "m", .k = large, .v = large } };
    var dir: files.Files = try .init(&of, "WITH x AS (SELECT k, v FROM $m) SELECT h.v FROM $h " ++
        "WHERE EXISTS (SELECT 1 FROM x WHERE x.k = h.k AND x.v <> h.v) AND NOT EXISTS (SELECT 1 FROM x y WHERE y.k = h.k AND y.v < h.v)");
    defer dir.deinit();
    const want = try run(a, dir.sql, .{ .scan_all = true });
    for ([_]usize{ 2 << 20, 4 << 20, 64 << 20 }) |memory| {
        const got = run(a, dir.sql, .{ .memory = memory }) catch |err| {
            try t.expectEqual(error.ExceededMemoryBudget, err);
            continue;
        };
        try t.expectEqualStrings(want.rows, got.rows);
        try t.expectEqual(@as(usize, if (memory > 4 << 20) 2 else 0), got.turned);
    }
}

test "turned joins: none is tried where that could take much longer than the usual way" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var large: [2][15000]i64 = undefined;
    for (&large[0], &large[1], 1..) |*key, *value, i| {
        key.* = @intCast(@as(u64, i) *% 0x9E3779B97F4A7C15 >> 1); // the writer can't pack these
        value.* = @intCast(i % 5000 + 1);
    }
    const all = try tables(a, 1100) ++ [_]files.Table{.{ .name = "w", .k = &large[0], .v = &large[1] }};
    const there = "EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.v)";
    const few = "EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.k AND m.k < 300)";
    const some = "EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.k AND m.v % 9 = 2)";
    const outside = "EXISTS (SELECT 1 FROM $m WHERE m.v = h.k AND m.k <> h.v)";
    const wide = "EXISTS (SELECT 1 FROM $m WHERE m.k = w.v AND m.v <> w.v)";
    for ([_]Case{
        // The usual way ends after a few rows.
        .{ .sql = "SELECT h.v FROM $h WHERE " ++ there ++ " LIMIT 3", .turned = 0 },
        .{ .sql = "SELECT h.v FROM $h WHERE NOT " ++ there ++ " LIMIT 3", .turned = 0 },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT h.v FROM $h WHERE NOT " ++ there ++ " LIMIT 3) x", .turned = 0 },
        // It can leave out left rows by the right keys, whatever a filter on the right side goes by. NOT EXISTS can't.
        .{ .sql = "SELECT h.k FROM $h WHERE " ++ few, .turned = 0 },
        .{ .sql = "SELECT h.k FROM $h WHERE " ++ some, .turned = 0 },
        // Only a filter on the right side can leave so few rows there that those are held after all.
        .{ .sql = "SELECT h.k FROM $h WHERE NOT " ++ some, .aside = 2 },
        .{ .sql = "SELECT h.v FROM $h WHERE " ++ outside, .turned = 0 },
        .{ .sql = "SELECT h.v FROM $h WHERE NOT " ++ outside, .aside = 1 },
        // The left side is ten times as large. If its last rows are the ones that pass, it is read twice.
        .{ .sql = "SELECT m.k FROM $m WHERE m.v = 7 AND NOT EXISTS (SELECT 1 FROM $h WHERE h.v = m.k AND h.k <> 3)", .turned = 0 },
        .{ .sql = "SELECT m.k, count(h.k) AS n FROM $m LEFT JOIN $h ON h.v = m.k WHERE m.v = 7 GROUP BY m.k", .turned = 0 },
        // Here it is about a third larger. One column is less than is saved, and two are more, whether the other
        // one goes out, a filter asks for it or an expression has it.
        .{ .sql = "SELECT w.v FROM $w WHERE w.v < 900 AND " ++ wide },
        .{ .sql = "SELECT w.v, w.k FROM $w WHERE w.v < 900 AND " ++ wide, .turned = 0 },
        .{ .sql = "SELECT w.v FROM $w WHERE w.v < 900 AND w.k <> 5 AND " ++ wide, .turned = 0 },
        .{ .sql = "SELECT w.v, w.k FROM $w WHERE w.v < 900 AND w.k IS NOT NULL AND " ++ wide, .turned = 0 },
        .{ .sql = "WITH x AS (SELECT v, k + v AS s FROM $w) SELECT w.v, w.s FROM x w WHERE w.v < 900 AND NOT " ++ wide, .turned = 0 },
    }) |case| try check(a, &all, case);
}

/// A large table in 40 row groups, and a smaller one with each of its keys twice.
fn fortyGroups(a: std.mem.Allocator) ![3]files.Table {
    const fk = try a.alloc(i64, 40_000);
    const fv = try a.alloc(i64, 40_000);
    for (fk, fv, 1..) |*key, *value, i| {
        key.* = if (i % 41 == 0) 0 else @intCast(i * 7 % 4000 + 1);
        value.* = @intCast(i);
    }
    const dk = try a.alloc(i64, 8000);
    const dv = try a.alloc(i64, 8000);
    for (dk, dv, 0..) |*key, *value, i| {
        key.* = @intCast(i % 4000 + 1);
        value.* = @intCast(i * 13 % 8000 + 1);
    }
    return .{
        .{ .name = "f", .k = fk, .v = fv },
        .{ .name = "d", .k = dk, .v = dv },
        .{ .name = "e", .k = dk[0..7999], .v = dv[0..7999] },
    };
}

test "turned joins: some row groups from all over the left side come first, and the rows keep their order" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f = (try fortyGroups(a))[0];
    // No more than 20,000 of its rows may be held.
    const all = [_]files.Table{ f, .{ .name = "c", .k = f.k[0..29_000], .v = f.v[0..29_000] } };
    const with = "SELECT c.k, c.v FROM $c WHERE EXISTS (SELECT 1 FROM $f WHERE f.k = c.k AND f.v <> c.v) AND ";
    for ([_]Case{
        .{ .sql = with ++ "(c.v <> c.k AND c.k < 60 OR c.v > 28800)" }, // some of every row group
        .{ .sql = with ++ "c.v <> c.k AND c.k < 2000" }, // half of every one
        .{ .sql = with ++ "(c.v = c.k OR c.v > 8000)", .proven = false }, // too many, and hardly any in the first ones
    }) |case| try check(a, &all, case);
}

test "turned joins: what belongs to the held rows is held as well, and goes on with them" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try fortyGroups(a);
    const joined = " FROM $f, $d WHERE f.k = d.k AND ";
    for ([_]Case{
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "f.v <= 1000" },
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "f.v <= 1001", .proven = false }, // more than an eighth
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "f.v < 9 AND d.v > f.v" },
        .{ .sql = "SELECT d.v, count(*) AS n, min(f.v) AS low" ++ joined ++ "(f.v < 40 OR f.v > 39960) GROUP BY d.v" },
        .{ .sql = "SELECT f.v, d.v AS b FROM $f LEFT JOIN $d ON f.k = d.k AND d.v <> f.v WHERE f.v > 39920" },
        .{ .sql = "SELECT f.v, d.v AS b FROM $f LEFT JOIN $d ON f.k = d.k WHERE f.v = f.k AND f.v <> f.k" }, // no row is held
        // Some come from every row group. The reader begins with some of those, and the rows have to be in their order.
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "(f.v <> f.k AND f.k < 60 OR f.v > 39800)" },
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "(f.v = f.k OR f.v > 34000)", .proven = false },
        // All rows are left on the left side, or not all on the right one. What can fail comes after the join.
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "f.v % 97 = 5", .turned = 0 },
        .{ .sql = "SELECT f.v, d.v AS b FROM $f LEFT JOIN $d ON f.k = d.k", .turned = 0 },
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "f.v <= 1000 AND d.v > 3", .turned = 0 },
        // The usual way would come to a right row that fails and has no held key.
        .{ .sql = "SELECT f.v, d.v AS b FROM $f LEFT JOIN (SELECT k, 9 // (v - 8001) AS v FROM $d) d ON f.k = d.k WHERE f.v <= 1000", .turned = 0 },
        // The usual way may end early. And a row group has 1000 rows, one more than could be held of this left side.
        .{ .sql = "SELECT f.v, d.v AS b" ++ joined ++ "f.v <= 1000 LIMIT 3", .turned = 0 },
        .{ .sql = "SELECT f.v, e.v AS b FROM $f LEFT JOIN $e ON f.k = e.k WHERE f.v <= 100", .turned = 0 },
    }) |case| try check(a, &all, case);
}

test "turned joins: footers that claim far too many rows end in an error" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try fortyGroups(a);
    for ([_][]const u8{
        "SELECT f.v, d.v AS b FROM $f, $d WHERE f.k = d.k AND f.v <= 1000",
        "SELECT f.v, d.v AS b FROM $f LEFT JOIN $d ON f.k = d.k WHERE f.v <= 1000",
        "SELECT f.k, f.v FROM $f WHERE EXISTS (SELECT 1 FROM $d WHERE d.k = f.k AND d.v <> f.v) AND f.v <= 1000",
    }) |sql| for ([_][]const []const u8{ &.{"f"}, &.{"d"}, &.{ "f", "d" } }) |false_ones| {
        errdefer std.debug.print("{s}, {d}\n", .{ sql, false_ones.len });
        var dir: files.Files = try .init(all[0..2], sql);
        defer dir.deinit();
        for (false_ones) |name| dir.sql = try claimRows(a, &dir, name);
        for ([_]usize{ 1, 16 }) |workers| for ([_]bool{ false, true }) |scan_all| for ([_]?usize{ 64 << 20, null }) |memory| {
            var q: query.Query = undefined;
            try q.init(t.allocator, dir.sql, .{ .workers = workers, .all_workers = true, .memory = memory, .scan_all = scan_all }, null, null);
            defer q.deinit();
            // Do not let a memory refusal silently fall back to one worker.
            const attempts = try q.arena.allocator().dupe(c.Attempt, q.plan.attempts);
            for (attempts) |*one| {
                const kept = try q.arena.allocator().alloc(c.Edge, one.edges.len);
                var n: usize = 0;
                for (one.edges) |e| if (e.reason != .capacity) {
                    kept[n] = e;
                    n += 1;
                };
                one.edges = kept[0..n];
            }
            q.plan.attempts = attempts;
            var out: std.Io.Writer.Allocating = .init(a);
            var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
            if (q.run(t.allocator, sink.sink())) |_| {
                return error.TestUnexpectedResult;
            } else |err| {
                try t.expect(err != error.OutOfMemory and err != error.ExceededMemoryBudget);
            }
            try t.expect(q.held.peak.load(.monotonic) <= 32 << 20);
        };
    };
}

test "damaged footer claiming 1e12 rows returns ShortDecode with bounded memory" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try tables(a, 1100);
    var dir: files.Files = try .init(all[0..1], "SELECT sum(v) FROM $h");
    defer dir.deinit();
    const raw = try dir.tmp.dir.readFileAlloc(t.io, "h.parquet", a, .unlimited);
    var meta = try metadata.open(a, raw);
    const fake_rows: i64 = 1_000_000_000_000;
    meta.num_rows = fake_rows;
    for (meta.row_groups.items) |*group| {
        group.num_rows = fake_rows;
        for (group.columns.items) |*chunk| chunk.meta_data.?.num_values = fake_rows;
    }
    var out_meta: thrift.Writer = .init(a);
    try meta.write(&out_meta);
    const kept = raw[0 .. raw.len - 8 - std.mem.readInt(u32, raw[raw.len - 8 ..][0..4], .little)];
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(out_meta.bytes().len), .little);
    const data = try std.mem.concat(a, u8, &.{ kept, out_meta.bytes(), &len_buf, "PAR1" });
    try dir.tmp.dir.writeFile(t.io, .{ .sub_path = "h.parquet", .data = data });
    for ([_]?usize{ 64 << 20, null }) |memory| {
        var q: query.Query = undefined;
        try q.init(t.allocator, dir.sql, .{ .workers = 4, .all_workers = true, .memory = memory }, null, null);
        defer q.deinit();
        const attempts = try q.arena.allocator().dupe(c.Attempt, q.plan.attempts);
        for (attempts) |*one| {
            const kept_edges = try q.arena.allocator().alloc(c.Edge, one.edges.len);
            var n: usize = 0;
            for (one.edges) |e| if (e.reason != .capacity) {
                kept_edges[n] = e;
                n += 1;
            };
            one.edges = kept_edges[0..n];
        }
        q.plan.attempts = attempts;
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        try t.expectError(error.ShortDecode, q.run(t.allocator, sink.sink()));
        try t.expect(q.held.peak.load(.monotonic) <= 32 << 20);
    }
}

/// Three files in place of a table's one, and the query with their names. Each claims as many rows as a footer may. With
/// one more it would be refused before there is a plan.
fn claimRows(a: std.mem.Allocator, dir: *files.Files, name: []const u8) ![]const u8 {
    const raw = try dir.tmp.dir.readFileAlloc(t.io, try std.fmt.allocPrint(a, "{s}.parquet", .{name}), a, .unlimited);
    var meta = try metadata.open(a, raw);
    const groups = meta.row_groups.items;
    const each = @divTrunc(metadata.max_row_count, @as(i64, @intCast(groups.len)));
    meta.num_rows = each * @as(i64, @intCast(groups.len));
    for (groups) |*group| {
        group.num_rows = each;
        for (group.columns.items) |*chunk| chunk.meta_data.?.num_values = each;
    }
    var out: thrift.Writer = .init(a);
    try meta.write(&out);
    const kept = raw[0 .. raw.len - 8 - std.mem.readInt(u32, raw[raw.len - 8 ..][0..4], .little)];
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(out.bytes().len), .little);
    const data = try std.mem.concat(a, u8, &.{ kept, out.bytes(), &len, "PAR1" });
    for (0..3) |n| try dir.tmp.dir.writeFile(t.io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}-{d}.parquet", .{ name, n }), .data = data });
    const one = try std.fmt.allocPrint(a, "/{s}.parquet", .{name});
    return std.mem.replaceOwned(u8, a, dir.sql, one, try std.fmt.allocPrint(a, "/{s}-*.parquet", .{name}));
}

test "turned joins: with one row too many on the left the right side is held after all" {
    // Without a filter that would be known beforehand.
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const most = 11000 / 2;
    for ([_]usize{ most, most + 1 }) |held| for ([_][]const u8{
        "SELECT h.v FROM $h WHERE h.v > 0 AND NOT EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.k)",
        "SELECT h.v, count(m.k) AS n FROM $h LEFT JOIN $m ON m.k = h.v WHERE h.v > 0 GROUP BY h.v",
    }) |sql| try check(a, &try tables(a, held), .{ .sql = sql, .proven = held == most });
}

test "turned joins: the right side is held if its first rows show that few of them are left" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try tables(a, 1100);
    for ([_]struct { []const u8, bool }{
        .{ "v >= 0", false },
        .{ "v % 9 = 2", true }, // it takes more than 1222 rows to say so
        .{ "k % 5000 = 7", true },
    }) |case| {
        const filter, const few = case;
        const sql = try std.fmt.allocPrint(a, "SELECT h.v, count(b.k) AS n FROM $h " ++
            "LEFT JOIN (SELECT * FROM $m WHERE {s}) b ON b.k = h.v GROUP BY h.v", .{filter});
        var dir: files.Files = try .init(&all, sql);
        defer dir.deinit();
        const want = try run(a, dir.sql, .{ .scan_all = true });
        for ([_]usize{ 1, 3 }) |workers| {
            const got = run(a, dir.sql, .{ .workers = workers, .only = -1 });
            if (few) try t.expectEqualStrings(want.rows, (try got).rows) else try t.expectError(error.NotProven, got);
        }
    }
}

test "turned joins: every way to answer believes a footer alike" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try tables(a, 1100);
    const nowhere: [11][2]i64 = @splat(.{ 1 << 40, 2 << 40 });
    for ([_][]const u8{
        "SELECT h.k, h.v FROM $h WHERE NOT EXISTS (SELECT 1 FROM $m WHERE m.k = h.k AND m.v <> h.v)",
        "SELECT h.v, count(m.k) AS n FROM $h LEFT JOIN $m ON m.k = h.v GROUP BY h.v",
        "SELECT h.v, count(m.k) AS n FROM $h LEFT JOIN $m ON m.k = h.v AND m.k < 3000 GROUP BY h.v",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        var dir: files.Files = try .init(&all, sql);
        defer dir.deinit();
        const want = try run(a, dir.sql, .{ .memory = 64 << 20, .claims = &nowhere });
        try t.expectEqual(1, want.turned);
        for (0..want.ways - want.aside + 1) |n| {
            const got = try run(a, dir.sql, .{ .workers = 3, .memory = 64 << 20, .claims = &nowhere, .only = @intCast(n) });
            try t.expectEqualStrings(want.rows, got.rows);
        }
    }
}
