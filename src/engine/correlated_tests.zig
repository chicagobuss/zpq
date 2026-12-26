//! Subqueries that give one value and read the query around them.
const std = @import("std");
const files = @import("join_order_tests.zig");
const query = @import("query.zig");
const t = std.testing;

/// A key of 0 stands for NULL. Of the subquery's table, key 1 has 20 and key 2 has 10 and 40. Nothing has key 3.
const o: files.Table = .{ .name = "o", .k = &.{ 1, 2, 2, 0, 3 }, .v = &.{ 5, 10, 30, 7, 9 } };
const s: files.Table = .{ .name = "s", .k = &.{ 2, 1, 2, 0 }, .v = &.{ 10, 20, 40, 100 } };
const most = std.math.maxInt(i64);

/// Which `v` of `o` this condition leaves, in this order.
fn expectLeft(comptime where: []const u8, want: []const i64) !void {
    errdefer std.debug.print("{s}\n", .{where});
    var buffer: [256]u8 = undefined;
    var out: std.Io.Writer = .fixed(&buffer);
    for (want) |v| try out.print("{{\"v\":{d}}}\n", .{v});
    try files.expect(&.{ o, s }, "SELECT o.v FROM $o WHERE " ++ where, out.buffered());
}

test "correlated subquery: a row has its key's value, and without one what an aggregate gives for no rows" {
    const avg = "(SELECT avg(s.v) FROM $s WHERE s.k = o.k)";
    try expectLeft("o.v < " ++ avg, &.{ 5, 10 });
    try expectLeft("NOT (o.v < " ++ avg ++ ")", &.{30});
    try expectLeft("o.k = 3 OR o.v < " ++ avg, &.{ 5, 10, 9 });
    try expectLeft(avg ++ " IS NULL", &.{ 7, 9 });
    try expectLeft("coalesce(" ++ avg ++ ", 0) = 0", &.{ 7, 9 });
    try expectLeft("(SELECT coalesce(max(s.v) - min(s.v), -1) FROM $s WHERE s.k = o.k) = -1", &.{ 7, 9 });
    // No rows are 0 rows, and that goes into the expression around the count.
    try expectLeft("(SELECT count(*) FROM $s WHERE s.k = o.k) = 0", &.{ 7, 9 });
    try expectLeft("(SELECT count(*) + 1 FROM $s WHERE s.k = o.k) = 1", &.{ 7, 9 });
    try expectLeft("(SELECT count(s.v) FROM $s WHERE s.k = o.k AND s.v > 10) = 1", &.{ 5, 10, 30 });
    // The equality can stand the other way round and on expressions, and there can be several.
    try expectLeft("o.v < (SELECT sum(s.v) FROM $s WHERE o.k + 1 = s.k AND s.v > 5)", &.{5});
    try expectLeft("(SELECT max(s.v) FROM $s WHERE s.k = o.k AND s.v = o.v) = o.v", &.{10});
}

test "correlated subquery: several, in another subquery, and beside other conditions" {
    const avg = "(SELECT avg(s.v) FROM $s WHERE s.k = o.k)";
    try expectLeft("o.v < " ++ avg ++ " AND (SELECT count(*) FROM $s WHERE s.k = o.k) = 2 AND o.v > 1", &.{10});
    try expectLeft("o.v + 0.0 BETWEEN (SELECT min(s.v) FROM $s WHERE s.k = o.k) AND " ++ avg, &.{10});
    try expectLeft("o.k IN (SELECT s.k FROM $s WHERE s.v > (SELECT max(o.v) FROM $o WHERE o.k = s.k))", &.{ 5, 10, 30 });
    try expectLeft("o.v >= (SELECT min(s.v) FROM $s) AND o.v < " ++ avg, &.{10});
    try expectLeft("EXISTS (SELECT 1 FROM $s WHERE s.k = o.k AND s.v > 20) AND o.v < " ++ avg, &.{10});
    // Nobody sees the columns that stand beside the rows meanwhile.
    try files.expect(&.{ o, s }, "SELECT * FROM $o WHERE o.v < " ++ avg, "{\"k\":1,\"v\":5}\n{\"k\":2,\"v\":10}\n");
    try files.expect(&.{ o, s }, "SELECT k, count(*) AS n FROM $o WHERE " ++ avg ++ " > 0 GROUP BY k ORDER BY k", "{\"k\":1,\"n\":1}\n{\"k\":2,\"n\":2}\n");
    // A table that an outer join fills with NULLs has no key there.
    try files.expect(
        &.{ o, s },
        "SELECT o.v FROM $o LEFT JOIN $s ON o.k = s.k AND s.v > 15 WHERE (SELECT count(*) FROM (SELECT k FROM $o) AS x WHERE x.k = s.k) = 0",
        "{\"v\":7}\n{\"v\":9}\n",
    );
}

test "correlated subquery: IN keeps a row if its own rows have the value" {
    try expectLeft("o.k IN (SELECT s.k FROM $s WHERE s.v = o.v)", &.{10});
    try expectLeft("o.k IN (SELECT s.k FROM $s WHERE s.v > o.v)", &.{ 5, 10, 30 });
    try expectLeft("o.v IN (SELECT s.v FROM $s WHERE s.k = o.k)", &.{10});
    try expectLeft("o.k + 1 IN (SELECT s.k FROM $s WHERE s.v >= o.v)", &.{5});
    try expectLeft("o.k IN (SELECT s.k - 1 FROM $s WHERE o.v < s.v)", &.{5});
    try expectLeft("NOT (o.k NOT IN (SELECT DISTINCT s.k FROM $s WHERE s.v = o.v))", &.{10});
    // On the left a name is one of the query around it, and in the subquery first one of its own.
    try expectLeft("k IN (SELECT k FROM $s WHERE s.v = o.v)", &.{10});
    try expectLeft("o.v IN (SELECT o.v FROM $s WHERE s.k = o.k)", &.{ 5, 10, 30 });
    // Several tables, and conditions before and after it, which have to find their places again.
    try expectLeft("o.k IN (SELECT s.k FROM $s, (SELECT k AS j FROM $o) AS x WHERE s.k = x.j AND s.v = o.v)", &.{10});
    try expectLeft("o.v > 5 AND o.k IN (SELECT s.k FROM $s WHERE s.v > 10 AND s.v > o.v) AND o.v < 30", &.{10});
    try expectLeft("o.k IN (SELECT s.k FROM $s WHERE s.v > o.v) AND o.v < (SELECT avg(s.v) FROM $s WHERE s.k = o.k)", &.{ 5, 10 });
    try expectLeft("o.k IN (SELECT s.k FROM $s WHERE s.v > o.v) AND o.k IN (SELECT s.k FROM $s WHERE s.v = 20)", &.{5});
}

test "correlated subquery: the value of an IN is worked out only for rows that its WHERE leaves" {
    // Two rows of `o` and `s` have the same `v`, 10. One of `s` has 100, and one of `o` has 5.
    try expectLeft("o.k IN (SELECT 180 // (100 - s.v) FROM $s WHERE s.v = o.v)", &.{10});
    try expectLeft("o.k IN (SELECT 10 // (o.v - 5) FROM $s WHERE s.v = o.v)", &.{10});
    try expectLeft("o.k IN (SELECT 20 // (s.v - o.v) FROM $s WHERE s.k = o.k AND s.v <> o.v)", &.{ 5, 30 });
    // Without an equality all pairs are looked at.
    try expectLeft("o.k IN (SELECT 60 // (100 - s.v) FROM $s WHERE s.v > o.v AND s.v < o.v + 60)", &.{5});
    for ([_][]const u8{
        "SELECT o.v FROM $o WHERE o.k IN (SELECT 180 // (10 - s.v) FROM $s WHERE s.v = o.v)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT 180 // (o.v - 10) FROM $s WHERE s.v = o.v)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT 60 // (100 - s.v) FROM $s WHERE s.v > o.v)",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        try files.expectFailure(&.{ o, s }, sql, error.DivisionByZero);
    }
}

test "correlated subquery: an IN works out nothing that counts after the row that it needs" {
    // The rows of a key are looked at in the order they are read, 1,024 at a time. One that fails counts only if no row
    // before it has the value, wherever the batches end.
    const one: files.Table = .{ .name = "o", .k = &.{1}, .v = &.{5} };
    const sql = "SELECT o.v FROM $o WHERE o.k IN (SELECT 10 // s.v FROM $s WHERE s.k = o.k)";
    const k: [1026]i64 = @splat(1);
    for ([_]struct { has_it: usize, fails: usize }{
        .{ .has_it = 0, .fails = 1 },
        .{ .has_it = 0, .fails = 1023 },
        .{ .has_it = 0, .fails = 1024 },
        .{ .has_it = 1023, .fails = 1024 },
        .{ .has_it = 1024, .fails = 1025 },
        .{ .has_it = 1, .fails = 0 },
        .{ .has_it = 1023, .fails = 1022 },
        .{ .has_it = 1024, .fails = 1023 },
    }) |case| {
        errdefer std.debug.print("{}\n", .{case});
        var v: [1026]i64 = @splat(1);
        v[case.has_it] = 10;
        v[case.fails] = 0;
        const tables = [_]files.Table{ one, .{ .name = "s", .k = &k, .v = &v } };
        if (case.has_it < case.fails) try files.expect(&tables, sql, "{\"v\":5}\n") else //
        try files.expectFailure(&tables, sql, error.DivisionByZero);
    }
}

test "subquery in IN: its value needs no name" {
    try expectLeft("o.k IN (SELECT s.k - 1 FROM $s)", &.{5});
    try expectLeft("o.k IN (SELECT CASE WHEN s.v > 15 THEN 3 ELSE 1 END FROM $s)", &.{ 5, 9 });
    try expectLeft("o.v NOT IN (SELECT s.v + 0 FROM $s)", &.{ 5, 30, 7, 9 });
    try expectLeft("o.k IN (SELECT (SELECT max(s.k) FROM $s) - 1 FROM $s)", &.{5});
}

test "correlated subquery: what fails is what the rows ask for" {
    // Key 1 has only one value, so the expression can't be worked out for it. Whether that matters goes by the rows.
    const spread = "SELECT o.v FROM $o WHERE (SELECT 60 // (max(s.v) - min(s.v)) FROM $s WHERE s.k = o.k) = 2";
    try files.expect(&.{ .{ .name = "o", .k = &.{ 3, 2 }, .v = &.{ 1, 4 } }, s }, spread, "{\"v\":4}\n");
    try files.expectFailure(&.{ o, s }, spread, error.DivisionByZero);
    // The rest of the condition is worked out for a row without a group too.
    const last: files.Table = .{ .name = "o", .k = &.{3}, .v = &.{most} };
    try files.expectFailure(&.{ last, s }, "SELECT o.v FROM $o WHERE o.v * 2 < (SELECT max(s.v) FROM $s WHERE s.k = o.k)", error.IntegerOverflowMul);
}

test "correlated subquery: the rows come in the order they have without it" {
    // The larger file is read, though a filter leaves less of it. The subquery's table is larger still.
    const a: files.Table = .{ .name = "a", .k = &.{ 1, 2 }, .v = &.{ 1, 1 } };
    const b: files.Table = .{ .name = "b", .k = &.{ 2, 1, 3 }, .v = &.{ 1, 1, 99 } };
    const all = "SELECT a.k FROM $a JOIN $b ON a.k = b.k WHERE b.v < 50";
    for ([_][]const u8{ "", " AND b.v < (SELECT sum(s.v) FROM $s WHERE s.k = a.k)", " AND b.v < (SELECT sum(s.v) FROM $s WHERE s.k = b.k)" }) |more| {
        const sql = try std.mem.concat(t.allocator, u8, &.{ all, more, " LIMIT 1" });
        defer t.allocator.free(sql);
        try files.expect(&.{ a, b, s }, sql, "{\"k\":2}\n");
    }
}

/// In how many places the plan keeps only rows whose key another table has.
pub fn keepsOf(q: *const query.Query) usize {
    var n: usize = 0;
    for (q.plan.attempts[0].steps) |step| n += @intFromBool(step.op == .probe and step.op.probe.does == .keep);
    return n;
}

fn keepsIn(tables: []const files.Table, sql: []const u8) !usize {
    var q: query.Query = undefined;
    var dir: files.Files = try .init(tables, sql);
    defer dir.deinit();
    try q.init(t.allocator, dir.sql, .{ .workers = 1 }, null, null);
    defer q.deinit();
    return keepsOf(&q);
}

test "correlated subquery: only the groups that a condition elsewhere leaves are worked out" {
    // Row n has the value n, and its key goes from 1 to 8 and then once more.
    const l: files.Table = .{
        .name = "l",
        .k = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 1, 2, 3, 4, 5, 6, 7, 8 },
        .v = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 },
    };
    const p: files.Table = .{ .name = "p", .k = &.{ 1, 2, 3 }, .v = &.{ 7, 7, 0 } };
    const joined = "SELECT l.v FROM $l JOIN $p ON p.k = l.k WHERE ";
    const low = "{\"v\":1}\n{\"v\":2}\n";
    for ([_]struct { sql: []const u8, want: []const u8, keeps: usize }{
        .{ .sql = joined ++ "p.v = 7 AND l.v < (SELECT avg(l.v) FROM $l WHERE l.k = p.k)", .want = low, .keeps = 1 },
        // The key is that of `l`, but `p` has the same one.
        .{ .sql = joined ++ "p.v = 7 AND l.v < (SELECT avg(x.v) FROM (SELECT v, k FROM $l) AS x WHERE x.k = l.k)", .want = low, .keeps = 1 },
        // Below a join of the subquery's own, of which only `l` has fewer rows.
        .{ .sql = joined ++ "p.v = 7 AND l.v = (SELECT min(l.v) FROM $l JOIN $s ON s.k = l.k WHERE l.k = p.k)", .want = low, .keeps = 1 },
        // A key that a semi join has asked for. That one keeps rows too.
        .{ .sql = "SELECT l.v FROM $l WHERE l.k IN (SELECT p.k FROM $p WHERE p.v = 7) AND " ++
            "l.v < (SELECT avg(x.v) FROM (SELECT k, v FROM $l) AS x WHERE x.k = l.k)", .want = low, .keeps = 2 },
        // Whether these fail would go by which rows there are.
        .{ .sql = joined ++ "p.v = 7 AND l.v < (SELECT avg(1000 // l.v) FROM $l WHERE l.k = p.k)", .want = low ++ "{\"v\":9}\n{\"v\":10}\n", .keeps = 0 },
        .{ .sql = joined ++ "p.v + 1 = 8 AND l.v < (SELECT avg(l.v) FROM $l WHERE l.k = p.k)", .want = low, .keeps = 0 },
        // Without a condition, or from a table that isn't much smaller, there is little to be gained.
        .{ .sql = joined ++ "l.v < (SELECT avg(l.v) FROM $l WHERE l.k = p.k)", .want = low ++ "{\"v\":3}\n", .keeps = 0 },
        .{ .sql = "SELECT p.v FROM $p JOIN $l ON p.k = l.k WHERE l.v = 3 AND p.v <= (SELECT max(p.v) FROM $p WHERE p.k = l.k)", .want = "{\"v\":0}\n", .keeps = 0 },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.sql});
        try files.expect(&.{ l, p, s }, case.sql, case.want);
        try t.expectEqual(case.keeps, try keepsIn(&.{ l, p, s }, case.sql));
    }
}

test "subquery: aggregates and windows in it are its own, wherever it stands" {
    try expectLeft("o.v IN (SELECT max(s.v) - 90 FROM $s)", &.{10});
    try expectLeft("o.k IN (SELECT s.k FROM $s GROUP BY s.k HAVING count(*) > 1)", &.{ 10, 30 });
    try expectLeft("o.k NOT IN (SELECT s.k FROM $s WHERE s.k > 0 GROUP BY s.k HAVING sum(s.v) > 20)", &.{ 5, 9 });
    try expectLeft("o.k IN (SELECT row_number() OVER (ORDER BY s.v) - 2 FROM $s)", &.{ 5, 10, 30 });
    try expectLeft("o.k IN (SELECT max(s.k) FROM $s UNION ALL SELECT 3 FROM $s)", &.{ 10, 30, 9 });
    try expectLeft("o.v < (SELECT max(row_number) + 5 FROM (SELECT row_number() OVER (ORDER BY s.v) AS row_number FROM $s))", &.{ 5, 7 });
    // In other places an IN has no query yet, and says so instead of taking the query's columns for its own.
    for ([_][]const u8{
        "SELECT k, count(*) AS n FROM $o GROUP BY k HAVING k IN (SELECT rank() OVER (ORDER BY s.v) FROM $s)",
        "SELECT o.k, o.k IN (SELECT max(s.k) FROM $s) AS b FROM $o",
        "SELECT o.v FROM $o WHERE o.v = 7 OR o.k IN (SELECT s.k FROM $s)",
        "SELECT o.v FROM $o ORDER BY o.k IN (SELECT max(s.k) FROM $s)",
        "SELECT max(o.v) IN (SELECT s.v FROM $s) AS b FROM $o",
        "SELECT o.k IN (SELECT s.k FROM $s) AS b, count(*) AS n FROM $o GROUP BY o.k IN (SELECT s.k FROM $s)",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectError(error.SubqueryNotSupported, files.expect(&.{ o, s }, sql, ""));
    }
    // Beside a query of its own they are still where they can't be.
    for ([_][]const u8{ "max(o.v) IN (SELECT s.v FROM $s)", "sum(o.v) > 3", "EXISTS (SELECT 1 FROM $s) AND count(*) > 1" }) |where| {
        errdefer std.debug.print("{s}\n", .{where});
        const sql = try std.fmt.allocPrint(t.allocator, "SELECT o.v FROM $o WHERE {s}", .{where});
        defer t.allocator.free(sql);
        try t.expectError(error.AggregateInWhere, files.expect(&.{ o, s }, sql, ""));
    }
}

test "correlated subquery: refused by name where it isn't possible yet" {
    for ([_][]const u8{
        "SELECT o.v, (SELECT max(s.v) FROM $s WHERE s.k = o.k) AS m FROM $o",
        "SELECT o.k FROM $o GROUP BY o.k HAVING (SELECT max(s.v) FROM $s WHERE s.k = o.k) > 1",
        "SELECT o.v FROM $o WHERE o.v < (SELECT s.v FROM $s WHERE s.k = o.k)",
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.v) FROM $s WHERE s.k < o.k)",
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.v) + o.v FROM $s WHERE s.k = o.k)",
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.v) FROM $s WHERE s.k = o.k AND o.v > 1)",
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.v) FROM $s WHERE s.k = o.k GROUP BY s.k)",
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.v) FROM $s WHERE s.k = o.k HAVING count(*) > 0)",
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.v) FROM $s WHERE s.k = o.k ORDER BY 1)",
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.v) FROM $s WHERE s.k = o.k LIMIT 1)",
        "SELECT o.v FROM $o WHERE o.k NOT IN (SELECT s.k FROM $s WHERE s.v = o.v)",
        "SELECT o.v FROM $o WHERE NOT (o.k IN (SELECT s.k FROM $s WHERE s.v = o.v))",
        "SELECT o.v FROM $o WHERE o.v IN (SELECT max(s.v) FROM $s WHERE s.k = o.k)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT s.k FROM $s WHERE s.v = o.v GROUP BY s.k)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT s.k FROM $s WHERE s.v > o.v LIMIT 1)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT * FROM $s WHERE s.v = o.v)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT s.k FROM $s UNION ALL SELECT s.k FROM $s WHERE s.v = o.v)",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectError(error.SubqueryNotSupported, files.expect(&.{ o, s }, sql, ""));
    }
    // A name that nobody has is still unknown.
    for ([_][]const u8{
        "SELECT o.v FROM $o WHERE o.v < (SELECT max(s.w) FROM $s WHERE s.k = o.k)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT s.k FROM $s WHERE s.w = o.v)",
        "SELECT o.v FROM $o WHERE o.k IN (SELECT s.k FROM $s WHERE o.v = s.w)",
    }) |sql| try t.expectError(error.UnknownColumn, files.expect(&.{ o, s }, sql, ""));
}
