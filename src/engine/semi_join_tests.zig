//! Where a query asks whether a key is there, and that the rows are the same.
const std = @import("std");
const files = @import("join_order_tests.zig");
const query = @import("query.zig");
const t = std.testing;

/// How many times a table that a join then holds is asked whether a key is there.
fn beforeHolding(tables: []const files.Table, sql: []const u8) !usize {
    var dir: files.Files = try .init(tables, sql);
    defer dir.deinit();
    var q: query.Query = undefined;
    try q.init(t.allocator, dir.sql, .{ .workers = 1 }, null, null);
    defer q.deinit();
    const attempt = q.plan.attempts[0];
    var n: usize = 0;
    for (attempt.phases) |phase| {
        if (attempt.steps[phase.into.index()].op != .build) continue;
        for (phase.arms) |arm| for (arm.steps) |id| {
            const op = attempt.steps[id.index()].op;
            n += @intFromBool(op == .probe and op.probe.does == .keep);
        };
    }
    return n;
}

test "semi join: the table that is held is asked before that, and the rows are the same" {
    const l: files.Table = .{ .name = "l", .k = &.{ 1, 2, 3, 4, 1, 2, 3, 0 }, .v = &.{ 1, 2, 3, 4, 5, 6, 7, 8 } };
    const o: files.Table = .{ .name = "o", .k = &.{ 3, 1, 2, 0 }, .v = &.{ 30, 10, 20, 0 } };
    const p: files.Table = .{ .name = "p", .k = &.{ 1, 3 }, .v = &.{ 10, 30 } };
    const joined = "SELECT l.v, o.v AS w FROM $l JOIN $o ON l.k = o.k";
    const ones = "{\"v\":1,\"w\":10}\n{\"v\":3,\"w\":30}\n{\"v\":5,\"w\":10}\n{\"v\":7,\"w\":30}\n";
    const some = "(SELECT k FROM $p)";
    for ([_]struct { sql: []const u8, want: []const u8, first: usize }{
        .{ .sql = joined ++ " WHERE o.k IN " ++ some, .want = ones, .first = 1 },
        .{ .sql = joined ++ " WHERE EXISTS (SELECT 1 FROM $p WHERE p.k = o.k AND p.v = o.v)", .want = ones, .first = 1 },
        // Several, and one behind another join. `p` then leaves out rows itself, so it is asked as well.
        .{
            .sql = joined ++ " JOIN $p ON p.v = o.v WHERE o.k IN " ++ some ++ " AND p.k IN (SELECT k FROM $l) AND l.v < 7",
            .want = "{\"v\":1,\"w\":10}\n{\"v\":3,\"w\":30}\n{\"v\":5,\"w\":10}\n",
            .first = 3,
        },
        // A table that a subquery of the FROM holds.
        .{
            .sql = "SELECT l.v, x.w FROM $l JOIN (SELECT o.k, o.v AS w, p.k AS pk FROM $o JOIN $p ON p.k = o.k) AS x ON l.k = x.k WHERE x.pk IN (SELECT k FROM $l)",
            .want = ones,
            .first = 1,
        },
        // `l` is read, so it is asked where it was. Columns of two tables have to wait for both.
        .{ .sql = joined ++ " WHERE l.k IN " ++ some, .want = ones, .first = 0 },
        .{ .sql = joined ++ " WHERE EXISTS (SELECT 1 FROM $p WHERE p.k = l.k AND p.v = o.v)", .want = ones, .first = 0 },
        // Only SEMI JOINs leave so few that this is worth it.
        .{ .sql = joined ++ " WHERE o.k NOT IN (SELECT k FROM $o WHERE v < 10)", .want = "", .first = 0 },
        .{ .sql = joined ++ " WHERE o.k NOT IN (SELECT k FROM $p WHERE k = 3)", .want = "{\"v\":1,\"w\":10}\n{\"v\":2,\"w\":20}\n{\"v\":5,\"w\":10}\n{\"v\":6,\"w\":20}\n", .first = 0 },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.sql});
        try files.expect(&.{ l, o, p }, case.sql, case.want);
        try t.expectEqual(case.first, try beforeHolding(&.{ l, o, p }, case.sql));
    }
}

test "semi join: a side that an outer join fills with NULL is asked after that" {
    const l: files.Table = .{ .name = "l", .k = &.{ 1, 2 }, .v = &.{ 1, 2 } };
    const o: files.Table = .{ .name = "o", .k = &.{1}, .v = &.{7} };
    // Asked before, `o` would lose its row and the row of `l` would stand there with a NULL.
    const sql = "SELECT l.v FROM $l LEFT JOIN $o ON l.k = o.k WHERE o.v IN (SELECT v FROM $l)";
    try files.expect(&.{ l, o }, sql, "");
    try t.expectEqual(0, try beforeHolding(&.{ l, o }, sql));
    // A table that is held for a join on the other side of it can be.
    const beside = "SELECT l.v, o.v AS w FROM $l JOIN $m ON m.k = l.k LEFT JOIN $o ON l.k = o.k AND o.v < 5 WHERE m.v IN (SELECT v FROM $l)";
    const m: files.Table = .{ .name = "m", .k = &.{ 2, 1 }, .v = &.{ 9, 1 } };
    try files.expect(&.{ l, o, m }, beside, "{\"v\":1,\"w\":null}\n");
    try t.expectEqual(1, try beforeHolding(&.{ l, o, m }, beside));
}

test "semi join: whether a query fails doesn't go by where it is asked" {
    const l: files.Table = .{ .name = "l", .k = &.{ 1, 2, 3 }, .v = &.{ 1, 2, 3 } };
    const o: files.Table = .{ .name = "o", .k = &.{ 1, 2 }, .v = &.{ 1, 0 } };
    const only = "o.k IN (SELECT k FROM $o WHERE v = 1)";
    const joined = "SELECT l.v FROM $l JOIN $o ON l.k = o.k WHERE ";
    // `o.v` is 0 where `o.k` is 2, and the condition before the IN comes to that row.
    const before = joined ++ "6 // o.v > 0 AND " ++ only;
    try files.expectFailure(&.{ l, o }, before, error.DivisionByZero);
    try t.expectEqual(0, try beforeHolding(&.{ l, o }, before));
    const after = joined ++ only ++ " AND 6 // o.v > 0";
    try files.expect(&.{ l, o }, after, "{\"v\":1}\n");
    try t.expectEqual(1, try beforeHolding(&.{ l, o }, after));
    const key = "SELECT l.v FROM $l JOIN $o ON l.k = 2 // o.v WHERE " ++ only;
    try files.expectFailure(&.{ l, o }, key, error.DivisionByZero);
}

test "semi join: an EXISTS under NOT and OR is asked in its turn" {
    const l: files.Table = .{ .name = "l", .k = &.{ 1, 2, 3 }, .v = &.{ 1, 2, 3 } };
    const o: files.Table = .{ .name = "o", .k = &.{ 1, 2 }, .v = &.{ 1, 0 } };
    const missing = "NOT EXISTS (SELECT 1 FROM $o WHERE o.k = l.k AND o.v = 1)";
    // The division fails where `l.k` is 2, and `missing` is true there.
    try files.expect(&.{ l, o }, "SELECT l.v FROM $l WHERE NOT (" ++ missing ++ " OR 6 // (l.k - 2) > 9)", "{\"v\":1}\n");
    try files.expectFailure(&.{ l, o }, "SELECT l.v FROM $l WHERE NOT (6 // (l.k - 2) > 9 OR " ++ missing ++ ")", error.DivisionByZero);
    // `l.k = 2` can't fail, so it is asked first wherever it stands. Then the division isn't asked of that row.
    const found = "EXISTS (SELECT 1 FROM $o WHERE o.k = l.k AND o.v = 1)";
    try files.expect(&.{ l, o }, "SELECT l.v FROM $l WHERE NOT (" ++ found ++ " OR 6 // (l.k - 2) > 9 OR l.k = 2)", "{\"v\":3}\n");
    try files.expect(&.{ l, o }, "SELECT l.v FROM $l WHERE NOT " ++ found ++ " AND NOT 6 // (l.k - 2) > 9 AND NOT l.k = 2", "{\"v\":3}\n");
}

test "semi join: the order of the rows goes by the files, wherever it is asked" {
    // `b` has more rows, so it is read. That stays so if a condition or an IN leaves fewer of them.
    const a: files.Table = .{ .name = "a", .k = &.{ 1, 2 }, .v = &.{ 1, 2 } };
    const b: files.Table = .{ .name = "b", .k = &.{ 2, 1, 3 }, .v = &.{ 1, 1, 9 } };
    const c: files.Table = .{ .name = "c", .k = &.{ 1, 2, 3, 4, 5 }, .v = &.{ 1, 1, 9, 9, 9 } };
    for ([_][]const u8{ "a.k", "b.k" }) |key| {
        const sql = try std.fmt.allocPrint(t.allocator, "SELECT a.k FROM $a JOIN $b ON a.k = b.k WHERE {s} IN (SELECT k FROM $c WHERE v = 1)", .{key});
        defer t.allocator.free(sql);
        try files.expect(&.{ a, b, c }, sql, "{\"k\":2}\n{\"k\":1}\n");
    }
}
