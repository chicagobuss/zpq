//! Once its tables are held, a query takes the best order for its joins. The rows are those of the planned one, in the
//! same order, and those that `--scan-all` gives, which keeps the planned one.

const std = @import("std");
const c = @import("contract.zig");
const drive = @import("drive.zig");
const files = @import("join_order_tests.zig");
const query = @import("query.zig");
const sameButHaving = @import("plan_check.zig").sameButHaving;
const t = std.testing;

const How = struct {
    workers: usize = 1,
    memory: ?usize = null,
    scan_all: bool = false,
    /// Only this one of the other orders, whatever the tables hold.
    order: ?usize = null,
};

const Ran = struct { rows: []const u8, orders: usize };

fn run(a: std.mem.Allocator, sql: []const u8, how: How) !Ran {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = how.workers, .all_workers = true, .memory = how.memory, .scan_all = how.scan_all }, null, null);
    defer q.deinit();
    const attempts = try q.arena.allocator().dupe(c.Attempt, q.plan.attempts);
    var orders: usize = 0;
    const phases = try q.arena.allocator().dupe(c.Phase, attempts[0].phases);
    for (phases) |*phase| {
        const arms = try q.arena.allocator().dupe(c.Arm, phase.arms);
        for (arms) |*arm| {
            orders = @max(orders, arm.instead.len);
            const n = how.order orelse continue;
            if (n < arm.instead.len) arm.* = arm.instead[n];
        }
        phase.arms = arms;
    }
    attempts[0].phases = phases;
    q.plan.attempts = attempts;
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return .{ .rows = out.written(), .orders = orders };
}

fn sorted(a: std.mem.Allocator, rows: []const u8) ![]const u8 {
    var lines: std.ArrayList([]const u8) = .empty;
    var all = std.mem.splitScalar(u8, rows, '\n');
    while (all.next()) |line| try lines.append(a, line);
    std.mem.sort([]const u8, lines.items, {}, struct {
        fn less(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.less);
    return std.mem.join(a, "\n", lines.items);
}

/// `l` is read. Then come `m` and `n`, the smallest, which look as if they had each key once and don't. `o` and `e` do.
/// 0 is NULL.
const tables = [_]files.Table{
    .{
        .name = "l",
        .k = &.{ 1, 2, 3, 1, 0, 6, 2, 3, 2, 1, 9, 6, 0, 1 },
        .v = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 2 },
    },
    .{ .name = "m", .k = &.{ 2, 1, 2, 1, 90 }, .v = &.{ 1, 2, 3, 4, 5 } },
    .{ .name = "n", .k = &.{ 1, 90, 1, 2, 0, 3 }, .v = &.{ 7, 6, 5, 4, 3, 2 } },
    .{ .name = "o", .k = &.{ 9, 1, 7, 2, 0, 4, 40, 10 }, .v = &.{ 1, 2, 3, 4, 5, 6, 7, 8 } },
    .{ .name = "e", .k = &.{ 5, 6, 1, 60, 2, 3, 10, 4, 0 }, .v = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9 } },
};

test "orders: the rows come as they are planned, in whatever order the joins are made" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const lm = " FROM $l JOIN $m ON m.k = l.k ";
    const lmo = lm ++ "JOIN $o ON o.k = l.v ";
    // How many other orders there are, and whether one of them has two that find several partners change places.
    for ([_]struct { []const u8, usize, bool }{
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lmo, 1, false },
        .{ "SELECT o.v AS ov, o.k, l.k AS lk, m.v AS mv, m.k AS mk" ++ lmo, 1, false },
        .{ "SELECT l.v, m.v AS mv" ++ lmo ++ "LIMIT 3", 1, false },
        .{ "SELECT count(*) AS n, sum(m.v) AS s, max(o.v) AS x" ++ lmo, 1, false },
        .{ "SELECT o.v AS ov, count(*) AS n, min(m.v) AS s" ++ lmo ++ "GROUP BY o.v", 1, false },
        // Each has more of a condition, on the row that is read, and the second one on what the first one adds.
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lm ++ "AND m.v <> l.v JOIN $o ON o.k = l.v AND o.v < l.k + 3", 1, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lm ++ "AND m.v <> l.v JOIN $o ON o.k = l.v AND o.v > m.v", 0, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lm ++ "JOIN $o ON o.k = l.v AND o.v = m.v", 0, false },
        // Rows without a partner stay.
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lm ++ "LEFT JOIN $o ON o.k = l.v", 1, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov FROM $l LEFT JOIN $m ON m.k = l.k LEFT JOIN $o ON o.k = l.v", 1, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov FROM $l LEFT JOIN $m ON m.k = l.k AND m.v < l.v LEFT JOIN $o ON o.k = l.v AND o.v < 5", 1, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov FROM $l LEFT JOIN $m ON m.k = l.k LEFT JOIN $o ON o.k = m.v", 0, false },
        // Rows that go or stay between the two, and columns that change places.
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lmo ++ "WHERE m.v < l.v", 1, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lmo ++ "WHERE l.v IN (SELECT v FROM $e WHERE k < 9)", 3, false },
        .{ "SELECT x.w, x.b, o.v AS ov FROM (SELECT m.v AS w, l.v AS b" ++ lm ++ "WHERE m.v < l.v) x JOIN $o ON o.k = x.b", 1, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lmo ++ "WHERE EXISTS (SELECT 1 FROM $e WHERE e.k = l.v AND e.v <> m.v)", 2, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lmo ++ "WHERE l.v NOT IN (SELECT v FROM $e WHERE k = 6)", 3, false },
        // Another one before and behind them.
        .{ "SELECT l.v, m.v AS mv, o.v AS ov, e.v AS ev" ++ lmo ++ "JOIN $e ON e.k = l.v", 3, false },
        .{ "SELECT l.v, m.v AS mv, o.v AS ov, e.v AS ev, n.v AS nv" ++ lmo ++ "JOIN $e ON e.k = l.v JOIN $n ON n.k = l.k", 5, true },
        .{ "SELECT l.v, m.v AS mv, n.v AS nv, o.v AS ov, e.k AS ek FROM $l LEFT JOIN $m ON m.k = l.k LEFT JOIN $n ON n.k = l.k " ++
            "LEFT JOIN $o ON o.k = n.v LEFT JOIN $e ON e.k = l.v AND e.v <> m.k", 3, true },
        // Whoever is joined to a table that goes ahead can go along.
        .{ "SELECT l.v, m.v AS mv, o.v AS ov, e.k AS ek" ++ lmo ++ "JOIN $e ON e.v = o.v", 2, false },
        // Several parts are read, each in an order of its own.
        .{ "SELECT l.v, m.v AS mv, o.v AS ov FROM (SELECT * FROM $l UNION ALL SELECT * FROM $l) l JOIN $m ON m.k = l.k JOIN $o ON o.k = l.v", 1, false },
        // Whether a query fails doesn't go by it, and a sum can be too large.
        .{ "SELECT x.w, x.b, o.v AS ov FROM (SELECT m.v + l.v AS w, l.v AS b" ++ lm ++ ") x JOIN $o ON o.k = x.b", 0, false },
        // The keys are worked out before all joins.
        .{ "SELECT l.v, m.v AS mv, o.v AS ov" ++ lm ++ "JOIN $o ON o.k = 100 // l.v", 1, false },
    }) |case| {
        const sql, const orders, const several = case;
        errdefer std.debug.print("{s}\n", .{sql});
        var dir: files.Files = try .init(&tables, sql);
        defer dir.deinit();
        const want = try run(a, dir.sql, .{ .scan_all = true });
        try t.expectEqual(0, want.orders);
        try t.expect(want.rows.len > 20);
        for ([_]usize{ 1, 3, 16 }) |workers| for ([_]?usize{ null, 8 << 20 }) |memory| {
            const got = try run(a, dir.sql, .{ .workers = workers, .memory = memory });
            try t.expectEqualStrings(want.rows, got.rows);
            try t.expectEqual(orders, got.orders);
        };
        for (0..orders) |n| {
            errdefer std.debug.print("order {d}\n", .{n});
            const got = try run(a, dir.sql, .{ .order = n });
            if (!several) try t.expectEqualStrings(want.rows, got.rows);
            try t.expectEqualStrings(try sorted(a, want.rows), try sorted(a, got.rows));
        }
    }
}

test "orders: what multiplies the rows waits for what doesn't" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ids = try a.alloc(i64, 20_000);
    for (ids, 1..) |*id, i| id.* = @intCast(i);
    // 1, 5001, 10001 and 15001, each as often. The files say how few these are, but not once they come out of DISTINCT.
    const few = try a.alloc(i64, 10_000);
    for (few, 0..) |*key, i| key.* = 1 + 5000 * @as(i64, @intCast(i % 4));
    const tens = try a.alloc(i64, 40);
    for (tens, 0..) |*key, i| key.* = 1 + @as(i64, @intCast(i % 10));
    const mixed = try a.alloc(i64, ids.len);
    for (mixed, 0..) |*key, i| key.* = @intCast(if (i % 500 == 0) 1 else 1000 + i);
    const big = [_]files.Table{
        .{ .name = "l", .k = ids, .v = ids },
        .{ .name = "m", .k = few, .v = ids[0..few.len] },
        .{ .name = "o", .k = ids[0..15_000], .v = ids[0..15_000] },
        // Ten keys, each so many times.
        .{ .name = "two", .k = tens[0..20], .v = ids[0..20] },
        .{ .name = "four", .k = tens, .v = ids[0..tens.len] },
        // One row in 500 finds someone there, so the read leaves out no row group.
        .{ .name = "r", .k = mixed, .v = ids },
    };
    const from = "SELECT count(*) AS n, sum(m.k) AS s FROM $l ";
    const m = "JOIN (SELECT DISTINCT k, v FROM $m) m ON m.k = l.k ";
    const o = "JOIN (SELECT DISTINCT k, v FROM $o) o ON o.k = l.v";
    const s = "SELECT count(*) AS n, sum(m.v) AS s FROM (SELECT * FROM $r) l JOIN (SELECT DISTINCT k % 100 AS k, v FROM $";
    const on = ") m ON m.k = l.k ";
    const o2 = " JOIN (SELECT DISTINCT k, v FROM $o) o2 ON o2.k = l.v";
    const o3 = " JOIN (SELECT DISTINCT k, v FROM $o) o3 ON o3.k = l.v";
    // How many other orders there are, and whether it begins with one and goes over to another.
    for ([_]struct { []const u8, usize, usize, usize }{
        .{ from ++ m ++ o, 1, 1, 0 },
        .{ from ++ m ++ "LEFT " ++ o, 1, 1, 0 },
        // It needs what `m` adds.
        .{ from ++ m ++ o ++ " AND o.v <> m.v", 0, 0, 0 },
        // Both have several rows for a key, and neither goes ahead of the other.
        .{ from ++ m ++ "JOIN (SELECT DISTINCT v % 5000 AS k, v FROM $o) o ON o.k = l.v", 1, 0, 0 },
        // As planned nothing is looked up more often.
        .{ from ++ "JOIN (SELECT DISTINCT k FROM $m) m ON m.k = l.k " ++ o, 1, 0, 0 },
        // A key that could fail, and doesn't.
        .{ from ++ m ++ "JOIN (SELECT DISTINCT k, v FROM $o) o ON o.k = l.v + 1", 1, 1, 0 },
        // Few rows for each key. `s` drops nearly all rows, which shows as they come. Then it's asked first after all.
        .{ s ++ "two" ++ on ++ o, 1, 1, 1 },
        .{ s ++ "two" ++ on ++ "LEFT " ++ o ++ " LEFT" ++ o2 ++ " LEFT" ++ o3, 5, 1, 1 },
        .{ s ++ "two" ++ on ++ o ++ o2 ++ o3, 5, 1, 1 },
        .{ s ++ "four" ++ on ++ "LEFT " ++ o ++ " LEFT" ++ o2 ++ " LEFT" ++ o3, 5, 1, 1 },
    }) |case| {
        const sql, const others, const taken, const changes = case;
        errdefer std.debug.print("{s}\n", .{sql});
        var dir: files.Files = try .init(&big, sql);
        defer dir.deinit();
        const planned = try run(a, dir.sql, .{ .scan_all = true });
        _ = drive.reordered.swap(0, .monotonic);
        _ = drive.changed.swap(0, .monotonic);
        const got = try run(a, dir.sql, .{});
        try t.expectEqualStrings(planned.rows, got.rows);
        try t.expectEqual(others, got.orders);
        try t.expectEqual(taken, drive.reordered.load(.monotonic));
        try t.expectEqual(changes, drive.changed.load(.monotonic));
    }
}

test "orders: an attempt that leaves out groups by HAVING has the same ones as the one after it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ids = try a.alloc(i64, 100_000);
    const pairs = try a.alloc(i64, ids.len);
    const few = try a.alloc(i64, 1000);
    for (ids, pairs, 0..) |*id, *pair, i| {
        id.* = @intCast(i + 1);
        pair.* = @intCast(i / 2 + 1);
    }
    for (few, 0..) |*key, i| key.* = 1 + 5000 * @as(i64, @intCast(i % 4));
    const sql = "SELECT count(*) AS n, sum(m.v) AS s FROM $l JOIN (SELECT DISTINCT k, v FROM $m) m ON m.k = l.k " ++
        "JOIN (SELECT DISTINCT k, v FROM $o) o ON o.k = l.v WHERE l.k IN (SELECT k FROM $p GROUP BY k HAVING sum(v) > 5)";
    var dir: files.Files = try .init(&.{
        .{ .name = "l", .k = ids[0..20_000], .v = ids[0..20_000] },
        .{ .name = "m", .k = few, .v = ids[0..few.len] },
        .{ .name = "o", .k = ids[0..15_000], .v = ids[0..15_000] },
        .{ .name = "p", .k = pairs, .v = ids },
    }, sql);
    defer dir.deinit();
    var q: query.Query = undefined;
    try q.init(t.allocator, dir.sql, .{ .workers = 4 }, null, null);
    defer q.deinit();
    const at = for (q.plan.attempts, 0..) |attempt, i| {
        const leaves_out = for (attempt.steps) |step| {
            if (step.op == .group and step.op.group.having != null) break true;
        } else false;
        if (leaves_out) break i;
    } else return error.TestUnexpectedResult;
    var most: usize = 0;
    try t.expect(sameButHaving(&q.plan.attempts[at], &q.plan.attempts[at + 1]));
    for (q.plan.attempts[at].phases) |phase| for (phase.arms) |its| {
        most = @max(most, its.instead.len);
    };
    try t.expect(most > 0);
    const planned = try run(a, dir.sql, .{ .scan_all = true });
    for ([_]usize{ 1, 4 }) |workers| {
        _ = drive.reordered.swap(0, .monotonic);
        try t.expectEqualStrings(planned.rows, (try run(a, dir.sql, .{ .workers = workers })).rows);
        try t.expect(drive.reordered.load(.monotonic) > 0);
    }
}

test "orders: a worker goes over to what is cheapest for the rows that come" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ids = try a.alloc(i64, 60_000);
    for (ids, 1..) |*id, i| id.* = @intCast(i);
    const tens = try a.alloc(i64, 40);
    for (tens, 0..) |*key, i| key.* = 1 + @as(i64, @intCast(i % 10));
    // The footer says how few keys `s` has, so it's planned last there. Of those that are worked out nobody knows until
    // they are held. If it had a WHERE, the read would ask for them, and no other row would get as far as the joins.
    const known = "$l JOIN (SELECT DISTINCT k, v FROM $s) m ON m.k = l.k ";
    const l = "$l JOIN (SELECT DISTINCT k % 100 AS k, v FROM $s) m ON m.k = l.k ";
    const o = "JOIN (SELECT DISTINCT k, v FROM $o) o ON o.k = l.v ";
    // Which of the rows find someone in `s`, and how often one worker goes over to another order. It begins with `s` last.
    for ([_]struct { usize, usize, usize }{
        .{ 0, 60_000, 0 },
        .{ 0, 100, 1 },
        .{ 59_900, 60_000, 1 },
        .{ 30_000, 60_000, 2 },
        .{ 0, 30_000, 1 },
        .{ 20_000, 40_000, 3 },
    }) |case| {
        const from, const to, const changes = case;
        const keys = try a.alloc(i64, ids.len);
        // Each row group has some, or the read would leave it out.
        for (keys, 0..) |*key, i| key.* = if (i >= from and i < to or i % 500 == 0) 1 + @as(i64, @intCast(i % 10)) else 1000 + @as(i64, @intCast(i));
        for ([_][]const u8{
            "SELECT l.v, m.v AS mv, o.v AS ov FROM " ++ l ++ o,
            "SELECT l.v, m.v AS mv, o.v AS ov FROM " ++ known ++ o,
            "SELECT l.v, m.v AS mv, o.v AS ov FROM " ++ l ++ "LEFT " ++ o ++ "WHERE l.v % 7 < 5",
            "SELECT count(*) AS n, sum(m.v / 3.0) AS s, avg(o.v * 1.1) AS x FROM " ++ l ++ o,
            "SELECT l.v % 1000 AS g, sum(m.v / 3.0) AS s FROM " ++ l ++ o ++ "GROUP BY l.v % 1000",
            "SELECT m.v AS mv, l.v FROM " ++ l ++ o ++ "ORDER BY m.v LIMIT 500",
        }, 0..) |sql, n| {
            errdefer std.debug.print("{d} to {d}: {s}\n", .{ from, to, sql });
            var dir: files.Files = try .init(&.{
                .{ .name = "l", .k = keys, .v = ids },
                .{ .name = "s", .k = tens, .v = ids[0..tens.len] },
                .{ .name = "o", .k = ids[0..55_000], .v = ids[0..55_000] },
            }, sql);
            defer dir.deinit();
            const want = try run(a, dir.sql, .{ .scan_all = true });
            for ([_]usize{ 1, 3, 16 }) |workers| for ([_]?usize{ null, 24 << 20 }) |memory| {
                _ = drive.changed.swap(0, .monotonic);
                const got = try run(a, dir.sql, .{ .workers = workers, .memory = memory });
                try t.expectEqualStrings(want.rows, got.rows);
                if (n > 1 or workers > 1 or memory != null) continue;
                try t.expectEqual(changes, drive.changed.load(.monotonic));
            };
        }
    }
}

test "orders: nobody goes back and forth between tables that depend on each other" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ids = try a.alloc(i64, 400_000);
    const keys = try a.alloc(i64, ids.len);
    // A row in ten finds 240 in `m`, but hardly any of those that `w` lets through. Seen from behind `w`, `m` drops all.
    for (ids, keys, 1..) |*id, *key, i| {
        id.* = @intCast(i);
        key.* = if (i % 10 == 4) 1 + @as(i64, @intCast(i / 10 % 10)) else 1000 + @as(i64, @intCast(i));
    }
    const many = try a.alloc(i64, 2400);
    for (many, 0..) |*key, i| key.* = 1 + @as(i64, @intCast(i % 10));
    var some: std.ArrayList(i64) = .empty;
    for (ids) |id| if (@mod(id, 25) == 0 or @mod(id, 5000) == 4) try some.append(a, id);
    for ([_][]const u8{
        "SELECT l.v, m.v AS mv, w.v AS wv",
        "SELECT count(*) AS n, sum(m.v / 3.0) AS s",
    }) |select| {
        const sql = try std.mem.concat(a, u8, &.{
            select, " FROM $l JOIN (SELECT DISTINCT k % 100 AS k, v FROM $m) m ON m.k = l.k JOIN (SELECT DISTINCT k, v FROM $w) w ON w.k = l.v",
        });
        var dir: files.Files = try .init(&.{
            .{ .name = "l", .k = keys, .v = ids },
            .{ .name = "m", .k = many, .v = ids[0..many.len] },
            .{ .name = "w", .k = some.items, .v = ids[0..some.items.len] },
        }, sql);
        defer dir.deinit();
        const want = try run(a, dir.sql, .{ .scan_all = true });
        for ([_]usize{ 1, 4 }) |workers| {
            _ = drive.changed.swap(0, .monotonic);
            const got = try run(a, dir.sql, .{ .workers = workers });
            try t.expectEqualStrings(want.rows, got.rows);
            // If the loss didn't have to be earned back first, it would go over 10 times.
            if (workers == 1) try t.expectEqual(4, drive.changed.load(.monotonic));
        }
    }
}

test "orders: a query that fails does so in every order" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // `l` has a row with 6, and it finds nobody in `m`. Others with 2 do.
    for ([_][]const u8{
        "SELECT l.v, m.v AS mv FROM $l JOIN $m ON m.k = l.k JOIN $o ON o.k = 10 // (l.v - 2)",
        "SELECT l.v, m.v AS mv FROM $l JOIN $m ON m.k = l.k JOIN $o ON o.k = 10 // (l.v - 6)",
        "SELECT l.v, 10 // (m.v - 3) AS x FROM $l JOIN $m ON m.k = l.k JOIN $o ON o.k = l.v",
        "SELECT x.b FROM (SELECT l.v AS b, 10 // (m.v - 2) AS x FROM $l JOIN $m ON m.k = l.k) x JOIN $o ON o.k = x.b WHERE x.x < 9",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        var dir: files.Files = try .init(&tables, sql);
        defer dir.deinit();
        const want = run(a, dir.sql, .{ .scan_all = true });
        for ([_]?usize{ null, 0, 1 }) |order| for ([_]usize{ 1, 3 }) |workers| {
            const got = run(a, dir.sql, .{ .order = order, .workers = workers });
            if (want) |rows| {
                try t.expectEqualStrings(rows.rows, (try got).rows);
            } else |failure| try t.expectError(failure, got);
        };
    }
}
