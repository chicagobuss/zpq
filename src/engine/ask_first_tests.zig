//! A join holds the rows of its other side. If a join further out is about to drop some of them, its table is asked
//! first, and those are never held. The same goes for one further in that goes by the same key. The answer is the one
//! that `--scan-all` gives, which asks nobody first.

const std = @import("std");
const c = @import("contract.zig");
const counts = @import("read/counts.zig");
const claim = @import("read/best_tests.zig").claim;
const files = @import("join_order_tests.zig");
const query = @import("query.zig");
const t = std.testing;

const How = struct {
    workers: usize = 1,
    memory: ?usize = null,
    scan_all: bool = false,
    /// What the footer of the file with this name says of a column.
    lies: ?struct { file: u8, column: usize, claims: []const [2]i64 } = null,
    /// Only this one of the ways to answer, as if all others had failed.
    only: ?usize = null,
    gpa: std.mem.Allocator = t.allocator,
};

const Ran = struct { rows: []const u8, asks: usize, ways: usize, reads_again: bool };

/// The rows, and how many tables are asked by others before their rows are held.
fn run(a: std.mem.Allocator, sql: []const u8, how: How) !Ran {
    var q: query.Query = undefined;
    try q.init(how.gpa, sql, .{
        .workers = how.workers,
        .all_workers = true,
        .memory = how.memory,
        .scan_all = how.scan_all,
    }, null, null);
    defer q.deinit();
    if (how.lies) |lie| for (q.bound.sources) |source| if (std.fs.path.basename(source.paths[0])[0] == lie.file) {
        try claim(null, q.arena.allocator(), source, lie.column, lie.claims);
    };
    const ways = q.plan.attempts.len;
    var reads_again = false;
    for (q.plan.attempts) |one| reads_again = reads_again or one.reads_again;
    if (how.only) |n| {
        const one = try q.arena.allocator().dupe(c.Attempt, q.plan.attempts[n..][0..1]);
        one[0].edges = &.{};
        q.plan.attempts = one;
    }
    var asks: usize = 0;
    const attempt = q.plan.attempts[0];
    for (attempt.phases) |phase| if (attempt.steps[phase.into.index()].op == .build) for (phase.arms) |arm| {
        for (arm.steps) |id| {
            const op = attempt.steps[id.index()].op;
            if (op != .probe or op.probe.does != .keep) continue;
            asks += @intFromBool(attempt.steps[op.probe.held().index()].op == .build);
        }
    };
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(how.gpa, sink.sink());
    return .{ .rows = out.written(), .asks = asks, .ways = ways, .reads_again = reads_again };
}

/// `l` is read, `o` is held, and `c` says which rows of `o` are of use. Every key is there twice somewhere, in no order,
/// and 0 is NULL. Those of `c` are so far apart that they are looked up by their hash.
const far = 1 << 40;
const tables = [_]files.Table{
    .{
        .name = "l",
        .k = &.{ 1, 2, 3, 4, 5, 6, 0, 3, 2, 1, 9, 6, 0 },
        .v = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13 },
    },
    .{
        .name = "o",
        .k = &.{ 5 * far, 7, 0, 3 * far, 7, 5 * far, 8, 5 * far, 0 },
        .v = &.{ 1, 2, 3, 3, 4, 5, 6, 1, 1 },
    },
    .{ .name = "c", .k = &.{ 8, 5 * far, 0, 7, 5 * far, 3 * far }, .v = &.{ 2, 1, 1, 1, 1, 2 } },
    .{ .name = "z", .k = &.{ 0, 0, 0, 0, 0, 0, 0 }, .v = &.{ 1, 2, 3, 4, 5, 6, 7 } },
    .{ .name = "m", .k = &.{ 20, 20, 20, 20, 20 }, .v = &.{ 3, 4, 5, 6, 7 } },
};

test "ask first: whoever is about to drop a held row is asked before it is held" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const o = " FROM $l JOIN $o ON l.k = o.v ";
    const oc = o ++ "JOIN $c ON c.k = o.k ";
    const mo = " FROM $l JOIN $m ON m.v = l.k JOIN $o ";
    for ([_]struct { []const u8, usize }{
        .{ "SELECT l.v, o.k, c.v AS w" ++ oc ++ "WHERE c.v = 1", 1 },
        .{ "SELECT l.v, o.k" ++ oc ++ "WHERE c.v = 1 LIMIT 3", 1 },
        .{ "SELECT count(*) AS n, sum(l.v) AS s" ++ oc ++ "WHERE c.v = 1", 1 },
        .{ "SELECT l.v" ++ oc ++ "WHERE c.v > 5", 1 }, // none is left
        .{ "SELECT l.v, o.k" ++ oc ++ "AND c.v < l.v WHERE c.v = 1", 1 },
        // Two keys: `b` has rows for each pair of them.
        .{ "SELECT l.v, o.k FROM $l JOIN (SELECT k, v, v % 2 AS odd FROM $o) o ON l.k = o.v " ++
            "JOIN (SELECT k, v FROM $c WHERE v = 1) b ON b.k = o.k AND b.v = o.odd", 1 },
        // Where `o.v` is joined with `l.k`, that is the one asked for, and it is the same. Other columns of `l` aren't.
        .{ "SELECT l.v, o.k" ++ o ++ "JOIN (SELECT k, v FROM $c WHERE v = 1) b ON b.k = o.k AND b.v = o.v", 1 },
        .{ "SELECT l.v, o.k" ++ o ++ "JOIN $c ON c.k = o.k AND c.v = l.v WHERE c.v = 1", 0 },
        // Each asks the one that it is joined with.
        .{ "SELECT l.v, o.k, e.v AS w" ++ oc ++ "JOIN (SELECT * FROM $l) e ON e.k = c.v WHERE e.v < 3", 2 },
        // `e` goes by the same key as `o` and could ask it, if `o` came first. But then `c` would have to be before both,
        // since `o` asks that, and it can't be if its condition can fail. `m` has the key of `o` too.
        .{ "SELECT l.v, o.k, e.v AS w" ++ oc ++ "JOIN (SELECT * FROM $l) e ON e.k = l.k WHERE c.v = 1", 2 },
        .{ "SELECT l.v, o.k, e.v AS w" ++ oc ++ "JOIN (SELECT * FROM $l) e ON e.k = l.k WHERE c.v = 1 AND o.v > 0", 2 },
        .{ "SELECT l.v, o.k, e.v AS w" ++ o ++ "JOIN (SELECT * FROM $c WHERE v % 2 = 1) b ON b.k = o.k " ++
            "JOIN (SELECT * FROM $l) e ON e.k = l.k", 1 },
        .{ "SELECT l.v, o.k, e.v AS w" ++ o ++ "JOIN (SELECT * FROM $c WHERE v % 2 = 1) b ON b.k = o.k " ++
            "JOIN $m ON m.v = o.v JOIN (SELECT * FROM $l) e ON e.k = l.k WHERE m.k = 20 AND o.v > 0", 2 },
        // A table with all rows of its file isn't asked, nor is one asked that is read.
        .{ "SELECT l.v, o.k" ++ oc, 0 },
        .{ "SELECT l.v" ++ o ++ "JOIN $c ON c.v = l.v WHERE c.v = 1", 0 },
        // NOT IN and NOT EXISTS keep what isn't there.
        .{ "SELECT l.v, o.k" ++ oc ++ "WHERE c.v = 1 AND o.v NOT IN (SELECT v FROM $c)", 1 },
        .{ "SELECT l.v, o.k" ++ oc ++ "WHERE c.v = 1 AND o.k NOT IN (SELECT k FROM $c)", 1 },
        .{ "SELECT l.v, o.k" ++ o ++ "WHERE o.k NOT IN (SELECT k FROM $c WHERE k < 8)", 0 },
        .{ "SELECT l.v, o.k" ++ o ++ "WHERE NOT EXISTS (SELECT 1 FROM $c WHERE c.k = o.k AND c.v = 1)", 0 },
        // What EXISTS asks with more than a key is a table too.
        .{ "SELECT l.v, o.k" ++ o ++ "WHERE EXISTS (SELECT 1 FROM $c WHERE c.k = o.k AND c.v = 1 AND c.v < l.v)", 1 },
        // A LEFT JOIN between the two, and one further out, where `FROM` has them the other way round too.
        .{ "SELECT x.v, x.k, x.w FROM (SELECT l.v, o.k, e.v AS w" ++ o ++ "LEFT JOIN (SELECT * FROM $l) e ON e.k = o.v) x " ++
            "JOIN $c ON c.k = x.k WHERE c.v = 1", 1 },
        .{ "SELECT l.v, o.k, e.v AS w" ++ o ++ "LEFT JOIN (SELECT * FROM $l) e ON e.k = o.v JOIN $c ON c.k = o.k WHERE c.v = 1", 1 },
        .{ "SELECT l.v, o.k, e.v AS w" ++ oc ++ "LEFT JOIN (SELECT * FROM $l WHERE v < 5) e ON e.k = o.v WHERE c.v = 1", 1 },
        // A row of `l` would lose its partner and go on with NULL.
        .{ "SELECT l.v, o.k FROM $l LEFT JOIN $o ON l.k = o.v LEFT JOIN $c ON c.k = o.k AND c.v = 1", 0 },
        .{ "SELECT l.v, o.k, c.v AS w" ++ o ++ "LEFT JOIN $c ON c.k = o.k AND c.v = 1", 0 },
        // Nothing is left of `c`, and all rows of the others stay.
        .{ "SELECT l.v, o.k, b.v AS w" ++ o ++ "LEFT JOIN (SELECT * FROM $c WHERE v > 5) b ON b.k = o.k", 0 },
        .{ "SELECT l.v, o.k" ++ o ++ "WHERE NOT EXISTS (SELECT 1 FROM $c WHERE c.k = o.k AND c.v > 5)", 0 },
        .{ "SELECT l.v, o.k" ++ o ++ "WHERE NOT EXISTS (SELECT 1 FROM $c WHERE c.k = o.k AND c.v > 5 AND c.v < l.v)", 0 },
        // One table for two joins, of which each needs other rows. As both go by `l.k`, the one asks the other too.
        .{ "WITH x AS (SELECT * FROM $o WHERE v > 0) SELECT l.v, x.k, y.k AS yk FROM $l JOIN x ON l.k = x.v " ++
            "JOIN x y ON l.k = y.v JOIN $c ON c.k = x.k JOIN (SELECT * FROM $c) b ON b.k = y.k WHERE c.v = 1 AND b.v = 2", 3 },
        // Several parts of one held side, each asked by itself.
        .{ "SELECT l.v, u.k FROM (SELECT * FROM $l UNION ALL SELECT * FROM $l) l " ++
            "JOIN (SELECT * FROM $o WHERE v > 1 UNION ALL SELECT * FROM $o WHERE v < 4) u ON l.k = u.v " ++
            "JOIN $c ON c.k = u.k WHERE c.v = 1", 2 },
        // The held side is a join, a grouping, and rows of which only some count.
        .{ "SELECT l.v, x.k FROM $l JOIN (SELECT o.k, o.v, count(*) AS n FROM $o GROUP BY o.k, o.v) x ON l.k = x.v " ++
            "JOIN $c ON c.k = x.k WHERE c.v = 1", 1 },
        .{ "SELECT l.v, x.k FROM $l JOIN (SELECT * FROM $o ORDER BY v, k LIMIT 4) x ON l.k = x.v JOIN $c ON c.k = x.k WHERE c.v = 1", 1 },
        // The joined rows are counted, and cut off, before `c` has a say.
        .{ "SELECT x.v, x.k FROM (SELECT l.v, o.k" ++ o ++ "LIMIT 5) x JOIN (SELECT * FROM $c WHERE v = 1) b ON b.k = x.k", 0 },
        .{ "SELECT x.n, x.k FROM (SELECT o.k, count(*) AS n" ++ o ++ "GROUP BY o.k) x JOIN (SELECT * FROM $c WHERE v = 1) b ON b.k = x.k", 0 },
        .{ "SELECT x.r, x.k FROM (SELECT o.k, row_number() OVER (ORDER BY l.v, o.v) AS r" ++ o ++
            ") x JOIN (SELECT * FROM $c WHERE v = 1) b ON b.k = x.k", 0 },
        // Others read the joined rows too, or the held ones.
        .{ "WITH x AS (SELECT l.v, o.k" ++ o ++ ") SELECT x.v, x.k, (SELECT count(*) FROM x) AS n FROM x " ++
            "JOIN (SELECT * FROM $c WHERE v = 1) b ON b.k = x.k", 0 },
        .{ "WITH x AS (SELECT k, v FROM $o WHERE v < 6) SELECT l.v, x.k, (SELECT count(*) FROM x) AS n FROM $l " ++
            "JOIN x ON l.k = x.v JOIN $c ON c.k = x.k WHERE c.v = 1", 1 },
        // `o` has all rows of its file, and `m` is joined before by the same key. It doesn't matter whose column is named.
        .{ "SELECT l.v, o.k" ++ mo ++ "ON o.v = l.k WHERE m.v < 5", 1 },
        .{ "SELECT l.v, o.k, m.v AS w" ++ mo ++ "ON o.v = m.v WHERE m.v < 5", 1 },
        .{ "SELECT x.v, o.k FROM (SELECT l.v, l.k + 0 AS other, l.k AS own FROM $l JOIN $m ON m.v = l.k WHERE m.v < 5) x " ++
            "JOIN $o ON o.v = x.own", 1 },
        .{ "SELECT l.v, o.k" ++ mo ++ "ON o.v = l.k AND o.k <> l.v WHERE m.v < 5", 1 },
        // `c` is joined after it, also by that key.
        .{ "SELECT l.v, o.k, c.k AS w" ++ o ++ "JOIN $c ON c.v = l.k WHERE c.k > 8", 1 },
        .{ "SELECT l.v, o.k, c.k AS w" ++ o ++ "JOIN $c ON c.v = o.v WHERE c.k > 8", 1 },
        // Each asks the one before it, which has asked itself. And others in between.
        .{ "SELECT l.v, o.k, e.v AS w" ++ mo ++ "ON o.v = l.k JOIN (SELECT * FROM $l) e ON e.k = l.k WHERE m.v < 5", 2 },
        .{ "SELECT l.v, o.k, e.v AS w FROM $l JOIN $m ON m.v = l.k LEFT JOIN (SELECT * FROM $l) e ON e.v = l.v " ++
            "JOIN $o ON o.v = l.k WHERE m.v < 5", 1 },
        .{ "SELECT l.v, o.k" ++ mo ++ "ON o.v = l.k WHERE m.v < 5 AND NOT EXISTS (SELECT 1 FROM $z WHERE z.v = l.v)", 1 },
        // Of two that have lost some, the one further in asks.
        .{ "SELECT l.v, o.k" ++ mo ++ "ON o.v = l.k WHERE m.v < 5 AND o.k > 7", 1 },
        // By another key, and by one that is worked out.
        .{ "SELECT l.v, o.k" ++ mo ++ "ON o.v = l.v WHERE m.v < 5", 0 },
        .{ "SELECT l.v, o.k" ++ mo ++ "ON o.v = l.k + 1 WHERE m.v < 5", 0 },
        .{ "SELECT l.v, x.k FROM $l JOIN $m ON m.v = l.k JOIN (SELECT k, v::DOUBLE AS v FROM $o) x ON x.v = l.k WHERE m.v < 5", 0 },
        // These keep all of theirs, or need no more than some have.
        .{ "SELECT l.v, o.k FROM $l LEFT JOIN (SELECT * FROM $m WHERE v < 5) b ON b.v = l.k JOIN $o ON o.v = l.k", 0 },
        .{ "SELECT x.v, o.k FROM (SELECT l.v, l.k FROM $l JOIN $m ON m.v = l.k WHERE m.v < 5 LIMIT 3) x JOIN $o ON o.v = x.k", 0 },
        // Whoever can fail isn't held before the others.
        .{ "SELECT l.v, o.k FROM $l JOIN (SELECT * FROM $m WHERE 9 // (v - 8) < -2) b ON b.v = l.k JOIN $o ON o.v = l.k", 0 },
    }) |case| {
        const text, const asks = case;
        errdefer std.debug.print("{s}\n", .{text});
        var dir: files.Files = try .init(&tables, text);
        defer dir.deinit();
        const want = try run(a, dir.sql, .{ .scan_all = true });
        try t.expectEqual(0, want.asks);
        for ([_]usize{ 1, 3, 16 }) |workers| for ([_]?usize{ null, 8 << 20 }) |memory| {
            const got = try run(a, dir.sql, .{ .workers = workers, .memory = memory });
            try t.expectEqualStrings(want.rows, got.rows);
            try t.expectEqual(asks, got.asks);
        };
    }
}

test "ask first: whether a query fails doesn't go by who is asked first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The division fails where `o.v` is 6, and `c` has no row for that one.
    const o = " FROM $l JOIN $o ON l.k = o.v ";
    const c_ = "JOIN $c ON c.k = o.k ";
    const some = "WHERE c.v = 1";
    const failed = "$c ON l.k = 1 // (c.v - 2) ";
    const late = "(SELECT * FROM $o WHERE v > 4) o ";
    for ([_]struct { []const u8, ?usize }{
        // On the way from there to here.
        .{ "SELECT x.v FROM (SELECT l.v, o.k" ++ o ++ "LEFT JOIN (SELECT * FROM $l) e ON e.k = o.v AND 1 // (o.v - 6) < e.v) x " ++
            "JOIN $c ON c.k = x.k " ++ some, null },
        .{ "SELECT x.w FROM (SELECT 1 // (o.v - 6) AS w, o.k" ++ o ++ ") x JOIN $c ON c.k = x.k " ++ some, null },
        // In the key itself. Then there is another form of the query too, and none asks.
        .{ "SELECT l.v FROM $l JOIN $o ON l.k = o.v + 1 // (o.v - 6) JOIN $c ON c.k = o.k " ++ some, null },
        // The other side of a join has failed, and whoever gets there hears of it. What comes later may leave nobody out
        // before that, though `m` or `o` has a partner for none of them.
        .{ "SELECT l.v FROM $l JOIN " ++ failed ++ "JOIN $m ON m.k = l.k WHERE m.v > 4", null },
        .{ "SELECT l.v FROM $l LEFT JOIN " ++ failed ++ "JOIN $m ON m.k = l.k WHERE m.v > 4", null },
        .{ "SELECT l.v FROM $l JOIN " ++ failed ++
            "WHERE EXISTS (SELECT 1 FROM $o WHERE o.k = l.k AND o.v = l.v)", null },
        .{ "SELECT l.v FROM $l LEFT JOIN " ++ failed ++ "WHERE l.k IN (SELECT k FROM $o WHERE v > 4)", null },
        // Each row has at most one partner in `o`, so that is joined first, and then nobody gets there.
        .{ "SELECT l.v FROM $l JOIN " ++ failed ++ "JOIN " ++ late ++ "ON o.k = l.k AND o.v = l.v", 0 },
        .{ "SELECT l.v FROM $l LEFT JOIN " ++ failed ++ "JOIN $o ON o.k = l.k WHERE o.v > 4", 0 },
        // Rows without a key hear of it as well, also where there are no others.
        .{ "SELECT z.v FROM $z JOIN $c ON z.k = 1 // (c.v - 2)", null },
        .{ "SELECT z.v FROM $z WHERE EXISTS (SELECT 1 FROM $c WHERE z.k = 1 // (c.v - 2))", null },
        // Before the row is held it has failed all the same.
        .{ "SELECT l.v FROM $l JOIN (SELECT * FROM $o WHERE 1 // (v - 6) < 9) o ON l.k = o.v " ++ c_ ++ some, null },
        // After `c` nobody comes to that row. A condition of an inner join that can fail comes after all of them.
        .{ "SELECT l.v" ++ o ++ "AND 1 // (o.v - 6) < l.v " ++ c_ ++ some, 1 },
        .{ "SELECT 1 // (o.v - 6) AS w, l.v" ++ o ++ c_ ++ some, 1 },
        .{ "SELECT l.v" ++ o ++ c_ ++ "AND 1 // (o.v - 6) < c.v " ++ some, 1 },
    }) |case| {
        const text, const asks = case;
        errdefer std.debug.print("{s}\n", .{text});
        var dir: files.Files = try .init(&tables, text);
        defer dir.deinit();
        const want = run(a, dir.sql, .{ .scan_all = true });
        for ([_]usize{ 1, 3, 16 }) |workers| for ([_]?usize{ null, 8 << 20 }) |memory| {
            const got = run(a, dir.sql, .{ .workers = workers, .memory = memory });
            if (asks) |n| {
                try t.expectEqualStrings((try want).rows, (try got).rows);
                try t.expectEqual(n, (try got).asks);
            } else {
                try t.expectError(error.DivisionByZero, want);
                try t.expectError(error.DivisionByZero, got);
            }
        };
    }
}

/// `o` has three row groups of 1000 rows, and of its customers every seventh is in `c` with a 3.
fn many(a: std.mem.Allocator) ![3]files.Table {
    const n = 3000;
    const k = try a.alloc(i64, n);
    const v = try a.alloc(i64, n);
    for (k, v, 1..) |*key, *value, i| {
        key.* = if (i % 13 == 0) 0 else @intCast(1 + i * 7919 % 700);
        value.* = @intCast(i);
    }
    const lk = try a.alloc(i64, 2 * n);
    const lv = try a.alloc(i64, 2 * n);
    for (lk, lv, 0..) |*key, *value, i| {
        key.* = @intCast(1 + i * 31 % (n + 100));
        value.* = @intCast(i);
    }
    const ck = try a.alloc(i64, 700);
    const cv = try a.alloc(i64, 700);
    for (ck, cv, 1..) |*key, *value, i| {
        key.* = @intCast(i);
        value.* = @intCast(i % 7);
    }
    return .{ .{ .name = "l", .k = lk, .v = lv }, .{ .name = "o", .k = k, .v = v }, .{ .name = "c", .k = ck, .v = cv } };
}

test "ask first: the rows are asked while they are read, and no footer is" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try many(a);
    var dir: files.Files = try .init(&all, "SELECT l.v, o.v AS w FROM $l JOIN $o ON l.k = o.v JOIN $c ON c.k = o.k WHERE c.v = 3");
    defer dir.deinit();
    var want: std.Io.Writer.Allocating = .init(a);
    for (all[0].k, all[0].v) |k, v| {
        if (k > all[1].k.len) continue;
        const customer = all[1].k[@intCast(k - 1)];
        if (@mod(customer, 7) == 3) try want.writer.print("{{\"v\":{d},\"w\":{d}}}\n", .{ v, k });
    }
    for ([_]usize{ 1, 16 }) |workers| {
        _ = counts.take(.keys_asked);
        const got = try run(a, dir.sql, .{ .workers = workers });
        try t.expectEqualStrings(want.written(), got.rows);
        try t.expectEqual(1, got.asks);
        // One tile in each row group of `o`. The keys of `o` are for the join, which comes right after the read of `l`.
        try t.expectEqual(3, counts.take(.keys_asked));
        // `c` would be nowhere near the keys of `o`, if anyone asked its footer for them.
        const nowhere: [3][2]i64 = @splat(.{ 100_000, 200_000 });
        const unbelieved = try run(a, dir.sql, .{ .workers = workers, .lies = .{ .file = 'o', .column = 0, .claims = &nowhere } });
        try t.expectEqualStrings(want.written(), unbelieved.rows);
    }
}

// `last_rows_tests.zig` compares the form that reads a table again for the last rows with the usual one.
test "ask first: every way to answer a query holds the same, so all of them believe a footer alike" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try many(a);
    // Among the keys of `o` is 9, and its customer isn't in `c`. So a row group of `l` that says it has no other key is
    // read if all of `o` is held, and passed over if `c` was asked first. It has many others.
    try t.expect(@mod(all[1].k[8], 7) != 3);
    const nines: [6][2]i64 = @splat(.{ 9, 9 });
    var again: usize = 0;
    for ([_][]const u8{
        "SELECT l.v, o.v AS w FROM $l JOIN $o ON l.k = o.v JOIN $c ON c.k = o.k WHERE c.v = 3",
        "SELECT o.v AS w, o.k, count(*) AS n, sum(l.v) AS s FROM $l JOIN $o ON l.k = o.v JOIN $c ON c.k = o.k WHERE c.v = 3 " ++
            "GROUP BY o.v, o.k ORDER BY s DESC, w LIMIT 10",
        "SELECT o.v AS w, c.k, c.v AS x, sum(l.v) AS s FROM $l JOIN $o ON l.k = o.v JOIN $c ON c.k = o.k WHERE c.v = 3 " ++
            "GROUP BY o.v, c.k, c.v ORDER BY s DESC, w LIMIT 10",
        "SELECT o.v AS w, c.k, c.v AS x, l.v FROM $l JOIN $o ON l.k = o.v JOIN $c ON c.k = o.k WHERE c.v = 3 ORDER BY l.v DESC LIMIT 10",
        // `x` is held for both, or read twice where there is no room for that. As it has all rows of its file, nobody asks it.
        "WITH x AS (SELECT k, v FROM $c) SELECT l.v, x.v AS w, (SELECT max(v) FROM x) AS m FROM $l JOIN $o ON l.k = o.v " ++
            "JOIN x ON x.k = o.k",
        "WITH x AS (SELECT k, v FROM $c WHERE v = 3) SELECT l.v, x.v AS w, (SELECT max(v) FROM x) AS m FROM $l JOIN $o ON l.k = o.v " ++
            "JOIN x ON x.k = o.k",
        // `o` asks `c`, which is joined before it.
        "SELECT l.v, o.k, c.v AS x FROM $l JOIN $c ON c.k = l.k JOIN $o ON o.v = l.k WHERE c.v = 3",
    }, 0..) |text, i| {
        errdefer std.debug.print("{s}\n", .{text});
        var dir: files.Files = try .init(&all, text);
        defer dir.deinit();
        const truth = try run(a, dir.sql, .{ .scan_all = true });
        const lied: How = .{ .memory = 64 << 20, .lies = .{ .file = 'l', .column = 0, .claims = &nines } };
        const first = try run(a, dir.sql, lied);
        again += @intFromBool(first.reads_again);
        try t.expectEqual(i != 4, first.asks > 0);
        try t.expectEqual(i != 4, !std.mem.eql(u8, truth.rows, first.rows));
        for ([_]usize{ 1, 16 }) |workers| for (0..first.ways) |n| {
            errdefer std.debug.print("way {d} of {d}, {d} workers\n", .{ n, first.ways, workers });
            var how = lied;
            how.workers = workers;
            how.only = n;
            const got = try run(a, dir.sql, how);
            try t.expectEqualStrings(first.rows, got.rows);
            try t.expectEqual(first.asks, got.asks);
            how.lies.?.file = '-';
            try t.expectEqualStrings(truth.rows, (try run(a, dir.sql, how)).rows);
            how.lies.?.file = 'l';
            how.scan_all = true;
            how.only = null;
            try t.expectEqualStrings(truth.rows, (try run(a, dir.sql, how)).rows);
        };
    }
    try t.expect(again > 0);
}

test "ask first: too little memory is an error wherever it runs out, or the answer is there" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = try many(a);
    var dir: files.Files = try .init(&all, "SELECT l.v, o.v AS w FROM $l JOIN $o ON l.k = o.v JOIN $c ON c.k = o.k WHERE c.v = 3");
    defer dir.deinit();
    const want = try run(a, dir.sql, .{});
    // The smallest limit, to 16 KiB.
    var few: usize = 0;
    var enough: usize = 8 << 20;
    while (enough - few > 16 << 10) {
        const limit = (few + enough) / 2;
        if (run(a, dir.sql, .{ .memory = limit })) |got| {
            try t.expectEqualStrings(want.rows, got.rows);
            enough = limit;
        } else |err| {
            try t.expect(err == error.ExceededMemoryBudget or err == error.OutOfMemory);
            few = limit;
        }
    }
    for ([_]usize{ 1, 3 }) |workers| {
        var at: usize = 0;
        while (true) : (at += 1 + at / 8) {
            var refusing: std.testing.FailingAllocator = .init(t.allocator, .{ .fail_index = at });
            if (run(a, dir.sql, .{ .memory = enough, .workers = workers, .gpa = refusing.allocator() })) |got| {
                try t.expectEqualStrings(want.rows, got.rows);
                if (!refusing.has_induced_failure) break;
            } else |err| try t.expect(err == error.ExceededMemoryBudget or err == error.OutOfMemory);
        }
    }
}
