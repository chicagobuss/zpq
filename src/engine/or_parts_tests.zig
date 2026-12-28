//! An OR about the rows of two tables says something of each one alone, if every branch does. That is asked before the
//! join, and all of it afterwards. The answer is that of the same condition in a CASE, which nobody takes apart.

const std = @import("std");
const files = @import("join_order_tests.zig");
const metadata = @import("../core/parquet/metadata.zig");
const query = @import("query.zig");
const thrift = @import("../core/thrift.zig");
const t = std.testing;

const Ran = struct { rows: []const u8, asked: usize };

/// The rows, and how many tables of the query are asked a condition before anything else becomes of their rows.
fn run(a: std.mem.Allocator, sql: []const u8, workers: usize, scan_all: bool) !Ran {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }, null, null);
    defer q.deinit();
    var asked: usize = 0;
    for (q.bound.relations) |relation| {
        if (relation.does != .rows or relation.does.rows.filter == null) continue;
        asked += @intFromBool(q.bound.relations[relation.inputs[0].index()].does == .source);
    }
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return .{ .rows = out.written(), .asked = asked };
}

test "or: what it says of one table is asked before the join, and the rows are the same" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // 0 is NULL. Every key is there more than once.
    const tables = [_]files.Table{
        .{
            .name = "l",
            .k = &.{ 1, 2, 3, 4, 0, 1, 2, 3, 0, 4 },
            .v = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 },
            .s = &.{ "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9", "v10" },
        },
        .{
            .name = "o",
            .k = &.{ 4, 3, 2, 1, 0, 1, 2 },
            .v = &.{ 1, 2, 3, 4, 1, 2, 3 },
            .s = &.{ "v1", "v2", "v3", "v4", "v1", "v2", "v3" },
        },
        .{ .name = "p", .k = &.{ 1, 2, 0, 3, 3 }, .v = &.{ 1, 2, 3, 4, 3 } },
    };
    const lo = "SELECT l.v, o.v AS w FROM $l JOIN $o ON l.k = o.k WHERE ";
    const left = "SELECT l.v, o.v AS w FROM $l LEFT JOIN $o ON l.k = o.k WHERE ";
    const lop = "SELECT l.v, o.v AS w, p.v AS x FROM $l JOIN $o ON l.k = o.k JOIN $p ON p.v = o.v WHERE ";
    for ([_]struct { []const u8, []const u8, usize }{
        .{ lo, "l.v < 4 AND o.v = 4 OR l.v > 7 AND o.v = 2", 2 },
        .{ lo, "(l.v < 4 AND o.v = 4) OR (l.v > 7 AND (o.v = 2 OR o.v = 3) AND l.v > o.v)", 2 },
        // The sum could be too large for its type, so all of it waits for the rows of the join.
        .{ lo, "(l.v < 4 AND o.v = 4) OR (l.v > 7 AND (o.v = 2 OR o.v = 3) AND l.v < o.v + 6)", 0 },
        // A branch without a word about `o`, or one that is about both alone.
        .{ lo, "l.v < 4 AND o.v = 4 OR l.v > 7", 1 },
        .{ lo, "l.v < 4 AND o.v = 4 OR l.v = o.v", 0 },
        .{ lo, "l.v < 4 OR o.v = 4", 0 },
        // Two branches that say the same of one table.
        .{ lo, "l.v < 4 AND o.v = 4 OR l.v < 4 AND o.v = 3 OR l.v > 7 AND o.v = 2", 2 },
        // NULL is neither true nor false.
        .{ lo, "l.k > 1 AND o.v = 2 OR l.k IS NULL AND o.v = 1", 2 },
        // A NOT stays in one piece, and this one is about both.
        .{ lo, "NOT (l.v > 3 OR o.v <> 4) OR l.v = 8 AND o.v = 2", 0 },
        // Of three tables, each branch with two of them or with all.
        .{ lop, "l.v < 4 AND p.v = 4 OR l.v > 5 AND p.v = 2", 2 },
        .{ lop, "l.v < 4 AND p.v = 4 AND o.k = 1 OR l.v > 5 AND p.v = 2 AND o.k = 3", 3 },
        .{ lop, "l.v < 4 AND p.v = 4 AND o.k = 1 OR l.v > 5 AND p.v = 2", 2 },
        // `l` is the largest table, so its texts are searched once the other conditions have been asked, unless all
        // that this says of `l` reads one column.
        .{ lo, "l.k < 4 AND o.v = 4 OR l.s LIKE '%8%' AND o.v = 2", 1 },
        .{ lo, "l.k < 4 AND o.v = 4 OR l.k > 2 AND l.s LIKE '%8%' AND o.v = 2", 2 },
        .{ lo, "l.s LIKE '%1%' AND o.v = 4 OR l.s LIKE '%8%' AND o.v = 2", 2 },
        .{ lo, "l.k < 4 AND o.k = 1 OR l.v = 8 AND o.s LIKE '%2%'", 2 },
        .{ lop, "l.k < 4 AND p.v = 4 AND o.k = 1 OR l.s LIKE '%6%' AND p.v = 2 AND o.k = 2", 2 },
        // A row of `l` without a partner has NULL for `o`. Those of `o` all have to be there to see which ones have none.
        .{ left, "l.v < 4 AND o.v = 4 OR l.v > 4 AND o.v IS NULL", 1 },
        .{ left, "l.v < 4 AND o.v IS NULL OR l.v > 4 AND o.v IS NULL", 1 },
    }) |case| {
        const from, const condition, const asked = case;
        const whole = try std.fmt.allocPrint(a, "{s}CASE WHEN {s} THEN 1 ELSE 0 END = 1", .{ from, condition });
        const sql = try std.fmt.allocPrint(a, "{s}{s}", .{ from, condition });
        errdefer std.debug.print("{s}\n", .{sql});
        var other: files.Files = try .init(&tables, whole);
        defer other.deinit();
        var dir: files.Files = try .init(&tables, sql);
        defer dir.deinit();
        const want = try run(a, other.sql, 1, true);
        try t.expectEqual(0, want.asked);
        try t.expect(want.rows.len > 0);
        for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ false, true }) |scan_all| {
            const got = try run(a, dir.sql, workers, scan_all);
            try t.expectEqualStrings(want.rows, got.rows);
            try t.expectEqual(asked, got.asked);
        };
    }
}

test "or: a key that fails still sees every row" {
    const l: files.Table = .{ .name = "l", .k = &.{ 1, 2, 3 }, .v = &.{ 1, 2, 3 } };
    const o: files.Table = .{ .name = "o", .k = &.{ 1, 2, 3 }, .v = &.{ 1, 2, 3 } };
    // The key fails for the third row of `l`, which no branch lets through.
    const sql = "SELECT l.v FROM $l JOIN $o ON 6 // (l.v - 3) = -o.k WHERE l.v = 1 AND o.v = 3 OR l.v = 2 AND o.v = 1";
    try files.expectFailure(&.{ l, o }, sql, error.DivisionByZero);
}

test "or: whether a query fails doesn't go by how many rows a footer says there are" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The third row of `l` has no partner, and nothing can be divided by its `v - 3`. Each key of `o` comes twice, so a
    // join with `p` goes first.
    const tables = [_]files.Table{
        .{ .name = "l", .k = &.{ 1, 2, 9, 1, 9 }, .v = &.{ 1, 2, 3, 4, 5 }, .s = &.{ "a", "b", "c", "a8", "e" } },
        .{ .name = "o", .k = &.{ 1, 2, 1, 2 }, .v = &.{ 4, 2, 2, 3 } },
        .{ .name = "p", .k = &.{1}, .v = &.{1} },
    };
    const either = "(l.k < 2 AND o.v = 4 OR l.s LIKE '%8%' AND o.v = 2)";
    const twice = "{\"v\":4}\n{\"v\":4}\n";
    for ([_][2][]const u8{
        .{
            "SELECT l.v, l.w FROM (SELECT k, v, s, 1 // (v - 3) AS w FROM $l) l JOIN $o ON l.k = o.k WHERE " ++ either,
            "{\"v\":1,\"w\":0}\n{\"v\":4,\"w\":1}\n{\"v\":4,\"w\":1}\n",
        },
        // These joins have no order, though the key is that of the last one.
        .{ "SELECT l.v FROM $l JOIN $o ON l.k = o.k JOIN $p ON 1 // (l.v - 3) = p.k WHERE " ++ either, twice },
        .{ "SELECT l.v FROM $l JOIN $o ON l.k = o.k JOIN $p ON 1 // (l.v - 3) = p.k AND " ++ either, twice },
        // The subquery becomes one more join.
        .{
            "SELECT l.v FROM $l JOIN $o ON l.k = o.k WHERE " ++ either ++
                " AND (SELECT max(p.v) FROM $p WHERE p.k = 1 // (l.v - 3)) > 0",
            twice,
        },
    }) |case| {
        var dir: files.Files = try .init(&tables, case[0]);
        defer dir.deinit();
        errdefer std.debug.print("{s}\n", .{case[0]});
        for ([_]bool{ false, true }) |lies| {
            if (lies) try sayRows(a, dir.tmp.dir, "l.parquet", 1);
            for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ false, true }) |scan_all| {
                try t.expectEqualStrings(case[1], (try run(a, dir.sql, workers, scan_all)).rows);
            };
        }
    }
}

/// Puts a footer behind the present one, with `rows` in all. The row groups stay as they are.
fn sayRows(a: std.mem.Allocator, dir: std.Io.Dir, name: []const u8, rows: i64) !void {
    const raw = try dir.readFileAlloc(t.io, name, a, .limited(1 << 20));
    var meta = try metadata.open(a, raw);
    meta.num_rows = rows;
    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(footer.bytes().len), .little);
    try dir.writeFile(t.io, .{ .sub_path = name, .data = try std.mem.concat(a, u8, &.{ raw, footer.bytes(), &len, "PAR1" }) });
}

test "or: one that is as deep as it may be isn't asked beside another condition" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tables = [_]files.Table{
        .{ .name = "l", .k = &.{ 1, 2, 3, 4 }, .v = &.{ 1, 2, 3, 9 } },
        .{ .name = "o", .k = &.{ 1, 2, 3, 4 }, .v = &.{ 4, 1, 4, 2 } },
    };
    var deep: []const u8 = "l.v < 3";
    for (0..@import("../core/limits.zig").default.filter_group_depth) |_|
        deep = try std.fmt.allocPrint(a, "(l.v = 99 OR l.v > 0 AND {s})", .{deep});
    const sql = try std.fmt.allocPrint(a, "SELECT l.v FROM $l JOIN $o ON l.k = o.k WHERE l.k > 0 AND (l.v > 0 AND {s} AND o.v = 4 OR l.v = 9 AND o.v = 2)", .{deep});
    var dir: files.Files = try .init(&tables, sql);
    defer dir.deinit();
    const got = try run(a, dir.sql, 1, false);
    try t.expectEqualStrings("{\"v\":1}\n{\"v\":9}\n", got.rows);
}
