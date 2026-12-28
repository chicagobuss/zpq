//! In which order the rows of a join come when no ORDER BY says so, from Parquet files whose footers have their rows
//! (docs/output-format.md, "Join order").

const std = @import("std");
const c = @import("contract.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const scratch = @import("../test_scratch.zig");
const shapes = @import("shapes.zig");
const t = std.testing;

/// Tables with a key and a value. A key of 0 stands for NULL.
/// `s` is only a column if there are texts for it.
pub const Table = struct { name: []const u8, k: []const i64, v: []const i64, s: []const []const u8 = &.{} };
const fields: c.Schema = &.{
    .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "v", .meaning = .{ .int = .{} } },
    .{ .name = "s", .meaning = .text },
};

fn write(a: std.mem.Allocator, dir: std.Io.Dir, table: Table) !void {
    const valid = try a.alloc(u64, (table.k.len + 63) / 64);
    @memset(valid, 0);
    for (table.k, 0..) |key, i| if (key != 0) {
        valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    };
    const columns: []const c.Column = &.{
        .{ .valid = valid, .data = .{ .int = @constCast(table.k) } },
        .{ .data = .{ .int = @constCast(table.v) } },
        .{ .data = .{ .bytes = @constCast(table.s) } },
    };
    const some: usize = if (table.s.len > 0) 3 else 2;
    const out = try parquet.ParquetSink.init(a, fields[0..some], null);
    defer out.deinit();
    out.options.cuts.rows = 1000;
    const sink = out.sink();
    try sink.write(sink.ctx, .{ .tile = .{ .len = table.k.len, .columns = columns[0..some] } });
    try sink.commit(sink.ctx);
    const name = try std.fmt.allocPrint(a, "{s}.parquet", .{table.name});
    try dir.writeFile(t.io, .{ .sub_path = name, .data = out.committed });
}

/// The tables' files, and `sql` with their names.
pub const Files = struct {
    tmp: scratch.TmpDir,
    arena: std.heap.ArenaAllocator,
    sql: []const u8,

    pub fn init(tables: []const Table, sql: []const u8) !Files {
        var files: Files = .{ .tmp = scratch.tmpDir(.{}), .arena = .init(t.allocator), .sql = sql };
        errdefer files.deinit();
        const a = files.arena.allocator();
        for (tables) |table| {
            try write(a, files.tmp.dir, table);
            const path = try std.fmt.allocPrint(a, "'{s}/{s}.parquet' AS {s}", .{ files.tmp.path, table.name, table.name });
            files.sql = try std.mem.replaceOwned(u8, a, files.sql, try std.fmt.allocPrint(a, "${s}", .{table.name}), path);
        }
        return files;
    }

    pub fn deinit(files: *Files) void {
        files.arena.deinit();
        files.tmp.cleanup();
    }
};

/// `sql` names a table's file as `$name`. The answer is the same at any number of workers and limit.
pub fn expect(tables: []const Table, sql: []const u8, want: []const u8) !void {
    return check(tables, sql, want);
}

pub fn expectFailure(tables: []const Table, sql: []const u8, want: anyerror) !void {
    return check(tables, sql, want);
}

fn check(tables: []const Table, sql: []const u8, want: anyerror![]const u8) !void {
    var files: Files = try .init(tables, sql);
    defer files.deinit();
    for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 8 << 20 }) |memory| {
        var q: query.Query = undefined;
        try q.init(t.allocator, files.sql, .{ .workers = workers, .all_workers = true, .memory = memory }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        const ended = q.run(t.allocator, sink.sink());
        if (want) |rows| {
            _ = try ended;
            try t.expectEqualStrings(rows, out.written());
        } else |failure| try t.expectError(failure, ended);
    };
}

const two: Table = .{ .name = "a", .k = &.{ 2, 1 }, .v = &.{ 10, 20 } };

test "join order: the larger table is read, and the first of equals" {
    const b: Table = .{ .name = "b", .k = &.{ 1, 2, 3 }, .v = &.{ 1, 2, 3 } };
    // The columns stay where the FROM has them.
    try expect(&.{ two, b }, "SELECT * FROM $a JOIN $b ON a.k = b.k",
        \\{"k":1,"v":20,"k_1":1,"v_1":1}
        \\{"k":2,"v":10,"k_1":2,"v_1":2}
        \\
    );
    try expect(&.{ two, b }, "SELECT a.v FROM $b JOIN $a ON a.k = b.k LIMIT 1", "{\"v\":20}\n");
    const same: Table = .{ .name = "b", .k = &.{ 1, 2 }, .v = &.{ 1, 2 } };
    try expect(&.{ two, same }, "SELECT a.v FROM $a JOIN $b ON a.k = b.k", "{\"v\":10}\n{\"v\":20}\n");
    try expect(&.{ two, same }, "SELECT a.v FROM $b JOIN $a ON a.k = b.k", "{\"v\":20}\n{\"v\":10}\n");
}

test "join order: a table that is worked out first counts as large as it is, if that is certain" {
    const b: Table = .{ .name = "b", .k = &.{ 1, 2 }, .v = &.{ 1, 2 } };
    const a: Table = .{ .name = "a", .k = &.{ 1, 2, 2 }, .v = &.{ 5, 6, 7 } };
    // Two rows, no matter what is in the file.
    try expect(&.{ a, b }, "SELECT d.v FROM (SELECT v, k FROM $a ORDER BY v DESC LIMIT 2) AS d JOIN $b ON d.k = b.k",
        \\{"v":7}
        \\{"v":6}
        \\
    );
    const three: Table = .{ .name = "b", .k = &.{ 2, 1, 2 }, .v = &.{ 1, 2, 3 } };
    // Two rows as well, but that is known only afterwards. It can't have more than the file, so the file is read.
    try expect(
        &.{ a, three },
        "SELECT d.n, b.v FROM (SELECT k, count(*) AS n FROM $a GROUP BY k) AS d JOIN $b ON d.k = b.k",
        "{\"n\":2,\"v\":1}\n{\"n\":1,\"v\":2}\n{\"n\":2,\"v\":3}\n",
    );
    // OPEN: by the documentation the grouping is read here and 2 comes first, since it has as many rows as the file and
    // stands before it. That it has as many is known only once it is worked out, too late for this plan.
    try expect(&.{ two, b }, "SELECT d.k FROM (SELECT k, count(*) AS n FROM $a GROUP BY k) AS d JOIN $b ON d.k = b.k LIMIT 1",
        \\{"k":1}
        \\
    );
}

test "join order: every match of a row comes in the order of the table that is held" {
    const held: Table = .{ .name = "a", .k = &.{ 1, 2, 1 }, .v = &.{ 10, 20, 30 } };
    const read: Table = .{ .name = "b", .k = &.{ 2, 1, 0, 1, 7 }, .v = &.{ 1, 2, 3, 4, 5 } };
    try expect(&.{ held, read }, "SELECT a.v, b.v AS w FROM $a JOIN $b ON a.k = b.k",
        \\{"v":20,"w":1}
        \\{"v":10,"w":2}
        \\{"v":30,"w":2}
        \\{"v":10,"w":4}
        \\{"v":30,"w":4}
        \\
    );
    // A condition on both sides still finds the columns of each.
    try expect(&.{ held, read }, "SELECT a.v, b.v AS w FROM $a JOIN $b ON a.k = b.k AND a.v > 10 * b.v AND a.v < 40 - b.v",
        \\{"v":20,"w":1}
        \\{"v":30,"w":2}
        \\
    );
}

test "join order: a key that can fail doesn't decide it beside one that can't" {
    // By the second key `c` could come right after `a`. The form that tests it on pairs of rows would have no key then.
    const a: Table = .{ .name = "a", .k = &.{ 1, 3, 3, 3, 3 }, .v = &.{ 1, 2, 2, 2, 2 } };
    const b: Table = .{ .name = "b", .k = &.{ 1, 1, 2 }, .v = &.{ 1, 2, 3 } };
    const small: Table = .{ .name = "c", .k = &.{ 1, 1 }, .v = &.{ 5, 7 } };
    try expect(&.{ a, b, small }, "SELECT b.v, c.v AS w FROM $a JOIN $b ON a.k = b.k JOIN $c ON c.k = b.k AND c.v % 2 = a.v % 2",
        \\{"v":1,"w":5}
        \\{"v":1,"w":7}
        \\{"v":2,"w":5}
        \\{"v":2,"w":7}
        \\
    );
}

test "join order: a table that only an outer join connects with the first one is never read" {
    const b: Table = .{ .name = "b", .k = &.{ 1, 2 }, .v = &.{ 1, 2 } };
    const large: Table = .{ .name = "c", .k = &.{ 1, 2, 3 }, .v = &.{ 1, 2, 3 } };
    try expect(
        &.{ two, b, large },
        "SELECT a.k FROM $a LEFT JOIN $b ON a.k = b.k JOIN $c ON b.k = c.k",
        "{\"k\":2}\n{\"k\":1}\n",
    );
    try expect(
        &.{ two, b, large },
        "SELECT a.k FROM $a LEFT JOIN $b ON a.k = b.k JOIN $c ON a.k = c.k",
        "{\"k\":1}\n{\"k\":2}\n",
    );
    // However large it is, the side that a LEFT JOIN may leave out is held.
    try expect(&.{ two, large }, "SELECT a.k, c.v FROM $a LEFT JOIN $c ON a.k = c.k AND c.v > 1",
        \\{"k":2,"v":2}
        \\{"k":1,"v":null}
        \\
    );
}

test "join order: a condition waits until all the tables it reads are there" {
    const b: Table = .{ .name = "b", .k = &.{ 1, 2, 2 }, .v = &.{ 5, 15, 25 } };
    const large: Table = .{ .name = "c", .k = &.{ 1, 2, 3, 2 }, .v = &.{ 6, 16, 26, 36 } };
    // The table of `c` is read, `a` comes next, and `b` last. Two conditions connect it, one is no equality.
    try expect(
        &.{ two, b, large },
        "SELECT a.v, b.v AS w, c.v AS x FROM $a JOIN $b ON a.k = b.k AND a.v < b.v JOIN $c ON a.k = c.k AND b.k = c.k AND b.v < c.v",
        \\{"v":10,"w":15,"x":16}
        \\{"v":10,"w":15,"x":36}
        \\{"v":10,"w":25,"x":36}
        \\
        ,
    );
    // The same after an outer join, whose rows without a match have NULL there.
    try expect(
        &.{ two, b, large },
        "SELECT a.k, b.v AS w, c.v AS x FROM $a LEFT JOIN $b ON a.k = b.k AND b.v > 5 JOIN $c ON a.k = c.k AND (b.v < c.v OR b.v IS NULL)",
        \\{"k":1,"w":null,"x":6}
        \\{"k":2,"w":15,"x":16}
        \\{"k":2,"w":15,"x":36}
        \\{"k":2,"w":25,"x":36}
        \\
        ,
    );
}

test "join order: a key made of two tables leaves everything as it is written" {
    const b: Table = .{ .name = "b", .k = &.{ 1, 2, 3 }, .v = &.{ 1, 2, 3 } };
    const large: Table = .{ .name = "c", .k = &.{ 4, 2, 3, 9 }, .v = &.{ 1, 2, 3, 4 } };
    try expect(&.{ two, b, large }, "SELECT a.k, b.k AS b, c.v FROM $a JOIN $b ON a.k = b.k JOIN $c ON a.k + b.k = c.k",
        \\{"k":2,"b":2,"v":1}
        \\{"k":1,"b":1,"v":2}
        \\
    );
}

test "join: without an equality every row of the other table is a match" {
    const a: Table = .{ .name = "a", .k = &.{ 2, 1, 3 }, .v = &.{ 10, 20, 99 } };
    const b: Table = .{ .name = "b", .k = &.{ 1, 2, 2 }, .v = &.{ 5, 15, 25 } };
    const of_c: Table = .{ .name = "c", .k = &.{ 2, 9 }, .v = &.{ 1, 1 } };
    const tables: []const Table = &.{ a, b, of_c };
    for ([_][2][]const u8{
        // The larger table is read here too.
        .{ "SELECT c.k, b.v FROM $c CROSS JOIN $b", "2:5 9:5 2:15 9:15 2:25 9:25 " },
        .{ "SELECT c.k, b.v FROM $c, $b WHERE b.v > 5 AND c.k > 2", "9:15 9:25 " },
        .{ "SELECT c.k, b.v FROM $c JOIN $b ON c.k < b.v AND b.k = 1", "2:5 " },
        .{ "SELECT a.v AS k, b.v FROM $a LEFT JOIN $b ON a.v < b.v", "10:15 10:25 20:25 99:null " },
        .{ "SELECT a.v AS k, b.v FROM $a LEFT JOIN $b ON b.v > 99", "10:null 20:null 99:null " },
        // One table that nothing connects, beside an outer join.
        .{ "SELECT b.v AS k, c.v FROM $a CROSS JOIN $b LEFT JOIN $c ON a.k = c.k WHERE a.v < 99", "5:1 15:1 25:1 5:null 15:null 25:null " },
        // The key stands in one branch only. In the second query it stands in both, once from either side.
        .{ "SELECT a.v AS k, b.v FROM $a, $b WHERE (a.k = b.k AND b.v = 15) OR (b.v = 5 AND a.v < 99)", "10:5 10:15 20:5 " },
        .{ "SELECT a.v AS k, b.v FROM $a, $b WHERE (a.k = b.k AND a.v = 10) OR (b.k = a.k AND b.v = 5)", "10:15 10:25 20:5 " },
        // Whether there is a row at all, one that is smaller, and one of two tables that belong together.
        .{ "SELECT k, v FROM $c WHERE EXISTS (SELECT 1 FROM $b WHERE b.v > 20)", "2:1 9:1 " },
        .{ "SELECT k, v FROM $c WHERE EXISTS (SELECT 1 FROM $b WHERE b.v > 99)", "" },
        .{ "SELECT k, v FROM $c WHERE NOT EXISTS (SELECT 1 FROM $b WHERE b.v > 99)", "2:1 9:1 " },
        .{ "SELECT k, v FROM $a WHERE EXISTS (SELECT 1 FROM $b WHERE b.v = 15 AND b.v < a.v)", "1:20 3:99 " },
        .{ "SELECT k, v FROM $a WHERE NOT EXISTS (SELECT 1 FROM $b WHERE b.v = 15 AND b.v < a.v)", "2:10 " },
        .{ "SELECT k, v FROM $a WHERE EXISTS (SELECT 1 FROM $b, $c WHERE b.k = a.k AND c.k = b.k)", "2:10 " },
        .{ "SELECT k, v FROM $a WHERE NOT EXISTS (SELECT 1 FROM $b, $c WHERE b.k = a.k AND c.k = b.k)", "1:20 3:99 " },
        .{ "SELECT count(*) AS k, sum(b.v) AS v FROM $a CROSS JOIN $b WHERE b.v > 99", "0:null " },
        .{ "SELECT count(*) AS k, sum(b.v) AS v FROM $a CROSS JOIN $b", "9:135 " },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var want: std.ArrayList(u8) = .empty;
        defer want.deinit(t.allocator);
        var rows = std.mem.tokenizeScalar(u8, case[1], ' ');
        while (rows.next()) |row| {
            const k, const v = std.mem.cutScalar(u8, row, ':').?;
            try want.print(t.allocator, "{{\"k\":{s},\"v\":{s}}}\n", .{ k, v });
        }
        try expect(tables, case[0], want.items);
    }
}

test "join: what EXISTS selects and sorts by only has to mean something" {
    const a: Table = .{ .name = "a", .k = &.{ 2, 1, 3 }, .v = &.{ 10, 20, 99 } };
    const b: Table = .{ .name = "b", .k = &.{ 1, 2, 2 }, .v = &.{ 5, 15, 25 } };
    const tables: []const Table = &.{ a, b };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const mem = arena.allocator();
    const two_is = "{\"v\":10}\n";
    const two_is_not = "{\"v\":20}\n{\"v\":99}\n";
    const forms = [_][2][]const u8{
        .{ "SELECT v FROM $a WHERE EXISTS (SELECT {s} FROM $b WHERE b.k = a.k AND b.v > 5)", two_is },
        .{ "SELECT v FROM $a WHERE NOT EXISTS (SELECT {s} FROM $b WHERE b.k = a.k AND b.v > 5)", two_is_not },
        .{ "SELECT v FROM $a WHERE EXISTS (SELECT DISTINCT {s} FROM $b WHERE b.v > 99)", "" },
        .{ "SELECT v FROM $a WHERE EXISTS (SELECT {s} FROM $b WHERE b.k = a.k GROUP BY b.k HAVING count(*) > 1)", two_is },
        .{ "SELECT v FROM $a WHERE NOT EXISTS (SELECT b.k, {s} FROM $b WHERE b.k = a.k GROUP BY 1 HAVING count(*) > 1)", two_is_not },
        .{ "SELECT v FROM $a WHERE EXISTS (SELECT 1 AS one FROM $b WHERE b.k = a.k AND b.v > 5 ORDER BY {s})", two_is },
        .{ "SELECT v FROM $a WHERE NOT EXISTS (SELECT b.v FROM $b WHERE b.k = a.k AND b.v > 5 ORDER BY b.v DESC NULLS LAST, {s})", two_is_not },
    };
    for ([_][]const u8{
        "1",           "NULL",                  "'x'",                  "''",
        "true",        "false",                 "1.5",                  "1e2",
        "-1",          "1 + 1",                 "b.v",                  "a.v",
        "b.v + 1",     "abs(b.v - a.v)",        "NULL, 'x'",            "b.k, NULL, 1.5",
        "(NULL)",      "DATE '2026-01-31'",     "CAST(b.v AS VARCHAR)", "CASE WHEN b.v > 5 THEN 'x' END",
        "b.v IS NULL", "b.v > a.v AND b.k = 2",
    }) |what| for (forms) |form| {
        const sql = try std.mem.replaceOwned(u8, mem, form[0], "{s}", what);
        errdefer std.debug.print("{s}\n", .{sql});
        try expect(tables, sql, form[1]);
    };
    // So does a WITH in it, which hides one around it.
    for ([_][]const u8{
        "SELECT v FROM $a WHERE EXISTS (WITH x AS (SELECT k, v FROM $b) SELECT 1 FROM x WHERE x.k = a.k AND x.v > 5)",
        "SELECT v FROM $a WHERE EXISTS (WITH x(q) AS (SELECT k FROM $b WHERE v > 5), y AS (SELECT q FROM x) SELECT NULL FROM y WHERE y.q = a.k ORDER BY 1)",
        "WITH z AS (SELECT k, v FROM $b) SELECT v FROM $a WHERE EXISTS (WITH x AS (SELECT k FROM z WHERE v > 5) SELECT 1 FROM x WHERE x.k = a.k)",
        "WITH x AS (SELECT k, v FROM $a) SELECT x.v FROM x WHERE EXISTS (WITH x AS (SELECT k, v FROM $b) SELECT 1 FROM x AS i WHERE i.k = x.k AND i.v > 5)",
        "SELECT v FROM $a WHERE EXISTS (WITH x AS (SELECT k FROM $b) SELECT 1 FROM x WHERE x.k = a.k GROUP BY x.k HAVING count(*) > 1)",
        "SELECT v FROM $a WHERE EXISTS (WITH x AS (SELECT w FROM $b) SELECT 1 FROM $b WHERE b.k = a.k AND b.v > 5)",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        try expect(tables, sql, two_is);
    }
    try expect(
        tables,
        "SELECT v FROM $a WHERE NOT EXISTS (WITH x AS (SELECT k FROM $b WHERE v > 5) SELECT 1 FROM x WHERE x.k = a.k) AND EXISTS (WITH x AS (SELECT 1 AS one FROM $b) SELECT 1 FROM x)",
        two_is_not,
    );
    const loop = "SELECT v FROM $a WHERE EXISTS (WITH RECURSIVE x AS (SELECT k FROM $b) SELECT 1 FROM x WHERE x.k = a.k)";
    try t.expectError(error.CteRecursive, expect(tables, loop, ""));

    try expect(tables, "SELECT v FROM $a WHERE EXISTS (SELECT b.v AS w FROM $b WHERE b.k = a.k AND b.v > 5 ORDER BY w)", two_is);
    try expect(tables, "SELECT v FROM $a WHERE EXISTS (SELECT * FROM $b WHERE b.k = a.k AND b.v > 5 ORDER BY 2)", two_is);

    // Names that aren't there are errors. An aggregate function makes one row of none, so the answer would be another.
    for ([_]struct { []const u8, anyerror }{
        .{ "b.w", error.UnknownColumn },
        .{ "b.w + 1", error.UnknownColumn },
        .{ "abz(b.v)", error.UnknownFunction },
        .{ "count(*)", error.UnsupportedQuery },
        .{ "max(b.v) + 1", error.UnsupportedQuery },
        .{ "row_number() OVER ()", error.UnsupportedQuery },
        .{ "(SELECT max(v) FROM $a)", error.UnsupportedQuery },
    }) |case| for (forms) |form| {
        const sql = try std.mem.replaceOwned(u8, mem, form[0], "{s}", case[0]);
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectError(case[1], expect(tables, sql, ""));
    };
}

test "join: IN (SELECT ...) in ON and in EXISTS restricts the table that it is about" {
    const a: Table = .{ .name = "a", .k = &.{ 2, 1, 3 }, .v = &.{ 10, 20, 99 } };
    const b: Table = .{ .name = "b", .k = &.{ 1, 2, 2 }, .v = &.{ 5, 15, 25 } };
    const of_c: Table = .{ .name = "c", .k = &.{ 2, 9 }, .v = &.{ 1, 1 } };
    const tables: []const Table = &.{ a, b, of_c };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const mem = arena.allocator();
    const pairs = "SELECT a.v AS k, b.v FROM $a ";
    const rows = "SELECT k, v FROM $a WHERE ";
    for ([_][3][]const u8{
        // In an inner join it means what it means in WHERE, whichever table it is about.
        .{ pairs, "JOIN $b ON a.k = b.k AND b.k IN (SELECT k FROM $c)", "10:15 10:25 " },
        .{ pairs, "JOIN $b ON a.k IN (SELECT k FROM $c) AND a.k = b.k", "10:15 10:25 " },
        .{ pairs, "JOIN $b ON a.k = b.k AND b.k NOT IN (SELECT k FROM $c)", "20:5 " },
        .{ pairs, "JOIN $b ON a.k = b.k AND NOT (a.k IN (SELECT k FROM $c))", "20:5 " },
        .{ pairs, "JOIN $b ON a.k = b.k AND b.k NOT IN (SELECT nullif(k, 9) FROM $c)", "" },
        .{ pairs, "JOIN $b ON a.k = b.k AND a.k + b.k IN (SELECT k + 2 FROM $c)", "10:15 10:25 " },
        .{ pairs, "JOIN $b ON a.k = b.k AND b.v IN (SELECT c.v + 14 FROM $c WHERE c.k = a.k)", "10:15 " },
        .{ pairs, "JOIN ($b JOIN $c ON b.k = c.k AND b.v IN (SELECT v + 14 FROM $c)) ON a.k = b.k", "10:15 " },
        // Before an outer join, so that a row without a match stays.
        .{ pairs, "LEFT JOIN $b ON a.k = b.k AND b.k IN (SELECT k FROM $c)", "10:15 10:25 20:null 99:null " },
        .{ pairs, "LEFT JOIN $b ON a.k = b.k AND b.k NOT IN (SELECT k FROM $c)", "10:null 20:5 99:null " },
        .{ pairs, "LEFT JOIN $b ON a.k = b.k AND b.k NOT IN (SELECT nullif(k, 9) FROM $c)", "10:null 20:null 99:null " },
        .{ pairs, "LEFT JOIN $b ON a.k = b.k AND b.v IN (SELECT c.v + 14 FROM $c WHERE c.k = b.k)", "10:15 20:null 99:null " },
        .{ pairs, "RIGHT JOIN $b ON a.k = b.k AND a.k IN (SELECT k FROM $c)", "10:15 10:25 null:5 " },
        .{ rows, "EXISTS (SELECT 1 FROM $b WHERE b.k = a.k AND b.k IN (SELECT k FROM $c))", "2:10 " },
        .{ rows, "EXISTS (SELECT 1 FROM $b WHERE b.k = a.k AND b.k NOT IN (SELECT k FROM $c))", "1:20 " },
        .{ rows, "NOT EXISTS (SELECT 1 FROM $b WHERE b.k = a.k AND b.k IN (SELECT k FROM $c))", "1:20 3:99 " },
        .{ rows, "NOT EXISTS (SELECT 1 FROM $b WHERE b.k = a.k AND b.k NOT IN (SELECT nullif(k, 9) FROM $c))", "1:20 2:10 3:99 " },
        .{ rows, "EXISTS (SELECT 1 FROM $b WHERE b.k = a.k AND a.k IN (SELECT k FROM $c))", "2:10 " },
        .{ rows, "EXISTS (SELECT 1 FROM $b WHERE b.k = a.k AND b.k IN (SELECT k FROM $c) GROUP BY b.k HAVING count(*) > 1)", "2:10 " },
    }) |case| {
        const sql = try std.mem.concat(mem, u8, &.{ case[0], case[1], " ORDER BY 1, 2" });
        errdefer std.debug.print("{s}\n", .{sql});
        var want: std.ArrayList(u8) = .empty;
        var each = std.mem.tokenizeScalar(u8, case[2], ' ');
        while (each.next()) |row| {
            const k, const v = std.mem.cutScalar(u8, row, ':').?;
            try want.print(mem, "{{\"k\":{s},\"v\":{s}}}\n", .{ k, v });
        }
        try expect(tables, sql, want.items);
    }
    // About the table whose rows all stay, or about the query around NOT EXISTS, it would drop rows that belong there.
    for ([_][2][]const u8{
        .{ pairs, "LEFT JOIN $b ON a.k = b.k AND a.k IN (SELECT k FROM $c)" },
        .{ pairs, "RIGHT JOIN $b ON a.k = b.k AND b.k IN (SELECT k FROM $c)" },
        .{ pairs, "LEFT JOIN $b ON a.k = b.k AND a.k + b.k IN (SELECT k FROM $c)" },
        .{ pairs, "JOIN $b ON a.k = b.k AND (b.k IN (SELECT k FROM $c) OR b.v = 5)" },
        .{ rows, "NOT EXISTS (SELECT 1 FROM $b WHERE b.k = a.k AND a.k IN (SELECT k FROM $c))" },
    }) |case| {
        const sql = try std.mem.concat(mem, u8, &case);
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectError(error.SubqueryNotSupported, expect(tables, sql, ""));
    }
}

test "join: without an equality there are many more rows than a tile holds" {
    var keys: [3000]i64 = undefined;
    for (&keys, 1..) |*key, i| key.* = @intCast(i);
    const many: Table = .{ .name = "a", .k = &keys, .v = &keys };
    const few: Table = .{ .name = "b", .k = keys[0..70], .v = keys[0..70] };
    try expect(&.{ many, few }, "SELECT count(*) AS n, sum(a.v) AS s, sum(b.v) AS u FROM $a, $b", "{\"n\":210000,\"s\":315105000,\"u\":7455000}\n");
    try expect(&.{ many, few }, "SELECT count(*) AS n, min(a.v) AS s FROM $a, $b WHERE a.v < b.v", "{\"n\":2415,\"s\":1}\n");
    try expect(&.{ many, few }, "SELECT a.k, b.k AS v FROM $a CROSS JOIN $b LIMIT 2 OFFSET 100000", "{\"k\":1429,\"v\":41}\n{\"k\":1429,\"v\":42}\n");
}

test "join: parentheses say what is joined first and which names a condition has" {
    const a: Table = .{ .name = "a", .k = &.{ 1, 2, 3 }, .v = &.{ 10, 20, 30 } };
    const b: Table = .{ .name = "b", .k = &.{ 1, 2, 2 }, .v = &.{ 1, 2, 3 } };
    const d: Table = .{ .name = "d", .k = &.{2}, .v = &.{5} };
    const tables: []const Table = &.{ a, b, d };
    const both = "{\"v\":20,\"x\":2,\"y\":5}\n{\"v\":20,\"x\":3,\"y\":5}\n";
    const nobody = "{\"v\":30,\"x\":null,\"y\":null}\n";
    for ([_][2][]const u8{
        .{ "$a LEFT JOIN ($b JOIN $d ON b.k = d.k) ON a.k = b.k", "{\"v\":10,\"x\":null,\"y\":null}\n" ++ both ++ nobody },
        .{ "$a LEFT JOIN ($b LEFT JOIN $d ON b.k = d.k) ON a.k = b.k", "{\"v\":10,\"x\":1,\"y\":null}\n" ++ both ++ nobody },
        .{ "$a LEFT JOIN $b ON a.k = b.k JOIN $d ON b.k = d.k", both },
        .{ "$a JOIN ($b JOIN $d ON b.k = d.k) ON a.k = b.k", both },
        .{ "($a JOIN (($b) CROSS JOIN $d) ON a.k = b.k AND b.k = d.k)", both },
        .{ "$a CROSS JOIN $b ON a.k = b.k JOIN $d ON b.k = d.k", both },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const sql = try std.fmt.allocPrint(t.allocator, "SELECT a.v, b.v AS x, d.v AS y FROM {s}", .{case[0]});
        defer t.allocator.free(sql);
        try expect(tables, sql, case[1]);
    }
    // Between them `v` is only one table's, and a table outside isn't there.
    try expect(
        tables,
        "SELECT count(*) AS n FROM $a JOIN ((SELECT v AS w FROM $b) AS e JOIN $d ON v = 5) ON a.k = d.k",
        "{\"n\":3}\n",
    );
    try t.expectError(error.UnknownColumn, expect(tables, "SELECT a.v FROM $a JOIN ($b JOIN $d ON a.k = d.k) ON a.k = b.k", ""));
    try expect(tables, "SELECT count(*) AS n, sum(w) AS s FROM ((SELECT v AS w FROM $b) AS e JOIN $d ON w > 1) AS f", "{\"n\":2,\"s\":5}\n");
    for ([_][]const u8{ "$a FULL JOIN $b ON a.k = b.k", "$a NATURAL JOIN $b", "$a RIGHT JOIN $b USING (k)" }) |from| {
        const sql = try std.fmt.allocPrint(t.allocator, "SELECT count(*) AS n FROM {s}", .{from});
        defer t.allocator.free(sql);
        try t.expectError(error.UnsupportedJoin, expect(tables, sql, ""));
    }
}

test "join: a name with a quote in it is the same name wherever it stands" {
    const b: Table = .{ .name = "b", .k = &.{ 1, 2 }, .v = &.{ 7, 8 } };
    for ([_][]const u8{
        \\SELECT a.k AS "x""y", b.v FROM $a JOIN $b ON a.k = b.k ORDER BY "x""y"
        ,
        \\SELECT s."x""y", b.v FROM (SELECT k AS "x""y" FROM $a) AS s JOIN $b ON s."x""y" = b.k
        ,
        \\WITH "w""w" AS (SELECT k AS "x""y" FROM $a) SELECT "x""y", v FROM "w""w" JOIN $b ON "x""y" = b.k
        ,
        \\SELECT "s""s".k AS "x""y", b.v FROM (SELECT k FROM $a) AS "s""s" JOIN $b ON "s""s".k = b.k ORDER BY 1
        ,
        \\SELECT a.k AS "x""y", min(b.v) AS v FROM $a JOIN $b ON a.k = b.k GROUP BY "x""y" ORDER BY "x""y"
        ,
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        try expect(&.{ .{ .name = "a", .k = &.{ 1, 2 }, .v = &.{ 0, 0 } }, b }, sql, "{\"x\\\"y\":1,\"v\":7}\n{\"x\\\"y\":2,\"v\":8}\n");
    }
}

test "join order: the sizes of tables have no say in whether a query fails" {
    const most = std.math.maxInt(i64);
    const a: Table = .{ .name = "a", .k = &.{ 1, 2 }, .v = &.{ most, 1 } };
    const large: Table = .{ .name = "c", .k = &.{ 1, 2, 3 }, .v = &.{ 2, 1, 1 } };
    // Only the pair of the first keys is too much, and `b` decides whether there is one.
    const pairs = "SELECT a.k FROM $a JOIN $b ON a.k = b.k JOIN $c ON a.k = c.k AND a.v * c.v > 0";
    const swapped = "SELECT a.k FROM $a JOIN $c ON a.k = c.k AND a.v * c.v > 0 JOIN $b ON a.k = b.k";
    for ([_][]const u8{ pairs, swapped }) |sql| {
        const without: Table = .{ .name = "b", .k = &.{2}, .v = &.{0} };
        try expect(&.{ a, without, large }, sql, "{\"k\":2}\n");
        const with: Table = .{ .name = "b", .k = &.{ 2, 1 }, .v = &.{ 0, 0 } };
        try expectFailure(&.{ a, with, large }, sql, error.IntegerOverflowMul);
    }
    // Nor in whether a computed key fails, if the row that it fails on finds nobody in another table.
    const keys: Table = .{ .name = "a", .k = &.{ most, 1 }, .v = &.{ 1, 2 } };
    const b: Table = .{ .name = "b", .k = &.{ 2, 2 }, .v = &.{ 7, 8 } };
    const computed = "SELECT b.v FROM $a JOIN $c ON a.v = c.v JOIN $b ON a.k + 1 = b.k";
    for ([_]Table{
        .{ .name = "c", .k = &.{1}, .v = &.{2} },
        .{ .name = "c", .k = &.{ 1, 2, 3 }, .v = &.{ 2, 5, 5 } },
    }) |c_| {
        try expect(&.{ keys, b, c_ }, computed, "{\"v\":7}\n{\"v\":8}\n");
        const fine: Table = .{ .name = "a", .k = &.{ 9, 1 }, .v = &.{ 1, 2 } };
        try expect(&.{ fine, b, c_ }, computed, "{\"v\":7}\n{\"v\":8}\n");
        const both: Table = .{ .name = "a", .k = &.{ most, 1 }, .v = &.{ 2, 2 } };
        try expectFailure(&.{ both, b, c_ }, computed, error.IntegerOverflowAdd);
    }
    // Where an outer join leaves out a row, a key computed from its columns need not be NULL.
    try expect(
        &.{ a, b, large },
        "SELECT a.k, b.v AS w FROM $a LEFT JOIN $b ON a.k = b.k AND b.v > 7 JOIN $c ON coalesce(b.k, 3) = c.k",
        "{\"k\":1,\"w\":null}\n{\"k\":2,\"w\":8}\n",
    );
}

test "join order: more rows than a tile, in the order of the file at any number of workers" {
    const n = 5000;
    const k = try t.allocator.alloc(i64, n);
    defer t.allocator.free(k);
    const v = try t.allocator.alloc(i64, n);
    defer t.allocator.free(v);
    for (k, v, 0..) |*key, *value, i| {
        key.* = @intCast(i % 7);
        value.* = @intCast(i);
    }
    const some: Table = .{ .name = "a", .k = &.{ 5, 0, 2, 5 }, .v = &.{ 1, 2, 3, 4 } };
    var want: std.Io.Writer.Allocating = .init(t.allocator);
    defer want.deinit();
    for (0..n) |i| switch (i % 7) {
        2 => try want.writer.print("{{\"v\":3,\"w\":{d}}}\n", .{i}),
        5 => try want.writer.print("{{\"v\":1,\"w\":{d}}}\n{{\"v\":4,\"w\":{d}}}\n", .{ i, i }),
        else => {},
    };
    const large: Table = .{ .name = "b", .k = k, .v = v };
    try expect(&.{ some, large }, "SELECT a.v, b.v AS w FROM $a JOIN $b ON a.k = b.k", want.written());
}

test "join: a CAST that changes nothing is a key like any other, with missing values in only one of two row groups" {
    // Without them the CAST gives the very column of the file, and with them a new one. Each worker has a row group.
    var held: [2000]i64 = undefined;
    var read: [3000]i64 = undefined;
    var numbers: [3000]i64 = undefined;
    for (&numbers, &read, 0..) |*n, *key, i| {
        n.* = @intCast(i + 1);
        key.* = @intCast(i % 2500 + 1);
    }
    for (&held, 1..) |*key, k| key.* = if (k > 1000 and k % 7 == 0) 0 else @intCast(k);
    var rows: u64 = 0;
    var sum: i64 = 0;
    for (read) |key| if (key <= held.len and held[@intCast(key - 1)] != 0) {
        rows += 1;
        sum += key;
    };
    var buffer: [64]u8 = undefined;
    try expect(
        &.{ .{ .name = "a", .k = &read, .v = &numbers }, .{ .name = "b", .k = &held, .v = numbers[0..held.len] } },
        "SELECT count(*) AS n, sum(b.v) AS s FROM $a JOIN $b ON a.k = CAST(b.k AS BIGINT)",
        try std.fmt.bufPrint(&buffer, "{{\"n\":{d},\"s\":{d}}}\n", .{ rows, sum }),
    );
}

test "join: a condition in every branch of an OR is the key, and gives the same rows and failures as inside" {
    const most = std.math.maxInt(i64);
    const a: Table = .{ .name = "a", .k = &.{ 1, 0, 2, 3 }, .v = &.{ 5, 5, 6, most } };
    const b: Table = .{ .name = "b", .k = &.{ 1, 0, 2, 2 }, .v = &.{ 1, 5, 1, 2 } };
    const tables: []const Table = &.{ a, b };
    // Two missing keys are no match, whichever branch it is.
    try expect(
        tables,
        "SELECT a.k, b.v FROM $a, $b WHERE (a.k = b.k AND a.v = 5) OR (a.k = b.k AND b.v = 2)",
        "{\"k\":1,\"v\":1}\n{\"k\":2,\"v\":2}\n",
    );
    // A branch that asks for nothing else lets all matches through, but the others can still fail, or name what isn't there.
    try expect(
        tables,
        "SELECT a.k, b.v FROM $a, $b WHERE (a.v = 5 AND a.k = b.k) OR a.k = b.k",
        "{\"k\":1,\"v\":1}\n{\"k\":2,\"v\":1}\n{\"k\":2,\"v\":2}\n",
    );
    // What can fail is still only asked of matches, and the row of `a` that would fail has none. That holds for one branch
    // and for a condition that all branches share.
    for ([_][]const u8{
        "SELECT a.k, b.v FROM $a, $b WHERE (a.k = b.k AND a.v * 2 > 11) OR (a.k = b.k AND b.v = 1)",
        "SELECT a.k, b.v FROM $a JOIN $b ON a.k = b.k AND ((a.v * 2 > 9 AND b.v = 1) OR (a.v * 2 > 9 AND b.v = 2))",
    }) |sql| try expect(tables, sql, "{\"k\":1,\"v\":1}\n{\"k\":2,\"v\":1}\n{\"k\":2,\"v\":2}\n");
    // With a match it fails, as it does inside.
    const with: Table = .{ .name = "b", .k = &.{3}, .v = &.{2} };
    for ([_][]const u8{
        "SELECT a.k FROM $a, $b WHERE (a.k = b.k AND a.v * 2 > 11) OR (a.k = b.k AND b.v = 1)",
        "SELECT a.k FROM $a, $b WHERE (a.k = b.k AND a.v * 2 > 11) OR a.k = b.k",
    }) |failing| try expectFailure(&.{ a, with }, failing, error.IntegerOverflowMul);
    const unknown = "SELECT a.k FROM $a, $b WHERE (a.k = b.k AND a.w = 1) OR a.k = b.k";
    try t.expectError(error.UnknownColumn, expect(tables, unknown, ""));
    // An outer join keeps the rows without a match.
    try expect(
        &.{ .{ .name = "a", .k = a.k[0..3], .v = a.v[0..3] }, b },
        "SELECT a.v, b.v AS w FROM $a LEFT JOIN $b ON (a.k = b.k AND a.v = 5) OR (a.k = b.k AND b.v = 2)",
        "{\"v\":5,\"w\":1}\n{\"v\":5,\"w\":null}\n{\"v\":6,\"w\":2}\n",
    );
    // A filter without a join, where the shared condition is NULL for a row.
    try expect(
        &.{a},
        "SELECT a.v FROM $a WHERE (a.k > 0 AND a.v = 5) OR (a.k > 0 AND a.v = 6)",
        "{\"v\":5}\n{\"v\":6}\n",
    );
}

test "join: all orders of three WHERE conditions give the same answer, including one that can fail" {
    const most = std.math.maxInt(i64);
    const a_safe: Table = .{ .name = "a", .k = &.{ 1, 2, 3 }, .v = &.{ 5, 6, most } };
    const b_safe: Table = .{ .name = "b", .k = &.{ 1, 2 }, .v = &.{ 1, 2 } };
    const perms = [_][3][]const u8{
        .{ "a.v = 5", "(a.k = 1 OR b.v = 2)", "a.v * 2 > 9" },
        .{ "a.v = 5", "a.v * 2 > 9", "(a.k = 1 OR b.v = 2)" },
        .{ "(a.k = 1 OR b.v = 2)", "a.v = 5", "a.v * 2 > 9" },
        .{ "(a.k = 1 OR b.v = 2)", "a.v * 2 > 9", "a.v = 5" },
        .{ "a.v * 2 > 9", "a.v = 5", "(a.k = 1 OR b.v = 2)" },
        .{ "a.v * 2 > 9", "(a.k = 1 OR b.v = 2)", "a.v = 5" },
    };
    for (perms) |p| {
        const sql = try std.fmt.allocPrint(
            t.allocator,
            "SELECT a.k, b.v FROM $a, $b WHERE a.k = b.k AND {s} AND {s} AND {s}",
            .{ p[0], p[1], p[2] },
        );
        defer t.allocator.free(sql);
        // Unmatched row `k=3, v=maxInt` never hits `a.v * 2 > 9` in any order.
        try expect(&.{ a_safe, b_safe }, sql, "{\"k\":1,\"v\":1}\n");
        // Matched row `k=3, v=maxInt` fails on `a.v = 5` first; replace `a.v = 5` with `a.v > 0` so it reaches `a.v * 2 > 9`.
        const sql_fail = try std.fmt.allocPrint(
            t.allocator,
            "SELECT a.k, b.v FROM $a, $b WHERE a.k = b.k AND {s} AND {s} AND {s}",
            .{
                if (std.mem.eql(u8, p[0], "a.v = 5")) "a.v > 0" else p[0],
                if (std.mem.eql(u8, p[1], "a.v = 5")) "a.v > 0" else p[1],
                if (std.mem.eql(u8, p[2], "a.v = 5")) "a.v > 0" else p[2],
            },
        );
        defer t.allocator.free(sql_fail);
        const b_hit: Table = .{ .name = "b", .k = &.{3}, .v = &.{2} };
        try expectFailure(&.{ a_safe, b_hit }, sql_fail, error.IntegerOverflowMul);
    }

    // Two failing conditions preserve their written order on a matched row where both fail.
    const a_one: Table = .{ .name = "a", .k = &.{3}, .v = &.{most} };
    const b_one: Table = .{ .name = "b", .k = &.{3}, .v = &.{2} };
    try expectFailure(
        &.{ a_one, b_one },
        "SELECT a.k FROM $a, $b WHERE a.k = b.k AND 10 // (a.v - a.v) > 0 AND a.v * 2 > 0",
        error.DivisionByZero,
    );
    try expectFailure(
        &.{ a_one, b_one },
        "SELECT a.k FROM $a, $b WHERE a.k = b.k AND a.v * 2 > 0 AND 10 // (a.v - a.v) > 0",
        error.IntegerOverflowMul,
    );
}

/// `shapes.rowsBy` speaks of this run alone afterwards.
fn runJoinJsonl(sql: []const u8) ![]u8 {
    shapes.forget();
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 1, .all_workers = true }, null, null);
    defer q.deinit();
    var aw: std.Io.Writer.Allocating = .init(t.allocator);
    errdefer aw.deinit();
    var sink = query.jsonl.Sink.init(q.schema(), &aw.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return aw.toOwnedSlice();
}

test "join order: a text key that is codes then plain texts, on both sides" {
    const mixed = "ci/fixtures/parquet/mixed_text_join.parquet";
    const dim = "ci/fixtures/parquet/mixed_text_dim.parquet";
    const left = try std.fmt.allocPrint(t.allocator, "SELECT count(*) AS n FROM '{s}' AS m JOIN '{s}' AS d ON m.k = d.k", .{ mixed, dim });
    defer t.allocator.free(left);
    const right = try std.fmt.allocPrint(t.allocator, "SELECT count(*) AS n FROM '{s}' AS d JOIN '{s}' AS m ON m.k = d.k", .{ dim, mixed });
    defer t.allocator.free(right);
    const twice = try std.fmt.allocPrint(
        t.allocator,
        "SELECT count(*) AS n FROM '{s}' AS m JOIN (SELECT k FROM '{s}' UNION ALL SELECT k FROM '{s}') AS d ON m.k = d.k",
        .{ mixed, dim, dim },
    );
    defer t.allocator.free(twice);
    const plains = try std.fmt.allocPrint(t.allocator, "SELECT m.v FROM '{s}' AS m JOIN '{s}' AS d ON m.k = d.k WHERE m.v >= 20000 ORDER BY m.v", .{ mixed, dim });
    defer t.allocator.free(plains);
    const got_left = try runJoinJsonl(left);
    defer t.allocator.free(got_left);
    const by_entry = shapes.rowsBy(.join_by_entry);
    const by_hash = shapes.rowsBy(.join_by_hash);
    const got_twice = try runJoinJsonl(twice);
    defer t.allocator.free(got_twice);
    const twice_by_code = shapes.rowsBy(.join_by_code);
    const twice_by_hash = shapes.rowsBy(.join_by_hash);
    const got_right = try runJoinJsonl(right);
    defer t.allocator.free(got_right);
    const got_plains = try runJoinJsonl(plains);
    defer t.allocator.free(got_plains);
    try t.expectEqualStrings("{\"n\":20016}\n", got_left);
    try t.expectEqualStrings("{\"n\":20016}\n", got_right);
    try t.expectEqualStrings("{\"n\":40032}\n", got_twice);
    // Dictionary tiles of the mixed file go by the dictionary's entries, or by code if a key is there twice. The plain tiles
    // after them go by hash.
    try t.expect(by_entry > 0);
    try t.expect(by_hash > 0);
    try t.expect(twice_by_code > 0);
    try t.expect(twice_by_hash > 0);
    try t.expectEqualStrings(
        \\{"v":20000}
        \\{"v":20001}
        \\{"v":20002}
        \\{"v":20003}
        \\{"v":20004}
        \\{"v":20005}
        \\{"v":20006}
        \\{"v":20007}
        \\{"v":20008}
        \\{"v":20009}
        \\{"v":20010}
        \\{"v":20011}
        \\{"v":20012}
        \\{"v":20013}
        \\{"v":20014}
        \\{"v":20015}
        \\
    , got_plains);
}

test "join: all that is asked of a joined column has the same answer by codes and row by row" {
    // A key made of two columns has no codes, so with such a one each row is looked up. Two of the 22 suppliers of the
    // lines aren't there.
    const slowly = " + l.l_orderkey * 0";
    const lines = "'ci/fixtures/seven/lineitem.parquet' l";
    const suppliers = "'ci/fixtures/seven/supplier.parquet'";
    const nations = "'ci/fixtures/seven/nation.parquet'";
    const by_all = " JOIN " ++ suppliers ++ " s ON l.l_suppkey{s} = s.s_suppkey";
    const by_some = " JOIN (SELECT * FROM " ++ suppliers ++ " WHERE s_suppkey BETWEEN 4 AND 9) s ON l.l_suppkey{s} = s.s_suppkey";
    const by_missing = " LEFT JOIN (SELECT s_suppkey, CASE WHEN s_suppkey % 3 = 0 THEN NULL ELSE s_name END AS s_name, s_nationkey FROM " ++
        suppliers ++ " WHERE s_suppkey > 4) s ON l.l_suppkey{s} = s.s_suppkey";
    inline for (.{ by_all, by_some, by_missing }) |joined| inline for (.{
        "SELECT min(s.s_name) AS a, max(s.s_name) AS b, min(s.s_nationkey) AS c, max(s.s_nationkey) AS d, count(s.s_name) AS n FROM " ++
            lines ++ joined,
        "SELECT min(s.s_suppkey) AS a, max(s.s_name) AS b FROM " ++ lines ++ joined ++ " WHERE l.l_orderkey > 700",
        "SELECT count(DISTINCT s.s_name) AS n, count(DISTINCT s.s_nationkey) AS m, sum(s.s_nationkey) AS x FROM " ++ lines ++ joined,
        "SELECT s.s_name, count(*) AS n, sum(l.l_orderkey) AS x, min(l.l_shipdate) AS y FROM " ++ lines ++ joined ++ " GROUP BY s.s_name",
        "SELECT s.s_nationkey, l.l_returnflag, count(*) AS n FROM " ++ lines ++ joined ++ " GROUP BY s.s_nationkey, l.l_returnflag",
        "SELECT DISTINCT s.s_nationkey FROM " ++ lines ++ joined ++ " WHERE l.l_orderkey % 11 = 5",
        "SELECT n.n_name, min(s.s_name) AS a, count(*) AS n FROM " ++ lines ++ joined ++ " JOIN " ++ nations ++
            " n ON s.s_nationkey{s} = n.n_nationkey GROUP BY n.n_name",
        "SELECT min(n.n_name) AS a, max(n.n_name) AS b FROM " ++ lines ++ joined ++ " LEFT JOIN " ++ nations ++
            " n ON s.s_nationkey{s} = n.n_nationkey",
        "SELECT s.s_name, l.l_orderkey FROM " ++ lines ++ joined ++ " WHERE l.l_orderkey % 97 = 3",
    }) |form| {
        const twice = comptime std.mem.count(u8, form, "{s}") == 2;
        const quick = comptime std.fmt.comptimePrint(form, if (twice) .{ "", "" } else .{""});
        const slow = comptime std.fmt.comptimePrint(form, if (twice) .{ slowly, slowly } else .{slowly});
        errdefer std.debug.print("in {s}\n", .{quick});
        const want = try runJoinJsonl(slow);
        defer t.allocator.free(want);
        try t.expectEqual(0, shapes.rowsBy(.join_by_entry));
        const got = try runJoinJsonl(quick);
        defer t.allocator.free(got);
        try t.expect(shapes.rowsBy(.join_by_entry) > 0);
        try t.expectEqualStrings(want, got);
    };
}

test "join: an all-NULL SUM group wins ORDER BY SUM DESC NULLS FIRST LIMIT 1 (review R12)" {
    const a: Table = .{ .name = "a", .k = &.{ 1, 2, 3, 3 }, .v = &.{ 10, 20, 30, 40 } };
    const b: Table = .{ .name = "b", .k = &.{ 2, 3 }, .v = &.{ 5, 15 } };
    // LEFT JOIN: group k=1 has no right match so sum(b.v) is NULL; k=2 has 5; k=3 has 30.
    try expect(
        &.{ a, b },
        "SELECT a.k, sum(b.v) AS s FROM $a LEFT JOIN $b ON a.k = b.k GROUP BY a.k ORDER BY s DESC NULLS FIRST LIMIT 1",
        "{\"k\":1,\"s\":null}\n",
    );
    try expect(
        &.{ a, b },
        "SELECT a.k, sum(b.v) AS s FROM $a LEFT JOIN $b ON a.k = b.k GROUP BY a.k ORDER BY s DESC NULLS LAST LIMIT 1",
        "{\"k\":3,\"s\":30}\n",
    );
    // INNER JOIN: every group matches right rows, and group k=1's summed column c.k is all-NULL (0 encodes NULL in Table).
    const c_tbl: Table = .{ .name = "c", .k = &.{ 0, 10, 20 }, .v = &.{ 1, 2, 3 } };
    try expect(
        &.{ a, c_tbl },
        "SELECT a.k, sum(c.k) AS s FROM $a JOIN $c ON a.k = c.v GROUP BY a.k ORDER BY s DESC NULLS FIRST LIMIT 1",
        "{\"k\":1,\"s\":null}\n",
    );
    try expect(
        &.{ a, c_tbl },
        "SELECT a.k, sum(c.k) AS s FROM $a JOIN $c ON a.k = c.v GROUP BY a.k ORDER BY s DESC NULLS LAST LIMIT 1",
        "{\"k\":3,\"s\":40}\n",
    );
}

test "regression: HAVING literal operands evaluate as literals, not SELECT column positions" {
    // Keys 2 and 3 would both match `k BETWEEN 2 AND 3` and `k IN (2, 3)` if `1` were misbound as SELECT position 1.
    const tbl: Table = .{ .name = "t", .k = &.{ 2, 3 }, .v = &.{ 10, 20 } };
    try expect(&.{tbl}, "SELECT k, count(*) AS c FROM $t GROUP BY k HAVING 1 BETWEEN 2 AND 3", "");
    try expect(&.{tbl}, "SELECT k, count(*) AS c FROM $t GROUP BY k HAVING 1 IN (2, 3)", "");
    try expect(&.{tbl}, "SELECT k, count(*) AS c FROM $t GROUP BY k HAVING 9 IS NULL", "");
    // Positive controls confirm the rows survive when the literal predicate is true.
    const both = "{\"k\":2,\"c\":1}\n{\"k\":3,\"c\":1}\n";
    try expect(&.{tbl}, "SELECT k, count(*) AS c FROM $t GROUP BY k HAVING 1 BETWEEN 1 AND 2 ORDER BY k", both);
    try expect(&.{tbl}, "SELECT k, count(*) AS c FROM $t GROUP BY k HAVING 1 IN (1, 2) ORDER BY k", both);
    try expect(&.{tbl}, "SELECT k, count(*) AS c FROM $t GROUP BY k HAVING 9 IS NOT NULL ORDER BY k", both);
}
