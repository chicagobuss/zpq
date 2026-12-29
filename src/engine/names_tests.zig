//! What a name in a query means. The exact spelling comes first. If nothing has it, the one thing does that differs in
//! letter case only, and two such things are ambiguous. An answer calls a column what its file or subquery calls it, and
//! an alias as it is written. The names of functions and types mean the same in any letter case.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");

const files = [_]query.MemoryFile{
    .{ .name = "two.csv", .bytes = "a,A,id\n1,30,7\n2,20,8\n3,10,8\n" },
    .{ .name = "upper.csv", .bytes = "ID,B\n7,70\n8,80\n" },
    .{ .name = "mixed.csv", .bytes = "a,B\n1,5\n2,5\n" },
    .{ .name = "cases.csv", .bytes = "xY,Xy\n1,2\n" },
    .{ .name = "quotes.csv", .bytes = "\"a\"\"b\",[n]\n1,2\n" },
    .{ .name = "it's.csv", .bytes = "a,b\n5,6\n" },
    .{ .name = "dup.csv", .bytes = "id,dup,q\n1,40,3\n2,10,1\n3,20,4\n4,30,2\n" },
    .{ .name = "days.csv", .bytes = "id,d\n1,2024-01-02\n2,2024-01-05\n" },
    .{ .name = "amount.csv", .bytes = "id,Amount,g\n1,5,1\n2,20,1\n3,8,2\n4,7,2\n" },
    .{ .name = "one.csv", .bytes = "x\n1\n" },
    .{ .name = "multi.csv", .bytes = "x\n1\n1\n" },
    .{ .name = "signed.csv", .bytes = "v,V,s\n-2,1,a\n2,3,A\n5,-3,\n" },
};

fn answered(a: std.mem.Allocator, source: query.Query.Source) ![]const u8 {
    var q: query.Query = undefined;
    q.initSource(t.allocator, source, null, .{}, null, null) catch |err| return @errorName(err);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = q.run(t.allocator, sink.sink()) catch |err| return @errorName(err);
    return std.mem.trimEnd(u8, out.written(), "\n");
}

/// Each query with its answer, or the name of its error.
fn expectAll(cases: []const [2][]const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (cases) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectEqualStrings(case[1], try answered(arena.allocator(), .{ .memory = .{ .sql = case[0], .files = &files } }));
    }
}

test "names: EXCLUDE prefers an exact spelling and otherwise drops all matches" {
    try expectAll(&.{
        .{ "SELECT * EXCLUDE (a) FROM 'two.csv' LIMIT 1", "{\"A\":30,\"id\":7}" },
        .{ "SELECT COLUMNS(* EXCLUDE (A)) FROM 'two.csv' LIMIT 1", "{\"a\":1,\"id\":7}" },
        .{ "SELECT t.* EXCLUDE (t.a) FROM 'two.csv' t LIMIT 1", "{\"A\":30,\"id\":7}" },
        .{ "SELECT * EXCLUDE (t.a) FROM 'one.csv' t CROSS JOIN 'mixed.csv' T", "ColumnsExcludeMissing" },
        .{ "SELECT * EXCLUDE (t.id) FROM 'two.csv' t JOIN 'upper.csv' u USING (id)", "UnsupportedQuery" },
        .{ "SELECT * EXCLUDE (o.id) FROM 'two.csv' t JOIN 'two.csv' u USING (id) CROSS JOIN 'one.csv' o", "ColumnsExcludeMissing" },
        .{ "SELECT * EXCLUDE (xy) FROM 'cases.csv'", "ColumnsNoMatch" },
    });
}

test "names: choose the table before looking for any of its columns" {
    const joined = " FROM 'two.csv' t JOIN 'upper.csv' T ON t.id = T.id LIMIT 1";
    const twice = " FROM 'one.csv' t CROSS JOIN 'mixed.csv' t LIMIT 1";
    try expectAll(&.{
        .{ "SELECT t.*" ++ joined, "{\"a\":1,\"A_1\":30,\"id\":7}" },
        .{ "SELECT T.*" ++ joined, "{\"ID\":7,\"B\":70}" },
        .{ "SELECT t.B" ++ joined, "UnknownColumn" },
        .{ "SELECT t.*" ++ twice, "AmbiguousColumn" },
        .{ "SELECT t.x" ++ twice, "AmbiguousColumn" },
        .{ "SELECT x" ++ twice, "{\"x\":1}" },
        .{ "SELECT COLUMNS('^x$')" ++ twice, "{\"x\":1}" },
        .{ "SELECT one.* FROM 'one.csv' CROSS JOIN 'one.csv'", "AmbiguousColumn" },
        .{ "SELECT tt.* FROM 'one.csv' tT CROSS JOIN 'mixed.csv' Tt", "AmbiguousColumn" },
    });
}

test "names: the exact spelling comes before one that differs in letter case" {
    try expectAll(&.{
        .{ "SELECT a FROM 'two.csv' LIMIT 1", "{\"a\":1}" },
        .{ "SELECT A FROM 'two.csv' LIMIT 1", "{\"A\":30}" },
        .{ "SELECT \"A\" FROM 'two.csv' LIMIT 1", "{\"A\":30}" },
        .{ "SELECT t.A AS x FROM 'two.csv' AS t WHERE t.a = 2", "{\"x\":20}" },
        .{ "SELECT id, sum(A) AS s FROM 'two.csv' WHERE a > 1 GROUP BY id", "{\"id\":8,\"s\":30}" },
        .{ "SELECT s.A FROM (SELECT * FROM 'two.csv') AS s ORDER BY s.a DESC LIMIT 1", "{\"A\":10}" },
        .{ "WITH s(q, Q) AS (SELECT a AS x, id AS y FROM 'two.csv') SELECT Q FROM s WHERE q = 1", "{\"Q\":7}" },
        // Both tables have one in some letter case, and only one of them has this one.
        .{ "SELECT ID FROM 'two.csv' AS t JOIN 'upper.csv' AS u ON id = ID WHERE a = 1", "{\"ID\":7}" },
        // The same for tables, and the table's spelling counts before the column's.
        .{ "SELECT p.a, P.B FROM 'two.csv' AS p JOIN 'mixed.csv' AS P ON p.a = P.a WHERE P.a > 1", "{\"a\":2,\"B\":5}" },
        .{ "SELECT p.id AS x, P.id AS y FROM (SELECT id FROM 'two.csv' WHERE a = 1) AS p CROSS JOIN (SELECT ID + 1 AS ID FROM 'upper.csv' WHERE B = 70) AS P", "{\"x\":7,\"y\":8}" },
        .{ "SELECT T.a AS x, T.A AS y FROM 'two.csv' AS t LIMIT 1", "{\"x\":1,\"y\":30}" },
    });
}

test "names: letter case doesn't count where nothing has the exact spelling" {
    try expectAll(&.{
        .{ "SELECT ID FROM 'two.csv' LIMIT 1", "{\"id\":7}" },
        .{ "SELECT Id AS Key FROM 'two.csv' LIMIT 1", "{\"Key\":7}" },
        .{ "SELECT T.ID FROM 'two.csv' AS t LIMIT 1", "{\"id\":7}" },
        .{ "SELECT KEY FROM (SELECT id AS Key FROM 'two.csv') AS s LIMIT 1", "{\"Key\":7}" },
        .{ "SELECT ID, count(*) AS n FROM 'two.csv' GROUP BY iD ORDER BY Id LIMIT 1", "{\"id\":7,\"n\":1}" },
        .{ "SELECT count(*) AS n FROM 'two.csv' JOIN 'upper.csv' USING (Id)", "{\"n\":3}" },
        .{ "SELECT XY FROM 'cases.csv'", "AmbiguousColumn" },
        .{ "SELECT * FROM 'cases.csv' ORDER BY xy", "AmbiguousColumn" },
        .{ "SELECT tt.a FROM 'two.csv' AS tT JOIN 'mixed.csv' AS Tt ON tT.a = Tt.a", "AmbiguousColumn" },
        .{ "SELECT nope FROM 'two.csv'", "UnknownColumn" },
    });
}

test "names: an expression is the same in any letter case of its functions and types" {
    try expectAll(&.{
        .{
            "SELECT ABS(v), count(*) FROM 'signed.csv' GROUP BY abs(v) ORDER BY Abs(v)",
            "{\"ABS(v)\":2,\"count(*)\":2}\n{\"ABS(v)\":5,\"count(*)\":1}",
        },
        // Each column is called as it was written, also where two are the same.
        .{
            "SELECT ABS(v), abs(v) + 1, count(*) AS n FROM 'signed.csv' GROUP BY abs(v) LIMIT 1",
            "{\"ABS(v)\":2,\"abs(v) + 1\":3,\"n\":2}",
        },
        .{
            "SELECT DISTINCT ABS(v), abs(v) AS b FROM 'signed.csv' ORDER BY Abs(v) DESC LIMIT 1",
            "{\"ABS(v)\":5,\"b\":5}",
        },
        .{ "SELECT count(*) AS n FROM 'signed.csv' GROUP BY ABS(v) HAVING abs(v) = 2", "{\"n\":2}" },
        .{
            "SELECT CAST(v AS BIGINT) AS k, sum(V) AS n FROM 'signed.csv' GROUP BY cast(v AS bigint) ORDER BY 1 LIMIT 1",
            "{\"k\":-2,\"n\":1}",
        },
        .{
            "SELECT TRY_CAST(s AS Integer) AS k, count(*) AS n FROM 'signed.csv' GROUP BY try_cast(s AS INTEGER)",
            "{\"k\":null,\"n\":3}",
        },
        .{ "SELECT DISTINCT v::DOUBLE AS k FROM 'signed.csv' ORDER BY v::double LIMIT 1", "{\"k\":-2}" },
        .{
            "SELECT ABS(v) AS k, GROUPING(abs(v)) AS g FROM 'signed.csv' GROUP BY ROLLUP (Abs(v)) ORDER BY g DESC LIMIT 1",
            "{\"k\":null,\"g\":1}",
        },
        .{
            "SELECT ABS(v) AS k, sum(count(*)) OVER (ORDER BY abs(v)) AS n FROM 'signed.csv' GROUP BY Abs(v) ORDER BY k",
            "{\"k\":2,\"n\":2}\n{\"k\":5,\"n\":3}",
        },
        .{
            "SELECT d + INTERVAL 1 DAY AS k FROM 'days.csv' GROUP BY d + interval 1 day ORDER BY 1 LIMIT 1",
            "{\"k\":1704240000000000}",
        },
        // In a join such a key leaves the names of the tables out of the names of the columns, as any other key does.
        .{
            "SELECT ABS(t.v), count(*) FROM 'signed.csv' AS t JOIN 'one.csv' ON x = 1 GROUP BY abs(t.v) ORDER BY 1 LIMIT 1",
            "{\"ABS(v)\":2,\"count(*)\":2}",
        },
        .{
            "SELECT ABS(t.v), sum(t.V) FROM 'signed.csv' AS t JOIN 'one.csv' ON x = 1 GROUP BY abs(t.v) HAVING Abs(t.v) = 2",
            "{\"ABS(v)\":2,\"sum(V)\":4}",
        },
    });
}

test "names: letter case tells texts and columns inside an expression apart" {
    try expectAll(&.{
        .{ "SELECT ABS(V) AS k, count(*) AS n FROM 'signed.csv' GROUP BY abs(v)", "ColumnMustBeGrouped" },
        .{ "SELECT ABS(\"V\") AS k FROM 'signed.csv' GROUP BY abs(\"v\")", "ColumnMustBeGrouped" },
        .{
            "SELECT ABS(v) AS x, abs(V) AS y FROM 'signed.csv' GROUP BY abs(v), ABS(V) ORDER BY 1, 2 LIMIT 1",
            "{\"x\":2,\"y\":1}",
        },
        .{ "SELECT COALESCE(s, 'x') AS k FROM 'signed.csv' GROUP BY coalesce(s, 'X')", "ColumnMustBeGrouped" },
        .{ "SELECT DISTINCT UPPER(s || 'a') AS k FROM 'signed.csv' ORDER BY upper(s || 'A')", "ColumnMustBeGrouped" },
        .{
            "SELECT max(CONCAT(s, 'a')) AS x, max(concat(s, 'A')) AS y FROM 'signed.csv'",
            "{\"x\":\"aa\",\"y\":\"aA\"}",
        },
        // `abs(t.v)` is a key and `ABS(t.V)` isn't, so the names of the tables stay in the names of the columns.
        .{
            "SELECT ABS(t.V), count(*) FROM 'signed.csv' AS t JOIN 'one.csv' ON x = 1 GROUP BY abs(t.v), t.V " ++
                "ORDER BY 1, 2 LIMIT 1",
            "{\"ABS(t.V)\":1,\"count(*)\":1}",
        },
        .{
            "SELECT ABS(t.v), count(*) FROM 'signed.csv' AS t JOIN 'one.csv' ON x = 1 GROUP BY abs(t.v), t.V " ++
                "HAVING ABS(t.V) > 0 ORDER BY 1, 2 LIMIT 1",
            "{\"ABS(t.v)\":2,\"count(*)\":1}",
        },
        // Two subqueries over different columns stay two values.
        .{
            "SELECT (SELECT MAX(ABS(v)) FROM 'signed.csv') AS x, (SELECT max(abs(V)) FROM 'signed.csv') AS y, count(*) AS n " ++
                "FROM 'one.csv' GROUP BY (SELECT MAX(ABS(v)) FROM 'signed.csv'), (SELECT max(abs(V)) FROM 'signed.csv')",
            "{\"x\":5,\"y\":3,\"n\":1}",
        },
    });
}

test "names: an alias and a column that differ in letter case only" {
    try expectAll(&.{
        .{ "SELECT a AS b, count(*) AS n FROM 'mixed.csv' GROUP BY b", "ColumnMustBeGrouped" },
        .{ "SELECT a AS A FROM 'two.csv' ORDER BY A DESC LIMIT 1", "{\"A\":3}" },
        .{ "SELECT id AS b FROM 'two.csv' ORDER BY A LIMIT 1", "{\"b\":8}" },
        .{ "SELECT a AS X FROM 'two.csv' ORDER BY x DESC LIMIT 1", "{\"X\":3}" },
    });
}

test "names: ORDER BY means an alias in any letters before it means a column" {
    try expectAll(&.{
        .{ "SELECT q AS \"Dup\" FROM 'dup.csv' ORDER BY dup DESC LIMIT 2", "{\"Dup\":4}\n{\"Dup\":3}" },
        .{ "SELECT DISTINCT q AS \"Dup\" FROM 'dup.csv' ORDER BY dup DESC LIMIT 2", "{\"Dup\":4}\n{\"Dup\":3}" },
        .{ "SELECT f.q AS \"Dup\" FROM 'dup.csv' AS f JOIN 'dup.csv' AS d ON f.id = d.id ORDER BY dup DESC LIMIT 1", "{\"Dup\":4}" },
        .{ "SELECT id, 0 - amount AS amount FROM 'amount.csv' ORDER BY amount LIMIT 1", "{\"id\":2,\"amount\":-20}" },
        .{ "SELECT g, sum(amount) AS amount FROM 'amount.csv' GROUP BY g ORDER BY amount LIMIT 1", "{\"g\":2,\"amount\":15}" },
        // A column that is only shown has no alias, and the one beside it is spelled so.
        .{ "SELECT A FROM 'two.csv' ORDER BY a DESC LIMIT 1", "{\"A\":10}" },
        .{ "SELECT A AS A FROM 'two.csv' ORDER BY a DESC LIMIT 1", "{\"A\":30}" },
    });
}

test "names: everywhere else a column in other letters comes before an alias" {
    try expectAll(&.{
        .{ "SELECT q AS \"Dup\" FROM 'dup.csv' ORDER BY dup + 0 DESC LIMIT 1", "{\"Dup\":3}" },
        .{ "SELECT id, 0 - amount AS amount FROM 'amount.csv' ORDER BY amount + 0 LIMIT 1", "{\"id\":1,\"amount\":-5}" },
        .{ "SELECT id, amount * 2 AS amount FROM 'amount.csv' WHERE amount > 10", "{\"id\":2,\"amount\":40}" },
        .{
            "SELECT count(*) AS n FROM (SELECT amount % 5 AS amount, count(*) AS n FROM 'amount.csv' GROUP BY amount) AS s",
            "{\"n\":4}",
        },
        .{ "SELECT g, sum(amount) AS amount FROM 'amount.csv' GROUP BY g HAVING sum(amount) > 20", "{\"g\":1,\"amount\":25}" },
    });
}

test "names: in HAVING and QUALIFY, an ungrouped column that is an alias means the alias" {
    try expectAll(&.{
        // HAVING: ungrouped column matching a SELECT alias falls back to that alias.
        .{ "SELECT sum(x) x FROM 'one.csv' HAVING x > 0", "{\"x\":1}" },
        .{ "SELECT sum(x) \"x\" FROM 'one.csv' HAVING \"x\" > 0", "{\"x\":1}" },
        .{ "SELECT x % 2 AS k, sum(x) x FROM 'one.csv' GROUP BY k HAVING x > 0", "{\"k\":1,\"x\":1}" },
        .{ "SELECT sum(x) + 5 x FROM 'one.csv' HAVING sum(x) > 0 AND x > 5", "{\"x\":6}" },
        .{ "SELECT g, sum(amount) AS amount FROM 'amount.csv' GROUP BY g HAVING amount > 20", "{\"g\":1,\"amount\":25}" },
        .{ "SELECT x + 1 AS x, sum(x) s FROM 'one.csv' GROUP BY x + 1 HAVING x = 2", "{\"x\":2,\"s\":1}" },
        .{ "SELECT count(*) AS x FROM 'one.csv' HAVING x = 1", "{\"x\":1}" },
        // A space in a name counts.
        .{ "SELECT x % 2 AS \" k\", sum(x) AS s FROM 'one.csv' GROUP BY \" k\" HAVING \" k\" = 1", "{\" k\":1,\"s\":1}" },
        .{ "SELECT x % 2 AS \" k\", sum(x) AS s FROM 'one.csv' GROUP BY k", "UnknownColumn" },
        .{ "SELECT sum(x) x FROM 'one.csv' HAVING x > 1", "" },
        .{ "SELECT x % 2 AS k, sum(x) x FROM 'multi.csv' GROUP BY k HAVING max(x) = 1 AND x = 2", "{\"k\":1,\"x\":2}" },
        // HAVING: grouped columns, key expressions, aggregate inputs/filters, and qualified names stay columns.
        .{ "SELECT x + 1 AS x, sum(x) s FROM 'one.csv' GROUP BY x HAVING x = 1", "{\"x\":2,\"s\":1}" },
        .{ "SELECT x % 2 AS k, sum(x) x FROM 'one.csv' GROUP BY k HAVING max(x) > 0", "{\"k\":1,\"x\":1}" },
        .{ "SELECT x % 2 AS k, sum(x) x FROM 'multi.csv' GROUP BY k HAVING x % 2 = 1", "{\"k\":1,\"x\":2}" },
        .{ "SELECT x % 2 AS k, sum(x) x FROM 'multi.csv' GROUP BY k HAVING count(*) FILTER (WHERE x = 1) = 2", "{\"k\":1,\"x\":2}" },
        .{ "SELECT sum(x) x FROM 'one.csv' t HAVING t.x > 0", "ColumnMustBeGrouped" },
        .{ "SELECT x % 2 AS k, sum(x) AS y FROM 'one.csv' GROUP BY k HAVING x > 0", "ColumnMustBeGrouped" },
        .{ "SELECT x % 2 AS k, row_number() OVER (ORDER BY x % 2) AS x FROM 'one.csv' GROUP BY k HAVING x = 1", "WindowNotSupported" },
        // QUALIFY: ungrouped query keeps column-first; grouped query falls back on ungrouped column aliases only.
        .{ "SELECT sum(x) OVER () + 5 AS x FROM 'one.csv' QUALIFY x > 5", "" },
        .{ "SELECT sum(x) AS x, row_number() OVER () AS rn FROM 'one.csv' QUALIFY x > 0", "{\"x\":1,\"rn\":1}" },
        .{ "SELECT x % 2 AS k, sum(x) AS x, row_number() OVER (ORDER BY x % 2) AS rn FROM 'multi.csv' GROUP BY k QUALIFY x = 2", "{\"k\":1,\"x\":2,\"rn\":1}" },
        .{ "SELECT x % 2 AS k, sum(x) AS x FROM 'multi.csv' GROUP BY k QUALIFY row_number() OVER (ORDER BY x) = 1", "{\"k\":1,\"x\":2}" },
        .{ "SELECT x % 2 AS k, row_number() OVER (ORDER BY x % 2) AS x FROM 'one.csv' GROUP BY k QUALIFY x = 1", "{\"k\":1,\"x\":1}" },
        .{ "SELECT x + 1 AS x, sum(x) s, row_number() OVER () AS rn FROM 'one.csv' GROUP BY x QUALIFY x = 1", "{\"x\":2,\"s\":1,\"rn\":1}" },
        .{ "SELECT x % 2 AS k, sum(x) AS x, row_number() OVER () AS rn FROM 'multi.csv' GROUP BY k QUALIFY max(x) = 1", "{\"k\":1,\"x\":2,\"rn\":1}" },
        .{ "SELECT sum(x) AS x, row_number() OVER () AS rn FROM 'one.csv' t QUALIFY t.x > 0", "ColumnMustBeGrouped" },
    });
}

test "names: a subquery's own column hides one of the query around it in any letter case" {
    try expectAll(&.{
        .{
            "SELECT a FROM 'two.csv' AS t WHERE EXISTS (SELECT 1 FROM 'upper.csv' AS u WHERE u.ID = t.id AND id > 7) ORDER BY a",
            "{\"a\":2}\n{\"a\":3}",
        },
        .{ "SELECT a FROM 'two.csv' AS t WHERE EXISTS (SELECT 1 FROM 'upper.csv' AS u WHERE u.ID = t.id AND a = 3)", "{\"a\":3}" },
    });
}

test "names: a star keeps those of one table and gives others one of their own" {
    try expectAll(&.{
        .{ "SELECT * FROM 'two.csv' LIMIT 1", "{\"a\":1,\"A\":30,\"id\":7}" },
        .{ "SELECT * FROM (SELECT * FROM 'two.csv') AS s ORDER BY A LIMIT 1", "{\"a\":3,\"A\":10,\"id\":8}" },
        .{ "SELECT *, * FROM 'two.csv' LIMIT 1", "{\"a\":1,\"A\":30,\"id\":7,\"a_1\":1,\"A_1\":30,\"id_1\":7}" },
        .{
            "SELECT * FROM 'two.csv' AS t JOIN 'upper.csv' AS u ON t.id = u.ID WHERE a = 1",
            "{\"a\":1,\"A_1\":30,\"id\":7,\"ID_1\":7,\"B\":70}",
        },
        // Two that are asked for by name can't be told apart by letter case alone, as before.
        .{ "SELECT a, A FROM 'two.csv'", "DuplicateOutputColumn" },
        .{ "SELECT *, id AS ID FROM 'two.csv'", "DuplicateOutputColumn" },
    });
}

test "names: an alias is what its quotes hold" {
    try expectAll(&.{
        .{
            "SELECT id AS [n], id AS \"b c\", id AS 'd', id AS `e`, id AS \"f\"\"g\", id AS `h``i` FROM 'two.csv' LIMIT 1",
            "{\"n\":7,\"b c\":7,\"d\":7,\"e\":7,\"f\\\"g\":7,\"h`i\":7}",
        },
        .{ "SELECT id AS \"[n]\", a AS \"'q'\" FROM 'two.csv' LIMIT 1", "{\"[n]\":7,\"'q'\":1}" },
        .{ "SELECT id AS [n] FROM 'two.csv' ORDER BY [n] DESC LIMIT 1", "{\"n\":8}" },
        .{ "SELECT id AS \"f\"\"g\" FROM 'two.csv' ORDER BY \"f\"\"g\" DESC LIMIT 1", "{\"f\\\"g\":8}" },
        .{ "SELECT `n` FROM (SELECT id AS [n] FROM 'two.csv') AS [s] LIMIT 1", "{\"n\":7}" },
        .{ "SELECT [s].n FROM (SELECT id AS n FROM 'two.csv') AS \"s\" LIMIT 1", "{\"n\":7}" },
        .{ "WITH \"w\"\"1\"(\"c\"\"1\", [d]) AS (SELECT id, a FROM 'two.csv') SELECT \"c\"\"1\", d FROM \"w\"\"1\" LIMIT 1", "{\"c\\\"1\":7,\"d\":1}" },
        .{ "SELECT \"a\"\"b\", \"[n]\" FROM 'quotes.csv'", "{\"a\\\"b\":1,\"[n]\":2}" },
    });
}

test "names: the quotes of a table's name are taken off once" {
    try expectAll(&.{
        .{ "SELECT \"it's\".a FROM 'it''s.csv'", "{\"a\":5}" },
        .{ "SELECT \"t\"\"1\".a FROM 'two.csv' AS \"t\"\"1\" LIMIT 1", "{\"a\":1}" },
        .{ "SELECT \"\"\"q\"\"\".id FROM 'two.csv' AS \"\"\"q\"\"\" LIMIT 1", "{\"id\":7}" },
        .{ "SELECT q.id FROM 'two.csv' AS \"\"\"q\"\"\"", "UnknownColumn" },
        .{ "SELECT \"\"\"q\"\"\".* FROM 'it''s.csv' AS \"\"\"q\"\"\"", "{\"a\":5,\"b\":6}" },
        .{ "WITH \"w\"\"1\" AS (SELECT a FROM 'it''s.csv') SELECT \"w\"\"1\".a FROM \"w\"\"1\"", "{\"a\":5}" },
        .{ "SELECT \"s\"\"1\".a FROM (SELECT a FROM 'it''s.csv') AS \"s\"\"1\"", "{\"a\":5}" },
    });
}

/// The names of the columns, or that of the error.
fn called(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var q: query.Query = undefined;
    q.initSource(t.allocator, .{ .memory = .{ .sql = sql, .files = &files } }, null, .{}, null, null) catch |err| return @errorName(err);
    defer q.deinit();
    var out: std.ArrayList(u8) = .empty;
    for (q.schema(), 0..) |field, i| {
        if (i > 0) try out.appendSlice(a, " | ");
        try out.appendSlice(a, field.name);
    }
    return out.items;
}

fn expectNames(from: []const u8, cases: []const [3][]const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (cases) |case| {
        const sql = try std.mem.concat(arena.allocator(), u8, &.{ "SELECT ", case[0], " FROM ", from, " ", case[1] });
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectEqualStrings(case[2], try called(arena.allocator(), sql));
    }
}

test "names: a column without an alias is called as DuckDB prints it, and among groups by its text" {
    try expectNames("'amount.csv' AS f", &.{
        .{ "id - 1, -g", "", "(id - 1) | (-(g))" },
        .{ "DISTINCT id - 1, -g", "", "id - 1 | -g" },
        .{ "g * 2", "GROUP BY g", "g * 2" },
        .{ "f.g * 2, max(f.id), count(*)", "GROUP BY f.g", "g * 2 | max(id) | count(*)" },
        .{ "g % 2, sum(id)", "GROUP BY ALL", "g % 2 | sum(id)" },
        .{ "abs(g), count(*)", "GROUP BY abs(g)", "abs(g) | count(*)" },
        .{ "coalesce(f.g, 0) AS k, coalesce(f.g, 0), count(*)", "GROUP BY coalesce(f.g, 0)", "k | coalesce(g, 0) | count(*)" },
        .{ "count(*)", "GROUP BY ALL", "count" },
    });
}

test "names: an aggregate goes by its function alone if nothing is grouped or computed from it but arithmetic" {
    try expectNames("'amount.csv' AS f", &.{
        .{ "sum(f.id), MAX(g)", "", "sum | MAX" },
        .{ "sum(id), sum(g), min(g)", "", "sum(id) | sum(g) | min" },
        .{ "sum(id), g AS sum", "GROUP BY g", "sum(id) | sum" },
        .{ "count(*), count(*) + 1", "", "count | count(*) + 1" },
        .{ "count(*), round(sum(id) / 2, 1)", "", "count | round(sum(id) / 2, 1)" },
        .{ "count(*), 1", "", "count(*) | 1" },
        .{ "count(*), coalesce(sum(f.id), 0)", "", "count(*) | coalesce(sum(id), 0)" },
        .{ "sum(id)", "HAVING count(*) > 1 AND min(g) IS NOT NULL", "sum" },
        .{ "sum(id)", "HAVING count(*) % 2 = 0", "sum(id)" },
    });
}

test "names: a window over groups is called as it is written, without a frame that nobody wrote" {
    try expectNames("'amount.csv' AS f", &.{
        .{ "g, rank() OVER (ORDER BY count(*))", "GROUP BY g", "g | rank() OVER (ORDER BY count(*))" },
        .{ "sum(count(*)) OVER (), max(sum(f.id)) OVER (PARTITION BY f.g)", "GROUP BY g", "sum(count(*)) OVER () | max(sum(id)) OVER (PARTITION BY g)" },
        .{
            "sum(count(*)) OVER (ORDER BY g ROWS UNBOUNDED PRECEDING)",                         "GROUP BY g",
            "sum(count(*)) OVER (ORDER BY g ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        },
    });
    try expectNames("'amount.csv' AS f JOIN 'dup.csv' AS d ON f.id = d.id", &.{
        .{ "f.g, rank() OVER (ORDER BY sum(f.Amount))", "GROUP BY f.g", "g | rank() OVER (ORDER BY sum(Amount))" },
        .{ "f.g % 2, rank() OVER (ORDER BY f.g)", "GROUP BY f.g", "f.g % 2 | rank() OVER (ORDER BY f.g)" },
    });
}

test "names: an INTERVAL in a frame stays as it is written" {
    try expectNames("'days.csv' AS f", &.{
        .{
            "count(*) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND interval '2 days' FOLLOWING)", "",
            "count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL '2 days' FOLLOWING)",
        },
        .{
            "sum(count(*)) OVER (ORDER BY f.d RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND CURRENT ROW)", "GROUP BY d",
            "sum(count(*)) OVER (ORDER BY d RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND CURRENT ROW)",
        },
    });
}

test "names: in a join the tables' names stay where something is computed from the groups" {
    try expectNames("'amount.csv' AS f JOIN 'dup.csv' AS d ON f.id = d.id", &.{
        .{ "f.id * 2, d.q", "", "(f.id * 2) | q" },
        .{ "f.id * 2, 1", "", "f.id * 2 | 1" },
        .{ "DISTINCT f.id * 2, d.q", "", "id * 2 | q" },
        .{ "sum(f.Amount), sum(d.dup)", "", "sum(Amount) | sum(dup)" },
        .{ "sum(f.Amount), coalesce(min(d.q), 0)", "", "sum(f.Amount) | coalesce(min(d.q), 0)" },
        .{ "f.g, sum(f.Amount) / count(*)", "GROUP BY f.g", "g | sum(Amount) / count(*)" },
        .{ "f.g * 2, count(*)", "GROUP BY f.g", "f.g * 2 | count(*)" },
        .{ "f.g, sum(f.Amount)", "GROUP BY f.g HAVING sum(d.q) % 2 = 0", "g | sum(f.Amount)" },
        // Without them two would be called the same.
        .{ "f.g, sum(f.id), sum(d.id)", "GROUP BY f.g", "g | sum(f.id) | sum(d.id)" },
    });
}

test "names: flags follow the same rule" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    for (files) |file| try tmp.dir.writeFile(t.io, .{ .sub_path = file.name, .data = file.bytes });
    const two = try tmp.dir.realPathFileAlloc(t.io, "two.csv", a);
    const quotes = try tmp.dir.realPathFileAlloc(t.io, "quotes.csv", a);
    for ([_]struct { @FieldType(query.Query.Source, "flags"), []const u8 }{
        .{ .{ .inputs = &.{two}, .columns = "A", .limit = 1 }, "{\"A\":30}" },
        .{ .{ .inputs = &.{two}, .columns = "a,A", .limit = 1 }, "{\"a\":1,\"A\":30}" },
        .{ .{ .inputs = &.{two}, .columns = "ID", .limit = 1 }, "{\"id\":7}" },
        .{ .{ .inputs = &.{two}, .columns = "ID", .filter = "A < 20" }, "{\"id\":8}" },
        .{ .{ .inputs = &.{two}, .select = "ID, A, a AS X", .limit = 1 }, "{\"id\":7,\"A\":30,\"X\":1}" },
        .{ .{ .inputs = &.{two}, .select = "id AS \"[n]\", a AS \"\"\"q\"\"\"", .limit = 1 }, "{\"[n]\":7,\"\\\"q\\\"\":1}" },
        .{ .{ .inputs = &.{two}, .group_by = "ID", .aggregate = "sum(A) AS s", .filter = "a = 1" }, "{\"id\":7,\"s\":30}" },
        .{
            .{ .inputs = &.{two}, .group_by = "ID", .aggregate = "sum(A) AS s", .filter = "a = 1", .column_order = "S,\"id\"" },
            "{\"S\":30,\"id\":7}",
        },
        .{
            .{ .inputs = &.{two}, .group_by = "id", .aggregate = "sum(A)", .filter = "a = 1", .column_order = "sum(A),id" },
            "{\"sum(A)\":30,\"id\":7}",
        },
        .{
            .{ .inputs = &.{two}, .group_by = "id", .aggregate = "sum(A)", .filter = "a = 1", .column_order = "id,SUM" },
            "{\"id\":7,\"SUM\":30}",
        },
        .{
            .{ .inputs = &.{two}, .group_by = "id", .aggregate = "sum(A) AS s", .filter = "a = 1", .column_order = "id AS \"k k\",s" },
            "{\"k k\":7,\"s\":30}",
        },
        .{ .{ .inputs = &.{quotes}, .columns = "\"a\"\"b\"" }, "{\"a\\\"b\":1}" },
        .{ .{ .inputs = &.{quotes}, .select = "\"a\"\"b\" AS x", .filter = "\"a\"\"b\" = 1" }, "{\"x\":1}" },
    }) |case| try t.expectEqualStrings(case[1], try answered(a, .{ .flags = case[0] }));
}

test "names: a field of a group is found by the same rule and shown as its file spells it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const nested = "ci/fixtures/parquet/struct_fields.parquet";
    for ([_][]const u8{ "ST.A", "St.a" }) |name| {
        const sql = try std.fmt.allocPrint(arena.allocator(), "SELECT {s} FROM '{s}' AS x WHERE ID = 1", .{ name, nested });
        const got = try answered(arena.allocator(), .{ .sql = sql });
        try t.expect(std.mem.startsWith(u8, got, "{\"st.a\":"));
    }
    for ([_][2][]const u8{
        .{ "SELECT ST.xY AS a, St.Xy AS b FROM $ AS q", "{\"a\":1,\"b\":2}" },
        .{ "SELECT Q.ST.xY AS a, q.\"st.Xy\" AS b FROM $ AS q", "{\"a\":1,\"b\":2}" },
        .{ "SELECT Q.xY FROM $ AS q WHERE Xy = 2", "{\"st.xY\":1}" },
        .{ "SELECT ST.Xy FROM $ AS st", "{\"st.Xy\":2}" },
        .{ "SELECT st.xy FROM $", "AmbiguousColumn" },
        .{ "SELECT ST.XY FROM $ AS st", "AmbiguousColumn" },
        .{ "SELECT q.st.xy FROM $ AS q", "AmbiguousColumn" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const sql = try std.mem.replaceOwned(u8, arena.allocator(), case[0], "$", "'ci/fixtures/parquet/cased_fields.parquet'");
        try t.expectEqualStrings(case[1], try answered(arena.allocator(), .{ .sql = sql }));
    }
}

test "names: a column in other letters comes before a field of a group, and a group isn't a column in other letters" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const from = "(SELECT id AS A, id AS ID, st FROM 'ci/fixtures/parquet/struct_fields.parquet') AS s";
    for ([_][2][]const u8{
        .{ "SELECT a FROM " ++ from ++ " WHERE id = 1", "{\"A\":1}" },
        .{ "SELECT max(a) - max(id) AS n FROM " ++ from, "{\"n\":0}" },
        .{ "SELECT count(*) AS n FROM (SELECT id AS ST, st FROM 'ci/fixtures/parquet/struct_fields.parquet') AS s WHERE st = 1", "NestedColumnSelected" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectEqualStrings(case[1], try answered(arena.allocator(), .{ .sql = case[0] }));
    }
}

test "names: a table of a WITH that nobody reads isn't looked at" {
    try expectAll(&.{
        .{ "WITH u AS (SELECT * FROM 'missing.csv') SELECT count(*) AS n FROM 'two.csv'", "{\"n\":3}" },
        .{ "WITH u AS (SELECT nope FROM 'two.csv') SELECT count(*) AS n FROM 'two.csv'", "{\"n\":3}" },
        .{ "WITH u AS (SELECT nope(a) AS x FROM 'two.csv') SELECT count(*) AS n FROM 'two.csv'", "{\"n\":3}" },
        // Only another one that nobody reads names it.
        .{ "WITH u AS (SELECT * FROM 'missing.csv'), v AS (SELECT * FROM u) SELECT count(*) AS n FROM 'two.csv'", "{\"n\":3}" },
        .{ "WITH u AS (SELECT * FROM 'missing.csv'), v AS (SELECT a FROM 'two.csv') SELECT sum(a) AS n FROM V", "{\"n\":6}" },
        // The inner one of that name is meant.
        .{ "WITH u AS (SELECT * FROM 'missing.csv') SELECT n FROM (WITH U AS (SELECT count(*) AS n FROM 'two.csv') SELECT * FROM u) AS s", "{\"n\":3}" },
        .{ "SELECT n FROM (WITH u AS (SELECT * FROM 'missing.csv') SELECT count(*) AS n FROM 'two.csv') AS s", "{\"n\":3}" },
        .{ "WITH u AS (SELECT * FROM 'missing.csv') SELECT min(a) AS n FROM 'two.csv' UNION ALL SELECT max(a) AS n FROM 'two.csv'", "{\"n\":1}\n{\"n\":3}" },
        .{ "WITH u AS (SELECT a FROM 'two.csv') SELECT min(a) AS n FROM 'two.csv' UNION ALL SELECT max(a) AS n FROM u", "{\"n\":1}\n{\"n\":3}" },
        // It is read wherever its name stands.
        .{ "WITH u AS (SELECT nope FROM 'two.csv') SELECT count(*) AS n FROM u", "UnknownColumn" },
        .{ "WITH u AS (SELECT nope FROM 'two.csv'), v AS (SELECT * FROM u) SELECT count(*) AS n FROM v", "UnknownColumn" },
        .{ "WITH u AS (SELECT nope FROM 'two.csv') SELECT count(*) AS n FROM 'two.csv' WHERE a IN (SELECT * FROM u)", "UnknownColumn" },
        .{ "WITH u AS (SELECT nope FROM 'two.csv') SELECT (SELECT max(nope) FROM u) AS n FROM 'two.csv'", "UnknownColumn" },
        .{ "WITH u AS (SELECT nope FROM 'two.csv') SELECT n FROM (WITH v AS (SELECT * FROM u) SELECT count(*) AS n FROM v) AS s", "UnknownColumn" },
        .{ "WITH u AS (SELECT nope FROM 'two.csv') SELECT a AS n FROM 'two.csv' UNION ALL SELECT nope AS n FROM u", "UnknownColumn" },
        // A name in single quotes is always a file's.
        .{ "WITH \"two.csv\" AS (SELECT * FROM 'missing.csv') SELECT count(*) AS n FROM 'two.csv'", "{\"n\":3}" },
        .{ "WITH \"two.csv\" AS (SELECT * FROM 'missing.csv'), v AS (SELECT a FROM 'two.csv') SELECT sum(a) AS n FROM v", "{\"n\":6}" },
        .{ "WITH \"two.csv\" AS (SELECT nope FROM 'two.csv') SELECT count(*) AS n FROM \"two.csv\"", "UnknownColumn" },
        // Two of one name are one too many, read or not.
        .{ "WITH u AS (SELECT a FROM 'two.csv'), U AS (SELECT id FROM 'two.csv') SELECT count(*) AS n FROM 'two.csv'", "CteDuplicate" },
    });
}

test "names: the name of a computed group can be read outside" {
    try expectAll(&.{
        .{
            "SELECT \"abs(g)\" AS k, n FROM (SELECT abs(g), count(*) AS n FROM 'amount.csv' GROUP BY abs(g)) AS s ORDER BY k",
            "{\"k\":1,\"n\":2}\n{\"k\":2,\"n\":2}",
        },
    });
}
