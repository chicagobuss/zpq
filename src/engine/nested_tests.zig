//! Fields of groups as ordinary columns. `struct_fields.parquet` has groups in every mix of optional and required, with
//! NULL at each level, and `struct_fields_flat.parquet` the same rows in flat columns with the same labels. So the same
//! words have to give the same answer over both.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const parquet = @import("output/parquet.zig");
const column = @import("../core/consumer/column.zig");
const column_view = @import("../core/parquet/column_view.zig");
const fast = @import("../core/writer/fastpath.zig");
const metadata = @import("../core/parquet/metadata.zig");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const Diag = @import("../core/diag.zig").Diag;
const Settings = @import("choose.zig").Settings;

const dir = "ci/fixtures/parquet/";
const nested = dir ++ "struct_fields.parquet";
const flat = dir ++ "struct_fields_flat.parquet";
/// Field `a` of `st` is a text here.
const other = dir ++ "struct_fields_text.parquet";
const twin = dir ++ "dotted_twin.parquet";
/// Of its columns and the fields of its struct `a`, each is 1 in one row and 0 in the others, so `id` tells them apart.
const clashing = dir ++ "clashing_names.parquet";

/// What a query writes, or the name of its error.
fn answer(a: std.mem.Allocator, source: query.Query.Source, settings: Settings, diag: ?*Diag) ![]const u8 {
    var q: query.Query = undefined;
    q.initSource(t.allocator, source, null, settings, null, diag) catch |err| return @errorName(err);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = q.run(t.allocator, sink.sink()) catch |err| return @errorName(err);
    return out.written();
}

fn over(a: std.mem.Allocator, words: []const u8, file: []const u8) ![]const u8 {
    return std.mem.replaceOwned(u8, a, words, "$", try std.fmt.allocPrint(a, "'{s}'", .{file}));
}

test "engine nested: a field answers like a flat column with the same values" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{
        "SELECT * FROM $",
        "SELECT * FROM $ WHERE st.a = 57",
        "SELECT * FROM $ WHERE st.a IS NULL",
        "SELECT * FROM $ WHERE st.a > 250",
        "SELECT * FROM $ WHERE st.a > 1000",
        "SELECT * FROM $ WHERE st.deep.r IS NULL AND st.s IS NOT NULL",
        "SELECT st.deep.x, st.deep.r, id FROM $ WHERE st.deep.x IS NOT NULL AND st.deep.r < -100",
        "SELECT st.s FROM $ WHERE st.s LIKE '%1' OR req.o = 4",
        "SELECT req.n, req.o FROM $ WHERE req.n < 2",
        "SELECT st.a + req.n AS both FROM $ WHERE id < 20",
        "SELECT count(*) AS n, count(st.a) AS a, count(st.deep.x) AS x, count(st.deep.r) AS r, count(req.n) AS q FROM $",
        "SELECT min(st.a) AS lo, max(st.a) AS hi, sum(st.deep.x) AS s, min(st.s) AS t, max(st.f) AS f FROM $",
        "SELECT max(st.deep.r), min(st.s) FROM $",
        "SELECT st.s, count(*) AS n, sum(st.a) AS a FROM $ GROUP BY st.s ORDER BY st.s NULLS FIRST",
        "SELECT st.s AS k, count(*) AS n FROM $ WHERE st.a IS NOT NULL GROUP BY k ORDER BY n DESC, k",
        "SELECT DISTINCT st.s FROM $ ORDER BY st.s",
        "SELECT * FROM $ ORDER BY st.a DESC NULLS LAST, id LIMIT 7",
        "SELECT id, st.f FROM $ ORDER BY st.f DESC, id LIMIT 5",
        "SELECT x.id, v FROM $ x JOIN (SELECT id, st.deep.x AS v FROM $) y ON x.id = y.id WHERE x.id < 30",
        "SELECT x.id FROM (SELECT * FROM $) x WHERE st.a IN (SELECT req.o FROM $) ORDER BY x.id",
        "SELECT st.a, st.s FROM (SELECT id, st.a, st.s FROM $) q WHERE q.id > 280",
        "WITH q AS (SELECT st.a, st.deep.x AS x FROM $) SELECT st.a, x FROM q WHERE x > 2900",
        "SELECT st.a FROM $ WHERE id < 9 UNION ALL SELECT st.deep.x FROM $ WHERE id < 9",
        "SELECT ST.A, St.Deep.X FROM $ WHERE id = 1",
    }) |words| {
        errdefer std.debug.print("{s}\n", .{words});
        const have = try over(a, words, nested);
        const want = try answer(a, .{ .sql = try over(a, words, flat) }, .{ .scan_all = true }, null);
        // No row, or no error at least.
        try t.expect(want.len == 0 or want[0] == '{');
        for ([_]usize{ 1, 8, 32 }) |workers| for ([_]?usize{ null, 16 << 20 }) |memory| {
            const got = try answer(a, .{ .sql = have }, .{ .workers = workers, .all_workers = true, .memory = memory }, null);
            try t.expectEqualStrings(want, got);
        };
    }
}

test "engine nested: a field is called by its path, its group is none, and quotes keep it apart from a flat column" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][2][]const u8{
        .{ "SELECT st.a FROM $ WHERE id = 2", "{\"st.a\":2}\n" },
        .{ "SELECT \"st\".\"a\" FROM $ WHERE id = 2", "{\"st.a\":2}\n" },
        .{ "SELECT \"st\".a, st.\"s\" FROM $ WHERE id = 2", "{\"st.a\":2,\"st.s\":\"t2\"}\n" },
        .{ "SELECT \"st\".\"deep\".\"x\" FROM $ WHERE id = 2", "{\"st.deep.x\":20}\n" },
        .{ "SELECT \"st.a\", \"x\" FROM $ WHERE \"St.A\" = 2", "{\"st.a\":2,\"st.deep.x\":20}\n" },
        .{ "SELECT \"st.deep\" FROM $", "UnknownColumn" },
        .{ "SELECT a, x FROM $ WHERE s = 't2' AND id < 9", "{\"st.a\":2,\"st.deep.x\":20}\n" },
        // An alias comes before a field that is only named by its last name.
        .{ "SELECT id AS x FROM $ WHERE id < 5 ORDER BY x DESC LIMIT 1", "{\"x\":4}\n" },
        // The table in front of the dot comes before the group.
        .{ "SELECT st.id FROM $ st WHERE st.id = 2 AND st.a = 2", "{\"id\":2}\n" },
        .{ "SELECT st FROM $", "NestedColumnSelected" },
        .{ "SELECT count(st) AS n FROM $", "NestedColumnSelected" },
        .{ "SELECT id FROM $ WHERE st = 1", "NestedColumnSelected" },
        .{ "SELECT st.deep FROM $", "NestedColumnSelected" },
        .{ "SELECT req FROM $ UNION ALL SELECT req FROM $", "NestedColumnSelected" },
        .{ "SELECT req FROM $ UNION ALL SELECT req.n, st.a FROM $", "NestedColumnSelected" },
        .{ "SELECT req.n, st.a FROM $ UNION ALL SELECT req FROM $", "NestedColumnSelected" },
        .{ "SELECT n FROM (SELECT id AS n, req FROM $ UNION ALL SELECT id, req.n, st.a FROM $) q", "NestedColumnSelected" },
        .{ "SELECT st.b FROM $", "UnknownColumn" },
        .{ "SELECT q.st.a, \"q\".\"req\".\"n\", Q.ST.S FROM $ q WHERE q.st.a = 2", "{\"st.a\":2,\"req.n\":2,\"st.s\":\"t2\"}\n" },
        .{ "SELECT q.st.b FROM $ q", "UnknownColumn" },
        .{ "SELECT p.st.a FROM $ q", "UnknownColumn" },
        .{ "SELECT q.deep.x FROM $ q", "UnknownColumn" },
        .{ "SELECT st.a.b FROM $", "UnknownColumn" },
        .{ "SELECT st.a, st.a FROM $", "DuplicateOutputColumn" },
        .{ "SELECT st.a FROM $ x JOIN $ y ON x.id = y.id", "AmbiguousColumn" },
        // The answer of a subquery has columns with names of their own.
        .{ "SELECT a FROM (SELECT st.a FROM $) q", "UnknownColumn" },
        .{ "SELECT \"st\".\"a\" FROM (SELECT st.a FROM $) q", "UnknownColumn" },
        // A group is one column to who names them all, and its fields go by its new name.
        .{ "SELECT k FROM (SELECT * FROM $) q(k, l) WHERE l = 2", "NestedColumnSelected" },
        .{ "SELECT k, l.a FROM (SELECT * FROM $) q(k, l) WHERE l.a = 2", "{\"k\":2,\"l.a\":2}\n" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectEqualStrings(case[1], try answer(a, .{ .sql = try over(a, case[0], nested) }, .{}, null));
    }
    const field = "\"\\\"a\\\".\\\"b\\\"\"";
    for ([_][2][]const u8{
        .{ "SELECT a.b FROM $ LIMIT 1", "{\"a.b\":1}\n" },
        .{ "SELECT \"a.b\" FROM $ LIMIT 1", "{\"a.b\":1}\n" },
        .{ "SELECT \"a\".\"b\" FROM $ LIMIT 1", "{" ++ field ++ ":10}\n" },
        .{ "SELECT \"a\".b FROM $ LIMIT 1", "{" ++ field ++ ":10}\n" },
        .{ "SELECT b FROM $ LIMIT 1", "{" ++ field ++ ":10}\n" },
        .{ "SELECT * FROM $", "{\"a.b\":1," ++ field ++ ":10}\n{\"a.b\":null," ++ field ++ ":20}\n{\"a.b\":3," ++ field ++ ":null}\n" },
        .{ "SELECT \"a\".\"b\" FROM (SELECT * FROM $) q LIMIT 1", "{" ++ field ++ ":10}\n" },
        .{ "SELECT a.b FROM $ WHERE \"a\".\"b\" > 10", "{\"a.b\":null}\n" },
        // With a table `a`, `a.b` is something in it, and the column with the dot in its name only if nothing else is.
        .{ "SELECT a.b FROM $ a LIMIT 1", "{" ++ field ++ ":10}\n" },
        .{ "SELECT A.b, \"a.b\" FROM $ a LIMIT 1", "{" ++ field ++ ":10,\"a.b\":1}\n" },
        .{ "SELECT a.\"a.b\" FROM $ a LIMIT 1", "{\"a.b\":1}\n" },
        .{ "SELECT a.b FROM (SELECT \"a.b\" FROM $) a LIMIT 1", "{\"a.b\":1}\n" },
        .{ "SELECT \"a\".\"b\" FROM (SELECT \"a.b\" FROM $) a LIMIT 1", "UnknownColumn" },
        .{ "WITH a AS (SELECT * FROM $) SELECT a.b, count(*) AS n FROM a WHERE a.b > 10 GROUP BY a.b ORDER BY a.b", "{" ++ field ++ ":20,\"n\":1}\n" },
        .{ "SELECT count(*) AS n FROM $ a JOIN (SELECT \"a.b\" + 9 AS k FROM $) y ON a.b = y.k", "{\"n\":1}\n" },
        .{ "SELECT a FROM $", "NestedColumnSelected" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectEqualStrings(case[1], try answer(a, .{ .sql = try over(a, case[0], twin) }, .{}, null));
    }
    // Here both names of field `b` are columns at the top.
    const nameless = dir ++ "dotted_triplet.parquet";
    for ([_][2][]const u8{
        .{ "SELECT * FROM $", "UnlabelledColumn" },
        .{ "SELECT * FROM (SELECT * FROM $) q", "UnlabelledColumn" },
        .{ "SELECT b FROM $", "UnlabelledColumn" },
        .{ "SELECT DISTINCT b FROM $", "UnlabelledColumn" },
        .{ "SELECT b, count(*) AS n FROM $ GROUP BY b", "UnlabelledColumn" },
        .{ "SELECT b AS ab, \"a.b\", sum(b) OVER () AS s FROM $", "{\"ab\":3,\"a.b\":1,\"s\":3}\n" },
        .{ "SELECT * FROM (SELECT * FROM $) q(x, y, z)", "{\"x\":1,\"y\":2,\"z.b\":3}\n" },
        .{ "SELECT count(*) AS n, max(b) AS m FROM (SELECT * FROM $) q WHERE b = 3", "{\"n\":1,\"m\":3}\n" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var said: Diag = .{};
        try t.expectEqualStrings(case[1], try answer(a, .{ .sql = try over(a, case[0], nameless) }, .{}, &said));
        if (case[1][0] == 'U') try t.expectEqualStrings("\"a\".\"b\"", said.column.get());
    }
    // Here the path of field `"b"` of the group `"a"`, dotted, is how field `b` of the group `a` is written in quotes, and
    // its own path in quotes is a column at the top.
    const quotes = dir ++ "quoted_names.parquet";
    for ([_][2][]const u8{
        .{ "SELECT * FROM $", "UnlabelledColumn" },
        .{ "SELECT \"\"\"b\"\"\" FROM $", "UnlabelledColumn" },
        .{ "SELECT \"\"\"b\"\"\" AS x, \"a\".\"b\" FROM $", "{\"x\":2,\"a.b\":1}\n" },
        .{ "SELECT \"\"\"a\"\"\".\"\"\"b\"\"\" AS x FROM $", "{\"x\":3}\n" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var said: Diag = .{};
        try t.expectEqualStrings(case[1], try answer(a, .{ .sql = try over(a, case[0], quotes) }, .{}, &said));
        if (case[1][0] == 'U') try t.expectEqualStrings("\"\"\"a\"\"\".\"\"\"b\"\"\"", said.column.get());
    }
    // A Parquet file has the field in its group, so there it needs no other name.
    var q: query.Query = undefined;
    try q.init(t.allocator, "SELECT * FROM '" ++ nameless ++ "'", .{ .copies = true }, null, null);
    q.deinit();
    try t.expectError(error.UnlabelledColumn, q.init(t.allocator, "SELECT b FROM '" ++ nameless ++ "'", .{ .copies = true }, null, null));
    // The message says what to write instead.
    var diag: Diag = .{};
    try t.expectEqualStrings("NestedColumnSelected", try answer(a, .{ .sql = "SELECT st FROM '" ++ nested ++ "'" }, .{}, &diag));
    try t.expectEqualStrings("st", diag.column.get());
    try t.expectEqualStrings("st.a", diag.detail.nested_selected.example.get());
    try t.expect(!diag.detail.nested_selected.repeated);
    const list = "SELECT l FROM '" ++ dir ++ "list_int64.parquet'";
    try t.expectEqualStrings("NestedColumnSelected", try answer(a, .{ .sql = list }, .{}, &diag));
    try t.expectEqualStrings("l.list.element", diag.detail.nested_selected.example.get());
    try t.expect(diag.detail.nested_selected.repeated);
    var list_said: @import("../frontend.zig").Said = .{};
    @import("../frontend.zig").queryError(list_said.report(), error.NestedColumnSelected, &diag);
    try t.expect(std.mem.indexOf(u8, list_said.text(), "FLOAT, DOUBLE and FLOAT16 only") != null);
    try t.expect(std.mem.indexOf(u8, list_said.text(), "  ") == null);
    // An ambiguous name comes with two that work, unless both tables have the same name.
    const renamed = "SELECT ? AS v FROM (SELECT * FROM $) x(i, p, r) JOIN (SELECT * FROM $) y(j, q, \"s t\") ON i = j WHERE i = 2";
    const twice = "SELECT ? AS v FROM $ x JOIN $ y ON x.id = y.id WHERE x.id = 2";
    for ([_][4][]const u8{
        .{ renamed, "a", "p.a", "q.a" },
        .{ renamed, "n", "r.n", "\"s t\".n" },
        .{ twice, "id", "x.id", "y.id" },
        .{ twice, "a", "x.st.a", "y.st.a" },
        .{ twice, "st.a", "x.st.a", "y.st.a" },
        .{ twice, "st.deep.x", "x.\"st.deep.x\"", "y.\"st.deep.x\"" },
    }) |case| for (case[1..], 0..) |name, i| {
        errdefer std.debug.print("{s} in {s}\n", .{ name, case[0] });
        const sql = try over(a, try std.mem.replaceOwned(u8, a, case[0], "?", name), nested);
        const clear = i > 0 and !std.mem.eql(u8, case[2], case[3]);
        const got = try answer(a, .{ .sql = sql }, .{}, &diag);
        if (clear) {
            try t.expect(std.mem.startsWith(u8, got, "{\"v\":2"));
            continue;
        }
        try t.expectEqualStrings("AmbiguousColumn", got);
        try t.expectEqualStrings(name, diag.column.get());
        try t.expectEqualStrings(case[2], diag.detail.ambiguous_column.one.get());
        try t.expectEqualStrings(case[3], diag.detail.ambiguous_column.other.get());
    };
    try t.expectEqualStrings("AmbiguousColumn", try answer(a, .{ .sql = try over(a, "SELECT a.a.b FROM $ a", twin) }, .{}, &diag));
    try t.expectEqualStrings("a.a.b", diag.column.get());
    try t.expectEqualStrings("a.\"a.b\"", diag.detail.ambiguous_column.one.get());
    try t.expectEqualStrings("a.\"a\".\"b\"", diag.detail.ambiguous_column.other.get());
    // With two tables, SQL has no name for a field three groups deep if a column is called like its path.
    const unnamed = try over(a, "SELECT \"a\".\"w\".\"x\" FROM $ x JOIN $ y ON x.id = y.id", clashing);
    try t.expectEqualStrings("AmbiguousColumn", try answer(a, .{ .sql = unnamed }, .{}, &diag));
    try t.expectEqualStrings("a.w.x", diag.column.get());
    try t.expect(diag.detail == .none);
    const same_name = try over(a, "SELECT x.st.a FROM $ x JOIN $ x USING (id)", nested);
    try t.expectEqualStrings("AmbiguousColumn", try answer(a, .{ .sql = same_name }, .{}, &diag));
    try t.expectEqualStrings("x", diag.column.get());
    try t.expectEqualStrings("ambiguous table name `x`. Give one table another alias", diag.detail.refused.get());
    // The column that USING hides isn't found by way of its dot either.
    const using = "SELECT count(a.b) AS n FROM $ x JOIN $ y USING (\"a.b\")";
    try t.expectEqualStrings("{\"n\":2}\n", try answer(a, .{ .sql = try over(a, using, twin) }, .{}, null));
}

test "engine nested: a field goes by its last name behind its table, and by its path in one pair of quotes" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The same as by its path.
    for ([_][]const u8{
        "SELECT q.a, q.s, q.r FROM $ q WHERE q.a > 250 AND q.s LIKE '%1' ORDER BY q.r DESC, q.a LIMIT 9",
        "SELECT q.s, count(*) AS n, sum(q.a) FILTER (WHERE q.x > 9) AS f FROM $ q GROUP BY q.s HAVING max(q.a) > 280 ORDER BY q.s",
        "SELECT DISTINCT q.s FROM $ q ORDER BY q.s NULLS FIRST",
        "SELECT q.a + q.n AS both, sum(q.n) OVER (PARTITION BY q.s ORDER BY q.id) AS w FROM $ q ORDER BY q.id",
        "SELECT v.id, q.a FROM $ q JOIN (SELECT id, id + 1 AS k FROM $) v ON v.k = q.a ORDER BY v.id",
        "SELECT v.id, q.a FROM (SELECT id, id + 1 AS k FROM $) v JOIN $ q ON q.a = v.k ORDER BY v.id",
        "SELECT v.id FROM (SELECT id FROM $) v WHERE v.id IN (SELECT q.a FROM $ q WHERE q.n < 90) ORDER BY v.id",
        "SELECT count(*) AS n FROM (SELECT id FROM $) v WHERE EXISTS (SELECT 1 FROM $ q WHERE q.a = v.id)",
        "WITH q AS (SELECT * FROM $) SELECT q.a, q.x FROM q WHERE q.x > 2900",
        "SELECT q.a FROM (SELECT * FROM $ WHERE id < 9) q UNION ALL SELECT q.x FROM $ q WHERE q.id < 9",
    }) |words| {
        errdefer std.debug.print("{s}\n", .{words});
        var by_path, var quoted, var behind = @as([3][]const u8, @splat(words));
        for ([_][2][]const u8{ .{ "q.a", "st.a" }, .{ "q.s", "st.s" }, .{ "q.x", "st.deep.x" }, .{ "q.r", "st.deep.r" }, .{ "q.n", "req.n" } }) |one| {
            by_path = try std.mem.replaceOwned(u8, a, by_path, one[0], one[1]);
            quoted = try std.mem.replaceOwned(u8, a, quoted, one[0], try std.fmt.allocPrint(a, "\"{s}\"", .{one[1]}));
            behind = try std.mem.replaceOwned(u8, a, behind, one[0], try std.fmt.allocPrint(a, "Q.\"{s}\"", .{one[1]}));
        }
        const want = try answer(a, .{ .sql = try over(a, by_path, nested) }, .{ .scan_all = true }, null);
        try t.expect(want.len > 0 and want[0] == '{');
        for ([_][]const u8{ words, quoted, behind }) |sql| for ([_]usize{ 1, 8 }) |workers|
            try t.expectEqualStrings(want, try answer(a, .{ .sql = try over(a, sql, nested) }, .{ .workers = workers, .all_workers = true }, null));
    }
    const list = dir ++ "list_int64.parquet";
    const both = "SELECT ? AS v FROM (SELECT * FROM (SELECT * FROM $) x(i, p, r) JOIN (SELECT id, st FROM $) y(j, q) ON i = j) t WHERE i = 2";
    for ([_][3][]const u8{
        .{ nested, "SELECT q.a FROM $ q WHERE id = 2", "{\"st.a\":2}\n" },
        .{ nested, "SELECT Q.a, q.\"s\", \"q\".x FROM $ q WHERE id = 2", "{\"st.a\":2,\"st.s\":\"t2\",\"st.deep.x\":20}\n" },
        .{ nested, "SELECT struct_fields.a FROM $ WHERE id = 2", "{\"st.a\":2}\n" },
        // What else the name can mean comes first: a column of the table, and a field of a group.
        .{ nested, "SELECT p.a, p.id FROM (SELECT * FROM $) q(id, p, r) JOIN (SELECT id, st.deep.x AS a FROM $) p ON q.id = p.id WHERE p.id = 2", "{\"a\":20,\"id\":2}\n" },
        .{ nested, "SELECT p.a FROM (SELECT * FROM $) q(i, p, r) JOIN (SELECT id, req FROM $) p(j, s) ON i = j WHERE i = 2", "{\"p.a\":2}\n" },
        // The table that is spelled so comes before one in other letters.
        .{ nested, "SELECT p.a AS v, P.a AS w, P.\"st.a\" AS x FROM $ p JOIN (SELECT id + 1 AS k, st FROM $) P ON p.id = P.k WHERE k = 3", "{\"v\":3,\"w\":2,\"x\":2}\n" },
        // Behind its table, `a.b` is a field or a column, and ambiguous if there are both.
        .{ twin, "SELECT q.a.b FROM $ q LIMIT 1", "AmbiguousColumn" },
        .{ twin, "SELECT \"q\".a.b FROM $ \"q\" LIMIT 1", "AmbiguousColumn" },
        .{ twin, "SELECT q.\"a\".\"b\" AS v, q.\"a.b\" AS w FROM $ q LIMIT 1", "{\"v\":10,\"w\":1}\n" },
        .{ twin, "SELECT q.\"a\".\"b\" AS v FROM $ q JOIN $ r ON q.\"a.b\" = r.\"a.b\" WHERE r.\"a.b\" = 1", "{\"v\":10}\n" },
        .{ clashing, "SELECT id FROM $ a WHERE a.\"a\".\"u\" = 1", "{\"id\":8}\n" },
        .{ twin, "SELECT q.a.b FROM (SELECT \"a.b\" FROM $) q LIMIT 1", "{\"a.b\":1}\n" },
        .{ twin, "SELECT \"q\".a.b FROM (SELECT \"a.b\" FROM $) \"q\" LIMIT 1", "{\"a.b\":1}\n" },
        .{ nested, "SELECT st.deep.r FROM (SELECT id, st, req AS deep FROM $) st WHERE id = 2", "{\"st.deep.r\":-2}\n" },
        .{ nested, "SELECT st.deep.n FROM (SELECT id, st, req AS deep FROM $) st WHERE id = 2", "{\"deep.n\":2}\n" },
        // Of two tables with a group that is called like one of them, that one is meant.
        .{ nested, "SELECT st.a AS v, d.a AS w FROM (SELECT id + 1 AS k, st FROM $) d JOIN $ st ON st.id = d.k WHERE k = 3", "{\"v\":3,\"w\":2}\n" },
        .{ nested, "SELECT st.a AS v, ST.a AS w FROM (SELECT id + 1 AS k, st FROM $) ST JOIN $ st ON st.id = ST.k WHERE k = 3", "{\"v\":3,\"w\":2}\n" },
        // Only another field of the same table makes it ambiguous.
        .{ nested, "SELECT x.a AS v, y.a AS w FROM $ x JOIN $ y ON x.id = y.id WHERE x.id = 2", "{\"v\":2,\"w\":2}\n" },
        .{ nested, try std.mem.replaceOwned(u8, a, both, "?", "t.a"), "AmbiguousColumn" },
        .{ nested, try std.mem.replaceOwned(u8, a, both, "?", "t.n"), "{\"v\":2}\n" },
        .{ nested, "SELECT q.b FROM $ q", "UnknownColumn" },
        .{ nested, "SELECT p.a FROM $ q", "UnknownColumn" },
        .{ nested, "SELECT q.deep FROM $ q", "UnknownColumn" },
        .{ list, "SELECT q.element FROM $ q", "UnsupportedColumn" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[1]});
        try t.expectEqualStrings(case[2], try answer(a, .{ .sql = try over(a, case[1], case[0]) }, .{}, null));
    }
}

test "engine nested: flags name fields as SQL does, and a group in --columns is all its fields" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const st = "{\"st.a\":2,\"st.s\":\"t2\",\"st.deep.x\":20,\"st.deep.r\":-2,\"st.f\":0.5}\n";
    for ([_]struct { []const u8, []const u8 }{
        .{ "st", st },
        .{ "\"st\"", st },
        .{ "st.a", "{\"st.a\":2}\n" },
        .{ "\"st\".\"a\"", "{\"st.a\":2}\n" },
        .{ "\"st.a\"", "{\"st.a\":2}\n" },
        .{ "a", "{\"st.a\":2}\n" },
        .{ "req,id,st.a,id", "{\"id\":2,\"st.a\":2,\"req.n\":2,\"req.o\":2}\n" },
        .{ "st.deep", "NestedColumnSelected" },
        .{ "st.b", "UnknownColumn" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const f: query.FlagQuery = .{ .inputs = &.{nested}, .columns = case[0], .filter = "st.deep.x = 20" };
        try t.expectEqualStrings(case[1], try answer(a, .{ .flags = f }, .{}, null));
    }
    for ([_]struct { query.FlagQuery, []const u8 }{
        .{ .{ .inputs = &.{twin}, .columns = "a.b" }, "{\"a.b\":1}\n{\"a.b\":null}\n{\"a.b\":3}\n" },
        .{ .{ .inputs = &.{twin}, .select = "\"a\".\"b\" AS v", .filter = "\"a\".\"b\" > 10" }, "{\"v\":20}\n" },
        .{ .{ .inputs = &.{twin}, .aggregate = "max(\"a\".\"b\") AS m, max(a.b) AS n" }, "{\"m\":20,\"n\":3}\n" },
        .{ .{ .inputs = &.{twin}, .select = "a" }, "NestedColumnSelected" },
        .{ .{ .inputs = &.{dir ++ "list_int64.parquet"}, .columns = "l" }, "UnsupportedColumn" },
        .{ .{ .inputs = &.{nested}, .group_by = "st.s", .aggregate = "count(*) AS n", .filter = "st.s = t1 AND id < 50" }, "{\"st.s\":\"t1\",\"n\":8}\n" },
    }) |case| {
        errdefer std.debug.print("{any}\n", .{case[0]});
        try t.expectEqualStrings(case[1], try answer(a, .{ .flags = case[0] }, .{}, null));
    }
}

test "engine nested: files of one query need the same fields in the same places" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The labels of these two are alike, and in the last two a group is missing or has other fields.
    for ([_][2][]const u8{ .{ nested, flat }, .{ nested, dir ++ "list_int64.parquet" }, .{ nested, twin } }) |pair| {
        for ([_][2][]const u8{ pair, .{ pair[1], pair[0] } }) |inputs| for ([_][]const u8{ "id", "st.a" }) |columns| {
            const got = try answer(a, .{ .flags = .{ .inputs = &inputs, .columns = columns } }, .{}, null);
            try t.expectEqualStrings("SchemaMismatch", got);
        };
    }
    // A field with another type matters only to a query that reads it.
    for ([_][2][]const u8{ .{ nested, other }, .{ other, nested } }) |inputs| {
        const got = try answer(a, .{ .flags = .{ .inputs = &inputs, .columns = "id,st.s", .filter = "id = 2" } }, .{}, null);
        try t.expectEqualStrings("{\"id\":2,\"st.s\":\"t2\"}\n{\"id\":2,\"st.s\":\"t2\"}\n", got);
        for ([_][]const u8{ "st.a", "st" }) |columns|
            try t.expectEqualStrings("SchemaMismatch", try answer(a, .{ .flags = .{ .inputs = &inputs, .columns = columns } }, .{}, null));
    }
    const twice = try answer(a, .{ .flags = .{ .inputs = &.{ nested, nested }, .aggregate = "count(st.a) AS n, count(*) AS c" } }, .{}, null);
    try t.expectEqualStrings("{\"n\":274,\"c\":600}\n", twice);
}

test "engine nested: names in a VARIANT are data, so files whose names differ in upper and lower case are refused" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, nested, a, .unlimited);
    const rows = bytes[0 .. bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little)];
    // `st` as a struct and as a VARIANT, with one name in other letters: its own, a field's, or one further down.
    const Case = struct { variant: bool, from: []const u8 = "", to: []const u8 = "", path: []const u8 = "" };
    var first: [2][]const u8 = undefined;
    for ([_]Case{
        .{ .variant = false },
        .{ .variant = true },
        .{ .variant = false, .from = "a", .to = "A" },
        .{ .variant = true, .from = "st", .to = "ST" },
        .{ .variant = true, .from = "a", .to = "A", .path = "st.A" },
        .{ .variant = true, .from = "deep", .to = "Deep", .path = "st.Deep.x" },
    }, 0..) |case, i| {
        errdefer std.debug.print("{any} {s}\n", .{ case.variant, case.to });
        var meta = try metadata.open(a, bytes);
        for (meta.schema.items) |*e| {
            if (case.variant and std.mem.eql(u8, e.name, "st")) {
                e.logical_type = .{ .UNKNOWN = .{} };
                e.logical_type_raw = &.{ 0x0c, 0x20, 0x13, 0x01, 0x00, 0x00 };
            }
            if (std.mem.eql(u8, e.name, case.from)) e.name = case.to;
        }
        var footer: thrift.Writer = .init(a);
        try meta.write(&footer);
        const len = std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(footer.bytes().len)));
        const name = try std.fmt.allocPrint(a, "{d}.parquet", .{i});
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = try std.mem.concat(a, u8, &.{ rows, footer.bytes(), &len, "PAR1" }) });
        const path = try tmp.dir.realPathFileAlloc(t.io, name, a);
        if (case.from.len == 0) {
            first[@intFromBool(case.variant)] = path;
            continue;
        }
        const mark = first[@intFromBool(case.variant)];
        for ([_][2][]const u8{ .{ mark, path }, .{ path, mark } }, 0..) |inputs, turned| {
            var diag: Diag = .{};
            const got = try answer(a, .{ .flags = .{ .inputs = &inputs, .aggregate = "count(*) AS n" } }, .{}, &diag);
            if (case.path.len == 0) {
                try t.expectEqualStrings("{\"n\":600}\n", got);
            } else {
                try t.expectEqualStrings("SchemaMismatch", got);
                if (turned == 0) try t.expectEqualStrings(case.path, diag.detail.schema_mismatch.other.get());
            }
        }
    }
}

test "engine nested: statistics of a field spare the row groups that have none of the wanted rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, nested, a, .unlimited);
    const groups = (try @import("read/footer_tools.zig").whole(a, nested)).row_groups.items;
    // Damage all of the first row group, whose values of `st.a` end at 99.
    const next = groups[1].columns.items[0].meta_data.?;
    const end = @min(next.data_page_offset, next.dictionary_page_offset orelse next.data_page_offset);
    @memset(bytes[4..@intCast(end)], 0xff);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = bytes });
    const damaged = try tmp.dir.realPathFileAlloc(io, "x.parquet", a);
    for ([_][]const u8{ "st.a = 257", "st.a > 290", "st.deep.r < -270 AND st.a IS NOT NULL" }) |where| {
        const words = try std.fmt.allocPrint(a, "SELECT id, st.a, st.s FROM $ WHERE {s}", .{where});
        errdefer std.debug.print("{s}\n", .{words});
        const want = try answer(a, .{ .sql = try over(a, words, nested) }, .{ .scan_all = true }, null);
        try t.expect(want[0] == '{');
        try t.expectEqualStrings(want, try answer(a, .{ .sql = try over(a, words, damaged) }, .{ .workers = 3 }, null));
    }
    const got = try answer(a, .{ .sql = try over(a, "SELECT st.a FROM $ WHERE st.a > 90", damaged) }, .{}, null);
    try t.expect(std.mem.indexOfScalar(u8, got, '{') == null);
}

/// What a query writes as a Parquet file, by the engine's own encoder and by copying.
const Written = struct {
    bytes: std.ArrayList(u8) = .empty,
    a: std.mem.Allocator,
    copied: usize = 0,

    fn write(ctx: *anyopaque, bytes: []const u8) !void {
        const w: *Written = @ptrCast(@alignCast(ctx));
        try w.bytes.appendSlice(w.a, bytes);
    }

    fn of(a: std.mem.Allocator, words: []const u8, settings: Settings) !Written {
        return from(a, .{ .sql = words }, settings, true);
    }

    /// `together`: whether the writer may put small row groups together, as it does otherwise.
    fn from(a: std.mem.Allocator, source: query.Query.Source, settings: Settings, together: bool) !Written {
        var q: query.Query = undefined;
        var copies = settings;
        copies.copies = true;
        try q.initSource(t.allocator, source, null, copies, null, null);
        defer q.deinit();
        var w: Written = .{ .a = a };
        var layout = q.parquetLayout();
        layout.coalesce = layout.coalesce and together;
        var sink = parquet.ParquetSink.initTarget(q.schema(), layout, .{ .ctx = &w, .write = write });
        defer sink.deinit();
        _ = try q.run(t.allocator, sink.sink());
        w.copied = sink.raw_rgs_copied;
        return w;
    }

    /// Its columns and groups: `?` if they may be missing, `!` if not.
    fn fields(w: Written) ![]const u8 {
        var meta = try metadata.open(w.a, w.bytes.items);
        defer meta.deinit(w.a);
        var out: std.Io.Writer.Allocating = .init(w.a);
        var at: usize = 0;
        try element(meta.schema.items, &at, &out.writer);
        return out.written();
    }

    /// For each row its `id`, and the definition level of the column whose own name is `leaf`.
    fn levels(w: Written, leaf: []const u8) ![]const [2]i64 {
        var meta = try metadata.open(w.a, w.bytes.items);
        defer meta.deinit(w.a);
        var out: std.ArrayList([2]i64) = .empty;
        for (meta.row_groups.items) |rg| {
            const ids = (try w.decode(&meta, rg, "id")).values;
            const got = try w.decode(&meta, rg, leaf);
            for (ids, 0..) |id, i| try out.append(w.a, .{ id, if (got.def_levels) |all| all[i] else got.max_def });
        }
        return out.items;
    }

    fn decode(w: Written, meta: *const schema.FileMetaData, rg: anytype, leaf: []const u8) !column_view.ColumnT(i64) {
        for (rg.columns.items) |one| {
            const cm = &one.meta_data.?;
            const path = cm.path_in_schema.items;
            if (!std.mem.eql(u8, path[path.len - 1], leaf)) continue;
            const at = fast.chunkRange(cm, w.bytes.items.len).?;
            const rows: usize = @intCast(rg.num_rows);
            return column.decodeColumnT(i64, w.a, w.bytes.items[at.start..][0..at.len], cm.codec, meta.storedLevels(cm.leaf).?, rows);
        }
        return error.UnknownColumn;
    }

    fn element(all: []const schema.SchemaElement, at: *usize, out: *std.Io.Writer) !void {
        const one = all[at.*];
        const root = at.* == 0;
        at.* += 1;
        if (!root) try out.print("{s}{s}", .{ one.name, if (one.repetition_type == .OPTIONAL) "?" else "!" });
        const count: usize = @intCast(one.num_children orelse return);
        if (!root) try out.writeAll("{");
        for (0..count) |i| {
            if (i > 0) try out.writeAll(" ");
            try element(all, at, out);
        }
        if (!root) try out.writeAll("}");
    }
};

const st_fields = "st?{a? s? deep?{x? r!} f?}";
const all_fields = "id! " ++ st_fields ++ " req!{n! o?}";
const everything = "SELECT id, st.a, st.s, st.deep.x, st.deep.r, st.f, req.n, req.o";

test "engine nested: a query writes whole groups" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const source: Written = .{ .a = a, .bytes = .fromOwnedSlice(try std.Io.Dir.cwd().readFileAlloc(t.io, nested, a, .unlimited)) };
    // What to write, its fields, and the rows it comes from: `everything` has to be the same over both.
    for ([_][3][]const u8{
        .{ "SELECT * FROM $", all_fields, "$" },
        .{ "SELECT * FROM $ WHERE id % 5 <> 1", all_fields, "$ WHERE id % 5 <> 1" },
        .{ "SELECT * FROM $ LIMIT 0", all_fields, "$ WHERE id < 0" },
        .{ "SELECT * FROM $ ORDER BY id DESC", all_fields, "$" },
        .{ "SELECT * FROM $ ORDER BY st.a, id LIMIT 40 OFFSET 3", all_fields, "(SELECT * FROM $ ORDER BY st.a, id LIMIT 40 OFFSET 3) q" },
        .{ "SELECT req, st, id FROM $", "req!{n! o?} " ++ st_fields ++ " id!", "$" },
        .{ "SELECT q.st, id, q.req FROM $ q WHERE st.a IS NOT NULL", st_fields ++ " id! req!{n! o?}", "$ WHERE st.a IS NOT NULL" },
        .{ "SELECT * FROM (SELECT * FROM $) q WHERE st.deep.r IS NULL", all_fields, "$ WHERE st.deep.r IS NULL" },
        .{ "WITH q AS (SELECT * FROM $), r AS (SELECT id, st, req FROM q) SELECT * FROM r", all_fields, "$" },
        .{ "SELECT DISTINCT * FROM $", all_fields, "$" },
        .{ "SELECT DISTINCT * FROM (SELECT * FROM $ UNION ALL SELECT * FROM $) q", all_fields, "$" },
        .{ "SELECT q.* FROM $ q JOIN (SELECT id AS k FROM $) r ON q.id = r.k WHERE k > 90", all_fields, "$ WHERE id > 90" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        for ([_]Settings{ .{ .workers = 1 }, .{ .workers = 3, .all_workers = true } }) |settings| {
            const w = try Written.of(a, try over(a, case[0], nested), settings);
            try t.expectEqualStrings(case[1], try w.fields());
            try tmp.dir.writeFile(t.io, .{ .sub_path = "w.parquet", .data = w.bytes.items });
            const path = try tmp.dir.realPathFileAlloc(t.io, "w.parquet", a);
            const want = try std.fmt.allocPrint(a, "{s} FROM {s} ORDER BY id", .{ everything, case[2] });
            const have = try std.fmt.allocPrint(a, "{s} FROM '{s}' ORDER BY id", .{ everything, path });
            try t.expectEqualStrings(
                try answer(a, .{ .sql = try over(a, want, nested) }, .{}, null),
                try answer(a, .{ .sql = have }, .{}, null),
            );
            // The rows don't say whether a group is NULL or has nothing but NULL in it. The levels do.
            for ([_][]const u8{ "a", "x", "r", "n", "o" }) |leaf| {
                const own = try source.levels(leaf);
                for (try w.levels(leaf)) |row| try t.expectEqual(own[@intCast(row[0])], row);
            }
        }
    }
    // Row groups that come through whole are still copied as they are.
    const w = try Written.of(a, "SELECT * FROM '" ++ nested ++ "'", .{});
    try t.expectEqual(3, w.copied);
}

test "engine nested: a written group is called by its alias, and what a LEFT join finds nothing for is NULL" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const source: Written = .{ .a = a, .bytes = .fromOwnedSlice(try std.Io.Dir.cwd().readFileAlloc(t.io, nested, a, .unlimited)) };
    const renamed = try Written.of(a, try over(a, "SELECT id, st AS q FROM $", nested), .{});
    try t.expectEqualStrings("id! q?{a? s? deep?{x? r!} f?}", try renamed.fields());
    try t.expectEqualDeep(try source.levels("x"), try renamed.levels("x"));
    // `req` is there in every row of its file, but not in every row of the join. In `st` the file has NULL as well.
    const words = "SELECT l.id, r.req, r.st FROM (SELECT id FROM $ WHERE id < 9) l " ++
        "LEFT JOIN (SELECT id AS k, req, st FROM $ WHERE id <> 1) r ON l.id = r.k ORDER BY l.id";
    const joined = try Written.of(a, try over(a, words, nested), .{});
    try t.expectEqualStrings("id! req?{n! o?} " ++ st_fields, try joined.fields());
    const st = try source.levels("r");
    for (try joined.levels("n"), try joined.levels("r"), 0..) |n, r, i| {
        const id: i64 = @intCast(i);
        try t.expectEqual([2]i64{ id, @intFromBool(id != 1) }, n);
        try t.expectEqual([2]i64{ id, if (id == 1) 0 else st[i][1] }, r);
    }
    // A dot in a name is no path: both columns of this file are called `a.b`.
    const w = try Written.of(a, "SELECT * FROM '" ++ twin ++ "' ORDER BY a.b DESC", .{});
    try t.expectEqualStrings("a.b? a?{b?}", try w.fields());
}

test "engine nested: a whole group is written beside a subquery's value and behind a comparison with one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const source = try Written.of(a, try over(a, "SELECT * FROM $", nested), .{ .workers = 1 });
    var most: i64 = 0;
    for (try source.levels("r")) |row| most = @max(most, row[0]);
    for ([_][]const u8{
        "SELECT id, st, (SELECT max(id) FROM $) AS m FROM $",
        "SELECT (SELECT max(id) FROM $ WHERE st.a IS NOT NULL OR id > 0) AS m, st, id FROM $ WHERE id <= (SELECT max(id) FROM $)",
        "SELECT q.st, q.id, (SELECT max(k) FROM (SELECT id AS k, st AS other FROM $) p) AS m FROM (SELECT id, st FROM $) q",
    }) |words| for ([_]usize{ 1, 8 }) |workers| {
        errdefer std.debug.print("{s}\n", .{words});
        const w = try Written.of(a, try over(a, words, nested), .{ .workers = workers, .all_workers = true });
        for ([_][]const u8{ "a", "x", "r" }) |leaf| try t.expectEqualDeep(try source.levels(leaf), try w.levels(leaf));
        var meta = try metadata.open(a, w.bytes.items);
        for (meta.row_groups.items) |rg| {
            for ((try w.decode(&meta, rg, "m")).values) |m| try t.expectEqual(most, m);
        }
    };
}

test "engine nested: a group that only one file requires is written the same whichever file comes first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const required = try Written.of(a, try over(a, "SELECT id, req FROM $ WHERE id < 50", nested), .{});
    try t.expectEqualStrings("id! req!{n! o?}", try required.fields());
    const words = "SELECT l.id, r.req FROM (SELECT id FROM $ WHERE id >= 50 AND id < 99) l " ++
        "LEFT JOIN (SELECT id AS k, req FROM $ WHERE id % 3 <> 0) r ON l.id = r.k";
    const optional = try Written.of(a, try over(a, words, nested), .{});
    try t.expectEqualStrings("id! req?{n! o?}", try optional.fields());
    const source: Written = .{ .a = a, .bytes = .fromOwnedSlice(try std.Io.Dir.cwd().readFileAlloc(t.io, nested, a, .unlimited)) };
    const o = try source.levels("o");
    for ([_][2]Written{ .{ required, optional }, .{ optional, required } }, [_][]const u8{ "x", "y" }) |files, name| {
        try tmp.dir.createDir(t.io, name, .default_dir);
        for (files, 0..) |file, i|
            try tmp.dir.writeFile(t.io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}/{d}.parquet", .{ name, i }), .data = file.bytes.items });
        const all = try std.fmt.allocPrint(a, "{s}/*.parquet", .{try tmp.dir.realPathFileAlloc(t.io, name, a)});
        for ([_][]const u8{ "SELECT * FROM $", "SELECT id, req FROM $ ORDER BY id" }) |text| {
            errdefer std.debug.print("{s} {s}\n", .{ name, text });
            const w = try Written.of(a, try over(a, text, all), .{});
            try t.expectEqualStrings("id! req?{n! o?}", try w.fields());
            const got = try w.levels("o");
            try t.expectEqual(99, got.len);
            for (got) |row| {
                const missing = row[0] >= 50 and @mod(row[0], 3) == 0;
                try t.expectEqual(if (missing) 0 else 1 + o[@intCast(row[0])][1], row[1]);
            }
        }
    }
}

test "engine nested: a sort is charged for the groups it carries along" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // The rows of the file many times over.
    var path: []const u8 = nested;
    for ([_][]const u8{ "1.parquet", "2.parquet", "3.parquet" }) |name| {
        const again = " UNION ALL SELECT * FROM $";
        const more = try Written.of(a, try over(a, "SELECT * FROM $" ++ again ++ again ++ again, path), .{});
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = more.bytes.items });
        path = try tmp.dir.realPathFileAlloc(t.io, name, a);
    }
    // The least limit, in steps of an eighth, from which on each answers.
    var need = [_]usize{ 0, 0 };
    for ([_][2][]const u8{
        .{ "SELECT id FROM $ ORDER BY id DESC", "id" },
        .{ "SELECT id, st, req FROM $ ORDER BY id DESC", "r" },
    }, &need) |case, *least| {
        const words, const leaf = case;
        const sql = try over(a, words, path);
        var free: std.heap.ArenaAllocator = .init(t.allocator);
        defer free.deinit();
        const want = try (try Written.of(free.allocator(), sql, .{ .workers = 1 })).levels(leaf);
        var limit: usize = 64 << 10;
        while (limit < 64 << 20) : (limit += limit / 8) {
            errdefer std.debug.print("{d} bytes: {s}\n", .{ limit, words });
            var scratch: std.heap.ArenaAllocator = .init(t.allocator);
            defer scratch.deinit();
            const got = Written.of(scratch.allocator(), sql, .{ .workers = 1, .memory = limit });
            if (got) |w| {
                if (least.* == 0) least.* = limit;
                try t.expectEqualDeep(want, try w.levels(leaf));
            } else |err| {
                try t.expectEqual(error.ExceededMemoryBudget, err);
                try t.expectEqual(0, least.*);
            }
        }
    }
    try t.expect(need[0] > 0 and need[1] > need[0] + 300 * 64 * 8);
}

test "engine nested: a field is written as a flat column where it is named, and a part of different groups isn't at all" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][2][]const u8{
        .{ "SELECT st.a FROM $", "st.a?" },
        .{ "SELECT st.a AS q, st.deep.r FROM $ WHERE id = 1", "q? st.deep.r?" },
        .{ "SELECT id, req.n FROM $ ORDER BY st.s LIMIT 3", "id! req.n!" },
        .{ "SELECT DISTINCT st.s FROM $", "st.s?" },
        .{ "SELECT q.id, st.a FROM $ q JOIN (SELECT id AS k FROM $) r ON q.id = r.k", "id! st.a?" },
        .{ "SELECT id FROM $ UNION ALL SELECT req.n FROM $", "id!" },
        .{ "SELECT st, id FROM $ UNION ALL SELECT st, req.n FROM $", st_fields ++ " id!" },
        .{ "SELECT id, st.a + 1 AS v FROM $", "id! v?" },
        .{ "SELECT id AS \"st.deep\", st FROM $ ORDER BY \"st.deep\"", "st.deep! " ++ st_fields },
        .{ "SELECT st, (SELECT max(id) FROM $) AS m FROM $", st_fields ++ " m?" },
        .{ "SELECT (SELECT max(st.a) FROM $) AS m, req, id FROM $ WHERE st.a < (SELECT max(st.a) FROM $)", "m? req!{n! o?} id!" },
        .{ "SELECT id, st FROM $ UNION ALL SELECT id, q FROM (SELECT id, st AS q FROM $) r", "id! " ++ st_fields },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectEqualStrings(case[1], try (try Written.of(a, try over(a, case[0], nested), .{})).fields());
    }
    for ([_]struct { []const u8, anyerror }{
        .{ "SELECT st FROM $ UNION ALL SELECT id, st.s, req.n, req.o, st.f FROM $", error.UnsupportedColumn },
        .{ "SELECT req FROM $ UNION ALL SELECT req.n, st.a FROM $", error.UnsupportedColumn },
        .{ "SELECT req.n, st.a FROM $ UNION ALL SELECT req FROM $", error.UnsupportedColumn },
        .{ "SELECT id, req.n, st.a FROM $ UNION ALL SELECT * FROM (SELECT id, req FROM $) q", error.UnsupportedColumn },
        .{ "SELECT req FROM $ UNION ALL SELECT st FROM $", error.SetOperationColumns },
        .{ "SELECT st, id AS st FROM $", error.DuplicateOutputColumn },
        .{ "SELECT max(st) AS m FROM $", error.NestedColumnSelected },
        .{ "SELECT st, (SELECT req FROM $) AS m FROM $", error.NestedColumnSelected },
        .{ "SELECT id, (SELECT max(k) FROM (SELECT id AS k FROM $) q WHERE k = req.n) AS m FROM $", error.SubqueryNotSupported },
        .{ "SELECT st, count(*) AS n FROM $ GROUP BY st", error.NestedColumnSelected },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectError(case[1], Written.of(a, try over(a, case[0], nested), .{}));
    }
}

/// Every chunk of a file, one after another: what a copy may not change.
fn chunks(a: std.mem.Allocator, bytes: []const u8) ![]const u8 {
    return chunksOf(a, bytes, null);
}

/// The same for the columns and groups with these names at the top of the file.
fn chunksOf(a: std.mem.Allocator, bytes: []const u8, names: ?[]const []const u8) ![]const u8 {
    var meta = try metadata.open(a, bytes);
    defer meta.deinit(a);
    var out: std.ArrayList(u8) = .empty;
    for (meta.row_groups.items) |rg| for (rg.columns.items) |one| {
        if (names) |some| for (some) |name| {
            if (std.mem.eql(u8, name, one.meta_data.?.path_in_schema.items[0])) break;
        } else continue;
        const at = fast.chunkRange(&one.meta_data.?, bytes.len).?;
        try out.appendSlice(a, bytes[at.start..][0..at.len]);
    };
    return out.items;
}

/// All columns of a flat file, with commas between.
fn columnNames(a: std.mem.Allocator, file: []const u8) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, try over(a, "SELECT * FROM $", file), .{}, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    for (q.schema(), 0..) |field, i| try out.writer.print("{s}\"{s}\"", .{ if (i > 0) ", " else "", field.name });
    return out.written();
}

test "engine nested: a file with lists is written as it is, and only as a whole" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    for ([_]struct { []const u8, []const u8, []const u8 }{
        .{ dir ++ "format_repeated.parquet", "Int32_list, String_list, group_of_lists", "Int32_list" },
        .{ dir ++ "format_repeated_group.parquet", "id, phoneNumbers", "phoneNumbers.phone.number" },
    }) |case| {
        const file, const all, const first = case;
        const before: Written = .{ .a = a, .bytes = .fromOwnedSlice(
            try std.Io.Dir.cwd().readFileAlloc(io, file, a, .limited(1 << 20)),
        ) };
        const named = try std.fmt.allocPrint(a, "SELECT {s} FROM $", .{all});
        for ([_][]const u8{ "SELECT * FROM $", "SELECT * FROM (SELECT * FROM $)", named }) |words| {
            const after: Written = try .of(a, try over(a, words, file), .{});
            try t.expectEqual(1, after.copied);
            try t.expectEqualStrings(try before.fields(), try after.fields());
            try t.expectEqualSlices(u8, try chunks(a, before.bytes.items), try chunks(a, after.bytes.items));
        }
        // Whatever takes a look at single rows can't be done yet, and the message names the column.
        for ([_][]const u8{
            "SELECT * FROM $ LIMIT 2",
            "SELECT *, 1 AS one FROM $",
            "SELECT DISTINCT * FROM $",
            "SELECT * FROM $ UNION ALL SELECT * FROM $",
            "SELECT x.* FROM $ x CROSS JOIN $ y",
            "SELECT * FROM $ LIMIT 0",
            // Not even where a count of its NULLs would do.
            try std.fmt.allocPrint(a, "SELECT count(*) FROM $ WHERE {s} IS NULL", .{first}),
        }) |words| {
            errdefer std.debug.print("{s} over {s}\n", .{ words, file });
            var diag: Diag = .{};
            var q: query.Query = undefined;
            const sql = try over(a, words, file);
            if (q.initSource(t.allocator, .{ .sql = sql }, null, .{ .copies = true }, null, &diag)) {
                q.deinit();
                return error.TestUnexpectedResult;
            } else |err| {
                // A query may be refused for more than the column.
                if (err == error.UnsupportedQuery) continue;
                try t.expect(err == error.UnsupportedColumn);
                try t.expectEqualStrings(first, diag.column.get());
            }
        }
        // Rows have no place for a list.
        try t.expectEqualStrings("UnsupportedColumn", try answer(a, .{ .sql = try over(a, "SELECT * FROM $", file) }, .{}, null));
    }
    // Some of the columns are copied too if there are groups among them, in the order of the file and with groups whole.
    for ([_]struct { []const u8, []const u8, []const []const u8 }{
        .{ "format_repeated.parquet", "SELECT Int32_list, group_of_lists FROM $", &.{ "Int32_list", "group_of_lists" } },
        .{ "format_repeated_group.parquet", "SELECT phoneNumbers FROM $", &.{"phoneNumbers"} },
        .{ "int96_from_spark.parquet", "SELECT a FROM $", &.{"a"} },
        .{ "int96_from_spark.parquet", "SELECT a AS b FROM (SELECT * FROM $) q", &.{"a"} },
    }) |case| {
        errdefer std.debug.print("{s} over {s}\n", .{ case[1], case[0] });
        const file = try std.fmt.allocPrint(a, "{s}{s}", .{ dir, case[0] });
        const before = try std.Io.Dir.cwd().readFileAlloc(io, file, a, .limited(1 << 20));
        const after: Written = try .of(a, try over(a, case[1], file), .{});
        try t.expectEqual(1, after.copied);
        try t.expectEqualSlices(u8, try chunksOf(a, before, case[2]), try chunks(a, after.bytes.items));
    }
    for ([_]struct { []const u8, usize }{
        .{ "SELECT s, x AS y FROM $", 0 },
        .{ "SELECT cat FROM $ WHERE id >= 0", 0 },
        .{ "SELECT x, s FROM $", 0 },
        .{ "SELECT s, s AS again FROM $", 0 },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const file = dir ++ "bloom_keys.parquet";
        const after: Written = try .of(a, try over(a, case[0], file), .{});
        try t.expectEqual(case[1], after.copied);
        var free = t.tmpDir(.{});
        defer free.cleanup();
        try free.dir.writeFile(io, .{ .sub_path = "w.parquet", .data = after.bytes.items });
        const have = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{try free.dir.realPathFileAlloc(io, "w.parquet", a)});
        try t.expectEqualStrings(
            try answer(a, .{ .sql = try over(a, case[0], file) }, .{}, null),
            try answer(a, .{ .sql = have }, .{}, null),
        );
    }
    const group = dir ++ "format_repeated_group.parquet";
    // Single rows of a list can't be written yet, so neither can those that a filter leaves.
    for ([_][]const u8{ "SELECT * FROM $ WHERE id = 3", "SELECT id, phoneNumbers FROM $ WHERE id > 2" }) |words|
        try t.expectError(error.NestedReencodeNotSupported, Written.of(a, try over(a, words, group), .{}));
    // A column that the answer leaves out has to fail all the same, so a copy won't do.
    const failing = "SELECT id, phoneNumbers FROM (SELECT *, 1 // (id - id) AS bad FROM '" ++ group ++ "') x";
    try t.expectError(error.UnsupportedColumn, Written.of(a, failing, .{}));
    const flat_file = dir ++ "bloom_keys.parquet";
    const names = try columnNames(a, flat_file);
    const plain = try std.fmt.allocPrint(a, "SELECT {s} FROM (SELECT * FROM '{s}') x", .{ names, flat_file });
    try t.expect((try Written.of(a, plain, .{})).copied > 0);
    const bad = try std.fmt.allocPrint(a, "SELECT {s} FROM (SELECT *, 1 // (id - id) AS bad FROM '{s}') x", .{ names, flat_file });
    const rows = try answer(a, .{ .sql = bad }, .{}, null);
    const written = if (Written.of(a, bad, .{})) |_| "written" else |err| @errorName(err);
    try t.expectEqualStrings("DivisionByZero", rows);
    try t.expectEqualStrings("DivisionByZero", written);

    // Without row groups there is nothing to copy, and the columns are the same.
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const whole = try std.Io.Dir.cwd().readFileAlloc(io, group, a, .limited(1 << 20));
    var meta = try metadata.open(a, whole);
    meta.row_groups.clearRetainingCapacity();
    meta.num_rows = 0;
    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(footer.bytes().len), .little);
    const bytes = try std.mem.concat(a, u8, &.{ "PAR1", footer.bytes(), &len, "PAR1" });
    try tmp.dir.writeFile(io, .{ .sub_path = "empty.parquet", .data = bytes });
    const path = try tmp.dir.realPathFileAlloc(io, "empty.parquet", a);
    const empty: Written = try .of(a, try over(a, "SELECT * FROM $", path), .{});
    const full: Written = try .of(a, "SELECT * FROM '" ++ group ++ "'", .{});
    try t.expectEqualStrings(try full.fields(), try empty.fields());

    const twice: Written = try .of(a, "SELECT * FROM 'ci/fixtures/parquet/format_repeated_grou*.parquet'", .{});
    try t.expectEqual(1, twice.copied);
}

test "engine nested: some leaves of a group are copied, and what is left of a MAP is none" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const lists = dir ++ "format_repeated_group.parquet";
    const map = dir ++ "nested_key_shape.parquet";
    const variant = dir ++ "format_variant.parquet";
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const old = old: {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, lists, a, .unlimited);
        var meta = try metadata.open(a, bytes);
        meta.schema.items[2].converted_type = .LIST;
        var footer: thrift.Writer = .init(a);
        try meta.write(&footer);
        const rows = bytes[0 .. bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little)];
        var len: [4]u8 = undefined;
        std.mem.writeInt(u32, &len, @intCast(footer.bytes().len), .little);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "old.parquet", .data = try std.mem.concat(a, u8, &.{ rows, footer.bytes(), &len, "PAR1" }) });
        break :old try tmp.dir.realPathFileAlloc(t.io, "old.parquet", a);
    };
    // The last word is what the first group with an annotation says it is. VARIANT is passed on without knowing it.
    for ([_][4][]const u8{
        .{ nested, "st.a", "st?{a?}", "" },
        .{ nested, "st.deep.r,id", "id! st?{deep?{r!}}", "" },
        .{ nested, "req.o,st.f,st.a", "st?{a? f?} req!{o?}", "" },
        .{ lists, "phoneNumbers.phone.number", "phoneNumbers?{phone!{number!}}", "" },
        .{ lists, "id,phoneNumbers.phone.kind", "id! phoneNumbers?{phone!{kind?}}", "" },
        .{ dir ++ "list_int64.parquet", "l.list.element", "l?{list!{element?}}", "LIST" },
        // A list the old way: what it has is `phone`, as long as that has several fields.
        .{ old, "phoneNumbers", "phoneNumbers?{phone!{number! kind?}}", "LIST" },
        .{ old, "phoneNumbers.phone.number,phoneNumbers.phone.kind", "phoneNumbers?{phone!{number! kind?}}", "LIST" },
        .{ old, "phoneNumbers.phone.number", "phoneNumbers?{phone!{number!}}", "" },
        .{ old, "id,phoneNumbers.phone.kind", "id! phoneNumbers?{phone!{kind?}}", "" },
        .{ map, "tags", "tags?{key_value!{key! value?}}", "MAP" },
        .{ map, "tags.key_value.key,tags.key_value.value", "tags?{key_value!{key! value?}}", "MAP" },
        .{ map, "tags.key_value.key", "tags?{key_value!{key!}}", "" },
        .{ map, "ts,tags.key_value.value", "tags?{key_value!{value?}} ts?", "" },
        .{ variant, "var", "var!{metadata! value!}", "UNKNOWN" },
        .{ variant, "var.value", "var!{value!}", "" },
    }) |case| {
        errdefer std.debug.print("{s} of {s}\n", .{ case[1], case[0] });
        const w: Written = try .from(a, .{ .flags = .{ .inputs = &.{case[0]}, .columns = case[1] } }, .{}, false);
        try t.expectEqualStrings(case[2], try w.fields());
        const all: Written = try .from(a, .{ .flags = .{ .inputs = &.{case[0]} } }, .{}, false);
        const from = try metadata.open(a, all.bytes.items);
        const to = try metadata.open(a, w.bytes.items);
        const says = for (to.schema.items) |*e| {
            if (e.num_children == null) continue;
            if (e.effectiveLogicalType()) |its| break @tagName(its);
            if (e.converted_type != null or e.logical_type_raw.len > 0) break "something else";
        } else "";
        try t.expectEqualStrings(case[3], says);
        // Its chunks are those of the whole file, with every level they have there.
        try t.expectEqual(from.row_groups.items.len, all.copied);
        try t.expectEqual(from.row_groups.items.len, w.copied);
        try t.expectEqual(from.row_groups.items.len, to.row_groups.items.len);
        for (from.row_groups.items, 0..) |own, i| for (to.row_groups.items[i].columns.items) |copy| {
            const name = copy.meta_data.?.path_in_schema.items;
            const chunk = for (own.columns.items) |one| {
                const path = one.meta_data.?.path_in_schema.items;
                if (path.len == name.len and for (path, name) |x, y| {
                    if (!std.mem.eql(u8, x, y)) break false;
                } else true) break one.meta_data.?;
            } else return error.UnknownColumn;
            const at = fast.chunkRange(&chunk, all.bytes.items.len).?;
            const there = fast.chunkRange(&copy.meta_data.?, w.bytes.items.len).?;
            try t.expectEqualSlices(u8, all.bytes.items[at.start..][0..at.len], w.bytes.items[there.start..][0..there.len]);
        };
    }
}

test "engine nested: a star for an unknown table is refused and names quoted tables that work" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const sample = try std.Io.Dir.cwd().readFileAlloc(io, nested, a, .limited(1 << 20));
    const files = [_][]const u8{
        "f.parquet",
        "part-00000.parquet",
        "what?.parquet",
        "two.dots.parquet",
        "select.parquet",
    };
    for (files) |name| {
        if (comptime @import("builtin").os.tag == .windows) if (std.mem.indexOfScalar(u8, name, '?') != null) continue;
        try tmp.dir.writeFile(io, .{ .sub_path = name, .data = sample });
    }
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);

    const expectBad = struct {
        fn run(sql: []const u8, want_msg: ?[]const u8) !void {
            var diag: Diag = .{};
            var q: query.Query = undefined;
            if (q.initSource(t.allocator, .{ .sql = sql }, null, .{}, null, &diag)) {
                q.deinit();
                return error.TestUnexpectedResult;
            } else |err| {
                try t.expectEqual(error.ColumnsNoMatch, err);
                if (want_msg) |msg| try t.expectEqualStrings(msg, diag.detail.refused.get());
            }
        }
    }.run;

    const f_path = try std.fmt.allocPrint(a, "{s}/f.parquet", .{root});
    // `f.*` beside `id` with alias `q` must be refused, never silently dropped; EXCLUDE checks table first.
    try expectBad(
        try std.fmt.allocPrint(a, "SELECT id, f.* FROM '{s}' q", .{f_path}),
        "`f.*` names no column; the table with columns here is `q`",
    );
    try expectBad(
        try std.fmt.allocPrint(a, "SELECT zz.* EXCLUDE (id) FROM '{s}'", .{f_path}),
        "`zz.*` names no column; the table with columns here is `f`",
    );
    try expectBad(
        try std.fmt.allocPrint(a, "SELECT zz.* FROM (SELECT id FROM '{s}')", .{f_path}),
        "`zz.*` names no column",
    );
    try expectBad(
        try std.fmt.allocPrint(a, "SELECT zz.* FROM '{s}' x JOIN '{s}' y ON x.id = y.id", .{ f_path, f_path }),
        "`zz.*` names no column; the tables with columns here are `x`, `y`",
    );

    // A file without any column has no columns to expand; the message stays true there too.
    const zero_path = zero: {
        var meta = try metadata.open(a, sample);
        meta.schema.shrinkRetainingCapacity(1);
        meta.schema.items[0].num_children = 0;
        meta.row_groups.clearRetainingCapacity();
        meta.num_rows = 0;
        var footer: thrift.Writer = .init(a);
        try meta.write(&footer);
        var len: [4]u8 = undefined;
        std.mem.writeInt(u32, &len, @intCast(footer.bytes().len), .little);
        try tmp.dir.writeFile(io, .{
            .sub_path = "zero.parquet",
            .data = try std.mem.concat(a, u8, &.{ "PAR1", footer.bytes(), &len, "PAR1" }),
        });
        break :zero try tmp.dir.realPathFileAlloc(io, "zero.parquet", a);
    };
    try expectBad(
        try std.fmt.allocPrint(a, "SELECT b.* FROM '{s}' a CROSS JOIN '{s}' b", .{ f_path, zero_path }),
        "`b.*` names no column; the table with columns here is `a`",
    );
    try expectBad(
        try std.fmt.allocPrint(a, "SELECT b.* FROM '{s}' b", .{zero_path}),
        "`b.*` names no column",
    );

    // Long missing names and table aliases (129 and 3,000 chars, plain and with quotes) refuse cleanly.
    const a129: [129]u8 = @splat('a');
    const a3000: [3000]u8 = @splat('a');
    const long_names = [_][]const u8{
        &a129,
        &a3000,
        try std.fmt.allocPrint(a, "\"a\"\"{s}\"", .{a129[0..126]}),
        try std.fmt.allocPrint(a, "\"a\"\"{s}\"", .{a3000[0..2997]}),
    };
    for (long_names) |name| {
        try expectBad(try std.fmt.allocPrint(a, "SELECT {s}.* FROM '{s}'", .{ name, f_path }), null);
        try expectBad(try std.fmt.allocPrint(a, "SELECT zz.* FROM '{s}' {s}", .{ f_path, name }), null);
    }

    // Every suggested table name works when typed back with `.*`.
    const cases = [_]struct { from: []const u8, shown: []const u8 }{
        .{ .from = try std.fmt.allocPrint(a, "'{s}/part-00000.parquet'", .{root}), .shown = "\"part-00000\"" },
        .{ .from = try std.fmt.allocPrint(a, "'{s}/what?.parquet'", .{root}), .shown = "\"what?\"" },
        .{ .from = try std.fmt.allocPrint(a, "'{s}/two.dots.parquet'", .{root}), .shown = "\"two.dots\"" },
        .{ .from = try std.fmt.allocPrint(a, "'{s}/select.parquet'", .{root}), .shown = "\"select\"" },
        .{ .from = try std.fmt.allocPrint(a, "'{s}' \"my t\"", .{f_path}), .shown = "\"my t\"" },
    };
    for (cases) |case| {
        if (comptime @import("builtin").os.tag == .windows) if (std.mem.indexOfScalar(u8, case.shown, '?') != null) continue;
        const bad = try std.fmt.allocPrint(a, "SELECT zz.* FROM {s}", .{case.from});
        const msg = try std.fmt.allocPrint(
            a,
            "`zz.*` names no column; the table with columns here is `{s}`",
            .{case.shown},
        );
        try expectBad(bad, msg);
        const good = try std.fmt.allocPrint(a, "SELECT {s}.* FROM {s} LIMIT 1", .{ case.shown, case.from });
        const out = try answer(a, .{ .sql = good }, .{}, null);
        try t.expect(std.mem.indexOf(u8, out, "\"id\":") != null);
    }
}

test "engine nested: name refusals explain what failed and every suggested replacement runs" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const list_file = dir ++ "list_int64.parquet";

    // 1. Nested struct path `st.deep` (with and without an alias, and in WHERE): reports `st.deep` and a working field.
    for ([_][]const u8{
        "SELECT st.deep FROM '" ++ nested ++ "'",
        "SELECT q.st.deep FROM '" ++ nested ++ "' q",
        "SELECT id FROM '" ++ nested ++ "' q WHERE q.st.deep = 1",
    }) |sql| {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        if (q.initSource(t.allocator, .{ .sql = sql }, null, .{}, null, &diag)) {
            q.deinit();
            return error.TestUnexpectedResult;
        } else |err| {
            try t.expectEqual(error.NestedColumnSelected, err);
            try t.expectEqualStrings("st.deep", diag.column.get());
            try t.expectEqualStrings("st.deep.x", diag.detail.nested_selected.example.get());
            const ok = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}' q LIMIT 1", .{
                diag.detail.nested_selected.example.get(), nested,
            });
            const out = try answer(a, .{ .sql = ok }, .{}, null);
            try t.expect(std.mem.indexOf(u8, out, "st.deep.x") != null);
        }
    }

    // 1b. Table-qualified struct (`q.st`) and list (`q.l`) keep NestedColumnSelected in expressions, clauses, and aggs.
    for ([_]struct { file: []const u8, col: []const u8, repeated: bool }{
        .{ .file = nested, .col = "st", .repeated = false },
        .{ .file = list_file, .col = "l", .repeated = true },
    }) |src| {
        const queries = [_][]const u8{
            try std.fmt.allocPrint(a, "SELECT count(q.{s}) FROM '{s}' q", .{ src.col, src.file }),
            try std.fmt.allocPrint(a, "SELECT sum(q.{s}) FROM '{s}' q", .{ src.col, src.file }),
            try std.fmt.allocPrint(a, "SELECT max(q.{s}) FROM '{s}' q", .{ src.col, src.file }),
            try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' q GROUP BY q.{s}", .{ src.file, src.col }),
            try std.fmt.allocPrint(a, "SELECT id FROM '{s}' q ORDER BY q.{s}", .{ src.file, src.col }),
            try std.fmt.allocPrint(a, "SELECT row_number() OVER (ORDER BY q.{s}) AS r FROM '{s}' q", .{
                src.col, src.file,
            }),
            try std.fmt.allocPrint(a, "SELECT q.{s} + 1 AS v FROM '{s}' q", .{ src.col, src.file }),
            try std.fmt.allocPrint(a, "SELECT id FROM '{s}' q WHERE q.{s} = 1", .{ src.file, src.col }),
            try std.fmt.allocPrint(a, "SELECT id FROM '{s}' q WHERE q.{s} IS NULL", .{ src.file, src.col }),
        };
        for (queries) |sql| {
            var diag: Diag = .{};
            var q: query.Query = undefined;
            if (q.initSource(t.allocator, .{ .sql = sql }, null, .{}, null, &diag)) {
                q.deinit();
                return error.TestUnexpectedResult;
            } else |err| {
                try t.expectEqual(error.NestedColumnSelected, err);
                try t.expectEqualStrings(src.col, diag.column.get());
                try t.expectEqual(src.repeated, diag.detail.nested_selected.repeated);
            }
        }
    }

    // 1c. `SELECT st AS g` names `st` (`st.a`); over a subquery `SELECT g FROM (SELECT st AS g) t`, `g` (`g.a`).
    for ([_]struct { sql: []const u8, col: []const u8, example: []const u8 }{
        .{ .sql = "SELECT st AS g FROM '" ++ nested ++ "'", .col = "st", .example = "st.a" },
        .{ .sql = "SELECT g FROM (SELECT st AS g FROM '" ++ nested ++ "') t", .col = "g", .example = "g.a" },
    }) |case| {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        if (q.initSource(t.allocator, .{ .sql = case.sql }, null, .{}, null, &diag)) {
            q.deinit();
            return error.TestUnexpectedResult;
        } else |err| {
            try t.expectEqual(error.NestedColumnSelected, err);
            try t.expectEqualStrings(case.col, diag.column.get());
            try t.expectEqualStrings(case.example, diag.detail.nested_selected.example.get());
        }
    }

    // 2. Three dots behind a table (`q.st.deep.r`) or without one (`st.deep.r`): quoted replacement runs.
    {
        const out = try answer(a, .{ .sql = "SELECT q.\"st.deep.r\" FROM '" ++ nested ++ "' q LIMIT 1" }, .{}, null);
        try t.expect(std.mem.indexOf(u8, out, "st.deep.r") != null);
    }

    // 3. Struct in two joined tables suggests qualified fields that run; LIST in two tables suggests nothing bad.
    {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        const sql = "SELECT st FROM '" ++ nested ++ "' x JOIN '" ++ nested ++ "' y ON x.id = y.id";
        if (q.initSource(t.allocator, .{ .sql = sql }, null, .{}, null, &diag)) {
            q.deinit();
            return error.TestUnexpectedResult;
        } else |err| {
            try t.expectEqual(error.AmbiguousColumn, err);
            const amb = diag.detail.ambiguous_column;
            try t.expect(!amb.same_table);
            for ([_][]const u8{ amb.one.get(), amb.other.get() }) |col| {
                const ok = try std.fmt.allocPrint(
                    a,
                    "SELECT {s} FROM '{s}' x JOIN '{s}' y ON x.id = y.id LIMIT 1",
                    .{ col, nested, nested },
                );
                const out = try answer(a, .{ .sql = ok }, .{}, null);
                try t.expect(out.len > 0 and out[0] == '{');
            }
        }
    }
    {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        const sql = "SELECT l FROM '" ++ list_file ++ "' x JOIN '" ++ list_file ++ "' y ON x.id = y.id";
        if (q.initSource(t.allocator, .{ .sql = sql }, null, .{}, null, &diag)) {
            q.deinit();
            return error.TestUnexpectedResult;
        } else |err| {
            try t.expectEqual(error.AmbiguousColumn, err);
            try t.expectEqualStrings("l", diag.column.get());
            try t.expect(diag.detail == .none);
        }
    }

    // 4. Duplicate path in a subquery (two-part `st.a` and three-part `st.deep.r`): suggested alias form runs.
    for ([_]struct { ref: []const u8, col: []const u8, other: []const u8 }{
        .{ .ref = "st.a", .col = "st.a", .other = "st.a" },
        .{ .ref = "st.deep.r", .col = "st.deep.r", .other = "\"st.deep.r\"" },
    }) |case| {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        const sql = try std.fmt.allocPrint(
            a,
            "SELECT {s} FROM (SELECT * FROM '{s}' x JOIN '{s}' y ON x.id = y.id) t",
            .{ case.ref, nested, nested },
        );
        if (q.initSource(t.allocator, .{ .sql = sql }, null, .{}, null, &diag)) {
            q.deinit();
            return error.TestUnexpectedResult;
        } else |err| {
            try t.expectEqual(error.AmbiguousColumn, err);
            const amb = diag.detail.ambiguous_column;
            try t.expect(amb.same_table);
            try t.expectEqualStrings(case.col, amb.one.get());
            try t.expectEqualStrings(case.other, amb.other.get());
            const ok = try std.fmt.allocPrint(
                a,
                "SELECT t.f1, t.f2 FROM (SELECT x.{s} AS f1, y.{s} AS f2 " ++
                    "FROM '{s}' x JOIN '{s}' y ON x.id = y.id) t LIMIT 1",
                .{ amb.other.get(), amb.other.get(), nested, nested },
            );
            const out = try answer(a, .{ .sql = ok }, .{}, null);
            try t.expect(std.mem.indexOf(u8, out, "\"f1\":") != null);
        }
    }

    // 5. Case-folding column behind a table (`q.st.deep` -> flat `"ST.DEEP"`) still answers instead of hitting struct.
    // 6. A single file with two columns of the same name uses the conditional subquery wording.
    {
        const io = std.Io.Threaded.global_single_threaded.io();
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, nested, a, .limited(1 << 20));
        const body = bytes[0 .. bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little)];
        const writeMeta = struct {
            const Meta = @import("../core/schema.zig").FileMetaData;
            fn save(
                alloc: std.mem.Allocator,
                tmp_dir: std.Io.Dir,
                io_: std.Io,
                sub: []const u8,
                b: []const u8,
                m: *const Meta,
            ) ![]u8 {
                var footer: thrift.Writer = .init(alloc);
                try m.write(&footer);
                var len: [4]u8 = undefined;
                std.mem.writeInt(u32, &len, @intCast(footer.bytes().len), .little);
                try tmp_dir.writeFile(io_, .{
                    .sub_path = sub,
                    .data = try std.mem.concat(alloc, u8, &.{ b, footer.bytes(), &len, "PAR1" }),
                });
                return tmp_dir.realPathFileAlloc(io_, sub, alloc);
            }
        }.save;

        // mix1: flat column "ST.DEEP" beside struct `st{deep{x, r}}`.
        var mix_meta = try metadata.open(a, bytes);
        mix_meta.schema.items[1].name = "ST.DEEP";
        for (mix_meta.row_groups.items) |*rg| rg.columns.items[0].meta_data.?.path_in_schema.items[0] = "ST.DEEP";
        const mix_path = try writeMeta(a, tmp.dir, io, "mix1.parquet", body, &mix_meta);
        const mix_out = try answer(
            a,
            .{ .sql = try std.fmt.allocPrint(a, "SELECT q.st.deep FROM '{s}' q LIMIT 1", .{mix_path}) },
            .{},
            null,
        );
        try t.expect(std.mem.indexOf(u8, mix_out, "\"ST.DEEP\":") != null);

        // dupcol: two flat columns named `id` in one file.
        const flat_bytes = try std.Io.Dir.cwd().readFileAlloc(io, flat, a, .limited(1 << 20));
        const flat_flen = std.mem.readInt(u32, flat_bytes[flat_bytes.len - 8 ..][0..4], .little);
        const flat_body = flat_bytes[0 .. flat_bytes.len - 8 - flat_flen];
        var dup_meta = try metadata.open(a, flat_bytes);
        const first_name = dup_meta.schema.items[1].name;
        dup_meta.schema.items[2].name = first_name;
        for (dup_meta.row_groups.items) |*rg| rg.columns.items[1].meta_data.?.path_in_schema.items[0] = first_name;
        const dup_path = try writeMeta(a, tmp.dir, io, "dupcol.parquet", flat_body, &dup_meta);
        var diag: Diag = .{};
        var q: query.Query = undefined;
        const dup_sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}'", .{ first_name, dup_path });
        if (q.initSource(t.allocator, .{ .sql = dup_sql }, null, .{}, null, &diag)) {
            q.deinit();
            return error.TestUnexpectedResult;
        } else |err| {
            try t.expectEqual(error.AmbiguousColumn, err);
            try t.expect(diag.detail.ambiguous_column.same_table);
            var buf: [512]u8 = undefined;
            var w: std.Io.Writer = .fixed(&buf);
            const frontend = @import("../frontend.zig");
            frontend.queryError(.{ .context = &w, .write = struct {
                fn put(ctx: ?*anyopaque, text: []const u8) void {
                    const out_w: *std.Io.Writer = @ptrCast(@alignCast(ctx.?));
                    out_w.writeAll(text) catch {};
                }
            }.put }, err, &diag);
            try t.expect(std.mem.indexOf(u8, w.buffered(), "if it is a subquery over tables `x` and `y`") != null);
        }
    }
}

test "engine nested: a file with two columns of the same path answers only what reads no column" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const same = dir ++ "same_path.parquet";
    for ([_][2][]const u8{
        .{ "SELECT count(*) AS n FROM $", "{\"n\":1}\n" },
        .{ "SELECT 1 AS one FROM $", "{\"one\":1}\n" },
        .{ "SELECT count(*) AS n FROM (SELECT * FROM $) q", "{\"n\":1}\n" },
        .{ "SELECT b FROM $", "AmbiguousColumn" },
        // Without the refusal the first one's type, levels and bounds would go for both.
        .{ "SELECT * FROM $", "DuplicatePath" },
        .{ "SELECT n FROM $", "DuplicatePath" },
        .{ "SELECT max(n) AS n FROM $", "DuplicatePath" },
        .{ "SELECT count(n) AS n FROM $", "DuplicatePath" },
        .{ "SELECT count(*) AS n FROM $ WHERE n = 3", "DuplicatePath" },
        .{ "SELECT n FROM (SELECT * FROM $) q", "DuplicatePath" },
        .{ "SELECT x.id FROM '" ++ nested ++ "' x JOIN $ y ON x.id = y.n", "DuplicatePath" },
    }) |case| for ([_]Settings{ .{}, .{ .scan_all = true } }) |settings| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var diag: Diag = .{};
        try t.expectEqualStrings(case[1], try answer(a, .{ .sql = try over(a, case[0], same) }, settings, &diag));
        if (!std.mem.eql(u8, case[1], "DuplicatePath")) continue;
        try t.expectEqualStrings("a.b", diag.column.get());
        try t.expectEqualStrings(same, diag.input.?);
    };
    // Nor is it copied, alone or with another file.
    for ([_][]const []const u8{ &.{same}, &.{ same, same } }) |inputs| {
        var q: query.Query = undefined;
        try t.expectError(error.DuplicatePath, q.initSource(t.allocator, .{ .flags = .{ .inputs = inputs } }, null, .{ .copies = true }, null, null));
    }
}

test "engine nested: numeric lists query, count, ignore false leaf null_count, and refuse unsupported operations" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // Build a 2-column (id: INT64 REQ, emb: OPTIONAL LIST<OPTIONAL FLOAT>) Parquet file with false stats.null_count = 99.
    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(a, "PAR1");
    const ids = [_]i64{ 0, 1, 2, 3 };
    const id_raw = std.mem.sliceAsBytes(&ids);
    const id_off: i64 = @intCast(body.items.len);
    var hw0 = thrift.Writer.init(a);
    try (schema.PageHeader{ .type = .DATA_PAGE, .uncompressed_page_size = @intCast(id_raw.len), .compressed_page_size = @intCast(id_raw.len), .crc = null, .dictionary_page_header = null, .data_page_header_v2 = null, .data_page_header = .{ .num_values = 4, .encoding = .PLAIN, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE } }).write(&hw0);
    try body.appendSlice(a, hw0.bytes());
    try body.appendSlice(a, id_raw);
    const id_size: i64 = @as(i64, @intCast(body.items.len)) - id_off;

    // Rows: NULL, [], [null, 1.0], [2.0, -3.5]
    const rep_b = [_]u8{ 0x06, 0x00, 0x02, 0x01, 0x02, 0x00, 0x02, 0x01 };
    const def_b = [_]u8{ 0x02, 0x00, 0x02, 0x01, 0x02, 0x02, 0x06, 0x03 };
    const vals = [_]f32{ 1.0, 2.0, -3.5 };
    const vraw = std.mem.sliceAsBytes(&vals);
    const emb_off: i64 = @intCast(body.items.len);
    const elen: i32 = @intCast(8 + rep_b.len + def_b.len + vraw.len);
    var hw1 = thrift.Writer.init(a);
    try (schema.PageHeader{ .type = .DATA_PAGE, .uncompressed_page_size = elen, .compressed_page_size = elen, .crc = null, .dictionary_page_header = null, .data_page_header_v2 = null, .data_page_header = .{ .num_values = 6, .encoding = .PLAIN, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE } }).write(&hw1);
    try body.appendSlice(a, hw1.bytes());
    var lbuf: [4]u8 = undefined;
    std.mem.writeInt(u32, &lbuf, rep_b.len, .little);
    try body.appendSlice(a, &lbuf);
    try body.appendSlice(a, &rep_b);
    std.mem.writeInt(u32, &lbuf, def_b.len, .little);
    try body.appendSlice(a, &lbuf);
    try body.appendSlice(a, &def_b);
    try body.appendSlice(a, vraw);
    const emb_size: i64 = @as(i64, @intCast(body.items.len)) - emb_off;

    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = "emb", .num_children = 1, .logical_type = .{ .LIST = .{} }, .converted_type = .LIST, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list", .num_children = 1, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = .FLOAT, .type_length = null, .repetition_type = .OPTIONAL, .name = "element", .num_children = null, .scale = null, .precision = null, .field_id = null });

    var c0: schema.ColumnMetaData = .{ .type = .INT64, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED, .num_values = 4, .total_uncompressed_size = id_size, .total_compressed_size = id_size, .data_page_offset = id_off, .index_page_offset = null, .dictionary_page_offset = null, .leaf = .of(0) };
    try c0.path_in_schema.append(a, "id");
    var c1: schema.ColumnMetaData = .{ .type = .FLOAT, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED, .num_values = 6, .total_uncompressed_size = emb_size, .total_compressed_size = emb_size, .data_page_offset = emb_off, .index_page_offset = null, .dictionary_page_offset = null, .statistics = .{ .null_count = 99 }, .leaf = .of(1) };
    try c1.path_in_schema.appendSlice(a, &.{ "emb", "list", "element" });
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = id_size + emb_size, .num_rows = 4 };
    try rg.columns.append(a, .{ .file_path = null, .file_offset = id_off, .meta_data = c0 });
    try rg.columns.append(a, .{ .file_path = null, .file_offset = emb_off, .meta_data = c1 });
    var meta: schema.FileMetaData = .{ .version = 2, .schema = items, .num_rows = 4, .created_by = null, .row_groups = .empty };
    try meta.row_groups.append(a, rg);
    var fw = thrift.Writer.init(a);
    try meta.write(&fw);
    try body.appendSlice(a, fw.bytes());
    std.mem.writeInt(u32, &lbuf, @intCast(fw.bytes().len), .little);
    try body.appendSlice(a, &lbuf);
    try body.appendSlice(a, "PAR1");
    try tmp.dir.writeFile(io, .{ .sub_path = "lists.parquet", .data = body.items });
    const path = try tmp.dir.realPathFileAlloc(io, "lists.parquet", a);

    const want =
        "{\"id\":0,\"emb\":null}\n" ++
        "{\"id\":1,\"emb\":[]}\n" ++
        "{\"id\":2,\"emb\":[null,1]}\n" ++
        "{\"id\":3,\"emb\":[2,-3.5]}\n";
    try t.expectEqualStrings(want, try answer(a, .{ .sql = try over(a, "SELECT id, emb FROM $ ORDER BY id", path) }, .{}, null));
    for ([_]Settings{ .{}, .{ .scan_all = true }, .{ .trust_stats = true } }) |settings| {
        try t.expectEqualStrings("{\"c\":3}\n", try answer(a, .{ .sql = try over(a, "SELECT COUNT(emb) AS c FROM $", path) }, settings, null));
        try t.expectEqualStrings("{\"c\":1}\n", try answer(a, .{ .sql = try over(a, "SELECT COUNT(*) AS c FROM $ WHERE emb IS NULL", path) }, settings, null));
        try t.expectEqualStrings("{\"c\":3}\n", try answer(a, .{ .sql = try over(a, "SELECT COUNT(*) AS c FROM $ WHERE emb IS NOT NULL", path) }, settings, null));
    }
    try t.expectEqualStrings("{\"id\":0,\"emb\":null}\n{\"id\":1,\"emb\":[]}\n", try answer(a, .{ .sql = try over(a, "SELECT id, emb FROM $ ORDER BY id LIMIT 2", path) }, .{}, null));

    for ([_][]const u8{
        "SELECT id FROM $ WHERE emb = 1",
        "SELECT id FROM $ ORDER BY emb",
        "SELECT emb FROM $ GROUP BY emb",
        "SELECT CAST(emb AS VARCHAR) FROM $",
        "SELECT SUM(emb) FROM $",
        "SELECT CASE WHEN id > 0 THEN emb END FROM $",
    }) |bad_sql| {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        if (q.initSource(t.allocator, .{ .sql = try over(a, bad_sql, path) }, null, .{}, null, &diag)) |_| {
            q.deinit();
            return error.TestUnexpectedResult;
        } else |err| try t.expectEqual(error.TypeMismatch, err);
    }
    // Unfiltered queries copy float_list row groups intact; filtered or ordered queries re-encode as canonical LIST.
    for ([_]struct { sql: []const u8, schema: []const u8 }{
        .{ .sql = "SELECT * FROM $", .schema = "id! emb?{list!{element?}}" },
        .{ .sql = "SELECT id, emb FROM $", .schema = "id! emb?{list!{element?}}" },
        .{ .sql = "SELECT emb AS vec FROM $", .schema = "vec?{list!{element?}}" },
    }) |cp| {
        const w = try Written.of(a, try over(a, cp.sql, path), .{});
        try t.expect(w.copied > 0);
        try t.expectEqualStrings(cp.schema, try w.fields());
        const out_name = if (std.mem.indexOf(u8, cp.sql, "vec") != null) "vec" else "emb";
        try tmp.dir.writeFile(io, .{ .sub_path = "copied.parquet", .data = w.bytes.items });
        const copied_path = try tmp.dir.realPathFileAlloc(io, "copied.parquet", a);
        const back_sql = if (std.mem.eql(u8, out_name, "vec"))
            "SELECT vec FROM $"
        else
            "SELECT id, emb FROM $ ORDER BY id";
        const expect_back = if (std.mem.eql(u8, out_name, "vec"))
            "{\"vec\":null}\n{\"vec\":[]}\n{\"vec\":[null,1]}\n{\"vec\":[2,-3.5]}\n"
        else
            want;
        try t.expectEqualStrings(expect_back, try answer(a, .{ .sql = try over(a, back_sql, copied_path) }, .{}, null));
    }
    for ([_]struct { sql: []const u8, want: []const u8 }{
        .{
            .sql = "SELECT id, emb FROM $ WHERE id > 0",
            .want = "{\"id\":1,\"emb\":[]}\n{\"id\":2,\"emb\":[null,1]}\n{\"id\":3,\"emb\":[2,-3.5]}\n",
        },
        .{ .sql = "SELECT id, emb FROM $ WHERE id < 0", .want = "" },
        .{ .sql = "SELECT id, emb FROM $ ORDER BY id", .want = want },
    }) |rw| {
        const w = try Written.of(a, try over(a, rw.sql, path), .{});
        try t.expectEqual(@as(usize, 0), w.copied);
        try t.expectEqualStrings("id! emb?{list!{element?}}", try w.fields());
        try tmp.dir.writeFile(io, .{ .sub_path = "reenc.parquet", .data = w.bytes.items });
        const reenc_path = try tmp.dir.realPathFileAlloc(io, "reenc.parquet", a);
        const sql_back = try over(a, "SELECT id, emb FROM $ ORDER BY id", reenc_path);
        const got_back = try answer(a, .{ .sql = sql_back }, .{}, null);
        try t.expectEqualStrings(rw.want, got_back);
    }
    // Bare bracket suffix (`emb[1]`) is refused as unsupported indexing, while `AS "1"` remains a quoted alias.
    for ([_][]const u8{
        "SELECT emb[1] FROM $",
        "SELECT emb [1] FROM $",
        "SELECT (SELECT emb FROM $ ORDER BY id LIMIT 1)[1] FROM $",
    }) |idx_sql| {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        try t.expectError(
            error.UnsupportedQuery,
            q.initSource(t.allocator, .{ .sql = try over(a, idx_sql, path) }, null, .{}, null, &diag),
        );
        try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), "list indexing") != null);
    }
    try t.expectEqualStrings(
        "{\"1\":null}\n",
        try answer(a, .{ .sql = try over(a, "SELECT emb AS \"1\" FROM $ ORDER BY id LIMIT 1", path) }, .{}, null),
    );
    // Existing non-float list keeps its clear refusal.
    try t.expectEqualStrings(
        "NestedColumnSelected",
        try answer(a, .{ .sql = "SELECT l FROM '" ++ dir ++ "list_int64.parquet'" }, .{}, null),
    );
    // Also verify schema header prints no errors and CSV quotes JSON array cleanly.
    var cw: std.Io.Writer.Allocating = .init(a);
    var cq: query.Query = undefined;
    try cq.initSource(t.allocator, .{ .sql = try over(a, "SELECT id, emb FROM $ ORDER BY id", path) }, null, .{}, null, null);
    defer cq.deinit();
    var csink = query.csv.Sink.init(cq.schema(), &cw.writer, null);
    _ = try cq.run(t.allocator, csink.sink());
    try t.expectEqualStrings("id,emb\n0,\n1,\"[]\"\n2,\"[null,1]\"\n3,\"[2,-3.5]\"\n", cw.written());
}

test "engine nested: multi-file float lists handle widened ids, optionality, and non-float list conflicts" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const makeFile = struct {
        fn go(
            alloc: std.mem.Allocator,
            d: std.Io.Dir,
            i: std.Io,
            name: []const u8,
            id_ty: schema.Type,
            id_val: i64,
            outer_opt: bool,
            elem_ty: schema.Type,
            elem_val: f32,
        ) ![]const u8 {
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(alloc, "PAR1");
            const id_off: i64 = @intCast(buf.items.len);
            var id_bytes_buf: [8]u8 = undefined;
            const id_raw: []const u8 = if (id_ty == .INT32) blk: {
                std.mem.writeInt(i32, id_bytes_buf[0..4], @intCast(id_val), .little);
                break :blk id_bytes_buf[0..4];
            } else blk: {
                std.mem.writeInt(i64, &id_bytes_buf, id_val, .little);
                break :blk &id_bytes_buf;
            };
            var hw0 = thrift.Writer.init(alloc);
            try (schema.PageHeader{
                .type = .DATA_PAGE,
                .uncompressed_page_size = @intCast(id_raw.len),
                .compressed_page_size = @intCast(id_raw.len),
                .crc = null,
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
                .data_page_header = .{
                    .num_values = 1,
                    .encoding = .PLAIN,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
            }).write(&hw0);
            try buf.appendSlice(alloc, hw0.bytes());
            try buf.appendSlice(alloc, id_raw);
            const id_sz: i64 = @as(i64, @intCast(buf.items.len)) - id_off;

            const rep_b = [_]u8{ 0x02, 0x00 };
            const def_b = [_]u8{ 0x02, if (outer_opt) 2 else 1 };
            var vbuf: [4]u8 = undefined;
            if (elem_ty == .FLOAT) {
                std.mem.writeInt(u32, &vbuf, @bitCast(elem_val), .little);
            } else {
                std.mem.writeInt(i32, &vbuf, @intFromFloat(elem_val), .little);
            }
            const emb_off: i64 = @intCast(buf.items.len);
            const elen: i32 = @intCast(8 + rep_b.len + def_b.len + vbuf.len);
            var hw1 = thrift.Writer.init(alloc);
            try (schema.PageHeader{
                .type = .DATA_PAGE,
                .uncompressed_page_size = elen,
                .compressed_page_size = elen,
                .crc = null,
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
                .data_page_header = .{
                    .num_values = 1,
                    .encoding = .PLAIN,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
            }).write(&hw1);
            try buf.appendSlice(alloc, hw1.bytes());
            var lb: [4]u8 = undefined;
            std.mem.writeInt(u32, &lb, rep_b.len, .little);
            try buf.appendSlice(alloc, &lb);
            try buf.appendSlice(alloc, &rep_b);
            std.mem.writeInt(u32, &lb, def_b.len, .little);
            try buf.appendSlice(alloc, &lb);
            try buf.appendSlice(alloc, &def_b);
            try buf.appendSlice(alloc, &vbuf);
            const emb_sz: i64 = @as(i64, @intCast(buf.items.len)) - emb_off;

            var items: std.ArrayList(schema.SchemaElement) = .empty;
            try items.append(alloc, .{
                .type = null, .type_length = null, .repetition_type = null, .name = "schema",
                .num_children = 2, .scale = null, .precision = null, .field_id = null,
            });
            try items.append(alloc, .{
                .type = id_ty, .type_length = null, .repetition_type = .REQUIRED, .name = "id",
                .num_children = null, .scale = null, .precision = null, .field_id = null,
            });
            try items.append(alloc, .{
                .type = null, .type_length = null,
                .repetition_type = if (outer_opt) .OPTIONAL else .REQUIRED,
                .name = "emb", .num_children = 1, .logical_type = .{ .LIST = .{} },
                .converted_type = .LIST, .scale = null, .precision = null, .field_id = null,
            });
            try items.append(alloc, .{
                .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list",
                .num_children = 1, .scale = null, .precision = null, .field_id = null,
            });
            try items.append(alloc, .{
                .type = elem_ty, .type_length = null, .repetition_type = .REQUIRED, .name = "element",
                .num_children = null, .scale = null, .precision = null, .field_id = null,
            });
            var c0: schema.ColumnMetaData = .{
                .type = id_ty, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED,
                .num_values = 1, .total_uncompressed_size = id_sz, .total_compressed_size = id_sz,
                .data_page_offset = id_off, .index_page_offset = null, .dictionary_page_offset = null,
                .leaf = .of(0),
            };
            try c0.path_in_schema.append(alloc, "id");
            var c1: schema.ColumnMetaData = .{
                .type = elem_ty, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED,
                .num_values = 1, .total_uncompressed_size = emb_sz, .total_compressed_size = emb_sz,
                .data_page_offset = emb_off, .index_page_offset = null, .dictionary_page_offset = null,
                .leaf = .of(1),
            };
            try c1.path_in_schema.appendSlice(alloc, &.{ "emb", "list", "element" });
            var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = id_sz + emb_sz, .num_rows = 1 };
            try rg.columns.append(alloc, .{ .file_path = null, .file_offset = id_off, .meta_data = c0 });
            try rg.columns.append(alloc, .{ .file_path = null, .file_offset = emb_off, .meta_data = c1 });
            var meta: schema.FileMetaData = .{
                .version = 2, .schema = items, .num_rows = 1, .created_by = null, .row_groups = .empty,
            };
            try meta.row_groups.append(alloc, rg);
            var fw = thrift.Writer.init(alloc);
            try meta.write(&fw);
            try buf.appendSlice(alloc, fw.bytes());
            std.mem.writeInt(u32, &lb, @intCast(fw.bytes().len), .little);
            try buf.appendSlice(alloc, &lb);
            try buf.appendSlice(alloc, "PAR1");
            try d.writeFile(i, .{ .sub_path = name, .data = buf.items });
            return d.realPathFileAlloc(i, name, alloc);
        }
    }.go;

    const f_i32 = try makeFile(a, tmp.dir, io, "i32.parquet", .INT32, 1, true, .FLOAT, 1.5);
    const f_i64 = try makeFile(a, tmp.dir, io, "i64.parquet", .INT64, 2, true, .FLOAT, 2.5);
    const f_req = try makeFile(a, tmp.dir, io, "req.parquet", .INT64, 3, false, .FLOAT, 3.5);
    const f_int = try makeFile(a, tmp.dir, io, "int.parquet", .INT64, 4, true, .INT32, 4.0);

    // 1. Widened id (INT32 vs INT64) with identical FLOAT list.
    const w1_inputs: []const []const u8 = &.{ f_i32, f_i64 };
    try t.expectEqualStrings(
        "{\"id\":1,\"emb\":[1.5]}\n{\"id\":2,\"emb\":[2.5]}\n",
        try answer(a, .{ .flags = .{ .inputs = w1_inputs, .columns = "id,emb" } }, .{}, null),
    );
    try t.expectEqualStrings(
        "{\"id\":1}\n{\"id\":2}\n",
        try answer(a, .{ .flags = .{ .inputs = w1_inputs, .columns = "id" } }, .{}, null),
    );

    // 2. REQUIRED vs OPTIONAL FLOAT list in both file orders.
    const r_orders = [_][2][]const u8{ .{ f_req, f_i64 }, .{ f_i64, f_req } };
    const r_wants = [_][]const u8{
        "{\"id\":3,\"emb\":[3.5]}\n{\"id\":2,\"emb\":[2.5]}\n",
        "{\"id\":2,\"emb\":[2.5]}\n{\"id\":3,\"emb\":[3.5]}\n",
    };
    for (r_orders, r_wants) |pair, want_rows| {
        const inputs: []const []const u8 = &pair;
        try t.expectEqualStrings(
            want_rows,
            try answer(a, .{ .flags = .{ .inputs = inputs, .columns = "id,emb" } }, .{}, null),
        );
        try t.expectEqualStrings(
            "{\"c\":2}\n",
            try answer(a, .{ .flags = .{ .inputs = inputs, .aggregate = "COUNT(emb) AS c" } }, .{}, null),
        );
    }

    // 3. FLOAT list vs INT32 list in both file orders: SELECT id works; reading emb names both types.
    const m_orders = [_][2][]const u8{ .{ f_i64, f_int }, .{ f_int, f_i64 } };
    const m_wants = [_][]const u8{
        "{\"id\":2}\n{\"id\":4}\n",
        "{\"id\":4}\n{\"id\":2}\n",
    };
    for (m_orders, m_wants) |pair, want_ids| {
        const inputs: []const []const u8 = &pair;
        try t.expectEqualStrings(
            want_ids,
            try answer(a, .{ .flags = .{ .inputs = inputs, .columns = "id" } }, .{}, null),
        );
        for ([_]query.FlagQuery{
            .{ .inputs = inputs, .columns = "emb" },
            .{ .inputs = inputs },
            .{ .inputs = inputs, .aggregate = "COUNT(emb) AS c" },
        }) |fq| {
            var diag: Diag = .{};
            var q: query.Query = undefined;
            try t.expectError(
                error.SchemaMismatch,
                q.initSource(t.allocator, .{ .flags = fq }, null, .{}, null, &diag),
            );
            try t.expect(diag.detail == .column_types);
            const first_ty = diag.detail.column_types.first_type.get();
            const other_ty = diag.detail.column_types.other_type.get();
            const has_fl = std.mem.eql(u8, first_ty, "FLOAT[]") or std.mem.eql(u8, other_ty, "FLOAT[]");
            const has_i32 = std.mem.eql(u8, first_ty, "LIST(INT32)") or std.mem.eql(u8, other_ty, "LIST(INT32)");
            try t.expect(has_fl and has_i32);
        }
    }
}

test "engine nested: vector distance functions, literals, subqueries, aliases, and errors" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // 2 columns: id (INT64 REQ), a/b (OPTIONAL LIST<OPTIONAL FLOAT>), 4 rows:
    // 0: a=[1,0], b=[0,1]   1: a=[3,4], b=[3,4]   2: a=NULL, b=[1,2]   3: a=[1,null], b=[1,2]
    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(a, "PAR1");
    var lbuf: [4]u8 = undefined;
    const writePlain = struct {
        fn go(alloc: std.mem.Allocator, out: *std.ArrayList(u8), nv: i32, raw: []const u8) ![2]i64 {
            const off: i64 = @intCast(out.items.len);
            var hw = thrift.Writer.init(alloc);
            try (schema.PageHeader{ .type = .DATA_PAGE, .uncompressed_page_size = @intCast(raw.len), .compressed_page_size = @intCast(raw.len), .crc = null, .dictionary_page_header = null, .data_page_header_v2 = null, .data_page_header = .{ .num_values = nv, .encoding = .PLAIN, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE } }).write(&hw);
            try out.appendSlice(alloc, hw.bytes());
            try out.appendSlice(alloc, raw);
            return .{ off, @as(i64, @intCast(out.items.len)) - off };
        }
    }.go;
    const writeList = struct {
        fn go(alloc: std.mem.Allocator, out: *std.ArrayList(u8), rep_b: []const u8, def_b: []const u8, vals: []const f32) ![2]i64 {
            var page: std.ArrayList(u8) = .empty;
            var lb: [4]u8 = undefined;
            std.mem.writeInt(u32, &lb, @intCast(rep_b.len), .little);
            try page.appendSlice(alloc, &lb);
            try page.appendSlice(alloc, rep_b);
            std.mem.writeInt(u32, &lb, @intCast(def_b.len), .little);
            try page.appendSlice(alloc, &lb);
            try page.appendSlice(alloc, def_b);
            try page.appendSlice(alloc, std.mem.sliceAsBytes(vals));
            var nv: i32 = 0;
            var i: usize = 0;
            while (i < rep_b.len) : (i += 2) nv += rep_b[i] >> 1;
            return writePlain(alloc, out, nv, page.items);
        }
    }.go;
    const ids = [_]i64{ 0, 1, 2, 3 };
    const id_s = try writePlain(a, &body, 4, std.mem.sliceAsBytes(&ids));
    const a_s = try writeList(a, &body, &.{ 0x02, 0, 0x02, 1, 0x02, 0, 0x02, 1, 0x02, 0, 0x02, 0, 0x02, 1 }, &.{ 0x08, 3, 0x02, 0, 0x02, 3, 0x02, 2 }, &.{ 1, 0, 3, 4, 1 });
    const b_s = try writeList(a, &body, &.{ 0x02, 0, 0x02, 1, 0x02, 0, 0x02, 1, 0x02, 0, 0x02, 1, 0x02, 0, 0x02, 1 }, &.{ 0x10, 3 }, &.{ 0, 1, 3, 4, 1, 2, 1, 2 });
    const c_s = try writePlain(a, &body, 4, std.mem.sliceAsBytes(&[_]f32{ 1, 2, 3, 4 }));

    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 4, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null });
    for ([_][]const u8{ "a", "b" }) |nm| {
        try items.append(a, .{ .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = nm, .num_children = 1, .logical_type = .{ .LIST = .{} }, .converted_type = .LIST, .scale = null, .precision = null, .field_id = null });
        try items.append(a, .{ .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list", .num_children = 1, .scale = null, .precision = null, .field_id = null });
        try items.append(a, .{ .type = .FLOAT, .type_length = null, .repetition_type = .OPTIONAL, .name = "element", .num_children = null, .scale = null, .precision = null, .field_id = null });
    }
    try items.append(a, .{ .type = .FLOAT, .type_length = null, .repetition_type = .REQUIRED, .name = "col", .num_children = null, .scale = null, .precision = null, .field_id = null });

    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = id_s[1] + a_s[1] + b_s[1] + c_s[1], .num_rows = 4 };
    const mkCol = struct {
        fn go(alloc: std.mem.Allocator, ty: schema.Type, path_parts: []const []const u8, nv: i64, sp: [2]i64, leaf: usize) !schema.ColumnChunk {
            var cm: schema.ColumnMetaData = .{ .type = ty, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED, .num_values = nv, .total_uncompressed_size = sp[1], .total_compressed_size = sp[1], .data_page_offset = sp[0], .index_page_offset = null, .dictionary_page_offset = null, .leaf = .of(leaf) };
            try cm.path_in_schema.appendSlice(alloc, path_parts);
            return .{ .file_path = null, .file_offset = sp[0], .meta_data = cm };
        }
    }.go;
    try rg.columns.append(a, try mkCol(a, .INT64, &.{"id"}, 4, id_s, 0));
    try rg.columns.append(a, try mkCol(a, .FLOAT, &.{ "a", "list", "element" }, 7, a_s, 1));
    try rg.columns.append(a, try mkCol(a, .FLOAT, &.{ "b", "list", "element" }, 8, b_s, 2));
    try rg.columns.append(a, try mkCol(a, .FLOAT, &.{"col"}, 4, c_s, 3));
    var meta: schema.FileMetaData = .{ .version = 2, .schema = items, .num_rows = 4, .created_by = null, .row_groups = .empty };
    try meta.row_groups.append(a, rg);
    var fw = thrift.Writer.init(a);
    try meta.write(&fw);
    try body.appendSlice(a, fw.bytes());
    std.mem.writeInt(u32, &lbuf, @intCast(fw.bytes().len), .little);
    try body.appendSlice(a, &lbuf);
    try body.appendSlice(a, "PAR1");
    try tmp.dir.writeFile(io, .{ .sub_path = "dist.parquet", .data = body.items });
    const path = try tmp.dir.realPathFileAlloc(io, "dist.parquet", a);

    // All 14 aliases + two columns + WHERE + ORDER BY LIMIT + NULL list.
    for ([_][]const u8{ "cosine_distance", "list_cosine_distance", "array_cosine_distance" }) |fn_name| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, {s}(a, b) AS d FROM $ WHERE id < 3 ORDER BY id", .{fn_name});
        try t.expectEqualStrings("{\"id\":0,\"d\":1}\n{\"id\":1,\"d\":0}\n{\"id\":2,\"d\":null}\n", try answer(a, .{ .sql = try over(a, sql, path) }, .{}, null));
    }
    for ([_][]const u8{ "cosine_similarity", "list_cosine_similarity", "array_cosine_similarity" }) |fn_name| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, {s}(a, b) AS s FROM $ WHERE id < 3 ORDER BY id", .{fn_name});
        try t.expectEqualStrings("{\"id\":0,\"s\":0}\n{\"id\":1,\"s\":1}\n{\"id\":2,\"s\":null}\n", try answer(a, .{ .sql = try over(a, sql, path) }, .{}, null));
    }
    for ([_][]const u8{ "euclidean_distance", "list_distance", "array_distance" }) |fn_name| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, {s}(a, b) AS d FROM $ WHERE id = 1", .{fn_name});
        try t.expectEqualStrings("{\"id\":1,\"d\":0}\n", try answer(a, .{ .sql = try over(a, sql, path) }, .{}, null));
    }
    for ([_][]const u8{ "inner_product", "list_inner_product", "array_inner_product", "list_dot_product", "array_dot_product" }) |fn_name| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, {s}(a, b) AS d FROM $ WHERE id = 1", .{fn_name});
        try t.expectEqualStrings("{\"id\":1,\"d\":25}\n", try answer(a, .{ .sql = try over(a, sql, path) }, .{}, null));
    }
    // Bracket literal, text literal (left & right), scalar subquery (left & right), empty literal, NULL list vs [1, null].
    try t.expectEqualStrings("{\"d\":0}\n", try answer(a, .{ .sql = try over(a, "SELECT cosine_distance(a, [1, 0]) AS d FROM $ WHERE id = 0", path) }, .{}, null));
    try t.expectEqualStrings("{\"d\":0}\n", try answer(a, .{ .sql = try over(a, "SELECT cosine_distance('[1, 0]', a) AS d FROM $ WHERE id = 0", path) }, .{}, null));
    try t.expectEqualStrings("{\"d\":0}\n", try answer(a, .{ .sql = try over(a, "SELECT cosine_distance((SELECT a FROM $ WHERE id = 0), a) AS d FROM $ WHERE id = 0", path) }, .{}, null));
    try t.expectEqualStrings("{\"d\":0}\n", try answer(a, .{ .sql = try over(a, "SELECT cosine_distance(a, (SELECT a FROM $ WHERE id = 0)) AS d FROM $ WHERE id = 0", path) }, .{}, null));
    try t.expectEqualStrings("{\"d\":null}\n", try answer(a, .{ .sql = try over(a, "SELECT cosine_distance([], []) AS d FROM $ WHERE id = 0", path) }, .{}, null));
    try t.expectEqualStrings("{\"d\":null}\n", try answer(a, .{ .sql = try over(a, "SELECT cosine_distance(a, [1, null]) AS d FROM $ WHERE id = 2", path) }, .{}, null));
    try t.expectEqualStrings("{\"id\":1,\"d\":0}\n", try answer(a, .{ .sql = try over(a, "SELECT id, cosine_distance(a, [3, 4]) AS d FROM $ WHERE id < 2 ORDER BY d LIMIT 1", path) }, .{}, null));
    try t.expectEqualStrings("{\"id\":1,\"s\":1}\n", try answer(a, .{ .sql = try over(a, "SELECT id, cosine_similarity(a, [3, 4]) AS s FROM $ WHERE id < 2 ORDER BY s DESC LIMIT 1", path) }, .{}, null));
    // Zero vector produces NaN; DESC puts NaN first, and WHERE NOT isnan(...) drops it.
    try t.expectEqualStrings("{\"s\":null}\n", try answer(a, .{ .sql = try over(a, "SELECT cosine_similarity([], []) AS s FROM $ WHERE id = 0", path) }, .{}, null));
    try t.expectEqualStrings("{\"id\":0,\"n\":true}\n", try answer(a, .{ .sql = try over(a, "SELECT id, isnan(cosine_similarity(a, [0, 0])) AS n FROM $ WHERE id = 0", path) }, .{}, null));
    try t.expectEqualStrings(
        "{\"id\":0,\"s\":\"NaN\"}\n{\"id\":1,\"s\":1}\n",
        try answer(a, .{ .sql = try over(a, "SELECT id, CASE WHEN id = 0 THEN cosine_similarity(a, [0, 0]) ELSE cosine_similarity(a, [3, 4]) END AS s FROM $ WHERE id < 2 ORDER BY s DESC", path) }, .{}, null),
    );
    try t.expectEqualStrings("{\"id\":1,\"s\":1}\n", try answer(a, .{ .sql = try over(a, "SELECT id, cosine_similarity(a, [3, 4]) AS s FROM $ WHERE id < 3 AND NOT isnan(cosine_similarity(a, [3, 4])) ORDER BY s DESC LIMIT 1", path) }, .{}, null));

    // Existing column [col], unknown "missing", NULL element, unequal length, invalid literal, type mismatch.
    for ([_]struct { sql: []const u8, err: anyerror, lengths: ?[2]u32 = null }{
        .{ .sql = "SELECT cosine_distance(a, [col]) FROM $ WHERE id = 0", .err = error.TypeMismatch },
        .{ .sql = "SELECT cosine_distance(a, \"missing\") FROM $ WHERE id = 0", .err = error.UnknownColumn },
        .{ .sql = "SELECT cosine_distance(a, b) FROM $ WHERE id = 3", .err = error.ListNullElement },
        .{ .sql = "SELECT cosine_distance(a, [1, 2, 3]) AS d FROM $ WHERE id = 0", .err = error.ListLengthMismatch, .lengths = .{ 2, 3 } },
        .{ .sql = "SELECT cosine_distance([1, 2, 3], a) AS d FROM $ WHERE id = 0", .err = error.ListLengthMismatch, .lengths = .{ 3, 2 } },
        .{ .sql = "SELECT cosine_distance(a, [1, 2, 3]) FROM $ WHERE id = 0", .err = error.SelectAliasRequired },
        .{ .sql = "SELECT cosine_distance(a, '[1, bad]') FROM $ WHERE id = 0", .err = error.InvalidVectorLiteral },
        .{ .sql = "SELECT cosine_distance(col, b) FROM $ WHERE id = 0", .err = error.TypeMismatch },
    }) |case| {
        var q: query.Query = undefined;
        var diag: Diag = .{};
        const res = blk: {
            q.initSource(t.allocator, .{ .sql = try over(a, case.sql, path) }, null, .{}, null, &diag) catch |e| break :blk e;
            defer q.deinit();
            var sink = std.Io.Writer.Allocating.init(a);
            var js = query.json.Sink.init(q.schema(), &sink.writer, null);
            _ = q.run(t.allocator, js.sink()) catch |e| break :blk e;
            break :blk error.TestUnexpectedResult;
        };
        try t.expectEqual(case.err, res);
        if (case.lengths) |want| {
            try t.expectEqual(@as(?[2]u32, want), diag.list_mismatch.get());
        }
    }
}

test "engine nested: len, length, and array_length on list columns, WHERE, and GROUP BY" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.Io.Threaded.global_single_threaded.io();

    // 5 rows: 0:[1,2], 1:[], 2:NULL, 3:[1,NULL,3], 4:[9] across FLOAT, DOUBLE, FLOAT16 list columns.
    const rep = [_]u8{ 0x02, 0, 0x02, 1, 0x02, 0, 0x02, 0, 0x02, 0, 0x02, 1, 0x02, 1, 0x02, 0 };
    const def = [_]u8{ 0x04, 3, 0x02, 1, 0x02, 0, 0x02, 3, 0x02, 2, 0x04, 3 };
    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(a, "PAR1");
    var lbuf: [4]u8 = undefined;
    const writePlain = struct {
        fn go(alloc: std.mem.Allocator, out: *std.ArrayList(u8), nv: i32, raw: []const u8) ![2]i64 {
            const off: i64 = @intCast(out.items.len);
            var hw = thrift.Writer.init(alloc);
            const hdr: schema.PageHeader = .{
                .type = .DATA_PAGE,
                .uncompressed_page_size = @intCast(raw.len),
                .compressed_page_size = @intCast(raw.len),
                .crc = null,
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
                .data_page_header = .{ .num_values = nv, .encoding = .PLAIN, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE },
            };
            try hdr.write(&hw);
            try out.appendSlice(alloc, hw.bytes());
            try out.appendSlice(alloc, raw);
            return .{ off, @as(i64, @intCast(out.items.len)) - off };
        }
    }.go;
    const writeList = struct {
        fn go(alloc: std.mem.Allocator, out: *std.ArrayList(u8), raw: []const u8) ![2]i64 {
            var page: std.ArrayList(u8) = .empty;
            var lb: [4]u8 = undefined;
            std.mem.writeInt(u32, &lb, rep.len, .little);
            try page.appendSlice(alloc, &lb);
            try page.appendSlice(alloc, &rep);
            std.mem.writeInt(u32, &lb, def.len, .little);
            try page.appendSlice(alloc, &lb);
            try page.appendSlice(alloc, &def);
            try page.appendSlice(alloc, raw);
            return writePlain(alloc, out, 8, page.items);
        }
    }.go;
    const ids = [_]i64{ 0, 1, 2, 3, 4 };
    const id_s = try writePlain(a, &body, 5, std.mem.sliceAsBytes(&ids));
    const f32_s = try writeList(a, &body, std.mem.sliceAsBytes(&[_]f32{ 1, 2, 1, 3, 9 }));
    const f64_s = try writeList(a, &body, std.mem.sliceAsBytes(&[_]f64{ 1, 2, 1, 3, 9 }));
    const f16_s = try writeList(a, &body, std.mem.sliceAsBytes(&[_]f16{ 1, 2, 1, 3, 9 }));

    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(a, .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 4, .scale = null, .precision = null, .field_id = null });
    try items.append(a, .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null });
    const cols = [_]struct { name: []const u8, ty: schema.Type, tl: ?i32, lt: ?schema.LogicalType }{
        .{ .name = "vf32", .ty = .FLOAT, .tl = null, .lt = null },
        .{ .name = "vf64", .ty = .DOUBLE, .tl = null, .lt = null },
        .{ .name = "vf16", .ty = .FIXED_LEN_BYTE_ARRAY, .tl = 2, .lt = .{ .FLOAT16 = .{} } },
    };
    for (cols) |col| {
        try items.append(a, .{ .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = col.name, .num_children = 1, .logical_type = .{ .LIST = .{} }, .converted_type = .LIST, .scale = null, .precision = null, .field_id = null });
        try items.append(a, .{ .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list", .num_children = 1, .scale = null, .precision = null, .field_id = null });
        try items.append(a, .{ .type = col.ty, .type_length = col.tl, .repetition_type = .OPTIONAL, .name = "element", .num_children = null, .logical_type = col.lt, .scale = null, .precision = null, .field_id = null });
    }
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = id_s[1] + f32_s[1] + f64_s[1] + f16_s[1], .num_rows = 5 };
    const mkCol = struct {
        fn go(alloc: std.mem.Allocator, ty: schema.Type, path_parts: []const []const u8, nv: i64, sp: [2]i64, leaf: usize) !schema.ColumnChunk {
            var cm: schema.ColumnMetaData = .{ .type = ty, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED, .num_values = nv, .total_uncompressed_size = sp[1], .total_compressed_size = sp[1], .data_page_offset = sp[0], .index_page_offset = null, .dictionary_page_offset = null, .leaf = .of(leaf) };
            try cm.path_in_schema.appendSlice(alloc, path_parts);
            return .{ .file_path = null, .file_offset = sp[0], .meta_data = cm };
        }
    }.go;
    try rg.columns.append(a, try mkCol(a, .INT64, &.{"id"}, 5, id_s, 0));
    try rg.columns.append(a, try mkCol(a, .FLOAT, &.{ "vf32", "list", "element" }, 8, f32_s, 1));
    try rg.columns.append(a, try mkCol(a, .DOUBLE, &.{ "vf64", "list", "element" }, 8, f64_s, 2));
    try rg.columns.append(a, try mkCol(a, .FIXED_LEN_BYTE_ARRAY, &.{ "vf16", "list", "element" }, 8, f16_s, 3));
    var meta: schema.FileMetaData = .{ .version = 2, .schema = items, .num_rows = 5, .created_by = null, .row_groups = .empty };
    try meta.row_groups.append(a, rg);
    var fw = thrift.Writer.init(a);
    try meta.write(&fw);
    try body.appendSlice(a, fw.bytes());
    std.mem.writeInt(u32, &lbuf, @intCast(fw.bytes().len), .little);
    try body.appendSlice(a, &lbuf);
    try body.appendSlice(a, "PAR1");
    try tmp.dir.writeFile(io, .{ .sub_path = "lens.parquet", .data = body.items });
    const path = try tmp.dir.realPathFileAlloc(io, "lens.parquet", a);

    const want_rows = "{\"id\":0,\"n\":2}\n{\"id\":1,\"n\":0}\n{\"id\":2,\"n\":null}\n{\"id\":3,\"n\":3}\n{\"id\":4,\"n\":1}\n";
    for ([_][]const u8{ "vf32", "vf64", "vf16" }) |col| {
        for ([_][]const u8{ "len", "length", "array_length" }) |fn_name| {
            const sql = try std.fmt.allocPrint(a, "SELECT id, {s}({s}) AS n FROM $ ORDER BY id", .{ fn_name, col });
            try t.expectEqualStrings(want_rows, try answer(a, .{ .sql = try over(a, sql, path) }, .{}, null));
        }
    }
    // Default column names, WHERE, GROUP BY, text len, NULL literal, and array_length refusing text.
    try t.expectEqualStrings(
        "{\"len(vf32)\":2,\"length(vf32)\":2,\"array_length(vf32)\":2}\n",
        try answer(a, .{ .sql = try over(a, "SELECT len(vf32), length(vf32), array_length(vf32) FROM $ WHERE len(vf32) = 2", path) }, .{}, null),
    );
    try t.expectEqualStrings(
        "{\"dim\":0,\"c\":1}\n{\"dim\":1,\"c\":1}\n{\"dim\":2,\"c\":1}\n{\"dim\":3,\"c\":1}\n{\"dim\":null,\"c\":1}\n",
        try answer(a, .{ .sql = try over(a, "SELECT len(vf32) AS dim, count(*) AS c FROM $ GROUP BY 1 ORDER BY dim NULLS LAST", path) }, .{}, null),
    );
    try t.expectEqualStrings(
        "{\"dim\":3,\"c\":1}\n",
        try answer(a, .{ .sql = try over(a, "SELECT array_length(vf64) AS dim, count(*) AS c FROM $ WHERE array_length(vf64) >= 3 GROUP BY array_length(vf64)", path) }, .{}, null),
    );
    try t.expectEqualStrings(
        "{\"s\":5,\"nl\":null,\"na\":null}\n",
        try answer(a, .{ .sql = try over(a, "SELECT len('héllo') AS s, len(NULL) AS nl, array_length(NULL) AS na FROM $ WHERE id = 0", path) }, .{}, null),
    );
    var q: query.Query = undefined;
    var diag: Diag = .{};
    try t.expectError(error.TypeMismatch, q.initSource(t.allocator, .{ .sql = try over(a, "SELECT array_length('abc') AS n FROM $", path) }, null, .{}, null, &diag));
}

test "engine nested: distance literals round to the partner list element type for FLOAT and FLOAT16" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.Io.Threaded.global_single_threaded.io();

    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(a, "PAR1");
    var lbuf: [4]u8 = undefined;
    const writePlain = struct {
        fn go(alloc: std.mem.Allocator, out: *std.ArrayList(u8), nv: i32, raw: []const u8) ![2]i64 {
            const off: i64 = @intCast(out.items.len);
            var hw = thrift.Writer.init(alloc);
            const hdr: schema.PageHeader = .{
                .type = .DATA_PAGE,
                .uncompressed_page_size = @intCast(raw.len),
                .compressed_page_size = @intCast(raw.len),
                .crc = null,
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
                .data_page_header = .{
                    .num_values = nv,
                    .encoding = .PLAIN,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
            };
            try hdr.write(&hw);
            try out.appendSlice(alloc, hw.bytes());
            try out.appendSlice(alloc, raw);
            return .{ off, @as(i64, @intCast(out.items.len)) - off };
        }
    }.go;
    const writeVec = struct {
        fn go(alloc: std.mem.Allocator, out: *std.ArrayList(u8), raw: []const u8) ![2]i64 {
            var page: std.ArrayList(u8) = .empty;
            const rep_b = [_]u8{ 0x02, 0, 0x02, 1, 0x02, 1, 0x02, 0, 0x02, 1, 0x02, 1 };
            const def_b = [_]u8{ 0x0c, 3 };
            var lb: [4]u8 = undefined;
            std.mem.writeInt(u32, &lb, rep_b.len, .little);
            try page.appendSlice(alloc, &lb);
            try page.appendSlice(alloc, &rep_b);
            std.mem.writeInt(u32, &lb, def_b.len, .little);
            try page.appendSlice(alloc, &lb);
            try page.appendSlice(alloc, &def_b);
            try page.appendSlice(alloc, raw);
            return writePlain(alloc, out, 6, page.items);
        }
    }.go;
    const ids = [_]i64{ 0, 1 };
    const f32_vals = [_]f32{ 0.1, 0.2, 0.3, 0.4, 0.5, 0.6 };
    const f16_vals = [_]f16{ 0.1, 0.2, 0.3, 0.4, 0.5, 0.6 };
    const id_s = try writePlain(a, &body, 2, std.mem.sliceAsBytes(&ids));
    const v32_s = try writeVec(a, &body, std.mem.sliceAsBytes(&f32_vals));
    const v16_s = try writeVec(a, &body, std.mem.sliceAsBytes(&f16_vals));

    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(a, .{
        .type = null, .type_length = null, .repetition_type = null, .name = "schema",
        .num_children = 3, .scale = null, .precision = null, .field_id = null,
    });
    try items.append(a, .{
        .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id",
        .num_children = null, .scale = null, .precision = null, .field_id = null,
    });
    for ([_][]const u8{ "v32", "v16" }, [_]schema.Type{ .FLOAT, .FIXED_LEN_BYTE_ARRAY }) |nm, ty| {
        try items.append(a, .{
            .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = nm,
            .num_children = 1, .logical_type = .{ .LIST = .{} }, .converted_type = .LIST,
            .scale = null, .precision = null, .field_id = null,
        });
        try items.append(a, .{
            .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list",
            .num_children = 1, .scale = null, .precision = null, .field_id = null,
        });
        try items.append(a, .{
            .type = ty, .type_length = if (ty == .FIXED_LEN_BYTE_ARRAY) 2 else null,
            .repetition_type = .OPTIONAL, .name = "element", .num_children = null,
            .logical_type = if (ty == .FIXED_LEN_BYTE_ARRAY) .{ .FLOAT16 = .{} } else null,
            .scale = null, .precision = null, .field_id = null,
        });
    }
    const mkCol = struct {
        fn go(
            alloc: std.mem.Allocator,
            ty: schema.Type,
            parts: []const []const u8,
            sp: [2]i64,
            leaf: usize,
        ) !schema.ColumnChunk {
            var cm: schema.ColumnMetaData = .{
                .type = ty, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED,
                .num_values = 6, .total_uncompressed_size = sp[1], .total_compressed_size = sp[1],
                .data_page_offset = sp[0], .index_page_offset = null, .dictionary_page_offset = null,
                .leaf = .of(leaf),
            };
            try cm.path_in_schema.appendSlice(alloc, parts);
            return .{ .file_path = null, .file_offset = sp[0], .meta_data = cm };
        }
    }.go;
    var rg: schema.RowGroup = .{
        .columns = .empty,
        .total_byte_size = id_s[1] + v32_s[1] + v16_s[1],
        .num_rows = 2,
    };
    var id_cm: schema.ColumnMetaData = .{
        .type = .INT64, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED,
        .num_values = 2, .total_uncompressed_size = id_s[1], .total_compressed_size = id_s[1],
        .data_page_offset = id_s[0], .index_page_offset = null, .dictionary_page_offset = null, .leaf = .of(0),
    };
    try id_cm.path_in_schema.append(a, "id");
    try rg.columns.append(a, .{ .file_path = null, .file_offset = id_s[0], .meta_data = id_cm });
    try rg.columns.append(a, try mkCol(a, .FLOAT, &.{ "v32", "list", "element" }, v32_s, 1));
    try rg.columns.append(a, try mkCol(a, .FIXED_LEN_BYTE_ARRAY, &.{ "v16", "list", "element" }, v16_s, 2));
    var meta: schema.FileMetaData = .{
        .version = 2, .schema = items, .num_rows = 2, .created_by = null, .row_groups = .empty,
    };
    try meta.row_groups.append(a, rg);
    var fw = thrift.Writer.init(a);
    try meta.write(&fw);
    try body.appendSlice(a, fw.bytes());
    std.mem.writeInt(u32, &lbuf, @intCast(fw.bytes().len), .little);
    try body.appendSlice(a, &lbuf);
    try body.appendSlice(a, "PAR1");
    try tmp.dir.writeFile(io, .{ .sub_path = "lit_round.parquet", .data = body.items });
    const path = try tmp.dir.realPathFileAlloc(io, "lit_round.parquet", a);

    for ([_][]const u8{ "v32", "v16" }) |col| {
        for ([_][]const u8{ "[0.1, 0.2, 0.3]", "'[0.1, 0.2, 0.3]'" }) |lit| {
            const fmt = "SELECT id FROM $ WHERE list_distance({s}, {s}) = 0";
            const sql_r = try std.fmt.allocPrint(a, fmt, .{ col, lit });
            const sql_l = try std.fmt.allocPrint(a, fmt, .{ lit, col });
            try t.expectEqualStrings("{\"id\":0}\n", try answer(a, .{ .sql = try over(a, sql_r, path) }, .{}, null));
            try t.expectEqualStrings("{\"id\":0}\n", try answer(a, .{ .sql = try over(a, sql_l, path) }, .{}, null));
        }
        for ([_][]const u8{ "cosine_distance", "euclidean_distance", "inner_product" }) |fn_name| {
            const sub_sql = try std.fmt.allocPrint(
                a,
                "SELECT id, {s}({s}, (SELECT {s} FROM $ WHERE id = 0)) AS d FROM $ ORDER BY id",
                .{ fn_name, col, col },
            );
            const lit_r = try std.fmt.allocPrint(
                a,
                "SELECT id, {s}({s}, [0.1, 0.2, 0.3]) AS d FROM $ ORDER BY id",
                .{ fn_name, col },
            );
            const lit_l = try std.fmt.allocPrint(
                a,
                "SELECT id, {s}([0.1, 0.2, 0.3], {s}) AS d FROM $ ORDER BY id",
                .{ fn_name, col },
            );
            const want = try answer(a, .{ .sql = try over(a, sub_sql, path) }, .{}, null);
            try t.expectEqualStrings(want, try answer(a, .{ .sql = try over(a, lit_r, path) }, .{}, null));
            try t.expectEqualStrings(want, try answer(a, .{ .sql = try over(a, lit_l, path) }, .{}, null));
        }
    }
    // Two literals stay DOUBLE (0.1 exact in f64, not rounded to f32 0.10000000149011612).
    const two_lit = try over(a, "SELECT inner_product([0.1], [1]) AS d FROM $ LIMIT 1", path);
    try t.expectEqualStrings("{\"d\":0.1}\n", try answer(a, .{ .sql = two_lit }, .{}, null));
}

test "engine nested: re-encode float, double, float16, and FINITE_VECTOR lists deterministically" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const wPage = struct {
        fn run(
            alloc: std.mem.Allocator,
            dst: *std.ArrayList(u8),
            rep_b: []const u8,
            def_b: []const u8,
            raw: []const u8,
            nv: i32,
        ) !struct { i64, i64 } {
            const off: i64 = @intCast(dst.items.len);
            const plen: i32 = @intCast(8 + rep_b.len + def_b.len + raw.len);
            var hw = thrift.Writer.init(alloc);
            try (schema.PageHeader{
                .type = .DATA_PAGE, .uncompressed_page_size = plen, .compressed_page_size = plen,
                .crc = null, .dictionary_page_header = null, .data_page_header_v2 = null,
                .data_page_header = .{
                    .num_values = nv, .encoding = .PLAIN,
                    .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE,
                },
            }).write(&hw);
            try dst.appendSlice(alloc, hw.bytes());
            var lb: [4]u8 = undefined;
            std.mem.writeInt(u32, &lb, @intCast(rep_b.len), .little);
            try dst.appendSlice(alloc, &lb);
            try dst.appendSlice(alloc, rep_b);
            std.mem.writeInt(u32, &lb, @intCast(def_b.len), .little);
            try dst.appendSlice(alloc, &lb);
            try dst.appendSlice(alloc, def_b);
            try dst.appendSlice(alloc, raw);
            return .{ off, @as(i64, @intCast(dst.items.len)) - off };
        }
        fn colMeta(
            alloc: std.mem.Allocator,
            ty: schema.Type,
            name: []const u8,
            sp: struct { i64, i64 },
            nv: i64,
            leaf: u32,
        ) !schema.ColumnChunk {
            var cm: schema.ColumnMetaData = .{
                .type = ty, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED,
                .num_values = nv, .total_uncompressed_size = sp[1], .total_compressed_size = sp[1],
                .data_page_offset = sp[0], .index_page_offset = null, .dictionary_page_offset = null,
                .leaf = .of(leaf),
            };
            try cm.path_in_schema.appendSlice(alloc, &.{ name, "list", "element" });
            return .{ .file_path = null, .file_offset = sp[0], .meta_data = cm };
        }
    };

    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(a, "PAR1");
    const ids = [_]i64{ 0, 1, 2 };
    const id_raw = std.mem.sliceAsBytes(&ids);
    const id_off: i64 = @intCast(body.items.len);
    var hw0 = thrift.Writer.init(a);
    try (schema.PageHeader{
        .type = .DATA_PAGE, .uncompressed_page_size = @intCast(id_raw.len),
        .compressed_page_size = @intCast(id_raw.len), .crc = null,
        .dictionary_page_header = null, .data_page_header_v2 = null,
        .data_page_header = .{
            .num_values = 3, .encoding = .PLAIN,
            .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE,
        },
    }).write(&hw0);
    try body.appendSlice(a, hw0.bytes());
    try body.appendSlice(a, id_raw);
    const id_sz: i64 = @as(i64, @intCast(body.items.len)) - id_off;

    // 3 rows for f64/f16: NULL, [], [null, 2.5]; for FINITE_VECTOR(2) f32: [1, 2], [3, -4], [0, 5]
    const rep_n = [_]u8{ 0x06, 0x00, 0x02, 0x01 };
    const def_n = [_]u8{ 0x02, 0x00, 0x02, 0x01, 0x02, 0x02, 0x02, 0x03 };
    const f64_v = [_]f64{2.5};
    const f16_v = [_]f16{2.5};
    const d_sp = try wPage.run(a, &body, &rep_n, &def_n, std.mem.sliceAsBytes(&f64_v), 4);
    const h_sp = try wPage.run(a, &body, &rep_n, &def_n, std.mem.sliceAsBytes(&f16_v), 4);
    const rep_fv = [_]u8{ 0x02, 0x00, 0x02, 0x01, 0x02, 0x00, 0x02, 0x01, 0x02, 0x00, 0x02, 0x01 };
    const def_fv = [_]u8{ 0x0c, 0x02 };
    const fv_v = [_]f32{ 1, 2, 3, -4, 0, 5 };
    const fv_sp = try wPage.run(a, &body, &rep_fv, &def_fv, std.mem.sliceAsBytes(&fv_v), 6);

    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(a, .{
        .type = null, .type_length = null, .repetition_type = null, .name = "schema",
        .num_children = 4, .scale = null, .precision = null, .field_id = null,
    });
    try items.append(a, .{
        .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id",
        .num_children = null, .scale = null, .precision = null, .field_id = null,
    });
    inline for (.{
        .{ "vd", schema.Type.DOUBLE, @as(?i32, null), schema.LogicalType{ .LIST = .{} }, .OPTIONAL, null },
        .{
            "vh",
            schema.Type.FIXED_LEN_BYTE_ARRAY,
            @as(?i32, 2),
            schema.LogicalType{ .LIST = .{} },
            .OPTIONAL,
            schema.LogicalType{ .FLOAT16 = .{} },
        },
        .{
            "vfv",
            schema.Type.FLOAT,
            @as(?i32, null),
            schema.LogicalType{ .FINITE_VECTOR = .{ .num_elements = 2 } },
            .REQUIRED,
            null,
        },
    }) |c| {
        try items.append(a, .{
            .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = c[0],
            .num_children = 1, .logical_type = c[3], .converted_type = .LIST,
            .scale = null, .precision = null, .field_id = null,
        });
        try items.append(a, .{
            .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list",
            .num_children = 1, .scale = null, .precision = null, .field_id = null,
        });
        try items.append(a, .{
            .type = c[1], .type_length = c[2], .repetition_type = c[4], .name = "element",
            .num_children = null, .logical_type = c[5], .scale = null, .precision = null, .field_id = null,
        });
    }
    const total_sz = id_sz + d_sp[1] + h_sp[1] + fv_sp[1];
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = total_sz, .num_rows = 3 };
    var c0: schema.ColumnMetaData = .{
        .type = .INT64, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED,
        .num_values = 3, .total_uncompressed_size = id_sz, .total_compressed_size = id_sz,
        .data_page_offset = id_off, .index_page_offset = null, .dictionary_page_offset = null, .leaf = .of(0),
    };
    try c0.path_in_schema.append(a, "id");
    try rg.columns.append(a, .{ .file_path = null, .file_offset = id_off, .meta_data = c0 });
    try rg.columns.append(a, try wPage.colMeta(a, .DOUBLE, "vd", d_sp, 4, 1));
    try rg.columns.append(a, try wPage.colMeta(a, .FIXED_LEN_BYTE_ARRAY, "vh", h_sp, 4, 2));
    try rg.columns.append(a, try wPage.colMeta(a, .FLOAT, "vfv", fv_sp, 6, 3));
    var meta: schema.FileMetaData = .{
        .version = 2, .schema = items, .num_rows = 3, .created_by = null, .row_groups = .empty,
    };
    try meta.row_groups.append(a, rg);
    var fw = thrift.Writer.init(a);
    try meta.write(&fw);
    try body.appendSlice(a, fw.bytes());
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, @intCast(fw.bytes().len), .little);
    try body.appendSlice(a, &lb);
    try body.appendSlice(a, "PAR1");
    try tmp.dir.writeFile(io, .{ .sub_path = "all_fl.parquet", .data = body.items });
    const path = try tmp.dir.realPathFileAlloc(io, "all_fl.parquet", a);

    // Plain copy keeps FINITE_VECTOR(2); re-encoded write emits canonical LIST for all three.
    const cp = try Written.of(a, try over(a, "SELECT * FROM $", path), .{});
    try t.expect(cp.copied > 0);
    var cp_meta = try metadata.open(a, cp.bytes.items);
    defer cp_meta.deinit(a);
    try t.expect(cp_meta.schema.items[8].effectiveLogicalType().? == .FINITE_VECTOR);

    const sel = "SELECT id, vd, vh, vfv, cosine_distance(vfv, [1, 2]) AS d FROM $ WHERE id >= 0 ORDER BY id";
    const w1 = try Written.of(a, try over(a, sel, path), .{ .workers = 1, .all_workers = true });
    const w16 = try Written.of(a, try over(a, sel, path), .{ .workers = 16, .all_workers = true });
    try t.expectEqualSlices(u8, w1.bytes.items, w16.bytes.items);
    var rw_meta = try metadata.open(a, w1.bytes.items);
    defer rw_meta.deinit(a);
    try t.expect(rw_meta.schema.items[8].effectiveLogicalType().? == .LIST);
    try t.expectEqual(schema.ConvertedType.LIST, rw_meta.schema.items[8].converted_type.?);
    try t.expectEqual(schema.FieldRepetitionType.OPTIONAL, rw_meta.schema.items[10].repetition_type.?);
    try tmp.dir.writeFile(io, .{ .sub_path = "out_all.parquet", .data = w1.bytes.items });
    const out_path = try tmp.dir.realPathFileAlloc(io, "out_all.parquet", a);
    const want =
        "{\"id\":0,\"vd\":null,\"vh\":null,\"vfv\":[1,2],\"d\":0}\n" ++
        "{\"id\":1,\"vd\":[],\"vh\":[],\"vfv\":[3,-4],\"d\":1.4472135954999579}\n" ++
        "{\"id\":2,\"vd\":[null,2.5],\"vh\":[null,2.5],\"vfv\":[0,5],\"d\":0.10557280900008414}\n";
    const out_sql = try over(a, "SELECT * FROM $ ORDER BY id", out_path);
    try t.expectEqualStrings(want, try answer(a, .{ .sql = out_sql }, .{}, null));

    // Codec/version variations (V1 + UNCOMPRESSED/ZSTD) round-trip identically.
    inline for (.{
        .{ schema.CompressionCodec.UNCOMPRESSED, schema.ParquetVersion.v1 },
        .{ schema.CompressionCodec.ZSTD, schema.ParquetVersion.v2 },
    }) |cfg| {
        var q: query.Query = undefined;
        try q.initSource(t.allocator, .{ .sql = try over(a, sel, path) }, null, .{ .copies = true }, null, null);
        defer q.deinit();
        var buf: Written = .{ .a = a };
        var sink = parquet.ParquetSink.initTarget(
            q.schema(),
            q.parquetLayout(),
            .{ .ctx = &buf, .write = Written.write },
        );
        defer sink.deinit();
        sink.options = .{ .codec = cfg[0], .parquet_version = cfg[1] };
        _ = try q.run(t.allocator, sink.sink());
        var bm = try metadata.open(a, buf.bytes.items);
        defer bm.deinit(a);
        try t.expectEqual(cfg[1].footer(), bm.version);
        try t.expectEqual(cfg[0], bm.row_groups.items[0].columns.items[1].meta_data.?.codec);
        try tmp.dir.writeFile(io, .{ .sub_path = "cfg.parquet", .data = buf.bytes.items });
        const cp_path = try tmp.dir.realPathFileAlloc(io, "cfg.parquet", a);
        const cp_sql = try over(a, "SELECT * FROM $ ORDER BY id", cp_path);
        try t.expectEqualStrings(want, try answer(a, .{ .sql = cp_sql }, .{}, null));
    }

    // NaN or infinity in FINITE_VECTOR fails with a decode site naming `vfv` and a FINITE_VECTOR message.
    const fv_pat = std.mem.sliceAsBytes(&fv_v);
    const fv_at = std.mem.indexOf(u8, body.items, fv_pat).?;
    for ([_]f32{ std.math.nan(f32), std.math.inf(f32) }) |bad| {
        const bad_bytes = try a.dupe(u8, body.items);
        std.mem.writeInt(u32, bad_bytes[fv_at + 4 ..][0..4], @bitCast(bad), .little);
        try tmp.dir.writeFile(io, .{ .sub_path = "bad_fv.parquet", .data = bad_bytes });
        const bad_path = try tmp.dir.realPathFileAlloc(io, "bad_fv.parquet", a);
        var diag: Diag = .{};
        try t.expectEqualStrings(
            "InvalidBinaryValue",
            try answer(a, .{ .sql = try over(a, "SELECT id, vfv FROM $", bad_path) }, .{}, &diag),
        );
        try t.expect(diag.detail == .decode);
        try t.expectEqualStrings("vfv", diag.detail.decode.column.get());
        var said: @import("../frontend.zig").Said = .{};
        @import("../frontend.zig").queryError(said.report(), error.InvalidBinaryValue, &diag);
        const msg = said.text();
        try t.expect(std.mem.indexOf(u8, msg, "column `vfv`") != null);
        try t.expect(std.mem.indexOf(u8, msg, "FINITE_VECTOR") != null);
        try t.expect(std.mem.indexOf(u8, msg, "UUID or INTERVAL") == null);
    }
}
