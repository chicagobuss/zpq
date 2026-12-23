//! Fields of groups as ordinary columns. `struct_fields.parquet` has groups in every mix of optional and required, with
//! NULL at each level, and `struct_fields_flat.parquet` the same rows in flat columns with the same labels. So the same
//! words have to give the same answer over both.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const metadata = @import("../core/parquet/metadata.zig");
const Diag = @import("../core/diag.zig").Diag;
const Settings = @import("choose.zig").Settings;

const dir = "ci/fixtures/parquet/";
const nested = dir ++ "struct_fields.parquet";
const flat = dir ++ "struct_fields_flat.parquet";
/// Field `a` of `st` is a text here.
const other = dir ++ "struct_fields_text.parquet";
const twin = dir ++ "dotted_twin.parquet";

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

test "spine nested: a field answers like a flat column with the same values" {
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

test "spine nested: a field is called by its path, its group is none, and quotes keep it apart from a flat column" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][2][]const u8{
        .{ "SELECT st.a FROM $ WHERE id = 2", "{\"st.a\":2}\n" },
        .{ "SELECT \"st\".\"a\" FROM $ WHERE id = 2", "{\"st.a\":2}\n" },
        .{ "SELECT \"st\".a, st.\"s\" FROM $ WHERE id = 2", "{\"st.a\":2,\"st.s\":\"t2\"}\n" },
        .{ "SELECT \"st\".\"deep\".\"x\" FROM $ WHERE id = 2", "{\"st.deep.x\":20}\n" },
        .{ "SELECT a, x FROM $ WHERE s = 't2' AND id < 9", "{\"st.a\":2,\"st.deep.x\":20}\n" },
        // An alias comes before a field that is only named by its last name.
        .{ "SELECT id AS x FROM $ WHERE id < 5 ORDER BY x DESC LIMIT 1", "{\"x\":4}\n" },
        // The table in front of the dot comes before the group.
        .{ "SELECT st.id FROM $ st WHERE st.id = 2 AND st.a = 2", "{\"id\":2}\n" },
        .{ "SELECT st FROM $", "NestedColumnSelected" },
        .{ "SELECT count(st) AS n FROM $", "NestedColumnSelected" },
        .{ "SELECT id FROM $ WHERE st = 1", "NestedColumnSelected" },
        .{ "SELECT st.deep FROM $", "NestedColumnSelected" },
        .{ "SELECT \"st.a\" FROM $", "UnknownColumn" },
        .{ "SELECT st.b FROM $", "UnknownColumn" },
        .{ "SELECT q.st.a FROM $ q", "UnknownColumn" },
        .{ "SELECT st.a.b FROM $", "UnknownColumn" },
        .{ "SELECT st.a, st.a FROM $", "DuplicateOutputColumn" },
        .{ "SELECT st.a FROM $ x JOIN $ y ON x.id = y.id", "AmbiguousColumn" },
        // The answer of a subquery has columns with names of their own.
        .{ "SELECT a FROM (SELECT st.a FROM $) q", "UnknownColumn" },
        .{ "SELECT \"st\".\"a\" FROM (SELECT st.a FROM $) q", "UnknownColumn" },
        .{ "SELECT k FROM (SELECT * FROM $) q(k, l) WHERE l = 2", "{\"k\":2}\n" },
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
        .{ "SELECT a FROM $", "NestedColumnSelected" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectEqualStrings(case[1], try answer(a, .{ .sql = try over(a, case[0], twin) }, .{}, null));
    }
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
    // The column that USING hides isn't found by way of its dot either.
    const using = "SELECT count(a.b) AS n FROM $ x JOIN $ y USING (\"a.b\")";
    try t.expectEqualStrings("{\"n\":2}\n", try answer(a, .{ .sql = try over(a, using, twin) }, .{}, null));
}

test "spine nested: flags name fields as SQL does, and a group in --columns is all its fields" {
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

test "spine nested: files of one query need the same fields in the same places" {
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

test "spine nested: statistics of a field spare the row groups that have none of the wanted rows" {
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

test "spine nested: a field isn't written as a flat column" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]struct { []const u8, bool }{
        .{ "SELECT * FROM $", false },
        .{ "SELECT * FROM $ LIMIT 0", false },
        .{ "SELECT st.a FROM $", false },
        .{ "SELECT st.a AS q FROM $ WHERE id = 1", false },
        .{ "SELECT id, st.s FROM $ ORDER BY st.s LIMIT 3", false },
        .{ "SELECT DISTINCT st.s FROM $", false },
        .{ "SELECT * FROM (SELECT * FROM $) q WHERE id = 1", false },
        .{ "SELECT q.id, st.a FROM $ q JOIN (SELECT id AS k FROM $) r ON q.id = r.k", false },
        .{ "SELECT r.id, st.a FROM (SELECT id FROM $) r JOIN $ q ON q.id = r.id", false },
        .{ "SELECT id FROM $ UNION ALL SELECT st.a FROM $", false },
        .{ "SELECT id FROM $ WHERE st.a = 1", true },
        .{ "SELECT id FROM $ ORDER BY st.a LIMIT 3", true },
        .{ "SELECT max(st.a) AS m FROM $", true },
        .{ "SELECT id, st.a + 1 AS v FROM $", true },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var q: query.Query = undefined;
        const made = q.init(t.allocator, try over(a, case[0], nested), .{ .copies = true }, null, null);
        if (case[1]) {
            try made;
            q.deinit();
        } else try t.expectError(error.UnsupportedColumn, made);
    }
}
