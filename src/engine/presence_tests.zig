//! Columns of which a query only asks whether a row has a value. The files need not agree on the type of such a column.
//! So a query of that kind has to answer over files that disagree as over files that agree and have the same NULLs.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const Diag = @import("../core/diag.zig").Diag;
const Settings = @import("choose.zig").Settings;

const dir = "ci/fixtures/parquet/";

/// Two files that agree, and the same with another type in one of them, in both orders. `$` is the files in a query,
/// `@k` a column that they always agree on, and `@h` the other.
const Files = struct {
    agree: []const u8,
    disagree: [2][]const u8,
    k: []const u8,
    h: []const u8,
    values: []const u8,

    fn words(f: Files, a: std.mem.Allocator, text: []const u8, files: []const u8) ![]const u8 {
        const k = try std.mem.replaceOwned(u8, a, text, "@k", f.k);
        const h = try std.mem.replaceOwned(u8, a, k, "@h", f.h);
        return std.mem.replaceOwned(u8, a, h, "$", try std.fmt.allocPrint(a, "'{s}'", .{files}));
    }
};

const Folder = struct {
    tmp: std.testing.TmpDir,
    a: std.mem.Allocator,

    /// The files in a folder of their own, in this order, as a pattern.
    fn put(f: Folder, name: []const u8, ending: []const u8, files: []const []const u8) ![]const u8 {
        const io = t.io;
        try f.tmp.dir.createDir(io, name, .default_dir);
        for (files, 0..) |data, i|
            try f.tmp.dir.writeFile(io, .{ .sub_path = try std.fmt.allocPrint(f.a, "{s}/{d}.{s}", .{ name, i, ending }), .data = data });
        const root = try f.tmp.dir.realPathFileAlloc(io, name, f.a);
        return std.fmt.allocPrint(f.a, "{s}/*.{s}", .{ root, ending });
    }

    fn all(f: Folder) ![2]Files {
        const csv = [_][]const u8{ "k,h\n1,10\n2,\n3,30\n", "k,h\n4,5\n5,\n6,7\n", "k,h\n4,x\n5,\n6,y\n" };
        const nested = try std.Io.Dir.cwd().readFileAlloc(t.io, dir ++ "struct_fields.parquet", f.a, .unlimited);
        // Field `a` of `st` is a text here. The group `st` can be NULL and so can its field.
        const other = try std.Io.Dir.cwd().readFileAlloc(t.io, dir ++ "struct_fields_text.parquet", f.a, .unlimited);
        const few = try std.Io.Dir.cwd().readFileAlloc(t.io, dir ++ "struct_fields_few.parquet", f.a, .unlimited);
        return .{ .{
            .agree = try f.put("csv", "csv", &.{ csv[0], csv[1] }),
            .disagree = .{ try f.put("csv1", "csv", &.{ csv[0], csv[2] }), try f.put("csv2", "csv", &.{ csv[2], csv[0] }) },
            .k = "k",
            .h = "h",
            .values = "{\"n\":4}\n",
        }, .{
            .agree = try f.put("pq", "parquet", &.{ nested, few }),
            .disagree = .{ try f.put("pq1", "parquet", &.{ nested, other }), try f.put("pq2", "parquet", &.{ other, nested }) },
            .k = "id",
            .h = "st.a",
            .values = "{\"n\":141}\n",
        } };
    }
};

/// What a query writes, or the name of its error.
fn answer(a: std.mem.Allocator, sql: []const u8, settings: Settings, diag: ?*Diag) ![]const u8 {
    var q: query.Query = undefined;
    q.init(t.allocator, sql, settings, null, diag) catch |err| return @errorName(err);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = q.run(t.allocator, sink.sink()) catch |err| return @errorName(err);
    return out.written();
}

test "engine presence: files may disagree on the type of a column that is only asked whether it has a value" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var folder: Folder = .{ .tmp = t.tmpDir(.{}), .a = a };
    defer folder.tmp.cleanup();
    for (try folder.all()) |files| {
        for (files.disagree) |two|
            try t.expectEqualStrings(files.values, try answer(a, try files.words(a, "SELECT count(@h) AS n FROM $", two), .{}, null));
        for ([_][]const u8{
            "SELECT count(@h) AS n, count(*) AS c, sum(@k) AS s FROM $",
            "SELECT sum(@k) AS s FROM $ WHERE @h IS NULL",
            "SELECT count(@h) AS n FROM $ WHERE @h IS NOT NULL",
            "SELECT count(@h) AS n, max(@k) AS m FROM $ WHERE @h IS NOT NULL AND @k = 3",
            "SELECT sum(@k) AS s FROM $ WHERE @h IS NULL OR @k < 3",
            "SELECT count(@h) FILTER (WHERE @k > 2) AS n, count(*) FILTER (WHERE @h IS NOT NULL) AS m FROM $",
            "SELECT sum(CASE WHEN @h IS NULL THEN 1 ELSE 100 END) AS s FROM $",
            "SELECT @k AS k, count(@h) AS n FROM $ GROUP BY @k ORDER BY @k",
            "SELECT count(*) AS n FROM $ WHERE @k IN (SELECT @k FROM $ WHERE @h IS NULL)",
            // A subquery passes it on.
            "SELECT count(@h) AS n FROM (SELECT * FROM $) q",
            "SELECT count(v) AS n FROM (SELECT @k AS k, @h AS v FROM $ ORDER BY @k LIMIT 3) q",
            "SELECT count(v) AS n FROM (SELECT @h AS v, @k AS k FROM $) q WHERE k > 1",
            "SELECT count(w) AS n FROM (SELECT v AS w FROM (SELECT @h AS v, @k AS k FROM $) p WHERE v IS NOT NULL) q",
            "SELECT count(v) AS n, count(k) AS m FROM (SELECT @k, @h FROM $) q(k, v)",
            "WITH q AS (SELECT @k AS k, @h AS v FROM $) SELECT count(x.v) AS n, count(y.v) AS m FROM q x JOIN q y ON x.k = y.k",
            "SELECT count(y.v) AS n, count(*) AS c FROM (SELECT @k AS k FROM $) x LEFT JOIN " ++
                "(SELECT @k AS k, @h AS v FROM $ WHERE @k < 4) y ON x.k = y.k",
            "SELECT count(*) AS n FROM (SELECT @k AS k FROM $) x JOIN (SELECT @k AS k, @h AS v FROM $) y ON x.k = y.k " ++
                "AND (y.v IS NULL OR x.k > 1)",
            "SELECT count(v) AS n FROM (SELECT @h AS v FROM $ ORDER BY CASE WHEN v IS NULL THEN 1 ELSE 0 END, @k LIMIT 3) q",
            // So does a window, which may also be what asks.
            "SELECT count(v) AS n, max(r) AS m FROM (SELECT @h AS v, row_number() OVER (ORDER BY @k) AS r FROM $) q",
            "SELECT @k AS k, count(@h) OVER (ORDER BY @k) AS n FROM $ ORDER BY k",
            "SELECT count(v) AS n, sum(c) AS c FROM (SELECT @h AS v, count(@h) OVER (PARTITION BY @k % 2) AS c FROM $) q",
            // Or no one asks for it at all.
            "SELECT sum(@k) AS s FROM (SELECT * FROM $) q",
        }) |text| {
            errdefer std.debug.print("{s}\n", .{text});
            const want = try answer(a, try files.words(a, text, files.agree), .{ .scan_all = true }, null);
            try t.expect(want[0] == '{');
            for (files.disagree) |two| {
                const sql = try files.words(a, text, two);
                for ([_]usize{ 1, 8, 32 }) |workers|
                    try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = workers, .all_workers = true }, null));
                try t.expectEqualStrings(want, try answer(a, sql, .{ .memory = 16 << 20 }, null));
            }
        }
    }
}

test "engine presence: anyone who needs the value has it refused, whoever else only asks whether there is one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var folder: Folder = .{ .tmp = t.tmpDir(.{}), .a = a };
    defer folder.tmp.cleanup();
    for (try folder.all()) |files| for ([_][]const u8{
        "SELECT @h FROM $",
        "SELECT * FROM $",
        "SELECT max(@h) AS m FROM $",
        "SELECT count(@h) AS n, max(@h) AS m FROM $",
        "SELECT max(@h) AS m, count(@h) AS n FROM $",
        "SELECT count(@h) AS n, count(DISTINCT @h) AS d FROM $",
        "SELECT count(DISTINCT @h) AS d, count(@h) AS n FROM $",
        "SELECT count(@h + 0) AS n FROM $",
        "SELECT count(@k) AS n FROM $ WHERE @h IS NOT NULL AND @h > 1",
        "SELECT @h AS v, count(*) AS n FROM $ GROUP BY @h",
        "SELECT @h AS v, count(*) AS n FROM $ GROUP BY 1",
        "SELECT @k FROM $ ORDER BY @h",
        // By an alias too.
        "SELECT @h AS v FROM $ ORDER BY v",
        "SELECT @h AS v FROM $ ORDER BY v + 1",
        "SELECT @h AS v, count(*) AS n FROM $ GROUP BY v + 1",
        "SELECT @h AS v, @k AS k FROM $ GROUP BY k HAVING sum(v) > 0",
        "SELECT count(v) AS n FROM (SELECT DISTINCT @h AS v FROM $) q",
        "SELECT count(v) AS n FROM (SELECT @h AS v FROM $ ORDER BY @h LIMIT 2) q",
        "SELECT count(v) AS n FROM (SELECT @h AS v FROM $ ORDER BY 1 LIMIT 2) q",
        "SELECT count(v) AS n FROM (SELECT @h AS v FROM $ UNION ALL SELECT @k FROM $) q",
        "SELECT count(v) AS n FROM (SELECT @h AS v FROM $ UNION ALL SELECT @h FROM $) q",
        "SELECT @k FROM $ WHERE @k IN (SELECT @h FROM $)",
        "SELECT v + 1 AS w FROM (SELECT @h AS v FROM $) q",
        "SELECT v FROM (SELECT @h AS v FROM $) q",
        "SELECT count(*) AS n FROM (SELECT @h AS v FROM $) x JOIN (SELECT @k AS k FROM $) y ON x.v = y.k",
        "SELECT count(*) AS n FROM (SELECT @h AS v FROM $) x JOIN (SELECT @h AS v FROM $) y USING (v)",
        "SELECT rank() OVER (ORDER BY @h) AS r FROM $",
        "SELECT count(@h) OVER (ORDER BY @h) AS n FROM $",
        "SELECT count(v) AS n, count(l) AS m FROM (SELECT @h AS v, lag(@h) OVER (ORDER BY @k) AS l FROM $) q",
        // One WITH and two that read it, in either order.
        "WITH q AS (SELECT @h AS v FROM $) SELECT count(v) AS n FROM q UNION ALL SELECT max(v) FROM q",
        "WITH q AS (SELECT @h AS v FROM $) SELECT max(v) AS n FROM q UNION ALL SELECT count(v) FROM q",
        "WITH q AS (SELECT @k AS k, @h AS v FROM $) SELECT k, v FROM q WHERE k IN (SELECT count(v) FROM q)",
        "WITH q AS (SELECT @k AS k, @h AS v FROM $), r AS (SELECT count(v) AS n FROM q) SELECT v FROM r JOIN q ON n = k",
    }) |text| {
        errdefer std.debug.print("{s}\n", .{text});
        for (files.disagree) |two| {
            var diag: Diag = .{};
            try t.expectEqualStrings("SchemaMismatch", try answer(a, try files.words(a, text, two), .{}, &diag));
            try t.expect(diag.column.get().len > 0);
        }
    };
}

test "engine presence: files that lack a column are refused, whatever is asked" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const folder: Folder = .{ .tmp = t.tmpDir(.{}), .a = a };
    var tmp = folder.tmp;
    defer tmp.cleanup();
    const both = "k,h\n1,10\n2,\n";
    for ([_][2][]const u8{ .{ both, "k\n3\n" }, .{ "k\n3\n", both }, .{ both, "h,k\n10,3\n" }, .{ "h,k\n10,3\n", both } }, 0..) |two, i| {
        const files = try folder.put(try std.fmt.allocPrint(a, "f{d}", .{i}), "csv", &two);
        for ([_][]const u8{ "count(h)", "count(k)", "count(*)", "count(CASE WHEN h IS NULL THEN 1 END)" }) |what|
            try t.expectEqualStrings(
                "SchemaMismatch",
                try answer(a, try std.fmt.allocPrint(a, "SELECT {s} AS n FROM '{s}'", .{ what, files }), .{}, null),
            );
    }
}
