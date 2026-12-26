//! What the planner asks the footers about a query's columns, and what it does with the answers.
const std = @import("std");
const query = @import("query.zig");
const counts = @import("read/counts.zig");
const write = @import("read/learn_tests.zig").write;
const t = std.testing;

fn plan(q: *query.Query, sql: []const u8, memory: ?usize) !void {
    try q.init(t.allocator, sql, .{ .workers = 4, .memory = memory }, null, null);
}

test "facts: the footers are asked only about columns that a decision depends on, and once" {
    const f = "'ci/fixtures/parquet/nested_key_shape.parquet'";
    const g = "'ci/fixtures/parquet/dictionary_fallback.parquet'";
    for ([_]struct { []const u8, usize }{
        .{ "SELECT * FROM " ++ g, 0 },
        .{ "SELECT count(*) FROM " ++ f, 0 },
        .{ "SELECT id, k, count(*) FROM " ++ g ++ " GROUP BY id, k", 0 },
        // Are there many more groups than are wanted?
        .{ "SELECT id, k, count(*) FROM " ++ g ++ " GROUP BY id, k ORDER BY k LIMIT 3", 1 },
        // Between which numbers are the keys of the other side?
        .{ "SELECT * FROM " ++ g ++ " WHERE k IN (SELECT id FROM " ++ g ++ " WHERE id < 9)", 1 },
        // Which of the two is joined to the other, by how many rows each key has at both ends?
        .{ "SELECT x.id, y.k FROM " ++ g ++ " x JOIN " ++ g ++ " y ON x.id = y.k", 2 },
    }) |case| for ([_]?usize{ null, 64 << 20 }) |memory| {
        const sql, const want = case;
        errdefer std.debug.print("{s}\n", .{sql});
        _ = counts.take(.columns_asked_about);
        var q: query.Query = undefined;
        try plan(&q, sql, memory);
        defer q.deinit();
        try t.expectEqual(want, counts.take(.columns_asked_about));
    };
}

test "facts: how many values fit between the bounds of a key decides the order, also if it is unsigned" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    // `x` is unsigned in all of them. In `many` it has 4 values in 40 rows, and `y` has 5 in the 20 rows of `few`.
    try write(a, tmp.dir, "all.parquet", .unsigned, &.{ 90, 90, 90, 90, 90, 90 });
    try write(a, tmp.dir, "many.parquet", .unsigned, &.{ 3, 3, 3, 3 });
    try write(a, tmp.dir, "few.parquet", .unsigned, &.{ 4, 4 });
    const sql = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}/all.parquet' f " ++
        "JOIN '{s}/many.parquet' m ON f.x = m.x JOIN '{s}/few.parquet' s ON f.y = s.y", .{ folder, folder, folder });
    var q: query.Query = undefined;
    try plan(&q, sql, null);
    defer q.deinit();
    // Each row of `f` finds four rows in `few` and ten in `many`.
    const first = for (q.bound.relations) |relation| {
        if (relation.does == .join) break relation.inputs[1];
    } else return error.NoJoin;
    var id = first;
    while (q.bound.relations[id.index()].does != .source) id = q.bound.relations[id.index()].inputs[0];
    const name = q.bound.sources[q.bound.relations[id.index()].does.source.id.index()].name;
    try t.expect(std.mem.endsWith(u8, name, "few.parquet"));
}

test "facts: a query opens a file with a small footer to describe it and to read it, and no third time" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const bytes = try @import("../local_fs.zig").readFile(a, "ci/fixtures/parquet/dictionary_fallback.parquet");
    const files = 20;
    for (0..files) |i| {
        var name: [16]u8 = undefined;
        try tmp.dir.writeFile(t.io, .{ .sub_path = try std.fmt.bufPrint(&name, "{d}.parquet", .{i}), .data = bytes });
    }
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    for ([_][]const u8{ "SELECT count(*) AS n", "SELECT id, k", "SELECT k, count(*) AS n" }) |list| {
        const sql = try std.fmt.allocPrint(a, "{s} FROM '{s}/*.parquet'{s}", .{
            list, folder, if (std.mem.startsWith(u8, list, "SELECT k")) " GROUP BY k" else "",
        });
        errdefer std.debug.print("{s}\n", .{sql});
        _ = counts.take(.files_opened);
        var q: query.Query = undefined;
        try plan(&q, sql, null);
        defer q.deinit();
        try t.expectEqual(files, counts.take(.files_opened));
        var out: std.Io.Writer.Discarding = .init(&.{});
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqual(files, counts.take(.files_opened));
    }
}

test "facts: to run, a query opens the files that its footers leave something of, and refuses any that changed" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const files = 20;
    const write_file = @import("types_tests.zig").writeParquetFile;
    var name: [16]u8 = undefined;
    // File `i` has the ten numbers from `10 * i` on.
    for (0..files) |i| {
        var own: [10]i64 = undefined;
        for (&own, 10 * i..) |*x, n| x.* = @intCast(n);
        try write_file(a, tmp.dir, try std.fmt.bufPrint(&name, "{d:0>2}.parquet", .{i}), &.{
            .{ .name = "x", .meaning = .{ .int = .{} } },
        }, .{ .len = own.len, .columns = &.{.{ .data = .{ .int = &own } }} });
    }
    const glob = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(x) AS s FROM '{s}/*.parquet' WHERE x", .{folder});
    for ([_]struct { []const u8, usize, []const u8 }{
        .{ "BETWEEN 73 AND 75", 1, "{\"n\":3,\"s\":222}\n" },
        .{ "IN (9, 10, 199)", 3, "{\"n\":3,\"s\":218}\n" },
        .{ "> 199", 0, "{\"n\":0,\"s\":null}\n" },
        .{ ">= 0", files, "{\"n\":200,\"s\":19900}\n" },
    }) |case| for ([_]usize{ 1, 4 }) |workers| {
        const where, const opened, const answer = case;
        errdefer std.debug.print("x {s}, {d} workers\n", .{ where, workers });
        var q: query.Query = undefined;
        try q.init(t.allocator, try std.mem.join(a, " ", &.{ glob, where }), .{ .workers = workers }, null, null);
        defer q.deinit();
        _ = counts.take(.files_opened);
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqual(opened, counts.take(.files_opened));
        try t.expectEqualStrings(answer, out.written());
    };
    // One is another file now, or isn't there: the footer that ruled it out was not its own.
    for ([_]bool{ true, false }) |there| {
        var q: query.Query = undefined;
        try plan(&q, try std.mem.join(a, " ", &.{ glob, "BETWEEN 73 AND 75" }), null);
        defer q.deinit();
        try tmp.dir.deleteFile(t.io, "03.parquet");
        if (there) try write_file(a, tmp.dir, "03.parquet", &.{.{ .name = "x", .meaning = .{ .int = .{} } }}, .{
            .len = 11,
            .columns = &.{.{ .data = .{ .int = &@as([11]i64, @splat(74)) } }},
        });
        var out: std.Io.Writer.Discarding = .init(&.{});
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        try t.expectError(error.SourceChanged, q.run(t.allocator, sink.sink()));
    }
}
