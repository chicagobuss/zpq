//! Rows that a file's page index rules out. The same conditions written so that no reader sees through them say what has
//! to come out.
const std = @import("std");
const t = std.testing;
const query = @import("../query.zig");
const counts = @import("counts.zig");
const split = @import("split.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const withFilter = @import("chosen_tests.zig").withFilter;

const dir = "ci/fixtures/parquet/";

fn answer(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    return answerWith(a, sql, 1);
}
fn answerWith(a: std.mem.Allocator, sql: []const u8, workers: usize) ![]const u8 {
    var q: query.Query = undefined;
    q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true }, null, null) catch |err|
        return @errorName(err);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = q.run(t.allocator, sink.sink()) catch |err| return @errorName(err);
    return out.written();
}

test "engine read: pages that the index rules out change no answer" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { file: []const u8, all: []const u8, conditions: []const []const u8 };
    for ([_]Case{
        .{ .file = "decimal_int96_page_index", .all = "count(*) AS n, sum(id) AS s, min(d9o) AS a, max(d18) AS b", .conditions = &.{
            "id BETWEEN 700 AND 720",
            "id < 40",
            "id >= 1490",
            "id IN (3, 1100, 2900)",
            "d9 > 54.0",
            "d9o > 54.0",
            "d9o IS NULL AND id > 1000",
            "id > 200 AND d18 < 0.1",
            "id <> 5",
        } },
        .{
            .file = "null_pages",
            .all = "count(*) AS n, sum(id) AS s, count(v) AS c",
            .conditions = &.{
                "v > 300",
                "v IS NOT NULL",
                "v IS NULL",
                "v IS NULL AND id < 900",
                // Where a page of nothing but NULLs has rows that pass.
                "v IS NOT DISTINCT FROM NULL",
                "coalesce(v, 0) = 0",
                "v >= 900 OR v IS NULL",
                "NOT (v IS NOT NULL)",
                "NOT (v IS NOT NULL AND v < 900)",
                "v = 300 OR v IS NOT DISTINCT FROM NULL",
                // And where it has none.
                "NOT (v < 300)",
                "NOT (v IS NULL OR v < 900)",
                "s.a = 500",
                "s.b < 10",
                "id BETWEEN 250 AND 260 OR id = 900",
            },
        },
        // Pages of doubles: one with a NaN among its values, which no bound tells, and one of NULLs.
        .{ .file = "nan_pages", .all = "count(*) AS n, sum(id) AS s, count(d) AS c", .conditions = &.{
            "d > 50",
            "NOT (d <= 50)",
            "d < 2",
            "d = 101",
            "d <> 1",
            "d BETWEEN -6 AND -5",
            "d >= 100 OR d IS NULL",
        } },
        .{ .file = "filtered_records_indexed", .all = "count(*) AS n, sum(f) AS s, max(b) AS m, count(k) AS c", .conditions = &.{
            "f = 700",
            "f < 100",
            "b > 'k'",
            "k = 9223372036854775807",
            "f BETWEEN 100 AND 110 AND k IS NOT NULL",
        } },
    }) |case| {
        _ = counts.take(.index_contradicted);
        _ = counts.take(.ruled_out_by_page);
        for (case.conditions) |condition| {
            errdefer std.debug.print("{s} WHERE {s}\n", .{ case.file, condition });
            const from = try std.fmt.allocPrint(a, "FROM '" ++ dir ++ "{s}.parquet' WHERE", .{case.file});
            for ([_][]const u8{ case.all, "*" }) |select| {
                if (select.len == 1 and case.file[0] == 'n') continue;
                const quick = try std.fmt.allocPrint(a, "SELECT {s} {s} {s}", .{ select, from, condition });
                const hidden = "SELECT {s} {s} CASE WHEN {s} THEN 1 ELSE 0 END = 1";
                const slow = try std.fmt.allocPrint(a, hidden, .{ select, from, condition });
                const got = try answer(a, quick);
                try t.expect(got.len == 0 or got[0] == '{');
                try t.expectEqualStrings(try answer(a, slow), got);
            }
        }
        try t.expect(counts.take(.ruled_out_by_page) > 0);
        try t.expectEqual(0, counts.take(.index_contradicted));
    }
}

test "engine read: a damaged page index rules nothing out" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    const path = dir ++ "decimal_int96_page_index.parquet";
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(1 << 20));
    const meta = try metadata.open(a, bytes);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const want = try answer(a, "SELECT count(*) AS n, sum(d9) AS s FROM '" ++ path ++ "' WHERE id BETWEEN 700 AND 720");
    for ([_]u8{ 0x00, 0xff, 0x19 }) |with| for ([_]bool{ true, false }) |values| {
        const damaged = try a.dupe(u8, bytes);
        for (meta.row_groups.items) |rg| {
            const chunk = rg.columns.items[0];
            const from: usize = @intCast(if (values) chunk.column_index_offset.? else chunk.offset_index_offset.?);
            const len: usize = @intCast(if (values) chunk.column_index_length.? else chunk.offset_index_length.?);
            @memset(damaged[from..][0..len], with);
        }
        try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = damaged });
        const file = try tmp.dir.realPathFileAlloc(io, "x.parquet", a);
        _ = counts.take(.ruled_out_by_page);
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(d9) AS s FROM '{s}' WHERE id BETWEEN 700 AND 720", .{file});
        try t.expectEqualStrings(want, try answer(a, sql));
        try t.expectEqual(0, counts.take(.ruled_out_by_page));
    };
}

test "engine read: an index with pages that begin some rows before or after its own loses no row" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, dir ++ "false_rows.parquet", a, .limited(1 << 20));
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Of `x`, which counts up from 0 in pages of 8192 rows, one page begins `by` rows later than it does.
    for ([_]i64{ 0, 1, -1, 5, -5, 300, -300 }) |by| for (1..4) |at| {
        try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = try withFilter(a, bytes, at, &.{by}, false) });
        const file = try tmp.dir.realPathFileAlloc(io, "x.parquet", a);
        const page = at * 8192;
        const around: [2]usize = .{ page - 8, page + 8 };
        const ranges = [_][2]usize{ .{ page - 1, page - 1 }, .{ page, page }, around, .{ page - 8000, page } };
        for (ranges, 0..) |range, i| {
            for ([_]usize{ 1, 4 }) |workers| {
                errdefer std.debug.print("page {d} by {d}, {any}, {d} workers\n", .{ at, by, range, workers });
                const from, const to = range;
                const sql = try std.fmt.allocPrint(
                    a,
                    "SELECT count(*) AS n, sum(v) AS s FROM '{s}' WHERE x BETWEEN {d} AND {d}",
                    .{ file, from, to },
                );
                const n = to - from + 1;
                const want = try std.fmt.allocPrint(a, "{{\"n\":{d},\"s\":{d}}}\n", .{ n, 10 * (from + to) * n / 2 });
                _ = counts.take(.ruled_out_by_page);
                _ = counts.take(.index_contradicted);
                try t.expectEqualStrings(want, try answerWith(a, sql, workers));
                if (by == 0) try t.expect(counts.take(.ruled_out_by_page) > 0);
                // Between two pages that are both read it does no harm, and nobody looks.
                if (by == 0 or i < 2) try t.expectEqual(by != 0, counts.take(.index_contradicted) > 0);
            }
        }
    };
    // One wanted page is all in another part of the row group by the index, or where the next column rules out rows.
    const usual = split.tested;
    defer split.tested = usual;
    const moved = [_][2]i64{ .{ 8308, 7616 }, .{ -8184, -8576 } };
    for ([_]?u64{ 1 << 10, null }) |least| for (moved, 1..) |by, at| {
        split.tested = least;
        try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = try withFilter(a, bytes, at, &by, false) });
        const file = try tmp.dir.realPathFileAlloc(io, "x.parquet", a);
        const from = at * 8192;
        for ([_]bool{ false, true }) |two| {
            errdefer std.debug.print("page {d}, {?d}, two columns {}\n", .{ at, least, two });
            const also = try std.fmt.allocPrint(a, " AND v BETWEEN {d} AND {d}", .{ 10 * from, 10 * from + 81910 });
            const sql = try std.fmt.allocPrint(
                a,
                "SELECT count(*) AS n, min(v) AS a FROM '{s}' WHERE x BETWEEN {d} AND {d}{s}",
                .{ file, from, from + 8191, if (two) also else "" },
            );
            const want = try std.fmt.allocPrint(a, "{{\"n\":8192,\"a\":{d}}}\n", .{10 * from});
            _ = counts.take(.divided);
            try t.expectEqualStrings(want, try answerWith(a, sql, 4));
            try t.expectEqual(least != null, counts.take(.divided) > 0);
        }
    };
}

test "engine read: a page without bounds, or with NaN for one, may have any value" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const nan: [8]u8 = @bitCast(std.math.nan(f64));
    const Case = struct { file: []const u8 = "filtered_records_indexed", column: []const u8, condition: []const u8, bound: []const u8 };
    for ([_]Case{
        .{ .column = "f", .condition = "f = 700", .bound = "" },
        .{ .file = "nan_pages", .column = "d", .condition = "d > 50", .bound = "" },
        .{ .file = "nan_pages", .column = "d", .condition = "d > 50", .bound = &nan },
        .{ .file = "nan_pages", .column = "d", .condition = "d < -5", .bound = &nan },
        .{ .column = "b", .condition = "b > 'k'", .bound = "" },
        .{ .column = "k", .condition = "k = 9223372036854775807", .bound = "" },
    }) |case| {
        errdefer std.debug.print("{s}, {d} bytes\n", .{ case.condition, case.bound.len });
        const path = try std.fmt.allocPrint(a, dir ++ "{s}.parquet", .{case.file});
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(1 << 20));
        const meta = try metadata.open(a, bytes);
        const all = "SELECT count(*) AS n FROM '{s}' WHERE {s}";
        const want = try answer(a, try std.fmt.allocPrint(a, all, .{ path, case.condition }));
        const changed = try a.dupe(u8, bytes);
        var pages: usize = 0;
        for (meta.row_groups.items) |rg| for (rg.columns.items) |chunk| {
            if (!std.mem.eql(u8, chunk.meta_data.?.path_in_schema.items[0], case.column)) continue;
            const place = changed[@intCast(chunk.column_index_offset.?)..][0..@intCast(chunk.column_index_length.?)];
            var reader: thrift.Reader = .init(try a.dupe(u8, place));
            var index: schema.ColumnIndex = try .read(a, &reader);
            for (index.null_pages.items, index.min_values.items, index.max_values.items) |nothing, *min, *max| {
                if (nothing) continue;
                min.* = case.bound;
                max.* = case.bound;
                pages += 1;
            }
            var writer: thrift.Writer = .init(a);
            try index.write(&writer);
            // What is left of the old index comes after the end of the new one.
            @memcpy(place[0..writer.bytes().len], writer.bytes());
        };
        try t.expect(pages > 1);
        try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = changed });
        const file = try tmp.dir.realPathFileAlloc(io, "x.parquet", a);
        _ = counts.take(.ruled_out_by_page);
        try t.expectEqualStrings(want, try answer(a, try std.fmt.allocPrint(a, all, .{ file, case.condition })));
        try t.expectEqual(0, counts.take(.ruled_out_by_page));
    }
}

test "engine read: a column that only the filter reads isn't read where every row passes" {
    // The footer proves these. Whoever reads the column all the same meets the damage.
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, dir ++ "decimal_int96_page_index.parquet", a, .limited(1 << 20));
    const meta = try metadata.open(a, bytes);
    for (meta.row_groups.items) |rg| {
        const cm = rg.columns.items[0].meta_data.?;
        const from: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        @memset(bytes[from..][0..@intCast(cm.total_compressed_size)], 0xff);
    }
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = bytes });
    const file = try tmp.dir.realPathFileAlloc(io, "x.parquet", a);
    for ([_][]const u8{
        "SELECT count(*) AS n FROM '{s}' WHERE id >= 0",
        "SELECT count(d9) AS n FROM '{s}' WHERE id >= 0 AND id < 100000",
        "SELECT count(*) AS n FROM (SELECT d9 FROM '{s}' WHERE id >= 0 ORDER BY d9 LIMIT 3000) q",
    }) |words| {
        errdefer std.debug.print("{s}\n", .{words});
        const sql = try std.mem.replaceOwned(u8, a, words, "{s}", file);
        try t.expectEqualStrings("{\"n\":3000}\n", try answer(a, sql));
    }
}
