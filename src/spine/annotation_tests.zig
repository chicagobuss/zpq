//! Columns whose annotation is newer than this reader.
const std = @import("std");
const query = @import("query.zig");
const parquet = @import("output/parquet.zig");
const metadata = @import("../core/parquet/metadata.zig");
const t = std.testing;

const file = "ci/fixtures/parquet/format_unknown.parquet";

fn expect(sql: []const u8, want: []const u8) !void {
    errdefer std.debug.print("{s}\n", .{sql});
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{}, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(t.allocator);
    defer out.deinit();
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    try t.expectEqualStrings(want, out.written());
}

test "annotations: a column with one that nobody knows yet is read as it is stored" {
    const u = "\"column with unknown type\"";
    try expect("SELECT * FROM '" ++ file ++ "' LIMIT 2",
        \\{"column with known type":"known string 1","column with unknown type":"unknown string 1"}
        \\{"column with known type":"known string 2","column with unknown type":"unknown string 2"}
        \\
    );
    try expect("SELECT " ++ u ++ " AS u FROM '" ++ file ++ "' WHERE " ++ u ++ " = 'unknown string 2'",
        \\{"u":"unknown string 2"}
        \\
    );
    try expect("SELECT count(*) AS n, max(" ++ u ++ ") AS m, count(DISTINCT " ++ u ++ ") AS d FROM '" ++ file ++ "'",
        \\{"n":3,"m":"unknown string 3","d":3}
        \\
    );
}

/// Whether the column kept its annotation in a file that a query wrote, and how many row groups were copied.
fn writes(sql: []const u8, copied: usize) !void {
    errdefer std.debug.print("{s}\n", .{sql});
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    const stored = try metadata.open(a, try std.Io.Dir.cwd().readFileAlloc(io, file, a, .limited(1 << 20)));
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .copies = true }, null, null);
    defer q.deinit();
    const sink: *parquet.ParquetSink = try .init(t.allocator, q.schema(), q.parquetLayout());
    defer sink.deinit();
    _ = try q.run(t.allocator, sink.sink());
    try t.expectEqual(copied, sink.raw_rgs_copied);
    const written = try metadata.open(a, sink.committed);
    const last = &written.schema.items[written.schema.items.len - 1];
    try t.expect(last.sameAnnotation(&stored.schema.items[2]));
    try t.expect(last.logical_type_raw.len > 0);
    // Nobody here knows how its values are ordered.
    for (written.row_groups.items) |rg| {
        const cm = rg.columns.items[rg.columns.items.len - 1].meta_data.?;
        if (cm.statistics) |s| try t.expect(s.min_value == null and s.max_value == null);
    }
}

test "annotations: one that nobody knows is written again, with the row group or with its rows" {
    try writes("SELECT * FROM '" ++ file ++ "'", 1);
    try writes("SELECT * FROM '" ++ file ++ "' LIMIT 2", 0);
    try writes("SELECT \"column with unknown type\" FROM '" ++ file ++ "'", 1);
    try writes("SELECT \"column with unknown type\" FROM '" ++ file ++ "' LIMIT 2", 0);
}
