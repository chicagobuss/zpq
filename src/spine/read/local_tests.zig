const std = @import("std");
const C = @import("../contract.zig");
const read = @import("../read.zig");
const t = std.testing;
const lease = C.Lease{ .allocator = t.allocator, .bytes = 16 << 20 };
const file = "ci/fixtures/parquet/column_order.parquet";
test "spine read: local projection, resume, pause, independent workers and repeated files" {
    const r = try read.open(null, lease, .{ .name = file, .schema = &.{}, .paths = &.{ file, file } }, .{ .source = 0, .columns = &.{ 1, 0 } }, 2, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 1));
    const x = (try r.nextTile(0, .{})).?.tile;
    try t.expectEqual(1, x.first);
    try t.expectEqual(2, x.len);
    try t.expectEqualSlices(i64, &.{ 2, 3 }, x.columns[0].data.int);
    try t.expect(try r.nextTile(1, .{ .stop = true }) == null);
    try t.expect(try r.segment(1, 2, 0));
    const y = (try r.nextTile(1, .{})).?.tile;
    try t.expectEqualStrings("B", y.columns[1].data.text[0]);
    r.pause(true);
    try t.expect(try r.segment(1, 4, 0));
    try t.expect(try r.nextTile(1, .{}) == null);
    try t.expectEqualStrings("a", x.columns[1].data.text[0]);
    try t.expect(try r.nextTile(0, .{}) == null);
    r.pause(false);
    try t.expect(!try r.segment(0, 4, 0));
    try t.expectError(error.BadCursor, r.segment(0, 0, 4));
    try t.expect(try r.nextTile(0, .{ .stop = true }) == null);
    r.close();
    try t.expect(try r.nextTile(0, .{ .stop = true }) == null);
    r.close();
}
test "spine read: dictionary, definition levels, raw bytes and bad footer" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    for ([_]bool{ true, false }) |codes| {
        const r = try read.open(null, lease, src, .{ .source = 0, .columns = &.{1}, .mode = if (codes) .codes else .raw }, 1, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0, 0));
        const offer = (try r.nextTile(0, .{})).?;
        if (codes) {
            const x = offer.tile.columns[0];
            try t.expect(x.valid[0] & 3 == 2);
            try t.expect(x.data == .dictionary);
            const d = x.data.dictionary;
            try t.expectEqual(-1, d.values.int[d.codes[1]]);
        } else {
            try t.expectEqual(4, offer.frame.chunks.len);
            try t.expectEqual(2048, offer.frame.rows);
            try t.expect(offer.frame.metadata != null);
        }
    }
    try t.expectError(error.BadMagic, read.open(null, lease, .{ .name = "build.zig", .schema = &.{}, .paths = &.{ file, "build.zig" } }, .{ .source = 0, .columns = &.{0} }, 1, .{}));
}

test "spine read: text candidate holes preserve the physical cursor" {
    const r = try read.open(null, lease, .{ .name = file, .schema = &.{} }, .{ .source = 0, .columns = &.{ 1, 0 }, .key = 0 }, 1, .{ .text_keys = &.{"a"} });
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 0));
    const tile = (try r.nextTile(0, .{})).?.tile;
    try t.expectEqual(3, tile.first + tile.len);
    try t.expectEqual(2, tile.keep[0]);
}

test "spine read: code requests allow plain fallback" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    const r = try read.open(null, lease, src, .{ .source = 0, .columns = &.{0}, .mode = .codes }, 1, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 0));
    const col = (try r.nextTile(0, .{})).?.tile.columns[0];
    try t.expect(col.data == .int);
    try t.expectEqual(-32767, col.data.int[1]);
}

test "spine read: describe sorted files and reject incompatible schemas" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const src = try read.describe(null, a, "ci/fixtures/parquet/count_certificate_*.parquet");
    try t.expectEqual(2, src.paths.len);
    try t.expect(std.mem.lessThan(u8, src.paths[0], src.paths[1]));
    try t.expectEqual(C.Type.int, src.schema[0].ty);
    try t.expect(src.schema[1].nullable);
    const single = try read.describe(null, a, file);
    try t.expectEqualStrings("s", single.schema[0].name);
    try t.expectEqual(C.Type.text, single.schema[0].ty);
    try t.expectError(error.SchemaMismatch, read.describe(null, a, "ci/fixtures/parquet/c*.parquet"));
    try t.expectError(error.UnsupportedColumn, read.describe(null, a, "ci/fixtures/parquet/decimal_exact.parquet"));
    try t.expectError(error.NoFiles, read.describe(null, a, "ci/fixtures/parquet/missing*.parquet"));
}
