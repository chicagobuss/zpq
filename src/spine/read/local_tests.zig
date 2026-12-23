const std = @import("std");
const C = @import("../contract.zig");
const read = @import("../read.zig");
const t = std.testing;
const lease = C.Lease{ .allocator = t.allocator, .bytes = 16 << 20 };
const file = "ci/fixtures/parquet/column_order.parquet";
fn between(id: C.Id, lower: i64, upper: ?i64) C.Cut {
    const range: C.Range = .{ .int = .{ .lower = lower, .upper = upper } };
    return .{ .column = .{ .id = id, .set = .{ .range = range }, .keep_null = false } };
}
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
    const wait: C.Cut = .{ .after_seal = .{ .producer = 0, .target = .{ .column = 0 } } };
    const plan = C.ReadPlan{ .source = 0, .columns = &.{ 1, 0 }, .cuts = &.{wait} };
    const key = [_]C.Cut{.{ .column = .{ .id = 0, .set = .{ .keys = .{ .text = &.{"a"} } }, .keep_null = false } }};
    const r = try read.open(null, lease, .{ .name = file, .schema = &.{} }, plan, 1, .{ .cuts = &key });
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

test "spine read: raw bounds prove the full group, decode a boundary, skip a miss" {
    const frame = @import("../../core/parquet/frame.zig");
    const fast = @import("../../core/writer/fastpath.zig");
    const src = C.Source{ .name = file, .schema = &.{} };
    const plan = C.ReadPlan{ .source = 0, .columns = &.{1}, .mode = .raw };
    const r = try read.open(null, lease, src, plan, 1, .{ .cuts = &.{between(1, 1, 3)} });
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 0));
    const f = (try r.nextTile(0, .{})).?.frame;
    try t.expectEqualStrings(frame.format, f.format);
    const desc: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata.?));
    try t.expect(desc.rg == &desc.meta.row_groups.items[0]);
    try t.expectEqual(2, f.chunks.len);
    for (f.chunks, desc.rg.columns.items) |chunk, col| {
        const cm = col.meta_data.?;
        const span = fast.chunkRange(&cm, desc.byte_origin + f.bytes.len).?;
        try t.expectEqual(span.len, chunk.len);
        try t.expect(chunk.ptr == f.bytes.ptr + (span.start - desc.byte_origin));
    }
    try t.expect(try r.nextTile(0, .{}) == null);
    try t.expect(try r.segment(0, 1, 0));
    try t.expect(try r.nextTile(0, .{}) == null);

    const boundary = try read.open(null, lease, src, plan, 1, .{ .cuts = &.{between(1, 2, null)} });
    defer boundary.deinit();
    defer boundary.close();
    try t.expect(try boundary.segment(0, 0, 0));
    const x = (try boundary.nextTile(0, .{})).?.tile;
    try t.expectEqual(1, x.columns.len);
    try t.expectEqualSlices(i64, &.{ 1, 2, 3 }, x.columns[0].data.int);
}

test "spine read: a NULL prevents raw copy even inside the widest integer bounds" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    const plan = C.ReadPlan{ .source = 0, .columns = &.{0}, .mode = .raw };
    const r = try read.open(null, lease, src, plan, 1, .{ .cuts = &.{between(0, std.math.minInt(i64), null)} });
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 0));
    const x = (try r.nextTile(0, .{})).?.tile;
    try t.expectEqual(0, x.columns[0].valid[0] & 1);
}

test "spine read: local count uses only footer or CSV record boundaries" {
    const fields: C.Schema = &.{ .{ .name = "s", .ty = .text }, .{ .name = "i", .ty = .int } };
    const csv_fields: [8]C.Field = @splat(fields[1]);
    for ([_]C.Source{
        .{ .name = file, .schema = fields },
        .{ .name = "tools/check/goldens/limit_filter/nulls.csv", .schema = &csv_fields },
    }, [_]usize{ 2, 9 }) |src, expected| {
        const r = try read.open(null, lease, src, .{ .source = 0, .columns = &.{} }, 1, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0, 1));
        const x = (try r.nextTile(0, .{})).?.tile;
        try t.expectEqual(0, x.columns.len);
        try t.expectEqual(1, x.first);
        try t.expectEqual(expected, x.len);
    }
}

test "spine read: pin every path including a same-size replacement on the second pass" {
    const fs = @import("../../local_fs.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "a.csv", .data = "k\n1\n" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "b.csv", .data = "k\n2\n" });
    const src = try read.describe(null, a, try std.fs.path.join(a, &.{ tmp.path, "*.csv" }));
    try t.expect(src.canReplayPinned());
    try t.expectEqual(2, src.versions.len);
    const plan = C.ReadPlan{ .source = 0, .columns = &.{0} };
    {
        const r = try read.open(null, lease, src, plan, 1, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 1, 0));
        try t.expectEqual(2, (try r.nextTile(0, .{})).?.tile.columns[0].data.int[0]);
    }
    try tmp.dir.writeFile(t.io, .{ .sub_path = "new", .data = "k\n3\n" });
    try fs.rename(try std.fs.path.join(a, &.{ tmp.path, "new" }), src.paths[1]);
    try t.expectError(error.SourceChanged, read.open(null, lease, src, plan, 1, .{}));
    var mixed = src;
    mixed.versions = &.{ "", src.versions[1] };
    try t.expectError(error.SourceChanged, read.open(null, lease, mixed, plan, 1, .{}));
    mixed.versions = src.versions[0..1];
    try t.expectError(error.InvalidSourceVersions, read.open(null, lease, mixed, plan, 1, .{}));
}

test "spine read: check the described Parquet file before parsing on the first open" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, file);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
    var src = try read.describe(null, a, try std.fs.path.join(a, &.{ tmp.path, "x.parquet" }));
    src.paths = &.{};
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = "replaced" });
    try t.expectError(error.SourceChanged, read.open(null, lease, src, .{ .source = 0, .columns = &.{0} }, 1, .{}));
}
