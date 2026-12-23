const std = @import("std");
const C = @import("../contract.zig");
const read = @import("../read.zig");
const schema = @import("../../core/schema.zig");
const t = std.testing;
const lease = C.Lease{ .allocator = t.allocator, .bytes = 16 << 20 };
const file = "ci/fixtures/parquet/column_order.parquet";
fn between(id: C.ColumnId, lower: i64, upper: ?i64) C.Cut {
    const range: C.Range = .{ .int = .{ .lower = lower, .upper = upper } };
    return .{ .column = .{ .id = id, .set = .{ .range = range }, .keep_null = false } };
}
test "spine read: local projection, resume, pause, independent workers and repeated files" {
    const r = try read.open(null, lease, .{ .name = file, .schema = &.{}, .paths = &.{ file, file } }, .{ .source = .of(0), .columns = &.{ .of(1), .of(0) } }, 2, &.{});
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
    try t.expectEqualStrings("B", y.columns[1].data.bytes[0]);
    r.pause(true);
    try t.expect(try r.segment(1, 4, 0));
    try t.expect(try r.nextTile(1, .{}) == null);
    try t.expectEqualStrings("a", x.columns[1].data.bytes[0]);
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
        const r = try read.open(null, lease, src, .{ .source = .of(0), .columns = &.{.of(1)}, .mode = if (codes) .codes else .raw }, 1, &.{});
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
    try t.expectError(error.BadMagic, read.open(null, lease, .{ .name = "build.zig", .schema = &.{}, .paths = &.{ file, "build.zig" } }, .{ .source = .of(0), .columns = &.{.of(0)} }, 1, &.{}));
}

test "spine read: text candidate holes preserve the physical cursor" {
    const wait: C.Cut = .{ .keys_of = .{ .producer = .of(0), .column = .of(0) } };
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(1), .of(0) }, .cuts = &.{wait} };
    const key = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .bytes = &.{"a"} } }, .keep_null = false } }};
    const r = try read.open(null, lease, .{ .name = file, .schema = &.{} }, plan, 1, &key);
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 0));
    const tile = (try r.nextTile(0, .{})).?.tile;
    try t.expectEqual(3, tile.first + tile.len);
    try t.expectEqual(2, tile.keep[0]);
}

test "spine read: code requests allow plain fallback" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    const r = try read.open(null, lease, src, .{ .source = .of(0), .columns = &.{.of(0)}, .mode = .codes }, 1, &.{});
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
    try t.expectEqual(C.Lane.int, src.schema[0].lane());
    try t.expect(src.schema[1].nullable);
    const single = try read.describe(null, a, file);
    try t.expectEqualStrings("s", single.schema[0].name);
    try t.expectEqual(C.Lane.bytes, single.schema[0].lane());
    try t.expectError(error.SchemaMismatch, read.describe(null, a, "ci/fixtures/parquet/c*.parquet"));
    try t.expectError(error.NoFiles, read.describe(null, a, "ci/fixtures/parquet/missing*.parquet"));
}

test "spine read: raw bounds prove the full group, decode a boundary, skip a miss" {
    const frame = @import("../../core/parquet/frame.zig");
    const fast = @import("../../core/writer/fastpath.zig");
    const src = C.Source{ .name = file, .schema = &.{} };
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{.of(1)}, .mode = .raw };
    const r = try read.open(null, lease, src, plan, 1, &.{between(.of(1), 1, 3)});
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

    const boundary = try read.open(null, lease, src, plan, 1, &.{between(.of(1), 2, null)});
    defer boundary.deinit();
    defer boundary.close();
    try t.expect(try boundary.segment(0, 0, 0));
    const x = (try boundary.nextTile(0, .{})).?.tile;
    try t.expectEqual(1, x.columns.len);
    try t.expectEqualSlices(i64, &.{ 1, 2, 3 }, x.columns[0].data.int);
}

test "spine read: a NULL prevents raw copy even inside the widest integer bounds" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{.of(0)}, .mode = .raw };
    const r = try read.open(null, lease, src, plan, 1, &.{between(.of(0), std.math.minInt(i64), null)});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 0));
    const x = (try r.nextTile(0, .{})).?.tile;
    try t.expectEqual(0, x.columns[0].valid[0] & 1);
}

test "spine read: local count uses only footer or CSV record boundaries" {
    const fields: C.Schema = &.{ .{ .name = "s", .meaning = .text }, .{ .name = "i", .meaning = .{ .int = .{} } } };
    const csv_fields: [8]C.Field = @splat(fields[1]);
    for ([_]C.Source{
        .{ .name = file, .schema = fields },
        .{ .name = "tools/check/goldens/limit_filter/nulls.csv", .schema = &csv_fields },
    }, [_]usize{ 2, 9 }) |src, expected| {
        const r = try read.open(null, lease, src, .{ .source = .of(0), .columns = &.{} }, 1, &.{});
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
    try t.expect(src.facts == null); // CSV has no footer to establish any
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{.of(0)} };
    {
        const r = try read.open(null, lease, src, plan, 1, &.{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 1, 0));
        try t.expectEqual(2, (try r.nextTile(0, .{})).?.tile.columns[0].data.int[0]);
    }
    try tmp.dir.writeFile(t.io, .{ .sub_path = "new", .data = "k\n3\n" });
    try fs.rename(try std.fs.path.join(a, &.{ tmp.path, "new" }), src.paths[1]);
    try t.expectError(error.SourceChanged, read.open(null, lease, src, plan, 1, &.{}));
    var mixed = src;
    mixed.versions = &.{ "", src.versions[1] };
    try t.expectError(error.SourceChanged, read.open(null, lease, mixed, plan, 1, &.{}));
    mixed.versions = src.versions[0..1];
    try t.expectError(error.InvalidSourceVersions, read.open(null, lease, mixed, plan, 1, &.{}));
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
    try t.expectError(error.SourceChanged, read.open(null, lease, src, .{ .source = .of(0), .columns = &.{.of(0)} }, 1, &.{}));
}

test "spine read: facts cover all files, and what one row group leaves open stays unknown" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const facts = (try read.describe(null, a, file)).facts.?;
    try t.expectEqual(6, facts.rows.?);
    try t.expectEqual(facts.bytes.?, facts.columns[0].bytes.? + facts.columns[1].bytes.?);
    const ints = facts.columns[1];
    try t.expectEqual(1, ints.bounds.?.int.lower.?);
    try t.expectEqual(0, ints.null_count.?);
    try t.expectEqual(false, ints.has_nan.?);
    try t.expectEqual(103, ints.bounds.?.int.upper.?);
    try t.expectEqual(6, ints.distinct_upper.?); // the rows, fewer than the bounds have room for

    const Stats = schema.Statistics;
    const one: f64 = 1;
    const two: f64 = 2;
    const three: f64 = 3;
    const low: Stats = .{
        .min_value = std.mem.asBytes(&one),
        .max_value = std.mem.asBytes(&two),
        .null_count = 4,
        .nan_count = 0,
    };
    const high: Stats = .{
        .min_value = std.mem.asBytes(&two),
        .max_value = std.mem.asBytes(&three),
        .null_count = 0,
        .nan_count = 2,
    };
    const nulls: Stats = .{ .null_count = 10 };
    const doubles: C.Schema = &.{.{ .name = "c", .meaning = .{ .float = .f64 }, .nullable = true }};
    const from = @import("facts.zig").from;

    const all = try from(a, &.{ try footer(a, &.{ low, nulls }), try footer(a, &.{high}) }, doubles, &.{null});
    try t.expectEqual(30, all.rows.?);
    const c = all.columns[0];
    try t.expectEqual(14, c.null_count.?);
    try t.expectEqual(16, c.distinct_upper.?);
    try t.expectEqual(1, c.bounds.?.double.lower.?);
    try t.expectEqual(3, c.bounds.?.double.upper.?);
    try t.expectEqual(true, c.has_nan.?);

    const open = (try from(a, &.{try footer(a, &.{ low, .{} })}, doubles, &.{null})).columns[0];
    try t.expectEqual(null, open.null_count);
    try t.expectEqual(null, open.bounds);
    try t.expectEqual(null, open.has_nan);
    try t.expectEqual(20, open.distinct_upper.?);
    try t.expectEqual(200, open.bytes.?);
}

/// One DOUBLE column, ten rows and a hundred bytes in each row group.
fn footer(a: std.mem.Allocator, groups: []const schema.Statistics) !schema.FileMetaData {
    const leaf: schema.SchemaElement = .{
        .type = .DOUBLE,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "c",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var root = leaf;
    root.type = null;
    root.repetition_type = null;
    root.num_children = 1;
    var m: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };
    try m.schema.appendSlice(a, &.{ root, leaf });
    for (groups) |st| {
        var path: std.ArrayList([]const u8) = .empty;
        try path.append(a, "c");
        var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 10 };
        try rg.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
            .type = .DOUBLE,
            .encodings = .empty,
            .path_in_schema = path,
            .codec = .UNCOMPRESSED,
            .num_values = 10,
            .total_uncompressed_size = 100,
            .total_compressed_size = 100,
            .data_page_offset = 4,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = st,
        } });
        try m.row_groups.append(a, rg);
    }
    return m;
}

test "spine read: columns behind one of an unknown type are read from their own place" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const src = try read.describe(null, arena.allocator(), "ci/fixtures/parquet/nested_key_shape.parquet");
    // 0 and 1 are the keys and values of a map, 2 is a timestamp.
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(5), .of(4) } };
    const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 1 << 30 }, src, plan, 1, &.{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0, 0));
    const x = (try r.nextTile(0, .{})).?.tile;
    try t.expectEqual(60, x.len);
    try t.expectEqualSlices(f64, &.{ 0.5, 1.5, 2.5, 0.5 }, x.columns[0].data.double[0..4]);
    try t.expectEqualStrings("name1", x.columns[1].data.bytes[2]);
}
