const std = @import("std");
const C = @import("../contract.zig");
const read = @import("../read.zig");
const rows = @import("../work/rows.zig");
const tools = @import("footer_tools.zig");
const none = @import("tiles_tests.zig").none;
const schema = @import("../../core/schema.zig");
const t = std.testing;
const lease = C.Lease{ .allocator = t.allocator, .bytes = 16 << 20 };
const file = "ci/fixtures/parquet/column_order.parquet";
fn between(id: C.ColumnId, lower: i64, upper: ?i64) C.Cut {
    const range: C.Range = .{ .int = .{ .lower = lower, .upper = upper } };
    return .{ .column = .{ .id = id, .set = .{ .range = range }, .keep_null = false } };
}
test "engine read: local projection, independent workers and repeated files" {
    const r = try read.open(null, lease, .{ .name = file, .schema = &.{}, .paths = &.{ file, file } }, .{ .source = .of(0), .columns = &.{ .of(1), .of(0) } }, 2, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    const x = (try r.nextTile(0, .{})).?.offer.tile;
    try t.expectEqual(0, x.first);
    try t.expectEqual(3, x.len);
    try t.expectEqualSlices(i64, &.{ 1, 2, 3 }, x.columns[0].data.int);
    try t.expect(try r.nextTile(1, .{ .stop = true }) == null);
    try t.expect(try r.segment(1, 2));
    const y = (try r.nextTile(1, .{})).?.offer.tile;
    try t.expectEqualStrings("B", rows.value(y.columns[1], 0).?.bytes);
    try t.expect(!try r.segment(1, 4));
    try t.expect(try r.nextTile(1, .{}) == null);
    try t.expectEqualStrings("a", rows.value(x.columns[1], 1).?.bytes);
    try t.expect(try r.nextTile(0, .{}) == null);
    try t.expect(!try r.segment(0, 4));
    try t.expect(try r.nextTile(0, .{ .stop = true }) == null);
    r.close();
    try t.expect(try r.nextTile(0, .{ .stop = true }) == null);
    r.close();
}
test "engine read: dictionary, definition levels, raw bytes and bad footer" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    for ([_]bool{ true, false }) |codes| {
        const r = try read.open(null, lease, src, .{ .source = .of(0), .columns = &.{.of(1)}, .mode = if (codes) .codes else .raw }, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0));
        const offer = (try r.nextTile(0, .{})).?.offer;
        if (codes) {
            const x = offer.tile.columns[0];
            try t.expect(x.valid[0] & 3 == 2);
            try t.expect(x.data == .dictionary);
            const d = x.data.dictionary;
            try t.expectEqual(-1, d.values.int[d.codes[1]]);
        } else {
            try t.expectEqual(2048, offer.frame.rows);
            try t.expect(offer.frame.metadata != null);
        }
    }
    try t.expectError(error.BadMagic, read.open(null, lease, .{ .name = "build.zig", .schema = &.{}, .paths = &.{ file, "build.zig" } }, .{ .source = .of(0), .columns = &.{.of(0)} }, 1, &.{}, none, .{}));
}

test "engine read: text candidate holes preserve the physical cursor" {
    const wait: C.Cut = .{ .keys_of = .{ .producer = .of(0), .at = .{ .column = .of(0) } } };
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(1), .of(0) }, .cuts = &.{wait} };
    const key = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .bytes = &.{"a"} } }, .keep_null = false } }};
    const r = try read.open(null, lease, .{ .name = file, .schema = &.{} }, plan, 1, &key, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    const tile = (try r.nextTile(0, .{})).?.offer.tile;
    try t.expectEqual(3, tile.first + tile.len);
    try t.expectEqual(2, tile.keep[0]);
}

test "engine read: code requests allow plain fallback" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    const r = try read.open(null, lease, src, .{ .source = .of(0), .columns = &.{.of(0)}, .mode = .codes }, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    const col = (try r.nextTile(0, .{})).?.offer.tile.columns[0];
    try t.expect(col.data == .int);
    try t.expectEqual(-32767, col.data.int[1]);
}

test "engine read: describe sorted files and reject incompatible schemas" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const src = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/count_certificate_*.parquet");
    try t.expectEqual(2, src.paths.len);
    try t.expect(std.mem.lessThan(u8, src.paths[0], src.paths[1]));
    try t.expectEqual(C.Lane.int, src.schema[0].lane());
    try t.expect(src.schema[1].nullable);
    const single = try read.describe(null, a, t.allocator, null, file);
    try t.expectEqualStrings("s", single.schema[0].name);
    try t.expectEqual(C.Lane.bytes, single.schema[0].lane());
    try t.expectError(error.SchemaMismatch, read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/c*.parquet"));
    try t.expectError(error.NoFiles, read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/missing*.parquet"));
}

test "engine read: raw bounds prove the full group, decode a boundary, skip a miss" {
    const frame = @import("../../core/parquet/frame.zig");
    const fast = @import("../../core/writer/fastpath.zig");
    const src = C.Source{ .name = file, .schema = &.{} };
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(0), .of(1) }, .mode = .raw };
    const r = try read.open(null, lease, src, plan, 1, &.{between(.of(1), 1, 3)}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    const f = (try r.nextTile(0, .{})).?.offer.frame;
    try t.expectEqualStrings(frame.format, f.format);
    const desc: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata.?));
    try t.expectEqual(0, desc.meta.row_groups.items.len);
    try t.expectEqual(2, desc.rg.columns.items.len);
    for (desc.rg.columns.items) |col| {
        const span = fast.chunkRange(&col.meta_data.?, desc.byte_origin + f.bytes.len).?;
        try t.expect(span.start >= desc.byte_origin);
    }
    try t.expect(try r.nextTile(0, .{}) == null);
    try t.expect(try r.segment(0, 1));
    try t.expect(try r.nextTile(0, .{}) == null);

    const boundary = try read.open(null, lease, src, plan, 1, &.{between(.of(1), 2, null)}, none, .{});
    defer boundary.deinit();
    defer boundary.close();
    try t.expect(try boundary.segment(0, 0));
    const x = (try boundary.nextTile(0, .{})).?.offer.tile;
    try t.expectEqual(2, x.columns.len);
    try t.expectEqualSlices(i64, &.{ 1, 2, 3 }, x.columns[1].data.int);
}

test "engine read: a raw copy has the chunks of its columns, with their indexes and filters" {
    const frame = @import("../../core/parquet/frame.zig");
    const fast = @import("../../core/writer/fastpath.zig");
    const metadata = @import("../../core/parquet/metadata.zig");
    const bloom = @import("../../core/parquet/bloom.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var indexes: usize = 0;
    var filters: usize = 0;
    for ([_][]const u8{ "bloom_keys", "filtered_records_indexed", "format_repeated" }) |name| {
        const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{name});
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(4 << 20));
        const meta = try metadata.open(a, bytes);
        // All of them, one of them, and two the other way around.
        for ([_][]const C.ReadSlot{ &.{ .of(0), .of(1), .of(2), .of(3) }, &.{.of(1)}, &.{ .of(2), .of(0) } }, 0..) |slots, which| {
            const columns = if (which == 0) slots[0..meta.row_groups.items[0].columns.items.len] else slots;
            const plan: C.ReadPlan = .{ .source = .of(0), .columns = columns, .mode = .raw };
            const src: C.Source = .{ .name = path, .schema = &.{}, .paths = &.{ path, path } };
            const r = try read.open(null, lease, src, plan, 1, &.{}, none, .{});
            const groups = meta.row_groups.items.len;
            const n = groups + groups / 2;
            try t.expect(try r.segment(0, n));
            const lent = (try r.nextTile(0, .{})).?.offer.frame;
            const before: *const frame.RawRowGroup = @ptrCast(@alignCast(lent.metadata.?));
            if (@import("builtin").os.tag != .windows) try t.expect(before.fd != null);
            const f = try lent.retain(lent, a);
            r.close();
            r.deinit(); // what was retained needs no reader

            const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata.?));
            const rg = meta.row_groups.items[n - groups];
            try t.expectEqual(null, raw.fd);
            try t.expectEqual(1, raw.file_id);
            try t.expectEqual(bytes.len, raw.stamp.?.size);
            try t.expectEqual(which == 0, f.bytes.len > 0);
            try t.expectEqual(columns.len, raw.chunks.len);
            for (raw.chunks, columns) |chunk, slot| {
                try t.expectEqual(slot.column.id.index(), chunk.leaf);
                const own = rg.columns.items[chunk.leaf];
                const cm = own.meta_data.?;
                const at = fast.chunkRange(&cm, bytes.len).?;
                try t.expectEqual(at.start, chunk.origin);
                try t.expectEqualSlices(u8, bytes[at.start..][0..at.len], chunk.bytes);
                try t.expectEqual(own.column_index_offset != null, chunk.column_index != null);
                try t.expectEqual(own.offset_index_offset != null, chunk.offset_index != null);
                try t.expectEqual(cm.bloom_filter_offset != null, chunk.bloom != null);
                if (chunk.column_index) |its| {
                    indexes += 1;
                    try t.expectEqualSlices(u8, bytes[@intCast(own.column_index_offset.?)..][0..its.len], its);
                }
                if (chunk.bloom) |its| {
                    filters += 1;
                    try t.expectEqualSlices(u8, bytes[@intCast(cm.bloom_filter_offset.?)..][0..its.len], its);
                    try t.expect(bloom.bitset(its) != null);
                    const h = bloom.parseHeader(its).?;
                    try t.expectEqual(h.len + h.num_bytes, its.len);
                }
            }
        }
    }
    try t.expect(indexes > 0 and filters > 0);
}

/// Keeps every row but the first of a tile.
pub const AllButFirst = struct {
    fn evaluate(_: *const anyopaque, _: C.ProgramId, tile: C.Tile, own: C.Lease) anyerror!C.Column {
        const keep = try own.allocator.alloc(bool, tile.len);
        for (keep, 0..) |*k, lane| k.* = lane > 0;
        return .{ .data = .{ .boolean = keep } };
    }
    pub const evaluator: C.Evaluator = .{ .ctx = &{}, .evaluate = evaluate };
};

test "engine read: each worker counts the rows that it goes on by, and those that the filter keeps" {
    const paths: []const []const u8 = &.{ file, file }; // two row groups of three rows in each
    const src: C.Source = .{ .name = file, .schema = &.{}, .paths = paths };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const text = try read.describe(null, arena.allocator(), t.allocator, null, "tools/check/goldens/limit_filter/nulls.csv");
    const decoded: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(1)} };
    var filtered = decoded;
    filtered.filter = .{ .program = .of(0), .reads = &.{.of(1)}, .only = &.{}, .implied = false };
    var raw = decoded;
    raw.mode = .raw;
    const Case = struct { C.Source, C.ReadPlan, ?[2]C.Seen };
    for ([_]Case{
        // The step that filters counts what it keeps.
        .{ src, decoded, .{ .{ .scanned = 9 }, .{ .scanned = 3 } } },
        .{ src, filtered, .{ .{ .scanned = 9, .matched = 6 }, .{ .scanned = 3, .matched = 2 } } },
        .{ src, raw, .{ .{ .scanned = 9, .matched = 9 }, .{ .scanned = 3, .matched = 3 } } },
        .{ text, .{ .source = .of(0), .columns = &.{.of(0)} }, null },
    }) |case| for ([_]bool{ true, false }) |counted| {
        var seen: [2]C.Seen = @splat(.{});
        const lent: C.Lent = if (counted) .{ .seen = &seen } else .{};
        const r = try read.open(null, lease, case[0], case[1], 2, &.{}, AllButFirst.evaluator, lent);
        defer r.deinit();
        defer r.close();
        var all: usize = 0;
        var n: usize = 0;
        while (try r.segment(@intFromBool(n == 3), n)) : (n += 1) while (try r.nextTile(@intFromBool(n == 3), .{})) |next| {
            all += switch (next.offer) {
                .tile => |tile| tile.len,
                .frame => |frame| @intCast(frame.rows),
            };
        };
        try t.expect(all > 0);
        const want = case[2] orelse [2]C.Seen{ .{ .scanned = all }, .{} };
        try t.expectEqual(if (counted) want else @as([2]C.Seen, @splat(.{})), seen);
    };
}

test "engine read: a NULL prevents raw copy even inside the widest integer bounds" {
    const src = C.Source{ .name = "ci/fixtures/parquet/count_certificate_dict.parquet", .schema = &.{} };
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{.of(0)}, .mode = .raw };
    const r = try read.open(null, lease, src, plan, 1, &.{between(.of(0), std.math.minInt(i64), null)}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    const x = (try r.nextTile(0, .{})).?.offer.tile;
    try t.expectEqual(0, x.columns[0].valid[0] & 1);
}

test "engine read: local count uses only footer or CSV record boundaries" {
    const fields: C.Schema = &.{ .{ .name = "s", .meaning = .text }, .{ .name = "i", .meaning = .{ .int = .{} } } };
    const csv_fields: [8]C.Field = @splat(fields[1]);
    for ([_]C.Source{
        .{ .name = file, .schema = fields },
        .{ .name = "tools/check/goldens/limit_filter/nulls.csv", .schema = &csv_fields },
    }, [_]usize{ 3, 10 }) |src, expected| {
        const r = try read.open(null, lease, src, .{ .source = .of(0), .columns = &.{} }, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 0));
        const x = (try r.nextTile(0, .{})).?.offer.tile;
        try t.expectEqual(0, x.columns.len);
        try t.expectEqual(0, x.first);
        try t.expectEqual(expected, x.len);
    }
}

test "engine read: pin every path including a same-size replacement on the second pass" {
    const fs = @import("../../local_fs.zig");
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "a.csv", .data = "k\n1\n" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "b.csv", .data = "k\n2\n" });
    const src = try read.describe(null, a, t.allocator, null, try std.fs.path.join(a, &.{ tmp.path, "*.csv" }));
    try t.expect(src.canReplayPinned());
    try t.expectEqual(2, src.versions.len);
    try t.expect(src.facts == null); // CSV has no footer to establish any
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{.of(0)} };
    {
        const r = try read.open(null, lease, src, plan, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, 1));
        try t.expectEqual(2, (try r.nextTile(0, .{})).?.offer.tile.columns[0].data.int[0]);
    }
    try tmp.dir.writeFile(t.io, .{ .sub_path = "new", .data = "k\n3\n" });
    try fs.rename(try std.fs.path.join(a, &.{ tmp.path, "new" }), src.paths[1]);
    try t.expectError(error.SourceChanged, read.open(null, lease, src, plan, 1, &.{}, none, .{}));
    var mixed = src;
    mixed.versions = &.{ "", src.versions[1] };
    try t.expectError(error.SourceChanged, read.open(null, lease, mixed, plan, 1, &.{}, none, .{}));
    mixed.versions = src.versions[0..1];
    try t.expectError(error.InvalidSourceVersions, read.open(null, lease, mixed, plan, 1, &.{}, none, .{}));
}

test "engine read: check the described Parquet file before parsing on the first open" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, file);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
    var src = try read.describe(null, a, t.allocator, null, try std.fs.path.join(a, &.{ tmp.path, "x.parquet" }));
    src.paths = &.{};
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = "replaced" });
    try t.expectError(error.SourceChanged, read.open(null, lease, src, .{ .source = .of(0), .columns = &.{.of(0)} }, 1, &.{}, none, .{}));
}

test "engine read: facts cover all files, and what one row group leaves open stays unknown" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const facts = (try tools.learned(null, a, try read.describe(null, a, t.allocator, null, file))).facts.?;
    try t.expectEqual(6, facts.rows.?);
    try t.expect(facts.segments.? > 0);
    const ints = try facts.column(.of(1));
    try t.expectEqual(C.KeysPlan.Span{ .lo = 1, .hi = 103 }, ints.bounds.?);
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
    const from = struct {
        fn from(metas: []const schema.FileMetaData, n: u64) !C.ColumnFacts {
            var sum: @import("facts.zig").Sum = .{};
            for (metas) |*meta| for (meta.row_groups.items) |*rg|
                try sum.add(t.failing_allocator, meta, rg, 0, doubles[0]);
            return sum.finish(.double, n);
        }
    }.from;
    try t.expectEqual(16, (try from(&.{ try footer(a, &.{ low, nulls }), try footer(a, &.{high}) }, 30)).distinct_upper.?);
    try t.expectEqual(20, (try from(&.{try footer(a, &.{ low, .{} })}, 20)).distinct_upper.?);
}

test "engine read: what row groups without a wanted row would take is counted as it is stored" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "ci/fixtures/parquet/filtered_records_seams.parquet";
    const facts = (try tools.learned(null, a, try read.describe(null, a, t.allocator, null, path))).facts.?;
    const groups = (try tools.whole(a, path)).row_groups.items;
    for (groups[0].columns.items, 0..) |_, id| {
        var stored: u64 = 0;
        for (groups) |g| stored += @intCast(g.columns.items[id].meta_data.?.total_compressed_size);
        for ([_]usize{ 0, 3, groups.len, 1 << 40 }) |wanted| {
            const spared = try facts.spares(.{ .wanted = wanted, .by = null, .cuts = &.{} }, &.{.of(id)});
            try t.expectEqual(stored * (groups.len -| wanted) / groups.len, spared);
        }
    }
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
        .created_by = schema.ZPQ_CREATED_BY,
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
            .leaf = .of(0),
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

test "engine read: columns behind one of an unknown type are read from their own place" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const src = try read.describe(null, arena.allocator(), t.allocator, null, "ci/fixtures/parquet/nested_key_shape.parquet");
    // 0 and 1 are the keys and values of a map, 2 is a timestamp.
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(5), .of(4) } };
    const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 1 << 30 }, src, plan, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    const x = (try r.nextTile(0, .{})).?.offer.tile;
    try t.expectEqual(60, x.len);
    try t.expectEqualSlices(f64, &.{ 0.5, 1.5, 2.5, 0.5 }, x.columns[0].data.double[0..4]);
    try t.expectEqualStrings("name1", rows.value(x.columns[1], 2).?.bytes);
}

fn mixedKey(buf: []u8, row: usize) []const u8 {
    if (row < 20_000) return std.fmt.bufPrint(buf, "k{d}", .{row % 8}) catch unreachable;
    const i = row - 20_000;
    if (i < 16) return std.fmt.bufPrint(buf, "k{d}", .{i % 8}) catch unreachable;
    return std.fmt.bufPrint(buf, "plain-{d:0>4}-{s}", .{ i, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" }) catch unreachable;
}

test "engine read: a text column keeps codes, then plain texts in the same row group" {
    const src = C.Source{ .name = "ci/fixtures/parquet/mixed_text_join.parquet", .schema = &.{} };
    const r = try read.open(null, lease, src, .{ .source = .of(0), .columns = &.{.of(0)} }, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    var saw_dict = false;
    var saw_plain = false;
    var at: usize = 0;
    var buf: [80]u8 = undefined;
    while (try r.nextTile(0, .{})) |step| {
        const col = step.offer.tile.columns[0];
        if (col.data == .dictionary) saw_dict = true;
        if (col.data == .bytes) saw_plain = true;
        for (0..step.offer.tile.len) |i| {
            try t.expectEqualStrings(mixedKey(&buf, at + i), rows.value(col, i).?.bytes);
        }
        at += step.offer.tile.len;
    }
    try t.expect(saw_dict);
    try t.expect(saw_plain);
    try t.expectEqual(@as(usize, 28_192), at);
}

test "engine read: a chunk with PLAIN fallback pages marks its dictionary not whole" {
    const src = C.Source{ .name = "ci/fixtures/parquet/dictionary_fallback.parquet", .schema = &.{} };
    const small: C.Lease = .{ .allocator = t.allocator, .bytes = 16 << 20, .rows = 512 };
    const r = try read.open(null, small, src, .{ .source = .of(0), .columns = &.{.of(1)}, .mode = .codes }, 1, &.{}, none, .{});
    defer r.deinit();
    defer r.close();
    // Row group 0 has RLE_DICTIONARY followed by PLAIN fallback pages; row group 1 is all RLE_DICTIONARY.
    for ([_]bool{ false, true }, 0..) |expect_whole, seg| {
        try t.expect(try r.segment(0, seg));
        var saw_dict = false;
        while (try r.nextTile(0, .{})) |step| {
            const col = step.offer.tile.columns[0];
            if (col.data == .dictionary) {
                try t.expectEqual(expect_whole, col.data.dictionary.whole);
                saw_dict = true;
            }
        }
        try t.expect(saw_dict);
    }
}
