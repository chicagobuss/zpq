//! Parquet files that several workers write: byte for byte the ones that a single worker does, whatever comes when.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const frame = @import("../core/parquet/frame.zig");
const metadata = @import("../core/parquet/metadata.zig");
const bloom = @import("../core/parquet/bloom.zig");
const fastpath = @import("../core/writer/fastpath.zig");
const copied = @import("output/parquet_copied.zig");
const parquet = @import("output/parquet.zig");
const typed = @import("output/parquet_rows.zig");
const Codec = @import("../core/schema.zig").CompressionCodec;
const query = @import("query.zig");
const Settings = @import("choose.zig").Settings;

const io = std.Io.Threaded.global_single_threaded.io();

const fields: []const c.Field = &.{
    .{ .name = "id", .meaning = .int64 },
    .{ .name = "k", .meaning = .int32, .nullable = true },
    .{ .name = "s", .meaning = .text, .nullable = true },
    .{ .name = "d", .meaning = .float64 },
};

/// `len` rows from row `from` on, some of them left out, in the memory of `a`.
fn tileOf(a: std.mem.Allocator, from: usize, len: usize, some: bool) !c.Tile {
    const words = (len + 63) / 64;
    const ids = try a.alloc(i64, len);
    const ks = try a.alloc(i64, len);
    const texts = try a.alloc(c.Text, len);
    const doubles = try a.alloc(f64, len);
    const valid = try a.alloc(u64, words);
    const keep = try a.alloc(u64, words);
    @memset(valid, 0);
    @memset(keep, 0);
    for (0..len) |i| {
        const row = from + i;
        ids[i] = @intCast(row);
        ks[i] = @intCast(row * 7919 % 50);
        texts[i] = try std.fmt.allocPrint(a, "{d}", .{row * 104729 % 1000});
        doubles[i] = @as(f64, @floatFromInt(row)) / 8;
        if (row % 11 != 3) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        if (!some or row % 3 != 1) keep[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    }
    return .{ .len = len, .keep = if (some) keep else &.{}, .columns = try a.dupe(c.Column, &.{
        .{ .data = .{ .int = ids } },
        .{ .valid = valid, .data = .{ .int = ks } },
        .{ .valid = valid, .data = .{ .bytes = texts } },
        .{ .data = .{ .double = doubles } },
    }) };
}

/// A file with row groups of these sizes.
fn fileOf(a: std.mem.Allocator, sizes: []const usize) ![]const u8 {
    const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
    defer sink.deinit();
    const to = sink.sink();
    var from: usize = 0;
    for (sizes) |size| {
        sink.options.cuts.rows = size;
        if (sink.rows) |*rows| rows.cuts.rows = size;
        var tile = try tileOf(a, from, size, false);
        tile.len = size;
        try to.write(to.ctx, .{ .tile = tile });
        from += size;
    }
    try to.commit(to.ctx);
    return a.dupe(u8, sink.committed);
}

const Counted = struct {
    var kept: std.atomic.Value(usize) = .init(0);
    /// Row groups that came to the sink with their pages recompressed.
    var recoded: usize = 0;

    fn write(ctx: *anyopaque, offer: c.Offer) anyerror!void {
        const sink: *parquet.ParquetSink = @ptrCast(@alignCast(ctx));
        if (offer == .frame and copied.Recoded.of(offer.frame) != null) recoded += 1;
        return sink.sink().write(ctx, offer);
    }

    fn keep(ctx: *const anyopaque, lease: c.Lease, workers: usize) anyerror!?c.OutputKeeper {
        const sink: *parquet.ParquetSink = @ptrCast(@alignCast(@constCast(ctx)));
        const own = try sink.sink().keep.?(ctx, lease, workers);
        if (own != null) _ = kept.fetchAdd(1, .monotonic);
        return own;
    }
};

fn written(a: std.mem.Allocator, sql: []const u8, cuts: parquet.Cuts, workers: usize, memory: ?usize) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .memory = memory, .all_workers = true }, null, null);
    defer q.deinit();
    const sink = try parquet.ParquetSink.init(t.allocator, q.schema(), q.parquetLayout());
    defer sink.deinit();
    sink.options.cuts = cuts;
    var to = sink.sink();
    to.keep = Counted.keep;
    _ = try q.run(t.allocator, to);
    return a.dupe(u8, sink.committed);
}

test "written files: several workers write what one does" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    // Long and short row groups, so that some segments give a few rows and others make a group of their own.
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = try fileOf(a, &.{ 900, 5000, 1, 3, 2500, 700, 6000, 12, 1024, 4100 }) });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.parquet", .data = try fileOf(a, &.{ 1500, 1500 }) });
    for ([_][]const u8{
        "SELECT id + 1 AS id, k, s, d FROM {a}",
        "SELECT id, s, d * 2 AS d FROM {a} WHERE id % 10 = 3",
        "SELECT id, k FROM {a} WHERE id < 905",
        "SELECT id, k FROM {a} WHERE k > 1000",
        // Some row groups pass as a whole, and of others only a part.
        "SELECT * FROM {a} WHERE id > 5500",
        "SELECT * FROM {a} WHERE id < 14000 AND id > 100",
        "SELECT id * 2 AS id, s FROM {b} UNION ALL SELECT id, s FROM {a} WHERE id < 20 UNION ALL SELECT id, s FROM {b} WHERE id < 0",
        // One segment that makes many row groups.
        "SELECT x.id AS i, y.id AS j, y.s FROM {b} x JOIN {b} y ON x.k = y.k WHERE x.id < 200",
        "SELECT k, count(*) AS n, min(s) AS s FROM {a} GROUP BY k",
    }) |form| {
        const sql = try replaced(a, form, dir);
        for ([_]parquet.Cuts{ .{}, .{ .rows = 1000 }, .{ .rows = 2048, .bytes = 20_000 }, .{ .rows = 77 } }) |cuts| {
            errdefer std.debug.print("{s}\n{any}\n", .{ sql, cuts });
            const alone = try written(a, sql, cuts, 1, null);
            for ([_]usize{ 2, 3, 8 }) |workers| for (0..2) |_|
                try t.expectEqualSlices(u8, alone, try written(a, sql, cuts, workers, null));
            // With little memory some attempts end half way.
            for ([_]usize{ 4 << 20, 8 << 20, 16 << 20 }) |memory| {
                const less = written(a, sql, cuts, 3, memory) catch |err| {
                    try t.expectEqual(error.ExceededMemoryBudget, err);
                    continue;
                };
                try t.expectEqualSlices(u8, alone, less);
            }
        }
    }
    try t.expect(Counted.kept.load(.monotonic) > 100);
}

/// The file that a query over other files makes, and how many of their row groups it has as they were.
const Copied = struct {
    bytes: []const u8,
    groups: usize,

    fn of(a: std.mem.Allocator, source: query.Query.Source, workers: usize, scan_all: bool) !Copied {
        return with(a, source, .{ .workers = workers, .scan_all = scan_all }, .{});
    }

    fn with(a: std.mem.Allocator, source: query.Query.Source, settings: Settings, options: typed.Options) !Copied {
        var own = settings;
        own.all_workers = true;
        own.copies = true;
        var q: query.Query = undefined;
        try q.initSource(t.allocator, source, null, own, null, null);
        defer q.deinit();
        const sink = try parquet.ParquetSink.init(t.allocator, q.schema(), q.parquetLayout());
        defer sink.deinit();
        sink.options = options;
        var to = sink.sink();
        to.write = Counted.write;
        _ = try q.run(t.allocator, to);
        return .{ .bytes = try a.dupe(u8, sink.committed), .groups = sink.raw_rgs_copied };
    }
};

/// The rows of a query, looked at one by one.
fn rowsOf(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 1, .scan_all = true }, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

test "written files: a copy has the rows that the filter leaves and no others" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    // Row groups of the ids 0 and 1, 2 to 4, 5 and 6. The columns `k` and `s` have a NULL in row 3.
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = try fileOf(a, &.{ 2, 3, 2 }) });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.parquet", .data = try fileOf(a, &.{ 2, 1 }) });
    // How many row groups are copied, and how many if nothing may be left out unread.
    for ([_]struct { []const u8, usize, usize }{
        // The footer proves for two groups that all their rows pass, and the third isn't read or has its rows looked at.
        .{ "SELECT * FROM {a} WHERE id >= 2", 2, 0 },
        .{ "SELECT * FROM {a} WHERE id > 0", 2, 0 },
        .{ "SELECT id AS i, k, s, d AS e FROM {a} WHERE id >= 2 AND k IS NOT NULL", 1, 0 },
        .{ "SELECT * FROM {a} WHERE id > 1 AND id < 5", 1, 0 },
        .{ "SELECT * FROM {a} WHERE k IS NOT NULL", 2, 0 },
        .{ "SELECT * FROM {a} WHERE id < 0", 0, 0 },
        .{ "SELECT * FROM {a} WHERE id >= 0", 3, 0 },
        // The bounds of a floating point column don't say whether it has a NaN, so they prove nothing.
        .{ "SELECT id AS i, k, s, d AS e FROM {a} WHERE id >= 2 AND d < 0.6", 0, 0 },
        .{ "SELECT * FROM {a} WHERE id > 0 AND d > 0.5", 0, 0 },
        .{ "SELECT id, d FROM {a} WHERE id > 0", 0, 0 },
        .{ "SELECT id FROM {a} WHERE id > 100", 0, 0 },
        .{ "SELECT * FROM {a}", 3, 3 },
        // Conditions on what isn't in the file. All of them can be exact, and no footer has a word on them.
        .{ "SELECT id, k, s, d FROM (SELECT *, 0 AS x FROM {a}) q WHERE x = 1", 0, 0 },
        .{ "SELECT id, k, s, d FROM (SELECT *, 0 AS x FROM {a}) q WHERE x = 0", 0, 0 },
        .{ "SELECT id, k, s, d FROM (SELECT *, NULL AS x FROM {a}) q WHERE x > 0", 0, 0 },
        .{ "SELECT id, k, s, d FROM (SELECT *, id + 1 AS x FROM {a}) q WHERE x = 1", 0, 0 },
        .{ "SELECT id, k, s, d FROM (SELECT *, id + 1 AS x FROM {a}) q WHERE x = 1 AND id >= 0", 0, 0 },
        .{ "SELECT id FROM (SELECT id, 0 AS x FROM {a}) q WHERE x = 1", 0, 0 },
        // Two filters, of which the reader knows one.
        .{ "SELECT * FROM (SELECT * FROM {a} WHERE id >= 0) q WHERE d > 0.3", 0, 0 },
        .{ "SELECT id, k, s, d FROM (SELECT *, 0 AS x FROM {a} WHERE id >= 0) q WHERE x = 1", 0, 0 },
        // Conditions that no cut says exactly.
        .{ "SELECT * FROM {a} WHERE id <> 1", 0, 0 },
        .{ "SELECT * FROM {a} WHERE id >= 0 AND id % 2 = 0", 0, 0 },
        .{ "SELECT * FROM {a} WHERE id > (SELECT max(id) FROM {b})", 0, 0 },
        .{ "SELECT * FROM {a} WHERE 0 = 1", 0, 0 },
        // Some of the columns are encoded again.
        .{ "SELECT id, s AS t FROM {a}", 0, 0 },
        .{ "SELECT k, d FROM (SELECT * FROM {a}) q", 0, 0 },
        .{ "SELECT k, d FROM {a} WHERE id >= 0", 0, 0 },
        .{ "SELECT k, d FROM {a} WHERE k IS NOT NULL", 0, 0 },
    }) |case| {
        const sql = try replaced(a, case[0], dir);
        const want = try rowsOf(a, sql);
        for ([_]bool{ false, true }, [_]usize{ case[1], case[2] }) |all, groups| {
            errdefer std.debug.print("{s}{s}\n", .{ sql, if (all) ", all read" else "" });
            const alone = try Copied.of(a, .{ .sql = sql }, 1, all);
            try tmp.dir.writeFile(io, .{ .sub_path = "out.parquet", .data = alone.bytes });
            try t.expectEqualStrings(want, try rowsOf(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/out.parquet'", .{dir})));
            try t.expectEqual(groups, alone.groups);
            try t.expectEqualSlices(u8, alone.bytes, (try Copied.of(a, .{ .sql = sql }, 8, all)).bytes);
        }
    }
    // Unless they were asked for as the file's own, and all their rows are wanted.
    const file = try replaced(a, "{a}", dir);
    for ([_]struct { []const u8, ?[]const u8, []const u8, usize }{
        .{ "s,id", null, "SELECT id, s FROM {a}", 3 },
        .{ "k,d", null, "SELECT k, d FROM {a}", 3 },
        .{ "k,d", "id >= 0", "SELECT k, d FROM {a} WHERE id >= 0", 0 },
        .{ "k,d", "id > 0", "SELECT k, d FROM {a} WHERE id > 0", 0 },
        .{ "id,k,s,d", "id > 0", "SELECT * FROM {a} WHERE id > 0", 2 },
        .{ "k,d", "k IS NOT NULL", "SELECT k, d FROM {a} WHERE k IS NOT NULL", 0 },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[2]});
        const want = try rowsOf(a, try replaced(a, case[2], dir));
        const source: query.Query.Source = .{ .flags = .{ .inputs = &.{file[1 .. file.len - 1]}, .columns = case[0], .filter = case[1] } };
        for ([_]bool{ false, true }) |all| {
            const alone = try Copied.of(a, source, 1, all);
            try tmp.dir.writeFile(io, .{ .sub_path = "out.parquet", .data = alone.bytes });
            try t.expectEqualStrings(want, try rowsOf(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/out.parquet'", .{dir})));
            try t.expectEqual(if (all and case[1] != null) 0 else case[3], alone.groups);
            try t.expectEqualSlices(u8, alone.bytes, (try Copied.of(a, source, 8, all)).bytes);
        }
    }
}

test "written files: a copy of files that spell a column in other letters has all their rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    const source = try std.fmt.allocPrint(a, "{s}/source.parquet", .{dir});
    try tmp.dir.writeFile(io, .{ .sub_path = "source.parquet", .data = try fileOf(a, &.{600}) });
    try tmp.dir.createDirPath(io, "pair");
    // `k` has NULLs and a dictionary, and each file has values that the other lacks.
    const forms = [_][]const u8{ "k, id AS n", "k AS K, id AS N" };
    for ([_][2]usize{ .{ 0, 1 }, .{ 1, 0 } }) |order| {
        for (order, [_][]const u8{ "pair/1.parquet", "pair/2.parquet" }, [_][]const u8{ "k < 30", "k > 20" }) |form, name, part| {
            const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}' WHERE {s} OR k IS NULL", .{ forms[form], source, part });
            try tmp.dir.writeFile(io, .{ .sub_path = name, .data = try written(a, sql, .{}, 1, null) });
        }
        const both = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/pair/*.parquet'", .{dir});
        const made: Copied = try .of(a, .{ .sql = both }, 1, false);
        try t.expectEqual(@as(usize, 2), made.groups);
        const groups = (try metadata.open(a, made.bytes)).row_groups.items;
        try t.expectEqual(@as(usize, 1), groups.len);
        try tmp.dir.writeFile(io, .{ .sub_path = "both.parquet", .data = made.bytes });
        const again = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/both.parquet'", .{dir});
        try t.expectEqualStrings(try rowsOf(a, both), try rowsOf(a, again));
    }
}

test "written files: a copy with another codec is the same from any number of workers" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    // One large row group with several pages in each column, some of all sizes, and none.
    const large = try fileOf(a, &.{50_000});
    const some = try fileOf(a, &.{ 900, 25_000, 1, 700, 21_000 });
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = large });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.parquet", .data = some });
    try tmp.dir.writeFile(io, .{ .sub_path = "none.parquet", .data = try fileOf(a, &.{}) });
    const before = Counted.recoded;
    for ([_]struct { []const u8, usize }{
        .{ "SELECT * FROM {a}", 1 },
        .{ "SELECT * FROM {b}", 5 },
        .{ "SELECT * FROM {none}", 0 },
        // Those that pass as a whole are copied, and lie between encoded ones.
        .{ "SELECT * FROM {b} WHERE id > 5", 4 },
        .{ "SELECT * FROM {b} WHERE id >= 900 AND id < 26000", 2 },
    }) |case| {
        const sql = try replaced(a, case[0], dir);
        for ([_]Codec{ .ZSTD, .GZIP, .UNCOMPRESSED }) |codec| {
            errdefer std.debug.print("{s} as {t}\n", .{ sql, codec });
            const alone = try Copied.with(a, .{ .sql = sql }, .{ .workers = 1 }, .{ .codec = codec });
            try t.expectEqual(case[1], alone.groups);
            try oneCodec(a, alone.bytes, codec);
            try tmp.dir.writeFile(io, .{ .sub_path = "out.parquet", .data = alone.bytes });
            try t.expectEqualStrings(try rowsOf(a, sql), try rowsOf(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/out.parquet'", .{dir})));
            for ([_]usize{ 1, 30_000, 1 << 20 }) |at_once| for ([_]usize{ 2, 3, 8 }) |workers| {
                const options: typed.Options = .{ .codec = codec, .recoded_at_once = at_once };
                const got = try Copied.with(a, .{ .sql = sql }, .{ .workers = workers }, options);
                try t.expectEqualSlices(u8, alone.bytes, got.bytes);
                try t.expectEqual(alone.groups, got.groups);
                // With little memory some attempts end half way.
                for ([_]usize{ 1 << 20, 2 << 20, 4 << 20, 8 << 20 }) |memory| {
                    const less = Copied.with(a, .{ .sql = sql }, .{ .workers = workers, .memory = memory }, options) catch |err| {
                        try t.expectEqual(error.ExceededMemoryBudget, err);
                        continue;
                    };
                    try t.expectEqualSlices(u8, alone.bytes, less.bytes);
                }
            };
        }
    }
    try t.expect(Counted.recoded - before >= 3 * 9 * 12);
}

test "written files: a Bloom filter that a recompressed copy is asked for knows every value" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    const sizes = [_]usize{ 25_000, 9_000, 21_000 };
    const source = try fileOf(a, &sizes);
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = source });
    const sql = try replaced(a, "SELECT * FROM {a}", dir);
    // The ids are all different, so the source has no filter for them.
    for ((try metadata.open(a, source)).row_groups.items) |rg| try t.expectEqual(null, rg.columns.items[0].meta_data.?.bloom_filter_offset);
    const asked: []const ?f64 = &.{ 0.01, null, 0.01, 0.01 };
    for ([_]Codec{ .ZSTD, .UNCOMPRESSED }) |codec| {
        const alone = try Copied.with(a, .{ .sql = sql }, .{ .workers = 1 }, .{ .codec = codec, .bloom_fpp = asked });
        const meta = try metadata.open(a, alone.bytes);
        try t.expectEqual(sizes.len, meta.row_groups.items.len);
        var id: i64 = 0;
        for (meta.row_groups.items, sizes) |rg, size| {
            const chunk = rg.columns.items[0].meta_data.?;
            const from: usize = @intCast(chunk.bloom_filter_offset.?);
            const bits = bloom.bitset(alone.bytes[from..][0..@intCast(chunk.bloom_filter_length.?)]).?;
            for (0..size) |_| {
                try t.expect(bloom.mightContainScalar(bits, bloom.hashBytes(std.mem.asBytes(&std.mem.nativeToLittle(i64, id)))));
                id += 1;
            }
            try t.expect(rg.columns.items[3].meta_data.?.bloom_filter_offset != null);
        }
        const before = Counted.recoded;
        for ([_]usize{ 1, 1 << 20 }) |at_once| for ([_]usize{ 2, 8 }) |workers| {
            const options: typed.Options = .{ .codec = codec, .recoded_at_once = at_once, .bloom_fpp = asked };
            const got = try Copied.with(a, .{ .sql = sql }, .{ .workers = workers }, options);
            try t.expectEqualSlices(u8, alone.bytes, got.bytes);
        };
        try t.expectEqual(4 * sizes.len, Counted.recoded - before);
    }
}

test "written files: what a filter leaves has one codec, whatever its source has" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = try fileOf(a, &.{ 900, 5000, 700 }) });
    const all = try replaced(a, "SELECT * FROM {a}", dir);
    try tmp.dir.writeFile(io, .{ .sub_path = "b.parquet", .data = (try Copied.with(a, .{ .sql = all }, .{ .workers = 1 }, .{ .codec = .ZSTD })).bytes });
    const whole = try replaced(a, "SELECT * FROM {b}", dir);
    const filtered = try replaced(a, "SELECT * FROM {b} WHERE id > 5", dir);
    for ([_]usize{ 1, 3 }) |workers| {
        const settings: Settings = .{ .workers = workers };
        // Rows that are encoded get SNAPPY unless somebody asks for another one.
        try oneCodec(a, (try Copied.with(a, .{ .sql = filtered }, settings, .{})).bytes, .SNAPPY);
        try oneCodec(a, (try Copied.with(a, .{ .sql = filtered }, settings, .{ .codec = .GZIP })).bytes, .GZIP);
        try oneCodec(a, (try Copied.with(a, .{ .sql = filtered }, settings, .{ .codec = .ZSTD })).bytes, .ZSTD);
        // A copy of all rows keeps what is there.
        try oneCodec(a, (try Copied.with(a, .{ .sql = whole }, settings, .{})).bytes, .ZSTD);
    }
}

fn oneCodec(a: std.mem.Allocator, bytes: []const u8, codec: Codec) !void {
    const meta = try metadata.open(a, bytes);
    for (meta.row_groups.items) |rg| for (rg.columns.items) |column| try t.expectEqual(codec, column.meta_data.?.codec);
}

test "written files: a damaged page is reported by several workers as by one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    const sound = try fileOf(a, &.{ 900, 25_000, 700 });
    const meta = try metadata.open(a, sound);
    const sql = try replaced(a, "SELECT * FROM {a}", dir);
    var failed: usize = 0;
    // In the chunks of two row groups: at the first page's header, in the first page and near the end.
    for ([_]usize{ 1, 2 }) |rg| for (meta.row_groups.items[rg].columns.items) |column| {
        const m = column.meta_data.?;
        const from: usize = @intCast(m.dictionary_page_offset orelse m.data_page_offset);
        const len: usize = @intCast(m.total_compressed_size);
        for ([_]usize{ 0, @min(len / 2, 60), len - len / 8 - 1 }) |at| {
            const bytes = try a.dupe(u8, sound);
            for (bytes[from + at ..][0..@min(8, len - at)]) |*byte| byte.* = 0xff;
            try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = bytes });
            const alone = Copied.with(a, .{ .sql = sql }, .{ .workers = 1 }, .{ .codec = .ZSTD });
            if (alone) |_| {} else |_| failed += 1;
            for ([_]usize{ 1, 1 << 20 }) |at_once| for ([_]usize{ 2, 8 }) |workers| {
                const got = Copied.with(a, .{ .sql = sql }, .{ .workers = workers }, .{ .codec = .ZSTD, .recoded_at_once = at_once });
                if (alone) |want| try t.expectEqualSlices(u8, want.bytes, (try got).bytes) else |err| try t.expectError(err, got);
            };
        }
    };
    try t.expect(failed >= 12);
}

fn replaced(a: std.mem.Allocator, form: []const u8, dir: []const u8) ![]const u8 {
    var out = form;
    for ([_][]const u8{ "a", "b", "none" }) |name| {
        const path = try std.fmt.allocPrint(a, "'{s}/{s}.parquet'", .{ dir, name });
        out = try std.mem.replaceOwned(u8, a, out, try std.fmt.allocPrint(a, "{{{s}}}", .{name}), path);
    }
    return out;
}

test "written files: a row group takes the rows of several segments" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = try fileOf(a, &.{ 80_000, 80_000 }) });
    const sql = try replaced(a, "SELECT id + 1 AS id FROM {a}", dir);
    for ([_]usize{ 1, 2 }) |workers| {
        const meta = try metadata.open(a, try written(a, sql, .{}, workers, null));
        try t.expectEqual(2, meta.row_groups.items.len);
        try t.expectEqual(131_072, meta.row_groups.items[0].num_rows);
        try t.expectEqual(28_928, meta.row_groups.items[1].num_rows);
    }
}

test "written files: once a write fails nothing more is written" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = try fileOf(a, &.{ 900, 5000, 2500, 700 }) });
    const Broken = struct {
        left: usize,
        after: usize = 0,

        fn write(ctx: *anyopaque, _: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.left == 0) {
                self.after += 1;
                return error.NoSpaceLeft;
            }
            self.left -= 1;
        }
        fn reset(_: *anyopaque) anyerror!void {}
    };
    // Rows that are encoded, and row groups that are lent to be recompressed.
    for ([_][]const u8{ "SELECT id + 1 AS id, s FROM {a}", "SELECT * FROM {a}" }, [_]?Codec{ null, .ZSTD }, [_]usize{ 20, 4 }) |form, codec, least| {
        const sql = try replaced(a, form, dir);
        var writes: usize = 0;
        while (true) : (writes += 1) {
            var broken: Broken = .{ .left = writes };
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 3, .all_workers = true, .copies = codec != null }, null, null);
            defer q.deinit();
            var sink = parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), .{ .ctx = &broken, .write = Broken.write, .reset = Broken.reset });
            defer sink.deinit();
            sink.options = .{ .codec = codec, .cuts = .{ .rows = 1000 }, .recoded_at_once = 1 };
            _ = q.run(t.allocator, sink.sink()) catch |err| {
                try t.expectEqual(error.NoSpaceLeft, err);
                try t.expectEqual(1, broken.after);
                continue;
            };
            break;
        }
        try t.expect(writes > least);
    }
}

/// What three workers hand over in an order of their own, all on this thread. Segment 3 is copied as a whole.
const Hands = struct {
    const Turn = union(enum) { rows: struct { worker: usize, segment: u64, len: usize }, whole: struct { worker: usize, segment: u64 }, end: struct { worker: usize, segment: u64 } };
    const turns = [_]Turn{
        .{ .rows = .{ .worker = 1, .segment = 1, .len = 1500 } },
        .{ .rows = .{ .worker = 2, .segment = 2, .len = 3 } },
        .{ .rows = .{ .worker = 0, .segment = 0, .len = 40 } },
        .{ .end = .{ .worker = 2, .segment = 2 } },
        .{ .whole = .{ .worker = 2, .segment = 3 } },
        .{ .rows = .{ .worker = 1, .segment = 1, .len = 1700 } },
        .{ .end = .{ .worker = 1, .segment = 1 } },
        .{ .rows = .{ .worker = 1, .segment = 4, .len = 2600 } },
        .{ .rows = .{ .worker = 0, .segment = 0, .len = 2900 } },
        .{ .end = .{ .worker = 0, .segment = 0 } },
        .{ .end = .{ .worker = 2, .segment = 3 } },
        .{ .rows = .{ .worker = 0, .segment = 5, .len = 5 } },
        .{ .end = .{ .worker = 0, .segment = 5 } },
        .{ .end = .{ .worker = 1, .segment = 4 } },
    };

    tiles: [turns.len]c.Tile = undefined,
    source: []const u8,
    meta: @TypeOf(metadata.open(undefined, undefined) catch unreachable),
    raw: frame.RawRowGroup = undefined,
    /// Then the row group that is copied gets another codec.
    codec: ?Codec = null,

    fn init(h: *Hands, a: std.mem.Allocator) !void {
        const source = try fileOf(a, &.{1200});
        h.* = .{ .source = source, .meta = try metadata.open(a, source) };
        var from: [6]usize = undefined;
        for (&from, 0..) |*row, segment| row.* = segment * 10_000;
        for (turns, &h.tiles) |turn, *tile| if (turn == .rows) {
            const rows = turn.rows;
            tile.* = try tileOf(a, from[@intCast(rows.segment)], rows.len, true);
            tile.segment = rows.segment;
            from[@intCast(rows.segment)] += rows.len;
        };
    }

    fn whole(h: *Hands) !c.Frame {
        const rg = &h.meta.row_groups.items[0];
        const span = (try fastpath.rowGroupByteRange(rg, h.source.len)).?;
        h.raw = .{ .meta = &h.meta, .rg = rg, .byte_origin = span.start };
        return .{ .segment = 3, .rows = 1200, .format = frame.format, .metadata = &h.raw, .bytes = h.source[span.start..][0..span.len], .retain = retain };
    }

    fn retain(f: c.Frame, a: std.mem.Allocator) anyerror!c.Frame {
        const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata.?));
        const own = try a.create(frame.RawRowGroup);
        own.* = try raw.clone(a);
        var out = f;
        out.metadata = own;
        out.bytes = try a.dupe(u8, f.bytes);
        return out;
    }

    fn sinkOf(h: *const Hands) !*parquet.ParquetSink {
        const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
        sink.options = .{ .codec = h.codec, .cuts = .{ .rows = 2000 }, .recoded_at_once = 1 };
        return sink;
    }

    /// One worker: all rows in order.
    fn inOrder(h: *Hands, a: std.mem.Allocator) ![]const u8 {
        const sink = try h.sinkOf();
        defer sink.deinit();
        const to = sink.sink();
        for (0..6) |segment| for (turns, h.tiles) |turn, tile| switch (turn) {
            .rows => |rows| if (rows.segment == segment) try to.write(to.ctx, .{ .tile = tile }),
            .whole => |one| if (one.segment == segment) try to.write(to.ctx, .{ .frame = try h.whole() }),
            .end => {},
        };
        try to.commit(to.ctx);
        return a.dupe(u8, sink.committed);
    }

    fn all(h: *Hands, memory: std.mem.Allocator, a: std.mem.Allocator) ![]const u8 {
        const sink = try h.sinkOf();
        defer sink.deinit();
        const to = sink.sink();
        try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
        const own = (try to.keep.?(to.ctx, .{ .allocator = memory, .bytes = 1 << 20 }, 3)).?;
        defer own.step.deinit(own.step.ctx);
        var workers: [3]c.StepWorker = undefined;
        for (&workers, 0..) |*w, n| w.* = own.step.worker(own.step.ctx, n);
        for (turns, h.tiles) |turn, tile| switch (turn) {
            .rows => |rows| {
                const w = workers[rows.worker];
                try follow(w, to, try w.tile(w.ctx, tile));
            },
            .whole => |one| {
                const w = workers[one.worker];
                try follow(w, to, try w.frame(w.ctx, try h.whole()));
            },
            .end => |end| {
                const w = workers[end.worker];
                try follow(w, to, try w.endSegment(w.ctx, end.segment, null));
                try follow(w, to, try w.more(w.ctx)); // it helps before it goes on
            },
        };
        for (workers) |w| try t.expectEqual(c.Drained.done, try w.drain(w.ctx));
        while (try own.nextFrame(own.step.ctx)) |next| try to.write(to.ctx, .{ .frame = next });
        try t.expectEqual(c.Outcome.streamed, try own.step.seal(own.step.ctx));
        try to.commit(to.ctx);
        return a.dupe(u8, sink.committed);
    }

    fn follow(w: c.StepWorker, to: c.Sink, first: c.Reply) !void {
        var reply = first;
        while (true) {
            if (reply.output) |offer| try to.write(to.ctx, offer);
            if (reply.flow == .next) return;
            reply = try w.more(w.ctx);
        }
    }
};

test "written files: whoever is ahead waits, and no allocation that fails leaves anything behind" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var hands: Hands = undefined;
    try hands.init(a);
    for ([_]?Codec{ null, .ZSTD, .GZIP }) |codec| {
        hands.codec = codec;
        const want = try hands.inOrder(a);
        try t.expectEqualSlices(u8, want, try hands.all(t.allocator, a));
        var fails: usize = 0;
        while (true) : (fails += 1) {
            var failing: std.testing.FailingAllocator = .init(t.allocator, .{ .fail_index = fails });
            const got = hands.all(failing.allocator(), a) catch |err| {
                try t.expectEqual(error.OutOfMemory, err);
                continue;
            };
            try t.expectEqualSlices(u8, want, got);
            if (!failing.has_induced_failure) break;
        }
        try t.expect(fails > 100);
    }
}

test "written files: what can't be encoded is said in its turn" {
    const narrow: []const c.Field = &.{ .{ .name = "id", .meaning = .int64 }, .{ .name = "x", .meaning = .{ .decimal = .{ .precision = 20, .scale = 0 } } } };
    var ids: [3000]i64 = undefined;
    for (&ids, 0..) |*id, i| id.* = @intCast(i);
    var values: [3000]i128 = @splat(7);
    values[1500] = 100_000_000_000_000_000_000;
    const tile: c.Tile = .{ .len = values.len, .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .wide = &values } } } };
    const sink = try parquet.ParquetSink.init(t.allocator, narrow, null);
    defer sink.deinit();
    sink.options.cuts = .{ .rows = 1000 };
    const to = sink.sink();
    try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
    try t.expectError(error.DecimalValueExceedsPrecision, to.write(to.ctx, .{ .tile = tile }));
    try t.expectEqual(1, sink.tile_rgs_encoded);
    to.abort(to.ctx);
    // With few workers the only one here encodes while it still has rows, and with many only once it has no more.
    for ([_]usize{ 2, 16 }) |workers| {
        try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
        const own = (try to.keep.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers)).?;
        defer own.step.deinit(own.step.ctx);
        const w = own.step.worker(own.step.ctx, 0);
        const All = struct {
            fn bring(from: c.StepWorker, all: c.Tile, into: c.Sink) !void {
                try Hands.follow(from, into, try from.tile(from.ctx, all));
                try Hands.follow(from, into, try from.endSegment(from.ctx, 0, null));
                try Hands.follow(from, into, try from.more(from.ctx));
            }
        };
        try t.expectError(error.DecimalValueExceedsPrecision, All.bring(w, tile, to));
        try t.expectEqual(1, sink.tile_rgs_encoded);
        to.abort(to.ctx);
    }
}

test "written files: a worker brings its rows before it helps, and nobody leaves while there is something to do" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const tile = try tileOf(arena.allocator(), 0, 2500, false);
    for ([_]struct { workers: usize, done: usize }{ .{ .workers = 16, .done = 0 }, .{ .workers = 4, .done = 1 } }) |case| {
        const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
        defer sink.deinit();
        sink.options.cuts = .{ .rows = 1000 };
        const to = sink.sink();
        try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
        const own = (try to.keep.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 }, case.workers)).?;
        defer own.step.deinit(own.step.ctx);
        var over: std.atomic.Value(bool) = .init(true);
        try t.expect(!own.wait(own.step.ctx, &over));
        // Two row groups with four columns each. A worker with more rows to come leaves them to the others, unless there
        // are as many as workers.
        const first = own.step.worker(own.step.ctx, 0);
        try Hands.follow(first, to, try first.tile(first.ctx, tile));
        try t.expectEqual(case.done, sink.tile_rgs_encoded);
        try t.expect(own.wait(own.step.ctx, &over));
        // At the end of its segment it doesn't do them either, since later segments wait for that.
        try Hands.follow(first, to, try first.endSegment(first.ctx, 0, null));
        try t.expectEqual(case.done, sink.tile_rgs_encoded);
        const second = own.step.worker(own.step.ctx, 1);
        try Hands.follow(second, to, try second.more(second.ctx));
        try t.expectEqual(2, sink.tile_rgs_encoded);
        try t.expect(!own.wait(own.step.ctx, &over));
        to.abort(to.ctx);
    }
}

test "written files: a worker brings a short segment to its end before it helps" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
    defer sink.deinit();
    sink.options.cuts = .{ .rows = 1000 };
    const to = sink.sink();
    try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
    const own = (try to.keep.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 4)).?;
    defer own.step.deinit(own.step.ctx);
    // Three short segments make two row groups with four columns each, which is enough for all four workers.
    for (0..3) |n| {
        const w = own.step.worker(own.step.ctx, n);
        var tile = try tileOf(a, n * 700, 700, false);
        tile.segment = n;
        try Hands.follow(w, to, try w.tile(w.ctx, tile));
        try Hands.follow(w, to, try w.endSegment(w.ctx, n, null));
    }
    // Rows that a filter leaves out took time too.
    const last = own.step.worker(own.step.ctx, 3);
    const none: [8000 / 64]u64 = @splat(0);
    var tile = try tileOf(a, 0, 8000, false);
    tile.segment = 3;
    tile.keep = &none;
    for ([_]usize{ 0, 0, 1 }) |done| {
        try Hands.follow(last, to, try last.tile(last.ctx, tile));
        try t.expectEqual(done, sink.tile_rgs_encoded);
    }
    // The next one can be short again.
    try Hands.follow(last, to, try last.endSegment(last.ctx, 3, null));
    for (4..6) |n| {
        const w = own.step.worker(own.step.ctx, n - 4);
        var more = try tileOf(a, 0, 900, false);
        more.segment = n;
        try Hands.follow(w, to, try w.tile(w.ctx, more));
        try Hands.follow(w, to, try w.endSegment(w.ctx, n, null));
    }
    tile.segment = 6;
    try Hands.follow(last, to, try last.tile(last.ctx, tile));
    try t.expectEqual(1, sink.tile_rgs_encoded);
    to.abort(to.ctx);
}

/// A row group lent to the first of two workers, and a helper that is held where it has begun a run of its pages.
const Loan = struct {
    own: c.OutputKeeper = undefined,
    to: c.Sink,
    lent: c.Frame,
    /// The bytes of `lent`. They're gone as soon as it is given back.
    pages: []u8,
    /// Whether the helper runs out of memory once it goes on.
    fails: bool,
    helper: std.atomic.Value(std.Thread.Id) = .init(0),
    at_work: std.atomic.Value(bool) = .init(false),
    let_go: std.atomic.Value(bool) = .init(false),
    back: std.atomic.Value(bool) = .init(false),
    said: [2]?anyerror = .{ null, null },

    fn allocator(l: *Loan) std.mem.Allocator {
        return .{ .ptr = l, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    /// The helper asks for memory only when it has a run. The owner gives it some time to take one.
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const l: *Loan = @ptrCast(@alignCast(ctx));
        const helper = l.helper.load(.acquire);
        if (std.Thread.getCurrentId() == helper) {
            l.at_work.store(true, .release);
            while (!l.let_go.load(.acquire)) std.Thread.yield() catch {};
            if (l.fails) return null;
        } else if (helper != 0) for (0..200) |_| {
            if (l.at_work.load(.acquire)) break;
            std.Thread.yield() catch {};
        };
        return t.allocator.rawAlloc(len, alignment, ret);
    }
    fn resize(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) bool {
        return t.allocator.rawResize(memory, alignment, len, ret);
    }
    fn remap(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        return t.allocator.rawRemap(memory, alignment, len, ret);
    }
    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        t.allocator.rawFree(memory, alignment, ret);
    }

    fn lend(l: *Loan) void {
        const w = l.own.step.worker(l.own.step.ctx, 0);
        const reply = w.frame(w.ctx, l.lent);
        @memset(l.pages, 0xff);
        l.back.store(true, .release);
        Hands.follow(w, l.to, reply catch |err| return l.says(0, err)) catch |err| l.says(0, err);
    }

    fn help(l: *Loan) void {
        l.helper.store(std.Thread.getCurrentId(), .release);
        const w = l.own.step.worker(l.own.step.ctx, 1);
        while (!l.at_work.load(.acquire) and !l.back.load(.acquire))
            Hands.follow(w, l.to, w.more(w.ctx) catch |err| return l.says(1, err)) catch |err| return l.says(1, err);
    }

    fn says(l: *Loan, who: usize, err: anyerror) void {
        l.said[who] = err;
    }

    /// Whether the helper had a run while the owner was through with all others.
    fn run(l: *Loan) !bool {
        const owner: std.Thread = try .spawn(.{}, lend, .{l});
        const helper: std.Thread = std.Thread.spawn(.{}, help, .{l}) catch |err| {
            owner.join();
            return err;
        };
        while (!l.at_work.load(.acquire) and !l.back.load(.acquire)) std.Thread.yield() catch {};
        // Nobody sleeps in there when it's over, so this only says whether there is a run that nobody has begun.
        const over: std.atomic.Value(bool) = .init(true);
        while (l.at_work.load(.acquire) and l.own.wait(l.own.step.ctx, &over)) std.Thread.yield() catch {};
        for (0..5000) |_| std.Thread.yield() catch {};
        const early = l.back.load(.acquire);
        const held = l.at_work.load(.acquire);
        l.let_go.store(true, .release);
        owner.join();
        helper.join();
        l.helper.store(0, .release);
        if (held) try t.expect(!early);
        return held;
    }
};

test "written files: a row group isn't given back while a helper has some of its pages" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const source = try fileOf(a, &.{50_000});
    const meta = try metadata.open(a, source);
    const rg = &meta.row_groups.items[0];
    const span = (try fastpath.rowGroupByteRange(rg, source.len)).?;
    const raw: frame.RawRowGroup = .{ .meta = &meta, .rg = rg, .byte_origin = span.start };
    const options: typed.Options = .{ .codec = .ZSTD, .recoded_at_once = 1 };
    var lent: c.Frame = .{ .rows = 50_000, .format = frame.format, .metadata = &raw, .bytes = source[span.start..][0..span.len], .retain = Hands.retain };
    const want = want: {
        const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
        defer sink.deinit();
        sink.options = options;
        const to = sink.sink();
        try to.write(to.ctx, .{ .frame = lent });
        try to.commit(to.ctx);
        break :want try a.dupe(u8, sink.committed);
    };
    for ([_]bool{ false, true }) |fails| {
        // The owner may be through before the helper has come. Then nothing has been shown.
        for (0..100) |_| {
            const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
            defer sink.deinit();
            sink.options = options;
            const to = sink.sink();
            const pages = try a.dupe(u8, source[span.start..][0..span.len]);
            lent.bytes = pages;
            var loan: Loan = .{ .to = to, .lent = lent, .pages = pages, .fails = fails };
            try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
            loan.own = (try to.keep.?(to.ctx, .{ .allocator = loan.allocator(), .bytes = 1 << 20 }, 2)).?;
            const step = loan.own.step;
            defer step.deinit(step.ctx);
            const held = try loan.run();
            try t.expectEqual(null, loan.said[1]);
            if (held and fails) {
                try t.expectEqual(error.OutOfMemory, loan.said[0].?);
                to.abort(to.ctx);
                break;
            }
            try t.expectEqual(null, loan.said[0]);
            const w = step.worker(step.ctx, 0);
            try Hands.follow(w, to, try w.endSegment(w.ctx, 0, null));
            for (0..2) |n| try t.expectEqual(c.Drained.done, try step.worker(step.ctx, n).drain(step.worker(step.ctx, n).ctx));
            while (try loan.own.nextFrame(step.ctx)) |next| try to.write(to.ctx, .{ .frame = next });
            try t.expectEqual(c.Outcome.streamed, try step.seal(step.ctx));
            try to.commit(to.ctx);
            try t.expectEqualSlices(u8, want, sink.committed);
            if (held) break;
        } else return error.HelperNeverCame;
    }
}

test "written files: filtered whole row groups with two workers keep descriptors for block sharing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const file_bytes = try fileOf(a, &.{ 2000, 2000, 2000, 2000, 2000, 2000, 2000, 2000 });
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = file_bytes });

    const ShareTarget = struct {
        file_bytes: []const u8,
        out: std.ArrayList(u8) = .empty,
        share_enabled: bool = true,
        dup_succeeds: bool = true,
        dups: std.atomic.Value(usize) = .init(0),
        closes: std.atomic.Value(usize) = .init(0),
        kernel_calls: usize = 0,

        fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.out.appendSlice(t.allocator, bytes);
        }
        fn reset(ctx: *anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.out.clearRetainingCapacity();
        }
        fn copyRange(
            ctx: *anyopaque,
            _: std.posix.fd_t,
            offset: u64,
            len: usize,
            st: ?frame.RawRowGroup.Stamp,
        ) anyerror!usize {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (st == null) return error.MissingStamp;
            self.kernel_calls += 1;
            const off: usize = @intCast(offset);
            try self.out.appendSlice(t.allocator, self.file_bytes[off..][0..len]);
            return len;
        }
        fn dupFd(ctx: *anyopaque, fd: std.posix.fd_t) ?std.posix.fd_t {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!self.dup_succeeds) return null;
            _ = self.dups.fetchAdd(1, .monotonic);
            return fd;
        }
        fn closeFd(ctx: *anyopaque, _: std.posix.fd_t) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            _ = self.closes.fetchAdd(1, .monotonic);
        }
        fn target(self: *@This()) parquet.Target {
            return .{
                .ctx = self,
                .write = write,
                .reset = reset,
                .copy_range = if (self.share_enabled) copyRange else null,
                .dup_fd = if (self.share_enabled) dupFd else null,
                .close_fd = if (self.share_enabled) closeFd else null,
            };
        }
    };

    // 1. Deterministic out-of-order keeper path: segment 3 arrives while segment 0 is still open,
    //    so `parquet_keeper.Store.wholeOf` retains the frame before `ParquetSink` sees it.
    {
        var hands: Hands = undefined;
        try hands.init(a);
        const fake_fd: std.posix.fd_t = if (@import("builtin").os.tag == .windows) @ptrFromInt(8) else 0;
        const stamp: frame.RawRowGroup.Stamp = .{
            .dev = 1,
            .ino = 2,
            .size = hands.source.len,
            .mtime_sec = 3,
            .mtime_nsec = 4,
        };
        var share: ShareTarget = .{ .file_bytes = hands.source, .share_enabled = true };
        defer share.out.deinit(t.allocator);
        {
            var sink = parquet.ParquetSink.initTarget(fields, null, share.target());
            defer sink.deinit();
            sink.options = .{ .cuts = .{ .rows = 2000 }, .recoded_at_once = 1 };
            const to = sink.sink();
            try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
            const own = (try to.keep.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 3)).?;
            defer own.step.deinit(own.step.ctx);
            var workers: [3]c.StepWorker = undefined;
            for (&workers, 0..) |*w, n| w.* = own.step.worker(own.step.ctx, n);
            for (Hands.turns, hands.tiles) |turn, tile| switch (turn) {
                .rows => |rows| {
                    const w = workers[rows.worker];
                    try Hands.follow(w, to, try w.tile(w.ctx, tile));
                },
                .whole => |one| {
                    const w = workers[one.worker];
                    const wf = try hands.whole();
                    hands.raw.fd = fake_fd;
                    hands.raw.stamp = stamp;
                    try Hands.follow(w, to, try w.frame(w.ctx, wf));
                },
                .end => |end| {
                    const w = workers[end.worker];
                    try Hands.follow(w, to, try w.endSegment(w.ctx, end.segment, null));
                    try Hands.follow(w, to, try w.more(w.ctx));
                },
            };
            for (workers) |w| try t.expectEqual(c.Drained.done, try w.drain(w.ctx));
            while (try own.nextFrame(own.step.ctx)) |next| try to.write(to.ctx, .{ .frame = next });
            try t.expectEqual(c.Outcome.streamed, try own.step.seal(own.step.ctx));
            try to.commit(to.ctx);
            try t.expect(sink.byte_copy.copied > 0);
            try t.expectEqual(sink.byte_copy.copied, sink.byte_copy.kernel);
            try t.expectEqual(@as(usize, 1), share.dups.load(.monotonic));
        }
        try t.expectEqual(share.dups.load(.monotonic), share.closes.load(.monotonic));
    }

    // 2. End-to-end filtered query with 1 and 2 workers (all 8 row groups kept whole).
    if (@import("builtin").os.tag != .windows) {
        const sql = try replaced(a, "SELECT * FROM {a} WHERE id >= 0", dir);
        const runFiltered = struct {
            fn go(
                alloc: std.mem.Allocator,
                src_bytes: []const u8,
                qsql: []const u8,
                workers: usize,
                share_on: bool,
                dup_ok: bool,
            ) !struct { bytes: []u8, copied: usize, kernel: usize, dups: usize, closes: usize } {
                var target_ctx: ShareTarget = .{
                    .file_bytes = src_bytes,
                    .share_enabled = share_on,
                    .dup_succeeds = dup_ok,
                };
                defer target_ctx.out.deinit(t.allocator);
                var q: query.Query = undefined;
                try q.init(t.allocator, qsql, .{ .workers = workers, .all_workers = true, .copies = true }, null, null);
                defer q.deinit();
                var copied_bytes: usize = 0;
                var kernel_bytes: usize = 0;
                {
                    var sink = parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), target_ctx.target());
                    defer sink.deinit();
                    sink.options.cuts = .{ .rows = 1000 };
                    _ = try q.run(t.allocator, sink.sink());
                    copied_bytes = sink.byte_copy.copied;
                    kernel_bytes = sink.byte_copy.kernel;
                }
                return .{
                    .bytes = try alloc.dupe(u8, target_ctx.out.items),
                    .copied = copied_bytes,
                    .kernel = kernel_bytes,
                    .dups = target_ctx.dups.load(.monotonic),
                    .closes = target_ctx.closes.load(.monotonic),
                };
            }
        }.go;

        const r1 = try runFiltered(a, file_bytes, sql, 1, true, true);
        const r2 = try runFiltered(a, file_bytes, sql, 2, true, true);
        const r2_off = try runFiltered(a, file_bytes, sql, 2, false, true);
        const r2_nodup = try runFiltered(a, file_bytes, sql, 2, true, false);

        try t.expect(r1.copied > 0);
        try t.expectEqual(r1.copied, r1.kernel);
        try t.expectEqual(r1.copied, r2.copied);
        try t.expectEqual(r2.copied, r2.kernel);
        try t.expect(r2.dups <= 1);
        try t.expectEqual(r2.dups, r2.closes);
        try t.expectEqual(@as(usize, 0), r2_nodup.dups);
        try t.expectEqual(@as(usize, 0), r2_nodup.closes);
        try t.expectEqualSlices(u8, r1.bytes, r2.bytes);
        try t.expectEqualSlices(u8, r1.bytes, r2_off.bytes);
        try t.expectEqualSlices(u8, r1.bytes, r2_nodup.bytes);
    }
}
