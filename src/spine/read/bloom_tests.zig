//! Bloom filters in front of a read: what they spare, what that costs, and that no answer changes.
const std = @import("std");
const t = std.testing;
const query = @import("../query.zig");
const read = @import("../read.zig");
const schema = @import("../../core/schema.zig");
const counts = @import("counts.zig");

const path = "ci/fixtures/parquet/bloom_keys.parquet";

const Answer = struct { text: []const u8, by_bloom: u64, said: u64, gets: u32 };

/// `requests` are those that a stand-in for a store has had. Only what comes after the footers counts.
fn answer(
    a: std.mem.Allocator,
    sql: []const u8,
    settings: @import("../choose.zig").Settings,
    transport: ?*read.Transport,
    requests: ?*const u32,
) !Answer {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, transport, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    const before = if (requests) |n| n.* else 0;
    _ = counts.take(.ruled_out_by_bloom);
    const summary = (try q.runInto(t.allocator, sink.sink(), true)).summary;
    return .{
        .text = out.written(),
        .by_bloom = counts.take(.ruled_out_by_bloom),
        .said = summary.bloom_pruned,
        .gets = if (requests) |n| n.* - before else 0,
    };
}

const Case = struct {
    where: []const u8,
    /// Of eight row groups. `id` is even and all over each of them, and `s` says the same as text. Both have filters,
    /// and `x` has none.
    spared: u64,
    /// Requests for filters, and for what they leave. Null if that isn't one for each row group: more than one column is
    /// asked, or none. The filters of this file lie apart, and requests that fit side by side aren't merged across gaps.
    requests: ?u32 = null,
};
const cases = [_]Case{
    .{ .where = "id = 16", .spared = 7, .requests = 8 + 1 },
    .{ .where = "id = 4001", .spared = 8, .requests = 8 },
    .{ .where = "id IN (16, 4001, 18)", .spared = 6, .requests = 8 + 2 },
    .{ .where = "s = 'key-000016'", .spared = 7, .requests = 8 + 1 },
    .{ .where = "s = 'key-000017'", .spared = 8, .requests = 8 },
    .{ .where = "id = 4001 AND x > 5", .spared = 8, .requests = 8 },
    .{ .where = "id = 16 AND s = 'key-000018'", .spared = 8 },
    .{ .where = "x = 8.0", .spared = 0 },
    .{ .where = "id = 4001 OR id IS NULL", .spared = 0 },
    .{ .where = "id <> 4001", .spared = 0 },
};

/// With the same answers as from reading everything.
fn expectSpared(a: std.mem.Allocator, from: []const u8, transport: ?*read.Transport, requests: ?*const u32) !void {
    for (cases) |case| for ([_]usize{ 1, 8 }) |workers| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, s FROM '{s}' WHERE {s} ORDER BY id", .{ from, case.where });
        errdefer std.debug.print("{s}, {d} workers\n", .{ sql, workers });
        const want = try answer(a, sql, .{ .workers = 1, .scan_all = true }, transport, requests);
        const got = try answer(a, sql, .{ .workers = workers, .all_workers = true }, transport, requests);
        try t.expectEqualStrings(want.text, got.text);
        try t.expectEqual(0, want.by_bloom);
        try t.expectEqual(case.spared, got.by_bloom);
        // A summary says the same, each row group once, whoever got it.
        try t.expectEqual(0, want.said);
        try t.expectEqual(case.spared, got.said);
        if (requests == null) continue;
        if (case.spared == 0) try t.expectEqual(want.gets, got.gets);
        if (case.requests) |n| try t.expectEqual(n, got.gets);
    };
}

test "spine read: Bloom filters spare a local file's row groups" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    try expectSpared(arena.allocator(), path, null, null);
}

test "spine read: Bloom filters spare row groups on S3 and on Azure, and a query they can't help asks for none" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    {
        var f: @import("remote_tests.zig").Fixture = undefined;
        try f.serve(path);
        defer f.deinit();
        try expectSpared(arena.allocator(), "s3://bkt/obj", &f.transport, &f.server.gets);
    }
    var f: @import("azure_tests.zig").Fixture = undefined;
    try f.serve(path);
    defer f.deinit();
    try expectSpared(arena.allocator(), "az://ctr/obj", &f.transport, &f.server.gets);
}

test "spine read: a damaged Bloom filter is no filter, and no error" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const meta = try @import("footer_tools.zig").whole(a, path);
    var f: @import("remote_tests.zig").Fixture = undefined;
    try f.serve(path);
    defer f.deinit();
    for (meta.row_groups.items, 0..) |rg, i| {
        const cm = rg.columns.items[0].meta_data.?;
        const at: usize = @intCast(cm.bloom_filter_offset.?);
        // Half of them have a header that isn't one, and the others say another size.
        if (i % 2 == 0) @memset(f.bytes[at..][0..8], 0xff) else f.bytes[at + 1] ^= 0x10;
    }
    try f.server.serveBytes("damaged", f.bytes);
    for ([_][]const u8{ "id = 16", "id = 4001" }) |where| {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM 's3://bkt/damaged' WHERE {s}", .{where});
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try answer(a, sql, .{ .workers = 1, .scan_all = true }, &f.transport, null);
        const got = try answer(a, sql, .{ .workers = 1 }, &f.transport, null);
        try t.expectEqualStrings(want.text, got.text);
        try t.expectEqual(0, got.by_bloom);
    }
}

test "spine read: a store that refuses a Bloom filter is an error that names the file" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var f: @import("remote_tests.zig").Fixture = undefined;
    try f.serve(path);
    defer f.deinit();
    for ([_][]const u8{ "d/a.parquet", "d/b.parquet" }) |key| try f.server.serveBytes(key, f.bytes);
    var diag: @import("../../core/diag.zig").Diag = .{};
    var q: query.Query = undefined;
    // Every row group is ruled out, so nothing but filters is asked for.
    try q.init(t.allocator, "SELECT id FROM 's3://bkt/d/*.parquet' WHERE id = 4001", .{ .workers = 1 }, &f.transport, &diag);
    defer q.deinit();
    f.server.fail = "GET /bkt/d/b.";
    f.server.fails_left = 1000;
    f.server.fail_status = 403;
    f.server.fail_code = "AccessDenied";
    var out: std.Io.Writer.Allocating = .init(arena.allocator());
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    try t.expectError(error.AccessDenied, q.run(t.allocator, sink.sink()));
    try t.expectEqualStrings("s3://bkt/d/b.parquet", diag.input.?);
}

test "spine read: a Bloom filter that ends behind its file's pages is no filter, wherever its length is written" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fs = @import("../../local_fs.zig");
    const tools = @import("footer_tools.zig");
    const filters = @import("../../core/parquet/bloom.zig");
    const bytes = try fs.readFile(a, path);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const local = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/x.parquet", .{tmp.sub_path});
    const Damage = struct { size: u32, has_length: bool, damaged: usize };
    for ([_]Damage{
        // It ends in the footer, which is in the file.
        .{ .size = 4096 + 32, .has_length = true, .damaged = 1 },
        .{ .size = 4096 + 32, .has_length = false, .damaged = 8 },
        .{ .size = 64 << 10, .has_length = true, .damaged = 1 },
        .{ .size = 64 << 10, .has_length = false, .damaged = 8 },
        .{ .size = 32 << 20, .has_length = true, .damaged = 8 },
        .{ .size = 32 << 20, .has_length = false, .damaged = 1 },
    }) |case| {
        const size = case.size;
        const has_length = case.has_length;
        const damaged = case.damaged;
        errdefer std.debug.print("{d} bytes, length {}, {d} row groups\n", .{ size, has_length, damaged });
        // Its header is in the file, and so is the start of what should be the filter: no value at all is in that.
        var buf: [filters.max_header_bytes]u8 = undefined;
        const header = filters.writeHeader(size, &buf);
        const more = try std.mem.concat(a, u8, &.{ header, &@as([4096]u8, @splat(0)) });
        const meta = try tools.whole(a, path);
        const end = bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
        for (meta.row_groups.items[0..damaged]) |*rg| {
            const cm = &rg.columns.items[0].meta_data.?;
            cm.bloom_filter_offset = @intCast(end);
            cm.bloom_filter_length = if (has_length) @intCast(header.len + size) else null;
        }
        const file = try tools.refooted(a, bytes, more, meta);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = file });
        var s3: @import("remote_tests.zig").Fixture = undefined;
        try s3.serve(local);
        defer s3.deinit();
        var az: @import("azure_tests.zig").Fixture = undefined;
        try az.serve(local);
        defer az.deinit();
        const Place = struct { name: []const u8, transport: ?*read.Transport };
        for ([_]Place{
            .{ .name = local, .transport = null },
            .{ .name = "s3://bkt/obj", .transport = &s3.transport },
            .{ .name = "az://ctr/obj", .transport = &az.transport },
        }) |place| {
            errdefer std.debug.print("{s}\n", .{place.name});
            // The first row group has 16, and none has 4001.
            for ([_][]const u8{ "id = 16", "id = 4001" }) |where| {
                const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE {s}", .{ place.name, where });
                const want = try answer(a, sql, .{ .workers = 1, .scan_all = true }, place.transport, null);
                const got = try answer(a, sql, .{ .workers = 1 }, place.transport, null);
                try t.expectEqualStrings(want.text, got.text);
                try t.expectEqual(8 - damaged, got.by_bloom);
            }
        }
    }
}

test "spine read: Bloom filters are asked in little memory, however many columns and row groups there are" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tools = @import("footer_tools.zig");
    const bytes = try @import("../../local_fs.zig").readFile(a, path);
    const meta = @constCast(try tools.whole(a, path));
    // The same eight row groups over and over, with many more columns that say they are the third one.
    const more = 400;
    const times = 40;
    var elements: std.ArrayList(schema.SchemaElement) = .empty;
    try elements.appendSlice(a, meta.schema.items);
    const names = try a.alloc([]const u8, more);
    for (names, 0..) |*name, i| {
        name.* = try std.fmt.allocPrint(a, "c{d}", .{i});
        var element = meta.schema.items[3];
        element.name = name.*;
        try elements.append(a, element);
    }
    elements.items[0].num_children = elements.items[0].num_children.? + more;
    var groups: std.ArrayList(schema.RowGroup) = .empty;
    for (meta.row_groups.items) |rg| {
        var chunks: std.ArrayList(schema.ColumnChunk) = .empty;
        try chunks.appendSlice(a, rg.columns.items);
        for (names) |*name| {
            var chunk = rg.columns.items[2];
            chunk.meta_data.?.path_in_schema = .fromOwnedSlice(try a.dupe([]const u8, name[0..1]));
            try chunks.append(a, chunk);
        }
        var wide = rg;
        wide.columns = chunks;
        try groups.append(a, wide);
    }
    const eight = try a.dupe(schema.RowGroup, groups.items);
    for (1..times) |_| try groups.appendSlice(a, eight);
    meta.schema = elements;
    meta.row_groups = groups;
    meta.num_rows *= times;
    meta.column_orders = null;
    // All its entries at once would take more than there is.
    try t.expect(@sizeOf(schema.ColumnChunk) * (3 + more) * groups.items.len > 40 << 20);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "wide.parquet", .data = try tools.refooted(a, bytes, "", meta) });
    const file = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/wide.parquet", .{tmp.sub_path});
    for ([_][]const u8{ "id = 16", "id = 4001" }, [_]u64{ 7 * times, 8 * times }) |where, spared| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, c7 FROM '{s}' WHERE {s}", .{ file, where });
        errdefer std.debug.print("{s}\n", .{sql});
        const got = try answer(a, sql, .{ .workers = 1, .memory = 40 << 20 }, null, null);
        try t.expectEqual(spared, got.by_bloom);
        try t.expectEqual(8 * times - spared, std.mem.count(u8, got.text, "\n"));
    }
}

test "spine read: a long list of values takes no memory before it is clear that Bloom filters are asked for it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const C = @import("../contract.zig");
    const bloom = @import("bloom.zig");
    const metadata = @import("../../core/parquet/metadata.zig");
    const Footer = @import("footer.zig").Footer;
    const bytes = try @import("../../local_fs.zig").readFile(a, path);
    const meta = try @import("footer_tools.zig").whole(a, path);
    const foot: Footer = try .read(a, a, meta, try metadata.footerOf(bytes), bytes.len, &.{0}, .{});
    try t.expect(foot.kept.hasBloom(0));
    const keys = try a.alloc(i64, 100_000);
    for (keys, 0..) |*key, i| key.* = @intCast(1_000_000 + i);
    // Too many values at any size, and then as many as are allowed where there is no room for them.
    for ([_]usize{ keys.len, 8 << 10 }, [_]usize{ 1 << 40, 64 << 10 }) |n, room| {
        const cuts = [_]C.Cut{.{ .column = .{
            .id = .of(0),
            .set = .{ .keys = .{ .int = keys[0..n] } },
            .keep_null = false,
        } }};
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)}, .cuts = &cuts };
        var little: [4 << 10]u8 = undefined;
        var scratch: std.heap.FixedBufferAllocator = .init(&little);
        var from: bloom.Local = .{ .files = &.{bytes} };
        const got = try bloom.ask(a, scratch.allocator(), &.{&foot}, plan, &cuts, room, &from);
        try t.expect(!got.asked and got.files.len == 0);
    }
}

/// Of which row groups a store was asked for the first column's dictionary by itself, and of which for more, as bits.
const Asked = struct {
    dictionaries: u64 = 0,
    more: u64 = 0,

    fn of(meta: *const schema.FileMetaData, ranges: []const [2]usize) !Asked {
        var asked: Asked = .{};
        const groups = meta.row_groups.items;
        for (ranges) |range| {
            const at = for (0..groups.len) |back| {
                const g = groups.len - 1 - back;
                if (dictionary(groups[g])[0] <= range[0]) break g;
            } else return error.BeforeTheFirst;
            if (at + 1 < groups.len) try t.expect(range[1] <= dictionary(groups[at + 1])[0]);
            const bit = @as(u64, 1) << @intCast(at);
            if (range[1] <= dictionary(groups[at])[1]) asked.dictionaries |= bit else asked.more |= bit;
        }
        return asked;
    }

    /// Every row group of the files here begins with it.
    fn dictionary(rg: schema.RowGroup) [2]usize {
        const cm = rg.columns.items[0].meta_data.?;
        return .{ @intCast(cm.dictionary_page_offset.?), @intCast(cm.data_page_offset) };
    }
};

const skewed = "ci/fixtures/parquet/skew_filter.parquet";

/// A store with a file so small that it takes a slow connection for its dictionaries to be worth asking for. There are
/// two of those: with more, it would be as quick to read on from one dictionary to the next.
const Slow = struct {
    f: @import("remote_tests.zig").Fixture,
    env: [5:null]?[*:0]const u8,

    fn serve(s: *Slow, file: []const u8) !void {
        try s.f.serve(file);
        s.env = s.f.env ++ .{"ZPQ_S3_IN_FLIGHT=2"};
        s.f.transport.env = .{ .block = .{ .slice = &s.env } };
        s.f.transport.request = 4 << 10;
    }
};

test "spine read: of a row group that its dictionary rules out, a store is asked for that dictionary and nothing else" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const tools = @import("footer_tools.zig");
    const meta = try tools.whole(a, skewed);
    // Older writers don't say that a chunk begins with a dictionary, so its header is asked for how long it is.
    for ([_]bool{ true, false }) |says| {
        var slow: Slow = undefined;
        try slow.serve(skewed);
        const f = &slow.f;
        defer f.deinit();
        if (!says) {
            const older = try tools.whole(a, skewed);
            for (older.row_groups.items) |rg| {
                const cm = &rg.columns.items[0].meta_data.?;
                cm.data_page_offset = cm.dictionary_page_offset.?;
                cm.dictionary_page_offset = null;
            }
            try f.server.serveBytes("obj", try tools.refooted(a, f.bytes, "", older));
        }
        // Every one of 24 row groups has 3, one has the large number, and none has 5000011. All could by their footers.
        const One = struct { where: []const u8, asked: u7, left: u7 };
        for ([_]One{
            .{ .where = "k = 5000011", .asked = 24, .left = 0 },
            .{ .where = "k = 553607021793", .asked = 24, .left = 1 },
            .{ .where = "k IN (5000011, 553607021793, 7000003)", .asked = 24, .left = 1 },
            // After eight that rule nothing out, no more are asked for.
            .{ .where = "k = 3", .asked = 8, .left = 24 },
            .{ .where = "k = 5000011 OR s = 1", .asked = 0, .left = 24 },
        }) |case| for ([_]usize{ 1, 8 }) |workers| {
            const text = "SELECT * FROM 's3://bkt/obj' WHERE {s} ORDER BY k, s, f";
            const sql = try std.fmt.allocPrint(a, text, .{case.where});
            errdefer std.debug.print("{s}, {d} workers, {}\n", .{ sql, workers, says });
            const want = try answer(a, sql, .{ .workers = 1, .scan_all = true }, &f.transport, null);
            _ = counts.take(.ruled_out_by_dictionary);
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true }, &f.transport, null);
            defer q.deinit();
            var ranges: [200][2]usize = undefined;
            f.server.ranges = .initBuffer(&ranges);
            var out: std.Io.Writer.Allocating = .init(a);
            var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
            const summary = (try q.runInto(t.allocator, sink.sink(), true)).summary;
            try t.expectEqualStrings(want.text, out.written());
            const asked = try Asked.of(meta, f.server.ranges.items);
            try t.expectEqual(case.asked, @popCount(asked.dictionaries));
            try t.expectEqual(case.left, @popCount(asked.more));
            try t.expectEqual(24 - case.left, counts.take(.ruled_out_by_dictionary));
            try t.expectEqual(24 - case.left, summary.dict_pruned);
        };
    }
}

test "spine read: dictionaries are asked for ahead in little memory too, but not where that may only cost time" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const meta = try @import("footer_tools.zig").whole(a, skewed);
    var slow: Slow = undefined;
    try slow.serve(skewed);
    const f = &slow.f;
    defer f.deinit();
    const Way = struct {
        request: usize = 4 << 10,
        memory: usize = 1 << 30,
        after: []const u8 = "",
        asked: bool = false,
    };
    for ([_]Way{
        .{ .asked = true },
        .{ .memory = 16 << 20, .asked = true },
        .{ .request = 2 << 20 }, // all of it comes in the time that a request takes
        .{ .after = "LIMIT 1" },
        .{ .after = "ORDER BY s LIMIT 1" },
    }) |way| {
        const sql = try std.fmt.allocPrint(a, "SELECT k FROM 's3://bkt/obj' WHERE k = 553607021793 {s}", .{way.after});
        errdefer std.debug.print("{s}, {any}\n", .{ sql, way });
        f.transport.request = way.request;
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 2, .all_workers = true, .memory = way.memory }, &f.transport, null);
        defer q.deinit();
        var ranges: [200][2]usize = undefined;
        f.server.ranges = .initBuffer(&ranges);
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqualStrings("{\"k\":553607021793}\n", out.written());
        try t.expectEqual(way.asked, (try Asked.of(meta, f.server.ranges.items)).dictionaries != 0);
    }
}

test "spine read: a dictionary that a store sends doesn't speak for values in plain pages" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var slow: Slow = undefined;
    // `k` is even. In the first row group its later values are in plain pages, in the second all are in the dictionary.
    try slow.serve("ci/fixtures/parquet/dictionary_fallback.parquet");
    const f = &slow.f;
    defer f.deinit();
    f.transport.request = 1;
    for ([_]struct { []const u8, usize }{
        .{ "k = 5002", 0 }, // is in a plain page, and by its footer the second row group can't have it
        .{ "k = 51", 1 },
        .{ "k IN (51, 5002)", 1 },
        .{ "k IS NULL", 0 },
        .{ "k = 51 OR k IS NULL", 0 },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM 's3://bkt/obj' WHERE {s}", .{case[0]});
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try answer(a, sql, .{ .workers = 1, .scan_all = true }, &f.transport, null);
        try t.expectEqual(std.mem.eql(u8, case[0], "k = 51"), want.text.len == 0);
        _ = counts.take(.ruled_out_by_dictionary);
        const got = try answer(a, sql, .{ .workers = 1 }, &f.transport, null);
        try t.expectEqualStrings(want.text, got.text);
        try t.expectEqual(case[1], counts.take(.ruled_out_by_dictionary));
    }
}

test "spine read: dictionaries come from the version that was described, and without memory for them the read says so" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const C = @import("../contract.zig");
    var slow: Slow = undefined;
    try slow.serve(skewed);
    const f = &slow.f;
    defer f.deinit();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, "s3://bkt/obj");
    const plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{ .of(0), .of(1) },
        .window = .{ .segments = 4, .jobs = 2, .bytes = 64 << 20 },
    };
    const wanted: C.Plain = .{ .int = &.{553607021793} };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = .{ .keys = wanted }, .keep_null = false } }};
    const none = @import("tiles_tests.zig").none;
    var after: usize = 0;
    while (true) : (after += 1) {
        var short = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = after });
        _ = counts.take(.ruled_out_by_dictionary);
        const lease: C.Lease = .{ .allocator = short.allocator(), .bytes = 64 << 20 };
        const r = read.open(&f.transport, lease, src, plan, 1, &cuts, none, .{}) catch |err| {
            try t.expectEqual(error.OutOfMemory, err);
            try t.expect(short.has_induced_failure);
            continue;
        };
        r.close();
        r.deinit();
        if (short.has_induced_failure) continue;
        try t.expectEqual(23, counts.take(.ruled_out_by_dictionary));
        break;
    }
    try t.expect(after > 20);
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    // Each has about 8 KB, and no more than a 32nd of the window is for one.
    var narrow = plan;
    narrow.window.bytes = 128 << 10;
    const r = try read.open(&f.transport, lease, src, narrow, 1, &cuts, none, .{});
    r.close();
    r.deinit();
    try t.expectEqual(0, counts.take(.ruled_out_by_dictionary));
    try f.server.serveVersion("obj", f.bytes, "another");
    try t.expectError(error.SourceChanged, read.open(&f.transport, lease, src, plan, 1, &cuts, none, .{}));
}
