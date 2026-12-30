//! Bloom filters in front of a read: what they spare, what that costs, and that no answer changes.
const std = @import("std");
const t = std.testing;
const query = @import("../query.zig");
const read = @import("../read.zig");
const schema = @import("../../core/schema.zig");
const counts = @import("counts.zig");
const MetaCache = @import("../../io/meta_cache.zig").MetaCache;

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

test "engine read: Bloom filters spare a local file's row groups" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    try expectSpared(arena.allocator(), path, null, null);
}

test "engine read: Bloom filters spare row groups on S3 and on Azure, and a query they can't help asks for none" {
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

/// What a query over a store of `Fixture` sent, and what it said.
const Sent = struct { text: []const u8, gets: u32, bytes: u64 };

fn send(f: anytype, a: std.mem.Allocator, sql: []const u8, settings: @import("../choose.zig").Settings) !Sent {
    // The end of the object that a query has at hand is gone after it, unless somebody runs several.
    const bytes = f.server.get_bytes;
    const got = try answer(a, sql, settings, &f.transport, &f.server.gets);
    return .{ .text = got.text, .gets = got.gets, .bytes = f.server.get_bytes - bytes };
}

/// Make each kept filter say that no value is there, as one of another version of the object could.
fn falsify(cache: *MetaCache) usize {
    const filters = @import("../../core/parquet/bloom.zig");
    var n: usize = 0;
    var entries = cache.by_key.valueIterator();
    while (entries.next()) |entry| {
        var kept = entry.*.parts.valueIterator();
        while (kept.next()) |bytes| : (n += 1) @memset(@constCast(filters.bitset(bytes.*).?), 0);
    }
    return n;
}

fn setTag(f: anytype, tag: []const u8) !void {
    if (@hasField(@TypeOf(f.server), "tag")) f.server.tag = tag else try f.server.putBlob("ctr", "obj", f.bytes, tag);
}

/// The filters of `id` are eight, and only an earlier query over the same version of the object spares their requests.
fn expectKept(f: anytype, a: std.mem.Allocator, from: []const u8) !void {
    var cache: MetaCache = .init(t.allocator, 1 << 20);
    defer cache.deinit();
    f.transport.known = &cache;
    defer f.transport.known = null;
    const meta = try @import("footer_tools.zig").whole(a, path);
    var filters: u64 = 0;
    for (meta.row_groups.items) |rg| filters += @intCast(rg.columns.items[0].meta_data.?.bloom_filter_length.?);
    const all: @import("../choose.zig").Settings = .{ .workers = 1, .scan_all = true };
    for ([_][]const u8{ "id = 16", "id IN (16, 4001, 18)", "id = 4001" }, [_]u32{ 1, 2, 0 }, 1..) |where, rows, n| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, s FROM '{s}' WHERE {s} ORDER BY id", .{ from, where });
        errdefer std.debug.print("{s}\n", .{sql});
        try setTag(f, try std.fmt.allocPrint(a, "\"{d}\"", .{n}));
        const plain = try send(f, a, sql, all);
        const cold = try send(f, a, sql, .{ .workers = 1 });
        const warm = try send(f, a, sql, .{ .workers = 1 });
        for ([_]Sent{ cold, warm }) |one| try t.expectEqualStrings(plain.text, one.text);
        try t.expectEqual(8 + rows, cold.gets);
        try t.expectEqual(rows, warm.gets);
        try t.expectEqual(filters, cold.bytes - warm.bytes);
        // With little memory, and by several workers.
        for ([_]@import("../choose.zig").Settings{
            .{ .workers = 1, .memory = 4 << 20 },
            .{ .workers = 8, .all_workers = true },
        }) |settings|
            try t.expectEqualStrings(plain.text, (try send(f, a, sql, settings)).text);

        // That they are believed can be seen once they are false. With `--scan-all` they aren't.
        try t.expectEqual(8, falsify(&cache));
        const misled = try send(f, a, sql, .{ .workers = 1 });
        try t.expectEqual(0, misled.gets);
        try t.expectEqualStrings("", misled.text);
        const without = try send(f, a, sql, all);
        try t.expectEqualStrings(plain.text, without.text);
        try t.expectEqual(plain.gets, without.gets);

        // Of the next version nothing is known, though it has the same name and length.
        try setTag(f, try std.fmt.allocPrint(a, "\"{d} again\"", .{n}));
        const next = try send(f, a, sql, .{ .workers = 1 });
        try t.expectEqualStrings(plain.text, next.text);
        try t.expectEqual(cold.gets, next.gets);
        // And of one whose tag may stand for other bytes too nothing is kept.
        try setTag(f, "W/\"weak\"");
        for (0..2) |_| {
            const weak = try send(f, a, sql, .{ .workers = 1 });
            try t.expectEqualStrings(plain.text, weak.text);
            try t.expectEqual(cold.gets, weak.gets);
        }
        try t.expectEqual(0, cache.size());
    }
}

test "engine read: a Bloom filter that an earlier query read isn't asked for again, as long as its object is the same" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    {
        var f: @import("remote_tests.zig").Fixture = undefined;
        try f.serve(path);
        defer f.deinit();
        try expectKept(&f, arena.allocator(), "s3://bkt/obj");
    }
    var f: @import("azure_tests.zig").Fixture = undefined;
    try f.serve(path);
    defer f.deinit();
    try expectKept(&f, arena.allocator(), "az://ctr/obj");
}

test "engine read: a damaged Bloom filter is no filter, and no error" {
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

test "engine read: a store that refuses a Bloom filter is an error that names the file" {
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

test "engine read: a Bloom filter that ends behind its file's pages is no filter, wherever its length is written" {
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
        const check = struct {
            fn run(alloc: std.mem.Allocator, name: []const u8, transport: ?*read.Transport, n_damaged: usize) !void {
                errdefer std.debug.print("{s}\n", .{name});
                // The first row group has 16, and none has 4001.
                for ([_][]const u8{ "id = 16", "id = 4001" }) |where| {
                    const sql = try std.fmt.allocPrint(alloc, "SELECT id FROM '{s}' WHERE {s}", .{ name, where });
                    const want = try answer(alloc, sql, .{ .workers = 1, .scan_all = true }, transport, null);
                    const got = try answer(alloc, sql, .{ .workers = 1 }, transport, null);
                    try t.expectEqualStrings(want.text, got.text);
                    try t.expectEqual(8 - n_damaged, got.by_bloom);
                }
            }
        }.run;
        try check(a, local, null, damaged);
        {
            var s3: @import("remote_tests.zig").Fixture = undefined;
            try s3.serve(local);
            defer s3.deinit();
            try check(a, "s3://bkt/obj", &s3.transport, damaged);
        }
        {
            var az: @import("azure_tests.zig").Fixture = undefined;
            try az.serve(local);
            defer az.deinit();
            try check(a, "az://ctr/obj", &az.transport, damaged);
        }
    }
}

test "engine read: Bloom filters are asked in little memory, however many columns and row groups there are" {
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
            chunk.meta_data.?.leaf = .of(chunks.items.len);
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

test "engine read: a long list of values takes no memory before it is clear that Bloom filters are asked for it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const C = @import("../contract.zig");
    const bloom = @import("bloom.zig");
    const metadata = @import("../../core/parquet/metadata.zig");
    const Footer = @import("footer.zig").Footer;
    const bytes = try @import("../../local_fs.zig").readFile(a, path);
    const meta = try @import("footer_tools.zig").whole(a, path);
    const foot: Footer = try .read(a, a, meta, try metadata.footerOf(bytes), bytes.len, &.{0}, .all, false);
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
        const got = try bloom.ask(a, scratch.allocator(), &.{&foot}, plan, &cuts, room, &from, null);
        try t.expect(!got.asked and got.files.len == 0);
    }
}

/// A store that takes long enough for a small file to be worth asking about. In the file's row group g the dictionary
/// of `cat` has "a-g", "m-g" and "z-g", and `cat` has no filter. There are 32 of them, the same eight over and over.
const Slow = struct {
    f: @import("remote_tests.zig").Fixture,
    meta: *const schema.FileMetaData,

    const url = "s3://bkt/obj";

    /// Older writers don't say that a chunk begins with a dictionary.
    fn serve(s: *Slow, a: std.mem.Allocator, says: bool) !void {
        const tools = @import("footer_tools.zig");
        try s.f.serve(path);
        s.f.transport.request = 4 << 10;
        s.meta = try tools.whole(a, path);
        const meta = @constCast(try tools.whole(a, path));
        if (!says) for (meta.row_groups.items) |rg| {
            const cm = &rg.columns.items[2].meta_data.?;
            cm.data_page_offset = cm.dictionary_page_offset.?;
            cm.dictionary_page_offset = null;
        };
        var groups: std.ArrayList(schema.RowGroup) = .empty;
        for (0..4) |_| try groups.appendSlice(a, meta.row_groups.items);
        meta.row_groups = groups;
        meta.num_rows *= 4;
        try s.f.server.serveBytes("obj", try tools.refooted(a, s.f.bytes, "", meta));
    }

    /// How many requests were for a dictionary alone, or for its header. And as bits which of the eight row groups
    /// were asked for more.
    const Asked = struct { dictionaries: usize = 0, more: u8 = 0 };

    fn asked(s: *const Slow) Asked {
        var all: Asked = .{};
        for (s.f.server.ranges.items) |range| {
            var at: usize = 0;
            for (s.meta.row_groups.items, 0..) |rg, g| {
                if (rg.columns.items[0].meta_data.?.data_page_offset <= range[1] - 1) at = g;
            }
            const cm = s.meta.row_groups.items[at].columns.items[2].meta_data.?;
            const from: usize = @intCast(cm.dictionary_page_offset.?);
            const to: usize = @intCast(cm.data_page_offset);
            const alone = range[0] == from and (range[1] == to or range[1] == from + 256);
            if (alone) all.dictionaries += 1 else all.more |= @as(u8, 1) << @intCast(at);
        }
        return all;
    }
};

test "engine read: of a row group that its dictionary rules out, a store is asked for that dictionary and nothing else" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]bool{ true, false }) |says| {
        var slow: Slow = undefined;
        try slow.serve(a, says);
        defer slow.f.deinit();
        const Search = struct { where: []const u8, dictionaries: usize, more: u8, ruled_out: ?usize = null };
        for ([_]Search{
            .{ .where = "cat = 'q-3'", .dictionaries = 32, .more = 0, .ruled_out = 32 },
            .{ .where = "cat = 'm-3'", .dictionaries = 32, .more = 1 << 3, .ruled_out = 28 },
            .{ .where = "cat IN ('q-1', 'm-3', 'z-5')", .dictionaries = 32, .more = 1 << 3 | 1 << 5, .ruled_out = 24 },
            // After eight that rule nothing out, no more are asked.
            .{
                .where = "cat IN ('m-0', 'm-1', 'm-2', 'm-3', 'm-4', 'm-5', 'm-6', 'm-7')",
                .dictionaries = 8,
                .more = 0xff,
                .ruled_out = 0,
            },
            .{ .where = "cat = 'm-3' OR x = 1", .dictionaries = 0, .more = 0xff },
            // Filters come first, and leave the first of the eight.
            .{ .where = "id = 16 AND cat = 'm-3'", .dictionaries = 4, .more = 0, .ruled_out = 4 },
            .{ .where = "cat = 'm-3' ORDER BY id, s, x LIMIT 3", .dictionaries = 32, .more = 1 << 3 },
            // A LIMIT may need no more than the first row group. If it does, the others are asked.
            .{ .where = "cat = 'm-0' LIMIT 3", .dictionaries = 0, .more = 1 },
            .{ .where = "cat = 'm-3' LIMIT 3", .dictionaries = 31, .more = 1 | 1 << 3 },
            .{ .where = "cat = 'q-3' LIMIT 3", .dictionaries = 31, .more = 1 },
        }) |case| for ([_]usize{ 1, 8 }) |workers| {
            const small = std.mem.startsWith(u8, case.where, "id"); // four row groups are left
            slow.f.transport.request = if (small) 1 else 4 << 10;
            const sql = try std.fmt.allocPrint(a, "SELECT * FROM '" ++ Slow.url ++ "' WHERE {s}", .{case.where});
            errdefer std.debug.print("{s}, {d} workers, {}\n", .{ sql, workers, says });
            const want = try answer(a, sql, .{ .workers = 1, .scan_all = true }, &slow.f.transport, null);
            var ranges: [400][2]usize = undefined;
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true }, &slow.f.transport, null);
            defer q.deinit();
            slow.f.server.ranges = .initBuffer(&ranges);
            var out: std.Io.Writer.Allocating = .init(a);
            var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
            const summary = (try q.runInto(t.allocator, sink.sink(), true)).summary;
            if (std.mem.indexOf(u8, case.where, "LIMIT") != null or workers == 1) {
                try t.expectEqualStrings(want.text, out.written());
            } else try t.expectEqual(want.text.len, out.written().len);
            if (small) continue; // the filters are among the requests
            const asked = slow.asked();
            try t.expectEqual(if (says) case.dictionaries else 2 * case.dictionaries, asked.dictionaries);
            try t.expectEqual(case.more, asked.more);
            if (case.ruled_out) |n| try t.expectEqual(n, summary.dict_pruned);
        };
    }
}

test "engine read: dictionaries are asked in little memory too, but not where they are much of what they may spare" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var slow: Slow = undefined;
    try slow.serve(a, true);
    defer slow.f.deinit();
    const Way = struct {
        request: usize = 4 << 10,
        memory: usize = 1 << 30,
        columns: []const u8 = "*",
        dictionaries: usize,
    };
    for ([_]Way{
        .{ .dictionaries = 32 },
        .{ .memory = 16 << 20, .dictionaries = 32 },
        // All of it comes in the time that a few requests take.
        .{ .request = 2 << 20, .dictionaries = 0 },
        // Their pages are more than an eighth of this column.
        .{ .request = 1, .columns = "cat", .dictionaries = 0 },
    }) |way| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '" ++ Slow.url ++ "' WHERE cat = 'q-3'", .{way.columns});
        errdefer std.debug.print("{s}, {any}\n", .{ sql, way });
        slow.f.transport.request = way.request;
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 2, .memory = way.memory }, &slow.f.transport, null);
        defer q.deinit();
        var ranges: [400][2]usize = undefined;
        slow.f.server.ranges = .initBuffer(&ranges);
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqualStrings("", out.written());
        try t.expectEqual(way.dictionaries, slow.asked().dictionaries);
    }
}

test "engine read: a dictionary that a store sends doesn't speak for values in plain pages" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // `k` is even. In the first row group its later values are in plain pages, in the second all are in the dictionary.
    const mixed = "ci/fixtures/parquet/dictionary_fallback.parquet";
    var f: @import("remote_tests.zig").Fixture = undefined;
    try f.serve(mixed);
    defer f.deinit();
    f.transport.request = 1;
    const second = (try @import("footer_tools.zig").whole(a, mixed)).row_groups.items[1].columns.items;
    const start = second[0].meta_data.?.dictionary_page_offset orelse second[0].meta_data.?.data_page_offset;
    const k = second[1].meta_data.?;
    const dictionary = [2]usize{ @intCast(k.dictionary_page_offset.?), @intCast(k.data_page_offset) };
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
        var ranges: [100][2]usize = undefined;
        f.server.ranges = .initBuffer(&ranges);
        try t.expectEqualStrings(want.text, (try answer(a, sql, .{ .workers = 1 }, &f.transport, null)).text);
        // Nothing else of the second row group is asked for then, and the first one's dictionary never by itself.
        var alone: usize = 0;
        for (f.server.ranges.items) |range| {
            if (range[0] >= dictionary[0] + @as(usize, @intCast(k.total_compressed_size))) continue; // the footer
            if (std.meta.eql(range, dictionary)) alone += 1 else if (case[1] == 1) try t.expect(range[1] <= start);
        }
        try t.expectEqual(case[1], alone);
    }
}

test "engine read: dictionaries give all memory back, and once the file changed they spare nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const C = @import("../contract.zig");
    var slow: Slow = undefined;
    try slow.serve(a, true);
    const f = &slow.f;
    defer f.deinit();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, Slow.url);
    var plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{ .of(0), .of(1), .of(2), .of(3) },
        .window = .{ .segments = 4, .jobs = 2, .bytes = 64 << 20 },
    };
    const wanted: C.Plain = .{ .bytes = &.{"m-3"} };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(2), .set = .{ .keys = wanted }, .keep_null = false } }};
    const none = @import("tiles_tests.zig").none;
    var after: usize = 0;
    while (true) : (after += 1) {
        var short = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = after });
        _ = counts.take(.ruled_out_by_dictionary);
        const lease: C.Lease = .{ .allocator = short.allocator(), .bytes = 64 << 20 };
        const r = read.open(&f.transport, lease, src, plan, 1, &cuts, none, .{}) catch |err| {
            try t.expectEqual(error.OutOfMemory, err);
            continue;
        };
        r.close();
        r.deinit();
        try t.expect(!short.has_induced_failure);
        try t.expectEqual(28, counts.take(.ruled_out_by_dictionary));
        break;
    }
    try t.expect(after > 20);
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    try f.server.serveVersion("obj", f.bytes, "another");
    const r = try read.open(&f.transport, lease, src, plan, 1, &cuts, none, .{});
    defer r.deinit();
    defer r.close();
    try t.expectEqual(0, counts.take(.ruled_out_by_dictionary));
    try t.expect(try r.segment(0, 0));
    try t.expectError(error.SourceChanged, r.nextTile(0, .{}));
    // No more than a 32nd of the window is for one of them.
    try slow.f.server.serveVersion("obj", f.bytes, "another");
    plan.window.bytes = 1 << 10;
    const before = f.server.gets;
    const narrow = try read.open(&f.transport, lease, src, plan, 1, &cuts, none, .{});
    defer narrow.deinit();
    defer narrow.close();
    try t.expectEqual(before, f.server.gets);
}

fn writeUbigintParquet(a: std.mem.Allocator, with_bloom: bool) ![]const u8 {
    const C = @import("../contract.zig");
    const ParquetSink = @import("../output/parquet.zig").ParquetSink;
    const out = try ParquetSink.init(a, &.{
        .{ .name = "id", .meaning = C.Meaning.uint64, .nullable = false },
        .{ .name = "pad", .meaning = .text, .nullable = false },
    }, null);
    defer out.deinit();
    out.options.cuts.rows = 64;
    out.options.dictionary_bloom = with_bloom;
    out.options.bloom_fpp = if (with_bloom) &.{ 0.001, null } else &.{};
    const sink = out.sink();
    const high: i128 = @as(i128, 1) << 63;
    const max_u64: i128 = std.math.maxInt(u64);
    var pads: [64]C.Text = undefined;
    for (&pads, 0..) |*p, i| {
        const buf = try a.alloc(u8, 256);
        @memset(buf, @intCast('a' + (i % 26)));
        _ = std.fmt.bufPrint(buf[0..8], "{d:0>8}", .{i}) catch unreachable;
        p.* = buf;
    }
    // Four row groups of 64 rows each; group 0 holds 0, 2^63 and 2^64-1 while groups 1..3 hold neighbours.
    for (0..4) |g| {
        var ids: [64]i128 = undefined;
        const base: i128 = @intCast(g);
        const vals = [4]i128{ base, 10 + base, high + base, max_u64 - base };
        for (&ids, 0..) |*v, i| v.* = vals[i % vals.len];
        try sink.write(sink.ctx, .{ .tile = .{
            .len = 64,
            .columns = &.{
                .{ .data = .{ .wide = &ids } },
                .{ .data = .{ .bytes = &pads } },
            },
        } });
    }
    try sink.commit(sink.ctx);
    return a.dupe(u8, out.committed);
}

test "engine read: UBIGINT Bloom filters and remote dictionaries prune values across 0, 2^63 and 2^64-1" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const C = @import("../contract.zig");
    const bloom = @import("bloom.zig");
    const metadata = @import("../../core/parquet/metadata.zig");
    const Footer = @import("footer.zig").Footer;
    const tools = @import("footer_tools.zig");

    const bloom_logical = try writeUbigintParquet(a, true);
    const dict_logical = try writeUbigintParquet(a, false);
    // Drop statistics and switch to converted_type UINT_64 alone so Bloom/dictionary pruning must decide 0 and 2^64-1.
    const stripToConverted = struct {
        fn make(alloc: std.mem.Allocator, raw: []const u8) ![]const u8 {
            var meta = try metadata.open(alloc, raw);
            meta.schema.items[1].logical_type = null;
            meta.schema.items[1].converted_type = .UINT_64;
            for (meta.row_groups.items) |*rg| rg.columns.items[0].meta_data.?.statistics = null;
            return tools.refooted(alloc, raw, "", &meta);
        }
    }.make;
    const bloom_converted = try stripToConverted(a, bloom_logical);
    const dict_converted = try stripToConverted(a, dict_logical);

    // Out-of-range wide keys must neither ask filters nor drop any row group.
    {
        const meta = try a.create(schema.FileMetaData);
        meta.* = try metadata.open(a, bloom_logical);
        const foot: Footer = try .read(
            a,
            a,
            meta,
            try metadata.footerOf(bloom_logical),
            bloom_logical.len,
            &.{0},
            .all,
            false,
        );
        try t.expect(foot.kept.hasBloom(0));
        const cuts = [_]C.Cut{.{ .column = .{
            .id = .of(0),
            .set = .{ .keys = .{ .wide = &.{ -1, @as(i128, 1) << 64 } } },
            .keep_null = false,
            .stored_keys = true,
        } }};
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)}, .cuts = &cuts };
        var from: bloom.Local = .{ .files = &.{bloom_logical} };
        const got = try bloom.ask(a, t.allocator, &.{&foot}, plan, &cuts, 1 << 30, &from, null);
        try t.expect(!got.asked and got.files.len == 0);
    }

    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ub.parquet", .data = bloom_converted });
    const local_bloom = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ub.parquet", .{tmp.sub_path});

    var f: @import("remote_tests.zig").Fixture = undefined;
    try f.serve(path);
    defer f.deinit();
    f.transport.request = 1;
    try f.server.serveBytes("bloom-logical", bloom_logical);
    try f.server.serveBytes("bloom-converted", bloom_converted);
    try f.server.serveBytes("dict-converted", dict_converted);

    const Check = struct { where: []const u8, spared: u64, rows: usize };
    const checks = [_]Check{
        .{ .where = "id = 0", .spared = 3, .rows = 16 },
        .{ .where = "id = 9223372036854775808", .spared = 3, .rows = 16 },
        .{ .where = "id = 18446744073709551615", .spared = 3, .rows = 16 },
        .{ .where = "id = 9223372036854775807", .spared = 4, .rows = 0 },
        .{ .where = "id = 18446744073709551610", .spared = 4, .rows = 0 },
        .{ .where = "id IN (0, 9223372036854775808, 18446744073709551615)", .spared = 3, .rows = 48 },
        .{ .where = "id IN (99, 9223372036854775807, 18446744073709551610)", .spared = 4, .rows = 0 },
    };

    // Bloom filters: local mapped file and remote S3 (converted UINT_64 without stats, and logical UINT_64 with stats).
    for (checks) |c| {
        for ([_]struct { []const u8, ?*read.Transport }{
            .{ local_bloom, null },
            .{ "s3://bkt/bloom-converted", &f.transport },
        }) |place| {
            const sql = try std.fmt.allocPrint(a, "SELECT id, pad FROM '{s}' WHERE {s}", .{ place[0], c.where });
            errdefer std.debug.print("{s}\n", .{sql});
            const scan = try answer(a, sql, .{ .workers = 1, .scan_all = true }, place[1], null);
            const got = try answer(a, sql, .{ .workers = 1 }, place[1], null);
            try t.expectEqualStrings(scan.text, got.text);
            try t.expectEqual(c.rows, std.mem.count(u8, got.text, "\n"));
            try t.expectEqual(0, scan.by_bloom);
            try t.expectEqual(0, scan.said);
            try t.expectEqual(c.spared, got.by_bloom);
            try t.expectEqual(c.spared, got.said);
        }
        // With stats intact (logical INTEGER(64, false)), answers stay exact and interior misses still Bloom-prune.
        const sql_log = try std.fmt.allocPrint(a, "SELECT id FROM 's3://bkt/bloom-logical' WHERE {s}", .{c.where});
        const scan_log = try answer(a, sql_log, .{ .workers = 1, .scan_all = true }, &f.transport, null);
        const got_log = try answer(a, sql_log, .{ .workers = 1 }, &f.transport, null);
        try t.expectEqualStrings(scan_log.text, got_log.text);
        try t.expectEqual(c.rows, std.mem.count(u8, got_log.text, "\n"));
        try t.expectEqual(0, scan_log.by_bloom);
        if (std.mem.eql(u8, c.where, "id = 9223372036854775808")) try t.expectEqual(3, got_log.by_bloom);
        if (std.mem.eql(u8, c.where, "id = 9223372036854775807")) try t.expectEqual(4, got_log.by_bloom);

        // Remote dictionary pruning on a file without Bloom filters; --scan-all asks no dictionary.
        const sql_dict = try std.fmt.allocPrint(
            a,
            "SELECT id, pad FROM 's3://bkt/dict-converted' WHERE {s}",
            .{c.where},
        );
        var q_scan: query.Query = undefined;
        try q_scan.init(t.allocator, sql_dict, .{ .workers = 1, .scan_all = true }, &f.transport, null);
        defer q_scan.deinit();
        var out_scan: std.Io.Writer.Allocating = .init(a);
        var sink_scan: query.jsonl.Sink = .init(q_scan.schema(), &out_scan.writer, null);
        const bytes_before_scan = f.server.get_bytes;
        const sum_scan = (try q_scan.runInto(t.allocator, sink_scan.sink(), true)).summary;
        const scan_bytes = f.server.get_bytes - bytes_before_scan;

        var q_dict: query.Query = undefined;
        try q_dict.init(t.allocator, sql_dict, .{ .workers = 1 }, &f.transport, null);
        defer q_dict.deinit();
        var out_dict: std.Io.Writer.Allocating = .init(a);
        var sink_dict: query.jsonl.Sink = .init(q_dict.schema(), &out_dict.writer, null);
        const bytes_before_dict = f.server.get_bytes;
        const sum_dict = (try q_dict.runInto(t.allocator, sink_dict.sink(), true)).summary;
        const dict_bytes = f.server.get_bytes - bytes_before_dict;

        try t.expectEqualStrings(out_scan.written(), out_dict.written());
        try t.expectEqual(c.rows, std.mem.count(u8, out_dict.written(), "\n"));
        try t.expectEqual(0, sum_scan.bloom_pruned);
        try t.expectEqual(0, sum_scan.dict_pruned);
        try t.expectEqual(0, sum_dict.bloom_pruned);
        try t.expectEqual(c.spared, sum_dict.dict_pruned);
        try t.expect(dict_bytes < scan_bytes);
    }
}

/// Four row groups, and `s` has the same three texts in each, with the group's number behind them. Their bounds are
/// those of an order that knows no letter case: as bytes, `B` comes before both.
fn writeOrdered(a: std.mem.Allocator, with_bloom: bool, orders: ?[]const i16) ![]const u8 {
    const C = @import("../contract.zig");
    const out = try @import("../output/parquet.zig").ParquetSink.init(a, &.{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "s", .meaning = .text },
        .{ .name = "pad", .meaning = .text },
    }, null);
    defer out.deinit();
    out.options.cuts.rows = 64;
    out.options.dictionary_bloom = with_bloom;
    out.options.bloom_fpp = if (with_bloom) &.{ 0.001, 0.001, null } else &.{};
    const sink = out.sink();
    for (0..4) |g| {
        var ids: [64]i64 = undefined;
        var texts: [64]C.Text = undefined;
        var pads: [64]C.Text = undefined;
        for (&ids, &texts, &pads, 0..) |*id, *text, *pad, i| {
            id.* = @intCast(g * 64 + i);
            text.* = try std.fmt.allocPrint(a, "{c}{d}", .{ "aBc"[i % 3], g });
            const long = try a.alloc(u8, 256);
            @memset(long, @intCast('a' + i % 26));
            _ = try std.fmt.bufPrint(long, "{d:0>8}", .{id.*});
            pad.* = long;
        }
        try sink.write(sink.ctx, .{ .tile = .{ .len = 64, .columns = &.{
            .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &texts } }, .{ .data = .{ .bytes = &pads } },
        } } });
    }
    try sink.commit(sink.ctx);
    var meta = try @import("../../core/parquet/metadata.zig").open(a, out.committed);
    for (meta.row_groups.items) |*rg| {
        const chunk = &rg.columns.items[1];
        chunk.meta_data.?.statistics = .{ .min_value = "a", .max_value = "d", .null_count = 0 };
        chunk.column_index_offset = null;
        chunk.column_index_length = null;
    }
    meta.column_orders = if (orders) |all| .fromOwnedSlice(try a.dupe(i16, all)) else null;
    return @import("footer_tools.zig").refooted(a, out.committed, "", &meta);
}

test "engine read: filters and dictionaries judge a column's bounds by its own order" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var f: @import("remote_tests.zig").Fixture = undefined;
    try f.serve(path);
    defer f.deinit();
    f.transport.request = 1;
    const Ordered = struct { orders: ?[]const i16, readable: bool };
    for ([_]Ordered{
        // Unknown, empty, not there: nothing may be ruled out by the bounds of `s`.
        .{ .orders = &.{ 1, 99, 1 }, .readable = false },
        .{ .orders = &.{ 1, 0, 1 }, .readable = false },
        .{ .orders = &.{1}, .readable = false },
        .{ .orders = &.{}, .readable = false },
        // What another column has doesn't matter: these bounds say that there is no `B`.
        .{ .orders = &.{ 99, 1, 99 }, .readable = true },
        .{ .orders = &.{ 0, 1 }, .readable = true },
        .{ .orders = &.{ 1, 1, 1 }, .readable = true },
        .{ .orders = null, .readable = true },
    }, 0..) |case, n| for ([_]bool{ true, false }) |with_bloom| {
        const name = try std.fmt.allocPrint(a, "{d}-{}", .{ n, with_bloom });
        const bytes = try writeOrdered(a, with_bloom, case.orders);
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = bytes });
        try f.server.serveBytes(name, bytes);
        for ([_]struct { []const u8, ?*read.Transport }{
            .{ try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/{s}", .{ tmp.sub_path, name }), null },
            .{ try std.fmt.allocPrint(a, "s3://bkt/{s}", .{name}), &f.transport },
        }) |place| for ([_][]const u8{ "s = 'B2'", "s = 'B2' AND id = 129", "s IN ('B2', 'B9')" }) |where| {
            const sql = try std.fmt.allocPrint(a, "SELECT id, s, pad FROM '{s}' WHERE {s}", .{ place[0], where });
            errdefer std.debug.print("{s}\n", .{sql});
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 1 }, place[1], null);
            defer q.deinit();
            var out: std.Io.Writer.Allocating = .init(a);
            var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
            const said = (try q.runInto(t.allocator, sink.sink(), true)).summary;
            const all = try answer(a, sql, .{ .workers = 1, .scan_all = true }, place[1], null);
            try t.expect(std.mem.indexOf(u8, all.text, "B2") != null);
            if (case.readable) {
                try t.expectEqualStrings("", out.written());
                try t.expectEqual(0, said.bloom_pruned + said.dict_pruned);
                continue;
            }
            try t.expectEqualStrings(all.text, out.written());
            // The bounds of `id`, where they have an order, leave one row group and nothing to spare.
            const by_id = std.mem.indexOf(u8, where, "id") != null and case.orders.?.len > 0;
            const spared: u64 = if (by_id) 0 else 3;
            try t.expectEqual(if (with_bloom) spared else 0, said.bloom_pruned);
            if (place[1] != null and !with_bloom) try t.expectEqual(spared, said.dict_pruned);
        };
    };
}
