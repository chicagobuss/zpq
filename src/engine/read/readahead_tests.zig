//! Files that aren't in memory: what the kernel is told of, and that the answers stay the same.
const std = @import("std");
const t = std.testing;
const query = @import("../query.zig");
const counts = @import("counts.zig");
const Coming = @import("readahead.zig");
const csv = @import("csv.zig");
const split = @import("split.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const thrift = @import("../../core/thrift.zig");
const fs = @import("host.zig").Fs;
const test_skip = @import("../../test_skip.zig");

fn answer(a: std.mem.Allocator, sql: []const u8, workers: usize) ![]const u8 {
    return answerWith(a, sql, .{ .workers = workers });
}

fn answerWith(a: std.mem.Allocator, sql: []const u8, settings: @import("../choose.zig").Settings) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

/// Not all files leave memory when they are asked to: those of a tmpfs are nowhere else. And of one that was mapped until
/// just now most pages may stay at first.
fn leaveMemory(path: []const u8) !bool {
    const linux = std.os.linux;
    const m = try fs.mapFile(path);
    defer m.unmap();
    const fd = m.fd orelse return false;
    if (linux.errno(linux.fsync(fd)) != .SUCCESS) return false;
    const pages = try t.allocator.alloc(u8, std.math.divCeil(usize, m.bytes.len, std.heap.pageSize()) catch unreachable);
    defer t.allocator.free(pages);
    for (0..100) |_| {
        _ = linux.fadvise(fd, 0, 0, linux.POSIX_FADV.DONTNEED);
        if (linux.errno(linux.mincore(@constCast(m.bytes.ptr), m.bytes.len, pages.ptr)) != .SUCCESS) return false;
        const some = for (pages) |one| {
            if (one & 1 != 0) break true;
        } else false;
        if (!some) return true;
        std.Io.Threaded.global_single_threaded.io().sleep(.fromMilliseconds(5), .awake) catch {};
    }
    return false;
}

/// Opening a file touches its first bytes and its footer. Around those the kernel reads more than what is asked for, on
/// some disks megabytes. So here the rows are far away from both, and row groups `between` from each other.
fn writeApart(io: std.Io, a: std.mem.Allocator, from: []const u8, dir: std.Io.Dir, name: []const u8, between: usize) !void {
    const apart = 64 << 20;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, from, a, .limited(16 << 20));
    const meta = try metadata.open(a, bytes);
    const file = try dir.createFile(io, name, .{});
    defer file.close(io);
    const all = apart + between * meta.row_groups.items.len;
    // The indexes stay together, behind all rows.
    try file.writePositionalAll(io, bytes[4..], 4 + all);
    for (meta.row_groups.items, 0..) |*rg, i| for (rg.columns.items) |*chunk| {
        const cm = &chunk.meta_data.?;
        const away: i64 = @intCast(apart + between * i);
        const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        try file.writePositionalAll(io, bytes[start..][0..@intCast(cm.total_compressed_size)], start + @as(usize, @intCast(away)));
        chunk.file_offset += away;
        cm.data_page_offset += away;
        if (cm.dictionary_page_offset) |*offset| offset.* += away;
        for ([_]*?i64{ &cm.bloom_filter_offset, &chunk.column_index_offset, &chunk.offset_index_offset }) |at|
            if (at.*) |*offset| {
                offset.* += @intCast(all);
            };
    };
    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    var ending: [8]u8 = "0000PAR1".*;
    std.mem.writeInt(u32, ending[0..4], @intCast(footer.bytes().len), .little);
    try file.writePositionalAll(io, "PAR1", 0);
    try file.writePositionalAll(io, footer.bytes(), bytes.len + all + apart);
    try file.writePositionalAll(io, &ending, bytes.len + all + apart + footer.bytes().len);
}

test "engine read: the kernel is told of chunks that aren't in memory, and of none that nobody may want" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "madvise and mincore residency");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const from = "ci/fixtures/parquet/filtered_records_indexed.parquet";
    try writeApart(io, a, from, tmp.dir, "x.parquet", 0);
    const path = try tmp.dir.realPathFileAlloc(io, "x.parquet", a);
    if (!try leaveMemory(path)) return error.SkipZigTest;
    // 16 row groups. The conditions are such that no footer and no dictionary settles them.
    const Case = struct { sql: []const u8, least: usize, most: usize };
    for ([_]Case{
        .{ .sql = "SELECT sum(f) AS s FROM '{s}'", .least = 1, .most = 16 },
        .{ .sql = "SELECT count(k) AS n, max(b) AS b FROM '{s}' WHERE f % 7 >= 0", .least = 2, .most = 48 },
        // Only the filter's column.
        .{ .sql = "SELECT count(k) AS n, max(b) AS b FROM '{s}' WHERE f % 7 = 9", .least = 1, .most = 16 },
    }) |case| for ([_]usize{ 1, 3 }) |workers| {
        errdefer std.debug.print("{s}, {d} workers\n", .{ case.sql, workers });
        const sql = try std.mem.replaceOwned(u8, a, case.sql, "{s}", path);
        const want = try answer(a, try std.mem.replaceOwned(u8, a, case.sql, "{s}", from), workers);
        try t.expectEqualStrings(want, try answer(a, sql, workers));
        _ = counts.take(.told_ahead);
        // It is in memory now.
        try t.expectEqualStrings(want, try answer(a, sql, workers));
        try t.expectEqual(0, counts.take(.told_ahead));
        try t.expect(try leaveMemory(path));
        try t.expectEqualStrings(want, try answer(a, sql, workers));
        const told = counts.take(.told_ahead);
        errdefer std.debug.print("told of {d} chunks\n", .{told});
        try t.expect(told >= case.least and told <= case.most);
    };

    // A chunk that has to wait for room, and then gets it for one page after the other, is one chunk.
    const page = std.heap.pageSize();
    if (page != 4 << 10 or !try leaveMemory(path)) return;
    const file = try fs.mapFile(path);
    defer file.unmap();
    var c: Coming = try .init(a, 6, 1);
    c.disk.store(1 << 32 | 1, .monotonic); // a page at once, and one that waits
    _ = c.begin(0);
    const look = c.look().?;
    defer look.done();
    const middle = std.mem.alignBackward(usize, file.bytes.len / 2, page);
    const spans = [_]@import("parquet.zig").Span{.{ .start = middle + 1, .len = 2 * page, .decides = true }};
    _ = counts.take(.told_ahead);
    for ([_]struct { usize, bool, usize }{
        .{ page, false, 0 },
        .{ page, false, 0 },
        .{ 0, false, 1 },
        .{ page, false, 0 },
        .{ 0, false, 0 },
        .{ 0, true, 0 },
    }, 0..) |step, i| {
        errdefer std.debug.print("look {d}\n", .{i});
        const waiting, const all, const counted = step;
        c.ahead.store(waiting, .monotonic);
        try t.expectEqual(all, look.tell(file, &spans));
        try t.expectEqual(counted, counts.take(.told_ahead));
    }
    // Nor is one that was told of and hasn't come yet when its row group begins. Each is at a place that nobody has read.
    for ([_]bool{ true, false }, [_]usize{ 4 << 20, 8 << 20 }) |again, away| {
        const other = [_]@TypeOf(spans[0]){.{ .start = middle + away, .len = page, .decides = true }};
        const n: usize = if (again) 4 else 5;
        try t.expect(c.now(n, file, &other, .deciding, again));
        try t.expectEqual(@intFromBool(!again), counts.take(.told_ahead));
        // Once is enough, whoever comes next.
        _ = counts.take(.bytes_told);
        try t.expect(c.now(n, file, &other, .deciding, again));
        try t.expectEqual(0, counts.take(.bytes_told));
    }
}

test "engine read: a dictionary that rules out a row group is all that is read of it" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "madvise and mincore residency");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Six row groups. Their footers all allow every value from 0 to 99,999, and each has a tenth of those. The
    // dictionaries are about a quarter of their chunks.
    const c = @import("../contract.zig");
    const writes = @import("../query.zig").parquet;
    const n = 120_000;
    const tile = c.Lease.most_rows;
    const keys = try a.alloc(i64, n);
    const others = try a.alloc(i64, n);
    const ps = try writes.ParquetSink.init(a, &.{ .{ .name = "k", .meaning = .int64 }, .{ .name = "v", .meaning = .int64 } }, null);
    defer ps.deinit();
    ps.options.cuts = .{ .rows = n };
    const out = ps.sink();
    var prng: std.Random.DefaultPrng = .init(3);
    for (0..6) |group| {
        for (keys, others, 0..) |*key, *other, i| {
            const some = prng.random().uintLessThan(usize, 9_990) * 10 + group + 1;
            key.* = @intCast(if (i < 2) 99_999 * i else some);
            other.* = prng.random().int(i64);
        }
        var from: usize = 0;
        while (from < n) : (from += tile) {
            const to = @min(n, from + tile);
            try out.write(out.ctx, .{ .tile = .{ .len = to - from, .columns = &.{ .{ .data = .{ .int = keys[from..to] } }, .{ .data = .{ .int = others[from..to] } } } } });
        }
    }
    try out.commit(out.ctx);
    try tmp.dir.writeFile(io, .{ .sub_path = "near.parquet", .data = ps.committed });
    try writeApart(io, a, try tmp.dir.realPathFileAlloc(io, "near.parquet", a), tmp.dir, "k.parquet", 8 << 20);
    const path = try tmp.dir.realPathFileAlloc(io, "k.parquet", a);
    if (!try leaveMemory(path)) return error.SkipZigTest;
    for ([_]usize{ 1, 3 }) |workers| {
        var told: [2]usize = undefined;
        // One row group has some of the first, and all have some of the second. No Bloom filter knows of a range.
        for (&told, [_][]const u8{ "k BETWEEN 16 AND 19", "k BETWEEN 15 AND 99999" }) |*bytes, where| {
            const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(v) AS s FROM '{s}' WHERE {s}", .{ path, where });
            const want = try answer(a, sql, workers);
            try t.expect(try leaveMemory(path));
            _ = counts.take(.bytes_told);
            try t.expectEqualStrings(want, try answer(a, sql, workers));
            bytes.* = counts.take(.bytes_told);
        }
        errdefer std.debug.print("{d} workers, {d} and {d} bytes\n", .{ workers, told[0], told[1] });
        // A sixth of the file, and the dictionaries of the other row groups.
        try t.expect(told[0] * 4 < told[1]);
    }
}

test "engine read: what the kernel was told of is given back, whoever comes first" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "madvise and mincore residency");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var c: Coming = try .init(arena.allocator(), 6, 2);
    try t.expect(!c.begin(0));
    const look = c.look().?;
    try t.expect(c.look() == null);
    // As many as have begun, and no more.
    try t.expectEqual(1, look.segment().?);
    look.pass();
    try t.expectEqual(null, look.segment());
    look.done();
    c.early[3].store(64 << 10, .monotonic);
    c.ahead.store(64 << 10, .monotonic);
    try t.expect(c.begin(3));
    try t.expectEqual(0, c.ahead.load(.monotonic));
    // The others are passed over, and four may be ahead.
    const later = c.look().?;
    defer later.done();
    try t.expectEqual(4, later.segment().?);
    try t.expectEqual(6, later.stop);
    c.promising = 5;
    later.done();
    try t.expectEqual(5, c.look().?.stop);
}

test "engine read: parts of a file that nobody reads any more leave the mapping, and can still be read" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "madvise and mincore residency");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const page = std.heap.pageSize();
    const bytes = try a.alloc(u8, 1000 * page + 7);
    for (bytes, 0..) |*b, i| b.* = @truncate(i / page + i);
    try tmp.dir.writeFile(io, .{ .sub_path = "x", .data = bytes });
    const file = try fs.mapFile(try tmp.dir.realPathFileAlloc(io, "x", a));
    defer file.unmap();
    try t.expectEqualSlices(u8, bytes, file.bytes);
    _ = counts.take(.dropped);
    // Two that are next to each other and one that is near, one far away that ends with the file, and one within a page.
    Coming.over(file, &.{
        .{ .start = 4, .len = page + 9 },
        .{ .start = page + 13, .len = 3 * page },
        .{ .start = 60 * page, .len = 5 * page },
        .{ .start = 400 * page + 1, .len = 5 },
        .{ .start = 990 * page, .len = 10 * page + 7 },
    });
    try t.expectEqual(2, counts.take(.dropped));
    try t.expectEqualSlices(u8, bytes, file.bytes);
    // What is before the first one stays, however near to the start of the file that is: here there is no whole page.
    Coming.over(file, &.{.{ .start = 2 * page + 1, .len = page }});
    Coming.over(file, &.{});
    try t.expectEqual(0, counts.take(.dropped));

    // The reader does it with the row groups it is through with.
    const from = "ci/fixtures/parquet/filtered_records_indexed.parquet";
    const all = "SELECT sum(f) AS s, max(b) AS b FROM '" ++ from ++ "'";
    const want = try answer(a, all, 1);
    try t.expect(counts.take(.dropped) > 0);
    try t.expectEqualStrings(want, try answer(a, all, 3));

    // And with the parts of a CSV file.
    var text: std.Io.Writer.Allocating = .init(a);
    try text.writer.writeAll("x,y\n");
    for (0..40_000) |i| try text.writer.print("{d},a{d}\n", .{ i, i % 1000 });
    try tmp.dir.writeFile(io, .{ .sub_path = "x.csv", .data = text.written() });
    const path = try tmp.dir.realPathFileAlloc(io, "x.csv", a);
    for ([_]usize{ 1, 3 }) |workers| {
        _ = counts.take(.dropped);
        const sums = try std.fmt.allocPrint(a, "SELECT sum(x) AS s, max(y) AS y FROM '{s}'", .{path});
        try t.expect(std.mem.indexOf(u8, try answer(a, sums, workers), "799980000") != null);
        try t.expect(counts.take(.dropped) > 1);
    }
}

test "engine read: the disk is asked for all page headers before the first of them is looked at" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "madvise and mincore residency");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Five row groups, large enough for somebody to look where to divide them. `k` has a dictionary and `v` has none.
    const c = @import("../contract.zig");
    const writes = @import("../query.zig").parquet;
    const tile = c.Lease.most_rows;
    const n = 4 * tile;
    const keys = try a.alloc(i64, n);
    const others = try a.alloc(i64, n);
    const ps = try writes.ParquetSink.init(a, &.{ .{ .name = "k", .meaning = .int64 }, .{ .name = "v", .meaning = .int64 } }, null);
    defer ps.deinit();
    ps.options.cuts = .{ .rows = n };
    const out = ps.sink();
    var prng: std.Random.DefaultPrng = .init(5);
    for (0..5) |_| {
        for (keys, others) |*key, *other| {
            key.* = @as(i64, prng.random().uintLessThan(u16, 900)) * 1_000_003;
            other.* = prng.random().int(i64);
        }
        for (0..4) |i| try out.write(out.ctx, .{ .tile = .{ .len = tile, .columns = &.{
            .{ .data = .{ .int = keys[i * tile ..][0..tile] } }, .{ .data = .{ .int = others[i * tile ..][0..tile] } },
        } } });
    }
    try out.commit(out.ctx);
    try tmp.dir.writeFile(io, .{ .sub_path = "near.parquet", .data = ps.committed });
    try writeApart(io, a, try tmp.dir.realPathFileAlloc(io, "near.parquet", a), tmp.dir, "h.parquet", 8 << 20);
    const path = try tmp.dir.realPathFileAlloc(io, "h.parquet", a);
    if (!try leaveMemory(path)) return error.SkipZigTest;
    const usual = split.tested;
    defer split.tested = usual;
    split.tested = 1 << 10;
    const sql = try std.fmt.allocPrint(a, "SELECT sum(k) AS a, sum(v % 1000) AS b FROM '{s}'", .{path});
    const set: @import("../choose.zig").Settings = .{ .workers = 4, .all_workers = true };
    const want = try answerWith(a, sql, set);
    _ = counts.take(.header_told);
    // In memory nobody is asked.
    try t.expectEqualStrings(want, try answerWith(a, sql, set));
    try t.expectEqual(0, counts.take(.header_told));
    try t.expect(try leaveMemory(path));
    try t.expectEqualStrings(want, try answerWith(a, sql, set));
    // For each row group the dictionary of `k`, the first page behind it, and the first page of `v`.
    try t.expectEqual(5 * 3, counts.take(.header_told));
}

test "engine read: rows that pass tell of the other chunks, in a large row group from the second tile on" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "madvise and mincore residency");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const c = @import("../contract.zig");
    const writes = @import("../query.zig").parquet;
    const tile = c.Lease.most_rows;
    // How many tiles the only row group has, and of how many chunks the kernel is told: that of `k`, and that of `v`.
    // Five rows pass in the first tile, and in another one.
    for ([_]usize{ 1, 20, 20 }, [_]usize{ 0, 0, 10 }, [_]usize{ 2, 1, 2 }) |tiles, other_tile, chunks| {
        const n = tiles * tile;
        const ps = try writes.ParquetSink.init(a, &.{ .{ .name = "k", .meaning = .int64 }, .{ .name = "v", .meaning = .int64 } }, null);
        defer ps.deinit();
        ps.options.cuts = .{ .rows = n };
        const out = ps.sink();
        var prng: std.Random.DefaultPrng = .init(7);
        const keys = try a.alloc(i64, tile);
        const others = try a.alloc(i64, tile);
        for (0..tiles) |nth| {
            for (keys, others, nth * tile..) |*key, *other, i| {
                key.* = if (i < 5 or i -% other_tile * tile < 5) 1 else @intCast(prng.random().int(u40) | 1 << 30);
                other.* = prng.random().int(i64);
            }
            try out.write(out.ctx, .{ .tile = .{ .len = tile, .columns = &.{ .{ .data = .{ .int = keys } }, .{ .data = .{ .int = others } } } } });
        }
        try out.commit(out.ctx);
        try tmp.dir.writeFile(io, .{ .sub_path = "near.parquet", .data = ps.committed });
        try writeApart(io, a, try tmp.dir.realPathFileAlloc(io, "near.parquet", a), tmp.dir, "p.parquet", 0);
        const path = try tmp.dir.realPathFileAlloc(io, "p.parquet", a);
        if (!try leaveMemory(path)) return error.SkipZigTest;
        const sql = try std.fmt.allocPrint(a, "SELECT sum(v % 1000) AS s FROM '{s}' WHERE k * 2 < 5", .{path});
        const want = try answer(a, sql, 1);
        try t.expect(try leaveMemory(path));
        _ = counts.take(.told_ahead);
        try t.expectEqualStrings(want, try answer(a, sql, 1));
        errdefer std.debug.print("{d} tiles\n", .{tiles});
        try t.expectEqual(chunks, counts.take(.told_ahead));
    }
}

test "engine read: a look at a CSV file tells the kernel of long parts that aren't in memory, and finds the same" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "madvise and mincore residency");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.Io.Threaded.global_single_threaded.io();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var text: std.Io.Writer.Allocating = .init(a);
    // Quotes too, so that somebody counts them in the parts of others.
    for (0..300_000) |i| try text.writer.print("{d},\"a\n,{d}\",{d}.25\n", .{ i, i % 7, i % 1000 });
    try tmp.dir.writeFile(io, .{ .sub_path = "x.csv", .data = text.written() });
    const path = try tmp.dir.realPathFileAlloc(io, "x.csv", a);
    const block = block: {
        const file = try fs.mapFile(path);
        defer file.unmap();
        var c: Coming = .{};
        var len: usize = 1;
        while (!c.pays(file, len)) len *= 2;
        try t.expect(!c.pays(file, len / 2));
        break :block len / 2;
    };
    var look: csv.Look = .{ .from = 0, .columns = 3 };
    const want = try csv.survey(a, t.allocator, text.written(), look);
    try t.expectEqual(300_000, rowsOf(want));
    for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ true, false }) |long| {
        look.part = if (long) block + 1 else block;
        look.workers = workers;
        look.file = null;
        const same = try csv.survey(a, t.allocator, text.written(), look);
        try t.expectEqual(300_000, rowsOf(same));
        const left = try leaveMemory(path);
        const file = try fs.mapFile(path);
        defer file.unmap();
        look.file = file;
        _ = counts.take(.told_ahead);
        try t.expectEqualDeep(same, try csv.survey(a, t.allocator, file.bytes, look));
        if (left and long) try t.expect(counts.take(.told_ahead) > 0);
        if (!long) try t.expectEqual(0, counts.take(.told_ahead));
        // Now it is in memory, and there is nothing to tell.
        _ = counts.take(.told_ahead);
        try t.expectEqualDeep(same, try csv.survey(a, t.allocator, file.bytes, look));
        try t.expectEqual(0, counts.take(.told_ahead));
    };
}

fn rowsOf(found: csv.Survey) usize {
    var rows: usize = 0;
    for (found.parts) |part| rows += part.rows;
    return rows;
}
