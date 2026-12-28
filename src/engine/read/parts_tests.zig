//! Row groups that come from afar in many parts, whole or page by page.
const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const ledger = @import("../../core/ledger.zig");
const read = @import("../read.zig");
const query = @import("../query.zig");
const Diag = @import("../../core/diag.zig").Diag;
const none = @import("tiles_tests.zig").none;
const Fixture = @import("remote_tests.zig").Fixture;
const Dump = @import("remote_tests.zig").Dump;
const parquet = @import("../output/parquet.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const thrift = @import("../../core/thrift.zig");

const url = "s3://bkt/obj";
/// One row group with two columns of 512 KB and 222 KB, in six and five pages of up to 129 KB, and their dictionaries.
const texts = "ci/fixtures/parquet/mixed_text_join.parquet";
/// 16 row groups of 26 KB. Three columns have 11 pages each, of 1 KB at most.
const groups = "ci/fixtures/parquet/filtered_records_seams.parquet";

fn everything(a: std.mem.Allocator, src: C.Source, window: C.Window) !C.ReadPlan {
    const columns = try a.alloc(C.ReadSlot, src.schema.len);
    for (columns, 0..) |*id, i| id.* = .of(i);
    return .{ .source = .of(0), .columns = columns, .window = window };
}

fn opened(f: *Fixture, src: C.Source, p: C.ReadPlan, rows: usize) !C.Reader {
    return openedIn(f, src, p, rows, 64 << 20);
}
fn openedIn(f: *Fixture, src: C.Source, p: C.ReadPlan, rows: usize, memory: usize) !C.Reader {
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = memory, .rows = rows };
    return read.open(&f.transport, lease, src, p, 1, &.{}, none, .{});
}

/// A file with two texts in each row, both of so many bytes. Each text is a page, and half of it takes no room as it is
/// stored. `rows` of them are in a row group.
fn longTexts(a: std.mem.Allocator, sizes: []const usize, rows: usize) ![]const u8 {
    const fields: C.Schema = &.{ .{ .name = "first", .meaning = .text }, .{ .name = "second", .meaning = .text } };
    const out = try parquet.ParquetSink.init(a, fields, null);
    out.options.cuts.rows = rows;
    const sink = out.sink();
    var random: std.Random.DefaultPrng = .init(7);
    for (sizes) |size| {
        var texts_of: [2]C.Text = undefined;
        for (&texts_of) |*text| {
            const own = try a.alloc(u8, size);
            @memset(own, 'x');
            for (own[0 .. size / 2]) |*char| char.* = random.random().intRangeAtMost(u8, ' ', '~');
            text.* = own;
        }
        try sink.write(sink.ctx, .{ .tile = .{ .len = 1, .columns = &.{
            .{ .data = .{ .bytes = texts_of[0..1] } },
            .{ .data = .{ .bytes = texts_of[1..2] } },
        } } });
    }
    try sink.commit(sink.ctx);
    return out.committed;
}

/// The answer to a query, or its error and in `diag` what is known about that.
fn asked(a: std.mem.Allocator, f: *Fixture, sql: []const u8, workers: usize, memory: usize, diag: *Diag) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .memory = memory, .all_workers = true }, &f.transport, diag);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

/// All rows, with so many pumps beside the one worker.
fn pumped(d: *Dump, a: std.mem.Allocator, f: *Fixture, src: C.Source, p: C.ReadPlan, n: usize) !void {
    const r = try opened(f, src, p, C.Lease.most_rows);
    defer r.deinit();
    var pumps: [16]std.Thread = undefined;
    var started: usize = 0;
    defer for (pumps[0..started]) |one| one.join();
    defer r.close();
    while (started < n) : (started += 1) pumps[started] = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
    var at: usize = 0;
    while (try r.segment(0, at)) : (at += 1) {
        var row: usize = 0;
        while (try r.nextTile(0, .{})) |next| {
            try d.add(a, next.offer.tile, row);
            row += next.offer.tile.len;
        }
    }
}

test "engine read: every value is in place however many parts a row group comes in, and nothing comes twice" {
    for ([_][]const u8{ texts, groups }, [_][2]usize{ .{ 90_000, 20_000 }, .{ 3_000, 900 } }) |path, parts| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var f: Fixture = undefined;
        try f.serve(path);
        defer f.deinit();
        const near = try read.describe(null, a, t.allocator, null, path);
        const far = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const want = try Dump.all(a, null, near, try everything(a, near, .{}));
        const at_once = try Dump.all(a, &f.transport, far, try everything(a, far, .{ .bytes = 64 << 20 }));
        try t.expectEqualStrings(want.text.items, at_once.text.items);
        // The last windows are smaller than a page, and so is what a column may have on its way.
        for ([_]usize{ 64 << 20, 400_000, 60_000, 9_000, 1 }) |bytes| for (parts) |part| {
            for ([_]usize{ 0, 1, 9 }) |pumps| {
                errdefer std.debug.print("{s}: {d} bytes, {d} in a part, {d} pumps\n", .{ path, bytes, part, pumps });
                const window: C.Window = .{ .bytes = bytes, .segments = 20, .jobs = @max(1, pumps), .part = part };
                const before = .{ f.server.gets, f.server.get_bytes };
                var got: Dump = .{};
                try pumped(&got, a, &f, far, try everything(a, far, window), pumps);
                try t.expectEqualStrings(want.text.items, got.text.items);
                const fetched = f.server.get_bytes - before[1];
                try t.expect(fetched <= f.bytes.len);
                // The last part of a range is almost twice as large at most.
                try t.expect(f.server.gets - before[0] > fetched / (2 * part));
            }
        };
    }
}

test "engine read: no more is on its way than the window has room for, however long the store takes" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Case = struct { path: []const u8, bytes: usize, part: usize, asked: u32, memory: usize = 64 << 20 };
    for ([_]Case{
        // A row group whole: as many parts of it as may be asked for at once.
        .{ .path = texts, .bytes = 64 << 20, .part = 20_000, .asked = 16 },
        // Two whole row groups have room, in five parts each: the last one is of 6 KB.
        .{ .path = groups, .bytes = 60_000, .part = 5_000, .asked = 10 },
        // But then there would be none for the tile of the first.
        .{ .path = groups, .bytes = 60_000, .part = 5_000, .asked = 5, .memory = 100_000 },
        // One has, page by page: of each column as much as its part of the window has room for.
        .{ .path = groups, .bytes = 20_000, .part = 2_000, .asked = 8 },
        // Pages that are larger than the window, but a tile fits beside two of each column.
        .{ .path = texts, .bytes = 100_000, .part = 20_000, .asked = 10 },
        // If it doesn't, each column begins with its share of the window.
        .{ .path = texts, .bytes = 100_000, .part = 20_000, .asked = 4, .memory = 1_000_000 },
    }) |case| {
        var f: Fixture = undefined;
        try f.serve(case.path);
        defer f.deinit();
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const p = try everything(a, src, .{ .bytes = case.bytes, .segments = 20, .jobs = 16, .part = case.part });
        f.server.hold_gets = true;
        const r = try openedIn(&f, src, p, C.Lease.most_rows, case.memory);
        defer r.deinit();
        try t.expect(try r.segment(0, 0));
        const Worker = struct {
            fn run(one: C.Reader, rows: *anyerror!usize) void {
                rows.* = if (one.nextTile(0, .{})) |next| next.?.offer.tile.len else |err| err;
            }
        };
        var rows: anyerror!usize = 0;
        const worker = try std.Thread.spawn(.{}, Worker.run, .{ r, &rows });
        var pumps: [16]std.Thread = undefined;
        var started: usize = 0;
        var joined = false;
        errdefer if (!joined) {
            f.server.release_gets.store(true, .release);
            r.close();
            worker.join();
            for (pumps[0..started]) |one| one.join();
        };
        for (&pumps) |*one| {
            one.* = try std.Thread.spawn(.{}, C.Reader.pump, .{r});
            started += 1;
        }
        // Wait until every expected in-flight part has arrived, then confirm no extra GET joins them.
        for (0..5000) |_| {
            if (f.server.gets_waiting.load(.acquire) >= case.asked) break;
            try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
        } else return error.TooFewAtOnce;
        try std.Io.sleep(t.io, .fromMilliseconds(30), .awake);
        const waiting = f.server.gets_waiting.load(.acquire);
        f.server.release_gets.store(true, .release);
        worker.join();
        r.close();
        for (pumps) |one| one.join();
        joined = true;
        errdefer std.debug.print("{any}: {d}\n", .{ case, waiting });
        try t.expect(try rows > 0);
        try t.expectEqual(case.asked, waiting);
    }
}

test "engine read: what came with the footer doesn't come again, also if a part begins before it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve(texts);
    defer f.deinit();
    const near = try read.describe(null, a, t.allocator, null, texts);
    const want = try Dump.all(a, null, near, try everything(a, near, .{}));
    for ([_]usize{ 8, 100_000, 300_000, 1 << 20 }) |tail| for ([_]usize{ 64 << 20, 60_000 }) |bytes| {
        errdefer std.debug.print("{d} bytes at the end, {d} in the window\n", .{ tail, bytes });
        f.transport.tail = tail;
        const before = f.server.get_bytes;
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const p = try everything(a, src, .{ .bytes = bytes, .segments = 20, .jobs = 4, .part = 200_000 });
        const got = try Dump.all(a, &f.transport, src, p);
        try t.expectEqualStrings(want.text.items, got.text.items);
        try t.expect(f.server.get_bytes - before <= f.bytes.len);
    };
}

test "engine read: row groups that all have room in the window come whole, however much memory there is beside it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const mb = 1 << 20;
    var f: Fixture = undefined;
    try f.serve(groups);
    defer f.deinit();
    // 12 MB in 24 pages. With more memory more row groups like that would have room, but there are no others.
    for ([_]usize{ 1, 2, 4 }) |count| {
        try f.server.serveBytes("obj", try longTexts(a, &@as([12]usize, @splat(mb)), 12 / count));
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const p = try everything(a, src, .{ .bytes = 16 * mb, .segments = 20, .jobs = 16, .part = mb / 2 });
        var whole: ?u64 = null;
        for ([_]usize{ 32 * mb, 64 * mb, 128 * mb, 512 * mb }) |memory| {
            errdefer std.debug.print("{d} row groups, {d} bytes\n", .{ count, memory });
            const before = f.server.gets;
            const r = try openedIn(&f, src, p, C.Lease.most_rows, memory);
            defer r.deinit();
            var rows: usize = 0;
            var at: usize = 0;
            while (try r.segment(0, at)) : (at += 1) while (try r.nextTile(0, .{})) |next| {
                rows += next.offer.tile.len;
            };
            try t.expectEqual(12, rows);
            const gets = f.server.gets - before;
            try t.expectEqual(whole orelse gets, gets);
            whole = gets;
        }
    }
}

test "engine read: a part that can't be had ends the read where its rows are due, and those before it still come" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ texts, groups }) |path| {
        var f: Fixture = undefined;
        try f.serve(path);
        defer f.deinit();
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const want = try Dump.all(a, &f.transport, src, try everything(a, src, .{ .bytes = 64 << 20 }));
        // Whole, and page by page.
        for ([_]usize{ 64 << 20, 60_000 }) |bytes| for ([_]usize{ 0, 1, 5 }) |pumps| for ([_]u32{ 0, 1, 7 }) |after| {
            errdefer std.debug.print("{s}: {d} bytes, {d} pumps, after {d}\n", .{ path, bytes, pumps, after });
            f.server.fail_status = 403;
            f.server.fail_code = "AccessDenied";
            f.server.fail = "GET /bkt/obj";
            f.server.fail_after_gets = f.server.gets + after;
            f.server.fails_left = 1000;
            defer f.server.fail = null;
            const part: usize = if (path.ptr == groups.ptr) 1_000 else 20_000;
            const p = try everything(a, src, .{ .bytes = bytes, .segments = 20, .jobs = @max(1, pumps), .part = part });
            var got: Dump = .{};
            try t.expectError(error.AccessDenied, pumped(&got, a, &f, src, p, pumps));
            try t.expect(got.text.items.len < want.text.items.len);
            try t.expectEqualStrings(want.text.items[0..got.text.items.len], got.text.items);
        };
    }
}

test "engine read: all parts are of the version whose footer was read" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve(texts);
    defer f.deinit();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    for ([_]usize{ 64 << 20, 60_000 }) |bytes| {
        const p = try everything(a, src, .{ .bytes = bytes, .segments = 20, .jobs = 4, .part = 20_000 });
        // The same length and the same bytes, so the version alone tells.
        try f.server.serveVersion("obj", f.bytes, "another");
        defer f.server.serveBytes("obj", f.bytes) catch unreachable;
        for ([_]usize{ 0, 3 }) |pumps| {
            var got: Dump = .{};
            try t.expectError(error.SourceChanged, pumped(&got, a, &f, src, p, pumps));
            try t.expectEqual(0, got.text.items.len);
        }
    }
}

test "engine read: without the memory to send for more a page is fetched when it is due" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ texts, groups }, [_]usize{ 60_000, 20_000 }, [_]usize{ 30_000, 2_000 }) |path, bytes, part| {
        var f: Fixture = undefined;
        try f.serve(path);
        defer f.deinit();
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const p = try everything(a, src, .{ .bytes = bytes, .segments = 20, .jobs = 4, .part = part });
        const want = try Dump.all(a, &f.transport, src, p);
        // One request for memory is refused, and all after it.
        var refused: usize = 0;
        var after: usize = 0;
        while (true) : (after += 1) {
            var short = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = after });
            var got: Dump = .{};
            const ran = got.one(a, &f.transport, .{ .allocator = short.allocator(), .bytes = 64 << 20 }, src, p);
            try t.expectEqualStrings(want.text.items[0..got.text.items.len], got.text.items);
            if (ran) |_| {
                try t.expectEqual(want.text.items.len, got.text.items.len);
                if (!short.has_induced_failure) break;
            } else |err| {
                try t.expectEqual(error.OutOfMemory, err);
                refused += 1;
            }
        }
        try t.expect(refused > 20);
        // A limit in bytes: whatever it is, the rows are right or the memory isn't enough, and all of it comes back.
        var enough: usize = 0;
        for (0..40) |n| {
            var budget: ledger.SharedBudget = .{ .limit = 50_000 * (n + 1) };
            var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
            var got: Dump = .{};
            const ran = got.one(a, &f.transport, .{ .allocator = charged.allocator(), .bytes = 64 << 20 }, src, p);
            try t.expectEqual(0, budget.used.load(.monotonic));
            if (ran) |_| {
                try t.expectEqualStrings(want.text.items, got.text.items);
                enough += 1;
            } else |err| try t.expectEqual(error.OutOfMemory, err);
        }
        try t.expect(enough > 0);
    }
}

test "engine read: what comes ahead of time leaves room for the page that is due, so nothing is fetched twice" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const mb = 1 << 20;
    var f: Fixture = undefined;
    try f.serve(groups);
    defer f.deinit();
    // Two of the large ones don't fit into the smaller windows, but the last one does beside another.
    const bytes = try longTexts(a, &.{ 3 * mb, 3 * mb, 3 * mb, 3 * mb, mb }, 1);
    try f.server.serveBytes("obj", bytes);
    const sql = "SELECT sum(length(first)) AS a, max(length(second)) AS b FROM '" ++ url ++ "'";
    for ([_]usize{ 12, 14, 16, 20, 28, 64, 1024 }) |limit| for ([_]usize{ 1, 8 }) |workers| {
        errdefer std.debug.print("{d} MiB, {d} workers\n", .{ limit, workers });
        const before = f.server.get_bytes;
        var diag: Diag = .{};
        try t.expectEqualStrings(
            "{\"a\":13631488,\"b\":3145728}\n",
            try asked(a, &f, sql, workers, limit * mb, &diag),
        );
        // The end of the file comes for the footer first, and a row group may be in it.
        try t.expect(f.server.get_bytes - before < bytes.len + 2 * mb);
    };
}

test "engine read: a worker is counted for the dictionaries that it keeps" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try @import("tiles_tests.zig").File.open(a, "duckdb_v2_dictionary.parquet");
    // The first column has a dictionary of 2,905 bytes, and is 4,442 bytes long as it is stored and 9,270 unpacked.
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)}, .window = .{} };
    const g = try f.group(a, p, 0);
    const more = g.held(p, 1000) - g.held(p, 0);
    const dictionary = 2_905 + 2 * (2_905 * 9_270 / 4_442);
    try t.expectEqual(9_270 + dictionary, g.held(p, 0));
    try t.expect(more > 0 and g.held(p, 1000) < g.decoded(p));
}

test "engine read: a page from afar that doesn't fit is named, with a limit that has room for it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const mb = 1 << 20;
    var f: Fixture = undefined;
    try f.serve(groups);
    defer f.deinit();
    const sql = "SELECT length(first) AS a, length(second) AS b FROM '" ++ url ++ "'";
    const row = "{\"a\":8388608,\"b\":8388608}\n";
    // A row group for each row, and one for all.
    for ([_]usize{ 1, 3 }) |rows| {
        try f.server.serveBytes("obj", try longTexts(a, &.{ 8 * mb, 8 * mb, 8 * mb }, rows));
        // There is no room for the first page as it is stored, for unpacking it, and for unpacking the other one too.
        for ([_]usize{ 3, 9, 20 }, [_][]const u8{ "first", "first", "second" }) |limit, column| {
            if (rows == 3 and limit == 20) continue; // copies of the first column may already be too much
            for ([_]usize{ 1, 8 }) |workers| {
                errdefer std.debug.print("{d} in a row group, {d} MiB, {d} workers\n", .{ rows, limit, workers });
                var diag: Diag = .{};
                try t.expectError(error.ExceededMemoryBudget, asked(a, &f, sql, workers, limit * mb, &diag));
                const page = diag.detail.memory.page orelse return error.NoPage;
                try t.expectEqualStrings(column, page.column.get());
                try t.expect(page.size >= 4 * mb and page.size < 9 * mb);
                // Two pages as they are stored, both unpacked, and copies of the texts, plus 25% headroom.
                const least = (24 + 16 * rows) * 5 / 4;
                try t.expect(page.enough >= least * mb and page.enough < (least + 2) * mb);
                try t.expectEqualStrings(
                    row ++ row ++ row,
                    try asked(a, &f, sql, workers, page.enough, &diag),
                );
            }
        }
    }
}

/// A row with a text of each of these sizes, each a page. The footer doesn't say that a column has no more pages, as in
/// files of DuckDB. Half of a text takes no room as it is stored.
fn onePageEach(a: std.mem.Allocator, sizes: []const usize) ![]const u8 {
    const fields = try a.alloc(C.Field, sizes.len);
    const columns = try a.alloc(C.Column, sizes.len);
    var random: std.Random.DefaultPrng = .init(7);
    for (sizes, fields, columns, 0..) |size, *field, *column, i| {
        field.* = .{ .name = try std.fmt.allocPrint(a, "c{d}", .{i}), .meaning = .text };
        const own = try a.alloc(u8, size);
        @memset(own, 'x');
        for (own[0 .. size / 2]) |*char| char.* = random.random().intRangeAtMost(u8, ' ', '~');
        column.* = .{ .data = .{ .bytes = try a.dupe(C.Text, &.{own}) } };
    }
    const out = try parquet.ParquetSink.init(a, fields, null);
    const sink = out.sink();
    try sink.write(sink.ctx, .{ .tile = .{ .len = 1, .columns = columns } });
    try sink.commit(sink.ctx);
    const bytes = out.committed;
    const meta = try metadata.open(a, bytes);
    for (meta.row_groups.items) |rg| for (rg.columns.items) |*chunk| {
        chunk.meta_data.?.encoding_stats = null;
    };
    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(footer.bytes().len), .little);
    const before = bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    return std.mem.concat(a, u8, &.{ bytes[0..before], footer.bytes(), &len, "PAR1" });
}

test "engine read: whatever limit a page from afar is too large for, it is named, and the limit named is enough" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const mb = 1 << 20;
    var f: Fixture = undefined;
    try f.serve(groups);
    defer f.deinit();
    try f.server.serveBytes("obj", try onePageEach(a, &.{ mb, 6 * mb, 100, 2 * mb, 20 * mb, 3 * mb }));
    const sql = "SELECT length(c0) AS a, length(c1) AS b, length(c2) AS c, length(c3) AS d, length(c4) AS e, " ++
        "length(c5) AS f FROM '" ++ url ++ "'";
    var refused: usize = 0;
    for ([_]usize{ 1, 8 }) |workers| for (2..80) |limit| {
        errdefer std.debug.print("{d} MiB, {d} workers\n", .{ limit, workers });
        var diag: Diag = .{};
        _ = asked(a, &f, sql, workers, limit * mb, &diag) catch |err| {
            try t.expectEqual(error.ExceededMemoryBudget, err);
            const page = diag.detail.memory.page orelse return error.NoPage;
            // The first ones fail before the header of the largest is here.
            try t.expectEqualStrings(if (limit < 5) "c1" else "c4", page.column.get());
            try t.expectEqual(@as(usize, if (limit < 5) 6 else 20), page.size / mb);
            _ = try asked(a, &f, sql, workers, page.enough, &diag);
            refused += 1;
        };
    };
    try t.expect(refused > 60 and refused < 120);
}

test "engine read: with fixed sizes a page takes one request if the footer says how large it is" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // 8 row groups of four columns, each in one page.
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    defer f.deinit();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const p = try everything(a, src, .{ .bytes = 1_000, .segments = 1 });
    const before = f.server.gets;
    _ = try Dump.all(a, &f.transport, src, p);
    try t.expectEqual(32, f.server.gets - before);
}

test "engine read: a LIMIT sends at first only for the pages that its rows may be in" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve(groups);
    defer f.deinit();
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    var p = try everything(a, src, .{ .bytes = 64 << 20, .segments = 20, .jobs = 4, .part = 1_000 });
    p.wanted = .{ .rows = 10 };
    const before = f.server.get_bytes;
    {
        const r = try opened(&f, src, p, 64);
        defer r.deinit();
        defer r.close();
        try t.expectEqual(@as(?C.Reader.Promising, .{ .segments = 1 }), r.promising);
        try t.expect(try r.segment(0, 0));
        try t.expectEqual(64, (try r.nextTile(0, .{})).?.offer.tile.len);
        try t.expectEqual(null, try r.nextTile(0, .{ .stop = true }));
    }
    try t.expect(f.server.get_bytes - before < 26_000 / 2);
    // It is a guess, and all rows come if they are asked for.
    const want = try Dump.all(a, &f.transport, src, try everything(a, src, .{ .bytes = 64 << 20 }));
    const got = try Dump.all(a, &f.transport, src, p);
    try t.expectEqualStrings(want.text.items, got.text.items);
}

test "engine read: the environment says how much is asked for at once, or is refused" {
    var f: Fixture = undefined;
    try f.serve(groups);
    defer f.deinit();
    const sql = "SELECT count(*) AS n FROM '" ++ url ++ "'";
    const Case = struct { []const u8, ?C.Window };
    const usual: C.Window = .{ .segments = 72, .jobs = 64, .bytes = 256 << 20, .part = 4 << 20 };
    for ([_]Case{
        .{ "OTHER=1", usual },
        .{ "ZPQ_S3_IN_FLIGHT=5", .{ .segments = 13, .jobs = 5, .bytes = 256 << 20, .part = 8 << 20 } },
        .{ "ZPQ_S3_WINDOW_KIB=3072", .{ .segments = 16, .jobs = 8, .bytes = 3 << 20, .part = 1 << 20 } },
        .{ "ZPQ_S3_FOOTER_PROBE=8", usual },
        .{ "ZPQ_S3_IN_FLIGHT=0", null },
        .{ "ZPQ_S3_IN_FLIGHT=65", null },
        .{ "ZPQ_S3_IN_FLIGHT=many", null },
        .{ "ZPQ_S3_WINDOW_KIB=0", null },
        .{ "ZPQ_S3_WINDOW_KIB=1.5", null },
        .{ "ZPQ_S3_FOOTER_PROBE=7", null },
        .{ "ZPQ_S3_FOOTER_PROBE=16777217", null },
        .{ "ZPQ_S3_FOOTER_PROBE=", null },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var env: [5:null]?[*:0]const u8 = undefined;
        @memcpy(env[0..4], f.env[0..4]);
        var text: [64]u8 = undefined;
        env[4] = try std.fmt.bufPrintSentinel(&text, "{s}", .{case[0]}, 0);
        var transport: read.Transport = .{ .gpa = t.allocator, .io = t.io, .env = @import("../../core/system.zig").testEnv(&env) };
        defer transport.deinit();
        const before = f.server.gets;
        var diag: Diag = .{};
        var q: query.Query = undefined;
        const made = q.init(t.allocator, sql, .{ .workers = 8, .memory = 1 << 30 }, &transport, &diag);
        const window = case[1] orelse {
            try t.expectError(error.BadSetting, made);
            const said = diag.detail.setting;
            try t.expectStringStartsWith(case[0], said.name);
            try t.expect(said.least < said.most);
            try t.expectEqual(before, f.server.gets);
            continue;
        };
        try made;
        defer q.deinit();
        try t.expectEqual(window, q.plan.attempts[0].steps[0].op.read.window);
        // The end of the file alone, or its last bytes and then the footer.
        const footers: u32 = if (std.mem.endsWith(u8, case[0], "PROBE=8")) 2 else 1;
        try t.expectEqual(footers, f.server.gets - before);
        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqualStrings("{\"n\":20496}\n", out.written());
    }
}

test "engine read: a dictionary is there for the first page that is read, however many were passed over before it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/dictionary_fallback.parquet"); // 3,000 rows to a row group, at most 500 to a page
    defer f.deinit();
    const sql = "SELECT k FROM '" ++ url ++ "' WHERE id % 3000 = 2500";
    for ([_]usize{ 1 << 20, 1_000 }) |window| {
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = 64 << 20 }, &f.transport, null);
        defer q.deinit();
        var last = q.plan.attempts[q.plan.attempts.len - 1 ..][0..1].*;
        const steps = try a.dupe(C.Step, last[0].steps);
        steps[0].op.read.window.bytes = window;
        last[0].steps = steps;
        q.plan.attempts = &last;
        const before = f.server.gets;
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        try t.expectEqualStrings("{\"k\":5000}\n{\"k\":0}\n", out.written());
        try t.expectEqual(window == 1_000, f.server.gets - before > 20); // page by page
    }
}

test "engine read: filtered LIMIT marks keeps_all false, fetches little at first, and widens if needed" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve(groups);
    defer f.deinit();

    // 1. choose.zig sets keeps_all from keepsAll(one).
    for ([_]struct { []const u8, bool, bool }{
        .{ "SELECT k FROM '" ++ url ++ "' LIMIT 2", true, true },
        .{ "SELECT k FROM '" ++ url ++ "' WHERE k % 2 = 0 LIMIT 2", false, true },
        .{ "SELECT x.k FROM '" ++ url ++ "' x JOIN '" ++ url ++ "' y ON x.k = y.k LIMIT 2", false, false },
    }) |case| {
        const sql, const want_all, const all_reads = case;
        errdefer std.debug.print("case: {s}\n", .{sql});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 4, .memory = 64 << 20 }, &f.transport, null);
        defer q.deinit();
        var saw_wanted = false;
        for (q.plan.attempts[0].steps) |step| if (step.op == .read) {
            if (step.op.read.wanted) |w| {
                saw_wanted = true;
                try t.expectEqual(want_all, w.keeps_all);
            } else if (all_reads) {
                return error.MissingWanted;
            }
        };
        try t.expect(saw_wanted);
    }

    // 2. Single row group larger than 2 * least: `.grow` stays small when stopped on tile 0,
    // keeps pumps unbounded, and matches a full read under generous and tight memory.
    const sizes: [12]usize = @splat(1 << 20);
    const one_rg = try longTexts(a, &sizes, sizes.len);
    try f.server.serveBytes("obj", one_rg);
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    var p = try everything(a, src, .{ .bytes = 64 << 20, .segments = 4, .jobs = 4, .part = 1 << 20 });
    p.wanted = .{ .rows = 1, .keeps_all = false };
    const before = f.server.get_bytes;
    {
        const r = try opened(&f, src, p, 1);
        defer r.deinit();
        defer r.close();
        try t.expectEqual(@as(?C.Reader.Promising, .{ .segments = 1 }), r.promising);
        try t.expectEqual(std.math.maxInt(usize), r.pumps);
        try t.expect(try r.segment(0, 0));
        try t.expectEqual(@as(usize, 1), (try r.nextTile(0, .{})).?.offer.tile.len);
        try t.expectEqual(@as(?C.Next, null), try r.nextTile(0, .{ .stop = true }));
    }
    try t.expect(f.server.get_bytes - before < one_rg.len / 2);

    const want = try Dump.all(a, &f.transport, src, try everything(a, src, .{ .bytes = 64 << 20 }));
    for ([_]usize{ 64 << 20, 8 << 20 }) |mem| {
        var got: Dump = .{};
        const r = try openedIn(&f, src, p, 1, mem);
        defer r.deinit();
        defer r.close();
        var at: usize = 0;
        while (try r.segment(0, at)) : (at += 1) {
            var row: usize = 0;
            while (try r.nextTile(0, .{})) |next| {
                try got.add(a, next.offer.tile, row);
                row += next.offer.tile.len;
            }
        }
        try t.expectEqualStrings(want.text.items, got.text.items);
    }

    // 3. Unfiltered LIMIT (`keeps_all = true`): stays at `p.least` for tiny LIMITs, scales for partial LIMITs,
    // and drops to ordinary whole-RG mode (`p.soon = .no`) when all rows of the RG are wanted.
    {
        var p_small = p;
        p_small.wanted = .{ .rows = 1, .keeps_all = true };
        const b0 = f.server.get_bytes;
        {
            const r = try opened(&f, src, p_small, 1);
            defer r.deinit();
            defer r.close();
            try t.expectEqual(std.math.maxInt(usize), r.pumps);
            try t.expect(try r.segment(0, 0));
            try t.expectEqual(@as(usize, 1), (try r.nextTile(0, .{})).?.offer.tile.len);
            try t.expectEqual(@as(?C.Next, null), try r.nextTile(0, .{ .stop = true }));
        }
        try t.expect(f.server.get_bytes - b0 < one_rg.len / 2);

        for ([_]struct { usize, bool }{ .{ 6, true }, .{ sizes.len, false } }) |case| {
            const rows_want, const expect_paged = case;
            var p_unfilt = p;
            p_unfilt.wanted = .{ .rows = rows_want, .keeps_all = true };
            var got: Dump = .{};
            const r = try openedIn(&f, src, p_unfilt, 1, 64 << 20);
            defer r.deinit();
            defer r.close();
            try t.expectEqual(expect_paged, r.pumps == std.math.maxInt(usize));
            var at: usize = 0;
            while (try r.segment(0, at)) : (at += 1) {
                var row: usize = 0;
                while (try r.nextTile(0, .{})) |next| {
                    try got.add(a, next.offer.tile, row);
                    row += next.offer.tile.len;
                }
            }
            try t.expectEqualStrings(want.text.items, got.text.items);
        }
    }
}
