//! Row groups of which only the pages that the page index leaves are fetched. A local file says what has to come out.
const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const read = @import("../read.zig");
const none = @import("tiles_tests.zig").none;
const query = @import("../query.zig");
const chosen = @import("chosen.zig");
const counts = @import("counts.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const remote = @import("remote.zig");
const Fixture = @import("remote_tests.zig").Fixture;
const Dump = @import("remote_tests.zig").Dump;

const dir = "ci/fixtures/parquet/";
const url = "s3://bkt/obj";
const off = std.math.maxInt(usize);

const Asked = struct { text: []const u8, gets: u32, bytes: u64 };

/// What `sql` says of the object, and what that took after its end had come.
fn ask(a: std.mem.Allocator, f: *Fixture, sql: []const u8, least: usize, settings: anytype) !Asked {
    chosen.least_here = least;
    defer chosen.least_here = 64 << 10;
    remote.gap_here = 0; // or the pages between are read along, small as they are
    defer remote.gap_here = null;
    const gets, const bytes = .{ f.server.gets, f.server.get_bytes };
    const text = try answer(a, sql, &f.transport, settings);
    return .{ .text = text, .gets = f.server.gets - gets - 1, .bytes = f.server.get_bytes - bytes - f.transport.tail };
}

fn answer(a: std.mem.Allocator, sql: []const u8, transport: anytype, settings: anytype) ![]const u8 {
    var q: query.Query = undefined;
    q.init(t.allocator, sql, .{
        .workers = settings.workers,
        .all_workers = true,
        .memory = settings.memory,
        .scan_all = @hasField(@TypeOf(settings), "scan_all"),
    }, transport, null) catch |err| return @errorName(err);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = q.run(t.allocator, sink.sink()) catch |err| return @errorName(err);
    return out.written();
}

/// What a local file answers. That it can't be asked would agree with an object that can't be asked either.
fn local(a: std.mem.Allocator, comptime words: []const u8, path: []const u8) ![]const u8 {
    const got = try answer(a, try std.fmt.allocPrint(a, words, .{path}), null, one);
    if (got.len > 0 and got[0] != '{') return error.NoAnswer;
    return got;
}
const one = .{ .workers = 1, .memory = 64 << 20 };
const three = .{ .workers = 3, .memory = 64 << 20 };

/// Of the end of the file only the indexes and the footer come with the first request.
fn serve(f: *Fixture, path: []const u8) !void {
    try f.serve(path);
    errdefer f.deinit();
    f.transport.tail = try indexedTail(f.bytes);
}

fn indexedTail(bytes: []const u8) !usize {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const meta = try metadata.open(arena.allocator(), bytes);
    var from: usize = bytes.len;
    for (meta.row_groups.items) |rg| for (rg.columns.items) |chunk| {
        for ([_]?i64{ chunk.column_index_offset, chunk.offset_index_offset }) |at| {
            if (at) |offset| from = @min(from, @as(usize, @intCast(offset)));
        }
    };
    return bytes.len - from;
}

const Case = struct { file: []const u8, each: []const u8 = "*", all: []const u8, conditions: []const []const u8 };
const cases = [_]Case{
    .{ .file = "decimal_int96_page_index", .all = "count(*) AS n, sum(id) AS s, min(d9o) AS a", .conditions = &.{
        "id BETWEEN 700 AND 720",
        "id < 40",
        "id >= 1490",
        "id IN (3, 1100, 2900)",
        "d9 > 54.0",
        "d9o IS NULL AND id > 1000",
        "id > 200 AND d18 < 0.1",
        "id <> 5",
    } },
    .{ .file = "null_pages", .each = "id, v, s.a AS a, s.b AS b", .all = "count(*) AS n, sum(id) AS s", .conditions = &.{
        "v > 300",
        "v IS NOT NULL",
        "v IS NULL AND id < 900",
        "v >= 900 OR v IS NULL",
        "NOT (v < 300)",
        "s.a = 500",
        "s.b < 10",
        "id BETWEEN 250 AND 260 OR id = 900",
    } },
    .{ .file = "nan_pages", .all = "count(*) AS n, sum(id) AS s, count(d) AS c, sum(d) AS e", .conditions = &.{
        "d > 50",
        "d < 2",
        "d BETWEEN -6 AND -5",
        "d >= 100 OR d IS NULL",
    } },
    .{ .file = "filtered_records_indexed", .all = "count(*) AS n, sum(f) AS s, count(k) AS c", .conditions = &.{
        "f = 700",
        "f < 100",
        "b > 'k'",
        "k = 9223372036854775807",
        "f BETWEEN 100 AND 110 AND k IS NOT NULL",
    } },
};

test "engine read: fetching only the pages that the index leaves changes no answer" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for (cases) |case| {
        var f: Fixture = undefined;
        try serve(&f, try std.fmt.allocPrint(a, dir ++ "{s}.parquet", .{case.file}));
        defer f.deinit();
        _ = counts.take(.fetched_in_part);
        _ = counts.take(.index_contradicted);
        var spared: u64 = 0;
        for (case.conditions) |condition| for ([_][]const u8{ case.all, case.each }) |select| {
            errdefer std.debug.print("{s}: {s} WHERE {s}\n", .{ case.file, select, condition });
            const words = "SELECT {s} FROM '{s}' WHERE {s}";
            const path = try std.fmt.allocPrint(a, dir ++ "{s}.parquet", .{case.file});
            const want = try answer(a, try std.fmt.allocPrint(a, words, .{ select, path, condition }), null, one);
            // That it can't be asked would agree with an object that can't be asked either.
            try t.expect(want.len == 0 or want[0] == '{');
            const sql = try std.fmt.allocPrint(a, words, .{ select, url, condition });
            const whole = try ask(a, &f, sql, off, one);
            try t.expectEqualStrings(want, whole.text);
            // Every page that can be left out, and only where that is a little more.
            for ([_]usize{ 1, 2000 }) |least| {
                const got = try ask(a, &f, sql, least, one);
                try t.expectEqualStrings(want, got.text);
                try t.expect(got.bytes <= whole.bytes);
                spared += whole.bytes - got.bytes;
            }
            try t.expectEqualStrings(want, (try ask(a, &f, sql, 1, three)).text);
        };
        try t.expect(counts.take(.fetched_in_part) > 0 and spared > 0);
        try t.expectEqual(0, counts.take(.index_contradicted));
    }
}

test "engine read: whoever can't leave out a page asks a store for what he always did" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try serve(&f, dir ++ "filtered_records_indexed.parquet");
    defer f.deinit();
    for ([_]struct { []const u8, bool }{
        .{ "SELECT sum(f) AS s FROM '" ++ url ++ "'", true },
        .{ "SELECT sum(f) AS s FROM '" ++ url ++ "' WHERE f >= 0", true },
        .{ "SELECT sum(f) AS s FROM '" ++ url ++ "' WHERE f % 2 = 0", true },
        .{ "SELECT * FROM '" ++ url ++ "' LIMIT 5", true },
        // Without the index at hand nobody asks for it.
        .{ "SELECT sum(f) AS s FROM '" ++ url ++ "' WHERE f = 700", false },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const tail = f.transport.tail;
        defer f.transport.tail = tail;
        if (!case[1]) f.transport.tail = (try metadata.footerOf(f.bytes)).len + 8;
        const whole = try ask(a, &f, case[0], off, one);
        _ = counts.take(.fetched_in_part);
        const got = try ask(a, &f, case[0], 1, one);
        try t.expectEqual(0, counts.take(.fetched_in_part));
        try t.expectEqualDeep(whole, got);
    }
}

/// The file with the offset index of each chunk of column `at` changed.
fn changed(a: std.mem.Allocator, bytes: []const u8, at: usize, how: anytype) ![]u8 {
    const out = try a.dupe(u8, bytes);
    const meta = try metadata.open(a, bytes);
    for (meta.row_groups.items) |rg| {
        const chunk = rg.columns.items[at];
        const place = out[@intCast(chunk.offset_index_offset.?)..][0..@intCast(chunk.offset_index_length.?)];
        var reader: thrift.Reader = .init(try a.dupe(u8, place));
        var index: schema.OffsetIndex = try .read(a, &reader);
        how.change(index.page_locations.items);
        var writer: thrift.Writer = .init(a);
        try index.write(&writer);
        if (writer.bytes().len > place.len) return error.NoRoom;
        @memset(place, 0);
        @memcpy(place[0..writer.bytes().len], writer.bytes());
    }
    return out;
}

const Bytes = struct {
    /// Each page ends a byte earlier than it does, and the next has that byte.
    fn change(pages: []schema.PageLocation) void {
        for (pages[0 .. pages.len - 1], pages[1..]) |*page, *next| {
            page.compressed_page_size -= 1;
            next.offset -= 1;
            next.compressed_page_size += 1;
        }
    }
};
/// Every other page begins a row later than it does, so hardly any has as many rows as the index says.
const Rows = struct {
    fn change(pages: []schema.PageLocation) void {
        for (pages[1..], 1..) |*page, i| page.first_row_index += @intCast(i % 2);
    }
};
const Swapped = struct {
    fn change(pages: []schema.PageLocation) void {
        std.mem.swap(schema.PageLocation, &pages[0], &pages[1]);
    }
};

test "engine read: an index that contradicts the pages loses no row, however full the window is" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // One or two of 41 pages in each of 16 row groups.
    const path = dir ++ "filtered_records_indexed.parquet";
    const words = "SELECT k, b, f FROM '{s}' WHERE f BETWEEN 700 AND 720";
    const want = try local(a, words, path);
    const sql = try std.fmt.allocPrint(a, words, .{url});
    inline for (.{ Bytes, Rows, Swapped }, .{ true, true, false }) |How, believed| for (0..3) |at| {
        var f: Fixture = undefined;
        try serve(&f, path);
        defer f.deinit();
        try f.server.serveBytes("obj", try changed(a, f.bytes, at, How));
        // With 8 KiB what was chosen of several row groups fits, but not one that is whole. With 32 KiB two do.
        for ([_]?[*:0]const u8{ null, "ZPQ_S3_WINDOW_KIB=8", "ZPQ_S3_WINDOW_KIB=32" }) |window| {
            var env: [5:null]?[*:0]const u8 = .{ f.env[0], f.env[1], f.env[2], f.env[3], window };
            f.transport.env = if (window == null) @import("../../core/system.zig").testEnv(&f.env) else @import("../../core/system.zig").testEnv(&env);
            inline for (.{ one, three }) |settings| {
                errdefer std.debug.print("{s}, column {d}, {s}\n", .{ @typeName(How), at, window orelse "any" });
                _ = counts.take(.index_contradicted);
                try t.expectEqualStrings(want, (try ask(a, &f, sql, 1, settings)).text);
                // One that contradicts itself isn't believed in the first place.
                try t.expectEqual(believed, counts.take(.index_contradicted) > 0);
            }
        }
        f.transport.env = @import("../../core/system.zig").testEnv(&f.env);
    };
}

test "engine read: a page that ends elsewhere than the index says is noticed where nothing follows it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = dir ++ "filtered_records_indexed.parquet";
    // Of each column only the first page is fetched.
    const words = "SELECT k, b, f FROM '{s}' WHERE f BETWEEN 5 AND 9";
    const want = try local(a, words, path);
    var f: Fixture = undefined;
    try serve(&f, path);
    defer f.deinit();
    try f.server.serveBytes("obj", try changed(a, f.bytes, 0, Bytes));
    _ = counts.take(.index_contradicted);
    try t.expectEqualStrings(want, (try ask(a, &f, try std.fmt.allocPrint(a, words, .{url}), 1, one)).text);
    try t.expect(counts.take(.index_contradicted) > 0);
}

test "engine read: with too little memory for a whole row group a false index is refused, and needs no more than none" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = dir ++ "filtered_records_indexed.parquet";
    const words = "SELECT k, b, f FROM '{s}' WHERE f BETWEEN 700 AND 720";
    const want = try local(a, words, path);
    const sql = try std.fmt.allocPrint(a, words, .{url});
    var f: Fixture = undefined;
    try serve(&f, path);
    defer f.deinit();
    try f.server.serveBytes("obj", try changed(a, f.bytes, 0, Rows));
    _ = counts.take(.index_contradicted);
    var refused: usize = 0;
    var answered: usize = 0;
    // Whether the usual way had enough with the limit before this one. At the least limit that will do, either way is
    // refused now and then, by what happens to be there at the same time, so the two aren't compared at one limit.
    var enough: [2]bool = @splat(false);
    var memory: usize = 16 << 10;
    while (memory <= 4 << 20) : (memory += memory / 4) for ([_]usize{ 1, 3 }, &enough) |workers, *before| {
        errdefer std.debug.print("{d} bytes, {d} workers\n", .{ memory, workers });
        const settings = .{ .workers = workers, .memory = memory };
        chosen.least_here = off;
        const whole = try answer(a, sql, &f.transport, settings);
        chosen.least_here = 1;
        defer chosen.least_here = 64 << 10;
        remote.gap_here = 0;
        defer remote.gap_here = null;
        const got = try answer(a, sql, &f.transport, settings);
        if (std.mem.eql(u8, want, got)) answered += 1 else {
            const known = std.mem.eql(u8, got, "ExceededMemoryBudget") or std.mem.eql(u8, got, "OutOfMemory");
            try t.expect(known and !before.*);
            refused += 1;
        }
        before.* = std.mem.eql(u8, want, whole);
    };
    try t.expect(refused > 0 and answered > 0 and counts.take(.index_contradicted) > 0);
}

const Ahead = struct {
    reader: C.Reader,
    done: std.atomic.Value(bool) = .init(false),

    fn run(p: *Ahead) void {
        p.reader.pump();
        p.done.store(true, .release);
    }
};

test "engine read: a row group that has to be fetched whole doesn't wait for those that fill the window" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    chosen.least_here = 1;
    defer chosen.least_here = 64 << 10;
    remote.gap_here = 0;
    defer remote.gap_here = null;
    var f: Fixture = undefined;
    try serve(&f, dir ++ "filtered_records_indexed.parquet");
    defer f.deinit();
    try f.server.serveBytes("obj", try changed(a, f.bytes, 0, Rows));
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    const some: C.KeySet = .{ .range = .{ .int = .{ .lower = 700, .upper = 720 } } };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(2), .set = some, .keep_null = false } }};
    // What was chosen of all 16 row groups, 116,182 bytes, fits together. Without one of them, 7,261 bytes, there is
    // still no room for the same one whole, 12,260 bytes.
    const p: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{ .of(0), .of(2) },
        .window = .{ .bytes = 118 << 10, .segments = 16, .jobs = 128, .part = 1 << 20 },
    };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    const r = try read.open(&f.transport, lease, src, p, 1, &cuts, none, .{});
    defer r.deinit();
    var ahead: Ahead = .{ .reader = r };
    const thread = try std.Thread.spawn(.{}, Ahead.run, .{&ahead});
    defer thread.join();
    defer r.close();
    // It ends once all of them are here, before a worker has come to any.
    for (0..1000) |_| {
        if (ahead.done.load(.acquire)) break;
        try std.Io.sleep(t.io, .fromMilliseconds(5), .awake);
    } else return error.WindowTooSmall;
    _ = counts.take(.index_contradicted);
    var n: usize = 0;
    for (0..16) |i| {
        try t.expect(try r.segment(0, i));
        while (try r.nextTile(0, .{})) |next| if (next == .offer) {
            n += next.offer.tile.len;
        };
    }
    try t.expect(n >= 16 * 21);
    try t.expectEqual(16, counts.take(.index_contradicted));
}

test "engine read: an object that is replaced before its pages are asked for is refused" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var f: Fixture = undefined;
    try serve(&f, dir ++ "filtered_records_indexed.parquet");
    defer f.deinit();
    chosen.least_here = 1;
    defer chosen.least_here = 64 << 10;
    remote.gap_here = 0;
    defer remote.gap_here = null;
    for ([_]bool{ false, true }) |replaced| {
        var q: query.Query = undefined;
        const sql = "SELECT sum(f) AS s, max(b) AS b FROM '" ++ url ++ "' WHERE f = 700";
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = 64 << 20 }, &f.transport, null);
        defer q.deinit();
        if (replaced) try f.server.serveVersion("obj", f.bytes, "another");
        _ = counts.take(.fetched_in_part);
        var out: std.Io.Writer.Allocating = .init(arena.allocator());
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        const done = q.run(t.allocator, sink.sink());
        try t.expect(counts.take(.fetched_in_part) > 0);
        if (replaced) try t.expectError(error.SourceChanged, done) else _ = try done;
    }
}

test "engine read: a choice of pages that runs out of memory at any point says so and gives all of it back" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    chosen.least_here = 1;
    defer chosen.least_here = 64 << 10;
    remote.gap_here = 0;
    defer remote.gap_here = null;
    const some: C.KeySet = .{ .range = .{ .int = .{ .lower = 700, .upper = 720 } } };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = some, .keep_null = false } }};
    for ([_]bool{ false, true }) |contradicts| {
        var f: Fixture = undefined;
        try serve(&f, dir ++ "decimal_int96_page_index.parquet");
        defer f.deinit();
        if (contradicts) try f.server.serveBytes("obj", try changed(a, f.bytes, 1, Rows));
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1) } };
        _ = counts.take(.fetched_in_part);
        _ = counts.take(.index_contradicted);
        var after: usize = 0;
        while (true) : (after += 1) {
            var short: std.testing.FailingAllocator = .init(t.allocator, .{ .fail_index = after });
            const failed: ?anyerror = if (rows(&f.transport, short.allocator(), src, p, &cuts)) |n| none: {
                // However much is read, these are among it.
                try t.expect(n >= 21);
                break :none null;
            } else |err| err;
            if (!short.has_induced_failure) {
                try t.expectEqual(null, failed);
                break;
            }
            if (failed) |err| try t.expectEqual(error.OutOfMemory, err);
        }
        try t.expect(after > 10 and counts.take(.fetched_in_part) > 0);
        try t.expectEqual(contradicts, counts.take(.index_contradicted) > 0);
    }
}

fn rows(ctx: ?*anyopaque, a: std.mem.Allocator, src: C.Source, p: C.ReadPlan, cuts: []const C.Cut) !usize {
    const r = try read.open(ctx, .{ .allocator = a, .bytes = 64 << 20 }, src, p, 1, cuts, none, .{});
    defer r.deinit();
    defer r.close();
    var n: usize = 0;
    var i: usize = 0;
    while (try r.segment(0, i)) : (i += 1) {
        while (try r.nextTile(0, .{})) |next| if (next == .offer) {
            n += next.offer.tile.len;
        };
    }
    return n;
}

/// The rows with these places.
fn placed(ctx: ?*anyopaque, a: std.mem.Allocator, src: C.Source, p: C.ReadPlan, places: []const i64) ![]const u8 {
    const cuts = [_]C.Cut{.{ .positions = places }};
    const r = try read.open(ctx, .{ .allocator = t.allocator, .bytes = 64 << 20 }, src, p, 1, &cuts, none, .{});
    defer r.deinit();
    defer r.close();
    var d: Dump = .{};
    var i: usize = 0;
    while (try r.segment(0, i)) : (i += 1) {
        while (try r.nextTile(0, .{})) |next| if (next == .offer) try d.add(a, next.offer.tile, next.offer.tile.first);
    }
    try t.expectEqual(places.len, std.mem.countScalar(u8, d.text.items, '\n'));
    return d.text.items;
}

test "engine read: S3 finds rows by their places as a local file does, and fetches less for a few" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    defer chosen.least_here = 64 << 10;
    defer remote.gap_here = null;
    // The index of the last one doesn't come along with its footer.
    const names = [_][]const u8{ "filtered_records_indexed", "decimal_int96_page_index", "filtered_records_seams" };
    for (names, 0..) |name, i| {
        const path = try std.fmt.allocPrint(a, dir ++ "{s}.parquet", .{name});
        var f: Fixture = undefined;
        if (i < 2) try serve(&f, path) else try f.serve(path);
        defer f.deinit();
        const near = try read.describe(null, a, t.allocator, null, path);
        const far = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
        const columns = try a.alloc(C.ReadSlot, near.schema.len);
        for (columns, 0..) |*slot, id| slot.* = .of(id);
        var p: C.ReadPlan = .{ .source = .of(0), .columns = columns };

        const meta = try metadata.open(a, f.bytes);
        var ends: std.ArrayList(i64) = .empty; // the first and the last of each row group
        var some: std.ArrayList(i64) = .empty;
        var at: i64 = 0;
        for (meta.row_groups.items) |rg| {
            try ends.appendSlice(a, &.{ at, at + rg.num_rows - 1 });
            at += rg.num_rows;
        }
        const rows_ = at;
        at = 0;
        while (at < rows_) : (at += 331) try some.append(a, at);
        for ([_][]const i64{ &.{0}, &.{rows_ - 1}, &.{ 300, 301, 302 }, ends.items, some.items }) |places| {
            errdefer std.debug.print("{s}: {any}\n", .{ name, places });
            p.window = .{};
            const want = try placed(null, a, near, p, places);
            // Whole and page by page.
            for ([_]usize{ 16 << 20, 5000 }) |bytes| for ([_]usize{ off, 1 }) |least| {
                p.window = .{ .bytes = bytes, .segments = 20, .jobs = 4, .part = 1000 };
                chosen.least_here = least;
                remote.gap_here = if (least == 1) 0 else null;
                const before = f.server.get_bytes;
                try t.expectEqualStrings(want, try placed(&f.transport, a, far, p, places));
                const fetched = f.server.get_bytes - before;
                if (places.len == 1 and bytes > 5000) {
                    if (i == 0 and least == 1) try t.expect(fetched < f.bytes.len / meta.row_groups.items.len / 2);
                    try t.expect(fetched <= 2 * f.bytes.len / meta.row_groups.items.len);
                }
            };
        }
    }
}

test "engine read: a page that wasn't fetched can be passed over and never be read" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const column = @import("../../core/parquet/column.zig");
    const chunk: chosen.Chunk = .{ .start = 0, .dictionary = 0, .pages = &.{
        .{ .start = 0, .len = 10, .rows = 7, .fetched = false },
        .{ .start = 10, .len = 10, .rows = 5, .fetched = false },
    } };
    inline for (.{ bool, i32, i64, f64, []const u8 }) |T| for ([_]i32{ 0, 1 }) |deepest| {
        for ([_]schema.CompressionCodec{ .UNCOMPRESSED, .SNAPPY, .ZSTD }) |codec| {
            var r = column.ColumnChunkReader(T).init(&.{}, codec, .{ .max_def = deepest, .max_rep = 0 }, a);
            r.pages.more = try chunk.source(a, .{ .spans = &.{}, .bytes = &.{} });
            try t.expectEqual(null, try r.passPageWithin(6));
            try t.expectEqual(7, try r.passPageWithin(12));
            var values: [5]T = undefined;
            var levels: [5]u32 = undefined;
            const got = if (deepest == 0) r.decode(&values) else r.decodeWithLevels(&values, &levels);
            if (got) |_| return error.TestUnexpectedResult else |_| {}
        }
    };
}

test "engine read: an index that is false about pages nobody reads is believed, but not with scan-all" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = dir ++ "false_rows.parquet";
    const words = "SELECT v FROM '{s}' WHERE x = 10000";
    const least = 64 << 10;
    var f: Fixture = undefined;
    try serve(&f, path);
    defer f.deinit();
    const right = "{\"v\":100000}\n";
    const all = .{ .workers = 1, .memory = 64 << 20, .scan_all = true };
    // A local file's reader asks the index only about the columns that the filter tests.
    try t.expectEqualStrings(right, try local(a, words, path));
    try t.expectEqualStrings(right, try answer(a, try std.fmt.allocPrint(a, words, .{path}), null, all));
    const sql = try std.fmt.allocPrint(a, words, .{url});
    _ = counts.take(.fetched_in_part);
    try t.expectEqualStrings(right, (try ask(a, &f, sql, least, all)).text);
    try t.expectEqual(0, counts.take(.fetched_in_part));
    // Every page that is fetched is as the index says. See docs/statistics-trust.md.
    try t.expectEqualStrings("{\"v\":100010}\n", (try ask(a, &f, sql, least, one)).text);
    try t.expectEqual(1, counts.take(.fetched_in_part));
    // And where it isn't, that is noticed.
    const first = "SELECT v FROM '" ++ url ++ "' WHERE x = 60";
    try t.expectEqualStrings("{\"v\":600}\n", (try ask(a, &f, first, least, one)).text);
}

/// `false_rows.parquet` with what is right of `v`, and of `x` with the pages from `at` on beginning
/// `by` rows later than they do.
/// `short`: one byte of page `at`'s size is missing too.
pub fn withFilter(a: std.mem.Allocator, bytes: []const u8, at: usize, by: []const i64, short: bool) ![]u8 {
    var meta = try metadata.open(a, bytes);
    const base = bytes.len - 8 - (try metadata.footerOf(bytes)).len;
    var more: thrift.Writer = .init(a);
    for (meta.row_groups.items[0].columns.items, 0..) |*chunk, column| {
        var reader: thrift.Reader = .init(bytes[@intCast(chunk.offset_index_offset.?)..]);
        var index: schema.OffsetIndex = try .read(a, &reader);
        for (index.page_locations.items, 0..) |*page, i| page.first_row_index = @intCast(8192 * i);
        const moved = index.page_locations.items[at..][0..by.len];
        if (column == 0) for (moved, by) |*page, later| {
            page.first_row_index += later;
        };
        if (column == 0) moved[0].compressed_page_size -= @intFromBool(short);
        const from = more.bytes().len;
        try index.write(&more);
        chunk.offset_index_offset = @intCast(base + from);
        chunk.offset_index_length = @intCast(more.bytes().len - from);
    }
    return @import("footer_tools.zig").refooted(a, bytes, more.bytes(), &meta);
}

test "engine read: the index of the filter's column is compared with its pages also where all of them are fetched" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve(dir ++ "false_rows.parquet");
    defer f.deinit();
    for ([_]bool{ false, true }) |short| for ([_]i64{ 0, 1, -1 }) |by| for (1..4) |at| {
        const bytes = try withFilter(a, f.bytes, at, &.{by}, short);
        try f.server.serveBytes("obj", bytes);
        f.transport.tail = try indexedTail(bytes);
        for ([_]usize{ at * 8192 - 1, at * 8192 }) |x| {
            errdefer std.debug.print("page {d} by {d}, short {}, x = {d}\n", .{ at, by, short, x });
            _ = counts.take(.fetched_in_part);
            _ = counts.take(.index_contradicted);
            const sql = try std.fmt.allocPrint(a, "SELECT v FROM '{s}' WHERE x = {d}", .{ url, x });
            const got = try ask(a, &f, sql, 64 << 10, one);
            try t.expectEqualStrings(try std.fmt.allocPrint(a, "{{\"v\":{d}}}\n", .{10 * x}), got.text);
            // One that doesn't even fit its chunk isn't asked for anything.
            try t.expectEqual(@intFromBool(!short), counts.take(.fetched_in_part));
            try t.expectEqual(@intFromBool(!short and by != 0), counts.take(.index_contradicted));
        }
    };
}

/// The pieces of `path`, with a cut that leaves one or two pages of its column `by`.
fn chosenOf(a: std.mem.Allocator, f: *Fixture, slots: []const C.ReadSlot, by: u32, bytes: usize) ![]?chosen.Chosen {
    chosen.least_here = 1;
    defer chosen.least_here = 64 << 10;
    remote.gap_here = 0;
    defer remote.gap_here = null;
    var src = try read.describe(&f.transport, a, t.allocator, &f.endings, url);
    // So that it doesn't refuse a repeated column, which only a copy of the whole row group takes so far.
    src.unsupported = &.{};
    const some: C.KeySet = .{ .range = .{ .int = .{ .lower = 700, .upper = 720 } } };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(by), .set = some, .keep_null = false } }};
    const p: C.ReadPlan = .{ .source = .of(0), .columns = slots, .window = .{ .bytes = 64 << 20 } };
    const r = try read.open(&f.transport, .{ .allocator = t.allocator, .bytes = bytes }, src, p, 1, &cuts, none, .{});
    defer r.deinit();
    defer r.close();
    const pieces = @as(*const @import("remote.zig").Remote, @ptrCast(@alignCast(r.ctx))).pieces;
    const all = try a.alloc(?chosen.Chosen, pieces.len);
    for (all, pieces) |*to, piece| {
        to.* = null;
        const from = piece.chosen orelse continue;
        to.* = .{
            .out = &.{},
            .chunks = try a.dupe(?chosen.Chunk, from.chunks),
            .spans = try a.dupe(@import("parquet.zig").Span, from.spans),
            .whole = try a.dupe(@import("parquet.zig").Span, from.whole),
        };
    }
    return all;
}

test "engine read: all pages of a repeated column are fetched, for their rows end anywhere" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try serve(&f, dir ++ "null_pages.parquet");
    defer f.deinit();
    const meta = try metadata.open(a, f.bytes);
    const list = meta.row_groups.items[0].columns.items[4];
    try t.expectEqualStrings("l", list.meta_data.?.path_in_schema.items[0]);
    try t.expect(list.offset_index_offset != null);
    // `id` and the list. The second row group has no such `id`.
    const got = try chosenOf(a, &f, &.{ .of(0), .of(4) }, 0, 64 << 20);
    const first = got[0].?;
    try t.expect(first.chunks[0] != null and first.chunks[1] == null);
    const at = list.meta_data.?.dictionary_page_offset orelse list.meta_data.?.data_page_offset;
    const whole = for (first.spans) |span| {
        if (span.start == at) break span.len;
    } else 0;
    try t.expectEqual(list.meta_data.?.total_compressed_size, @as(i64, @intCast(whole)));
}

test "engine read: what is kept about pages has a small share of the memory" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try serve(&f, dir ++ "filtered_records_indexed.parquet");
    defer f.deinit();
    for ([_]usize{ 64 << 20, 1 << 20, 32 << 10 }, 0..) |bytes, i| {
        var n: usize = 0;
        for (try chosenOf(a, &f, &.{ .of(0), .of(2) }, 2, bytes)) |some| n += @intFromBool(some != null);
        // Everywhere, in the first ones and nowhere.
        try t.expect(switch (i) {
            0 => n == 16,
            1 => n > 0 and n < 16,
            else => n == 0,
        });
    }
}

test "engine read: a page of a flat column has a value for each row, or its row group is fetched whole" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]i32{ 200, 150 }) |values| {
        var writer: thrift.Writer = .init(a);
        const header: schema.PageHeader = .{
            .type = .DATA_PAGE_V2,
            .uncompressed_page_size = 0,
            .compressed_page_size = 0,
            .crc = null,
            .data_page_header = null,
            .dictionary_page_header = null,
            .data_page_header_v2 = .{
                .num_values = values,
                .num_nulls = 0,
                .num_rows = 200,
                .encoding = .PLAIN,
                .definition_levels_byte_length = 0,
                .repetition_levels_byte_length = 0,
                .is_compressed = false,
            },
        };
        try header.write(&writer);
        const span: @import("parquet.zig").Span = .{ .start = 0, .len = writer.bytes().len };
        const some: chosen.Chosen = .{ .out = &.{}, .spans = &.{span}, .whole = &.{span}, .chunks = &.{.{
            .start = 0,
            .dictionary = 0,
            .pages = &.{.{ .start = 0, .len = span.len, .rows = 200, .fetched = true }},
        }} };
        try t.expectEqual(values == 200, some.agrees(.{ .spans = &.{span}, .bytes = writer.bytes() }));
    }
}

test "engine read: a row group without a page to fetch is counted as a local file's reader does" {
    var f: Fixture = undefined;
    try serve(&f, dir ++ "false_rows.parquet");
    defer f.deinit();
    chosen.least_here = 1;
    defer chosen.least_here = 64 << 10;
    remote.gap_here = 0;
    defer remote.gap_here = null;
    // Each condition alone leaves a page, and no row group has a dictionary.
    const words = "SELECT count(*) AS n, sum(x) AS s FROM '{s}' WHERE x = 10000 AND v < 10";
    var seen: [2]C.Summary = undefined;
    for (&seen, [_][]const u8{ dir ++ "false_rows.parquet", url }) |*summary, name| {
        const sql = try std.fmt.allocPrint(t.allocator, words, .{name});
        defer t.allocator.free(sql);
        var q: query.Query = undefined;
        const transport = if (name.ptr == url.ptr) &f.transport else null;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = 64 << 20 }, transport, null);
        defer q.deinit();
        const gets = f.server.gets;
        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        summary.* = (try q.runInto(t.allocator, sink.sink(), true)).summary;
        try t.expectEqualStrings("{\"n\":0,\"s\":null}\n", out.written());
        try t.expectEqual(gets, f.server.gets);
    }
    try t.expectEqual(32768, seen[1].rows_scanned);
    inline for (.{ "rows_in", "rows_scanned", "rows_matched", "row_groups_pruned" }) |name|
        try t.expectEqual(@field(seen[0], name), @field(seen[1], name));
}

/// Faults that released writers have put into an offset index.
const Fault = enum {
    none,
    /// Sizes of pages without their headers (xitongsys/parquet-go up to 1.6.2).
    no_headers,
    /// No pages at all for a column without a value (the parquet crate 42.0.0).
    no_pages,
    /// An empty page before the others, whose first row is that of the next one (Arrow C++ 12 to 23).
    empty_page,
    /// A list of bounds that is longer than that of the pages (parquet-go/parquet-go, parquet-java#3320).
    more_bounds,
};
const pages_each = 8;
const rows_each = 20_000;

/// One row group: `k`, which ascends, `v` with 3 * k, and `n` without a value.
fn faulty(a: std.mem.Allocator, fault: Fault) ![]const u8 {
    const parquet = @import("../output/parquet.zig");
    const len = pages_each * rows_each;
    const made = try parquet.ParquetSink.init(a, &.{
        .{ .name = "k", .meaning = .int64, .nullable = false },
        .{ .name = "v", .meaning = .int64, .nullable = false },
        .{ .name = "n", .meaning = .int64, .nullable = true },
    }, null);
    made.options = .{ .codec = .UNCOMPRESSED, .cuts = .{ .rows = len } };
    const sink = made.sink();
    const some = 1000;
    for (0..len / some) |i| {
        var k: [some]i64 = undefined;
        var v: [some]i64 = undefined;
        for (&k, &v, i * some..) |*x, *y, n| {
            x.* = @intCast(n);
            y.* = 3 * x.*;
        }
        const nothing: [(some + 63) / 64]u64 = @splat(0);
        const columns = [_]C.Column{
            .{ .data = .{ .int = &k }, .valid = &.{} },
            .{ .data = .{ .int = &v }, .valid = &.{} },
            .{ .data = .{ .int = &k }, .valid = &nothing },
        };
        try sink.write(sink.ctx, .{ .tile = .{ .len = some, .columns = &columns } });
    }
    try sink.commit(sink.ctx);
    const bytes = made.committed;
    var meta = try metadata.open(a, bytes);
    const base = bytes.len - 8 - (try metadata.footerOf(bytes)).len;
    var more: std.ArrayList(u8) = .empty;
    var indexes: [3]struct { pages: schema.OffsetIndex, bounds: schema.ColumnIndex } = undefined;
    const chunks = meta.row_groups.items[0].columns.items;
    for (chunks, &indexes, 0..) |*chunk, *index, at| {
        const cm = &chunk.meta_data.?;
        var reader: thrift.Reader = .init(bytes[@intCast(chunk.offset_index_offset.?)..]);
        var pages: schema.OffsetIndex = try .read(a, &reader);
        try t.expectEqual(pages_each, pages.page_locations.items.len);
        reader = .init(bytes[@intCast(chunk.column_index_offset.?)..]);
        var bounds: schema.ColumnIndex = try .read(a, &reader);
        switch (fault) {
            .none => {},
            .no_headers => for (pages.page_locations.items) |*page| {
                reader = .init(bytes[@intCast(page.offset)..]);
                page.compressed_page_size = (try schema.PageHeader.read(&reader)).compressed_page_size;
            },
            .no_pages => if (at == 2) pages.page_locations.clearRetainingCapacity(),
            .more_bounds => {
                try bounds.null_pages.append(a, true);
                try bounds.min_values.append(a, "");
                try bounds.max_values.append(a, "");
                if (bounds.null_counts) |*counted| try counted.append(a, 0);
            },
            .empty_page => if (cm.dictionary_page_offset == null) {
                // The chunk once more, behind a page without a row.
                var header: thrift.Writer = .init(a);
                try (schema.PageHeader{
                    .type = .DATA_PAGE,
                    .uncompressed_page_size = if (at == 2) 4 else 0,
                    .compressed_page_size = if (at == 2) 4 else 0,
                    .crc = null,
                    .dictionary_page_header = null,
                    .data_page_header_v2 = null,
                    .data_page_header = .{
                        .num_values = 0,
                        .encoding = .PLAIN,
                        .definition_level_encoding = .RLE,
                        .repetition_level_encoding = .RLE,
                    },
                }).write(&header);
                // Levels begin with how long they are.
                if (at == 2) try header.buffer.appendSlice(a, &@as([4]u8, @splat(0)));
                const page = header.bytes();
                const from: usize = @intCast(cm.data_page_offset);
                const size: usize = @intCast(cm.total_compressed_size);
                const to = base + more.items.len;
                try more.appendSlice(a, page);
                try more.appendSlice(a, bytes[from..][0..size]);
                for (pages.page_locations.items) |*one_page| {
                    one_page.offset += @as(i64, @intCast(to + page.len)) - cm.data_page_offset;
                }
                cm.data_page_offset = @intCast(to);
                cm.total_compressed_size += @intCast(page.len);
                cm.total_uncompressed_size += @intCast(page.len);
                cm.encoding_stats = null;
                try pages.page_locations.insert(a, 0, .{
                    .offset = @intCast(to),
                    .compressed_page_size = @intCast(page.len),
                    .first_row_index = 0,
                });
                try bounds.null_pages.insert(a, 0, true);
                try bounds.min_values.insert(a, 0, "");
                try bounds.max_values.insert(a, 0, "");
                if (bounds.null_counts) |*counted| try counted.insert(a, 0, 0);
            },
        }
        index.* = .{ .pages = pages, .bounds = bounds };
    }
    // They go behind all else, so that they come along with the footer.
    for (chunks, &indexes) |*chunk, *index| {
        inline for (.{ &index.pages, &index.bounds }, .{ "offset_index", "column_index" }) |own, name| {
            var writer: thrift.Writer = .init(a);
            try own.write(&writer);
            @field(chunk, name ++ "_offset") = @intCast(base + more.items.len);
            @field(chunk, name ++ "_length") = @intCast(writer.bytes().len);
            try more.appendSlice(a, writer.bytes());
        }
    }
    return @import("footer_tools.zig").refooted(a, bytes, more.items, &meta);
}

test "engine read: faults that writers have put into an offset index change no answer" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve(dir ++ "false_rows.parquet");
    defer f.deinit();
    const asked = [_]struct { []const u8, []const u8 }{
        .{ "SELECT k, v, n FROM '{s}' WHERE k = 70001", "{\"k\":70001,\"v\":210003,\"n\":null}\n" },
        .{ "SELECT v FROM '{s}' WHERE k = 0", "{\"v\":0}\n" },
        .{ "SELECT v, n FROM '{s}' WHERE k = 159999", "{\"v\":479997,\"n\":null}\n" },
        .{ "SELECT k FROM '{s}' WHERE v BETWEEN 59998 AND 60002", "{\"k\":20000}\n" },
        .{ "SELECT count(*) AS n, sum(v) AS s FROM '{s}' WHERE n IS NULL AND k < 3", "{\"n\":3,\"s\":9}\n" },
        .{ "SELECT count(*) AS n FROM '{s}' WHERE n IS NOT NULL", "{\"n\":0}\n" },
        .{ "SELECT count(*) AS n FROM '{s}' WHERE n IS NULL", "{\"n\":160000}\n" },
        .{ "SELECT count(n) AS n, sum(k) AS s FROM '{s}' WHERE k > 159990", "{\"n\":0,\"s\":1439955}\n" },
    };
    for (std.enums.values(Fault)) |fault| {
        const bytes = try faulty(a, fault);
        try f.server.serveBytes("obj", bytes);
        f.transport.tail = try indexedTail(bytes);
        _ = counts.take(.fetched_in_part);
        inline for (asked) |one_asked| {
            const sql = try std.fmt.allocPrint(a, one_asked[0], .{url});
            inline for (.{ one, three }) |settings| {
                errdefer std.debug.print("{t}: {s}, {d} workers\n", .{ fault, sql, settings.workers });
                try t.expectEqualStrings(one_asked[1], (try ask(a, &f, sql, 1, settings)).text);
            }
        }
        // The first is as it should be. Of the others none is believed about a column that it is false about.
        const in_part = counts.take(.fetched_in_part);
        try t.expectEqual(fault == .none or fault == .no_pages, in_part > 0);
    }
}

test "engine read: after a look for a NaN only the pages come that the index leaves, and they are compared with it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // One row group with a NaN in row 450. No other `d` is above 103.
    const path = dir ++ "nan_pages.parquet";
    const Look = struct { ids: []const u8, first: bool };
    const looks = [_]Look{
        .{ .ids = "400 AND 1200", .first = true },
        .{ .ids = "600 AND 1400", .first = true },
        // One page of each. Without `d` that is hardly worth a request, though it would be for the whole row group.
        .{ .ids = "450 AND 455", .first = false },
    };
    defer remote.least_spared_here = 64 << 10;
    for (looks) |look| for ([_]bool{ false, true }) |false_index| {
        errdefer std.debug.print("{s}, false index: {}\n", .{ look.ids, false_index });
        const words = "SELECT count(*) AS n, sum(id) AS s FROM '{s}' WHERE id BETWEEN {s} AND d > 200";
        const want = try answer(a, try std.fmt.allocPrint(a, words, .{ path, look.ids }), null, one);
        const sql = try std.fmt.allocPrint(a, words, .{ url, look.ids });
        var f: Fixture = undefined;
        try serve(&f, path);
        defer f.deinit();
        if (false_index) try f.server.serveBytes("obj", try changed(a, f.bytes, 0, Bytes));
        remote.least_spared_here = off;
        const at_once = try ask(a, &f, sql, 1, one);
        try t.expectEqualStrings(want, at_once.text);
        remote.least_spared_here = 1000;
        inline for (.{ counts.What.column_first, .column_undecided, .fetched_in_part, .index_contradicted }) |what|
            _ = counts.take(what);
        const got = try ask(a, &f, sql, 1, one);
        try t.expectEqualStrings(want, got.text);
        try t.expectEqual(@intFromBool(look.first), counts.take(.column_first));
        try t.expectEqual(@intFromBool(look.first), counts.take(.column_undecided));
        try t.expectEqual(1, counts.take(.fetched_in_part));
        try t.expectEqual(@intFromBool(false_index), counts.take(.index_contradicted));
        const meta = try metadata.open(a, f.bytes);
        const column: u64 = @intCast(meta.row_groups.items[0].columns.items[1].meta_data.?.total_compressed_size);
        try t.expectEqual(at_once.bytes + if (look.first) column else 0, got.bytes);
        try t.expectEqual(at_once.gets + @intFromBool(look.first), got.gets);
        // Too little room for all of it at once: page by page then.
        var env: [5:null]?[*:0]const u8 = .{ f.env[0], f.env[1], f.env[2], f.env[3], "ZPQ_S3_WINDOW_KIB=1" };
        f.transport.env = @import("../../core/system.zig").testEnv(&env);
        defer f.transport.env = @import("../../core/system.zig").testEnv(&f.env);
        inline for (.{ one, three }) |settings|
            try t.expectEqualStrings(want, (try ask(a, &f, sql, 1, settings)).text);
    };
}
