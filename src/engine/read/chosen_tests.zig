//! Row groups of which only the pages that the page index leaves are fetched. A local file says what has to come out.
const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const read = @import("../read.zig");
const none = @import("tiles_tests.zig").none;
const all_pass = @import("tiles_tests.zig").all_pass;
const query = @import("../query.zig");
const chosen = @import("chosen.zig");
const counts = @import("counts.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const remote = @import("remote.zig");
const split = @import("split.zig");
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
    // Without an index the footer alone, or no request would find it.
    var from: usize = bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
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

const ListMode = enum { every4, all, only1, p0_and_p2, half, pcts };
const ListDamage = enum { none, swapped, outside, rows, rows_late, v2_lie };
const ListSpec = struct {
    rgs: usize = 4, pages: usize = 8, rows: usize = 8, dim: usize = 128,
    v2: bool = false, oi: bool = true, dict: bool = false, mode: ListMode = .every4, damage: ListDamage = .none,
    created_by: ?[]const u8 = "parquet-cpp-arrow version 24.0.0", cross: bool = false, cross_late: bool = false,
};
fn putLen(a: std.mem.Allocator, out: *std.ArrayList(u8), s: []const u8) !void {
    try out.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(s.len))));
    try out.appendSlice(a, s);
}
fn packLevels(a: std.mem.Allocator, vals: []const u32, bw: u5) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    var x = ((vals.len + 7) / 8 << 1) | 1;
    while (true) : (x >>= 7) {
        try out.append(a, @as(u8, @intCast(x & 0x7f)) | @as(u8, if (x > 0x7f) 0x80 else 0));
        if (x <= 0x7f) break;
    }
    const buf = try out.addManyAsSlice(a, (vals.len + 7) / 8 * bw);
    @memset(buf, 0);
    for (vals, 0..) |v, i| buf[(i / 8) * bw + ((i % 8) * bw) / 8] |= @truncate(v << @intCast(((i % 8) * bw) % 8));
    return out.items;
}
fn putPage(a: std.mem.Allocator, buf: *std.ArrayList(u8), enc: schema.Encoding, n: usize, pay: []const u8,
    v2: ?schema.DataPageHeaderV2, dict_n: ?i32, first_row: usize) !schema.PageLocation {
    const start: i64 = @intCast(buf.items.len);
    const pl: i32 = @intCast(pay.len);
    const hdr: schema.PageHeader = if (dict_n) |dn| .{ .type = .DICTIONARY_PAGE, .uncompressed_page_size = pl,
        .compressed_page_size = pl, .crc = null, .data_page_header = null, .data_page_header_v2 = null,
        .dictionary_page_header = .{ .num_values = dn, .encoding = .PLAIN, .is_sorted = null } }
    else if (v2) |h| .{ .type = .DATA_PAGE_V2, .uncompressed_page_size = pl, .compressed_page_size = pl,
        .crc = null, .dictionary_page_header = null, .data_page_header = null, .data_page_header_v2 = h }
    else .{ .type = .DATA_PAGE, .uncompressed_page_size = pl, .compressed_page_size = pl, .crc = null,
        .dictionary_page_header = null, .data_page_header_v2 = null, .data_page_header = .{ .num_values = @intCast(n),
            .encoding = enc, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE } };
    var hw: thrift.Writer = .init(a);
    try hdr.write(&hw);
    try buf.appendSlice(a, hw.bytes());
    try buf.appendSlice(a, pay);
    return .{ .offset = start, .compressed_page_size = @intCast(@as(i64, @intCast(buf.items.len)) - start),
        .first_row_index = @intCast(first_row) };
}
fn addChunk(a: std.mem.Allocator, chunks: *std.ArrayList(schema.ColumnChunk), ty: schema.Type,
    path: []const []const u8, encs: []const schema.Encoding, nvals: usize, off_i: i64, end_len: usize,
    dict_off: ?i64, st: ?schema.Statistics) !void {
    const sz: i64 = @intCast(@as(i64, @intCast(end_len)) - (dict_off orelse off_i));
    try chunks.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
        .type = ty, .encodings = .fromOwnedSlice(try a.dupe(schema.Encoding, encs)),
        .path_in_schema = .fromOwnedSlice(try a.dupe([]const u8, path)), .codec = .UNCOMPRESSED,
        .num_values = @intCast(nvals), .total_uncompressed_size = sz, .total_compressed_size = sz,
        .data_page_offset = off_i, .index_page_offset = null, .dictionary_page_offset = dict_off,
        .statistics = st } });
}
fn se(name: []const u8, ty: ?schema.Type, rep: ?schema.FieldRepetitionType, kids: ?i32,
    lt: ?schema.LogicalType, ct: ?schema.ConvertedType) schema.SchemaElement {
    return .{ .name = name, .type = ty, .type_length = null, .repetition_type = rep, .num_children = kids,
        .logical_type = lt, .converted_type = ct, .scale = null, .precision = null, .field_id = null };
}
fn writeListIndexed(a: std.mem.Allocator, spec: ListSpec) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    try buf.appendSlice(a, "PAR1");
    const nc: usize = if (spec.dict) 4 else 3;
    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.appendSlice(a, (&[_]schema.SchemaElement{
        se("schema", null, null, @intCast(nc), null, null),
        se("id", .INT64, .REQUIRED, null, null, null),
        se("tag", .BYTE_ARRAY, .REQUIRED, null, .{ .STRING = .{} }, .UTF8),
        se("emb", null, .OPTIONAL, 1, .{ .LIST = .{} }, .LIST),
        se("list", null, .REPEATED, 1, null, null),
        se("element", .FLOAT, .OPTIONAL, null, null, null),
        se("cat", .BYTE_ARRAY, .REQUIRED, null, .{ .STRING = .{} }, .UTF8),
    })[0 .. if (spec.dict) 7 else 6]);
    var meta: schema.FileMetaData = .{ .version = if (spec.v2) 2 else 1, .schema = items,
        .num_rows = 0, .created_by = spec.created_by, .row_groups = .empty };
    const emb_oi = try a.alloc([]schema.PageLocation, spec.rgs);
    const rg_rows = spec.pages * spec.rows;
    var base: usize = 0;
    for (0..spec.rgs) |rg_i| {
        const rg_start: i64 = @intCast(buf.items.len);
        var chunks: std.ArrayList(schema.ColumnChunk) = .empty;
        const id_off: i64 = @intCast(buf.items.len);
        var id_pay: std.ArrayList(u8) = .empty;
        var tag_pay: std.ArrayList(u8) = .empty;
        for (0..rg_rows) |r| {
            const pg = r / spec.rows;
            const hit = switch (spec.mode) {
                .every4 => pg % 4 == 1, .all => true, .only1 => pg == 1, .p0_and_p2 => pg == 0 or pg == 2,
                .half => pg % 2 == 0, .pcts => r < ([_]usize{ 16, 18, 20, 18, 16 })[rg_i % 5],
            };
            try id_pay.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(i64, @intCast(base + r))));
            try putLen(a, &tag_pay, if (hit) "k-in" else "k-out");
        }
        _ = try putPage(a, &buf, .PLAIN, rg_rows, id_pay.items, null, null, 0);
        try addChunk(a, &chunks, .INT64, &.{"id"}, &.{.PLAIN}, rg_rows, id_off, buf.items.len, null, null);
        const tag_off: i64 = @intCast(buf.items.len);
        _ = try putPage(a, &buf, .PLAIN, rg_rows, tag_pay.items, null, null, 0);
        try addChunk(a, &chunks, .BYTE_ARRAY, &.{"tag"}, &.{.PLAIN}, rg_rows, tag_off, buf.items.len, null, null);
        const emb_off: i64 = @intCast(buf.items.len);
        const locs = try a.alloc(schema.PageLocation, spec.pages);
        var nvals: usize = 0;
        for (0..spec.pages) |pg| {
            var reps: std.ArrayList(u32) = .empty;
            var defs: std.ArrayList(u32) = .empty;
            var vals: std.ArrayList(u8) = .empty;
            var nulls: i32 = 0;
            if ((spec.cross and pg == 1) or (spec.cross_late and pg == 3)) for (spec.dim / 2..spec.dim) |d| {
                try reps.append(a, 1);
                try defs.append(a, 3);
                const fv: f32 = @floatFromInt(((base + (pg - 1) * spec.rows + spec.rows - 1) * 7 + d) % 17 + 1);
                try vals.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @bitCast(fv))));
            };
            for (0..spec.rows) |r| if (r == 0 or (r == 1 and spec.rows > 1)) {
                try reps.append(a, 0);
                try defs.append(a, @intFromBool(r == 1));
                nulls += 1;
            } else for (0..if (((spec.cross and pg == 0) or (spec.cross_late and pg == 2)) and
                r == spec.rows - 1) spec.dim / 2 else spec.dim) |d| {
                try reps.append(a, @intFromBool(d > 0));
                if (r == 2 and d == 1 and spec.dim > 1) {
                    try defs.append(a, 2);
                    nulls += 1;
                } else {
                    try defs.append(a, 3);
                    const fv: f32 = @floatFromInt(((base + pg * spec.rows + r) * 7 + d) % 17 + 1);
                    try vals.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @bitCast(fv))));
                }
            };
            const rb = try packLevels(a, reps.items, 1);
            const db = try packLevels(a, defs.items, 2);
            var pay: std.ArrayList(u8) = .empty;
            if (spec.v2) try pay.appendSlice(a, rb) else try putLen(a, &pay, rb);
            if (spec.v2) try pay.appendSlice(a, db) else try putLen(a, &pay, db);
            try pay.appendSlice(a, vals.items);
            const v2h: ?schema.DataPageHeaderV2 = if (spec.v2) .{
                .num_values = @intCast(reps.items.len),
                .num_nulls = nulls,
                .num_rows = @intCast(if (spec.damage == .v2_lie and pg == 2)
                    spec.rows + 1
                else if (spec.damage == .v2_lie and pg == 6)
                    spec.rows - 1
                else
                    spec.rows),
                .encoding = .PLAIN,
                .repetition_levels_byte_length = @intCast(rb.len),
                .definition_levels_byte_length = @intCast(db.len),
                .is_compressed = false,
            } else null;
            locs[pg] = try putPage(a, &buf, .PLAIN, reps.items.len, pay.items, v2h, null, pg * spec.rows);
            nvals += reps.items.len;
        }
        switch (spec.damage) {
            .none, .v2_lie => {},
            .swapped => std.mem.swap(schema.PageLocation, &locs[0], &locs[1]),
            .outside => locs[locs.len - 1].compressed_page_size += 1024,
            .rows => for (locs[1..], 1..) |*p, i| { p.first_row_index += @intCast(i % 2); },
            .rows_late => locs[2].first_row_index += 1,
        }
        emb_oi[rg_i] = locs;
        try addChunk(a, &chunks, .FLOAT, &.{ "emb", "list", "element" }, &.{ .PLAIN, .RLE }, nvals,
            emb_off, buf.items.len, null, null);
        if (spec.dict) {
            const kept = rg_i == spec.rgs - 1;
            const doff: i64 = @intCast(buf.items.len);
            var dp: std.ArrayList(u8) = .empty;
            const ws: []const []const u8 = if (kept) &.{"keep"} else &.{ "aaa", "drop", "zzz" };
            for (ws) |w| try putLen(a, &dp, w);
            _ = try putPage(a, &buf, .PLAIN, 0, dp.items, null, if (kept) 1 else 3, 0);
            var cp: std.ArrayList(u8) = .empty;
            try cp.append(a, if (kept) 0 else 2);
            if (!kept) {
                const ix = try a.alloc(u32, rg_rows);
                for (ix, 0..) |*v, r| v.* = if (r == 0) 0 else if (r == 1) 2 else 1;
                try cp.appendSlice(a, try packLevels(a, ix, 2));
            }
            const coff: i64 = @intCast(buf.items.len);
            _ = try putPage(a, &buf, .PLAIN_DICTIONARY, rg_rows, cp.items, null, null, 0);
            try addChunk(a, &chunks, .BYTE_ARRAY, &.{"cat"}, &.{.PLAIN_DICTIONARY}, rg_rows, coff, buf.items.len,
                doff, .{ .min_value = if (kept) "keep" else "aaa", .max_value = if (kept) "keep" else "zzz",
                    .null_count = 0 });
        }
        try meta.row_groups.append(a, .{ .columns = chunks, .num_rows = @intCast(rg_rows),
            .total_byte_size = @intCast(@as(i64, @intCast(buf.items.len)) - rg_start) });
        base += rg_rows;
    }
    if (spec.oi) for (meta.row_groups.items, emb_oi) |*rg, locs| {
        var ow: thrift.Writer = .init(a);
        try (schema.OffsetIndex{ .page_locations = .fromOwnedSlice(locs) }).write(&ow);
        rg.columns.items[2].offset_index_offset = @intCast(buf.items.len);
        rg.columns.items[2].offset_index_length = @intCast(ow.bytes().len);
        try buf.appendSlice(a, ow.bytes());
    };
    meta.num_rows = @intCast(base);
    var fw: thrift.Writer = .init(a);
    try meta.write(&fw);
    try buf.appendSlice(a, fw.bytes());
    try buf.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(fw.bytes().len))));
    try buf.appendSlice(a, "PAR1");
    return buf.items;
}
fn knobs(on: bool) void {
    chosen.least_here = if (on) 1 else 64 << 10;
    remote.gap_here = if (on) 0 else null;
    remote.filter_spared_here = if (on) 1 else null;
}
fn serveListBytes(f: *Fixture, bytes: []const u8) !void {
    try f.server.start(t.allocator);
    errdefer f.server.deinit();
    f.bytes = try t.allocator.dupe(u8, bytes);
    errdefer t.allocator.free(f.bytes);
    try f.server.serveBytes("obj", f.bytes);
    f.env = .{ "AWS_ACCESS_KEY_ID=fake-access", "AWS_SECRET_ACCESS_KEY=sk", "AWS_REGION=us-east-1",
        try std.fmt.bufPrintSentinel(&f.endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{f.server.port}, 0) };
    f.transport = .{ .gpa = t.allocator, .io = t.io, .env = @import("../../core/system.zig").testEnv(&f.env) };
    f.budget = .{ .limit = std.math.maxInt(usize) };
    f.endings = .init(t.allocator, &f.budget, read.Endings.usual);
    f.transport.tail = try indexedTail(f.bytes);
}
fn evalIds(comptime p02: bool) C.Evaluator {
    return .{ .ctx = undefined, .evaluate = struct {
        fn f(_: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
            const out = try lease.allocator.alloc(bool, tile.len);
            for (tile.columns[0].data.int, out) |v, *b|
                b.* = if (p02) v < 7 or (v >= 16 and v < 23) else @mod(@divFloor(v, 8), 4) == 1;
            return .{ .data = .{ .boolean = out } };
        }
    }.f };
}
fn openListReader(a: std.mem.Allocator, f: *Fixture, win: usize, lease: C.Lease, workers: usize,
    ev: C.Evaluator) !C.Reader {
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(2) },
        .window = .{ .bytes = win, .segments = workers, .jobs = @max(2, workers * 2) },
        .filter = .{ .program = .of(0), .reads = &.{.of(0)}, .only = &.{}, .implied = false } };
    return read.open(&f.transport, lease, try read.describe(&f.transport, a, t.allocator, &f.endings, url),
        p, workers, &.{}, ev, .{});
}
fn askFilter(a: std.mem.Allocator, f: *Fixture, sql: []const u8, least: usize, spared: usize, st: anytype) !Asked {
    remote.filter_spared_here = spared;
    defer remote.filter_spared_here = null;
    return ask(a, f, sql, least, st);
}
test "engine read: filter-first handles V1/V2 lists, damaged indexes, empty, no-index, full, and tight memory" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var qvec: std.ArrayList(u8) = .empty;
    for (0..128) |d| try qvec.appendSlice(a, if (d > 0) ",1.0" else "1.0");
    const sqls = [_][]const u8{
        "SELECT id, emb FROM '" ++ url ++ "' WHERE tag LIKE '%in%'",
        try std.fmt.allocPrint(a, "SELECT id, cosine_distance(emb, [{s}]) AS d FROM '{s}' " ++
            "WHERE tag LIKE '%in%' AND id % 8 BETWEEN 3 AND 5 ORDER BY d, id LIMIT 5", .{ qvec.items, url }),
        "SELECT id, emb FROM '" ++ url ++ "' WHERE tag LIKE '%none%'",
        "SELECT id, emb FROM '" ++ url ++ "' WHERE cat = 'keep' AND tag LIKE '%in%'",
    };
    const Check = enum {
        pruned, empty_pruned, no_ff, all_kept, ignored_idx, contradicted, feeds_pin, dict_due, dict_left, v2_lie,
    };
    const table = [_]struct { s: ListSpec = .{}, sql: u2 = 0, env: ?[*:0]const u8 = null, w: usize = 1,
        all: bool = false, req: usize = 2 << 20, c: Check }{
        .{ .c = .pruned }, .{ .s = .{ .v2 = true }, .w = 4, .c = .pruned },
        .{ .sql = 1, .c = .pruned }, .{ .all = true, .c = .no_ff },
        .{ .sql = 2, .c = .empty_pruned }, .{ .s = .{ .rgs = 1, .oi = false }, .c = .no_ff },
        .{ .s = .{ .rgs = 8, .mode = .all }, .env = "ZPQ_S3_IN_FLIGHT=1", .c = .all_kept },
        .{ .s = .{ .rgs = 1, .pages = 4, .mode = .only1, .damage = .swapped }, .c = .ignored_idx },
        .{ .s = .{ .rgs = 1, .pages = 4, .mode = .only1, .damage = .outside }, .c = .ignored_idx },
        .{ .s = .{ .rgs = 1, .pages = 4, .mode = .only1, .damage = .rows }, .c = .contradicted },
        .{ .s = .{ .rgs = 1, .pages = 4, .v2 = true, .mode = .only1, .damage = .rows }, .c = .contradicted },
        .{ .s = .{ .rgs = 1, .v2 = true, .damage = .v2_lie }, .c = .v2_lie },
        .{ .s = .{ .rgs = 2, .dim = 64 }, .env = "ZPQ_S3_WINDOW_KIB=12", .w = 4, .c = .pruned },
        .{ .s = .{ .rgs = 2, .dim = 64, .mode = .all }, .env = "ZPQ_S3_WINDOW_KIB=12", .w = 4, .c = .feeds_pin },
        .{ .s = .{ .rgs = 4, .dict = true, .mode = .every4 }, .sql = 3, .env = "ZPQ_S3_WINDOW_KIB=20",
            .req = 1024, .c = .dict_due },
        .{ .s = .{ .rgs = 4, .dict = true, .mode = .every4, .oi = false }, .sql = 3, .env = "ZPQ_S3_WINDOW_KIB=20",
            .req = 1024, .c = .dict_left },
        .{ .s = .{ .dim = 4 }, .c = .no_ff },
    };
    for (table, 0..) |row, ri| {
        errdefer std.debug.print("row {d} {t}\n", .{ ri, row.c });
        var f: Fixture = undefined;
        try serveListBytes(&f, try writeListIndexed(a, row.s));
        defer f.deinit();
        f.transport.request = row.req;
        var env: [5:null]?[*:0]const u8 = .{ f.env[0], f.env[1], f.env[2], f.env[3], row.env };
        if (row.env != null) f.transport.env = @import("../../core/system.zig").testEnv(&env);
        const whole = try askFilter(a, &f, sqls[row.sql], off, off, one);
        inline for (.{ counts.What.filter_first, .fetched_in_part, .filter_pruned, .index_contradicted,
            .ruled_out_by_dictionary }) |w| _ = counts.take(w);
        const got = if (row.all)
            try askFilter(a, &f, sqls[row.sql], 1, 1, .{ .workers = row.w, .memory = 64 << 20, .scan_all = true })
        else
            try askFilter(a, &f, sqls[row.sql], 1, 1, .{ .workers = row.w, .memory = 64 << 20 });
        if (row.c == .v2_lie) {
            const sa = .{ .workers = 1, .memory = 64 << 20, .scan_all = true };
            try t.expectEqualStrings("UnexpectedPage", whole.text);
            try t.expectEqualStrings("UnexpectedPage", (try askFilter(a, &f, sqls[row.sql], 1, 1, sa)).text);
            try t.expectEqualStrings("UnexpectedPage", got.text);
            continue;
        }
        try t.expectEqualStrings(whole.text, got.text);
        switch (row.c) {
            .pruned => try t.expect(counts.take(.filter_first) > 0 and counts.take(.fetched_in_part) > 0 and
                counts.take(.index_contradicted) == 0 and got.bytes < whole.bytes),
            .empty_pruned => try t.expect(got.text.len == 0 and counts.take(.filter_pruned) == 4 and
                got.bytes < whole.bytes),
            .no_ff => try t.expect(counts.take(.filter_first) == 0 and counts.take(.fetched_in_part) == 0 and
                (row.all or (got.gets == whole.gets and got.bytes == whole.bytes))),
            .all_kept => try t.expect(got.bytes == whole.bytes and got.gets < whole.gets + 8),
            .ignored_idx => try t.expectEqual(0, counts.take(.index_contradicted)),
            .contradicted => try t.expect(counts.take(.index_contradicted) > 0),
            .feeds_pin => try t.expect(got.bytes <= whole.bytes),
            .dict_due => try t.expect(counts.take(.ruled_out_by_dictionary) == 3 and counts.take(.filter_first) > 0 and
                counts.take(.fetched_in_part) > 0 and got.bytes < whole.bytes),
            .dict_left => try t.expect(counts.take(.ruled_out_by_dictionary) == 3 and counts.take(.filter_first) == 0),
            .v2_lie => unreachable,
        }
    }
    const b = try writeListIndexed(a, .{ .pages = 4, .rgs = 1, .mode = .p0_and_p2, .damage = .rows_late });
    var f: Fixture = undefined;
    try serveListBytes(&f, b);
    defer f.deinit();
    knobs(true);
    defer knobs(false);
    const r = try openListReader(a, &f, 64 << 20, .{ .allocator = t.allocator, .bytes = 64 << 20, .rows = 8 },
        1, evalIds(true));
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    var seen: ?anyerror = null;
    while (true) { _ = r.nextTile(0, .{}) catch |err| { seen = err; break; } orelse break; }
    try t.expectEqual(@as(?anyerror, error.IndexDisagrees), seen);
}
fn waitFlag(flag: *std.atomic.Value(bool), ms: usize) bool {
    var w: usize = 0;
    while (!flag.load(.acquire) and w < ms) : (w += 5) std.Io.sleep(t.io, .fromMilliseconds(5), .awake) catch break;
    return flag.load(.acquire);
}
fn waitPiecesHere(rem: *remote.Remote) !void {
    var w: usize = 0;
    while (w < 5000) : (w += 5) {
        rem.lock.lockUncancelable(t.io);
        const ok = rem.pieces[0].state == .here and rem.pieces[1].state == .here;
        rem.lock.unlock(t.io);
        if (ok) return;
        try std.Io.sleep(t.io, .fromMilliseconds(5), .awake);
    }
    return error.PiecesNotReady;
}
const Gate = struct {
    var reached: std.atomic.Value(bool) = .init(false);
    var release: std.atomic.Value(bool) = .init(false);
    var all: bool = false;
    fn reset(any: bool) void {
        reached.store(false, .release);
        release.store(false, .release);
        all = any;
    }
    fn hook(rg: usize, helper: bool) void {
        if (all or (rg == 1 and helper)) { reached.store(true, .release); _ = waitFlag(&release, 5000); }
    }
};
const WorkerJob = struct {
    reader: C.Reader, id: usize, seg: usize, stop: bool = false, gate: bool = false,
    done: std.atomic.Value(bool) = .init(false), err: ?anyerror = null, got_null: bool = false,
    fn run(j: *WorkerJob) void {
        if (j.gate) remote.on_decide_unlocked = Gate.hook;
        defer if (j.gate) { remote.on_decide_unlocked = null; };
        defer j.done.store(true, .release);
        if (!(j.reader.segment(j.id, j.seg) catch |err| { j.err = err; return; })) return;
        if (j.stop) {
            j.got_null = (j.reader.nextTile(j.id, .{ .stop = true }) catch |err| { j.err = err; return; }) == null;
        } else while (j.reader.nextTile(j.id, .{}) catch |err| { j.err = err; return; }) |_| {}
    }
};
test "engine read: owner stop waits while a helper is deciding its row group" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    knobs(true);
    defer knobs(false);
    Gate.reset(false);
    var f: Fixture = undefined;
    try serveListBytes(&f, try writeListIndexed(arena.allocator(), .{ .rgs = 2 }));
    defer f.deinit();
    f.server.hold_min_len, f.server.hold_gets = .{ 2000, true };
    const r = try openListReader(arena.allocator(), &f, 1 << 20,
        .{ .allocator = t.allocator, .bytes = 64 << 20 }, 2, evalIds(false));
    defer r.deinit();
    var ahead: Ahead = .{ .reader = r };
    const pt = try std.Thread.spawn(.{}, Ahead.run, .{&ahead});
    defer pt.join();
    defer r.close();
    defer f.server.release_gets.store(true, .release);
    try waitPiecesHere(@ptrCast(@alignCast(r.ctx)));
    var helper: WorkerJob = .{ .reader = r, .id = 0, .seg = 0, .gate = true };
    const ht = try std.Thread.spawn(.{}, WorkerJob.run, .{&helper});
    defer ht.join();
    defer Gate.release.store(true, .release);
    try t.expect(waitFlag(&Gate.reached, 5000));
    var owner: WorkerJob = .{ .reader = r, .id = 1, .seg = 1, .stop = true };
    const ot = try std.Thread.spawn(.{}, WorkerJob.run, .{&owner});
    defer ot.join();
    try std.Io.sleep(t.io, .fromMilliseconds(25), .awake);
    try t.expect(!owner.done.load(.acquire));
    Gate.release.store(true, .release);
    try t.expect(waitFlag(&owner.done, 5000) and owner.err == null and owner.got_null);
    f.server.release_gets.store(true, .release);
    try t.expect(waitFlag(&helper.done, 5000) and waitFlag(&ahead.done, 5000) and helper.err == null);
}
fn openTightPair(a: std.mem.Allocator, f: *Fixture) !C.Reader {
    const bytes = try writeListIndexed(a, .{ .rgs = 2, .pages = 4, .dim = 256, .mode = .all });
    try serveListBytes(f, bytes);
    const rg0 = (try metadata.open(a, bytes)).row_groups.items[0].columns.items;
    const one_rg: usize = @intCast(rg0[0].meta_data.?.total_compressed_size +
        rg0[2].meta_data.?.total_compressed_size);
    return openListReader(a, f, one_rg * 3, .{ .allocator = t.allocator, .bytes = one_rg * 2 + 8192, .rows = 8 },
        2, all_pass);
}
test "engine read: pump stays alive while an unsure row group waits for an earlier held one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    knobs(true);
    defer knobs(false);
    var f: Fixture = undefined;
    const r = try openTightPair(arena.allocator(), &f);
    defer f.deinit();
    defer r.deinit();
    var ahead: Ahead = .{ .reader = r };
    const pt = try std.Thread.spawn(.{}, Ahead.run, .{&ahead});
    defer pt.join();
    defer r.close();
    try waitPiecesHere(@ptrCast(@alignCast(r.ctx)));
    try t.expect(try r.segment(0, 0) and (try r.nextTile(0, .{})) != null);
    var w1: WorkerJob = .{ .reader = r, .id = 1, .seg = 1 };
    const t1 = try std.Thread.spawn(.{}, WorkerJob.run, .{&w1});
    defer t1.join();
    try std.Io.sleep(t.io, .fromMilliseconds(25), .awake);
    try t.expect(!w1.done.load(.acquire) and !ahead.done.load(.acquire));
    _ = try r.nextTile(0, .{ .stop = true });
    try t.expect(waitFlag(&w1.done, 5000) and waitFlag(&ahead.done, 5000) and w1.err == null);
}
test "engine read: LIMIT met while owner of a later piece waits for room" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    knobs(true);
    defer knobs(false);
    Gate.reset(true);
    var f: Fixture = undefined;
    const r = try openTightPair(arena.allocator(), &f);
    defer f.deinit();
    defer r.deinit();
    defer r.close();
    const rem: *remote.Remote = @ptrCast(@alignCast(r.ctx));
    var w1: WorkerJob = .{ .reader = r, .id = 1, .seg = 1, .gate = true };
    const t1 = try std.Thread.spawn(.{}, WorkerJob.run, .{&w1});
    defer t1.join();
    defer Gate.release.store(true, .release);
    try std.Io.sleep(t.io, .fromMilliseconds(50), .awake);
    rem.lock.lockUncancelable(t.io);
    while (rem.claim(null)) |q| rem.arrive(q, rem.fetch(q));
    rem.lock.unlock(t.io);
    try t.expect(waitFlag(&Gate.reached, 5000));
    try t.expect(try r.segment(0, 0) and (try r.nextTile(0, .{})) != null);
    Gate.release.store(true, .release);
    for (0..1000) |_| {
        rem.lock.lockUncancelable(t.io);
        const waiting = rem.pieces[1].state == .here;
        rem.lock.unlock(t.io);
        if (waiting) break;
        try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
    } else return error.OwnerDidNotWait;
    try std.Io.sleep(t.io, .fromMilliseconds(20), .awake);
    r.vtable.until(r.ctx, 0);
    _ = try r.nextTile(0, .{ .stop = true });
    try t.expect(waitFlag(&w1.done, 5000) and w1.err == null and rem.paid == 0 and rem.held == 0);
}
test "engine read: deciding ahead issues more payload GETs than workers across 200 row groups" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try serveListBytes(&f, try writeListIndexed(a, .{ .rgs = 200, .rows = 4, .dim = 64, .mode = .pcts }));
    defer f.deinit();
    var env: [5:null]?[*:0]const u8 = .{ f.env[0], f.env[1], f.env[2], f.env[3], "ZPQ_S3_IN_FLIGHT=32" };
    f.transport.env = @import("../../core/system.zig").testEnv(&env);
    const sql = "SELECT id, emb FROM '" ++ url ++ "' WHERE tag LIKE '%in%'";
    const whole = try askFilter(a, &f, sql, off, off, .{ .workers = 2, .memory = 64 << 20 });
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 2, .all_workers = true, .memory = 64 << 20 }, &f.transport, null);
    defer q.deinit();
    f.server.hold_min_len, f.server.hold_gets = .{ 1000, true };
    f.server.max_waiting.store(0, .release);
    const before = f.server.get_bytes;
    const Job = struct {
        a: std.mem.Allocator, q: *query.Query, text: []const u8 = "", err: ?anyerror = null,
        done: std.atomic.Value(bool) = .init(false),
        fn run(j: *@This()) void {
            defer j.done.store(true, .release);
            knobs(true);
            defer knobs(false);
            var out: std.Io.Writer.Allocating = .init(j.a);
            var sink: query.jsonl.Sink = .init(j.q.schema(), &out.writer, null);
            _ = j.q.run(t.allocator, sink.sink()) catch |err| { j.err = err; return; };
            j.text = out.written();
        }
    };
    var job: Job = .{ .a = a, .q = &q };
    const jt = try std.Thread.spawn(.{}, Job.run, .{&job});
    defer jt.join();
    defer f.server.release_gets.store(true, .release);
    var w: usize = 0;
    while (f.server.gets_waiting.load(.acquire) < 8 and w < 5000) : (w += 5)
        try std.Io.sleep(t.io, .fromMilliseconds(5), .awake);
    const peak = f.server.max_waiting.load(.acquire);
    f.server.release_gets.store(true, .release);
    try t.expect(waitFlag(&job.done, 10_000) and job.err == null and peak >= 8 and
        f.server.get_bytes - before < whole.bytes);
    try t.expectEqualStrings(whole.text, job.text);
}

test "engine read: list OffsetIndex allowlist guards S3 and drops untrusted indexes on copy" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var qvec: std.ArrayList(u8) = .empty;
    for (0..128) |d| try qvec.appendSlice(a, if (d > 0) ",1.0" else "1.0");
    const row_sql = "SELECT id, emb FROM '" ++ url ++ "' WHERE id = 7";
    var whole_ref: []const u8 = "";
    var raw_rs40: []const u8 = "";
    for ([_]?[]const u8{
        "parquet-rs version 40.0.0",
        "hyparquet",
        "parquet-go version latest",
        "zpq version 0.7.1",
        null,
    }, 0..) |writer, wi| {
        const raw = try writeListIndexed(a, .{
            .rgs = 1, .pages = 4, .rows = 8, .dim = 128, .oi = true, .cross = true, .created_by = writer,
        });
        if (wi == 0) raw_rs40 = raw;
        var f: Fixture = undefined;
        try serveListBytes(&f, raw);
        defer f.deinit();
        const whole = try askFilter(a, &f, row_sql, off, off, one);
        if (wi == 0) {
            whole_ref = whole.text;
            try t.expectEqual(@as(usize, 128), std.mem.count(u8, whole.text, ","));
        }
        inline for (.{ counts.What.filter_first, .fetched_in_part }) |w| _ = counts.take(w);
        const got = try askFilter(a, &f, row_sql, 1, 1, one);
        try t.expectEqualStrings(whole.text, got.text);
        try t.expectEqual(@as(u64, 0), counts.take(.filter_first));
        try t.expectEqual(@as(u64, 0), counts.take(.fetched_in_part));
        if (wi == 0) for ([_][]const u8{
            "SELECT count(emb) AS n FROM '" ++ url ++ "' WHERE id >= 0",
            try std.fmt.allocPrint(a,
                "SELECT id FROM '{s}' WHERE cosine_distance(emb, [{s}]) >= 0 ORDER BY id", .{ url, qvec.items }),
        }) |sql| {
            try t.expectEqualStrings((try askFilter(a, &f, sql, off, off, one)).text,
                (try askFilter(a, &f, sql, 1, 1, one)).text);
        };
    }
    // V2 pages with a list continuing across page 0 -> page 1 (hyparquet 0.16.9 shape), full memory and Feed.
    const hy_v2 = try writeListIndexed(a, .{
        .rgs = 1, .pages = 4, .rows = 8, .dim = 128, .v2 = true, .oi = true, .cross = true, .created_by = "hyparquet",
    });
    var fv: Fixture = undefined;
    try serveListBytes(&fv, hy_v2);
    defer fv.deinit();
    const all_sql = "SELECT id, emb FROM '" ++ url ++ "' ORDER BY id";
    const want_row = try askFilter(a, &fv, row_sql, off, off, one);
    const want_all = try askFilter(a, &fv, all_sql, off, off, one);
    try t.expectEqual(@as(usize, 128), std.mem.count(u8, want_row.text, ","));
    try t.expectEqual(@as(usize, 32), std.mem.count(u8, want_all.text, "\n"));
    const sa = .{ .workers = 1, .memory = 64 << 20, .scan_all = true };
    try t.expectEqualStrings(want_row.text, (try askFilter(a, &fv, row_sql, 1, 1, sa)).text);
    try t.expectEqualStrings(want_all.text, (try askFilter(a, &fv, all_sql, 1, 1, sa)).text);
    var feed_env: [5:null]?[*:0]const u8 = .{ fv.env[0], fv.env[1], fv.env[2], fv.env[3], "ZPQ_S3_WINDOW_KIB=12" };
    fv.transport.env = @import("../../core/system.zig").testEnv(&feed_env);
    try t.expectEqualStrings(want_row.text, (try askFilter(a, &fv, row_sql, 1, 1, one)).text);
    try t.expectEqualStrings(want_all.text, (try askFilter(a, &fv, all_sql, 1, 1, one)).text);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const trusted = try writeListIndexed(a, .{ .rgs = 1, .pages = 4, .rows = 8, .dim = 128, .oi = true });
    for ([_]struct { name: []const u8, bytes: []const u8, keep_oi: bool }{
        .{ .name = "rs40.parquet", .bytes = raw_rs40, .keep_oi = false },
        .{ .name = "ok.parquet", .bytes = trusted, .keep_oi = true },
    }) |case| {
        try tmp.dir.writeFile(t.io, .{ .sub_path = case.name, .data = case.bytes });
        const copy_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/{s}'", .{ dir_path, case.name });
        var q: query.Query = undefined;
        try q.init(t.allocator, copy_sql, .{ .copies = true, .workers = 1, .all_workers = true }, null, null);
        defer q.deinit();
        const ps = try @import("../output/parquet.zig").ParquetSink.init(t.allocator, q.schema(), q.parquetLayout());
        defer ps.deinit();
        ps.options.codec = .SNAPPY;
        _ = try q.run(t.allocator, ps.sink());
        try t.expect(ps.raw_rgs_copied > 0 and ps.chunks_recompressed > 0);
        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try t.expect(std.mem.startsWith(u8, dm.created_by.?, "zpq version "));
        const emb = dm.row_groups.items[0].columns.items[2];
        try t.expectEqual(case.keep_oi, emb.offset_index_offset != null);
        if (!case.keep_oi) {
            try t.expectEqual(null, emb.column_index_offset);
            var f2: Fixture = undefined;
            try serveListBytes(&f2, ps.committed);
            defer f2.deinit();
            f2.transport.tail = 8 + std.mem.readInt(u32, ps.committed[ps.committed.len - 8 ..][0..4], .little);
            try t.expectEqualStrings(whole_ref, (try askFilter(a, &f2, row_sql, 1, 1, one)).text);
        }
    }
    // Copied files without original.created.by (parquet-concat shape) never return short cut rows on page 0 or later.
    for ([_]bool{ false, true }) |v2| {
        const rs59 = try writeListIndexed(a, .{
            .rgs = 1, .pages = 4, .rows = 8, .dim = 128, .v2 = v2, .oi = true,
            .cross = true, .cross_late = true, .created_by = "parquet-rs version 59.0.0",
        });
        var fc: Fixture = undefined;
        try serveListBytes(&fc, rs59);
        defer fc.deinit();
        const fname = if (v2) "rs59_v2.parquet" else "rs59_v1.parquet";
        try tmp.dir.writeFile(t.io, .{ .sub_path = fname, .data = rs59 });
        const local_path = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir_path, fname });
        const saved_tested = split.tested;
        split.tested = 1;
        defer split.tested = saved_tested;
        for ([_]usize{ 7, 23 }) |rid| {
            const s3_sql = try std.fmt.allocPrint(a, "SELECT id, emb FROM '{s}' WHERE id = {d}", .{ url, rid });
            const want = (try askFilter(a, &fc, s3_sql, off, off, one)).text;
            try t.expectEqual(@as(usize, 128), std.mem.count(u8, want, ","));
            for ([_]usize{ 1, 4 }) |workers| {
                const st = .{ .workers = workers, .memory = 64 << 20 };
                try t.expectEqualStrings(want, (try askFilter(a, &fc, s3_sql, 1, 1, st)).text);
                const d_sql = try std.fmt.allocPrint(
                    a, "SELECT id, emb FROM '{s}' WHERE id = {d}", .{ local_path, rid },
                );
                const got = try answer(a, d_sql, null, st);
                if (!v2 and workers == 4) {
                    try t.expect(std.mem.eql(u8, got, want) or std.mem.eql(u8, got, "IndexDisagrees"));
                } else try t.expectEqualStrings(want, got);
                const d_sa = .{ .workers = workers, .memory = 64 << 20, .scan_all = true };
                try t.expectEqualStrings(want, try answer(a, d_sql, null, d_sa));
            }
        }
    }
    // Allowlisted real Polars 2.2.0 multi-page fixture and Arrow2/Polars synthetic S3 pruning checks.
    var fp: Fixture = undefined;
    try serve(&fp, dir ++ "polars_list_pages.parquet");
    defer fp.deinit();
    fp.transport.tail = try indexedTail(fp.bytes);
    var mid_bytes: usize = 0;
    var end_bytes: usize = 0;
    for ([_]usize{ 20, 25 }) |rid| {
        const sql = try std.fmt.allocPrint(a, "SELECT id, emb FROM '{s}' WHERE id = {d}", .{ url, rid });
        const whole = try askFilter(a, &fp, sql, off, off, one);
        try t.expectEqual(@as(usize, 32), std.mem.count(u8, whole.text, ","));
        inline for (.{ counts.What.filter_first, .fetched_in_part, .index_contradicted }) |w| _ = counts.take(w);
        const got = try askFilter(a, &fp, sql, 1, 1, one);
        try t.expectEqualStrings(whole.text, got.text);
        const sa_opt = .{ .workers = 1, .memory = 64 << 20, .scan_all = true };
        try t.expectEqualStrings(whole.text, (try askFilter(a, &fp, sql, 1, 1, sa_opt)).text);
        try t.expect(counts.take(.filter_first) > 0 and counts.take(.fetched_in_part) > 0 and
            counts.take(.index_contradicted) == 0 and got.bytes < whole.bytes);
        if (rid == 20) mid_bytes = got.bytes else end_bytes = got.bytes;
    }
    try t.expect(mid_bytes < end_bytes);
    for ([_][]const u8{ "Arrow2 - Native Rust implementation of Arrow", "Polars" }) |writer| {
        const raw = try writeListIndexed(a, .{
            .rgs = 1, .pages = 4, .rows = 8, .dim = 128, .oi = true, .created_by = writer,
        });
        var ft: Fixture = undefined;
        try serveListBytes(&ft, raw);
        defer ft.deinit();
        const whole = try askFilter(a, &ft, row_sql, off, off, one);
        inline for (.{ counts.What.filter_first, .fetched_in_part, .index_contradicted }) |w| _ = counts.take(w);
        const got = try askFilter(a, &ft, row_sql, 1, 1, one);
        try t.expectEqualStrings(whole.text, got.text);
        try t.expect(counts.take(.filter_first) > 0 and counts.take(.fetched_in_part) > 0 and
            counts.take(.index_contradicted) == 0 and got.bytes < whole.bytes);
    }
}
