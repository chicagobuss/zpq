//! A filter evaluated inside the reader: the same rows and errors as without, but nothing is decoded for rejected rows.
const std = @import("std");
const t = std.testing;
const A = std.mem.Allocator;
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const query = @import("../query.zig");
const read = @import("../read.zig");
const helpers = @import("tiles_tests.zig");
const counts = @import("counts.zig");
const leavesAny = @import("cuts.zig").leavesAny;
const Page = @import("feed.zig").Page;
const Feeds = @import("feed.zig").Feeds;
const From = @import("tiles.zig").From;
const Tiles = @import("tiles.zig").Tiles;
const values = @import("../work/rows.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const File = helpers.File;

/// A filter that goes by the number of a row. So what it says of a value holds for that row alone. No plan has such a
/// one: here the plan says that it reads its column twice, and then nobody asks it for the entries of a dictionary.
const ByRow = struct {
    keep: []const bool,
    fails: ?usize = null,
    /// The one slot that it reads.
    slot: usize,

    fn evaluator(f: *const ByRow) C.Evaluator {
        return .{ .ctx = f, .evaluate = evaluate };
    }
    fn evaluate(ctx: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
        const f: *const ByRow = @ptrCast(@alignCast(ctx));
        for (tile.columns, 0..) |col, slot| try t.expectEqual(slot != f.slot, col.data == .omitted);
        const from: usize = @intCast(tile.first);
        if (f.fails) |row| if (row >= from and row < from + tile.len) return error.Overflow;
        return .{ .data = .{ .boolean = try lease.allocator.dupe(bool, f.keep[from..][0..tile.len]) } };
    }
};

/// One row group whose filter reads one slot, and what should come out of it.
const Case = struct {
    a: A,
    file: File,
    group: parquet.RowGroup,
    plan: C.ReadPlan,
    slot: usize,
    good: helpers.Text,
    /// The rows of the damaged pages.
    lost: std.ArrayList([2]usize) = .empty,

    fn init(a: A, file: File, n: usize, slot: usize) !Case {
        const reads = try a.dupe(C.ColumnId, &.{ file.columns[slot].column.id, file.columns[slot].column.id });
        var plan: C.ReadPlan = .{ .source = .of(0), .columns = file.columns, .mode = .codes };
        const good: helpers.Text = try .tiles(a, file, try file.group(a, plan, n), plan, 16 << 10, 0);
        plan.filter = .{ .program = .of(0), .reads = reads, .only = &.{}, .implied = false };
        return .{ .a = a, .file = file, .group = try file.group(a, plan, n), .plan = plan, .slot = slot, .good = good };
    }

    /// Damage page `n` of a slot, beyond its header. Returns its rows.
    fn damage(x: *Case, slot: usize, n: usize) ![2]usize {
        var from: usize = 0;
        for (0..n) |before| from += (try Page.read(try x.page(slot, before))).rows;
        const bytes = try x.page(slot, n);
        const p = try Page.read(bytes);
        const payload = p.size - try headerOf(bytes);
        @memset(bytes[p.size - payload ..], 0xff);
        const span = [2]usize{ from, from + p.rows };
        try x.lost.append(x.a, span);
        return span;
    }
    fn page(x: *Case, slot: usize, n: usize) ![]u8 {
        return helpers.page(x.file, x.group, x.plan, slot, n);
    }
    fn headerOf(bytes: []const u8) !usize {
        var r: @import("../../core/thrift.zig").Reader = .init(bytes);
        _ = try @import("../../core/schema.zig").PageHeader.read(&r);
        return r.pos;
    }

    /// Row by row, as the rule says it.
    fn want(x: *Case, f: ByRow) !struct { []const u8, enum { end, filter, page } } {
        var out: std.ArrayList(u8) = .empty;
        for (f.keep, 0..) |keep, row| {
            if (f.fails == row) return .{ out.items, .filter };
            if (!keep) continue;
            for (x.lost.items) |span| if (row >= span[0] and row < span[1]) return .{ out.items, .page };
            const starts = x.good.starts.items;
            const end = if (row + 1 < starts.len) starts[row + 1] else x.good.out.items.len;
            try out.print(x.a, "{d}:{s}", .{ row, x.good.out.items[starts[row]..end] });
        }
        return .{ out.items, .end };
    }

    fn check(x: *Case, f: ByRow, most: usize, fed: bool) !void {
        errdefer std.debug.print("tiles of {d}, fed: {}, fails: {?d}, lost: {any}\n", .{ most, fed, f.fails, x.lost.items });
        const rows, const end = try x.want(f);
        const feeds: *Feeds = try .init(t.allocator, .{ .mapped = x.file.bytes }, x.group, x.plan, 1, .full);
        defer feeds.deinit();
        const from: From = if (fed) .{ .feeds = feeds } else x.file.parts();
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20, .rows = most };
        var tiles: Tiles = .init(lease, 1, f.evaluator());
        defer tiles.deinit();
        var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
        defer scratch.deinit();
        var got: std.ArrayList(u8) = .empty;
        var row: usize = 0;
        const why: ?anyerror = while (row < x.group.segment.rows) {
            scratch.clear();
            const step = tiles.offer(&scratch, x.group, from, x.plan, row, &.{}) catch |err| break err;
            // However many it passes over, it comes back after one tile.
            try t.expect(step.rows > 0 and step.rows <= most);
            const first = row;
            row += step.rows;
            try t.expectEqual(std.mem.count(bool, f.keep[first..row], &.{true}), step.matched);
            const tile = if (step.next == .offer) step.next.offer.tile else {
                try t.expect(std.mem.indexOfScalar(bool, f.keep[first..row], true) == null);
                continue;
            };
            // All of them, or the words around those that are kept if that is no more than half.
            const some = std.mem.trim(bool, f.keep[first..row], &.{false});
            const before = some.ptr - f.keep[first..].ptr;
            const least = [2]usize{ before / 64 * 64, @min(step.rows, std.mem.alignForward(usize, before + some.len, 64)) };
            const around = if (least[1] - least[0] <= step.rows / 2) least else [2]usize{ 0, step.rows };
            try t.expectEqual(around, [2]usize{ tile.first - first, tile.first - first + tile.len });
            try t.expectEqual(x.plan.filter.?.program, tile.passed_filter.?);
            var one: helpers.Text = .{};
            try one.starts.appendNTimes(x.a, 0, @intCast(tile.first));
            try one.add(x.a, tile);
            var any = false;
            for (0..tile.len) |lane| if (C.isSet(tile.keep, lane)) {
                any = true;
                const at = @as(usize, @intCast(tile.first)) + lane;
                const starts = one.starts.items;
                const stop = if (at + 1 < starts.len) starts[at + 1] else one.out.items.len;
                try got.print(x.a, "{d}:{s}", .{ at, one.out.items[starts[at]..stop] });
            };
            try t.expect(any);
        } else null;
        try t.expectEqualStrings(rows, got.items);
        switch (end) {
            .end => try t.expectEqual(null, why),
            .filter => try t.expectEqual(@as(?anyerror, error.Overflow), why),
            .page => try t.expect(why != null and why.? != error.Overflow),
        }
    }

    fn all(x: *Case, f: ByRow, sizes: []const usize) !void {
        for (sizes) |most| for ([_]bool{ false, true }) |fed| try x.check(f, most, fed);
    }
};

test "engine read: damage counts from the next wanted row of its page on, and not at all if there is none" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sizes = [_]usize{ 16 << 10, 1 << 10, 64 };
    const Names = struct { damaged: bool = false, kept: []const usize, fails: ?usize = null, ends: []const u8 };
    var x: Case = try .init(a, try .open(a, helpers.texts), 0, 1);
    const from, const to = try x.damage(0, 1);
    try t.expect(to < x.group.segment.rows);
    for ([_]Names{
        // Before the damage, then only rejected rows to the end of its page, then one on a new page.
        .{ .kept = &.{ 100, to }, .ends = "end" },
        .{ .kept = &.{ 100, from - 1, to + 5 }, .ends = "end" },
        // Nothing before it, or nothing at all.
        .{ .kept = &.{to}, .ends = "end" },
        .{ .kept = &.{}, .ends = "end" },
        // A later row of the damaged page.
        .{ .kept = &.{ 100, from + 1500, to }, .ends = "page" },
        .{ .kept = &.{ 100, to - 1 }, .ends = "page" },
        // The filter fails behind damaged rows that it rejects, and behind one that it doesn't.
        .{ .kept = &.{ 100, to }, .fails = from + 2000, .ends = "filter" },
        .{ .kept = &.{ 100, from + 1999 }, .fails = from + 2000, .ends = "page" },
        .{ .kept = &.{ 100, from + 2001 }, .fails = from + 2000, .ends = "filter" },
    }, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        const keep = try a.alloc(bool, x.group.segment.rows);
        @memset(keep, false);
        for (case.kept) |row| keep[row] = true;
        const f: ByRow = .{ .keep = keep, .fails = case.fails, .slot = 1 };
        try t.expectEqualStrings(case.ends, @tagName((try x.want(f))[1]));
        try x.all(f, &sizes);
    }
}

test "engine read: a part of a filter reads its column only where the parts before it leave a row" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var x: Case = try .init(a, try .open(a, helpers.texts), 0, 1);
    const from, const to = try x.damage(0, 1);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "damaged.parquet", .data = x.file.bytes });
    const path = try tmp.dir.realPathFileAlloc(t.io, "damaged.parquet", a);
    // `n` is the number of the row, and no statistics say what CASE makes of it.
    for ([_]struct { usize, usize, enum { before, after }, bool }{
        .{ from, to, .before, true },
        .{ from, to, .after, false },
        .{ from + 1, to, .before, false },
        .{ from, to - 1, .before, false },
    }, 0..) |case, i| {
        const but = "CASE WHEN n >= {d} AND n < {d} THEN 0 ELSE 1 END = 1";
        const out = try std.fmt.allocPrint(a, but, .{ case[0], case[1] });
        const parts: [2][]const u8 = if (case[2] == .before) .{ out, "length(s) > 0" } else .{ "length(s) > 0", out };
        for ([_]usize{ 1, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
            errdefer std.debug.print("case {d}, {d} workers, scan_all: {}\n", .{ i, workers, scan_all });
            var got: [2][]const u8 = undefined;
            for (&got, [_][]const u8{ "ci/fixtures/parquet/" ++ helpers.texts, path }) |*one, file| {
                const sql = "SELECT count(*) AS c, count(DISTINCT s) AS d FROM '{s}' WHERE {s} AND {s}";
                const filled = try std.fmt.allocPrint(a, sql, .{ file, parts[0], parts[1] });
                one.* = try answer(a, filled, .{ .workers = workers, .scan_all = scan_all });
            }
            try t.expect(std.mem.startsWith(u8, got[0], "{\"c\":"));
            try t.expectEqual(case[3], std.mem.eql(u8, got[0], got[1]));
            try t.expectEqual(case[3], std.mem.startsWith(u8, got[1], "{\"c\":"));
        };
    }
}

test "engine read: a filter in the reader lets the same rows out, whatever is damaged and wherever it fails" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var rng: std.Random.DefaultPrng = .init(t.random_seed);
    const random = rng.random();
    var ends: [3]usize = @splat(0);
    var asked: usize = 0;
    for (0..60) |round| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        var file: File = if (round % 4 == 0) try .open(a, helpers.texts) else try helpers.paged(a);
        const slot = random.uintLessThan(usize, file.columns.len);
        // Of some columns, maybe the one that decides, only the levels are wanted.
        const columns = try a.dupe(C.ReadSlot, file.columns);
        const group = try file.group(a, .{ .source = .of(0), .columns = columns }, 0);
        for (columns) |*one| if (random.uintLessThan(u32, 3) == 0) {
            one.column.wants = .presence;
            // Damage in a page that nobody reads would be no error.
            if (try group.full(one.column)) one.column.wants = .value else asked += 1;
        };
        file.columns = columns;
        var x: Case = try .init(a, file, random.uintLessThan(usize, 2), slot);
        const keep = try a.alloc(bool, x.group.segment.rows);
        // In runs, so that whole pages and tiles have none, or few.
        const run = random.intRangeAtMost(usize, 1, keep.len);
        const share = ([_]u32{ 1, 5, 50 })[random.uintLessThan(usize, 3)];
        for (keep, 0..) |*k, row| k.* = (row / run) % 2 == round % 2 and random.uintLessThan(u32, 100) < share;
        if (random.uintLessThan(u32, 3) > 0) for (0..random.intRangeAtMost(usize, 1, 2)) |_| {
            const other = (slot + random.intRangeAtMost(usize, 1, file.columns.len - 1)) % file.columns.len;
            _ = try x.damage(other, random.uintLessThan(usize, 2));
        };
        const f: ByRow = .{
            .keep = keep,
            .fails = if (random.boolean()) random.uintLessThan(usize, keep.len) else null,
            .slot = slot,
        };
        ends[@backingInt((try x.want(f))[1])] += 1;
        try x.all(f, &.{ 16 << 10, 1 << 10, 64 });
    }
    for (ends) |n| try t.expect(n > 0);
    try t.expect(asked > 0);
}

/// 4096 rows of a key and of a column with three values in a dictionary, in one page whose codes have two bits each and
/// are all packed: code 3 is past the end of the dictionary.
fn packedCodes(a: A, dir: []const u8) !File {
    const ParquetSink = @import("../output/parquet.zig").ParquetSink;
    var keys: [4096]i64 = undefined;
    var ints: [4096]i64 = undefined;
    for (&keys, &ints, 0..) |*k, *v, i| {
        k.* = @intCast(i);
        v.* = @intCast(1000 * (i % 3));
    }
    const sink: *ParquetSink = try .init(t.allocator, &.{
        .{ .name = "k", .meaning = .int64 },
        .{ .name = "v", .meaning = .int64 },
    }, null);
    defer sink.deinit();
    sink.options.codec = .UNCOMPRESSED;
    const s = sink.sink();
    try s.write(s.ctx, .{ .tile = .{ .len = keys.len, .columns = &.{
        .{ .data = .{ .int = &keys } }, .{ .data = .{ .int = &ints } },
    } } });
    try s.commit(s.ctx);
    const path = try std.fmt.allocPrint(a, "{s}/codes.parquet", .{dir});
    const bytes = try a.dupe(u8, sink.committed);
    try std.Io.Dir.cwd().writeFile(t.io, .{ .sub_path = path, .data = bytes });
    return .{
        .name = path,
        .bytes = bytes,
        .all = .{.{ .start = 0, .len = bytes.len }},
        .meta = try @import("footer_tools.zig").whole(a, path),
        .columns = &.{ .of(0), .of(1) },
    };
}

/// The byte and the shift of the two bits that are the code of a row, in a page without NULLs.
fn codeAt(bytes: []u8, optional: bool, row: usize) !struct { *u8, u3 } {
    var r: @import("../../core/thrift.zig").Reader = .init(bytes);
    const h = try @import("../../core/schema.zig").PageHeader.read(&r);
    var at = r.pos;
    if (h.data_page_header_v2) |v2| {
        at += @intCast(v2.definition_levels_byte_length + v2.repetition_levels_byte_length);
    } else if (optional) at += 4 + std.mem.readInt(u32, bytes[at..][0..4], .little);
    try t.expectEqual(2, bytes[at]);
    at += 1;
    var left = row;
    while (true) {
        var run: usize = 0;
        var shift: u6 = 0;
        while (true) {
            const byte = bytes[at];
            at += 1;
            run |= @as(usize, byte & 0x7f) << shift;
            if (byte < 0x80) break;
            shift += 7;
        }
        try t.expectEqual(1, run & 1); // or it tests something else
        const rows = run / 2 * 8;
        if (left < rows) return .{ &bytes[at + left / 4], @intCast(left % 4 * 2) };
        left -= rows;
        at += rows / 4;
    }
}

test "engine read: a code past the end of a dictionary fails for a wanted row and no other, in tiles of any size" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var x: Case = try .init(a, try packedCodes(a, tmp.path), 0, 0);
    const keep = try a.alloc(bool, x.group.segment.rows);
    try t.expectEqual(4096, keep.len);
    const page = try x.page(1, 0);
    try t.expectEqual(keep.len, (try Page.read(page)).rows);
    const optional = x.file.meta.schema.items[2].repetition_type.? == .OPTIONAL;
    // The whole row group is one tile, or 64 are. Halved, both come down to a row.
    const sizes = [_]usize{ 16 << 10, 64 };
    for ([_]usize{ 0, 63, 64, 1000, 1003, 4095 }) |bad| {
        const byte, const shift = try codeAt(page, optional, bad);
        const code = byte.*;
        try t.expect(code >> shift & 3 != 3);
        byte.* |= @as(u8, 3) << shift;
        defer byte.* = code;
        x.lost.clearRetainingCapacity();
        try x.lost.append(a, .{ bad, bad + 1 });
        for ([_][]const usize{
            // The next one to it, in the same group of eight and so in the same stretch.
            &.{bad ^ 1},
            // Far from it, so that a large tile passes over it in its page.
            &.{(bad + 2048) % 4096},
            // From the first row to the last, so that nothing is cut off a large tile.
            &.{ 1, 4094 },
            &.{},
        }) |kept| for ([_]bool{ false, true }) |wanted| {
            errdefer std.debug.print("code {d}, kept {any}, wanted: {}\n", .{ bad, kept, wanted });
            @memset(keep, false);
            for (kept) |row| keep[row] = true;
            keep[bad] = wanted;
            const f: ByRow = .{ .keep = keep, .slot = 0 };
            try t.expectEqualStrings(if (wanted) "page" else "end", @tagName((try x.want(f))[1]));
            try x.all(f, &sizes);
        };
    }
}

test "engine read: a dictionary that no wanted row needs may be damaged" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tried: usize = 0;
    const file = try helpers.paged(a);
    for (1..file.columns.len) |slot| {
        var x: Case = try .init(a, file, 0, 0);
        const span = (try x.group.chunk(x.plan, slot, file.bytes.len)).?;
        const first = file.bytes[span.start..][0..span.len];
        const p = try Page.read(first);
        if (!p.dictionary) continue;
        tried += 1;
        const header = try Case.headerOf(first);
        const kept = try a.dupe(u8, first[header..p.size]);
        const keep = try a.alloc(bool, x.group.segment.rows);
        @memset(keep, false);
        // Passed over at first, the dictionary is found again once a row is wanted.
        keep[keep.len - 1] = true;
        try x.all(.{ .keep = keep, .slot = 0 }, &.{ 16 << 10, 256 });
        @memset(first[header..p.size], 0xff);
        try x.lost.append(a, .{ 0, keep.len });
        try x.all(.{ .keep = keep, .slot = 0 }, &.{ 16 << 10, 256 });
        keep[keep.len - 1] = false;
        try x.all(.{ .keep = keep, .slot = 0 }, &.{ 16 << 10, 256 });
        @memcpy(first[header..p.size], kept);
    }
    try t.expect(tried > 0);
}

/// A filter that no row meets, and how often it was asked. See `ByRow` for what it reads.
pub const Rejects = struct {
    asked: usize = 0,

    pub fn evaluator(f: *Rejects) C.Evaluator {
        return .{ .ctx = f, .evaluate = evaluate };
    }
    fn evaluate(ctx: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
        const f: *Rejects = @ptrCast(@alignCast(@constCast(ctx)));
        f.asked += 1;
        const no = try lease.allocator.alloc(bool, tile.len);
        @memset(no, false);
        return .{ .data = .{ .boolean = no } };
    }

    pub const plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{.of(0)},
        .mode = .codes,
        .filter = .{ .program = .of(0), .reads = &.{ .of(0), .of(0) }, .only = &.{}, .implied = false },
    };

    /// `r` comes back after each tile, reads no more once it is told to stop, and otherwise goes on to the end.
    pub fn check(f: *Rejects, r: C.Reader, tiles: usize) !void {
        try t.expect(try r.segment(0, 0));
        for (1..3) |n| {
            try t.expectEqual(.passed, std.meta.activeTag((try r.nextTile(0, .{})).?));
            try t.expectEqual(n, f.asked);
        }
        for (0..2) |_| try t.expectEqual(null, try r.nextTile(0, .{ .stop = true }));
        try t.expectEqual(2, f.asked);
        try t.expect(try r.segment(0, 1));
        var n: usize = 0;
        while (try r.nextTile(0, .{})) |_| n += 1;
        try t.expectEqual(tiles, n);
        try t.expectEqual(2 + tiles, f.asked);
    }
};

test "engine read: a reader comes back after each tile without a wanted row, and stops when it is told to" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const src = try read.describe(null, a, t.allocator, null, "ci/fixtures/parquet/bloom_keys.parquet");
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 4 << 20, .rows = 64 };
    var f: Rejects = .{};
    const r = try read.open(null, lease, src, Rejects.plan, 1, &.{}, f.evaluator(), .{});
    defer r.deinit();
    defer r.close();
    try f.check(r, 8);
}

/// What a query writes, or the name of its error.
fn answer(a: A, sql: []const u8, settings: @import("../choose.zig").Settings) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = q.run(t.allocator, sink.sink()) catch |err| return @errorName(err);
    return out.written();
}

test "engine read: queries answer and fail alike with the filter in the reader and after it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var failed: usize = 0;
    for ([_]struct { []const u8, []const []const u8 }{
        .{ helpers.texts, &.{
            "n = 17",
            "n = -1",
            "n % 9000 = 5",
            "n IS NULL",
            "n IS NOT NULL AND n % 1000 < 3",
            "s IS NULL",
            "s LIKE '%7' AND n > 12000",
            "n + 9223372036854775807 - 30000 > 0",
            "n < 100 OR n + 9223372036854775807 - 15000 > 0",
        } },
        .{ "decimal_int96_page_index.parquet", &.{
            "id = 1400",
            "id = 1400 OR id = 2999",
            "d9o IS NULL AND id > 1100",
            "d18o > d18",
            "id > 5000",
            "id * 9223372036854775 > 0",
        } },
        // All but `id` are in dictionaries, and in the first row group the later values of `k` aren't.
        .{ "dictionary_fallback.parquet", &.{
            "k = 5002",
            "k % 100 = 2",
            "k % 100 = 1",
            "k IS NULL OR k % 100 = 2",
            "NOT (k % 3 = 0)",
            "coalesce(k, 7) = 7",
            "1000 // (k - 40) > 100",
            "1000 // (k - 41) > 100",
            "1000 // (k - 5002) < 0",
            "1000 // (coalesce(k, 41) - 41) > 100",
        } },
        .{ "skew_filter.parquet", &.{ "k % 1000003 = 0", "k % 2 = 5", "k // 7 = 3", "k * 9223372 > 0" } },
        .{ "nullable_mix.parquet", &.{ "a IS NULL", "a > 1", "a > b", "s IS NULL OR b IS NULL" } },
    }) |case| for (case[1]) |where| for ([_][]const u8{
        "SELECT *",
        "SELECT count(*) AS c",
    }) |select| {
        const sql = try std.fmt.allocPrint(a, "{s} FROM 'ci/fixtures/parquet/{s}' WHERE {s}", .{ select, case[0], where });
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try answer(a, sql, .{ .workers = 1, .scan_all = true });
        failed += @intFromBool(std.mem.indexOfScalar(u8, want, '{') == null and want.len > 0);
        for ([_]usize{ 1, 8, 32 }) |workers|
            try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = workers, .all_workers = true }));
        // The smallest limits aren't enough for a whole tile, and tiles get smaller.
        for ([_]usize{ 64 << 20, 16 << 20 }) |memory|
            try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = 2, .all_workers = true, .memory = memory }));
    };
    try t.expect(failed > 0);
}

test "engine read: a dictionary without a wanted value spares its row group, and a footer without one its other entries" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // 24 row groups of 1,500 rows and three columns, all in dictionaries. In each `k` goes from 0 to about 1.1e12.
    const Spared = struct { where: []const u8, spared: usize, entries: usize };
    // The plan takes none. Opening takes that of `k` for each row group if there is a cut, and a worker all three of
    // each row group it reads.
    for ([_]Spared{
        .{ .where = "k = 553607021793", .spared = 23, .entries = 24 + 3 * 24 },
        .{ .where = "k BETWEEN 10 AND 100", .spared = 24, .entries = 24 + 3 * 24 },
        .{ .where = "k IN (11, 12, 553607021793)", .spared = 23, .entries = 24 + 3 * 24 },
        .{ .where = "k = 3", .spared = 0, .entries = 24 + 3 * 24 },
        .{ .where = "k = 12 OR k IS NULL", .spared = 0, .entries = 24 + 3 * 24 }, // keep_null cut checks footer; dictionary doesn't rule out NULLs
        .{ .where = "k = -5", .spared = 0, .entries = 24 },
        .{ .where = "k > 1099139536872", .spared = 0, .entries = 24 + 3 * 3 },
    }) |case| for ([_]usize{ 1, 8 }) |workers| {
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM 'ci/fixtures/parquet/skew_filter.parquet' WHERE {s}", .{case.where});
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try answer(a, sql, .{ .workers = 1, .scan_all = true });
        for (std.enums.values(counts.What)) |what| _ = counts.take(what);
        try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = workers, .all_workers = true }));
        try t.expectEqual(case.spared, counts.take(.ruled_out_by_dictionary));
        // If the system took the file out of memory meanwhile, a worker looks ahead, and that takes entries again.
        const entries = counts.take(.footer_entries);
        if (counts.take(.told_ahead) == 0) try t.expectEqual(case.entries, entries) else try t.expect(entries >= case.entries);
    };
}

/// What a summary says of the row groups in ci/fixtures/parquet/skew_filter.parquet, read from `path`.
pub fn expectRowGroupsCounted(a: std.mem.Allocator, path: []const u8, transport: ?*read.Transport) !void {
    // By footer, by dictionary, whole in the filter, and the rows of what is left. Null for as many as a tile has.
    const Said = struct { []const u8, usize, usize, usize, ?usize };
    for ([_]Said{
        .{ "", 0, 0, 0, 24 * 1500 },
        .{ "WHERE k = 3", 0, 0, 0, 24 * 1500 },
        .{ "WHERE k >= 0", 0, 0, 24, 24 * 1500 },
        .{ "WHERE k = -5", 24, 0, 0, 0 },
        .{ "WHERE k > 1099139536872", 21, 0, 0, 3 * 1500 },
        .{ "WHERE k = 553607021793", 0, 23, 0, 1500 },
        // What comes after the row group in which the read ends doesn't count.
        .{ "WHERE k > 1099139536872 LIMIT 1", 3, 0, 0, null },
        .{ "WHERE k >= 0 LIMIT 1", 0, 0, 1, null },
    }) |case| for ([_]usize{ 1, 8 }) |workers| {
        if (case[4] == null and workers > 1) continue; // others may be further by then
        const sql = try std.fmt.allocPrint(a, "SELECT k FROM '{s}' {s}", .{ path, case[0] });
        errdefer std.debug.print("{s}, {d} workers\n", .{ sql, workers });
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true }, transport, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        const got = (try q.runInto(t.allocator, sink.sink(), true)).summary;
        try t.expectEqual([_]u64{ case[1] + case[2], case[2], case[3], case[4] orelse got.rows_scanned }, [_]u64{
            got.row_groups_pruned, got.dict_pruned, got.row_groups_full_match, got.rows_scanned,
        });
        if (case[4] != null) try t.expectEqual(std.mem.countScalar(u8, out.written(), '\n'), got.rows_matched);
    };
}

test "engine read: a summary counts the row groups that a footer or a dictionary decides" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    try expectRowGroupsCounted(arena.allocator(), "ci/fixtures/parquet/skew_filter.parquet", null);
}

test "engine read: a dictionary doesn't speak for NULLs, nor for values in plain pages" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // `k` is even. In the first row group its later values are in plain pages, in the second all are in the dictionary.
    for ([_]struct { []const u8, usize }{
        .{ "k = 5002", 0 }, // is in a plain page, and by its footer the second row group can't have it
        .{ "k = 51", 1 },
        .{ "k IN (51, 5002)", 1 },
        .{ "k IS NULL", 0 },
        .{ "k IS NULL AND id > 100", 0 },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM 'ci/fixtures/parquet/dictionary_fallback.parquet' WHERE {s}", .{case[0]});
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try answer(a, sql, .{ .workers = 1, .scan_all = true });
        try t.expectEqual(std.mem.eql(u8, case[0], "k = 51"), want.len == 0);
        _ = counts.take(.ruled_out_by_dictionary);
        try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = 1 }));
        try t.expectEqual(case[1], counts.take(.ruled_out_by_dictionary));
    }
}

test "engine read: what a cut leaves of a dictionary is what a row by row comparison leaves" {
    const nan = std.math.nan(f64);
    const Entries = struct { values: C.Plain, set: C.KeySet, any: bool };
    for ([_]Entries{
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .range = .{ .int = .{ .lower = 2, .upper = 8 } } }, .any = false },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .range = .{ .int = .{ .lower = 9 } } }, .any = true },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .range = .{ .int = .{ .lower = 9, .lower_inclusive = false } } }, .any = false },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .range = .{ .int = .{ .upper = 1 } } }, .any = true },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .range = .{ .int = .{ .upper = 1, .upper_inclusive = false } } }, .any = false },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .keys = .{ .int = &.{ 2, 8 } } }, .any = false },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .keys = .{ .int = &.{ 2, 9 } } }, .any = true },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .membership = .{ .sorted = &.{5} } }, .any = false },
        .{ .values = .{ .int = &.{ 1, 9 } }, .set = .{ .membership = .{ .range = .{ .lo = 9, .hi = 12 } } }, .any = true },
        .{ .values = .{ .wide = &.{ 1, 9 } }, .set = .{ .membership = .{ .sorted = &.{5} } }, .any = true },
        .{ .values = .{ .wide = &.{ 1, 9 } }, .set = .{ .keys = .{ .int = &.{5} } }, .any = true },
        .{ .values = .{ .int = &.{} }, .set = .{ .keys = .{ .int = &.{5} } }, .any = false },
        .{ .values = .{ .int = &.{} }, .set = .all, .any = false }, // a chunk of nothing but NULLs
        .{ .values = .{ .bytes = &.{ "a", "c" } }, .set = .{ .range = .{ .bytes = .{ .lower = "b", .upper = "bz" } } }, .any = false },
        .{ .values = .{ .bytes = &.{ "a", "c" } }, .set = .{ .keys = .{ .bytes = &.{ "", "c" } } }, .any = true },
        .{ .values = .{ .double = &.{ 1, nan } }, .set = .{ .range = .{ .double = .{ .upper = 0 } } }, .any = true },
        .{ .values = .{ .double = &.{ 1, -0.0 } }, .set = .{ .keys = .{ .double = &.{0} } }, .any = true },
        .{ .values = .{ .double = &.{ 1, 3 } }, .set = .{ .keys = .{ .double = &.{ 2, nan } } }, .any = false },
        .{ .values = .{ .double = &.{ 1, nan } }, .set = .{ .keys = .{ .double = &.{ 2, nan } } }, .any = true },
    }, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        try t.expectEqual(case.any, leavesAny(&.{case.set}, case.values));
    }
    // One value has to pass both, as with BETWEEN.
    const least: C.KeySet = .{ .range = .{ .int = .{ .lower = 2 } } };
    const most: C.KeySet = .{ .range = .{ .int = .{ .upper = 8 } } };
    try t.expect(!leavesAny(&.{ least, most }, .{ .int = &.{ 1, 9 } }));
    try t.expect(leavesAny(&.{ least, most }, .{ .int = &.{ 1, 5, 9 } }));
    // Of many entries the one that passes can be anywhere, and one near it may not pass.
    var many: [200]i64 = @splat(9);
    many[10] = 7;
    const two: C.KeySet = .{ .keys = .{ .int = &.{ 5, 8 } } };
    for (0..many.len) |i| {
        const was = many[i];
        defer many[i] = was;
        try t.expect(!leavesAny(&.{ two, most }, .{ .int = &many }));
        many[i] = 5;
        try t.expect(leavesAny(&.{ two, most }, .{ .int = &many }));
    }
}

test "engine read: a chunk outside of its file is refused before the first row, and only if the query needs it" {
    const metadata = @import("../../core/parquet/metadata.zig");
    const thrift = @import("../../core/thrift.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Rows 0 to 2,999 are in the first row group, and `k` of the second lies behind the end.
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/dictionary_fallback.parquet");
    const old = try metadata.footerOf(bytes);
    const meta = try metadata.openFooter(a, old);
    const cm = &meta.row_groups.items[1].columns.items[1].meta_data.?;
    cm.data_page_offset += 1 << 30;
    if (cm.dictionary_page_offset) |*at| at.* += 1 << 30;
    var out: thrift.Writer = .init(a);
    try meta.write(&out);
    var trailer: [8]u8 = "0000PAR1".*;
    std.mem.writeInt(u32, trailer[0..4], @intCast(out.bytes().len), .little);
    const file = try std.mem.concat(a, u8, &.{ bytes[0 .. bytes.len - 8 - old.len], out.bytes(), &trailer });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "f.parquet", .data = file });
    const path = try tmp.dir.realPathFileAlloc(t.io, "f.parquet", a);
    // With one worker and LIMIT 1 the second row group is never reached.
    for ([_]struct { []const u8, []const u8, ?[]const u8 }{
        .{ "k", "LIMIT 1", null },
        .{ "k", "WHERE id > 10 LIMIT 1", null },
        .{ "id", "WHERE k = 4", null },
        .{ "id", "LIMIT 1", "{\"id\":0}\n" },
        .{ "k", "WHERE id = 1", "{\"k\":2}\n" },
        .{ "k", "WHERE id < 100 ORDER BY id LIMIT 1", "{\"k\":null}\n" },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}' {s}", .{ case[0], path, case[1] });
        errdefer std.debug.print("{s}\n", .{sql});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1 }, null, null);
        defer q.deinit();
        var to: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &to.writer, null);
        const ran = q.run(t.allocator, sink.sink());
        if (case[2] == null) try t.expectError(error.InvalidColumnOffsets, ran) else _ = try ran;
        try t.expectEqualStrings(case[2] orelse "", to.written());
    }
}

/// A join's other side that has some of the values, picked by what they are.
const Some = struct {
    /// Of 100.
    share: u64,
    asked: usize = 0,
    dictionaries: usize = 0,

    fn has(s: *const Some, value: ?values.Value) bool {
        const v = value orelse return false;
        const hash = switch (v) {
            .bytes => |b| std.hash.Wyhash.hash(1, b),
            inline else => |other| std.hash.Wyhash.hash(1, std.mem.asBytes(&other)),
        };
        return hash % 100 < s.share;
    }
    fn lookup(s: *Some) C.Lookup {
        return .{ .ctx = s, .ask = ask };
    }
    fn ask(ctx: *anyopaque, keys: []const C.Column, len: usize, segment: u64, keep: []u64) anyerror!void {
        const s: *Some = @ptrCast(@alignCast(ctx));
        try t.expectEqual((len + 63) / 64, keep.len);
        try t.expectEqual(3, segment); // row group 0, after three segments of other arms
        try t.expect(std.mem.indexOfNone(u64, keep, &.{0}) != null);
        if (len % 64 > 0) try t.expectEqual(0, keep[keep.len - 1] >> @intCast(len % 64));
        s.asked += 1;
        if (keys[0].data == .dictionary) s.dictionaries += 1;
        for (0..len) |lane| if (C.isSet(keep, lane)) for (keys) |key| {
            if (!s.has(values.value(key, lane))) keep[lane / 64] &= ~(@as(u64, 1) << @intCast(lane % 64));
        };
    }
};

test "engine read: rows whose keys a join has no partner for are left out, and what only they need isn't read" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var rng: std.Random.DefaultPrng = .init(t.random_seed);
    const random = rng.random();
    var dictionaries: usize = 0;
    var untouched: usize = 0;
    for (0..40) |round| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const file: File = if (round % 4 == 0) try .open(a, helpers.texts) else try helpers.paged(a);
        const most = file.columns.len;
        const slot = random.uintLessThan(usize, most);
        var x: Case = try .init(a, file, 0, slot);
        const n = x.group.segment.rows;
        // One table is asked for one column, and the other for two. They may be the same, or the filter's.
        const picks = [_]usize{ random.uintLessThan(usize, most), random.uintLessThan(usize, most), random.uintLessThan(usize, most) };
        const share: u64 = if (round % 5 == 0) 0 else random.intRangeAtMost(u64, 20, 100);
        var some = [_]Some{ .{ .share = share }, .{ .share = 80 } };
        const ids = [_]C.ColumnId{ file.columns[picks[0]].column.id, file.columns[picks[1]].column.id, file.columns[picks[2]].column.id };
        x.plan.tests = &.{
            .{ .step = .of(7), .held = .of(1), .columns = ids[0..1] },
            .{ .step = .of(9), .held = .of(2), .columns = ids[1..3] },
        };
        const lookups = [_]C.Lookup{ some[0].lookup(), some[1].lookup() };
        const keep = try a.alloc(bool, n);
        for (keep) |*k| k.* = round % 3 == 0 or random.uintLessThan(u32, 100) < 50;
        const f: ByRow = .{ .keep = keep, .slot = slot };

        // What should come out, from all the rows.
        const columns = try a.alloc(C.Column, 3);
        const wanted = try a.dupe(bool, keep);
        for (columns, picks, 0..) |*col, pick, i| {
            const slots = try a.dupe(C.ReadSlot, file.columns[pick..][0..1]);
            const plan: C.ReadPlan = .{ .source = .of(0), .columns = slots };
            var tiles: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = 1 << 10 }, 1, helpers.none);
            defer tiles.deinit();
            var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
            defer scratch.deinit();
            var row: usize = 0;
            while (row < n) {
                scratch.clear();
                const step = try tiles.offer(&scratch, try file.group(a, plan, 0), file.parts(), plan, row, &.{});
                col.* = step.next.offer.tile.columns[0];
                for (0..step.rows) |lane| if (!some[@min(i, 1)].has(values.value(col.*, lane))) {
                    wanted[row + lane] = false;
                };
                row += step.rows;
            }
        }
        // Nobody comes to a column that has no part in this, so a damaged one is no error.
        const none = std.mem.indexOfScalar(bool, wanted, true) == null;
        if (none) for (0..most) |other| {
            if (other == slot or std.mem.indexOfScalar(usize, &picks, other) != null) continue;
            _ = try x.damage(other, 0);
            untouched += 1;
        };

        for ([_]usize{ 16 << 10, 1 << 10, 64 }) |rows_of_tile| for ([_]bool{ false, true }) |fed| {
            errdefer std.debug.print("round {d}, {s}, slot {d}, keys {any}, tiles of {d}, fed: {}\n", .{
                round, file.name, slot, picks, rows_of_tile, fed,
            });
            const feeds: *Feeds = try .init(t.allocator, .{ .mapped = file.bytes }, x.group, x.plan, 1, .full);
            defer feeds.deinit();
            const from: From = if (fed) .{ .feeds = feeds } else file.parts();
            // The filter of these tests wants to see its own column and no other.
            var tiles: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = rows_of_tile }, 1, f.evaluator());
            defer tiles.deinit();
            try tiles.lend(&lookups, 3);
            var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
            defer scratch.deinit();
            var row: usize = 0;
            while (row < n) {
                scratch.clear();
                const step = try tiles.offer(&scratch, x.group, from, x.plan, row, &.{});
                defer row += step.rows;
                // What the tests leave out is still a row that the filter kept.
                try t.expectEqual(std.mem.count(bool, keep[row..][0..step.rows], &.{true}), step.matched);
                const tile = if (step.next == .offer) step.next.offer.tile else {
                    try t.expect(std.mem.indexOfScalar(bool, wanted[row..][0..step.rows], true) == null);
                    continue;
                };
                try t.expectEqualSlices(C.StepId, &.{ .of(7), .of(9) }, tile.asked);
                var one: helpers.Text = .{};
                try one.starts.appendNTimes(a, 0, row);
                try one.add(a, tile);
                const starts = one.starts.items;
                const good = x.good.starts.items;
                for (row.., 0..tile.len) |at, lane| {
                    try t.expectEqual(wanted[at], C.isSet(tile.keep, lane));
                    if (!wanted[at]) continue;
                    const stop = if (at + 1 < starts.len) starts[at + 1] else one.out.items.len;
                    const end = if (at + 1 < good.len) good[at + 1] else x.good.out.items.len;
                    try t.expectEqualStrings(x.good.out.items[good[at]..end], one.out.items[starts[at]..stop]);
                }
            }
        };
        for (some) |one| dictionaries += one.dictionaries;
    }
    try t.expect(dictionaries > 0 and untouched > 0);
    try t.expect(counts.take(.keys_asked) > 0);
}

/// A filter that every row with a value meets. It reads slot 0, and fails as often as it is told to.
const Meets = struct {
    how: anyerror = error.Overflow,
    fails: usize = 0,

    fn evaluator(f: *Meets) C.Evaluator {
        return .{ .ctx = f, .evaluate = evaluate };
    }
    fn evaluate(ctx: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
        const f: *Meets = @ptrCast(@alignCast(@constCast(ctx)));
        if (f.fails > 0) {
            f.fails -= 1;
            return f.how;
        }
        const yes = try lease.allocator.alloc(bool, tile.len);
        for (yes, 0..) |*y, i| y.* = values.value(tile.columns[0], i) != null;
        return .{ .data = .{ .boolean = yes } };
    }
    /// It asks nothing of the keys but that there are some.
    fn ask(_: *anyopaque, keys: []const C.Column, len: usize, _: u64, _: []u64) anyerror!void {
        try t.expect(len > 0 and keys[0].data != .omitted);
    }
};

/// Two files whose column `v` is a DOUBLE together. The first stores integers in a dictionary of two, 1 and one that no
/// DOUBLE is exactly. Only its last row has that one, or none if `used` is false.
fn unlike(a: A, dir: []const u8, used: bool) !struct { bytes: []u8, group: parquet.RowGroup, plan: C.ReadPlan } {
    const ParquetSink = @import("../output/parquet.zig").ParquetSink;
    var ints: [8193]i64 = @splat(1);
    ints[ints.len - 1] = (1 << 53) + 1;
    const tiles = [_]C.Tile{
        .{ .len = ints.len, .columns = &.{.{ .data = .{ .int = &ints } }} },
        .{ .len = 1, .columns = &.{.{ .data = .{ .double = &.{1.5} } }} },
    };
    var own: []u8 = undefined;
    for (tiles, [_]C.Meaning{ .int64, .float64 }, 0..) |tile, meaning, i| {
        const sink: *ParquetSink = try .init(t.allocator, &.{.{ .name = "v", .meaning = meaning }}, null);
        defer sink.deinit();
        sink.options.codec = .UNCOMPRESSED;
        const s = sink.sink();
        try s.write(s.ctx, .{ .tile = tile });
        try s.commit(s.ctx);
        const bytes = try a.dupe(u8, sink.committed);
        if (i == 0) {
            own = bytes;
            const footer = try @import("../../core/parquet/metadata.zig").open(a, bytes);
            const cm = footer.row_groups.items[0].columns.items[0].meta_data.?;
            const from = cm.dictionary_page_offset.?; // or it tests nothing
            // The last byte is the code of the last row.
            const code = &bytes[@intCast(from + cm.total_compressed_size - 1)];
            try t.expectEqual(1, code.*);
            if (!used) code.* = 0;
        }
        const path = try std.fmt.allocPrint(a, "{s}/{d}.parquet", .{ dir, i });
        try std.Io.Dir.cwd().writeFile(t.io, .{ .sub_path = path, .data = bytes });
    }
    const src = try read.describe(null, a, t.allocator, null, try std.fmt.allocPrint(a, "{s}/*.parquet", .{dir}));
    const meta = try a.create(@import("../../core/schema.zig").FileMetaData);
    meta.* = @import("snapshot.zig").file(src, 0).?.format.parquet.meta.*;
    const whole = try @import("footer_tools.zig").whole(a, src.paths[0]);
    meta.row_groups = whole.row_groups;
    const plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{.of(0)},
        .filter = .{ .program = .of(0), .reads = &.{.of(0)}, .only = &.{}, .implied = false },
    };
    return .{ .bytes = own, .group = try .init(a, meta, 0, &meta.row_groups.items[0], own.len, plan), .plan = plan };
}

test "engine read: an entry of a dictionary that has no place in the column's lane fails only for a row that has it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ true, false }) |used| {
        const x = try unlike(a, tmp.path, used);
        const n = x.group.segment.rows;
        // With a filter, with a join's test of its keys, and with both.
        for (1..4) |asks| {
            var plan = x.plan;
            if (asks & 1 == 0) plan.filter = null;
            if (asks & 2 != 0) plan.tests = &.{.{ .step = .of(7), .held = .of(1), .columns = &.{.of(0)} }};
            const g: parquet.RowGroup = try .init(a, x.group.meta, 0, x.group.rg, x.bytes.len, plan);
            errdefer std.debug.print("used: {}, asks: {d}\n", .{ used, asks });
            var f: Meets = .{};
            var tiles: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = 1 << 10 }, 1, f.evaluator());
            defer tiles.deinit();
            const lookups = [_]C.Lookup{.{ .ctx = &f, .ask = Meets.ask }};
            try tiles.lend(lookups[0..plan.tests.len], 0);
            var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
            defer scratch.deinit();
            const spans = [_]parquet.Span{.{ .start = 0, .len = x.bytes.len }};
            const from: From = .{ .parts = .{ .spans = &spans, .bytes = x.bytes } };
            var row: usize = 0;
            const why: ?anyerror = while (row < n) {
                scratch.clear();
                const step = tiles.offer(&scratch, g, from, plan, row, &.{}) catch |err| break err;
                const tile = step.next.offer.tile;
                for (0..tile.len) |lane| try t.expectEqual(1, values.value(tile.columns[0], lane).?.double);
                row += step.rows;
            } else null;
            // Every row before the one that fails has come out.
            try t.expectEqual(@as(?anyerror, if (used) error.IntegerNotDouble else null), why);
            try t.expectEqual(if (used) n - 1 else n, row);
        }
    }
}

test "engine read: a query that is cancelled once isn't asked again with fewer rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const x = try unlike(a, tmp.path, false);
    const spans = [_]parquet.Span{.{ .start = 0, .len = x.bytes.len }};
    for ([_]anyerror{ error.Canceled, error.OutOfMemory, error.Overflow }) |how| {
        var f: Meets = .{ .how = how, .fails = 1 };
        var tiles: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = 1 << 10 }, 1, f.evaluator());
        defer tiles.deinit();
        var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
        defer scratch.deinit();
        const got = tiles.offer(&scratch, x.group, .{ .parts = .{ .spans = &spans, .bytes = x.bytes } }, x.plan, 0, &.{});
        // Other errors may be a single row's.
        if (how == error.Overflow) _ = try got else try t.expectError(how, got);
        try t.expectEqual(0, f.fails);
    }
}

test "engine read: top-level AND single-column parts evaluate once per dictionary entry and preserve exact semantics" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const ParquetSink = @import("../output/parquet.zig").ParquetSink;
    const n: usize = 3000; // multiple tiles when rows = 64 or 256, 2 RGs
    const rg_rows: usize = 1500;
    const col_a = try a.alloc(i64, n);
    const col_b = try a.alloc(i64, n);
    const col_f = try a.alloc(f64, n);
    const valid_a = try a.alloc(u64, (n + 63) / 64);
    const valid_b = try a.alloc(u64, (n + 63) / 64);
    const valid_f = try a.alloc(u64, (n + 63) / 64);
    @memset(valid_a, ~@as(u64, 0));
    @memset(valid_b, ~@as(u64, 0));
    @memset(valid_f, ~@as(u64, 0));
    for (0..n) |i| {
        const rg = i / rg_rows;
        col_a[i] = if (rg == 0) @intCast(i % 10) else @intCast(100 + (i % 10));
        col_b[i] = @intCast((i * 7) % 12);
        col_f[i] = switch (i % 6) {
            0 => -0.0,
            1 => 0.0,
            2 => std.math.nan(f64),
            else => @floatFromInt(i % 6),
        };
        if (i % 13 == 0) valid_a[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
        if (i % 17 == 0) valid_b[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
        if (i % 19 == 0) valid_f[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
    }
    const sink: *ParquetSink = try .init(t.allocator, &.{
        .{ .name = "a", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "b", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "f", .meaning = C.Meaning.float64, .nullable = true },
    }, null);
    defer sink.deinit();
    sink.options.codec = .UNCOMPRESSED;
    const s = sink.sink();
    for (0..2) |rg| {
        const off = rg * rg_rows;
        const w = (rg_rows + 63) / 64;
        const va = try a.alloc(u64, w);
        const vb = try a.alloc(u64, w);
        const vf = try a.alloc(u64, w);
        @memset(va, 0);
        @memset(vb, 0);
        @memset(vf, 0);
        for (0..rg_rows) |j| {
            if (C.isSet(valid_a, off + j)) va[j / 64] |= @as(u64, 1) << @intCast(j % 64);
            if (C.isSet(valid_b, off + j)) vb[j / 64] |= @as(u64, 1) << @intCast(j % 64);
            if (C.isSet(valid_f, off + j)) vf[j / 64] |= @as(u64, 1) << @intCast(j % 64);
        }
        try s.write(s.ctx, .{ .tile = .{ .len = rg_rows, .columns = &.{
            .{ .valid = va, .data = .{ .int = col_a[off..][0..rg_rows] } },
            .{ .valid = vb, .data = .{ .int = col_b[off..][0..rg_rows] } },
            .{ .valid = vf, .data = .{ .double = col_f[off..][0..rg_rows] } },
        } } });
    }
    try s.commit(s.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "multi_in.parquet", .data = sink.committed });
    const path = try tmp.dir.realPathFileAlloc(t.io, "multi_in.parquet", a);

    // Queries spanning integer IN, NOT IN, NULL in list, out-of-range literals, NaN/-0.0, consecutive and
    // non-consecutive same-column conjuncts, mixed single/multi-col AND, projected/agg filter cols, and CASE.
    const wheres = [_][]const u8{
        "a IN (2, 3, 5, 102, 103) AND b IN (1, 3, 5, 7)",
        "a NOT IN (2, 3, 5) AND b IN (1, 3, 5, 7)",
        "a IN (2, 3, NULL) AND b IN (1, 3, 5)",
        "a NOT IN (2, 3, NULL) AND b IN (1, 3, 5)",
        "a IN (2, 3, 9999999999999) AND b IN (1, 3, 9999999999999)",
        "a >= 2 AND a <= 7 AND b IN (1, 3, 5)",
        "a >= 2 AND b IN (1, 3, 5) AND a <= 7",
        "a IN (2, 3, 5, 102) AND a + b > 5 AND b IN (1, 3, 5, 7)",
        "f IN (0.0, 3.0) AND b IN (1, 3, 5)",
        "CASE WHEN a < 5 THEN 1 ELSE 0 END = 1 AND b IN (1, 3, 5)",
    };
    for (wheres) |where| {
        for ([_][]const u8{ "SELECT count(*) AS c", "SELECT count(*) AS c, sum(b) AS sb" }) |sel| {
            const sql = try std.fmt.allocPrint(a, "{s} FROM '{s}' WHERE {s}", .{ sel, path, where });
            errdefer std.debug.print("{s}\n", .{sql});
            const want = try answer(a, sql, .{ .workers = 1, .scan_all = true });
            for ([_]usize{ 1, 8 }) |workers| {
                try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = workers, .all_workers = true }));
            }
        }
    }

    // Verify dictionary caching: across 2 RGs, `a IN (...) AND b IN (...)` asks each RG's dictionary once (not per tile).
    const cached_sql = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' WHERE a IN (2, 3, 5, 102) AND b IN (1, 3, 5, 7)", .{path});
    _ = counts.take(.entries_asked);
    _ = try answer(a, cached_sql, .{ .workers = 1 });
    const asked = counts.take(.entries_asked);
    // 2 RGs * 2 columns = 4 learnAll calls (at most +1 per column for NULL).
    try t.expect(asked >= 4 and asked <= 8);

    // Mid-chunk PLAIN fallback + multi-col AND on dictionary_fallback.parquet.
    for ([_][]const u8{
        "k IN (2, 4, 5002) AND id > 10",
        "k NOT IN (2, 4) AND id > 10",
        "k IN (2, 4, NULL) AND id > 10",
    }) |where| {
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS c, sum(id) AS s FROM 'ci/fixtures/parquet/dictionary_fallback.parquet' WHERE {s}", .{where});
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try answer(a, sql, .{ .workers = 1, .scan_all = true });
        try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = 1 }));
        try t.expectEqualStrings(want, try answer(a, sql, .{ .workers = 8, .all_workers = true }));
    }

    // RG dict pruning on part 0 of a multi-column AND.
    const prune_sql = "SELECT count(*) AS c FROM 'ci/fixtures/parquet/dictionary_fallback.parquet' WHERE k = 51 AND id > 0";
    const want_prune = try answer(a, prune_sql, .{ .workers = 1, .scan_all = true });
    _ = counts.take(.ruled_out_by_dictionary);
    try t.expectEqualStrings(want_prune, try answer(a, prune_sql, .{ .workers = 1 }));
    try t.expectEqual(1, counts.take(.ruled_out_by_dictionary));

    // Fallible second conjunct: failing only on rejected rows succeeds; failing on surviving rows errors.
    const safe_sql = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' WHERE a = 2 AND 100 // (b - b) > 0", .{path});
    try t.expectEqualStrings("DivisionByZero", try answer(a, safe_sql, .{ .workers = 1 }));
    const skipped_sql = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' WHERE a = 999 AND 100 // (b - b) > 0", .{path});
    try t.expectEqualStrings("{\"c\":0}\n", try answer(a, skipped_sql, .{ .workers = 1 }));
    // Two fallible conjuncts: row 7 fails part 1 while row 9 fails part 0 -> part 1's error wins (earlier row).
    const order_sql = try std.fmt.allocPrint(
        a,
        "SELECT count(*) AS c FROM '{s}' WHERE 100 // (CASE WHEN a = 9 THEN 0 ELSE 1 END) > 0 AND 100 // (CASE WHEN b = 1 THEN 0 ELSE 1 END) > 0",
        .{path},
    );
    const want_err = try answer(a, order_sql, .{ .workers = 1, .scan_all = true });
    try t.expectEqualStrings(want_err, try answer(a, order_sql, .{ .workers = 1 }));

    // Direct ReadPlan.filter.parts classification checks (catches misclassified multi-col conjuncts that fall back).
    const planParts = struct {
        fn of(alloc: A, p: []const u8, where: []const u8) ![]const C.ReadPlan.FilterPart {
            const sql = try std.fmt.allocPrint(alloc, "SELECT count(*) AS c FROM '{s}' WHERE {s}", .{ p, where });
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 1 }, null, null);
            defer q.deinit();
            for (q.plan.attempts[0].steps) |step| if (step.op == .read) {
                return try alloc.dupe(C.ReadPlan.FilterPart, step.op.read.filter.?.parts);
            };
            return error.NoReadStep;
        }
    }.of;
    {
        // ast.join stably ranks AND children by cost, so `a + b > 5` (.expr) moves after the two IN lists (.string).
        const p_mixed = try planParts(a, path, "a IN (2, 3) AND a + b > 5 AND b IN (1, 3)");
        try t.expectEqual(@as(usize, 3), p_mixed.len);
        try t.expect(p_mixed[0].only != null and p_mixed[1].only != null and p_mixed[2].only == null);
        try t.expect(p_mixed[0].only != p_mixed[1].only);

        const p_merged = try planParts(a, path, "a >= 2 AND a <= 7 AND b IN (1, 3)");
        try t.expectEqual(@as(usize, 2), p_merged.len);
        try t.expect(p_merged[0].only != null and p_merged[1].only != null);

        // Same cost class keeps original order, so non-consecutive parts on `a` stay separate.
        const p_ordered = try planParts(a, path, "a IN (2, 3) AND b IN (1, 3) AND a IN (2, 4)");
        try t.expectEqual(@as(usize, 3), p_ordered.len);
        try t.expectEqual(p_ordered[0].only, p_ordered[2].only);
        try t.expect(p_ordered[1].only != p_ordered[0].only);

        const p_pres = try planParts(a, path, "a IS NOT NULL AND b IN (1, 3)");
        try t.expectEqual(@as(usize, 2), p_pres.len);
        try t.expect(p_pres[0].only == null and p_pres[1].only != null);

        const p_multi = try planParts(a, path, "a + b > 5 AND a - b < 3");
        try t.expectEqual(@as(usize, 0), p_multi.len);
    }

    // Small-tile (rows = 64) lazy string-dictionary check: forces by_entry's `again` pass on part 1 so `keep`/`out.keep`
    // aliasing cannot hide behind `learnAll`.
    {
        const lazy_sql = "SELECT count(*) AS c FROM 'ci/fixtures/parquet/census_dictionary_review.parquet' WHERE u < 30000000000 AND s LIKE '%7'";
        const want_lazy = try answer(a, lazy_sql, .{ .workers = 1, .scan_all = true });
        var q: query.Query = undefined;
        try q.init(t.allocator, lazy_sql, .{ .workers = 1 }, null, null);
        defer q.deinit();
        const read_plan = for (q.plan.attempts[0].steps) |step| {
            if (step.op == .read) break step.op.read;
        } else return error.NoReadStep;
        try t.expectEqual(@as(usize, 2), read_plan.filter.?.parts.len);
        try t.expect(read_plan.filter.?.parts[0].only != null and read_plan.filter.?.parts[1].only != null);
        const file: File = try .open(a, "census_dictionary_review.parquet");
        var tiles: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = 64 }, 1, q.programs.evaluator());
        defer tiles.deinit();
        var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
        defer scratch.deinit();
        var matched: usize = 0;
        for (0..file.meta.row_groups.items.len) |rg| {
            const g = try file.group(a, read_plan, rg);
            var row: usize = 0;
            while (row < g.segment.rows) {
                scratch.clear();
                const step = try tiles.offer(&scratch, g, file.parts(), read_plan, row, &.{});
                matched += step.matched;
                row += step.rows;
            }
        }
        try t.expectEqualStrings(want_lazy, try std.fmt.allocPrint(a, "{{\"c\":{d}}}\n", .{matched}));
    }
}
