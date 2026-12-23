//! Parquet files that several workers write: byte for byte the ones that a single worker does, whatever comes when.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const frame = @import("../core/parquet/frame.zig");
const metadata = @import("../core/parquet/metadata.zig");
const fastpath = @import("../core/writer/fastpath.zig");
const keeper = @import("output/parquet_keeper.zig");
const parquet = @import("output/parquet.zig");
const typed = @import("output/parquet_rows.zig");
const query = @import("query.zig");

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

fn replaced(a: std.mem.Allocator, form: []const u8, dir: []const u8) ![]const u8 {
    var out = form;
    for ([_][]const u8{ "a", "b" }) |name| {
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
    const sql = try replaced(a, "SELECT id + 1 AS id, s FROM {a}", dir);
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
    var writes: usize = 0;
    while (true) : (writes += 1) {
        var broken: Broken = .{ .left = writes };
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 3, .all_workers = true }, null, null);
        defer q.deinit();
        var sink = parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), .{ .ctx = &broken, .write = Broken.write, .reset = Broken.reset });
        defer sink.deinit();
        sink.options.cuts.rows = 1000;
        _ = q.run(t.allocator, sink.sink()) catch |err| {
            try t.expectEqual(error.NoSpaceLeft, err);
            try t.expectEqual(1, broken.after);
            continue;
        };
        break;
    }
    try t.expect(writes > 20);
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

    fn sinkOf() !*parquet.ParquetSink {
        const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
        sink.options.cuts = .{ .rows = 2000 };
        return sink;
    }

    /// One worker: all rows in order.
    fn inOrder(h: *Hands, a: std.mem.Allocator) ![]const u8 {
        const sink = try sinkOf();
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
        const sink = try sinkOf();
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
    try to.begin.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
    const own = (try to.keep.?(to.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 2)).?;
    defer own.step.deinit(own.step.ctx);
    const w = own.step.worker(own.step.ctx, 0);
    try t.expectError(error.DecimalValueExceedsPrecision, Hands.follow(w, to, try w.tile(w.ctx, tile)));
    try t.expectEqual(1, sink.tile_rgs_encoded);
}
