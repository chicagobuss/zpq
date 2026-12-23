//! All rows in order, against a stable sort of the plain rows. The step's sizes are small here, so that a few rows are
//! many.
const std = @import("std");
const c = @import("../contract.zig");
const order = @import("order.zig");
const rows = @import("rows.zig");
const run = @import("run_tests.zig");
const shapes = @import("../shapes.zig");
const A = std.mem.Allocator;
const t = std.testing;

const small: order.Sizes = .{ .most_rows = 100, .piece_rows = 60, .most_pieces = 9, .stretch_rows = 90, .shift = 6 };

/// What each row holds: a value of few, of many, a text, and which row it is.
const schema: c.Schema = &.{
    .{ .name = "few", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "many", .meaning = .{ .float = .f64 }, .nullable = true },
    .{ .name = "text", .meaning = .text },
    .{ .name = "row", .meaning = .{ .int = .{} } },
};
const segment_rows = 70;

const Example = struct {
    plain: c.Tile,

    fn init(a: A, r: std.Random, len: usize) !Example {
        const few = try a.alloc(i64, len);
        const many = try a.alloc(f64, len);
        const texts = try a.alloc(c.Text, len);
        const row = try a.alloc(i64, len);
        const bits = [2][]u64{ try a.alloc(u64, (len + 63) / 64), try a.alloc(u64, (len + 63) / 64) };
        for (bits) |some| @memset(some, 0);
        const kinds = r.intRangeAtMost(u32, 1, 5);
        for (few, many, texts, row, 0..) |*x, *y, *text, *n, i| {
            x.* = r.uintLessThan(u32, kinds);
            y.* = @as(f64, @floatFromInt(r.intRangeAtMost(i32, -500, 500))) / 4;
            const front = if (r.boolean()) "a longer text " else "";
            text.* = try std.fmt.allocPrint(a, "{s}{d}", .{ front, r.uintLessThan(u32, 30) });
            n.* = @intCast(i);
            for (bits) |some| if (r.uintLessThan(u32, 8) > 0) {
                some[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            };
        }
        return .{ .plain = .{ .len = len, .columns = try a.dupe(c.Column, &.{
            .{ .valid = bits[0], .data = .{ .int = few } },
            .{ .valid = bits[1], .data = .{ .double = many } },
            .{ .data = .{ .bytes = texts } },
            .{ .data = .{ .int = row } },
        }) } };
    }

    /// Hand each segment to some worker, in no order.
    fn give(own: Example, a: A, r: std.Random, step: c.RunningStep, workers: usize) !void {
        const segments = try a.alloc(usize, std.math.divCeil(usize, own.plain.len, segment_rows) catch unreachable);
        for (segments, 0..) |*segment, i| segment.* = i;
        r.shuffle(usize, segments);
        for (segments) |segment| {
            const from = segment * segment_rows;
            const lanes = try a.alloc(usize, @min(segment_rows, own.plain.len - from));
            for (lanes, from..) |*lane, row| lane.* = row;
            const all: rows.Source = .{ .columns = own.plain.columns };
            const tile = try rows.gather(a, all, .{ .rows = lanes }, .{ .segment = segment });
            const worker = step.worker(step.ctx, r.uintLessThan(usize, workers));
            _ = try worker.tile(worker.ctx, tile);
        }
    }
};

const Asked = struct {
    keys: []const c.SortKey,
    columns: []const usize,
    offset: usize,

    fn random(a: A, r: std.Random, len: usize) !Asked {
        const keys = try a.alloc(c.SortKey, r.uintLessThan(usize, 4));
        const columns = try a.alloc(usize, keys.len);
        for (keys, columns) |*key, *column| {
            // Hardly ever by the row, since that leaves nothing for the next key.
            column.* = if (r.uintLessThan(u32, 9) == 0) 3 else r.uintLessThan(usize, 3);
            key.* = .{
                .expr = .of(column.*),
                .direction = if (r.boolean()) .asc else .desc,
                .nulls = if (r.boolean()) .first else .last,
            };
        }
        return .{ .keys = keys, .columns = columns, .offset = if (r.boolean()) 0 else r.uintLessThan(usize, len + 10) };
    }

    fn start(asked: Asked, a: A, sizes: order.Sizes, workers: usize, bytes: usize) !c.RunningStep {
        return order.startWith(sizes, .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .sort = .{
            .keys = asked.keys,
            .columns = asked.columns,
            .offset = asked.offset,
        } } }, .{ .allocator = a, .bytes = bytes }, workers);
    }

    const By = struct {
        asked: Asked,
        plain: c.Tile,

        fn before(by: By, a: usize, b: usize) bool {
            return for (by.asked.keys, by.asked.columns) |key, column| {
                const from = by.plain.columns[column];
                const one = rows.value(from, a);
                const other = rows.value(from, b);
                const found = rows.order(one, other, key.direction == .desc, key.nulls == .first);
                if (found != .eq) break found == .lt;
            } else false;
        }
    };

    fn expect(asked: Asked, a: A, plain: c.Tile, product: c.Product) !void {
        const want = try a.alloc(usize, plain.len);
        for (want, 0..) |*row, i| row.* = i;
        std.mem.sort(usize, want, By{ .asked = asked, .plain = plain }, By.before);
        const groups = product.groups;
        const left = want[@min(asked.offset, want.len)..];
        try t.expectEqual(left.len, groups.len);
        // Not one after another, since nobody promises that.
        const indices = try a.alloc(usize, left.len);
        for (indices, 0..) |*index, i| index.* = left.len - 1 - i;
        const got = try groups.gather(groups.ctx, indices, .{ .allocator = a, .bytes = 0 });
        for (indices, 0..) |index, lane| for (plain.columns, got.columns) |from, to| {
            const one = rows.value(from, left[index]);
            const other = rows.value(to, lane);
            errdefer std.debug.print("at {d}: want {any}, got {any}\n", .{ index, one, other });
            try t.expect(if (one) |x| other != null and x.equal(other.?) else other == null);
        };
    }
};

test "spine order: random keys give what a stable sort gives, with any number of workers" {
    shapes.forget();
    for (0..250) |seed| {
        errdefer std.debug.print("seed {d}\n", .{seed});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var random: std.Random.DefaultPrng = .init(seed);
        const r = random.random();
        const example: Example = try .init(a, r, r.uintLessThan(usize, if (seed % 5 == 0) 130 else 1500));
        const asked: Asked = try .random(a, r, example.plain.len);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            errdefer std.debug.print("{d} workers, {any}\n", .{ workers, asked });
            const step = try asked.start(t.allocator, small, workers, 1 << 20);
            defer step.deinit(step.ctx);
            try example.give(a, r, step, workers);
            try asked.expect(a, example.plain, try run.seal(step, workers, seed % 4 == 0));
        }
    }
    for ([_]shapes.Path{ .order_dealt, .order_arranged, .window_cut_by_value, .heads_dealt, .heads_compared }) |path| {
        errdefer std.debug.print("{t} didn't run\n", .{path});
        try t.expect(shapes.rowsBy(path) > 0);
    }
}

test "spine order: the pieces are the same for any number of workers and any limit" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var random: std.Random.DefaultPrng = .init(3);
    const example: Example = try .init(a, random.random(), 2000);
    const by_few: c.SortKey = .{ .expr = .of(0), .direction = .asc, .nulls = .last };
    const asked: Asked = .{ .keys = &.{by_few}, .columns = &.{0}, .offset = 0 };
    var want: ?[]const u32 = null;
    for ([_]usize{ 1, 3, 8 }) |workers| for ([_]usize{ 0, 1 << 14, 1 << 34 }) |bytes| {
        const step = try asked.start(t.allocator, small, workers, bytes);
        defer step.deinit(step.ctx);
        try example.give(a, random.random(), step, workers);
        _ = try run.seal(step, workers, false);
        const s: *const order.OrderStore = @ptrCast(@alignCast(step.ctx));
        if (want) |first| try t.expectEqualSlices(u32, first, s.first) else want = try a.dupe(u32, s.first);
    };
    // Most rows are equal to many others. Even so no piece has much more than its share.
    try t.expectEqual(small.most_pieces + 1, want.?.len);
    for (want.?[0..small.most_pieces], want.?[1..]) |from, to| try t.expect(to - from < 2 * 2000 / small.most_pieces);
}

test "spine order: with no memory left it stops and holds nothing" {
    const Once = struct {
        fn all(gpa: A, len: usize, sorts: bool) !void {
            var arena: std.heap.ArenaAllocator = .init(t.allocator);
            defer arena.deinit();
            var random: std.Random.DefaultPrng = .init(11);
            const example: Example = try .init(arena.allocator(), random.random(), len);
            const asked: Asked = .{ .offset = 3, .keys = if (sorts) &.{
                .{ .expr = .of(2), .direction = .asc, .nulls = .last },
                .{ .expr = .of(0), .direction = .desc, .nulls = .first },
            } else &.{}, .columns = if (sorts) &.{ 2, 0 } else &.{} };
            const step = try asked.start(gpa, small, 2, 1 << 20);
            defer step.deinit(step.ctx);
            try example.give(arena.allocator(), random.random(), step, 2);
            try asked.expect(arena.allocator(), example.plain, try run.seal(step, 2, false));
        }
    };
    try t.checkAllAllocationFailures(t.allocator, Once.all, .{ 260, true });
    try t.checkAllAllocationFailures(t.allocator, Once.all, .{ 90, true });
    try t.checkAllAllocationFailures(t.allocator, Once.all, .{ 150, false });
}
