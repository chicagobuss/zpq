//! The largest groups, found by counting rows in cells first, against all groups made in one go by the plainest means.

const std = @import("std");
const c = @import("../contract.zig");
const cells = @import("cells.zig");
const written = @import("cells_written.zig");
const group = @import("group.zig");
const rows = @import("rows.zig");
const shapes = @import("../shapes.zig");
const stored = @import("../stored.zig");
const t = std.testing;

const Row = struct { k: ?i64, z: f64, v: i64, kept: bool };
/// Four keys.
const zs = [_]f64{ 0.0, -0.0, 1.5, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64) };

fn column(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
    return tile.columns[id.index()];
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = column };
const schema: c.Schema = &.{
    .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "z", .meaning = .{ .float = .f64 } },
    .{ .name = "count(*)", .meaning = .{ .int = .{} } },
    .{ .name = "min(v)", .meaning = .{ .int = .{} }, .nullable = true },
};
const keys: []const c.ProgramId = &.{ .of(0), .of(1) };

/// Which keys tell the groups apart: both, or the first one alone, as if the other were made of it.
const By = enum { both, first };

fn counting(by: By, look: Look, wanted: usize, ties: c.GroupPlan.Only.Ties) c.Step {
    return .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .cells = .{
        .keys = if (by == .both) keys else keys[0..1],
        .how = if (look == .fixed) .{ .in_cells = 64 << 20 } else .written,
        .wanted = wanted,
        .must_repeat = ties == .open,
    } } };
}

/// How rows are counted, and by how many workers.
const Look = union(enum) {
    fixed: struct { cells.Size, usize },
    written: usize,

    fn workers(look: Look) usize {
        return switch (look) {
            .fixed => |how| how[1],
            .written => |n| n,
        };
    }

    fn start(look: Look, step: c.Step, lease: c.Lease) !c.RunningStep {
        return switch (look) {
            .fixed => |how| cells.startWith(step, lease, how[1], evaluator, how[0]),
            .written => |n| written.startWith(step, lease, n, evaluator, .{ .lists = .{ .shares = 16, .chunk = 512 } }),
        };
    }
};

fn grouping(by: By, look: Look, wanted: usize, ties: c.GroupPlan.Only.Ties) c.Step {
    return .{ .relation = .of(0), .inputs = &.{.of(0)}, .schema = schema, .op = .{ .group = .{
        .keys = keys,
        .enough = if (by == .both) null else .{ .keys = &.{0}, .once = &.{} },
        .totals = &.{ .{ .keep = .count }, .{ .keep = .min_int, .arg = .of(2) } },
        .order = if (look == .written or look.workers() > 1) .told else if (ties == .by_position) .kept else .appearance,
        .only = .{ .cells = .{ .step = .of(0) }, .total = 0, .wanted = wanted, .ties = ties },
    } } };
}

const per_segment = 250;

/// The rows of a tile. Those of every other segment have codes for their keys, and of the others if it's `turned`. Not
/// the last ones of a segment: a writer can give up on a dictionary.
fn tileOf(a: std.mem.Allocator, all: []const Row, segment: usize, first: usize, end: usize, turned: bool) !c.Tile {
    const input = all[first..end];
    const words = (input.len + 63) / 64;
    const valid = try a.alloc(u64, words);
    const keep = try a.alloc(u64, words);
    @memset(valid, 0);
    @memset(keep, 0);
    const k = try a.alloc(i64, input.len);
    const z = try a.alloc(f64, input.len);
    const v = try a.alloc(i64, input.len);
    for (input, k, z, v, 0..) |row, *one, *two, *three, i| {
        one.* = row.k orelse -7; // what stands there for NULL is nobody's business
        two.* = row.z;
        three.* = row.v;
        if (row.k != null) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        if (row.kept) keep[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    }
    const columns = try a.alloc(c.Column, 3);
    columns[0] = .{ .valid = valid, .data = .{ .int = k } };
    columns[1] = .{ .data = .{ .double = z } };
    columns[2] = .{ .data = .{ .int = v } };
    if ((segment % 2 == 0) != turned and first < per_segment / 4 * 3) {
        // A dictionary with the values of all rows of the segment, from the last to the first. Of those that are there
        // several times a row has any one. It has the same name in every segment.
        const some_k = try a.alloc(i64, all.len);
        const some_z = try a.alloc(f64, all.len);
        for (0..all.len) |i| {
            some_k[i] = all[all.len - 1 - i].k orelse -7;
            some_z[i] = all[all.len - 1 - i].z;
        }
        const codes = try a.alloc(u32, input.len);
        for (codes, input, first..) |*code, row, at| {
            code.* = @intCast(all.len - 1 - at);
            const before = at -| 9;
            for (all[before..at], before..) |other, i| if (std.meta.eql(other.k, row.k) and other.z == row.z) {
                code.* = @intCast(all.len - 1 - i);
            };
        }
        columns[0].data = .{ .dictionary = .{ .values = .{ .int = some_k }, .codes = codes, .id = 5 } };
        columns[1].data = .{ .dictionary = .{ .values = .{ .double = some_z }, .codes = codes, .id = 6 } };
    }
    return .{ .columns = columns, .len = input.len, .segment = segment, .first = first, .keep = keep };
}

fn feed(store: c.RunningStep, workers: usize, input: []const Row, per: usize, turned: bool) !c.Outcome {
    var segments = std.mem.window(Row, input, per_segment, per_segment);
    var segment: usize = 0;
    while (segments.next()) |some| : (segment += 1) {
        const worker = store.worker(store.ctx, segment * 7 % workers);
        var first: usize = 0;
        while (first < some.len) : (first += per) {
            var lent: std.heap.ArenaAllocator = .init(t.allocator);
            defer lent.deinit();
            const end = @min(some.len, first + per);
            _ = try worker.tile(worker.ctx, try tileOf(lent.allocator(), some, segment, first, end, turned));
        }
        _ = try worker.endSegment(worker.ctx, segment, null);
    }
    var more = true;
    while (more) {
        more = false;
        for (0..workers) |n| {
            const worker = store.worker(store.ctx, n);
            switch (try worker.drain(worker.ctx)) {
                .done => {},
                .again => more = true,
                .not_proven => |reason| return .{ .not_proven = reason },
            }
        }
    }
    return store.seal(store.ctx);
}

const Of = struct {
    k: ?i64,
    z: f64,
    count: u64 = 0,
    min: i64 = std.math.maxInt(i64),
    /// Of its first row, in the order of the input.
    at: usize,
};

fn same(a: anytype, b: anytype) bool {
    return a.k == b.k and (a.z == b.z or std.math.isNan(a.z) and std.math.isNan(b.z));
}

/// In order of first appearance.
fn allOf(a: std.mem.Allocator, input: []const Row) ![]Of {
    var all: std.ArrayList(Of) = .empty;
    for (input, 0..) |row, i| if (row.kept) {
        const one = for (all.items) |*one| {
            if (same(one, row)) break one;
        } else one: {
            try all.append(a, .{ .k = row.k, .z = row.z, .at = i });
            break :one &all.items[all.items.len - 1];
        };
        one.count += 1;
        one.min = @min(one.min, row.v);
    };
    return all.items;
}

fn larger(_: void, a: Of, b: Of) bool {
    return a.count > b.count or a.count == b.count and a.at < b.at;
}

const Ended = enum { answered, too_many_left, too_few_have };

fn run(
    input: []const Row,
    all: []const Of,
    wanted: usize,
    ties: c.GroupPlan.Only.Ties,
    look: Look,
    per: usize,
) !Ended {
    return runBy(.both, input, all, wanted, ties, look, per);
}

/// However many workers count, each cell is left or not, and for the same number of rows.
fn sameCells(input: []const Row, wanted: usize, size: cells.Size) !void {
    const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 0, .least = true };
    var stores: [3]c.RunningStep = undefined;
    var products: [3]?c.Product = undefined;
    var made: usize = 0;
    defer for (stores[0..made]) |store| store.deinit(store.ctx);
    for (&stores, &products, [_]usize{ 1, 2, 7 }) |*store, *product, workers| {
        const look: Look = .{ .fixed = .{ size, workers } };
        store.* = try look.start(counting(.both, look, wanted, .open), lease);
        made += 1;
        product.* = switch (try feed(store.*, workers, input, 100, false)) {
            .sealed => |some| some,
            .not_proven => null,
            .streamed => unreachable,
        };
    }
    for (products[1..]) |product| {
        try t.expectEqual(products[0] == null, product == null);
        if (product) |some| {
            try t.expectEqual(products[0].?.cells.least, some.cells.least);
            try t.expectEqualSlices(u64, products[0].?.cells.heavy, some.cells.heavy);
        }
    }
}

/// Count, group what is left, and compare the largest with those of all groups.
fn runBy(
    by: By,
    input: []const Row,
    all: []const Of,
    wanted: usize,
    ties: c.GroupPlan.Only.Ties,
    look: Look,
    per: usize,
) !Ended {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 0, .least = true };
    const workers = look.workers();
    const first = try look.start(counting(by, look, wanted, ties), lease);
    defer first.deinit(first.ctx);
    const counted = switch (try feed(first, workers, input, per, false)) {
        .sealed => |product| product,
        .not_proven => return .too_many_left,
        .streamed => unreachable,
    };
    try t.expect(counted.cells.least >= 2);
    const second = try group.start(grouping(by, look, wanted, ties), &.{counted}, lease, workers, evaluator);
    defer second.deinit(second.ctx);
    const product = switch (try feed(second, workers, input, per, true)) {
        .sealed => |product| product,
        .not_proven => {
            try t.expect(look == .fixed and (ties == .open or counted.cells.least > 2));
            return .too_few_have;
        },
        .streamed => unreachable,
    };
    const reader = try stored.open(product, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1);
    defer reader.deinit();
    var all_got: std.ArrayList(Of) = .empty;
    var placed = true;
    var n: usize = 0;
    while (try reader.segment(0, n)) : (n += 1) while (try reader.nextTile(0, .{})) |next| {
        const tile = next.offer.tile;
        placed = placed and tile.positions.len > 0;
        for (0..tile.len) |i| try all_got.append(a, .{
            .k = if (rows.value(tile.columns[0], i)) |k| k.int else null,
            .z = rows.value(tile.columns[1], i).?.double,
            .count = @intCast(rows.value(tile.columns[2], i).?.int),
            .min = rows.value(tile.columns[3], i).?.int,
            // The one worker with fixed sizes makes them in the order of their first rows, and nobody says more.
            .at = if (tile.positions.len == 0) all_got.items.len else at: {
                const position = try tile.position(i);
                break :at @intCast(position.segment * per_segment + position.row);
            },
        });
    };
    const got = all_got.items;
    const want = try a.dupe(Of, all);
    std.mem.sort(Of, want, {}, larger);
    std.mem.sort(Of, got, {}, larger);
    const most = if (ties == .open) wanted else @min(wanted, want.len);
    try t.expect(got.len >= most and want.len >= most);
    for (want[0..most], got[0..most]) |x, y| {
        try t.expect(same(x, y));
        try t.expectEqual(x.count, y.count);
        try t.expectEqual(x.min, y.min);
        if (placed) try t.expectEqual(x.at, y.at);
    }
    return .answered;
}

/// Whether the exact look has to find that few enough groups can be among the largest.
fn proves(all: []Of, wanted: usize, alone: bool) bool {
    std.mem.sort(Of, all, {}, larger);
    const least = if (all.len < wanted) 2 else @max(2, written.firstOf(written.stepOf(all[wanted - 1].count)));
    var left: usize = 0;
    for (all) |one| left += @intFromBool(one.count >= least);
    return left <= all.len / 8 and (alone or left >= wanted);
}

test "the largest groups are the same whether or not rows were counted by cells first" {
    var prng = std.Random.DefaultPrng.init(23);
    const random = prng.random();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ended: std.EnumArray(Ended, usize) = .initFill(0);
    var exact: std.EnumArray(Ended, usize) = .initFill(0);
    var more: usize = 0;
    shapes.forget();
    for (0..40) |round| {
        // How many of ten rows have one of a few keys, and of how many keys the others have one.
        const often = random.uintLessThan(usize, 10);
        const others = ([_]i64{ 300, 5000, 1 << 40 })[round % 3];
        const input = try a.alloc(Row, 1 + random.uintLessThan(usize, 3000));
        for (input) |*row| {
            const hot = random.uintLessThan(usize, 10) < often;
            const of: i64 = if (hot) 1 + random.intRangeLessThan(i64, 0, 6) else others;
            const k = random.intRangeLessThan(i64, 0, of);
            row.* = .{
                .k = if (hot and k == 3) null else k,
                .z = if (hot) zs[random.uintLessThan(usize, zs.len)] else 1.5,
                .v = random.intRangeAtMost(i64, -1000, 1000),
                .kept = random.uintLessThan(u8, 8) > 0,
            };
        }
        const all = try allOf(a, input);
        // Few cells have several keys each, and narrow ones are full early.
        for ([_]u6{ 6, 10, 15 }) |log2| for ([_]u3{ 1, 2, 3, 4 }) |log2_width| for ([_]usize{ 1, 10, 13 }) |wanted| {
            errdefer std.debug.print("round {d}: {d} rows, 2^{d} cells, width 2^{d}, {d} wanted\n", .{
                round, input.len, log2, log2_width, wanted,
            });
            const size: cells.Size = .{ .log2 = log2, .log2_width = log2_width };
            try sameCells(input, wanted, size);
            const look: Look = .{ .fixed = .{ size, 1 + round % 3 } };
            const how = try run(input, all, wanted, .open, look, 100);
            ended.getPtr(how).* += 1;
            const alone = try run(input, all, wanted, .by_position, look, 100);
            // By position there is an answer wherever there is one without, and in some cases more.
            try t.expect(how != .answered or alone == .answered);
            more += @intFromBool(how != alone);
        };
        for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 1, 10, 13 }) |wanted| for ([_]bool{ false, true }) |alone| {
            errdefer std.debug.print("round {d}: {d} rows, {d} workers, {d} wanted, alone {}\n", .{
                round, input.len, workers, wanted, alone,
            });
            const ties: c.GroupPlan.Only.Ties = if (alone) .by_position else .open;
            const how = try run(input, all, wanted, ties, .{ .written = workers }, 100);
            try t.expectEqual(proves(try a.dupe(Of, all), wanted, alone), how == .answered);
            exact.getPtr(how).* += 1;
        };
    }
    try t.expect(exact.get(.answered) > 20 and exact.get(.too_many_left) > 20);
    for (std.enums.values(Ended)) |one| try t.expect(ended.get(one) > 20);
    try t.expect(more > 0);
    try t.expect(shapes.rowsBy(.group_leaves_out) > 10_000);
}

test "rows are counted by the codes of the only key as they are by its values" {
    var prng = std.Random.DefaultPrng.init(29);
    const random = prng.random();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ended: std.EnumArray(Ended, usize) = .initFill(0);
    for (0..40) |round| {
        const often = random.uintLessThan(usize, 10);
        const input = try a.alloc(Row, 1 + random.uintLessThan(usize, 3000));
        for (input) |*row| {
            const hot = random.uintLessThan(usize, 10) < often;
            // Some keys have more rows than others by far, and there is one among them for which nothing stands.
            const k = if (hot)
                random.intRangeLessThan(i64, 0, 1 + random.intRangeLessThan(i64, 0, 9))
            else
                random.intRangeLessThan(i64, 9, 1 << 40);
            row.* = .{
                .k = if (hot and k == 3) null else k,
                .z = if (@mod(k, 2) == 0) 1.5 else std.math.inf(f64),
                .v = random.intRangeAtMost(i64, -1000, 1000),
                .kept = random.uintLessThan(u8, 8) > 0,
            };
        }
        const all = try allOf(a, input);
        for ([_]Look{ .{ .fixed = .{ .of(input.len, null, 64 << 20), 1 } }, .{ .written = 1 }, .{ .written = 3 } }) |look| {
            for ([_]usize{ 1, 7, 11 }) |wanted| for ([_]bool{ false, true }) |alone| for ([_]usize{ 40, 250 }) |per| {
                errdefer std.debug.print("round {d}: {d} rows, {any}, {d} wanted, alone {}\n", .{
                    round, input.len, look, wanted, alone,
                });
                shapes.forget();
                const how = try runBy(.first, input, all, wanted, if (alone) .by_position else .open, look, per);
                if (look == .fixed) continue;
                try t.expectEqual(proves(try a.dupe(Of, all), wanted, alone), how == .answered);
                ended.getPtr(how).* += 1;
                // By values are only the last rows of a segment that has a dictionary, and all rows of every other one.
                const by_code = shapes.rowsBy(.cells_by_code);
                try t.expect(by_code > 0 and shapes.rowsBy(.cells_written) + by_code == rowsKept(input));
            };
        }
    }
    try t.expect(ended.get(.answered) > 20 and ended.get(.too_many_left) > 20);
}

fn rowsKept(input: []const Row) usize {
    var n: usize = 0;
    for (input) |row| n += @intFromBool(row.kept);
    return n;
}

/// Key `k` stands `n` times.
fn repeated(a: std.mem.Allocator, all: *std.ArrayList(Row), k: i64, n: usize) !void {
    for (0..n) |i| try all.append(a, .{ .k = k, .z = 0, .v = @intCast(i), .kept = true });
}

test "counts that are equal at the edge of what is wanted go to those that came first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var input: std.ArrayList(Row) = .empty;
    // Every hundredth key is there twice, so the first ten of these are the answer.
    for (0..2000) |i| try repeated(a, &input, @intCast(i), if (i % 100 == 99) 2 else 1);
    const all = try allOf(a, input.items);
    const many: Look = .{ .fixed = .{ .{ .log2 = 16, .log2_width = 1 }, 1 } };
    for ([_]usize{ 1, 10, 13, 20, 21, 300, 1999, 5000 }) |wanted| for ([_]usize{ 1, 64, 250 }) |per| {
        for ([_]usize{ 1, 2, 3 }) |workers| for ([_]c.GroupPlan.Only.Ties{ .open, .by_position }) |ties| {
            const ends: Ended = if (wanted <= 20 or ties == .by_position) .answered else .too_many_left;
            try t.expectEqual(ends, try run(input.items, all, wanted, ties, .{ .written = workers }, per));
        };
    };
    for ([_]usize{ 1, 10, 13, 20 }) |wanted| for ([_]usize{ 1, 64, 250 }) |per|
        try t.expectEqual(.answered, try run(input.items, all, wanted, .open, many, per));
    // There aren't as many with two rows. One of those with a row may have been left out.
    try t.expectEqual(.too_few_have, try run(input.items, all, 21, .open, many, 64));
    // Unless the first ones stay, whatever tiles they come in.
    for ([_]usize{ 10, 21, 300, 1999, 5000 }) |wanted| for ([_]usize{ 1, 64, 250 }) |per|
        try t.expectEqual(.answered, try run(input.items, all, wanted, .by_position, many, per));
}

test "the first keys with a single row stay, also those that share their cell with others" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var input: std.ArrayList(Row) = .empty;
    // With 2048 cells for three hundred keys, some that come early share one. Rows that a filter drops are of no key.
    for (0..200) |i| {
        try repeated(a, &input, @intCast(1000 + i), 1);
        input.items[i].kept = i % 5 != 0;
    }
    // Far from the first rows, and in a segment after all that are wanted: NULL, and another one, with some rows each.
    for (0..150) |i| try repeated(a, &input, @intCast(5000 + i), 1);
    for (0..3) |_| try input.append(a, .{ .k = null, .z = -0.0, .v = 5, .kept = true });
    try repeated(a, &input, 7, 2);
    const all = try allOf(a, input.items);
    const some: Look = .{ .fixed = .{ .{ .log2 = 11, .log2_width = 1 }, 1 } };
    const none: Look = .{ .fixed = .{ .{ .log2 = 16, .log2_width = 1 }, 1 } };
    for ([_]Look{ some, none, .{ .written = 1 }, .{ .written = 3 } }) |look| for ([_]usize{ 1, 2, 3, 40, 200, 230 }) |wanted| {
        errdefer std.debug.print("{d} wanted, {any}\n", .{ wanted, look });
        for ([_]usize{ 1, 64, 250 }) |per|
            try t.expectEqual(.answered, try run(input.items, all, wanted, .by_position, look, per));
        const open: Ended = if (wanted <= 2) .answered else if (look == .fixed) .too_few_have else .too_many_left;
        try t.expectEqual(open, try run(input.items, all, wanted, .open, look, 64));
    };
}

test "if more than two rows are asked for, the first keys with fewer say nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var input: std.ArrayList(Row) = .empty;
    // One key of five has two rows, so only those with three are few enough.
    for (0..500) |i| try repeated(a, &input, @intCast(i), if (i % 50 == 0) 3 else if (i % 5 == 0) 2 else 1);
    const all = try allOf(a, input.items);
    const look: Look = .{ .fixed = .{ .{ .log2 = 16, .log2_width = 2 }, 1 } };
    for ([_]c.GroupPlan.Only.Ties{ .open, .by_position }) |ties| {
        try t.expectEqual(.answered, try run(input.items, all, 10, ties, look, 64));
        try t.expectEqual(.too_few_have, try run(input.items, all, 11, ties, look, 64));
        // The exact look knows that already, since all with two rows would be too many.
        try t.expectEqual(.answered, try run(input.items, all, 10, ties, .{ .written = 2 }, 64));
        try t.expectEqual(.too_many_left, try run(input.items, all, 11, ties, .{ .written = 2 }, 64));
    }
}

test "a full cell stays, and says nothing of how many rows are left" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var input: std.ArrayList(Row) = .empty;
    // Most rows are of one key. Its cell counts to three, so nobody knows before the second read.
    try repeated(a, &input, 5, 3000);
    for (0..500) |i| try repeated(a, &input, @intCast(100 + i), 1);
    const all = try allOf(a, input.items);
    try t.expectEqual(.answered, try run(input.items, all, 1, .open, .{ .fixed = .{ .{ .log2 = 16, .log2_width = 1 }, 1 } }, 250));
    // All cells are full, so nothing would be left out.
    input.clearRetainingCapacity();
    for (0..64 * 20) |i| try repeated(a, &input, @intCast(i), 3);
    const three = try allOf(a, input.items);
    try t.expectEqual(.too_many_left, try run(input.items, three, 1, .open, .{ .fixed = .{ .{ .log2 = 6, .log2_width = 1 }, 1 } }, 250));
}

fn countAndGroup(a: std.mem.Allocator, by: By, input: []const Row, look: Look) !void {
    const lease: c.Lease = .{ .allocator = a, .bytes = 0, .least = true };
    const workers = look.workers();
    const first = try look.start(counting(by, look, 1, .open), lease);
    defer first.deinit(first.ctx);
    const counted = (try feed(first, workers, input, 100, false)).sealed;
    const second = try group.start(grouping(by, look, 1, .open), &.{counted}, lease, workers, evaluator);
    defer second.deinit(second.ctx);
    try t.expectEqual(.sealed, std.meta.activeTag(try feed(second, workers, input, 100, true)));
}

test "running out of memory while rows are counted by cells, or after, loses nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var input: std.ArrayList(Row) = .empty;
    try repeated(arena.allocator(), &input, 1, 20);
    for (0..300) |i| try repeated(arena.allocator(), &input, @intCast(100 + i), 1);
    for ([_]Look{ .{ .fixed = .{ .{ .log2 = 12, .log2_width = 1 }, 1 } }, .{ .fixed = .{ .{ .log2 = 12, .log2_width = 4 }, 2 } }, .{ .fixed = .{ .{ .log2 = 12, .log2_width = 1 }, 2 } }, .{ .written = 2 } }) |look| for ([_]By{ .both, .first }) |by|
        try t.checkAllAllocationFailures(t.allocator, countAndGroup, .{ by, input.items, look });
}

test "if no group can have as many values as a cell needs rows, nothing is read a second time" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var input: std.ArrayList(Row) = .empty;
    // 300 rows for each of seven keys, and one or two for the others. Hardly a cell in a hundred has several of these.
    for (0..7) |i| try repeated(a, &input, @intCast(i), 300);
    for (0..400) |i| try repeated(a, &input, @intCast(100 + i), 1 + i % 2);
    const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 0, .least = true };
    for ([_]u3{ 2, 3, 4 }) |log2_width| for ([_]usize{ 1, 3 }) |workers| {
        var least: ?u64 = null;
        for ([_]u64{ std.math.maxInt(u64), 1000, 3, 2, 1, 0 }) |values| {
            errdefer std.debug.print("width 2^{d}, {d} workers, {d} values\n", .{ log2_width, workers, values });
            const look: Look = .{ .fixed = .{ .{ .log2 = 16, .log2_width = log2_width }, workers } };
            var step = counting(.first, look, 5, .open);
            step.op.cells.values = values;
            const running = try look.start(step, lease);
            defer running.deinit(running.ctx);
            switch (try feed(running, workers, input.items, 100, false)) {
                .sealed => |product| {
                    try t.expectEqual(least orelse product.cells.least, product.cells.least);
                    least = product.cells.least;
                    try t.expect(least.? <= values);
                },
                .not_proven => |why| {
                    try t.expectEqual(.proof, why);
                    try t.expect(least.? > values);
                },
                .streamed => unreachable,
            }
        }
        try t.expectEqual(3, least.?);
    };
}
