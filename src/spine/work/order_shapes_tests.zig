//! ORDER BY, window functions and the rows both are made of, over the same rows said in every way that tiles can say
//! them. What the two steps seal is read as the next step would read it.
const std = @import("std");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const stored = @import("../stored.zig");
const rows = @import("rows.zig");
const Block = @import("block.zig").Block;
const sort = @import("sort.zig");
const window = @import("window.zig");
const A = std.mem.Allocator;
const t = std.testing;

fn column(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
    return tile.columns[id.index()];
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = column };

/// One column for each lane.
const schema = [_]c.Field{
    .{ .name = "name", .meaning = .text, .nullable = true },
    .{ .name = "size", .meaning = .float64, .nullable = true },
    .{ .name = "kind", .meaning = .int64, .nullable = true },
    .{ .name = "wide", .meaning = .int128, .nullable = true },
    .{ .name = "yes", .meaning = .boolean, .nullable = true },
};
const name = 0;
const size = 1;
const kind = 2;
const wide = 3;
const yes = 4;

const Example = enum {
    all_there,
    some_null,
    all_null,
    empty,
    /// Going down, each row comes before all those that were there before it.
    rising,
    /// So many are equal in `kind` that another key decides.
    one_kind,

    const usual = [_]Example{ .all_there, .some_null, .all_null, .empty };
};
/// More than a loop takes at once.
const most = 1300;

/// Many rows are equal in one column, and few in all.
fn example(a: A, which: Example) !c.Tile {
    const len: usize = if (which == .empty) 0 else most;
    const names = try a.alloc(c.Text, len);
    const sizes = try a.alloc(f64, len);
    const kinds = try a.alloc(i64, len);
    const wides = try a.alloc(i128, len);
    const yesses = try a.alloc(bool, len);
    const bits = try a.alloc([(most + 63) / 64]u64, schema.len);
    @memset(std.mem.sliceAsBytes(bits), 0);
    const special = [_]f64{ 0.0, -0.0, 1.5, -2.25, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64) };
    var random: std.Random.DefaultPrng = .init(7);
    const r = random.random();
    for (0..len) |i| {
        const which_name = r.uintLessThan(u32, 40);
        names[i] = if (which_name == 0) "" else try std.fmt.allocPrint(a, "{s}{d}", .{
            if (which_name % 2 == 0) "" else "a longer name ",
            which_name,
        });
        sizes[i] = special[r.uintLessThan(usize, special.len)];
        kinds[i] = r.intRangeAtMost(i64, -300, 300);
        wides[i] = @as(i128, r.intRangeAtMost(i8, -3, 3)) << 70;
        yesses[i] = r.boolean();
        if (which == .one_kind) kinds[i] = if (i % 257 == 0) 43 else 42;
        if (which == .rising) {
            names[i] = try std.fmt.allocPrint(a, "{d:0>12}", .{i});
            sizes[i] = @floatFromInt(i);
            kinds[i] = @intCast(i);
            wides[i] = @as(i128, @intCast(i)) << 60;
            yesses[i] = i > len / 2;
        }
        for (bits) |*word| if (which == .some_null and r.uintLessThan(u8, 9) > 0) {
            word[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        };
    }
    const columns = try a.dupe(c.Column, &.{
        .{ .data = .{ .bytes = names } },
        .{ .data = .{ .double = sizes } },
        .{ .data = .{ .int = kinds } },
        .{ .data = .{ .wide = wides } },
        .{ .data = .{ .boolean = yesses } },
    });
    if (which == .some_null or which == .all_null) for (columns, bits) |*one, *valid| {
        one.valid = valid;
    };
    return .{ .len = len, .columns = columns };
}

/// Bit for bit, unlike two keys: a step hands on the -0.0 it was given.
fn expectSame(want: ?rows.Value, got: ?rows.Value) !void {
    const same = if (want) |x| if (got) |y| switch (x) {
        .double => |one| y == .double and @as(u64, @bitCast(one)) == @as(u64, @bitCast(y.double)),
        else => std.meta.activeTag(x) == std.meta.activeTag(y) and x.equal(y),
    } else false else got == null;
    if (same) return;
    std.debug.print("want {any}, got {any}\n", .{ want, got });
    return error.TestExpectedEqual;
}

/// What a step sealed, tile by tile as another arm gets it.
const Again = struct {
    reader: c.Reader,
    schema: c.Schema,
    arena: *std.heap.ArenaAllocator,
    segment: usize = 0,

    fn open(gpa: A, product: c.Product, of: c.Schema) !Again {
        const arena = try gpa.create(std.heap.ArenaAllocator);
        errdefer gpa.destroy(arena);
        arena.* = .init(gpa);
        errdefer arena.deinit();
        const reader = try stored.open(product, .{ .allocator = arena.allocator(), .bytes = c.Lease.least_bytes }, 2);
        return .{ .reader = reader, .schema = of, .arena = arena };
    }

    fn next(again: *Again) !?c.Tile {
        const worker = again.segment % 2;
        if (!try again.reader.segment(worker, again.segment)) return null;
        again.segment += 1;
        const tile = (try again.reader.nextTile(worker, .{})).?.offer.tile;
        try t.expect(try again.reader.nextTile(worker, .{}) == null);
        try shapes.check(tile, null);
        try t.expectEqual(again.schema.len, tile.columns.len);
        for (again.schema, tile.columns) |field, got| try t.expectEqual(field.lane(), rows.columnType(got));
        return tile;
    }

    fn close(again: *Again) void {
        const gpa = again.arena.child_allocator;
        again.reader.close();
        again.reader.deinit();
        again.arena.deinit();
        gpa.destroy(again.arena);
    }
};

const Sort = struct {
    plan: c.SortPlan,
    workers: usize = 3,
    best_first: bool = false,
    /// Later segments come first.
    backwards: bool = false,
    /// It has to go through each loop for a small LIMIT, whatever says the values of its first key.
    every_loop: bool = false,

    /// Any keys, LIMIT and OFFSET.
    fn random(keys: *[3]c.SortKey, seed: u64) Sort {
        var source: std.Random.DefaultPrng = .init(seed);
        const r = source.random();
        const some = keys[0..r.intRangeAtMost(usize, 1, keys.len)];
        for (some) |*key| key.* = .{
            .expr = .of(r.uintLessThan(usize, schema.len)),
            .direction = if (r.boolean()) .asc else .desc,
            .nulls = if (r.boolean()) .first else .last,
        };
        return .{
            .plan = .{ .keys = some, .limit = r.intRangeAtMost(usize, 1, 35), .offset = r.uintLessThan(usize, 15) },
            .workers = ([_]usize{ 1, 3, 8 })[r.uintLessThan(usize, 3)],
            .backwards = r.boolean(),
        };
    }
};
const sorts = [_]Sort{
    .{ .plan = .{ .keys = &.{
        .{ .expr = .of(name), .direction = .asc, .nulls = .first },
        .{ .expr = .of(size), .direction = .desc, .nulls = .last },
    } } },
    .{ .plan = .{
        .keys = &.{
            .{ .expr = .of(yes), .direction = .desc, .nulls = .first },
            .{ .expr = .of(wide), .direction = .asc, .nulls = .last },
        },
        .limit = 300,
        .offset = 20,
    } },
    .{ .plan = .{ .keys = &.{.{ .expr = .of(size), .direction = .asc, .nulls = .last }}, .limit = 1 }, .every_loop = true },
    .{ .plan = .{ .keys = &.{.{ .expr = .of(kind), .direction = .asc, .nulls = .last }}, .limit = 7 }, .best_first = true },
    // Rows that are only kept, for several who read them.
    .{ .plan = .{} },
    .{ .plan = .{
        .keys = &.{
            .{ .expr = .of(yes), .direction = .asc, .nulls = .last },
            .{ .expr = .of(name), .direction = .desc, .nulls = .first },
        },
        .limit = 3,
        .offset = 2,
    }, .every_loop = true },
    .{ .plan = .{ .keys = &.{.{ .expr = .of(wide), .direction = .desc, .nulls = .first }}, .limit = 5 }, .backwards = true, .every_loop = true },
    .{ .plan = .{ .keys = &.{
        .{ .expr = .of(kind), .direction = .desc, .nulls = .last },
        .{ .expr = .of(size), .direction = .asc, .nulls = .first },
    }, .limit = 12 } },
    // More than a loop takes at once.
    .{ .plan = .{ .keys = &.{.{ .expr = .of(kind), .direction = .asc, .nulls = .last }}, .limit = 1040, .offset = 100 }, .workers = 1 },
};

const ByKeys = struct {
    keys: []const c.SortKey,
    plain: c.Tile,
    /// By row, if later segments come first.
    segments: []const u64 = &.{},

    fn before(by: ByKeys, a: usize, b: usize) bool {
        for (by.keys) |key| {
            const from = by.plain.columns[key.expr.index()];
            const one = rows.value(from, a);
            const other = rows.value(from, b);
            switch (rows.order(one, other, key.direction == .desc, key.nulls == .first)) {
                .lt => return true,
                .gt => return false,
                .eq => {},
            }
        }
        return by.segments.len > 0 and by.segments[a] > by.segments[b];
    }
};

/// Which rows a sort gives, by sorting them all where they are.
fn sorted(a: A, plan: c.SortPlan, by: ByKeys) ![]const usize {
    const all = try a.alloc(usize, by.plain.len);
    for (all, 0..) |*row, i| row.* = i;
    std.mem.sort(usize, all, by, ByKeys.before);
    const from = @min(plan.offset, all.len);
    return all[from..if (plan.limit) |limit| @min(all.len, from + limit) else all.len];
}

/// For each row, which one comes first of those from there on.
fn bestFrom(a: A, plain: c.Tile, plan: c.SortPlan) ![]const usize {
    const best = try a.alloc(usize, plain.len);
    const by: ByKeys = .{ .keys = plan.keys, .plain = plain };
    var i = plain.len;
    while (i > 0) {
        i -= 1;
        best[i] = if (i + 1 < plain.len and by.before(best[i + 1], i)) best[i + 1] else i;
    }
    return best;
}

const Loops = [shapes.Said.all.len][std.enums.values(shapes.Keep).len]bool;

test "spine sort: the order is the same in whatever way tiles say the rows" {
    const paths = [_]shapes.Path{ .sort_topk_bulk, .sort_topk_dict, .sort_topk_choose };
    var ran: [sorts.len][paths.len]Loops = @splat(@splat(@splat(@splat(false))));
    for (std.enums.values(Example)) |which| {
        errdefer std.debug.print("rows: {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const plain = try example(arena.allocator(), which);
        var want: [sorts.len + 1][]const usize = undefined;
        var best: [sorts.len][]const usize = undefined;
        for (sorts, want[0..sorts.len], &best) |one, *order, *first| {
            order.* = try sorted(arena.allocator(), one.plan, .{ .keys = one.plan.keys, .plain = plain });
            first.* = try bestFrom(arena.allocator(), plain, one.plan);
        }
        const segments = try arena.allocator().alloc(u64, plain.len);
        var stopped = false;
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var room: std.heap.ArenaAllocator = .init(t.allocator);
            defer room.deinit();
            var keys: [3]c.SortKey = undefined;
            const all = sorts ++ .{Sort.random(&keys, way.n * 8 + @backingInt(which))};
            errdefer std.debug.print("the last sort: {any}\n", .{all[sorts.len]});
            var steps: [all.len]c.RunningStep = undefined;
            var begun: usize = 0;
            defer for (steps[0..begun]) |step| step.deinit(step.ctx);
            for (all, &steps) |one, *step| {
                step.* = try sort.start(.{
                    .relation = .of(0),
                    .inputs = &.{},
                    .schema = &schema,
                    .op = .{ .sort = one.plan },
                }, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, one.workers, evaluator);
                begun += 1;
            }
            while (try way.next()) |from| {
                // A reader numbers its segments without a gap, and one that goes best first counts on it.
                const segment = from.segment / 2;
                for (0..from.len) |lane| if (way.row(lane)) |row| {
                    segments[row] = segment;
                };
                for (all, steps, 0..) |one, step, number| {
                    errdefer std.debug.print("sort {d}\n", .{number});
                    var tile = from;
                    tile.segment = if (one.backwards) 10_000 - segment else segment;
                    for (paths) |path| shapes.ran[@backingInt(path)].store(false, .monotonic);
                    const worker = step.worker(step.ctx, segment % one.workers);
                    _ = try worker.tile(worker.ctx, tile);
                    if (!one.every_loop) continue;
                    const said = way.said(way.tiles - 1, one.plan.keys[0].expr.index());
                    const form = for (shapes.Said.all, 0..) |form, i| {
                        if (std.meta.eql(form, said)) break i;
                    } else unreachable;
                    for (paths, &ran[number]) |path, *seen| if (shapes.ran[@backingInt(path)].load(.monotonic)) {
                        seen[form][@backingInt(way.keep(way.tiles - 1))] = true;
                    };
                }
                if (way.segment / 2 == segment) continue;
                for (sorts, steps[0..sorts.len], best) |one, step, first| if (one.best_first) {
                    const worker = step.worker(step.ctx, segment % one.workers);
                    var rest: c.Rest = .{};
                    if (way.rows < plain.len) {
                        const key: rows.Source = .{ .columns = &.{plain.columns[one.plan.keys[0].expr.index()]} };
                        const next = try rows.gather(room.allocator(), key, .{ .rows = &.{first[way.rows]} }, .{});
                        rest.best = next.columns[0];
                    }
                    const reply = try worker.endSegment(worker.ctx, segment, rest);
                    if (reply.enough != null and way.rows < plain.len) stopped = true;
                };
            }
            // Which of two equal rows comes first depends on where this way has put them.
            for (all, &want, 0..) |one, *order, number| if (one.backwards or number == sorts.len) {
                order.* = try sorted(room.allocator(), one.plan, .{
                    .keys = one.plan.keys,
                    .plain = plain,
                    .segments = if (one.backwards) segments else &.{},
                });
            };
            // The last segment is not always full. What it has is still with its worker, as `endSegment` leaves it when
            // nothing is known about the rest.
            for (steps, want, 0..) |step, order, number| {
                errdefer std.debug.print("sort {d}\n", .{number});
                var again: Again = try .open(t.allocator, (try step.seal(step.ctx)).sealed, &schema);
                defer again.close();
                var at: usize = 0;
                while (try again.next()) |tile| for (0..tile.len) |lane| if (c.isSet(tile.keep, lane)) {
                    try t.expect(at < order.len);
                    for (plain.columns, tile.columns) |x, y| try expectSame(rows.value(x, order[at]), rows.value(y, lane));
                    at += 1;
                };
                try t.expectEqual(order.len, at);
            }
        }
        // Seven rows of so many are certain before the end. Without that, nothing would have gone best first.
        if (which == .all_there) try t.expect(stopped);
    }
    for (sorts, ran, 0..) |one, by_path, number| if (one.every_loop) for (paths, by_path) |path, seen|
        try expectRan(path, seen, path == .sort_topk_dict, number);
}

/// Whether a loop ran for every form of a column, or for each in codes, with every `keep`.
fn expectRan(path: shapes.Path, seen: Loops, only_codes: bool, number: usize) !void {
    for (shapes.Said.all, seen) |said, by_keep| for (std.enums.values(shapes.Keep), by_keep) |keep, yes_it_ran| {
        if (yes_it_ran or (only_codes and said.data != .codes)) continue;
        std.debug.print("{d}: {t} never ran for {any} with keep {t}\n", .{ number, path, said, keep });
        return error.TestUnexpectedResult;
    };
}

const Window = struct { plan: c.WindowPlan, adds: c.Schema };
const rank: c.Field = .{ .name = "rank", .meaning = .int64 };
const sum_kind: c.Field = .{ .name = "sum(kind)", .meaning = .int128, .nullable = true };
const sum_size: c.Field = .{ .name = "sum(size)", .meaning = .float64, .nullable = true };
const sum_wide: c.Field = .{ .name = "sum(wide)", .meaning = .int128, .nullable = true };
const windows = [_]Window{
    .{ .adds = &.{ sum_kind, rank, sum_wide }, .plan = .{
        .partition = &.{.of(name)},
        .order = &.{
            .{ .expr = .of(yes), .direction = .desc, .nulls = .last },
            .{ .expr = .of(size), .direction = .asc, .nulls = .first },
        },
        .calls = &.{ .{ .partition_sum = .of(kind) }, .rank, .{ .partition_sum = .of(wide) } },
    } },
    .{ .adds = &.{sum_size}, .plan = .{
        .partition = &.{ .of(yes), .of(wide) },
        .order = &.{},
        .calls = &.{.{ .partition_sum = .of(size) }},
    } },
    .{ .adds = &.{rank}, .plan = .{
        .partition = &.{},
        .order = &.{.{ .expr = .of(kind), .direction = .asc, .nulls = .last }},
        .calls = &.{.rank},
    } },
    // Nothing to evaluate, so all are first.
    .{ .adds = &.{rank}, .plan = .{ .partition = &.{}, .order = &.{}, .calls = &.{.rank} } },
};

/// By call and row, what a window adds: each row is held against every other.
fn added(a: A, plain: c.Tile, plan: c.WindowPlan) ![]const []const ?rows.Value {
    const out = try a.alloc([]?rows.Value, plan.calls.len);
    for (out) |*values| values.* = try a.alloc(?rows.Value, plain.len);
    const by: ByKeys = .{ .keys = plan.order, .plain = plain };
    for (0..plain.len) |row| {
        var before: i64 = 0;
        const sums = try a.alloc(?rows.Value, plan.calls.len);
        @memset(sums, null);
        for (0..plain.len) |other| {
            const together = for (plan.partition) |key| {
                const from = plain.columns[key.index()];
                if (rows.order(rows.value(from, row), rows.value(from, other), false, true) != .eq) break false;
            } else true;
            if (!together) continue;
            before += @intFromBool(by.before(other, row));
            for (plan.calls, sums) |call, *sum| if (call == .partition_sum) {
                const x = rows.value(plain.columns[call.partition_sum.index()], other) orelse continue;
                const next: rows.Value = switch (x) {
                    .int => |one| .{ .wide = one + if (sum.*) |all| all.wide else 0 },
                    .wide => |one| .{ .wide = one + if (sum.*) |all| all.wide else 0 },
                    .double => |one| .{ .double = one + if (sum.*) |all| all.double else 0 },
                    .boolean, .bytes => unreachable,
                };
                sum.* = next;
            };
        }
        for (plan.calls, sums, out) |call, sum, values| values[row] = if (call == .rank) .{ .int = before + 1 } else sum;
    }
    return out;
}

test "spine window: what is added is the same in whatever way tiles say the rows" {
    for (Example.usual) |which| {
        errdefer std.debug.print("rows: {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const plain = try example(arena.allocator(), which);
        var want: [windows.len][]const []const ?rows.Value = undefined;
        for (windows, &want) |one, *values| values.* = try added(arena.allocator(), plain, one.plan);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var steps: [windows.len]c.RunningStep = undefined;
            var begun: usize = 0;
            defer for (steps[0..begun]) |step| step.deinit(step.ctx);
            inline for (windows, &steps) |one, *step| {
                step.* = try window.start(.{
                    .relation = .of(0),
                    .inputs = &.{},
                    .schema = &(schema ++ one.adds[0..one.adds.len].*),
                    .op = .{ .window = one.plan },
                }, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 3, evaluator);
                begun += 1;
            }
            while (try way.next()) |tile| for (steps, 0..) |step, number| {
                errdefer std.debug.print("window {d}\n", .{number});
                const worker = step.worker(step.ctx, tile.segment / 2 % 3);
                _ = try worker.tile(worker.ctx, tile);
            };
            inline for (windows, steps, want, 0..) |one, step, values, number| {
                errdefer std.debug.print("window {d}\n", .{number});
                var again: Again = try .open(
                    t.allocator,
                    (try step.seal(step.ctx)).sealed,
                    &(schema ++ one.adds[0..one.adds.len].*),
                );
                defer again.close();
                var row: usize = 0;
                while (try again.next()) |tile| for (0..tile.len) |lane| if (c.isSet(tile.keep, lane)) {
                    try t.expect(row < plain.len);
                    for (plain.columns, tile.columns[0..schema.len]) |x, y|
                        try expectSame(rows.value(x, row), rows.value(y, lane));
                    for (values, tile.columns[schema.len..]) |x, y| {
                        const got = rows.value(y, lane);
                        // Nobody promises which NaN a sum is, or the sign of its zero.
                        const both = if (x[row]) |sum| if (got) |other| sum.equal(other) else false else got == null;
                        if (!both) try expectSame(x[row], got);
                    }
                    row += 1;
                };
                try t.expectEqual(plain.len, row);
            }
        }
    }
}

/// What the rows of a tile are given to, and what is known of it from the plain rows.
const Rows = struct {
    plain: c.Tile,
    set: *const rows.RowSet,
    keys: []const usize,
    /// By row, with NULL as a value like any other. Then without: absent where a key has one.
    equal: []const u64,
    distinct: []const ?u64,

    fn init(a: A, plain: c.Tile, set: *const rows.RowSet, keys: []const usize) !Rows {
        const equal = try a.alloc(u64, plain.len);
        const distinct = try a.alloc(?u64, plain.len);
        const from: rows.Source = .{ .columns = try pick(a, plain, keys) };
        // One by one, so that nothing is worked out for several at once.
        for (equal, distinct, 0..) |*all, *some, row| {
            const this: rows.Indices = .{ .range = .{ .start = row, .len = 1 } };
            rows.hash(from, this, .equal, all[0..1], null);
            var whole: [1]bool = undefined;
            var out: [1]u64 = undefined;
            rows.hash(from, this, .distinct, &out, &whole);
            some.* = if (whole[0]) out[0] else null;
        }
        return .{ .plain = plain, .set = set, .keys = keys, .equal = equal, .distinct = distinct };
    }

    fn pick(a: A, tile: c.Tile, keys: []const usize) ![]const c.Column {
        const out = try a.alloc(c.Column, keys.len);
        for (keys, out) |key, *to| to.* = tile.columns[key];
        return out;
    }

    fn check(r: Rows, a: A, way: *const shapes.Way, tile: c.Tile) !void {
        const columns = try pick(a, tile, r.keys);
        const from: rows.Source = .{ .columns = columns };
        const plain: rows.Source = .{ .columns = try pick(a, r.plain, r.keys) };
        for ([_]usize{ 3, rows.block }) |most_lanes| {
            const buffer = try a.alloc(u32, most_lanes);
            const hashes = try a.alloc(u64, most_lanes);
            const whole = try a.alloc(bool, most_lanes);
            var at: usize = 0;
            while (rows.nextBlock(tile, &at, buffer)) |lanes| {
                rows.hash(from, lanes.indices(), .equal, hashes, null);
                for (lanes.each, hashes[0..lanes.each.len]) |lane, got|
                    try t.expectEqual(r.equal[way.row(lane).?], got);
                rows.hash(from, .{ .lanes = lanes.each }, .distinct, hashes, whole);
                for (lanes.each, hashes[0..lanes.each.len], whole[0..lanes.each.len]) |lane, got, is_whole|
                    try t.expectEqual(r.distinct[way.row(lane).?], if (is_whole) got else null);
            }
        }
        var in_order: rows.Hashes = .{ .source = from, .len = tile.len, .keep = tile.keep };
        for ([_]rows.Nulls{ .equal, .distinct }) |nulls| {
            const with_plain: rows.Source.Matcher = .init(from, plain, nulls);
            const with_held: rows.Source.Matcher = .init(.{ .set = r.set }, from, nulls);
            const with_own: rows.Source.Matcher = .init(from, from, nulls);
            var last: usize = 0;
            for (0..tile.len) |lane| {
                const row = way.row(lane) orelse continue;
                if (nulls == .equal) try t.expectEqual(r.distinct[row], in_order.at(lane));
                // Itself, and another that is often equal in one column and not in both.
                for ([_]usize{ row, (row * 7 + 1) % r.plain.len }) |other| {
                    const want = rows.equal(plain, row, plain, other, nulls);
                    try t.expectEqual(want, with_plain.equal(lane, other));
                    try t.expectEqual(want, with_held.equal(other, lane));
                    try t.expectEqual(want, rows.equal(from, lane, .{ .set = r.set }, other, nulls));
                }
                if (way.row(last)) |before|
                    try t.expectEqual(rows.equal(plain, row, plain, before, nulls), with_own.equal(lane, last));
                last = lane;
            }
        }
    }
};

/// The typed loops get a column a block of rows at a time. By column: which forms there were.
const Forms = [schema.len][std.enums.values(std.meta.Tag(Block(i64))).len]bool;

fn checkBlocks(way: *const shapes.Way, tile: c.Tile, plain: c.Tile, forms: *Forms) !void {
    for (plain.columns, tile.columns, forms) |want, got, *seen| switch (rows.columnType(want)) {
        inline else => |lane| {
            var from: usize = 0;
            var buffer: [rows.block]u32 = undefined;
            while (rows.nextBlock(tile, &from, &buffer)) |lanes| switch (Block(rows.Of(lane)).of(got, lanes)) {
                inline else => |some, form| {
                    seen[@backingInt(form)] = true;
                    for (lanes.each, 0..) |at, i| {
                        const x: ?rows.Value = if (some.at(i)) |x| @unionInit(rows.Value, @tagName(lane), x) else null;
                        try expectSame(rows.value(want, way.row(at).?), x);
                    }
                    if (@hasDecl(@TypeOf(some), "loaded") and form == .some_plain) if (some.loaded()) |all| {
                        for (all, 0..) |x, i| if (some.at(i) != null)
                            try expectSame(rows.value(want, way.row(lanes.each[i]).?), @unionInit(rows.Value, @tagName(lane), x));
                    };
                },
            };
        },
    };
}

test "spine rows: they are held, hashed, compared and gathered alike in whatever way tiles say them" {
    const keys = [_][]const usize{ &.{name}, &.{size}, &.{kind}, &.{wide}, &.{yes}, &.{ yes, name }, &.{ wide, size } };
    var hashed: [2]Loops = @splat(@splat(@splat(false)));
    var forms: Forms = @splat(@splat(false));
    const paths = [_]shapes.Path{ .hash_each_value, .hash_through_codes };
    for (Example.usual) |which| {
        errdefer std.debug.print("rows: {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const plain = try example(arena.allocator(), which);
        var held: [keys.len]rows.RowSet = undefined;
        var known: [keys.len]Rows = undefined;
        for (keys, &held, &known) |some, *set, *one| {
            const columns = try Rows.pick(arena.allocator(), plain, some);
            set.* = try .initColumns(arena.allocator(), columns);
            _ = try set.appendCols(columns, plain);
            one.* = try .init(arena.allocator(), plain, set, some);
        }
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var all: rows.RowSet = try .initSchema(t.allocator, &schema);
            defer all.deinit();
            var parts: rows.RowSet = try .initSchema(t.allocator, &schema);
            defer parts.deinit();
            var kept: std.heap.ArenaAllocator = .init(t.allocator);
            defer kept.deinit();
            var gathered: std.ArrayList(c.Tile) = .empty;
            while (try way.next()) |tile| {
                var brief: std.heap.ArenaAllocator = .init(t.allocator);
                defer brief.deinit();
                for (known) |one| {
                    for (paths) |path| shapes.ran[@backingInt(path)].store(false, .monotonic);
                    try one.check(brief.allocator(), way, tile);
                    if (one.keys.len > 1) continue;
                    const said = way.said(way.tiles - 1, one.keys[0]);
                    const form = for (shapes.Said.all, 0..) |form, i| {
                        if (std.meta.eql(form, said)) break i;
                    } else unreachable;
                    for (paths, &hashed) |path, *seen| if (shapes.ran[@backingInt(path)].load(.monotonic)) {
                        seen[form][@backingInt(way.keep(way.tiles - 1))] = true;
                    };
                }
                try checkBlocks(way, tile, plain, &forms);

                const before = all.len;
                const n = try all.append(tile);
                try t.expectEqual(way.rows - before, n);
                var lane: usize = 0;
                while (lane < tile.len) _ = try parts.appendSome(tile.columns, tile, &lane, 50);
                for (0..tile.len) |i| if (way.row(i)) |row|
                    try t.expectEqual(c.Position{ .segment = tile.segment, .row = tile.first + i }, all.positions.items[row]);
                // With a row that isn't there after each, as an outer join has it.
                const some = try brief.allocator().alloc(?usize, 2 * n);
                var at: usize = 0;
                for (0..tile.len) |i| if (way.row(i) != null) {
                    some[at..][0..2].* = .{ i, null };
                    at += 2;
                };
                const from: rows.Source = .{ .columns = tile.columns };
                try gathered.append(kept.allocator(), try rows.gather(kept.allocator(), from, .{ .opt = some }, .{}));
            }
            // All tiles are gone by now, and nothing may point into one.
            for ([_]rows.RowSet{ all, parts }) |set| {
                try t.expectEqual(plain.len, set.len);
                try t.expectEqual(plain.len, set.positions.items.len);
                for (plain.columns, 0..) |want, id| for (0..plain.len) |row|
                    try expectSame(rows.value(want, row), set.value(id, row));
            }
            var row: usize = 0;
            for (gathered.items) |tile| for (0..tile.len) |lane| {
                for (plain.columns, tile.columns) |want, got|
                    try expectSame(if (lane % 2 == 0) rows.value(want, row) else null, rows.value(got, lane));
                row += lane % 2;
            };
            try t.expectEqual(plain.len, row);
        }
    }
    for (paths, hashed) |path, seen| try expectRan(path, seen, true, 0);
    for (forms) |seen| for (seen) |once| try t.expect(once);
}

test "spine stored: a tile that a step sealed can be longer than any that a reader offers" {
    const n = c.Lease.most_rows + 4000;
    const values = try t.allocator.alloc(i64, n);
    defer t.allocator.free(values);
    for (values, 0..) |*x, i| x.* = @intCast(n - i);
    const x_only: c.Schema = &.{schema[kind]};
    const tile: c.Tile = .{ .columns = &.{.{ .data = .{ .int = values } }}, .len = n, .first = 12 };
    var again: Again = try .open(t.allocator, .{ .rows = .{ .tiles = &.{ tile, tile } } }, x_only);
    defer again.close();
    const step = try sort.start(.{ .relation = .of(0), .inputs = &.{}, .schema = x_only, .op = .{ .sort = .{
        .keys = &.{.{ .expr = .of(0), .direction = .asc, .nulls = .last }},
        .limit = 4,
        .offset = 2 * n - 4,
    } } }, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1, evaluator);
    defer step.deinit(step.ctx);
    const worker = step.worker(step.ctx, 0);
    while (try again.next()) |one| {
        var from = one;
        from.segment = again.segment - 1;
        try t.expectEqual(0, from.first); // each is a segment of its own
        _ = try worker.tile(worker.ctx, from);
    }
    const got = (try step.seal(step.ctx)).sealed.rows.tiles;
    try t.expectEqualSlices(i64, &.{ n - 1, n - 1, n, n }, got[0].columns[0].data.int);
}
