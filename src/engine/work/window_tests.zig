//! Window functions against the plainest way to work them out: for each row, a look at every other. The step's sizes
//! are small here, so that a few rows are many: shares are cut, and pieces cut again.
const std = @import("std");
const c = @import("../contract.zig");
const frames_mod = @import("frames.zig");
const groups_mod = @import("group_table.zig");
const rows = @import("rows.zig");
const run = @import("run_tests.zig");
const shapes = @import("../shapes.zig");
const stored = @import("../stored.zig");
const totals = @import("totals.zig");
const window = @import("window.zig");
const A = std.mem.Allocator;
const t = std.testing;

/// The columns, behind them some values that need none, and then a column with something added.
fn column(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, lease: c.Lease) anyerror!c.Column {
    if (id.index() < fixed) return tile.columns[id.index()];
    if (id.index() >= moved) {
        const by_month = id.index() >= clamped;
        const change = if (by_month) &monthBefore else &plus;
        const first: usize = if (by_month) clamped else moved;
        const from = tile.columns[(id.index() - first) / 1000];
        const more = @as(i32, @intCast((id.index() - first) % 1000)) - 500;
        if (from.data == .dictionary) return .{ .valid = from.valid, .data = .{ .dictionary = .{
            .values = try change(lease.allocator, from.data.dictionary.values, more),
            .codes = from.data.dictionary.codes,
            .id = from.data.dictionary.id,
        } } };
        return .{ .valid = from.valid, .data = switch (from.data) {
            inline .int, .wide, .double => |values, lane| @unionInit(
                @FieldType(c.Column, "data"),
                @tagName(lane),
                @field(try change(lease.allocator, @unionInit(c.Plain, @tagName(lane), values), more), @tagName(lane)),
            ),
            else => unreachable,
        } };
    }
    return switch (id.index() - fixed) {
        0 => .{ .data = .{ .int = &.{-7} } },
        1 => .{ .data = .{ .bytes = &.{"none of the others"} } },
        else => unreachable,
    };
}
/// Months of 40, days of 10: whatever is in the last three days of one comes to the second day, and keeps its time.
fn monthBefore(a: A, from: c.Plain, more: i32) error{OutOfMemory}!c.Plain {
    const out = try a.alloc(i64, from.int.len);
    for (out, from.int) |*x, value| {
        const day = @min(@divFloor(@mod(value, 40), 10), 1);
        // A row that isn't there can have any value.
        x.* = @divFloor(value, 40) *% 40 +% day * 10 +% @mod(value, 10) +% more;
    }
    return .{ .int = out };
}
fn plus(a: A, from: c.Plain, more: i32) error{OutOfMemory}!c.Plain {
    switch (from) {
        inline .int, .wide, .double => |values, lane| {
            const out = try a.alloc(std.meta.Child(@TypeOf(values)), values.len);
            for (out, values) |*x, value| x.* = if (lane == .double)
                value + @as(f64, @floatFromInt(more))
            else
                value +% @as(@TypeOf(value), more) << if (lane == .wide) 70 else 0;
            return @unionInit(c.Plain, @tagName(lane), out);
        },
        else => unreachable,
    }
}
const fixed = 100;
const moved = 1000;
const clamped = 100_000;
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = column };

fn asc(program: usize) c.SortKey {
    return .{ .expr = .of(program), .direction = .asc, .nulls = .last };
}
fn desc(program: usize) c.SortKey {
    return .{ .expr = .of(program), .direction = .desc, .nulls = .first };
}

/// Everything but which columns stay.
const Asked = struct { partition: []const c.ProgramId, order: []const c.SortKey, calls: []const c.WindowCall };

/// The plan and what it adds, as the planner would have it for these columns.
const Window = struct {
    plan: c.WindowPlan,
    schema: c.Schema,

    /// All columns stay.
    fn of(a: A, fields: c.Schema, asked: Asked) !Window {
        const all = try a.alloc(usize, fields.len);
        for (all, 0..) |*slot, i| slot.* = i;
        return .keeping(a, fields, asked, all);
    }

    fn keeping(a: A, fields: c.Schema, asked: Asked, stay: []const usize) !Window {
        const kept = try a.alloc(?c.WindowTotal, asked.calls.len);
        const schema = try a.alloc(c.Field, stay.len + asked.calls.len);
        for (schema[0..stay.len], stay) |*field, slot| field.* = fields[slot];
        for (asked.calls, kept, schema[stay.len..]) |call, *total, *field| {
            total.* = null;
            const arg = argOf(call);
            const from: c.Meaning = if (arg) |id| fields[id.index()].meaning else .int64;
            field.* = .{ .name = @tagName(call.what), .meaning = .int64 };
            switch (call.what) {
                .row_number, .rank, .dense_rank, .ntile => {},
                .percent_rank, .cume_dist => field.meaning = .float64,
                .away, .nth => field.* = .{ .name = "picked", .meaning = from, .nullable = true },
                .total => |one| {
                    const lane = from.lane();
                    const Keep = totals.Keep;
                    total.* = .{ .keep = switch (one.kind) {
                        .count => .count,
                        .sum, .avg => switch (lane) {
                            inline .int, .wide, .double => |own| @field(Keep, @tagName(own)),
                            else => unreachable,
                        },
                        inline .min, .max => |kind| switch (lane) {
                            .boolean => @field(Keep, @tagName(kind) ++ "_bool"),
                            inline else => |own| @field(Keep, @tagName(kind) ++ "_" ++ @tagName(own)),
                        },
                        .arg_min, .arg_max, .approx_count_distinct, .quantile_cont, .string_agg, .avg_state_sum, .avg_state_count, .var_samp, .var_pop, .stddev_samp, .stddev_pop => unreachable,
                    }, .as = if (one.kind == .avg) .mean else .itself };
                    field.nullable = one.kind != .count;
                    field.meaning = switch (one.kind) {
                        .count => .int64,
                        .avg => .float64,
                        .sum => if (lane == .double) .float64 else .int128,
                        .min, .max => from,
                        .arg_min, .arg_max, .approx_count_distinct, .quantile_cont, .string_agg, .avg_state_sum, .avg_state_count, .var_samp, .var_pop, .stddev_samp, .stddev_pop => unreachable,
                    };
                },
            }
        }
        const whole: c.Windowing = .{ .partition = asked.partition, .order = asked.order, .calls = asked.calls, .kept = stay };
        return .{ .plan = .{ .asked = whole, .totals = kept }, .schema = schema };
    }
};

fn argOf(call: c.WindowCall) ?c.ProgramId {
    return switch (call.what) {
        .away => |one| one.arg,
        .nth => |one| one.arg,
        .total => |one| one.arg,
        else => null,
    };
}

/// How row `x` stands to row `y` in the window's order.
fn orderOf(plain: c.Tile, by: []const c.SortKey, x: usize, y: usize) std.math.Order {
    return for (by) |key| {
        const from = plain.columns[key.expr.index()];
        const found = rows.order(rows.value(from, x), rows.value(from, y), key.direction == .desc, key.nulls == .first);
        if (found != .eq) break found;
    } else .eq;
}

/// By call and row, what a window adds.
fn added(a: A, plain: c.Tile, plan: c.WindowPlan) ![]const []const ?rows.Value {
    const asked = plan.asked;
    const out = try a.alloc([]?rows.Value, asked.calls.len);
    for (out) |*values| values.* = try a.alloc(?rows.Value, plain.len);
    const done = try a.alloc(bool, plain.len);
    @memset(done, false);
    for (0..plain.len) |one| {
        if (done[one]) continue;
        var line: std.ArrayList(usize) = .empty;
        for (one..plain.len) |other| {
            const together = for (asked.partition) |key| {
                const from = plain.columns[key.index()];
                if (rows.order(rows.value(from, one), rows.value(from, other), false, true) != .eq) break false;
            } else true;
            if (!together) continue;
            done[other] = true;
            try line.append(a, other);
        }
        const By = struct {
            plain: c.Tile,
            keys: []const c.SortKey,
            fn before(by: @This(), x: usize, y: usize) bool {
                return orderOf(by.plain, by.keys, x, y) == .lt;
            }
        };
        std.mem.sort(usize, line.items, By{ .plain = plain, .keys = asked.order }, By.before);
        const groups = try a.alloc(usize, line.items.len);
        for (groups, 0..) |*group, i| group.* = if (i == 0) 0 else groups[i - 1] +
            @intFromBool(orderOf(plain, asked.order, line.items[i - 1], line.items[i]) != .eq);
        for (asked.calls, plan.totals, out) |call, total, values| {
            const ends: [2]?Bounds = .{ try .of(a, plain, asked.order, call.frame.start), try .of(a, plain, asked.order, call.frame.end) };
            for (line.items, 0..) |row, place|
                values[row] = try answerOf(a, plain, ends, call, total, line.items, groups, place);
        }
    }
    return out;
}

/// What the end of a frame goes by, if it goes by a bound.
const Bounds = struct {
    key: c.Column,
    bound: c.Column,
    order: c.SortKey,

    fn of(a: A, plain: c.Tile, order: []const c.SortKey, end: c.WindowFrame.End) !?Bounds {
        if (end != .to) return null;
        const lease: c.Lease = .{ .allocator = a, .bytes = 0 };
        return .{ .key = try column("", end.to.key, plain, lease), .bound = try column("", end.to.bound, plain, lease), .order = order[0] };
    }

    /// How a row stands to the bound of another. Null if that has none.
    fn against(by: Bounds, row: usize, of_row: usize) ?std.math.Order {
        const bound = rows.value(by.bound, of_row) orelse return null;
        return rows.order(rows.value(by.key, row), bound, by.order.direction == .desc, by.order.nulls == .first);
    }
};

/// The same for one row. `line` are all rows of its partition in order, and `groups` says which of them are equal in
/// it.
fn answerOf(
    a: A,
    plain: c.Tile,
    ends: [2]?Bounds,
    call: c.WindowCall,
    total: ?c.WindowTotal,
    line: []const usize,
    groups: []const usize,
    place: usize,
) !?rows.Value {
    const n = line.len;
    var less: usize = 0;
    var equal: usize = 0;
    for (groups) |group| {
        less += @intFromBool(group < groups[place]);
        equal += @intFromBool(group == groups[place]);
    }
    switch (call.what) {
        .row_number => return .{ .int = @intCast(place + 1) },
        .rank => return .{ .int = @intCast(less + 1) },
        .dense_rank => return .{ .int = @intCast(groups[place] + 1) },
        .percent_rank => return .{ .double = if (n == 1) 0 else @as(f64, @floatFromInt(less)) / @as(f64, @floatFromInt(n - 1)) },
        .cume_dist => return .{ .double = @as(f64, @floatFromInt(less + equal)) / @as(f64, @floatFromInt(n)) },
        .ntile => |buckets| {
            // Deal them out one bucket after the other, the first ones getting one more.
            var left = place;
            for (0..buckets) |bucket| {
                const has = n / buckets + @intFromBool(bucket < n % buckets);
                if (left < has) return .{ .int = @intCast(bucket + 1) };
                left -= has;
            }
            unreachable;
        },
        .away => |one| {
            const there = @as(i64, @intCast(place)) + one.by;
            if (there >= 0 and there < n) return rows.value(plain.columns[one.arg.index()], line[@intCast(there)]);
            return if (one.other) |id| rows.value(try column("", id, plain, undefined), 0) else null;
        },
        .nth, .total => {},
    }
    var frame: std.ArrayList(usize) = .empty;
    const mine: i64 = @intCast(place);
    for (line, 0..) |row, i| {
        const other: i64 = @intCast(i);
        const peers = std.math.order(groups[i], groups[place]);
        const from_start = switch (call.frame.start) {
            .edge => true,
            .here => if (call.frame.rows) other >= mine else peers != .lt,
            .by => |by| other >= mine + by,
            .to => (ends[0].?.against(row, line[place]) orelse peers) != .lt,
        };
        const to_end = switch (call.frame.end) {
            .edge => true,
            .here => if (call.frame.rows) other <= mine else peers != .gt,
            .by => |by| other <= mine + by,
            .to => (ends[1].?.against(row, line[place]) orelse peers) != .gt,
        };
        if (from_start and to_end) try frame.append(a, row);
    }
    const all = frame.items;
    if (call.what == .nth) {
        const one = call.what.nth;
        if (all.len < one.n) return null;
        return rows.value(plain.columns[one.arg.index()], all[if (one.from_end) all.len - one.n else one.n - 1]);
    }
    const arg = call.what.total.arg orelse return .{ .int = @intCast(all.len) };
    const from = plain.columns[arg.index()];
    var count: u64 = 0;
    switch (total.?.keep) {
        .arg_min, .arg_max, .hll_bool, .hll_w32, .hll_w64, .hll_u64, .hll_ts_ms, .hll_w128, .hll_f32, .hll_f64, .hll_bytes, .quantile_int, .quantile_wide, .quantile_double, .text_list, .variance => unreachable,
        inline else => |keep| {
            const Kept = totals.Of(keep);
            var sum: Kept = .{};
            for (all) |row| {
                const x = rows.value(from, row) orelse continue;
                count += 1;
                switch (x) {
                    inline else => |value| if (Kept.Arg == void) try sum.add(a, {}) else if (Kept.Arg == @TypeOf(value)) try sum.add(a, value),
                }
            }
            return switch (total.?.as) {
                .itself => if (try sum.value()) |x| switch (x) {
                    .bytes => |text_| .{ .bytes = try a.dupe(u8, text_) },
                    else => x,
                } else null,
                .mean => switch (keep) {
                    .int => totals.meanInt(sum, count),
                    .wide => totals.meanWide(sum),
                    .double => totals.meanDouble(sum, count),
                    else => unreachable,
                },
                .dec_mean => |mean| switch (keep) {
                    .int => totals.decMeanInt(sum, count, mean.shift, mean.narrow),
                    .wide => totals.decMeanWide(sum, mean.shift, mean.narrow),
                    else => unreachable,
                },
                .quantile, .joined, .double_sum, .wide_count, .counted, .dec_sum_bytes, .var_samp, .var_pop, .stddev_samp, .stddev_pop => unreachable,
            };
        },
    }
}

/// Run the step to its end, the way the driver does, and read what it sealed as the next step would.
const Running = struct {
    step: c.RunningStep,
    workers: usize,

    fn start(gpa: A, sizes: window.Sizes, one: Window, workers: usize) !Running {
        return .{ .workers = workers, .step = try window.startWith(sizes, .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = one.schema,
            .op = .{ .window = one.plan },
        }, .{ .allocator = gpa, .bytes = c.Lease.least_bytes }, workers, evaluator) };
    }

    fn deinit(r: Running) void {
        r.step.deinit(r.step.ctx);
    }

    fn give(r: Running, worker: usize, tile: c.Tile) !void {
        const w = r.step.worker(r.step.ctx, worker);
        _ = try w.tile(w.ctx, tile);
    }

    fn seal(r: Running, threads: bool) !c.Product {
        return run.seal(r.step, r.workers, threads);
    }
};

/// Bit for bit for what was kept. Of an answer nobody promises which NaN it is.
fn expectSame(want: ?rows.Value, got: ?rows.Value, exactly: bool) !void {
    const same = if (want) |x| if (got) |y| switch (x) {
        .double => |one| @as(u64, @bitCast(one)) == @as(u64, @bitCast(y.double)) or
            !exactly and std.math.isNan(one) and std.math.isNan(y.double),
        else => x.equal(y),
    } else false else got == null;
    if (same) return;
    std.debug.print("want {any}, got {any}\n", .{ want, got });
    return error.TestExpectedEqual;
}

fn expectAll(gpa: A, product: c.Product, one: Window, plain: c.Tile, want: []const []const ?rows.Value) !void {
    const kept = one.plan.asked.kept;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const reader = try stored.open(product, .{ .allocator = arena.allocator(), .bytes = c.Lease.least_bytes }, 1);
    defer reader.deinit();
    defer reader.close();
    var row: usize = 0;
    var segment: usize = 0;
    while (try reader.segment(0, segment)) : (segment += 1) {
        const tile = (try reader.nextTile(0, .{})).?.offer.tile;
        try shapes.check(tile, null);
        try t.expectEqual(kept.len + want.len, tile.columns.len);
        for (0..tile.len) |lane| {
            errdefer std.debug.print("row {d}\n", .{row});
            try t.expect(row < plain.len);
            for (kept, tile.columns[0..kept.len]) |slot, y|
                try expectSame(rows.value(plain.columns[slot], row), rows.value(y, lane), true);
            for (want, tile.columns[kept.len..]) |values, y| try expectSame(values[row], rows.value(y, lane), false);
            row += 1;
        }
    }
    try t.expectEqual(plain.len, row);
}

/// Cut the rows into segments, give those to the workers in no order, and compare.
fn check(gpa: A, sizes: window.Sizes, one: Window, plain: c.Tile, want: []const []const ?rows.Value, workers: usize, seed: u64) !void {
    const running: Running = try .start(gpa, sizes, one, workers);
    defer running.deinit();
    var random: std.Random.DefaultPrng = .init(seed);
    const r = random.random();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tiles: std.ArrayList(c.Tile) = .empty;
    var from: usize = 0;
    while (from < plain.len) {
        const len = @min(plain.len - from, 1 + r.uintLessThan(usize, 90));
        // The whole tile, of which only these lanes are kept.
        const keep = try a.alloc(u64, (plain.len + 63) / 64);
        @memset(keep, 0);
        for (from..from + len) |lane| keep[lane / 64] |= @as(u64, 1) << @truncate(lane);
        var tile = plain;
        tile.keep = keep;
        tile.segment = tiles.items.len;
        try tiles.append(a, tile);
        from += len;
    }
    r.shuffle(c.Tile, tiles.items);
    for (tiles.items) |tile| try running.give(r.uintLessThan(usize, workers), tile);
    try expectAll(gpa, try running.seal(workers > 1 and seed % 2 == 0), one, plain, want);
}

const tiny: window.Sizes = .{ .shares = 4, .most_rows = 40, .piece_rows = 16, .most_pieces = 5, .sent_shift = 3 };

const example_schema = [_]c.Field{
    .{ .name = "few", .meaning = .int64, .nullable = true },
    .{ .name = "many", .meaning = .int64, .nullable = true },
    .{ .name = "text", .meaning = .text, .nullable = true },
    .{ .name = "size", .meaning = .float64, .nullable = true },
    .{ .name = "wide", .meaning = .int128, .nullable = true },
    .{ .name = "yes", .meaning = .boolean, .nullable = true },
};
const few = 0;
const many = 1;
const text = 2;
const size = 3;
const wide = 4;
const yes = 5;

const Example = enum { all_there, some_null, all_null };

fn example(a: A, which: Example, len: usize) !c.Tile {
    const fews = try a.alloc(i64, len);
    const manys = try a.alloc(i64, len);
    const texts = try a.alloc(c.Text, len);
    const sizes = try a.alloc(f64, len);
    const wides = try a.alloc(i128, len);
    const yesses = try a.alloc(bool, len);
    const bits = try a.alloc([]u64, example_schema.len);
    for (bits) |*some| {
        some.* = try a.alloc(u64, (len + 63) / 64);
        @memset(some.*, 0);
    }
    var random: std.Random.DefaultPrng = .init(5);
    const r = random.random();
    const special = [_]f64{ 0.0, -0.0, 1.5, -2.25, std.math.nan(f64), -std.math.nan(f64), 0x1p900 };
    for (0..len) |i| {
        fews[i] = r.uintLessThan(u8, 3);
        manys[i] = r.intRangeAtMost(i64, -200, 200);
        // Often equal in what a head has room for, and not in the rest.
        texts[i] = if (r.uintLessThan(u8, 9) == 0) "" else try std.fmt.allocPrint(a, "the same {d}", .{r.uintLessThan(u8, 12)});
        sizes[i] = special[r.uintLessThan(usize, special.len)];
        wides[i] = @as(i128, r.intRangeAtMost(i8, -3, 3)) << 70;
        yesses[i] = r.boolean();
        for (bits) |some| if (r.uintLessThan(u8, 9) > 0) {
            some[i / 64] |= @as(u64, 1) << @truncate(i);
        };
    }
    if (which == .all_null) for (bits) |some| @memset(some, 0);
    const columns = try a.dupe(c.Column, &.{
        .{ .data = .{ .int = fews } },
        .{ .data = .{ .int = manys } },
        .{ .data = .{ .bytes = texts } },
        .{ .data = .{ .double = sizes } },
        .{ .data = .{ .wide = wides } },
        .{ .data = .{ .boolean = yesses } },
    });
    if (which != .all_there) for (columns, bits) |*one, some| {
        one.valid = some;
    };
    return .{ .len = len, .columns = columns };
}

const Total = @FieldType(@FieldType(c.WindowCall, "what"), "total");
const by_rows = struct {
    fn of(start: c.WindowFrame.End, end: c.WindowFrame.End) c.WindowFrame {
        return .{ .rows = true, .start = start, .end = end };
    }
}.of;

fn over(kind: @FieldType(Total, "kind"), arg: ?usize, frame: c.WindowFrame) c.WindowCall {
    return .{ .what = .{ .total = .{ .kind = kind, .arg = if (arg) |id| .of(id) else null } }, .frame = frame };
}
fn nth(arg: usize, n: u32, from_end: bool, frame: c.WindowFrame) c.WindowCall {
    return .{ .what = .{ .nth = .{ .arg = .of(arg), .n = n, .from_end = from_end } }, .frame = frame };
}
fn away(arg: usize, by: i64, other: ?usize) c.WindowCall {
    return .{ .what = .{ .away = .{ .arg = .of(arg), .by = by, .other = if (other) |id| .of(fixed + id) else null } } };
}

/// To the value of a column with something added.
fn to(slot: usize, more: i32) c.WindowFrame.End {
    return .{ .to = .{ .key = .of(slot), .bound = .of(@intCast(@as(i64, moved) + @as(i64, @intCast(slot)) * 1000 + more + 500)) } };
}

/// The same with a bound that a later row can have before an earlier one.
fn back(slot: usize, more: i32) c.WindowFrame.End {
    const rising = to(slot, more).to;
    return .{ .to = .{ .key = rising.key, .bound = .of(clamped - moved + rising.bound.index()), .rises = false } };
}

/// Frames that count rows: narrower than a piece, as wide as several, and all to one side.
const counting_rows: Asked = .{
    .partition = &.{},
    .order = &.{asc(many)},
    .calls = &.{
        over(.sum, many, by_rows(.{ .by = -2 }, .here)),
        over(.sum, size, by_rows(.{ .by = -3 }, .{ .by = -1 })),
        over(.avg, wide, by_rows(.here, .{ .by = 5 })),
        over(.count, text, by_rows(.{ .by = -30 }, .{ .by = 40 })),
        over(.min, size, by_rows(.{ .by = -30 }, .{ .by = 40 })),
        over(.sum, size, by_rows(.{ .by = -50 }, .here)),
        over(.max, text, by_rows(.edge, .here)),
        over(.min, many, by_rows(.here, .edge)),
        over(.count, null, by_rows(.{ .by = -1 }, .{ .by = 1 })),
        over(.max, wide, by_rows(.{ .by = 2 }, .{ .by = 70 })),
        over(.sum, wide, by_rows(.{ .by = 30 }, .edge)),
        over(.min, yes, by_rows(.{ .by = -1 }, .{ .by = -1 })),
        // It never has a row.
        over(.sum, many, by_rows(.{ .by = -1 }, .{ .by = -2 })),
        over(.max, many, by_rows(.{ .by = 3 }, .{ .by = 2 })),
    },
};
/// Frames that go by a distance: narrower than a piece, over several, and never with a row.
const by_distance: Asked = .{ .partition = &.{}, .order = &.{asc(many)}, .calls = &.{
    over(.sum, many, .{ .start = to(many, -3), .end = .here }),
    over(.sum, size, .{ .start = to(many, -60), .end = to(many, 60) }),
    over(.min, wide, .{ .start = to(many, -60), .end = to(many, -20) }),
    over(.max, text, .{ .start = to(many, 5), .end = to(many, 90) }),
    over(.count, null, .{ .start = .here, .end = to(many, 1) }),
    over(.count, null, .{ .start = to(many, -400), .end = to(many, 400) }),
    over(.avg, many, .{ .start = to(many, 30), .end = .edge }),
    over(.sum, wide, .{ .end = to(many, -30) }),
    over(.sum, many, .{ .start = to(many, 9), .end = to(many, 2) }),
    nth(text, 1, false, .{ .start = to(many, -10), .end = to(many, 10) }),
    nth(size, 2, true, .{ .start = to(many, -10), .end = to(many, -1) }),
} };

/// Frames whose ends go back at the end of a month, by a little and over several pieces.
const by_months: Asked = .{ .partition = &.{}, .order = &.{asc(many)}, .calls = &.{
    over(.sum, many, .{ .start = back(many, -40), .end = .here }),
    over(.sum, size, .{ .start = back(many, -3), .end = back(many, 200) }),
    over(.min, wide, .{ .start = back(many, -200), .end = back(many, -40) }),
    over(.max, text, .{ .start = back(many, -40), .end = .here }),
    over(.max, size, .{ .end = back(many, 0) }),
    over(.count, null, .{ .start = back(many, 0), .end = back(many, 3) }),
    over(.count, text, .{ .start = to(many, -60), .end = back(many, -40) }),
    over(.avg, wide, .{ .start = back(many, 40), .end = .edge }),
    over(.sum, many, .{ .start = back(many, 9), .end = to(many, 2) }),
    nth(text, 1, false, .{ .start = back(many, -40), .end = back(many, 40) }),
    nth(size, 2, true, .{ .start = back(many, -100), .end = back(many, -1) }),
} };

const windows = [_]Asked{
    .{ .partition = &.{.of(few)}, .order = &.{asc(many)}, .calls = &.{
        .{ .what = .row_number }, over(.sum, many, .whole), .{ .what = .rank },
    } },
    .{ .partition = &.{ .of(text), .of(yes) }, .order = &.{ desc(size), asc(text), desc(wide) }, .calls = &.{
        .{ .what = .rank },       over(.sum, size, .whole), over(.sum, wide, .whole),
        .{ .what = .row_number }, over(.max, text, .whole), over(.min, yes, .{}),
    } },
    // One partition, with many rows that are equal in the order.
    .{ .partition = &.{}, .order = &.{desc(few)}, .calls = &.{
        .{ .what = .rank },      .{ .what = .row_number },     .{ .what = .dense_rank },
        .{ .what = .cume_dist }, .{ .what = .{ .ntile = 7 } }, .{ .what = .percent_rank },
    } },
    .{ .partition = &.{}, .order = &.{asc(text)}, .calls = &.{
        .{ .what = .row_number }, .{ .what = .rank }, .{ .what = .dense_rank }, .{ .what = .{ .ntile = 1000 } },
    } },
    // No order: every row is equal to every other, and they are numbered as they came.
    .{ .partition = &.{}, .order = &.{}, .calls = &.{
        .{ .what = .rank },       .{ .what = .row_number }, over(.sum, size, .whole),   over(.count, null, .whole), over(.min, text, .whole),
        over(.max, wide, .whole), away(text, -1, null),     over(.count, size, .whole), over(.avg, size, .whole),
    } },
    // NULLs on the side where they aren't usually.
    .{ .partition = &.{.of(text)}, .order = &.{
        .{ .expr = .of(yes), .direction = .desc, .nulls = .last },
        .{ .expr = .of(size), .direction = .asc, .nulls = .first },
    }, .calls = &.{ over(.sum, many, .whole), .{ .what = .rank }, over(.sum, wide, .{}), nth(size, 1, false, .{ .start = .here }) } },
    // The order isn't asked for by any answer.
    .{ .partition = &.{.of(size)}, .order = &.{asc(many)}, .calls = &.{over(.sum, wide, .whole)} },
    .{ .partition = &.{.of(wide)}, .order = &.{desc(yes)}, .calls = &.{.{ .what = .row_number }} },
    counting_rows,
    .{ .partition = &.{.of(few)}, .order = &.{ desc(size), asc(many) }, .calls = &.{
        over(.max, size, by_rows(.{ .by = -4 }, .{ .by = 4 })),
        over(.avg, size, by_rows(.edge, .{ .by = -3 })),
        nth(text, 1, false, by_rows(.{ .by = -2 }, .{ .by = 2 })),
        nth(yes, 1, true, by_rows(.{ .by = -20 }, .{ .by = 20 })),
        nth(wide, 2, false, by_rows(.{ .by = -20 }, .{ .by = 20 })),
        nth(size, 3, true, by_rows(.here, .{ .by = 2 })),
        nth(many, 5, false, by_rows(.here, .edge)),
        over(.count, yes, by_rows(.{ .by = 1 }, .edge)),
    } },
    // Frames that go by peers.
    .{ .partition = &.{}, .order = &.{asc(text)}, .calls = &.{
        over(.sum, many, .{}),
        over(.avg, many, .{ .start = .here, .end = .edge }),
        over(.sum, size, .{ .start = .here }),
        over(.count, null, .{}),
        over(.count, many, .{ .start = .here, .end = .edge }),
        over(.min, wide, .{}),
        over(.max, size, .{ .start = .here, .end = .edge }),
        over(.max, many, .{ .start = .here }),
        nth(size, 1, false, .{}),
        nth(text, 1, true, .{}),
        nth(many, 3, false, .{}),
        nth(many, 1, true, .{ .start = .here, .end = .edge }),
        nth(wide, 2, true, .{ .start = .here }),
    } },
    .{ .partition = &.{.of(many)}, .order = &.{asc(few)}, .calls = &.{
        over(.sum, wide, .{}),   nth(text, 1, false, .whole), nth(text, 1, true, .whole), .{ .what = .dense_rank },
        .{ .what = .cume_dist }, over(.avg, size, .{}),       over(.min, size, .{}),
    } },
    by_distance,
    by_months,
    .{ .partition = &.{.of(few)}, .order = &.{desc(many)}, .calls = &.{
        over(.sum, size, .{ .start = back(many, 20), .end = back(many, -20) }),
        over(.min, text, .{ .start = back(many, 0), .end = .edge }),
        over(.count, many, .{ .start = back(many, -5), .end = back(many, 5) }),
    } },
    .{ .partition = &.{}, .order = &.{.{ .expr = .of(many), .direction = .desc, .nulls = .last }}, .calls = &.{
        over(.sum, many, .{ .end = back(many, 0) }),
        over(.max, many, .{ .start = back(many, 60), .end = to(many, -5) }),
    } },
    .{ .partition = &.{.of(few)}, .order = &.{desc(size)}, .calls = &.{
        over(.count, null, .{ .start = to(size, 1), .end = to(size, -1) }),
        over(.sum, many, .{ .start = to(size, 0), .end = to(size, 0) }),
        over(.max, many, .{ .start = to(size, 4), .end = .here }),
    } },
    .{ .partition = &.{}, .order = &.{.{ .expr = .of(wide), .direction = .asc, .nulls = .first }}, .calls = &.{
        over(.sum, many, .{ .start = to(wide, -1), .end = to(wide, 1) }),
        over(.min, many, .{ .start = to(wide, 1), .end = to(wide, 2) }),
        nth(many, 1, true, .{ .end = to(wide, 0) }),
    } },
    .{ .partition = &.{.of(yes)}, .order = &.{.{ .expr = .of(many), .direction = .desc, .nulls = .last }}, .calls = &.{
        over(.avg, wide, .{ .start = to(many, 20), .end = to(many, -20) }),
        over(.count, size, .{ .start = to(many, -2), .end = .edge }),
    } },
    .{ .partition = &.{}, .order = &.{desc(many)}, .calls = &.{
        away(many, -1, null), away(text, 2, 1),    away(size, -50, null), away(many, 3, 0),
        away(wide, 0, null),  away(yes, 90, null), away(many, -2000, 0),
    } },
    .{ .partition = &.{.of(yes)}, .order = &.{asc(size)}, .calls = &.{ away(text, -1, 1), away(many, 25, 0), .{ .what = .percent_rank } } },
};

test "engine window: every row has the right answer, whatever is cut where and whoever was quicker" {
    for (std.enums.values(Example)) |which| for ([_]usize{ 0, 1, 39, 41, 400 }) |len| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const plain = try example(a, which, len);
        for (windows, 0..) |asked, number| {
            // A window has all it needs, whichever columns stay.
            const one: Window = switch (number % 3) {
                0 => try .of(a, &example_schema, asked),
                1 => try .keeping(a, &example_schema, asked, &.{ text, few }),
                else => try .keeping(a, &example_schema, asked, &.{}),
            };
            const want = try added(a, plain, one.plan);
            for ([_]usize{ 1, 3, 8 }, 0..) |workers, seed| for ([_]window.Sizes{ tiny, .{} }) |sizes| {
                errdefer std.debug.print("{t}, {d} rows, window {d}, {d} workers, {any}\n", .{ which, len, number, workers, sizes });
                try check(t.allocator, sizes, one, plain, want, workers, seed);
            };
        }
    };
}

/// A worker's own segment, tile by tile, at the same time as all others.
fn bring(
    running: Running,
    n: usize,
    values: []const i64,
    per_tile: usize,
    ready: *std.atomic.Value(usize),
    failed: *std.atomic.Value(bool),
) void {
    _ = ready.fetchSub(1, .acq_rel);
    while (ready.load(.acquire) > 0) std.atomic.spinLoopHint();
    var from: usize = 0;
    while (from < values.len) : (from += per_tile) running.give(n, .{
        .segment = n,
        .first = from,
        .len = per_tile,
        .columns = &.{.{ .data = .{ .int = values[from..][0..per_tile] } }},
    }) catch failed.store(true, .monotonic);
}

test "engine window: equal rows stay in the order of the input while several workers bring theirs" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const per_tile = 16;
    const each = 128 * per_tile;
    const most = 8;
    const values = try a.alloc(i64, most * each);
    const in_all = try a.alloc(?rows.Value, values.len);
    const in_its = try a.alloc(?rows.Value, values.len);
    for (values, in_all, in_its, 0..) |*value, *all, *its, row| {
        value.* = @intCast(row % 3);
        all.* = .{ .int = @intCast(row + 1) };
        its.* = .{ .int = @intCast(row / 3 + 1) };
    }
    const schema = [_]c.Field{.{ .name = "k", .meaning = .int64 }};
    const calls = [_]c.WindowCall{.{ .what = .row_number }};
    // One share for all, and some for the partitions.
    const all: Window = try .of(a, &schema, .{ .partition = &.{}, .order = &.{}, .calls = &calls });
    const its: Window = try .of(a, &schema, .{ .partition = &.{.of(0)}, .order = &.{asc(0)}, .calls = &calls });
    for ([_]usize{ 2, 3, most }) |workers| for ([_]window.Sizes{ .{}, tiny }) |sizes| for (0..4) |round| {
        errdefer std.debug.print("{d} workers, {any}, round {d}\n", .{ workers, sizes, round });
        const len = workers * each;
        const plain: c.Tile = .{ .len = len, .columns = &.{.{ .data = .{ .int = values[0..len] } }} };
        for ([_]Window{ all, its }, [_][]const ?rows.Value{ in_all, in_its }) |one, want| {
            const running: Running = try .start(t.allocator, sizes, one, workers);
            defer running.deinit();
            var ready: std.atomic.Value(usize) = .init(workers);
            var failed: std.atomic.Value(bool) = .init(false);
            var threads: [most]std.Thread = undefined;
            for (threads[0..workers], 0..) |*thread, n|
                thread.* = try .spawn(.{}, bring, .{
                    running, n, values[n * each ..][0..each], per_tile, &ready, &failed,
                });
            for (threads[0..workers]) |thread| thread.join();
            try t.expect(!failed.load(.monotonic));
            try expectAll(t.allocator, try running.seal(true), one, plain, &.{want[0..len]});
        }
    };
}

test "engine window: what is added is the same in whatever way tiles say the rows, and each loop ran" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]Example{ .some_null, .all_there }) |which| {
        const plain = try example(a, which, 300);
        // How tiles say their rows only matters for what comes in.
        const some = [_]Asked{ windows[1], windows[2], counting_rows, by_months };
        var all: [some.len]Window = undefined;
        var want: [some.len][]const []const ?rows.Value = undefined;
        for (some, &all, &want) |asked, *one, *values| {
            one.* = try .of(a, &example_schema, asked);
            values.* = try added(a, plain, one.plan);
        }
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            shapes.forget();
            var steps: [some.len]Running = undefined;
            var begun: usize = 0;
            defer for (steps[0..begun]) |step| step.deinit();
            for (all, &steps) |one, *step| {
                step.* = try .start(t.allocator, tiny, one, 3);
                begun += 1;
            }
            while (try way.next()) |tile| for (steps) |step| try step.give(tile.segment / 2 % 3, tile);
            for (steps, all, want, 0..) |step, one, values, number| {
                errdefer std.debug.print("window {d}\n", .{number});
                try expectAll(t.allocator, try step.seal(false), one, plain, values);
            }
            for ([_]shapes.Path{
                .window_cut,             .window_cut_by_value, .window_one_partition,
                .window_many_partitions, .window_other_part,   .window_part_taken,
                .window_taken_back,      .window_new_middle,   .window_gone_back,
                .heads_compared,
            }) |path| {
                errdefer std.debug.print("{t} didn't run\n", .{path});
                try t.expect(shapes.rowsBy(path) > 0);
            }
        }
    }
}

fn ints(values: []const i64) c.Column {
    return .{ .data = .{ .int = values } };
}

fn expectInts(product: c.Product, slot: usize, want: []const i64) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const indices = try arena.allocator().alloc(usize, product.groups.len);
    for (indices, 0..) |*index, i| index.* = i;
    const tile = try product.groups.gather(product.groups.ctx, indices, .{ .allocator = arena.allocator(), .bytes = 0 });
    try t.expectEqualSlices(i64, want, tile.columns[slot].data.int);
}

test "engine window: runs that each rise don't make a whole that does" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const running: Running = try .start(t.allocator, .{}, try .of(arena.allocator(), &.{.{ .name = "x", .meaning = .int64 }}, .{
        .partition = &.{},
        .order = &.{asc(0)},
        .calls = &.{ .{ .what = .row_number }, .{ .what = .rank } },
    }), 2);
    defer running.deinit();
    try running.give(0, .{ .segment = 1, .len = 2, .columns = &.{ints(&.{ 1, 2 })} });
    try running.give(1, .{ .segment = 0, .len = 2, .columns = &.{ints(&.{ 3, 4 })} });
    const product = try running.seal(true);
    try expectInts(product, 0, &.{ 3, 4, 1, 2 });
    try expectInts(product, 1, &.{ 3, 4, 1, 2 });
    // Any rows, in any order, more than once.
    const tile = try product.groups.gather(product.groups.ctx, &.{ 3, 0, 3 }, .{ .allocator = arena.allocator(), .bytes = 0 });
    try t.expectEqualSlices(i64, &.{ 2, 3, 2 }, tile.columns[0].data.int);
    try t.expectEqualSlices(i64, &.{ 2, 3, 2 }, tile.columns[1].data.int);
}

test "engine window: a run can be longer than what a loop takes at once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plain = try example(a, .some_null, 2 * rows.block + 100);
    const one: Window = try .of(a, &example_schema, windows[0]);
    const running: Running = try .start(t.allocator, .{}, one, 1);
    defer running.deinit();
    try running.give(0, plain);
    try expectAll(t.allocator, try running.seal(false), one, plain, try added(a, plain, one.plan));
}

test "engine window: a sum of nothing but NULLs is NULL, and a zero is a value" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields = [_]c.Field{ .{ .name = "p", .meaning = .int64 }, .{ .name = "x", .meaning = .int64, .nullable = true } };
    const last: c.WindowFrame = by_rows(.{ .by = -1 }, .{ .by = -1 });
    const running: Running = try .start(t.allocator, .{}, try .of(a, &fields, .{
        .partition = &.{.of(0)},
        .order = &.{},
        .calls = &.{ over(.sum, 1, .whole), over(.sum, 1, last), over(.count, 1, last), over(.avg, 1, by_rows(.{ .by = -1 }, .here)) },
    }), 1);
    defer running.deinit();
    // The partitions are [5, 0], [5, NULL], [NULL] and [5, NULL, NULL, 0].
    try running.give(0, .{ .len = 9, .columns = &.{
        ints(&.{ 1, 2, 1, 2, 3, 4, 4, 4, 4 }),
        .{ .valid = &.{0b100100111}, .data = .{ .int = &.{ 5, 5, 0, 0, 0, 5, 0, 0, 0 } } },
    } });
    const product = try running.seal(false);
    const tile = try product.groups.gather(product.groups.ctx, &.{ 0, 1, 2, 3, 4, 5, 6, 7, 8 }, .{ .allocator = a, .bytes = 0 });
    const sums = [_]?i128{ 5, 5, 5, 5, null, 5, 5, 5, 5 };
    const before = [_]?i128{ null, null, 5, 5, null, null, 5, null, null };
    const counts = [_]i64{ 0, 0, 1, 1, 0, 0, 1, 0, 0 };
    const means = [_]?f64{ 5, 5, 2.5, 5, null, 5, 5, null, 0 };
    for (sums, before, counts, means, 0..) |sum, one, count, mean, row| {
        errdefer std.debug.print("row {d}\n", .{row});
        try expectSame(if (sum) |x| .{ .wide = x } else null, rows.value(tile.columns[2], row), true);
        try expectSame(if (one) |x| .{ .wide = x } else null, rows.value(tile.columns[3], row), true);
        try expectSame(.{ .int = count }, rows.value(tile.columns[4], row), true);
        try expectSame(if (mean) |x| .{ .double = x } else null, rows.value(tile.columns[5], row), true);
    }
}

test "engine window: means of decimals have their scale, and a sum past 38 digits says so" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const nines = 99999999999999999999999999999999999999;
    const plain: c.Tile = .{
        .len = 4,
        .columns = &.{
            ints(&.{ 1, 2, 2, -4 }),
            // Only some of the sums on the way are too large.
            .{ .data = .{ .wide = &.{ nines, 1, nines - 1, -nines } } },
        },
    };
    const fields = [_]c.Field{ .{ .name = "narrow", .meaning = .int64 }, .{ .name = "wide", .meaning = .int128 } };
    const running: c.WindowFrame = by_rows(.edge, .here);
    const asked: Asked = .{ .partition = &.{}, .order = &.{}, .calls = &.{ over(.avg, 0, running), over(.avg, 1, running), over(.sum, 1, .whole) } };
    var one: Window = try .of(a, &fields, asked);
    one.plan.totals = &.{
        .{ .keep = .int, .as = .{ .dec_mean = .{ .shift = 4, .narrow = true } } },
        .{ .keep = .wide, .as = .{ .dec_mean = .{ .shift = 0, .narrow = false } } },
        .{ .keep = .wide },
    };
    const schema = try a.dupe(c.Field, one.schema);
    schema[2].meaning = .int64;
    schema[3].meaning = .int128;
    one.schema = schema;
    const want = try added(a, plain, one.plan);
    try t.expectEqual(16667, want[0][2].?.int);
    try check(t.allocator, .{}, one, plain, want, 1, 0);

    const calls = [_]c.WindowCall{over(.sum, 1, running)};
    const too_large: Running = try .start(t.allocator, .{}, try .of(a, &fields, .{ .partition = &.{}, .order = &.{}, .calls = &calls }), 1);
    defer too_large.deinit();
    try too_large.give(0, plain);
    try t.expectError(error.WindowSumOverflow, too_large.seal(false));
}

test "engine window: rows that are equal in the order go together, however many pieces they lie in" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const values = try a.alloc(i64, 2000);
    // Long stretches of equal ones, a short one between, and one that ends just where the input does.
    for (values, 0..) |*x, i| x.* = if (i % 100 == 0) 1 else if (i % 2 == 0) 0 else 2;
    const plain: c.Tile = .{ .len = values.len, .columns = &.{ints(values)} };
    const one: Window = try .of(a, &.{.{ .name = "x", .meaning = .int64 }}, .{
        .partition = &.{},
        .order = &.{asc(0)},
        .calls = &.{
            .{ .what = .rank },      .{ .what = .row_number },
            .{ .what = .cume_dist }, .{ .what = .dense_rank },
            // The first piece of them needs what the last one has.
            over(.sum, 0, .{}),      over(.count, null, .{ .start = .here }),
            over(.max, 0, .{}),      nth(0, 1, true, .{}),
            nth(0, 700, false, .{}), over(.sum, 0, .{ .start = .here, .end = .edge }),
        },
    });
    const want = try added(a, plain, one.plan);
    for ([_]usize{ 1, 3, 8 }) |workers| {
        shapes.forget();
        try check(t.allocator, tiny, one, plain, want, workers, workers);
        for ([_]shapes.Path{ .window_cut, .window_part_taken }) |path| try t.expect(shapes.rowsBy(path) > 0);
    }
}

/// How many rows each share has, and each piece of one that was cut.
fn listShares(a: A, shares: []const window.Share, out: *std.ArrayList(usize)) !void {
    for (shares) |*share| {
        try out.append(a, share.pieces.len);
        if (share.pieces.len > 0) {
            try listShares(a, share.pieces, out);
            continue;
        }
        try out.append(a, if (share.answers) |all| all.len else 0);
        // Whoever read it last has given it back.
        if (share.rows) |all| try t.expectEqual(0, all.len);
    }
}

test "engine window: shares and cuts are the same for any number of workers and any limit" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plain = try example(a, .some_null, 700);
    for ([_]window.Sizes{ .{}, tiny }) |sizes| for (windows) |asked| {
        const one: Window = try .of(a, &example_schema, asked);
        var first: ?[]const usize = null;
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]usize{ c.Lease.least_bytes, 1 << 20, std.math.maxInt(usize) }) |bytes| {
            const running: Running = .{ .workers = workers, .step = try window.startWith(sizes, .{
                .relation = .of(0),
                .inputs = &.{},
                .schema = one.schema,
                .op = .{ .window = one.plan },
            }, .{ .allocator = t.allocator, .bytes = bytes }, workers, evaluator) };
            defer running.deinit();
            var tile = plain;
            // A worker's rows can be anywhere in the input, and a segment can have few or many.
            for (0..plain.len) |i| {
                const row = (i * 3 + workers) % plain.len;
                var keep: [11]u64 = @splat(0);
                keep[row / 64] = @as(u64, 1) << @truncate(row);
                tile.keep = &keep;
                tile.segment = row;
                try running.give(i % workers, tile);
            }
            _ = try running.seal(false);
            const store: *window.WindowStore = @ptrCast(@alignCast(running.step.ctx));
            var list: std.ArrayList(usize) = .empty;
            try listShares(a, store.shares, &list);
            if (first) |want| try t.expectEqualSlices(usize, want, list.items) else first = list.items;
        };
    };
}

fn runWithout(gpa: A, one: Window, plain: c.Tile, want: []const []const ?rows.Value) !void {
    try check(gpa, tiny, one, plain, want, 2, 1);
}

test "engine window: without memory it fails, and gives back all it had" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plain = try example(a, .some_null, 150);
    var calls = counting_rows.calls[0..7].*;
    calls[0] = away(text, 3, 1);
    calls[1] = .{ .what = .dense_rank };
    for ([_]Asked{ windows[1], .{ .partition = &.{}, .order = &.{asc(text)}, .calls = &calls } }) |asked| {
        const one: Window = try .of(a, &example_schema, asked);
        try t.checkAllAllocationFailures(t.allocator, runWithout, .{ one, plain, try added(a, plain, one.plan) });
    }
}

fn checkDistinctPartitionsProbes(sizes: window.Sizes, n: usize, max_probes_per_row: u64, expect_cut: bool) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const keys = try a.alloc(i64, n);
    const vals = try a.alloc(i64, n);
    const want_vals = try a.alloc(?rows.Value, n);
    for (0..n) |i| {
        keys[i] = @intCast(i);
        vals[i] = @intCast(n - i);
        want_vals[i] = .{ .int = 1 };
    }
    const cols = [_]c.Column{ .{ .data = .{ .int = keys } }, .{ .data = .{ .int = vals } } };
    const plain: c.Tile = .{ .len = n, .columns = &cols };
    const one: Window = try .of(a, &.{
        .{ .name = "k", .meaning = .int64 },
        .{ .name = "v", .meaning = .int64 },
    }, .{
        .partition = &.{.of(0)},
        .order = &.{asc(1)},
        .calls = &.{.{ .what = .row_number }},
    });
    const want = [_][]const ?rows.Value{want_vals};

    shapes.forget();
    groups_mod.Part.resetTestProbes();
    const running: Running = try .start(t.allocator, sizes, one, 2);
    defer running.deinit();
    const chunk = 256;
    var at: usize = 0;
    var seg: u64 = 0;
    while (at < n) : (at += chunk) {
        const count = @min(chunk, n - at);
        const seg_cols = [_]c.Column{
            .{ .data = .{ .int = keys[at..][0..count] } },
            .{ .data = .{ .int = vals[at..][0..count] } },
        };
        try running.give(seg % 2, .{ .columns = &seg_cols, .len = count, .segment = seg });
        seg += 1;
    }
    try expectAll(t.allocator, try running.seal(false), one, plain, &want);
    if (expect_cut) try t.expect(shapes.rowsBy(.window_cut) > 0);
    const probes = groups_mod.Part.testProbes();
    try t.expect(probes > 0);
    try t.expect(probes < max_probes_per_row * @as(u64, @intCast(n)));
}

test "engine window: many partitions spread across slots without clustering" {
    try checkDistinctPartitionsProbes(.{}, 16_384, 8, false);
    try checkDistinctPartitionsProbes(.{ .shares = 4, .most_rows = 256, .piece_rows = 128 }, 4_096, 16, true);
}

const monthly_schema = [_]c.Field{
    .{ .name = "ts", .meaning = .int64 },
    .{ .name = "v_int", .meaning = .int64, .nullable = true },
    .{ .name = "v_f64", .meaning = .float64, .nullable = true },
    .{ .name = "v_text", .meaning = .text, .nullable = true },
};

fn buildMonthlyTile(a: A, n: usize) !c.Tile {
    const ts = try a.alloc(i64, n);
    const ints_ = try a.alloc(i64, n);
    const floats = try a.alloc(f64, n);
    const texts = try a.alloc(c.Text, n);
    const valid = try a.alloc(u64, (n + 63) / 64);
    @memset(valid, 0);
    const specials = [_]f64{ 0.0, -0.0, 1.5, -2.5, std.math.nan(f64), -std.math.nan(f64), 100.0 };
    for (0..n) |i| {
        ts[i] = @intCast(i);
        ints_[i] = @as(i64, @intCast((i * 37) % 101)) - 50;
        floats[i] = if (i % 13 == 0) specials[i % specials.len] else @floatFromInt(ints_[i]);
        texts[i] = try std.fmt.allocPrint(a, "v{d:0>3}", .{@as(usize, @intCast((i * 29) % 97))});
        if (i % 11 != 0) valid[i / 64] |= @as(u64, 1) << @truncate(i);
    }
    const cols = try a.dupe(c.Column, &.{
        .{ .data = .{ .int = ts } },
        .{ .valid = valid, .data = .{ .int = ints_ } },
        .{ .valid = valid, .data = .{ .double = floats } },
        .{ .valid = valid, .data = .{ .bytes = texts } },
    });
    return .{ .len = n, .columns = cols };
}

fn measureMonthlyExtreme(
    sizes: window.Sizes,
    n: usize,
    workers: usize,
    call: c.WindowCall,
    expect_cut: bool,
) !u64 {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plain = try buildMonthlyTile(a, n);
    const one: Window = try .of(a, &monthly_schema, .{
        .partition = &.{},
        .order = &.{asc(0)},
        .calls = &.{call},
    });
    const want = try added(a, plain, one.plan);
    shapes.forget();
    frames_mod.resetTestExtremeSteps();
    const running: Running = try .start(t.allocator, sizes, one, workers);
    defer running.deinit();
    const chunk = 128;
    var at: usize = 0;
    var seg: u64 = 0;
    while (at < n) : (at += chunk) {
        const count = @min(chunk, n - at);
        const keep = try a.alloc(u64, (n + 63) / 64);
        @memset(keep, 0);
        for (at..at + count) |row| keep[row / 64] |= @as(u64, 1) << @truncate(row);
        var tile = plain;
        tile.keep = keep;
        tile.segment = seg;
        try running.give(seg % workers, tile);
        seg += 1;
    }
    try expectAll(t.allocator, try running.seal(false), one, plain, want);
    if (expect_cut) try t.expect(shapes.rowsBy(.window_cut) > 0);
    try t.expect(shapes.rowsBy(.window_gone_back) > 0);
    return frames_mod.testExtremeSteps();
}

test "engine window: non-monotone extreme frames grow linearly in N, uncut and cut" {
    const Case = struct { call: c.WindowCall, n: usize, cut: window.Sizes };
    const cut_large: window.Sizes = .{ .shares = 4, .most_rows = 256, .piece_rows = 128, .most_pieces = 8 };
    const cut_small: window.Sizes = .{ .shares = 4, .most_rows = 64, .piece_rows = 32, .most_pieces = 8 };
    const cases = [_]Case{
        .{ .call = over(.min, 1, .{ .end = back(0, 40) }), .n = 1024, .cut = cut_large },
        .{ .call = over(.max, 2, .{ .end = back(0, 40) }), .n = 1024, .cut = cut_large },
        .{ .call = over(.min, 3, .{ .end = back(0, 40) }), .n = 1024, .cut = cut_large },
        .{ .call = over(.min, 1, .{ .start = back(0, -40), .end = .edge }), .n = 1024, .cut = cut_large },
        .{ .call = over(.max, 2, .{ .start = back(0, -40), .end = .edge }), .n = 1024, .cut = cut_large },
        .{ .call = over(.min, 1, .{ .start = back(0, -499), .end = back(0, 40) }), .n = 256, .cut = cut_small },
        .{ .call = over(.max, 2, .{ .start = back(0, -499), .end = back(0, 40) }), .n = 256, .cut = cut_small },
    };
    for (cases) |case| for ([_]bool{ false, true }) |is_cut| {
        const sizes: window.Sizes = if (is_cut) case.cut else .{};
        const workers: usize = if (is_cut) 3 else 2;
        const steps_n = try measureMonthlyExtreme(sizes, case.n, workers, case.call, is_cut);
        const steps_2n = try measureMonthlyExtreme(sizes, case.n * 2, workers, case.call, is_cut);
        try t.expect(steps_n > 0 and steps_2n > 0);
        try t.expect(steps_2n * 10 <= steps_n * 25);
        try t.expect(steps_2n <= 12 * (case.n * 2));
    };
}

test "engine window: non-monotone extreme frames clean up on OOM" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plain = try buildMonthlyTile(a, 150);
    const asked: Asked = .{
        .partition = &.{},
        .order = &.{asc(0)},
        .calls = &.{
            over(.min, 1, .{ .end = back(0, 40) }),
            over(.max, 2, .{ .start = back(0, -40), .end = .edge }),
            over(.min, 3, .{ .start = back(0, -499), .end = back(0, 40) }),
        },
    };
    const one: Window = try .of(a, &monthly_schema, asked);
    try t.checkAllAllocationFailures(t.allocator, runWithout, .{ one, plain, try added(a, plain, one.plan) });
}
