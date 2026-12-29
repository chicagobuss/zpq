//! GROUP BY with more groups than a worker keeps to itself: rows wait in lists, and shares are put together in the
//! drain or by whoever reads them. All of it against one table of everything, which takes one row after the other.
const std = @import("std");
const c = @import("../contract.zig");
const group = @import("group.zig");
const groups = @import("group_table.zig");
const ledger = @import("../../core/ledger.zig");
const lists_of = @import("lists.zig");
const rows = @import("rows.zig");
const shapes = @import("../shapes.zig");
const sort = @import("top_n.zig");
const stored = @import("../stored.zig");
const A = std.mem.Allocator;
const t = std.testing;

fn column(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
    return tile.columns[id.index()];
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = column };

fn waitingLists(shares: usize, bytes: usize) group.Sizes.Width {
    return .{ .plan = .{ .shares = shares, .chunk = 1 << 10 }, .waiting = bytes };
}

/// The columns of every input. The first five are keys, the others are added up, and the last one is a filter.
const fields: c.Schema = &.{
    .{ .name = "int", .meaning = .int64, .nullable = true },
    .{ .name = "text", .meaning = .text, .nullable = true },
    .{ .name = "double", .meaning = .float64, .nullable = true },
    .{ .name = "wide", .meaning = .int128, .nullable = true },
    .{ .name = "bool", .meaning = .boolean, .nullable = true },
    .{ .name = "v", .meaning = .int64, .nullable = true },
    .{ .name = "d", .meaning = .float64, .nullable = true },
    .{ .name = "s", .meaning = .text, .nullable = true },
    .{ .name = "f", .meaning = .boolean, .nullable = true },
};
const v: c.ProgramId = .of(5);
const d: c.ProgramId = .of(6);
const s: c.ProgramId = .of(7);
const f: c.ProgramId = .of(8);
const answers: c.Schema = &.{
    .{ .name = "n", .meaning = .int64 },
    .{ .name = "nv", .meaning = .int64 },
    .{ .name = "sv", .meaning = .int128, .nullable = true },
    .{ .name = "sd", .meaning = .float64, .nullable = true },
    .{ .name = "ms", .meaning = .text, .nullable = true },
    .{ .name = "fv", .meaning = .int128, .nullable = true },
    .{ .name = "fn", .meaning = .int64 },
};
const totals: []const c.Total = &.{
    .{ .keep = .count },
    .{ .keep = .count, .arg = v },
    .{ .keep = .int, .arg = v },
    .{ .keep = .double, .arg = d },
    .{ .keep = .max_bytes, .arg = s },
    .{ .keep = .int, .arg = v, .filter = f },
    .{ .keep = .count, .filter = f },
};

const Input = struct {
    keys: []const usize,
    /// How many different keys there are, about.
    different: u32,
    /// How many of ten rows have the same key.
    same: u32 = 0,
    /// Whether rows with the same key stand close together.
    close: bool = false,
    /// Or how they stand in order, if they do.
    sorted: ?Sorted = null,
    nulls: bool = false,
    codes: bool = false,
    filtered: bool = false,

    const len = 9000;

    const Sorted = enum {
        /// Over all segments, so that some end within a group.
        all,
        /// The same, and some groups go over several segments.
        long,
        /// The same, and each row has its own.
        each,
        /// All but one row, which is still like the others of its segment.
        but_one,
        /// The keys of the last rows are NULL.
        but_nulls,
        /// Each segment by itself, and most of its keys are in the others too.
        segments,

        fn key(how: Sorted, i: usize) i64 {
            return @intCast(switch (how) {
                .all, .but_nulls => i / 7,
                .long => i / 3000,
                .each => i,
                .but_one => if (i == 700) 90 else i / 7,
                .segments => i % per_segment / 7 + i / per_segment,
            });
        }
    };

    /// All rows as one tile.
    fn tile(input: Input, a: A) !c.Tile {
        var random: std.Random.DefaultPrng = .init(input.different *% 31 + input.same);
        const r = random.random();
        const ints = try a.alloc(i64, len);
        const texts = try a.alloc(c.Text, len);
        const doubles = try a.alloc(f64, len);
        const wides = try a.alloc(i128, len);
        const bools = try a.alloc(bool, len);
        const vs = try a.alloc(i64, len);
        const ds = try a.alloc(f64, len);
        const ss = try a.alloc(c.Text, len);
        const fs = try a.alloc(bool, len);
        const valid = try a.alloc([len / 64 + 1]u64, fields.len);
        for (valid) |*bits| @memset(bits, std.math.maxInt(u64));
        for (0..len) |i| {
            const which: i64 = if (input.sorted) |how|
                how.key(i)
            else if (r.uintLessThan(u32, 10) < input.same)
                7
            else if (input.close)
                @intCast(i / 5 + r.uintLessThan(usize, 3))
            else
                r.uintLessThan(u32, input.different);
            ints[i] = which * 1_000_003;
            // Some are empty, and some don't fit where short ones would.
            texts[i] = if (which == 3) "" else try std.fmt.allocPrint(a, "{s}{d}", .{ if (@mod(which, 2) == 0) "" else "a longer one ", which });
            doubles[i] = if (which == 5) std.math.nan(f64) else if (which == 6) (if (i % 2 == 0) 0.0 else -0.0) else @floatFromInt(which + 1);
            wides[i] = @as(i128, which) << 70;
            bools[i] = @mod(which, 2) == 0;
            vs[i] = r.intRangeAtMost(i64, -1000, 1000);
            ds[i] = @as(f64, @floatFromInt(r.intRangeAtMost(i32, -1000, 1000))) / 4;
            // Too far apart for a group's record, so their sum has memory of its own.
            if (input.sorted != null) ds[i] = std.math.ldexp(@as(f64, 1), 300 * (@as(i32, @intCast(i % 3)) - 1));
            ss[i] = texts[r.uintAtMost(usize, i)];
            // It leaves no row of some tiles.
            fs[i] = i / per_tile % 3 != 1 and r.boolean();
            if (input.sorted == .but_nulls and i >= len / 7 * 6) valid[0][i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
            if (input.nulls) for (valid) |*bits| if (r.uintLessThan(u8, 9) == 0) {
                bits[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
            };
        }
        const columns = try a.alloc(c.Column, fields.len);
        columns[0] = .{ .data = .{ .int = ints } };
        columns[1] = .{ .data = .{ .bytes = texts } };
        columns[2] = .{ .data = .{ .double = doubles } };
        columns[3] = .{ .data = .{ .wide = wides } };
        columns[4] = .{ .data = .{ .boolean = bools } };
        columns[5] = .{ .data = .{ .int = vs } };
        columns[6] = .{ .data = .{ .double = ds } };
        columns[7] = .{ .data = .{ .bytes = ss } };
        columns[8] = .{ .data = .{ .boolean = fs } };
        if (input.nulls) for (columns, valid) |*one, *bits| {
            one.valid = bits;
        };
        if (input.sorted == .but_nulls) columns[0].valid = &valid[0];
        if (input.codes) for ([_]usize{ 0, 1, 7 }) |n| {
            const own = columns[n].data; // which is gone as soon as the new one says that it's a dictionary
            columns[n].data = .{ .dictionary = try coded(a, own) };
        };
        var keep: []u64 = &.{};
        if (input.filtered) {
            keep = try a.alloc(u64, len / 64 + 1);
            for (keep) |*word| word.* = r.int(u64) | r.int(u64);
        }
        return .{ .columns = columns, .len = len, .keep = keep };
    }

    fn coded(a: A, data: @FieldType(c.Column, "data")) !@FieldType(@FieldType(c.Column, "data"), "dictionary") {
        const codes = try a.alloc(u32, len);
        switch (data) {
            inline .int, .bytes => |values, tag| {
                const T = @TypeOf(values[0]);
                var seen: if (T == i64) std.AutoHashMapUnmanaged(i64, u32) else std.StringHashMapUnmanaged(u32) = .empty;
                var list: std.ArrayList(T) = .empty;
                for (values, codes) |x, *code| {
                    const got = try seen.getOrPut(a, x);
                    if (!got.found_existing) {
                        got.value_ptr.* = @intCast(list.items.len);
                        try list.append(a, x);
                    }
                    code.* = got.value_ptr.*;
                }
                return .{ .codes = codes, .values = @unionInit(c.Plain, @tagName(tag), list.items), .id = 1 };
            },
            else => unreachable,
        }
    }
};

/// Some lanes of a tile whose first one is a multiple of 64.
fn cut(a: A, whole: c.Tile, from: usize, len: usize, segment: u64, first: u64) !c.Tile {
    const columns = try a.dupe(c.Column, whole.columns);
    for (columns) |*one| {
        if (one.valid.len > 0) one.valid = one.valid[from / 64 ..];
        switch (one.data) {
            .omitted => {},
            .dictionary => |*its| its.codes = its.codes[from..],
            inline else => |*values| values.* = values.*[from..],
        }
    }
    var keep: []u64 = &.{};
    if (whole.keep.len > 0) {
        keep = try a.dupe(u64, whole.keep[from / 64 ..][0 .. (len + 63) / 64]);
        if (len % 64 > 0) keep[keep.len - 1] &= (@as(u64, 1) << @intCast(len % 64)) - 1;
    }
    return .{ .columns = columns, .len = len, .segment = segment, .first = first, .keep = keep };
}

const zero: c.Position = .{ .segment = 0, .row = 0 };
const per_segment = 1280;
const per_tile = 320;

/// Segments of `whole` go to the workers, the last of them first. `start` is where its first row stands.
fn feed(running: c.RunningStep, a: A, whole: c.Tile, workers: usize, start: c.Position) !c.Outcome {
    const segments = std.math.divCeil(usize, whole.len, per_segment) catch unreachable;
    for (0..workers) |back| {
        const n = workers - 1 - back;
        const worker = running.worker(running.ctx, n);
        for (0..segments) |segment| if (segment * 7 % workers == n) {
            var first: usize = 0;
            while (first < per_segment and segment * per_segment + first < whole.len) : (first += per_tile) {
                const from = segment * per_segment + first;
                const len = @min(per_tile, whole.len - from);
                const some = try cut(a, whole, from, len, start.segment + segment, start.row + first);
                _ = try worker.tile(worker.ctx, some);
            }
        };
    }
    return finish(running, workers);
}

fn finish(running: c.RunningStep, workers: usize) !c.Outcome {
    var more = true;
    while (more) {
        more = false;
        for (0..workers) |n| {
            const worker = running.worker(running.ctx, n);
            if (try worker.drain(worker.ctx) == .again) more = true;
        }
    }
    return running.seal(running.ctx);
}

const Answer = struct { row: usize, values: [totals.len]?rows.Value };

/// All rows in one table: by the key's text, its groups in the order they appear.
const Model = struct {
    groups: std.StringArrayHashMapUnmanaged(Answer) = .empty,

    fn of(a: A, input: Input, whole: c.Tile) !Model {
        var m: Model = .{};
        for (0..whole.len) |i| {
            if (!c.isSet(whole.keep, i)) continue;
            const got = try m.groups.getOrPut(a, try nameOf(a, input.keys, whole.columns, i));
            const nothing: ?rows.Value = null;
            if (!got.found_existing) got.value_ptr.* = .{ .row = i, .values = .{
                .{ .int = 0 }, .{ .int = 0 }, nothing, nothing, nothing, nothing, .{ .int = 0 },
            } };
            const own = &got.value_ptr.values;
            const x = rows.value(whole.columns[5], i);
            const passes = if (rows.value(whole.columns[8], i)) |b| b.boolean else false;
            own[0].?.int += 1;
            own[1].?.int += @intFromBool(x != null);
            // Each sum is read before it's written: what is assigned may already stand where the old one did.
            const sum = if (own[2]) |y| y.wide else 0;
            const sum_of_doubles = if (own[3]) |y| y.double else 0;
            const sum_of_some = if (own[5]) |y| y.wide else 0;
            if (x) |y| own[2] = .{ .wide = sum + y.int };
            if (rows.value(whole.columns[6], i)) |y| own[3] = .{ .double = sum_of_doubles + y.double };
            if (rows.value(whole.columns[7], i)) |y| {
                if (own[4] == null or std.mem.order(u8, y.bytes, own[4].?.bytes) == .gt) own[4] = y;
            }
            if (passes) {
                if (x) |y| own[5] = .{ .wide = sum_of_some + y.int };
                own[6].?.int += 1;
            }
        }
        return m;
    }
};

/// A key in words: the same for all rows of a group.
fn nameOf(a: A, keys: []const usize, columns: []const c.Column, row: usize) ![]const u8 {
    var out: std.Io.Writer.Allocating = .init(a);
    for (keys) |key| if (rows.value(columns[key], row)) |x| switch (x) {
        .bytes => |text| try out.writer.print("'{s}'|", .{text}),
        .double => |y| try out.writer.print("{d}|", .{if (y == 0) 0 else if (std.math.isNan(y)) std.math.nan(f64) else y}),
        .boolean => |y| try out.writer.print("{}|", .{y}),
        inline else => |y| try out.writer.print("{d}|", .{y}),
    } else try out.writer.writeAll("-|");
    return out.written();
}

fn stepOf(a: A, input: Input, order: c.GroupPlan.Order, count: usize) !c.Step {
    const schema = try a.alloc(c.Field, input.keys.len + count);
    const keys = try a.alloc(c.ProgramId, input.keys.len);
    for (keys, schema[0..keys.len], input.keys) |*key, *field, n| {
        key.* = .of(n);
        field.* = fields[n];
    }
    @memcpy(schema[keys.len..], answers[0..count]);
    return .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .group = .{
        .keys = keys,
        .totals = totals[0..count],
        .order = order,
        .apart = if (input.sorted == null) null else Input.len,
        .size = if (input.sorted == null) null else .{ .rows = Input.len, .segments = 8 },
    } } };
}

/// Read a product as a later phase does, one worker after the other taking a segment, and compare what comes.
fn compare(
    a: A,
    product: c.Product,
    input: Input,
    whole: c.Tile,
    m: *const Model,
    count: usize,
    order: c.GroupPlan.Order,
    start: c.Position,
) !void {
    const key_columns = try a.alloc(usize, input.keys.len);
    for (key_columns, 0..) |*key, i| key.* = i;
    // By that the next phase decides how many workers it is worth.
    if (product == .shares) try t.expect(product.shares.len >= m.groups.count());
    const reader = try stored.open(product, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 3);
    defer reader.deinit();
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    var n: usize = 0;
    while (try reader.segment(n % 3, n)) : (n += 1) while (try reader.nextTile(n % 3, .{})) |next| {
        const tile = next.offer.tile;
        try shapes.check(tile, null);
        for (0..tile.len) |i| {
            const name = try nameOf(a, key_columns, tile.columns, i);
            errdefer std.debug.print("group {s}\n", .{name});
            const index = m.groups.getIndex(name) orelse return error.TestUnexpectedResult;
            const want = m.groups.values()[index];
            if (order == .appearance or order == .kept) try t.expectEqual(seen.count(), index);
            if (order == .told) {
                const at = try tile.position(i);
                try t.expectEqual(want.row, (at.segment - start.segment) * per_segment + (at.row - start.row));
            }
            // The key itself, too: of zeros and NaNs one stands for all.
            for (input.keys, 0..) |key, slot| {
                const x = rows.value(tile.columns[slot], i);
                const y = rows.value(whole.columns[key], want.row);
                try t.expect(if (x) |one| one.equal(y.?) else y == null);
            }
            for (want.values[0..count], tile.columns[input.keys.len..]) |x, got| {
                const y = rows.value(got, i);
                try t.expectEqual(x == null, y == null);
                if (x) |one| try t.expect(one.equal(y.?));
            }
            // Each group comes once.
            const again = try seen.getOrPut(a, name);
            try t.expect(!again.found_existing);
        }
    };
    try t.expectEqual(m.groups.count(), seen.count());
}

const inputs = [_]Input{
    .{ .keys = &.{0}, .different = 5000 },
    .{ .keys = &.{0}, .different = 1 << 30 },
    .{ .keys = &.{0}, .different = 5000, .same = 6 },
    .{ .keys = &.{0}, .different = 3000, .nulls = true, .filtered = true },
    .{ .keys = &.{0}, .different = 3000, .nulls = true, .codes = true },
    .{ .keys = &.{2}, .different = 3000, .nulls = true },
    .{ .keys = &.{3}, .different = 3000, .same = 2, .nulls = true },
    .{ .keys = &.{1}, .different = 1 << 30, .filtered = true },
    .{ .keys = &.{1}, .different = 3000, .nulls = true, .codes = true },
    .{ .keys = &.{ 0, 1 }, .different = 4000 },
    .{ .keys = &.{ 4, 1, 3 }, .different = 1 << 30, .nulls = true },
    .{ .keys = &.{ 2, 0 }, .different = 2000, .nulls = true, .codes = true, .filtered = true },
    .{ .keys = &.{0}, .different = 1800, .close = true },
    .{ .keys = &.{ 1, 3 }, .different = 1800, .close = true, .filtered = true },
    .{ .keys = &.{ 0, 2 }, .different = 1800, .close = true, .nulls = true },
};

test "groups of rows that waited are the same as of rows that didn't, in every order they are asked for" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (inputs, 0..) |input, which| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const whole = try input.tile(a);
        const m: Model = try .of(a, input, whole);
        for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 1, totals.len }) |count| {
            for (std.enums.values(c.GroupPlan.Order)) |order| for ([_]usize{ 0, 24 << 10, 1 << 30 }) |waiting| {
                if (order == .kept and (workers > 1 or waiting > 0)) continue;
                errdefer std.debug.print("input {d}, {d} workers, {d} totals, {t}, {d} bytes wait\n", .{
                    which, workers, count, order, waiting,
                });
                const step = try stepOf(a, input, order, count);
                const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
                shapes.forget();
                const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
                    .own = 16 << 10,
                    .lists = if (waiting == 0) null else waitingLists(32, waiting),
                    .cache = 1 << 20,
                    .look = 512,
                    .asides_together = workers == 3,
                });
                defer running.deinit(running.ctx);
                const outcome = try feed(running, a, whole, workers, zero);
                try compare(a, outcome.sealed, input, whole, &m, count, order, zero);
                try t.expectEqual(waiting > 0, shapes.rowsBy(.group_waits) > 0);
                try t.expectEqual(waiting == 24 << 10, shapes.rowsBy(.group_gives_rows) > 0);
                const left = order != .appearance and waiting == 1 << 30;
                if (waiting > 0) try t.expectEqual(left, shapes.rowsBy(.group_share_read) > 0);
                // A worker is through with its first groups before its last rows come.
                try t.expectEqual(input.close and waiting > 0, shapes.rowsBy(.group_sets_aside) > 0);
                // The key that most rows have is among the first, so its rows never wait.
                if (input.same >= 6 and waiting > 0) try t.expect(shapes.rowsBy(.group_found_own) > Input.len / 5);
            };
        };
    }
}

test "groups found by the row before are the same as those found by their keys" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]Input{
        .{ .keys = &.{0}, .different = 0, .sorted = .all },
        .{ .keys = &.{0}, .different = 0, .sorted = .all, .codes = true, .filtered = true },
        .{ .keys = &.{0}, .different = 0, .sorted = .all, .nulls = true },
        .{ .keys = &.{0}, .different = 0, .sorted = .long },
        .{ .keys = &.{0}, .different = 0, .sorted = .each },
        .{ .keys = &.{0}, .different = 0, .sorted = .but_one },
        .{ .keys = &.{0}, .different = 0, .sorted = .but_nulls },
        .{ .keys = &.{0}, .different = 0, .sorted = .segments, .filtered = true },
    }) |input| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const whole = try input.tile(a);
        const m: Model = try .of(a, input, whole);
        var all: u64 = 0;
        for (0..whole.len) |i| all += @intFromBool(c.isSet(whole.keep, i));
        for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 1, 4 }) |count| {
            for ([_]c.GroupPlan.Order{ .any, .told, .appearance }) |order| for ([_]usize{ 24 << 10, 1 << 30 }) |waiting| {
                errdefer std.debug.print("{t}, {d} workers, {d} totals, {t}, {d} bytes wait\n", .{
                    input.sorted.?, workers, count, order, waiting,
                });
                const step = try stepOf(a, input, order, count);
                shapes.forget();
                const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator, .{
                    .own = 16 << 10,
                    .lists = waitingLists(32, waiting),
                    .all = .{ .waiting = 0, .as_groups = 1 << 30 },
                    .cache = 1 << 20,
                    .look = 512,
                });
                defer running.deinit(running.ctx);
                const outcome = try feed(running, a, whole, workers, zero);
                try compare(a, outcome.sealed, input, whole, &m, count, order, zero);
                const found = shapes.rowsBy(.group_by_run);
                if (input.nulls) {
                    try t.expectEqual(0, found);
                } else switch (input.sorted.?) {
                    .all, .long, .each => try t.expectEqual(all, found),
                    .but_one, .but_nulls, .segments => try t.expect(found > 0 and found < all),
                }
            };
        };
    }
}

/// The rows of a file whose footer says that it's sorted by the key, a tile at a time.
/// Many rows, in the order of their keys.
const InOrder = enum {
    own,
    four,
    /// The last quarter has nearly all groups.
    late,
    /// The footer is incorrect: every row group has the keys of another one.
    twice,

    const len = 1 << 18;
    const segments = 16;
    const each = len / segments;
    const at_once = 2048;

    fn of(keys: InOrder, i: usize) i64 {
        return @intCast(switch (keys) {
            .own => i,
            .four => i / 4,
            .late => if (i < len / 4 * 3) i / 1000 else i,
            .twice => i % (len / 2),
        });
    }

    /// Whether it's done with no more than `bytes`, as if `workers` were at it at the same time.
    fn fits(keys: InOrder, bytes: usize, workers: usize, apart: bool) !bool {
        var budget: ledger.SharedBudget = .{ .limit = bytes };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget, .maps_large = true };
        keys.run(.{ .allocator = charged.allocator(), .bytes = bytes }, workers, apart) catch |e| switch (e) {
            error.OutOfMemory => return false,
            else => return e,
        };
        try t.expectEqual(0, budget.used.load(.monotonic));
        return true;
    }

    fn run(keys: InOrder, lease: c.Lease, workers: usize, apart: bool) !void {
        const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &.{ fields[0], answers[0] }, .op = .{ .group = .{
            .keys = &.{.of(0)},
            .totals = &.{.{ .keep = .count }},
            .order = .any,
            .apart = if (apart) if (keys == .four) len / 4 else len else null,
            .size = .{ .rows = len, .segments = segments },
        } } };
        const running = try group.start(step, &.{}, lease, workers, evaluator);
        defer running.deinit(running.ctx);
        var next: usize = 0;
        while (next < segments) : (next += workers) {
            var first: usize = 0;
            while (first < each) : (first += at_once) for (0..@min(workers, segments - next)) |n| {
                var ints: [at_once]i64 = undefined;
                for (&ints, (next + n) * each + first..) |*x, i| x.* = keys.of(i);
                const worker = running.worker(running.ctx, n);
                _ = try worker.tile(worker.ctx, .{
                    .columns = &.{.{ .data = .{ .int = &ints } }},
                    .len = at_once,
                    .segment = next + n,
                    .first = first,
                });
            };
        }
        const outcome = try finish(running, workers);
        const reader = try stored.open(outcome.sealed, lease, 1);
        defer reader.deinit();
        var rows_in_all: i64 = 0;
        var made: usize = 0;
        var n: usize = 0;
        while (try reader.segment(0, n)) : (n += 1) while (try reader.nextTile(0, .{})) |one| {
            const columns = one.offer.tile.columns;
            for (0..one.offer.tile.len) |i| rows_in_all += rows.value(columns[1], i).?.int;
            made += one.offer.tile.len;
        };
        try t.expectEqual(len, rows_in_all);
        try t.expectEqual(@as(usize, switch (keys) {
            .own => len,
            .four => len / 4,
            .late => (len / 4 * 3 + 999) / 1000 + len / 4,
            .twice => len / 2,
        }), made);
    }
};

test "where there is room for all rows by the hashes of their keys, there is room if they try to go by the row before" {
    for (std.enums.values(InOrder)) |keys| for ([_]usize{ 1, 4 }) |workers| {
        shapes.forget();
        var bytes: usize = 4 << 20;
        while (bytes < 64 << 20) : (bytes += bytes / 4) {
            const by_hash = try keys.fits(bytes, workers, false);
            const by_run = try keys.fits(bytes, workers, true);
            errdefer std.debug.print("{t}, {d} workers, {d} bytes\n", .{ keys, workers, bytes });
            if (by_hash) try t.expect(by_run);
        }
        try t.expect(shapes.rowsBy(.group_by_run) > 0);
    };
}

/// Every eighth key passes. Of another eighth nobody knows, so those don't.
const some_keys: c.Evaluator = .{ .ctx = "", .evaluate = struct {
    fn evaluate(ctx: *const anyopaque, id: c.ProgramId, input: c.Tile, lease: c.Lease) !c.Column {
        if (id != asks) return evaluator.evaluate(ctx, id, input, lease);
        const yes = try lease.allocator.alloc(bool, input.len);
        const valid = try lease.allocator.alloc(u64, (input.len + 63) / 64);
        @memset(valid, 0);
        for (yes, 0..) |*y, i| {
            const key = rows.value(input.columns[0], i).?.int;
            y.* = @mod(key, 4) == 0;
            if (@mod(key, 8) != 4) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        }
        return .{ .valid = valid, .data = .{ .boolean = yes } };
    }
}.evaluate };
const asks: c.ProgramId = .of(99);

test "groups that nobody wants go at the end of a run, unless a later row group can have more of their rows" {
    const len = 1 << 16;
    const segments = 16;
    const each = len / segments;
    const at_once = 1024;
    // The last row group has its own keys, or those of the first one, whatever the footers say. If they aren't sorted, its
    // rows go by their hashes, and still have to prove that they belong to no group that has gone.
    for ([_]enum { own, again, again_unsorted }{ .own, .again, .again_unsorted }) |last| {
        for ([_]usize{ 1, 3 }) |workers| {
            errdefer std.debug.print("{t}, {d} workers\n", .{ last, workers });
            const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &.{ fields[0], answers[0] }, .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .count }},
                .order = .any,
                .apart = len / 3 + 1,
                .having = asks,
                .size = .{ .rows = len, .segments = segments },
            } } };
            const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
            shapes.forget();
            const running = try group.startWith(step, &.{}, lease, workers, some_keys, .{
                .own = 16 << 10,
                .lists = waitingLists(32, 1 << 30),
                .all = .{ .waiting = 0, .as_groups = 1 << 30 },
                .cache = 1 << 20,
                .look = 512,
            });
            defer running.deinit(running.ctx);
            for (0..segments) |segment| for (0..each / at_once) |n| {
                var ints: [at_once]i64 = undefined;
                const is_last = segment == segments - 1;
                const from = if (last != .own and is_last) 0 else segment;
                for (&ints, from * each + n * at_once..) |*x, i| x.* = @intCast(i / 3);
                if (last == .again_unsorted and is_last) std.mem.reverse(i64, &ints);
                const worker = running.worker(running.ctx, segment % workers);
                _ = try worker.tile(worker.ctx, .{
                    .columns = &.{.{ .data = .{ .int = &ints } }},
                    .len = at_once,
                    .segment = segment,
                    .first = n * at_once,
                });
            };
            var not_proven = false;
            var more = true;
            while (more) {
                more = false;
                for (0..workers) |n| {
                    const worker = running.worker(running.ctx, n);
                    switch (try worker.drain(worker.ctx)) {
                        .again => more = true,
                        .not_proven => not_proven = true,
                        .done => {},
                    }
                }
                if (not_proven) break;
            }
            try t.expect(shapes.rowsBy(.group_left_out) > 0);
            try t.expectEqual(last == .again_unsorted, shapes.rowsBy(.group_by_run) < len);
            try t.expectEqual(last != .own, not_proven);
            if (last != .own) continue;
            const outcome = try running.seal(running.ctx);
            const reader = try stored.open(outcome.sealed, lease, 1);
            defer reader.deinit();
            var wanted: usize = 0;
            var found: usize = 0;
            var n: usize = 0;
            while (try reader.segment(0, n)) : (n += 1) while (try reader.nextTile(0, .{})) |one| {
                const columns = one.offer.tile.columns;
                for (0..one.offer.tile.len) |i| {
                    const key = rows.value(columns[0], i).?.int;
                    found += 1;
                    wanted += @intFromBool(@mod(key, 8) == 0);
                    try t.expectEqual(@min(3, len - 3 * key), rows.value(columns[1], i).?.int);
                }
            };
            const all = (len + 2) / 3;
            try t.expectEqual((all + 7) / 8, wanted);
            try t.expect(found < all);
        }
    }
}

/// The same input, and calls that take each value of a group once. As many as `totals`, so that `Model` has room.
const distinct_totals: *const [totals.len]c.Total = &.{
    .{ .keep = .count, .arg = v, .distinct = .int },
    .{ .keep = .int, .arg = v, .distinct = .int },
    .{ .keep = .count, .arg = s, .distinct = .bytes },
    .{ .keep = .count, .arg = d, .distinct = .double },
    .{ .keep = .count, .arg = .of(3), .distinct = .wide },
    .{ .keep = .count, .arg = v, .filter = f, .distinct = .int },
    .{ .keep = .count },
};
/// Only integers have bits, so here all DISTINCT values can.
const near_totals: *const [totals.len]c.Total = &.{
    .{ .keep = .count, .arg = v, .distinct = .int },
    .{ .keep = .int, .arg = v, .distinct = .int },
    .{ .keep = .count },
    .{ .keep = .count },
    .{ .keep = .count },
    .{ .keep = .count, .arg = v, .filter = f, .distinct = .int },
    .{ .keep = .count },
};
const distinct_answers: *const [totals.len]c.Field = &.{
    .{ .name = "nv", .meaning = .int64 },
    .{ .name = "sv", .meaning = .int128, .nullable = true },
    .{ .name = "ns", .meaning = .int64 },
    .{ .name = "nd", .meaning = .int64 },
    .{ .name = "nw", .meaning = .int64 },
    .{ .name = "nf", .meaning = .int64 },
    .{ .name = "n", .meaning = .int64 },
};

fn distinctStep(a: A, input: Input, order: c.GroupPlan.Order, values_wait: bool) !c.Step {
    var step = try stepOf(a, input, order, totals.len);
    @memcpy(@constCast(step.schema[input.keys.len..]), distinct_answers);
    step.op.group.totals = distinct_totals;
    step.op.group.values_wait = if (values_wait) .always else .no;
    return step;
}

/// What those come to: for a DISTINCT call each value in words is remembered with its key, and counts when it is new.
fn distinctModel(a: A, input: Input, whole: c.Tile, called: *const [totals.len]c.Total) !Model {
    var m: Model = .{};
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    for (0..whole.len) |i| {
        if (!c.isSet(whole.keep, i)) continue;
        const name = try nameOf(a, input.keys, whole.columns, i);
        const got = try m.groups.getOrPut(a, name);
        if (!got.found_existing) {
            got.value_ptr.* = .{ .row = i, .values = @splat(.{ .int = 0 }) };
            got.value_ptr.values[1] = null;
        }
        const own = &got.value_ptr.values;
        const passes = if (rows.value(whole.columns[8], i)) |b| b.boolean else false;
        for (called, own, 0..) |total, *to, which| {
            const arg = total.arg orelse {
                to.*.?.int += 1;
                continue;
            };
            if (total.filter != null and !passes) continue;
            const x = rows.value(whole.columns[arg.index()], i) orelse continue;
            const pair = try std.fmt.allocPrint(a, "{d}{s}{s}", .{ which, name, try nameOf(a, &.{arg.index()}, whole.columns, i) });
            if (total.distinct != null and (try seen.getOrPut(a, pair)).found_existing) continue;
            if (which == 1) {
                const sum = if (to.*) |y| y.wide else 0;
                to.* = .{ .wide = sum + x.int };
            } else to.*.?.int += 1;
        }
    }
    return m;
}

test "the values of a DISTINCT are the same if they wait with their rows, go to sets, or do both" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (inputs ++ [_]Input{
        // Few groups with many rows, one of them with more than all others.
        .{ .keys = &.{0}, .different = 3, .nulls = true },
        .{ .keys = &.{ 1, 0 }, .different = 40, .same = 7, .codes = true, .nulls = true, .filtered = true },
    }, 0..) |input, which| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const whole = try input.tile(a);
        const m = try distinctModel(a, input, whole, distinct_totals);
        for ([_]usize{ 1, 3 }) |workers| for ([_]c.GroupPlan.Order{ .appearance, .told, .any }) |order| {
            for ([_]bool{ false, true }) |wait| for ([_]usize{ 0, 24 << 10, 1 << 30 }) |waiting| {
                errdefer std.debug.print("input {d}, {d} workers, {t}, {d} bytes wait if they do: {}\n", .{
                    which, workers, order, waiting, wait,
                });
                const step = try distinctStep(a, input, order, wait);
                const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
                shapes.forget();
                const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
                    .own = 16 << 10,
                    .lists = if (waiting == 0) null else waitingLists(32, waiting),
                    // The table for the values of a range begins with fewer places than most need.
                    .cache = 32 << 10,
                    .look = 512,
                });
                defer running.deinit(running.ctx);
                const outcome = try feed(running, a, whole, workers, zero);
                try compare(a, outcome.sealed, input, whole, &m, totals.len, order, zero);
                const in_lists = wait and waiting > 0;
                const fits = in_lists and waiting == 1 << 30;
                try t.expectEqual(in_lists, shapes.rowsBy(.group_waits) > 0);
                try t.expectEqual(in_lists and !fits, shapes.rowsBy(.group_gives_rows) > 0);
                try t.expectEqual(fits, shapes.rowsBy(.distinct_waited) > 0);
                if (fits) try t.expectEqual(0, shapes.rowsBy(.distinct_shared));
                if (fits) try t.expectEqual(order != .appearance, shapes.rowsBy(.group_share_read) > 0);
            };
        };
    }
}

test "the values of a group with most rows are shared out, whatever they are" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const Case = struct { arg: c.ProgramId, lane: c.Lane };
    for ([_]Case{
        .{ .arg = v, .lane = .int },
        .{ .arg = d, .lane = .double },
        .{ .arg = s, .lane = .bytes },
        .{ .arg = .of(3), .lane = .wide },
        .{ .arg = .of(4), .lane = .boolean },
    }) |case| for ([_]Input{
        .{ .keys = &.{0}, .different = 300, .same = 7 },
        .{ .keys = &.{ 1, 0 }, .different = 300, .same = 6, .nulls = true, .codes = true, .filtered = true },
        // Nobody has more than others.
        .{ .keys = &.{0}, .different = 3000 },
    }) |input| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const whole = try input.tile(a);
        // What stands beside the DISTINCT call is counted with its row.
        const called: *const [totals.len]c.Total = &.{
            .{ .keep = .count, .arg = case.arg, .distinct = case.lane },
            .{ .keep = .int, .arg = v },
            .{ .keep = .count, .arg = v },
            .{ .keep = .count, .arg = s },
            .{ .keep = .count },
            .{ .keep = .count, .arg = v, .filter = f },
            .{ .keep = .count },
        };
        const m = try distinctModel(a, input, whole, called);
        for ([_]usize{ 1, 2, 3, 8 }) |workers| for ([_]c.GroupPlan.Order{ .appearance, .told, .any }) |order| {
            for ([_]c.GroupPlan.Wait{ .always, .unless_uneven }) |wait| for ([_]usize{ 256 << 10, 16 << 20 }) |memory| {
                // Without room for the rows twice it would give up, and there is no other way here.
                if (wait == .unless_uneven and memory < 16 << 20) continue;
                errdefer std.debug.print("{t}, {d} the same, {d} workers, {t}, {t}, {d} bytes\n", .{
                    case.lane, input.same, workers, order, wait, memory,
                });
                var step = try distinctStep(a, input, order, true);
                step.op.group.totals = called;
                step.op.group.values_wait = wait;
                step.op.group.size = .{ .rows = Input.len, .segments = 8 };
                shapes.forget();
                const lease: c.Lease = .{ .allocator = t.allocator, .bytes = memory };
                const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
                    .own = 16 << 10,
                    .lists = waitingLists(32, 1 << 30),
                    .cache = 32 << 10,
                    .look = 512,
                });
                defer running.deinit(running.ctx);
                const outcome = try feed(running, a, whole, workers, zero);
                try compare(a, outcome.sealed, input, whole, &m, totals.len, order, zero);
                const spreads = workers > 1 and input.same > 0 and memory == 16 << 20;
                try t.expectEqual(spreads, shapes.rowsBy(.group_spread) > 0);
            };
        };
    };
}

test "a DISTINCT gives up for one large group only once its rows say that not all of them can wait" {
    const len = 1 << 17;
    const workers = 2;
    const schema = &.{ fields[0], answers[0] };
    const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .group = .{
        .keys = &.{.of(0)},
        .totals = &.{.{ .keep = .count, .arg = .of(1), .distinct = .int }},
        .order = .any,
        .values_wait = .unless_uneven,
        .size = .{ .rows = len, .segments = 1 },
    } } };
    // All rows take about 1.5 MiB for each worker.
    for ([_]usize{ 256 << 10, 1 << 30 }, [_]bool{ true, false }) |waiting, gives_up| {
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
        shapes.forget();
        const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
            .own = 16 << 10,
            .lists = waitingLists(32, waiting),
            .all = .{ .waiting = 512 << 10, .as_groups = 1 << 30 },
            .cache = 32 << 10,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const gave_up = for (0..len / per_tile) |n| {
            var keys: [per_tile]i64 = @splat(7);
            var values: [per_tile]i64 = undefined;
            for (&values, n * per_tile..) |*x, i| x.* = @intCast(i);
            const worker = running.worker(running.ctx, n % workers);
            const reply = try worker.tile(worker.ctx, .{
                .columns = &.{ .{ .data = .{ .int = &keys } }, .{ .data = .{ .int = &values } } },
                .len = per_tile,
                .segment = 0,
                .first = n * per_tile,
            });
            if (reply.flow == .not_proven) break true;
        } else false;
        try t.expectEqual(gives_up, gave_up);
        if (gave_up) continue;
        _ = try finish(running, workers);
        try t.expect(shapes.rowsBy(.group_spread) > 0);
    }
}

test "all rows wait if the input says that they fit, and if that isn't so the answer is the same" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const Said = struct { rows: ?u64, most: usize, wait: bool, give: bool };
    for ([_]Input{
        .{ .keys = &.{0}, .different = 1 << 30 },
        .{ .keys = &.{ 1, 3 }, .different = 1 << 30, .nulls = true, .filtered = true },
    }) |input| for ([_]Said{
        .{ .rows = Input.len, .most = 64 << 20, .wait = true, .give = false },
        // There is no room for all of them.
        .{ .rows = Input.len, .most = 32 << 10, .wait = false, .give = true },
        .{ .rows = std.math.maxInt(u64), .most = 64 << 20, .wait = false, .give = true },
        .{ .rows = null, .most = 64 << 20, .wait = false, .give = true },
        // Far more come than the file says.
        .{ .rows = Input.len / 50, .most = 64 << 10, .wait = true, .give = true },
    }) |said| for ([_]usize{ 1, 3 }) |workers| for ([_]c.GroupPlan.Order{ .appearance, .told, .any }) |order| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        errdefer std.debug.print("{any}, {d} workers, {t}\n", .{ said, workers, order });
        const whole = try input.tile(a);
        var step = try stepOf(a, input, order, totals.len);
        if (said.rows) |n| step.op.group.size = .{ .rows = n, .segments = 1 };
        shapes.forget();
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
        const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
            .own = 16 << 10,
            .lists = waitingLists(32, 24 << 10),
            .all = .{ .waiting = said.most, .as_groups = 1 << 30 },
            .cache = 1 << 20,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, workers, zero);
        try compare(a, outcome.sealed, input, whole, &try .of(a, input, whole), totals.len, order, zero);
        try t.expectEqual(said.wait, shapes.rowsBy(.group_all_wait) > 0);
        try t.expectEqual(said.give, shapes.rowsBy(.group_gives_rows) > 0);
        try t.expectEqual(order != .appearance and !said.give, shapes.rowsBy(.group_share_read) > 0);
    };
}

/// Notes the most bytes that were asked for at once.
const Largest = struct {
    of: A,
    bytes: usize = 0,

    fn allocator(own: *Largest) A {
        return .{ .ptr = own, .vtable = &.{ .alloc = alloc, .resize = A.noResize, .remap = A.noRemap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const own: *Largest = @ptrCast(@alignCast(ctx));
        own.bytes = @max(own.bytes, len);
        return own.of.rawAlloc(len, alignment, ret);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const own: *Largest = @ptrCast(@alignCast(ctx));
        own.of.rawFree(memory, alignment, ret);
    }
};

test "all groups in a share's first range: no room is taken for as many in each of the others" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const lists = 32;
    const input: Input = .{ .keys = &.{0}, .different = 1 << 30 };
    const whole = try input.tile(a);
    // Keys whose hashes all belong to the first list.
    var next: i64 = 0;
    for (@constCast(whole.columns[0].data.int)) |*key| while (true) {
        next += 1;
        key.* = next;
        var hash: [1]u64 = undefined;
        const one: c.Column = .{ .data = .{ .int = key[0..1] } };
        rows.hash(.{ .columns = &.{one} }, rows.Lanes.of(&.{0}).indices(), .equal, &hash, null);
        if (@clz(hash[0]) >= std.math.log2_int(usize, lists)) break;
    };
    const step = try stepOf(a, input, .appearance, totals.len);
    var largest: Largest = .{ .of = t.allocator };
    const lease: c.Lease = .{ .allocator = largest.allocator(), .bytes = 1 << 30 };
    const running = try group.startWith(step, &.{}, lease, 1, evaluator, .{
        .own = 16 << 10,
        .lists = waitingLists(lists, 1 << 30),
        .cache = 1 << 20,
        .look = 512,
    });
    defer running.deinit(running.ctx);
    const outcome = try feed(running, a, whole, 1, zero);
    try compare(a, outcome.sealed, input, whole, &try .of(a, input, whole), totals.len, .appearance, zero);
    // A record takes fewer than 40 words, and there are no more groups than rows.
    try t.expect(largest.bytes < Input.len * 40 * @sizeOf(u64));
}

test "the values of a DISTINCT are the same if they have a bit each, wait, go to sets, or do two of these" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const Said = struct { lo: i64, hi: i64, bits: bool };
    const Way = struct { own: usize, waiting: usize = 0, all_kinds: bool = false };
    for ([_]Input{
        .{ .keys = &.{0}, .different = 3, .nulls = true },
        // There is no room for the bits of all these groups.
        .{ .keys = &.{0}, .different = 300, .same = 3, .nulls = true, .filtered = true },
        .{ .keys = &.{ 1, 0 }, .different = 40, .same = 7, .codes = true },
    }, 0..) |input, which| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const whole = try input.tile(a);
        const all_kinds = try distinctModel(a, input, whole, distinct_totals);
        const near = try distinctModel(a, input, whole, near_totals);
        for ([_]Said{
            .{ .lo = -1000, .hi = 1000, .bits = true },
            // The footers know less than all values.
            .{ .lo = -200, .hi = 100, .bits = true },
            .{ .lo = 1000, .hi = 1000, .bits = true },
            .{ .lo = 5000, .hi = 6000, .bits = false },
            .{ .lo = std.math.minInt(i64), .hi = std.math.maxInt(i64), .bits = false },
            .{ .lo = 7, .hi = -7, .bits = false },
        }) |said| for ([_]usize{ 1, 3 }) |workers| for ([_]c.GroupPlan.Order{ .appearance, .any }) |order| {
            for ([_]Way{
                .{ .own = 1 << 20 },
                // With so little a worker hands its groups over soon, and the next rows go to the shares.
                .{ .own = 2 << 10 },
                // A worker has only the groups with most rows, and the others wait: until all are there, or not so long.
                .{ .own = 1 << 20, .waiting = 1 << 30 },
                .{ .own = 1 << 20, .waiting = 24 << 10 },
                // Where one call's values can't have bits all rows wait.
                .{ .own = 1 << 20, .waiting = 1 << 30, .all_kinds = true },
            }) |way| {
                const waits = way.waiting > 0;
                const called = if (way.all_kinds or !waits) distinct_totals else near_totals;
                errdefer std.debug.print("input {d}, {d} to {d}, {d} workers, {t}, {any}\n", .{
                    which, said.lo, said.hi, workers, order, way,
                });
                var step = try distinctStep(a, input, order, waits);
                step.op.group.totals = called;
                const within = try a.alloc(?c.KeysPlan.Span, totals.len);
                for (within, called) |*of, total| of.* = if (total.distinct == .int) .{ .lo = said.lo, .hi = said.hi } else null;
                step.op.group.values_within = within;
                step.op.group.size = .{ .rows = Input.len, .segments = 1 };
                shapes.forget();
                const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 16 << 20 }, workers, evaluator, .{
                    .own = way.own,
                    .lists = if (waits) waitingLists(32, way.waiting) else null,
                    .cache = 32 << 10,
                    .look = 512,
                });
                defer running.deinit(running.ctx);
                const outcome = try feed(running, a, whole, workers, zero);
                try compare(a, outcome.sealed, input, whole, if (called == near_totals) &near else &all_kinds, totals.len, order, zero);
                const shared = shapes.rowsBy(.distinct_bits_shared);
                const bits = shapes.rowsBy(.distinct_bits) + shared;
                // Only workers that keep their groups to the end share the words of these, and only if they are many.
                if (waits or workers == 1) try t.expectEqual(0, shared);
                if (!waits and workers > 1 and which == 1 and said.lo == -1000 and way.own == 1 << 20) try t.expect(shared > 0);
                if (way.all_kinds) {
                    try t.expectEqual(0, bits);
                } else if (waits) {
                    // Seven rows in ten have the same key in the last input, and every third one in the first.
                    if (!said.bits or said.hi == said.lo) continue;
                    if (which != 1) try t.expect(bits > 0);
                } else {
                    // A worker that hands over early may not have had a value with a bit.
                    if (!said.bits or way.own == 1 << 20) try t.expectEqual(said.bits, bits > 0);
                    if (said.hi == 100 and workers > 1) try t.expect(shapes.rowsBy(.distinct_shared) > 0);
                }
            }
        };
    }
}

test "a worker's own bits are still there once it shares them, even if there is no more room for new ones" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input: Input = .{ .keys = &.{0}, .different = 1 << 30, .nulls = true };
    const whole = try input.tile(a);
    // `feed` gives the last worker its segments first. When the first one begins, the others have used up the room. It has
    // twenty groups that nobody else has, and later on as many as they have.
    const ints: []i64 = @constCast(whole.columns[0].data.int);
    for (ints, 0..) |*key, i| key.* = if (i < per_segment) 1_000_000 + @mod(key.*, 20) else @mod(key.*, 2000);
    var step = try distinctStep(a, input, .any, false);
    step.op.group.totals = near_totals;
    const within = try a.alloc(?c.KeysPlan.Span, totals.len);
    for (within, near_totals) |*of, total| of.* = if (total.distinct == .int) .{ .lo = -1000, .hi = 1000 } else null;
    step.op.group.values_within = within;
    step.op.group.size = .{ .rows = Input.len, .segments = 1 };
    shapes.forget();
    const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 16 << 20 }, 3, evaluator, .{
        .own = 1 << 20,
        .lists = null,
        .cache = 32 << 10,
        .look = 512,
    });
    defer running.deinit(running.ctx);
    const outcome = try feed(running, a, whole, 3, zero);
    try compare(a, outcome.sealed, input, whole, &try distinctModel(a, input, whole, near_totals), totals.len, .any, zero);
    for ([_]shapes.Path{ .distinct_bits, .distinct_bits_shared, .distinct_shared }) |path| try t.expect(shapes.rowsBy(path) > 0);
}

test "values that all wait aren't counted as ones in a set" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const input: Input = .{ .keys = &.{0}, .different = 1 << 30 };
    // There is room for the groups that the rows could be, and in the second case for half of them. The sets have none.
    for ([_]bool{ true, false }) |wait| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        errdefer std.debug.print("room for all: {}\n", .{wait});
        const whole = try input.tile(a);
        var step = try distinctStep(a, input, .any, true);
        step.op.group.size = .{ .rows = Input.len, .segments = 1 };
        const plan = step.op.group;
        const layout: groups.Layout = try .init(a, step.schema[0..input.keys.len], plan.totals, plan.answers, false);
        // What `allFit` asks for, with a third to spare.
        const as_groups = Input.len * layout.mostBytes() * 3 / 2 + 1024;
        shapes.forget();
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1, evaluator, .{
            .own = 16 << 10,
            .lists = waitingLists(32, 24 << 10),
            .all = .{ .waiting = 64 << 20, .as_groups = if (wait) as_groups else as_groups / 2 },
            .cache = 1 << 20,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, 1, zero);
        try compare(a, outcome.sealed, input, whole, &try distinctModel(a, input, whole, distinct_totals), totals.len, .any, zero);
        try t.expectEqual(wait, shapes.rowsBy(.distinct_waited) > 0);
        try t.expectEqual(!wait, shapes.rowsBy(.group_gives_rows) > 0);
    }
}

test "rows with the values of a DISTINCT may take half of the memory, and their groups the other half" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const memory = 4 << 20;
    for ([_]struct { usize, bool }{ .{ 10, true }, .{ 13, false } }) |case| {
        const tenths, const wait = case;
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        errdefer std.debug.print("{d} tenths of what fits\n", .{tenths});
        const input: Input = .{ .keys = &.{0}, .different = 1 << 30 };
        const whole = try input.tile(a);
        var step = try distinctStep(a, input, .any, true);
        const plan = &step.op.group;
        const layout: groups.Layout = try .init(a, step.schema[0..input.keys.len], plan.totals, plan.answers, false);
        const form: lists_of.Form = try .init(a, &layout, plan.totals);
        // `allFit` wants a third to spare. A little less, since the last chunk of each list isn't full.
        const each = @max(form.words.get(.nothing) * @sizeOf(u64), layout.mostBytes());
        const fits = memory / 2 / 3 * 2 / each * 8 / 10;
        plan.size = .{ .rows = fits * tenths / 10, .segments = 1 };
        shapes.forget();
        const running = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = memory }, 1, evaluator);
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, 1, zero);
        try compare(a, outcome.sealed, input, whole, &try distinctModel(a, input, whole, distinct_totals), totals.len, .any, zero);
        try t.expect(shapes.rowsBy(if (wait) .group_all_wait else .group_gives_rows) > 0);
        try t.expectEqual(wait, shapes.rowsBy(.group_gives_rows) == 0);
    }
}

test "rows with DISTINCT values wait if there is room for the groups that their keys make, and not for one each" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const Keys = enum { few, all, few_then_all };
    for ([_]Keys{ .few, .all, .few_then_all }) |keys| for ([_]usize{ 1, 3 }) |workers| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        errdefer std.debug.print("{t} keys, {d} workers\n", .{ keys, workers });
        const input: Input = .{ .keys = &.{0}, .different = 1 << 30 };
        const whole = try input.tile(a);
        const ints: []i64 = @constCast(whole.columns[0].data.int);
        const same = switch (keys) {
            .few => whole.len,
            .all => 0,
            .few_then_all => whole.len / 3,
        };
        for (ints[0..same]) |*key| key.* = @mod(key.*, 30);
        var step = try distinctStep(a, input, .any, true);
        step.op.group.size = .{ .rows = Input.len, .segments = 1 };
        const layout: groups.Layout = try .init(a, step.schema[0..1], step.op.group.totals, step.op.group.answers, false);
        shapes.forget();
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator, .{
            .own = 16 << 10,
            .lists = waitingLists(32, 24 << 10),
            // Room for a third of the groups that all rows could be.
            .all = .{ .waiting = 64 << 20, .as_groups = Input.len * layout.mostBytes() / 3 / workers },
            .cache = 1 << 20,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, workers, zero);
        try compare(a, outcome.sealed, input, whole, &try distinctModel(a, input, whole, distinct_totals), totals.len, .any, zero);
        // With other keys later on it had better see that in time.
        try t.expectEqual(keys == .few, shapes.rowsBy(.group_gives_rows) == 0);
    };
}

test "whether all rows can wait doesn't go by the nearly empty lists of workers that are behind" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const workers = 8;
    const len = 40;
    const input: Input = .{ .keys = &.{0}, .different = 1 << 30 };
    for ([_]bool{ true, false }) |fits| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        errdefer std.debug.print("fits: {}\n", .{fits});
        const whole = try input.tile(a);
        // The hash, the key and one value for each row.
        const count = 3;
        const all = Input.len * 3 * @sizeOf(u64);
        var step = try stepOf(a, input, .any, count);
        step.op.group.size = .{ .rows = Input.len, .segments = 1 };
        shapes.forget();
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator, .{
            .own = 1 << 10,
            .lists = waitingLists(32, 64 << 10),
            // With a third to spare, and with chunks that aren't quite full in the end either.
            .all = .{ .waiting = if (fits) all * 7 / 2 / workers else all / workers, .as_groups = 1 << 30 },
            .cache = 64 << 10,
            .look = 16,
        });
        defer running.deinit(running.ctx);
        // Each has two tiles, and one of them all the others.
        var from: usize = 0;
        while (from < whole.len) : (from += len) {
            const n = from / len;
            const worker = running.worker(running.ctx, if (n < 2 * workers) n % workers else 0);
            const some = try cut(a, whole, from, @min(len, whole.len - from), from / per_segment, from % per_segment);
            _ = try worker.tile(worker.ctx, some);
        }
        const outcome = try finish(running, workers);
        try compare(a, outcome.sealed, input, whole, &try .of(a, input, whole), count, .any, zero);
        try t.expectEqual(fits, shapes.rowsBy(.group_all_wait) > 0);
    }
}

test "a worker's groups go beyond its cache only if the rows so far say that they will be few enough" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // All of 3800 fit too. When their slots have just grown, they take half as much again for each group as in the end.
    // But to have them all is worth it only with enough rows for each.
    for ([_]struct { u32, usize, usize, ?u64, usize }{
        .{ 1 << 30, 64 << 10, 4 << 10, null, 512 },
        .{ 1 << 30, 64 << 10, 4 << 10, 1 << 40, 512 },
        .{ 20_000, 64 << 10, 4 << 10, null, 512 },
        .{ 800, 64 << 10, 4 << 10, null, 0 },
        .{ 3800, 98 << 10, 60 << 10, 3800 * 20, 0 },
        .{ 3800, 98 << 10, 60 << 10, 3800 * 5, 3000 },
        .{ 3800, 98 << 10, 60 << 10, null, 3000 },
    }) |case| {
        const different, const most, const cache, const in_all, const before = case;
        errdefer std.debug.print("{d} different keys in {?d} rows\n", .{ different, in_all });
        const input: Input = .{ .keys = &.{0}, .different = different };
        const whole = try input.tile(a);
        var step = try stepOf(a, input, .any, 1);
        if (in_all) |all| step.op.group.size = .{ .rows = all, .segments = 8 };
        shapes.forget();
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
        const running = try group.startWith(step, &.{}, lease, 1, evaluator, .{
            .own = most,
            .lists = waitingLists(32, 1 << 30),
            .cache = cache,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, 1, zero);
        try compare(a, outcome.sealed, input, whole, &try .of(a, input, whole), 1, .any, zero);
        const own = shapes.rowsBy(.group_begins_lists);
        if (before > 0) try t.expect(own > 0 and own < before) else try t.expectEqual(0, own);
    }
}

test "rows may stand anywhere in the input, however far that is" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const most = std.math.maxInt(u64);
    // Those that begin right before one more bit is needed get to where it is, in the middle of a tile too.
    const starts = [_]c.Position{
        .{ .segment = (1 << 24) - 1, .row = 0 },
        .{ .segment = 1 << 24, .row = 1 << 40 },
        .{ .segment = 3, .row = (1 << 40) - 500 },
        .{ .segment = most - 8, .row = most - per_segment },
    };
    for ([_]Input{
        .{ .keys = &.{0}, .different = 5000 },
        .{ .keys = &.{ 1, 0 }, .different = 3000, .nulls = true, .filtered = true },
        .{ .keys = &.{0}, .different = 1800, .close = true, .nulls = true },
    }) |input| {
        var whole = try input.tile(a);
        whole.len = 3 * per_segment - 100;
        const m: Model = try .of(a, input, whole);
        for (starts) |start| for ([_]c.GroupPlan.Order{ .appearance, .told }) |order| for ([_]usize{ 1, 3 }) |workers| {
            for ([_]usize{ 0, 24 << 10, 1 << 30 }) |waiting| {
                errdefer std.debug.print("from {any}, {t}, {d} workers, {d} bytes wait\n", .{
                    start, order, workers, waiting,
                });
                shapes.forget();
                const step = try stepOf(a, input, order, totals.len);
                const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
                const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
                    .own = 16 << 10,
                    .lists = if (waiting == 0) null else waitingLists(32, waiting),
                    .cache = 1 << 20,
                    .look = 512,
                });
                defer running.deinit(running.ctx);
                const outcome = try feed(running, a, whole, workers, start);
                try compare(a, outcome.sealed, input, whole, &m, totals.len, order, start);
                try t.expectEqual(waiting > 0, shapes.rowsBy(.group_waits) > 0);
            }
        };
    }
}

test "a long text that all rows of a block have is neither copied for each of them nor counted as nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input: Input = .{ .keys = &.{0}, .different = 1 << 30 };
    const whole = try input.tile(a);
    const long = try a.alloc(u8, 4 << 20);
    @memset(long, 'z');
    const ints = try a.dupe(i64, whole.columns[0].data.int);
    const texts = try a.dupe(c.Text, whole.columns[7].data.bytes);
    const some = 4 * rows.block;
    @memset(ints[some..][0..rows.block], -1);
    const codes = try a.alloc(u32, Input.len);
    for (codes, 0..) |*code, i| code.* = @intCast(if (i -% some < rows.block) some else i);
    // One is stored once, under its code, and so many of it are 4 GB: with 32 bits for a size that is 0. Of the other
    // one there are 256 MB, more than there is memory.
    for ([_]bool{ true, false }) |by_code| {
        @memset(texts[some..][0..rows.block], if (by_code) long else long[0 .. 256 << 10]);
        const columns = try a.dupe(c.Column, whole.columns);
        columns[0] = .{ .data = .{ .int = ints } };
        columns[7] = .{ .data = if (by_code) .{ .dictionary = .{
            .codes = codes,
            .values = .{ .bytes = texts },
            .id = 1,
        } } else .{ .bytes = texts } };
        const tile: c.Tile = .{ .columns = columns, .len = Input.len, .segment = 0 };
        const m: Model = try .of(a, input, tile);
        for ([_]usize{ 1, 3 }) |workers| {
            if (by_code and workers == 1) continue; // one of the two is enough: comparing 4 GB of text takes a while
            shapes.forget();
            var limited: std.heap.DebugAllocator(.{ .enable_memory_limit = true }) = .init;
            limited.requested_memory_limit = 32 << 20;
            defer std.debug.assert(limited.deinit() == .ok);
            const step = try stepOf(a, input, .told, totals.len);
            const lease: c.Lease = .{ .allocator = limited.allocator(), .bytes = 1 << 20 };
            const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
                .own = 16 << 10,
                .lists = waitingLists(32, 16 << 20),
                .as_groups = 1 << 30,
                .cache = 1 << 20,
            });
            defer running.deinit(running.ctx);
            const worker = running.worker(running.ctx, 0);
            _ = try worker.tile(worker.ctx, tile);
            const outcome = try finish(running, workers);
            try compare(a, outcome.sealed, input, tile, &m, totals.len, .told, zero);
            try t.expect(shapes.rowsBy(.group_waits) > rows.block);
            try t.expect(shapes.rowsBy(.group_gives_rows) > 0);
        }
    }
}

test "running out of memory while rows wait, or while shares are read, loses nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Once = struct {
        fn run(gpa: A, scratch: A, input: Input, from: c.Tile, order: c.GroupPlan.Order, waiting: usize, form: enum { totals, values, numbers }) !void {
            // Without those of texts, as with them no row goes by the one before it.
            const count: usize = if (input.sorted == null) totals.len else 4;
            const step = switch (form) {
                .totals => try stepOf(scratch, input, order, count),
                .values => try distinctStep(scratch, input, order, true),
                .numbers => try numbersStep(scratch, input),
            };
            // With so little nobody keeps anything between two tiles. Else they would try to, and do without if that fails.
            const lease: c.Lease = .{ .allocator = gpa, .bytes = 1 << 10 };
            const running = try group.startWith(step, &.{}, lease, 2, evaluator, .{
                .own = 4 << 10,
                .lists = waitingLists(8, waiting),
                .all = .{ .waiting = 0, .as_groups = 1 << 30 },
                .cache = 1 << 20,
                .look = 64,
                .asides_together = waiting == 1 << 30,
            });
            defer running.deinit(running.ctx);
            if (form == .numbers) try running.expects.?(running.ctx, from.len);
            const outcome = try feed(running, scratch, from, 2, zero);
            const reader = try stored.open(outcome.sealed, lease, 1);
            defer reader.deinit();
            var n: usize = 0;
            while (try reader.segment(0, n)) : (n += 1) while (try reader.nextTile(0, .{})) |_| {};
        }
    };
    for ([_]Input{
        .{ .keys = &.{ 0, 1 }, .different = 1 << 30, .nulls = true },
        .{ .keys = &.{1}, .different = 300, .close = true },
        .{ .keys = &.{0}, .different = 0, .sorted = .all },
        .{ .keys = &.{0}, .different = 0, .sorted = .but_one },
    }) |input| {
        var whole = try input.tile(a);
        whole.len = 800;
        for ([_]c.GroupPlan.Order{ .appearance, .told, .any }) |order| for ([_]usize{ 8 << 10, 1 << 30 }) |waiting| {
            shapes.forget();
            try t.checkAllAllocationFailures(t.allocator, Once.run, .{ a, input, whole, order, waiting, .totals });
            try t.expectEqual(input.close, shapes.rowsBy(.group_sets_aside) > 0);
            try t.expectEqual(input.sorted != null, shapes.rowsBy(.group_by_run) > 0);
        };
        // The values of a DISTINCT wait too, until all are there or until they have to go to sets.
        whole.len = 400;
        for ([_]c.GroupPlan.Order{ .any, .appearance }, [_]usize{ 8 << 10, 1 << 30 }) |order, waiting| {
            shapes.forget();
            try t.checkAllAllocationFailures(t.allocator, Once.run, .{ a, input, whole, order, waiting, .values });
            try t.expectEqual(waiting == 1 << 30, shapes.rowsBy(.distinct_waited) > 0);
        }
    }
    const numbers: Input = .{ .keys = &.{5}, .different = 9, .nulls = true, .codes = true };
    var some = try numbers.tile(a);
    some.len = 400;
    shapes.forget();
    try t.checkAllAllocationFailures(t.allocator, Once.run, .{ a, numbers, some, .any, 8 << 10, .numbers });
    try t.expect(shapes.rowsBy(.group_by_number) > 0);
}

/// Groups that are nothing but numbers from -1000 to 1000, of which the footers know some.
fn numbersStep(a: A, input: Input) !c.Step {
    var step = try stepOf(a, input, .any, 0);
    step.op.group.numbers = .{ .span = .{ .lo = -900, .hi = 100 }, .rows = 100 };
    return step;
}

test "numbers that have a bit and those that the footers don't know of are each there once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]bool{ false, true }) |nulls| for ([_]bool{ false, true }) |codes| {
        const input: Input = .{ .keys = &.{5}, .different = 9, .nulls = nulls, .codes = codes };
        const whole = try input.tile(a);
        const m: Model = try .of(a, input, whole);
        for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ false, true }) |waits| for ([_]enum { bits, few, least }{ .bits, .few, .least }) |how| {
            errdefer std.debug.print("{} {} {d} {} {}\n", .{ nulls, codes, workers, waits, how });
            shapes.forget();
            const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20, .least = how == .least };
            // The others can wait for their shares, and whoever reads those makes them.
            const running = try group.startWith(try numbersStep(a, input), &.{}, lease, workers, evaluator, if (waits) .{
                .own = 512,
                .lists = waitingLists(32, 1 << 20),
                .all = .{ .waiting = 1 << 20, .as_groups = 1 << 30 },
                .cache = 1 << 10,
            } else null);
            defer running.deinit(running.ctx);
            try running.expects.?(running.ctx, if (how == .few) 99 else 100);
            const outcome = try feed(running, a, whole, workers, zero);
            try compare(a, outcome.sealed, input, whole, &m, 0, .any, zero);
            try t.expectEqual(how == .bits, shapes.rowsBy(.group_by_number) > 0);
            if (!waits) continue;
            try t.expect(shapes.rowsBy(.group_waits) > 0);
        };
    };
}

test "running out of memory while the values of a large group are shared out loses nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Some of the large group's rows have to bring another text, or they don't wait.
    const input: Input = .{ .keys = &.{0}, .different = 5000, .same = 7, .nulls = true };
    var whole = try input.tile(a);
    whole.len = 400;
    const Once = struct {
        fn run(gpa: A, scratch: A, from: c.Tile, arg: c.ProgramId, lane: c.Lane) !void {
            var step = try distinctStep(scratch, input, .any, true);
            const called = try scratch.alloc(c.Total, totals.len);
            @memset(called, .{ .keep = .count });
            called[0] = .{ .keep = .count, .arg = arg, .distinct = lane };
            called[1] = .{ .keep = .int, .arg = v };
            step.op.group.totals = called;
            step.op.group.size = .{ .rows = Input.len, .segments = 1 };
            const lease: c.Lease = .{ .allocator = gpa, .bytes = 2 << 20 };
            const running = try group.startWith(step, &.{}, lease, 2, evaluator, .{
                .own = 1 << 20,
                .lists = waitingLists(8, 1 << 30),
                // A list with more than 32 rows is long.
                .cache = 1 << 10,
                .look = 64,
            });
            defer running.deinit(running.ctx);
            _ = try feed(running, scratch, from, 2, zero);
        }
    };
    for ([_]c.ProgramId{ v, s }, [_]c.Lane{ .int, .bytes }) |arg, lane| {
        shapes.forget();
        try t.checkAllAllocationFailures(t.allocator, Once.run, .{ a, whole, arg, lane });
        try t.expect(shapes.rowsBy(.group_spread) > 0);
    }
}

test "running out of memory where values have bits loses nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input: Input = .{ .keys = &.{0}, .different = 12, .same = 4, .nulls = true };
    var whole = try input.tile(a);
    whole.len = 400;
    const Once = struct {
        fn run(gpa: A, scratch: A, from: c.Tile, own: usize, waits: bool, rows_said: usize) !void {
            var step = try distinctStep(scratch, input, .any, waits);
            if (waits) step.op.group.totals = near_totals;
            const within = try scratch.alloc(?c.KeysPlan.Span, totals.len);
            // Some values go to sets, or wait.
            for (within, step.op.group.totals) |*of, total| of.* = if (total.distinct == .int) .{ .lo = -500, .hi = 700 } else null;
            step.op.group.values_within = within;
            step.op.group.size = .{ .rows = rows_said, .segments = 1 };
            const lease: c.Lease = .{ .allocator = gpa, .bytes = 1 << 20 };
            const running = try group.startWith(step, &.{}, lease, 2, evaluator, .{
                .own = own,
                .lists = if (waits) waitingLists(8, 1 << 30) else null,
                .cache = 1 << 20,
                .look = 64,
            });
            defer running.deinit(running.ctx);
            _ = try feed(running, scratch, from, 2, zero);
        }
    };
    // With fewer rows there is less room for bits, so that the workers can't each have their own.
    for ([_]struct { usize, bool, usize, shapes.Path }{
        .{ 1 << 10, false, Input.len, .distinct_bits },
        .{ 1 << 20, false, Input.len, .distinct_bits },
        .{ 1 << 20, true, Input.len, .distinct_bits },
        .{ 1 << 20, false, 600, .distinct_bits_shared },
    }) |case| {
        const own, const waits, const rows_said, const bits = case;
        shapes.forget();
        try t.checkAllAllocationFailures(t.allocator, Once.run, .{ a, whole, own, waits, rows_said });
        try t.expect(shapes.rowsBy(bits) > 0);
    }
}

test "a sort takes groups in any order, and those that are equal stay as they appeared" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input: Input = .{ .keys = &.{0}, .different = 1500, .nulls = true };
    const whole = try input.tile(a);
    const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
    // By the count alone, of which there are few, or first by one that all groups have in common.
    const by_count: []const c.SortKey = &.{.{ .expr = .of(1), .direction = .desc, .nulls = .last }};
    for ([_]?usize{ 1, 3, 50, 700 }) |limit| for ([_]usize{ 1, 3 }) |workers| {
        var texts: [2][]const u8 = undefined;
        for (&texts, [_]c.GroupPlan.Order{ .appearance, .told }) |*text, order| {
            const step = try stepOf(a, input, order, 1);
            const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
                .own = 8 << 10,
                .lists = waitingLists(16, 1 << 30),
                .cache = 1 << 20,
            });
            defer running.deinit(running.ctx);
            const outcome = try feed(running, a, whole, workers, zero);
            const reader = try stored.open(outcome.sealed, lease, workers);
            defer reader.deinit();
            const sorted = try sort.start(.{ .relation = .of(1), .inputs = &.{}, .schema = step.schema, .op = .{
                .sort = .{ .keys = by_count, .limit = limit },
            } }, &.{}, lease, workers, evaluator);
            defer sorted.deinit(sorted.ctx);
            var n: usize = 0;
            while (try reader.segment(n % workers, n)) : (n += 1) while (try reader.nextTile(n % workers, .{})) |next| {
                var tile = next.offer.tile;
                tile.segment = n;
                const worker = sorted.worker(sorted.ctx, n % workers);
                _ = try worker.tile(worker.ctx, tile);
            };
            const answer = try sorted.seal(sorted.ctx);
            var out: std.Io.Writer.Allocating = .init(a);
            for (answer.sealed.rows.tiles) |tile| for (0..tile.len) |i| {
                try out.writer.print("{s}\n", .{try nameOf(a, &.{ 0, 1 }, tile.columns, i)});
            };
            text.* = out.written();
        }
        try t.expect(texts[0].len > 0);
        try t.expectEqualStrings(texts[0], texts[1]);
    };
}

test "only enough rows of numbers or short texts get more lists" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const Kind = enum { int_key, short_text, long_text, few_rows };
    for ([_]Kind{ .int_key, .short_text, .long_text, .few_rows }) |kind| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const input: Input = .{ .keys = if (kind == .int_key) &.{0} else &.{1}, .different = 2000 };
        var whole = try input.tile(a);
        if (kind == .long_text) {
            const long = try a.alloc(c.Text, Input.len);
            for (long, 0..) |*dst, i| {
                const buf = try a.alloc(u8, 120);
                @memset(buf, 'a');
                _ = std.fmt.bufPrint(buf[0..12], "k{d:0>11}", .{i % 2000}) catch unreachable;
                dst.* = buf;
            }
            const cols = try a.dupe(c.Column, whole.columns);
            cols[1] = .{ .data = .{ .bytes = long } };
            whole.columns = cols;
        }
        const m = try distinctModel(a, input, whole, near_totals);
        var step = try distinctStep(a, input, .any, true);
        step.op.group.totals = near_totals;
        step.op.group.values_wait = .unless_uneven;
        step.op.group.size = .{ .rows = if (kind == .few_rows) 512 else Input.len, .segments = 1 };
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 16 << 20 };
        const running = try group.startWith(step, &.{}, lease, 2, evaluator, .{
            .own = 4 << 10,
            .lists = waitingLists(16, 1 << 30),
            .narrow = waitingLists(64, 1 << 30),
            .cache = 4 << 10,
            .look = 64,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, 2, zero);
        try compare(a, outcome.sealed, input, whole, &m, totals.len, .any, zero);
        // With `values_wait`, `.any` order, and small cache, `sharesLeft` clamps to the chosen list share count.
        try t.expect(outcome.sealed == .shares);
        const expected: usize = if (kind == .long_text or kind == .few_rows) 16 else 64;
        try t.expectEqual(expected, outcome.sealed.shares.segments);
    }
}

test "frequent keys below a quarter keep their own bitmaps while DISTINCT values wait" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const Case = enum { ten_pct, five_by_three_pct, early_only, none };
    for ([_]Case{ .ten_pct, .five_by_three_pct, .early_only, .none }) |case| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const input: Input = .{ .keys = &.{0}, .different = 500 };
        const whole = try input.tile(a);
        const ints: []i64 = @constCast(whole.columns[0].data.int);
        for (ints, 0..) |*key, i| {
            key.* = switch (case) {
                .ten_pct => if (i % 10 == 0) 0 else 100 + @as(i64, @intCast(i % 500)),
                .five_by_three_pct => if (i % 100 < 15) @as(i64, @intCast((i % 100) / 3)) else 100 + @as(i64, @intCast(i % 500)),
                .early_only => if ((i < 3 * per_segment or i >= 6 * per_segment) and i % 10 == 0) 0 else 100 + @as(i64, @intCast(i % 500)),
                .none => 100 + @as(i64, @intCast(i % 500)),
            };
        }
        const m = try distinctModel(a, input, whole, near_totals);
        for ([_]usize{ 1, 3 }) |workers| {
            errdefer std.debug.print("case {t}, {d} workers\n", .{ case, workers });
            var step = try distinctStep(a, input, .any, true);
            step.op.group.totals = near_totals;
            const within = try a.alloc(?c.KeysPlan.Span, totals.len);
            for (within, near_totals) |*of, total| of.* = if (total.distinct == .int) .{ .lo = -1000, .hi = 1000 } else null;
            step.op.group.values_within = within;
            step.op.group.size = .{ .rows = Input.len, .segments = 1 };
            shapes.forget();
            const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 16 << 20 }, workers, evaluator, .{
                .own = 1 << 20,
                .lists = waitingLists(32, 1 << 30),
                .cache = 32 << 10,
                .look = 512,
            });
            defer running.deinit(running.ctx);
            const outcome = try feed(running, a, whole, workers, zero);
            try compare(a, outcome.sealed, input, whole, &m, totals.len, .any, zero);
            const found = shapes.rowsBy(.group_found_own);
            const bits = shapes.rowsBy(.distinct_bits);
            switch (case) {
                .ten_pct => {
                    try t.expectEqual(Input.len / 10, found);
                    try t.expect(bits > 0);
                },
                .five_by_three_pct => {
                    try t.expectEqual(Input.len * 15 / 100, found);
                    try t.expect(bits > 0);
                },
                .early_only => {
                    try t.expectEqual(3 * per_segment / 10, found);
                    try t.expect(bits > 0);
                },
                .none => {
                    try t.expectEqual(0, found);
                    try t.expectEqual(0, bits);
                },
            }
        }
    }
}

/// Each four rows have the same key and values, and no others have that key. No call has a filter, so repeats are dropped.
const repeating: Input = .{ .keys = &.{0}, .different = 1 << 30 };
const repeating_totals: *const [totals.len]c.Total = &.{
    .{ .keep = .count, .arg = v, .distinct = .int },
    .{ .keep = .int, .arg = v, .distinct = .int },
    .{ .keep = .count },
    .{ .keep = .count },
    .{ .keep = .count },
    .{ .keep = .count },
    .{ .keep = .count },
};

fn repeatingTile(a: A) !c.Tile {
    const whole = try repeating.tile(a);
    const keys: []i64 = @constCast(whole.columns[0].data.int);
    const values: []i64 = @constCast(whole.columns[5].data.int);
    for (keys, values, 0..) |*key, *value, i| {
        key.* = @intCast(i / 4);
        value.* = values[i / 4 * 4];
    }
    return whole;
}

test "rows that repeat others are dropped where a worker's own groups are full and know none of their keys" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const whole = try repeatingTile(a);
    const m = try distinctModel(a, repeating, whole, repeating_totals);
    for ([_]usize{ 1, 3 }) |workers| {
        var step = try distinctStep(a, repeating, .any, true);
        step.op.group.totals = repeating_totals;
        shapes.forget();
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 16 << 20 }, workers, evaluator, .{
            .own = 1 << 20,
            .lists = waitingLists(32, 1 << 30),
            .cache = 4 << 10,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, workers, zero);
        try compare(a, outcome.sealed, repeating, whole, &m, totals.len, .any, zero);
        try t.expect(shapes.rowsBy(.group_drops_repeats) > 0);
    }
}

test "groups of dropped rows take no more than a worker may have for its own, their texts included" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]bool{ false, true }) |long| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        errdefer std.debug.print("long texts: {}\n", .{long});
        const input: Input = if (long) .{ .keys = &.{1}, .different = 1 << 30 } else repeating;
        const whole = try repeatingTile(a);
        const texts: []c.Text = @constCast(whole.columns[1].data.bytes);
        for (texts, 0..) |*text, i| text.* = if (i % 4 > 0) texts[i - i % 4] else text: {
            const one = try a.alloc(u8, 1000);
            @memset(one, 'x');
            _ = try std.fmt.bufPrint(one, "{d:0>8}", .{i});
            break :text one;
        };
        var step = try distinctStep(a, input, .any, true);
        step.op.group.totals = repeating_totals;
        shapes.forget();
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 64 << 20 }, 1, evaluator, .{
            .own = if (long) 64 << 10 else 4 << 10,
            .lists = waitingLists(32, 1 << 30),
            .cache = 1 << 20,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, 1, zero);
        try compare(a, outcome.sealed, input, whole, &try distinctModel(a, input, whole, repeating_totals), totals.len, .any, zero);
        // Three of four rows could be. There is room for 64 texts, or fewer than 64 groups of numbers, and the block that
        // fills it still gets its groups.
        const dropped = shapes.rowsBy(.group_drops_repeats);
        errdefer std.debug.print("{d} rows dropped\n", .{dropped});
        try t.expect(dropped > 0 and dropped <= 3 * (64 + per_tile / 4));
    }
}

test "of rows that say themselves where they stand, a dropped one may be its group's first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const whole = try repeatingTile(a);
    // Of four rows the outer two have one key and the inner two the next, so by their last rows the groups change places.
    for (@constCast(whole.columns[0].data.int), 0..) |*key, i| key.* = @intCast(i / 4 * 2 + @intFromBool(i % 4 == 1 or i % 4 == 2));
    // Without other calls, a dropped row goes nowhere.
    for ([_]bool{ false, true }) |others| for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 4 << 10, 1 << 20 }) |cache| {
        errdefer std.debug.print("{d} workers, {d} bytes of cache, other calls: {}\n", .{ workers, cache, others });
        const count: usize = if (others) totals.len else 2;
        const m = try distinctModel(a, repeating, whole, repeating_totals);
        var step = try distinctStep(a, repeating, .appearance, true);
        step.schema = step.schema[0 .. repeating.keys.len + count];
        step.op.group.totals = repeating_totals[0..count];
        shapes.forget();
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 16 << 20 }, workers, evaluator, .{
            .own = 1 << 20,
            .lists = waitingLists(32, 1 << 30),
            .cache = cache,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        // The rows of each tile come backwards.
        var from: usize = 0;
        while (from < whole.len) : (from += per_tile) {
            const len = @min(per_tile, whole.len - from);
            const keys = try a.dupe(i64, whole.columns[0].data.int[from..][0..len]);
            const values = try a.dupe(i64, whole.columns[5].data.int[from..][0..len]);
            const positions = try a.alloc(c.Position, len);
            std.mem.reverse(i64, keys);
            std.mem.reverse(i64, values);
            for (positions, 0..) |*at, i| {
                const row = from + len - 1 - i;
                at.* = .{ .segment = row / per_segment, .row = row % per_segment };
            }
            const columns = try a.dupe(c.Column, whole.columns);
            columns[0] = .{ .data = .{ .int = keys } };
            columns[5] = .{ .data = .{ .int = values } };
            const worker = running.worker(running.ctx, from / per_tile % workers);
            _ = try worker.tile(worker.ctx, .{
                .columns = columns,
                .len = len,
                .segment = from / per_segment,
                .first = from % per_segment,
                .positions = positions,
            });
        }
        const outcome = try finish(running, workers);
        // The model's first rows are those of the positions.
        try compare(a, outcome.sealed, repeating, whole, &m, count, .appearance, zero);
    };
}

test "rows without a value for any DISTINCT call don't wait while there is room, and all are counted once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]bool{ false, true }) |codes| for ([_]u32{ 30, 3000 }) |different| for ([_]bool{ false, true }) |filtered| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const input: Input = .{ .keys = &.{0}, .different = different, .nulls = true, .codes = codes, .filtered = filtered };
        const whole = try input.tile(a);
        // Most have neither. One in ten has the first, and one in seven of the others the second.
        for ([_]usize{ 5, 7 }, [_]usize{ 10, 7 }) |which, every| {
            const valid: []u64 = @constCast(whole.columns[which].valid);
            for (valid, 0..) |*word, n| {
                word.* = 0;
                for (0..64) |bit| word.* |= @as(u64, @intFromBool((n * 64 + bit) % every == 3)) << @intCast(bit);
            }
        }
        var called = repeating_totals.*;
        called[2] = .{ .keep = .count, .arg = s, .distinct = .bytes };
        const m = try distinctModel(a, input, whole, &called);
        for ([_]usize{ 1, 3 }) |workers| for ([_]c.GroupPlan.Order{ .appearance, .any }) |order| for ([_]usize{ 8 << 10, 1 << 20 }) |own| {
            errdefer std.debug.print("codes: {}, {d} keys, filtered: {}, {d} workers, {t}, {d} bytes of their own\n", .{
                codes, different, filtered, workers, order, own,
            });
            var step = try distinctStep(a, input, order, true);
            step.op.group.totals = &called;
            if (codes) step.op.group.loop = .coded;
            shapes.forget();
            const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 16 << 20 }, workers, evaluator, .{
                .own = own,
                .lists = waitingLists(32, 1 << 30),
                .cache = 1 << 20,
                .look = 512,
            });
            defer running.deinit(running.ctx);
            const outcome = try feed(running, a, whole, workers, zero);
            try compare(a, outcome.sealed, input, whole, &m, totals.len, order, zero);
            const all = countOf(whole);
            const waited = shapes.rowsBy(.group_waits);
            // Without room some wait that have none, and with it none of these.
            if (different == 30 or own == 1 << 20) try t.expect(waited < all / 3) else try t.expect(waited > all / 3);
            try t.expectEqual(codes, shapes.rowsBy(.group_by_code) > 0);
        };
    };
}

test "a worker's own groups are still found by their keys once rows without a value went to some by codes" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // One of ten rows has the same keys, and every other row no value.
    const input: Input = .{ .keys = &.{ 0, 1 }, .different = 500, .nulls = true };
    const whole = try input.tile(a);
    const columns: []c.Column = @constCast(whole.columns);
    const ints: []i64 = @constCast(columns[0].data.int);
    const texts: []c.Text = @constCast(columns[1].data.bytes);
    var frequent: usize = 0;
    for (ints, texts, 0..) |*key, *text, i| {
        key.* = if (i % 10 < 2) 0 else 100 + @as(i64, @intCast(i % 500));
        text.* = if (@mod(key.*, 3) == 0) "a third" else "another";
        frequent += @intFromBool(i % 10 == 1);
    }
    columns[0] = .{ .data = .{ .dictionary = try Input.coded(a, .{ .int = ints }) } };
    columns[1] = .{ .data = .{ .dictionary = try Input.coded(a, .{ .bytes = texts }) } };
    @memset(@constCast(columns[5].valid), 0xaaaa_aaaa_aaaa_aaaa);
    const m = try distinctModel(a, input, whole, repeating_totals);
    for ([_]usize{ 1, 3 }) |workers| {
        errdefer std.debug.print("{d} workers\n", .{workers});
        var step = try distinctStep(a, input, .any, true);
        step.op.group.totals = repeating_totals;
        step.op.group.loop = .coded;
        const within = try a.alloc(?c.KeysPlan.Span, totals.len);
        for (within, repeating_totals) |*of, total|
            of.* = if (total.distinct == .int) .{ .lo = -1000, .hi = 1000 } else null;
        step.op.group.values_within = within;
        step.op.group.size = .{ .rows = Input.len, .segments = 1 };
        shapes.forget();
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
        const running = try group.startWith(step, &.{}, lease, workers, evaluator, .{
            .own = 1 << 20,
            .lists = waitingLists(32, 1 << 30),
            .cache = 1 << 20,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, workers, zero);
        try compare(a, outcome.sealed, input, whole, &m, totals.len, .any, zero);
        try t.expectEqual(frequent, shapes.rowsBy(.group_found_own));
    }
}

test "while values wait, codes take no more room than a worker's own groups may" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // For each value of the dictionary four bytes, of a 32nd of the memory.
    for ([_]struct { u32, bool }{ .{ 500, true }, .{ 1 << 30, false } }) |case| {
        const different, const by_code = case;
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const input: Input = .{ .keys = &.{0}, .different = different, .nulls = true, .codes = true };
        const whole = try input.tile(a);
        const m = try distinctModel(a, input, whole, repeating_totals);
        var step = try distinctStep(a, input, .any, true);
        step.op.group.totals = repeating_totals;
        step.op.group.loop = .coded;
        shapes.forget();
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
        const running = try group.startWith(step, &.{}, lease, 1, evaluator, .{
            .own = 1 << 20,
            .lists = waitingLists(32, 1 << 30),
            .cache = 1 << 20,
            .look = 512,
        });
        defer running.deinit(running.ctx);
        const outcome = try feed(running, a, whole, 1, zero);
        try compare(a, outcome.sealed, input, whole, &m, totals.len, .any, zero);
        errdefer std.debug.print("{d} keys, {d} rows by code\n", .{ different, shapes.rowsBy(.group_by_code) });
        try t.expectEqual(by_code, shapes.rowsBy(.group_by_code) > 0);
    }
}

fn countOf(tile: c.Tile) usize {
    var n: usize = 0;
    for (0..tile.len) |i| n += @intFromBool(c.isSet(tile.keep, i));
    return n;
}

test "a chunk that begins coded and falls back to plain is judged again for reading twice" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const step: c.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{ fields[0], answers[0] },
        .op = .{ .group = .{
            .keys = &.{.of(0)},
            .totals = &.{.{ .keep = .count }},
            .order = .told,
            .loop = .coded,
            .few = .{ .rows = 0, .total = 0, .wanted = 5, .alone = true },
            .size = .{ .rows = 200_000, .segments = 1 },
        } },
    };
    const sizes: group.Sizes = .{
        .own = 16 << 10,
        .lists = waitingLists(32, 1 << 30),
        .cache = 32 << 10,
        .look = 512,
    };
    // 1,000 keys fed in 256-row tiles: `doubled` records (256, ~226) before `own` (16 KiB) is crossed on tile 2
    // (~536 groups), so `groupsIn` sees the 1,000-key ceiling under `.all` while `.first` extrapolates past `read_again`.
    const tile_len = 256;
    const tiles = 16;
    const n_dict = tile_len * tiles;
    const dict_vals = try a.alloc(i64, 1000);
    for (dict_vals, 0..) |*x, i| x.* = @intCast(i);
    const codes = try a.alloc(u32, n_dict);
    var prng: std.Random.DefaultPrng = .init(7);
    for (codes) |*code| code.* = prng.random().uintLessThan(u32, 1000);
    const plain = try a.alloc(i64, 512);
    for (plain, 0..) |*x, i| x.* = @intCast(10_000 + i * 100);

    // 1. Marked partial (`whole = false`): judged under `.first` as soon as `own` is crossed, instead of `.all`.
    {
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 64 << 20 }, 1, evaluator, sizes);
        defer running.deinit(running.ctx);
        const worker = running.worker(running.ctx, 0);
        var stopped = false;
        for (0..tiles) |i| {
            const r = try worker.tile(worker.ctx, .{
                .columns = &.{.{ .data = .{ .dictionary = .{
                    .codes = codes[i * tile_len ..][0..tile_len],
                    .values = .{ .int = dict_vals },
                    .id = 1,
                    .whole = false,
                } } }},
                .len = tile_len,
                .segment = 0,
                .first = i * tile_len,
            });
            if (std.meta.eql(r.flow, .{ .not_proven = .proof })) {
                stopped = true;
                break;
            }
        }
        try t.expect(stopped);
    }

    // 2. Unmarked (`whole = true`, e.g. missing encoding_stats): coded tiles go on under `.all`, then the first PLAIN
    // fallback tile triggers re-evaluation under `.first`.
    {
        const running = try group.startWith(step, &.{}, .{ .allocator = t.allocator, .bytes = 64 << 20 }, 1, evaluator, sizes);
        defer running.deinit(running.ctx);
        const worker = running.worker(running.ctx, 0);
        for (0..tiles) |i| {
            const r = try worker.tile(worker.ctx, .{
                .columns = &.{.{ .data = .{ .dictionary = .{
                    .codes = codes[i * tile_len ..][0..tile_len],
                    .values = .{ .int = dict_vals },
                    .id = 1,
                } } }},
                .len = tile_len,
                .segment = 0,
                .first = i * tile_len,
            });
            try t.expectEqual(@as(@TypeOf(r.flow), .next), r.flow);
        }
        const r1 = try worker.tile(worker.ctx, .{
            .columns = &.{.{ .data = .{ .int = plain } }},
            .len = plain.len,
            .segment = 0,
            .first = n_dict,
        });
        try t.expectEqual(@as(@TypeOf(r1.flow), .{ .not_proven = .proof }), r1.flow);
    }
}
