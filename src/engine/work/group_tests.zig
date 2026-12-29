//! GROUP BY and its first look for candidates, against an oracle that goes through the rows once, in order.

const std = @import("std");
const c = @import("../contract.zig");
const candidates = @import("candidates.zig");
const Codes = @import("group_coded.zig").Codes;
const group = @import("group.zig");
const Layout = @import("group_table.zig").Layout;
const Part = @import("group_table.zig").Part;
const rows = @import("rows.zig");
const shapes = @import("../shapes.zig");
const t = std.testing;

fn column(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
    return tile.columns[id.index()];
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = column };

const schema: c.Schema = &.{
    .{ .name = "name", .meaning = .text, .nullable = true },
    .{ .name = "size", .meaning = .{ .float = .f64 }, .nullable = true },
    .{ .name = "count(*)", .meaning = .{ .int = .{} } },
    .{ .name = "count(v)", .meaning = .{ .int = .{} } },
    .{ .name = "sum(v)", .meaning = .int128, .nullable = true },
    .{ .name = "sum(d)", .meaning = .{ .float = .f64 }, .nullable = true },
};
const by_two: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .group = .{
    .keys = &.{ .of(0), .of(1) },
    .totals = &.{
        .{ .keep = .count },
        .{ .keep = .count, .arg = .of(2) },
        .{ .keep = .int, .arg = .of(2) },
        .{ .keep = .double, .arg = .of(3) },
    },
} } };

const Row = struct { name: ?u8, size: ?f64, v: ?i64, d: f64, kept: bool };
const names = [_]c.Text{ "", "a", "b", "ab", "long enough not to be short" };

fn wordCount(n: usize) usize {
    return (n + 63) / 64;
}

fn setBit(bits: []u64, i: usize) void {
    bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
}

/// Some rows as one tile, with a dictionary of their own for the names, and in every other segment for the sizes too.
/// As from a reader, no bits come with a column without NULLs or with a tile that is kept whole. The bytes are gone once
/// `scratch` is.
fn tileOf(scratch: std.mem.Allocator, input: []const Row, segment: u64, first: u64) !c.Tile {
    const n = input.len;
    const words = wordCount(n);
    const codes = try scratch.alloc(u32, n);
    const sizes = try scratch.alloc(f64, n);
    const size_codes = try scratch.alloc(u32, n);
    const v = try scratch.alloc(i64, n);
    const d = try scratch.alloc(f64, n);
    const bits = try scratch.alloc([4]u64, words);
    @memset(std.mem.sliceAsBytes(bits), 0);
    const valid = std.mem.bytesAsSlice(u64, std.mem.sliceAsBytes(bits));
    const turned: u32 = @intCast(segment % names.len); // the same text has another code in every segment
    const values = try scratch.alloc(c.Text, names.len);
    for (values, 0..) |*value, i| value.* = try scratch.dupe(u8, names[(i + turned) % names.len]);
    for (input, 0..) |row, i| {
        codes[i] = if (row.name) |name| @intCast((name + names.len - turned) % names.len) else 77;
        sizes[i] = row.size orelse -1;
        size_codes[i] = for (sizes_of, 0..) |size, code| {
            if (@as(u64, @bitCast(size)) == @as(u64, @bitCast(sizes[i]))) break @intCast(code);
        } else 99;
        v[i] = row.v orelse -1;
        d[i] = row.d;
        for ([_]bool{ row.name != null, row.size != null, row.v != null, row.kept }, 0..) |set, k|
            if (set) setBit(valid[k * words ..][0..words], i);
    }
    // Tiles of a segment have the same one, so it can have a name. Every segment uses the same name.
    const id: ?u64 = if (segment % 3 == 0) null else 5;
    var given: [4][]const u64 = undefined;
    for (&given, 0..) |*some, k| {
        some.* = valid[k * words ..][0..words];
        const all = for (0..n) |i| {
            if (!c.isSet(some.*, i)) break false;
        } else true;
        if (all) some.* = &.{};
    }
    const texts: c.Dictionary = .{ .values = .{ .bytes = values }, .codes = codes, .id = id };
    const columns = try scratch.dupe(c.Column, &.{
        .{ .valid = given[0], .data = .{ .dictionary = texts } },
        .{ .valid = given[1], .data = if (segment % 2 == 0)
            .{ .dictionary = .{ .values = .{ .double = &sizes_of }, .codes = size_codes, .id = id } }
        else
            .{ .double = sizes } },
        .{ .valid = given[2], .data = .{ .int = v } },
        .{ .data = .{ .double = d } },
    });
    return .{ .columns = columns, .len = n, .segment = segment, .first = first, .keep = given[3] };
}

/// Feed segments of up to `per` rows to the workers, each worker's own in order, and seal.
fn feed(store: c.RunningStep, input: []const Row, per: usize, workers: usize, random: std.Random) !c.Outcome {
    var scratch: std.heap.ArenaAllocator = .init(t.allocator);
    defer scratch.deinit();
    const segments = std.math.divCeil(usize, input.len, per) catch unreachable;
    const owner = try scratch.allocator().alloc(usize, segments);
    for (owner) |*w| w.* = random.uintLessThan(usize, workers);
    for (0..workers) |step| {
        const w = workers - 1 - step; // the last worker's rows go in first
        const worker = store.worker(store.ctx, w);
        for (owner, 0..) |of, segment| if (of == w) {
            const mine = input[segment * per .. @min(input.len, (segment + 1) * per)];
            const half = mine.len / 2;
            for ([_][]const Row{ mine[0..half], mine[half..] }, [_]usize{ 0, half }) |some, first| if (some.len > 0) {
                var lent: std.heap.ArenaAllocator = .init(t.allocator);
                defer lent.deinit();
                const tile = try tileOf(lent.allocator(), some, segment, first);
                const reply = try worker.tile(worker.ctx, tile);
                switch (reply.flow) {
                    .not_proven => |reason| return .{ .not_proven = reason },
                    else => {},
                }
            };
            _ = try worker.endSegment(worker.ctx, segment, null);
        };
    }
    try drain(store, workers);
    return store.seal(store.ctx);
}

/// Six, but only four keys.
const sizes_of = [_]f64{ 0.0, -0.0, 1.5, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64) };

fn randomRow(random: std.Random, wide: bool) Row {
    const values = [_]f64{ 1e16, -1e16, 0.1, 1e-9, 3, 1e300, -1e300 };
    const size = sizes_of[random.uintLessThan(usize, sizes_of.len)];
    return .{
        .name = if (random.uintLessThan(u8, 6) == 0) null else random.uintLessThan(u8, names.len),
        .size = if (!wide) 1 else if (random.uintLessThan(u8, 7) == 0) null else size,
        .v = if (random.boolean()) null else random.intRangeAtMost(i64, -5, 5),
        .d = values[random.uintLessThan(usize, values.len)],
        .kept = random.uintLessThan(u8, 5) > 0,
    };
}

fn sameKey(a: Row, b: Row, keys: usize) bool {
    if (a.name != b.name) return false;
    if (keys < 2) return true;
    const x = a.size orelse return b.size == null;
    const y = b.size orelse return false;
    return x == y or std.math.isNan(x) and std.math.isNan(y);
}

test "groups come in order of first appearance with the same totals for any number of workers" {
    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    var some_left_out: [5000]Row = undefined;
    for (&some_left_out) |*row| row.* = randomRow(random, true);
    var all_there = some_left_out;
    for (&all_there) |*row| row.* = .{
        .name = row.name orelse 0,
        .size = row.size orelse 0,
        .v = row.v orelse 0,
        .d = row.d,
        .kept = true,
    };
    // The last size makes two tiles of three blocks each.
    const sizes = [_][2]usize{ .{ 0, 1 }, .{ 1, 1 }, .{ 64, 1 }, .{ 600, 7 }, .{ 600, 100 }, .{ 5000, 5000 } };
    const all_steps = [_]c.Step{ by(2, .general), by(2, .coded), by(1, .general), by(1, .coded) };
    for ([_][]const Row{ &some_left_out, &all_there }) |input| for (all_steps) |step| for (sizes) |size| for ([_]usize{
        1, 2, 3, 8,
    }) |workers| for (0..3) |much| {
        const n, const per = size;
        // With little memory the workers have their groups in common after the first block of rows, else never. In
        // between there is room for what a worker then knows of each name's code, and NULL's: its group and its hash.
        const bytes = ([_]usize{ 0, 8 * workers * (names.len + 1) * 3 * @sizeOf(u32), std.math.maxInt(usize) })[much];
        const keys = step.op.group.keys.len;
        const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = bytes }, workers, evaluator);
        defer store.deinit(store.ctx);
        const table = (try feed(store, input[0..n], per, workers, random)).sealed.groups;

        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const indices = try arena.allocator().alloc(usize, table.len);
        for (indices, 0..) |*index, i| index.* = i;
        const got = try table.gather(table.ctx, indices, .{ .allocator = arena.allocator(), .bytes = 0 });
        var next: usize = 0;
        for (input[0..n], 0..) |row, i| {
            if (!row.kept) continue;
            const seen = for (input[0..i]) |earlier| {
                if (earlier.kept and sameKey(earlier, row, keys)) break true;
            } else false;
            if (seen) continue;
            var count: i64 = 0;
            var with_v: i64 = 0;
            var sum: i128 = 0;
            var doubles: @import("exact.zig").Sum = .{};
            defer doubles.deinit(t.allocator);
            for (input[i..n]) |other| if (other.kept and sameKey(other, row, keys)) {
                count += 1;
                if (other.v) |v| {
                    with_v += 1;
                    sum += v;
                }
                try doubles.add(t.allocator, other.d);
            };
            try expectValue(if (row.name) |name| .{ .bytes = names[name] } else null, got.columns[0], next);
            if (keys > 1) try expectValue(if (row.size) |x| .{ .double = asKey(x) } else null, got.columns[1], next);
            const calls = got.columns[keys..];
            try expectValue(.{ .int = count }, calls[0], next);
            try expectValue(.{ .int = with_v }, calls[1], next);
            try expectValue(if (with_v > 0) .{ .wide = sum } else null, calls[2], next);
            try expectValue(.{ .double = doubles.value().? }, calls[3], next);
            next += 1;
        }
        try t.expectEqual(next, table.len);
    };
}

test "groups put together by fewer keys are those that the rows make by these keys" {
    var prng = std.Random.DefaultPrng.init(5);
    const random = prng.random();
    var input: [4000]Row = undefined;
    for (&input) |*row| row.* = randomRow(random, true);
    const own: []const c.Total = &.{
        .{ .keep = .count },
        .{ .keep = .int, .arg = .of(2) },
        .{ .keep = .count, .arg = .of(2), .distinct = .int },
        .{ .keep = .double, .arg = .of(3) },
        .{ .keep = .int, .arg = .of(2), .distinct = .int },
        .{ .keep = .count, .arg = .of(0), .distinct = .bytes },
        .{ .keep = .max_bytes, .arg = .of(0) },
        .{ .keep = .double, .arg = .of(1), .distinct = .double },
        .{ .keep = .count, .arg = .of(2) },
        .{ .keep = .arg_max, .arg = .of(0), .arg2 = .of(2) }, // many rows have the largest, and the first of them counts
        .{ .keep = .arg_min, .arg = .of(3), .arg2 = .of(0) },
    };
    const answers: []const c.Answer = &.{
        .{ .of = 0 },
        .{ .of = 1 },
        .{ .of = 2 },
        .{ .of = 3 },
        .{ .of = 4 },
        .{ .of = 5 },
        .{ .of = 6 },
        .{ .of = 7 },
        .{ .of = 1, .count = 8, .as = .mean },
        .{ .of = 9 },
        .{ .of = 10 },
    };
    const n_field = schema[2];
    const calls: c.Schema = &.{ n_field, schema[4], n_field, schema[5], schema[4], n_field, schema[0], schema[5], schema[5], schema[0], schema[5] };
    const Way = struct { keys: []const usize, of: usize };
    // The first has the groups by both keys, and each of the others is made of an earlier one.
    const ways = [_]Way{
        .{ .keys = &.{ 0, 1 }, .of = 0 },
        .{ .keys = &.{0}, .of = 0 },
        .{ .keys = &.{1}, .of = 0 },
        .{ .keys = &.{}, .of = 0 },
        .{ .keys = &.{}, .of = 1 },
        .{ .keys = &.{ 1, 0 }, .of = 0 },
    };
    shapes.forget();
    for ([_]usize{ 0, 1, 4000 }) |n| for ([_][2]usize{ .{ 1, 1 }, .{ 3, 1 }, .{ 1, 3 }, .{ 3, 8 }, .{ 8, 3 } }) |workers| for ([_]usize{
        0, std.math.maxInt(usize),
    }) |bytes| {
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = bytes };
        var made: [ways.len]c.RunningStep = undefined;
        var products: [ways.len]c.Product = undefined;
        var begun: usize = 0;
        defer for (made[0..begun]) |one| one.deinit(one.ctx);
        inline for (ways, 0..) |way, which| {
            const keys: c.Schema = comptime keys: {
                var fields: [way.keys.len]c.Field = undefined;
                for (&fields, way.keys) |*field, key| field.* = schema[key];
                const all = fields;
                break :keys &all;
            };
            const ids: []const c.ProgramId = comptime ids: {
                var all: [way.keys.len]c.ProgramId = undefined;
                for (&all, way.keys) |*id, key| id.* = .of(key);
                const every = all;
                break :ids &every;
            };
            var step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = keys ++ calls, .op = .{ .group = .{
                .keys = ids,
                .totals = own,
                .answers = answers,
            } } };
            const plain = try group.start(step, &.{}, lease, workers[0], evaluator);
            defer plain.deinit(plain.ctx);
            const want = (try feed(plain, input[0..n], 90, workers[0], random)).sealed.groups;

            const inputs = [_]c.StepId{.of(way.of)};
            var slots: [answers.len]usize = undefined;
            for (&slots, ways[way.of].keys.len..) |*slot, at| slot.* = at;
            const store = if (which == 0) rows: {
                step.op.group.purpose = .regroup;
                break :rows try group.start(step, &.{}, lease, workers[0], evaluator);
            } else again: {
                step.inputs = &inputs;
                step.op = .{ .regroup = .{
                    .groups = .{ .step = .of(way.of) },
                    .keys = way.keys,
                    .calls = &slots,
                    .for_regroup = true,
                } };
                break :again try group.startAgain(step, products[way.of..][0..1], lease, workers[1], evaluator);
            };
            made[which] = store;
            begun += 1;
            if (which == 0) {
                products[0] = (try feed(store, input[0..n], 90, workers[0], random)).sealed;
            } else {
                try drain(store, workers[1]);
                products[which] = (try store.seal(store.ctx)).sealed;
            }

            const got = products[which].mergeable.view;
            errdefer std.debug.print("way {d} of {d} rows, workers {any}, {d} bytes\n", .{ which, n, workers, bytes });
            try t.expectEqual(want.len, got.len);
            var arena: std.heap.ArenaAllocator = .init(t.allocator);
            defer arena.deinit();
            const indices = try arena.allocator().alloc(usize, got.len);
            for (indices, 0..) |*index, i| index.* = i;
            const some: c.Lease = .{ .allocator = arena.allocator(), .bytes = 0 };
            const x = try want.gather(want.ctx, indices, some);
            const y = try got.gather(got.ctx, indices, some);
            for (x.columns, y.columns) |from, to| for (0..got.len) |i| try expectValue(rows.value(from, i), to, i);
        }
    };
    try t.expect(shapes.rowsBy(.group_of_groups) > 0);
    try t.expect(shapes.rowsBy(.group_of_values) > 0);
}

test "only groups that still have all they have come to can be put together" {
    var prng = std.Random.DefaultPrng.init(6);
    const random = prng.random();
    var input: [100]Row = undefined;
    for (&input) |*row| row.* = randomRow(random, true);
    const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
    const both = schema[0..1] ++ schema[2..3];
    var step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = both, .op = .{ .group = .{
        .keys = &.{.of(0)},
        .totals = &.{.{ .keep = .count, .arg = .of(2), .distinct = .int }},
    } } };
    // These are for readers alone, and the values that the count has seen are gone.
    const plain = try group.start(step, &.{}, lease, 1, evaluator);
    defer plain.deinit(plain.ctx);
    const for_readers = (try feed(plain, &input, 90, 1, random)).sealed;
    // As a window has them. Nobody but the window knows what is there.
    const of_others: c.Product = .{ .groups = .{
        .ctx = @ptrFromInt(8),
        .len = 100,
        .gather = for_readers.groups.gather,
    } };
    step.op.group.purpose = .regroup;
    const kept = try group.start(step, &.{}, lease, 1, evaluator);
    defer kept.deinit(kept.ctx);
    const right = (try feed(kept, &input, 90, 1, random)).sealed;

    const Case = struct {
        of: c.Product,
        keys: []const usize = &.{0},
        calls: []const usize = &.{1},
        schema: c.Schema = both,
    };
    for ([_]Case{
        .{ .of = for_readers },
        .{ .of = of_others },
        .{ .of = right, .keys = &.{1} }, // a call
        .{ .of = right, .keys = &.{2} },
        .{ .of = right, .calls = &.{0} }, // a key
        .{ .of = right, .calls = &.{2} },
        .{ .of = right, .schema = schema[2..3] ++ schema[2..3] },
        .{ .of = right, .schema = schema[0..1] ++ schema[0..1] },
        .{ .of = right, .schema = schema[0..1] },
    }, 0..) |case, n| {
        errdefer std.debug.print("case {d}\n", .{n});
        const again: c.Step = .{ .relation = .of(0), .inputs = &.{.of(0)}, .schema = case.schema, .op = .{ .regroup = .{
            .groups = .{ .step = .of(0) },
            .keys = case.keys,
            .calls = case.calls,
        } } };
        try t.expectError(error.UnexpectedProduct, group.startAgain(again, &.{case.of}, lease, 1, evaluator));
    }
}

/// Zeros of both signs are one key, and so are all NaNs.
fn asKey(x: f64) f64 {
    return if (x == 0) 0 else if (std.math.isNan(x)) std.math.nan(f64) else x;
}

/// Round after round, as the driver does it.
fn drain(store: c.RunningStep, workers: usize) !void {
    var more = true;
    while (more) {
        more = false;
        for (0..workers) |w| {
            const worker = store.worker(store.ctx, w);
            if (try worker.drain(worker.ctx) == .again) more = true;
        }
    }
}

/// Not only equal: the same bits.
fn expectValue(want: ?rows.Value, from: c.Column, i: usize) !void {
    const got = rows.value(from, i);
    try t.expectEqual(want == null, got == null);
    if (want) |value| switch (value) {
        .bytes => |text| try t.expectEqualStrings(text, got.?.bytes),
        .double => |x| try t.expectEqual(@as(u64, @bitCast(x)), @as(u64, @bitCast(got.?.double))),
        else => try t.expectEqual(value, got.?),
    };
}

/// Some of the calls of `by_two`, over all rows.
fn withoutKeys(comptime from: usize, comptime to: usize) c.Step {
    const plan: c.GroupPlan = .{ .keys = &.{}, .totals = by_two.op.group.totals[from..to] };
    return .{ .relation = .of(0), .inputs = &.{}, .schema = schema[2 + from .. 2 + to], .op = .{ .group = plan } };
}

/// `by_two` with another loop and one key less, if wanted.
fn by(comptime keys: usize, loop: c.GroupPlan.Loop) c.Step {
    var step = by_two;
    step.schema = schema[0..keys] ++ schema[2..];
    step.op.group.keys = by_two.op.group.keys[0..keys];
    step.op.group.loop = loop;
    return step;
}

test "keys go by their codes only if all have some, and never where the places would take too much" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all = std.math.maxInt(usize);
    const codes = [_]u32{ 0, 1 };
    const few: c.Column = .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &.{ "a", "b" } }, .codes = &codes } } };
    const doubles: c.Column = .{ .data = .{ .double = &.{ 1, 2 } } };
    const near: c.Column = .{ .data = .{ .int = &([2]i64{ 1, 2 } ++ @as([4998]i64, @splat(2))) } };
    const far: c.Column = .{ .data = .{ .int = &([2]i64{ 1, 2000 } ++ @as([4998]i64, @splat(7))) } };
    const values = try a.alloc(i64, 2000);
    const more: c.Column = .{ .data = .{ .dictionary = .{ .values = .{ .int = values }, .codes = &codes } } };
    const named: c.Column = .{ .data = .{ .dictionary = .{ .values = .{ .int = values }, .codes = &codes, .id = 0 } } };
    for ([_]struct { []const c.Column, usize, usize, bool }{
        .{ &.{few}, 2, all, true },
        .{ &.{ few, few }, 2, all, true },
        .{ &.{doubles}, 2, all, false },
        .{ &.{ few, doubles }, 2, all, false },
        .{ &.{near}, 2, all, true }, // integers close together are codes themselves
        .{ &.{ few, near }, 2, all, false }, // but only where there is no other key
        .{ &.{near}, 2, 8 * 3 * @sizeOf(u32) - 1, false },
        .{ &.{far}, 2, all, false },
        .{ &.{far}, 5000, all, true },
        .{ &.{more}, 5000, all, true },
        .{ &.{more}, 2, all, false }, // 2,001 codes to clear for two rows
        .{ &.{ few, more }, 2, all, false },
        .{ &.{ few, named }, 2, all, true }, // the next tile can have the same dictionary
        .{ &.{ few, named }, 2, 8 * 2000 * @sizeOf(u32), false },
        .{ &.{few}, 2, 8 * 3 * @sizeOf(u32), true }, // two values and NULL
        .{ &.{few}, 2, 8 * 3 * @sizeOf(u32) - 1, false }, // memory for one less
    }) |case| {
        const keys, const len, const memory, const want = case;
        var by_code: Codes = try .init(a, schema[0..keys.len], null, 1, memory);
        var none: Part = undefined; // nothing was counted yet
        const goes = try by_code.start(&none, keys, .{ .columns = &.{}, .len = len });
        try t.expectEqual(want, goes);
        if (goes) for (keys, by_code.known[0..keys.len]) |key, known| try t.expectEqual(1 + switch (key.data) {
            .int => |ints| @as(usize, @intCast(ints[1] - ints[0] + 1)),
            else => switch (key.data.dictionary.values) {
                inline else => |of_key| of_key.len,
            },
        }, known.by_code.len);
    }
    // All workers' places together take an eighth of the memory at most.
    try t.expectEqual(0, (try Codes.init(a, schema[0..1], null, 8, 0)).most);
    try t.expect((try Codes.init(a, schema[0..1], null, 8, 4 << 20)).most * 8 * @sizeOf(u32) <= 4 << 17);
}

test "codes are worth many groups only while most rows are found by them, or will be" {
    var places: [1200]u32 = undefined;
    // Of one key: a quarter of the rows is looked up by the key itself, or the dictionary has as many texts as rows.
    for ([_]struct { usize, usize, usize, bool }{
        .{ 249, 1200, 0, true },
        .{ 250, 1200, 0, false },
        .{ 250, 1200, 4800, false },
        .{ 250, 1200, 4804, true }, // the codes that are still to come make up for the first ones
        .{ 1000, 1200, 4804, true },
    }) |case| {
        const asked, const values, const alike, const want = case;
        var codes: Codes = .{ .a = t.allocator, .most = 0, .seen = 1000, .asked = asked };
        codes.coming.alike = alike;
        codes.known[0].by_code = places[0..values];
        try t.expectEqual(want, codes.pays(true, 1));
        // Rows without codes don't care how small the last dictionary was, or that there never was one.
        try t.expectEqual(asked < 250, codes.pays(false, 1));
        codes.known[0].by_code = &.{};
        try t.expectEqual(asked < 250, codes.pays(false, 1));
        codes.known[0].by_code = places[0..values];
        codes.known[0].whole = false;
        try t.expect(!codes.pays(true, 1));
    }
    // Of a grid: most of its places have a group already, or there are enough rows for all of them.
    var numbers: [2]@typeInfo(@FieldType(Codes, "numbers")).pointer.child = undefined;
    for ([_]struct { usize, usize, usize, bool }{
        .{ 1200, 749, 0, true },
        .{ 1200, 750, 0, false },
        .{ 1200, 750, 1600, false },
        .{ 1200, 750, 1604, true },
    }) |case| {
        const grid, const groups, const all, const want = case;
        const codes: Codes = .{
            .a = t.allocator,
            .most = 0,
            .numbers = &numbers,
            .grid = places[0..grid],
            .seen = 1000,
            .coming = .{ .rows = all },
        };
        for ([_]bool{ true, false }) |now| try t.expectEqual(want, codes.pays(now, groups));
    }
    // Before there is one, the rows that are to come have to be enough for the places that it will need.
    for ([_]struct { usize, usize, usize, bool }{
        .{ 30, 1200, 1604, true },
        .{ 30, 1200, 1600, false },
        .{ 30, 1199, 1604, false }, // more than there is memory for
        .{ 31, 1240, 1604, false },
        .{ 31, 1240, 1656, true },
        .{ 30, 1200, 0, false }, // nobody knows how many come
    }) |case| {
        const side, const most, const all, const want = case;
        var codes: Codes = .{
            .a = t.allocator,
            .most = most,
            .numbers = &numbers,
            .seen = 1000,
            .coming = .{ .rows = all },
        };
        codes.known[0].by_code = places[0..side];
        codes.known[1].by_code = places[0..40];
        try t.expectEqual(want, codes.pays(true, 1));
        // The last codes say nothing of rows without any, nor of a grid that won't come.
        try t.expect(!codes.pays(false, 1));
        codes.known[0].whole = false;
        try t.expect(!codes.pays(true, 1));
        codes.known[0].whole = true;
        codes.no_grid = true;
        try t.expect(!codes.pays(true, 1));
    }
}

/// `n` rows with every pair of two keys, each of them with `side` values, in three segments whose codes differ. All of
/// a segment's tiles have the same dictionary, and `id` is its name in every segment.
fn pairs(side: u32, memory: usize, tile: usize, id: ?u64, workers: usize) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const both: c.Schema = &.{ by_name[0], by_name[0], by_name[1] };
    const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = both, .op = .{ .group = .{
        .keys = &.{ .of(0), .of(1) },
        .totals = &.{.{ .keep = .count }},
        .loop = .coded,
        .size = .{ .rows = 3 * side * side, .segments = 3 },
    } } };
    const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = memory }, workers, evaluator);
    defer store.deinit(store.ctx);
    const n = side * side;
    for (0..3) |nth| {
        // With several workers the last segment's rows go in first.
        const segment = if (workers == 1) nth else 2 - nth;
        const worker = store.worker(store.ctx, segment % workers);
        const values = try a.alloc(c.Text, side);
        for (values, 0..) |*value, i| value.* = try std.fmt.allocPrint(a, "{d}", .{(i + segment) % side});
        const x = try a.alloc(u32, n);
        const y = try a.alloc(u32, n);
        for (x, y, 0..) |*one, *other, i| {
            one.* = @intCast((i / side + side - segment) % side);
            other.* = @intCast((i + side - segment) % side);
        }
        const columns = [_]c.Column{
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = x, .id = id } } },
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = y, .id = id } } },
        };
        var from: usize = 0;
        while (from < n) : (from += tile) {
            var some = columns;
            const len = @min(tile, n - from);
            for (&some) |*key| key.data.dictionary.codes = key.data.dictionary.codes[from..][0..len];
            _ = try worker.tile(worker.ctx, .{ .columns = &some, .len = len, .segment = segment, .first = from });
        }
        _ = try worker.endSegment(worker.ctx, segment, null);
    }
    try drain(store, workers);
    const table = (try store.seal(store.ctx)).sealed.groups;
    try t.expectEqual(n, table.len);
    const indices = try a.alloc(usize, n);
    for (indices, 0..) |*index, i| index.* = i;
    const got = try table.gather(table.ctx, indices, .{ .allocator = a, .bytes = 0 });
    var text: [2][8]u8 = undefined;
    for (0..n) |i| {
        // The texts of the first segment, in its order.
        try expectValue(.{ .bytes = try std.fmt.bufPrint(&text[0], "{d}", .{i / side}) }, got.columns[0], i);
        try expectValue(.{ .bytes = try std.fmt.bufPrint(&text[1], "{d}", .{i % side}) }, got.columns[1], i);
        try expectValue(.{ .int = 3 }, got.columns[2], i);
    }
}

test "pairs of codes find their groups in every tile, with a grid, with one that grows, and without" {
    for ([_]?u64{ null, 7 }) |id| for ([_]usize{ 2, 100, 4900 }) |tile| {
        try pairs(3, std.math.maxInt(usize), tile, id, 1);
        // The first block has 15 of the first key's values, the last one all.
        try pairs(70, std.math.maxInt(usize), tile, id, 1);
        try pairs(70, 8 * 71 * @sizeOf(u32), tile, id, 1); // room for the codes of each key, but not for the grid
    };
}

/// Rows of eight segments by `keys` keys in codes, which are NULL in segment `where` alone. Each segment brings groups
/// that none before it had, so there are far more of them than bits for the first NULL.
fn nullsIn(where: usize, keys: usize, workers: usize) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const segments = 8;
    const side = 40;
    var key = by_name[0];
    key.nullable = true;
    const fields = [_]c.Field{ key, key, by_name[1] };
    const all = [_]c.ProgramId{ .of(0), .of(1) };
    const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = fields[2 - keys ..], .op = .{ .group = .{
        .keys = all[0..keys],
        .totals = &.{.{ .keep = .count }},
        .loop = .coded,
        .size = .{ .rows = segments * side * side, .segments = segments },
    } } };
    const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 30 }, workers, evaluator);
    defer store.deinit(store.ctx);
    // By both keys, where the last number is NULL.
    var want: [side + 1][side + 1]i64 = @splat(@splat(0));
    const values = try a.alloc(c.Text, side);
    for (values, 0..) |*value, i| value.* = try std.fmt.allocPrint(a, "{d}", .{i});
    for (0..segments) |segment| {
        const len = (segment + 1) * 5 * side;
        const codes = [2][]u32{ try a.alloc(u32, len), try a.alloc(u32, len) };
        const valid = [2][]u64{ try a.alloc(u64, wordCount(len)), try a.alloc(u64, wordCount(len)) };
        for (valid) |bits| @memset(bits, 0);
        for (0..len) |i| {
            var at = [2]usize{ i / side, i % side };
            for (&at, codes, valid, 0..) |*number, own, bits, n| {
                own[i] = @intCast(number.*);
                if (segment == where and i % 7 == n) number.* = side else setBit(bits, i);
            }
            want[if (keys == 2) at[0] else 0][at[1]] += 1;
        }
        var columns: [2]c.Column = undefined;
        for (&columns, codes, valid) |*own, numbers, bits| own.* = .{
            .valid = if (segment == where) bits else &.{},
            .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = numbers } },
        };
        const worker = store.worker(store.ctx, segment % workers);
        _ = try worker.tile(worker.ctx, .{ .columns = columns[2 - keys ..], .len = len, .segment = segment, .first = 0 });
        _ = try worker.endSegment(worker.ctx, segment, null);
    }
    try drain(store, workers);
    const table = (try store.seal(store.ctx)).sealed.groups;
    const indices = try a.alloc(usize, table.len);
    for (indices, 0..) |*index, i| index.* = i;
    const got = try table.gather(table.ctx, indices, .{ .allocator = a, .bytes = 0 });
    for (0..table.len) |i| {
        var at: [2]usize = .{ 0, 0 };
        for (at[2 - keys ..], got.columns[0..keys]) |*number, own| number.* = if (c.isSet(own.valid, i))
            try std.fmt.parseInt(usize, own.data.bytes[i], 10)
        else
            side;
        const count = &want[at[0]][at[1]];
        try t.expect(count.* > 0);
        try expectValue(.{ .int = count.* }, got.columns[keys], i);
        count.* = 0;
    }
    for (want) |some| for (some) |count| try t.expectEqual(0, count);
}

test "keys in codes that are NULL in the first, a middle or the last segment are NULL in their own groups alone" {
    for ([_]usize{ 0, 3, 7 }) |where| for ([_]usize{ 1, 2 }) |keys| for ([_]usize{ 1, 2, 3, 8 }) |workers| {
        errdefer std.debug.print("NULLs in segment {d}, {d} keys, {d} workers\n", .{ where, keys, workers });
        try nullsIn(where, keys, workers);
    };
}

test "a grid grows with the rows that come, past what one tile is worth, and what it counted goes along" {
    const side = 300;
    const n = side * side;
    for ([_]?u64{ null, 7 }) |id| for ([_]usize{ 1, 3 }) |workers| {
        errdefer std.debug.print("{d} workers, dictionaries called {?d}\n", .{ workers, id });
        shapes.forget();
        try pairs(side, std.math.maxInt(usize), 16 << 10, id, workers);
        // One worker meets each pair three times, and in the first segment there may be no grid yet. All pairs are new
        // there, but the plan has said that there are more rows to come than places. Three workers meet each pair once.
        if (workers == 1) {
            try t.expect(shapes.rowsBy(.group_counted_in_grid) > n);
            try t.expectEqual(0, shapes.rowsBy(.group_begins_lists));
            continue;
        }
        // Room for the codes and a grid, but not for as many groups. So halfway through rows begin to wait.
        try pairs(side, 8 * workers * (2 * n * @sizeOf(u32)), 16 << 10, id, workers);
        try t.expect(shapes.rowsBy(.group_begins_lists) > 0);
    };
}

test "what a place of the grid has counted goes to its group before the word for it is full" {
    const a = t.allocator;
    const both: c.Schema = &.{ by_name[0], by_name[0] };
    const layout: Layout = try .init(a, both, &.{.{ .keep = .count }}, &.{}, true);
    defer layout.deinit(a);
    var own: Part = .init(a, &layout);
    defer own.deinit();
    var codes: Codes = try .init(a, both, null, 1, std.math.maxInt(usize));
    defer codes.deinit();
    codes.only_counts = true;
    const values: c.Plain = .{ .bytes = &.{ "a", "b" } };
    const keys = [_]c.Column{
        .{ .data = .{ .dictionary = .{ .values = values, .codes = &.{ 0, 1, 1 }, .id = 0 } } },
        .{ .data = .{ .dictionary = .{ .values = values, .codes = &.{ 0, 0, 1 }, .id = 0 } } },
    };
    const input: c.Tile = .{ .columns = &keys, .len = 3 };
    try t.expect(try codes.start(&own, &keys, input));
    var groups: [3]u32 = undefined;
    try t.expect(try codes.findAll(&own, &keys, &keys, input, .of(&.{ 0, 1, 2 }), &groups));
    // As after so many rows with each of these keys.
    const many = std.math.maxInt(u32) - 1;
    for (codes.grid, codes.grid_counts) |known, *n| n.* = if (known > 0) many else 0;
    codes.counted = many;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    for (0..3) |_| try t.expect(try codes.countKnown(arena.allocator(), &own, &keys, input) == null);
    codes.settle(&own);
    for (groups) |one| try t.expectEqual(many + 3, own.total(.count, 0, one).n);
}

test "a key that has new values in each dictionary doesn't make a grid for every block of rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Few models, and in each segment as many new users as half of its rows.
    const segments = 40;
    const n = 6000;
    const step: c.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{ by_name[0], by_name[0], by_name[1] },
        .op = .{
            .group = .{
                .keys = &.{ .of(0), .of(1) },
                .totals = &.{.{ .keep = .count }},
                .loop = .coded,
                // A filter has left out most.
                .size = .{ .rows = 20 * segments * n, .segments = segments },
            },
        },
    };
    Codes.test_places = 0;
    const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 30 }, 1, evaluator);
    defer store.deinit(store.ctx);
    const worker = store.worker(store.ctx, 0);
    const models = [_]c.Text{ "a", "b", "c", "d", "e", "f", "g", "h", "i", "j" };
    const users = try a.alloc(c.Text, n / 2);
    const x = try a.alloc(u32, n);
    const y = try a.alloc(u32, n);
    for (0..segments) |segment| {
        for (users, 0..) |*user, i| user.* = try std.fmt.allocPrint(a, "{d}.{d}", .{ segment, i });
        for (x, y, 0..) |*model, *user, i| {
            model.* = @intCast(i * 7 % models.len);
            user.* = @intCast(i / 2);
        }
        _ = try worker.tile(worker.ctx, .{ .columns = &.{
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &models }, .codes = x, .id = 0 } } },
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = users }, .codes = y, .id = 1 } } },
        }, .len = n, .segment = segment });
        _ = try worker.endSegment(worker.ctx, segment, null);
    }
    try drain(store, 1);
    const table = (try store.seal(store.ctx)).sealed.groups;
    try t.expectEqual(segments * n, table.len);
    // Count grid places directly. Growing unrelated group storage can copy every block without remap.
    try t.expect(Codes.test_places > 0);
    try t.expect(Codes.test_places <= 16 * segments * n);
}

test "rows only counted by code give the same groups, in the same order, as rows that are looked up" {
    var prng = std.Random.DefaultPrng.init(11);
    const random = prng.random();
    var some_left_out: [5000]Row = undefined;
    for (&some_left_out) |*row| row.* = randomRow(random, true);
    var all_there = some_left_out;
    for (&all_there) |*row| row.* = .{ .name = row.name orelse 0, .size = null, .v = null, .d = 0, .kept = true };
    var general = withoutKeys(0, 1);
    general.schema = &.{ schema[0], schema[2] };
    general.op.group.keys = by_two.op.group.keys[0..1];
    var coded = general;
    coded.op.group.loop = .coded;
    const sizes = [_][2]usize{ .{ 0, 1 }, .{ 1, 1 }, .{ 600, 7 }, .{ 5000, 100 }, .{ 5000, 5000 } };
    for ([_][]const Row{ &some_left_out, &all_there }) |input| for (sizes) |size| {
        const n, const per = size;
        for ([_]usize{ 1, 3, 8 }) |workers| for (0..3) |much| {
            // As above: with the first two the workers' groups become common ones, the second time with codes.
            const little = 8 * workers * (names.len + 1) * 3 * @sizeOf(u32);
            const bytes = ([_]usize{ 0, little, std.math.maxInt(usize) })[much];
            var arena: std.heap.ArenaAllocator = .init(t.allocator);
            defer arena.deinit();
            const lease: c.Lease = .{ .allocator = t.allocator, .bytes = bytes };
            var got: [2]c.Tile = undefined;
            const looked_up = try group.start(general, &.{}, lease, workers, evaluator);
            defer looked_up.deinit(looked_up.ctx);
            const counted = try group.start(coded, &.{}, lease, workers, evaluator);
            defer counted.deinit(counted.ctx);
            for ([_]c.RunningStep{ looked_up, counted }, &got) |store, *tile| {
                const table = (try feed(store, input[0..n], per, workers, random)).sealed.groups;
                const indices = try arena.allocator().alloc(usize, table.len);
                for (indices, 0..) |*index, i| index.* = i;
                tile.* = try table.gather(table.ctx, indices, .{ .allocator = arena.allocator(), .bytes = 0 });
            }
            try t.expectEqual(got[0].len, got[1].len);
            for (0..got[0].len) |i| for (got[0].columns, got[1].columns) |want, is|
                try expectValue(rows.value(want, i), is, i);
        };
    };
}

test "integers as their own codes give the same groups, in the same order, as integers that are looked up" {
    const n = 700;
    const least = std.math.minInt(i64);
    const largest = std.math.maxInt(i64);
    // By segment and tile, the smallest key and how many follow it.
    const Tile = struct { i64, u64 };
    const segments = [_][5]Tile{
        // The same again, a few above, many below, and all within what it is by then.
        .{ .{ 100, 14 }, .{ 100, 14 }, .{ 105, 14 }, .{ -900, 1000 }, .{ -20, 60 } },
        // Larger than a window may be, and back.
        .{ .{ 100, 14 }, .{ 90_000, 14 }, .{ 0, 100_000 }, .{ 100, 14 }, .{ 60_000, 40_000 } },
        .{ .{ least, 5 }, .{ least, 40 }, .{ largest - 5, 5 }, .{ largest - 40, 40 }, .{ least, std.math.maxInt(u64) } },
        // The first tile's fits none of the others.
        .{ .{ 1 << 40, 3 }, .{ 100, 14 }, .{ 100, 5000 }, .{ 0, 0 }, .{ 100, 14 } },
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();
    const numbers: c.Schema = &.{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "l", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "count(*)", .meaning = .{ .int = .{} } },
        .{ .name = "sum(l)", .meaning = .int128, .nullable = true },
    };
    // All rows there, some left out, some NULL, and both. What stands where a row has no value or was left out is no key.
    // Last with places of their own, the later ones first.
    for (0..5) |how| {
        var tiles: [segments.len][segments[0].len]c.Tile = undefined;
        for (segments, &tiles, 0..) |segment, *into, nth| for (segment, into, 0..) |one, *tile, i| {
            const keys = try a.alloc(i64, n);
            const others = try a.alloc(i64, n);
            const bits = try a.alloc([(n + 63) / 64]u64, 2);
            random.bytes(std.mem.sliceAsBytes(bits));
            bits[0][n / 64] &= (1 << n % 64) - 1; // the rows end here, though not the other bits
            const keep: []const u64 = if (how & 1 != 0) &bits[0] else &.{};
            const valid: []const u64 = if (how & 2 != 0) &bits[1] else &.{};
            for (keys, others, 0..) |*key, *other, lane| {
                const there = c.isSet(keep, lane) and c.isSet(valid, lane);
                key.* = if (there) one[0] +% @as(i64, @bitCast(random.uintAtMost(u64, one[1]))) else @bitCast(random.int(u64));
                other.* = random.uintLessThan(u8, 3);
            }
            const positions = try a.alloc(c.Position, if (how == 4) n else 0);
            for (positions, 0..) |*at, lane| at.* = .{ .segment = nth, .row = (segment.len - i) * n - lane };
            tile.* = .{ .segment = nth, .first = i * n, .len = n, .positions = positions, .keep = keep, .columns = try a.dupe(c.Column, &.{
                .{ .valid = valid, .data = .{ .int = keys } },
                .{ .data = .{ .int = others } },
            }) };
        };
        for ([_]usize{ 1, 2 }) |width| for ([_]usize{ 1, 2 }) |totals| for ([_]usize{ 1, 3 }) |workers| {
            // Room for no codes, for those of a tile but not for all groups, and for everything.
            for ([_]usize{ 0, workers << 18, 1 << 40 }) |bytes| {
                var got: [2]c.Tile = undefined;
                for ([_]bool{ false, true }, &got) |coded, *out| {
                    shapes.forget();
                    const step: c.Step = .{
                        .relation = .of(0),
                        .inputs = &.{},
                        .schema = try std.mem.concat(a, c.Field, &.{ numbers[0..width], numbers[2 .. 2 + totals] }),
                        .op = .{ .group = .{
                            .keys = ([_]c.ProgramId{ .of(0), .of(1) })[0..width],
                            .totals = ([_]c.Total{ .{ .keep = .count }, .{ .keep = .int, .arg = .of(1) } })[0..totals],
                            .loop = if (coded) .coded else .general,
                        } },
                    };
                    const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = bytes }, workers, evaluator);
                    defer store.deinit(store.ctx);
                    for (tiles, 0..) |segment, nth| {
                        const worker = store.worker(store.ctx, nth % workers);
                        for (segment) |tile| _ = try worker.tile(worker.ctx, tile);
                        _ = try worker.endSegment(worker.ctx, nth, null);
                    }
                    if (coded and bytes > 0 and width == 1) {
                        try t.expectEqual(how < 4, shapes.rowsBy(.group_by_code) + shapes.rowsBy(.group_shared_by_code) > 0);
                        try t.expectEqual(how < 4 and totals == 1, shapes.rowsBy(.group_counted) > 0);
                        if (how == 0 and workers == 3 and bytes < 1 << 40) try t.expect(shapes.rowsBy(.group_shared_by_code) > 0);
                    }
                    // With another key they are looked up as before.
                    if (coded and width == 2) for ([_]shapes.Path{ .group_by_code, .group_shared_by_code, .group_by_pair }) |path|
                        try t.expectEqual(0, shapes.rowsBy(path));
                    try drain(store, workers);
                    const table = (try store.seal(store.ctx)).sealed.groups;
                    const indices = try a.alloc(usize, table.len);
                    for (indices, 0..) |*index, i| index.* = i;
                    out.* = try table.gather(table.ctx, indices, .{ .allocator = a, .bytes = 0 });
                }
                try t.expectEqual(got[0].len, got[1].len);
                for (0..got[0].len) |i| for (got[0].columns, got[1].columns) |want, is|
                    try expectValue(rows.value(want, i), is, i);
            }
        };
    }
}

test "a key in codes has the right totals once there are too many groups for each worker to have its own" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const len = 8192;
    const different = 4000;
    // Every segment has all the keys, each time with other codes, and no NULL. No row is left out.
    const segments = 16;
    const tiles = try a.alloc(c.Tile, segments);
    const names_ = try a.alloc(c.Text, different);
    for (names_, 0..) |*name, i| name.* = try std.fmt.allocPrint(a, "key number {d}", .{i});
    var count: [different]i64 = @splat(0);
    var sum: [different]i128 = @splat(0);
    var in_order: std.ArrayList(usize) = .empty;
    var prng = std.Random.DefaultPrng.init(5);
    for (tiles, 0..) |*tile, segment| {
        const codes = try a.alloc(u32, len);
        const v = try a.alloc(i64, len);
        const values = try a.dupe(c.Text, names_);
        std.mem.rotate(c.Text, values, segment);
        for (codes, v, 0..) |*code, *x, i| {
            code.* = prng.random().uintLessThan(u32, different);
            x.* = @intCast(segment * len + i);
            const key = (code.* + segment) % different;
            if (count[key] == 0) try in_order.append(a, key);
            count[key] += 1;
            sum[key] += x.*;
        }
        tile.* = .{ .segment = segment, .len = len, .columns = try a.dupe(c.Column, &.{
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = codes, .id = 0 } } },
            .{ .data = .omitted },
            .{ .data = .{ .int = v } },
        }) };
    }
    var plans: [2]c.Step = .{ by(1, .coded), by(1, .coded) };
    for (&plans, [_]struct { usize, usize }{ .{ 0, 1 }, .{ 0, 3 } }) |*plan, range| {
        plan.schema = try std.mem.concat(a, c.Field, &.{ schema[0..1], schema[2 + range[0] .. 2 + range[1]] });
        plan.op.group.totals = by_two.op.group.totals[range[0]..range[1]];
    }
    // The first is enough for the codes and not for the groups, the second for both.
    for (plans) |plan| for ([_]usize{ 1, 2, 8, 32 }) |workers| for ([_]usize{ workers << 19, 1 << 40 }) |bytes| {
        const store = try group.start(plan, &.{}, .{ .allocator = t.allocator, .bytes = bytes }, workers, evaluator);
        defer store.deinit(store.ctx);
        for (tiles, 0..) |tile, segment| {
            const worker = store.worker(store.ctx, segment % workers);
            // In halves, since a worker notices only within a tile that it has too many.
            for ([_]usize{ 0, len / 2 }) |from| {
                const some = halfOf(try a.create([3]c.Column), tile, from);
                _ = try worker.tile(worker.ctx, some);
            }
            _ = try worker.endSegment(worker.ctx, segment, null);
        }
        try drain(store, workers);
        const table = (try store.seal(store.ctx)).sealed.groups;
        try t.expectEqual(different, table.len);
        const indices = try a.alloc(usize, table.len);
        for (indices, 0..) |*index, i| index.* = i;
        const got = try table.gather(table.ctx, indices, .{ .allocator = a, .bytes = 0 });
        for (in_order.items, 0..) |key, i| {
            try expectValue(.{ .bytes = names_[key] }, got.columns[0], i);
            try expectValue(.{ .int = count[key] }, got.columns[1], i);
            if (got.columns.len > 2) try expectValue(.{ .wide = sum[key] }, got.columns[3], i);
        }
    };
}

/// Half of a tile of that test, from a row on.
fn halfOf(columns: *[3]c.Column, tile: c.Tile, from: usize) c.Tile {
    const n = tile.len / 2;
    var out = tile;
    var codes = tile.columns[0].data.dictionary;
    codes.codes = codes.codes[from..][0..n];
    columns.* = .{
        .{ .data = .{ .dictionary = codes } },
        .{ .data = .omitted },
        .{ .data = .{ .int = tile.columns[2].data.int[from..][0..n] } },
    };
    out.columns = columns;
    out.len = n;
    out.first = from;
    return out;
}

test "a dictionary that goes on in the next tile keeps its groups, but no other does" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Tile = struct { segment: u64, id: ?u64, values: []const c.Text, codes: []const u32 };
    const tiles = [_]Tile{
        .{ .segment = 0, .id = 0, .values = &.{ "a", "b", "c" }, .codes = &.{ 0, 1 } },
        .{ .segment = 0, .id = 0, .values = &.{ "a", "b", "c" }, .codes = &.{ 1, 2 } },
        .{ .segment = 0, .id = 1, .values = &.{ "c", "a" }, .codes = &.{ 0, 1 } },
        .{ .segment = 0, .id = null, .values = &.{ "b", "c" }, .codes = &.{ 0, 1 } },
        .{ .segment = 0, .id = null, .values = &.{ "d", "b" }, .codes = &.{ 0, 1 } },
        .{ .segment = 0, .id = 1, .values = &.{ "c", "a" }, .codes = &.{ 1, 1 } },
        // Another file may use the name again.
        .{ .segment = 1, .id = 1, .values = &.{ "e", "f", "a" }, .codes = &.{ 0, 1, 2 } },
    };
    const store = try group.start(by(1, .coded), &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1, evaluator);
    defer store.deinit(store.ctx);
    const worker = store.worker(store.ctx, 0);
    var first: u64 = 0;
    for (tiles) |tile| {
        const key: c.Dictionary = .{ .values = .{ .bytes = tile.values }, .codes = tile.codes, .id = tile.id };
        const ones = try a.alloc(i64, tile.codes.len);
        @memset(ones, 1);
        const doubles = try a.alloc(f64, tile.codes.len);
        @memset(doubles, 1);
        const n = tile.codes.len;
        const columns: []const c.Column = &.{
            .{ .data = .{ .dictionary = key } }, .{ .data = .{ .int = ones } },
            .{ .data = .{ .int = ones } },       .{ .data = .{ .double = doubles } },
        };
        _ = try worker.tile(worker.ctx, .{ .columns = columns, .len = n, .segment = tile.segment, .first = first });
        first += n;
    }
    try drain(store, 1);
    const table = (try store.seal(store.ctx)).sealed.groups;
    try t.expectEqual(6, table.len);
    const got = try table.gather(table.ctx, &.{ 0, 1, 2, 3, 4, 5 }, .{ .allocator = a, .bytes = 0 });
    for ([_]c.Text{ "a", "b", "c", "d", "e", "f" }, [_]i64{ 5, 4, 3, 1, 1, 1 }, 0..) |text, count, i| {
        try expectValue(.{ .bytes = text }, got.columns[0], i);
        try expectValue(.{ .int = count }, got.columns[1], i);
    }
}

test "without keys there is one group, over no rows too" {
    const step = withoutKeys(0, 3);
    var prng = std.Random.DefaultPrng.init(4);
    const some = [_]Row{
        .{ .name = 1, .size = null, .v = 4, .d = 0, .kept = true },
        .{ .name = 1, .size = 2, .v = null, .d = 0, .kept = true },
    };
    for ([_]usize{ 1, 2, 3, 5, 8 }) |workers| for ([_][]const Row{ &.{}, &some }) |input| {
        const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 0 }, workers, evaluator);
        defer store.deinit(store.ctx);
        const table = (try feed(store, input, 1, workers, prng.random())).sealed.groups;
        try t.expectEqual(1, table.len);
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const got = try table.gather(table.ctx, &.{0}, .{ .allocator = arena.allocator(), .bytes = 0 });
        try expectValue(.{ .int = @intCast(input.len) }, got.columns[0], 0);
        try expectValue(if (input.len > 0) .{ .wide = 4 } else null, got.columns[2], 0);
    };
}

test "integers add up past 64 bits" {
    const step = withoutKeys(2, 3);
    const big = std.math.maxInt(i64);
    var prng = std.Random.DefaultPrng.init(5);
    const input: [3]Row = @splat(.{ .name = 1, .size = null, .v = big, .d = 0, .kept = true });
    for ([_]usize{ 1, 3 }) |workers| {
        const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 0 }, workers, evaluator);
        defer store.deinit(store.ctx);
        const table = (try feed(store, &input, 1, workers, prng.random())).sealed.groups;
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const got = try table.gather(table.ctx, &.{0}, .{ .allocator = arena.allocator(), .bytes = 0 });
        try expectValue(.{ .wide = 3 * @as(i128, big) }, got.columns[0], 0);
    }
}

fn small(a: std.mem.Allocator, step: c.Step, start: c.Start, bytes: usize) !void {
    var prng = std.Random.DefaultPrng.init(6);
    const random = prng.random();
    var input: [40]Row = undefined;
    for (&input) |*row| row.* = randomRow(random, step.schema.len > 2);
    const store = try start(step, &.{}, .{ .allocator = a, .bytes = bytes }, 2, evaluator);
    defer store.deinit(store.ctx);
    _ = try feed(store, &input, 9, 2, random);
}

const by_name: c.Schema = &.{ schema[0], schema[2] };
fn countOf(wanted: usize) c.Step {
    const plan: c.GroupPlan = .{
        .keys = &.{.of(0)},
        .totals = &.{.{ .keep = .count }},
        .loop = .{ .candidates = wanted },
    };
    return .{ .relation = .of(0), .inputs = &.{}, .schema = by_name, .op = .{ .group = plan } };
}

test "running out of memory anywhere in a grouping loses nothing" {
    const all = std.math.maxInt(usize);
    try t.checkAllAllocationFailures(t.allocator, small, .{ by_two, group.start, all });
    try t.checkAllAllocationFailures(t.allocator, small, .{ by_two, group.start, 0 }); // with groups in common
    try t.checkAllAllocationFailures(t.allocator, small, .{ by(2, .coded), group.start, all });
    try t.checkAllAllocationFailures(t.allocator, small, .{ countOf(1), candidates.start, all });
}

/// `texts[i]` stands `counts[i]` times in a segment of its own dictionary.
fn countIn(store: c.RunningStep, segment: u64, texts: []const c.Text, counts: []const usize, nulls: usize) !c.Reply {
    return countInTiles(store, segment, texts, counts, nulls, 1, null);
}

test "whether rows are read twice goes by how much they add to the groups, texts included" {
    const per_tile = 1000;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // Keys that come so many times each, of so many bytes. If more is added for each row, it takes less to begin again.
    // Only the first one comes more often, so all others can be left out then.
    for ([_]struct { times: usize, length: usize, twice: bool }{
        .{ .times = 1, .length = 7, .twice = true },
        .{ .times = 16, .length = 7, .twice = false },
        .{ .times = 16, .length = 507, .twice = true },
    }) |case| {
        const st = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{ .{ .name = "k", .meaning = .text }, .{ .name = "n", .meaning = c.Meaning.int64 } },
            .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .count }},
                .answers = &.{.{ .of = 0, .as = .itself }},
                .few = .{ .rows = 0, .total = 0, .wanted = 1, .alone = false },
            } },
        }, &.{}, .{ .allocator = t.allocator, .bytes = 32 << 20 }, 1, evaluator);
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        const twice = for (0..1000) |n| {
            _ = arena.reset(.retain_capacity);
            const texts = try arena.allocator().alloc(c.Text, per_tile);
            for (texts, n * per_tile..) |*text, i| {
                const all = try arena.allocator().alloc(u8, case.length);
                @memset(all, 'x');
                _ = try std.fmt.bufPrint(all, "{d:0>7}", .{(i -| 2 * case.times) / case.times});
                text.* = all;
            }
            const reply = try w.tile(w.ctx, .{
                .segment = n,
                .len = per_tile,
                .columns = &.{.{ .data = .{ .bytes = texts } }},
            });
            if (reply.flow == .not_proven) break true;
        } else false;
        errdefer std.debug.print("{d} times {d} bytes\n", .{ case.times, case.length });
        try t.expectEqual(case.twice, twice);
    }
}

test "rows aren't read twice if the counts can leave out too few of the groups" {
    const per_tile = 1000;
    const all = 1000 * per_tile;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // The rows of a key stand together: first some keys with `most` rows each, and then the others in turn with as many as
    // `each` says. A group takes a few hundred bytes, so it isn't worth it only if most of them would be made again.
    for ([_]struct {
        first: usize = 0,
        most: usize = 0,
        each: [2]usize,
        wanted: usize = 20,
        alone: bool = false,
        rows: u64 = all,
        coming: u64 = std.math.maxInt(u64),
        twice: bool,
    }{
        .{ .each = .{ 1, 1 }, .twice = false },
        .{ .each = .{ 2, 2 }, .twice = false },
        .{ .each = .{ 7, 7 }, .twice = false },
        // Fewer keys than are wanted come more often, so the last one wanted is like all others.
        .{ .first = 19, .most = 50, .each = .{ 7, 7 }, .twice = false },
        .{ .first = 20, .most = 50, .each = .{ 7, 7 }, .twice = true },
        // Half of them can be left out.
        .{ .each = .{ 3, 2 }, .twice = true },
        // But not if nearly all groups are there once it is asked.
        .{ .each = .{ 3, 2 }, .rows = 1000, .twice = false },
        // Whether it takes less time goes by all rows of the files, however few of them are to be read.
        .{ .each = .{ 3, 2 }, .coming = 500, .twice = true },
        // The groups of so many rows don't fit into the memory. Those of the rows to be read may take little of it.
        .{ .each = .{ 1, 1 }, .rows = 100 * all, .twice = true },
        .{ .each = .{ 1, 1 }, .rows = 100 * all, .coming = all, .twice = true },
        .{ .each = .{ 1, 1 }, .rows = 100 * all, .coming = all / 4, .twice = false },
        // Of those with a single row only the first ones are made.
        .{ .each = .{ 1, 1 }, .alone = true, .twice = true },
        .{ .each = .{ 2, 2 }, .alone = true, .twice = false },
        // One key that comes twice stands for many in all rows, but not for so many.
        .{ .first = 1, .most = 2, .each = .{ 1, 1 }, .twice = true },
        .{ .first = 1, .most = 2, .each = .{ 1, 1 }, .wanted = all, .twice = false },
    }) |case| {
        errdefer std.debug.print("{any}\n", .{case});
        const st = try group.startWith(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{ .{ .name = "k", .meaning = .text }, .{ .name = "n", .meaning = c.Meaning.int64 } },
            .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .count }},
                .answers = &.{.{ .of = 0, .as = .itself }},
                .few = .{ .rows = 999, .total = 0, .wanted = case.wanted, .alone = case.alone },
                .size = .{ .rows = case.rows, .segments = 1 },
            } },
        }, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 30 }, 1, evaluator, .{
            .own = 128 << 10,
            .lists = null,
            .cache = 32 << 10,
        });
        defer st.deinit(st.ctx);
        try st.expects.?(st.ctx, case.coming);
        const w = st.worker(st.ctx, 0);
        var key: usize = 0;
        var left: usize = if (case.first > 0) case.most else case.each[0];
        const twice = for (0..20) |n| {
            _ = arena.reset(.retain_capacity);
            const texts = try arena.allocator().alloc(c.Text, per_tile);
            for (texts) |*text| {
                if (left == 0) {
                    key += 1;
                    left = if (key < case.first) case.most else case.each[key % 2];
                }
                left -= 1;
                const long = try arena.allocator().alloc(u8, 300);
                @memset(long, 'x');
                _ = try std.fmt.bufPrint(long, "{d:0>7}", .{key});
                text.* = long;
            }
            const reply = try w.tile(w.ctx, .{
                .segment = n,
                .len = per_tile,
                .columns = &.{.{ .data = .{ .bytes = texts } }},
            });
            if (reply.flow == .not_proven) break true;
        } else false;
        try t.expectEqual(case.twice, twice);
    }
}

test "whether rows with codes are read twice goes by what they bring, and by all groups that a worker will have" {
    const per_tile = 4096;
    const all = 100 * per_tile;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // There are always more groups than the worker keeps to itself, and the first rows nearly all make one.
    for ([_]struct { keys: usize, different: u32, brings: bool, close: bool = false, twice: bool }{
        // To count a row by its code takes less than to read it again.
        .{ .keys = 1, .different = 6000, .brings = false, .twice = false },
        // A value goes to its group, wherever that is.
        .{ .keys = 1, .different = 6000, .brings = true, .twice = true },
        // Several keys take longer to read, so it depends on how many groups there will be. The first rows tell.
        .{ .keys = 2, .different = 80, .brings = false, .twice = false },
        .{ .keys = 2, .different = 80, .brings = true, .twice = false },
        .{ .keys = 2, .different = 500, .brings = false, .twice = true },
        .{ .keys = 2, .different = 500, .brings = true, .twice = true },
        // Each key has two rows, so none can be left out. The second is a tile later, when only its code is counted.
        .{ .keys = 1, .different = all / 2 + per_tile, .brings = false, .close = true, .twice = false },
        .{ .keys = 1, .different = all / 2 + per_tile, .brings = true, .close = true, .twice = false },
    }) |case| {
        errdefer std.debug.print("{any}\n", .{case});
        _ = arena.reset(.retain_capacity);
        const number: c.Field = .{ .name = "x", .meaning = c.Meaning.int64, .nullable = true };
        const totals: []const c.Total = &.{ .{ .keep = .count }, .{ .keep = .int, .arg = .of(2) } };
        const answers: []const c.Answer = &.{ .{ .of = 0, .as = .itself }, .{ .of = 1, .as = .itself } };
        const n = 1 + @as(usize, @intFromBool(case.brings));
        const st = try group.startWith(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = try a.dupe(c.Field, (&@as([4]c.Field, @splat(number)))[0 .. case.keys + n]),
            .op = .{ .group = .{
                .keys = (&[_]c.ProgramId{ .of(0), .of(1) })[0..case.keys],
                .totals = totals[0..n],
                .answers = answers[0..n],
                .loop = .coded,
                .few = .{ .rows = 0, .total = 0, .wanted = 1, .alone = case.close },
                .size = .{ .rows = all, .segments = 1 },
            } },
        }, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 30 }, 1, evaluator, .{
            .own = if (case.close) 1 << 20 else 128 << 10,
            .lists = null,
            .cache = if (case.close) 8 << 20 else 32 << 10,
        });
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        var random: std.Random.DefaultPrng = .init(7);
        const values = try a.alloc(i64, case.different);
        for (values, 0..) |*value, i| value.* = @intCast(i * 1000);
        const twice = for (0..all / per_tile) |tile| {
            var columns: [3]c.Column = undefined;
            for (columns[0..2]) |*key| {
                const codes = try a.alloc(u32, per_tile);
                for (codes, tile * per_tile..) |*code, i|
                    code.* = if (case.close) @intCast(i - tile * per_tile / 2) else random.random().uintLessThan(u32, case.different);
                key.* = .{ .data = .{ .dictionary = .{ .values = .{ .int = values }, .codes = codes, .id = 1 } } };
            }
            const brought = try a.alloc(i64, per_tile);
            @memset(brought, 3);
            columns[2] = .{ .data = .{ .int = brought } };
            const reply = try w.tile(w.ctx, .{ .len = per_tile, .columns = &columns, .segment = 0, .first = tile * per_tile });
            if (reply.flow == .not_proven) break true;
        } else false;
        try t.expectEqual(case.twice, twice);
    }
}

/// The same segment as `parts` tiles or fewer. Each has a copy of the texts that is gone when the next one comes.
fn countInTiles(
    store: c.RunningStep,
    segment: u64,
    texts: []const c.Text,
    counts: []const usize,
    nulls: usize,
    parts: usize,
    id: ?u64,
) !c.Reply {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var codes: std.ArrayList(u32) = .empty;
    for (counts, 0..) |n, code| try codes.appendNTimes(a, @intCast(code), n);
    const present = codes.items.len;
    try codes.appendNTimes(a, 0, nulls);
    const valid = try a.alloc(u64, wordCount(codes.items.len));
    @memset(valid, 0);
    for (0..present) |i| setBit(valid, i);
    const worker = store.worker(store.ctx, segment % 2);
    // Every tile has all rows and keeps every `parts`th, so that each code is in as many of them as it can be.
    for (0..parts) |part| {
        var lent: std.heap.ArenaAllocator = .init(t.allocator);
        defer lent.deinit();
        const its_texts = try lent.allocator().alloc(c.Text, texts.len);
        for (its_texts, texts) |*text, from| text.* = try lent.allocator().dupe(u8, from);
        const keep = try lent.allocator().alloc(u64, valid.len);
        @memset(keep, 0);
        for (codes.items, 0..) |_, i| if (i % parts == part) setBit(keep, i);
        const dictionary: c.Dictionary = .{ .values = .{ .bytes = its_texts }, .codes = codes.items, .id = id };
        const names_of: c.Column = .{ .valid = valid, .data = .{ .dictionary = dictionary } };
        const reply = try worker.tile(worker.ctx, .{
            .columns = &.{names_of},
            .len = codes.items.len,
            .segment = segment,
            .first = part * codes.items.len,
            .keep = keep,
        });
        if (reply.flow != .next) return reply;
    }
    return worker.endSegment(worker.ctx, segment, null);
}

test "candidates are proven only if what was left out cannot win" {
    // One text is wanted, so a tile keeps 68. In the first segment `top` stands `lead` times, and 99 others once each.
    var texts: [100]c.Text = undefined;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (&texts, 0..) |*text, i| text.* = try std.fmt.allocPrint(arena.allocator(), "{d}", .{i});
    // Tiles of a segment that name their dictionary are counted together, so they make the same proof as a single tile.
    for ([_]usize{ 1, 2, 3, 4 }) |lead| for ([_]usize{ 1, 2, 3 }) |tiles| {
        const store = try candidates.start(countOf(1), &.{}, .{ .allocator = t.allocator, .bytes = 0 }, 2, evaluator);
        defer store.deinit(store.ctx);
        var counts: [100]usize = @splat(1);
        counts[0] = lead;
        // In each of two segments one row of any other text can have been left out: two in all.
        _ = try countInTiles(store, 0, &texts, &counts, 0, tiles, 4);
        counts[0] = 0;
        _ = try countInTiles(store, 1, &texts, &counts, 0, tiles, 4);
        switch (try store.seal(store.ctx)) {
            .sealed => |product| {
                try t.expect(lead > 2);
                try t.expect(product.groups.len >= 68);
            },
            .not_proven => |reason| {
                try t.expect(lead <= 2);
                try t.expectEqual(.proof, reason);
            },
            .streamed => unreachable,
        }
    };
}

test "candidates count a dictionary that goes on, and never two that only have the same name" {
    // The three texts have seven rows each, and NULL has four: it is only among the largest if there may be four of them.
    for ([_]?u64{ null, 0, 9 }) |id| for ([_]usize{ 1, 2, 5 }) |tiles| for ([_][2]usize{ .{ 1, 3 }, .{ 3, 3 }, .{ 4, 4 } }) |case| {
        const wanted, const len = case;
        const store = try candidates.start(countOf(wanted), &.{}, .{ .allocator = t.allocator, .bytes = 0 }, 2, evaluator);
        defer store.deinit(store.ctx);
        _ = try countInTiles(store, 0, &.{ "x", "y", "z" }, &.{ 4, 1, 0 }, 3, tiles, id);
        _ = try countInTiles(store, 2, &.{ "z", "x", "y" }, &.{ 7, 2, 1 }, 1, tiles, id); // the same worker
        _ = try countInTiles(store, 3, &.{ "y", "x" }, &.{ 5, 1 }, 0, tiles, id);
        const table = (try store.seal(store.ctx)).sealed.groups;
        try t.expectEqual(len, table.len);
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const got = try table.gather(table.ctx, (&[_]usize{ 0, 1, 2, 3 })[0..len], .{ .allocator = arena.allocator(), .bytes = 0 });
        for (0..len) |i| {
            const want: i64 = if (rows.value(got.columns[0], i)) |text| switch (text.bytes[0]) {
                'z' => 0 + 7,
                'x' => 4 + 2 + 1,
                else => 1 + 1 + 5,
            } else null_rows: {
                try t.expectEqual(4, wanted);
                break :null_rows 3 + 1;
            };
            try expectValue(.{ .int = want }, got.columns[1], i);
        }
    };
}

test "candidates need a dictionary that names each text once, and count NULL as a key" {
    const start = candidates.start;
    const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 0 };
    {
        const store = try start(countOf(1), &.{}, lease, 2, evaluator);
        defer store.deinit(store.ctx);
        try t.expectEqual(.proof, (try countIn(store, 0, &.{ "a", "b", "a" }, &.{ 1, 1, 1 }, 0)).flow.not_proven);
        const worker = store.worker(store.ctx, 0);
        const plain: c.Tile = .{ .columns = &.{.{ .data = .{ .bytes = &.{ "a", "a" } } }}, .len = 2 };
        try t.expectEqual(.proof, (try worker.tile(worker.ctx, plain)).flow.not_proven);
    }
    const store = try start(countOf(3), &.{}, lease, 2, evaluator);
    defer store.deinit(store.ctx);
    _ = try countIn(store, 0, &.{ "", "b" }, &.{ 2, 0 }, 5);
    _ = try countIn(store, 1, &.{ "b", "" }, &.{ 1, 1 }, 1);
    const table = (try store.seal(store.ctx)).sealed.groups;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const got = try table.gather(table.ctx, &.{ 0, 1, 2 }, .{ .allocator = arena.allocator(), .bytes = 0 });
    try t.expectEqual(3, table.len);
    for (0..3) |i| {
        const key = rows.value(got.columns[0], i);
        const want: i64 = if (key) |text| (if (text.bytes.len == 0) 3 else 1) else 6;
        try expectValue(.{ .int = want }, got.columns[1], i);
    }
}

test "the sum of nothing is NULL, and one of integers goes past 64 bits" {
    const totals = @import("totals.zig");
    const a = t.allocator;
    try t.expectEqual(null, try (totals.Int{}).value());
    try t.expectEqual(null, try (totals.Wide{}).value());
    try t.expectEqual(null, try (totals.Double{}).value());

    var many: totals.Int = .{};
    try many.add(a, std.math.maxInt(i64));
    var one: totals.Int = .{};
    try one.addAll(a, &.{ 3, -2 });
    try many.merge(a, &one);
    try t.expectEqual(1 << 63, (try many.value()).?.wide);
}

test "a group of two parts begins where its first row is, whichever part had it" {
    const groups = @import("group_table.zig");
    const a = t.allocator;
    const layout: groups.Layout = try .init(a, by_name[0..1], &.{.{ .keep = .count }}, &.{}, false);
    defer layout.deinit(a);
    const key: []const c.Column = &.{.{ .data = .{ .bytes = &.{"a"} } }};
    for ([_]u64{ 0, 1 }) |early| {
        var part: groups.Part = .init(a, &layout);
        defer part.deinit();
        var other: groups.Part = .init(a, &layout);
        defer other.deinit();
        part.total(.count, 0, try part.findOne(key, 0, 7, .{ .segment = 1 - early, .row = 5 })).n = 3;
        other.total(.count, 0, try other.findOne(key, 0, 7, .{ .segment = early, .row = 5 })).n = 4;
        try part.takeRange(&other, 0, 1);
        try t.expectEqual(1, part.len());
        try t.expectEqual(c.Position{ .segment = 0, .row = 5 }, part.positions.items[0]);
        try expectValue(.{ .int = 7 }, .{ .data = .{ .int = &.{part.value(1, 0).?.int} } }, 0);
    }
}

test "an answer is the same in a column of many groups as by itself, whatever it adds to each value" {
    const groups = @import("group_table.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const given = [_][]const i64{ &.{ 10, -3, 4 }, &.{}, &.{ std.math.maxInt(i64), 1 }, &.{-5} };
    const adds = [_]i64{ 0, 1, -3, std.math.maxInt(i64) };
    const kinds = [_]@FieldType(c.Answer, "as"){ .itself, .mean, .double_sum };
    var answers: [adds.len * kinds.len]c.Answer = undefined;
    var result: [1 + answers.len]c.Field = undefined;
    result[0] = by_name[0];
    for (&answers, result[1..], 0..) |*answer, *field, i| {
        answer.* = .{ .of = 0, .count = 1, .plus = adds[i / kinds.len], .as = kinds[i % kinds.len] };
        field.* = .{ .name = "", .nullable = true, .meaning = if (answer.as == .itself) .int128 else .{ .float = .f64 } };
    }
    for ([_]bool{ false, true }) |apart| {
        const layout: groups.Layout = try .init(a, by_name[0..1], &.{ .{ .keep = .int, .arg = .of(0) }, .{ .keep = .count, .arg = .of(0) } }, &answers, apart);
        var part: groups.Part = .init(a, &layout);
        for (given, 0..) |values, n| {
            const group_ = try part.findOne(&.{.{ .data = .{ .bytes = names[n .. n + 1] } }}, 0, 7 + n, .{ .segment = 0, .row = n });
            try part.total(.int, 0, group_).addAll(a, values);
            part.total(.count, 1, group_).n = values.len;
        }
        try part.finish();
        const tile = try part.tile(a, &result, 0, given.len);
        for (answers, tile.columns[1..], 1..) |answer, got, n| for (given, 0..) |values, i| {
            errdefer std.debug.print("{t} plus {d} of {any}\n", .{ answer.as, answer.plus, values });
            var sum: i128 = 0;
            for (values) |x| sum += @as(i128, x) + answer.plus;
            const want: ?rows.Value = if (values.len == 0) null else switch (answer.as) {
                .itself => .{ .wide = sum },
                .mean => .{ .double = @as(f64, @floatFromInt(sum)) / @as(f64, @floatFromInt(values.len)) },
                else => .{ .double = @floatFromInt(sum) },
            };
            try expectValue(want, got, i);
            try t.expectEqual(want, part.value(n, i));
        };
    }
}

test "MIN, MAX on all five lanes (bool, int, wide, double NaN/-0.0, bytes) and AVG with shared totals" {
    const totals = @import("totals.zig");
    const a = t.allocator;

    // 1. Float MIN/MAX total order: NaN loses in MIN, wins in MAX; -0.0 beats +0.0 in MIN, +0.0 beats -0.0 in MAX.
    {
        var lo: totals.ExtremeDouble(false) = .{};
        var hi: totals.ExtremeDouble(true) = .{};
        try t.expectEqual(@as(?rows.Value, null), try lo.value());
        try t.expectEqual(@as(?rows.Value, null), try hi.value());
        try lo.add(a, std.math.nan(f64));
        try lo.add(a, 0.0);
        try lo.add(a, -0.0);
        try t.expectEqual(@as(u64, @bitCast(@as(f64, -0.0))), @as(u64, @bitCast((try lo.value()).?.double)));

        try hi.add(a, -0.0);
        try hi.add(a, 0.0);
        try t.expectEqual(@as(u64, @bitCast(@as(f64, 0.0))), @as(u64, @bitCast((try hi.value()).?.double)));
        try hi.add(a, std.math.nan(f64));
        try t.expect(std.math.isNan((try hi.value()).?.double));

        var only_nan: totals.ExtremeDouble(false) = .{};
        try only_nan.addAll(a, &.{ std.math.nan(f64), std.math.nan(f64) });
        try t.expect(std.math.isNan((try only_nan.value()).?.double));

        // Every other value comes back as it was, and of any two the same one wins, whichever comes first.
        const inf = std.math.inf(f64);
        const large = std.math.floatMax(f64);
        const tiny = std.math.floatTrueMin(f64);
        const ordered = [_]f64{ -inf, -large, -1.5, -tiny, -0.0, 0.0, tiny, 1.5, large, inf };
        for (ordered, 0..) |x, i| for (ordered, 0..) |y, j| {
            var least: totals.ExtremeDouble(false) = .{};
            var most: totals.ExtremeDouble(true) = .{};
            try least.addAll(a, &.{ x, y });
            try most.add(a, x);
            try most.merge(a, &.{});
            try most.addAll(a, &.{y});
            const bits = [_]f64{ (try least.value()).?.double, (try most.value()).?.double };
            try t.expectEqual(@as(u64, @bitCast(ordered[@min(i, j)])), @as(u64, @bitCast(bits[0])));
            try t.expectEqual(@as(u64, @bitCast(ordered[@max(i, j)])), @as(u64, @bitCast(bits[1])));
        };
    }

    // 2. Boolean MIN/MAX (`bool_and` / `bool_or`) across add, addAll, merge, empty.
    {
        var bmin: totals.ExtremeBool(false) = .{};
        var bmax: totals.ExtremeBool(true) = .{};
        try t.expectEqual(@as(?rows.Value, null), try bmin.value());
        try t.expectEqual(@as(?rows.Value, null), try bmax.value());
        try bmin.addAll(a, &.{ true, true });
        try t.expectEqual(true, (try bmin.value()).?.boolean);
        var bmin2: totals.ExtremeBool(false) = .{};
        try bmin2.add(a, false);
        try bmin.merge(a, &bmin2);
        try t.expectEqual(false, (try bmin.value()).?.boolean);

        try bmax.addAll(a, &.{ false, false });
        try t.expectEqual(false, (try bmax.value()).?.boolean);
        var bmax2: totals.ExtremeBool(true) = .{};
        try bmax2.add(a, true);
        try bmax.merge(a, &bmax2);
        try t.expectEqual(true, (try bmax.value()).?.boolean);
    }

    // 3. Bytes MIN/MAX: empty string, shrinking/growing capacity reuse, merge, and OOM at every allocation.
    {
        const RunBytes = struct {
            fn run(memory: std.mem.Allocator) !void {
                var arena: std.heap.ArenaAllocator = .init(memory);
                defer arena.deinit();
                const alloc = arena.allocator();
                var lo: totals.ExtremeBytes(false) = .{};
                var hi: totals.ExtremeBytes(true) = .{};

                try lo.addAll(alloc, &.{ "zebra", "middle", "alpha_long_string" });
                try lo.add(alloc, "ab");
                try lo.add(alloc, "");
                try t.expectEqualStrings("", (try lo.value()).?.bytes);

                try hi.add(alloc, "");
                try hi.add(alloc, "a");
                try hi.add(alloc, "zzzz_much_longer_text_value");
                var hi2: totals.ExtremeBytes(true) = .{};
                try hi2.add(alloc, "zzzz_z");
                try hi.merge(alloc, &hi2);
                try t.expectEqualStrings("zzzz_z", (try hi.value()).?.bytes);
            }
        };
        try t.checkAllAllocationFailures(a, RunBytes.run, .{});
    }

    // 4. Grouped MIN/MAX/AVG across general, coded, no-keys, and shared-part handOver (`bytes = 0`),
    //    verifying AVG(DECIMAL(38,0)) succeeds when SUM(M, M) exceeds 38 digits (`M = 9e37`).
    {
        const M: i128 = 90_000_000_000_000_000_000_000_000_000_000_000_000; // 9 * 10^37
        const out_schema: c.Schema = &.{
            .{ .name = "k", .meaning = c.Meaning.int64 },
            .{ .name = "sum_i", .meaning = c.Meaning.int128, .nullable = true },
            .{ .name = "avg_i", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "min_s", .meaning = .text, .nullable = true },
            .{ .name = "max_s", .meaning = .text, .nullable = true },
            .{ .name = "avg_d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
            .{ .name = "avg_d9", .meaning = .{ .decimal = .{ .precision = 13, .scale = 6 } }, .nullable = true },
            .{ .name = "min_w", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
            .{ .name = "max_w", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
        };
        // Notice total 0 (.int on col 1) is SHARED by both `sum_i` and `avg_i`!
        const step_spec: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = out_schema,
            .op = .{
                .group = .{
                    .keys = &.{.of(0)},
                    .totals = &.{
                        .{ .keep = .int, .arg = .of(1) }, // 0: sum(i)
                        .{ .keep = .count, .arg = .of(1) }, // 1: count(i)
                        .{ .keep = .min_bytes, .arg = .of(2) }, // 2: min(s)
                        .{ .keep = .max_bytes, .arg = .of(2) }, // 3: max(s)
                        .{ .keep = .wide, .arg = .of(3) }, // 4: DecSum(d38) — AVG only (SUM would overflow!)
                        .{ .keep = .int, .arg = .of(4) }, // 5: sum(d9)
                        .{ .keep = .count, .arg = .of(4) }, // 6: count(d9)
                        .{ .keep = .min_wide, .arg = .of(3) }, // 7: min(d38)
                        .{ .keep = .max_wide, .arg = .of(3) }, // 8: max(d38)
                    },
                    .answers = &.{
                        .{ .of = 0, .as = .itself },
                        .{ .of = 0, .count = 1, .as = .mean },
                        .{ .of = 2, .as = .itself },
                        .{ .of = 3, .as = .itself },
                        .{ .of = 4, .as = .{ .dec_mean = .{ .shift = 0, .narrow = false } } },
                        .{ .of = 5, .count = 6, .as = .{ .dec_mean = .{ .shift = 4, .narrow = true } } },
                        .{ .of = 7, .as = .itself },
                        .{ .of = 8, .as = .itself },
                    },
                },
            },
        };

        for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 0, 1 << 20 }) |mem| {
            const st = try group.start(step_spec, &.{}, .{ .allocator = a, .bytes = mem }, workers, evaluator);
            defer st.deinit(st.ctx);

            // Tile 0 on worker 0: key 1 with (10, "b", M, 100), key 2 with all NULLs!
            const k0 = [_]i64{ 1, 2 };
            const iv0 = [_]i64{ 10, 0 };
            const s0 = [_]c.Text{ "b", "" };
            const w0_vals = [_]i128{ M, 0 };
            const d9_0 = [_]i64{ 100, 0 }; // 1.00
            const v0 = [_]u64{0b01};
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{
                    .{ .data = .{ .int = &k0 } },
                    .{ .valid = &v0, .data = .{ .int = &iv0 } },
                    .{ .valid = &v0, .data = .{ .bytes = &s0 } },
                    .{ .valid = &v0, .data = .{ .wide = &w0_vals } },
                    .{ .valid = &v0, .data = .{ .int = &d9_0 } },
                },
                .len = 2,
                .segment = 0,
            });
            // Tile 1 on last worker: key 1 with (20, "a", M, 200) -> avg_i = 15.0, avg_d38 = M, avg_d9 = 1.500000 (1500000)!
            const k1 = [_]i64{1};
            const iv1 = [_]i64{20};
            const s1 = [_]c.Text{"a"};
            const w1_vals = [_]i128{M};
            const d9_1 = [_]i64{200}; // 2.00
            const lw = st.worker(st.ctx, workers - 1);
            _ = try lw.tile(lw.ctx, .{
                .columns = &.{
                    .{ .data = .{ .int = &k1 } },
                    .{ .data = .{ .int = &iv1 } },
                    .{ .data = .{ .bytes = &s1 } },
                    .{ .data = .{ .wide = &w1_vals } },
                    .{ .data = .{ .int = &d9_1 } },
                },
                .len = 1,
                .segment = 1,
            });

            try drain(st, workers);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 2), tbl.len);

            var arena: std.heap.ArenaAllocator = .init(a);
            defer arena.deinit();
            const got = try tbl.gather(tbl.ctx, &.{ 0, 1 }, .{ .allocator = arena.allocator(), .bytes = 0 });
            // Group 0: key 1
            try expectValue(.{ .int = 1 }, got.columns[0], 0);
            try expectValue(.{ .wide = 30 }, got.columns[1], 0);
            try expectValue(.{ .double = 15.0 }, got.columns[2], 0);
            try expectValue(.{ .bytes = "a" }, got.columns[3], 0);
            try expectValue(.{ .bytes = "b" }, got.columns[4], 0);
            try expectValue(.{ .wide = M }, got.columns[5], 0);
            try expectValue(.{ .int = 1_500_000 }, got.columns[6], 0);
            try expectValue(.{ .wide = M }, got.columns[7], 0);
            try expectValue(.{ .wide = M }, got.columns[8], 0);
            // Group 1: key 2 (all NULLs)
            try expectValue(.{ .int = 2 }, got.columns[0], 1);
            for (1..9) |ci| try expectValue(null, got.columns[ci], 1);
        };
    }
}

test "FILTER: nullable predicate, all-filtered group preserved, masked arg eval avoids spurious errors" {
    const a = t.allocator;
    // Evaluator where program 3 (`100 / x` on col 1) errors DivisionByZero if any active lane has col 1 == 0.
    const GuardedEval = struct {
        fn eval(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, lease: c.Lease) anyerror!c.Column {
            if (id.index() < 3) return tile.columns[id.index()];
            const xs = tile.columns[1].data.int;
            const out = try lease.allocator.alloc(i64, tile.len);
            for (0..tile.len) |i| {
                if (!rows.valid(tile.keep, i)) {
                    out[i] = 0;
                    continue;
                }
                if (xs[i] == 0) return error.DivisionByZero;
                out[i] = @divTrunc(@as(i64, 100), xs[i]);
            }
            return .{ .valid = tile.columns[1].valid, .data = .{ .int = out } };
        }
    };
    const guarded: c.Evaluator = .{ .ctx = &{}, .evaluate = GuardedEval.eval };

    const out_schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "cnt_all", .meaning = c.Meaning.int64 },
        .{ .name = "cnt_f", .meaning = c.Meaning.int64 },
        .{ .name = "sum_div_f", .meaning = c.Meaning.int128, .nullable = true },
        .{ .name = "avg_div_f", .meaning = c.Meaning.float64, .nullable = true },
    };
    // col 0: k (i64), col 1: x (i64), col 2: pred (bool, nullable), prog 3: 100 / x
    const step_spec: c.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = out_schema,
        .op = .{
            .group = .{
                .keys = &.{.of(0)},
                .totals = &.{
                    .{ .keep = .count }, // 0: count(*)
                    .{ .keep = .count, .filter = .of(2) }, // 1: count(*) FILTER (WHERE pred)
                    .{ .keep = .int, .arg = .of(3), .filter = .of(2) }, // 2: sum(100/x) FILTER (WHERE pred)
                    .{ .keep = .count, .arg = .of(3), .filter = .of(2) }, // 3: count(100/x) FILTER (WHERE pred)
                },
                .answers = &.{
                    .{ .of = 0, .as = .itself },
                    .{ .of = 1, .as = .itself },
                    .{ .of = 2, .as = .itself },
                    .{ .of = 2, .count = 3, .as = .mean },
                },
            },
        },
    };

    for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 0, 1 << 20 }) |mem| {
        const st = try group.start(step_spec, &.{}, .{ .allocator = a, .bytes = mem }, workers, guarded);
        defer st.deinit(st.ctx);

        // Tile 0: k=1 has x=5 (pred=true -> 20), x=0 (pred=false -> skipped!), x=0 (pred=NULL -> skipped!).
        //         k=2 has x=0 (pred=false -> group k=2 must STILL appear with cnt_all=1, cnt_f=0, sum=NULL!).
        const k0 = [_]i64{ 1, 1, 1, 2 };
        const x0 = [_]i64{ 5, 0, 0, 0 };
        const p0 = [_]bool{ true, false, true, false };
        const p0_valid = [_]u64{0b1011}; // row 2 pred is NULL!
        _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
            .columns = &.{
                .{ .data = .{ .int = &k0 } },
                .{ .data = .{ .int = &x0 } },
                .{ .valid = &p0_valid, .data = .{ .boolean = &p0 } },
            },
            .len = 4,
            .segment = 0,
        });

        // Tile 1: ALL rows filtered out (pred=false and x=0) — must not evaluate prog 3 at all!
        const k1 = [_]i64{ 2, 3 };
        const x1 = [_]i64{ 0, 0 };
        const p1 = [_]bool{ false, false };
        const w1 = st.worker(st.ctx, workers - 1);
        _ = try w1.tile(w1.ctx, .{
            .columns = &.{
                .{ .data = .{ .int = &k1 } },
                .{ .data = .{ .int = &x1 } },
                .{ .data = .{ .boolean = &p1 } },
            },
            .len = 2,
            .segment = 1,
        });

        // Tile 2: k=1 gets x=10 (pred=true -> 10) => sum_div_f=30, avg_div_f=15.0
        const k2 = [_]i64{1};
        const x2 = [_]i64{10};
        const p2 = [_]bool{true};
        _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
            .columns = &.{
                .{ .data = .{ .int = &k2 } },
                .{ .data = .{ .int = &x2 } },
                .{ .data = .{ .boolean = &p2 } },
            },
            .len = 1,
            .segment = 2,
        });

        try drain(st, workers);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        try t.expectEqual(@as(usize, 3), tbl.len);

        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const got = try tbl.gather(tbl.ctx, &.{ 0, 1, 2 }, .{ .allocator = arena.allocator(), .bytes = 0 });
        // Group 0: k=1 -> cnt_all=4, cnt_f=2, sum=30, avg=15.0
        try expectValue(.{ .int = 1 }, got.columns[0], 0);
        try expectValue(.{ .int = 4 }, got.columns[1], 0);
        try expectValue(.{ .int = 2 }, got.columns[2], 0);
        try expectValue(.{ .wide = 30 }, got.columns[3], 0);
        try expectValue(.{ .double = 15.0 }, got.columns[4], 0);
        // Group 1: k=2 -> cnt_all=2, cnt_f=0, sum=NULL, avg=NULL
        try expectValue(.{ .int = 2 }, got.columns[0], 1);
        try expectValue(.{ .int = 2 }, got.columns[1], 1);
        try expectValue(.{ .int = 0 }, got.columns[2], 1);
        try expectValue(null, got.columns[3], 1);
        try expectValue(null, got.columns[4], 1);
        // Group 2: k=3 -> cnt_all=1, cnt_f=0, sum=NULL, avg=NULL
        try expectValue(.{ .int = 3 }, got.columns[0], 2);
        try expectValue(.{ .int = 1 }, got.columns[1], 2);
        try expectValue(.{ .int = 0 }, got.columns[2], 2);
        try expectValue(null, got.columns[3], 2);
        try expectValue(null, got.columns[4], 2);
    };
}

test "FILTER: calls with the same filter, with another one between them, or with none" {
    const a = t.allocator;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const wide: c.Field = .{ .name = "sum", .meaning = c.Meaning.int128, .nullable = true };
    const number: c.Field = .{ .name = "count", .meaning = c.Meaning.int64 };
    const double: c.Field = .{ .name = "sum", .meaning = c.Meaning.float64, .nullable = true };
    const key: c.Field = .{ .name = "k", .meaning = c.Meaning.int64 };
    // Columns: 0 the key, 1 whole numbers with NULLs, 2 doubles, 3 and 4 the filters, of which one has NULLs.
    const totals: []const c.Total = &.{
        .{ .keep = .count },
        .{ .keep = .count, .filter = .of(3) },
        .{ .keep = .int, .arg = .of(1), .filter = .of(3) },
        .{ .keep = .int, .arg = .of(1), .filter = .of(4) },
        .{ .keep = .int, .arg = .of(1) },
        .{ .keep = .count, .filter = .of(4) },
        .{ .keep = .double, .arg = .of(2), .filter = .of(3) },
        .{ .keep = .int, .arg = .of(1), .filter = .of(3) },
    };
    const fields: []const c.Field = &.{ key, number, number, wide, wide, wide, number, double, wide };
    const answers = comptime blk: {
        var all: [totals.len]c.Answer = undefined;
        for (&all, 0..) |*answer, n| answer.* = .{ .of = n, .as = .itself };
        break :blk all;
    };
    const Model = struct {
        rows: i64 = 0,
        counts: [2]i64 = @splat(0),
        sums: [3]?i128 = @splat(null),
        double: ?f64 = null,
    };
    const n = 5000;
    const per_tile = 2100;
    // No keys, one group, as many as a block is split into, too many for that, and more than a block has rows.
    for ([_]usize{ 0, 1, 3, 8, 40, 3000 }) |different| for ([_]usize{ 1, 3, 1, 3 }, 0..) |workers, which| {
        const all_kept = which >= 2;
        _ = arena.reset(.retain_capacity);
        const scratch = arena.allocator();
        errdefer std.debug.print("{d} groups, {d} workers, all kept: {}\n", .{ different, workers, all_kept });
        const step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = if (different == 0) fields[1..] else fields,
            .op = .{ .group = .{
                .keys = if (different == 0) &.{} else &.{.of(0)},
                .totals = totals,
                .answers = &answers,
            } },
        };
        const st = try group.start(step, &.{}, .{ .allocator = a, .bytes = 1 << 24 }, workers, evaluator);
        defer st.deinit(st.ctx);

        var random: std.Random.DefaultPrng = .init(different * 7 + workers);
        const some = random.random();
        var model: std.AutoArrayHashMapUnmanaged(i64, Model) = .empty;
        var from: usize = 0;
        while (from < n) : (from += per_tile) {
            const len = @min(per_tile, n - from);
            const keys = try scratch.alloc(i64, len);
            const ints = try scratch.alloc(i64, len);
            const doubles = try scratch.alloc(f64, len);
            const filters = [2][]bool{ try scratch.alloc(bool, len), try scratch.alloc(bool, len) };
            const bits = [3][]u64{
                try scratch.alloc(u64, wordCount(len)), // which rows are kept
                try scratch.alloc(u64, wordCount(len)), // which whole numbers are there
                try scratch.alloc(u64, wordCount(len)), // where the first filter is there
            };
            for (bits) |words| @memset(words, 0);
            for (0..len) |i| {
                keys[i] = if (different == 0) 0 else some.intRangeLessThan(i64, 0, @intCast(different));
                ints[i] = some.intRangeAtMost(i64, -1000, 1000);
                doubles[i] = @floatFromInt(some.intRangeAtMost(i32, -1000, 1000));
                filters[0][i] = some.uintLessThan(u32, 100) < 45;
                filters[1][i] = i % 300 < 40; // next to each other, and none in most blocks of 64
                const kept = all_kept or some.uintLessThan(u32, 100) < 70;
                const has_int = some.uintLessThan(u32, 100) < 90;
                const has_filter = some.uintLessThan(u32, 100) < 95;
                for ([_]bool{ kept, has_int, has_filter }, bits) |set, words| if (set) setBit(words, i);
                if (!kept) continue;
                const one = try model.getOrPut(scratch, keys[i]);
                if (!one.found_existing) one.value_ptr.* = .{};
                const own = one.value_ptr;
                own.rows += 1;
                const passes = [3]bool{ has_filter and filters[0][i], filters[1][i], true };
                for (&own.counts, passes[0..2]) |*count, passed| count.* += @intFromBool(passed);
                for (&own.sums, passes) |*sum, passed| if (passed and has_int) {
                    sum.* = (sum.* orelse 0) + ints[i];
                };
                if (passes[0]) own.double = (own.double orelse 0) + doubles[i];
            }
            const w = st.worker(st.ctx, from / per_tile % workers);
            _ = try w.tile(w.ctx, .{
                .columns = &.{
                    .{ .data = .{ .int = keys } },
                    .{ .valid = bits[1], .data = .{ .int = ints } },
                    .{ .data = .{ .double = doubles } },
                    .{ .valid = bits[2], .data = .{ .boolean = filters[0] } },
                    .{ .data = .{ .boolean = filters[1] } },
                },
                .len = len,
                .keep = if (all_kept) &.{} else bits[0],
                .segment = from / per_tile,
            });
        }
        try drain(st, workers);
        const table = (try st.seal(st.ctx)).sealed.groups;
        try t.expectEqual(model.count(), table.len);
        const indices = try scratch.alloc(usize, table.len);
        for (indices, 0..) |*index, i| index.* = i;
        const got = try table.gather(table.ctx, indices, .{ .allocator = scratch, .bytes = 1 << 24 });
        const columns = if (different == 0) got.columns else got.columns[1..];
        for (model.keys(), model.values(), 0..) |of_key, want, i| {
            if (different > 0) try expectValue(.{ .int = of_key }, got.columns[0], i);
            try expectValue(.{ .int = want.rows }, columns[0], i);
            try expectValue(.{ .int = want.counts[0] }, columns[1], i);
            try expectValue(if (want.sums[0]) |sum| .{ .wide = sum } else null, columns[2], i);
            try expectValue(if (want.sums[1]) |sum| .{ .wide = sum } else null, columns[3], i);
            try expectValue(if (want.sums[2]) |sum| .{ .wide = sum } else null, columns[4], i);
            try expectValue(.{ .int = want.counts[1] }, columns[5], i);
            try expectValue(if (want.double) |sum| .{ .double = sum } else null, columns[6], i);
            try expectValue(if (want.sums[0]) |sum| .{ .wide = sum } else null, columns[7], i);
        }
    };
}

test "DISTINCT across all five lanes, shared sets, FILTER+DISTINCT, ungrouped handOver, and OOM" {
    const a = t.allocator;
    // Columns: 0=k(i64), 1=b(bool), 2=i(i64), 3=w(i128), 4=d(f64), 5=s(bytes), 6=pred(bool)
    const out_schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "cd_b", .meaning = c.Meaning.int64 },
        .{ .name = "cd_i", .meaning = c.Meaning.int64 },
        .{ .name = "sd_i", .meaning = c.Meaning.int128, .nullable = true },
        .{ .name = "ad_i", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "sd_w", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
        .{ .name = "cd_d", .meaning = c.Meaning.int64 },
        .{ .name = "sd_d", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "cd_s", .meaning = c.Meaning.int64 },
        .{ .name = "cd_if", .meaning = c.Meaning.int64 },
    };
    const step_spec: c.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = out_schema,
        .op = .{
            .group = .{
                .keys = &.{.of(0)},
                .totals = &.{
                    .{ .keep = .count, .arg = .of(1), .distinct = .boolean }, // 0: count(distinct b)
                    .{ .keep = .count, .arg = .of(2), .distinct = .int }, // 1: count(distinct i) -- shared with 2
                    .{ .keep = .int, .arg = .of(2), .distinct = .int }, // 2: sum(distinct i) -- shared with 1
                    .{ .keep = .wide, .arg = .of(3), .distinct = .wide }, // 3: sum(distinct w)
                    .{ .keep = .count, .arg = .of(4), .distinct = .double }, // 4: count(distinct d) -- shared with 5
                    .{ .keep = .double, .arg = .of(4), .distinct = .double }, // 5: sum(distinct d) -- shared with 4
                    .{ .keep = .count, .arg = .of(5), .distinct = .bytes }, // 6: count(distinct s)
                    .{ .keep = .count, .arg = .of(2), .filter = .of(6), .distinct = .int }, // 7: count(distinct i) FILTER (WHERE pred)
                },
                .answers = &.{
                    .{ .of = 0, .as = .itself },
                    .{ .of = 1, .as = .itself },
                    .{ .of = 2, .as = .itself },
                    .{ .of = 2, .count = 1, .as = .mean },
                    .{ .of = 3, .as = .itself },
                    .{ .of = 4, .as = .itself },
                    .{ .of = 5, .as = .itself },
                    .{ .of = 6, .as = .itself },
                    .{ .of = 7, .as = .itself },
                },
            },
        },
    };

    // Split duplicate values across two tiles on different workers so cross-part deduplication is exercised!
    // Group k=1:
    //   tile 0 (worker 0): (b=true, i=10, w=100, d=1e20, s="a", pred=false), (b=true, i=20, w=200, d=-0.0, s="", pred=true)
    //   tile 1 (worker last): (b=false, i=10, w=100, d=-1e20, s="a", pred=true), (b=NULL, i=NULL, w=NULL, d=0.0, s=NULL, pred=true),
    //                         (b=false, i=20, w=300, d=1.0, s="bb", pred=false)
    // Expected for k=1:
    //   cd_b=2 (true, false), cd_i=2 (10, 20), sd_i=30, ad_i=15.0, sd_w=600 (100+200+300),
    //   cd_d=4 (1e20, 0.0 == -0.0, -1e20, 1.0), sd_d=1.0 (exact!), cd_s=3 ("a", "", "bb"),
    //   cd_if=2 (i=20 from tile0 pred=true, i=10 from tile1 pred=true — i=10 in tile0 was filtered out so tile1 still counts it!).
    // Group k=2 (all NULL args): cd_*=0, sd_*=NULL, ad_*=NULL.
    for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 0, 1 << 20 }) |mem| {
        const st = try group.start(step_spec, &.{}, .{ .allocator = a, .bytes = mem }, workers, evaluator);
        defer st.deinit(st.ctx);

        const k0 = [_]i64{ 1, 1, 2 };
        const b0 = [_]bool{ true, true, false };
        const i0_vals = [_]i64{ 10, 20, 0 };
        const w0_vals = [_]i128{ 100, 200, 0 };
        const d0 = [_]f64{ 1e20, -0.0, 0.0 };
        const s0 = [_]c.Text{ "a", "", "" };
        const p0 = [_]bool{ false, true, true };
        const v0 = [_]u64{0b011}; // row 2 (k=2) has NULL args
        _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
            .columns = &.{
                .{ .data = .{ .int = &k0 } },
                .{ .valid = &v0, .data = .{ .boolean = &b0 } },
                .{ .valid = &v0, .data = .{ .int = &i0_vals } },
                .{ .valid = &v0, .data = .{ .wide = &w0_vals } },
                .{ .valid = &v0, .data = .{ .double = &d0 } },
                .{ .valid = &v0, .data = .{ .bytes = &s0 } },
                .{ .data = .{ .boolean = &p0 } },
            },
            .len = 3,
            .segment = 0,
        });

        const k1 = [_]i64{ 1, 1, 1 };
        const b1 = [_]bool{ false, false, false };
        const i1_vals = [_]i64{ 10, 0, 20 };
        const w1_vals = [_]i128{ 100, 0, 300 };
        const d1 = [_]f64{ -1e20, 0.0, 1.0 };
        const s1 = [_]c.Text{ "a", "", "bb" };
        const p1 = [_]bool{ true, true, false };
        const v1 = [_]u64{0b101}; // row 1 has NULL b, i, w, s (d=0.0 is valid -> equals -0.0 from tile 0!)
        const lw = st.worker(st.ctx, workers - 1);
        _ = try lw.tile(lw.ctx, .{
            .columns = &.{
                .{ .data = .{ .int = &k1 } },
                .{ .valid = &v1, .data = .{ .boolean = &b1 } },
                .{ .valid = &v1, .data = .{ .int = &i1_vals } },
                .{ .valid = &v1, .data = .{ .wide = &w1_vals } },
                .{ .data = .{ .double = &d1 } },
                .{ .valid = &v1, .data = .{ .bytes = &s1 } },
                .{ .data = .{ .boolean = &p1 } },
            },
            .len = 3,
            .segment = 1,
        });

        try drain(st, workers);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        try t.expectEqual(@as(usize, 2), tbl.len);

        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const got = try tbl.gather(tbl.ctx, &.{ 0, 1 }, .{ .allocator = arena.allocator(), .bytes = 0 });
        try expectValue(.{ .int = 1 }, got.columns[0], 0);
        try expectValue(.{ .int = 2 }, got.columns[1], 0);
        try expectValue(.{ .int = 2 }, got.columns[2], 0);
        try expectValue(.{ .wide = 30 }, got.columns[3], 0);
        try expectValue(.{ .double = 15.0 }, got.columns[4], 0);
        try expectValue(.{ .wide = 600 }, got.columns[5], 0);
        try expectValue(.{ .int = 4 }, got.columns[6], 0);
        try expectValue(.{ .double = 1.0 }, got.columns[7], 0);
        try expectValue(.{ .int = 3 }, got.columns[8], 0);
        try expectValue(.{ .int = 2 }, got.columns[9], 0);

        try expectValue(.{ .int = 2 }, got.columns[0], 1);
        try expectValue(.{ .int = 0 }, got.columns[1], 1);
        try expectValue(.{ .int = 0 }, got.columns[2], 1);
        try expectValue(null, got.columns[3], 1);
        try expectValue(null, got.columns[4], 1);
        try expectValue(null, got.columns[5], 1);
        try expectValue(.{ .int = 0 }, got.columns[6], 1);
        try expectValue(null, got.columns[7], 1);
        try expectValue(.{ .int = 0 }, got.columns[8], 1);
        try expectValue(.{ .int = 0 }, got.columns[9], 1);
    };

    // Ungrouped (keys.len == 0) COUNT(DISTINCT) + SUM(DISTINCT) with multiple workers and bytes=0 (forces handOver + lend).
    {
        const ug_schema: c.Schema = &.{
            .{ .name = "cd", .meaning = c.Meaning.int64 },
            .{ .name = "sd", .meaning = c.Meaning.int128, .nullable = true },
        };
        const ug_step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = ug_schema, .op = .{ .group = .{
            .keys = &.{},
            .totals = &.{
                .{ .keep = .count, .arg = .of(0), .distinct = .int },
                .{ .keep = .int, .arg = .of(0), .distinct = .int },
            },
            .answers = &.{ .{ .of = 0, .as = .itself }, .{ .of = 1, .as = .itself } },
        } } };
        for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 0, 1 << 20 }) |mem| {
            const st = try group.start(ug_step, &.{}, .{ .allocator = a, .bytes = mem }, workers, evaluator);
            defer st.deinit(st.ctx);
            const t0 = [_]i64{ 7, 8, 7 };
            const t1 = [_]i64{ 8, 9, 7 };
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{.{ .data = .{ .int = &t0 } }},
                .len = 3,
                .segment = 0,
            });
            const lw = st.worker(st.ctx, workers - 1);
            _ = try lw.tile(lw.ctx, .{
                .columns = &.{.{ .data = .{ .int = &t1 } }},
                .len = 3,
                .segment = 1,
            });
            try drain(st, workers);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 1), tbl.len);
            var arena: std.heap.ArenaAllocator = .init(a);
            defer arena.deinit();
            const got = try tbl.gather(tbl.ctx, &.{0}, .{ .allocator = arena.allocator(), .bytes = 0 });
            try expectValue(.{ .int = 3 }, got.columns[0], 0);
            try expectValue(.{ .wide = 24 }, got.columns[1], 0);
        };
    }

    // Signed zero in SUM(DISTINCT) and AVG(DISTINCT): canonicalized +0.0 across 1, 3, and 8 workers,
    // whether the input has -0.0 alone or both -0.0 and +0.0 in either order.
    {
        const z_schema: c.Schema = &.{
            .{ .name = "s", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "a", .meaning = c.Meaning.float64, .nullable = true },
        };
        const z_step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = z_schema, .op = .{ .group = .{
            .keys = &.{},
            .totals = &.{
                .{ .keep = .double, .arg = .of(0), .distinct = .double },
                .{ .keep = .count, .arg = .of(0), .distinct = .double },
            },
            .answers = &.{
                .{ .of = 0, .as = .itself },
                .{ .of = 0, .count = 1, .as = .mean },
            },
        } } };
        const cases = [_][]const f64{
            &.{-0.0},
            &.{ -0.0, 0.0 },
            &.{ 0.0, -0.0 },
        };
        const pos_zero: u64 = @bitCast(@as(f64, 0.0));
        for (cases) |vals| for ([_]usize{ 1, 3, 8 }) |workers| {
            const st = try group.start(z_step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, evaluator);
            defer st.deinit(st.ctx);
            for (vals, 0..) |v, seg| {
                const one = [_]f64{v};
                const w = st.worker(st.ctx, seg % workers);
                _ = try w.tile(w.ctx, .{
                    .columns = &.{.{ .data = .{ .double = &one } }},
                    .len = 1,
                    .segment = seg,
                });
            }
            try drain(st, workers);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 1), tbl.len);
            var arena: std.heap.ArenaAllocator = .init(a);
            defer arena.deinit();
            const got = try tbl.gather(tbl.ctx, &.{0}, .{ .allocator = arena.allocator(), .bytes = 0 });
            try t.expectEqual(pos_zero, @as(u64, @bitCast(got.columns[0].data.double[0])));
            try t.expectEqual(pos_zero, @as(u64, @bitCast(got.columns[1].data.double[0])));
        };
    }

    // OOM at every allocation across distinct tracking + Part.take + finish.
    const RunOom = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const st = try group.start(.{ .relation = .of(0), .inputs = &.{}, .schema = &.{
                .{ .name = "k", .meaning = c.Meaning.int64 },
                .{ .name = "cd", .meaning = c.Meaning.int64 },
            }, .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .count, .arg = .of(1), .distinct = .bytes }},
                .answers = &.{.{ .of = 0, .as = .itself }},
            } } }, &.{}, .{ .allocator = alloc, .bytes = 1 << 20 }, 2, evaluator);
            defer st.deinit(st.ctx);
            const ks0 = [_]i64{ 1, 1, 2 };
            const ss0 = [_]c.Text{ "alpha", "beta", "gamma" };
            const ks1 = [_]i64{ 1, 2 };
            const ss1 = [_]c.Text{ "beta", "delta" };
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks0 } }, .{ .data = .{ .bytes = &ss0 } } },
                .len = 3,
                .segment = 0,
            });
            _ = try st.worker(st.ctx, 1).tile(st.worker(st.ctx, 1).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks1 } }, .{ .data = .{ .bytes = &ss1 } } },
                .len = 2,
                .segment = 1,
            });
            try drain(st, 2);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 2), tbl.len);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

test "DISTINCT with more values than one worker keeps to itself" {
    const a = t.allocator;
    const values = 26_000; // each twice, in tiles far apart
    const per_tile = 4_000;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const brief = arena.allocator();
    const texts = try brief.alloc(c.Text, values);
    for (texts, 0..) |*text, i| text.* = try std.fmt.allocPrint(brief, "value {d}", .{i * 7});
    // As many groups as that: one without a key, a few that every worker has for itself, and too many for that.
    for ([_]usize{ 1, 10, 9_000 }) |groups| for ([_]usize{ 1, 3, 8 }) |workers| for ([_]usize{ 1 << 12, 1 << 40 }) |mem| {
        errdefer std.debug.print("{d} groups, {d} workers, {d} bytes\n", .{ groups, workers, mem });
        const no_keys = groups == 1;
        const all: c.Schema = &.{
            .{ .name = "k", .meaning = c.Meaning.int64 },
            .{ .name = "texts", .meaning = c.Meaning.int64 },
            .{ .name = "ints", .meaning = c.Meaning.int64 },
            .{ .name = "sum", .meaning = c.Meaning.int128, .nullable = true },
            .{ .name = "rows", .meaning = c.Meaning.int64 },
        };
        const st = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = if (no_keys) all[1..] else all,
            .op = .{ .group = .{
                .keys = if (no_keys) &.{} else &.{.of(0)},
                .totals = &.{
                    .{ .keep = .count, .arg = .of(1), .distinct = .bytes },
                    .{ .keep = .count, .arg = .of(2), .filter = .of(3), .distinct = .int },
                    .{ .keep = .int, .arg = .of(2), .filter = .of(3), .distinct = .int },
                    .{ .keep = .count },
                },
                .answers = &.{
                    .{ .of = 0, .as = .itself }, .{ .of = 1, .as = .itself },
                    .{ .of = 2, .as = .itself }, .{ .of = 3, .as = .itself },
                },
            } },
        }, &.{}, .{ .allocator = a, .bytes = mem }, workers, evaluator);
        defer st.deinit(st.ctx);
        shapes.forget();
        var ints: [per_tile]i64 = undefined;
        var keys: [per_tile]i64 = undefined;
        var some: [per_tile]c.Text = undefined;
        var wanted: [per_tile]bool = undefined;
        for (0..2 * values / per_tile) |n| {
            for (&ints, &keys, &some, &wanted, n * per_tile..) |*int, *key, *text, *want, row| {
                const i = row % values;
                key.* = @intCast(i % groups);
                int.* = @as(i64, @intCast(i)) * 3 - 100;
                text.* = texts[i];
                want.* = i % 5 != 0;
            }
            const w = st.worker(st.ctx, n * 5 % workers);
            _ = try w.tile(w.ctx, .{ .segment = n, .len = per_tile, .columns = &.{
                .{ .data = .{ .int = &keys } },
                .{ .data = .{ .bytes = &some } },
                .{ .data = .{ .int = &ints } },
                .{ .data = .{ .boolean = &wanted } },
            } });
        }
        if (workers > 1 and mem < 1 << 20) try t.expectEqual(!no_keys, shapes.rowsBy(.group_hands_over) > 0);
        if (workers == 1) try t.expect(shapes.rowsBy(.distinct_shared) > 0);
        try drain(st, workers);
        try t.expect(shapes.rowsBy(.distinct_shared) >= values);
        const table = (try st.seal(st.ctx)).sealed.groups;
        try t.expectEqual(groups, table.len);
        const indices = try brief.alloc(usize, groups);
        for (indices, 0..) |*index, i| index.* = i;
        const got = try table.gather(table.ctx, indices, .{ .allocator = brief, .bytes = 0 });
        const first = got.columns.len - 4;
        for (0..groups) |g| {
            var count: i64 = 0;
            var picked: i64 = 0;
            var sum: i128 = 0;
            var i = g;
            while (i < values) : (i += groups) {
                count += 1;
                if (i % 5 == 0) continue;
                picked += 1;
                sum += @as(i64, @intCast(i)) * 3 - 100;
            }
            // Groups come in the order of their first rows, which is that of their keys.
            if (!no_keys) try expectValue(.{ .int = @intCast(g) }, got.columns[0], g);
            try expectValue(.{ .int = count }, got.columns[first], g);
            try expectValue(.{ .int = picked }, got.columns[first + 1], g);
            try expectValue(if (picked > 0) .{ .wide = sum } else null, got.columns[first + 2], g);
            try expectValue(.{ .int = 2 * count }, got.columns[first + 3], g);
        }
    };
}

test "engine group: arg_min and arg_max: ties by Position, -0.0/+0.0 vs min/max, NULL masking, error order, and OOM" {
    const a = t.allocator;

    // 1. Ties across segments & parts (grouped + ungrouped + handover) at 1, 3, and 8 workers.
    {
        const total_groups: usize = 64;
        const out_schema: c.Schema = &.{
            .{ .name = "k", .meaning = c.Meaning.int64 },
            .{ .name = "mx_i", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "mn_i", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "mx_s", .meaning = .text, .nullable = true },
            .{ .name = "mn_s", .meaning = .text, .nullable = true },
        };
        const grouped_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = out_schema,
            .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{
                    .{ .keep = .arg_max, .arg = .of(1), .arg2 = .of(2) },
                    .{ .keep = .arg_min, .arg = .of(1), .arg2 = .of(2) },
                    .{ .keep = .arg_max, .arg = .of(3), .arg2 = .of(2) },
                    .{ .keep = .arg_min, .arg = .of(3), .arg2 = .of(2) },
                },
            } },
        };
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const labels = try aa.alloc(c.Text, 8 * total_groups);
        for (labels, 0..) |*lbl, i| lbl.* = try std.fmt.allocPrint(aa, "row-{d:04}", .{i});

        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]usize{ 0, 1 << 20 }) |mem| {
            const st = try group.start(grouped_step, &.{}, .{ .allocator = a, .bytes = mem }, workers, evaluator);
            defer st.deinit(st.ctx);
            // Feed segments in reverse order so later Positions arrive first.
            var seg: usize = 8;
            while (seg > 0) {
                seg -= 1;
                const keys = try aa.alloc(i64, total_groups);
                const ids = try aa.alloc(i64, total_groups);
                const vals = try aa.alloc(i64, total_groups);
                const strs = try aa.alloc(c.Text, total_groups);
                for (0..total_groups) |g| {
                    keys[g] = @intCast(g);
                    ids[g] = @intCast(seg * total_groups + g);
                    // All segments tie on val=7 for every group.
                    vals[g] = 7;
                    strs[g] = labels[seg * total_groups + g];
                }
                const w = st.worker(st.ctx, seg % workers);
                _ = try w.tile(w.ctx, .{ .segment = seg, .len = total_groups, .columns = &.{
                    .{ .data = .{ .int = keys } },
                    .{ .data = .{ .int = ids } },
                    .{ .data = .{ .int = vals } },
                    .{ .data = .{ .bytes = strs } },
                } });
            }
            try drain(st, workers);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(total_groups, tbl.len);
            const idxs = try aa.alloc(usize, total_groups);
            for (idxs, 0..) |*idx, i| idx.* = i;
            const got = try tbl.gather(tbl.ctx, idxs, .{ .allocator = aa, .bytes = 0 });
            for (0..total_groups) |g| {
                // Segment 0 always wins every tie regardless of arrival order, handover, or worker count.
                try expectValue(.{ .int = @intCast(g) }, got.columns[0], g);
                try expectValue(.{ .int = @intCast(g) }, got.columns[1], g);
                try expectValue(.{ .int = @intCast(g) }, got.columns[2], g);
                try expectValue(.{ .bytes = labels[g] }, got.columns[3], g);
                try expectValue(.{ .bytes = labels[g] }, got.columns[4], g);
            }
        };
    }

    // 2. Single ungrouped query combining arg_max/arg_min with plain max/min on -0.0 and +0.0 (both orders).
    {
        const out_schema: c.Schema = &.{
            .{ .name = "amx", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "mx", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "amn", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "mn", .meaning = c.Meaning.float64, .nullable = true },
        };
        const step_spec: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = out_schema,
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{
                    .{ .keep = .arg_max, .arg = .of(0), .arg2 = .of(1) },
                    .{ .keep = .max_double, .arg = .of(1) },
                    .{ .keep = .arg_min, .arg = .of(0), .arg2 = .of(1) },
                    .{ .keep = .min_double, .arg = .of(1) },
                },
            } },
        };
        for ([_][2]f64{ .{ -0.0, 0.0 }, .{ 0.0, -0.0 } }) |pair| {
            const st = try group.start(step_spec, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, evaluator);
            defer st.deinit(st.ctx);
            const ids = [_]i64{ 10, 20 };
            const w = st.worker(st.ctx, 0);
            _ = try w.tile(w.ctx, .{ .segment = 0, .len = 2, .columns = &.{
                .{ .data = .{ .int = &ids } },
                .{ .data = .{ .double = &pair } },
            } });
            try drain(st, 1);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            var brief: std.heap.ArenaAllocator = .init(a);
            defer brief.deinit();
            const got = try tbl.gather(tbl.ctx, &.{0}, .{ .allocator = brief.allocator(), .bytes = 0 });
            try expectValue(.{ .int = 10 }, got.columns[0], 0);
            try t.expect(!std.math.signbit(got.columns[1].data.double[0])); // max picks +0.0
            try expectValue(.{ .int = 10 }, got.columns[2], 0);
            try t.expect(std.math.signbit(got.columns[3].data.double[0])); // min picks -0.0
        }
    }

    // 3. NULL arg masks faulting arg2, NULL val ignored, all-filtered group preserved, and resolveTileError ordering.
    {
        const FaultEval = struct {
            fn eval(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
                // Program 1 (arg) faults on row 2; program 2 (arg2) faults on any kept row 1 or 2.
                if (id.index() == 1 and tile.len > 2 and c.isSet(tile.keep, 2)) return error.DivisionByZero;
                if (id.index() == 2) {
                    if (tile.len > 1 and c.isSet(tile.keep, 1)) return error.IntegerOverflowMul;
                    if (tile.len > 2 and c.isSet(tile.keep, 2)) return error.IntegerOverflowAdd;
                }
                return tile.columns[id.index()];
            }
            fn firstFail(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!?c.Failure {
                if (id.index() == 1 and tile.len > 2 and c.isSet(tile.keep, 2)) return .{ .row = 2, .err = error.DivisionByZero };
                if (id.index() == 2) {
                    if (tile.len > 1 and c.isSet(tile.keep, 1)) return .{ .row = 1, .err = error.IntegerOverflowMul };
                    if (tile.len > 2 and c.isSet(tile.keep, 2)) return .{ .row = 2, .err = error.IntegerOverflowAdd };
                }
                return null;
            }
        };
        const feval: c.Evaluator = .{ .ctx = "", .evaluate = FaultEval.eval, .first_failure = FaultEval.firstFail };
        const out_schema: c.Schema = &.{
            .{ .name = "k", .meaning = c.Meaning.int64 },
            .{ .name = "amx", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "flt", .meaning = c.Meaning.int64, .nullable = true },
        };
        const spec: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = out_schema,
            .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{
                    .{ .keep = .arg_max, .arg = .of(1), .arg2 = .of(2) },
                    .{ .keep = .arg_max, .arg = .of(1), .arg2 = .of(2), .filter = .of(3) },
                },
            } },
        };
        const ks = [_]i64{ 1, 2, 1 };
        const args_i = [_]i64{ 100, 0, 300 };
        const vals_i = [_]i64{ 5, 999, 10 };
        const flt = [_]bool{ true, false, false };

        // Row 1 has arg=NULL, so arg2 must NOT fire on row 1; row 2 is kept and arg faults before arg2 (same row).
        {
            const st = try group.start(spec, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, feval);
            defer st.deinit(st.ctx);
            const w = st.worker(st.ctx, 0);
            try t.expectError(error.DivisionByZero, w.tile(w.ctx, .{
                .len = 3,
                .columns = &.{
                    .{ .data = .{ .int = &ks } },
                    .{ .valid = &.{0b101}, .data = .{ .int = &args_i } },
                    .{ .data = .{ .int = &vals_i } },
                    .{ .data = .{ .boolean = &flt } },
                },
            }));
        }
        // Row 1 has arg non-NULL and arg2 faults on row 1 (earlier than arg's row 2) -> arg2 wins.
        {
            const st = try group.start(spec, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, feval);
            defer st.deinit(st.ctx);
            const w = st.worker(st.ctx, 0);
            try t.expectError(error.IntegerOverflowMul, w.tile(w.ctx, .{
                .len = 3,
                .columns = &.{
                    .{ .data = .{ .int = &ks } },
                    .{ .data = .{ .int = &args_i } },
                    .{ .data = .{ .int = &vals_i } },
                    .{ .data = .{ .boolean = &flt } },
                },
            }));
        }
        // Mask out row 2 via keep and mark row 1 arg=NULL -> succeeds, group 2 preserved as NULL.
        {
            const st = try group.start(spec, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, feval);
            defer st.deinit(st.ctx);
            const w = st.worker(st.ctx, 0);
            _ = try w.tile(w.ctx, .{
                .len = 3,
                .keep = &.{0b011},
                .columns = &.{
                    .{ .data = .{ .int = &ks } },
                    .{ .valid = &.{0b001}, .data = .{ .int = &args_i } },
                    .{ .data = .{ .int = &vals_i } },
                    .{ .data = .{ .boolean = &flt } },
                },
            });
            try drain(st, 1);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            var brief: std.heap.ArenaAllocator = .init(a);
            defer brief.deinit();
            const got = try tbl.gather(tbl.ctx, &.{ 0, 1 }, .{ .allocator = brief.allocator(), .bytes = 0 });
            try expectValue(.{ .int = 100 }, got.columns[1], 0);
            try expectValue(null, got.columns[1], 1);
            try expectValue(.{ .int = 100 }, got.columns[2], 0);
            try expectValue(null, got.columns[2], 1);
        }
    }

    // 4. OOM during grouped bytes arg_min/arg_max loses nothing.
    const RunOom = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const out_schema: c.Schema = &.{
                .{ .name = "k", .meaning = c.Meaning.int64 },
                .{ .name = "mx", .meaning = .text, .nullable = true },
                .{ .name = "mn", .meaning = .text, .nullable = true },
            };
            const st = try group.start(.{
                .relation = .of(0),
                .inputs = &.{},
                .schema = out_schema,
                .op = .{ .group = .{
                    .keys = &.{.of(0)},
                    .totals = &.{
                        .{ .keep = .arg_max, .arg = .of(1), .arg2 = .of(1) },
                        .{ .keep = .arg_min, .arg = .of(1), .arg2 = .of(1) },
                    },
                } },
            }, &.{}, .{ .allocator = alloc, .bytes = 1 << 20 }, 2, evaluator);
            defer st.deinit(st.ctx);
            const ks0 = [_]i64{ 1, 2, 1 };
            const ss0 = [_]c.Text{ "alpha_long_text", "beta", "gamma_even_longer_text" };
            const ks1 = [_]i64{ 1, 2 };
            const ss1 = [_]c.Text{ "aaa", "zzzzzzzzzzzzzzzz" };
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks0 } }, .{ .data = .{ .bytes = &ss0 } } },
                .len = 3,
                .segment = 0,
            });
            _ = try st.worker(st.ctx, 1).tile(st.worker(st.ctx, 1).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks1 } }, .{ .data = .{ .bytes = &ss1 } } },
                .len = 2,
                .segment = 1,
            });
            try drain(st, 2);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 2), tbl.len);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

/// Which of the values below a row has, and whether the FILTER keeps it and the tile does.
const Few = struct { key: i64, text: ?u8, number: u8, wanted: bool, kept: bool };
const few_texts = [_]c.Text{ "", "a", "b", "ab", "long enough not to be short", "c", "d" };

test "DISTINCT of a few values by their codes: the same as from their values, whoever has seen them" {
    const a = t.allocator;
    const per_tile = 2_500;
    const tiles = 16;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const input = try arena.allocator().alloc(Few, tiles * per_tile);
    var prng = std.Random.DefaultPrng.init(17);
    const random = prng.random();
    for ([_]usize{ 1, 10, 3_000 }) |groups| {
        for (input, 0..) |*row, i| row.* = .{
            .key = @intCast(random.uintLessThan(usize, groups)),
            // The first group has no text at all, unless it is the only one.
            .text = if (random.uintLessThan(u8, 9) == 0) null else random.uintLessThan(u8, few_texts.len),
            .number = random.uintLessThan(u8, 200),
            .wanted = random.boolean(),
            .kept = i / per_tile % 4 != 1 or random.boolean(),
        };
        if (groups > 1) for (input) |*row| if (row.key == 0) {
            row.text = null;
        };
        const memories = [_]usize{ 1 << 12, 1 << 40 };
        for ([_]usize{ 1, 3, 8 }) |workers| for (memories) |memory| for ([_]bool{ true, false }) |named| {
            errdefer std.debug.print("{d} groups, {d} workers, {d} bytes, {s}\n", .{
                groups, workers, memory, if (named) "named" else "without a name",
            });
            try fewValues(input, per_tile, groups, workers, memory, named);
        };
    }
}

fn fewValues(input: []const Few, per_tile: usize, groups: usize, workers: usize, memory: usize, named: bool) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const all: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "texts", .meaning = c.Meaning.int64 },
        .{ .name = "some texts", .meaning = c.Meaning.int64 },
        .{ .name = "numbers", .meaning = c.Meaning.int64 },
        .{ .name = "sum", .meaning = c.Meaning.int128, .nullable = true },
        .{ .name = "rows", .meaning = c.Meaning.int64 },
    };
    const totals: []const c.Total = &.{
        .{ .keep = .count, .arg = .of(1), .distinct = .bytes },
        .{ .keep = .count, .arg = .of(1), .filter = .of(3), .distinct = .bytes },
        .{ .keep = .count, .arg = .of(2), .distinct = .int },
        .{ .keep = .int, .arg = .of(2), .distinct = .int },
        .{ .keep = .count },
    };
    const answers = try a.alloc(c.Answer, totals.len);
    for (answers, 0..) |*answer, i| answer.* = .{ .of = @intCast(i) };
    const no_keys = groups == 1;
    const st = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = if (no_keys) all[1..] else all,
        .op = .{ .group = .{ .keys = if (no_keys) &.{} else &.{.of(0)}, .totals = totals, .answers = answers } },
    }, &.{}, .{ .allocator = t.allocator, .bytes = memory }, workers, evaluator);
    defer st.deinit(st.ctx);
    shapes.forget();
    for (0..input.len / per_tile) |nth| {
        const some = input[nth * per_tile ..][0..per_tile];
        // Two tiles of a segment have the same dictionaries. In the next one the same value has another code.
        const segment = nth / 2;
        const texts = try a.alloc(c.Text, few_texts.len);
        for (texts, 0..) |*of_code, code| of_code.* = few_texts[(code + segment) % few_texts.len];
        const turned = few_texts.len - segment % few_texts.len;
        const numbers = try a.alloc(i64, 200);
        for (numbers, 0..) |*of_code, code| of_code.* = numberOf((code + segment) % 200);
        const keys = try a.alloc(i64, per_tile);
        const text_codes = try a.alloc(u32, per_tile);
        const number_codes = try a.alloc(u32, per_tile);
        const wanted = try a.alloc(bool, per_tile);
        const valid = try a.alloc(u64, wordCount(per_tile));
        const keep = try a.alloc(u64, wordCount(per_tile));
        @memset(valid, 0);
        @memset(keep, 0);
        for (some, 0..) |row, i| {
            keys[i] = row.key;
            // No dictionary has the code of a row without a value.
            text_codes[i] = if (row.text) |one| @intCast((one + turned) % few_texts.len) else 99;
            number_codes[i] = @intCast((@as(usize, row.number) + 200 - segment % 200) % 200);
            wanted[i] = row.wanted;
            if (row.text != null) setBit(valid, i);
            if (row.kept) setBit(keep, i);
        }
        const id: ?u64 = if (named) 0 else null;
        const text: c.Dictionary = .{ .values = .{ .bytes = texts }, .codes = text_codes, .id = id };
        const number: c.Dictionary = .{ .values = .{ .int = numbers }, .codes = number_codes, .id = id };
        const w = st.worker(st.ctx, segment * 5 % workers);
        _ = try w.tile(w.ctx, .{
            .segment = segment,
            .first = nth % 2 * per_tile,
            .len = per_tile,
            .keep = if (nth % 4 == 1) keep else &.{},
            .columns = &.{
                .{ .data = .{ .int = keys } },
                .{ .valid = valid, .data = .{ .dictionary = text } },
                .{ .data = .{ .dictionary = number } },
                .{ .data = .{ .boolean = wanted } },
            },
        });
    }
    // With a hundred rows for each pair nearly all of them are known.
    if (memory > 1 << 30 and groups <= 10) try t.expect(shapes.rowsBy(.distinct_marked) > input.len);
    if (workers > 1 and memory < 1 << 30 and !no_keys) try t.expect(shapes.rowsBy(.group_hands_over) > 0);
    try drain(st, workers);
    const table = (try st.seal(st.ctx)).sealed.groups;

    const Want = struct { texts: u8 = 0, some_texts: u8 = 0, numbers: std.StaticBitSet(200) = .empty, rows: i64 = 0 };
    const want = try a.alloc(Want, groups);
    @memset(want, .{});
    var in_order: std.ArrayList(usize) = .empty;
    for (input) |row| if (row.kept) {
        const g: usize = @intCast(row.key);
        if (want[g].rows == 0) try in_order.append(a, g);
        want[g].rows += 1;
        want[g].numbers.set(row.number);
        const text = row.text orelse continue;
        want[g].texts |= @as(u8, 1) << @intCast(text);
        if (row.wanted) want[g].some_texts |= @as(u8, 1) << @intCast(text);
    };
    try t.expectEqual(in_order.items.len, table.len);
    const indices = try a.alloc(usize, table.len);
    for (indices, 0..) |*index, i| index.* = i;
    const got = try table.gather(table.ctx, indices, .{ .allocator = a, .bytes = 0 });
    const first = got.columns.len - totals.len;
    for (in_order.items, 0..) |g, i| {
        var sum: i128 = 0;
        var each = want[g].numbers.iterator(.{});
        while (each.next()) |number| sum += numberOf(number);
        if (!no_keys) try expectValue(.{ .int = @intCast(g) }, got.columns[0], i);
        try expectValue(.{ .int = @popCount(want[g].texts) }, got.columns[first], i);
        try expectValue(.{ .int = @popCount(want[g].some_texts) }, got.columns[first + 1], i);
        try expectValue(.{ .int = @intCast(want[g].numbers.count()) }, got.columns[first + 2], i);
        try expectValue(.{ .wide = sum }, got.columns[first + 3], i);
        try expectValue(.{ .int = want[g].rows }, got.columns[first + 4], i);
    }
}

fn numberOf(which: usize) i64 {
    return @as(i64, @intCast(which)) * 3 - 100;
}

test "engine group: approx_count_distinct matches across workers, handles empty/all-NULL, ts_ms overflow order, and OOM" {
    const a = t.allocator;
    const hll = @import("hll.zig");

    // 1. Grouped & ungrouped across 1, 3, and 8 workers match direct HLL sketches exactly (and w32 != w64).
    const keys = [_]i64{ 1, 2, 1, 2, 1, 2, 1, 2 };
    const ints = [_]i64{ -1, -2, -3, -4, -1, -2, -5, -6 };
    const valid_some = [_]u64{0b0111_1111}; // row 7 NULL
    var want_all_32: [hll.registers]u8 = @splat(0);
    var want_all_64: [hll.registers]u8 = @splat(0);
    var want_g1_32: [hll.registers]u8 = @splat(0);
    var want_g2_32: [hll.registers]u8 = @splat(0);
    for (0..7) |i| {
        const h32 = hll.hashInfallible(.w32, ints[i]);
        const h64 = hll.hashInfallible(.w64, ints[i]);
        hll.insert(&want_all_32, h32);
        hll.insert(&want_all_64, h64);
        if (keys[i] == 1) hll.insert(&want_g1_32, h32) else hll.insert(&want_g2_32, h32);
    }

    for ([_]usize{ 1, 3, 8 }) |workers| {
        const st_all = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "n32", .meaning = c.Meaning.int64 },
                .{ .name = "n64", .meaning = c.Meaning.int64 },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{
                    .{ .keep = .hll_w32, .arg = .of(1) },
                    .{ .keep = .hll_w64, .arg = .of(1) },
                },
            } },
        }, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, evaluator);
        defer st_all.deinit(st_all.ctx);

        const st_grp = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "k", .meaning = c.Meaning.int64 },
                .{ .name = "n32", .meaning = c.Meaning.int64 },
            },
            .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .hll_w32, .arg = .of(1) }},
            } },
        }, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, evaluator);
        defer st_grp.deinit(st_grp.ctx);

        for (0..4) |seg| {
            const lo = seg * 2;
            const hi = lo + 2;
            const seg_valid: []const u64 = if (seg == 3) &.{0b01} else &.{};
            const tile: c.Tile = .{
                .len = 2,
                .segment = seg,
                .columns = &.{
                    .{ .data = .{ .int = keys[lo..hi] } },
                    .{ .valid = seg_valid, .data = .{ .int = ints[lo..hi] } },
                },
            };
            const wa = st_all.worker(st_all.ctx, seg % workers);
            _ = try wa.tile(wa.ctx, tile);
            const wg = st_grp.worker(st_grp.ctx, seg % workers);
            _ = try wg.tile(wg.ctx, tile);
        }
        try drain(st_all, workers);
        try drain(st_grp, workers);

        const ta = (try st_all.seal(st_all.ctx)).sealed.groups;
        var brief_a: std.heap.ArenaAllocator = .init(a);
        defer brief_a.deinit();
        const ga = try ta.gather(ta.ctx, &.{0}, .{ .allocator = brief_a.allocator(), .bytes = 0 });
        try expectValue(.{ .int = hll.count(&want_all_32) }, ga.columns[0], 0);
        try expectValue(.{ .int = hll.count(&want_all_64) }, ga.columns[1], 0);

        const tg = (try st_grp.seal(st_grp.ctx)).sealed.groups;
        var brief_g: std.heap.ArenaAllocator = .init(a);
        defer brief_g.deinit();
        const gg = try tg.gather(tg.ctx, &.{ 0, 1 }, .{ .allocator = brief_g.allocator(), .bytes = 0 });
        try expectValue(.{ .int = hll.count(&want_g1_32) }, gg.columns[1], 0);
        try expectValue(.{ .int = hll.count(&want_g2_32) }, gg.columns[1], 1);
    }

    // 2. Empty and all-NULL yield non-NULL 0.
    {
        const st = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{.{ .name = "n", .meaning = c.Meaning.int64 }},
            .op = .{ .group = .{ .keys = &.{}, .totals = &.{.{ .keep = .hll_w32, .arg = .of(0) }} } },
        }, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, evaluator);
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        _ = try w.tile(w.ctx, .{
            .len = 2,
            .columns = &.{.{ .valid = &.{0b00}, .data = .{ .int = ints[0..2] } }},
        });
        try drain(st, 1);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        var brief: std.heap.ArenaAllocator = .init(a);
        defer brief.deinit();
        const got = try tbl.gather(tbl.ctx, &.{0}, .{ .allocator = brief.allocator(), .bytes = 0 });
        try expectValue(.{ .int = 0 }, got.columns[0], 0);
    }
    _ = valid_some;

    // 3. `hll_ts_ms` overflow participates in earliest-row error resolution (`resolveTileError`).
    {
        const over_ms = std.math.maxInt(i64) / 1000 + 1;
        const FaultEval = struct {
            fn eval(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
                if (id.index() == 1 and tile.len > 1 and c.isSet(tile.keep, 1)) return error.DivisionByZero;
                if (id.index() == 2 and tile.len > 2 and c.isSet(tile.keep, 2)) return error.IntegerOverflowAdd;
                return tile.columns[id.index()];
            }
            fn firstFail(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!?c.Failure {
                if (id.index() == 1 and tile.len > 1 and c.isSet(tile.keep, 1)) return .{ .row = 1, .err = error.DivisionByZero };
                if (id.index() == 2 and tile.len > 2 and c.isSet(tile.keep, 2)) return .{ .row = 2, .err = error.IntegerOverflowAdd };
                return null;
            }
        };
        const feval: c.Evaluator = .{ .ctx = "", .evaluate = FaultEval.eval, .first_failure = FaultEval.firstFail };
        const ts_row0 = [_]i64{ over_ms, 5, 6 };
        const ts_row2 = [_]i64{ 5, 6, over_ms };
        const dummy = [_]i64{ 1, 2, 3 };
        const spec: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "n", .meaning = c.Meaning.int64 },
                .{ .name = "a", .meaning = c.Meaning.int64 },
                .{ .name = "b", .meaning = c.Meaning.int64 },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{
                    .{ .keep = .hll_ts_ms, .arg = .of(0) },
                    .{ .keep = .int, .arg = .of(1) },
                    .{ .keep = .int, .arg = .of(2) },
                },
            } },
        };
        // Whichever comes first counts, be the values plain or codes.
        const codes = [_]u32{ 0, 1, 2 };
        for ([_]struct { []const i64, anyerror }{
            .{ &ts_row0, error.ConversionOutOfRange }, // before row 1's
            .{ &ts_row2, error.DivisionByZero }, // before its own in row 2
        }) |case| {
            const values, const err = case;
            for ([_]c.Column{
                .{ .data = .{ .int = values } },
                .{ .data = .{ .dictionary = .{ .codes = &codes, .values = .{ .int = values } } } },
            }) |stamps| {
                const st = try group.start(spec, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, feval);
                defer st.deinit(st.ctx);
                const w = st.worker(st.ctx, 0);
                try t.expectError(err, w.tile(w.ctx, .{
                    .len = 3,
                    .columns = &.{ stamps, .{ .data = .{ .int = &dummy } }, .{ .data = .{ .int = &dummy } } },
                }));
            }
        }
    }

    // 4. OOM during grouped HLL allocation and merge across 2 workers.
    const RunOom = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const st = try group.start(.{
                .relation = .of(0),
                .inputs = &.{},
                .schema = &.{
                    .{ .name = "k", .meaning = c.Meaning.int64 },
                    .{ .name = "n", .meaning = c.Meaning.int64 },
                },
                .op = .{ .group = .{
                    .keys = &.{.of(0)},
                    .totals = &.{.{ .keep = .hll_w64, .arg = .of(1) }},
                } },
            }, &.{}, .{ .allocator = alloc, .bytes = 1 << 20 }, 2, evaluator);
            defer st.deinit(st.ctx);
            const ks0 = [_]i64{ 1, 2, 1 };
            const vs0 = [_]i64{ 10, 20, 30 };
            const ks1 = [_]i64{ 1, 2 };
            const vs1 = [_]i64{ 40, 50 };
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks0 } }, .{ .data = .{ .int = &vs0 } } },
                .len = 3,
                .segment = 0,
            });
            _ = try st.worker(st.ctx, 1).tile(st.worker(st.ctx, 1).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks1 } }, .{ .data = .{ .int = &vs1 } } },
                .len = 2,
                .segment = 1,
            });
            try drain(st, 2);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 2), tbl.len);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

test "ROLLUP regroup merges approx_count_distinct without mutating donor" {
    const a = t.allocator;
    const lease: c.Lease = .{ .allocator = a, .bytes = 1 << 20 };
    const ks = [_]i64{ 1, 1, 2, 2, 2, 3 };
    const vs = [_]i64{ 10, 20, 20, 30, 40, 10 };
    const tile: c.Tile = .{
        .len = ks.len,
        .segment = 0,
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .data = .{ .int = &vs } } },
    };
    const fine_schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "h", .meaning = c.Meaning.int64 },
    };
    const coarse_schema: c.Schema = &.{.{ .name = "h", .meaning = c.Meaning.int64 }};
    const totals_spec: []const c.Total = &.{.{ .keep = .hll_w64, .arg = .of(1) }};

    // Direct scan over all rows.
    const direct = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = coarse_schema,
        .op = .{ .group = .{ .keys = &.{}, .totals = totals_spec } },
    }, &.{}, lease, 1, evaluator);
    defer direct.deinit(direct.ctx);
    _ = try direct.worker(direct.ctx, 0).tile(direct.worker(direct.ctx, 0).ctx, tile);
    try drain(direct, 1);
    const want = (try direct.seal(direct.ctx)).sealed.groups;

    // Fine grouping kept for regroup.
    const fine = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = fine_schema,
        .op = .{ .group = .{ .keys = &.{.of(0)}, .totals = totals_spec, .purpose = .regroup } },
    }, &.{}, lease, 1, evaluator);
    defer fine.deinit(fine.ctx);
    _ = try fine.worker(fine.ctx, 0).tile(fine.worker(fine.ctx, 0).ctx, tile);
    try drain(fine, 1);
    const fine_prod = (try fine.seal(fine.ctx)).sealed;

    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const some: c.Lease = .{ .allocator = arena.allocator(), .bytes = 0 };
    const before_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1, 2 }, some);

    const coarse = try group.startAgain(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = coarse_schema,
        .op = .{ .regroup = .{ .groups = .{ .step = .of(0) }, .keys = &.{}, .calls = &.{1} } },
    }, &.{fine_prod}, lease, 1, evaluator);
    defer coarse.deinit(coarse.ctx);
    try drain(coarse, 1);
    const got = (try coarse.seal(coarse.ctx)).sealed.groups;

    const want_t = try want.gather(want.ctx, &.{0}, some);
    const got_t = try got.gather(got.ctx, &.{0}, some);
    try expectValue(rows.value(want_t.columns[0], 0), got_t.columns[0], 0);

    // Donor Part unchanged.
    const after_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1, 2 }, some);
    for (0..3) |i| try expectValue(rows.value(before_fine.columns[1], i), after_fine.columns[1], i);
}

test "engine group: median and quantile_cont share one sorted total, match across workers, handle empty/NaN/-0.0, and OOM" {
    const a = t.allocator;
    const keys = [_]i64{ 1, 2, 1, 2, 1, 2, 1, 2 };
    const vals = [_]i64{ 10, 100, 40, 200, 20, 300, 30, 0 }; // row 7 NULL -> g1={10,20,30,40}, g2={100,200,300}
    const answers = [_]c.Answer{
        .{ .of = 0, .as = .{ .quantile = 0.0 } },
        .{ .of = 0, .as = .{ .quantile = 0.25 } },
        .{ .of = 0, .as = .{ .quantile = 0.5 } },
        .{ .of = 0, .as = .{ .quantile = 1.0 } },
    };

    for ([_]usize{ 1, 3, 8 }) |workers| {
        const st = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "k", .meaning = c.Meaning.int64 },
                .{ .name = "q0", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "q25", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "m", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "q1", .meaning = c.Meaning.float64, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .quantile_int, .arg = .of(1) }},
                .answers = &answers,
            } },
        }, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, evaluator);
        defer st.deinit(st.ctx);

        for (0..4) |seg| {
            const lo = seg * 2;
            const hi = lo + 2;
            const seg_valid: []const u64 = if (seg == 3) &.{0b01} else &.{};
            const w = st.worker(st.ctx, seg % workers);
            _ = try w.tile(w.ctx, .{
                .len = 2,
                .segment = seg,
                .columns = &.{
                    .{ .data = .{ .int = keys[lo..hi] } },
                    .{ .valid = seg_valid, .data = .{ .int = vals[lo..hi] } },
                },
            });
        }
        try drain(st, workers);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        // Repeated gather must return identical values.
        for (0..2) |_| {
            var brief: std.heap.ArenaAllocator = .init(a);
            defer brief.deinit();
            const got = try tbl.gather(tbl.ctx, &.{ 0, 1 }, .{ .allocator = brief.allocator(), .bytes = 0 });
            try expectValue(.{ .double = 10.0 }, got.columns[1], 0);
            try expectValue(.{ .double = 17.5 }, got.columns[2], 0);
            try expectValue(.{ .double = 25.0 }, got.columns[3], 0);
            try expectValue(.{ .double = 40.0 }, got.columns[4], 0);
            try expectValue(.{ .double = 100.0 }, got.columns[1], 1);
            try expectValue(.{ .double = 150.0 }, got.columns[2], 1);
            try expectValue(.{ .double = 200.0 }, got.columns[3], 1);
            try expectValue(.{ .double = 300.0 }, got.columns[4], 1);
        }
    }

    // Empty/all-NULL returns NULL; mixed -0.0/+0.0/NaN is identical across workers.
    {
        const pos_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
        const neg_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));
        const dbl_vals = [_]f64{ pos_nan, 0.0, -0.0, neg_nan };
        const st = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "empty_m", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "d0", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "d1", .meaning = c.Meaning.float64, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{
                    .{ .keep = .quantile_int, .arg = .of(0) },
                    .{ .keep = .quantile_double, .arg = .of(1) },
                },
                .answers = &.{
                    .{ .of = 0, .as = .{ .quantile = 0.5 } },
                    .{ .of = 1, .as = .{ .quantile = 0.0 } },
                    .{ .of = 1, .as = .{ .quantile = 1.0 } },
                },
            } },
        }, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 2, evaluator);
        defer st.deinit(st.ctx);
        const w0 = st.worker(st.ctx, 0);
        _ = try w0.tile(w0.ctx, .{ .len = 2, .segment = 0, .columns = &.{ .{ .valid = &.{0b00}, .data = .{ .int = vals[0..2] } }, .{ .data = .{ .double = dbl_vals[0..2] } } } });
        const w1 = st.worker(st.ctx, 1);
        _ = try w1.tile(w1.ctx, .{ .len = 2, .segment = 1, .columns = &.{ .{ .valid = &.{0b00}, .data = .{ .int = vals[2..4] } }, .{ .data = .{ .double = dbl_vals[2..4] } } } });
        try drain(st, 2);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        var brief: std.heap.ArenaAllocator = .init(a);
        defer brief.deinit();
        const got = try tbl.gather(tbl.ctx, &.{0}, .{ .allocator = brief.allocator(), .bytes = 0 });
        try expectValue(null, got.columns[0], 0);
        try t.expect(std.math.signbit(got.columns[1].data.double[0]));
        try t.expectEqual(@as(u64, @bitCast(neg_nan)), @as(u64, @bitCast(got.columns[2].data.double[0])));
    }

    // OOM during growth/merge/finish across 2 workers.
    const RunOom = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const st = try group.start(.{
                .relation = .of(0),
                .inputs = &.{},
                .schema = &.{
                    .{ .name = "k", .meaning = c.Meaning.int64 },
                    .{ .name = "m", .meaning = c.Meaning.float64, .nullable = true },
                },
                .op = .{ .group = .{
                    .keys = &.{.of(0)},
                    .totals = &.{.{ .keep = .quantile_int, .arg = .of(1) }},
                } },
            }, &.{}, .{ .allocator = alloc, .bytes = 1 << 20 }, 2, evaluator);
            defer st.deinit(st.ctx);
            const ks0 = [_]i64{ 1, 2, 1 };
            const vs0 = [_]i64{ 30, 10, 20 };
            const ks1 = [_]i64{ 1, 2 };
            const vs1 = [_]i64{ 40, 50 };
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks0 } }, .{ .data = .{ .int = &vs0 } } },
                .len = 3,
                .segment = 0,
            });
            _ = try st.worker(st.ctx, 1).tile(st.worker(st.ctx, 1).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks1 } }, .{ .data = .{ .int = &vs1 } } },
                .len = 2,
                .segment = 1,
            });
            try drain(st, 2);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 2), tbl.len);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

test "ROLLUP regroup merges median and quantile_cont without mutating donor" {
    const a = t.allocator;
    const lease: c.Lease = .{ .allocator = a, .bytes = 1 << 20 };
    const ks = [_]i64{ 1, 1, 2, 2, 2, 3 };
    const vs = [_]i64{ 50, 10, 40, 20, 30, 60 };
    const tile: c.Tile = .{
        .len = ks.len,
        .segment = 0,
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .data = .{ .int = &vs } } },
    };
    const fine_schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "m", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "q25", .meaning = c.Meaning.float64, .nullable = true },
    };
    const coarse_schema: c.Schema = &.{
        .{ .name = "m", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "q25", .meaning = c.Meaning.float64, .nullable = true },
    };
    const totals_spec: []const c.Total = &.{.{ .keep = .quantile_int, .arg = .of(1) }};
    const coarse_answers: []const c.Answer = &.{
        .{ .of = 0, .as = .{ .quantile = 0.5 } },
        .{ .of = 0, .as = .{ .quantile = 0.25 } },
    };

    const direct = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = coarse_schema,
        .op = .{ .group = .{ .keys = &.{}, .totals = totals_spec, .answers = coarse_answers } },
    }, &.{}, lease, 1, evaluator);
    defer direct.deinit(direct.ctx);
    _ = try direct.worker(direct.ctx, 0).tile(direct.worker(direct.ctx, 0).ctx, tile);
    try drain(direct, 1);
    const want = (try direct.seal(direct.ctx)).sealed.groups;

    const fine = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = fine_schema,
        .op = .{ .group = .{ .keys = &.{.of(0)}, .totals = totals_spec, .answers = coarse_answers, .purpose = .regroup } },
    }, &.{}, lease, 1, evaluator);
    defer fine.deinit(fine.ctx);
    _ = try fine.worker(fine.ctx, 0).tile(fine.worker(fine.ctx, 0).ctx, tile);
    try drain(fine, 1);
    const fine_prod = (try fine.seal(fine.ctx)).sealed;

    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const some: c.Lease = .{ .allocator = arena.allocator(), .bytes = 0 };
    const before_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1, 2 }, some);

    const coarse = try group.startAgain(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = coarse_schema,
        .op = .{ .regroup = .{ .groups = .{ .step = .of(0) }, .keys = &.{}, .calls = &.{ 1, 2 } } },
    }, &.{fine_prod}, lease, 1, evaluator);
    defer coarse.deinit(coarse.ctx);
    try drain(coarse, 1);
    const got = (try coarse.seal(coarse.ctx)).sealed.groups;

    const want_t = try want.gather(want.ctx, &.{0}, some);
    const got_t = try got.gather(got.ctx, &.{0}, some);
    try expectValue(rows.value(want_t.columns[0], 0), got_t.columns[0], 0);
    try expectValue(rows.value(want_t.columns[1], 0), got_t.columns[1], 0);

    const after_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1, 2 }, some);
    for (0..3) |i| try expectValue(rows.value(before_fine.columns[1], i), after_fine.columns[1], i);
}

test "engine group: string_agg shares one text_list total, preserves input order, handles empty vs NULL, repeated gather, and OOM" {
    const a = t.allocator;
    const keys = [_]i64{ 1, 2, 1, 2, 1, 2, 1, 2 };
    const vals = [_]c.Text{ "a", "", "b", "ignored", "", "", "c", "ignored" };
    // Row 3 and row 7 are NULL -> g1={"a","b","","c"}, g2={"",""}.
    const answers = [_]c.Answer{
        .{ .of = 0, .as = .{ .joined = "|" } },
        .{ .of = 0, .as = .{ .joined = "" } },
    };

    for ([_]usize{ 1, 3, 8 }) |workers| {
        const st = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "k", .meaning = c.Meaning.int64 },
                .{ .name = "piped", .meaning = .text, .nullable = true },
                .{ .name = "bare", .meaning = .text, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .text_list, .arg = .of(1) }},
                .answers = &answers,
            } },
        }, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, evaluator);
        defer st.deinit(st.ctx);

        // Submit segments out of order: 3, 1, 0, 2.
        for ([_]usize{ 3, 1, 0, 2 }) |seg| {
            const lo = seg * 2;
            const hi = lo + 2;
            const seg_valid: []const u64 = if (seg == 1 or seg == 3) &.{0b01} else &.{};
            const w = st.worker(st.ctx, seg % workers);
            _ = try w.tile(w.ctx, .{
                .len = 2,
                .segment = seg,
                .columns = &.{
                    .{ .data = .{ .int = keys[lo..hi] } },
                    .{ .valid = seg_valid, .data = .{ .bytes = vals[lo..hi] } },
                },
            });
        }
        try drain(st, workers);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        // Repeated gather must return identical bytes.
        for (0..2) |_| {
            var brief: std.heap.ArenaAllocator = .init(a);
            defer brief.deinit();
            const got = try tbl.gather(tbl.ctx, &.{ 0, 1 }, .{ .allocator = brief.allocator(), .bytes = 0 });
            try expectValue(.{ .bytes = "a|b||c" }, got.columns[1], 0);
            try expectValue(.{ .bytes = "abc" }, got.columns[2], 0);
            try expectValue(.{ .bytes = "|" }, got.columns[1], 1);
            try expectValue(.{ .bytes = "" }, got.columns[2], 1);
        }
    }

    // Empty/all-NULL returns NULL; single empty string returns non-NULL "".
    {
        const st = try group.start(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "nul", .meaning = .text, .nullable = true },
                .{ .name = "emp", .meaning = .text, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{
                    .{ .keep = .text_list, .arg = .of(0) },
                    .{ .keep = .text_list, .arg = .of(1) },
                },
                .answers = &.{
                    .{ .of = 0, .as = .{ .joined = "," } },
                    .{ .of = 1, .as = .{ .joined = "," } },
                },
            } },
        }, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 2, evaluator);
        defer st.deinit(st.ctx);
        const w0 = st.worker(st.ctx, 0);
        _ = try w0.tile(w0.ctx, .{
            .len = 2,
            .segment = 0,
            .columns = &.{
                .{ .valid = &.{0b00}, .data = .{ .bytes = vals[0..2] } },
                .{ .valid = &.{0b10}, .data = .{ .bytes = vals[0..2] } },
            },
        });
        try drain(st, 2);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        var brief: std.heap.ArenaAllocator = .init(a);
        defer brief.deinit();
        const got = try tbl.gather(tbl.ctx, &.{0}, .{ .allocator = brief.allocator(), .bytes = 0 });
        try expectValue(null, got.columns[0], 0);
        try expectValue(.{ .bytes = "" }, got.columns[1], 0);
    }

    // OOM during fold/merge/finish across 2 workers with two separators and empty strings.
    const RunOom = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const st = try group.start(.{
                .relation = .of(0),
                .inputs = &.{},
                .schema = &.{
                    .{ .name = "k", .meaning = c.Meaning.int64 },
                    .{ .name = "p", .meaning = .text, .nullable = true },
                    .{ .name = "b", .meaning = .text, .nullable = true },
                },
                .op = .{ .group = .{
                    .keys = &.{.of(0)},
                    .totals = &.{.{ .keep = .text_list, .arg = .of(1) }},
                    .answers = &.{
                        .{ .of = 0, .as = .{ .joined = "," } },
                        .{ .of = 0, .as = .{ .joined = "" } },
                    },
                } },
            }, &.{}, .{ .allocator = alloc, .bytes = 1 << 20 }, 2, evaluator);
            defer st.deinit(st.ctx);
            const ks0 = [_]i64{ 1, 2, 1 };
            const vs0 = [_]c.Text{ "x", "", "y" };
            const ks1 = [_]i64{ 1, 2 };
            const vs1 = [_]c.Text{ "z", "w" };
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks0 } }, .{ .data = .{ .bytes = &vs0 } } },
                .len = 3,
                .segment = 0,
            });
            _ = try st.worker(st.ctx, 1).tile(st.worker(st.ctx, 1).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &ks1 } }, .{ .data = .{ .bytes = &vs1 } } },
                .len = 2,
                .segment = 1,
            });
            try drain(st, 2);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 2), tbl.len);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

test "ROLLUP regroup merges string_agg preserving original Position order without mutating donor" {
    const a = t.allocator;
    const lease: c.Lease = .{ .allocator = a, .bytes = 1 << 20 };
    const ks = [_]i64{ 1, 2, 1, 3, 2, 1 };
    const vs = [_]c.Text{ "a", "b", "c", "d", "e", "f" };
    const tile: c.Tile = .{
        .len = ks.len,
        .segment = 0,
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .data = .{ .bytes = &vs } } },
    };
    const fine_schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "s", .meaning = .text, .nullable = true },
    };
    const coarse_schema: c.Schema = &.{.{ .name = "s", .meaning = .text, .nullable = true }};
    const totals_spec: []const c.Total = &.{.{ .keep = .text_list, .arg = .of(1) }};
    const answers: []const c.Answer = &.{.{ .of = 0, .as = .{ .joined = "," } }};

    const direct = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = coarse_schema,
        .op = .{ .group = .{ .keys = &.{}, .totals = totals_spec, .answers = answers } },
    }, &.{}, lease, 1, evaluator);
    defer direct.deinit(direct.ctx);
    _ = try direct.worker(direct.ctx, 0).tile(direct.worker(direct.ctx, 0).ctx, tile);
    try drain(direct, 1);
    const want = (try direct.seal(direct.ctx)).sealed.groups;

    const fine = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = fine_schema,
        .op = .{ .group = .{ .keys = &.{.of(0)}, .totals = totals_spec, .answers = answers, .purpose = .regroup } },
    }, &.{}, lease, 1, evaluator);
    defer fine.deinit(fine.ctx);
    _ = try fine.worker(fine.ctx, 0).tile(fine.worker(fine.ctx, 0).ctx, tile);
    try drain(fine, 1);
    const fine_prod = (try fine.seal(fine.ctx)).sealed;

    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const some: c.Lease = .{ .allocator = arena.allocator(), .bytes = 0 };
    const before_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1, 2 }, some);

    const coarse = try group.startAgain(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = coarse_schema,
        .op = .{ .regroup = .{ .groups = .{ .step = .of(0) }, .keys = &.{}, .calls = &.{1} } },
    }, &.{fine_prod}, lease, 1, evaluator);
    defer coarse.deinit(coarse.ctx);
    try drain(coarse, 1);
    const got = (try coarse.seal(coarse.ctx)).sealed.groups;

    const want_t = try want.gather(want.ctx, &.{0}, some);
    const got_t = try got.gather(got.ctx, &.{0}, some);
    try expectValue(rows.value(want_t.columns[0], 0), got_t.columns[0], 0);
    try expectValue(.{ .bytes = "a,b,c,d,e,f" }, got_t.columns[0], 0);

    const after_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1, 2 }, some);
    for (0..3) |i| try expectValue(rows.value(before_fine.columns[1], i), after_fine.columns[1], i);
}

test "engine group: exact variance and stddev stay bit-identical across workers, wide merges, filters, and OOM" {
    const a = t.allocator;
    const inf = std.math.inf(f64);
    const nan = std.math.nan(f64);
    // Group 0: (1e16, 1e16 + 2), Group 1: (1e200, 1e200), Group 2: (1e200, -1e200),
    // Group 3: (1e9 + 0.1, 1e9 + 0.2, 1e9 + 0.4), Group 4: single NaN, Group 5: (1.0, +Inf),
    // Group 6: NULL only.
    const ks = [_]i64{ 0, 1, 2, 3, 4, 5, 6, 0, 1, 2, 3, 5, 3 };
    const vs = [_]f64{
        1e16,       1e200, 1e200,  1e9 + 0.1, nan, 1.0,       99.0,
        1e16 + 2.0, 1e200, -1e200, 1e9 + 0.2, inf, 1e9 + 0.4,
    };
    const valid = [_]u64{0b1_1111_1011_1111}; // lane 6 (group 6) is NULL

    const var_schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "vp", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "vs", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "sp", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "ss", .meaning = c.Meaning.float64, .nullable = true },
    };
    const step: c.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = var_schema,
        .op = .{ .group = .{
            .keys = &.{.of(0)},
            .totals = &.{.{ .keep = .variance, .arg = .of(1) }},
            .answers = &.{
                .{ .of = 0, .as = .var_pop },
                .{ .of = 0, .as = .var_samp },
                .{ .of = 0, .as = .stddev_pop },
                .{ .of = 0, .as = .stddev_samp },
            },
        } },
    };

    var first_bits: [7][4]?u64 = undefined;
    for ([_]usize{ 1, 3, 8 }, 0..) |workers, wi| {
        const st = try group.start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, evaluator);
        defer st.deinit(st.ctx);
        // Feed one row per tile across workers to force cross-worker merges in different orders.
        for (0..ks.len) |i| {
            const w_id = if (wi == 1) (ks.len - 1 - i) % workers else i % workers;
            const w = st.worker(st.ctx, w_id);
            const row_valid = [_]u64{@intFromBool(c.isSet(&valid, i))};
            _ = try w.tile(w.ctx, .{
                .columns = &.{
                    .{ .data = .{ .int = ks[i..][0..1] } },
                    .{ .valid = &row_valid, .data = .{ .double = vs[i..][0..1] } },
                },
                .len = 1,
                .segment = @intCast(i),
            });
        }
        try drain(st, workers);
        const tbl = (try st.seal(st.ctx)).sealed.groups;
        try t.expectEqual(@as(usize, 7), tbl.len);
        var brief: std.heap.ArenaAllocator = .init(a);
        defer brief.deinit();
        const got = try tbl.gather(tbl.ctx, &.{ 0, 1, 2, 3, 4, 5, 6 }, .{ .allocator = brief.allocator(), .bytes = 0 });
        for (0..7) |gi| {
            const g: usize = @intCast(rows.value(got.columns[0], gi).?.int);
            for (0..4) |ai| {
                const bits: ?u64 = if (rows.value(got.columns[1 + ai], gi)) |v| @bitCast(v.double) else null;
                if (wi == 0) first_bits[g][ai] = bits else try t.expectEqual(first_bits[g][ai], bits);
            }
        }
    }
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 1.0))), first_bits[0][0]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 2.0))), first_bits[0][1]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 1.0))), first_bits[0][2]);
    try t.expectEqual(@as(?u64, @bitCast(@sqrt(@as(f64, 2.0)))), first_bits[0][3]);
    for (0..4) |ai| try t.expectEqual(@as(?u64, @bitCast(@as(f64, 0.0))), first_bits[1][ai]);
    try t.expectEqual(@as(?u64, @bitCast(inf)), first_bits[2][0]);
    try t.expectEqual(@as(?u64, @bitCast(inf)), first_bits[2][1]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 1e200))), first_bits[2][2]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 0.015555549727546728))), first_bits[3][0]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 0.023333324591320093))), first_bits[3][1]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 0.12472188952844937))), first_bits[3][2]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 0.1527524945502367))), first_bits[3][3]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 0.0))), first_bits[4][0]);
    try t.expectEqual(@as(?u64, null), first_bits[4][1]);
    try t.expectEqual(@as(?u64, @bitCast(@as(f64, 0.0))), first_bits[4][2]);
    try t.expectEqual(@as(?u64, null), first_bits[4][3]);
    for (0..4) |ai| try t.expect(std.math.isNan(@as(f64, @bitCast(first_bits[5][ai].?))));
    for (0..4) |ai| try t.expectEqual(@as(?u64, null), first_bits[6][ai]);

    // Tight lease OOM on widening across 2 workers.
    const RunOom = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const st = try group.start(step, &.{}, .{ .allocator = alloc, .bytes = 1 << 20 }, 2, evaluator);
            defer st.deinit(st.ctx);
            const k0 = [_]i64{ 0, 0 };
            const v0 = [_]f64{ 1e10, 1.0 };
            const k1 = [_]i64{ 0, 0 };
            const v1 = [_]f64{ 1e200, 2.0 };
            _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &k0 } }, .{ .data = .{ .double = &v0 } } },
                .len = 2,
                .segment = 0,
            });
            _ = try st.worker(st.ctx, 1).tile(st.worker(st.ctx, 1).ctx, .{
                .columns = &.{ .{ .data = .{ .int = &k1 } }, .{ .data = .{ .double = &v1 } } },
                .len = 2,
                .segment = 1,
            });
            try drain(st, 2);
            const tbl = (try st.seal(st.ctx)).sealed.groups;
            try t.expectEqual(@as(usize, 1), tbl.len);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

test "ROLLUP regroup merges exact variance without mutating donor" {
    const a = t.allocator;
    const lease: c.Lease = .{ .allocator = a, .bytes = 1 << 20 };
    const ks = [_]i64{ 1, 2, 1, 2 };
    const vs = [_]f64{ 1e16, 1e16 + 2.0, 1e16, 1e16 + 2.0 };
    const tile: c.Tile = .{
        .len = ks.len,
        .segment = 0,
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .data = .{ .double = &vs } } },
    };
    const fine_schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64 },
        .{ .name = "vp", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "vs", .meaning = c.Meaning.float64, .nullable = true },
    };
    const coarse_schema: c.Schema = &.{
        .{ .name = "vp", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "vs", .meaning = c.Meaning.float64, .nullable = true },
    };
    const totals_spec: []const c.Total = &.{.{ .keep = .variance, .arg = .of(1) }};
    const answers: []const c.Answer = &.{
        .{ .of = 0, .as = .var_pop },
        .{ .of = 0, .as = .var_samp },
    };

    const direct = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = coarse_schema,
        .op = .{ .group = .{ .keys = &.{}, .totals = totals_spec, .answers = answers } },
    }, &.{}, lease, 1, evaluator);
    defer direct.deinit(direct.ctx);
    _ = try direct.worker(direct.ctx, 0).tile(direct.worker(direct.ctx, 0).ctx, tile);
    try drain(direct, 1);
    const want = (try direct.seal(direct.ctx)).sealed.groups;

    const fine = try group.start(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = fine_schema,
        .op = .{ .group = .{ .keys = &.{.of(0)}, .totals = totals_spec, .answers = answers, .purpose = .regroup } },
    }, &.{}, lease, 1, evaluator);
    defer fine.deinit(fine.ctx);
    _ = try fine.worker(fine.ctx, 0).tile(fine.worker(fine.ctx, 0).ctx, tile);
    try drain(fine, 1);
    const fine_prod = (try fine.seal(fine.ctx)).sealed;

    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const some: c.Lease = .{ .allocator = arena.allocator(), .bytes = 0 };
    const before_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1 }, some);

    const coarse = try group.startAgain(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = coarse_schema,
        .op = .{ .regroup = .{ .groups = .{ .step = .of(0) }, .keys = &.{}, .calls = &.{ 1, 2 } } },
    }, &.{fine_prod}, lease, 1, evaluator);
    defer coarse.deinit(coarse.ctx);
    try drain(coarse, 1);
    const got = (try coarse.seal(coarse.ctx)).sealed.groups;

    const want_t = try want.gather(want.ctx, &.{0}, some);
    const got_t = try got.gather(got.ctx, &.{0}, some);
    try t.expectEqual(@as(u64, @bitCast(want_t.columns[0].data.double[0])), @as(u64, @bitCast(got_t.columns[0].data.double[0])));
    try t.expectEqual(@as(u64, @bitCast(want_t.columns[1].data.double[0])), @as(u64, @bitCast(got_t.columns[1].data.double[0])));
    try t.expectEqual(@as(f64, 1.0), got_t.columns[0].data.double[0]);
    try t.expectEqual(@as(f64, 4.0 / 3.0), got_t.columns[1].data.double[0]);

    const after_fine = try fine_prod.mergeable.view.gather(fine_prod.mergeable.view.ctx, &.{ 0, 1 }, some);
    for (0..2) |i| try expectValue(rows.value(before_fine.columns[1], i), after_fine.columns[1], i);
}
