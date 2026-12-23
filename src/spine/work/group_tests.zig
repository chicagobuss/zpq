//! GROUP BY and its first look for candidates, against an oracle that goes through the rows once, in order.

const std = @import("std");
const c = @import("../contract.zig");
const candidates = @import("candidates.zig");
const Codes = @import("group_coded.zig").Codes;
const group = @import("group.zig");
const rows = @import("rows.zig");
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
/// The bytes are gone once `scratch` is.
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
    const columns = try scratch.dupe(c.Column, &.{
        .{ .valid = valid[0..words], .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = codes } } },
        .{ .valid = valid[words..][0..words], .data = if (segment % 2 == 0)
            .{ .dictionary = .{ .values = .{ .double = &sizes_of }, .codes = size_codes } }
        else
            .{ .double = sizes } },
        .{ .valid = valid[2 * words ..][0..words], .data = .{ .int = v } },
        .{ .data = .{ .double = d } },
    });
    return .{ .columns = columns, .len = n, .segment = segment, .first = first, .keep = valid[3 * words ..][0..words] };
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
    var input: [5000]Row = undefined;
    for (&input) |*row| row.* = randomRow(random, true);
    // The last size makes two tiles of three blocks each.
    const sizes = [_][2]usize{ .{ 0, 1 }, .{ 1, 1 }, .{ 64, 1 }, .{ 600, 7 }, .{ 600, 100 }, .{ 5000, 5000 } };
    const all_steps = [_]c.Step{ by(2, .general), by(2, .coded), by(1, .general), by(1, .coded) };
    // With little memory the workers have their groups in common after the first block of rows, else never.
    const memory = [_]usize{ 0, std.math.maxInt(usize) };
    for (all_steps) |step| for (sizes) |size| for ([_]usize{ 1, 2, 3, 8 }) |workers| for (memory) |bytes| {
        const n, const per = size;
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
            if ((try worker.drain(worker.ctx)).flow == .more) more = true;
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
    const plain: c.Column = .{ .data = .{ .int = &.{ 1, 2 } } };
    const values = try a.alloc(i64, 2000);
    const more: c.Column = .{ .data = .{ .dictionary = .{ .values = .{ .int = values }, .codes = &codes } } };
    for ([_]struct { []const c.Column, usize, usize, bool }{
        .{ &.{few}, 2, all, true },
        .{ &.{ few, few }, 2, all, true },
        .{ &.{plain}, 2, all, false },
        .{ &.{ few, plain }, 2, all, false },
        .{ &.{more}, 5000, all, true },
        .{ &.{more}, 2, all, false }, // 2,001 codes to clear for two rows
        .{ &.{ few, more }, 2, all, false },
        .{ &.{few}, 2, 8 * 3 * @sizeOf(u32), true }, // two values and NULL
        .{ &.{few}, 2, 8 * 3 * @sizeOf(u32) - 1, false }, // memory for one less
    }) |case| {
        const keys, const len, const memory, const want = case;
        var by_code: Codes = try .init(a, schema[0..keys.len], 1, memory);
        const known = try by_code.start(a, keys, len);
        try t.expectEqual(want, known != null);
        if (known) |some| for (keys, some[0..keys.len]) |key, places| switch (key.data.dictionary.values) {
            inline else => |of_key| try t.expectEqual(1 + of_key.len, places.len),
        };
    }
    // All workers' places together take an eighth of the memory at most.
    try t.expectEqual(0, (try Codes.init(a, schema[0..1], 8, 0)).most);
    try t.expect((try Codes.init(a, schema[0..1], 8, 4 << 20)).most * 8 * @sizeOf(u32) <= 4 << 17);
}

/// `n` rows with every pair of two keys, each of them with `side` values, in tiles whose codes differ.
fn pairs(side: u32, memory: usize) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const both: c.Schema = &.{ by_name[0], by_name[0], by_name[1] };
    const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = both, .op = .{ .group = .{
        .keys = &.{ .of(0), .of(1) },
        .totals = &.{.{ .keep = .count }},
        .loop = .coded,
    } } };
    const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = memory }, 1, evaluator);
    defer store.deinit(store.ctx);
    const worker = store.worker(store.ctx, 0);
    const n = side * side;
    for (0..3) |segment| {
        const values = try a.alloc(c.Text, side);
        for (values, 0..) |*value, i| value.* = try std.fmt.allocPrint(a, "{d}", .{(i + segment) % side});
        const x = try a.alloc(u32, n);
        const y = try a.alloc(u32, n);
        for (x, y, 0..) |*one, *other, i| {
            one.* = @intCast((i / side + side - segment) % side);
            other.* = @intCast((i + side - segment) % side);
        }
        const columns = [_]c.Column{
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = x } } },
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = y } } },
        };
        _ = try worker.tile(worker.ctx, .{ .columns = &columns, .len = n, .segment = segment });
    }
    try drain(store, 1);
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
    try pairs(3, std.math.maxInt(usize));
    try pairs(70, std.math.maxInt(usize)); // the first block has 15 of the first key's values, the last one all
    try pairs(70, 8 * 71 * @sizeOf(u32)); // room for the codes of each key, but not for the grid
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
    const names_of: c.Column = .{
        .valid = valid,
        .data = .{ .dictionary = .{ .values = .{ .bytes = texts }, .codes = codes.items } },
    };
    const tile: c.Tile = .{ .columns = &.{names_of}, .len = codes.items.len, .segment = segment };
    const worker = store.worker(store.ctx, segment % 2);
    return worker.tile(worker.ctx, tile);
}

test "candidates are proven only if what was left out cannot win" {
    // One text is wanted, so a tile keeps 68. In the first segment `top` stands `lead` times, and 99 others once each.
    var texts: [100]c.Text = undefined;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (&texts, 0..) |*text, i| text.* = try std.fmt.allocPrint(arena.allocator(), "{d}", .{i});
    for ([_]usize{ 1, 2, 3, 4 }) |lead| {
        const store = try candidates.start(countOf(1), &.{}, .{ .allocator = t.allocator, .bytes = 0 }, 2, evaluator);
        defer store.deinit(store.ctx);
        var counts: [100]usize = @splat(1);
        counts[0] = lead;
        // In each of two segments one row of any other text can have been left out: two in all.
        _ = try countIn(store, 0, &texts, &counts, 0);
        counts[0] = 0;
        _ = try countIn(store, 1, &texts, &counts, 0);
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
    }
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
    const store = try start(countOf(2), &.{}, lease, 2, evaluator);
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
    for ([_]c.Lane{ .int, .wide, .double }) |lane| {
        var sum: totals.Sum = try .init(lane);
        defer sum.deinit(a);
        try sum.add(a, null);
        try t.expectEqual(null, try sum.finish());
    }
    try t.expectError(error.UnsupportedAggregate, totals.Sum.init(.bytes));

    var many: totals.Int = .{};
    try many.add(a, std.math.maxInt(i64));
    var one: totals.Int = .{};
    try one.addAll(a, &.{ 3, -2 });
    try many.merge(a, &one);
    try t.expectEqual(1 << 63, (try many.value()).?.wide);
}

test "a group of two parts begins where its first row is, whichever part had it" {
    const groups = @import("groups.zig");
    const a = t.allocator;
    const layout: groups.Layout = try .init(a, by_name[0..1], &.{.{ .keep = .count }}, false);
    defer layout.deinit(a);
    const key: groups.Part.Lent = .{ .row = .{ .columns = &.{.{ .data = .{ .bytes = &.{"a"} } }}, .lane = 0 } };
    for ([_]u64{ 0, 1 }) |early| {
        var part: groups.Part = .init(a, &layout);
        defer part.deinit();
        var other: groups.Part = .init(a, &layout);
        defer other.deinit();
        part.total(.count, 0, try part.find(key, 7, .{ .segment = 1 - early, .row = 5 })).n = 3;
        other.total(.count, 0, try other.find(key, 7, .{ .segment = early, .row = 5 })).n = 4;
        try part.take(&other, 0);
        try t.expectEqual(1, part.len());
        try t.expectEqual(c.Position{ .segment = 0, .row = 5 }, part.positions.items[0]);
        try expectValue(.{ .int = 7 }, .{ .data = .{ .int = &.{part.value(1, 0).?.int} } }, 0);
    }
}
