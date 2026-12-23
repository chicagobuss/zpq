//! GROUP BY and its first look for candidates, against an oracle that goes through the rows once, in order.

const std = @import("std");
const c = @import("../contract.zig");
const candidates = @import("candidates.zig");
const group = @import("group.zig");
const rows = @import("rows.zig");
const t = std.testing;

fn column(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
    return tile.columns[id.index()];
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = column };

const schema: c.Schema = &.{
    .{ .name = "name", .ty = .text, .nullable = true },
    .{ .name = "size", .ty = .double, .nullable = true },
    .{ .name = "count(*)", .ty = .int },
    .{ .name = "count(v)", .ty = .int },
    .{ .name = "sum(v)", .ty = .int, .nullable = true },
    .{ .name = "sum(d)", .ty = .double, .nullable = true },
};
const by_two: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .group = .{
    .keys = &.{ .of(0), .of(1) },
    .calls = &.{
        .{ .kind = .count },
        .{ .kind = .count, .arg = .of(2) },
        .{ .kind = .sum, .arg = .of(2) },
        .{ .kind = .sum, .arg = .of(3) },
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

/// Some rows as one tile, with a dictionary of their own for the names. The bytes are gone once `scratch` is.
fn tileOf(scratch: std.mem.Allocator, input: []const Row, segment: u64, first: u64) !c.Tile {
    const n = input.len;
    const words = wordCount(n);
    const codes = try scratch.alloc(u32, n);
    const sizes = try scratch.alloc(f64, n);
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
        v[i] = row.v orelse -1;
        d[i] = row.d;
        for ([_]bool{ row.name != null, row.size != null, row.v != null, row.kept }, 0..) |set, k|
            if (set) setBit(valid[k * words ..][0..words], i);
    }
    const columns = try scratch.dupe(c.Column, &.{
        .{ .valid = valid[0..words], .data = .{ .dictionary = .{ .values = .{ .text = values }, .codes = codes } } },
        .{ .valid = valid[words..][0..words], .data = .{ .double = sizes } },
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
    for (0..workers) |w| {
        const worker = store.worker(store.ctx, w);
        _ = try worker.drain(worker.ctx);
    }
    return store.seal(store.ctx);
}

fn randomRow(random: std.Random, wide: bool) Row {
    const sizes = [_]f64{ 0.0, -0.0, 1.5, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64) };
    const values = [_]f64{ 1e16, -1e16, 0.1, 1e-9, 3, 1e300, -1e300 };
    const size = sizes[random.uintLessThan(usize, sizes.len)];
    return .{
        .name = if (random.uintLessThan(u8, 6) == 0) null else random.uintLessThan(u8, names.len),
        .size = if (!wide) 1 else if (random.uintLessThan(u8, 7) == 0) null else size,
        .v = if (random.boolean()) null else random.intRangeAtMost(i64, -5, 5),
        .d = values[random.uintLessThan(usize, values.len)],
        .kept = random.uintLessThan(u8, 5) > 0,
    };
}

fn sameKey(a: Row, b: Row) bool {
    if (a.name != b.name) return false;
    const x = a.size orelse return b.size == null;
    const y = b.size orelse return false;
    return x == y or std.math.isNan(x) and std.math.isNan(y);
}

test "groups come in order of first appearance with the same totals for any number of workers" {
    var prng = std.Random.DefaultPrng.init(3);
    const random = prng.random();
    var input: [600]Row = undefined;
    for (&input) |*row| row.* = randomRow(random, true);
    var coded_two = by_two;
    coded_two.op.group.loop = .coded;
    for ([_]c.Step{ by_two, coded_two }) |step| for ([_]usize{ 0, 1, 64, 600 }) |n| for ([_]usize{ 1, 7, 100 }) |per| for ([_]usize{ 1, 2, 3, 8 }) |workers| {
        const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 0 }, workers, evaluator);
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
                if (earlier.kept and sameKey(earlier, row)) break true;
            } else false;
            if (seen) continue;
            var count: i64 = 0;
            var with_v: i64 = 0;
            var sum: i64 = 0;
            var doubles: @import("exact.zig").Sum = .{};
            defer doubles.deinit(t.allocator);
            for (input[i..n]) |other| if (other.kept and sameKey(other, row)) {
                count += 1;
                if (other.v) |v| {
                    with_v += 1;
                    sum += v;
                }
                try doubles.add(t.allocator, other.d);
            };
            try expectValue(if (row.name) |name| .{ .text = names[name] } else null, got.columns[0], next);
            try expectValue(if (row.size) |x| .{ .double = asKey(x) } else null, got.columns[1], next);
            try expectValue(.{ .int = count }, got.columns[2], next);
            try expectValue(.{ .int = with_v }, got.columns[3], next);
            try expectValue(if (with_v > 0) .{ .int = sum } else null, got.columns[4], next);
            try expectValue(.{ .double = doubles.value() }, got.columns[5], next);
            next += 1;
        }
        try t.expectEqual(next, table.len);
    };
}

/// Zeros of both signs are one key, and so are all NaNs.
fn asKey(x: f64) f64 {
    return if (x == 0) 0 else if (std.math.isNan(x)) std.math.nan(f64) else x;
}

/// Not only equal: the same bits.
fn expectValue(want: ?rows.Value, from: c.Column, i: usize) !void {
    const got = rows.value(from, i);
    try t.expectEqual(want == null, got == null);
    if (want) |value| switch (value) {
        .text => |text| try t.expectEqualStrings(text, got.?.text),
        .double => |x| try t.expectEqual(@as(u64, @bitCast(x)), @as(u64, @bitCast(got.?.double))),
        else => try t.expectEqual(value, got.?),
    };
}

/// Some of the calls of `by_two`, over all rows.
fn withoutKeys(comptime from: usize, comptime to: usize) c.Step {
    const plan: c.GroupPlan = .{ .keys = &.{}, .calls = by_two.op.group.calls[from..to] };
    return .{ .relation = .of(0), .inputs = &.{}, .schema = schema[2 + from .. 2 + to], .op = .{ .group = plan } };
}

test "coded 1-key dictionary loop matches the oracle for any number of workers, including exact doubles and OOM" {
    const by_one_schema: c.Schema = &.{ schema[0], schema[2], schema[3], schema[4], schema[5] };
    const by_one: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = by_one_schema, .op = .{ .group = .{
        .keys = &.{.of(0)},
        .calls = by_two.op.group.calls,
        .loop = .coded,
    } } };
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();
    var input: [600]Row = undefined;
    for (&input) |*row| row.* = randomRow(random, false);
    for ([_]usize{ 0, 1, 64, 600 }) |n| for ([_]usize{ 1, 7, 100 }) |per| for ([_]usize{ 1, 2, 3, 8 }) |workers| {
        const store = try group.start(by_one, &.{}, .{ .allocator = t.allocator, .bytes = 0 }, workers, evaluator);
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
                if (earlier.kept and earlier.name == row.name) break true;
            } else false;
            if (seen) continue;
            var count: i64 = 0;
            var with_v: i64 = 0;
            var sum: i64 = 0;
            var doubles: @import("exact.zig").Sum = .{};
            defer doubles.deinit(t.allocator);
            for (input[i..n]) |other| if (other.kept and other.name == row.name) {
                count += 1;
                if (other.v) |v| {
                    with_v += 1;
                    sum += v;
                }
                try doubles.add(t.allocator, other.d);
            };
            try expectValue(if (row.name) |name| .{ .text = names[name] } else null, got.columns[0], next);
            try expectValue(.{ .int = count }, got.columns[1], next);
            try expectValue(.{ .int = with_v }, got.columns[2], next);
            try expectValue(if (with_v > 0) .{ .int = sum } else null, got.columns[3], next);
            try expectValue(.{ .double = doubles.value() }, got.columns[4], next);
            next += 1;
        }
        try t.expectEqual(next, table.len);
    };
    try t.checkAllAllocationFailures(t.allocator, small, .{ by_one, group.start });
}

test "coded loop handles duplicate dictionary codes in first-appearance order, plain fallback, and 2-key product" {
    const a = t.allocator;
    // 1-key with duplicate "a" at codes 0 and 2 (code 2 appears first at row 0), NULL key, and mixed plain tile.
    {
        const s1: c.Schema = &.{
            .{ .name = "tag", .ty = .text, .nullable = true },
            .{ .name = "n", .ty = .int },
            .{ .name = "s", .ty = .int, .nullable = true },
        };
        const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = s1, .op = .{ .group = .{
            .keys = &.{.of(0)},
            .calls = &.{ .{ .kind = .count }, .{ .kind = .sum, .arg = .of(1) } },
            .loop = .coded,
        } } };
        const st = try group.start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 2, evaluator);
        defer st.deinit(st.ctx);

        const dict0 = [_]c.Text{ "a", "b", "a" };
        const codes0 = [_]u32{ 2, 1, 0, 0, 1 };
        const valid0 = [_]u64{0b10111};
        const keep0 = [_]u64{0b01111};
        const vals0 = [_]i64{ 10, 30, 20, 40, 999 };
        const w0 = st.worker(st.ctx, 0);
        _ = try w0.tile(w0.ctx, .{ .columns = &.{
            .{ .valid = &valid0, .data = .{ .dictionary = .{ .values = .{ .text = &dict0 }, .codes = &codes0 } } },
            .{ .data = .{ .int = &vals0 } },
        }, .len = 5, .segment = 0, .keep = &keep0 });

        const tags1 = [_]c.Text{ "b", "a", "" };
        const valid1 = [_]u64{0b011};
        const vals1 = [_]i64{ 5, 1, 7 };
        const w1 = st.worker(st.ctx, 1);
        _ = try w1.tile(w1.ctx, .{ .columns = &.{
            .{ .valid = &valid1, .data = .{ .text = &tags1 } },
            .{ .data = .{ .int = &vals1 } },
        }, .len = 3, .segment = 1 });

        _ = try w0.drain(w0.ctx);
        _ = try w1.drain(w1.ctx);
        const gt = (try st.seal(st.ctx)).sealed.groups;
        try t.expectEqual(@as(usize, 3), gt.len);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const got = try gt.gather(gt.ctx, &.{ 0, 1, 2 }, .{ .allocator = arena.allocator(), .bytes = 0 });
        try expectValue(.{ .text = "a" }, got.columns[0], 0);
        try expectValue(.{ .int = 3 }, got.columns[1], 0);
        try expectValue(.{ .int = 31 }, got.columns[2], 0);
        try expectValue(.{ .text = "b" }, got.columns[0], 1);
        try expectValue(.{ .int = 2 }, got.columns[1], 1);
        try expectValue(.{ .int = 35 }, got.columns[2], 1);
        try expectValue(null, got.columns[0], 2);
        try expectValue(.{ .int = 2 }, got.columns[1], 2);
        try expectValue(.{ .int = 47 }, got.columns[2], 2);
    }

    // 2-key dictionary product with NULLs on both keys.
    {
        const s2: c.Schema = &.{
            .{ .name = "k0", .ty = .int, .nullable = true },
            .{ .name = "k1", .ty = .text, .nullable = true },
            .{ .name = "n", .ty = .int },
            .{ .name = "s", .ty = .int, .nullable = true },
        };
        const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = s2, .op = .{ .group = .{
            .keys = &.{ .of(0), .of(1) },
            .calls = &.{ .{ .kind = .count }, .{ .kind = .sum, .arg = .of(2) } },
            .loop = .coded,
        } } };
        const st = try group.start(step, &.{}, .{ .allocator = a, .bytes = 16384 }, 1, evaluator);
        defer st.deinit(st.ctx);
        const d0 = [_]i64{ 10, 20 };
        const c0 = [_]u32{ 0, 1, 0, 0 };
        const v0 = [_]u64{0b0111};
        const d1 = [_]c.Text{ "x", "y" };
        const c1 = [_]u32{ 0, 1, 0, 0 };
        const v1 = [_]u64{0b1101};
        const sv = [_]i64{ 5, 10, 7, 100 };
        const w = st.worker(st.ctx, 0);
        _ = try w.tile(w.ctx, .{ .columns = &.{
            .{ .valid = &v0, .data = .{ .dictionary = .{ .values = .{ .int = &d0 }, .codes = &c0 } } },
            .{ .valid = &v1, .data = .{ .dictionary = .{ .values = .{ .text = &d1 }, .codes = &c1 } } },
            .{ .data = .{ .int = &sv } },
        }, .len = 4, .segment = 0 });
        _ = try w.drain(w.ctx);
        const gt = (try st.seal(st.ctx)).sealed.groups;
        try t.expectEqual(@as(usize, 3), gt.len);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const got = try gt.gather(gt.ctx, &.{ 0, 1, 2 }, .{ .allocator = arena.allocator(), .bytes = 0 });
        try t.expectEqualSlices(i64, &.{ 2, 1, 1 }, got.columns[2].data.int);
        try t.expectEqualSlices(i64, &.{ 12, 10, 100 }, got.columns[3].data.int);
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
        try expectValue(if (input.len > 0) .{ .int = 4 } else null, got.columns[2], 0);
    };
}

test "an integer sum past 64 bits is an error, but only once all of it is there" {
    const step = withoutKeys(2, 3);
    const big = std.math.maxInt(i64);
    var prng = std.Random.DefaultPrng.init(5);
    for ([_]i64{ 0, -1 }) |last| for ([_]usize{ 1, 3 }) |workers| {
        var input: [3]Row = @splat(.{ .name = 1, .size = null, .v = big, .d = 0, .kept = true });
        input[1].v = 1;
        input[2].v = last;
        const store = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 0 }, workers, evaluator);
        defer store.deinit(store.ctx);
        const got = feed(store, &input, 1, workers, prng.random());
        if (last == 0) try t.expectError(error.SumOverflow, got) else try t.expectEqual(1, (try got).sealed.groups.len);
    };
}

fn small(a: std.mem.Allocator, step: c.Step, start: c.Start) !void {
    var prng = std.Random.DefaultPrng.init(6);
    const random = prng.random();
    var input: [40]Row = undefined;
    for (&input) |*row| row.* = randomRow(random, step.schema.len > 2);
    const store = try start(step, &.{}, .{ .allocator = a, .bytes = 0 }, 2, evaluator);
    defer store.deinit(store.ctx);
    _ = try feed(store, &input, 9, 2, random);
}

const by_name: c.Schema = &.{ schema[0], schema[2] };
fn countOf(wanted: usize) c.Step {
    const plan: c.GroupPlan = .{ .keys = &.{.of(0)}, .calls = &.{.{ .kind = .count }}, .loop = .{ .candidates = wanted } };
    return .{ .relation = .of(0), .inputs = &.{}, .schema = by_name, .op = .{ .group = plan } };
}

test "running out of memory anywhere in a grouping loses nothing" {
    try t.checkAllAllocationFailures(t.allocator, small, .{ by_two, group.start });
    var coded_two = by_two;
    coded_two.op.group.loop = .coded;
    try t.checkAllAllocationFailures(t.allocator, small, .{ coded_two, group.start });
    try t.checkAllAllocationFailures(t.allocator, small, .{ countOf(1), candidates.start });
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
        .data = .{ .dictionary = .{ .values = .{ .text = texts }, .codes = codes.items } },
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
        const plain: c.Tile = .{ .columns = &.{.{ .data = .{ .text = &.{ "a", "a" } } }}, .len = 2 };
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
        const want: i64 = if (key) |text| (if (text.text.len == 0) 3 else 1) else 6;
        try expectValue(.{ .int = want }, got.columns[1], i);
    }
}

test "shared Accum owns NULL, overflow, exact double, and partial merges" {
    const groups = @import("groups.zig");
    const a = t.allocator;

    // Empty sum -> NULL; non-empty -> exact value; overflow -> SumOverflow.
    var isum = try groups.Accum.init(.sum, .int);
    defer isum.deinit(a);
    try t.expectEqual(@as(?rows.Value, null), try isum.finish());
    try isum.add(a, null);
    try t.expectEqual(@as(?rows.Value, null), try isum.finish());
    try isum.add(a, .{ .int = std.math.maxInt(i64) });
    try isum.add(a, .{ .int = 1 });
    try t.expectError(error.SumOverflow, isum.finish());
    try isum.merge(a, .{ .int = .{ .seen = 1, .sum = -1 } });
    try t.expectEqual(@as(i64, std.math.maxInt(i64)), (try isum.finish()).?.int);

    // Exact double sum across extreme magnitude swings, including int promotion and partial merge.
    var d1 = try groups.Accum.init(.sum, .double);
    defer d1.deinit(a);
    var d2 = try groups.Accum.init(.sum, .double);
    defer d2.deinit(a);
    try d1.add(a, .{ .double = 1e16 });
    try d1.add(a, .{ .int = 1 });
    try d2.add(a, .{ .double = -1e16 });
    try d2.add(a, .{ .double = 1e-16 });
    try d1.merge(a, d2);
    try t.expectEqual(@as(f64, 1.0 + 1e-16), (try d1.finish()).?.double);

    // Totals.mergePartial feeds finished partials directly into a Part without per-row Value tagging.
    const step_plan: c.GroupPlan = .{
        .keys = &.{.of(0)},
        .calls = &.{ .{ .kind = .count }, .{ .kind = .sum, .arg = .of(1) }, .{ .kind = .sum, .arg = .of(2) } },
    };
    const part_schema: c.Schema = &.{
        .{ .name = "k", .ty = .int },
        .{ .name = "c", .ty = .int },
        .{ .name = "si", .ty = .int, .nullable = true },
        .{ .name = "sd", .ty = .double, .nullable = true },
    };
    var part = try groups.Part.init(a, step_plan, part_schema);
    defer part.deinit();
    const key_col = [_]c.Column{.{ .data = .{ .int = &.{42} } }};
    const src: rows.Source = .{ .columns = &key_col };
    var h: [1]u64 = undefined;
    rows.hash(src, .{ .range = .{ .start = 0, .len = 1 } }, .equal, &h, null);
    const g = try part.find(src, 0, h[0], .{ .segment = 2, .row = 0 });
    // Another worker saw the same key earlier in the file, and that is where the group belongs.
    var other = try groups.Part.init(a, step_plan, part_schema);
    defer other.deinit();
    _ = try other.find(src, 0, h[0], .{ .segment = 0, .row = 5 });
    try part.take(&other, 0, 1);
    try t.expectEqual(1, part.hashes.items.len);
    try t.expectEqual(c.Position{ .segment = 0, .row = 5 }, part.keys.positions.items[g]);

    try part.totals[0].mergePartial(a, g, .{ .count = 7 });
    try part.totals[1].mergePartial(a, g, .{ .int = .{ .seen = 2, .sum = 99 } });
    try part.totals[2].mergePartial(a, g, d1);
    try part.totals[2].mergePartial(a, g, .{ .double = .{ .seen = 0, .sum = .{} } });
    try part.sort();
    for (part.totals) |tot| try tot.check();

    var parts: groups.Parts = .{ .list = try a.dupe(groups.Part, &.{part}), .schema = part_schema };
    part = .{};
    defer parts.deinit(a);
    const tbl = try parts.table(a);
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const got = try tbl.gather(tbl.ctx, &.{0}, .{ .allocator = arena.allocator(), .bytes = 0 });
    try expectValue(.{ .int = 7 }, got.columns[1], 0);
    try expectValue(.{ .int = 99 }, got.columns[2], 0);
    try expectValue(.{ .double = 1.0 + 1e-16 }, got.columns[3], 0);
}
