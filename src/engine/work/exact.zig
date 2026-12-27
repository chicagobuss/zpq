//! Sums of doubles that come out the same whatever the order of adding, and so with any number of workers.
//!
//! Adding two doubles loses at most what a third double can hold. As long as the exact sum fits in two, that is all a
//! sum needs: to add these two rounds it once. A sum that doesn't fit, because its values are too far apart in size,
//! goes on in one integer wide enough for every double there is.

const std = @import("std");
const wire = @import("wire.zig");
const Allocator = std.mem.Allocator;

pub const Sum = struct {
    /// The exact sum is `high + low`. What that rounds to matters only at the end, so nobody works it out for each value.
    high: f64 = 0,
    /// Never NaN in such a sum. So adding to one that isn't, because it has no values yet or is in a `Wide`, is seen by
    /// the check that every addition needs anyway.
    low: f64 = nothing,

    const nothing: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0001));
    /// `high` is where the `Wide` is.
    const in_wide: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0002));

    pub fn deinit(s: *Sum, a: Allocator) void {
        if (s.asWide()) |wide| a.destroy(wide);
        s.* = .{};
    }

    /// How many bytes it has allocated.
    pub fn apart(s: *const Sum) usize {
        return if (s.asWide() != null) @sizeOf(Wide) else 0;
    }

    pub fn add(s: *Sum, a: Allocator, x: f64) !void {
        if (s.fits(x)) return;
        if (s.empty() and std.math.isFinite(x)) {
            s.* = .{ .high = x, .low = 0 };
            return;
        }
        if (s.closer() and s.fits(x)) return;
        try s.widen(a);
        s.asWide().?.add(x);
    }

    /// Add `x` so many times. That is as much as adding its products with the powers of two that make up `times`, and
    /// those are exact. Where one could be too large for a double, nothing of it is added like that.
    pub fn addTimes(s: *Sum, a: Allocator, x: f64, times: u64) !void {
        if (times == 0) return;
        // Zero and what isn't finite are the same however often they come.
        if (times == 1 or x == 0 or !std.math.isFinite(x)) return s.add(a, x);
        const highest: u6 = @intCast(63 - @clz(times));
        if (!std.math.isFinite(x * @as(f64, @floatFromInt(@as(u64, 1) << highest)))) {
            try s.widen(a);
            return s.asWide().?.addTimes(x, times);
        }
        var left = times;
        while (left != 0) : (left &= left - 1) try s.add(a, x * @as(f64, @floatFromInt(left & -%left)));
    }

    pub fn merge(s: *Sum, a: Allocator, more: Sum) !void {
        if (more.empty()) return;
        if (more.asWide()) |wide| {
            try s.widen(a);
            return s.asWide().?.merge(wide);
        }
        try s.add(a, more.high);
        if (more.low != 0) try s.add(a, more.low);
    }

    /// Null if nothing was added.
    pub fn value(s: Sum) ?f64 {
        if (s.empty()) return null;
        if (s.asWide()) |wide| return wide.value();
        // Zero has a sign, and to add another would lose it.
        return if (s.low == 0) s.high else s.high + s.low;
    }

    /// Both doubles. If the sum is in a `Wide`, all of that follows after the block.
    pub fn sent(s: *const Sum) [2]u64 {
        return .{ if (s.asWide() != null) 0 else @bitCast(s.high), @bitCast(s.low) };
    }
    pub fn sendApart(s: *const Sum, out: *wire.Out) !void {
        const wide = s.asWide() orelse return;
        for (wide.words) |word| try out.word(word);
        try out.word(@bitCast(wide.special));
    }
    pub fn received(words: [2]u64, in: *wire.In) !Sum {
        if (words[1] != @as(u64, @bitCast(in_wide))) return .{ .high = @bitCast(words[0]), .low = @bitCast(words[1]) };
        const wide = try in.brief.create(Wide);
        for (&wide.words) |*word| word.* = try in.word();
        wide.special = @bitCast(try in.word());
        return .{ .high = @bitCast(@as(u64, @intFromPtr(wide))), .low = in_wide };
    }

    fn empty(s: Sum) bool {
        return @as(u64, @bitCast(s.low)) == @as(u64, @bitCast(nothing));
    }

    fn asWide(s: Sum) ?*Wide {
        if (@as(u64, @bitCast(s.low)) != @as(u64, @bitCast(in_wide))) return null;
        return @ptrFromInt(@as(usize, @intCast(@as(u64, @bitCast(s.high)))));
    }

    /// Add `x` if the result still fits in two doubles, or change nothing.
    inline fn fits(s: *Sum, x: f64) bool {
        const high, const lost = both(s.high, x);
        const low, const too_much = both(s.low, lost);
        // Where something wasn't a finite number, it has left a NaN here.
        if (too_much != 0) return false;
        s.high, s.low = .{ high, low };
        return true;
    }

    /// What was lost can have become as large as one of the values. In `high` there may be room for a part of that, and
    /// then `low` has more for what comes. Whether that is so.
    fn closer(s: *Sum) bool {
        if (std.math.isNan(s.low)) return false; // no values, or a `Wide`
        const high, const low = both(s.high, s.low);
        // The two can round to more than there is, and what comes next may take that back. A `Wide` has room for it.
        if (low == s.low or !std.math.isFinite(high)) return false;
        s.high, s.low = .{ high, low };
        return true;
    }

    fn widen(s: *Sum, a: Allocator) !void {
        if (s.asWide() != null) return;
        const wide = try a.create(Wide);
        wide.* = .{};
        if (!s.empty()) {
            wide.add(s.high);
            wide.add(s.low);
        }
        s.* = .{ .high = @bitCast(@as(u64, @intFromPtr(wide))), .low = in_wide };
    }

    /// Add many values. Each addition waits for the one before it, so this keeps several sums side by side, and because
    /// they are exact it doesn't matter which value went to which.
    pub fn addAll(s: *Sum, a: Allocator, values: []const f64) !void {
        const n = 8;
        var high: @Vector(n, f64) = @splat(-0.0);
        var low: @Vector(n, f64) = @splat(0);
        const whole = values.len - values.len % n;
        var from: usize = 0;
        while (from < whole) : (from += n) {
            const sum, const lost = both(high, values[from..][0..n].*);
            const rest, const too_much = both(low, lost);
            // Also where something wasn't a finite number: it leaves a NaN here.
            if (@reduce(.Or, too_much != @as(@TypeOf(too_much), @splat(0)))) {
                for (values[from..][0..n]) |x| try s.add(a, x);
                continue;
            }
            high = sum;
            low = rest;
        }
        for (values[whole..]) |x| try s.add(a, x);
        // A sum of nothing is minus zero here, which changes no other. But it would be a value where there was none.
        if (whole > 0) for (@as([n]f64, high), @as([n]f64, low)) |x, rest| {
            try s.add(a, x);
            if (rest != 0) try s.add(a, rest);
        };
    }
};

/// The sum as a double, and what it lost by rounding. The two add up to exactly `a + b`, unless that overflows. For two
/// vectors, the same for each pair.
fn both(a: anytype, b: @TypeOf(a)) struct { @TypeOf(a), @TypeOf(a) } {
    const sum = a + b;
    const of_b = sum - a;
    return .{ sum, (a - (sum - of_b)) + (b - of_b) };
}

/// A whole number of the smallest double, 2^-1074, in two's complement with the lowest word first. There is room for
/// 2^64 of the largest one.
const Wide = struct {
    words: [34]u64 = @splat(0),
    /// The sum of what isn't a finite number, or zero. It decides the result alone.
    special: f64 = 0,

    fn add(w: *Wide, x: f64) void {
        if (!std.math.isFinite(x)) {
            w.special += x;
            return;
        }
        w.put(x, 1, 2);
    }

    /// The same as to `add` it so many times, for a finite one.
    fn addTimes(w: *Wide, x: f64, times: u64) void {
        w.put(x, times, 3);
    }

    /// Add the product of a finite `x` and `times`, which fits in so many words wherever it begins in the first one.
    inline fn put(w: *Wide, x: f64, times: u64, comptime n: usize) void {
        const Product = @Int(.unsigned, 64 * n);
        const bits: u64 = @bitCast(x);
        const exponent: usize = @intCast(bits >> 52 & 0x7ff);
        const fraction = bits & (1 << 52) - 1 | @as(u64, @intFromBool(exponent > 0)) << 52;
        const shift = @max(exponent, 1) - 1;
        const at = shift / 64;
        const product = @as(Product, fraction) * times << @intCast(shift % 64);
        var its: [n]u64 = undefined;
        inline for (&its, 0..) |*word, i| word.* = @truncate(product >> (64 * i));
        var carry: u1 = 0;
        for (w.words[at..], 0..) |*word, i| {
            const more = if (i < n) its[i] else 0;
            if (i >= n and carry == 0) break;
            const once, const twice = if (bits >> 63 == 0) step: {
                const sum = @addWithOverflow(word.*, more);
                word.*, const again = @addWithOverflow(sum[0], carry);
                break :step .{ sum[1], again };
            } else step: {
                const difference = @subWithOverflow(word.*, more);
                word.*, const again = @subWithOverflow(difference[0], carry);
                break :step .{ difference[1], again };
            };
            carry = once | twice;
        }
    }

    fn merge(w: *Wide, more: *const Wide) void {
        w.special += more.special;
        var carry: u1 = 0;
        for (&w.words, more.words) |*word, other| {
            const sum = @addWithOverflow(word.*, other);
            word.*, const again = @addWithOverflow(sum[0], carry);
            carry = sum[1] | again;
        }
    }

    /// Rounded once, to the nearest double, or the even one of two.
    fn value(w: Wide) f64 {
        if (std.math.isNan(w.special)) return std.math.nan(f64);
        if (w.special != 0) return w.special;
        var words = w.words;
        const negative = words[words.len - 1] >> 63 == 1;
        if (negative) {
            var carry: u1 = 1;
            for (&words) |*word| word.*, carry = @addWithOverflow(~word.*, carry);
        }
        const size = size: {
            var top = words.len;
            while (top > 0 and words[top - 1] == 0) top -= 1;
            // Below 2^53 of the smallest double, the number is its own bit pattern.
            if (top == 0 or top == 1 and words[0] < 1 << 53) break :size words[0];
            // The highest 64 bits, with the last one set if anything below them is.
            const zeros: u6 = @intCast(@clz(words[top - 1]));
            var highest = words[top - 1] << zeros;
            var rest: u64 = 0;
            if (top > 1) {
                const pair = @as(u128, words[top - 1]) << 64 | words[top - 2];
                highest = @truncate(pair << zeros >> 64);
                rest = words[top - 2] << zeros;
                for (words[0 .. top - 2]) |word| rest |= word;
            }
            const rounded: u64 = @bitCast(@as(f64, @floatFromInt(highest | @intFromBool(rest != 0))));
            // `rounded` counts from the lowest of the 64 bits, which stands for this many powers of two more or fewer.
            const up = @as(i64, @intCast((top - 1) * 64)) - zeros - 1074;
            const exponent = @as(i64, @intCast(rounded >> 52)) + up;
            if (exponent > 2046) break :size @as(u64, @bitCast(std.math.inf(f64)));
            break :size rounded & (1 << 52) - 1 | @as(u64, @intCast(exponent)) << 52;
        };
        return @bitCast(size | @as(u64, @intFromBool(negative)) << 63);
    }
};

fn sumOf(values: []const f64) !f64 {
    var s: Sum = .{};
    defer s.deinit(std.testing.allocator);
    for (values) |x| try s.add(std.testing.allocator, x);
    return s.value().?;
}

test "a sum is exact and rounded once" {
    const t = std.testing;
    const max = std.math.floatMax(f64);
    const min = std.math.floatTrueMin(f64);
    const inf = std.math.inf(f64);
    const cases = [_]struct { f64, []const f64 }{
        .{ 0.30000000000000004, &.{ 0.1, 0.2 } },
        .{ 0.6, &.{ 0.1, 0.2, 0.3 } }, // adding one after the other gives 0.6000000000000001
        .{ 1, &.{ 1e100, 1, -1e100 } },
        .{ 2, &.{ 1e300, 1, 1e-300, 1, -1e300, -1e-300 } },
        .{ max, &.{ max, max, -max } },
        .{ inf, &.{ max, max } },
        .{ -inf, &.{ -max, -max, 1 } },
        .{ max, &.{ max, 1e291 } }, // less than half a step
        .{ inf, &.{ max, 0x1p970 } }, // half a step, and the even neighbour is past the end
        .{ min, &.{ 1, min, -1 } },
        .{ -min, &.{ 1e300, -min, -1e300 } },
        .{ 0x1p-1022, &.{ 1e300, 0x1p-1023, 0x1p-1023, -1e300 } },
        .{ 1, &.{ 1, 0x1p-53, 1e300, -1e300 } }, // a tie goes to the even one
        .{ 1 + 0x1p-52, &.{ 1, 0x1p-53, min, 1e300, -1e300 } }, // and the smallest thing breaks it
        .{ 1 + 0x1p-51, &.{ 1 + 0x1p-52, 0x1p-53, 1e300, -1e300 } },
        .{ inf, &.{ 1, inf, max, max } },
    };
    for (cases) |case| {
        try t.expectEqual(case[0], try sumOf(case[1]));
        var negated: [6]f64 = undefined;
        for (case[1], negated[0..case[1].len]) |x, *y| y.* = -x;
        try t.expectEqual(-case[0], try sumOf(negated[0..case[1].len]));
    }
    try t.expect(std.math.isNan(try sumOf(&.{ inf, 1, -inf })));
    try t.expect(std.math.isNegativeZero(try sumOf(&.{ -0.0, -0.0 })));
    for ([_][]const f64{ &.{ -0.0, 0.0 }, &.{ 1, -1 }, &.{ -0.0, 1e300, 1, -1, -1e300 } }) |zero|
        try t.expect(std.math.isPositiveZero(try sumOf(zero)));
}

test "a sum may be too large for a moment" {
    const t = std.testing;
    const max = std.math.floatMax(f64);
    const four = [_]f64{ max, 0x1p968, 0x1.8p969, -max };
    try t.expectEqual(0x1p970, try sumOf(&four));
    try t.expectEqual(-0x1p970, try sumOf(&.{ -max, -0x1p968, -0x1.8p969, max }));
    // Values around the step between the largest two, in any order. A `Wide` alone never rounds before the end.
    var random = std.Random.DefaultPrng.init(970);
    const r = random.random();
    for (0..20_000) |round| {
        var wide: Wide = .{};
        var one: Sum = .{};
        defer one.deinit(t.allocator);
        var many: Sum = .{};
        defer many.deinit(t.allocator);
        var values: [40]f64 = undefined;
        const n = r.intRangeAtMost(usize, 1, values.len);
        for (values[0..n]) |*x| {
            const size = std.math.ldexp(1 + r.float(f64), r.intRangeAtMost(i32, 965, 973));
            x.* = switch (r.uintLessThan(u8, 6)) {
                0 => max,
                1 => -max,
                2 => size,
                3 => -size,
                4 => std.math.ldexp(@as(f64, 1), r.intRangeAtMost(i32, 966, 971)),
                else => four[r.uintLessThan(usize, 3)],
            };
            wide.add(x.*);
            try one.add(t.allocator, x.*);
        }
        try many.addAll(t.allocator, values[0..n]);
        errdefer std.debug.print("round {d}: {any}\n", .{ round, values[0..n] });
        try t.expectEqual(wide.value(), one.value().?);
        try t.expectEqual(wide.value(), many.value().?);
    }
}

test "a value that comes many times adds up to what it does one by one" {
    const t = std.testing;
    const max = std.math.floatMax(f64);
    const min = std.math.floatTrueMin(f64);
    const inf = std.math.inf(f64);
    var random = std.Random.DefaultPrng.init(37);
    const r = random.random();
    const some = [_]f64{ 0, -0.0, 0.1, -0.1, 1, 3e200, -7e-200, min, -min, max, -max, max / 2, max / 4, inf, -inf, std.math.nan(f64) };
    for (0..3000) |round| {
        var once: Sum = .{};
        defer once.deinit(t.allocator);
        var counted: Sum = .{};
        defer counted.deinit(t.allocator);
        for (0..r.uintLessThan(usize, 6)) |_| {
            const x = if (r.boolean()) some[r.uintLessThan(usize, some.len)] else @as(f64, @bitCast(r.int(u64)));
            const times = r.uintLessThan(u64, 40);
            for (0..times) |_| try once.add(t.allocator, x);
            try counted.addTimes(t.allocator, x, times);
        }
        errdefer std.debug.print("round {d}\n", .{round});
        try t.expectEqual(once.value() == null, counted.value() == null);
        const a, const b = .{ once.value() orelse continue, counted.value().? };
        if (std.math.isNan(a)) try t.expect(std.math.isNan(b)) else try t.expectEqual(@as(u64, @bitCast(a)), @as(u64, @bitCast(b)));
    }
    // Neither product is a double, and their difference is.
    var large: Sum = .{};
    defer large.deinit(t.allocator);
    try large.addTimes(t.allocator, max, 3);
    try large.addTimes(t.allocator, -max, 2);
    try t.expectEqual(max, large.value().?);
    // The most that can come, which nobody could add one by one.
    try large.addTimes(t.allocator, -max, std.math.maxInt(u63));
    try large.addTimes(t.allocator, max, std.math.maxInt(u63) - 1);
    try t.expectEqual(0, large.value().?);
}

test "a sum doesn't depend on the order, nor on which parts were added up apart" {
    const t = std.testing;
    var random = std.Random.DefaultPrng.init(1);
    const r = random.random();
    for (0..2000) |round| {
        // Close together in size, then further and further apart, up to any double there is.
        var values: [40]f64 = undefined;
        for (&values) |*x| x.* = while (true) {
            const spread = round % 2046 + 1;
            const exponent = std.math.clamp(1023 + r.uintLessThan(usize, spread) -| spread / 2, 0, 2046);
            const y: f64 = @bitCast(r.int(u64) & ~@as(u64, 0x7ff << 52) | @as(u64, exponent) << 52);
            if (std.math.isFinite(y)) break y;
        };
        const want = try sumOf(&values);
        // The same by whole numbers: every double is a multiple of the smallest.
        var exact: i2200 = 0;
        for (values) |x| exact += units(x);
        const back = units(want);
        if (std.math.isFinite(want)) {
            const off = @abs(exact - back);
            inline for (.{ std.math.inf(f64), -std.math.inf(f64) }) |to| {
                const neighbour = std.math.nextAfter(f64, want, to);
                if (std.math.isFinite(neighbour)) try t.expect(off <= @abs(exact - units(neighbour)));
            }
        }
        r.shuffle(f64, &values);
        try t.expectEqual(want, try sumOf(&values));
        var parts: [3]Sum = @splat(.{});
        defer for (&parts) |*part| part.deinit(t.allocator);
        for (values) |x| try parts[r.uintLessThan(usize, 3)].add(t.allocator, x);
        try parts[2].merge(t.allocator, parts[0]);
        try parts[2].merge(t.allocator, parts[1]);
        try t.expectEqual(want, parts[2].value().?);
        // Many at once, some of them behind others.
        var all: Sum = .{};
        defer all.deinit(t.allocator);
        const from = r.uintLessThan(usize, values.len);
        try all.addAll(t.allocator, values[from..]);
        try all.addAll(t.allocator, values[0..from]);
        try t.expectEqual(@as(u64, @bitCast(want)), @as(u64, @bitCast(all.value().?)));
    }
}

test "many values at once add up to what they do one by one, whatever they are" {
    const t = std.testing;
    const inf = std.math.inf(f64);
    const max = std.math.floatMax(f64);
    const nan = std.math.nan(f64);
    // Every pair of these among sixteen values, at every pair of places.
    const odd = [_]f64{ inf, -inf, nan, max, -max, -0.0, std.math.floatTrueMin(f64) };
    for ([_]f64{ -0.0, 1, max }) |rest| for (odd) |x| for (odd) |y| for (0..16) |i| for (i + 1..16) |j| {
        var values: [16]f64 = @splat(rest);
        values[i] = x;
        values[j] = y;
        var all: Sum = .{};
        defer all.deinit(t.allocator);
        try all.addAll(t.allocator, &values);
        const want = try sumOf(&values);
        if (std.math.isNan(want))
            try t.expect(std.math.isNan(all.value().?))
        else
            try t.expectEqual(@as(u64, @bitCast(want)), @as(u64, @bitCast(all.value().?)));
    };
}

fn units(x: f64) i2200 {
    const bits: u64 = @bitCast(x);
    const exponent: u12 = @intCast(bits >> 52 & 0x7ff);
    const fraction = bits & (1 << 52) - 1 | @as(u64, @intFromBool(exponent > 0)) << 52;
    const size = @as(i2200, fraction) << (@max(exponent, 1) - 1);
    return if (bits >> 63 == 1) -size else size;
}
