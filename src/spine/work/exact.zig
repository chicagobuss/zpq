//! Sums of doubles that come out the same whatever the order of adding, and so with any number of workers.
//!
//! Adding two doubles loses at most what a third double can hold. As long as the exact sum fits in two, that is all a
//! sum needs, and the first of the two is the exact sum, rounded once. A sum that doesn't fit, because its values are
//! too far apart in size, goes on in one integer wide enough for every double there is.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Sum = struct {
    /// The exact sum is `high + low`, and `high` is what it rounds to. Starts at -0, so that only zeros below zero add
    /// up to one.
    high: f64 = -0.0,
    low: f64 = 0,
    /// Holds the whole sum once it is there.
    wide: ?*Wide = null,

    pub fn deinit(s: *Sum, a: Allocator) void {
        if (s.wide) |wide| a.destroy(wide);
        s.* = .{};
    }

    pub fn add(s: *Sum, a: Allocator, x: f64) !void {
        if (s.wide == null) {
            if (s.fits(x)) return;
            try s.widen(a);
        }
        s.wide.?.add(x);
    }

    pub fn merge(s: *Sum, a: Allocator, more: Sum) !void {
        if (more.wide) |wide| {
            if (s.wide == null) try s.widen(a);
            return s.wide.?.merge(wide);
        }
        try s.add(a, more.high);
        if (more.low != 0) try s.add(a, more.low);
    }

    pub fn value(s: Sum) f64 {
        return if (s.wide) |wide| wide.value() else s.high;
    }

    /// Add `x` if the result still fits in two doubles, or change nothing.
    fn fits(s: *Sum, x: f64) bool {
        const high, const lost = both(s.high, x);
        const low, const too_much = both(s.low, lost);
        if (too_much != 0 or !std.math.isFinite(high)) return false;
        s.high, s.low = if (low == 0) .{ high, 0 } else both(high, low);
        return true;
    }

    fn widen(s: *Sum, a: Allocator) !void {
        const wide = try a.create(Wide);
        wide.* = .{};
        wide.add(s.high);
        wide.add(s.low);
        s.wide = wide;
    }
};

/// The sum as a double, and what it lost by rounding. The two add up to exactly `a + b`, unless that overflows.
fn both(a: f64, b: f64) struct { f64, f64 } {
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
        const bits: u64 = @bitCast(x);
        const exponent: usize = @intCast(bits >> 52 & 0x7ff);
        const fraction = bits & (1 << 52) - 1 | @as(u64, @intFromBool(exponent > 0)) << 52;
        const shift = @max(exponent, 1) - 1;
        const at = shift / 64;
        const pair = @as(u128, fraction) << @intCast(shift % 64);
        const both_words: [2]u64 = .{ @truncate(pair), @truncate(pair >> 64) };
        var carry: u1 = 0;
        for (w.words[at..], 0..) |*word, i| {
            const more = if (i < 2) both_words[i] else 0;
            if (i >= 2 and carry == 0) break;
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
    return s.value();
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
        try t.expectEqual(want, parts[2].value());
    }
}

fn units(x: f64) i2200 {
    const bits: u64 = @bitCast(x);
    const exponent: u12 = @intCast(bits >> 52 & 0x7ff);
    const fraction = bits & (1 << 52) - 1 | @as(u64, @intFromBool(exponent > 0)) << 52;
    const size = @as(i2200, fraction) << (@max(exponent, 1) - 1);
    return if (bits >> 63 == 1) -size else size;
}
