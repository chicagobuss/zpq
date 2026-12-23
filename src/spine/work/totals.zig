//! What is kept to answer an aggregate, and its rules: what a sum of NULLs is, when a decimal sum is too large, how
//! doubles are added up, and how extremes treat NaN, -0.0 and text.
//!
//! Each kind says what it adds up (`Arg`), how it takes in one value, a block of values or another total of its kind,
//! and what it has come to. None depends on the order of its values. A grouping has them in its groups' records and a
//! window has one per partition, so neither knows any of these rules.

const std = @import("std");
const c = @import("../contract.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const exact = @import("exact.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const Keep = @FieldType(c.Total, "keep");

pub fn Of(comptime keep: Keep) type {
    return switch (keep) {
        .count => Count,
        .int => Int,
        .wide => Wide,
        .double => Double,
        .min_bool => ExtremeBool(false),
        .max_bool => ExtremeBool(true),
        .min_int => ExtremeInt(false),
        .max_int => ExtremeInt(true),
        .min_wide => ExtremeWide(false),
        .max_wide => ExtremeWide(true),
        .min_double => ExtremeDouble(false),
        .max_double => ExtremeDouble(true),
        .min_bytes => ExtremeBytes(false),
        .max_bytes => ExtremeBytes(true),
    };
}

/// All rows, or those with a value.
pub const Count = struct {
    n: u64 = 0,

    pub const Arg = void;
    pub fn add(t: *Count, _: Allocator, _: void) !void {
        t.n += 1;
    }
    pub fn addAll(t: *Count, _: Allocator, values: []const void) !void {
        t.n += values.len;
    }
    pub fn merge(t: *Count, _: Allocator, more: *const Count) !void {
        t.n += more.n;
    }
    pub fn value(t: Count) !?rows.Value {
        return .{ .int = @intCast(t.n) };
    }
};

pub const Int = struct {
    /// Twice the sum, plus one if there were any values. A sum of as many integers as there can be rows leaves room for
    /// that, and a group's total stays small.
    twice: i128 align(8) = 0,

    pub const Arg = i64;
    pub fn add(t: *Int, _: Allocator, x: i64) !void {
        t.twice = t.twice + 2 * @as(i128, x) | 1;
    }
    pub fn addAll(t: *Int, _: Allocator, values: []const i64) !void {
        std.debug.assert(values.len <= rows.block);
        // Halves of so few can't overflow, and several of them are added in one instruction.
        var low: u64 = 0;
        var high: i64 = 0;
        for (values) |x| {
            low += @as(u32, @truncate(@as(u64, @bitCast(x))));
            high += x >> 32;
        }
        const sum = (@as(i128, high) << 32) + low;
        t.twice = t.twice + 2 * sum | @intFromBool(values.len > 0);
    }
    pub fn merge(t: *Int, _: Allocator, more: *const Int) !void {
        const any = (t.twice | more.twice) & 1;
        t.twice = (t.twice & ~@as(i128, 1)) + (more.twice & ~@as(i128, 1)) | any;
    }
    pub fn value(t: Int) !?rows.Value {
        return if (t.twice & 1 == 0) null else .{ .wide = t.twice >> 1 };
    }
};

/// Of decimals and unsigned 64-bit integers. Only the whole sum has to fit in 38 digits when read as SUM.
pub const Wide = struct {
    sum: dec_sum.DecSum align(8) = .{},

    pub const Arg = i128;
    pub fn add(t: *Wide, _: Allocator, x: i128) !void {
        t.addMany(x, 1);
    }
    pub fn addAll(t: *Wide, _: Allocator, values: []const i128) !void {
        for (values) |x| t.addMany(x, 1);
    }
    pub fn merge(t: *Wide, _: Allocator, more: *const Wide) !void {
        t.addMany(more.sum.get(), more.sum.n);
    }
    pub fn value(t: Wide) !?rows.Value {
        return if (try t.sum.result()) |sum| .{ .wide = sum } else null;
    }
    fn addMany(t: *Wide, x: i192, n: u64) void {
        var sum = t.sum;
        sum.add(x, n);
        t.sum = sum;
    }
};

pub const Double = struct {
    sum: exact.Sum = .{},

    pub const Arg = f64;
    pub fn deinit(t: *Double, a: Allocator) void {
        t.sum.deinit(a);
    }
    pub fn add(t: *Double, a: Allocator, x: f64) !void {
        try t.sum.add(a, x);
    }
    pub fn addAll(t: *Double, a: Allocator, values: []const f64) !void {
        try t.sum.addAll(a, values);
    }
    pub fn merge(t: *Double, a: Allocator, more: *const Double) !void {
        try t.sum.merge(a, more.sum);
    }
    pub fn value(t: Double) !?rows.Value {
        return if (t.sum.value()) |sum| .{ .double = sum } else null;
    }
};

/// `min` / `bool_and` (`is_max = false`) and `max` / `bool_or` (`is_max = true`) in one 8-byte word.
/// Encoded so `@max` is the merge op for both: 0 = empty, 1 = losing bool, 2 = winning bool.
pub fn ExtremeBool(comptime is_max: bool) type {
    return struct {
        state: u64 = 0,

        const Self = @This();
        pub const Arg = bool;

        inline fn encode(x: bool) u64 {
            return if (is_max) @as(u64, 1) + @intFromBool(x) else if (x) 1 else 2;
        }
        pub fn add(t: *Self, _: Allocator, x: bool) !void {
            t.state = @max(t.state, encode(x));
        }
        pub fn addAll(t: *Self, _: Allocator, values: []const bool) !void {
            var s = t.state;
            for (values) |x| s = @max(s, encode(x));
            t.state = s;
        }
        pub fn merge(t: *Self, _: Allocator, more: *const Self) !void {
            t.state = @max(t.state, more.state);
        }
        pub fn value(t: Self) !?rows.Value {
            if (t.state == 0) return null;
            return .{ .boolean = if (is_max) t.state == 2 else t.state == 1 };
        }
    };
}

pub fn ExtremeInt(comptime is_max: bool) type {
    return struct {
        val: i64 = 0,
        has: u64 = 0,

        const Self = @This();
        pub const Arg = i64;

        pub fn add(t: *Self, _: Allocator, x: i64) !void {
            if (t.has == 0 or (if (is_max) x > t.val else x < t.val)) {
                t.val = x;
                t.has = 1;
            }
        }
        pub fn addAll(t: *Self, _: Allocator, values: []const i64) !void {
            if (values.len == 0) return;
            var best = if (t.has != 0) t.val else values[0];
            const rest = if (t.has != 0) values else values[1..];
            for (rest) |x| {
                if (if (is_max) x > best else x < best) best = x;
            }
            t.val = best;
            t.has = 1;
        }
        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            if (more.has != 0) try t.add(a, more.val);
        }
        pub fn value(t: Self) !?rows.Value {
            return if (t.has == 0) null else .{ .int = t.val };
        }
    };
}

pub fn ExtremeWide(comptime is_max: bool) type {
    return struct {
        val: i128 align(8) = 0,
        has: u64 = 0,

        const Self = @This();
        pub const Arg = i128;

        pub fn add(t: *Self, _: Allocator, x: i128) !void {
            if (t.has == 0 or (if (is_max) x > t.val else x < t.val)) {
                t.val = x;
                t.has = 1;
            }
        }
        pub fn addAll(t: *Self, _: Allocator, values: []const i128) !void {
            if (values.len == 0) return;
            var best = if (t.has != 0) t.val else values[0];
            const rest = if (t.has != 0) values else values[1..];
            for (rest) |x| {
                if (if (is_max) x > best else x < best) best = x;
            }
            t.val = best;
            t.has = 1;
        }
        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            if (more.has != 0) try t.add(a, more.val);
        }
        pub fn value(t: Self) !?rows.Value {
            return if (t.has == 0) null else .{ .wide = t.val };
        }
    };
}

/// Total order for float MIN: NaN loses to any finite/infinite value; -0.0 beats +0.0.
inline fn minFloat(a: f64, b: f64) f64 {
    if (std.math.isNan(a)) return b;
    if (std.math.isNan(b)) return a;
    if (a < b) return a;
    if (b < a) return b;
    return if (std.math.signbit(a)) a else b;
}

/// Total order for float MAX: NaN beats any finite/infinite value; +0.0 beats -0.0.
inline fn maxFloat(a: f64, b: f64) f64 {
    if (std.math.isNan(a)) return a;
    if (std.math.isNan(b)) return b;
    if (a > b) return a;
    if (b > a) return b;
    return if (std.math.signbit(a)) b else a;
}

pub fn ExtremeDouble(comptime is_max: bool) type {
    return struct {
        val: f64 = 0,
        has: u64 = 0,

        const Self = @This();
        pub const Arg = f64;

        pub fn add(t: *Self, _: Allocator, x: f64) !void {
            t.val = if (t.has == 0) x else if (is_max) maxFloat(t.val, x) else minFloat(t.val, x);
            t.has = 1;
        }
        pub fn addAll(t: *Self, _: Allocator, values: []const f64) !void {
            if (values.len == 0) return;
            var best = if (t.has != 0) t.val else values[0];
            const rest = if (t.has != 0) values else values[1..];
            for (rest) |x| best = if (is_max) maxFloat(best, x) else minFloat(best, x);
            t.val = best;
            t.has = 1;
        }
        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            if (more.has != 0) try t.add(a, more.val);
        }
        pub fn value(t: Self) !?rows.Value {
            return if (t.has == 0) null else .{ .double = t.val };
        }
    };
}

/// Bytewise MIN/MAX with its own growable buffer (never appended to `Part.text`, so an adversarial input
/// order reuses capacity instead of leaking every replaced extreme).
pub fn ExtremeBytes(comptime is_max: bool) type {
    return struct {
        ptr: [*]u8 = undefined,
        len: u64 = 0,
        /// Bit 0 = has value; upper 63 bits = heap allocation capacity in bytes (0 when empty or "").
        cap_flag: u64 = 0,

        const Self = @This();
        pub const Arg = c.Text;

        inline fn has(t: Self) bool {
            return (t.cap_flag & 1) != 0;
        }
        inline fn cap(t: Self) usize {
            return @intCast(t.cap_flag >> 1);
        }
        inline fn slice(t: Self) c.Text {
            return if (t.len == 0) "" else t.ptr[0..@intCast(t.len)];
        }
        inline fn beats(candidate: c.Text, current: c.Text) bool {
            return if (is_max) c.textBefore({}, current, candidate) else c.textBefore({}, candidate, current);
        }

        pub fn deinit(t: *Self, a: Allocator) void {
            const n = t.cap();
            if (n > 0) a.free(t.ptr[0..n]);
            t.* = .{};
        }

        fn set(t: *Self, a: Allocator, x: c.Text) !void {
            if (x.len == 0) {
                t.len = 0;
                t.cap_flag |= 1;
                return;
            }
            const cur_cap = t.cap();
            if (x.len <= cur_cap) {
                @memcpy(t.ptr[0..x.len], x);
                t.len = x.len;
                t.cap_flag |= 1;
                return;
            }
            const new_cap = @max(x.len, cur_cap *| 2);
            const buf = try a.alloc(u8, new_cap);
            @memcpy(buf[0..x.len], x);
            if (cur_cap > 0) a.free(t.ptr[0..cur_cap]);
            t.ptr = buf.ptr;
            t.len = x.len;
            t.cap_flag = (@as(u64, new_cap) << 1) | 1;
        }

        pub fn add(t: *Self, a: Allocator, x: c.Text) !void {
            if (!t.has() or beats(x, t.slice())) try t.set(a, x);
        }

        pub fn addAll(t: *Self, a: Allocator, values: []const c.Text) !void {
            if (values.len == 0) return;
            var best = values[0];
            for (values[1..]) |x| {
                if (beats(x, best)) best = x;
            }
            try t.add(a, best);
        }

        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            if (more.has()) try t.add(a, more.slice());
        }

        pub fn value(t: Self) !?rows.Value {
            return if (!t.has()) null else .{ .bytes = t.slice() };
        }
    };
}

// ---- Derived answers (e.g. AVG from sum + count) ----

pub fn meanInt(t: Int, count: u64) ?rows.Value {
    if (count == 0) return null;
    return .{ .double = @as(f64, @floatFromInt(t.twice >> 1)) / @as(f64, @floatFromInt(count)) };
}

pub fn meanWide(t: Wide) ?rows.Value {
    if (t.sum.n == 0) return null;
    return .{ .double = nearest(t.sum.get()) / @as(f64, @floatFromInt(t.sum.n)) };
}

/// The double nearest to `x`, or the even one of two. Needed until Zig 0.17.1 is replaced: its compiler aborts on such a
/// conversion from more than 128 bits for aarch64, and later ones don't.
fn nearest(x: i192) f64 {
    if (std.math.cast(i128, x)) |small| return @floatFromInt(small);
    const size = @abs(x);
    // The highest 64 bits, with the last one set if anything below them is. That is rounded once, by the conversion.
    const below: u8 = 192 - 64 - @as(u8, @clz(size));
    const highest: u64 = @truncate(size >> below);
    const rounded: f64 = @floatFromInt(highest | @intFromBool(@ctz(size) < below));
    return std.math.ldexp(if (x < 0) -rounded else rounded, below);
}

test "totals: a sum past 128 bits becomes the nearest double" {
    const t = std.testing;
    const two = struct {
        fn to(n: i32) f64 {
            return std.math.ldexp(@as(f64, 1), n);
        }
    };
    const one: i192 = 1;
    for ([_]u8{ 127, 128, 150, 190 }) |n| {
        const step = one << @intCast(n - 52); // from one double to the next
        const half = @divExact(step, 2);
        const x = one << @intCast(n);
        for ([_]struct { i192, f64 }{
            .{ x, 0 },
            .{ x + step, 1 },
            .{ x + half, 0 }, // halfway, and 0 is even
            .{ x + half + 1, 1 },
            .{ x + half - 1, 0 },
            .{ x + step + half, 2 },
            .{ x + step + half - 1, 1 },
            .{ x + (x - 1), @as(f64, 1 << 52) }, // up to the next power of two
        }) |case| {
            const want = two.to(n) + case[1] * two.to(@as(i32, n) - 52);
            try t.expectEqual(want, nearest(case[0]));
            try t.expectEqual(-want, nearest(-case[0]));
        }
    }
    try t.expectEqual(-two.to(191), nearest(std.math.minInt(i192)));
}

pub fn meanDouble(t: Double, count: u64) ?rows.Value {
    if (count == 0) return null;
    return .{ .double = t.sum.value().? / @as(f64, @floatFromInt(count)) };
}

pub fn decMeanInt(t: Int, count: u64, shift: u8, narrow: bool) !?rows.Value {
    if (count == 0) return null;
    const mean = try dec_sum.meanOf(@as(i192, t.twice >> 1), count, shift);
    return if (narrow) .{ .int = @intCast(mean) } else .{ .wide = mean };
}

pub fn decMeanWide(t: Wide, shift: u8, narrow: bool) !?rows.Value {
    const mean = (try t.sum.meanAt(shift)) orelse return null;
    return if (narrow) .{ .int = @intCast(mean) } else .{ .wide = mean };
}

// ---- Rows that come and go ----

/// Whether `x` is further out than `y`. The extremes above follow the same rules.
pub inline fn further(comptime is_max: bool, comptime T: type, x: T, y: T) bool {
    return switch (T) {
        bool => if (is_max) x and !y else y and !x,
        c.Text => if (is_max) c.textBefore({}, y, x) else c.textBefore({}, x, y),
        f64 => {
            if (std.math.isNan(x)) return is_max and !std.math.isNan(y);
            if (std.math.isNan(y)) return !is_max;
            if (x == y) return x == 0 and std.math.signbit(x) != std.math.signbit(y) and std.math.signbit(y) == is_max;
            return if (is_max) x > y else x < y;
        },
        else => if (is_max) x > y else x < y,
    };
}

/// A count or a sum from which values can be taken back that were added before. Then it is what it would be if only the
/// others had ever been added. So of doubles it counts those that a sum can't let go of.
pub fn Moving(comptime keep: Keep) type {
    return struct {
        total: Of(keep) = .{},
        /// So many values.
        n: u64 = 0,
        odd: if (keep == .double) struct { nan: u64 = 0, inf: u64 = 0, minus_inf: u64 = 0, minus_zero: u64 = 0 } else void =
            if (keep == .double) .{} else {},

        const Own = @This();
        pub const Arg = Of(keep).Arg;

        pub fn deinit(own: *Own, a: Allocator) void {
            if (keep == .double) own.total.deinit(a);
        }

        pub inline fn add(own: *Own, a: Allocator, x: Arg) !void {
            if (keep == .double) if (own.oddOnes(x)) |count| {
                count.* += 1;
            } else try own.total.add(a, x) else if (keep != .count) try own.total.add(a, x);
            own.n += 1;
        }

        pub inline fn takeBack(own: *Own, a: Allocator, x: Arg) !void {
            switch (keep) {
                .count => {},
                .int => own.total.twice -= 2 * @as(i128, x),
                .wide => {
                    own.total.addMany(-@as(i192, x), 0);
                    own.total.sum.n -= 1;
                },
                .double => if (own.oddOnes(x)) |count| {
                    count.* -= 1;
                } else try own.total.add(a, -x),
                else => comptime unreachable,
            }
            own.n -= 1;
        }

        pub fn merge(own: *Own, a: Allocator, more: *const Own) !void {
            if (keep != .count) try own.total.merge(a, &more.total);
            if (keep == .double) inline for (.{ "nan", "inf", "minus_inf", "minus_zero" }) |name| {
                @field(own.odd, name) += @field(more.odd, name);
            };
            own.n += more.n;
        }

        inline fn oddOnes(own: *Own, x: f64) ?*u64 {
            if (std.math.isFinite(x) and x != 0) return null;
            if (x == 0) return if (std.math.signbit(x)) &own.odd.minus_zero else null;
            return if (std.math.isNan(x)) &own.odd.nan else if (x > 0) &own.odd.inf else &own.odd.minus_inf;
        }

        pub fn value(own: *const Own, as: @FieldType(c.Answer, "as")) !?rows.Value {
            if (keep == .count) return .{ .int = @intCast(own.n) };
            if (own.n == 0) return null;
            switch (as) {
                .itself => return if (keep == .double) .{ .double = own.double() } else own.total.value(),
                .mean => switch (keep) {
                    .int => return meanInt(own.total, own.n),
                    .wide => return meanWide(own.total),
                    .double => return .{ .double = own.double() / @as(f64, @floatFromInt(own.n)) },
                    else => comptime unreachable,
                },
                .dec_mean => |dm| switch (keep) {
                    .int => return decMeanInt(own.total, own.n, dm.shift, dm.narrow),
                    .wide => return decMeanWide(own.total, dm.shift, dm.narrow),
                    .double => unreachable,
                    else => comptime unreachable,
                },
            }
        }

        fn double(own: *const Own) f64 {
            const odd = own.odd;
            if (odd.nan > 0 or odd.inf > 0 and odd.minus_inf > 0) return std.math.nan(f64);
            if (odd.inf > 0) return std.math.inf(f64);
            if (odd.minus_inf > 0) return -std.math.inf(f64);
            const sum = own.total.sum.value() orelse 0;
            if (sum != 0) return sum;
            return if (odd.minus_zero == own.n) -0.0 else 0.0;
        }
    };
}

fn oneOf(comptime T: type, r: std.Random) T {
    const doubles = [_]f64{ 0.0, -0.0, 1.5, -1.5, 0.1, 1e300, -1e300, 1e-300, std.math.nan(f64), std.math.inf(f64), -std.math.inf(f64) };
    return switch (T) {
        void => {},
        bool => r.boolean(),
        i64 => if (r.boolean()) r.intRangeAtMost(i64, -2, 2) else r.int(i64),
        i128 => if (r.boolean()) r.intRangeAtMost(i128, -2, 2) else r.int(i128),
        f64 => doubles[r.uintLessThan(usize, doubles.len)],
        c.Text => ([_]c.Text{ "", "a", "ab", "b", "\xff" })[r.uintLessThan(usize, 5)],
        else => comptime unreachable,
    };
}

/// Any NaN is as good as another, but a zero has a sign.
fn sameValue(x: ?rows.Value, y: ?rows.Value) bool {
    const one = x orelse return y == null;
    const other = y orelse return false;
    if (one != .double) return one.equal(other);
    return std.math.isNan(one.double) and std.math.isNan(other.double) or
        @as(u64, @bitCast(one.double)) == @as(u64, @bitCast(other.double));
}

test "totals: what was taken back was never there" {
    const t = std.testing;
    var random: std.Random.DefaultPrng = .init(3);
    const r = random.random();
    inline for (.{ Keep.count, Keep.int, Keep.wide, Keep.double }) |keep| for (0..300) |round| {
        var values: [40]Of(keep).Arg = undefined;
        for (&values) |*x| x.* = oneOf(Of(keep).Arg, r);
        // Without the larger ones, which only hide what the others did.
        if (keep == .double and round % 2 == 0) for (&values) |*x| {
            if (!(@abs(x.*) < 2)) x.* = 0.1;
        };
        var moving: Moving(keep) = .{};
        defer moving.deinit(t.allocator);
        var other: Moving(keep) = .{};
        defer other.deinit(t.allocator);
        var from: usize = 0;
        var to: usize = 0;
        while (from < values.len) {
            if (to < values.len and (from == to or r.boolean())) {
                if (r.boolean() and to < 20) {
                    try other.add(t.allocator, values[to]);
                    try moving.merge(t.allocator, &other);
                    try other.takeBack(t.allocator, values[to]);
                } else try moving.add(t.allocator, values[to]);
                to += 1;
            } else {
                try moving.takeBack(t.allocator, values[from]);
                from += 1;
            }
            var want: Of(keep) = .{};
            defer if (keep == .double) want.deinit(t.allocator);
            for (values[from..to]) |x| try want.add(t.allocator, x);
            errdefer std.debug.print("{t}, {any}\n", .{ keep, values[from..to] });
            if (want.value() catch null) |x| try t.expect(sameValue(x, try moving.value(.itself)));
            if (from == to) try t.expect(sameValue(if (keep == .count) .{ .int = 0 } else null, try moving.value(.itself)));
        }
    };
}

test "totals: of two values, the same one is further out as in an extreme" {
    const t = std.testing;
    var random: std.Random.DefaultPrng = .init(4);
    const r = random.random();
    inline for (comptime std.enums.values(Keep)) |keep| if (comptime @backingInt(keep) >= @backingInt(Keep.min_bool)) {
        const T = Of(keep).Arg;
        const is_max = comptime std.mem.startsWith(u8, @tagName(keep), "max");
        for (0..500) |_| {
            var values: [3]T = undefined;
            for (&values) |*x| x.* = oneOf(T, r);
            var want: Of(keep) = .{};
            defer if (T == c.Text) want.deinit(t.allocator);
            var got = values[0];
            for (values) |x| {
                try want.add(t.allocator, x);
                if (further(is_max, T, x, got)) got = x;
            }
            const lane = comptime for (std.enums.values(c.Lane)) |lane| {
                if (rows.Of(lane) == T) break @tagName(lane);
            } else unreachable;
            errdefer std.debug.print("{t} of {any}\n", .{ keep, values });
            try t.expect(sameValue(try want.value(), @unionInit(rows.Value, lane, got)));
        }
    };
}
