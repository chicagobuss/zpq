//! What is kept to answer an aggregate, and its rules: what a sum of NULLs is, when a decimal sum is too large, how
//! doubles are added up, and how extremes treat NaN, -0.0 and text.
//!
//! Each kind says what it adds up (`Arg`), how it takes in one value, a block of values or another total of its kind,
//! and what it has come to. None depends on the order of its values. A grouping has them in its groups' records and a
//! window has one per partition, so neither knows any of these rules.

const std = @import("std");
const builtin = @import("builtin");
const c = @import("../contract.zig");
const bytes = @import("../../core/bytes.zig");
const cmp = @import("../../core/cmp.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const exact = @import("exact.zig");
const hll = @import("hll.zig");
const quantile = @import("../../core/expr/aggregate/quantile.zig");
const rows = @import("rows.zig");
const variance = @import("variance.zig");
const wire = @import("wire.zig");
const Allocator = std.mem.Allocator;

pub const Keep = @FieldType(c.Total, "keep");

/// One that can go to another program says itself in `sent_words` numbers, and what doesn't fit there it sends after
/// those of the whole block (`sendApart`). `received` makes it again, and may borrow from what came.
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
        .arg_min => ArgExtreme(false),
        .arg_max => ArgExtreme(true),
        .hll_bool => Hll(.boolean),
        .hll_w32 => Hll(.w32),
        .hll_w64 => Hll(.w64),
        .hll_u64 => Hll(.u64),
        .hll_ts_ms => Hll(.ts_ms),
        .hll_w128 => Hll(.w128),
        .hll_f32 => Hll(.f32),
        .hll_f64 => Hll(.f64),
        .hll_bytes => Hll(.bytes),
        .quantile_int => Quantile(.int),
        .quantile_wide => Quantile(.wide),
        .quantile_double => Quantile(.double),
        .text_list => TextList,
        .variance => Variance,
    };
}

/// Whether all it takes is one value of a row, and all it has is in the record, but for the text of an extreme.
pub fn isPlain(keep: Keep) bool {
    return switch (keep) {
        .count, .int, .wide, .double => true,
        .min_bool, .max_bool, .min_int, .max_int, .min_wide, .max_wide, .min_double, .max_double, .min_bytes, .max_bytes => true,
        else => false,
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
    pub const sent_words = 1;
    pub fn sent(t: *const Count) [1]u64 {
        return .{t.n};
    }
    pub fn received(words: [1]u64, _: *wire.In) !Count {
        return .{ .n = words[0] };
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
        t.twice = t.twice + 2 * sumOf(values) | @intFromBool(values.len > 0);
    }
    pub fn addTimes(t: *Int, _: Allocator, x: i64, times: u64) !void {
        t.twice = t.twice + 2 * (@as(i128, x) * times) | @intFromBool(times > 0);
    }
    /// The upper halves of so few values can't overflow. They say what the sum is but for less than a `block` times 2^32,
    /// and the lowest 64 bits of the sum, which wraps, say the rest.
    fn sumOf(values: []const i64) i128 {
        std.debug.assert(values.len <= rows.block);
        // WebAssembly without vectors makes a variable of every lane, and a processor has too few registers for so many.
        const lanes = if (builtin.cpu.arch.isWasm()) 1 else 16;
        const Some = @Vector(lanes, u64);
        // Several can be shifted in one instruction only without a sign, so each is made larger by 2^63.
        const more: u64 = 1 << 63;
        var sums: Some = @splat(0);
        var tops: Some = @splat(0);
        var n: usize = 0;
        while (n + lanes <= values.len) : (n += lanes) {
            const some: Some = @bitCast(values[n..][0..lanes].*);
            sums +%= some;
            tops += (some ^ @as(Some, @splat(more))) >> @splat(32);
        }
        var sum = @reduce(.Add, sums);
        var top = @reduce(.Add, tops);
        for (values[n..]) |x| {
            const one: u64 = @bitCast(x);
            sum +%= one;
            top += (one ^ more) >> 32;
        }
        const high = @as(i64, @intCast(top)) - (@as(i64, @intCast(values.len)) << 31);
        return (@as(i128, high) << 32) + (sum -% (@as(u64, @bitCast(high)) << 32));
    }
    pub fn merge(t: *Int, _: Allocator, more: *const Int) !void {
        const any = (t.twice | more.twice) & 1;
        t.twice = (t.twice & ~@as(i128, 1)) + (more.twice & ~@as(i128, 1)) | any;
    }
    /// What it would be if each of the `count` values had been larger by `by`.
    pub fn plus(t: Int, count: u64, by: i64) Int {
        return .{ .twice = t.twice + 2 * @as(i128, by) * count };
    }
    pub const sent_words = 2;
    pub fn sent(t: *const Int) [2]u64 {
        const word = wire.zigzag(i128, t.twice);
        return .{ @truncate(word), @truncate(word >> 64) };
    }
    pub fn received(words: [2]u64, _: *wire.In) !Int {
        return .{ .twice = wire.unzigzag(i128, @as(u128, words[1]) << 64 | words[0]) };
    }
    pub fn value(t: Int) !?rows.Value {
        return if (t.twice & 1 == 0) null else .{ .wide = t.twice >> 1 };
    }
};

/// Of decimals and unsigned 64-bit integers. Only the whole sum has to fit in 38 digits when read as SUM.
pub const Wide = struct {
    sum: dec_sum.DecSum align(8) = .{},

    pub const Arg = i128;
    /// Of a whole block, the values that were put side by side would take half of the first cache.
    pub const at_once = 128;
    pub fn add(t: *Wide, _: Allocator, x: i128) !void {
        t.addMany(x, 1);
    }
    pub fn addAll(t: *Wide, _: Allocator, values: []const i128) !void {
        t.addMany(sumOf(values), values.len);
    }
    pub fn addTimes(t: *Wide, _: Allocator, x: i128, times: u64) !void {
        if (times > 0) t.addMany(@as(i192, x) * times, times);
    }
    pub fn merge(t: *Wide, _: Allocator, more: *const Wide) !void {
        t.addMany(more.sum.get(), more.sum.n);
    }
    pub const sent_words = 4;
    pub fn sent(t: *const Wide) [4]u64 {
        const word = wire.zigzag(i192, t.sum.get());
        return .{ @truncate(word), @truncate(word >> 64), @truncate(word >> 128), t.sum.n };
    }
    pub fn received(words: [4]u64, _: *wire.In) !Wide {
        var t: Wide = .{};
        t.addMany(wire.unzigzag(i192, @as(u192, words[2]) << 128 | @as(u192, words[1]) << 64 | words[0]), words[3]);
        return t;
    }
    pub fn value(t: Wide) !?rows.Value {
        return if (try t.sum.result()) |sum| .{ .wide = sum } else null;
    }
    /// Every word of so many values in two halves, none of whose sums can overflow.
    fn sumOf(values: []const i128) i192 {
        std.debug.assert(values.len <= rows.block);
        const some = if (builtin.cpu.arch.isWasm()) 1 else 4;
        const Words = @Vector(2 * some, u64);
        // The upper word has a sign. Made larger by 2^63 it has none.
        const more: [2]u64 = if (builtin.cpu.arch.endian() == .little) .{ 0, 1 << 63 } else .{ 1 << 63, 0 };
        var lows: Words = @splat(0);
        var highs: Words = @splat(0);
        const whole = values.len - values.len % some;
        var from: usize = 0;
        while (from < whole) : (from += some) {
            const words = @as(Words, @bitCast(values[from..][0..some].*)) ^ @as(Words, @bitCast(@as([some][2]u64, @splat(more))));
            lows += words & @as(Words, @splat(std.math.maxInt(u32)));
            highs += words >> @splat(32);
        }
        var sum: i192 = -(@as(i192, @intCast(whole)) << 127);
        for (@as([some][2]u64, @bitCast(lows)), @as([some][2]u64, @bitCast(highs))) |low, high| {
            const upper: usize = if (builtin.cpu.arch.endian() == .little) 1 else 0;
            sum += (@as(i192, high[1 - upper]) << 32) + low[1 - upper];
            sum += ((@as(i192, high[upper]) << 32) + low[upper]) << 64;
        }
        for (values[whole..]) |x| sum += x;
        return sum;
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
    /// How many bytes it has apart from its record. All that have some say so.
    pub fn apart(t: *const Double) usize {
        return t.sum.apart();
    }
    pub fn add(t: *Double, a: Allocator, x: f64) !void {
        try t.sum.add(a, x);
    }
    pub fn addAll(t: *Double, a: Allocator, values: []const f64) !void {
        try t.sum.addAll(a, values);
    }
    pub fn addTimes(t: *Double, a: Allocator, x: f64, times: u64) !void {
        try t.sum.addTimes(a, x, times);
    }
    pub fn merge(t: *Double, a: Allocator, more: *const Double) !void {
        try t.sum.merge(a, more.sum);
    }
    pub const sent_words = 2;
    pub fn sent(t: *const Double) [2]u64 {
        return t.sum.sent();
    }
    pub fn sendApart(t: *const Double, out: *wire.Out) !void {
        try t.sum.sendApart(out);
    }
    pub fn received(words: [2]u64, in: *wire.In) !Double {
        return .{ .sum = try .received(words, in) };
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
        /// Whether it would say something else with this value too.
        pub fn changedBy(t: Self, x: bool) bool {
            return encode(x) > t.state;
        }
        pub fn addAll(t: *Self, _: Allocator, values: []const bool) !void {
            // Bytes, of which many are looked at in one instruction.
            var wins: u8 = 0;
            for (values) |x| wins |= @intFromBool(x == is_max);
            if (values.len > 0) t.state = @max(t.state, @as(u64, 1) + wins);
        }
        pub fn merge(t: *Self, _: Allocator, more: *const Self) !void {
            t.state = @max(t.state, more.state);
        }
        pub const sent_words = 1;
        pub fn sent(t: *const Self) [1]u64 {
            return .{t.state};
        }
        pub fn received(words: [1]u64, _: *wire.In) !Self {
            return .{ .state = words[0] };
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

        /// Whether it would say something else with this value too.
        pub fn changedBy(t: Self, x: i64) bool {
            return t.has == 0 or (if (is_max) x > t.val else x < t.val);
        }
        pub fn add(t: *Self, _: Allocator, x: i64) !void {
            if (t.changedBy(x)) {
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
        pub const sent_words = 2;
        pub fn sent(t: *const Self) [2]u64 {
            return .{ wire.zigzag(i64, t.val), t.has };
        }
        pub fn received(words: [2]u64, _: *wire.In) !Self {
            return .{ .val = wire.unzigzag(i64, words[0]), .has = words[1] };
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

        /// Whether it would say something else with this value too.
        pub fn changedBy(t: Self, x: i128) bool {
            return t.has == 0 or (if (is_max) x > t.val else x < t.val);
        }
        pub fn add(t: *Self, _: Allocator, x: i128) !void {
            if (t.changedBy(x)) {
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
        pub const sent_words = 3;
        pub fn sent(t: *const Self) [3]u64 {
            const word = wire.zigzag(i128, t.val);
            return .{ @truncate(word), @truncate(word >> 64), t.has };
        }
        pub fn received(words: [3]u64, _: *wire.In) !Self {
            return .{ .val = wire.unzigzag(i128, @as(u128, words[1]) << 64 | words[0]), .has = words[2] };
        }
        pub fn value(t: Self) !?rows.Value {
            return if (t.has == 0) null else .{ .wide = t.val };
        }
    };
}

/// `min` and `max` of doubles in one word, as with booleans: 0 = empty, and the largest of the others wins. For `max`
/// that is a number in which doubles stand in their order, for `min` in the opposite one. So NaN wins in `max` and
/// loses in `min`, whatever its bits are, and -0.0 is less than 0.0.
pub fn ExtremeDouble(comptime is_max: bool) type {
    return struct {
        state: u64 = 0,

        const Self = @This();
        pub const Arg = f64;

        const sign = @as(u64, 1) << 63;

        inline fn encode(x: f64) u64 {
            const bits: u64 = @bitCast(if (std.math.isNan(x)) std.math.nan(f64) else x);
            const ordered = if (bits & sign != 0) ~bits else bits | sign;
            return if (is_max) ordered else ~ordered;
        }
        /// Whether it would say something else with this value too.
        pub fn changedBy(t: Self, x: f64) bool {
            return encode(x) > t.state;
        }
        pub fn add(t: *Self, _: Allocator, x: f64) !void {
            t.state = @max(t.state, encode(x));
        }
        pub fn addAll(t: *Self, _: Allocator, values: []const f64) !void {
            var best = t.state;
            for (values) |x| best = @max(best, encode(x));
            t.state = best;
        }
        pub fn merge(t: *Self, _: Allocator, more: *const Self) !void {
            t.state = @max(t.state, more.state);
        }
        pub const sent_words = 1;
        pub fn sent(t: *const Self) [1]u64 {
            return .{t.state};
        }
        pub fn received(words: [1]u64, _: *wire.In) !Self {
            return .{ .state = words[0] };
        }
        pub fn value(t: Self) !?rows.Value {
            if (t.state == 0) return null;
            const ordered = if (is_max) t.state else ~t.state;
            return .{ .double = @bitCast(if (ordered & sign != 0) ordered ^ sign else ~ordered) };
        }
    };
}

/// Bytewise MIN/MAX. Most texts are short, and a block of memory for each would take longer than all else that is done
/// for a group, so one of up to `most_here` bytes stands in the record itself. A longer one has its own growable buffer
/// (never appended to `Part.text`, so an adversarial input order reuses capacity instead of leaking every replaced
/// extreme).
pub fn ExtremeBytes(comptime is_max: bool) type {
    return extern struct {
        kept: extern union {
            here: extern struct { text: [most_here]u8 align(8) = @splat(0), state: u8 = 0 },
            apart: extern struct { ptr: [*]u8 align(8), len: u64 align(8), room: [7]u8, state: u8 = is_apart },
        } = .{ .here = .{} },

        const Self = @This();
        pub const Arg = c.Text;
        const most_here = 23;
        /// The state is 0 for no value, else one more than the length of a text that stands here, or this.
        const is_apart = 255;

        inline fn has(t: *const Self) bool {
            return t.kept.here.state != 0;
        }
        /// How many bytes its own buffer has. One without a buffer may also have borrowed its text.
        inline fn room(t: *const Self) usize {
            if (t.kept.here.state != is_apart) return 0;
            return @intCast(std.mem.readInt(u56, &t.kept.apart.room, .little));
        }
        /// Lent as long as `t` stays where it is and keeps its value.
        inline fn slice(t: *const Self) c.Text {
            if (t.kept.here.state == is_apart) return t.kept.apart.ptr[0..@intCast(t.kept.apart.len)];
            return t.kept.here.text[0..t.kept.here.state -| 1];
        }
        inline fn beats(candidate: c.Text, current: c.Text) bool {
            return if (is_max) c.textBefore({}, current, candidate) else c.textBefore({}, candidate, current);
        }

        pub fn deinit(t: *Self, a: Allocator) void {
            const own = t.room();
            if (own > 0) a.free(t.kept.apart.ptr[0..own]);
            t.* = .{};
        }

        pub fn apart(t: *const Self) usize {
            return t.room();
        }

        fn set(t: *Self, a: Allocator, x: c.Text) !void {
            const own = t.room();
            if (own == 0 and x.len <= most_here) {
                @memcpy(t.kept.here.text[0..x.len], x);
                t.kept.here.state = @intCast(x.len + 1);
                return;
            }
            if (x.len <= own) {
                @memcpy(t.kept.apart.ptr[0..x.len], x);
                t.kept.apart.len = x.len;
                return;
            }
            const buffer = try a.alloc(u8, @max(x.len, own *| 2));
            @memcpy(buffer[0..x.len], x);
            if (own > 0) a.free(t.kept.apart.ptr[0..own]);
            t.kept = .{ .apart = .{ .ptr = buffer.ptr, .len = x.len, .room = @splat(0) } };
            std.mem.writeInt(u56, &t.kept.apart.room, @intCast(buffer.len), .little);
        }

        /// Whether it would say something else with this value too.
        pub fn changedBy(t: *const Self, x: c.Text) bool {
            return !t.has() or beats(x, t.slice());
        }
        pub fn add(t: *Self, a: Allocator, x: c.Text) !void {
            if (t.changedBy(x)) try t.set(a, x);
        }

        pub fn addAll(t: *Self, a: Allocator, values: []const c.Text) !void {
            if (values.len == 0) return;
            var best = if (t.has()) t.slice() else values[0];
            var head = bytes.prefix16(best);
            const wanted: std.math.Order = if (is_max) .gt else .lt;
            for (values) |x| {
                const its = bytes.prefix16(x);
                if (if (is_max) its < head else its > head) continue;
                if (its == head and bytes.orderAfterPrefix16(x, best) != wanted) continue;
                best = x;
                head = its;
            }
            try t.add(a, best);
        }

        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            if (more.has()) try t.add(a, more.slice());
        }

        /// One more than the length, or 0 for none.
        pub const sent_words = 1;
        pub fn sent(t: *const Self) [1]u64 {
            return .{if (t.has()) t.slice().len + 1 else 0};
        }
        pub fn sendApart(t: *const Self, out: *wire.Out) !void {
            if (t.has()) try out.raw(t.slice());
        }
        pub fn received(words: [1]u64, in: *wire.In) !Self {
            if (words[0] == 0) return .{};
            const text = try in.text(words[0] - 1);
            return .{ .kept = .{ .apart = .{ .ptr = @constCast(text.ptr), .len = text.len, .room = @splat(0) } } };
        }

        /// Its text is lent like `slice`.
        pub fn value(t: *const Self) !?rows.Value {
            return if (!t.has()) null else .{ .bytes = t.slice() };
        }
    };
}

/// Inline `arg_min(arg, val)` / `arg_max(arg, val)` across any pair of lanes.
/// Uses `core/cmp.zig:orderScalar` (`NaN > +inf`, `NaN == NaN`, `-0.0 == +0.0`) and breaks ties by earliest `c.Position`.
pub fn ArgExtreme(comptime is_max: bool) type {
    return struct {
        pos: c.Position = .{ .segment = 0, .row = 0 },
        val: Cell = .{ .int = 0 },
        arg: Cell = .{ .int = 0 },
        /// Bit 0 = has value; bits 1..3 = arg `c.Lane`; bits 4..6 = val `c.Lane`.
        flags: u64 = 0,

        const Self = @This();

        const OwnedBytes = struct {
            ptr: [*]u8 = undefined,
            len: u64 = 0,
            cap: u64 = 0,

            inline fn slice(b: OwnedBytes) c.Text {
                return if (b.len == 0) "" else b.ptr[0..@intCast(b.len)];
            }

            inline fn capacity(b: OwnedBytes) usize {
                return @intCast(b.cap);
            }
        };

        const Cell = union {
            boolean: bool,
            int: i64,
            wide: i128 align(8),
            double: f64,
            bytes: OwnedBytes,
        };

        comptime {
            std.debug.assert(@typeInfo(c.Lane).@"enum".field_names.len <= 8);
            std.debug.assert(@alignOf(Self) <= @alignOf(u64) and @sizeOf(Self) % @sizeOf(u64) == 0);
        }

        pub inline fn has(t: Self) bool {
            return (t.flags & 1) != 0;
        }

        inline fn argLane(t: Self) c.Lane {
            return @fromBackingInt(@as(std.meta.Tag(c.Lane), @intCast((t.flags >> 1) & 7)));
        }

        inline fn valLane(t: Self) c.Lane {
            return @fromBackingInt(@as(std.meta.Tag(c.Lane), @intCast((t.flags >> 4) & 7)));
        }

        inline fn packFlags(arg_lane: c.Lane, val_lane: c.Lane) u64 {
            return 1 | (@as(u64, @backingInt(arg_lane)) << 1) | (@as(u64, @backingInt(val_lane)) << 4);
        }

        inline fn getCell(comptime lane: c.Lane, cell: Cell) rows.Of(lane) {
            return switch (lane) {
                .boolean => cell.boolean,
                .int => cell.int,
                .wide => cell.wide,
                .double => cell.double,
                .bytes => cell.bytes.slice(),
            };
        }

        pub inline fn beatsVal(
            comptime ValT: type,
            cand_val: ValT,
            cand_pos: c.Position,
            cur_val: ValT,
            cur_pos: c.Position,
        ) bool {
            const ord = cmp.orderScalar(ValT, cand_val, cur_val);
            return (if (is_max) ord == .gt else ord == .lt) or (ord == .eq and cand_pos.before(cur_pos));
        }

        pub inline fn wouldBeat(
            t: *const Self,
            comptime val_lane: c.Lane,
            cand_val: rows.Of(val_lane),
            cand_pos: c.Position,
        ) bool {
            if (!t.has()) return true;
            std.debug.assert(t.valLane() == val_lane);
            return beatsVal(rows.Of(val_lane), cand_val, cand_pos, getCell(val_lane, t.val), t.pos);
        }

        fn allocBytesIfNeeded(a: Allocator, existing: OwnedBytes, src: c.Text) !?[]u8 {
            const cur_cap = existing.capacity();
            if (src.len <= cur_cap) return null;
            const new_cap = @max(src.len, cur_cap *| 2);
            return try a.alloc(u8, new_cap);
        }

        fn commitBytes(a: Allocator, existing: OwnedBytes, new_buf: ?[]u8, src: c.Text) OwnedBytes {
            if (new_buf) |buf| {
                if (src.len > 0) @memcpy(buf[0..src.len], src);
                if (existing.cap > 0) a.free(existing.ptr[0..existing.capacity()]);
                return .{ .ptr = buf.ptr, .len = src.len, .cap = buf.len };
            }
            if (src.len > 0) @memcpy(existing.ptr[0..src.len], src);
            return .{ .ptr = existing.ptr, .len = src.len, .cap = existing.cap };
        }

        /// Replaces the incumbent winner. Both byte buffers (if needed) are allocated before mutating `t` or freeing old ones.
        pub fn replace(
            t: *Self,
            a: Allocator,
            comptime arg_lane: c.Lane,
            comptime val_lane: c.Lane,
            cand_arg: rows.Of(arg_lane),
            cand_val: rows.Of(val_lane),
            cand_pos: c.Position,
        ) !void {
            const had = t.has();
            if (had) std.debug.assert(t.argLane() == arg_lane and t.valLane() == val_lane);
            const old_val_bytes: OwnedBytes = if (had and val_lane == .bytes) t.val.bytes else .{};
            const old_arg_bytes: OwnedBytes = if (had and arg_lane == .bytes) t.arg.bytes else .{};

            const new_val_buf = if (val_lane == .bytes) try allocBytesIfNeeded(a, old_val_bytes, cand_val) else null;
            errdefer if (new_val_buf) |buf| a.free(buf);
            const new_arg_buf = if (arg_lane == .bytes) try allocBytesIfNeeded(a, old_arg_bytes, cand_arg) else null;
            errdefer if (new_arg_buf) |buf| a.free(buf);

            t.val = switch (val_lane) {
                .boolean => .{ .boolean = cand_val },
                .int => .{ .int = cand_val },
                .wide => .{ .wide = cand_val },
                .double => .{ .double = cand_val },
                .bytes => .{ .bytes = commitBytes(a, old_val_bytes, new_val_buf, cand_val) },
            };
            t.arg = switch (arg_lane) {
                .boolean => .{ .boolean = cand_arg },
                .int => .{ .int = cand_arg },
                .wide => .{ .wide = cand_arg },
                .double => .{ .double = cand_arg },
                .bytes => .{ .bytes = commitBytes(a, old_arg_bytes, new_arg_buf, cand_arg) },
            };
            t.pos = cand_pos;
            t.flags = packFlags(arg_lane, val_lane);
        }

        pub fn addPair(
            t: *Self,
            a: Allocator,
            comptime arg_lane: c.Lane,
            comptime val_lane: c.Lane,
            cand_arg: rows.Of(arg_lane),
            cand_val: rows.Of(val_lane),
            cand_pos: c.Position,
        ) !void {
            if (t.wouldBeat(val_lane, cand_val, cand_pos)) {
                try t.replace(a, arg_lane, val_lane, cand_arg, cand_val, cand_pos);
            }
        }

        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            if (!more.has()) return;
            switch (more.valLane()) {
                inline else => |val_lane| {
                    const mv = getCell(val_lane, more.val);
                    if (!t.wouldBeat(val_lane, mv, more.pos)) return;
                    switch (more.argLane()) {
                        inline else => |arg_lane| {
                            const ma = getCell(arg_lane, more.arg);
                            try t.replace(a, arg_lane, val_lane, ma, mv, more.pos);
                        },
                    }
                },
            }
        }

        pub fn deinit(t: *Self, a: Allocator) void {
            if (t.has()) {
                if (t.valLane() == .bytes and t.val.bytes.cap > 0) a.free(t.val.bytes.ptr[0..t.val.bytes.capacity()]);
                if (t.argLane() == .bytes and t.arg.bytes.cap > 0) a.free(t.arg.bytes.ptr[0..t.arg.bytes.capacity()]);
            }
            t.* = .{};
        }

        pub fn apart(t: *const Self) usize {
            if (!t.has()) return 0;
            const val = if (t.valLane() == .bytes) t.val.bytes.capacity() else 0;
            return val + if (t.argLane() == .bytes) t.arg.bytes.capacity() else 0;
        }

        /// Where its row stands, what the lanes are, and both cells. Of a text a cell has the length.
        pub const sent_words = 7;
        pub fn sent(t: *const Self) [7]u64 {
            if (!t.has()) return @splat(0);
            const val = cellWords(t.valLane(), t.val);
            const arg = cellWords(t.argLane(), t.arg);
            return .{ t.pos.segment, t.pos.row, t.flags, val[0], val[1], arg[0], arg[1] };
        }
        pub fn sendApart(t: *const Self, out: *wire.Out) !void {
            if (!t.has()) return;
            if (t.valLane() == .bytes) try out.raw(t.val.bytes.slice());
            if (t.argLane() == .bytes) try out.raw(t.arg.bytes.slice());
        }
        pub fn received(words: [7]u64, in: *wire.In) !Self {
            if (words[2] == 0) return .{};
            const last = @typeInfo(c.Lane).@"enum".field_names.len - 1;
            if (words[2] & 1 == 0 or words[2] >> 7 != 0 or words[2] >> 1 & 7 > last or words[2] >> 4 & 7 > last)
                return error.DamagedGroups;
            var t: Self = .{ .pos = try in.position(words[0], words[1]), .flags = words[2] };
            t.val = try cellOf(t.valLane(), words[3..5].*, in);
            t.arg = try cellOf(t.argLane(), words[5..7].*, in);
            return t;
        }

        fn cellWords(lane: c.Lane, cell: Cell) [2]u64 {
            return switch (lane) {
                .boolean => .{ @intFromBool(cell.boolean), 0 },
                .int => .{ wire.zigzag(i64, cell.int), 0 },
                .wide => .{ @truncate(wire.zigzag(i128, cell.wide)), @truncate(wire.zigzag(i128, cell.wide) >> 64) },
                .double => .{ @bitCast(cell.double), 0 },
                .bytes => .{ cell.bytes.len, 0 },
            };
        }
        fn cellOf(lane: c.Lane, words: [2]u64, in: *wire.In) !Cell {
            return switch (lane) {
                .boolean => .{ .boolean = words[0] != 0 },
                .int => .{ .int = wire.unzigzag(i64, words[0]) },
                .wide => .{ .wide = wire.unzigzag(i128, @as(u128, words[1]) << 64 | words[0]) },
                .double => .{ .double = @bitCast(words[0]) },
                .bytes => text: {
                    const text = try in.text(words[0]);
                    break :text .{ .bytes = .{ .ptr = @constCast(text.ptr), .len = text.len } };
                },
            };
        }

        pub fn value(t: Self) !?rows.Value {
            if (!t.has()) return null;
            return switch (t.argLane()) {
                .boolean => .{ .boolean = t.arg.boolean },
                .int => .{ .int = t.arg.int },
                .wide => .{ .wide = t.arg.wide },
                .double => .{ .double = t.arg.double },
                .bytes => .{ .bytes = t.arg.bytes.slice() },
            };
        }
    };
}

// ---- Derived answers (e.g. AVG from sum + count) ----

pub fn sumIntAsDouble(t: Int, count: u64) ?f64 {
    if (count == 0) return null;
    return @floatFromInt(t.twice >> 1);
}

pub fn sumWideAsDouble(t: Wide) ?f64 {
    if (t.sum.n == 0) return null;
    return nearest(t.sum.get());
}

pub fn sumDouble(t: Double, count: u64) ?f64 {
    if (count == 0) return null;
    return t.sum.value().?;
}

pub fn meanInt(t: Int, count: u64) ?rows.Value {
    const sum = sumIntAsDouble(t, count) orelse return null;
    return .{ .double = sum / @as(f64, @floatFromInt(count)) };
}

pub fn meanWide(t: Wide) ?rows.Value {
    const sum = sumWideAsDouble(t) orelse return null;
    return .{ .double = sum / @as(f64, @floatFromInt(t.sum.n)) };
}

pub fn doubleSumInt(t: Int, count: u64) ?rows.Value {
    const sum = sumIntAsDouble(t, count) orelse return null;
    return .{ .double = sum };
}

pub fn doubleSumWide(t: Wide) ?rows.Value {
    const sum = sumWideAsDouble(t) orelse return null;
    return .{ .double = sum };
}

pub fn doubleSumDouble(t: Double, count: u64) ?rows.Value {
    const sum = sumDouble(t, count) orelse return null;
    return .{ .double = sum };
}

pub fn wideCount(t: Wide) ?rows.Value {
    return .{ .int = @intCast(t.sum.n) };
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
    const sum = sumDouble(t, count) orelse return null;
    return .{ .double = sum / @as(f64, @floatFromInt(count)) };
}

/// A narrow mean has room for all values that its type allows. But a file can hold others.
fn decMean(mean: i128, narrow: bool) error{DecimalOverflow}!rows.Value {
    if (!narrow) return .{ .wide = mean };
    return .{ .int = std.math.cast(i64, mean) orelse return error.DecimalOverflow };
}

pub fn decMeanInt(t: Int, count: u64, shift: u8, narrow: bool) !?rows.Value {
    if (count == 0) return null;
    const mean = try dec_sum.meanOf(@as(i192, t.twice >> 1), count, shift);
    return try decMean(mean, narrow);
}

pub fn decMeanWide(t: Wide, shift: u8, narrow: bool) !?rows.Value {
    const mean = (try t.sum.meanAt(shift)) orelse return null;
    return try decMean(mean, narrow);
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
                .quantile, .joined, .double_sum, .wide_count, .counted, .dec_sum_bytes, .var_samp, .var_pop, .stddev_samp, .stddev_pop => unreachable,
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

test "a value that comes many times adds up to what it does one by one, and zero is a value" {
    const t = std.testing;
    var random = std.Random.DefaultPrng.init(11);
    const r = random.random();
    inline for (.{ Int, Wide, Double }) |Total| for (0..500) |_| {
        var once: Total = .{};
        var counted: Total = .{};
        defer if (@hasDecl(Total, "deinit")) {
            once.deinit(t.allocator);
            counted.deinit(t.allocator);
        };
        for (0..r.uintLessThan(usize, 4)) |_| {
            const x = if (r.boolean()) 0 else oneOf(Total.Arg, r);
            const times = r.uintLessThan(u64, 20);
            for (0..times) |_| try once.add(t.allocator, x);
            try counted.addTimes(t.allocator, x, times);
        }
        const a = once.value() catch |err| {
            try t.expectError(err, counted.value());
            continue;
        };
        try t.expect(sameValue(a, try counted.value()));
    };
    var zero: Int = .{};
    try zero.addTimes(t.allocator, 0, 0);
    try t.expectEqual(null, try zero.value());
    try zero.addTimes(t.allocator, 0, 3);
    try t.expectEqual(0, (try zero.value()).?.wide);
    try zero.addTimes(t.allocator, 5, 2);
    try zero.addTimes(t.allocator, -10, 1);
    try t.expectEqual(0, (try zero.value()).?.wide);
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

test "totals: many values at once are the same as one after the other" {
    var prng: std.Random.DefaultPrng = .init(5);
    const random = prng.random();
    // Texts that often begin alike, some as short as nothing, with bytes that are zero or above all others.
    var room: [40][40]u8 = undefined;
    var texts: [room.len]c.Text = undefined;
    var flags: [room.len]bool = undefined;
    inline for (.{ false, true }) |is_max| for (0..400) |round| {
        const least = random.uintLessThan(usize, 10);
        const alike = random.uintLessThan(usize, 40);
        for (&room, &texts, &flags) |*own, *text, *flag| {
            for (own, 0..) |*byte, i| {
                byte.* = if (i < alike) 'a' else ([_]u8{ 0, 'a', 'a', 'a', 'b', 255 })[random.uintLessThan(usize, 6)];
            }
            text.* = own[0..random.intRangeAtMost(usize, least, own.len)];
            flag.* = random.uintLessThan(usize, 30) < round % 31;
        }
        try expectSame(ExtremeBytes(is_max), &texts);
        try expectSame(ExtremeBool(is_max), &flags);
    };
}

test "totals: a block of integers adds up to the same as one after the other, however large they are" {
    var prng: std.Random.DefaultPrng = .init(11);
    const random = prng.random();
    const most = std.math.maxInt(i64);
    const least = std.math.minInt(i64);
    const ends = [_]i64{ least, least + 1, most, -1, 0, 1, 1 << 32, -1 << 32, (1 << 32) - 1, (1 << 31) - 1, -1 << 31 };
    var room: [rows.block]i64 = undefined;
    for (0..700) |round| {
        const values = room[0..if (round < 80) round else if (round < 90) room.len else random.uintAtMost(usize, room.len)];
        for (values) |*x| x.* = switch (round % 5) {
            0 => random.int(i64),
            1 => ends[random.uintLessThan(usize, ends.len)],
            2 => random.int(i16),
            3 => least,
            else => most,
        };
        var want: i128 = 0;
        for (values) |x| want += x;
        var t: Int = .{};
        try t.addAll(std.testing.allocator, values);
        try std.testing.expectEqual(want, t.twice >> 1);
        try std.testing.expectEqual(values.len > 0, t.twice & 1 == 1);
        try t.addAll(std.testing.allocator, values);
        try std.testing.expectEqual(2 * want, t.twice >> 1);
    }
}

test "totals: a block of decimals adds up to the same as one after the other, however large they are" {
    var prng: std.Random.DefaultPrng = .init(12);
    const random = prng.random();
    const most = std.math.maxInt(i128);
    const least = std.math.minInt(i128);
    const ends = [_]i128{ least, least + 1, most, -1, 0, 1, 1 << 32, -1 << 32, 1 << 63, -1 << 63, 1 << 64, -1 << 64, (1 << 64) - 1, 1 << 96 };
    var room: [rows.block]i128 = undefined;
    for (0..700) |round| {
        const values = room[0..if (round < 80) round else if (round < 90) room.len else random.uintAtMost(usize, room.len)];
        for (values) |*x| x.* = switch (round % 5) {
            0 => random.int(i128),
            1 => ends[random.uintLessThan(usize, ends.len)],
            2 => random.int(i40),
            3 => least,
            else => most,
        };
        var want: i192 = 0;
        for (values) |x| want += x;
        var t: Wide = .{};
        for (1..3) |times| {
            try t.addAll(std.testing.allocator, values);
            try std.testing.expectEqual(@as(i192, @intCast(times)) * want, t.sum.get());
            try std.testing.expectEqual(times * values.len, t.sum.n);
        }
    }
}

fn expectSame(comptime Total: type, values: []const Total.Arg) !void {
    const a = std.testing.allocator;
    var each: Total = .{};
    defer if (@hasDecl(Total, "deinit")) each.deinit(a);
    var all: Total = .{};
    defer if (@hasDecl(Total, "deinit")) all.deinit(a);
    // In several pieces, one of them empty, so what is there already counts too.
    for ([_][2]usize{ .{ 0, 1 }, .{ 1, 1 }, .{ 1, 9 }, .{ 9, values.len } }) |piece| {
        const some = values[piece[0]..piece[1]];
        for (some) |x| try each.add(a, x);
        try all.addAll(a, some);
        try std.testing.expectEqualDeep(try each.value(), try all.value());
    }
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

test "totals: the text of an extreme is whole wherever it stands, and a short one takes no memory" {
    const t = std.testing;
    inline for (.{ false, true }) |is_max| {
        const Total = ExtremeBytes(is_max);
        const most = Total.most_here;
        var room: [2 * most + 2]u8 = undefined;
        for (&room, 0..) |*byte, i| byte.* = @intCast(i);
        // It moves from one of these to the other each time, as it does with the record of its group.
        var kept: [2]Total = @splat(.{});
        defer for (&kept) |*one| one.deinit(t.allocator);
        var longest: usize = 0;
        for ([_]usize{ 1, most, 5, most, most + 1, 2, most, most + 1, room.len, most }, 0..) |len, i| {
            errdefer std.debug.print("{d} bytes, max: {}\n", .{ len, is_max });
            const text = room[0..len];
            text[0] = @intCast(if (is_max) 100 + i else 100 - i); // further out than all before it
            longest = @max(longest, len);
            const a = if (longest <= most) t.failing_allocator else t.allocator;
            try kept[i % 2].add(a, text);
            const total = &kept[1 - i % 2];
            total.* = kept[i % 2];
            kept[i % 2] = .{};
            try t.expectEqualStrings(text, (try total.value()).?.bytes);
            try t.expect(if (longest <= most) total.apart() == 0 else total.apart() >= longest);
            try expectSent(Total, total);
        }
        var empty: Total = .{};
        try t.expectEqual(null, try empty.value());
        try empty.add(t.failing_allocator, "");
        try t.expectEqualStrings("", (try empty.value()).?.bytes);
        try expectSent(Total, &empty);
    }
}

/// Sent to another program a text is the same, and who takes it from there has one of its own.
fn expectSent(comptime Total: type, total: *const Total) !void {
    const t = std.testing;
    var out: wire.Out = .{ .a = t.allocator };
    defer out.bytes.deinit(t.allocator);
    try total.sendApart(&out);
    var in: wire.In = .{ .left = out.bytes.items, .brief = t.failing_allocator, .share = 0 };
    const lent: Total = try .received(total.sent(), &in);
    try t.expectEqual(0, in.left.len);
    try t.expectEqual(0, lent.apart());
    var own: Total = .{};
    defer own.deinit(t.allocator);
    try own.merge(t.allocator, &lent);
    @memset(out.bytes.items, 0xaa);
    try t.expectEqualStrings((try total.value()).?.bytes, (try own.value()).?.bytes);
}

test "totals: of two values, the same one is further out as in an extreme" {
    const t = std.testing;
    var random: std.Random.DefaultPrng = .init(4);
    const r = random.random();
    inline for (comptime std.enums.values(Keep)) |keep| if (comptime @backingInt(keep) >= @backingInt(Keep.min_bool) and @backingInt(keep) <= @backingInt(Keep.max_bytes)) {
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

test "totals: ArgExtreme covers all lanes, ties by Position, floats, bytes, merge, and OOM" {
    const t = std.testing;
    const a = t.allocator;
    const lanes = std.enums.values(c.Lane);

    // All 5 arg lanes x all 5 val lanes for both arg_min and arg_max.
    inline for (.{ false, true }) |is_max| {
        const Agg = ArgExtreme(is_max);
        inline for (lanes) |arg_lane| {
            inline for (lanes) |val_lane| {
                var agg: Agg = .{};
                defer agg.deinit(a);
                try t.expectEqual(@as(?rows.Value, null), try agg.value());

                const arg_lo: rows.Of(arg_lane) = switch (arg_lane) {
                    .boolean => false,
                    .int => -10,
                    .wide => -100,
                    .double => 1.5,
                    .bytes => "lo",
                };
                const arg_hi: rows.Of(arg_lane) = switch (arg_lane) {
                    .boolean => true,
                    .int => 20,
                    .wide => 200,
                    .double => 2.5,
                    .bytes => "hi",
                };
                const val_lo: rows.Of(val_lane) = switch (val_lane) {
                    .boolean => false,
                    .int => -5,
                    .wide => -50,
                    .double => -1.0,
                    .bytes => "aa",
                };
                const val_hi: rows.Of(val_lane) = switch (val_lane) {
                    .boolean => true,
                    .int => 5,
                    .wide => 50,
                    .double => 1.0,
                    .bytes => "zz",
                };

                try agg.addPair(a, arg_lane, val_lane, arg_lo, val_lo, .{ .segment = 1, .row = 0 });
                try agg.addPair(a, arg_lane, val_lane, arg_hi, val_hi, .{ .segment = 0, .row = 5 });
                // Tie at the winning value with a later Position must not replace.
                const win_val = if (is_max) val_hi else val_lo;
                const win_pos: c.Position = if (is_max) .{ .segment = 0, .row = 5 } else .{ .segment = 1, .row = 0 };
                try agg.addPair(a, arg_lane, val_lane, arg_lo, win_val, .{ .segment = win_pos.segment, .row = win_pos.row + 1 });
                const want: rows.Value = @unionInit(rows.Value, @tagName(arg_lane), if (is_max) arg_hi else arg_lo);
                const got = (try agg.value()).?;
                try t.expect(want.equal(got));

                // Earlier Position on a tie replaces in both directions (commutative merge).
                var earlier: Agg = .{};
                defer earlier.deinit(a);
                const early_arg: rows.Of(arg_lane) = switch (arg_lane) {
                    .boolean => true,
                    .int => 99,
                    .wide => 999,
                    .double => 9.5,
                    .bytes => "early",
                };
                try earlier.addPair(a, arg_lane, val_lane, early_arg, win_val, .{ .segment = 0, .row = 0 });
                try agg.merge(a, &earlier);
                try earlier.merge(a, &agg);
                const want_early: rows.Value = @unionInit(rows.Value, @tagName(arg_lane), early_arg);
                try t.expect(want_early.equal((try agg.value()).?));
                try t.expect(want_early.equal((try earlier.value()).?));
            }
        }
    }

    // Float total order: NaN > +inf > finite > -inf, NaN == -NaN, -0.0 == +0.0 (earliest Position wins ties).
    const nan = std.math.nan(f64);
    const neg_nan = -nan;
    const inf = std.math.inf(f64);
    {
        var mx: ArgExtreme(true) = .{};
        var mn: ArgExtreme(false) = .{};
        try mx.addPair(a, .int, .double, 1, inf, .{ .segment = 0, .row = 0 });
        try mx.addPair(a, .int, .double, 2, nan, .{ .segment = 0, .row = 2 });
        try mx.addPair(a, .int, .double, 3, neg_nan, .{ .segment = 0, .row = 1 });
        try t.expectEqual(@as(i64, 3), (try mx.value()).?.int);

        try mn.addPair(a, .int, .double, 1, -inf, .{ .segment = 0, .row = 1 });
        try mn.addPair(a, .int, .double, 2, nan, .{ .segment = 0, .row = 0 });
        try t.expectEqual(@as(i64, 1), (try mn.value()).?.int);

        var mn_nan: ArgExtreme(false) = .{};
        try mn_nan.addPair(a, .int, .double, 10, nan, .{ .segment = 1, .row = 0 });
        try mn_nan.addPair(a, .int, .double, 20, neg_nan, .{ .segment = 0, .row = 9 });
        try t.expectEqual(@as(i64, 20), (try mn_nan.value()).?.int);
    }
    inline for (.{ false, true }) |is_max| {
        inline for (.{ .{ -0.0, 0.0 }, .{ 0.0, -0.0 } }) |pair| {
            var agg: ArgExtreme(is_max) = .{};
            try agg.addPair(a, .int, .double, 2, pair[1], .{ .segment = 0, .row = 2 });
            try agg.addPair(a, .int, .double, 1, pair[0], .{ .segment = 0, .row = 1 });
            try t.expectEqual(@as(i64, 1), (try agg.value()).?.int);
        }
    }

    // Bytes grow/reuse, empty strings, const-donor independence, and OOM when val succeeds and arg fails.
    {
        var dst: ArgExtreme(true) = .{};
        defer dst.deinit(a);
        try dst.addPair(a, .bytes, .bytes, "", "", .{ .segment = 1, .row = 0 });
        try t.expectEqualStrings("", (try dst.value()).?.bytes);
        try dst.addPair(a, .bytes, .bytes, "short", "a", .{ .segment = 0, .row = 9 });
        try dst.addPair(a, .bytes, .bytes, "much longer arg value", "longer key", .{ .segment = 0, .row = 5 });
        try t.expectEqualStrings("much longer arg value", (try dst.value()).?.bytes);

        var donor: ArgExtreme(true) = .{};
        const d_arg = try a.dupe(u8, "from donor arg that is very long");
        const d_val = try a.dupe(u8, "zzzzzzzzzzzzzzzzzzzzzzzzzzzz");
        try donor.addPair(a, .bytes, .bytes, d_arg, d_val, .{ .segment = 0, .row = 1 });
        a.free(d_arg);
        a.free(d_val);
        try dst.merge(a, &donor);
        donor.deinit(a);
        try t.expectEqualStrings("from donor arg that is very long", (try dst.value()).?.bytes);
        try dst.addPair(a, .bytes, .bytes, "", "zzzzzzzzzzzzzzzzzzzzzzzzzzzz", .{ .segment = 0, .row = 0 });
        try t.expectEqualStrings("", (try dst.value()).?.bytes);
    }
    {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 3 });
        const fa = failing.allocator();
        var agg: ArgExtreme(true) = .{};
        defer agg.deinit(fa);
        // Alloc 0 & 1 succeed (initial val & arg), alloc 2 succeeds (new val), alloc 3 fails (new arg).
        try agg.addPair(fa, .bytes, .bytes, "old_arg", "a", .{ .segment = 0, .row = 1 });
        try t.expectError(
            error.OutOfMemory,
            agg.addPair(fa, .bytes, .bytes, "new_arg_much_longer", "zzz_much_longer", .{ .segment = 0, .row = 0 }),
        );
        try t.expectEqualStrings("old_arg", (try agg.value()).?.bytes);
        try t.expectEqualStrings("a", agg.val.bytes.slice());
        try t.expectEqual(@as(u64, 1), agg.pos.row);
    }
}

/// DuckDB 2.0 HyperLogLog (`hll.zig`), allocating the 1,024-byte sketch lazily on the attempt lease.
pub fn Hll(comptime kind: hll.Kind) type {
    return struct {
        sketch: ?*[hll.registers]u8 = null,
        _pad: if (@sizeOf(usize) == 4) u32 else u0 = 0,

        const Self = @This();
        pub const Arg = switch (kind) {
            .boolean => bool,
            .w32, .w64, .ts_ms => i64,
            .u64, .w128 => i128,
            .f32, .f64 => f64,
            .bytes => c.Text,
        };

        comptime {
            std.debug.assert(@alignOf(Self) <= @alignOf(u64) and @sizeOf(Self) == @sizeOf(u64));
        }

        pub fn deinit(t: *Self, a: Allocator) void {
            if (t.sketch) |s| a.destroy(s);
            t.sketch = null;
        }

        fn ensure(t: *Self, a: Allocator) !*[hll.registers]u8 {
            if (t.sketch) |s| return s;
            const mem = try a.create([hll.registers]u8);
            @memset(mem, 0);
            t.sketch = mem;
            return mem;
        }

        pub fn add(t: *Self, a: Allocator, x: Arg) !void {
            const h = try hll.hash(kind, x);
            hll.insert(try t.ensure(a), h);
        }

        pub fn addAll(t: *Self, a: Allocator, values: []const Arg) !void {
            if (values.len == 0) return;
            if (kind == .ts_ms) {
                for (values) |x| {
                    const h = try hll.hashTsMs(x);
                    hll.insert(try t.ensure(a), h);
                }
                return;
            }
            const s = try t.ensure(a);
            for (values) |x| hll.insert(s, hll.hashInfallible(kind, x));
        }

        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            const src = more.sketch orelse return;
            if (t.sketch) |dst| {
                hll.merge(dst, src);
                return;
            }
            const mem = try a.create([hll.registers]u8);
            @memcpy(mem, src);
            t.sketch = mem;
        }

        pub const sent_words = 1;
        pub fn sent(t: *const Self) [1]u64 {
            return .{@intFromBool(t.sketch != null)};
        }
        pub fn sendApart(t: *const Self, out: *wire.Out) !void {
            if (t.sketch) |s| try out.raw(s);
        }
        pub fn received(words: [1]u64, in: *wire.In) !Self {
            return if (words[0] == 0) .{} else .{ .sketch = @constCast((try in.raw(hll.registers))[0..hll.registers]) };
        }

        pub fn value(t: Self) !?rows.Value {
            return .{ .int = if (t.sketch) |s| hll.count(s) else 0 };
        }
    };
}

test {
    _ = hll;
}

test "totals: Hll covers all kinds, INT32 -1 vs BIGINT -1, ts_ms overflow, merge, and OOM" {
    const t = std.testing;
    const a = t.allocator;

    // Empty sketch yields non-NULL 0 without allocating.
    var empty: Hll(.w32) = .{};
    try t.expect(empty.sketch == null);
    try t.expectEqual(@as(i64, 0), (try empty.value()).?.int);

    // INT32 -1 and BIGINT -1 share lane `.int` but hash differently in `.w32` vs `.w64`.
    var w32: Hll(.w32) = .{};
    defer w32.deinit(a);
    var w64: Hll(.w64) = .{};
    defer w64.deinit(a);
    try w32.add(a, -1);
    try w64.add(a, -1);
    var reg32: [hll.registers]u8 = @splat(0);
    var reg64: [hll.registers]u8 = @splat(0);
    hll.insert(&reg32, try hll.hash(.w32, @as(i64, -1)));
    hll.insert(&reg64, try hll.hash(.w64, @as(i64, -1)));
    try t.expectEqualSlices(u8, &reg32, w32.sketch.?);
    try t.expectEqualSlices(u8, &reg64, w64.sketch.?);
    try t.expect(!std.mem.eql(u8, w32.sketch.?, w64.sketch.?));

    // ts_ms hashes before allocating so overflow leaves sketch null.
    var ts: Hll(.ts_ms) = .{};
    defer ts.deinit(a);
    try t.expectError(error.ConversionOutOfRange, ts.add(a, std.math.maxInt(i64) / 1000 + 1));
    try t.expect(ts.sketch == null);
    try ts.add(a, std.math.maxInt(i64));
    try ts.add(a, -std.math.maxInt(i64));
    try t.expectEqual(@as(i64, 2), (try ts.value()).?.int);

    // All remaining kinds accept add/addAll/merge/value and match direct hll calls.
    var b: Hll(.boolean) = .{};
    defer b.deinit(a);
    try b.addAll(a, &.{ false, true, false });
    try t.expectEqual(@as(i64, 2), (try b.value()).?.int);

    var u: Hll(.u64) = .{};
    defer u.deinit(a);
    try u.addAll(a, &.{ 1, std.math.maxInt(u64) });
    try t.expectEqual(@as(i64, 2), (try u.value()).?.int);

    var w128: Hll(.w128) = .{};
    defer w128.deinit(a);
    try w128.addAll(a, &.{ -3, 123456789012345678901234567890 });
    try t.expectEqual(@as(i64, 2), (try w128.value()).?.int);

    var f32h: Hll(.f32) = .{};
    defer f32h.deinit(a);
    try f32h.addAll(a, &.{ 0.0, -0.0, std.math.nan(f64), -std.math.nan(f64) });
    try t.expectEqual(@as(i64, 2), (try f32h.value()).?.int);

    var f64h: Hll(.f64) = .{};
    defer f64h.deinit(a);
    try f64h.addAll(a, &.{ 0.0, -0.0, std.math.nan(f64), -std.math.nan(f64) });
    try t.expectEqual(@as(i64, 2), (try f64h.value()).?.int);

    var bh: Hll(.bytes) = .{};
    defer bh.deinit(a);
    try bh.addAll(a, &.{ "alpha", "beta", "alpha" });
    try t.expectEqual(@as(i64, 2), (try bh.value()).?.int);

    // Const-donor merge works into empty and populated destinations, and handles OOM cleanly.
    const RunOom = struct {
        fn run(alloc: Allocator) !void {
            var d: Hll(.w64) = .{};
            defer d.deinit(alloc);
            var s: Hll(.w64) = .{};
            defer s.deinit(alloc);
            try s.addAll(alloc, &.{ 1, 2, 3, 4 });
            try d.merge(alloc, &s);
            try d.merge(alloc, &s);
            try t.expectEqual(@as(i64, 4), (try d.value()).?.int);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

/// Collected values for `median` and `quantile_cont`, owned on the attempt lease and selected in place once in
/// `Part.finish` via `core/expr/aggregate/quantile.selectMany`, so repeated `gather` calls read materialized `?f64`
/// answers bit-identically across worker counts.
pub fn Quantile(comptime lane: c.Lane) type {
    return struct {
        len: u64 = 0,
        cap: u64 = 0,
        ptr: [*]f64 = undefined,
        _pad: if (@sizeOf(usize) == 4) u32 else u0 = 0,

        const Self = @This();
        pub const Arg = rows.Of(lane);

        /// From so many values on, a megabyte of them, a list lies in pages of its own (`Charged.maps_large`). Where
        /// these can move without a copy it needs no second list to grow, and does so in small steps.
        const large = (1 << 20) / @sizeOf(f64);
        const moves_pages = std.posix.MREMAP != void;

        comptime {
            std.debug.assert(@alignOf(Self) <= @alignOf(u64) and @sizeOf(Self) == 3 * @sizeOf(u64));
        }

        inline fn toF64(x: Arg) f64 {
            return switch (lane) {
                .int, .wide => @floatFromInt(x),
                .double => x,
                else => @compileError("unsupported quantile lane"),
            };
        }

        pub fn deinit(t: *Self, a: Allocator) void {
            const old_cap: usize = @intCast(t.cap);
            if (old_cap > 0) a.free(t.ptr[0..old_cap]);
            t.* = .{};
        }

        fn reserve(t: *Self, a: Allocator, more: usize) !void {
            const cur_len: usize = @intCast(t.len);
            const old_cap: usize = @intCast(t.cap);
            const need = try std.math.add(usize, cur_len, more);
            if (need <= old_cap) return;
            if (moves_pages and old_cap >= large) {
                if (a.remap(t.ptr[0..old_cap], @max(need, old_cap + old_cap / 4))) |grown| {
                    t.ptr = grown.ptr;
                    t.cap = grown.len;
                    return;
                }
            }
            const new_cap = @max(need, @max(@as(usize, 8), old_cap *| 2));
            const mem = try a.alloc(f64, new_cap);
            if (cur_len > 0) @memcpy(mem[0..cur_len], t.ptr[0..cur_len]);
            if (old_cap > 0) a.free(t.ptr[0..old_cap]);
            t.ptr = mem.ptr;
            t.cap = new_cap;
        }

        pub fn add(t: *Self, a: Allocator, x: Arg) !void {
            try t.reserve(a, 1);
            const i: usize = @intCast(t.len);
            t.ptr[i] = toF64(x);
            t.len += 1;
        }

        pub fn addAll(t: *Self, a: Allocator, values: []const Arg) !void {
            if (values.len == 0) return;
            try t.reserve(a, values.len);
            const dst: usize = @intCast(t.len);
            for (values, 0..) |x, i| t.ptr[dst + i] = toF64(x);
            t.len += values.len;
        }

        pub fn merge(t: *Self, a: Allocator, more: *const Self) !void {
            if (more.len == 0) return;
            const n: usize = @intCast(more.len);
            try t.reserve(a, n);
            const dst: usize = @intCast(t.len);
            @memcpy(t.ptr[dst..][0..n], more.ptr[0..n]);
            t.len += more.len;
        }

        /// Partition in place and fill `out[i]` for every `qs[i]` in one pass (reusing core quantile selection).
        pub fn select(t: *Self, qs: []const f64, out: []?f64) void {
            const xs: []f64 = if (t.len == 0) &.{} else t.ptr[0..@intCast(t.len)];
            quantile.selectMany(xs, qs, out);
        }

        pub fn value(_: Self) !?rows.Value {
            unreachable;
        }
    };
}

test "totals: Quantile covers lanes, multiple q, NaNs, signed zeros, merge, and OOM" {
    const t = std.testing;
    const a = t.allocator;

    // Empty returns NULL.
    var empty: Quantile(.int) = .{};
    var eo: [1]?f64 = .{1.0};
    empty.select(&.{0.5}, &eo);
    try t.expectEqual(@as(?f64, null), eo[0]);

    // Int lane with multiple quantiles selected in one pass.
    var qi: Quantile(.int) = .{};
    defer qi.deinit(a);
    try qi.addAll(a, &.{ 9, 1, 5, 3 });
    const qs5 = [_]f64{ 0.0, 0.25, 0.5, 0.75, 1.0 };
    var out5: [5]?f64 = undefined;
    qi.select(&qs5, &out5);
    try t.expectEqual(@as(f64, 1.0), out5[0].?);
    try t.expectEqual(@as(f64, 2.5), out5[1].?);
    try t.expectEqual(@as(f64, 4.0), out5[2].?);
    try t.expectEqual(@as(f64, 6.0), out5[3].?);
    try t.expectEqual(@as(f64, 9.0), out5[4].?);
    var out1: [1]?f64 = undefined;
    qi.select(&.{0.5}, &out1); // repeatable
    try t.expectEqual(@as(f64, 4.0), out1[0].?);

    // Wide lane.
    var qw: Quantile(.wide) = .{};
    defer qw.deinit(a);
    try qw.addAll(a, &.{ 30, 10, 20 });
    qw.select(&.{0.5}, &out1);
    try t.expectEqual(@as(f64, 20.0), out1[0].?);

    // Double lane: -0.0 before +0.0, NaNs last ordered by bit pattern (commutative across merge order).
    const pos_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
    const neg_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));
    var d1: Quantile(.double) = .{};
    defer d1.deinit(a);
    var d2: Quantile(.double) = .{};
    defer d2.deinit(a);
    try d1.addAll(a, &.{ pos_nan, 0.0, -0.0, neg_nan });
    try d2.addAll(a, &.{ -0.0, neg_nan, pos_nan, 0.0 });
    var o_d1: [5]?f64 = undefined;
    var o_d2: [5]?f64 = undefined;
    d1.select(&qs5, &o_d1);
    d2.select(&qs5, &o_d2);
    for (o_d1, o_d2) |v1, v2| {
        try t.expectEqual(@as(u64, @bitCast(v1.?)), @as(u64, @bitCast(v2.?)));
    }
    try t.expect(std.math.signbit(o_d1[0].?));
    try t.expect(!std.math.signbit(o_d1[1].?));
    try t.expectEqual(@as(u64, @bitCast(pos_nan)), @as(u64, @bitCast(o_d1[2].?)));
    try t.expectEqual(@as(u64, @bitCast(pos_nan)), @as(u64, @bitCast(o_d1[3].?)));
    try t.expectEqual(@as(u64, @bitCast(neg_nan)), @as(u64, @bitCast(o_d1[4].?)));

    // Only crn is a negative payload-bearing NaN: preserve its exact bits.
    const custom_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0123));
    var dn: Quantile(.double) = .{};
    defer dn.deinit(a);
    try dn.addAll(a, &.{ 1.0, custom_nan });
    dn.select(&.{0.5}, &out1);
    try t.expectEqual(@as(u64, @bitCast(custom_nan)), @as(u64, @bitCast(out1[0].?)));

    // Interpolating between -Inf and +Inf returns canonical NaN bits.
    var di: Quantile(.double) = .{};
    defer di.deinit(a);
    try di.addAll(a, &.{ -std.math.inf(f64), std.math.inf(f64) });
    di.select(&.{0.5}, &out1);
    try t.expectEqual(@as(u64, @bitCast(std.math.nan(f64))), @as(u64, @bitCast(out1[0].?)));

    // Const-donor merge and OOM.
    const RunOom = struct {
        fn run(alloc: Allocator) !void {
            var dst: Quantile(.int) = .{};
            defer dst.deinit(alloc);
            var donor: Quantile(.int) = .{};
            defer donor.deinit(alloc);
            try dst.addAll(alloc, &.{ 10, 2, 8 });
            try donor.addAll(alloc, &.{ 4, 6, 12 });
            try dst.merge(alloc, &donor);
            var mo: [1]?f64 = undefined;
            dst.select(&.{0.5}, &mo);
            try t.expectEqual(@as(f64, 7.0), mo[0].?);
            try t.expectEqual(@as(u64, 3), donor.len);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}

fn lessTextEntry(_: void, a: TextList.Entry, b: TextList.Entry) bool {
    return a.pos.before(b.pos);
}

/// Non-NULL texts collected with their logical input position, owned on the attempt lease.
/// Sorted once before `seal` so multiple separators share one state and results never depend on worker count.
pub const TextList = struct {
    buf: ?*Buf = null,
    _pad: if (@sizeOf(usize) == 4) u32 else u0 = 0,

    pub const Arg = c.Text;
    pub const Entry = struct { pos: c.Position, off: usize, len: usize };
    const Buf = struct {
        entries: std.ArrayListUnmanaged(Entry) = .empty,
        bytes: std.ArrayListUnmanaged(u8) = .empty,
    };

    comptime {
        std.debug.assert(@alignOf(TextList) <= @alignOf(u64) and @sizeOf(TextList) == @sizeOf(u64));
    }

    pub fn deinit(t: *TextList, a: Allocator) void {
        if (t.buf) |buf| {
            buf.entries.deinit(a);
            buf.bytes.deinit(a);
            a.destroy(buf);
            t.buf = null;
        }
    }

    fn ensureBuf(t: *TextList, a: Allocator) !*Buf {
        if (t.buf) |buf| return buf;
        const buf = try a.create(Buf);
        buf.* = .{};
        t.buf = buf;
        return buf;
    }

    pub fn addPos(t: *TextList, a: Allocator, x: c.Text, pos: c.Position) !void {
        const buf = try t.ensureBuf(a);
        try buf.bytes.ensureUnusedCapacity(a, x.len);
        try buf.entries.ensureUnusedCapacity(a, 1);
        const off = buf.bytes.items.len;
        buf.bytes.appendSliceAssumeCapacity(x);
        buf.entries.appendAssumeCapacity(.{ .pos = pos, .off = off, .len = x.len });
    }

    pub fn add(_: *TextList, _: Allocator, _: c.Text) !void {
        unreachable;
    }

    pub fn addAll(_: *TextList, _: Allocator, _: []const c.Text) !void {
        unreachable;
    }

    pub fn merge(t: *TextList, a: Allocator, more: *const TextList) !void {
        const src = more.buf orelse return;
        if (src.entries.items.len == 0) return;
        const dst = try t.ensureBuf(a);
        try dst.bytes.ensureUnusedCapacity(a, src.bytes.items.len);
        try dst.entries.ensureUnusedCapacity(a, src.entries.items.len);
        const base_off = dst.bytes.items.len;
        dst.bytes.appendSliceAssumeCapacity(src.bytes.items);
        for (src.entries.items) |e| {
            dst.entries.appendAssumeCapacity(.{ .pos = e.pos, .off = base_off + e.off, .len = e.len });
        }
    }

    pub fn finish(t: *TextList, _: Allocator) !void {
        const buf = t.buf orelse return;
        if (buf.entries.items.len <= 1) return;
        std.sort.pdq(Entry, buf.entries.items, {}, lessTextEntry);
    }

    pub fn join(t: TextList, a: Allocator, sep: []const u8) !?[]u8 {
        const buf = t.buf orelse return null;
        const entries = buf.entries.items;
        if (entries.len == 0) return null;
        var total: usize = try std.math.mul(usize, sep.len, entries.len - 1);
        for (entries) |e| total = try std.math.add(usize, total, e.len);
        if (total == 0) return @as([]u8, &.{});
        const out = try a.alloc(u8, total);
        var at: usize = 0;
        for (entries, 0..) |e, i| {
            if (i > 0 and sep.len > 0) {
                @memcpy(out[at..][0..sep.len], sep);
                at += sep.len;
            }
            if (e.len > 0) {
                @memcpy(out[at..][0..e.len], buf.bytes.items[e.off..][0..e.len]);
                at += e.len;
            }
        }
        return out;
    }

    pub fn extraBytes(t: *const TextList) usize {
        const buf = t.buf orelse return 0;
        return @sizeOf(Buf) + buf.entries.items.len * @sizeOf(Entry) + buf.bytes.items.len;
    }

    pub fn value(_: TextList) !?rows.Value {
        unreachable;
    }
};

pub const Variance = struct {
    acc: variance.Accumulator = .{},

    pub const Arg = f64;
    pub fn deinit(t: *Variance, a: Allocator) void {
        t.acc.deinit(a);
    }
    pub fn add(t: *Variance, a: Allocator, x: f64) !void {
        try t.acc.add(a, x);
    }
    pub fn addAll(t: *Variance, a: Allocator, values: []const f64) !void {
        try t.acc.addAll(a, values);
    }
    pub fn merge(t: *Variance, a: Allocator, more: *const Variance) !void {
        try t.acc.merge(a, &more.acc);
    }
    pub const sent_words = variance.Accumulator.sent_words;
    pub fn sent(t: *const Variance) [sent_words]u64 {
        return t.acc.sent();
    }
    pub fn sendApart(t: *const Variance, out: *wire.Out) !void {
        try t.acc.sendApart(out);
    }
    pub fn received(words: [sent_words]u64, in: *wire.In) !Variance {
        return .{ .acc = try .received(words, in) };
    }
    pub fn extraBytes(t: *const Variance) usize {
        return t.acc.extraBytes();
    }
    pub fn answer(t: Variance, kind: variance.Kind) ?rows.Value {
        return if (t.acc.answer(kind)) |v| .{ .double = v } else null;
    }
    pub fn value(_: Variance) !?rows.Value {
        unreachable;
    }
};

test "totals: TextList keeps input order across merges, shares state across separators, handles empty strings and OOM" {
    const t = std.testing;
    const a = t.allocator;

    // Empty returns null.
    var empty: TextList = .{};
    try t.expectEqual(@as(?[]u8, null), try empty.join(a, ","));

    // Single empty string returns non-null "".
    var one_empty: TextList = .{};
    defer one_empty.deinit(a);
    try one_empty.addPos(a, "", .{ .segment = 0, .row = 0 });
    try one_empty.finish(a);
    const s1 = (try one_empty.join(a, "|")).?;
    try t.expectEqualStrings("", s1);

    // Two empty strings join to separator alone.
    try one_empty.addPos(a, "", .{ .segment = 0, .row = 1 });
    try one_empty.finish(a);
    const s2 = (try one_empty.join(a, ",")).?;
    defer a.free(s2);
    try t.expectEqualStrings(",", s2);

    // Const-donor merge, out-of-order positions, multiple separators, and OOM.
    const RunOom = struct {
        fn run(alloc: Allocator) !void {
            var dst: TextList = .{};
            defer dst.deinit(alloc);
            var donor: TextList = .{};
            defer donor.deinit(alloc);
            try dst.addPos(alloc, "third", .{ .segment = 1, .row = 2 });
            try dst.addPos(alloc, "first", .{ .segment = 0, .row = 0 });
            try donor.addPos(alloc, "second", .{ .segment = 0, .row = 5 });
            try donor.addPos(alloc, "", .{ .segment = 1, .row = 0 });
            try dst.merge(alloc, &donor);
            try dst.finish(alloc);
            try t.expectEqual(@as(usize, 2), donor.buf.?.entries.items.len);
            const piped = (try dst.join(alloc, "|")).?;
            defer if (piped.len > 0) alloc.free(piped);
            const bare = (try dst.join(alloc, "")).?;
            defer if (bare.len > 0) alloc.free(bare);
            try t.expectEqualStrings("first|second||third", piped);
            try t.expectEqualStrings("firstsecondthird", bare);
        }
    };
    try t.checkAllAllocationFailures(a, RunOom.run, .{});
}
