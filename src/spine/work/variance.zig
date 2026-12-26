//! Exact, order-independent variance and standard deviation (`var_samp`, `var_pop`, `stddev_samp`, `stddev_pop`).
//!
//! Accumulates exact `n`, `S1 = sum(x)`, and `S2 = sum(x^2)` across all finite binary64 inputs, forms the non-negative
//! numerator `n * S2 - S1^2` before rounding either sum, divides by `n^2` or `n * (n - 1)`, and rounds once to the
//! nearest-even double (with exact single-rounded square root for `stddev_*`). Because addition and multiplication are
//! commutative and associative, every worker split and merge order produces identical bits.
//!
//! Both sums are fixed-point numbers. The 56-byte state counts in units of the lowest bit that the smallest value so
//! far can have, which leaves room for values about `2^43` apart in magnitude. What doesn't fit goes on in a
//! lease-owned `Wide` superaccumulator, which spans the full binary64 range (`2^-1074 .. 2^1023`, with `S2` in units of
//! `2^-2148`).

const std = @import("std");
const wire = @import("wire.zig");
const Allocator = std.mem.Allocator;

pub const Kind = enum {
    var_samp,
    var_pop,
    stddev_samp,
    stddev_pop,
};

/// Full-range exact moments over IEEE-754 binary64 values:
/// - `s1`: two's-complement signed integer in units of `2^-1074` (2176 bits; holds `2^64` copies of `floatMax`).
/// - `s2`: unsigned integer in units of `2^-2148` (4288 bits; holds `2^64` copies of `floatMax^2`).
pub const Wide = struct {
    s1: [34]u64 = @splat(0),
    s2: [67]u64 = @splat(0),

    fn add(w: *Wide, x: f64) void {
        const d = decompose(x);
        if (d.frac == 0) return;
        const mag_s1: u128 = d.frac;
        addS1(&w.s1, mag_s1, d.shift, d.negative);
        const sq: u256 = @as(u256, d.frac) * @as(u256, d.frac);
        addS2(&w.s2, sq, 2 * d.shift);
    }

    /// Add sums in units of `2^(base - 1074)` and of its square.
    fn addSums(w: *Wide, s1: i128, s2: u192, base: usize) void {
        if (s2 == 0) return;
        addS1(&w.s1, @abs(s1), base, s1 < 0);
        addS2(&w.s2, s2, 2 * base);
    }

    fn mergeWide(w: *Wide, more: *const Wide) void {
        var carry: u1 = 0;
        for (&w.s1, more.s1) |*dst, src| {
            const s1 = @addWithOverflow(dst.*, src);
            dst.*, const s2 = @addWithOverflow(s1[0], carry);
            carry = s1[1] | s2;
        }
        carry = 0;
        for (&w.s2, more.s2) |*dst, src| {
            const s1 = @addWithOverflow(dst.*, src);
            dst.*, const s2 = @addWithOverflow(s1[0], carry);
            carry = s1[1] | s2;
        }
    }

    /// Exact non-negative `n * S2 - S1^2` in units of `2^-2148`.
    fn exactNumerator(w: *const Wide, n: u64) [68]u64 {
        var abs_s1 = w.s1;
        if (abs_s1[abs_s1.len - 1] >> 63 == 1) {
            var carry: u1 = 1;
            for (&abs_s1) |*word| word.*, carry = @addWithOverflow(~word.*, carry);
        }
        var s1_len = abs_s1.len;
        while (s1_len > 0 and abs_s1[s1_len - 1] == 0) s1_len -= 1;

        var s2_len = w.s2.len;
        while (s2_len > 0 and w.s2[s2_len - 1] == 0) s2_len -= 1;

        var n_s2: [68]u64 = @splat(0);
        var carry: u64 = 0;
        for (0..s2_len) |i| {
            const prod: u128 = @as(u128, w.s2[i]) * @as(u128, n) + carry;
            n_s2[i] = @truncate(prod);
            carry = @truncate(prod >> 64);
        }
        n_s2[s2_len] = carry;

        var s1_sq: [68]u64 = @splat(0);
        for (0..s1_len) |i| {
            if (abs_s1[i] == 0) continue;
            var mul_carry: u64 = 0;
            for (0..s1_len) |j| {
                const prod: u128 = @as(u128, abs_s1[i]) * @as(u128, abs_s1[j]) + s1_sq[i + j] + mul_carry;
                s1_sq[i + j] = @truncate(prod);
                mul_carry = @truncate(prod >> 64);
            }
            var k = i + s1_len;
            while (mul_carry != 0) : (k += 1) {
                const sum: u128 = @as(u128, s1_sq[k]) + mul_carry;
                s1_sq[k] = @truncate(sum);
                mul_carry = @truncate(sum >> 64);
            }
        }

        var borrow: u1 = 0;
        for (&n_s2, s1_sq) |*dst, sub| {
            const d1 = @subWithOverflow(dst.*, sub);
            dst.*, const d2 = @subWithOverflow(d1[0], borrow);
            borrow = d1[1] | d2;
        }
        std.debug.assert(borrow == 0);
        return n_s2;
    }
};

pub const Accumulator = struct {
    n: u64 = 0,
    /// In units of `2^(base - 1074)`.
    s1: i128 align(8) = 0,
    /// In units of the square of that, the lowest word first. Zero as long as all values are. If `form` is `.wide`, the
    /// first word says where that is.
    s2: [3]u64 = @splat(0),
    base: u32 = unset,
    form: Form = .fixed,

    const Form = enum(u32) { fixed, wide, nonfinite };

    /// `base` as long as nothing is counted in its units. It is above every exponent, so that no value is near it.
    const unset: u32 = 1 << 12;

    comptime {
        std.debug.assert(@alignOf(Accumulator) <= @alignOf(u64) and @sizeOf(Accumulator) == 56);
    }

    pub fn deinit(acc: *Accumulator, a: Allocator) void {
        if (acc.form == .wide) a.destroy(acc.widePtr());
        acc.* = .{};
    }

    pub fn extraBytes(acc: *const Accumulator) usize {
        return if (acc.form == .wide) @sizeOf(Wide) else 0;
    }

    pub fn add(acc: *Accumulator, a: Allocator, x: f64) !void {
        if (!std.math.isFinite(x)) return acc.addNonfinite(a, 1);
        const d = decompose(x);
        if (!acc.addNear(d)) {
            const s1: i128 = if (d.negative) -@as(i128, d.frac) else d.frac;
            if (acc.form != .fixed or !acc.addSums(s1, @as(u128, d.frac) * d.frac, @intCast(d.shift))) {
                if (try acc.widened(a)) |wide| wide.add(x);
            }
        }
        acc.n += 1;
    }

    pub fn addAll(acc: *Accumulator, a: Allocator, values: []const f64) !void {
        for (values) |x| try acc.add(a, x);
    }

    pub fn merge(acc: *Accumulator, a: Allocator, more: *const Accumulator) !void {
        if (more.form == .nonfinite) return acc.addNonfinite(a, more.n);
        const both_fixed = acc.form == .fixed and more.form == .fixed;
        if (!both_fixed or !acc.addSums(more.s1, more.squares(), more.base)) {
            if (try acc.widened(a)) |wide| switch (more.form) {
                .wide => wide.mergeWide(more.widePtr()),
                else => wide.addSums(more.s1, more.squares(), more.base),
            };
        }
        acc.n += more.n;
    }

    pub const sent_words = 7;
    /// All of it. If it is in a `Wide`, that follows after the block.
    pub fn sent(acc: *const Accumulator) [sent_words]u64 {
        const s1 = wire.zigzag(i128, acc.s1);
        const s2: [3]u64 = if (acc.form == .wide) @splat(0) else acc.s2;
        const last = @as(u64, @backingInt(acc.form)) << 32 | acc.base;
        return .{ acc.n, @truncate(s1), @truncate(s1 >> 64), s2[0], s2[1], s2[2], last };
    }
    pub fn sendApart(acc: *const Accumulator, out: *wire.Out) !void {
        if (acc.form != .wide) return;
        for (acc.widePtr().s1) |word| try out.word(word);
        for (acc.widePtr().s2) |word| try out.word(word);
    }
    pub fn received(words: [sent_words]u64, in: *wire.In) !Accumulator {
        var acc: Accumulator = .{
            .n = words[0],
            .s1 = wire.unzigzag(i128, @as(u128, words[2]) << 64 | words[1]),
            .s2 = words[3..6].*,
            .base = @truncate(words[6]),
            .form = std.enums.fromInt(Form, words[6] >> 32) orelse return error.DamagedGroups,
        };
        // No values have such sums.
        const most = decompose(std.math.floatMax(f64)).shift;
        const based = if (acc.squares() == 0) acc.base == unset else acc.base <= most;
        if (!based or acc.numerator() == null) return error.DamagedGroups;
        if (acc.form != .wide) return acc;
        const wide = try in.brief.create(Wide);
        for (&wide.s1) |*word| word.* = try in.word();
        for (&wide.s2) |*word| word.* = try in.word();
        acc.s2[0] = @intFromPtr(wide);
        return acc;
    }

    pub fn answer(acc: Accumulator, kind: Kind) ?f64 {
        if (acc.n == 0) return null;
        const is_sample = kind == .var_samp or kind == .stddev_samp;
        if (acc.n == 1) return if (is_sample) null else 0.0;
        if (acc.form == .nonfinite) return std.math.nan(f64);
        const is_sqrt = kind == .stddev_samp or kind == .stddev_pop;
        const n128: u128 = acc.n;
        const denom: u128 = if (is_sample) n128 * (n128 - 1) else n128 * n128;
        if (acc.form == .wide) {
            const num = acc.widePtr().exactNumerator(acc.n);
            return finalizeWords(&num, -2148, denom, is_sqrt);
        }
        const num = acc.numerator().?;
        const words = [4]u64{ @truncate(num), @truncate(num >> 64), @truncate(num >> 128), @truncate(num >> 192) };
        return finalizeWords(&words, 2 * (@as(i32, @intCast(acc.base)) - 1074), denom, is_sqrt);
    }

    /// Exact `n * S2 - S1^2` in units of `2^(2 * (base - 1074))`, which is negative for no values there are.
    fn numerator(acc: *const Accumulator) ?u256 {
        const s1: u256 = @abs(acc.s1);
        return std.math.sub(u256, @as(u256, acc.n) * acc.squares(), s1 * s1) catch null;
    }

    fn squares(acc: *const Accumulator) u192 {
        return @as(u192, acc.s2[2]) << 128 | @as(u192, acc.s2[1]) << 64 | acc.s2[0];
    }

    /// `addSums` for one value, if it is a multiple of the unit and has at most 96 bits in it. That is nearly every
    /// value, and it moves nothing: neither the sums so far nor the square have to be shifted.
    inline fn addNear(acc: *Accumulator, d: Decomposed) bool {
        const up = if (d.frac == 0) 0 else @as(u32, @intCast(d.shift)) -% acc.base;
        if (up > 96 - 53) return false;
        const low = d.frac << @intCast(up);
        const high = d.frac >> 1 >> @intCast(63 - up);
        const s1: i128 = @as(u127, high) << 64 | low;
        const s2 = (@as(u192, high * high) << 128 | @as(u128, low) * low) + (@as(u192, @as(u128, high) * low) << 65);
        const all_s1, const past_s1 = @addWithOverflow(acc.s1, if (d.negative) -s1 else s1);
        const all_s2, const past_s2 = @addWithOverflow(acc.squares(), s2);
        if (past_s1 | past_s2 != 0) return false;
        acc.s1 = all_s1;
        acc.s2 = .{ @truncate(all_s2), @truncate(all_s2 >> 64), @truncate(all_s2 >> 128) };
        return true;
    }

    /// Add sums in units of `2^(base - 1074)` and of its square, or change nothing if there is no room.
    inline fn addSums(acc: *Accumulator, s1: i128, s2: u192, base: u32) bool {
        if (s2 == 0) return true;
        const own = acc.squares();
        const own_base = if (own == 0) base else acc.base;
        const least = @min(own_base, base);
        const own_s1, const own_s2 = inUnits(acc.s1, own, own_base - least) orelse return false;
        const its_s1, const its_s2 = inUnits(s1, s2, base - least) orelse return false;
        const all_s1, const past_s1 = @addWithOverflow(own_s1, its_s1);
        const all_s2, const past_s2 = @addWithOverflow(own_s2, its_s2);
        if (past_s1 | past_s2 != 0) return false;
        acc.s1 = all_s1;
        acc.s2 = .{ @truncate(all_s2), @truncate(all_s2 >> 64), @truncate(all_s2 >> 128) };
        acc.base = least;
        return true;
    }

    /// Sums in units that are smaller by `2^down`, or null if there is no room.
    inline fn inUnits(s1: i128, s2: u192, down: u32) ?struct { i128, u192 } {
        if (down == 0) return .{ s1, s2 };
        if (@clz(s2) < 2 * down) return null;
        const more, const past = @shlWithOverflow(s1, @as(u7, @intCast(down)));
        return if (past != 0) null else .{ more, s2 << @intCast(2 * down) };
    }

    /// Where the sums are from now on, or null if they don't matter any more.
    inline fn widened(acc: *Accumulator, a: Allocator) !?*Wide {
        return switch (acc.form) {
            .fixed => try acc.widen(a),
            .wide => acc.widePtr(),
            .nonfinite => null,
        };
    }

    fn widen(acc: *Accumulator, a: Allocator) !*Wide {
        const wide = try a.create(Wide);
        wide.* = .{};
        wide.addSums(acc.s1, acc.squares(), acc.base);
        acc.* = .{ .n = acc.n, .s2 = .{ @intFromPtr(wide), 0, 0 }, .form = .wide };
        return wide;
    }

    /// Values of which one or more aren't finite. They decide the result alone.
    fn addNonfinite(acc: *Accumulator, a: Allocator, n: u64) void {
        const all = acc.n + n;
        acc.deinit(a);
        acc.* = .{ .n = all, .form = .nonfinite };
    }

    inline fn widePtr(acc: *const Accumulator) *Wide {
        return @ptrFromInt(@as(usize, @intCast(acc.s2[0])));
    }
};

const Decomposed = struct {
    negative: bool,
    frac: u64,
    shift: usize,
};

inline fn decompose(x: f64) Decomposed {
    const bits: u64 = @bitCast(x);
    const exp_raw: usize = @intCast((bits >> 52) & 0x7ff);
    const mant: u64 = bits & ((@as(u64, 1) << 52) - 1);
    const frac: u64 = if (exp_raw > 0) mant | (@as(u64, 1) << 52) else mant;
    const shift: usize = if (exp_raw > 0) exp_raw - 1 else 0;
    return .{
        .negative = (bits >> 63) != 0,
        .frac = frac,
        .shift = shift,
    };
}

fn addS1(words: *[34]u64, mag: u128, shift: usize, negative: bool) void {
    const at = shift / 64;
    const bit_shift: u8 = @intCast(shift % 64);
    const shifted: u256 = @as(u256, mag) << bit_shift;
    const add_words = [3]u64{
        @truncate(shifted),
        @truncate(shifted >> 64),
        @truncate(shifted >> 128),
    };
    var carry: u1 = 0;
    for (words[at..], 0..) |*word, i| {
        const more = if (i < add_words.len) add_words[i] else 0;
        if (i >= add_words.len and carry == 0) break;
        const once, const twice = if (!negative) blk: {
            const s = @addWithOverflow(word.*, more);
            word.*, const a = @addWithOverflow(s[0], carry);
            break :blk .{ s[1], a };
        } else blk: {
            const d = @subWithOverflow(word.*, more);
            word.*, const a = @subWithOverflow(d[0], carry);
            break :blk .{ d[1], a };
        };
        carry = once | twice;
    }
}

fn addS2(words: *[67]u64, mag: u256, shift: usize) void {
    const at = shift / 64;
    const bit_shift: u8 = @intCast(shift % 64);
    // `mag` has at most 192 bits (from `addSums`) and `bit_shift` is even in 0..62, so shifted value is < 2^254.
    const shifted: u256 = mag << bit_shift;
    const add_words = [4]u64{
        @truncate(shifted),
        @truncate(shifted >> 64),
        @truncate(shifted >> 128),
        @truncate(shifted >> 192),
    };
    var carry: u1 = 0;
    for (words[at..], 0..) |*word, i| {
        const more = if (i < add_words.len) add_words[i] else 0;
        if (i >= add_words.len and carry == 0) break;
        const s = @addWithOverflow(word.*, more);
        word.*, const a = @addWithOverflow(s[0], carry);
        carry = s[1] | a;
    }
}

fn bitLength(words: []const u64) usize {
    var i = words.len;
    while (i > 0) {
        i -= 1;
        if (words[i] != 0) return i * 64 + (64 - @clz(words[i]));
    }
    return 0;
}

fn getWord(words: []const u64, idx: usize) u64 {
    return if (idx < words.len) words[idx] else 0;
}

fn cmpScaled(words: []const u64, denom: u128, k: i32) std.math.Order {
    if (k < 0) {
        const shift: u7 = @intCast(-k);
        // `nbits - dbits == k < 0` implies `nbits + (-k) == dbits <= 128`.
        const lo: u128 = getWord(words, 0);
        const hi: u128 = getWord(words, 1);
        const scaled: u128 = (lo | (hi << 64)) << shift;
        return std.math.order(scaled, denom);
    }
    const uk: usize = @intCast(k);
    const word_off = uk / 64;
    const bit_off: u8 = @intCast(uk % 64);
    const shifted: u256 = @as(u256, denom) << bit_off;
    const d_words = [3]u64{
        @truncate(shifted),
        @truncate(shifted >> 64),
        @truncate(shifted >> 128),
    };
    const top = @max(words.len, word_off + d_words.len);
    var i = top;
    while (i > 0) {
        i -= 1;
        const a = getWord(words, i);
        const b = if (i >= word_off and i - word_off < d_words.len) d_words[i - word_off] else 0;
        if (a != b) return std.math.order(a, b);
    }
    return .eq;
}

fn floorLog2Ratio(words: []const u64, exp2: i32, denom: u128) i32 {
    const nbits: i32 = @intCast(bitLength(words));
    const dbits: i32 = 128 - @clz(denom);
    const k = nbits - dbits;
    return exp2 + if (cmpScaled(words, denom, k) != .lt) k else k - 1;
}

fn anyBitsBelow(words: []const u64, bit_count: usize) bool {
    const full = bit_count / 64;
    const rem: u6 = @intCast(bit_count % 64);
    for (0..@min(full, words.len)) |i| {
        if (words[i] != 0) return true;
    }
    if (rem != 0 and full < words.len) {
        const mask: u64 = (@as(u64, 1) << rem) - 1;
        if ((words[full] & mask) != 0) return true;
    }
    return false;
}

fn readShiftedRight(words: []const u64, bit_shift: usize) u256 {
    const word_off = bit_shift / 64;
    const bit_off: u6 = @intCast(bit_shift % 64);
    var out: u256 = 0;
    inline for (0..4) |i| {
        const lo = getWord(words, word_off + i);
        const w: u64 = if (bit_off == 0) lo else blk: {
            const hi = getWord(words, word_off + i + 1);
            break :blk (lo >> bit_off) | (hi << @intCast(64 - @as(u7, bit_off)));
        };
        out |= @as(u256, w) << @intCast(i * 64);
    }
    return out;
}

fn divShifted(words: []const u64, shift: i32, denom: u128) struct { q: u128, rem: bool } {
    var num: u256 = 0;
    var low_sticky = false;
    if (shift >= 0) {
        inline for (0..4) |i| num |= @as(u256, getWord(words, i)) << @intCast(i * 64);
        num <<= @intCast(shift);
    } else {
        const rshift: usize = @intCast(-shift);
        low_sticky = anyBitsBelow(words, rshift);
        num = readShiftedRight(words, rshift);
    }
    const q, const rest = divide(num, denom);
    return .{ .q = @intCast(q), .rem = rest or low_sticky };
}

/// The quotient, and whether something is left. Every group pays for this once, and a division by 256 bits goes bit by
/// bit. The denominator of a group of less than 2^32 values has 64 bits: then the processor divides, a word at a time.
fn divide(num: u256, denom: u128) struct { u256, bool } {
    const d = std.math.cast(u64, denom) orelse return .{ num / denom, num % denom != 0 };
    var q: u256 = 0;
    var rest: u64 = 0;
    inline for (.{ 192, 128, 64, 0 }) |at| {
        const part = @as(u128, rest) << 64 | @as(u64, @truncate(num >> at));
        const digit: u64 = @intCast(part / d);
        rest = @intCast(part - @as(u128, digit) * d);
        q |= @as(u256, digit) << at;
    }
    return .{ q, rest != 0 };
}

/// The square root, rounded down. The processor's is off by one at most, for the 53 bits that an f64 has.
fn sqrtDown(x: u128) u64 {
    std.debug.assert(x < 1 << 108);
    var root: u64 = @intFromFloat(@sqrt(@as(f64, @floatFromInt(x))));
    while (@as(u128, root) * root > x) root -= 1;
    while (@as(u128, root + 1) * (root + 1) <= x) root += 1;
    return root;
}

fn packF64(q_in: u64, e_in: i32) f64 {
    if (q_in == 0) return 0.0;
    var q = q_in;
    var e = e_in;
    if (e >= -1022) {
        if (q == (@as(u64, 1) << 53)) {
            e += 1;
            q = @as(u64, 1) << 52;
        }
        if (e > 1023) return std.math.inf(f64);
        const exp_bits: u64 = @intCast(e + 1023);
        const mant: u64 = q & ((@as(u64, 1) << 52) - 1);
        return @bitCast((exp_bits << 52) | mant);
    }
    return @bitCast(q);
}

fn finalizeWords(words: []const u64, exp2: i32, denom: u128, is_sqrt: bool) f64 {
    if (bitLength(words) == 0) return 0.0;
    const e = floorLog2Ratio(words, exp2, denom);
    if (!is_sqrt) {
        if (e > 1023) return std.math.inf(f64);
        if (e < -1075) return 0.0;
        const ulp_exp = if (e >= -1022) e - 52 else -1074;
        const div = divShifted(words, exp2 - ulp_exp + 1, denom);
        var q: u64 = @intCast(div.q >> 1);
        if ((div.q & 1) == 1 and (div.rem or (q & 1) == 1)) q += 1;
        return packF64(q, e);
    }
    const e_s = @divFloor(e, 2);
    if (e_s > 1023) return std.math.inf(f64);
    if (e_s < -1075) return 0.0;
    const ulp_exp = if (e_s >= -1022) e_s - 52 else -1074;
    const div = divShifted(words, exp2 - 2 * ulp_exp + 2, denom);
    var q = sqrtDown(div.q >> 2);
    const half: u128 = 2 * @as(u128, q) + 1;
    const half_sq: u128 = half * half;
    if (div.q > half_sq or (div.q == half_sq and (div.rem or (q & 1) == 1))) q += 1;
    return packF64(q, e_s);
}

fn runWideOnly(values: []const f64, kind: Kind) ?f64 {
    if (values.len == 0) return null;
    const is_sample = kind == .var_samp or kind == .stddev_samp;
    if (values.len == 1) return if (is_sample) null else 0.0;
    var w: Wide = .{};
    for (values) |x| {
        if (!std.math.isFinite(x)) return std.math.nan(f64);
        w.add(x);
    }
    const n128: u128 = values.len;
    const denom: u128 = if (is_sample) n128 * (n128 - 1) else n128 * n128;
    const num = w.exactNumerator(values.len);
    return finalizeWords(&num, -2148, denom, kind == .stddev_samp or kind == .stddev_pop);
}

test "variance: pinned edge cases, extreme scales, subnormals, ties, and singletons" {
    const t = std.testing;
    const a = t.allocator;
    const inf = std.math.inf(f64);
    const nan = std.math.nan(f64);
    const min_sub = std.math.floatTrueMin(f64);

    // 1. (1e16, 1e16 + 2) in both orders.
    for ([_][2]f64{ .{ 1e16, 1e16 + 2.0 }, .{ 1e16 + 2.0, 1e16 } }) |pair| {
        var acc: Accumulator = .{};
        defer acc.deinit(a);
        try acc.addAll(a, &pair);
        try t.expectEqual(@as(?f64, 1.0), acc.answer(.var_pop));
        try t.expectEqual(@as(?f64, 2.0), acc.answer(.var_samp));
        try t.expectEqual(@as(?f64, 1.0), acc.answer(.stddev_pop));
        try t.expectEqual(@as(?f64, @sqrt(@as(f64, 2.0))), acc.answer(.stddev_samp));
    }

    // 2. Identical 1e200 values: zero without overflow.
    {
        var acc: Accumulator = .{};
        defer acc.deinit(a);
        try acc.addAll(a, &.{ 1e200, 1e200 });
        inline for (std.enums.values(Kind)) |k| try t.expectEqual(@as(?f64, 0.0), acc.answer(k));
    }

    // 3. (1e200, -1e200): variance overflows to +inf; stddev stays finite and single-rounded.
    {
        var acc: Accumulator = .{};
        defer acc.deinit(a);
        try acc.addAll(a, &.{ 1e200, -1e200 });
        try t.expectEqual(@as(?f64, inf), acc.answer(.var_pop));
        try t.expectEqual(@as(?f64, inf), acc.answer(.var_samp));
        try t.expectEqual(@as(?f64, 1e200), acc.answer(.stddev_pop));
        try t.expectEqual(runWideOnly(&.{ 1e200, -1e200 }, .stddev_samp), acc.answer(.stddev_samp));
        try t.expect(std.math.isFinite(acc.answer(.stddev_samp).?));
    }

    // 4. Ill-conditioned (1e9 + 0.1, 1e9 + 0.2, 1e9 + 0.4) matches Wide-only bits exactly.
    {
        const vals = [_]f64{ 1e9 + 0.1, 1e9 + 0.2, 1e9 + 0.4 };
        var acc: Accumulator = .{};
        defer acc.deinit(a);
        try acc.addAll(a, &vals);
        inline for (std.enums.values(Kind)) |k| {
            try t.expectEqual(@as(u64, @bitCast(runWideOnly(&vals, k).?)), @as(u64, @bitCast(acc.answer(k).?)));
        }
    }

    // 5. Subnormal rounding and exact ties to even.
    {
        // (0, 2 * min_sub): var_pop = min_sub^2 -> 0, stddev_pop = min_sub, var_samp = 2*min_sub^2 -> 0, stddev_samp = sqrt(2)*min_sub -> min_sub.
        var acc: Accumulator = .{};
        defer acc.deinit(a);
        try acc.addAll(a, &.{ 0.0, 2.0 * min_sub });
        try t.expectEqual(@as(?f64, 0.0), acc.answer(.var_pop));
        try t.expectEqual(@as(?f64, 0.0), acc.answer(.var_samp));
        try t.expectEqual(@as(?f64, min_sub), acc.answer(.stddev_pop));
        try t.expectEqual(@as(?f64, min_sub), acc.answer(.stddev_samp));
        // (0, 3 * min_sub): stddev_pop = 1.5 * min_sub (exact tie) -> 2 * min_sub (even).
        var tie: Accumulator = .{};
        defer tie.deinit(a);
        try tie.addAll(a, &.{ 0.0, 3.0 * min_sub });
        try t.expectEqual(@as(?f64, 2.0 * min_sub), tie.answer(.stddev_pop));
        // (0, 5 * min_sub): stddev_pop = 2.5 * min_sub (exact tie) -> 2 * min_sub (even).
        var tie2: Accumulator = .{};
        defer tie2.deinit(a);
        try tie2.addAll(a, &.{ 0.0, 5.0 * min_sub });
        try t.expectEqual(@as(?f64, 2.0 * min_sub), tie2.answer(.stddev_pop));
    }

    // 6. Overflow boundary near floatMax.
    {
        const max = std.math.floatMax(f64);
        var acc: Accumulator = .{};
        defer acc.deinit(a);
        try acc.addAll(a, &.{ max, -max });
        try t.expectEqual(@as(?f64, inf), acc.answer(.var_pop));
        try t.expectEqual(@as(?f64, max), acc.answer(.stddev_pop));
        try t.expectEqual(@as(?f64, inf), acc.answer(.stddev_samp));
    }

    // 7. Empty, singletons (including NaN/+-Inf), multi-row nonfinite, and signed zeros.
    {
        var empty: Accumulator = .{};
        inline for (std.enums.values(Kind)) |k| try t.expectEqual(@as(?f64, null), empty.answer(k));

        for ([_]f64{ 42.5, nan, inf, -inf, -0.0, 0.0 }) |x| {
            var one: Accumulator = .{};
            defer one.deinit(a);
            try one.add(a, x);
            try t.expectEqual(@as(?f64, null), one.answer(.var_samp));
            try t.expectEqual(@as(?f64, null), one.answer(.stddev_samp));
            try t.expectEqual(@as(u64, @bitCast(@as(f64, 0.0))), @as(u64, @bitCast(one.answer(.var_pop).?)));
            try t.expectEqual(@as(u64, @bitCast(@as(f64, 0.0))), @as(u64, @bitCast(one.answer(.stddev_pop).?)));
        }

        for ([_][2]f64{ .{ 1.0, inf }, .{ 1.0, -inf }, .{ inf, inf }, .{ 1.0, nan } }) |pair| {
            var bad: Accumulator = .{};
            defer bad.deinit(a);
            try bad.addAll(a, &pair);
            inline for (std.enums.values(Kind)) |k| try t.expect(std.math.isNan(bad.answer(k).?));
        }

        var zeros: Accumulator = .{};
        defer zeros.deinit(a);
        try zeros.addAll(a, &.{ -0.0, -0.0, 0.0 });
        inline for (std.enums.values(Kind)) |k| {
            try t.expectEqual(@as(u64, @bitCast(@as(f64, 0.0))), @as(u64, @bitCast(zeros.answer(k).?)));
        }
    }
}

test "variance: the short division and square root agree with the general ones" {
    const t = std.testing;
    var prng: std.Random.DefaultPrng = .init(0x5eed);
    const r = prng.random();
    const top = std.math.maxInt(u64);
    const edges = [_]u64{ 1, 2, 3, (1 << 32) - 1, 1 << 32, (1 << 63) - 1, 1 << 63, top - 1, top };
    for (0..20_000) |i| {
        // Of any length, and every other time next to a multiple of the divisor.
        const d: u128 = if (i % 4 == 0) edges[r.uintLessThan(usize, edges.len)] else @max(1, r.int(u128) >> r.int(u7));
        var num = r.int(u256) >> r.int(u8);
        if (i % 2 == 0) num = num / d * d -| r.uintLessThan(u256, 2);
        const q, const rest = divide(num, d);
        try t.expectEqual(num / d, q);
        try t.expectEqual(num % d != 0, rest);

        const root: u128 = r.int(u54) >> r.uintLessThan(u6, 54);
        for ([_]u128{ root * root -| 1, root * root, root * root + root, r.int(u108) >> r.uintLessThan(u7, 108) }) |x|
            try t.expectEqual(std.math.sqrt(x), sqrtDown(x));
    }
}

test "variance: fast+widen+3-way-merge matches Wide-only bits across randomized orders and scales" {
    const t = std.testing;
    const a = t.allocator;
    var prng = std.Random.DefaultPrng.init(0x7a12);
    const r = prng.random();
    for (0..500) |round| {
        const len = 2 + r.uintLessThan(usize, 24);
        var vals: [25]f64 = undefined;
        const spread: usize = if (round % 4 == 0) 1 else if (round % 4 == 1) 4 else if (round % 4 == 2) 60 else 2046;
        const center: usize = if (round % 5 == 0) 20 else if (round % 5 == 1) 2020 else 1023;
        for (vals[0..len]) |*x| {
            if (round % 7 == 0 and r.uintLessThan(u8, 4) == 0) {
                x.* = if (r.boolean()) 0.0 else -0.0;
                continue;
            }
            const off = r.uintLessThan(usize, spread);
            const exp: usize = std.math.clamp((center + off) -| (spread / 2), 0, 2046);
            x.* = @bitCast((r.int(u64) & ~(@as(u64, 0x7ff) << 52)) | (@as(u64, exp) << 52));
        }
        const slice = vals[0..len];
        var want: [4]?f64 = undefined;
        inline for (std.enums.values(Kind), 0..) |k, i| want[i] = runWideOnly(slice, k);

        var parts: [3]Accumulator = @splat(.{});
        defer for (&parts) |*p| p.deinit(a);
        for (slice) |x| try parts[r.uintLessThan(usize, 3)].add(a, x);
        try parts[2].merge(a, &parts[0]);
        try parts[2].merge(a, &parts[1]);

        r.shuffle(f64, slice);
        var linear: Accumulator = .{};
        defer linear.deinit(a);
        try linear.addAll(a, slice);

        inline for (std.enums.values(Kind), 0..) |k, i| {
            const w: u64 = @bitCast(want[i].?);
            try t.expectEqual(w, @as(u64, @bitCast(parts[2].answer(k).?)));
            try t.expectEqual(w, @as(u64, @bitCast(linear.answer(k).?)));
        }
    }
}

test "variance: values of ordinary magnitudes take no memory, and wherever the room ends the result is the same" {
    const t = std.testing;
    const a = t.allocator;
    const largest = 2 - 0x1p-52; // all bits set
    // Whether the squares of two values have room together.
    for ([_]struct { bool, [2]f64 }{
        .{ true, .{ 0.01, 1e9 } },
        .{ true, .{ largest, largest * 0x1p43 } },
        .{ true, .{ -largest * 0x1p-1022, 0x1p-979 } },
        .{ true, .{ 0x1p-1074, largest * 0x1p-979 } },
        .{ true, .{ largest * 0x1p1023, -0x1p980 } },
        .{ false, .{ 1, 0x1p44 } },
        .{ false, .{ 0x1p-1074, 0x1p-978 } },
        .{ false, .{ largest * 0x1p1023, 0x1p979 } },
    }) |case| for ([_]bool{ false, true }) |turned| {
        const fits, const values = case;
        const x = values[@intFromBool(turned)];
        const y = values[@intFromBool(!turned)];
        errdefer std.debug.print("{x} and {x}\n", .{ x, y });
        var one: Accumulator = .{};
        defer one.deinit(a);
        var other: Accumulator = .{};
        defer other.deinit(a);
        const room = if (fits) t.failing_allocator else a;
        try one.addAll(room, &.{ 0, x, y });
        try other.addAll(room, &.{ y, -0.0 });
        try t.expectEqual(fits, one.extraBytes() == 0);
        inline for (std.enums.values(Kind)) |kind| {
            try t.expectEqual(runWideOnly(&.{ 0, x, y }, kind), one.answer(kind));
        }
        // Two of the larger square may be too much, and a second one of the smaller never is.
        try one.merge(a, &other);
        inline for (std.enums.values(Kind)) |kind| {
            try t.expectEqual(runWideOnly(&.{ 0, x, y, y, 0 }, kind), one.answer(kind));
        }
    };

    // Twice as many each time, until the sums don't fit any more.
    var prng: std.Random.DefaultPrng = .init(9);
    const r = prng.random();
    for ([_]u6{ 0, 10, 20, 33, 43 }) |apart| {
        var some: Accumulator = .{};
        defer some.deinit(a);
        var wide: Accumulator = .{};
        defer wide.deinit(a);
        _ = try wide.widened(a);
        for (0..64) |i| {
            const up = if (i == 0) 0 else if (i == 1) apart else r.uintAtMost(u6, apart);
            const size = (1 + r.float(f64)) * @as(f64, @floatFromInt(@as(u64, 1) << up));
            const x = if (r.boolean()) size else -size;
            try some.add(a, x);
            try wide.add(a, x);
        }
        while (some.n < 1 << 62) {
            // What the one says of itself is what another program gets.
            var out: wire.Out = .{ .a = a };
            defer out.bytes.deinit(a);
            try some.sendApart(&out);
            var arena: std.heap.ArenaAllocator = .init(a);
            defer arena.deinit();
            var in: wire.In = .{ .left = out.bytes.items, .brief = arena.allocator(), .share = 0 };
            const same: Accumulator = try .received(some.sent(), &in);
            try some.merge(a, &same);
            const half = wide.widePtr().*;
            wide.widePtr().mergeWide(&half);
            wide.n *= 2;
            inline for (std.enums.values(Kind)) |kind| try t.expectEqual(wide.answer(kind), some.answer(kind));
        }
        try t.expectEqual(apart > 12, some.extraBytes() > 0);
    }
    var nowhere: wire.In = .{ .left = &.{}, .brief = t.failing_allocator, .share = 0 };
    for ([_][7]u64{
        .{ 1, 6, 0, 8, 0, 0, 0 },
        .{ 2, 0, 0, 1, 0, 0, 2046 },
        .{ 2, 0, 0, 0, 0, 0, 5 },
        .{ 2, 0, 0, 1, 0, 0, 3 << 32 },
    }) |words| {
        try t.expectError(error.DamagedGroups, Accumulator.received(words, &nowhere));
    }
}

test "variance: OOM during widen add and merge preserves state and const donor" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var dst: Accumulator = .{};
            defer dst.deinit(a);
            try dst.add(a, 1e10);
            try dst.add(a, 1e-10); // widens dst

            var donor: Accumulator = .{};
            defer donor.deinit(a);
            try donor.add(a, 1e200);
            try donor.add(a, 2.0); // widens donor

            try dst.merge(a, &donor);
            const all = [_]f64{ 1e10, 1e-10, 1e200, 2.0 };
            try std.testing.expectEqual(runWideOnly(&all, .var_pop), dst.answer(.var_pop));
            try std.testing.expectEqual(@as(?f64, runWideOnly(&.{ 1e200, 2.0 }, .var_pop)), donor.answer(.var_pop));

            // Also widen by merging two that are too far apart.
            var f1: Accumulator = .{};
            defer f1.deinit(a);
            var f2: Accumulator = .{};
            defer f2.deinit(a);
            try f1.add(a, 4.0);
            try f2.add(a, 0x1p60);
            try f1.merge(a, &f2);
            try std.testing.expectEqual(runWideOnly(&.{ 4.0, 0x1p60 }, .var_pop), f1.answer(.var_pop));
            try std.testing.expect(f1.extraBytes() > 0);
            try std.testing.expectEqual(@as(?f64, 0.0), f2.answer(.var_pop));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
