//! Exact, order-independent variance and standard deviation (`var_samp`, `var_pop`, `stddev_samp`, `stddev_pop`).
//!
//! Accumulates exact `n`, `S1 = sum(x)`, and `S2 = sum(x^2)` across all finite binary64 inputs, forms the non-negative
//! numerator `n * S2 - S1^2` before rounding either sum, divides by `n^2` or `n * (n - 1)`, and rounds once to the
//! nearest-even double (with exact single-rounded square root for `stddev_*`). Because addition and multiplication are
//! commutative and associative, every worker split and merge order produces identical bits.
//!
//! Inputs sharing the anchor's binary64 exponent stay in a 56-byte inline `fast` state using shifted integer offsets
//! `d1 = sum(m_i - m_0)` and `d2 = sum((m_i - m_0)^2)`. Any input with another exponent (or overflowing the inline
//! range) widens lazily to a lease-owned `Wide` superaccumulator spanning the full binary64 range (`2^-1074 .. 2^1023`,
//! with `S2` in units of `2^-2148`).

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

    fn addFast(w: *Wide, n: u64, anchor: f64, d1: i128, d2: u128) void {
        const da = decompose(anchor);
        std.debug.assert(da.frac != 0);
        const fa: i256 = if (da.negative) -@as(i256, da.frac) else @as(i256, da.frac);
        const m1: i256 = @as(i256, n) * fa + @as(i256, d1);
        if (m1 != 0) addS1(&w.s1, @as(u128, @intCast(@abs(m1))), da.shift, m1 < 0);
        const fa_sq: u256 = @as(u256, da.frac) * @as(u256, da.frac);
        const n_fa_sq: i256 = @intCast(@as(u256, n) * fa_sq);
        const m2_signed: i256 = n_fa_sq + 2 * fa * @as(i256, d1) + @as(i256, @intCast(d2));
        std.debug.assert(m2_signed >= 0);
        const m2: u256 = @intCast(m2_signed);
        if (m2 != 0) addS2(&w.s2, m2, 2 * da.shift);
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
    d1: i128 align(8) = 0,
    d2: u128 align(8) = 0,
    /// Anchor binary64 bits when `.fast`, or `*Wide` pointer when `.wide`.
    payload: u64 = 0,
    tag: Tag = .empty,

    const Tag = enum(u64) {
        empty,
        zero_only,
        fast,
        wide,
        nonfinite,
    };

    /// Keep `fast` deltas well inside `i256` / `u256` for `addFast` and `answer` (Cauchy-Schwarz: `d1^2 <= n * d2`).
    const max_fast_n: u64 = (@as(u64, 1) << 60);
    const max_fast_d1: i128 = (@as(i128, 1) << 94);
    const max_fast_d2: u128 = (@as(u128, 1) << 120);

    comptime {
        std.debug.assert(@alignOf(Accumulator) <= @alignOf(u64) and @sizeOf(Accumulator) % @sizeOf(u64) == 0);
    }

    pub fn deinit(acc: *Accumulator, a: Allocator) void {
        if (acc.tag == .wide) a.destroy(acc.widePtr());
        acc.* = .{};
    }

    pub fn extraBytes(acc: *const Accumulator) usize {
        return if (acc.tag == .wide) @sizeOf(Wide) else 0;
    }

    pub fn add(acc: *Accumulator, a: Allocator, x: f64) !void {
        if (!std.math.isFinite(x)) {
            if (acc.tag == .wide) a.destroy(acc.widePtr());
            acc.n += 1;
            acc.d1 = 0;
            acc.d2 = 0;
            acc.payload = 0;
            acc.tag = .nonfinite;
            return;
        }
        switch (acc.tag) {
            .nonfinite => {
                acc.n += 1;
            },
            .empty => {
                acc.n = 1;
                if (x == 0) {
                    acc.tag = .zero_only;
                } else {
                    acc.payload = @bitCast(x);
                    acc.d1 = 0;
                    acc.d2 = 0;
                    acc.tag = .fast;
                }
            },
            .zero_only => {
                if (x == 0) {
                    acc.n += 1;
                    return;
                }
                const dx = decompose(x);
                const fa: i128 = if (dx.negative) -@as(i128, dx.frac) else @as(i128, dx.frac);
                const next_n = acc.n + 1;
                const neg_fa = -fa;
                const d1_opt = std.math.mul(i128, @as(i128, acc.n), neg_fa) catch null;
                const sq_u128: u128 = @as(u128, dx.frac) * @as(u128, dx.frac);
                const d2_opt = std.math.mul(u128, @as(u128, acc.n), sq_u128) catch null;
                if (next_n <= max_fast_n and d1_opt != null and d2_opt != null and
                    @abs(d1_opt.?) <= max_fast_d1 and d2_opt.? <= max_fast_d2)
                {
                    acc.n = next_n;
                    acc.payload = @bitCast(x);
                    acc.d1 = d1_opt.?;
                    acc.d2 = d2_opt.?;
                    acc.tag = .fast;
                    return;
                }
                const wide = try a.create(Wide);
                wide.* = .{};
                wide.add(x);
                acc.n = next_n;
                acc.d1 = 0;
                acc.d2 = 0;
                acc.payload = @intFromPtr(wide);
                acc.tag = .wide;
            },
            .fast => {
                if (acc.tryAddFast(x)) return;
                try acc.widen(a);
                acc.n += 1;
                acc.widePtr().add(x);
            },
            .wide => {
                acc.n += 1;
                acc.widePtr().add(x);
            },
        }
    }

    pub fn addAll(acc: *Accumulator, a: Allocator, values: []const f64) !void {
        for (values) |x| try acc.add(a, x);
    }

    pub fn merge(acc: *Accumulator, a: Allocator, more: *const Accumulator) !void {
        if (more.n == 0) return;
        if (more.tag == .nonfinite or acc.tag == .nonfinite) {
            if (acc.tag == .wide) a.destroy(acc.widePtr());
            acc.n += more.n;
            acc.d1 = 0;
            acc.d2 = 0;
            acc.payload = 0;
            acc.tag = .nonfinite;
            return;
        }
        if (acc.n == 0) {
            if (more.tag == .wide) {
                const wide = try a.create(Wide);
                wide.* = more.widePtr().*;
                acc.* = .{ .n = more.n, .payload = @intFromPtr(wide), .tag = .wide };
            } else {
                acc.* = more.*;
            }
            return;
        }
        if (more.tag == .zero_only) {
            if (acc.tag == .zero_only or acc.tag == .wide) {
                acc.n += more.n;
                return;
            }
            // `.fast` with `more.n` zeros: shift `d1` and `d2` by `-anchor` per zero.
            const anchor: f64 = @bitCast(acc.payload);
            const da = decompose(anchor);
            const fa: i128 = if (da.negative) -@as(i128, da.frac) else @as(i128, da.frac);
            const next_n = std.math.add(u64, acc.n, more.n) catch return acc.mergeViaWide(a, more);
            const add_d1 = std.math.mul(i128, @as(i128, more.n), -fa) catch return acc.mergeViaWide(a, more);
            const next_d1 = std.math.add(i128, acc.d1, add_d1) catch return acc.mergeViaWide(a, more);
            const sq: u128 = @as(u128, da.frac) * @as(u128, da.frac);
            const add_d2 = std.math.mul(u128, @as(u128, more.n), sq) catch return acc.mergeViaWide(a, more);
            const next_d2 = std.math.add(u128, acc.d2, add_d2) catch return acc.mergeViaWide(a, more);
            if (next_n <= max_fast_n and @abs(next_d1) <= max_fast_d1 and next_d2 <= max_fast_d2) {
                acc.n = next_n;
                acc.d1 = next_d1;
                acc.d2 = next_d2;
                return;
            }
            return acc.mergeViaWide(a, more);
        }
        if (acc.tag == .fast and more.tag == .fast) {
            const a_anchor: f64 = @bitCast(acc.payload);
            const m_anchor: f64 = @bitCast(more.payload);
            const da = decompose(a_anchor);
            const dm = decompose(m_anchor);
            if (da.shift == dm.shift) {
                const fa: i128 = if (da.negative) -@as(i128, da.frac) else @as(i128, da.frac);
                const fm: i128 = if (dm.negative) -@as(i128, dm.frac) else @as(i128, dm.frac);
                const delta: i128 = fm - fa;
                const next_n = std.math.add(u64, acc.n, more.n) catch return acc.mergeViaWide(a, more);
                const shift_d1 = std.math.mul(i128, @as(i128, more.n), delta) catch return acc.mergeViaWide(a, more);
                const mid_d1 = std.math.add(i128, more.d1, shift_d1) catch return acc.mergeViaWide(a, more);
                const next_d1 = std.math.add(i128, acc.d1, mid_d1) catch return acc.mergeViaWide(a, more);
                const two_d_d1 = std.math.mul(i128, 2 * delta, more.d1) catch return acc.mergeViaWide(a, more);
                const delta_abs: u128 = @intCast(@abs(delta));
                const delta_sq = std.math.mul(u128, delta_abs, delta_abs) catch return acc.mergeViaWide(a, more);
                const n_delta_sq = std.math.mul(u128, @as(u128, more.n), delta_sq) catch return acc.mergeViaWide(a, more);
                const term2: i256 = @as(i256, @intCast(more.d2)) + @as(i256, two_d_d1) + @as(i256, @intCast(n_delta_sq));
                if (term2 >= 0 and term2 <= max_fast_d2) {
                    const next_d2 = std.math.add(u128, acc.d2, @as(u128, @intCast(term2))) catch return acc.mergeViaWide(a, more);
                    if (next_n <= max_fast_n and @abs(next_d1) <= max_fast_d1 and next_d2 <= max_fast_d2) {
                        acc.n = next_n;
                        acc.d1 = next_d1;
                        acc.d2 = next_d2;
                        return;
                    }
                }
            }
        }
        return acc.mergeViaWide(a, more);
    }

    pub const sent_words = 7;
    /// All of it. If it is in a `Wide`, that follows after the block.
    pub fn sent(acc: *const Accumulator) [sent_words]u64 {
        const d1 = wire.zigzag(i128, acc.d1);
        const payload = if (acc.tag == .wide) 0 else acc.payload;
        return .{ acc.n, @truncate(d1), @truncate(d1 >> 64), @truncate(acc.d2), @truncate(acc.d2 >> 64), payload, @backingInt(acc.tag) };
    }
    pub fn sendApart(acc: *const Accumulator, out: *wire.Out) !void {
        if (acc.tag != .wide) return;
        for (acc.widePtr().s1) |word| try out.word(word);
        for (acc.widePtr().s2) |word| try out.word(word);
    }
    pub fn received(words: [sent_words]u64, in: *wire.In) !Accumulator {
        var acc: Accumulator = .{
            .n = words[0],
            .d1 = wire.unzigzag(i128, @as(u128, words[2]) << 64 | words[1]),
            .d2 = @as(u128, words[4]) << 64 | words[3],
            .payload = words[5],
            .tag = std.enums.fromInt(Tag, words[6]) orelse return error.DamagedGroups,
        };
        if (acc.tag != .wide) return acc;
        const wide = try in.brief.create(Wide);
        for (&wide.s1) |*word| word.* = try in.word();
        for (&wide.s2) |*word| word.* = try in.word();
        acc.payload = @intFromPtr(wide);
        return acc;
    }

    pub fn answer(acc: Accumulator, kind: Kind) ?f64 {
        if (acc.n == 0) return null;
        const is_sample = kind == .var_samp or kind == .stddev_samp;
        if (acc.n == 1) return if (is_sample) null else 0.0;
        if (acc.tag == .nonfinite) return std.math.nan(f64);
        if (acc.tag == .zero_only) return 0.0;
        const is_sqrt = kind == .stddev_samp or kind == .stddev_pop;
        const n128: u128 = acc.n;
        const denom: u128 = if (is_sample) n128 * (n128 - 1) else n128 * n128;
        if (acc.tag == .fast) {
            const anchor: f64 = @bitCast(acc.payload);
            const da = decompose(anchor);
            const n_d2: u256 = @as(u256, acc.n) * @as(u256, acc.d2);
            const d1_abs: u256 = @intCast(@abs(acc.d1));
            const d1_sq: u256 = d1_abs * d1_abs;
            std.debug.assert(n_d2 >= d1_sq);
            const num_u256: u256 = n_d2 - d1_sq;
            const words = [4]u64{
                @truncate(num_u256),
                @truncate(num_u256 >> 64),
                @truncate(num_u256 >> 128),
                @truncate(num_u256 >> 192),
            };
            const exp2: i32 = 2 * (@as(i32, @intCast(da.shift)) - 1074);
            return finalizeWords(&words, exp2, denom, is_sqrt);
        }
        const num = acc.widePtr().exactNumerator(acc.n);
        return finalizeWords(&num, -2148, denom, is_sqrt);
    }

    fn tryAddFast(acc: *Accumulator, x: f64) bool {
        if (acc.n >= max_fast_n) return false;
        const anchor: f64 = @bitCast(acc.payload);
        const da = decompose(anchor);
        const fa: i128 = if (da.negative) -@as(i128, da.frac) else @as(i128, da.frac);
        const dx: i128 = if (x == 0) -fa else blk: {
            const xv = decompose(x);
            if (xv.shift != da.shift) return false;
            const fx: i128 = if (xv.negative) -@as(i128, xv.frac) else @as(i128, xv.frac);
            break :blk fx - fa;
        };
        const dx_abs: u128 = @intCast(@abs(dx));
        const dx_sq: u128 = dx_abs * dx_abs;
        const next_d1 = std.math.add(i128, acc.d1, dx) catch return false;
        const next_d2 = std.math.add(u128, acc.d2, dx_sq) catch return false;
        if (@abs(next_d1) > max_fast_d1 or next_d2 > max_fast_d2) return false;
        acc.n += 1;
        acc.d1 = next_d1;
        acc.d2 = next_d2;
        return true;
    }

    fn widen(acc: *Accumulator, a: Allocator) !void {
        if (acc.tag == .wide) return;
        const wide = try a.create(Wide);
        wide.* = .{};
        if (acc.tag == .fast) {
            wide.addFast(acc.n, @bitCast(acc.payload), acc.d1, acc.d2);
        }
        acc.d1 = 0;
        acc.d2 = 0;
        acc.payload = @intFromPtr(wide);
        acc.tag = .wide;
    }

    fn mergeViaWide(acc: *Accumulator, a: Allocator, more: *const Accumulator) !void {
        // Allocate and populate before mutating `acc` so OOM leaves both `acc` and `more` unchanged.
        if (acc.tag == .wide) {
            const dst = acc.widePtr();
            switch (more.tag) {
                .empty, .zero_only => {},
                .fast => dst.addFast(more.n, @bitCast(more.payload), more.d1, more.d2),
                .wide => dst.mergeWide(more.widePtr()),
                .nonfinite => unreachable,
            }
            acc.n += more.n;
            return;
        }
        const wide = try a.create(Wide);
        wide.* = .{};
        if (acc.tag == .fast) wide.addFast(acc.n, @bitCast(acc.payload), acc.d1, acc.d2);
        switch (more.tag) {
            .empty, .zero_only => {},
            .fast => wide.addFast(more.n, @bitCast(more.payload), more.d1, more.d2),
            .wide => wide.mergeWide(more.widePtr()),
            .nonfinite => unreachable,
        }
        acc.n += more.n;
        acc.d1 = 0;
        acc.d2 = 0;
        acc.payload = @intFromPtr(wide);
        acc.tag = .wide;
    }

    inline fn widePtr(acc: *const Accumulator) *Wide {
        return @ptrFromInt(@as(usize, @intCast(acc.payload)));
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
    // `mag` is at most ~182 bits (from `addFast`) and `bit_shift` is even in 0..62, so shifted value is < 2^244.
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
    const d256: u256 = denom;
    return .{
        .q = @intCast(num / d256),
        .rem = (num % d256 != 0) or low_sticky,
    };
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
    var q: u64 = @intCast(std.math.sqrt(div.q >> 2));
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

test "variance: Astra edge cases, extreme scales, subnormals, ties, and singletons" {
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

test "variance: OOM during widen add and merge preserves state and const donor" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var dst: Accumulator = .{};
            defer dst.deinit(a);
            try dst.add(a, 1e10);
            try dst.add(a, 1.0); // widens dst

            var donor: Accumulator = .{};
            defer donor.deinit(a);
            try donor.add(a, 1e200);
            try donor.add(a, 2.0); // widens donor

            try dst.merge(a, &donor);
            try std.testing.expectEqual(@as(?f64, runWideOnly(&.{ 1e10, 1.0, 1e200, 2.0 }, .var_pop)), dst.answer(.var_pop));
            try std.testing.expectEqual(@as(?f64, runWideOnly(&.{ 1e200, 2.0 }, .var_pop)), donor.answer(.var_pop));

            // Also widen via merging two fast states with different exponents.
            var f1: Accumulator = .{};
            defer f1.deinit(a);
            var f2: Accumulator = .{};
            defer f2.deinit(a);
            try f1.add(a, 4.0);
            try f2.add(a, 16.0);
            try f1.merge(a, &f2);
            try std.testing.expectEqual(@as(?f64, 36.0), f1.answer(.var_pop));
            try std.testing.expectEqual(@as(?f64, 0.0), f2.answer(.var_pop));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
