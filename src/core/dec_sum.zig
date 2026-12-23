//! Exact 192-bit decimal accumulator (`DecSum`), 38-digit fit check, and single-rounded `meanOf`.
//!
//! Shared between the existing aggregate path (`core/expr/aggregate/types.zig`) and the spine
//! (`spine/work/groups.zig`) with zero dependencies beyond `std`.
const std = @import("std");

pub const max_precision: u8 = 38;

const pow10_table: [max_precision + 1]i128 = blk: {
    @setEvalBranchQuota(200);
    var arr: [max_precision + 1]i128 = undefined;
    var v: i128 = 1;
    for (0..arr.len) |i| {
        arr[i] = v;
        if (i + 1 < arr.len) v *= 10;
    }
    break :blk arr;
};

/// 10^n for n in 0..38, exactly.
pub fn pow10(n: u8) i128 {
    std.debug.assert(n <= max_precision);
    return pow10_table[n];
}

/// An exact DECIMAL sum. Wide enough that no run of i128 values can overflow it before 2^64 of them, so only the
/// final sum has to fit 38 digits — as in Trino, a sum may pass through larger values and come back.
pub const DecSum = struct {
    /// A 192-bit two's-complement sum split in two, so the state is 32 bytes like the other accumulators': no run of
    /// fewer than 2^64 values under 2^127 reaches 2^191.
    lo: u128 = 0,
    hi: i64 = 0,
    n: u64 = 0,

    pub fn get(self: DecSum) i192 {
        return (@as(i192, self.hi) << 128) | self.lo;
    }

    pub fn add(self: *DecSum, v: i192, n: u64) void {
        const sum = self.get() + v;
        self.lo = @truncate(@as(u192, @bitCast(sum)));
        self.hi = @intCast(sum >> 128);
        self.n += n;
    }

    /// The exact sum at any width (up to 192 bits), null over no values: what an avg reports beside its mean.
    pub fn wide(self: DecSum) ?i192 {
        return if (self.n == 0) null else self.get();
    }

    /// The sum as a 38-digit DECIMAL: null over no values, an error past 38 digits rather than a wrapped value.
    pub fn result(self: DecSum) error{DecimalOverflow}!?i128 {
        if (self.n == 0) return null;
        return try fit38(self.get());
    }

    /// The mean at `shift` more digits of scale (at most 4), rounded half away from zero: `meanOf` of the sum.
    pub fn meanAt(self: DecSum, shift: u8) error{DecimalOverflow}!?i128 {
        if (self.n == 0) return null;
        return try meanOf(self.get(), self.n, shift);
    }
};

/// `sum / n` at `shift` more digits of scale than the sum's (at most 4), rounded once, half away from zero, for `n > 0`
/// values. |sum| * 10^shift can pass 192 bits, so it divides the whole quotient first: the remainder is under 2^64, its
/// shifted double under 2^79. The one finalization every avg shares: the aggregate, its avg_state pair, an expression
/// over either, and a window frame.
pub fn meanOf(sum: i192, n: u64, shift: u8) error{DecimalOverflow}!i128 {
    std.debug.assert(shift <= 4 and n > 0);
    // A sum under 2^64 rounds the same in u128, without the software 192-bit divide.
    if (@abs(sum) <= std.math.maxInt(u64)) {
        const abs: u128 = @intCast(@abs(sum));
        const scale: u128 = @intCast(pow10(shift));
        const q = abs / n;
        const r = abs % n;
        const x: i128 = @intCast(q * scale + (2 * r * scale + n) / (2 * @as(u128, n)));
        return try fit38(if (sum < 0) -x else x);
    }
    return meanWide(sum, n, shift);
}

pub fn meanWide(sum: i192, n: u64, shift: u8) error{DecimalOverflow}!i128 {
    const d: u192 = n;
    const q = @abs(sum) / d;
    const r: u128 = @intCast(@abs(sum) % d);
    const scale: u128 = @intCast(pow10(shift));
    const frac = (2 * r * scale + n) / (2 * @as(u128, n));
    const whole = std.math.mul(u192, q, scale) catch return error.DecimalOverflow;
    const m = std.math.add(u192, whole, frac) catch return error.DecimalOverflow;
    const x = std.math.cast(i192, m) orelse return error.DecimalOverflow;
    return try fit38(if (sum < 0) -x else x);
}

pub fn fit38(v: i192) error{DecimalOverflow}!i128 {
    const bound: i192 = pow10(max_precision);
    if (v >= bound or v <= -bound) return error.DecimalOverflow;
    return @intCast(v);
}

/// Encode `v` as 24 signed two's-complement little-endian bytes (portable wire form, no native memory layout leak).
pub fn writeI192Le(out: *[24]u8, v: i192) void {
    const u: u192 = @bitCast(v);
    std.mem.writeInt(u64, out[0..8], @truncate(u), .little);
    std.mem.writeInt(u64, out[8..16], @truncate(u >> 64), .little);
    std.mem.writeInt(u64, out[16..24], @truncate(u >> 128), .little);
}

/// Decode 24 signed two's-complement little-endian bytes into `i192`.
pub fn readI192Le(bytes: []const u8) error{SchemaMismatch}!i192 {
    if (bytes.len != 24) return error.SchemaMismatch;
    const w0: u192 = std.mem.readInt(u64, bytes[0..8], .little);
    const w1: u192 = std.mem.readInt(u64, bytes[8..16], .little);
    const w2: u192 = std.mem.readInt(u64, bytes[16..24], .little);
    return @bitCast(w0 | (w1 << 64) | (w2 << 128));
}

test "DecSum: intermediate past i128 recovers on SUM and AVG" {
    const t = std.testing;
    const m: i128 = 9 * pow10(37); // 9e37, fits DECIMAL(38, 0)
    var s: DecSum = .{};
    s.add(m, 1);
    s.add(m, 1); // 1.8e38 > maxInt(i128)
    try t.expectError(error.DecimalOverflow, s.result());
    try t.expectEqual(@as(?i128, m), try s.meanAt(0));
    s.add(-m, 1); // back to 9e37
    try t.expectEqual(@as(?i128, m), try s.result());

    // (-1, 0) at precision 38 (shift = 0): -0.5 rounds half away from zero to -1.
    var neg: DecSum = .{};
    neg.add(-1, 1);
    neg.add(0, 1);
    try t.expectEqual(@as(?i128, -1), try neg.meanAt(0));
}

test "DecSum: writeI192Le and readI192Le round-trip portably including 39-digit values" {
    const t = std.testing;
    const big: i192 = 309_999_999_999_999_999_999_999_999_999_999_999_999;
    const values = [_]i192{
        0,
        1,
        -1,
        std.math.minInt(i128),
        std.math.maxInt(i128),
        big,
        -big,
        std.math.minInt(i192),
        std.math.maxInt(i192),
    };
    var buf: [24]u8 = undefined;
    for (values) |v| {
        writeI192Le(&buf, v);
        try t.expectEqual(v, try readI192Le(&buf));
    }
    writeI192Le(&buf, -1);
    const all_ff: [24]u8 = @splat(0xff);
    try t.expectEqualSlices(u8, &all_ff, &buf);
    writeI192Le(&buf, 0x01020304);
    try t.expectEqualSlices(u8, &.{ 0x04, 0x03, 0x02, 0x01 }, buf[0..4]);
    const zeros: [20]u8 = @splat(0);
    try t.expectEqualSlices(u8, &zeros, buf[4..24]);
    try t.expectError(error.SchemaMismatch, readI192Le(buf[0..23]));
    try t.expectError(error.SchemaMismatch, readI192Le(&.{}));
}
