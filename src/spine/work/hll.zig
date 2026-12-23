//! `approx_count_distinct`: DuckDB 2.0's HyperLogLog, register for register, matching `core/expr/aggregate/hll.zig`.
//! 2^10 one-byte registers; a row's hash picks a register with its low 10 bits and the register keeps the largest
//! position of the first set bit in the remaining 54 bits (Ertl algorithm 1, estimator algorithm 6). Merging two
//! sketches is the per-register maximum, so the estimate is identical for every row order and worker count.
const std = @import("std");

pub const precision = 10;
pub const registers = 1 << precision;
/// Hash bits left for the position of the first set bit.
const q = 64 - precision;
const alpha = 0.721347520444481703680;

/// How DuckDB hashes a column's values by logical type (not physical lane): INT32 -1 and BIGINT -1 share lane `.int`
/// but hash as `.w32` vs `.w64`. A millisecond timestamp is widened to microseconds (×1000) except the two `±maxInt(i64)`
/// infinite sentinels.
pub const Kind = enum { boolean, w32, w64, u64, ts_ms, w128, f32, f64, bytes };

/// DuckDB's `MurmurHash64` (hash.hpp), the finalizer of every value hash below.
pub inline fn murmur64(v: u64) u64 {
    var x = v;
    x ^= x >> 32;
    x *%= 0xd6e8feb86659fd93;
    x ^= x >> 32;
    x *%= 0xd6e8feb86659fd93;
    x ^= x >> 32;
    return x;
}

/// DuckDB's string hash (`Hash(string_t)`): eight-byte little-endian blocks folded in, then the tail zero-extended.
pub fn hashBytes(bytes: []const u8) u64 {
    var h: u64 = 0xe17a1465 ^ (@as(u64, bytes.len) *% 0xc6a4a7935bd1e995);
    var i: usize = 0;
    while (i + 8 <= bytes.len) : (i += 8) {
        h ^= std.mem.readInt(u64, bytes[i..][0..8], .little);
        h *%= 0xd6e8feb86659fd93;
    }
    if (i < bytes.len) {
        var rest: [8]u8 = @splat(0);
        @memcpy(rest[0 .. bytes.len - i], bytes[i..]);
        h ^= std.mem.readInt(u64, &rest, .little);
        h *%= 0xd6e8feb86659fd93;
    }
    return murmur64(h);
}

/// Hash a `TIMESTAMP(MILLIS)` count as DuckDB's microsecond `TIMESTAMP`, keeping the two infinite sentinels as-is.
pub inline fn hashTsMs(ms: i64) error{ConversionOutOfRange}!u64 {
    if (ms == std.math.maxInt(i64) or ms == -std.math.maxInt(i64)) return murmur64(@bitCast(ms));
    const us = std.math.mul(i64, ms, 1000) catch return error.ConversionOutOfRange;
    return murmur64(@bitCast(us));
}

/// Hash one non-NULL value for any kind except `.ts_ms` (which may fail with `ConversionOutOfRange`).
pub inline fn hashInfallible(comptime kind: Kind, x: anytype) u64 {
    return switch (kind) {
        .boolean => murmur64(@intFromBool(x)),
        .w32 => murmur64(@as(u32, @truncate(@as(u64, @bitCast(x))))),
        .w64 => murmur64(@as(u64, @bitCast(x))),
        .u64 => murmur64(@as(u64, @truncate(@as(u128, @bitCast(x))))),
        .w128 => blk: {
            const u: u128 = @bitCast(x);
            break :blk murmur64(@truncate(u)) ^ murmur64(@truncate(u >> 64));
        },
        .f32 => blk: {
            var v: f32 = @floatCast(x);
            if (v == 0) v = 0 else if (std.math.isNan(v)) v = std.math.nan(f32);
            break :blk murmur64(@as(u32, @bitCast(v)));
        },
        .f64 => blk: {
            var v: f64 = x;
            if (v == 0) v = 0 else if (std.math.isNan(v)) v = std.math.nan(f64);
            break :blk murmur64(@bitCast(v));
        },
        .bytes => hashBytes(x),
        .ts_ms => @compileError("use hashTsMs for .ts_ms"),
    };
}

/// Hash one non-NULL value of `kind`.
pub inline fn hash(comptime kind: Kind, x: anytype) error{ConversionOutOfRange}!u64 {
    return if (kind == .ts_ms) hashTsMs(x) else hashInfallible(kind, x);
}

/// Algorithm 1 on a sketch of `registers` bytes.
pub inline fn insert(sketch: *[registers]u8, h: u64) void {
    const i: usize = @intCast(h & (registers - 1));
    const shifted = (h >> precision) | (@as(u64, 1) << q);
    const z: u8 = @intCast(@ctz(shifted) + 1);
    sketch[i] = @max(sketch[i], z);
}

/// Algorithm 2: the per-register maximum.
pub fn merge(dst: *[registers]u8, src: *const [registers]u8) void {
    for (dst, src) |*d, s| d.* = @max(d.*, s);
}

fn sigma(x_in: f64) f64 {
    var x = x_in;
    if (x == 1.0) return std.math.inf(f64);
    var y: f64 = 1;
    var z = x;
    while (true) {
        x *= x;
        const prev = z;
        z += x * y;
        y += y;
        if (prev == z) return z;
    }
}

fn tau(x_in: f64) f64 {
    var x = x_in;
    if (x == 0.0 or x == 1.0) return 0.0;
    var y: f64 = 1.0;
    var z = 1 - x;
    while (true) {
        x = @sqrt(x);
        const prev = z;
        y *= 0.5;
        const d = 1 - x;
        z -= d * d * y;
        if (prev == z) return z / 3;
    }
}

/// Algorithms 4 and 6: the estimate DuckDB's `Count` gives for a sketch.
pub fn count(sketch: *const [registers]u8) i64 {
    var c: [q + 2]u32 = @splat(0);
    for (sketch) |k| c[k] += 1;
    const m: f64 = registers;
    var z = m * tau((m - @as(f64, @floatFromInt(c[q]))) / m);
    var k: usize = q;
    while (k >= 1) : (k -= 1) {
        z += @floatFromInt(c[k]);
        z *= 0.5;
    }
    z += m * sigma(@as(f64, @floatFromInt(c[0])) / m);
    return @intFromFloat(@round(alpha * m * m / z));
}

test "hll: hashes match DuckDB 2.0.0" {
    const t = std.testing;
    // INT32 -1 vs BIGINT -1 share lane `.int` but hash differently; UBIGINT max hashes its low 64 bits.
    try t.expectEqual(@as(u64, 4717996019076358352), try hash(.w32, @as(i64, 1)));
    try t.expectEqual(@as(u64, 4739667815145166545), try hash(.w32, @as(i64, -1)));
    try t.expectEqual(@as(u64, 13381090676719377747), try hash(.w32, @as(i64, 255)));
    try t.expectEqual(@as(u64, 4939931809569846361), try hash(.w64, @as(i64, -1)));
    try t.expect(try hash(.w32, @as(i64, -1)) != try hash(.w64, @as(i64, -1)));
    try t.expectEqual(@as(u64, 6774767090898797280), try hash(.w64, @as(i64, -5)));
    try t.expectEqual(@as(u64, 4939931809569846361), try hash(.u64, @as(i128, std.math.maxInt(u64))));

    // TIMESTAMP(MS): scaled to microseconds, infinite sentinels preserved, overflow reported.
    try t.expectEqual(murmur64(5000), try hash(.ts_ms, @as(i64, 5)));
    try t.expectEqual(murmur64(@bitCast(@as(i64, -3000))), try hash(.ts_ms, @as(i64, -3)));
    try t.expectError(error.ConversionOutOfRange, hash(.ts_ms, @as(i64, std.math.maxInt(i64) / 1000 + 1)));
    try t.expectError(error.ConversionOutOfRange, hash(.ts_ms, @as(i64, std.math.minInt(i64) / 1000 - 1)));
    try t.expectEqual(murmur64(@bitCast(@as(i64, std.math.maxInt(i64)))), try hash(.ts_ms, @as(i64, std.math.maxInt(i64))));
    try t.expectEqual(murmur64(@bitCast(@as(i64, -std.math.maxInt(i64)))), try hash(.ts_ms, @as(i64, -std.math.maxInt(i64))));

    // HUGEINT (DECIMAL > 18 digits, INT96, INT128).
    try t.expectEqual(@as(u64, 14671742139295629465), try hash(.w128, @as(i128, 123456789012345678901234567890)));
    try t.expectEqual(@as(u64, 7369585739780452761), try hash(.w128, @as(i128, -3)));
    try t.expectEqual(@as(u64, 8365155709346026511), try hash(.w128, @as(i128, -12345)));

    // Floats normalize -0.0 to +0.0 and any NaN to quiet NaN.
    try t.expectEqual(@as(u64, 1706605666616485939), try hash(.f64, @as(f64, 1.5)));
    try t.expectEqual(@as(u64, 0), try hash(.f64, @as(f64, 0.0)));
    try t.expectEqual(@as(u64, 0), try hash(.f64, @as(f64, -0.0)));
    try t.expectEqual(@as(u64, 9170934016072976158), try hash(.f64, std.math.nan(f64)));
    try t.expectEqual(@as(u64, 9170934016072976158), try hash(.f64, @as(f64, @bitCast(@as(u64, 0xFFF8000000001234)))));
    try t.expectEqual(@as(u64, 877323241837685928), try hash(.f32, @as(f64, 1.5)));
    try t.expectEqual(@as(u64, 0), try hash(.f32, @as(f64, -0.0)));

    // Booleans and byte slices across block boundaries.
    try t.expectEqual(@as(u64, 4717996019076358352), try hash(.boolean, true));
    try t.expectEqual(@as(u64, 0), try hash(.boolean, false));
    try t.expectEqual(@as(u64, 5104928228550385088), try hash(.bytes, ""));
    try t.expectEqual(@as(u64, 12561829011207016135), try hash(.bytes, "a"));
    try t.expectEqual(@as(u64, 8628213525773890682), try hash(.bytes, "hello"));
    try t.expectEqual(@as(u64, 10586210142991718607), try hash(.bytes, "abcdefgh"));
    try t.expectEqual(@as(u64, 5942002808662391075), try hash(.bytes, "abcdefghijkl"));
    try t.expectEqual(@as(u64, 282108676135603331), try hash(.bytes, "abcdefghijklmnop"));
    try t.expectEqual(@as(u64, 245041878005366112), try hash(.bytes, "a long string of more than twelve bytes"));
}

test "hll: sketch estimates and merge match DuckDB 2.0.0" {
    const t = std.testing;
    var sketch: [registers]u8 = @splat(0);
    try t.expectEqual(@as(i64, 0), count(&sketch));
    const want = [_]struct { n: u64, est: i64 }{
        .{ .n = 1, .est = 1 },
        .{ .n = 10, .est = 10 },
        .{ .n = 1000, .est = 978 },
        .{ .n = 100000, .est = 99467 },
    };
    var n: u64 = 0;
    for (want) |w| {
        while (n < w.n) : (n += 1) insert(&sketch, murmur64(n));
        try t.expectEqual(w.est, count(&sketch));
    }
    var lo: [registers]u8 = @splat(0);
    var hi: [registers]u8 = @splat(0);
    var whole: [registers]u8 = @splat(0);
    for (0..5000) |i| insert(&lo, murmur64(i));
    for (5000..10000) |i| insert(&hi, murmur64(i));
    for (0..10000) |i| insert(&whole, murmur64(i));
    var lo_copy = lo;
    merge(&lo, &hi);
    merge(&hi, &lo_copy);
    try t.expectEqualSlices(u8, &whole, &lo);
    try t.expectEqualSlices(u8, &whole, &hi);
}
