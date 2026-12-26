//! Range predicates over Parquet statistics: whether a chunk or page whose bounds are `[min, max]` could hold, or
//! must hold only, values satisfying `value op needle`.
//!
//! Bounds arrive as Parquet bytes; the needle arrives typed, as the filter parser built it.
//!   - INT32/INT64/FLOAT/DOUBLE: decode the bounds with `readFixedLE` and compare numerically. Raw little-endian
//!     byte order does not match numeric order for multi-byte values.
//!   - BYTE_ARRAY/FIXED_LEN_BYTE_ARRAY: compare lexicographically.
//!   - FLOAT/DOUBLE bounds containing NaN are unusable. Ordered comparisons with NaN are false, which callers would
//!     otherwise interpret as permission to prune the page.
//!   - FLOAT/DOUBLE bounds leave NaN out, and in the total order filters compare in (`ast.floatOp`) a NaN row passes
//!     `!=`, `>` and `>=` a number. Only a chunk known to hold no NaN prunes on those.

const std = @import("std");
const ast = @import("ast.zig");

pub fn rangeIntersectsValues(comptime T: type, op: ast.Operator, min_v: T, max_v: T, needle: T, nan_free: bool) bool {
    if (comptime @typeInfo(T) == .float) {
        // Real files sometimes contain NaN statistics despite the spec.
        // Unordered bounds cannot safely prove that a page misses the filter.
        if (std.math.isNan(min_v) or std.math.isNan(max_v)) return true;
        // A NaN row the bounds leave out may pass where no number in them does.
        if (!nan_free and ast.floatOp(op, T, std.math.nan(T), needle)) return true;
        // Every number lies below NaN: it passes `<`, `<=` and `!=` NaN, and no other comparison with it.
        if (std.math.isNan(needle)) return switch (op) {
            .Lt, .LtEq, .NotEq => true,
            .Eq, .Gt, .GtEq => false,
        };
    }
    return rangeOverlapsValue(T, op, min_v, max_v, needle);
}

/// True iff every value in `[min, max]` satisfies `value op needle`: the positive assertion behind `.always_match`.
pub fn rangeAlwaysMatches(comptime T: type, op: ast.Operator, min: []const u8, max: []const u8, needle: T) bool {
    // FLOAT/DOUBLE: a positive assertion from min/max is UNSAFE. NaNs may be excluded from (legacy) bounds, so
    // [min,max] can look like it covers every value while NaN rows silently fail the predicate.
    if (comptime @typeInfo(T) == .float) return false;
    const min_v = readFixedLE(T, min) orelse return false;
    const max_v = readFixedLE(T, max) orelse return false;
    if (min_v > max_v) return false; // corrupt stats
    return switch (op) {
        .Eq => min_v == max_v and min_v == needle,
        .NotEq => needle < min_v or needle > max_v,
        .Lt => max_v < needle,
        .LtEq => max_v <= needle,
        .Gt => min_v > needle,
        .GtEq => min_v >= needle,
    };
}

pub fn readFloat16LE(bytes: []const u8) ?f64 {
    if (bytes.len != 2) return null;
    return @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, bytes[0..2], .little))));
}

pub fn readFixedLE(comptime T: type, bytes: []const u8) ?T {
    const sz = @sizeOf(T);
    if (bytes.len != sz) return null;
    return switch (T) {
        i32, i64 => std.mem.readInt(T, bytes[0..sz], .little),
        f32 => @bitCast(std.mem.readInt(u32, bytes[0..4], .little)),
        f64 => @bitCast(std.mem.readInt(u64, bytes[0..8], .little)),
        else => @compileError("readFixedLE: unsupported type"),
    };
}

pub fn rangeOverlapsValue(comptime T: type, op: ast.Operator, lo: T, hi: T, needle: T) bool {
    return switch (op) {
        // [lo, hi] intersects {x : x == needle} iff lo <= needle <= hi
        .Eq => !(needle < lo or needle > hi),
        // {x : x != needle} is everything except {needle}; range
        // intersects unless lo == hi == needle.
        .NotEq => !(lo == hi and lo == needle),
        // [lo, hi] intersects {x : x < needle} iff lo < needle.
        .Lt => lo < needle,
        .LtEq => lo <= needle,
        .Gt => hi > needle,
        .GtEq => hi >= needle,
    };
}

/// True iff every value of a chunk bounded by `[min, max]` satisfies `value op needle` in unsigned bytewise order.
/// A truncated `min` is a prefix of the true minimum, so still a lower bound, and proofs needing only `min` always
/// hold. A truncated `max` is an upper bound only if the writer rounded it up, so proofs needing `max` require the
/// writer's `is_max_value_exact`.
pub fn rangeAlwaysMatchesBytes(
    op: ast.Operator,
    min: []const u8,
    max: []const u8,
    max_exact: bool,
    needle: []const u8,
) bool {
    if (std.mem.lessThan(u8, max, min)) return false; // corrupt stats
    return switch (op) {
        .Gt => std.mem.lessThan(u8, needle, min),
        .GtEq => !std.mem.lessThan(u8, min, needle),
        .Lt => max_exact and std.mem.lessThan(u8, max, needle),
        .LtEq => max_exact and !std.mem.lessThan(u8, needle, max),
        .Eq => max_exact and std.mem.eql(u8, min, needle) and std.mem.eql(u8, max, needle),
        .NotEq => std.mem.lessThan(u8, needle, min) or (max_exact and std.mem.lessThan(u8, max, needle)),
    };
}

pub fn rangeIntersectsBytes(op: ast.Operator, min: []const u8, max: []const u8, needle: []const u8) bool {
    return switch (op) {
        .Eq => !(std.mem.lessThan(u8, needle, min) or std.mem.lessThan(u8, max, needle)),
        .NotEq => !(std.mem.eql(u8, min, max) and std.mem.eql(u8, min, needle)),
        .Lt => std.mem.lessThan(u8, min, needle),
        .LtEq => !std.mem.lessThan(u8, needle, min),
        .Gt => std.mem.lessThan(u8, needle, max),
        .GtEq => !std.mem.lessThan(u8, max, needle),
    };
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "rangeIntersectsValues INT64: Eq inside and outside the range" {
    try testing.expect(rangeIntersectsValues(i64, .Eq, 50, 200, 100, false));
    try testing.expect(!rangeIntersectsValues(i64, .Eq, 50, 200, 300, false));
}

test "rangeIntersectsValues negative INT32 (sign-bit edge)" {
    // Range [-100, 100], filter Eq -50 → should match.
    try testing.expect(rangeIntersectsValues(i32, .Eq, -100, 100, -50, false));
    try testing.expect(rangeIntersectsValues(i32, .Lt, -100, 100, -50, false)); // -100 < -50
    try testing.expect(rangeIntersectsValues(i32, .Gt, -100, 100, -50, false)); // 100 > -50
}

test "readFixedLE and rangeAlwaysMatches reject bounds that do not read as the column type" {
    const short = [_]u8{ 1, 2, 3 };
    const max = std.mem.toBytes(std.mem.nativeToLittle(i64, 0));
    try testing.expectEqual(@as(?i64, null), readFixedLE(i64, &short));
    try testing.expect(!rangeAlwaysMatches(i64, .GtEq, &short, &max, -1_000));
}

test "rangeIntersectsValues DOUBLE keeps pages with NaN bounds" {
    const nan = std.math.nan(f64);
    const ops = [_]ast.Operator{ .Eq, .NotEq, .Lt, .LtEq, .Gt, .GtEq };
    for (ops) |op| {
        try testing.expect(rangeIntersectsValues(f64, op, nan, 100.0, 5.0, false));
        try testing.expect(rangeIntersectsValues(f64, op, 100.0, nan, 5.0, false));
        try testing.expect(rangeIntersectsValues(f64, op, nan, nan, 5.0, false));
    }
}

test "rangeIntersectsValues FLOAT keeps pages with NaN bounds" {
    const nan = std.math.nan(f32);
    try testing.expect(rangeIntersectsValues(f32, .Lt, nan, 100.0, 5.0, false));
    try testing.expect(rangeIntersectsValues(f32, .Gt, 100.0, nan, 5.0, false));
}

test "rangeIntersectsValues float != keeps a constant range equal to the literal: NaN rows sit outside the bounds" {
    try testing.expect(rangeIntersectsValues(f64, .NotEq, 0.0, 0.0, 0.0, false));
    try testing.expect(!rangeIntersectsValues(f64, .Lt, 0.0, 0.0, 0.0, false));
    // Integers have no NaN: a constant chunk equal to the literal still fails `!=` everywhere.
    try testing.expect(!rangeIntersectsValues(i64, .NotEq, 0, 0, 0, false));
}

test "rangeIntersectsValues float keeps what a NaN row outside the bounds passes, unless the chunk holds no NaN" {
    inline for (.{ f32, f64 }) |T| {
        const nan = std.math.nan(T);
        // NaN lies above every number: `> 5` and `>= 5` hold for it, `< -1`, `<= -1` and `= 5` do not.
        try testing.expect(rangeIntersectsValues(T, .Gt, 0.0, 1.0, 5.0, false));
        try testing.expect(rangeIntersectsValues(T, .GtEq, 0.0, 1.0, 5.0, false));
        try testing.expect(!rangeIntersectsValues(T, .Gt, 0.0, 1.0, 5.0, true));
        try testing.expect(!rangeIntersectsValues(T, .GtEq, 0.0, 1.0, 5.0, true));
        try testing.expect(!rangeIntersectsValues(T, .Lt, 0.0, 1.0, -1.0, false));
        try testing.expect(!rangeIntersectsValues(T, .LtEq, 0.0, 1.0, -1.0, false));
        try testing.expect(!rangeIntersectsValues(T, .Eq, 0.0, 1.0, 5.0, false));
        // A NaN literal: NaN rows pass `=`, `>=` and `<=` it, every number `<`, `<=` and `!=` it, nothing `>` it.
        for ([_]bool{ false, true }) |nan_free| {
            try testing.expect(rangeIntersectsValues(T, .Lt, 0.0, 1.0, nan, nan_free));
            try testing.expect(rangeIntersectsValues(T, .LtEq, 0.0, 1.0, nan, nan_free));
            try testing.expect(rangeIntersectsValues(T, .NotEq, 0.0, 1.0, nan, nan_free));
            try testing.expect(!rangeIntersectsValues(T, .Gt, 0.0, 1.0, nan, nan_free));
            try testing.expectEqual(!nan_free, rangeIntersectsValues(T, .Eq, 0.0, 1.0, nan, nan_free));
            try testing.expectEqual(!nan_free, rangeIntersectsValues(T, .GtEq, 0.0, 1.0, nan, nan_free));
        }
        // `!=` on a constant chunk equal to the literal: only its NaN rows could pass.
        try testing.expect(rangeIntersectsValues(T, .NotEq, 0.0, 0.0, 0.0, false));
        try testing.expect(!rangeIntersectsValues(T, .NotEq, 0.0, 0.0, 0.0, true));
    }
}

test "rangeIntersectsValues DOUBLE still prunes real disjoint bounds" {
    try testing.expect(!rangeIntersectsValues(f64, .Lt, 10.0, 100.0, 5.0, false));
    try testing.expect(!rangeIntersectsValues(f64, .Eq, 10.0, 100.0, 5.0, false));
    try testing.expect(rangeIntersectsValues(f64, .Gt, 10.0, 100.0, 5.0, false));
}

test "rangeAlwaysMatches: integers prove a full match, floats never do" {
    const min = std.mem.toBytes(std.mem.nativeToLittle(i32, 10));
    const max = std.mem.toBytes(std.mem.nativeToLittle(i32, 20));
    try testing.expect(rangeAlwaysMatches(i32, .GtEq, &min, &max, 10));
    try testing.expect(!rangeAlwaysMatches(i32, .Gt, &min, &max, 10));
    try testing.expect(rangeAlwaysMatches(i32, .NotEq, &min, &max, 21));
    try testing.expect(!rangeAlwaysMatches(i32, .Lt, &max, &min, 30)); // corrupt: min > max
    const fmin = std.mem.toBytes(std.mem.nativeToLittle(u64, @bitCast(@as(f64, 10.0))));
    const fmax = std.mem.toBytes(std.mem.nativeToLittle(u64, @bitCast(@as(f64, 20.0))));
    try testing.expect(!rangeAlwaysMatches(f64, .GtEq, &fmin, &fmax, 0.0));
}

test "rangeIntersectsBytes — Eq" {
    try testing.expect(rangeIntersectsBytes(.Eq, "category_0", "category_9", "category_5"));
    try testing.expect(!rangeIntersectsBytes(.Eq, "category_a", "category_z", "category_5"));
    try testing.expect(!rangeIntersectsBytes(.Eq, "alpha", "beta", "category_5"));
}
