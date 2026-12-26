//! Expression evaluator. Turns an `Expr` AST into a typed
//! `Batch.Column` of length `batch.num_rows`.
//!
//! Strategy: recursive descent over the AST, producing a `.i64` or
//! `.f64` Column at each level. Promotion happens at two boundaries:
//!
//!   1. Column-ref load — INT32/INT64 widen to i64; FLOAT/DOUBLE widen
//!      to f64. The parser pre-computed the target type per col_ref.
//!   2. Binop child eval — both children are forced to the binop's
//!      `result_type` before the kernel runs. So binop kernels see
//!      same-typed slices.
//!
//! Kernels are small and per-(op, T) — comptime-generated to avoid
//! a runtime switch in the hot loop. Four ops × two types = eight
//! specializations.
//!
//! Scope:
//!   - Flat columns, REQUIRED or OPTIONAL: a NULL operand makes its row's
//!     result NULL (definition levels on the result), and that row is never
//!     computed, so it raises no fault. LIST/MAP columns return
//!     error.NestedNotSupported.
//!   - Integer division truncates (matches Zig `/` on integers). To
//!     get true-division semantics, write `i / 1.0` to force f64.

const std = @import("std");
const ast = @import("ast.zig");
const calendar = @import("calendar.zig");
const text_ops = @import("text_ops.zig");
const regex = @import("regex.zig");
pub const Error = error{
    BadColumn,
    TypeMismatch,
    NullableNotSupported,
    NestedNotSupported,
    DivisionByZero,
    UnsupportedCoalesce,
    /// An unsigned 64-bit value of 2^63 or more in integer arithmetic, which runs in the signed i64 lane.
    Unsigned64OutOfRange,
    /// An exact DECIMAL result needs more digits than its type's precision (at most 38).
    DecimalOverflow,
    /// An integer `+`, `-`, `*` or `/` whose exact result does not fit the signed 64-bit lane. The query fails rather
    /// than wrap or turn to floating point, as DuckDB does.
    IntegerOverflowAdd,
    IntegerOverflowSub,
    IntegerOverflowMul,
    IntegerOverflowDiv,
    /// `abs` of the minimum of its integer type (DuckDB: "Overflow on abs(-2147483648)").
    IntegerOverflowAbs,
    /// `lpad` / `rpad` with an empty pad of a text that needs padding (DuckDB: "Insufficient padding in LPAD.").
    InsufficientPadding,
    /// A `CAST` whose value does not fit the type it casts to, or is NaN or infinite (DuckDB: "Conversion Error").
    ConversionOutOfRange,
    Int96CastDateOutOfRange,
    Int96CastTimestampOutOfRange,
    Int96CastVarcharOutOfRange,
    Int96DateTruncOutOfRange,
    Int96DatePartOutOfRange,
    Int96StrftimeOutOfRange,
    Int96DateDiffOutOfRange,
    Int96DateNameOutOfRange,
    Int96EpochOutOfRange,
    Int96EpochNsOutOfRange,
    Int96OutOfRange,
    /// A side of a WHERE comparison of two expressions does not fit the DECIMAL type both convert to
    /// (`filter_eval.commonDec`), as DuckDB's conversion fails.
    ComparisonValueOutOfRange,
    /// A text that is no number of the type it is cast to.
    ConversionInvalid,
    DecodeInvalidUtf8,
    InvalidBinaryValue,
    /// A DECIMAL column reached exact evaluation without its unscaled values (see `ColumnT.unscaled`).
    DecimalUnavailable,
    /// A CASE condition over a repeated (nested) column.
    NestedFilterNotSupported,
    /// A string function reached a column decoded to its byte lengths alone (`ColumnT.byte_lengths`). The decoder
    /// refills every column an aggregate reads before it evaluates, so this is an engine fault, not a query's.
    LengthsOnlyColumn,
} || std.mem.Allocator.Error || calendar.Error || regex.Error;

// ============================================================
// Exact DECIMAL
// ============================================================

const splitPart = text_ops.splitPart;
const firstCodePoint = text_ops.firstCodePoint;
const codePointText = text_ops.codePointText;

/// `x` rounded to a whole number, a tie to the even one: how DuckDB takes a DOUBLE to an integer.
fn roundHalfEven(x: f64) f64 {
    const t = @trunc(x);
    if (@abs(x - t) != 0.5) return @round(x);
    return if (@mod(t, 2) == 0) t else @round(x);
}

/// `v / d` rounded half away from zero, d > 0: how DuckDB takes a DECIMAL to an integer or to fewer places.
fn divRoundHalfAway(v: i128, d: i128) i128 {
    const q = @divTrunc(v, d);
    const r = @rem(v, d);
    if (@as(u128, @abs(r)) * 2 < @as(u128, @intCast(d))) return q;
    return if (v < 0) q - 1 else q + 1;
}

/// A DOUBLE as the integer type `t`: NaN, an infinity and what rounds outside the type are conversion errors.
fn doubleAsInt(t: ast.IntType, x: f64) Error!i64 {
    if (!std.math.isFinite(x)) return error.ConversionOutOfRange;
    const r = roundHalfEven(x);
    // The type's range as doubles: its minimum, and its maximum plus one (a power of two, so exact).
    const low: f64 = @floatFromInt(t.minValue());
    const high: f64 = @floatFromInt(t.maxValue() + 1);
    if (!(r >= low and r < high)) return error.ConversionOutOfRange;
    return @intFromFloat(r);
}

const us_per_day: i64 = 86_400_000_000;
const ms_per_day: i64 = 86_400_000;
const ns_per_day: i64 = 86_400_000_000_000;

fn epochCount(func: ast.Func, unit: ast.Temporal, v: i64) error{ConversionOutOfRange}!?i64 {
    const kind: calendar.EpochUnit = switch (func) {
        .to_epoch_ms => .ms,
        .to_epoch_us => .us,
        .to_epoch_ns => .ns,
        else => unreachable,
    };
    return calendar.epochCount(kind, unit, v);
}

fn epochSeconds(unit: ast.Temporal, utc: bool, v: i64) error{ConversionOutOfRange}!?f64 {
    return calendar.epochSeconds(unit, utc, v);
}

const temporalCast = calendar.temporalCast;

test "epoch counts and seconds are DuckDB 2.0.0's, an infinite time is NULL" {
    const T = std.testing;
    const inf = std.math.maxInt(i64);
    try T.expectEqual(@as(?i64, 1577836800123), try epochCount(.to_epoch_ms, .ts_us, 1577836800123456));
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_ms, .ts_us, -1));
    try T.expectEqual(@as(?i64, 1), try epochCount(.to_epoch_ms, .ts_us, 500));
    try T.expectEqual(@as(?i64, -1), try epochCount(.to_epoch_ms, .ts_us, -500));
    // Nanoseconds reach microseconds first, then milliseconds, each half away from zero.
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_ms, .ts_ns, 499_499));
    try T.expectEqual(@as(?i64, 1), try epochCount(.to_epoch_ms, .ts_ns, 499_500));
    // `epoch_us` of nanoseconds floors: 500 ns is 0 µs, -1 ns is -1 µs, the last nanosecond of a microsecond stays in it.
    try T.expectEqual(@as(?i64, -1), try epochCount(.to_epoch_us, .ts_ns, -500));
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_us, .ts_ns, 500));
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_us, .ts_ns, 999));
    try T.expectEqual(@as(?i64, -1), try epochCount(.to_epoch_us, .ts_ns, -1));
    try T.expectEqual(@as(?i64, 1), try epochCount(.to_epoch_us, .ts_ns, 1_999));
    try T.expectEqual(@as(?f64, 2636275384.731065), try epochSeconds(.ts_ns, false, 2636275384731065826));
    try T.expectEqual(@as(?i64, 1577836800123456789), try epochCount(.to_epoch_ns, .ts_ns, 1577836800123456789));
    try T.expectEqual(@as(?i64, 1577836800000), try epochCount(.to_epoch_ms, .date, 18262));
    try T.expectEqual(@as(?i64, null), try epochCount(.to_epoch_us, .ts_us, inf));
    try T.expectEqual(@as(?i64, null), try epochCount(.to_epoch_ms, .date, std.math.maxInt(i32)));
    // What does not fit, or cannot go back to microseconds, is an error.
    try T.expectError(error.ConversionOutOfRange, epochCount(.to_epoch_us, .date, 200_000_000));
    try T.expectError(error.ConversionOutOfRange, epochCount(.to_epoch_ns, .ts_us, 9_223_372_036_854_776));
    try T.expectError(error.ConversionOutOfRange, epochCount(.to_epoch_ms, .ts_us, 9_223_372_036_854_775_500));
    try T.expectEqual(@as(?f64, 1577836800.123456), try epochSeconds(.ts_us, false, 1577836800123456));
    try T.expectEqual(@as(?f64, -1e-06), try epochSeconds(.ts_us, false, -1));
    try T.expectEqual(@as(?f64, 1577836800.0), try epochSeconds(.date, false, 18262));
    // A UTC-adjusted time adds its whole milliseconds, over a thousand, to the rest of its microseconds, over a million.
    try T.expectEqual(@as(?f64, 4724991793.3989935), try epochSeconds(.ts_us, true, 4724991793398994));
    try T.expectEqual(@as(?f64, 4724991793.398994), try epochSeconds(.ts_us, false, 4724991793398994));
    try T.expectEqual(@as(?f64, null), try epochSeconds(.ts_us, false, -inf));
    // The earliest finite times: `ms * 1000` of the floor quotient is past the minimum there, the remainder is not.
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775806));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775805));
    try T.expectEqual(@as(?f64, -9223372036854.773), try epochSeconds(.ts_us, true, -9223372036854775001));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775000));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, false, -9223372036854775806));
    try T.expectEqual(@as(?f64, null), try epochSeconds(.ts_us, true, -inf));
    try T.expectEqual(@as(?f64, 9223372036854.775), try epochSeconds(.ts_us, true, 9223372036854775806));
}

test "casting between DATE and TIMESTAMP matches DuckDB 2.0.0" {
    const T = std.testing;
    // TIMESTAMP to DATE floors: the last microsecond of 1969 is 1969-12-31, the epoch is 1970-01-01.
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_us, null, false, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_us, null, false, 0));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_us, null, false, us_per_day - 1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_us, null, false, -us_per_day));
    try T.expectEqual(@as(i64, -2), try temporalCast(true, .ts_us, null, false, -us_per_day - 1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ms, null, false, -1));
    try T.expectEqual(@as(i64, 1), try temporalCast(true, .ts_ms, null, false, ms_per_day));
    // A TIMESTAMP_NS reaches microseconds half away from zero first: -1 ns is the epoch, -500 ns the microsecond before.
    try T.expectEqual(@as(i64, 0), try temporalCast(false, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, -1), try temporalCast(false, .ts_ns, null, false, -999));
    try T.expectEqual(@as(i64, -1), try temporalCast(false, .ts_ns, null, false, -500));
    try T.expectEqual(@as(i64, 0), try temporalCast(false, .ts_ns, null, false, -499));
    try T.expectEqual(@as(i64, 1), try temporalCast(false, .ts_ns, null, false, 500));
    try T.expectEqual(@as(i64, 1), try temporalCast(false, .ts_ns, null, false, 999));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ns, null, false, -500));
    // DATE and TIMESTAMP_MS to TIMESTAMP are exact; one past the TIMESTAMP range is an error.
    try T.expectEqual(@as(i64, 19782 * us_per_day), try temporalCast(false, .date, null, false, 19782));
    try T.expectEqual(@as(i64, -999_000), try temporalCast(false, .ts_ms, null, false, -999));
    try T.expectEqual(@as(i64, 106751991 * us_per_day), try temporalCast(false, .date, null, false, 106751991));
    try T.expectError(error.ConversionOutOfRange, temporalCast(false, .date, null, false, 106751992));
    try T.expectError(error.ConversionOutOfRange, temporalCast(false, .ts_ms, null, false, std.math.maxInt(i64) - 1));
    // Infinity maps to infinity, both ways and in every unit.
    try T.expectEqual(@as(i64, std.math.maxInt(i64)), try temporalCast(false, .date, null, false, std.math.maxInt(i32)));
    try T.expectEqual(@as(i64, -std.math.maxInt(i32)), try temporalCast(true, .ts_ns, null, false, -std.math.maxInt(i64)));
    try T.expectEqual(@as(i64, std.math.maxInt(i64)), try temporalCast(false, .ts_ms, null, false, std.math.maxInt(i64)));
    // Identity casts.
    try T.expectEqual(@as(i64, -165), try temporalCast(true, .date, null, false, -165));
    try T.expectEqual(@as(i64, -47524859999999), try temporalCast(false, .ts_us, null, false, -47524859999999));
    // A TIMESTAMP_MS past the microsecond range is an error to a DATE too, not a wrapped day count; one below the
    // TIMESTAMP minimum (290309-12-22 BC) is still a time, and a DATE floors on.
    try T.expectError(error.ConversionOutOfRange, temporalCast(true, .ts_ms, null, false, 185542587187200000));
    try T.expectEqual(@as(i64, 106751991), try temporalCast(true, .ts_ms, null, false, 9223372036854775));
    try T.expectEqual(@as(i64, -106751992), try temporalCast(true, .ts_ms, null, false, -9223372036854775));
    try T.expectEqual(@as(i64, -9223372022400000000), try temporalCast(false, .ts_ms, null, false, -9223372022400000));
    try T.expectEqual(@as(i64, -9223372022400001000), try temporalCast(false, .ts_ms, null, false, -9223372022400001));
    // UTC-adjusted nanoseconds floor to their day: one before the epoch is the day before, not the epoch's.
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ns, null, true, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, true, ns_per_day - 1));
    // TIME widening: exact scaling to finer units.
    try T.expectEqual(@as(i64, 45296789000), try temporalCast(false, .time_ms, .time_us, false, 45296789));
    try T.expectEqual(@as(i64, 45296789000000), try temporalCast(false, .time_ms, .time_ns, false, 45296789));
    try T.expectEqual(@as(i64, 45296789001000), try temporalCast(false, .time_us, .time_ns, false, 45296789001));
    try T.expectEqual(@as(i64, 86400_000_000_000), try temporalCast(false, .time_ms, .time_ns, false, 86400_000));
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "casts round as DuckDB does: a DOUBLE to the even integer, a DECIMAL half away from zero" {
    for ([_][2]f64{ .{ 2.5, 2 }, .{ 3.5, 4 }, .{ -2.5, -2 }, .{ -3.5, -4 }, .{ 0.5, 0 }, .{ 2.4999, 2 }, .{ 2.5001, 3 }, .{ -0.5, 0 } }) |c| {
        try testing.expectEqual(c[1], roundHalfEven(c[0]));
    }
    for ([_][3]i128{ .{ 250, 100, 3 }, .{ -250, 100, -3 }, .{ 249, 100, 2 }, .{ 5, 10, 1 }, .{ -5, 10, -1 }, .{ 4, 10, 0 }, .{ 2675, 10, 268 } }) |c| {
        try testing.expectEqual(c[2], divRoundHalfAway(c[0], c[1]));
    }
    // A DOUBLE that rounds outside the type, NaN and the infinities are conversion errors.
    try testing.expectEqual(@as(i64, 2147483647), try doubleAsInt(.i32, 2147483647.0));
    try testing.expectEqual(@as(i64, -2147483648), try doubleAsInt(.i32, -2147483648.4));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i32, 2147483648.0));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i8, 127.5));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i64, 0x1p63));
    try testing.expectEqual(@as(i64, std.math.minInt(i64)), try doubleAsInt(.i64, -0x1p63));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i64, std.math.nan(f64)));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i16, std.math.inf(f64)));
}

test "split_part cuts fields left to right, from either end, and an empty separator makes characters" {
    const T = std.testing;
    // DuckDB 2.0.0's answers.
    try T.expectEqualStrings("b", splitPart("a,b,c", ",", 2));
    try T.expectEqualStrings("a", splitPart("a,b,c", ",", 1));
    try T.expectEqualStrings("c", splitPart("a,b,c", ",", -1));
    try T.expectEqualStrings("a", splitPart("a,b,c", ",", -3));
    for ([_]i128{ 0, 4, -4, std.math.maxInt(i64), std.math.minInt(i64) }) |n| try T.expectEqualStrings("", splitPart("a,b,c", ",", n));
    try T.expectEqualStrings("", splitPart("a,,c", ",", 2));
    try T.expectEqualStrings("", splitPart("a,b,", ",", 3));
    try T.expectEqualStrings("abc", splitPart("abc", ",", 1));
    try T.expectEqualStrings("b", splitPart("a::b::c", "::", 2));
    try T.expectEqualStrings("a", splitPart("aaa", "aa", 2));
    try T.expectEqualStrings("日本", splitPart("é,日本,x", ",", 2));
    try T.expectEqualStrings("", splitPart("", ",", 1));
    try T.expectEqualStrings("", splitPart("abc", "abc", 2));
    try T.expectEqualStrings("", splitPart("abc", "abc", -2));
    try T.expectEqualStrings("a", splitPart("abc", "", 1));
    try T.expectEqualStrings("c", splitPart("abc", "", -1));
    try T.expectEqualStrings("日", splitPart("éa日", "", 3));
    try T.expectEqualStrings("", splitPart("abc", "", 4));
    try T.expectEqualStrings("a", splitPart("abc", "", -3));
    try T.expectEqualStrings("", splitPart("abc", "", -4));
    try T.expectEqualStrings("", splitPart("", "", 1));
}

test "ascii and chr: the first code point of a text, and the text of a code point" {
    try std.testing.expectEqual(@as(i64, 97), firstCodePoint("abc"));
    try std.testing.expectEqual(@as(i64, 0), firstCodePoint(""));
    try std.testing.expectEqual(@as(i64, 0xE9), firstCodePoint("é"));
    try std.testing.expectEqual(@as(i64, 0x65E5), firstCodePoint("日本"));
    try std.testing.expectEqual(@as(i64, 0x1F468), firstCodePoint("👨‍👩‍👧"));
    // A combining mark follows its base, so the first code point is the base.
    try std.testing.expectEqual(@as(i64, 'e'), firstCodePoint("e\u{301}"));
    var buf: [4]u8 = undefined;
    try std.testing.expectEqualStrings("a", codePointText(&buf, 97).?);
    try std.testing.expectEqualStrings("\x00", codePointText(&buf, 0).?);
    try std.testing.expectEqualStrings("€", codePointText(&buf, 0x20AC).?);
    try std.testing.expectEqualStrings("\u{10FFFF}", codePointText(&buf, 0x10FFFF).?);
    // None past Unicode's last code point, below zero or among the surrogates.
    try std.testing.expect(codePointText(&buf, 0x110000) == null);
    try std.testing.expect(codePointText(&buf, -1) == null);
    try std.testing.expect(codePointText(&buf, 0xD800) == null);
    try std.testing.expect(codePointText(&buf, 0xDFFF) == null);
    try std.testing.expect(codePointText(&buf, 2_147_483_647) == null);
}
