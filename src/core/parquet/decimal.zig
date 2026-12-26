//! DECIMAL physical-type support.
//!
//! Parquet's Decimal logical type sits atop four physical encodings
//! (INT32 ≤ 9 digits, INT64 ≤ 18 digits, FIXED_LEN_BYTE_ARRAY ≤ 38
//! digits, BYTE_ARRAY rare). This module recognises the type from
//! schema and decodes the on-disk bytes to `f64` regardless of
//! backing.
//!
//! Why f64 and not a Decimal lane:
//! - Reuses the existing `f64` column variant through filter / agg /
//!   expression evaluators with zero new plumbing.
//! - Reuses every aggregate primitive we already have.
//! - Output side is trivial (DOUBLE PLAIN, already supported).
//!
//! The cost: f64 has ~15.95 decimal digits of precision; sums over
//! tens of millions of small-cent values may diverge from an exact
//! Decimal engine in the 7th-8th decimal. A true Decimal-typed lane
//! is a follow-up if a workload demonstrates the loss matters.
//!
//! Byte parsing: parquet stores Decimal values big-endian, two's-
//! complement. INT32 / INT64 backings still use parquet's standard
//! little-endian fixed-width int wire format and only the *logical*
//! interpretation differs (apply scale). FLBA backings use big-
//! endian raw bytes of `type_length` width.

const std = @import("std");
const schema = @import("../schema.zig");
const column_view = @import("column_view.zig");
const page_mod = @import("page.zig");
const plain = @import("encoding/plain.zig");
const hybrid_rle = @import("encoding/hybrid_rle.zig");

pub const Error = error{
    UnsupportedDecimalEncoding,
    UnsupportedDecimalPhysicalType,
    UnsupportedDecimalPrecision,
    DecimalByteWidthTooLarge,
    DictionaryMissing,
    ShortDecode,
    UnexpectedPage,
    /// A second dictionary page in a chunk, or one after a data page: the format allows one, first (as
    /// `column.Error.UnexpectedDictionaryPage`).
    UnexpectedDictionaryPage,
    UnsupportedEncoding,
    /// A repetition or definition level past the schema's maximum (see `hybrid_rle.decodeLevels`).
    LevelOutOfRange,
} || int96.Error || page_mod.Error || std.mem.Allocator.Error;

const int96 = @import("int96.zig");

/// Maximum FLBA byte width we accept. 16 bytes = i128, which covers
/// precision ≤ 38 (the parquet spec's max). Widths > 16 require i192+
/// bignum handling; punt with a clear error.
pub const MAX_FLBA_BYTE_WIDTH: usize = 16;

/// What we learn from inspecting a column's SchemaElement when the
/// column carries DECIMAL logical type.
pub const Kind = struct {
    scale: i32,
    precision: i32,
    physical: schema.Type,
    /// For FIXED_LEN_BYTE_ARRAY, the column's type_length. Zero for
    /// INT32 / INT64 / BYTE_ARRAY (not applicable).
    byte_width: u8,
};

/// Recognise DECIMAL on a SchemaElement. Returns null if the column
/// isn't a Decimal.
///
/// Two encodings to support:
/// 1. Modern (parquet-format ≥ 2.4): `logical_type = DECIMAL{scale,precision}`.
/// 2. Legacy (Spark, older writers): `converted_type = DECIMAL` with
///    `scale` / `precision` fields directly on the SchemaElement.
///
/// Real production data still arrives in legacy form regularly, so we
/// recognise both. When both are present we prefer the LogicalType
/// payload (newer writers set both for compat; the LogicalType wins).
/// `kindFromSchema`, and an INT96 timestamp as the exact integer of nanoseconds it reads as (`int96.int96ToNanos`):
/// DECIMAL(38, 0), an i128 that no year wraps, printed, compared and aggregated as the DECIMAL lane does. For reading
/// and typing values only; footer checks, statistics and writers keep INT96 apart (`kindFromSchema`).
pub fn exactKind(elem: *const schema.SchemaElement) ?Kind {
    if (kindFromSchema(elem)) |k| return k;
    if (elem.type == .INT96) return .{ .scale = 0, .precision = 38, .physical = .INT96, .byte_width = 12 };
    return null;
}

pub fn kindFromSchema(elem: *const schema.SchemaElement) ?Kind {
    const phys = elem.type orelse return null;
    // A width no decimal can have (precision 38 needs 16 bytes) is not decoded as one.
    const tl: u8 = if (elem.type_length) |v| std.math.cast(u8, v) orelse return null else 0;

    if (elem.logical_type) |lt| switch (lt) {
        .DECIMAL => |d| return Kind{
            .scale = d.scale,
            .precision = d.precision,
            .physical = phys,
            .byte_width = tl,
        },
        else => {},
    };

    if (elem.converted_type) |ct| if (ct == .DECIMAL) {
        const scale = elem.scale orelse 0;
        const precision = elem.precision orelse return null;
        return Kind{
            .scale = scale,
            .precision = precision,
            .physical = phys,
            .byte_width = tl,
        };
    };

    return null;
}

/// Precomputed powers of ten as f64. Exact for 0..22; rounded
/// thereafter (f64's mantissa runs out at 10^22). Used to apply
/// Decimal scale: real_value = raw / pow10[scale].
const pow10_f64: [39]f64 = blk: {
    @setEvalBranchQuota(200);
    var arr: [39]f64 = undefined;
    var v: f64 = 1.0;
    var i: usize = 0;
    while (i < 39) : (i += 1) {
        arr[i] = v;
        v *= 10.0;
    }
    break :blk arr;
};

/// Big-endian, two's-complement, variable-width signed → i128.
/// Sign-extends the high byte before reading. Caller guarantees
/// `bytes.len <= 16`.
pub fn flbaToI128(bytes: []const u8) i128 {
    if (bytes.len == 0) return 0;
    if (bytes.len >= 16) {
        // Use exactly the last 16 bytes — anything beyond is just
        // sign-extension we'd discard anyway.
        return std.mem.readInt(i128, bytes[bytes.len - 16 ..][0..16], .big);
    }
    var buf: [16]u8 = undefined;
    const fill: u8 = if (bytes[0] & 0x80 != 0) 0xff else 0x00;
    @memset(buf[0 .. 16 - bytes.len], fill);
    @memcpy(buf[16 - bytes.len ..], bytes);
    return std.mem.readInt(i128, &buf, .big);
}

/// Apply Decimal scale to a raw value. Branch-free conversion.
pub inline fn applyScaleI128(raw: i128, scale: i32) f64 {
    const f: f64 = @floatFromInt(raw);
    if (scale <= 0) return f;
    const s: usize = @intCast(scale);
    if (s >= pow10_f64.len) return f / std.math.pow(f64, 10.0, @floatFromInt(s));
    return f / pow10_f64[s];
}

pub inline fn applyScaleInt(comptime T: type, raw: T, scale: i32) f64 {
    return applyScaleI128(@intCast(raw), scale);
}

/// 10^p for p in 0..38, exactly.
pub fn pow10(p: i32) i128 {
    std.debug.assert(p >= 0 and p <= 38);
    return pow10_i128[@intCast(p)];
}

pub const pow10_i128: [39]i128 = blk: {
    var t: [39]i128 = undefined;
    t[0] = 1;
    for (1..t.len) |i| t[i] = t[i - 1] * 10;
    break :blk t;
};

/// A DECIMAL min/max statistic's exact unscaled value, or null when the bytes cannot be one of `kind`'s values.
/// Statistics hold a bare value in the physical representation: INT32/INT64 little-endian, FLBA and BYTE_ARRAY big-endian
/// two's complement (a BYTE_ARRAY bound has no length prefix, unlike a data-page value). Whether the bounds may be read
/// at all is the caller's decision.
pub fn statToI128(bytes: []const u8, kind: Kind) ?i128 {
    if (kind.precision > 38) return null;
    return switch (kind.physical) {
        .INT32 => if (bytes.len != 4) null else std.mem.readInt(i32, bytes[0..4], .little),
        .INT64 => if (bytes.len != 8) null else std.mem.readInt(i64, bytes[0..8], .little),
        .FIXED_LEN_BYTE_ARRAY => if (kind.byte_width == 0 or kind.byte_width > MAX_FLBA_BYTE_WIDTH or
            bytes.len != kind.byte_width) null else flbaToI128(bytes),
        .BYTE_ARRAY => if (bytes.len == 0 or bytes.len > MAX_FLBA_BYTE_WIDTH) null else flbaToI128(bytes),
        else => null,
    };
}

/// Vectorized `applyScaleInt` over a whole buffer. For the common case
/// (0 < scale < pow10 table — i.e. every real-world DECIMAL) this is a
/// SIMD vector divide: `@floatFromInt` widens 8 raw ints to f64 lanes,
/// then one vector divide by the splatted 10^scale. IEEE divide is
/// per-lane independent, so each lane is bit-identical to the scalar
/// `f / pow10[scale]` — decimal results are unchanged, only throughput
/// differs (the scalar loop did one f64 divide per value; this does 8
/// per instruction on AVX). scale<=0 / out-of-table scales fall back to
/// the scalar path.
pub fn applyScaleSimd(comptime T: type, raw: []const T, scale: i32, out: []f64) void {
    if (scale <= 0 or scale >= pow10_f64.len) {
        for (raw, 0..) |v, i| out[i] = applyScaleInt(T, v, scale);
        return;
    }
    const LANES = 8;
    const divisor: @Vector(LANES, f64) = @splat(pow10_f64[@intCast(scale)]);
    var i: usize = 0;
    while (i + LANES <= raw.len) : (i += LANES) {
        const iv: @Vector(LANES, T) = raw[i..][0..LANES].*;
        const fv: @Vector(LANES, f64) = @floatFromInt(iv);
        out[i..][0..LANES].* = fv / divisor;
    }
    for (i..raw.len) |j| out[j] = applyScaleInt(T, raw[j], scale);
}

const column_mod = @import("column.zig");

/// The shared column drain, with every decode failure reported as ShortDecode.
fn readAll(
    comptime T: type,
    reader: *column_mod.ColumnChunkReader(T),
    num_leaves: usize,
) Error!column_mod.ColumnChunkReader(T).Leaves {
    return reader.readAll(num_leaves) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.ShortDecode,
    };
}

// ----- INT32 / INT64-backed -----
//
// The wire format is identical to a regular fixed-width int column.
// We lean on the existing column reader for that, then map values to
// f64 with scale.

// ----- BYTE_ARRAY-backed -----
//
// Each value is a length-prefixed byte string of big-endian two's-
// complement. ColumnChunkReader([]const u8) already speaks BYTE_ARRAY
// (PLAIN length-prefix + PLAIN_DICTIONARY + DELTA_*), so we lean on
// it for the wire-format work and apply the scale conversion in a
// second pass. Variable-width per row means each slice can be 0..16
// bytes; we cap at MAX_FLBA_BYTE_WIDTH per the i128 ceiling.

// ----- FIXED_LEN_BYTE_ARRAY-backed -----
//
// FLBA isn't wired through ColumnChunkReader (the generic-on-T
// reader only knows i32/i64/f32/f64/bool/[]const u8). Walk pages
// directly here; the surface is small.

fn decodeLevels(
    encoded: []const u8,
    max: u32,
    expected: usize,
    out_buf: ?[]u32,
    start: usize,
) Error!void {
    const out = out_buf orelse return;
    hybrid_rle.decodeLevels(encoded, max, out[start .. start + expected]) catch |err| return switch (err) {
        error.CorruptLevels, error.LevelCountMismatch => error.ShortDecode,
        error.LevelOutOfRange => error.LevelOutOfRange,
    };
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "pow10_f64 table is exact up to 10^15" {
    try testing.expectEqual(@as(f64, 1.0), pow10_f64[0]);
    try testing.expectEqual(@as(f64, 10.0), pow10_f64[1]);
    try testing.expectEqual(@as(f64, 100.0), pow10_f64[2]);
    try testing.expectEqual(@as(f64, 1e15), pow10_f64[15]);
}

test "flbaToI128: small positive values" {
    try testing.expectEqual(@as(i128, 0), flbaToI128(&[_]u8{0x00}));
    try testing.expectEqual(@as(i128, 1), flbaToI128(&[_]u8{0x01}));
    try testing.expectEqual(@as(i128, 127), flbaToI128(&[_]u8{0x7f}));
    try testing.expectEqual(@as(i128, 256), flbaToI128(&[_]u8{ 0x01, 0x00 }));
    try testing.expectEqual(@as(i128, 1_000_000), flbaToI128(&[_]u8{ 0x0f, 0x42, 0x40 }));
}

test "flbaToI128: negative values sign-extend correctly" {
    // -1 in any byte width is all 0xff.
    try testing.expectEqual(@as(i128, -1), flbaToI128(&[_]u8{0xff}));
    try testing.expectEqual(@as(i128, -1), flbaToI128(&[_]u8{ 0xff, 0xff }));
    try testing.expectEqual(@as(i128, -1), flbaToI128(&[_]u8{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff }));
    // Most-negative byte: 0x80 0x00... at varying widths.
    try testing.expectEqual(@as(i128, -128), flbaToI128(&[_]u8{0x80}));
    try testing.expectEqual(@as(i128, -32768), flbaToI128(&[_]u8{ 0x80, 0x00 }));
    // -1_000_000 = 0xfff_0bdc0 (24-bit two's-complement of 1_000_000)
    try testing.expectEqual(@as(i128, -1_000_000), flbaToI128(&[_]u8{ 0xf0, 0xbd, 0xc0 }));
}

test "flbaToI128: 16-byte width round-trip" {
    // i128 max = 2^127 - 1
    const big: i128 = std.math.maxInt(i128);
    var buf: [16]u8 = undefined;
    std.mem.writeInt(i128, &buf, big, .big);
    try testing.expectEqual(big, flbaToI128(&buf));

    const small_neg: i128 = std.math.minInt(i128);
    std.mem.writeInt(i128, &buf, small_neg, .big);
    try testing.expectEqual(small_neg, flbaToI128(&buf));
}

test "applyScaleInt converts known values" {
    // 12345 with scale=2 = 123.45
    try testing.expectApproxEqAbs(@as(f64, 123.45), applyScaleInt(i32, 12345, 2), 1e-9);
    // -98765 with scale=4 = -9.8765
    try testing.expectApproxEqAbs(@as(f64, -9.8765), applyScaleInt(i32, -98765, 4), 1e-9);
    // 1 with scale=8 = 1e-8
    try testing.expectApproxEqAbs(@as(f64, 1e-8), applyScaleInt(i64, 1, 8), 1e-12);
    // 0 always 0.
    try testing.expectEqual(@as(f64, 0.0), applyScaleInt(i64, 0, 18));
}

test "statToI128: each physical type's own bytes, signed" {
    var b32: [4]u8 = undefined;
    const k32 = Kind{ .scale = 2, .precision = 9, .physical = .INT32, .byte_width = 0 };
    for ([_]i32{ 12345, -6789 }) |v| {
        std.mem.writeInt(i32, &b32, v, .little);
        try testing.expectEqual(v, statToI128(&b32, k32).?);
    }
    var b64: [8]u8 = undefined;
    const k64 = Kind{ .scale = 3, .precision = 18, .physical = .INT64, .byte_width = 0 };
    std.mem.writeInt(i64, &b64, -100000, .little);
    try testing.expectEqual(-100000, statToI128(&b64, k64).?);

    const k8 = Kind{ .scale = 2, .precision = 18, .physical = .FIXED_LEN_BYTE_ARRAY, .byte_width = 8 };
    for ([_]i64{ 12345, -12345 }) |v| {
        std.mem.writeInt(i64, &b64, v, .big); // a high byte of 0xFF must sign-extend
        try testing.expectEqual(v, statToI128(&b64, k8).?);
    }
    const k2 = Kind{ .scale = 0, .precision = 4, .physical = .FIXED_LEN_BYTE_ARRAY, .byte_width = 2 };
    try testing.expectEqual(-100, statToI128(&.{ 0xff, 0x9c }, k2).?);

    // BYTE_ARRAY has the fewest bytes that hold each value.
    const kba = Kind{ .scale = 2, .precision = 9, .physical = .BYTE_ARRAY, .byte_width = 0 };
    try testing.expectEqual(-128, statToI128(&.{0x80}, kba).?);
    try testing.expectEqual(12345, statToI128(&.{ 0x30, 0x39 }, kba).?);
}

test "statToI128: bytes of any other length are no value" {
    const bytes: [40]u8 = @splat(1);
    const cases = [_]struct { physical: schema.Type, width: usize = 0, precision: i32 = 9, lens: []const usize }{
        .{ .physical = .INT32, .lens = &.{4} },
        .{ .physical = .INT64, .lens = &.{8} },
        .{ .physical = .FIXED_LEN_BYTE_ARRAY, .width = 5, .lens = &.{5} },
        .{ .physical = .FIXED_LEN_BYTE_ARRAY, .width = 16, .precision = 38, .lens = &.{16} },
        .{ .physical = .FIXED_LEN_BYTE_ARRAY, .width = 0, .lens = &.{} },
        .{ .physical = .FIXED_LEN_BYTE_ARRAY, .width = 17, .precision = 40, .lens = &.{} },
        .{ .physical = .BYTE_ARRAY, .lens = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 } },
        .{ .physical = .DOUBLE, .lens = &.{} },
    };
    for (cases) |c| for (0..bytes.len + 1) |len| {
        const kind: Kind = .{ .scale = 0, .precision = @intCast(c.precision), .physical = c.physical, .byte_width = @intCast(c.width) };
        const right = std.mem.indexOfScalar(usize, c.lens, len) != null;
        try testing.expectEqual(right, statToI128(bytes[0..len], kind) != null);
    };
}

test "kindFromSchema recognises Decimal columns" {
    var elem = schema.SchemaElement{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "amount",
        .num_children = 0,
        .converted_type = null,
        .logical_type = .{ .DECIMAL = .{ .scale = 4, .precision = 18 } },
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const k = kindFromSchema(&elem) orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(i32, 4), k.scale);
    try testing.expectEqual(@as(i32, 18), k.precision);
    try testing.expectEqual(schema.Type.INT64, k.physical);
    try testing.expectEqual(@as(u8, 0), k.byte_width); // not FLBA

    // Non-decimal logical type returns null.
    elem.logical_type = .{ .STRING = .{} };
    try testing.expectEqual(@as(?Kind, null), kindFromSchema(&elem));

    // No logical type at all → null.
    elem.logical_type = null;
    try testing.expectEqual(@as(?Kind, null), kindFromSchema(&elem));
}

test "kindFromSchema picks up FLBA byte_width" {
    const elem = schema.SchemaElement{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 9,
        .repetition_type = .OPTIONAL,
        .name = "price",
        .num_children = 0,
        .converted_type = null,
        .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 18 } },
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const k = kindFromSchema(&elem) orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(u8, 9), k.byte_width);
}

test "kindFromSchema accepts legacy ConvertedType.DECIMAL" {
    // Spark / older writers express DECIMAL via converted_type=DECIMAL
    // plus top-level scale/precision rather than via LogicalType.
    const elem = schema.SchemaElement{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "value",
        .num_children = 0,
        .converted_type = .DECIMAL,
        .logical_type = null,
        .scale = 2,
        .precision = 4,
        .field_id = null,
    };
    const k = kindFromSchema(&elem) orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(i32, 2), k.scale);
    try testing.expectEqual(@as(i32, 4), k.precision);
    try testing.expectEqual(schema.Type.INT32, k.physical);
}

test "applyScaleI128: scale 0 identity and signed scaling" {
    try testing.expectApproxEqAbs(@as(f64, 12345.0), applyScaleI128(12345, 0), 1e-9);
    try testing.expectApproxEqAbs(@as(f64, 123.45), applyScaleI128(12345, 2), 1e-9);
    try testing.expectApproxEqAbs(@as(f64, -123.45), applyScaleI128(-12345, 2), 1e-9);
}

test "applyScaleI128: out-of-table scale uses the pow fallback without trapping" {
    // pow10_f64 covers scale 0..38; scale >= len hits the std.math.pow path.
    // (Out of spec — precision/scale <= 38 — but must not index out of bounds.)
    const v = applyScaleI128(12345, 40);
    try testing.expect(v > 0 and v < 1e-30);
}
