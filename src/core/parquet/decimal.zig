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
const rle_dict = @import("encoding/rle_dict.zig");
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

/// Minimum byte width needed to store a decimal of precision `p` (1 <= p <= 38)
/// as a big-endian two's complement integer in FIXED_LEN_BYTE_ARRAY.
pub fn minBytesForPrecision(precision: i32) u8 {
    std.debug.assert(precision >= 1 and precision <= 38);
    const table = [38]u8{
        1,  1,  2,  2,  3,  3,  4,  4,  4,
        5,  5,  6,  6,  6,  7,  7,  8,  8,
        9,  9,  9,  10, 10, 11, 11, 11, 12,
        12, 13, 13, 13, 14, 14, 15, 15, 16,
        16, 16,
    };
    return table[@intCast(precision - 1)];
}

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

/// High-level entry point. Decode a DECIMAL column to a ColumnT(f64)
/// regardless of physical backing. Handles PLAIN + PLAIN_DICTIONARY
/// (the two encodings we see in practice).
///
/// `chunk` is the whole column-chunk bytes (dictionary page + data
/// pages back-to-back). `codec` is the column's compression codec.
/// `levels` carries max_def / max_rep for nullable / nested columns.
pub fn decodeColumnAsF64(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
) Error!column_view.ColumnT(f64) {
    return decodeColumnAsF64WithOptions(arena, chunk, codec, levels, num_leaves, kind, .{}, null);
}

pub fn decodeColumnAsF64WithOptions(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
    decode_options: column_mod.DecodeOptions,
    scratch: ?*column_mod.DecodeScratch,
) Error!column_view.ColumnT(f64) {
    return switch (kind.physical) {
        .INT32 => try decodeIntBacked(
            i32,
            arena,
            chunk,
            codec,
            levels,
            num_leaves,
            kind.scale,
            decode_options,
            scratch,
        ),
        .INT64 => try decodeIntBacked(
            i64,
            arena,
            chunk,
            codec,
            levels,
            num_leaves,
            kind.scale,
            decode_options,
            scratch,
        ),
        .FIXED_LEN_BYTE_ARRAY => try decodeFlbaBacked(arena, chunk, codec, levels, num_leaves, kind),
        .BYTE_ARRAY => try decodeByteArrayBacked(
            arena,
            chunk,
            codec,
            levels,
            num_leaves,
            kind.scale,
            decode_options,
            scratch,
        ),
        else => return error.UnsupportedDecimalPhysicalType,
    };
}

/// A DECIMAL column as `decodeColumnAsF64WithOptions` decodes it, plus its exact unscaled integers in `unscaled`
/// (see `column_view.ColumnT.unscaled`). The f64 view converts those same integers the same way, so it is bit for bit
/// what the f64 decode gives and filters see no change. A nested column gets no exact view: nothing exact reads one.
/// Consumer-selected exact physical view. Other consumers retain the established scaled/exact pair.
pub fn decodeAggregateColumn(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
    options: column_mod.DecodeOptions,
    scratch: ?*column_mod.DecodeScratch,
) Error!column_view.Column {
    if (options.decimal_exact_only and levels.max_rep == 0) switch (kind.physical) {
        inline .INT32, .INT64 => |phys| {
            const T = if (phys == .INT32) i32 else i64;
            var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, codec, levels, arena, options, scratch);
            const raw = try readAll(T, &reader, num_leaves);
            return @unionInit(column_view.Column, @typeName(T), .{
                .values = raw.values,
                .def_levels = raw.def_levels,
                .max_def = @intCast(levels.max_def),
                .has_nulls = raw.has_nulls,
                .unscaled = @unionInit(column_view.Exact, @typeName(T), raw.values),
            });
        },
        else => {},
    };
    return .{ .f64 = try decodeColumnExact(arena, chunk, codec, levels, num_leaves, kind, options, scratch) };
}

pub fn decodeColumnExact(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
    decode_options: column_mod.DecodeOptions,
    scratch: ?*column_mod.DecodeScratch,
) Error!column_view.ColumnT(f64) {
    if (levels.max_rep > 0) {
        return decodeColumnAsF64WithOptions(arena, chunk, codec, levels, num_leaves, kind, decode_options, scratch);
    }
    switch (kind.physical) {
        inline .INT32, .INT64 => |phys| {
            const T = if (phys == .INT32) i32 else i64;
            const Reader = column_mod.ColumnChunkReader(T);
            var reader = Reader.initWithOptions(chunk, codec, levels, arena, decode_options, scratch);
            const raw = try readAll(T, &reader, num_leaves);
            const values = try arena.alloc(f64, num_leaves);
            applyScaleSimd(T, raw.values, kind.scale, values);
            return .{
                .values = values,
                .def_levels = raw.def_levels,
                .max_def = @intCast(levels.max_def),
                .has_nulls = raw.has_nulls,
                .unscaled = @unionInit(column_view.Exact, @typeName(T), raw.values),
            };
        },
        .INT96, .FIXED_LEN_BYTE_ARRAY => {
            if (kind.physical == .INT96) {
                // Most chunks fit i64 nanoseconds. Retry at full width if any timestamp falls outside that range.
                const limit = decode_options.page_bytes_limit;
                if (int96.decodeColumnAsI64Nanos(arena, chunk, codec, levels, num_leaves, limit)) |narrow| {
                    const values = try arena.alloc(f64, narrow.values.len);
                    applyScaleSimd(i64, narrow.values, 0, values);
                    return .{
                        .values = values,
                        .def_levels = narrow.def_levels,
                        .max_def = narrow.max_def,
                        .has_nulls = narrow.has_nulls,
                        .unscaled = .{ .i64 = narrow.values },
                    };
                } else |err| if (err != error.Int96OutOfRange) return err;
            }
            const raw = try decodeColumnAsI128WithOptions(arena, chunk, codec, levels, num_leaves, kind, decode_options);
            const values = try arena.alloc(f64, raw.values.len);
            for (raw.values, values) |v, *o| o.* = applyScaleI128(v, kind.scale);
            return .{
                .values = values,
                .def_levels = raw.def_levels,
                .max_def = raw.max_def,
                .has_nulls = raw.has_nulls,
                .unscaled = .{ .i128 = raw.values },
            };
        },
        .BYTE_ARRAY => {
            var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
                chunk,
                codec,
                levels,
                arena,
                decode_options,
                scratch,
            );
            const raw = try readAll([]const u8, &reader, num_leaves);
            const max_def: u32 = @intCast(levels.max_def);
            const values = try arena.alloc(f64, num_leaves);
            const unscaled = try arena.alloc(i128, num_leaves);
            for (raw.values, values, unscaled, 0..) |b, *v, *u, i| {
                const present = if (raw.def_levels) |dl| dl[i] >= max_def else true;
                if (!present) {
                    v.* = 0.0;
                    u.* = 0;
                    continue;
                }
                if (b.len > MAX_FLBA_BYTE_WIDTH) return error.DecimalByteWidthTooLarge;
                u.* = flbaToI128(b);
                v.* = applyScaleI128(u.*, kind.scale);
            }
            return .{
                .values = values,
                .def_levels = raw.def_levels,
                .max_def = max_def,
                .has_nulls = raw.has_nulls,
                .unscaled = .{ .i128 = unscaled },
            };
        },
        else => return error.UnsupportedDecimalPhysicalType,
    }
}

/// `col`, a DECIMAL column's unscaled integers (`ColumnT(i128)` as `decodeColumnAsI128` decodes an INT32/INT64-backed
/// chunk, or `ColumnT(i64)` as a CSV parse holds them), as the f64 column `decodeColumnAsF64` decodes from that chunk:
/// the same conversion per value (an exact integer rounded to f64, then divided by 10^scale), so the same bits,
/// without decoding the chunk a second time.
pub fn scaledF64FromInt(
    arena: std.mem.Allocator,
    col: anytype,
    scale: i32,
) Error!column_view.ColumnT(f64) {
    // The values came from i32/i64, so they convert through i64: an i128 conversion is a library call per value.
    const values = try arena.alloc(f64, col.values.len);
    var i: usize = 0;
    if (scale > 0 and scale < pow10_f64.len) {
        const LANES = 8;
        const divisor: @Vector(LANES, f64) = @splat(pow10_f64[@intCast(scale)]);
        while (i + LANES <= values.len) : (i += LANES) {
            var iv: @Vector(LANES, i64) = undefined;
            inline for (0..LANES) |l| iv[l] = @intCast(col.values[i + l]);
            const fv: @Vector(LANES, f64) = @floatFromInt(iv);
            values[i..][0..LANES].* = fv / divisor;
        }
    }
    for (i..values.len) |j| values[j] = applyScaleInt(i64, @intCast(col.values[j]), scale);
    return .{ .values = values, .def_levels = col.def_levels, .max_def = col.max_def, .has_nulls = col.has_nulls };
}

const column_mod = @import("column.zig");

/// Decode a DECIMAL column to its **unscaled integers** widened to i128
/// (no scale applied) — the lossless representation the re-encode path
/// carries so a filtered/projected decimal survives as DECIMAL, not
/// DOUBLE. Mirror of `decodeColumnAsF64` minus the scale-apply. Wired
/// for INT32/INT64 (D1), FIXED_LEN_BYTE_ARRAY (D2), and BYTE_ARRAY (C1).
pub fn decodeColumnAsI128(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
) Error!column_view.ColumnT(i128) {
    return decodeColumnAsI128WithOptions(arena, chunk, codec, levels, num_leaves, kind, .{});
}

pub fn decodeColumnAsI128WithOptions(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
    decode_options: column_mod.DecodeOptions,
) Error!column_view.ColumnT(i128) {
    if (kind.precision > 38) return error.UnsupportedDecimalPrecision;
    return switch (kind.physical) {
        .INT32 => try decodeIntBackedI128(i32, arena, chunk, codec, levels, num_leaves, decode_options),
        .INT64 => try decodeIntBackedI128(i64, arena, chunk, codec, levels, num_leaves, decode_options),
        .FIXED_LEN_BYTE_ARRAY => try decodeFlbaBackedI128(
            arena,
            chunk,
            codec,
            levels,
            num_leaves,
            kind,
            decode_options.page_bytes_limit,
        ),
        .BYTE_ARRAY => try decodeByteArrayBackedI128(arena, chunk, codec, levels, num_leaves, decode_options, null),
        .INT96 => try int96.decodeColumnAsI128Nanos(
            arena,
            chunk,
            codec,
            levels,
            num_leaves,
            decode_options.page_bytes_limit,
        ),
        else => error.UnsupportedDecimalPhysicalType,
    };
}

fn decodeIntBackedI128(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    decode_options: column_mod.DecodeOptions,
) Error!column_view.ColumnT(i128) {
    // The lossless lane carries no repetition levels.
    if (levels.max_rep > 0) return error.ShortDecode;
    // Decode the raw ints exactly as the f64 path does, but keep them as
    // integers (widened to i128) — no scale divide.
    var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, codec, levels, arena, decode_options, null);
    const raw = try readAll(T, &reader, num_leaves);

    const values = try arena.alloc(i128, num_leaves);
    for (raw.values, 0..) |v, i| values[i] = @intCast(v);

    return .{
        .values = values,
        .def_levels = raw.def_levels,
        .max_def = @intCast(levels.max_def),
        .has_nulls = raw.has_nulls,
    };
}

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

fn decodeIntBacked(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    scale: i32,
    decode_options: column_mod.DecodeOptions,
    scratch: ?*column_mod.DecodeScratch,
) Error!column_view.ColumnT(f64) {
    var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, codec, levels, arena, decode_options, scratch);
    const raw = try readAll(T, &reader, num_leaves);

    // Apply scale into a new f64 buffer.
    const values = try arena.alloc(f64, num_leaves);
    applyScaleSimd(T, raw.values, scale, values);

    return .{
        .values = values,
        .def_levels = raw.def_levels,
        .max_def = @intCast(levels.max_def),
        .rep_levels = raw.rep_levels,
        .max_rep = @intCast(levels.max_rep),
        .has_nulls = raw.has_nulls,
    };
}

// ----- BYTE_ARRAY-backed -----
//
// Each value is a length-prefixed byte string of big-endian two's-
// complement. ColumnChunkReader([]const u8) already speaks BYTE_ARRAY
// (PLAIN length-prefix + PLAIN_DICTIONARY + DELTA_*), so we lean on
// it for the wire-format work and apply the scale conversion in a
// second pass. Variable-width per row means each slice can be 0..16
// bytes; we cap at MAX_FLBA_BYTE_WIDTH per the i128 ceiling.

fn decodeByteArrayBacked(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    scale: i32,
    decode_options: column_mod.DecodeOptions,
    scratch: ?*column_mod.DecodeScratch,
) Error!column_view.ColumnT(f64) {
    var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        chunk,
        codec,
        levels,
        arena,
        decode_options,
        scratch,
    );
    const raw = try readAll([]const u8, &reader, num_leaves);

    const max_def: u32 = @intCast(levels.max_def);
    const values = try arena.alloc(f64, num_leaves);
    for (raw.values, 0..) |s, i| {
        // Null slot: leave 0.0; aggregators consult def_levels.
        if (raw.def_levels) |dl| {
            if (dl[i] < max_def) {
                values[i] = 0.0;
                continue;
            }
        }
        if (s.len > MAX_FLBA_BYTE_WIDTH) return error.DecimalByteWidthTooLarge;
        values[i] = applyScaleI128(flbaToI128(s), scale);
    }

    return .{
        .values = values,
        .def_levels = raw.def_levels,
        .max_def = @intCast(levels.max_def),
        .rep_levels = raw.rep_levels,
        .max_rep = @intCast(levels.max_rep),
        .has_nulls = raw.has_nulls,
    };
}

fn decodeByteArrayBackedI128(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    decode_options: column_mod.DecodeOptions,
    scratch: ?*column_mod.DecodeScratch,
) Error!column_view.ColumnT(i128) {
    if (levels.max_rep > 0) return error.ShortDecode;
    var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        chunk,
        codec,
        levels,
        arena,
        decode_options,
        scratch,
    );
    const raw = try readAll([]const u8, &reader, num_leaves);
    const max_def: u32 = @intCast(levels.max_def);
    const values = try arena.alloc(i128, num_leaves);
    for (raw.values, values, 0..) |b, *v, i| {
        const present = if (raw.def_levels) |dl| dl[i] >= max_def else true;
        if (!present) {
            v.* = 0;
            continue;
        }
        if (b.len > MAX_FLBA_BYTE_WIDTH) return error.DecimalByteWidthTooLarge;
        v.* = flbaToI128(b);
    }
    return .{
        .values = values,
        .def_levels = raw.def_levels,
        .max_def = max_def,
        .has_nulls = raw.has_nulls,
    };
}

// ----- FIXED_LEN_BYTE_ARRAY-backed -----
//
// FLBA isn't wired through ColumnChunkReader (the generic-on-T
// reader only knows i32/i64/f32/f64/bool/[]const u8). Walk pages
// directly here; the surface is small.

/// Decode an FLBA-backed DECIMAL column to its raw unscaled i128 values
/// (no scale applied). The f64 lane scales the result afterward; the
/// lossless re-encode lane (`decodeColumnAsI128`) uses it directly — so
/// the page/dict/BSS walking lives in one place.
fn decodeFlbaBackedI128(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
    byte_limit: usize,
) Error!column_view.ColumnT(i128) {
    if (kind.byte_width == 0 or kind.byte_width > MAX_FLBA_BYTE_WIDTH) {
        return error.DecimalByteWidthTooLarge;
    }
    const bw: usize = kind.byte_width;

    const values = try arena.alloc(i128, num_leaves);

    var def_levels_buf: ?[]u32 = null;
    var rep_levels_buf: ?[]u32 = null;
    if (levels.max_def > 0) def_levels_buf = try arena.alloc(u32, num_leaves);
    if (levels.max_rep > 0) rep_levels_buf = try arena.alloc(u32, num_leaves);

    // Cached dict (raw i128 from the DICTIONARY_PAGE so data-page index
    // resolution is direct).
    var dict_i128: ?[]const i128 = null;

    var pr = page_mod.PageReader.init(chunk, codec, arena);
    pr.byte_limit = byte_limit;
    var written: usize = 0;
    var has_nulls = false;
    var data_seen = false;

    while (try pr.next()) |pg| {
        switch (pg.header.type) {
            .DICTIONARY_PAGE => {
                if (dict_i128 != null or data_seen) return error.UnexpectedDictionaryPage;
                const dh = pg.header.dictionary_page_header orelse return error.UnexpectedPage;
                if (dh.encoding != .PLAIN and dh.encoding != .PLAIN_DICTIONARY) return error.UnsupportedEncoding;
                const dict_count: usize = @intCast(dh.num_values);
                const expected_bytes = dict_count * bw;
                if (pg.bytes.len < expected_bytes) return error.ShortDecode;
                const dict = try arena.alloc(i128, dict_count);
                for (0..dict_count) |i| {
                    const off = i * bw;
                    dict[i] = flbaToI128(pg.bytes[off .. off + bw]);
                }
                dict_i128 = dict;
            },
            .DATA_PAGE, .DATA_PAGE_V2 => {
                data_seen = true;
                try decodeFlbaDataPage(
                    pg,
                    bw,
                    dict_i128,
                    levels,
                    values,
                    def_levels_buf,
                    rep_levels_buf,
                    &written,
                    &has_nulls,
                );
            },
            .INDEX_PAGE => continue,
        }
    }

    if (written != num_leaves) return error.ShortDecode;

    return .{
        .values = values,
        .def_levels = def_levels_buf,
        .max_def = @intCast(levels.max_def),
        .rep_levels = rep_levels_buf,
        .max_rep = @intCast(levels.max_rep),
        .has_nulls = has_nulls,
    };
}

/// f64 wrapper over `decodeFlbaBackedI128`: apply scale per value. The
/// results are bit-identical to the old inline-scale path (same
/// `applyScaleI128`), only the scale is applied once at the end.
fn decodeFlbaBacked(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    kind: Kind,
) Error!column_view.ColumnT(f64) {
    const raw = try decodeFlbaBackedI128(arena, chunk, codec, levels, num_leaves, kind, std.math.maxInt(usize));
    const out = try arena.alloc(f64, raw.values.len);
    for (raw.values, 0..) |v, i| out[i] = applyScaleI128(v, kind.scale);
    return .{
        .values = out,
        .def_levels = raw.def_levels,
        .max_def = raw.max_def,
        .rep_levels = raw.rep_levels,
        .max_rep = raw.max_rep,
        .has_nulls = raw.has_nulls,
    };
}

fn decodeFlbaDataPage(
    pg: page_mod.Page,
    byte_width: usize,
    dict_i128: ?[]const i128,
    levels: schema.Levels,
    values_out: []i128,
    def_levels_buf: ?[]u32,
    rep_levels_buf: ?[]u32,
    written: *usize,
    has_nulls: *bool,
) Error!void {
    // Page-header-level metadata varies between V1 and V2.
    var page_num_values: usize = 0;
    var encoding: schema.Encoding = .PLAIN;
    if (pg.header.type == .DATA_PAGE) {
        const dph = pg.header.data_page_header orelse return error.UnexpectedPage;
        try page_mod.checkV1LevelEncodings(dph, levels);
        page_num_values = @intCast(dph.num_values);
        encoding = dph.encoding;
    } else { // DATA_PAGE_V2
        const dph = pg.header.data_page_header_v2 orelse return error.UnexpectedPage;
        page_num_values = @intCast(dph.num_values);
        encoding = dph.encoding;
    }
    // The output buffers are sized from the chunk's num_values; a page claiming more than is left would write past
    // them.
    if (page_num_values > values_out.len - written.*) return error.ShortDecode;

    // Extract rep/def level slices (if any) and the values payload.
    var values_bytes = pg.bytes;
    if (pg.header.type == .DATA_PAGE) {
        // V1: levels are RLE-prefixed at the start of the page bytes.
        if (levels.max_rep > 0) {
            if (values_bytes.len < 4) return error.UnexpectedEndOfChunk;
            const rep_len: usize = std.mem.readInt(u32, values_bytes[0..4], .little);
            if (rep_len > values_bytes.len - 4) return error.UnexpectedEndOfChunk;
            const rep_bytes = values_bytes[4 .. 4 + rep_len];
            try decodeLevels(rep_bytes, @intCast(levels.max_rep), page_num_values, rep_levels_buf, written.*);
            values_bytes = values_bytes[4 + rep_len ..];
        }
        if (levels.max_def > 0) {
            if (values_bytes.len < 4) return error.UnexpectedEndOfChunk;
            const def_len: usize = std.mem.readInt(u32, values_bytes[0..4], .little);
            if (def_len > values_bytes.len - 4) return error.UnexpectedEndOfChunk;
            const def_bytes = values_bytes[4 .. 4 + def_len];
            try decodeLevels(def_bytes, @as(u32, @intCast(levels.max_def)), page_num_values, def_levels_buf, written.*);
            values_bytes = values_bytes[4 + def_len ..];
        }
    } else {
        // V2: levels are at fixed offsets per the page header, never
        // RLE-prefixed by a u32. PageReader has already laid them out
        // contiguous with the values. Mirror the V1 framing for
        // simplicity: assume PageReader exposes the same `pg.bytes`
        // layout for V2 with explicit byte lengths from the v2 header.
        const v2 = pg.header.data_page_header_v2 orelse return error.UnexpectedPage;
        const rep_len: usize = @intCast(v2.repetition_levels_byte_length);
        const def_len: usize = @intCast(v2.definition_levels_byte_length);
        if (rep_len + def_len > values_bytes.len) return error.UnexpectedEndOfChunk;
        if (levels.max_rep > 0 and rep_len > 0) {
            try decodeLevels(values_bytes[0..rep_len], @as(u32, @intCast(levels.max_rep)), page_num_values, rep_levels_buf, written.*);
        }
        // Without level bytes the def levels would be left unwritten; an empty page is the only legitimate case.
        if (levels.max_def > 0 and def_len == 0 and page_num_values > 0) return error.ShortDecode;
        if (levels.max_rep > 0 and rep_len == 0 and page_num_values > 0) return error.ShortDecode;
        if (levels.max_def > 0 and def_len > 0) {
            try decodeLevels(values_bytes[rep_len .. rep_len + def_len], @as(u32, @intCast(levels.max_def)), page_num_values, def_levels_buf, written.*);
        }
        values_bytes = values_bytes[rep_len + def_len ..];
    }

    // num_present: how many non-null slots this page contributes. For
    // OPTIONAL/REPEATED columns that's def_levels filtered to max_def;
    // for REQUIRED it's just page_num_values.
    const num_present: usize = if (def_levels_buf) |dl| blk: {
        var c: usize = 0;
        for (dl[written.* .. written.* + page_num_values]) |d| if (d == levels.max_def) {
            c += 1;
        };
        break :blk c;
    } else page_num_values;

    if (num_present < page_num_values) {
        has_nulls.* = true;
    }

    switch (encoding) {
        .PLAIN => {
            const expected = num_present * byte_width;
            if (values_bytes.len < expected) return error.ShortDecode;
            if (def_levels_buf) |dl| {
                // Sparse path: emit zeros for null slots (the zero is
                // harmless; the aggregator inspects def_levels).
                var raw_pos: usize = 0;
                for (0..page_num_values) |i| {
                    const idx = written.* + i;
                    if (dl[idx] == levels.max_def) {
                        const off = raw_pos * byte_width;
                        values_out[idx] = flbaToI128(values_bytes[off .. off + byte_width]);
                        raw_pos += 1;
                    } else {
                        values_out[idx] = 0;
                    }
                }
            } else {
                for (0..page_num_values) |i| {
                    const off = i * byte_width;
                    values_out[written.* + i] = flbaToI128(values_bytes[off .. off + byte_width]);
                }
            }
        },
        .PLAIN_DICTIONARY, .RLE_DICTIONARY => {
            const dict = dict_i128 orelse return error.DictionaryMissing;
            // Data page: [bit_width: u8][hybrid_rle indices]
            if (values_bytes.len == 0) return error.ShortDecode;
            const bit_width = values_bytes[0];
            if (bit_width > 32) return error.UnsupportedEncoding;
            var idx_dec = hybrid_rle.HybridRleDecoder.init(values_bytes[1..], bit_width);
            // Decode num_present indices into a scratch buffer, then
            // scatter into values_out respecting def_levels.
            var idx_buf: [256]u32 = undefined;
            var present_decoded: usize = 0;
            var page_pos: usize = 0; // position within this page's slots
            while (present_decoded < num_present) {
                const want = @min(num_present - present_decoded, idx_buf.len);
                const n = idx_dec.decode(idx_buf[0..want]) catch return error.ShortDecode;
                if (n == 0) return error.ShortDecode;
                if (def_levels_buf) |dl| {
                    // Map the next `n` present indices into the next
                    // page slots where def_level == max_def.
                    var k: usize = 0;
                    while (k < n) {
                        // Find the next present slot in this page
                        while (page_pos < page_num_values and dl[written.* + page_pos] != levels.max_def) {
                            values_out[written.* + page_pos] = 0;
                            page_pos += 1;
                        }
                        if (page_pos >= page_num_values) return error.ShortDecode;
                        if (idx_buf[k] >= dict.len) return error.UnexpectedPage;
                        values_out[written.* + page_pos] = dict[idx_buf[k]];
                        page_pos += 1;
                        k += 1;
                    }
                } else {
                    // Dense path: indices map 1:1 to output slots.
                    for (0..n) |k| {
                        if (idx_buf[k] >= dict.len) return error.UnexpectedPage;
                        values_out[written.* + present_decoded + k] = dict[idx_buf[k]];
                    }
                }
                present_decoded += n;
            }
            // Finish any trailing null slots after the last present index.
            if (def_levels_buf) |dl| {
                while (page_pos < page_num_values) {
                    if (dl[written.* + page_pos] != levels.max_def) {
                        values_out[written.* + page_pos] = 0;
                    }
                    page_pos += 1;
                }
            }
        },
        .BYTE_STREAM_SPLIT => {
            // The values region is `byte_width` contiguous byte-planes of N
            // bytes each (N = num_present); value i's byte j lives at
            // `values_bytes[j*N + i]`. Gather each value's bytes into a small
            // stack buffer (decimal is ≤16 bytes) — same big-endian order the
            // PLAIN branch hands to flbaToI128 — so no allocation needed.
            if (byte_width == 0 or byte_width > 32) return error.UnsupportedDecimalEncoding;
            const expected = num_present * byte_width;
            if (values_bytes.len < expected) return error.ShortDecode;
            var tmp: [32]u8 = undefined;
            if (def_levels_buf) |dl| {
                var raw_pos: usize = 0;
                for (0..page_num_values) |i| {
                    const idx = written.* + i;
                    if (dl[idx] == levels.max_def) {
                        for (0..byte_width) |j| tmp[j] = values_bytes[j * num_present + raw_pos];
                        values_out[idx] = flbaToI128(tmp[0..byte_width]);
                        raw_pos += 1;
                    } else {
                        values_out[idx] = 0;
                    }
                }
            } else {
                for (0..page_num_values) |i| {
                    for (0..byte_width) |j| tmp[j] = values_bytes[j * num_present + i];
                    values_out[written.* + i] = flbaToI128(tmp[0..byte_width]);
                }
            }
        },
        else => return error.UnsupportedEncoding,
    }

    written.* += page_num_values;
}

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

// ----- Integration: real parquet-testing decimal fixtures -----
//
// The apache/parquet-testing repo (vendored at data/parquet-testing/)
// ships canonical decimal fixtures written by Spark. Each holds 24
// values 1.00..24.00 (scale=2, sum=300.00). We decode them through
// the same decodeColumnAsF64 path the consumer uses and assert the
// values + sum match.

const metadata = @import("metadata.zig");
const readFileSlice = metadata.readFileSlice;

fn checkDecimalFixture(
    fixture_path: []const u8,
    expected_physical: schema.Type,
    expected_precision: i32,
    expected_byte_width: u8,
) !void {
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    try testing.expect(meta.row_groups.items.len >= 1);
    const rg0 = &meta.row_groups.items[0];
    try testing.expect(rg0.columns.items.len >= 1);
    const col = rg0.columns.items[0].meta_data.?;

    // Recognise the column as DECIMAL.
    const path: [1][]const u8 = .{"value"};
    const elem = meta.settledSchema(&path) orelse return error.SchemaLookupFailed;
    const kind = kindFromSchema(&elem) orelse return error.NotRecognisedAsDecimal;

    try testing.expectEqual(expected_physical, kind.physical);
    try testing.expectEqual(expected_precision, kind.precision);
    try testing.expectEqual(@as(i32, 2), kind.scale);
    try testing.expectEqual(expected_byte_width, kind.byte_width);

    // Decode.
    const chunk_start: usize = if (col.dictionary_page_offset) |dp| @intCast(dp) else @intCast(col.data_page_offset);
    const chunk_len: usize = @intCast(col.total_compressed_size);
    const chunk = file_bytes[chunk_start .. chunk_start + chunk_len];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(&path);
    const n_leaves: usize = @intCast(col.num_values);
    const column = try decodeColumnAsI128WithOptions(arena.allocator(), chunk, col.codec, levels, n_leaves, kind, .{});

    try testing.expectEqual(@as(usize, 24), column.values.len);

    var sum: f64 = 0;
    var i: usize = 0;
    while (i < column.values.len) : (i += 1) {
        const present = if (column.def_levels) |dl|
            dl[i] == column.max_def
        else
            true;
        if (!present) continue;
        sum += applyScaleI128(column.values[i], kind.scale);
    }
    // Sum of 1..24 = 300.
    try testing.expectApproxEqAbs(@as(f64, 300.0), sum, 1e-9);

    // Spot-check that values 1.00..24.00 are all present (we don't
    // know the iteration order pre-emptively if reorderings could
    // exist — these fixtures are sequential in row order, so verify).
    i = 0;
    while (i < column.values.len) : (i += 1) {
        try testing.expectEqual(@as(i128, @intCast((i + 1) * 100)), column.values[i]);
        const expected = @as(f64, @floatFromInt(i + 1));
        try testing.expectApproxEqAbs(expected, applyScaleI128(column.values[i], kind.scale), 1e-9);
    }
}

test "decode int32-backed decimal fixture (precision=4, scale=2)" {
    try checkDecimalFixture(
        "data/parquet-testing/data/int32_decimal.parquet",
        .INT32,
        4,
        0,
    );
}

test "decode int64-backed decimal fixture (precision=10, scale=2)" {
    try checkDecimalFixture(
        "data/parquet-testing/data/int64_decimal.parquet",
        .INT64,
        10,
        0,
    );
}

test "decode fixed-length-byte-array-backed decimal fixture (precision=25, scale=2)" {
    try checkDecimalFixture(
        "data/parquet-testing/data/fixed_length_decimal.parquet",
        .FIXED_LEN_BYTE_ARRAY,
        25,
        11,
    );
}

test "decode legacy fixed-length-byte-array-backed decimal fixture (precision=13, scale=2)" {
    try checkDecimalFixture(
        "data/parquet-testing/data/fixed_length_decimal_legacy.parquet",
        .FIXED_LEN_BYTE_ARRAY,
        13,
        6,
    );
}

test "decode byte-array-backed decimal fixture (precision=4, scale=2)" {
    // BYTE_ARRAY-backed Decimal uses length-prefixed big-endian two's-
    // complement bytes (length per value varies but each ≤ 16 bytes
    // for precision ≤ 38). Same fixture pattern: 24 values 1..24.
    try checkDecimalFixture(
        "data/parquet-testing/data/byte_array_decimal.parquet",
        .BYTE_ARRAY,
        4,
        0, // type_length not set for BYTE_ARRAY
    );
}

test "applyScaleI128: scale 0 identity and signed scaling" {
    try testing.expectApproxEqAbs(@as(f64, 12345.0), applyScaleI128(12345, 0), 1e-9);
    try testing.expectApproxEqAbs(@as(f64, 123.45), applyScaleI128(12345, 2), 1e-9);
    try testing.expectApproxEqAbs(@as(f64, -123.45), applyScaleI128(-12345, 2), 1e-9);
}

test "decodeColumnAsI128 returns exact unscaled integers (int64 fixture)" {
    // int64_decimal.parquet holds 24 values 1.00..24.00 (scale 2), so the
    // unscaled integers are 100..2400. The lossless lane must return those
    // exactly — no f64, no scale-apply.
    const fixture_path = "data/parquet-testing/data/int64_decimal.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    const col = meta.row_groups.items[0].columns.items[0].meta_data.?;
    const path: [1][]const u8 = .{"value"};
    const elem = meta.settledSchema(&path) orelse return error.SchemaLookupFailed;
    const kind = kindFromSchema(&elem) orelse return error.NotRecognisedAsDecimal;

    const chunk_start: usize = if (col.dictionary_page_offset) |dp| @intCast(dp) else @intCast(col.data_page_offset);
    const chunk = file_bytes[chunk_start .. chunk_start + @as(usize, @intCast(col.total_compressed_size))];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(&path);
    const column = try decodeColumnAsI128WithOptions(arena.allocator(), chunk, col.codec, levels, @intCast(col.num_values), kind, .{});

    try testing.expectEqual(@as(usize, 24), column.values.len);
    for (column.values, 0..) |v, i| {
        try testing.expectEqual(@as(i128, @intCast((i + 1) * 100)), v);
    }
}

test "decodeColumnAsI128 returns exact unscaled integers (byte_array fixture)" {
    const fixture_path = "data/parquet-testing/data/byte_array_decimal.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    const col = meta.row_groups.items[0].columns.items[0].meta_data.?;
    const path: [1][]const u8 = .{"value"};
    const elem = meta.settledSchema(&path) orelse return error.SchemaLookupFailed;
    const kind = kindFromSchema(&elem) orelse return error.NotRecognisedAsDecimal;

    const chunk_start: usize = if (col.dictionary_page_offset) |dp| @intCast(dp) else @intCast(col.data_page_offset);
    const chunk = file_bytes[chunk_start .. chunk_start + @as(usize, @intCast(col.total_compressed_size))];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(&path);
    const column = try decodeColumnAsI128WithOptions(arena.allocator(), chunk, col.codec, levels, @intCast(col.num_values), kind, .{});

    try testing.expectEqual(@as(usize, 24), column.values.len);
    for (column.values, 0..) |v, i| {
        try testing.expectEqual(@as(i128, @intCast((i + 1) * 100)), v);
    }
}

test "decodeColumnAsI128 rejects precision > 38" {
    const kind: Kind = .{
        .scale = 2,
        .precision = 39,
        .physical = .BYTE_ARRAY,
        .byte_width = 0,
    };
    const dummy_chunk = [_]u8{0};
    const levels: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    try testing.expectError(
        error.UnsupportedDecimalPrecision,
        decodeColumnAsI128WithOptions(testing.allocator, &dummy_chunk, .UNCOMPRESSED, levels, 0, kind, .{}),
    );
}

test "minBytesForPrecision covers boundaries" {
    try testing.expectEqual(@as(u8, 1), minBytesForPrecision(1));
    try testing.expectEqual(@as(u8, 1), minBytesForPrecision(2));
    try testing.expectEqual(@as(u8, 2), minBytesForPrecision(3));
    try testing.expectEqual(@as(u8, 2), minBytesForPrecision(4));
    try testing.expectEqual(@as(u8, 4), minBytesForPrecision(9));
    try testing.expectEqual(@as(u8, 5), minBytesForPrecision(10));
    try testing.expectEqual(@as(u8, 8), minBytesForPrecision(18));
    try testing.expectEqual(@as(u8, 9), minBytesForPrecision(19));
    try testing.expectEqual(@as(u8, 16), minBytesForPrecision(38));
}

test "applyScaleI128: out-of-table scale uses the pow fallback without trapping" {
    // pow10_f64 covers scale 0..38; scale >= len hits the std.math.pow path.
    // (Out of spec — precision/scale <= 38 — but must not index out of bounds.)
    const v = applyScaleI128(12345, 40);
    try testing.expect(v > 0 and v < 1e-30);
}

test "scaledF64FromInt matches decodeColumnAsF64 bit for bit" {
    var prng = std.Random.DefaultPrng.init(0xdec);
    const r = prng.random();
    inline for (.{ i32, i64 }) |T| {
        for ([_]i32{ 0, 2, 7, 15 }) |scale| {
            var raw: [1000]T = undefined;
            for (&raw) |*v| v.* = r.int(T);
            var want: [1000]f64 = undefined;
            applyScaleSimd(T, &raw, scale, &want);
            var wide: [1000]i128 = undefined;
            for (raw, &wide) |v, *w| w.* = v;
            const got = try scaledF64FromInt(testing.allocator, column_view.ColumnT(i128){ .values = &wide }, scale);
            defer testing.allocator.free(got.values);
            for (want, got.values) |a, b| try testing.expectEqual(@as(u64, @bitCast(a)), @as(u64, @bitCast(b)));
        }
    }
}

/// A chunk of uncompressed pages: `true` a PLAIN dictionary page of `n` entries, `false` a V1 data page of `n`
/// RLE_DICTIONARY indices; each with `body`.
fn chunkForTest(arena: std.mem.Allocator, pages: []const struct { bool, i32, []const u8 }) ![]const u8 {
    const thrift = @import("../thrift.zig");
    var chunk: std.ArrayList(u8) = .empty;
    for (pages) |pg| {
        const dictionary, const n, const body = pg;
        const header = schema.PageHeader{
            .type = if (dictionary) .DICTIONARY_PAGE else .DATA_PAGE,
            .uncompressed_page_size = @intCast(body.len),
            .compressed_page_size = @intCast(body.len),
            .crc = null,
            .data_page_header = if (dictionary) null else .{
                .num_values = n,
                .encoding = .RLE_DICTIONARY,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
            .dictionary_page_header = if (!dictionary)
                null
            else
                .{ .num_values = n, .encoding = .PLAIN, .is_sorted = null },
            .data_page_header_v2 = null,
        };
        var w = thrift.Writer.init(arena);
        try header.write(&w);
        try chunk.appendSlice(arena, w.bytes());
        try chunk.appendSlice(arena, body);
    }
    return chunk.items;
}

test "a second FLBA DECIMAL dictionary page, after data or after the first, is a corrupt chunk" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const dict: [8]u8 = @splat(0); // two 4-byte entries
    const data = [_]u8{ 1, 2 << 1, 0 };
    const levels: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    const kind: Kind = .{ .scale = 2, .precision = 9, .physical = .FIXED_LEN_BYTE_ARRAY, .byte_width = 4 };
    const dict_page = .{ true, 2, @as([]const u8, &dict) };
    const data_page = .{ false, 2, @as([]const u8, &data) };
    const back_to_back = try chunkForTest(a, &.{ dict_page, dict_page, data_page });
    const twice = decodeColumnAsI128WithOptions(a, back_to_back, .UNCOMPRESSED, levels, 2, kind, .{});
    try testing.expectError(error.UnexpectedDictionaryPage, twice);
    const after_data = try chunkForTest(a, &.{ dict_page, data_page, dict_page, data_page });
    const late = decodeColumnAsI128WithOptions(a, after_data, .UNCOMPRESSED, levels, 4, kind, .{});
    try testing.expectError(error.UnexpectedDictionaryPage, late);
    const good = try chunkForTest(a, &.{ .{ true, 2, &dict }, .{ false, 2, &data } });
    _ = try decodeColumnAsI128WithOptions(a, good, .UNCOMPRESSED, levels, 2, kind, .{});
}

test "decimal: INT32/INT64 backings decode round-trip through the encoder" {
    const encoder = @import("../writer/encoder.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    { // INT32-backed, scale 2 -> raw / 100
        const raw = [_]i32{ 12345, -6789, 100, 0, 999999 };
        const elem = schema.SchemaElement{
            .type = .INT32,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = "value",
            .num_children = 0,
            .converted_type = .DECIMAL,
            .logical_type = null,
            .scale = 2,
            .precision = 9,
            .field_id = null,
        };
        const enc = try encoder.encodeColumn(arena, .{
            .values = .{ .i32 = .{ .values = &raw } },
            .schema_elem = &elem,
            .path_in_schema = &[_][]const u8{"value"},
            .codec = .UNCOMPRESSED,
        });
        const kind = kindFromSchema(&elem).?;
        const col = try decodeColumnAsF64(arena, enc.bytes, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, raw.len, kind);
        const want = [_]f64{ 123.45, -67.89, 1.00, 0.0, 9999.99 };
        try testing.expectEqual(want.len, col.values.len);
        for (want, col.values) |w, g| try testing.expectApproxEqAbs(w, g, 1e-9);
    }

    { // INT64-backed, scale 3
        const raw = [_]i64{ 1000, -250, 0, 123456789 };
        const elem = schema.SchemaElement{
            .type = .INT64,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = "value",
            .num_children = 0,
            .converted_type = .DECIMAL,
            .logical_type = null,
            .scale = 3,
            .precision = 18,
            .field_id = null,
        };
        const enc = try encoder.encodeColumn(arena, .{
            .values = .{ .i64 = .{ .values = &raw } },
            .schema_elem = &elem,
            .path_in_schema = &[_][]const u8{"value"},
            .codec = .UNCOMPRESSED,
        });
        const kind = kindFromSchema(&elem).?;
        const col = try decodeColumnAsF64(arena, enc.bytes, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, raw.len, kind);
        const want = [_]f64{ 1.0, -0.25, 0.0, 123456.789 };
        try testing.expectEqual(want.len, col.values.len);
        for (want, col.values) |w, g| try testing.expectApproxEqAbs(w, g, 1e-6);
    }
}
