//! A decoded column as its reader hands it on: values, levels, codes with their dictionary, exact DECIMAL integers.
//!
//! The Parquet readers fill it; the writers, the filters and the expressions read it.

const std = @import("std");

/// A DECIMAL column's exact unscaled integers at the width they were decoded at, so an INT32/INT64-backed decimal
/// borrows the decoder's own buffer rather than a widened copy.
pub const Exact = union(enum) {
    i32: []const i32,
    i64: []const i64,
    i128: []const i128,

    pub fn at(self: Exact, i: usize) i128 {
        return switch (self) {
            inline else => |v| v[i],
        };
    }
};

/// Per-column view of decoded values + null mask + (for nested
/// columns) repetition levels.
///
/// For flat / struct-of-primitive columns: `rep_levels == null`,
/// `max_rep == 0`. Each leaf value corresponds 1:1 to a logical row.
///
/// For nested columns (list/map): `rep_levels` non-null. Each value
/// is a leaf (which may have multiple leaves per logical row). A
/// logical row starts at every position where `rep_levels[i] == 0`.
/// Higher rep values mean "continuation of this row at depth N."
pub fn ColumnT(comptime T: type) type {
    return struct {
        values: []const T,
        /// Null when no leaf in this column is null — either because
        /// the source is REQUIRED at every level (max_def == 0), or
        /// because `--fast-levels` proved an OPTIONAL column all-present
        /// and never materialised its levels. Both mean the same thing
        /// to every reader: no null rows, so `max_def` may be > 0 here.
        /// Otherwise length == values.len; entry < max_def → leaf null.
        def_levels: ?[]const u32 = null,
        max_def: u32 = 0,
        /// Null when max_rep == 0. Otherwise length == values.len.
        rep_levels: ?[]const u32 = null,
        max_rep: u32 = 0,
        has_nulls: bool = false,
        /// A dictionary-encoded view of the same rows. When non-null, `codes[i]` indexes
        /// `dict` for row i (0 at null rows, which `def_levels` marks). `values` may then be empty: such a column
        /// is only handed to consumers that read codes (see `consumer.scanRGForAgg`), or materialized first.
        codes: ?[]const u32 = null,
        dict: []const T = &.{},
        /// Non-null when only the levels were decoded (no values, no codes) for this many rows (including 0).
        /// With `hist` set, the column was folded straight into a histogram over `dict` (no levels either).
        levels_only_rows: ?usize = null,
        hist: ?[]const u64 = null,
        /// With `hist`, for a GROUP BY key: each dictionary entry's first row, `maxInt(u32)` for an entry no row holds.
        hist_first: ?[]const u32 = null,
        /// A DECIMAL column's exact unscaled integers, row for row with `values` (the f64 view); filters compare
        /// these. Only set on a decoded decimal; anything that moves rows (gather, selection) must move these too or
        /// drop them, and exact decimal evaluation refuses a column without them rather than fall back to the f64 view.
        unscaled: ?Exact = null,
        /// The same for a coded column's dictionary: entry for entry with `dict`.
        dict_unscaled: ?Exact = null,
        /// PLAIN BYTE_ARRAY lengths, one per row, when the payload was not copied. An empty compare (`= ''`,
        /// `<> ''`) reads these. Null rows stay in `def_levels` and hold length 0 here.
        byte_lengths: ?[]const u32 = null,

        pub fn rowCount(self: @This()) usize {
            if (self.levels_only_rows) |n| return n;
            if (self.codes) |c| return c.len;
            if (self.values.len != 0) return self.values.len;
            if (self.byte_lengths) |b| return b.len;
            return 0;
        }

        /// Values not materialized: only the codes are present.
        pub fn codesOnly(self: @This()) bool {
            return self.codes != null and self.values.len != self.codes.?.len;
        }
    };
}

/// One decoded column of any physical type.
pub const Column = union(enum) {
    i32: ColumnT(i32),
    i64: ColumnT(i64),
    f32: ColumnT(f32),
    f64: ColumnT(f64),
    string: ColumnT([]const u8),
    boolean: ColumnT(bool),
    /// Exact DECIMAL values, unscaled; the scale travels with the expression type (`expr_ast.Dec`), not here.
    /// Produced by expression evaluation and aggregate output, never by decode.
    i128: ColumnT(i128),

    /// A borrowed flat row window; dictionaries remain shared while row-indexed buffers move together.
    pub fn sliceRows(col: Column, lo: usize, n: usize) error{BadColumn}!Column {
        return switch (col) {
            inline else => |c, tag| blk: {
                var o = c;
                // Empty value buffers are legitimate only for dictionary/level-only views. Every buffer
                // that carries rows must cover the requested window; retaining a short buffer misindexes it.
                if (c.hist == null and (lo > c.rowCount() or n > c.rowCount() - lo)) return error.BadColumn;
                if (c.codes) |cs| o.codes = try rowWindow(u32, cs, lo, n);
                // A string whose bytes were not copied carries only its lengths.
                const lengths_only = c.values.len == 0 and c.byte_lengths != null;
                if (c.values.len != 0 or
                    (!lengths_only and c.codes == null and c.levels_only_rows == null and c.hist == null))
                    o.values = try rowWindow(@TypeOf(c.values[0]), c.values, lo, n);
                if (c.byte_lengths) |bl| o.byte_lengths = try rowWindow(u32, bl, lo, n);
                if (c.def_levels) |dl| o.def_levels = try rowWindow(u32, dl, lo, n);
                if (c.rep_levels) |rl| o.rep_levels = try rowWindow(u32, rl, lo, n);
                if (c.unscaled) |u| o.unscaled = switch (u) {
                    inline else => |v, utag| @unionInit(
                        Exact,
                        @tagName(utag),
                        try rowWindow(@TypeOf(v[0]), v, lo, n),
                    ),
                };
                if (o.levels_only_rows != null) o.levels_only_rows = n;
                break :blk @unionInit(Column, @tagName(tag), o);
            },
        };
    }

    fn rowWindow(comptime T: type, values: []const T, lo: usize, n: usize) error{BadColumn}![]const T {
        if (lo > values.len or n > values.len - lo) return error.BadColumn;
        return values[lo..][0..n];
    }

    /// The exact unscaled integers a DECIMAL predicate reads, row for row: an `.i128` lane (an in-memory stage's,
    /// an expression's) is them; a decoded lane carries them beside its own values (`ColumnT.unscaled`). Every lane
    /// is listed, so a new one has to say here what it holds.
    pub fn exact(self: Column) error{ TypeMismatch, DecimalUnavailable }!Exact {
        return switch (self) {
            .i128 => |c| .{ .i128 = c.values },
            .i32 => |c| c.unscaled orelse error.TypeMismatch,
            .i64 => |c| c.unscaled orelse error.TypeMismatch,
            .f64 => |c| c.unscaled orelse error.DecimalUnavailable,
            .f32, .string, .boolean => error.TypeMismatch,
        };
    }

    /// Null mask + nesting, independent of the value type — used by
    /// IS NULL / IS NOT NULL, which never touch values.
    pub fn levelsOnly(self: Column) bool {
        return switch (self) {
            inline else => |c| c.levels_only_rows != null and c.hist == null,
        };
    }

    pub fn hist(self: Column) ?[]const u64 {
        return switch (self) {
            inline else => |c| c.hist,
        };
    }

    pub fn histFirst(self: Column) ?[]const u32 {
        return switch (self) {
            inline else => |c| c.hist_first,
        };
    }

    pub fn codes(self: Column) ?[]const u32 {
        return switch (self) {
            inline else => |c| c.codes,
        };
    }

    /// The dictionary as a column of its own (one row per entry, no nulls), for evaluating per entry.
    pub fn dictColumn(self: Column) Column {
        return switch (self) {
            inline else => |c, tag| @unionInit(
                Column,
                @tagName(tag),
                .{ .values = c.dict, .unscaled = c.dict_unscaled },
            ),
        };
    }

    /// The dictionary as a column of `dict.len + 1` rows with a trailing null entry, preserving exact DECIMALs.
    pub fn dictColumnWithNull(self: Column, ra: std.mem.Allocator) !Column {
        const n = self.dictLen();
        const dl = try ra.alloc(u32, n + 1);
        @memset(dl[0..n], 1);
        dl[n] = 0;
        return switch (self) {
            inline else => |cc, tag| blk: {
                const T = @TypeOf(cc.dict[0]);
                const vals = try ra.alloc(T, n + 1);
                @memcpy(vals[0..n], cc.dict);
                vals[n] = std.mem.zeroes(T);
                var ext_col: @TypeOf(cc) = .{ .values = vals, .def_levels = dl, .max_def = 1, .has_nulls = true };
                if (cc.dict_unscaled) |du| ext_col.unscaled = switch (du) {
                    inline else => |d, dtag| ext: {
                        const u = try ra.alloc(@TypeOf(d[0]), n + 1);
                        @memcpy(u[0..n], d);
                        u[n] = 0;
                        break :ext @unionInit(Exact, @tagName(dtag), u);
                    },
                };
                break :blk @unionInit(Column, @tagName(tag), ext_col);
            },
        };
    }

    pub fn dictLen(self: Column) usize {
        return switch (self) {
            inline else => |c| c.dict.len,
        };
    }

    pub fn nullInfo(self: Column) struct { def_levels: ?[]const u32, max_def: u32, max_rep: u32 } {
        return switch (self) {
            inline else => |c| .{ .def_levels = c.def_levels, .max_def = c.max_def, .max_rep = c.max_rep },
        };
    }
};
