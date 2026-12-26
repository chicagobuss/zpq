//! Encoded execution: aggregates folded in the dictionary-code domain.
//!
//! A column decoded as codes (`ColumnT.codes` + `dict`) never materializes its values. Aggregates over it
//! histogram the selected rows' codes, then fold each dictionary entry once, weighted by its count:
//!   sum = Σ count[k]·dict[k], count = Σ count[k], min/max = extremum over entries with count[k] > 0.
//! Grouping by coded keys maps each row's tuple of codes to a dense composite index, resolves each composite that
//! occurs to a group id once (through the same serialized key the row path builds, so groups are identical), and
//! folds per composite rather than per row.
//!
//! Integer results are exact. Float SUM/AVG keep canonical scalar blocks or grouped row order; their values are
//! never reassociated into histogram-weighted sums.

const std = @import("std");
const filter_eval = @import("../filter/eval.zig");
const Column = filter_eval.Batch.Column;
// ------------------------------------------------------------------ grouped

/// Values for a column that may hold only codes: gathered from the dictionary when they were never materialized.
pub fn materialize(ra: std.mem.Allocator, col: Column) !Column {
    return switch (col) {
        inline else => |c, tag| blk: {
            if (!c.codesOnly()) break :blk col;
            const T = @TypeOf(c.dict[0]);
            const codes = c.codes.?;
            const vals = try ra.alloc(T, codes.len);
            const d = c.dict;
            if (d.len == 0) {
                @memset(vals, std.mem.zeroes(T));
            } else for (vals, codes) |*v, k| {
                v.* = d[k];
            }
            if (c.def_levels) |dl| for (vals, dl) |*v, dv| {
                if (dv < c.max_def) v.* = std.mem.zeroes(T);
            };
            var out = c;
            out.values = vals;
            if (c.dict_unscaled) |du| {
                const u = try ra.alloc(i128, codes.len);
                if (d.len == 0) {
                    @memset(u, 0);
                } else for (u, codes) |*o, k| {
                    o.* = du.at(k);
                }
                if (c.def_levels) |dl| for (u, dl) |*o, dv| {
                    if (dv < c.max_def) o.* = 0;
                };
                out.unscaled = .{ .i128 = u };
            }
            break :blk @unionInit(Column, @tagName(tag), out);
        },
    };
}
