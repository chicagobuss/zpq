//! Value-level filter evaluation against a decoded batch.
//!
//! Inputs:
//!   - A typed slice of decoded values (one per row).
//!   - A SelectionVector tracking which rows are still "alive."
//!   - A leaf predicate or composite Filter.
//!
//! Output: the SelectionVector is mutated in place. Rows that fail
//! the predicate get their bit cleared.
//!
//! AND composes naturally: evaluate left, then right — bits cleared
//! by either stay cleared. OR uses a snapshot/restore + bitwise OR
//! of the two children's results.

const std = @import("std");
const selection = @import("selection.zig");
const column_view = @import("../parquet/column_view.zig");

pub const Error = error{
    TypeMismatch,
    BadColumn,
    /// Filter referenced a column with max_rep > 0 (LIST / MAP).
    /// List-element predicates need repetition-aware semantics, so this
    /// evaluator rejects them instead of flattening ambiguously.
    NestedFilterNotSupported,
    /// A DECIMAL leaf met a column decoded without its exact integers (see `ColumnT.unscaled`).
    DecimalUnavailable,
} || std.mem.Allocator.Error || expr_eval.Error;

const expr_eval = @import("../expr/eval.zig");
/// `Batch` — caller-supplied views of decoded columns.
/// Indexed by `col_idx` from the AST.
pub const Batch = struct {
    /// Per-column views. Only the columns referenced by the filter
    /// need to be present (caller decides what to provide).
    cols: []const Column,
    num_rows: usize,
    /// Query-local execution override, read once from the caller's environment; null uses the cache budget.
    expr_batch_rows: ?usize = null,
    /// The rows a computed result is wanted for, when not all. Exact DECIMAL evaluation checks only these: a value
    /// too wide in a row the filter dropped is no error, as the SQL engines filter before they compute.
    sel: ?*const selection.SelectionVector = null,

    /// This batch, with computed results wanted only for `s`'s rows (see `sel`).
    pub fn restrictedTo(self: *const Batch, s: *const selection.SelectionVector) Batch {
        var b = self.*;
        b.sel = s;
        return b;
    }

    pub const Column = column_view.Column;
};

// ============================================================
// Tests
// ============================================================

test "row windows preserve coded and exact views and reject short buffers" {
    const vals = [_]i32{ 10, 20, 30 };
    const codes = [_]u32{ 0, 1, 0 };
    const defs = [_]u32{ 1, 0, 1 };
    const exact = [_]i64{ 100, 200, 300 };
    const plain: Batch.Column = .{ .i32 = .{
        .values = &vals,
        .def_levels = &defs,
        .unscaled = .{ .i64 = &exact },
        .max_def = 1,
    } };
    const win = try plain.sliceRows(1, 2);
    try std.testing.expectEqualSlices(i32, vals[1..], win.i32.values);
    try std.testing.expectEqualSlices(u32, defs[1..], win.i32.def_levels.?);
    try std.testing.expectEqualSlices(i64, exact[1..], win.i32.unscaled.?.i64);
    var coded: Batch.Column = .{ .i32 = .{ .values = &.{}, .codes = &codes, .dict = &vals } };
    const cw = try coded.sliceRows(1, 2);
    try std.testing.expectEqualSlices(u32, codes[1..], cw.i32.codes.?);
    try std.testing.expectEqual(@as(usize, 0), cw.i32.values.len);
    coded.i32.def_levels = defs[0..1];
    try std.testing.expectError(error.BadColumn, coded.sliceRows(1, 2));
    coded.i32.def_levels = null;
    coded.i32.values = vals[0..1];
    try std.testing.expectError(error.BadColumn, coded.sliceRows(1, 2));
    try std.testing.expectError(error.BadColumn, plain.sliceRows(2, 2));
}
