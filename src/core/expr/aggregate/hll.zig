//! `approx_count_distinct`: DuckDB 2.0's HyperLogLog, register for register, so the estimate is the one it gives.
//! 2^10 one-byte registers; a row's hash picks a register with its low 10 bits and the register keeps the largest
//! position of the first set bit in the rest (Ertl's "New cardinality estimation algorithms for HyperLogLog sketches",
//! algorithm 1, estimator algorithm 6). Merging two sketches is the per-register maximum, so the estimate is the same
//! for every order of rows, row groups and workers.
const expr_ast = @import("../ast.zig");
const schema = @import("../../schema.zig");

/// How DuckDB hashes a column's values, by the physical width its type has there (not the Parquet one): every integer
/// up to 32 bits, a DATE and a DECIMAL of up to 9 digits as the 32 bits of the value; BIGINT, the timestamps (in their
/// own unit), and a DECIMAL of up to 18 digits as 64; a wider DECIMAL as a HUGEINT. A millisecond timestamp (plain or
/// UTC-adjusted) is read by DuckDB as its microsecond TIMESTAMP, so it hashes its count times 1000.
pub const Kind = enum { w32, w64, ts_ms, w128, f32, f64, boolean, string };

/// The `Kind` of `arg`'s values, or null for a column whose DuckDB type this does not reproduce (a TIME, a UUID, an
/// INTERVAL, an INT96 timestamp, a half float) or an argument that is no column.
pub fn kindOf(file: *const schema.FileMetaData, arg: expr_ast.Expr) ?Kind {
    if (arg != .col_ref) return null;
    const c = arg.col_ref;
    var scratch: schema.LeafIterator = undefined;
    const leaf = file.leafAt(c.col_idx, &scratch) orelse return null;
    if (leaf.max_rep > 0) return null;
    if (leaf.element.converted_type) |ct| if (ct == .INTERVAL) return null;
    if (leaf.element.logical_type == null and leaf.element.logical_type_raw.len != 0) return null;
    if (leaf.element.effectiveLogicalType()) |lt| switch (lt) {
        .TIME, .UUID, .FLOAT16, .UNKNOWN => return null,
        else => {},
    };
    return kindOfColRef(c);
}

/// The `Kind` from a bound column alone (the schema checks of `kindOf` having passed at bind time).
pub fn kindOfColRef(c: expr_ast.ColRef) ?Kind {
    return switch (c.expr_type) {
        .str => .string,
        .f64 => switch (c.physical_type) {
            .FLOAT => .f32,
            .DOUBLE => .f64,
            else => null,
        },
        .dec => blk: {
            const p = (c.dec orelse return null).precision;
            break :blk if (p <= 9) .w32 else if (p <= 18) .w64 else .w128;
        },
        .i64 => switch (c.physical_type) {
            .BOOLEAN => .boolean,
            .INT32 => .w32,
            .INT64 => if (c.temporal == .ts_ms) .ts_ms else .w64,
            else => null,
        },
    };
}
