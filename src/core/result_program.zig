//! The one stage every aggregate answer passes through after its groups are complete, whatever strategy produced
//! them (scalar, plain or partitioned hash, sketch, census, first-keys, TPUT or ResultCut): the engine runs it on the
//! rows `scan.runMultiAggregate` returns. In SQL order: keep the complete groups HAVING makes TRUE, rank them by
//! ORDER BY, cut them to OFFSET/LIMIT once, then drop the hidden columns HAVING and ranking read
//! (`ResultOrder.hidden`), so no output format ever sees them. Without GROUP BY there is one group, kept or not.
//!
//! The strategies before it may cut rows early only where the cut provably keeps every row this stage would keep;
//! the answer is this stage's either way. `cutOrder` is the one place that decides what they may see of the order.
//!
//! A result column that is an expression over aggregates (`sum(a) / sum(b)`, `ORDER BY avg(x) * 2`) is computed here,
//! once per group, from the group's other cells: `finishPost` widens each row to the SELECT list followed by the
//! hidden terms, filling the `derived` cells, before HAVING and the ranking read them.

const std = @import("std");
const expr_ast = @import("expr/ast.zig");
fn roundDouble(x: f64, digits: i32) f64 {
    return expr_ast.roundDouble(x, digits);
}

fn roundDecimal(v: i128, scale: u8, digits: i32) error{DecimalOverflow}!i128 {
    return expr_ast.roundDecimal(v, scale, digits);
}

// The scan's aggregate calls behind the two hidden columns: sum(a) over a DECIMAL, sum(b) over an integer (HUGEINT).
// SELECT k, sum(a) / sum(b) AS r, sum(a) * 2 AS m: the scan's row is (k, sum(a), sum(b)); the finished row is
// (k, r, m, sum(a), sum(b)).
test "a DECIMAL becomes the double nearest it, ties to even, however far below a tie it sits" {
    try std.testing.expectEqual(@as(f64, 1), expr_ast.decimalToDouble(1, 0));
    try std.testing.expectEqual(@as(f64, -0.3), expr_ast.decimalToDouble(-3, 1));
    try std.testing.expectEqual(@as(f64, 0.145), expr_ast.decimalToDouble(145 * std.math.pow(i192, 10, 34), 37));
    // 2^53 + 1 is a tie between 2^53 and 2^53 + 2: the even one. 2^53 + 3 is a tie between two odd multiples of 2.
    const two53: i192 = 1 << 53;
    try std.testing.expectEqual(@as(f64, 0x1p53), expr_ast.decimalToDouble(two53 + 1, 0));
    try std.testing.expectEqual(@as(f64, 0x1p53 + 4), expr_ast.decimalToDouble(two53 + 3, 0));
    // A tie plus a digit 19 places below the point: above the tie, so up. A quotient kept in 113 bits loses that digit.
    const ten19 = std.math.pow(i192, 10, 19);
    try std.testing.expectEqual(@as(f64, 0x1p53 + 2), expr_ast.decimalToDouble((two53 + 1) * ten19 + 1, 19));
    try std.testing.expectEqual(@as(f64, 0x1p53), expr_ast.decimalToDouble((two53 + 1) * ten19 - 1, 19));
    try std.testing.expectEqual(@as(f64, 0x1p53), expr_ast.decimalToDouble((two53 + 1) * ten19, 19));
    // Either side of the scales whose power of ten passes i64 (19) and stops being an exact double (23): 0.5, five
    // units, and the largest value the short division takes, each the double nearest its literal.
    inline for (.{ 18, 19, 20, 21, 22, 23 }) |scale| {
        const unit = std.math.pow(i192, 10, scale - 1);
        const small = try std.fmt.parseFloat(f64, std.fmt.comptimePrint("5e-{d}", .{scale}));
        const most = try std.fmt.parseFloat(f64, std.fmt.comptimePrint("9007199254740992e-{d}", .{scale}));
        inline for (.{ 1, -1 }) |sign| {
            const s: f64 = sign;
            try std.testing.expectEqual(s * 0.5, expr_ast.decimalToDouble(sign * 5 * unit, scale));
            try std.testing.expectEqual(s * small, expr_ast.decimalToDouble(sign * 5, scale));
            try std.testing.expectEqual(s * most, expr_ast.decimalToDouble(sign * two53, scale));
        }
    }
    // Sums past 128 bits still convert.
    try std.testing.expectEqual(@as(f64, 0x1p150), expr_ast.decimalToDouble(@as(i192, 1) << 150, 0));
}

test "ROUND keeps a non-finite input whatever the digits, and zeroes only a finite input that overflows" {
    const inf = std.math.inf(f64);
    for ([_]i32{ -400, -308, -1, 0, 1, 2, 308, 400 }) |digits| {
        try std.testing.expectEqual(inf, roundDouble(inf, digits));
        try std.testing.expectEqual(-inf, roundDouble(-inf, digits));
        try std.testing.expect(std.math.isNan(roundDouble(std.math.nan(f64), digits)));
    }
    // A finite input: ties away from zero; a scaling that overflows is 0 (negative digits) or the input (positive).
    try std.testing.expectEqual(@as(f64, 130), roundDouble(125, -1));
    try std.testing.expectEqual(@as(f64, -130), roundDouble(-125, -1));
    try std.testing.expectEqual(@as(f64, 0), roundDouble(123.456, -400));
    try std.testing.expectEqual(@as(f64, 123.456), roundDouble(123.456, 400));
    try std.testing.expectEqual(@as(f64, 1.7e308), roundDouble(1.7e308, -1));
}

test "ROUND takes every digit count the parser admits, to the extremes of i32" {
    const lo = std.math.minInt(i32);
    const hi = std.math.maxInt(i32);
    // The negation and the distance from the scale both overflow i32 near the minimum.
    for ([_]i32{ lo, lo + 1, lo + 2, -1_000_000, -39 }) |digits| {
        try std.testing.expectEqual(@as(f64, 0), roundDouble(1.25, digits));
        try std.testing.expectEqual(@as(f64, 0), roundDouble(-1.25, digits));
        try std.testing.expectEqual(@as(i128, 0), try roundDecimal(125, 2, digits));
        try std.testing.expectEqual(@as(i128, 0), try roundDecimal(-125, 2, digits));
        try std.testing.expectEqual(@as(i128, 0), try roundDecimal(std.math.pow(i128, 10, 38) - 1, 38, digits));
    }
    for ([_]i32{ hi, hi - 1, 1_000_000, 400 }) |digits| {
        try std.testing.expectEqual(@as(f64, 1.25), roundDouble(1.25, digits));
        try std.testing.expectEqual(@as(i128, 125), try roundDecimal(125, 2, digits));
    }
    // The last count that still divides (10^38 at scale 2): 0.5 * 10^36 rounds away from zero to 10^36, 49 to 0.
    try std.testing.expectEqual(@as(i128, 0), try roundDecimal(49, 2, -36));
    try std.testing.expectEqual(std.math.pow(i128, 10, 36), try roundDecimal(5 * std.math.pow(i128, 10, 37), 2, -36));
}
