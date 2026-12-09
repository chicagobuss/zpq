//! Remove grouping information that is fixed by retained integer column keys. Only a fault-free whitelist is
//! eligible: a discarded key must never hide a per-row error, including on a group a result cut discards.
//! The proof is `plan_facts.range`: the interval of an integer tree, which a program derives once for every node.

const std = @import("std");
const ast = @import("ast.zig");
const plan_facts = @import("plan_facts.zig");

/// Bare column keys are always retained. Return one dependency's old index for a removable expression; every
/// reference must have its own retained key. Injectivity is unnecessary: the retained tuple fixes the result.
pub fn dependency(expr: ast.Expr, keys: []const ast.Expr) ?usize {
    // A build column whose value its join's key determines (`ast.Fetch`), beside that key kept bare.
    if (expr == .col_ref) {
        const f = expr.col_ref.fetch orelse return null;
        return for (keys, 0..) |k, i| {
            // A signed key: an unsigned one widens with a zero-extend, where the build looks it up sign-extended.
            if (k == .col_ref and k.col_ref.col_idx == f.base and k.col_ref.fetch == null and k.col_ref.expr_type == .i64 and
                !k.col_ref.unsigned_64 and !k.col_ref.unsigned_32) break i;
        } else null;
    }
    if (expr != .binop) return null;
    const bounds = plan_facts.range(expr, keys) orelse return null;
    if (!bounds.column) return null;
    return plan_facts.firstKey(expr, keys);
}

/// Evaluate only after `dependency` proved the tree. The resolver reads retained integer key values, never rows.
/// Arithmetic has the established NULL propagation and checked error kinds even in release builds.
pub fn evaluate(expr: ast.Expr, reader: anytype) (error{
    BadGroupKey,
    IntegerOverflowAdd,
    IntegerOverflowSub,
    IntegerOverflowMul,
} || @typeInfo(@TypeOf(reader.column(0))).error_union.error_set)!?i64 {
    return switch (expr) {
        .literal => |l| switch (l) {
            .i64 => |v| v,
            .bool_ => |v| @intFromBool(v),
            .null_ => null,
            else => error.BadGroupKey,
        },
        .col_ref => |c| reader.column(c.col_idx),
        .binop => |b| blk: {
            const l = try evaluate(b.left.*, reader);
            const r = try evaluate(b.right.*, reader);
            if (l == null or r == null) break :blk null;
            break :blk switch (b.op) {
                .add => std.math.add(i64, l.?, r.?) catch return error.IntegerOverflowAdd,
                .sub => std.math.sub(i64, l.?, r.?) catch return error.IntegerOverflowSub,
                .mul => std.math.mul(i64, l.?, r.?) catch return error.IntegerOverflowMul,
                else => error.BadGroupKey,
            };
        },
        else => error.BadGroupKey,
    };
}

test "dependent group keys: endpoint proof rejects faults and needs every column retained" {
    var k: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    var other: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64 } };
    var one: ast.Expr = .{ .literal = .{ .i64 = 1 } };
    var e: ast.Expr = .{ .binop = .{ .op = .sub, .left = &k, .right = &one, .result_type = .i64, .depth = 2 } };
    try std.testing.expectEqual(@as(?usize, 0), dependency(e, &.{k}));
    e.binop.op = .mul;
    e.binop.right = &k;
    try std.testing.expect(dependency(e, &.{k}) != null); // Non-injective, including both signs of k.
    e.binop.right = &other;
    try std.testing.expect(dependency(e, &.{k}) == null);
    try std.testing.expect(dependency(e, &.{ k, other }) != null);
    e.binop.op = .div;
    try std.testing.expect(dependency(e, &.{ k, other }) == null);
    e.binop.op = .sub;
    e.binop.right = &one;
    k.col_ref.physical_type = .INT64;
    try std.testing.expect(dependency(e, &.{k}) == null);
    e.binop.op = .mul;
    e.binop.right = &k;
    try std.testing.expect(dependency(e, &.{k}) == null);
    k.col_ref.physical_type = .INT32;
    k.col_ref.unsigned_32 = true;
    try std.testing.expect(dependency(e, &.{k}) == null); // UINT32 squared exceeds INT64.
    e.binop.right = &one;
    try std.testing.expect(dependency(e, &.{k}) != null);
}
