//! Tile-native arithmetic expression evaluation, filter expression comparisons, and row-exact `firstExprFailure`.
//!
//! All binary operator binding and tile/scalar dispatch live in `eval_table.zig` (`{ op, bind, kernel }` table).
//! This file walks `ast.Expr` trees, handles leaves + unary `.neg` + `.expr`/`.expr_null_check` filter nodes,
//! and delegates every binary operator to `eval_table`.
const std = @import("std");
const c = @import("../contract.zig");
const ast = @import("../../core/expr/ast.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const eval_tile = @import("eval_tile.zig");
const eval_table = @import("eval_table.zig");

const Failure = eval_tile.Failure;
const wordCount = eval_tile.wordCount;
const fullMask = eval_tile.fullMask;
const Operand = eval_table.Operand;
const ScalarRow = eval_table.ScalarRow;
const Val = eval_table.Val;
const SliceSrc = eval_table.SliceSrc;
const ConstSrc = eval_table.ConstSrc;

// ============================================================
// Public entry points (`canEvaluateExpr`, `evaluateExpr`, `firstExprFailure`)
// ============================================================

/// Resolve `e` to its tile-native `Operand` (meaning + optional integer literal value), or null if outside
/// the tile-native subset.
fn exprOperand(e: ast.Expr, read_meanings: []const c.Meaning) ?Operand {
    if (e.isBoolean() or e.temporal() != null) return null;
    return switch (e) {
        .literal => |lit| switch (lit) {
            .null_ => .{ .meaning = .null_only },
            .i64 => |v| .{
                .meaning = if (std.math.cast(i32, v) != null) c.Meaning.int32 else c.Meaning.int64,
                .int_lit = v,
            },
            .i128 => |v| .{ .meaning = c.Meaning.int128, .int_lit = v },
            .f64 => .{ .meaning = c.Meaning.float64 },
            .dec => |d| .{ .meaning = .{ .decimal = .{ .precision = d.spec.precision, .scale = @intCast(d.spec.scale) } } },
            .str, .bool_ => null,
        },
        .col_ref => |cr| blk: {
            if (cr.col_idx >= read_meanings.len) break :blk null;
            const m = read_meanings[cr.col_idx];
            if (m == .null_only) break :blk .{ .meaning = .null_only };
            if (cr.expr_type == .str or cr.physical_type == .BOOLEAN or cr.temporal != null) break :blk null;
            break :blk switch (m.lane()) {
                .int, .wide, .double => .{ .meaning = m },
                else => null,
            };
        },
        .binop => |b| blk: {
            if (b.op == .neg) {
                const r = exprOperand(b.right.*, read_meanings) orelse break :blk null;
                if (r.meaning == .null_only) break :blk .{ .meaning = .null_only };
                if (r.meaning != .float and r.meaning != .int) break :blk null;
                if (r.meaning == .int and r.meaning.int.bits == 64 and !r.meaning.int.signed) break :blk null;
                break :blk .{ .meaning = c.Meaning.float64 };
            }
            const l = exprOperand(b.left.*, read_meanings) orelse break :blk null;
            const r = exprOperand(b.right.*, read_meanings) orelse break :blk null;
            if (l.meaning == .null_only or r.meaning == .null_only) {
                const res_m = e.meaning() catch break :blk null;
                break :blk .{ .meaning = res_m };
            }
            const bound = eval_table.bindBinOp(b.op, l, r) orelse break :blk null;
            if (b.dec != null) {
                const ast_m = e.meaning() catch break :blk null;
                if (!bound.meaning.eql(ast_m)) break :blk null;
            }
            break :blk .{ .meaning = bound.meaning };
        },
        .call, .case_ => null,
    };
}

/// Whether `e` can be evaluated completely on `Tile`s by `eval_arith` + `eval_table`.
pub fn canEvaluateExpr(e: ast.Expr, read_meanings: []const c.Meaning) bool {
    return exprOperand(e, read_meanings) != null;
}

/// Evaluate `expr` directly over `tile` into a `c.Column`, or return null if `expr` is outside the tile-native subset.
pub fn evaluateExpr(
    a: std.mem.Allocator,
    expr: ast.Expr,
    result_meaning: c.Meaning,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
) anyerror!?c.Column {
    if (!canEvaluateExpr(expr, read_meanings)) return null;
    if (tile.len == 0) return emptyColumn(result_meaning.lane());
    const val = try evalVal(a, expr, reads, read_meanings, tile, tile.keep);
    return try materializeVal(a, val, result_meaning.lane(), tile.len);
}

/// Find the first kept physical lane in `0..tile.len` where `expr` raises a deterministic evaluation error,
/// or null if every kept lane succeeds. Propagates `OutOfMemory` / `Canceled` directly.
pub fn firstExprFailure(
    expr: ast.Expr,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
) anyerror!?Failure {
    if (!canEvaluateExpr(expr, read_meanings)) return null;
    if (tile.len == 0) return null;
    const words = wordCount(tile.len);
    for (0..words) |w| {
        const base = w * 64;
        const rem = @min(64, tile.len - base);
        var bits = fullMask(rem);
        if (tile.keep.len > 0) bits &= tile.keep[w];
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const row = base + bi;
            _ = evalScalarRow(expr, reads, read_meanings, tile, row) catch |err| {
                if (err == error.OutOfMemory or err == error.Canceled) return err;
                return .{ .row = row, .err = err };
            };
        }
    }
    return null;
}

fn evalScalarRow(
    expr: ast.Expr,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    row: usize,
) anyerror!ScalarRow {
    switch (expr) {
        .literal => |lit| return switch (lit) {
            .null_ => .null_,
            .i64 => |v| .{ .int = v },
            .i128 => |v| .{ .wide = v },
            .f64 => |v| .{ .double = v },
            .dec => |d| if (d.spec.precision <= 18) .{ .int = @intCast(d.unscaled) } else .{ .wide = d.unscaled },
            else => error.UnsupportedType,
        },
        .col_ref => |cr| {
            const col = tile.columns[reads[cr.col_idx]];
            if (col.data == .omitted) return error.ColumnNotRead;
            if (read_meanings[cr.col_idx] == .null_only) return .null_;
            if (col.valid.len > 0 and !c.isSet(col.valid, row)) return .null_;
            return switch (col.data) {
                .int => |vs| .{ .int = vs[row] },
                .wide => |vs| .{ .wide = vs[row] },
                .double => |vs| .{ .double = vs[row] },
                .dictionary => |d| switch (d.values) {
                    .int => |vs| .{ .int = vs[d.codes[row]] },
                    .wide => |vs| .{ .wide = vs[d.codes[row]] },
                    .double => |vs| .{ .double = vs[d.codes[row]] },
                    else => error.UnsupportedType,
                },
                else => error.UnsupportedType,
            };
        },
        .binop => |b| {
            if (b.op == .neg) {
                const rv = try evalScalarRow(b.right.*, reads, read_meanings, tile, row);
                return switch (rv) {
                    .null_ => .null_,
                    .double => |v| .{ .double = -v },
                    .int => |v| .{ .double = -@as(f64, @floatFromInt(v)) },
                    .wide => |v| .{ .double = -@as(f64, @floatFromInt(v)) },
                    .boolean, .bytes => error.UnsupportedType,
                };
            }
            const lv = try evalScalarRow(b.left.*, reads, read_meanings, tile, row);
            const rv = try evalScalarRow(b.right.*, reads, read_meanings, tile, row);
            if (lv == .null_ or rv == .null_) return .null_;
            const l_op = exprOperand(b.left.*, read_meanings) orelse return error.UnsupportedType;
            const r_op = exprOperand(b.right.*, read_meanings) orelse return error.UnsupportedType;
            const bound = eval_table.bindBinOp(b.op, l_op, r_op) orelse return error.UnsupportedType;
            return eval_table.evalScalarRule(bound, .{ lv, rv, .null_ }, std.heap.page_allocator);
        },
        else => return error.UnsupportedType,
    }
}

// ============================================================
// Tile-level evaluation
// ============================================================

fn emptyColumn(lane: c.Lane) c.Column {
    return switch (lane) {
        .boolean => .{ .data = .{ .boolean = &.{} } },
        .int => .{ .data = .{ .int = &.{} } },
        .wide => .{ .data = .{ .wide = &.{} } },
        .double => .{ .data = .{ .double = &.{} } },
        .bytes => .{ .data = .{ .bytes = &.{} } },
    };
}

fn evalVal(
    a: std.mem.Allocator,
    expr: ast.Expr,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    keep: []const u64,
) anyerror!Val {
    switch (expr) {
        .literal => |lit| return switch (lit) {
            .null_ => .null_const,
            .i64 => |v| .{ .int_const = v },
            .i128 => |v| .{ .wide_const = v },
            .f64 => |v| .{ .double_const = v },
            .dec => |d| if (d.spec.precision <= 18) .{ .int_const = @intCast(d.unscaled) } else .{ .wide_const = d.unscaled },
            else => error.UnsupportedType,
        },
        .col_ref => |cr| {
            const col = tile.columns[reads[cr.col_idx]];
            if (col.data == .omitted) return error.ColumnNotRead;
            if (read_meanings[cr.col_idx] == .null_only) return .null_const;
            return .{ .column = col };
        },
        .binop => |b| {
            if (b.op == .neg) {
                const rv = try evalVal(a, b.right.*, reads, read_meanings, tile, keep);
                if (rv == .null_const) return .null_const;
                return switch (rv) {
                    .double_const => |v| .{ .double_const = -v },
                    .int_const => |v| .{ .double_const = -@as(f64, @floatFromInt(v)) },
                    .wide_const => |v| .{ .double_const = -@as(f64, @floatFromInt(v)) },
                    .column => |col| .{ .column = try evalDoubleNeg(a, col, tile.len, keep) },
                    .bool_const, .bytes_const => return error.UnsupportedType,
                    .null_const => unreachable,
                };
            }
            const lv = try evalVal(a, b.left.*, reads, read_meanings, tile, keep);
            const rv = try evalVal(a, b.right.*, reads, read_meanings, tile, keep);
            if (lv == .null_const or rv == .null_const) return .null_const;
            const l_op = exprOperand(b.left.*, read_meanings) orelse return error.UnsupportedType;
            const r_op = exprOperand(b.right.*, read_meanings) orelse return error.UnsupportedType;
            const bound = eval_table.bindBinOp(b.op, l_op, r_op) orelse return error.UnsupportedType;
            return eval_table.evalTileRule(bound, a, .{ lv, rv, .null_const }, tile.len, keep);
        },
        else => return error.UnsupportedType,
    }
}

fn materializeVal(a: std.mem.Allocator, val: Val, lane: c.Lane, len: usize) !c.Column {
    switch (val) {
        .column => |col| return col,
        .null_const => {
            const valid = try a.alloc(u64, wordCount(len));
            @memset(valid, 0);
            return switch (lane) {
                .int => blk: {
                    const out = try a.alloc(i64, len);
                    @memset(out, 0);
                    break :blk .{ .valid = valid, .data = .{ .int = out } };
                },
                .wide => blk: {
                    const out = try a.alloc(i128, len);
                    @memset(out, 0);
                    break :blk .{ .valid = valid, .data = .{ .wide = out } };
                },
                .double => blk: {
                    const out = try a.alloc(f64, len);
                    @memset(out, 0);
                    break :blk .{ .valid = valid, .data = .{ .double = out } };
                },
                else => error.UnsupportedType,
            };
        },
        .int_const => |v| switch (lane) {
            .int => {
                const out = try a.alloc(i64, len);
                @memset(out, v);
                return .{ .data = .{ .int = out } };
            },
            .wide => {
                const out = try a.alloc(i128, len);
                @memset(out, v);
                return .{ .data = .{ .wide = out } };
            },
            .double => {
                const out = try a.alloc(f64, len);
                @memset(out, @floatFromInt(v));
                return .{ .data = .{ .double = out } };
            },
            else => return error.UnsupportedType,
        },
        .wide_const => |v| switch (lane) {
            .wide => {
                const out = try a.alloc(i128, len);
                @memset(out, v);
                return .{ .data = .{ .wide = out } };
            },
            .double => {
                const out = try a.alloc(f64, len);
                @memset(out, @floatFromInt(v));
                return .{ .data = .{ .double = out } };
            },
            else => return error.UnsupportedType,
        },
        .double_const => |v| {
            const out = try a.alloc(f64, len);
            @memset(out, v);
            return .{ .data = .{ .double = out } };
        },
        .bool_const => |v| {
            const out = try a.alloc(bool, len);
            @memset(out, v);
            return .{ .data = .{ .boolean = out } };
        },
        .bytes_const => |v| {
            const out = try a.alloc(c.Text, len);
            @memset(out, v);
            return .{ .data = .{ .bytes = out } };
        },
    }
}

fn evalDoubleNeg(a: std.mem.Allocator, col: c.Column, len: usize, keep: []const u64) anyerror!c.Column {
    const active = try eval_table.buildActiveMask(a, len, keep, col.valid, &.{});
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const dlen = dictLenPlain(d.values);
        if (dlen > 0 and dlen <= eval_table.countActive(active, len)) {
            const d_in = try plainToDouble(a, d.values);
            const d_out = try a.alloc(f64, dlen);
            eval_table.runPureVec(.neg, ConstSrc(f64){ .val = 0 }, SliceSrc(f64){ .vals = d_in }, d_out);
            return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .double = d_out }, .codes = d.codes[0..len] } } };
        }
    }
    const vals = try colToDouble(a, col, len, active orelse &.{});
    const out = try a.alloc(f64, len);
    eval_table.runPureVec(.neg, ConstSrc(f64){ .val = 0 }, SliceSrc(f64){ .vals = vals }, out);
    return .{ .valid = col.valid, .data = .{ .double = out } };
}

fn dictLenPlain(p: c.Plain) usize {
    return switch (p) {
        inline else => |s| s.len,
    };
}

fn plainToDouble(a: std.mem.Allocator, p: c.Plain) ![]const f64 {
    return switch (p) {
        .double => |vs| vs,
        .int => |vs| blk: {
            const out = try a.alloc(f64, vs.len);
            for (vs, out) |v, *o| o.* = @floatFromInt(v);
            break :blk out;
        },
        .wide => |vs| blk: {
            const out = try a.alloc(f64, vs.len);
            for (vs, out) |v, *o| o.* = @floatFromInt(v);
            break :blk out;
        },
        else => error.UnsupportedType,
    };
}

fn colToDouble(a: std.mem.Allocator, col: c.Column, len: usize, active: []const u64) ![]const f64 {
    switch (col.data) {
        .double => |vs| return vs[0..len],
        .int => |vs| {
            const out = try a.alloc(f64, len);
            if (active.len == 0) {
                for (vs[0..len], out) |v, *o| o.* = @floatFromInt(v);
            } else {
                for (vs[0..len], out, 0..) |v, *o, i| o.* = if (c.isSet(active, i)) @floatFromInt(v) else 0;
            }
            return out;
        },
        .wide => |vs| {
            const out = try a.alloc(f64, len);
            if (active.len == 0) {
                for (vs[0..len], out) |v, *o| o.* = @floatFromInt(v);
            } else {
                for (vs[0..len], out, 0..) |v, *o, i| o.* = if (c.isSet(active, i)) @floatFromInt(v) else 0;
            }
            return out;
        },
        .dictionary => |d| {
            const out = try a.alloc(f64, len);
            const dvals = try plainToDouble(a, d.values);
            if (active.len == 0) {
                for (d.codes[0..len], out) |cd, *o| o.* = dvals[cd];
            } else {
                for (d.codes[0..len], out, 0..) |cd, *o, i| o.* = if (c.isSet(active, i)) dvals[cd] else 0;
            }
            return out;
        },
        else => return error.UnsupportedType,
    }
}

fn valAsDoubleConst(v: Val) ?f64 {
    return switch (v) {
        .double_const => |x| x,
        .int_const => |x| @floatFromInt(x),
        .wide_const => |x| @floatFromInt(x),
        else => null,
    };
}

// ============================================================
// Tile-native filter expression comparisons (`WHERE x + 1 > 20`, `WHERE a < b`) and `expr IS [NOT] NULL`
// ============================================================

fn cmpVecLoop(comptime op: filter_ast.Operator, comptime T: type, lhs: anytype, rhs: anytype, len: usize, mask: []u64) void {
    const full_words = len / 64;
    for (0..full_words) |w| {
        const word = mask[w];
        if (word == 0) continue;
        const base = w * 64;
        const va = lhs.vec(64, base);
        const vb = rhs.vec(64, base);
        mask[w] = word & @as(u64, @bitCast(eval_tile.cmpOp(op, T, va, vb)));
    }
    if (full_words * 64 < len) {
        const base = full_words * 64;
        var bits = mask[full_words];
        var out: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            out |= @as(u64, @intFromBool(eval_tile.cmpOp(op, T, lhs.at(idx), rhs.at(idx)))) << bi;
        }
        mask[full_words] = out;
    }
}

fn canCompareSide(e: ast.Expr, read_meanings: []const c.Meaning) bool {
    if (canEvaluateExpr(e, read_meanings)) return true;
    if (e == .col_ref) {
        const cr = e.col_ref;
        if (cr.col_idx >= read_meanings.len) return false;
        const m = read_meanings[cr.col_idx];
        if (m == .null_only) return true;
        if (cr.dec != null and !e.isInt96()) return false;
        return switch (m.lane()) {
            .int, .wide, .double, .bytes => true,
            .boolean => false,
        };
    }
    return e == .literal and e.literal == .str;
}

/// Whether `x` (`left op right`) can be evaluated directly on `Tile`s without touching `Batch.Column`.
pub fn canCompareExpr(x: filter_ast.ExprCompare, read_meanings: []const c.Meaning) bool {
    if (x.left.isDecimal() or x.right.isDecimal()) return false;
    if (x.left.isBoolean() or x.right.isBoolean()) return false;
    const lt = x.left.temporal();
    const rt = x.right.temporal();
    if (lt != rt) return false;
    if (lt != null and (x.left.isInt96() != x.right.isInt96())) return false;
    const l_lane = x.left.typeOf();
    const r_lane = x.right.typeOf();
    const promoted = ast.Type.promote(l_lane, r_lane) orelse return false;
    if (promoted == .f64) {
        const l_f32 = x.left.float32() != .none;
        const r_f32 = x.right.float32() != .none;
        const float32 = (l_lane != .f64 or l_f32) and (r_lane != .f64 or r_f32);
        if (float32 and (l_lane != .f64 or r_lane != .f64)) return false;
    }
    return canCompareSide(x.left.*, read_meanings) and canCompareSide(x.right.*, read_meanings);
}

fn evalCompareSide(
    a: std.mem.Allocator,
    e: ast.Expr,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []const u64,
) anyerror!Val {
    if (e == .col_ref) {
        const col = tile.columns[reads[e.col_ref.col_idx]];
        if (col.data == .omitted) return error.ColumnNotRead;
        if (read_meanings[e.col_ref.col_idx] == .null_only) return .null_const;
        return .{ .column = col };
    }
    return evalVal(a, e, reads, read_meanings, tile, mask);
}

/// Evaluate `x` (`left op right`) directly on `tile`, clearing non-matching bits in `mask`.
/// Only rows active in `mask` are evaluated, so dropped rows never fault.
pub fn evalExprCompare(
    a: std.mem.Allocator,
    x: filter_ast.ExprCompare,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    if (tile.len == 0) return;
    if (x.left.typeOf() == .str or x.right.typeOf() == .str) {
        try evalStrCompare(x, reads, read_meanings, tile, mask);
        return;
    }
    const lv = try evalCompareSide(a, x.left.*, reads, read_meanings, tile, mask);
    const rv = try evalCompareSide(a, x.right.*, reads, read_meanings, tile, mask);
    if (lv == .null_const or rv == .null_const) {
        @memset(mask, 0);
        return;
    }
    const v1 = if (lv == .column) lv.column.valid else &.{};
    const v2 = if (rv == .column) rv.column.valid else &.{};
    if (v1.len > 0) for (mask, v1[0..mask.len]) |*m, v| {
        m.* &= v;
    };
    if (v2.len > 0) for (mask, v2[0..mask.len]) |*m, v| {
        m.* &= v;
    };

    const promoted = ast.Type.promote(x.left.typeOf(), x.right.typeOf()) orelse return error.TypeMismatch;
    if (promoted == .f64) {
        try cmpDoubleVals(a, x.op, lv, rv, tile.len, mask);
        return;
    }
    if (promoted == .dec or valIsWide(lv) or valIsWide(rv)) {
        cmpWideVals(x.op, lv, rv, tile.len, mask);
        return;
    }
    cmpIntVals(x.op, lv, rv, tile.len, mask);
}

/// Evaluate `(expr) IS [NOT] NULL` directly on `tile` into `mask`.
pub fn evalExprNullCheck(
    a: std.mem.Allocator,
    m: filter_ast.ExprNullCheck,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    if (tile.len == 0) return;
    const val = try evalVal(a, m.expr.*, reads, read_meanings, tile, mask);
    switch (val) {
        .null_const => {
            if (m.is_not) @memset(mask, 0);
        },
        .bool_const, .int_const, .wide_const, .double_const, .bytes_const => {
            if (!m.is_not) @memset(mask, 0);
        },
        .column => |col| {
            if (col.valid.len == 0) {
                if (!m.is_not) @memset(mask, 0);
                return;
            }
            if (m.is_not) {
                for (mask, col.valid[0..mask.len]) |*w, v| w.* &= v;
            } else {
                for (mask, col.valid[0..mask.len]) |*w, v| w.* &= ~v;
            }
        },
    }
}

fn valIsWide(v: Val) bool {
    return switch (v) {
        .wide_const => true,
        .column => |col| switch (col.data) {
            .wide => true,
            .dictionary => |d| d.values == .wide,
            else => false,
        },
        else => false,
    };
}

fn cmpIntVals(op: filter_ast.Operator, lv: Val, rv: Val, len: usize, mask: []u64) void {
    switch (op) {
        inline else => |cop| {
            if (lv == .int_const and rv == .int_const) {
                if (!eval_tile.cmpOp(cop, i64, lv.int_const, rv.int_const)) @memset(mask, 0);
            } else if (lv == .column and lv.column.data == .int and rv == .column and rv.column.data == .int) {
                cmpVecLoop(cop, i64, SliceSrc(i64){ .vals = lv.column.data.int }, SliceSrc(i64){ .vals = rv.column.data.int }, len, mask);
            } else if (lv == .column and lv.column.data == .int and rv == .int_const) {
                cmpVecLoop(cop, i64, SliceSrc(i64){ .vals = lv.column.data.int }, ConstSrc(i64){ .val = rv.int_const }, len, mask);
            } else if (rv == .column and rv.column.data == .int and lv == .int_const) {
                cmpVecLoop(cop, i64, ConstSrc(i64){ .val = lv.int_const }, SliceSrc(i64){ .vals = rv.column.data.int }, len, mask);
            } else {
                for (0..wordCount(len)) |w| {
                    var bits = mask[w];
                    if (bits == 0) continue;
                    const base = w * 64;
                    var out: u64 = 0;
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        const row = base + bi;
                        out |= @as(u64, @intFromBool(eval_tile.cmpOp(cop, i64, readIntValAt(lv, row), readIntValAt(rv, row)))) << bi;
                    }
                    mask[w] = out;
                }
            }
        },
    }
}

fn readIntValAt(v: Val, row: usize) i64 {
    return switch (v) {
        .int_const => |x| x,
        .column => |col| switch (col.data) {
            .int => |vs| vs[row],
            .dictionary => |d| d.values.int[d.codes[row]],
            else => unreachable,
        },
        else => unreachable,
    };
}

fn readWideValAt(v: Val, row: usize) i128 {
    return switch (v) {
        .wide_const => |x| x,
        .int_const => |x| x,
        .column => |col| switch (col.data) {
            .wide => |vs| vs[row],
            .int => |vs| vs[row],
            .dictionary => |d| switch (d.values) {
                .wide => |vs| vs[d.codes[row]],
                .int => |vs| vs[d.codes[row]],
                else => unreachable,
            },
            else => unreachable,
        },
        else => unreachable,
    };
}

fn cmpDoubleVals(a: std.mem.Allocator, op: filter_ast.Operator, lv: Val, rv: Val, len: usize, mask: []u64) anyerror!void {
    const l_const = valAsDoubleConst(lv);
    const r_const = valAsDoubleConst(rv);
    switch (op) {
        inline else => |cop| {
            if (l_const != null and r_const != null) {
                if (!eval_tile.cmpOp(cop, f64, l_const.?, r_const.?)) @memset(mask, 0);
            } else if (r_const) |rc| {
                const ls = try colToDouble(a, lv.column, len, mask);
                cmpVecLoop(cop, f64, SliceSrc(f64){ .vals = ls }, ConstSrc(f64){ .val = rc }, len, mask);
            } else if (l_const) |lc| {
                const rs = try colToDouble(a, rv.column, len, mask);
                cmpVecLoop(cop, f64, ConstSrc(f64){ .val = lc }, SliceSrc(f64){ .vals = rs }, len, mask);
            } else {
                const ls = try colToDouble(a, lv.column, len, mask);
                const rs = try colToDouble(a, rv.column, len, mask);
                cmpVecLoop(cop, f64, SliceSrc(f64){ .vals = ls }, SliceSrc(f64){ .vals = rs }, len, mask);
            }
        },
    }
}

fn cmpWideVals(op: filter_ast.Operator, lv: Val, rv: Val, len: usize, mask: []u64) void {
    switch (op) {
        inline else => |cop| {
            for (0..wordCount(len)) |w| {
                var bits = mask[w];
                if (bits == 0) continue;
                const base = w * 64;
                var out: u64 = 0;
                while (bits != 0) : (bits &= bits - 1) {
                    const bi: u6 = @intCast(@ctz(bits));
                    const row = base + bi;
                    out |= @as(u64, @intFromBool(eval_tile.cmpOp(cop, i128, readWideValAt(lv, row), readWideValAt(rv, row)))) << bi;
                }
                mask[w] = out;
            }
        },
    }
}

fn evalStrCompare(
    x: filter_ast.ExprCompare,
    reads: []const usize,
    read_meanings: []const c.Meaning,
    tile: c.Tile,
    mask: []u64,
) anyerror!void {
    const l_lit: ?c.Text = if (x.left.* == .literal and x.left.literal == .str) x.left.literal.str else null;
    const r_lit: ?c.Text = if (x.right.* == .literal and x.right.literal == .str) x.right.literal.str else null;
    const l_col: ?c.Column = if (x.left.* == .col_ref) blk: {
        const ci = x.left.col_ref.col_idx;
        if (read_meanings[ci] == .null_only) {
            @memset(mask, 0);
            return;
        }
        const col = tile.columns[reads[ci]];
        if (col.data == .omitted) return error.ColumnNotRead;
        if (col.valid.len > 0) for (mask, col.valid[0..mask.len]) |*m, v| {
            m.* &= v;
        };
        break :blk col;
    } else null;
    const r_col: ?c.Column = if (x.right.* == .col_ref) blk: {
        const ci = x.right.col_ref.col_idx;
        if (read_meanings[ci] == .null_only) {
            @memset(mask, 0);
            return;
        }
        const col = tile.columns[reads[ci]];
        if (col.data == .omitted) return error.ColumnNotRead;
        if (col.valid.len > 0) for (mask, col.valid[0..mask.len]) |*m, v| {
            m.* &= v;
        };
        break :blk col;
    } else null;

    switch (x.op) {
        inline else => |cop| {
            for (0..wordCount(tile.len)) |w| {
                var bits = mask[w];
                if (bits == 0) continue;
                const base = w * 64;
                var out: u64 = 0;
                while (bits != 0) : (bits &= bits - 1) {
                    const bi: u6 = @intCast(@ctz(bits));
                    const row = base + bi;
                    const l = l_lit orelse readBytesAt(l_col.?, row);
                    const r = r_lit orelse readBytesAt(r_col.?, row);
                    out |= @as(u64, @intFromBool(eval_tile.cmpOp(cop, c.Text, l, r))) << bi;
                }
                mask[w] = out;
            }
        },
    }
}

fn readBytesAt(col: c.Column, row: usize) c.Text {
    return switch (col.data) {
        .bytes => |vs| vs[row],
        .dictionary => |d| d.values.bytes[d.codes[row]],
        else => unreachable,
    };
}

// ============================================================
// Tests — overflow/tail boundaries, lazy row-order dict faults, SQL boundary values, and row-exact first_failure
// ============================================================

const testing = std.testing;

test "eval_arith: overflow pinned at lanes 63, 64, 1023, 1024 with earlier poison and dirty validity tail" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1026 rows = 16 full words + 2 tail bits (dirty bits 2..63 set in word 16 of valid and keep!).
    const n: usize = 1026;
    const words = wordCount(n);
    const reads = [_]usize{0};

    const Spec = struct {
        meaning: c.Meaning,
        int_type: ast.IntType,
        op: ast.Op,
        good: i64,
        poison: i64,
        rhs: i64,
        want_err: anyerror,
    };
    const specs = [_]Spec{
        .{ .meaning = c.Meaning.int64, .int_type = .i64, .op = .add, .good = 10, .poison = std.math.maxInt(i64), .rhs = 1, .want_err = error.IntegerOverflowAdd },
        .{ .meaning = c.Meaning.int64, .int_type = .i64, .op = .sub, .good = 10, .poison = std.math.minInt(i64), .rhs = 1, .want_err = error.IntegerOverflowSub },
        .{ .meaning = c.Meaning.int32, .int_type = .i32, .op = .add, .good = 10, .poison = std.math.maxInt(i32), .rhs = 1, .want_err = error.IntegerOverflowAdd },
        .{ .meaning = c.Meaning.int32, .int_type = .i32, .op = .sub, .good = 10, .poison = std.math.minInt(i32), .rhs = 1, .want_err = error.IntegerOverflowSub },
        .{ .meaning = c.Meaning.uint32, .int_type = .u32, .op = .sub, .good = 10, .poison = 0, .rhs = 1, .want_err = error.IntegerOverflowSub },
        .{ .meaning = c.Meaning.uint32, .int_type = .u32, .op = .add, .good = 10, .poison = std.math.maxInt(u32), .rhs = 1, .want_err = error.IntegerOverflowAdd },
    };

    for (specs) |sp| {
        const meanings = [_]c.Meaning{sp.meaning};
        var lhs_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64, .int_type = sp.int_type } };
        var rhs_lit: ast.Expr = .{ .literal = .{ .i64 = sp.rhs } };
        const expr: ast.Expr = .{ .binop = .{ .op = sp.op, .left = &lhs_ref, .right = &rhs_lit, .result_type = .i64, .depth = 2, .int = sp.int_type } };

        for ([_]usize{ 63, 64, 1023, 1024 }) |bad_lane| {
            const xs = try a.alloc(i64, n);
            @memset(xs, sp.good);
            const valid = try a.alloc(u64, words);
            const keep = try a.alloc(u64, words);
            @memset(valid, ~@as(u64, 0));
            @memset(keep, ~@as(u64, 0));

            xs[0] = sp.poison;
            valid[0] &= ~@as(u64, 1 << 0);
            xs[5] = sp.poison;
            keep[0] &= ~@as(u64, 1 << 5);

            const clean_tile: c.Tile = .{ .len = n, .keep = keep, .columns = &.{.{ .valid = valid, .data = .{ .int = xs } }} };
            const ok = (try evaluateExpr(a, expr, sp.meaning, &reads, &meanings, clean_tile)).?;
            try testing.expectEqual(if (sp.op == .add) sp.good + sp.rhs else sp.good - sp.rhs, ok.data.int[1]);
            try testing.expectEqual(@as(?Failure, null), try firstExprFailure(expr, &reads, &meanings, clean_tile));

            xs[bad_lane] = sp.poison;
            const bad_tile: c.Tile = .{ .len = n, .keep = keep, .columns = &.{.{ .valid = valid, .data = .{ .int = xs } }} };
            try testing.expectError(sp.want_err, evaluateExpr(a, expr, sp.meaning, &reads, &meanings, bad_tile));
            const fail = (try firstExprFailure(expr, &reads, &meanings, bad_tile)).?;
            try testing.expectEqual(bad_lane, fail.row);
            try testing.expectEqual(sp.want_err, fail.err);
        }
    }
}

test "eval_arith: lazy dictionary arithmetic skips unused/masked MAX and faults in row order, never dict order" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const dict_a = [_]i64{ 1, std.math.maxInt(i32) };
    const codes_ok = [_]u32{ 0, 0, 0, 0 };
    var lhs_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64, .int_type = .i32 } };
    var lit1: ast.Expr = .{ .literal = .{ .i64 = 1 } };
    const add1: ast.Expr = .{ .binop = .{ .op = .add, .left = &lhs_ref, .right = &lit1, .result_type = .i64, .depth = 2, .int = .i32 } };
    const reads = [_]usize{0};
    const meanings = [_]c.Meaning{c.Meaning.int32};

    const ok_tile: c.Tile = .{ .len = 4, .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .int = &dict_a }, .codes = &codes_ok } } }} };
    const out = (try evaluateExpr(a, add1, c.Meaning.int32, &reads, &meanings, ok_tile)).?;
    try testing.expectEqual(@as(i64, 2), out.data.dictionary.values.int[0]);
    try testing.expectEqual(@as(?Failure, null), try firstExprFailure(add1, &reads, &meanings, ok_tile));

    // Row order vs dictionary order: dict = [0, -1], `INT32_MIN // x`.
    // Row 0 uses code 1 (IntegerOverflowDiv), row 1 uses code 0 (DivisionByZero): row 0 wins!
    const dict_div = [_]i64{ 0, -1 };
    const codes_order = [_]u32{ 1, 0, 1, 0 };
    var lit_min: ast.Expr = .{ .literal = .{ .i64 = std.math.minInt(i32) } };
    const div_expr: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &lit_min, .right = &lhs_ref, .result_type = .i64, .depth = 2, .int = .i32 } };
    const order_tile: c.Tile = .{ .len = 4, .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .int = &dict_div }, .codes = &codes_order } } }} };

    try testing.expectError(error.IntegerOverflowDiv, evaluateExpr(a, div_expr, c.Meaning.int32, &reads, &meanings, order_tile));
    const f0 = (try firstExprFailure(div_expr, &reads, &meanings, order_tile)).?;
    try testing.expectEqual(@as(usize, 0), f0.row);
    try testing.expectEqual(error.IntegerOverflowDiv, f0.err);

    const masked_tile: c.Tile = .{ .len = 4, .keep = &.{0b1110}, .columns = order_tile.columns };
    try testing.expectError(error.DivisionByZero, evaluateExpr(a, div_expr, c.Meaning.int32, &reads, &meanings, masked_tile));
    const f1 = (try firstExprFailure(div_expr, &reads, &meanings, masked_tile)).?;
    try testing.expectEqual(@as(usize, 1), f1.row);
    try testing.expectEqual(error.DivisionByZero, f1.err);
}

test "eval_arith: independent SQL boundaries and tile-native expr comparisons" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const reads = [_]usize{0};

    // minInt(i64) % -1 == 0; minInt(i64) // -1 -> IntegerOverflowDiv.
    var i_vals = [_]i64{ std.math.minInt(i64), 7 };
    const i_tile: c.Tile = .{ .len = 2, .columns = &.{.{ .data = .{ .int = &i_vals } }} };
    var ref0: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64, .int_type = .i64 } };
    var neg1: ast.Expr = .{ .literal = .{ .i64 = -1 } };
    const mod_e: ast.Expr = .{ .binop = .{ .op = .mod, .left = &ref0, .right = &neg1, .result_type = .i64, .depth = 2, .int = .i64 } };
    const div_e: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &ref0, .right = &neg1, .result_type = .i64, .depth = 2, .int = .i64 } };
    const mod_out = (try evaluateExpr(a, mod_e, c.Meaning.int64, &reads, &.{c.Meaning.int64}, i_tile)).?;
    try testing.expectEqual(@as(i64, 0), mod_out.data.int[0]);
    try testing.expectEqual(@as(i64, 0), mod_out.data.int[1]);
    try testing.expectError(error.IntegerOverflowDiv, evaluateExpr(a, div_e, c.Meaning.int64, &reads, &.{c.Meaning.int64}, i_tile));

    // i128: minInt(i128) % -1 == 0, minInt(i128) // -1 -> IntegerOverflowDiv.
    var w_vals = [_]i128{ std.math.minInt(i128), 9 };
    const w_tile: c.Tile = .{ .len = 2, .columns = &.{.{ .data = .{ .wide = &w_vals } }} };
    var wref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .dec, .int_type = .i128 } };
    const wmod: ast.Expr = .{ .binop = .{ .op = .mod, .left = &wref, .right = &neg1, .result_type = .dec, .depth = 2, .int = .i128 } };
    const wdiv: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &wref, .right = &neg1, .result_type = .dec, .depth = 2, .int = .i128 } };
    const wmod_out = (try evaluateExpr(a, wmod, c.Meaning.int128, &reads, &.{c.Meaning.int128}, w_tile)).?;
    try testing.expectEqual(@as(i128, 0), wmod_out.data.wide[0]);
    try testing.expectError(error.IntegerOverflowDiv, evaluateExpr(a, wdiv, c.Meaning.int128, &reads, &.{c.Meaning.int128}, w_tile));

    // f64: neg(-0.0) has positive zero bits; 1.0 / 0.0 == +inf; 1.0 // 0.0 -> DivisionByZero; 1.0 % 0.0 -> -nan.
    var d_vals = [_]f64{ -0.0, 1.0 };
    const d_tile: c.Tile = .{ .len = 2, .columns = &.{.{ .data = .{ .double = &d_vals } }} };
    var dref: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var lit0: ast.Expr = .{ .literal = .{ .f64 = 0.0 } };
    const neg_e: ast.Expr = .{ .binop = .{ .op = .neg, .left = &lit0, .right = &dref, .result_type = .f64, .depth = 2 } };
    const neg_out = (try evaluateExpr(a, neg_e, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile)).?;
    try testing.expectEqual(@as(u64, @bitCast(@as(f64, 0.0))), @as(u64, @bitCast(neg_out.data.double[0])));
    try testing.expectEqual(@as(f64, -1.0), neg_out.data.double[1]);

    const fdiv0: ast.Expr = .{ .binop = .{ .op = .div, .left = &dref, .right = &lit0, .result_type = .f64, .depth = 2 } };
    const fdiv_out = (try evaluateExpr(a, fdiv0, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile)).?;
    try testing.expect(std.math.isPositiveInf(fdiv_out.data.double[1]));

    const fintdiv0: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &dref, .right = &lit0, .result_type = .f64, .depth = 2 } };
    try testing.expectError(error.DivisionByZero, evaluateExpr(a, fintdiv0, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile));

    const fmod0: ast.Expr = .{ .binop = .{ .op = .mod, .left = &dref, .right = &lit0, .result_type = .f64, .depth = 2 } };
    const fmod_out = (try evaluateExpr(a, fmod0, c.Meaning.float64, &reads, &.{c.Meaning.float64}, d_tile)).?;
    try testing.expect(std.math.isNan(fmod_out.data.double[1]));
    try testing.expect(std.math.signbit(fmod_out.data.double[1]));

    // Tile-native column-vs-column comparison `d1 < d2` (TPC-H DATE shape) across 66 rows + NULLs.
    var d1: [66]i64 = undefined;
    var d2: [66]i64 = undefined;
    for (0..66) |i| {
        d1[i] = @intCast(i);
        d2[i] = @intCast(if (i % 3 == 0) i + 1 else i);
    }
    var ref_d1: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64, .temporal = .date } };
    var ref_d2: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64, .temporal = .date } };
    const date_cmp: filter_ast.Filter = .{ .expr = .{ .op = .Lt, .left = &ref_d1, .right = &ref_d2 } };
    const dtile: c.Tile = .{ .len = 66, .columns = &.{ .{ .data = .{ .int = &d1 } }, .{ .data = .{ .int = &d2 } } } };
    const date_out = (try eval_tile.evaluateFilter(a, date_cmp, &.{ 0, 1 }, &.{ .date, .date }, dtile)).?;
    for (0..66) |i| try testing.expectEqual(i % 3 == 0, date_out.data.boolean[i]);
}
