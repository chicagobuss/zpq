//! Tile-native arithmetic expression evaluation and row-exact `firstExprFailure`.
//!
//! Built on the same single-definition `anytype` + explicit `ExecMode`/`ScalarReason` table pattern as `eval_tile.zig`:
//!   - `i64` `+`/`-`: `@Vector(8, i64)` with bitwise sign-bit overflow (`< 0` reduction) for 64-bit BIGINT, and wrapping
//!     `+%`/`-%` + unsigned bias-shift check (`!= 0` reduction) for narrow SQL widths (`i8..i32`, `u8..u32`).
//!   - `f64` `+`/`-`/`*`/`/`/`neg`: `@Vector(8, f64)` infallible IEEE arithmetic.
//!   - `i64 *`: explicit `.scalar_only = .no_vec_mul64` (probe showed 1.4-1.5x regression if vectorized on SSE2/AVX2).
//!   - `//`, `%`: explicit `.scalar_only = .division`.
//!   - `i128` (`HUGEINT`): explicit `.scalar_only = .wide_128`.
//!   - Dictionaries: infallible `f64` kernels run once over `dict.values` when `dict.len <= kept_rows`; fallible integer
//!     kernels memoize lazily in **row order** on first use by a kept, valid row so unused/masked/NULL codes never fault.
const std = @import("std");
const c = @import("../contract.zig");
const ast = @import("../../core/expr/ast.zig");
const expr_eval = @import("../../core/expr/eval.zig");
const eval_tile = @import("eval_tile.zig");

const ExecMode = eval_tile.ExecMode;
const Failure = eval_tile.Failure;
const wordCount = eval_tile.wordCount;
const fullMask = eval_tile.fullMask;
const initMask = eval_tile.initMask;

const stack_dict_max = 4096;
const gather_chunk = 1024;
const vec_width = 8;

/// Narrow SQL integer widths that travel in the `.int` (`i64`) lane and check overflow via `(u64(res +% bias) >> bits) != 0`.
const NarrowKind = enum {
    none, // full signed i64 (checked via sign-bit overflow)
    i8,
    i16,
    i32,
    u8,
    u16,
    u32,

    fn fromIntType(it: ?ast.IntType) NarrowKind {
        return switch (it orelse return .none) {
            .i8 => .i8,
            .i16 => .i16,
            .i32 => .i32,
            .u8 => .u8,
            .u16 => .u16,
            .u32 => .u32,
            .i64, .u64, .i128 => .none,
        };
    }

    fn bias(comptime self: NarrowKind) i64 {
        return switch (self) {
            .i8 => 1 << 7,
            .i16 => 1 << 15,
            .i32 => 1 << 31,
            .u8, .u16, .u32, .none => 0,
        };
    }

    fn shift(comptime self: NarrowKind) u6 {
        return switch (self) {
            .i8, .u8 => 8,
            .i16, .u16 => 16,
            .i32, .u32 => 32,
            .none => 0,
        };
    }

    fn minVal(self: NarrowKind) i64 {
        return switch (self) {
            .none => std.math.minInt(i64),
            .i8 => std.math.minInt(i8),
            .i16 => std.math.minInt(i16),
            .i32 => std.math.minInt(i32),
            .u8, .u16, .u32 => 0,
        };
    }

    fn maxVal(self: NarrowKind) i64 {
        return switch (self) {
            .none => std.math.maxInt(i64),
            .i8 => std.math.maxInt(i8),
            .i16 => std.math.maxInt(i16),
            .i32 => std.math.maxInt(i32),
            .u8 => std.math.maxInt(u8),
            .u16 => std.math.maxInt(u16),
            .u32 => std.math.maxInt(u32),
        };
    }
};

pub fn arithMode(comptime lane: c.Lane, comptime op: ast.Op) ExecMode {
    return switch (lane) {
        .int => switch (op) {
            .add, .sub => .{ .vector = vec_width },
            .mul => .{ .scalar_only = .no_vec_mul64 },
            .intdiv, .mod, .div => .{ .scalar_only = .division },
            .concat, .neg => unreachable,
        },
        .double => switch (op) {
            .add, .sub, .mul, .div, .neg => .{ .vector = vec_width },
            .intdiv, .mod => .{ .scalar_only = .division },
            .concat => unreachable,
        },
        .wide => .{ .scalar_only = .wide_128 },
        .bytes => .{ .scalar_only = .variable_bytes },
        .boolean => unreachable,
    };
}

/// Whether `e` can be evaluated completely on `Tile`s by `eval_arith`.
pub fn canEvaluateExpr(e: ast.Expr, read_meanings: []const c.Meaning) bool {
    if (e.isBoolean() or e.temporal() != null or e.isDecimal()) return false;
    return switch (e) {
        .literal => |lit| switch (lit) {
            .i64, .i128, .f64, .null_ => true,
            .str, .bool_, .dec => false,
        },
        .col_ref => |cr| blk: {
            if (cr.col_idx >= read_meanings.len) break :blk false;
            const m = read_meanings[cr.col_idx];
            if (m == .null_only) break :blk true;
            if (cr.expr_type == .str or cr.physical_type == .BOOLEAN or cr.temporal != null or cr.dec != null) break :blk false;
            break :blk switch (m.lane()) {
                .int, .wide, .double => true,
                else => false,
            };
        },
        .binop => |b| blk: {
            if (b.op == .concat or b.dec != null) break :blk false;
            if (b.int == .u64) break :blk false;
            const ok_res = b.result_type == .i64 or b.result_type == .f64 or (b.result_type == .dec and b.int == .i128);
            if (!ok_res) break :blk false;
            if (b.op == .neg) break :blk canEvaluateExpr(b.right.*, read_meanings);
            break :blk canEvaluateExpr(b.left.*, read_meanings) and canEvaluateExpr(b.right.*, read_meanings);
        },
        .call, .case_ => false,
    };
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

const ScalarRow = union(enum) {
    null_,
    int: i64,
    wide: i128,
    double: f64,

    fn asInt(self: ScalarRow) !i64 {
        return switch (self) {
            .int => |v| v,
            else => error.TypeMismatch,
        };
    }

    fn asWide(self: ScalarRow) !i128 {
        return switch (self) {
            .int => |v| v,
            .wide => |v| v,
            else => error.TypeMismatch,
        };
    }

    fn asDouble(self: ScalarRow) !f64 {
        return switch (self) {
            .double => |v| v,
            .int => |v| @floatFromInt(v),
            .wide => |v| @floatFromInt(v),
            else => error.TypeMismatch,
        };
    }
};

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
            else => error.UnsupportedType,
        },
        .col_ref => |cr| {
            const col = tile.columns[reads[cr.col_idx]];
            if (col.data == .omitted) return error.ColumnNotRead;
            if (read_meanings[cr.col_idx] == .null_only) return .null_;
            if (col.valid.len > 0 and !c.isSet(col.valid, row)) return .null_;
            return readTileRow(col, row);
        },
        .binop => |b| {
            if (b.op == .neg) {
                const rv = try evalScalarRow(b.right.*, reads, read_meanings, tile, row);
                if (rv == .null_) return .null_;
                return .{ .double = -(try rv.asDouble()) };
            }
            const lv = try evalScalarRow(b.left.*, reads, read_meanings, tile, row);
            const rv = try evalScalarRow(b.right.*, reads, read_meanings, tile, row);
            if (lv == .null_ or rv == .null_) return .null_;
            return switch (b.result_type) {
                .i64 => .{ .int = try applyIntScalar(b.op, NarrowKind.fromIntType(b.int), try lv.asInt(), try rv.asInt()) },
                .f64 => .{ .double = try applyDoubleScalar(b.op, try lv.asDouble(), try rv.asDouble()) },
                .dec => .{ .wide = try applyWideScalar(b.op, try lv.asWide(), try rv.asWide()) },
                .str => error.UnsupportedType,
            };
        },
        else => return error.UnsupportedType,
    }
}

fn readTileRow(col: c.Column, row: usize) anyerror!ScalarRow {
    return switch (col.data) {
        .int => |vs| .{ .int = vs[row] },
        .wide => |vs| .{ .wide = vs[row] },
        .double => |vs| .{ .double = vs[row] },
        .dictionary => |d| blk: {
            const code = d.codes[row];
            break :blk switch (d.values) {
                .int => |vs| .{ .int = vs[code] },
                .wide => |vs| .{ .wide = vs[code] },
                .double => |vs| .{ .double = vs[code] },
                else => error.UnsupportedType,
            };
        },
        else => error.UnsupportedType,
    };
}

// ============================================================
// Single-definition vector + scalar arithmetic kernels
// ============================================================

inline fn vecAddSubSignOv(comptime op: ast.Op, comptime V: type, a: V, b: V) struct { V, V } {
    return switch (op) {
        .add => blk: {
            const res = a +% b;
            break :blk .{ res, (a ^ res) & (b ^ res) };
        },
        .sub => blk: {
            const res = a -% b;
            break :blk .{ res, (a ^ b) & (a ^ res) };
        },
        else => comptime unreachable,
    };
}

inline fn vecAddSubNarrowOv(
    comptime op: ast.Op,
    comptime kind: NarrowKind,
    comptime V: type,
    a: V,
    b: V,
) struct { V, if (@typeInfo(V) == .vector) @Vector(@typeInfo(V).vector.len, u64) else u64 } {
    const is_vec = @typeInfo(V) == .vector;
    const U = if (is_vec) @Vector(@typeInfo(V).vector.len, u64) else u64;
    const S = if (is_vec) @Vector(@typeInfo(V).vector.len, u6) else u6;
    const bias: V = if (is_vec) @splat(kind.bias()) else kind.bias();
    const sh: S = if (is_vec) @splat(kind.shift()) else kind.shift();
    const res = if (op == .add) a +% b else a -% b;
    const ov: U = @as(U, @bitCast(res +% bias)) >> sh;
    return .{ res, ov };
}

inline fn vecDoubleOp(comptime op: ast.Op, comptime V: type, a: V, b: V) V {
    return switch (op) {
        .add => a + b,
        .sub => a - b,
        .mul => a * b,
        .div => a / b,
        .neg => -b,
        else => comptime unreachable,
    };
}

fn applyIntScalar(op: ast.Op, kind: NarrowKind, a: i64, b: i64) anyerror!i64 {
    switch (op) {
        .add => {
            const res, const ov = @addWithOverflow(a, b);
            if (ov != 0 or res < kind.minVal() or res > kind.maxVal()) return error.IntegerOverflowAdd;
            return res;
        },
        .sub => {
            const res, const ov = @subWithOverflow(a, b);
            if (ov != 0 or res < kind.minVal() or res > kind.maxVal()) return error.IntegerOverflowSub;
            return res;
        },
        .mul => {
            const res, const ov = @mulWithOverflow(a, b);
            if (ov != 0 or res < kind.minVal() or res > kind.maxVal()) return error.IntegerOverflowMul;
            return res;
        },
        .intdiv, .div => {
            if (b == 0) return error.DivisionByZero;
            if (a == kind.minVal() and b == -1) return error.IntegerOverflowDiv;
            return @divTrunc(a, b);
        },
        .mod => {
            if (b == 0) return error.DivisionByZero;
            if (b == -1) return 0;
            return @rem(a, b);
        },
        else => return error.TypeMismatch,
    }
}

fn applyDoubleScalar(op: ast.Op, a: f64, b: f64) anyerror!f64 {
    return switch (op) {
        .add => a + b,
        .sub => a - b,
        .mul => a * b,
        .div => a / b,
        .neg => -b,
        .intdiv => if (b == 0) error.DivisionByZero else a / b,
        .mod => expr_eval.floatRem(f64, a, b),
        .concat => error.TypeMismatch,
    };
}

fn applyWideScalar(op: ast.Op, a: i128, b: i128) anyerror!i128 {
    return switch (op) {
        .add => std.math.add(i128, a, b) catch error.IntegerOverflowAdd,
        .sub => std.math.sub(i128, a, b) catch error.IntegerOverflowSub,
        .mul => std.math.mul(i128, a, b) catch error.IntegerOverflowMul,
        .intdiv, .div => {
            if (b == 0) return error.DivisionByZero;
            if (a == std.math.minInt(i128) and b == -1) return error.IntegerOverflowDiv;
            return @divTrunc(a, b);
        },
        .mod => {
            if (b == 0) return error.DivisionByZero;
            if (b == -1) return 0;
            return @rem(a, b);
        },
        else => error.TypeMismatch,
    };
}

// ============================================================
// Tile-level evaluation
// ============================================================

const Val = union(enum) {
    null_const,
    int_const: i64,
    wide_const: i128,
    double_const: f64,
    column: c.Column,
};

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
                    .null_const => unreachable,
                };
            }
            const lv = try evalVal(a, b.left.*, reads, read_meanings, tile, keep);
            const rv = try evalVal(a, b.right.*, reads, read_meanings, tile, keep);
            if (lv == .null_const or rv == .null_const) return .null_const;

            return switch (b.result_type) {
                .i64 => evalIntBinOp(a, b.op, NarrowKind.fromIntType(b.int), lv, rv, tile.len, keep),
                .f64 => evalDoubleBinOp(a, b.op, lv, rv, tile.len, keep),
                .dec => evalWideBinOp(a, b.op, lv, rv, tile.len, keep),
                .str => error.UnsupportedType,
            };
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
    }
}

/// Build an active bitmask intersecting `keep`, `v1`, and `v2`, always clearing dirty bits beyond `len`.
/// Returns null when all rows `0..len` are active (unmasked fast path).
fn buildActiveMask(
    a: std.mem.Allocator,
    len: usize,
    keep: []const u64,
    v1: []const u64,
    v2: []const u64,
) !?[]u64 {
    if (keep.len == 0 and v1.len == 0 and v2.len == 0) return null;
    const words = wordCount(len);
    const mask = try a.alloc(u64, words);
    initMask(mask, keep, len);
    if (v1.len > 0) for (mask, v1[0..words]) |*m, v| {
        m.* &= v;
    };
    if (v2.len > 0) for (mask, v2[0..words]) |*m, v| {
        m.* &= v;
    };
    return mask;
}

/// Build the output validity bitmap intersecting `v1` and `v2` (preserving `len` tail cleanliness).
fn intersectOutValid(a: std.mem.Allocator, len: usize, v1: []const u64, v2: []const u64) ![]const u64 {
    if (v1.len == 0) return v2;
    if (v2.len == 0) return v1;
    const words = wordCount(len);
    const out = try a.alloc(u64, words);
    for (out, v1[0..words], v2[0..words]) |*dst, a_w, b_w| dst.* = a_w & b_w;
    const rem = len & 63;
    if (rem != 0 and words > 0) out[words - 1] &= fullMask(rem);
    return out;
}

fn countActive(active: ?[]const u64, len: usize) usize {
    const m = active orelse return len;
    var total: usize = 0;
    for (m) |w| total += @popCount(w);
    return total;
}

// ============================================================
// i64 arithmetic (vectorized +/- with sign-ov / narrow shift-ov; scalar */div/mod; lazy row-order dict)
// ============================================================

fn evalIntBinOp(
    a: std.mem.Allocator,
    op: ast.Op,
    kind: NarrowKind,
    lv: Val,
    rv: Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    if (lv == .int_const and rv == .int_const) {
        return .{ .int_const = try applyIntScalar(op, kind, lv.int_const, rv.int_const) };
    }
    // dict op const or const op dict -> lazy memoized in row order.
    if (lv == .column and lv.column.data == .dictionary and rv == .int_const) {
        return .{ .column = try evalIntDictConst(a, op, kind, lv.column, rv.int_const, true, len, keep) };
    }
    if (rv == .column and rv.column.data == .dictionary and lv == .int_const) {
        return .{ .column = try evalIntDictConst(a, op, kind, rv.column, lv.int_const, false, len, keep) };
    }

    const out = try a.alloc(i64, len);
    const v1 = if (lv == .column) lv.column.valid else &.{};
    const v2 = if (rv == .column) rv.column.valid else &.{};
    const active = try buildActiveMask(a, len, keep, v1, v2);
    const out_valid = try intersectOutValid(a, len, v1, v2);

    if (lv == .column and rv == .int_const) {
        try runIntPlainConst(op, kind, lv.column.data.int, rv.int_const, true, active, out);
        return .{ .column = .{ .valid = out_valid, .data = .{ .int = out } } };
    }
    if (rv == .column and lv == .int_const) {
        try runIntPlainConst(op, kind, rv.column.data.int, lv.int_const, false, active, out);
        return .{ .column = .{ .valid = out_valid, .data = .{ .int = out } } };
    }

    // column op column: plain+plain directly, or gather dictionary inputs in 1,024-row stack chunks.
    const lc = lv.column;
    const rc = rv.column;
    if (lc.data == .int and rc.data == .int) {
        try runIntPlainPlain(op, kind, lc.data.int, rc.data.int, active, out);
    } else {
        try runIntGathered(op, kind, lc, rc, active, out);
    }
    return .{ .column = .{ .valid = out_valid, .data = .{ .int = out } } };
}

/// Lazy memoized dictionary arithmetic in **row order**: evaluates each code on first use by a kept, valid row.
/// Unused, NULL, or masked-out dictionary entries are never evaluated and never fault.
fn evalIntDictConst(
    a: std.mem.Allocator,
    op: ast.Op,
    kind: NarrowKind,
    col: c.Column,
    const_val: i64,
    col_on_left: bool,
    len: usize,
    keep: []const u64,
) anyerror!c.Column {
    const d = col.data.dictionary;
    const dvals = d.values.int;
    const active = try buildActiveMask(a, len, keep, col.valid, &.{});
    const kept = countActive(active, len);

    // Sparse tile (`dict.len > kept`): compute directly into a plain column on active bits in row order.
    if (dvals.len == 0 or dvals.len > kept) {
        const out = try a.alloc(i64, len);
        @memset(out, 0);
        const words = wordCount(len);
        for (0..words) |w| {
            const base = w * 64;
            const rem = @min(64, len - base);
            var bits = if (active) |m| m[w] else fullMask(rem);
            while (bits != 0) : (bits &= bits - 1) {
                const bi: u6 = @intCast(@ctz(bits));
                const row = base + bi;
                const dv = dvals[d.codes[row]];
                const lhs = if (col_on_left) dv else const_val;
                const rhs = if (col_on_left) const_val else dv;
                out[row] = try applyIntScalar(op, kind, lhs, rhs);
            }
        }
        return .{ .valid = col.valid, .data = .{ .int = out } };
    }

    // Memoize on first kept, valid row use in input order.
    var stack_seen: [stack_dict_max]bool = undefined;
    const seen: []bool = if (dvals.len <= stack_dict_max) stack_seen[0..dvals.len] else try a.alloc(bool, dvals.len);
    @memset(seen, false);
    const dict_out = try a.alloc(i64, dvals.len);
    @memset(dict_out, 0);

    const words = wordCount(len);
    for (0..words) |w| {
        const base = w * 64;
        const rem = @min(64, len - base);
        var bits = if (active) |m| m[w] else fullMask(rem);
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const code = d.codes[base + bi];
            if (!seen[code]) {
                const dv = dvals[code];
                const lhs = if (col_on_left) dv else const_val;
                const rhs = if (col_on_left) const_val else dv;
                dict_out[code] = try applyIntScalar(op, kind, lhs, rhs);
                seen[code] = true;
            }
        }
    }
    return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .int = dict_out }, .codes = d.codes } } };
}

fn runIntPlainPlain(
    op: ast.Op,
    kind: NarrowKind,
    ls: []const i64,
    rs: []const i64,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    switch (op) {
        inline .add, .sub => |aop| switch (kind) {
            .none => try runIntAddSubFull(aop, ls, rs, active, out),
            inline else => |nk| try runIntAddSubNarrow(aop, nk, ls, rs, active, out),
        },
        else => try runIntScalarLoop(op, kind, ls, rs, active, out),
    }
}

fn runIntPlainConst(
    op: ast.Op,
    kind: NarrowKind,
    xs: []const i64,
    const_val: i64,
    col_on_left: bool,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    switch (op) {
        inline .add, .sub => |aop| switch (kind) {
            .none => try runIntAddSubFullConst(aop, xs, const_val, col_on_left, active, out),
            inline else => |nk| try runIntAddSubNarrowConst(aop, nk, xs, const_val, col_on_left, active, out),
        },
        else => {
            const len = xs.len;
            const words = wordCount(len);
            if (active == null) {
                for (xs, out) |x, *dst| {
                    dst.* = try applyIntScalar(op, kind, if (col_on_left) x else const_val, if (col_on_left) const_val else x);
                }
                return;
            }
            const mask = active.?;
            for (0..words) |w| {
                var bits = mask[w];
                const base = w * 64;
                if (bits == 0) continue;
                while (bits != 0) : (bits &= bits - 1) {
                    const bi: u6 = @intCast(@ctz(bits));
                    const idx = base + bi;
                    const x = xs[idx];
                    out[idx] = try applyIntScalar(op, kind, if (col_on_left) x else const_val, if (col_on_left) const_val else x);
                }
            }
        },
    }
}

fn runIntScalarLoop(
    op: ast.Op,
    kind: NarrowKind,
    ls: []const i64,
    rs: []const i64,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    if (active == null) {
        for (ls, rs, out) |l, r, *dst| dst.* = try applyIntScalar(op, kind, l, r);
        return;
    }
    const mask = active.?;
    const words = wordCount(ls.len);
    for (0..words) |w| {
        var bits = mask[w];
        const base = w * 64;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            out[idx] = try applyIntScalar(op, kind, ls[idx], rs[idx]);
        }
    }
}

/// Vectorized 64-bit signed `+`/`-` with bitwise sign-bit overflow (`< 0` reduction), 1K chunked when unmasked,
/// `@select` masked when nullable/filtered so poisoned inactive lanes never trigger false positives.
fn runIntAddSubFull(
    comptime op: ast.Op,
    ls: []const i64,
    rs: []const i64,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    comptime std.debug.assert(arithMode(.int, op) == .vector);
    const V = @Vector(vec_width, i64);
    const ov_err = if (op == .add) error.IntegerOverflowAdd else error.IntegerOverflowSub;
    const len = ls.len;

    if (active == null) {
        var start: usize = 0;
        while (start < len) {
            const end = @min(start + gather_chunk, len);
            var any_ov: V = @splat(0);
            var i = start;
            while (i + vec_width <= end) : (i += vec_width) {
                const res, const ov = vecAddSubSignOv(op, V, ls[i..][0..vec_width].*, rs[i..][0..vec_width].*);
                out[i..][0..vec_width].* = res;
                any_ov |= ov;
            }
            if (@reduce(.Or, any_ov) < 0) return ov_err;
            while (i < end) : (i += 1) {
                const res, const ov = vecAddSubSignOv(op, i64, ls[i], rs[i]);
                if (ov < 0) return ov_err;
                out[i] = res;
            }
            start = end;
        }
        return;
    }

    const mask = active.?;
    const B = @Vector(vec_width, bool);
    const zero: V = @splat(0);
    var any_ov: V = zero;
    const full_words = len / 64;
    for (0..full_words) |w| {
        const word = mask[w];
        if (word == 0) continue;
        const base = w * 64;
        if (word == ~@as(u64, 0)) {
            var k: usize = 0;
            while (k < 64) : (k += vec_width) {
                const res, const ov = vecAddSubSignOv(op, V, ls[base + k ..][0..vec_width].*, rs[base + k ..][0..vec_width].*);
                out[base + k ..][0..vec_width].* = res;
                any_ov |= ov;
            }
        } else {
            var k: usize = 0;
            var rem = word;
            while (k < 64) : ({
                k += vec_width;
                rem >>= vec_width;
            }) {
                const byte: u8 = @truncate(rem);
                if (byte == 0) continue;
                const res, const ov = vecAddSubSignOv(op, V, ls[base + k ..][0..vec_width].*, rs[base + k ..][0..vec_width].*);
                out[base + k ..][0..vec_width].* = res;
                const act: B = @bitCast(byte);
                any_ov |= @select(i64, act, ov, zero);
            }
        }
    }
    if (@reduce(.Or, any_ov) < 0) return ov_err;
    if (full_words * 64 < len) {
        const base = full_words * 64;
        var bits = mask[full_words];
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            const res, const ov = vecAddSubSignOv(op, i64, ls[idx], rs[idx]);
            if (ov < 0) return ov_err;
            out[idx] = res;
        }
    }
}

fn runIntAddSubFullConst(
    comptime op: ast.Op,
    xs: []const i64,
    const_val: i64,
    col_on_left: bool,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    const V = @Vector(vec_width, i64);
    const cv: V = @splat(const_val);
    const ov_err = if (op == .add) error.IntegerOverflowAdd else error.IntegerOverflowSub;
    const len = xs.len;

    if (active == null) {
        var start: usize = 0;
        while (start < len) {
            const end = @min(start + gather_chunk, len);
            var any_ov: V = @splat(0);
            var i = start;
            while (i + vec_width <= end) : (i += vec_width) {
                const vx: V = xs[i..][0..vec_width].*;
                const res, const ov = if (col_on_left) vecAddSubSignOv(op, V, vx, cv) else vecAddSubSignOv(op, V, cv, vx);
                out[i..][0..vec_width].* = res;
                any_ov |= ov;
            }
            if (@reduce(.Or, any_ov) < 0) return ov_err;
            while (i < end) : (i += 1) {
                const res, const ov = if (col_on_left) vecAddSubSignOv(op, i64, xs[i], const_val) else vecAddSubSignOv(op, i64, const_val, xs[i]);
                if (ov < 0) return ov_err;
                out[i] = res;
            }
            start = end;
        }
        return;
    }

    const mask = active.?;
    const B = @Vector(vec_width, bool);
    const zero: V = @splat(0);
    var any_ov: V = zero;
    const full_words = len / 64;
    for (0..full_words) |w| {
        const word = mask[w];
        if (word == 0) continue;
        const base = w * 64;
        if (word == ~@as(u64, 0)) {
            var k: usize = 0;
            while (k < 64) : (k += vec_width) {
                const vx: V = xs[base + k ..][0..vec_width].*;
                const res, const ov = if (col_on_left) vecAddSubSignOv(op, V, vx, cv) else vecAddSubSignOv(op, V, cv, vx);
                out[base + k ..][0..vec_width].* = res;
                any_ov |= ov;
            }
        } else {
            var k: usize = 0;
            var rem = word;
            while (k < 64) : ({
                k += vec_width;
                rem >>= vec_width;
            }) {
                const byte: u8 = @truncate(rem);
                if (byte == 0) continue;
                const vx: V = xs[base + k ..][0..vec_width].*;
                const res, const ov = if (col_on_left) vecAddSubSignOv(op, V, vx, cv) else vecAddSubSignOv(op, V, cv, vx);
                out[base + k ..][0..vec_width].* = res;
                const act: B = @bitCast(byte);
                any_ov |= @select(i64, act, ov, zero);
            }
        }
    }
    if (@reduce(.Or, any_ov) < 0) return ov_err;
    if (full_words * 64 < len) {
        const base = full_words * 64;
        var bits = mask[full_words];
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            const res, const ov = if (col_on_left) vecAddSubSignOv(op, i64, xs[idx], const_val) else vecAddSubSignOv(op, i64, const_val, xs[idx]);
            if (ov < 0) return ov_err;
            out[idx] = res;
        }
    }
}

/// Vectorized narrow SQL integer `+`/`-` (`i8..i32`, `u8..u32` in `i64` lane) using unsigned bias-shift check with
/// `!= 0` reduction (never `< 0`: e.g. `INT32_MAX + 1` shifts to `1`, whose sign bit is 0).
fn runIntAddSubNarrow(
    comptime op: ast.Op,
    comptime kind: NarrowKind,
    ls: []const i64,
    rs: []const i64,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    const V = @Vector(vec_width, i64);
    const U = @Vector(vec_width, u64);
    const ov_err = if (op == .add) error.IntegerOverflowAdd else error.IntegerOverflowSub;
    const len = ls.len;

    if (active == null) {
        var start: usize = 0;
        while (start < len) {
            const end = @min(start + gather_chunk, len);
            var any_ov: U = @splat(0);
            var i = start;
            while (i + vec_width <= end) : (i += vec_width) {
                const res, const ov = vecAddSubNarrowOv(op, kind, V, ls[i..][0..vec_width].*, rs[i..][0..vec_width].*);
                out[i..][0..vec_width].* = res;
                any_ov |= ov;
            }
            if (@reduce(.Or, any_ov) != 0) return ov_err;
            while (i < end) : (i += 1) {
                const res, const ov = vecAddSubNarrowOv(op, kind, i64, ls[i], rs[i]);
                if (ov != 0) return ov_err;
                out[i] = res;
            }
            start = end;
        }
        return;
    }

    const mask = active.?;
    const B = @Vector(vec_width, bool);
    const zero: U = @splat(0);
    var any_ov: U = zero;
    const full_words = len / 64;
    for (0..full_words) |w| {
        const word = mask[w];
        if (word == 0) continue;
        const base = w * 64;
        if (word == ~@as(u64, 0)) {
            var k: usize = 0;
            while (k < 64) : (k += vec_width) {
                const res, const ov = vecAddSubNarrowOv(op, kind, V, ls[base + k ..][0..vec_width].*, rs[base + k ..][0..vec_width].*);
                out[base + k ..][0..vec_width].* = res;
                any_ov |= ov;
            }
        } else {
            var k: usize = 0;
            var rem = word;
            while (k < 64) : ({
                k += vec_width;
                rem >>= vec_width;
            }) {
                const byte: u8 = @truncate(rem);
                if (byte == 0) continue;
                const res, const ov = vecAddSubNarrowOv(op, kind, V, ls[base + k ..][0..vec_width].*, rs[base + k ..][0..vec_width].*);
                out[base + k ..][0..vec_width].* = res;
                const act: B = @bitCast(byte);
                any_ov |= @select(u64, act, ov, zero);
            }
        }
    }
    if (@reduce(.Or, any_ov) != 0) return ov_err;
    if (full_words * 64 < len) {
        const base = full_words * 64;
        var bits = mask[full_words];
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            const res, const ov = vecAddSubNarrowOv(op, kind, i64, ls[idx], rs[idx]);
            if (ov != 0) return ov_err;
            out[idx] = res;
        }
    }
}

fn runIntAddSubNarrowConst(
    comptime op: ast.Op,
    comptime kind: NarrowKind,
    xs: []const i64,
    const_val: i64,
    col_on_left: bool,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    const V = @Vector(vec_width, i64);
    const U = @Vector(vec_width, u64);
    const cv: V = @splat(const_val);
    const ov_err = if (op == .add) error.IntegerOverflowAdd else error.IntegerOverflowSub;
    const len = xs.len;

    if (active == null) {
        var start: usize = 0;
        while (start < len) {
            const end = @min(start + gather_chunk, len);
            var any_ov: U = @splat(0);
            var i = start;
            while (i + vec_width <= end) : (i += vec_width) {
                const vx: V = xs[i..][0..vec_width].*;
                const res, const ov = if (col_on_left) vecAddSubNarrowOv(op, kind, V, vx, cv) else vecAddSubNarrowOv(op, kind, V, cv, vx);
                out[i..][0..vec_width].* = res;
                any_ov |= ov;
            }
            if (@reduce(.Or, any_ov) != 0) return ov_err;
            while (i < end) : (i += 1) {
                const res, const ov = if (col_on_left) vecAddSubNarrowOv(op, kind, i64, xs[i], const_val) else vecAddSubNarrowOv(op, kind, i64, const_val, xs[i]);
                if (ov != 0) return ov_err;
                out[i] = res;
            }
            start = end;
        }
        return;
    }

    const mask = active.?;
    const B = @Vector(vec_width, bool);
    const zero: U = @splat(0);
    var any_ov: U = zero;
    const full_words = len / 64;
    for (0..full_words) |w| {
        const word = mask[w];
        if (word == 0) continue;
        const base = w * 64;
        if (word == ~@as(u64, 0)) {
            var k: usize = 0;
            while (k < 64) : (k += vec_width) {
                const vx: V = xs[base + k ..][0..vec_width].*;
                const res, const ov = if (col_on_left) vecAddSubNarrowOv(op, kind, V, vx, cv) else vecAddSubNarrowOv(op, kind, V, cv, vx);
                out[base + k ..][0..vec_width].* = res;
                any_ov |= ov;
            }
        } else {
            var k: usize = 0;
            var rem = word;
            while (k < 64) : ({
                k += vec_width;
                rem >>= vec_width;
            }) {
                const byte: u8 = @truncate(rem);
                if (byte == 0) continue;
                const vx: V = xs[base + k ..][0..vec_width].*;
                const res, const ov = if (col_on_left) vecAddSubNarrowOv(op, kind, V, vx, cv) else vecAddSubNarrowOv(op, kind, V, cv, vx);
                out[base + k ..][0..vec_width].* = res;
                const act: B = @bitCast(byte);
                any_ov |= @select(u64, act, ov, zero);
            }
        }
    }
    if (@reduce(.Or, any_ov) != 0) return ov_err;
    if (full_words * 64 < len) {
        const base = full_words * 64;
        var bits = mask[full_words];
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            const res, const ov = if (col_on_left) vecAddSubNarrowOv(op, kind, i64, xs[idx], const_val) else vecAddSubNarrowOv(op, kind, i64, const_val, xs[idx]);
            if (ov != 0) return ov_err;
            out[idx] = res;
        }
    }
}

/// Gather dictionary operands into 1,024-row stack chunks (never reading inactive codes!) and call `runIntPlainPlain`.
fn runIntGathered(
    op: ast.Op,
    kind: NarrowKind,
    lc: c.Column,
    rc: c.Column,
    active: ?[]const u64,
    out: []i64,
) anyerror!void {
    var lbuf: [gather_chunk]i64 = undefined;
    var rbuf: [gather_chunk]i64 = undefined;
    const len = out.len;
    var start: usize = 0;
    while (start < len) {
        const n = @min(gather_chunk, len - start);
        const w0 = start / 64;
        const nw = wordCount(n);
        const sub_active: ?[]const u64 = if (active) |m| m[w0 .. w0 + nw] else null;
        gatherIntChunk(lc, start, n, sub_active, lbuf[0..n]);
        gatherIntChunk(rc, start, n, sub_active, rbuf[0..n]);
        try runIntPlainPlain(op, kind, lbuf[0..n], rbuf[0..n], sub_active, out[start..][0..n]);
        start += n;
    }
}

fn gatherIntChunk(col: c.Column, start: usize, n: usize, sub_active: ?[]const u64, dst: []i64) void {
    switch (col.data) {
        .int => |vs| @memcpy(dst, vs[start..][0..n]),
        .dictionary => |d| {
            const vals = d.values.int;
            const codes = d.codes[start..][0..n];
            if (sub_active == null) {
                for (codes, dst) |cd, *o| o.* = vals[cd];
                return;
            }
            const mask = sub_active.?;
            const nw = wordCount(n);
            for (0..nw) |w| {
                const base = w * 64;
                const rem = @min(64, n - base);
                const word = mask[w] & fullMask(rem);
                if (word == 0) {
                    @memset(dst[base..][0..rem], 0);
                } else if (word == fullMask(rem)) {
                    for (codes[base..][0..rem], dst[base..][0..rem]) |cd, *o| o.* = vals[cd];
                } else {
                    @memset(dst[base..][0..rem], 0);
                    var bits = word;
                    while (bits != 0) : (bits &= bits - 1) {
                        const bi: u6 = @intCast(@ctz(bits));
                        dst[base + bi] = vals[codes[base + bi]];
                    }
                }
            }
        },
        else => unreachable,
    }
}

// ============================================================
// f64 arithmetic (explicit @Vector(8, f64) for +/-/*/div/neg; scalar for // and %)
// ============================================================

fn evalDoubleNeg(a: std.mem.Allocator, col: c.Column, len: usize, keep: []const u64) anyerror!c.Column {
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const active = try buildActiveMask(a, len, keep, col.valid, &.{});
        const dlen = dictLenPlain(d.values);
        if (dlen > 0 and dlen <= countActive(active, len)) {
            const d_in = try plainToDouble(a, d.values);
            const d_out = try a.alloc(f64, dlen);
            runDoubleNegVec(d_in, d_out);
            return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .double = d_out }, .codes = d.codes } } };
        }
    }
    const vals = try colToDouble(a, col, len, keep);
    const out = try a.alloc(f64, len);
    runDoubleNegVec(vals, out);
    return .{ .valid = col.valid, .data = .{ .double = out } };
}

fn runDoubleNegVec(in: []const f64, out: []f64) void {
    const V = @Vector(vec_width, f64);
    var i: usize = 0;
    while (i + vec_width <= in.len) : (i += vec_width) {
        out[i..][0..vec_width].* = vecDoubleOp(.neg, V, @as(V, @splat(0)), in[i..][0..vec_width].*);
    }
    while (i < in.len) : (i += 1) out[i] = -in[i];
}

fn evalDoubleBinOp(
    a: std.mem.Allocator,
    op: ast.Op,
    lv: Val,
    rv: Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    const l_const = valAsDoubleConst(lv);
    const r_const = valAsDoubleConst(rv);
    if (l_const != null and r_const != null) {
        return .{ .double_const = try applyDoubleScalar(op, l_const.?, r_const.?) };
    }
    // Infallible dict op const: evaluate once over dict.values when dict.len <= kept_rows.
    const infallible = op == .add or op == .sub or op == .mul or op == .div;
    if (infallible and lv == .column and lv.column.data == .dictionary and r_const != null) {
        const col = lv.column;
        const d = col.data.dictionary;
        const active = try buildActiveMask(a, len, keep, col.valid, &.{});
        const dlen = dictLenPlain(d.values);
        if (dlen > 0 and dlen <= countActive(active, len)) {
            const d_in = try plainToDouble(a, d.values);
            const d_out = try a.alloc(f64, dlen);
            runDoubleConstVec(op, d_in, r_const.?, true, d_out);
            return .{ .column = .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .double = d_out }, .codes = d.codes } } } };
        }
    }
    if (infallible and rv == .column and rv.column.data == .dictionary and l_const != null) {
        const col = rv.column;
        const d = col.data.dictionary;
        const active = try buildActiveMask(a, len, keep, col.valid, &.{});
        const dlen = dictLenPlain(d.values);
        if (dlen > 0 and dlen <= countActive(active, len)) {
            const d_in = try plainToDouble(a, d.values);
            const d_out = try a.alloc(f64, dlen);
            runDoubleConstVec(op, d_in, l_const.?, false, d_out);
            return .{ .column = .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .double = d_out }, .codes = d.codes } } } };
        }
    }

    const v1 = if (lv == .column) lv.column.valid else &.{};
    const v2 = if (rv == .column) rv.column.valid else &.{};
    const active = try buildActiveMask(a, len, keep, v1, v2);
    const out_valid = try intersectOutValid(a, len, v1, v2);
    const out = try a.alloc(f64, len);

    if (lv == .column and r_const != null) {
        const xs = try colToDouble(a, lv.column, len, active orelse &.{});
        if (infallible) {
            runDoubleConstVec(op, xs, r_const.?, true, out);
        } else {
            try runDoubleConstScalar(op, xs, r_const.?, true, active, out);
        }
        return .{ .column = .{ .valid = out_valid, .data = .{ .double = out } } };
    }
    if (rv == .column and l_const != null) {
        const xs = try colToDouble(a, rv.column, len, active orelse &.{});
        if (infallible) {
            runDoubleConstVec(op, xs, l_const.?, false, out);
        } else {
            try runDoubleConstScalar(op, xs, l_const.?, false, active, out);
        }
        return .{ .column = .{ .valid = out_valid, .data = .{ .double = out } } };
    }

    const ls = try colToDouble(a, lv.column, len, active orelse &.{});
    const rs = try colToDouble(a, rv.column, len, active orelse &.{});
    if (infallible) {
        runDoublePlainVec(op, ls, rs, out);
    } else {
        try runDoublePlainScalar(op, ls, rs, active, out);
    }
    return .{ .column = .{ .valid = out_valid, .data = .{ .double = out } } };
}

fn runDoublePlainVec(op: ast.Op, ls: []const f64, rs: []const f64, out: []f64) void {
    const V = @Vector(vec_width, f64);
    switch (op) {
        inline .add, .sub, .mul, .div => |dop| {
            var i: usize = 0;
            while (i + vec_width <= ls.len) : (i += vec_width) {
                out[i..][0..vec_width].* = vecDoubleOp(dop, V, ls[i..][0..vec_width].*, rs[i..][0..vec_width].*);
            }
            while (i < ls.len) : (i += 1) out[i] = vecDoubleOp(dop, f64, ls[i], rs[i]);
        },
        else => unreachable,
    }
}

fn runDoubleConstVec(op: ast.Op, xs: []const f64, const_val: f64, col_on_left: bool, out: []f64) void {
    const V = @Vector(vec_width, f64);
    const cv: V = @splat(const_val);
    switch (op) {
        inline .add, .sub, .mul, .div => |dop| {
            var i: usize = 0;
            while (i + vec_width <= xs.len) : (i += vec_width) {
                const vx: V = xs[i..][0..vec_width].*;
                out[i..][0..vec_width].* = if (col_on_left) vecDoubleOp(dop, V, vx, cv) else vecDoubleOp(dop, V, cv, vx);
            }
            while (i < xs.len) : (i += 1) {
                out[i] = if (col_on_left) vecDoubleOp(dop, f64, xs[i], const_val) else vecDoubleOp(dop, f64, const_val, xs[i]);
            }
        },
        else => unreachable,
    }
}

fn runDoubleConstScalar(op: ast.Op, xs: []const f64, const_val: f64, col_on_left: bool, active: ?[]const u64, out: []f64) anyerror!void {
    if (active == null) {
        for (xs, out) |x, *dst| dst.* = try applyDoubleScalar(op, if (col_on_left) x else const_val, if (col_on_left) const_val else x);
        return;
    }
    const mask = active.?;
    const words = wordCount(xs.len);
    for (0..words) |w| {
        var bits = mask[w];
        const base = w * 64;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            const x = xs[idx];
            out[idx] = try applyDoubleScalar(op, if (col_on_left) x else const_val, if (col_on_left) const_val else x);
        }
    }
}

fn runDoublePlainScalar(op: ast.Op, ls: []const f64, rs: []const f64, active: ?[]const u64, out: []f64) anyerror!void {
    if (active == null) {
        for (ls, rs, out) |l, r, *dst| dst.* = try applyDoubleScalar(op, l, r);
        return;
    }
    const mask = active.?;
    const words = wordCount(ls.len);
    for (0..words) |w| {
        var bits = mask[w];
        const base = w * 64;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            out[idx] = try applyDoubleScalar(op, ls[idx], rs[idx]);
        }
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
        .double => |vs| return vs,
        .int => |vs| {
            const out = try a.alloc(f64, len);
            if (active.len == 0) {
                for (vs, out) |v, *o| o.* = @floatFromInt(v);
            } else {
                for (vs, out, 0..) |v, *o, i| o.* = if (c.isSet(active, i)) @floatFromInt(v) else 0;
            }
            return out;
        },
        .wide => |vs| {
            const out = try a.alloc(f64, len);
            if (active.len == 0) {
                for (vs, out) |v, *o| o.* = @floatFromInt(v);
            } else {
                for (vs, out, 0..) |v, *o, i| o.* = if (c.isSet(active, i)) @floatFromInt(v) else 0;
            }
            return out;
        },
        .dictionary => |d| {
            const out = try a.alloc(f64, len);
            const dvals = try plainToDouble(a, d.values);
            if (active.len == 0) {
                for (d.codes, out) |cd, *o| o.* = dvals[cd];
            } else {
                for (d.codes, out, 0..) |cd, *o, i| o.* = if (c.isSet(active, i)) dvals[cd] else 0;
            }
            return out;
        },
        else => return error.UnsupportedType,
    }
}

// ============================================================
// i128 (HUGEINT) arithmetic — explicitly `.scalar_only = .wide_128`
// ============================================================

fn evalWideBinOp(
    a: std.mem.Allocator,
    op: ast.Op,
    lv: Val,
    rv: Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    comptime std.debug.assert(arithMode(.wide, .add) == .scalar_only);
    const l_const = valAsWideConst(lv);
    const r_const = valAsWideConst(rv);
    if (l_const != null and r_const != null) {
        return .{ .wide_const = try applyWideScalar(op, l_const.?, r_const.?) };
    }
    const v1 = if (lv == .column) lv.column.valid else &.{};
    const v2 = if (rv == .column) rv.column.valid else &.{};
    const active = try buildActiveMask(a, len, keep, v1, v2);
    const out_valid = try intersectOutValid(a, len, v1, v2);
    const out = try a.alloc(i128, len);

    const words = wordCount(len);
    for (0..words) |w| {
        const base = w * 64;
        const rem = @min(64, len - base);
        var bits = if (active) |m| m[w] else fullMask(rem);
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const row = base + bi;
            const l = if (l_const) |v| v else try readWideAt(lv.column, row);
            const r = if (r_const) |v| v else try readWideAt(rv.column, row);
            out[row] = try applyWideScalar(op, l, r);
        }
    }
    return .{ .column = .{ .valid = out_valid, .data = .{ .wide = out } } };
}

fn valAsWideConst(v: Val) ?i128 {
    return switch (v) {
        .wide_const => |x| x,
        .int_const => |x| x,
        else => null,
    };
}

fn readWideAt(col: c.Column, row: usize) anyerror!i128 {
    return switch (col.data) {
        .wide => |vs| vs[row],
        .int => |vs| vs[row],
        .dictionary => |d| switch (d.values) {
            .wide => |vs| vs[d.codes[row]],
            .int => |vs| vs[d.codes[row]],
            else => error.UnsupportedType,
        },
        else => error.UnsupportedType,
    };
}

// ============================================================
// Tests — Astra conditions 1, 2, 3 + boundary truth tables + row-exact first_failure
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

    // Test both full BIGINT (sign-bit < 0) and narrow INT32 / UINT32 (shift != 0).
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
            // Set ALL bits including dirty tail bits 2..63 of the final word!
            @memset(valid, ~@as(u64, 0));
            @memset(keep, ~@as(u64, 0));

            // Earlier poisoned rows: lane 0 is NULL, lane 5 is unkept. Neither may trigger overflow.
            xs[0] = sp.poison;
            valid[0] &= ~@as(u64, 1 << 0);
            xs[5] = sp.poison;
            keep[0] &= ~@as(u64, 1 << 5);

            // Clean tile with only poisoned inactive/NULL lanes must succeed!
            const clean_tile: c.Tile = .{ .len = n, .keep = keep, .columns = &.{.{ .valid = valid, .data = .{ .int = xs } }} };
            const ok = (try evaluateExpr(a, expr, sp.meaning, &reads, &meanings, clean_tile)).?;
            try testing.expectEqual(if (sp.op == .add) sp.good + sp.rhs else sp.good - sp.rhs, ok.data.int[1]);
            try testing.expectEqual(@as(?Failure, null), try firstExprFailure(expr, &reads, &meanings, clean_tile));

            // Now poison `bad_lane` (kept and valid): eval errors and firstExprFailure names exact `bad_lane`.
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

    // Dictionary [1, INT32_MAX]: row 0..3 all use code 0 -> unused MAX never faults.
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

    // Row order vs dictionary order: dict = [0, -1], expression `INT32_MIN // x`.
    // Code 0 causes DivisionByZero, code 1 causes IntegerOverflowDiv.
    // Row 0 uses code 1 (IntegerOverflowDiv) and row 1 uses code 0 (DivisionByZero): row 0 MUST win!
    const dict_div = [_]i64{ 0, -1 };
    const codes_order = [_]u32{ 1, 0, 1, 0 };
    var lit_min: ast.Expr = .{ .literal = .{ .i64 = std.math.minInt(i32) } };
    const div_expr: ast.Expr = .{ .binop = .{ .op = .intdiv, .left = &lit_min, .right = &lhs_ref, .result_type = .i64, .depth = 2, .int = .i32 } };
    const order_tile: c.Tile = .{ .len = 4, .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .int = &dict_div }, .codes = &codes_order } } }} };

    try testing.expectError(error.IntegerOverflowDiv, evaluateExpr(a, div_expr, c.Meaning.int32, &reads, &meanings, order_tile));
    const f0 = (try firstExprFailure(div_expr, &reads, &meanings, order_tile)).?;
    try testing.expectEqual(@as(usize, 0), f0.row);
    try testing.expectEqual(error.IntegerOverflowDiv, f0.err);

    // Mask out row 0: now row 1 (code 0 -> DivisionByZero) is the first kept row and MUST win!
    const masked_tile: c.Tile = .{ .len = 4, .keep = &.{0b1110}, .columns = order_tile.columns };
    try testing.expectError(error.DivisionByZero, evaluateExpr(a, div_expr, c.Meaning.int32, &reads, &meanings, masked_tile));
    const f1 = (try firstExprFailure(div_expr, &reads, &meanings, masked_tile)).?;
    try testing.expectEqual(@as(usize, 1), f1.row);
    try testing.expectEqual(error.DivisionByZero, f1.err);
}

test "eval_arith: independent SQL boundaries (intdiv/mod minInt/-1, i128, f64 neg -0.0 and mod -nan)" {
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
    try testing.expect(std.math.signbit(fmod_out.data.double[1])); // negative quiet NaN
}
