//! Tile-native arithmetic expression evaluation, filter expression comparisons, and row-exact `firstExprFailure`.
//!
//! Built on the single-definition `anytype` + explicit `ExecMode`/`ScalarReason` pattern:
//!   - Operands are `SliceSrc(T)` or `ConstSrc(T)` exposing `vec(N, i)` and `at(i)`, so left/right symmetry
//!     is handled at comptime with one loop per execution class (no `col_on_left`, no duplicated const loops).
//!   - Checked vectorized integer ops (`i64 +/-` and narrow SQL widths `i8..i32`, `u8..u32`) share ONE loop
//!     `runCheckedVec`, parameterized by `CheckedRule(op, kind)` which owns both the vector/scalar overflow formula
//!     and its reduction test (`< 0` for 64-bit sign-bit overflow, `!= 0` for narrow bias-shift overflow).
//!   - Infallible `f64` ops (`+ - * / neg`) share ONE loop `runPureVec` (`@Vector(8, f64)`).
//!   - Explicit `.scalar_only` ops (`i64 *`, `//`, `%`, `i128`) share ONE loop `runScalarBin`.
//!   - Vectorized `.expr` comparisons (`WHERE x + 1 > 20`, `WHERE a < b`) share ONE loop `cmpVecLoop` calling
//!     `eval_tile.cmpOp`.
//!   - Dictionaries: infallible `f64` ops run once over `dict.values` when `dict.len <= kept_rows`; fallible integer
//!     ops memoize lazily in **row order** on first use by a kept, valid row so unused/masked/NULL codes never fault.
const std = @import("std");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const ast = @import("../../core/expr/ast.zig");
const expr_eval = @import("../../core/expr/eval.zig");
const filter_ast = @import("../../core/filter/ast.zig");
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
    none, // full signed i64 (checked via sign-bit overflow, `< 0` reduction)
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

/// Explicit execution mode per `(lane, op)`: every non-vectorized op declares its reason at compile time.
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

// ============================================================
// Generic operand sources & single-definition operator rules
// ============================================================

fn SliceSrc(comptime T: type) type {
    return struct {
        vals: []const T,
        pub inline fn vec(self: @This(), comptime N: usize, i: usize) @Vector(N, T) {
            return self.vals[i..][0..N].*;
        }
        pub inline fn at(self: @This(), i: usize) T {
            return self.vals[i];
        }
    };
}

fn ConstSrc(comptime T: type) type {
    return struct {
        val: T,
        pub inline fn vec(self: @This(), comptime N: usize, _: usize) @Vector(N, T) {
            return @splat(self.val);
        }
        pub inline fn at(self: @This(), _: usize) T {
            return self.val;
        }
    };
}

/// Checked vectorized integer rule: owns both the overflow computation (scalar + vector) and its reduction test.
fn CheckedRule(comptime op: ast.Op, comptime kind: NarrowKind) type {
    return struct {
        pub const OvElem = if (kind == .none) i64 else u64;
        pub const err = if (op == .add) error.IntegerOverflowAdd else error.IntegerOverflowSub;

        pub inline fn eval(
            comptime V: type,
            a: V,
            b: V,
        ) struct { V, if (@typeInfo(V) == .vector) @Vector(@typeInfo(V).vector.len, OvElem) else OvElem } {
            const res = if (op == .add) a +% b else a -% b;
            if (comptime kind == .none) {
                const ov = if (op == .add) (a ^ res) & (b ^ res) else (a ^ b) & (a ^ res);
                return .{ res, ov };
            }
            const is_vec = @typeInfo(V) == .vector;
            const U = if (is_vec) @Vector(@typeInfo(V).vector.len, u64) else u64;
            const S = if (is_vec) @Vector(@typeInfo(V).vector.len, u6) else u6;
            const bias: V = if (is_vec) @splat(kind.bias()) else kind.bias();
            const sh: S = if (is_vec) @splat(kind.shift()) else kind.shift();
            return .{ res, @as(U, @bitCast(res +% bias)) >> sh };
        }

        pub inline fn faulted(reduced: OvElem) bool {
            return if (comptime kind == .none) reduced < 0 else reduced != 0;
        }
    };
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
// The four shared execution loops (each written once)
// ============================================================

/// 1. Checked vectorized integer loop (1K-chunked when unmasked, `@select`-masked on partial words, scalar tail).
fn runCheckedVec(comptime Rule: type, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []i64) anyerror!void {
    shapes.mark(.eval_arith_checked_vec);
    const V = @Vector(vec_width, i64);
    const Ov = @Vector(vec_width, Rule.OvElem);
    const B = @Vector(vec_width, bool);
    const zero: Ov = @splat(0);
    const len = out.len;

    if (active == null) {
        var start: usize = 0;
        while (start < len) {
            const end = @min(start + gather_chunk, len);
            var any_ov: Ov = zero;
            var i = start;
            while (i + vec_width <= end) : (i += vec_width) {
                const res, const ov = Rule.eval(V, lhs.vec(vec_width, i), rhs.vec(vec_width, i));
                out[i..][0..vec_width].* = res;
                any_ov |= ov;
            }
            if (Rule.faulted(@reduce(.Or, any_ov))) return Rule.err;
            while (i < end) : (i += 1) {
                const res, const ov = Rule.eval(i64, lhs.at(i), rhs.at(i));
                if (Rule.faulted(ov)) return Rule.err;
                out[i] = res;
            }
            start = end;
        }
        return;
    }

    const mask = active.?;
    const zero_v: V = @splat(0);
    var any_ov: Ov = zero;
    const full_words = len / 64;
    for (0..full_words) |w| {
        const word = mask[w];
        const base = w * 64;
        if (word == 0) {
            @memset(out[base..][0..64], 0);
            continue;
        }
        if (word == ~@as(u64, 0)) {
            var k: usize = 0;
            while (k < 64) : (k += vec_width) {
                const res, const ov = Rule.eval(V, lhs.vec(vec_width, base + k), rhs.vec(vec_width, base + k));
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
                if (byte == 0) {
                    out[base + k ..][0..vec_width].* = zero_v;
                    continue;
                }
                const res, const ov = Rule.eval(V, lhs.vec(vec_width, base + k), rhs.vec(vec_width, base + k));
                out[base + k ..][0..vec_width].* = res;
                const act: B = @bitCast(byte);
                any_ov |= @select(Rule.OvElem, act, ov, zero);
            }
        }
    }
    if (Rule.faulted(@reduce(.Or, any_ov))) return Rule.err;
    if (full_words * 64 < len) {
        const base = full_words * 64;
        @memset(out[base..len], 0);
        var bits = mask[full_words];
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            const res, const ov = Rule.eval(i64, lhs.at(idx), rhs.at(idx));
            if (Rule.faulted(ov)) return Rule.err;
            out[idx] = res;
        }
    }
}

/// 2. Infallible vectorized `f64` loop (`+ - * / neg` across plain+plain, plain+const, const+plain, and dict values).
fn runPureVec(comptime op: ast.Op, lhs: anytype, rhs: anytype, out: []f64) void {
    shapes.mark(.eval_arith_pure_vec);
    comptime std.debug.assert(arithMode(.double, op) == .vector);
    const V = @Vector(vec_width, f64);
    var i: usize = 0;
    while (i + vec_width <= out.len) : (i += vec_width) {
        out[i..][0..vec_width].* = vecDoubleOp(op, V, lhs.vec(vec_width, i), rhs.vec(vec_width, i));
    }
    while (i < out.len) : (i += 1) out[i] = vecDoubleOp(op, f64, lhs.at(i), rhs.at(i));
}

/// 3. Shared scalar binary loop for all explicitly `.scalar_only` ops (`i64 *`, `//`, `%`, `f64 // %`, `i128`).
fn runScalarBin(comptime T: type, ctx: anytype, comptime kernel: anytype, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []T) anyerror!void {
    if (active == null) {
        for (0..out.len) |i| out[i] = try kernel(ctx, lhs.at(i), rhs.at(i));
        return;
    }
    const mask = active.?;
    const words = wordCount(out.len);
    for (0..words) |w| {
        var bits = mask[w];
        const base = w * 64;
        while (bits != 0) : (bits &= bits - 1) {
            const bi: u6 = @intCast(@ctz(bits));
            const idx = base + bi;
            out[idx] = try kernel(ctx, lhs.at(idx), rhs.at(idx));
        }
    }
}

/// 4. Shared 64-wide SIMD comparison loop for `.expr` comparisons (`i64` / `f64`, plain or const on either side).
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

// ============================================================
// Public entry points (`canEvaluateExpr`, `evaluateExpr`, `firstExprFailure`)
// ============================================================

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

// ============================================================
// Tile-level evaluation & dispatch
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
// Integer dispatch
// ============================================================

fn dispatchIntBin(op: ast.Op, kind: NarrowKind, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []i64) anyerror!void {
    switch (op) {
        inline .add, .sub => |aop| switch (kind) {
            inline else => |nk| try runCheckedVec(CheckedRule(aop, nk), lhs, rhs, active, out),
        },
        else => {
            if (active != null) @memset(out, 0);
            const Ctx = struct { op: ast.Op, kind: NarrowKind };
            const k = struct {
                fn f(ctx: Ctx, a: i64, b: i64) anyerror!i64 {
                    return applyIntScalar(ctx.op, ctx.kind, a, b);
                }
            }.f;
            try runScalarBin(i64, Ctx{ .op = op, .kind = kind }, k, lhs, rhs, active, out);
        },
    }
}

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
        try dispatchIntBin(op, kind, SliceSrc(i64){ .vals = lv.column.data.int }, ConstSrc(i64){ .val = rv.int_const }, active, out);
    } else if (rv == .column and lv == .int_const) {
        try dispatchIntBin(op, kind, ConstSrc(i64){ .val = lv.int_const }, SliceSrc(i64){ .vals = rv.column.data.int }, active, out);
    } else if (lv.column.data == .int and rv.column.data == .int) {
        try dispatchIntBin(op, kind, SliceSrc(i64){ .vals = lv.column.data.int }, SliceSrc(i64){ .vals = rv.column.data.int }, active, out);
    } else {
        try runIntGathered(op, kind, lv.column, rv.column, active, out);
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
                out[row] = try applyIntScalar(op, kind, if (col_on_left) dv else const_val, if (col_on_left) const_val else dv);
            }
        }
        return .{ .valid = col.valid, .data = .{ .int = out } };
    }

    shapes.mark(.eval_arith_dict_lazy);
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
                dict_out[code] = try applyIntScalar(op, kind, if (col_on_left) dv else const_val, if (col_on_left) const_val else dv);
                seen[code] = true;
            }
        }
    }
    return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .int = dict_out }, .codes = d.codes[0..len] } } };
}

fn runIntGathered(op: ast.Op, kind: NarrowKind, lc: c.Column, rc: c.Column, active: ?[]const u64, out: []i64) anyerror!void {
    shapes.mark(.eval_arith_gathered);
    var lbuf: [gather_chunk]i64 = undefined;
    var rbuf: [gather_chunk]i64 = undefined;
    var start: usize = 0;
    while (start < out.len) {
        const n = @min(gather_chunk, out.len - start);
        const w0 = start / 64;
        const sub_active: ?[]const u64 = if (active) |m| m[w0 .. w0 + wordCount(n)] else null;
        gatherIntChunk(lc, start, n, sub_active, lbuf[0..n]);
        gatherIntChunk(rc, start, n, sub_active, rbuf[0..n]);
        try dispatchIntBin(op, kind, SliceSrc(i64){ .vals = lbuf[0..n] }, SliceSrc(i64){ .vals = rbuf[0..n] }, sub_active, out[start..][0..n]);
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
            for (0..wordCount(n)) |w| {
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
// Double dispatch
// ============================================================

fn dispatchDoubleBin(op: ast.Op, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []f64) anyerror!void {
    switch (op) {
        inline .add, .sub, .mul, .div, .neg => |dop| runPureVec(dop, lhs, rhs, out),
        else => {
            const k = struct {
                fn f(sop: ast.Op, a: f64, b: f64) anyerror!f64 {
                    return applyDoubleScalar(sop, a, b);
                }
            }.f;
            try runScalarBin(f64, op, k, lhs, rhs, active, out);
        },
    }
}

fn evalDoubleNeg(a: std.mem.Allocator, col: c.Column, len: usize, keep: []const u64) anyerror!c.Column {
    const active = try buildActiveMask(a, len, keep, col.valid, &.{});
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const dlen = dictLenPlain(d.values);
        if (dlen > 0 and dlen <= countActive(active, len)) {
            const d_in = try plainToDouble(a, d.values);
            const d_out = try a.alloc(f64, dlen);
            runPureVec(.neg, ConstSrc(f64){ .val = 0 }, SliceSrc(f64){ .vals = d_in }, d_out);
            return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .double = d_out }, .codes = d.codes[0..len] } } };
        }
    }
    const vals = try colToDouble(a, col, len, active orelse &.{});
    const out = try a.alloc(f64, len);
    runPureVec(.neg, ConstSrc(f64){ .val = 0 }, SliceSrc(f64){ .vals = vals }, out);
    return .{ .valid = col.valid, .data = .{ .double = out } };
}

fn evalDoubleBinOp(a: std.mem.Allocator, op: ast.Op, lv: Val, rv: Val, len: usize, keep: []const u64) anyerror!Val {
    const l_const = valAsDoubleConst(lv);
    const r_const = valAsDoubleConst(rv);
    if (l_const != null and r_const != null) {
        return .{ .double_const = try applyDoubleScalar(op, l_const.?, r_const.?) };
    }
    const infallible = op == .add or op == .sub or op == .mul or op == .div;
    if (infallible and ((lv == .column and lv.column.data == .dictionary and r_const != null) or
        (rv == .column and rv.column.data == .dictionary and l_const != null)))
    {
        const col = if (r_const != null) lv.column else rv.column;
        const d = col.data.dictionary;
        const active = try buildActiveMask(a, len, keep, col.valid, &.{});
        const dlen = dictLenPlain(d.values);
        if (dlen > 0 and dlen <= countActive(active, len)) {
            const d_in = try plainToDouble(a, d.values);
            const d_out = try a.alloc(f64, dlen);
            if (r_const) |rc| {
                try dispatchDoubleBin(op, SliceSrc(f64){ .vals = d_in }, ConstSrc(f64){ .val = rc }, null, d_out);
            } else {
                try dispatchDoubleBin(op, ConstSrc(f64){ .val = l_const.? }, SliceSrc(f64){ .vals = d_in }, null, d_out);
            }
            return .{ .column = .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = .{ .double = d_out }, .codes = d.codes[0..len] } } } };
        }
    }

    const v1 = if (lv == .column) lv.column.valid else &.{};
    const v2 = if (rv == .column) rv.column.valid else &.{};
    const active = try buildActiveMask(a, len, keep, v1, v2);
    const out_valid = try intersectOutValid(a, len, v1, v2);
    const out = try a.alloc(f64, len);
    if (active != null and !infallible) @memset(out, 0);

    if (r_const) |rc| {
        const xs = try colToDouble(a, lv.column, len, active orelse &.{});
        try dispatchDoubleBin(op, SliceSrc(f64){ .vals = xs }, ConstSrc(f64){ .val = rc }, active, out);
    } else if (l_const) |lc| {
        const xs = try colToDouble(a, rv.column, len, active orelse &.{});
        try dispatchDoubleBin(op, ConstSrc(f64){ .val = lc }, SliceSrc(f64){ .vals = xs }, active, out);
    } else {
        const ls = try colToDouble(a, lv.column, len, active orelse &.{});
        const rs = try colToDouble(a, rv.column, len, active orelse &.{});
        try dispatchDoubleBin(op, SliceSrc(f64){ .vals = ls }, SliceSrc(f64){ .vals = rs }, active, out);
    }
    return .{ .column = .{ .valid = out_valid, .data = .{ .double = out } } };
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

// ============================================================
// i128 (HUGEINT) dispatch — explicitly `.scalar_only = .wide_128`
// ============================================================

fn WideColSrc(comptime _: void) type {
    return struct {
        val: Val,
        pub inline fn at(self: @This(), row: usize) i128 {
            return switch (self.val) {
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
    };
}

fn evalWideBinOp(a: std.mem.Allocator, op: ast.Op, lv: Val, rv: Val, len: usize, keep: []const u64) anyerror!Val {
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
    if (active != null) @memset(out, 0);
    const k = struct {
        fn f(wop: ast.Op, x: i128, y: i128) anyerror!i128 {
            return applyWideScalar(wop, x, y);
        }
    }.f;
    try runScalarBin(i128, op, k, WideColSrc({}){ .val = lv }, WideColSrc({}){ .val = rv }, active, out);
    return .{ .column = .{ .valid = out_valid, .data = .{ .wide = out } } };
}

fn valAsWideConst(v: Val) ?i128 {
    return switch (v) {
        .wide_const => |x| x,
        .int_const => |x| x,
        else => null,
    };
}

// ============================================================
// Tile-native filter expression comparisons (`WHERE x + 1 > 20`, `WHERE a < b`) and `expr IS [NOT] NULL`
// ============================================================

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
        .int_const, .wide_const, .double_const => {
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
                // Active-row fallback for dictionary operands (never reads inactive codes).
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
    const ls: WideColSrc({}) = .{ .val = lv };
    const rs: WideColSrc({}) = .{ .val = rv };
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
                    out |= @as(u64, @intFromBool(eval_tile.cmpOp(cop, i128, ls.at(row), rs.at(row)))) << bi;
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
