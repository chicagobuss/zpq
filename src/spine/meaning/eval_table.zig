//! Compile-time `{ op, bind, kernel }` binary operator table for tile-native expression evaluation.
//!
//! Each table entry declares `(op, bind, kernel, mode)` in one place:
//!   - `comptime` reads the input/output `Lane`s and fallibility directly from `@typeInfo(@TypeOf(kernel))`
//!     and asserts at bind time that `bind`'s output `Meaning.lane()` matches the kernel's return lane.
//!   - `BoundBinOp` sizes and aligns its inline context buffer at comptime across all rules, so adding a
//!     new operator with a new context struct needs zero changes to dispatch, masking, dictionary handling,
//!     or `firstFailure`.
//!   - All tile-level forms (`const+const`, `dict+const`/`const+dict` with row-order lazy memoization for
//!     fallible ops, `plain+plain`/`plain+const`/`const+plain`, and chunked active-row gather for mixed
//!     dictionary operands) live here once.
const std = @import("std");
const builtin = @import("builtin");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const ast = @import("../../core/expr/ast.zig");
const expr_eval = @import("../../core/expr/eval.zig");
const eval_tile = @import("eval_tile.zig");

pub const ExecMode = eval_tile.ExecMode;
const wordCount = eval_tile.wordCount;
const fullMask = eval_tile.fullMask;
const initMask = eval_tile.initMask;

pub const vec_width: usize = 8;
pub const gather_chunk: usize = 1024;
const stack_dict_max: usize = 4096;

/// Metadata supplied to every rule's `bind` function.
pub const Operand = struct {
    meaning: c.Meaning,
    /// Set when the operand is an integer literal; lets integer rules fit literals into narrow SQL widths
    /// (`TINYINT + 1 -> TINYINT`, `TINYINT + 200 -> SMALLINT`).
    int_lit: ?i128 = null,
};

pub fn BindResult(comptime Ctx: type) type {
    return struct {
        meaning: c.Meaning,
        ctx: Ctx,
    };
}

/// Scalar row value for `firstFailure` and comptime oracle checks.
pub const ScalarRow = union(enum) {
    null_,
    int: i64,
    wide: i128,
    double: f64,
};

/// Tile-level intermediate value (constant or evaluated column).
pub const Val = union(enum) {
    null_const,
    int_const: i64,
    wide_const: i128,
    double_const: f64,
    column: c.Column,
};

pub fn laneOf(comptime T: type) c.Lane {
    return switch (T) {
        i64 => .int,
        i128 => .wide,
        f64 => .double,
        bool => .boolean,
        c.Text => .bytes,
        else => @compileError("unsupported kernel lane type: " ++ @typeName(T)),
    };
}

// ============================================================
// Operand sources & single-definition vectorized loops
// ============================================================

pub fn SliceSrc(comptime T: type) type {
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

pub fn ConstSrc(comptime T: type) type {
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

/// Adapter that casts an `i64` source (`SliceSrc(i64)` or `ConstSrc(i64)`) to `f64` in registers.
fn FloatCastSrc(comptime Inner: type) type {
    return struct {
        inner: Inner,
        pub inline fn vec(self: @This(), comptime N: usize, i: usize) @Vector(N, f64) {
            return @floatFromInt(self.inner.vec(N, i));
        }
        pub inline fn at(self: @This(), i: usize) f64 {
            return @floatFromInt(self.inner.at(i));
        }
    };
}

/// Two-way runtime source for `.scalar_only` rules so each scalar rule compiles one loop instead of three.
fn ScalarSrc(comptime T: type) type {
    return union(enum) {
        slice: []const T,
        scalar: T,
        pub inline fn at(self: @This(), i: usize) T {
            return switch (self) {
                .slice => |s| s[i],
                .scalar => |v| v,
            };
        }
    };
}

/// Narrow SQL integer widths that travel in the `.int` (`i64`) lane and check overflow via `(u64(res +% bias) >> bits) != 0`.
pub const NarrowKind = enum {
    none,
    i8,
    i16,
    i32,
    u8,
    u16,
    u32,

    pub fn fromIntType(it: ?ast.IntType) NarrowKind {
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

    pub fn minVal(self: NarrowKind) i64 {
        return switch (self) {
            .none => std.math.minInt(i64),
            .i8 => std.math.minInt(i8),
            .i16 => std.math.minInt(i16),
            .i32 => std.math.minInt(i32),
            .u8, .u16, .u32 => 0,
        };
    }

    pub fn maxVal(self: NarrowKind) i64 {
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

/// Shared checked vectorized integer loop (1K-chunked when unmasked, `@select`-masked on partial words, scalar tail).
pub fn runCheckedVec(comptime Rule: type, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []i64) anyerror!void {
    shapes.mark(.eval_arith_checked_vec);
    const V = @Vector(vec_width, i64);
    const Ov = @Vector(vec_width, Rule.OvElem);
    const B = @Vector(vec_width, bool);
    const zero: Ov = @splat(0);
    const zero_v: V = @splat(0);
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

pub inline fn vecDoubleOp(comptime op: ast.Op, comptime V: type, a: V, b: V) V {
    return switch (op) {
        .add => a + b,
        .sub => a - b,
        .mul => a * b,
        .div => a / b,
        .neg => -b,
        else => comptime unreachable,
    };
}

/// Shared infallible vectorized `f64` loop (`+ - * / neg`).
pub fn runPureVec(comptime op: ast.Op, lhs: anytype, rhs: anytype, out: []f64) void {
    shapes.mark(.eval_arith_pure_vec);
    const V = @Vector(vec_width, f64);
    var i: usize = 0;
    while (i + vec_width <= out.len) : (i += vec_width) {
        out[i..][0..vec_width].* = vecDoubleOp(op, V, lhs.vec(vec_width, i), rhs.vec(vec_width, i));
    }
    while (i < out.len) : (i += 1) out[i] = vecDoubleOp(op, f64, lhs.at(i), rhs.at(i));
}

/// Shared scalar binary loop for all `.scalar_only` rules.
fn runScalarBin(comptime Out: type, ctx: anytype, comptime kernel: anytype, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []Out) anyerror!void {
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

// ============================================================
// Compile-time rule constructor (reads lanes off `kernel_fn`)
// ============================================================

pub const FamilyTag = enum { int, double, wide, decimal };

pub fn binRule(
    comptime family_val: FamilyTag,
    comptime op_val: ast.Op,
    comptime bind_fn: anytype,
    comptime kernel_fn: anytype,
    comptime mode_val: ExecMode,
    comptime vec_helper: anytype,
) type {
    const k_info = @typeInfo(@TypeOf(kernel_fn)).@"fn";
    comptime {
        std.debug.assert(k_info.param_types.len == 3);
        const CtxT = k_info.param_types[0].?;
        const b_info = @typeInfo(@TypeOf(bind_fn)).@"fn";
        std.debug.assert(b_info.param_types.len == 2);
        std.debug.assert(b_info.param_types[0].? == Operand and b_info.param_types[1].? == Operand);
        std.debug.assert(b_info.return_type.? == ?BindResult(CtxT));
        const has_vec = @TypeOf(vec_helper) != @TypeOf(null);
        std.debug.assert((mode_val == .vector) == has_vec);
    }
    const ret_type = k_info.return_type.?;
    const is_fallible = @typeInfo(ret_type) == .error_union;
    const OutT = if (is_fallible) @typeInfo(ret_type).error_union.payload else ret_type;

    return struct {
        pub const family: FamilyTag = family_val;
        pub const op: ast.Op = op_val;
        pub const Ctx = k_info.param_types[0].?;
        pub const L = k_info.param_types[1].?;
        pub const R = k_info.param_types[2].?;
        pub const Out = OutT;
        pub const fallible: bool = is_fallible;
        pub const lhs_lane: c.Lane = laneOf(L);
        pub const rhs_lane: c.Lane = laneOf(R);
        pub const out_lane: c.Lane = laneOf(Out);
        pub const mode: ExecMode = mode_val;
        pub const bind = bind_fn;
        pub const kernel = kernel_fn;
        pub const vec = vec_helper;

        pub inline fn call(ctx: Ctx, a: L, b: R) anyerror!Out {
            return if (fallible) kernel_fn(ctx, a, b) else kernel_fn(ctx, a, b);
        }
    };
}

const Sig = struct { type, type, type };

/// Spread one `(ops, sigs, Family, mode)` declaration into typed `binRule` entries at comptime.
fn family(
    comptime ops: []const ast.Op,
    comptime sigs: []const Sig,
    comptime Family: type,
    comptime mode: ExecMode,
) [ops.len * sigs.len]type {
    var out: [ops.len * sigs.len]type = undefined;
    var k: usize = 0;
    for (ops) |op| {
        for (sigs) |sig| {
            const L = sig[0];
            const R = sig[1];
            const Out = sig[2];
            out[k] = binRule(
                Family.tag,
                op,
                Family.bind(op, L, R, Out),
                Family.kernel(op, L, R, Out),
                mode,
                if (mode == .vector) Family.vec(op, L, R, Out) else null,
            );
            k += 1;
        }
    }
    return out;
}

fn countRules(comptime groups: anytype) usize {
    var n: usize = 0;
    for (groups) |g| n += g.len;
    return n;
}

fn concatRules(comptime groups: anytype) [countRules(groups)]type {
    var out: [countRules(groups)]type = undefined;
    var k: usize = 0;
    for (groups) |g| {
        for (g) |R| {
            out[k] = R;
            k += 1;
        }
    }
    return out;
}

// ============================================================
// Rule definitions: Int, Double, Wide (i128)
// ============================================================

fn isUnsigned64(m: c.Meaning) bool {
    return m == .int and m.int.bits == 64 and !m.int.signed;
}

fn meaningOfIntType(t: ast.IntType) c.Meaning {
    return switch (t) {
        .i8 => c.Meaning.int8,
        .i16 => c.Meaning.int16,
        .i32 => c.Meaning.int32,
        .i64 => c.Meaning.int64,
        .u8 => c.Meaning.uint8,
        .u16 => c.Meaning.uint16,
        .u32 => c.Meaning.uint32,
        .u64 => c.Meaning.uint64,
        .i128 => c.Meaning.int128,
    };
}

fn resolveArithInt(l: Operand, r: Operand) ?ast.IntType {
    const lt = ast.IntType.ofMeaning(l.meaning) orelse return null;
    const rt = ast.IntType.ofMeaning(r.meaning) orelse return null;
    if (lt == .u64 or rt == .u64) return null;
    if (l.int_lit == null or r.int_lit == null) {
        if (r.int_lit) |v| return if (lt.holds(v)) lt else ast.IntType.combine(lt, ast.IntType.ofValue(v));
        if (l.int_lit) |v| return if (rt.holds(v)) rt else ast.IntType.combine(ast.IntType.ofValue(v), rt);
    }
    return ast.IntType.combine(lt, rt);
}

fn bindInt(l: Operand, r: Operand) ?BindResult(NarrowKind) {
    if (l.meaning != .int or r.meaning != .int) return null;
    if (l.meaning.lane() != .int or r.meaning.lane() != .int) return null;
    const res = resolveArithInt(l, r) orelse return null;
    if (res == .i128 or res == .u64) return null;
    return .{ .meaning = meaningOfIntType(res), .ctx = NarrowKind.fromIntType(res) };
}

fn intKernel(comptime op: ast.Op) fn (NarrowKind, i64, i64) anyerror!i64 {
    return struct {
        fn f(kind: NarrowKind, a: i64, b: i64) anyerror!i64 {
            return switch (op) {
                .add => blk: {
                    const res, const ov = @addWithOverflow(a, b);
                    if (ov != 0 or res < kind.minVal() or res > kind.maxVal()) return error.IntegerOverflowAdd;
                    break :blk res;
                },
                .sub => blk: {
                    const res, const ov = @subWithOverflow(a, b);
                    if (ov != 0 or res < kind.minVal() or res > kind.maxVal()) return error.IntegerOverflowSub;
                    break :blk res;
                },
                .mul => blk: {
                    const res, const ov = @mulWithOverflow(a, b);
                    if (ov != 0 or res < kind.minVal() or res > kind.maxVal()) return error.IntegerOverflowMul;
                    break :blk res;
                },
                .intdiv => blk: {
                    if (b == 0) return error.DivisionByZero;
                    if (a == kind.minVal() and b == -1) return error.IntegerOverflowDiv;
                    break :blk @divTrunc(a, b);
                },
                .mod => blk: {
                    if (b == 0) return error.DivisionByZero;
                    if (b == -1) break :blk 0;
                    break :blk @rem(a, b);
                },
                else => comptime unreachable,
            };
        }
    }.f;
}

fn vecIntChecked(comptime op: ast.Op) type {
    return struct {
        pub fn run(kind: NarrowKind, lhs: anytype, rhs: anytype, active: ?[]const u64, out: []i64) anyerror!void {
            switch (kind) {
                inline else => |nk| try runCheckedVec(CheckedRule(op, nk), lhs, rhs, active, out),
            }
        }
    };
}

fn bindDouble(comptime op: ast.Op) fn (Operand, Operand) ?BindResult(void) {
    return struct {
        fn f(l: Operand, r: Operand) ?BindResult(void) {
            if (isUnsigned64(l.meaning) or isUnsigned64(r.meaning)) return null;
            const l_ok = l.meaning == .int or l.meaning == .float;
            const r_ok = r.meaning == .int or r.meaning == .float;
            if (!l_ok or !r_ok) return null;
            if (op != .div and l.meaning != .float and r.meaning != .float) return null;
            return .{ .meaning = c.Meaning.float64, .ctx = {} };
        }
    }.f;
}

inline fn toF64(comptime T: type, v: T) f64 {
    return if (T == f64) v else @floatFromInt(v);
}

fn doublePureKernel(comptime op: ast.Op, comptime L: type, comptime R: type) fn (void, L, R) f64 {
    return struct {
        fn f(_: void, a: L, b: R) f64 {
            const x = toF64(L, a);
            const y = toF64(R, b);
            return switch (op) {
                .add => x + y,
                .sub => x - y,
                .mul => x * y,
                .div => x / y,
                else => comptime unreachable,
            };
        }
    }.f;
}

fn doubleFallibleKernel(comptime op: ast.Op, comptime L: type, comptime R: type) fn (void, L, R) anyerror!f64 {
    return struct {
        fn f(_: void, a: L, b: R) anyerror!f64 {
            const x = toF64(L, a);
            const y = toF64(R, b);
            return switch (op) {
                .intdiv => if (y == 0) error.DivisionByZero else x / y,
                .mod => expr_eval.floatRem(f64, x, y),
                else => comptime unreachable,
            };
        }
    }.f;
}

fn vecDouble(comptime op: ast.Op, comptime L: type, comptime R: type) type {
    return struct {
        pub fn run(_: void, lhs: anytype, rhs: anytype, _: ?[]const u64, out: []f64) anyerror!void {
            const ls = if (L == f64) lhs else FloatCastSrc(@TypeOf(lhs)){ .inner = lhs };
            const rs = if (R == f64) rhs else FloatCastSrc(@TypeOf(rhs)){ .inner = rhs };
            runPureVec(op, ls, rs, out);
        }
    };
}

fn bindWide(l: Operand, r: Operand) ?BindResult(void) {
    if (l.meaning != .int or r.meaning != .int) return null;
    if (isUnsigned64(l.meaning) or isUnsigned64(r.meaning)) return null;
    if (l.meaning.lane() != .wide and r.meaning.lane() != .wide) return null;
    return .{ .meaning = c.Meaning.int128, .ctx = {} };
}

fn wideKernel(comptime op: ast.Op, comptime L: type, comptime R: type) fn (void, L, R) anyerror!i128 {
    return struct {
        fn f(_: void, a_in: L, b_in: R) anyerror!i128 {
            const a: i128 = a_in;
            const b: i128 = b_in;
            return switch (op) {
                .add => std.math.add(i128, a, b) catch error.IntegerOverflowAdd,
                .sub => std.math.sub(i128, a, b) catch error.IntegerOverflowSub,
                .mul => std.math.mul(i128, a, b) catch error.IntegerOverflowMul,
                .intdiv => blk: {
                    if (b == 0) return error.DivisionByZero;
                    if (a == std.math.minInt(i128) and b == -1) return error.IntegerOverflowDiv;
                    break :blk @divTrunc(a, b);
                },
                .mod => blk: {
                    if (b == 0) return error.DivisionByZero;
                    if (b == -1) break :blk 0;
                    break :blk @rem(a, b);
                },
                else => comptime unreachable,
            };
        }
    }.f;
}

const DecAddCtx = struct {
    l_factor: i128,
    r_factor: i128,
    l_bound: u128,
    r_bound: u128,
    bound: u128,
};

fn decSpecOf(op: Operand) ?struct { spec: ast.Dec, check_38: bool } {
    return switch (op.meaning) {
        .decimal => |d| blk: {
            if (d.precision < 1 or d.precision > ast.Dec.max_precision or d.scale < 0 or d.scale > d.precision) break :blk null;
            break :blk .{ .spec = .{ .precision = d.precision, .scale = @intCast(d.scale) }, .check_38 = false };
        },
        .int => |i| blk: {
            if (i.bits == 64 and !i.signed) break :blk null;
            if (i.bits <= 32) break :blk .{ .spec = ast.Dec.ofInt(10), .check_38 = false };
            if (i.bits == 64) break :blk .{ .spec = ast.Dec.ofInt(19), .check_38 = false };
            if (i.bits == 128) break :blk .{ .spec = ast.Dec.ofInt(38), .check_38 = true };
            break :blk null;
        },
        else => null,
    };
}

fn bindDecAdd(comptime Out: type) fn (Operand, Operand) ?BindResult(DecAddCtx) {
    return struct {
        fn f(l: Operand, r: Operand) ?BindResult(DecAddCtx) {
            if (l.meaning != .decimal and r.meaning != .decimal) return null;
            const ls = decSpecOf(l) orelse return null;
            const rs = decSpecOf(r) orelse return null;
            const out_spec = ast.Dec.addSub(ls.spec, rs.spec);
            const out_meaning: c.Meaning = .{ .decimal = .{ .precision = out_spec.precision, .scale = @intCast(out_spec.scale) } };
            if (out_meaning.lane() != laneOf(Out)) return null;
            const pow10_38: u128 = @intCast(ast.pow10(ast.Dec.max_precision));
            const digits = @as(u16, @max(ls.spec.precision - ls.spec.scale, rs.spec.precision - rs.spec.scale)) +
                @max(ls.spec.scale, rs.spec.scale);
            const op_bound: u128 = if (digits <= ast.Dec.max_precision)
                std.math.maxInt(u128)
            else
                @intCast(ast.Dec.common(ls.spec, rs.spec).bound());
            return .{
                .meaning = out_meaning,
                .ctx = .{
                    .l_factor = ast.pow10(out_spec.scale - ls.spec.scale),
                    .r_factor = ast.pow10(out_spec.scale - rs.spec.scale),
                    .l_bound = if (ls.check_38) @min(op_bound, pow10_38) else op_bound,
                    .r_bound = if (rs.check_38) @min(op_bound, pow10_38) else op_bound,
                    .bound = @intCast(out_spec.bound()),
                },
            };
        }
    }.f;
}

fn decAddSub(comptime op: ast.Op, comptime L: type, comptime R: type, comptime Out: type) fn (DecAddCtx, L, R) anyerror!Out {
    return struct {
        fn f(ctx: DecAddCtx, a: L, b: R) anyerror!Out {
            const sx = std.math.mul(i128, @as(i128, a), ctx.l_factor) catch return error.DecimalOverflow;
            if (@abs(sx) >= ctx.l_bound) return error.DecimalOverflow;
            const sy = std.math.mul(i128, @as(i128, b), ctx.r_factor) catch return error.DecimalOverflow;
            if (@abs(sy) >= ctx.r_bound) return error.DecimalOverflow;
            const res = (if (op == .add) std.math.add(i128, sx, sy) else std.math.sub(i128, sx, sy)) catch return error.DecimalOverflow;
            if (@abs(res) >= ctx.bound) return error.DecimalOverflow;
            return @intCast(res);
        }
    }.f;
}

const DecMulCtx = struct {
    l_bound: u128,
    r_bound: u128,
    bound: u128,
};

fn bindDecMul(comptime Out: type) fn (Operand, Operand) ?BindResult(DecMulCtx) {
    return struct {
        fn f(l: Operand, r: Operand) ?BindResult(DecMulCtx) {
            if (l.meaning != .decimal and r.meaning != .decimal) return null;
            const ls = decSpecOf(l) orelse return null;
            const rs = decSpecOf(r) orelse return null;
            const out_spec = ast.Dec.mul(ls.spec, rs.spec) catch return null;
            const out_meaning: c.Meaning = .{ .decimal = .{ .precision = out_spec.precision, .scale = @intCast(out_spec.scale) } };
            if (out_meaning.lane() != laneOf(Out)) return null;
            const pow10_38: u128 = @intCast(ast.pow10(ast.Dec.max_precision));
            return .{
                .meaning = out_meaning,
                .ctx = .{
                    .l_bound = if (ls.check_38) pow10_38 else std.math.maxInt(u128),
                    .r_bound = if (rs.check_38) pow10_38 else std.math.maxInt(u128),
                    .bound = @intCast(out_spec.bound()),
                },
            };
        }
    }.f;
}

fn decMul(comptime L: type, comptime R: type, comptime Out: type) fn (DecMulCtx, L, R) anyerror!Out {
    return struct {
        fn f(ctx: DecMulCtx, a: L, b: R) anyerror!Out {
            const x: i128 = a;
            const y: i128 = b;
            if (@abs(x) >= ctx.l_bound or @abs(y) >= ctx.r_bound) return error.DecimalOverflow;
            const prod: i128 = if (L == i64 and R == i64)
                std.math.mulWide(i64, a, b)
            else
                std.math.mul(i128, x, y) catch return error.DecimalOverflow;
            if (@abs(prod) >= ctx.bound) return error.DecimalOverflow;
            return @intCast(prod);
        }
    }.f;
}

const IntFamily = struct {
    pub const tag: FamilyTag = .int;
    pub fn bind(comptime _: ast.Op, comptime _: type, comptime _: type, comptime _: type) fn (Operand, Operand) ?BindResult(NarrowKind) {
        return bindInt;
    }
    pub fn kernel(comptime op: ast.Op, comptime _: type, comptime _: type, comptime _: type) fn (NarrowKind, i64, i64) anyerror!i64 {
        return intKernel(op);
    }
    pub fn vec(comptime op: ast.Op, comptime _: type, comptime _: type, comptime _: type) type {
        return vecIntChecked(op);
    }
};

const DoubleFamily = struct {
    pub const tag: FamilyTag = .double;
    pub fn bind(comptime op: ast.Op, comptime _: type, comptime _: type, comptime _: type) fn (Operand, Operand) ?BindResult(void) {
        return bindDouble(op);
    }
    pub fn kernel(comptime op: ast.Op, comptime L: type, comptime R: type, comptime _: type) if (op == .intdiv or op == .mod) fn (void, L, R) anyerror!f64 else fn (void, L, R) f64 {
        return if (op == .intdiv or op == .mod) doubleFallibleKernel(op, L, R) else doublePureKernel(op, L, R);
    }
    pub fn vec(comptime op: ast.Op, comptime L: type, comptime R: type, comptime _: type) type {
        return vecDouble(op, L, R);
    }
};

const WideFamily = struct {
    pub const tag: FamilyTag = .wide;
    pub fn bind(comptime _: ast.Op, comptime _: type, comptime _: type, comptime _: type) fn (Operand, Operand) ?BindResult(void) {
        return bindWide;
    }
    pub fn kernel(comptime op: ast.Op, comptime L: type, comptime R: type, comptime _: type) fn (void, L, R) anyerror!i128 {
        return wideKernel(op, L, R);
    }
};

const DecAddSubFamily = struct {
    pub const tag: FamilyTag = .decimal;
    pub fn bind(comptime _: ast.Op, comptime _: type, comptime _: type, comptime Out: type) fn (Operand, Operand) ?BindResult(DecAddCtx) {
        return bindDecAdd(Out);
    }
    pub fn kernel(comptime op: ast.Op, comptime L: type, comptime R: type, comptime Out: type) fn (DecAddCtx, L, R) anyerror!Out {
        return decAddSub(op, L, R, Out);
    }
};

const DecMulFamily = struct {
    pub const tag: FamilyTag = .decimal;
    pub fn bind(comptime _: ast.Op, comptime _: type, comptime _: type, comptime Out: type) fn (Operand, Operand) ?BindResult(DecMulCtx) {
        return bindDecMul(Out);
    }
    pub fn kernel(comptime _: ast.Op, comptime L: type, comptime R: type, comptime Out: type) fn (DecMulCtx, L, R) anyerror!Out {
        return decMul(L, R, Out);
    }
};

const double_vec_sigs = [_]Sig{ .{ f64, f64, f64 }, .{ i64, f64, f64 }, .{ f64, i64, f64 } };
const double_wide_sigs = [_]Sig{ .{ i128, f64, f64 }, .{ f64, i128, f64 } };
const wide_div_sigs = [_]Sig{ .{ i128, i128, f64 }, .{ i128, i64, f64 }, .{ i64, i128, f64 } };
const wide_sigs = [_]Sig{ .{ i128, i128, i128 }, .{ i128, i64, i128 }, .{ i64, i128, i128 } };
const dec_sigs = [_]Sig{ .{ i64, i64, i64 }, .{ i64, i64, i128 }, .{ i128, i64, i128 }, .{ i64, i128, i128 }, .{ i128, i128, i128 } };

/// The single compile-time operator table: each family names its operators and lane signatures once.
pub const bin_rules = concatRules(.{
    // Integer (`.int, .int -> .int`): checked SIMD for `+ -`, explicit `.scalar_only` for `* // %`
    family(&.{ .add, .sub }, &.{.{ i64, i64, i64 }}, IntFamily, .{ .vector = vec_width }),
    family(&.{.mul}, &.{.{ i64, i64, i64 }}, IntFamily, .{ .scalar_only = .no_vec_mul64 }),
    family(&.{ .intdiv, .mod }, &.{.{ i64, i64, i64 }}, IntFamily, .{ .scalar_only = .division }),

    // Double (`f64`, with in-register `i64 -> f64` widening): SIMD for `+ - * /`, scalar for `// %` and `i128`
    family(&.{ .add, .sub, .mul, .div }, &double_vec_sigs, DoubleFamily, .{ .vector = vec_width }),
    family(&.{.div}, &.{.{ i64, i64, f64 }}, DoubleFamily, .{ .vector = vec_width }),
    family(&.{ .intdiv, .mod }, &double_vec_sigs, DoubleFamily, .{ .scalar_only = .division }),
    family(&.{ .add, .sub, .mul, .div, .intdiv, .mod }, &double_wide_sigs, DoubleFamily, .{ .scalar_only = .wide_128 }),
    family(&.{.div}, &wide_div_sigs, DoubleFamily, .{ .scalar_only = .wide_128 }),

    // Wide `i128` (`+ - * // %`)
    family(&.{ .add, .sub, .mul, .intdiv, .mod }, &wide_sigs, WideFamily, .{ .scalar_only = .wide_128 }),

    // DECIMAL (all 5 legal lane signatures, including cross-lane `(.int, .int) -> .wide` e.g. `DECIMAL(18,2) +/-/* BIGINT`)
    family(&.{ .add, .sub }, &dec_sigs, DecAddSubFamily, .{ .scalar_only = .wide_128 }),
    family(&.{.mul}, &dec_sigs, DecMulFamily, .{ .scalar_only = .wide_128 }),
});

pub const RefusedOp = struct { op: ast.Op, reason: []const u8 };

/// Every `ast.Op` must either appear in `bin_rules` or be explicitly refused here by name.
pub const refused_bin_ops = [_]RefusedOp{
    .{ .op = .neg, .reason = "unary operator handled directly in eval_arith" },
    .{ .op = .concat, .reason = "string concatenation (bytes family not yet in table)" },
};

/// Every `ast.Op` must either be covered by `.decimal` rules in `bin_rules` or be explicitly refused here by name.
pub const dec_refused_ops = [_]RefusedOp{
    .{ .op = .div, .reason = "DECIMAL / promotes to DOUBLE (decimalToDouble not yet in table)" },
    .{ .op = .intdiv, .reason = "DECIMAL // promotes to DOUBLE (decimalToDouble not yet in table)" },
    .{ .op = .mod, .reason = "DECIMAL % not yet in table" },
    .{ .op = .concat, .reason = "string-only operator" },
    .{ .op = .neg, .reason = "unary operator (parser lowers -d to 0 - d)" },
};

comptime {
    for (@typeInfo(ast.Op).@"enum".field_names) |name| {
        const op = @field(ast.Op, name);
        const in_table = for (bin_rules) |R| {
            if (R.op == op) break true;
        } else false;
        const in_refused = for (refused_bin_ops) |r| {
            if (r.op == op) break true;
        } else false;
        if (in_table == in_refused) {
            @compileError("ast.Op." ++ name ++ " must appear in bin_rules XOR refused_bin_ops");
        }

        const in_dec = for (bin_rules) |R| {
            if (R.family == .decimal and R.op == op) break true;
        } else false;
        const in_dec_refused = for (dec_refused_ops) |r| {
            if (r.op == op) break true;
        } else false;
        if (in_dec == in_dec_refused) {
            @compileError("ast.Op." ++ name ++ " must appear in decimal bin_rules XOR dec_refused_ops");
        }
    }
}

const max_ctx_size: usize = blk: {
    var m: usize = 1;
    for (bin_rules) |R| m = @max(m, @sizeOf(R.Ctx));
    break :blk m;
};

const max_ctx_align: usize = blk: {
    var m: usize = 1;
    for (bin_rules) |R| m = @max(m, @alignOf(R.Ctx));
    break :blk m;
};

/// Resolved rule + its inline context bytes (zero heap allocation, auto-sized at comptime across `bin_rules`).
pub const BoundBinOp = struct {
    rule_idx: usize,
    meaning: c.Meaning,
    ctx_bytes: [max_ctx_size]u8 align(max_ctx_align) = @splat(0),

    fn putCtx(comptime Ctx: type, val: Ctx) [max_ctx_size]u8 {
        var buf: [max_ctx_size]u8 = @splat(0);
        if (@sizeOf(Ctx) > 0) @memcpy(buf[0..@sizeOf(Ctx)], std.mem.asBytes(&val));
        return buf;
    }

    fn getCtx(self: *const BoundBinOp, comptime Ctx: type) Ctx {
        if (Ctx == void) return {};
        if (@sizeOf(Ctx) == 0) return .{};
        return std.mem.bytesToValue(Ctx, self.ctx_bytes[0..@sizeOf(Ctx)]);
    }
};

/// Resolve `(op, l, r)` against `bin_rules`. Asserts that `bind`'s output lane matches the kernel's return lane
/// and (in Debug/test builds) that at most one rule claims `(op, l, r)`.
pub fn bindBinOp(op: ast.Op, l: Operand, r: Operand) ?BoundBinOp {
    var matched: ?BoundBinOp = null;
    inline for (bin_rules, 0..) |Rule, idx| {
        if (op == Rule.op and l.meaning.lane() == Rule.lhs_lane and r.meaning.lane() == Rule.rhs_lane) {
            if (Rule.bind(l, r)) |res| {
                std.debug.assert(res.meaning.lane() == Rule.out_lane);
                std.debug.assert(matched == null);
                matched = .{
                    .rule_idx = idx,
                    .meaning = res.meaning,
                    .ctx_bytes = BoundBinOp.putCtx(Rule.Ctx, res.ctx),
                };
                if (builtin.mode != .debug) return matched;
            }
        }
    }
    return matched;
}

// ============================================================
// Generic dispatch (written once for every rule in `bin_rules`)
// ============================================================

fn extractScalar(comptime T: type, row: ScalarRow) anyerror!T {
    return switch (T) {
        i64 => switch (row) {
            .int => |v| v,
            else => error.TypeMismatch,
        },
        i128 => switch (row) {
            .wide => |v| v,
            else => error.TypeMismatch,
        },
        f64 => switch (row) {
            .double => |v| v,
            else => error.TypeMismatch,
        },
        else => @compileError("unsupported scalar type"),
    };
}

fn wrapScalar(comptime T: type, v: T) ScalarRow {
    return switch (T) {
        i64 => .{ .int = v },
        i128 => .{ .wide = v },
        f64 => .{ .double = v },
        else => @compileError("unsupported scalar type"),
    };
}

pub fn evalScalarBin(bound: BoundBinOp, lv: ScalarRow, rv: ScalarRow) anyerror!ScalarRow {
    inline for (bin_rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) {
            const ctx = bound.getCtx(Rule.Ctx);
            const a = try extractScalar(Rule.L, lv);
            const b = try extractScalar(Rule.R, rv);
            return wrapScalar(Rule.Out, try Rule.call(ctx, a, b));
        }
    }
    unreachable;
}

fn valAsConst(comptime T: type, v: Val) ?T {
    return switch (T) {
        i64 => if (v == .int_const) v.int_const else null,
        i128 => if (v == .wide_const) v.wide_const else null,
        f64 => if (v == .double_const) v.double_const else null,
        else => @compileError("unsupported const type"),
    };
}

fn wrapConstVal(comptime T: type, v: T) Val {
    return switch (T) {
        i64 => .{ .int_const = v },
        i128 => .{ .wide_const = v },
        f64 => .{ .double_const = v },
        else => @compileError("unsupported const type"),
    };
}

fn plainSlice(comptime T: type, data: @FieldType(c.Column, "data")) ?[]const T {
    return switch (T) {
        i64 => if (data == .int) data.int else null,
        i128 => if (data == .wide) data.wide else null,
        f64 => if (data == .double) data.double else null,
        else => @compileError("unsupported slice type"),
    };
}

fn dictPlainSlice(comptime T: type, p: c.Plain) []const T {
    return switch (T) {
        i64 => p.int,
        i128 => p.wide,
        f64 => p.double,
        else => @compileError("unsupported dict slice type"),
    };
}

fn wrapPlain(comptime T: type, s: []const T) c.Plain {
    return switch (T) {
        i64 => .{ .int = s },
        i128 => .{ .wide = s },
        f64 => .{ .double = s },
        else => @compileError("unsupported plain type"),
    };
}

fn wrapColData(comptime T: type, s: []const T) @FieldType(c.Column, "data") {
    return switch (T) {
        i64 => .{ .int = s },
        i128 => .{ .wide = s },
        f64 => .{ .double = s },
        else => @compileError("unsupported col data type"),
    };
}

pub fn buildActiveMask(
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

pub fn intersectOutValid(a: std.mem.Allocator, len: usize, v1: []const u64, v2: []const u64) ![]const u64 {
    if (v1.len == 0) return v2;
    if (v2.len == 0) return v1;
    const words = wordCount(len);
    const out = try a.alloc(u64, words);
    for (out, v1[0..words], v2[0..words]) |*dst, a_w, b_w| dst.* = a_w & b_w;
    const rem = len & 63;
    if (rem != 0 and words > 0) out[words - 1] &= fullMask(rem);
    return out;
}

pub fn countActive(active: ?[]const u64, len: usize) usize {
    const m = active orelse return len;
    var total: usize = 0;
    for (m) |w| total += @popCount(w);
    return total;
}

/// Evaluate a bound binary operator over a tile, using the single shared dispatch for all rules.
pub fn evalTileBin(
    bound: BoundBinOp,
    a: std.mem.Allocator,
    lv: Val,
    rv: Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    inline for (bin_rules, 0..) |Rule, idx| {
        if (bound.rule_idx == idx) {
            return evalRuleTile(Rule, bound.getCtx(Rule.Ctx), a, lv, rv, len, keep);
        }
    }
    unreachable;
}

fn evalRuleTile(
    comptime Rule: type,
    ctx: Rule.Ctx,
    a: std.mem.Allocator,
    lv: Val,
    rv: Val,
    len: usize,
    keep: []const u64,
) anyerror!Val {
    const l_const = valAsConst(Rule.L, lv);
    const r_const = valAsConst(Rule.R, rv);
    if (l_const != null and r_const != null) {
        return wrapConstVal(Rule.Out, try Rule.call(ctx, l_const.?, r_const.?));
    }

    // Dictionary + constant on either side.
    if (lv == .column and lv.column.data == .dictionary and r_const != null) {
        return .{ .column = try evalDictConst(Rule, ctx, a, lv.column, r_const.?, true, len, keep) };
    }
    if (rv == .column and rv.column.data == .dictionary and l_const != null) {
        return .{ .column = try evalDictConst(Rule, ctx, a, rv.column, l_const.?, false, len, keep) };
    }

    const v1 = if (lv == .column) lv.column.valid else &.{};
    const v2 = if (rv == .column) rv.column.valid else &.{};
    const active = try buildActiveMask(a, len, keep, v1, v2);
    const out_valid = try intersectOutValid(a, len, v1, v2);
    const out = try a.alloc(Rule.Out, len);

    if (lv == .column and r_const != null) {
        const ls = plainSlice(Rule.L, lv.column.data).?[0..len];
        try runBinSources(Rule, ctx, SliceSrc(Rule.L){ .vals = ls }, ConstSrc(Rule.R){ .val = r_const.? }, active, out);
    } else if (rv == .column and l_const != null) {
        const rs = plainSlice(Rule.R, rv.column.data).?[0..len];
        try runBinSources(Rule, ctx, ConstSrc(Rule.L){ .val = l_const.? }, SliceSrc(Rule.R){ .vals = rs }, active, out);
    } else {
        const l_plain = plainSlice(Rule.L, lv.column.data);
        const r_plain = plainSlice(Rule.R, rv.column.data);
        if (l_plain != null and r_plain != null) {
            try runBinSources(Rule, ctx, SliceSrc(Rule.L){ .vals = l_plain.?[0..len] }, SliceSrc(Rule.R){ .vals = r_plain.?[0..len] }, active, out);
        } else {
            try runGatheredBin(Rule, ctx, lv.column, rv.column, active, out);
        }
    }
    return .{ .column = .{ .valid = out_valid, .data = wrapColData(Rule.Out, out) } };
}

fn runBinSources(
    comptime Rule: type,
    ctx: Rule.Ctx,
    lhs: anytype,
    rhs: anytype,
    active: ?[]const u64,
    out: []Rule.Out,
) anyerror!void {
    if (comptime Rule.mode == .vector) {
        try Rule.vec.run(ctx, lhs, rhs, active, out);
    } else {
        if (active != null) @memset(out, 0);
        const ls: ScalarSrc(Rule.L) = if (@TypeOf(lhs) == SliceSrc(Rule.L)) .{ .slice = lhs.vals } else .{ .scalar = lhs.val };
        const rs: ScalarSrc(Rule.R) = if (@TypeOf(rhs) == SliceSrc(Rule.R)) .{ .slice = rhs.vals } else .{ .scalar = rhs.val };
        try runScalarBin(Rule.Out, ctx, Rule.call, ls, rs, active, out);
    }
}

/// Shared dictionary-op-constant handler for every rule:
/// - Infallible vector rules evaluate once over `dict.values` when `dict.len <= kept`.
/// - Fallible / scalar rules memoize lazily in **row order** on first active use so unused/masked/NULL codes never fault.
fn evalDictConst(
    comptime Rule: type,
    ctx: Rule.Ctx,
    a: std.mem.Allocator,
    col: c.Column,
    const_val: anytype,
    comptime col_on_left: bool,
    len: usize,
    keep: []const u64,
) anyerror!c.Column {
    const ColT = if (col_on_left) Rule.L else Rule.R;
    const d = col.data.dictionary;
    const dvals = dictPlainSlice(ColT, d.values);
    const active = try buildActiveMask(a, len, keep, col.valid, &.{});
    const kept = countActive(active, len);

    if (kept == 0) {
        const out = try a.alloc(Rule.Out, len);
        @memset(out, 0);
        return .{ .valid = col.valid, .data = wrapColData(Rule.Out, out) };
    }

    if (dvals.len > kept) {
        const out = try a.alloc(Rule.Out, len);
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
                out[row] = if (col_on_left) try Rule.call(ctx, dv, const_val) else try Rule.call(ctx, const_val, dv);
            }
        }
        return .{ .valid = col.valid, .data = wrapColData(Rule.Out, out) };
    }

    const dict_out = try a.alloc(Rule.Out, dvals.len);
    if (comptime !Rule.fallible and Rule.mode == .vector) {
        if (col_on_left) {
            try Rule.vec.run(ctx, SliceSrc(Rule.L){ .vals = dvals }, ConstSrc(Rule.R){ .val = const_val }, null, dict_out);
        } else {
            try Rule.vec.run(ctx, ConstSrc(Rule.L){ .val = const_val }, SliceSrc(Rule.R){ .vals = dvals }, null, dict_out);
        }
        return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = wrapPlain(Rule.Out, dict_out), .codes = d.codes[0..len] } } };
    }

    shapes.mark(.eval_arith_dict_lazy);
    var stack_seen: [stack_dict_max]bool = undefined;
    const seen: []bool = if (dvals.len <= stack_dict_max) stack_seen[0..dvals.len] else try a.alloc(bool, dvals.len);
    @memset(seen, false);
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
                dict_out[code] = if (col_on_left) try Rule.call(ctx, dv, const_val) else try Rule.call(ctx, const_val, dv);
                seen[code] = true;
            }
        }
    }
    return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = wrapPlain(Rule.Out, dict_out), .codes = d.codes[0..len] } } };
}

fn runGatheredBin(
    comptime Rule: type,
    ctx: Rule.Ctx,
    lc: c.Column,
    rc: c.Column,
    active: ?[]const u64,
    out: []Rule.Out,
) anyerror!void {
    shapes.mark(.eval_arith_gathered);
    var lbuf: [gather_chunk]Rule.L = undefined;
    var rbuf: [gather_chunk]Rule.R = undefined;
    var start: usize = 0;
    while (start < out.len) {
        const n = @min(gather_chunk, out.len - start);
        const w0 = start / 64;
        const sub_active: ?[]const u64 = if (active) |m| m[w0 .. w0 + wordCount(n)] else null;
        gatherChunk(Rule.L, lc, start, n, sub_active, lbuf[0..n]);
        gatherChunk(Rule.R, rc, start, n, sub_active, rbuf[0..n]);
        try runBinSources(Rule, ctx, SliceSrc(Rule.L){ .vals = lbuf[0..n] }, SliceSrc(Rule.R){ .vals = rbuf[0..n] }, sub_active, out[start..][0..n]);
        start += n;
    }
}

fn gatherChunk(comptime T: type, col: c.Column, start: usize, n: usize, sub_active: ?[]const u64, dst: []T) void {
    if (plainSlice(T, col.data)) |vs| {
        @memcpy(dst, vs[start..][0..n]);
        return;
    }
    const d = col.data.dictionary;
    const vals = dictPlainSlice(T, d.values);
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
}

// ============================================================
// Auto-generated loop-vs-scalar oracle test over every rule in `bin_rules`
// ============================================================

fn sampleVal(comptime T: type, idx: usize) T {
    return switch (T) {
        i64 => @as(i64, @intCast((idx % 13) + 1)) - 6,
        i128 => @as(i128, @intCast((idx % 13) + 1)) - 6,
        f64 => @as(f64, @floatFromInt(@as(i64, @intCast((idx % 13) + 1)) - 6)) + 0.25,
        else => @compileError("unsupported sample type"),
    };
}

fn sampleNonZero(comptime T: type, idx: usize) T {
    const v = sampleVal(T, idx);
    return switch (T) {
        i64, i128 => if (v == 0) 3 else v,
        f64 => if (v == 0) 1.5 else v,
        else => @compileError("unsupported sample type"),
    };
}

fn sampleMeanings(comptime T: type) []const c.Meaning {
    return switch (T) {
        i64 => &.{
            c.Meaning.int64,
            .{ .decimal = .{ .precision = 9, .scale = 2 } },
            .{ .decimal = .{ .precision = 18, .scale = 2 } },
        },
        i128 => &.{
            c.Meaning.int128,
            .{ .decimal = .{ .precision = 20, .scale = 2 } },
        },
        f64 => &.{c.Meaning.float64},
        else => @compileError("unsupported sample meaning"),
    };
}

fn readOutAt(comptime T: type, col: c.Column, row: usize) T {
    return switch (col.data) {
        .dictionary => |d| dictPlainSlice(T, d.values)[d.codes[row]],
        else => plainSlice(T, col.data).?[row],
    };
}

test "eval_table: comptime rule table loop-vs-scalar oracle across plain, const, dict, and masked lanes" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const len: usize = 71; // spans 1 full 64-lane word + 7-lane tail
    const keep = [_]u64{ 0xAAAA_5555_F0F0_0F0F, 0x0000_0000_0000_0055 };
    const valid = [_]u64{ 0xFFFF_FFFF_0FFF_FFFF, 0xFFFF_FFFF_FFFF_FFFF }; // dirty bits beyond len=71

    inline for (bin_rules) |Rule| {
        var exercised = false;
        for (sampleMeanings(Rule.L)) |lm_raw| {
            for (sampleMeanings(Rule.R)) |rm_raw| {
                const lm: Operand = .{ .meaning = lm_raw };
                const rm: Operand = .{ .meaning = rm_raw };
                const bound_res = Rule.bind(lm, rm) orelse continue;
                exercised = true;
                try t.expectEqual(Rule.out_lane, bound_res.meaning.lane());
                const bound = bindBinOp(Rule.op, lm, rm).?;
                try t.expectEqual(Rule.out_lane, bound.meaning.lane());

                var l_plain: [len]Rule.L = undefined;
                var r_plain: [len]Rule.R = undefined;
                for (0..len) |i| {
                    l_plain[i] = sampleVal(Rule.L, i);
                    r_plain[i] = sampleNonZero(Rule.R, i + 3);
                }
                if (Rule.R == i64 or Rule.R == i128) r_plain[4] = 0;

                const l_col: c.Column = .{ .valid = &valid, .data = wrapColData(Rule.L, &l_plain) };
                const r_col: c.Column = .{ .data = wrapColData(Rule.R, &r_plain) };

                const pp = try evalTileBin(bound, a, .{ .column = l_col }, .{ .column = r_col }, len, &keep);
                const r_c: Rule.R = sampleNonZero(Rule.R, 5);
                const pc = try evalTileBin(bound, a, .{ .column = l_col }, wrapConstVal(Rule.R, r_c), len, &keep);
                var dvals = [_]Rule.L{ sampleVal(Rule.L, 1), sampleVal(Rule.L, 2), sampleVal(Rule.L, 3), sampleVal(Rule.L, 4) };
                var codes: [len]u32 = undefined;
                for (0..len) |i| codes[i] = if (c.isSet(&keep, i) and c.isSet(&valid, i)) @intCast(i % 3) else 3;
                const d_col: c.Column = .{
                    .valid = &valid,
                    .data = .{ .dictionary = .{ .values = wrapPlain(Rule.L, &dvals), .codes = &codes } },
                };
                const dc = try evalTileBin(bound, a, .{ .column = d_col }, wrapConstVal(Rule.R, r_c), len, &keep);
                const dp = try evalTileBin(bound, a, .{ .column = d_col }, .{ .column = r_col }, len, &keep);

                for (0..len) |i| {
                    if (!c.isSet(&keep, i) or !c.isSet(&valid, i)) continue;
                    const exp_pp = try Rule.call(bound_res.ctx, l_plain[i], r_plain[i]);
                    try t.expectEqual(exp_pp, readOutAt(Rule.Out, pp.column, i));
                    const exp_pc = try Rule.call(bound_res.ctx, l_plain[i], r_c);
                    try t.expectEqual(exp_pc, readOutAt(Rule.Out, pc.column, i));
                    const exp_dc = try Rule.call(bound_res.ctx, dvals[codes[i]], r_c);
                    try t.expectEqual(exp_dc, readOutAt(Rule.Out, dc.column, i));
                    const exp_dp = try Rule.call(bound_res.ctx, dvals[codes[i]], r_plain[i]);
                    try t.expectEqual(exp_dp, readOutAt(Rule.Out, dp.column, i));
                }
                break;
            }
            if (exercised) break;
        }
        try t.expect(exercised);
    }
}
